#include "common/net/ServiceGroup.h"

#include <chrono>
#include <folly/Random.h>
#include <folly/experimental/coro/Sleep.h>

namespace hf3fs::net {

// 按服务表、处理器、网络工作器、监听器的依赖顺序装配接收路径。
ServiceGroup::ServiceGroup(const Config &config, ThreadPoolGroup &tpg)
    : config_(config),
      tpg_(tpg),
      // 把本组注册表交给处理器，业务任务使用所选线程池组的处理线程。
      processor_(serdeServices_, tpg.procThreadPool(), config_.processor()),
      // 收发和建连使用不同执行资源，完整请求仍回到同一个处理器。
      ioWorker_(processor_, tpg.ioThreadPool(), tpg.connThreadPool(), config_.io_worker()),
      // 监听器复用工作器的 IB 配置，按组网络类型接收连接。
      listener_(config_.listener(),
                config_.io_worker().ibsocket(),
                ioWorker_,
                tpg.connThreadPool(),
                config_.network_type()) {}

// 在成员开始析构前收回捕获本组指针的连接巡检任务。
ServiceGroup::~ServiceGroup() {
  // 向巡检协程使用的令牌发出取消信号。
  cancel_.requestCancellation();
  // 等待任务结束再允许网络工作器随组销毁。
  future_.wait();
}

// 把监听准备与启动接收拆开，使服务端能先取得绑定地址。
Result<Void> ServiceGroup::setup() {
  // 选择接口并创建套接字，失败立即将监听错误传给服务器。
  RETURN_AND_LOG_ON_ERROR(listener_.setup());
  // 此时已取得监听地址，尚未启动接收循环。
  return Void{};
}

// 先准备请求处理和后台维护，再向外开放组内服务。
Result<Void> ServiceGroup::start() {
  // 采用集合首个服务名标识本组，空集合使用默认名称。
  auto name = config_.services().empty() ? "default" : *config_.services().begin();
  // 首次加载白名单失败仍可启动，启用白名单但没有有效快照时拒绝受控请求。
  RETURN_AND_LOG_ON_ERROR(processor_.start(name));
  // 报告首次加载后的规则数，后续由重载任务刷新。
  processor_.accessControl().reportMetrics(name);
  // 启动网络事件循环，失败时还没有投递后台巡检。
  RETURN_AND_LOG_ON_ERROR(ioWorker_.start("Svr"));
  // 将取消令牌绑定到巡检协程，保留完成信号供停机等待。
  future_ = co_withCancellation(cancel_.getToken(), checkConnectionsRegularly())
                // 选择后台执行器，避免周期扫描占用接收事件线程。
                .scheduleOn(&tpg_.bgThreadPool().randomPick())
                // 启动后无需等首轮巡检完成即可继续准备监听。
                .start();
  // Reload the access control whitelist in the background so the request path never
  // touches the filesystem (Processor::start already did the initial load). Always
  // started: enable / file are hot-updatable, so access control may be switched on at
  // runtime. Each round also refreshes the active rule counts (zero while disabled).
  // 独立管理白名单重载任务，使其能在处理器停机前被同步收回。
  aclReloadRunner_ = std::make_unique<BackgroundRunner>(tpg_.bgThreadPool());
  // 即使启动时禁用白名单也安排周期任务，以响应运行时启用。
  aclReloadRunner_->start(
      "AclReload",
      // 复制组名供后续各轮使用，组对象本身由停机顺序保证存活。
      [this, name]() -> CoTask<void> {
        // 重载与配置更新触发的加载在白名单内部串行，读请求继续使用已发布快照。
        auto result = processor_.accessControl().reload();
        // 加载失败保留上次成功发布的规则，后续轮次可重试。
        XLOGF_IF(ERR, result.hasError(), "AccessControlList reload failed: {}", result.error());
        // 无论本轮加载是否成功，都按当前生效状态报告规则数。
        processor_.accessControl().reportMetrics(name);
        co_return;
      },
      // 每轮结束后读取周期，按本轮开始时刻计算下次启动时间，读到零则退出周期任务。
      [this] { return config_.processor().access_control().reload_interval(); });
  // RDMA 组在此检查设备并注册 TCP 握手服务，接收任务提交后即返回，失败时不会自动撤销后台任务。
  return listener_.start(*this);
}

// 按后台维护、接收入口、业务请求和网络资源的顺序关闭本组。
void ServiceGroup::stopAndJoin() {
  // 取消巡检，避免关闭连接管理器时仍发起新的扫描。
  cancel_.requestCancellation();
  // 等巡检协程退出，取消请求本身并不表示任务已经完成。
  future_.wait();
  // 销毁执行器并等待重载任务离开，避免其再次访问白名单或更新计数。
  aclReloadRunner_.reset();  // BackgroundRunner's destructor blocks until the task exits
  // 沿用启动时的命名规则确定要清理的指标所属组。
  auto name = config_.services().empty() ? "default" : *config_.services().begin();
  // 将该组标为非活动，清除此前上报的活动规则数。
  processor_.accessControl().reportMetrics(name, false /* active */);
  // 关闭监听套接字并等待接收任务退出，阻止新增入站连接。
  listener_.stopAndJoin();
  // 设置停止位并等待处理计数归零，期间保留网络工作器供在途请求使用。
  processor_.stopAndJoin();
  // 先等发送重试和建连任务退出，再停事件循环并清空连接表，其他持有者仍可保留连接引用。
  ioWorker_.stopAndJoin();
}

// 在后台按当前配置反复移除过期或检查失败的入站连接。
CoTask<void> ServiceGroup::checkConnectionsRegularly() {
  // 首轮立即执行，后续循环依靠可取消休眠响应停机。
  while (true) {
    XLOGF(DBG9, "server@{} check connections", fmt::ptr(this));
    // 为本轮复制类型列表，避免遍历中途改变扫描次数。
    auto types = config_.check_connections_types();
    // 同一轮检查共用一个闲置阈值，下轮再读取更新值。
    auto expiredTime = config_.connection_expiration_time();
    // 为每个配置项发起一次检查，空列表时本轮只休眠。
    for (auto t : types) {
      // 零地址和端口选择入站分支，该分支遍历全部分片并按连接自身类型检查 RDMA 活性。
      ioWorker().checkConnections(Address{0, 0, t}, expiredTime);
    }
    // 按毫秒等待下一轮，停机令牌可在此中断等待。
    co_await folly::coro::sleep(config_.check_connections_interval().asMs());
  }
}

}  // namespace hf3fs::net
