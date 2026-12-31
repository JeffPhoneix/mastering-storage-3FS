#include "MgmtdClientFetcher.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "common/app/ApplicationBase.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::core::launcher {
// 构造时只保存连接参数，直到请求身份或模板时才启动客户端。
MgmtdClientFetcher::MgmtdClientFetcher(String clusterId,
                                       const net::Client::Config &clientCfg,
                                       const client::MgmtdClient::Config &mgmtdClientCfg)
    // 将按值传入的集群名移入获取器，后续重建管理客户端仍使用同一集群。
    : clusterId_(std::move(clusterId)),
      // 引用启动配置中的网络子对象，供底层客户端注册配置回调。
      clientCfg_(clientCfg),
      // 首次刷新失败后，下一轮仍用这份配置构造管理客户端。
      mgmtdClientCfg_(mgmtdClientCfg) {}

// 将按节点类型查询配置的异步接口适配为启动器的同步加载入口。
Result<flat::ConfigInfo> MgmtdClientFetcher::loadConfigTemplate(flat::NodeType nodeType) {
  // 网络启动或路由刷新失败时直接返回，避免向未就绪的管理客户端发请求。
  RETURN_ON_ERROR(ensureClientInited());
  // 启动线程等待整个查询协程完成，引用捕获的节点类型在等待期间有效。
  return folly::coro::blockingWait([&]() -> CoTryTask<flat::ConfigInfo> {
    XLOGF(INFO, "Start to load config from mgmtd");
    // 以零作为本地版本，默认非精确查询只在服务端最新版本大于零时返回该记录。
    auto res = co_await mgmtdClient_->getConfig(nodeType, flat::ConfigVersion(0));
    XLOGF(INFO, "Load config from mgmtd finished. res: {}", res.hasError() ? res.error() : Status::OK);
    // 节点类型没有版本表或表为空时，管理端返回参数错误，外层按加载失败重试。
    CO_RETURN_ON_ERROR(res);
    // 最新版本仍为零时查询成功但没有更新，外层不会重试或改读本地文件。
    if (!*res) {
      XLOGF(INFO, "Load empty config from mgmtd");
      // 启动器会把这条零版本记录的空正文交给模板渲染器。
      co_return flat::ConfigInfo::create();
    }
    XLOGF(INFO, "Load config from mgmtd version: {}", res->value().configVersion);
    // 把完整记录交给启动器拆分为模板正文和带版本的说明。
    co_return res->value();
  }());
}

// 按依赖顺序关闭管理客户端及其使用的网络设施。
void MgmtdClientFetcher::stopClient() {
  // 仅对已保存的管理客户端执行成对清理，首次刷新失败时网络层仍可复用。
  if (mgmtdClient_) {
    // 等待管理客户端处理退出工作项并完成停止流程，此时网络执行器仍在运行。
    folly::coro::blockingWait(mgmtdClient_->stop());
    // 先解除获取器对管理客户端的持有，随后才回收请求桩借用的网络层。
    mgmtdClient_.reset();
    // 取消设备检查并等待连接探测、处理器、网络工作线程和线程池停止。
    client_->stopAndJoin();
    // 清空网络句柄，使下次初始化会重新创建网络客户端。
    client_.reset();
  }
}

// 分两步建立客户端，已完成的网络启动可跨管理端初始化重试复用。
Result<Void> MgmtdClientFetcher::ensureClientInited() {
  // 首次调用或成对停止后才需要重新准备网络资源。
  if (!client_) {
    // 先由局部指针持有客户端，失败返回时析构会调用 stopAndJoin。
    auto client = std::make_unique<net::Client>(clientCfg_);
    // 以启动器名义启动处理器和网络工作线程，失败时不写入成员。
    RETURN_ON_ERROR(client->start("launcher"));
    // 网络启动成功即移交给获取器，后续管理端失败不会撤销这一步。
    client_ = std::move(client);
  }

  // 一旦保存了实例，重试标签或模板查询都不会再走首次刷新。
  if (!mgmtdClient_) {
    // 为管理服务桩提供按目标地址列表创建请求上下文的回调。
    auto ctxCreator =
        // client_ may be moved to Server later so here we should capture its raw pointer.
        // 捕获网络对象地址而非获取器本身，调用回调前必须保持该对象存活。
        [client = client_.get()](net::AddressList addr) { return client->serdeCtx(std::move(addr)); };
    // 工厂持有回调，创建具体管理服务桩时才绑定目标地址。
    auto stub = std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator));

    // 先在局部对象上启动管理客户端，以免后续重试误用刷新失败的实例。
    auto mgmtdClient = std::make_shared<client::MgmtdClient>(clusterId_, std::move(stub), mgmtdClientCfg_);

    // 同步等待启动协程完成，确保工作队列的消费者已安排到执行器上。
    folly::coro::blockingWait(
        // 借用网络后台执行器消费工作队列，启动期不注册自动刷新和心跳等周期任务。
        mgmtdClient->start(&client_->tpg().bgThreadPool().randomPick(), /*startBackground=*/false));
    // 启动时主动请求一次路由，队列接收成功后仍须等待处理结果。
    auto refreshRes =
        // 新客户端没有旧快照，非强制刷新也会携带路由版本零向主节点查询。
        folly::coro::blockingWait(mgmtdClient->refreshRoutingInfo(/*force=*/false, "client_fetcher_startup"));
    // 失败时局部管理客户端析构并停止工作队列，保留网络成员供下次尝试。
    RETURN_ON_ERROR(refreshRes);

    // 首次刷新成功后才保存实例，使后续调用可以直接复用。
    mgmtdClient_ = std::move(mgmtdClient);
  }
  // 返回成功仅表示初始化完成，标签查询仍需检查快照中是否有原始路由。
  return Void{};
}
}  // namespace hf3fs::core::launcher
