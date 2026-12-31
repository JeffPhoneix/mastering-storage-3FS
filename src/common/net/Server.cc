#include "common/net/Server.h"

#include <fmt/core.h>
#include <iterator>

#include "common/net/ib/IBDevice.h"
#include "common/utils/LogCommands.h"

namespace hf3fs::net {

// 先构造两套线程池组，再把选定的执行资源借给各服务组。
Server::Server(const Config &config)
    : config_(config),
      tpg_("Svr", config_.thread_pool()),
      independentTpg_("SvrI", config_.independent_thread_pool()) {
  // 以配置中实际组数决定创建多少组。
  auto serviceNum = config_.groups_length();
  // 一次预留组指针空间，随后按下标依次填入。
  groups_.reserve(serviceNum);
  // 依配置顺序创建组，后续按名注册也沿用这一顺序。
  for (auto i = 0ul; i < serviceNum; ++i) {
    // 开启独立线程池的组共用 SvrI，其余组使用 Svr。
    auto &tpg = config_.groups(i).use_independent_thread_pool() ? independentTpg_ : tpg_;
    // 组对象持有对应子配置和线程池的引用，服务器保留对象所有权。
    groups_.emplace_back(std::make_unique<ServiceGroup>(config_.groups(i), tpg));
  }
}

// 在业务启动前完成所有组的地址选择和套接字创建。
Result<Void> Server::setup() {
  // 内层记录失败的服务组，外层再记录整个服务器的准备结果。
  auto setupFunc = [&]() -> Result<Void> {
    // 顺序准备各组，使失败日志能定位到对应的服务名集合。
    for (auto &group : groups_) {
      auto desc = fmt::format("Setup group ({})", fmt::join(group->serviceNameList(), ","));
      // 任一监听器准备失败就退出循环，此处不会撤销此前准备好的组。
      RETURN_ON_ERROR_LOG_WRAPPED(INFO, desc, group->setup());
    }
    // 所有组均完成准备后才向外层报告成功。
    return Void{};
  };
  // 将首个组错误作为服务器准备失败的结果返回。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Server::setup", setupFunc());
  return Void{};
}

// 用已准备好的监听信息启动业务组件和各组接收循环。
Result<Void> Server::start(const flat::AppInfo &appInfo) {
  // 复制调用方的节点信息，避免修改外部对象。
  appInfo_ = appInfo;
  // 用本次准备得到的服务组和端口覆盖传入列表，供启动钩子读取。
  appInfo_.serviceGroups = getServiceGroupInfos();

  // 派生类在这里注册服务和选池函数，失败时尚未启动各组接收循环。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Server::beforeStart", beforeStart());
  // 按组启动网络处理，较早启动的组可能已在接收请求。
  for (auto &group : groups_) {
    auto desc = fmt::format("Start group ({})", fmt::join(group->serviceNameList(), ","));
    // 某组启动失败时立即返回，已启动的组仍需停机路径清理。
    RETURN_ON_ERROR_LOG_WRAPPED(INFO, desc, group->start());
  }
  // 后置钩子失败也向调用方报错，此时各组已启动。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Server::afterStart", afterStart());
  // 启动成功涵盖全部服务组和前后两个业务钩子。
  return Void{};
}

// 由首个停机调用者按业务钩子、服务组和线程池的依赖顺序收尾。
void Server::stopAndJoin() {
  // 原子置位选出唯一执行清理的调用者，避免重复停止同一组。
  if (stopped_.test_and_set()) {
    XLOGF(INFO, "Server {} is already stopped", fmt::ptr(this));
    // 重入者不会等待首次调用完成。
    return;
  }

  // 先通知业务层准备下线，钩子返回错误只记录日志，继续清理。
  LOG_COMMAND(INFO, "Server::beforeStop", beforeStop());

  // 保持两套线程池运行，逐组等待后台任务和在途处理结束。
  for (auto &group : groups_) {
    auto desc = fmt::format("Stop group ({})", fmt::join(group->serviceNameList(), ","));
    // 每组先停监听和处理器，再停止网络工作器。
    LOG_COMMAND(INFO, desc, group->stopAndJoin());
  }

  // 组已停止，派生类此时仍可借助线程池回收业务资源。
  LOG_COMMAND(INFO, "Server::afterStop", afterStop());
  // 停止主线程池并等待其线程退出。
  LOG_COMMAND(INFO, "Stop tpg", tpg_.stopAndJoin());
  // 独立组也已清理完毕，最后回收第二套线程池。
  LOG_COMMAND(INFO, "Stop independentTpg", independentTpg_.stopAndJoin());
}

// 将冻结或解冻指令逐组传递给各自的处理器。
void Server::setFrozen(bool frozen) {
  // 各组依次更新状态，整台服务器没有统一的原子切换点。
  for (auto &group : groups_) {
    // 每组依据自己的网络类型选择要改变的冻结位。
    group->setFrozen(frozen);
  }
}

// 按组列出配置服务和监听入口，方便核对实际绑定结果。
std::string Server::describe() const {
  std::string buffer;
  fmt::format_to(std::back_inserter(buffer), "Server {} has {} groups:\n", fmt::ptr(this), groups_.size());
  // 分组编号从零开始，和组列表下标一致。
  int idx = 0;
  // 每组的服务和地址在同一编号下输出。
  for (auto &group : groups_) {
    fmt::format_to(std::back_inserter(buffer), "Group {}\n", idx++);
    // 这里枚举配置名，不会额外列出回退注册的服务。
    for (const auto &service : group->serviceNameList()) {
      fmt::format_to(std::back_inserter(buffer), "  Service: {}\n", service);
    }
    // 展示监听器准备后的地址，包括系统分配的端口。
    for (const auto &addr : group->addressList()) {
      fmt::format_to(std::back_inserter(buffer), "  Listening: {}\n", addr);
    }
  }
  // 返回独立字符串，调用者无需继续持有组引用。
  return buffer;
}

// 从组配置和监听器生成用于发布的服务入口列表。
std::vector<flat::ServiceGroupInfo> Server::getServiceGroupInfos() const {
  // 单独保存结果，让应用信息不依赖监听器内部容器的生命周期。
  std::vector<flat::ServiceGroupInfo> infos;
  // 遍历全部组，未显式列出服务名的组也会保留。
  for (auto &group : groups()) {
    // 此时业务注册可能尚未开始，快照只配对配置中的服务名和监听器给出的地址。
    infos.emplace_back(group->serviceNameList(), group->addressList());
  }

  // 返回顺序与服务器的组列表一致。
  return infos;
}

}  // namespace hf3fs::net
