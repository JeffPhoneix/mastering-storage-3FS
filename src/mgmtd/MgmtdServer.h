#pragma once

#include "MgmtdConfigFetcher.h"
#include "MgmtdLauncherConfig.h"
#include "common/net/Server.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "core/app/ServerAppConfig.h"
#include "core/app/ServerLauncher.h"
#include "core/new_service/NewCoreService.h"
#include "fdb/HybridKvEngineConfig.h"
#include "mgmtd/service/MgmtdOperator.h"
#include "service/MgmtdConfig.h"

namespace hf3fs::mgmtd {

// 两阶段应用通过这个网络服务器把管理状态、后台任务和两类 RPC 服务接入同一进程。
class MgmtdServer : public net::Server {
 public:
  // 公共组件初始化和日志配置更新用此名称标识管理进程。
  static constexpr auto kName = "Mgmtd";
  // 通用启动器把此类型传给配置读取器，限定要查询的模板前缀。
  static constexpr auto kNodeType = flat::NodeType::MGMTD;

  // 应用配置提供本机节点编号，启动器据此构造基础身份。
  using AppConfig = core::ServerAppConfig;
  // 在读取远端模板前，从本地启动配置取得集群和后端连接参数。
  using LauncherConfig = MgmtdLauncherConfig;
  // 管理节点通过此类型直接访问配置库，并在启动时移交引擎。
  using RemoteConfigFetcher = MgmtdConfigFetcher;
  // 让两阶段应用按本类声明的配置类型和读取器实例化通用启动器。
  using Launcher = core::ServerLauncher<MgmtdServer>;

  // 与下方服务器配置并列的公共配置负责日志、内存等进程级设置。
  using CommonConfig = ApplicationBase::Config;
  // 两阶段应用持有这份配置，网络基类和管理操作分别引用其中的子配置。
  class Config : public ConfigBase<Config> {
    // 服务默认注册到首个名称匹配的组，未匹配时落到首组，管理请求的分流回调固定装在首组。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &c) {
      // 预先分配两个服务组，下面分别设置管理协议和 Core 协议的监听参数。
      c.set_groups_length(2);
      // 首组沿用服务组默认的 RDMA 传输，在 8000 端口接收管理请求。
      c.groups(0).listener().set_listen_port(8000);
      // 按服务名把管理 RPC 映射到安装心跳和路由分流规则的首组。
      c.groups(0).set_services({"Mgmtd"});

      // 第二组显式选择 TCP，Core 请求走该组自己的监听器。
      c.groups(1).set_network_type(net::Address::TCP);
      // 将 Core 的默认监听端口设为 9000，随服务组地址写入节点信息。
      c.groups(1).listener().set_listen_port(9000);
      // 网络基类据此为第二组选择独立线程池组，隔离管理请求的执行负载。
      c.groups(1).set_use_independent_thread_pool(true);
      // 注册 Core 服务时按这个名称找到第二组。
      c.groups(1).set_services({"Core"});
    });
    // 管理操作读取这里的租约和心跳等参数，两个专用池也分别引用其中的配置。
    CONFIG_OBJ(service, MgmtdConfig);
  };

  // 构造时借用应用持有的配置，调用方须使配置存活到服务器销毁。
  explicit MgmtdServer(const Config &config);
  // 在派生成员销毁前执行停机流程，避免网络回调继续访问已释放的成员。
  ~MgmtdServer() override;

  // 保留基类启动重载，直接调用该重载前仍需满足引擎已就绪的条件。
  using net::Server::start;
  // setup 成功后接管启动阶段的引擎，返回成功表示各服务组已启动，主节点身份仍由租约决定。
  Result<Void> start(const flat::AppInfo &info, std::shared_ptr<kv::IKVEngine> kvEngine);

  // 基类填好服务组地址后调用此钩子，失败时不再启动各组。
  Result<Void> beforeStart() final;

  // 基类停止所有服务组后调用此钩子，此时后台执行器仍可供任务收尾。
  Result<Void> afterStop() final;

  // The pool a Mgmtd method is admitted through (nullptr = not pooled). Installed as the coroutines
  // pool getter in beforeStart(); separate so that a test can assert the mapping.
  // 调用方先确认服务号，再按方法号借用专用池，空指针表示由处理器按常规上限接收请求。
  DynamicCoroutinesPool *poolForMethod(uint16_t methodId);

  // Test-only: the pools themselves, to assert the mapping above without a live net layer.
  DynamicCoroutinesPool &heartbeatPoolForTest() { return heartbeatPool_; }
  DynamicCoroutinesPool &routingInfoPoolForTest() { return routingInfoPool_; }

 private:
  // 引用应用中的服务器配置，使操作对象和协程池能读取同一份运行参数。
  const Config &config_;

  // 接收读取器移交的共享引用，并与管理运行环境共用同一个 KV 后端。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 管理 RPC 和 Core 鉴权回调借用此对象，各组停止处理请求后才析构它并等待后台任务退出。
  std::unique_ptr<MgmtdOperator> mgmtdOperator_;

  // 有应用实例时与环境及网络服务组共享 Core 服务，配置回调另持弱引用。
  std::shared_ptr<core::NewCoreService> coreService_;

  // 心跳单独占用队列与协程额度，路由查询积压不会占满该队列。
  DynamicCoroutinesPool heartbeatPool_;
  // 普通路由查询在此限制并发和排队数量，从节点向主节点的确认请求不入此池。
  DynamicCoroutinesPool routingInfoPool_;

  friend class testing::MgmtdTestHelper;
};

}  // namespace hf3fs::mgmtd
