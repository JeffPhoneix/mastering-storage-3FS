#include "ec_worker/service/EcWorkerServer.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>

#include "common/app/ApplicationBase.h"
#include "ec_worker/service/EcWorkerService.h"
#include "fbs/mgmtd/HeartbeatInfo.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::ec_worker::server {
// 应用完成配置加载后构造服务器，此时尚未启动任何纠删扫描。
EcWorkerServer::EcWorkerServer(const Config &config)
    // 网络基类根据 base 子树建立服务组和线程池配置。
    : net::Server(config.base()),
      // 保留完整配置的引用，启动阶段还要读取 service 子树。
      config_(config) {}

// 析构体只记录销毁事件，正常停机由应用在释放服务器前发起。
EcWorkerServer::~EcWorkerServer() { XLOGF(INFO, "Destroying EcWorkerServer"); }

// 网络框架已填入节点和服务组信息，在启动各组之前同步完成依赖初始化。
Result<Void> EcWorkerServer::beforeStart() {
  // 仅当尚无出站网络客户端时才分配并启动它。
  if (!backgroundClient_) {
    // 管理 RPC 使用独立的后台客户端配置创建连接上下文。
    backgroundClient_ = std::make_unique<net::Client>(config_.service().background_client());
    // 网络启动失败就向 Server::start 返回错误，后续管理桩尚未创建。
    RETURN_ON_ERROR(backgroundClient_->start());
  }

  // 缺少管理客户端时才创建桩工厂，已有实例也会在下方重新绑定心跳回调。
  if (!mgmtdClient_) {
    // 桩工厂按目标地址列表向后台客户端索取通信上下文，捕获的服务器须在调用期间存活。
    auto ctxCreator = [this](net::AddressList addr) { return backgroundClient_->serdeCtx(std::move(addr)); };
    // 创建运行期管理客户端，后面的存储客户端和协调器共享它的路由。
    mgmtdClient_ = std::make_shared<::hf3fs::client::MgmtdClient>(
        // 使用启动阶段确定的集群标识构造管理请求。
        appInfo().clusterId,
        // 把上下文创建器移交给真实 RPC 桩工厂，按管理节点地址创建服务桩。
        std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator)),
        // 从业务配置读取管理服务地址及心跳、刷新等运行参数。
        config_.service().mgmtd_client());
  }

  // Core 通过应用指针访问配置，管理员校验回调持有管理客户端以验证调用身份。
  coreService_ = std::make_shared<core::NewCoreService>(appInfo().app, core::configAdminValidator(mgmtdClient_));
  // 反向回调只捕获弱引用，避免管理客户端经监听器与 Core 相互保活。
  std::weak_ptr<core::NewCoreService> weakCoreService = coreService_;
  // 将节点身份和服务组信息交给管理客户端构造心跳。
  mgmtdClient_->setAppInfoForHeartbeat(appInfo());
  // 心跳成功后序号已递增，若监听器返回错误，下次心跳仍上报旧配置版本。
  mgmtdClient_->setServerConfigListener(
      // 管理端下发配置正文，并将版本号作为此次更新的描述。
      [weakCoreService](const String &configContent, const String &configDesc) -> Result<Void> {
        // 临时取得强引用，使 Core 在本次配置更新结束前保持存活。
        if (auto coreService = weakCoreService.lock()) {
          // Core 持锁检查推送权限，指定配置文件或使用本地默认配置时返回 kCannotPushConfig。
          return coreService->updateConfig(configContent, configDesc);
        } else {
          // Core 已销毁时明确报告更新失败，避免将未生效的版本确认为已应用。
          return makeError(StatusCode::kConfigUpdateFailed, "core service is dead!");
        }
      });
  // 心跳另行读取运行配置与预期配置的比对状态，更新成功也可能报 DIRTY。
  mgmtdClient_->setServerConfigStatusGetter([weakCoreService]() -> ConfigStatus {
    // 只在查询期间持有 Core，避免停机后访问失效对象。
    if (auto coreService = weakCoreService.lock()) {
      // Core 持有与更新路径相同的应用互斥锁读取状态，心跳不会读到更新中的记录。
      return coreService->getConfigStatus();
    } else {
      // 查询时 Core 已失效则回报默认正常状态，此分支不执行配置更新。
      return ConfigStatus::NORMAL;
    }
  });
  // 设置纠删节点专用的心跳载荷，供管理端区分节点角色。
  mgmtdClient_->updateHeartbeatPayload(flat::EcWorkerHeartbeatInfo{});
  // 在随机选取的后台执行器上启动管理请求循环，传入 false 暂缓周期任务。
  folly::coro::blockingWait(mgmtdClient_->start(&tpg().bgThreadPool().randomPick(), /*startBackground=*/false));
  // 在创建依赖路由的客户端前等待首次刷新结果。
  auto mgmtdClientRefreshRes =
      // 按非强制方式请求路由，并用启动原因标识这次刷新。
      folly::coro::blockingWait(mgmtdClient_->refreshRoutingInfo(/*force=*/false, "ec_worker_startup"));
  // 初始刷新失败走致命日志路径，不能继续用缺失的路由启动扫描。
  XLOGF_IF(FATAL,
           !mgmtdClientRefreshRes,
           "Failed to refresh initial routing info! Res: {}",
           mgmtdClientRefreshRes.error());
  // 用同一个管理客户端构造服务端适配器，避免存储路径另建路由缓存。
  mgmtdClientForServer_ = std::make_shared<::hf3fs::client::MgmtdClientForServer>(mgmtdClient_);

  // 以主机名参与生成随机客户端标识，工厂在返回前还会启动选中的存储实现。
  storageClient_ = storage::client::StorageClient::create(ClientId::random(appInfo().hostname),
                                                          // 默认实现为后台扫描需要的 Blob 客户端。
                                                          config_.service().storage_client(),
                                                          // 存储客户端借用适配器查询路由，适配器须比它存活更久。
                                                          *mgmtdClientForServer_,
                                                          // 从服务器后台线程池选取执行器供存储客户端启动。
                                                          &tpg().bgThreadPool().randomPick());
  // 工厂创建或启动失败会返回空指针，此检查无法识别成功启动的非 Blob 实现。
  XLOGF_IF(FATAL, !storageClient_, "Failed to create storage client!");

  // 构造操作器即启动转换、重同步、回收和校验任务，无需等待 echo 请求。
  operator_ = std::make_unique<EcWorkerOperator>(*this, config_.service());

  // 在注册服务前取出本节点信息核对身份。
  auto appInfo = this->appInfo();
  // 节点编号无效会触发致命日志，此检查位于操作器创建之后。
  XLOGF_IF(FATAL, !appInfo.nodeId, "Invalid nodeId {}", appInfo.nodeId);
  // 未匹配到 EcWorkerSerde 时，Server::start 将 kInvalidServiceName 传回两阶段应用，应用按致命错误终止启动。
  RETURN_ON_ERROR(addSerdeService(std::make_unique<EcWorkerService>(*operator_), true));
  // 共享注册 Core，未匹配名称时默认回退到首组，注册错误直接返回。
  RETURN_ON_ERROR(addSerdeService(coreService_));
  // 两项注册都成功后才启动管理端周期任务，等待启动完成并不代表首个心跳已成功。
  folly::coro::blockingWait(mgmtdClient_->startBackgroundTasks());

  // 依赖和服务注册已就绪，网络基类接下来逐组启动监听服务。
  return Void{};
}

// 先停止会提交存储请求的后台任务，此时服务组和客户端仍在。
Result<Void> EcWorkerServer::beforeStop() {
  // 同步等待停机协程，先请求取消编码并等扫描退出，避免遍历协调器表时重同步扫描仍在增删表项。
  operator_->stop().scheduleOn(&tpg().procThreadPool().randomPick()).start().wait();
  // 停止协程返回后销毁操作器，尚未停掉的回显接口不会访问其引用。
  operator_.reset();
  // 允许网络基类继续逐组停止并等待服务退出。
  return Void{};
}

// 服务组已全部停止，趁服务器线程池仍在运行时关闭出站依赖。
Result<Void> EcWorkerServer::afterStop() {
  // 仅在存储客户端已创建时执行其停止流程。
  if (storageClient_) {
    // 先停用依赖管理路由的存储客户端，再关闭管理请求循环。
    storageClient_->stop();
    storageClient_.reset();
  }
  // 把异步管理客户端的停止流程接入同步钩子，等待结束后才能拆除底层网络。
  folly::coro::blockingWait([this]() -> CoTask<void> {
    // 没有管理客户端时跳过请求队列和周期任务的收尾。
    if (mgmtdClient_) {
      // 等待在途鉴权和异步刷新结束，再等管理请求循环退出并停止周期任务。
      co_await mgmtdClient_->stop();
      // 释放直接引用，服务端适配器和 Core 校验器仍可持有已停止的客户端。
      mgmtdClient_.reset();
    }
  }());
  // 管理请求循环已退出，桩工厂不再需要从后台客户端取得通信上下文。
  if (backgroundClient_) {
    // 等待出站网络客户端停机，避免在管理请求仍使用通信资源时提前回收。
    backgroundClient_->stopAndJoin();
    backgroundClient_.reset();
  }
  // 交还控制权，由网络基类继续停止共享和独立线程池。
  return Void{};
}

}  // namespace hf3fs::ec_worker::server
