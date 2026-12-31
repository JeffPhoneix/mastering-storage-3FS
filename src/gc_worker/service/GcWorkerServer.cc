#include "gc_worker/service/GcWorkerServer.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>

#include "common/app/ApplicationBase.h"
#include "fbs/mgmtd/HeartbeatInfo.h"
#include "gc_worker/service/GcWorkerService.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::gc_worker::server {
// 将监听组配置交给网络基类，同时保留完整配置供业务启动使用。
GcWorkerServer::GcWorkerServer(const Config &config)
    : net::Server(config.base()),
      config_(config) {}

// 销毁时仅记录生命周期，实际停机等待在停止钩子内完成。
GcWorkerServer::~GcWorkerServer() { XLOGF(INFO, "Destroying GcWorkerServer"); }

// 网络框架已填好节点信息，此时建立出站依赖并注册入站服务。
Result<Void> GcWorkerServer::beforeStart() {
  // 已有后台网络客户端时直接复用。
  if (!backgroundClient_) {
    // 用后台网络参数创建管理端请求所需的连接客户端。
    backgroundClient_ = std::make_unique<net::Client>(config_.service().background_client());
    // 网络启动失败即返回，后续管理端桩无法使用该连接。
    RETURN_ON_ERROR(backgroundClient_->start());
  }

  // 仅在尚未持有管理客户端时安装真实远端桩。
  if (!mgmtdClient_) {
    // 桩按传入的地址列表创建调用上下文，闭包借用服务器的网络客户端。
    auto ctxCreator = [this](net::AddressList addr) { return backgroundClient_->serdeCtx(std::move(addr)); };
    // 以应用所属集群和运行期管理配置创建路由与心跳客户端。
    mgmtdClient_ = std::make_shared<::hf3fs::client::MgmtdClient>(
        appInfo().clusterId,
        std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator)),
        config_.service().mgmtd_client());
  }

  // 核心服务通过管理客户端校验配置管理员身份。
  coreService_ = std::make_shared<core::NewCoreService>(appInfo().app, core::configAdminValidator(mgmtdClient_));
  // 后续回调不延长核心服务寿命，调用时再尝试取得强引用。
  std::weak_ptr<core::NewCoreService> weakCoreService = coreService_;
  // 在启动心跳之前写入节点身份和已配置的服务组。
  mgmtdClient_->setAppInfoForHeartbeat(appInfo());
  // 将管理端下发的配置正文和描述交给应用更新。
  mgmtdClient_->setServerConfigListener(
      [weakCoreService](const String &configContent, const String &configDesc) -> Result<Void> {
        // 临时强引用覆盖更新过程，避免访问已销毁的服务。
        if (auto coreService = weakCoreService.lock()) {
          // 将核心服务的校验和应用结果直接反馈给管理客户端。
          return coreService->updateConfig(configContent, configDesc);
        } else {
          // 核心服务已释放时显式报告配置更新失败。
          return makeError(StatusCode::kConfigUpdateFailed, "core service is dead!");
        }
      });
  // 心跳需要按需读取当前配置状态。
  mgmtdClient_->setServerConfigStatusGetter([weakCoreService]() -> ConfigStatus {
    // 读取期间保留核心服务，避免弱引用在取值前失效。
    if (auto coreService = weakCoreService.lock()) {
      // 返回应用当前报告的状态。
      return coreService->getConfigStatus();
    } else {
      // 核心服务不存在时此查询按正常状态回退。
      return ConfigStatus::NORMAL;
    }
  });
  // 用回收节点专用的空载荷标识心跳类型。
  mgmtdClient_->updateHeartbeatPayload(flat::GcWorkerHeartbeatInfo{});
  // 在后台线程池启动管理客户端，同步等待启动协程返回。
  folly::coro::blockingWait(mgmtdClient_->start(&tpg().bgThreadPool().randomPick()));
  // 等待非强制刷新返回，之后扫描器和同步盘跟踪器直接对路由指针调用 raw()。
  auto mgmtdClientRefreshRes =
      folly::coro::blockingWait(mgmtdClient_->refreshRoutingInfo(/*force=*/false, "gc_worker_startup"));
  // 初始刷新失败按致命错误处理，无法继续初始化扫描依赖。
  XLOGF_IF(FATAL,
           !mgmtdClientRefreshRes,
           "Failed to refresh initial routing info! Res: {}",
           mgmtdClientRefreshRes.error());
  // 让后续存储访问共用已经启动的管理连接和路由。
  mgmtdClientForServer_ = std::make_shared<::hf3fs::client::MgmtdClientForServer>(mgmtdClient_);

  // Lightweight StorageClient for spaceInfo queries (capacity computation).
  // 用主机名派生随机客户端标识，并给空间查询客户端分配后台执行器。
  storageClient_ = storage::client::StorageClient::create(ClientId::random(appInfo().hostname),
                                                          config_.service().storage_client(),
                                                          *mgmtdClientForServer_,
                                                          &tpg().bgThreadPool().randomPick());
  // 空间客户端创建失败时终止启动。
  XLOGF_IF(FATAL, !storageClient_, "Failed to create storage client!");

  // KvCacheClient for blob listing and removal.
  // 对象客户端复用存储配置和服务端管理适配器。
  kvCacheClient_ = std::make_shared<kvcache::KvCacheClient>(config_.service().kvcache_client(),
                                                            config_.service().storage_client(),
                                                            *mgmtdClientForServer_);
  // 将后台执行器的保活令牌交给对象客户端启动其内部任务。
  auto kvStartRes = kvCacheClient_->start(folly::getKeepAliveToken(tpg().bgThreadPool().randomPick()));
  // 启动失败时尚未建立扫描管理对象。
  if (!kvStartRes) {
    XLOGF(ERR, "Failed to start KvCacheClient: {}", kvStartRes.error());
    // 把原始错误传回网络启动流程，阻止服务组正常启动。
    return makeError(kvStartRes.error());
  }

  // 构造时即调度首轮扫描，后面的服务注册即使失败，周期任务也已提交。
  operator_ = std::make_unique<GcWorkerOperator>(*this, config_.service());

  // 读取当前应用身份供注册前校验。
  auto appInfo = this->appInfo();
  // 节点号无效时按致命错误处理。
  XLOGF_IF(FATAL, !appInfo.nodeId, "Invalid nodeId {}", appInfo.nodeId);
  // 严格匹配回收服务组，找不到对应服务名时向上传递注册错误。
  RETURN_ON_ERROR(addSerdeService(std::make_unique<GcWorkerService>(*operator_), true));
  // 核心服务按默认策略注册，未匹配组名时允许落到首组。
  RETURN_ON_ERROR(addSerdeService(coreService_));

  // 两个服务均已注册，后续由网络基类启动监听组。
  return Void{};
}

// 在处理线程池仍可执行任务时同步等待扫描管理对象停机。
Result<Void> GcWorkerServer::beforeStop() {
  // 调度停止协程并等待其结束，期间后台线程可继续完成退出流程。
  operator_->stop().scheduleOn(&tpg().procThreadPool().randomPick()).start().wait();
  // 此处使状态查询借用的引用失效，基类要等本钩子返回才逐组停止并等待在途请求。
  operator_.reset();
  // 返回后由网络基类依次停止各服务组。
  return Void{};
}

// 服务组退出后先截断配置更新来源，再释放各客户端资源。
Result<Void> GcWorkerServer::afterStop() {
  // Stop mgmtd client FIRST to ensure no more config updates can arrive.
  // This prevents a deadlock where kvCacheClient_->stop() tries to remove a
  // ConfigCallbackGuard (acquiring ConfigBase::mutex_) while a concurrent
  // config update holds the same mutex during callback execution.
  // 将异步停止管理客户端的过程接到同步停机钩子上。
  folly::coro::blockingWait([this]() -> CoTask<void> {
    // 只有已创建的管理客户端需要等待停止。
    if (mgmtdClient_) {
      // 先等管理端后台活动退出，避免配置回调与注销过程争用配置锁。
      co_await mgmtdClient_->stop();
      // 放弃服务器的直接引用，适配器仍可能持有该对象。
      mgmtdClient_.reset();
    }
  }());
  // 对象客户端存在时先关闭其内部活动。
  if (kvCacheClient_) {
    // 此时管理端已停，可注销配置回调。
    kvCacheClient_->stop();
    // 释放服务器持有的对象客户端引用。
    kvCacheClient_.reset();
  }
  // 单独检查空间查询客户端的生命周期。
  if (storageClient_) {
    // 停止独立的存储访问客户端。
    storageClient_->stop();
    // 归还空间查询客户端的共享引用。
    storageClient_.reset();
  }
  // 最后检查供管理端桩使用的出站网络资源。
  if (backgroundClient_) {
    // 等待网络线程退出后才允许销毁客户端。
    backgroundClient_->stopAndJoin();
    // 释放服务器独占的网络实例。
    backgroundClient_.reset();
  }
  // 返回后基类继续停止服务器线程池。
  return Void{};
}

}  // namespace hf3fs::gc_worker::server
