#include "migration/service/Server.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>

#include "common/app/ApplicationBase.h"
#include "core/service/CoreService.h"
#include "migration/service/Service.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::migration::server {
// 应用创建服务时先确定监听组与客户端身份，出站连接留到启动钩子准备。
MigrationServer::MigrationServer(const MigrationServer::Config &config)
    // 基类按各组的配置选择线程池并构造服务组，供随后 setup 使用。
    : net::Server(config.base()),
      // 保留完整配置以便在服务组准备好后初始化客户端。
      config_(config),
      // 生成本实例的随机标识，后续用其 UUID 的十六进制文本标识管理会话。
      clientId_(ClientId::random()) {}

// 此处仅记录析构，正常停服时客户端的异步收尾已在 afterStop 中完成。
MigrationServer::~MigrationServer() { XLOGF(INFO, "Destroying MigrationServer"); }

// Server::start 已写入应用信息，只有本钩子成功返回后才会逐组启动监听服务。
Result<Void> MigrationServer::beforeStart() {
  // 成员为空时才创建并启动出站客户端，已有实例会跳过整个启动分支。
  if (!backgroundClient_) {
    // 将网络客户端保存在服务对象上，供稍后创建的管理端存根反复取用。
    backgroundClient_ = std::make_unique<net::Client>(config_.background_client());
    // 网络组件启动失败就把原错误交回基类，此时成员已赋值且尚未注册迁移服务。
    RETURN_ON_ERROR(backgroundClient_->start());
  }

  // 读取应用从公共配置填入的集群标识，限定管理请求所属的集群。
  auto appInfo = this->appInfo();
  // 严格按 MigrationSerde 匹配服务组，找不到时返回 kInvalidServiceName 并中止启动。
  RETURN_ON_ERROR(addSerdeService(std::make_unique<MigrationService>(), true));

  // 管理客户端通过工厂为选中的管理节点创建实际发送 RPC 的存根。
  auto stubFactory = std::make_unique<hf3fs::stubs::RealStubFactory<hf3fs::mgmtd::MgmtdServiceStub>>(
      // 工厂保存创建回调，等确定目标地址后再构造调用上下文。
      hf3fs::stubs::ClientContextCreator{
          // 回调借用当前服务，把同一节点的候选地址交给后台客户端选择和切换。
          [this](net::AddressList addr) { return backgroundClient_->serdeCtx(std::move(addr)); }});
  // 让 Core 配置鉴权和客户端会话共享同一份管理端路由及连接能力。
  auto client =
      // 管理客户端接管存根工厂，按本集群标识和管理端配置发起请求。
      std::make_shared<hf3fs::client::MgmtdClient>(appInfo.clusterId, std::move(stubFactory), config_.mgmtd_client());
  // 注册带热更新鉴权回调的 Core 服务，未匹配组名时回退到首组，注册失败则直接返回。
  RETURN_ON_ERROR(addSerdeService(std::make_unique<core::CoreService>(core::configAdminValidator(client))));
  // 将本地共享引用移入客户端角色的包装器，鉴权回调仍持有另一份引用。
  auto mgmtdClient = std::make_unique<hf3fs::client::MgmtdClientForClient>(std::move(client));

  // 物理机名优先取 NODE_NAME，缺失时依次尝试 HOSTNAME 和系统主机名。
  auto physicalHostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
  // 无法取得会话的主机标识时停止初始化，避免解引用失败结果。
  if (!physicalHostnameRes) {
    XLOGF(ERR, "getHostname(true) failed: {}", physicalHostnameRes.error());
    // 日志保留底层错误，启动方收到统一的配置错误。
    return makeError(StatusCode::kInvalidConfig);
  }

  // 描述字段取容器视角的名称，跳过 NODE_NAME，允许同一物理机上的实例显示不同名称。
  auto containerHostnameRes = SysResource::hostname(/*physicalMachineName=*/false);
  // 即使物理机名可用，容器名查询失败也不启动管理客户端。
  if (!containerHostnameRes) {
    XLOGF(ERR, "getHostname(false) failed: {}", containerHostnameRes.error());
    // 将第二次主机名查询的失败同样归为启动配置错误。
    return makeError(StatusCode::kInvalidConfig);
  }

  // 在调度自动续期前原子发布会话载荷，供 ExtendClientSession 操作读取客户端标识和数据。
  mgmtdClient->setClientSessionPayload({clientId_.uuid.toHexString(),
                                        // 以客户端身份续期，区别于服务节点心跳。
                                        flat::NodeType::CLIENT,
                                        // 打包管理端记录的主机、进程描述、服务组和版本信息。
                                        flat::ClientSessionData::create(
                                            // 物理机名作为通用标识，同一主机上的实例仍有各自的客户端 UUID。
                                            /*universalId=*/*physicalHostnameRes,
                                            // 用迁移前缀和容器名标明该会话的来源。
                                            /*description=*/fmt::format("Migration: {}", *containerHostnameRes),
                                            // 会话不公布监听组，即使本地已注册迁移和 Core 服务。
                                            /*serviceGroups=*/std::vector<flat::ServiceGroupInfo>{},
                                            // 从当前程序的版本信息生成随会话上报的发布版本。
                                            flat::ReleaseVersion::fromVersionInfo()),
                                        // 续期请求使用默认用户信息，不继承某次迁移请求的身份。
                                        flat::UserInfo{}});
  // 等待管理客户端在后台执行器上安排工作队列和周期任务，此时尚不能断定首次续期已获确认。
  folly::coro::blockingWait(mgmtdClient->start(&backgroundClient_->tpg().bgThreadPool().randomPick()));
  // 先保存已启动的包装器，后续存储客户端创建失败时该成员仍然存在。
  mgmtdClient_ = std::move(mgmtdClient);

  // 用会话对应的客户端标识创建并启动存储客户端，返回的共享指针仅在本函数内持有。
  auto storageClient = storage::client::StorageClient::create(clientId_,
                                                              // 工厂按配置选择具体存储实现。
                                                              config_.storage_client(),
                                                              // 将已启动的管理接口借给存储实现获取集群路由。
                                                              *mgmtdClient_,
                                                              // 从后台线程池选取执行器传给存储实现的启动方法。
                                                              &backgroundClient_->tpg().bgThreadPool().randomPick());
  // 工厂未选中实现或所选实现启动失败时都会返回空指针。
  if (!storageClient) {
    XLOGF(ERR, "Failed to create storage client!");
    // 向上报告配置错误，本分支不回滚已注册的服务或已启动的管理客户端。
    return makeError(StatusCode::kInvalidConfig);
  }

  // 返回时释放局部存储客户端引用，已注册的 MigrationService 没有接收该指针。
  return Void{};
}

// 基类已停止各服务组，先等待管理任务退出，再关闭它们使用的出站网络和线程池。
Result<Void> MigrationServer::afterStop() {
  // 同步停服钩子必须等协程完成，才能继续拆除后台执行器。
  folly::coro::blockingWait([this]() -> CoTask<void> {
    // 只有启动阶段已把包装器交给服务对象时才需要停掉管理任务。
    if (mgmtdClient_) {
      // 等待在途鉴权、异步路由刷新、队列退出通知及周期任务收尾。
      co_await mgmtdClient_->stop();
      // 释放会话包装器，Core 鉴权回调仍可能持有底层管理客户端。
      mgmtdClient_.reset();
    }
  }());
  // 后台客户端在管理包装器之前创建，两者需要分别判空。
  if (backgroundClient_) {
    // 等待连接探测、请求处理、网络收发和客户端线程池停止。
    backgroundClient_->stopAndJoin();
    // 待后台工作结束后释放网络实例，后续不能再通过存根工厂创建调用上下文。
    backgroundClient_.reset();
  }
  // 客户端收尾完成后，基类继续停止服务端的两组线程池。
  return Void{};
}

}  // namespace hf3fs::migration::server
