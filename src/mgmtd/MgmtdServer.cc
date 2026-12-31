#include "MgmtdServer.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>

#include "common/app/ApplicationBase.h"
#include "common/serde/MessagePacket.h"
#include "core/app/ServerEnv.h"
#include "core/service/CoreService.h"
#include "fbs/mgmtd/MgmtdServiceBase.h"
#include "fdb/HybridKvEngine.h"
#include "service/MgmtdService.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::mgmtd {

// 应用完成配置渲染后构造服务器，此时只建立服务组与协程池，尚未启动请求处理。
MgmtdServer::MgmtdServer(const Config &config)
    // 基类按网络配置构造各服务组，并为每组选择共享或独立线程池。
    : net::Server(config.base()),
      // 保留完整配置的引用，供两个池和稍后创建的管理操作对象使用。
      config_(config),
      // 心跳池单独读取线程数、协程数和队列容量，避免与路由查询争用同一批工作协程。
      heartbeatPool_(config_.service().coroutines_pool_heartbeat(), "MgmtdHeartbeatPool"),
      // 路由池按自己的配置创建执行器和有界队列，实际并发额度在启动钩子中启用。
      routingInfoPool_(config_.service().coroutines_pool_routing_info(), "MgmtdRoutingInfoPool") {}

// 应用正常停机后析构仍会再调用一次，基类用原子停止标记避免重复清理。
MgmtdServer::~MgmtdServer() { stopAndJoin(); }

// 首组处理器在接收管理协议包时调用这里，返回值同时决定是否绕过处理器的并发上限。
DynamicCoroutinesPool *MgmtdServer::poolForMethod(uint16_t methodId) {
  // 方法号取自管理协议定义，只有在服务号已匹配后才能解释。
  switch (methodId) {
    // 节点心跳关系到存活判定，需要与大批路由刷新请求分开排队。
    case MgmtdServiceBase<>::heartbeatMethodId:
      // 返回服务器持有的心跳池，处理器仅借用该指针投递请求。
      return &heartbeatPool_;
    // 客户端查询路由可能需要返回整份快照，集中重连时在专用池限制并发。
    case MgmtdServiceBase<>::getRoutingInfoMethodId:
      // 处理器尝试非阻塞入队，队列满时返回 kRequestRefused，不再转投普通执行器。
      return &routingInfoPool_;
    // Deliberately not pooled: the confirmation round of a follower's RoutingInfoRelay, at most one
    // in flight per follower, answers for all the requests waiting there. In the routing info pool
    // it would be refused along with a herd of clients, and every request waiting for it would go
    // back to the primary; under the processing limit it is only refused when the whole server is.
    // 从节点一次确认可唤醒多笔等待中的查询，避免它与客户端查询一起被路由池拒绝。
    case MgmtdServiceBase<>::getRoutingInfoForRelayMethodId:
      // 确认请求仍受处理器的停机检查和全局处理数量上限约束。
      return nullptr;
    // 其余管理方法没有单独预留协程额度。
    default:
      // 让处理器沿普通执行路径调度这些请求。
      return nullptr;
  }
}

// 基类在启动各服务组之前调用这里，先备齐请求处理和后台任务共用的依赖。
Result<Void> MgmtdServer::beforeStart() {
  // 环境由管理状态共享持有，启动函数退出后仍可访问其中的服务和回调。
  auto env = std::make_shared<core::ServerEnv>();
  // 复制基类已补入监听地址的节点信息，供管理状态识别本机及所属集群。
  env->setAppInfo(appInfo());
  // 缺少引擎就无法读取租约和持久化状态，直接终止启动。
  XLOGF_IF(FATAL, !kvEngine_, "Should construct kv engine before server");
  // 环境再持有一份引擎引用，使后台事务与启动查询访问相同的库。
  env->setKvEngine(kvEngine_);
  // 用服务器的通信上下文创建管理客户端工厂，供从节点向主节点发起路由确认。
  env->setMgmtdStubFactory(std::make_shared<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(serdeCtxCreator()));
  // 后台任务借用主线程池组的执行器，基类会在 afterStop 返回后再关闭它。
  env->setBackgroundExecutor(&tpg().bgThreadPool());
  // Both Core services run only while this server's mgmtd operator is alive.
  // 两种 Core 实现共用延迟执行的鉴权回调，捕获的服务器必须覆盖所有在途调用。
  auto validateAdmin = [this](uint32_t peerIP, const flat::UserInfo &user, Duration budget) {
    // 用对端地址核对登记的服务节点，未获确认时在剩余时间预算内校验用户的管理员令牌。
    return mgmtdOperator_->authorizeConfigUpdate(peerIP, user, budget);
  };
  // 两阶段应用会把自身写入节点信息，有此指针才能直接访问应用实例的配置。
  if (appInfo().app) {
    // 把应用指针和鉴权回调交给实例级 Core 服务，供配置 RPC 使用。
    coreService_ = std::make_shared<core::NewCoreService>(appInfo().app, validateAdmin);
    // 环境查询配置状态时也走此实例，读取与热更新相同的配置记录。
    env->setCoreService(coreService_);
    // 给下方两个回调保留弱引用，单独复制回调不会延长服务寿命。
    std::weak_ptr<core::NewCoreService> weakCoreService = coreService_;
    // SetConfig 写库成功后通过此回调尝试本机热更新，更新失败不会撤销已提交的版本。
    env->setConfigUpdater([weakCoreService](const String &configContent, const String &configDesc) -> Result<Void> {
      // 每次调用先提升为强引用，使服务在本次更新返回前保持存活。
      if (auto coreService = weakCoreService.lock()) {
        // 服务在应用互斥锁内检查是否允许推送并更新配置，成功后通知应用保存配置。
        return coreService->updateConfig(configContent, configDesc);
      // 弱引用失效时已经没有可接收正文的应用服务。
      } else {
        // 向调用方报告更新失败，避免把未应用的版本当成本机已生效版本。
        return makeError(StatusCode::kConfigUpdateFailed, "core service is dead!");
      }
    });
    // 另行提供只校验配置的回调，传入与更新接口相同的正文和描述。
    env->setConfigValidater([weakCoreService](const String &configContent, const String &configDesc) -> Result<Void> {
      // 取得临时强引用后才能访问该服务绑定的应用配置。
      if (auto coreService = weakCoreService.lock()) {
        // 与更新共用应用互斥锁，按节点信息渲染并验证变更，不发布新配置。
        return coreService->validateConfig(configContent, configDesc);
      // 服务已经销毁时无法再按该应用的配置规则验证。
      } else {
        // 返回明确的配置更新错误，调用方不能把缺少校验对象视为通过。
        return makeError(StatusCode::kConfigUpdateFailed, "core service is dead!");
      }
    });
    // 按服务名注册实例级 Core 服务，注册失败立即返回，后续管理服务尚未启动。
    RETURN_ON_ERROR(addSerdeService(coreService_));
  // 没有应用实例指针时改由 ApplicationBase 提供进程级配置接口。
  } else {
    // 让管理状态经静态入口提交本机配置更新。
    env->setConfigUpdater(ApplicationBase::updateConfig);
    // 配套使用静态校验入口，避免解引用空的应用指针。
    env->setConfigValidater(ApplicationBase::validateConfig);
    // 传统 Core 服务使用同一鉴权回调，注册失败则中止后续初始化。
    RETURN_ON_ERROR(addSerdeService(std::make_unique<core::CoreService>(validateAdmin)));
  }

  // 把环境移入管理操作对象，由其创建共享业务状态和依赖该状态的后台任务。
  mgmtdOperator_ = std::make_unique<MgmtdOperator>(std::move(env), config_.service(), serdeCtxCreator());
  // 管理服务只保存操作对象的引用，注册出错时直接返回，不再启动协程池。
  RETURN_ON_ERROR(addSerdeService(std::make_unique<MgmtdService>(*mgmtdOperator_)));

  // 按心跳配置启用工作协程，失败时不继续启动路由池。
  RETURN_ON_ERROR(heartbeatPool_.start());
  // 路由池启动失败会把错误交回基类，此处没有就地回滚已启动的心跳池。
  RETURN_ON_ERROR(routingInfoPool_.start());

  // Pooled requests bypass the global processing limit; each pool's bounded
  // queue is their only admission control.  Heartbeats are liveness-critical
  // and must not be starved under overload; routing info fetches are the most
  // expensive RPCs, so a thundering herd is refused fast at the pool instead
  // of occupying the whole processor budget.
  // 仅给首组安装分流回调，处理器仍统计池内在途请求，停机时会等待计数归零。
  groups().front()->setCoroutinesPoolGetter([this](const serde::MessagePacket<> &packet) -> DynamicCoroutinesPool * {
    // 方法号只在服务内部唯一，首组还可能接收按默认规则注册的其他服务。
    if (packet.serviceId != MgmtdServiceBase<>::kServiceID) {
      // 其他服务使用处理器的普通并发限制，不占管理专用队列。
      return nullptr;
    }
    // 按包头方法号选择队列，入队成功只代表已接收，业务响应由后续服务协程生成。
    return poolForMethod(packet.methodId);
  });

  // 先启动续租并等待首轮完成信号，最多等两个续租间隔，超时仍继续安排心跳等任务。
  mgmtdOperator_->start();
  // 允许基类继续启动各服务组，此时不保证本节点已经取得主租约。
  return Void{};
}

// 各组已停止监听并等待在途处理结束，此时可以释放服务回调借用的管理对象。
Result<Void> MgmtdServer::afterStop() {
  // 析构操作对象会同步等待后台任务全部停止，避免它们在管理状态销毁后继续运行。
  mgmtdOperator_.reset();  // stop all background tasks
  // 心跳池停用配置回调并等待工作协程和执行器退出。
  heartbeatPool_.stopAndJoin();
  // 随后收尾路由池，两个池的停止结果都没有在此向上传递。
  routingInfoPool_.stopAndJoin();
  // 钩子返回成功后由基类继续关闭共享和独立线程池组。
  return Void{};
}

// 配置读取器在网络 setup 完成后调用此重载，把启动阶段的引擎交给服务器。
Result<Void> MgmtdServer::start(const flat::AppInfo &appInfo, std::shared_ptr<kv::IKVEngine> kvEngine) {
  // 必须先保存引擎，因为基类启动过程中会回调 beforeStart 组装运行环境。
  kvEngine_ = std::move(kvEngine);
  // 基类复制节点信息并补入服务组地址，依次执行启动钩子和各组启动，错误原样返回。
  return net::Server::start(appInfo);
}

}  // namespace hf3fs::mgmtd
