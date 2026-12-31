#pragma once

#include "common/app/AppInfo.h"
#include "common/kv/IKVEngine.h"
#include "common/utils/CPUExecutorGroup.h"
#include "core/new_service/NewCoreService.h"
#include "stubs/common/IStubFactory.h"
#include "stubs/mgmtd/IMgmtdServiceStub.h"

namespace hf3fs::core {
// MgmtdServer 在创建 MgmtdOperator 前装配依赖，环境本身不为后续并发读写提供锁。
class ServerEnv {
 public:
  // 管理状态从同一份身份初始化自身节点并校验请求的集群名。
  const flat::AppInfo &appInfo() const { return appInfo_; }

  // 保存 beforeStart 传入的身份副本，其中的应用指针仍由外部管理。
  void setAppInfo(flat::AppInfo appInfo);

  // 返回环境持有的引擎句柄，管理状态构造用户存储前必须已注入引擎。
  const std::shared_ptr<kv::IKVEngine> &kvEngine() const { return kvEngine_; }

  // 共享启动阶段打开的 KV 引擎，供管理操作创建事务。
  void setKvEngine(std::shared_ptr<kv::IKVEngine> engine);

  // 限定工厂创建管理服务接口桩，具体连接由注入的工厂决定。
  using MgmtdStubFactory = stubs::IStubFactory<mgmtd::IMgmtdServiceStub>;
  // 路由转发按目标管理节点的地址列表向此工厂索取请求桩。
  const std::shared_ptr<MgmtdStubFactory> &mgmtdStubFactory() const { return mgmtdStubFactory_; }

  // 由服务提供绑定其网络上下文的工厂，供管理节点间调用。
  void setMgmtdStubFactory(std::shared_ptr<MgmtdStubFactory> factory);

  // 以无参函数提供当前 UTC 时间，管理状态无需直接依赖系统时钟。
  using UtcTimeGenerator = std::function<UtcTime()>;
  // 返回时钟函数本身，管理状态每次调用 utcNow 时才采样。
  const UtcTimeGenerator &utcTimeGenerator() const { return utcTimeGenerator_; }

  // 替换时间来源，调用方需提供可直接调用的函数。
  void setUtcTimeGenerator(UtcTimeGenerator generator);

  // 管理后台任务构造时检查此指针，缺少执行器组就跳过心跳和续租等任务的创建。
  CPUExecutorGroup *backgroundExecutor() const { return backgroundExecutor_; }

  // 借用服务线程池，调用者需使执行器组覆盖后台任务的使用期。
  void setBackgroundExecutor(CPUExecutorGroup *executor);

  // 更新函数依次接收配置正文和版本说明，通过结果报告本地应用是否成功。
  using ConfigUpdater = std::function<Result<Void>(const String &, const String &)>;
  // 管理端写入新配置后据此尝试本地更新，调用前需检查函数是否为空。
  const ConfigUpdater &configUpdater() const { return configUpdater_; }

  // 安装当前应用的更新入口，使管理操作能将已保存的配置应用到本机。
  void setConfigUpdater(ConfigUpdater updater);

  // 校验函数接收配置正文和说明，返回验证结果而不提交更新。
  using ConfigValidater = std::function<Result<Void>(const String &, const String &)>;
  // 校验入口与更新入口相互独立，SetConfig 写库前没有通过此接口预检。
  const ConfigValidater &configValidater() const { return configValidater_; }

  // 注册与更新入口对应的校验函数，供单独验证候选配置。
  void setConfigValidater(ConfigValidater validater);

  // 管理节点发送心跳时用返回值填写 configStatus，已接受的配置版本由节点信息另行记录。
  ConfigStatus getConfigStatus() const {
    // 根据启动时是否绑定了实例级核心服务选择状态来源。
    if (coreService_) {
      // 由核心服务在实例互斥锁内复制其配置管理器的状态。
      return coreService_->getConfigStatus();
    } else {
      // 未绑定实例服务时由应用基类在全局应用锁内读取状态。
      return ApplicationBase::getConfigStatus();
    }
  }

  // 持有实例级核心服务，使心跳读取与实例配置更新使用同一个配置管理器。
  void setCoreService(std::shared_ptr<core::NewCoreService> coreService) { coreService_ = coreService; }

 private:
  // 保存本节点身份，集群名用于拒绝发往其他集群的请求。
  flat::AppInfo appInfo_;
  // 与管理服务器共享事务引擎，用户存储构造时会直接解引用它。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 持有管理节点间路由转发所需的请求桩工厂。
  std::shared_ptr<MgmtdStubFactory> mgmtdStubFactory_;
  // 默认读取 UTC 系统时钟，注入其他时间来源后由管理状态统一调用。
  UtcTimeGenerator utcTimeGenerator_ = &UtcClock::now;
  // 空指针表示未指定外部执行器，环境不负责销毁线程池。
  CPUExecutorGroup *backgroundExecutor_ = nullptr;
  // SetConfig 写入管理配置后，缺少回调或回调成功才推进本机版本，回调失败也不撤销已提交的记录。
  ConfigUpdater configUpdater_;
  // 保存独立的候选配置校验回调，设置更新函数不会自动填充此项。
  ConfigValidater configValidater_;
  // 空值选择全局配置状态，非空时共享实例级核心服务的所有权。
  std::shared_ptr<core::NewCoreService> coreService_;
};
}  // namespace hf3fs::core
