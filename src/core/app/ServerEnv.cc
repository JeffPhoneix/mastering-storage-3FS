#include "ServerEnv.h"

namespace hf3fs::core {
namespace {

// 替换环境中的共享依赖，src 是现有成员，dst 是本次传入的句柄。
template <typename Ptr>
void setPtr(Ptr &src, Ptr &dst) {
  // 按底层对象地址判断是否更换，相同地址保留成员原有的所有权关系。
  if (src.get() != dst.get()) {
    // 先释放环境对旧对象的引用，其他持有者仍可继续使用它。
    src.reset();
    // 接管参数中的共享引用，传入空指针时成员也随之清空。
    src = std::move(dst);
  }
}
}  // namespace

// 在服务组启动前复制已填入监听地址的身份，管理状态据此识别本机。
void ServerEnv::setAppInfo(flat::AppInfo appInfo) { appInfo_ = appInfo; }

// 把启动时打开的引擎交给环境共享，重复传入同一对象时保留原句柄。
void ServerEnv::setKvEngine(std::shared_ptr<kv::IKVEngine> engine) { setPtr(kvEngine_, engine); }

// 替换用于管理节点间通信的工厂，已有工厂的其他引用不受影响。
void ServerEnv::setMgmtdStubFactory(std::shared_ptr<MgmtdStubFactory> factory) { setPtr(mgmtdStubFactory_, factory); }

// 将时钟函数及其捕获状态移入环境，后续 utcNow 调用使用新的来源。
void ServerEnv::setUtcTimeGenerator(UtcTimeGenerator generator) { utcTimeGenerator_ = std::move(generator); }

// 只记录服务拥有的后台执行器地址，不在环境内启动或停止线程池。
void ServerEnv::setBackgroundExecutor(CPUExecutorGroup *executor) { backgroundExecutor_ = executor; }

// 保存本机更新入口，写入管理配置、取得租约或收到心跳应答时都可能调用。
void ServerEnv::setConfigUpdater(ConfigUpdater updater) { configUpdater_ = std::move(updater); }

// 单独保存校验回调，注册时不读取或修改运行中的配置。
void ServerEnv::setConfigValidater(ConfigValidater validater) { configValidater_ = std::move(validater); }

}  // namespace hf3fs::core
