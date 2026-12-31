#pragma once

#include <memory>

#include "FDB.h"
#include "FDBConfig.h"
#include "common/utils/ConfigBase.h"

namespace hf3fs::kv::fdb {
// Scopes the process-wide FDB network to main. Declare the only one first in
// main, in every executable that uses FDB. Contexts can only be created while
// it is alive; destroying it stops and joins the network thread for good, after
// everything declared later in main, and thus every FDB user, is gone.
//
// FDB keeps lazily initialized statics that its network thread still uses while
// stopping, so the stop must precede static destruction: an atexit handler or a
// static destructor is too late.
// 在主函数中约束进程级网络的有效期，服务及其上下文必须先析构。
class FDBNetworkGuard {
 public:
  // 只登记唯一守卫，实际启动推迟到首次创建上下文。
  FDBNetworkGuard();
  // 正常离开主函数时等待网络线程退出，早于静态对象销毁。
  ~FDBNetworkGuard() { stop(); }
  // 禁止复制，避免多个对象分别承担同一次停网。
  FDBNetworkGuard(const FDBNetworkGuard &) = delete;
  // 禁止通过赋值替换已登记的进程守卫。
  FDBNetworkGuard &operator=(const FDBNetworkGuard &) = delete;

  // What the destructor does. exit() skips the guard, so a path that leaves
  // through exit() after using FDB calls this first.
  // 显式退出前须先释放所有上下文，重复调用会等首次停网释放锁后直接返回。
  static void stop();
};

// FDBContext applies one FDBConfig to the network shared by all contexts. The
// first context starts the network; releasing the last one leaves it running.
// 保存建库参数并计入进程存活上下文数，最后一个实例释放时网络仍可复用。
class FDBContext {
 public:
  // 入口要求守卫已经就位，初始化检查失败会触发致命日志。
  static std::shared_ptr<FDBContext> create(const FDBConfig &config);

  // 仅撤销一次上下文登记，网络线程归守卫管理。
  ~FDBContext();

  // 新建业务句柄，按配置决定是否允许风险读。
  DB getDB() const;
  // Shares this context's database configuration and client threads. Only this
  // handle omits risky reads and requires uncached GRV for its transactions.
  // 控制库不设置风险读标志并绕过 FDB 读版本缓存，提交权限仍由 readonly 决定。
  DB getControlDB() const;

  // 业务池按客户端线程数建库，单客户端固定一个，额外控制库不占名额。
  int64_t maxDbCount() const { return config_.enableMultipleClient() ? config_.multipleClientThreadNum() : 1; }

 private:
  // 私有构造在网络锁内检查守卫、应用配置并登记存活实例。
  explicit FDBContext(const FDBConfig &config);
  // 参数为真时采用控制读策略，其余数据库参数与业务库共用。
  DB getDBImpl(bool control) const;
  // 配置副本供以后按需创建控制库，调用方修改原配置不会更新它。
  FDBConfig config_;  // don't support hot update config
};
}  // namespace hf3fs::kv::fdb
