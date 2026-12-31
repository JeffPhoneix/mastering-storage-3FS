#pragma once

#include <fmt/format.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <stdexcept>

#include "common/net/ib/IBDevice.h"

namespace hf3fs::blob_kv::internal {

// 每个运行时持有一份共享凭据，只有本组启动的 IB 才随最后一份凭据释放而停止。
// One lease per Runtime, released after its network resources are stopped.
// A host that pre-starts IB retains ownership and must outlive all leases.
class IbRuntime {
 public:
  // 用首个实际启动者的设备配置建立共享关系，后来的实例沿用现有设备。
  explicit IbRuntime(const net::IBConfig &config) {
    // 所有实例都通过同一个状态查找仍存活的共享凭据。
    auto &s = state();
    // 持锁覆盖检查、启动和发布，避免另一构造者重复启动或恰逢最后一次释放。
    std::lock_guard lock(s.mutex);
    // 已初始化且配置文本不同只告警，运行中的连接继续使用原配置。
    XLOGF_IF(WARN,
             net::IBManager::initialized() && net::IBManager::instance().config().toString() != config.toString(),
             "BlobKV IB configuration differs from the active runtime; keeping the active config");
    // 在锁内尝试取得强引用，成功就沿用原控制块记录的停止责任。
    runtime_ = s.runtime.lock();
    // 弱引用已过期时重新判断设备是否由宿主预先启动。
    if (!runtime_) {
      // 只有当前尚未初始化时，本组才负责启动和最终停止。
      const bool ownsIb = !net::IBManager::initialized();
      // 用自定义释放动作管理单例的启停，控制块销毁时不删除单例对象。
      auto runtime = std::shared_ptr<net::IBManager>(&net::IBManager::instance(), [ownsIb](net::IBManager *) {
        // 最后一个持有者按首次取得时记下的归属决定是否重置设备。
        if (ownsIb) net::IBManager::stop();
      });
      // 宿主已启动的设备直接借用，宿主须自行保证其存活期。
      if (ownsIb) {
        // 在发布弱引用前完成设备初始化，其他实例只能看到成功建立的共享关系。
        auto result = net::IBManager::start(config);
        // 启动失败时局部强引用随栈展开释放，状态中不会留下可复用的凭据。
        if (!result) {
          // 把底层错误带回运行时构造方，阻止继续创建网络客户端。
          throw std::runtime_error(fmt::format("Failed to start IBManager: {}", result.error()));
        }
      }
      // 将局部强引用交给当前实例，维持设备在网络资源使用期间可用。
      runtime_ = std::move(runtime);
      // 仅登记弱引用，使共享状态本身不会延迟最后一次停止。
      s.runtime = runtime_;
    }
  }

  // 网络线程退出后由运行时销毁这份凭据。
  ~IbRuntime() {
    // 取回构造时使用的共享状态，以便和新实例协调交接。
    auto &s = state();
    // 在同一把锁内完成减引用及可能的停止，避免新实例借到正在重置的设备。
    std::lock_guard lock(s.mutex);
    // Serialize the last release with acquisition of the next runtime.
    // 其他运行时仍持有强引用时，此处只退出共享关系。
    runtime_.reset();
  }

  // 禁止绕过加锁的构造路径复制凭据。
  IbRuntime(const IbRuntime &) = delete;
  // 禁止通过赋值在锁外释放原有的强引用。
  IbRuntime &operator=(const IbRuntime &) = delete;

 private:
  // 将跨实例的交接锁和当前控制块的弱引用放在一起。
  struct State {
    // 只串行化本类参与的获取和释放，宿主直接启停设备不经过此锁。
    std::mutex mutex;
    // 弱引用过期表示这组凭据已释放，设备本身可能仍由宿主持有。
    std::weak_ptr<net::IBManager> runtime;
  };

  // 为构造和析构提供相同的进程内共享状态。
  static State &state() {
    // 首次访问时初始化，后续运行时无需各自维护引用计数表。
    static State state;
    // 返回共享对象的引用，使所有调用者锁住同一把互斥量。
    return state;
  }

  // 强引用的控制块保存本组的停止责任，单例对象仍归 IBManager 管理。
  std::shared_ptr<net::IBManager> runtime_;
};

}  // namespace hf3fs::blob_kv::internal
