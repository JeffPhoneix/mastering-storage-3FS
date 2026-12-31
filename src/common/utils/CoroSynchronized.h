#pragma once

#include <chrono>
#include <folly/experimental/coro/SharedLock.h>
#include <folly/experimental/coro/SharedMutex.h>
#include <optional>

#include "common/utils/Coroutine.h"
#include "common/utils/NameWrapper.h"

namespace hf3fs {
namespace detail {
// 把锁的所有权和受保护对象的借用绑定，访问权限随守卫的作用域结束。
template <typename Guard, typename T>
class CoLockGuard {
 public:
  // 接管已取得的锁，调用方须确保对象和互斥量比守卫活得更久。
  CoLockGuard(Guard &&guard, T &obj)
      // 移走底层守卫，避免获取函数返回时提前解锁。
      : guard_(std::move(guard)),
        // 直接引用原对象，写操作会作用于后续持锁者看到的状态。
        obj_(obj) {}

  // 通过箭头调用受保护对象的方法，共享模式下只能调用常量接口。
  T *operator->() { return &obj_; }

  // 取出对象引用时仍须保留守卫，释放锁后引用本身不提供同步。
  T &operator*() { return obj_; }

 private:
  // 由底层守卫在析构时按共享或独占模式解锁。
  Guard guard_;
  // 借用包装器中的对象，类型参数的常量限定决定能否修改。
  T &obj_;
};

// 独占守卫允许修改对象，并排斥同一互斥量上的其他读写者。
template <typename T>
using CoExclusiveLockGuard = CoLockGuard<std::unique_lock<folly::coro::SharedMutex>, T>;

// 多个读者可并持共享锁，通过常量引用查看同一对象。
template <typename T>
using CoSharedLockGuard = CoLockGuard<folly::coro::SharedLock<folly::coro::SharedMutex>, const T>;

// Monitored variant: wraps an inner CoLockGuard and records lock-hold latency on destruction.
// RecordFn is a plain function pointer void(*)(nanoseconds) — the method name, lock type, and
// metric prefix are all baked into the pointer at compile time, so no runtime dispatch or map
// lookup is needed. Move semantics are trivial (set source pointer to nullptr).
// 在普通守卫外记录持锁时长，移动后由接收方负责最终上报。
template <typename InnerGuard>
class MonitoredCoLockGuard {
 public:
  // 回调接收纳秒时长，具体方法名和读写模式已由模板选定。
  using RecordFn = void (*)(std::chrono::nanoseconds /*latency*/);

  // 包装已取得的锁，在此之后开始计算持有时间。
  MonitoredCoLockGuard(InnerGuard &&inner, RecordFn recordFn)
      // 内层守卫继续持锁，计时包装本身无需再次申请互斥量。
      : inner_(std::move(inner)),
        // 保存可空回调，未配置记录器时仍可使用带名称的接口。
        recordFn_(recordFn),
        // 起点取自单调时钟，不包含排队等锁的时间。
        start_(std::chrono::steady_clock::now()) {}

  // 跨协程返回边界移动守卫时，沿用本次持锁的原始起点。
  MonitoredCoLockGuard(MonitoredCoLockGuard &&other) noexcept
      // 转交底层锁的释放责任。
      : inner_(std::move(other.inner_)),
        // 继承原方法和锁模式对应的记录函数。
        recordFn_(other.recordFn_),
        // 保留移动之前已累计的持锁时长。
        start_(other.start_) {
    // 禁止源对象析构时对同一次获取再上报。
    other.recordFn_ = nullptr;
  }

  // 移动赋值先结算原持锁区间，再尝试接管源守卫的锁和计时起点。
  MonitoredCoLockGuard &operator=(MonitoredCoLockGuard &&other) noexcept {
    // 自赋值时保留当前锁和计时状态。
    if (this != &other) {
      // 在覆盖旧回调及时间戳前记录原有持锁区间。
      report();
      // 当前 CoLockGuard 含引用成员，隐式移动赋值被删除，实例化此重载会在这里失败。
      inner_ = std::move(other.inner_);
      // 后续耗时应计入新接管的方法。
      recordFn_ = other.recordFn_;
      // 从源对象第一次取得锁时延续计时。
      start_ = other.start_;
      // 源对象已交出记录责任。
      other.recordFn_ = nullptr;
    }
    // 返回当前包装器，沿用赋值运算的引用语义。
    return *this;
  }

  // 析构函数体先记录耗时，随后成员析构才释放底层锁。
  ~MonitoredCoLockGuard() { report(); }

  // 透传箭头访问，保留内层守卫对读者的常量限制。
  auto *operator->() { return inner_.operator->(); }
  // 透传解引用，调用者可在持锁期间直接访问容器。
  auto &operator*() { return inner_.operator*(); }

 private:
  // 统一结算析构或被覆盖时的持锁时间。
  void report() {
    // 未配置记录器或已经移交责任时跳过采样。
    if (recordFn_) {
      // 用同一单调时钟求差，将本段持锁时长交给选定的记录函数。
      recordFn_(std::chrono::steady_clock::now() - start_);
    }
  }

  // 实际持锁并提供对象访问的守卫。
  InnerGuard inner_;
  // 空指针同时表示无需记录或记录责任已经转移。
  RecordFn recordFn_;
  // 保存这次持锁区间的起点，移动时随守卫传递。
  std::chrono::steady_clock::time_point start_;
};

}  // namespace detail

// CoroSynchronized: coroutine-friendly shared mutex wrapper.
//
// The optional RecordLatency template parameter enables lock-hold latency monitoring.
// It should be a class with a static method template:
//
//   template <NameWrapper Method, bool Exclusive>
//   static void record(std::chrono::nanoseconds latency);
//
// When provided, coLock<"Name">() / coSharedLock<"Name">() will call
// RecordLatency::record<"Name", true/false>(latency) on guard destruction,
// using compiler-generated magic statics — fully static, zero runtime locking.
//
// When omitted (default = void), the monitored overloads are still available
// but do nothing (RecordFn is nullptr).
// 每个实例用一把协程读写锁保护一个对象，例如管理端的一个会话分片。
template <typename T, typename RecordLatency = void>
class CoroSynchronized {
 public:
  // 共享访问句柄只暴露常量对象。
  using SharedLockPtr = detail::CoSharedLockGuard<T>;
  // 独占访问句柄可在同一临界区内完成查找和修改。
  using LockPtr = detail::CoExclusiveLockGuard<T>;
  // 为共享读取附带按方法区分的持锁计时。
  using MonitoredSharedLockPtr = detail::MonitoredCoLockGuard<SharedLockPtr>;
  // 为独占更新附带独立于读操作的持锁计时。
  using MonitoredLockPtr = detail::MonitoredCoLockGuard<LockPtr>;

  // 将构造参数直接转发给受保护的对象，互斥量随包装器独立创建。
  template <typename... Args>
  explicit CoroSynchronized(Args &&...args)
      : obj_(std::forward<Args>(args)...) {}

  // 允许调用协程挂起等待共享访问。
  CoTask<SharedLockPtr> coSharedLock() {
    // 在同一实例上与独占更新互斥，避免读到更新中的对象。
    auto lock = co_await sharedMu_.co_scoped_lock_shared();
    // 将共享锁连同只读引用交给调用者，由返回的守卫决定解锁时机。
    co_return SharedLockPtr(std::move(lock), obj_);
  }

  // Non-blocking, for code that cannot suspend; empty while a writer holds or awaits the lock.
  // FUSE 快速刷新持有 syncMtx 时只试一次属性读锁，失败就退回异步刷新。
  std::optional<SharedLockPtr> trySharedLock() {
    // 写者持锁或排队时，构造出的守卫可能没有取得读锁。
    folly::coro::SharedLock<folly::coro::SharedMutex> lock(sharedMu_, std::try_to_lock);
    // 没有读权限时返回空值，禁止调用方据此读取对象。
    if (!lock.owns_lock()) return std::nullopt;
    // 成功时由可选值中的守卫延续读锁生命周期。
    return SharedLockPtr(std::move(lock), obj_);
  }

  // 等待独占访问，用于提取脏 inode 集合等会修改状态的操作。
  CoTask<LockPtr> coLock() {
    // 等其他读写者退出临界区后再取得可写权限。
    auto lock = co_await sharedMu_.co_scoped_lock();
    // 将独占锁转交给调用方，正常退出和错误早返都随守卫析构解锁。
    co_return LockPtr(std::move(lock), obj_);
  }

  // Monitored overloads: track lock-hold duration per caller method.
  // 用编译期方法名区分共享锁样本。
  template <NameWrapper method>
  CoTask<MonitoredSharedLockPtr> coSharedLock() {
    // 先完成共享获取，避免把等待写者退出的时间计入持锁时间。
    auto lock = co_await sharedMu_.co_scoped_lock_shared();
    // 以非独占标志选择读侧回调，计时从外层守卫构造开始。
    co_return MonitoredSharedLockPtr(SharedLockPtr(std::move(lock), obj_), getRecordFn<method, false>());
  }

  // 用编译期方法名区分独占锁样本。
  template <NameWrapper method>
  CoTask<MonitoredLockPtr> coLock() {
    // 先排除同一对象上的并发访问，再开始统计写侧持锁时间。
    auto lock = co_await sharedMu_.co_scoped_lock();
    // 以独占标志选择写侧回调，返回的句柄允许原地更新。
    co_return MonitoredLockPtr(LockPtr(std::move(lock), obj_), getRecordFn<method, true>());
  }

 private:
  // 在编译期按记录器类型、方法名和独占标志选择函数指针。
  template <NameWrapper method, bool exclusive>
  static constexpr typename MonitoredLockPtr::RecordFn getRecordFn() {
    // 默认模板参数没有记录接口，编译时舍弃取函数地址的分支。
    if constexpr (std::is_void_v<RecordLatency>) {
      // 使守卫在释放时跳过回调。
      return nullptr;
    } else {
      // 绑定对应方法及读写模式的特化，调用时只需传入时长。
      return &RecordLatency::template record<method, exclusive>;
    }
  }

  // 共享和独占入口均使用这把实例级互斥量，其他分片可独立推进。
  folly::coro::SharedMutex sharedMu_;
  // 存放实际数据，守卫只借用它，不能延长包装器生命周期。
  T obj_;
};
}  // namespace hf3fs
