#pragma once

#include <folly/fibers/Baton.h>
#include <memory>

namespace hf3fs {
// 将析构通知放在可独立共享的对象中，等待方可持有自己的引用。
class DestructionGuard : public std::enable_shared_from_this<DestructionGuard> {
 public:
  // 只提供等待和唤醒用的 Baton，释放共享指针不会自动发出通知。
  folly::fibers::Baton destructed;

  // 通过工厂建立共享所有权，供后续 shared_from_this 复用。
  static std::shared_ptr<DestructionGuard> create() {
    // 局部派生类可调用受保护的基类构造函数，同时向 make_shared 开放构造。
    struct X : DestructionGuard {};
    // 创建派生对象及管理其生命周期的共享控制块。
    auto ptr = std::make_shared<X>();
    // 将所有权转给基类指针，调用方无需知道局部类型。
    return std::shared_ptr<DestructionGuard>(std::move(ptr));
  }

 protected:
  // 限制外部直接构造，派生类仍可初始化这份通知状态。
  DestructionGuard() = default;
};
}  // namespace hf3fs
