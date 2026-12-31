#pragma once

#include <folly/fibers/Baton.h>
#include <memory>

namespace hf3fs {
// 将析构通知放在可独立共享的对象中，等待方可持有自己的引用。
class DestructionGuard : public std::enable_shared_from_this<DestructionGuard> {
 public:
  // 等待方靠外部显式调用 destructed.post() 唤醒，最后一个共享引用释放时不会自动通知。
  folly::fibers::Baton destructed;

  // 通过工厂建立共享所有权，供后续 shared_from_this 复用。
  static std::shared_ptr<DestructionGuard> create() {
    // 局部派生类可调用受保护的基类构造函数，同时向 make_shared 开放构造。
    struct X : DestructionGuard {};
    auto ptr = std::make_shared<X>();
    // 转成基类指针后仍共享同一控制块和同一个 Baton。
    return std::shared_ptr<DestructionGuard>(std::move(ptr));
  }

 protected:
  // 限制外部直接构造，派生类仍可初始化这份通知状态。
  DestructionGuard() = default;
};
}  // namespace hf3fs
