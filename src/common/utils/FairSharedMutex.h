#pragma once

#include <shared_mutex>

namespace hf3fs {

// 依赖 GNU 的非递归写优先初始化方式，缺少该扩展时在编译期报错。
#ifndef PTHREAD_RWLOCK_WRITER_NONRECURSIVE_INITIALIZER_NP
#error "only support GNU pthread rwlock!"
#endif

// 供共享锁桶使用，写者等待时限制新读者进入，调用方须避免递归读锁。
class FairSharedMutex : public std::shared_mutex {
 public:
  // 在锁尚未交给其他线程前设置底层读写锁策略。
  FairSharedMutex() {
    // 这里假定标准库原生句柄指向 pthread 读写锁，写优先不保证严格按到达次序授锁。
    *reinterpret_cast<pthread_rwlock_t *>(native_handle()) = PTHREAD_RWLOCK_WRITER_NONRECURSIVE_INITIALIZER_NP;
  }
};

}  // namespace hf3fs
