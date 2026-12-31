#pragma once

#include <folly/Likely.h>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <vector>

#include "common/utils/Size.h"

namespace hf3fs {

// 按对象类型和两级缓存配额划分对象池，只复用存储，每次借出都重新构造 T。
template <class T, size_t NumTLSCachedItem = 64, size_t NumGlobalCachedItem = 64 * 64>
class ObjectPool {
  // 为一个 T 预留大小和对齐均匹配的原始空间，空闲时其中没有活的 T。
  using Storage = std::aligned_storage_t<sizeof(T), alignof(T)>;
  // 批次用独占指针管理各块内存，在线程缓存和全局缓存间整批移动。
  using Batch = std::vector<std::unique_ptr<Storage>>;

  // 归还路径由智能指针触发，先结束对象生命周期，再决定是否缓存内存。
  struct Deleter {
    // 删除器无需记录借出线程，实际归还时才查找当前线程的缓存。
    constexpr Deleter() = default;
    // 接收由本池在原始存储上构造的对象地址。
    void operator()(T *item) {
      // 即使内存马上复用，也必须先释放 T 自己持有的资源。
      item->~T();
      // 把原地址重新交给存储指针管理，跨线程释放时进入释放方的本地缓存。
      tls().put(std::unique_ptr<Storage>(reinterpret_cast<Storage *>(item)));
    }
  };

 public:
  // RocksDBStore::createIterator 用 release 将对象交给接口指针，RocksDBIterator::destroy 再用 Ptr 接回并触发回收。
  using Ptr = std::unique_ptr<T, Deleter>;
  // 从当前线程取得一块空间并默认初始化 T，复用内存时不会额外清零。
  static Ptr get() { return Ptr(new (tls().get().release()) T); }

  // 允许调用方直接传入构造参数，例如 RocksDB 迭代器接管底层迭代器。
  template <class... Args>
  static Ptr get(Args &&...args) {
    // 构造前就已交出存储所有权，若 T 的构造抛出异常，此时还没有 Ptr 负责回收这块内存。
    return Ptr(new (tls().get().release()) T(std::forward<Args>(args)...));
  }

 protected:
  // 每个线程维护两个批次，平时借还不需要竞争全局互斥量。
  class TLS {
   public:
    // 绑定本模板实例的共享池，供本地缺货或积满时交换批次。
    TLS(ObjectPool &parent)
        : parent_(parent) {}

    // get a object from thread local cache or global cache.
    // 按第二批、第一批、共享池、新分配的次序取得一块未构造的存储。
    std::unique_ptr<Storage> get() {
      // pop from second batch.
      // 第二批有余量时先消耗它，为后续归还留出空间。
      if (!second_.empty()) {
        // 从尾端移走独占指针，避免移动其余存储块。
        auto item = std::move(second_.back());
        // 删除已经交出所有权的空指针位置。
        second_.pop_back();
        // 直接返回本地存储，不访问其他线程共享的批次。
        return item;
      }

      // allocate a batch when local and global cache is empty.
      // 第一批也耗尽才尝试从全局取一批，取不到才向堆申请。
      if (first_.empty() && !parent_.getBatch(first_)) {
        // 本地和全局都取不到时一次补足整批指针位置，随后逐块分配存储。
        first_.resize(kThreadLocalMaxNum);
        // 每个位置独立分配，借出的存储不依赖批次数组的地址。
        for (auto &item : first_) {
          // 默认初始化原始存储，避免为尚未构造的对象逐字节清零。
          item.reset(new Storage);  // DO NOT REPLACE IT WITH std::make_unique<Storage>.
                                    // std::make_unique_for_overwrite is not available currently.
        }
      }

      // pop from the first batch.
      // 无论来自本地剩余、全局补充还是新分配，此时第一批都应有可用项。
      auto item = std::move(first_.back());
      // 缩短批次以反映一块存储即将离开缓存。
      first_.pop_back();
      // 转移所有权给上层原址构造路径。
      return item;
    }

    // put a object into thread local cache or global cache.
    // 只接收已经完成析构的空闲存储，按本地剩余容量决定去向。
    void put(std::unique_ptr<Storage> obj) {
      // push to the first batch.
      // 第一批未满时优先填补它，保留一批供本线程直接复用。
      if (first_.size() < kThreadLocalMaxNum) {
        // 把存储所有权转入本地第一批。
        first_.push_back(std::move(obj));
        // 本轮无需攒批或获取全局锁。
        return;
      }

      // push to the second batch.
      // 第一批已满，额外归还的块暂存在第二批。
      second_.push_back(std::move(obj));
      // 第二批达到整批大小才与其他线程共享，减少加锁频率。
      if (UNLIKELY(second_.size() >= kThreadLocalMaxNum)) {
        // push to the global cache.
        // 整批移交父池，全局已满时该批随形参销毁而释放。
        parent_.putBatch(std::move(second_));
        // 清空移走后的容器，为下一次累计建立空批次。
        second_.clear();
        // 预留一整批的指针容量，后续逐块归还无需反复扩容。
        second_.reserve(kThreadLocalMaxNum);
      }
    }

   private:
    // 引用同一模板实例的静态池，线程缓存不拥有它。
    ObjectPool &parent_;
    // 常驻本线程的首批空闲块，耗尽时从全局补充。
    Batch first_;
    // 第一批装满后接收多余块，未攒满时也可优先借出。
    Batch second_;
  };

  // 为调用线程取得与当前模板参数匹配的本地缓存。
  static auto &tls() {
    // 同一组模板参数的所有线程共用一个全局批次栈。
    static ObjectPool instance;
    // 每个线程首次访问时绑定共享池，线程退出时释放仍在本地的空闲块。
    thread_local TLS tls{instance};
    // 按引用访问本线程的批次，避免复制或转移缓存。
    return tls;
  }

  // 尝试用一个全局批次填充调用方已耗尽的本地批次。
  bool getBatch(Batch &batch) {
    // 将判空、移出和弹栈放入同一临界区，避免两个线程领到同一批。
    auto lock = std::unique_lock(mutex_);
    // 全局栈为空才需要另行分配，栈中批次也可能来自当前线程先前的归还。
    if (global_.empty()) {
      // 返回失败并释放锁，调用者在锁外分配新存储。
      return false;
    }

    // pop a batch from global cache.
    // 把栈顶整批指针移入调用线程，底层存储地址不变。
    batch = std::move(global_.back());
    // 移除已搬空的批次，使其他线程可再放回一批。
    global_.pop_back();
    // 调用方可直接从补充后的批次借出存储。
    return true;
  }

  // 按值接管本地送来的整批存储，未被缓存的块由参数负责释放。
  void putBatch(Batch batch) {
    // 与取批路径共用互斥量，容量检查和入栈不能被其他归还穿插。
    auto lock = std::unique_lock(mutex_);
    // 上限按批次数比较，已满时直接让参数在解锁后析构。
    if (global_.size() < kGlobalMaxBatchNum) {
      // 全局池接管这批空闲块，供任一线程下次补充。
      global_.push_back(std::move(batch));
    }
  }

 private:
  // 每个本地批次至少容纳一块，两个批次分别使用该上限。
  static constexpr auto kThreadLocalMaxNum = std::max(1ul, NumTLSCachedItem);
  // 全局预算按整批向下取整且至少保留一批，作为除数的本地配额必须非零。
  static constexpr auto kGlobalMaxBatchNum = std::max(1ul, NumGlobalCachedItem / NumTLSCachedItem);

  // 只串行化全局批次栈的访问，不保护借出对象的内容。
  std::mutex mutex_;
  // 存放各线程送回的整批空闲块，最后放回的批次最先被取走。
  std::vector<Batch> global_;
};

}  // namespace hf3fs
