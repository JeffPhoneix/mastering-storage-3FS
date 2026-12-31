#pragma once

#include <folly/concurrency/AtomicSharedPtr.h>
#include <mutex>
#include <set>
#include <vector>

namespace hf3fs {
// 为固定长度的表分配整数下标，槽号的预留和对象的发布分两步完成。
struct AvailSlots {
  // 容量 c 同时限定顺序分配的终点和允许归还的下标范围。
  AvailSlots(int c)
      : cap(c) {}
  // 先复用已归还的槽号，再尝试扩展已分配区间。
  std::optional<int> alloc() {
    // 分配和归还共用这把锁，防止挑选空洞时另一线程同时改动分配边界。
    std::lock_guard lock(mutex);
    // 只要有可复用的下标，就不推进顺序分配位置。
    if (!free.empty()) {
      // 有序集合的首项是当前记录的最小空闲下标。
      auto idx = *free.begin();
      // 交给调用者前先从集合摘除，后续分配不能再从集合取到它。
      free.erase(free.begin());
      // 此时只有槽号，调用者还需构造并写入对象。
      return idx;
    }

    // 没有空洞可取时，把当前边界作为候选槽号。
    auto idx = nextAvail.load();
    // 等于容量时已越过最后一个合法下标。
    if (idx < cap) {
      // 在解锁前推进边界，扫描方可能先看到新边界再看到槽内对象。
      ++nextAvail;
      // 返回推进前的下标，首个顺序分配的槽号为零。
      return idx;
    } else {
      // IovTable::addIov 和 IoRingTable::addIoRing 都将槽位耗尽转为 kTooManyOpenFiles，不在表内等待。
      return std::nullopt;
    }
  }
  // 调用者只能归还自己仍占用的槽号，这里只检查范围，无法识别重复归还或已经复用的下标。
  void dealloc(int idx) {
    // 负数和容量以外的下标都不能放入复用集合。
    if (idx < 0 || idx >= cap) {
      // 忽略越界归还，保留原分配状态。
      return;
    }

    // 与分配方互斥，使边界回退和空洞登记不会交错。
    std::lock_guard lock(mutex);
    // 只有归还紧挨边界的最后一项才尝试缩短扫描范围。
    if (idx == nextAvail - 1) {
      // 首次检查的是刚归还的 idx，正常情况下它不在 free 中，即使前一槽空闲也只回退一格。
      while (free.find(--nextAvail) != free.end()) {
        // move back next avail as much as possible
        ;
      }
    } else {
      // 非末尾的空洞单独登记，集合会合并重复的下标。
      free.insert(idx);
    }
  }

  // 表可容纳的槽数，下标上限不包含 cap。
  int cap;
  // 保护空闲集合及其与顺序分配边界之间的联动。
  mutable std::mutex mutex;
  // 从零开始的顺序分配位置，FUSE 遍历时可独立读取作为扫描上界。
  std::atomic<int> nextAvail{0};
  // 记录待复用的槽号，不能据此判断表中是否还有读者持有对象。
  std::set<int> free;
};

// 每个槽独立原子读写共享指针，已取得引用的读者可在撤表后继续持有对象。
template <typename T>
struct AtomicSharedPtrTable {
  // 用同一容量初始化槽号分配器和指针数组，访问期间无需扩容。
  AtomicSharedPtrTable(int cap)
      : slots(cap),
        table(cap) {}

  // 仅预留槽号，调用者负责向对应表项发布共享指针。
  std::optional<int> alloc() { return slots.alloc(); }
  // IovTable::addIov 的退出守卫只退号，即使发布后的 statIov 失败，也不会在这里撤销指针和索引。
  void dealloc(int idx) { slots.dealloc(idx); }
  // 撤下已发布对象，只有实际取到旧指针的调用才归还下标。
  void remove(int idx) {
    // 先验证有符号下标，避免负值转换成巨大的数组偏移。
    if (idx < 0 || idx >= (int)table.size()) {
      // 越界时不触碰指针数组或分配器。
      return;
    }

    // 交换只按下标清空当前表项，不比对对象身份，沿用过期槽号可能误删后来发布的对象。
    auto old = table[idx].exchange(std::shared_ptr<T>());
    // 若交换前已为空，本次没有撤下对象，也可能只是尚未发布。
    if (!old) {
      // 跳过退号，避免把同一空槽再次交给分配器。
      return;
    }

    // 清空后即可复用槽号，若在途请求仍持有旧 ShmBuf，注销和解除映射就要等到最后一个引用释放。
    dealloc(idx);
  }

  // 管理动态分配的 IOV 和环下标，按 UID 直接寻址的配置表可绕过它。
  AvailSlots slots;
  // 数组持有各对象的共享引用，单槽原子操作不覆盖对象内部的可变字段。
  std::vector<folly::atomic_shared_ptr<T>> table;
};
};  // namespace hf3fs
