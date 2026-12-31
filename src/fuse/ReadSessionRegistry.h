#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <folly/container/F14Map.h>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "common/utils/Duration.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"

namespace hf3fs::fuse {

// Tracks open file handles independently of kernel LOOKUP/FORGET references.
// Pins may outlive the registry during shutdown; their shared state has no RPCs.
// 挂载端按 inode 汇总仍由文件句柄持有的引用，供周期上报使用，内核查找缓存的增减不参与计数。
class ReadSessionRegistry {
  // 同一 inode 从首个 Pin 登记到最后一个 Pin 归还共用一条记录。
  struct Open {
    // 统计尚未释放的有效 Pin，最后一份归还时连同记录一起移除。
    size_t references = 0;
    // When the inode last went from closed to open; later handles do not move it.
    // 从零增到一时保存该次 pin 传入的单调时刻，默认在等锁前取样，重叠打开沿用该起点。
    SteadyTime since;
  };
  // 登记表与仍在使用的 Pin 共享这组状态，挂载清理后也能在本地归还引用。
  struct State {
    // 同一把锁串行化登记、归还和扫描，防止遍历期间表项被删除或搬移。
    std::mutex mutex;
    // 以 inode 编号为键聚合同一挂载的各用户及各种访问模式，值保存计数和起点。
    folly::F14ValueMap<meta::InodeId, Open> references;
    // 保存同时打开的不同 inode 数量的历史峰值，关闭文件不会使其下降。
    size_t peakInodes = 0;
  };

 public:
  // 每个有效 Pin 负责归还一次打开引用，通常随 FileHandle 销毁。
  class Pin {
   public:
    // 默认空凭据用于未启用读会话等无需登记的句柄。
    Pin() = default;
    // 禁止复制构造，避免两份凭据重复归还一次登记。
    Pin(const Pin &) = delete;
    // 禁止复制赋值，已有登记只能通过移动显式交接。
    Pin &operator=(const Pin &) = delete;
    // 把登记责任交给新对象，不改变表中打开计数。
    Pin(Pin &&other) noexcept
        // 移走共享状态使源对象失效，其析构不会再减计数。
        : state_(std::move(other.state_)),
          // 保留登记时的 inode 键，释放时无需再访问文件句柄。
          inode_(other.inode_) {}
    // 用另一份登记替换当前登记，转移过程中无需重新计算打开时长。
    Pin &operator=(Pin &&other) noexcept {
      // 自移动时保留原登记，避免先释放后再接管空凭据。
      if (this != &other) {
        // 先归还目标原有引用，即使双方指向同一 inode 也各有一次登记。
        reset();
        // 接管源对象的状态所有权，使其不再负责归还。
        state_ = std::move(other.state_);
        // 同步替换查表键，避免归还时误减原 inode 的计数。
        inode_ = other.inode_;
      }
      return *this;
    }
    // 应答失败时先尝试归还写租约再销毁句柄，正常交付后即使 RELEASE 报错，销毁句柄也会归还登记。
    ~Pin() { reset(); }

    // 仅共享状态决定凭据是否有效，移动后残留的 inode 编号不代表持有引用。
    explicit operator bool() const { return bool(state_); }

   private:
    // 允许登记表在增加计数之后构造有效凭据。
    friend class ReadSessionRegistry;
    // 将已完成的登记与共享状态绑定，构造本身不再增加打开计数。
    Pin(std::shared_ptr<State> state, meta::InodeId inode)
        // 保留状态的共享所有权，使凭据能在登记表对象销毁后独立清理。
        : state_(std::move(state)),
          // 固定归还引用时使用的 inode 编号。
          inode_(inode) {}

    // 撤销当前凭据的本地登记，关闭路径无需等待远端上报。
    void reset() {
      // 先取走状态使重复清理无效，局部引用保证互斥锁至少存活到解锁。
      if (auto state = std::move(state_)) {
        // 在同一临界区查找、减计数和删除，避免并发打开被误删。
        std::lock_guard lock(state->mutex);
        // 按凭据保存的键定位记录，不跨越表扩容长期持有迭代器。
        auto it = state->references.find(inode_);
        // 有效凭据必须对应正计数，缺项或零值意味着登记与归还失配。
        assert(it != state->references.end() && it->second.references);
        // 仅最后一次归还结束连续打开周期，下次打开会重新计时。
        if (--it->second.references == 0) state->references.erase(it);
      }
    }

    // 非空时持有一份登记的归还责任，并延长整张表的生命周期。
    std::shared_ptr<State> state_;
    // 只有持有状态时才使用该键，空凭据不会查询默认编号。
    meta::InodeId inode_{};
  };

  // Every ordinary open is pinned, whatever its access mode: write handles are reported
  // too, so GC does not rely on a write session alone to see them.
  // 普通 OPEN 和 CREATE 在应答前按当时的读会话开关登记，写句柄即使免建写会话也参与上报。
  Pin pin(meta::InodeId inode, SteadyTime now = SteadyClock::now()) {
    // 虚拟 inode 无需向元数据服务报告，直接返回空凭据。
    if (inode.isVirt()) return {};
    // 将建项、计数和峰值更新放在同一临界区，扫描只能看到完整登记。
    std::lock_guard lock(state_->mutex);
    // 复用已有记录，首次打开则插入引用数为零的新记录。
    auto &open = state_->references[inode];
    // 仅从零变为一时记录起点，重叠打开不会推迟达到最短上报时长的时间。
    if (open.references++ == 0) open.since = now;
    // 每次登记就更新峰值，两个周期扫描之间已关闭的文件也能计入。
    state_->peakInodes = std::max(state_->peakInodes, state_->references.size());
    // 把本次新增引用交给返回的凭据管理，调用方须将其随句柄保存。
    return Pin(state_, inode);
  }

  // Distinct inodes open now, whatever their age.
  // 周期统计读取当前不同 inode 数量，包括尚未达到上报时长的文件。
  size_t openInodes() const {
    // 与首次插入和最后删除互斥，读取此刻的表大小。
    std::lock_guard lock(state_->mutex);
    // 每个 inode 只占一项，多次打开不会重复计入。
    return state_->references.size();
  }

  // Lifetime high-water mark, including files opened and closed between reports.
  // 向挂载监控提供登记表存续期间同时持有 Pin 的不同 inode 数量峰值。
  size_t peakInodes() const {
    // 与登记路径写峰值共用互斥锁，避免并发读写普通整数。
    std::lock_guard lock(state_->mutex);
    // 读取历史值后继续保留，周期上报不会重置峰值。
    return state_->peakInodes;
  }

  // Inodes open continuously for at least `minAge`. Files closed sooner are never
  // reported: ordinary GC first checks a deleted file only after normal_gc_min_delay,
  // far longer than this age plus one report interval.
  // 按连续打开时长选取本轮上报候选，返回的编号副本不会延长文件的打开时间。
  std::vector<meta::InodeId> snapshot(Duration minAge = Duration::zero(), SteadyTime now = SteadyClock::now()) const {
    // 扫描期间阻止打开和释放改变表项，返回后才在锁外分批上报。
    std::lock_guard lock(state_->mutex);
    // Release an empty table's peak capacity on the periodic scan, not on RELEASE.
    // 所有凭据都已归还时，利用周期扫描回收空表保留的空间。
    if (state_->references.empty()) {
      // 缩减哈希表桶容量，独立保存的历史峰值不受影响。
      state_->references.rehash(0);
      // 无候选时返回空列表，客户端无需发送上报批次。
      return {};
    }
    // 只复制 inode 编号，后续请求无需持有表内引用。
    std::vector<meta::InodeId> result;
    // 按全部记录均达标的上限预留，减少持锁扫描期间的扩容。
    result.reserve(state_->references.size());
    // 每个当前打开的 inode 检查一次，所有记录共用同一个单调时钟采样点。
    for (const auto &[inode, open] : state_->references) {
      // 连续打开时长达到下限才入选，提前关闭的文件不会进入上报列表。
      if (now - open.since >= static_cast<std::chrono::nanoseconds>(minAge)) result.push_back(inode);
    }
    // FuseClients 在快照返回后才检查上报开关，启用时把候选交给客户端分批复查。
    return result;
  }

  // Only look up this batch's candidates. Release the lock between small groups
  // so large report batches do not block OPEN/RELEASE for the whole scan.
  // MetaClientImpl 每批只调用一次，批内重试沿用过滤后的编号和观察时间，下一轮周期上报才重新取快照。
  UtcTime resample(std::vector<meta::InodeId> &candidates) const {
    // 首组查表前记录 UTC 时间，避免把扫描或重试耗时算成更晚的存活证据。
    const auto observedAt = UtcTime::now();
    // 每次持锁最多查询一千零二十四个编号，限制打开和释放连续等待的工作量。
    constexpr size_t kLookupBatch = 1024;
    // 已保留的数量也是下一个写入位置，始终不会越过正在读取的元素。
    size_t retained = 0;
    // 按原候选长度分组推进，每轮结束释放锁，允许句柄在组间打开或关闭。
    for (size_t offset = 0; offset < candidates.size(); offset += kLookupBatch) {
      // 末组不足一整组时以向量末尾为界，右端下标不参与遍历。
      const auto end = std::min(offset + kLookupBatch, candidates.size());
      // 仅在当前组查表时持锁，各组结果可能来自不同瞬间。
      std::lock_guard lock(state_->mutex);
      // 逐项复核本批原有编号，本轮快照之外的新文件留到下一轮扫描。
      for (size_t i = offset; i < end; ++i) {
        // 仍在表中的编号依次写回向量前部，关闭后又重开的文件也会保留，因为这里只查存在性。
        if (state_->references.contains(candidates[i])) candidates[retained++] = candidates[i];
      }
    }
    // 去掉过滤后多余的尾部，整批为空时客户端跳过远端调用。
    candidates.resize(retained);
    // 交回本批观察起点，供客户端填写请求的 observedAt 字段。
    return observedAt;
  }

 private:
  // 每个新建登记表分配一份状态，最后一个共享持有者退出后才销毁。
  std::shared_ptr<State> state_ = std::make_shared<State>();
};

}  // namespace hf3fs::fuse
