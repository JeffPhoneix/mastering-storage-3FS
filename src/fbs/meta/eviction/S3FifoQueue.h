#pragma once

#include <algorithm>
#include <atomic>
#include <boost/intrusive/list.hpp>
#include <cstddef>
#include <cstdint>
#include <deque>

#include "common/utils/RobinHoodUtils.h"

namespace hf3fs::meta::eviction {

// Defaults follow the S3-FIFO authors' reference implementation
// (libCacheSim). Changes apply to later decisions; the queues adapt as
// entries move, the ghost of a shard at its next insertion.
// 服务端元数据缓存和客户端版本缓存分别把各自的淘汰配置传给 ValueCache::setS3Fifo。
struct S3FifoOptions {
  // 小队列达到分片字节预算的这个比例时优先接受淘汰检查，入队时不强制截断。
  double smallRatio = 0.1;   // share of each shard's budget, in (0, 1)
  // 小队列条目到达队尾时至少要命中这么多次才能晋升，首次插入不算命中。
  uint32_t promoteHits = 2;  // hits in the small FIFO to enter the main one, 1..3
  // 按驻留条目数折算可保留的历史位置数，设为零会在下次裁剪时清空历史。
  double ghostRatio = 0.9;   // ghost hashes per retained entry, in [0, 1]
};

// S3-FIFO (Yang et al., SOSP '23) keeps the entries used again while a scan
// streams through. New keys wait in a small FIFO; only those hit often enough
// before they leave it move to the main FIFO. The others are dropped and their
// key hashes remembered in a ghost FIFO, so a key that returns soon after
// enters the main FIFO directly, once. The main FIFO gives every hit entry
// another pass (up to 3) before evicting it.
// A newer value of a cached key takes the old entry's place and keeps its
// hits. An erased entry that has earned the main FIFO is remembered like one
// dropped from the small FIFO, so a hot value invalidated by a write returns
// there.
// Ghost hashes are not charged to the budget: about 20 bytes each, 0.9 per
// retained entry by default, so memory exceeds the budget by some 10-20% at
// the usual entry sizes.
// 每个分片在同一把锁内维护索引和两条队列，通过 Ops 访问条目状态、键哈希和计费大小。
template <class Entry, class Ops>
class S3FifoQueue {
 public:
  // Saturating hits and the queue: only under the shard lock.
  // ValueCache::make 在键值末尾多分配一个字节，供命中计数和队列标志共用。
  static constexpr size_t kStateBytes = 1;

  // 同一缓存的各分片共享参数，配置更新无需逐个锁住分片重排条目。
  class Tuning {
   public:
    // 尚未收到外部配置时也按 S3FifoOptions 的默认值做淘汰决策。
    Tuning() { set({}); }
    // 各参数独立原子更新，并发淘汰可能读到不同批次的配置值。
    void set(const S3FifoOptions &options) {
      // 把小队列的预算比例限制在零到一之间，下一次选择淘汰对象时重新换算。
      smallRatio_.store(std::clamp(options.smallRatio, 0.0, 1.0), std::memory_order_relaxed);
      // 晋升至少需要一次命中，门槛高于饱和值会使小队列条目永远无法晋升。
      promoteHits_.store(std::clamp<uint32_t>(options.promoteHits, 1, kMaxHits), std::memory_order_relaxed);
      // 历史窗口最多按每个驻留条目一个位置计算，已有记录留到裁剪时调整。
      ghostRatio_.store(std::clamp(options.ghostRatio, 0.0, 1.0), std::memory_order_relaxed);
    }

   private:
    // 允许队列在需要决策时直接读取对应参数，外部统一经 set 写入。
    friend class S3FifoQueue;
    // 淘汰时用此比例乘分片总预算，得到小队列的字节阈值。
    std::atomic<double> smallRatio_;
    // 显式删除和容量淘汰都用这个门槛判断小队列条目是否已够资格进入主队列。
    std::atomic<uint8_t> promoteHits_;
    // 历史窗口的比例以条目数为基准，独立于小队列的字节比例。
    std::atomic<double> ghostRatio_;
  };

  // 分片索引命中只累积次数，条目保持原有位置直到轮到队尾检查。
  void hit(Entry &entry, const Tuning &) {
    // 低两位到三后停止递增，避免进位改变所属队列标志。
    if (hits(entry) < kMaxHits) Ops::state(entry) += 1;
  }

  // 分片为未驻留的键腾出空间后，在加入索引前确定新条目的起始队列。
  void insert(Entry &entry, size_t charge, uint64_t hash, const Tuning &tuning) {
    // 用键哈希查询并消费近期记录，此时历史窗口按新条目加入前的驻留数计算。
    const bool main = recall(hash, tuning);
    // 两种入队路径都从零次命中开始，历史记录只决定是否跳过小队列。
    Ops::state(entry) = main ? kMain : 0;
    // 哈希仍在历史窗口内时允许直接晋入主队列，即使低位碰撞也只影响排序。
    if (main) {
      // 放到主队列最新端，等排到队尾时再检查期间积累的命中。
      main_.push_front(entry);
    // 没有可消费的记录时先在小队列观察该键是否会被重复访问。
    } else {
      // 新键从队首进入，让更早到达的条目先接受晋升检查。
      small_.push_front(entry);
      // 计入分配空间和索引份额，供淘汰时与小队列字节阈值比较。
      smallBytes_ += charge;
    }
    // 两个队列共用驻留总数，后续历史窗口按这个总数缩放。
    ++entries_;
  }

  // 同键替换通过分片版本检查后继承原位置和热度，驻留总数保持不变。
  void replace(Entry &old, Entry &fresh, size_t oldCharge, size_t freshCharge, const Tuning &) {
    // 旧条目的队列标志决定在哪条链上定位其挂钩。
    auto &queue = inMain(old) ? main_ : small_;
    // 把命中次数和所属队列一起交给新副本，回填本身不增加命中。
    Ops::state(fresh) = Ops::state(old);
    // 趁旧节点仍在链上把新节点插到它前面，保留与相邻条目的先后关系。
    queue.insert(queue.iterator_to(old), fresh);
    // 旧节点交还分片移出索引，已有读者仍可通过句柄持有它。
    queue.erase(queue.iterator_to(old));
    // 仅小队列需要换算新旧条目的计费差额，分片另行检查替换后的总预算。
    if (!inMain(fresh)) smallBytes_ = smallBytes_ - oldCharge + freshCharge;
  }

  // 显式失效或新值放不下时，按旧条目的热度决定是否让下次回填直入主队列。
  void erase(Entry &entry, size_t charge, const Tuning &tuning) {
    // 主队列成员已经取得资格，小队列成员则必须达到当前晋升门槛。
    if (inMain(entry) || hits(entry) >= tuning.promoteHits_.load(std::memory_order_relaxed))
      // 在扣减驻留数之前记下键哈希，旧值内容不会保存在历史中。
      remember(Ops::hash(entry), tuning);
    // 无论是否留下历史都必须摘链，随后分片才能复用挂钩暂存待释放条目。
    unlink(entry, charge);
  }

  // 每次为分片选出一个可移除的条目，晋升和轮转期间仍持有分片锁。
  Entry *evict(size_t budget, const Tuning &tuning) {
    // 用分片完整预算乘比例并向下取整，给新值腾空间时也沿用这个阈值。
    const auto smallBudget = size_t(double(budget) * tuning.smallRatio_.load(std::memory_order_relaxed));
    // 本次寻找淘汰对象的所有轮次使用同一个晋升门槛。
    const auto promoteHits = tuning.promoteHits_.load(std::memory_order_relaxed);
    // 晋升或轮转都没有释放容量，必须重新选队直到摘下一个条目或确认两队皆空。
    while (true) {
      // 小队列非空且达到字节阈值时先检查它，主队列为空时即使未达阈值也从这里选。
      if (!small_.empty() && (smallBytes_ >= smallBudget || main_.empty())) {
        // 从小队列停留最久的条目开始判断是否值得继续保留。
        auto &oldest = small_.back();
        // 命中不足的条目直接让出空间，避免一次性扫描挤入主队列。
        if (hits(oldest) < promoteHits) {
          // 保留近期淘汰键的哈希，使短期内再次回填的键有机会绕过小队列。
          remember(Ops::hash(oldest), tuning);
          // 按实际计费大小扣减小队列字节数，并从驻留总数中去掉该条目。
          unlink(oldest, Ops::charge(oldest));
          // 分片用返回的节点扣减总字节数、删除索引并安排释放引用。
          return &oldest;
        }
        // 达到门槛后只从小队列扣费，条目仍驻留在本分片。
        smallBytes_ -= Ops::charge(oldest);
        // 晋升时清零已用来取得资格的命中，之后的访问才能换取主队列轮转机会。
        Ops::state(oldest) = kMain;
        // 直接把原节点移到主队首，索引指针和驻留总数均无需改变。
        main_.splice(main_.begin(), small_, small_.iterator_to(oldest));
      // 小队列为空或尚未达到阈值时，优先从非空的主队列回收。
      } else if (!main_.empty()) {
        // 检查最早进入主队列或距上次轮转最久的节点。
        auto &oldest = main_.back();
        // 没有剩余命中次数就直接淘汰，主队列的容量淘汰不追加历史记录。
        if (!hits(oldest)) {
          // 主队列摘链不扣小队列字节数，因此这里可传零。
          unlink(oldest, 0);
          // 调用方仍会按该节点的真实大小结算分片总账。
          return &oldest;
        }
        // 用一次命中换取一轮保留机会，非零检查保证减法不会借用队列标志位。
        Ops::state(oldest) -= 1;
        // 移回队首让其他节点先受检查，持锁期间没有并发命中补回刚消耗的次数。
        main_.splice(main_.begin(), main_, main_.iterator_to(oldest));
      // 两条队列均空时，历史哈希也无法提供可释放的驻留对象。
      } else {
        // 通知 shrink 停止收缩，或让批量回收转向下一分片。
        return nullptr;
      }
    }
  }

 private:
  // 两个队列共用同一种侵入式链表，晋升可迁移挂钩而无需复制键值。
  using List = boost::intrusive::list<Entry, boost::intrusive::constant_time_size<false>>;
  // 每个主队列条目最多积攒三次轮转机会。
  static constexpr uint8_t kMaxHits = 3;
  // 低两位掩码将命中计数与更高位的队列标志分开。
  static constexpr uint8_t kHits = 3;  // the state bits counting hits
  // 第三位为一表示在主队列，为零表示驻留节点在小队列。
  static constexpr uint8_t kMain = 4;

  // 只取次数位，避免把主队列标志当作额外命中。
  static uint8_t hits(Entry &entry) { return Ops::state(entry) & kHits; }
  // 根据状态字节定位驻留节点所属的链表，替换和摘链都依赖这一位。
  static bool inMain(Entry &entry) { return Ops::state(entry) & kMain; }

  // 仅在条目离开分片队列时统一更新驻留数，晋升和同键替换不走这里。
  void unlink(Entry &entry, size_t charge) {
    // 下次裁剪历史时按减少后的驻留规模计算窗口。
    --entries_;
    // 按当前标志选择链表，侵入式节点只能从实际挂接的队列摘下。
    if (inMain(entry)) {
      // 主队列没有独立字节账，摘链后由分片负责总量结算。
      main_.erase(main_.iterator_to(entry));
    // 小队列移除还会影响下一轮优先检查哪条队列。
    } else {
      // 释放该节点的链表挂钩，供分片的待释放列表使用。
      small_.erase(small_.iterator_to(entry));
      // 扣除调用方传入的完整计费大小，保持小队列占用与剩余节点一致。
      smallBytes_ -= charge;
    }
  }

  // 记录一次可供后续入队消费的历史位置，不持有旧条目引用。
  void remember(uint64_t hash, const Tuning &tuning) {
    // 只保留键哈希低三十二位，碰撞可能改变新键的入队选择，取值仍查分片索引。
    const auto ghost = uint32_t(hash);
    // 用队首序号加现有长度算出新位置，重复哈希只让最新位置有效。
    ghosts_[ghost] = ghostFront_ + uint32_t(ghostOrder_.size());
    // 每次记忆都在队尾占一个位置，即使同一哈希的旧位置尚未过期。
    ghostOrder_.push_back(ghost);
    // 追加后立即按当前比例裁剪，窗口为零时刚写入的记录也会失效。
    trimGhosts(tuning);
  }

  // Consumes the key's ghost, if any.
  // 只有仍有效且尚未消费的历史哈希才能让本次插入跳过小队列。
  bool recall(uint64_t hash, const Tuning &tuning) {
    // A lowered ratio or a shrunk shard applies before the ghost is consulted.
    // 先应用缩容或比例下调，避免已经超出窗口的记录影响这次入队。
    trimGhosts(tuning);
    // The position stays in ghostOrder_ until it ages out.
    // 删除映射成功才算命中，保留顺序队列中的位置使后续序号不变。
    return ghosts_.erase(uint32_t(hash)) != 0;
  }

  // 按最近记录的位置数限制历史长度，同时维护每个哈希的最新有效映射。
  void trimGhosts(const Tuning &tuning) {
    // Positions of consumed or remembered-again hashes count too, which
    // bounds ghostOrder_; the ghost spans the latest `limit` remembered keys.
    // 驻留总数乘比例后向下取整，驻留很少时即使比例非零也可能没有历史。
    const auto limit = size_t(double(entries_) * tuning.ghostRatio_.load(std::memory_order_relaxed));
    // 逐个移除超出窗口的最早位置，已消费和重复的位置也占用窗口。
    while (ghostOrder_.size() > limit) {
      // 按最早位置的哈希查找当前映射，若已消费则查不到。
      auto found = ghosts_.find(ghostOrder_.front());
      // 只有映射仍指向这个旧位置才删除，防止误删相同哈希后来写入的记录。
      if (found != ghosts_.end() && found->second == ghostFront_) ghosts_.erase(found);
      // 无论映射是否还在，过期位置都要从顺序队列移除。
      ghostOrder_.pop_front();
      // 同步推进队首序号，按无符号三十二位回绕以匹配写入时的位置计算。
      ++ghostFront_;
    }
  }

  // 小队列容纳尚待观察的新键，队尾优先接受晋升检查。
  List small_;
  // 主队列容纳晋升或历史命中的条目，仍有命中次数的队尾节点可重新排队。
  List main_;
  // 只累计小队列驻留节点的计费字节，供选择淘汰来源时使用。
  size_t smallBytes_ = 0;
  // 两条链的节点总数决定历史窗口大小，不包含已摘链但仍被读者持有的对象。
  size_t entries_ = 0;
  // The ghost: the low 32 bits of the key hashes remembered, oldest first,
  // and the latest position of each one not yet consumed. A false match only
  // admits a new key to the main FIFO.
  // 按记录先后保存截短的哈希，队首最旧，消费映射时不会从中间删位置。
  std::deque<uint32_t> ghostOrder_;
  // 队首位置的逻辑序号使队列弹出后无需重写其余映射。
  uint32_t ghostFront_ = 0;  // the position of ghostOrder_.front(), wrapping
  // 从哈希低三十二位映射到最新未消费的位置，供再次入队和过期核对使用。
  robin_hood::unordered_flat_map<uint32_t, uint32_t> ghosts_;
};

}  // namespace hf3fs::meta::eviction
