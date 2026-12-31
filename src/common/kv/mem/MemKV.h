#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <folly/Synchronized.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/String.h"

namespace hf3fs::kv::mem {

// 范围读未指定正数上限时，每页默认最多返回 25 个可见键。
inline int32_t memKvDefaultLimit = 25;

// 按键保存进程内的提交历史，同一把读写锁协调快照读取、冲突检查和版本发布。
class MemKV : public folly::MoveOnly {
 public:
  // 事务在提交前保存带占位区的键值副本，分配版本后才能确定最终内容。
  struct VersionstampedKV {
    // 键模式下这里存放模板，值模式下这里已经是最终索引键。
    std::string key;
    // 值模式下预留十字节供提交时覆盖，其余字节按原样写入。
    std::string value;
    // 为真时版本戳写入键，为假时写入值。
    bool onKey;
    // 从目标字符串起点计数的字节偏移，指向占位区首字节。
    uint32_t offset;

    // 暂存键模板，提交时用版本和批内序号区分同批生成的键。
    static VersionstampedKV versionstampedKey(std::string key, uint32_t offset, std::string value) {
      // 选择键作为覆盖目标，关联的值无需改写。
      return {key, value, true, offset};
    }

    // 暂存固定键和值模板，供控制记录把激活版本写入值尾部。
    static VersionstampedKV versionstampedValue(std::string key, std::string value, uint32_t offset) {
      // 保持索引键不变，偏移相对于值的起点。
      return {key, value, false, offset};
    }
  };

  // 按指定读版本查找单键，成功返回的空可选值表示该快照中键不存在。
  Result<std::optional<String>> get(std::string_view key, int64_t readVersion) const {
    // 共享锁覆盖两层查找和结果复制，阻止恢复操作在读取期间删除历史。
    std::shared_lock<std::shared_mutex> lock(mutex_);

    // 按完整键定位版本链，未写过的键没有外层条目。
    auto it = map_.find(String(key));
    // 没有历史时返回缺失，普通点读在进入这里之前就已登记该键。
    if (it == map_.end()) {
      return std::optional<String>();
    }

    // 定位首个晚于快照的版本，其前一项才可能对本次读取可见。
    auto version_it = it->second.upper_bound(readVersion);
    // 若所有记录都晚于读版本，迭代器已在开头，不能回退。
    if (version_it != it->second.begin()) {
      // 只取不晚于快照的最后一次修改。
      --version_it;
      // 最新可见记录若为删除标记，就不能继续向前寻找旧值。
      if (version_it->second.has_value()) {
        // 在释放共享锁前复制值，使返回结果不依赖表内引用。
        return std::make_optional(version_it->second.value());
      }
    }
    // 尚未创建和已经删除在这个读版本下都表现为缺失。
    return std::optional<String>();
  }

  // 依两端各自的包含标志按键升序扫描，页大小只计算快照可见的键值对。
  Result<IReadOnlyTransaction::GetRangeResult> getRange(const IReadOnlyTransaction::KeySelector &begin,
                                                        const IReadOnlyTransaction::KeySelector &end,
                                                        int32_t limit,
                                                        int64_t readVersion) const {
    // 零或负数都采用默认页长，避免循环在首个键前就停止。
    if (limit < 1) {
      limit = memKvDefaultLimit;
    }
    // 扫描期间持有表的共享锁，提交和历史裁剪都不能改变遍历范围。
    std::shared_lock<std::shared_mutex> lock(mutex_);

    // 收集可见键值的副本，允许调用方在解锁后继续归并事务内修改。
    std::vector<IReadOnlyTransaction::KeyValue> kvs;

    // 逆序区间必为空，端点相同时仅双闭区间可能包含该键。
    if (begin.key > end.key || (begin.key == end.key && !(begin.inclusive && end.inclusive))) {
      // 空区间无需续读，也避免从较后的起点向前方终点遍历。
      return IReadOnlyTransaction::GetRangeResult(std::move(kvs), false);
    }

    // 包含起点时从首个大于等于它的键开始，否则跳过同名键。
    auto begin_it = begin.inclusive ? map_.lower_bound(begin.key) : map_.upper_bound(begin.key);
    // 结束迭代器指向首个不属于区间的键，闭右端须越过同名键。
    auto end_it = end.inclusive ? map_.upper_bound(end.key) : map_.lower_bound(end.key);
    // 每轮检查一个候选键，达到可见条数上限或区间末端即停。
    while (begin_it != end_it && kvs.size() < (size_t)limit) {
      // 对所有候选键使用同一读版本，排除快照之后的写入。
      auto version_it = begin_it->second.upper_bound(readVersion);
      // 只有首条历史不晚于快照时才有可回退的记录。
      if (version_it != begin_it->second.begin()) {
        // 取快照内最后一次修改，后续版本不会影响这次扫描。
        --version_it;
        // 若这次修改是删除，整个键跳过且不占页内名额。
        if (version_it->second.has_value()) {
          // 把当前键及其可见值一起复制，保持外层映射的键序。
          kvs.emplace_back(begin_it->first, version_it->second.value());
        }
      }
      // 即使键不可见也要推进，否则会反复检查同一条历史。
      ++begin_it;
    }

    // 续页标志只说明仍有候选键，余下的历史可能全都不可见。
    return IReadOnlyTransaction::GetRangeResult(std::move(kvs), begin_it != end_it);
  }

  // 在一个独占临界区内验证读依赖并写入整批变更，返回内存提交版本。
  Result<int64_t> commit(int64_t readVersion,
                         const std::unordered_set<String> &readKeys,
                         const std::vector<std::pair<String, String>> readRanges,
                         const std::vector<std::pair<String, std::optional<String>>> changes,
                         const std::vector<VersionstampedKV> versionstampedChanges,
                         const std::vector<std::pair<String, String>> writeRanges = {}) {
    // if transaction contains no updates, don't need commit.
    // 没有任何待发布项就跳过读集校验，ControlStore::fenceKey 单独声明的写区间也算待发布项。
    if (changes.empty() && versionstampedChanges.empty() && writeRanges.empty()) {
      // 无写入仍算成功，但没有可供上层取用的提交版本。
      return -1;  // return a invalid version
    }
    // 有写入时必须先选好读版本，负值无法作为冲突检查的基准。
    if (readVersion < 0) {
      return makeError(TransactionCode::kFailed, "MemKV transaction invalid version!");
    }

    // 从校验到写完始终排斥其他提交和读取，冲突早退时自动解锁且尚未改表。
    std::unique_lock<std::shared_mutex> lock(mutex_);

    // A transaction that started before the oldest kept fence is conflicted
    // conservatively: the pruned fences it may have missed are unknown.
    // 读版本早于已丢弃屏障的最高版本时无法排除遗漏，相等则无需检查这些屏障。
    if (readVersion < prunedFenceVersion_) {
      // 已无法逐条核对被裁掉的区间，因此即使读集为空也返回冲突。
      return makeError(TransactionCode::kConflict, "MemKV transaction conflicts!");
    }

    // check conflict
    // 只检查登记的读依赖，两个事务仅写同一个键不会因此互相冲突。
    for (auto &key : readKeys) {
      // 查找提交时的历史，才能发现读后新增的键。
      auto it = map_.find(key);
      // 键没有历史时仍要在下方检查不伴随数据写入的屏障。
      if (it != map_.end()) {
        // 跳过快照已包含的修改，只寻找更晚的记录。
        auto version_it = it->second.upper_bound(readVersion);
        // 后续写入即使只是删除或写回相同内容，也会使该读依赖失效。
        if (version_it != it->second.end()) {
          return makeError(TransactionCode::kConflict, "MemKV transaction conflicts!");
        }
      }
      // 在键尾追加零字节构造仅含此键的半开区间，用来匹配显式写屏障。
      if (fencedSince(readVersion, key, TransactionHelper::keyAfter(key))) {
        // 命中较新的屏障时即使键值未变也要拒绝提交。
        return makeError(TransactionCode::kConflict, "MemKV transaction conflicts!");
      }
    }
    // 逐段验证范围读依赖，连读取时为空的键间空隙也受保护。
    for (auto &range : readRanges) {
      // 从含左端的首个历史键开始，避免漏掉恰在起点的插入。
      auto it = map_.lower_bound(range.first);
      // 右端不属于读集，到达它或表尾就结束本段检查。
      while (it != map_.end() && it->first < range.second) {
        // 在当前键的版本链中查找读后发生的新增、覆盖或删除。
        auto version_it = it->second.upper_bound(readVersion);
        // 只要区间内一个键出现更新，就拒绝整批待写项。
        if (version_it != it->second.end()) {
          return makeError(TransactionCode::kConflict, "MemKV transaction conflicts!");
        }
        // 当前键未发生读后变化，继续检查区间内的下一个键。
        it++;
      }
      // 区间内没有数据变化也可能与控制事务声明的写屏障相交。
      if (fencedSince(readVersion, range.first, range.second)) {
        // 屏障冲突同样在分配版本前返回，避免留下部分写入。
        return makeError(TransactionCode::kConflict, "MemKV transaction conflicts!");
      }
    }

    // 全部依赖通过后才递增全局版本，本批屏障和数据共用这个版本。
    auto version = ++version_;
    // 按声明顺序发布本次提交的所有半开写冲突区间。
    for (auto &range : writeRanges) {
      // 记录提交版本以区分屏障生效前后取得的快照。
      writeFences_.push_back(WriteFence{range.first, range.second, version});
      // 每追加一条就检查容量，单次提交大量区间时也会触发裁剪。
      pruneWriteFences();
    }
    // 每次提交从零开始给带版本戳的修改编号。
    uint16_t seq = 0;
    // 按暂存顺序处理副本，原事务里的模板仍保留占位内容。
    for (auto change : versionstampedChanges) {
      // 先填入本次版本和当前序号，再为下一项递增序号。
      Versionstamp(version, seq++).update(change);
      // 生成的键若已有任何历史就触发致命检查，固定键上的值更新不受此限。
      XLOGF_IF(FATAL, change.onKey && map_.contains(change.key), "shouldn't happen");
      // 用完成替换后的键索引本版本的值。
      map_[change.key][version] = change.value;
    }
    // 普通修改最后写入，同键同版本时会覆盖刚写入的版本戳结果。
    for (auto &change : changes) {
      // 可选值存在表示写入，长度为零的字符串也是有效值。
      if (change.second.has_value()) {
        // 只改本版本的槽位，较早快照仍可读取原值。
        map_[change.first][version] = change.second.value();
      } else {
        // 用空可选值记录删除版本，保留此前的历史供旧快照读取。
        map_[change.first][version] = std::nullopt;
      }
    }
    // 解锁后，读版本不早于本批版本的事务才能看到这批修改，旧快照仍按原版本查表。
    return version;
  }

  // 为新事务或重置后的首次取版提供当前内存版本。
  int64_t version() const {
    // 与提交和回退互斥，防止取到数据尚未写完的版本号。
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return version_;
  }

  // 排队保存回退点，键值历史留在原表中供恢复时按版本截断。
  void backup() {
    // 先锁备份队列，和恢复路径保持相同的取锁顺序。
    auto guard = states_.lock();
    // 再持表的共享锁，使版本号和屏障历史来自同一时刻。
    std::shared_lock lock(mutex_);
    // Fence history is part of the snapshot: later commits may prune entries
    // that transactions from before this backup still need when replayed.
    // 复制屏障及裁剪边界，后续提交即使淘汰旧记录也不影响备份。
    guard->push(Backup{version_, writeFences_, prunedFenceVersion_});
  }

  // 按先进先出消耗回退点，调用方须确保队列非空。
  void restore() {
    // 持有队列锁直到表恢复完毕，避免另一轮备份或恢复插入。
    auto guard = states_.lock();
    // 移出最早保存的状态，保留其中独立的屏障副本。
    auto saved = std::move(guard->front());
    // 弹出后该回退点不再可用。
    guard->pop();
    // 将保存的状态交给持表独占锁的重载执行历史截断。
    restore(std::move(saved));
  }

 private:
  // 十字节版本戳按提交版本在前、批内序号在后的顺序排列。
  struct Versionstamp {
    // 前八字节承载同一批修改共享的提交版本。
    std::array<uint8_t, 8> version;
    // 后两字节区分本次提交内不同的版本戳写入。
    std::array<uint8_t, 2> seq;

    // 两部分均转成大端字节，使相同前缀下的版本戳可按字节序比较。
    Versionstamp(uint64_t version, uint16_t seq)
        : version(folly::bit_cast<std::array<uint8_t, 8>>(folly::Endian::big64(version))),
          seq(folly::bit_cast<std::array<uint8_t, 2>>(folly::Endian::big16(seq))) {}

    // 原位覆盖模板预留的十字节，字符串长度与其余内容保持不变。
    void update(VersionstampedKV &kv) const {
      // 由暂存时的模式选出唯一需要替换的字符串。
      auto &str = kv.onKey ? kv.key : kv.value;
      // 偏移以目标字符串的首字节为零点。
      auto offset = kv.offset;
      // 事务入口应已验证占位空间，此处检测到越界会触发致命日志。
      XLOGF_IF(FATAL, offset + 10 > str.size(), "{} {}", offset, str.size());
      // 直接复制整个版本戳的对象表示，依赖下方的布局大小检查。
      memcpy(str.data() + offset, (char *)this, 10);
    }
  };
  // 编译期约束结构总长与协议的十字节占位区一致。
  static_assert(sizeof(Versionstamp) == 10);

  // A write conflict range declared without a mutation, like FDB's
  // addWriteConflictRange: it is recorded with its commit version so that
  // later commits whose read set intersects it at an older version conflict.
  // 写屏障只参与冲突判定，无需在键值表中制造数据版本。
  struct WriteFence {
    // 屏障覆盖的首个键，包含该端点。
    String begin;
    // 屏障的排他上界，恰从此键开始的读区间不相交。
    String end;
    // 仅持有更早快照的事务需要检查此屏障。
    int64_t version;
  };

  // 回退点记录无法单靠键值历史重建的提交状态。
  struct Backup {
    // 恢复时保留此版本及以前的键值记录。
    int64_t version;
    // 保存备份时仍有效的显式写屏障，包括后来可能被裁掉的条目。
    std::vector<WriteFence> writeFences;
    // 回退时同步还原保守判冲突的版本边界。
    int64_t prunedFenceVersion;
  };

  // Bounds the fence log: a fence only matters to transactions that read
  // before it committed, which are short-lived. The oldest fences are dropped
  // and their frontier remembered, so a rare older transaction is conflicted
  // instead of silently losing the fence.
  // 在提交独占锁内分批淘汰较早的屏障，给后续追加留出空间。
  void pruneWriteFences() {
    // 条目数恰好达到容量时仍保留全部记录。
    if (writeFences_.size() <= kMaxWriteFences) return;
    // 按追加顺序只保留最新的半个容量，即 2048 条屏障。
    const auto keepFrom = writeFences_.end() - (kMaxWriteFences / 2);
    // 用最后一条被移除记录的版本推进边界，同一版本的屏障可能分居两侧。
    prunedFenceVersion_ = std::max(prunedFenceVersion_, std::prev(keepFrom)->version);
    // 记住裁剪边界后才删除前缀，供旧事务在提交入口保守判冲突。
    writeFences_.erase(writeFences_.begin(), keepFrom);
  }

  // Whether a write fence committed after readVersion intersects [begin, end).
  // 在提交锁内判断读区间是否碰到快照之后发布的写屏障。
  bool fencedSince(int64_t readVersion, std::string_view begin, std::string_view end) const {
    // 按保留顺序检查每个声明，遇到首个匹配就能结束。
    for (const auto &fence : writeFences_) {
      // 两个非空半开区间只接触端点时不冲突，这里没有另行排除空读区间。
      if (fence.version > readVersion && fence.begin < end && begin < fence.end) return true;
    }
    // 没有更晚且相交的屏障，继续验证其他读依赖。
    return false;
  }

  // 按保存版本截断当前历史，只能撤销后续修改，无法重建已被删掉的版本。
  void restore(Backup saved) {
    // 独占整张表直到版本、屏障和所有键的历史重新一致。
    std::unique_lock<std::shared_mutex> lock(mutex_);
    // 此后提交从保存的版本号继续分配。
    version_ = saved.version;
    // 用备份副本替换当前屏障，撤销备份后声明的冲突区间。
    writeFences_ = std::move(saved.writeFences);
    // 避免用后续裁剪产生的边界误判回退后的事务。
    prunedFenceVersion_ = saved.prunedFenceVersion;

    // remove all modification after version
    // 从最小键起逐条清除回退点之后的版本。
    auto iter = map_.begin();
    // 每轮可能删除整个键，因此由各分支负责推进迭代器。
    while (iter != map_.end()) {
      // 直接修改该键的历史，保留仍属于回退点的记录。
      auto &values = iter->second;
      // 第一条版本至少为回退点加一的记录就是待删后缀起点。
      auto pos = values.lower_bound(version_ + 1);
      // 没有后续写入时无需改动这条版本链。
      if (pos != values.end()) {
        // 同时撤销后续写值与删除标记，使旧值重新可见。
        values.erase(pos, values.end());
      }
      // 所有版本均被撤销表示这个键在回退点还没有历史。
      if (values.empty()) {
        // 先取得下一键的位置，再移除当前键以免复用失效迭代器。
        map_.erase(iter++);
      } else {
        // 保留非空历史并转向下一键。
        iter++;
      }
    }
  }

  // 清空当前表及冲突状态，独立的备份队列不在清理范围内。
  void clear() {
    // 清空期间阻止事务读到部分重置的状态。
    std::unique_lock lock(mutex_);
    // 丢弃所有键的历史，已有回退点也无法凭版本号重建这些值。
    map_.clear();
    // 清除与旧表对应的显式写屏障。
    writeFences_.clear();
    // 新表没有被裁掉的屏障，旧边界不再适用。
    prunedFenceVersion_ = 0;
    // 恢复初始版本，下一批有效提交将得到版本一。
    version_ = 0;
  }

 private:
  friend struct MemKVTestAccess;
  // 共享读保护历史和版本，独占写将提交验证、发布或回退各自包在同一临界区。
  mutable std::shared_mutex mutex_;
  // 队列自带互斥锁，备份和恢复均先锁队列再锁表。
  folly::Synchronized<std::queue<Backup>, std::mutex> states_;
  // 屏障上限按区间条数计算，一次提交可以占用多条。
  static constexpr size_t kMaxWriteFences = 4096;

  // 外层按键排序供范围扫描，内层按提交版本排序，空可选值标记该版本删除。
  std::map<String, std::map<int64_t, std::optional<String>>, std::less<>> map_;
  // 按提交顺序保存尚未裁剪的写区间，供点读与范围读共同查询。
  std::vector<WriteFence> writeFences_;
  // 已裁掉屏障的最大提交版本，初始零表示没有遗漏的正版本。
  int64_t prunedFenceVersion_ = 0;  // every dropped fence committed at or before this
  // 当前表版本从零开始，仅有写入或写屏障的成功提交才向前推进。
  int64_t version_ = 0;
};

}  // namespace hf3fs::kv::mem
