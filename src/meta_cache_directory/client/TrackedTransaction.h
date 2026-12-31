#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <limits>
#include <map>
#include <mutex>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/kv/mem/MemTransaction.h"
#include "fdb/FDBTransaction.h"
#include "meta_cache_directory/client/Writer.h"

namespace hf3fs::meta_cache_directory::client {

// Maps a mutated key to the cache dependencies it invalidates, and hears about
// the keys a tracked transaction committed. A key that maps to nothing is never
// cached, so a transaction touching only such keys commits without contacting
// the directory and reports nothing.
// 由上层策略定义哪些键影响目录以及哪些读取和提交结果可以进入本地缓存。
class KeyPolicy {
 public:
  // 允许通过策略接口销毁具体实现，事务本身只借用策略。
  virtual ~KeyPolicy() = default;
  // 把本次变更影响的点键和前缀依赖追加到已有写集。
  virtual void dependencies(std::string_view key, std::vector<Dependency> &out) const = 0;
  // The keys with dependencies that a transaction just committed successfully.
  // The directory already fences them; this only lets a local cache drop its
  // own copies early.
  // 成功后 MetaKeyPolicy 淘汰本机点值，MetadataWriter 只登记依赖，无本机缓存要清理。
  virtual void committed(std::span<const String> keys) const = 0;
  // Admission only; these callbacks never replace the transaction's real read.
  // Cache maintenance runs after the read or commit it follows has succeeded
  // and has no failure to report, hence noexcept.
  // 默认跳过读回填所需的版本查询，写屏障仍可独立请求版本。
  virtual bool cacheReads(std::string_view) const noexcept { return false; }
  // Whether reads served or admitted through the local cache, and the version
  // labels derived from them, may currently ask for the read version.
  // 告知 FDB 路径是否值得随首次读取预取版本，默认不预取。
  virtual bool readsNeedVersion() const noexcept { return false; }
  // 接收真实读取的键、可空值和快照版本，空值表示该键不存在。
  virtual void loaded(std::string_view, const std::optional<String> &, int64_t) const noexcept {}
  // The point mutations of a committed transaction by key, an absent value
  // being an explicit clear. Only INOD/DENT keys the attempt mutated exactly
  // once, through set() or clear(), and accepted by cacheCommits() are
  // reported, and only directories advertising same-version collision
  // protection permit their admission. Each value remains validated before use.
  // 按键移交可确定的最终点写结果，空值专门表示删除。
  using CommittedValues = std::map<String, std::optional<String>, std::less<>>;
  // 由策略逐键决定是否保留成功点写的内容，默认不保留。
  virtual bool cacheCommits(std::string_view) const noexcept { return false; }
  // 提交成功并尝试结束登记后，策略可按提交版本接管整批候选值。
  virtual void committedValues(CommittedValues, int64_t) const noexcept {}
};

// A kv transaction that registers its write set with the directory when it
// commits. It derives from the engine's transaction type (rather than wrapping
// one) so that the retry strategy keeps recognizing it and its native
// retry/backoff path, and it takes over a transaction the kv engine created so
// that the engine's spreading over FDB client threads is preserved.
//
// Mutations are recorded per attempt. A commit that reaches the engine ends
// the attempt, whatever its outcome: the record is cleared, cached reads stop,
// and the engine refuses further use until reset(), a native retry or cancel()
// (IReadWriteTransaction::checkUsable), which clear the record too. A retried
// attempt therefore registers only what it writes again. A commit() refused by
// the Writer before the engine was contacted keeps the attempt: the same write
// set can be committed again.
//
// Committed values are recorded by the set()/clear() overrides below, after
// the engine applied them, for INOD/DENT keys only. Every mutation of such a
// key passes beforeMutation() under that key, including an explicitly
// qualified Base one: set(), clear() and versionstamped values name it
// directly, versionstamped keys can never resolve to INOD/DENT, and INOD/DENT
// range clears are refused (any range clear drops all values regardless). A
// key mutated more than once in an attempt is never reported: concurrent writes
// may complete in another order than the engine applied them, and a bypassing
// or versionstamped write records no value.
// 继承原生事务以保留引擎重试机制，并在写入和提交边界接入缓存目录。
template <typename Base>
class TrackedTransaction final : public Base {
 public:
  // 仅允许已接入变更检查和重置钩子的两种原生事务。
  static_assert(std::is_same_v<Base, kv::FDBTransaction> || std::is_same_v<Base, kv::MemTransaction>,
                "TrackedTransaction supports FDB and MemKV transactions");

  // FDB: takes over the (lazy) transaction the engine created, keeping the
  // engine's choice of FDB client thread. MemKV: a fresh transaction over the
  // store the engine's transaction uses (MemTransaction is not movable).
  // 构造参数可为移入的 FDB 事务或供 MemKV 新建事务的存储引用。
  template <typename Arg>
  TrackedTransaction(Arg &&base, Writer &writer, const KeyPolicy &policy)
      // 转发引擎提供的基础对象，保留 FDB 已选的客户端线程。
      : Base(std::forward<Arg>(base)),
        // 借用写入器，后续所有重试都通过它重新登记。
        writer_(writer),
        // 策略由外层引擎或 MetadataWriter 持有，需覆盖事务生命周期。
        policy_(policy) {
    // Cache reads and the Writer's fenced commit preparation ask for the
    // version after reading; let FDB resolve it alongside the first read. With
    // neither in use (no ready read cache, fences skipped) nothing asks for it.
    // Decided once per transaction: a switch flipped meanwhile only costs or
    // saves one request, since getReadVersion() still works on demand.
    // 只有 FDB 支持把读版本请求与首次读取并行发出。
    if constexpr (std::is_same_v<Base, kv::FDBTransaction>) {
      // 缓存读取或提交屏障需要版本时提前请求，配置变化后仍可按需获取。
      if (policy_.readsNeedVersion() || writer_.needsReadVersion()) this->prefetchReadVersionOnRead();
    }
  }

  // 向元数据写入方声明此事务支持跟踪，逐键依赖仍由变更钩子检查。
  Result<Void> checkMetadataWrite() const override { return Void{}; }

  // 只读缓存和允许回填两个阶段都可以使用已有副本。
  bool cacheUsable() const override { return cacheUse() != CacheUse::None; }
  // 校验路径拒绝回填时只收紧权限，保留仍可使用的缓存读取能力。
  void disableCacheFill() override {
    // 只允许从可回填状态降级。
    auto expected = CacheUse::Fill;
    // 原子比较避免并发写入已禁用缓存后又被恢复成可读。
    cacheUse_.compare_exchange_strong(expected, CacheUse::Read, std::memory_order_acq_rel);
  }
  // 只有尚未发生写入且未显式关闭回填时才能自动接纳读值。
  bool cacheFillAllowed() const override { return cacheUse() == CacheUse::Fill; }
  // Written keys are labeled by exactly the rule that lets their committed
  // values fill the local cache, see committedValues().
  // 为批量创建等响应区分未写过的键、无法标记的写入和可标记的最终值。
  std::optional<uint64_t> committedLabel(std::string_view key) const override {
    // 与提交发布、重置清理共用锁，保证写记录和版本来自同一轮。
    std::lock_guard lock(mutex_);
    // 只查上一次成功提交保留的元数据写记录。
    auto found = committedWrites_.find(key);
    // 未写过时返回空，BatchedOp::labelCreate 可用读版本，labelReturned 则返回零。
    if (found == committedWrites_.end()) return std::nullopt;
    // 取出该键是否只有一次可确定写入的证据。
    const auto &write = found->second;
    // 重复写或没有记录值时明确返回零，禁止回退到旧读版本。
    return write.recorded && !write.repeated ? committedLabel_ : 0;
  }

  // One attempt has one read version; every admitted read needs it.
  // 外部指定快照时废弃本地记忆的读版本。
  void setReadVersion(int64_t version) override {
    // 先发布未知标记，后续读取需向引擎确认实际版本。
    readVersion_.store(-1, std::memory_order_release);
    // 由底层事务应用调用方指定的版本。
    Base::setReadVersion(version);
  }
  // 在同一次尝试中复用已成功取得的非负读版本。
  CoTryTask<int64_t> getReadVersion() override {
    // The remembered version must not outlive the attempt either.
    // 先检查事务是否已经提交，避免缓存命中绕过引擎的使用限制。
    CO_RETURN_ON_ERROR(this->checkUsable());
    // 命中已发布的版本时省去重复的引擎请求。
    if (const auto known = readVersion_.load(std::memory_order_acquire); known >= 0) co_return known;
    // 未知时等待底层事务给出本轮快照版本。
    auto version = co_await Base::getReadVersion();
    // 仅记住成功且非负的版本，失败不会污染后续查询。
    if (version && *version >= 0) readVersion_.store(*version, std::memory_order_release);
    // 原样返回引擎结果，由读回填和写准备分别决定失败后果。
    co_return version;
  }

  // 普通点读沿用引擎的读冲突语义，并允许策略接收结果。
  CoTryTask<std::optional<String>> get(std::string_view key) override { return read(key, false); }
  // 快照点读走相同回填逻辑，但底层使用快照接口。
  CoTryTask<std::optional<String>> snapshotGet(std::string_view key) override { return read(key, true); }
  // 绕过 read 的回填和取版本步骤，底层 FDB 仍可能随首次读取预取版本。
  CoTryTask<std::optional<String>> snapshotGetNoFill(std::string_view key) override { return Base::snapshotGet(key); }

  // 先让引擎执行点写及变更检查，再记录可用于提交回填的值。
  CoTryTask<void> set(std::string_view key, std::string_view value) override {
    // 底层检查会先调用 beforeMutation 收集该键的依赖。
    auto result = co_await Base::set(key, value);
    // 只有点写被接受才复制调用方的值，避免提交时引用已失效。
    if (result) recordWrite(key, String(value));
    // 这里返回点写状态，事务仍需另行提交。
    co_return result;
  }
  // 删除也要区分引擎已接受的清除和没有记录的变更。
  CoTryTask<void> clear(std::string_view key) override {
    // 先经底层变更钩子登记依赖，再在事务中清除该键。
    auto result = co_await Base::clear(key);
    // 成功后用空值记录删除，MetaCache 可缓存目录项不存在的结果，但不缓存缺失的 inode。
    if (result) recordWrite(key, std::nullopt);
    // 删除失败时不留下成功清除的候选值。
    co_return result;
  }

  // 在原生提交前登记依赖，之后分开处理业务结果、目录收尾和本地缓存。
  CoTryTask<void> commit() override {
    // 保留调用方的取消令牌，在准备前后两个安全点检查。
    const auto cancellation = co_await folly::coro::co_current_cancellation_token;
    // 尚未登记时可直接取消整个事务。
    if (cancellation.isCancellationRequested()) {
      // 等待引擎清理本轮状态，取消本身失败时优先传回该错误。
      CO_RETURN_ON_ERROR(co_await cancel());
      // 明确告诉上层业务提交未启动。
      co_return makeError(TransactionCode::kCanceled);
    }
    // 没有影响缓存的依赖时无需请求许可和登记桶。
    if (dependencies_.empty()) {
      // 仍经过引擎的提交检查，但不占用 Writer 在途计数，也不受其停机开关限制。
      auto committed = co_await Base::commit();
      // 不论提交成败都停止本轮缓存读取。
      endCacheUse();
      // 无登记需要收尾，直接返回业务结果。
      co_return committed;
    }

    // 用本轮完整依赖声明冲突并等待所有目标分片登记。
    auto attempt = co_await writer_.prepare(*this, dependencies_);
    // 准备失败尚未进入原生提交，保留本轮写集供再次准备。
    CO_RETURN_ON_ERROR(attempt);
    // 登记期间屏蔽了取消，必须在发起不可随意中断的提交前复查。
    if (cancellation.isCancellationRequested()) {
      // 业务写入尚未提交，用空版本上界结束登记。
      co_await writer_.abandon(std::move(*attempt));
      // 再取消底层事务，清除已跟踪的变更。
      CO_RETURN_ON_ERROR(co_await cancel());
      // 清理成功后才向调用方报告取消。
      co_return makeError(TransactionCode::kCanceled);
    }
    // 任一许可在准备期间过期，都不能继续使用这一组授权。
    if (!attempt->permitsValid()) {
      // 先尝试解除已经取得的目录登记，保留原生事务。
      co_await writer_.abandon(std::move(*attempt));
      // 返回可重试错误，本轮写集仍在，若直接再调 commit 则重新取许可并登记。
      co_return makeError(TransactionCode::kRetryable, "write permit expired before commit");
    }
    // 接管需要淘汰的键列表，避免随后清理尝试状态时丢失。
    auto keys = std::move(keys_);
    // 只有所有目标均支持同版本保护且可读时才接纳直接写值。
    const bool fill = attempt->allowsCommitValueCache();
    // 满足分片条件才提取单次点写的值，否则不生成回填批次。
    auto values = fill ? committedValues() : KeyPolicy::CommittedValues{};
    // Kept for committedLabel(); moving costs the hot write path nothing.
    // 移出逐键写记录，提交后仍需据此区分未写和无法标记。
    auto written = takeWrites();
    // Keep dependencies until the native commit finishes. An explicitly
    // qualified Base::commit must never reuse this write set without Writer.
    // 本次原生提交已完成登记，beforeCommit 可放行，作用域外直接调用基类仍受检查。
    commitAuthorized_ = true;
    // 无论如何离开此作用域都撤销提交授权。
    SCOPE_EXIT { commitAuthorized_ = false; };
    // Own the commit through its terminal outcome: a cancelled frame must not
    // forget a commit that may already have happened.
    // 屏蔽外层取消直至底层返回结果，避免已发出的提交无人收尾。
    auto committed = co_await folly::coro::co_withCancellation(folly::CancellationToken{}, Base::commit());
    // 清除本轮写集和读版本并关闭缓存，后续重试需重置事务。
    forget(CacheUse::None);
    // The directory fences these keys from here on; dropping the local copies
    // now only spares the next reader a Stale verdict and a reload.
    // 确定成功后先淘汰本地旧副本，减少下一次读取遇到过期项的机会。
    if (committed) policy_.committed(keys);
    // 移交登记并等待前台收尾，未知提交或通知失败由服务端恢复。
    co_await writer_.complete(std::move(*attempt), *this, committed);
    // Only after the directory finish: until then the bucket is LOCKED. The
    // recorded payloads are published without reading the database again.
    // 默认不给提交值附可复用版本，零表示无法安全标记。
    uint64_t label = 0;
    // 此处只看业务结果和候选资格，前台通知失败也可尝试回填，使用时仍须校验桶。
    if (committed && fill && !values.empty()) {
      // 获取本次提交的实际版本，查询失败则跳过回填并保持零标签。
      if (auto version = Base::getCommittedVersionResult()) {
        // As for the cache fill: never label at the largest encodable version.
        // 最大可编码版本无法再上调以排除同版本碰撞，因此只标记其下的正版本。
        if (*version > 0 && *version != std::numeric_limits<int64_t>::max()) label = uint64_t(*version);
        // 把候选值和实际版本交给策略，MetaKeyPolicy 会排除最大版本。
        policy_.committedValues(std::move(values), *version);
      }
    }
    // 失败尝试不能为上层响应提供已提交键的标签。
    if (committed) {
      // 在同一临界区发布写记录和对应版本，供 committedLabel 成对读取。
      std::lock_guard lock(mutex_);
      // 即使无法回填也保留写过哪些键，防止误用这些键的旧读版本。
      committedWrites_ = std::move(written);
      // 标签表示候选可用的提交版本，MetaCache::fill 仍可能因开关或版本下限拒绝驻留。
      committedLabel_ = label;
    }
    // 返回原生提交结果，目录恢复和本地缓存维护不改变业务结论。
    co_return committed;
  }
  // The engine's cancel() forgets the attempt through onNativeReset(); a
  // canceled attempt then no longer uses the cache.
  // 取消底层事务后关闭当前尝试的缓存访问。
  CoTryTask<void> cancel() override {
    // 等待引擎取消，原生重置钩子负责丢弃跟踪记录。
    auto canceled = co_await Base::cancel();
    // 覆盖重置钩子恢复的回填权限，已取消的尝试不能继续用缓存。
    endCacheUse();
    // 保留引擎取消操作的成功或错误结果。
    co_return canceled;
  }

 private:
  // How far this attempt may use the shared cache; it only ever narrows.
  // 同一次尝试只会收紧缓存权限，重置后才重新开放。
  enum class CacheUse : uint8_t {
    // 初始允许命中缓存并自动回填真实读取结果。
    Fill,  // cached values may serve its reads, which are admitted as they happen
    // 可以继续用已有副本，但禁止自动接纳新的读取结果。
    Read,  // no automatic admission any more
    // 已发生变更或本轮已结束，不能再借用共享快照数据。
    None,  // its reads may observe its own writes, or the attempt has ended
  };
  // 读取并发变更路径发布的最新访问权限。
  CacheUse cacheUse() const { return cacheUse_.load(std::memory_order_acquire); }
  // 关闭共享缓存，避免把事务内尚未提交的写入暴露给其他读者。
  void endCacheUse() { cacheUse_.store(CacheUse::None, std::memory_order_release); }

  // 依据快照标志执行真实点读，附带尝试把结果交给缓存策略。
  CoTryTask<std::optional<String>> read(std::string_view key, bool snapshot) {
    // 读取前先筛除禁止回填的事务和策略不接收的键。
    const bool admit = cacheFillAllowed() && policy_.cacheReads(key);
    // 快照标志只决定底层读取方式，策略不能替代本次数据库读取。
    auto value = co_await (snapshot ? Base::snapshotGet(key) : Base::get(key));
    // 成功读到不存在也可回填，挂起期间权限收紧则跳过。
    if (value && admit && cacheFillAllowed()) {
      // 为这次读取的内容取得同一事务的快照版本。
      auto version = co_await getReadVersion();
      // 取版本期间也可能发生写入，恢复后再次核对权限再通知策略。
      if (version && cacheFillAllowed()) policy_.loaded(key, *value, *version);
    }
    // 缓存维护拿不到版本也不改变原始点读结果。
    co_return value;
  }

  // 在引擎实际变更前收集失效依赖，并检查元数据键的覆盖范围。
  Result<Void> beforeMutation(std::string_view key) override {
    // Also reached by explicitly qualified Base mutations. Any mutation makes
    // later reads potentially read-your-writes rather than a durable snapshot.
    // 任意写入都可能使后续读取看到事务自身的修改，先关闭缓存。
    endCacheUse();
    // 串行化并发变更的依赖追加、校验回退和逐键计数。
    std::lock_guard lock(mutex_);
    // 记住旧长度，限定本次检查范围并支持失败回退。
    const auto before = dependencies_.size();
    // 让策略按键族追加点依赖及可能的父目录前缀依赖。
    policy_.dependencies(key, dependencies_);
    // 对 INOD 和 DENT 强制检查，防止策略漏报导致旧副本仍可命中。
    if (kv::IReadWriteTransaction::isMetadataKey(key)) {
      // 只检查本次新增部分，不能借用以前写入留下的依赖。
      const auto added = std::span(dependencies_).subspan(before);
      // 以依赖种类和完整键字节共同判定是否覆盖目标。
      const auto contains = [&](Dependency::Kind kind, std::string_view dependencyKey) {
        // 扫描本次追加的依赖，找到匹配项即可结束。
        return std::any_of(added.begin(), added.end(), [&](const Dependency &dependency) {
          // 点依赖与前缀依赖必须分别匹配，即使哈希落到同一桶也不能互相替代。
          return dependency.kind == kind && dependency.key == dependencyKey;
        });
      };
      // 区分固定长度的 inode 键与带名称的目录项键。
      const bool inode = key.starts_with(kv::toStr(kv::KeyPrefix::Inode));
      // 四字节族前缀加八字节编号占十二字节，目录项还必须包含名称。
      const bool valid = inode ? key.size() == 12 : key.size() > 12;
      // 两类键都要有完整点依赖，目录项还必须覆盖父目录列表。
      if (!valid || !contains(Dependency::Kind::Point, key) ||
          // 前十二字节标识父目录，列表缓存使用同一前缀依赖。
          (!inode && !contains(Dependency::Kind::Prefix, key.substr(0, 12)))) {
        // 只撤回本次追加，保留此前其他变更的依赖。
        dependencies_.resize(before);
        // 引擎会记住变更被拒绝，重置前不可提交该事务。
        return makeError(StatusCode::kInvalidArg, "Metadata write policy omitted required point/prefix dependencies");
      }
    }
    // 只有产生依赖的键才在提交成功后通知策略淘汰。
    if (dependencies_.size() != before) keys_.emplace_back(key);
    // Count every write of an INOD/DENT key, see the class comment.
    // 仅为元数据点键维护后续回填和响应标签所需的写记录。
    if (kv::IReadWriteTransaction::isMetadataKey(key)) {
      // 已存在记录说明该键本轮至少被变更两次。
      if (auto found = writes_.find(key); found != writes_.end()) {
        // 清空旧候选并永久标记重复，不能从并发完成顺序推断最终值。
        found->second = Write{.repeated = true, .recorded = false, .value = std::nullopt};
      } else {
        // 首次变更建立占位记录，待引擎接受点写后再填值。
        writes_.emplace(String(key), Write{});
      }
    }
    // 校验通过后引擎可继续执行变更，尚不代表已提交。
    return Void{};
  }
  // After the engine applied this set()/clear(), whose beforeMutation() created
  // the entry: with no other write of the key it is the attempt's final value.
  // 在引擎接受点写后登记可确定的结果，删除通过空值表示。
  void recordWrite(std::string_view key, std::optional<String> value) {
    // 与变更前检查共用锁，避免覆盖其他协程刚记下的重复写标志。
    std::lock_guard lock(mutex_);
    // 只更新变更钩子已建立的元数据记录。
    auto found = writes_.find(key);
    // 非跟踪键和已重复变更的键都不能贡献回填值。
    if (found == writes_.end() || found->second.repeated) return;
    // 同一记录若已有结果，也不能选取最后返回的那个值。
    if (found->second.recorded) {
      // 撤销原候选并阻止该键再次被接纳。
      found->second = Write{.repeated = true, .recorded = false, .value = std::nullopt};
      // 不再执行后续策略检查或写入候选值。
      return;
    }
    // 策略拒绝时仍保留该键已写过的事实。
    if (!policy_.cacheCommits(key)) return;
    // 单独标记已记录，使明确删除能与未知值区分。
    found->second.recorded = true;
    // 移交值副本或表示删除的空值，留待提交时统一筛选。
    found->second.value = std::move(value);
  }
  // The attempt's write record, left without values by committedValues().
  // A range clear makes every value unknown, as it does for the cache fill.
  // 取走本轮写记录，供业务提交完成后生成逐键标签。
  auto takeWrites() {
    // 与点写记录和范围清除标志使用同一把锁。
    std::lock_guard lock(mutex_);
    // 整体移动映射，保留重复与已记录标志。
    auto written = std::move(writes_);
    // 明确清空移出后的容器，避免旧键参与下一轮。
    writes_.clear();
    // 一旦出现范围清除，就不再证明任何点值是最终结果。
    if (rangeCleared_)
      // 保留键的存在性，只取消生成非零标签的资格。
      for (auto &[key, write] : written) write.recorded = false;
    // 由提交协程跨原生提交等待持有这批记录。
    return written;
  }
  // 提取本轮能证明是最终结果的点写值，留下标志供标签查询。
  KeyPolicy::CommittedValues committedValues() {
    // 在检查范围清除与移出候选期间阻止并发修改记录。
    std::lock_guard lock(mutex_);
    // 按键组织交给提交回填策略的值。
    KeyPolicy::CommittedValues values;
    // 范围清除使整批候选失去资格，直接返回空集合。
    if (rangeCleared_) return values;
    // 逐键过滤无法确定最终内容的变更。
    for (auto &[key, write] : writes_) {
      // 只有已记录且未重复写入的键才能移交，明确删除也会保留。
      if (write.recorded && !write.repeated) values.emplace(key, std::move(write.value));
    }
    // 返回候选集合，是否实际回填仍取决于提交结果和版本。
    return values;
  }
  // 在引擎执行范围清除前同时限制读回填和提交回填。
  Result<Void> beforeClearRange(std::string_view begin, std::string_view end) override {
    // 范围修改也会使后续本事务读取偏离共享快照。
    endCacheUse();
    {
      // INOD/DENT ranges are refused below; stay conservative regardless.
      // 与提取提交值的路径同步更新范围清除标志。
      std::lock_guard lock(mutex_);
      // 即使随后范围检查失败也保守放弃整批点值。
      rangeCleared_ = true;
    }
    // 交给基类检查左右边界，拒绝与 INOD 或 DENT 键族相交的清除区间。
    return Base::beforeClearRange(begin, end);
  }
  // 原生提交入口再次检查写集，防止调用方直接限定基类提交。
  Result<Void> beforeCommit() const override {
    // 读取依赖时与并发变更互斥，生命周期操作仍由调用者串行化。
    std::lock_guard lock(mutex_);
    // 已产生目录依赖但未获跟踪提交授权时不能进入引擎。
    if (!dependencies_.empty() && !commitAuthorized_) {
      // 拒绝绕过登记的提交，避免修改在目录不可见的情况下生效。
      return makeError(StatusCode::kInvalidArg, "Tracked writes must commit through the directory Writer");
    }
    // 无缓存依赖或已获授权的提交可以继续。
    return Void{};
  }
  // The engine's reset(), successful onError() and cancel(), however called.
  // reset、成功的 FDB onError 或原生取消触发清理，跟踪层 cancel 返回前再禁用缓存。
  void onNativeReset() override { forget(CacheUse::Fill); }
  // Drops the attempt's record; `next` is the cache use from here on.
  // 丢弃本次尝试的跟踪状态，并发布下一阶段允许的缓存操作。
  void forget(CacheUse next) {
    // 清理过程与逐键变更记录及提交标签读取互斥。
    std::lock_guard lock(mutex_);
    // 重试必须根据重新执行的写入重新收集依赖。
    dependencies_.clear();
    // 清除旧的本地淘汰列表，防止下一轮误报。
    keys_.clear();
    // 删除旧候选和重复写记录。
    writes_.clear();
    // 新尝试开始时才清除上轮供响应使用的提交信息。
    if (next != CacheUse::None) {
      // 旧写集不能影响新一轮未写键的标签选择。
      committedWrites_.clear();
      // 归零旧版本，直至新的成功提交产生可用标签。
      committedLabel_ = 0;
    }
    // 清除上次范围操作对本轮点值回填的限制。
    rangeCleared_ = false;
    // 废弃记忆的读版本，下一轮必须重新取得快照。
    readVersion_.store(-1, std::memory_order_release);
    // 最后发布新权限，区分提交结束和重置开始。
    cacheUse_.store(next, std::memory_order_release);
  }

  // 借用写入器完成提交前登记和提交后通知。
  Writer &writer_;
  // 借用策略决定键依赖及本地缓存维护方式。
  const KeyPolicy &policy_;
  // Mutations may run concurrently. The caller must join them before
  // commit/retry/reset/cancel, and serialize those lifecycle operations.
  // The flags below are therefore also accessed without this lock by commit().
  // 锁只保护并发变更和记录访问，调用方须等变更结束后再串行执行提交、重试、重置或取消。
  mutable std::mutex mutex_;
  // 初始允许回填，写入或显式降级时向并发读取发布更严限制。
  std::atomic<CacheUse> cacheUse_{CacheUse::Fill};
  // 非负值是本次快照版本，负一表示本轮尚未记住版本。
  std::atomic<int64_t> readVersion_{-1};
  // 仅通过跟踪提交流程时临时开放原生提交检查。
  bool commitAuthorized_ = false;
  // 收集本轮全部点和前缀依赖，由 Writer 统一映射并去重。
  std::vector<Dependency> dependencies_;
  // 保存产生依赖的原始键，供成功后淘汰本地副本。
  std::vector<String> keys_;  // only keys that contributed dependencies
  // Per INOD/DENT key mutated in this attempt.
  // 描述一个元数据键在本轮是否有可确定的最终点写值。
  struct Write {
    // 一旦重复变更就不再允许以任何一次返回值作为最终结果。
    bool repeated = false;  // mutated more than once: never reported
    // 区分尚未记录和明确记录了删除两种空值情形。
    bool recorded = false;  // value holds what set()/clear() applied
    // 保存点写内容，已记录且为空代表清除该键。
    std::optional<String> value;
  };
  // 按键聚合当前尝试的写入次数信息和候选值。
  std::map<String, Write, std::less<>> writes_;
  // The last committed attempt's writes and the version labeling those whose
  // values were filled (0: none); cleared when another attempt starts.
  // 保存上次成功提交涉及的键，供批量操作构造响应时查阅。
  std::map<String, Write, std::less<>> committedWrites_;
  // 可标记写入共用的提交版本，零表示不能发放有效标签。
  uint64_t committedLabel_ = 0;
  // 记录本轮是否尝试过范围清除，用于整体抑制点值及标签。
  bool rangeCleared_ = false;
};

// Wraps a fresh, untracked transaction created by `engine`, before any mutation.
// Already tracked transactions must not be wrapped again.
// Returns nullptr when the engine produced none; any other transaction type is
// a configuration error.
// 将引擎新建且尚未写入的事务交给跟踪实现，调用方不得重复包装。
inline std::unique_ptr<kv::IReadWriteTransaction> trackTransaction(std::unique_ptr<kv::IReadWriteTransaction> txn,
                                                                   Writer &writer,
                                                                   const KeyPolicy &policy) {
  // 引擎没有提供事务时原样返回空指针。
  if (!txn) return nullptr;
  // 按动态类型识别引擎分配的 FDB 事务。
  if (auto *fdb = dynamic_cast<kv::FDBTransaction *>(txn.get())) {
    // 移入延迟创建的原生对象，保留引擎选择的客户端线程和重试路径。
    return std::make_unique<TrackedTransaction<kv::FDBTransaction>>(std::move(*fdb), writer, policy);
  }
  // MemKV 事务不能移动，但可以取得其底层存储引用。
  if (auto *mem = dynamic_cast<kv::MemTransaction *>(txn.get())) {
    // 在同一存储上构造新的跟踪事务，因此要求输入事务尚无变更。
    return std::make_unique<TrackedTransaction<kv::MemTransaction>>(mem->kv(), writer, policy);
  }
  // 未适配的引擎无法保证变更及提交钩子生效，按致命配置错误处理。
  XLOGF(FATAL, "cache-aware kv engine requires FDB or MemKV transactions");
  return nullptr;
}

}  // namespace hf3fs::meta_cache_directory::client
