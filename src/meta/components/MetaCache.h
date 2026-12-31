#pragma once

#include <atomic>
#include <folly/Function.h>
#include <folly/Utility.h>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "common/kv/IKVEngine.h"
#include "fbs/meta/ValueCache.h"
#include "meta/components/ListRangeCache.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta_cache_directory/client/TrackedTransaction.h"
#include "meta_cache_directory/client/Validator.h"

namespace hf3fs::meta::server {

// 前置声明服务端缓存配置，具体容量和策略在构造时读取。
struct MetaCacheConfig;

// 标明一次访问来自哪条元数据请求路径，枚举顺序与指标名称表对应。
enum class MetaCacheCaller : uint8_t { Getattr, Lookup, BatchStat, List, ListStatus, DataSync };
// 将调用路径和请求用户一起传给缓存统计，缺省时不记录该次访问。
struct MetaCacheAccess {
  // 区分属性查询、名称查找、批量查询、列目录及数据同步等来源。
  MetaCacheCaller caller;
  // 记录发起请求的用户编号，不参与缓存键匹配。
  flat::Uid uid;
};

// Reads of inodes, directory entries and listings, answered by local entries
// validated against the cache directory or by the caller's transaction.
// Answers of different calls are independent: no two calls share a snapshot.
// 用缓存目录校验本机副本，无法回答时通过调用方事务读取，各次调用不保证共享快照。
class MetaCache final {
 public:
  // 让调用方通过缓存类型指定指标来源。
  using Caller = MetaCacheCaller;
  // 单次访问的统计上下文可由同批所有键共用。
  using Access = MetaCacheAccess;

  // `hit`: answered by a validated local entry. `version` labels the answer.
  // 将查询内容与版本和来源一起交给上层，便于识别本地命中及客户端副本。
  template <typename T>
  struct Cached {
    // 可选值为空表示键不存在，读取失败由外层结果表达。
    T value;
    // 保留快照读版本或直接回填的提交版本，是否向客户端提供标签还由 MetaStore::labelOf 判断。
    uint64_t version = 0;
    // 仅由本地缓存直接回答时置位，包括确认目录项不存在的命中。
    bool hit = false;
  };
  // 目录页将解码后的条目与是否需要续读一起返回。
  struct ListPage {
    // 请求携带状态时，CachedListOp 按目录项顺序另查属性，目标缺失或类型不符就从同一快照重读整页及属性。
    std::vector<DirEntry> entries;
    // 为真表示应继续尝试读取，并不保证下一页非空。
    bool more = false;
    // 整页由缓存覆盖并成功解码才记为命中。
    bool hit = false;
  };
  // `admit`: whether the caller's fallback read is worth caching.
  // 数据同步快速路径同时需要候选属性和失败后是否值得回填的提示。
  struct TryInode {
    // 只有满足调用方条件且通过校验的属性才会交给批处理。
    std::optional<Inode> inode;
    // 桶被锁或不可用时为假，BatchedOp::run 据此在每次事务尝试开始时关闭普通读回填。
    bool admit = true;
  };

  // `refreshEngine` must provide fresh read versions (no risky causal reads or
  // cached read versions) and outlive the cache. Without it, cached reads
  // cannot be re-enabled once disabled.
  // 借用校验器和可选的刷新引擎，重新开启缓存读需要后者提供新鲜读版本。
  MetaCache(meta_cache_directory::client::Validator &validator,
            const MetaCacheConfig &config,
            kv::IKVEngine *refreshEngine = nullptr);

  // Whether the client's copies of `keys` at `versions` are current.
  // 按键序返回客户端副本的校验结果，按名查询须目录项和目标属性都有效才能回答未修改。
  CoTask<std::vector<bool>> clientCopies(std::span<const String> keys, std::span<const uint64_t> versions);
  // Call only for the current copies that answer the request.
  // 只为最终参与应答的客户端副本记账，避免把试探性校验算作命中。
  static void countClientCopies(std::span<const String> keys, const Access &access);

  // 查询单个 inode，区分属性不存在与事务读取或解码失败。
  CoTryTask<Cached<std::optional<Inode>>> inode(IReadOnlyTransaction &txn,
                                                InodeId id,
                                                std::optional<Access> access = {});
  // Does not load misses from FDB; sampled audits read through `txn()`. The
  // validation follows everything `predicate` awaits.
  // 只尝试本机候选，先等待借入的业务谓词完成再校验，需要审计时才调用事务工厂。
  CoTask<TryInode> tryInode(folly::FunctionRef<IReadOnlyTransaction &()> txn,
                            InodeId id,
                            folly::FunctionRef<CoTask<bool>(const Inode &)> predicate,
                            std::optional<Access> access = {});
  // 批量校验命中项并限并发读取缺失项，每个输入位置独立保留结果或错误。
  CoTask<std::vector<Result<Cached<std::optional<Inode>>>>> inodes(IReadOnlyTransaction &txn,
                                                                   std::span<const InodeId> ids,
                                                                   size_t concurrent,
                                                                   std::optional<Access> access = {});
  // 检查名称后查询父目录下的单项目录记录，可命中不存在的记录。
  CoTryTask<Cached<std::optional<DirEntry>>> dirEntry(IReadOnlyTransaction &txn,
                                                      InodeId parent,
                                                      std::string_view name,
                                                      std::optional<Access> access = {});
  // `limit` is rounded up to the list page size.
  // 从排他游标后按对齐页长读取，缓存覆盖不完整时重新读取整页。
  CoTryTask<ListPage> list(IReadOnlyTransaction &txn,
                           InodeId parent,
                           std::string_view prev,
                           int32_t limit,
                           std::optional<Access> access = {});

  // Never admit uncommitted mutations or speculative responses such as lazy
  // EOF acknowledgements.
  // 区分事务读取所得的快照值和写入已提交的确定值。
  enum class FillSource { Read, Commit };
  // 分别控制跟踪事务的普通读和提交回填，显式点查回源与目录页回填另行判断。
  void setFillOptions(bool onRead, bool onCommit);
  // 供事务钩子提前判断是否值得为该键保留版本或写入值。
  bool fills(FillSource source, std::string_view key) const;
  // 发布前重新检查开关和版本，拒绝旧快照及缺失的 inode。
  void fill(FillSource source, std::string_view key, const std::optional<String> &value, int64_t version);
  // 写事务提交后按键移除本地点查副本，目录页另由前缀戳约束。
  void erase(std::span<const String> keys);

  // 热更新点查缓存的淘汰参数，目录区间仍按最近使用顺序管理。
  void setS3Fifo(const ValueCache::S3FifoOptions &options) { values_.setS3Fifo(options); }
  // 返回点查缓存的驻留字节统计。
  size_t bytes() const { return values_.bytes(); }
  // 逐片统计目录区间字节，调用会获取各片锁。
  size_t listBytes() const { return ranges_.bytes(); }

  // 动态调整命中抽查概率和同时在途的审计上限。
  void setAuditOptions(double sampleRate, size_t maxConcurrent);
  // 观察本实例是否因已确认的数据差异停止使用缓存。
  bool auditFused() const { return auditFused_.load(std::memory_order_acquire); }
  // Tests holding this log an audit mismatch at CRITICAL instead of DFATAL.
  class ExpectAuditMismatch : folly::MoveOnly {
   public:
    ExpectAuditMismatch() { expectedMismatches_.fetch_add(1, std::memory_order_relaxed); }
    ~ExpectAuditMismatch() { expectedMismatches_.fetch_sub(1, std::memory_order_relaxed); }
  };

  // 切换开关使后续 readFloor 返回空，已取得下限的查询仍可能按原下限完成。
  void setReadEnabled(bool enabled);
  // 后台从独立引擎取得读版本，仅为仍有效的开启代次发布下限。
  CoTryTask<void> refreshReadVersion();
  // 只有版本下限可用且审计未熔断时才允许走缓存读路径。
  bool readReady() const { return readFloor().has_value(); }
  // 返回本实例的刷新下限，最大无符号值表示禁读或等待刷新，审计熔断另行检查。
  uint64_t readVersionFloor() const { return minReadVersion_.load(std::memory_order_acquire); }
  bool skipsValidation() const { return unsafeSkipValidationForBenchmark_; }

 private:
  // 将访问来源、命中类型和回源原因编码为互斥的统计结果。
  enum class Outcome : uint8_t {
    // 客户端持有的副本直接满足本次请求。
    Client,  // the client's copy was current
    // 本地存在可用的值或完整目录页。
    Hit,
    // 通过目录校验确认名称不存在。
    Negative,
    // 本地缺少目标值或无法覆盖整页。
    Absent,
    // 副本落后于读版本下限或与目录观察结果不符。
    Stale,
    // 校验时依赖桶正被写流程锁定。
    Locked,
    // 缺少读取许可或未能取得可信的桶状态。
    Unavailable,
    // 本地候选无法解码或未满足调用方的业务条件。
    Unusable,  // the cached candidate did not satisfy the caller
    // 读开关关闭、等待刷新或熔断时直接回源。
    Bypass,    // cached reads were off
    // 仅用于确定按结果分类的计数数组长度。
    kCount,
  };
  // 正值与负值命中均由本机回答，客户端副本另行计数。
  static bool servedLocally(Outcome outcome) { return outcome == Outcome::Hit || outcome == Outcome::Negative; }
  // 按 inode、单个目录项和目录页分别统计。
  enum class Kind : uint8_t { Inode, Dentry, List };
  // 为一种结果累计指定次数，省略统计上下文时跳过。
  static void recordAccess(Kind kind, const std::optional<Access> &access, Outcome outcome, int64_t count = 1);
  // 将同批相同结果先合并，再交给单类统计接口。
  static void recordAccess(Kind kind, const std::optional<Access> &access, std::span<const Outcome> outcomes);
  // Terminates the process unless `txn` is open and has written nothing.
  // 已写入或结束的跟踪事务不能用缓存替代自身读取，违反时触发致命检查。
  static void checkCacheUsable(IReadOnlyTransaction &txn);
  // Fuses the cache and returns the error that retries the operation.
  // 确认差异后关闭本机缓存读取并构造触发操作重试的状态。
  Status auditMismatch(std::string_view message);

  // 描述从一个只读目录块中选出的连续条目。
  struct ListSlice {
    // 跨目录校验和审计等待保留原块，索引淘汰不影响读取。
    ListRangeCache::Handle range;
    // 本块中严格大于当前游标的首项下标。
    size_t first;
    // 本页从该块取得的条数，空尾块可以贡献零条。
    size_t count;
  };

  // The read-version floor, unless cached reads are off.
  // 把禁读哨兵和审计熔断统一转换为空下限。
  std::optional<uint64_t> readFloor() const;
  // Whether a value loaded now for this bucket could ever validate.
  // 检查目标桶所在分片当前是否具有读取许可，供回填前筛选。
  bool readable(uint64_t bucket) const;
  // 按配置抽样，决定是否尝试对这次命中进行审计。
  bool sampleAudit() const;
  // 原子申请一个在途审计名额，已满时不排队。
  bool acquireAudit();
  // 用不回填的事务快照复核点查结果，复查桶状态后才认定差异。
  CoTryTask<void> auditValue(IReadOnlyTransaction &txn,
                             std::string_view key,
                             uint64_t bucket,
                             ValueCache::Handle value);
  // 复核整页原始键值及结尾证据，区分可能续读和块内确定还有条目。
  CoTryTask<void> auditList(IReadOnlyTransaction &txn,
                            InodeId parent,
                            std::string_view prev,
                            int32_t limit,
                            std::span<const ListSlice> slices,
                            uint64_t cacheStamp,
                            bool more,
                            bool definiteMore);

  // 按原游标重读整页，未提供目录戳时不取回填所需的快照版本。
  CoTryTask<ListPage> listFromFdb(IReadOnlyTransaction &txn,
                                  InodeId parent,
                                  std::string_view prev,
                                  int32_t limit,
                                  std::optional<uint64_t> cacheStamp);
  // Resets the entries that fail; `admit` tells which reloads are worth caching.
  // 批量核验候选，清空失败句柄并逐项给出回源后是否允许保存的建议。
  CoTask<void> validate(std::span<const String> keys,
                        std::span<const uint64_t> buckets,
                        std::span<ValueCache::Handle> entries,
                        std::span<Outcome> outcomes,
                        std::vector<bool> &admit);
  // 在候选选定后用它自身的版本校验一个点依赖桶。
  CoTask<meta_cache_directory::client::Verdict> validateHit(uint64_t bucket, const ValueCache::Entry &entry);
  // Drops an entry older than `floor`.
  // 查询本机点缓存，发现早于刷新下限的对象时按身份移除。
  ValueCache::Handle cached(std::string_view key, uint64_t floor, Outcome &outcome);
  // Drops the entry unless the verdict is Valid.
  // 将校验结论映射到统计分类，失败时只撤销被检查的那份副本。
  Outcome settle(std::string_view key, const ValueCache::Handle &entry, meta_cache_directory::client::Verdict verdict);
  // Fails only for a value too large to hold.
  // 为本次解码构造持有字节的句柄，即使不驻留也可返回给调用者。
  Result<ValueCache::Handle> store(std::string_view key,
                                   uint64_t bucket,
                                   int64_t version,
                                   const std::optional<String> &value,
                                   bool admit);
  // 将批量候选校验、抽查和分批回源的结果按原键顺序交回。
  CoTask<std::vector<Result<ValueCache::Handle>>> load(IReadOnlyTransaction &txn,
                                                       std::span<const String> keys,
                                                       size_t concurrent,
                                                       std::span<Outcome> outcomes);
  // 单键读取共用点查逻辑，输出访问分类供上层统计。
  CoTryTask<ValueCache::Handle> loadOne(IReadOnlyTransaction &txn, const String &key, Outcome &outcome);

  static inline std::atomic<int> expectedMismatches_{0};
  // 使用最大版本号表示禁读或等待刷新，避免逐条清空缓存。
  static constexpr uint64_t kReadDisabled = std::numeric_limits<uint64_t>::max();

  // 借用服务端缓存目录客户端的校验器，跨请求查询桶状态。
  meta_cache_directory::client::Validator &validator_;
  // 借用能取得新鲜版本的控制引擎，缺省时无法完成重新启用。
  kv::IKVEngine *const refreshEngine_;
  // 每次命中参与抽样的概率，初始为零。
  std::atomic<double> auditSampleRate_{0.0};
  // 允许同时执行的点查与目录页审计总数。
  std::atomic<size_t> auditMaxConcurrent_{64};
  // 正在占用名额的审计数量，由退出守卫在所有返回路径归还。
  std::atomic<size_t> auditsInFlight_{0};
  // 一旦确认不一致便置位，开关切换不会复位。
  std::atomic<bool> auditFused_{false};
  // Set before the first value is admitted and never cleared; erase() only
  // skips work while it is false, so a racing admission is safe either way.
  // 首次尝试存入点值前置位，此后即使淘汰为空也继续执行提交失效。
  std::atomic<bool> populated_{false};
  // 决定普通事务读取是否允许通过钩子回填。
  std::atomic<bool> fillOnRead_{true};
  // 决定事务提交后是否允许发布记录的写入值。
  std::atomic<bool> fillOnCommit_{true};
  // kReadDisabled while off or waiting for a fresh read version.
  // 初始下限为零，重新启用后排除早于新读版本的副本。
  std::atomic<uint64_t> minReadVersion_{0};
  // 串行化开关、代次和版本发布，等待数据库期间释放此锁。
  std::mutex readStateMutex_;
  // 配置期望的开关状态，开启时仍可能等待版本刷新。
  bool readEnabled_ = true;
  // 每次切换递增，用来识别等待期间已过期的刷新任务。
  uint64_t readGeneration_ = 0;
  // 记录历次发布的最大下限，防止并发刷新使门槛倒退。
  uint64_t lastReadVersion_ = 0;
  const bool unsafeSkipValidationForBenchmark_;
  // 目录读取对齐和缓存拆块共用的条数配置。
  const size_t listPageSize_;
  // 拥有 inode 和目录项的点查副本，包括目录项负缓存。
  ValueCache values_;
  // 独立管理按父目录和游标定位的连续区间。
  ListRangeCache ranges_;
};

// Only INOD and DENT keys are tracked and cached.
// 将元数据键翻译为写依赖，并把跟踪事务的读取和提交事件转交缓存。
class MetaKeyPolicy final : public meta_cache_directory::client::KeyPolicy {
 public:
  // 借用缓存实例，允许某些引擎关闭普通读取回填而保留写跟踪。
  explicit MetaKeyPolicy(MetaCache &cache, bool fillReads = true)
      : cache_(cache),
        fillReads_(fillReads) {}

  // 追加单键依赖，目录项写入还要追加其父目录的共享前缀依赖。
  static void dependenciesOf(std::string_view key, std::vector<meta_cache_directory::Dependency> &out);
  // The dependency shared by every entry under `parent` and by its listing.
  // 为列目录构造与该目录下所有单项写入相同的前缀依赖。
  static meta_cache_directory::Dependency listing(InodeId parent);

  // 跟踪事务登记写集合时调用此接口。
  void dependencies(std::string_view key, std::vector<meta_cache_directory::Dependency> &out) const override {
    // 追加到调用方已有的依赖列表，保留之前登记的键。
    dependenciesOf(key, out);
  }
  // 原生提交成功后先移除本机旧值，再由写流程完成目录更新。
  void committed(std::span<const String> keys) const override { cache_.erase(keys); }
  // 只有此策略允许读回填且缓存读已就绪时才提示读取路径需要版本。
  bool readsNeedVersion() const noexcept override { return fillReads_ && cache_.readReady(); }
  // 普通事务读取前询问是否值得为该键准备回填。
  bool cacheReads(std::string_view key) const noexcept override {
    // 引擎级禁用优先，否则再查缓存动态配置与分片许可。
    return fillReads_ && cache_.fills(MetaCache::FillSource::Read, key);
  }
  // 事务取得值及其读版本后再通知缓存，空值表示快照中键不存在。
  void loaded(std::string_view key, const std::optional<String> &value, int64_t version) const noexcept override {
    // 按读来源提交候选，交由缓存复查当前准入条件。
    cache_.fill(MetaCache::FillSource::Read, key, value, version);
  }
  // 写跟踪层据此决定是否为该键保留提交回填所需的值。
  bool cacheCommits(std::string_view key) const noexcept override {
    // 写回填独立于普通读取开关，仍须满足提交来源的策略。
    return cache_.fills(MetaCache::FillSource::Commit, key);
  }
  // 目录写流程完成后接收已提交的确定值与版本。
  void committedValues(CommittedValues values, int64_t version) const noexcept override;

 private:
  // 策略借用引擎所连接的缓存，不持有独立副本。
  MetaCache &cache_;
  // 此引擎实例是否允许普通事务读取触发回填。
  const bool fillReads_;
};

// Transactions that fill the cache and register their writes with the directory.
// 在底层事务外加写依赖登记和缓存回调，交给元数据业务层使用。
class CacheAwareKVEngine final : public kv::IKVEngine {
 public:
  // 共享底层引擎的所有权，并借用目录写入器与缓存构造键策略。
  CacheAwareKVEngine(std::shared_ptr<kv::IKVEngine> base,
                     meta_cache_directory::client::Writer &writer,
                     MetaCache &cache,
                     bool fillReads = true)
      : base_(std::move(base)),
        writer_(writer),
        cache_(cache),
        policy_(cache, fillReads) {}

  // 只读请求也使用跟踪包装，以便普通读取按策略回填。
  std::unique_ptr<kv::IReadOnlyTransaction> createReadonlyTransaction() override;
  // 创建登记写依赖并在提交后通知缓存的读写事务。
  std::unique_ptr<kv::IReadWriteTransaction> createReadWriteTransaction() override;

  // 为不希望读入缓存的调用方创建共用底层资源的新包装。
  std::shared_ptr<kv::IKVEngine> withoutReadFill() const {
    // 关闭新策略的普通读回填，写入依赖登记和提交回调仍然保留。
    return std::make_shared<CacheAwareKVEngine>(base_, writer_, cache_, false);
  }

 private:
  // 共享持有创建实际事务的基础引擎。
  std::shared_ptr<kv::IKVEngine> base_;
  // 借用目录写入器，负责提交前准备与提交后收尾。
  meta_cache_directory::client::Writer &writer_;
  // 保留同一缓存的引用以便派生关闭读回填的引擎。
  MetaCache &cache_;
  // 包装引擎拥有键策略，跟踪事务通过它回调缓存。
  MetaKeyPolicy policy_;
};

}  // namespace hf3fs::meta::server
