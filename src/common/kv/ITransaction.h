#pragma once

#include <atomic>
#include <cstdint>
#include <folly/Utility.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <string_view>
#include <vector>

#include "common/kv/KeyPrefix.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/String.h"
#include "common/utils/Transform.h"

namespace hf3fs::kv {

// - The metadata version key "\xff/metadataVersion" is a key intended to help layers deal with hot keys. The value of
// this key is sent to clients along with the read version from the proxy, so a client can read its value without
// communicating with a storage server. The value of this key can only be set with SetVersionStampValue operations.
// - fdbdr will always capture changes to this key, regardless of the specified range for the DR.
// - Restore will set this key right before a restore is complete.
// - Calling setVersion on a transaction does not include the value of the metadataVersionKey, so a cache of recent
// version to metadataVersion mappings are kept in the database context. This is useful when caching read versions from
// one transaction and calling setVersion on a different transaction to avoid waiting for read version there.
// Distributor 用这个系统键标记服务节点集合的版本，也可只登记读冲突来防止按过期集合提交。
static constexpr std::string_view kMetadataVersionKey = "\xff/metadataVersion";

// A versionstamp is a 10 byte, unique, monotonically (but not sequentially) increasing value for each committed
// transaction. The first 8 bytes are the committed version of the database (serialized in big-endian order). The last
// 2 bytes are monotonic in the serialization order for transactions (serialized in big-endian order).
// 前八字节是大端提交版本，后两字节区分同一版本内的事务顺序。
using Versionstamp = std::array<uint8_t, 10>;
// 固定占位区宽度，避免写入版本戳时覆盖相邻字段。
static_assert(sizeof(Versionstamp) == 10);

// 为业务协程提供读版本、点查和范围查询，读写事务也可借此接口执行只读步骤。
class IReadOnlyTransaction {
 public:
  // 通过只读接口释放工厂返回的对象时仍会析构具体后端事务。
  virtual ~IReadOnlyTransaction() = default;

  // 指定本轮要读取的数据库版本，跟踪实现同时丢弃先前记住的读版本。
  virtual void setReadVersion(int64_t version) = 0;

  // 异步取得本轮读版本，缓存准入可据此标记读到的值。
  virtual CoTryTask<int64_t> getReadVersion() = 0;

  // Hooks of a transaction whose point reads feed a shared cache; inert elsewhere.
  // Cached values may stand in for this attempt's reads, and its reads may be
  // admitted, until the attempt can observe its own writes or has ended.
  // 默认不限制缓存使用，跟踪事务在可能读到自身写入或本轮结束后关闭它。
  virtual bool cacheUsable() const { return true; }
  // Ordinary point reads are admitted automatically. A reader stops that for the
  // rest of the attempt, e.g. after seeing a write in flight on one of its keys.
  // 读到在途写入时可禁止本轮后续自动填充，跟踪实现仍允许读取已有缓存。
  virtual void disableCacheFill() {}
  // 跟踪事务在点查前和等待读版本后复查许可，避免把期间已禁用填充的结果写入缓存。
  virtual bool cacheFillAllowed() const { return true; }

  // 快照点查不登记读冲突，成功但键不存在用空可选值表示，读取失败另走错误通道。
  virtual CoTryTask<std::optional<String>> snapshotGet(std::string_view key) = 0;
  // The same read for a caller that does its own cache admission.
  // 由 MetaCache 自行决定是否收录结果，未提供自动填充的实现可直接复用快照读。
  virtual CoTryTask<std::optional<String>> snapshotGetNoFill(std::string_view key) { return snapshotGet(key); }

  // 只读实现可沿用快照语义，读写实现必须另行定义普通点查。
  virtual CoTryTask<std::optional<String>> get(std::string_view key) {
    // fallback to snapshotGet by default.
    // 透传快照读的值、缺键状态或后端错误。
    co_return co_await snapshotGet(key);
  }

  // 一条范围结果拥有自己的键和值，页对象移交后仍可继续解码。
  struct KeyValue {
    // 完整二进制键既用于检查前缀，也可作为下一页的排他起点。
    String key;
    // 保存原始值字节，反序列化由具体记录类型负责。
    String value;

    // 接收已有字符串并移交两块存储，避免分页汇总时再次复制内容。
    KeyValue(String k, String v)
        : key(std::move(k)),
          value(std::move(v)) {}

    // 从借用视图复制键值，返回后不再依赖后端缓冲区。
    KeyValue(std::string_view k, std::string_view v)
        : key(k),
          value(v) {}

    // 元组只借用两字段，使用期间必须保持这条记录有效。
    std::tuple<const String &, const String &> pair() const { return {key, value}; }
  };

  // 同一选择器可表示范围任一端，包含标志相对于该端的键解释。
  struct KeySelector {
    // 只引用边界字节，调用方应保持底层字符串有效直到异步读取完成。
    std::string_view key;
    // 为真时纳入恰好等于边界的键，为假时排除它。
    bool inclusive;

    // 同时指定键和包含规则，使相邻两页能以同一键衔接。
    KeySelector(std::string_view k, bool argInclusive)
        : key(k),
          inclusive(argInclusive) {}
  };

  // 一页结果只允许移动，携带记录和后端能否继续读取的提示。
  struct GetRangeResult : public folly::MoveOnly {
    // 按键序保存本页数据，续扫需要其中的最后一个键。
    std::vector<KeyValue> kvs;
    // 为真时还有后续范围要读，不能只凭本页条数判断是否结束。
    bool hasMore;

    // 将后端交付的记录与同一次读取的续页标志绑在一起。
    GetRangeResult(std::vector<KeyValue> argKvs, bool argHasMore)
        : kvs(std::move(argKvs)),
          hasMore(argHasMore) {}
  };
  // 按两端各自的包含规则快照读取一页，limit 限制条数，零交给后端分页。
  virtual CoTryTask<GetRangeResult> snapshotGetRange(const KeySelector &begin,
                                                     const KeySelector &end,
                                                     int32_t limit) = 0;
  // 普通范围读沿用相同边界和条数约定，读写事务还需跟踪读冲突。
  virtual CoTryTask<GetRangeResult> getRange(const KeySelector &begin, const KeySelector &end, int32_t limit) = 0;

  // FDB 发出取消后不等在途操作逐个返回，取消成功也不能证明先前的提交未生效。
  virtual CoTryTask<void> cancel() = 0;
  // 舍弃当前尝试的读写状态，让重试回调重新建立读版本和变更集。
  virtual void reset() = 0;
};

// 在读取接口上增加冲突登记、写入和提交准入，约束一次尝试内的操作顺序。
class IReadWriteTransaction : public IReadOnlyTransaction {
 public:
  // 新事务从没有拒写记录、尚未进入提交的状态开始。
  IReadWriteTransaction() = default;
  // 跟踪层接管可移动的后端事务时一并继承本轮的两个限制。
  IReadWriteTransaction(IReadWriteTransaction &&other) noexcept
      // 保留已经拒绝过的变更，不能借移动恢复部分提交资格。
      : mutationRejected_(other.mutationRejected_.load()),
        // 已进入提交的事务移动后也必须先重置才能复用。
        committed_(other.committed_.load()) {}
  // 基类析构不隐式提交，业务写入需显式等待 commit。
  ~IReadWriteTransaction() override = default;

  // The difference of `snapshotGet` and `get` is the former needs no conflict validation and hence won't cause a
  // read-write transaction fail.
  // 普通点查要让并发修改参与提交冲突检测，不能沿用只读基类的快照回退。
  CoTryTask<std::optional<String>> get(std::string_view key) override = 0;
  // 普通范围读取还要保护所读区间，使并发插入也能引起冲突。
  CoTryTask<GetRangeResult> getRange(const KeySelector &begin, const KeySelector &end, int32_t limit) override = 0;

  // Metadata is cacheable even when this process has disabled cache reads.
  // Store helpers check this before serializing; native mutation entry points
  // enforce it again. Only tracked transactions implement the production opt-in.
  // This is an enforcing check, not a capability query: failure poisons the
  // attempt so it cannot partially commit, even if the caller ignores the error.
  // 在序列化前即可校验元数据写入资格，跟踪事务通过重写此方法放行。
  virtual Result<Void> checkMetadataWrite() const {
    // 默认实现先记住拒写，即使上层忽略本次错误也无法提交其他变更。
    mutationRejected_ = true;
    // 明确要求换用能登记缓存依赖的事务来写 inode 或目录项。
    return makeError(StatusCode::kInvalidArg, "INOD/DENT mutations require a tracked transaction");
  }

  // After a successful commit, how the attempt labels an INOD/DENT key for
  // conditional reads: nullopt when the attempt did not write it, otherwise the
  // commit version when the committed value is known exactly, or 0. Untracked
  // transactions cannot tell and always answer 0.
  // 提交成功后，批量创建仅在返回空值时回退到读版本，返回零则禁止用旧读版本标记该键。
  virtual std::optional<uint64_t> committedLabel(std::string_view) const { return uint64_t(0); }

  // 按键族判断是否必须经过跟踪，具体键长和依赖完整性由跟踪层核验。
  static bool isMetadataKey(std::string_view key) {
    // 两类前缀下的键都受保护，即使当前进程关闭缓存读取也不例外。
    return key.starts_with(toStr(KeyPrefix::Inode)) || key.starts_with(toStr(KeyPrefix::Dentry));
  }

  // Add a read conflict key to transaction without performing associated read.
  // 已通过其他途径取得值时，可只把这个键加到提交时检查的读集。
  virtual CoTryTask<void> addReadConflict(std::string_view key) = 0;
  // 将左闭右开的键区间登记为读依赖，无需取回范围内的数据。
  virtual CoTryTask<void> addReadConflictRange(std::string_view begin, std::string_view end) = 0;

  // 把键值写入本轮待提交集合，调用成功尚不能向外确认事务成功。
  virtual CoTryTask<void> set(std::string_view key, std::string_view value) = 0;
  // 暂存单键删除，跟踪层仍能按确切键登记失效依赖。
  virtual CoTryTask<void> clear(std::string_view key) = 0;

  // Declares [begin, end) as written without mutating it: the commit then
  // conflicts with every transaction whose read set intersects the range at an
  // older version, and a transaction with only write conflict ranges still
  // commits and obtains a committed version. Every backend must implement
  // this fence contract explicitly.
  // 仅登记非空半开区间的写冲突也能在成功提交后取得版本，缓存目录据此建立屏障而无需改值。
  virtual CoTryTask<void> addWriteConflictRange(std::string_view begin, std::string_view end) = 0;

  // A versionstamp is a 10 byte, unique, monotonically (but not sequentially) increasing value for each committed
  // transaction. The first 8 bytes are the committed version of the database (serialized in big-endian order). The last
  // 2 bytes are monotonic in the serialization order for transactions (serialized in big-endian order).
  // 提交时从键内的字节偏移 offset 起替换十字节占位区，值保持调用方提供的内容。
  virtual CoTryTask<void> setVersionstampedKey(std::string_view key, uint32_t offset, std::string_view value) = 0;
  // 键保持确定，提交时替换值内指定偏移处的十字节，分发器用它更新版本。
  virtual CoTryTask<void> setVersionstampedValue(std::string_view key, std::string_view value, uint32_t offset) = 0;

  // 等待本轮提交结果，结果未知时不能仅凭返回错误推断写入未生效。
  virtual CoTryTask<void> commit() = 0;
  // 读取本轮提交版本，负值表示没有可用的提交版本。
  virtual int64_t getCommittedVersion() = 0;
  // The committed version as a Result: an error until a commit with a nonempty
  // write set (or write conflict range) has succeeded.
  // 将后端版本哨兵转换为显式错误，供目录和缓存决定能否发布版本标签。
  virtual Result<int64_t> getCommittedVersionResult() {
    // 从具体引擎取得提交版本，不能用提交前的读版本替代。
    const auto version = getCommittedVersion();
    // 没有有效版本时阻止调用方把负数当作可用版本传播。
    if (version < 0) return makeError(TransactionCode::kFailed, "Transaction has no committed version");
    // 保留后端给出的非负版本，由标签消费者再检查可编码范围。
    return version;
  }

 protected:
  // A commit that passed checkCommit() ends the attempt, whatever its outcome.
  // Until reset(), a successful onError() or cancel(), engines refuse every
  // read, write, conflict range, read-version query and commit; querying the
  // committed version or errors and setReadVersion() remain available.
  // 供后端在读写、冲突登记和再次提交前检查本轮是否已经结束。
  Result<Void> checkUsable() const {
    // 只要此前已获准进入提交，即使后端最终报错也要先恢复事务。
    if (committed_) return makeError(StatusCode::kInvalidArg, "Committed transaction must be reset before reuse");
    // 尚未进入提交时允许继续，拒写标志另在提交入口统一核对。
    return Void{};
  }
  // 单键操作在交给后端前先执行本轮状态检查和逐键依赖登记。
  Result<Void> checkMutation(std::string_view key) {
    // 已结束的尝试不能再向跟踪层追加写依赖。
    RETURN_ON_ERROR(checkUsable());
    // 将派生类登记依赖时的错误记入本轮，防止漏掉该键后仍提交。
    return checkedMutation(beforeMutation(key));
  }
  // 让后端的批量删除入口也受元数据写入限制。
  Result<Void> checkClearRange(std::string_view begin, std::string_view end) {
    // 拒绝在已结束的事务上检查或记录新的删除范围。
    RETURN_ON_ERROR(checkUsable());
    // 检查整个半开区间，任一受保护键族被覆盖都会阻止本轮提交。
    return checkedMutation(beforeClearRange(begin, end));
  }
  // Admits a commit and ends the attempt.
  // 调用方须等并行变更结束再串行提交，下面的检查和置位不是一次原子操作。
  Result<Void> checkCommit() {
    // 上次提交一经放行，即使后端报告冲突或结果未知，也须先恢复事务才能再次提交。
    RETURN_ON_ERROR(checkUsable());
    // 此前任一受保护变更被拒绝，剩余写集就可能只包含部分业务操作。
    if (mutationRejected_) {
      // 要求先重置再重做，不能靠重复调用提交跳过拒写记录。
      return makeError(StatusCode::kInvalidArg, "Transaction contains a rejected metadata mutation; reset required");
    }
    // 有目录依赖时须经 Writer 授权，若在此被拒绝，本轮仍未进入原生提交。
    RETURN_ON_ERROR(beforeCommit());
    // 先关闭本轮读写入口，FDB 另在确认原生提交成功后才置 commitSucceeded_。
    committed_ = true;
    // 通知引擎可以开始提交，调用方仍须等待引擎完成。
    return Void{};
  }
  // 引擎重置、原生重试恢复或取消时一并清理本轮的准入状态。
  void resetMutationGuard() {
    // 清除上一轮的拒写记录，避免误伤重做后的完整写集。
    mutationRejected_ = false;
    // 解除提交入口设置的限制，后端自身的取消状态仍由后端管理。
    committed_ = false;
    // 通知跟踪层清空旧依赖、写入记录和读版本，避免跨轮复用。
    onNativeReset();
  }
  // Engines end every attempt here: reset(), a successful onError() and
  // cancel(), also when called explicitly qualified.
  // 未跟踪的事务没有额外记录，派生类可在原生重置时同步清理。
  virtual void onNativeReset() {}

  // Engines call these hooks even for explicitly qualified Base::set/commit.
  // Tracking at the mutation boundary prevents bypassing an override above it.
  // 默认逐键检查只限制可进入元数据缓存的两类写入。
  virtual Result<Void> beforeMutation(std::string_view key) {
    // 命中保护前缀时必须通过写入资格检查才能交给具体引擎。
    if (isMetadataKey(key)) return checkMetadataWrite();
    // 其他键族无需通过这项元数据检查。
    return Void{};
  }
  // 默认没有目录授权要求，跟踪实现会检查带依赖的提交是否经过 Writer。
  virtual Result<Void> beforeCommit() const { return Void{}; }
  // 检查删除区间是否触及无法逐键登记依赖的元数据范围。
  virtual Result<Void> beforeClearRange(std::string_view begin, std::string_view end);
  // 写版本戳会改变最终键，必须先排除提交后可能落入受保护键族的情况。
  Result<Void> beforeVersionstampedKey(std::string_view key, uint32_t offset) {
    // A changed key cannot register its exact point dependency. Also reject a
    // stamp overlapping the family prefix, even when the placeholder is not
    // itself an INOD/DENT key.
    // 原键已受保护或戳前的固定字节仍可能补成 INOD、DENT 时拒绝，偏移为零时所有键都被拒绝。
    if (isMetadataKey(key) || (offset < 4 && (toStr(KeyPrefix::Inode).starts_with(key.substr(0, offset)) ||
                                              toStr(KeyPrefix::Dentry).starts_with(key.substr(0, offset))))) {
      // 将无法预先确定依赖键的错误记为拒写，阻断本轮其余变更的提交。
      return checkedMutation(
          makeError(StatusCode::kInvalidArg, "Versionstamped INOD/DENT keys cannot track their final key"));
    }
    // 其余键仍须经过普通写入检查，偏移与占位区长度由具体后端另验。
    return checkMutation(key);
  }

 private:
  // 将变更检查的错误保留到提交阶段，同时让当前调用者看到原始原因。
  Result<Void> checkedMutation(Result<Void> result) {
    // 只在失败时置位，后续成功的并行变更不能覆盖已有的拒写记录。
    if (!result) mutationRejected_ = true;
    // 原样交回检查结果，让引擎在失败时停止实际变更。
    return result;
  }
  // A refused protected write must not leave a partially committable attempt
  // when its caller accidentally ignores the error. Mutations may be parallel.
  // 多个并行变更可独立标记拒写，只有清理本轮状态才解除这一限制。
  mutable std::atomic<bool> mutationRejected_ = false;
  // 原子标志记录提交已获准进入后端，不能用来判断后端是否确认成功。
  std::atomic<bool> committed_ = false;
};

// 集中定义错误分类、二进制键边界和单事务前缀扫描规则。
struct TransactionHelper {
  // 判断状态码是否属于事务类别，供策略过滤业务错误。
  static bool isTransactionError(const Status &error);

  // 通用重试判断由调用方显式指定能否重放提交结果未知的操作。
  static bool isRetryable(const Status &error, bool allowMaybeCommitted);

  // 构造单键的紧邻后继，便于把点依赖写成半开范围。
  static String keyAfter(std::string_view key);

  // 构造覆盖整个前缀的排他终点，空串或全 0xff 输入没有有限上界。
  static String prefixListEndKey(std::string_view prefix);

  // 这组参数同时约束单事务扫描和跨事务分批扫描。
  struct ListByPrefixOptions {
    // 默认按快照读取，关闭后在读写事务中走普通范围读。
    bool snapshot = true;
    // 默认包含恰等于前缀的键，后续翻页始终排除上页末键。
    bool inclusive = true;
    // 限制所有页累计条数，零表示扫描到该前缀耗尽。
    size_t limit = 0;

    // 默认构造得到包含起点、无总量限制的快照扫描。
    ListByPrefixOptions() = default;
    // 为整次扫描选择是否登记普通读冲突。
    ListByPrefixOptions &withSnapshot(bool v) {
      // 保存本次选择，返回自身以继续配置边界和条数。
      snapshot = v;
      return *this;
    }
    // 控制是否把没有额外后缀的前缀键也列出来。
    ListByPrefixOptions &withInclusive(bool v) {
      // 该选择只用于第一页，避免影响续扫时的排重规则。
      inclusive = v;
      return *this;
    }
    // 设置累计结果的条数上限，文件会话查询据此限制返回规模。
    ListByPrefixOptions &withLimit(size_t v) {
      // 保留零作为不限总量的约定，具体页大小由读取路径决定。
      limit = v;
      return *this;
    }
  };

  // 原始扫描直接沿用事务页中的键值类型，汇总时可移动记录。
  using KeyValue = IReadOnlyTransaction::KeyValue;
  // 借用同一事务读取指定前缀的所有目标页，失败时不交付部分结果。
  static CoTryTask<std::vector<KeyValue>> listByPrefix(IReadOnlyTransaction &txn,
                                                       std::string_view prefix,
                                                       ListByPrefixOptions options);

  // 需要业务对象时传入逐条解码函数，例如文件会话按键和值联合校验。
  template <typename T, typename Fn>
  static CoTryTask<std::vector<T>> listByPrefix(IReadOnlyTransaction &txn,
                                                std::string_view prefix,
                                                ListByPrefixOptions options,
                                                Fn &&unpack) {
    // 先等原始扫描完成，保证解码只面对一次成功扫描的记录。
    auto listRes = co_await listByPrefix(txn, prefix, options);
    // 范围读取失败时跳过所有解码，让外层按事务错误决定是否重试。
    CO_RETURN_ON_ERROR(listRes);
    // 独立保存已验证的业务对象，原始键值在解码期间仍然有效。
    std::vector<T> res;
    // 按扫描顺序遍历，保留键序与业务结果顺序的对应关系。
    for (auto &[k, v] : *listRes) {
      // 同时交给解码器键和值，便于核验值中的标识是否与键一致。
      auto entry = unpack(k, v);
      // 任一条损坏就返回该错误，避免交付缺项的业务列表。
      CO_RETURN_ON_ERROR(entry);
      // 将已解码对象移入结果，避免复制可能较大的业务载荷。
      res.push_back(std::move(*entry));
    }
    // 全部记录通过解码后才把对象列表交给上层。
    co_return res;
  }
};

}  // namespace hf3fs::kv
