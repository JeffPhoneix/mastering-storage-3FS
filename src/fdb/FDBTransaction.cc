#include "FDBTransaction.h"

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <folly/Likely.h>
#include <folly/Portability.h>
#include <folly/Random.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/futures/detail/Types.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <foundationdb/fdb_c_types.h>
#include <string>
#include <string_view>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/RandomUtils.h"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "common/utils/Status.h"
#include "common/utils/UtcTime.h"
#include "fdb/FDB.h"
#include "foundationdb/fdb_c_options.g.h"

// 原生码只求值一次，非零时先留给重试策略，再按操作转换状态并结束当前协程。
#define CHECK_FDB_ERRCODE(op, code)                          \
  do {                                                       \
    fdb_error_t errcode = code;                              \
    if (UNLIKELY(errcode != 0)) {                            \
      errcode_ = errcode;                                    \
      if (UNLIKELY(errcode == error_code_not_committed)) {   \
        XLOGF(WARN,                                          \
              "FDBTransaction {} failed, err: {}, msg: {}.", \
              magic_enum::enum_name(op),                     \
              errcode,                                       \
              fdb::DB::errorMsg(errcode));                   \
      } else {                                               \
        XLOGF(ERR,                                           \
              "FDBTransaction {} failed, err: {}, msg: {}.", \
              magic_enum::enum_name(op),                     \
              errcode,                                       \
              fdb::DB::errorMsg(errcode));                   \
      }                                                      \
      co_return makeFDBError(errcode, op);                   \
    }                                                        \
  } while (0)

#define FAULT_INJECTION_ON_COMMIT(db_name, injectMaybeCommitted)                                             \
  do {                                                                                                       \
    if (FAULT_INJECTION()) {                                                                                 \
      auto delayMs = folly::Random::rand32(20, 100);                                                         \
      errcode_ = hf3fs::RandomUtils::randomSelect(std::vector<fdb_error_t>{error_code_not_committed,         \
                                                                           error_code_commit_unknown_result, \
                                                                           error_code_transaction_too_old,   \
                                                                           error_code_tag_throttled});       \
      XLOGF(WARN, "Inject fault on commit, errCode: {}, delayMs: {}.", errcode_.load(), delayMs);            \
      if (errcode_ == error_code_commit_unknown_result && folly::Random::oneIn(2)) {                         \
        injectMaybeCommitted = true;                                                                         \
        XLOGF(WARN, "Inject maybeCommitted on commit, commit transaction in " #db_name ".");                 \
      } else {                                                                                               \
        co_return makeError(convertError(errcode_, op), "Inject fault on commit.");                          \
      }                                                                                                      \
    }                                                                                                        \
  } while (0)

#define FAULT_INJECTION_ON_GET(op_name)                                                                 \
  do {                                                                                                  \
    if (FAULT_INJECTION()) {                                                                            \
      auto delayMs = folly::Random::rand32(20, 100);                                                    \
      errcode_ = hf3fs::RandomUtils::randomSelect(                                                      \
          std::vector<fdb_error_t>{error_code_transaction_too_old, error_code_tag_throttled});          \
      XLOGF(WARN, "Inject fault on " #op_name ", errCode: {}, delayMs: {}.", errcode_.load(), delayMs); \
      co_await folly::coro::sleep(std::chrono::milliseconds(delayMs));                                  \
      co_return makeError(convertError(errcode_, op), "Inject fault on " #op_name);                     \
    }                                                                                                   \
  } while (0)

namespace hf3fs::kv {
namespace {

// 操作种类同时决定统计项和错误语义，尤其是集群版本变化时提交可能已生效。
enum class Op {
  // 普通点读与快照点读分别统计，前者自动建立读依赖。
  Get = 0,
  // 快照点读允许上层只对选中的键另加冲突检查。
  SnapshotGet,
  // 普通扫描按实际读取范围参与冲突检查。
  GetRange,
  // 快照扫描单独计量，避免与带冲突校验的读取混合。
  SnapshotGetRange,
  // 单键和区间读依赖共用这一操作类型。
  AddReadConflict,
  // 写冲突登记与实际修改键值分开统计。
  AddWriteConflict,
  // 标明错误发生在可能改变数据库的提交阶段。
  Commit,
  // 取消即使在提交检查通过后也能进入包装器。
  Cancel,
  // 普通赋值只在事务内登记写入。
  Set,
  // 提交时由版本戳决定最终键名。
  SetVersionstampedKey,
  // 提交时替换值中的版本戳占位区。
  SetVersionstampedValue,
  // 单键删除与普通赋值一样只登记本轮修改。
  Clear,
  ClearRange,
  // 版本查询单独计时，包含等待预取结果的时间。
  GetReadVersion,
};

// 按操作在编译期选择记录项，未开启的分支不会访问对应记录器。
template <Op op>
struct OpRecorder {
  // 默认关闭按状态码拆分的失败计数。
  static constexpr bool recordFailed = false;
  // 只为需要观察等待时间的操作启用耗时记录。
  static constexpr bool recordLatency = false;
  // 每个操作种类共享一个入口计数器，具体名称由特化提供。
  static monitor::CountRecorder totalRecorder;
};

// 只统计通过准入的调用，原生事务创建失败也计入，不能据此推断已登记写入。
#define OP_RECORDER_BASIC(op, name)                                              \
  template <>                                                                    \
  struct OpRecorder<op> {                                                        \
    static constexpr bool recordFailed = false;                                  \
    static constexpr bool recordLatency = false;                                 \
    static inline monitor::CountRecorder totalRecorder{"fdb_total_count_" name}; \
  }

// 冲突范围登记同步返回错误码，额外记录失败类别。
#define OP_RECORDER_FAILED(op, name)                                               \
  template <>                                                                      \
  struct OpRecorder<op> {                                                          \
    static constexpr bool recordFailed = true;                                     \
    static constexpr bool recordLatency = false;                                   \
    static inline monitor::CountRecorder totalRecorder{"fdb_total_count_" name};   \
    static inline monitor::CountRecorder failedRecorder{"fdb_failed_count_" name}; \
  }

// 异步读、提交和读版本查询还会记录从准备到结果返回的耗时。
#define OP_RECORDER_LATENCY(op, name)                                              \
  template <>                                                                      \
  struct OpRecorder<op> {                                                          \
    static constexpr bool recordFailed = true;                                     \
    static constexpr bool recordLatency = true;                                    \
    static inline monitor::CountRecorder totalRecorder{"fdb_total_count_" name};   \
    static inline monitor::CountRecorder failedRecorder{"fdb_failed_count_" name}; \
    static inline monitor::LatencyRecorder latencyRecorder{"fdb_latency_" name};   \
  }

// 普通写入不等待提交，单独统计每次登记。
OP_RECORDER_BASIC(Op::Set, "set");
// 键内带版本戳的写入按独立名称计数。
OP_RECORDER_BASIC(Op::SetVersionstampedKey, "set_versionstamped_key");
// 值内带版本戳的写入与普通赋值分开计数。
OP_RECORDER_BASIC(Op::SetVersionstampedValue, "set_versionstamped_value");
// 取消次数只表示进入取消路径。
OP_RECORDER_BASIC(Op::Cancel, "cancel");
// 单键删除次数在提交前就会增加。
OP_RECORDER_BASIC(Op::Clear, "clear");
OP_RECORDER_BASIC(Op::ClearRange, "clear_range");
// 读冲突统计合并单键和范围两种入口的失败。
OP_RECORDER_FAILED(Op::AddReadConflict, "add_read_conflict");
// 写冲突统计不含包装器外被拒绝的非法区间。
OP_RECORDER_FAILED(Op::AddWriteConflict, "add_write_conflict");
// 普通点读的计时包含等待原生结果的时间。
OP_RECORDER_LATENCY(Op::Get, "get");
// 快照点读单列，方便区分两种点读路径。
OP_RECORDER_LATENCY(Op::SnapshotGet, "snapshot_get");
// 普通扫描按每次取页记录，跨页读取会产生多个样本。
OP_RECORDER_LATENCY(Op::GetRange, "get_range");
// 快照扫描也按页记录，不累计上层遍历的总时长。
OP_RECORDER_LATENCY(Op::SnapshotGetRange, "snapshot_get_range");
// 提交耗时止于本层返回结果，不含之后的重试退避。
OP_RECORDER_LATENCY(Op::Commit, "commit");
// 读版本查询命中已发布结果时也会产生样本。
OP_RECORDER_LATENCY(Op::GetReadVersion, "get_read_version");

// 单独统计以未提交冲突码进入原生恢复的次数。
monitor::CountRecorder retryConflict("fdb.retry_conflict");
// 汇总其他错误触发的原生恢复，不包括策略自行睡眠的路径。
monitor::CountRecorder retryOther("fdb.retry_other");
// 只测量等待原生 onError 的区间，准备失败不会产生样本。
monitor::LatencyRecorder retryBackoff("fdb.retry_backoff");

// 复用 FDB 错误定义生成具名数值常量，供下方转换和重试分类共用。
#define ERROR(name, code, desp) constexpr int error_code_##name = code;
FOLLY_PUSH_WARNING
FOLLY_GNU_DISABLE_WARNING("-Wpedantic")
#include "error_definitions.h"
FOLLY_POP_WARNING
#undef ERROR

// 查询客户端是否同时认可该错误可重试且确定未提交。
bool isRetryableNotCommitted(fdb_error_t code) {
  // 将 C 接口的非零判定转换为下方状态映射使用的布尔值。
  return fdb_error_predicate(FDB_ERROR_PREDICATE_RETRYABLE_NOT_COMMITTED, code) != 0;
}

// 把原始失败归入项目事务状态，保留提交阶段特有的不确定性。
uint32_t convertError(fdb_error_t code, Op op) {
  // see: Transaction::onError (foundationdb/fdbclient/NativeAPI.actor.cpp:7036)
  // see: fdb_error_predicate (foundationdb/bindings/c/fdb_c.cpp:71)
  // FDB 7.1 (x86) and 7.3 (ARM64) disagree about whether 1078, 1223 and 2137 are
  // retryable. The API version and error definitions are shared between both builds,
  // so ask the linked client's predicate for these version-dependent codes.
  // 成功码由调用点先行放过，进入转换时必须已有错误。
  assert(code != 0);
  // 多个原生码可映射到同一状态，是否把原码留给重试策略由调用点决定。
  switch (code) {
    // 冲突使这次提交被拒，重试时需要重新读取业务依赖。
    case error_code_not_committed:
      return TransactionCode::kConflict;

    // 未知结果可能对应已经生效的写入，重放受业务策略约束。
    case error_code_commit_unknown_result:
      return TransactionCode::kMaybeCommitted;

    // 代理内存不足按资源受限处理，通用策略允许退避重试。
    case error_code_proxy_memory_limit_exceeded:
      return TransactionCode::kResourceConstrained;

    // 读版本代理的内存错误只有经客户端确认后才归入可重试类别。
    case error_code_grv_proxy_memory_limit_exceeded:
      // 客户端未确认时返回一般失败，避免通用策略自行重放。
      return isRetryableNotCommitted(code) ? TransactionCode::kResourceConstrained : TransactionCode::kFailed;

    // 进程落后与事务自身过旧分开报告，便于识别失败来源。
    case error_code_process_behind:
      return TransactionCode::kProcessBehind;

    // 批量事务和按标签限流共用上层的限流恢复逻辑。
    case error_code_batch_transaction_throttled:
    case error_code_tag_throttled:
      return TransactionCode::kThrottled;

    // 代理侧标签限流在不同客户端版本上可能有不同的重试语义。
    case error_code_proxy_tag_throttled:
      // 仅在客户端判定可安全重试时向上层报告限流。
      return isRetryableNotCommitted(code) ? TransactionCode::kThrottled : TransactionCode::kFailed;

    // 读版本过旧时需重新开始事务，沿用旧快照无法恢复。
    case error_code_transaction_too_old:
      return TransactionCode::kTooOld;

    // 请求版本尚未可读时保留未来版本状态，供上层退避。
    case error_code_future_version:
      return TransactionCode::kFutureVersion;

    // 连接失败和网络线程禁止阻塞都映射到网络错误。
    case error_code_connection_failed:
    case error_code_blocked_from_network_thread:
      // 通用策略不会仅凭这个状态自动重放请求。
      return TransactionCode::kNetworkError;

    // 将原生事务被取消与返回空值或普通冲突区分开。
    case error_code_transaction_cancelled:
      return TransactionCode::kCanceled;

    // 数据库锁定可随时间解除，映射到通用可重试状态。
    case error_code_database_locked:
      return TransactionCode::kRetryable;

    // 租户不存在能否重试也由实际链接的客户端决定。
    case error_code_unknown_tenant:
      // 未确认可重试且未提交时，不赋予通用重试资格。
      return isRetryableNotCommitted(code) ? TransactionCode::kRetryable : TransactionCode::kFailed;

    // 集群版本切换会使已发出的提交结果难以确定。
    case error_code_cluster_version_changed:
      // 提交阶段按可能已生效处理，其他阶段允许重新执行。
      return op == Op::Commit ? TransactionCode::kMaybeCommitted : TransactionCode::kRetryable;

    // The mutations themselves are invalid; doing the same work again in a new transaction
    // cannot succeed, so these must not be retried.
    // 事务总量、单键或单值过大都需要改变输入才能恢复。
    case error_code_transaction_too_large:
    case error_code_key_too_large:
    case error_code_value_too_large:
      // 统一报告超限，使上层能识别为明确拒绝的提交。
      return TransactionCode::kTooLarge;
  }
  // 未识别的原生码不推断重试资格或提交结果。
  return TransactionCode::kFailed;
}

// 构造可直接从协程返回的错误，同时保留 FDB 的诊断信息。
inline folly::Unexpected<Status> makeFDBError(fdb_error_t code, Op op) {
  // 把数值码和客户端解释写入消息，便于区分映射到同一状态的原因。
  auto msg = fmt::format("FDB error: {}, msg: {}", code, fdb::DB::errorMsg(code));
  // 按失败操作选择事务状态，并把消息所有权交给错误对象。
  return makeError(convertError(code, op), std::move(msg));
}

// 为版本戳原子操作构造参数，在原始键或值之后追加占位区的字节偏移。
std::string appendOffset(std::string_view str, uint32_t offset) {
  // 单独持有编码结果，不修改调用方借出的键值内存。
  String buf;
  // 一次预留原文和四字节尾部的容量。
  buf.reserve(str.size() + sizeof(offset));
  // 让序列化器直接向目标字符串追加字节。
  Serializer ser{buf};
  // 保留原始二进制布局，不能加长度前缀改变占位位置。
  ser.putRaw(str.data(), str.size());
  // 按小端顺序写入偏移，供 FDB 定位要替换的十字节。
  ser.put(folly::Endian::little32(offset));
  // 校验编码只增加四字节，防止额外字段改变原子操作格式。
  assert(buf.size() == str.size() + 4);
  // 返回拥有存储的参数，供同步登记原子操作时使用。
  return buf;
}

}  // namespace

// 只评估一次提交对数据库的影响，供目录写入方选择完成登记还是留待恢复。
CommitOutcome classifyCommitOutcome(const Result<Void> &result, bool commitStarted) {
  // 尚未发起提交时，本轮暂存的修改不会生效。
  if (!commitStarted) return CommitOutcome::NoEffect;
  // 已发起且返回成功即可确认提交，写入版本还需另行查询。
  if (result) return CommitOutcome::Committed;
  // 对失败只认明确拒绝的状态，不能从是否可重试推断是否生效。
  switch (result.error().code()) {
    // 冲突或快照过旧说明本轮没有通过提交检查。
    case TransactionCode::kConflict:
    case TransactionCode::kTooOld:
    // 限流与资源受限均按引擎拒绝本轮请求处理。
    case TransactionCode::kThrottled:
    case TransactionCode::kResourceConstrained:
    // 进程落后或版本超前同样归入本次未生效的集合。
    case TransactionCode::kProcessBehind:
    case TransactionCode::kFutureVersion:
    // Rejected before anything was applied.
    // 超限也在应用修改前被拒绝。
    case TransactionCode::kTooLarge:
      // Writer::complete 用空版本上界通知目录，本轮没有写入生效。
      return CommitOutcome::NoEffect;
    // 取消、网络错误及未明确列出的失败都缺少未生效的保证。
    default:
      // Writer::complete 跳过完成通知，未决登记留给服务端按登记时的栅栏恢复。
      return CommitOutcome::Unknown;
  }
}

// Runs one operation against the native transaction, creating it first when
// this is the transaction's first use. A creation failure is the operation's
// failure: it is recorded in errcode_ and returned like any other FDB error.
// 操作模板统一执行准入、惰性准备、异步调用和结果统计。
template <auto op>
struct detail::OpWrapper {
  // 使用单调时钟避免系统时间校正扭曲操作耗时。
  using Clock = std::chrono::steady_clock;

  // 借用事务及操作闭包，外层协程等待本次调用结束以维持引用有效。
  template <typename F>
  static std::invoke_result_t<F, Op> run(FDBTransaction &txn, F &&f) {
    // 取出协程实际存放的结果类型，让准备失败和业务返回走同一路径。
    using R = typename std::invoke_result_t<F, Op>::StorageType;
    // commit() admits itself through checkCommit(); cancel() stays available.
    // 提交已在外层完成准入，取消也必须能在本轮结束后执行。
    if constexpr (op != Op::Commit && op != Op::Cancel) {
      // 其他操作检查本轮是否已进入提交，避免在结束的事务上继续读写。
      if (auto usable = txn.checkUsable(); UNLIKELY(usable.hasError())) {
        // 拒绝时不创建原生对象，也不会计入下方操作次数。
        co_return makeError(std::move(usable.error()));
      }
    }
    // 通过准入即计数，随后创建失败也属于一次操作。
    OpRecorder<op>::totalRecorder.addSample(1);
    // 在准备前开始计时，把首次构造的开销计入触发它的操作。
    auto start = Clock::now();
    // 准备失败与闭包执行二选一，先保存结果以便共用后面的统计和返回路径。
    std::optional<R> result;
    // 创建或首次设置选项失败时跳过操作闭包，避免使用无效句柄。
    if (const auto errcode = txn.prepare(); UNLIKELY(errcode != 0)) {
      // 保存数值码，让重试策略仍可查询 FDB 错误谓词。
      txn.errcode_ = errcode;
      XLOGF(ERR,
            "FDBTransaction {} failed, err: {}, msg: {}.",
            magic_enum::enum_name(op),
            errcode,
            fdb::DB::errorMsg(errcode));
      // 按当前操作转换准备错误，随后与执行期失败一起统计。
      result.emplace(makeFDBError(errcode, op));
    } else {
      // 等待闭包返回完整结果，操作种类也传给内部错误转换逻辑。
      result.emplace(co_await f(op));
    }
    // 在附加状态标签之前结束计时，排除后续统计开销。
    auto duration = Clock::now() - start;
    // 成功结果无需提取错误状态或生成失败标签。
    if (UNLIKELY(result->hasError())) {
      // 只为启用了失败记录的操作实例化标签构造逻辑。
      if constexpr (OpRecorder<op>::recordFailed) {
        // 用项目状态码分组，合并映射到同一类别的原生错误。
        auto tagset =
            monitor::TagSet::create(monitor::TagKey::kStatusCode, String(StatusCode::toString(result->error().code())));
        // 将一次失败记到当前操作及其状态对应的计数器。
        OpRecorder<op>::failedRecorder.addSample(1, tagset);
      }
    }
    // 按操作特化选择是否记录本次耗时，成功与失败都可采样。
    if constexpr (OpRecorder<op>::recordLatency) {
      // 将含异步等待的完整时间间隔交给延迟记录器。
      OpRecorder<op>::latencyRecorder.addSample(duration);
    }
    // 移交结果所有权，避免复制点读字符串或整页键值。
    co_return std::move(*result);
  }
};

// 跟踪事务接管引擎创建的对象，调用方须先等所有在途读写结束。
FDBTransaction::FDBTransaction(FDBTransaction &&other) noexcept
    // 继承基类的拒写和提交准入标志，提交是否成功另由 commitSucceeded_ 记录。
    : IReadWriteTransaction(std::move(other)),
      // 转移共享数据库引用，尚未创建事务时仍使用原先选定的客户端。
      db_(std::move(other.db_)),
      // 原子读取已设的毫秒上限，供延迟创建或重置时使用。
      maxRetryDelayMs_(other.maxRetryDelayMs_.load()),
      // 已经发生的初始化错误也随事务保留。
      creationError_(other.creationError_),
      // 保留首次读取时是否应并行请求读版本的选择。
      prefetchReadVersion_(other.prefetchReadVersion_),
      // 复制错误槽的当前值，重试策略仍能取得原始码。
      errcode_(other.errcode_.load()),
      // 保留查询提交版本所需的成功标志。
      commitSucceeded_(other.commitSucceeded_) {
  // 仅移动已经构造的原生对象，未使用过的事务继续保持惰性。
  if (other.tr_.has_value()) tr_.try_emplace(std::move(*other.tr_));
}

namespace {
// 将毫秒数按原生选项接口要求作为定长整数传递。
fdb_error_t applyMaxRetryDelay(fdb::Transaction &tr, int64_t ms) {
  // 字节视图只借用本次调用中的整数存储，直接返回设置选项的错误码。
  return tr.setOption(FDB_TR_OPTION_MAX_RETRY_DELAY, std::string_view(reinterpret_cast<const char *>(&ms), sizeof(ms)));
}
}  // namespace

// 在首次实际操作时取得原生事务，并让所有调用者看到同一初始化结果。
fdb_error_t FDBTransaction::prepare() {
  // 由延迟初始化槽协调并发首次访问，只有负责构造的一方执行闭包。
  tr_.try_emplace_with([&] {
    // 使用引擎保留的数据库创建句柄，原生构造还会应用数据库事务选项。
    fdb::Transaction tr(*db_);
    // 同时保留创建句柄或应用默认选项时的失败。
    creationError_ = tr.error();
    // 将先前配置的预取意图传给本地包装对象，此处尚未请求版本。
    tr.setPrefetchReadVersionOnRead(prefetchReadVersion_);
    // 原生构造成功且显式指定了非负上限时才覆盖默认退避设置。
    if (const auto ms = maxRetryDelayMs_.load(); !creationError_ && ms >= 0) {
      // 将选项失败也视作准备失败，后续不能带着错误配置继续操作。
      creationError_ = applyMaxRetryDelay(tr, ms);
    }
    XLOGF_IF(ERR, creationError_, "FDBTransaction creation failed, errcode {}", creationError_);
    // 即使初始化报错也发布这个对象，后续访问不会反复尝试创建。
    return tr;
  });
  // 等待初始化发布后再读取共享错误，零表示可以调用原生操作。
  return creationError_;
}

// 将策略的退避限制保存到事务，兼顾首次访问前设置和已有句柄两条路径。
Result<Void> FDBTransaction::setMaxRetryDelay(Duration delay) {
  // 转为 FDB 接受的整数毫秒，舍去不足一毫秒的部分。
  const int64_t ms = delay.asMs().count();
  // 保留数值以便显式重置后重新应用事务级上限。
  maxRetryDelayMs_.store(ms);
  // 尚无句柄时只保存配置，实际设置错误会随首次操作返回。
  if (!tr_.has_value()) return Void{};  // applied by prepare()
  // 已有创建错误时不碰句柄，否则立即向原生事务设置上限。
  auto error = creationError_ ? creationError_ : applyMaxRetryDelay(*tr_, ms);
  // 即时配置失败会让策略初始化失败，外层不会执行处理函数。
  if (error) {
    XLOGF(ERR, "FDBTransaction failed to set max retry delay, errcode {}", error);
    // 用参数错误携带客户端说明，避免走事务冲突重试。
    return makeError(StatusCode::kInvalidArg, fdb::DB::errorMsg(error));
  }
  // 此路径返回成功表示已有对象接受了选项。
  return Void{};
}

// 跟踪层需要在读取后取得版本时，提前开启同轮首次读预取。
void FDBTransaction::prefetchReadVersionOnRead() {
  // 保存开关供惰性创建时使用，调用方须避开并发首次操作。
  prefetchReadVersion_ = true;
  // 已经接管原生事务时也立即打开开关，无需重新创建句柄。
  if (tr_.has_value()) tr_->setPrefetchReadVersionOnRead(true);  // otherwise applied by prepare()
}

// 普通点读返回本轮可见的值，键不存在仍是成功结果。
CoTryTask<std::optional<String>> FDBTransaction::get(std::string_view key) {
  // 外层等待包装器结束，按引用捕获的键视图在此期间仍需有有效底层存储。
  co_return co_await detail::OpWrapper<Op::Get>::run(*this, [&](Op op) -> CoTryTask<std::optional<String>> {
    FAULT_INJECTION_ON_GET(get);

    // 使用默认的非快照模式，原生 Future 回调通知等待协程后提取结果。
    auto result = co_await tr_->get(key);
    // 先排除原生失败，避免把错误结果的空可选值当成缺键。
    CHECK_FDB_ERRCODE(op, result.error());
    // 移出已复制到自有字符串的值，结果无需依赖原生 Future 的寿命。
    co_return std::move(result.value());
  });
}

// 按调用方指定的开闭边界执行一页普通范围读。
CoTryTask<FDBTransaction::GetRangeResult> FDBTransaction::getRange(const KeySelector &begin,
                                                                   const KeySelector &end,
                                                                   int32_t limit) {
  // 通过统一入口校验本轮可用性，准备失败时不发出扫描。
  co_return co_await detail::OpWrapper<Op::GetRange>::run(*this, [&](Op op) -> CoTryTask<GetRangeResult> {
    FAULT_INJECTION_ON_GET(getRange);

    // 偏移为一时，包含起点就取首个大于等于它的键，否则取首个严格更大的键。
    fdb::KeySelector innerBegin(begin.key, !begin.inclusive, 1);
    // FDB 终点不参与返回，若要包含指定末键就把终点移到首个更大的键。
    fdb::KeySelector innerEnd(end.key, end.inclusive, 1);
    // 将 limit 作为行数限制，前缀遍历以零表示不限定总行数。
    fdb::GetRangeLimits limits(limit);
    // 使用正向串行扫描并关闭快照模式，让读取参与提交冲突检查。
    auto result = co_await tr_->getRange(innerBegin, innerEnd, limits, /* iteration */ 0, /* snapshot */ false);
    // 取页失败时返回事务错误，调用方不会用失败页推进游标。
    CHECK_FDB_ERRCODE(op, result.error());
    // 移交键值数组及续页标记，前缀遍历会从本页末键之后继续。
    co_return GetRangeResult(std::move(result.value().first), result.value().second);
  });
}

// 读取一页不自动增加读冲突的快照数据，分页规则与普通扫描相同。
CoTryTask<FDBTransaction::GetRangeResult> FDBTransaction::snapshotGetRange(const KeySelector &begin,
                                                                           const KeySelector &end,
                                                                           int32_t limit) {
  // 单独标记快照扫描，仍须经过本轮可用性和原生创建检查。
  co_return co_await detail::OpWrapper<Op::SnapshotGetRange>::run(*this, [&](Op op) -> CoTryTask<GetRangeResult> {
    FAULT_INJECTION_ON_GET(snapshotGetRange);

    // 续页时排除上一页末键，防止相邻页面重复返回同一条记录。
    fdb::KeySelector innerBegin(begin.key, !begin.inclusive, 1);
    // 包含末键时选取其后继为排他终点，否则在首个不小于末键的位置停止。
    fdb::KeySelector innerEnd(end.key, end.inclusive, 1);
    // 只传行数约束，实际返回数量还要结合原生续页标记判断。
    fdb::GetRangeLimits limits(limit);
    // 打开快照模式，依赖该页内容作写入决策时可另行登记读冲突。
    auto result = co_await tr_->getRange(innerBegin, innerEnd, limits, /* iteration */ 0, /* snapshot */ true);
    // 快照只改变冲突行为，原生读取错误仍须交给重试策略。
    CHECK_FDB_ERRCODE(op, result.error());
    // 返回本页拥有的键值和是否还有数据，翻页由调用方驱动。
    co_return GetRangeResult(std::move(result.value().first), result.value().second);
  });
}

// 取消当前原生事务，并让派生跟踪层清理本轮依赖。
CoTryTask<void> FDBTransaction::cancel() {
  // 取消绕过已提交检查，但仍要先取得有效的原生事务。
  co_return co_await detail::OpWrapper<Op::Cancel>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 标记原生包装对象已取消并调用 FDB 取消接口，不等待在途操作逐个返回。
    tr_->cancel();
    // 清除基类拒写和提交标志，通过 onNativeReset 通知跟踪层遗忘本轮状态。
    resetMutationGuard();
    // 表示取消调用已执行，不能据此断定此前发起的提交未生效。
    co_return Void{};
  });
}

// 只取当前快照中的单键结果，适用于由上层选择读冲突范围的路径。
CoTryTask<std::optional<String>> FDBTransaction::snapshotGet(std::string_view key) {
  // 即使不建立读依赖，已经进入提交的事务也不能继续快照读取。
  co_return co_await detail::OpWrapper<Op::SnapshotGet>::run(*this, [&](Op op) -> CoTryTask<std::optional<String>> {
    FAULT_INJECTION_ON_GET(snapshotGet);

    // 显式打开快照选项，启用预取时原生层还会启动共享读版本请求。
    auto result = co_await tr_->get(key, /* snapshot = */ true);
    // 读取失败先记录原始码，防止上层把失败当成可以缓存的缺键结果。
    CHECK_FDB_ERRCODE(op, result.error());
    // 返回独立于原生结果对象的可选字符串，供跟踪层按读版本决定是否缓存。
    co_return std::move(result.value());
  });
}

// 用只含目标键的区间登记读依赖，无需再执行一次点读。
CoTryTask<void> FDBTransaction::addReadConflict(std::string_view key) {
  // 单键与区间登记共享同一类错误和调用统计。
  co_return co_await detail::OpWrapper<Op::AddReadConflict>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 在键尾追加零字节得到紧邻的排他上界，并持有它直到登记结束。
    String endKey = TransactionHelper::keyAfter(key);
    // 用借用视图描述半开区间，避免复制原始键。
    fdb::KeyRangeView range;
    // 从目标键本身开始，键尚不存在时也要保护这一位置。
    range.beginKey = key;
    // 以紧邻后继为界，其他同前缀的长键不会被纳入。
    range.endKey = endKey;
    // 例如 GC 只给选中交接的任务键补读冲突，未选中的快照记录不扩大冲突范围。
    auto result = tr_->addConflictRange(range, FDBConflictRangeType::FDB_CONFLICT_RANGE_TYPE_READ);
    // 同步登记失败时立即返回，调用方不能假定依赖已建立。
    CHECK_FDB_ERRCODE(op, result);
    // 成功只表示登记完成，冲突要到提交时才会判定。
    co_return Void{};
  });
}

// 为调用方已确定的半开区间补充读依赖，不读取区间内的数据。
CoTryTask<void> FDBTransaction::addReadConflictRange(std::string_view begin, std::string_view end) {
  // 先检查事务仍可使用，再将边界交给原生接口。
  co_return co_await detail::OpWrapper<Op::AddReadConflict>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 两个端点都只借用调用者提供的字节序列。
    fdb::KeyRangeView range;
    // 左端包含 begin 指向的键。
    range.beginKey = begin;
    // 右端直接使用排他上界，不再追加单键后继字节。
    range.endKey = end;
    // 让相交的并发写入能在本轮提交检查中被发现。
    auto result = tr_->addConflictRange(range, FDBConflictRangeType::FDB_CONFLICT_RANGE_TYPE_READ);
    // 记录原生拒绝登记的原因，交给上层决定能否重做。
    CHECK_FDB_ERRCODE(op, result);
    // 到这里仅建立读依赖，没有锁住该区间或阻塞其他写入。
    co_return Void{};
  });
}

// 把区间声明为写入范围，供控制存储建立不改变键值的版本栅栏。
CoTryTask<void> FDBTransaction::addWriteConflictRange(std::string_view begin, std::string_view end) {
  // 空区间或反向区间不能建立所需的冲突关系。
  if (begin >= end) {
    // 在惰性创建前返回参数错误，避免把无效栅栏当成成功。
    co_return makeError(StatusCode::kInvalidArg, "Write conflict range must be nonempty and ordered");
  }
  // 使用写冲突入口，区别于保护当前事务读取的读冲突集。
  co_return co_await detail::OpWrapper<Op::AddWriteConflict>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 原样借用已经校验过的左闭右开边界。
    fdb::KeyRangeView range{begin, end};
    // ControlStore::fenceKey 用单键区间建立屏障，使随后提交且读集与之相交的旧快照写事务发生冲突。
    auto result = tr_->addConflictRange(range, FDBConflictRangeType::FDB_CONFLICT_RANGE_TYPE_WRITE);
    // 原生登记失败就终止本次操作，不能依赖尚未建立的栅栏。
    CHECK_FDB_ERRCODE(op, result);
    // 仍须提交才能使这条写冲突记录生效并取得版本。
    co_return Void{};
  });
}

// 在本轮事务中登记普通赋值，提交由外层驱动统一发起。
CoTryTask<void> FDBTransaction::set(std::string_view key, std::string_view value) {
  // 检查本轮可用性并调用写前钩子，跟踪层在锁内记录键依赖，拒写会阻止部分提交。
  CO_RETURN_ON_ERROR(checkMutation(key));
  // 通过写前检查后才准备句柄，准备失败不会向 FDB 传递键值。
  co_return co_await detail::OpWrapper<Op::Set>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 同步登记调用方提供的二进制键和值，尚未发起提交。
    tr_->set(key, value);
    // 跟踪层可据此记录候选值，仍须等提交成功后才能用于缓存。
    co_return Void{};
  });
}

// 登记最终键名依赖提交版本的写入，例如垃圾回收队列按版本戳生成条目键。
CoTryTask<void> FDBTransaction::setVersionstampedKey(std::string_view key, uint32_t offset, std::string_view value) {
  // 拒绝无法跟踪最终键名的元数据写入，包括占位区可能改出受保护前缀的情况。
  CO_RETURN_ON_ERROR(beforeVersionstampedKey(key, offset));
  // 先排除偏移越界再做无符号减法，确保键内还容得下十字节版本戳。
  if (offset > key.size() || key.size() - offset < 10) {
    // 这里只返回参数错误，不会像上面的保护前缀检查失败那样阻止其余写入提交。
    co_return makeError(StatusCode::kInvalidArg,
                        fmt::format("setVersionstampedKey: {} + 10 > key.size {}", offset, key.size()));
  }
  // 使用带戳键的入口，原生对象准备好后才编码参数。
  co_return co_await detail::OpWrapper<Op::SetVersionstampedKey>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 只给键追加偏移，值保持不变，提交时由 FDB 替换键内占位字节。
    tr_->atomicOp(appendOffset(key, offset), value, FDB_MUTATION_TYPE_SET_VERSIONSTAMPED_KEY);
    // 本轮已登记原子操作，此时还没有最终键名。
    co_return Void{};
  });
}

// 固定键名，将提交顺序信息写入值内预留的位置。
CoTryTask<void> FDBTransaction::setVersionstampedValue(std::string_view key, std::string_view value, uint32_t offset) {
  // 最终键已知，可按普通写入检查并跟踪这一键的依赖。
  CO_RETURN_ON_ERROR(checkMutation(key));
  // 先验证值内偏移再检查剩余空间，避免无符号下溢误判。
  if (offset > value.size() || value.size() - offset < 10) {
    // 此时写前钩子已执行，参数错误不会撤销已登记的依赖，也不会向 FDB 发送原子操作。
    co_return makeError(StatusCode::kInvalidArg,
                        fmt::format("setVersionstampedValue: {} + 10 > value.size {}", offset, value.size()));
  }
  // 按值内版本戳操作统计，准备失败时保留对应原生错误。
  co_return co_await detail::OpWrapper<Op::SetVersionstampedValue>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 将小端偏移附在值尾，控制记录可借此让 FDB 填写末尾版本戳。
    tr_->atomicOp(key, appendOffset(value, offset), FDB_MUTATION_TYPE_SET_VERSIONSTAMPED_VALUE);
    // 返回时仅登记了写入，调用方尚不能从输入值读出提交版本。
    co_return Void{};
  });
}

// 把单键删除加入事务，跟踪层可把成功登记的删除记为候选缺键结果。
CoTryTask<void> FDBTransaction::clear(std::string_view key) {
  // 删除也会改变缓存可见内容，须与赋值一样检查并登记元数据依赖。
  CO_RETURN_ON_ERROR(checkMutation(key));
  // 写入检查通过后再取得原生事务，创建失败不会执行删除。
  co_return co_await detail::OpWrapper<Op::Clear>::run(*this, [&](Op op) -> CoTryTask<void> {
    // 只清除指定键，不扩展到该键作为前缀的其他记录。
    tr_->clear(key);
    // 表示删除已登记，能否生效仍由本轮提交结果决定。
    co_return Void{};
  });
}

CoTryTask<void> FDBTransaction::clearRange(std::string_view begin, std::string_view end) {
  CO_RETURN_ON_ERROR(checkClearRange(begin, end));
  co_return co_await detail::OpWrapper<Op::ClearRange>::run(*this, [&](Op op) -> CoTryTask<void> {
    fdb::KeyRangeView range;
    range.beginKey = begin;
    range.endKey = end;
    tr_->clearRange(range);
    co_return Void{};
  });
}

// 提交本轮全部修改，调用方须先等在途读写结束。
CoTryTask<void> FDBTransaction::commit() {
  // 检查拒写标志和跟踪层提交授权，通过后立即封闭本轮读写，即使下方失败也需恢复。
  CO_RETURN_ON_ERROR(checkCommit());
  // 在取得本次成功应答前禁止查询提交版本。
  commitSucceeded_ = false;
  // 清除此前留存的原生码，让重试判断依据本次提交错误。
  errcode_ = 0;
  // 提交已完成准入，包装器只做准备、执行和统计，不再按普通读取检查。
  co_return co_await detail::OpWrapper<Op::Commit>::run(*this, [&](Op op) -> CoTryTask<void> {
    bool injectMaybeCommitted = false;
    FAULT_INJECTION_ON_COMMIT(FoundationDB, injectMaybeCommitted);

    // 只读上下文直接拒绝，正常注册回调后即使请求取消也要等回调通知，协程取消异常会跳过下方错误码转换。
    auto result = co_await tr_->commit();
    if (UNLIKELY(injectMaybeCommitted)) {
      errcode_ = error_code_commit_unknown_result;
      XLOGF(WARN, "Inject maybeCommitted error after commit, FoundationDB commit result is {}.", result.error());
      co_return makeError(convertError(errcode_, op), "Fault injection commit unknown result.");
    }
    // 非零结果先保留原始码再返回错误，未知结果不能据此认定写入未生效。
    CHECK_FDB_ERRCODE(op, result.error());
    // 仅确认提交成功后开放版本查询，纯读事务仍可能没有提交版本。
    commitSucceeded_ = true;
    // 有目录依赖的跟踪事务还会等待 Writer::complete 返回，目录通知失败不改写本次提交结果。
    co_return Void{};
  });
}

// 显式丢弃本轮尝试，调用者须确保没有读写仍在使用原生对象。
void FDBTransaction::reset() {
  // 解除提交和拒写限制，同时通过派生钩子清理缓存依赖及本轮读版本。
  resetMutationGuard();
  // 旧的提交版本不能用于标记下一轮写入。
  commitSucceeded_ = false;
  // 清除上一轮留存的原生错误码。
  errcode_ = 0;
  // A transaction that never reached FDB has nothing to reset.
  // 尚未创建时保持惰性，创建失败时保留失败状态并跳过无效句柄。
  if (!tr_.has_value() || creationError_) return;
  // 原生重置清除读版本、取消标志和写集，底层恢复默认选项失败会触发致命日志。
  tr_->reset();
  // fdb_transaction_reset() restores the database defaults; keep the one
  // per-transaction tunable so a retry still honours its backoff cap.
  // 仅在调用方保存过非负上限时覆盖重置后的数据库默认值。
  if (const auto ms = maxRetryDelayMs_.load(); ms >= 0) {
    // 重新设置事务级延迟上限，避免后续重试丢失策略配置。
    if (auto error = applyMaxRetryDelay(*tr_, ms)) {
      XLOGF(ERR, "FDBTransaction failed to restore max retry delay, errcode {}", error);
      // 重置接口没有返回值，恢复选项的失败仅记入日志和错误槽。
      errcode_ = error;
    }
  }
}

// 按策略传入的原始错误码等待客户端退避并恢复本轮事务。
CoTask<bool> FDBTransaction::onError(fdb_error_t errcode) {
  // 一旦开始恢复就不再允许使用此前的提交版本。
  commitSucceeded_ = false;
  // 按原生未提交码区分冲突与其他恢复原因。
  if (errcode == error_code_not_committed) {
    // 统计进入冲突恢复的次数，后续恢复失败也已计入。
    retryConflict.addSample(1);
  } else {
    // 其他错误共用计数器，实际可重试性已由策略预先检查。
    retryOther.addSample(1);
  }
  // 先确保原生事务有效，创建错误不能通过无效句柄恢复。
  if (auto error = prepare()) {
    // 将准备阶段的失败保存到错误槽，供后续查询。
    errcode_ = error;
    // 通知策略停止重放，策略会向驱动返回触发恢复的操作错误。
    co_return false;
  }
  // 只从原生事务就绪后开始测量本次退避。
  auto begin = SteadyClock::now();
  // 底层先清除共享读版本，再等待 FDB 恢复并应用默认选项，此路径不显式重设最大退避时间。
  auto ret = co_await tr_->onError(errcode);
  // 客户端返回错误也计入本次等待耗时。
  retryBackoff.addSample(SteadyClock::now() - begin);
  // 仅恢复成功才放开下一轮读写并清除跟踪依赖，此处不清零原生错误槽。
  if (ret.error() == 0) resetMutationGuard();
  // 将恢复是否成功交给策略，真正的重试循环留在业务层。
  co_return ret.error() == 0;
}

Status FDBTransaction::testFDBError(fdb_error_t errCode, bool commit) {
  return makeFDBError(errCode, commit ? Op::Commit : Op::Get).error();
}

// 获取本轮快照版本，跟踪层可用它标记本次读取的缓存值。
CoTryTask<int64_t> FDBTransaction::getReadVersion() {
  // 版本查询同样受提交后禁读限制，不能绕过本轮状态检查。
  co_return co_await detail::OpWrapper<Op::GetReadVersion>::run(*this, [&](Op op) -> CoTryTask<int64_t> {
    // 原生层先检查协程和事务取消状态，再取本轮已发布的版本或等待共享请求完成。
    auto r = co_await tr_->getReadVersion();
    // 预取和按需请求都可能失败，先转换原始错误再使用版本号。
    CHECK_FDB_ERRCODE(Op::GetReadVersion, r.error());
    // 返回快照标识，缓存该数字并不延长事务可用时间。
    co_return r.value();
  });
}

// 为后续读取指定快照版本，此入口不经过普通读操作的包装器。
void FDBTransaction::setReadVersion(int64_t version) {
  // 负数表示此处无需设置，零也会按指定版本传给原生接口。
  if (version >= 0) {
    // 需要指定版本时必须先创建原生事务，即使还没有读取数据。
    if (auto error = prepare()) {
      // 无返回值的接口把准备失败留在错误槽中。
      errcode_ = error;
      // 无有效句柄时停止，后续准备仍能看到创建失败。
      return;
    }
    // 直接指定原生读版本，此调用不会刷新已预取的结果。
    tr_->setReadVersion(version);
  }
}

// 为只检查整数的调用方保留负值表示不可用的约定。
int64_t FDBTransaction::getCommittedVersion() {
  // 复用可返回具体失败原因的版本查询，保持两种接口的成功条件一致。
  auto result = getCommittedVersionResult();
  // 将未成功提交、原生错误和没有写版本统一折叠为负一。
  return result ? *result : -1;
}

// 查询已确认的提交版本，目录写入方用它为完成登记填写版本上界。
Result<int64_t> FDBTransaction::getCommittedVersionResult() {
  // 未收到提交成功应答时，不能用句柄上的版本推断本轮是否生效。
  if (!commitSucceeded_) {
    // 在访问原生句柄之前拒绝查询，避免把旧版本关联到当前尝试。
    return makeError(TransactionCode::kFailed, "Committed version requires a successful commit");
  }
  // 先以负值标记尚无版本，只有取得非负结果才交给调用方。
  int64_t version = -1;
  // 同步读取已完成提交的版本号，不再发起一次提交。
  auto errcode = tr_->getCommittedVersion(&version);
  // 原生查询失败时不可使用输出参数。
  if (errcode != 0) {
    // 复用提交阶段的错误映射，但不改写重试用的错误槽，也不撤销提交成功标志。
    return makeFDBError(errcode, Op::Commit);
  }
  // 成功提交也可能没有写版本，例如只进行了读取。
  if (version < 0) {
    // 若仍有登记，Writer::complete 按未知结果收尾，ControlStore::withTransaction 则直接返回查询错误。
    return makeError(TransactionCode::kFailed, "Transaction has no committed version");
  }
  // 将确认有效的版本交给跟踪层，供完成登记和标记已提交值使用。
  return version;
}

}  // namespace hf3fs::kv
