#pragma once

#include <atomic>
#include <cstdint>
#include <folly/synchronization/DelayedInit.h>
#include <optional>
#include <string_view>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Status.h"
#include "fdb/FDB.h"

namespace hf3fs::kv {

namespace detail {
// 以操作种类选择统计方式，并允许包装器在执行前准备私有的原生事务。
template <auto op>
struct OpWrapper;
}  // namespace detail

// What one commit attempt may have done to the database.
// 单次提交分为确定无影响、确认成功和结果未知，缓存目录据此决定能否结束登记。
enum class CommitOutcome { NoEffect, Committed, Unknown };

// Classifies the result of one commit() call, never the history of a logical
// request. Before commit was started nothing reached the database. Once it was
// started, only the engine's own rejections prove that it had no effect;
// cancellation, transport errors and unknown results leave the outcome open.
// 先看调用方是否已经发起提交，再按本次返回值分类，不能据此推断此前重试的结果。
CommitOutcome classifyCommitOutcome(const Result<Void> &result, bool commitStarted);

// 把原生 FDB 事务接入通用读写接口，供事务驱动和缓存跟踪层复用。
class FDBTransaction : public IReadWriteTransaction {
 public:
  // Wraps an already created native transaction; a creation error it carries is
  // reported by the first operation, exactly like a failed lazy creation.
  // 接管已有事务及其创建结果，首次操作仍要经过统一的错误检查。
  FDBTransaction(fdb::Transaction &&tr)
      // 在移动前保留创建失败码，避免随后访问无效句柄。
      : creationError_(tr.error()),
        // 创建状态单独保存，操作尚未向重试策略报告错误。
        errcode_(0) {
    // 将原生对象移入延迟初始化槽，后续准备步骤不会再次创建。
    tr_.try_emplace(std::move(tr));
  }

  // Lazy: the native transaction is created on first use, so a transaction that
  // never reaches FDB (e.g. a cache hit) costs nothing beyond this object.
  // 引擎只传共享数据库对象，缓存命中时可省去原生事务的创建。
  explicit FDBTransaction(std::shared_ptr<fdb::DB> db)
      // 持有引擎选定的数据库，确保首次访问时仍可创建事务。
      : db_(std::move(db)),
        // 零表示暂时没有可交给原生恢复接口的错误码。
        errcode_(0) {}

  // Read operations
  // 快照点读不自动登记读冲突，成功时用空可选值表示键不存在。
  CoTryTask<std::optional<String>> snapshotGet(std::string_view key) override;
  // 按两端各自的包含标志读取快照页，返回键值及是否还有后续数据。
  CoTryTask<GetRangeResult> snapshotGetRange(const KeySelector &begin, const KeySelector &end, int32_t limit) override;
  // 普通点读把键纳入冲突检查，调用方须区分缺键与读取失败。
  CoTryTask<std::optional<String>> get(std::string_view key) override;
  // 普通范围读参与冲突检查，行数上限为零时仍可能需要按返回标记翻页。
  CoTryTask<GetRangeResult> getRange(const KeySelector &begin, const KeySelector &end, int32_t limit) override;

  // 发出取消请求并清理写入跟踪，返回成功不表示在途操作已结束或提交已撤回。
  CoTryTask<void> cancel() override;

  // 无需读取键值即可登记单键读依赖，例如 GC 消费者为待处理的任务键补登记冲突。
  CoTryTask<void> addReadConflict(std::string_view key) override;
  // 将左闭右开的键区间纳入读冲突集，用于补充快照读取缺少的校验。
  CoTryTask<void> addReadConflictRange(std::string_view begin, std::string_view end) override;

  // Write operations
  // 把键值写入本轮事务，受保护的元数据键必须经过跟踪层。
  CoTryTask<void> set(std::string_view key, std::string_view value) override;
  // 登记单键删除，只有后续提交成功才能确认删除生效。
  CoTryTask<void> clear(std::string_view key) override;

  // 提交时从键内指定字节偏移填入十字节版本戳，值按原样写入。
  CoTryTask<void> setVersionstampedKey(std::string_view key, uint32_t offset, std::string_view value) override;
  // 固定键名，在值内指定的字节位置预留十字节供提交时替换。
  CoTryTask<void> setVersionstampedValue(std::string_view key, std::string_view value, uint32_t offset) override;

  CoTryTask<void> clearRange(std::string_view begin, std::string_view end);  // only used in test.

  // 通过 checkCommit 即封闭本轮读写，随后即使创建原生事务失败也要先恢复才能重用。
  CoTryTask<void> commit() override;
  // 丢弃本轮状态，已创建且有效的原生事务会恢复选项后复用。
  void reset() override;

  // The only tunable applied after construction; it caps the backoff of onError().
  // Safe to call at any time, but must not race the first operation.
  // 保存毫秒级退避上限，须与首次操作错开以免遗漏选项设置。
  Result<Void> setMaxRetryDelay(Duration delay);
  // 须先等在途读写结束，返回真表示客户端恢复和默认选项设置均成功，可以重做业务。
  virtual CoTask<bool> onError(fdb_error_t errcode);

  // Lets every attempt's first read also request its read version, for callers
  // that read the version after their reads (see fdb::Transaction). Like
  // setMaxRetryDelay(), it must not race the first operation.
  // 供跟踪层在首次读前开启预取，之后每轮首次读取都可并行请求版本。
  void prefetchReadVersionOnRead();
  // 只查询预取开关，不能据此判断读版本是否已就绪。
  bool prefetchesReadVersionOnRead() const { return prefetchReadVersion_; }

  // Cached per attempt; identifies the snapshot, not whether it has timed out.
  // 取得本轮快照版本，同轮多次查询共享原生层的请求结果。
  CoTryTask<int64_t> getReadVersion() override;
  // 兼容只接收整数的调用方，无法取得提交版本时统一返回负一。
  int64_t getCommittedVersion() override;
  // 将非负版本传给原生事务，调用方应在读取快照前指定。
  void setReadVersion(int64_t version) override;

  // 只登记非空写冲突区间，无需改值也能为旧版本读者建立冲突。
  CoTryTask<void> addWriteConflictRange(std::string_view begin, std::string_view end) override;
  // 提交成功后仍可能取不到版本，调用方不能据此把已确认的写入当作未生效。
  Result<int64_t> getCommittedVersionResult() override;

  // 供重试策略取留存码，显式 reset 和通过准入的 commit 会清零，onError 成功则保留。
  fdb_error_t errcode() const { return errcode_; }

 protected:
  // Lets a subclass take over a transaction created by a plain kv engine, so
  // that the engine's choice of FDB client (and thus client thread) is kept.
  // Like reset(), onError() and commit(), moving requires that no read or
  // mutation is in flight. Concurrent first reads/mutations are safe.
  // 跟踪子类接管原事务时须等在途读写结束，保留引擎选定的客户端。
  explicit FDBTransaction(FDBTransaction &&other) noexcept;

 private:
  friend class TestFDBTransaction;
  friend class TestLazyFDBTransaction;
  // Every operation goes through the wrapper, which calls prepare() first.
  // 允许统一入口读取准备状态并将创建失败写入重试使用的错误槽。
  template <auto op>
  friend struct detail::OpWrapper;
  static Status testFDBError(int errCode, bool commit);

  // Creates the native transaction once and reports its creation error, if any.
  // 并发首次访问只执行一次构造，后续操作复用同一个创建结果。
  fdb_error_t prepare();

  // 惰性路径保留共享数据库引用，直接接管原生事务时无需此字段。
  std::shared_ptr<fdb::DB> db_;               // only for lazy construction
  // 以毫秒保存事务级退避上限，负值让惰性创建和重置沿用默认配置。
  std::atomic<int64_t> maxRetryDelayMs_{-1};  // < 0: FDB default
  // 延迟初始化槽负责协调并发首次访问，并发布原生对象及其初始化结果。
  folly::DelayedInit<fdb::Transaction> tr_;
  // 记住构造或首次配置的错误，普通重置不会重新构造失败的对象。
  fdb_error_t creationError_ = 0;     // written once by prepare(), published by tr_
  // 在原生对象尚未创建时记住预取意图，设置方须避开并发首次访问。
  bool prefetchReadVersion_ = false;  // applied by prepare() when still lazy
  // 并行操作可原子写入同一错误槽，后写入的错误会覆盖先前的码。
  std::atomic<fdb_error_t> errcode_;
  // 仅确认提交成功后才允许查询版本，提交和重置须与在途操作错开。
  bool commitSucceeded_ = false;
};

}  // namespace hf3fs::kv
