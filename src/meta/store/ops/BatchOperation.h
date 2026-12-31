#pragma once

#include <atomic>
#include <cassert>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Shards.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
namespace hf3fs::meta::server {

// 元数据服务按编号排队并负责调度批次。
class MetaOperator;

// 同一编号的请求共用一次批次执行，各自通过 Waiter 取结果，整批不写统一的幂等回执。
class BatchedOp : public Operation<Inode> {
 public:
  // 更新长度或携带写时间的同步可能已有响应，单独访问时间不查重。
  static bool mayHaveCachedResult(const SyncReq &req) { return req.updateLength || req.mtime; }
  // 无会话写关闭即使不更新长度也要检查是否已完成。
  static bool mayHaveCachedResult(const CloseReq &req) { return req.updateLength || req.mtime || req.sessionlessWrite; }

  // 请求协程持有等待对象，禁止搬动以保持批次借用的地址有效。
  template <typename Req, typename Rsp>
  struct Waiter : folly::NonCopyableNonMovable {
    // 保存原请求供多轮执行和最终能力适配使用。
    Req req;
    // 空表示尚无单项结论，创建的成功候选仍须等整批提交。
    std::optional<Result<Rsp>> result;
    // 首项等此信号启动整批，其余请求等它取回单项结果，超出容量时由入队方直接通知。
    folly::coro::Baton baton;
    // 跨重试保留本请求曾新建文件的事实以判定审计归属。
    bool attemptedCreation = false;  // Retained across retries, for creation audit only.
    // 本轮新建或恢复了本请求的创建时才记录创建事件。
    bool createdFile = false;        // This attempt created or recovered that creation.
    // 同步和关闭命中结果缓存时置位，创建则在目录项标识匹配且成功恢复后置位。
    bool replayed = false;           // Result recovered from an earlier execution.
    // Creates and opens: how many times this attempt had changed the returned
    // inode in memory when its copy was taken, see labelCreate().
    // 复制子文件快照时的修改次数用于识别随后被改动的响应。
    uint32_t copyChanges = 0;

    // 接管请求值使挂起期间仍可访问参数。
    Waiter(Req req)
        : req(std::move(req)) {}

    // 负责人执行完整批后、跟随者被唤醒后读取各自结果。
    Result<Rsp> getResult() {
      // 未填结果说明完成通知与写回顺序出现内部错误。
      XLOGF_IF(FATAL, !result.has_value(), "result not set");
      return *result;
    }

    // 仅明确的单项失败阻止后续处理，未填结果仍可参与。
    bool hasError() const { return result.has_value() && result->hasError(); }

    // 按请求类型合并单项结论和整批结果并通知请求协程。
    void finish(BatchedOp &op, const Result<Inode> &r);
  };

  // 绑定服务及排队键，创建请求以父目录编号为键。
  BatchedOp(MetaStore &meta, InodeId inodeId)
      : Operation(meta),
        inodeId_(inodeId) {}

  // 批次级统计共用此名称，单项由服务入口另计。
  std::string_view name() const override { return "batchedOp"; }

  // 批次统计采用首个用户，单项权限按各自用户检查。
  flat::Uid user() const override { return user_; }

  // 通过请求和响应类型选择队列，调用方保持等待对象存活。
  template <typename Req, typename Rsp>
  void add(Waiter<Req, Rsp> &waiter);

  // 同步请求只能并入对应文件的批次。
  template <>
  void add(Waiter<SyncReq, SyncRsp> &waiter) {
    // 编号不符会将长度提示用于其他文件，视为内部错误。
    XLOGF_IF(FATAL, waiter.req.inode != inodeId_, "{} != {}", waiter.req.inode, inodeId_);
    // 留待统一计算时间和长度。
    addReq(syncs_, waiter);
  }

  // 关闭请求按被关闭的对象排队。
  template <>
  void add(Waiter<CloseReq, CloseRsp> &waiter) {
    // 会话键依赖文件编号，禁止跨文件清理。
    XLOGF_IF(FATAL, waiter.req.inode != inodeId_, "{} != {}", waiter.req.inode, inodeId_);
    // 留待汇集待删除的会话。
    addReq(closes_, waiter);
  }

  // 批量改属性只接受直接指定的目标。
  template <>
  void add(Waiter<SetAttrReq, SetAttrRsp> &waiter) {
    // 带路径的请求还需解析，不能直接改批次对象。
    XLOGF_IF(FATAL, waiter.req.path != PathAt(inodeId_), "{} != {}", waiter.req.path, PathAt(inodeId_));
    // 保持入队顺序以便依次检查属性。
    addReq(setattrs_, waiter);
  }

  // 同一父目录的创建请求可在执行时再按名字分组。
  template <>
  void add(Waiter<CreateReq, CreateRsp> &waiter) {
    // 只允许本目录下的单个名字，避免跳过中间目录检查。
    XLOGF_IF(FATAL,
             (waiter.req.path.parent != inodeId_ || !waiter.req.path.path || waiter.req.path.path->has_parent_path()),
             "path {}, inodeId {}",
             waiter.req.path,
             inodeId_);
    // 保存创建和打开请求供同名组共享目录项。
    addReq(creates_, waiter);
  }

  // 在驱动提供的事务内准备变更，返回快照后由驱动提交。
  CoTryTask<Inode> run(IReadWriteTransaction &txn) override;

  // Called after acquiring the inode's batch slot, so queued retries see the previous batch's results.
  // Returns an inode only when every request was replayed and no transaction is needed.
  // 全部命中时直接完成整批，部分命中时保留各自的历史响应，只处理剩余请求。
  std::optional<Inode> replayCachedResults();

  // A pure DataSync batch can finish without the business transaction when a
  // validated local inode proves that its persisted fields would stay unchanged.
  // A lazy acknowledgement additionally confirms on a transaction from `engine`
  // that this server still owns the inode. A miss leaves length/replay state
  // untouched; failed validation may stop the fallback from refilling the cache.
  // 尝试用已验证的副本完成纯数据同步，空结果交还常规事务路径。
  CoTask<std::optional<Inode>> tryCachedDataSync(MetaCache &cache, kv::IKVEngine &engine);

  // 驱动在询问重试策略前调用，除已重放的同步和关闭外，单项成功和错误都会清空。
  void retry(const Status &error) override;

  // 最终成功或失败时逐项填写结果并通知等待者。
  void finish(const Result<Inode> &result) override;

  // 服务按四类请求总数限制下一批容量。
  size_t numReqs() const { return numReqs_; }

  // for test
  static CoTryTask<CreateRsp> create(MetaStore &store, IReadWriteTransaction &txn, CreateReq req) {
    Waiter<CreateReq, CreateRsp> waiter(req);
    BatchedOp op(store, req.path.parent);
    op.add(waiter);
    op.finish(co_await op.run(txn));
    co_return waiter.getResult();
  }

 private:
  // 调度方可用批次键查找并唤醒后继批次。
  friend class MetaOperator;

  // 容器只移动引用包装器，等待对象留在请求协程中。
  template <typename Req, typename Rsp>
  using WaiterRef = std::reference_wrapper<Waiter<Req, Rsp>>;

  // 服务在批次表分片锁内追加尚未开始执行的请求。
  void addReq(auto &reqs, auto &waiter) {
    // 只有首次入队决定批次使用的用户编号。
    if (numReqs_ == 0) {
      // 保存编号供共享的文件长度查询使用。
      user_ = waiter.req.user.uid;
    }
    // 登记引用以便直接写回响应。
    reqs.emplace_back(waiter);
    // 总数包含随后可能命中重放缓存的请求。
    numReqs_++;
  }

  // 依次应用通过检查的属性，返回是否需要写回目标。
  CoTryTask<bool> setAttr(IReadWriteTransaction &txn, Inode &inode);

  // Outcome of one attempt's sync/close requests.
  // 区分本轮文件变更、会话清理和仅用于响应的长度。
  struct SyncResult {
    // 记录时间、长度、标志或凭证是否需要写回。
    bool dirty = false;           // the inode changed
    // 有会话键要清除就允许一并提交 DataSync 时间，无需先证明该键仍存在。
    bool sessionRemoved = false;  // session keys are cleared even if the inode is unchanged
    // 暂存无会话写关闭的最新访问时间以便判断写入阈值。
    std::optional<UtcTime> sessionlessAtime;
    // A deferred DataSync acknowledges a length without changing the durable anchor.
    // It belongs in the response snapshot only, never in FDB.
    // 仅用于响应的带版本长度，空表示沿用持久化目标。
    std::optional<VersionedLength> ack;
  };

  // 汇总有效请求，决定长度后再撤销凭证并清理会话。
  CoTryTask<SyncResult> syncAndClose(IReadWriteTransaction &txn, Inode &inode);

  // Whether a sync/close commit must land before the next Distributor membership change, given
  // the inode as it will be stored and what this attempt read: its lazy EOF flag and truncateVer.
  // 根据读到的旧状态和拟写状态判断是否要与成员变更建立冲突。
  bool mustPrecedeMembershipChange(const Inode &inode, bool wasLazy, uint64_t truncateVer, bool sessionRemoved) const;

  // What one batch's sync/close requests say about the file length. Only requests
  // with updateLength take part; pure session cleanup and time-only events do not.
  // 把请求提供的长度、凭证和时间策略合并为一次决策的输入。
  struct LengthEvidence {
    // 至少一项要求确认长度时才走常规解析。
    bool update = false;
    // 仅恰好一次截断能使用单个截断完成提示。
    size_t truncates = 0;
    // 借用最近的截断请求，多次截断时不采信。
    const SyncReq *truncateReq = nullptr;
    // The truncate request echoes a valid credential, held since before its chunk removal.
    // 记录对应截断是否通过凭证或受信零令牌检查。
    bool truncateHoldsToken = false;
    // Merged growth hint of the non-truncate length requests, nullopt if any lacks one.
    // 初值零字节、版本零，任一非截断长度请求缺少提示时置空，后续合并也保持为空。
    std::optional<VersionedLength> hint = VersionedLength{0, 0};
    // Every length request is a DataSync that allows lazy EOF.
    // 任一长度请求都可否决延迟发布。
    bool deferrable = true;
    // Timestamps of a length change, see applyLength().
    // 已有写时间时不再用服务端时钟补记写入。
    bool writeTimed = false;
    // 普通增长保留已有修改时间的意图，截断除外。
    bool neutral = false;

    // 汇入同步策略并关联此次截断的凭证检查结果。
    void add(const SyncReq &req, bool holdsToken);
    // 要求更新长度的关闭会禁止延迟发布。
    void add(const CloseReq &req);
  };

  // Target of the length rules: the persisted length and representation, plus an
  // optional acknowledgement that is returned to the caller but not persisted.
  // 把文件持久化目标和客户端可见的确认值分开。
  struct LengthTarget {
    // 文件字节数及截断版本，延迟模式下长度用于定位尾块。
    VersionedLength length;
    // 为真表示精确末尾仍需从存储尾块解析。
    bool lazy = false;
    // 有值时在准备好持久化数据后替换响应长度。
    std::optional<VersionedLength> ack = std::nullopt;
  };

  // Picks the target by the sync length rules (see the .cc). It only decides;
  // transaction-retry state is confined to queryLength().
  // 按截断、普通增长和延迟发布规则选取目标，必要时查询存储。
  CoTryTask<LengthTarget> resolveLength(const Inode &inode, const LengthEvidence &ev);

  // tryCachedDataSync() for a batch known to hold nothing but DataSyncs.
  // 检查全部未重放的数据同步能否由同一缓存副本满足。
  CoTask<std::optional<Inode>> cachedDataSync(MetaCache &cache, kv::IKVEngine &engine);

  // 根据请求许可、提示、配置和布局判断能否推迟发布。
  bool canDeferLength(const Inode &inode, const LengthEvidence &ev, const std::optional<VersionedLength> &hinted) const;
  // What a deferrable batch does to a lazy anchor, without asking storage: the
  // anchor only moves when the hint leaves its chunk.
  // 跨尾块才移动锚点，同块增长只调整确认值。
  LengthTarget deferredTarget(const Inode &inode, const VersionedLength &hinted) const;

  // 应用长度与延迟标志并报告文件是否改变。
  bool applyLength(Inode &inode, const LengthTarget &target, const LengthEvidence &ev);

  // 合并经时钟偏差检查的读写时间并报告修改。
  bool applySyncTimes(Inode &inode, const SyncReq &req);

  // Validate a request and apply its non-optional timestamps.
  // 校验同步请求并立即处理权限和不可延迟的时间。
  Result<bool> sync(Inode &inode, const SyncReq &req);
  // 校验关闭请求并单独汇集可推迟的无会话访问时间。
  Result<bool> close(Inode &inode, const CloseReq &req, std::optional<UtcTime> &sessionlessAtime);

  // 不同名字组在一次事务尝试内共享硬链接目标。
  struct CreateContext;

  // 处理整个创建队列并报告父目录时间是否改变。
  CoTryTask<bool> create(IReadWriteTransaction &txn, Inode &inode);

  // 同名半开区间最多创建一个文件，单请求可省略共享上下文。
  CoTryTask<bool> create(IReadWriteTransaction &txn, const Inode &parent, CreateContext *context, auto begin, auto end);

  // 为新名字准备目录项、文件及可选写会话。
  CoTryTask<std::pair<Inode, DirEntry>> create(IReadWriteTransaction &txn, const Inode &parent, const CreateReq &req);

  // 顺序打开同名目标并集中写回组内修改。
  CoTryTask<void> openExists(IReadWriteTransaction &txn, Inode &inode, const DirEntry &entry, auto begin, auto end);

  // 打开已有文件或恢复创建，返回文件本身是否改变。
  CoTryTask<bool> openExists(IReadWriteTransaction &txn, Inode &inode, const CreateReq &req, bool replay);

  // Conditional-stat labels of a committed create/open reply. A copy equals the
  // committed inode when no change followed it in this attempt: one store
  // writes the last in-memory state. An inode the attempt did not write is the
  // value read at the attempt's read version.
  // 按需递增并返回该子文件本轮的修改次数。
  uint32_t changeInode(InodeId id, bool changed);
  // 分别给文件和目录项选择版本，过期快照不给标签。
  void labelCreate(const CreateReq &req, CreateRsp &rsp, uint32_t copyChanges);
  // Label of the batch inode a committed sync/close/setattr reply carries: the
  // commit version when the attempt stored exactly that inode, else 0. An
  // unwritten inode is not labeled: whether its in-memory copy still equals the
  // value read is not tracked.
  // 仅在本轮存入的值与返回值一致时尝试提供提交标签。
  uint64_t labelReturned(const Inode &inode);
  // The lengths a batch establishes without a full query, nullopt if it cannot: the
  // target of a verified truncate, and the ordinary hint rule max(length, hint). With
  // `probeTail` the truncate target additionally needs the tail of its own chunk.
  // 验证截断目标并指示是否还需探测对应尾块。
  std::optional<VersionedLength> getTruncateHint(const Inode &inode, const LengthEvidence &ev, bool &probeTail) const;
  // 旧版本提示超出当前长度时无法直接推断，返回空值。
  std::optional<VersionedLength> hintedLength(const Inode &inode, std::optional<VersionedLength> hint) const;

  // The length to store, by decreasing preference: the update a previous attempt
  // already committed, this batch's earlier storage observation, `known`, then
  // one storage query: the tail chunk of `probeAt` if given, else the full length.
  // 优先复用已提交结果或存储观测，证据不足时按字节位置查尾块或查全长。
  CoTryTask<VersionedLength> queryLength(const Inode &inode,
                                         std::optional<VersionedLength> known,
                                         bool truncate,
                                         std::optional<uint64_t> probeAt);

  // 重试读到上轮拟写的长度和截断版本时可沿用该目标，不能据此跳过整批其他操作。
  bool lengthUpdateVisible(const Inode &inode) const {
    // 目标异于原值才有辨识力，必须同时匹配长度和截断版本。
    return nextLength_ && nextLength_ != currLength_ && *nextLength_ == inode.asFile().getVersionedLength();
  }

  // requests
  // 同步、关闭和改属性使用目标编号，创建使用父目录编号。
  InodeId inodeId_;
  // 首个请求的用户编号在入队时确定。
  flat::Uid user_;  // use first uid
  // 按顺序持有直接改属性的请求引用。
  std::vector<WaiterRef<SetAttrReq, SetAttrRsp>> setattrs_;
  // 同步队列提供时间事件和长度提示。
  std::vector<WaiterRef<SyncReq, SyncRsp>> syncs_;
  // 关闭队列包含会话清理与无会话写结束事件。
  std::vector<WaiterRef<CloseReq, CloseRsp>> closes_;
  // 同一父目录下的请求稍后按名字分组。
  std::vector<WaiterRef<CreateReq, CreateRsp>> creates_;
  // 入队总数用于限流、全量重放判断和统计。
  size_t numReqs_ = 0;

  // Whether the last attempt wrote, so that optional DataSync times went with it.
  // Assigned by every successful run()/tryCachedDataSync(), read by finish().
  // 控制应答能否确认附带时间，纯缓存完成时为假。
  bool dataSyncTimesCommitted_ = false;
  // After a locked/unavailable cache lookup the fallback does not refill the
  // cache: a value read under a write in flight is about to be invalidated.
  // 校验遇到锁定或不可用时禁止事务回填可能即将失效的副本。
  bool admitCacheFill_ = true;

  // Labels for replies: the last attempt's transaction, alive until finish();
  // whether it stored the batch inode exactly as returned; for create/open, its
  // read version and the in-memory changes per inode.
  // 借用驱动事务直至完成回调，直接缓存应答无需事务标签。
  IReadWriteTransaction *txn_ = nullptr;
  // 只有写回批次对象且没有单独的长度确认值，labelReturned 才能采用提交版本。
  bool storedReturned_ = false;
  // 未写子文件或目录项可用的读版本，零表示无可用版本。
  uint64_t createReadVersion_ = 0;
  // 互斥保护子文件编号到修改次数的映射，各名字组共享且每轮清空。
  folly::Synchronized<std::map<InodeId, uint32_t>, std::mutex> inodeChanges_;

  // state
  // 成员版本界定长度观测可复用的范围。
  std::optional<kv::Versionstamp> versionstamp_;
  // 重试基准包含原始字节数和截断版本。
  std::optional<VersionedLength> currLength_;
  // Last attempted update, used for consistency checks and MaybeCommitted.
  // 最近拟存入的目标用于辨认结果不明的提交。
  std::optional<VersionedLength> nextLength_;
  // Only storage-query results (full or tail point query) are reused across
  // uncommitted transaction retries.
  // 跨轮复用尾块或全长查询结果，成员版本变化或出现目标以外的同版本增长时清空。
  std::optional<VersionedLength> queriedLength_;
  // The optional tail read of a last-writer session cleanup failed; retries skip it.
  // 可选尾块探测失败后，重试优先完成会话清理。
  bool closePublishFailed_ = false;
};

}  // namespace hf3fs::meta::server
