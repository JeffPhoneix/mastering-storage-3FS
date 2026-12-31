#include "BatchOperation.h"

#include <algorithm>
#include <atomic>
#include <boost/iterator/transform_iterator.hpp>
#include <cassert>
#include <fcntl.h>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/OptionalUtils.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "meta/components/Distributor.h"
#include "meta/components/GcManager.h"
#include "meta/event/Event.h"
#include "meta/store/ClientTime.h"
#include "meta/store/Inode.h"
#include "meta/store/Operation.h"
#include "meta/store/ops/CreateReplay.h"
#include "meta/store/ops/SetAttr.h"

// 只把事务类错误向上交给整批处理，其他失败留给调用点写入单项响应。
#define CO_RETURN_ON_TXN_ERROR(result)                                                           \
  do {                                                                                           \
    auto &&_r = result;                                                                          \
    if (_r.hasError() && StatusCode::typeOf(_r.error().code()) == StatusCodeType::Transaction) { \
      CO_RETURN_ERROR(_r);                                                                       \
    }                                                                                            \
  } while (0)

namespace hf3fs::meta::server {
namespace {
// 每批结束时按实际入队数采样，包括重放和单项失败。
monitor::CountRecorder batchCnt("meta_server.batch_op_size");

// 构造与服务入队前查重一致的键，使排队期间完成的请求也能命中。
template <typename Req>
ResultCache::Key resultCacheKey(const Req &req) {
  // 同步与关闭分开索引，防止跨方法误用响应。
  constexpr auto method = std::is_same_v<Req, SyncReq> ? ResultCache::Method::Sync : ResultCache::Method::Close;
  // 同时限定客户端、请求、目标和用户，避免只凭请求编号复用。
  return {req.client.uuid, req.uuid, method, req.inode, req.user.uid};
}

// Ordinary writes advance mtime and ctime independently. mtime ahead of ctime is only a hint,
// not proof of an explicit timestamp's origin, especially for legacy inode states. Recover only
// when the ctime-based candidate is strictly lower; otherwise still advance mtime for this write.
// 对一次写事件分别推进状态时间和修改时间，兼顾已有的未来修改时间。
bool applyWriteTime(Inode &inode, std::optional<UtcTime> sample) {
  // 没有写时间样本时不产生时间变更。
  if (!sample) {
    return false;
  }
  // 保存推进前的两个时间以判断修改时间是否原先领先。
  auto oldMtime = inode.mtime;
  auto oldCtime = inode.ctime;
  // 取样本与旧值加一微秒的较大者，到达上限时饱和。
  SetAttr::advanceAuto(inode.ctime, *sample);
  // 只有原修改时间领先且推进后的状态时间仍较小时才向下校正。
  if (oldMtime > oldCtime && inode.ctime < oldMtime) {
    // 用此次状态时间取代仍超前的修改时间。
    inode.mtime = inode.ctime;
  } else {
    // 其余情况从原修改时间独立推进，避免漏记这次写入。
    SetAttr::advanceAuto(inode.mtime, *sample);
  }
  // 有样本就按发生写事件报告，调用方据此决定写回。
  return true;
}
}  // namespace
// 与普通打开路径共用可写打开计数。
extern monitor::CountRecorder openWrite;

/** BatchedOp */
// 取得当前批次的执行权后，再查一次前序批次可能刚公布的响应。
std::optional<Inode> BatchedOp::replayCachedResults() {
  // 仅保留首个命中的快照作为整批完成值，各请求另有自己的快照。
  std::optional<Inode> last;
  // 命中数须与所有类型的入队总数比较。
  size_t replayed = 0;
  // 同步和关闭共用查重流程，响应类型由等待队列决定。
  auto replay = [&](auto &waiters) {
    // 这里只查先前公布的结果，同批尚未完成的相同请求不会互相命中。
    for (auto &ref : waiters) {
      // 直接修改请求协程持有的等待对象。
      auto &waiter = ref.get();
      // 从请求类型选择对应的响应结构。
      using Req = std::decay_t<decltype(waiter.req)>;
      // 跳过不会保存结果的请求，留给正常处理路径。
      if (!mayHaveCachedResult(waiter.req)) continue;
      // 默认时间已处理，命中后由缓存中的实际确认状态覆盖。
      bool timesCommitted = true;
      // 缓存在分片锁内检查有效期并复制结果，返回后不再持锁。
      if (auto cached = meta_.getResultCache().get(resultCacheKey(waiter.req), std::nullopt, &timesCommitted)) {
        // 关闭响应无需携带同步专用的时间确认位。
        using Rsp = std::conditional_t<std::is_same_v<Req, SyncReq>, SyncRsp, CloseRsp>;
        // 只在首次命中时复制一份，供全量重放时返回。
        if (!last) last = *cached;
        // 缓存只保存快照和时间确认位，重建响应时条件查询版本沿用默认值零。
        waiter.result = Rsp(std::move(*cached));
        // 同步须恢复原时间确认状态，避免客户端误清待提交时间。
        if constexpr (std::is_same_v<Req, SyncReq>) waiter.result.value()->timesCommitted = timesCommitted;
        // 后续执行、重试和完成阶段都要跳过已处理的副作用。
        waiter.replayed = true;
        // 每项命中只计一次，未查的属性和创建请求仍在分母中。
        ++replayed;
      }
    }
  };
  // 先恢复同步结果，减少后续长度合并的输入。
  replay(syncs_);
  // 再恢复关闭结果，避免重复撤销凭证或清理会话。
  replay(closes_);
  // 只有全量命中才向调度方提供直接完成值。
  return replayed == numReqs_ ? last : std::nullopt;
}

// 只为无需处理其他类型副作用的纯数据同步尝试本地应答。
CoTask<std::optional<Inode>> BatchedOp::tryCachedDataSync(MetaCache &cache, kv::IKVEngine &engine) {
  // 空同步队列或混有关闭、改属性、创建时均交给常规事务。
  if (syncs_.empty() || !closes_.empty() || !setattrs_.empty() || !creates_.empty()) co_return std::nullopt;
  // 即使请求已重放，也要满足整批都是数据同步的入口条件。
  for (const auto &ref : syncs_) {
    // 普通同步可能必须提交时间，不能走只确认长度的路径。
    if (!ref.get().req.dataSync) co_return std::nullopt;
  }
  // From here on the batch is nothing but DataSyncs. Its cached inode lookup
  // reports the answer as meta_cache.inode_access{instance=data_sync}.
  // 通过类型筛选后再访问缓存并统计本次数据同步查找。
  co_return co_await cachedDataSync(cache, engine);
}

// 验证缓存副本能否在不写持久化字段的前提下满足所有剩余请求。
CoTask<std::optional<Inode>> BatchedOp::cachedDataSync(MetaCache &cache, kv::IKVEngine &engine) {
  // 从零字节下界开始合并，任一未重放的请求缺少提示就要回到事务路径。
  LengthEvidence ev;
  // 逐项检查实际还需执行的数据同步。
  for (const auto &ref : syncs_) {
    const auto &waiter = ref.get();
    // 已有历史确认的请求不再影响当前长度。
    if (waiter.replayed) continue;
    // 参数不合法时交由事务路径生成具体单项错误。
    if (!waiter.req.valid()) co_return std::nullopt;
    // 合法数据同步不含截断，无需验证独占写令牌。
    ev.add(waiter.req, false);
  }

  // 暂存超过锚点的确认值，须等缓存验证通过才能使用。
  std::optional<VersionedLength> ack;
  // Created only when the ownership check or a sampled audit needs it; both
  // then share one transaction and read version.
  // 此协程持有按需创建的事务，供归属检查和抽样核对共用。
  std::unique_ptr<kv::IReadWriteTransaction> txn;
  // 向缓存提供延迟取得事务的回调，普通命中可省去创建开销。
  auto transaction = [&]() -> kv::IReadWriteTransaction & {
    // 首次需要时才分配，后续读取沿用相同事务视图。
    if (!txn) txn = engine.createReadWriteTransaction();
    return *txn;
  };
  // 先对候选副本运行判定，再由缓存目录验证其是否仍有效。
  auto cached = co_await cache.tryInode(
      transaction,
      inodeId_,
      // 回调只能筛掉不可用副本，不能把未经验证的值直接返回客户端。
      [&](const Inode &cached) -> CoTask<bool> {
        // 长度确认要求普通文件，其他对象交回常规校验。
        if (!cached.isFile()) co_return false;
        // 用候选文件的字节数和截断版本逐项检查提示。
        const auto current = cached.asFile().getVersionedLength();
        // 合并提示可能遮住单项异常，因此仍要逐个校验。
        for (const auto &ref : syncs_) {
          const auto &waiter = ref.get();
          // 重放项的快照已经确定，无需按当前副本再判断。
          if (waiter.replayed) continue;
          const auto &req = waiter.req;
          // These checks run on an unvalidated value: reject the candidate quietly
          // and let the transaction path report any actual request error.
          // 客户端不支持文件特性或提示版本超前时，先放弃候选副本。
          if (!req.checkInodeFeatures(cached) ||
              (req.lengthHint && req.lengthHint->truncateVer > current.truncateVer)) {
            // 由事务重新读到的状态决定是否真的报错。
            co_return false;
          }
        }
        // 判断合并后的写入下界能否直接与当前长度比较。
        const auto hinted = hintedLength(cached, ev.hint);
        // 不能用这份副本推断时回到事务路径，按重新读到的版本判断是否需要查存储。
        if (!hinted) co_return false;
        // 精确长度模式只能确认已覆盖的写入，增长需要更新元数据。
        if (!cached.hasLazyEof()) co_return *hinted == current;
        // 延迟模式若不能继续保留锚点，就必须发布精确长度。
        if (!canDeferLength(cached, ev, hinted)) co_return false;
        // 模拟延迟更新，区分只需确认的增长和需要移动锚点的增长。
        const auto target = deferredTarget(cached, *hinted);
        // 跨块移动锚点需要持久化，缓存路径无法完成。
        if (target.length != current) co_return false;
        // A covered length is committed state: whichever server owns the inode,
        // the directory validates this copy as the last committed one, and
        // nothing is written. Acknowledging no more than the anchor is that too.
        // 只确认锚点已有长度时，验证副本即可，无需依赖本机串行顺序。
        if (target.ack == current) co_return true;
        // A lazy acknowledgement is a promise instead. It holds because the owner
        // runs the inode's batches one at a time, so whoever publishes the EOF
        // reads the chunk's tail after this request. A server that lost the inode
        // without noticing cannot rely on that order: the new owner may already
        // have read the tail. Confirm ownership at a version read after the
        // request arrived, as the transaction path does, and before the copy is
        // validated: a commit preceding that version is then published or still
        // locked at the directory, while one made between a validation and a
        // later confirmation would go unseen.
        // 超出锚点的确认依赖本机仍有权串行执行该文件的批次。
        ack = target.ack;
        // 在目录验证前按事务读版本确认归属，避免漏掉换主期间的发布。
        auto owner = co_await distributor().checkOnServer(transaction(), inodeId_);
        // 检查报错和归属其他节点都会放弃这次缓存尝试。
        co_return owner && owner->first;
      },
      // 按首个同步用户统计此次缓存访问。
      MetaCache::Access{MetaCache::Caller::DataSync, syncs_.front().get().req.user.uid});
  // 保留目录校验给出的回填许可，供事务回退时使用。
  admitCacheFill_ = cached.admit;
  // 此处拿到解包后的独立副本，可以单独改写响应。
  auto &inode = cached.inode;
  // 未命中时舍弃回调暂存的确认值，不污染重试状态。
  if (!inode) co_return std::nullopt;

  // The acknowledgement is not the persisted anchor. Change only this response
  // copy; neither the cached value nor retry state may acquire it.
  // 只替换返回副本的长度，缓存仍保留持久化锚点。
  if (ack) inode->asFile().setVersionedLength(*ack);
  // 未发生事务写入，不能向携带时间的请求确认时间已提交。
  dataSyncTimesCommitted_ = false;
  // 移交响应副本，由调度方复查截止时间和只读状态。
  co_return std::move(inode);
}

// 执行一轮批次事务，依次合并同步关闭、改属性和创建的影响。
CoTryTask<Inode> BatchedOp::run(IReadWriteTransaction &txn) {
  // 缓存目录锁定或不可用时，避免把并发写入即将淘汰的值填回。
  if (!admitCacheFill_) txn.disableCacheFill();
  // 借用本轮事务供提交后的完成回调读取版本标签。
  txn_ = &txn;
  // 清除上轮写回标志，避免失败重试沿用旧判断。
  storedReturned_ = false;
  // Only the length path of sync/close relies on the owner running the inode's batches one at a
  // time: storage observations reused across retries and lazy EOF promises are invisible to FDB.
  // Create and setattr are guarded by the conflict ranges of what they write; for them routing
  // only coalesces requests. Ownership is confirmed at this attempt's read version without a
  // conflict range; only the commits that must not outlive the membership are fenced, see
  // mustPrecedeMembershipChange().
  // 没有同步或关闭时无需记录归属版本。
  std::optional<kv::Versionstamp> versionstamp;
  // 即使同批还包含其他操作，同步和关闭仍要求按文件归属执行。
  if (!syncs_.empty() || !closes_.empty()) {
    // 快照读成员版本只确认本轮读版本上的归属，需要约束提交顺序时再调用 fence。
    auto dist = co_await distributor().checkOnServer(txn, inodeId_);
    // 读版本落后等错误交给外层驱动决定是否重试。
    CO_RETURN_ON_ERROR(dist);
    // 失去归属后本机排队已无法约束新负责节点。
    if (!dist->first) {
      XLOGF(INFO, "inode {} not on current server, need retry", inodeId_);
      // 返回忙让请求重新路由，停止使用本机长度观测。
      co_return makeError(MetaCode::kBusy, "inode not on server, retry");
    }
    // 保存本轮成员版本，稍后判断旧观测是否仍可使用。
    versionstamp = dist->second;
  }

  // 先快照读取目标并把缺失转换成元数据错误，写回前再补读冲突。
  auto inode = (co_await Inode::snapshotLoad(txn, inodeId_)).then(checkMetaFound<Inode>);
  // 缺少批次目标时所有依赖它的操作都无法继续。
  CO_RETURN_ON_ERROR(inode);
  // What decides whether the commit is fenced, see mustPrecedeMembershipChange().
  // 保留修改前的延迟标志，用于识别开启或发布动作。
  const bool wasLazy = inode->hasLazyEof();
  // 记录原截断版本，非文件没有需要比较的截断状态。
  const uint64_t truncateVer = inode->isFile() ? inode->asFile().truncateVer : 0;

  // State reused across retries assumes that, within one membership version, only this server's
  // batches change the length. A previous owner's unfenced commit may still land late (see
  // mustPrecedeMembershipChange()), but it only grows the length at the same truncateVer:
  // recompute from the inode then. Any other change is a bug.
  // 只有受归属约束的文件才维护跨轮长度状态。
  if (versionstamp && inode->isFile()) {
    // 同时比较字节数和截断版本，长度相等也可能已发生截断。
    const auto current = inode->asFile().getVersionedLength();
    // 首次执行或成员版本变化时重新建立基准。
    if (versionstamp != versionstamp_) {
      // 以本轮文件快照作为后续重试的起点。
      currLength_ = current;
      // 旧归属下的目标不能作为本轮已提交的证据。
      nextLength_ = std::nullopt;
      // 旧负责节点的存储观测也不能跨成员版本复用。
      queriedLength_ = std::nullopt;
      // 将新基准绑定到本轮成员版本。
      versionstamp_ = versionstamp;
    // 既非起点也非上轮目标时，需区分同版本增长与意外变化。
    } else if (currLength_ != current && nextLength_ != current) {
      // 同一归属期间无法解释截断版本变化或文件缩短。
      if (current.truncateVer != currLength_->truncateVer || current.length < currLength_->length) {
        XLOGF(DFATAL, "file {} length updated during operation, {} -> {}", inodeId_, *currLength_, current);
        // 停止本批推断并返回忙，防止复用不再可靠的长度。
        co_return makeError(MetaCode::kBusy, "length updated during operation, retry");
      }
      XLOGF(WARN, "file {} grew during operation, {} -> {}, recompute", inodeId_, *currLength_, current);
      // 同版本增长可能来自旧负责节点的迟到提交，改用较大基准。
      currLength_ = current;
      // 旧目标已经不能用于判定本次提交是否可见。
      nextLength_ = std::nullopt;
      // 丢弃可能低估当前长度的存储观测，下一步重新计算。
      queriedLength_ = std::nullopt;
    }
  }

  // 没有同步和关闭时默认既不写文件也不删会话。
  SyncResult synced;
  // 两类请求共用一次长度决策，纯时间更新可以不查长度。
  if (!syncs_.empty() || !closes_.empty()) {
    // 先完成会话判断和长度选择，再允许属性请求覆盖时间。
    auto result = co_await syncAndClose(txn, *inode);
    // 必需的存储查询或会话操作失败会中止本轮。
    CO_RETURN_ON_ERROR(result);
    // 保留会话清理、可选访问时间和仅响应可见的长度。
    synced = *result;
  }
  // 文件是否需写回与会话键是否删除分开累计。
  auto dirty = synced.dirty;
  // A sessionless close may write atime alone once its sample is old enough relative to
  // the stored atime. Younger samples can ride an inode write elsewhere in this batch.
  // 无会话访问样本比已有时间新到阈值时，可单独触发文件写入。
  if (synced.sessionlessAtime && *synced.sessionlessAtime - inode->atime >= config().atime().relatime_threshold()) {
    // 只接受更晚的访问时间，避免回退或无效写入。
    dirty |= SetAttr::updateAtime(inode->atime, synced.sessionlessAtime);
  }
  // Stage optional timestamps before setattr so explicit utimens still wins.
  // They must not themselves turn a read-only length confirmation into a write.
  // 在试用可选时间前保存三个字段，便于无其他写入时一起恢复。
  const auto atime = inode->atime;
  const auto mtime = inode->mtime;
  const auto ctime = inode->ctime;
  // 暂存时间变更，不能单靠它把长度确认变成写事务。
  bool optionalTimesDirty = false;
  // 按同步队列顺序应用可能随其他写入提交的时间。
  for (auto &ref : syncs_) {
    const auto &waiter = ref.get();
    // 跳过已重放、已拒绝和已处理必选时间的普通同步。
    if (!waiter.replayed && !waiter.hasError() && waiter.req.dataSync) {
      // 先在内存试用样本，最终是否保留取决于其他写入。
      optionalTimesDirty |= applySyncTimes(*inode, waiter.req);
    }
  }
  // 显式属性修改排在自动时间之后以保留调用者指定的值。
  if (!setattrs_.empty()) {
    // 在同一份内存对象上校验和应用各项属性。
    auto result = co_await setAttr(txn, *inode);
    // 目录项同步等整批错误不能当作单项拒绝忽略。
    CO_RETURN_ON_ERROR(result);
    // 把实际属性变化纳入文件写回决定。
    dirty |= *result;
  }
  // 创建路径把当前批次对象解释为父目录。
  if (!creates_.empty()) {
    // 使用已应用属性的父目录检查并执行创建。
    auto result = co_await create(txn, *inode);
    // 名字组返回的整体失败阻止本轮提交。
    CO_RETURN_ON_ERROR(result);
    // 此处只累加父目录变化，子文件由创建路径自行写入。
    dirty |= *result;
  }

  // 已需写批次对象或清理会话时，可选时间才随本轮提交。
  dataSyncTimesCommitted_ = dirty || synced.sessionRemoved;
  // 有其他写入需求时保留试用的时间。
  if (dataSyncTimesCommitted_) {
    // 即使原本只删会话，时间实际改变时也要写回文件。
    dirty |= optionalTimesDirty;
  } else {
    // 没有附带写入机会，恢复访问、修改和状态时间以免误报。
    inode->atime = atime;
    inode->mtime = mtime;
    inode->ctime = ctime;
  }
  // 仅在批次对象确需持久化时补冲突并写入。
  if (dirty) {
    // Explicit utimens takes precedence even if its requested atime precedes the sample.
    // 未达阈值的访问样本可搭载写入，但成功的显式访问时间优先。
    if (synced.sessionlessAtime && std::none_of(setattrs_.begin(), setattrs_.end(), [](const auto &ref) {
          // 只认已通过检查且明确指定访问时间的属性请求。
          return !ref.get().hasError() && ref.get().req.atime.has_value();
        })) {
      // 采用较新样本，不额外推进状态时间。
      SetAttr::updateAtime(inode->atime, synced.sessionlessAtime);
    }
    // NOTE: add inode into read conlict set
    // 为快照读取的键补读冲突，防止覆盖并发提交的修改。
    CO_RETURN_ON_ERROR(co_await inode->addIntoReadConflict(txn));
    // 将当前持久化表示放入事务，尚未替换为仅响应可见的长度。
    CO_RETURN_ON_ERROR(co_await inode->store(txn));
  }
  // 只有涉及归属且可能破坏换主顺序的提交才需额外冲突保护。
  if (versionstamp && mustPrecedeMembershipChange(*inode, wasLazy, truncateVer, synced.sessionRemoved)) {
    // 把成员版本键加入读冲突集，成员先变更会使本次提交冲突。
    CO_RETURN_ON_ERROR(co_await Distributor::fence(txn));
  }

  // An acknowledged length is returned but not persisted.
  // 只要另有确认长度就不给提交标签，即使跨块后新锚点恰好等于确认长度。
  storedReturned_ = dirty && !synced.ack;
  // 写入准备结束后才替换长度，防止把临时确认值当作锚点存储。
  if (synced.ack) inode->asFile().setVersionedLength(*synced.ack);
  // 返回批次快照，事务驱动仍需提交后才能分发成功响应。
  co_return *inode;
}

// A previous owner's commit may land after the membership changed, while the new owner already
// runs the inode's batches. Most commits may: the conflict ranges of what they write order them,
// and the new owner's retries recompute from the inode (see run()). These must not, since what
// they would invalidate leaves no write to conflict with:
// - Clearing lazy EOF publishes a tail read, and the new owner may meanwhile acknowledge, without
//   writing, an EOF that read missed.
// - Setting lazy EOF, or removing a write session where lazy EOF is possible: the last writer's
//   close sees the sessions in a snapshot and publishes only if none remains, so either landing
//   late could leave a lazy anchor without writers. This server's lazy_eof stands in for the new
//   owner's, which leaves that gap open while their values differ (see Config::lazy_eof).
// - An advanced truncateVer could be taken by the new owner's retry for its own uncertain commit
//   (lengthUpdateVisible), which then skips a version.
// 判断本次变更若迟于换主提交，是否会破坏新负责节点的长度判断。
bool BatchedOp::mustPrecedeMembershipChange(const Inode &inode,
                                            bool wasLazy,
                                            uint64_t truncateVer,
                                            bool sessionRemoved) const {
  // 开启或清除延迟标志都会影响新节点对尾块的解释。
  if (inode.hasLazyEof() != wasLazy) return true;
  // 若旧文件未标记延迟且仅新节点开启延迟，迟到的会话删除仍可能让新节点漏判最后写者。
  if (sessionRemoved && (wasLazy || config().lazy_eof())) return true;
  // 版本推进若跨越换主，可能被新节点误认成自己的不确定提交。
  return inode.isFile() && inode.asFile().truncateVer != truncateVer;
}

/** Sync and close.
 *
 * Every batch first merges its sync/close requests into LengthEvidence, then
 * resolveLength() picks the target with these rules (cheapest first):
 *
 *   truncate     : a verified truncate proof, otherwise a full storage query.
 *                  The target of a credential holder is trusted; it clears lazy EOF.
 *                  Against a lazy anchor a target past the anchor's chunk is trusted,
 *                  and one inside it reads that chunk's tail.
 *   not lazy     : the ordinary hint rule, max(length, hint) at the current
 *                  truncateVer, otherwise a full query. A batch of DataSyncs
 *                  allowing it, with a usable hint, may turn a length increase
 *                  into a lazy anchor.
 *   lazy, defer  : such a batch never queries storage. The anchor only moves
 *                  when the hint leaves its chunk; the acknowledged length
 *                  max(anchor, hint) is returned but not persisted.
 *   lazy, other  : publish the exact EOF and clear lazy. With a hint, one point
 *                  read of the tail chunk of max(anchor, hint), never a full query;
 *                  without a hint the full length is queried.
 *
 * A lazy anchor does not outlive its writers: a batch closing the last write session
 * publishes the EOF, from the anchor chunk's tail if no request supplies a length.
 * For pure session cleanup that read is optional, since cleanup must not depend on
 * storage.
 *
 * The inode is written only if something persistent changed (times, length,
 * lazy flag, revoked credential) or a session is removed.
 */
// 把一项有效同步的写时间、长度策略和截断证据合入批次。
void BatchedOp::LengthEvidence::add(const SyncReq &req, bool holdsToken) {
  // 即使不更新长度，已有写时间也能避免稍后重复补记。
  writeTimed |= req.mtime.has_value();
  // 纯时间事件不参与截断计数或长度提示合并。
  if (!req.updateLength) return;
  // 标明本批必须完成长度解析。
  update = true;
  // 任一中性时间请求都要求普通增长保留修改时间。
  neutral |= req.timeNeutral;
  // 所有长度请求都必须允许延迟，后续请求无法恢复被否决的资格。
  deferrable &= req.dataSync && req.allowLazyEof;
  // 截断可能缩短文件，需要单独收集完成证明。
  if (req.truncated) {
    // 多个截断无法由单个目标解释，计数用于拒绝这种推断。
    ++truncates;
    // 借用等待对象中的请求以便稍后核验目标版本。
    truncateReq = &req;
    // 资格检查结果必须与同一次截断对应。
    truncateHoldsToken = holdsToken;
  } else {
    // 普通提示取最大字节数，同长取较新版本，任一缺失则整体失效。
    hint = VersionedLength::mergeHint(hint, req.lengthHint);
  }
}

// 将关闭携带的写入信息纳入与同步相同的长度决策。
void BatchedOp::LengthEvidence::add(const CloseReq &req) {
  // 先计入写时间，避免其他请求改变长度时再补一次。
  writeTimed |= req.mtime.has_value();
  // 纯会话清理不直接否决同批数据同步的延迟资格。
  if (!req.updateLength) return;
  // 关闭也可独立要求发布长度。
  update = true;
  // 合并保留已有修改时间的意图。
  neutral |= req.timeNeutral;
  // 要求确认长度的关闭不能只留下延迟锚点。
  deferrable = false;
  // 合并关闭前的写入下界，缺失时须放弃普通提示推断。
  hint = VersionedLength::mergeHint(hint, req.lengthHint);
}

// 先在会话仍完整时校验证据，再决定长度、删除会话并更新文件。
CoTryTask<BatchedOp::SyncResult> BatchedOp::syncAndClose(IReadWriteTransaction &txn, Inode &inode) {
  // A request holds the sole-writer credential if it echoes the current token and
  // the only write session belongs to its client. Every grant is fresh and any other
  // writable open revokes it, so that session is the one it was granted to; pruning
  // leaves the token but fails this check. Read before this batch removes sessions.
  // Only a truncate uses the credential for now, so only a truncate reads the sessions.
  // 仅普通文件可能保存独占写凭证。
  const auto token = inode.isFile() ? inode.asFile().exclusiveWriteToken : std::nullopt;
  // 空值表示尚未证明存在唯一写会话。
  std::optional<FileSession> onlyWriter;
  // 仅在启用截断提示且存在匹配凭证的截断时读取会话表。
  if (token && config().otrunc_completion_hint() && std::any_of(syncs_.begin(), syncs_.end(), [&](auto &w) {
        // 普通同步即使带相同令牌也不会触发此查询。
        return w.get().req.truncated && w.get().req.exclusiveWriteToken == token;
      })) {
    // 非快照读取至多两个会话，恰有一个时才返回该写者。
    auto loaded = co_await FileSession::onlyWriter(txn, inode.id);
    // 会话读取失败不能当作没有其他写者。
    CO_RETURN_ON_ERROR(loaded);
    // 保留删除会话前的唯一写者供逐项核验。
    onlyWriter = std::move(*loaded);
  }
  // 区分显式受信的零令牌和服务端实际签发的凭证。
  const auto holdsToken = [&](const SyncReq &req) {
    // The zero UUID is the caller's own, unverified claim to be the only writer. Only
    // a user who could open the file for writing can make it, as a credential's holder did.
    // 零令牌只是调用方声明，需要额外授权。
    if (req.exclusiveWriteToken == Uuid::zero()) {
      // 必须配置允许、文件可变且用户拥有写权限才信任该声明。
      return config().trust_zero_write_token() && !(inode.acl.iflags & FS_IMMUTABLE_FL) &&
             inode.acl.checkPermission(req.user, AccessType::WRITE).hasValue();
    }
    // 正常令牌还须对应唯一写会话所属客户端，防止沿用已清理的授权。
    return onlyWriter && req.exclusiveWriteToken == token && req.client == onlyWriter->clientId;
  };

  // 1. Validate and merge. Non-optional times are applied here.
  // 本轮的文件写入、会话删除和应答状态从空开始累计。
  SyncResult out;
  // 只让通过检查且尚未重放的请求影响长度。
  LengthEvidence ev;
  // 暂存待删会话，最后写者判断完成前不改会话表。
  std::vector<FileSession> sessions;
  // 逐项处理同步，单项校验失败不阻断其他请求。
  for (auto &waiter : syncs_) {
    // 已有历史确认的同步不得再次推进时间或截断版本。
    if (waiter.get().replayed) continue;
    const auto &req = waiter.get().req;
    // 校验文件及提示，并立即应用不可延迟的修改。
    auto result = sync(inode, req);
    // 单项失败只写入对应等待对象。
    if (result.hasError()) {
      // 保留原错误供完成阶段直接返回。
      waiter.get().result = makeError(std::move(result.error()));
      // 拒绝项不能贡献长度证据。
      continue;
    }
    // 累加权限或必选时间的写回需求。
    out.dirty |= *result;
    // 合并长度时同时保存此请求的独占写资格。
    ev.add(req, holdsToken(req));
  }
  // 关闭与同步共享同一份文件状态和长度证据。
  for (auto &waiter : closes_) {
    // 已完成的关闭不能重复清理会话或撤销新凭证。
    if (waiter.get().replayed) continue;
    const auto &req = waiter.get().req;
    // 校验关闭并单独收集可推迟的无会话访问时间。
    auto result = close(inode, req, out.sessionlessAtime);
    // 关闭被拒绝时不得继续收集该会话。
    if (result.hasError()) {
      // 将错误隔离在本请求的响应中。
      waiter.get().result = makeError(std::move(result.error()));
      // 跳过失败请求的长度与清理步骤。
      continue;
    }
    // 保留关闭产生的必选时间变更。
    out.dirty |= *result;
    // 汇入关闭的长度下界和发布要求。
    ev.add(req);
    // 仅有实际会话编号时才构造待删的文件会话键。
    if (req.session) sessions.push_back(FileSession::create(inode.id, *req.session));
  }
  // 逐项校验后仍要求更新非文件长度说明内部约束被破坏。
  if (ev.update && !inode.isFile()) {
    XLOGF(DFATAL, "{} updateLength but not file, shouldn't happen", inode);
    // 返回整批错误，避免按文件解释其他类型的数据。
    co_return makeError(MetaCode::kFoundBug, "updateLength but not file");
  }

  // Publishing is valid with any number of writers, so a snapshot read suffices: a
  // racing open at worst sees its file published once more than necessary.
  // 默认不能认定所有写者都已关闭。
  bool lastWriterCloses = false;
  // A DataSync in this batch can activate lazy EOF before these sessions disappear.
  // 有待删会话且已有或可能启用延迟末尾时才需检查剩余写者。
  if (!sessions.empty() && (inode.hasLazyEof() || (ev.update && ev.deferrable))) {
    // 快照最多多读一个会话，超过待删数即可证明仍有写者。
    auto open = co_await FileSession::list(txn, inode.id, true /* snapshot */, sessions.size() + 1);
    // 读取失败无法可靠判定是否必须发布末尾。
    CO_RETURN_ON_ERROR(open);
    // 查到的每个写会话都要在关闭集合中，未查到写会话时也按最后写者处理。
    lastWriterCloses = std::all_of(open->begin(), open->end(), [&](const FileSession &writer) {
      // 按会话逐一匹配，避免重复关闭同一会话掩盖其他写者。
      return std::any_of(sessions.begin(), sessions.end(), [&](const FileSession &closing) {
        // 文件编号相同，只需比较会话标识。
        return closing.sessionId == writer.sessionId;
      });
    });
  }

  // 2. Resolve the length.
  // 没有长度要求且无需主动发布时保持目标为空。
  std::optional<LengthTarget> target;
  // 显式要求更新长度时，解析失败不能降级为仅清理会话。
  if (ev.update) {
    // 写者全部退出后不能依赖后续写者继续维护锚点。
    if (lastWriterCloses) ev.deferrable = false;
    // 根据合并证据选择提示、尾块探测或完整查询。
    auto resolved = co_await resolveLength(inode, ev);
    // 必需查询失败时中止本轮，尚未删除会话。
    CO_RETURN_ON_ERROR(resolved);
    // 保存解析目标，等会话处理后再统一修改文件。
    target = std::move(*resolved);
  // 仅清理最后写者时尽力发布，之前探测失败则不再消耗重试时间。
  } else if (lastWriterCloses && !closePublishFailed_) {
    // Every acknowledged EOF lies in the anchor's chunk, so its tail is the EOF. Leave
    // half of the operation's time for cleanup. RequestInfo does not interrupt an
    // in-flight storage RPC, so this is not a hard deadline for the transaction.
    // 所有已确认但未发布的末尾均在锚点对应的块中。
    const auto anchor = inode.asFile().getVersionedLength();
    // 事务重试已有存储观测时省去重复探测。
    if (!queriedLength_) {
      // 点查取得名额后按配置超时的一半计时，排队另计，也不会中断在途请求。
      auto tail = co_await fileHelper().queryTailLength(flat::UserInfo(user_),
                                                        inode,
                                                        anchor.length,
                                                        config().operation_timeout() * 0.5);
      // 查询成功但没有更长尾部时依然可以使用锚点。
      if (tail) {
        // 保留原截断版本，此次清理不代表新截断。
        queriedLength_ = VersionedLength{tail->value_or(anchor.length), anchor.truncateVer};
      } else {
        XLOGF(WARN, "{} stays lazy after its last writer closed: {}", inode.id, tail.error());
        // 标记本批后续重试跳过可选探测，允许继续删除会话。
        closePublishFailed_ = true;
      }
    }
    // 只有取得可靠结果时才清除延迟状态。
    if (queriedLength_) {
      // 将可见尾部作为精确长度，不再仅保存下界。
      target = LengthTarget{*queriedLength_, false};
      // The DataSyncs that acknowledged this length carried its write times.
      // 此处发布已有写入，不用关闭时钟覆盖原修改时间。
      ev.neutral = true;
    }
  }

  // 3. Remove closed sessions. Any session close revokes the credential; a delayed
  //    close of an older session may revoke a newer grant, which only costs queries.
  // 有会话关闭就保守撤销凭证，迟到的关闭也可能使新凭证失效。
  if (!sessions.empty()) {
    // 清空令牌，仅在原先存在令牌时增加文件写入需求。
    out.dirty |= std::exchange(inode.asFile().exclusiveWriteToken, std::nullopt).has_value();
    // 单独标记会话键写入，允许附带提交数据同步时间。
    out.sessionRemoved = true;
  }
  // 逐个清理已通过校验的会话，同批共用事务。
  for (auto &session : sessions) {
    // 按文件和会话编号清键，失败时不提交部分删除。
    CO_RETURN_ON_ERROR(co_await session.remove(txn));
  }

  // 4. Apply the target.
  // 无长度目标时保留原文件长度和延迟标志。
  if (target) {
    // 将长度、标志及关联时间变化并入写回判断。
    out.dirty |= applyLength(inode, *target, ev);
    // 另存客户端可见的确认值，避免混入持久化数据。
    out.ack = target->ack;
  }
  // 把本轮处理结果交回主流程决定最终写入。
  co_return out;
}

// 按截断优先、普通增长和延迟末尾三种情况确定长度目标。
CoTryTask<BatchedOp::LengthTarget> BatchedOp::resolveLength(const Inode &inode, const LengthEvidence &ev) {
  // 取文件布局及标志供后续分支选择。
  const auto &file = inode.asFile();
  // 保存当前长度和版本，判断是否发生同版本增长。
  const auto current = file.getVersionedLength();

  // 有截断时普通写入下界无法证明最终文件大小。
  if (ev.truncates) {
    // Ordinary write hints cannot prove the post-truncate length.
    // 默认不做单块探测，只有特定延迟截断会开启。
    bool probeTail = false;
    // 检查截断证明是否覆盖同批其他写入。
    const auto proved = getTruncateHint(inode, ev, probeTail);
    // 需探测时用证明定位尾块，否则直接使用证明或在缺失时查全长。
    auto length = probeTail ? co_await queryLength(inode, std::nullopt, true, proved->length)
                            : co_await queryLength(inode, proved, true, std::nullopt);
    // 截断后的长度无法确认时不能继续更新版本。
    CO_RETURN_ON_ERROR(length);
    // 截断完成后使用精确长度并清除延迟标志。
    co_return LengthTarget{*length, false};
  }

  // 非截断路径先尝试用增长下界推断长度。
  const auto hinted = hintedLength(inode, ev.hint);
  // A lazy anchor may only be kept or set on the primary layout, and only with a usable
  // hint: without one the length has to be queried anyway. It needs no sole writer:
  // every hint is a lower bound of written data, whoever sends it.
  // 结合本批许可与当前布局决定是否可以推迟精确发布。
  const bool deferrable = canDeferLength(inode, ev, hinted);

  // 当前长度精确时无需为已有锚点补查尾部。
  if (!file.hasLazyEof()) {
    // 优先采用可用提示，没有提示时查询存储全长。
    auto length = co_await queryLength(inode, hinted, false, std::nullopt);
    // 未拿到可信长度就不能开启延迟模式。
    CO_RETURN_ON_ERROR(length);
    // 只有同一截断版本内的实际增长才允许首次设置锚点。
    const bool activate = deferrable && length->truncateVer == current.truncateVer && length->length > current.length;
    // 首次开启时本轮确认长度也作为持久化锚点。
    co_return LengthTarget{*length, activate};
  }

  // 已有锚点且允许延迟时无需访问存储。
  if (deferrable) co_return deferredTarget(inode, *hinted);
  // Any EOF acknowledged without a write lies in the anchor's chunk, and the
  // hinted length's chunk is at least as far. Its tail therefore covers all of them.
  // 必须发布时，有提示只探测其尾块，缺少提示则查全长。
  auto length = co_await queryLength(inode, std::nullopt, false, hinted ? std::optional(hinted->length) : std::nullopt);
  // 必需的发布失败不能继续沿用旧锚点应答成功。
  CO_RETURN_ON_ERROR(length);
  // 将解析出的末尾标为精确值。
  co_return LengthTarget{*length, false};
}

// 判断当前文件能否仅靠主布局尾块保存尚未发布的增长。
bool BatchedOp::canDeferLength(const Inode &inode,
                               const LengthEvidence &ev,
                               const std::optional<VersionedLength> &hinted) const {
  // 取布局状态以排除迁移或遗留副本。
  const auto &file = inode.asFile();
  // 请求与服务均须许可且提示可用，同时不能有次布局。
  return ev.deferrable && hinted && config().lazy_eof() && !file.secondaryLayout &&
         // 次布局状态须无效，块大小非零才能计算尾块下标。
         file.secondaryLayoutStatus == SecondaryLayoutStatus::INVALID && file.layout.chunkSize.u64() != 0;
}

// 为已有延迟锚点计算本轮应存长度和应答长度。
BatchedOp::LengthTarget BatchedOp::deferredTarget(const Inode &inode, const VersionedLength &hinted) const {
  // Lazy: the hinted length is only a lower bound, never the published EOF.
  const auto &file = inode.asFile();
  // 读取现有锚点和与它绑定的截断版本。
  const auto current = file.getVersionedLength();
  // 按最后一个数据字节所在块比较，恰落在块边界时仍属前块。
  const bool leftChunk = file.layout.tailChunk(hinted.length) > file.layout.tailChunk(current.length);
  // 同块保留锚点，跨块才写新锚点，两者都向调用方确认提示值。
  return LengthTarget{leftChunk ? hinted : current, true, hinted};
}

// 将目标应用到文件内存副本，分开检查数值变化和表示变化。
bool BatchedOp::applyLength(Inode &inode, const LengthTarget &target, const LengthEvidence &ev) {
  auto &file = inode.asFile();
  // 保存原值以核对长度和版本的单调约束。
  const auto current = file.getVersionedLength();
  // 初始无需写回，长度或延迟标志任一变化都会置位。
  bool dirty = false;
  // 记录拟持久化的目标供不确定提交后的重试识别。
  nextLength_ = target.length;

  // 字节数或截断版本改变都视为长度状态变更。
  if (target.length != current) {
    // 版本不得倒退，同版本内长度不得缩短，否则违反内部约束。
    XLOGF_IF(FATAL,
             (target.length.truncateVer < current.truncateVer ||
              (target.length.truncateVer == current.truncateVer && target.length.length < current.length)),
             "file {}, newLength {} currLength {}",
             inode.id,
             target.length,
             current);
    // A client write time already accounts for this batch's data. Otherwise a
    // length/version change advances ctime with the meta clock; neutral growth
    // preserves mtime, since an explicit utimens may already cover those writes.
    // Unlike merged growth, a truncate is a known data event.
    // 已有客户端写样本时无需再用元数据时钟推进。
    if (!ev.writeTimed) {
      // 非中性增长或明确截断都应视为数据修改。
      if (!ev.neutral || ev.truncates) {
        // 使用服务端时间推进修改和状态时间。
        applyWriteTime(inode, now());
      } else {
        // 中性增长只更新状态时间，保留显式设置的修改时间。
        SetAttr::advanceAuto(inode.ctime, now());
      }
    }
    // 同步替换字节数与截断版本，避免两者脱节。
    file.setVersionedLength(target.length);
    // 即使只推进了版本也要持久化。
    dirty = true;
  }
  // 长度不变也可能需要将延迟末尾发布为精确值。
  if (target.lazy != file.hasLazyEof()) {
    // 目标为延迟模式时把当前长度解释为锚点。
    if (target.lazy) {
      // 设置文件标志以提示读者必要时探测尾块。
      file.flags.set(File::Flags::kLazyEof);
    } else {
      // 清除标志后可直接使用已发布的长度。
      file.flags.clear(File::Flags::kLazyEof);
    }
    // 仅表示变化也必须写回文件。
    dirty = true;
  }
  // 返回持久化字段是否改变，不把临时确认值计入。
  return dirty;
}

// 合并自动读写时间并返回是否有需要保留的时间事件。
bool BatchedOp::applySyncTimes(Inode &inode, const SyncReq &req) {
  // 两种样本独立生效，任一更新都要报告。
  bool dirty = false;
  // 同一请求的读写样本使用同一服务端时刻检查时钟偏差。
  auto serverNow = UtcClock::now();
  // 访问时间只取较新值，不连带推进状态时间。
  dirty |= SetAttr::updateAtime(inode.atime,
                                // 仅过度超前的客户端样本回退到按配置粒度取整的服务端时间。
                                req.atime ? std::optional(checkedClientTime(*req.atime,
                                                                            serverNow,
                                                                            config().client_time_max_ahead(),
                                                                            "sync_atime",
                                                                            config().time_granularity()))
                                          : std::nullopt);

  // 写入样本同时影响修改和状态时间，即使访问时间已变也要处理。
  dirty |= applyWriteTime(inode,
                          // 未提供写时间时传空值，避免凭空产生写事件。
                          req.mtime ? std::optional(checkedClientTime(*req.mtime,
                                                                      serverNow,
                                                                      config().client_time_max_ahead(),
                                                                      "sync_mtime",
                                                                      config().time_granularity()))
                                    : std::nullopt);

  // 由调用点决定立即写回还是作为可选时间暂存。
  return dirty;
}

// 校验单项同步并应用无需等长度决策的权限与时间变化。
Result<bool> BatchedOp::sync(Inode &inode, const SyncReq &req) {
  // check request
  // 先检查时间、截断与数据同步标志是否兼容。
  RETURN_ON_ERROR(req.valid());
  // 客户端无法处理当前文件特性时拒绝这项同步。
  RETURN_ON_ERROR(req.checkInodeFeatures(inode));
  // 再次核对分组键，防止误用其他对象的快照。
  if (req.inode != PathAt(inodeId_)) {
    XLOGF(DFATAL, "SyncReq {} shouldn't in batch of {}", req, inodeId_);
    // 分组不一致属于内部错误，返回该请求的失败结果。
    return makeError(MetaCode::kFoundBug, "Invalid batchOp");
  }
  // 更新长度、截断或携带长度下界都要求普通文件。
  if ((req.updateLength || req.truncated || req.lengthHint) && !inode.isFile()) {
    // 拒绝后不再访问文件专属字段。
    return makeError(MetaCode::kNotFile, "update length but not file");
  }
  // 目录和符号链接不接受此路径上报的自动读写时间。
  if ((req.atime || req.mtime) && !inode.isFile()) {
    // Directory and symlink times only come from meta and utimes.
    // 非文件时间应通过元数据操作或显式改时间处理。
    return makeError(MetaCode::kNotFile, "sync times but not file");
  }
  // 提示版本不能领先当前文件，旧提示则留给长度规则判断。
  if (req.lengthHint && req.lengthHint->truncateVer > inode.asFile().truncateVer) {
    auto msg = fmt::format("inode {} hint truncateVer {} > current truncateVer {}",
                           inodeId_,
                           req.lengthHint->truncateVer,
                           inode.asFile().truncateVer);
    XLOG(DFATAL, msg);
    // 将异常版本作为单项内部错误，避免影响其他请求的提示。
    return makeError(MetaCode::kFoundBug, std::move(msg));
  }
  // A truncate is a data change. sync() authorizes nothing else, so only a caller allowed to write the file drops
  // the set-ID privileges.
  // 仅有写权限的截断请求可触发清除特权位，权限不足不会在此拒绝整个同步。
  bool dirty = req.truncated && inode.acl.checkPermission(req.user, AccessType::WRITE).hasValue() &&
               // 非特权用户实际丢失特权位时还会推进状态时间。
               SetAttr::killPrivileges(inode, req.user, now());
  // DataSync times are optional, see BatchedOp::run().
  // 普通同步立即处理时间，数据同步留待确认是否有其他写入。
  if (!req.dataSync) dirty |= applySyncTimes(inode, req);
  // 返回本项已造成的文件变化，长度尚待合并。
  return dirty;
}

// 校验关闭参数并把可延迟的访问样本与必选写时间分开。
Result<bool> BatchedOp::close(Inode &inode, const CloseReq &req, std::optional<UtcTime> &sessionlessAtime) {
  // 先检查会话、时间及长度相关参数的组合。
  RETURN_ON_ERROR(req.valid());
  // 避免向不支持该文件特性的客户端确认关闭。
  RETURN_ON_ERROR(req.checkInodeFeatures(inode));
  // 会话清理必须使用当前批次的文件编号。
  if (req.inode != PathAt(inodeId_)) {
    XLOGF(DFATAL, "CloseReq {} shouldn't batch of {}", req, inodeId_);
    // 分组错误只向本请求返回内部错误。
    return makeError(MetaCode::kFoundBug, "Invalid batchOp");
  }

  // 仅不带会话、写关闭、长度更新及时间事件的关闭可用于非文件。
  if ((req.session || req.sessionlessWrite || req.updateLength || req.atime || req.mtime) && !inode.isFile()) {
    // 阻止把非文件对象当成有写会话的普通文件。
    return makeError(MetaCode::kNotFile);
  }

  // 单项只报告立即生效的时间变化，会话删除稍后统一处理。
  bool dirty = false;
  // 读写样本共用本次时钟偏差判断的基准。
  auto serverNow = UtcClock::now();
  // 缺少访问样本时不参与访问时间合并。
  if (req.atime) {
    // 保留正常及较旧样本，时钟超前过多才回退到服务端时间。
    auto sample = checkedClientTime(*req.atime,
                                    serverNow,
                                    config().client_time_max_ahead(),
                                    "close_atime",
                                    config().time_granularity());
    // 无会话写关闭的访问时间要等整批写入需求明确后处理。
    if (req.sessionlessWrite) {
      // 同批只保留最新样本，防止迟到请求覆盖更新的访问时间。
      if (!sessionlessAtime || sample > *sessionlessAtime) sessionlessAtime = sample;
    } else {
      // 其他关闭立即取较新的访问时间并累计变更。
      dirty |= SetAttr::updateAtime(inode.atime, sample);
    }
  }

  // 写时间不受无会话访问时间阈值限制。
  dirty |= applyWriteTime(inode,
                          // 有写样本时先限制时钟超前量，缺失时不推进写时间。
                          req.mtime ? std::optional(checkedClientTime(*req.mtime,
                                                                      serverNow,
                                                                      config().client_time_max_ahead(),
                                                                      "close_mtime",
                                                                      config().time_granularity()))
                                    : std::nullopt);
  // 把必选时间的写回需求交给批次累计。
  return dirty;
}

// 判断一次截断的完成提示能否证明目标长度，必要时额外核对尾块。
std::optional<VersionedLength> BatchedOp::getTruncateHint(const Inode &inode,
                                                          const LengthEvidence &ev,
                                                          bool &probeTail) const {
  // 重置输出参数，提前放弃证明时不能残留探测要求。
  probeTail = false;
  // 多次截断的先后效果无法由最后收到的一条提示代表。
  const auto *request = ev.truncates == 1 ? ev.truncateReq : nullptr;
  // 禁用提示、缺少唯一截断证明或其他长度证据不全时放弃推断。
  if (config().ingore_length_hint() || !request || !request->truncateHint || !ev.hint) {
    return std::nullopt;
  }
  // 取截断操作完成时报告的字节数和基准版本。
  const auto &hint = *request->truncateHint;
  // 对照本次事务实际读到的版本，重试时重新核验。
  const auto current = inode.asFile().getVersionedLength();
  // A later completed truncate invalidates the storage result. Other writers
  // in this batch must be fully covered; otherwise query storage as before.
  // 已有更新的截断或同批写入超过目标时都需要重查存储。
  if (hint.truncateVer != current.truncateVer || ev.hint->length > hint.length) {
    return std::nullopt;
  }
  // Always advance the version. Even a nondecreasing metadata update may have
  // removed unreported data beyond the target.
  // 即使元数据长度没缩短，也可能删掉未上报的数据，因此推进版本。
  const auto proved = VersionedLength{hint.length, current.truncateVer + 1};
  // 通过独占写资格检查后，可以直接接受缩短甚至清零的目标。
  if (ev.truncateHoldsToken) {
    // No other writer opened since the grant, and the holder serializes its own
    // writes with the truncate; later ones are covered by the hint check above.
    // 返回已推进版本的值，无需补查尾块。
    return proved;
  }
  // A nondecreasing target cannot have removed published data.
  // 缺乏凭证时无法直接证明清零或缩短后的实际末尾。
  if (hint.length == 0 || hint.length < current.length) return std::nullopt;
  // 延迟模式的真实末尾可能大于已存锚点。
  if (inode.hasLazyEof()) {
    // The published EOF is somewhere in the anchor's chunk. A target past that chunk
    // is nondecreasing. A target inside it may have cut an acknowledged write that
    // landed later, which can only show in that chunk's tail.
    // 需按当前布局判断截断目标是否越过所有已确认写入。
    const auto &layout = inode.asFile().layout;
    // 块大小为零时无法安全计算下标，只能放弃证明。
    if (layout.chunkSize.u64() == 0) return std::nullopt;
    // 同一尾块内可能还有较晚写入，跨到后续块则目标已覆盖原尾部。
    probeTail = layout.tailChunk(hint.length) == layout.tailChunk(current.length);
  }
  // 返回候选长度，调用者仍须遵守是否补查尾块的标记。
  return proved;
}

// 在没有截断请求时判断增长下界是否足以确定本轮长度。
std::optional<VersionedLength> BatchedOp::hintedLength(const Inode &inode, std::optional<VersionedLength> hint) const {
  // 缺少提示或配置忽略提示时不做本地推断。
  if (!hint || config().ingore_length_hint()) return std::nullopt;
  // 取当前版本和长度作为增长下限。
  const auto current = inode.asFile().getVersionedLength();
  // 当前版本不旧且长度已覆盖写入时，无需再扩长。
  if (current.truncateVer >= hint->truncateVer && current.length >= hint->length) {
    XLOGF(DBG, "don't need update {}, current {}, hint {}", inode.id, current, *hint);
    // 保留当前版本，避免被较旧的提示覆盖。
    return current;
  }
  // 同一截断版本下尚未覆盖的提示可直接扩长。
  if (hint->truncateVer == current.truncateVer) {
    XLOGF(DBG, "update {} to hint {}, current {}", inode.id, *hint, current);
    // 采用较大字节数并沿用同一截断版本。
    return hint;
  }
  // An older-version write beyond the current length may have landed after the truncate.
  // 同步已逐项拒绝超前版本，关闭没有同样的检查，合并后仍可能在此触发诊断。
  XLOGF_IF(DFATAL,
           hint->truncateVer > current.truncateVer,
           "file {}, hint {} > {}!!!",
           inode.id,
           hint->truncateVer,
           current.truncateVer);
  // 较旧版本的长写入可能晚于截断完成，须让存储确认。
  return std::nullopt;
}

// 按已可见更新、跨轮观测、本轮证明和实际查询的顺序确定带版本长度。
CoTryTask<VersionedLength> BatchedOp::queryLength(const Inode &inode,
                                                  std::optional<VersionedLength> known,
                                                  bool truncate,
                                                  std::optional<uint64_t> probeAt) {
  // 调用者必须先排除非文件目标。
  XLOGF_IF(FATAL, !inode.isFile(), "not file");
  // 后续版本推进以本轮读到的文件为基准。
  const auto current = inode.asFile().getVersionedLength();
  // 先识别提交应答不明但目标已出现的情况。
  if (lengthUpdateVisible(inode)) {
    // The prior attempt's length update committed despite an uncertain reply.
    // Do not advance truncateVer again. This is not a cache of hint calculations.
    // 直接沿用上轮目标，避免同一次截断两次增加版本。
    co_return *nextLength_;
  }
  // 归属与长度基准仍有效时可以复用先前的存储查询。
  if (queriedLength_) {
    // A storage observation has no dependency on what this attempt reads again,
    // such as the current set of write sessions behind a truncate proof.
    XLOGF(DBG, "inode {} reuse queried length {}", inode, *queriedLength_);
    // 返回已带版本的观测值，省去再次发起存储请求。
    co_return *queriedLength_;
  }
  // 本轮提示或截断证明足够时无需访问存储。
  if (known) {
    // 直接返回推断值，不把依赖本轮会话的判断缓存为存储观测。
    co_return *known;
  }

  // 给出字节位置时只需定位该长度最后一个字节所在块。
  if (probeAt) {
    // `probeAt` ends at written data or is a truncate target; the probe only adds what
    // was acknowledged above it without a metadata write. A tail no longer reaching it
    // was cut by a truncate Meta has not seen yet: as without lazy EOF, `probeAt`
    // stands until that truncate's own sync.
    // 文件助手通过零字节读取得已提交块长，再换算成文件末尾。
    auto tail = co_await fileHelper().queryTailLength(flat::UserInfo(user_), inode, *probeAt);
    // 必需的尾块查询报错与成功但没有可用尾部必须区分。
    CO_RETURN_ON_ERROR(tail);
    // 尾块不存在或短于探测点时保留原下界，仅截断请求推进版本。
    queriedLength_ = VersionedLength{tail->value_or(*probeAt), current.truncateVer + (truncate ? 1 : 0)};
    // 记录并返回本批可跨事务重试复用的探测结果。
    co_return *queriedLength_;
  }

  XLOGF(DBG,
        "need query length for {}, current {}, truncate {}, sync {}, close {}",
        inode.id,
        current,
        truncate,
        syncs_.size(),
        closes_.size());
  // 无法定位单个尾块时按布局查询各链末块并汇总文件长度。
  auto length = co_await fileHelper().queryLength(flat::UserInfo(user_), inode);
  // 全长查询失败时不缓存猜测值，交给外层处理。
  CO_RETURN_ON_ERROR(length);
  XLOGF(DBG, "qeury length for {}, get {}", inode.id, *length);
  // 显式截断或存储实测缩短都要换版本，避免旧增长提示恢复已删数据。
  queriedLength_ = VersionedLength{*length, current.truncateVer + (truncate || *length < current.length ? 1 : 0)};
  // 返回带版本的完整观测供应用目标及后续重试使用。
  co_return *queriedLength_;
}

// 在同一快照上按入队顺序修改属性，并同步目录项内的权限副本。
CoTryTask<bool> BatchedOp::setAttr(IReadWriteTransaction &txn, Inode &inode) {
  // 累加实际改动，拒绝请求本身不产生写回需求。
  auto dirty = false;
  // 保存修改前的权限以便只在最终值有差别时同步目录项。
  auto oldAcl = inode.acl;
  // 后续请求基于先前已通过检查的修改继续校验。
  for (auto &waiter : setattrs_) {
    // 有单独结论的项不再执行。
    if (waiter.get().result.has_value()) continue;
    const auto &req = waiter.get().req;
    // 带路径或指向其他编号的请求不能在本批直接应用。
    if (req.path != PathAt(inodeId_)) {
      XLOGF(DFATAL, "SetAttrReq {} shouldn't in batch of {}", req, inodeId_);
      // 分组约束被破坏时停止整个属性阶段。
      co_return makeError(MetaCode::kFoundBug, "Invalid batchOp");
    }
    // 将受保护目录限制和当前权限一起纳入单项检查。
    auto result = SetAttr::check(inode, req, config(), gcManager().isProtectedDirectory(inode.id));
    // 拒绝本项后仍继续处理后续属性请求。
    if (result.hasError()) {
      // 单独保存检查失败原因，完成阶段不会用整批成功覆盖。
      waiter.get().result = makeError(result.error());
    } else {
      // 按时间粒度、条带增长和可信用户组策略应用通过检查的修改。
      dirty |= SetAttr::apply(inode,
                              req,
                              config().time_granularity(),
                              config().dynamic_stripe_growth(),
                              config().client_time_max_ahead(),
                              config().userGroupsTrusted());
    }
  }

  // 仅非根目录且最终权限不同才需同步父目录中的目录项。
  if (inode.isDirectory() && inode.acl != oldAcl && inode.id != InodeId::root()) {
    // 权限已改却未报告写回会造成两份权限不一致。
    XLOGF_IF(FATAL, !dirty, "acl changed but dirty not set");
    // 依据目录自身信息快照读取它在父目录中的条目。
    auto result = co_await inode.snapshotLoadDirEntry(txn);
    // 找不到对应目录项时不能只更新目录自身。
    CO_RETURN_ON_ERROR(result);
    // 在独立副本上准备目录项权限更新。
    auto entry = DirEntry(*result);
    // 目录已记录名字时应与反查得到的目录项一致。
    XLOGF_IF(DFATAL,
             (!inode.asDirectory().name.empty() && entry.name != inode.asDirectory().name),
             "{} != {}",
             entry.name,
             inode.asDirectory().name);
    // 兼容未在目录自身保存名字的旧数据。
    if (inode.asDirectory().name.empty()) {
      // 从目录项补齐名字，随本轮目录写回。
      inode.asDirectory().name = entry.name;
    }
    // 将最终权限复制到路径查找使用的目录项。
    entry.dirAcl = inode.acl;
    // 对快照读补冲突，防止覆盖并发重命名或权限更新。
    CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));
    // 与稍后写入的目录 inode 在同一事务提交。
    CO_RETURN_ON_ERROR(co_await entry.store(txn));
  }

  // 返回批次对象是否需要写回，目录项更新已在事务内准备好。
  co_return dirty;
}

// Lives for one transaction attempt. Hard-link aliases share both the lock and
// the inode snapshot, including when the backend disables read-your-writes.
// 每次创建尝试单独维护共享状态，所有名字组退出后才销毁。
struct BatchedOp::CreateContext {
  // 同一文件的不同硬链接共享这份串行访问状态。
  struct InodeState {
    // 协程锁覆盖该文件首次加载和组内打开，跨等待保护内存修改。
    folly::coro::Mutex mutex;
    // 首个名字组加载文件，后续别名直接看到先前组的修改。
    std::optional<Inode> inode;
  };

  // 按目标编号取得稳定的映射节点，调用者随后再锁具体文件。
  InodeState &get(InodeId id) {
    // 普通互斥锁只保护查找和插入，不跨越协程等待。
    auto states = inodes.lock();
    // 已有节点原样复用，本轮不删除节点，解锁后引用仍有效。
    return states->try_emplace(id).first->second;
  }

  // 按子文件编号索引状态，使不同文件无需共用一把协程锁。
  folly::Synchronized<std::map<InodeId, InodeState>, std::mutex> inodes;
  // 原子标志只提示其他组停止新工作，实际错误由任务结果传递。
  std::atomic<bool> failed{false};
};

// 校验父目录并按名称组织创建任务，最终只汇总一次父目录时间更新。
CoTryTask<bool> BatchedOp::create(IReadWriteTransaction &txn, Inode &inode) {
  // 仅在批次含创建请求时进入此阶段。
  assert(!creates_.empty());
  // 在启动本轮并发组前清空旧修改次数，避免跨轮误判响应版本。
  inodeChanges_.lock()->clear();
  // Already known: the batch has read its inode. Without it nothing is labeled,
  // and without a read cache nothing is labeled either: skip the FDB call.
  // 默认不给未写目标标注版本，获取有效读版本后再启用。
  createReadVersion_ = 0;
  // 没有读缓存时省去获取条件查询标签所需的事务调用。
  if (meta_.readCache()) {
    // 取与本次目录和文件快照对应的事务读版本。
    auto readVersion = co_await txn.getReadVersion();
    // 只有正版本可用，读取失败仅放弃标签而不阻断创建。
    if (readVersion && *readVersion > 0) createReadVersion_ = uint64_t(*readVersion);
  }
  // 同一父目录也可能有不同用户，逐项检查访问资格。
  for (auto &ref : creates_) {
    auto &waiter = ref.get();
    // 已有结论的请求无需再次检查。
    if (waiter.result.has_value()) continue;
    // 批次目标必须能容纳子目录项。
    if (!inode.isDirectory()) {
      // 将父对象类型错误记在单项上。
      waiter.result = makeError(MetaCode::kNotDirectory);
    // 链接数为零表示父目录已被移除。
    } else if (!inode.nlink) {
      // 返回目录不存在，不能向已移除的目录添加名字。
      waiter.result = makeError(MetaCode::kNotFound, fmt::format("Directory {} is removed", inodeId_));
    // 批量路径绕过逐级解析，打开已有文件也必须有目录搜索权限。
    } else if (auto access = inode.acl.checkPermission(waiter.req.user, AccessType::EXEC); !access) {
      // This path bypasses PathResolveOp, including for opens of existing files.
      // 保留该用户的目录访问错误，其他用户仍可继续。
      waiter.result = makeError(access.error());
    // 非只读且没有会话时需额外检查服务策略。
    } else if (!waiter.req.session && waiter.req.flags.accessType() != AccessType::READ) {
      // 无会话写被禁用时仅拒绝这一项。
      if (auto allowed = checkSessionlessWrite(config()); !allowed) waiter.result = makeError(allowed.error());
    }
  }

  // A new entry is a change of this directory; the caller stores it when this returns true.
  // 各组只报告是否新建，父目录时间由外层统一处理。
  auto touch = [&](bool created) {
    // 新增目录项后，只有配置间隔为正且距父目录两个时间中的较早者已满该间隔，才推进 mtime 和 ctime。
    return created && SetAttr::touchParent(inode, now(), config().dir_time_granularity());
  };
  // 单请求不可能有并发别名，省去分组和共享状态。
  if (creates_.size() == 1) {
    // 用完整单项区间执行，空上下文表示可独立加载文件。
    auto result = co_await create(txn, inode, nullptr, creates_.begin(), creates_.end());
    // 组级错误必须先传播，不能提前更新时间。
    CO_RETURN_ON_ERROR(result);
    // 返回父目录是否变化，单纯打开已有文件不会触发。
    co_return touch(*result);
  }

  // 按名字排序并保留同名请求的插入顺序，决定谁先尝试创建。
  std::multimap<std::string, WaiterRef<CreateReq, CreateRsp>> map;
  // 仅把仍需执行的请求加入名字分组。
  for (auto &waiter : creates_) {
    // 预检查失败的请求保留错误，不参与同名竞争。
    if (waiter.get().result.has_value()) continue;
    // 借用请求中的末级名字作为分组依据。
    const auto &name = waiter.get().req.path.path;
    // 缺名或包含上级路径表示入口分组条件被破坏。
    if (UNLIKELY(!name || name->has_parent_path())) {
      auto msg = fmt::format("inode {}, create req {}", inodeId_, waiter.get().req);
      XLOG(DFATAL, msg);
      // 不能安全选取目录项键时中止整批。
      co_return makeError(MetaCode::kFoundBug, std::move(msg));
    }
    // 保存名字副本和等待对象引用，避免复制响应状态。
    map.insert({name->string(), waiter});
  }

  // 所有组共享本轮的文件状态表和提前停止标志。
  CreateContext context;
  // 每个任务负责一个同名区间并返回是否产生新目录项。
  auto runGroup = [&](auto begin, auto end) -> CoTryTask<bool> {
    // 其他组已失败时可跳过尚未开始的工作，原错误仍由失败组携带。
    if (context.failed.load(std::memory_order_relaxed)) co_return false;
    // 共用事务和父目录，只在多个名字指向同一文件时串行打开。
    auto result = co_await create(txn, inode, &context, begin, end);
    // 组级失败才通知其他任务停止，成功但未创建不触发停止。
    if (!result) context.failed.store(true, std::memory_order_relaxed);
    // 保留原始错误或创建标志供统一收集。
    co_return result;
  };
  // 任务引用局部映射和上下文，必须在本协程返回前全部结束。
  std::vector<CoTryTask<bool>> tasks;
  // 迭代时只向组内逻辑暴露等待对象引用。
  auto convert = [](auto &iter) { return iter.second; };
  // 每轮切出一个名字的连续区间，直到耗尽待处理请求。
  for (auto begin = map.begin(); begin != map.end();) {
    // 首个更大名字标记本组的排他终点。
    auto end = map.upper_bound(begin->first);
    // 将同名请求交给同一协程按先后顺序执行。
    tasks.push_back(
        runGroup(boost::make_transform_iterator(begin, convert), boost::make_transform_iterator(end, convert)));
    // 下一轮从尚未分组的第一个名字开始。
    begin = end;
  }
  // 多个请求同名时只产生一个任务，无需并发调度。
  if (tasks.size() == 1) {
    // 等待唯一名字组完成并取得创建结果。
    auto result = co_await std::move(tasks.front());
    // 整组失败时不再计算父目录变化。
    CO_RETURN_ON_ERROR(result);
    // 同名请求最多新增一个条目，只检查一次时间粒度。
    co_return touch(*result);
  }

  // Refill a slot as soon as a name group finishes instead of waiting for a
  // whole wave. Always drain in-flight work before the transaction can retry.
  // 最多并发八组，等在途工作全部结束后才允许事务重试或销毁上下文。
  auto results = co_await folly::coro::collectAllWindowed(std::move(tasks), 8);
  // 默认没有新条目，所有请求都在预检失败时也成立。
  bool created = false;
  // 收齐任务后逐组检查错误并汇总新增情况。
  for (auto &result : results) {
    // 任一组整体失败都会阻止其余组的候选成功被提交。
    CO_RETURN_ON_ERROR(result);
    // 只需记录是否至少新增一个名字。
    created |= *result;
  }
  // 并发任务都已结束，此时才修改共享父目录。
  co_return touch(created);
}

// 处理一个同名区间，目录项存在时打开，否则让首个成功者创建。
CoTryTask<bool> BatchedOp::create(IReadWriteTransaction &txn,
                                  const Inode &parent,
                                  CreateContext *context,
                                  auto begin,
                                  auto end) {
  // 跳过前置检查已给出结论的请求，避免拿失败项驱动查找。
  while (begin != end && begin->get().result.has_value()) ++begin;
  // 全部被拒绝时不读取目录项。
  if (begin == end) {
    // 无新增条目，父目录无需因此更新时间。
    co_return false;
  }

  // 从首个可执行请求取得同组共用的路径。
  const auto &path = begin->get().req.path;
  // 父目录、排队键和单级名字必须相符才能共享一次查找。
  XLOGF_IF(FATAL,
           (parent.id != inodeId_ || path.parent != inodeId_ || !path.path || path.path->has_parent_path()),
           "{}, {}, {}",
           parent.id,
           inodeId_,
           path);

  // 在请求存活期间借用名字，不复制整个路径。
  const auto &name = path.path->string();
  // 同组只快照读取一次目录项，真正新建时再补冲突。
  auto entry = co_await DirEntry::snapshotLoad(txn, inodeId_, name);
  // 读取报错不能当作名字不存在而继续创建。
  CO_RETURN_ON_ERROR(entry);
  XLOGF(DBG, "entry {}/{} -> {}", inodeId_, name, OptionalFmt(*entry));

  // 已有条目时全组走打开或重放路径。
  if (entry->has_value()) {
    // 单请求没有并发别名，直接使用独立文件快照。
    if (!context) {
      // 通过目录项加载它指向的对象并核对一致性。
      auto inode = co_await entry->value().snapshotLoadInode(txn);
      // 加载失败不能改为创建同名文件。
      CO_RETURN_ON_ERROR(inode);
      // 对已有对象执行区间内的打开检查和修改。
      CO_RETURN_ON_ERROR(co_await openExists(txn, *inode, **entry, begin, end));
      // 打开已有文件不改变父目录项集合。
      co_return false;
    }
    // 以文件编号而非名字查共享状态，让硬链接别名互相可见。
    auto &state = context->get(entry->value().id);
    // 别名组按取得文件锁的顺序串行执行，只有同名请求才按入队顺序打开。
    auto guard = co_await state.mutex.co_scoped_lock();
    // 等锁期间其他组可能失败，取得锁后再检查一次。
    if (context->failed.load(std::memory_order_relaxed)) co_return false;
    // 首个获得锁的名字组负责初始化共享快照。
    if (!state.inode) {
      // 持协程锁等待加载，防止另一别名用旧快照覆盖修改。
      auto inode = co_await entry->value().snapshotLoadInode(txn);
      // 失败时退出作用域释放协程锁，错误由组任务传回。
      CO_RETURN_ON_ERROR(inode);
      // 将快照所有权转交本轮上下文供后续别名复用。
      state.inode = std::move(*inode);
    }
    // 后续别名未重新加载文件，仍需核对目录项记录的类型。
    if (UNLIKELY(state.inode->getType() != entry->value().type)) {
      auto msg = fmt::format("DirEntry {} refers to incompatible cached inode {}", **entry, *state.inode);
      XLOGF(CRITICAL, "Metadata inconsistent: {}", msg);
      // 类型冲突属于元数据不一致，不能继续操作该共享对象。
      co_return makeError(MetaCode::kInconsistent, std::move(msg));
    }
    // 持锁完成组内变更及写入准备，后续别名从更新后的状态继续。
    CO_RETURN_ON_ERROR(co_await openExists(txn, *state.inode, **entry, begin, end));
    // 退出时释放文件锁，已有名字不会触发父目录时间更新。
    co_return false;
  }

  // 名字尚不存在，按入队顺序尝试直到首次成功。
  for (auto iter = begin; iter != end; iter++) {
    auto &waiter = iter->get();
    // 已有单独结论的请求不能再次参与创建。
    if (waiter.result.has_value()) continue;
    // 用当前请求的身份、权限和布局尝试新建。
    auto result = co_await create(txn, parent, waiter.req);
    // 事务错误中断整组，不能让下一个请求沿用失败事务。
    CO_RETURN_ON_TXN_ERROR(result);
    // 其他错误仅使本项失去创建机会。
    if (result.hasError()) {
      // 保存失败原因后让下一个同名请求继续尝试。
      waiter.result = makeError(std::move(result.error()));
    } else {
      // 直接复用新对象，避免依赖事务能否读到自己的写入。
      auto &[inode, entry] = *result;
      // 新文件本来为空，客户端无需再执行截断。
      waiter.result = CreateRsp(inode, false /* needTrunc */);
      // 记录响应复制时的修改次数，稍后打开可能改变该文件。
      waiter.copyChanges = changeInode(inode.id, false);
      // 跨轮保留本请求曾执行创建，提交结果不明时可恢复审计归属。
      waiter.attemptedCreation = true;
      // 当前尝试成功创建，最终提交后才记录事件。
      waiter.createdFile = true;
      // 余下同名请求只能打开已有对象，不能再分配新文件。
      CO_RETURN_ON_ERROR(co_await openExists(txn, inode, entry, std::next(iter), end));
      // 通知外层本组确实新增目录项。
      co_return true;
    }
  }

  // 所有候选均失败或被跳过，单项错误已各自保留。
  co_return false;
}

// 为一个尚不存在的名字准备文件、目录项及可选的写会话。
CoTryTask<std::pair<Inode, DirEntry>> BatchedOp::create(IReadWriteTransaction &txn,
                                                        const Inode &parent,
                                                        const CreateReq &req) {
  // 在分配资源前验证创建参数。
  CO_RETURN_ON_ERROR(req.valid());
  // 使用已核对的批次编号构造父目录键。
  auto parentId = inodeId_;
  // 复制当前父目录权限供写权限检查和组继承。
  auto parentAcl = parent.acl;
  // 名字已由分组路径确认是单级路径。
  const auto &name = req.path.path->string();

  // 再次排除已失去链接的父目录。
  if (!parent.nlink) {
    // 已删除目录不能接纳新条目，返回未找到。
    co_return makeError(MetaCode::kNotFound, fmt::format("{}, Directory {} is removed", req.path, parentId));
  }
  // 对象目录的数据由客户端直接在存储侧创建。
  if (parent.asDirectory().isBlobDir()) {
    // blobs are created directly on storage by the fuse client, never through meta
    // 拒绝在此生成普通文件的元数据。
    co_return makeError(StatusCode::kNotSupported, "can't create file in blob dir");
  }

  // 检查末级名字是否允许用于新建。
  CO_RETURN_ON_ERROR(req.path.validForCreate());
  // 搜索目录之外，新增条目还要求目录写权限。
  CO_RETURN_ON_ERROR(parentAcl.checkPermission(req.user, AccessType::WRITE));
  // 目录被其他客户端锁定时拒绝创建，此处只核对锁持有者。
  CO_RETURN_ON_ERROR(parent.asDirectory().checkLock(req.client));

  // 复制请求布局，后续补全不会改变重试所用的原参数。
  auto layout = req.layout;
  // 只有未指定布局时才走继承路径。
  if (!layout.has_value()) {
    // user doesn't specific layout, inherit parent directory's layout.
    // 从父目录取得默认布局作为本次分配基础。
    layout = parent.asDirectory().layout;
  }

  // 先按配置解析渐进条带策略，再检查客户端支持情况。
  config().resolveProgressiveStripe(*layout);
  // 不支持所选布局时提前返回，避免分配不可使用的文件。
  CO_RETURN_ON_ERROR(req.checkLayoutFeatures(*layout));
  // 已有链信息与仅指定布局参数需要不同处理。
  if (!layout->empty()) {
    // 对已有链分配校验有效性，避免把无效布局写入文件。
    CO_RETURN_ON_ERROR(co_await chainAlloc().checkLayoutValid(*layout));
  } else {
    // 尚未分配链时由分配器补齐布局。
    CO_RETURN_ON_ERROR(co_await chainAlloc().allocateChainsForLayout(*layout));
  }

  // 布局可用后再申请新文件编号。
  auto inodeId = co_await allocateInodeId(txn);
  // 分配失败时尚未构造目录项和会话键。
  CO_RETURN_ON_ERROR(inodeId);

  // 将父目录中的名字关联到新文件编号。
  auto entry = DirEntry::newFile(parentId, name, *inodeId);
  // 保存创建请求标识，响应丢失后可通过目录项识别重放。
  entry.uuid = req.uuid;
  // The creating client's clock keeps a new file ordered with that client's writes.
  // 用创建者身份、过滤后的权限和选定布局初始化文件。
  auto inode = Inode::newFile(*inodeId,
                              Acl(req.user.uid, req.user.gid, meta::Permission(req.perm & ALLPERMS)),
                              std::move(*layout),
                              // 有客户端时间时限制超前偏差，缺省时采用元数据服务时间。
                              req.clientTime ? checkedClientTime(*req.clientTime,
                                                                 UtcClock::now(),
                                                                 config().client_time_max_ahead(),
                                                                 "create",
                                                                 config().time_granularity())
                                             : now());
#ifndef NDEBUG
  if (config().test_random_layout_version()) {
    inode.asFile().layout.version = LayoutVersion(folly::Random::rand32());
  }
#endif
  // 服务和请求均启用动态条带时才初始化动态宽度。
  if (config().dynamic_stripe() && req.dynStripe) {
    // 按实际布局和文件名计算起始条带数。
    inode.asFile().dynStripe = config().dynamicStripeInitial(inode.asFile().layout, name);
  }

  // 父目录设置组继承位时，新文件使用目录所属组。
  if (parentAcl.perm & S_ISGID) {
    // The set-group-ID bit (S_ISGID) has several special uses.
    // For a directory, it indicates that BSD semantics are to be used for that directory:
    // files created there inherit their group ID from the directory, not from the effective group ID of the creating
    // process, and directories created there will also get the S_ISGID bit set
    // 用目录组覆盖创建者的默认组。
    inode.acl.gid = parentAcl.gid;
    // 依据可信组成员关系判断是否应去掉可执行文件的组特权位。
    inode.acl.perm = SetAttr::inheritedGroupPerm(inode.acl.perm, parentAcl.gid, req.user, config().userGroupsTrusted());
  }

  // NOTE: add parent inode and dirEntry into read conflict set.
  // add parent inode into read conflict set to prevent parent is removed concurrently
  // 将父目录键加入读冲突集，避免并发删除后仍提交新条目。
  CO_RETURN_ON_ERROR(co_await Inode(parentId).addIntoReadConflict(txn));
  // add directory entry into read conflict set to prevent concurrent create
  // 保护先前读到的空目录项，竞争同名创建时不能同时提交。
  CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));

  // create inode and dirEntry
  // 在事务中建立名字到文件的映射。
  CO_RETURN_ON_ERROR(co_await entry.store(txn));
  // 新文件的 inode 与目录项在同一元数据事务中提交。
  CO_RETURN_ON_ERROR(co_await inode.store(txn));

  // A new file has nothing to truncate, so its writer is not granted the credential
  // and no session is looked up.
  // 只有可写打开需要处理写会话并计数。
  if (req.flags.accessType() != AccessType::READ) {
    // 无会话写已通过策略检查，无需构造会话记录。
    if (req.session) {
      // 登记新文件的写会话，默认不申请截断凭证。
      CO_RETURN_ON_ERROR(co_await FileSession::create(inode.id, req.session.value()).storeForOpen(txn, inode));
    }
    // A fresh inode has no credential yet, and no other transaction can name it.
    // 统计本次可写打开尝试，最终提交仍由外层负责。
    openWrite.addSample(1);
  }

  // 同时返回文件和目录项，供同名后续请求直接打开。
  co_return std::make_pair(inode, entry);
}

// 按同名请求顺序打开共享文件，逐项复制响应并合并文件写入。
CoTryTask<void> BatchedOp::openExists(IReadWriteTransaction &txn,
                                      Inode &inode,
                                      const DirEntry &entry,
                                      auto begin,
                                      auto end) {
  // 只有文件本身改变才需组末写回，登记会话可独立写键。
  bool dirty = false;
  // 每次打开都能看到本组此前对文件的修改。
  for (auto iter = begin; iter != end; iter++) {
    auto &waiter = iter->get();
    // 父目录检查已经拒绝的请求不能再打开目标。
    if (waiter.result.has_value()) {
      continue;  // already rejected in create()
    }
    // 借用当前请求以判定重放和打开标志。
    auto &req = waiter.req;
    // 只有普通文件目录项上的非零创建标识与请求一致才认作重放。
    const auto replay = isCreateReplay(entry, req);
    // Trusted clients reuse a UUID only for retries of the same creation.
    // The local attempt flag determines audit ownership, not replay permission.
    // 仅本等待对象之前尝试过创建时，恢复成功才由它认领创建事件。
    waiter.createdFile = replay && waiter.attemptedCreation;
    // 结合重放身份检查已有文件并处理写凭证。
    auto result = co_await openExists(txn, inode, req, replay);
    // 事务失败必须退出整组，不能继续修改同一事务。
    CO_RETURN_ON_TXN_ERROR(result);
    // 其他打开错误仅影响当前等待者。
    if (result.hasError()) {
      // 保留拒绝原因，后续同名请求仍有机会打开。
      waiter.result = makeError(std::move(result.error()));
    } else {
      // 成功恢复后标记重放，完成时据此抑制重复审计。
      waiter.replayed = replay;
      // 每个非重放的 O_TRUNC 打开都让客户端继续截断，包括同组刚创建的文件。
      auto truncated = !replay && req.flags.contains(O_TRUNC);
      // 仅需截断的响应可携带当前独占写令牌。
      auto token = truncated ? inode.asFile().exclusiveWriteToken : std::nullopt;
      // 先计入这次打开的变化，再记录响应复制时的次数。
      waiter.copyChanges = changeInode(inode.id, *result);
      // 复制此刻的文件状态，后续请求可能继续修改共享对象。
      waiter.result = CreateRsp(inode, truncated, token);
      // 任一成功打开改动文件就需在组末写回。
      dirty |= *result;
    }
  }

  // 只有会话键改变时无需重写文件。
  if (dirty) {
    // 对此前快照读取的文件补冲突，防止覆盖并发变更。
    CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
    // 保存本组最后的内存状态，早期响应未必等同于这个值。
    CO_RETURN_ON_ERROR(co_await inode.store(txn));
  }

  // 整组执行结束，具体打开失败仍由各自等待对象报告。
  co_return Void{};
}

// 对已有目标执行打开校验，区分创建重放、只读打开及两种写打开。
CoTryTask<bool> BatchedOp::openExists(IReadWriteTransaction &txn, Inode &inode, const CreateReq &req, bool replay) {
  // 打开已有文件仍需满足创建请求本身的参数约束。
  CO_RETURN_ON_ERROR(req.valid());
  // 先确认客户端能解释当前文件特性。
  CO_RETURN_ON_ERROR(req.checkInodeFeatures(inode));
  // 此批次只按单级名字操作，遇符号链接无法直接作为文件打开。
  if (inode.isSymlink()) {
    // todo: rarely happens, how to handle this gracefully?
    auto msg = fmt::format("req {}, found symlink {}", req, inode);
    XLOG(WARN, msg);
    // 返回忙让上层重新处理路径。
    co_return makeError(MetaCode::kBusy, std::move(msg));
  }
  // 特殊文件不能按普通数据文件打开。
  if (inode.isSpecial()) {
    // 单独报告非文件错误以区别目录冲突。
    co_return makeError(MetaCode::kNotFile, fmt::format("inode {} is a special file", inode.id));
  }
  // 排除链接和特殊文件后，剩余非普通文件应为目录。
  if (!inode.isFile()) {
    assert(inode.isDirectory());
    // 把同名目录作为目录类型错误返回。
    co_return makeError(MetaCode::kIsDirectory);
  }
  // 独占创建遇同名文件应失败，恢复本次创建时例外。
  if (req.flags.contains(O_EXCL) && !replay) {
    // 向当前请求报告名字已存在，不影响其他打开。
    co_return makeError(MetaCode::kExists);
  }

  // check permission
  // 不可变文件禁止写打开，重放也必须遵守。
  if (req.flags.accessType() != AccessType::READ && (inode.acl.iflags & FS_IMMUTABLE_FL)) {
    co_return makeError(MetaCode::kNoPermission, fmt::format("FS_IMMUTABLE_FL set on inode {}", inode.id));
  }
  // 布局迁移期间禁止写打开，防止迁移中的数据继续变化。
  if (req.flags.accessType() != AccessType::READ &&
      inode.asFile().secondaryLayoutStatus == SecondaryLayoutStatus::MIGRATING) {
    co_return makeError(MetaCode::kNoPermission, fmt::format("{} is migrating", inode.id));
  }
  // Recover the original create, including modes such as 0444 or 0000.
  // A different UUID is a normal open and must obey the target ACL.
  // 普通打开按当前权限判断，恢复创建允许沿用最初创建资格。
  if (!replay) {
    // 按请求真实读写模式检查目标文件权限。
    CO_RETURN_ON_ERROR(inode.acl.checkPermission(req.user, req.flags.accessType()));
  }
  // check hole
  // 后续空洞限制和会话登记都依赖是否只读。
  auto rdonly = req.flags.accessType() == AccessType::READ;
  // 启用空洞检查时拒绝只读打开带空洞文件。
  if (rdonly && inode.asFile().hasHole() && config().check_file_hole()) {
    XLOGF(WARN, "Inode {} contains hole, don't allow O_RDONLY", inode.id);
    // 返回明确的空洞错误，尚未改动凭证或会话。
    co_return makeError(MetaCode::kFileHasHole);
  }

  // 创建重放不能再次执行普通写打开的副作用。
  if (replay) {
    // 重放不重建会话，只读时不动凭证，可写时仅原会话仍是唯一写者才保留已有凭证。
    co_return co_await prepareCreateReplay(txn, inode, req);
  }

  // 普通写打开按用户身份清理特权位，发生变化时需写回文件。
  auto dirty = !rdonly && SetAttr::killPrivileges(inode, req.user, now());
  // 只读打开不改变动态条带策略。
  if (!rdonly) {
    // 客户端不使用动态条带且当前宽度尚未达到布局宽度时需退出动态模式。
    if (!req.dynStripe && inode.asFile().dynStripe && inode.asFile().dynStripe < inode.asFile().layout.stripeSize) {
      // 将动态宽度归零并累计文件变化。
      dirty |= SetAttr::update(inode.asFile().dynStripe, 0u);
    }
  }
  // 无会话写没有会话键可供其他写者判断，需撤销已有独占资格。
  if (!req.session && !rdonly) {
    // Revoke the credential visible in this snapshot. The read conflict protects transactions
    // that write. An otherwise read-only open can be ordered before a concurrent grant.
    // 对文件键补读冲突，保护有写入的事务免受并发授予凭证影响。
    CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
    // 清除当前可见令牌，原先无令牌则不额外要求写回。
    dirty |= std::exchange(inode.asFile().exclusiveWriteToken, std::nullopt).has_value();
    // 无会话写也计入可写打开次数。
    openWrite.addSample(1);
  }
  // 有会话的写打开通过会话表登记写者并更新凭证。
  if (req.session && !rdonly) {
    // Only an O_TRUNC open is granted the writer credential for now. Multi-request
    // create batches never grant: a later writable open can revoke a token already
    // copied into an earlier response, and with RYW disabled may not even observe
    // the earlier session.
    // 只有单创建请求、要求截断且启用优化时才允许尝试授予令牌。
    const bool grant = creates_.size() == 1 && req.flags.contains(O_TRUNC) && config().otrunc_completion_hint();
    // 将文件编号与客户端提供的会话信息组合成写会话。
    auto session = FileSession::create(inode.id, req.session.value());
    // 登记会话，只有允许授予且非快照查询未发现旧会话时才发新令牌，否则清除原令牌。
    auto updated = co_await session.storeForOpen(txn, inode, grant);
    // 会话登记或冲突设置失败时不能确认此次写打开。
    CO_RETURN_ON_ERROR(updated);
    // 返回值只反映凭证是否变化，写会话键本身不要求重写文件。
    dirty |= *updated;
    // 计入已完成会话登记的可写打开尝试。
    openWrite.addSample(1);
  }
  // 由组内调用者汇总是否需要保存文件。
  co_return dirty;
}

// 原子地登记或查询本轮某个文件在内存中被修改的次数。
uint32_t BatchedOp::changeInode(InodeId id, bool changed) {
  // 不同名字组可并发访问计数表，短暂持锁直至返回计数副本。
  auto changes = inodeChanges_.lock();
  // 首次见到该文件时从零开始，硬链接别名共用同一计数。
  auto &count = (*changes)[id];
  // 仅实际改变文件的打开才会使之前复制的响应过期。
  if (changed) ++count;
  // 返回当前计数供复制时记录或完成时比较。
  return count;
}

// 在事务结束后分别为创建响应中的文件和名字关联选择版本标签。
void BatchedOp::labelCreate(const CreateReq &req, CreateRsp &rsp, uint32_t copyChanges) {
  // 没有可查询的事务时保留响应默认标签。
  if (!txn_) return;
  // 对每个键区分未写入、写入最终值和复制后再修改三种情况。
  auto label = [&](std::string_view key, bool final) -> uint64_t {
    // 空值表示本轮未写此键，零表示无法确认可用的提交版本。
    auto written = txn_->committedLabel(key);
    // 未写的键来自快照，尝试按读版本标记。
    if (!written) return meta_.labelOf(rsp.stat, createReadVersion_);
    // 仅最终副本可尝试使用提交版本，缓存未启用验证或文件已无链接时仍返回零。
    return final ? meta_.labelOf(rsp.stat, *written) : 0;
  };
  // 将复制时的次数与所有名字组结束后的次数比较，识别被后续打开改变的文件。
  rsp.version = label(Inode::packKey(rsp.stat.id), copyChanges == changeInode(rsp.stat.id, false));
  // A batched request names one entry of this directory, which names the inode
  // directly; the batch never changes an entry it did not write.
  // 目录项没有组内中间修改，按父目录和名字独立取标签。
  rsp.entryVersion = label(DirEntry::packKey(req.path.parent, req.path.path->string()), true);
}

// 为同步、关闭及属性响应选择可用于条件查询的版本。
uint64_t BatchedOp::labelReturned(const Inode &inode) {
  // 缓存应答、未写回文件或只替换应答长度时均不给提交标签。
  if (!txn_ || !storedReturned_) return 0;
  // 按返回对象的实际键获取本次写入标签。
  auto written = txn_->committedLabel(Inode::packKey(inode.id));
  // 缺少写入标签时返回零，不能拿事务读版本代替。
  return written ? meta_.labelOf(inode, *written) : 0;
}

// 驱动先清理再问重试策略，若策略拒绝重试，已清空的请求由 finish 分发最终批次错误。
void BatchedOp::retry(const Status &error) {
  // 基类清除普通事件，长度基准、拟写目标和存储观测留给 run 按新快照核对。
  Operation<Inode>::retry(error);
  // 逐项清理同步校验结论，下一轮文件状态可能不同。
  for (auto &waiter : syncs_) {
    // 已从历史批次恢复的同步响应不受本次失败影响。
    if (!waiter.get().replayed) waiter.get().result = std::nullopt;
  }
  // 关闭重试也要区分已完成请求和本轮暂定结果。
  for (auto &waiter : closes_) {
    // 保留历史关闭响应，防止再次清理会话。
    if (!waiter.get().replayed) waiter.get().result = std::nullopt;
  }
  // 属性权限可能随并发事务变化，所有属性请求均须重新判断。
  for (auto &waiter : setattrs_) {
    // 丢弃旧的单项属性错误。
    waiter.get().result = std::nullopt;
  }
  // 创建重试需重新读取目录项才能判定是否已提交。
  for (auto &waiter : creates_) {
    // 清除未确认的候选响应和本轮拒绝结果。
    waiter.get().result = std::nullopt;
    // 由下一轮目录项中的创建标识重新判断重放。
    waiter.get().replayed = false;
    // 重置本轮审计结论，保留跨轮的创建尝试记录。
    waiter.get().createdFile = false;
  }
}

/** BatchedOp::Waiter */
// 在整批结果确定后确认创建候选响应，补齐版本和应记录的事件。
template <>
void BatchedOp::Waiter<CreateReq, CreateRsp>::finish(BatchedOp &op, const Result<Inode> &r) {
  // 所有返回路径都在最后通知等待者，唤醒后不能继续访问其对象。
  SCOPE_EXIT { baton.post(); };
  // 整批失败时只保留到此刻仍在的单项错误，未填结果和候选成功都改为批次错误。
  if (r.hasError() && (!result.has_value() || result->hasValue())) {
    // A candidate response is not successful until the whole batch commits.
    // 将最终批次错误传给未能确认创建或打开的调用者。
    result = makeError(r.error());
    return;
  }
  // 整批成功时每个创建请求都应已有打开结果或拒绝原因。
  XLOGF_IF(FATAL, !result.has_value(), "req {}, no result", req);
  // 失败项无需附加版本或记录成功事件，退出时仍会通知。
  if (result->hasError()) {
    return;
  }

  // 依据最终修改次数给文件快照和目录项分别补标签。
  op.labelCreate(req, result->value(), copyChanges);
  // 事件使用该请求自己的子文件快照，批次返回的是父目录。
  auto inode = result->value().stat;
  // 只为本请求创建或本地重试恢复的创建记录事件。
  if (createdFile) {
    // 记录父目录、名字及新文件的布局归属。
    op.addEvent(Event::Type::Create)
        .addField("parent", req.path.parent)
        .addField("name", req.path.path->string())
        .addField("inode", inode.id)
        .addField("user", req.user.uid)
        .addField("host", req.client.hostname)
        .addRequestIps(req)
        .addField("chain_table", inode.asFile().layout.tableId);
    // 将同一次创建关联到请求追踪信息，供基类成功收尾时追加。
    op.addTrace(
        MetaEventTrace{
            .eventType = Event::Type::Create,
            .inodeId = inode.id,
            .parentId = req.path.parent,
            .entryName = req.path.path->string(),
            .userId = req.user.uid,
            .client = req.client,
            .tableId = inode.asFile().layout.tableId,
        },
        req);
  }
  // 可写打开才记录写事件，外部重放已完成的创建不重复记录。
  if (req.flags.accessType() != AccessType::READ && (!replayed || createdFile)) {
    // 使用本项快照记录打开时的长度、版本及截断意图。
    op.addEvent(Event::Type::OpenWrite)
        .addField("inode", inode.id)
        .addField("owner", inode.acl.uid)
        .addField("user", req.user.uid)
        .addField("host", req.client.hostname)
        .addRequestIps(req)
        .addField("length", inode.asFile().length)
        .addField("truncateVer", inode.asFile().truncateVer)
        .addField("dynStripe", inode.asFile().dynStripe)
        .addField("otrunc", req.flags.contains(O_TRUNC));
    // 追踪记录保留实际打开标志，便于区分写打开和截断打开。
    op.addTrace(
        MetaEventTrace{
            .eventType = Event::Type::OpenWrite,
            .inodeId = inode.id,
            .ownerId = inode.acl.uid,
            .userId = req.user.uid,
            .client = req.client,
            .length = inode.asFile().length,
            .truncateVer = inode.asFile().truncateVer,
            .dynStripe = inode.asFile().dynStripe,
            .oflags = req.flags,
        },
        req);
  }
}

// 为同步请求生成长度和时间确认，先公布可重放结果再唤醒调用者。
template <>
void BatchedOp::Waiter<SyncReq, SyncRsp>::finish(BatchedOp &op, const Result<Inode> &r) {
  // 重放项独立于本批其他请求的提交结果。
  if (replayed) {
    // This response was committed by an earlier batch, even if other requests in this batch failed.
    // 历史响应已经就绪，通知后直接返回以免重复写缓存和记事件。
    baton.post();
    return;
  }
  // 没有单项校验错误时才从批次结果构造同步响应。
  if (!result.has_value()) {
    // A request with no time event has nothing left to publish. timeNeutral is
    // still an event: its caller must preserve that intent until length publication.
    // 中性时间也代表尚需发布的意图，三者均无才算没有时间事件。
    const bool noTimeEvents = !req.atime && !req.mtime && !req.timeNeutral;
    // 批次失败直接传递错误，成功才使用返回快照。
    result = r.then([&](auto &inode) {
      // 携带时间意图的 DataSync 若只确认了长度，FUSE 会把该文件重新加入待同步集合。
      SyncRsp rsp(inode, !req.dataSync || noTimeEvents || op.dataSyncTimesCommitted_);
      // 只为与持久化写入一致的快照附上可用标签。
      rsp.version = op.labelReturned(inode);
      return rsp;
    });
  }
  // 长度请求看整批是否有存储查询结果，带 timeNeutral、mtime 或 dataSync 的成功项即使用提示也尝试缓存。
  if (r.hasValue() && !hasError() &&
      ((req.updateLength && op.queriedLength_.has_value()) || req.timeNeutral || req.mtime || req.dataSync)) {
    // OperationDriver calls finish only after commit. Time events also need deduplication when
    // length came from a hint (or was not requested). Publish before waking the next batch.
    // 缓存直接应答的 DataSync 也尝试保存时间确认位，未存入不影响本次成功。
    op.meta_.getResultCache().put(resultCacheKey(req),
                                  result.value()->stat,
                                  std::nullopt,
                                  result.value()->timesCommitted);
  }
  // 拒绝项与整批失败项都不能产生成功追踪。
  if (!hasError()) {
    // 使用可能含临时确认长度的响应快照记录本次结果。
    auto &inode = result.value()->stat;
    // 成功截断必须返回普通文件，否则前置类型检查失效。
    XLOGF_IF(DFATAL, req.truncated && !inode.isFile(), "req {} success, but inode {} is not file", req, inode);
    // 只有普通文件具有长度和条带字段。
    if (inode.isFile()) {
      // 截断作为独立数据事件记录实际长度和新版本。
      if (req.truncated) {
        // 收集截断结果及发起用户，等待批次统一输出。
        op.addEvent(Event::Type::Truncate)
            .addField("inode", inode.id)
            .addField("length", inode.asFile().length)
            .addField("truncateVer", inode.asFile().truncateVer)
            .addField("dynStripe", inode.asFile().dynStripe)
            .addField("user", req.user.uid)
            .addField("host", req.client.hostname)
            .addRequestIps(req);
        // 将截断版本写入追踪以区分同长度的不同截断。
        op.addTrace(
            MetaEventTrace{
                .eventType = Event::Type::Truncate,
                .inodeId = inode.id,
                .userId = req.user.uid,
                .client = req.client,
                .length = inode.asFile().length,
                .truncateVer = inode.asFile().truncateVer,
                .dynStripe = inode.asFile().dynStripe,
            },
            req);
      } else {
        // 非截断同步只追加同步追踪，记录文件所有者与操作者。
        op.addTrace(
            MetaEventTrace{
                .eventType = Event::Type::Sync,
                .inodeId = inode.id,
                .ownerId = inode.acl.uid,
                .userId = req.user.uid,
                .client = req.client,
                .length = inode.asFile().length,
                .dynStripe = inode.asFile().dynStripe,
            },
            req);
      }
    }
  }
  // 缓存和追踪数据已取完，通知后请求协程即可释放等待对象。
  baton.post();
}

// 完成关闭请求，公布可复用的响应并记录成功的写关闭。
template <>
void BatchedOp::Waiter<CloseReq, CloseRsp>::finish(BatchedOp &op, const Result<Inode> &r) {
  // 已重放的关闭不能因当前批次失败而改成错误。
  if (replayed) {
    // This response was committed by an earlier batch, even if other requests in this batch failed.
    // 直接交付历史结果，跳过本次关闭审计。
    baton.post();
    return;
  }
  // 已拒绝的关闭保留自身错误，不再套用批次结果。
  if (!result.has_value()) {
    // 仅在整批成功时从文件快照生成关闭响应。
    result = r.then([&](auto &inode) {
      // 返回同步和关闭共同决定的最终文件状态。
      CloseRsp rsp(inode);
      // 仅当返回快照与本轮存储值一致时才尝试标记版本。
      rsp.version = op.labelReturned(inode);
      return rsp;
    });
  }
  // 单独删除会话或更新访问时间不触发缓存，无会话写关闭即使不更新长度也尝试缓存。
  if (r.hasValue() && !hasError() &&
      ((req.updateLength && op.queriedLength_.has_value()) || req.timeNeutral || req.mtime || req.sessionlessWrite)) {
    // OperationDriver calls finish only after commit. Time events also need deduplication when
    // length came from a hint (or was not requested). Publish before waking the next batch.
    // 在交接执行权前尝试发布，已有未过期结果时沿用首次响应且不续期。
    op.meta_.getResultCache().put(resultCacheKey(req), result.value()->stat);
  }
  // 仅成功结束写会话或无会话写时产生写关闭事件。
  if ((req.session || req.sessionlessWrite) && !hasError()) {
    // 从本项已确认的响应读取关闭时的状态。
    auto &inode = result.value()->stat;
    // 写关闭成功却指向非文件意味着类型约束被破坏。
    XLOGF_IF(DFATAL, !inode.isFile(), "req {} success, but inode {} is not file", req, inode);
    // 仅普通文件可读取长度、截断版本和动态条带信息。
    if (inode.isFile()) {
      // 记录关闭时的文件信息并区分会话清理请求。
      op.addEvent(Event::Type::CloseWrite)
          .addField("inode", inode.id.toHexString())
          .addField("owner", inode.acl.uid)
          .addField("user", req.user.uid)
          .addField("host", req.client.hostname)
          .addRequestIps(req)
          .addField("length", inode.asFile().length)
          .addField("truncateVer", inode.asFile().truncateVer)
          .addField("dynStripe", inode.asFile().dynStripe)
          .addField("prune", req.pruneSession);
      // 追踪保留清理标志，便于辨别主动关闭与会话回收。
      op.addTrace(
          MetaEventTrace{
              .eventType = Event::Type::CloseWrite,
              .inodeId = inode.id,
              .ownerId = inode.acl.uid,
              .userId = req.user.uid,
              .client = req.client,
              .length = inode.asFile().length,
              .truncateVer = inode.asFile().truncateVer,
              .dynStripe = inode.asFile().dynStripe,
              .pruneSession = req.pruneSession,
          },
          req);
    }
  }
  // 完成结果发布和事件采集后唤醒请求协程。
  baton.post();
}

// 为属性请求分发最终快照，成功后再处理权限缓存和事件。
template <>
void BatchedOp::Waiter<SetAttrReq, SetAttrRsp>::finish(BatchedOp &op, const Result<Inode> &r) {
  // 单项权限或参数错误优先于批次的公共结果。
  if (!result.has_value()) {
    // 批次失败时直接沿用错误，成功才构造属性响应。
    result = r.then([&](auto &inode) {
      // 各成功项共享整批最终状态，可能包含后续请求的修改。
      SetAttrRsp rsp(inode);
      // 检查最终快照能否使用本次提交版本。
      rsp.version = op.labelReturned(inode);
      return rsp;
    });
  }
  // 只有成功项才能触发缓存失效与属性事件。
  if (!hasError()) {
    // 所有者、组、权限或文件标志可能改变授权结论，按编号失效权限缓存。
    if (req.uid || req.gid || req.perm || req.iflags) op.aclCache().invalid(result.value()->stat.id);
    // 结合本项意图与最终属性收集变更事件。
    SetAttr::addEvent(op, req, result.value()->stat);
  }
  // 缓存处理结束后再允许请求协程读取结果。
  baton.post();
}

// 按类型逐项完成等待者，再由基类统一输出成功批次的事件。
void BatchedOp::finish(const Result<Inode> &result) {
  // 按入队总数统计本次批量大小，不扣除失败或重放请求。
  batchCnt.addSample(numReqs_);
  // 依次分发同步结果，保留各项自己的时间确认状态。
  for (auto &waiter : syncs_) {
    // 同步完成后该引用指向的等待对象可能随请求协程销毁。
    waiter.get().finish(*this, result);
  }
  // 再交付关闭结果并完成写会话相关的事件采集。
  for (auto &waiter : closes_) {
    // 每项独立选择历史结果、单项错误或批次快照。
    waiter.get().finish(*this, result);
  }
  // 对属性队列逐项执行成功后的权限缓存处理。
  for (auto &waiter : setattrs_) {
    // 通知后不再通过此引用读取请求。
    waiter.get().finish(*this, result);
  }
  // 最后确认创建和打开候选，此时各名字组的修改计数已稳定。
  for (auto &waiter : creates_) {
    // 每项使用自己的子文件响应，整批结果只决定提交成败。
    waiter.get().finish(*this, result);
  }
  // 各项事件已收集齐，基类只在成功时输出事件并追加追踪。
  Operation<Inode>::finish(result);
}

}  // namespace hf3fs::meta::server
