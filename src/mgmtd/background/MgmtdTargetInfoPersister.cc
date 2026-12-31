#include "MgmtdTargetInfoPersister.h"

#include <map>

#include "common/utils/OptionalUtils.h"
#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {

// 目标写回的操作统计和日志共用此名称。
#define OP_NAME "PersistTargetInfo"

// 将候选筛选、事务提交和内存确认归入同一轮后台操作。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", OP_NAME, "bg"> {
  // 用目标持久化任务名标识事务及回填日志。
  String toStringImpl() const final { return OP_NAME; }

  // 从服务快照挑选一批待写目标，提交后只确认仍属于原租约和原链版本的记录。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // 候选需要跨越事务等待期，因此同时保存目标副本和选取时的链版本。
    struct Candidate {
      // 持有将要写入键值库的完整记录，心跳后续更新不会改变它。
      flat::TargetInfo info;
      // 用链版本辨别同一目标号被移除后又重新加入的情况。
      flat::ChainVersion chainVersion;
    };

    // 只收集本轮批次，后续周期重新从最新路由计算差异。
    std::vector<Candidate> candidates;
    // 本地单调时间标识管理数据的重建轮次，提交后据此核对内存。
    SteadyTime leaseStartTs;
    // 租约记录中的 UTC 起点用于核对库中主租约，不能与本地单调时间混用。
    UtcTime expectedLeaseStart;
    {
      // The lease slot and MgmtdData are not one atomic snapshot. Read the lease first:
      // bootstrap publishes the data before clearing the bootstrapping flag, so a trusted
      // lease is never paired with stale pre-bootstrap data.
      // 先读取独立发布的租约槽，确认主节点初始化阶段是否已经结束。
      auto leasePtr = state.loadLease();
      // 正在加载管理数据或缺少租约时，没有可用于写回的可靠基准。
      if (leasePtr->bootstrapping || !leasePtr->lease) {
        // 放弃本轮，等待运行器在后续周期重新取快照。
        co_return Void{};
      }
      // 固定候选所属的租约起点，事务重试时也沿用该值。
      expectedLeaseStart = leasePtr->lease->leaseStart;
      // 在检查租约槽之后取得路由快照，筛选期间无需占用写锁。
      auto dataPtr = state.loadData();
      // 保存这份管理数据的本地起点，防止把旧事务结果回填到新数据。
      leaseStartTs = dataPtr->leaseStartTs;
      // 从同一路由快照读取目标和链版本，避免两者跨越一次成员变更。
      const auto &ri = dataPtr->routingInfo;
      // 逐个比较目标当前值与上次确认的值，收满一批即停止。
      for (const auto &[tid, ti] : ri.getTargets()) {
        // Do not persist anything before the initial load applied the persisted info to this
        // target: storeTargetInfo stores the whole record, persisting too early would overwrite
        // the persisted location in kv with an unknown (empty) one.
        // 等加载器确认旧记录或新建路径确认无旧记录后才允许整条覆盖。
        if (!ti.locationInitLoaded) continue;
        // 只有已知节点且节点或盘号不同才因位置入选，未知节点不会单独触发写入。
        bool locationDirty = ti.base().nodeId &&
                             (ti.persistedNodeId != ti.base().nodeId || ti.persistedDiskIndex != ti.base().diskIndex);
        // 启停决定的 UTC 时间与已确认值不同就要写回，即使目标还没有节点号。
        bool disabledDirty = ti.base().disabledTimestamp != ti.base().disabledPersistTimestamp;
        // 两类字段均无需写回时不占用本轮批次名额。
        if (!locationDirty && !disabledDirty) continue;

        // 按目标记录中的链号查找版本，供事务内复核成员变化。
        auto *chain = ri.chains().find(ti.base().chainId);
        // 缺少所属链就无法核实版本，本轮跳过该目标。
        if (!chain) continue;
        // 复制目标与链版本，释放路由快照后仍能使用这组对应值。
        candidates.push_back({ti.base(), chain->chainVersion});
        // 只在待写副本上将确认时间对齐到状态时间，内存确认要等提交成功。
        candidates.back().info.disabledPersistTimestamp = candidates.back().info.disabledTimestamp;
        // 加入候选后才检查条数上限，配置为零时仍会选入第一个符合条件的目标。
        if (static_cast<int>(candidates.size()) >= state.config_.target_info_persist_batch()) break;
      }
    }

    // 没有可写目标时无需开启读写事务。
    if (candidates.empty()) {
      // 直接结束本轮，不改变路由版本或任何目标的确认时间。
      co_return Void{};
    }

    // The snapshot above is taken lock-free, so a candidate may be concurrently removed by
    // UpdateChain(REMOVE), whose txn clears the target record and erases the target from the
    // chain record. Blindly storing would then resurrect the record as an orphan in kv.
    // Instead of serializing with writerMu_ (too coarse: it would block heartbeats and admin
    // ops for the whole txn duration), validate inside the txn with conflict-adding
    // (non-snapshot) reads: fdb serializes us against the REMOVE txn, and if it commits first
    // our retried handler re-reads the up-to-date state and skips the removed target.
    // 在同一事务内核对租约、读取链版本并写入目标，返回本次尝试实际写入的子集。
    auto handler = [&](kv::IReadWriteTransaction &txn) -> CoTryTask<std::vector<Candidate>> {
      // Local to the handler: a retried txn must re-validate from scratch.
      // 每次重试重新收集通过校验的目标，避免把前次未提交的条目带入回填。
      std::vector<Candidate> persisted;
      // 按整批候选数预留空间，校验未通过的目标不会加入结果。
      persisted.reserve(candidates.size());
      // 即使关闭通用写租约校验，也用普通读核对主节点和任期，使并发改租约能触发冲突。
      auto leaseRes = co_await state.store_.loadMgmtdLeaseInfo(txn);
      // 读取租约失败交给事务封装处理，不能当作租约记录不存在。
      CO_RETURN_ON_ERROR(leaseRes);
      // 查不到租约时无法确认写入权限，整批都不写。
      if (!leaseRes->has_value()) {
        XLOG_OP_INFO(*this, "no lease in kv, skip persisting");
        // 返回空集合，外层不会回填任何目标。
        co_return persisted;
      }
      // 主节点必须仍是本机且租约起点相同，排除本机失主后重新当选的情况。
      if ((*leaseRes)->primary.nodeId != state.selfId() || (*leaseRes)->leaseStart != expectedLeaseStart) {
        XLOG_OP_INFO(*this,
                     "lease changed while persisting, skip: primary={}, leaseStart={}, expected leaseStart={}",
                     (*leaseRes)->primary.nodeId,
                     (*leaseRes)->leaseStart,
                     expectedLeaseStart);
        // 放弃旧租约的整批候选，后续周期从新快照重新筛选。
        co_return persisted;
      }

      // Candidates often share chains; read each chain at most once per txn attempt. The
      // read-conflict range on a chain key is established by the first read anyway.
      // 按链号缓存本次事务的查询结果，空值也缓存，重试时重新建立。
      std::map<flat::ChainId, std::optional<flat::ChainInfo>> chainCache;
      // 逐个验证原候选，同批中一条链失效不妨碍其他链写回。
      for (const auto &candidate : candidates) {
        // 取筛选时固定的目标副本，避免混入事务等待期间的新心跳。
        const auto &ti = candidate.info;
        // Chain version is the persisted generation of target membership. Validating it
        // catches REMOVE+ADD ABA even when the same target id becomes a member again.
        // 先看本次尝试是否已经读过该目标所属的链。
        auto it = chainCache.find(ti.chainId);
        // 只有该链首次出现才访问键值库并建立读冲突范围。
        if (it == chainCache.end()) {
          // 显式关闭快照读，让并发修改链记录的事务可使本次提交冲突并重试。
          auto chainRes = co_await state.store_.loadChainInfo(txn, ti.chainId, /*snapshot=*/false);
          // 链读取或解码出错会中止整次尝试，不能仅跳过当前目标。
          CO_RETURN_ON_ERROR(chainRes);
          // 保存查到的链或缺失结果，供同链后续目标复用。
          it = chainCache.emplace(ti.chainId, std::move(*chainRes)).first;
        }
        // 使用本事务读到的链版本核对筛选时的内存版本。
        const auto &chain = it->second;
        // 链消失或版本不符都说明旧候选不再可靠，即使目标号重新出现也不能写。
        if (!chain.has_value() || chain->chainVersion != candidate.chainVersion) {
          XLOG_OP_DBG(*this,
                      "chain {} of target {} changed while persisting (version {} -> {}), skip this round",
                      ti.chainId,
                      ti.targetId,
                      candidate.chainVersion.toUnderType(),
                      chain.has_value() ? chain->chainVersion.toUnderType() : 0);
          // 仅略过当前候选，保留其他已通过校验的目标。
          continue;
        }

        // The version check above is sufficient to avoid resurrecting records cleared by
        // UpdateChain(REMOVE): REMOVE clears the record, erases the in-memory target and bumps
        // chainVersion in one txn, so a removed candidate always fails the check. Do not
        // additionally require chain membership here: a target FORCE_REMOVEd from its chain
        // before its first persist (e.g. an EC resync backup target of an empty chain, gone
        // before any heartbeat reports its location) stays in memory with no kv record, and
        // skipping it would leave disabledPersistTimestamp forever behind, wedging
        // DisableTarget waiters.
        // 版本匹配即写整条记录，允许强制移出链但仍保留目标信息的副本确认禁用。
        CO_RETURN_ON_ERROR(co_await state.store_.storeTargetInfo(txn, ti));
        // 先记入待提交结果，只有事务成功后这条记录才可用于内存确认。
        persisted.push_back(candidate);
      }
      // 回调交回通过校验的子集，事务封装随后负责提交。
      co_return persisted;
    };

    // 在写锁外等待提交，重试沿用原候选并重新校验，启用通用写租约校验时还会先检查租约期限。
    auto res = co_await withReadWriteTxn(state, std::move(handler));
    // 最终失败时不更新内存确认值，下一轮仍可根据差异重新写入。
    CO_RETURN_ON_ERROR(res);
    // 租约不符或所有候选都被过滤时，没有需要确认的目标。
    if (res->empty()) {
      // 跳过写锁和路由副本发布，结束本轮。
      co_return Void{};
    }

    // 提交后才与心跳慢路径和管理操作互斥，在最新路由上合并确认值。
    auto writerLock = co_await state.coScopedLock<"PersistTargetInfo">();
    // Under writerMu_ the lease slot and MgmtdData are mutually consistent.
    // 持锁后重新读取租约槽，检查事务等待期间是否发生切换。
    auto leasePtr = state.loadLease();
    // 在最新路由副本上回填确认字段，保留筛选后到达的业务更新。
    state.rcuUpdateData([&](MgmtdData &data) {
      // 同时检查数据重建时间、初始化状态及租约起点，任一不符都放弃整批回填。
      if (leaseStartTs != data.leaseStartTs || leasePtr->bootstrapping || !leasePtr->lease ||
          leasePtr->lease->leaseStart != expectedLeaseStart) {
        // The lease changed while persisting: MgmtdTargetInfoLoader is (re)loading the
        // persisted info, do not clobber the freshly loaded data with our stale snapshot.
        XLOG_OP_INFO(*this, "lease changed while persisting, skip in-memory update");
        // 退出回调只跳过确认，已提交的写入仍在库中，管理数据重建后由加载器重新读取。
        return;
      }
      // 同批确认共用一个单调时间，供链更新器判断是否晚于上轮扫描。
      auto steadyNow = SteadyClock::now();
      // 仅处理事务最终成功返回的子集，跳过的候选不能被误标为已写入。
      for (const auto &persisted : *res) {
        // 以实际提交的副本为准，即使当前目标已收到更新的心跳。
        const auto &info = persisted.info;
        // 从最新目标表重新查找，提交成功后该编号仍可能被删除或复用。
        auto *target = data.routingInfo.getTargets().find(info.targetId);
        // 重新查原链，以便发现提交至取得写锁之间的链版本变化。
        auto *chain = data.routingInfo.chains().find(info.chainId);
        // 目标须存在、已初始化、仍归原链且链版本相同，才能接受本次确认。
        if (!target || !target->locationInitLoaded || target->base().chainId != info.chainId || !chain ||
            chain->chainVersion != persisted.chainVersion) {
          // Removed after our txn committed. REMOVE's clear is serialized after our store by
          // fdb, or the target was removed and re-added; just skip the stale bookkeeping update.
          XLOG_OP_INFO(*this, "target {} changed while persisting, skip in-memory update", info.targetId);
          // 跳过失效的确认，继续核对同批其余记录。
          continue;
        }
        // 按编号更新最新目标副本，避免把整份旧候选覆盖到当前路由上。
        data.routingInfo.updateTarget(info.targetId, [&](auto &ti) {
          // 记录实际写入的节点，若当前节点已变更，下轮仍能发现差异。
          ti.persistedNodeId = info.nodeId;
          // 盘号与已写节点成对保存，保留可能为空的原值。
          ti.persistedDiskIndex = info.diskIndex;
          // Only record what has been persisted, never write back disabledTimestamp itself:
          // the persisted* fields must reflect the kv content, while disabledTimestamp is
          // owned by heartbeat/DisableTarget.
          // 只回填本次写入的时间，管理客户端确认禁用和存储端确认启用都要求它与当前启停时间相等。
          ti.base().disabledPersistTimestamp = info.disabledTimestamp;
          // 把持久化确认标为关键变化，即使链内容没变也能触发路由版本检查。
          ti.importantInfoChangedTime = steadyNow;
          XLOG_OP_INFO(*this,
                       "TargetInfo of {} persisted, nodeId={}, diskIndex={}, disabledTimestamp={}",
                       info.targetId,
                       info.nodeId,
                       OptionalFmt(info.diskIndex),
                       info.disabledTimestamp);
        });
        // 刷新目标热时间，让链更新器按新的时间重新检查所属链。
        state.hotData_.getOrCreateTarget(info.targetId).setSteadyTs(steadyNow);
        // 直接登记待升版，即使链尚未重算，版本更新任务也能让按版本拉取的读者看到确认值。
        data.routingInfo.routingInfoChanged = true;
      }
    });

    // 本轮提交与回填检查结束，客户端仍需等路由刷新才能观察到结果。
    co_return Void{};
  }
};
}  // namespace
// 后台运行器复用服务状态，每轮候选则由操作重新选取。
MgmtdTargetInfoPersister::MgmtdTargetInfoPersister(MgmtdState &state)
    : state_(state) {}

// 按目标持久化周期发起一轮写回。
CoTask<void> MgmtdTargetInfoPersister::run() {
  // 操作上下文随本轮协程存活，覆盖事务重试及提交后的回填。
  Op op;
  // 以后台身份执行写回，向外层传递最终事务结果。
  auto handler = [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); };

  // 先检查本机主节点身份，事务内仍须复核候选所属租约。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 写回失败由本轮记录，持久化进度仍由下轮对比确认字段判断。
  if (res.hasError()) {
    // 未持有效主租约时正常跳过，其他错误记录为持久化失败。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOG_OP_INFO(op, "self is not primary, skip");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  }
}
}  // namespace hf3fs::mgmtd
