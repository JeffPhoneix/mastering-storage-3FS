#include "MgmtdTargetInfoLoader.h"

#include "common/utils/OptionalUtils.h"
#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {

// 加载操作的统计和日志共用此名称。
#define OP_NAME "LoadTargetInfo"

// 一次后台操作覆盖租约检查、逐页恢复和扫描结束后的补标记。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", OP_NAME, "bg"> {
  // 借用加载器跨轮保存的重建时间，用它标识哪一版管理数据已完成扫描。
  Op(SteadyTime &loadedLeaseStart)
      : loadedLeaseStart_(loadedLeaseStart) {}

  // 让操作日志能与目标加载任务对应。
  String toStringImpl() const final { return OP_NAME; }

  // 为当前主租约恢复目标信息，分页之间允许心跳和管理请求更新路由。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // 记录本轮开始时的本地租约起点，跨事务识别数据是否已重新加载。
    SteadyTime loadingLeaseStart;
    {
      // 读取完成标记前再次检查主节点身份，失去资格就返回错误。
      CO_RETURN_ON_ERROR(co_await ensureSelfIsPrimary(state));

      // 取当前数据快照，租约起点由管理数据重置时的单调时钟给出。
      auto dataPtr = state.loadData();
      // 已完整扫描过同一或更新的租约时，无需重复读取目标表。
      if (loadedLeaseStart_ >= dataPtr->leaseStartTs) {
        // 本轮没有待恢复的数据，直接结束并释放快照。
        co_return Void{};
      }

      // 固定本轮扫描对应的租约，后续每页都与它比较。
      loadingLeaseStart = dataPtr->leaseStartTs;
    }

    // 目标键按大端编号排序，从零号开始覆盖整个扫描范围。
    flat::TargetId startTid(0);
    // 每轮读取一页，直到存储层返回空页或中途出错。
    for (;;) {
      // 只读事务回调引用当前游标，重试仍从同一个目标号读取。
      auto handler = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::vector<flat::TargetInfo>> {
        // 从包含起始编号的键范围做快照读，存储层逐条解码目标记录。
        return state.store_.loadTargetsFrom(txn, startTid);
      };

      // 每页单独开启只读事务，等待期间不占写锁，各页也不共享同一份数据库快照。
      auto res = co_await withReadOnlyTxn(state, std::move(handler));
      // 读页或解码失败就退出，已发布的页保留，下轮仍从零开始。
      CO_RETURN_ON_ERROR(res);

      XLOG_OP_DBG(*this, "load {} targets starting from {}", res->size(), startTid);

      // 空页表示扫描结束，转入为无记录目标补齐初始化标记的阶段。
      if (res->empty()) break;
      // 下页从本页末条记录的后继编号开始，避免重复处理边界目标。
      startTid = flat::TargetId(res->back().targetId + 1);

      // 读页期间可能失去主租约，应用非空结果前先复查身份。
      CO_RETURN_ON_ERROR(co_await ensureSelfIsPrimary(state));

      {
        // 合并本页时与心跳慢路径、禁用请求和路由重建互斥，快速心跳仍可更新热数据。
        auto writerLock = co_await state.coScopedLock<"LoadTargetInfo">();
        {
          // 等锁后读取最新快照，不能直接沿用发起读事务时的路由。
          auto currentData = state.loadData();
          // 即使本机再次成为主节点，换届前的查询结果也不能用于新一轮数据。
          if (loadingLeaseStart != currentData->leaseStartTs) {
            // 丢弃当前页并结束本轮，不把未完成的租约记为已加载。
            co_return Void{};
          }
        }

        // 将一页的所有目标修改放入同一个副本，回调返回后统一发布。
        state.rcuUpdateData([&](MgmtdData &data) {
          // 对实际要修改的副本再次核对租约起点。
          if (loadingLeaseStart != data.leaseStartTs) {
            // 不匹配时跳过本页合并，返回范围仅限此回调。
            return;
          }
          // 逐条合并当前页的持久化信息，保留路由中其他目标的状态。
          for (auto &loaded : *res) {
            // 先保存目标号，后面会把整条记录移入更新回调。
            auto tid = loaded.targetId;
            // 只按目标号匹配当前目标表，不用库中的链号或公开状态重建成员关系。
            if (!data.routingInfo.getTargets().find(tid)) {
              // Orphan record: the target is not in any chain (e.g. left behind by old
              // versions or races). Ignore it instead of tripping DFATAL in updateTarget.
              XLOG_OP_WARN(*this, "TargetInfo of {} found in kv but target does not exist, ignore", tid);
              // 忽略这条孤立记录，继续恢复同页其余目标。
              continue;
            }
            // 回调持有读出的记录，在最新内存目标的副本上合并字段。
            auto updater = [this, loaded = std::move(loaded)](TargetInfo &ti) {
              // 本页发布后写回任务就能筛选该目标，无需等到整表扫描结束。
              ti.locationInitLoaded = true;
              // 单独记住库中节点，即使心跳已上报其他节点也保留这一比较依据。
              ti.persistedNodeId = loaded.nodeId;
              // 一并记录库中的可选盘号，使同节点换盘也能被识别。
              ti.persistedDiskIndex = loaded.diskIndex;
              XLOG_OP_DBG(*this,
                          "TargetInfo of {} loaded, nodeId={}, diskIndex={}",
                          loaded.targetId,
                          loaded.nodeId,
                          OptionalFmt(loaded.diskIndex));
              // 仅在内存缺少节点号时恢复整组位置，已有节点但盘号为空也不单独补盘号。
              if (!ti.base().nodeId) {
                // 恢复上次写入的节点归属，供路由定位目标。
                ti.base().nodeId = loaded.nodeId;
                // 盘号与节点取自同一条记录，避免混用不同位置的信息。
                ti.base().diskIndex = loaded.diskIndex;
                XLOG_OP_DBG(*this, "Fill TargetInfo of {}", loaded.targetId);
              }
              // Merge with max semantics (same as the heartbeat path): heartbeats or
              // DisableTarget may have already set a newer disabledTimestamp in memory,
              // do not roll it back to the persisted (older) one.
              // 只有库中的时间戳更大才采用其禁用状态，相等时保留内存值。
              if (ti.base().disabledTimestamp < loaded.disabledTimestamp) {
                // 同步恢复该时间对应的启用或禁用标志。
                ti.base().disabled = loaded.disabled;
                // 将状态时间推进到库中的值，后续心跳也按时间先后合并。
                ti.base().disabledTimestamp = loaded.disabledTimestamp;
              }
              // 存储层用读出的禁用时间填充此字段，内存时间若领先仍会触发补写。
              ti.base().disabledPersistTimestamp = loaded.disabledPersistTimestamp;
            };
            // 按目标号复制、修改并替换路由条目，页末释放写锁再读下一页。
            data.routingInfo.updateTarget(tid, std::move(updater));
          }
        });
      }
    }

    // 空页也要在等写锁前复查主节点身份，锁内另用重建时间识别数据切换。
    CO_RETURN_ON_ERROR(co_await ensureSelfIsPrimary(state));

    {
      // 持写锁完成全表收尾，使初始化标记和本轮进度在下一写者进入前就绪。
      auto writerLock = co_await state.coScopedLock<"LoadTargetInfo">();
      {
        // 重新取快照，覆盖最后一次读页至取得写锁之间的路由变化。
        auto currentData = state.loadData();
        // 若服务已按新租约重建，旧扫描无法证明新目标在库中没有记录。
        if (loadingLeaseStart != currentData->leaseStartTs) {
          // 不更新加载标记，后续周期按新的重建时间重新扫描。
          co_return Void{};
        }
      }

      // 一次发布剩余目标的初始化标记，避免逐个暴露收尾进度。
      state.rcuUpdateData([&](MgmtdData &data) {
        // 在收尾副本上核对扫描所属的租约。
        if (loadingLeaseStart != data.leaseStartTs) {
          // 不匹配则不改任何目标，返回到外层持锁代码。
          return;
        }
        // 先收集编号，避免遍历目标表时又通过 updateTarget 替换表内容。
        std::vector<flat::TargetId> targetIds;
        // 按当前表大小预留空间，容纳本次收尾要检查的全部编号。
        targetIds.reserve(data.routingInfo.getTargets().size());
        // 遍历收尾时仍在路由中的目标，包括扫描未读到的编号。
        for (const auto &[tid, _] : data.routingInfo.getTargets()) {
          // 只复制稳定的编号，更新时再从副本取最新条目。
          targetIds.push_back(tid);
        }
        // 逐个检查哪些目标还没有取得持久化基准。
        for (auto tid : targetIds) {
          // 更新回调只负责补标记，保留心跳已经提供的位置和状态。
          auto updater = [this](TargetInfo &ti) {
            // 跳过已按页恢复或创建时已标明无旧记录的目标。
            if (!ti.locationInitLoaded) {
              // 未读到记录也解除写回限制，是否首次写入仍取决于位置或启停时间有无差异。
              ti.locationInitLoaded = true;
              XLOG_OP_DBG(*this, "TargetInfo of {} not found in kv", ti.base().targetId);
            }
          };
          // 将补齐的标记写回目标表，供下一轮持久化筛选读取。
          data.routingInfo.updateTarget(tid, std::move(updater));
        }
      });
      // Incomplete scans must remain retryable, even if the same lease recovers.
      // 直到全部页面和收尾都处理完才记录租约起点，之前的错误不会阻止重扫。
      loadedLeaseStart_ = loadingLeaseStart;
    }

    // 此次加载流程结束，后续周期会根据完成标记判断是否需要再读。
    co_return Void{};
  }

  // 引用由外层加载器持有，单次操作销毁后完成标记仍在。
  SteadyTime &loadedLeaseStart_;
};
}  // namespace
// 运行器保留这个加载器，使完成标记能跨周期复用。
MgmtdTargetInfoLoader::MgmtdTargetInfoLoader(MgmtdState &state)
    : state_(state) {}

// 由后台运行器按目标加载周期调用，先判断是否允许本机恢复数据。
CoTask<void> MgmtdTargetInfoLoader::run() {
  // 把跨轮完成标记传给本轮操作，分页游标则只存在于本轮协程中。
  Op op(loadedLeaseStart);
  // 通过后台操作入口调用加载逻辑并传回读事务或身份检查错误。
  auto handler = [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); };

  // 等待主节点检查和加载操作结束，期间被引用的操作对象仍在当前协程内。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 本轮错误只记入日志，下一周期按未完成的租约重新判断。
  if (res.hasError()) {
    // 未持有主租约是正常跳过，读取或解码等其他错误按失败记录。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOG_OP_INFO(op, "self is not primary, skip");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  }
}
}  // namespace hf3fs::mgmtd
