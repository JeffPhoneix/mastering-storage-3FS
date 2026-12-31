#include "storage/service/ReliableForwarding.h"

#include <optional>

#include "common/app/ApplicationBase.h"
#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "fbs/storage/Common.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"
#include "storage/service/TargetMap.h"

namespace hf3fs::storage {
namespace {

// 计量一次带重试的完整转发，链尾无需发送也记为正常结束。
monitor::OperationRecorder reliableForwardRecorder("storage.reliable_forward", std::nullopt, /*recordErrorCode=*/true);
// 单独记录为同步后继补读整块的耗时和错误。
monitor::OperationRecorder sycingReadRecorder("storage.syncing_read", std::nullopt, /*recordErrorCode=*/true);
// 记录单跳查址、发送和应答检查，前面的本地补读另计。
monitor::OperationRecorder updateRemoteRecorder("storage.update_remote", std::nullopt, /*recordErrorCode=*/true);

// 按本地目标累计普通后继应答中的操作长度，采样时尚未核对其余项的提交链版本。
monitor::CountRecorder forwardWriteBytes("storage.forward.write_bytes");
// 按操作采样普通转发长度，读锁项不进入分布。
monitor::DistributionRecorder forwardWriteDist("storage.forward.write_dist");
// 同步后继可能接收整块，实际应答字节数与原始局部写长度可能不同。
monitor::CountRecorder forwardSyncingBytes("storage.forward.syncing_bytes");
// 单独统计发往同步中后继的操作长度分布。
monitor::DistributionRecorder forwardSyncingDist("storage.forward.syncing_dist");

// 后台单块任务只对这些错误释放资源后再试，前台转发另有持锁重试逻辑。
bool isForwardingBackpressure(status_code_t code, bool resync) {
  // 拒绝和过期都视作背压，带宽限流仅在重同步路径加入这一类。
  return code == RPCCode::kRequestRefused || code == RPCCode::kRequestExpired ||
         (resync && code == StorageClientCode::kBandwidthThrottled);
}

// 按错误码归类准入拒绝，来源也可能是发送端为同步后继补读时的本地限流。
bool isForwardingAdmissionRejection(status_code_t code, bool resync) {
  // 访问被拒也属于准入失败，但后台不会像处理暂时背压那样反复尝试。
  return code == StatusCode::kAccessDenied || isForwardingBackpressure(code, resync);
}

}  // namespace

using namespace std::chrono_literals;

// 转发依赖由组件集合初始化，此处没有额外启动步骤。
Result<Void> ReliableForwarding::init() { return Void{}; }

// 转发直接运行于调用者协程，本组件没有独立线程可等待。
Result<Void> ReliableForwarding::stopAndJoin() { return Void{}; }

// 为重同步和校验修复逐次调用单块任务，让每轮等待发生在任务释放资源之后。
CoTryTask<void> ReliableForwarding::retryResyncChunk(const Target &target,
                                                     const std::atomic<bool> &workerStopping,
                                                     folly::Function<CoTryTask<void>()> attempt) {
  // 保存起始链号和版本，后续只能向这条链原定的同步对象重试。
  const auto chain = target.vChainId;
  // Replication failure retries can use long delays. QoS capacity can free up as soon
  // as a single update completes, so retry it more promptly.
  // 首次等待最多一百毫秒，单次最多一秒，总预算取共享转发配置。
  ExponentialBackoffRetry retry(std::min(config_.retry_first_wait().asMs(), 100ms),
                                std::min(config_.retry_max_wait().asMs(), 1000ms),
                                config_.retry_total_time().asMs());
  // 从退避器的起始时刻计算固定期限，每轮执行和等待都消耗同一预算。
  const auto retryDeadline = retry.getStartTime() + retry.getMaxRetryTime();
  // 工作线程或转发器任一方停止时都不再开始新一轮。
  while (!workerStopping && !stopped_) {
    // 每次调用 forwardOnce 都先持锁重查源块，仍需转发才申请通道并分配新请求号。
    auto result = co_await attempt();
    // 成功或非暂时错误直接结束，只有拒绝、过期和重同步限流会继续。
    if (result || !isForwardingBackpressure(result.error().code(), true)) {
      co_return result;
    }
    // The attempt has released the source chunk lock, channel, and RDMA scratch buffer.
    // 单次任务已经返回，此时退避不会占着源块锁、通道和临时读缓冲。
    const auto delay = retry.getWaitTime();
    // 退避器不给出下一段等待时间时，保留最后一次实际失败原因。
    if (delay.count() == 0) {
      co_return result;
    }
    // 将等待期限截到总预算内，工作线程置位停止标志本身不会唤醒这次路由等待。
    co_await components_.targetMap.waitForChainVersionChange(chain,
                                                             std::min(retryDeadline, SteadyClock::now() + delay));
    // 即使刚被路由变化唤醒，也要先确认还来得及发起下一次尝试。
    if (SteadyClock::now() >= retryDeadline) {
      co_return result;
    }

    // 以原链版本严格查询，防止后台任务沿变更后的链继续搬运数据。
    auto current = components_.targetMap.getByChainId(chain);
    // 链版本失配、目标离线等查询错误直接交回后台任务。
    CO_RETURN_ON_ERROR(current);
    // 即使版本相同，也要核对本地实例、后继是否存在、后继编号和公开状态。
    if ((*current)->storageTarget != target.storageTarget || !(*current)->successor || !target.successor ||
        (*current)->successor->targetInfo.targetId != target.successor->targetInfo.targetId ||
        (*current)->successor->targetInfo.publicState != target.successor->targetInfo.publicState) {
      // 同步对象发生变化后要求上层重新决定任务，不能沿用旧回调继续。
      co_return makeError(StorageClientCode::kRoutingVersionMismatch, "resync target changed between attempts");
    }
  }
  // 停止信号使循环退出时报告拒绝，避免上层将未完成的同步记作成功。
  co_return makeError(RPCCode::kRequestRefused, "resync forwarding is stopping");
}

// 在同一个本地存储实例上重试转发，允许普通写随路由更新重新选择后继。
CoTask<IOResult> ReliableForwarding::forwardWithRetry(ServiceRequestContext &requestCtx,
                                                      const UpdateReq &req,
                                                      TargetPtr &target,
                                                      CommitContext &commitCtx,
                                                      bool allowOutdatedChainVer /* = true */) {
  // 记录整段转发的起点，让失败日志包含此前各轮等待时间。
  auto startTime = RelativeTime::now();
  // 一次计时覆盖所有尝试，单跳发送另由 doForward 记录。
  auto recordGuard = reliableForwardRecorder.record();

  // A new route can change the successor. The local locks and prepared writes belong to the same target throughout.
  // 将发送前和退避期间的查表规则放在一起，两处都可能更新调用者的目标指针。
  auto refreshTarget = [&]() -> Result<Void> {
    // 普通写可忽略请求与本地链版本的差异，严格模式要求相等并传播查询错误。
    CHECK_RESULT(current, components_.targetMap.getByChainId(req.payload.key.vChainId, allowOutdatedChainVer));
    // 已持有的块锁和待提交数据属于原存储实例，只有路由快照可以替换。
    if (target && current->storageTarget != target->storageTarget) {
      // 本地实例变更时立即终止，避免在另一实例上提交先前准备的写。
      return makeError(StorageClientCode::kRoutingError, "local storage target changed during forwarding");
    }
    // 交给调用方持有新快照，后续取后继和链版本都基于它。
    target = std::move(current);
    return Void{};
  };

  // 为本次转发固定初始间隔、单次上限和总预算，后续取值按倍数增长。
  ExponentialBackoffRetry retry(config_.retry_first_wait().asMs(),
                                config_.retry_max_wait().asMs(),
                                config_.retry_total_time().asMs());
  // 只缓存紧邻上一轮的准入拒绝，预算耗尽时可保留完整的逐项错误。
  std::optional<IOResult> lastAdmissionRejection;
  // 首次尝试编号为零，每次重新发送递增并在轮首检查停服。
  for (uint32_t retryCount = 0; !stopped_; ++retryCount) {
    // 剩余预算不超过首次间隔的一半时取零，未缓存准入拒绝时仍可用零毫秒超时参数尝试转发。
    auto waitTime = retry.getWaitTime();
    // 上次明确被拒且没有等待预算时不再发起一次零超时尝试。
    if (waitTime.count() == 0 && lastAdmissionRejection) {
      // 从保存的整批响应中挑出实际错误，避免只记录同批中止。
      recordGuard.reportWithCode(findBatchError(*lastAdmissionRejection)->code());
      // 原样交回最后一次准入拒绝，保留每个操作的错误信息。
      co_return std::move(*lastAdmissionRejection);
    }

    // 每轮发送前重新解析目标，避免把请求交给已经移出的后继。
    auto targetResult = refreshTarget();
    // 查询失败或本地实例变化时没有安全的转发目标。
    if (UNLIKELY(targetResult.hasError())) {
      // 记录本轮查表错误，覆盖此前可能出现的网络错误。
      recordGuard.reportWithCode(targetResult.error().code());
      // 按原请求项数扩展路由错误，调用方可逐项对齐提交上下文。
      co_return list_make_error(req.payload, makeError(std::move(targetResult.error())));
    }

    // 固定本次发送所见的链版本，退避期间据此发现路由变化。
    const auto forwardedChain = target->vChainId;
    // 等待一跳完成并回填提交版本，普通更新此时仍持有本地块锁。
    auto ioResult = co_await forward(req, retryCount, target, commitCtx, waitTime);
    // 单跳将混合结果统一为失败，因此首项长度有值即可确认整批成功。
    if (LIKELY(bool(ioResult.lengthInfo))) {
      recordGuard.succ();
      // 把后继确认结果交给执行层继续核对版本与校验和，本层不提交本地写。
      co_return ioResult;
    }

    // 优先取非同批中止的错误码，防止真正的拒绝原因被首项掩盖。
    auto code = findBatchError(ioResult)->code();
    // 没有后继表示已到链尾，普通写可继续走本地提交流程。
    if (code == StorageCode::kNoSuccessorTarget) {
      // 虽然通过错误码传递链尾标记，转发操作本身不计失败。
      recordGuard.succ();
      // handleUpdate 把标记转为成功，两个后台 forwardOnce 则按 lengthInfo 错误返回。
      co_return ioResult;
    }

    // 按请求是否源自重同步任务解释带宽限制，并识别其他准入拒绝。
    const bool admissionRejected = isForwardingAdmissionRejection(code, req.options.fromResyncWorker);
    // 严格版本的后台同步遇到准入拒绝立即退出内层重试，先释放单块任务资源。
    if (!allowOutdatedChainVer && req.options.fromResyncWorker && admissionRejected) {
      // The worker releases its source-side resources and retries only transient backpressure.
      // 记录本轮拒绝，外层只会重新尝试其中的暂时背压。
      recordGuard.reportWithCode(code);
      co_return ioResult;
    }

    // 严格模式不能改走新链，收到路由版本冲突就交由后台任务处理。
    if (!allowOutdatedChainVer && code == StorageClientCode::kRoutingVersionMismatch) {
      XLOGF(ERR,
            "forwarding routing version mismatch, req {}, target {}, result {}, elapsed {}",
            req,
            *target,
            ioResult,
            (RelativeTime::now() - startTime).asMs());
      // 保留版本冲突错误，避免继续等待消耗本轮预算。
      recordGuard.reportWithCode(code);
      co_return ioResult;
    }

    // 访问时间条件冲突或空间不足时停止重发，避免继续使用本批候选块。
    if (shouldDiscardWrites(code)) {
      auto msg = fmt::format("successor rejected batch, req {}, target {}, result {}, elapsed {}",
                             req,
                             *target,
                             ioResult,
                             (RelativeTime::now() - startTime).asMs());
      // 空间不足记为错误，访问时间戳冲突仅记录警告。
      if (code == StorageClientCode::kNoSpace) {
        XLOG(ERR, msg);
      } else {
        XLOG(WARN, msg);
      }
      recordGuard.reportWithCode(code);
      // handleUpdate 会等待丢弃作业完成，丢弃本身失败时以清理错误覆盖转发错误。
      co_return ioResult;
    }

    // A replica that already persisted the update retries in place within its forwarding budget.
    // An admission rejection can be returned as-is when that budget expires.
    // 准入拒绝本身不说明路由过期，只有其他可重试错误才请求刷新。
    if (!admissionRejected) {
      // 原子累加刷新请求，组件侧取走并清零后触发管理客户端刷新。
      components_.refreshRoutingInfoFlag.fetch_add(1, std::memory_order_acq_rel);
    }

    // 若本轮已使用零等待值仍失败，就以本轮错误结束转发。
    if (waitTime.count() == 0) {
      // 非准入故障耗尽预算且未开启故障注入时触发严重诊断。
      XLOGF_IF(DFATAL,
               !admissionRejected && !requestCtx.debugFlags.faultInjectionEnabled(),
               "forwarding timeout with error, req {}, target {}, result {}, elapsed {}",
               req,
               *target,
               ioResult,
               (RelativeTime::now() - startTime).asMs());
      // 上报真实错误码，避免统一改成超时而丢失后继的失败原因。
      recordGuard.reportWithCode(code);
      co_return ioResult;
    }

    // 重新读取热更新的首次等待间隔，控制本轮路由复查频率。
    const auto checkInterval = config_.retry_first_wait().asMs();
    // 按状态码所属类别识别 RPC 错误，决定是否缩短下一轮等待。
    const bool rpcError = StatusCode::typeOf(code) == StatusCodeType::RPC;
    // RPC 错误按首次间隔等待，其余按本轮额度等待，两者都从尝试结束后另行计时。
    const auto delay = rpcError ? checkInterval : waitTime;
    // 仅为非 RPC 且非准入类故障记录常规重试警告。
    XLOGF_IF(WARNING,
             !rpcError && !admissionRejected,
             "waiting before next retry, req {}, target {}, error {}, waitTime {}, elapsed {}",
             req,
             *target,
             ioResult,
             delay,
             (RelativeTime::now() - startTime).asMs());
    // 只有本轮明确被拒，下一轮才可以直接返回这次拒绝。
    if (admissionRejected) {
      // 移交整批结果，保留各项原始状态供预算耗尽时返回。
      lastAdmissionRejection = std::move(ioResult);
    } else {
      // 后来的故障已改变失败原因，清掉过时的准入拒绝记录。
      lastAdmissionRejection.reset();
    }
    // 固定本轮结束时刻，反复检查路由不会重置等待时长。
    const auto deadline = SteadyClock::now() + delay;
    // 每次唤醒重取单调时间，期限到达或停服都会结束等待。
    for (auto now = SteadyClock::now(); now < deadline && !stopped_; now = SteadyClock::now()) {
      // 先复查当前快照，捕获发送期间已经发生的目标变更。
      auto current = refreshTarget();
      // 等待期间失去本地目标或严格版本失配时无需继续睡眠。
      if (UNLIKELY(!current)) {
        recordGuard.reportWithCode(current.error().code());
        // 以最新查询错误结束整批，避免下一轮使用失效快照。
        co_return list_make_error(req.payload, makeError(std::move(current.error())));
      }
      // 链版本改变或后继消失时提前结束退避，交给外层重新判断是否已到链尾。
      if (target->vChainId != forwardedChain || !target->successor) {
        break;
      }

      // Wake on publication, including a change between this lookup and registering the wait.
      // Bound each wait so shutdown and loss of a successor at the same version are still observed.
      // 路由表先订阅再检查版本，每次等待受本轮期限和至少一毫秒的复查间隔约束。
      co_await components_.targetMap.waitForChainVersionChange(forwardedChain,
                                                               std::min(deadline, now + std::max(1ms, checkInterval)));
    }
  }

  // 停服可能早于首次查表，生成拒绝信息时需允许目标指针为空。
  auto msg = fmt::format("req is refused because of stopping, req {}, target {}",
                         req,
                         target ? fmt::to_string(*target) : "null");
  XLOG(ERR, msg);
  // 将停服退出单独记为请求拒绝。
  recordGuard.reportWithCode(RPCCode::kRequestRefused);
  // 每个请求项都返回拒绝，调用方据此结束本次更新。
  co_return list_make_error(req.payload, makeError(RPCCode::kRequestRefused, std::move(msg)));
}

// 处理链尾并把后继确认的块版本和链版本逐项带回本地提交阶段。
CoTask<IOResult> ReliableForwarding::forward(const UpdateReq &req,
                                             uint32_t retryCount,
                                             TargetPtr &target,
                                             CommitContext &commitCtx,
                                             std::chrono::milliseconds timeout) {
  // 当前快照中没有后继时无需构造远程请求。
  if (!target->successor.has_value()) {
    // use the latest chain version.
    // 只把本轮快照的链版本写入各项，块提交版本沿用上下文当前值。
    LIST_FOREACH(commit, commitCtx) { commit->commitIO.commitChainVer = target->vChainId.chainVer; }
    // 用专用标记通知执行层按链尾处理，避免伪造后继的校验和。
    co_return list_make_error(req.payload, makeError(StorageCode::kNoSuccessorTarget));
  }

  // 只有存在后继时才准备发送数据，单次调用使用当前目标快照。
  auto ioResult = co_await doForward(req, retryCount, *target, commitCtx, timeout);
  // 失败时直接保留错误，不能拿失败响应覆盖准备好的提交信息。
  if (ioResult.lengthInfo) {
    // 将已核对项数的应答与原提交上下文按相同顺序配对。
    LIST_FOREACH_ZIP(result, ioResult, commit, commitCtx) {
      // 本地提交前还要由执行层比对此版本和本地更新版本。
      commit->commitIO.commitVer = result->commitVer;
      // use successor's chain version.
      // 沿复制链向前传递后继确认的提交链版本。
      commit->commitIO.commitChainVer = result->commitChainVer;

      // 逐项检查后继是否已使用更新的链版本，首项通过不代表其余项也通过。
      if (result->commitChainVer > target->vChainId.chainVer) {
        // the remote obtains a higher chain version, and the local need to obtain the latest version by retry.
        auto msg = fmt::format("the remote obtains a higher chain version {} > current {}, req {}",
                               commit->commitIO.commitChainVer,
                               target->vChainId.chainVer,
                               req);
        XLOGF(WARNING, "{}", msg);
        // 整批报错但不回滚已写入的版本，后续若改走链尾，执行层仍会核对块提交版本。
        co_return list_make_error(req.payload, makeError(StorageCode::kChainVersionMismatch, std::move(msg)));
      }
    }
  }
  // 返回原始单跳结果，交给外层区分成功、重试和不可重试错误。
  co_return ioResult;
}

// 为当前后继构造一份独立更新请求，按需补读整块并核实应答能否用于本地提交。
CoTask<IOResult> ReliableForwarding::doForward(const UpdateReq &req,
                                               uint32_t retryCount,
                                               const Target &target,
                                               CommitContext &commitCtx,
                                               std::chrono::milliseconds timeout) {
  // 复制原请求，避免本跳改写的偏移、长度和传输地址污染下一轮重试。
  UpdateReq updateReq = req;
  // 标明这是副本间更新，后继按转发请求处理。
  updateReq.options.fromClient = false;
  // 写入本层尝试编号，保留原来的请求标识和通道序号。
  updateReq.retryCount = retryCount;
  // A successor still behind this chain version follows the routing and serves the update.
  // 携带本轮快照中的链路由，便于版本落后的后继跟进。
  updateReq.chainRouting = target.chainRouting;
  // 本地开关只负责追加检查，不清除从上游继承的标志。
  if (config_.enable_write_rdma_buffer_check()) {
    // Forwarding uses a StorageMessenger, independently of StorageClient's config.
    // Preserve an inherited flag; the messenger derives timeout behavior from this request.
    // 要求后继在更新前确认请求仍在等待，发送端也据此选择超时保护方式。
    BITFLAGS_SET(updateReq.featureFlags, FeatureFlags::CHECK_RDMA_BUFFER);
  }

  // 以后继公开状态决定此次是否需要补齐数据，不能只看上游请求的同步标志。
  auto isSyncing = target.successor->targetInfo.publicState == hf3fs::flat::PublicTargetState::SYNCING;
  // 同步中的副本可能没有原块，必须按同步语义更新。
  if (isSyncing) {
    // 告知后继使用同步写入路径，允许用完整内容重建块。
    updateReq.options.isSyncing = true;
    // 零表示尚未指定提交链版本，已有上游版本时继续沿用。
    if (updateReq.options.commitChainVer == 0) {
      // 首次进入同步路径时以当前链版本作为默认提交链版本。
      updateReq.options.commitChainVer = target.vChainId.chainVer;
    }
  }

  // 两轮遍历共用补读判定，避免预留缓冲数量与实际读任务不一致。
  auto needsSyncRead = [&](const UpdateIO &payload) {
    // 仅给同步中的后继补读，删除和读锁都不需要发送完整块内容。
    return isSyncing && !payload.isRemove() && !payload.isReadLock() &&
           // 已在同步的请求、截断和扩展都要以本地最终内容为准。
           (req.options.isSyncing || payload.isTruncate() || payload.isExtend() ||
            // 普通写只有从零开始且长度覆盖整块时才能直接复用原数据。
            (payload.isWrite() && (payload.offset != 0 || payload.length != payload.chunkSize)));
  };
  // 统计需要小规格缓冲的整块读项数，单位是块数而非字节数。
  uint32_t bufCount16MiB = 0;
  // 超过十六 MiB 的读项单独预留大规格缓冲。
  uint32_t bufCount64MiB = 0;
  // 首轮对齐请求项和提交上下文，更新本跳地址、版本及补读所需容量。
  LIST_FOREACH_ZIP(payload, updateReq.payload, commit, commitCtx) {
    // 后继应从本节点准备的缓冲区取数，不能继续使用上一跳的远程地址。
    payload->rdmabuf = commit->remoteBuf;
    // 给每个操作写入本轮选定的链版本，避免重试时沿用旧路由。
    payload->key.vChainId.chainVer = target.vChainId.chainVer;
    // 记录当前后继的同步状态，供本地核对删除应答等场景使用。
    commit->commitIO.isSyncing = isSyncing;
    // 读锁的条件已由源端在修改前验证，后继可能尚无可比对的块。
    if (payload->isReadLock()) {
      // The origin checked these conditions before any updates and retains the lock
      // through commit. A syncing successor may not have this chunk yet.
      // 无论后继是否正在同步，都清掉读锁的预期标签，避免重复检查源端条件。
      payload->expectedTag = ETag{};
      // 同时移除用于条件比较的内联内容，保留读锁操作本身。
      payload->inlinebuf.data.clear();
    // 只有同步后继的数据操作需要确认原请求容量能否容纳已准备的块。
    } else if (isSyncing && !payload->isRemove()) {
      // An ordinary overwrite can retain a suffix beyond the caller's chunkSize.
      // Size the full-image read and the successor's write from the prepared version.
      // 已准备版本可能保留覆盖范围以外的后缀，逻辑长度超过请求容量时必须扩容。
      if (const auto *chunk = commit->chunk.chunk(); chunk && chunk->raw_meta().len > payload->chunkSize) {
        // 同时容纳实际数据和块容量，后续整块判定不会误把较短覆盖当成全量写。
        payload->chunkSize = std::max(chunk->raw_meta().len, chunk->capacity());
      }
    }

    // 使用修正后的容量判定是否要为当前操作补读。
    if (needsSyncRead(*payload)) {
      // 按缓冲池的十六 MiB 分界选择预留规格，边界值属于小规格。
      if (payload->chunkSize <= 16_MB) {
        // 每个小块补读计入一个小规格名额。
        ++bufCount16MiB;
      } else {
        // 较大的补读从六十四 MiB 规格中取空间。
        ++bufCount64MiB;
      }
    }
  }
  // 以更新类请求一次申请两种规格的名额，避免逐项读到一半再等待其余名额。
  auto allocationResult =
      co_await components_.rdmabufPool.allocate(bufCount16MiB, bufCount64MiB, BufferPool::AllocationType::Update);
  // 整批预留失败时还未开始补读，也没有向后继发送请求。
  if (UNLIKELY(!allocationResult)) {
    // 将池分配错误展开为与原请求等长的失败结果。
    co_return list_make_error(req.payload, makeError(std::move(allocationResult.error())));
  }
  // 当前协程持有分配对象直到本跳结束，离开作用域时统一归还缓冲池名额。
  auto allocation = std::move(allocationResult.value());

  // 复用执行层的磁盘限速器和批读准入实现。
  auto &storageOperator = components_.storageOperator;
  // 本批补读共用一份磁盘速率快照，避免逐项采用不同配置。
  UserQosLimiter::DiskRatesSnapshot diskRates;
  // 默认跳过读限速检查，存在补读且该磁盘启用读限速时才开启。
  bool chargeSyncReads = false;
  // 两类名额均为零说明不用读本地块，省去读取限速配置。
  if (bufCount16MiB != 0 || bufCount64MiB != 0) {
    // 在补读循环前取得速率快照，后续准入也使用同一份。
    diskRates = storageOperator.userQosLimiter_.diskRatesSnapshot();
    // 按本地源盘的索引检查读速率限制，后继写入由对端另行处理。
    chargeSyncReads =
        UserQosLimiter::rateEnabled(UserQosLimiter::Op::kRead, target.storageTarget->diskIndex(), diskRates);
  }

  // 第二轮逐项准备最终载荷，任一项失败都在发出整批更新之前返回。
  LIST_FOREACH_ZIP(payload, updateReq.payload, commit, commitCtx) {
    // 需要完整内容时将原局部更新改造为从零开始的整块写。
    if (needsSyncRead(*payload)) {
      // 单独计量这一项从读准备到载荷重建的耗时。
      auto recordGuard = sycingReadRecorder.record();

      // read the entire chunk.
      // 本地读任务会回填长度、版本、校验和及标签，供重建请求使用。
      IOResult readResult;
      // 构造本地读描述，避免复用原写请求的偏移和传输地址。
      ReadIO readPayload;
      // 沿用已更新到本轮链版本的块键。
      readPayload.key = payload->key;
      // 从块首读取才可以保留此次局部写之前的内容。
      readPayload.offset = 0;
      // 以修正后的块容量为上限，实际发送长度由读结果决定。
      readPayload.length = payload->chunkSize;
      // 将单个读操作包装成异步批任务，并沿用该项所需的校验类型。
      BatchReadJob batch(readPayload, target.storageTarget.get(), readResult, payload->checksum.type);
      // 让读路径重新计算校验和，整块数据不能沿用局部更新的校验值。
      batch.setRecalculateChecksum();
      // 借用提交上下文中的块指针，空引擎指针表示读任务不负责释放该块。
      batch.front().state().chunkHolder.set(nullptr, commit->chunk.chunk());
      // 取出唯一的子任务供存储目标的批量准备接口使用。
      auto jobPtr = &batch.front();
      // 块引擎复用已有块或查询缺失的块指针，准备逻辑长度和对齐读范围。
      target.storageTarget->aioPrepareBatchRead(std::span(&jobPtr, 1));

      // 后续通过同一任务状态核对准备结果和实际块长。
      const auto &readState = jobPtr->state();
      // 元数据查询或读范围准备失败时，不能继续分配切片和投递任务。
      if (UNLIKELY(!readState.preparedResult)) {
        // 把准备阶段的具体错误计入本项补读统计。
        recordGuard.reportWithCode(readState.preparedResult.error().code());
        // 任一块无法准备就终止整批，避免只向后继复制部分操作。
        co_return list_make_error(req.payload, makeError(readState.preparedResult.error()));
      }
      // Use the reserved buffer class even for short chunks. Fragment verification can
      // round the physical read past an exact-size chunk's last logical page.
      // 按容量和物理对齐长度的较大值切分空间，容纳分片校验所需的额外读取。
      auto allocateResult = allocation.allocate(std::max(payload->chunkSize, jobPtr->alignedLength()));
      // 预留规格或剩余空间不足时无法取得实际读缓冲。
      if (UNLIKELY(!allocateResult)) {
        // 将切片失败与已经完成的池名额预留区分开来。
        recordGuard.reportWithCode(allocateResult.error().code());
        // 失败返回时分配对象会归还本批此前占用的所有名额。
        co_return list_make_error(req.payload, makeError(std::move(allocateResult.error())));
      }
      // 保留切片供本地读写入，并在完成后导出远程可读范围。
      auto &readBuf = *allocateResult;
      // 在投递前绑定目标内存，异步读任务会把数据写进同一片缓冲区。
      jobPtr->state().localbuf = readBuf;
      // Replication reads the full image under the chunk locks after local persistence.
      // Charge its read rate here. Fair dispatch applies to client reads and writes.
      // 仅源盘启用读限速时才为这次额外的复制读申请额度。
      if (chargeSyncReads) {
        // 按原用户和同一速率快照计费，空调度指针表示不参与客户端公平队列。
        auto qosResult = co_await storageOperator.admitReadBatch(batch, req.userInfo, nullptr, diskRates);
        // 准入失败时读任务尚未入队，不能继续等待其完成通知。
        if (UNLIKELY(!qosResult)) {
          // 记录读准入失败的具体状态，便于与磁盘读错误区分。
          recordGuard.reportWithCode(qosResult.error().code());
          // 把限流等失败交给外层，由请求来源决定是否释放资源再重试。
          co_return list_make_error(req.payload, makeError(std::move(qosResult.error())));
        }
      }

      // 将协程帧内的批任务地址交给读线程，入队完成时数据未必已经可用。
      co_await components_.aioReadWorker.enqueue(&batch);
      // 等待最后一个子任务在 finish 中通知，等待期间批任务和结果对象保持存活。
      co_await batch.complete();
      // 收到完成通知后仍需检查读结果，通知本身不代表读成功。
      if (UNLIKELY(!readResult.lengthInfo)) {
        // 读失败计入本地补读阶段，本次尚未发起后继 RPC。
        recordGuard.reportWithCode(readResult.lengthInfo.error().code());
        // 按原请求形状返回读错误，不暴露未完成的缓冲区。
        co_return list_make_error(req.payload, makeError(readResult.lengthInfo.error()));
      }

      // 取实际逻辑字节数，物理对齐产生的额外部分不应发往后继。
      const auto length = *readResult.lengthInfo;
      // 整块同步必须覆盖准备时看到的全部逻辑内容，短读也不能当作成功。
      if (UNLIKELY(length != readState.chunkLen)) {
        // 将整块长度不符记录为缓冲容量错误。
        recordGuard.reportWithCode(StorageCode::kBufferSizeExceeded);
        // 在错误中保留块号、实际长度与预期长度，禁止把截短内容写入副本。
        co_return list_make_error(req.payload,
                                  makeError(StorageCode::kBufferSizeExceeded,
                                            fmt::format("sync read for chunk {} returned {} of {} bytes",
                                                        payload->key.chunkId,
                                                        length,
                                                        readState.chunkLen)));
      }

      // 本地块采用内联存储时，后继也需收到对应的块标志。
      if (batch.front().inlineData()) {
        // 标明块的存储形式，传输数据仍由下面的 RDMA 描述符提供。
        payload->flags = UpdateFlags::InlineChunk;
      }

      // clear the inline data since the update is built from full chunk read
      // 去掉旧的内联写数据，避免后继优先取到原先的局部内容。
      payload->inlinebuf.data.clear();

      // 以整块读出的更新版本替换请求中的版本，后台请求可能只填了初值。
      payload->updateVer = readResult.updateVer;
      // 后台重同步需保留源块已有的提交历史。
      if (req.options.fromResyncWorker) {
        // 用源块实际提交链版本替换本次同步默认使用的链版本。
        updateReq.options.commitChainVer = readResult.commitChainVer;
      }
      // 全量写从块首开始，不再使用原局部写偏移。
      payload->offset = 0;
      // 只传实际块长，不把尾部未使用的容量写到后继。
      payload->length = length;
      // 导出有效前缀的远程地址和访问凭据，底层名额由外层分配对象持有。
      payload->rdmabuf = readBuf.first(length).toRemoteBuf();
      // 用本次整块读校验和替换原操作的校验和。
      payload->checksum = readResult.checksum;
      // 将截断、扩展或局部写统一表达为完整内容的写入。
      payload->updateType = UpdateType::WRITE;
      // 同步源块访问时间，避免用复制发生的时间替代源端状态。
      payload->accessTimestamp = readResult.accessTimestamp;

      // 从读结果提取该版本的实体标签。
      auto &tag = readResult.etag;
      // 将源标签复制到请求自有存储，读任务销毁后仍可发送。
      payload->desiredTag.assign(tag.begin(), tag.end());

      // 完整载荷已构造才算本次补读成功，远程更新另行计量。
      recordGuard.succ();
    // 同步写能直接复用数据但没有准备块指针时，仍需从本地补齐版本。
    } else if (isSyncing && !payload->isRemove() && !payload->isReadLock() && commit->chunk.chunk() == nullptr) {
      // 按块号查询源端元数据，不额外读取数据内容。
      auto chunkResult = target.storageTarget->queryChunk(payload->key.chunkId);
      // 查不到可靠版本时不能沿用请求中的占位值。
      if (UNLIKELY(!chunkResult)) {
        XLOGF(ERR, "forward query chunk failed, req {}, error {}", updateReq, chunkResult.error());
        // 把元数据查询失败传回整批，避免后继接受错误版本。
        co_return list_make_error(req.payload, makeError(std::move(chunkResult.error())));
      }
      // 直接复用载荷时仅用本地元数据修正更新版本。
      payload->updateVer = chunkResult->updateVer;
    }
  }

  // 从解析后继地址开始计量远程更新，前面的补读时间不计入。
  auto recordGuard = updateRemoteRecorder.record();
  // 从本次目标快照取得后继的候选地址，具体端点切换交给网络层。
  auto addrResult = target.getSuccessorAddrs();
  // 有后继记录却无法取得有效地址属于路由或地址错误，不能当作链尾。
  if (UNLIKELY(!addrResult)) {
    XLOGF(ERR, "target forward addr invalid, target {}", target);
    // 将查址失败记录到本跳远程更新指标。
    recordGuard.reportWithCode(addrResult.error().code());
    // 按原批次返回查址错误，本轮不会发送更新。
    co_return list_make_error(req.payload, makeError(std::move(addrResult.error())));
  }
  // 为这一跳单独设置网络请求参数，不修改原始更新请求。
  net::UserRequestOptions reqOptions;
  // 把外层退避器给出的毫秒值用作本轮 RPC 超时参数。
  reqOptions.timeout = Duration{timeout};
  // 等待后继更新应答，发送期间请求副本和整块读缓冲均由当前协程持有。
  auto updateResult = co_await components_.messenger.update(*addrResult, updateReq, &reqOptions);
  // 除通信失败外，后继 StorageOperator::update 提取的批内错误通常也从这里返回。
  if (UNLIKELY(!updateResult)) {
    // 外层错误只携带一个状态，后面按原请求项数展开。
    auto code = updateResult.error().code();
    // Endpoint failover is handled inside the net layer (per-address health).
    // 准入拒绝由外层按来源处理，避免每次背压都记录为通信超时。
    XLOGF_IF(ERR,
             !isForwardingAdmissionRejection(code, req.options.fromResyncWorker),
             "forward timeout, req {}, target {}, result {}",
             updateReq,
             target,
             updateResult);
    // 按实际调用错误计数，不强制改写成超时。
    recordGuard.reportWithCode(code);
    // 将同一个调用错误分配给所有操作，由外层决定是否重试。
    co_return list_make_error(req.payload, makeError(std::move(updateResult.error())));
  }
  // 以最初请求的操作数为准，整块改写只能改变内容，不能增减项数。
  auto reqLen = list_length(req.payload);
  // 独立统计后继返回的结果节点数，避免配对遍历静默遗漏尾项。
  auto resultLen = list_length(updateResult->result);
  // 响应项数不符时无法将版本安全地交给对应的本地提交项。
  if (UNLIKELY(reqLen != resultLen)) {
    XLOGF(DFATAL,
          "forward result length mismatch, req length {}, result length {}, req {}, target {}, result {}",
          reqLen,
          resultLen,
          req,
          target,
          updateResult->result);
    // 记录请求与响应结构不一致的内部错误。
    recordGuard.reportWithCode(StatusCode::kFoundBug);
    // 丢弃无法配对的响应，按原请求项数重新生成错误链表。
    co_return list_make_error(req.payload, makeError(StatusCode::kFoundBug, "forward result length mismatch"));
  }

  // 遍历整批优先寻找真实失败项，只有全部成功才得到空指针。
  const auto *error = findBatchError(updateResult->result);
  // 逐项检查通过后才能统计转发成功并向上游返回版本。
  if (LIKELY(!error)) {
    // 先检查首项提交链版本，后续 forward 还会逐一复核其他项。
    if (target.vChainId.chainVer < updateResult->result.commitChainVer) {
      auto msg = fmt::format("chain version local < remote, req {} local {} remote {}",
                             updateReq,
                             target,
                             updateResult->result);
      XLOG(ERR, msg);
      // 本地路由落后时记录链版本冲突，不能将本跳计为成功。
      recordGuard.reportWithCode(StorageCode::kChainVersionMismatch);
      // 将整批交给外层等待路由更新后重试。
      co_return list_make_error(req.payload, makeError(StorageCode::kChainVersionMismatch, std::move(msg)));
    }

    // 用发送端本地目标编号区分各副本承担的转发流量。
    auto tag = monitor::instanceTagSet(fmt::format("{}", target.targetId));
    // 将后继结果与原始请求配对，保留改写为整块之前的操作语义。
    LIST_FOREACH_ZIP(result, updateResult->result, payload, req.payload) {
      // 读锁仅提供条件保护，不产生需要统计的写入字节。
      if (payload->isReadLock()) {
        continue;
      }
      // 取后继应答长度，同步补读后可能大于原局部写长度，也不等于网络传输量。
      auto length = *result->lengthInfo;
      // 按本次发送时后继的状态区分同步流量和普通复制流量。
      if (isSyncing) {
        // 向上层还原原始请求的更新版本，提交版本仍由后继应答提供。
        result->updateVer = payload->updateVer;
        // 即使后继直接返回缓存结果，这次应答的长度仍会计入同步流量。
        forwardSyncingBytes.addSample(length, tag);
        // 保留每项同步长度样本，便于观察整块复制的大小分布。
        forwardSyncingDist.addSample(length, tag);
      } else {
        // 普通后继的应答长度进入常规转发字节计数。
        forwardWriteBytes.addSample(length, tag);
        // 每个非读锁操作单独贡献一个常规长度样本。
        forwardWriteDist.addSample(length, tag);
      }
    }

    // 应答项数、批状态及首项链版本均通过后结束本跳计时。
    recordGuard.succ();
  } else {
    // 取批内代表性错误，避免被其他项的连带中止掩盖。
    auto code = error->code();
    // 本跳按后继报告的业务错误计为失败，即使网络调用本身成功。
    recordGuard.reportWithCode(code);
    // 后继 StorageService::update 可把带路由的版本冲突装入正常响应，供本跳追赶。
    const auto &routing = updateResult->chainRouting;
    // 仅在路由版本冲突且所附路由属于本链时采纳提示，防止混用其他链的信息。
    if (code == StorageClientCode::kRoutingVersionMismatch && routing &&
        routing->vChainId.chainId == target.vChainId.chainId) {
      // The successor runs a newer version of this chain. Follow it unless local routing caught
      // up while the update was in flight: the retry then resolves its successor again.
      // 组件复核本地版本，仍落后时触发刷新并按配置决定是否跟随对端路由。
      components_.followChainRouting(*routing, "successor_chain_version_newer");
    }
    // 过滤预期的准入拒绝日志，同时保留其他副本执行错误。
    XLOGF_IF(ERR,
             !isForwardingAdmissionRejection(code, req.options.fromResyncWorker),
             "forward failed, req {}, target {}, result {}",
             updateReq,
             target,
             updateResult->result);
    // 逐项对照实际发送的载荷，统一失败语义并排查对端报告的校验异常。
    LIST_FOREACH_ZIP(result, updateResult->result, payload, updateReq.payload) {
      // 同批已有失败时，其他项即便返回长度也不能单独视作提交成功。
      if (result->lengthInfo) {
        // 标记为受同批失败牵连，保留真正失败项原来的状态码。
        result->lengthInfo = makeError(StorageCode::kAbortedByBatch);
        // 连带中止项没有自身校验错误，跳过本轮诊断。
        continue;
      }
      // 从原失败项取码，只对报告校验不符的项检查本地数据。
      auto errorCode = result->lengthInfo.error().code();
      // 后继校验失败可能源于发送端，先复核当前仍持有的载荷。
      if (errorCode == StorageCode::kChecksumMismatch) {
        // 以实际发给后继的校验类型和值为准，整块同步时它们可能已经改写。
        auto reqChecksum = payload->checksum;
        // 初始没有可复核的数据源，两个传输路径都无数据时跳过本地重算。
        const uint8_t *dataPtr = nullptr;
        // 优先检查本跳导出的非零 RDMA 地址，该地址指向发送端本地内存。
        if (payload->rdmabuf.addr() != 0) {
          // 取回本地数据指针，在缓冲池名额归还前读取内容。
          dataPtr = (const uint8_t *)payload->rdmabuf.addr();
        // 没有远程地址时再检查请求副本中是否保留了内联数据。
        } else if (!payload->inlinebuf.data.empty()) {
          // 借用本次请求的内联字节，生命周期覆盖校验计算。
          dataPtr = payload->inlinebuf.data.data();
        }
        // 只有定位到本地数据时才能判定发送端的载荷是否已经损坏。
        if (dataPtr != nullptr) {
          // 使用声明的算法覆盖本次发送的逻辑长度，不计缓冲区对齐尾部。
          ChecksumInfo realChecksum = ChecksumInfo::create(reqChecksum.type, dataPtr, payload->length);
          // 本地重算也不匹配才触发严重事件，否则只保留后继返回的校验错误。
          if (reqChecksum != realChecksum) {
            // 固定出错项所属的链，避免用批首项代替实际失败位置。
            const auto eventChainId = payload->key.vChainId.chainId;
            // 同一批可能包含多个块，事件需指向校验失败的具体块。
            const auto eventChunkId = payload->key.chunkId;
            // 记录本次载荷长度，整块改写时它可能不同于原写入字节数。
            const auto eventLength = payload->length;
            // 先报告结构化校验事件，返回的作用域守卫在报告成功后抑制重复致命事件。
            auto suppressFatalEvent = ImportantEvent::reportAndSuppressFatalNoexcept(
                ImportantEvent::Type::WriteChecksumMismatch,
                "reliable_forwarding",
                // 事件构造期间同步调用回调，可直接借用本轮目标和校验结果。
                [&](ImportantEvent &event) {
                  // 同时附上目标、磁盘、块及两份校验值，便于区分本地载荷损坏和远端报错。
                  event.addField("operation", "forward_payload_validation")
                      .addField("target_id", fmt::format("{}", target.targetId))
                      .addField("chain_id", eventChainId.toUnderType())
                      .addField("disk_index", target.diskIndex)
                      .addField("target_path", target.path.string())
                      .addField("chunk_id", fmt::format("{}", eventChunkId))
                      .addField("length", eventLength)
                      .addField("expected_checksum", fmt::format("{}", reqChecksum))
                      .addField("actual_checksum", fmt::format("{}", realChecksum))
                      .addMetricTag(monitor::TagKey::kTag, "forward_payload_validation");
                });
            // 在结构化事件之后发出严重诊断，便于关联原请求和重算结果。
            XLOGF(DFATAL,
                  "local payload is corrupted local {} != client {}, req: {}, kill self...",
                  realChecksum,
                  reqChecksum,
                  req);
            // 若执行继续至此，设置异常退出码并唤醒应用主循环进入退出流程。
            ApplicationBase::handleSignal(SIGUSR2);
          }
        }
      }
    }
  }
  // 返回已规范化的逐项结果，下一层只在成功时将后继版本写入提交上下文。
  co_return updateResult->result;
}

}  // namespace hf3fs::storage
