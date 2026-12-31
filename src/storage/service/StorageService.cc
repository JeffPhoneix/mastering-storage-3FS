#include "storage/service/StorageService.h"

#include <algorithm>

#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"

namespace hf3fs::storage {
namespace {

// 批量读从服务端收包到处理协程唤醒的耗时单独采样。
monitor::LatencyRecorder readQueueLatency{"storage.read.queue_latency"};
// 写请求和副本更新共用排队延迟指标。
monitor::LatencyRecorder updateQueueLatency{"storage.update.queue_latency"};
// 其余接口共用该指标，实际调度到同步池的接口也计入其中。
monitor::LatencyRecorder defaultQueueLatency{"storage.default.queue_latency"};

// Top-level per-RPC operation recorders. recordErrorCode=true so that failed requests are
// broken down by their returned status code.
// 汇总全部非空批量读，各优先级统计属于额外细分。
monitor::OperationRecorder storageReqReadRecoder{"storage.req_read", std::nullopt, /*recordErrorCode=*/true};
// 单列既无有效拉取请求也无有效远端缓冲的读批次。
monitor::OperationRecorder storageReqReadMetaOnlyRecoder{"storage.req_read_meta_only",
                                                         std::nullopt,
                                                         /*recordErrorCode=*/true};
// Per-priority breakdown of data reads (see UserQosLimiter), recorded only when user QoS
// is enabled for reads. Meta-only reads keep their dedicated recorder above.
// 读限流开启时单列高优先级数据读。
monitor::OperationRecorder storageReqReadHighPrioRecoder{"storage.req_read_high_priority",
                                                         std::nullopt,
                                                         /*recordErrorCode=*/true};
// 中优先级读复用总指标的用户与重试标签。
monitor::OperationRecorder storageReqReadMediumPrioRecoder{"storage.req_read_medium_priority",
                                                           std::nullopt,
                                                           /*recordErrorCode=*/true};
// 低优先级数据读在此独立统计耗时和状态。
monitor::OperationRecorder storageReqReadLowPrioRecoder{"storage.req_read_low_priority",
                                                        std::nullopt,
                                                        /*recordErrorCode=*/true};
// 客户端写指标还会提取响应链内的实际失败码。
monitor::OperationRecorder storageReqWriteRecoder{"storage.req_write", std::nullopt, /*recordErrorCode=*/true};
// 链上更新在转换带路由的响应前记录原始错误。
monitor::OperationRecorder storageReqUpdateRecoder{"storage.req_update", std::nullopt, /*recordErrorCode=*/true};
// 按查询末块的整次调用计数，不逐个范围计数。
monitor::OperationRecorder storageReqQueryLastChunkRecorder{"storage.req_query_last_chunk",
                                                            std::nullopt,
                                                            /*recordErrorCode=*/true};
// 一次截断可包含多项，此指标记录批次的外层状态。
monitor::OperationRecorder storageReqTruncateChunksRecorder{"storage.req_truncate_chunks",
                                                            std::nullopt,
                                                            /*recordErrorCode=*/true};
// 区分批量删除入口的统计和下层单块删除统计。
monitor::OperationRecorder storageReqRemoveChunksRecorder{"storage.req_remove_chunks_rpc",
                                                          std::nullopt,
                                                          /*recordErrorCode=*/true};
// 统计准备初始同步信息的请求，包含等待准入的时间。
monitor::OperationRecorder storageReqSyncStartRecorder{"storage.req_sync_start",
                                                       std::nullopt,
                                                       /*recordErrorCode=*/true};
// 完成通知有独立统计，可区分同步收尾失败。
monitor::OperationRecorder storageReqSyncDoneRecorder{"storage.req_sync_done", std::nullopt, /*recordErrorCode=*/true};
// 逐次统计同步扫描，每页请求分别计时。
monitor::OperationRecorder storageReqSyncScanRecorder{"storage.req_sync_scan", std::nullopt, /*recordErrorCode=*/true};
// 汇总读取磁盘空间信息的调用。
monitor::OperationRecorder storageReqSpaceInfoRecorder{"storage.req_space_info",
                                                       std::nullopt,
                                                       /*recordErrorCode=*/true};
// 创建目标的统计覆盖授权失败与实际创建失败。
monitor::OperationRecorder storageReqCreateTargetRecorder{"storage.req_create_target",
                                                          std::nullopt,
                                                          /*recordErrorCode=*/true};
// 目标离线指标同时反映鉴权拒绝和目标状态限制。
monitor::OperationRecorder storageReqOfflineTargetRecorder{"storage.req_offline_target",
                                                           std::nullopt,
                                                           /*recordErrorCode=*/true};
// 记录移除目标时的授权以及底层移除错误。
monitor::OperationRecorder storageReqRemoveTargetRecorder{"storage.req_remove_target",
                                                          std::nullopt,
                                                          /*recordErrorCode=*/true};
// 一次读取目标表快照计为一次目标查询。
monitor::OperationRecorder storageReqQueryTargetsRecorder{"storage.req_query_targets",
                                                          std::nullopt,
                                                          /*recordErrorCode=*/true};
// 启用目标的计时包含操作器等待状态收敛的阶段。
monitor::OperationRecorder storageReqEnableTargetRecorder{"storage.req_enable_target",
                                                          std::nullopt,
                                                          /*recordErrorCode=*/true};
// 按整次磁盘引擎用量查询记录，未按磁盘拆分。
monitor::OperationRecorder storageReqChunkEngineUsageRecorder{"storage.req_chunk_engine_usage",
                                                              std::nullopt,
                                                              /*recordErrorCode=*/true};
// 记录单块查询的外层状态，目标查找失败也在此体现。
monitor::OperationRecorder storageReqQueryChunkRecorder{"storage.req_query_chunk",
                                                        std::nullopt,
                                                        /*recordErrorCode=*/true};
// 分页和非分页的元数据查询都在此计数。
monitor::OperationRecorder storageReqGetAllChunkMetadataRecorder{"storage.req_get_all_chunk_metadata",
                                                                 std::nullopt,
                                                                 /*recordErrorCode=*/true};
// 统计列举请求整体，不用返回块数代替请求数。
monitor::OperationRecorder storageReqListChunksRecorder{"storage.req_list_chunks",
                                                        std::nullopt,
                                                        /*recordErrorCode=*/true};
// 多条链合并查询只产生一份请求统计。
monitor::OperationRecorder storageReqMergeQueryChunksRecorder{"storage.req_merge_query_chunks",
                                                              std::nullopt,
                                                              /*recordErrorCode=*/true};
// 记录整批复制的调用结果，各复制项的状态仍由响应携带。
monitor::OperationRecorder storageReqBatchCopyRecorder{"storage.req_batch_copy",
                                                       std::nullopt,
                                                       /*recordErrorCode=*/true};

// 把外层结果转成监控状态码，不展开不同响应类型的逐项结果。
template <typename T>
status_code_t resultCode(const Result<T> &result) {
  // 有错误时保留原码，持有响应值时统一视为外层成功。
  return result.hasError() ? result.error().code() : StatusCode::kOK;
}

// Shared authorization/audit flow for target-management RPCs (createTarget, offlineTarget,
// removeTarget, enableTarget): validate the caller first, then run the mutation, then report the
// outcome to the request recorder and the audit log exactly once. The recorder is reported on the
// denial path too, so rejected requests are still visible under the RPC's error-code breakdown.
// 让四种目标变更共享一次鉴权、执行和审计流程，传入的变更任务尚未启动。
template <typename Req, typename Rsp>
CoTryTask<Rsp> runAdminOperation(StorageOperator &storageOperator,
                                 CoTask<Result<Rsp>> mutation,
                                 std::string_view operation,
                                 const Req &req,
                                 serde::CallContext &ctx,
                                 monitor::OperationRecorder::Guard &recordGuard) {
  // 先用请求用户和连接上下文验证身份，等待时尚未进入目标变更逻辑。
  auto identity = co_await storageOperator.validateAdmin(req.userInfo, ctx);
  // 任何鉴权错误都走拒绝分支，不等待也不执行变更任务。
  if (identity.hasError()) {
    // 用原方法的计时守卫报告拒绝原因，避免失败请求从统计中消失。
    recordGuard.reportWithCode(identity.error().code());
    // 拒绝日志关联操作、请求目标和对端，尚无可信身份可供记录。
    XLOGF(WARN,
          "Storage admin {} denied: target {}, peer {}, error {}",
          operation,
          req.targetId,
          ctx.peer(),
          identity.error());
    // 直接向协议层返回鉴权错误，未执行的任务随作用域销毁。
    co_return makeError(std::move(identity.error()));
  }
  // 只有获得身份后才移交并等待一次变更任务，期间保留调用方的请求引用。
  auto result = co_await std::move(mutation);
  // 记录变更自身的结果，授权成功不代表变更成功。
  recordGuard.reportWithCode(resultCode(result));
  // 审计日志按身份类型显示存储节点号或用户号，并包含最终状态。
  XLOGF(INFO,
        "Storage admin {}: {}, target {}, peer {}, status {}",
        operation,
        identity->describe(),
        req.targetId,
        ctx.peer(),
        resultCode(result));
  // 将操作器的原响应或错误交给发起该管理操作的服务协程。
  co_return result;
}

}  // namespace

// 采集读请求进入操作器之前的服务端排队时间。
void StorageService::reportReadQueueLatency(serde::CallContext &ctx) {
  // 时间戳可缺省，缺失时跳过样本以免人为添加零延迟。
  if (ctx.packet().timestamp) {
    // 从收包计到进入 CallContext::call，微秒差包含按 UID 入队前的预解码，不含普通路径随后的解码。
    readQueueLatency.addSample(ctx.packet().timestamp->queueLatency());
  }
}

// 将两种更新入口的排队时间汇入共同指标。
void StorageService::reportUpdateQueueLatency(serde::CallContext &ctx) {
  // 只有启用报文时间戳的请求才能计算这段等待。
  if (ctx.packet().timestamp) {
    // 取服务端收包到唤醒的间隔，排除更新执行和转发时间。
    updateQueueLatency.addSample(ctx.packet().timestamp->queueLatency());
  }
}

// 采集读写入口以外的方法在分派阶段的耗时。
void StorageService::reportDefaultQueueLatency(serde::CallContext &ctx) {
  // 报文没有时间戳时仍继续业务调用，只省略本次采样。
  if (ctx.packet().timestamp) {
    // 此处按入口选指标，无法据此区分默认池和同步池。
    defaultQueueLatency.addSample(ctx.packet().timestamp->queueLatency());
  }
}

// 对一次读批次做请求级统计，再将操作器生成的逐项结果交回协议层。
CoTryTask<BatchReadRsp> StorageService::batchRead(serde::CallContext &ctx, const BatchReadReq &req) {
  // 先采样排队时间，空批次也会经过这里。
  reportReadQueueLatency(ctx);

  // 没有读项时无需定位目标、申请缓冲或创建请求计时守卫。
  if (UNLIKELY(req.payloads.empty())) {
    // 回显请求标签，让客户端仍能关联这次空响应。
    co_return BatchReadRsp{.tag = req.tag};
  }

  // 使用用户号作为实例维度，主指标和细分指标共享这组标签。
  auto tags = monitor::instanceTagSet(std::to_string(req.userInfo.uid));
  // 重试次数非零时才把本次调用标为重试。
  if (req.retryCount) {
    // 只区分是否重试，不为每个次数单独建标签。
    tags.addTag(monitor::TagKey::kTag, "retry");
  }
  // 总读请求计时从非空检查之后开始，覆盖后续分类和操作器执行。
  auto recordGuard = storageReqReadRecoder.record(tags);

  // A pure metadata read does not transmit any chunk data back to the client via RDMA write.
  // A read transmits data through RDMA write only when the client provides a valid rdmabuf. If
  // none of the payloads provide an rdmabuf, this request only reads metadata, so we record its
  // QPS and latency separately.
  // 按传输描述符划分统计口径，拉取模式即使清空了逐项远端缓冲也算数据读。
  const bool metaOnlyRead =
      !req.rdmaPull.valid() && std::none_of(req.payloads.begin(), req.payloads.end(), [](const ReadIO &payload) {
        // 任一读项提供有效缓冲就足以排除整批的纯元数据分类。
        return payload.rdmabuf.valid();
      });

  // Secondary breakdown recorder: meta-only reads keep their dedicated recorder; data reads
  // are broken down by the user's QoS priority class when user QoS is enabled for reads.
  // 默认只记录总指标，按下方互斥条件最多再选一个细分指标。
  monitor::OperationRecorder *breakdownRecorder = nullptr;
  // 优先判断元数据分类，避免同一批再计入用户优先级。
  if (metaOnlyRead) {
    // 该分类只影响监控，不改变传给操作器的原始读项。
    breakdownRecorder = &storageReqReadMetaOnlyRecoder;
  // 读侧用户限流开启时才为其余批次增加优先级统计。
  } else if (storageOperator_.readUserQosEnabled()) {
    // 按请求用户号查询操作器的优先级分类，整批共用一次判断。
    switch (storageOperator_.classifyUserQosPriority(req.userInfo.uid.toUnderType())) {
      // 高优先级请求选用专属读指标。
      case UserQosLimiter::Priority::kHigh:
        breakdownRecorder = &storageReqReadHighPrioRecoder;
        break;
      // 中优先级样本不与高低两档合并。
      case UserQosLimiter::Priority::kMedium:
        breakdownRecorder = &storageReqReadMediumPrioRecoder;
        break;
      // 低优先级读的等待及执行结果单独归档。
      case UserQosLimiter::Priority::kLow:
        breakdownRecorder = &storageReqReadLowPrioRecoder;
        break;
    }
  }
  // 选中细分指标后才建立额外计时守卫，并沿用总指标标签。
  auto breakdownRecordGuard = breakdownRecorder ? std::optional{breakdownRecorder->record(tags)} : std::nullopt;

  // 操作器定位目标并准备块引用，等整批读作业完成后再按需传输数据。
  auto result = co_await storageOperator_.batchRead(req, ctx);
  // 读指标只取外层状态，单项读取失败保留在各自的 lengthInfo 中。
  auto code = resultCode(result);
  // 所有非空批次都向总读指标提交一次结果。
  recordGuard.reportWithCode(code);
  // 未开启细分的数据读无需再提交第二份样本。
  if (breakdownRecordGuard) {
    // 细分和总指标报告同一外层状态码。
    breakdownRecordGuard->reportWithCode(code);
  }
  // 保留响应中的逐项结果、内联数据或拉取信息供客户端消费。
  co_return result;
}

// 处理客户端写入，检查返回链结构并将批内失败反映到请求指标。
CoTryTask<WriteRsp> StorageService::write(serde::CallContext &ctx, const WriteReq &req) {
  // 与副本更新一起采样写池排队耗时。
  reportUpdateQueueLatency(ctx);
  // 按客户端用户号建立写请求计时，覆盖后续准入和更新。
  auto recordGuard = storageReqWriteRecoder.record(monitor::instanceTagSet(std::to_string(req.userInfo.uid)));
  // 保存标签、重试次数和调用者信息，借用当前上下文供下层检查期限。
  ServiceRequestContext requestCtx{"write", req.tag, req.retryCount, req.userInfo, req.debugFlags, &ctx};
  // 将连接交给操作器按需取得写数据，由链头准入后进入可靠更新路径。
  auto result = co_await storageOperator_.write(requestCtx, req, ctx.transport());
  // 只有外层持有响应时才能检查返回的结果链。
  if (LIKELY(result.hasValue())) {
    // 借用响应值做一致性检查，不移动待返回的结果。
    auto &rsp = *result;
    // 仅检查多项请求却只返回一项的情形，这里没有逐项比较链长。
    if (UNLIKELY(req.payload.next && !rsp.result.next)) {
      auto msg = fmt::format("result length mismatch! req {}, rsp {}", req, rsp);
      XLOG(DFATAL, msg);
      // 在返回内部错误前用相同错误码结束请求统计。
      recordGuard.reportWithCode(StatusCode::kFoundBug);
      // 缺少后续结果时不能把不完整响应当成成功写入交给客户端。
      co_return makeError(StatusCode::kFoundBug, std::move(msg));
    }
    // 若同批同时含成功与失败则触发诊断日志，此语句没有重写各项状态。
    XLOGF_IF(DFATAL,
             !list_all_same(rsp.result, [](auto &r) { return r.lengthInfo.hasError(); }),
             "results should be all success or all failure: {}, {}",
             req,
             rsp.result);
  }
  // 先保留准入拒绝等外层错误，只有成功取得响应才读取批内结果。
  auto code = resultCode(result);
  // 外层成功仍可能包含实际写失败。
  if (LIKELY(code == StatusCode::kOK)) {
    // A client write returns per-payload results; surface the first real batch error
    // (kAbortedByBatch only marks the siblings of the failure) on the request recorder.
    // 优先找首个非连带错误，只有连带中止时退回首个错误，全成功则返回空指针。
    if (const auto *error = findBatchError(result.value().result); UNLIKELY(error != nullptr)) {
      // 只替换监控用的状态码，不改变响应链中各项的原始结果。
      code = error->code();
    }
  }
  // 每批写只报告一次最终选出的状态。
  recordGuard.reportWithCode(code);
  // 将外层错误或完整结果链交还客户端，由客户端决定逐项后续处理。
  co_return result;
}

// 处理链上更新，在本机版本领先时可把新路由和失败结果一并交还前驱。
CoTryTask<UpdateRsp> StorageService::update(serde::CallContext &ctx, const UpdateReq &req) {
  // 记录与客户端写共用的排队时间。
  reportUpdateQueueLatency(ctx);
  // 重同步请求即使来自未填写用户号的旧节点，也归入专用用户号统计。
  const auto uid = req.options.fromResyncWorker ? kResyncWorkerUid : req.userInfo.uid;
  // 用区分后的用户号为本次副本更新计时。
  auto recordGuard = storageReqUpdateRecoder.record(monitor::instanceTagSet(std::to_string(uid)));
  // 操作上下文仍保留原用户、消息标签及重试信息。
  ServiceRequestContext requestCtx{"update", req.tag, req.retryCount, req.userInfo, req.debugFlags, &ctx};
  // 操作器借助当前传输处理更新，批内实际错误已由下层提取到外层。
  auto result = co_await storageOperator_.update(requestCtx, req, ctx.transport());
  // 失败先按原始错误计数，再判断是否需要携带路由信息回复。
  if (UNLIKELY(!result)) {
    // 借用错误对象检查附加信息，构造逐项错误前仍需读取其中的路由。
    auto &error = result.error();
    // 即使稍后返回可序列化的响应值，本次更新仍按失败统计。
    recordGuard.reportWithCode(error.code());
    // 只有路由版本不匹配且附有载荷时才尝试解析单链路由。
    if (error.code() == StorageClientCode::kRoutingVersionMismatch && error.hasPayload()) {
      // This node runs a newer version of the chain: send its routing for the predecessor to follow.
      // 同时确认载荷类型匹配和其中的共享指针非空，避免发送无效路由。
      if (const auto *routing = error.payload<std::shared_ptr<const ChainRouting>>(); routing && *routing) {
        // 用正常响应结构同时承载路由和更新失败信息。
        UpdateRsp rsp;
        // 保留原消息标签，便于前驱将响应对应到本次转发。
        rsp.tag = req.tag;
        // 先复制共享路由引用，后续移走错误对象时路由仍然有效。
        rsp.chainRouting = *routing;
        // 按输入链长度填充同一失败，前驱仍可逐项读取错误。
        rsp.result = list_make_error(req.payload, makeError(std::move(error)));
        // 前驱从结果链取出版本错误，只有附带路由属于当前链时才交给 followChainRouting。
        co_return rsp;
      }
    }
    // 其他错误或不可用的路由载荷保持外层失败形式。
    co_return result;
  }
  // 多项更新若只收到首项结果，无法与转发输入逐项配对。
  if (UNLIKELY(req.payload.next && !result->result.next)) {
    auto msg = fmt::format("result length mismatch! req {}, rsp {}", req, *result);
    XLOG(DFATAL, msg);
    // 将结果链异常计入内部错误，避免落到下方成功统计。
    recordGuard.reportWithCode(StatusCode::kFoundBug);
    // 以协议处理错误替代残缺的更新响应。
    co_return makeError(StatusCode::kFoundBug, std::move(msg));
  }
  // 操作器已将批内错误提升到外层，通过结构检查后才记成功。
  recordGuard.succ();
  // 保留各更新项的版本和长度信息供前驱继续提交处理。
  co_return result;
}

// 为一批范围查询返回末块信息和各自的统计结果。
CoTryTask<QueryLastChunkRsp> StorageService::queryLastChunk(serde::CallContext &ctx, const QueryLastChunkReq &req) {
  // 空范围列表也可贡献默认排队延迟样本。
  reportDefaultQueueLatency(ctx);
  // 无查询范围时直接返回空响应，跳过请求统计和目标查找。
  if (UNLIKELY(req.payloads.empty())) co_return QueryLastChunkRsp{};
  // 按批次计时，下层会将同一版本链的查询合并。
  auto recordGuard = storageReqQueryLastChunkRecorder.record();
  // 使用请求级标签和重试次数建立本次查询上下文。
  ServiceRequestContext requestCtx{"queryLastChunk", req.tag, req.retryCount, req.userInfo, req.debugFlags, &ctx};
  // 操作器按链分组扫描，再按原始范围下标填回末块与累计值。
  auto result = co_await storageOperator_.queryLastChunk(requestCtx, req);
  // 目标定位失败会中断整批，范围参数错误或引擎查询失败则记在对应结果中。
  recordGuard.reportWithCode(resultCode(result));
  // 将各范围是否还有更多块的信息一并返回。
  co_return result;
}

// 接收逐块截断批次，使用首项标识建立共享上下文。
CoTryTask<TruncateChunksRsp> StorageService::truncateChunks(serde::CallContext &ctx, const TruncateChunksReq &req) {
  // 将截断的排队耗时记入公共指标，即使它会修改块数据。
  reportDefaultQueueLatency(ctx);
  // 先排除空批次，确保后续读取首项合法。
  if (UNLIKELY(req.payloads.empty())) co_return TruncateChunksRsp{};
  // 以整次截断调用为统计单位。
  auto recordGuard = storageReqTruncateChunksRecorder.record();
  // 从首项取得批次上下文的标签和重试次数，用户及调试选项取自外层。
  ServiceRequestContext requestCtx{"truncateChunks",
                                   req.payloads.front().tag,
                                   req.payloads.front().retryCount,
                                   req.userInfo,
                                   req.debugFlags,
                                   &ctx};
  // 等待操作器逐项执行截断并按原顺序收集结果。
  auto result = co_await storageOperator_.truncateChunks(requestCtx, req);
  // 统计调用层状态，不把截断成功的块数当成调用状态。
  recordGuard.reportWithCode(resultCode(result));
  // 将每项截断结果留给请求方核对。
  co_return result;
}

// 处理按范围定位再删除块的批量请求。
CoTryTask<RemoveChunksRsp> StorageService::removeChunks(serde::CallContext &ctx, const RemoveChunksReq &req) {
  // 删除入口使用默认排队统计，不计入链上更新排队。
  reportDefaultQueueLatency(ctx);
  // 没有范围时直接结束，避免对空容器取首项。
  if (UNLIKELY(req.payloads.empty())) co_return RemoveChunksRsp{};
  // 统计一次批量删除，包含下层查找和实际删除时间。
  auto recordGuard = storageReqRemoveChunksRecorder.record();
  // 借用调用上下文，取首个删除项的标签与重试次数标识本批。
  ServiceRequestContext requestCtx{"removeChunks",
                                   req.payloads.front().tag,
                                   req.payloads.front().retryCount,
                                   req.userInfo,
                                   req.debugFlags,
                                   &ctx};
  // 操作器按范围查块并逐个删除，后续检查失败时仍保留此前已删除的数量。
  auto result = co_await storageOperator_.removeChunks(requestCtx, req);
  // 仅按整次调用的外层状态报告请求指标。
  recordGuard.reportWithCode(resultCode(result));
  // 保留各范围独立的删除进度和错误。
  co_return result;
}

// 为副本重同步的起始阶段收集当前目标信息。
CoTryTask<TargetSyncInfo> StorageService::syncStart(serde::CallContext &ctx, const SyncStartReq &req) {
  // 此方法在同步池执行，排队指标仍归入默认类别。
  reportDefaultQueueLatency(ctx);
  // 从操作器等待同步信号量之前开始为本次启动请求计时。
  auto recordGuard = storageReqSyncStartRecorder.record();
  // 传入上下文供下层核对剩余时间、目标状态并按需发送拉取数据。
  auto result = co_await storageOperator_.syncStart(ctx, req);
  // 记录本轮同步准备是否成功，不能据此判断整个重同步已完成。
  recordGuard.reportWithCode(resultCode(result));
  // 把初始信息或准入、传输错误返回给发起同步的前驱。
  co_return result;
}

// 根据前驱指定的扫描边界返回一页同步块信息。
CoTryTask<SyncChunkPage> StorageService::syncScan(serde::CallContext &ctx, const SyncScanReq &req) {
  // 同步扫描与同步启动共用默认排队指标。
  reportDefaultQueueLatency(ctx);
  // 每页单独计时，包含与 syncStart 和 getAllChunkMetadata 竞争扫描名额的时间。
  auto recordGuard = storageReqSyncScanRecorder.record();
  // 有请求时限时，取得名额后先检查过期，未过期但已耗时至少一半则返回资源忙。
  auto result = co_await storageOperator_.syncScan(ctx, req);
  // 将非法范围、超时或目标变化等错误归到本页请求。
  recordGuard.reportWithCode(resultCode(result));
  // 扫描前后须为同一存储实例，前驱用成功页的 coveredEnd 推进扫描范围。
  co_return result;
}

// 将同步完成通知交给接收端目标表处理。
CoTryTask<SyncDoneRsp> StorageService::syncDone(serde::CallContext &ctx, const SyncDoneReq &req) {
  // 完成通知使用默认池，其等待与元数据扫描共用排队指标。
  reportDefaultQueueLatency(ctx);
  // 单独计时完成通知，区分前面的数据扫描阶段。
  auto recordGuard = storageReqSyncDoneRecorder.record();
  // 传入上下文指针，使目标表在发布状态前能检查调用期限。
  auto result = co_await storageOperator_.syncDone(req, &ctx);
  // 根据目标定位和状态更新结果报告完成通知是否成功。
  recordGuard.reportWithCode(resultCode(result));
  // 前驱还会检查响应内的 lengthInfo，零表示完成通知已处理。
  co_return result;
}

// 获取本机磁盘的空间信息和用户限流规则匹配结果。
CoTryTask<SpaceInfoRsp> StorageService::spaceInfo(serde::CallContext &ctx, const SpaceInfoReq &req) {
  // 空间查询排队样本归入通用服务指标。
  reportDefaultQueueLatency(ctx);
  // 一次采集覆盖本次查询涉及的所有磁盘。
  auto recordGuard = storageReqSpaceInfoRecorder.record();
  // 操作器把强制刷新选项传给目标管理器并补上每盘规则索引。
  auto result = co_await storageOperator_.spaceInfo(req);
  // 空间信息获取失败时直接按外层错误码报告。
  recordGuard.reportWithCode(resultCode(result));
  // 返回磁盘列表供调用方按磁盘索引读取。
  co_return result;
}

// 将目标创建交给统一管理入口，确保鉴权通过前不进入本地创建流程。
CoTryTask<CreateTargetRsp> StorageService::createTarget(serde::CallContext &ctx, const CreateTargetReq &req) {
  // 在鉴权计时开始前采集创建请求的排队耗时。
  reportDefaultQueueLatency(ctx);
  // 创建和拒绝路径共用此守卫，由管理入口负责报告一次。
  auto recordGuard = storageReqCreateTargetRecorder.record();
  // 等待统一入口完成鉴权和审计，当前协程保留请求及守卫的生命周期。
  co_return co_await runAdminOperation(storageOperator_,
                                       // 构造延迟执行的创建任务，获准后才调用本地目标管理器。
                                       storageOperator_.createTarget(req),
                                       "createTarget",
                                       req,
                                       ctx,
                                       recordGuard);
}

// 接收目标离线请求，并保留请求期限供目标表发布前复核。
CoTryTask<OfflineTargetRsp> StorageService::offlineTarget(serde::CallContext &ctx, const OfflineTargetReq &req) {
  // 将离线请求分派前的等待记入默认指标。
  reportDefaultQueueLatency(ctx);
  // 离线计时从鉴权前开始，覆盖最后一个在线目标的保护检查。
  auto recordGuard = storageReqOfflineTargetRecorder.record();
  // 将授权失败或实际离线结果统一交给管理入口记录。
  co_return co_await runAdminOperation(storageOperator_,
                                       // 非强制请求按查到的快照检查目标是否兼任链首尾，发布前另在写锁内复查期限。
                                       storageOperator_.offlineTarget(req, &ctx),
                                       "offlineTarget",
                                       req,
                                       ctx,
                                       recordGuard);
}

// 在统一鉴权后移除满足状态和引用要求的目标。
CoTryTask<RemoveTargetRsp> StorageService::removeTarget(serde::CallContext &ctx, const RemoveTargetReq &req) {
  // 记录目标移除进入管理流程前的等待时间。
  reportDefaultQueueLatency(ctx);
  // 用同一计时守卫覆盖拒绝、状态检查和实际移除。
  auto recordGuard = storageReqRemoveTargetRecorder.record();
  // 把尚未执行的移除任务与当前身份信息交给统一管理流程。
  co_return co_await runAdminOperation(storageOperator_,
                                       // 下层先核对离线状态、链归属和存活引用，再移除本地目标及表项。
                                       storageOperator_.removeTarget(req),
                                       "removeTarget",
                                       req,
                                       ctx,
                                       recordGuard);
}

// 从当前目标表查询全部目标描述。
CoTryTask<QueryTargetsRsp> StorageService::queryTargets(serde::CallContext &ctx, const QueryTargetsReq &req) {
  // 将目标查询的等待计入默认队列延迟。
  reportDefaultQueueLatency(ctx);
  // 读取整份目标快照只计一次调用。
  auto recordGuard = storageReqQueryTargetsRecorder.record();
  // 只读查询直接进入操作器，复制目标描述时清空进程内的强弱引用。
  auto result = co_await storageOperator_.queryTargets(req);
  // 按查询结果报告状态，空目标表也可成功返回。
  recordGuard.reportWithCode(resultCode(result));
  // 把快照中的描述列表交给序列化层。
  co_return result;
}

// 授权后启用指定目标，并可等待迁移到请求指定的链。
CoTryTask<EnableTargetRsp> StorageService::enableTarget(serde::CallContext &ctx, const EnableTargetReq &req) {
  // 先分开记录排队耗时，避免与启用后的状态等待混淆。
  reportDefaultQueueLatency(ctx);
  // 请求级计时包含鉴权和操作器轮询目标状态的耗时。
  auto recordGuard = storageReqEnableTargetRecorder.record();
  // 由管理入口决定能否执行启用任务并记录最终身份和状态。
  co_return co_await runAdminOperation(storageOperator_,
                                       // 最多检查 1000 轮，每轮未就绪休眠 100 毫秒，已就绪但目的链不符则立即报错。
                                       storageOperator_.enableTarget(req),
                                       "enableTarget",
                                       req,
                                       ctx,
                                       recordGuard);
}

// 汇总本机各块引擎按块大小划分的使用情况。
CoTryTask<ChunkEngineUsageRsp> StorageService::chunkEngineUsage(serde::CallContext &ctx,
                                                                const ChunkEngineUsageReq &req) {
  // 将引擎统计请求的排队样本计入默认指标。
  reportDefaultQueueLatency(ctx);
  // 计时范围包含遍历各盘并查询引擎计数。
  auto recordGuard = storageReqChunkEngineUsageRecorder.record();
  // 操作器按磁盘汇总目标错误标志，并从引擎读取分组与空间用量。
  auto result = co_await storageOperator_.chunkEngineUsage(req);
  // 报告查询状态，响应内的磁盘错误标志不等同于调用失败。
  recordGuard.reportWithCode(resultCode(result));
  // 逐盘返回块大小对应的使用量及分组计数。
  co_return result;
}

// 根据链号查询目标，并可附带指定块的元数据。
CoTryTask<QueryChunkRsp> StorageService::queryChunk(serde::CallContext &ctx, const QueryChunkReq &req) {
  // 采集查询进入目标定位前的排队时间。
  reportDefaultQueueLatency(ctx);
  // 同一次计时包含目标查询及可选的块查询。
  auto recordGuard = storageReqQueryChunkRecorder.record();
  // 下层按链定位，只有存储对象存在且块号非空才进一步查块。
  auto result = co_await storageOperator_.queryChunk(req);
  // 目标定位失败会反映到外层状态，块查询细节仍在响应中。
  recordGuard.reportWithCode(resultCode(result));
  // 返回已剔除本地对象引用的目标描述及可选元数据。
  co_return result;
}

// 为校验等任务提供整表或分页的块元数据响应。
CoTryTask<GetAllChunkMetadataRsp> StorageService::getAllChunkMetadata(serde::CallContext &ctx,
                                                                      const GetAllChunkMetadataReq &req) {
  // 该方法使用同步池，但与普通查询共用排队延迟指标。
  reportDefaultQueueLatency(ctx);
  // 每次请求单独计时，分页调用不跨页持有此守卫。
  auto recordGuard = storageReqGetAllChunkMetadataRecorder.record();
  // 操作器借上下文在扫描前检查期限，并校验页大小和序列化后的响应大小。
  auto result = co_await storageOperator_.getAllChunkMetadata(req, &ctx);
  // 报告本页状态，超出消息上限也计为请求错误。
  recordGuard.reportWithCode(resultCode(result));
  // 分页时将下一页起点连同当前元数据一起返回。
  co_return result;
}

// 处理多个块号或时间范围的列举请求。
CoTryTask<ListChunksRsp> StorageService::listChunks(serde::CallContext &ctx, const ListChunksReq &req) {
  // 先记录默认排队时间，空列表也可产生样本。
  reportDefaultQueueLatency(ctx);
  // 没有列举条件时直接返回空响应，不执行目标查询。
  if (UNLIKELY(req.payloads.empty())) co_return ListChunksRsp{};
  // 非空请求按整批计时，不按列出的块数计次。
  auto recordGuard = storageReqListChunksRecorder.record();
  // 使用请求级标签、重试信息和用户身份构造列举上下文。
  ServiceRequestContext requestCtx{"listchunks", req.tag, req.retryCount, req.userInfo, req.debugFlags, &ctx};
  // 等待操作器选择时间范围或块号查询路径并按输入位置组织结果。
  auto result = co_await storageOperator_.listChunks(requestCtx, req);
  // 记录请求级状态，单个列举范围仍可能携带错误。
  recordGuard.reportWithCode(resultCode(result));
  // 保留各范围的块列表及状态供客户端逐项消费。
  co_return result;
}

// 在同一目标快照上合并查询多条链的块元数据。
CoTryTask<MergeQueryChunksRsp> StorageService::mergeQueryChunks(serde::CallContext &ctx,
                                                                const MergeQueryChunksReq &req) {
  // 将跨链查询的分派等待计入默认队列指标。
  reportDefaultQueueLatency(ctx);
  // 多条链共享一次请求计时和最终状态。
  auto recordGuard = storageReqMergeQueryChunksRecorder.record();
  // 保留与其他查询相同的调用签名，当前操作器只读取 req，未使用这个上下文。
  ServiceRequestContext requestCtx{"mergeQueryChunks", req.tag, req.retryCount, req.userInfo, req.debugFlags, &ctx};
  // 下层校验范围、链号和引擎前缀的唯一性，再从多个来源合并查询。
  auto result = co_await storageOperator_.mergeQueryChunks(requestCtx, req);
  // 任一来源无法定位或结果前缀未知都会反映在整批状态中。
  recordGuard.reportWithCode(resultCode(result));
  // 将已从引擎前缀映射回来源链号的块信息交还调用方。
  co_return result;
}

// 接收批量复制任务并按请求顺序返回每项结果。
CoTryTask<BatchCopyRsp> StorageService::batchCopy(serde::CallContext &ctx, const BatchCopyReq &req) {
  // 复制走通用排队统计，后续读取源块的时间另计在请求内。
  reportDefaultQueueLatency(ctx);
  // 空批次无需访问首项或发起远端读取。
  if (UNLIKELY(req.payloads.empty())) co_return BatchCopyRsp{};
  // 按整批统计复制调用，包含下层等待源块和更新目的块的时间。
  auto recordGuard = storageReqBatchCopyRecorder.record();
  // 用首个复制项提供批次标签及重试次数，保留外层用户和调试信息。
  ServiceRequestContext requestCtx{"batchCopy",
                                   req.payloads.front().tag,
                                   req.payloads.front().retryCount,
                                   req.userInfo,
                                   req.debugFlags,
                                   &ctx};
  // 传入原连接逐项执行复制，遇到通道锁定时下层为剩余项直接填入锁定错误。
  auto result = co_await storageOperator_.batchCopy(requestCtx, req, ctx.transport());
  // 外层调用成功也可能包含失败的复制项，此处不合并逐项错误。
  recordGuard.reportWithCode(resultCode(result));
  // 保留与输入顺序对应的复制结果，让客户端区分各项状态。
  co_return result;
}

}  // namespace hf3fs::storage
