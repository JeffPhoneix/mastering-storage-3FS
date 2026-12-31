#include <folly/container/F14Map.h>

#include "ClientRequestContext.h"
#include "OperationResultStats.h"
#include "StorageClient.h"
#include "StorageClientMetrics.h"
#include "common/logging/LogHelper.h"

namespace hf3fs::storage::client {

/* Helper functions for operations */

// 将调用方的连续操作转成可分组和重排的指针列表，结果仍写回原对象。
template <OpType Op>
std::vector<Op *> createVectorOfPtrsFromOps(std::span<Op> ops) {
  // 列表只持有地址，原操作数组须覆盖异步处理和结果收集。
  std::vector<Op *> ptrs;
  // 已知操作总数，预留每项一个指针的位置。
  ptrs.reserve(ops.size());

  // 按输入顺序引用每个操作，保留与调用方下标的对应关系。
  for (auto &op : ops) {
    // 保存原对象地址，重试时只需复制指针。
    ptrs.push_back(&op);
  }

  // 返回拥有指针数组但不拥有操作的容器。
  return ptrs;
}

// 对已经筛选或分组的操作统一写回批次错误。
template <OpType Op>
void setErrorCodeOfOps(const std::vector<Op *> &ops, Status status) {
  // 逐项访问该组指向的原操作，其他组不受影响。
  for (auto op : ops) {
    // 通过操作自身的接口转换状态，兼容不同结果类型。
    op->setErrorCode(status);
  }
}

// 对尚未拆分的连续操作直接写回公共错误。
template <OpType Op>
void setErrorCodeOfOps(const std::span<Op> &ops, Status status) {
  // 按引用遍历原数组，避免修改操作副本。
  for (auto &op : ops) {
    // 每项都留下失败结果，调用方可逐项检查。
    op.setErrorCode(status);
  }
}

// 扫描整批最终结果，追加失败指针并按诊断级别合并日志。
template <OpType Op>
void collectFailedOps(const std::vector<Op *> &ops, std::vector<Op *> &failedOps, ClientRequestContext &requestCtx) {
  // 采用存储层的诊断分类，块不存在等预期结果仍可能是操作失败。
  OperationResultStats resultStats(OperationResultStats::Collector::kStorage);
  // Details are batched per level: one log call per level instead of one per operation.
  // 以日志级别为键缓存文本，未启用的级别无需构造详情。
  folly::F14FastMap<OperationLogLevel, std::string> detailLogs;
  // Storage summaries preserve the highest selected detail level after per-kind limits.
  // 从最低级别开始，逐项保留本批选出的最高详情级别。
  OperationLogLevel maxLogLevel = OperationLogLevel::kDebug5;
  // 遍历所有输入，成功项也计入完成量和分类统计。
  for (size_t opIndex = 0; opIndex < ops.size(); opIndex++) {
    // 下标只表示本次收集列表中的位置，跨事务合并后可能与提交者的数组下标不同。
    const auto &op = ops[opIndex];
    // 先只取状态码，未启用详情时无需复制完整错误消息。
    const auto code = op->statusCode();
    // 先累计本项所属类别，后续限额判断包含当前结果。
    const auto resultKind = resultStats.classifyAndRecord(code);
    // 冲突与错误各用自己的详情额度，超额项降到调试级别。
    const auto logLevel = selectDetailLogLevel(resultKind, resultStats);
    // 仅在当前日志类别允许输出时拼接操作上下文。
    if (STORAGE_DETAIL_LOG_ENABLED(logLevel)) {
      // 同级别的多条操作共用一个文本缓冲区。
      auto &details = detailLogs[logLevel];
      // 从第二条起加换行，分隔同级别的不同操作。
      if (!details.empty()) {
        details.push_back('\n');
      }
      // 用一基序号、请求号和用户调用号关联明细，失败标记取自实际状态。
      fmt::format_to(std::back_inserter(details),
                     "#{}/{} {} {} operation {} with id {}, "
                     "{}, user: {}/{}, usercall: #{}, status: {}{}",
                     opIndex + 1,
                     ops.size(),
                     op->failure() ? "Failed" : "Done",
                     nameof::nameof_short_type<Op>(),
                     fmt::ptr(op),
                     op->requestId,
                     op->logContext(),
                     requestCtx.userInfo.uid,
                     requestCtx.userInfo.gid,
                     requestCtx.userCallId,
                     op->status(),
                     // 调用方未提供来源时省略整个后缀。
                     op->callerInfo.empty() ? std::string() : fmt::format(", caller: {}", op->callerInfo));
    }
    // 即使未输出详情也保留选定级别，供重试后的汇总使用。
    maxLogLevel = std::max(maxLogLevel, logLevel);
    // 例如缺块虽归入预期结果，读操作仍会按自身的失败状态进入列表。
    if (op->failure()) {
      // 追加原对象指针，不清空调用者已有的失败列表。
      failedOps.push_back(op);
    }
  }

  // 每个收集到详情的级别只提交一次日志。
  for (const auto &[level, details] : detailLogs) {
    STORAGE_LOG(level, details);
  }

  // 仅在发生过重试且仍有失败项时输出汇总。
  if (requestCtx.retryCount > 0 && !failedOps.empty()) {
    // The summary is only as severe as the failures it summarizes.
    STORAGE_LOGF(maxLogLevel,
                 "Finally collected {}/{} failed {} operations {} issued by user {}/{}, usercall: #{}",
                 failedOps.size(),
                 ops.size(),
                 nameof::nameof_short_type<Op>(),
                 fmt::ptr(&ops),
                 requestCtx.userInfo.uid,
                 requestCtx.userInfo.gid,
                 requestCtx.userCallId);
  }
  // 请求维度统计全部完成项，包括最终失败的操作。
  num_completed_ops.addSample(ops.size(), requestCtx.requestTagSet);
  // 同一批完成量另按用户维度记录。
  num_completed_ops_per_user.addSample(ops.size(), requestCtx.userTagSet);
}

// 按失败原因统计进入待重试集合的操作，下一轮预算耗尽时这些操作可能没有再次发送。
template <OpType Op>
void reportNumRetriedOps(const std::vector<Op *> &ops, ClientRequestContext &requestCtx) {
  // 使用监控系统支持的状态码列细分重试原因。
  constexpr auto kMetricStatusCodeTag = monitor::TagKey::kStatusCode;
  // 同一状态码只需累计一个计数。
  std::unordered_map<status_code_t, uint32_t> errorCodeCount;

  // 遍历重试循环筛出的剩余操作。
  for (auto op : ops) {
    // 只计当前仍失败的项，防止成功状态混入重试原因。
    if (op->failure()) {
      // 用状态码聚合，忽略同类错误消息的文本差异。
      errorCodeCount[op->statusCode()]++;
    }
  }

  // 按错误类别批量上报，避免每个操作单独构造标签。
  for (const auto &[error, count] : errorCodeCount) {
    // 在原请求标签上补充可读的状态码名称。
    auto errorCodeTagSet =
        requestCtx.requestTagSet.newTagSet(kMetricStatusCodeTag, std::string(StatusCode::toString(error)));
    // 用户维度也按相同的错误名称分组。
    auto errorCodeUserTagSet =
        requestCtx.userTagSet.newTagSet(kMetricStatusCodeTag, std::string(StatusCode::toString(error)));
    // 按请求类型累计该原因触发的重试项数。
    num_retried_ops.addSample(count, errorCodeTagSet);
    // 同时记录该用户在此原因下的重试量。
    num_retried_ops_per_user.addSample(count, errorCodeUserTagSet);
  }
}

// 重试结束后检查失败操作的通道归还情况，并统计最终错误分布。
template <OpType Op>
void reportNumFailedOps(std::vector<Op *> &failedOps, ClientRequestContext &requestCtx) {
  // 这里只查外层通道号，组合更新实际持有的子项通道须由 MultiIO::releaseChannel 逐个归还。
  for (auto op : failedOps) {
    // 非零编号说明操作仍占用通道，此处仅诊断，不替代释放路径。
    XLOGF_IF(DFATAL,
             op->routingTarget.channel.id != ChannelId{0},
             "Found {} assigned to failed operation {} {} not released, user: {}/{}, usercall: #{}",
             op->routingTarget.channel,
             nameof::nameof_short_type<Op>(),
             fmt::ptr(op),
             requestCtx.userInfo.uid,
             requestCtx.userInfo.gid,
             requestCtx.userCallId);
  }

  // 最终失败与重试指标使用相同的状态码维度。
  constexpr auto kMetricStatusCodeTag = monitor::TagKey::kStatusCode;
  // 独立汇总最终状态，避免把中间重试次数算作失败数。
  std::unordered_map<status_code_t, uint32_t> failedCount;

  // 再次读取列表所指操作的当前结果。
  for (auto op : failedOps) {
    // 跳过已不再失败的操作。
    if (op->failure()) {
      // 每个仍失败的条目为对应错误码贡献一次计数。
      failedCount[op->statusCode()]++;
    }
  }

  // 每种最终错误分别写入请求和用户指标。
  for (const auto &[error, count] : failedCount) {
    // 保留请求标签并附加最终状态码。
    auto tagSet = requestCtx.requestTagSet.newTagSet(kMetricStatusCodeTag, std::string(StatusCode::toString(error)));
    // 保留用户标签以便按用户区分失败原因。
    auto userTagSet = requestCtx.userTagSet.newTagSet(kMetricStatusCodeTag, std::string(StatusCode::toString(error)));
    // 记录该请求类别下的最终失败项数。
    num_failed_ops.addSample(count, tagSet);
    // 同一错误码的用户计数与请求计数共用本次汇总。
    num_failed_ops_per_user.addSample(count, userTagSet);
  }
}

// 为单个操作收回其持有的通道，组合操作可涉及多个子项。
template <OpType Op>
void releaseChannelsForOp(UpdateChannelAllocator &chanAllocator, Op *op) {
  // 建立局部批次，作用域结束时自动提交归还。
  auto chanBatch = chanAllocator.batch();
  // 由操作跳过零号并清空有效通道，组合操作会逐个释放子项。
  op->releaseChannel(chanBatch);
}

// 将多项归还合并到一次批次析构中，减少共享池加锁次数。
template <OpType Op>
void releaseChannelsForOps(UpdateChannelAllocator &chanAllocator, const std::vector<Op *> &ops) {
  // 遍历阶段只使用本地暂存区。
  auto chanBatch = chanAllocator.batch();
  // 对每个原操作执行释放，已清空的通道不会重复入池。
  for (auto &op : ops) {
    // 操作立即失去编号，离开函数时才统一放回共享池。
    op->releaseChannel(chanBatch);
  }
}

// 为非空发送批次准备通道，容量不足时也回收操作原有的编号。
template <OpType Op>
bool allocateChannelsForOps(UpdateChannelAllocator &chanAllocator, const std::vector<Op *> &ops, bool reallocate) {
  // 本批新申请共享一次提交，登记期间不持有池锁。
  auto chanBatch = chanAllocator.batch();

  // 遍历即将发送的操作，组合操作可继续展开为子项。
  for (auto &op : ops) {
    // 重试默认沿用已有编号和序号，开启重分配才换序号，零号始终申请新编号。
    op->allocateChannel(chanBatch, reallocate);
  }

  // 新编号必须整批取齐，失败时已有通道的换序号动作可能已经生效。
  if (!chanBatch.commit()) {
    // 遍历整个批次以覆盖本次未申请新编号的旧持有者。
    for (auto &op : ops) {
      // 将仍有效的编号登记归还，批次析构时提交。
      op->releaseChannel(chanBatch);
    }
    // 调用方将整批标为 kResourceBusy，本轮不发送，后续重试须重新取号。
    return false;
  }

  // 调试信息访问首项，调用方应只对非空批次执行分配。
  XLOGF(DBG7,
        "Allocated new channel ids to {} {} ops, first op {} assigned to {}",
        ops.size(),
        nameof::nameof_short_type<Op>(),
        fmt::ptr(ops.front()),
        ops.front()->routingTarget.channel);

  // 此时可使用各操作的通道构造更新标签，尚未发送请求。
  return true;
}

}  // namespace hf3fs::storage::client
