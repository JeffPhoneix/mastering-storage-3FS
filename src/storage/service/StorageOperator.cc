#include "storage/service/StorageOperator.h"

#include <algorithm>
#include <boost/range/adaptor/reversed.hpp>
#include <fmt/format.h>
#include <folly/Likely.h>
#include <folly/ScopeGuard.h>
#include <folly/container/Enumerate.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <string_view>
#include <utility>

#include "common/monitor/Recorder.h"
#include "common/net/MessageHeader.h"
#include "common/net/RDMAControl.h"
#include "common/net/RequestOptions.h"
#include "common/net/RequestStatus.h"
#include "common/serde/Serde.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"
#include "common/utils/ZSTD.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "fbs/storage/Common.h"
#include "storage/aio/BatchReadJob.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"
#include "storage/service/HotChunkCache.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {
// 同一磁盘上的请求合并记账，分别约束吞吐量和操作次数。
struct QosDiskCharge {
  // 用本机磁盘下标查速率快照，同盘多个目标共用预算。
  uint32_t diskIndex{};
  // 读按实际分段长度累计，写按写载荷声明的字节数累计。
  uint64_t bytes{};
  // 每个读段或写载荷各占一次操作。
  uint64_t ios{};
};

namespace {

// Bound how much fragment verification and copying a batch can do on a read-pool thread.
// 用整批命中的对齐字节数决定是否在当前读线程池完成缓存复制。
constexpr auto kReadPoolCacheBytes = 1_MB;

// 目标查找阶段单独记录路由和状态错误。
monitor::OperationRecorder storageReadPrepareTarget{"storage.read_prepare_target",
                                                    std::nullopt,
                                                    /*recordErrorCode=*/true};
// 区分缓冲池分配失败与后续磁盘读取失败。
monitor::OperationRecorder storageReadPrepareBuffer{"storage.read_prepare_buffer",
                                                    std::nullopt,
                                                    /*recordErrorCode=*/true};
// 统计所有目标完成元数据准备的总耗时。
monitor::OperationRecorder storageReadPrepareMeta{"storage.read_prepare_meta"};
// 这里只计读任务送入工作队列的时间。
monitor::OperationRecorder storageAioEnqueueRecoder{"storage.aio_enqueue"};

// 从入队结束计到整批读任务发出完成通知。
monitor::OperationRecorder storageWaitAioRecoder{"storage.wait_aio"};
// 单独测量向对端申请传输的等待时间。
monitor::OperationRecorder storageApplyTransmissionRecorder{"storage.apply_transmission"};
// 按网卡观察回传并发名额的等待与过期。
monitor::OperationRecorder storageWaitSemRecoder{"storage.wait_sem", std::nullopt, /*recordErrorCode=*/true};
// 统计从读结果组装远端写批次的耗时。
monitor::OperationRecorder storageWaitBatchRecoder{"storage.wait_batch"};
// 记录回传数据的等待时间和传输错误码。
monitor::OperationRecorder storageWaitPostRecoder{"storage.wait_post", std::nullopt, /*recordErrorCode=*/true};
// 覆盖读任务收尾和后续回传两个阶段。
monitor::OperationRecorder storageWaitAioAndPostRecoder{"storage.wait_aio_and_post",
                                                        std::nullopt,
                                                        /*recordErrorCode=*/true};

// 样本值是单批读操作数，按批次观察分布。
monitor::DistributionRecorder storageReqReadSize{"storage.req_read.size"};
// 读计数包含批内返回错误的操作。
monitor::CountRecorder storageReadCount{"storage.read.count"};
// 仅累加长度有效的返回字节。
monitor::CountRecorder storageReadBytes{"storage.read.bytes"};
// 单列跳过网络回传的读校验流量。
monitor::CountRecorder storageVerifyBytes{"storage.verify.bytes"};
// 采样回调按两次采样之间的累计值计算平均读长度。
monitor::LambdaRecorder storageReadAvgBytes{"storage.read.avg_bytes"};
// 按设备统计因出口带宽不足而拒绝的批次。
monitor::CountRecorder storageReadNicThrottledCount{"storage.read.nic_throttled"};
// 回传总量同时包含传统写回和客户端拉取。
monitor::CountRecorder rdmaWriteBytesRecorder{"storage.rdma_write.bytes"};
// 从回传总量中单列拉取模式的字节数。
monitor::CountRecorder rdmaPullBytesRecorder{"storage.rdma_pull.bytes"};

// 按用户累计客户端写入口返回的成功字节。
monitor::CountRecorder storageWriteBytes{"storage.req_write.bytes"};
// 记录客户端写入口成功的写操作数。
monitor::CountRecorder storageWriteCount{"storage.req_write.count"};

// 累计链内更新成功返回的字节。
monitor::CountRecorder storageUpdateBytes{"storage.req_update.bytes"};
// 统计更新入口成功的写操作次数。
monitor::CountRecorder storageUpdateWriteCount{"storage.req_update.count"};

// 同一请求分段等待时合并上报一次延迟。
monitor::OperationRecorder storageUserQosWaitRecorder{"storage.qos_wait"};
// 计算发生等待的请求所占磁盘字节。
monitor::CountRecorder storageUserQosWaitBytes{"storage.qos_wait.bytes"};
// 按操作和优先级统计配额拒绝次数。
monitor::CountRecorder storageUserQosRejectedCount{"storage.qos_rejected"};

// 汇总本地写处理路径的字节数。
monitor::CountRecorder storageTotalWriteBytes{"storage.write.bytes"};

// 观察一次链式更新的整体结果。
monitor::OperationRecorder storageHandleUpdateRecorder{"storage.handle_update", std::nullopt, /*recordErrorCode=*/true};
// 通过标签区分更新结束时各类资源的释放成本。
monitor::OperationRecorder storageUpdateCleanupRecorder{"storage.update_cleanup"};
// 标识操作上下文容器的销毁耗时。
const monitor::TagSet opContextsCleanupTag{{monitor::TagKey::kTag, "op_contexts"}};
// 标识归还写缓冲区的耗时。
const monitor::TagSet bufferReleaseTag{{monitor::TagKey::kTag, "buffer_release"}};
// 标识释放追踪对象的耗时。
const monitor::TagSet traceReleaseTag{{monitor::TagKey::kTag, "trace_release"}};
// 单列提交上下文的清理开销。
const monitor::TagSet commitContextsCleanupTag{{monitor::TagKey::kTag, "commit_contexts"}};
// 把块锁释放与等锁延迟分开统计。
const monitor::TagSet chunkUnlockTag{{monitor::TagKey::kTag, "chunk_unlock"}};
// 记录替换目标引用的成本。
const monitor::TagSet targetReplaceTag{{monitor::TagKey::kTag, "target_replace"}};
// 标识写入引起的热块缓存失效。
const monitor::TagSet cacheInvalidateTag{{monitor::TagKey::kTag, "cache_invalidate"}};
// 记录本地更新阶段返回的状态。
monitor::OperationRecorder storageDoUpdateRecoder{"storage.do_update", std::nullopt, /*recordErrorCode=*/true};
// 观察从对端拉取写数据前的并发等待。
monitor::OperationRecorder storageWriteWaitSemRecoder{"storage.write_wait_sem", std::nullopt, /*recordErrorCode=*/true};
// 记录取回写数据的传输结果。
monitor::OperationRecorder storageWriteWaitPostRecoder{"storage.write_wait_post",
                                                       std::nullopt,
                                                       /*recordErrorCode=*/true};
// 统计更新所需本地缓冲区的准备成本。
monitor::OperationRecorder storageWritePrepareBufferRecorder{"storage.write_prepare_buffer",
                                                             std::nullopt,
                                                             /*recordErrorCode=*/true};
// 单列写缓冲检查阶段的耗时。
monitor::OperationRecorder storageWriteCheckBufferRecorder{"storage.write_check_buffer",
                                                           std::nullopt,
                                                           /*recordErrorCode=*/true};
// 区分持久化阶段和最终提交阶段的错误。
monitor::OperationRecorder storageDoPersistRecoder{"storage.do_persist", std::nullopt, /*recordErrorCode=*/true};
// 记录本地提交作业的返回码。
monitor::OperationRecorder storageDoCommitRecoder{"storage.do_commit", std::nullopt, /*recordErrorCode=*/true};
// 统计单次范围查询的耗时和失败原因。
monitor::OperationRecorder storageDoQueryRecoder{"storage.do_query", std::nullopt, /*recordErrorCode=*/true};
// 累计底层查询返回的块数。
monitor::CountRecorder storageNumChunksInQueryRes{"storage.do_query.num_chunks"};
// 测量同一块上更新互斥造成的排队时间。
monitor::OperationRecorder waitChunkLockRecorder{"storage.wait_chunk_lock"};
// 跟踪单块截断的结果。
monitor::OperationRecorder storageDoTruncateRecoder{"storage.do_truncate", std::nullopt, /*recordErrorCode=*/true};
// 跟踪删除操作进入更新链后的返回状态。
monitor::OperationRecorder storageDoRemoveRecoder{"storage.do_remove", std::nullopt, /*recordErrorCode=*/true};
// 统计删除路径处理的块数量。
monitor::CountRecorder storageNumChunksRemoved{"storage.do_remove.num_chunks"};
// 单列目录清扫涉及的具名对象数。
monitor::CountRecorder sweptBlobs{"blob_dir.removed_blobs", monitor::instanceTagSet("sweep_dir")};
// 从旧索引中提取对象长度，累计本次清扫字节。
monitor::CountRecorder sweptBlobBytes{"blob_dir.removed_blob_bytes", monitor::instanceTagSet("sweep_dir")};
// 记录发起同步到生成响应的耗时。
monitor::OperationRecorder syncStartRecorder{"storage.sync_start", std::nullopt, /*recordErrorCode=*/true};
// 追踪分页同步扫描的错误码。
monitor::OperationRecorder syncScanRecorder{"storage.sync_scan", std::nullopt, /*recordErrorCode=*/true};
// 分离同步元数据的序列化成本。
monitor::OperationRecorder syncStartSerializeMetadataRecorder{"storage.sync_start.serialize_metadata"};
// 观察同步快照压缩是否成功。
monitor::OperationRecorder syncStartCompressMetadataRecorder{"storage.sync_start.compress_metadata",
                                                             std::nullopt,
                                                             /*recordErrorCode=*/true};
// 单列同步快照经远程拉取交付的耗时。
monitor::OperationRecorder syncStartRdmaPullRecorder{"storage.sync_start.rdma_pull",
                                                     std::nullopt,
                                                     /*recordErrorCode=*/true};
// 跟踪结束同步时目标状态转换的结果。
monitor::OperationRecorder syncDoneRecorder{"storage.sync_done", std::nullopt, /*recordErrorCode=*/true};

// 记录整个批量删除请求的耗时。
monitor::OperationRecorder storageReqRemoveChunksRecoder{"storage.req_remove_chunks",
                                                         std::nullopt,
                                                         /*recordErrorCode=*/true};
// 将单个范围的删除成本从整批中拆出。
monitor::OperationRecorder storageRemoveRangeRecoder{"storage.remove_range", std::nullopt, /*recordErrorCode=*/true};

// 观察按块键列举的操作结果。
monitor::OperationRecorder storageListChunksRecoder{"storage.list_chunks", std::nullopt, /*recordErrorCode=*/true};
// 单独统计时间戳索引上的列举操作。
monitor::OperationRecorder storageListChunksByTimestampRecoder{"storage.list_chunks_by_timestamp",
                                                               std::nullopt,
                                                               /*recordErrorCode=*/true};

// 按请求度量一批复制操作。
monitor::OperationRecorder storageReqCopyRecorder{"storage.req_copy", std::nullopt, /*recordErrorCode=*/true};
// 把单个目标块的复制耗时与整批耗时分开。
monitor::OperationRecorder storageDoCopyRecorder{"storage.do_copy", std::nullopt, /*recordErrorCode=*/true};
// 累计复制路径记录的数据量。
monitor::CountRecorder storageCopyBytes{"storage.req_copy.bytes"};

// 为读写两个方向生成稳定的限流指标标签。
const char *qosOpName(UserQosLimiter::Op op) { return op == UserQosLimiter::Op::kRead ? "read" : "write"; }

// 仅把编码完整且带名称的目录索引计入对象清扫统计。
bool isNamedBlobDirIndex(std::string_view id) {
  // [type][subtype][8-byte inode][name length][name]. Commit markers have name length zero.
  // 名称前有固定的前缀、子类型、目录标识和长度字段。
  constexpr size_t overhead = 11;
  // 先保证名称非空，再比对类型与长度字节，避免把其他键误计为对象。
  return id.size() > overhead && uint8_t(id[0]) == uint8_t(ChunkIdPrefix::BlobDirIndex) &&
         uint8_t(id[1]) == uint8_t(DataChunkSubtype::BlobDir) && uint8_t(id[overhead - 1]) == id.size() - overhead;
}

// 从被清扫的索引值提取对象大小，统计失败不影响删除。
uint64_t sweptBlobLength(std::string_view record) {
  // BlobIndex freezes its first field as a Varint64 logical length. Read just that field
  // within its serde table, including for records with appended layout/version fields.
  // 借用记录内容解析序列化表，避免复制整个索引值。
  serde::In<std::string_view> input(record);
  // 先检查表头能否解析，再尝试读首字段。
  auto table = input.parseTable();
  // 使用目录记录约定的变长整数保存对象长度。
  Varint64 length{};
  // 仅在表存在且长度字段解码成功时采用该值。
  if (table && *table && serde::deserialize(length, *table)) return length.value;
  // 缺失或损坏的记录对字节统计贡献为零。
  return 0;
}

// 为同一目标上的整条更新链计算写配额。
QosDiskCharge writeDiskCharge(const UpdateIO &batch, uint32_t diskIndex) {
  // 即使没有写载荷也保留目标盘号，计数初始为零。
  QosDiskCharge charge{.diskIndex = diskIndex};
  // 顺着载荷链累计本批成本。
  LIST_FOREACH(payload, batch) {
    // 排除截断、删除和读锁等非写操作。
    if (payload->isWrite()) {
      // 以请求长度计费，无需先取回远端数据。
      charge.bytes += payload->length;
      // 操作次数独立于字节数累加。
      ++charge.ios;
    }
  }
  return charge;
}

// 将用户分级映射到等待和拒绝指标共用的标签。
const char *qosPriorityName(UserQosLimiter::Priority priority) {
  // 三个优先级使用各自固定的标签值。
  switch (priority) {
    // 高优先级按高等级标签报告等待。
    case UserQosLimiter::Priority::kHigh:
      return "high";
    // 中优先级单列以观察高优先级占用后的等待。
    case UserQosLimiter::Priority::kMedium:
      return "medium";
    // 低优先级统计还可能包含公平调度耗时。
    case UserQosLimiter::Priority::kLow:
      return "low";
  }
  // 此处假定枚举只有上面三种取值。
  __builtin_unreachable();
}

// Measure only time spent at QoS gates. Lock, buffer and network waits between
// rate admission and physical dispatch have separate lifetimes.
// 在一次准入中合并限速和公平排队时间，排除中间准备缓冲的时间。
class QosWait {
 public:
  // 借用调用方的磁盘账单和可空请求上下文，直到等待统计结束。
  QosWait(UserQosLimiter::Op op,
          UserQosLimiter::Priority priority,
          flat::Uid uid,
          std::span<const QosDiskCharge> charges,
          const serde::CallContext *ctx)
      : op_(qosOpName(op)),
        class_(qosPriorityName(priority)),
        uid_(uid),
        charges_(charges),
        ctx_(ctx) {}

  // 首次实际等待时才创建计时器。
  void observe() {
    // 同一阶段多次观察不能重置起始时间。
    if (!guard_) {
      // 以用户和操作方向区分同一优先级内的等待。
      tag_ = monitor::instanceTagSet(fmt::format("{}-{}", uid_.toUnderType(), op_));
      // 加入本次准入选定的优先级。
      tag_.addTag(monitor::TagKey::kTag, class_);
      // 计时守卫留到暂停或析构时结算。
      guard_.emplace(storageUserQosWaitRecorder.record(tag_));
    }
  }

  // Keep one sample per request while dropping the current-wait gauge between gates.
  // 暂停第一段计时，给后续公平调度保留已等时长。
  void pause() {
    // 没有发生限速等待时无需保存时间。
    if (guard_) {
      // 保存本段耗时供析构时合并。
      priorWait_ = guard_->ellipse();
      // 取消自动上报，避免同一请求被统计两次。
      guard_->dismiss();
      // 清空守卫使下一段能重新开始计时。
      guard_.reset();
    }
  }

  // 正常放行和中途返回都在这里结算已经发生的等待。
  ~QosWait() {
    // 两个阶段都未等待时不产生样本。
    if (guard_ || priorWait_) {
      // 直接进入公平队列的请求没有前段耗时。
      auto elapsed = priorWait_.value_or(Duration::zero());
      // 若第二段已启动就把它加到先前耗时上。
      if (guard_) {
        elapsed += guard_->ellipse();
      } else {
        // 仅第一段等待时重建守卫以提交指定时长。
        guard_.emplace(storageUserQosWaitRecorder.record(tag_));
      }
      // 用最终准入结果区分放行和失败，具体错误仍由调用方返回。
      guard_->reportWithLatency(admitted ? StatusCode::kOK : StatusCode::kUnknown, elapsed);
      uint64_t bytes = 0;
      // 按本次涉及的全部磁盘汇总等待流量。
      for (const auto &charge : charges_) {
        bytes += charge.bytes;
      }
      // 字节样本与耗时使用相同用户标签。
      storageUserQosWaitBytes.addSample(bytes, tag_);
    }
  }

  // 将令牌不足和公平队列拒绝统一转换为客户端可识别的限流错误。
  auto throttled(std::string reason) const {
    // 拒绝次数按方向和优先级聚合。
    auto tag = monitor::instanceTagSet(op_);
    tag.addTag(monitor::TagKey::kTag, class_);
    // 每次拒绝只记一次，不按磁盘数量放大。
    storageUserQosRejectedCount.addSample(1, tag);
    auto msg = fmt::format("user QoS refuses {} from uid {} ({}): {}", op_, uid_, class_, reason);
    XLOG(WARN, msg);
    // 把具体拒绝原因随错误码带回上层。
    return makeError(StorageClientCode::kBandwidthThrottled, std::move(msg));
  }

  // Reserve on each disk and sleep once for the longest delay.
  // 逐盘预约速率，各盘等待可重叠，只休眠到最晚可用时刻。
  template <typename Admit>
  CoTryTask<void> reserveRates(Duration maxWait, Admit admit) {
    // 没有延迟的预约不挂起协程。
    auto delay = Duration::zero();
    // 对每块参与限速的磁盘各调用一次当前阶段的准入函数。
    for (const auto &charge : charges_) {
      // 返回空值表示该盘无法在预算内放行。
      auto wait = admit(charge);
      // 任一盘拒绝即结束整批预约，这里不撤销此前的预约。
      if (!wait) {
        co_return throttled(fmt::format("disk {} budget exhausted, expected wait > {}", charge.diskIndex, maxWait));
      }
      // 各盘从当前起等待，取最大值避免串行累加。
      delay = std::max(delay, *wait);
    }
    // 仅在至少一盘需要等待时检查休眠预算，零延迟直接放行。
    if (delay > Duration::zero()) {
      // 内部调用允许没有外层请求截止时间。
      const auto remaining = ctx_ ? ctx_->remainingTime() : std::nullopt;
      // 预计睡醒时已经过期就提前返回请求过期错误。
      if (remaining && *remaining <= delay) {
        co_return makeError(RPCCode::kRequestExpired, "request expires during user QoS wait");
      }
      // 只对实际进入休眠的请求启动统计。
      observe();
      // 挂起当前协程让出执行线程。
      co_await folly::coro::sleep(delay);
      // 调度恢复可能晚于预计时间，恢复后再次核对截止时间。
      if (ctx_ && ctx_->isExpired()) {
        co_return makeError(RPCCode::kRequestExpired, "request expired during user QoS wait");
      }
    }
    co_return Void{};
  }

  // 初始按失败统计，阶段成功后由调用者改为放行。
  bool admitted = false;

 private:
  // 指向读写方向的静态标签。
  const char *op_;
  // 保存本次分类，跨等待沿用同一优先级。
  const char *class_;
  // 用原始用户标识归属等待开销。
  flat::Uid uid_;
  // 仅借用账单，析构汇总前底层数组必须仍有效。
  std::span<const QosDiskCharge> charges_;
  // 可空指针用于在休眠前后检查请求是否过期。
  const serde::CallContext *ctx_;
  // 第一段未发生等待时没有暂停记录。
  std::optional<Duration> priorWait_;
  // 暂停后沿用首次等待建立的指标维度。
  monitor::TagSet tag_;
  // 有值表示当前有一段尚未结算的计时。
  std::optional<monitor::OperationRecorder::Guard> guard_;
};

// Called at the resource's original destruction point, including on early returns.
// Move ownership into the measured scope so the real destructor finishes before
// reporting success. The original object must be inert after being moved from.
// 通过缩短移入对象的作用域，单独测量某类资源的释放时间。
template <typename T>
void recordUpdateCleanup(T &resource, const monitor::TagSet &tag) {
  // 用调用点传入的标签区分清理对象。
  auto guard = storageUpdateCleanupRecorder.record(tag);
  // 临时对象在计时结束前析构，原对象留在移出后的状态。
  { auto releasing = std::move(resource); }
  guard.succ();
}

// 读锁仅表达锁定意图，拒绝夹带可能被当作更新的参数。
Result<Void> validateReadLockParameters(const UpdateIO &io) {
  // 将所有违规字段汇入同一条参数诊断。
  std::string invalidFields;
  // 逐项收集违规字段，便于调用方一次修正。
  auto reject = [&](std::string_view field, bool nonDefault) {
    // 默认值无需出现在错误信息中。
    if (nonDefault) {
      // 只在已有字段后插入分隔符。
      if (!invalidFields.empty()) {
        invalidFields += ", ";
      }
      // 追加当前违规字段而不提前结束后续检查。
      invalidFields += field;
    }
  };
  // 读锁没有数据区间或块容量要求。
  reject("offset", io.offset != 0);
  reject("length", io.length != 0);
  reject("chunkSize", io.chunkSize != 0);
  // 禁止由读锁指定写版本和远程数据来源。
  reject("updateVer", io.updateVer != 0);
  // valid() only checks the address. A length or rkey without an address is also
  // a misplaced write parameter, even though the descriptor cannot perform IO.
  reject("rdmabuf", io.rdmabuf != net::RDMARemoteBuf{});
  // 锁请求不能附带写入标签或内容校验值。
  reject("desiredTag", !io.desiredTag.empty());
  reject("checksum", io.checksum != ChecksumInfo{});
  // 访问时间条件和更新时间也必须保持默认。
  reject("maxAccessTimestamp", io.maxAccessTimestamp != 0);
  reject("accessTimestamp", io.accessTimestamp != AccessTimestamp{});
  // 标志位仅允许保留对象客户端来源。
  reject("flags", !!(io.flags & ~UpdateFlags::FromBlobClient));
  // 汇总所有不合法字段后返回参数错误。
  if (!invalidFields.empty()) {
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("READ_LOCK for chunk {} rejects non-default write/update fields: {}. "
                                 "Reset these fields to their defaults; flags may contain only FromBlobClient.",
                                 io.key.chunkId,
                                 invalidFields));
  }
  return Void{};
}

}  // namespace

// 将低优先级请求的预约结果带过缓冲准备阶段。
struct PendingFairDispatch {
  // 拥有等待对象引用的账单副本，生命周期覆盖其析构。
  std::vector<QosDiskCharge> charges;
  // 保存扣除用户限速等待后的剩余预算。
  UserQosLimiter::Budget budget;
  // 固定两阶段使用的磁盘规则，避免热更新改变计费依据。
  UserQosLimiter::DiskRatesSnapshot diskRates;
  // 仅启用延迟公平调度时构造，调度结束即结算。
  std::optional<QosWait> wait;
};

// 按本机磁盘布局初始化限流器和更新线程，启动失败交给组件层处理。
Result<Void> StorageOperator::init(uint32_t numberOfDisks) {
  // 监控采样时取走上个区间的计数。
  storageReadAvgBytes.setLambda([&] {
    // 原子取值并清零字节数，后续累加进入下个区间。
    auto totalReadBytes = totalReadBytes_.exchange(0);
    // 次数独立交换，两次取样之间可能有并发读取完成。
    auto totalReadIOs = totalReadIOs_.exchange(0);
    // 空闲区间用一作除数以避免除零。
    return totalReadBytes / std::max(1ul, totalReadIOs);
  });

  // 事件日志打不开就停止初始化，尚未启动更新线程。
  if (!storageEventTrace_.open()) {
    XLOGF(CRITICAL, "Failed to open trace log in directory: {}", config_.event_trace_log().trace_file_dir());
    return makeError(StorageCode::kStorageInitFailed);
  }

  // 型号数组与磁盘下标相对应，供规则按型号匹配。
  std::vector<std::string> diskModels;
  diskModels.reserve(numberOfDisks);
  // 按磁盘清单顺序提取型号匹配限速规则。
  for (const auto &disk : components_.storageTargets.diskInfos()) {
    diskModels.push_back(disk.manufacturer);
  }
  // 将型号数组对齐到工作线程使用的磁盘数，缺项补空串。
  diskModels.resize(numberOfDisks);
  // 同时传入介质类型以建立每盘速率快照。
  userQosLimiter_.init(config_.user_qos(), std::move(diskModels), components_.storageTargets.diskMediaTypes());

  // 返回更新线程的启动结果，调用方据此判断服务能否继续初始化。
  return updateWorker_.start(numberOfDisks);
}

// 停止后台更新并撤销引用本对象的监控回调。
Result<Void> StorageOperator::stopAndJoin() {
  // 先移除捕获成员计数器的采样函数。
  storageReadAvgBytes.reset();
  // 等工作线程退出后再关闭追踪日志。
  updateWorker_.stopAndJoin();
  // 结束事件日志的写入生命周期。
  storageEventTrace_.close();
  return Void{};
}

// 客户端写可沿用较旧链版本，拿锁后还须确认仍由同一存储目标担任链头。
Result<TargetPtr> StorageOperator::getHeadForWrite(VersionedChainId requested, const Target *admitted) {
  // 每次调用重新取图，使锁后检查能看到等待期间的路由变化。
  auto map = components_.targetMap.snapshot();
  // 由目标查找同时告知是否存在链版本偏差。
  bool needsRefresh = false;
  // 允许客户端落后，本机落后时仍会返回版本错误。
  auto result = map->getByChainId(requested, TargetMap::VersionCheck::AllowOlderRequest, &needsRefresh);
  // Schedule once per RPC, including a mismatch first observed after taking the chunk locks.
  // 首次发现版本偏差就通知刷新，锁前已报过偏差的请求在锁后不重复通知。
  if (needsRefresh && (!admitted || admitted->vChainId == requested)) {
    components_.triggerRoutingInfoRefresh("chain_version_stale");
  }
  // 查找失败也有机会先通知刷新，再把原错误交还上层。
  RETURN_ON_ERROR(result);
  const auto &target = **result;
  // 失去链头身份或底层目标已替换时，先前取得的锁不能授权本次写。
  if (!target.isHead || (admitted && target.storageTarget != admitted->storageTarget)) {
    // 同版本下报告路由错误，版本变化时提示客户端重新选路。
    const auto code =
        target.vChainId == requested ? StorageClientCode::kRoutingError : StorageClientCode::kRoutingVersionMismatch;
    // 根据当前是否仍为链头区分角色变化和实例替换。
    const auto reason = target.isHead ? "head target changed while acquiring chunk locks" : "target is not head";
    return makeError(code,
                     fmt::format("cannot serve write for {} on target {} at {}: {}",
                                 requested,
                                 target.targetId,
                                 target.vChainId,
                                 reason));
  }
  // 别名共享指针持有整张快照，让其中的目标随引用存活。
  return TargetPtr(std::move(map), *result);
}

// 链内转发要求版本精确一致，本机落后时只重新查找一次。
Result<TargetPtr> StorageOperator::getTargetForUpdate(const ServiceRequestContext &requestCtx, const UpdateReq &req) {
  // 以首个更新载荷携带的链版本定位副本。
  const auto requested = req.payload.key.vChainId;
  // 先以本机现有路由判断是否需要前驱提供的信息。
  auto map = components_.targetMap.snapshot();
  bool localStale = false;
  // 关闭忽略版本选项，另行区分本机落后与对方落后。
  auto target = map->getByChainId(requested, false, &localStale);
  // 只有本机落后才尝试采纳随请求附带的路由。
  if (UNLIKELY(localStale)) {
    // 先放开旧快照，后面从更新后的目标表重取。
    map.reset();
    // The ACL grants admin access to all hosts when disabled. Verify the control connection's
    // peer against registered storage nodes before accepting its routing.
    // 原始调用上下文提供权限级别和真实连接来源。
    const auto *ctx = requestCtx.callContext;
    // 附带版本须匹配，且连接具有管理权限并能匹配已登记的存储节点。
    if (req.chainRouting && req.chainRouting->vChainId == requested && ctx &&
        ctx->peerAccessLevel() == net::AccessLevel::kAdmin && registeredStoragePeer(*ctx)) {
      // 交由组件按跟随策略处理前驱提供的单链路由。
      components_.followChainRouting(*req.chainRouting, "chain_version_stale");
    } else {
      // 无可信路由时仅调度刷新，本协程不等待管理面返回。
      components_.triggerRoutingInfoRefresh("chain_version_stale");
    }
    // 重新取得此刻可见的目标图。
    map = components_.targetMap.snapshot();
    // 再按原请求版本严格检查，仍落后则由前驱处理失败。
    target = map->getByChainId(requested, false);
  }
  // 禁止把版本不匹配的更新继续送入本地引擎。
  RETURN_ON_ERROR(target);
  // 让转发处理期间引用的目标与所在快照同寿命。
  return TargetPtr(std::move(map), *target);
}

// 根据真正需要读取的磁盘段汇总本批准入成本。
CoTryTask<void> StorageOperator::admitReadBatch(BatchReadJob &batch,
                                                const flat::UserInfo &userInfo,
                                                PendingFairDispatch *pending,
                                                UserQosLimiter::DiskRatesSnapshot diskRates,
                                                const serde::CallContext *callContext) {
  // 用盘号定位账单向量下标，避免同盘多个目标重复预约。
  robin_hood::unordered_map<uint32_t, size_t> chargeIndex;
  // 只为最终产生有效读段的参与盘建立账单。
  std::vector<QosDiskCharge> diskCharges;
  // 逐项检查元数据准备结果和实际数据来源。
  for (AioReadJobIterator it(&batch); it; it++) {
    auto &state = it->state();
    // 准备失败、缓存命中、内联或零长度都不产生磁盘读段。
    if (state.preparedResult.hasError() || state.cacheEntry || it->inlineData() || state.dataLength == 0) {
      continue;
    }
    // 取存储目标所在的物理盘下标参与计费。
    const auto diskIndex = state.storageTarget->diskIndex();
    // 未配置该方向速率的磁盘留给正常读流程准备。
    if (!UserQosLimiter::rateEnabled(UserQosLimiter::Op::kRead, diskIndex, diskRates)) {
      continue;
    }
    // 在限速前拆出实际读段，使对齐和扩读成本进入预算。
    state.preparedResult = it->prepareReadSegments();
    // 保留单项准备错误给读任务收尾，不把它算入磁盘负载。
    if (state.preparedResult.hasError()) {
      continue;
    }
    // 首次遇到该盘时记住下一条账单的位置。
    auto [iter, inserted] = chargeIndex.try_emplace(diskIndex, diskCharges.size());
    // 已有同盘账单时直接复用。
    if (inserted) {
      diskCharges.push_back(QosDiskCharge{.diskIndex = diskIndex});
    }
    // 通过下标重新取引用，避免向量扩容后沿用旧地址。
    auto &charge = diskCharges[iter->second];
    // 将各读段长度累加到同一盘的带宽成本。
    for (const auto &segment : state.readSegments) {
      charge.bytes += segment.length;
    }
    // 每个段各消耗一次操作额度。
    charge.ios += state.readSegments.size();
  }
  // 把本批账单和同一份速率快照交给用户级准入。
  co_return co_await userQosAdmission(UserQosLimiter::Op::kRead,
                                      userInfo,
                                      diskCharges,
                                      pending,
                                      std::move(diskRates),
                                      callContext);
}

// 按用户优先级决定一次完成限速还是延后申请公平队列名额。
CoTryTask<void> StorageOperator::userQosAdmission(UserQosLimiter::Op op,
                                                  const flat::UserInfo &userInfo,
                                                  std::span<const QosDiskCharge> charges,
                                                  PendingFairDispatch *pending,
                                                  UserQosLimiter::DiskRatesSnapshot diskRates,
                                                  const serde::CallContext *callContext) {
  const auto &qosConfig = config_.user_qos();
  // 没有参与限速的磁盘就不创建等待记录。
  if (charges.empty()) {
    co_return Void{};
  }

  const auto uid = userInfo.uid.toUnderType();
  // 按当前用户配置选定本次预算等级。
  const auto priority = UserQosLimiter::classify(qosConfig, uid);
  // 外层有截止时间时将剩余时间纳入等待上限。
  const auto remainingTime = callContext != nullptr ? callContext->remainingTime() : std::nullopt;
  // 先确定整批等待预算，再由各盘速率折算额度。
  auto budget = UserQosLimiter::makeBudget(qosConfig, priority, remainingTime);
  // 捕获请求快照，逐盘派生读或写的限额。
  const auto budgetForDisk = [&](uint32_t diskIndex) {
    return UserQosLimiter::budgetForDisk(budget, op, diskIndex, diskRates);
  };
  // 内部调用、关闭公平队列或非低优先级请求直接完成速率准入。
  if (!pending || qosConfig.low_fair_queue_depth() == 0 || priority != UserQosLimiter::Priority::kLow) {
    // 本次调用会等到速率预约结束，等待对象可直接借用入参账单。
    QosWait wait(op, priority, userInfo.uid, charges, callContext);
    // 各盘同时考虑优先级和用户额度，按最慢一盘等待。
    auto result = co_await wait.reserveRates(budget.maxWait, [&](const QosDiskCharge &charge) {
      return userQosLimiter_
          .admit(op, priority, charge.diskIndex, charge.bytes, charge.ios, budgetForDisk(charge.diskIndex), uid);
    });
    // 在局部等待对象销毁前写入实际准入结果。
    wait.admitted = bool(result);
    co_return result;
  }

  // Enforce the per-uid cap before reserving buffers or locking chunks. Shared rate
  // tokens are reserved only after the fair scheduler selects ready disk work.
  // 后续排队可能晚于本函数返回，账单必须复制到调用方持有的对象。
  pending->charges.assign(charges.begin(), charges.end());
  // 等待统计借用副本，跨越两个准入阶段。
  auto &wait = pending->wait.emplace(op, priority, userInfo.uid, pending->charges, callContext);
  // 根据各盘实际配置判断是否存在用户独享上限。
  const auto hasPerUidCap = [&](const QosDiskCharge &charge) {
    // 将用户带宽比例换算为该盘实际速率上限。
    const auto diskBudget = budgetForDisk(charge.diskIndex);
    // 字节率或操作率任一受限就需预先检查。
    return diskBudget.userBytesPerSec || diskBudget.userIops;
  };
  // 先扣用户额度，避免占着公平队列名额等待自身限速。
  if (budget.userBandwidthRatio != 0 && std::ranges::any_of(charges, hasPerUidCap)) {
    // 从用户预约开始计时，以实际经历的时间扣减预算。
    const auto started = RelativeTime::now();
    // 此处只预约用户份额，等级共享预算等调度后再扣。
    auto result = co_await wait.reserveRates(budget.maxWait, [&](const QosDiskCharge &charge) {
      return userQosLimiter_
          .admitUser(op, uid, charge.diskIndex, charge.bytes, charge.ios, budgetForDisk(charge.diskIndex));
    });
    // 用户限额拒绝时不进入公平队列。
    CO_RETURN_ON_ERROR(result);
    // 两段共享等待上限，已耗尽时剩余预算钳到零。
    budget.maxWait = std::max(Duration::zero(), budget.maxWait - (RelativeTime::now() - started));
  }
  // 将剩余时间交给后续调度。
  pending->budget = budget;
  // 保留原来的盘速率以计算一致的公平成本。
  pending->diskRates = std::move(diskRates);
  // 缓冲准备耗时不算作用户等待。
  wait.pause();
  // 当前阶段已放行，调度开始时会重新标记结果。
  wait.admitted = true;
  co_return Void{};
}

// 先竞争低优先级调度名额，再按剩余预算预约等级共享速率。
CoTryTask<UserQosFairQueue::Permit> StorageOperator::dispatchUserQos(UserQosLimiter::Op op,
                                                                     const flat::UserInfo &userInfo,
                                                                     PendingFairDispatch &pending,
                                                                     const serde::CallContext *callContext) {
  const auto &qosConfig = config_.user_qos();
  // 引用准备阶段保留的账单，等待统计结束前不能释放。
  const auto &charges = pending.charges;
  // 复制预算供本阶段扣减，不改动上阶段快照。
  auto budget = pending.budget;
  // 调度和限速沿用同一份逐盘额度。
  const auto budgetForDisk = [&](uint32_t diskIndex) {
    return UserQosLimiter::budgetForDisk(budget, op, diskIndex, pending.diskRates);
  };
  const auto uid = userInfo.uid.toUnderType();
  // 只有低优先级请求会留下待调度账单。
  constexpr auto priority = UserQosLimiter::Priority::kLow;
  // 只有在上阶段创建过等待对象的请求才可调用这里。
  auto &wait = *pending.wait;
  // 清除上阶段的成功标记，提前退出按本阶段失败结算。
  wait.admitted = false;
  // 各出口统一销毁等待统计，许可可继续由调用者持有。
  SCOPE_EXIT { pending.wait.reset(); };
  // 等待缓冲后重算请求余量，无截止时间时沿用原预算。
  if (const auto remaining = callContext ? callContext->remainingTime() : std::nullopt) {
    // 已过期的请求不再占队列位置。
    if (*remaining <= Duration::zero()) {
      co_return makeError(RPCCode::kRequestExpired, "request expired before user QoS dispatch");
    }
    // 将排队上限压到剩余时间的八成，给实际操作留出时间。
    budget.maxWait = std::min(budget.maxWait, *remaining * 0.8);
  }
  // 计算公平成本和等待许可的时间都计入本阶段预算。
  const auto started = RelativeTime::now();
  std::vector<UserQosFairQueue::Charge> fairCharges;
  fairCharges.reserve(charges.size());
  // 每盘保留操作数，并把带宽与操作开销换成公平调度成本。
  for (const auto &charge : charges) {
    fairCharges.push_back({charge.diskIndex,
                           UserQosLimiter::fairCost(charge.bytes, charge.ios, budgetForDisk(charge.diskIndex)),
                           charge.ios});
  }
  // 按用户排队并限制积压量，真正等待时回调启动计时。
  auto permit = co_await userQosFairQueue_.acquire(uid,
                                                   std::move(fairCharges),
                                                   qosConfig.low_fair_queue_depth(),
                                                   qosConfig.low_fair_queue_max_pending_per_uid(),
                                                   budget.maxWait,
                                                   // 公平队列通知发生等待时才启动第二段计时。
                                                   [&]() noexcept { wait.observe(); });
  // 即使取得许可也先检查请求是否过期，提前返回会归还局部许可。
  if (callContext && callContext->isExpired()) {
    co_return makeError(RPCCode::kRequestExpired, "request expired during user QoS fair admission");
  }
  // 请求尚未过期时，队列拒绝、等待超时或取消都在此转为带宽限流错误。
  if (!permit) {
    co_return wait.throttled("fair queue full or wait bound exceeded");
  }
  // 公平排队耗时从等级限速可用时间中扣除。
  budget.maxWait = std::max(Duration::zero(), budget.maxWait - (RelativeTime::now() - started));
  // 持有调度许可时只预约等级额度，避免重复扣用户份额。
  auto result = co_await wait.reserveRates(budget.maxWait, [&](const QosDiskCharge &charge) {
    return userQosLimiter_
        .admitClass(op, priority, charge.diskIndex, charge.bytes, charge.ios, budgetForDisk(charge.diskIndex));
  });
  // 等级限速失败时局部许可随协程退出释放。
  CO_RETURN_ON_ERROR(result);
  // 两阶段都完成才把等待标记为成功。
  wait.admitted = true;
  // 转移许可，让执行方决定何时归还在途额度。
  co_return std::move(*permit);
}

// 按原下标组织读结果，等所有本地作业结束后再回传数据。
CoTryTask<BatchReadRsp> StorageOperator::batchRead(const BatchReadReq &req, serde::CallContext &ctx) {
  XLOGF(DBG5, "Received batch read request {} with tag {} and {} IOs", fmt::ptr(&req), req.tag, req.payloads.size());

  // 空批直接回显请求标签，避免等待永远不会触发的完成通知。
  if (UNLIKELY(req.payloads.empty())) {
    co_return BatchReadRsp{.tag = req.tag};
  }
  // 后续故障注入点共用本次请求的调试选项。
  auto debugFlags = req.debugFlags;

  // 按发起用户聚合本次读请求指标。
  auto tags = monitor::instanceTagSet(std::to_string(req.userInfo.uid));
  // 重试批次另加标签，区分重读开销。
  if (req.retryCount) {
    tags.addTag(monitor::TagKey::kTag, "retry");
  }

  // 将池分配对象保留到回传结束，覆盖异步作业使用缓冲的时间。
  auto allocation = BufferPool::Allocation{};
  // 批级拉取描述决定后面使用哪种回传协议。
  const bool pullRequested = req.rdmaPull.valid();
  uint64_t pullCapacity = 0;
  // 拉取必须给出显式目标布局，且不能同时禁止网络传输。
  if (UNLIKELY(pullRequested && (!req.rdmaPull.explicitDestinationLayout ||
                                 BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_RDMAXMIT)))) {
    co_return makeError(StatusCode::kInvalidArg, "invalid batchRead RDMA pull request");
  }
  // 逐项核对传输方式并累计最坏情况下的拉取长度。
  for (const auto &payload : req.payloads) {
    // 单项拉取需要批级描述，不能再指定传统远端地址。
    if (UNLIKELY(payload.useRDMAPull() && (!pullRequested || payload.rdmabuf.valid()))) {
      co_return makeError(StatusCode::kInvalidArg, "invalid per-IO batchRead RDMA pull request");
    }
    // 即使某项未标记拉取，拉取批内也禁止混入传统写回。
    if (UNLIKELY(pullRequested && payload.rdmabuf.valid())) {
      co_return makeError(StatusCode::kInvalidArg, "batchRead RDMA pull request contains legacy RDMA buffer");
    }
    // 只有由客户端拉取的数据占用拉取容量。
    if (payload.useRDMAPull()) {
      // 加法前检查剩余表示范围，避免整数回绕后误判总量。
      if (UNLIKELY(std::numeric_limits<uint64_t>::max() - pullCapacity < payload.length)) {
        co_return makeError(StatusCode::kInvalidArg, "batchRead RDMA pull size overflow");
      }
      // 用请求长度估算上界，实际短读时再按结果组装。
      pullCapacity += payload.length;
    }
  }
  // 仅拉取协议需要比较双方的总传输限制。
  if (pullRequested) {
    // 取客户端声明与服务端配置中较小的上限。
    auto maxPullBytes =
        std::min<uint64_t>(req.rdmaPull.maxTotalBytes, components_.config.rdma_pull().max_transfer_size());
    // 超限在准备目标和申请内存前整批拒绝。
    if (UNLIKELY(pullCapacity > maxPullBytes)) {
      co_return makeError(StatusCode::kInvalidArg, "batchRead RDMA pull exceeds transfer limit");
    }
  }
  BatchReadRsp rsp;
  // 先固定结果数组大小，避免作业持有的元素引用因扩容失效。
  rsp.results.resize(req.payloads.size());
  // 每个作业借用同一下标的请求与响应槽。
  BatchReadJob batch(req.payloads, rsp.results, req.checksumType);

  // 强制复核时，分片路径会重算完整片，非分片路径仅在读到整块时核对整块校验值。
  if (BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::FORCE_VERIFY_CHECKSUM)) {
    batch.setRecalculateChecksum();
  }
  // 重试也要求复核本次读到的完整分片，不为此扩大读取区间。
  if (req.retryCount > 0 || config_.verify_all_fragments()) {
    batch.setVerifyAllFragments();
  }
  // 分片校验开关与是否验证全部分片分别传给读批次。
  batch.setCheckFragmentChecksums(config_.check_fragment_checksums());

  // 整批共用目标图快照，保证作业保存的目标裸指针有效。
  auto snapshot = components_.targetMap.snapshot();
  auto featureFlags = req.featureFlags;
  // 固定本批送入异步读队列的分片大小。
  auto jobSplitSize = config_.batch_read_job_split_size();
  // 读版本检查策略在遍历前一次取定。
  auto ignoreChainVersion = config_.batch_read_ignore_chain_version();
  // 跳过磁盘时仍需要准备目标与元数据。
  const auto bypassDiskIO = BITFLAGS_CONTAIN(featureFlags, FeatureFlags::BYPASS_DISKIO);
  // 跳过传输时不申请网卡出口额度。
  const auto bypassRdmaXmit = BITFLAGS_CONTAIN(featureFlags, FeatureFlags::BYPASS_RDMAXMIT);
  // 仅同时跳过磁盘和回传时允许查询未提交块。
  const auto readUncommitted = bypassDiskIO && bypassRdmaXmit;
  // 请求级主访问时间标记会与每项读标记合并。
  const auto updateAccessTsPrimary = BITFLAGS_CONTAIN(featureFlags, FeatureFlags::UPDATE_ACCESS_TS_PRIMARY);
  // 次访问时间由另一标记独立控制。
  const auto updateAccessTsSecondary = BITFLAGS_CONTAIN(featureFlags, FeatureFlags::UPDATE_ACCESS_TS_SECONDARY);

  // 1. prepare target.
  auto prepareTargetRecordGuard = storageReadPrepareTarget.record();
  // 每组保存指向同一目标的读作业指针。
  std::vector<std::vector<AioReadJob *>> chainReadJobs;
  // 以快照内的目标地址查找分组下标。
  robin_hood::unordered_map<const Target *, size_t> chainReadJobIndex;
  // 先完成全部路由和缓冲边界校验，再启动元数据查询。
  for (AioReadJobIterator it(&batch); it; it++) {
    // get target for batch read, need check public and local state.
    // 正常按链版本查目标，调试注入可直接模拟版本错误。
    auto targetResult = FAULT_INJECTION_POINT(
        debugFlags.injectServerError(),
        makeError(StorageCode::kChainVersionMismatch),
        components_.targetMap.getByChainId(snapshot, it->readIO().key.vChainId, ignoreChainVersion));
    // 任一目标查找失败就结束整批，此时尚未提交读作业。
    if (UNLIKELY(!targetResult)) {
      auto msg = fmt::format("read get target failed, req {}, error {}", it->readIO(), targetResult.error());
      XLOG(ERR, msg);
      prepareTargetRecordGuard.reportWithCode(targetResult.error().code());
      co_return makeError(std::move(targetResult.error()));
    }
    auto target = std::move(*targetResult);
    // 忽略状态只跳过本地 UPTODATE 检查，前面的查表仍会拒绝离线或未加载的目标。
    if (!target->upToDate() && !BITFLAGS_CONTAIN(featureFlags, FeatureFlags::IGNORE_TARGET_STATE)) {
      auto msg = fmt::format("read target is not upToDate, req {}, target {}", it->readIO(), *target);
      XLOG(ERR, msg);
      prepareTargetRecordGuard.reportWithCode(StorageCode::kTargetStateInvalid);
      co_return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
    }
    // 作业借用快照持有的存储目标，供引擎和故障归属使用。
    it->state().storageTarget = target->storageTarget.get();
    // 传统远端缓冲必须容纳请求全长，注入也可触发此拒绝路径。
    if (FAULT_INJECTION_POINT(
            debugFlags.injectServerError(),
            true,
            UNLIKELY(it->readIO().rdmabuf.valid() && it->readIO().length > it->readIO().rdmabuf.size()))) {
      auto msg = fmt::format("invalid read buffer size {}", it->readIO());
      XLOG(ERR, msg);
      prepareTargetRecordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, std::move(msg));
    }
    // 首次出现的目标绑定到下一组，后续同目标作业共享下标。
    auto [iter, inserted] = chainReadJobIndex.try_emplace(target, chainReadJobs.size());
    // 仅新目标需要创建作业容器。
    if (inserted) {
      chainReadJobs.emplace_back();
    }
    // 分组只移动指针，响应顺序仍由原作业下标决定。
    chainReadJobs[iter->second].push_back(&*it);
  }
  prepareTargetRecordGuard.report(true);

  // 2. prepare read jobs.
  auto prepareMetaRecordGuard = storageReadPrepareMeta.record();
  // 准备批量按目标组数计算，区别于后面按读项拆分的队列批量。
  auto prepareBatchSize = config_.batch_read_prepare_batch_size();
  // 向上取整以涵盖末尾不足一批的目标组。
  auto numTasks = (chainReadJobs.size() + prepareBatchSize - 1) / prepareBatchSize;

  // 单个任务直接在当前协程准备，省去跨线程通知。
  if (numTasks <= 1) {
    // 每轮向一个目标批查本组的块。
    for (auto &jobs : chainReadJobs) {
      // 同组作业共享目标，可从首项取出引擎入口。
      auto *storageTarget = jobs.front()->state().storageTarget;
      // 引擎按目标前缀查询块并把准备状态写回各作业。
      storageTarget->aioPrepareBatchRead(jobs, readUncommitted, updateAccessTsPrimary, updateAccessTsSecondary);
    }
  } else {
    // 多批复用当前执行器，保活引用覆盖并行准备阶段。
    const folly::Executor::KeepAlive<> executor = co_await folly::coro::co_current_executor;
    // 父协程通过一次通知等待所有分组完成。
    folly::coro::Baton baton{};
    // 每个并行任务完成后扣减一次剩余数。
    std::atomic<uint32_t> remaining{static_cast<uint32_t>(numTasks)};

    // 将目标组切成互不重叠的区间，避免重复写作业状态。
    for (size_t i = 0; i < numTasks; ++i) {
      // 以任务序号换算目标组起点。
      auto start = i * prepareBatchSize;
      // 最后一段只覆盖尚未分配的目标组。
      auto count = std::min(size_t{prepareBatchSize}, chainReadJobs.size() - start);
      // 切片借用分组容器，父协程须等任务结束才能离开。
      auto batch = std::span<std::vector<AioReadJob *>>(chainReadJobs.data() + start, count);
      // 按值捕获区间和选项，共享剩余计数与完成通知。
      executor->add([batch, readUncommitted, updateAccessTsPrimary, updateAccessTsSecondary, &remaining, &baton] {
        // 每个任务顺序处理自己分到的目标组。
        for (auto &jobs : batch) {
          auto *storageTarget = jobs.front()->state().storageTarget;
          // 这里只准备块信息，实际数据读取在后续队列中进行。
          storageTarget->aioPrepareBatchRead(jobs, readUncommitted, updateAccessTsPrimary, updateAccessTsSecondary);
        }
        // 只有把剩余数从一减到零的任务负责通知，汇合各组写入。
        if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          // 唤醒等待元数据准备的协程。
          baton.post();
        }
      });
    }

    // 所有准备任务完成后才能读取缓存匹配所需的块信息。
    co_await baton;
  }
  prepareMetaRecordGuard.report(true);

  // 2.5. Hot chunk cache and top-k statistics. Inline chunks and cache hits are
  // already in memory, so only other reads contribute to the top-k statistics.
  // 先用引擎返回的块身份验证热缓存，再决定磁盘和内存需求。
  auto &hotChunkCache = components_.hotChunkCache;
  // 标记是否需要在回传准备后释放缓存引用。
  bool hasCachedReads = false;
  // 汇总命中项的对齐长度以选择缓存复制线程。
  uint64_t cachedAlignedBytes = 0;
  // 保存获得填充资格的作业及缓存键，供读完后回填。
  std::vector<std::pair<AioReadJob *, folly::fbstring>> populateJobs;
  // 从此处起所有返回路径都要清除已登记的填充标记。
  SCOPE_EXIT {
    // 即使单项读失败也逐键结束本批占用。
    for (const auto &[job, key] : populateJobs) {
      // 从正在填充集合移除该键，允许后续请求重试。
      hotChunkCache.finishPopulate(key);
    }
  };
  {
    // 跳过磁盘的请求也不走真实缓存数据路径。
    const bool cacheEnabled = !bypassDiskIO && hotChunkCache.enabled();
    // 小于十的用户标识可以命中已有缓存，但不能发起填充。
    const bool canPopulateCache = req.userInfo.uid >= flat::Uid{10};
    // 正比例配置优先按本次读取覆盖率判断是否值得扩读。
    const double admissionReadRatio = hotChunkCache.config().admission_read_ratio();
    // 未采用覆盖率时改用近期访问次数门槛。
    const uint64_t admissionReadCount = hotChunkCache.config().admission_read_count();
    // 整块扩读同时受缓存配置和 64 MiB 硬上限约束。
    const uint64_t maxCachedChunkSize = std::min<uint64_t>(hotChunkCache.config().max_chunk_size(), 64_MB);
    // 依次判断每个作业能否复用缓存或发起整块回填。
    for (AioReadJobIterator it(&batch); it; it++) {
      auto &job = *it;
      // 内联内容已随块信息取得，不再查询热块缓存。
      if (job.inlineData()) {
        continue;
      }
      auto &state = job.state();
      const auto &key = job.readIO().key;
      // 只对准备成功且拥有可验证块对象的作业尝试命中。
      if (const auto *chunk = state.chunkHolder.ownedReadChunk();
          cacheEnabled && !state.preparedResult.hasError() && chunk) {
        // 链号和块号共同定位条目，块身份另行校验。
        auto cacheKey = HotChunkCache::makeKey(key.vChainId.chainId, key.chunkId);
        // 身份匹配后还要求缓存数据长度等于当前块长。
        if (auto entry = hotChunkCache.lookup(cacheKey, *chunk); entry && entry->data.size() == state.chunkLen) {
          // 作业持有条目引用，缓存淘汰后仍能完成本次读取。
          state.cacheEntry = std::move(entry);
          // 后续批量清理和线程选择需知道是否存在命中。
          hasCachedReads = true;
          // 按对齐范围估计缓存处理成本。
          cachedAlignedBytes += job.alignedLength();
          // 已命中项不再提高未命中热度。
          continue;  // cached chunks are excluded from the top-k statistics.
        }
        // 在判断次数门槛前将本次未命中计入热度。
        components_.topChunks.add(key.vChainId.chainId, key.chunkId);
        // 满足用户、大小和热度条件后才竞争该键的填充资格。
        if (canPopulateCache && state.dataLength > 0 && state.chunkLen <= maxCachedChunkSize &&
            // 配置正比例时按本次读取占比判断，否则按累计次数判断。
            (admissionReadRatio > 0.0
                 ? static_cast<double>(state.dataLength) / state.chunkLen >= admissionReadRatio
                 : components_.topChunks.count(key.vChainId.chainId, key.chunkId) >= admissionReadCount) &&
            hotChunkCache.tryBeginPopulate(cacheKey, state.chunkLen)) {
          // 扩大底层读取范围以取得整块，回传仍按请求范围。
          job.expandForCachePopulate();
          // 记住扩读作业并承担退出时解除填充标记的责任。
          populateJobs.emplace_back(&job, std::move(cacheKey));
        }
      } else {
        // 没有可查缓存的块也记录访问热度。
        components_.topChunks.add(key.vChainId.chainId, key.chunkId);
      }
    }
  }
  // 命中总量较小时由当前读线程池处理，较大时交给异步读工作线程。
  const bool serveCacheHitsOnReadPool = hasCachedReads && cachedAlignedBytes <= kReadPoolCacheBytes;

  // NIC-level read bandwidth limiting. Charge reads transmitted through either legacy
  // RDMA write or RDMA pull. Reads with neither an rdmabuf nor the pull flag are returned
  // inline through allocatedBuf and must not be throttled here. Run
  // this after metadata preparation (so invalid/missing chunks do not consume tokens and
  // actual dataLength is known) but before RDMA buffer allocation and disk IO.
  // 禁止网络回传时无需预扣网卡带宽。
  if (!bypassRdmaXmit) {
    uint64_t rdmaWriteBytes = 0;
    // 遍历整批估算本次实际需要经网卡发送的数据量。
    for (AioReadJobIterator it(&batch); it; it++) {
      auto &job = *it;
      // 仅统计准备成功且走拉取或传统写回的项。
      if (!job.state().preparedResult.hasError() && (job.readIO().useRDMAPull() || job.readIO().rdmabuf.valid())) {
        // 采用有效数据长度，排除对齐填充字节。
        rdmaWriteBytes += job.state().dataLength;
      }
    }
    // 无网络数据时不触碰网卡令牌桶。
    if (rdmaWriteBytes != 0) {
      // 只有正的带宽比例才启用出口限速。
      if (auto ratio = config_.max_rdma_read_bandwidth_ratio(); ratio > 0.0) {
        // 从实际承载请求的连接确定出口网卡。
        auto *ibSocket = ctx.transport()->ibSocket();
        // 能确定连接使用的设备才按网卡扣费。
        if (ibSocket != nullptr) {
          // 同一网卡上的连接共享设备编号对应的额度。
          auto deviceId = ibSocket->device()->id();
          // 用突发秒数确定允许短时超过平均速率的容量。
          auto burstSeconds = config_.max_rdma_read_bandwidth_burst_seconds();
          // 突发容量不足立即拒绝整批，此时尚未提交磁盘任务。
          if (!nicReadBandwidthLimiter_.tryAcquire(deviceId, rdmaWriteBytes, ratio, burstSeconds)) {
            auto ibdevTagSet = monitor::instanceTagSet(ibSocket->device()->name());
            // 按网卡记录一次拒绝，便于区分设备瓶颈。
            storageReadNicThrottledCount.addSample(1, ibdevTagSet);
            auto msg = fmt::format("Refuse batch read, NIC {} read bandwidth exceeds {:.2f} of line rate",
                                   ibSocket->device()->name(),
                                   ratio);
            XLOG(WARN, msg);
            // 此处实际返回带宽限流码，供客户端决定重试。
            co_return makeError(StorageClientCode::kBandwidthThrottled, std::move(msg));
          }
        }
      }
    }
  }

  // 2.7. user QoS admission (see UserQosLimiter). Charge per-disk {bytes, IOPS} budgets
  // with the actual disk IO of this batch: jobs that failed preparation, are served from
  // the hot chunk cache, or carry inline data never touch the disk and are excluded. Runs
  // after metadata preparation, before allocating buffers. Low-priority fair dispatch
  // and its shared rate reservation wait until the buffers are ready.
  // 暂存需要等缓冲准备完再调度的低优先级请求。
  PendingFairDispatch pendingDispatch;
  // 旁路磁盘不消耗磁盘速率预算。
  if (!bypassDiskIO) {
    // 固定本批读使用的逐盘规则。
    auto diskRates = userQosLimiter_.diskRatesSnapshot();
    // 至少一盘启用读限速才提前拆分读段。
    if (UserQosLimiter::rateEnabled(UserQosLimiter::Op::kRead, diskRates)) {
      // 额度不足或等待过期在分配大块缓冲前结束。
      CO_RETURN_ON_ERROR(co_await admitReadBatch(batch, req.userInfo, &pendingDispatch, std::move(diskRates), &ctx));
    }
  }

  // 3. prepare buffer.
  // 磁盘和传输都跳过时无需为数据准备内存。
  if (bypassDiskIO && bypassRdmaXmit) {
    // No disk reading or network transmission is required, so there is no need to apply for buffers.
  } else {
    auto prepareBufferRecordGuard = storageReadPrepareBuffer.record();
    // 两遍遍历共用同一尺寸计算，保证预留与切分依据一致。
    auto bufferSize = [bypassRdmaXmit](AioReadJob &job) -> uint32_t {
      // 已失败的作业只需要结果槽。
      if (!job.state().preparedResult) {
        return 0;
      }
      // 拉取和传统回写都需要可供网卡访问的内存。
      const bool rdma = job.readIO().useRDMAPull() || job.readIO().rdmabuf.valid();
      // 缓存命中无须另备磁盘对齐区。
      if (job.state().cacheEntry) {
        // 只有实际走远程传输时才为命中项复制有效字节。
        return rdma && !bypassRdmaXmit ? job.state().dataLength : 0;
      }
      // 内联数据可直接放入普通响应，其余按对齐范围预留。
      return !rdma && job.inlineData() ? 0 : job.alignedLength();
    };
    // 先统计整批所需的两种池块数量。
    BufferPool::PreAllocation preAllocation{};
    // 逐项模拟缓冲分配，避免逐次等待池容量。
    for (AioReadJobIterator it(&batch); it; it++) {
      preAllocation.add(bufferSize(*it));
    }
    // 需要任一规格的池块才发起整批申请。
    if (preAllocation.bufCount16MiB || preAllocation.bufCount64MiB) {
      // 使用普通请求配额等待池块到位。
      auto allocationResult = co_await components_.rdmabufPool.allocate(preAllocation.bufCount16MiB,
                                                                        preAllocation.bufCount64MiB,
                                                                        BufferPool::AllocationType::Normal);
      // 池申请失败时保留原错误并停止准备。
      if (UNLIKELY(!allocationResult)) {
        prepareBufferRecordGuard.reportWithCode(allocationResult.error().code());
        CO_RETURN_AND_LOG_ON_ERROR(allocationResult);
      }
      // 由外层分配对象持有池块，直到本批结束。
      allocation = std::move(*allocationResult);

      // 第二遍按预估顺序为作业分配实际切片。
      for (AioReadJobIterator it(&batch); it; it++) {
        auto &job = *it;
        // 复用预留阶段的规则计算本次切片长度。
        const auto size = bufferSize(job);
        // 零需求项不从池块切分空间。
        if (size == 0) {
          continue;
        }
        // 从已预留的块中取得本作业使用的区域。
        auto allocateResult = allocation.allocate(size);
        // 预留后仍无法切分时以无可用远程缓冲结束本批。
        if (UNLIKELY(!allocateResult)) {
          auto msg = fmt::format("read allocate buffer failed, req {}, length {}", job.readIO(), size);
          XLOG(ERR, msg);
          prepareBufferRecordGuard.reportWithCode(RPCCode::kRDMANoBuf);
          co_return makeError(RPCCode::kRDMANoBuf, std::move(msg));
        }
        // 将局部缓冲移入作业，供磁盘读与网络发送复用。
        job.state().localbuf = std::move(*allocateResult);
      }
    }
    prepareBufferRecordGuard.report(true);
  }

  // Reads and writes both acquire buffers before disk slots.
  // 在外层持有公平许可，覆盖本地读作业的在途时间。
  UserQosFairQueue::Permit dispatchPermit;
  // 只有前一阶段留下账单的请求才需要公平调度。
  if (!pendingDispatch.charges.empty()) {
    // 缓冲就绪后才排队，避免占用磁盘名额等待内存。
    auto permit = co_await dispatchUserQos(UserQosLimiter::Op::kRead, req.userInfo, pendingDispatch, &ctx);
    // 未获准入就退出，先前申请的缓冲随作用域释放。
    CO_RETURN_ON_ERROR(permit);
    // 将名额从临时结果移给本批。
    dispatchPermit = std::move(*permit);
  }

  // 跳过磁盘也必须补齐每个作业的完成通知。
  if (bypassDiskIO) {
    // bypass disk io.
    // 为全部结果槽填写模拟长度或准备阶段错误。
    for (AioReadJobIterator it(&batch); it; it++) {
      // 旁路不能掩盖先前的准备错误。
      if (it->state().preparedResult.hasError()) {
        it->result().lengthInfo = makeError(it->state().preparedResult.error());
      } else {
        // 成功项使用请求长度，不代表实际从磁盘读取的字节数。
        it->result().lengthInfo = it->readIO().length;
      }
      // 手工推进完成计数，最后一项唤醒整批等待者。
      batch.finish(&*it);
    }
  } else {
    // 4. Start AIO jobs. Dispatch small cache reads on the read pool while disk I/O proceeds.
    auto recordGuard = storageAioEnqueueRecoder.record();
    // 小批缓存命中由当前线程处理，队列迭代器必须排除这些项。
    const auto filter =
        serveCacheHitsOnReadPool ? AioReadJobIterator::Filter::Uncached : AioReadJobIterator::Filter::All;
    // 按原始下标切分工作范围，逐段提交到异步读队列。
    for (uint32_t start = 0; start < batch.size(); start += jobSplitSize) {
      // 过滤仅作用于当前下标区间。
      AioReadJobIterator jobs(&batch, start, jobSplitSize, filter);
      // 若该段全被过滤则无需排队。
      if (jobs) {
        // 等待入队只交接作业，数据完成由批次通知确认。
        co_await components_.aioReadWorker.enqueue(jobs);
      }
    }
    recordGuard.report(true);
  }

  // 另设跨阶段计时，覆盖本地读和回传。
  auto waitAioAndPostRecordGuard = storageWaitAioAndPostRecoder.record(tags);
  auto waitAioRecordGuard = storageWaitAioRecoder.record(tags);
  // 仅接管前面从工作队列过滤掉的缓存项。
  if (serveCacheHitsOnReadPool) {
    // 扫描原批次以保留命中项的响应位置。
    for (AioReadJobIterator it(&batch); it; it++) {
      // 命中项已从入队区间滤掉，这里必须各完成一次，避免整批少计或重复计数。
      if (it->state().cacheEntry) {
        // 必要时复制到本地缓冲并通过统一结果路径完成该项。
        it->setCachedResult();
      }
    }
  }
  // BatchReadJob::finish 只按次数计数，达到批大小时唤醒这里，此后才能统一读取结果。
  co_await batch.complete();
  // 本地读结束即归还公平名额，网络回传不再占用。
  dispatchPermit = {};
  waitAioRecordGuard.report(true);

  // 以目标父目录为粒度合并同盘下线动作。
  std::set<Path> offlinePaths{};
  // 另存出现校验不符的盘，优先标注此原因。
  std::set<Path> checksumMismatchPaths{};
  // 同一批每盘最多上报一次数据读故障。
  std::set<Path> reportedReadFailurePaths{};
  // 元数据故障独立去重，避免被同盘读错误遮蔽。
  std::set<Path> reportedRocksDBFailurePaths{};
  // 在组装网络响应前检查各项原始读错误。
  for (AioReadJobIterator it(&batch); it; it++) {
    // 检查网络回传尚未改写的本地读结果。
    const auto &lengthInfo = it->result().lengthInfo;
    // 只有带目标的失败项才可追溯到磁盘。
    if (lengthInfo.hasError() && it->state().storageTarget) {
      const auto &error = lengthInfo.error();
      auto *storageTarget = it->state().storageTarget;
      // 用目标所在的父目录关联同盘其他目标。
      auto path = storageTarget->path().parent_path();
      // 首次出现该盘块读取失败时记录定位信息。
      if (error.code() == StorageCode::kChunkReadFailed && reportedReadFailurePaths.insert(path).second) {
        // 事件同时携带操作、目标、链和盘路径。
        ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskReadFailure, "batch_read", [&](ImportantEvent &event) {
          event.addField("operation", "read")
              .addField("target_id", fmt::format("{}", storageTarget->targetId()))
              .addField("chain_id", it->readIO().key.vChainId.chainId.toUnderType())
              .addField("disk_index", storageTarget->diskIndex())
              .addField("disk_path", path.string())
              .addField("target_path", storageTarget->path().string())
              .addField("read_io", fmt::format("{}", it->readIO()))
              .addField("status_code", static_cast<int64_t>(error.code()))
              .addField("error", fmt::format("{}", error))
              .addMetricTag(monitor::TagKey::kTag, "read");
        });
      // 元数据读取失败独立上报数据库事件。
      } else if (error.code() == StorageCode::kChunkMetadataGetError &&
                 reportedRocksDBFailurePaths.insert(path).second) {
        // 保留具体读项和底层错误供定位元数据故障。
        ImportantEvent::reportNoexcept(ImportantEvent::Type::RocksDBFailure, "batch_read", [&](ImportantEvent &event) {
          event.addField("operation", "metadata_read")
              .addField("target_id", fmt::format("{}", storageTarget->targetId()))
              .addField("chain_id", it->readIO().key.vChainId.chainId.toUnderType())
              .addField("disk_index", storageTarget->diskIndex())
              .addField("disk_path", path.string())
              .addField("target_path", storageTarget->path().string())
              .addField("read_io", fmt::format("{}", it->readIO()))
              .addField("status_code", static_cast<int64_t>(error.code()))
              .addField("error", fmt::format("{}", error))
              .addMetricTag(monitor::TagKey::kTag, "metadata_read");
        });
      }
      // 只有数据读失败和校验不符会触发本路径的磁盘下线。
      if (error.code() != StorageCode::kChunkReadFailed && error.code() != StorageCode::kChecksumMismatch) {
        continue;
      }
      // 即使同盘先遇到读失败，也保留稍后发现的校验错误。
      if (error.code() == StorageCode::kChecksumMismatch) {
        checksumMismatchPaths.insert(path);
      }
      // 首次将路径加入下线集合时才打印严重日志。
      if (offlinePaths.insert(path).second) {
        XLOGF(CRITICAL, "offline disk {} because of read error: {}, {}", path, it->readIO(), lengthInfo);
      }
    }
  }
  // 汇总整批后逐盘变更目标状态，避免重复下线。
  for (const auto &path : offlinePaths) {
    // 同盘出现校验错误时使用更具体的下线原因。
    components_.targetMap.offlineTargets(
        path,
        checksumMismatchPaths.contains(path) ? "read_checksum_mismatch" : "disk_error");
  }

  // 客户端拉取时按原请求下标构造显式目的区间。
  if (pullRequested) {
    // 先把混合批中的普通返回数据复制到响应拥有的内存。
    batch.copyToAllocatedBuffers();

    auto *ibSocket = ctx.transport()->ibSocket();
    // 缺少支持远程访问的连接就不能公布拉取源。
    if (UNLIKELY(ibSocket == nullptr)) {
      waitAioAndPostRecordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "batchRead RDMA pull requires an RDMA transport");
    }

    // 源区间允许合并相邻缓冲以减少描述符。
    std::vector<net::RDMABuf> sources;
    sources.reserve(batch.size());
    // 目的区间保留逐项边界以匹配客户端数组。
    std::vector<net::RDMAPullDestinationSpan> destinations;
    destinations.reserve(batch.size());
    // 目的编号从原批次的首个下标开始。
    uint32_t destinationId = 0;
    uint64_t pullBytes = 0;
    // 跳过某项也推进目的编号，防止后续数据写错位置。
    for (AioReadJobIterator it(&batch); it; it++, ++destinationId) {
      auto &job = *it;
      // 普通响应、失败项和空读都不产生拉取区间。
      if (!job.readIO().useRDMAPull() || !job.result().lengthInfo || *job.result().lengthInfo == 0) {
        continue;
      }
      // 以实际成功长度描述短读。
      const auto length = *job.result().lengthInfo;
      // 非空拉取结果缺少注册缓冲说明内部状态不一致。
      if (UNLIKELY(!job.state().localbuf.valid())) {
        waitAioAndPostRecordGuard.reportWithCode(StatusCode::kFoundBug);
        co_return makeError(StatusCode::kFoundBug, "batchRead RDMA pull source buffer is missing");
      }
      // 从对齐缓冲中截取本次回传的有效区域。
      auto source = job.rdmaBuffer(length);
      // 仅在首段或不能扩展上一段时追加源描述符。
      if (sources.empty() || !sources.back().tryExtend(source)) {
        sources.push_back(std::move(source));
      }
      // 每个目标从对应客户端缓冲的起点接收数据。
      destinations.push_back({destinationId, 0, length});
      // 单独累计传输字节，源区间合并不改变总量。
      pullBytes += length;
    }
    // 普通响应和拉取源均已准备好，可解除对缓存的引用。
    if (hasCachedReads) {
      batch.releaseCacheEntries();
    }
    // 整批无可拉取数据时仍回显传输标识以完成协议匹配。
    if (sources.empty()) {
      rsp.rdmaPull = net::RDMAPullResult{req.rdmaPull.transferId, 0, 0, 0};
    } else {
      // 拉取也与传统写回共享同一网卡的读响应名额。
      auto rdmaSemaphoreIter = concurrentRdmaWriteSemaphore_.find(ibSocket->device()->id());
      // 未初始化设备信号量时返回设备不存在。
      if (rdmaSemaphoreIter == concurrentRdmaWriteSemaphore_.end()) {
        XLOGF(CRITICAL,
              "Cannot find RDMA operation semaphore for IB device #{} {}",
              ibSocket->device()->id(),
              ibSocket->device()->name());
        waitAioAndPostRecordGuard.reportWithCode(RPCCode::kIBDeviceNotFound);
        co_return makeError(RPCCode::kIBDeviceNotFound);
      }

      auto ibdevTagSet = monitor::instanceTagSet(ibSocket->device()->name());
      auto waitSemRecordGuard = storageWaitSemRecoder.record(ibdevTagSet);
      // 由作用域守卫负责在成功和失败出口归还网卡名额。
      SemaphoreGuard guard(rdmaSemaphoreIter->second);
      // 等待出口并发额度后才能开始传输。
      co_await guard.coWait();

      // 排队可能耗尽请求时间，过期后不再发布源缓冲。
      if (UNLIKELY(ctx.isExpired())) {
        waitSemRecordGuard.reportWithCode(RPCCode::kRequestExpired);
        waitAioAndPostRecordGuard.reportWithCode(RPCCode::kRequestExpired);
        co_return makeError(RPCCode::kRequestExpired, "batch read request expired before RDMA pull");
      }
      waitSemRecordGuard.report(true);

      auto waitPostRecordGuard = storageWaitPostRecoder.record(
          monitor::instanceTagSet(fmt::format("{}-{}", req.userInfo.uid, ibSocket->device()->name())));
      // 借出本批源缓冲并等待显式布局传输返回，期间保持池块有效。
      auto pullResult =
          co_await components_.rdmaPullSender.sendBorrowedExplicit(ctx, req.rdmaPull, sources, destinations);
      // 拉取成功同时计入回传总量和拉取子集。
      if (pullResult) {
        rdmaWriteBytesRecorder.addSample(pullBytes);
        rdmaPullBytesRecorder.addSample(pullBytes);
        waitPostRecordGuard.succ();
      } else {
        // 拉取失败直接返回外层错误，客户端不会收到已经填好的逐项结果。
        waitPostRecordGuard.reportWithCode(pullResult.error().code());
        waitAioAndPostRecordGuard.reportWithCode(pullResult.error().code());
        co_return makeError(std::move(pullResult.error()));
      }
      // 响应带回传输结果供客户端核对布局与字节总量。
      rsp.rdmaPull = std::move(*pullResult);
    }
  }

  // 仅传统回传进入此循环，零字节或一次提交后即退出。
  while (!pullRequested && !BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_RDMAXMIT)) {
    auto ibSocket = ctx.transport()->ibSocket();
    // 传统路径组批前要求连接提供远程内存访问能力。
    if (UNLIKELY(ibSocket == nullptr)) {
      XLOGF(ERR, "batch read no RDMA socket");
      waitAioAndPostRecordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "batch read no RDMA socket");
    }

    auto waitBatchRecordGuard = storageWaitBatchRecoder.record();
    // 从调用上下文创建本次向客户端写回的传输批。
    auto writeBatch = ctx.writeTransmission();
    // 复制普通响应并收集有效远端写，添加失败只改对应单项。
    auto writeBytes = batch.addBufferToBatch(writeBatch);
    // 响应或注册缓冲已持有回传数据，可释放缓存引用。
    if (hasCachedReads) {
      batch.releaseCacheEntries();
    }
    waitBatchRecordGuard.report(true);

    // 没有成功加入的非空远端写时跳过网卡提交。
    if (writeBytes == 0) {
      break;
    }

    // 根据当前连接选取出口并发控制器。
    auto rdmaSemaphoreIter = concurrentRdmaWriteSemaphore_.find(ibSocket->device()->id());
    // 未知设备不能绕过并发控制直接发起写回。
    if (rdmaSemaphoreIter == concurrentRdmaWriteSemaphore_.end()) {
      XLOGF(CRITICAL,
            "Cannot find RDMA operation semaphore for IB device #{} {}",
            ibSocket->device()->id(),
            ibSocket->device()->name());
      waitAioAndPostRecordGuard.reportWithCode(RPCCode::kIBDeviceNotFound);
      co_return makeError(RPCCode::kIBDeviceNotFound);
    }

    auto ibdevTagSet = monitor::instanceTagSet(ibSocket->device()->name());
    // 读取当前传输申请超时，零值关闭这一步。
    auto transmissionReqTimeout = config_.rdma_transmission_req_timeout();
    // 仅当报文要求传输控制且配置了等待时间时才申请。
    if (ctx.packet().controlRDMA() && transmissionReqTimeout != 0_ms) {
      auto applyTransmissionRecordGuard = storageApplyTransmissionRecorder.record(ibdevTagSet);
      // 在占用本地名额前等待传输申请流程结束。
      co_await writeBatch.applyTransmission(transmissionReqTimeout);
      applyTransmissionRecordGuard.succ();
    }

    auto waitSemRecordGuard = storageWaitSemRecoder.record(ibdevTagSet);
    // 将名额生命周期限定在本次写回之内。
    SemaphoreGuard guard(rdmaSemaphoreIter->second);
    // 等待网卡允许另一批写回。
    co_await guard.coWait();

    // 获得名额后复查过期状态，避免提交失效请求。
    if (UNLIKELY(ctx.isExpired())) {
      waitSemRecordGuard.reportWithCode(RPCCode::kRequestExpired);
      waitAioAndPostRecordGuard.reportWithCode(RPCCode::kRequestExpired);
      co_return makeError(RPCCode::kRequestExpired, "batch read request expired before RDMA write");
    }
    waitSemRecordGuard.report(true);

    auto waitPostRecordGuard = storageWaitPostRecoder.record(
        monitor::instanceTagSet(fmt::format("{}-{}", req.userInfo.uid, ibSocket->device()->name())));

    // If the RDMA write does not complete within rdma_write_post_timeout, IBSocketManager's
    // periodic sweep forces the QP to ERROR and post() returns an error (see IBSocket).
    // 等待写批返回终态，调试注入可直接产生提交失败。
    auto postResult = FAULT_INJECTION_POINT(debugFlags.injectServerError(),
                                            makeError(RPCCode::kRDMAPostFailed),
                                            (co_await writeBatch.post(config_.rdma_write_post_timeout())));

    // 写批失败时无法逐项确认远端数据是否可用。
    if (UNLIKELY(!postResult)) {
      waitPostRecordGuard.reportWithCode(postResult.error().code());
      waitAioAndPostRecordGuard.reportWithCode(postResult.error().code());
      // 写批 post 失败仍返回响应，所有项的 lengthInfo 都改为传输错误，包括无需写回的项。
      for (AioReadJobIterator it(&batch); it; it++) {
        it->result().lengthInfo = makeError(postResult.error());
      }
    } else {
      // 仅成功回传的字节进入网卡发送统计。
      rdmaWriteBytesRecorder.addSample(writeBytes);
      waitPostRecordGuard.succ();
    }

    // 此处不重发，结束本次传输并继续整理结果。
    break;
  }
  waitAioAndPostRecordGuard.report(true);

  // 6. Cache the whole-chunk bytes verified by AioReadJob::setResult. The job
  // retains its strong read reference until it finishes.
  // 逐个检查先前成功登记的整块填充候选。
  for (const auto &[job, key] : populateJobs) {
    auto &state = job->state();
    // 扩读取消、结果失败、缓冲缺失或缓存策略已变化时放弃填充。
    if (!state.cachePopulate || !job->result().lengthInfo || !state.localbuf.valid() ||
        !hotChunkCache.canStore(key, state.chunkLen)) {
      continue;
    }
    // 仅在能取得弱身份凭据时缓存，避免长期持有读块。
    if (auto identity = state.chunkHolder.downgrade()) {
      // 将完整块内容复制到缓存自有内存，池块稍后可归还。
      auto entry = std::make_shared<HotChunkCacheEntry>(
          std::string(reinterpret_cast<const char *>(state.localbuf.ptr()), state.chunkLen),
          std::move(*identity));
      // 用链和块组成的键发布条目，下次读取仍需匹配身份。
      hotChunkCache.insert(key, std::move(entry));
    }
  }

  // 模拟磁盘读不进入真实读流量统计。
  if (!BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_DISKIO)) {
    // 操作数包含失败项，作为区间平均值的分母。
    totalReadIOs_ += batch.size();
    storageReadCount.addSample(batch.size(), tags);
    storageReqReadSize.addSample(batch.size());
    auto totalReadBytes = 0ul;
    // 遍历回传处理后的最终结果统计有效长度。
    for (AioReadJobIterator it(&batch); it; it++) {
      // 失败项不贡献字节数。
      if (it->result().lengthInfo) {
        totalReadBytes += *it->result().lengthInfo;
      }
    }
    // 累加到下次监控采样要取走的字节计数。
    totalReadBytes_ += totalReadBytes;
    storageReadBytes.addSample(totalReadBytes, tags);
    // 读盘但跳过传输的流量另计为校验字节。
    if (BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_RDMAXMIT)) {
      storageVerifyBytes.addSample(totalReadBytes);
    }
  }

  // 返回按请求顺序排列的结果，各项仍可能独立失败。
  co_return rsp;
}

// 把客户端写转换为链头更新，保留请求标签和逐项结果。
CoTryTask<WriteRsp> StorageOperator::write(ServiceRequestContext &requestCtx,
                                           const WriteReq &req,
                                           const net::TransportPtr &tr) {
  XLOGF(DBG1, "Received write request {} with tag {}", req, req.tag);

  WriteRsp rsp;
  // 回显原标签供客户端关联本次写入。
  rsp.tag = req.tag;
  auto tags = monitor::instanceTagSet(std::to_string(req.userInfo.uid));
  // 重试流量与首次写入分开观察。
  if (req.retryCount) {
    tags.addTag(monitor::TagKey::kTag, "retry");
  }

  // check whether the chain id in the payloads is consistent.
  // 以首项为基准检查整条载荷链。
  LIST_FOREACH(payload, req.payload) {
    // 链号或链版本不同就无法共用一次选路和加锁。
    if (payload->key.vChainId != req.payload.key.vChainId) {
      auto msg = fmt::format("update request with differenct chain ids: {}", req);
      XLOG(ERR, msg);
      co_return makeError(StatusCode::kInvalidArg, std::move(msg));
    }
  }

  // resolve the target before the write semaphore: the disk index is needed by the user
  // per-uid rate check below. handleUpdate rechecks the head after acquiring the chunk locks.
  // 在占用写额度前确认当前节点能作链头，注入可模拟版本冲突。
  auto targetResult = FAULT_INJECTION_POINT(requestCtx.debugFlags.injectServerError(),
                                            makeError(StorageCode::kChainVersionMismatch),
                                            getHeadForWrite(req.payload.key.vChainId));
  // 选路错误直接返回，尚未进入通道去重。
  if (UNLIKELY(!targetResult)) {
    co_return makeError(std::move(targetResult.error()));
  }
  // 持有准入时的目标快照，后续等锁结束还会复核。
  auto target = std::move(*targetResult);

  // Charge the head's disk before taking its write semaphore or chunk locks.
  // 保存低优先级请求延后调度所需的账单。
  PendingFairDispatch pendingDispatch;
  // 本次写按同一份磁盘速率规则准入。
  auto diskRates = userQosLimiter_.diskRatesSnapshot();
  // 整批同链，按链头目标所在盘计费。
  const auto diskIndex = target->storageTarget->diskIndex();
  // 该盘启用写限速才遍历载荷计算成本。
  if (UserQosLimiter::rateEnabled(UserQosLimiter::Op::kWrite, diskIndex, diskRates)) {
    // 只把真正的写操作合并为单盘账单。
    const auto charge = writeDiskCharge(req.payload, diskIndex);
    // 无写操作的批次不等待写速率。
    if (charge.ios != 0) {
      // 在竞争全局并发名额前完成第一阶段限速。
      CO_RETURN_ON_ERROR(co_await userQosAdmission(
          UserQosLimiter::Op::kWrite,
          req.userInfo,
          {&charge, 1},
          // 跳过磁盘时仍走速率准入，但不推迟到公平队列调度。
          BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_DISKIO) ? nullptr : &pendingDispatch,
          std::move(diskRates),
          requestCtx.callContext));
    }
  }

  // 守卫覆盖后续可靠更新，所有返回路径都会归还已取得的名额。
  SemaphoreGuard writeGuard(writeSemaphore_);
  // 并发已满立即拒绝，避免再积压写请求。
  if (UNLIKELY(!writeGuard.tryWait())) {
    auto msg = fmt::format("Refuse write request, too many concurrent writes: {}", config_.write_max_concurrency());
    XLOG(WARN, msg);
    co_return makeError(RPCCode::kRequestRefused, std::move(msg));
  }

  // 保留载荷、通道标签和重试次数构造可修改的链内请求。
  UpdateReq updateReq{req.payload, {}, req.tag, req.retryCount, req.userInfo, req.featureFlags};
  // 标明客户端来源以启用链头和只读校验。
  updateReq.options.fromClient = true;
  // 由链头决定本次更新是否跳过去重。
  applyHeadDeduplicationPolicy(updateReq, *target);

  // 即使账单为空也传入客户端调度指针，用于区分副本写。
  WriteAdmissionContext writeAdmission{.clientDispatch = &pendingDispatch};
  // 启用去重时先试取通道锁，同序号、同代次且请求号匹配的成功记录还要核对项数才能复用。
  rsp.result = co_await components_.reliableUpdate.update(requestCtx, updateReq, tr, target, {}, &writeAdmission);
  // 延后调度被拒时尚未修改块，去重层保留旧记录，这里将拒绝作为请求级错误返回。
  if (writeAdmission.rejected) {
    co_return makeError(std::move(rsp.result.lengthInfo.error()));
  }

  int64_t writeCount = 0;
  // 按载荷顺序配对结果，失败项不计成功流量。
  LIST_FOREACH_ZIP(result, rsp.result, payload, updateReq.payload) {
    // 只有有效长度可用于一致性检查和字节统计。
    if (LIKELY(bool(result->lengthInfo))) {
      // 扩展操作允许返回长度不同，其他成功项应与请求长度一致。
      XLOGF_IF(DFATAL,
               *result->lengthInfo != payload->length && !payload->isExtend(),
               "Length info in response {} not equal to write size in request {}, result: {}, write io: {}",
               *result->lengthInfo,
               payload->length,
               *result,
               *payload);
      // 按用户记录成功返回的字节数。
      storageWriteBytes.addSample(*result->lengthInfo, tags);
      // 同一份流量另按执行目标汇总。
      storageTotalWriteBytes.addSample(*result->lengthInfo, target->storageTarget->targetTag());
      // 字节有效也可能是元数据操作，次数只统计写。
      writeCount += payload->isWrite();
    }
  }
  // 整批没有成功写时不产生写次数样本。
  if (writeCount != 0) {
    storageWriteCount.addSample(writeCount, tags);
  }

  XLOGF(DBG1, "Processed write request {} with tag {}, result: {}", updateReq, req.tag, rsp.result);
  // 普通执行错误保留在响应结果链中交给客户端逐项处理。
  co_return rsp;
}

// 仅允许链头依据本地配置或请求特性开启跳过去重。
void StorageOperator::applyHeadDeduplicationPolicy(UpdateReq &req, const Target &target) const {
  // 非链头保留前驱传来的选项，避免自行变更重放策略。
  if (target.isHead &&
      (config_.skip_deduplication() || BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::SKIP_DEDUPLICATION))) {
    // 可靠更新层看到此标志会直接进入实际更新流程。
    req.options.skipDeduplication = true;
  }
}

// 处理来自前驱或重同步任务的更新，将批内错误报告给发送方。
CoTryTask<UpdateRsp> StorageOperator::update(ServiceRequestContext &requestCtx,
                                             const UpdateReq &updateReq,
                                             const net::TransportPtr &tr) {
  // 复制请求以便调整身份、选项和载荷版本。
  auto req = updateReq;
  // 重同步流量使用固定用户归属，不沿用原始业务用户。
  if (req.options.fromResyncWorker) {
    // Older workers send the resync marker with the default UID.
    // 后续限速和指标均读取替换后的用户标识。
    req.userInfo.uid = kResyncWorkerUid;
  }
  XLOGF(DBG1, "Received update request {} with tag {}", req, req.tag);
  auto tags = monitor::instanceTagSet(std::to_string(req.userInfo.uid));
  // 前驱重试单独计入重试维度。
  if (req.retryCount) {
    tags.addTag(monitor::TagKey::kTag, "retry");
  }

  // check whether the chain id in the payloads is consistent.
  // 检查所有转发项能否在同一版本的目标上执行。
  LIST_FOREACH(payload, req.payload) {
    // 混合链或版本在任何本地修改之前整批拒绝。
    if (payload->key.vChainId != req.payload.key.vChainId) {
      auto msg = fmt::format("update request with differenct chain ids: {}", req);
      XLOG(ERR, msg);
      co_return makeError(StatusCode::kInvalidArg, std::move(msg));
    }
  }

  UpdateRsp rsp;
  // 成功响应回显转发标签，版本冲突附带的较新路由由 StorageService::update 另行封装。
  rsp.tag = req.tag;

  // get target for update from predecessor server.
  // 严格匹配前驱链版本，允许在本机落后时尝试跟随路由。
  auto targetResult = FAULT_INJECTION_POINT(requestCtx.debugFlags.injectServerError(),
                                            makeError(StorageCode::kChainVersionMismatch),
                                            getTargetForUpdate(requestCtx, req));
  // 无法定位同版本目标就交还前驱处理。
  if (UNLIKELY(!targetResult)) {
    co_return makeError(std::move(targetResult.error()));
  }
  // 后续调用可以在锁后更新这份目标引用。
  auto target = std::move(*targetResult);
  // 本机若为链头可据请求特性调整去重策略。
  applyHeadDeduplicationPolicy(req, *target);

  // 未设置客户端调度指针，执行层据此识别副本准入。
  WriteAdmissionContext writeAdmission;
  // 以首项判断零号通道删除，命中时整批绕过通道检查，仍须取得块锁。
  if (req.payload.updateType == UpdateType::REMOVE && req.tag.channel.id == ChannelId{0}) {
    // 仍传入准入上下文，保留副本侧处理规则。
    rsp.result = co_await handleUpdate(requestCtx, req, tr, target, {}, &writeAdmission);
  } else {
    // 其余请求交给可靠更新层，跳过去重时直接执行，启用去重也只复用成功记录。
    rsp.result = co_await components_.reliableUpdate.update(requestCtx, req, tr, target, {}, &writeAdmission);
  }

  // 从整条结果链中定位实际失败，避免只看到同批中止标记。
  if (auto *error = findBatchError(rsp.result); UNLIKELY(error != nullptr)) {
    // 重同步被限速时省略错误日志，返回错误的行为不变。
    XLOGF_IF(ERR,
             !req.options.fromResyncWorker || error->code() != StorageClientCode::kBandwidthThrottled,
             "Update request failed, req {}, error {}",
             req,
             *error);
    // 将实际失败码传回前驱，使其决定重试或丢弃。
    co_return makeError(*error);
  }

  // 区分同步目标和普通副本的写流量。
  auto &targetTag =
      req.options.isSyncing ? target->storageTarget->syncingTargetTag() : target->storageTarget->targetTag();
  int64_t writeCount = 0;
  // 逐项配对以区分真正的写和其他更新。
  LIST_FOREACH_ZIP(result, rsp.result, payload, req.payload) {
    // 只对有效长度累计更新字节。
    if (LIKELY(bool(result->lengthInfo))) {
      storageUpdateBytes.addSample(*result->lengthInfo, tags);
      // 按目标汇总来自副本更新入口的流量。
      storageTotalWriteBytes.addSample(*result->lengthInfo, targetTag);
      // 写次数排除删除和读锁等载荷。
      writeCount += payload->isWrite();
    }
  }
  // 有成功写操作才提交次数样本。
  if (writeCount != 0) {
    storageUpdateWriteCount.addSample(writeCount, tags);
  }

  XLOGF(DBG1, "Processed update request {} with tag {}, result: {}", req, req.tag, rsp.result);

  // 仅在批内没有错误时返回带标签的转发响应。
  co_return rsp;
}

// 保留原始失败，把同批其余成功项改成批次中止。
static IOResult abortByBatch(IOResult results) {
  // 遍历整条结果链，避免部分成功被误认为已提交。
  LIST_FOREACH(result, results) {
    // 已有错误保持原样，便于上层查出根因。
    if (result->lengthInfo.hasValue()) {
      // 这里只改结果语义，丢弃待写块需要单独的引擎操作。
      result->lengthInfo = makeError(StorageCode::kAbortedByBatch);
    }
  }
  return results;
}

// Returns a chained batch response with same length if the chained batch request succeeds;
// otherwise returns an error result with length 1.
// 在本机块锁保护下协调更新、持久化、后继转发和本地提交。
CoTask<IOResult> StorageOperator::handleUpdate(ServiceRequestContext &requestCtx,
                                               UpdateReq &req,
                                               const net::TransportPtr &tr,
                                               TargetPtr &target,
                                               std::span<const SourceChunk> sourceChunks,
                                               WriteAdmissionContext *writeAdmission) {
  auto recordGuard = storageHandleUpdateRecorder.record();

  // 1. get target.
  // 客户端来源必须由链头受理，避免从中间副本开始复制。
  if (UNLIKELY(req.options.fromClient && !target->isHead)) {
    XLOGF(ERR, "non-head node receive a client update request");
    recordGuard.reportWithCode(StorageClientCode::kRoutingError);
    // 为每个载荷构造同样的路由失败，保持结果链形状。
    co_return list_make_error(
        req.payload,
        makeError(StorageClientCode::kRoutingError, "non-head node receive a client update request"));
  }
  // 只读开关拦截客户端变更，链内更新不受此条件拦截。
  if (UNLIKELY(req.options.fromClient && config_.read_only())) {
    auto msg = fmt::format("storage is readonly!");
    XLOG(ERR, msg);
    recordGuard.reportWithCode(StatusCode::kReadOnlyMode);
    co_return list_make_error(req.payload, makeError(StatusCode::kReadOnlyMode, std::move(msg)));
  }
  // 按块号排序并记录锁模式，真值表示共享读锁。
  std::map<ChunkId, bool> chunkIds;
  // 加锁前一次检查所有载荷，避免部分执行后才发现参数错误。
  LIST_FOREACH(payload, req.payload) {
    // 仅接受写、截断、扩展、删除和条件读锁。
    if (!payload->isWriteTruncateExtend() && !payload->isRemove() && !payload->isReadLock()) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return list_make_error(req.payload, makeError(StatusCode::kInvalidArg, "invalid update type"));
    }
    // 读锁可带比较条件，但不能指定写参数。
    if (payload->isReadLock()) {
      // 逐字段检查不适用于读锁的非默认值。
      auto validation = validateReadLockParameters(*payload);
      // 任一读锁无效就让整批带同一参数错误返回。
      if (!validation) {
        recordGuard.reportWithCode(validation.error().code());
        co_return list_make_error(req.payload, makeError(std::move(validation.error())));
      }
    }
    // 空块号无法作为有效更新键，禁止进入锁管理器。
    if (UNLIKELY(payload->key.chunkId.data().empty())) {
      auto msg = fmt::format("update request with empty chunk id: {}", req);
      XLOG(ERR, msg);
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return list_make_error(req.payload, makeError(StatusCode::kInvalidArg, std::move(msg)));
    }
    // 用有序表同时确定加锁顺序并检查重复键。
    auto [_, ok] = chunkIds.emplace(payload->key.chunkId, payload->isReadLock());
    // 同批同块即使锁模式不同也拒绝，避免重复占锁。
    if (!ok) {
      auto msg = fmt::format("update request with duplicate chunk id: {}", req);
      XLOG(ERR, msg);
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return list_make_error(req.payload, makeError(StatusCode::kInvalidArg, std::move(msg)));
    }
    // 同步模式不接受截断或扩展操作。
    if (req.options.isSyncing && (payload->isTruncate() || payload->isExtend())) {
      auto msg = fmt::format("reject truncate/extend request from syncing client: {}", req);
      XLOG(ERR, msg);
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return list_make_error(req.payload, makeError(StatusCode::kInvalidArg, std::move(msg)));
    }
  }

  // 仅对客户端来源应用对象客户端限制。
  if (req.options.fromClient && config_.reject_non_blob_client()) {
    // 每项都要携带来源标记，不能只检查首项。
    LIST_FOREACH(payload, req.payload) {
      // 任一项缺失标记即拒绝整个请求。
      if (!(payload->flags & UpdateFlags::FromBlobClient)) {
        auto msg = fmt::format("reject update request from non-blob client: {}", req);
        XLOG(ERR, msg);
        recordGuard.reportWithCode(StatusCode::kInvalidArg);
        co_return list_make_error(req.payload, makeError(StatusCode::kInvalidArg, std::move(msg)));
      }
    }
  }

  XLOGF(DBG1, "Start the replication process, req: {}, tag: {}", req, req.tag);

  // 其他内部调用可以不带写准入上下文。
  auto *clientDispatch = writeAdmission ? writeAdmission->clientDispatch : nullptr;
  // 有准入上下文但没有客户端账单指针表示副本入口。
  const bool replicaWrite = writeAdmission && !clientDispatch;
  // 后台重同步在持有任何块锁之前等待写预算。
  if (replicaWrite && req.options.fromResyncWorker) {
    // 用接收副本的本地盘号计算成本。
    const auto diskIndex = target->storageTarget->diskIndex();
    // 重同步批内仅写数据的载荷消耗写额度。
    const auto charge = writeDiskCharge(req.payload, diskIndex);
    // 无写载荷时直接进入后续锁流程。
    if (charge.ios != 0) {
      // 重同步按本地当前磁盘规则判断是否受限。
      auto diskRates = userQosLimiter_.diskRatesSnapshot();
      // 只对启用写限制的接收盘申请令牌。
      if (UserQosLimiter::rateEnabled(UserQosLimiter::Op::kWrite, diskIndex, diskRates)) {
        // 传空调度指针使速率检查在此完成，不占公平队列名额。
        auto rate = co_await userQosAdmission(UserQosLimiter::Op::kWrite,
                                              req.userInfo,
                                              {&charge, 1},
                                              nullptr,
                                              std::move(diskRates),
                                              requestCtx.callContext);
        // 重同步未获额度时尚未改变块状态。
        if (!rate) {
          // 通知去重层保留上次执行记录，使本次拒绝可以重试。
          writeAdmission->rejected = true;
          recordGuard.reportWithCode(rate.error().code());
          co_return list_make_error(req.payload, makeError(std::move(rate.error())));
        }
      }
    }
  }

  // Keep completed trace snapshots alive until after chunk locks are released:
  // their shared_ptr deleters synchronously append to the trace log.
  // 由头部共享引用维持按请求顺序连接的追踪记录。
  std::shared_ptr<StorageEventTrace> headTrace;
  // 先登记追踪清理，退出时后登记的块锁守卫先释放，避免持锁同步写追踪日志。
  SCOPE_EXIT { recordUpdateCleanup(headTrace, traceReleaseTag); };
  // 尾指针只负责追加，节点由共享引用持有。
  StorageEventTrace *traceTail = nullptr;

  // 2. lock chunk.
  // 将整批锁的排队时间与实际引擎操作分开计量。
  auto lockRecordGuard = waitChunkLockRecorder.record();
  // 按块号顺序依次取本目标的锁，读锁可共享，更新独占且等待时保留已取得的锁。
  auto chunkLocks = co_await target->storageTarget->lockChunks(chunkIds, fmt::to_string(req.tag));
  // Release the guards while the batons in chunkLocks.first are still alive.
  // 所有出口统一销毁锁守卫，覆盖条件检查、转发重试与提交并保留通知数组到解锁后。
  SCOPE_EXIT { recordUpdateCleanup(chunkLocks.second, chunkUnlockTag); };
  lockRecordGuard.report(true);

  // A client write may follow the current version while the same local head owns the locked chunks.
  // 块锁只保护本地块，等锁期间路由仍可换版，须用原请求版本重新查表。
  const auto requested = req.payload.key.vChainId;
  // 仅 write 传入 clientDispatch，允许原实例仍为链头时跟随新版本，其他入口严格匹配原版本。
  auto targetResult =
      clientDispatch ? getHeadForWrite(requested, target.get()) : components_.targetMap.getByChainId(requested);
  // 等锁期间目标下线或版本失效就释放锁并返回。
  if (UNLIKELY(!targetResult)) {
    recordGuard.reportWithCode(targetResult.error().code());
    co_return list_make_error(req.payload, makeError(std::move(targetResult.error())));
  }
  // 旧目标的本地块锁不能保护替换后的存储实例。
  if ((*targetResult)->storageTarget != target->storageTarget) {
    recordGuard.reportWithCode(StorageClientCode::kRoutingError);
    co_return list_make_error(
        req.payload,
        makeError(StorageClientCode::kRoutingError, "local storage target changed while locking chunks"));
  }
  {
    // 单独统计旧目标快照引用的释放开销。
    auto guard = storageUpdateCleanupRecorder.record(targetReplaceTag);
    // 改用复查得到的新路由，调用者也会看到更新后的目标。
    target = std::move(*targetResult);
    guard.succ();
  }
  // 允许旧客户端版本时需把载荷对齐到锁后链版本。
  if (UNLIKELY(target->vChainId != requested)) {
    // 同步改写所有项，后继按这一版本严格验收。
    LIST_FOREACH(payload, req.payload) { payload->key.vChainId = target->vChainId; }
  }

  // 保存按请求顺序串联的本地更新结果。
  IOResult updateResultHead;
  // 用尾指针追加结果，避免重复扫描链表。
  IOResult *updateResultTail = nullptr;
  // 提交链持有各块的待写状态，跨越持久化与转发。
  CommitContext commitCtxHead;
  // 离开前释放提交上下文持有的块资源，此时块锁仍在。
  SCOPE_EXIT { recordUpdateCleanup(commitCtxHead, commitContextsCleanupTag); };
  // 追加提交项时维持与结果链相同的顺序。
  CommitContext *commitCtxTail = nullptr;

  // 为每项追踪记录取得当前集群和节点身份。
  const auto &appInfo = components_.getAppInfo();

  // 3. update local target.
  auto prepareBufferRecordGuard = storageWritePrepareBufferRecorder.record();
  // 汇总需要从注册内存池取得的缓冲规格。
  BufferPool::PreAllocation preAllocation{};
  // 先扫描整批需求，再一次等待池容量。
  LIST_FOREACH(payload, req.payload) {
    // 只有非空且未内联的写需要额外数据区。
    if (payload->inlinebuf.data.empty() && payload->length != 0 && payload->isWrite()) {
      // 按本项完整写长度预留空间。
      preAllocation.add(payload->length);
    }
  }
  // 客户端使用普通分配类型，转发走更新分配类型。
  auto allocationType =
      req.options.fromClient ? BufferPool::AllocationType::Normal : BufferPool::AllocationType::Update;
  // 等待两种规格的缓冲到位，期间仍持有本批块锁。
  auto allocationResult = co_await components_.rdmabufPool.allocate(preAllocation.bufCount16MiB,
                                                                    preAllocation.bufCount64MiB,
                                                                    allocationType);
  // 整批预留失败就返回池错误，尚未提交更新。
  if (UNLIKELY(allocationResult.hasError())) {
    prepareBufferRecordGuard.reportWithCode(allocationResult.error().code());
    recordGuard.reportWithCode(allocationResult.error().code());
    co_return list_make_error(req.payload, makeError(std::move(allocationResult.error())));
  }
  // 保存池块的所有权供所有单项切分。
  auto allocation = std::move(*allocationResult);
  // 单项上下文清理后再释放本批分配对象。
  SCOPE_EXIT { recordUpdateCleanup(allocation, bufferReleaseTag); };

  // 3. update local target.
  // Phase A (sequential): allocate RDMA buffers and build per-op contexts.
  // Phase B (sequential): batch all RDMA reads into a single ibSocket post.
  // Phase C (concurrent): run doUpdate for all ops concurrently; RDMA data is already ready.

  // Per-op context prepared sequentially, consumed concurrently during doUpdate, then
  // results are processed sequentially afterwards.
  // 用独立上下文隔离并行作业，汇合后按原顺序串联。
  struct PerOpContext {
    // 借用可变原载荷，稍后回填版本和标签供转发。
    UpdateIO *payload;
    // 保存不含后续节点的请求副本供追踪和诊断。
    UpdateIO currentPayload;
    // 接收本项引擎生成的待提交块与版本信息。
    CommitContext commitCtx;
    // 单项追踪记录也由整批追踪链引用。
    std::shared_ptr<StorageEventTrace> trace;
    // 暂存并行更新的返回值，待统一判断批次状态。
    IOResult updateResult;
    // 预分配的数据区先供批量拉取，再移入单项更新。
    net::RDMABuf rdmaBuf;  // pre-allocated; moved into doUpdate
    // 仅对需从发送端取数的操作置真。
    bool needsRdmaRead{};  // true when data must be fetched via RDMA from the client
  };

  // 已拒绝重复块号，因此块数等于操作数。
  auto numOps = chunkIds.size();
  // 容器顺序对应请求顺序，与完成先后无关。
  std::vector<PerOpContext> opCtxs;
  // 在池块归还前销毁单项持有的缓冲和追踪引用。
  SCOPE_EXIT { recordUpdateCleanup(opCtxs, opContextsCleanupTag); };
  // 预留完整容量，填充时避免反复移动上下文。
  opCtxs.reserve(numOps);

  // Phase A: build per-op contexts and pre-allocate RDMA buffers sequentially.
  // Buffer allocation uses a shared stateful Allocation object and must be serial.
  // 顺着请求链构造每项的提交参数和取数计划。
  LIST_FOREACH(payload, req.payload) {
    // 为当前操作创建独立状态。
    auto &ctx = opCtxs.emplace_back();
    // 保存原链节点以便后续就地补充转发字段。
    ctx.payload = payload;
    // 提交键采用锁后校准的链版本。
    ctx.commitCtx.commitIO.key = payload->key;
    // 删除需要在提交时按删除语义处理。
    ctx.commitCtx.commitIO.isRemove = payload->isRemove();
    // 读锁项占据批次位置但不写块。
    ctx.commitCtx.isReadLock = payload->isReadLock();

    // 未内联的非空写从整批预留中取得数据区。
    if (payload->inlinebuf.data.empty() && payload->length != 0 && payload->isWrite()) {
      // 每项取得与声明长度对应的切片。
      auto buf = allocation.allocate(payload->length);
      // 切分失败时不启动任何远程读或本地写。
      if (UNLIKELY(!buf)) {
        prepareBufferRecordGuard.reportWithCode(RPCCode::kRDMANoBuf);
        recordGuard.reportWithCode(RPCCode::kRDMANoBuf);
        co_return list_make_error(
            req.payload,
            makeError(RPCCode::kRDMANoBuf,
                      fmt::format("write allocate buffer failed, error {}, length {}", buf.error(), payload->length)));
      }
      // 上下文持有切片直到移交给更新协程。
      ctx.rdmaBuf = std::move(*buf);
      // sourceChunks path does not use ibSocket for RDMA; only the plain client-RDMA path does.
      // 复制源块或显式跳过传输时无需从远端读取。
      ctx.needsRdmaRead = sourceChunks.empty() && !BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_RDMAXMIT);
    }

    // 断开后续载荷，避免每条追踪记录重复携带整批。
    copyExceptNext(ctx.currentPayload, *payload);
    // 在修改版本和标签前记录该项入参及执行节点。
    ctx.trace = storageEventTrace_.newEntry(StorageEventTrace{
        .clusterId = appInfo.clusterId,
        .nodeId = appInfo.nodeId,
        .targetId = target->targetId,
        .updateReq =
            UpdateReq{
                .payload = ctx.currentPayload,
                .options = req.options,
                .tag = req.tag,
                .retryCount = req.retryCount,
                .userInfo = req.userInfo,
                .featureFlags = req.featureFlags,
                .debugFlags = req.debugFlags,
            },
    });

    // Retain each entry immediately, including when a later op fails Phase A.
    // 已有尾节点时把新追踪追加到其后。
    if (traceTail) {
      traceTail->next = ctx.trace;
    } else {
      // 第一条记录成为整批追踪链的拥有者入口。
      headTrace = ctx.trace;
    }
    // 更新非拥有尾指针供下一项追加。
    traceTail = ctx.trace.get();
  }
  prepareBufferRecordGuard.report(true);

  // Phase B: issue a single batched RDMA read for all ops that need client data.
  // Batching reduces the number of RDMA round-trips from N to 1.
  // 仅在批量远程读成功完成后才允许单项跳过取数。
  bool rdmaDataReady = false;
  // 内部调用可没有连接，有可用网卡套接字才尝试合并远程读。
  if (auto ibSocket = tr ? tr->ibSocket() : nullptr) {
    // 在同一连接上创建从发送端读取数据的批次。
    auto readBatch = ibSocket->rdmaReadBatch();
    // 按操作总数预留源和目的描述符容量。
    readBatch.reserve(numOps, numOps);
    // 单独记录真正加入传输的操作数。
    size_t rdmaBatchSize = 0;
    // 遍历每项已分配的数据区选择传输来源。
    for (auto &ctx : opCtxs) {
      // 内联、复制和无需传输的项跳过组批。
      if (!ctx.needsRdmaRead) {
        continue;
      }
      // Use the span overload to borrow ctx.rdmaBuf without consuming it;
      // ownership is transferred to doUpdate in Phase C.
      // 将发送端远程地址与本地接收区配成一次读。
      auto batchAddResult = readBatch.add(ctx.payload->rdmabuf, std::span(&ctx.rdmaBuf, 1));
      // 任一描述符加入失败都不能提交不完整的批次。
      if (UNLIKELY(!batchAddResult)) {
        XLOGF(ERR, "batch write add to batch failed, req {}, error {}", ctx.currentPayload, batchAddResult.error());
        recordGuard.reportWithCode(batchAddResult.error().code());
        co_return list_make_error(req.payload, makeError(batchAddResult.error()));
      }
      // 仅成功加入的读计入批量大小。
      ++rdmaBatchSize;
    }

    // 没有远程数据就不占用网卡名额。
    if (rdmaBatchSize > 0) {
      // 写请求从对端读数据，使用网卡读方向的信号量。
      auto rdmaSemaphoreIter = concurrentRdmaReadSemaphore_.find(ibSocket->device()->id());
      // 找不到设备额度时整批返回设备错误。
      if (rdmaSemaphoreIter == concurrentRdmaReadSemaphore_.end()) {
        auto msg = fmt::format("Cannot find RDMA operation semaphore for IB device #{} {}",
                               ibSocket->device()->id(),
                               ibSocket->device()->name());
        XLOG(CRITICAL, msg);
        recordGuard.reportWithCode(RPCCode::kIBDeviceNotFound);
        co_return list_make_error(req.payload, makeError(RPCCode::kIBDeviceNotFound, std::move(msg)));
      }

      auto ibdevTagSet = monitor::instanceTagSet(ibSocket->device()->name());
      auto waitSemRecordGuard = storageWriteWaitSemRecoder.record(ibdevTagSet);
      // 名额由守卫持有到批量取数结束，提前返回也会释放。
      SemaphoreGuard guard(rdmaSemaphoreIter->second);
      // 等待网卡读并发额度，尚未提交远程读。
      co_await guard.coWait();

      // 排队后复查原请求是否仍有效，内部无上下文时跳过。
      if (UNLIKELY(requestCtx.callContext && requestCtx.callContext->isExpired())) {
        waitSemRecordGuard.reportWithCode(RPCCode::kRequestExpired);
        recordGuard.reportWithCode(RPCCode::kRequestExpired);
        co_return list_make_error(req.payload,
                                  makeError(RPCCode::kRequestExpired, "write request expired before RDMA read"));
      }
      waitSemRecordGuard.report(true);

      auto waitPostRecordGuard = storageWriteWaitPostRecoder.record(ibdevTagSet);

      // If the RDMA read does not complete within rdma_write_post_timeout, IBSocketManager's
      // periodic sweep forces the QP to ERROR and post() returns an error (see IBSocket).
      // 等待所有已提交远程读的完成结果，超时参数用于触发传输故障处理。
      auto postResult = co_await readBatch.post(config_.rdma_write_post_timeout());
      // 批量读取失败就停止更新，不能消费可能只填了一部分的缓冲。
      if (UNLIKELY(!postResult)) {
        XLOGF(ERR, "batch write post RDMA failed, req {}, error {}", req, postResult.error());
        recordGuard.reportWithCode(postResult.error().code());
        waitPostRecordGuard.reportWithCode(postResult.error().code());
        co_return list_make_error(req.payload, makeError(std::move(postResult.error())));
      }
      waitPostRecordGuard.report(true);
      // 已完成批量取数，后面的单项协程无需重复发起远程读。
      rdmaDataReady = true;
    }
  }

  // 请求要求核实发送端仍在等待时，必须在修改任一块之前检查。
  if (BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::CHECK_RDMA_BUFFER)) {
    auto checkGuard = storageWriteCheckBufferRecorder.record();
    // 从服务请求中取原调用上下文以关联发送端的在途记录。
    auto *ctx = requestCtx.callContext;
    // 反向查询依赖原二进制连接和报文标识，不能换连接或使用网页请求。
    if (UNLIKELY(!ctx || !tr || ctx->isHttp() || ctx->transport() != tr)) {
      checkGuard.reportWithCode(StatusCode::kInvalidArg);
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return list_make_error(
          req.payload,
          makeError(StatusCode::kInvalidArg, "write request check requires the original binary RPC context"));
    }
    // 反向查询默认使用客户端请求超时。
    auto timeout = net::kClientRequestDefaultTimeout;
    // 原请求有截止时间时不可超出其剩余预算。
    if (auto remaining = ctx->remainingTime()) {
      timeout = std::min(timeout, *remaining);
    }
    // 没有剩余时间就直接拒绝本批。
    if (UNLIKELY(timeout == Duration::zero())) {
      checkGuard.reportWithCode(RPCCode::kRequestExpired);
      recordGuard.reportWithCode(RPCCode::kRequestExpired);
      co_return list_make_error(req.payload,
                                makeError(RPCCode::kRequestExpired, "write request expired before sender check"));
    }

    // Hold every chunk lock while checking the original RPC, before updating any batch member.
    // Inline and metadata-only requests need this too: a timed-out forward must not replay after
    // a later request has changed the chunks. Once admitted, the locks prevent that later request
    // from overtaking us even if our sender subsequently times out.
    // For RDMA writes, all Reads must finish before this check. The peer may reuse its buffers
    // after replying: the bytes we already read remain valid.
    // 持锁取完数据再查原 RPC，发送方答复后即使复用缓冲，本批也无需再读它。
    net::UserRequestOptions options;
    // 将收窄后的时间预算传给反向查询。
    options.timeout = timeout;
    // 不重发反向查询，避免延长持锁时间。
    options.sendRetryTimes = 0;
    // 本次核验超时不主动关闭共享传输连接。
    options.closeTransportOnTimeout = false;
    serde::Timestamp timestamp;
    // 复用原连接向发送方发起反向调用。
    serde::ClientContext reverseCtx(tr);
    // 用原报文唯一标识查询发送方是否还保留在途请求。
    auto status = co_await net::RequestStatus<>::query(reverseCtx, {ctx->packet().uuid}, &options, &timestamp);
    // 查不到可靠状态就传播查询错误，不能推定发送方仍在等待。
    if (UNLIKELY(!status)) {
      checkGuard.reportWithCode(status.error().code());
      recordGuard.reportWithCode(status.error().code());
      co_return list_make_error(req.payload, makeError(std::move(status.error())));
    }
    // 即使数据已取回，发送方不再等待也按过期中止。
    if (UNLIKELY(!status->pending)) {
      checkGuard.reportWithCode(RPCCode::kRequestExpired);
      recordGuard.reportWithCode(RPCCode::kRequestExpired);
      co_return list_make_error(
          req.payload,
          makeError(RPCCode::kRequestExpired, "write sender is no longer waiting for this request"));
    }
    checkGuard.succ();
  }

  // Validate every read guard while holding all locks, before starting any batch update.
  // A forwarding hop retains the shared locks but omits the already checked conditions.
  // 在任何引擎写入前逐一验证受共享锁保护的读条件。
  for (auto &ctx : opCtxs) {
    const auto &payload = *ctx.payload;
    // 仅带条件的读锁需要查块，转发时已清除源端核过的条件，后继仍持共享锁。
    if (!payload.isReadLock() || (payload.expectedTag.empty() && payload.inlinebuf.data.empty())) {
      continue;
    }
    // 在同一目标的块锁内读取最新元数据，排斥遵循该锁的写入。
    auto metadata = target->storageTarget->queryChunk(payload.key.chunkId);
    // 块缺失或查询失败使整个条件批次无法执行。
    if (!metadata) {
      recordGuard.reportWithCode(metadata.error().code());
      co_return list_make_error(req.payload, makeError(std::move(metadata.error())));
    }
    // 非空预期标签必须与当前块标签完全相等。
    if (!payload.expectedTag.empty() && metadata->etag != payload.expectedTag) {
      recordGuard.reportWithCode(StorageCode::kChunkETagMismatch);
      co_return list_make_error(req.payload,
                                makeError(StorageCode::kChunkETagMismatch, "read lock ETag does not match"));
    }
    // 传入非空内联内容时还要验证完整块数据。
    if (!payload.inlinebuf.data.empty()) {
      // 非内联块不能在此通过元数据完成内容比较。
      if (metadata->inlineData.empty()) {
        recordGuard.reportWithCode(StatusCode::kInvalidArg);
        co_return list_make_error(
            req.payload,
            makeError(StatusCode::kInvalidArg,
                      fmt::format("READ_LOCK inlinebuf comparison for chunk {} requires an inline chunk",
                                  payload.key.chunkId)));
      }
      // 借用请求中的期望字节，不复制比较缓冲。
      const std::string_view expectedData = payload.inlinebuf;
      // 同时比较逻辑大小和全部内联字节，不能用前缀匹配代替。
      if (metadata->size != expectedData.size() || std::string_view(metadata->inlineData) != expectedData) {
        recordGuard.reportWithCode(StorageCode::kChunkDataMismatch);
        co_return list_make_error(
            req.payload,
            makeError(StorageCode::kChunkDataMismatch,
                      fmt::format("READ_LOCK inlinebuf does not match the entire contents of chunk {} "
                                  "(expected length {}, actual length {})",
                                  payload.key.chunkId,
                                  expectedData.size(),
                                  metadata->size)));
      }
    }
  }

  // 在本地更新与持久化期间保留调度名额。
  UserQosFairQueue::Permit dispatchPermit;
  // 仅处理客户端入口留下的低优先级账单。
  if (clientDispatch && !clientDispatch->charges.empty()) {
    // 数据就绪且读锁条件满足后才参与公平排队。
    auto permit =
        co_await dispatchUserQos(UserQosLimiter::Op::kWrite, req.userInfo, *clientDispatch, requestCtx.callContext);
    // 未取得许可时还没有提交本地更新。
    if (!permit) {
      recordGuard.reportWithCode(permit.error().code());
      // 通知可靠更新层不要用拒绝结果覆盖既有通道记录。
      writeAdmission->rejected = true;
      co_return list_make_error(req.payload, makeError(std::move(permit.error())));
    }
    // 把许可移到外层，避免离开准入分支就归还。
    dispatchPermit = std::move(*permit);
  }

  // Foreground replication accounts for its local disk traffic without blocking on QoS.
  // 普通前台副本写只记本地负载，排除已限速的重同步与旁路请求。
  if (replicaWrite && !req.options.fromResyncWorker &&
      !BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::BYPASS_DISKIO)) {
    // 取接收端当前规则，独立于链头的磁盘配置。
    auto diskRates = userQosLimiter_.diskRatesSnapshot();
    // 按副本自己的盘号归属流量，不使用前驱盘号。
    const auto diskIndex = target->storageTarget->diskIndex();
    // 只有参与写限速的副本盘需要扣账。
    if (UserQosLimiter::rateEnabled(UserQosLimiter::Op::kWrite, diskIndex, diskRates)) {
      // 按转发载荷的写长度和次数汇总。
      const auto charge = writeDiskCharge(req.payload, diskIndex);
      // 扣减共享预算但不阻塞当前复制。
      userQosLimiter_.accountForwardedWrite(config_.user_qos(), diskIndex, charge.bytes, charge.ios, diskRates);
    }
  }

  // Phase C: launch all doUpdate calls concurrently.  Each op owns its pre-allocated RDMABuf
  // (data already in place), so there is no shared mutable state between coroutines.
  {
    // 每个不同块对应一个可并发执行的更新任务。
    std::vector<folly::coro::Task<IOResult>> tasks;
    tasks.reserve(numOps);
    // 按原序构建任务，所有块锁已经由父协程取得。
    for (size_t i = 0; i < numOps; ++i) {
      auto &ctx = opCtxs[i];
      // Pass rdmaDataReady only for ops whose data was fetched in the batch above.
      // 向每项传入独立提交上下文，避免并行写同一结果。
      tasks.push_back(doUpdate(requestCtx,
                               *ctx.payload,
                               ctx.commitCtx,
                               req.options,
                               req.featureFlags,
                               target->storageTarget,
                               tr,
                               // 将切片交给单项协程，外层仍持有整批池分配。
                               std::move(ctx.rdmaBuf),
                               sourceChunks,
                               // 仅已包含在成功远程读批次中的项可以复用已取数据。
                               rdmaDataReady && ctx.needsRdmaRead));
    }
    // 等全部本地操作返回后再统一分类，单项出错也要收齐其余结果。
    auto results = co_await folly::coro::collectAllRange(std::move(tasks));
    // 按任务下标回填，完成先后不改变请求顺序。
    for (size_t i = 0; i < numOps; ++i) {
      // 移入对应上下文供串行构造结果链。
      opCtxs[i].updateResult = std::move(results[i]);
      // 保存分类前的原始引擎结果供追踪。
      opCtxs[i].trace->updateRes = opCtxs[i].updateResult;
    }
  }

  // Process results sequentially: classify each op, build result and commitCtx linked lists.
  // 累积任一单项失败，统一决定是否进入持久化。
  bool batchHasError = false;
  // Counters for detecting a fully-committed batch on retry.
  // - committedUpdateCount:      ops that returned kChunkCommittedUpdate (version already committed).
  // - committedDeleteSuccCount:  remove ops that succeeded with an empty dummy chunk (pos==0, no inline data),
  //                              indicating the chunk was already deleted or never existed.
  // - committedDeleteFailCount:  forwarded ETag-conditioned remove ops that got kChunkMetadataNotFound because
  //                              the chunk was already deleted by the previous successful execution.
  // If every op in the batch falls into one of these three categories, the batch was fully committed
  // in a prior attempt and we can return success immediately without re-running persist/forward/commit.
  // 统计引擎按版本判为已提交的项，与通道按请求号命中缓存分属两条路径。
  auto committedUpdateCount = 0u;
  // 空占位删除也可能是首次删除不存在的块。
  auto committedDeleteSuccCount = 0u;
  // 非客户端的带标签删除遇到缺块时按已删处理，单凭缺块无法确定由哪次请求删除。
  auto committedDeleteFailCount = 0u;
  // 只检查条件的读锁不产生待提交块。
  auto readLockCount = 0u;
  // 暂存本批命中的具名目录索引数，提交后才上报。
  uint64_t sweptIndexCount = 0;
  // 汇总旧索引中可解析出的对象长度。
  uint64_t sweptIndexBytes = 0;
  // 将每项原始结果转换为批次判断所需的版本和状态。
  for (auto &ctx : opCtxs) {
    // 从原载荷读取条件并写回后继所需的参数。
    auto *payload = ctx.payload;
    auto &updateResult = ctx.updateResult;
    auto &commitCtx = ctx.commitCtx;
    // 诊断保留版本回填前的单项请求。
    auto &currentPayload = ctx.currentPayload;

    // 从长度结果提取错误码，零长度仍是成功。
    auto code = updateResult.lengthInfo ? StatusCode::kOK : updateResult.lengthInfo.error().code();
    // 读锁成功只参与计数和返回链版本，不分配写版本。
    if (code == StatusCode::kOK && payload->isReadLock()) {
      ++readLockCount;
      // Forwarding takes the batch's chain version from its first result, including
      // the fast return when the mutation entries were committed on a previous attempt.
      // 同步沿用指定提交链版本，普通读锁取当前目标版本。
      updateResult.commitChainVer = req.options.isSyncing ? req.options.commitChainVer : target->vChainId.chainVer;
    // 对真正改变块的成功项检查引擎给出的更新版本。
    } else if (code == StatusCode::kOK) {
      // 1. write success.
      // 未指定版本时由本地引擎决定，转发必须携带该值。
      if (payload->updateVer == 0) {
        // 把新版本写回原载荷，后继据此应用同一次更新。
        payload->updateVer = updateResult.updateVer;
      // 指定版本和引擎版本不一致时整批不能继续复制。
      } else if (UNLIKELY(payload->updateVer != updateResult.updateVer)) {
        auto msg = fmt::format("write update version mismatch, req {}, result {}", currentPayload, updateResult);
        XLOG(DFATAL, msg);
        batchHasError = true;
        // 在出错项上保留版本错误供调用方定位。
        updateResult.lengthInfo = makeError(StorageCode::kChunkVersionMismatch, std::move(msg));
      }
      // 只有拿到待写块才能区分占位删除和实际旧数据。
      if (auto chunk = commitCtx.chunk.writing_chunk()) {
        // 位置为零且无内联值表示此次删除没有旧内容。
        if (payload->isRemove() && chunk->raw_meta().pos == 0 && chunk->raw_inline_data().empty()) {
          // Dummy deletion: removing a chunk that no longer exists (already committed
          // in a previous round).  Fix up commitVer to match updateVer so that the
          // fast-return path returns the same commitVer as the original execution.
          // 补齐提交版本以便重放快速返回时仍有完整结果。
          updateResult.commitVer = updateResult.updateVer;
          // 单独计数，不能仅凭占位删除断言整批已执行。
          ++committedDeleteSuccCount;
        // 仅客户端发起的非同步、无条件具名索引删除计入目录清扫。
        } else if (payload->isRemove() && req.options.fromClient && !req.options.isSyncing &&
                   payload->expectedTag.empty() && !payload->maxAccessTimestamp &&
                   isNamedBlobDirIndex(payload->key.chunkId.data())) {
          // Directory sweeps delete named indexes unconditionally. The engine's remove handle
          // retains the actual old payload under the chunk lock until commit consumes it.
          // 先累加候选数量，提交失败不会发布统计。
          ++sweptIndexCount;
          // 趁提交尚未接管旧块时借用其内联记录。
          auto bytes = chunk->raw_inline_data();
          // 空记录没有可解析的对象长度。
          if (!bytes.empty())
            // 从索引值提取对象大小，不能用索引自身的字节数替代。
            sweptIndexBytes += sweptBlobLength({reinterpret_cast<const char *>(bytes.data()), bytes.size()});
        }
      }
    // 引擎报告缺失更新时保留错误并阻止整批持久化。
    } else if (code == StorageCode::kChunkMissingUpdate) {
      // 2. missing update.
      XLOGF(DFATAL, "write missing update and block, req {}, result {}", currentPayload, updateResult);
      batchHasError = true;
    // 非同步更新指定的非零版本不高于本地已提交版本时，引擎返回此码且不生成写块。
    } else if (code == StorageCode::kChunkCommittedUpdate) {
      // 3. committed update, considered as a successful write.
      // 记录明确的已提交证据供批次级判断。
      ++committedUpdateCount;
      // 以请求长度恢复原成功结果。
      updateResult.lengthInfo = payload->length;
      // 应答的两个版本都取请求值，即使本地已提交版本更高。
      updateResult.updateVer = payload->updateVer;
      updateResult.commitVer = payload->updateVer;
      XLOGF(WARN, "write committed update, req {}, result {}", currentPayload, updateResult);
    // 标签条件失败时不能提交同批其他写入。
    } else if (code == StorageCode::kChunkETagMismatch) {
      // 4. etag mismatch.
      XLOGF(WARN, "write etag mismatch, req {}, result {}", currentPayload, updateResult);
      batchHasError = true;
    // 预期标签非空而块不存在时，引擎适配层会把标签冲突转成缺块错误。
    } else if (code == StorageCode::kChunkMetadataNotFound) {
      // 5. chunk not found.
      XLOGF(DBG1, "update to nonexistent chunk, req {}, result {}", currentPayload, updateResult);
      // 仅转发且带预期标签的删除允许把缺失解释为幂等成功。
      if (!req.options.fromClient && payload->isRemove() && !payload->expectedTag.empty()) {
        // Forwarded ETag-conditioned remove on an already-deleted chunk.  The previous execution
        // successfully committed the deletion, so the chunk metadata no longer exists.  The ETag
        // check inside chunk engine sees a non-empty expectedTag against an absent chunk and
        // converts the ETagMismatch into kChunkMetadataNotFound.  This is an idempotent success.
        // 这种缺失能与其他已提交项共同触发快速返回。
        ++committedDeleteFailCount;
        // 用请求长度和版本还原删除成功的响应。
        updateResult.lengthInfo = payload->length;
        updateResult.updateVer = payload->updateVer;
        updateResult.commitVer = payload->updateVer;
      } else {
        // 其他缺块情况保留原错误并中止批次。
        batchHasError = true;
      }
    // 要求目标不存在的操作遇到已有块时不能继续。
    } else if (code == StorageCode::kChunkAlreadyExists) {
      // 6. chunk already exists: the expected losing outcome of a FailIfExists (create-if-absent)
      // update, so it must not be reported as a server fault.
      XLOGF(WARN, "write chunk already exists, req {}, result {}", currentPayload, updateResult);
      batchHasError = true;
    // 非同步更新设置了非零上界时，主次访问时间任一超过对应上界就会中止整批。
    } else if (code == StorageCode::kChunkAccessTimestampMismatch) {
      // 7. access timestamp condition not met: a retryable CAS miss on maxAccessTimestamp.
      XLOGF(WARN, "write access timestamp mismatch, req {}, result {}", currentPayload, updateResult);
      batchHasError = true;
    } else {
      XLOGF(ERR, "write update failed, req {}, result {}", currentPayload, updateResult);
      // 未被识别为幂等成功的其他失败同样阻断持久化。
      batchHasError = true;
    }

    // 包括恢复成功的重放项在内，仅有效结果能设置提交版本。
    if (updateResult.lengthInfo.hasValue()) {
      // 请求未指定新标签且持有块时，沿用引擎生成的标签。
      if (payload->desiredTag.empty() && commitCtx.chunk.chunk()) {
        // 在块仍归提交上下文持有时读取标签视图。
        auto tag = commitCtx.chunk.chunk()->raw_etag();
        // 将标签复制进载荷，保证后继收到相同内容。
        payload->desiredTag.assign(tag.begin(), tag.end());
      }
      // 初始提交版本取本地更新版本，转发后再比对。
      commitCtx.commitIO.commitVer = updateResult.updateVer;
    }
    // 按相同次序串起响应和待提交状态。
    list_concat(updateResultHead, updateResultTail, std::move(updateResult));
    // 转移块持有者，后续按整链持久化。
    list_concat(commitCtxHead, commitCtxTail, std::move(commitCtx));
  }
  // Detect a fully-committed batch: every op returned a committed/idempotent result.
  // committedDeleteFailCount is included in the trigger condition because it is the only counter
  // that indicates a prior committed execution (committedDeleteSuccCount alone is ambiguous: a
  // remove on a non-existent chunk also produces a dummy deletion on the first attempt).
  // 已提交更新或转发的带标签删除遇到缺块可触发重放判定，单靠占位删除和读锁不能跳过复制。
  if (committedUpdateCount + committedDeleteFailCount > 0) {
    // 已提交、幂等删除与读锁必须覆盖所有块才能整体复用结果。
    if (committedUpdateCount + committedDeleteSuccCount + committedDeleteFailCount + readLockCount == chunkIds.size()) {
      recordGuard.succ();
      // 直接交回本地结果链，跳过暂存、转发和提交，退出守卫照常释放块锁和缓冲。
      co_return updateResultHead;
    } else {
      XLOGF(DFATAL,
            "batch update with some committed updates, req {}, result {}, committed {} + {} + {}, read locks {} < {}",
            req,
            serde::toJsonString(updateResultHead),
            committedUpdateCount,
            committedDeleteSuccCount,
            committedDeleteFailCount,
            readLockCount,
            chunkIds.size());
      // 仅部分块已提交时禁止把其余项当成全新批次执行。
      batchHasError = true;
    }
  }
  // 本地结果链在最终提交成功后还要提供长度与校验值。
  auto &updateResult = updateResultHead;
  // 本地更新出错时还没有进入整批持久化。
  if (UNLIKELY(batchHasError)) {
    // 保留具体错误，将其他项标为受同批失败牵连。
    auto aborted = abortByBatch(std::move(updateResult));
    // 优先取首个具体错误，若全是连带中止则退回首项的 kAbortedByBatch。
    recordGuard.reportWithCode(findBatchError(aborted)->code());
    co_return aborted;
  }
  XLOGF(DBG1, "Updated local chunk, target: {}, req: {}, result: {}", target->targetId, req, updateResult);

  // 后续阶段共享同一条提交链及其块所有权。
  auto &commitCtx = commitCtxHead;
  {
    // 先让本地引擎记录待提交状态，再把请求交给后继。
    auto persistResult =
        co_await doPersist(requestCtx, commitCtx, req.options, req.featureFlags, target->storageTarget);
    // 持久化失败时停止转发，直接返回该阶段结果。
    if (UNLIKELY(persistResult.lengthInfo.hasError())) {
      XLOGF(ERR, "persist failed, req {}, result {}", req, persistResult);
      recordGuard.reportWithCode(persistResult.lengthInfo.error().code());
      co_return persistResult;
    }
  }

  // Replication retries and the final metadata commit must be able to proceed independently of disk admission.
  // 释放磁盘调度额度，等待后继期间仍持有本地块锁。
  dispatchPermit = {};

  // 4. forward to successor.
  // 每轮转发可按新路由改选后继，重试沿用已暂存的写块和块锁，本地存储实例一旦更换就退出。
  auto forwardResult = co_await components_.reliableForwarding.forwardWithRetry(requestCtx, req, target, commitCtx);
  // 检查转发返回是否符合整批同成同败的约定。
  XLOGF_IF(DFATAL,
           !list_all_same(forwardResult, [](auto &r) { return r.lengthInfo.hasError(); }),
           "forward results should be all success or all failure: {}",
           forwardResult);

  XLOGF(DBG1,
        "Forwarded update to successor {}, target: {}, req: {}, tag: {}, result: {}",
        // 没有后继时用零标识记录链尾。
        (target->successor ? target->successor->targetInfo.targetId : TargetId{0}),
        target->targetId,
        req,
        req.tag,
        forwardResult);

  // 将每项后继响应和当时的提交参数写入追踪链。
  LIST_FOREACH_ZIP_3(currTrace, *headTrace, forward, forwardResult, commit, commitCtx) {
    // 只复制当前结果，防止追踪节点重复包含后续结果。
    copyExceptNext(currTrace->forwardRes, *forward);
    // 保存后继确认后的提交参数供排查版本差异。
    currTrace->commitIO = commit->commitIO;
  }

  // 对齐本地结果、转发结果和提交上下文逐项检查。
  LIST_FOREACH_ZIP_3(update, updateResult, forward, forwardResult, commit, commitCtx) {
    // 后继成功仍需核对版本和校验值。
    if (forward->lengthInfo) {
      // 读锁没有写版本或数据校验值可比。
      if (commit->isReadLock) {
        // Shared guards do not have a replicated update version or checksum.
        continue;
      // 后继确认版本必须等于本地待提交版本。
      } else if (UNLIKELY(commit->commitIO.commitVer != update->updateVer)) {
        auto msg = fmt::format("commit version mismatch, req: {}, successor {} != local {}",
                               req,
                               commit->commitIO.commitVer,
                               update->updateVer);
        XLOG(DFATAL, msg);
        batchHasError = true;
        // 把版本冲突落在对应转发项上，禁止本地提交。
        forward->lengthInfo = makeError(StorageCode::kChunkVersionMismatch, std::move(msg));
      // 删除时任一方无校验值或正在同步就跳过校验值比较。
      } else if (commit->commitIO.isRemove &&
                 (forward->checksum.type == ChecksumType::NONE || update->checksum.type == ChecksumType::NONE ||
                  commit->commitIO.isSyncing)) {
        // The known issue is that during the delete operation, it is possible for one side to encounter a "chunk not
        // found" situation.
        XLOGF(DBG1,
              "Remove op local checksum {} not equal to checksum {} generated by successor, key: {}, syncing: {}",
              update->checksum,
              forward->checksum,
              commit->commitIO.key,
              commit->commitIO.isSyncing);
      // 其余操作要求本地与后继的数据校验值相等。
      } else if (forward->checksum != update->checksum) {
        auto msg = fmt::format("Local checksum {} not equal to checksum {} generated by successor, key: {}",
                               update->checksum,
                               forward->checksum,
                               commit->commitIO.key);
        // 故障注入时跳过真实告警，仍保留下面的失败结果。
        if (!requestCtx.debugFlags.faultInjectionEnabled()) {
          // 从对应提交键提取链号和块号，避免把非首项错误归到首项。
          const auto eventChainId = commit->commitIO.key.vChainId.chainId;
          const auto eventChunkId = commit->commitIO.key.chunkId;
          // 事件以本机值为期望、后继值为实际。
          const auto expectedChecksum = update->checksum;
          const auto actualChecksum = forward->checksum;
          // 上报副本校验冲突并抑制同一故障的重复致命事件。
          auto suppressFatalEvent = ImportantEvent::reportAndSuppressFatalNoexcept(
              ImportantEvent::Type::WriteChecksumMismatch,
              "replica_forward",
              [&](ImportantEvent &event) {
                event.addField("operation", "write_replication")
                    .addField("target_id", fmt::format("{}", target->targetId))
                    .addField("chain_id", eventChainId.toUnderType())
                    .addField("disk_index", target->diskIndex)
                    .addField("target_path", target->path.string())
                    .addField("chunk_id", fmt::format("{}", eventChunkId))
                    .addField("expected_checksum", fmt::format("{}", expectedChecksum))
                    .addField("actual_checksum", fmt::format("{}", actualChecksum))
                    .addMetricTag(monitor::TagKey::kTag, "write_replication");
              });
          XLOG(DFATAL, msg);
        }
        // 无论是否注入，校验冲突都阻止整批提交。
        batchHasError = true;
        // 使用客户端可识别的校验不符码返回冲突。
        forward->lengthInfo = makeError(StorageClientCode::kChecksumMismatch, std::move(msg));
      }
    // 没有后继表示到达链尾，本地可以进入提交。
    } else if (forward->lengthInfo.error().code() == StorageCode::kNoSuccessorTarget) {
      // 将链尾标记转换为零长度成功，最终长度从更新结果恢复。
      forward->lengthInfo = 0;
    } else {
      // 其他转发失败保留原错误并中止本批。
      batchHasError = true;
    }
  }
  // 失败时本地已经完成持久化，需要按具体原因决定是否丢弃。
  if (UNLIKELY(batchHasError)) {
    XLOGF(ERR, "forward failed, req {}, result {}", req, forwardResult);
    // 把转发链中仍显示成功的项也标成批次中止。
    auto aborted = abortByBatch(std::move(forwardResult));
    // 提取导致中止的错误码选择清理策略。
    const auto code = findBatchError(aborted)->code();
    // 仅访问时间冲突或空间不足触发显式丢弃，转发超时本身不会在这里撤销暂存。
    if (ReliableForwarding::shouldDiscardWrites(code)) {
      // 丢弃作业借用原提交链，由引擎接收其中的待写块。
      UpdateJob discard(requestCtx, commitCtx, req.options, target->storageTarget, UpdateJob::MetadataOp::Discard);
      // 向工作队列交出作业地址，协程保留对象直到通知。
      co_await updateWorker_.enqueue(&discard);
      // 等引擎丢弃完成后才能检查清理错误并释放块锁。
      co_await discard.complete();
      // 清理失败时以清理错误覆盖原转发失败。
      if (const auto &result = discard.result().lengthInfo; UNLIKELY(!result)) {
        // 检查丢弃时的元数据错误是否需要整盘下线。
        offlineDiskOnWriteError(target->storageTarget,
                                result.error(),
                                "discard",
                                UpdateChecksumMismatchSource::Unknown);
        recordGuard.reportWithCode(result.error().code());
        // 给整批返回相同的丢弃失败。
        co_return list_make_error(req.payload, makeError(result.error()));
      }
    }
    recordGuard.reportWithCode(code);
    // 无需丢弃或丢弃成功时返回原转发失败链。
    co_return aborted;
  }

  // 5. commit.
  // 后继确认或到达链尾后才把本地待写块交给引擎提交。
  auto commitResult = co_await doCommit(requestCtx, commitCtx, req.options, req.featureFlags, target->storageTarget);
  // 提交结果也应满足批内一致的成功或失败状态。
  XLOGF_IF(DFATAL,
           !list_all_same(commitResult, [](auto &r) { return r.lengthInfo.hasError(); }),
           "commit results should be all success or all failure: {}",
           commitResult);

  // The engine commits this batch atomically.
  // 只有本地提交成功才发布此前暂存的清扫统计。
  if (sweptIndexCount && commitResult.lengthInfo) {
    // 清扫数量按索引个数计算。
    sweptBlobs.addSample(sweptIndexCount);
    // 字节数取自旧索引中的对象长度。
    sweptBlobBytes.addSample(sweptIndexBytes);
  }

  // 按请求顺序把更新阶段的数据结果合并到提交结果。
  LIST_FOREACH_ZIP(commitItem, commitResult, updateItem, updateResult) {
    // 成功时保留提交生成的版本和标签。
    if (LIKELY(bool(commitItem->lengthInfo))) {
      // 1. commit success.
      // 用真实更新长度替换元数据提交的占位长度。
      commitItem->lengthInfo = updateItem->lengthInfo;
      // 返回本地数据阶段生成的校验值。
      commitItem->checksum = updateItem->checksum;
    } else {
      // 2. commit fail.
      // 失败项保留提交错误，留待批次统一收尾。
      batchHasError = true;
    }
  }
  // 任一提交失败都不能返回部分成功。
  if (batchHasError) {
    XLOGF(ERR, "write commit failed, req {}, result {}", req, commitResult);
    // 仅改写响应状态，此处没有对后继执行回滚。
    auto aborted = abortByBatch(std::move(commitResult));
    recordGuard.reportWithCode(findBatchError(aborted)->code());
    co_return aborted;
  }

  XLOGF(DBG1,
        "Committed local chunk, target: {}, req: {}, tag: {}, result: {}",
        target->targetId,
        req,
        req.tag,
        commitResult);
  // 成功时按原顺序补齐各项最终追踪记录。
  LIST_FOREACH_ZIP(currTrace, *headTrace, commitItem, commitResult) {
    // 每条记录只保存本项的最终提交结果。
    copyExceptNext(currTrace->commitRes, *commitItem);
  }

  recordGuard.succ();
  // 返回完整结果链，作用域守卫依次清理资源并解锁。
  co_return commitResult;
}

// 为单个更新选择数据来源，等待本地作业并返回尚待整批判定的结果。
CoTask<IOResult> StorageOperator::doUpdate(ServiceRequestContext &requestCtx,
                                           UpdateIO &updateIO,
                                           CommitContext &commitCtx,
                                           const UpdateOptions &updateOptions,
                                           uint32_t featureFlags,
                                           const std::shared_ptr<StorageTarget> &target,
                                           const net::TransportPtr &tr,
                                           net::RDMABuf rdmaBuf,
                                           std::span<const SourceChunk> sourceChunks,
                                           bool rdmaDataReady /* = false */) {
  auto recordGuard = storageDoUpdateRecoder.record();
  // 读锁条件已由外层验证，无需向引擎提交写作业。
  if (updateIO.isReadLock()) {
    recordGuard.succ();
    IOResult result;
    // 用零长度成功保留读锁在结果链中的位置。
    result.lengthInfo = 0;
    co_return result;
  }
  // 作业复制单项参数并借用提交上下文，在协程帧内等到工作线程完成。
  UpdateJob job(requestCtx, updateIO, commitCtx, updateOptions, target);

  // 有内联数据或长度为零时无需从发送端取数。
  if (!updateIO.inlinebuf.data.empty() || updateIO.length == 0) {
    // 内联大小必须与声明一致，否则引擎按声明访问可能越界。
    if (updateIO.inlinebuf.data.size() != updateIO.length) {
      auto msg = fmt::format("[BUG] Inline buffer size {} not equal to update size {}, io: {}",
                             updateIO.inlinebuf.data.size(),
                             updateIO.length,
                             updateIO);
      XLOG(DFATAL, msg);
      recordGuard.reportWithCode(StorageClientCode::kFoundBug);
      co_return makeError(StorageClientCode::kFoundBug, std::move(msg));
    }
    // 作业只借用请求字节，外层在完成通知前保留载荷。
    job.state().data = updateIO.inlinebuf.data.data();
  // 非空非内联的写必须有可供取数和转发的注册内存。
  } else if (updateIO.isWrite()) {
    // 内部请求可能没有传输对象，先安全取得套接字。
    auto ibSocket = tr ? tr->ibSocket() : nullptr;
    // 此路径即使批量取数已完成也要求有效的远程访问连接。
    if (UNLIKELY(ibSocket == nullptr)) {
      auto msg = fmt::format("update no RDMA socket, io: {}", updateIO);
      XLOG(ERR, msg);
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, std::move(msg));
    }

    // 缺少预分配切片就无法给引擎提供数据地址。
    if (UNLIKELY(!rdmaBuf.valid())) {
      auto msg = fmt::format("write rdma buffer not valid, req {}", updateIO);
      XLOG(ERR, msg);
      recordGuard.reportWithCode(RPCCode::kRDMANoBuf);
      co_return makeError(RPCCode::kRDMANoBuf, std::move(msg));
    }
    // 工作线程使用本地地址读取写入内容。
    job.state().data = rdmaBuf.ptr();
    // 保存同一块内存的远程描述符，供后继从本机拉取。
    commitCtx.remoteBuf = rdmaBuf.toRemoteBuf();

    // 复制请求的数据来自源块列表，优先于普通远程取数。
    if (!sourceChunks.empty()) {
      // 远程读取器按源顺序填充切片，核对版本、给短读补零并合并校验值。
      auto result = co_await components_.remoteReader.read(rdmaBuf, sourceChunks, requestCtx);
      // 源读取失败时不把不完整的数据交给本地引擎。
      if (!result) {
        XLOGF(ERR,
              "failed to read remote chunks, req {}, remote chunks [{}], error {}",
              updateIO,
              fmt::join(sourceChunks.begin(), sourceChunks.end(), ", "),
              result.error());
        recordGuard.reportWithCode(result.error().code());
        CO_RETURN_ERROR(result);
      }
      // 原请求携带合成校验值供后继验证。
      updateIO.checksum = *result;
      // 作业构造时已复制载荷，本地副本也要同步校验值。
      job.updateIO().checksum = *result;
    // 既未批量取回又未禁止传输时，单项自行读取发送端数据。
    } else if (!rdmaDataReady && !BITFLAGS_CONTAIN(featureFlags, FeatureFlags::BYPASS_RDMAXMIT)) {
      // rdmaDataReady means the data was already fetched via a batched RDMA read before doUpdate.
      // 使用当前连接创建单项远程读。
      auto readBatch = ibSocket->rdmaReadBatch();
      // 把接收切片移入传输批，外层分配仍保留底层池块。
      auto batchAddResult = readBatch.add(updateIO.rdmabuf, std::move(rdmaBuf));
      // 描述符不匹配时返回组批错误，尚未发起网卡操作。
      if (UNLIKELY(!batchAddResult)) {
        XLOGF(ERR, "write add to batch failed, req {}, error {}", updateIO, batchAddResult.error());
        recordGuard.reportWithCode(batchAddResult.error().code());
        co_return makeError(batchAddResult.error());
      }

      // 单项取数与批量取数共享设备读额度。
      auto rdmaSemaphoreIter = concurrentRdmaReadSemaphore_.find(ibSocket->device()->id());
      // 设备未登记时不能启动受控传输。
      if (rdmaSemaphoreIter == concurrentRdmaReadSemaphore_.end()) {
        auto msg = fmt::format("Cannot find RDMA operation semaphore for IB device #{} {}",
                               ibSocket->device()->id(),
                               ibSocket->device()->name());
        XLOG(CRITICAL, msg);
        recordGuard.reportWithCode(RPCCode::kIBDeviceNotFound);
        co_return makeError(RPCCode::kIBDeviceNotFound, std::move(msg));
      }

      auto ibdevTagSet = monitor::instanceTagSet(ibSocket->device()->name());
      auto waitSemRecordGuard = storageWriteWaitSemRecoder.record(ibdevTagSet);
      // 传输结束或提前返回时由守卫归还名额。
      SemaphoreGuard guard(rdmaSemaphoreIter->second);
      // 等待当前设备的远程读槽位。
      co_await guard.coWait();

      // 拿到名额后才发现请求过期就不再访问对端内存。
      if (UNLIKELY(requestCtx.callContext && requestCtx.callContext->isExpired())) {
        waitSemRecordGuard.reportWithCode(RPCCode::kRequestExpired);
        recordGuard.reportWithCode(RPCCode::kRequestExpired);
        co_return makeError(RPCCode::kRequestExpired, "write request expired before RDMA read");
      }
      waitSemRecordGuard.report(true);

      auto waitPostRecordGuard = storageWriteWaitPostRecoder.record(ibdevTagSet);
      // 单项路径使用默认提交参数并等待读取完成。
      auto postResult = co_await readBatch.post();
      // 取数失败直接传播，避免使用未填满的本地缓冲。
      if (UNLIKELY(!postResult)) {
        XLOGF(ERR, "write post RDMA failed, req {}, error {}", updateIO, postResult.error());
        recordGuard.reportWithCode(postResult.error().code());
        waitPostRecordGuard.reportWithCode(postResult.error().code());
        co_return makeError(std::move(postResult.error()));
      } else {
        waitPostRecordGuard.report(true);
      }
    }
  }

  // 旁路磁盘仅模拟作业完成，未交给引擎写入。
  if (BITFLAGS_CONTAIN(featureFlags, FeatureFlags::BYPASS_DISKIO)) {
    // 以声明长度填充结果并发出作业完成通知。
    job.setResult(updateIO.length);
  } else {
    // 工作队列借用作业地址，线程再调用目标的块更新接口。
    co_await updateWorker_.enqueue(&job);
    // 等待目标用引擎结果唤醒作业，此时还没有整批提交。
    co_await job.complete();
  }
  // 长度有值表示单项本地阶段成功，包括零长度。
  if (LIKELY(bool(job.result().lengthInfo))) {
    recordGuard.succ();
  } else {
    // 从作业结果提取底层错误以记录失败阶段。
    auto code = job.result().lengthInfo.error().code();
    recordGuard.reportWithCode(code);
    // 区分读旧数据损坏与传入数据校验失败，只有前者属于本地盘故障。
    offlineDiskOnWriteError(target,
                            job.result().lengthInfo.error(),
                            "update",
                            // 注入时隐藏校验冲突来源，避免按旧数据损坏下线磁盘。
                            requestCtx.debugFlags.faultInjectionEnabled() ? UpdateChecksumMismatchSource::Unknown
                                                                          : job.state().checksumMismatchSource);
  }
  // promptly drop any (now stale) hot chunk cache entry of this chunk. correctness does not
  // depend on this: cache lookups compare the raw chunk pointer, which changes on every update.
  {
    auto guard = storageUpdateCleanupRecorder.record(cacheInvalidateTag);
    // 走到作业收尾的项无论成败都使对应热块缓存失效。
    components_.hotChunkCache.invalidate(HotChunkCache::makeKey(updateIO.key.vChainId.chainId, updateIO.key.chunkId));
    guard.succ();
  }
  // 把结果移交父协程分类，待写块仍由提交上下文持有。
  co_return std::move(job.result());
}

// 将非读锁项的待写状态交给引擎持久化，保留块所有权用于后续转发。
CoTask<IOResult> StorageOperator::doPersist(ServiceRequestContext &requestCtx,
                                            CommitContext &commitCtx,
                                            const UpdateOptions &updateOptions,
                                            uint32_t featureFlags,
                                            const std::shared_ptr<StorageTarget> &target) {
  auto recordGuard = storageDoPersistRecoder.record();
  // 显式选择持久化操作，避免进入默认的最终提交。
  UpdateJob job(requestCtx, commitCtx, updateOptions, target, UpdateJob::MetadataOp::Persist);
  // 旁路磁盘时按提交链形状构造模拟结果。
  if (BITFLAGS_CONTAIN(featureFlags, FeatureFlags::BYPASS_DISKIO)) {
    IOResult *tail = nullptr;
    // 每个提交上下文都保留对应位置，包括读锁。
    LIST_FOREACH(item, commitCtx) {
      IOResult r{};
      // 元数据阶段以零长度表示成功。
      r.lengthInfo = 0;
      // 按原序接入模拟持久化结果链。
      list_concat(job.result(), tail, std::move(r));
    }
    // 通过作业接口标记模拟阶段完成。
    job.setResult(0);
  } else {
    // 向元数据队列提交借用待写块的作业。
    co_await updateWorker_.enqueue(&job);
    // 同盘写库批次填好各作业的结果链后逐个唤醒，成功和失败都会通知，写库是否同步取决于配置。
    co_await job.complete();
  }
  // 按批内一致的结果检查首项是否成功。
  if (LIKELY(bool(job.result().lengthInfo))) {
    recordGuard.succ();
  } else {
    auto code = job.result().lengthInfo.error().code();
    recordGuard.reportWithCode(code);
    // 评估持久化错误是否属于需下线的本地存储故障。
    offlineDiskOnWriteError(target, job.result().lengthInfo.error(), "persist", UpdateChecksumMismatchSource::Unknown);
  }
  // 返回本阶段结果，由上层决定能否发往后继。
  co_return job.result();
}

// 在复制确认之后完成本地版本提交并取得逐项元数据。
CoTask<IOResult> StorageOperator::doCommit(ServiceRequestContext &requestCtx,
                                           CommitContext &commitCtx,
                                           const UpdateOptions &updateOptions,
                                           uint32_t featureFlags,
                                           const std::shared_ptr<StorageTarget> &target) {
  auto recordGuard = storageDoCommitRecoder.record();
  // 使用默认提交操作，非读锁项的待写块会交给引擎接管。
  UpdateJob job(requestCtx, commitCtx, updateOptions, target);
  // 跳过磁盘时只构造响应，不发生实际版本发布。
  if (BITFLAGS_CONTAIN(featureFlags, FeatureFlags::BYPASS_DISKIO)) {
    IOResult *tail = nullptr;
    // 按提交链逐项还原模拟提交结果。
    LIST_FOREACH(item, commitCtx) {
      IOResult r{};
      // 长度先置零，成功后由外层恢复数据阶段的长度。
      r.lengthInfo = 0;
      // 回显当前块已确认的提交版本。
      r.commitVer = item->commitIO.commitVer;
      // 同时保留后继或链尾选定的链版本。
      r.commitChainVer = item->commitIO.commitChainVer;
      // 用明确的模拟标签区分真实引擎生成的标签。
      r.etag = "BYPASSED";
      // 追加结果以保持与更新链相同的下标。
      list_concat(job.result(), tail, std::move(r));
    }
    // 完成模拟作业，不等待工作线程。
    job.setResult(0);
  } else {
    // 提交作业进入元数据批处理队列，入队并不表示提交完成。
    co_await updateWorker_.enqueue(&job);
    // 提交会把写块移交给引擎，唤醒后即使提交失败也不能再拿原写块重试。
    co_await job.complete();
  }
  // 首项状态用于记录整批提交是否成功。
  if (LIKELY(bool(job.result().lengthInfo))) {
    recordGuard.succ();
  } else {
    auto code = job.result().lengthInfo.error().code();
    recordGuard.reportWithCode(code);
    // 提交阶段的存储故障同样按目标所属盘处理。
    offlineDiskOnWriteError(target, job.result().lengthInfo.error(), "commit", UpdateChecksumMismatchSource::Unknown);
  }
  // 交回版本、标签等提交信息，外层再合并数据长度和校验值。
  co_return job.result();
}

// 根据更新阶段、错误码和校验来源决定是否下线同盘目标。
void StorageOperator::offlineDiskOnWriteError(const std::shared_ptr<StorageTarget> &target,
                                              const Status &error,
                                              std::string_view phase,
                                              UpdateChecksumMismatchSource checksumMismatchSource) {
  const auto code = error.code();
  // 只有明确来自读取已存数据的校验错误才归因本地介质。
  const bool storedDataChecksumMismatch =
      code == StorageCode::kChecksumMismatch && checksumMismatchSource == UpdateChecksumMismatchSource::StoredDataRead;
  // 元数据读取失败按数据库故障告警。
  const bool metadataReadFailure = code == StorageCode::kChunkMetadataGetError;
  // 写入元数据失败与数据区写失败分开归类。
  const bool metadataWriteFailure = code == StorageCode::kChunkMetadataSetError;
  // 更新也可能在读取旧内容时失败。
  const bool diskReadFailure = code == StorageCode::kChunkReadFailed;
  // 单独识别写数据区失败。
  const bool diskWriteFailure = code == StorageCode::kChunkWriteFailed;
  // 排除条件冲突、传入数据校验错误和其他非磁盘故障。
  if (!metadataReadFailure && !metadataWriteFailure && !diskReadFailure && !diskWriteFailure &&
      !storedDataChecksumMismatch) {
    return;
  }

  // 从目标路径取父目录，将影响范围扩展到该盘。
  auto path = target->path().parent_path();
  // 已存数据校验不符使用专门的下线原因。
  if (storedDataChecksumMismatch) {
    XLOGF(CRITICAL, "offline disk {} because update read checksum mismatch: {}", path, error);
    // 下线该路径下的目标后跳过通用读写事件。
    components_.targetMap.offlineTargets(path, "read_checksum_mismatch");
    return;
  }
  // 元数据读写合并到数据库事件，数据区读写分别分类。
  auto eventType = metadataReadFailure || metadataWriteFailure ? ImportantEvent::Type::RocksDBFailure
                   : diskReadFailure                           ? ImportantEvent::Type::DiskReadFailure
                                                               : ImportantEvent::Type::DiskWriteFailure;
  // 在事件内进一步指出是元数据操作还是写过程中的数据读写。
  auto operation = metadataReadFailure    ? "metadata_read"
                   : metadataWriteFailure ? "metadata_write"
                   : diskReadFailure      ? "read_for_write"
                                          : "write";
  // 在变更目标状态前记录阶段、目标、磁盘和原始错误。
  ImportantEvent::reportNoexcept(eventType, "storage_operator", [&](ImportantEvent &event) {
    event.addField("operation", operation)
        .addField("phase", std::string(phase))
        .addField("target_id", fmt::format("{}", target->targetId()))
        .addField("chain_id", target->chainId().toUnderType())
        .addField("disk_index", target->diskIndex())
        .addField("disk_path", path.string())
        .addField("target_path", target->path().string())
        .addField("status_code", static_cast<int64_t>(code))
        .addField("error", fmt::format("{}", error))
        .addMetricTag(monitor::TagKey::kTag, operation);
  });
  XLOGF(CRITICAL, "offline disk {} because of {} error: {}", path, phase, error);
  // 对同盘目标统一标记数据库故障或普通磁盘故障。
  components_.targetMap.offlineTargets(path,
                                       metadataReadFailure || metadataWriteFailure ? "rocksdb_failure" : "disk_error");
}

// 在请求指定的链版本上读取一页块键及其元数据。
Result<std::vector<std::pair<ChunkId, ChunkMetadata>>> StorageOperator::doQuery(ServiceRequestContext &requestCtx,
                                                                                const VersionedChainId &vChainId,
                                                                                const ChunkIdRange &chunkIdRange) {
  auto recordGuard = storageDoQueryRecoder.record();
  // get target for chunk query from client.
  // 每页重新选取目标，分页期间的路由变化可能导致下一页失败。
  auto targetResult = components_.targetMap.getByChainId(vChainId);
  // 查找失败时不进入底层范围查询。
  if (UNLIKELY(targetResult.hasError())) {
    recordGuard.reportWithCode(targetResult.error().code());
    RETURN_ERROR(targetResult);
  }
  // 持有目标快照引用直至本页读取完成。
  auto &target = *targetResult;

  // 按目标前缀查询当前范围，注入可模拟元数据读取失败。
  auto queryResult = FAULT_INJECTION_POINT(requestCtx.debugFlags.injectServerError(),
                                           makeError(StorageCode::kChunkMetadataGetError),
                                           target->storageTarget->queryChunks(chunkIdRange));

  // 空页也是有效结果，计数取实际返回项数。
  if (LIKELY(bool(queryResult))) {
    storageNumChunksInQueryRes.addSample(queryResult->size());
    recordGuard.succ();
  } else {
    // 查询失败单独记录底层错误码。
    recordGuard.reportWithCode(queryResult.error().code());
  }

  // 由上层区分空页、满页和查询错误。
  return queryResult;
}

// returns number of processed chunks on success
// 分页执行逐块回调，额外探测一项判断范围内是否还有数据。
CoTryTask<uint32_t> StorageOperator::processQueryResults(ServiceRequestContext &requestCtx,
                                                         const VersionedChainId &vChainId,
                                                         const ChunkIdRange &chunkIdRange,
                                                         ChunkMetadataProcessor processor,
                                                         bool &moreChunksInRange) {
  // 范围删除将零上限视为最多处理 UINT32_MAX 减一项，余下一项留给续页探测。
  const uint32_t numChunksToProcess = chunkIdRange.maxNumChunkIdsToProcess
                                          ? std::min(chunkIdRange.maxNumChunkIdsToProcess, UINT32_MAX - 1)
                                          : (UINT32_MAX - 1);
  // 固定单页上限，避免一次查询加载过多元数据。
  const uint32_t maxNumResultsPerQuery = config_.max_num_results_per_query();
  // 复制原范围边界，推进游标时不改调用者请求。
  ChunkIdRange currentRange = {chunkIdRange.begin, chunkIdRange.end, 0};
  // 计数跨页累计并包含可能的额外探测项。
  uint32_t numQueryResults = 0;
  // 共用退出路径保留查询或回调首次失败的状态。
  Status status(StatusCode::kOK);

  // 逐页读取，遇到短页、额外一项或错误时结束。
  while (true) {
    // 最多再取剩余额度加一项，同时服从单页上限。
    currentRange.maxNumChunkIdsToProcess = std::min(numChunksToProcess - numQueryResults + 1, maxNumResultsPerQuery);

    // 用本轮缩小后的范围执行查询。
    auto queryResult = doQuery(requestCtx, vChainId, currentRange);

    // 当前页失败就停止，已完成回调的副作用不会撤销。
    if (UNLIKELY(queryResult.hasError())) {
      status = queryResult.error();
      goto exit;
    }

    // 按引擎返回的顺序串行消费本页元数据。
    for (const auto &[chunkId, metadata] : *queryResult) {
      // 超过业务额度的那一项仅用于判定是否还有下一页。
      if (numQueryResults < numChunksToProcess) {
        // 等当前回调结束后才推进计数，页内容在等待时仍有效。
        auto result = co_await processor(chunkId, metadata);

        // 回调失败时本项不计入完成数，也不再处理后续块。
        if (UNLIKELY(result.hasError())) {
          status = result.error();
          goto exit;
        }
      }

      // 已处理项及额外探测项均计入查询数。
      numQueryResults++;

      // 看到第一项超额记录即可确定还有数据。
      if (numQueryResults >= numChunksToProcess + 1) {
        XLOGF(DBG5,
              "Enough chunks in range found, number of results: {}/{}, current range: {}",
              numQueryResults,
              numChunksToProcess,
              currentRange);
        goto exit;
      }
    }

    // 短页表示范围已耗尽，不必再查下一页。
    if (queryResult->size() < currentRange.maxNumChunkIdsToProcess) {
      XLOGF(DBG5,
            "No more chunk in range, number of results: {}/{}, current range: {}",
            numQueryResults,
            numChunksToProcess,
            currentRange);
      goto exit;
    } else {
      // there could be more chunks in the range, update range for next query
      // 满页取最后一个返回键作为下一页的排除边界。
      const auto &[chunkId, _] = *(queryResult->crbegin());
      // 有序编码向前推进下界，旧编码收缩上界，避免重复上一页末项。
      currentRange.advancePast(chunkId);
    }
  }

exit:
  // 任一阶段失败都返回原错误，不把部分计数当完整结果。
  if (status.code() != StatusCode::kOK) {
    XLOGF(ERR,
          "Failed to process chunk metadata in range: {}, error {}, {} chunks processed before failure",
          chunkIdRange,
          status,
          numQueryResults);
    co_return makeError(status);
  }

  // 仅实际看到超额项才设置还有更多的输出标志。
  moreChunksInRange = numQueryResults > numChunksToProcess;

  XLOGF(DBG3,
        "Processed metadata of {} chunks in range: {}, more chunks: {}",
        numQueryResults,
        chunkIdRange,
        moreChunksInRange);
  // 对外返回处理数，扣除只用于探测的额外项。
  co_return std::min(numQueryResults, numChunksToProcess);
}

// 把单块长度调整转换为可靠更新，复用链式复制与提交。
CoTask<IOResult> StorageOperator::doTruncate(ServiceRequestContext &requestCtx,
                                             const TruncateChunkOp &op,
                                             flat::UserInfo userInfo,
                                             uint32_t featureFlags) {
  auto recordGuard = storageDoTruncateRecoder.record();
  // 从块起点描述新长度，不附带写数据或预设更新版本。
  UpdateIO updateIO{0 /*offset*/,
                    op.chunkLen,
                    op.chunkSize,
                    GlobalKey{op.vChainId, op.chunkId},
                    {} /*rdmabuf*/,
                    ChunkVer(0) /*updateVer*/,
                    // 只允许增长时选择扩展，否则允许截短。
                    op.onlyExtendChunk ? UpdateType::EXTEND : UpdateType::TRUNCATE,
                    ChecksumInfo{ChecksumType::NONE, 0}};
  // 沿用本项通道和重试次数，使重发仍能匹配原操作。
  UpdateReq updateReq{updateIO, {}, op.tag, op.retryCount, userInfo, featureFlags};
  // 以客户端语义执行，后续要求链头且受只读开关约束。
  updateReq.options.fromClient = true;

  // get target for truncate from client.
  // 按操作声明的链版本定位目标。
  auto targetResult = components_.targetMap.getByChainId(op.vChainId);
  // 将路由失败写入本项，外层还能继续处理后续块。
  if (UNLIKELY(!targetResult)) {
    IOResult rsp;
    rsp.lengthInfo = makeError(std::move(targetResult.error()));
    recordGuard.reportWithCode(rsp.lengthInfo.error().code());
    co_return rsp;
  }
  auto target = std::move(*targetResult);
  // 按链头策略决定是否使用可靠更新的通道缓存。
  applyHeadDeduplicationPolicy(updateReq, *target);

  // 长度调整无需从客户端取数据，因此不传网络连接。
  auto updateRes = co_await components_.reliableUpdate.update(requestCtx, updateReq, nullptr /*ibSocket*/, target);

  XLOGF_IF(ERR,
           updateRes.lengthInfo.hasError(),
           "Failed to truncate chunk {} on {}, tag: {}, result: {}",
           updateIO.key.chunkId,
           updateIO.key.vChainId.chainId,
           updateReq.tag,
           updateRes);
  XLOGF_IF(INFO,
           !updateRes.lengthInfo.hasError(),
           "Truncated chunk {} on {}, tag: {}, result: {}",
           updateIO.key.chunkId,
           updateIO.key.vChainId.chainId,
           updateReq.tag,
           updateRes);

  // 依据单项长度状态记录截断是否成功，零长度也有效。
  if (LIKELY(bool(updateRes.lengthInfo))) {
    recordGuard.succ();
  } else {
    recordGuard.reportWithCode(updateRes.lengthInfo.error().code());
  }
  // 把实际提交结果或失败原样交回批量入口。
  co_return updateRes;
}

// 将已选中的单个块转换为带删除条件的链式更新。
CoTask<IOResult> StorageOperator::doRemove(ServiceRequestContext &requestCtx,
                                           const RemoveChunksOp &op,
                                           flat::UserInfo userInfo,
                                           uint32_t featureFlags) {
  auto recordGuard = storageDoRemoveRecoder.record();
  // this method requires that the chunk id range specifies one chunk
  // 外层回调以相同起止键表示已选定一个块。
  assert(op.chunkIdRange.begin == op.chunkIdRange.end);
  // 删除只需要目标键，不传入内容、容量或指定版本。
  UpdateIO updateIO{0 /*offset*/,
                    0 /*length*/,
                    0 /*chunkSize*/,
                    GlobalKey{op.vChainId, op.chunkIdRange.begin},
                    {} /*rdmabuf*/,
                    ChunkVer(0) /*updateVer*/,
                    UpdateType::REMOVE,
                    ChecksumInfo{ChecksumType::NONE, 0}};
  // 保留原操作的来源等标志供更新检查。
  updateIO.flags = op.flags;
  // 让引擎在实际删除时核对预期标签。
  updateIO.expectedTag = op.expectedTag;
  // 沿用调用方给出的访问时间上界，零表示不检查，扫描到的元数据不会自动成为删除条件。
  updateIO.maxAccessTimestamp = op.maxAccessTimestamp;
  // 复制当前通道序号，下一块会使用递增后的序号。
  UpdateReq updateReq{updateIO, {}, op.tag, op.retryCount, userInfo, featureFlags};
  // 客户端删除同样需要通过链头和只读检查。
  updateReq.options.fromClient = true;

  // get target for remove from client.
  // 每次删除按请求版本重新查目标，不能沿用扫描时的裸引用。
  auto targetResult = components_.targetMap.getByChainId(op.vChainId);

  // 查找失败由范围回调决定是否停止。
  if (UNLIKELY(!targetResult)) {
    IOResult rsp;
    rsp.lengthInfo = makeError(std::move(targetResult.error()));
    recordGuard.reportWithCode(rsp.lengthInfo.error().code());
    co_return rsp;
  }
  auto target = std::move(*targetResult);
  // 有通道时按链头配置决定去重行为。
  applyHeadDeduplicationPolicy(updateReq, *target);

  IOResult updateRes;

  // 零通道没有可用于重放检查的序号。
  if (op.tag.channel.id == ChannelId{0}) {
    // 无通道也要走块锁、复制和提交流程。
    updateRes = co_await handleUpdate(requestCtx, updateReq, nullptr /*ibSocket*/, target);
  } else {
    // 有通道则先由可靠更新层判断是否已有成功结果。
    updateRes = co_await components_.reliableUpdate.update(requestCtx, updateReq, nullptr /*ibSocket*/, target);
  }

  XLOGF_IF(ERR,
           updateRes.lengthInfo.hasError(),
           "Failed to remove chunk {} on {}, tag: {}, result: {}",
           updateIO.key.chunkId,
           updateIO.key.vChainId.chainId,
           updateReq.tag,
           updateRes);
  XLOGF_IF(INFO,
           !updateRes.lengthInfo.hasError(),
           "Removed chunk {} on {}, tag: {}, result: {}",
           updateIO.key.chunkId,
           updateIO.key.vChainId.chainId,
           updateReq.tag,
           updateRes);

  // 删除成功可以返回零长度，不能按字节数判断。
  if (LIKELY(bool(updateRes.lengthInfo))) {
    recordGuard.succ();
  } else {
    recordGuard.reportWithCode(updateRes.lengthInfo.error().code());
  }
  // 返回单块结果，缺失是否可忽略由范围层解释。
  co_return updateRes;
}

// 按链合并范围查询，分别返回最大块号、对应长度和范围统计。
CoTryTask<QueryLastChunkRsp> StorageOperator::queryLastChunk(ServiceRequestContext &requestCtx,
                                                             const QueryLastChunkReq &req) {
  XLOGF(DBG3, "Query request {} with {} ops", fmt::ptr(&req), req.payloads.size());

  QueryLastChunkRsp rsp;
  // 固定每个请求项的响应位置，允许乱序处理不同链。
  rsp.results.resize(req.payloads.size());

  // 以带版本链号映射到范围数组及平行的原请求下标数组。
  robin_hood::unordered_map<VersionedChainId, std::pair<std::vector<ChunkIdRange>, std::vector<size_t>>>
      chunkIdRangesMap;

  // 保留原始下标并检查各范围支持的编码。
  for (auto [idx, payload] : folly::enumerate(req.payloads)) {
    const auto &range = payload.chunkIdRange;
    // 有序编码的非空范围仅允许单块边界，多块列举需用列举接口。
    if (range.begin.isOrdered() && range.begin < range.end && range.end != range.begin.rangeEndForCurrentChunk()) {
      rsp.results[idx].statusCode =
          makeError(StatusCode::kInvalidArg, "queryLastChunk does not support ordered chunk ID ranges; use listChunks");
      // 不把不支持的项加入查询组，其他范围仍可执行。
      continue;
    }
    // 同一链版本的范围共享一次目标查找。
    auto &pair = chunkIdRangesMap[payload.vChainId];
    // 复制范围以保留原请求计数上限。
    auto chunkIdRange = payload.chunkIdRange;
    // 原上限为零时只探测是否存在块，达到 UINT32_MAX 时不能再加一。
    if (chunkIdRange.maxNumChunkIdsToProcess < UINT32_MAX) {
      // 额外一项用于识别是否还有块，不纳入长度汇总。
      ++chunkIdRange.maxNumChunkIdsToProcess;
    }
    // 将放宽后的范围和原下标按同一顺序追加。
    pair.first.push_back(chunkIdRange);
    // 记录当前范围最终应写入的响应槽。
    pair.second.push_back(idx);
  }

  // 按链版本逐组执行底层查询。
  for (auto &[vChainId, pair] : chunkIdRangesMap) {
    auto &[ranges, indices] = pair;

    // 为整组定位提供元数据的存储目标。
    auto targetResult = components_.targetMap.getByChainId(vChainId);
    // 目标查找错误会直接结束整个请求。
    CO_RETURN_ON_ERROR(targetResult);
    auto target = std::move(*targetResult);

    // 一次向该目标提交所有范围，返回顺序与输入范围对应。
    auto queryResult = target->storageTarget->batchQueryChunks(ranges);
    // 引擎错误只影响当前目标上的查询项。
    if (UNLIKELY(queryResult.hasError())) {
      // 将同一底层错误分发到该组所有原下标。
      for (auto idx : indices) {
        rsp.results[idx].statusCode = makeError(queryResult.error());
      }
    } else {
      // 接管分范围的结果数组，避免复制元数据。
      auto vec = std::move(*queryResult);
      // 用组内位置取查询结果，用原下标填外部响应。
      for (auto [i, idx] : folly::enumerate(indices)) {
        auto &queryResult = rsp.results[idx];
        // 即使范围内没有块也标记查询成功。
        queryResult.statusCode = Void{};

        // 逐块累计长度并寻找当前处理范围中的最大块号。
        for (auto &[chunkId, metadata] : vec[i]) {
          // 达到原上限后的第一项只作为续查证据。
          if (queryResult.totalNumChunks >= req.payloads[idx].chunkIdRange.maxNumChunkIdsToProcess) {
            // 标记尚有数据后停止本范围统计。
            queryResult.moreChunksInRange = true;
            break;
          }

          // 首项初始化末块，此后只在发现更大的键时替换。
          if (queryResult.lastChunkId.data().empty() || queryResult.lastChunkId < chunkId) {
            // 保存最大块号及同一条元数据中的长度。
            queryResult.lastChunkId = chunkId;
            queryResult.lastChunkLen = metadata.size;
          }

          // 汇总实际处理的逻辑长度，不包括探测项。
          queryResult.totalChunkLen += metadata.size;
          // 单独累计块数用于后续额度判断。
          queryResult.totalNumChunks++;
        }
      }
    }
  }

  // 返回按原下标排好的各范围状态与统计。
  co_return rsp;
}

// 串行处理多块长度调整，保留各块独立的成功或失败。
CoTryTask<TruncateChunksRsp> StorageOperator::truncateChunks(ServiceRequestContext &requestCtx,
                                                             const TruncateChunksReq &req) {
  XLOGF(INFO, "Truncate request {} with {} ops", fmt::ptr(&req), req.payloads.size());

  // 成功数仅用于汇总日志，不改变响应长度。
  size_t numTruncatedChunks = 0;
  TruncateChunksRsp rsp;
  // 为每个输入操作预留一个结果槽。
  rsp.results.reserve(req.payloads.size());

  // 按请求顺序逐个执行，上一项失败不阻止下一项。
  for (const auto &payload : req.payloads) {
    // 等本项经过完整更新流程后再处理下一块。
    auto result = co_await doTruncate(requestCtx, payload, req.userInfo, req.featureFlags);
    // 将失败也放入对应结果位置。
    rsp.results.push_back(result);
    // 有效长度表示本次长度调整成功。
    numTruncatedChunks += result.lengthInfo.hasValue();
  }

  XLOGF(INFO, "Truncate request {}: {}/{} chunks truncated", fmt::ptr(&req), numTruncatedChunks, req.payloads.size());
  // 批量调用返回后仍需逐项检查状态。
  co_return rsp;
}

// 各范围从自己的起始序号开始，逐块删除后推进同一通道的序号。
CoTryTask<RemoveChunksRsp> StorageOperator::removeChunks(ServiceRequestContext &requestCtx,
                                                         const RemoveChunksReq &req) {
  auto recordGuard = storageReqRemoveChunksRecoder.record();
  XLOGF(DBG7, "Remove request {} with {} ops", fmt::ptr(&req), req.payloads.size());

  RemoveChunksRsp rsp;
  // 每个输入范围对应一个汇总结果。
  rsp.results.reserve(req.payloads.size());

  // 逐个范围独立执行，前一范围出错不取消后续范围。
  for (const auto &payload : req.payloads) {
    // 在请求计时内另计单个范围的处理成本。
    auto recordGuard = storageRemoveRangeRecoder.record();
    // 每个范围从成功、零删除、无后续项开始累计。
    RemoveChunksResult removeRes{Void{}, 0 /*numChunksRemoved*/, false /*moreChunksInRange*/};
    // 复制范围操作供回调反复改写单块键及通道序号。
    auto removeOp = payload;

    // 回调借用当前范围状态，分页函数逐项等待它完成。
    auto removeChunk = [req, &requestCtx, &removeOp, &removeRes, this](
                           const ChunkId &chunkId,
                           const ChunkMetadata &metadata) -> CoTryTask<void> {
      // 收窄为单块，原范围仍由外层分页器推进。
      removeOp.chunkIdRange = {chunkId, chunkId};

      // 重新走带条件的更新流程，扫描结果本身不锁定待删块。
      auto result = co_await doRemove(requestCtx, removeOp, req.userInfo, req.featureFlags);

      // 仅缺块错误允许继续扫描，其他错误由分页器返回给当前范围。
      if (result.lengthInfo.hasError()) {
        // 缺块可能源于并发删除，本项不增加删除数，仍占用一次范围处理额度。
        if (result.lengthInfo.error().code() == StorageCode::kChunkMetadataNotFound) {
          XLOGF(WARN,
                "Chunk {} on {} is already removed by another concurrent remove request",
                chunkId,
                removeOp.vChainId.chainId);
        } else {
          // 其他失败停止当前范围，已经完成的删除保留。
          co_return makeError(result.lengthInfo.error());
        }
      } else {
        // 计数依据是删除操作返回成功，包含未实际移除旧数据的占位删除。
        removeRes.numChunksRemoved++;
      }

      // 成功和可忽略的缺失都消耗当前序号，防止下一块复用同一去重记录。
      removeOp.tag.channel.seqnum++;  // increment the sequence number for next remove
      co_return Void{};
    };

    XLOGF(DBG3, "Remove request {}: start to remove chunks in range: {}", fmt::ptr(&req), payload.chunkIdRange);

    // 分页器控制处理上限，并用额外探测结果回填是否还有块。
    auto processResult = co_await processQueryResults(requestCtx,
                                                      payload.vChainId,
                                                      payload.chunkIdRange,
                                                      removeChunk,
                                                      removeRes.moreChunksInRange);

    // 范围中途失败时保留已删计数并写入错误。
    if (UNLIKELY(processResult.hasError())) {
      removeRes.statusCode = makeError(processResult.error());
      recordGuard.reportWithCode(processResult.error().code());
    } else {
      // 仅完整处理成功的范围上报本次删除数。
      storageNumChunksRemoved.addSample(removeRes.numChunksRemoved);
      recordGuard.succ();
    }

    XLOGF(DBG7,
          "Remove request {}: removed {} chunks in range {}, result: {}",
          fmt::ptr(&req),
          removeRes.numChunksRemoved,
          payload.chunkIdRange,
          removeRes);

    // 每个范围无论成败都追加一项结果。
    rsp.results.push_back(removeRes);
  }

  // 请求计时成功表示已处理所有范围，单个范围仍可能失败。
  recordGuard.succ();
  co_return rsp;
}

// 为重同步发送方收集本地目标元数据，按协商方式返回或供对端拉取。
CoTryTask<TargetSyncInfo> StorageOperator::syncStart(serde::CallContext &ctx, const SyncStartReq &req) {
  auto recordGuard = syncStartRecorder.record();

  // 与分页扫描和管理查询共用并发名额，控制大型元数据操作数量。
  SemaphoreGuard guard(syncStartSemaphore_);
  // 在访问目标之前等待名额，守卫覆盖后续收集与传输。
  co_await guard.coWait();
  // 已经过期的请求不再启动整目标扫描。
  if (UNLIKELY(ctx.isExpired())) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    co_return makeError(RPCCode::kRequestExpired, "sync start expired while waiting for admission");
  }
  // 以收到请求为起点计入排队时间。
  const auto elapsed = ctx.elapsedSinceReceived();
  // 无截止时间时跳过半程预算判断。
  const auto remaining = ctx.remainingTime();
  // 有截止时间且耗时已达总预算一半时提前返回资源忙。
  if (UNLIKELY(remaining && elapsed >= *remaining)) {
    // 在构造繁忙错误前主动归还并发名额。
    guard.release();
    auto msg = fmt::format("sync start {} rejected after consuming half of its timeout (elapsed {}, remaining {})",
                           req,
                           elapsed,
                           *remaining);
    XLOG(WARN, msg);
    recordGuard.reportWithCode(StorageClientCode::kResourceBusy);
    co_return makeError(StorageClientCode::kResourceBusy, std::move(msg));
  }

  // get target for sync start from predecessor.
  // 按同步请求指定的链版本获取接收目标。
  auto targetResult = components_.targetMap.getByChainId(req.vChainId);
  // 目标不存在或版本不符就拒绝提供本地清单。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("sync start {} get target failed: {}", req, targetResult.error());
    XLOG(ERR, msg);
    recordGuard.reportWithCode(targetResult.error().code());
    co_return makeError(std::move(targetResult.error()));
  }

  // 保留本次查询的目标快照供元数据收集使用。
  auto target = std::move(*targetResult);
  auto targetId = target->targetId;

  // 管理面必须已把此目标标记为同步中。
  if (UNLIKELY(target->publicState != flat::PublicTargetState::SYNCING)) {
    auto msg = fmt::format("target {} check state failed: {}", targetId, magic_enum::enum_name(target->publicState));
    XLOG(ERR, msg);
    recordGuard.reportWithCode(StorageCode::kSyncStartFailed);
    co_return makeError(StorageCode::kSyncStartFailed, std::move(msg));
  }

  // 本机状态还须为在线，不能仅凭公开状态启动。
  if (UNLIKELY(target->localState != hf3fs::flat::LocalTargetState::ONLINE)) {
    auto msg = fmt::format("target {} check state failed: {}", targetId, serde::toJsonString(target->localState));
    XLOG(ERR, msg);
    recordGuard.reportWithCode(StorageCode::kSyncStartFailed);
    co_return makeError(StorageCode::kSyncStartFailed, std::move(msg));
  }

  // 同一个响应对象可容纳普通清单或拉取描述。
  TargetSyncInfo info;
  // 读取目标前缀下的元数据清单供发送方比对。
  auto result = target->storageTarget->getAllMetadata(info.metas);
  // 底层扫描失败时不返回部分清单。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "sync start {} failed: {}", req, result.error());
    recordGuard.reportWithCode(result.error().code());
    co_return makeError(std::move(result.error()));
  }
  // 全量收集可能耗尽时间，过期就不再序列化或发送。
  if (UNLIKELY(ctx.isExpired())) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    co_return makeError(RPCCode::kRequestExpired, "sync start expired while collecting metadata");
  }

  // re-check current chain version.
  // 扫描后复查链版本和目标可用性，单独的目标号、实例及同步状态复核只在 syncScan 中执行。
  targetResult = components_.targetMap.getByChainId(req.vChainId);
  // 当前路由不再接受该版本时放弃已有清单。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("sync start {} get target failed: {}", req, targetResult.error());
    XLOG(ERR, msg);
    recordGuard.reportWithCode(targetResult.error().code());
    co_return makeError(std::move(targetResult.error()));
  }

  // 拉取描述和远程访问连接都可用才走带外传输，否则保留普通响应。
  if (req.rdmaPull.valid() && ctx.transport() && ctx.transport()->ibSocket()) {
    // 清空向量前保存条数供传输日志使用。
    auto metadataCount = info.metas.size();
    std::string bytes;
    {
      auto serializeGuard = syncStartSerializeMetadataRecorder.record();
      // 将整个清单编码成对端可反序列化的字节序列。
      bytes = serde::serialize(info.metas);
      serializeGuard.succ();
    }
    // 释放原向量容量，避免响应同时携带两份清单。
    ChunkMetaVector{}.swap(info.metas);
    // 采用双方允许的较小传输上限。
    auto maxTransferBytes =
        std::min<uint64_t>(req.rdmaPull.maxTotalBytes, components_.config.rdma_pull().max_transfer_size());
    // 在压缩之前检查原始大小，不依赖压缩率满足限制。
    if (UNLIKELY(bytes.size() > maxTransferBytes)) {
      recordGuard.reportWithCode(StatusCode::kInvalidArg);
      co_return makeError(StatusCode::kInvalidArg, "sync start metadata exceeds RDMA pull limit");
    }

    // 压缩存储与原始数据并存，供比较大小后选择。
    std::string compressed;
    // 默认视图借用未压缩字节，底层字符串存活到发送结束。
    std::string_view transferBytes = bytes;
    // 对端接受压缩且本机指定非零级别才尝试压缩。
    if (req.acceptCompressedRdmaPull && config_.sync_start_compression_level() != 0) {
      auto compressionGuard = syncStartCompressMetadataRecorder.record();
      // 按压缩器给出的最坏输出大小分配空间。
      compressed.resize(ZSTD_compressBound(bytes.size()));
      // 使用配置级别压缩完整序列化结果。
      auto size = ZSTD_compress(compressed.data(),
                                compressed.size(),
                                bytes.data(),
                                bytes.size(),
                                config_.sync_start_compression_level());
      // 压缩库返回错误时终止传输并报告数据损坏。
      if (UNLIKELY(ZSTD_isError(size))) {
        compressionGuard.reportWithCode(StatusCode::kDataCorruption);
        auto msg = fmt::format("sync start {} Zstd compression failed: {}", req.vChainId, ZSTD_getErrorName(size));
        XLOG(ERR, msg);
        recordGuard.reportWithCode(StatusCode::kDataCorruption);
        co_return makeError(StatusCode::kDataCorruption, std::move(msg));
      }
      // 只有压缩后确实更短才切换发送内容。
      if (size < bytes.size()) {
        // 去除为最坏情况预留的多余尾部。
        compressed.resize(size);
        // 视图改为借用当前作用域内的压缩字符串。
        transferBytes = compressed;
        // 标注压缩格式，接收方据此选择解码器。
        info.rdmaPullCompression = SyncStartCompression::ZSTD;
        // 记录原长供接收方准备解压空间。
        info.rdmaPullUncompressedBytes = bytes.size();
      } else {
        // 未节省空间时继续使用原始序列化数据。
        compressed.clear();
      }
      compressionGuard.succ();
    }

    auto pullGuard = syncStartRdmaPullRecorder.record();
    // 等待发送器完成元数据传输，保留视图引用的字符串。
    auto pullResult = co_await components_.rdmaPullSender.send(ctx, req.rdmaPull, transferBytes);
    // 带外传输失败就返回该错误，不再退回已清空的普通响应。
    if (UNLIKELY(!pullResult)) {
      pullGuard.reportWithCode(pullResult.error().code());
      recordGuard.reportWithCode(pullResult.error().code());
      co_return makeError(std::move(pullResult.error()));
    }
    pullGuard.succ();
    XLOGF(INFO,
          "sync start {} transferred {} metadata records in {} segments: serialized {}, wire {}, compression {}",
          req.vChainId,
          metadataCount,
          pullResult->segmentCount,
          bytes.size(),
          pullResult->totalBytes,
          magic_enum::enum_name(info.rdmaPullCompression));
    // 将传输标识、段数和长度等结果放入控制响应。
    info.rdmaPull = std::move(*pullResult);

    // The transfer may be much longer than metadata collection. A changed chain
    // invalidates the received bytes because the original RPC is the commit point.
    // 等待传输期间链可能变更，回复前再次按原版本查找。
    targetResult = components_.targetMap.getByChainId(req.vChainId);
    // 即使数据已经发送也不能把失效路由下的同步标为成功。
    if (UNLIKELY(!targetResult)) {
      auto msg = fmt::format("sync start {} get target failed after transfer: {}", req, targetResult.error());
      XLOG(ERR, msg);
      recordGuard.reportWithCode(targetResult.error().code());
      co_return makeError(std::move(targetResult.error()));
    }
  }

  recordGuard.succ();
  // 返回内嵌清单或带外传输结果，尚未把目标标记为追平。
  co_return Result<TargetSyncInfo>(std::move(info));
}

// 在指定边界内扫描一页同步元数据，返回前验证目标和覆盖范围。
CoTryTask<SyncChunkPage> StorageOperator::syncScan(serde::CallContext &ctx, const SyncScanReq &req) {
  auto recordGuard = syncScanRecorder.record();
  // 边界须有效且有序，已提交块额度不能为零，允许两个边界相等。
  if (UNLIKELY(!req.begin.valid() || !req.upperBound.valid() || req.begin > req.upperBound || req.maxCommitted == 0)) {
    recordGuard.reportWithCode(StatusCode::kInvalidArg);
    co_return makeError(StatusCode::kInvalidArg, "invalid sync scan range or committed limit");
  }

  // 分页同步与全量同步共享扫描名额。
  SemaphoreGuard guard(syncStartSemaphore_);
  // 等到名额后再检查剩余时间，退出时由守卫归还。
  co_await guard.coWait();
  // 排队已超时就不再进入引擎扫描。
  if (UNLIKELY(ctx.isExpired())) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    co_return makeError(RPCCode::kRequestExpired, "sync scan expired while waiting for admission");
  }
  // 统计从接收报文到取得名额的时间。
  const auto elapsed = ctx.elapsedSinceReceived();
  // 只有调用方提供截止时间时才有剩余预算。
  const auto remaining = ctx.remainingTime();
  // 耗时不少于剩余时间时以资源忙拒绝，避免启动来不及完成的扫描。
  if (UNLIKELY(remaining && elapsed >= *remaining)) {
    // 立即释放稀缺名额供其他扫描使用。
    guard.release();
    auto msg = fmt::format("sync scan {} rejected after consuming half of its timeout (elapsed {}, remaining {})",
                           req,
                           elapsed,
                           *remaining);
    XLOG(WARN, msg);
    recordGuard.reportWithCode(StorageClientCode::kResourceBusy);
    co_return makeError(StorageClientCode::kResourceBusy, std::move(msg));
  }

  // 将目标身份和状态检查封装起来，扫描前后执行同一组约束。
  auto findTarget = [&]() -> Result<std::shared_ptr<const Target>> {
    // 每次都从当前目标图按链版本重新查找。
    auto target = components_.targetMap.getByChainId(req.vChainId);
    // 路由查找失败直接返回底层原因。
    if (!target) return makeError(std::move(target.error()));
    // 目标号和链版本都应匹配，公开状态须在同步且本机在线。
    if ((*target)->targetId != req.targetId || (*target)->vChainId != req.vChainId ||
        (*target)->publicState != flat::PublicTargetState::SYNCING ||
        (*target)->localState != flat::LocalTargetState::ONLINE) {
      return makeError(StorageCode::kSyncStartFailed, "sync scan target identity or state changed");
    }
    return target;
  };

  // 扫描前确认该页属于当前同步任务指定的目标。
  auto target = findTarget();
  // 首次校验失败时没有读取引擎。
  if (UNLIKELY(!target)) {
    recordGuard.reportWithCode(target.error().code());
    co_return makeError(std::move(target.error()));
  }
  // 持有存储实例用于扫描后识别同编号目标的重载。
  const auto storageTarget = (*target)->storageTarget;
  // maxCommitted 仅限制已提交块数，写入中的记录不占此额度，续扫位置由覆盖终点决定。
  auto page = storageTarget->querySyncChunkPage(req.begin, req.upperBound, req.maxCommitted);
  // 引擎失败不返回可能不完整的页。
  if (UNLIKELY(!page)) {
    recordGuard.reportWithCode(page.error().code());
    co_return makeError(std::move(page.error()));
  }
  // 收集期间请求可能过期，不能继续使用超时结果。
  if (UNLIKELY(ctx.isExpired())) {
    recordGuard.reportWithCode(RPCCode::kRequestExpired);
    co_return makeError(RPCCode::kRequestExpired, "sync scan expired while collecting metadata");
  }

  // 查询后重新验证当前映射和同步状态。
  target = findTarget();
  // 扫描期间身份或状态发生变化就拒绝交付。
  if (UNLIKELY(!target)) {
    recordGuard.reportWithCode(target.error().code());
    co_return makeError(std::move(target.error()));
  }
  // 即使目标号相同，存储实例已替换也不能混用旧页。
  if (UNLIKELY((*target)->storageTarget != storageTarget)) {
    recordGuard.reportWithCode(StorageCode::kSyncStartFailed);
    co_return makeError(StorageCode::kSyncStartFailed, "sync scan target was reloaded during metadata collection");
  }
  // 非空区间即使返回空页也须推进覆盖终点，页内键须严格递增且落在左闭右开的覆盖区间。
  auto validated = validateSyncChunkPage(*page, req.begin, req.upperBound);
  // 不合法的页不能交给重同步方推进游标。
  if (UNLIKELY(!validated)) {
    recordGuard.reportWithCode(validated.error().code());
    co_return makeError(std::move(validated.error()));
  }
  recordGuard.succ();
  // 转移已验证页面，接收方可按覆盖终点继续扫描。
  co_return std::move(page);
}

// 接收同步完成通知，按当前链版本发布本地已追平状态。
CoTryTask<SyncDoneRsp> StorageOperator::syncDone(const SyncDoneReq &req, const serde::CallContext *ctx) {
  auto recordGuard = syncDoneRecorder.record();
  // 先拒绝已找不到对应目标的同步完成请求。
  if (auto target = components_.targetMap.getByChainId(req.vChainId); UNLIKELY(!target)) {
    recordGuard.reportWithCode(target.error().code());
    co_return makeError(std::move(target.error()));
  }
  // 在目标图写锁内复查期限和版本，只发布本地 UPTODATE，公开状态仍由管理面决定。
  auto result = components_.targetMap.syncReceiveDone(req.vChainId, ctx);
  // 状态发布失败时不向发送方确认同步完成。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "sync done {} failed: {}", req, result.error());
    recordGuard.reportWithCode(result.error().code());
    co_return makeError(std::move(result.error()));
  }
  recordGuard.succ();
  SyncDoneRsp rsp;
  // 用零长度成功表示完成通知已处理，不涉及数据传输。
  rsp.result.lengthInfo = 0;
  co_return rsp;
}

// 返回各盘容量并附上当前命中的用户限速规则。
CoTryTask<SpaceInfoRsp> StorageOperator::spaceInfo(const SpaceInfoReq &req) {
  // 强制查询会跳过仍在有效期内的空间缓存。
  auto spaceInfoResult = components_.storageTargets.spaceInfos(req.force);
  // 空间采集失败时直接传播错误，不拼装规则信息。
  if (UNLIKELY(!spaceInfoResult)) {
    co_return makeError(std::move(spaceInfoResult.error()));
  }
  SpaceInfoRsp rsp;
  // 接管磁盘列表以便逐项补充规则下标。
  rsp.spaceInfos = std::move(*spaceInfoResult);
  // 同一次响应中的所有盘使用同一份规则快照。
  const auto diskRates = userQosLimiter_.diskRatesSnapshot();
  // 以空间列表下标对应限流器中的本机盘号。
  for (uint32_t diskIndex = 0; diskIndex < rsp.spaceInfos.size(); ++diskIndex) {
    // 无匹配规则或快照不含该盘时保留空值。
    rsp.spaceInfos[diskIndex].qosRuleIndex = UserQosLimiter::matchedRuleIndex(diskIndex, diskRates);
  }
  co_return rsp;
}

// 按引擎所在磁盘和块大小汇总空间使用及故障标记。
CoTryTask<ChunkEngineUsageRsp> StorageOperator::chunkEngineUsage(const ChunkEngineUsageReq &) {
  ChunkEngineUsageRsp rsp;
  // 引擎数组决定响应中磁盘的数量和次序。
  const auto &engines = components_.storageTargets.engines();
  // 用同一盘下标关联配置路径。
  const auto &targetPaths = components_.storageTargets.targetPaths();
  // 从一次目标图快照收集盘故障，避免不同目标取自不同版本。
  const auto targetMap = components_.targetMap.snapshot();
  // 每盘默认无故障，任一目标报告后置真。
  std::vector<bool> diskErrors(engines.size(), false);
  // 遍历全部目标，将目标级错误归并到磁盘。
  for (const auto &[targetId, target] : targetMap->getTargets()) {
    // 仅接受落在当前引擎数组内的故障盘号。
    if (target.diskError && target.diskIndex < diskErrors.size()) {
      // 同盘其他正常目标不会清除已有错误。
      diskErrors[target.diskIndex] = true;
    }
  }
  // 逐个引擎生成一份磁盘用量报告。
  for (auto i = 0ul; i < engines.size(); ++i) {
    ChunkEngineUsagePerDisk diskUsage;
    // 对外盘号保持与引擎下标一致。
    diskUsage.diskIndex = static_cast<uint32_t>(i);
    // 路径列表缺项时仍返回计数，路径使用空串。
    diskUsage.diskPath = i < targetPaths.size() ? targetPaths[i].string() : std::string{};
    // 附上从本盘目标汇总的故障标记。
    diskUsage.diskError = diskErrors[i];

    // 块大小与对应使用统计由引擎填入两个平行数组。
    std::vector<uint64_t> chunkSizeList;
    // 用量数组中的每项与相同位置的块规格对应。
    std::vector<chunk_engine::RawUsedSize> usedSizeList;
    // 读取本盘各块规格的空间和分组计数。
    engines[i]->raw_count_chunk_sizes(chunkSizeList, usedSizeList);

    // 相同下标的规格与计数必须成对写入。
    for (auto j = 0ul; j < chunkSizeList.size(); ++j) {
      ChunkEngineUsageBySize bySize;
      // 以块大小标识当前统计档位。
      bySize.chunkSize = chunkSizeList[j];
      // 保留引擎报告的位置数，和字节用量分别展示。
      bySize.positionCount = usedSizeList[j].position_count;
      // 已分配与预留空间分开报告。
      bySize.allocatedSize = usedSizeList[j].allocated_size;
      bySize.reservedSize = usedSizeList[j].reserved_size;
      // 按满组、活跃组和空组保留引擎分布。
      bySize.fullGroups = usedSizeList[j].full_groups;
      bySize.activeGroups = usedSizeList[j].active_groups;
      bySize.emptyGroups = usedSizeList[j].empty_groups;
      // 将当前大小的统计归入本盘。
      diskUsage.usageBySize.push_back(std::move(bySize));
    }
    // 完成本盘所有规格后再移入总响应。
    rsp.disks.push_back(std::move(diskUsage));
  }
  co_return rsp;
}

// 查询本机链目标，可选择附带某个块的元数据结果。
CoTryTask<QueryChunkRsp> StorageOperator::queryChunk(const QueryChunkReq &req) {
  // get target for query chunk from client.
  // 此接口只给链号，显式忽略链版本匹配。
  auto targetResult = components_.targetMap.getByChainId(VersionedChainId{req.chainId, {}}, true);
  // 无法定位目标时整个查询失败。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("queryChunk {} get target failed: {}", req, targetResult.error());
    XLOG(ERR, msg);
    co_return makeError(std::move(targetResult.error()));
  }

  QueryChunkRsp rsp;
  // 复制目标信息，后面只清理响应中的进程内引用。
  rsp.target = **targetResult;
  // 只有本地存储实例存在且指定了非空块号才查块。
  if (rsp.target.storageTarget && !req.chunkId.data().empty()) {
    // 元数据错误保留在响应字段内，仍可取得目标信息。
    rsp.meta = rsp.target.storageTarget->queryChunk(req.chunkId);
  }
  // 返回前移除强引用和弱引用，避免响应关联本地存储实例。
  rsp.target.storageTarget = nullptr;
  // 同时清空用于观察目标存活状态的弱引用。
  rsp.target.weakStorageTarget.reset();
  co_return rsp;
}

// 按目标导出全部元数据或包含起始键的一页，并限制响应报文大小。
CoTryTask<GetAllChunkMetadataRsp> StorageOperator::getAllChunkMetadata(const GetAllChunkMetadataReq &req,
                                                                       const serde::CallContext *ctx) {
  // 在竞争扫描名额之前拒绝超过硬上限的页长。
  if (req.pageSize > kMaxChunkMetadataPageSize) {
    co_return MAKE_ERROR_F(StatusCode::kInvalidArg,
                           "metadata page size {} exceeds {}",
                           req.pageSize,
                           kMaxChunkMetadataPageSize);
  }
  // 复用同步扫描的并发控制，避免大量导出同时占用引擎。
  SemaphoreGuard guard(syncStartSemaphore_);
  // 守卫持有名额直到响应大小检查结束。
  co_await guard.coWait();

  // 非零链号优先按链版本选目标，否则兼容直接按目标号查询。
  auto targetResult = req.vChainId.chainId != ChainId{} ? components_.targetMap.getByChainId(req.vChainId)
                                                        : components_.targetMap.getByTargetId(req.targetId);
  // 选路失败即停止，不尝试改用另一种身份回退。
  if (UNLIKELY(!targetResult)) {
    auto msg = fmt::format("get all chunk metadata: {}, get target failed: {}", req, targetResult.error());
    XLOG(ERR, msg);
    co_return makeError(std::move(targetResult.error()));
  }

  // 保持选定目标存活，覆盖扫描和可能的续页探测。
  auto target = std::move(*targetResult);
  // 保留真实选路结果的目标号用于分页校验。
  auto targetId = target->targetId;

  // 页长为零走全量查询并忽略起始键。
  const bool paginated = req.pageSize != 0;
  // 分页指定了预期目标时，禁止把不同目标的页面拼在一起。
  if (paginated && req.targetId != TargetId{} && req.targetId != targetId) {
    co_return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                           "expected target {} for {}, found {}",
                           req.targetId,
                           req.vChainId,
                           targetId);
  }
  // 忽略状态也不能访问已卸载的本地存储实例。
  if (!target->storageTarget) {
    co_return makeError(StorageCode::kTargetOffline, fmt::format("target {} is offline", targetId));
  }

  // 默认只允许公开状态正在服务的目标导出数据。
  if (target->publicState != flat::PublicTargetState::SERVING && !req.ignoreTargetState) {
    auto msg = fmt::format("target {} check state failed: {}", targetId, magic_enum::enum_name(target->publicState));
    XLOG(ERR, msg);
    co_return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }

  // 还要确认本地副本已追平，显式忽略状态时放宽此项。
  if (target->localState != hf3fs::flat::LocalTargetState::UPTODATE && !req.ignoreTargetState) {
    auto msg = fmt::format("target {} check state failed: {}", targetId, serde::toJsonString(target->localState));
    XLOG(ERR, msg);
    co_return makeError(StorageClientCode::kRoutingError, std::move(msg));
  }

  // 有调用上下文时在真正开始扫描前检查超时。
  if (ctx && ctx->isExpired()) {
    co_return makeError(RPCCode::kRequestExpired, "getAllChunkMetadata expired before scanning target");
  }
  // 直接在结果包装内构建响应，便于计算最终编码长度。
  Result<GetAllChunkMetadataRsp> response = GetAllChunkMetadataRsp{};
  // 分页尽量多取一项作续页起点，全量模式使用最大计数。
  const auto maxCount =
      paginated ? std::min(req.pageSize + 1, kMaxChunkMetadataPageSize) : std::numeric_limits<uint32_t>::max();
  // 分页从指定键开始并包含该键，全量扫描不传起点。
  auto result =
      target->storageTarget->getAllMetadata(response->chunkMetaVec, paginated ? &req.begin : nullptr, maxCount);
  // 引擎读取失败时不返回部分元数据。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "get all chunk metadata, {} failed: {}", req, result.error());
    co_return makeError(std::move(result.error()));
  }

  // 只有分页模式需要给出下一次扫描的位置。
  if (paginated) {
    // 即使最后一页也明确标识支持分页。
    response->paginated = true;
    // 多读到的第一条未返回记录正是下一页起点。
    if (response->chunkMetaVec.size() > req.pageSize) {
      // 先移走额外项的块号作为包含式游标。
      response->nextBegin = std::move(response->chunkMetaVec.back().chunkId);
      // 去除探测记录，确保本页不超过请求上限。
      response->chunkMetaVec.pop_back();
    // 达到硬上限无法多读一条，需要单独探测后继键。
    } else if (response->chunkMetaVec.size() == kMaxChunkMetadataPageSize) {
      // A maximum-size page has no room for a lookahead record in the engine scan.
      // 从末键包含式查两项并排除末键，兼容该键已被并发删除。
      auto next = target->storageTarget->nextMetadataChunkId(response->chunkMetaVec.back().chunkId);
      // 探测错误不能伪装成已到末尾。
      CO_RETURN_ON_ERROR(next);
      // 若未找到后继则游标为空，表示扫描结束。
      response->nextBegin = std::move(*next);
    }
  }
  // 按实际序列化格式计算含结果包装的响应长度。
  const auto serializedSize = serde::serializeLength(response);
  // 条数合规仍可能超过网络消息字节上限，此时拒绝整份响应。
  if (UNLIKELY(serializedSize > net::kMessageMaxSize)) {
    co_return MAKE_ERROR_F(StatusCode::kInvalidArg,
                           "getAllChunkMetadata for target {}: serialized response is {} bytes, limit is {}",
                           targetId,
                           serializedSize,
                           net::kMessageMaxSize);
  }
  // 移出响应及元数据数组，避免额外复制。
  co_return std::move(response);
}

// 按时间戳逐项查询或按链批查键范围，统一写回原请求顺序。
CoTryTask<ListChunksRsp> StorageOperator::listChunks(ServiceRequestContext &requestCtx, const ListChunksReq &req) {
  XLOGF(DBG3, "List requests {} with {} ops", fmt::ptr(&req), req.payloads.size());

  ListChunksRsp rsp;
  // 提前固定响应槽位，允许两种查询交错出现。
  rsp.results.resize(req.payloads.size());

  // 以带版本的链号分组，平行保存范围和请求下标。
  robin_hood::unordered_map<VersionedChainId, std::pair<std::vector<ChunkIdRange>, std::vector<size_t>>>
      chunkIdRangesMap;

  // 扫描每项的查询模式，时间戳优先于普通键范围。
  for (auto [idx, payload] : folly::enumerate(req.payloads)) {
    // 指定时间范围时使用独立的时间索引。
    if (payload.timestampRange.has_value()) {
      auto guard = storageListChunksByTimestampRecoder.record();

      // 结果直接落到本项的原始下标。
      auto &listResult = rsp.results[idx];
      // 将目标查找和查询错误限制在单项结果内。
      auto result = [this, &payload = payload, &listResult, &guard]() -> Result<Void> {
        // 时间查询仍要求目标匹配请求链版本。
        CHECK_RESULT(target, components_.targetMap.getByChainId(payload.vChainId));
        // 时间索引复用键范围中的最大返回数。
        auto maxCount = payload.chunkIdRange.maxNumChunkIdsToProcess;
        // 续查键非空时跳过起始时间下已返回的键，否则从起始时间的第一条记录读起。
        CHECK_RESULT(metas, target->storageTarget->queryChunksByTimestamp(payload.timestampRange.value(), maxCount));
        // 满页即提示可能还有数据，此处没有额外探测。
        listResult.moreChunksInRange = metas.size() == maxCount;
        // 把时间查询返回的元数据整体移入响应。
        listResult.chunkMetaVec = std::move(metas);
        guard.succ();
        return Void{};
      }();

      // 将内部查询的成功或错误写入当前项。
      listResult.statusCode = result;
      // 单项失败只影响该项指标和状态。
      if (UNLIKELY(result.hasError())) {
        guard.reportWithCode(result.error().code());
      }
      // 时间范围已处理完，不再加入普通键查询组。
      continue;
    } else {
      // 普通范围并入同一链版本的批次。
      auto &pair = chunkIdRangesMap[payload.vChainId];
      // 保留原始上限用于回填时裁掉探测项。
      auto chunkIdRange = payload.chunkIdRange;
      // 最大计数无法再加一，避免无符号溢出。
      if (chunkIdRange.maxNumChunkIdsToProcess < UINT32_MAX) {
        // 多请求一项以区分刚好满页和确有后续数据。
        ++chunkIdRange.maxNumChunkIdsToProcess;
      }
      // 按到达顺序保存实际查询范围。
      pair.first.push_back(chunkIdRange);
      // 用对应下标把各组结果还原到输入次序。
      pair.second.push_back(idx);
    }
  }

  // 为每条链集中执行一次范围批查。
  for (auto &[vChainId, pair] : chunkIdRangesMap) {
    auto &[ranges, indices] = pair;
    auto guard = storageListChunksRecoder.record();

    // 按分组键检查目标和版本。
    auto targetResult = components_.targetMap.getByChainId(vChainId);
    // 普通范围选路失败会结束整个请求，与时间查询的逐项错误不同。
    if (UNLIKELY(targetResult.hasError())) {
      guard.reportWithCode(targetResult.error().code());
      CO_RETURN_ERROR(targetResult);
    }
    // 保留目标引用直到该组查询完成。
    auto target = std::move(*targetResult);

    // 批量读取该目标上不同范围的块元数据。
    auto queryResult = target->storageTarget->batchQueryChunks(ranges);
    // 引擎查询失败只填充当前组的错误。
    if (UNLIKELY(queryResult.hasError())) {
      guard.reportWithCode(queryResult.error().code());
      // 逐个原始下标回填相同失败，不覆盖其他组。
      for (auto idx : indices) {
        rsp.results[idx] = makeError(queryResult.error());
      }
    } else {
      guard.succ();
      // 接管按范围排列的元数据向量。
      auto vec = std::move(*queryResult);
      // 同时使用组内下标和原始下标定位输入与输出。
      for (auto [i, idx] : folly::enumerate(indices)) {
        auto &result = rsp.results[idx];
        // 空范围也可成功返回空列表。
        result.statusCode = Void{};

        // 当前范围的输出容器不与同链其他范围共用。
        auto &outVec = result.chunkMetaVec;
        // 按实际查到的条数预留结果空间。
        outVec.reserve(vec[i].size());

        // 按引擎返回次序转换本范围中的记录。
        for (auto &[chunkId, metadata] : vec[i]) {
          // 到达原上限后若还有一项即可确认存在后续块。
          if (outVec.size() >= req.payloads[idx].chunkIdRange.maxNumChunkIdsToProcess) {
            // 标记续查但不向响应追加探测记录。
            result.moreChunksInRange = true;
            break;
          }

          // 转成协议可传输的块元数据并保留块号。
          outVec.emplace_back(ChunkMeta::from(chunkId, metadata));
        }
      }
    }
  }

  // 原序响应同时承载时间查询和普通范围查询结果。
  co_return rsp;
}

// 合并多个目标上的有序键范围，并把引擎前缀映射回链号。
CoTryTask<MergeQueryChunksRsp> StorageOperator::mergeQueryChunks(ServiceRequestContext &,
                                                                 const MergeQueryChunksReq &req) {
  // 合并接口要求两个边界都采用非空有序编码。
  CO_RETURN_ON_ERROR(validateMergeQueryChunkRange(req.chunkIdRange));

  // 仅按链号去重，版本不同也视为同一数据源。
  robin_hood::unordered_set<ChainId> chainIds;
  // 查路由前遍历输入，避免同一链重复参与合并。
  for (const auto &vChainId : req.vChainIds) {
    // 重复链会让合并结果重复，直接按参数错误拒绝。
    if (!chainIds.insert(vChainId.chainId).second) {
      co_return makeError(StatusCode::kInvalidArg, "mergeQueryChunks requires distinct chain IDs");
    }
  }

  // Keep every source on the same routing snapshot through the engine query.
  // 从同一份目标快照解析全部源，保持前缀和盘号对应。
  const auto snapshot = components_.targetMap.snapshot();
  // 每个查询源由本盘引擎引用和目标键前缀组成。
  std::vector<ChunkEngine::MergeQuerySource> sources;
  // 结果只带前缀，因此需要唯一的前缀到链号反查表。
  robin_hood::unordered_map<PrefixId, ChainId> prefixToChain;
  sources.reserve(req.vChainIds.size());
  // 通过目标盘号索引本机引擎集合。
  const auto &engines = components_.storageTargets.engines();
  // 逐链构造合并源，任一不可用就停止。
  for (const auto &vChainId : req.vChainIds) {
    // 用固定快照严格检查每条链的请求版本。
    auto result = components_.targetMap.getByChainId(snapshot, vChainId);
    // 不允许静默遗漏无法定位的链。
    CO_RETURN_ON_ERROR(result);
    // 目标指针借用上方整批持有的快照。
    auto target = *result;
    // 盘号不在引擎数组内时按目标离线返回。
    if (target->diskIndex >= engines.size()) {
      co_return makeError(StorageCode::kTargetOffline, "mergeQueryChunks target engine is unavailable");
    }
    // 取引擎实际使用的前缀用于读取和结果归属。
    const auto prefixId = target->prefixId;
    // 即使链号不同也不能共用相同前缀，否则无法反查来源。
    if (!prefixToChain.emplace(prefixId, vChainId.chainId).second) {
      co_return makeError(StorageClientCode::kRoutingError,
                          "mergeQueryChunks chains resolve to the same engine prefix");
    }
    // 将目标解析为引擎和前缀，供底层统一合并。
    sources.push_back({*engines[target->diskIndex], prefixId});
  }

  // 由块引擎在同一范围内合并各源记录。
  auto result = ChunkEngine::mergeQueryChunks(sources, req.chunkIdRange);
  // 合并失败时不交付不完整的来源集合。
  CO_RETURN_ON_ERROR(result);
  MergeQueryChunksRsp rsp;
  rsp.chunks.reserve(result->size());
  // 沿用引擎输出顺序，逐项补回链号。
  for (auto &chunk : *result) {
    // 依据返回记录的前缀反查原始链。
    auto chain = prefixToChain.find(chunk.prefixId);
    // 未登记的前缀说明结果无法归属，按数据损坏处理。
    if (chain == prefixToChain.end()) {
      co_return makeError(StatusCode::kDataCorruption, "mergeQueryChunks returned an unknown engine prefix");
    }
    // 以链号和协议元数据替换内部引擎记录。
    rsp.chunks.push_back({chain->second, ChunkMeta::from(chunk.chunkId, chunk.metadata)});
  }
  co_return rsp;
}

// 顺序执行复制，通道冲突后为本批剩余项直接填入冲突结果。
CoTryTask<BatchCopyRsp> StorageOperator::batchCopy(ServiceRequestContext &requestCtx,
                                                   const BatchCopyReq &req,
                                                   const net::TransportPtr &tr) {
  XLOGF(DBG3, "Copy request {} with {} ops", fmt::ptr(&req), req.payloads.size());

  BatchCopyRsp rsp;
  rsp.results.reserve(req.payloads.size());

  // 跨项记住是否已有操作抢占通道失败。
  auto channelLocked = false;
  // 按请求次序提交，防止后面的复制越过受阻项。
  for (const auto &payload : req.payloads) {
    // 一旦遇到通道锁冲突，本批不再尝试其他复制。
    if (channelLocked) {
      // 保留每个未执行项的位置并通知客户端重试。
      rsp.results.push_back(IOResult{StorageCode::kChannelIsLocked});
    } else {
      // 等当前复制完成再决定是否继续使用通道。
      auto result = co_await doCopy(requestCtx, payload, tr, req.userInfo, req.featureFlags);
      // 只有通道锁冲突会阻断后续项，其他错误逐项返回。
      if (!result.lengthInfo && result.lengthInfo.error().code() == StorageCode::kChannelIsLocked) {
        // 后续循环沿用冲突状态，不在此处阻塞等待。
        channelLocked = true;
      }
      // 原样保留第一次冲突或当前复制结果。
      rsp.results.push_back(std::move(result));
    }
  }

  co_return rsp;
}

// 把多个源区间拼成从目标块起点写入的一次可靠更新。
CoTask<IOResult> StorageOperator::doCopy(ServiceRequestContext &requestCtx,
                                         const CopyIO &copyIO,
                                         const net::TransportPtr &tr,
                                         flat::UserInfo userInfo,
                                         uint32_t featureFlags) {
  auto recordGuard = storageDoCopyRecorder.record();
  XLOGF(DBG1,
        "Received copy request {} with tag {} to chunk {} on {}",
        fmt::ptr(&copyIO),
        copyIO.tag,
        copyIO.key.chunkId,
        copyIO.key.vChainId);

  // 目标写长度用三十二位无符号字节数累计。
  uint32_t length = 0;
  // 逐段按字节累加，下面的容量检查只看累加后的值，未单独检测加法回绕。
  for (auto &chunk : copyIO.sourceChunks) {
    length += chunk.length;
  }
  // 长度为零或超过目标容量时，在查找目标和读取源块之前拒绝。
  if (!length || length > copyIO.chunkSize) {
    recordGuard.reportWithCode(StorageClientCode::kInvalidArg);
    co_return IOResult(makeError(StorageClientCode::kInvalidArg));
  }

  // get target for copy from client
  // 按目标链版本选路，源块稍后由远程读取器分别定位。
  auto targetResult = FAULT_INJECTION_POINT(requestCtx.debugFlags.injectServerError(),
                                            makeError(StorageCode::kChainVersionMismatch),
                                            components_.targetMap.getByChainId(copyIO.key.vChainId));
  // 目标不可用时不发起源读取。
  if (UNLIKELY(!targetResult)) {
    recordGuard.reportWithCode(targetResult.error().code());
    co_return IOResult(makeError(std::move(targetResult.error())));
  }
  // 持有目标供后续去重和锁后复核。
  auto target = std::move(*targetResult);

  // 写偏移为零，数据由源列表提供，校验值在读取后补齐。
  UpdateIO updateIO{0,
                    length,
                    copyIO.chunkSize,
                    copyIO.key,
                    {} /* rdmabuf */,
                    ChunkVer(0) /* updateVer */,
                    UpdateType::WRITE,
                    ChecksumInfo{ChecksumType::NONE, 0}};
  // 沿用复制操作的通道标识和重试次数。
  UpdateReq updateReq{updateIO, {}, copyIO.tag, copyIO.retryCount, userInfo, featureFlags};
  // 复制写入受客户端链头与只读限制。
  updateReq.options.fromClient = true;
  // 由目标链头决定本次复制是否复用历史成功结果。
  applyHeadDeduplicationPolicy(updateReq, *target);

  // 实际复制时持目标块锁逐段核对源版本，缺块按版本零比对，匹配后才可补零。
  auto result =
      co_await components_.reliableUpdate.update(requestCtx,
                                                 updateReq,
                                                 tr,
                                                 target,
                                                 // 源描述符视图由请求持有，等待整个更新结束前保持有效。
                                                 std::span(copyIO.sourceChunks.begin(), copyIO.sourceChunks.end()));
  // 成功结果应覆盖所有源区间的总长度。
  if (LIKELY(bool(result.lengthInfo))) {
    // 对比返回长度与预计复制字节数，发现不完整的成功结果。
    XLOGF_IF(DFATAL,
             *result.lengthInfo != length,
             "Length info in response {} not equal to copy size in request {}, result {}, copy {}",
             *result.lengthInfo,
             length,
             result,
             copyIO);
    // 同一写入既计入复制流量也计入总写流量。
    storageCopyBytes.addSample(*result.lengthInfo);
    storageTotalWriteBytes.addSample(*result.lengthInfo);
    recordGuard.succ();
  } else {
    // 保留来自选源、通道或更新阶段的具体错误码。
    recordGuard.reportWithCode(result.lengthInfo.error().code());
  }

  XLOGF(DBG1,
        "Processed copy request {} with tag {} to chunk {} on {}, result: {}",
        fmt::ptr(&copyIO),
        copyIO.tag,
        copyIO.key.chunkId,
        copyIO.key.vChainId,
        result);
  // 交回本项结果，批量入口据此判断是否停止后续复制。
  co_return result;
}

}  // namespace hf3fs::storage
