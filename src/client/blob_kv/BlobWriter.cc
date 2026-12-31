#include "client/blob_kv/BlobWriter.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <utility>
#include <vector>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/BufferRounds.h"
#include "client/blob_kv/ChunkStore.h"
#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/KeyStore.h"
#include "client/blob_kv/LWW.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/PackEngine.h"
#include "common/serde/Serde.h"
#include "common/utils/Crc32c.h"
#include "common/utils/StatusCode.h"

namespace hf3fs::blob_kv {

namespace {

// 创建或按版本关闭一条 SSD 分配记录，返回本次写入得到的版本。
CoTryTask<ETag> writePendingRecord(KeyStore &keyStore,
                                   Uuid tableId,
                                   Uuid pendingGroupId,
                                   const PendingRecord &record,
                                   const std::optional<ETag> &expectedTag,
                                   const flat::UserInfo &userInfo,
                                   Deadline deadline) {
  // 序列化字节由当前协程持有，跨越下方异步写入。
  std::string serialized = serde::serialize(record);
  // 单条更新沿用键存储的批量接口。
  KeyStore::WriteOp op{
      // 用表和组标识定位待维护记录，不占用用户键的地址。
      .chunkId = makePendingChunkId(tableId, pendingGroupId),
      // 只借用上面的序列化结果，写入结束前不能释放。
      .data = std::span<const uint8_t>(reinterpret_cast<const uint8_t *>(serialized.data()), serialized.size()),
      // 关闭时要求匹配创建所得版本，创建时传空版本。
      .expectedTag = expectedTag.value_or(ETag{}),
      // 缺少预期版本表示只允许新建，防止覆盖已有组。
      .failIfExists = !expectedTag.has_value(),
  };
  // 用调用者身份和剩余期限等待该条 SSD 更新完成。
  auto res = co_await keyStore.batchWrite(tableId, {&op, 1}, userInfo, deadline);
  // 批次派发失败取外层错误，否则仍须检查单条更新结果。
  Status status = res ? std::move(op.result) : std::move(res.error());
  // 版本冲突等单项错误同样意味着本次操作未获成功确认。
  if (!status.isOK()) {
    // 将原始状态交还创建或关闭流程，不在此改成无条件写。
    co_return makeError(std::move(status));
  }
  // 成功回执应带有新版本，否则无法可靠执行后续条件更新。
  if (op.resultEtag.empty()) {
    // 将缺失版本视为数据异常，阻止调用方继续依赖该回执。
    co_return makeError(StatusCode::kDataCorruption, "Allocation write returned no ETag");
  }
  // 转移已确认的版本，创建方会一直保留到关闭阶段。
  co_return std::move(op.resultEtag);
}

}  // namespace

// 维护一个逻辑键的顺序上传进度，异步操作之间复用分片布局和分配版本。
struct BlobWriter::Impl {
  // 开放态允许追加和提交，失败态仅可放弃，提交和放弃成功均为终态。
  enum class State : uint8_t { kOpen, kCommitted, kAborted, kFailed };

  // 析构时无法等待异步关闭，未完成的分配记录由维护流程处理。
  ~Impl() {
    // 仅仍开放且持有创建版本时告警，未开始刷出的句柄不会触发。
    if (state_ == State::kOpen && allocEtag_.has_value()) {
      XLOGF(WARN,
            "BlobWriter destroyed without commit() or abort(): table={} chunks={} "
            "(unclosed Allocation will be settled by maintenance)",
            tableId_,
            group_.chunks.size());
    }
  }

  // 上传时限按单调时钟计算，避免墙上时间调整改变窗口。
  SteadyClock::time_point now() const { return clock_ ? clock_() : SteadyClock::now(); }

  /// Shared end-to-end deadline: caps the per-call deadline (`callEnd`) by `firstFlushAt_ + kBlobWriterMaxUploadWindow`
  /// once the first HDD flush starts.
  // 每次刷出前按单次调用和上传窗口中较早的截止点计算预算，纯内存追加不走此检查。
  Result<Deadline> computeUploadDeadline(SteadyClock::time_point callEnd) const {
    // 尚未开始刷出时只有调用本身的时间限制。
    auto effectiveEnd = callEnd;
    // 取同一时刻检查过期并计算余量。
    const auto currentTime = now();
    // 首次刷出后，后续追加与提交共享这一时间起点。
    if (firstFlushAt_.has_value()) {
      // 以固定起点计算窗口末端，多轮刷出不能续期。
      const auto windowEnd = *firstFlushAt_ + kBlobWriterMaxUploadWindow;
      // 到达边界即拒绝本轮操作，优先报告总窗口超时。
      if (currentTime >= windowEnd) {
        // 将实际耗时和上限换算成秒用于错误信息。
        const auto elapsedS = std::chrono::duration_cast<std::chrono::seconds>(currentTime - *firstFlushAt_).count();
        const auto limitS = std::chrono::duration_cast<std::chrono::seconds>(kBlobWriterMaxUploadWindow).count();
        // 另取当前 UTC 时间，仅用于展示上传起止时间。
        const auto nowUtc = UtcTime::now();
        // 尚无分配时间戳时用当前时间兜底，不影响上面的超时判断。
        const auto startUtc = allocTimestampUs_ != 0 ? UtcTime::fromMicroseconds(allocTimestampUs_) : nowUtc;
        // 返回存储客户端超时码，让追加或提交转入失败态。
        return makeError(
            StorageClientCode::kTimeout,
            fmt::format("BlobWriter exceeded {}s upload window (elapsed={}s, startTime={}, currentTime={})",
                        limitS,
                        elapsedS,
                        startUtc.YmdHMS(),
                        nowUtc.YmdHMS()));
      }
      // 即使调用方给出较长预算，也不能超过上传窗口。
      effectiveEnd = std::min(effectiveEnd, windowEnd);
    }
    // 单次调用可能比总窗口更早耗尽。
    if (currentTime >= effectiveEnd) {
      // 立即返回调用超时，避免把过期差值转换成无符号时长。
      return makeError(StorageClientCode::kTimeout, "BlobWriter call timeout exceeded");
    }
    // 将仍为正的时间差折算为下游接口接受的微秒数。
    const auto remainingUs = std::chrono::duration_cast<std::chrono::microseconds>(effectiveEnd - currentTime).count();
    // 不足一微秒的正余量按一微秒传递，构造供后续阶段共享的期限。
    return Deadline::fromTimeout(static_cast<uint64_t>(std::max<int64_t>(1, remainingUs)));
  }

  /// Create the single SSD Allocation covering all planned chunks before the first HDD flush.
  // 在任何分片写入前登记整组布局，后续刷出复用同一条记录。
  CoTryTask<void> ensureAllocationCreated(const flat::UserInfo &userInfo, Deadline deadline) {
    // 已取得创建回执说明前一批完成了登记。
    if (allocEtag_.has_value()) {
      // 直接继续本批数据写入，避免重复创建遇到已存在冲突。
      co_return Void{};
    }
    // 固定分配记录的 UTC 微秒时间，关闭时仍沿用它。
    allocTimestampUs_ = UtcTime(UtcClock::now()).toMicroseconds();
    // 登记全部计划分片，链表版本取自客户端实际写入路由，可能与开表配置中的版本不同。
    const PendingRecord record = group_.buildPendingRecord(allocTimestampUs_,
                                                           client_.tableConfig_.chunk_chain_table_id(),
                                                           client_.tableConfig_.chunk_chain_table_version());
    monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kPending));
    // 等待键存储确认登记，失败时不派发本批 HDD 写入。
    auto etag = co_await writePendingRecord(*client_.keyStore_,
                                            tableId_,
                                            group_.pendingGroupId,
                                            record,
                                            // 无预期版本，要求组标识此前不存在。
                                            std::nullopt,
                                            userInfo,
                                            deadline);
    // 创建未获确认时没有可供关闭的可靠版本。
    if (etag.hasError()) {
      // 单独按错误码统计登记失败，区别于数据写入失败。
      StatusCodeCounts failures;
      failures.add(etag.error().code());
      failures.record(pending_write_failed);
      // 将错误传给刷出方，禁止在此句柄上继续上传。
      co_return makeError(std::move(etag.error()));
    }
    // 保存创建版本，稍后仅能按这一版本追加关闭结果。
    allocEtag_ = std::move(*etag);
    // 现在可以开始写分片，用户键仍未发布。
    co_return Void{};
  }

  /// Close the SSD Allocation via CAS; if `publication` is `kUncertain`, clears `allocEtag_` and leaves the
  /// Allocation unclosed for maintenance to settle by reference.
  // 将已知发布结果按创建版本写回分配记录，无法判断时留给维护端。
  CoTryTask<void> closeAllocation(Publication publication, const flat::UserInfo &userInfo, Deadline deadline) {
    // 从未取得版本、已关闭或已放弃判断时都没有可用的条件写凭据。
    if (!allocEtag_.has_value()) {
      // 无需再写 SSD，也不会尝试删除任何数据块。
      co_return Void{};
    }
    // 流式计划只有请求零，全部分片按同一发布结论构造位图。
    const auto outcome = group_.buildOutcome({&publication, 1}, client_.config_.allocation_entry_lengths_max_entries());
    // 结果不确定时，键可能已经指向本组数据。
    if (!outcome.has_value()) {
      // 放弃本地版本，防止稍后的 abort 把可能已发布的数据标为未发布。
      allocEtag_.reset();
      // 计入未关闭记录，启用未关闭分配结算时，维护端还需核对记录时间和存储时间是否都已到龄。
      allocation_unclosed.addSample(1);
      // 本地无需再关闭，真正的发布错误仍由提交路径返回。
      co_return Void{};
    }
    // 沿用原始创建时间和块布局，避免关闭操作重置维护年龄。
    PendingRecord record = group_.buildPendingRecord(allocTimestampUs_,
                                                     client_.tableConfig_.chunk_chain_table_id(),
                                                     client_.tableConfig_.chunk_chain_table_version());
    // 追加各块条数、未发布位图和发布量等已确定结果。
    record.outcome = std::move(*outcome);
    monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kClose));
    // 对原组地址执行条件更新，等待关闭回执。
    auto res = co_await writePendingRecord(*client_.keyStore_,
                                           tableId_,
                                           group_.pendingGroupId,
                                           record,
                                           // 只替换创建时取得的版本，拒绝覆盖已变化的记录。
                                           allocEtag_,
                                           userInfo,
                                           deadline);
    // 关闭未获确认并不能推翻已经发生的键发布。
    if (res.hasError()) {
      // 保留创建版本，只有尚未进入提交终态的句柄才能通过 abort 再试关闭。
      allocation_unclosed.addSample(1);
      // 交由提交方记录警告或由放弃方向外返回错误。
      co_return makeError(std::move(res.error()));
    }
    // 关闭已确认，后续清理无需再发同一条件写。
    allocEtag_.reset();
    // 这里只完成分配记录更新，实际回收由维护端负责。
    co_return Void{};
  }

  /// Flush `stagingBuf_` into the next pre-planned chunks in `group_.chunks`.
  // 将暂存区对应的连续分片分轮写入，整批成功后才推进全局块下标。
  CoTryTask<void> flushStaged(Deadline deadline) {
    // 无暂存数据时无需创建分配记录或申请注册缓冲。
    if (stagingBuf_.empty()) {
      // 空刷出不改变上传进度。
      co_return Void{};
    }
    // 使用客户端进程身份执行本批元数据和数据操作。
    const auto userInfo = Client::makeUserInfo();
    // 首批先写完整分配记录，确保部分写入后仍能发现这组块。
    CO_RETURN_ON_ERROR(co_await ensureAllocationCreated(userInfo, deadline));

    // 用打开时保存的表配置构造填充器。
    const PackEngine packEngine(tableConfig_);
    // 分片步长只包含数据区，不能把预留尾部算入载荷。
    const uint64_t capacity = tableConfig_.chunkDataCapacity();
    // 暂存区非空，按容量向上取整以覆盖提交时的短尾片。
    const size_t chunkCount = 1 + (stagingBuf_.size() - 1) / static_cast<size_t>(capacity);
    // 当前批次不能超出打开时按声明总长生成的计划。
    assert(nextChunkIndex_ + chunkCount <= group_.chunks.size());

    // 把暂存区作为单个请求的数据源，直到所有轮次结束才清空。
    const PutReq req{.key = blobKey_, .data = stagingBuf_.data(), .size = stagingBuf_.size(), .tags = tags_};
    // 本次刷出的各块共用同一个尾记录时间戳。
    const uint64_t flushUs = UtcTime(UtcClock::now()).toMicroseconds();
    // 跨轮保存第一个已派发操作的失败，区别于派发前的错误。
    std::optional<Status> flushError;
    // 依据共享池实际可用缓冲分轮执行，全部轮次共用本次刷出期限。
    auto rounds = co_await runBufferedRounds(
        *client_.allocator_,
        deadline,
        chunkCount,
        // 游标相对当前批次，轮号用于统计，缓冲所有权随回调传入。
        [&](size_t cursor, uint32_t round, std::vector<net::RDMABuf> bufs) -> CoTask<DispatchResult> {
          // 上轮已有块失败时，即使又取得缓冲也不再写后续片。
          if (flushError.has_value()) {
            // 本轮尚未派发，通知分轮器停止并保留上轮结果。
            co_return DispatchResult::notDispatched(*flushError);
          }
          // 写操作持有本轮注册缓冲直到存储返回。
          std::vector<ChunkStore::WriteOp> ops;
          // 本轮校验值先独立保存，整轮成功后再并入全局序列。
          std::vector<uint32_t> partCrcs;
          // 按实际取得的缓冲数预留一一对应的操作和校验槽。
          ops.reserve(bufs.size());
          partCrcs.reserve(bufs.size());
          // 每个缓冲填充一片，全部完成后才统一派发。
          for (size_t i = 0; i < bufs.size(); ++i) {
            batch_buf_rounds.addSample(round);
            // 用此前刷出的片数、本批已处理片数和轮内下标定位原片，只改副本中的源偏移。
            PhysicalChunkPlan localPlan = group_.chunks[nextChunkIndex_ + cursor + i];
            // `req.data` points to `stagingBuf_` (current flush batch), so rewrite valueOffset relative to it.
            // 扣除此前已刷批次，仅按本批前面的满片数计算源字节偏移。
            localPlan.entries[0].valueOffset = (cursor + i) * capacity;
            // 以局部请求和调整后的计划填充缓冲，沿用原片号及块标识。
            auto packed = packEngine.fillChunk(tableId_, {&req, 1}, localPlan, flushUs, std::move(bufs[i]));
            // 任一片封装失败时，已填好的同轮缓冲也尚未提交。
            if (packed.hasError()) {
              // 以整轮未派发结束，局部操作销毁时释放持有的缓冲。
              co_return DispatchResult::notDispatched(std::move(packed.error()));
            }
            chunk_data_bytes.addSample(packed->usedDataBytes);
            chunk_num_blobs.addSample(1);
            // 物理写入包含间隙和尾记录，长度取自封装结果。
            const auto sealedLen = static_cast<uint32_t>(packed->chunkSize);
            // 把缓冲交给写操作，发送长度和目标块长都设为封装长度。
            ops.push_back(
                ChunkStore::WriteOp{packed->chunkUuid, std::move(packed->buf), sealedLen, sealedLen, Status::OK});
            // 独占块只有一项，按派发顺序暂存该片校验值。
            partCrcs.push_back(packed->entries[0].crc32c);
          }

          // 外层成功后仍须逐片检查，ChunkStore 按各写操作的 lengthInfo 回填状态。
          Result<Void> dispatchRes = Void{};
          {
            monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kHddWrite));
            // 等待块存储按表和块标识选链写入，并回填每项状态。
            dispatchRes = co_await client_.chunkStore_->batchWrite(tableId_, ops, userInfo, deadline);
          }
          StatusCodeCounts failures;
          // 表标识或重试预算未通过派发前检查时，整轮都没有发给存储客户端。
          if (dispatchRes.hasError()) {
            failures.add(dispatchRes.error().code());
            failures.record(hdd_write_failed);
            // 整轮未派发，不为这些计划推进已决前缀。
            co_return DispatchResult::notDispatched(std::move(dispatchRes.error()));
          }
          // 批次返回后逐项核对，即使先遇到失败也统计完本轮。
          for (size_t i = 0; i < ops.size(); ++i) {
            // 某片失败不排除同轮其他块已写成。
            if (!ops[i].result.isOK()) {
              failures.add(ops[i].result.code());
              // 仅首个失败决定向上传递的状态。
              if (!flushError.has_value()) {
                // 保留该状态供下一轮入口及刷出收尾检查。
                flushError = ops[i].result;
              }
            }
          }
          failures.record(hdd_write_failed);
          // 本轮有失败就不能采纳这组校验值。
          if (flushError.has_value()) {
            // The batch was dispatched and every op reached a terminal result; report resolved() per DispatchResult.
            // 逐项结果均已确定，分轮器应推进前缀，业务失败另由外层返回。
            co_return DispatchResult::resolved();
          }
          // 全轮成功后按原片序追加，不能按异步完成顺序排列。
          for (size_t i = 0; i < ops.size(); ++i) {
            // 在句柄内保留各片校验值，后续提交无需留存已发载荷。
            partCrcs_.push_back(partCrcs[i]);
          }
          // 本轮全部完成，允许分轮器继续申请下一批缓冲。
          co_return DispatchResult::resolved();
        });

    // 优先报告实际的逐片错误，避免被下一轮中断原因遮蔽。
    if (flushError.has_value()) {
      // 部分块可能已写成，调用者会阻止重试和发布。
      co_return makeError(std::move(*flushError));
    }
    // 没有逐片错误时再检查封装或派发前的失败。
    if (rounds.notDispatchedError.has_value()) {
      // 保留明确的未派发原因，区别于缓冲等待超时。
      co_return makeError(std::move(*rounds.notDispatchedError));
    }
    // 无显式错误却仍有后缀，说明未取得下一轮首个缓冲。
    if (rounds.resolvedPrefix < chunkCount) {
      // 只统计没有进入执行回调的剩余片数。
      batch_buf_exhausted.addSample(chunkCount - rounds.resolvedPrefix);
      // 返回分配超时，不能把已决前缀当作整批成功。
      co_return makeError(deadlineExceeded("BlobWriter buffer allocation"));
    }
    // 所有轮次成功后一次性跨过本批分片。
    nextChunkIndex_ += chunkCount;
    // 清空已发送字节供下一批复用，累计接收量保持不变。
    stagingBuf_.clear();
    // 此时本批已获写入回执，仍需提交才能发布键。
    co_return Void{};
  }

  // 按顺序接收输入，只有分片路径需要在追加过程中腾出暂存空间。
  CoTryTask<void> writeImpl(std::span<const uint8_t> data, std::optional<uint64_t> timeoutUs) {
    // 原子占用与提交、放弃共用的操作标志，跨协程挂起保持占用。
    if (inFlight_.exchange(true, std::memory_order_acq_rel)) {
      // 已有操作时立即拒绝，不能清除对方持有的标志。
      co_return makeError(StatusCode::kInvalidArg, "BlobWriter does not support concurrent operations");
    }
    // 取得占用后所有返回路径都释放标志，使后续操作能看到本次修改。
    SCOPE_EXIT { inFlight_.store(false, std::memory_order_release); };

    // 仅开放态能继续接收字节，失败后必须改走放弃流程。
    if (state_ != State::kOpen) {
      // 拒绝向已结束或失败的上传追加数据。
      co_return makeError(StatusCode::kInvalidArg, "BlobWriter is no longer open");
    }
    // 空输入在检查状态之后才视为成功。
    if (data.empty()) {
      // 不会因空追加而刷出恰好装满的暂存区。
      co_return Void{};
    }
    // 先与声明总量的剩余字节比较，避免相加溢出或只接收部分输入。
    if (data.size() > totalSize_ - totalWrittenBytes_) {
      // 此次超量不改变状态和计数，调用方可缩短输入再试。
      co_return makeError(
          StatusCode::kInvalidArg,
          fmt::format("written bytes {} + {} exceeds declared size {}", totalWrittenBytes_, data.size(), totalSize_));
    }

    // Empty / inline / single-chunk values stay in memory until commit() delegates to batchPut.
    // 没有多片计划时，保留完整值供提交阶段复用批量写。
    if (group_.chunks.empty()) {
      // 复制输入，调用完成后不再依赖调用方的源缓冲。
      stagingBuf_.insert(stagingBuf_.end(), data.begin(), data.end());
      // 这里只累计已接收字节，还没有写入存储。
      totalWrittenBytes_ += data.size();
      // 不启动分片上传窗口，也不在此阶段发布。
      co_return Void{};
    }

    // 统一处理分片刷出阶段的失败，保留原始错误码。
    auto failWrite = [&](Status status) -> Status {
      // 本次可能已接收部分输入或写成部分块，禁止从头重试此次追加。
      state_ = State::kFailed;
      // 将追加期间的失败单独计入该表的流式写操作。
      const auto writeTag = tableMetricTag(tableId_, "blob_write");
      num_ops.addSample(1, writeTag);
      num_blobs.addSample(1, writeTag);
      num_failed_blobs.addSample(1,
                                 writeTag.newTagSet(monitor::TagKey::kStatusCode, StatusCode::toString(status.code())));
      // 让调用方得到具体的超时或存储错误。
      return status;
    };

    // 零或缺省超时使用客户端默认值并受上限约束，本次所有刷出共享截止点。
    const auto callEnd = now() + std::chrono::microseconds(client_.config_.resolveTimeout(timeoutUs));
    // 按四个满片的数据容量限制暂存区，不为尾记录预留源空间。
    const size_t flushThreshold = static_cast<size_t>(kBlobWriterFlushChunks * tableConfig_.chunkDataCapacity());
    // 循环消耗未复制的输入，单次追加可跨过多个刷出批次。
    while (!data.empty()) {
      // 仅在仍有输入且暂存区已满时刷出，恰好填满可留到提交。
      if (stagingBuf_.size() == flushThreshold) {
        // 第一次需要腾出空间时才开始计算上传窗口。
        if (!firstFlushAt_.has_value()) {
          // 记录单调时钟起点，包含随后创建分配记录的时间。
          firstFlushAt_ = now();
        }
        // 每批重新计算本次调用和总窗口的剩余时间。
        auto deadline = computeUploadDeadline(callEnd);
        // 任一时间限制已经耗尽就停止接收后续数据。
        if (deadline.hasError()) {
          // 超时转入失败态，保留已有分配版本供放弃时使用。
          co_return makeError(failWrite(std::move(deadline.error())));
        }
        // 等待满批全部写成并清空暂存区，再复制下一段。
        if (auto res = co_await flushStaged(*deadline); res.hasError()) {
          // 出错时不再消费剩余输入，返回原始刷出错误。
          co_return makeError(failWrite(std::move(res.error())));
        }
      }
      // 在剩余空间与未消费输入中取较小者，确保暂存区不超限。
      const size_t take = std::min(flushThreshold - stagingBuf_.size(), data.size());
      // 将本段接在之前尚未刷出的数据之后。
      stagingBuf_.insert(stagingBuf_.end(), data.begin(), data.begin() + take);
      // 缩短借用视图，下次从尚未复制的首字节继续。
      data = data.subspan(take);
      // 每段复制后立即累计，即使之后刷出失败也保留已接收数量。
      totalWrittenBytes_ += take;
    }
    // 整次输入已接收，末批仍可能只在内存中。
    co_return Void{};
  }

  // 核对声明长度，再按是否有分片计划选择批量写或整值发布。
  CoTryTask<void> commitImpl(std::optional<uint64_t> timeoutUs) {
    // 与追加、放弃竞争同一标志，避免提交读取正在修改的暂存区。
    if (inFlight_.exchange(true, std::memory_order_acq_rel)) {
      // 不排队等待已有操作，也不改变其上传状态。
      co_return makeError(StatusCode::kInvalidArg, "BlobWriter does not support concurrent operations");
    }
    // 直到异步发布和收尾返回才释放本次占用，早退也会释放。
    SCOPE_EXIT { inFlight_.store(false, std::memory_order_release); };

    // 提交只允许从开放态开始。
    if (state_ != State::kOpen) {
      // 重复提交或失败后再提交均返回参数错误。
      co_return makeError(StatusCode::kInvalidArg, "BlobWriter is no longer open");
    }
    // 检查已接收数量而非已刷出数量，尾批仍可在内存中。
    if (totalWrittenBytes_ != totalSize_) {
      // 长度不足保留开放态，调用方可补写后重新提交。
      co_return makeError(
          StatusCode::kInvalidArg,
          fmt::format("written bytes {} does not match declared size {}", totalWrittenBytes_, totalSize_));
    }

    // Fast path: empty, SSD-inline, or single-chunk value -> reuse batchPut directly.
    // 没有多片计划时交由普通批量写决定内联或单块存储。
    if (group_.chunks.empty()) {
      // 将完整暂存内容包装为唯一请求，等待期间保持缓冲有效。
      const PutReq req{
          // 使用打开时复制的键，避免依赖原始字符串视图。
          .key = blobKey_,
          // 空值以空指针和零长度表示，非空值借用暂存数据。
          .data = stagingBuf_.empty() ? nullptr : stagingBuf_.data(),
          // 此时已核对总长，暂存区覆盖完整逻辑值。
          .size = stagingBuf_.size(),
          // 沿用打开时确定的标签，不接受逐次追加修改。
          .tags = tags_,
      };
      // 重新走批量入口，打开时的单项预检不代替这里的整批字节上限检查。
      auto results = co_await client_.batchPut(tableId_, {&req, 1}, overwrite_, timeoutUs, tableConfig_);
      // 批量接口按请求返回，单键只需检查首个槽位。
      if (results[0].hasError()) {
        // 写入失败后禁止再次提交同一暂存内容。
        state_ = State::kFailed;
        // 单块分配由 batchPut 管理，句柄没有可供 abort 重试关闭的创建版本。
        co_return makeError(std::move(results[0].error()));
      }
      // 批量写已返回成功，可以丢弃本地副本。
      stagingBuf_.clear();
      // 将成功结果记为终态，后续放弃直接返回。
      state_ = State::kCommitted;
      // 此路径的分配记录由批量写管理，无需在句柄中再次关闭。
      co_return Void{};
    }

    // Multipart path: flush tail and publish KeyRecord under the shared upload window.
    // 分片提交自行统计整值操作，避免与上面的批量路径重复计数。
    const auto writeTag = tableMetricTag(tableId_, "blob_write");
    monitor::ScopedLatencyWriter latTotal(overall_latency, writeTag);
    num_ops.addSample(1, writeTag);
    num_blobs.addSample(1, writeTag);
    blob_data_size.addSample(totalSize_);

    // 统一记录分片提交失败，并将底层状态带回调用者。
    auto failCommit = [&](Status status) -> Status {
      // 失败后只允许清理，不能再次发布。
      state_ = State::kFailed;
      num_failed_blobs.addSample(1,
                                 writeTag.newTagSet(monitor::TagKey::kStatusCode, StatusCode::toString(status.code())));
      // 保持原错误码，便于区分条件冲突与超时。
      return status;
    };

    // 如果全部分片尚在暂存区，提交才是首次刷出。
    if (!firstFlushAt_.has_value()) {
      // 从此刻启动窗口，之前纯内存追加的耗时不计入。
      firstFlushAt_ = now();
    }
    // 取提交预算和上传窗口的交集，尾批、仲裁和收尾共用。
    auto deadline = computeUploadDeadline(now() + std::chrono::microseconds(client_.config_.resolveTimeout(timeoutUs)));
    // 开始尾批前检查是否已过期。
    if (deadline.hasError()) {
      // 超时后不能再提交，仍可另给放弃操作分配时间。
      co_return makeError(failCommit(std::move(deadline.error())));
    }
    // 必须等剩余所有片成功，才允许生成用户可见的键记录。
    if (auto flushRes = co_await flushStaged(*deadline); flushRes.hasError()) {
      // 尾批失败直接退出，不会发布只覆盖部分数据的位置列表。
      co_return makeError(failCommit(std::move(flushRes.error())));
    }
    // 核对全局游标已经越过最后一片。
    assert(nextChunkIndex_ == group_.chunks.size());

    // 以所有片写成后的 UTC 微秒时间参与仲裁，区别于分配和封装时间。
    const uint64_t commitUs = UtcTime(UtcClock::now()).toMicroseconds();
    // 合并各片校验值和位置，连同标签及客户端块路由构造唯一索引。
    const KeyRecord keyRecord = group_.buildMultipartKeyRecord(partCrcs_,
                                                               tags_,
                                                               client_.tableConfig_.chunk_chain_table_id(),
                                                               client_.tableConfig_.chunk_chain_table_version(),
                                                               commitUs);
    // 序列化结果由提交协程保管到异步仲裁结束。
    std::string keyRecordBytes = serde::serialize(keyRecord);

    // 用同一进程身份执行发布、关闭和旧引用提示写入。
    const auto userInfo = Client::makeUserInfo();
    // 本次只仲裁一个逻辑键，无论实际写入多少片。
    const LWWWriteEntry lwwEntry{
        // 本次更新目标是用户键的元数据地址，与分配记录地址分离。
        .chunkId = makeMetaChunkId(tableId_, blobKey_),
        // 传递序列化索引的只读视图，避免再复制整条记录。
        .data =
            std::span<const uint8_t>(reinterpret_cast<const uint8_t *>(keyRecordBytes.data()), keyRecordBytes.size()),
        // 仲裁时间须与键记录内部的时间戳保持一致。
        .timestampUs = commitUs,
    };
    // 收集确认替换旧记录后可交给维护端的引用提示。
    RemoveRefHints hints;
    // 每个槽位要么有确定仲裁结论，要么有不能确认发布的错误。
    std::vector<Result<LWWOutcome>> published;
    {
      monitor::ScopedLatencyWriter lat(step_latency, tagCache().stepTag(BlobKvStepType::kPublish));
      // 先尝试只创建，遇到已有键再读取仲裁，条件写冲突后仍用原提交时间和截止点重读。
      published = co_await executeLWWProtocol(*client_.keyStore_,
                                              tableId_,
                                              tableConfig_,
                                              {&lwwEntry, 1},
                                              // 允许覆盖时按时间戳更新，否则遇到活键即拒绝。
                                              putLWWPolicy(overwrite_),
                                              userInfo,
                                              *deadline,
                                              hints);
    }

    // 区分调用是否成功与本次值是否实际获得了键引用。
    const Publication pub = published[0].hasError()
                                // 即使协议在派发前报错，这里也统一按发布不确定处理，禁止 abort 标记整组未发布。
                                ? Publication::kUncertain
                                // 只有确实写入记录才算发布，跳过和明确拒绝均不保留本次引用。
                                : (lwwWroteRecord(*published[0]) ? Publication::kPublished : Publication::kUnpublished);
    // 先尝试关闭分配记录，关闭失败只告警，不改写仲裁结论。
    if (auto closeRes = co_await closeAllocation(pub, userInfo, *deadline); closeRes.hasError()) {
      XLOGF(WARN,
            "BlobWriter Allocation closure failed: table={} group={} err={}",
            tableId_,
            group_.pendingGroupId,
            closeRes.error());
    }
    // 尽力写出旧版本的移除提示，超时或写失败不撤销新键。
    co_await writeRemoveRefHints(*client_.keyStore_, tableId_, std::move(hints.records), userInfo, *deadline);

    // 将确定的仲裁结论转换为接口状态，协议错误则直接透传。
    Status finalStatus = published[0] ? lwwStatus(*published[0]) : std::move(published[0].error());
    // 键已存在、输给墓碑或协议出错都会使提交失败。
    if (!finalStatus.isOK()) {
      // 此处只统计发布失败，关闭失败已在前面单独记录。
      StatusCodeCounts failures;
      failures.add(finalStatus.code());
      failures.record(publication_failed);
      // 返回失败并禁止重提，后续放弃能否关闭取决于是否仍持有版本。
      co_return makeError(failCommit(std::move(finalStatus)));
    }
    // 输给相同或更新的活值时允许成功跳过，只有实际发布才计入数据量。
    if (pub == Publication::kPublished) {
      // 按整值有效字节计数，不含各片的尾部和补零。
      data_bytes.addSample(totalSize_, writeTag);
    }
    // 成功跳过也进入提交终态，不能据此断言当前键指向本次分片。
    state_ = State::kCommitted;
    // 库层据此返回成功，分配记录的维护可能尚未完成。
    co_return Void{};
  }

  // 放弃未完成上传，仅对仍持有创建版本的组尝试标记全部未发布。
  CoTryTask<void> abortImpl(std::optional<uint64_t> timeoutUs) {
    // 与追加、提交互斥，避免清空在途填充正在读取的暂存数据。
    if (inFlight_.exchange(true, std::memory_order_acq_rel)) {
      // 冲突时不接管其他操作的清理责任。
      co_return makeError(StatusCode::kInvalidArg, "BlobWriter does not support concurrent operations");
    }
    // 无论关闭成功还是失败都释放占用，便于失败后再次放弃。
    SCOPE_EXIT { inFlight_.store(false, std::memory_order_release); };

    // 已提交的键不能由放弃撤销，已放弃的句柄也无需重复关闭。
    if (state_ == State::kCommitted || state_ == State::kAborted) {
      // 两种完成状态均幂等返回，保留原终态。
      co_return Void{};
    }
    // 开放或失败态均先丢弃暂存内容，已接收计数不回退。
    stagingBuf_.clear();
    // 清理使用独立的调用期限，即使上传窗口已过也能尝试。
    const auto deadline = Deadline::fromTimeout(client_.config_.resolveTimeout(timeoutUs));
    // 用未发布结论关闭整组，若之前发布不确定则已没有版本可写。
    if (auto res = co_await closeAllocation(Publication::kUnpublished, Client::makeUserInfo(), deadline);
        res.hasError()) {
      // 转入失败态，再次 abort 仍用原创建版本，若上次关闭已生效则可能遇到版本冲突。
      state_ = State::kFailed;
      // 向调用方反馈本次关闭错误，不宣称已完成清理。
      co_return makeError(std::move(res.error()));
    }
    // 本地放弃完成，后台仍可能需要核对引用和回收物理块。
    state_ = State::kAborted;
    // 此后查询完成状态为真。
    co_return Void{};
  }

  // 借用客户端的缓冲池与两类存储接口，句柄不能跨越客户端停止。
  Client &client_;
  // 所有数据、键和分配记录共用此表标识。
  const Uuid tableId_;
  // 保存调用方表配置副本，固定数据容量及内联等规划约束。
  const TableConfig tableConfig_;
  // 自持键名，供各批尾记录及最终元数据地址使用。
  const std::string blobKey_;
  // 打开时声明的逻辑总字节数，零表示写入空值。
  const uint64_t totalSize_ = 0;
  // 所有分片和最终键记录共享打开时的标签快照。
  const std::map<std::string, std::string> tags_;
  // 默认允许按时间戳覆盖，设为假时提交不得替换已有活值。
  const bool overwrite_ = true;
  // 只有多片值保存预分配的完整组，空组指示提交走批量路径。
  WriteGroupPlan group_{};
  // 下一批首片在全组的下标，仅整批成功后推进。
  size_t nextChunkIndex_ = 0;
  // 创建分配记录时的 UTC 微秒时间，零为尚未设置。
  uint64_t allocTimestampUs_ = 0;
  // 已确认创建的版本，也是允许发起关闭条件写的凭据。
  std::optional<ETag> allocEtag_;
  // 首次准备刷出的单调时刻，纯暂存阶段保持为空。
  std::optional<SteadyClock::time_point> firstFlushAt_;
  // 可选时间来源为空时，上传窗口使用系统单调时钟。
  std::function<SteadyClock::time_point()> clock_;
  // 保存尚未刷出的连续字节，分片路径最多暂存四片数据。
  std::vector<uint8_t> stagingBuf_;
  // 统计已复制的字节，包含失败调用已接收的前缀，放弃后也不扣减。
  uint64_t totalWrittenBytes_ = 0;
  // 按分片顺序保留成功轮次的校验值，提交时合成整值校验。
  std::vector<uint32_t> partCrcs_;
  // 由三个写操作在独占期间推进，失败态仍需显式放弃。
  State state_ = State::kOpen;
  // 原子标志只拒绝重叠的异步写操作，不保护普通查询和对象析构。
  std::atomic<bool> inFlight_{false};
};

// 接收打开流程构造的实现，移动句柄时无需复制分片或暂存数据。
BlobWriter::BlobWriter(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

// 默认析构释放唯一实现，未完成上传不会隐式提交。
BlobWriter::~BlobWriter() = default;
// 移动构造转移整个上传进度，源句柄不再能查询状态。
BlobWriter::BlobWriter(BlobWriter &&) noexcept = default;
// 替换句柄时原实现会析构，不会自动调用异步放弃。
BlobWriter &BlobWriter::operator=(BlobWriter &&) noexcept = default;

// 返回打开时的目标长度，单位为字节。
uint64_t BlobWriter::size() const noexcept { return impl_->totalSize_; }
// 返回接收进度，可能大于已获 HDD 回执的数据量。
uint64_t BlobWriter::writtenBytes() const noexcept { return impl_->totalWrittenBytes_; }
// 判断调用者是否已完成提交或放弃。
bool BlobWriter::isFinished() const noexcept {
  // 失败态不算完成，仍允许调用放弃进行清理。
  return impl_->state_ == Impl::State::kCommitted || impl_->state_ == Impl::State::kAborted;
}

// 将输入视图和单次微秒预算传给追加协程，调用者需保持输入有效。
CoTryTask<void> BlobWriter::write(std::span<const uint8_t> data, std::optional<uint64_t> timeoutUs) {
  // 直接返回任务，实际接收或失败由等待该任务的调用方观察。
  return impl_->writeImpl(data, timeoutUs);
}
// 交由实现检查长度并按值的布局选择发布路径。
CoTryTask<void> BlobWriter::commit(std::optional<uint64_t> timeoutUs) { return impl_->commitImpl(timeoutUs); }
// 将清理预算独立传给放弃协程，返回关闭结果。
CoTryTask<void> BlobWriter::abort(std::optional<uint64_t> timeoutUs) { return impl_->abortImpl(timeoutUs); }

void BlobWriter::TEST_setClock(std::function<SteadyClock::time_point()> clock) { impl_->clock_ = std::move(clock); }

// 为已知总长的单键写入预检布局，打开成功时尚未创建分配记录。
CoTryTask<BlobWriter> Client::openWrite(Uuid table,
                                        std::string_view key,
                                        uint64_t totalSize,
                                        const BlobWriteOptions &options,
                                        std::optional<uint64_t> timeout_us,
                                        const TableConfig &tableConfig) {
  // 先拒绝全零表标识，避免构造无效存储地址。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 校验表自身约束及与运行时的放置和块长兼容性。
  CO_RETURN_ON_ERROR(validateTableConfig(tableConfig));

  // `planPack` only inspects key/size/tags (never dereferences `data`), so a 1-byte sentinel suffices for planning.
  // 规划只校验数据指针是否为空，后续填充必须改用暂存区，不能从占位地址复制整个值。
  static constexpr uint8_t kSentinelByte = 0;
  // 用单项探测请求复用批量写的校验和分流规则。
  const PutReq probeReq{
      // 将传入视图复制成请求持有的键字符串。
      .key = std::string(key),
      // 空值无需数据源，非空值通过占位地址满足指针预检。
      .data = totalSize == 0 ? nullptr : &kSentinelByte,
      // 用声明总长确定片数和尾片大小，无需预先收齐数据。
      .size = totalSize,
      // 标签大小会影响内联资格及每个块尾的空间。
      .tags = options.tags,
  };
  // 按表配置和客户端自适应开关预先计算完整布局。
  PackPlan plan = PackEngine(tableConfig).planPack(table, {&probeReq, 1}, config_.adaptive_chunk_size());
  // 只有一项请求，拒绝列表非空即无法建立此写入器。
  if (!plan.rejected.empty()) {
    // 直接返回规划错误，不发起存在性查询或存储写入。
    co_return makeError(std::move(plan.rejected[0].status));
  }

  // 禁止覆盖时先查活键以避免无效上传，最终发布仍需条件仲裁。
  if (!options.overwrite) {
    // 查询与即将写入的键使用相同名称。
    const GetReq metaReq{.key = std::string(key)};
    // 预留一个可同时表示错误、键缺失或键存在的结果槽。
    std::vector<Result<std::optional<GetRsp>>> results(1, std::optional<GetRsp>(std::nullopt));
    // 打开调用的微秒预算用于此次查询，不会启动分片上传窗口。
    const auto deadline = Deadline::fromTimeout(config_.resolveTimeout(timeout_us));
    // 读取 SSD 键记录并传播批次级错误，无需取得 HDD 数据。
    CO_RETURN_ON_ERROR(co_await lookupKeyRecords(table,
                                                 {&metaReq, 1},
                                                 // 仅请求元数据，墓碑按键缺失处理。
                                                 ReadPayloadMode::kMetadataOnly,
                                                 tableConfig,
                                                 // 不要求为读取整值分配逻辑字节预算。
                                                 /*maxLogicalBytes=*/0,
                                                 results,
                                                 deadline));
    // 批次成功仍须检查该键的读取或解码错误。
    CO_RETURN_ON_ERROR(results.front());
    // 仅存在活值时提前拒绝，缺失不保证提交时仍然缺失。
    if (results.front()->has_value()) {
      // 将已存在冲突返回给打开方，不创建句柄。
      co_return makeError(StorageClientCode::kChunkAlreadyExists, "key already exists");
    }
  }

  // 默认保留空组，空值、内联和单块都留到提交时重新规划。
  WriteGroupPlan group{};
  // 只为多片路径保留跨调用的物理布局。
  if (!plan.writeGroups.empty() && plan.writeGroups[0].shape == WriteGroupShape::kMultipart) {
    // 单个探测请求最多产生一个多片写入组。
    assert(plan.writeGroups.size() == 1);
    // 通过块放置策略重新指定所有片的标识，后续登记与写入保持一致。
    chunkStore_->assignChunkUuids(table, plan.writeGroups);
    // 接管计划，避免打开返回后继续引用局部容器。
    group = std::move(plan.writeGroups[0]);
  }

  // 构造独占的上传状态，其他进度字段沿用初始值。
  std::unique_ptr<BlobWriter::Impl> writerImpl(new BlobWriter::Impl{
      // 客户端本身由外部持有，写入器只保存引用。
      .client_ = *this,
      // 固定后续操作所属的表。
      .tableId_ = table,
      // 复制经验证的配置，供后续各批共享。
      .tableConfig_ = tableConfig,
      // 自持键名，调用方传入的视图可在打开完成后失效。
      .blobKey_ = std::string(key),
      // 固定允许累计接收的字节数。
      .totalSize_ = totalSize,
      // 保存标签，后续不再借用选项对象。
      .tags_ = options.tags,
      // 把预检时的覆盖策略延续到最终仲裁。
      .overwrite_ = options.overwrite,
      // 移入已选定块标识的分片组或表示批量路径的空组。
      .group_ = std::move(group),
  });
  // 将唯一句柄交回上层，首次非空追加才会接收真实数据。
  co_return BlobWriter(std::move(writerImpl));
}

}  // namespace hf3fs::blob_kv
