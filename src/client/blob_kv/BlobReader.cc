#include "client/blob_kv/BlobReader.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <folly/ScopeGuard.h>
#include <utility>
#include <vector>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/CandidateMaintenance.h"
#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/ReadPlanner.h"
#include "common/utils/Crc32c.h"

// 默认刷新点早于旧位置的读取期限，探测暂时失败时仍有可用窗口。
static_assert(hf3fs::blob_kv::kDefaultBlobReaderRefreshInterval < hf3fs::blob_kv::kDefaultBlobReaderReadGrace);
// 读窗口须先于候选块回收宽限期结束，避免长期沿用已可回收的位置。
static_assert(hf3fs::blob_kv::kDefaultBlobReaderReadGrace <
              std::chrono::nanoseconds(hf3fs::blob_kv::maintenance::kCandidateReclaimGrace.count()));

namespace hf3fs::blob_kv {

namespace {

// 把剩余纳秒向上取整为微秒，避免不足一微秒的正预算被截成零。
uint64_t nsToTimeoutUs(int64_t ns) { return static_cast<uint64_t>(std::max<int64_t>(1, (ns + 999) / 1000)); }

// 对对象偏移和目标地址共用半开区间检查，只重排临时区间表。
template <typename T>
bool hasOverlappingIntervals(std::vector<std::pair<T, T>> *intervals) {
  // 至少两个非空区间才可能彼此重叠。
  if (intervals->size() <= 1) {
    // 无需排序即可确认没有冲突。
    return false;
  }
  // 按起点再按终点排序，使任一重叠都能在相邻比较中发现。
  std::sort(intervals->begin(), intervals->end());
  // 从第二段开始逐对检查前一段的右端点。
  for (size_t i = 1; i < intervals->size(); ++i) {
    // 右端点等于下一起点时两段首尾相接，允许一起读取。
    if ((*intervals)[i - 1].second > (*intervals)[i].first) {
      // 发现首个交叉即可拒绝整组范围。
      return true;
    }
  }
  // 所有相邻区间都可分离，原请求无需按偏移重排。
  return false;
}

// 通过单键元数据批量查询刷新版本，不下载对象载荷。
CoTryTask<std::optional<GetRsp>> getSingleMeta(Client &client,
                                               Uuid tableId,
                                               std::string_view blobKey,
                                               std::optional<uint64_t> timeoutUs,
                                               const TableConfig &tableConfig) {
  // 拷贝键名到协程内的请求对象，使请求视图在等待期间有效。
  const GetReq metaReq{.key = std::string(blobKey)};
  // 使用原表配置和本次超时查询修订标识、位置及逻辑属性。
  auto batch = co_await client.batchGet(tableId, {&metaReq, 1}, /*metaOnly=*/true, timeoutUs, tableConfig);
  // 原样转交该键的错误、未命中或当前记录，供刷新逻辑区分。
  co_return std::move(batch.front());
}

}  // namespace

// 每个打开的键持有独立快照，两个读取入口共用一次在途读资格。
struct BlobReader::Impl {
  // 快照年龄使用单调时钟计算，存在替代时钟时沿用同一时间来源。
  SteadyClock::time_point now() const { return clock_ ? clock_() : SteadyClock::now(); }

  // 以最近一次确认的探测起点为基准检查旧位置还能否使用。
  bool isGraceExpired(SteadyClock::time_point currentTime) const {
    // 恰好抵达宽限期末端也视为过期，不能再按旧位置派发。
    return currentTime >= lastVerifiedAt_ + kDefaultBlobReaderReadGrace;
  }

  // 修订变化后按外置记录的属性推断能否沿用已读前缀，这里不比较新旧载荷。
  bool isCompactionRelocation(const GetRsp &probedRsp) const {
    // 新记录须存活且新旧两侧都有外置位置，排除删除和存储方式切换。
    return !probedRsp.meta.tombstone && !probedRsp.meta.locations.empty() && !snapshot_.meta.locations.empty() &&
           // 即使长度和校验值相同，创建时间不同也不能按搬迁处理。
           probedRsp.meta.createTimestampUs == snapshot_.meta.createTimestampUs &&
           // 同时核对逻辑长度和整值校验，已有顺序前缀才可沿用。
           probedRsp.logicalSize == snapshot_.logicalSize && probedRsp.meta.crc32 == snapshot_.meta.crc32 &&
           // 标签也属于读器可见的快照属性，变化时不能只替换位置。
           probedRsp.meta.tags == snapshot_.meta.tags;
  }

  // 缺块后沿用当前硬盘读期限复查原键，避免重新取得完整超时预算。
  CoTryTask<std::optional<GetRsp>> lookupCurrentMeta(Deadline deadline) const {
    // 用打开时保存的键定位当前记录。
    const GetReq metaReq{.key = blobKey_};
    // 预设一项未命中，元数据块缺失或墓碑会保留该状态。
    GetResults results(1, std::optional<GetRsp>(std::nullopt));
    // 只查询元数据，零字节额度不会限制此模式，整批错误直接上返。
    CO_RETURN_ON_ERROR(co_await client_.lookupKeyRecords(tableId_,
                                                         {&metaReq, 1},
                                                         ReadPayloadMode::kMetadataOnly,
                                                         tableConfig_,
                                                         /*maxLogicalBytes=*/0,
                                                         results,
                                                         deadline));
    // 即使查询批次完成，单键结果仍可能带有解码或存储错误。
    co_return std::move(results.front());
  }

  // 在外置读前按需探测版本，决定续期、迁移位置或停止刷新。
  CoTryTask<void> refreshSnapshotIfDue(uint64_t resolvedTimeoutUs) {
    // 从探测开始计时，等待元数据的时间也计入快照年龄。
    const auto probeStart = now();
    // 已知被替换的快照不再续期，尚未到刷新点也无需访问键存储。
    if (stale_ || probeStart - lastVerifiedAt_ < kDefaultBlobReaderRefreshInterval) {
      // 跳过探测后仍由期限计算检查旧位置是否可用。
      co_return Void{};
    }
    // 重新按表和键取得当前版本，保留原快照直到辨明探测结果。
    auto probed = co_await getSingleMeta(client_, tableId_, blobKey_, resolvedTimeoutUs, tableConfig_);
    // 探测错误无法说明键已删除，是否继续取决于旧快照剩余时间。
    if (probed.hasError()) {
      // 在等待结束后重新取时，探测期间可能已跨过宽限期。
      if (isGraceExpired(now())) {
        // 旧位置不能再用时返回此次查询错误，保留以后重新探测的可能。
        co_return makeError(std::move(probed.error()));
      }
      // 宽限期内暂用原位置且不续期，下一次读取仍会尝试刷新。
      co_return Void{};
    }
    // 成功查询却没有对象，表示键已删除或对应元数据块不存在。
    if (!probed->has_value()) {
      // 禁止后续续期，仍可在剩余窗口内尝试读取原位置。
      stale_ = true;
      // 本次是否还能继续由后续期限检查决定。
      co_return Void{};
    }
    // 仅在确认命中后访问新记录及其修订标识。
    auto &probedRsp = **probed;
    // 修订标识未变时原有位置和属性仍可复用。
    if (probedRsp.etag == snapshot_.etag) {
      // 从本次探测起点重新计算下一刷新点与宽限期。
      lastVerifiedAt_ = probeStart;
    // 修订变化但符合搬迁条件时，保留逻辑值和已读进度。
    } else if (isCompactionRelocation(probedRsp)) {
      // 后续切片改为从新位置列表裁出物理片段。
      snapshot_.meta.locations = std::move(probedRsp.meta.locations);
      // 以新记录的链表编号和版本查找新块所在的历史链表。
      snapshot_.meta.chunkChainTableId = probedRsp.meta.chunkChainTableId;
      snapshot_.meta.chunkChainTableVersion = probedRsp.meta.chunkChainTableVersion;
      // 后续刷新和缺块复查都要与迁移后的修订标识比较。
      snapshot_.etag = std::move(probedRsp.etag);
      // 位置和路由信息更新完毕后才延长读取窗口。
      lastVerifiedAt_ = probeStart;
    // 无法按搬迁解释的变更不能拼接到已交付的旧前缀上。
    } else {
      // 固定旧快照并停止续期，保留最后确认时间作为到期依据。
      stale_ = true;
    }
    // 探测完成不等于获准派发，调用方还会核算两种剩余预算。
    co_return Void{};
  }

  // 为全部外置切片确定共同期限，同时受本次调用和快照年龄限制。
  Result<Deadline> computeHddDeadline(const Deadline &callDeadline) const {
    // 刷新可能耗时，使用刷新后的时间检查剩余窗口。
    const auto currentTime = now();
    // 即使调用方仍有预算，旧位置超过宽限期也不可继续读。
    if (isGraceExpired(currentTime)) {
      // 通知上层版本已过期，本次不再构造物理请求。
      return makeError(StorageClientCode::kStaleVersion, "blob version is stale and read grace period has expired");
    }
    // 查出扣除元数据探测耗时后本次调用还可用的时间。
    const auto remainingCall = callDeadline.remaining();
    // 有限期限返回零表示调用已超时，空可选值表示无限期。
    if (remainingCall.has_value() && remainingCall->count() == 0) {
      // 在微秒向上取整前拒绝已耗尽的调用预算。
      return makeError(deadlineExceeded("HDD slice read"));
    }
    // 从最近确认时刻推算宽限期终点，再取距当前的纳秒数。
    const auto graceRemainingNs = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      (lastVerifiedAt_ + kDefaultBlobReaderReadGrace) - currentTime)
                                      .count();
    // 转为构造存储期限所需的微秒单位。
    const uint64_t graceRemainingUs = nsToTimeoutUs(graceRemainingNs);
    // 调用本身无限期时仍须限制旧位置的使用时间。
    if (!remainingCall.has_value()) {
      // 仅用快照剩余窗口生成硬盘读期限。
      return Deadline::fromTimeout(graceRemainingUs);
    }
    // 取较短预算限制各步的缓冲区等待和派发重试，到期不会主动取消在途读。
    return Deadline::fromTimeout(std::min(nsToTimeoutUs(remainingCall->count()), graceRemainingUs));
  }

  // 按字节和请求数分步读取范围，依输入次序合并各步的校验值。
  /// Read `ranges` from HDD and return the combined CRC32C of all requests in step/request order.
  CoTryTask<uint32_t> readRangesFromHdd(std::span<const BlobReadRange> ranges,
                                        Deadline hddDeadline,
                                        const monitor::TagSet &readTag) {
    // 单步逻辑字节上限决定大范围需要切分多少次。
    const uint64_t maxStepBytes = client_.config_.max_batch_get_bytes();
    // 上限为零会让组批循环无法消费任何字节。
    if (maxStepBytes == 0) {
      // 在写入任何目标前报告无效配置。
      co_return makeError(StatusCode::kInvalidArg, "max_batch_get_bytes must be positive");
    }
    // 请求数限制至少取一，确保每步都能容纳一个非空切片。
    const uint32_t maxStepCount = std::max<uint32_t>(1, client_.config_.max_batch_get_count());
    if (client_.testBeforeGetHddRead_) [[unlikely]] {
      client_.testBeforeGetHddRead_();
    }

    // 从空前缀开始，跨步累计本次调用已经成功读取的校验值。
    uint32_t runningCrc = 0;
    // 按调用方提供的次序定位当前范围，未按对象偏移重排。
    size_t rangeIdx = 0;
    // 记录当前范围已规划的字节数，跨步拆分时从此处续读。
    uint64_t rangePos = 0;
    // 跳过已规划完的范围及紧随其后的空范围。
    auto skipFinishedRanges = [&] {
      // 只有仍在数组内且本段没有剩余字节时才换到下一段。
      while (rangeIdx < ranges.size() && rangePos >= ranges[rangeIdx].size) {
        // 已消耗的范围不再参与后续组批。
        ++rangeIdx;
        // 新范围的源和目标都从各自起点开始。
        rangePos = 0;
      }
    };

    // 先越过开头的空范围，避免为零字节目标创建请求。
    skipFinishedRanges();
    // 每轮先规划一批切片，等待其结果后再处理剩余范围。
    while (rangeIdx < ranges.size()) {
      // 本步独享物理计划和校验槽，目标字节由调用方跨步保存。
      ReadBatchRuntime batch;
      // 每一步重新计算已占字节，所有步骤仍共享同一期限。
      uint64_t stepBytes = 0;
      // 达到任一批次上限就先派发，未读完的范围留到下一步。
      while (rangeIdx < ranges.size() && stepBytes < maxStepBytes && batch.requests.size() < maxStepCount) {
        // 当前描述同时给出对象起点、目标基址和范围长度。
        const auto &range = ranges[rangeIdx];
        // 扣除前几步已安排的前缀，避免重复读取。
        const uint64_t remainingInRange = range.size - rangePos;
        // 只取本范围余量与本步剩余额度中较小的一段。
        const uint64_t sliceLen = std::min(remainingInRange, maxStepBytes - stepBytes);
        // 用追加前的请求数作为本步的结果和片段归属下标。
        const size_t reqIndex = batch.requests.size();
        // 每个切片单独保存输出视图和分片校验值。
        batch.requests.emplace_back();
        // 取刚追加的请求就地绑定长度及写入区域。
        auto &req = batch.requests.back();
        // 子请求的逻辑大小只覆盖此次切片，供分配和校验合并使用。
        req.logicalSize = sliceLen;
        // 借用目标中对应的子区间，先前步骤已写的字节不会被覆盖。
        req.attachOutput(std::span<uint8_t>(range.dst + rangePos, sliceLen));
        // 从快照位置裁出源区间，片段输出偏移相对刚挂接的子区间计算。
        appendReadParts(tableId_, /*requestIndex=*/reqIndex, snapshot_.meta, range.offset + rangePos, sliceLen, &batch);
        // 扣减本步剩余字节额度，物理片段数量不参与此计数。
        stepBytes += sliceLen;
        // 只推进本地规划位置，顺序读器的游标尚未提交。
        rangePos += sliceLen;
        // 若已到范围末尾则切换范围，未完成时保留段内进度。
        skipFinishedRanges();
      }

      // 每个切片预留一个结果，物理读取通过这些槽位报告失败。
      GetResults stepResults(batch.requests.size(), std::optional<GetRsp>(std::nullopt));
      // 等待路由、分轮取缓冲区和逐片提交结束，成功字节已在外部目标中。
      co_await client_.readPhysicalParts(tableId_, batch, stepResults, hddDeadline);

      // 保存按请求次序遇到的首个非缺块错误。
      std::optional<Status> firstError;
      // 单列缺块原因，使它能优先触发版本复查。
      std::optional<Status> chunkNotFoundError;
      // 检查整步结果，即使先遇到其他错误也要继续寻找缺块。
      for (auto &res : stepResults) {
        // 每个切片只保留一个错误，同一切片后报的缺块可能已被先前的错误遮住。
        if (res.hasError()) {
          // 只有数据块缺失需要结合当前元数据重新判定原因。
          if (res.error().code() == StorageClientCode::kChunkNotFound) {
            // 多个切片缺块时保留首项，本步只复查一次键。
            if (!chunkNotFoundError.has_value()) {
              // 暂存原始缺块状态，复查本身失败时仍要返回它。
              chunkNotFoundError = std::move(res.error());
            }
          // 其他失败仅保留第一个，避免后面的状态覆盖原因。
          } else if (!firstError.has_value()) {
            // 移走错误供确认没有缺块后返回。
            firstError = std::move(res.error());
          }
        }
      }

      // 只要有切片返回缺块，就优先复查版本，本次调用不会改读新位置。
      if (chunkNotFoundError.has_value()) {
        // 先以原始缺块为返回值，只有复查成功才改判。
        auto err = std::move(*chunkNotFoundError);
        // 在同一硬盘读期限内重查键，失败时不猜测当前版本。
        if (auto reread = co_await lookupCurrentMeta(hddDeadline); reread.hasValue()) {
          // Inside `kDefaultBlobReaderReadGrace < kCandidateReclaimGrace`, Compaction cannot have reclaimed a
          // still-referenced old chunk yet, so any missing chunk paired with a changed ETag is a superseded or
          // deleted version.
          // 空结果同时涵盖墓碑和元数据块已不存在两种情况。
          const bool tombstoneOrMissing = !reread->has_value();
          // 只有仍命中时才比较当前修订与读器快照。
          const bool etagChanged = !tombstoneOrMissing && (**reread).etag != snapshot_.etag;
          // 缺块同时伴随键消失或修订变化时，不再尝试拼接新值。
          if (tombstoneOrMissing || etagChanged) {
            // 分开统计删除和修订变化两种复查结果。
            get_reread.addSample(
                /*val=*/1,
                readTag.newTagSet(monitor::TagKey::kIo, tombstoneOrMissing ? "tombstone" : "changed"));
            // 停止续期，后续调用在原宽限期内仍可尝试读取旧位置。
            stale_ = true;
            // 将本次缺块改报版本过期，调用者可重新打开键。
            err = Status(StorageClientCode::kStaleVersion, "blob version changed during read");
          // 同一修订仍指向缺失的数据块，无法用版本替换解释。
          } else {
            // 记录复查前后引用没有变化的次数。
            get_reread.addSample(/*val=*/1, readTag.newTagSet(monitor::TagKey::kIo, "unchanged"));
            // 将悬空的块引用报告为数据损坏。
            err = Status(StatusCode::kDataCorruption, "BlobKV KeyRecord references a missing Blob");
          }
        }
        // 终止剩余步骤，先前已经写入的目标字节不回滚。
        co_return makeError(std::move(err));
      }
      // 没有缺块可复查时直接传播首个其他错误。
      if (firstError.has_value()) {
        // 失败步骤不参与累计校验，也不会继续安排后续范围。
        co_return makeError(std::move(*firstError));
      }
      // 全步成功后按切片插入顺序遍历，忽略底层物理排序。
      for (const auto &req : batch.requests) {
        // 先按片号合并单个切片，再用切片长度把它接到已读前缀。
        runningCrc = crc32c::combine(runningCrc, req.computeCombinedCrc32c(), req.logicalSize);
      }
    }

    // 交付本次范围序列的校验值，顺序读会继续与历史前缀合并。
    co_return runningCrc;
  }

  // 为已进入取数阶段的失败记一次状态码，保留错误供上层返回。
  Status recordFailedRead(const monitor::TagSet &readTag, Status status) const {
    // 在原表和读操作标签上追加失败原因，区分超时、过期和损坏。
    num_failed_blobs.addSample(
        /*val=*/1,
        readTag.newTagSet(monitor::TagKey::kStatusCode, StatusCode::toString(status.code())));
    // 返回原状态，避免统计路径改变调用者看到的错误。
    return status;
  }

  // 两个入口共用取数路径，根据快照决定本地复制或分步访问外置数据。
  CoTryTask<uint32_t> fetchRangesPayload(std::span<const BlobReadRange> ranges,
                                         std::optional<uint64_t> timeoutUs,
                                         const monitor::TagSet &readTag) {
    // 内联载荷在打开时已随快照保存在本地，无需刷新位置。
    if (snapshot_.meta.isInlineValue()) {
      // 快照须持有整个值，才能直接按对象绝对偏移复制。
      assert(snapshot_.data.size() == snapshot_.logicalSize);
      // 保持原范围和各自目标地址的配对关系。
      for (const auto &range : ranges) {
        // 空范围允许空目标，跳过指针运算和复制。
        if (range.size != 0) {
          // 将快照中对应字节直接写入调用方指定的区域。
          std::memcpy(range.dst, snapshot_.data.data() + range.offset, range.size);
        }
      }
      // 内联校验由打开阶段按配置完成，此处返回占位值供统一接口使用。
      co_return 0;
    }

    // 未指定或为零时取默认微秒数，并受客户端最大超时限制。
    const uint64_t resolvedTimeoutUs = client_.config_.resolveTimeout(timeoutUs);
    // 在刷新前启动本次调用的计时，使探测耗时计入读预算。
    const auto callDeadline = Deadline::fromTimeout(resolvedTimeoutUs);
    // 到刷新点时先确认位置，宽限期外的探测错误直接返回。
    CO_RETURN_ON_ERROR(co_await refreshSnapshotIfDue(resolvedTimeoutUs));
    // 结合刷新后的快照年龄和调用剩余时间限制后续读取。
    auto hddDeadline = computeHddDeadline(callDeadline);
    // 预算耗尽或快照过期时不再进入分步物理读。
    CO_RETURN_ON_ERROR(hddDeadline);
    // 整组范围共用算出的期限和读标签，逐步写入调用方缓冲区。
    co_return co_await readRangesFromHdd(ranges, *hddDeadline, readTag);
  }

  // 顺序读取至多一个目标容量的字节，仅在取数和必要校验成功后推进进度。
  CoTryTask<uint64_t> readNextImpl(std::span<uint8_t> dst, std::optional<uint64_t> timeoutUs) {
    // 与定位读共用原子标记，交换得到旧值为真说明已有读取占用该实例。
    if (inFlight_.exchange(true, std::memory_order_acq_rel)) {
      // 拒绝重入且不清除先到请求的标记，当前协程不接触游标。
      co_return makeError(StatusCode::kInvalidArg, "BlobReader does not support concurrent reads");
    }
    // 占用者跨协程等待保留资格，成功和错误退出时都发布状态并解除占用。
    SCOPE_EXIT { inFlight_.store(false, std::memory_order_release); };

    // 已到末尾或没有可写空间时不发起查询，也不改变累计校验。
    if (cursor_ >= snapshot_.logicalSize || dst.empty()) {
      // 零字节返回也可能来自空目标，游标仍停在原处。
      co_return 0;
    }
    // 读取量取目标容量和对象剩余字节中的较小者。
    const uint64_t toRead = std::min<uint64_t>(dst.size(), snapshot_.logicalSize - cursor_);

    // 非空顺序读取按表归入对象读取操作。
    const auto readTag = tableMetricTag(tableId_, "blob_read");
    // 计时对象跨越取数等待和末尾校验，退出作用域时记录耗时。
    monitor::ScopedLatencyWriter latTotal(overall_latency, readTag);
    // 一个外部调用只计一次操作，与内部分步数无关。
    num_ops.addSample(/*val=*/1, readTag);
    // 当前读器只涉及一个对象，跨块也只计一次。
    num_blobs.addSample(/*val=*/1, readTag);

    // 用当前游标构造单个对象范围，只写目标前部可读取的长度。
    const BlobReadRange range{.offset = cursor_, .dst = dst.data(), .size = toRead};
    // 等待整个切片完成，外置路径返回按逻辑顺序合好的切片校验值。
    auto sliceCrc = co_await fetchRangesPayload({&range, 1}, timeoutUs, readTag);
    // 取数失败时目标可能已被部分改写，不能据此推进顺序状态。
    if (sliceCrc.hasError()) {
      // 记录并返回失败，下一次顺序读仍从原游标开始。
      co_return makeError(recordFailedRead(readTag, std::move(sliceCrc.error())));
    }

    // 暂算读取后的偏移，等整值校验通过再写回成员。
    const uint64_t nextCursor = cursor_ + toRead;
    // 只有外置读取需要跨调用拼接校验，内联值已在打开时处理。
    if (!snapshot_.meta.isInlineValue()) {
      // 按本次实际追加的字节数把切片接到此前成功读取的前缀。
      const uint32_t nextCrc32c = crc32c::combine(runningCrc32c_, *sliceCrc, toRead);
      // 仅在完整覆盖对象且启用校验时比较记录中的整值校验值。
      if (nextCursor == snapshot_.logicalSize && client_.config_.verify_read_crc() &&
          nextCrc32c != snapshot_.meta.crc32) {
        // 校验不符时报告数据损坏，保持游标及历史校验值不变。
        co_return makeError(
            recordFailedRead(readTag,
                             Status(StatusCode::kDataCorruption,
                                    fmt::format("BlobKV CRC32C mismatch: actual={:08x}, expected={:08x}",
                                                nextCrc32c,
                                                snapshot_.meta.crc32))));
      }
      // 保存已接受的完整前缀，下一次读取可继续合并。
      runningCrc32c_ = nextCrc32c;
    }

    // 至此本次读已成功，才把下一次顺序起点推进到切片末端。
    cursor_ = nextCursor;
    // 成功字节按实际读取量统计，不包含目标中未用的尾部。
    data_bytes.addSample(toRead, readTag);
    // 返回有效字节数供库接口告知调用方。
    co_return toRead;
  }

  // 定位读先校验整组输入，成功后只写各目标，不更新顺序游标和累计校验。
  CoTryTask<Void> readRangesImpl(std::span<const BlobReadRange> ranges, std::optional<uint64_t> timeoutUs) {
    // 定位读也可能刷新快照，须与两个入口的其他在途读取互斥。
    if (inFlight_.exchange(true, std::memory_order_acq_rel)) {
      // 已有读取时立即报参数错误，由原占用者负责释放标记。
      co_return makeError(StatusCode::kInvalidArg, "BlobReader does not support concurrent reads");
    }
    // 从参数检查到异步取数结束均持有标记，任一返回路径都会清除它。
    SCOPE_EXIT { inFlight_.store(false, std::memory_order_release); };

    // 用对象内字节偏移记录源区间，单独排序以保留调用方顺序。
    std::vector<std::pair<uint64_t, uint64_t>> sourceSpans;
    // 用整数地址记录目标区间，检查不同范围是否会写到同一内存。
    std::vector<std::pair<uintptr_t, uintptr_t>> outputSpans;
    // 每个范围最多向两张区间表各贡献一项。
    sourceSpans.reserve(ranges.size());
    outputSpans.reserve(ranges.size());

    // 累计本次实际要求的字节数，供空请求判断和成功计量使用。
    uint64_t totalBytes = 0;
    // 先检查全部范围，避免先写入部分目标才发现后续参数无效。
    for (const auto &range : ranges) {
      // 先界定起点再比较剩余长度，避免直接相加溢出，空范围也不能越过末尾。
      if (range.offset > snapshot_.logicalSize || range.size > snapshot_.logicalSize - range.offset) {
        // 越界时连同出错区间和对象长度返回参数错误。
        co_return makeError(StatusCode::kInvalidArg,
                            fmt::format("readRanges range offset={} length={} exceeds blob size {}",
                                        range.offset,
                                        range.size,
                                        snapshot_.logicalSize));
      }
      // 非空范围必须有写入地址，零长度允许空指针。
      if (range.dst == nullptr && range.size != 0) {
        // 在本地拒绝无目标的读，避免后续复制访问空地址。
        co_return makeError(StatusCode::kInvalidArg, "readRanges non-empty destination buffer has null data");
      }
      // 汇总各段长度，区间之间未请求的空隙不计入读取量。
      totalBytes += range.size;
      // 空范围不占用源或目标字节，不参与重叠检查。
      if (range.size != 0) {
        // 保存右端不包含在内的源区间，允许相邻范围共用边界。
        sourceSpans.emplace_back(range.offset, range.offset + range.size);
        // 将目标首地址转换为整数供不同缓冲区统一排序比较。
        const auto begin = reinterpret_cast<uintptr_t>(range.dst);
        // 按写入长度构造对应的目标半开区间。
        outputSpans.emplace_back(begin, begin + range.size);
      }
    }
    // 源区间即使写往不同地址也必须互不重叠。
    if (hasOverlappingIntervals(&sourceSpans)) {
      // 发现重复覆盖的对象字节时拒绝整批范围。
      co_return makeError(StatusCode::kInvalidArg, "readRanges source ranges must not overlap");
    }
    // 独立检查目标别名，防止不同物理片段覆盖彼此的输出。
    if (hasOverlappingIntervals(&outputSpans)) {
      // 任何目标重叠都在发起读取前返回参数错误。
      co_return makeError(StatusCode::kInvalidArg, "readRanges destination buffers must not overlap");
    }

    // 空列表和全部为合法空范围的请求都无需取数。
    if (totalBytes == 0) {
      // 直接返回成功，不刷新快照也不计非空读。
      co_return Void{};
    }

    // 多范围读取沿用同一张表的对象读标签。
    const auto readTag = tableMetricTag(tableId_, "blob_read");
    // 计时覆盖整组取数，包含各步等待时间。
    monitor::ScopedLatencyWriter latTotal(overall_latency, readTag);
    // 多个范围合为一次调用计数。
    num_ops.addSample(/*val=*/1, readTag);
    // 所有范围来自同一个键，按一个对象采样。
    num_blobs.addSample(/*val=*/1, readTag);

    // 定位读只检查取数状态，即使范围覆盖整个对象也不拿拼接校验值与整值 CRC32C 比较。
    auto res = co_await fetchRangesPayload(ranges, timeoutUs, readTag);
    // 任一范围失败即报告整次调用失败，已写目标内容不保证完整。
    if (res.hasError()) {
      // 保留取数错误返回库接口，顺序读取状态未被修改。
      co_return makeError(recordFailedRead(readTag, std::move(res.error())));
    }

    // 所有目标都填满后才按请求总字节数记账。
    data_bytes.addSample(totalBytes, readTag);
    // 用成功状态表示整组完成，数据直接留在各调用方缓冲区。
    co_return Void{};
  }

  // 内层读器只借用客户端，库层读器另持运行时的共享引用。
  Client &client_;
  // 固定对象所属表，用于查询元数据、构造块号和标记读操作。
  const Uuid tableId_;
  // 保存打开时的表配置副本，后续探测沿用相同的键长与布局限制。
  const TableConfig tableConfig_;
  // 自持键名，使打开调用的字符串视图失效后仍可复查。
  const std::string blobKey_;
  // 保存逻辑属性、版本和内联数据或外置位置，搬迁时更新位置与版本。
  GetRsp snapshot_;
  // 记录最近确认快照有效的探测起点，刷新和过期共用此基准。
  SteadyClock::time_point lastVerifiedAt_{};
  // 初始允许刷新，确认键消失或版本不再适用后停止续期。
  bool stale_ = false;
  // 可选的单调时间来源，未提供时使用系统稳态时钟。
  std::function<SteadyClock::time_point()> clock_;
  // 下一次顺序读取的对象字节偏移，初始从头读。
  uint64_t cursor_ = 0;
  // 从零累计已成功顺序读取的外置前缀校验值。
  uint32_t runningCrc32c_ = 0;
  // 两个读取入口共享的占用位，仅用于拒绝重入，其他访问仍需调用方协调。
  std::atomic<bool> inFlight_{false};
};

// 接管打开阶段构建的唯一实现，保留快照和客户端引用。
BlobReader::BlobReader(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

// 析构时释放实现持有的快照，借用的客户端继续由外部管理。
BlobReader::~BlobReader() = default;
// 移动构造只转交实现所有权，已读前缀随之保留。
BlobReader::BlobReader(BlobReader &&) noexcept = default;
// 移动赋值替换目标的旧实现，源读器不再持有快照。
BlobReader &BlobReader::operator=(BlobReader &&) noexcept = default;

// 从快照读取对象总长度，外置值无需先下载。
uint64_t BlobReader::size() const noexcept { return impl_->snapshot_.logicalSize; }
// 用已提交的顺序游标计算剩余量，失败读取不会消耗它。
uint64_t BlobReader::remaining() const noexcept { return impl_->snapshot_.logicalSize - impl_->cursor_; }
// 对外提供记录中的整值校验，独立于当前已读前缀。
uint32_t BlobReader::crc32c() const noexcept { return impl_->snapshot_.meta.crc32; }
// 返回快照标签的只读引用，避免每次查询都复制整张表。
const std::map<std::string, std::string> &BlobReader::tags() const noexcept { return impl_->snapshot_.meta.tags; }

// 为库层提供顺序读任务，目标内存由调用方保持到任务完成。
CoTryTask<uint64_t> BlobReader::readNext(std::span<uint8_t> dst, std::optional<uint64_t> timeoutUs) {
  // 将目标和可选微秒超时交给持有游标的实现。
  return impl_->readNextImpl(dst, timeoutUs);
}

// 为库层提供多范围定位读任务，结果通过各范围的目标地址交付。
CoTryTask<Void> BlobReader::readRanges(std::span<const BlobReadRange> ranges, std::optional<uint64_t> timeoutUs) {
  // 透传借用的范围视图，由实现统一校验后再取数。
  return impl_->readRangesImpl(ranges, timeoutUs);
}

void BlobReader::TEST_setClock(std::function<SteadyClock::time_point()> clock) {
  impl_->clock_ = std::move(clock);
  impl_->lastVerifiedAt_ = impl_->now();
}

// 打开单键快照，分别返回错误、未命中或可按需读取的读器。
CoTryTask<std::optional<BlobReader>> Client::openBlob(Uuid table,
                                                      std::string_view key,
                                                      std::optional<uint64_t> timeout_us,
                                                      const TableConfig &tableConfig) {
  // 从第一次元数据查询开始计龄，不能把等待时间额外加到宽限期。
  const auto probeStart = SteadyClock::now();
  // 请求自持键名，但命中后还会从原视图复制键名，调用方须保留其存储直到打开完成。
  const GetReq req{.key = std::string(key)};
  // 仅保留内联载荷，外置对象只取记录和位置，暂不按整值安排硬盘读。
  auto prepared = co_await prepareBatchGetImpl(table, {&req, 1}, ReadPayloadMode::kInlineOnly, timeout_us, tableConfig);
  // 本地完成阶段按配置校验并复制内联值，外置值已有元数据响应。
  auto results = tryCompleteBatchGetLocally(&prepared);
  // 此模式不会创建外置读计划，因此本地完成必有结果数组。
  assert(results.has_value());
  // 先传播键校验、元数据查询或内联校验的错误。
  CO_RETURN_ON_ERROR(results->front());
  // 成功但无对象表示键缺失或已删除，零字节对象仍能打开。
  if (!results->front()->has_value()) {
    // 将未命中作为成功的空可选值返回给库层。
    co_return std::nullopt;
  }
  // 确认命中后才分配读器实现，其余进度字段沿用初始值。
  std::unique_ptr<BlobReader::Impl> readerImpl(new BlobReader::Impl{
      // 只保存客户端引用，后续取数仍通过该实例访问存储。
      .client_ = *this,
      // 固定本次查询的表，防止同名键跨表混用。
      .tableId_ = table,
      // 复制表配置，避免后续刷新借用打开参数的生命周期。
      .tableConfig_ = tableConfig,
      // 保存独立键名供刷新和缺块复查再次查询。
      .blobKey_ = std::string(key),
      // 将单键响应连同版本和可能存在的内联字节移入快照。
      .snapshot_ = std::move(**results->front()),
      // 以打开探测起点初始化首次刷新和到期时间的计算基准。
      .lastVerifiedAt_ = probeStart,
  });
  // 把实现的唯一所有权交给返回的读器，供库层移动接收。
  co_return BlobReader(std::move(readerImpl));
}

}  // namespace hf3fs::blob_kv
