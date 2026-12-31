#pragma once

#include <folly/experimental/coro/Baton.h>
#include <folly/small_vector.h>
#include <utility>

#include "chunk_engine/src/cxx.rs.h"
#include "common/net/ib/IBSocket.h"
#include "common/serde/CallContext.h"
#include "common/utils/Duration.h"
#include "fbs/storage/Common.h"
#include "storage/store/ChunkHolder.h"

namespace hf3fs::storage {

// 单笔读反向引用所属批次，以便回报完成并读取统一校验策略。
class BatchReadJob;
// 目标由外部持有，读段统计只需借用目标指针。
class StorageTarget;
// 命中时任务通过共享指针留住整块缓存内容。
struct HotChunkCacheEntry;

// 一笔逻辑读绑定一个请求和结果槽，可由多个物理读段共同完成。
class AioReadJob {
 public:
  // 调用方须让请求、结果和父批次存活到这笔读结束。
  AioReadJob(const ReadIO &readIO, IOResult &result, BatchReadJob &batch);

  // 读取客户端给出的块键、范围及返回数据的方式。
  auto &readIO() { return readIO_; }
  // 允许准备阶段写版本信息，完成阶段再填长度和校验值。
  auto &result() { return result_; }
  // 由切片中的任务找到共享批次，例如出队时更新计时起点。
  auto &batch() { return batch_; }
  // 将引擎准备出的块、缓冲和分段进度交给后续执行阶段。
  auto &state() { return state_; }

  // Each segment owns one SQE/CQE. The parent and its ChunkHolder remain alive
  // until every segment completes, including when another segment fails.
  // 一个段对应对齐读区间与一个物理区间的交集，所有偏移和长度均按字节计。
  struct ReadSegment {
    // 完成项经此借用指针找到父任务，所有段共用一次任务完成通知。
    AioReadJob *job = nullptr;
    // 借用块分配器的普通或直读描述符，负一表示尚未绑定。
    int fd = -1;
    // 段在底层文件中的绝对起点，已包含物理区间的基址。
    uint64_t offset = 0;
    // 相对于本次对齐读缓冲起点的位置，供乱序读直接写入。
    uint32_t bufferOffset = 0;
    // 提交给内核的读取长度，可能包含块尾之外的对齐部分。
    uint32_t length = 0;
    // 本段必须读足的字节数，取段尾与块有效末尾中较早者作为终点。
    uint32_t requiredLength = 0;
    // 向量描述符随段保存，供异步读及暂忙重提使用。
    struct iovec iovec {};
  };

  // 引擎填好块长后裁剪请求并算出首尾需要额外读的字节数。
  void updateReadLength();
  // Called after the final read range and buffer are known (including cache expansion).
  // 按最终物理布局建立读段，覆盖不足时返回元数据错误。
  Result<Void> prepareReadSegments();
  // The requested bytes, valid after the read completes and before cache entries are released.
  // 借用客户端可见的数据区，自动排除对齐和整块扩读的额外字节。
  std::string_view buffer() const;
  // 命中时有效数据从注册缓冲起点开始，须在释放 cacheEntry 前切出传输区间。
  net::RDMABuf rdmaBuffer(uint32_t length) const;

  // 接收有效字节数或错误，校验通过与否最终都要通知批次。
  void setResult(Result<uint32_t> lengthInfo);
  // 从块内联数据中复制请求区间，再走统一的结果收尾。
  void setInlineResult(std::string_view inlineData);
  // 使用已命中的缓存内容，按需先复制到网络传输缓冲。
  void setCachedResult();

  // Expand the aligned read range to cover the whole chunk (for hot chunk cache population):
  // the AioReadWorker then reads the full chunk into the local buffer in one shot, while the
  // client-visible data range is unchanged. Must be called after `updateReadLength` and
  // before buffer allocation. `setResult` verifies the full content against the whole-chunk
  // checksum instead of the per-fragment checksums.
  // 将待填充缓存的读扩到整块，保留原请求对应的有效长度。
  void expandForCachePopulate();

  // valid after `updateReadLength`
  // 从请求起点退回额外读取的头部，得到块内对齐起点。
  uint32_t alignedOffset() const { return readIO_.offset - state_.headLength; }
  // valid after `updateReadLength`
  // 用前缀、有效区及后缀之和确定所需的对齐缓冲字节数。
  uint32_t alignedLength() const { return state_.headLength + state_.dataLength + state_.tailLength; }

  // 各段统计延迟时共用同一笔逻辑读的起点。
  auto startTime() const { return startTime_; }
  // 分段成功后、首段入环前开始计时，跨轮续排沿用这一时间。
  void resetStartTime() { startTime_ = RelativeTime::now(); }

  // The returned view borrows the inline data held by this job.
  // 查询块内嵌字节，返回的视图不能脱离块持有者使用。
  std::optional<std::string_view> inlineData() const {
    // 元数据准备失败时可能没有块，先检查再跨语言取数据。
    if (auto chunk = state_.chunkHolder.chunk()) {
      // 通过引擎接口借用块中的内联区，不复制底层内容。
      auto inlineData = chunk->raw_inline_data();
      // 空切片按无内联数据处理，交给其余读路径判断。
      if (!inlineData.empty()) {
        // 按明确字节数构造视图，数据中的零字节也属于内容。
        return std::string_view{(const char *)inlineData.data(), inlineData.size()};
      }
    }
    // 无块或内联区为空时不走内联完成路径。
    return std::nullopt;
  }

  // 判断元数据是否提供分片校验数组，是否启用还取决于批次策略。
  bool hasFragmentChecksums() const {
    // 仅在块有效时才访问其校验元数据。
    if (auto chunk = state_.chunkHolder.chunk()) {
      // 数组非空才有可用于分片校验的基准值。
      return !chunk->raw_fragment_checksums().empty();
    }
    // 缺少块时不能据此选用分片对齐。
    return false;
  }

 private:
  // 给分片校验提供含请求前后额外字节的缓冲视图。
  std::string_view alignedBuffer() const;
  // 按分片拼接响应校验值，发现不一致时就地改写长度结果。
  void checkFragmentChecksums(Result<uint32_t> &lengthInfo, bool verifyAllFragments, std::string_view buf);
  // 上报带算法类型的校验值差异，同一任务只保留首个事件。
  void reportChecksumMismatch(std::string_view scope,
                              const ChecksumInfo &expectedChecksum,
                              const ChecksumInfo &actualChecksum) noexcept;
  // 原始分片校验值以固定宽度十六进制写入同类事件。
  void reportChecksumMismatch(std::string_view scope, uint32_t expectedChecksum, uint32_t actualChecksum) noexcept;

  // 借用原请求，物理扩读不得改变其中的逻辑偏移与长度。
  const ReadIO &readIO_;
  // 引用调用方按请求下标分配的结果，完成后无需重新排序。
  IOResult &result_;
  // 借用父批次，最后一次完成通知可能让调用协程销毁它。
  BatchReadJob &batch_;
  // 每笔读独有的准备与执行状态，物理段由同一工作任务推进。
  struct State {
    // 持有本地注册缓冲区间，直接构造响应的内联读可不分配。
    net::RDMABuf localbuf{};
    // 指向路由选出的目标，默认空值使无目标时可跳过目标级统计。
    StorageTarget *storageTarget = nullptr;
    // 普通读随持有者释放引擎引用，转发读可借用提交上下文中的块。
    ChunkHolder chunkHolder{};
    // set when the read hits the hot chunk cache; the shared_ptr keeps the cached data alive
    // even if the entry is evicted from the cache while this job is in flight.
    // 保留命中快照，响应复制和传输源准备完成后才可解除引用。
    std::shared_ptr<const HotChunkCacheEntry> cacheEntry{};
    // 常见单段直接存放，提交后必须保持所有段地址稳定。
    folly::small_vector<ReadSegment, 1> readSegments{};
    // 跨轮累计已结算段数，暂忙后重排的段暂不计入。
    size_t finishedReadSegments = 0;
    // 初值为成功，任何段的终止错误都会阻止返回成功长度。
    Result<Void> readResult{Void{}};
    // 对齐起点到请求起点的字节差，扩读整块时等于请求偏移。
    SERDE_STRUCT_FIELD(headLength, uint32_t{});
    // 请求与块有效范围的交集长度，决定最终交付字节数。
    SERDE_STRUCT_FIELD(dataLength, uint32_t{});
    // 有效区末端到对齐终点的字节差，可能包含块外填充区。
    SERDE_STRUCT_FIELD(tailLength, uint32_t{});
    // 由目标配置选择普通文件描述符，默认使用直接读描述符。
    SERDE_STRUCT_FIELD(useBufferIO, false);
    // 引擎元数据中的块有效字节数，用于裁剪读和限定整块校验。
    SERDE_STRUCT_FIELD(chunkLen, uint32_t{});
    // 引擎提供的整块校验基准，含算法类型及转换后的校验值。
    SERDE_STRUCT_FIELD(chunkChecksum, ChecksumInfo{});
    // 标记为缓存填充而扩读的任务，整块校验失败会清除此标记。
    SERDE_STRUCT_FIELD(cachePopulate, false);
    // 准备阶段的独立结果，失败任务无需提交磁盘读也要完成。
    SERDE_STRUCT_FIELD(preparedResult, Result<Void>{Void{}});
  } state_;
  // 编译期检查状态可序列化，供诊断输出访问已声明字段。
  static_assert(serde::Serializable<State>);
  // A single read may span many corrupt fragments. One structured incident is
  // enough to identify the affected read and avoids an event burst.
  // 两个上报重载共用去重标记，后续坏片仍可累计失败次数。
  bool checksumMismatchReported_ = false;
  // 物理读开始前设置，独立于批次排队和完成计时。
  RelativeTime startTime_{};
};

// 把多个切片和读线程池直接完成的任务汇合到一次协程唤醒。
class BatchReadJob {
 public:
  // 按同一下标借用请求和响应数组，调用方应提供足够的结果槽。
  BatchReadJob(std::span<const ReadIO> readIOs, std::span<IOResult> results, ChecksumType checksumType);
  // 可靠转发用单元素批次复用相同的整块回读与校验流程。
  BatchReadJob(const ReadIO &readIO, StorageTarget *target, IOResult &result, ChecksumType checksumType)
      : BatchReadJob(std::span(&readIO, 1), std::span(&result, 1), checksumType) {
    // 单笔构造时直接绑定转发目标，无需再从批量路由中查找。
    jobs_.back().state().storageTarget = target;
  }
  // 仅等待非空批次的全部逻辑读结束，调用方仍须逐项检查 lengthInfo 并处理传输。
  CoTask<void> complete() { co_await baton_; }
  // 返回逻辑请求数，拆分切片和统计完成均以此为准。
  size_t size() const { return jobs_.size(); }
  // 把需要随响应携带的有效数据复制进各自的结果缓冲。
  void copyToAllocatedBuffers();
  // 准备响应并组装远端写列表，返回成功加入列表的字节数。
  size_t addBufferToBatch(serde::CallContext::RDMATransmission &batch);
  // Call after completion and once all response buffers and RDMA sources are prepared.
  // 读结果及传输源脱离缓存后，批量释放各任务持有的共享引用。
  void releaseCacheEntries();
  // 每笔任务只能调用一次，计数到齐后唤醒等待协程。
  void finish(AioReadJob *job);
  // 返回请求指定的响应校验算法，可能与块上记录的算法不同。
  auto checksumType() const { return checksumType_; }
  // 查询强制重算标志，是否能核对内容还取决于分片基准和请求覆盖范围。
  bool recalculateChecksum() const { return recalculateChecksum_; }
  // 强制校验请求和转发回读可在派发前打开重算。
  void setRecalculateChecksum(bool value = true) { recalculateChecksum_ = value; }
  // 查询全片核验标志，即使此处为假，强制重算也能让 setResult 逐片复核。
  bool verifyAllFragments() const { return verifyAllFragments_; }
  // 普通批读重试或配置要求时开启，非分片路径也会据此复核整块请求。
  void setVerifyAllFragments(bool value = true) { verifyAllFragments_ = value; }
  // 查询分片校验开关，读范围对齐与完成阶段都依赖它。
  bool checkFragmentChecksums() const { return checkFragmentChecksums_; }
  // 服务端在引擎计算对齐范围前设置策略，关闭时改用普通对齐。
  void setCheckFragmentChecksums(bool value = true) { checkFragmentChecksums_ = value; }
  // 转发路径通过首项设置借用块和本地缓冲，要求批次非空。
  auto &front() { return jobs_.front(); }
  // 只读调用方可在非空批次中查看首项。
  auto &front() const { return jobs_.front(); }
  // 最后完成的任务原子读取批次计时起点。
  auto startTime() const { return startTime_.load(); }
  // 每个切片出队都可能覆盖起点，原子写允许不同工作线程同时更新。
  void resetStartTime() { startTime_ = RelativeTime::now(); }

 private:
  // 允许迭代器直接按下标访问批次内部任务数组。
  friend class AioReadJobIterator;
  // 批次拥有任务对象，派发后不再扩容，以保持读段反向指针有效。
  std::vector<AioReadJob> jobs_;
  // 一次性完成通知，可先于调用方进入等待而发出。
  folly::coro::Baton baton_;
  // 跨工作线程和读线程池累计逻辑完成数，初始为零。
  std::atomic<uint64_t> finishedCount_{};
  // 构造时开始计时，未进入工作队列的批次沿用初始值。
  std::atomic<RelativeTime> startTime_ = RelativeTime::now();
  // 各结果槽共用的响应算法在构造后不再变化。
  const ChecksumType checksumType_;
  // 强制校验请求和转发回读会置位，普通请求默认关闭。
  bool recalculateChecksum_ = false;
  // 两个复核标志都关闭时，多片读可直接拼入完整覆盖片的已存校验值。
  bool verifyAllFragments_ = false;
  // 默认允许使用已有分片校验元数据，服务端可在准备前覆盖。
  bool checkFragmentChecksums_ = true;
};

// 可按值排队的非拥有游标，用半开区间把一个批次分配给多个消费者。
class AioReadJobIterator {
 public:
  // 批读有缓存命中且命中项的对齐长度合计不超过 1 MiB 时用 Uncached，把命中项留给读线程池。
  enum class Filter { All, Uncached };

  // 默认空批次指针用作工作线程的退出标记。
  AioReadJobIterator() = default;
  // 整批遍历从零开始，供准备、响应处理和单笔转发使用。
  AioReadJobIterator(BatchReadJob *batch)
      : batch_(batch),
        // 固定遍历终点，后续推进只改变当前下标。
        end_(batch->jobs_.size()) {}
  // 从指定起点选择最多给定数量的任务，再应用命中过滤。
  AioReadJobIterator(BatchReadJob *batch, uint32_t start, uint32_t size, Filter filter = Filter::All)
      : batch_(batch),
        // 起点采用原批次下标，跳过命中项不会扩展切片。
        begin_(start),
        // 最后一片可能不足指定大小，将右开边界截到批次末尾。
        end_(std::min((uint32_t)batch->jobs_.size(), start + size)),
        // 保存过滤策略以便每次前进后继续跳过命中项。
        filter_(filter) {
    // 构造时就跳过开头的命中项，使全命中的切片无需入队。
    skipCachedJobs();
  }

  // 仅在当前下标仍处于切片内时才可解引用。
  operator bool() const { return begin_ < end_; }
  // 通过批次指针判断停机标记，普通切片耗尽后仍指向批次。
  bool isNull() const { return batch_ == nullptr; }
  // 借用当前任务，写入的结果直接留在原批次。
  AioReadJob &operator*() { return batch_->jobs_[begin_]; }
  // 提供当前任务地址，调用者须先排除空标记和耗尽状态。
  AioReadJob *operator->() { return &batch_->jobs_[begin_]; }
  // 后置递增返回旧任务地址，并将游标移到下一个应由本切片处理的位置。
  AioReadJob *operator++(int) {
    // 取出当前指针后推进一个原始下标，保留旧任务供调用方处理。
    auto *job = &batch_->jobs_[begin_++];
    // 跳过连续命中项，防止工作线程和读线程池重复完成同一任务。
    skipCachedJobs();
    // 返回推进前的任务，后续完成它不会影响游标取值。
    return job;
  }

  // 工作器出队时读取切片自身的排队计时起点。
  auto startTime() const { return startTime_; }
  // 允许重新设置切片计时，不改变批次或单笔读的计时。
  auto resetStartTime() { startTime_ = RelativeTime::now(); }

 private:
  // 按过滤策略找到当前切片内首个需要工作器处理的任务。
  void skipCachedJobs() {
    // 仅在命中项由其他执行路径负责时才过滤。
    if (filter_ == Filter::Uncached) {
      // 先检查右边界再访问任务，连续命中可以一直跳到切片末尾。
      while (begin_ < end_ && batch_->jobs_[begin_].state().cacheEntry) {
        // 每跳过一项只推进游标，其完成计数由读线程池负责。
        ++begin_;
      }
    }
  }

  // 借用批次地址，默认空值仅用于停止通知。
  BatchReadJob *batch_ = nullptr;
  // 下一笔待访问任务的原始下标，从零或切片起点开始。
  uint32_t begin_ = 0;
  // 切片右开边界，达到此值就不再解引用批次数组。
  uint32_t end_ = 0;
  // 默认不过滤缓存命中，工作器也能直接完成这类任务。
  Filter filter_ = Filter::All;
  // 切片构造时取时间，随迭代器副本一起进入队列。
  RelativeTime startTime_ = RelativeTime::now();
};

}  // namespace hf3fs::storage
