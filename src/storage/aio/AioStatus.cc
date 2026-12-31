#include "storage/aio/AioStatus.h"

#include <chrono>
#include <thread>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "storage/aio/BatchReadJob.h"

namespace hf3fs::storage {
namespace {

// 声明在途数量分布，本文件的回收循环未向它采样。
monitor::DistributionRecorder inflightNum("storage.aio.inflight");
// 只统计未读足必需字节的完成项，提交失败和待重排的暂忙项另计。
monitor::CountRecorder aioReadFailCount{"storage.aio.fail_count"};
// 以读返回值的相反数分组，短读也会进入这一统计。
monitor::CountRecorder aioReadEIOCount{"storage.aio.eio_count"};
// 记录完成项返回暂忙而要重排的段数。
monitor::CountRecorder aioReadEAGAINCount{"storage.aio.eagain_count"};

// 覆盖一次收集过程，包括同步完成的缓存和内联任务。
monitor::OperationRecorder ioCollectRecorder{"storage.io_collect"};

// 统计向内核提交的调用，接收至少一段才标为成功。
monitor::OperationRecorder ioSubmitRecorder{"storage.io_submit"};
// 按实际接收的段数采样，部分提交只计已接收前缀。
monitor::DistributionRecorder ioSubmitSize("storage.io_submit.size");
// 保留提交循环分布声明，当前重试路径未向它采样。
monitor::DistributionRecorder ioSubmitLoop("storage.io_submit.loop");
// 保留无效描述符计数声明，当前提交错误走统一结算。
monitor::CountRecorder ioSubmitBadFd("storage.io_submit.badfd_count");
// 每轮终止提交错误在清理时计一次，多个失败段共用一次计数。
monitor::CountRecorder ioSubmitError("storage.io_submit.error_count");
// 记录等待完成队列的调用结果，与各读段是否成功分开统计。
monitor::OperationRecorder ioGetEventsRecorder{"storage.io_getevents"};
// 每次采样包括本轮取出的全部完成项，也包含待重试项。
monitor::DistributionRecorder ioGetEventsSize("storage.io_getevents.size");

// 把单段终态汇入所属任务，最后一个段负责交付整笔结果。
void finishReadSegment(AioReadJob &job) {
  // 同一任务的段由同一个消费者结算，计数保存在任务内以跨轮累积。
  auto &state = job.state();
  // 已失败的段也要计数，未收齐前不能唤醒批次并释放其他段。
  if (++state.finishedReadSegments == state.readSegments.size()) {
    // 全部段都未留下错误时才交付有效数据长度。
    if (state.readResult) {
      // 交给校验阶段的是裁到块尾的请求长度，不能累加各段实际读回的字节数。
      job.setResult(state.dataLength);
    } else {
      // 转交累计错误，调用后任务及所属段都可能随批次销毁。
      job.setResult(makeError(std::move(state.readResult.error())));
    }
    // The final completion can destroy the entire batch, including this segment.
  }
}

// 将完成项的字节数或负错误码转换成单段结果，再推进任务完成计数。
void setReadSegmentResult(AioReadJob::ReadSegment &segment, int64_t res) {
  // 通过提交时保存的反向指针找到逻辑读，无需依赖完成顺序。
  auto &job = *segment.job;
  // 各段共用同一个错误槽，成功段不会清掉先前失败。
  auto &state = job.state();
  // 在任务完成前借用目标，用于记录实际磁盘读量或失败标签。
  auto storageTarget = state.storageTarget;
  // 块内补读字节也要读足，只有越过块尾的对齐部分允许短读。
  if (res >= segment.requiredLength) {
    // 绑定目标后按磁盘统计成功段，即使同一任务的其他段失败也不撤销。
    if (storageTarget != nullptr) {
      // 按实际返回字节数计量，延迟从该任务开始排段时算起。
      storageTarget->recordRealRead(res, RelativeTime::now() - job.startTime());
    }
  } else {
    // 缺少目标时仍记录一次失败，但无法按磁盘分组。
    if (storageTarget == nullptr) {
      aioReadFailCount.addSample(1);
    } else {
      // 从目标取得磁盘标签，使同盘不同目标的失败归入同一组。
      aioReadFailCount.addSample(1, storageTarget->tag());
    }
    XLOGF(ERR,
          "read segment failed: {}, state: {}, fd: {}, offset: {}, length: {}, result: {}",
          job.readIO(),
          state,
          segment.fd,
          segment.offset,
          segment.length,
          res);
    // 负返回值取反得到错误号，非负短读也按相同规则打标签。
    aioReadEIOCount.addSample(1, monitor::instanceTagSet(std::to_string(-res)));
    // 保留首次磁盘读失败详情，若之前只有资源忙则以磁盘失败为准。
    if (state.readResult || state.readResult.error().code() != StorageCode::kChunkReadFailed) {
      // 必需范围短读和未重排的负值都报块读失败，普通批读会据此将对应磁盘路径列入下线集合。
      state.readResult = makeError(StorageCode::kChunkReadFailed,
                                   fmt::format("read result: {}, required: {}", res, segment.requiredLength));
    }
  }
  // 成功和失败都只结算一次，调用后不再访问当前段。
  finishReadSegment(job);
}

}  // namespace

// 任务退出时释放环，提交失败路径可能已提前关闭它。
IoUringStatus::~IoUringStatus() {
  // 建环未成功或已关闭时跳过释放。
  if (ringInitialized_) {
    // 交由 liburing 解除队列映射并关闭环。
    ::io_uring_queue_exit(&ring_);
  }
}

// 用保存的容量创建新环，向初始化和故障恢复路径返回原始状态。
int IoUringStatus::openRing() {
  // 重建时先清空旧结构，避免沿用已关闭环的队列指针。
  ring_ = {};
  // 用收集上限申请队列深度，建环标志传零。
  auto ret = ::io_uring_queue_init(maxEvents_, &ring_, 0);
  // 只有返回零才允许后续准备请求或析构关闭。
  ringInitialized_ = ret == 0;
  return ret;
}

// 首次建环失败会阻止当前任务进入消费循环。
Result<Void> IoUringStatus::init(uint32_t maxEvents) {
  // 保存深度，故障后重建仍沿用同一上限。
  maxEvents_ = maxEvents;
  // 在向工作器报告初始化完成之前建立内核队列。
  auto ret = openRing();
  // 非零建环结果连同请求深度一起反馈给启动方。
  if (UNLIKELY(ret != 0)) {
    auto msg = fmt::format("init io uring failed: {}, maxEvents {}", ret, maxEvents);
    XLOG(ERR, msg);
    // 将底层建环错误封装为配置无效，交由工作器汇总。
    return makeError(StatusCode::kInvalidConfig, std::move(msg));
  }
  // 一轮最多保存一个环深度的段指针，预留空间供反复收集使用。
  submittingSegments_.reserve(maxEvents_);

  return Void{};
}

// 为一个物理区段登记在途状态，并把目标缓冲地址写入提交项。
void IoUringStatus::prepareSegment(AioReadJob::ReadSegment &segment) {
  // 尚未交给内核的段也要占用本轮容量。
  ++inflight_;
  // 先按顺序登记指针，使建环失败时也能逐段返回错误。
  submittingSegments_.push_back(&segment);
  // 已有终止错误时只保留结算记录，避免访问不可用的环。
  if (submissionError_ != 0) {
    return;
  }
  // 从当前线程的环取得一个空提交项。
  auto *sqe = ::io_uring_get_sqe(&ring_);
  // 收集上限和回收后的重排应保证此处有足够槽位。
  assert(sqe != nullptr);
  // 以对齐缓冲起点加段内存偏移，让各段落在连续的逻辑位置。
  segment.iovec.iov_base = segment.job->state().localbuf.ptr() + segment.bufferOffset;
  // 读入整个交集，允许包含超过块有效末尾的对齐字节。
  segment.iovec.iov_len = segment.length;
  // 用段内常驻的单个向量描述目标，按文件绝对字节偏移读取。
  ::io_uring_prep_readv(sqe, segment.fd, &segment.iovec, 1, segment.offset);
  // 完成队列原样带回段指针，段数组在回收前不能搬移。
  ::io_uring_sqe_set_data(sqe, &segment);
}

// 在环容量内逐个处理任务，跨轮保留一笔尚未排完的读。
void IoUringStatus::collect() {
  // 收集耗时包含重建、同步返回以及准备提交项的工作。
  auto recordGuard = ioCollectRecorder.record();
  // 上轮终止错误已关闭环时，在接纳新段前尝试恢复。
  if (UNLIKELY(!ringInitialized_)) {
    // Retry initialization before assigning any new segments to a previously failed ring.
    // 保存重建结果，失败时仍能通过统一结算路径完成磁盘任务。
    submissionError_ = openRing();
    // 重建失败后仍遍历切片，无需磁盘的任务照常完成，物理段只登记待结算指针。
    if (submissionError_ != 0) {
      XLOGF(ERR, "io_uring reinitialization failed: {}", submissionError_);
    }
  }
  // 容量用尽就留待下一轮，游标和待排任务都耗尽则结束切片。
  while (availableToSubmit() && hasUnfinishedBatchReadJob()) {
    // 只有上一笔的全部段都已排好，才从迭代器取新任务。
    if (pendingJob_ == nullptr) {
      // 先推进游标并跳过由读线程池负责的命中项，再处理可能立即结束的任务。
      auto &job = *iterator_++;
      // 元数据准备已失败时禁止继续读取块或缓冲区。
      if (UNLIKELY(!job.state().preparedResult)) {
        // 把准备错误直接交给该请求的结果槽，不消耗环容量。
        job.setResult(makeError(std::move(job.state().preparedResult.error())));
        continue;
      }
      // 块自身携带数据时无需向内核提交读。
      if (auto inlineData = job.inlineData()) {
        // 趁块仍被持有，复制内联有效区并完成校验。
        job.setInlineResult(*inlineData);
        continue;
      }
      // 未由读线程池分担的缓存命中在当前线程完成。
      if (job.state().cacheEntry) {
        // 从缓存构造返回数据并参与同一批次完成计数。
        job.setCachedResult();
        continue;
      }
      // 请求在块尾之外等情况下没有有效字节，无需生成物理段。
      if (job.state().dataLength == 0) {
        // 成功返回零字节，仍经过统一结果处理。
        job.setResult(0);
        continue;
      }
      // 按最终对齐范围与块的物理布局求交，生成稳定的段数组。
      auto prepared = job.prepareReadSegments();
      // 布局缺失或覆盖不足时不提交任何残缺的读。
      if (UNLIKELY(!prepared)) {
        // 把分段失败作为本笔读错误，其余任务继续收集。
        job.setResult(makeError(std::move(prepared.error())));
        continue;
      }
      // 从首次排段前开始计量这笔任务的实际读延迟。
      job.resetStartTime();
      // 保留当前任务地址，即使本轮容量不足也能继续排段。
      pendingJob_ = &job;
      // 新任务从首段开始，续排任务不会重置此下标。
      nextSegment_ = 0;
    }

    // 每次只准备一个段并推进游标，下一轮从未排段继续。
    prepareSegment(pendingJob_->state().readSegments[nextSegment_++]);
    // 数组末尾表示全部段已准备，实际完成还要等待回收。
    if (nextSegment_ == pendingJob_->state().readSegments.size()) {
      // 解除待排指针，让下一次循环可取新任务。
      pendingJob_ = nullptr;
    }
  }
  // 收集过程结束即可记成功，单笔错误已另写入结果。
  recordGuard.succ();
}

// 将无法提交的剩余段逐一结算，避免释放仍可能被环引用的内存。
void IoUringStatus::finishFailedSubmission() {
  // 没有终止错误或仍有内核已接收的段时推迟清理。
  if (submissionError_ == 0 || inflight_ != submittingSegments_.size()) {
    return;
  }
  // A terminal submit error may leave published SQEs in the ring. First drain
  // every successfully submitted request, then close the ring before releasing
  // any queued segment or its owning job. A later batch must use a fresh ring.
  // 重建失败时没有可关闭的环，直接进入错误分发。
  if (ringInitialized_) {
    // 先销毁可能残留提交项的环，再允许任务完成并释放缓冲。
    ::io_uring_queue_exit(&ring_);
    // 明确旧环已失效，使下一轮收集重新建环。
    ringInitialized_ = false;
  }
  // 同一轮提交故障只记一次，避免随段数重复放大。
  ioSubmitError.addSample(1);
  // 此时剩余段都不会再产生完成项，统一清掉在途计数。
  inflight_ = 0;
  // 只结算本轮未提交段，跨轮任务还要等 pendingJob_ 中尚未排入的段。
  for (auto segment : submittingSegments_) {
    // 在可能触发最后一次完成前取出所属任务。
    auto &job = *segment->job;
    // 只给尚无错误的任务写资源忙，保留先前磁盘读失败。
    if (job.state().readResult) {
      // 提交层错误报资源忙，普通批读不会仅凭此错误将磁盘列入下线集合。
      job.state().readResult =
          makeError(StorageClientCode::kResourceBusy, fmt::format("io_uring unavailable: {}", submissionError_));
    }
    // 补齐当前段的完成计数，此后不得再解引用该段。
    finishReadSegment(job);
  }
  // 清掉已结算的借用指针，保留容器容量。
  submittingSegments_.clear();
  // 故障已传入任务，下轮可以重新尝试建环。
  submissionError_ = 0;
  // 下一轮从零开始计算连续无进展次数。
  noProgressSubmits_ = 0;
}

// 解释提交调用的返回值，区分接收进度和需要退避的暂时失败。
void IoUringStatus::handleSubmitResult(int ret) {
  // 正数表示内核接收了列表前缀，尚不说明读取成功。
  if (ret > 0) {
    // 只要接收了新段就重新计算重试预算。
    noProgressSubmits_ = 0;
    // 用实际接收数记录本次提交规模。
    ioSubmitSize.addSample(ret);
    // 接收数少于待提交数时保留剩余部分并记录部分提交。
    if (UNLIKELY(ret != static_cast<int>(submittingSegments_.size()))) {
      XLOGF(WARNING,
            "io_uring partial submit: submitted {} of {}, inflight {}",
            ret,
            submittingSegments_.size(),
            inflight_);
    }
    // 仅移除已接收的指针，在途计数要等完成项返回才扣减。
    submittingSegments_.erase(submittingSegments_.begin(), submittingSegments_.begin() + ret);
    return;
  }
  // 零进展、信号中断和暂忙允许有限次重试，其他负值直接终止。
  if (ret == 0 || ret == -EINTR || ret == -EAGAIN || ret == -EBUSY) {
    // If the kernel accepted earlier SQEs, reap them first. With none in flight
    // there is nothing to wait on, so back off before retrying the queued SQEs.
    // 连续第八次无进展才终止提交，期间接收新段或取到完成项都会重新计数。
    constexpr unsigned kMaxNoProgressSubmits = 8;
    // 前七次保留原提交项，下一次由回收循环再尝试。
    if (++noProgressSubmits_ < kMaxNoProgressSubmits) {
      // 总数等于待提交数说明没有已接收段，此时只能退避后再试。
      if (inflight_ == submittingSegments_.size()) {
        // 没有可等待的完成项时按一至六十四毫秒指数退避。
        std::this_thread::sleep_for(std::chrono::milliseconds(1u << (noProgressSubmits_ - 1)));
      }
      return;
    }
  }
  XLOGF(ERR, "io_uring submission failed: {}, queued {}", ret, submittingSegments_.size());
  // 将耗尽重试的零返回转成非零暂忙码，避免与无错误状态混淆。
  submissionError_ = ret == 0 ? -EAGAIN : ret;
  // 若已有请求被接收，清理会推迟到这些请求全部回收。
  finishFailedSubmission();
}

// 只提交已准备且仍可使用的队列，实际读结果由回收路径处理。
void IoUringStatus::submit() {
  // 已有终止错误时不再向旧环提交。
  if (submissionError_ != 0) {
    // 尝试结算待提交段，若仍有已接收段则继续等回收。
    finishFailedSubmission();
    return;
  }
  // 同步完成全部任务后列表可能为空，省去一次内核调用。
  if (submittingSegments_.empty()) {
    return;
  }
  // 只为实际发起的提交调用计时。
  auto recordGuard = ioSubmitRecorder.record();
  // 将队列中尚未接收的请求交给内核，返回值可能小于队列长度。
  const auto ret = ::io_uring_submit(&ring_);
  // 部分接收也算本次调用有进展。
  if (ret > 0) {
    recordGuard.succ();
  }
  // 统一更新待提交前缀、重试次数及终止错误。
  handleSubmitResult(ret);
}

// 只等待可能产生完成项的段，并将读操作暂忙的段重新排队。
void IoUringStatus::reap(uint32_t minCompleteIn) {
  // A partial submit leaves SQEs queued. They are not completion candidates
  // until a subsequent submit succeeds, so exclude them from the wait count.
  // 只剩待提交段时先重试提交，否则先回收完成项，遇到暂忙段重排时可一并重提积压段。
  if (!submittingSegments_.empty() && inflight_ == submittingSegments_.size()) {
    // 重试上次未接收的队列，也可能在此完成错误清理。
    submit();
  }
  // 从总数扣除仍排队的段，得到内核可能返回的完成项上限。
  const auto submitted = inflight_ - submittingSegments_.size();
  // 没有可等待的请求时返回外层循环，避免空等。
  if (submitted == 0) {
    return;
  }
  // 等待调用的成功与否按本轮记录，段级失败另计。
  auto recordGuard = ioGetEventsRecorder.record();
  // 让等待接口写回可用的完成项指针。
  io_uring_cqe *cqe = nullptr;
  // 等待目标不能超过已接收数，此处未设置超时或信号掩码。
  int ret = ::io_uring_wait_cqes(&ring_, &cqe, std::min<uint32_t>(submitted, minCompleteIn), nullptr, nullptr);
  // 非负返回表示可以遍历完成队列，具体读结果逐项判断。
  if (LIKELY(ret >= 0)) {
    recordGuard.succ();
    // 统计实际遍历数，用于一次性归还完成队列槽位。
    uint32_t cnt = 0;
    // 由遍历宏推进本地队头，遍历结束后再统一发布消费进度。
    unsigned head = 0;
    // 暂存需要重提的段，等旧完成项全部消费后再占用容量。
    std::vector<AioReadJob::ReadSegment *> retrySegments;
    // 遍历当前可见的全部完成项，数量可超过等待阈值。
    io_uring_for_each_cqe(&ring_, head, cqe) {
      // 包括暂忙项在内，每个旧完成项都要从在途数扣一次。
      ++cnt;
      // 从用户数据取回原段，无需按提交次序匹配。
      auto segment = reinterpret_cast<AioReadJob::ReadSegment *>(::io_uring_cqe_get_data(cqe));
      // 读操作本身返回暂忙时不结算段，也不使用提交无进展次数作为上限。
      if (cqe->res == -EAGAIN) {
        // 保留段指针用于重排，所属任务仍缺这一段的终态。
        retrySegments.push_back(segment);
        // 单独统计读操作暂忙，与提交调用的暂忙分开。
        aioReadEAGAINCount.addSample(1);
        XLOGF(WARNING, "io_uring EAGAIN: {}, state: {}", segment->job->readIO(), segment->job->state());
      } else {
        // 其余返回值按必需长度判断成败，此调用可能释放整批任务。
        setReadSegmentResult(*segment, cqe->res);
      }
    }
    // 记录本次实际取出的完成项总数。
    ioGetEventsSize.addSample(cnt);
    // 先释放所有旧请求的容量，再为暂忙段重新计数。
    inflight_ -= cnt;
    // 一次性前移完成队头，避免下轮重复结算这些事件。
    ::io_uring_cq_advance(&ring_, cnt);
    // 只要取到完成项，就解除此前连续提交无进展的累计。
    if (cnt > 0) {
      noProgressSubmits_ = 0;
    }

    // 没有暂忙读时无需额外发起提交。
    if (!retrySegments.empty()) {
      // 逐个复用尚未完成的原段，文件位置和缓冲偏移保持不变。
      for (auto segment : retrySegments) {
        // 重新登记在途段，已有终止错误时只登记待清理指针。
        prepareSegment(*segment);
      }
      // 将重排段与先前未被接收的队列一起尝试提交。
      submit();
    }
    // 本轮可能刚好排空最后一笔已接收请求，此时再检查延迟清理。
    finishFailedSubmission();
  // 等待被信号打断不会结算任何段，外层依据在途数继续回收。
  } else if (ret == -EINTR) {
    XLOGF(INFO, "io_uring is interrupted by a signal handler");
    return;
  } else {
    // 其他等待错误也保留在途数，若持续报错，工作线程会反复等待而无法取下一条队列消息。
    XLOGF(ERR, "io_uring wait_cqes error: {}", ret);
    return;
  }
}

}  // namespace hf3fs::storage
