#include <algorithm>

#include "IoRing.h"

namespace hf3fs::fuse {
// 在领取锁内把连续提交项追加到任务，复制完才允许客户端复用这些队列位置。
void IoRing::appendSqes(IoRingJob &job, int spt, int count) {
  // 保留任务原有前缀，出队扩批也从末尾接着写。
  auto oldSize = job.sqes.size();
  // 一次扩到目标长度，下面两段复制共用这块空间。
  job.sqes.resize(oldSize + count);
  // 从当前尾标到物理数组末端最多能连续读取这么多项。
  auto first = std::min(count, entries - spt);
  // 第一段接在已领取的提交项后面。
  std::copy_n(sqeSection + spt, first, job.sqes.begin() + oldSize);
  // 跨过数组末端时从零号槽接续，未回绕时复制长度为零。
  std::copy_n(sqeSection, count - first, job.sqes.begin() + oldSize + first);
  // 每领一项就为将来的结果预留一个完成槽。
  processing_ += count;
  // 发布新的消费位置，参数槽仍由客户端保留到领取结果。
  sqeTail.store((spt + count) % entries);
}

// 把一段提交项封装成可跨协程传递的任务，同时登记在途数量。
IoRingJob IoRing::claimJob(int spt, int count) {
  // 构造时记录时间，工作协程据此统计排队延迟。
  IoRingJob job;
  // 任务持有环的强引用，撤销注册后仍能访问共享区。
  job.ior = shared_from_this();
  // 保存起始位置供日志定位，执行时使用任务内的副本。
  job.sqeProcTail = spt;
  // 从指定尾标领取本批并预留结果空间。
  appendSqes(job, spt, count);
  // 用领取次序识别最新任务，避免环回绕后误判相邻关系。
  job.id = ++lastJobId_;
  // 未完成任务数覆盖排队和执行两个阶段。
  ++outstandingJobs_;
  // 尚未开始的任务可在工作协程出队时吸收新提交。
  ++queuedJobs_;
  // 返回时转移任务及其持有的环引用。
  return job;
}

// 严格模式按客户端标出的批尾领取，空间不足时整批留在提交队列。
std::vector<IoRingJob> IoRing::jobsToProcStrict(int maxJobs) {
  // 按提交顺序收集本轮能完整领取的批次。
  std::vector<IoRingJob> jobs;

  // 与其他领取者和完成发布者互斥，使尾标推进和完成槽预留一起生效。
  std::lock_guard lock(cqeMtx_);
  // 固定扫描起点，后续领取会推进共享尾标。
  auto spt = sqeTail.load();
  // 只扫描本次看到的已发布范围，新提交留待下轮。
  auto sqes = sqeCount();

  // 从可用容量扣掉在途预留和已发布但尚未消费的结果。
  auto cqeAvail = entries - 1 - processing_ - cqeCount();
  // 分别跟踪当前批首和从批首起累计的项数。
  auto head = spt % entries, cnt = 0;
  // 逐项寻找批尾，扫描结束时未遇批尾的后缀不领取。
  for (int i = 0; i < sqes; i++) {
    // 将相对扫描位置映射回环内下标。
    int idx = (spt + i) % entries;
    // 提交项只记录参数索引和用户标记。
    auto sqe = sqeSection[idx];
    // 严格提交的批尾标志存在参数长度的最高位。
    const auto &args = ringSection[sqe.index];
    // 当前项也计入待领取的整批大小。
    cnt++;
    // 只有遇到已标记的最后一项才能确定完整批长。
    if (args.getSubmit()) {
      // 放不下整批就停止，不能越过它先领取后面的批次。
      if (cqeAvail < cnt) break;
      // 按确定的边界生成一个独立任务。
      jobs.emplace_back(claimJob(head, cnt));
      // 下一批从刚才的批尾之后开始，必要时回绕。
      head = (spt + i + 1) % entries;
      // 本轮剩余容量也要扣除刚预留的槽位。
      cqeAvail -= cnt;
      // 清零后重新统计下一批长度。
      cnt = 0;
      // 达到调用方本轮任务配额就结束扫描。
      if ((int)jobs.size() == maxJobs) break;
    }
  }

  // 返回已领取的完整批次，未领取部分仍从共享尾标可见。
  return jobs;
}

// 根据环的批处理策略和完成队列余量决定本轮能领取哪些任务。
std::vector<IoRingJob> IoRing::jobsToProc(int maxJobs, int maxOutstanding, int minClaimIos, bool holdIfQueued) {
  // 严格批次优先遵循提交边界，跳过深度和自适应门槛。
  if (flags & HF3FS_IOR_STRICT_BATCH) {
    // 严格路径自行加锁，只接收本轮任务数限制。
    return jobsToProcStrict(maxJobs);
  }
  // 空列表也表示暂缓领取，调用方可在后续扫描再试。
  std::vector<IoRingJob> jobs;

  // 串行计算本环领取额度，避免并发扫描重复消费或透支完成槽。
  std::lock_guard lock(cqeMtx_);
  // 从最早尚未领取的提交项开始。
  auto spt = sqeTail.load();
  // 固定本轮可见项数，循环中只扣除已领取部分。
  auto sqes = sqeCount();

  XLOGF(DBG, "got {} sqes to proc", sqes);

  // 全局任务队列积压达到合并阈值且本环还有未启动任务时，暂缓自动领取。
  if (ioDepth == 0 && holdIfQueued && queuedJobs_.load() > 0) {
    // 保留共享尾标，让工作协程决定实际追加数量。
    return jobs;
  }

  // 只对已有未完成任务的自动批量环限制碎片化领取。
  if (ioDepth == 0 && outstandingJobs_ > 0) {
    // adaptive gating: only engages when the ring already has claimed-but-unfinished jobs,
    // i.e. workers are busy and batching helps; an idle ring is always claimed immediately
    // so lightly loaded rings keep baseline latency and parallelism.
    // 正数才限制本环同时排队和执行的任务总量。
    if (maxOutstanding > 0) {
      // cap the claimed-but-unfinished jobs per ring, so under load sqes accumulate
      // in the ring instead of fragmenting into tiny jobs; they are picked up in bulk
      // when a worker finishes a job for this ring or extends one at dequeue
      // 取本轮配额与本环剩余任务名额中较小者。
      maxJobs = std::min(maxJobs, maxOutstanding - outstandingJobs_);
      // 已达到并发上限时等待在途任务发布结果。
      if (maxJobs <= 0) {
        // 本轮不占用任何新的完成槽。
        return jobs;
      }
    }
    // 工作协程完成后尝试续领时把两项门槛都传零，但仍受前面的排队合并条件限制。
    if (minClaimIos > 0 && sqes < minClaimIos) {
      // don't claim tiny fragments while workers are busy; wait for a decent batch to form,
      // the worker completion path drains the ring unconditionally so nothing starves
      // 让尚未领取的小批量留在共享环内。
      return jobs;
    }
  }

  // 一个空槽用于区分满和空，其余槽还要扣除预留和未读结果。
  auto cqeAvail = entries - 1 - processing_ - cqeCount();
  // 只要还有提交项和任务配额，就按深度策略尝试再领一批。
  while (sqes && (int)jobs.size() < maxJobs) {
    // 本轮批长同时受提交数量和完成空间约束。
    int toProc;
    // 正深度要求每个任务恰好包含指定数量的请求。
    if (ioDepth > 0) {
      // 固定批长不能因剩余空间不足而缩短。
      toProc = ioDepth;
      // 请求不足或结果放不下时都要等后续扫描。
      if (toProc > sqes || toProc > cqeAvail) {  // even if we finish the io, we got no place to store the results
        XLOGF(DBG, "io job {} to proc {} sqes {} available cqes {}", (void *)this, toProc, sqes, cqeAvail);
        // 保留当前批首，已领取的前缀仍可返回。
        break;
      }
    } else {
      // 深度为零时尽量一次领完，负深度再施加批长上限。
      toProc = std::min(sqes, cqeAvail);
      // 负值的绝对值指定目标批长，并允许超时后领取短批。
      if (ioDepth < 0) {
        // 还原单个任务的最大请求数。
        auto iod = -ioDepth;
        // 可领取数量超过上限时把余项留给下一轮循环。
        if (toProc > iod) {
          // 当前任务只截取目标批长。
          toProc = iod;
        // 完成槽不足也会使可领数低于目标，配置了等待时间就按短批计时。
        } else if (toProc < iod && timeout.count()) {
          // 使用单调时钟判断等待窗口，避免系统时间调整影响。
          auto now = SteadyClock::now();
          // 首次发现短批时只记起点，不立即领取。
          if (!lastCheck_) {  // first time to find the (not enough) ios, wait till timeout
            // 这里只记时，不安排定时唤醒，须等下一次调用 jobsToProc 才能复查。
            lastCheck_ = now;
            XLOGF(DBG, "io job {} to proc {} sqes {} available cqes {}", (void *)this, toProc, sqes, cqeAvail);
            // 退出本轮领取，等待新提交或后续扫描。
            break;
          // 仍未到期就沿用原起点，避免每次扫描重新计时。
          } else if (*lastCheck_ + timeout > now) {  // ios not enough to fill a batch, and time has not run out
            XLOGF(DBG, "io job {} to proc {} sqes {} available cqes {}", (void *)this, toProc, sqes, cqeAvail);
            // 此时短批仍保留在共享队列中。
            break;
          }
        }

        // 满批、无需等待或超时都清除起点，若此时无完成槽，下次遇到短批仍须从头计时。
        lastCheck_ = std::nullopt;
      }
    }

    XLOGF(DBG, "to process io job {} with {} ios, available cqe {}, to proc {}", (void *)this, sqes, cqeAvail, toProc);

    // 首次准备生成任务时才为返回列表分配容量。
    if (jobs.empty()) {
      // 按目标深度估算批数，自动模式一次最多取当前可容纳的全部请求。
      jobs.reserve(ioDepth ? std::min(maxJobs, sqes / abs(ioDepth) + 1) : 1);
    }

    // 没有可用完成槽时停止，避免零长度任务使循环无法推进。
    if (toProc <= 0) break;
    // 复制本批并更新共享尾标及在途计数。
    jobs.emplace_back(claimJob(spt, toProc));

    // 本地扫描位置同步移到下一批首项。
    spt = (spt + toProc) % entries;
    // 后续批次只考虑快照中尚未领取的请求。
    sqes -= toProc;
    // 已分给当前任务的完成槽不能再次预留。
    cqeAvail -= toProc;
  }

  // 将领取成功的任务交给扫描线程或刚完成上一批的工作协程。
  return jobs;
}

// 工作协程开始执行前，仅为最新的自动批量任务尝试追加请求。
void IoRing::startJob(IoRingJob &job, int maxIos, size_t maxBytes) {
  // 先计入排队前已领取的项数，扩批上限针对整个任务。
  auto toProc = job.size();
  // batching semantics are owned by the submitter for these rings
  // 指定深度、严格边界或已达项数上限时保留原批次。
  if (ioDepth != 0 || (flags & HF3FS_IOR_STRICT_BATCH) || toProc >= maxIos) {
    // 无需扩批也要退出排队状态，此时仍占未完成名额。
    --queuedJobs_;
    // 直接按原任务执行。
    return;
  }

  // 只统计出队时实际追加的请求数。
  static monitor::CountRecorder extendedIos("fuse_io.extended_ios");

  // decrement under the lock so a concurrent claim can't split off the sqes we're about to fold in
  // 将出队和追加放在同一临界区，防止扫描线程抢先领走相邻请求。
  std::lock_guard lock(cqeMtx_);
  // 后续扫描不再把本任务视为等待扩批的任务。
  --queuedJobs_;
  // A queued job can outlive many SQ wraps while later jobs finish and resubmit.
  // 已有更新的领取记录时，当前尾标不再代表本任务的连续后缀。
  if (job.id != lastJobId_) {
    // 即使尾标数值因回绕再次相同也不能追加。
    return;
  }
  // 从其他任务尚未占用的第一个位置尝试扩批。
  auto tail = sqeTail.load();

  // 原任务已在在途计数中，只计算额外可预留的完成槽。
  auto cqeAvail = entries - 1 - processing_ - cqeCount();
  // 追加量不能超过未领项数、完成空间或任务剩余名额。
  auto ext = std::min({sqeCount(), cqeAvail, maxIos - toProc});
  // 字节上限只约束追加，设为零时仍受项数和完成容量限制。
  if (maxBytes) {
    // 从原批次开始累计请求字节，超限时也不会拆散原批次。
    size_t bytes = 0;
    // 遍历任务持有的提交副本，原共享提交槽可能已被覆盖。
    for (int i = 0; i < toProc; ++i) {
      // 按参数索引取去掉批尾标志的实际长度。
      bytes += ringSection[job.sqes[i].index].getIoLen();
    }
    // 记录连续可接纳的后缀长度。
    int n = 0;
    // 按队列顺序试加候选项，不能跳过较大的请求。
    for (; n < ext; ++n) {
      // 新候选仍在共享队列中，按环长回绕取索引。
      bytes += ringSection[sqeSection[(tail + n) % entries].index].getIoLen();
      // 恰好达到上限仍可接纳，超过时排除当前项。
      if (bytes > maxBytes) {
        // 保留超限项及其后缀给下一任务。
        break;
      }
    }
    // 只追加通过字节预算检查的前缀。
    ext = n;
  }
  // 没有满足所有限制的新增项时保持原任务。
  if (ext <= 0) {
    // 退出临界区后工作协程继续处理已有请求。
    return;
  }

  // 追加只增加在途请求数，不新增任务名额。
  appendSqes(job, tail, ext);

  // 按挂载点记录扩批收益，原批次大小不计入。
  extendedIos.addSample(ext, monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  XLOGF(DBG, "extended io job {} spt {} to proc {} by {}", (void *)this, job.sqeProcTail, toProc, ext);
}

// 同环任务按取得完成锁的顺序发布，较晚领取的任务也可能先返回。
void IoRing::completeSqes(const IoRingJob::Sqes &sqes, const std::vector<ssize_t> &res) {
  // 用最终批长结算预留，包含出队时追加的请求。
  auto toProc = static_cast<int>(sqes.size());
  {
    // 与领取路径共用锁，避免完成槽从预留转为已发布期间被重复计算。
    std::lock_guard lock(cqeMtx_);
    // 同一任务内按提交副本顺序配对结果和用户标记。
    for (int i = 0; i < toProc; ++i) {
      // 使用副本中的参数槽号，不能再读已释放的提交位置。
      const auto &sqe = sqes[i];
      // 结果向量按任务内下标排列，非负值是完成字节数。
      auto r = res[i];
      // 将内部负状态码转成客户端负错误号，预留成立时写入不应失败。
      if (!addCqe(sqe.index, r >= 0 ? r : -static_cast<ssize_t>(StatusCode::toErrno(-r)), sqe.userdata)) {
        // 预留与实际容量失配会丢失完成项，现有实现按致命错误处理。
        XLOGF(FATAL, "failed to add cqe");
      }
    }
    // 整批已逐项发布，客户端可能已消费部分结果，此时一次扣回整批预留。
    processing_ -= toProc;
    // 归还一个任务名额，后续扫描可继续领取。
    --outstandingJobs_;
  }
  // 锁外每批通知一次，等待者醒来后按完成队列实际内容取结果。
  sem_post(cqeSem.get());
}

}  // namespace hf3fs::fuse
