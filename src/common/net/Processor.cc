#include "common/net/Processor.h"

#include "common/monitor/Recorder.h"

namespace hf3fs::net {
namespace {

// 仅在整包解压成功后累计一次，失败帧不计入。
monitor::CountRecorder compressedCount{"common.rpc.compressed_count"};
// 累加成功解压帧在传输时的压缩字节数。
monitor::CountRecorder compressedBytes{"common.rpc.compressed_bytes"};
// 以解压实际产出的长度统计还原字节数。
monitor::CountRecorder decompressedBytes{"common.rpc.decompressed_bytes"};

// In-flight (admitted, not yet finished) request count. Non-reset: acts as a gauge.
// 汇总各处理器的在途量，二进制请求从尝试准入就计数，HTTP 请求取得名额才计数。
monitor::CountRecorder processingCount{"common.rpc.processing", {}, false};

// 为普通拒绝和按用户排队的拒绝构造一致的原因标签。
monitor::TagSet refusedTags(std::string_view reason) {
  monitor::TagSet tags;
  // 借用实例维度区分拒绝原因，标签值来自固定原因表。
  tags.addTag(monitor::TagKey::kInstance, String(reason));
  return tags;
}

// 顺序对应 RefuseReason 的枚举下标，供普通拒绝消息选取原因。
constexpr std::string_view kRefuseReasonNames[] = {"stopped", "limit", "pool_full"};

// 为每种普通拒绝原因复用一个计数器，避免每次拒绝都构造标签。
monitor::CountRecorder &refusedCount(Processor::RefuseReason reason) {
  // 三个计数器依次记录停机、全局容量耗尽和专用池拒收。
  static monitor::CountRecorder recorders[3] = {
      {"common.rpc.refused", refusedTags("stopped")},
      {"common.rpc.refused", refusedTags("limit")},
      {"common.rpc.refused", refusedTags("pool_full")},
  };
  // 按调用方给出的枚举定位本次要累加的计数器。
  return recorders[static_cast<size_t>(reason)];
}

}  // namespace

// 让准备任务、排队协程和丢弃回调共享一次请求及其唯一的在途计数。
struct Processor::PreparedJob {
  // 以成员析构统一收回准入资源，即使任务未执行也能清理。
  struct Processing {
    // 借用登记该请求的处理器，停机流程等待其在途数归零。
    Processor &owner;
    // 只有成功登记到池表后才写入，空值表示无需撤销登记。
    DynamicCoroutinesPool *registeredPool = nullptr;
    // 最后一个任务引用释放时，先解除池登记再归还处理名额。
    ~Processing() {
      // 准备阶段可能因停机未能登记，此时没有对应的池计数。
      if (registeredPool) {
        // 通知所属处理器减少该池尚存的任务数。
        owner.unregisterPreparedRequest(registeredPool);
      }
      // 无论是否进过队列，都要抵消入口处的那次计数增加。
      owner.subProcessing();
    }
  } processing;  // Destroy last, after the request and the transport reference.

  // 持有包、底层字节和连接，等待期间无需借用解包线程的局部对象。
  Job rpc;
  // 目标池由业务组件拥有，准备完成后仍向原先选定的池提交。
  DynamicCoroutinesPool &pool;
  // 保留解包阶段的单调时钟起点，重新构建上下文时不会重置预算。
  RelativeTime receivedAt;
  // 仅在客户端给出正预算且可安全换算时提供队列过期时间。
  std::optional<RelativeTime> deadline;
  // 准备成功后拥有已解码的具体请求及可选的调度用户编号。
  std::optional<serde::CallContext::PreparedRequest> payload;

  // 在异步交接前固定资源归属、目标池和接收时刻。
  PreparedJob(Processor &owner, Job rpc, DynamicCoroutinesPool &pool, RelativeTime receivedAt)
      // 首个成员最后析构，确保请求和连接引用先于处理计数释放。
      : processing{owner},
        // 移入完整调用数据，保留包中载荷视图依赖的缓冲。
        rpc(std::move(rpc)),
        pool(pool),
        receivedAt(receivedAt) {}
};

// 汇总 HTTP 和二进制路径的正负增量，停机判断另读实例状态字。
void Processor::addProcessingSample(int64_t delta) { processingCount.addSample(delta); }

// 关闭准入后只定向撤回本实例仍在 UID 队列等待的任务，普通队列和已分配的任务自行收尾。
void Processor::stopAndJoin() {
  // 原子设置停止位，保留冻结状态和仍待释放的请求数。
  flags_.fetch_or(kStopFlag);
  // 发布按用户调度的停止信号，让已过入口检查的任务也能感知停机。
  keyedAdmissionStopped_.store(true, std::memory_order_release);
  // 暂存待执行的停止回调，避免持有登记表锁时进入池内部。
  decltype(keyedPools_) pools;
  {
    // 与准备任务登记和析构注销互斥，取走已登记池的完整集合。
    std::lock_guard lock(keyedPoolsMutex_);
    // 换表后并发注销可看到空表，新登记则会在锁内检查停止信号。
    pools.swap(keyedPools_);
  }
  // Close this processor's pending work before waiting. Another processor may
  // still be using any of the same pools.
  // 逐池处理仍有关联任务的登记项，共享池中的其他处理器可继续工作。
  for (auto &[pool, admission] : pools) {
    // 锁外撤回匹配本实例的待调度任务，丢弃回调释放任务时可重新获取登记表锁。
    admission.stop();
  }

  // 回调可能已经释放一批任务，重新读取当前在途量。
  auto flags = flags_.load(std::memory_order_acquire);
  // 这里只等处理名额归还，尚未准入的解包任务和传输层待写响应都不在等待范围内。
  while (processingRequestsNum(flags) != 0) {
    XLOGF(INFO, "Waiting for {} requests to finish...", processingRequestsNum(flags));
    // 轮询间隔内不持有池表锁，允许任务析构完成注销。
    std::this_thread::sleep_for(100ms);
    // 下一轮以最新计数决定是否可以退出停机等待。
    flags = flags_.load(std::memory_order_acquire);
  }
}

// 为准备任务登记池归属，保证停机能够找到尚未执行的工作。
bool Processor::registerPreparedRequest(PreparedJob &job) {
  // 将停止复查、建表和增加引用计数放在同一临界区，与停机换表互斥。
  std::lock_guard lock(keyedPoolsMutex_);
  // 即使入口已通过，等待登记锁期间也可能已开始停机。
  if (keyedAdmissionStopped_.load(std::memory_order_acquire)) {
    // 不再往已关闭的登记表加入任务，由调用方发送停机拒绝。
    return false;
  }
  // 相同池的多个任务共用一个登记项和停止回调。
  auto [it, inserted] = keyedPools_.try_emplace(&job.pool);
  // 只有当前池首次出现时才创建定向撤回函数。
  if (inserted) {
    // 回调弱引用池队列，并以本实例停止标志的地址识别所属任务。
    it->second.stop = job.pool.makeKeyedOwnerStopper(keyedAdmissionStopped_);
  }
  // 计数覆盖准备和执行阶段，不能只按队列长度决定何时删表。
  ++it->second.outstanding;
  // 将成功登记的池写入析构守卫，以便最后释放时准确配对。
  job.processing.registeredPool = &job.pool;
  // 登记完成后才能向执行器转交准备任务。
  return true;
}

// 在最后一个共享引用消失时解除当前任务对池登记项的占用。
void Processor::unregisterPreparedRequest(DynamicCoroutinesPool *pool) {
  // 与新任务登记和停机换表共用一把锁，避免误删刚增加计数的池项。
  std::lock_guard lock(keyedPoolsMutex_);
  // 停机可能已取走整张表，只有表项仍存在时才递减并检查是否清零。
  if (auto it = keyedPools_.find(pool); it != keyedPools_.end() && --it->second.outstanding == 0) {
    // 最后一个任务离开后移除回调，后续同池请求会重新登记。
    keyedPools_.erase(it);
  }
}

// 依据连接权限和方法静态分类决定是否可继续，拒绝时直接提交错误响应。
bool Processor::authorizeSerdeCall(serde::CallContext &ctx, const serde::CallContext::ServiceWrapper &service) {
  // Services such as IBConnect that opt out of the whitelist keep the default admin level.
  // 声明免查白名单的连接维护服务沿用上下文默认的管理员权限。
  if (!service.accessControl) {
    // 例如反向状态查询仍可在原连接上执行自己的等待项检查。
    return true;
  }

  // 从当前调用借用实际传输对象，以其对端地址作为判断依据。
  auto &tr = *ctx.transport();
  // 优先使用连接上与当前规则版本匹配的权限缓存。
  auto accessLevel = peerAccessLevel(tr);
  // 从请求包取得方法号，拒绝时也用它定位被拦截的调用。
  const auto &packet = ctx.packet();
  // 未声明分类表的二进制服务按读处理，声明了表却未列入任何类别的方法按写处理。
  auto methodAccess = service.access != nullptr ? service.access(packet.methodId) : serde::MethodAccess::Read;
  // 排除拒绝级别、非管理员执行管理操作和只读用户写入，动态权限待解码后判断。
  if (accessLevel != AccessLevel::kDenied &&
      (methodAccess != serde::MethodAccess::Admin || accessLevel == AccessLevel::kAdmin) &&
      (methodAccess != serde::MethodAccess::Write || accessLevel != AccessLevel::kRO)) {
    // 保留实际对端级别，供后续按请求内容进行动态鉴权。
    ctx.setPeerAccessLevel(accessLevel);
    // 静态检查通过后调用方才可配置或准备业务请求。
    return true;
  }

  // 只读级别尝试写入返回只读错误，完全拒绝或管理权限不足返回访问被拒。
  auto code = (accessLevel != AccessLevel::kDenied && methodAccess == serde::MethodAccess::Write)
                  ? StatusCode::kReadOnlyMode
                  : StatusCode::kAccessDenied;
  // 取可选 GID 地址，便于关联参与白名单匹配的两种对端地址。
  auto gidIP = tr.peerIPFromGID();
  // 同时保留连接地址和 GID 地址，缺失的 GID 明确标出。
  auto peerDesc = fmt::format("{} (gid {})", tr.peerIP().str(), gidIP ? gidIP->str() : "n/a");
  // 多个处理器共用拒绝日志序号，限频只影响日志，每次拒绝仍调用 onError。
  static std::atomic<uint64_t> deniedCnt{0};
  // 首次及此后每隔一千零二十四次打印一次拒绝详情。
  if ((deniedCnt.fetch_add(1) & 0x3ff) == 0) {
    XLOGF(WARN,
          "Access control: peer {} denied method {}.{}, level {}",
          peerDesc,
          packet.serviceId,
          packet.methodId,
          (int)accessLevel);
  }
  // 拒绝原因先交给服务的错误钩子，若响应和兜底错误都无法序列化，发送路径会标记连接失效。
  ctx.onError(makeError(
      code,
      fmt::format("Access control: peer {} denied method {}.{}", peerDesc, packet.serviceId, packet.methodId)));
  // 通知调用方终止分发，避免重复回应或继续进入业务方法。
  return false;
}

// 将当前配置与请求声明的解压能力合并到本次调用上下文。
void Processor::configureSerdeCall(serde::CallContext &ctx) {
  // 让 CallContext 在真正调用业务方法前再次判断时间预算。
  ctx.setRejectExpired(config_.reject_expired_requests());
  // 压缩范围取决于客户端在这个包内声明的能力。
  const auto &packet = ctx.packet();
  // 未请求压缩时保留上下文默认响应选项。
  if (packet.useCompress()) {
    // A client that sets compressPayload() can decompress a payload-only response.
    // 服务端决定压缩级别和字节门槛，客户端标志决定是否允许只压缩载荷。
    ctx.responseOptions().compression = {config_.response_compression_level(),
                                         config_.response_compression_threshold(),
                                         packet.compressPayload()};
  }
}

// 在普通执行器或专用池中执行未预解码的请求，承担已移交的在途计数。
CoTask<void> Processor::processSerdeRequest(IOBufPtr buf,
                                            serde::MessagePacket<> packet,
                                            TransportPtr tr,
                                            RelativeTime receivedAt) {
  // 不论鉴权是否通过，退出协程时都要归还入口处占用的名额。
  auto guard = folly::makeGuard([&] { subProcessing(); });
  // 包里的载荷只是一段视图，协程参数负责延长底层存储的寿命。
  (void)buf;  // Keep packet.payload alive.
  // 按实际传输类型选择服务表，再用服务号定位实现和方法查找函数。
  auto &service = serdeServices_.getServiceById(packet.serviceId, tr->isRDMA());
  // 上下文接管连接引用并沿用原始接收时间，将排队耗时计入预算。
  serde::CallContext ctx(packet, std::move(tr), service, receivedAt);
  // 鉴权失败已走错误响应路径，只有通过者继续。
  if (authorizeSerdeCall(ctx, service)) {
    // 在处理线程读取本次生效的过期检查和压缩配置。
    configureSerdeCall(ctx);
    // 未注册的服务或方法在此走 invalidId，有效方法正常返回且尚未自行响应时由框架发送结果。
    co_await ctx.handle();
  }
}

// 从解包线程为单条请求选择执行路径，并将一次计数责任交给唯一的后继。
void Processor::tryToProcessSerdeRequest(IOBufPtr buf,
                                         serde::MessagePacket<> &packet,
                                         TransportPtr tr,
                                         RelativeTime receivedAt,
                                         folly::Executor *currentExecutor,
                                         bool last) {
  // 先按服务号和方法号选池，未安装回调或未匹配时使用通用执行器。
  auto *pool = coroutinesPoolGetter_ ? coroutinesPoolGetter_(packet) : nullptr;
  // 原子登记本次尝试，使用增加前的状态判断是否还有容量。
  auto flags = addProcessing();
  // 先由局部守卫兜底，只有后继任务确认接管计数后才解除。
  auto guard = folly::makeGuard([&] { subProcessing(); });

  // 专用池自行限制容量，但所有路径都必须遵守停机位。
  if (UNLIKELY(needRefuse(flags, /*bypassLimit=*/pool != nullptr))) {
    // 依据同一快照报告停机或超限，不再创建业务协程。
    refuseSerdeRequest(packet, std::move(tr), flags, refuseReason(flags));
    // 退出时守卫抵消本次尝试占用的计数。
    return;
  }
  // 准入拒绝优先于冻结，两者都看加计数前的同一快照，之后切换冻结位不会改变本次决定。
  if (UNLIKELY(isFrozen(flags, tr->isRDMA()))) {
    // 静默丢弃并释放计数，此处不回包，发送方可能等到超时。
    return;
  }

  // 选中专用池后，按池能力和方法元数据选择是否提前解码。
  if (pool != nullptr) {
    // 只有启用按用户排队的池才需在入队前尝试提取用户编号。
    if (pool->keyedQueueEnabled()) {
      // 从当前协议对应的服务表取得方法描述。
      const auto &service = serdeServices_.getServiceById(packet.serviceId, tr->isRDMA());
      // 只有支持请求用户信息的类型才会由 CallContext 绑定准备函数。
      if (auto prepare = service.getter(packet.methodId).prepare) {
        // 将帧体、包副本和连接交给共享任务，供准备、执行及丢弃回调持有。
        auto job = std::make_shared<PreparedJob>(*this, Job{std::move(buf), packet, std::move(tr)}, *pool, receivedAt);
        // 从此由共享任务的末次析构归还名额，包括登记失败的情况。
        guard.dismiss();
        // 登记成功才允许派发准备工作，避免停机撤回时遗漏该池。
        if (registerPreparedRequest(*job)) {
          // 当前执行器是否为空决定能否直接在本线程解码请求。
          dispatchRequestPreparation(std::move(job), prepare, currentExecutor != nullptr);
        } else {
          // 登记期间停机已开始，用共享任务中保留的连接回送拒绝。
          refuseKeyedRequest(*job, KeyedRefuseReason::kStopped);
        }
        // 预解码路径已接管请求，不能再投入普通队列。
        return;
      }
    }
    // 未启用按用户调度或方法没有准备函数时尝试普通入队，保留连接副本供失败回包。
    if (pool->tryEnqueue(processSerdeRequest(std::move(buf), packet, tr, receivedAt))) {
      // 入队成功后改由请求协程退出守卫归还处理名额。
      guard.dismiss();
    } else {
      // 普通入队只返回成败，即使因池停机拒收也统一记为池满，由入口守卫归还名额。
      refuseSerdeRequest(packet, std::move(tr), flags, RefuseReason::PoolFull);
    }
    // 专用池拒收也不回退到通用执行器，以免绕过其容量限制。
    return;
  }
  // 无专用池时把包复制到协程帧并转移缓冲和连接的所有权。
  auto task = processSerdeRequest(std::move(buf), packet, std::move(tr), receivedAt);
  // 将计数责任交给即将启动的普通请求协程。
  guard.dismiss();
  // 只有处理线程上的批末请求可立即执行，避免阻塞接收线程或延迟同批后续解包。
  if (last && currentExecutor != nullptr) {
    // The caller's RequestContext is restored when the task suspends.
    // 在当前执行器上直接启动，协程挂起后再由执行器恢复。
    std::move(task).scheduleOn(currentExecutor).startInlineUnsafe(kIgnoreResult);
  } else {
    // 其他请求另选处理执行器异步启动，让当前线程继续解包。
    std::move(task).scheduleOn(&executor_.pickNext()).start(kIgnoreResult);
  }
}

// 选择请求准备所在的线程，并限制从接收线程额外投递的准备任务数量。
void Processor::dispatchRequestPreparation(std::shared_ptr<PreparedJob> job,
                                           serde::CallContext::RequestPreparer prepare,
                                           bool onProcessorThread) {
  // 已在处理线程上时可以直接执行类型解码，无需再次排队。
  if (onProcessorThread) {
    // 将共享任务交给准备函数，继续使用服务方法绑定的解码器。
    preparePooledRequest(std::move(job), prepare);
    // 直接准备不占用下面的跨线程投递计数。
    return;
  }

  // With inline unpacking enabled this is an I/O thread. Bound the extra handoff
  // to the processor executor, where it is safe to decode the typed request.
  // 本次上限取目标池配置的队列长度加协程数，多个池共用本处理器的跨线程准备计数。
  const auto limit = size_t(job->pool.queueCapacity()) + job->pool.capacity();
  // 用预占前的计数比较，刚好达到上限就拒绝本次投递。
  if (keyedPreparationPending_.fetch_add(1, std::memory_order_relaxed) >= limit) {
    // 超限时立即撤销预占，避免失败的请求永久占用准备额度。
    keyedPreparationPending_.fetch_sub(1, std::memory_order_relaxed);
    // 报告准备阶段拥塞，此时尚未尝试向目标池入队。
    refuseKeyedRequest(*job, KeyedRefuseReason::kPreparationFull);
    // 不再向处理执行器添加任务，当前引用释放后可收回登记。
    return;
  }
  // 把共享任务及解码函数转交处理线程，接收线程无需执行类型解码。
  executor_.pickNext().add([this, job = std::move(job), prepare] {
    // 无论准备成功、拒绝还是提前退出，离开回调时都要归还准备名额。
    auto guard = folly::makeGuard([&] { keyedPreparationPending_.fetch_sub(1, std::memory_order_relaxed); });
    // 保留回调持有的任务引用直到准备计数清理完毕。
    preparePooledRequest(job, prepare);
  });
}

// 在占用池内工作协程前完成权限、预算和请求内容检查，再按用户信息提交。
void Processor::preparePooledRequest(std::shared_ptr<PreparedJob> job, serde::CallContext::RequestPreparer prepare) {
  // 借用共享任务中的包，避免复制载荷并保留原请求标识。
  auto &packet = job->rpc.packet;
  // 复用任务持有的连接，后续拒绝和执行都沿这条连接回包。
  auto &tr = job->rpc.tr;
  // 等待准备期间连接可能已经失效。
  if (tr->invalidated()) {
    // 不再解码或尝试回包，最后一个任务引用释放时负责注销。
    return;
  }
  // 准备任务可能已在执行器队列中等待，开始解码前复查停止位。
  if (isStopped(flags_.load(std::memory_order_acquire))) {
    // 连接仍有效时向发送方解释因停机而拒绝的原因。
    refuseKeyedRequest(*job, KeyedRefuseReason::kStopped);
    // 终止准备，避免停机后继续占用解码资源。
    return;
  }
  // 依据原连接类型定位服务，取得权限分类和错误响应逻辑。
  auto &service = serdeServices_.getServiceById(packet.serviceId, tr->isRDMA());
  // 临时上下文沿用原接收时刻，让准备任务等待执行的时间也计入超时预算。
  serde::CallContext ctx(packet, tr, service, job->receivedAt);
  // 在解析具体请求前执行静态鉴权，失败时由临时上下文尝试发送错误响应。
  if (!authorizeSerdeCall(ctx, service)) {
    // 未通过白名单或方法权限检查的请求不进入池。
    return;
  }
  // 启用过期拒绝且已耗尽客户端预算时，省去类型解码和入队开销。
  if (config_.reject_expired_requests() && ctx.isExpired()) {
    // 由上下文返回服务端过期码，区别于客户端自行等待超时。
    ctx.onExpired();
    // 不再为已经过期的请求提取用户信息。
    return;
  }

  // 方法专属函数解码具体请求、检查动态权限并提取可选的调度用户编号。
  job->payload = prepare(ctx);
  // 解码或动态鉴权失败时准备函数已通过临时上下文报告错误。
  if (!job->payload) {
    // 空结果没有可执行的请求对象，不能继续入队。
    return;
  }
  // 解码期间也可能发生停机，在普通和按用户两条路径分流前复查。
  if (keyedAdmissionStopped_.load(std::memory_order_acquire)) {
    // 已经解码的对象随任务释放，停机错误通过原连接发送。
    refuseKeyedRequest(*job, KeyedRefuseReason::kStopped);
    // 停止后不再向池提交刚准备好的任务。
    return;
  }
  // 用户编号缺失时走普通队列，数值为零的有效编号仍参与按用户调度。
  if (!job->payload->uid) {
    // 无键任务复用解码结果，但不挂入 UID 等待队列，停机无法按归属撤回，出队后由执行协程复查。
    if (!job->pool.tryEnqueue(runPreparedRequest(job))) {
      // 普通入队失败按专用池满拒绝，仍由共享任务管理在途计数。
      refuseSerdeRequest(packet, tr, flags_.load(std::memory_order_acquire), RefuseReason::PoolFull);
    }
    // 普通队列已作出准入决定，无需构造按用户调度的参数。
    return;
  }

  // 仅在启用过期拒绝且包携带正数微秒预算时为队列设置截止时刻。
  if (const auto &ts = packet.timestamp; config_.reject_expired_requests() && ts && ts->timeout > 0) {
    // 用底层纳秒时长的最大值约束后续换算与加法。
    const auto maxTime = std::chrono::nanoseconds::max();
    // 先把可表示上限降到微秒再比较，避免直接放大超长预算造成溢出。
    if (ts->timeout <= std::chrono::duration_cast<std::chrono::microseconds>(maxTime).count()) {
      // 按协议的微秒单位还原调用时长。
      const auto timeout = Duration(std::chrono::microseconds(ts->timeout));
      // 加法前验证起点仍有足够范围，无法表示时保留空截止时间。
      if (job->receivedAt <= RelativeTime(maxTime) - timeout) {
        // 从通用包解码完成时起算，期限一旦写入，后续关闭过期拒绝开关也不会撤销它。
        job->deadline = job->receivedAt + timeout;
      }
    }
  }

  // 已接纳但尚未执行的任务由池通过丢弃原因回调通知。
  using Discard = DynamicCoroutinesPool::KeyedDiscardReason;
  // 立即准入结果由提交方同步处理，和后续丢弃分开报告。
  using Enqueue = DynamicCoroutinesPool::KeyedEnqueueResult;
  // 回调保留共享任务，排队后被移除时仍能引用原包和连接。
  auto onDiscard = [this, job](Discard reason) {
    // 池在队列锁外通知丢弃原因，回调可在提交调用返回前执行。
    switch (reason) {
      // 在等待可用工作协程期间超过截止时刻。
      case Discard::kExpired:
        // 使用过期响应告知请求未进入业务方法。
        refuseKeyedRequest(*job, KeyedRefuseReason::kRequestExpired);
        break;
      // 队列关闭或所属处理器撤回了待调度任务。
      case Discard::kStopped:
        // 将排队后撤回归入停机拒绝。
        refuseKeyedRequest(*job, KeyedRefuseReason::kStopped);
        break;
      // 用户策略更新后该用户已被禁用。
      case Discard::kUidDisabled:
        // 将禁用映射为访问被拒，便于与临时容量不足区分。
        refuseKeyedRequest(*job, KeyedRefuseReason::kUidDisabled);
        break;
      // 用户限额变动可能使已排队的任务超出允许数量。
      case Discard::kUidFull:
        // 按用户配额不足回包，与整个池容量耗尽区分开来。
        refuseKeyedRequest(*job, KeyedRefuseReason::kUidFull);
        break;
    }
  };
  // 一并提交执行协程和调度条件，池可以立即分配工作协程或暂存等待。
  auto outcome = job->pool.tryEnqueueKeyed(runPreparedRequest(job),
                                           // 使用准备阶段提取的调度编号，允许请求类型自定义该编号。
                                           {.uid = *job->payload->uid,
                                            // 队列据此清理超时任务，空值表示没有队列截止时刻。
                                            .deadline = job->deadline,
                                            // 入队后由池持有回调，开始执行前会清除它。
                                            .onDiscard = std::move(onDiscard),
                                            // 停止标志的地址同时供池检查准入状态和定向撤回本处理器的任务。
                                            .ownerStopped = &keyedAdmissionStopped_});
  // 立即拒绝不会调用排队丢弃回调，必须在这里直接回应。
  switch (outcome) {
    // 池已接管任务，后续由执行协程或丢弃回调收尾。
    case Enqueue::kEnqueued:
      break;
    // 当前用户被策略明确禁用，不能通过等待空位解决。
    case Enqueue::kUidDisabled:
      // 向对端返回访问被拒。
      refuseKeyedRequest(*job, KeyedRefuseReason::kUidDisabled);
      break;
    // 当前用户的活动或排队配额无法再接收本次请求。
    case Enqueue::kUidFull:
      // 记录用户限额拒绝，区别于整个池拥塞。
      refuseKeyedRequest(*job, KeyedRefuseReason::kUidFull);
      break;
    // 池的总容量或按用户排队的总容量不足。
    case Enqueue::kPoolFull:
      // 报告池级拒绝，不改投其他队列。
      refuseKeyedRequest(*job, KeyedRefuseReason::kPoolFull);
      break;
    // 从准备检查到实际入队期间预算已耗尽。
    case Enqueue::kExpired:
      // 沿用服务端过期码，不把超时计为容量不足。
      refuseKeyedRequest(*job, KeyedRefuseReason::kRequestExpired);
      break;
    // 池或当前处理器已关闭准入。
    case Enqueue::kStopped:
      // 对入队时才观察到的停机也返回拒绝。
      refuseKeyedRequest(*job, KeyedRefuseReason::kStopped);
      break;
  }
}

// 池分配工作协程后复查排队期间可能变化的状态，再执行已解码请求。
CoTask<void> Processor::runPreparedRequest(std::shared_ptr<PreparedJob> job) {
  // 协程参数持有共享任务，下面的引用在业务挂起期间仍然有效。
  auto &rpc = job->rpc;
  // 任务排队时原连接可能已经失效。
  if (rpc.tr->invalidated()) {
    // 此时不执行方法也不再发送错误，退出后释放任务引用。
    co_return;
  }
  // 已获分配的任务可能未被待调度队列的撤回操作覆盖。
  if (keyedAdmissionStopped_.load(std::memory_order_acquire)) {
    // 在执行前观察到所属处理器停机时主动拒绝。
    refuseKeyedRequest(*job, KeyedRefuseReason::kStopped);
    // 不让已停止接纳的请求继续进入服务实现。
    co_return;
  }
  // 取得执行机会后再次检查绝对期限，刚好到期也视作过期。
  if (job->deadline && RelativeTime::now() >= *job->deadline) {
    // 报告业务执行前的最后一段调度等待耗尽了预算。
    refuseKeyedRequest(*job, KeyedRefuseReason::kRequestExpired);
    // 跳过业务调用，避免已经过期的请求引起修改。
    co_return;
  }

  // 按原服务编号及传输类型重新取得服务描述。
  auto &service = serdeServices_.getServiceById(rpc.packet.serviceId, rpc.tr->isRDMA());
  // 构建执行阶段上下文，沿用原始时间基准以保留完整排队耗时。
  serde::CallContext ctx(rpc.packet, rpc.tr, service, job->receivedAt);
  // ACLs can reload while a request is waiting for a worker.
  // 按当前规则再次鉴权，防止沿用准备时已经失效的权限。
  if (authorizeSerdeCall(ctx, service)) {
    // 在执行阶段确定最终过期检查和响应压缩策略。
    configureSerdeCall(ctx);
    // 上下文只借用已解码对象，所有权始终保留在共享任务中。
    ctx.setPreparedRequest(*job->payload);
    // 复用解码结果后仍检查动态权限和期限，业务方法返回错误可正常回包，抛出异常则走致命日志分支。
    co_await ctx.handle();
  }
}

// 汇总按用户调度各阶段的拒绝原因，并在连接可用时生成对应的协议错误。
void Processor::refuseKeyedRequest(PreparedJob &job, KeyedRefuseReason reason) {
  // 名称数组顺序须与 KeyedRefuseReason 一致，供计数和错误文本共用。
  static constexpr std::string_view names[] =
      {"uid_full", "pool_full", "preparation_full", "request_expired", "stopped", "uid_disabled"};
  // 同一指标下用不同原因标签区分各类拒绝。
  static constexpr std::string_view metric = "common.rpc.keyed_queue.refused";
  // 预先为六种原因各保存一个计数器，避免拒绝时重复构造。
  static monitor::CountRecorder recorders[] = {
      {metric, refusedTags(names[0])},
      {metric, refusedTags(names[1])},
      {metric, refusedTags(names[2])},
      {metric, refusedTags(names[3])},
      {metric, refusedTags(names[4])},
      {metric, refusedTags(names[5])},
  };
  // 通过枚举值在名称表和计数器表中选择同一项。
  auto reasonIndex = static_cast<size_t>(reason);
  // 先记录拒绝，即使连接已经失效也保留本次统计。
  recorders[reasonIndex].addSample(1);

  // 从共享任务取回与该次拒绝对应的原始请求和连接。
  auto &rpc = job.rpc;
  // 失效连接不能再用于发送拒绝响应。
  if (rpc.tr->invalidated()) {
    // 仅保留统计，由任务持有者负责释放资源。
    return;
  }
  // 选取原服务的错误处理入口，保持与正常调用相同的协议类型。
  auto &service = serdeServices_.getServiceById(rpc.packet.serviceId, rpc.tr->isRDMA());
  // 保留接收起点，让过期响应能报告请求实际已耗时长。
  serde::CallContext ctx(rpc.packet, rpc.tr, service, job.receivedAt);
  // 超出预算有独立的 RPC 错误码和过期统计。
  if (reason == KeyedRefuseReason::kRequestExpired) {
    // 通过原请求的时间戳生成过期说明并提交回包。
    ctx.onExpired();
  } else {
    // 用户禁用返回访问被拒，停机及各类容量不足统一返回请求被拒。
    const auto code = reason == KeyedRefuseReason::kUidDisabled ? StatusCode::kAccessDenied : RPCCode::kRequestRefused;
    // 将方法标识和具体原因写入错误，调用者无需再执行正常响应路径。
    ctx.onError(makeError(
        code,
        fmt::format("Refuse request {}:{}: {}", rpc.packet.serviceId, rpc.packet.methodId, names[reasonIndex])));
  }
}

// 将普通准入失败转换为统一的请求拒绝响应，保留具体原因和计数快照。
void Processor::refuseSerdeRequest(serde::MessagePacket<> &packet, TransportPtr tr, size_t flags, RefuseReason reason) {
  // 每次拒绝都累计，即使下方的限频日志被跳过。
  refusedCount(reason).addSample(1);
  // 普通入口传入加计数前的快照，无 UID 的预解码任务入队失败时则重新读数，其中包含自身。
  auto msg = fmt::format("Refuse request {}:{}, reason: {}, processing: {}",
                         packet.serviceId,
                         packet.methodId,
                         kRefuseReasonNames[static_cast<size_t>(reason)],
                         processingRequestsNum(flags));
  // Rate-limited: during an overload this fires for every incoming request
  // (hundreds of thousands per minute) and logging becomes a hot path.
  XLOGF_EVERY_MS(WARN, 1000, "{}", msg);
  // 按原服务和传输类型选择错误处理逻辑。
  auto &service = serdeServices_.getServiceById(packet.serviceId, tr->isRDMA());
  // 把连接移交给临时调用上下文，用原包标识关联这次错误。
  serde::CallContext ctx(packet, std::move(tr), service);
  // 仅提交拒绝响应，处理名额仍由调用路径的守卫或共享任务释放。
  ctx.onError(makeError(RPCCode::kRequestRefused, msg));
}

// 校验整包压缩数据并在成功解压后替换调用者持有的帧体。
Result<Void> Processor::decompressSerdeMsg(IOBufPtr &buf, TransportPtr &tr) {
  // 保存收到的压缩帧体长度，替换缓冲后仍用它统计传输字节。
  auto length = buf->length();
  // 从压缩帧估算解压空间上界，避免把压缩长度当作输出容量。
  auto bound = ZSTD_decompressBound(buf->data(), length);
  // 若无法取得合法上界，不再尝试分配输出缓冲。
  if (UNLIKELY(ZSTD_isError(bound))) {
    XLOGF(ERR, "decompress get bound error: {}, peer: {}", ZSTD_getErrorName(bound), tr->describe());
    // 压缩帧结构异常时标记连接失效。
    tr->invalidate();
    // 以请求校验失败结束，调用方不会继续解析包。
    return makeError(RPCCode::kVerifyRequestFailed);
  }
  // 按上界分配独立缓冲，解压过程中仍需读取原始压缩数据。
  auto newBuf = IOBuf::createCombined(bound);
  // 将输入和输出容量分别传给解压器，返回值还需区分错误与实际长度。
  auto ret = ZSTD_decompress(newBuf->writableBuffer(), bound, buf->data(), length);
  // 即使上界合法，解压过程中仍可能发现数据损坏。
  if (UNLIKELY(ZSTD_isError(ret))) {
    XLOGF(ERR, "decompress message error: {}, peer: {}", ZSTD_getErrorName(ret), tr->describe());
    // 解压失败时关闭后续正常收发路径。
    tr->invalidate();
    // 临时输出随作用域释放，不把部分解压结果交给上层。
    return makeError(RPCCode::kVerifyRequestFailed);
  }
  // 只将实际写入的字节标为可读，预留空间不能参与包解析。
  newBuf->append(ret);
  // 成功后才替换原缓冲，使后续载荷视图指向还原后的内容。
  buf = std::move(newBuf);
  // 成功还原一帧后才计入压缩消息总数。
  compressedCount.addSample(1);
  // 按原始帧体长度统计线上压缩字节。
  compressedBytes.addSample(length);
  // 按实际输出长度累计解压字节，排除上界预留的余量。
  decompressedBytes.addSample(ret);
  // 调用者可从替换后的缓冲继续解析通用包。
  return Void{};
}

}  // namespace hf3fs::net
