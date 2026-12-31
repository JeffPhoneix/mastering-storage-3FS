#include "common/net/RDMAControl.h"

#include <shared_mutex>

#include "common/monitor/Recorder.h"
#include "common/net/NodeSharedConcurrency.h"
#include "common/net/NodeSharedRDMABandwidth.h"
#include "common/net/Waiter.h"
#include "common/net/ib/IBSocket.h"
#include "common/serde/ClientContext.h"
#include "common/utils/BoostFileSystemWrappers.h"
#include "common/utils/Duration.h"

namespace hf3fs::net {
namespace {

monitor::ValueRecorder currentRDMATransmission{"common.rdma_control.current", std::nullopt, false};
monitor::LatencyRecorder transmissionPrepareLatency{"common.transmission.prepare_latency"};
monitor::LatencyRecorder transmissionWaitLatency{"common.transmission.wait_latency"};
monitor::LatencyRecorder transmissionNetworkLatency{"common.transmission.network_latency"};

}  // namespace

// The local map translates the negotiated verbs port to its host-wide bucket. Its lock only
// protects attachment and local config updates; cross-process reservations use the mapped bucket.
// 管理此客户端可用的共享端口和跨端口并发句柄。
struct RDMATransmissionLimiter::NodeState {
  // 每个本地设备端口分别跟踪映射、配置意图和成员状态。
  struct Port {
    // 休眠时不持成员锁，跟随时使用他人策略，匹配后才可据自身配置更新。
    enum class Membership { Dormant, Following, Configured };

    // 保留设备引用以查询端口恢复后的线速和稳定设备名。
    IBDevice::Ptr device;
    // 启动时未知线速的端口留空，首次预留时再建立映射。
    std::unique_ptr<NodeSharedRDMABandwidth> bucket;
    // 上次记录的请求比例，跟随时可能不同于实际生效比例。
    double ratio{};
    // 与比例配对的请求突发窗口，单位为秒。
    double burst{};
    // 初始未参加共享，成功打开或热加入后再切换。
    Membership membership = Membership::Dormant;
    // 保存最近一次配置错误，区分未能加入与已加入但更新失败。
    Status policyStatus = Status::OK;

    // 在节点写锁下按端口号和本次配置切换成员身份或更新策略。
    Result<Void> configure(uint8_t number, bool participate, double requestedRatio, double requestedBurst) {
      // 已接受本地配置的成员才有可用于条件发布的旧值。
      if (participate && membership == Membership::Configured) {
        // 本地参数未变且上次成功就跳过比对，其他进程发布的新值仍会被预留路径读到。
        if (policyStatus && ratio == requestedRatio && burst == requestedBurst) return Void{};
        // 旧值冲突时直接返回，保留先前接受的参数和成员身份。
        RETURN_ON_ERROR(bucket->updatePolicy(ratio, burst, requestedRatio, requestedBurst));
      // 首次加入、跟随者重试和活跃成员退出都通过成员锁切换。
      } else if (participate || membership != Membership::Dormant) {
        // A follower retries the join until the published policy matches its own.
        // It holds a membership lock but cannot use its unaccepted policy as the base for an update.
        // 返回假也已取得成员锁，只是当前策略与请求不同。
        auto matched = bucket->setParticipating(participate, requestedRatio, requestedBurst);
        // 操作失败时不把本次请求参数当成已接受的基准。
        RETURN_ON_ERROR(matched);
        // 关闭共享后仍保留映射供旧请求完成。
        if (!participate) {
          // 解除成员锁后不再约束其他进程的策略。
          membership = Membership::Dormant;
        // 热加入匹配时才允许后续按本地旧值更新。
        } else if (*matched) {
          // 标记当前请求值已获接受。
          membership = Membership::Configured;
        } else {
          // 仅首次跟随或请求值变化时记录冲突，避免每次回调重复报告。
          if (membership != Membership::Following || ratio != requestedRatio || burst != requestedBurst) {
            XLOGF(ERR,
                  "shared RDMA bandwidth policy mismatch for {}:{} (requested ratio {}, burst {}), using published "
                  "policy",
                  device->name(),
                  number,
                  requestedRatio,
                  requestedBurst);
          }
          // 跟随已发布值，下一次配置回调重新核对是否匹配。
          membership = Membership::Following;
        }
      }
      // 记住本轮请求比例，跟随期间仅用于识别重复请求。
      ratio = requestedRatio;
      // 同步保存突发秒数，防止下一轮比较混用两次请求。
      burst = requestedBurst;
      // 跟随也属于可工作的状态，无需让端口停止接收。
      return Void{};
    }
  };

  // 固定此限流器的共享目录，供启动和延迟附着共同使用。
  explicit NodeState(Path directory)
      : directory(std::move(directory)) {}

  // 为指定端口打开共享桶，只有明确参与时才执行严格策略匹配。
  Result<Void> attach(Port &port, uint8_t number, const RDMAControlConfig &config, bool participate) {
    // 端口线速以 Gbit/s 返回，每 1 Gbit/s 对应每秒 125000000 字节。
    auto lineRate = port.device->linkSpeedGbps(number) * 125'000'000ull;
    // 读取本轮希望使用的物理线速比例。
    auto ratio = config.max_rdma_write_bandwidth_ratio();
    // 取得对应的突发容忍时间。
    auto burst = config.max_rdma_write_bandwidth_burst_seconds();
    // 用设备名和端口号定位跨进程文件，避免依赖本地设备编号。
    auto opened =
        NodeSharedRDMABandwidth::open(directory, port.device->name(), number, lineRate, ratio, burst, participate);
    // 打开失败时不发布半初始化的端口映射。
    RETURN_ON_ERROR(opened);
    // 端口独占本地映射对象，后续预留直接使用它。
    port.bucket = std::move(*opened);
    // 保存打开时的比例作为后续配置比较值。
    port.ratio = ratio;
    // 记录同一次附着采用的突发窗口。
    port.burst = burst;
    // 严格参与成功即已匹配，预备映射则保持休眠。
    port.membership = participate ? Port::Membership::Configured : Port::Membership::Dormant;
    return Void{};
  }

  // 先在局部收集可用资源，所有端口处理成功后再交给节点状态。
  Result<Void> initialize(const RDMAControlConfig &config, bool participate) {
    // 确保登记文件与端口文件有共同的本地目录。
    RETURN_ON_ERROR(boostFilesystemCreateDir(directory, true));
    // 同一节点范围内所有端口共用一次并发计数。
    auto sem = NodeSharedConcurrency::open(directory);
    // 计数不可用时不单独启用带宽控制。
    RETURN_ON_ERROR(sem);
    // 临时表在任一端口失败时随作用域释放已打开的映射。
    decltype(ports) available;
    // 遍历当前进程已发现的全部设备。
    for (const auto &device : IBDevice::all()) {
      // 对每个设备登记其端口，包括尚无有效线速的端口。
      for (const auto &[number, attributes] : device->ports()) {
        // 以连接能提供的设备编号与端口号组成查找键。
        auto &port = available[{device->id(), number}];
        // 保存设备供后续按名称附着和重新查询线速。
        port.device = device;
        // A port that is down at startup can attach after PORT_ACTIVE, before its first transfer.
        // 仅线速已知时立即打开桶，其余端口保留空映射。
        if (device->linkSpeedGbps(number)) {
          // 启动阶段按初始开关选择严格加入或仅预备。
          RETURN_ON_ERROR(attach(port, number, config, participate));
        }
      }
    }
    // 完整替换端口表，此后延迟附着只更新已有表项。
    ports = std::move(available);
    // 端口准备成功后接管共享并发句柄。
    concurrency = std::move(*sem);
    return Void{};
  }

  // 只执行一次初始化，区分必须共享与允许本地运行的启动策略。
  Result<Void> start(const RDMAControlConfig &config) {
    // 独占节点状态，阻止启动、热更新和首次附着相互覆盖。
    std::unique_lock lock(mutex);
    // 缓存中已有成功或失败结果时均不重复初始化。
    if (!startupResult) {
      // 固定启动时是否要求共享，决定失败能否降级。
      bool participate = config.enable_node_shared();
      // 保存初始化结果供后续重复启动直接返回。
      startupResult = initialize(config, participate);
      // 初始化成功才公布共享资源可用。
      if (*startupResult) {
        // 发布路径开关，让申请方能看到此前初始化的资源。
        enabled.store(participate, std::memory_order_release);
        // 即便当前关闭共享也允许后续热启用。
        ready = true;
      // 仅在启动时未要求共享的情况下容忍预备失败。
      } else if (!participate) {
        XLOGF(WARN,
              "shared RDMA initialization in {} failed; this client will keep using local limits: {}",
              directory,
              startupResult->error());
        // 对外报告可本地运行，但就绪位保持假，后续更新不会重建资源。
        startupResult = Void{};
      }
    }
    // 若启动要求共享则原样返回初始化失败。
    return *startupResult;
  }

  // 热更新逐端口执行，单个失败记在相应端口上。
  void updatePolicy(const RDMAControlConfig &config) {
    // 写锁排除此实例的预留和延迟附着，其他进程仍可读取已发布的端口策略。
    std::unique_lock lock(mutex);
    // 启动未完成或已降级时不尝试访问缺失的句柄。
    if (!ready) return;
    // 本轮所有端口使用相同的成员开关。
    bool participate = config.enable_node_shared();
    // 读取准备应用到各端口的线速比例。
    auto ratio = config.max_rdma_write_bandwidth_ratio();
    // 取得与本次比例一起提交的突发秒数。
    auto burst = config.max_rdma_write_bandwidth_burst_seconds();
    // 每个端口独立检查是否需要变更成员关系或发布新值。
    for (auto &[id, port] : ports) {
      // 没有映射的端口等首次使用时再读取配置。
      if (!port.bucket) continue;
      // 传入键中的端口号，便于定位策略不匹配的设备。
      auto result = port.configure(id.second, participate, ratio, burst);
      // 成功包括继续跟随现有发布值。
      if (result) {
        // 清掉上次错误，已匹配的端口下次收到相同配置时可跳过发布。
        port.policyStatus = Status::OK;
      } else {
        // 记录错误但继续配置其余端口，已持锁者仍可按发布值预留。
        port.policyStatus = std::move(result.error());
        XLOGF(ERR,
              "updating shared RDMA bandwidth for {}:{} failed: {}",
              port.device->name(),
              id.second,
              port.policyStatus);
      }
    }
    // 完成各端口尝试后发布新申请路径，不回滚已成功的端口。
    enabled.store(participate, std::memory_order_release);
  }

  // 区分端口访问错误、预算内无法预留以及已预留所需的等待时长。
  Result<std::optional<Duration>> reserve(uint8_t device,
                                          uint8_t number,
                                          uint64_t bytes,
                                          Duration maxWait,
                                          const RDMAControlConfig &config) {
    // 常规预留共享读锁，允许多笔申请并行竞争映射里的时间字段。
    std::shared_lock lock(mutex);
    // 根据实际连接的本地设备与端口定位带宽桶。
    auto it = ports.find({device, number});
    // 未登记的端口无法归属共享预算，直接报设备错误。
    if (it == ports.end()) {
      return makeError(RPCCode::kIBDeviceNotFound, fmt::format("unregistered shared RDMA port {}:{}", device, number));
    }
    // 启动后不再替换表结构，切换锁模式时仍可引用此表项。
    auto &port = it->second;
    // 处理启动时尚未取得线速的端口。
    if (UNLIKELY(!port.bucket)) {
      // 先放开读锁再申请写锁，避免多个首次访问者互相等待。
      lock.unlock();
      {
        // 独占表项以免两个请求重复加入同一端口。
        std::unique_lock writeLock(mutex);
        // 放锁期间其他请求可能已完成附着，必须重查。
        if (!port.bucket) {
          // 用临时对象准备，失败后原表项仍可在下次重试。
          Port connected;
          // 复用启动时登记的设备以查询当前端口状态。
          connected.device = port.device;
          // 先建立休眠映射，避免按启动时的严格匹配规则拒绝热加入。
          RETURN_ON_ERROR(attach(connected, number, config, false));
          // 在写锁下重读开关，因为排队期间可能已切回本地。
          if (enabled.load(std::memory_order_relaxed)) {
            // 当前仍启用共享时按热加入规则接受或跟随策略。
            RETURN_ON_ERROR(connected.configure(number, true, connected.ratio, connected.burst));
          }
          // 只在所需步骤都完成后替换原端口状态。
          port = std::move(connected);
        }
      }
      // 退出写临界区后重新取得读锁，再检查最新的配置结果。
      lock.lock();
    }
    // A failed first join has no membership lock. Holders can always reserve against the published policy.
    // 仅休眠且配置失败才拒绝预留，正常退出共享后已选定此路径的旧请求仍可使用映射。
    if (port.membership == Port::Membership::Dormant && !port.policyStatus) return makeError(port.policyStatus);
    // 用剩余时间约束端口预留，返回空值时没有扣费。
    return port.bucket->reserve(bytes, maxWait);
  }

  // 先等端口带宽再占节点并发位，避免等待带宽期间长期占位。
  CoTryTask<Void> acquire(uint8_t deviceId,
                          uint8_t portNum,
                          uint64_t bytes,
                          std::optional<Duration> timeout,
                          const std::function<bool()> &pending,
                          const RDMAControlConfig &config) {
    // Legacy reverse apply carries no deadline. Only reserve a short distance ahead and
    // stop queueing once the original requester is gone (including advisory fallback).
    // 反向申请每轮只接受预计等待不超过五十毫秒的预留，累计排队时间可更长。
    constexpr auto lookahead = 50_ms;
    // 带期限的读从进入共享准入开始累计耗时。
    auto start = RelativeTime::now();
    // 读请求逐次扣减已用时间，反向申请每轮沿用固定窗口。
    auto remaining = [&] { return timeout ? *timeout - (RelativeTime::now() - start) : lookahead; };
    // 获取当前协程的取消信号，覆盖带宽和并发两个等待阶段。
    auto cancellation = co_await folly::coro::co_current_cancellation_token;
    // 将取消、预算耗尽和原请求消失统一作为停止条件。
    auto expired = [&] {
      // 只有提供等待表探针的反向请求才检查原请求是否仍在。
      return cancellation.isCancellationRequested() || remaining() <= Duration::zero() || (pending && !pending());
    };
    // 将异步休眠结果转成是否可以继续排队的布尔值。
    auto sleep = [](Duration delay) -> CoTask<bool> {
      // 无需等待时直接继续，不切换执行上下文。
      if (delay <= Duration::zero()) co_return true;
      // 捕获休眠期间的取消等异常结果，交由准入路径按过期处理。
      auto result = co_await folly::coro::co_awaitTry(folly::coro::sleep(delay));
      // 只有正常唤醒才进入下一步。
      co_return !result.hasException();
    };
    // 未报告字节数时跳过带宽阶段，仍须申请并发名额。
    while (bytes != 0 && !expired()) {
      // 每轮按实际端口和当前剩余预算尝试预留全部字节。
      auto reservation = reserve(deviceId, portNum, bytes, remaining(), config);
      // 未登记端口或附着错误不能靠短暂休眠解决。
      CO_RETURN_ON_ERROR(reservation);
      // 有值就不再尝试预留，零等待也可能来自不限速策略。
      if (*reservation) {
        // 被取消时返回过期，已提交的带宽预留不会回退。
        if (!co_await sleep(**reservation)) co_return makeError(RPCCode::kRequestExpired);
        // 正常等完即可申请并发位，无需再次扣费。
        break;
      }
      // 有期限时无法在预算内预留就失败，反向申请则休眠一毫秒重试。
      if (timeout || !co_await sleep(1_ms)) {
        // 预算不足或重试休眠中断都终止带宽申请。
        co_return makeError(RPCCode::kRequestExpired, "shared RDMA bandwidth admission timed out");
      }
    }
    // Peers predating the byte-count field still take a concurrency slot. The per-caller
    // threshold is re-read after each wait so a hot update also applies to queued work.
    // 并发竞争从短等待开始，避免持续调用内核探测。
    auto backoff = 50_us;
    // 每次重试前检查预算、取消和等待项存活情况。
    while (!expired()) {
      // 重新读取本调用者的热更新上限，与节点总占用比较。
      auto acquired = concurrency->tryAcquire(config.max_concurrent_transmission());
      // 内核操作错误直接结束，只有暂时无位才退避。
      CO_RETURN_ON_ERROR(acquired);
      // 成功扣位后再核对等待时间和取消状态。
      if (*acquired) {
        // 仍有效才把归还责任交给外层许可，等待项由绑定时再次检查。
        if (remaining() > Duration::zero() && !cancellation.isCancellationRequested()) co_return Void{};
        // 已过期的申请没有许可接管，必须就地还位。
        auto released = concurrency->release();
        // 归还失败优先报告系统错误。
        CO_RETURN_ON_ERROR(released);
        // 已还位的过期请求不再排队。
        break;
      }
      // 休眠不超过剩余预算，休眠中断时结束轮询。
      if (!co_await sleep(std::min(backoff, remaining()))) break;
      // 连续竞争时等待翻倍，最长一毫秒。
      backoff = std::min(backoff * 2, 1_ms);
    }
    // 未能交付有效名额时统一返回过期。
    co_return makeError(RPCCode::kRequestExpired, "shared RDMA admission expired");
  }

  // 共享文件所在目录在构造时固定。
  Path directory;
  // 读锁保护预留时的表项访问，写锁保护初始化、附着和热更新。
  std::shared_mutex mutex;
  // 空值表示尚未启动，非空时缓存首次启动的对外结果。
  std::optional<Result<Void>> startupResult;
  // 表示共享资源是否齐备，本地降级成功时仍为假。
  std::atomic<bool> ready{false};
  // 新申请读取的路径开关，不改变旧许可的归还位置。
  std::atomic<bool> enabled{false};
  // 键依次为本地设备编号和端口号，值保存映射及本地配置状态。
  std::map<std::pair<uint8_t, uint8_t>, Port> ports;
  // 同目录下所有端口合计占位，句柄在切回本地后仍保留。
  std::shared_ptr<NodeSharedConcurrency> concurrency;
};

// 无论初始模式如何都准备本地并发和网卡限流资源。
RDMATransmissionLimiter::RDMATransmissionLimiter(const RDMAControlConfig &config)
    // 借用长期配置以便热更新和轮询时读取。
    : config_(config),
      // 用初始上限设置本地可用令牌数。
      semaphore_(config.max_concurrent_transmission()),
      // 节点文件实际打开推迟到客户端启动阶段。
      shared_(std::make_unique<NodeState>(config.node_shared_directory())) {
  // 收集本地模式按设备索引所需的线速。
  std::vector<NicBandwidthLimiter::DeviceRate> nicRates;
  // 本地模式每个设备只建立一个预算，不再按端口细分。
  for (const auto &ibdev : IBDevice::all()) {
    // 缓存最快活动端口的每秒字节数，多端口不相加，线速未知时本地路径跳过带宽检查。
    nicRates.push_back({ibdev->id(), ibdev->linkSpeedGbps() * 125'000'000ull});
  }
  // 按设备编号初始化桶表，后续申请直接查表。
  bandwidthLimiter_.init(nicRates);
}

// 最后一个持有者退出后由成员析构释放端口映射与并发句柄。
RDMATransmissionLimiter::~RDMATransmissionLimiter() = default;

// 将共享资源的启动结果交给客户端决定能否继续。
Result<Void> RDMATransmissionLimiter::start() { return shared_->start(config_); }

// 就绪位说明共享资源可用，当前仍可能选择本地路径。
bool RDMATransmissionLimiter::nodeSharedReady() const { return shared_->ready; }

// 以获取语义读取与初始化或热更新配对发布的开关。
bool RDMATransmissionLimiter::nodeSharedEnabled() const { return shared_->enabled.load(std::memory_order_acquire); }

// 热更新同时维护两套资源，方便后续切换路径。
void RDMATransmissionLimiter::updateConfig() {
  // 取本轮并发目标，共享申请另在轮询时直接读取。
  auto limit = config_.max_concurrent_transmission();
  // 先按固定最大容量截断后比较，避免重复调整。
  if (semaphore_.getUsableTokens() != std::min<size_t>(limit, semaphore_.getMaxTokens()))
    // 缩容不足的部分由后续归还抵扣，不强行收回在途令牌。
    semaphore_.changeUsableTokens(limit);
  // 再更新端口策略并发布共享路径开关。
  shared_->updatePolicy(config_);
}

// 用调用时选定的模式取得带宽和并发资格，成功后交付唯一许可。
CoTryTask<RDMATransmissionPermit> RDMATransmissionLimiter::acquire(RDMATransmissionLimiterPtr owner,
                                                                   bool nodeShared,
                                                                   uint8_t deviceId,
                                                                   uint8_t portNum,
                                                                   uint64_t bytes,
                                                                   std::optional<Duration> timeout,
                                                                   std::function<bool()> pending) {
  // 没有强引用就无法保证等待和归还期间限流器仍存活。
  if (!owner) co_return makeError(StatusCode::kInvalidArg, "RDMA admission requires a shared limiter");
  // 整次申请沿用传入的路径快照，挂起期间不换计数域。
  if (nodeShared) {
    // 共享路径按端口计费，并可在原等待项消失后停止轮询。
    auto admitted = co_await shared_->acquire(deviceId, portNum, bytes, timeout, pending, config_);
    // 失败时不创建许可，也不累计已准入数量。
    CO_RETURN_ON_ERROR(admitted);
  } else {
    // 本地路径按本次读取的比率计算设备预算。
    auto ratio = config_.max_rdma_write_bandwidth_ratio();
    // 本次预留使用同一份突发窗口，等待中不重新计费。
    auto burst = config_.max_rdma_write_bandwidth_burst_seconds();
    // 主动读提供总等待期限，需要分配给两个阶段。
    if (timeout) {
      // 从申请设备带宽前开始扣减总预算。
      auto start = RelativeTime::now();
      // 无法在给定时间内取得带宽时还没有占用并发位。
      if (!co_await bandwidthLimiter_.acquireFor(deviceId, bytes, ratio, burst, *timeout)) {
        // 将带宽不足作为读准入过期返回。
        co_return makeError(RPCCode::kRequestExpired, "RDMA bandwidth admission timed out");
      }
      // 扣除实际带宽等待时间，剩余预算最低为零。
      auto remaining = std::max(Duration::zero(), *timeout - (RelativeTime::now() - start));
      // 即使预算已用尽，信号量仍会先尝试立即取位。
      if (!co_await semaphore_.co_try_wait_for(remaining)) {
        // 并发等待失败不回滚已完成的带宽扣费。
        co_return makeError(RPCCode::kRequestExpired, "RDMA concurrency admission timed out");
      }
    } else {
      // 无显式期限的本地反向申请先按设备带宽等待。
      co_await bandwidthLimiter_.acquire(deviceId, bytes, ratio, burst);
      // 再等待本地名额，是否仍有等待项在获准后核对。
      co_await semaphore_.co_wait();
    }
  }
  // 两阶段都成功才增加本实例的在途数。
  const auto current = current_.fetch_add(1, std::memory_order_relaxed) + 1;
  currentRDMATransmission.set(current);
  // 把强引用和路径快照移入许可，确保按原计数方式归还。
  co_return RDMATransmissionPermit(std::move(owner), nodeShared);
}

// 消费一次许可，归还并发位但不撤销带宽扣费。
void RDMATransmissionLimiter::signal(bool nodeShared, std::optional<Duration> latency) {
  // 先减去本实例的逻辑占用，共享内核计数随后单独归还。
  const auto current = current_.fetch_sub(1, std::memory_order_relaxed) - 1;
  currentRDMATransmission.set(current);
  // 按许可记录选择归还目标，不重新读取配置开关。
  if (nodeShared) {
    // 归还共享句柄曾取得的一个名额。
    auto result = shared_->concurrency->release();
    // 许可释放接口没有错误返回值，内核归还失败时记录严重错误。
    if (!result) XLOGF(CRITICAL, "release shared RDMA concurrency failed: {}", result.error());
  } else {
    // 本地信号量先抵扣缩容缺口，再向等待者释放令牌。
    semaphore_.signal();
  }
  // 未提供计时信息的归还不计入传输耗时。
  if (latency) {
    transmissionNetworkLatency.addSample(*latency);
  }
}

// 处理对端写入前的反向申请，把许可绑定到原业务请求。
CoTryTask<RDMATransmissionRsp> RDMAControlImpl::apply(serde::CallContext &ctx, const RDMATransmissionReq &req) {
  // 记录反向申请开始时刻，供等待表拆分准备与排队时间。
  auto startTime = RelativeTime::now();
  // 取反向调用所在连接，供共享模式核对原请求归属。
  auto *transport = ctx.transport().get();
  // 缺少传输对象时不解引用，后续用无效设备和端口占位。
  auto *ibSocket = transport ? transport->ibSocket() : nullptr;
  // 一次读取决定是否检查等待项以及选择哪套限额。
  const bool nodeShared = limiter_->nodeSharedEnabled();
  // 本地路径不提供排队期间的等待表探针。
  std::function<bool()> pending;
  // 仅共享轮询需要主动检测请求消失。
  if (nodeShared) {
    // 捕获原编号与当前连接，防止另一条连接上的同编号请求被误认。
    pending = [uuid = req.uuid, transport] { return Waiter::instance().contains(uuid, transport); };
  }
  // 复用服务持有的强引用，反向申请不另设本地截止时间。
  auto admitted = co_await limiter_->acquire(limiter_,
                                             nodeShared,
                                             // 本地带宽按设备选择，缺少套接字时使用哨兵编号。
                                             ibSocket ? ibSocket->device()->id() : UINT8_MAX,
                                             // 共享带宽还需实际端口，零不对应正常端口。
                                             ibSocket ? ibSocket->port().portNum() : 0,
                                             // 旧版对端报告零字节时只限制并发。
                                             req.bytes,
                                             /*timeout=*/std::nullopt,
                                             // 将存活探针转给协程，在多轮等待之间复用。
                                             std::move(pending));
  // An expired original request no longer owns a slot. The legacy reverse RPC still
  // acknowledges it, as it does if the waiter disappears after successful admission.
  // 共享轮询发现等待项消失、连接改绑或等待被取消时也返回空应答，没有许可移交。
  if (!admitted && admitted.error().code() == RPCCode::kRequestExpired) co_return RDMATransmissionRsp{};
  // 其余错误返回给 applyTransmission，该调用只记录失败，存储端仍会按自身条件决定是否写回。
  CO_RETURN_ON_ERROR(admitted);
  transmissionWaitLatency.addSample(RelativeTime::now() - startTime);
  // 共享模式在真正移交许可时还要核对连接，封住等待期间的竞态。
  auto *expectedTransport = admitted->nodeShared() ? transport : nullptr;
  // 在等待表分片锁下尝试移交，成功时返回原请求到申请开始的耗时。
  auto prepareLatency =
      Waiter::instance().setTransmissionPermit(req.uuid, std::move(*admitted), startTime, expectedTransport);
  // 找不到原请求、已有许可或连接不符时等待表不会接管。
  if (UNLIKELY(!prepareLatency)) {
    // 立即归还未移交的名额，传输耗时按零记录。
    admitted->release(0_ms);
  } else {
    // Waiter 在原请求应答或失败时先还位再唤醒，记录的是绑定到还位的时长。
    transmissionPrepareLatency.addSample(*prepareLatency);
  }
  // 空应答不表明许可已绑定，存储端还要等待本地网卡名额并复查原请求期限。
  co_return RDMATransmissionRsp{};
}

// 为接收端主动发起的一批读申请带时限的守卫。
CoTryTask<RDMAControlImpl::ReadGuard> RDMAControlImpl::acquireRead(uint8_t deviceId,
                                                                   uint8_t portNum,
                                                                   uint64_t bytes,
                                                                   Duration timeout) {
  // 调用前已无预算时不进入队列也不预留带宽。
  if (timeout <= Duration::zero()) co_return makeError(RPCCode::kRequestExpired, "RDMA read admission expired");
  // 按当前模式为连接上的实际读字节数申请一次许可。
  auto admitted = co_await limiter_->acquire(limiter_,
                                             limiter_->nodeSharedEnabled(),
                                             deviceId,
                                             portNum,
                                             bytes,
                                             timeout,
                                             // 主动读由拉取状态检查取消，无需反查原请求等待表。
                                             /*pending=*/{});
  // 准入失败时调用者不得继续投递读操作。
  CO_RETURN_ON_ERROR(admitted);
  // 从获准后开始计算持有时长，排队时间不计入。
  admitted->admittedAt_ = RelativeTime::now();
  // 将许可交给读协程，离开作用域时自动还位。
  co_return admitted;
}

}  // namespace hf3fs::net
