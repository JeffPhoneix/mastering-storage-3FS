#include "MgmtdClient.h"

#include <csignal>
#include <folly/Overload.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/BoundedQueue.h>
#include <folly/experimental/coro/FutureUtil.h>
#include <folly/experimental/coro/Promise.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <scn/scn.h>
#include <set>

#include "MgmtdClientCooldown.h"
#include "common/app/ApplicationBase.h"
#include "common/logging/FatalEventHandler.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/Duration.h"
#include "common/utils/LogCommands.h"
#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::client {
namespace detail {
// 从构造时刻开始计时，后台检查启动时还会重新设定起点。
MgmtdClientHeartbeatMonitor::MgmtdClientHeartbeatMonitor()
    : lastSuccess_(RelativeTime::now()) {}

// 把启动或一次成功应答作为新故障周期的起点。
void MgmtdClientHeartbeatMonitor::reset(RelativeTime now) {
  // 与检查者互斥，确保它看到的时间基准和通知标志属于同一周期。
  auto lock = std::lock_guard(mutex_);
  // 后续检查从这一时刻起计算心跳连续未成功的时长。
  lastSuccess_ = now;
  // 允许下一次超时重新领取通知。
  failureReported_ = false;
  // 新周期尚无回调完成，不能沿用上次的事件抑制状态。
  failureHandled_ = false;
  // 让锁外仍在执行的旧回调能够识别这次重置。
  ++generation_;
}

// 改变以后首次超时时可领取的通知函数。
void MgmtdClientHeartbeatMonitor::setCallback(Callback callback) {
  // 与检查者复制函数指针互斥，已领取的旧函数仍可执行。
  auto lock = std::lock_guard(mutex_);
  // 有函数时转移到共享对象，空函数则清除登记。
  callback_ = callback ? std::make_shared<Callback>(std::move(callback)) : nullptr;
}

// 在锁内判定是否首次超时，在锁外完成业务通知并按代次回写。
MgmtdClientHeartbeatMonitor::CheckResult MgmtdClientHeartbeatMonitor::check(RelativeTime now, Duration threshold) {
  // 局部共享引用让回调在并发替换后仍能安全执行。
  std::shared_ptr<Callback> callback;
  // 只有领取回调的检查者才需要保存重置代次。
  uint64_t generation = 0;
  // 返回本次采样的判定，即使回调期间已有新的成功心跳。
  CheckResult result;
  {
    // 检查与认领共用临界区，防止两个检查者重复发送故障事件。
    auto lock = std::lock_guard(mutex_);
    // 用同一相对时钟计算距上次成功或启动的间隔。
    result.elapsed = now - lastSuccess_;
    // 零阈值关闭检测，恰好达到非零阈值也算超时。
    result.overdue = threshold != Duration::zero() && result.elapsed >= threshold;
    // 认领标志只由 reset 清除，调高阈值使检查暂时通过也不会开启新周期。
    result.firstFailure = result.overdue && !failureReported_;
    // 后续检查只有仍超时才沿用已完成的回调结果。
    result.failureHandled = result.overdue && failureHandled_;
    // 仅首个观察到本轮超时的检查者取得回调执行权。
    if (result.firstFailure) {
      // 先标记再释放锁，即使没有回调或执行失败也不会反复通知。
      failureReported_ = true;
      // 固定本轮要调用的函数，后续替换只影响未来领取。
      callback = callback_;
      // 记录认领时的代次，用来识别执行期间发生的成功心跳。
      generation = generation_;
    }
  }

  // 离开临界区后才执行外部代码，让心跳成功路径可以同时重置。
  if (callback) {
    try {
      // 将实测间隔和本次阈值交给服务方同步报告。
      (*callback)(result.elapsed, threshold);
      // 函数正常返回就视为本次事件已由业务方处理。
      result.failureHandled = true;
      // 重新取得状态锁后再决定能否向后续检查共享结果。
      auto lock = std::lock_guard(mutex_);
      // 若回调期间发生重置，不把旧事件的完成状态带到新周期。
      if (generation_ == generation) {
        // 让同一周期后续超时检查抑制重复的致命事件上报。
        failureHandled_ = true;
      }
    // 标准异常只记日志，保留未处理状态以允许通用事件上报。
    } catch (const std::exception &error) {
      XLOGF(ERR, "MgmtdClient: heartbeat failure callback threw an exception: {}", error.what());
    // 其他异常同样不能越过回调边界中断超时判定。
    } catch (...) {
      XLOGF(ERR, "MgmtdClient: heartbeat failure callback threw an unknown exception");
    }
  }
  // 调用者依据超时标志决定退出，依据处理标志决定是否抑制重复事件。
  return result;
}
}  // namespace detail

namespace {
using namespace std::chrono_literals;

// 内部哨兵表示放弃当前节点但允许继续探测其他节点。
status_code_t kSkipThisNode = 65535;

// 沿用公开的管理服务接口，连接对象无需依赖具体网络实现。
using MgmtdStub = MgmtdClient::MgmtdStub;
// 普通连接和鉴权私有连接共用同一个工厂接口。
using MgmtdStubFactory = MgmtdClient::MgmtdStubFactory;
// 工作项通过实现对象访问主循环独占的状态。
using Impl = MgmtdClient::Impl;
// 通用工作项接收当前实现并返回可等待的协程，业务值由闭包另存。
using Callable = std::function<CoTask<void>(Impl &)>;

// Authorization creates private stubs outside the shared actor. Serialize only
// factory construction so existing factories need not support concurrent create().
// 将主循环与独立鉴权共用的工厂包装为串行创建入口。
class SerializedMgmtdStubFactory : public MgmtdStubFactory {
 public:
  // 接管上层提供的实际工厂，所有创建请求都经过同一把锁。
  explicit SerializedMgmtdStubFactory(std::unique_ptr<MgmtdStubFactory> factory)
      : factory_(std::move(factory)) {}

  // 为一组候选地址创建独立调用桩，返回后即可并发发送。
  std::unique_ptr<MgmtdStub> create(net::AddressList addrs) override {
    // 仅保护底层工厂的创建调用，不跨网络等待持锁。
    std::lock_guard lock(mutex_);
    // 将地址列表交给实际工厂，由调用者独占生成的桩。
    return factory_->create(std::move(addrs));
  }

 private:
  // 保存原工厂及其创建网络上下文所需的资源。
  std::unique_ptr<MgmtdStubFactory> factory_;
  // 防止鉴权协程与主循环同时进入同一工厂。
  std::mutex mutex_;
};

// 普通管理请求将整个 RPC 状态码类别纳入换址判断。
bool isNetworkError(status_code_t code) { return StatusCode::typeOf(code) == StatusCodeType::RPC; }

// 独立鉴权只对列出的传输故障、拒绝或过期尝试下一组地址。
bool retryStorageAdminValidation(status_code_t code) {
  // 按具体错误码筛选，避免把权限拒绝当成连接故障。
  switch (code) {
    // 请求超时或连接建立失败后仍可在总预算内换节点。
    case RPCCode::kTimeout:
    case RPCCode::kConnectTimeout:
    case RPCCode::kConnectFailed:
    case RPCCode::kConnectRetryable:
    // 发送、套接字及 RDMA 传输错误也允许换址。
    case RPCCode::kSendFailed:
    case RPCCode::kSocketError:
    case RPCCode::kSocketClosed:
    case RPCCode::kRDMAPostFailed:
    case RPCCode::kRDMAError:
    // 对端拒收或请求过期也可继续尝试其他管理节点。
    case RPCCode::kRequestRefused:
    case RPCCode::kRequestExpired:
      // 允许外层循环在重新检查期限后继续。
      return true;
    default:
      // 其余错误直接交回鉴权调用者，不通过切换节点反复验证。
      return false;
  }
}

// Mgmtd endpoints advertised under the "Mgmtd" service, filtered to the configured network type.
// Shared by the actor's connection map and by out-of-actor callers (storage-admin validation), so
// both always agree on where an mgmtd can be reached.
// 从节点公布的服务组中选出网络类型匹配的管理服务端点。
std::vector<net::Address> mgmtdAddresses(const std::vector<flat::ServiceGroupInfo> &serviceGroups,
                                         const MgmtdClient::Config &config) {
  // 只提取名为 Mgmtd 的服务，避免连接同一节点的其他端口。
  return flat::extractAddresses(serviceGroups, "Mgmtd", config.network_type());
}

// Ordered, deduplicated candidate groups for out-of-actor mgmtd RPCs: the current primary mgmtd
// (per routing status) first, then the other mgmtd nodes, then the configured bootstrap addresses.
// The actor probes via its connection map instead, but both sides use mgmtdAddresses() above and
// the same config filtering here, so a new address source only needs to be added in one place.
// 为绕过主循环的鉴权构造有序地址组，路由为空时仍能使用配置入口。
std::vector<std::vector<net::Address>> mgmtdCandidates(const MgmtdClient::Config &config,
                                                       const flat::RoutingInfo *routing) {
  // 每组交给一个私有调用桩，组间按加入顺序尝试。
  std::vector<std::vector<net::Address>> candidates;
  // 去重范围覆盖路由节点和配置入口，优先保留先出现的地址。
  std::set<net::Address> seen;
  // 将同一来源中还未使用的有效地址合为一组。
  auto addCandidate = [&](std::vector<net::Address> addresses) {
    // 暂存本组筛选结果，避免为全被过滤的来源创建空桩。
    std::vector<net::Address> fresh;
    // 逐个端点校验，单个地址不可用不影响同组其他地址。
    for (auto address : addresses) {
      // 零地址没有可连接的端点，直接跳过。
      if (address == net::Address(0)) continue;
      // 已限制网络类型时排除其他传输方式。
      if (config.network_type() && address.type != *config.network_type()) continue;
      // 首次见到地址才保留，避免把总预算花在重复入口上。
      if (seen.insert(address).second) fresh.push_back(address);
    }
    // 只有至少一个新端点才值得发起一次鉴权尝试。
    if (!fresh.empty()) candidates.push_back(std::move(fresh));
  };
  // 首次路由尚未到达时跳过节点枚举。
  if (routing != nullptr) {
    // 分两遍先收集快照中的主节点，再收集其他管理节点。
    for (bool primary : {true, false}) {
      // 从同一份快照读取节点角色、状态和地址。
      for (const auto &[id, node] : routing->nodes) {
        // 只有管理节点且主从分类与当前轮一致才可入选。
        if (node.type == flat::NodeType::MGMTD && (node.status == flat::NodeStatus::PRIMARY_MGMTD) == primary) {
          // 将该节点符合网络限制的管理端点一起提交筛选。
          addCandidate(mgmtdAddresses(node.app.serviceGroups, config));
        }
      }
    }
  }
  // 配置地址各自成组，排在所有路由候选之后。
  for (auto address : config.mgmtd_server_addresses()) addCandidate({address});
  // 空列表由鉴权入口转换成找不到管理端点的错误。
  return candidates;
}

// 让不同工作项共用可选应答机制，值类型决定等待者收到的结果。
template <typename T, typename Value>
struct WorkItemBase {
  // 有等待者时由主循环兑现结果，仅触发的请求不分配应答端。
  std::optional<folly::coro::Promise<Result<Value>>> promise;

  // 同时创建具体工作项和与之配对的结果等待任务。
  static auto makeItemWithWaiter(auto &&...args) {
    // 把请求参数交给具体工作项持有，供稍后出队执行。
    T item(std::forward<decltype(args)>(args)...);
    // 两端传递完整业务结果，远端错误也能唤醒等待者。
    auto [promise, future] = folly::coro::makePromiseContract<Result<Value>>();
    // 发送端随工作项进入队列，归消费协程使用。
    item.promise = std::move(promise);
    // 提交者保留接收任务，入队成功后才等待它。
    return std::make_pair(std::move(item), folly::coro::toTask(std::move(future)));
  }

  // 无需应答时只构造工作项，避免产生无人消费的结果。
  static auto makeItem(auto &&...args) { return T(std::forward<decltype(args)>(args)...); }
};

// 退出项排在已接收的工作之后，主循环处理到它时通知停止方。
struct ExitWorkItem : WorkItemBase<ExitWorkItem, Void> {};

// 刷新项把请求策略和来源一起带过排队阶段。
struct RefreshWorkItem : WorkItemBase<RefreshWorkItem, Void> {
  // 为真时向主节点提交版本零，要求返回完整快照。
  bool force = false;
  // 持有触发原因的副本，避免排队期间原字符串视图失效。
  String reason;
  // 仅周期刷新允许在访问主节点前询问从节点。
  bool viaFollower = false;

  // 保存本次提交的强制标志、原因和从节点许可。
  RefreshWorkItem(bool f, std::string_view r, bool v)
      : force(f),
        reason(r),
        viaFollower(v) {}
};

// 心跳内容在出队时读取，等待者可取得完整心跳应答。
struct HeartbeatWorkItem : WorkItemBase<HeartbeatWorkItem, mgmtd::HeartbeatRsp> {};

// 通用管理操作通过闭包在主循环内执行，队列只传递完成信号。
struct CallableWorkItem : WorkItemBase<CallableWorkItem, Void> {
  // 方法名视图用于出队日志，调用方提供的名字须覆盖等待期。
  std::string_view methodName;
  // 保存实际调用，执行后由闭包把业务结果写回提交协程。
  Callable callable;

  // 借用方法名并接管可调用对象，直至主循环执行完毕。
  CallableWorkItem(std::string_view name, Callable c)
      : methodName(name),
        callable(std::move(c)) {}
};

// 用统一队列承载四类任务，由主循环按活动类型分派。
struct WorkItem {
  // 每个队列元素只携带一种操作及其对应的可选应答端。
  std::variant<ExitWorkItem, RefreshWorkItem, HeartbeatWorkItem, CallableWorkItem> variant;

  // 将需要等待的具体任务封装为队列元素，并分离接收端。
  template <typename WI>
  static auto makeItemWithWaiter(auto &&...args) {
    // 先按具体类型建立结果通道，保留其应答值类型。
    auto [wi, waitItem] = WI::makeItemWithWaiter(std::forward<decltype(args)>(args)...);
    // 分配可在生产者和消费者之间移交所有权的外层对象。
    auto item = std::make_unique<WorkItem>();
    // 将具体任务连同发送端移入队列元素。
    item->variant = std::move(wi);
    // 提交者移交工作项后仍通过独立任务等待结果。
    return std::make_pair(std::move(item), std::move(waitItem));
  }

  // 为只要求入队的调用构造不带结果通道的队列元素。
  template <typename WI>
  static auto makeItem(auto &&...args) {
    // 直接创建具体任务，不生成等待协程。
    auto wi = WI::makeItem(std::forward<decltype(args)>(args)...);
    // 外层对象由队列接管并在消费结束后释放。
    auto item = std::make_unique<WorkItem>();
    // 保存任务类型，供出队时选择对应处理函数。
    item->variant = std::move(wi);
    // 只返回提交所需的工作项所有权。
    return std::move(item);
  }
};

// 主循环为每个已知管理节点保存地址游标和当前地址的调用桩。
struct Conn {
  // 零表示只知道入口地址、尚未确定节点身份。
  flat::NodeId nodeId{0};
  // 同一节点可轮换的管理服务端点，使用前必须非空。
  std::vector<net::Address> addrs;

  // 取得当前发送或探测所用的单个端点。
  net::Address addr() const {
    // 连接建立方必须提供能被当前游标索引的地址列表。
    assert(addrIdx_ < addrs.size());
    // 故障切换前重复调用会选中同一地址。
    return addrs[addrIdx_];
  }

  // 对同一端点惰性创建并复用调用桩。
  MgmtdStub &stub(MgmtdStubFactory &factory) {
    // 首次使用或刚换址时需要重建网络上下文。
    if (!stub_) {
      // 只绑定当前地址，地址轮换由连接对象控制。
      stub_ = factory.create(addr());
    }
    // 返回借用引用，换址会销毁其指向的桩。
    return *stub_;
  }

  // 发生传输失败时放弃旧桩并循环选择下一地址。
  void switchAddr() {
    // 清除绑定旧地址的桩，避免新游标仍通过旧端点发送。
    stub_.reset();
    // 到达末尾后回到首地址，是否已经试过由本轮探测集合判断。
    addrIdx_ = (addrIdx_ + 1) % addrs.size();
  }

 private:
  // 从首个地址开始，成功后继续沿用当前下标。
  size_t addrIdx_{0};
  // 桩随连接独占保存，切换地址时立即失效。
  std::unique_ptr<MgmtdStub> stub_;
};

}  // namespace

// 用单个消费协程串行推进连接、版本和请求状态，外部通过队列或共享快照交互。
struct MgmtdClient::Impl {
  // 一次调用中的找主与错误恢复共用探测记录，独立入口探测另建记录。
  struct ProbeContext {
    // 按地址记录本轮要避开的端点，一个非主节点可一次加入全部地址。
    robin_hood::unordered_set<net::Address> probedAddrs;

    // 判断切换后的端点是否又落回已排除的地址。
    bool probed(net::Address addr) const { return probedAddrs.contains(addr); }
  };

  // How an attempt to refresh from a follower ended. Skipped* means no follower was asked at all.
  // 区分未尝试、尝试失败和已接受，只有实际失败才计算新的冷却期。
  enum class RelayAttempt { SkippedDisabled, SkippedCooldown, SkippedNoCandidate, SkippedNoSnapshot, Failed, Accepted };

  // What refreshViaFollower() reports to refreshRoutingInfoImpl(), which decides the cooldown: the
  // final value depends on whether the fallback to the primary also failed, and on whether the world
  // changed while it ran.
  // 把从节点尝试的结果带回主节点回退路径，等回退结束再决定等待多久。
  struct RelayOutcome {
    // 默认视为未启用中继，直接访问主节点不会产生失败惩罚。
    RelayAttempt kind = RelayAttempt::SkippedDisabled;
    // 记录从节点调用耗时，用于延迟采样和失败分档。
    Duration took{};            // how long the attempt took (only for latency; not the cooldown)
    // 暂存按失败原因算出的等待时长，主节点结果可能覆盖它。
    Duration cooldownCost{};    // what the failure costs when the world is not broken
    // 以从节点调用结束的单调时刻为冷却起点。
    SteadyTime legEnd{};        // when the attempt ended; the cooldown is anchored here
    // 保存失败分类，区分版本异常与普通通信失败。
    std::string_view result{};  // the result instance: error / timeout / not_newer
  };

  // The believed primary is written only here. The world moved on when the primary is another node
  // than the last one known, and then a cooldown taken in the old world (a black hole, a doomed
  // follower) no longer applies. Setting it to 0 (give up, probe again) is not a change of world,
  // and neither is finding the same primary again afterwards: both keep the cooldown.
  // 统一更新当前主节点猜测，并在非零主节点身份改变时撤销旧冷却。
  void setPrimaryMgmtdId(flat::NodeId id) {
    // 即使传入零也要覆盖当前选择，使下次请求重新找主。
    primaryMgmtdId_ = id;
    // 清零再选回同一编号不换代，非主错误提示的不同编号即使尚未验证也会换代。
    if (id == flat::NodeId(0) || id == knownPrimaryMgmtdId_) return;
    // 保存最近一次非零选择，跨越探测失败进行比较。
    knownPrimaryMgmtdId_ = id;
    // 让正在回退的刷新识别其原先依据的主节点已改变。
    ++primaryGeneration_;
    // 新主节点下允许立即重新尝试从节点。
    relayRetryAfter_ = SteadyTime{};
    static monitor::CountRecorder resetCount("MgmtdClient.RoutingInfoRelayCooldownReset");
    resetCount.addSample(1, monitor::instanceTagSet("primary_changed"));
  }

  // 首次业务调用失败后尝试换址或重新找主，成功才允许重发。
  CoTryTask<void> retryOnError(ProbeContext &probeContext, Conn &conn, Status &error) {
    // 根据原错误更新排除集合，并取得可直接重试或继续探测的节点。
    auto switchRes = co_await trySwitchProbeTarget(probeContext, conn, error);
    // 只有跳过节点的内部信号能继续搜索，业务错误原样结束请求。
    if (switchRes.hasError() && switchRes.error().code() != kSkipThisNode) CO_RETURN_ERROR(switchRes);
    // 成功取得候选时区分原节点换址和跨节点提示。
    if (!switchRes.hasError()) {
      // 仍是原节点时可直接用切换后的地址重发。
      if (*switchRes == conn.nodeId) co_return Void{};
      // 将提示的其他节点设为优先探测对象，随后验证它是否为主。
      setPrimaryMgmtdId(*switchRes);
    }
    // 跨节点提示和跳过当前节点都要重新找主，前者优先验证提示中的编号。
    auto primaryRes = co_await probePrimary(probeContext);
    // 探测正常结束也可能没有主节点，必须同时检查可选值。
    if (!primaryRes.hasError() && primaryRes->has_value()) {
      // 将找到的主节点留给本次重发和后续调用。
      setPrimaryMgmtdId(primaryRes->value());
      // 通知外层可以执行唯一一次业务重试。
      co_return Void{};
    }
    // 搜索未得到主节点时清空选择，让下一次操作重新连接。
    setPrimaryMgmtdId(flat::NodeId(0));  // force fresh probe next time
    // 探测错误和未找到主节点统一折算为找主失败。
    co_return makeError(MgmtdClientCode::kPrimaryMgmtdNotFound);
  }

  // 将非主提示、传输错误和不可重试的业务错误分开处理。
  CoTryTask<flat::NodeId> trySwitchProbeTarget(ProbeContext &probeContext, Conn &conn, Status &error) {
    // 先读取错误类别，非主响应还要解析原始消息。
    auto code = error.code();
    // 只有传输层错误或明确的非主响应才改变探测路径。
    if (isNetworkError(code) || code == MgmtdCode::kNotPrimary) {
      // 节点声明自己非主时，更换同一节点的地址也无法改变角色。
      if (code == MgmtdCode::kNotPrimary) {
        XLOGF(INFO, "MgmtdClient: mark node as NotPrimary {} {}", conn.nodeId, serde::toJsonString(conn.addrs));
        // 将该节点全部入口标记为本轮已排除。
        probeContext.probedAddrs.insert(conn.addrs.begin(), conn.addrs.end());

        // 用无符号编号接收服务端给出的主节点提示。
        uint32_t id = 0;
        // 从错误消息读取编号，解析不出时改由外层继续搜索。
        auto result = scn::scan(String(error.message()), "{}", id);
        // 解析成功只说明有编号，仍须确认本地知道如何连接。
        if (result) {
          // 连接表中已有该节点才能直接跟随提示。
          if (mgmtds_.contains(flat::NodeId(id))) {
            XLOGF(INFO, "MgmtdClient: found potential primary: {}", flat::NodeId(id));
            // 把可定位的节点交给调用者决定下一跳。
            co_return flat::NodeId(id);
          } else {
            XLOGF(WARN, "MgmtdClient: found unknown potential primary: {}", flat::NodeId(id));
          }
        }
        // 未提供可用提示时允许外层改探其他节点。
        co_return makeError(kSkipThisNode);
      } else {
        // 传输错误先只排除失败的端点，保留同一节点的其他入口。
        probeContext.probedAddrs.insert(conn.addr());
        // 丢弃旧桩并把地址游标推进一位。
        conn.switchAddr();
        // 下一地址尚未排除时可以留在原节点。
        if (!probeContext.probed(conn.addr())) {
          // 返回相同编号让外层在新地址上继续。
          co_return conn.nodeId;
        }
        XLOGF(INFO, "MgmtdClient: mark node as Skipped {} {}", conn.nodeId, serde::toJsonString(conn.addrs));
        // 切换一次后仍命中排除集合就放弃整个节点。
        probeContext.probedAddrs.insert(conn.addrs.begin(), conn.addrs.end());
        // 交由外层枚举其他可连接的管理节点。
        co_return makeError(kSkipThisNode);
      }
    }
    // 其他错误保留原状态与消息，供版本修复或调用者处理。
    co_return makeError(std::move(error));
  }

  // 普通操作在同一探测上下文中至多发送两次业务请求。
  template <typename F>
  auto withRetry(std::string_view methodName, F &&f) -> std::invoke_result_t<F, MgmtdStub &> {
    // 将本次找主排除的地址传给后续故障恢复。
    ProbeContext probeContext;
    // 主节点未知才初始化并探测，失败时尚未执行实际操作。
    if (primaryMgmtdId_ == 0) CO_RETURN_ON_ERROR(co_await connect(probeContext));

    // 首次失败且恢复成功才进入第二轮，探测请求另行计数。
    for (bool retried = false;;) {
      // 每轮重新查找连接，以采用恢复阶段选出的节点。
      auto &conn = getMgmtdConn(primaryMgmtdId_);
      // 复用现有桩或按新地址创建，交给具体操作发送。
      auto &stub = conn.stub(*mgmtdStubFactory_);
      // 用方法名区分首次发送与恢复后重发的日志。
      if (retried)
        XLOGF(INFO, "MgmtdClient: retry {} via {} {}", methodName, conn.nodeId, conn.addr());
      else
        XLOGF(DBG3, "MgmtdClient: execute {} via {} {}", methodName, conn.nodeId, conn.addr());
      // 等待本轮业务应答，期间主循环不会消费下一项。
      auto res = co_await f(stub);
      LOG_RESULT(DBG, res, "MgmtdClient: {}", methodName);
      // 成功或已耗尽一次重试时直接结束本次操作。
      if (!res.hasError() || retried) {
        // 重发后仅 RPC 类错误清空主节点，第二次收到非主提示也直接返回，不再跟随提示。
        if (retried && res.hasError() && isNetworkError(res.error().code())) {
          // 清空主节点选择，把重新探测留给下次调用。
          setPrimaryMgmtdId(flat::NodeId(0));  // force fresh probe next time
        }
        // 将最终应答或第二次错误交给具体业务处理。
        co_return res;
      }

      // 首次错误若无法通过换址或找主恢复，直接返回恢复路径给出的错误。
      CO_RETURN_ON_ERROR(co_await retryOnError(probeContext, conn, res.error()));
      // 恢复成功后标记重试额度已用，防止持续重发。
      retried = true;
    }
  }

  // 接管集群身份和工厂，借用配置并按构造时容量建立有界队列。
  Impl(String clusterId, std::unique_ptr<MgmtdStubFactory> stubFactory, const Config &config)
      : clusterId_(std::move(clusterId)),
        // 统一包装工厂，让独立鉴权与主循环可以共享创建入口。
        mgmtdStubFactory_(std::make_unique<SerializedMgmtdStubFactory>(std::move(stubFactory))),
        config_(config),
        // 队列容量在构造时固定，后续热更新不重建队列。
        workItems_(config_.work_queue_size()) {
    // 确认跳过节点的内部码不与有效业务错误类别重合。
    assert(StatusCode::typeOf(kSkipThisNode) == StatusCodeType::Invalid);
  }

  // 析构时同步执行停止流程，已停止时由入口直接返回。
  ~Impl() { folly::coro::blockingWait(stop()); }

  // 将任意管理操作投递给主循环，等待闭包写回具体响应。
  template <typename Op>
  auto invoke(Op &op) -> CoTryTask<typename Op::ResType> {
    // 以操作对象的实际结果类型执行带日志和计量的调用。
    auto handler = [&](Impl &impl) -> CoTryTask<typename Op::ResType> { CO_INVOKE_OP_DBG(op, "", impl); };
    // 在提交协程帧中预留结果，闭包完成前保持未知状态。
    Result<typename Op::ResType> res = makeError(StatusCode::kUnknown);
    // 闭包借用操作和结果槽，先等待业务处理再写回。
    auto callable = [&](Impl &impl) -> CoTask<void> { res = co_await handler(impl); };
    // 等待队列完成信号以维持引用有效，提交失败则直接传播队列错误。
    CO_RETURN_ON_ERROR(co_await pushCallable(op.methodName(), std::move(callable)));
    // 完成信号只说明闭包已返回，业务是否成功由该结果决定。
    co_return res;
  }

  // 为通用闭包建立独立的完成通知并尝试提交。
  CoTryTask<void> pushCallable(std::string_view methodName, Callable callable) {
    // 方法名随闭包入队，等待端留在当前协程。
    auto [item, waitItem] = WorkItem::makeItemWithWaiter<CallableWorkItem>(methodName, std::move(callable));
    // 队列已关闭或已满时没有消费者会应答，立即返回错误。
    CO_RETURN_ON_ERROR(tryEnqueue(std::move(item)));
    // 等主循环执行完闭包再让外层读取结果槽。
    co_return co_await std::move(waitItem);
  }

  // 启动唯一的消费协程，并允许调用者把周期工作推迟到初始化之后。
  CoTask<void> start(folly::Executor *backgroundExecutor, bool startBackground) {
    // 与停止和普通入队共用运行锁，避免重复启动消费者。
    auto lock = std::unique_lock(backgroundRunningMu);
    // 已经运行时保留原执行器和主循环。
    if (backgroundRunning == false) {
      // 未传后台执行器时沿用启动协程所在的执行器。
      if (!backgroundExecutor) backgroundExecutor = co_await folly::coro::co_current_executor;
      // 保存执行器供延迟启动任务和异步刷新调度。
      backgroundExecutor_ = backgroundExecutor;
      // 把长期运行的消费协程调度出去，启动方不等待它退出。
      actor().scheduleOn(backgroundExecutor).start();
      // 放开独立鉴权和异步刷新入口。
      stopping_ = false;
      XLOGF(INFO, "MgmtdClient: started");
    }

    // 只有要求启动且尚无运行器时才登记周期任务。
    if (startBackground && !backgroundRunner_) {
      // 在运行锁内创建任务，避免与补启动路径重复注册。
      startBackgroundTasksWithLock();
    }

    // 发布运行状态，等锁的生产者随后才能向队列提交。
    backgroundRunning = true;
  }

  // 供先启动主循环、再准备心跳等数据的调用方补启任务。
  CoTask<void> startBackgroundTasks() {
    // 与首次启动串行检查运行器是否已经创建。
    auto lock = std::unique_lock(backgroundRunningMu);
    // 主循环未启动或已经有运行器时均不重复创建。
    if (backgroundRunning == true && !backgroundRunner_) {
      // 复用首次启动的注册流程和保存的执行器。
      startBackgroundTasksWithLock();
    }
    co_return;
  }

  // 调用方持有运行锁，按当前开关注册各条独立周期循环。
  void startBackgroundTasksWithLock() {
    // 每次注册前要求还没有负责周期任务的运行器。
    assert(!backgroundRunner_);
    // 使用主循环选定的执行器承载周期任务。
    backgroundRunner_ = std::make_unique<BackgroundRunner>(backgroundExecutor_);

    // 包装基础周期读取函数，让不同客户端的刷新和续期错开。
    auto makeJitteredGetter = [this](auto baseGetter) -> BackgroundRunner::IntervalGetter {
      // 每轮结束后重新计算间隔，运行器换算到微秒后若为零就结束该任务。
      return [this, baseGetter]() -> Duration {
        // 先取得含退避在内的本轮基础间隔。
        auto base = baseGetter();
        // 每次读取最新抖动比例，运行期间改值即可影响后续间隔。
        auto ratio = config_.interval_jitter_ratio();
        // 比例或基础周期非正时不增加等待。
        if (ratio <= 0.0 || base <= Duration::zero()) return base;
        // 将比例换算成随机延迟的纳秒上界。
        auto jitterNs = static_cast<uint64_t>(static_cast<double>(base.count()) * ratio);
        // 不足一纳秒时保留原间隔，避免零范围取随机数。
        if (jitterNs == 0) return base;
        // 只向后延迟，因此最终间隔可能超过退避上限。
        return base + Duration(std::chrono::nanoseconds(folly::Random::rand64(jitterNs)));
      };
    };

    // 注册时开关关闭就不创建刷新循环，之后每轮复查仅适用于已注册任务。
    if (config_.enable_auto_refresh()) {
      // 根据连续自动刷新失败次数计算下轮基础间隔。
      auto backoffGetter = [this]() -> Duration {
        // 热更新后的常规间隔作为退避起点。
        auto base = config_.auto_refresh_interval();
        // 上限不大于起点时按固定周期运行。
        auto maxInterval = config_.auto_refresh_backoff_max_interval();
        // 只需取得失败次数，不依靠这个原子量同步路由内容。
        auto failures = autoRefreshFailures_.load(std::memory_order_relaxed);
        // 尚无连续失败或禁用退避时直接使用常规周期。
        if (failures == 0 || maxInterval <= base) return base;
        // 每轮从基础值重算，配置变化不受上轮累计值限制。
        auto interval = base;
        // 每次失败对应一次翻倍，最多计算三十二次且到上限即停。
        for (uint32_t i = 0; i < std::min(failures, 32u) && interval < maxInterval; ++i) {
          // 延长失败后的刷新间隔，减少持续不可用时的请求频率。
          interval = interval * 2;
        }
        // 截断最后一次翻倍可能产生的超额部分。
        return std::min(interval, maxInterval);
      };
      // 运行器先执行一次刷新，再按本轮开始时间计算剩余等待。
      backgroundRunner_->start(
          "AutoRefresh",
          [this] { return autoRefresh(); },
          // 在退避结果上增加随机延迟，分散多客户端重试。
          makeJitteredGetter(std::move(backoffGetter)));
    }
    // 仅为启用自动心跳的角色注册节点上报循环。
    if (config_.enable_auto_heartbeat()) {
      // 心跳独立排队，不随路由刷新失败次数退避。
      backgroundRunner_->start(
          "AutoHeartbeat",
          [this] { return autoHeartbeat(); },
          // 直接采用配置的心跳周期，避免额外随机延迟。
          config_.auto_heartbeat_interval_getter());
    }
    // 会话型客户端按开关注册续期任务。
    if (config_.enable_auto_extend_client_session()) {
      // 周期调用与手动续期共用主循环保存的会话版本。
      backgroundRunner_->start(
          "AutoExtendClientSession",
          [this] { return autoExtendClientSession(); },
          // 只对续期基础间隔施加抖动，不复用刷新退避。
          makeJitteredGetter(config_.auto_extend_client_session_interval_getter()));
    }

    // 从后台任务启动时重新计时，排除此前初始化耗时。
    heartbeatMonitor_.reset(RelativeTime::now());
    // 即使没有自动心跳也注册检查，是否生效由阈值控制。
    backgroundRunner_->start(
        "CheckHeartbeatFreeInterval",
        [this] { return checkHeartbeatFreeInterval(); },
        // 每秒检查一次，实际触发取决于检查时是否已达到阈值。
        [] { return 1_s; });
  }

  // 先阻止新鉴权和异步刷新，再等在途工作收尾并向主循环投递退出项。
  CoTask<void> stop() {
    // 在锁内接走后台刷新句柄，锁外才能等待其入队和执行。
    auto refreshTask = folly::SemiFuture<Result<Void>>::makeEmpty();
    // 保存当前这批鉴权共用的完成信号，跨越后续协程挂起点。
    std::shared_ptr<folly::coro::Baton> authDrained;
    {
      // 先锁住异步触发入口，避免取走句柄时又调度新刷新。
      auto refreshLock = std::unique_lock(asyncRefreshMu_);
      // 再锁运行状态，与启动、普通入队和另一停止调用互斥。
      auto lock = std::unique_lock(backgroundRunningMu);
      // 未启动或已有停止方时直接返回，重复调用不会等待首个停止方完成。
      if (!backgroundRunning || stopping_) co_return;
      {
        // 与鉴权入口的检查和计数互斥，使关闭时不会漏掉已获准的调用。
        auto authLock = std::lock_guard(authMu_);
        // 先拒绝新鉴权和异步触发，普通提交只检查 backgroundRunning，此时心跳等工作仍能入队。
        stopping_ = true;
        // 取得当前批次的信号，最后退出的鉴权协程负责唤醒停止方。
        authDrained = authDrained_;
      }
      // 移走唯一异步任务后释放各把锁，避免等待期间阻塞生产者。
      refreshTask = std::move(asyncRefreshTask_);
    }
    // Private authorization stubs still reference the underlying network client.
    // Drain them before stop permits the owner to destroy that client.
    // 没有登记过鉴权才缺少信号，计数归零到锁外发信号之间仍需等待。
    if (authDrained) {
      // 屏蔽外层取消，等私有调用桩用完底层网络客户端。
      co_await folly::coro::co_withCancellation(CancellationToken{}, *authDrained);
    }
    // Keep the queue open: the async refresh may still need to enqueue work.
    // 只有实际调度过的异步刷新才有可等待的句柄。
    if (refreshTask.valid()) {
      // 等待刷新结束，返回错误或抛出异常都不阻止停机。
      co_await folly::coro::co_awaitTry(std::move(refreshTask));
    }
    {
      // 等待期间已释放运行锁，重新取得它再关闭普通入口。
      auto lock = std::unique_lock(backgroundRunningMu);
      // 若此时已经停止接收，避免重复向队列投递退出项。
      if (backgroundRunning == false) co_return;
      // 在同一锁下禁止普通提交，确保之后没有新工作排到退出项后面。
      backgroundRunning = false;
    }
    // 为退出项建立应答通道，区分入队和消费者实际收到退出指令。
    auto [item, waitItem] = WorkItem::makeItemWithWaiter<ExitWorkItem>();
    // 队列满时等待空位，退出指令不能像普通工作那样立即失败。
    co_await workItems_.enqueue(std::move(item));
    XLOGF(INFO, "MgmtdClient: wait for stop");
    // 等主循环处理完前面各项并兑现退出应答。
    co_await std::move(waitItem);
    // 延迟启动且从未创建周期任务时无需停止运行器。
    if (backgroundRunner_) {
      // 请求取消周期任务并等待所有运行循环释放捕获对象。
      co_await backgroundRunner_->stopAll();
      // 运行器结束后释放其持有的执行器引用。
      backgroundRunner_.reset();
    }
    XLOGF(INFO, "MgmtdClient: stopped");
  }

  // 执行一轮自动刷新，并只用这条路径的最终结果更新退避计数。
  CoTask<void> autoRefresh() {
    // 已注册任务支持运行期间关闭，本轮不访问管理端。
    if (!config_.enable_auto_refresh()) {
      XLOGF(INFO, "MgmtdClient: AutoRefresh is disabled, skip");
      // 跳过本轮时保留原失败计数，运行器仍按周期调度。
      co_return;
    }
    // 等待从节点尝试及必要的主节点回退，按整体结果计一次。
    auto res = co_await autoRefreshRoutingInfo();
    LOG_RESULT(DBG, res, "MgmtdClient: AutoRefresh");

    // 队列关闭属于生命周期结束，不算管理端故障。
    if (res.hasError() && res.error().code() == MgmtdClientCode::kExit) {
      // 结束本轮而不增加退避。
      co_return;
    }

    // 队列满也计入连续失败，实际间隔是否增长还取决于退避开关和上限。
    if (res.hasError()) {
      // 原子递增并取得包含本轮在内的连续失败数。
      auto failures = autoRefreshFailures_.fetch_add(1, std::memory_order_relaxed) + 1;
      XLOGF(WARN, "MgmtdClient: AutoRefresh failed {} time(s) in a row: {}", failures, res.error());
    } else {
      // 空应答和引导期保留旧图都算成功，即使本地版本未变也清零。
      autoRefreshFailures_.store(0, std::memory_order_relaxed);
    }
  }

  // 按周期提交节点心跳，成功计时统一由主循环更新。
  CoTask<void> autoHeartbeat() {
    // 运行期间关闭自动心跳后，保留任务但跳过本次发送。
    if (!config_.enable_auto_heartbeat()) {
      XLOGF(INFO, "MgmtdClient: AutoHeartbeat is disabled, skip");
      // 等下一轮再次读取开关。
      co_return;
    }
    // 等待本次心跳处理完再由运行器安排下一轮。
    auto res = co_await heartbeat();
    LOG_RESULT(DBG, res, "MgmtdClient: AutoHeartbeat");

    // 关闭队列时不在本轮另行重试。
    if (res.hasError() && res.error().code() == MgmtdClientCode::kExit) {
      co_return;
    }
  }

  // 为已发布的客户端会话执行一次周期续期。
  CoTask<void> autoExtendClientSession() {
    // 每轮复查开关，关闭时不构造请求。
    if (!config_.enable_auto_extend_client_session()) {
      XLOGF(INFO, "MgmtdClient: AutoExtendClientSession is disabled, skip");
      // 跳过本轮不会清除已缓存的会话版本。
      co_return;
    }
    // 操作本身不携带会话数据，轮到执行时才读取。
    ExtendClientSessionOp op;
    // 通过主循环与手动续期共享版本推进和配置回调。
    auto res = co_await invoke(op);
    LOG_RESULT(DBG, res, "MgmtdClient: AutoExtendClientSession");

    // 停机时返回本轮，任务整体退出由运行器控制。
    if (res.hasError() && res.error().code() == MgmtdClientCode::kExit) {
      co_return;
    }
  }

  // 独立检查距最近成功心跳的间隔，超时后进入应用退出路径。
  CoTask<void> checkHeartbeatFreeInterval() {
    // 每次采样使用当前配置阈值，支持运行中关闭检查。
    auto interval = config_.longest_heartbeat_free_interval();
    // 零值直接跳过，既不通知故障也不重置计时。
    if (interval == 0_s) {
      XLOGF(DBG, "MgmtdClient: CheckHeartbeatFreeInterval is disabled, skip");
      co_return;
    }

    // 在相对时钟上判断超时并同步完成本轮首次通知。
    auto result = heartbeatMonitor_.check(RelativeTime::now(), interval);
    // 按采样结果决定退出，即使回调期间已有心跳成功，这里也不会复查。
    if (result.overdue) {
      // 回调已正常处理时抑制重复的致命事件报告，仍保留后续退出动作。
      logging::ScopedFatalEventSuppression suppressFatalEvent(result.failureHandled);
      XLOGF(DFATAL,
            "MgmtdClient: the time since the last successful heartbeat is too long {}, suicide",
            result.elapsed);
      // 若执行到此处，通知应用主循环退出并设置对应信号退出码。
      ApplicationBase::handleSignal(SIGUSR2);
    }
  }

  // 手动和周期续期共用同一操作，在主循环内维护下一次请求版本。
  struct ExtendClientSessionOp : core::ServiceOperationWithMetric<"MgmtdClient", "ExtendClientSession", "op"> {
    // 本操作只处理应答中的配置，不转交关联标签，调用者只接收成功或错误。
    using ResType = Void;

    // 供通用队列项记录本次执行的操作名。
    std::string_view methodName() const { return "ExtendClientSession"; }
    // 为操作日志提供固定描述，避免展开会话数据。
    String toStringImpl() const final { return "ExtendClientSession"; }

    // 从最新会话载荷取数并处理管理端返回的版本和配置。
    CoTryTask<Void> handle(Impl &impl) {
      // 原子取得一份共享载荷，并在本次构造请求期间维持其生命周期。
      auto payload = impl.clientSessionPayload_.load(std::memory_order_acquire);
      // 上层尚未发布会话身份时无法构造合法续期请求。
      if (!payload) {
        XLOGF(ERR, "MgmtdClient: ClientSessionPayload not set, can't extend ClientSession");
        // 将缺少载荷报告为参数错误，未向管理端发包。
        co_return makeError(StatusCode::kInvalidArg, "ClientSessionPayload not set");
      }
      // 仅在首次使用、客户端标识或会话数据变化时重建，单独改变类型或用户不会触发重建。
      if (!impl.clientSessionReq_ || impl.clientSessionReq_->clientId != payload->clientId ||
          impl.clientSessionReq_->data != payload->data) {
        // 重建后会话序号从 1、配置版本从 0 起报，同一标识在管理端仍可能对应旧会话。
        auto req = std::make_unique<mgmtd::ExtendClientSessionReq>();
        // 绑定客户端所属集群，供管理端校验。
        req->clusterId = impl.clusterId_;
        // 该标识决定服务端查找和锁定哪一个会话分片。
        req->clientId = payload->clientId;
        // 携带通用标识、服务组等会话描述。
        req->data = payload->data;
        // 管理端按节点类型选择可下发的配置。
        req->type = payload->nodeType;
        // 用户信息随新请求保存，后续复用时不再单独读取。
        req->user = payload->userInfo;
        // 使用实现对象的创建时间，让多轮续期保持同一起始标记。
        req->clientStart = impl.startTime_;
        // 交由主循环独占缓存，后续在原请求上推进版本。
        impl.clientSessionReq_ = std::move(req);
      }
      // 在读锁内调用状态采集函数，每次续期都更新配置应用状态。
      impl.configStatusGetter_.withRLock([&](auto &func) { impl.clientSessionReq_->configStatus = func(); });

      // 经主节点重试路径发送，同次换址重发沿用已构造的版本。
      auto res = co_await impl.withRetry("ExtendClientSession",
                                         [&](MgmtdStub &stub) -> CoTryTask<mgmtd::ExtendClientSessionRsp> {
                                           // 将缓存请求和本轮超时断连策略交给管理服务桩。
                                           co_return co_await stub.extendClientSession(
                                               *impl.clientSessionReq_,
                                               impl.config_.close_transport_on_timeout());
                                         });

      // 失败时只对明确的旧版本错误调整下次请求。
      if (res.hasError()) {
        // 管理端已有不低于本次上报的会话版本。
        if (res.error().code() == MgmtdCode::kClientSessionVersionStale) {
          uint32_t v = 0;
          // 尝试从错误消息读取服务端当前版本。
          auto result = scn::scan(String(res.error().message()), "{}", v);
          // 能解析时直接越过服务端已接受的版本。
          if (result) {
            // 下轮使用服务端版本的后继值，避免逐轮追赶。
            impl.clientSessionReq_->clientSessionVersion = flat::ClientSessionVersion(v + 1);
          } else {
            // 缺少可用提示时只把本地会话版本推进一位。
            ++impl.clientSessionReq_->clientSessionVersion;
          }
        }
        // 本次不按修正值重发，只有后续续期复用该请求时才会用到新序号。
        CO_RETURN_ERROR(res);
      } else {
        // 首次建会话和已有会话续期成功后都递增本地序号，服务端首次建档时另存的序号仍为零。
        ++impl.clientSessionReq_->clientSessionVersion;

        // 只有随应答下发配置时才需要通知客户端。
        if (res->config) {
          // 抓取回调共享引用，允许其他线程同时替换登记。
          auto configListener = impl.clientConfigListener_.load(std::memory_order_acquire);
          // 回调收到正文与更新说明，失败则保留旧配置版本供下轮再取。
          if (!configListener || (*configListener)(res->config->content, res->config->genUpdateDesc())) {
            // 未注册回调会丢弃内容，但仍视为无需重复下发。
            if (!configListener) {
              XLOGF(WARN, "MgmtdClient: discard new config since no listener found");
            }
            // 下一次续期携带已确认版本，避免重复接收相同配置。
            impl.clientSessionReq_->configVersion = res->config->configVersion;
          }
        }
      }
      // 即使配置回调失败，续期本身仍然成功。
      co_return Void{};
    }
  };

  // 唯一消费者逐项等待处理完成，避免连接游标和请求版本被并发改写。
  CoTask<void> actor() {
    // 每类处理器返回是否应退出消费循环，业务结果另由应答端传递。
    auto handler = folly::overload(
        // 退出项到达说明排在它前面的处理器都已返回。
        [&](ExitWorkItem &item) -> CoTask<bool> {
          XLOGF(INFO, "MgmtdClient: receive ExitItem");
          // 停止方提供等待端时才需要确认接收。
          if (item.promise) {
            // 唤醒停止方，信号在主循环实际跳出之前发出。
            item.promise->setValue(Void{});
          }
          // 只有退出项要求终止外层消费循环。
          co_return true;
        },
        // 将队列中保存的刷新策略交给本轮路由操作。
        [&](RefreshWorkItem &item) -> CoTask<bool> {
          XLOGF(DBG, "MgmtdClient: receive RefreshItem force={} reason={}", item.force, item.reason);
          // 复制强制标志、来源和中继许可，保持排队时选定的策略。
          RefreshOp op(item.force, item.reason, item.viaFollower);
          // 等待刷新操作完成，包括可能的主节点回退及同步监听通知。
          auto res = co_await [&]() -> CoTryTask<void> { CO_INVOKE_OP_DBG(op, "", *this); }();
          // 有应答端时才交回刷新结果。
          if (item.promise) {
            // 传递实际成功或错误，让自动刷新据此更新退避次数。
            item.promise->setValue(std::move(res));
          }
          // 单次刷新失败也要继续消费后续工作。
          co_return false;
        },
        // 手动、自动和只触发的心跳都在此处汇合。
        [&](HeartbeatWorkItem &item) -> CoTask<bool> {
          XLOGF(DBG, "MgmtdClient: receive HeartbeatItem");
          // 在消费时创建操作，发送时再读取节点动态状态。
          HeartbeatOp op;
          // 等心跳发送、必要的版本修复与配置处理全部返回。
          auto res = co_await [&]() -> CoTryTask<mgmtd::HeartbeatRsp> { CO_INVOKE_OP_DBG(op, "", *this); }();
          // 只有最终心跳成功才中断连续失败周期。
          if (res.hasValue()) {
            // 先更新成功时间再唤醒等待者，无等待者的心跳同样计入。
            heartbeatMonitor_.reset(RelativeTime::now());
          }
          // 只触发路径没有等待端，可省去应答传递。
          if (item.promise) {
            // 将完整响应或错误交给手动或周期心跳协程。
            item.promise->setValue(std::move(res));
          }
          // 心跳失败由后续周期和超时检查处理，主循环继续运行。
          co_return false;
        },
        // 通用操作由提交方提供闭包，主循环只确认执行完成。
        [&](CallableWorkItem &item) -> CoTask<bool> {
          XLOGF(DBG, "MgmtdClient: receive CallableWorkItem {}", item.methodName);
          // 等闭包写完提交者的业务结果槽，之后才允许提交者恢复。
          co_await item.callable(*this);
          // 存在等待者时发送与具体业务类型无关的完成信号。
          if (item.promise) {
            // 空值表示闭包执行结束，远端错误已留在结果槽中。
            item.promise->setValue(Void{});
          }
          // 普通管理操作结束后继续等待新工作。
          co_return false;
        });
    // 单消费者持续取件，只有收到退出项才结束。
    for (;;) {
      // 队列为空时挂起，取到的独占对象跨处理器等待期存活。
      auto item = co_await workItems_.dequeue();
      // 按工作项类型分派并等待处理完成，再从队列取下一项。
      auto exitTag = co_await std::visit(handler, item->variant);
      // 退出处理器已通知停止方，此时不再访问队列。
      if (exitTag) {
        break;
      }
    }
  }

  // 主节点未知时先登记配置地址，再从可用入口发现主节点。
  CoTryTask<void> connect(ProbeContext &probeContext) {
    // 无合法引导配置时直接传播配置错误，避免启动无效探测。
    CO_RETURN_ON_ERROR(initMgmtds());
    XLOGF(INFO, "MgmtdClient: start probe for connecting ...");
    // 用当前请求的排除记录搜索已知节点和未知入口。
    auto primaryRes = co_await probePrimary(probeContext);
    // 只有成功且返回了具体编号才能建立主节点选择。
    if (!primaryRes.hasError() && primaryRes->has_value()) {
      // 缓存本次发现的主节点供紧接着的业务请求复用。
      setPrimaryMgmtdId(primaryRes->value());
      XLOGF(INFO, "MgmtdClient: found new primary {}", primaryMgmtdId_);
      // 到此仅完成主节点定位，尚未发送业务请求。
      co_return Void{};
    } else {
      // 日志区分探测出错与各入口均未给出主节点。
      if (primaryRes.hasError()) {
        XLOGF(ERR, "MgmtdClient: probePrimary failed: {}", primaryRes.error());
      } else {
        XLOGF(WARN, "MgmtdClient: primary not found");
      }
      // 两类探测失败都向业务层报告找不到主节点。
      co_return makeError(MgmtdClientCode::kPrimaryMgmtdNotFound);
    }
  }

  // 以获取语义读取已发布的包装对象，读者持有引用即可跨刷新使用。
  std::shared_ptr<RoutingInfo> getRoutingInfo() { return routingInfo_.load(std::memory_order_acquire); }

  // 在运行状态检查和非阻塞入队之间禁止停机插入。
  Result<Void> tryEnqueue(std::unique_ptr<WorkItem> item) {
    // 与关闭普通入口共用运行锁，避免工作排在退出项之后。
    auto lock = std::unique_lock(backgroundRunningMu);
    // 主循环尚未启动或普通入口已关闭时不接收工作。
    if (!backgroundRunning) {
      // 调用方据此识别生命周期结束，无需等待不存在的应答。
      return makeError(MgmtdClientCode::kExit);
    }
    // 仅尝试一次提交，不持运行锁等待队列空位。
    if (!workItems_.try_enqueue(std::move(item))) {
      // 容量耗尽时让生产者立即感知拥塞。
      return makeError(MgmtdClientCode::kWorkQueueFull);
    }
    // 成功只表示队列已接收，业务完成另由等待端确认。
    return Void{};
  }

  // 把刷新原因按值带入协程，统一等待排队与刷新执行结果。
  CoTryTask<void> enqueueAndWaitRefresh(bool force, String reason, bool viaFollower = false) {
    // 为本次策略生成工作项与独立完成任务。
    auto [item, waitItem] = WorkItem::makeItemWithWaiter<RefreshWorkItem>(force, reason, viaFollower);
    // 提交失败时不再等待结果，队列错误直接返回。
    CO_RETURN_ON_ERROR(tryEnqueue(std::move(item)));
    // 等主循环在刷新处理结束后兑现应答。
    co_return co_await std::move(waitItem);
  }

  // The periodic refresh: the only one that may be answered by a follower mgmtd. Error-driven
  // refreshes need the new version first and forced ones the primary's own snapshot, so both keep
  // asking the primary directly.
  // 定时任务使用条件刷新，并明确允许从节点中继。
  CoTryTask<void> autoRefreshRoutingInfo() {
    // 保留自动刷新来源以便与手动及错误驱动的请求区分。
    co_return co_await enqueueAndWaitRefresh(/*force=*/false, "auto_refresh", /*viaFollower=*/true);
  }

  // 由调用方选择等待实际结果还是只尝试调度。
  CoTryTask<void> refreshRoutingInfo(bool force, std::string_view reason, bool async = false) {
    // 异步模式返回触发状态，后续排队或网络错误不在此返回。
    if (async) co_return triggerRoutingInfoRefresh(force, reason);
    // 同步等待模式复制来源字符串，默认不经过从节点。
    co_return co_await enqueueAndWaitRefresh(force, String(reason));
  }

  // 将重叠的异步刷新合并到至多一个在途任务。
  Result<Void> triggerRoutingInfoRefresh(bool force, std::string_view reason) {
    // 尝试取得任务句柄锁，避免存储错误处理路径等待其他提交者。
    auto refreshLock = std::unique_lock(asyncRefreshMu_, std::try_to_lock);
    // 锁被占用就按成功返回，本次不会追加刷新。
    if (!refreshLock.owns_lock()) return Void{};
    // 停止方已开始接管任务句柄，此时拒绝调度新的后台刷新。
    if (stopping_) return makeError(MgmtdClientCode::kExit);
    // 前一任务尚未结束时不排第二项，也不会升级它的强制标志。
    if (asyncRefreshTask_.valid() && !asyncRefreshTask_.isReady()) return Void{};
    // 复制原因后在后台执行器上启动，保留句柄供后续合并与停机等待。
    asyncRefreshTask_ = enqueueAndWaitRefresh(force, String(reason)).scheduleOn(backgroundExecutor_).start();
    // 到此没有等待实际入队，更没有保证快照已更新。
    return Void{};
  }

  // 把配置中的引导入口并入已有地址表，不清除之前发现的节点。
  Result<Void> initMgmtds() {
    // 本次连接从配置取得完整管理端地址列表。
    const auto &serverAddrs = config_.mgmtd_server_addresses();
    // 即使已有历史记录，空引导列表也不通过初始化。
    if (serverAddrs.empty()) {
      // 向连接方明确报告缺少服务地址。
      return makeError(StatusCode::kInvalidConfig, "Empty mgmtdServers");
    }
    // 逐项校验并登记，后项出错不会回滚此前已插入的地址。
    for (auto addr : serverAddrs) {
      // 零地址无法用作探测入口。
      if (addr == net::Address(0))
        // 返回带地址内容的配置错误，不向该端点发包。
        return makeError(StatusCode::kInvalidConfig, "Invalid MGMTD address: " + addr.toString());
      // 显式指定网络类型时要求所有配置入口与之匹配。
      if (config_.network_type() && addr.type != *config_.network_type()) {
        // 报告不匹配的地址及期望类型，终止本次初始化。
        return makeError(StatusCode::kInvalidConfig,
                         fmt::format("Invalid MGMTD address type: {}. expected {}",
                                     addr.toString(),
                                     magic_enum::enum_name(*config_.network_type())));
      }
      // 只给新地址标记未知编号，保留已发现的地址归属。
      addrMap_.try_emplace(addr, flat::NodeId(0));  // 0 denotes "UNKNOWN"
    }
    // 登记完成后仍需探测才能得到主节点。
    return Void{};
  }

  // probe primary in DFS from `[id, conn]`
  // NOTE: callers must handle kSkipThisNode.
  // 从给定连接沿主节点提示递归确认身份，区分空结果和应跳过的路径。
  CoTryTask<std::optional<flat::NodeId>> probePrimary(ProbeContext &probeContext,
                                                      Conn &conn,
                                                      int probeChainLength = 0) {
    // TODO: avoid hard code
    // 从深度零开始，超过三次递归跳转就截断本条路径。
    if (probeChainLength > 3) {
      XLOGF(ERR, "MgmtdClient: probePrimary stopped due to too long probeChain({})", probeChainLength);
      // 用跳过信号让上层继续尝试其他入口。
      co_return makeError(kSkipThisNode);
    }

    // 预置无主应答槽，随后由每次探测覆盖。
    Result<mgmtd::GetPrimaryMgmtdRsp> primaryRes = mgmtd::GetPrimaryMgmtdRsp::create(std::nullopt);
    // 同一连接上的地址重试共用集群标识。
    auto req = mgmtd::GetPrimaryMgmtdReq::create(clusterId_);
    // 在当前节点内轮换端点，跨节点提示交给递归调用。
    for (;;) {
      // 失败恢复已排除的入口不应再发送探测。
      if (probeContext.probed(conn.addr())) {
        // 先切到下一个地址并丢弃旧桩。
        conn.switchAddr();
        // 只再检查一次，下一地址也已排除就跳过整个节点。
        if (probeContext.probed(conn.addr())) {
          XLOGF(WARN,
                "MgmtdClient: probePrimary mark node as Skipped {} {}",
                conn.nodeId,
                serde::toJsonString(conn.addrs));
          // 将该节点其余入口一并加入本轮排除集合。
          probeContext.probedAddrs.insert(conn.addrs.begin(), conn.addrs.end());
          // 通知外层改从其他节点开始搜索。
          co_return makeError(kSkipThisNode);
        }
      }

      XLOGF(INFO, "MgmtdClient: probePrimary {} via {} ...", conn.nodeId, conn.addr());
      // 按当前游标取得调用桩，换址后会重新创建。
      auto &stub = conn.stub(*mgmtdStubFactory_);
      // 查询对端从当前租约或持久化租约读出的主节点，超时断连策略沿用本地配置。
      primaryRes = co_await stub.getPrimaryMgmtd(req, config_.close_transport_on_timeout());
      // 收到正常应答才跳出换址循环，随后检查其中是否真的有主节点。
      if (!primaryRes.hasError()) break;

      XLOGF(ERR, "MgmtdClient: probePrimary {} failed: {}", conn.nodeId, primaryRes.error());
      // 将失败分类为同节点换址、跨节点提示或无法继续。
      auto switchRes = co_await trySwitchProbeTarget(probeContext, conn, primaryRes.error());
      // 此层保留跳过信号，由枚举节点的外层决定是否继续。
      CO_RETURN_ON_ERROR(switchRes);
      // 仍指向本节点时在循环中使用切换后的地址。
      if (*switchRes == conn.nodeId) continue;
      // 指向其他已知节点时沿提示递归，沿用排除集合并增加深度。
      co_return co_await probePrimary(probeContext, getMgmtdConn(*switchRes), probeChainLength + 1);
    }

    // 请求成功但对端尚不知道主节点，允许上层改问其他入口。
    if (!primaryRes->primary.has_value()) {
      XLOGF(WARN, "MgmtdClient: probePrimary {} stopped due to no primary", conn.nodeId);
      // 以空可选值表达没有答案，区别于探测调用错误。
      co_return std::nullopt;
    }

    // 借用应答里的节点编号和服务组来建立连接映射。
    const auto &primary = *primaryRes->primary;

    // 提示的节点必须已有连接或能从服务组提取可用地址。
    if (!tryAddMgmtd(primary.nodeId, primary.serviceGroups)) {
      XLOGF(WARN,
            "MgmtdClient: probePrimary {} stopped due to unexpected node info: {}",
            conn.nodeId,
            serde::toJsonString(primary));
      // 缺少可连接的管理服务时不采用这一提示。
      co_return std::nullopt;
    }

    // 地址登记后核对本次实际询问的端点是否属于所报告的主节点。
    if (addrMap_[conn.addr()] == primary.nodeId) {
      XLOGF(INFO, "MgmtdClient: probePrimary succeeded at {}", primary.nodeId);
      // 对端地址与主节点身份吻合才结束递归。
      co_return primary.nodeId;
    }

    // 其他节点给出的主节点信息还需到对应连接再确认一次。
    co_return co_await probePrimary(probeContext, getMgmtdConn(primary.nodeId), probeChainLength + 1);
  }

  // 已知节点均未找到主节点后，从尚未绑定编号的配置地址继续找主。
  CoTryTask<std::optional<flat::NodeId>> probeUnknownAddrs(ProbeContext &probeContext) {
    // 按值取得每个入口及当前归属，逐一判断是否仍需探测。
    for (auto [addr, nodeId] : addrMap_) {
      // 已映射到具体节点的地址已由已知节点路径覆盖。
      if (nodeId == flat::NodeId(0)) {  // only probe unknown addrs
        XLOGF(INFO, "MgmtdClient: start probe from unknown address {}", addr);
        // 地址重载会新建探测上下文，不沿用传入的排除集合。
        auto res = co_await probePrimary(addr);
        // 本入口探测失败后先区分可跳过信号和真正错误。
        if (res.hasError()) {
          // 非跳过错误立即结束搜索并向上传播。
          if (res.error().code() != kSkipThisNode) co_return res;
          // 当前路径已耗尽时继续枚举下一未知入口。
          continue;
        }
        // 一旦确认主节点就不再访问剩余配置地址。
        if (res->has_value()) co_return res;
        // nullopt: this node doesn't know the primary yet, try next unknown address
      }
    }
    // 未知入口也未能定位主节点，留给连接层转换错误。
    co_return std::nullopt;
  }

  // 按已经登记的节点编号取得主循环持有的连接引用。
  Conn &getMgmtdConn(flat::NodeId id) {
    // 下标访问会为缺失键插入默认连接，调用方应先确认编号存在。
    auto &conn = mgmtds_[id];
    // 核对映射键与连接内部身份，发现默认或错配连接时记录异常。
    XLOGF_IF(DFATAL, conn.nodeId != id, "Invalid conn: expected NodeId = {}. actual = {}", id, conn.nodeId);
    // 返回原连接以保留后续换址及调用桩缓存。
    return conn;
  }

  // probe primary in DFS from current primary or from all known mgmtds
  // 依次尝试当前候选、已知节点和剩余引导入口。
  CoTryTask<std::optional<flat::NodeId>> probePrimary(ProbeContext &probeContext) {
    // 有主节点猜测时优先验证，避免直接遍历整张连接表。
    if (primaryMgmtdId_ != 0) {
      // 使用该候选已有的地址游标和调用桩。
      auto &conn = getMgmtdConn(primaryMgmtdId_);
      XLOGF(INFO,
            "MgmtdClient: start probe from potential primary {} {}",
            conn.nodeId,
            serde::toJsonString(conn.addrs));
      // 先沿当前候选给出的提示完成一条探测路径。
      auto res = co_await probePrimary(probeContext, conn);
      // 失败时检查能否安全地改探其他节点。
      if (res.hasError()) {
        // 只吞掉内部跳过信号，其余错误终止本轮。
        if (res.error().code() != kSkipThisNode) co_return res;
      // 候选给出了经确认的主节点时可提前结束。
      } else if (res->has_value()) {
        // 返回确认结果，由外层更新主节点选择。
        co_return res;
      }
      // nullopt or kSkipThisNode: continue to iterate all known mgmtds
    }
    // 逐个尝试已登记的管理连接，共用本轮地址排除记录。
    for (auto &[id, conn] : mgmtds_) {
      XLOGF(INFO, "MgmtdClient: start probe from mgmtd {} {}", conn.nodeId, serde::toJsonString(conn.addrs));
      // 沿该连接返回的主节点线索继续查找。
      auto res = co_await probePrimary(probeContext, conn);
      // 某条路径失败不一定意味着整个搜索失败。
      if (res.hasError()) {
        // 仅跳过已耗尽的节点，其他错误保持原样返回。
        if (res.error().code() != kSkipThisNode) co_return res;
      // 空答案意味着仍需检查后面的管理节点。
      } else if (res->has_value()) {
        // 首个有效答案即为本轮搜索结果。
        co_return res;
      }
      // nullopt or kSkipThisNode: continue to next mgmtd
    }
    // 已知节点都未给出有效答案，最后再尝试未知入口。
    co_return co_await probeUnknownAddrs(probeContext);
  }

  // probe primary in DFS from an address
  // 为只有地址而没有节点编号的入口创建临时连接。
  CoTryTask<std::optional<flat::NodeId>> probePrimary(net::Address addr) {
    // 每个未知入口独立探测，沿主节点提示递归时可能再次访问先前路径排除的地址。
    ProbeContext probeContext;
    // 临时连接沿用零编号，待管理端应答建立正式映射。
    Conn conn;
    // 初始只有一个端点，失败后轮换会回到原地址。
    conn.addrs.push_back(addr);
    // 等递归探测返回后再释放临时连接与上下文。
    co_return co_await probePrimary(probeContext, conn);
  }

  // 将新发现的地址归属和节点连接同时登记，供后续正反向查找。
  void addMgmtd(flat::NodeId nodeId, std::vector<net::Address> addrs) {
    XLOGF(INFO, "MgmtdClient: found new mgmtd {} {}", nodeId, fmt::join(addrs, ","));
    // 每个端点都指向该节点，供探测时核实应答来源。
    for (auto addr : addrs) addrMap_[addr] = nodeId;
    // 新连接从第一个端点开始，首次调用再建立桩。
    Conn conn;
    // 保存与连接表键一致的节点编号。
    conn.nodeId = nodeId;
    // 将筛选过的地址列表转交连接长期持有。
    conn.addrs = std::move(addrs);
    // 以节点编号建立发送和后续轮换使用的连接记录。
    mgmtds_[nodeId] = std::move(conn);
  }

  // 发现可用的管理服务时扩充连接表，不刷新已登记节点的地址。
  bool tryAddMgmtd(flat::NodeId nodeId, const std::vector<flat::ServiceGroupInfo> &serviceGroups) {
    // 已知编号直接复用原连接，保留当前游标。
    if (mgmtds_.contains(nodeId)) return true;
    // 只从公布的服务组提取符合网络选择的管理地址。
    auto addresses = mgmtdAddresses(serviceGroups, config_);
    // 没有匹配端点的节点不能作为管理连接。
    if (addresses.empty()) return false;
    // 首次发现时同时补全地址表和连接表。
    addMgmtd(nodeId, std::move(addresses));
    // 返回真表示该编号已有可用记录，尚未验证网络可达性。
    return true;
  }

  // A follower of the current snapshot to ask: the one picked before while it stays eligible, otherwise a random
  // one. mgmtds_ only grows, so eligibility comes from the snapshot. The primary that issued the snapshot is never
  // HEARTBEAT_CONNECTED in it (it is PRIMARY_MGMTD, and it refuses a heartbeat with its own id, the only thing that
  // sets that status), so it is never picked, also not after it died while the client still holds its snapshot.
  // The believed primary is excluded by id too: it is a connected follower in a snapshot from before it took over.
  // 从本次路由快照挑选可中继的管理从节点，优先沿用上次选择。
  Conn *pickRelay(const flat::RoutingInfo &routingInfo) {
    // 复用和重新抽取候选时使用同一组资格条件。
    auto eligible = [&](flat::NodeId id) {
      // 从当前快照查找节点，避免仅凭历史连接判断其仍在集群中。
      auto *node = routingInfo.getNode(id);
      // 要求管理角色且心跳已连接，同时排除当前推定主节点和本地无连接的编号。
      return node && node->type == flat::NodeType::MGMTD && node->status == flat::NodeStatus::HEARTBEAT_CONNECTED &&
             id != primaryMgmtdId_ && mgmtds_.contains(id);
    };
    // 旧选择失效或尚未选过时才重新枚举。
    if (!eligible(relayId_)) {
      // 暂存所有符合资格的编号供等概率抽取。
      std::vector<flat::NodeId> candidates;
      // 遍历快照中的节点，历史连接表可能包含已经退出的成员。
      for ([[maybe_unused]] const auto &[id, node] : routingInfo.nodes) {
        // 只收集能直接取得连接的活跃从节点。
        if (eligible(id)) candidates.push_back(id);
      }
      // 无候选时让上层跳过中继，直接询问主节点。
      if (candidates.empty()) return nullptr;
      // 随机选择后记住编号，下一轮仍合格就继续使用。
      relayId_ = candidates[folly::Random::rand32(candidates.size())];
    }
    // 返回主循环内的连接指针，无需为中继再建连接表。
    return &getMgmtdConn(relayId_);
  }

  // What a quick refusal (or a broken world) waits, and the most a slow refusal that is not a
  // broken world waits. See MgmtdClientCooldown.h; tests override both.
  // 短冷却通常取自动刷新周期，与连续失败退避后的间隔分开计算。
  Duration relayShortBase() const { return relayShortCooldownOverride_.value_or(config_.auto_refresh_interval()); }
  // 计算普通中继失败的冷却上界，协议版本异常另有固定等待。
  Duration relayCap() const {
    // 默认以短周期为下限，将中继超时与五分钟中的较小值作为另一候选。
    return relayCapOverride_.value_or(detail::relayCooldownCap(relayShortBase(), config_.routing_info_relay_timeout()));
  }

  // Asks a follower mgmtd for the refresh and reports how that went. When it did not complete the
  // refresh, the caller goes on to the primary as if the follower had not been asked: nothing here
  // is interpreted (no retry, no probing, primaryMgmtdId_ untouched), it only keeps later refreshes
  // away from followers, see the cooldown in refreshRoutingInfoImpl().
  // 用本地快照版本向从节点发起一次条件查询，并报告是否仍需访问主节点。
  CoTask<RelayOutcome> refreshViaFollower(const std::shared_ptr<flat::RoutingInfo> &curRoutingInfo,
                                          flat::RoutingInfoVersion currentVersion) {
    // instance = null / snapshot (accepted), error / timeout / not_newer (fell back to the primary).
    static monitor::CountRecorder relayCount("MgmtdClient.RoutingInfoRelay");
    // instance = why no follower was asked: disabled, cooldown, no_candidate, no_snapshot.
    static monitor::CountRecorder skipCount("MgmtdClient.RoutingInfoRelaySkip");
    // instance = the same results as the counter above: tells a slow failure (about the relay
    // timeout) from a quick one (a refusal in microseconds).
    static monitor::LatencyRecorder legLatency("MgmtdClient.RoutingInfoRelayLatency");
    // 按本次实际应答分类记录从节点尝试，未发送的分支另行计数。
    auto record = [&](std::string_view result) {
      relayCount.addSample(1, monitor::instanceTagSet(std::string(result)));
    };

    // 每轮读取中继超时，零值直接关闭这条路径。
    auto timeout = config_.routing_info_relay_timeout();
    // 关闭时不选节点，也不新增失败冷却。
    if (timeout == 0_s) {
      // Counted even when off: the metric shows that the binary has the follower path even while
      // the feature is disabled.
      skipCount.addSample(1, monitor::instanceTagSet("disabled"));
      // 返回跳过原因，让调用方继续主节点路径。
      co_return RelayOutcome{.kind = RelayAttempt::SkippedDisabled};
    }
    // A follower refuses version 0 (there is nothing to confirm it against): the first snapshot
    // comes from the primary.
    // 版本零缺少可确认的本地快照，首次查询必须走主节点。
    if (currentVersion == 0) {
      skipCount.addSample(1, monitor::instanceTagSet("no_snapshot"));
      // 不把缺少快照计为从节点失败。
      co_return RelayOutcome{.kind = RelayAttempt::SkippedNoSnapshot};
    }
    // 冷却截止之前直接回退，避免每轮重复等待故障端点。
    if (SteadyClock::now() < relayRetryAfter_) {
      skipCount.addSample(1, monitor::instanceTagSet("cooldown"));
      // 保留已有截止时刻，本次跳过不延长它。
      co_return RelayOutcome{.kind = RelayAttempt::SkippedCooldown};
    }
    // 使用与请求版本对应的快照选取合格从节点。
    auto *conn = pickRelay(*curRoutingInfo);
    // 快照中没有能用的从节点就不发出中继请求。
    if (!conn) {
      skipCount.addSample(1, monitor::instanceTagSet("no_candidate"));
      // 无候选时也不启动新冷却。
      co_return RelayOutcome{.kind = RelayAttempt::SkippedNoCandidate};
    }

    // 单独计量从节点这一段耗时，不包含随后访问主节点的时间。
    auto begin = SteadyClock::now();
    // 直接使用从节点调用桩，不进入会切换主节点的通用重试逻辑。
    auto res = co_await conn->stub(*mgmtdStubFactory_)
                   // 请求携带当前版本并显式允许从节点用主节点确认过的结果应答。
                   .getRoutingInfoWithTimeout(mgmtd::GetRoutingInfoReq::create(clusterId_,
                                                                               currentVersion,
                                                                               flat::UserInfo{},
                                                                               /*allowFollower=*/true),
                                              // 这次调用使用中继专用超时，超时是否关连接仍按普通管理配置。
                                              timeout,
                                              config_.close_transport_on_timeout());
    // 固定本次尝试结束时刻，供后续回退完成后计算冷却截止时间。
    auto legEnd = SteadyClock::now();
    // 用单调时钟差衡量失败成本，避免墙钟调整影响等待。
    auto took = Duration(legEnd - begin);
    // Accept only "no change" or a newer snapshot, whatever the follower sends: an older one
    // would be a version rollback.
    // 成功空应答表示未变化，有内容则必须严格更新才能接受。
    if (res.hasValue() && (!res->info || res->info->routingInfoVersion > currentVersion)) {
      // 分开记录无变化确认和实际快照传输。
      auto result = res->info ? "snapshot" : "null";
      record(result);
      legLatency.addSample(took, monitor::instanceTagSet(std::string(result)));
      // 此处记录的是从节点返回的版本，后面的引导期检查仍可能拒绝发布。
      if (res->info) {
        XLOGF(INFO,
              "MgmtdClient: get new routing info version {} from follower {}",
              res->info->routingInfoVersion.toUnderType(),
              conn->nodeId);
      }
      // 交给统一发布逻辑，空应答也能更新最近刷新时刻。
      updateRoutingInfo(std::move(res->info), curRoutingInfo, currentVersion);
      // 已接受应答就不再找主，即使发布阶段因引导期不完整而保留旧快照。
      co_return RelayOutcome{.kind = RelayAttempt::Accepted, .took = took, .legEnd = legEnd, .result = result};
    }
    // 保存失败原因供回退完成后区分冷却档位。
    std::string_view result;
    // 先计算主节点正常时应采用的等待值。
    Duration cooldownCost;
    // 成功却未通过前面的检查，说明明确返回了同版或旧版快照。
    if (res.hasValue()) {
      // A follower holding nothing newer answered: this one is broken, not slow.
      XLOGF(ERR,
            "MgmtdClient: follower {} answered routing info version {} to a request holding {}",
            conn->nodeId,
            res->info->routingInfoVersion.toUnderType(),
            currentVersion.toUnderType());
      // 标记为版本异常，避免将错误内容当成无变化确认。
      result = "not_newer";
      // 对版本异常预设固定五分钟冷却，不依据本次耗时缩短。
      cooldownCost = detail::relayNotNewerCooldown();
    } else {
      XLOGF(INFO, "MgmtdClient: follower {} did not answer, ask the primary: {}", conn->nodeId, res.error());
      // 将明确的请求超时与其他调用错误分开记录。
      result = res.error().code() == RPCCode::kTimeout ? "timeout" : "error";
      // 将耗时的三十倍限制到短周期和上限之间，再施加双向随机抖动。
      cooldownCost = detail::relayCostCooldown(took, relayShortBase(), relayCap(), relayJitterRatio_);
    }
    // 版本异常与调用错误都计为中继失败，即使随后向主节点刷新成功。
    record(result);
    legLatency.addSample(took, monitor::instanceTagSet(std::string(result)));
    // The next attempt picks another follower: a sticky choice sends it to this one again.
    // 清掉固定选择，下次重新抽取时仍可能选到同一节点。
    relayId_ = flat::NodeId(0);
    // 连同耗时、建议冷却和结束时刻交回外层，由主节点回退结果最终裁定。
    co_return RelayOutcome{.kind = RelayAttempt::Failed,
                           .took = took,
                           .cooldownCost = cooldownCost,
                           .legEnd = legEnd,
                           .result = result};
  }

  // 用同一份本地版本执行一次刷新，从节点未给出可用答案时改问主节点。
  CoTryTask<void> refreshRoutingInfoImpl(bool force, std::string_view reason, bool viaFollower) {
    // Count each GetRoutingInfo refresh by its trigger source so the origins of routing info
    // traffic can be broken down on monitor. Tag keys reuse the existing counter columns:
    // instance = trigger reason, tag = force/normal.
    static monitor::CountRecorder refreshCount("MgmtdClient.RefreshRoutingInfoCount");
    {
      monitor::TagSet tags;
      // 记录提交时保存的触发来源，重发不会重复计作新的刷新。
      tags.addTag(monitor::TagKey::kInstance, reason);
      // 区分要求全量快照和按版本确认的请求。
      tags.addTag(monitor::TagKey::kTag, force ? "force" : "normal");
      refreshCount.addSample(1, tags);
    }
    // instance = short / cost / capped / not_newer; tag = world_broken / cheap (short only).
    static monitor::CountRecorder cooldownCount("MgmtdClient.RoutingInfoRelayCooldown");

    // 固定读取本次刷新前的客户端快照。
    auto currentInfo = getRoutingInfo();
    // 保留原始路由引用，空应答时仍可沿用其内容。
    auto curRoutingInfo = currentInfo ? currentInfo->raw() : nullptr;
    // 无快照时使用版本零，使首次请求向主节点索取完整数据。
    auto currentVersion = curRoutingInfo ? curRoutingInfo->routingInfoVersion : flat::RoutingInfoVersion(0);

    // A change of the believed primary while the fallback runs means the world moved on, and a
    // cooldown taken in the old one no longer applies.
    // 记录回退前的主节点代次，用来判断旧故障是否仍有参考价值。
    auto gen = primaryGeneration_;
    // 未发起中继时保留默认跳过状态。
    RelayOutcome outcome;
    // 仅允许中继且非强制的刷新才尝试从节点。
    if (viaFollower && !force) {
      // 携带当前快照和对应版本，尝试一次从节点请求。
      outcome = co_await refreshViaFollower(curRoutingInfo, currentVersion);
      // 从节点已给出可接受答案时本轮结束，无需再访问主节点。
      if (outcome.kind == RelayAttempt::Accepted) co_return Void{};
    }

    // 未尝试或未接受中继时，通过带找主和重试的路径请求主节点。
    auto res = co_await withRetry("RefreshRoutingInfo", [&](MgmtdStub &stub) -> CoTryTask<mgmtd::GetRoutingInfoRsp> {
      // 普通调用桩使用管理请求的超时断连配置。
      co_return co_await stub.getRoutingInfo(
          // 强制模式传零绕过版本相同的空应答，其他情况带上已持有的版本。
          mgmtd::GetRoutingInfoReq::create(clusterId_, force ? flat::RoutingInfoVersion{0} : currentVersion),
          config_.close_transport_on_timeout());
    });
    // 只有中继失败才设置新冷却，跳过中继时找主过程仍可能清除旧冷却。
    if (outcome.kind == RelayAttempt::Failed) {
      // Decide the cooldown once, with the outcome of the fallback in hand: a broken world (the
      // primary failed too) waits one auto refresh interval; a world that moved on waits nothing;
      // otherwise what the attempt cost, anchored at its end so that a slow attempt does not
      // expire its own cooldown before the next refresh.
      // 以空分类表示无需新增冷却样本。
      auto tier = std::string_view{};
      // 短冷却还要区分主节点失败和从节点快速拒绝。
      auto tag = std::string_view{};
      // 初值为零，换主后成功的回退无需额外等待。
      auto cooldown = Duration::zero();
      // 主节点也失败时优先采用短冷却，即使回退期间发生过换主。
      if (res.hasError()) {
        tier = "short";
        tag = "world_broken";
        // 用带随机抖动的一个基础刷新周期，避免因全局故障长期放弃中继。
        cooldown = detail::relayShortCooldown(relayShortBase(), relayJitterRatio_);
      // 回退成功且代次已变时不沿用旧主节点时期的失败成本。
      } else if (primaryGeneration_ != gen) {
        // Cleared by setPrimaryMgmtdId() already; counted there.
      } else {
        // 主节点未变且能应答时才采用从节点阶段计算的等待值。
        cooldown = outcome.cooldownCost;
        // 返回非更新快照属于版本异常，使用单独档位。
        if (outcome.result == "not_newer") {
          tier = "not_newer";
        // 耗时的三十倍仍小于基础周期时按快速失败归类。
        } else if (outcome.took * 30 < relayShortBase()) {
          // A quick refusal costs about nothing: no reason to stay away longer.
          tier = "short";
          tag = "cheap";
        // 未触及上限的慢失败按实际耗时比例归类。
        } else if (outcome.took * 30 < relayCap()) {
          tier = "cost";
        } else {
          // 达到上限后不再按耗时继续延长基础冷却。
          tier = "capped";
        }
      }
      // 换主后成功回退没有新的冷却档位，跳过计数。
      if (!tier.empty()) {
        // 普通档位只记录分类，短冷却再附加具体原因。
        if (tag.empty()) {
          cooldownCount.addSample(1, monitor::instanceTagSet(std::string(tier)));
        } else {
          cooldownCount.addSample(1, monitor::instanceTagSet(std::string(tier), std::string(tag)));
        }
      }
      // 从中继结束时起算，等待主节点消耗的时间也算在冷却期内。
      relayRetryAfter_ = outcome.legEnd + cooldown;
    }
    // 先保存失败后的冷却状态，再将主节点错误返回且不发布快照。
    CO_RETURN_ON_ERROR(res);
    // 主节点可只确认版本未变，此时没有快照可供记录。
    if (res->info) {
      XLOGF(INFO, "MgmtdClient: get new routing info version {}", res->info->routingInfoVersion.toUnderType());
    }
    XLOGF(DBG, "MgmtdClient: get new routing info {}", serde::toJsonString(res->info));
    // 把应答内容与原快照一起交给发布逻辑，使用刷新前的真实版本检查回退。
    updateRoutingInfo(std::move(res->info), std::move(curRoutingInfo), currentVersion);
    // 请求成功即返回，发布逻辑可能因引导状态而保留原快照。
    co_return Void{};
  }

  // 校验候选快照、学习管理地址并发布路由，只有收到可用实体才通知监听者。
  void updateRoutingInfo(std::shared_ptr<flat::RoutingInfo> newRoutingInfo,
                         std::shared_ptr<flat::RoutingInfo> curRoutingInfo,
                         flat::RoutingInfoVersion currentVersion) {
    // 空应答沿用原始数据，跳过候选节点检查。
    if (newRoutingInfo) {
      // 新快照版本低于当前版本会触发致命检查，强制刷新也不能回退。
      XLOGF_IF(FATAL,
               currentVersion > newRoutingInfo->routingInfoVersion,
               "RoutingInfoVersion rollback from {} to {}",
               currentVersion.toUnderType(),
               newRoutingInfo->routingInfoVersion.toUnderType());

      // 收集仍在等待心跳连接的节点，作为引导期完整性判据。
      std::vector<flat::NodeId> connectingNodes;
      // 遍历全部节点，同时学习管理入口并判断快照是否可替换旧版。
      for ([[maybe_unused]] const auto &[id, node] : newRoutingInfo->nodes) {
        // 只把正在建立心跳的状态计入这项检查。
        if (node.status == flat::NodeStatus::HEARTBEAT_CONNECTING) {
          // 留下编号供丢弃快照时定位尚未连接的节点。
          connectingNodes.push_back(id);
        }
        // 先尝试登记管理端点，即使随后丢弃快照也不会撤销地址发现。
        tryAddMgmtd(node.app.nodeId, node.app.serviceGroups);
      }
      // 默认在引导期仍有节点连接中时保留已有原始路由，不检查旧图是否完整，首份快照放行。
      if (!config_.accept_incomplete_routing_info_during_mgmtd_bootstrapping() && newRoutingInfo->bootstrapping &&
          !connectingNodes.empty() && curRoutingInfo != nullptr) {
        // discard incomplete RoutingInfo and keep the previous snapshot; always accept the
        // first snapshot so a freshly started client is not blocked during bootstrap.
        XLOGF(WARN,
              "MgmtdClient: discard incomplete routing info version {}, [{}] still connecting",
              newRoutingInfo->routingInfoVersion,
              fmt::join(connectingNodes, ","));
        // 保留旧内容及刷新时间，也不触发监听通知。
        return;
      }
    }
    // 空应答复用旧图并更新确认时间，强制刷新收到同版实体时则用返回的图重新包装。
    auto ri = std::make_shared<RoutingInfo>(newRoutingInfo ? newRoutingInfo : curRoutingInfo, SteadyClock::now());
    // 先以释放语义发布完整对象，回调中重新读取也能看到已发布路由。
    routingInfo_.store(ri, std::memory_order_release);

    // Sample the routing info version held after every successful refresh (including
    // "unchanged" responses), so the version spread across the fleet can be observed on monitor.
    static monitor::DistributionRecorder versionDist("MgmtdClient.RoutingInfoVersion");
    // 只在包装对象持有原始路由时采样版本。
    if (ri->raw()) {
      versionDist.addSample(static_cast<double>(ri->raw()->routingInfoVersion.toUnderType()));
    }

    // 是否通知取决于应答是否带图，强制取回同版图也会通知，空应答不会。
    if (newRoutingInfo) {
      // 持读锁遍历监听表，注册和删除必须等本轮通知结束。
      auto listenersPtr = routingInfoListeners_.rlock();
      // 按名称表顺序逐个同步通知，慢回调会推迟后续队列工作。
      for (const auto &[_, listener] : *listenersPtr) {
        // 存储端监听者会重新读取已发布的路由，回调若同步增删监听则会等待自己持有的读锁。
        listener(ri);
      }
    }
  }

  // 需要完整心跳应答的调用通过此入口等待主循环。
  CoTryTask<mgmtd::HeartbeatRsp> heartbeat() {
    // 绑定心跳响应类型，发送内容留到出队后读取。
    auto [item, waitItem] = WorkItem::makeItemWithWaiter<HeartbeatWorkItem>();
    // 队列拒收时直接交回错误，不能等待未提交的心跳。
    CO_RETURN_ON_ERROR(tryEnqueue(std::move(item)));
    // 等待心跳处理器完成成功计时和响应交付。
    co_return co_await std::move(waitItem);
  }

  // 节点状态变化时可只触发心跳，无需等待网络往返。
  Result<Void> triggerHeartbeat() {
    // 省略结果通道，主循环仍执行正常的版本和计时更新。
    auto item = WorkItem::makeItem<HeartbeatWorkItem>();
    // 调用者只知道工作是否获准入队。
    return tryEnqueue(std::move(item));
  }

  // 把心跳接入统一操作计量，具体重试和状态推进由实现对象负责。
  struct HeartbeatOp : core::ServiceOperationWithMetric<"MgmtdClient", "Heartbeat", "op"> {
    // 固定操作描述避免在通用日志里展开节点载荷。
    String toStringImpl() const final { return "Heartbeat"; }

    // 首次处理允许一次版本纠正后的额外发送。
    CoTryTask<mgmtd::HeartbeatRsp> handle(Impl &impl) { return impl.heartbeatImpl(/*retryable=*/true); }
  };

  // 用操作对象保存本轮路由刷新策略，供主循环计量和执行。
  struct RefreshOp : core::ServiceOperationWithMetric<"MgmtdClient", "RefreshRoutingInfo", "op"> {
    // 从工作项复制强制标志、来源文本和中继许可。
    RefreshOp(bool force, std::string_view reason, bool viaFollower)
        : force_(force),
          reason_(reason),
          viaFollower_(viaFollower) {}

    // 日志显示刷新来源和是否全量，便于区分相邻排队请求。
    String toStringImpl() const final { return fmt::format("RefreshRoutingInfo force={} reason={}", force_, reason_); }

    // 将三项策略传给同一次刷新，统一决定是否回退主节点。
    CoTryTask<void> handle(Impl &impl) { return impl.refreshRoutingInfoImpl(force_, reason_, viaFollower_); }

    // 控制请求版本是否清零，同时禁止强制刷新走中继。
    bool force_;
    // 持有来源文本，供调用日志和刷新计数使用。
    String reason_;
    // 允许尝试从节点时，仍须检查本地版本和冷却期限。
    bool viaFollower_;
  };

  // 在主循环维护心跳身份与版本，版本过旧时可额外纠正并重发一次。
  CoTryTask<mgmtd::HeartbeatRsp> heartbeatImpl(bool retryable) {
    // 仅首次组装心跳时初始化固定身份，之后复用累计版本。
    if (!heartbeatInfo_) {
      // 获取上层启动阶段发布的节点应用信息。
      auto appInfo = appInfo_.load(std::memory_order_acquire);
      // 身份未发布时无法向管理端声明发送节点。
      if (!appInfo) {
        XLOGF(ERR, "MgmtdClient: Heartbeat AppInfo not set, can't send heartbeat");
        // 返回参数错误且不创建心跳缓存，后续可在身份就绪后重试。
        co_return makeError(StatusCode::kInvalidArg, "AppInfo not set");
      }

      // 复制固定应用信息，后续修改应用信息指针不会重建此对象。
      heartbeatInfo_ = std::make_unique<flat::HeartbeatInfo>(*appInfo);
    }
    // 每次组包都重新读取角色载荷，版本纠正后重发也会重新取值。
    auto payload = heartbeatPayload_.load(std::memory_order_acquire);
    // 已有身份仍需服务方提供动态状态才能发送。
    if (!payload) {
      XLOGF(ERR, "MgmtdClient: Heartbeat Payload not set, can't send heartbeat");
      // 缺少载荷时保留已建身份对象，等待上层补充。
      co_return makeError(StatusCode::kInvalidArg, "Payload not set");
    }
    // 覆盖本轮角色数据，沿用主循环维护的心跳和配置版本。
    heartbeatInfo_->set(*payload);
    // 持读锁采集应用配置状态，防止获取函数在调用中被替换。
    configStatusGetter_.withRLock([&](auto &func) { heartbeatInfo_->configStatus = func(); });

    // 将集群、当前心跳内容和协调世界时刻装入本轮请求。
    auto req = mgmtd::HeartbeatReq::create(clusterId_, *heartbeatInfo_, UtcClock::now());
    XLOGF(DBG3, "MgmtdClient: HeartbeatReq {:?}", req);

    // 找主或网络失败重发时复用同一份心跳内容和版本。
    auto res = co_await withRetry("Heartbeat", [&](MgmtdStub &stub) -> CoTryTask<mgmtd::HeartbeatRsp> {
      // Re-stamp the timestamp on every (re)try. withRetry may reprobe a new primary and resend
      // this same request across a failover; without refreshing, a queued/retried heartbeat can
      // arrive tens of seconds stale and be rejected by the server's heartbeat_timestamp_valid_window
      // even when clocks are perfectly in sync.
      // 每次实际发送前刷新时间戳，避免探测耗时挤占服务端时间校验窗口。
      req.timestamp = UtcClock::now();
      XLOGF(DBG3, "MgmtdClient: Heartbeat send ...");
      // 用当前选定的管理连接发送，等待心跳响应或错误。
      co_return co_await stub.heartbeat(req, config_.close_transport_on_timeout());
    });

    // 最终失败不会在此刷新成功时间，先判断是否还能修复版本。
    if (res.hasError()) {
      XLOGF(ERR, "MgmtdClient: Heartbeat failed: {}", res.error());
      // 只有管理端明确指出心跳版本过旧时才调整序号。
      if (res.error().code() == MgmtdCode::kHeartbeatVersionStale) {
        uint64_t v = 0;
        // 从错误消息读取对端已接受的心跳版本。
        auto result = scn::scan(String(res.error().message()), "{}", v);
        // 能取得对端进度时直接跳到其后继版本。
        if (result) {
          // 使下次上报严格大于管理端已保存的版本。
          heartbeatInfo_->hbVersion = flat::HeartbeatVersion(v + 1);
        } else {
          // 无法解析对端版本时从本地序号前进一步。
          heartbeatInfo_->hbVersion = flat::HeartbeatVersion(heartbeatInfo_->hbVersion + 1);
        }
        // 版本纠正只允许递归一次，两次组包各有一次连接重试机会，合计最多发送四次心跳。
        if (retryable) {
          // 重新组包并关闭递归重发，若仍过旧只修正版本后返回错误。
          co_return co_await heartbeatImpl(/*retryable=*/false);
        }
      }
    } else {
      XLOGF(DBG3, "MgmtdClient: Heartbeat succeeded");
      // 心跳已获接受，先准备下一序号，配置处理结果不会回退它。
      heartbeatInfo_->hbVersion = flat::HeartbeatVersion(heartbeatInfo_->hbVersion + 1);
      // 仅当管理端附带新配置时才调用服务配置监听。
      if (res->config) {
        // 保存当前回调的共享引用，替换登记不影响此次调用。
        auto listener = serverConfigListener_.load(std::memory_order_acquire);
        // do not update config version when listener return false
        // 传入正文和版本字符串，回调失败则下轮继续上报旧配置版本。
        if (!listener || (*listener)(res->config->content, fmt::format("{}", res->config->configVersion))) {
          // 未注册监听时记录丢弃，但仍推进已知配置版本。
          if (!listener) {
            XLOGF(WARN, "MgmtdClient: discard new config since no listener found");
          }
          // 下轮带上已确认版本，避免再次索取同一配置。
          heartbeatInfo_->configVersion = res->config->configVersion;
        }
      }
    }
    // 将心跳自身的应答交回主循环，由它决定是否重置超时监测。
    co_return res;
  }

  // 实现创建时的协调世界时刻，跨会话请求重建保持不变。
  UtcTime startTime_ = UtcClock::now();
  // 所有请求携带的集群标识，由客户端独占保存。
  String clusterId_;
  // 主循环和鉴权入口共用的串行创建工厂。
  std::unique_ptr<MgmtdStubFactory> mgmtdStubFactory_;
  // 借用调用方配置，周期任务和发送路径会重复读取热更新项。
  const Config &config_;

  // 原子发布最近的路由及确认时间，读者持有旧快照不阻塞替换。
  folly::atomic_shared_ptr<RoutingInfo> routingInfo_;
  // 以名称唯一标识监听者，通知持读锁、增删持写锁。
  folly::Synchronized<std::map<String, RoutingInfoListener, std::less<>>> routingInfoListeners_;
  // 从心跳应答接收配置的服务端回调，未登记时为空。
  folly::atomic_shared_ptr<ConfigListener> serverConfigListener_;
  // 首次组装心跳时读取的应用身份快照。
  folly::atomic_shared_ptr<flat::AppInfo> appInfo_;
  // 服务方独立发布的角色状态，每次组装心跳时重新加载。
  folly::atomic_shared_ptr<HeartbeatPayload> heartbeatPayload_;
  // 客户端发布的会话载荷，主循环按标识和数据决定是否重建请求。
  folly::atomic_shared_ptr<ClientSessionPayload> clientSessionPayload_;
  // 续期应答中配置的消费者，与节点心跳配置监听分开保存。
  folly::atomic_shared_ptr<ConfigListener> clientConfigListener_;
  // 主循环独占的续期请求，保存下轮会话版本及已确认配置版本。
  std::unique_ptr<mgmtd::ExtendClientSessionReq> clientSessionReq_;

  // 从端点反查节点编号，零表示尚未识别的配置入口。
  robin_hood::unordered_map<net::Address, flat::NodeId> addrMap_;
  // 主循环按节点编号复用连接，发现新节点时扩充且不随快照删除。
  robin_hood::unordered_map<flat::NodeId, Conn> mgmtds_;
  // 当前业务发送的主节点选择，零触发重新探测。
  flat::NodeId primaryMgmtdId_{0};
  // 保留最近一次非零选择，与当前推定主节点一起判断是否需要清除中继冷却。
  flat::NodeId knownPrimaryMgmtdId_{0};  // the last primaryMgmtdId_ that was not 0

  // Follower routing info, see refreshViaFollower(). Only touched by the actor.
  // 记住合格的中继节点，调用失败后归零以便重选。
  flat::NodeId relayId_{0};        // the follower to ask, 0 = pick one
  // 单调时钟上的最早重试时刻，只限制从节点请求。
  SteadyTime relayRetryAfter_{};   // no follower is asked before this
  // 主节点身份变化的代次，防止回退后重新套用旧冷却。
  uint64_t primaryGeneration_{0};  // bumped when the primary becomes another node than the last one known
  std::optional<Duration> relayShortCooldownOverride_;
  std::optional<Duration> relayCapOverride_;
  // 普通中继冷却默认在基准值上下百分之二十内随机变化。
  double relayJitterRatio_ = 0.2;

  // 多个提交者共用有界队列，唯一消费者依次执行并应答。
  folly::coro::BoundedQueue<std::unique_ptr<WorkItem>, false, true> workItems_;

  // 可延迟创建的周期任务运行器，停止时统一取消并等待。
  std::unique_ptr<BackgroundRunner> backgroundRunner_;
  // 主循环保留节点身份、心跳序号和上次确认的配置版本。
  std::unique_ptr<flat::HeartbeatInfo> heartbeatInfo_;

  // 保护启动和普通入队门槛，使停止方能在投递退出项前封闭入口。
  std::mutex backgroundRunningMu;
  // 为真时普通工作可入队，停止初期仍允许已调度的刷新提交。
  bool backgroundRunning{false};
  // 初始拒绝鉴权和异步刷新，停机时先于普通队列关闭这两个入口。
  std::atomic<bool> stopping_{true};
  // 保护鉴权准入、在途计数和批次信号，停机据此取得一致的等待目标。
  std::mutex authMu_;
  // 已登记且尚未退出的独立鉴权调用数，不包含主循环任务。
  size_t activeAuth_ = 0;
  // 每批首个鉴权创建信号，最后一个退出的调用在锁外通知停止方。
  std::shared_ptr<folly::coro::Baton> authDrained_;
  // 串行化异步刷新任务的检查、替换和停机移交。
  std::mutex asyncRefreshMu_;
  // 保存最近一次异步刷新的完成句柄，未就绪时合并后续触发。
  folly::SemiFuture<Result<Void>> asyncRefreshTask_{folly::SemiFuture<Result<Void>>::makeEmpty()};
  // 借用启动时选定的执行器，供周期任务和独立刷新调度。
  folly::Executor *backgroundExecutor_{nullptr};

  // 在心跳消费协程和定时检查协程之间同步成功时刻与故障通知。
  detail::MgmtdClientHeartbeatMonitor heartbeatMonitor_;
  // 只累计周期刷新连续失败次数，成功即归零。
  std::atomic<uint32_t> autoRefreshFailures_{0};  // consecutive RoutingInfo refresh failures, for backoff

  // 默认读取应用配置状态，替换函数与两类上报的取值通过读写锁协调。
  folly::Synchronized<ConfigStatusGetter> configStatusGetter_{[] { return ApplicationBase::getConfigStatus(); }};
};

namespace {
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype)             \
  struct Name##Op : core::ServiceOperationWithMetric<"MgmtdClient", #Name, "op"> {          \
    using ReqType = mgmtd::reqtype;                                                         \
    using ResType = mgmtd::rsptype;                                                         \
                                                                                            \
    template <typename... Args>                                                             \
    Name##Op(Args &&...args)                                                                \
        : req(ReqType::create(std::forward<Args>(args)...)) {}                              \
                                                                                            \
    std::string_view methodName() const { return #Name; }                                   \
    String toStringImpl() const final { return #Name; }                                     \
                                                                                            \
    CoTryTask<ResType> handle(Impl &impl) {                                                 \
      co_return co_await impl.withRetry(#Name, [&](MgmtdStub &stub) -> CoTryTask<ResType> { \
        co_return co_await stub.name(req, impl.config_.close_transport_on_timeout());       \
      });                                                                                   \
    }                                                                                       \
                                                                                            \
    ReqType req;                                                                            \
  };
#include "fbs/mgmtd/MgmtdServiceDef.h"
}  // namespace

// 创建一个集群对应的实现对象，网络工作等显式启动后再调度。
MgmtdClient::MgmtdClient(String clusterId, std::unique_ptr<MgmtdStubFactory> stubFactory, const Config &config) {
  // 移交集群标识和工厂，配置仍由调用方持有。
  impl_ = std::make_unique<Impl>(std::move(clusterId), std::move(stubFactory), config);
}

// 主动释放实现对象，触发其同步停止流程。
MgmtdClient::~MgmtdClient() { impl_.reset(); }

// 使用指定执行器启动主循环，并按参数选择是否同时启动周期任务。
CoTask<void> MgmtdClient::start(folly::Executor *backgroundExecutor, bool startBackground) {
  // 等待启动登记完成，首份路由需通过刷新另行获取。
  co_await impl_->start(backgroundExecutor, startBackground);
}

// 复用已选执行器补启周期任务，未启动主循环时不创建任务。
CoTask<void> MgmtdClient::startBackgroundTasks() { co_await impl_->startBackgroundTasks(); }

// 发起停机的调用负责等在途工作收尾，并发调用不会加入这次等待。
CoTask<void> MgmtdClient::stop() { co_await impl_->stop(); }

// 直接读取原子发布的共享路由，无需排队向管理端查询。
std::shared_ptr<RoutingInfo> MgmtdClient::getRoutingInfo() { return impl_->getRoutingInfo(); }

// 借出实现保存的集群名，引用有效期受客户端限制。
const String &MgmtdClient::clusterId() const { return impl_->clusterId_; }

// 将刷新强度、触发来源和等待方式交给实现层选择执行路径。
CoTryTask<void> MgmtdClient::refreshRoutingInfo(bool force, std::string_view reason, bool async) {
  // 异步返回调度状态，同步返回主循环的最终处理结果。
  co_return co_await impl_->refreshRoutingInfo(force, reason, async);
}

// 供存储侧发现链版本落后时快速发起条件刷新。
Result<Void> MgmtdClient::triggerRoutingInfoRefresh(std::string_view reason) {
  // 此处不固定请求版本，主循环执行条件刷新时才读取当时的缓存。
  return impl_->triggerRoutingInfoRefresh(/*force=*/false, reason);
}

CoTryTask<void> MgmtdClient::autoRefreshRoutingInfoForTest() { co_return co_await impl_->autoRefreshRoutingInfo(); }

void MgmtdClient::setRoutingInfoRelayCooldownForTest(Duration shortCooldown) {
  setRoutingInfoRelayCooldownForTest(shortCooldown, shortCooldown);
}

void MgmtdClient::setRoutingInfoRelayCooldownForTest(Duration shortCooldown, Duration cap) {
  impl_->relayShortCooldownOverride_ = shortCooldown;
  impl_->relayCapOverride_ = cap;
}

void MgmtdClient::setRoutingInfoRelayJitterForTest(double ratio) { impl_->relayJitterRatio_ = ratio; }

// 提交一次有等待者的心跳，调用方可查看最终管理端应答。
CoTryTask<mgmtd::HeartbeatRsp> MgmtdClient::heartbeat() { co_return co_await impl_->heartbeat(); }

// 在主循环之外按总期限验证用户令牌，避免慢鉴权拖住节点心跳。
CoTryTask<mgmtd::ValidateStorageAdminRsp> MgmtdClient::validateStorageAdmin(flat::UserInfo userInfo, Duration timeout) {
  // 预算已耗尽时不登记在途调用，也不创建私有连接。
  if (timeout <= Duration::zero()) co_return makeError(RPCCode::kTimeout, "Storage admin validation deadline expired");
  // 所有候选端点共享同一相对时钟截止点，切换节点不重置预算。
  const auto deadline = RelativeTime::now() + timeout;
  // 保存调用者的取消令牌，发送期间另用空令牌等待网络调用收尾。
  const auto cancellation = co_await folly::coro::co_current_cancellation_token;
  // 已取消的操作直接中断，不占用鉴权计数。
  if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
  // 各调用保留所属批次的信号，避免通知到后来新建的批次。
  std::shared_ptr<folly::coro::Baton> authDrained;
  {
    // 与停止方互斥检查准入和登记在途调用。
    auto lock = std::lock_guard(impl_->authMu_);
    // 停机已开始或主循环尚未启动时拒绝借用底层网络资源。
    if (impl_->stopping_.load()) co_return makeError(MgmtdClientCode::kExit);
    // 计数从零变为一时创建未触发的新信号，同批其他调用复用。
    if (impl_->activeAuth_++ == 0) impl_->authDrained_ = std::make_shared<folly::coro::Baton>();
    // 在锁内固定信号引用，离开临界区后才开始查找端点。
    authDrained = impl_->authDrained_;
  }
  // 用作用域守卫覆盖登记后的所有返回路径，私有桩先于守卫释放。
  auto authGuard = folly::makeGuard([impl = impl_.get(), authDrained] {
    bool drained;
    {
      // 与新调用登记及停机取信号共用鉴权锁。
      auto lock = std::lock_guard(impl->authMu_);
      // 仅把本批计数减到零的调用负责通知。
      drained = --impl->activeAuth_ == 0;
    }
    // 解锁后再唤醒等待方，避免在临界区中恢复停止协程。
    if (drained) authDrained->post();
  });

  // Only immutable configuration and the atomic routing snapshot are read here.
  // Do not enter the actor or access its mutable primary/connection state: a slow
  // authorization must not delay heartbeats or routing refreshes.
  // 固定本次鉴权使用的路由，后续刷新不会改变这批候选。
  auto routing = impl_->getRoutingInfo();
  // 优先尝试快照中的主节点，其他副本也能直接读控制存储校验令牌，无需先找主。
  auto candidates = mgmtdCandidates(impl_->config_, routing && routing->raw() ? routing->raw().get() : nullptr);
  // 无有效端点时直接报告找不到管理节点，守卫仍会撤销在途登记。
  if (candidates.empty()) co_return makeError(MgmtdClientCode::kPrimaryMgmtdNotFound, "No mgmtd validation endpoint");

  // 固定所属集群与用户信息，每个候选校验同一份身份。
  auto request = mgmtd::ValidateStorageAdminReq::create(impl_->clusterId_, userInfo);
  // 初始按连接失败记账，实际尝试失败后用最近的可重试错误覆盖。
  Status lastError = Status(RPCCode::kConnectFailed);
  // 每轮为一组端点创建私有桩，只有特定失败才进入下一组。
  for (auto &addresses : candidates) {
    // 切换端点前重新检查取消，避免继续发起无用请求。
    if (cancellation.isCancellationRequested()) co_return makeError(StatusCode::kInterrupted);
    // 已有停止方等待本批鉴权时不再开启下一次尝试。
    if (impl_->stopping_.load()) co_return makeError(MgmtdClientCode::kExit);
    // 从总预算扣除准入、选址和此前尝试的耗时，鉴权不排入主循环队列。
    auto remaining = deadline - RelativeTime::now();
    // 剩余时间非正时不再进入工厂。
    if (remaining <= Duration::zero()) {
      // 以总期限超时代替上一候选的传输错误。
      co_return makeError(RPCCode::kTimeout, "Storage admin validation deadline expired");
    }
    // 只在创建时经过工厂互斥锁，不使用主循环缓存的连接。
    auto stub = impl_->mgmtdStubFactory_->create(net::AddressList::from(addresses));
    // 创建桩可能等待共享工厂，发送前必须重新扣除这段时间。
    remaining = deadline - RelativeTime::now();
    // 即使刚才仍有预算，创建结束时也可能已经超时。
    if (remaining <= Duration::zero())
      // 不向网络层提交零预算请求，返回时销毁本轮私有桩。
      co_return makeError(RPCCode::kTimeout, "Storage admin validation deadline expired");
    // Drain the bounded message RPC before releasing ClientContext's waiter.
    // Cancellation still prevents a successful reply from authorizing anything.
    // 把网络等待产生的异常收进结果，随后统一检查取消和停机。
    auto called = co_await folly::coro::co_awaitTry(
        // 屏蔽外层取消直至调用收尾，网络桩将剩余纳秒数除以二，分别限制取连接和等应答。
        folly::coro::co_withCancellation(CancellationToken{}, stub->validateStorageAdmin(request, remaining)));
    // 原调用已取消或内层报告取消时，都不得将应答用作授权。
    if (cancellation.isCancellationRequested() || called.hasException<OperationCancelled>()) {
      // 返回中断状态，让存储端放弃后续管理操作。
      co_return makeError(StatusCode::kInterrupted);
    }
    // 其他协程异常转换为未知错误，不按普通网络状态换址。
    if (called.hasException()) co_return makeError(StatusCode::kUnknown, "Storage admin validation RPC failed");
    // 等待期间若已停机，即使鉴权成功也不再交付身份。
    if (impl_->stopping_.load()) co_return makeError(MgmtdClientCode::kExit);
    // 只有协程正常结束才取出管理端返回的业务结果。
    auto result = std::move(called).value();
    // A late success must never authorize the storage operation.
    // 再核对总期限，覆盖网络返回后等待协程恢复的耗时。
    if (RelativeTime::now() >= deadline) {
      // 截止点及之后的应答一律按超时处理。
      co_return makeError(RPCCode::kTimeout, "Storage admin validation deadline expired");
    }
    // 成功直接交付用户身份，令牌无效或非管理员等确定错误也立即结束。
    if (result || !retryStorageAdminValidation(result.error().code())) co_return result;
    // 保存可重试错误后释放本轮私有桩，再尝试下一组。
    lastError = std::move(result.error());
  }
  // 候选全部耗尽时返回最近一次失败，退出守卫随后处理在途计数。
  co_return makeError(std::move(lastError));
}

// 只报告心跳能否入队，主循环仍独立处理应答。
Result<Void> MgmtdClient::triggerHeartbeat() { return impl_->triggerHeartbeat(); }

// 在节点首次心跳前发布应用身份和服务信息。
void MgmtdClient::setAppInfoForHeartbeat(flat::AppInfo info) {
  // 以共享对象完整替换身份，已经构造的心跳缓存不会随之重建。
  impl_->appInfo_.store(std::make_shared<flat::AppInfo>(std::move(info)), std::memory_order_release);
}

// 以调用方提供的名称登记同步路由通知。
bool MgmtdClient::addRoutingInfoListener(String name, RoutingInfoListener listener) {
  // 持写锁修改监听表，等待正在遍历该表的通知完成。
  auto mapPtr = impl_->routingInfoListeners_.wlock();
  // 重名时保留已注册函数并返回假，不会立即回放当前快照。
  return mapPtr->try_emplace(name, std::move(listener)).second;
}

// 按名称撤销监听，供下游释放回调所引用的资源前使用。
bool MgmtdClient::removeRoutingInfoListener(std::string_view name) {
  // 取得写锁时，先前持读锁执行的同步通知已离开临界区。
  auto mapPtr = impl_->routingInfoListeners_.wlock();
  // 直接按传入的名称视图定位登记项。
  auto it = mapPtr->find(name);
  // 名称未登记时没有回调可释放。
  if (it == mapPtr->end()) {
    // 返回假以便调用者识别重复或错误的注销。
    return false;
  }
  // 在写锁内移除回调，后续通知不再遍历到它。
  mapPtr->erase(it);
  // 返回真表示确实删除了一项登记。
  return true;
}

// 更新服务节点用于消费心跳配置的函数。
void MgmtdClient::setServerConfigListener(ConfigListener listener) {
  // 原子替换回调，已加载旧引用的心跳仍可用原函数处理应答。
  impl_->serverConfigListener_.store(std::make_shared<ConfigListener>(std::move(listener)), std::memory_order_release);
}

// 替换心跳和续期共同使用的配置状态来源。
void MgmtdClient::setServerConfigStatusGetter(ConfigStatusGetter getter) {
  // 取写锁等待正在采集状态的读者完成。
  auto guard = impl_->configStatusGetter_.wlock();
  // 将新函数移入受保护对象，下次上报即使用它。
  *guard = std::move(getter);
}

// 将服务方的故障上报函数交由心跳监测器管理。
void MgmtdClient::setHeartbeatFailureCallback(HeartbeatFailureCallback callback) {
  // 替换登记不会重置已有故障周期或重发已领取的通知。
  impl_->heartbeatMonitor_.setCallback(std::move(callback));
}

// 安装客户端通过续期接收配置更新的函数。
void MgmtdClient::setClientConfigListener(ConfigListener listener) {
  // 用共享引用发布回调，进行中的配置应用不受后续替换影响。
  impl_->clientConfigListener_.store(std::make_shared<ConfigListener>(std::move(listener)), std::memory_order_release);
}

// 服务节点在目标状态等动态数据变化后发布新载荷。
void MgmtdClient::updateHeartbeatPayload(HeartbeatPayload payload) {
  // 一次发布完整对象，实际发送仍需等待手动或周期心跳。
  impl_->heartbeatPayload_.store(std::make_shared<HeartbeatPayload>(std::move(payload)), std::memory_order_release);
}

// 向管理端批量提交链设置，供文件系统客户端和纠删码恢复流程使用。
CoTryTask<mgmtd::SetChainsRsp> MgmtdClient::setChains(const flat::UserInfo &userInfo,
                                                      const std::vector<flat::ChainSetting> &chains) {
  // 将集群、链设置列表和管理员身份封入同一请求。
  SetChainsOp op(impl_->clusterId_, chains, userInfo);
  // 等主循环完成整批调用，直接交回管理端结果。
  co_return co_await impl_->invoke(op);
}

// 提交链表内容并保留响应中的链表版本。
CoTryTask<mgmtd::SetChainTableRsp> MgmtdClient::setChainTable(const flat::UserInfo &userInfo,
                                                              flat::ChainTableId tableId,
                                                              const std::vector<flat::ChainId> &chains,
                                                              const String &desc) {
  // 表编号指定待更新对象，链编号顺序和描述按调用者提供的内容发送。
  SetChainTableOp op(impl_->clusterId_, tableId, chains, desc, userInfo);
  // 更新已有表时空描述沿用原值，链序列和最终描述均未变化就返回原版本。
  co_return co_await impl_->invoke(op);
}

// 获取当前集群的会话列表，可选择只读续期时间。
CoTryTask<mgmtd::ListClientSessionsRsp> MgmtdClient::listClientSessions(bool onlyHeartbeats) {
  // 元数据服务检查会话存活时只取客户端标识和最近续期时间，管理端逐片复制这两个字段。
  ListClientSessionsOp op(impl_->clusterId_, flat::UserInfo{}, onlyHeartbeats);
  // 仅完整模式计算引导状态并收集标签，轻量模式的 bootstrapping 保留默认假值，不能据此确认引导结束。
  co_return co_await impl_->invoke(op);
}

// 显式续期与周期任务共享请求缓存及版本修复规则。
CoTryTask<void> MgmtdClient::extendClientSession() {
  // 使用专门的续期操作，以便在出队时读取最新会话数据。
  Impl::ExtendClientSessionOp op;
  // 等待主循环完成版本更新和可能的客户端配置回调。
  co_return co_await impl_->invoke(op);
}

// 发布后续续期需要的身份和会话描述。
void MgmtdClient::setClientSessionPayload(ClientSessionPayload payload) {
  // 将整份载荷原子替换，正在使用旧载荷的续期仍持有其共享引用。
  impl_->clientSessionPayload_.store(std::make_shared<ClientSessionPayload>(std::move(payload)),
                                     std::memory_order_release);
}

// 按节点角色发布配置，并将协议应答收窄为管理端生成的版本。
CoTryTask<flat::ConfigVersion> MgmtdClient::setConfig(const flat::UserInfo &userInfo,
                                                      flat::NodeType nodeType,
                                                      const String &content,
                                                      const String &desc) {
  // 将节点类型、正文、说明及提交者身份一起发往所属集群。
  SetConfigOp op(impl_->clusterId_, nodeType, content, desc, userInfo);
  // 等待管理端完成配置事务和内存配置表更新。
  auto res = co_await impl_->invoke(op);
  // 权限、节点类型或写入校验失败时不读取版本字段。
  CO_RETURN_ON_ERROR(res);
  // 返回已保存版本，各节点实际应用进度由后续上报反映。
  co_return res->configVersion;
}

// 查询指定角色的配置，区分精确取版和有更新时取最新版。
CoTryTask<std::optional<flat::ConfigInfo>> MgmtdClient::getConfig(flat::NodeType nodeType,
                                                                  flat::ConfigVersion version,
                                                                  bool exactVersion) {
  // 精确标志为假时版本表示调用者当前持有的版本。
  GetConfigOp op(impl_->clusterId_, nodeType, version, exactVersion);
  // 请求主节点按其版本表判断是否存在符合条件的配置。
  auto res = co_await impl_->invoke(op);
  // 版本校验错误与成功但无配置的结果分别传递。
  CO_RETURN_ON_ERROR(res);
  // 保留可选值，未更新或精确版本缺失都可能返回空。
  co_return std::move(res->info);
}

// 一次获取各节点类型最新的配置版本，无需下载配置正文。
CoTryTask<RHStringHashMap<flat::ConfigVersion>> MgmtdClient::getConfigVersions() {
  // 查询范围为当前集群，无需指定单个节点角色。
  GetConfigVersionsOp op(impl_->clusterId_);
  // 等待管理端从每个角色的版本表中选取最新条目。
  auto res = co_await impl_->invoke(op);
  // 查询失败不能用空版本表代替。
  CO_RETURN_ON_ERROR(res);
  // 移交按节点类型字符串索引的版本集合。
  co_return std::move(res->versions);
}

// 请求解除指定节点的禁用状态。
CoTryTask<void> MgmtdClient::enableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) {
  // 携带节点编号和发起用户，供管理端校验权限与当前状态。
  EnableNodeOp op(impl_->clusterId_, nodeId, userInfo);
  // 等待管理端移除禁用标记或确认节点已启用，失败直接返回。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 启用成功后节点仍可能在等待心跳连接。
  co_return Void{};
}

// 请求管理端将节点置为禁用，保留其注册身份。
CoTryTask<void> MgmtdClient::disableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) {
  // 指定集群内节点编号及申请禁用的用户。
  DisableNodeOp op(impl_->clusterId_, nodeId, userInfo);
  // 状态变更失败时将管理端错误交回调用者。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 操作完成不等待本地路由刷新或目标离线。
  co_return Void{};
}

// 在管理端登记节点编号与服务角色。
CoTryTask<void> MgmtdClient::registerNode(const flat::UserInfo &userInfo, flat::NodeId nodeId, flat::NodeType type) {
  // 指定待注册的角色并保留发起者身份供鉴权。
  RegisterNodeOp op(impl_->clusterId_, nodeId, type, userInfo);
  // 通过主循环等待登记结果，管理端拒绝时停止。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 登记完成后节点还需通过心跳上报运行信息。
  co_return Void{};
}

// 删除指定节点的管理登记。
CoTryTask<void> MgmtdClient::unregisterNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) {
  // 用集群和节点编号定位登记，附带执行注销的用户身份。
  UnregisterNodeOp op(impl_->clusterId_, nodeId, userInfo);
  // 管理端只允许注销已禁用或心跳失败的节点，存储节点还须没有目标引用。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 成功只确认注销操作，本地路由由独立刷新路径更新。
  co_return Void{};
}

// 按调用者选定的模式调整节点标签，返回管理端的节点记录。
CoTryTask<flat::NodeInfo> MgmtdClient::setNodeTags(const flat::UserInfo &userInfo,
                                                   flat::NodeId nodeId,
                                                   const std::vector<flat::TagPair> &tags,
                                                   flat::SetTagMode mode) {
  // 将目标编号、标签集合、修改模式与管理员身份放入同一请求。
  SetNodeTagsOp op(impl_->clusterId_, nodeId, tags, mode, userInfo);
  // 由管理端在现有标签基础上执行变更。
  auto res = co_await impl_->invoke(op);
  // 标签校验或权限检查失败时不返回节点内容。
  CO_RETURN_ON_ERROR(res);
  // 移交操作后的完整节点信息，调用者可检查实际标签。
  co_return std::move(res->info);
}

// 修改通用标识对应的共享标签，供引用该标识的会话查询。
CoTryTask<std::vector<flat::TagPair>> MgmtdClient::setUniversalTags(const flat::UserInfo &userInfo,
                                                                    const String &universalId,
                                                                    const std::vector<flat::TagPair> &tags,
                                                                    flat::SetTagMode mode) {
  // 使用通用标识定位标签集并传入更新模式与提交者身份。
  SetUniversalTagsOp op(impl_->clusterId_, universalId, tags, mode, userInfo);
  // 等待管理端合并标签并在有变化时保存。
  auto res = co_await impl_->invoke(op);
  // 处理失败时不把输入标签误作最终结果。
  CO_RETURN_ON_ERROR(res);
  // 返回管理端确认的整组标签，包括未变化时的原集合。
  co_return std::move(res->tags);
}

// 按通用标识查询单组共享标签。
CoTryTask<std::vector<flat::TagPair>> MgmtdClient::getUniversalTags(const String &universalId) {
  // 在当前集群的通用标签表中按完整标识取值。
  GetUniversalTagsOp op(impl_->clusterId_, universalId);
  // 向主节点读取该标识对应的标签集合。
  auto res = co_await impl_->invoke(op);
  // 查询错误独立传播，避免与未登记的空集合混淆。
  CO_RETURN_ON_ERROR(res);
  // 管理端没有匹配记录时也可成功返回空集合。
  co_return std::move(res->tags);
}

// 按通用标识前缀批量查询共享标签。
CoTryTask<std::vector<mgmtd::UniversalTagsEntry>> MgmtdClient::listUniversalTags(const String &prefix) {
  // 把前缀交给管理端筛选，空前缀可匹配全部标识。
  ListUniversalTagsOp op(impl_->clusterId_, prefix);
  // 等待服务端完成前缀匹配和按标识排序。
  auto res = co_await impl_->invoke(op);
  // 列举失败时不向调用者返回不完整条目。
  CO_RETURN_ON_ERROR(res);
  // 连同每组标签所属的通用标识一起移交。
  co_return std::move(res->entries);
}

// 查询单个客户端当前会话，保留可能处于引导期的提示。
CoTryTask<mgmtd::GetClientSessionRsp> MgmtdClient::getClientSession(const String &clientId) {
  // 客户端标识决定管理端读取哪个会话分片。
  GetClientSessionOp op(impl_->clusterId_, clientId);
  // 保留可选会话和关联标签，未找到会话时应答仍可成功。
  co_return co_await impl_->invoke(op);
}

// 提供不指定链首目标的默认轮转入口。
CoTryTask<flat::ChainInfo> MgmtdClient::rotateLastSrv(const flat::UserInfo &userInfo, flat::ChainId chainId) {
  // 不指定新链首时，管理端只在原链首为 LASTSRV 且有后继时把第二个成员提为恢复来源。
  co_return co_await rotateLastSrv(userInfo, chainId, std::nullopt);
}

// 可要求将链内指定目标转到首位，或采用默认轮转。
CoTryTask<flat::ChainInfo> MgmtdClient::rotateLastSrv(const flat::UserInfo &userInfo,
                                                      flat::ChainId chainId,
                                                      const std::optional<flat::TargetId> &first) {
  // 将可选首目标连同链编号和操作用户交给管理端校验。
  RotateLastSrvOp op(impl_->clusterId_, chainId, userInfo, first);
  // 等待主节点根据当前目标顺序计算轮转结果。
  auto res = co_await impl_->invoke(op);
  // 指定目标不属于该链等错误直接返回。
  CO_RETURN_ON_ERROR(res);
  // 返回实际链信息，顺序未改变时可能仍是原版本。
  co_return std::move(res->chain);
}

// 请求按链中已保存的偏好顺序执行轮转。
CoTryTask<flat::ChainInfo> MgmtdClient::rotateAsPreferredOrder(const flat::UserInfo &userInfo, flat::ChainId chainId) {
  // 请求只需链编号和管理员身份，偏好由服务端读取。
  RotateAsPreferredOrderOp op(impl_->clusterId_, chainId, userInfo);
  // 通过主循环等待主节点执行重排。
  auto res = co_await impl_->invoke(op);
  // 失败时保留服务端的链校验错误。
  CO_RETURN_ON_ERROR(res);
  // 返回轮转结果，调用者无需从偏好列表推测实际顺序。
  co_return std::move(res->chain);
}

// 为指定链保存目标顺序偏好，供后续按偏好轮转使用。
CoTryTask<flat::ChainInfo> MgmtdClient::setPreferredTargetOrder(
    const flat::UserInfo &userInfo,
    flat::ChainId chainId,
    const std::vector<flat::TargetId> &preferredTargetOrder) {
  // 将有序目标编号列表原样交给主节点验证。
  SetPreferredTargetOrderOp op(impl_->clusterId_, chainId, preferredTargetOrder, userInfo);
  // 等待管理端确认偏好是否变化并按需持久化。
  auto res = co_await impl_->invoke(op);
  // 目标重复或列表不合法时传播管理端拒绝原因。
  CO_RETURN_ON_ERROR(res);
  // 返回包含已确认偏好的链记录。
  co_return std::move(res->chain);
}

// 获取管理端维护的孤立目标集合。
CoTryTask<mgmtd::ListOrphanTargetsRsp> MgmtdClient::listOrphanTargets() {
  // 只按集群查询，目标来自管理端的孤立目标索引。
  ListOrphanTargetsOp op(impl_->clusterId_);
  // 将目标列表随原始协议应答交回上层。
  co_return co_await impl_->invoke(op);
}

// 对指定链中的一个目标发起成员变更。
CoTryTask<flat::ChainInfo> MgmtdClient::updateChain(const flat::UserInfo &userInfo,
                                                    flat::ChainId cid,
                                                    flat::TargetId tid,
                                                    mgmtd::UpdateChainReq::Mode mode) {
  // 链编号定位成员表，目标编号和模式指定普通或强制增删。
  UpdateChainOp op(impl_->clusterId_, userInfo, cid, tid, mode);
  // 由管理端按当前链状态校验并执行变更。
  auto res = co_await impl_->invoke(op);
  // 不支持的模式或无效成员等错误直接交回。
  CO_RETURN_ON_ERROR(res);
  // 返回管理端确认的成员和链版本。
  co_return std::move(res->chain);
}

// 以管理员身份请求移除整条链。
CoTryTask<void> MgmtdClient::removeChain(const flat::UserInfo &userInfo, flat::ChainId chainId) {
  // 请求按链编号定位，无需指定单个目标。
  RemoveChainOp op(impl_->clusterId_, userInfo, chainId);
  // 等待管理端处理删除，失败时保留其错误状态。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 删除应答不直接清除客户端现有快照。
  co_return Void{};
}

// 建立复制链表和纠删码链表之间的关联。
CoTryTask<void> MgmtdClient::addCrEcMapping(const flat::UserInfo &userInfo, const flat::CrEcMappingInfo &info) {
  // 提交完整映射定义及用于管理端权限检查的用户信息。
  AddCrEcMappingOp op(impl_->clusterId_, userInfo, info);
  // 等待管理端验证并保存映射，失败时中止。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 调用者取得创建状态，映射内容通过路由查询可见。
  co_return Void{};
}

// 按编号移除已有的复制与纠删码映射。
CoTryTask<void> MgmtdClient::removeCrEcMapping(const flat::UserInfo &userInfo, flat::CrEcMappingId id) {
  // 只发送映射标识及提交者身份，无需重传两侧链表。
  RemoveCrEcMappingOp op(impl_->clusterId_, userInfo, id);
  // 等待管理端清除映射记录并更新内存路由。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 成功后本地仍需刷新才能观察映射消失。
  co_return Void{};
}

// 保持映射编号不变，更新它引用的两侧链表版本。
CoTryTask<void> MgmtdClient::updateCrEcMapping(const flat::UserInfo &userInfo,
                                               flat::CrEcMappingId id,
                                               flat::ChainTableVersion crChainTableVersion,
                                               flat::ChainTableVersion ecChainTableVersion) {
  // 同一请求携带复制侧与纠删码侧版本，供管理端联合校验。
  UpdateCrEcMappingOp op(impl_->clusterId_, userInfo, id, crChainTableVersion, ecChainTableVersion);
  // 任一侧版本不满足要求时向上层返回失败。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));
  // 返回映射变更状态，客户端不在此处改写路由。
  co_return Void{};
}

// 禁用指定目标后继续观察路由，直到持久化进度和离线状态均满足要求。
CoTryTask<void> MgmtdClient::disableTarget(const flat::UserInfo &userInfo, const flat::TargetId targetId) {
  // 以请求前的 UTC 时间为下界，排除旧记录，也允许更晚的禁用记录满足条件。
  auto timestamp = UtcTime::now();

  // 管理端使用请求时间标记内存中的禁用状态，重发仍携带同一时间。
  DisableTargetOp op(impl_->clusterId_, userInfo, targetId, timestamp);
  // 应答只确认管理端内存处理成功，持久化进度要等 MgmtdTargetInfoPersister 回填后从路由读取。
  CO_RETURN_ON_ERROR(co_await impl_->invoke(op));

  // 按百毫秒折算轮数并取至少一千轮，默认三十秒配置仍会给出一千轮。
  auto count = std::max(size_t(impl_->config_.disable_target_timeout() / 100_ms), 1000ul);
  // 每轮检查一次最新可见状态，刷新耗时另计，因此轮数不等于严格时限。
  for (auto i = 0ul; i < count; ++i) {
    // 首轮及之后每十轮主动刷新一次，其余轮次也可观察后台发布的快照。
    if (i % 10 == 0) {
      // Non-forced: every state change we wait for bumps the routing info
      // version, and forced full fetches would hammer the primary.
      // 条件刷新失败不直接返回，下面仍读取已有缓存。
      co_await refreshRoutingInfo(false, "disable_target_wait");
    }

    // 这里直接解引用缓存，若首轮刷新失败且此前从未发布路由，就没有可供查询的包装对象。
    auto routingInfo = getRoutingInfo();
    // 在同一快照中查找目标，统一比较状态和两项时间戳。
    auto target = routingInfo->getTarget(targetId);
    // 当前快照缺少该目标时不再继续轮询。
    if (!target) {
      // 向恢复流程报告目标不存在，不能据此认定禁用成功。
      co_return makeError(MgmtdCode::kTargetNotFound);
    }

    // 要求禁用标记有效且已持久化相同时间，该时间不早于本次请求，并且目标已离线。
    if (target->disabled && target->disabledTimestamp == target->disabledPersistTimestamp &&
        target->disabledTimestamp >= timestamp && target->localState == flat::LocalTargetState::OFFLINE) {
      // 此时恢复协调方才能把该目标的禁用步骤视为完成。
      co_return Void{};
    }

    // 条件未齐时挂起百毫秒，让后台持久化与路由版本更新继续推进。
    co_await folly::coro::sleep(100_ms);
  }

  // 轮次用尽只说明未观察到完成，先前提交的禁用不会被撤销。
  co_return makeError(RPCCode::kTimeout, fmt::format("disable target {} timeout", targetId));
}

}  // namespace hf3fs::client
