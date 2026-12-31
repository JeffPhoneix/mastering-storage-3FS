#include "MgmtdHeartbeater.h"

#include "common/app/ApplicationBase.h"
#include "common/serde/ClientContext.h"
#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "fbs/mgmtd/MgmtdServiceClient.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 地址、心跳序号和配置版本随发送上下文一起保留，重建时一起重置。
struct MgmtdHeartbeater::SendHeartbeatContext {
  // 复用时只比较创建上下文时的租约起点，不检查主节点编号或地址列表是否变化。
  flat::MgmtdLeaseInfo lease;
  // 持有由主节点全部候选地址构造的 RPC 客户端上下文。
  serde::ClientContext ctx;
  // 保存下一次上报的节点信息、心跳版本和已接受的配置版本。
  flat::HeartbeatInfo info;

  // 接收工厂返回的上下文，租约与节点载荷由发送入口随后填入。
  SendHeartbeatContext(serde::ClientContext c)
      : ctx(std::move(c)) {}
};

namespace {
// 将一次实际发出的心跳及响应处理计入后台操作。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "SendHeartbeat", "bg"> {
  // 在操作记录中区分本机发送与主节点接收。
  String toStringImpl() const final { return "SendHeartbeat"; }

  // 使用本轮选定的主节点上下文发送请求，并就地准备下一轮的版本。
  auto handle(MgmtdState &state, MgmtdHeartbeater::SendHeartbeatContext &sendHeartbeatCtx) -> CoTryTask<void> {
    // 引用跨轮载荷，让成功或版本过旧时的修改在下轮可见。
    auto &info = sendHeartbeatCtx.info;
    // 每轮重新读取配置应用状态，配置版本则沿用发送上下文中的值。
    info.configStatus = state.env_->getConfigStatus();
    // 为本次心跳单独指定网络请求策略。
    net::UserRequestOptions options;
    // 按发送超时限制本次 RPC 等待，独立于周期调度间隔。
    options.timeout = state.config_.send_heartbeat_timeout();
    // 由配置决定超时后是否关闭底层传输。
    options.closeTransportOnTimeout = state.config_.close_transport_on_timeout();
    // 等待主节点 heartbeat 方法返回结果，再决定如何推进序号。
    auto res = co_await MgmtdServiceClient<>::send<"heartbeat">(
        // 沿用本租约对应的客户端上下文选择目的地址。
        sendHeartbeatCtx.ctx,
        // 携带集群标识和当前 UTC 时间，接收端据此校验集群与可选时间窗口。
        HeartbeatReq::create(state.env_->appInfo().clusterId, info, UtcClock::now()),
        // 请求选项保留在协程帧中直到本次调用返回。
        &options);
    // 除序号过旧外，报错后保留原序号，即使接收端可能已在写节点事务前推进了序号。
    if (res.hasError()) {
      // 主节点拒绝不大于已记录版本的心跳，并在错误消息中返回当前版本。
      if (res.error().code() == MgmtdCode::kHeartbeatVersionStale) {
        // 用无符号整数接收远端记录的心跳序号。
        uint64_t v = 0;
        // 按接收端约定从错误文本读取十进制版本。
        auto result = scn::scan(String(res.error().message()), "{}", v);
        // 以错误应答中的版本为准，接收端若又处理了更高版本，下轮仍可能被拒绝。
        if (result) {
          // 从远端版本的下一号恢复，避免重启后逐号追赶。
          info.hbVersion = flat::HeartbeatVersion(v + 1);
        // 错误消息不含可读版本时仍需改变下次发送的序号。
        } else {
          // 仅在本地原序号上加一，后续仍可能收到过旧响应。
          info.hbVersion = flat::HeartbeatVersion(info.hbVersion + 1);
        }
      }

      XLOGF(ERR, "Failed to send heartbeat: {}, hbVersion: {}", res.error(), info.hbVersion);
      // 把原错误交给操作记录，本轮不立即重发。
      CO_RETURN_ERROR(res);
    // 主节点已接受本轮心跳，可独立处理附带的配置。
    } else {
      // 接收端发现上报版本落后时才会附上最新配置。
      if (res->config) {
        // 通过本机配置更新入口尝试应用，未注册更新回调时也可返回成功。
        auto r = updateSelfConfig(state, *res->config);
        // 更新失败时保留旧配置版本，下次上报仍可获得配置。
        if (r.hasError()) {
          XLOG_OP_WARN(*this, "Update config failed: {}. version: {}", r.error(), res->config->configVersion);
        // 只有更新入口返回成功，才能向主节点报告新版本。
        } else {
          // 只推进发送载荷中的配置版本，此处不改写接任时使用的 selfNodeInfo_。
          info.configVersion = res->config->configVersion;
          XLOG_OP_INFO(*this, "Update config succeeded and promote config version to {}", res->config->configVersion);
        }
      }
      // 心跳成功就递增序号，即使本地配置更新失败也不重复使用旧号。
      info.hbVersion = nextVersion(info.hbVersion);
      // 以心跳应答作为本轮操作成功的依据。
      co_return Void{};
    }
  }
};
}  // namespace

// 构造时仅保存依赖，尚不假定已有可信主节点。
MgmtdHeartbeater::MgmtdHeartbeater(MgmtdState &state, SerdeCtxCreator ctxCreator)
    // 借用服务状态以便每次发送前重新查询租约。
    : state_(state),
      // 工厂随发送器存活，可在任期变化时重新生成客户端上下文。
      ctxCreator_(std::move(ctxCreator)) {}

// 独占指针在此释放最后一次使用的发送上下文。
MgmtdHeartbeater::~MgmtdHeartbeater() {}

// 周期任务每轮先选定远端主节点，再决定复用还是重建载荷。
CoTask<void> MgmtdHeartbeater::send() {
  // 本轮跳过原因和实际 RPC 共用操作标识。
  Op op;

  // 动态关闭发送后不再检查租约或访问网络。
  if (!state_.config_.send_heartbeat()) {
    // 丢弃上次发送状态，重新启用时从新上下文开始。
    sendHeartbeatCtx_.reset();
    XLOG_OP_DBG(op, "disabled, skip");
    // 仅结束本轮，调度器下轮仍会读取开关。
    co_return;
  }
  // 以服务环境提供的 UTC 时间判断本地租约可信度。
  auto start = state_.utcNow();
  // currentLease 要求剩余租期严格大于安全余量，且本机不在装载主节点数据。
  auto lease = co_await state_.currentLease(start);
  // 当前无法确认目标时避免继续向旧主节点发送。
  if (!lease.has_value()) {
    // 清空缓存，即使以后再次看到相同起点也重新构造。
    sendHeartbeatCtx_.reset();
    XLOG_OP_DBG(op, "primary not found, skip");
    // 等待后续续租轮次提供可信目标。
    co_return;
  // 主节点不会向自己发送心跳，接收端也会拒绝重复的本机编号。
  } else if (lease->primary.nodeId == state_.selfId()) {
    // 接任后丢弃从节点时期的发送序号和地址。
    sendHeartbeatCtx_.reset();
    XLOG_OP_DBG(op, "self is primary, skip");
    // 本轮无需启动出站请求。
    co_return;
  }

  // 首次发送或租约起点变化时重建上下文，只延长到期时间则沿用。
  if (!sendHeartbeatCtx_ || sendHeartbeatCtx_->lease.leaseStart != lease->leaseStart) {
    // 从主节点服务组中只选取提供 Mgmtd 服务的地址。
    auto addrs = flat::extractAddresses(lease->primary.serviceGroups, "Mgmtd");
    // 找不到该服务时不可使用旧上下文代发。
    if (addrs.empty()) {
      XLOG_OP_ERR(op, "primary({}) addr not found, skip", lease->primary.nodeId);
      // 保留原缓存并跳过发送，下轮仍按租约起点判断是否重建。
      co_return;
    }
    // Pass all addresses of the primary; the net layer picks a healthy one and fails over.
    // 把全部候选交给网络层选择并切换地址，替换旧任期的发送状态。
    sendHeartbeatCtx_ = std::make_unique<SendHeartbeatContext>(ctxCreator_(net::AddressList::from(addrs)));
    // 记录这组地址所属的租约，作为下轮复用依据。
    sendHeartbeatCtx_->lease = *lease;
    // 用本机应用信息和管理节点载荷初始化，心跳版本从一开始，配置版本从零开始。
    sendHeartbeatCtx_->info = flat::HeartbeatInfo(state_.env_->appInfo(), flat::MgmtdHeartbeatInfo{});
  }

  // 等待应答并处理配置，期间若本地租约变化，发送器到下轮才重新检查租约。
  co_await [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_, *sendHeartbeatCtx_); }();
}
}  // namespace hf3fs::mgmtd
