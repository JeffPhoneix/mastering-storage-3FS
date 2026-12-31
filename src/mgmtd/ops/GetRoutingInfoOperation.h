#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {

// MgmtdClient 仅在非强制的周期刷新中尝试从节点，首次取图或强制刷新都向主节点请求。
struct GetRoutingInfoOperation : core::ServiceOperationWithMetric<"MgmtdService", "GetRoutingInfo", "op"> {
  // 保存调用方已有的路由版本和允许从节点应答的标志，后者默认关闭。
  GetRoutingInfoReq req;

  // 接管请求，使等待中继确认期间仍能比较原始版本。
  explicit GetRoutingInfoOperation(GetRoutingInfoReq r)
      : req(std::move(r)) {}

  // 记录客户端带来的版本，零表示首次获取或强制刷新。
  String toStringImpl() const final { return fmt::format("GetRoutingInfo for {}", req.routingInfoVersion); }

  // 成功时给出更新快照或表示无变化的空指针，从节点无法确认时返回主节点检查错误。
  CoTryTask<GetRoutingInfoRsp> handle(MgmtdState &state);
};

// The request of a follower's RoutingInfoRelay round. Answered like GetRoutingInfo, by the primary
// only: allowFollower is ignored, so a follower never answers it from its relay.
// 从节点使用独立方法号向主节点确认缓存，复用普通路由查询的请求与响应格式。
struct GetRoutingInfoForRelayOperation
    : core::ServiceOperationWithMetric<"MgmtdService", "GetRoutingInfoForRelay", "op"> {
  // 中继尚无快照时向主节点报零取全图，此后上报自己的缓存版本，与触发本轮的客户端版本无关。
  GetRoutingInfoReq req;

  // 将本轮确认请求移入独立操作，等待主节点资格检查。
  explicit GetRoutingInfoForRelayOperation(GetRoutingInfoReq r)
      : req(std::move(r)) {}

  // 用专用方法名区分上游确认与普通客户端查询。
  String toStringImpl() const final { return fmt::format("GetRoutingInfoForRelay for {}", req.routingInfoVersion); }

  // 仅由主节点答复，空响应可让中继继续使用已持有的快照。
  CoTryTask<GetRoutingInfoRsp> handle(MgmtdState &state);
};

}  // namespace hf3fs::mgmtd
