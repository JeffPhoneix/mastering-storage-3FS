#pragma once

#include "common/net/Waiter.h"
#include "common/serde/CallContext.h"
#include "common/serde/Service.h"

namespace hf3fs::net {

// 启用 CHECK_RDMA_BUFFER 时，存储端持有整批块锁，在更新前反查原 RPC，内联写和纯元数据操作也要查。
struct RequestStatusReq {
  // 携带原请求的标识，反向查询本身另有独立的 RPC 标识。
  SERDE_STRUCT_FIELD(uuid, uint64_t{});
};

// 发送方返回查询瞬间的等待状态，供存储端决定能否继续批量更新。
struct RequestStatusRsp {
  // handleUpdate 收到否定答复就按 kRequestExpired 中止整批，查询本身失败则传回查询错误。
  SERDE_STRUCT_FIELD(pending, false);
};

// Reverse RPC for checking request liveness and validating borrowed buffers after RDMA Reads.
// 反向服务使用编号 13，由网络客户端注册并在原连接上接收调用。
SERDE_SERVICE(RequestStatus, 13) {
  // Connection plumbing must remain reachable over an established connection.
  // 跳过对端 IP 白名单，查询范围仍由等待项所属的连接限定。
  static constexpr bool kAccessControl = false;
  // 方法号 1 将原请求标识映射到一次等待状态查询。
  SERDE_SERVICE_METHOD(query, 1, RequestStatusReq, RequestStatusRsp);
};

// 客户端借助本地 Waiter 实现存储端发来的反向查询。
class RequestStatusImpl : public serde::ServiceWrapper<RequestStatusImpl, RequestStatus> {
 public:
  // 只检查原请求所在分片，不取走等待项，也不唤醒原调用。
  CoTryTask<RequestStatusRsp> query(serde::CallContext &ctx, const RequestStatusReq &req) {
    // The waiter is removed before completion or timeout lets its caller proceed or reuse buffers.
    // A positive result confirms current request liveness and validates an already completed read;
    // it neither reserves the waiter until commit nor permits later access to those buffers.
    // 分片锁内要求原 UUID 仍绑定查询所用的非空连接，重发前已解绑或已换连接时也返回否。
    co_return RequestStatusRsp{Waiter::instance().contains(req.uuid, ctx.transport().get())};
  }
};

}  // namespace hf3fs::net
