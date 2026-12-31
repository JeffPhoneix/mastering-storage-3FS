#pragma once

#include "common/net/Waiter.h"
#include "common/serde/CallContext.h"
#include "common/serde/Service.h"

namespace hf3fs::net {

// 存储端完成数据读取后向发送方反查原 RPC 是否仍在等待。
struct RequestStatusReq {
  // 携带原请求的标识，反向查询本身另有独立的 RPC 标识。
  SERDE_STRUCT_FIELD(uuid, uint64_t{});
};

// 发送方返回查询瞬间的等待状态，供存储端决定能否继续批量更新。
struct RequestStatusRsp {
  // 未确认在途时默认为否，StorageOperator 将否定答复视作原请求过期。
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
    // 在分片锁内同时匹配原标识和非空连接指针，超时或回包先移除等待项时返回否。
    co_return RequestStatusRsp{Waiter::instance().contains(req.uuid, ctx.transport().get())};
  }
};

}  // namespace hf3fs::net
