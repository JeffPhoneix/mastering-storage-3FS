#include "MgmtdService.h"

#include "MgmtdOperator.h"

// 每个入口把反序列化后的请求复制给同名操作，用 ctx.peer() 构造的临时对端信息在本次等待期间有效。
// 先等业务操作完成，再以方法号选择路由响应路径，局部 result 在等待序列化和压缩时保持快照存活。
// 无论是否已写响应都返回原结果，CallContext 检查自身的 responded_ 标记决定是否还需封包。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype)        \
  CoTryTask<rsptype> svc##Service::name(serde::CallContext &ctx, const reqtype &req) { \
    auto result = co_await operator_.name(req, net::PeerInfo{ctx.peer()});             \
    co_await maybeServeRoutingInfoFromCache<id>(ctx, result);                          \
    co_return result;                                                                  \
  }

namespace hf3fs::mgmtd {
// 用同一份协议清单生成所有入口，普通路由查询和副本确认即使消息类型相同也保留各自的方法号。
#include "fbs/mgmtd/MgmtdServiceDef.h"
}  // namespace hf3fs::mgmtd
