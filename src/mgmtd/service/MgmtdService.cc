#include "MgmtdService.h"

#include "MgmtdOperator.h"

// 每个入口把反序列化后的请求复制给同名操作，用 ctx.peer() 构造的临时对端信息在本次等待期间有效。
// 路由查询先由操作层校验请求并选择快照，局部 result 在缓存协程借用响应期间保留快照引用。
// 这里只等待缓存协程结束，二进制分发靠 CallContext 的 responded_ 标记跳过重复封包。
// 服务仍返回原结果，HTTP 分发会把整个 Result 编成 JSON。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype)        \
  CoTryTask<rsptype> svc##Service::name(serde::CallContext &ctx, const reqtype &req) { \
    auto result = co_await operator_.name(req, net::PeerInfo{ctx.peer()});             \
    co_await maybeServeRoutingInfoFromCache<id>(ctx, result);                          \
    co_return result;                                                                  \
  }

namespace hf3fs::mgmtd {
// 首个服务组按方法号分流二进制请求，普通路由查询进入路由池，副本确认绕过该池，两者共用应答逻辑。
#include "fbs/mgmtd/MgmtdServiceDef.h"
}  // namespace hf3fs::mgmtd
