#include "CoreServiceStub.h"

#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "fbs/core/service/CoreServiceClient.h"

namespace hf3fs::core {
// 将协议中的 svc 拼成桩和客户端类型，用字符串化的 name 与 req 类型匹配 CoreServiceBase 的方法。
// send 将服务号 10001 和匹配到的方法号交给 ctx_.call，本层不覆盖上下文的请求选项。
// 等待调用完成后原样返回结果，保留错误类别供 CoreClient 判断是否继续尝试其他地址。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  template <typename Ctx>                                                       \
  CoTryTask<rsptype> svc##ServiceStub<Ctx>::name(const reqtype &req) {          \
    co_return co_await svc##ServiceClient<>::send<#name>(ctx_, req);            \
  }
// 先展开六个方法的模板定义，再为下面两种上下文实例化完整的桩。
#include "fbs/core/service/CoreServiceDef.h"

// 真实调用发送后由 Waiter 按请求编号匹配回包或超时，唤醒协程后再检查状态并解码响应。
template class CoreServiceStub<serde::ClientContext>;
// 模拟调用从内部服务取监听地址，再经内部客户端的真实上下文发送同一协议请求。
template class CoreServiceStub<serde::ClientMockContext>;
}  // namespace hf3fs::core
