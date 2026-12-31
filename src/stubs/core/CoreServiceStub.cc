#include "CoreServiceStub.h"

#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "fbs/core/service/CoreServiceClient.h"

namespace hf3fs::core {
// send 在编译期按方法名和请求类型匹配 CoreServiceBase 中的声明，由声明确定响应类型和方法号。
// 例如 renderConfig 以服务号 10001、方法号 3 调用 ctx_.call，桩不传单次请求选项。
// 等待调用完成后原样返回结果，保留错误类别供 CoreClient 判断是否继续尝试其他地址。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  template <typename Ctx>                                                       \
  CoTryTask<rsptype> svc##ServiceStub<Ctx>::name(const reqtype &req) {          \
    co_return co_await svc##ServiceClient<>::send<#name>(ctx_, req);            \
  }
// 先展开六个方法的模板定义，再为下面两种上下文实例化完整的桩。
#include "fbs/core/service/CoreServiceDef.h"

// 管理客户端每次尝试都在发包前登记新的 UUID，获取连接和交付后等待响应各用一次完整的超时预算。
// 回包、超时或发送失败都能唤醒等待协程，只有等待状态成功才解码载荷中的 Result，业务错误也随之返回。
template class CoreServiceStub<serde::ClientContext>;
// 模拟调用从内部服务取监听地址，再经内部客户端的真实上下文发送同一协议请求。
template class CoreServiceStub<serde::ClientMockContext>;
}  // namespace hf3fs::core
