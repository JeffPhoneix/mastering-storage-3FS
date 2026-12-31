#pragma once

#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 工厂已为桩选定目标，CoreClient 只需传入对应的请求即可发起一次异步调用。
class ICoreServiceStub {
 public:
  // RealStubFactory 从具体桩继承的别名推导 create 返回的接口指针类型。
  using InterfaceType = ICoreServiceStub;

  // 允许客户端通过接口独占指针销毁具体桩，连同其持有的调用上下文一起释放。
  virtual ~ICoreServiceStub() = default;

// 各方法只借用 req，调用方需保持请求和桩有效直到协程返回响应或错误。
// renderConfig 的试更新失败写入响应的 updateStatus，渲染文本仍可用，CoreClient 收到响应就停止换址。
// testUpdate 为假时也返回成功状态和空的 configAfterUpdate，调用方须结合请求判断是否做过校验。
// getLastConfigUpdateRecord 查询成功时 record 仍可能为空，有记录时由 record.result 表示那次更新的结果。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  virtual CoTryTask<rsptype> name(const reqtype &req) = 0;
// 按协议清单声明回显、读取配置、渲染配置、热更新、查询最近更新记录和关停六个纯虚方法。
#include "fbs/core/service/CoreServiceDef.h"
};
}  // namespace hf3fs::core
