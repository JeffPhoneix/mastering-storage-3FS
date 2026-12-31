#pragma once

#include "ICoreServiceStub.h"

namespace hf3fs::core {
// Ctx 决定请求发往指定的远端还是模拟上下文内的服务，两条路径共用 Core 协议。
template <typename Ctx>
class CoreServiceStub : public ICoreServiceStub {
 public:
  // 发送代码按上下文的具体类型调用 call，CoreClient 只依赖桩的虚接口。
  using ContextType = Ctx;
  // 真实工厂在构造桩之前已将目标地址交给上下文，后续方法无需再接收地址。
  explicit CoreServiceStub(ContextType ctx)
      // 将按值传入的上下文移入桩，构造结束后异步调用仍能访问它。
      : ctx_(std::move(ctx)) {}

// 为每个接口方法声明对应的覆盖函数，按只读引用接收请求并返回该方法的响应任务。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(const reqtype &req) override;

// 与纯虚接口共用方法清单，方法名和请求、响应类型由同一条协议定义给出。
#include "fbs/core/service/CoreServiceDef.h"

 private:
  // 管理命令创建的上下文持有地址列表，借用网络客户端的 IOWorker 和选项，调用开始时才读取选项快照。
  ContextType ctx_;
};
}  // namespace hf3fs::core
