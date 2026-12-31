#pragma once

#include "IStubFactory.h"
#include "common/serde/ClientContext.h"

namespace hf3fs::stubs {
// 由持有网络客户端的一方提供回调，把目标地址列表绑定到该客户端的连接来源和请求选项。
using ClientContextCreator = std::function<serde::ClientContext(net::AddressList)>;

// 接收以调用上下文为模板参数的服务桩，例如管理服务的 MgmtdServiceStub。
template <template <typename Ctx> typename Stub>
  // 真实上下文对应的桩必须公开服务接口类型，才能确定工厂的返回类型。
  requires requires { typename Stub<serde::ClientContext>::InterfaceType; }
// 让只依赖接口工厂的客户端能够创建走真实网络的服务桩。
class RealStubFactory : public IStubFactory<typename Stub<serde::ClientContext>::InterfaceType> {
 public:
  // 分配对象时使用具体实现，它会按值保存本次创建的客户端上下文。
  using StubType = Stub<serde::ClientContext>;
  // 交给调用方的是服务接口，后续请求通过该接口的虚方法发出。
  using InterfaceType = typename StubType::InterfaceType;

  // 构造工厂时只要求提供可调用的创建器，此时还不需要知道目标节点。
  explicit RealStubFactory(ClientContextCreator creator)
      // 移入回调供多次创建使用，回调捕获的裸指针仍由外部负责保活。
      : creator_(std::move(creator)) {}

  // 每次为指定地址集合创建独立的桩，管理客户端在工厂外串行化创建并按连接缓存桩。
  std::unique_ptr<InterfaceType> create(net::AddressList addrs) override {
    // 完整移交候选地址，异步调用到 ClientContext::call 时才获取传输连接并报告发送错误。
    return std::make_unique<StubType>(creator_(std::move(addrs)));
  }

 private:
  // 创建器可复用同一网络客户端，其工作线程和请求选项须在桩使用期间保持有效。
  ClientContextCreator creator_;
};
}  // namespace hf3fs::stubs
