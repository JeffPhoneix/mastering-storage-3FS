#pragma once

#include "IStubFactory.h"
#include "common/serde/ClientContext.h"

namespace hf3fs::stubs {
// 调用方提供上下文创建器，例如文件系统客户端捕获共享的 net::Client 并调用其 serdeCtx。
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

  // 同一工厂可服务多个节点，目标地址留到每次 create 时传入。
  explicit RealStubFactory(ClientContextCreator creator)
      // 移入回调供多次创建使用，回调捕获的裸指针仍由外部负责保活。
      : creator_(std::move(creator)) {}

  // MgmtdClient 用 SerializedMgmtdStubFactory 串行化主循环和鉴权的建桩操作，锁不跨越 RPC 等待。
  std::unique_ptr<InterfaceType> create(net::AddressList addrs) override {
    // net::Client::serdeCtx 允许绑定空地址列表，异步调用走到选址时才撤销等待项并返回 kSendFailed。
    return std::make_unique<StubType>(creator_(std::move(addrs)));
  }

 private:
  // net::Client::serdeCtx 返回的上下文借用 IOWorker 和原子配置对象，每次调用重新读取默认选项。
  ClientContextCreator creator_;
};
}  // namespace hf3fs::stubs
