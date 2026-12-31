#pragma once

#include <memory>

#include "common/utils/Address.h"

namespace hf3fs::stubs {
// 客户端按服务接口注入工厂，选定目标后才需要创建绑定该目标的调用桩。
template <typename IStub>
class IStubFactory {
 public:
  // 暴露调用方可用的服务接口，具体桩使用哪种上下文由派生工厂决定。
  using Stub = IStub;

  // 客户端通过基类指针持有工厂，销毁时也要释放派生类保存的创建器。
  virtual ~IStubFactory() = default;
  // addrs may contain multiple equivalent addresses of the same server; the net
  // layer picks a healthy one and fails over between them (see net::AddressList).
  // 一次只传同一服务端的等价地址，返回的桩由调用方独占，管理客户端切换地址时会丢弃旧桩。
  virtual std::unique_ptr<IStub> create(net::AddressList addrs) = 0;
};
}  // namespace hf3fs::stubs
