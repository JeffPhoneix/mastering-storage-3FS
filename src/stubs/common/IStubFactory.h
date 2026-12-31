#pragma once

#include <memory>

#include "common/utils/Address.h"

namespace hf3fs::stubs {
// 客户端按服务接口注入工厂，选定目标后才需要创建绑定该目标的调用桩。
template <typename IStub>
class IStubFactory {
 public:
  // 调用方可从工厂类型取得服务接口，无需指定桩使用的网络上下文。
  using Stub = IStub;

  // 通过接口指针销毁工厂时一并释放派生类持有的资源。
  virtual ~IStubFactory() = default;
  // addrs may contain multiple equivalent addresses of the same server; the net
  // layer picks a healthy one and fails over between them (see net::AddressList).
  // 调用方独占返回的桩，管理主循环的 Conn 只传当前地址，switchAddr 时销毁旧桩。
  // 存储管理员鉴权则为每组候选地址单独建桩，不借用主循环的缓存。
  virtual std::unique_ptr<IStub> create(net::AddressList addrs) = 0;
};
}  // namespace hf3fs::stubs
