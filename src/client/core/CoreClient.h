#pragma once

#include "stubs/common/IStubFactory.h"
#include "stubs/core/ICoreServiceStub.h"

namespace hf3fs::client {
// 管理命令提供同一目标的 Core 地址，客户端按传入顺序逐个尝试，不把整组地址交给网络层选路。
class CoreClient {
 public:
  // 每次尝试都通过同一接口调用目标服务，调用方无需指定网络上下文类型。
  using CoreStub = core::ICoreServiceStub;
  // 工厂按目标地址创建独立的桩，返回的独占指针由发起调用的协程持有。
  using CoreStubFactory = stubs::IStubFactory<CoreStub>;

  // 调用方须提供可用工厂，管理命令在首次获取客户端时注入 RealStubFactory。
  explicit CoreClient(std::unique_ptr<CoreStubFactory> stubFactory)
      // 接管工厂，以便后续切换地址时仍能用同一创建函数绑定新目标。
      : stubFactory_(std::move(stubFactory)) {}
  // 析构会释放工厂，仍可能尝试下一地址的协程需要客户端继续存活。
  ~CoreClient() = default;

// 两种重载都借用 req，列表重载还借用 addrs，调用方须让这些对象在协程返回前保持有效。
// 单地址重载把 addr 隐式转成 AddressList，只调用一次，连同超时在内的错误都原样返回。
// 列表重载每轮只用一个地址建桩，等当前调用返回后才决定是否继续，重复地址也会按次序尝试。
// 得到响应或遇到非 RPC 类错误就立即返回，只有 StatusCode::typeOf 判为 RPC 才用原请求尝试下一项。
// 响应超时且还有下一项时也会重试，此前的热更新可能已生效，客户端没有跨尝试去重。
// 空列表或所有尝试均报 RPC 错误时，统一返回带方法名和地址列表的 kConnectFailed，覆盖末次错误。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype)                                      \
  CoTryTask<core::rsptype> name(net::Address addr, const core::reqtype &req) {                                       \
    auto stub = stubFactory_->create(addr);                                                                          \
    co_return co_await stub->name(req);                                                                              \
  }                                                                                                                  \
                                                                                                                     \
  CoTryTask<core::rsptype> name(const std::vector<net::Address> &addrs, const core::reqtype &req) {                  \
    for (auto addr : addrs) {                                                                                        \
      auto stub = stubFactory_->create(addr);                                                                        \
      auto res = co_await stub->name(req);                                                                           \
      if (res || StatusCode::typeOf(res.error().code()) != StatusCodeType::RPC) co_return res;                       \
    }                                                                                                                \
    co_return makeError(RPCCode::kConnectFailed,                                                                     \
                        fmt::format("Try to call CoreService::{} failed, addrs: {}", #name, fmt::join(addrs, ","))); \
  }

// 每个方法都生成两种重载，get-config 用 -a 显式指定地址时也传单元素向量，仍会汇总 RPC 错误。
#include "fbs/core/service/CoreServiceDef.h"

 private:
  // 跨请求保留工厂，具体桩随单次尝试结束而释放，网络客户端由外部管理。
  std::unique_ptr<CoreStubFactory> stubFactory_;
};  // namespace hf3fs::client
}  // namespace hf3fs::client
