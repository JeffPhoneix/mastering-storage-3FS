#pragma once

#include "stubs/common/IStubFactory.h"
#include "stubs/core/ICoreServiceStub.h"

namespace hf3fs::client {
// 管理命令从节点或客户端会话提取 Core 地址后，由这里决定一次请求要尝试哪些地址。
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

// 单地址重载把 addr 隐式转成 AddressList，创建桩并等待一次调用，原样返回响应或错误。
// 列表重载借用 addrs 和 req，调用方须让两者在所有尝试结束前保持有效。
// 按输入顺序每次只给工厂一个地址，等当前桩返回后才决定是否用同一请求换址重发。
// 成功时短路返回，只有失败才读取错误码，非 RPC 类错误也立即交给调用方。
// 超时属于 RPC 错误，换址时上一次热更新可能已在服务端生效，这里没有跨尝试去重。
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

// 为清单中的每个方法同时展开两种重载，只有一个元素的向量仍走列表的错误汇总路径。
#include "fbs/core/service/CoreServiceDef.h"

 private:
  // 跨请求保留工厂，具体桩随单次尝试结束而释放，网络客户端由外部管理。
  std::unique_ptr<CoreStubFactory> stubFactory_;
};  // namespace hf3fs::client
}  // namespace hf3fs::client
