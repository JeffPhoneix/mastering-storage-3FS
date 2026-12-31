#pragma once

#include "common/serde/CallContext.h"
#include "common/serde/Serde.h"
#include "common/serde/Service.h"

namespace hf3fs::serde::echo {

// 连接探测在指定传输上往返同一种消息，借此检验这条连接能否收发 RPC。
struct Message {
  // 字符串随响应原样返回，ConnectionProbe 使用默认空串即可完成探测。
  SERDE_STRUCT_FIELD(str, std::string{});
};

// 服务号 10000 由 Services 构造时同时登记到 TCP 和 RDMA 表。
SERDE_SERVICE(Service, 10000) {
  // echo(1) is read-only: it sends back what it received.
  // 将方法 1 列为只读，允许只读白名单内的对端发起探测。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 1>{1};
  // send back which received.
  // 收发两端共用 Message，客户端按方法号 1 编包。
  SERDE_SERVICE_METHOD(echo, 1, Message, Message);
};

// 将协议中声明的 echo 绑定到实际处理协程。
struct ServiceImpl : ServiceWrapper<ServiceImpl, Service> {
  // 直接返回请求副本，由 CallContext 补上原请求的关联号并发送。
  CoTryTask<Message> echo(CallContext &, const Message &req) { co_return req; }
};

}  // namespace hf3fs::serde::echo
