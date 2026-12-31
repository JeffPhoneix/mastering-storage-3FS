#pragma once

#include "common/utils/Coroutine.h"
#include "stubs/common/RealStubFactory.h"

namespace hf3fs::mgmtd {
// 发送器从服务状态读取本机身份、配置和本地租约。
struct MgmtdState;
// 管理节点以从节点身份向当前主节点发送心跳并接收配置。
class MgmtdHeartbeater {
 public:
  // 将主节点公布的服务地址列表转换为客户端调用上下文。
  using SerdeCtxCreator = stubs::ClientContextCreator;

  // 借用服务状态并接管上下文工厂，实际连接目标由每轮租约决定。
  MgmtdHeartbeater(MgmtdState &state, SerdeCtxCreator ctxCreator);
  // 在发送上下文定义完整的实现文件中释放独占资源。
  ~MgmtdHeartbeater();

  // 每轮至多调用一次心跳 RPC，收到序号过旧错误时校正下轮序号，不在本轮重发。
  CoTask<void> send();

  // 同一租约内复用的 RPC 上下文和待上报版本。
  struct SendHeartbeatContext;

 private:
  // 生命周期由外层操作入口保证，发送期间可读取动态配置。
  MgmtdState &state_;
  // 缓存为空或租约起点改变时，找到 Mgmtd 服务地址才调用工厂。
  SerdeCtxCreator ctxCreator_;

  // 由串行发送循环独占，禁发、租约不可用或本机为主时清空。
  std::unique_ptr<SendHeartbeatContext> sendHeartbeatCtx_;
};
}  // namespace hf3fs::mgmtd
