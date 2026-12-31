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

  // 检查发送条件后至多发起一次心跳，失败恢复留给后续轮次。
  CoTask<void> send();

  // 同一租约内复用的 RPC 上下文和待上报版本。
  struct SendHeartbeatContext;

 private:
  // 生命周期由外层操作入口保证，发送期间可读取动态配置。
  MgmtdState &state_;
  // 首次发现远端主节点或租约起点变化时调用。
  SerdeCtxCreator ctxCreator_;

  // 由串行发送循环独占，禁发、租约不可用或本机为主时清空。
  std::unique_ptr<SendHeartbeatContext> sendHeartbeatCtx_;
};
}  // namespace hf3fs::mgmtd
