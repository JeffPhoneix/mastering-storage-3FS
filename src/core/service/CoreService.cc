#include "CoreService.h"

#include "core/service/ops/Include.h"
#include "core/utils/runOp.h"

namespace hf3fs::core {

// 为每个请求构造独立操作，记录来源并等待 handle 完成，再按结果码上报耗时并返回结果。
#define DEFINE_CORE_METHOD(name, Name)                                                    \
  CoTryTask<Name##Rsp> CoreService::name(serde::CallContext &ctx, const Name##Req &req) { \
    Name##Operation op(req);                                                              \
    CO_INVOKE_OP_INFO(op, ctx.peer());                                                    \
  }

// 回显操作直接返回请求消息，可核对消息往返后的内容。
DEFINE_CORE_METHOD(echo, Echo)
// 按键读取进程当前配置，应用未就绪或键不存在时将查询错误返回客户端。
DEFINE_CORE_METHOD(getConfig, GetConfig)
// 在配置副本上按需试更新，渲染失败直接报错，试更新失败则随渲染文本返回。
DEFINE_CORE_METHOD(renderConfig, RenderConfig)
// 读取配置管理器保存的最近记录，尚无记录也会正常应答。
DEFINE_CORE_METHOD(getLastConfigUpdateRecord, GetLastConfigUpdateRecord)
// 按请求向本进程发送终止信号，进程退出可能早于响应送达。
DEFINE_CORE_METHOD(shutdown, Shutdown)
// 结束普通方法的批量定义，热更新还要向操作传入鉴权器和调用上下文。
#undef DEFINE_CORE_METHOD

// 热更新单独接入身份验证，只有通过校验才会进入应用层的配置写入路径。
CoTryTask<HotUpdateConfigRsp> CoreService::hotUpdateConfig(serde::CallContext &ctx, const HotUpdateConfigReq &req) {
  // 操作持有请求副本，等待鉴权期间用户信息和更新文本仍归本次操作所有。
  HotUpdateConfigOperation op(req);
  // 对端信息用于日志，操作从上下文取连接和时限，鉴权或应用更新出错都会结束本次调用。
  CO_INVOKE_OP_INFO(op, ctx.peer(), configAdminAuth_, ctx);
}

}  // namespace hf3fs::core
