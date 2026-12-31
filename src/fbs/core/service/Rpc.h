#pragma once

#include "common/app/ApplicationBase.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/RobinHoodUtils.h"
#include "fbs/core/user/User.h"

namespace hf3fs::core {
// 回显操作直接把收到的消息作为响应，收发两端共用字段布局。
struct EchoMessage : public serde::SerdeHelper<EchoMessage> {
  // 承载调用方希望原样取回的文本，未填写时为空串。
  SERDE_STRUCT_FIELD(str, std::string{});
};

// 为方法清单提供按请求命名的回显消息类型。
using EchoReq = EchoMessage;
// 响应仍沿用请求结构，服务端无需另行转换字段。
using EchoRsp = EchoMessage;

// 向目标进程查询当前生效的配置，可限定到单项或子配置。
struct GetConfigReq : public serde::SerdeHelper<GetConfigReq> {
  // 空键导出整份配置，点分路径逐层查找，找不到时由查询操作返回错误。
  SERDE_STRUCT_FIELD(configKey, std::string{});
};

// 查询成功后返回目标节点格式化的配置内容。
struct GetConfigRsp : public serde::SerdeHelper<GetConfigRsp> {
  // 携带所选范围的 TOML 文本，客户端可直接输出查询结果。
  SERDE_STRUCT_FIELD(config, std::string{});
};

// 让目标应用结合自身信息渲染模板，并可在副本上预演配置变更。
struct RenderConfigReq : public serde::SerdeHelper<RenderConfigReq> {
  // 模板由接收节点用自己的应用信息展开，渲染出错时整个调用失败。
  SERDE_STRUCT_FIELD(configTemplate, std::string{});
  // 默认试更新，关闭后只返回渲染文本，跳过配置克隆和更新验证。
  SERDE_STRUCT_FIELD(testUpdate, bool{true});
  // 仅在试更新时生效，设为假也从当前配置克隆副本，只把校验规则切换为冷更新。
  SERDE_STRUCT_FIELD(isHotUpdate, bool{true});
};

// 请求试更新时，旧版 CoreService 即使渲染成功也可能因缺少运行配置而返回 kNoApplication。
struct RenderConfigRsp : public serde::SerdeHelper<RenderConfigRsp> {
  // 保存模板展开后的原文，即使副本更新失败也可供调用方检查。
  SERDE_STRUCT_FIELD(configAfterRender, std::string{});
  // 副本试写失败由此字段报告，只有请求了试更新时，kOK 才表示副本接受了变更。
  SERDE_STRUCT_FIELD(updateStatus, Status(StatusCode::kOK));
  // 只有试更新成功才填入更新后副本的完整配置，跳过或失败时为空。
  SERDE_STRUCT_FIELD(configAfterUpdate, std::string{});
};

// 请求对目标进程当前配置执行热更新，业务层在写入前验证发起方。
struct HotUpdateConfigReq : public serde::SerdeHelper<HotUpdateConfigReq> {
  // 保存待应用的配置文本，鉴权通过后交给配置管理器按热更新规则处理。
  SERDE_STRUCT_FIELD(update, String{});
  // 默认直接应用原文，开启后先按目标应用信息渲染，渲染失败则停止更新。
  SERDE_STRUCT_FIELD(render, false);
  // 服务节点身份未命中时用其中的令牌验证管理员，自报用户号仅供审计比对。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
};

// 本地热改成功且 onConfigUpdated 已返回，按原模板复查得到 DIRTY 或 FAILED 也不改变此次成功结果。
struct HotUpdateConfigRsp : public serde::SerdeHelper<HotUpdateConfigRsp> {
  // 响应不携带配置版本，也不确认快照已写入磁盘。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 查询目标应用保存的最近更新记录，无需提供版本或时间范围。
struct GetLastConfigUpdateRecordReq : public serde::SerdeHelper<GetLastConfigUpdateRecordReq> {
  // 请求不携带筛选条件，由接收端直接读取本地记录。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 推送被拒或应用失败也会覆盖旧记录，直接热更新只重算配置状态，不改写此记录。
struct GetLastConfigUpdateRecordRsp : public serde::SerdeHelper<GetLastConfigUpdateRecordRsp> {
  // 无记录时为空，有记录时可读取更新时间、结果状态和描述，查询成功不代表该次更新成功。
  SERDE_STRUCT_FIELD(record, std::optional<app::ConfigUpdateRecord>{});
};

// 管理调用通过此请求选择目标进程向自身发送的终止信号。
DEFINE_SERDE_HELPER_STRUCT(ShutdownReq) {
  //
  // 默认发送 SIGTERM 请求有序退出，设为假则发送 SIGKILL 强制终止。
  SERDE_STRUCT_FIELD(graceful, true);
};

// 空响应只表示发信号调用成功，进程可能在占位响应发出之前就已退出。
DEFINE_SERDE_HELPER_STRUCT(ShutdownRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };
}  // namespace hf3fs::core
