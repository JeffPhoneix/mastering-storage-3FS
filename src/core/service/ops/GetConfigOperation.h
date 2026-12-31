#pragma once

#include "common/app/ApplicationBase.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 从接收 RPC 的进程读取当前配置，返回值反映本地已生效的设置。
struct GetConfigOperation : ServiceOperationWithMetric<"CoreService", "GetConfig", "op"> {
  // configKey 为空时导出全部配置，非空时按点分路径查找配置项或分节。
  GetConfigReq req;

  // 把入口复制的查询请求移入操作，供取配置时借用其中的键名。
  explicit GetConfigOperation(GetConfigReq r)
      : req(std::move(r)) {}

  // 同一次查询的起止日志用 GetConfig 和基类分配的请求编号关联。
  String toStringImpl() const final { return "GetConfig"; }

  // 向调用方返回选定范围的 TOML 文本，查询错误由服务入口统一上报。
  CoTryTask<GetConfigRsp> handle() {
    // 应用层持有 appMutex 直到格式化完成，避免热更新在查键与导出之间改写配置。
    auto cfg = ApplicationBase::getConfigString(req.configKey);
    // 应用或配置缺失时返回 kNoApplication，路径查找失败时透传 kConfigKeyNotFound。
    CO_RETURN_ON_ERROR(cfg);
    // 将锁内生成的独立文本交给响应的 config 字段，后续发送无需持有应用锁。
    co_return GetConfigRsp::create(std::move(*cfg));
  }
};

}  // namespace hf3fs::core
