#pragma once

#include "common/app/ApplicationBase.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 从接收 RPC 的进程读取当前配置，返回值反映本地已生效的设置。
struct GetConfigOperation : ServiceOperationWithMetric<"CoreService", "GetConfig", "op"> {
  // configKey 为空时导出全部配置，非空时按点分路径查找配置项或分节。
  GetConfigReq req;

  // 操作保存请求副本，getConfigString 借用的键名视图指向这份副本。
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
    // 导出的叶项保留字段短名，未设值的可选项可能返回空表，查询子节则只返回节内内容。
    co_return GetConfigRsp::create(std::move(*cfg));
  }
};

}  // namespace hf3fs::core
