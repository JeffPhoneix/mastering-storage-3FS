#pragma once

#include "common/app/ApplicationBase.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 在目标进程的应用信息下渲染模板，可预览配置变更而不写入运行中的配置。
struct RenderConfigOperation : ServiceOperationWithMetric<"CoreService", "RenderConfig", "op"> {
  // testUpdate 默认开启试更新，isHotUpdate 默认选择热更新规则且仅在试更新时生效。
  RenderConfigReq req;

  // 将模板和两个试更新选项一起移入操作，保留本次请求指定的渲染条件。
  explicit RenderConfigOperation(RenderConfigReq r)
      : req(std::move(r)) {}

  // 用 RenderConfig 标识预览请求，便于在日志中与真正写配置的操作区分。
  String toStringImpl() const final { return "RenderConfig"; }

  // 外层结果表示能否生成预览响应，响应内的 updateStatus 单独报告试更新结果。
  CoTryTask<RenderConfigRsp> handle() {
    // 应用层持有 appMutex 渲染模板，只有试更新才需要取得当前配置并克隆。
    // 即使按冷更新规则试算，起点仍是当前配置的副本，模板未覆盖的字段沿用运行值。
    auto res = ApplicationBase::renderConfig(req.configTemplate, req.testUpdate, req.isHotUpdate);
    // 缺少应用、模板渲染失败或试更新时取不到配置都直接结束 RPC，不构造预览响应。
    CO_RETURN_ON_ERROR(res);
    // 服务入口按外层结果统计成功，调用方还要检查 updateStatus 才能发现副本更新失败。
    auto &[content, updateRes] = *res;
    // 跳过试更新时内层也返回成功，此时更新后的配置文本为空。
    if (updateRes) {
      // 试更新通过时 configAfterUpdate 保存副本的完整配置，configAfterRender 仍只含模板展开结果。
      co_return RenderConfigRsp::create(std::move(content), Status(StatusCode::kOK), std::move(*updateRes));
    } else {
      // 将副本更新错误放入 updateStatus，保留 configAfterRender 并让 configAfterUpdate 取默认空串。
      co_return RenderConfigRsp::create(std::move(content), std::move(updateRes.error()));
    }
  }
};

}  // namespace hf3fs::core
