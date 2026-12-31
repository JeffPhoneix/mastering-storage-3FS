#include "GetConfigOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在同一份配置历史上完成版本上界检查和内容选择。
CoTryTask<GetConfigRsp> GetConfigOperation::handle(MgmtdState &state) {
  // 集群标识不符时直接返回 kClusterIdMismatch，避免拿另一集群的版本做比较。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 以节点类型选择独立的配置版本序列。
  auto nodeType = req.nodeType;
  // 保留请求原值，精确查询时零也按实际版本号查找。
  auto version = req.configVersion;
  // 先拒绝枚举范围外的值，合法类型是否有配置留给快照检查。
  if (!magic_enum::enum_contains(nodeType)) {
    // 不能取得枚举名时记录原始数值并返回参数错误。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Unknown NodeType {}", static_cast<int>(nodeType));
  }

  // 只在本机租约通过检查后执行查询，闭包借用本次操作和服务状态。
  auto handler = [&]() -> CoTryTask<GetConfigRsp> {
    // 原子取得只读快照，即使 SetConfig 发布了新副本，本次两步读取仍看到相同版本。
    auto dataPtr = state.loadData();
    // 类型缺失或版本表为空时报参数错误，请求高于最新版本时报 kInvalidConfigVersion。
    CO_RETURN_ON_ERROR(dataPtr->checkConfigVersion(*this, nodeType, version));
    // 取反后传入 latest，非精确模式只给出比请求更新的最新版，精确模式只查指定键。
    auto configInfo = dataPtr->getConfig(nodeType, version, !req.exactVersion);
    // 将可选配置交给客户端，版本未变或精确查询未命中都可成功返回空值。
    co_return GetConfigRsp::create(std::move(configInfo));
  };
  // 等待主节点检查与查询结束，无可信本机主租约时向调用者返回 kNotPrimary。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
