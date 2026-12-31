#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 对单个成员执行整组替换、按键更新或删除标签。
struct SetNodeTagsOperation : core::ServiceOperationWithMetric<"MgmtdService", "SetNodeTags", "op"> {
  // 请求中的模式决定如何把标签列表与已有标签合并。
  SetNodeTagsReq req;

  // 接管包含标签字符串的请求，合并时可直接引用其中的键值。
  explicit SetNodeTagsOperation(SetNodeTagsReq r)
      : req(std::move(r)) {}

  // 以目标节点号关联标签变更前后的日志。
  String toStringImpl() const final { return fmt::format("SetNodeTags {}", req.nodeId); }

  // 返回合并后的节点资料，整组替换时漏掉原有禁用键也会解除禁用。
  CoTryTask<SetNodeTagsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
