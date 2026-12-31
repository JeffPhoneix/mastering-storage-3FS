#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 管理员可按通用标识替换、合并或移除标签。
struct SetUniversalTagsOperation : core::ServiceOperationWithMetric<"MgmtdService", "SetUniversalTags", "op"> {
  // 请求中的模式决定标签向量表示完整集合、增量还是待删除的键。
  SetUniversalTagsReq req;

  // 将请求移入操作对象，让写锁等待和事务重试共用同一组输入。
  explicit SetUniversalTagsOperation(SetUniversalTagsReq r)
      : req(std::move(r)) {}

  // 操作摘要用通用标识定位被修改的标签集合。
  String toStringImpl() const final { return fmt::format("SetUniversalTags {}", req.universalId); }

  // 成功时返回更新后的完整标签列表，内容未变也返回当前集合。
  CoTryTask<SetUniversalTagsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
