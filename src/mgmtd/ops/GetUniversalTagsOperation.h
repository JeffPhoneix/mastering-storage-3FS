#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 按完整通用标识查询标签，例如 FUSE 用主机名获取配置标签。
struct GetUniversalTagsOperation : core::ServiceOperationWithMetric<"MgmtdService", "GetUniversalTags", "op"> {
  // 保存集群和 universalId，查找时不把标识解析成节点号。
  GetUniversalTagsReq req;

  // 将标识字符串随请求移入操作，供主节点检查后使用。
  explicit GetUniversalTagsOperation(GetUniversalTagsReq r)
      : req(std::move(r)) {}

  // 摘要带上查询标识，便于区分不同主机或业务对象。
  String toStringImpl() const final { return fmt::format("GetUniversalTags {}", req.universalId); }

  // 返回该标识下的全部标签，未登记时返回空列表。
  CoTryTask<GetUniversalTagsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
