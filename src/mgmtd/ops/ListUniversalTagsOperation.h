#pragma once

#include "core/utils/ServiceOperation.h"
#include "fbs/mgmtd/Rpc.h"
#include "mgmtd/service/MgmtdState.h"

namespace hf3fs::mgmtd {
// 为管理端按标识前缀列出通用标签，结果按标识升序排列。
struct ListUniversalTagsOperation : core::ServiceOperationWithMetric<"MgmtdService", "ListUniversalTags", "op"> {
  // 请求保存筛选前缀，空字符串表示列出全部标识。
  ListUniversalTagsReq req;

  // 接管前缀及集群信息，使筛选条件在协程等待期间保持有效。
  explicit ListUniversalTagsOperation(ListUniversalTagsReq r)
      : req(std::move(r)) {}

  // 在操作摘要中保留前缀，便于区分全量与局部查询。
  String toStringImpl() const final { return fmt::format("ListUniversalTags prefix={}", req.prefix); }

  // 返回匹配标识及各自的标签向量，未匹配时列表为空。
  CoTryTask<ListUniversalTagsRsp> handle(MgmtdState &state);
};
}  // namespace hf3fs::mgmtd
