#include "GetUniversalTagsOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 从主节点内存中读取单个标识的标签，无需逐次查询存储。
CoTryTask<GetUniversalTagsRsp> GetUniversalTagsOperation::handle(MgmtdState &state) {
  // 非本集群的请求在访问标签表之前返回错误。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 将查表延后到确认本机为主节点之后。
  auto handler = [&]() -> CoTryTask<GetUniversalTagsRsp> {
    // 以共享指针固定当前数据，写方发布新标签时旧表仍可读。
    auto dataPtr = state.loadData();
    // 通用标签独立于路由中的节点标签，引用只在快照存活期间使用。
    const auto &m = dataPtr->universalTagsMap;
    // 按完整标识精确匹配，前缀筛选由 ListUniversalTags 提供。
    auto it = m.find(req.universalId);
    // 命中时复制标签到响应，使结果脱离快照独立存活。
    if (it != m.end()) co_return GetUniversalTagsRsp::create(it->second);
    // 未登记和已清空都返回空向量，FUSE 启动时仍会用它覆盖 AppInfo 中的标签。
    co_return GetUniversalTagsRsp::create();
  };
  // 等待主节点判定并转交查询结果，非主副本返回 kNotPrimary。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
