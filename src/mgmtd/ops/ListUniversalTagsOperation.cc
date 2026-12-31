#include "ListUniversalTagsOperation.h"

#include <algorithm>

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在一份主节点快照上完成通用标签筛选并稳定输出顺序。
CoTryTask<ListUniversalTagsRsp> ListUniversalTagsOperation::handle(MgmtdState &state) {
  // 拒绝其他集群的列举请求，避免暴露本地标识。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 只有主节点检查成功才分配结果并遍历标签表。
  auto handler = [&]() -> CoTryTask<ListUniversalTagsRsp> {
    // 逐项积累命中的标识与标签，未命中时保持空向量。
    std::vector<UniversalTagsEntry> entries;
    // 持有只读快照，避免遍历过程中切换到并发写入的新表。
    auto dataPtr = state.loadData();
    // 清空标签后标识仍在表中，前缀列举能把它与从未登记的标识区分开。
    for (const auto &[universalId, tags] : dataPtr->universalTagsMap) {
      // 前缀作用于标识本身，空前缀对每一项都成立。
      if (universalId.starts_with(req.prefix)) {
        // 将命中项的标识和整组标签复制到独立条目中。
        entries.push_back(UniversalTagsEntry::create(universalId, tags));
      }
    }
    // The map iteration order is unspecified: sort for a stable, user-friendly listing.
    // 只对命中的条目排序，消除底层哈希表遍历顺序的影响。
    std::sort(entries.begin(), entries.end(), [](const auto &a, const auto &b) {
      // 按标识字符串的字典序比较，保留条目内原有的标签顺序。
      return a.universalId < b.universalId;
    });
    // 一次移交全部条目，管理客户端直接取出 entries。
    co_return ListUniversalTagsRsp::create(std::move(entries));
  };
  // 本机无可信主租约时将错误返回客户端，不使用本地旧表作答。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
