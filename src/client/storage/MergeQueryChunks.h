#pragma once

#include <queue>

#include "StorageClient.h"

namespace hf3fs::storage::client::detail {

// Each input is sorted by chunk ID. Its position is the user's chain order,
// independent of how requests were batched, scheduled, or retried.
// 调用方确认所有链都查询成功后，从各链有序结果中取全局前 maxCount 项。
inline MergeQueryChunksRsp mergeQueryResults(std::span<ListChunksOp> ops, uint32_t maxCount) {
  // 游标依次记录原始链序号和该链结果内的下标，堆中无需复制块元数据。
  using Cursor = std::pair<size_t, size_t>;
  // 比较时直接借用输入向量，只有尚未移走的元素会参与排序。
  auto greater = [&ops](const Cursor &left, const Cursor &right) {
    // 沿左游标定位候选块号。
    const auto &l = ops[left.first].result.chunkMetaVec[left.second].chunkId;
    // 右游标可以来自另一条链，必须使用它自己的结果下标。
    const auto &r = ops[right.first].result.chunkMetaVec[right.second].chunkId;
    // 小块号优先，同号按用户给出的链顺序输出，保留不同链的同号块。
    return l != r ? l > r : left.first > right.first;
  };
  // 每条未耗尽的链只放一个候选，堆顶就是全局下一项。
  std::priority_queue<Cursor, std::vector<Cursor>, decltype(greater)> heap(greater);
  // 网络客户端按原链拆回各批的有序前缀，按相同次序排在批内上限之外的块也进不了全局前 maxCount 项。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 只为有候选的链建游标，某链未进入批内前缀也会留下空向量。
    if (!ops[i].result.chunkMetaVec.empty()) heap.emplace(i, 0);
  }

  // 独立收集归并结果，未选中的元数据仍留在各自的输入向量里。
  MergeQueryChunksRsp response;
  // 候选耗尽或达到全局上限即停止，上限为零时不会移动任何元素。
  while (!heap.empty() && response.chunks.size() < maxCount) {
    // 先复制堆顶下标，弹出后堆顶引用可能已失效。
    auto [source, index] = heap.top();
    // 在移走元数据前完成堆调整，避免比较已被移动的块号。
    heap.pop();
    // 用原始链序号找回该块所属的操作。
    auto &op = ops[source];
    // 输出保留来源链号，元数据所有权随移动转入响应。
    response.chunks.push_back({op.chainId(), std::move(op.result.chunkMetaVec[index])});
    // 只推进刚输出的那条链，末项之后不再补入候选。
    if (++index < op.result.chunkMetaVec.size()) heap.emplace(source, index);
  }
  // 返回截断后的有序前缀，调用方不能再依赖输入中已移动的元素。
  return response;
}

}  // namespace hf3fs::storage::client::detail
