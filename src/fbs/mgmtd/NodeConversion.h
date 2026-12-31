#pragma once

#include "NodeInfo.h"
#include "PersistentNodeInfo.h"

namespace hf3fs::flat {
// 由节点表记录重建运行时节点，保留禁用标记，其余节点先等待心跳。
NodeInfo toNode(const PersistentNodeInfo &pn);
// 提取节点表需要保存的字段，调用者可先比较结果再决定是否写入事务。
PersistentNodeInfo toPersistentNode(const NodeInfo &node);
}  // namespace hf3fs::flat
