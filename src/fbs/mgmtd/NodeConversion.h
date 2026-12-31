#pragma once

#include "NodeInfo.h"
#include "PersistentNodeInfo.h"

namespace hf3fs::flat {
// 从节点表恢复身份、地址和标签，初始状态只有禁用和等待心跳两种，配置版本从零开始。
NodeInfo toNode(const PersistentNodeInfo &pn);
// 提取节点表需要保存的字段，调用者可先比较结果再决定是否写入事务。
PersistentNodeInfo toPersistentNode(const NodeInfo &node);
}  // namespace hf3fs::flat
