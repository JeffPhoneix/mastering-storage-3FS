#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/UtcTimeSerde.h"

namespace hf3fs::flat {
// 每个节点包装类最多保留一百条显式登记的状态，心跳超时检查直接改节点状态，不追加记录。
struct NodeStatusChange : public serde::SerdeHelper<NodeStatusChange> {
  // 记录此次登记的状态，默认下界对应心跳已连接，实际写入时由调用者指定。
  SERDE_STRUCT_FIELD(status, NodeStatus(NodeStatus::MIN));
  // 调用方传入的 UTC 时刻，装载时临时登记的初始记录不会随节点基础字段复制到重建后的路由表。
  SERDE_STRUCT_FIELD(time, UtcTime{});
};
}  // namespace hf3fs::flat
