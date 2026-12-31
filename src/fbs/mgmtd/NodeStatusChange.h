#pragma once

#include "MgmtdTypes.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/UtcTimeSerde.h"

namespace hf3fs::flat {
// 节点包装类用环形缓冲区保留最近一百条状态记录，写满后先淘汰最早一条。
struct NodeStatusChange : public serde::SerdeHelper<NodeStatusChange> {
  // 记录此次登记的状态，默认下界对应心跳已连接，实际写入时由调用者指定。
  SERDE_STRUCT_FIELD(status, NodeStatus(NodeStatus::MIN));
  // 管理端登记该状态的 UTC 时刻，恢复节点时也会记录初始状态。
  SERDE_STRUCT_FIELD(time, UtcTime{});
};
}  // namespace hf3fs::flat
