#pragma once

#include <algorithm>
#include <cstdint>
#include <folly/Utility.h>
#include <folly/dynamic.h>
#include <folly/hash/Checksum.h>
#include <folly/json.h>
#include <folly/logging/Logger.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <string_view>
#include <utility>
#include <vector>

#include "common/serde/Serde.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Path.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/NodeInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::ec_worker::server {
// 三个写入点都在调用批量存储接口前记录事件，同一对象重试时可能留下多条记录。
enum class EventType {
  // EcTask 取得 RDMA 缓冲区后记录编码尝试，退出时才通过已设置的完成回调报告成败。
  Encode,
  // 协调器为列出的每个对象构造重建操作后记录，整批及各项结果随后由 batchReconstruct 的调用方检查。
  Reconstruct,
  // scanGc 将满足时间和链可用性条件的对象加入回收批次时记录，此时尚未调用 batchGC。
  GC,
};

// appendTraceLog 将这四个字段交给 StructuredTraceLog，启用记录时由日志层补上主机名和秒级时间戳。
struct EcWorkerEventTrace {
  // 三条路径都从本机 appInfo 取 EC 工作节点号，重建时的备用存储节点另记在重同步状态中。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId{});
  // 默认值为编码，三个写入点都会显式指定操作类型，日志中没有操作结果字段。
  SERDE_STRUCT_FIELD(eventType, EventType::Encode);
  // 编码取任务链，回收取扫描链，重建取当前枚举对象的 CR 链，区别于待恢复的 EC 链。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{});
  // 编码填入任务的 chunkId，重建和回收填入各自列表项的 blobId，可与链号一起定位本次操作的对象。
  SERDE_STRUCT_FIELD(blobId, storage::ChunkId{});
};
}  // namespace hf3fs::ec_worker::server