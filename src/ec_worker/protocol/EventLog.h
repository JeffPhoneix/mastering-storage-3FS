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
// 工作节点在调用批量接口前逐对象记录尝试，客户端在一次调用内重试不会再次触发这里的埋点。
enum class EventType {
  // EcTask 在构造 EncodeIO 前记录，扫描器等任务结束后按退出回调写回的成败推进链上的时间戳。
  Encode,
  // 协调器构造每项重建请求后记录，整条 CR 链各页各批均通过检查后才从待重建列表移除该链。
  Reconstruct,
  // scanGc 将已过等待期且通过链可用性检查的对象加入批次时记录，回收失败留下的标记可在后续扫描中再次入选。
  GC,
};

// StructuredTraceLog::append 补入主机名和自纪元起的秒数，日志关闭或取不到写入器时直接返回，业务仍继续。
struct EcWorkerEventTrace {
  // 三条路径都从本机 appInfo 取 EC 工作节点号，重建时的备用存储节点另记在重同步状态中。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId{});
  // 三个写入点都显式指定操作类型，事件中没有批次或单项的执行结果。
  SERDE_STRUCT_FIELD(eventType, EventType::Encode);
  // 三类事件都记源 CR 链号，重建时这里指枚举元数据的链，缺片所在的 EC 链和接收写入的备用链均未记录。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{});
  // 编码取任务的 chunkId，重建和回收取列表项的 blobId，同一对象的不同版本无法仅靠这两个标识区分。
  SERDE_STRUCT_FIELD(blobId, storage::ChunkId{});
};
}  // namespace hf3fs::ec_worker::server