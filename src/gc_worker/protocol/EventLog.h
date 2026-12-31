#pragma once

#include <cstdint>

#include "common/serde/Serde.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"

namespace hf3fs::gc_worker::server {

// 结构化日志用事件类型区分 GC 动作，目前只记录成功的条件删除。
enum class GcEventType {
  // EC 删除可留下 GcChunk 供后续清理，此事件不保证所有分片都已回收。
  GC_DELETE,
};

// flushEvictBatch 逐项检查删除结果后回调工作节点写日志，日志关闭时跳过追加，不影响删除结果。
struct GcWorkerEventTrace {
  // 来自扫描上下文中的 GC 工作节点号，用于追溯发起删除的工作节点。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId{});
  // 成功分支显式填入删除事件，失败项仅累计到链的 skippedBlobs 并记录错误。
  SERDE_STRUCT_FIELD(eventType, GcEventType::GC_DELETE);
  // 标识当前处理的 CR 链，同一批按物理表拆分的删除仍归属该链。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{});
  // 将物理表名与对象键拼成物理键后转换为块号，与条件删除定位元数据的方式一致。
  SERDE_STRUCT_FIELD(blobId, storage::ChunkId{});
  // 每个成功对象单独产生一条记录并填一，不能把整批数量或 EC 分片数填到这里。
  SERDE_STRUCT_FIELD(numDeleted, uint32_t{});
};

}  // namespace hf3fs::gc_worker::server
