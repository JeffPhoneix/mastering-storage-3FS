#pragma once

#include <cstdint>

#include "common/serde/Serde.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"

namespace hf3fs::gc_worker::server {

// 结构化日志用事件类型区分 GC 动作，目前只记录成功的条件删除。
enum class GcEventType {
  // EC 元数据删除和 GcChunk 创建一并提交后，即使分片清理未完成，客户端仍可返回成功并触发此事件。
  GC_DELETE,
};

// flushEvictBatch 先累计单项删除成功数再调用日志回调，关闭日志或未取得写入器时跳过追加。
struct GcWorkerEventTrace {
  // 来自扫描上下文中的 GC 工作节点号，用于追溯发起删除的工作节点。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId{});
  // 条件删除返回错误时只增加跳过数和失败指标并记录错误，本批不重试该项，也不发删除事件。
  SERDE_STRUCT_FIELD(eventType, GcEventType::GC_DELETE);
  // 标识当前处理的 CR 链，同一批按物理表拆分的删除仍归属该链。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{});
  // 将物理表名与对象键拼成物理键后转换为块号，与条件删除定位元数据的方式一致。
  SERDE_STRUCT_FIELD(blobId, storage::ChunkId{});
  // 每个成功对象单独回调一次，固定填一，与同批对象数和 EC 分片数无关。
  SERDE_STRUCT_FIELD(numDeleted, uint32_t{});
};

}  // namespace hf3fs::gc_worker::server
