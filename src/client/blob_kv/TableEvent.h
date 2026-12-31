#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/KeyStore.h"
#include "common/utils/UuidV7.h"

namespace hf3fs::blob_kv {

// 事件类型以单字节写入目录，编码校验与查询展示共用下方名称映射。
enum class TableEventKind : uint8_t {
  // 表名记录创建成功后追加建表事件。
  kCreate = 1,
  // 记录单值长度上限提高，明细保留变更参数。
  kIncreaseMaxValueSize = 2,
  // 活跃表进入归档状态。
  kArchive = 3,
  // 归档表恢复为活跃状态。
  kUnarchive = 4,
  // 记录逻辑删除及保留期，数据清理另行执行。
  kDelete = 5,
  // 只要仍是删除态，即使保留期已过也能撤销删除并恢复为活跃态。
  kUndelete = 6,
  // 保留期届满后写入不可撤销的清理标记，此时物理数据可能尚未删除。
  kMarkPurged = 7,
  // 移除表名后尝试追加，随后按旧表 UUID 清理辅助记录时保留事件历史。
  kRemove = 8,
  // 记录 MetaChunk 内联阈值的调整。
  kSetMaxInlineMetaChunkSize = 9,
  // 记录允许的最大键长增加。
  kIncreaseMaxKeyLen = 10,
};

// 为审计输出提供稳定文本，同时供编码器识别未知枚举值。
constexpr std::string_view tableEventKindName(TableEventKind kind) noexcept {
  // 按持久化的事件类型选择名称，表生命周期与参数变更分别命名。
  switch (kind) {
    case TableEventKind::kCreate:
      return "create";
    case TableEventKind::kIncreaseMaxValueSize:
      return "increase_max_value_size";
    case TableEventKind::kArchive:
      return "archive";
    case TableEventKind::kUnarchive:
      return "unarchive";
    case TableEventKind::kDelete:
      return "delete";
    case TableEventKind::kUndelete:
      return "undelete";
    case TableEventKind::kMarkPurged:
      return "mark_purged";
    case TableEventKind::kRemove:
      return "remove";
    case TableEventKind::kSetMaxInlineMetaChunkSize:
      return "set_max_inline_meta_chunk_size";
    case TableEventKind::kIncreaseMaxKeyLen:
      return "increase_max_key_len";
  }
  // 未识别的类型保留兜底名称，编码校验据此拒收。
  return "unknown";
}

// Append-only Catalog audit record stored under `CatalogKeyKind::TableEvent` (`key = prefix + kind + eventId`, where
// `eventId` is an RFC 9562 UUIDv7). Outlives `TableByName` removal so deleted/purged table history remains queryable.
// 独立于表名索引持久化一次目录变更，重用表名后仍可按 UUID 区分历史。
struct TableEventRecord {
  // 发起审计时的 UTC 微秒数，跨链排序实际使用事件键。
  SERDE_STRUCT_FIELD(timestampUs, uint64_t{});
  // 与键后缀相同的 UUIDv7，查询时交叉核验。
  SERDE_STRUCT_FIELD(eventId, Uuid::zero());
  // 指明本次目录变更，默认建表类型会在追加时由调用方指定。
  SERDE_STRUCT_FIELD(kind, TableEventKind::kCreate);
  // 标识此次变更针对的表实例，不能用同名新表替代。
  SERDE_STRUCT_FIELD(tableId, Uuid::zero());
  // 保存变更当时的表名，读取历史无需重新查目录。
  SERDE_STRUCT_FIELD(tableName, std::string{});
  // 来自实际执行审计写入的用户身份。
  SERDE_STRUCT_FIELD(uid, uint32_t{});
  // 缓存的主机名和进程号用于区分同一用户的不同操作进程。
  SERDE_STRUCT_FIELD(actor, std::string{});   // "<hostname>:<pid>" of the process that performed the change.
  // 持有调用方组装的单行参数，部分状态切换允许留空。
  SERDE_STRUCT_FIELD(detail, std::string{});  // Structured change parameters (e.g. size transition, retention, counts).

 public:
  // Fails with `StatusCode::kInvalidArg` when fields or inline size constraints are violated.
  // 写入前检查字段与序列化后的内联上限，非法输入返回参数错误。
  Result<std::string> encode() const;
  // Fails with `StatusCode::kDataCorruption` when `bytes` cannot be decoded into a valid event record.
  // 读取时对正文执行同等校验，坏记录由列表调用方逐条跳过。
  static Result<TableEventRecord> decode(std::string_view bytes);
};

// 查询条件在多链归并时应用，表名和表标识同时给出时必须都匹配。
struct TableEventFilter {
  // 借用查询方的表名直到列表协程结束，空串表示不限表名。
  std::string_view tableName;
  // 未提供时跨表实例匹配，显式传入全零 UUID 会被拒绝。
  std::optional<Uuid> tableId;
  // 限制最终匹配的事件数，零表示取尽所有匹配项。
  uint32_t limit;        // Maximum events returned; 0 returns all matching events.
  // 每批最多为多少条链补页，零会使归并无法推进。
  uint32_t concurrency;  // Maximum SSD key chains listed concurrently; must be > 0.
};

// 借助目录共用的 SSD 键存储追加审计并跨链读取历史。
class TableEventLog {
 public:
  // 构造时记录本进程身份，调用方需保证键存储在操作期间有效。
  explicit TableEventLog(KeyStore &store);

  // 限制操作来源和明细为单行，避免破坏按制表符分列的输出。
  static constexpr bool isSingleLineText(std::string_view text) noexcept {
    // 显式给出四字节长度，确保开头的空字符也参与查找。
    return text.find_first_of(std::string_view("\0\t\r\n", 4)) == std::string_view::npos;
  }
  // Fails with `StatusCode::kInvalidArg` when `!UuidV7::isValid(eventId)`.
  // 将合法 UUIDv7 拼到目录事件前缀后，得到独立的事件键。
  static Result<ChunkId> makeKey(Uuid eventId);
  // Fails with `StatusCode::kInvalidArg` when `key` is not a valid 18-byte `TableEvent` UUIDv7 key.
  // 从固定长度的事件键恢复标识，供读取时比对正文。
  static Result<Uuid> parseKey(const ChunkId &key);
  // 返回所有表事件共享的半开键区间。
  static std::pair<ChunkId, ChunkId> keyRange();

  // Best-effort audit write after the primary Catalog change commits: skipped when `deadline` has already expired,
  // otherwise bounded by `min(deadline.remaining(), 3s)` and WARN-only on error so event logging never fails a
  // committed change or exceeds the caller's deadline.
  // 目录变更成功后等待追加，跳过或写失败都不回滚变更，不能用缺少事件推断操作失败。
  CoTask<void> append(TableEventKind kind,
                      Uuid tableId,
                      std::string_view tableName,
                      const flat::UserInfo &user,
                      std::string detail,
                      Deadline deadline);

  // Lists Catalog table events across all key chains in descending `eventId` (UUIDv7) order (newest first).
  // 按事件键降序返回匹配项，跨进程的 UUIDv7 顺序不保证与目录提交顺序一致。
  CoTryTask<std::vector<TableEventRecord>> list(const TableEventFilter &filter,
                                                const flat::UserInfo &user,
                                                Deadline deadline) const;

 private:
  // 获取可写入单行记录的进程标识，主机名不可用时使用占位名。
  static std::string detectCallerHostPid();

  // 借用目录的键存储，追加和读取都走目录路由。
  KeyStore &store_;
  // 构造时生成一次，后续每条事件复制同一来源文本。
  std::string callerHostPid_;  // "<hostname>:<pid>" captured once at construction for `TableEventRecord::actor`.
  // 生成器在本实例内原子分配时间刻度，不协调其他写入进程。
  UuidV7Generator idGen_;
};

}  // namespace hf3fs::blob_kv
