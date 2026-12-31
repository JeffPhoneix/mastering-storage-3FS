#pragma once

#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/Deadline.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/core/user/User.h"

namespace hf3fs::blob_kv {

// 前台仲裁借用已有键存储，接口只需知道其类型。
class KeyStore;
// 捕获旧引用时按表配置校验外置数据的分段范围。
class TableConfig;

// How arbitration settled one write. Every outcome is certain; an uncertain write is an error, which may have
// committed. Skips and rejections write nothing: earlier attempts only failed their conditions, so no KeyRecord
// references the value now or later (nothing committed, or a commit replaced before its retry could recognize it).
// 此枚举只表示确定的仲裁结论，外层 Result 报错时写入组将该键的发布状态保留为未知。
enum class LWWOutcome : uint8_t {
  // 创建时该块不存在，删除缺失键也会在空位写入墓碑。
  kFreshWrite,
  // 替换了有效值，删除接口仅在此结论下报告找到原键。
  kOverwrittenValue,
  // 替换的是墓碑，可能恢复为值，也可能只推进删除时间。
  kOverwrittenTombstone,
  // 允许覆盖时遇到同一时刻或更晚的值，PUT 返回成功，分配结算按未发布处理。
  kSkippedValue,
  // 已有墓碑至少同样新，本次删除无需重复发布。
  kSkippedTombstone,
  // 仅允许新增时只要存在有效值就拒绝，与时间先后无关。
  kRejectedExists,       // Put-if-absent found a live value.
  // 写值未能越过墓碑的时间，不能让旧值复活。
  kRejectedByTombstone,  // A put lost to a tombstone.
  // 删除时间未超过已有值的时间，保留该值并拒绝删除。
  kRejectedByValue,      // A delete lost to a value.
};

// Equal timestamps preserve the existing record.
// Upserts losing to a value and deletes losing to a tombstone are skipped; puts
// losing to a tombstone and deletes losing to a value are rejected. Put-if-absent
// rejects any live value, but can replace an older tombstone.
// 同批条目共用一种策略，时间相等时保留现有记录。
enum class LWWWritePolicy : uint8_t {
  // 仅新增允许越过更早的墓碑，禁止覆盖有效值。
  kPutIfAbsent,
  // 允许用严格更新的值替换已有值或墓碑。
  kUpsert,
  // 发布删除标记前先读旧记录，以便区分是否删到了有效值。
  kDelete,
};

// 将 PUT 接口的覆盖开关转换成整批使用的仲裁策略。
inline constexpr LWWWritePolicy putLWWPolicy(bool overwrite) {
  // 开启覆盖仍要比较业务时间，关闭时额外检查有效值是否存在。
  return overwrite ? LWWWritePolicy::kUpsert : LWWWritePolicy::kPutIfAbsent;
}

// 批量写和流式提交用此结论填写分配记录的发布位，不能用 lwwStatus 成功代替。
inline constexpr bool lwwWroteRecord(LWWOutcome outcome) {
  // 新建和两种替换都确认写入了本次记录。
  return outcome == LWWOutcome::kFreshWrite || outcome == LWWOutcome::kOverwrittenValue ||
         outcome == LWWOutcome::kOverwrittenTombstone;
}

// The caller's result: a rejection fails with kChunkAlreadyExists or kStaleVersion; writes and skips succeed.
// 仅转换确定结论，存储或解码错误由调用方直接传递。
Status lwwStatus(LWWOutcome outcome);

// 单次发布的输入在所有冲突重试中保持不变。
struct LWWWriteEntry {
  // 表和用户键编码出的元数据块标识，读旧值和条件写共用。
  ChunkId chunkId;
  // 调用方持有完整记录字节，须覆盖协程等待和重试期间。
  std::span<const uint8_t> data;  // serialized KeyRecord; owned by the caller
  // 微秒时间须与序列化记录一致，重试不以当前时间改写它。
  uint64_t timestampUs;           // must match KeyRecord.createTimestampUs
};

// Request-local collection appended to after each confirmed successful CAS.
// Pending consumers cannot infer CAS success or guaranteed delivery from it.
// 请求内汇集已确认替换的旧引用，请求收尾时再集中写出。
struct RemoveRefHints {
  // 每条原始提示指向一个旧键及其外置块，后续可以跨键合并。
  std::vector<PendingRecord> records;
};

// Build a hint from the old revision; callers emit it only after confirmed CAS success.
// 旧值无外置分段时返回空，分段校验失败时仍可返回带键和块标识但不含精确区间的提示。
std::optional<PendingRecord> captureRemoveRef(const ChunkId &id, KeyRecord &&previous, const TableConfig &config);

// Packs one request's valid hints (validatePendingRecord) into few Pending records, so consuming them costs per record
// and per chunk, not per key. Hints written under the same chunk chain table share a record, sorted by chunk so a
// chunk's refs land together; each key appears once in a record. Records are filled by a conservative bound of their
// encoding up to kInlineValueMaxSize, so they stay inline in the KeyStore; a single larger hint keeps its own record,
// stored out of line. Hints without refs (old-style checks) stay one record each. A merged record takes the latest
// createTimestampUs.
// 接管已校验的提示，按旧数据链表和编码预算分组并重排引用下标。
std::vector<PendingRecord> mergeRemoveRefHints(std::vector<PendingRecord> hints);

// One best-effort batch at the API tail, sharing the request deadline. Hints are merged (mergeRemoveRefHints); the
// remove_ref metrics count hints, not records.
// 在调用方给定的期限内尝试一批提示写入，失败只计数，不撤销已确认的键更新。
CoTask<void> writeRemoveRefHints(KeyStore &keyStore,
                                 Uuid table,
                                 std::vector<PendingRecord> hints,
                                 const flat::UserInfo &userInfo,
                                 Deadline deadline);

// Foreground publication only: Maintenance must never replay writes through here.
// PUT starts with FailIfExists; DELETE starts with a read. Conflicts are resolved
// by reading the existing timestamp and conditionally replacing that exact etag.
// All retries retain the original timestamp and share the operation deadline.
// 批量 PUT、流式提交和批量删除按输入位置取回结论或错误，只有确认替换后才追加旧引用提示。
CoTask<std::vector<Result<LWWOutcome>>> executeLWWProtocol(KeyStore &keyStore,
                                                           Uuid table,
                                                           const TableConfig &tableConfig,
                                                           std::span<const LWWWriteEntry> entries,
                                                           LWWWritePolicy policy,
                                                           const flat::UserInfo &userInfo,
                                                           Deadline deadline,
                                                           RemoveRefHints &hints);

}  // namespace hf3fs::blob_kv
