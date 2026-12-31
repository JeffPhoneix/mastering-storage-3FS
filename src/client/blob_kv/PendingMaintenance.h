#pragma once

#include <folly/container/F14Set.h>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/ChunkBufAllocator.h"
#include "client/blob_kv/ChunkFooter.h"
#include "client/blob_kv/ChunkStore.h"
#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/KeyStore.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"

namespace hf3fs::blob_kv::maintenance {

// Read-only Pending discovery and Chunk inspection. Reclamation lives in CandidateMaintenance.

/// A scanned PENDING record with its parsed content.
// 候选维护用这组信息关联任务内容、年龄判断和完成后的条件删除。
struct PendingItem {
  // 原始 SSD 键用于定位待确认的任务，区别于正文引用的 HDD 块。
  ChunkId pendingChunkId;  // SSD key (0x21 + table UUID + task UUID)
  // 持有已验证的分配或移除引用记录，供后续按块归组。
  PendingRecord record;    // deserialized PendingRecord
  // 与正文来自同次读取，确认任务时作为条件，防止误删替换版本。
  ETag etag;               // From the listing or read that returned the body; acknowledges only this Pending revision.
  // When storage last wrote the record, by the storage clock (zero if unknown: an unclosed Allocation is then never
  // settled). An unclosed Allocation is written once.
  // 即使补读了正文也沿用列表时间，结算未闭合分配时它和创建时间都须满足等待期。
  UtcTime storedAt{};
};

// 同时报告发现量、跳过原因和可消费记录，便于区分空页与部分失败。
struct PendingScanResult {
  // 以列表返回的键数为准，包含随后消失或无法解析的项。
  size_t numDiscovered = 0;  // PendingChunk IDs returned by listChunks
  // 补读未找到不计入故障，其他单项读取错误在此累计。
  size_t numReadFailed = 0;  // dispatched SSD reads that failed per item
  // 正文、键、所属表或确认标签不合要求时计一次。
  size_t numInvalid = 0;     // values that could not be deserialized or whose IDs were invalid
  // 只保存可交给候选维护的记录，顺序沿用本页列表。
  std::vector<PendingItem> items;
};

/// Cursor is bound to the same table and KeyStore chain ordering for its lifetime.
/// Listing is descending; end is exclusive. Restart at {} for periodic coverage.
// 降序扫描依赖固定链顺序，换表或重新开始一轮时需重建游标。
struct PendingScanCursor {
  // 零从首链开始，等于链数时已遍历全部链。
  size_t chainIndex = 0;
  // 空值从本链范围顶端开始，非空时排除上一页末键。
  std::optional<ChunkId> end;
};

// 将本页观察和建议的下一位置一起交给调用方，扫描本身不确认任务。
struct PendingScanPage {
  // 有效项为空也可能已扫描过失效或损坏记录。
  PendingScanResult records;
  // collectPending 在批量确认成功返回后推进游标，单项冲突留到下一轮重扫。
  PendingScanCursor next;
  // 仅当所有链耗尽时置位，单链结束可通过下一链下标判断。
  bool done = false;
};

/// Read at most pageSize IDs from one SSD chain and return validated records
/// with their read ETags. Errors do not advance the supplied cursor.
/// Per-item read/decode errors are counted and omitted, not interpreted as absent;
/// advancing past them requires another pass to retry them. No snapshot guarantee.
// 每次只列一条链，整页失败可用原游标重读，采纳 next 后本轮就越过了失败单项。
CoTryTask<PendingScanPage> scanPendingPage(KeyStore &keyStore,
                                           Uuid table,
                                           const PendingScanCursor &cursor,
                                           uint32_t pageSize,
                                           const flat::UserInfo &userInfo,
                                           Deadline deadline);

/// Convenience collector over scanPendingPage. Materializes the whole scan.
/// List or batch-read failure returns an error; per-item errors remain counted.
// 从首链开始在同一期限内收集全部页，单项失败只汇入计数。
CoTryTask<PendingScanResult> scanAllPending(KeyStore &keyStore,
                                            Uuid table,
                                            uint32_t pageSize,
                                            const flat::UserInfo &userInfo,
                                            Deadline deadline);

/// Result of reading a chunk's footer from HDD.
// 每个 HDD 读取槽独立记录存在性、目录解析和错误，不能只检查存在标志。
struct ReadFooterResult {
  // 成功读到块即置位，后续长度或解析校验仍可能失败。
  bool exists = false;             // HDD chunk exists
  // 标明失败发生在尾部反序列化阶段，便于区分布局不符与读错。
  bool footerParseFailed = false;  // Whether footer parsing failed, maybe from higher version.
  // 持有解析后的目录，借用其键的调用者须保留此对象。
  ChunkFooter footer;              // deserialized footer (when exists=true and parse succeeded)
  // 保存单项读取或校验故障，明确未找到时保持成功状态。
  Status status = Status::OK;      // error details (read error, or footer parse error when exists=true)
  // 由存储返回的提交字节数决定尾部位置，包含填充与目录。
  uint32_t blobLength = 0;         // Storage-confirmed full length; never the table's maximum.

  // 仅当没有块且没有读取错误时，才允许上层按缺失分支收尾。
  bool isMissing() const { return !exists && status.isOK(); }
};

// 从校验后的尾部提取所有者键及按物理偏移排列的成员边界。
struct FooterDirectory {
  // 键视图借用读取结果内的字符串，销毁读取结果前必须完成查找。
  folly::F14FastSet<std::string_view> keys;  // Borrow the Footer.
  // 从字节零开始连续的 N 个成员用 N+1 个边界表示，末成员之后的填充不影响连续性。
  std::vector<Varint64> offsets;             // N+1 boundaries; empty for non-contiguous payloads.
};

// 校验表归属、键唯一性及各段范围，缺块和损坏分别返回不同错误。
Result<FooterDirectory> footerDirectory(const ReadFooterResult &read, Uuid table);

// Optional layout hints; zero means unknown, not an empty Blob or Footer.
// {0, 0}: query the Blob length, then read its tail using the Footer budget.
// {C, 0}: Blob length C is known (e.g. HDD listing); read its tail using the Footer budget.
// {C, F}: both lengths are known (e.g. Allocation); read exactly [C-F, C).
// All reads verify storage's returned Blob length; bad hints fall back to discovery.
// 调用方可提供列表或分配记录中的布局以减少探测，最终仍以实际读取校验。
struct FooterReadLayout {
  // 完整提交长度以字节计，零或越界时先探测并舍弃目录长度提示。
  uint32_t blobLength = 0;    // Full committed Blob length, including padding and Footer.
  // 零表示按预算取尾部，非零表示精确的目录编码字节数。
  uint32_t footerLength = 0;  // Exact Footer size, not footer_reserved.

  // 判断提示是否足以直接定位尾读，失败时改走长度探测。
  bool valid(uint32_t maxChunkSize, uint32_t footerBudget) const {
    // 块须能容纳固定尾标之外的内容且不超过表上限。
    return blobLength > ChunkFooter::TRAILER_SIZE && blobLength <= maxChunkSize &&
           // 未知目录大小可用预算替代，已知大小则须满足下列边界。
           (footerLength == 0 ||
            // 目录至少容纳固定尾标，在预算内并给数据留出空间。
            (footerLength >= ChunkFooter::TRAILER_SIZE && footerLength <= footerBudget && footerLength < blobLength));
  }
};

/// Batch-read TailRecord footers. chunkSize is the table maximum, not each Blob's length.
/// Empty layouts or invalid hints probe storage first; known lengths avoid the probe.
/// With no exact Footer size, read min(actualLength, footerReserved) bytes at the actual tail.
/// The caller owns the registered-buffer pool; footer reads are packed into its
/// buffers and dispatched in bounded rounds through ChunkStore::batchReadBuf.
/// Simultaneously determines existence: read success = exists, kChunkNotFound = missing,
/// any other error = exists=false with status carrying the error (caller must
/// NOT treat that as missing).
// 按下标配对块、链和可选布局，在调用方缓冲池与期限内返回逐项读取结果。
CoTryTask<std::vector<ReadFooterResult>> batchReadFooters(ChunkStore &chunkStore,
                                                          ChunkBufAllocator &bufferAllocator,
                                                          Uuid table,
                                                          std::span<const ChunkId> chunkIds,
                                                          std::span<const flat::ChainId> chainIds,
                                                          std::span<const FooterReadLayout> layouts,
                                                          uint32_t chunkSize,
                                                          uint32_t footerReserved,
                                                          const flat::UserInfo &userInfo,
                                                          Deadline deadline);

// 引用判断与读取状态分开，发现引用后即使校验失败也保留这一证据。
enum class ReferenceState {
  // 尚无引用命中且未完成可靠的全量核查。
  kUnknown,
  // 至少一条当前键记录仍指向目标 UUID。
  kReferenced,
  // 有效目录的所有成员和提示键均检查成功且没有命中。
  kUnreferenced,
};

// 以历史链表定位目标块，结合调用方提示和尾部目录核查当前引用。
struct ChunkInspectionRequest {
  // 目标块 UUID 同时用于生成 Blob 键和匹配当前位置记录。
  Uuid uuid;
  // 必须与当前表配置的 HDD 链表编号一致。
  flat::ChainTableId tableId;
  // 用写入时的链表版本恢复映射，不能直接套用最新版本。
  flat::ChainTableVersion version;
  // 借用维护提示中的键直到协程结束，整批读取时跨请求去重。
  std::vector<std::string_view> keys;  // Borrow owner hints until inspection completes.
  // 默认先查提示键，候选维护显式选择检查全部键。
  PendingCheckMode checkMode = PendingCheckMode::kHintKeysFirst;
  // 可选的提交长度和目录大小，缺省时先探测存储。
  FooterReadLayout layout{};
  // Treat every Footer key as a hint, so unreferencedHintEntries covers all members: settling an unclosed group.
  // 结算未闭合分配时允许把全部目录成员纳入待排除引用的位图。
  bool hintAllFooterKeys = false;
};

// 解析成功后保留逻辑块键和实际访问链，供调用方与候选记录复核。
struct ChunkAddress {
  // 带表前缀的 Blob 键，历史路由和当前引用都用它映射。
  ChunkId id;
  // 由请求版本选出的链，路由失败时不会构造此地址。
  flat::ChainId chainId;  // Resolved before inspection; route failures return an error instead.
};

// 按块汇总键级证据，完整用量和可退役成员各有独立的可用条件。
struct ReferenceInspection {
  // 默认未知，只有拿到正向引用或完成全量排查才改变。
  ReferenceState state = ReferenceState::kUnknown;
  // Distinct hint/Footer keys checked, including missing keys and failed reads.
  // 统计去重后的检查集合，缺键及读取失败也占一个位置。
  size_t numKeysChecked = 0;
  // Keys whose records reference this Chunk UUID, even if route/range validation fails.
  // 同一键即使多次命中也只计一次，路由不符仍保留命中事实。
  size_t numKeysReferencingChunk = 0;
  // nullopt: HintKeysFirst stopped at a positive hint, the Blob/Footer is unavailable,
  // or a key read/validation failed. kReferenced with OK status alone does not imply complete usage.
  // Present only after all Footer owners and hint keys were checked successfully.
  // A value of zero means a complete check observed no live payload, not "unknown".
  // 完整核查后才给出存活字节数，明确的零与无法确定要区分。
  std::optional<uint64_t> liveBytes;
  // Bitmap: one bit per Footer member in footerOffsets order, packed into uint64_t words.
  // A set bit means this member belongs to request.keys (any key with hintAllFooterKeys) and was observed
  // unreferenced.
  // Other Footer members stay unset, even if unreferenced.
  // Usable only with a complete observation and a contiguous layout.
  // 先按物理顺序置提示位，检查出错时可能仍有初值，须确认状态成功、用量已知且位图非空才能合并。
  std::vector<uint64_t> unreferencedHintEntries;
};

// 汇合历史定位、物理目录与当前引用，调用方再决定是否更新候选记录。
struct ChunkInspection {
  // 已解析的块地址可用于核对维护提示中的原链。
  ChunkAddress chunk;
  // 引用数可在错误时保留，使用量则要求完整检查。
  ReferenceInspection references;
  // Present after a valid Footer was read. An empty vector means non-contiguous payload.
  // 未取得目录时无值，有目录但不连续时为有值的空数组。
  std::optional<std::vector<Varint64>> footerOffsets;
  // 目录有效时保存块和目录的实际字节数，单键检查失败仍保留，整批读取失败则不返回此对象。
  FooterReadLayout layout;  // Confirmed by a valid Footer, independently of subsequent key-check results.
  // Definite NOT_FOUND, not an IO error. A stale Pending hint may legitimately outlive its Chunk.
  // 仅存储明确报告块不存在时置位，读取故障不等价于缺失。
  bool hddMissing = false;
  // A current KeyRecord references this missing Chunk on the same resolved chain: suspected data loss,
  // not ordinary hint residue. Recheck to confirm because KeyRecord and HDD reads are not a snapshot.
  // 同链引用与缺块同时出现时提示疑似丢失，分次读取仍需复核。
  bool referencedDataMissing = false;
  // 记录检查中的异常，消费者不能仅凭引用状态推断检查成功。
  Status status = Status::OK;  // Errors retain positive-reference evidence but invalidate usage.

  // 状态成功且结论明确即可成立，提示键命中仍未必有完整用量。
  bool resolved() const { return status.isOK() && references.state != ReferenceState::kUnknown; }
};

// Read-only. Full usage requires a valid Footer and successful checks of all owners and hints.
// HintKeysFirst may protect a Chunk early, but cannot establish complete usage or physical integrity.
// Historical versions may differ if they resolve to the same chain. Errors retain positive references.
// 在同一份路由视图下只读核查单块，外层错误与块内检查状态需分别判断。
CoTryTask<ChunkInspection> inspectChunk(KeyStore &keyStore,
                                        ChunkStore &chunkStore,
                                        ChunkBufAllocator &bufferAllocator,
                                        Uuid table,
                                        const ChunkInspectionRequest &request,
                                        const TableConfig &config,
                                        const flat::UserInfo &userInfo,
                                        Deadline deadline);

}  // namespace hf3fs::blob_kv::maintenance
