#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "client/blob_kv/BlobKVConfig.h"
#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/ChainMapper.h"
#include "client/blob_kv/ChunkPlacement.h"
#include "client/blob_kv/Deadline.h"
#include "client/blob_kv/DispatchResult.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/app/ClientId.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/core/user/User.h"

namespace hf3fs::blob_kv {

// 分组计划由打包层定义，分配阶段只需通过视图回填其中的块标识。
struct WriteGroupPlan;

// 存储操作以链编号定位目标，链表下标仅用于本地映射。
using hf3fs::storage::ChainId;
// 已注册缓冲区的包装对象供底层读写描述符引用。
using hf3fs::storage::client::IOBuffer;
// 复用存储客户端的配置及重试参数。
using hf3fs::storage::client::StorageClient;
// 逻辑块的读写和回收交给支持副本与纠删码的客户端。
using hf3fs::storage::client::blob::StorageClientBlobImpl;

// ============================================================================
// ChunkStore — chunk-level storage operations (HDD cluster).
//
// Handles immutable packed data chunks (whole-Blob write, partial read).
// Physically stored on HDD for high-capacity bulk storage.
// Uses StorageClientBlobImpl for blob-level I/O (handles CR/EC internally).
// BlobIds carry their table identity. Write IDs are constructed here from the
// batch table + UUID; read IDs are validated against the declared table before
// dispatch. Resolves chain routing via the full blobId.
//
// Concurrency: all coroutine methods execute on the caller's Executor
// (typically the folly::Executor passed to Client::start). The underlying
// StorageClientBlobImpl manages its own I/O threads.
// ============================================================================

// 在表命名空间内写入封装好的整块，并按调用方给出的链和范围读取。
class ChunkStore {
 public:
  // 路由同时决定写入链表、映射算法和键的子类型。
  using Route = ChunkStoreRoute;

  // 按值接收路由，配置和管理客户端须在本实例使用期间保持有效。
  ChunkStore(const ClientId &clientId,
             Route route,
             const PlacementConfig &placementConfig,
             const StorageClient::Config &storageConfig,
             hf3fs::client::ICommonMgmtdClient &mgmtdClient);

  // 使用调用方执行器启动底层服务，成功后才能选链和分配块标识。
  Result<Void> start(folly::Executor::KeepAlive<> executor);
  // 调用方先等前台操作结束，stop 只负责先停后台采样，再关闭采样依赖的客户端。
  void stop();

  /// Assigns headroom-weighted chunk UUIDs for `tableId`.
  // 将指定表的候选选择结果直接写入调用方数组，缺少有效采样时可随机分配。
  void allocateChunkUuids(const Uuid &tableId, std::span<Uuid> chunkUuids);

  /// Assigns final chunk UUIDs across `writeGroups` in a single batch (PlacementConfig / ChunkPlacement.h).
  /// Writers call this before writing Pending records and keep those UUIDs on retries.
  // 写 Pending 前调用一次，重试同一计划须复用已登记的 UUID，再次调用会覆盖它们。
  void assignChunkUuids(const Uuid &tableId, std::span<WriteGroupPlan> writeGroups);

  // 返回实例内部的固定路由，引用的有效期受实例限制。
  const Route &route() const noexcept { return route_; }

  /// Maps `(tableId, chunkUuid)` onto `chains` using this store's `subtype` and `ChainMapper` (stack-encoded, zero
  /// heap allocation). Single source of truth shared by write, read, delete, and orphan routing.
  // 调用方须提供目标版本的非空链列表，并保持原始链顺序。
  flat::ChainId chainFor(const Uuid &tableId, const Uuid &chunkUuid, std::span<const flat::ChainId> chains) const {
    // 将表和块按本实例子类型编码，保证候选评估与实际写入使用同一份键内容。
    const auto bytes = encodeChunkStoreBlobIdBytes(route_.subtype, tableId, chunkUuid);
    // hash_v1 还用表 UUID 生成散列种子，对完整键求散列后按该版本的链数取模。
    return chains[chainMapper_->mapBytesToIndex(tableId, std::string_view(bytes.data(), bytes.size()), chains.size())];
  }

  // 把表内块 UUID 扩展成可以直接用于存储请求的键。
  ChunkId makeBlobId(const Uuid &tableId, const Uuid &chunkUuid) const {
    // 补入本实例的子类型，表 UUID 必须非零。
    return makeChunkStoreBlobId(route_.subtype, tableId, chunkUuid);
  }
  // 校验键格式并拆出表和块，调用方仍需比对目标表。
  Result<ParsedChunkStoreBlobId> parseBlobId(const ChunkId &blobId) const {
    // 使用当前路由限定解析允许的命名空间。
    return parseChunkStoreBlobId(route_.subtype, blobId);
  }
  // 返回单表扫描和清理共用的半开区间。
  std::pair<ChunkId, ChunkId> blobIdRange(const Uuid &tableId) const {
    // 让同一表在不同子类型下的扫描范围彼此分离。
    return chunkStoreBlobIdRange(route_.subtype, tableId);
  }

  // ─── Batch operations ───

  // 描述一次整块写入，批次完成后原位返回该块状态。
  struct WriteOp {
    // 来自已定稿的物理块计划，表身份由整批统一提供。
    Uuid chunkUuid;      // ChunkStore combines this with the batch table
    // 持有打包后的注册内存或其子区间，底层从区间起点发送。
    net::RDMABuf buf;    // RDMA buffer (or subrange) containing payload data
    // 从缓冲区起点发送的字节数，批量写和流式写都填封块总长，包含填充和尾目录。
    uint32_t dataLen;    // actual data length within buf
    // 向存储层声明的块大小（字节），由写计划确定，不能用注册缓冲区容量代替。
    uint32_t chunkSize;  // planned sealed Blob length, including padding and Footer
    // 顶层调用成功后逐项检查，初始值不能作为完成信号。
    Status result;       // set after batchWrite completes
  };
  /// Write packed chunks. ChunkStore constructs every blobId from `table` and
  /// WriteOp.chunkUuid, making a cross-table write unrepresentable.
  /// The deadline gates HDD dispatch and caps this Blob Client call's retry policy.
  /// A top-level error means the batch was not dispatched.
  // 期限用于分派前检查和限制下层重试，调用方须保留操作数组和源数据直到协程返回。
  CoTryTask<void> batchWrite(Uuid table, std::span<WriteOp> ops, const flat::UserInfo &userInfo, Deadline deadline);

  // 描述一次逻辑块区间读，也支持只探测已提交块的总长。
  struct ReadOpBuf {
    // 完整数据键必须与批次表和当前子类型匹配。
    ChunkId chunkId;
    // 从逻辑块开头计算的字节偏移，与接收缓冲区偏移无关。
    uint32_t offset;  // offset within the chunk
    // 期望读取的字节数，实际长度不符会被标记为数据损坏。
    uint32_t length;
    // 指向目标子区间首字节，只有零长度探测允许传空指针。
    uint8_t *data;          // points into RDMA buffer sub-region
    // 多项可共用同一缓冲区，但非空接收区间不得重叠，只有零长度且地址为空时才忽略下标。
    size_t ioBufIndex;      // which IOBuffer in the ioBuffers span
    // 由上层按写入时的链表版本解析，分派时直接使用。
    flat::ChainId chainId;  // target chain (caller must resolve before calling)
    // 仅在批次返回 resolved 后检查，单项失败时不能使用该项的接收数据和校验值。
    Status result;
    // 成功时报告整个块的字节数，零长度探测也可取得该值。
    uint32_t blobLength = 0;  // Full committed Blob length, including on successful zero-length reads.
    // 只在成功时有效，覆盖本次读取区间，供上层合并分段校验值。
    uint32_t crc32c = 0;      // Finalized CRC32C of the read bytes when result is OK.
  };

  /// Read partial chunk data using pre-registered RDMA buffers (zero-copy receive).
  /// Every op blobId must belong to `table`; a mismatch is a fatal internal bug.
  /// Each non-empty op's `data` must point within `ioBuffers[op.ioBufIndex]`; zero-length probe reads may pass
  /// `length == 0` and `data == nullptr` without referencing `ioBuffers`.
  /// ChunkStore does not allocate or retain buffers; both spans must remain alive
  /// until the coroutine completes.
  ///
  /// Caller must set ReadOpBuf.chainId before calling (chain resolution is caller's responsibility).
  /// resolved() means every op has a terminal result in ReadOpBuf.result.
  /// notDispatched(error) means no op was submitted and describes why.
  /// Outcome-unknown execution is deliberately not representable by this API.
  // 操作数组和接收区须保留到协程返回，未分派时只读取批次错误，不能沿用各项的初始状态。
  CoTask<DispatchResult> batchReadBuf(Uuid table,
                                      std::span<ReadOpBuf> ops,
                                      std::span<IOBuffer> ioBuffers,
                                      const flat::UserInfo &userInfo,
                                      Deadline deadline);

  /// Count every logical blob in one table on one chain. Used by cleanup
  /// dry-run; pagination and the exact table range stay internal.
  // 按用户身份和统一截止时间逐页计数，任一页失败便不返回部分总数。
  CoTryTask<uint64_t> countTableBlobs(Uuid table,
                                      flat::ChainId chainId,
                                      uint32_t pageSize,
                                      const flat::UserInfo &userInfo,
                                      Deadline deadline);

  // Descending, end-exclusive page within this table's exact blob-id range.
  // An empty end starts from the table's upper bound.
  // 从给定排他上界向小键方向读取一页，续页可使用上一页末键。
  CoTryTask<storage::ListChunksResult> listTableBlobs(Uuid table,
                                                      flat::ChainId chainId,
                                                      const std::optional<ChunkId> &end,
                                                      uint32_t pageSize,
                                                      const flat::UserInfo &userInfo,
                                                      Deadline deadline);

  // 范围清理的单页回执，调用方据此累计数量并决定是否继续。
  struct RemoveResult {
    // 本次实际删除的逻辑块数，空范围可以成功返回零。
    uint32_t numRemoved = 0;
    // 为真且本页确有删除时，清理方在同一链上重新提交完整表范围。
    bool more = false;
  };

  // 精确回收一个已由上层判定可删除的逻辑块。
  struct RemoveOp {
    // 用完整键生成仅覆盖该键的删除区间。
    ChunkId chunkId;
    // 调用方负责给出该块所在链，回收时不按当前版本重算。
    flat::ChainId chainId;
    // 初始成功值仅用于初始化，须先确认整批已分派。
    Status result = Status::OK;
    // 成功时区分实际删除和目标已不存在，失败时回填零。
    uint32_t numRemoved = 0;
  };

  /// Remove only these logical Blobs, preserving the storage CR/EC lifecycle.
  /// Caller must establish no current/future references and reader safety.
  /// Top-level errors mean not dispatched; inspect each op after dispatch.
  // 这里只核对键格式和表归属，调用方须先排除仍有引用或仍可能被读者访问的块。
  CoTryTask<void> batchRemove(Uuid table, std::span<RemoveOp> ops, const flat::UserInfo &userInfo, Deadline deadline);

  /// Remove one page from a table's complete blob-id range on one chain.
  /// Repeated calls with the same table/chain drain the range while `more`.
  // 在指定链上最多删除给定数量的块，失败由调用方决定何时重试。
  CoTryTask<RemoveResult> removeTableBlobs(Uuid table,
                                           flat::ChainId chainId,
                                           uint32_t maxResults,
                                           const flat::UserInfo &userInfo,
                                           Deadline deadline);

  // 读路径借用同一映射器，配合各自的历史链表批量选链。
  const std::shared_ptr<ChainMapper> &chainMapper() const { return chainMapper_; }
  // 暴露启动时缓存的写入链顺序，历史版本可能具有不同的链集合。
  const std::vector<flat::ChainId> &chains() const { return chains_; }
  // 上层通过管理客户端获取新快照或在清理前刷新路由。
  hf3fs::client::ICommonMgmtdClient &mgmtdClient() const { return mgmtdClient_; }

  // Never resolves version 0 to "latest". Returns a nonempty table borrowed from routing, or nullptr.
  // 仅借出指定非零版本的非空链表，使用期间须持有所在路由快照。
  static const flat::ChainTable *findHistoricalChainTable(const flat::RoutingInfo *routing,
                                                          flat::ChainTableId tableId,
                                                          flat::ChainTableVersion version);
  // Every chain of every version of the table's HDD chain table, sorted, each once: where the table's Blobs can be,
  // since a Blob stays on the chain of the version it was written with and mgmtd never removes a version. Versions
  // share chains, and listing a chain returns the table's Blobs of every version on it, so each chain appears once.
  // HDD inventory scans these, in this order.
  // 从给定快照汇总该链表所有历史版本，按链编号排序去重供盘点使用。
  static Result<std::vector<flat::ChainId>> allVersionChains(const flat::RoutingInfo *routing,
                                                             flat::ChainTableId tableId);
  // The same from the current routing. A version added later brings new chains.
  // 现场获取管理客户端快照，使后续盘点可包含启动后新增的链。
  Result<std::vector<flat::ChainId>> allVersionChains(flat::ChainTableId tableId) const;

  // Test-only page boundary hook. Set/reset only when no countTableBlobs call is running.
  void TEST_setAfterCountPage(std::function<void()> hook) { testAfterCountPage_ = std::move(hook); }

  // Test-only logical read observer. Set/reset only while no reads are running.
  void TEST_setBeforeBatchRead(std::function<void(std::span<const ReadOpBuf>)> hook) {
    testBeforeBatchRead_ = std::move(hook);
  }
  // Test-only completion hook, including per-op failure injection. Set/reset while idle.
  void TEST_setAfterBatchRemove(std::function<void(std::span<RemoveOp>)> hook) {
    testAfterBatchRemove_ = std::move(hook);
  }
  // Test-only access to the placement component for deterministic refresh tests.
  ChunkPlacer *TEST_chunkPlacer() { return chunkPlacer_.get(); }

 private:
  // 读取和枚举使用按剩余时间裁剪的读选项。
  using ReadOptions = hf3fs::storage::client::ReadOptions;
  // 写入和两类删除共用写重试配置。
  using WriteOptions = hf3fs::storage::client::WriteOptions;

  // 按值保存固定路由，管理服务刷新不会替换实例的写入版本。
  const Route route_;
  // 借用放置配置，供分配器选择随机或按剩余空间选块。
  const PlacementConfig &placementConfig_;
  // 保留存储配置引用，每次分派从中复制重试参数。
  const StorageClient::Config &storageConfig_;
  // 借用管理客户端，获取链表快照并支持后台空间采样。
  hf3fs::client::ICommonMgmtdClient &mgmtdClient_;
  // 独占逻辑块客户端，同时供前台请求和放置采样使用。
  std::unique_ptr<StorageClientBlobImpl> blobClient_;

  // Resolved once at start() — hot path skips routing lookup entirely.
  // 启动时创建，与放置器共享同一种键映射算法。
  std::shared_ptr<ChainMapper> chainMapper_;
  // 复制链表原有顺序，避免写路径长期借用路由快照。
  std::vector<flat::ChainId> chains_;  // cached from getChainTable(id, ver)
  // 成功解析链表后才创建，停止时须先结束它发起的空间查询。
  std::unique_ptr<ChunkPlacer> chunkPlacer_;
  std::function<void()> testAfterCountPage_;
  std::function<void(std::span<const ReadOpBuf>)> testBeforeBatchRead_;
  std::function<void(std::span<RemoveOp>)> testAfterBatchRemove_;
};

}  // namespace hf3fs::blob_kv
