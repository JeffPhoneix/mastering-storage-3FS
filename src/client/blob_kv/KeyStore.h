#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "client/blob_kv/BlobKVConfig.h"
#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/ChainMapper.h"
#include "client/blob_kv/Deadline.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientTxn.h"
#include "common/app/ClientId.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"
#include "fbs/storage/Common.h"

namespace hf3fs::blob_kv {

// 事务客户端提供下方单键更新所需的存储接口。
namespace txn = hf3fs::storage::client::txn;
using hf3fs::storage::ChainId;
using hf3fs::storage::ETag;
using hf3fs::storage::client::StorageClient;

// ============================================================================
// KeyStore — key-level storage operations (SSD cluster).
//
// Handles per-key metadata (MetaChunk) and pending records (GcChunk).
// Physically stored on SSD for low-latency random access.
// Uses StorageClientTxn for transactional metadata writes (small KV ops).
// Resolves chain routing via (chain_table_id, SpookyHash).
//
// Concurrency: all coroutine methods execute on the caller's Executor
// (typically the folly::Executor passed to Client::start). The underlying
// StorageClientTxn manages its own I/O queue and retries.
// ============================================================================

// 用户表的键索引、Pending 和候选记录与表目录共用这套 SSD 接口，目录选链使用固定的表 UUID。
class KeyStore {
 public:
  // 调用方提供键存储专用身份，并让两份配置和管理客户端在使用期间保持有效。
  KeyStore(const ClientId &clientId,
           const TableConfig &tableConfig,
           const StorageClient::Config &storageConfig,
           hf3fs::client::ICommonMgmtdClient &mgmtdClient);

  // 转交调用方提供的执行器并启动存储客户端，固定版本的链表可用后才能按键访问。
  Result<Void> start(folly::Executor::KeepAlive<> executor);
  // 由上层 Client 停止键存储的底层客户端。
  void stop();

  // ─── Batch operations ───

  // 一项对应一条完整记录，调用方保留输入并在批写结束后检查同一项的输出。
  struct WriteOp {
    // ─── Input ───
    // 完整块标识含记录类别和命名空间，参与选链并指定链上的更新目标。
    ChunkId chunkId;
    // 借用序列化字节，底层写操作持有其地址直到批写完成。
    std::span<const uint8_t> data;  // serialized record
    // Write condition, checked atomically with the write:
    //   neither set  → unconditional write (upsert)
    //   failIfExists → create only if the chunk does not exist; otherwise kChunkAlreadyExists
    //   expectedTag  → replace only if the current etag equals it (CAS); otherwise kChunkETagMismatch
    // 非空时要求当前版本匹配，覆盖者通常填入刚读到的版本。
    ETag expectedTag{};
    // 置位时已有块会阻止创建，包括内容为墓碑的元数据块。
    bool failIfExists = false;

    // ─── Output (set by batchWrite) ───
    // OK: the write committed, in this call or in an earlier execution whose response was lost
    // (a storage retry then conflicts with this write's own revision, which KeyStore recognizes).
    // kChunkAlreadyExists / kChunkETagMismatch: the condition failed; resultEtag is the current etag,
    // like std::atomic::compare_exchange writing back the current value. This does not prove the write never
    // committed: a re-executed commit that another writer already replaced fails its condition too.
    // Other errors: the write may or may not have committed.
    // 先检查 batchWrite 的返回值，派发前整批失败时此字段仍可能是初始的 OK。
    Status result = Status::OK;
    // 创建分配记录成功后，closeAllocations 用此标签限定只能补写同一版 Pending。
    ETag resultEtag{};  // on success the etag this write installed; on a condition failure the current etag
  };

  // A conditional write lost to concurrent creation, replacement or removal.
  // 目录和维护路径用此分类判断并发变动，前台覆盖循环另有更窄的重试条件。
  static bool isWriteConflict(const Status &status) {
    // 仅创建遇到已有块，说明空位条件已不成立。
    return status.code() == StorageClientCode::kChunkAlreadyExists ||
           // 版本不同表示不能再依据先前读到的内容替换。
           status.code() == StorageClientCode::kChunkETagMismatch ||
           // 这里只接纳更新专用的缺块码，普通 kChunkNotFound 不在此列。
           status.code() == StorageClientCode::kUpdateChunkNotFound;
  }

  /// Batch write with per-op CAS control.
  ///
  /// Each WriteOp independently specifies its concurrency semantics via expectedTag/failIfExists.
  /// table is the user table UUID or the Catalog's fixed UUID.
  /// On completion, check op.result for success/failure, and op.resultEtag for the chunk's etag.
  /// A top-level error means the batch was not dispatched; dispatched results are per-op.
  // 按表标识选链并以给定用户身份写入，各项独立完成，整批不承诺共同提交。
  CoTryTask<void> batchWrite(Uuid table, std::span<WriteOp> ops, const flat::UserInfo &userInfo, Deadline deadline);

  // 读结果与输入块标识按位置对应，缺块与读取失败由状态码区分。
  struct ReadResult {
    // 成功时接管底层响应字节，解码方式由记录类别决定。
    std::vector<uint8_t> data;
    // 表示存储层读到了块，逻辑删除的墓碑也能被读到。
    bool found = false;
    // 未读到块时仅明确的缺块错误允许覆盖协议尝试创建。
    Status status = Status::OK;  // underlying IO error when !found
    // 与本次内容一起返回，用来发现读写间其他请求对同一块的修改。
    ETag etag;                   // chunk's current etag (for CAS write after read)
    // 这是存储写入时间，覆盖仲裁另读记录内的业务时间。
    UtcTime timestamp;           // chunk's storage-layer write timestamp
  };
  /// The deadline gates SSD dispatch and caps this call's retry policy.
  /// A top-level error means the batch was not dispatched; dispatched results are per-item.
  // 从块首最多读 key_max_meta_chunk_size 字节，读端上限须能容纳已写入的最大记录。
  CoTryTask<std::vector<ReadResult>> batchRead(Uuid table,
                                               std::span<const ChunkId> chunkIds,
                                               const flat::UserInfo &userInfo,
                                               Deadline deadline);

  // 物理移除指定 SSD 块，前台删除键另走写墓碑的路径。
  struct RemoveOp {
    // 只定位一个目标，扫描调用方需逐块组装删除项。
    ChunkId chunkId;
    // 留空允许无条件删除，指定版本可防止清理时误删后来的替换记录。
    ETag expectedTag{};       // empty = unconditional; non-empty = remove only this exact version
    // 先检查删除状态，再解释实际删除数。
    Status result;            // set after batchRemove completes
    // 仅在成功时区分删掉一块和目标已缺失，失败时的零不能证明块已消失。
    uint32_t numRemoved = 0;  // number of chunks actually removed (0 = not found, 1 = deleted)
  };
  /// Returns per-op results. Check each op.result for success/failure.
  /// The deadline gates SSD dispatch and caps this call's retry policy.
  /// Implemented via StorageClientTxn::batchMultiUpdate, so concurrency is controlled by `traffic_control.write`.
  /// A top-level error means the batch was not dispatched.
  // 共用写重试预算并逐项回填，调用方可分别统计删除、缺失和失败。
  CoTryTask<void> batchRemove(Uuid table, std::span<RemoveOp> ops, const flat::UserInfo &userInfo, Deadline deadline);

  // 一项请求一条链的一页元数据，跨链和翻页由调用方安排。
  struct ListOp {
    // ─── Input ───
    // 扫描者直接从缓存链列表选链，无需对范围端点做哈希。
    flat::ChainId chainId;
    // 包含此下界，降序续扫时通常保持不变。
    ChunkId chunkIdBegin;  // inclusive
    // 排除此上界，下一页可用本页最后一个块标识收紧范围。
    ChunkId chunkIdEnd;    // exclusive
    // 限定单页最多返回的元数据条数，默认一千条。
    uint32_t maxResults = 1000;

    // ─── Output ───
    // 成功页按块标识严格降序，scanPendingPage 可直接解码随页返回的完整内联记录。
    std::vector<hf3fs::storage::ChunkMeta> results{};
    // 为真时范围尚未扫完，成功页必须提供能推进游标的末项。
    bool moreChunksInRange = false;
    // 包括存储错误和返回页校验错误，失败页不能用于推进扫描。
    Status status = Status::OK;
  };
  /// Scan SSD chunks in [begin, end) on a single chain.
  /// A top-level error means the batch was not dispatched; dispatched results are per-op.
  // 各范围共用派发时的剩余预算，返回后须先检查每页状态再取末项续扫。
  CoTryTask<void> listChunks(std::span<ListOp> ops, const flat::UserInfo &userInfo, Deadline deadline);

  /// TEST ONLY: make subsequent listChunks calls fail before issuing IO.
  /// Not thread-safe; clear after the operation under test.
  void TEST_setListChunksError(std::optional<Status> error) { testListChunksError_ = std::move(error); }

  /// TEST ONLY: replace successful batchRead results with this per-item error.
  /// Not thread-safe; clear after the operation under test.
  void TEST_setBatchReadError(std::optional<Status> error) { testBatchReadError_ = std::move(error); }

  /// TEST ONLY: observe logical reads before dispatch. Set/reset while idle.
  void TEST_setBeforeBatchRead(std::function<void(std::span<const ChunkId>)> hook) {
    testBeforeBatchRead_ = std::move(hook);
  }

  /// TEST ONLY: inspect or replace list results after IO. Set/reset while idle.
  void TEST_setAfterListChunks(std::function<void(std::span<ListOp>)> hook) { testAfterListChunks_ = std::move(hook); }

  /// TEST ONLY: inspect or replace raw storage write results before batchWrite interprets them,
  /// e.g. to report a committed write as the conflict a re-executing storage retry returns.
  /// Set/reset while idle.
  void TEST_setAfterStorageWrite(std::function<void(std::span<hf3fs::storage::client::UpdateOp>)> hook) {
    testAfterStorageWrite_ = std::move(hook);
  }

  /// Expose cached chain list for callers to iterate.
  // 扫描者借用启动时复制的链序列，链下标可用作扫描游标。
  const std::vector<flat::ChainId> &chains() const { return chains_; }
  // 返回构造时借用的表配置，调用方不会得到独立副本。
  const TableConfig &tableConfig() const { return tableConfig_; }

 private:
  // 点读和范围扫描都用读选项限制存储层重试。
  using ReadOptions = hf3fs::storage::client::ReadOptions;
  // 写记录和物理删除共用写选项。
  using WriteOptions = hf3fs::storage::client::WriteOptions;

  // 借用表的链表版本、映射策略和单条记录容量配置。
  const TableConfig &tableConfig_;
  // 每批派发前从此配置复制重试参数，按剩余时间裁剪。
  const StorageClient::Config &storageConfig_;
  // 独占键存储客户端，读写协程等待它回填各项结果。
  std::unique_ptr<txn::StorageClientTxn> txnClient_;

  // Resolved once at start() — hot path skips routing lookup entirely.
  // 启动时确定映射算法，点读、写入和删除必须采用相同算法。
  std::shared_ptr<ChainMapper> chainMapper_;
  // 按固定版本保存链标识顺序，哈希余数直接作为这里的下标。
  std::vector<flat::ChainId> chains_;  // cached from getChainTable(id, ver)
  std::optional<Status> testListChunksError_;
  std::optional<Status> testBatchReadError_;
  std::function<void(std::span<const ChunkId>)> testBeforeBatchRead_;
  std::function<void(std::span<ListOp>)> testAfterListChunks_;
  std::function<void(std::span<hf3fs::storage::client::UpdateOp>)> testAfterStorageWrite_;
};

}  // namespace hf3fs::blob_kv
