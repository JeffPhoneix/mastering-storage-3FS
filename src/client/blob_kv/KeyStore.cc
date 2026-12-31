#include "client/blob_kv/KeyStore.h"

#include <folly/logging/xlog.h>

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/RetryOptions.h"
#include "client/blob_kv/TableScan.h"
#include "common/utils/Duration.h"
#include "common/utils/Uuid.h"

namespace hf3fs::blob_kv {

// 每个更新批次借用一段操作数组，这里按单块划分重试单元。
using hf3fs::storage::client::MultiUpdateIO;
// 点读描述符同时承接存储层返回的字节和版本。
using hf3fs::storage::client::ReadIO;
// 写入和删除都通过更新描述符取回单块执行状态。
using hf3fs::storage::client::UpdateOp;
using hf3fs::storage::client::WriteIO;

// 构造阶段接入键存储所在集群，选链所需的路由要等启动后再取。
KeyStore::KeyStore(const ClientId &clientId,
                   const TableConfig &tableConfig,
                   const StorageClient::Config &storageConfig,
                   hf3fs::client::ICommonMgmtdClient &mgmtdClient)
    // 保存表配置引用，后续启动和每批读写都会访问它。
    : tableConfig_(tableConfig),
      // 保存存储配置引用，以便每次派发都能读取重试参数。
      storageConfig_(storageConfig) {
  // 用键存储的客户端标识和管理客户端建立独立的存储访问实例。
  txnClient_ = std::make_unique<txn::StorageClientTxn>(clientId, storageConfig, mgmtdClient);
}

// Client::start 校验配置和两端身份后，先在这里固定 SSD 链序列，再启动 HDD 端。
Result<Void> KeyStore::start(folly::Executor::KeepAlive<> executor) {
  // Fast check: version 0 means "latest" in RoutingInfo::getChainTable — a moving
  // pointer, not a snapshot. Persisted records (KeyRecord/PendingRecord) store this
  // config value, so a floating version would silently break reads after a chain
  // table expansion. Require an explicitly pinned version.
  // 版本零会跟随最新链表，扩容后同一标识取余可能落到另一条链。
  if (tableConfig_.key_chain_table_version() == 0) {
    // 拒绝浮动版本，避免新请求找不到按原链数写入的键。
    return makeError(StatusCode::kInvalidConfig,
                     "key_chain_table_version must be an explicit non-zero version (0 = \"latest\" is not allowed)");
  }

  // 按表指定的名称创建映射器，当前工厂支持以表哈希为种子的算法。
  auto mapper = createChainMapper(tableConfig_.key_chain_mapper());
  // 未知算法直接报错，不能用默认策略猜测已有记录的位置。
  RETURN_ON_ERROR(mapper);
  // 保留选定算法供后续读、写和删除共用。
  chainMapper_ = std::move(*mapper);

  // 交给底层启动并传递执行器，启动失败就不再读取路由。
  RETURN_ON_ERROR(txnClient_->start(executor));

  // Cache the chain table — (chain_table_id, chain_table_version) are immutable,
  // so the chain ID list never changes. Hot path skips routing lookup entirely.
  // 持有当前路由快照，直到把所需链序列复制出来。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 底层已启动仍可能没有可供查询的路由。
  if (!routing) {
    // 此处不回滚已启动的事务客户端，Client::stop 或析构时再停止它。
    return makeError(StorageClientCode::kRoutingError, "SSD routing info not available at start");
  }
  // 同时指定键链表编号和版本，从快照中取对应的链表。
  auto *chainTable =
      routing->raw()->getChainTable(tableConfig_.key_chain_table_id(), tableConfig_.key_chain_table_version());
  // 映射要对链数取余，找不到表和空表都无法选链。
  if (!chainTable || chainTable->chains.empty()) {
    // 将链表编号和版本带回给启动方，避免按其他版本重新映射已有记录。
    return makeError(StorageClientCode::kRoutingError,
                     fmt::format("SSD chain table not found at start: id={} ver={}",
                                 tableConfig_.key_chain_table_id(),
                                 tableConfig_.key_chain_table_version()));
  }
  // 复制链标识并保留原顺序，之后点查无需再从路由解析这张表。
  chains_ = chainTable->chains;

  // 到这里映射器和非空链序列才都已就绪。
  return Void{};
}

// 上层显式停止或析构时将停止请求传给键存储客户端。
void KeyStore::stop() {
  // 只有持有底层实例时才调用其停止接口。
  if (txnClient_) {
    // 已启动的客户端会移除路由监听并等待通信线程停止，实例仍由本对象持有。
    txnClient_->stop();
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Batch write — each op independently specifies CAS semantics.
//
// UpdateFlags mapping:
//   - InlineChunk if the value fits the inline threshold (kInlineValueMaxSize);
//     larger values use a regular on-disk chunk written with PutChunk.
//   - If op.failIfExists → also set FailIfExists.
//
// ETag semantics (mirroring the ChunkEngine behavior):
//   - expectedTag="" + no FailIfExists → unconditional write (upsert)
//   - expectedTag="" + FailIfExists    → put-if-absent; returns kChunkAlreadyExists if chunk exists
//   - expectedTag=<etag>              → CAS; returns kChunkETagMismatch if current etag differs
//
// On failure, resultEtag = current chunk's etag (like atomic CAS writing back old value).
// On success, resultEtag = the UUID supplied as desiredTag.
// ═══════════════════════════════════════════════════════════════════════════════

// 将序列化记录转成独立的条件更新，完成后按原位置回填状态和版本。
CoTryTask<void> KeyStore::batchWrite(Uuid table,
                                     std::span<WriteOp> ops,
                                     const flat::UserInfo &userInfo,
                                     Deadline deadline) {
  // 空批无需检查剩余时间，也没有待回填项。
  if (ops.empty()) {
    co_return Void{};
  }
  // 按截止时间裁剪写重试参数，剩余不足一毫秒时不再派发。
  auto options =
      makeRetryOptionsForDispatch<WriteOptions>(deadline, storageConfig_.retry(), "SSD batch write dispatch");
  // 时间不足或重试配置无效时返回整批错误，不能采信各项初始状态。
  CO_RETURN_ON_ERROR(options);
  // 仅将长度合规的记录加入底层更新数组。
  std::vector<UpdateOp> writeOps;
  // 保存底层下标到原输入下标的映射，跳过超长项后仍能准确回填。
  std::vector<size_t> ioToOp;  // writeOps[j] corresponds to ops[ioToOp[j]]
  // 按所有记录都合规的上限预留两个并行数组。
  writeOps.reserve(ops.size());
  ioToOp.reserve(ops.size());

  // 这里限制的是序列化后的整条 SSD 记录字节数。
  uint32_t maxChunkSize = tableConfig_.key_max_meta_chunk_size();

  // Record categories share the same KeyStore IO path.
  static const auto metaTag = monitor::TagSet::create(monitor::TagKey::kInstance, "meta");
  static const auto pendingTag = monitor::TagSet::create(monitor::TagKey::kInstance, "pending");
  static const auto candidateTag = monitor::TagSet::create(monitor::TagKey::kInstance, "candidate");
  // 按块前缀区分共用写入路径的记录类别，该分类不参与选链。
  auto recordTag = [&](const ChunkId &chunkId) -> const monitor::TagSet & {
    // 直接检查编码后的首字节，无需反序列化记录。
    const auto &id = chunkId.data();
    // 候选记录单独归类，避免混入普通键记录统计。
    if (id.starts_with(static_cast<char>(storage::ChunkIdPrefix::BlobKvCandidate))) return candidateTag;
    // 待检查记录包括分配记录和旧引用提示。
    if (id.starts_with(static_cast<char>(storage::ChunkIdPrefix::BlobKvPending))) return pendingTag;
    // 其余前缀统一归入元数据类别。
    return metaTag;
  };

  // 按输入顺序准备每个更新，单项校验失败不阻止后续记录。
  for (size_t i = 0; i < ops.size(); i++) {
    // 以输入视图的实际字节数决定是否能写以及采用何种布局。
    size_t size = ops[i].data.size();
    // 只有超过配置上限才拒绝，等于上限仍可写。
    if (size > maxChunkSize) {
      // 在原输入项标明参数错误，不为它创建存储请求。
      ops[i].result =
          Status(StorageClientCode::kInvalidArg,
                 fmt::format("KeyStore value ({} bytes) exceeds key_max_meta_chunk_size ({})", size, maxChunkSize));
      // 此项不进入回填循环，复用 WriteOp 时不能把原有的 resultEtag 当成本次回执。
      continue;
    }

    // 后续长度和外置写入统计使用同一记录类别。
    const auto &tag = recordTag(ops[i].chunkId);
    keystore_value_bytes.addSample(size, tag);

    // 用表标识和完整块标识算出下标，再按固定链序列取目标链。
    auto chainId = chains_[chainMapper_->mapToIndex(table, ops[i].chunkId, chains_.size())];

    // FromBlobClient: storage servers with reject_non_blob_client enabled only
    // accept updates carrying this flag; blob_kv is a blob-semantics client.
    // 声明请求来自 Blob 客户端，使启用来源检查的存储节点能接受更新。
    auto flags = storage::UpdateFlags::FromBlobClient;
    // 4096 字节按整条 SSD 记录计算，用户值是否随键保存已由打包阶段按表预算决定。
    if (size <= kInlineValueMaxSize) {
      // InlineChunk → ChunkEngine stores data in RocksDB value (inline_data),
      // sized by the actual data length (chunkSize is ignored on this path).
      flags = flags | storage::UpdateFlags::InlineChunk;
    } else {
      // PutChunk replaces the whole record, including an inline or longer version.
      keystore_value_non_inline.addSample(1, tag);
      // 较大记录整块替换，覆盖较长旧值时不能留下旧尾部。
      flags = flags | storage::UpdateFlags::PutChunk;
    }
    // 仅创建条件与上面的存储布局选择相互独立。
    if (ops[i].failIfExists) {
      // 让块引擎在更新时检查是否已存在，避免先查后写的竞争窗口。
      flags = flags | storage::UpdateFlags::FailIfExists;
    }

    // buffer=nullptr → inlineXmit (data sent via RPC, no RDMA registration needed).
    // chunkSize=maxChunkSize bounds writes and matches the blind-read length.
    // The engine chooses external allocation size from the actual write length.
    // Give each write a revision independent of its contents and LWW timestamp.
    // The UpdateOp retains this UUID across storage retries.
    // 从偏移零写入整条记录，保留调用方的字节地址供后续发送。
    writeOps.push_back(txnClient_->createWriteUpdate(chainId,
                                                     ops[i].chunkId,
                                                     /*offset=*/0,
                                                     /*length=*/size,
                                                     // 传入容量上限，实际传输长度仍是本条记录的字节数。
                                                     /*chunkSize=*/maxChunkSize,
                                                     /*data=*/const_cast<uint8_t *>(ops[i].data.data()),
                                                     // 不提供注册缓冲区，数据随请求发送，外置记录也可这样传输。
                                                     /*buffer=*/nullptr,
                                                     flags,
                                                     // 旧版本作为比较条件，留空时不要求匹配版本。
                                                     /*expectedTag=*/ops[i].expectedTag,
                                                     // 为本次更新生成独立版本，底层重发沿用它以识别已提交的写入。
                                                     /*desiredTag=*/Uuid::random().asString()));
    // 仅在构造出更新后才登记原始下标。
    ioToOp.push_back(i);
  }

  // Each key is an independent update/retry unit. The WriteIO batch path stops
  // a node's remaining sends on the first conflict, spending their deadline in
  // storage backoff before LWW can even inspect them.
  // 先完成更新数组，再建立借用其中元素的批次，避免扩容使地址失效。
  std::vector<MultiUpdateIO> multiUpdates;
  multiUpdates.reserve(writeOps.size());
  // 每条记录单独形成一组，某个键冲突时其他键仍能独立完成。
  for (auto &op : writeOps) {
    // 单元素视图指向原更新，底层回填结果后无需复制整组。
    multiUpdates.push_back(txnClient_->createMultiUpdateIO(std::span<UpdateOp>(&op, 1)));
  }
  // 等待写限流和底层重试结束，这里不转发批接口的返回值，逐项读取 UpdateOp 的状态。
  co_await txnClient_->batchMultiUpdate(multiUpdates, userInfo, *options);
  if (testAfterStorageWrite_) [[unlikely]]
    testAfterStorageWrite_(writeOps);

  // Populate per-op results.
  // result.etag is always set by the engine:
  //   - on success: the supplied UUID
  //   - on kChunkAlreadyExists / kChunkETagMismatch: the existing chunk's current etag
  //   - on kChunkNotFound (shouldn't happen for write): empty
  // 只遍历实际准备的更新，先前拒绝的超长项保留原错误。
  for (size_t j = 0; j < writeOps.size(); j++) {
    // 依据映射找到调用方持有的输出项。
    auto &op = ops[ioToOp[j]];
    // 同一底层项同时保存拟写版本和返回的当前版本。
    auto &write = writeOps[j];
    // 转移返回版本，条件失败时仍需它来辨认本次写入。
    op.resultEtag = std::move(write.result.etag);
    // 先保留底层状态，只有能确认自身提交的冲突才会改判。
    op.result = write.status();
    // A storage retry can re-execute a write whose response was lost; it then conflicts with the
    // write's own revision. Only the reported current revision counts: once another writer has
    // replaced it, the conflict stands.
    // 冲突回执仍指向本次 UUID 才能确认先前已提交，若已被覆盖则保留冲突交给上层。
    if (isWriteConflict(op.result) && op.resultEtag == write.desiredTag) {
      keystore_replayed_commit.addSample(1, recordTag(op.chunkId));
      // 将已确认的重放当作成功，避免上层误判为其他写者抢先。
      op.result = Status::OK;
    }
  }

  // 批次处理结束，调用方仍需逐项检查写入结果。
  co_return Void{};
}

// 按输入位置交回 SSD 记录和读取时的版本，各项不构成同一时刻的快照。
CoTryTask<std::vector<KeyStore::ReadResult>> KeyStore::batchRead(Uuid table,
                                                                 std::span<const ChunkId> chunkIds,
                                                                 const flat::UserInfo &userInfo,
                                                                 Deadline deadline) {
  // 每个标识预留独立结果，即使缺块也保持原下标。
  std::vector<ReadResult> results(chunkIds.size());
  // 空输入直接返回空向量，不占用底层读取配额。
  if (chunkIds.empty()) {
    co_return results;
  }
  // 按读配置和剩余整毫秒预算生成本次派发选项。
  auto options = makeRetryOptionsForDispatch<ReadOptions>(deadline, storageConfig_.retry(), "SSD batch read dispatch");
  // 无法派发时返回整批错误，避免把未执行的读当作缺块。
  CO_RETURN_ON_ERROR(options);
  // 在协程内保存读取描述符和稍后由底层填入的响应。
  std::vector<ReadIO> readIOs;
  readIOs.reserve(chunkIds.size());

  // 每个块按与写入相同的映射规则单独寻址。
  for (size_t i = 0; i < chunkIds.size(); i++) {
    // 表标识提供哈希种子，块标识决定在这张链表中的位置。
    auto chainId = chains_[chainMapper_->mapToIndex(table, chunkIds[i], chains_.size())];

    // data=nullptr, buffer=nullptr → inline read. Response data stays in
    // result.allocatedBuf (no memcpy into a pre-allocated buffer). We move
    // allocatedBuf.data out below for zero-copy.
    // 从块首读取，无需先发一次请求探测记录长度。
    readIOs.push_back(txnClient_->createReadIO(chainId,
                                               chunkIds[i],
                                               /*offset=*/0,
                                               // 以允许的最大记录字节数作为读取上限。
                                               /*length=*/tableConfig_.key_max_meta_chunk_size(),
                                               // 两个空指针让底层把响应存入自己分配的缓冲区。
                                               /*data=*/nullptr,
                                               /*buffer=*/nullptr));
  }

  // Dispatch all reads in one batch via StorageClientImpl::batchRead.
  // 底层可在此登记失败项，返回时仍按完整数组逐项取结果。
  std::vector<ReadIO *> failedIOs;
  if (testBeforeBatchRead_) [[unlikely]]
    testBeforeBatchRead_(chunkIds);
  // 等待用户身份对应的批读完成，单项错误由各自的长度结果携带。
  co_await txnClient_->batchRead(std::span<ReadIO>(readIOs), userInfo, *options, &failedIOs);

  // Populate results from IO outcomes — zero-copy move from allocatedBuf.
  // 逐项转交响应，使部分失败不会丢失其他键的内容。
  for (size_t i = 0; i < readIOs.size(); i++) {
    if (testBatchReadError_) [[unlikely]] {
      results[i].status = *testBatchReadError_;
      continue;
    }
    // 保留读取时的版本供后续条件写使用。
    results[i].etag = std::move(readIOs[i].result.etag);
    // 同步带回存储时间，业务仲裁还需解码记录内的时间。
    results[i].timestamp = readIOs[i].result.timestamp;
    // 依据长度结果是否成功判断存在性，不能用字节数是否非零代替。
    if (readIOs[i].result.lengthInfo) {
      // 这里只确认物理块存在，墓碑语义由上层解析。
      results[i].found = true;
      // 将响应字节移出描述符，返回后调用方仍持有数据。
      results[i].data = std::move(readIOs[i].result.allocatedBuf.data);
    } else {
      // 保留具体错误，特别要让上层区分缺块和读取失败。
      results[i].status = std::move(readIOs[i].result.lengthInfo.error());
    }
  }

  // 返回与输入一一对应的结果，单项失败不升级为整批失败。
  co_return results;
}

// 把清理请求转成按块移除的更新，与发布删除墓碑的逻辑分开。
CoTryTask<void> KeyStore::batchRemove(Uuid table,
                                      std::span<RemoveOp> ops,
                                      const flat::UserInfo &userInfo,
                                      Deadline deadline) {
  // 没有清理目标时直接完成，不进入写限流。
  if (ops.empty()) {
    co_return Void{};
  }
  // 物理删除按写请求裁剪重试时间。
  auto options =
      makeRetryOptionsForDispatch<WriteOptions>(deadline, storageConfig_.retry(), "SSD batch remove dispatch");
  // 预算或配置不允许派发时不改动各项输出。
  CO_RETURN_ON_ERROR(options);

  // The range-remove API cannot carry FromBlobClient. Keep each exact remove as
  // an independent retry unit; batchMultiUpdate may merge them when configured.
  // 保存所有删除描述符，供后续批次借用并回填结果。
  std::vector<UpdateOp> removeOps;
  // MultiUpdateIO spans below borrow elements from this vector.
  // 按目标数预留空间，整个等待期间保持元素地址稳定。
  removeOps.reserve(ops.size());
  // 每个目标使用自己的块标识和可选版本条件。
  for (auto &op : ops) {
    // 按原记录写入时的表和块标识定位同一条链。
    auto chainId = chains_[chainMapper_->mapToIndex(table, op.chunkId, chains_.size())];
    // 构造精确删除，携带来源标志并原样传递预期版本。
    removeOps.push_back(
        txnClient_->createRemoveUpdate(chainId, op.chunkId, storage::UpdateFlags::FromBlobClient, op.expectedTag));
  }

  // 每个删除保留独立结果，即使底层合并发送也按块解释。
  std::vector<MultiUpdateIO> multiUpdates;
  multiUpdates.reserve(removeOps.size());
  // 遍历已经固定地址的描述符，逐个交给更新接口。
  for (auto &removeOp : removeOps) {
    // 视图只覆盖当前目标，不把多块删除绑定成一次共同提交。
    multiUpdates.push_back(txnClient_->createMultiUpdateIO(std::span<UpdateOp>(&removeOp, 1)));
  }

  // 等待底层更新结束后再读取状态和校验信息。
  co_await txnClient_->batchMultiUpdate(std::span<MultiUpdateIO>(multiUpdates), userInfo, *options);

  // ChunkEngine returns NONE checksum only when the removed chunk was absent.
  // 删除项未经过滤，可直接使用输入下标。
  for (size_t i = 0; i < ops.size(); i++) {
    // 成功包括实际删除和目标原本就不存在两种情形。
    if (removeOps[i].success()) {
      // 先标明操作成功，再区分是否移除了实体。
      ops[i].result = Status::OK;
      // 按引擎约定，无校验类型表示未找到目标，其他类型计一次删除。
      ops[i].numRemoved = removeOps[i].result.checksum.type != ChecksumType::NONE ? 1 : 0;
    } else {
      // 将条件冲突等错误交还清理方判断。
      ops[i].result = removeOps[i].status();
      // 失败不计入确认删除数，不能仅凭零推断目标不存在。
      ops[i].numRemoved = 0;
    }
  }

  // 逐项状态和计数均已回填，调用方可汇总本批清理结果。
  co_return Void{};
}

// 一次派发多个指定链的范围查询，并在交给扫描者前验证每一页。
CoTryTask<void> KeyStore::listChunks(std::span<ListOp> ops, const flat::UserInfo &userInfo, Deadline deadline) {
  // 无扫描范围时无需访问存储客户端。
  if (ops.empty()) {
    co_return Void{};
  }
  if (testListChunksError_) [[unlikely]] {
    for (auto &op : ops) {
      op.status = *testListChunksError_;
    }
    co_return Void{};
  }
  // 范围查询使用读重试配置，沿用扫描调用方的截止时间。
  auto options = makeRetryOptionsForDispatch<ReadOptions>(deadline, storageConfig_.retry(), "SSD list chunks dispatch");
  // 无法派发时整批返回错误，此时没有可消费的页面。
  CO_RETURN_ON_ERROR(options);

  // 底层查询类型承载存储接口的范围参数与原始响应。
  using ListChunksOp = hf3fs::storage::client::ListChunksOp;
  // 保持查询与调用方页面一一对应，便于按位置转交结果。
  std::vector<ListChunksOp> listOps;
  listOps.reserve(ops.size());

  // 每项已指定目标链，范围端点无需再做按键映射。
  for (auto &op : ops) {
    // 传递含下界、不含上界的区间以及本页条数限制。
    listOps.push_back(txnClient_->createListChunksOp(op.chainId, op.chunkIdBegin, op.chunkIdEnd, op.maxResults));
  }

  // 等待底层查询完成，再逐页区分成功与失败。
  co_await txnClient_->listChunks(std::span<ListChunksOp>(listOps), userInfo, *options);

  // Populate per-op results.
  // 按原请求顺序提取每条链的页面。
  for (size_t i = 0; i < ops.size(); i++) {
    // 先带回续页标记，只有状态成功且校验通过才可使用。
    ops[i].moreChunksInRange = listOps[i].result.moreChunksInRange;
    // 检查该页的存储结果，不能以页面是否为空判断成功。
    if (listOps[i].result.statusCode) {
      // 暂记成功，后续仍可能因页内顺序或边界不合法改判。
      ops[i].status = Status::OK;
      // 转移元数据数组供扫描者消费，避免复制整页内容。
      ops[i].results = std::move(listOps[i].result.chunkMetaVec);
    } else {
      // 存储失败时不清空旧数组，即使续页标记为真也不能用旧末项推进游标。
      ops[i].status = std::move(listOps[i].result.statusCode.error());
    }
  }
  if (testAfterListChunks_) [[unlikely]]
    testAfterListChunks_(ops);
  // 返回前逐页核实游标能否按降序安全推进。
  for (auto &op : ops) {
    // 已失败的页保留底层原因，跳过数据校验。
    if (!op.status.isOK()) continue;
    // 检查范围、严格降序以及未结束页非空，防止重复或停滞。
    auto valid = validateScanPage(op.results, op.moreChunksInRange, op.chunkIdBegin, op.chunkIdEnd);
    // 校验错误只使本页失效，不影响其他链的结果。
    if (!valid) op.status = std::move(valid.error());
  }

  // 完成全部页面检查，扫描者按各项状态决定是否续扫。
  co_return Void{};
}

}  // namespace hf3fs::blob_kv
