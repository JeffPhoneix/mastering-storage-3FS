#include "client/blob_kv/ChunkStore.h"

#include <folly/logging/xlog.h>
#include <folly/small_vector.h>

#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/PackEngine.h"
#include "client/blob_kv/RetryOptions.h"
#include "client/blob_kv/TableScan.h"
#include "common/utils/Crc32c.h"

namespace hf3fs::blob_kv {

// 读描述符承接实际长度、整块长度和接收区间的校验信息。
using hf3fs::storage::client::ReadIO;
// 写描述符把已封装的缓冲区交给底层整块写路径。
using hf3fs::storage::client::WriteIO;

namespace {

// 将表身份校验失败统一转换为存储客户端参数错误。
Result<Void> validateChunkStoreTable(Uuid table, std::string_view op) {
  // 先检查批次声明的表，避免对无效表构造键或扫描边界。
  if (auto validation = validateTableId(table); validation.hasError()) {
    // 在错误中带上操作名称和表值，区分读、写、枚举和删除入口。
    return makeError(StorageClientCode::kInvalidArg,
                     fmt::format("{} batch has invalid table '{}': {}", op, table, validation.error()));
  }
  // 此处仅确认表身份有效，具体键的归属还需逐项检查。
  return Void{};
}

// 为读和精确删除共用的归属检查附上操作名与批内下标。
Result<Void> validateBlobIdTable(storage::DataChunkSubtype subtype,
                                 Uuid tableId,
                                 const ChunkId &blobId,
                                 std::string_view op,
                                 size_t index) {
  // 先按实例子类型解析完整键，取出持久化的表身份。
  auto parsed = parseChunkStoreBlobId(subtype, blobId);
  // 长度、类型、子类型或表字段非法时没有可比较的表身份。
  if (parsed.hasError()) {
    // 保留解析错误原因，指出批次中出错的具体位置。
    return makeError(StorageClientCode::kInvalidArg,
                     fmt::format("{} op {} has invalid ChunkStore blobId: {}", op, index, parsed.error()));
  }
  // 格式合法的键仍可能来自另一张表。
  if (parsed->tableId != tableId) {
    // 同时报告键内表和批次表，阻止请求越过声明的表边界。
    return makeError(
        StorageClientCode::kInvalidArg,
        fmt::format("{} op {} blobId belongs to table '{}', batch table is '{}'", op, index, parsed->tableId, tableId));
  }
  // 到此只确认命名空间一致，尚未检查所在链或缓冲区。
  return Void{};
}

// 读计划由内部生成，表身份错误按致命契约错误处理。
void validateReadBatchTable(storage::DataChunkSubtype subtype, Uuid table, std::span<const ChunkStore::ReadOpBuf> ops) {
  // 即使没有读项，也先核对整批的表身份。
  auto tableValidation = validateChunkStoreTable(table, "HDD read");
  // 全零表触发致命日志，不走缓冲区错误的未分派返回路径。
  XLOGF_IF(FATAL, tableValidation.hasError(), "ChunkStore read batch has invalid table: {}", tableValidation.error());

  // 在任何读项下发前检查整个计划，不能只验证首项。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 使用本项的完整键和原下标定位混表或错误前缀。
    auto validation = validateBlobIdTable(subtype, table, ops[i].chunkId, "HDD read", i);
    // 读计划中的非法键直接触发致命日志，无法作为单项失败继续读取。
    XLOGF_IF(FATAL, validation.hasError(), "ChunkStore read table invariant violated: {}", validation.error());
  }
}

// CRC32C of the bytes a successful read returned. StorageClient (CR and EC) has already checked the received buffer
// against `ChecksumInfo`, which holds the finalized CRC32C bit-inverted; reads without one (StorageClientInMem,
// non-CRC32C checksums) are checksummed here.
// 将足长读取的校验值转换成上层合并分段时需要的最终 CRC32C。
uint32_t verifiedReadCrc32c(const ReadIO &readIO, const uint8_t *data, uint32_t length) {
  // 从本项结果取得存储层随数据返回的校验信息。
  const auto &checksum = readIO.result.checksum;
  // 对已有 CRC32C 取反还原最终值，其他类型则对实际接收区间重新计算。
  return checksum.type == storage::ChecksumType::CRC32C ? ~checksum.value : crc32c::checksum(data, length);
}

}  // namespace

// 为块客户端绑定独立的客户端身份、写入路由和外部配置。
ChunkStore::ChunkStore(const ClientId &clientId,
                       Route route,
                       const PlacementConfig &placementConfig,
                       const StorageClient::Config &storageConfig,
                       hf3fs::client::ICommonMgmtdClient &mgmtdClient)
    // 接管传入的路由副本，固定此实例的写入命名空间。
    : route_(std::move(route)),
      // 放置参数由外部持有，待启动取得链列表后再创建放置器。
      placementConfig_(placementConfig),
      // 保留重试配置来源，分派时按各自截止时间裁剪副本。
      storageConfig_(storageConfig),
      // 保留管理客户端引用，历史链查询仍需访问后续路由快照。
      mgmtdClient_(mgmtdClient) {
  // 使用块侧客户端身份创建逻辑块客户端，底层事务和内存池留到启动时初始化。
  blobClient_ = std::make_unique<StorageClientBlobImpl>(clientId, storageConfig, mgmtdClient);
}

// 按记录保存的链表编号和版本查找原始落点所需的链序列。
const flat::ChainTable *ChunkStore::findHistoricalChainTable(const flat::RoutingInfo *routing,
                                                             flat::ChainTableId tableId,
                                                             flat::ChainTableVersion version) {
  // 缺少快照或版本为零都无法固定原始路由，禁止回退到最新版本。
  if (!routing || version == flat::ChainTableVersion(0)) return nullptr;
  // 从调用方持有的快照中借用指定版本。
  const auto *table = routing->getChainTable(tableId, version);
  // 找不到版本或没有链时无法计算有效下标，交由上层报告路由错误。
  if (!table || table->chains.empty()) return nullptr;
  // 返回值随快照失效，读取分组必须保留快照直到映射完成。
  return table;
}

// 汇总指定链表历次版本的链，使盘点也能发现只在旧链上的块。
Result<std::vector<flat::ChainId>> ChunkStore::allVersionChains(const flat::RoutingInfo *routing,
                                                                flat::ChainTableId tableId) {
  // 无快照时不能把无法盘点误报成表内没有数据。
  if (!routing) return makeError(StorageClientCode::kRoutingError, "No HDD routing");
  // 以管理服务的链表编号定位整段版本历史。
  const auto history = routing->chainTables.find(tableId);
  // 快照存在也可能尚未包含请求的链表。
  if (history == routing->chainTables.end())
    // 返回路由错误，阻止清理方把缺失的链表视作扫描完成。
    return makeError(StorageClientCode::kRoutingError, "HDD chain table missing");
  // 单独收集链编号，避免改动各版本用于哈希选链的原顺序。
  std::vector<flat::ChainId> chains;
  // 遍历全部版本，扩容前写入的块仍可能留在原链上。
  for (const auto &[version, route] : history->second)
    // 先追加每个版本的完整链序列，跨版本共享的链稍后统一去重。
    chains.insert(chains.end(), route.chains.begin(), route.chains.end());
  // 按链号排序便于去重，不能用这个顺序替代某一版本的选链顺序。
  std::sort(chains.begin(), chains.end());
  // 同一链上的范围查询覆盖多个版本，只需保留一个扫描任务。
  chains.erase(std::unique(chains.begin(), chains.end()), chains.end());
  // 即使找到了版本历史，汇总后无链也不能进行盘点。
  if (chains.empty()) return makeError(StorageClientCode::kRoutingError, "Empty HDD chain table");
  // 按值返回独立列表，后续异步遍历不必持有路由快照。
  return chains;
}

// 盘点时重新获取路由，以包含实例启动后发布的链表版本。
Result<std::vector<flat::ChainId>> ChunkStore::allVersionChains(flat::ChainTableId tableId) const {
  // 用局部句柄保持快照存活，直到汇总结束。
  const auto routing = mgmtdClient_.getRoutingInfo();
  // 无快照时传空指针，由公共实现统一生成路由错误。
  return allVersionChains(routing ? routing->raw().get() : nullptr, tableId);
}

// 按配置、映射器、存储客户端和链表的依赖顺序启动。
Result<Void> ChunkStore::start(folly::Executor::KeepAlive<> executor) {
  // 零编号无法标识本实例要使用的写入链表。
  if (route_.chainTableId == 0) {
    // 在启动底层客户端前返回配置错误。
    return makeError(StatusCode::kInvalidConfig, "chunk_chain_table_id must be non-zero");
  }
  // Fast check: version 0 means "latest" in RoutingInfo::getChainTable — a moving
  // pointer, not a snapshot. KeyRecord.chunkChainTableVersion persists this config
  // value for per-key routing, so a floating version would silently break reads
  // after a chain table expansion. Require an explicitly pinned version.
  // 版本零会随扩容指向新链表，无法用记录中的版本重现原链。
  if (route_.chainTableVersion == 0) {
    // 要求配置明确指定非零版本，避免持久化浮动路由。
    return makeError(StatusCode::kInvalidConfig,
                     "chunk_chain_table_version must be an explicit non-zero version (0 = \"latest\" is not allowed)");
  }

  // 根据名称创建选链算法，读写和候选放置共用它。
  auto mapper = createChainMapper(route_.chainMapper);
  // 未识别的映射器直接返回错误，不能擅自换算法访问已有数据。
  RETURN_ON_ERROR(mapper);
  // 将成功创建的映射器保存在实例中，供后续放置和读取共享。
  chainMapper_ = std::move(*mapper);

  // 底层启动返回错误时直接退出，此时映射器已保存，放置器尚未创建。
  RETURN_ON_ERROR(blobClient_->start(executor));

  // Cache the chain table — (chain_table_id, chain_table_version) are immutable,
  // so the chain ID list never changes. Hot path skips routing lookup entirely.
  // 从管理客户端取得当前快照，只在启动时复制指定写入版本。
  auto routing = mgmtdClient_.getRoutingInfo();
  // 此时底层已启动，缺少快照仍无法接受写入。
  if (!routing) {
    // 这里不回滚已启动的底层客户端，调用方仍需通过 stop 收尾。
    return makeError(StorageClientCode::kRoutingError, "HDD routing info not available at start");
  }
  // 按配置中的编号和固定版本取表，保留原始下标顺序。
  auto *chainTable = routing->raw()->getChainTable(route_.chainTableId, route_.chainTableVersion);
  // 版本缺失或链列表为空都会使选链无法进行。
  if (!chainTable || chainTable->chains.empty()) {
    // 失败信息同时包含编号和版本，便于核对管理服务已发布的路由。
    return makeError(
        StorageClientCode::kRoutingError,
        fmt::format("HDD chain table not found at start: id={} ver={}", route_.chainTableId, route_.chainTableVersion));
  }
  // 复制链序列，快照释放后写路径仍可直接按下标取链。
  chains_ = chainTable->chains;
  // 备齐写入映射所需信息后构造放置器，空间采样按策略延迟启动。
  chunkPlacer_ = std::make_unique<ChunkPlacer>(placementConfig_,
                                               // 候选评估必须使用与实际写入一致的目标参数。
                                               ChunkPlacer::Target{
                                                   // 用相同子类型编码候选键，避免哈希输入与落盘键不同。
                                                   .subtype = route_.subtype,
                                                   // 共享刚创建的映射器，使候选评估与写入选链一致。
                                                   .chainMapper = chainMapper_,
                                                   // 采样时按此链表编号关联磁盘使用情况。
                                                   .chunkChainTableId = route_.chainTableId,
                                                   // 让压力样本下标与缓存的写入链顺序对应。
                                                   .chains = chains_,
                                               },
                                               // 放置器借用块客户端查询空间，关闭时必须先停止采样。
                                               *blobClient_,
                                               // 管理客户端提供把空间报告关联到链所需的路由。
                                               mgmtdClient_,
                                               // 将执行器保活句柄交给放置器的后台任务运行器。
                                               std::move(executor));

  // 返回成功时映射器、非空写入链表和放置器都已就绪。
  return Void{};
}

// 按依赖关系关闭，兼容启动过程中尚未创建放置器的情况。
void ChunkStore::stop() {
  // Stop background placement sampling before stopping blobClient_ since samples query space via blobClient_.
  // 路由查询失败时可能只有底层客户端需要停止。
  if (chunkPlacer_ != nullptr) {
    // 同步等待后台任务退出，防止采样继续访问即将关闭的客户端。
    chunkPlacer_->stop();
  }
  // 独立判断客户端是否存在，不能以放置器已创建作为关闭前提。
  if (blobClient_) {
    // 解除路由监听并停止底层事务客户端和内存池。
    blobClient_->stop();
  }
}

// 将一批待填充的 UUID 槽位交给同一张表的放置策略。
void ChunkStore::allocateChunkUuids(const Uuid &tableId, std::span<Uuid> chunkUuids) {
  // 调用前应已成功启动，断言检查放置器是否就绪。
  assert(chunkPlacer_ != nullptr);
  // 余量策略首次分配时启动后台采样循环，不等首轮完成，无可用快照就随机分配。
  chunkPlacer_->allocateChunkUuids(tableId, chunkUuids);
}

// 在写入待处理记录之前，按分组和物理块顺序一次分配最终标识。
void ChunkStore::assignChunkUuids(const Uuid &tableId, std::span<WriteGroupPlan> writeGroups) {
  // 即使计划为空，入口也要求实例已完成启动。
  assert(chunkPlacer_ != nullptr);
  // 统计的是物理块数，单个写组可能跨多个块。
  size_t totalChunks = 0;
  // 逐组统计所需槽位，此轮不改动原计划。
  for (const WriteGroupPlan &group : writeGroups) {
    // 将本组的每个物理块计入批量分配规模。
    totalChunks += group.chunks.size();
  }
  // 全部组都没有物理块时无需调用放置策略。
  if (totalChunks == 0) {
    // 直接保留原计划，避免为空批次分配临时空间。
    return;
  }
  // 为每个物理块准备一个槽位，小批量可使用内联空间。
  folly::small_vector<Uuid, 16> chunkUuids(totalChunks);
  // 整批交给放置器，使按余量选链的各项共用一次取得的压力快照。
  allocateChunkUuids(tableId, chunkUuids);
  // 用跨组游标消费扁平数组，切换写组时不能归零。
  size_t offset = 0;
  // 按统计时的组顺序回填可修改的计划。
  for (WriteGroupPlan &group : writeGroups) {
    // 每个物理块只消耗一个标识，块内多个条目共享该落点。
    for (PhysicalChunkPlan &chunk : group.chunks) {
      // 写回后推进游标，后续待处理记录和封块写从同一计划取值。
      chunk.chunkUuid = chunkUuids[offset++];
    }
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Batch operations — uses StorageClientBlobImpl's batchWrite/batchRead.
//
// Resolves the HDD chain table once per batch, then hashes each ChunkId to
// select its target chain (ref: kvcache KvCacheWrite.cc entry pattern).
// ═══════════════════════════════════════════════════════════════════════════════

// 把封装好的同表数据块写入启动时选定的链表版本。
CoTryTask<void> ChunkStore::batchWrite(Uuid table,
                                       std::span<WriteOp> ops,
                                       const flat::UserInfo &userInfo,
                                       Deadline deadline) {
  // 先拒绝无效表，避免构造完整键时触发致命检查。
  CO_RETURN_ON_ERROR(validateChunkStoreTable(table, "HDD write"));
  // 合法空批次无需检查重试预算或访问存储。
  if (ops.empty()) co_return Void{};
  // 有限期限按此刻剩余的整毫秒数裁剪退避和重试窗口，期限到达不会在这里取消在途写。
  auto options =
      makeRetryOptionsForDispatch<WriteOptions>(deadline, storageConfig_.retry(), "HDD batch write dispatch");
  // 重试时长配置为零或可用时间不足一毫秒时整批尚未分派。
  CO_RETURN_ON_ERROR(options);
  // Wrap each op's pre-allocated RDMABuf as IOBuffer for RDMA zero-copy transfer.
  // No memcpy here — PackEngine already packed data directly into the RDMABuf.
  // 协程持有注册内存的包装对象，直到下层写入返回。
  std::vector<IOBuffer> ioBuffers;
  // 每项一个包装对象，后面交给 WriteIO 的地址须保持到批写返回。
  ioBuffers.reserve(ops.size());
  // 按输入顺序建立缓冲区与写项的对应关系。
  for (size_t i = 0; i < ops.size(); i++) {
    // 包装打包后的注册区间，不复制块内容。
    ioBuffers.push_back(IOBuffer(ops[i].buf));
  }

  // 存放底层会原位填写结果的写描述符。
  std::vector<WriteIO> writeIOs;
  // 为本批完整键提供存储，输入项只携带块 UUID。
  std::vector<ChunkId> blobIds;
  // 按写项数预留描述符空间。
  writeIOs.reserve(ops.size());
  // 每项对应一个由批次表身份限定的存储键。
  blobIds.reserve(ops.size());
  // 先备齐所有键，再创建引用缓冲区的写请求。
  for (const auto &op : ops) {
    // 给计划中的块 UUID 加上统一表身份和本实例子类型。
    blobIds.push_back(makeBlobId(table, op.chunkUuid));
  }

  // 所有写项沿用启动时固定的链表版本。
  for (size_t i = 0; i < ops.size(); i++) {
    // 用与候选评估相同的完整键字节计算目标链。
    auto chainId = chainFor(table, ops[i].chunkUuid, chains_);

    // 将选出的链和封装区间组合为逻辑块写请求。
    writeIOs.push_back(blobClient_->createWriteIO(chainId,
                                                  // 取本项对应的完整存储键。
                                                  blobIds[i],
                                                  // 从块首写入整个封装结果。
                                                  /*offset=*/0,
                                                  // 发送长度取调用方给出的有效字节数。
                                                  /*length=*/ops[i].dataLen,
                                                  // 从零写满该长度才算整块覆盖，底层据此判断能否尝试直写 EC。
                                                  ops[i].chunkSize,
                                                  // 数据起点对应打包使用的注册内存子区间。
                                                  /*data=*/ioBuffers[i].data(),
                                                  // 同时提供所属缓冲区，底层据此取得传输区间。
                                                  /*buffer=*/&ioBuffers[i]));
  }

  // Execute batch write via StorageClientBlobImpl.
  // 接收底层收集的失败项指针，最终状态仍从原数组读取。
  std::vector<WriteIO *> failedIOs;
  // 等待下层校验源区间并完成事务处理，源区间重叠会使整批逐项收到参数错误。
  co_await blobClient_->batchWrite(std::span<WriteIO>(writeIOs), userInfo, *options, &failedIOs);

  // Mark per-op results by checking individual IO lengthInfo
  // 按原下标回填，部分失败不覆盖其他块的结果。
  for (size_t i = 0; i < ops.size(); i++) {
    // 写路径以长度结果是否有值判断成功，此处不再比对返回字节数。
    if (writeIOs[i].result.lengthInfo) {
      // 同组其他块仍可能失败，batchPut 只为整组写完的键生成待发布记录。
      ops[i].result = Status::OK;
    } else {
      // 转移本项错误，上层可据此阻止该组发布键记录。
      ops[i].result = std::move(writeIOs[i].result.lengthInfo.error());
    }
  }

  // writeHddChunks 按原序取走状态，某块失败不会撤销同轮已写成的块。
  co_return Void{};
}

// 先检查整轮接收区间，再按调用方解析的历史链读取逻辑块。
CoTask<DispatchResult> ChunkStore::batchReadBuf(Uuid table,
                                                std::span<ReadOpBuf> ops,
                                                std::span<IOBuffer> ioBuffers,
                                                const flat::UserInfo &userInfo,
                                                Deadline deadline) {
  // 表或键身份违规会触发致命检查，先于可恢复的参数检查。
  validateReadBatchTable(route_.subtype, table, ops);
  // 空批次没有待决项，直接报告本轮已完成。
  if (ops.empty()) co_return DispatchResult::resolved();

  // 这里只逐项检查缓冲区归属，下层 validateDataRange 还会检查非空区间是否重叠。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 保留本项原下标，便于定位读计划中的错误。
    const auto &op = ops[i];
    // 只有零长度且接收地址为空的探测才无需缓冲区。
    if (op.length == 0 && op.data == nullptr) {
      // 跳过内存检查，稍后仍要下发请求取得整块长度。
      continue;
    }
    // batchReadFooters 的零字节探测也传入槽位地址，因此仍需有效的缓冲区下标。
    if (op.ioBufIndex >= ioBuffers.size()) {
      // 整批未分派，上层可用同一个参数错误结束本轮所有读项。
      co_return DispatchResult::notDispatched(
          Status(StatusCode::kInvalidArg,
                 fmt::format("read op {} references IOBuffer {}, but only {} buffers were provided",
                             i,
                             op.ioBufIndex,
                             ioBuffers.size())));
    }
    // 要求地址非空且完整区间落在指定注册内存内。
    if (op.data == nullptr || !ioBuffers[op.ioBufIndex].contains(op.data, op.length)) {
      // 拒绝向越界地址传输，其他读项也尚未提交。
      co_return DispatchResult::notDispatched(
          Status(StatusCode::kInvalidArg, fmt::format("read op {} range is outside IOBuffer {}", i, op.ioBufIndex)));
    }
  }
  // 在检查完缓冲区后按剩余时间限制本轮读重试策略。
  auto options = makeRetryOptionsForDispatch<ReadOptions>(deadline, storageConfig_.retry(), "HDD batch read dispatch");
  // 重试配置无效或剩余时间不足一个可用毫秒时无法分派。
  if (options.hasError()) {
    // 将原始配置或超时错误交给上层统一结束本轮。
    co_return DispatchResult::notDispatched(std::move(options.error()));
  }
  // 请求下层校验接收数据，供成功项复用已验证的 CRC32C。
  options->set_enableChecksum(true);
  // 持有下层请求和返回值，接收内存仍由调用方持有。
  std::vector<ReadIO> readIOs;
  // 为全部读项预留位置，包括不传输数据的探测。
  readIOs.reserve(ops.size());

  // 依次构造读描述符，保持与结果数组相同的下标。
  for (size_t i = 0; i < ops.size(); i++) {
    // 无缓冲区探测传空指针，其他项借用已检查的注册区间。
    IOBuffer *ioBuf = (ops[i].length == 0 && ops[i].data == nullptr) ? nullptr : &ioBuffers[ops[i].ioBufIndex];
    // 使用上层给定的链、完整键和块内字节范围，不能用当前写入版本重算链。
    readIOs.push_back(
        blobClient_->createReadIO(ops[i].chainId, ops[i].chunkId, ops[i].offset, ops[i].length, ops[i].data, ioBuf));
  }

  // 接收失败项指针，成功项还需另行检查实际读长。
  std::vector<ReadIO *> failedIOs;
  if (testBeforeBatchRead_) [[unlikely]] {
    testBeforeBatchRead_(ops);
  }
  // 下层若发现接收区间重叠，会给每项写入参数错误，本轮仍按 resolved 返回。
  co_await blobClient_->batchRead(std::span<ReadIO>(readIOs), userInfo, *options, &failedIOs);

  // 逐项区分存储错误、长度不符和足长读取。
  for (size_t i = 0; i < ops.size(); i++) {
    // 失败项也会写入此字段，读尾目录前须先确认本项成功，再用整块长度计算偏移。
    ops[i].blobLength = readIOs[i].result.chunkTotalLen;
    // 长度结果无值说明底层已给出该项失败原因。
    if (!readIOs[i].result.lengthInfo) {
      // 保留底层状态，失败项不再读取接收区或更新校验值。
      ops[i].result = std::move(readIOs[i].result.lengthInfo.error());
    // 即使下层正常返回，实际字节数也必须与计划完全一致。
    } else if (*readIOs[i].result.lengthInfo != ops[i].length) {
      // 将长度差异作为数据损坏，阻止上层提交不完整的分段。
      ops[i].result =
          Status(StatusCode::kDataCorruption,
                 fmt::format("read returned {} bytes, expected {}", *readIOs[i].result.lengthInfo, ops[i].length));
    } else {
      // ReadRound::commit 只把同一逻辑请求尚未报错的成功片段复制到输出。
      ops[i].result = Status::OK;
      // 回填本段最终校验值，供上层按逻辑顺序合并多段结果。
      ops[i].crc32c = verifiedReadCrc32c(readIOs[i], ops[i].data, ops[i].length);
    }
  }

  // 即使所有项都失败，executeReadRound 也会走逐项处理路径，保留各请求的首个错误。
  co_return DispatchResult::resolved();
}

// 在指定链上按键降序读取单表的一页逻辑块元数据。
CoTryTask<storage::ListChunksResult> ChunkStore::listTableBlobs(Uuid table,
                                                                flat::ChainId chainId,
                                                                const std::optional<ChunkId> &cursor,
                                                                uint32_t pageSize,
                                                                const flat::UserInfo &userInfo,
                                                                Deadline deadline) {
  // 先校验表身份，再构造只接受有效表的范围。
  CO_RETURN_ON_ERROR(validateChunkStoreTable(table, "HDD list"));
  // 零页长无法推进游标，直接返回参数错误。
  if (pageSize == 0) co_return makeError(StatusCode::kInvalidArg, "HDD list page size must be positive");
  // 以表前缀及其后继作为允许访问的最大区间。
  auto [begin, end] = blobIdRange(table);
  // 首次读取保留默认上界，续页才使用传入的排他游标。
  if (cursor) {
    // 游标必须高于下界且不超过原上界，允许从原上界重新开始。
    if (*cursor <= begin || *cursor > end) {
      // 拒绝空区间或越界续页，避免跨表扫描。
      co_return makeError(StatusCode::kInvalidArg, "HDD list cursor outside table range");
    }
    // 缩小排他上界，上一页末键不会在本页重复出现。
    end = *cursor;
  }
  // 按本页传入的期限裁剪重试窗口，countTableBlobs 翻页时沿用同一截止时间。
  auto options = makeRetryOptionsForDispatch<ReadOptions>(deadline, storageConfig_.retry(), "HDD list blobs dispatch");
  // 无法取得有效重试选项时不发起本页查询。
  CO_RETURN_ON_ERROR(options);
  // 将目标链、半开键区间和页容量封装为单个列表操作。
  auto op = blobClient_->createListChunksOp(chainId, begin, end, pageSize);
  // 按用户身份等待键范围查询完成，结果写回局部操作对象。
  co_await blobClient_->listChunks({&op, 1}, userInfo, *options);
  // 传播查询错误，避免将失败解释为空页。
  if (!op.status()) co_return makeError(op.status());
  // 检查键在区间内严格递减，并拒绝声称还有后续却没有末键的空页。
  CO_RETURN_ON_ERROR(validateScanPage(op.result.chunkMetaVec, op.result.moreChunksInRange, begin, end));
  // 转交已校验的元数据和续页标志，由调用方决定是否继续。
  co_return std::move(op.result);
}

// 为清理预演累计单链上的逻辑块数，不执行删除。
CoTryTask<uint64_t> ChunkStore::countTableBlobs(Uuid table,
                                                flat::ChainId chainId,
                                                uint32_t pageSize,
                                                const flat::UserInfo &userInfo,
                                                Deadline deadline) {
  // 空游标表示从指定表的排他上界开始。
  std::optional<ChunkId> end;
  // 跨页累加，只有扫描完成才向外返回总数。
  uint64_t count = 0;
  // 串行翻页，下一次查询依赖当前页的最后一个键。
  while (true) {
    // 复用同一用户、链和截止时间，逐页等待校验后的结果。
    auto page = co_await listTableBlobs(table, chainId, end, pageSize, userInfo, deadline);
    // 任一页失败都返回错误，避免把部分计数当成最终值。
    CO_RETURN_ON_ERROR(page);
    // 每条逻辑块元数据计一次，无需展开底层分片。
    count += page->chunkMetaVec.size();
    if (testAfterCountPage_) testAfterCountPage_();
    // 最后一页已计入总数，空末页也在此结束。
    if (!page->moreChunksInRange) break;
    // 续页已通过非空校验，取最小键作为下一页排他上界。
    end = page->chunkMetaVec.back().chunkId;
  }
  // 交给清理预演汇总各链计数。
  co_return count;
}

// 对上层已确认可回收的块逐个构造精确删除操作。
CoTryTask<void> ChunkStore::batchRemove(Uuid table,
                                        std::span<RemoveOp> ops,
                                        const flat::UserInfo &userInfo,
                                        Deadline deadline) {
  // 先核对批次表，空批次也不能携带无效表身份。
  CO_RETURN_ON_ERROR(validateChunkStoreTable(table, "HDD remove"));
  // 在任何删除提交前检查所有目标，防止混表批次局部生效。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 核对键格式、子类型和归属表，错误按批次返回并带原下标。
    CO_RETURN_ON_ERROR(validateBlobIdTable(route_.subtype, table, ops[i].chunkId, "HDD remove", i));
  }
  // 没有目标时直接结束，不消耗存储请求预算。
  if (ops.empty()) co_return Void{};
  // 删除会改变存储状态，使用按剩余时间限制的写重试策略。
  auto options =
      makeRetryOptionsForDispatch<WriteOptions>(deadline, storageConfig_.retry(), "HDD exact remove dispatch");
  // 配置或时间预算不允许分派时不创建删除事务。
  CO_RETURN_ON_ERROR(options);
  // 保留每个精确范围的下层状态和实际删除计数。
  std::vector<storage::client::RemoveChunksOp> removes;
  // 按输入项数预留操作数组，便于按原下标回填。
  removes.reserve(ops.size());
  // 对每个已核对归属的目标使用调用方给定的链。
  for (const auto &op : ops) {
    // 在原键后追加零字节作排他上界，并限制最多删除一个逻辑块。
    removes.push_back(blobClient_->createRemoveOp(op.chainId, op.chunkId, op.chunkId.rangeEndForCurrentChunk(), 1));
  }
  // 等待逻辑块删除事务结束，副本和纠删码相关清理由下层负责。
  co_await blobClient_->removeChunks(removes, userInfo, *options);
  // CandidatePass::reclaimPrepared 只将删除成功的项送入下一批，按标签条件删除 SSD 候选。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 保留单项错误，失败的候选可留待后续轮次再处理。
    ops[i].result = removes[i].status();
    // 重放时块已不存在也可成功返回零，此时仍可清理候选，但不重复扣减容量。
    ops[i].numRemoved = ops[i].result.isOK() ? removes[i].result.numChunksRemoved : 0;
  }
  if (testAfterBatchRemove_) [[unlikely]]
    testAfterBatchRemove_(ops);
  // 顶层成功只说明批次已处理，单项失败不会被提升为整批未分派。
  co_return Void{};
}

// 在单链完整表范围内删除一页，调用方按返回标志重复清理。
CoTryTask<ChunkStore::RemoveResult> ChunkStore::removeTableBlobs(Uuid table,
                                                                 flat::ChainId chainId,
                                                                 uint32_t maxResults,
                                                                 const flat::UserInfo &userInfo,
                                                                 Deadline deadline) {
  // 在形成范围之前拒绝无效表身份。
  CO_RETURN_ON_ERROR(validateChunkStoreTable(table, "HDD remove"));
  // 删除上限必须为正，否则重复调用无法推进清理。
  if (maxResults == 0) co_return makeError(StatusCode::kInvalidArg, "HDD remove page size must be positive");
  // 每次清理按当时剩余时间限制写重试预算。
  auto options =
      makeRetryOptionsForDispatch<WriteOptions>(deadline, storageConfig_.retry(), "HDD remove blobs dispatch");
  // 无有效预算或重试配置时直接返回，尚未触及目标范围。
  CO_RETURN_ON_ERROR(options);

  // 每轮重新使用完整表范围，已删除的键不会再占用下一页名额。
  auto [begin, end] = blobIdRange(table);
  // 用指定链和删除数量上限约束本轮操作。
  auto op = blobClient_->createRemoveOp(chainId, begin, end, maxResults);
  // 以调用方身份等待本页逻辑删除结果写回。
  co_await blobClient_->removeChunks({&op, 1}, userInfo, *options);
  // 失败时传播操作状态，不能据此认定该链已经清空。
  if (!op.status()) co_return makeError(op.status());
  // processHddChain 遇到仍有后续却删掉零块时会报错，避免反复提交同一范围。
  co_return RemoveResult{.numRemoved = op.result.numChunksRemoved, .more = op.result.moreChunksInRange};
}

}  // namespace hf3fs::blob_kv
