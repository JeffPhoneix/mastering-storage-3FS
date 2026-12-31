#include "StorageClientImpl.h"
#include "StorageClientInMem.h"
#include "StorageClientTxn.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/monitor/ScopedMetricsWriter.h"
#include "common/net/ib/RDMABuf.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

// 只统计成功取得有效注册句柄的调用次数。
static monitor::CountRecorder iobuf_reg_success_ops{"storage_client.iobuf_reg.success_ops"};
// 注册失败单独计数，便于与上层收到的内存错误对照。
static monitor::CountRecorder iobuf_reg_failed_ops{"storage_client.iobuf_reg.failed_ops"};
// 记录一次用户缓冲区注册调用的耗时，包含失败路径。
static monitor::LatencyRecorder iobuf_reg_latency{"storage_client.iobuf_reg.latency"};
// 按请求的字节数采样，失败的注册也计入分布。
static monitor::DistributionRecorder iobuf_reg_size{"storage_client.iobuf_reg.size"};

// 默认构造的客户端引用这份静态配置，避免保存临时对象的引用。
const StorageClient::Config StorageClient::kDefaultConfig;

// 根据配置创建并启动具体客户端，调用方通过返回的共享指针判断能否使用。
std::shared_ptr<StorageClient> StorageClient::create(ClientId clientId,
                                                     const Config &config,
                                                     hf3fs::client::ICommonMgmtdClient &mgmtdClient,
                                                     folly::Executor::KeepAlive<> executor) {
  // 所有后端共用一个返回槽，未匹配任何类型时保持为空。
  std::shared_ptr<StorageClient> client;

  // RPC 启动时先开消息通道，再读取管理客户端已有的路由并注册监听。
  if (config.implementation_type() == ImplementationType::RPC) {
    // 首份路由缺失或按客户端标识注册监听失败，都会使下方的 start 返回路由错误。
    client = std::make_shared<StorageClientImpl>(clientId, config, mgmtdClient);
  // 内存后端直接在进程内提供块操作。
  } else if (config.implementation_type() == ImplementationType::InMem) {
    client = std::make_shared<StorageClientInMem>(clientId, config, mgmtdClient);
  // Blob 后端负责在链式副本和纠删码数据之间选择读写路径。
  } else if (config.implementation_type() == ImplementationType::Blob) {
    // Blob 启动时等待 DMA 池初始化，但未检查池返回的 Result，工厂只能看到后端上报的错误。
    client = std::make_shared<blob::StorageClientBlobImpl>(clientId, config, mgmtdClient);
  // 事务后端在 RPC 客户端之上提供事务执行能力。
  } else if (config.implementation_type() == ImplementationType::Txn) {
    client = std::make_shared<txn::StorageClientTxn>(clientId, config, mgmtdClient);
  }

  // 未匹配后端时短路跳过启动，启动返回错误也不能向调用方交付实例。
  if (!client || !client->start(executor)) {
    XLOGF(CRITICAL,
          "Failed to create and start storage client of type {}",
          magic_enum::enum_name(config.implementation_type()));
    // 放弃工厂持有的实例，启动错误在这里统一折叠为空指针。
    client.reset();
  }

  // 调用方需先检查指针，再借用客户端发起异步操作。
  return client;
}

// 未覆写跨链归并的后端走此默认实现。
CoTryTask<MergeQueryChunksRsp> StorageClient::mergeQueryChunks(std::span<const ChainId>,
                                                               const ChunkIdRange &,
                                                               const flat::UserInfo &,
                                                               const ReadOptions &) {
  // 直接返回不支持，调用方可据此区分能力缺失与查询结果为空。
  co_return makeError(StatusCode::kNotSupported, "merged range queries require the RPC, Txn or InMem client");
}

// 只构造单块读描述，实际路由和传输方式留给批读阶段决定。
ReadIO StorageClient::createReadIO(ChainId chainId,
                                   const ChunkId &chunkId,
                                   uint32_t offset,
                                   uint32_t length,
                                   uint8_t *data,
                                   IOBuffer *buffer,
                                   void *userCtx) {
  // 读项以零号占位，RPC 组包时才为同一消息中的读项填入共同的请求号。
  return ReadIO{chainId, chunkId, offset, length, data, buffer, userCtx};
}

// 为普通写创建独立操作，写入内容仍由调用方保管。
WriteIO StorageClient::createWriteIO(ChainId chainId,
                                     const ChunkId &chunkId,
                                     uint32_t offset,
                                     uint32_t length,
                                     uint32_t chunkSize,
                                     uint8_t *data,
                                     IOBuffer *buffer,
                                     void *userCtx) {
  // 并发构造只需原子取号，宽松内存序不负责发布写缓冲区内容。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 同一写项重试沿用此编号，PioV 在前置截断部分失败后重建的写项则重新取号。
  return WriteIO{requestId, chainId, chunkId, offset, length, chunkSize, data, buffer, userCtx};
}

// 为带更新标志和标签条件的写操作保留完整请求参数。
WriteIO StorageClient::createWriteIO(ChainId chainId,
                                     const ChunkId &chunkId,
                                     uint32_t offset,
                                     uint32_t length,
                                     uint32_t chunkSize,
                                     uint8_t *data,
                                     IOBuffer *buffer,
                                     UpdateFlags flags,
                                     const ETag &expectedTag,
                                     const ETag &desiredTag,
                                     void *userCtx) {
  // 与普通写共用编号序列，重新构造操作会取得新编号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 将条件和期望写入的新标签交给同一操作，构造时不读取远端旧值。
  return WriteIO{requestId,
                 chainId,
                 chunkId,
                 offset,
                 length,
                 chunkSize,
                 data,
                 buffer,
                 flags,
                 expectedTag,
                 desiredTag,
                 userCtx};
}

// 构造单链末块查询，真正的扫描由后续批量查询触发。
QueryLastChunkOp StorageClient::createQueryOp(ChainId chainId,
                                              ChunkId chunkIdBegin,
                                              ChunkId chunkIdEnd,
                                              uint32_t maxNumChunkIdsToProcess,
                                              void *userCtx) {
  // 将左闭右开的块号范围与本次最多处理的块数一起传给查询。
  return QueryLastChunkOp{chainId, {chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess}, userCtx};
}

// 创建不附带标签和访问时间限制的范围删除操作。
RemoveChunksOp StorageClient::createRemoveOp(ChainId chainId,
                                             ChunkId chunkIdBegin,
                                             ChunkId chunkIdEnd,
                                             uint32_t maxNumChunkIdsToProcess,
                                             void *userCtx) {
  // 删除会改变块状态，构造时即从更新请求共用的计数器取号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // RPC 范围删除按处理上限预留序号，精确单块区间则转成独立的 MultiUpdateIO。
  return RemoveChunksOp{requestId, chainId, {chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess}, userCtx};
}

// 创建只指定旧标签与访问时间上限的条件删除。
RemoveChunksOp StorageClient::createRemoveOp(ChainId chainId,
                                             ChunkId chunkIdBegin,
                                             ChunkId chunkIdEnd,
                                             uint32_t maxNumChunkIdsToProcess,
                                             const ETag &expectedEtag,
                                             uint64_t maxAccessTimestamp,
                                             void *userCtx) {
  // 为整段删除分配请求号，段内各块仍可能分别成功或失败。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 使用默认更新标志，同时将两个删除条件传给操作对象。
  return RemoveChunksOp{requestId,
                        chainId,
                        {chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess},
                        UpdateFlags{},
                        expectedEtag,
                        maxAccessTimestamp,
                        userCtx};
}

// 构造允许调用方同时指定更新标志和删除条件的范围操作。
RemoveChunksOp StorageClient::createRemoveOp(ChainId chainId,
                                             ChunkId chunkIdBegin,
                                             ChunkId chunkIdEnd,
                                             uint32_t maxNumChunkIdsToProcess,
                                             UpdateFlags flags,
                                             const ETag &expectedEtag,
                                             uint64_t maxAccessTimestamp,
                                             void *userCtx) {
  // 与其他删除重载共用原子序列，取号本身不决定服务端执行顺序。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 原样保留标志和条件，交由所选后端检查支持范围。
  return RemoveChunksOp{requestId,
                        chainId,
                        {chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess},
                        flags,
                        expectedEtag,
                        maxAccessTimestamp,
                        userCtx};
}

// 构造修改单块逻辑长度的操作，允许限制为只扩展。
TruncateChunkOp StorageClient::createTruncateOp(ChainId chainId,
                                                const ChunkId &chunkId,
                                                uint32_t chunkLen,
                                                uint32_t chunkSize,
                                                bool onlyExtendChunk,
                                                void *userCtx) {
  // 为这次长度变更分配更新请求号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 分别记录目标长度、块容量和是否禁止缩短已有数据。
  return TruncateChunkOp(requestId, chainId, chunkId, chunkLen, chunkSize, onlyExtendChunk, userCtx);
}

// 创建按块号扫描元数据的一页请求。
ListChunksOp StorageClient::createListChunksOp(ChainId chainId,
                                               ChunkId chunkIdBegin,
                                               ChunkId chunkIdEnd,
                                               uint32_t maxNumChunkIdsToProcess,
                                               void *userCtx) {
  // 将页大小与两个端点保存在一起，下一页边界由调用方根据结果推进。
  return ListChunksOp(chainId, {chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess}, userCtx);
}

// 创建按修改时间枚举链式副本块的请求。
ListChunksOp StorageClient::createListCRChunksByTimestampOp(ChainId chainId,
                                                            TimestampRange range,
                                                            uint32_t maxNumChunkIdsToProcess,
                                                            void *userCtx) {
  // 续页沿用原结束时间，从上页末项的修改时间和块号之后继续，避免漏掉同一时刻的其他块。
  return ListChunksOp(chainId, range, maxNumChunkIdsToProcess, userCtx);
}

// 创建迁移用的目标块写入操作，数据来源由有序的源片段描述。
CopyIO StorageClient::createCopyIO(ChainId chainId,
                                   ChunkId chunkId,
                                   uint32_t chunkSize,
                                   std::vector<SourceChunk> sourceChunks,
                                   void *userCtx) {
  // 复制会写目标块，因此也从更新请求序列取号。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 将源片段列表移入操作，异步提交时无需再借用调用方的容器。
  return CopyIO(requestId, chainId, chunkId, chunkSize, std::move(sourceChunks), userCtx);
}

// 为调用方已有的内存建立 RDMA 注册，原始内存仍由调用方释放。
Result<IOBuffer> StorageClient::registerIOBuffer(uint8_t *buf, size_t len) {
  // 作用域结束时记录延迟，成功和失败返回都经过该析构点。
  monitor::ScopedLatencyWriter latencyWriter(iobuf_reg_latency);
  // 在尝试注册前记录申请字节数，统计中保留失败样本。
  iobuf_reg_size.addSample(len);

  // 底层为设备注册用户地址，注册出错时返回无效句柄并清理已注册部分。
  auto rdmabuf = hf3fs::net::RDMABuf::createFromUserBuffer(buf, len);

  // valid 只检查本地是否持有注册对象，远端访问描述要到组包时才生成。
  if (rdmabuf.valid()) {
    // 每次注册成功只计一次，与涉及的设备数无关。
    iobuf_reg_success_ops.addSample(1);
    // 共享底层注册的生命周期，最后一个本地引用释放后才注销内存。
    return IOBuffer{rdmabuf};
  } else {
    // 无效句柄只计入失败次数，不交给读写操作。
    iobuf_reg_failed_ops.addSample(1);
    // 将底层注册失败转换为存储客户端的内存错误。
    return makeError(StorageClientCode::kMemoryError);
  }
}

}  // namespace hf3fs::storage::client
