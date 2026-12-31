#include "client/storage/blob/StorageClientBlobImpl.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <memory>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/DmaPoolAllocator.h"
#include "common/utils/Result.h"

namespace hf3fs::storage::client::blob {

#ifndef NDEBUG
bool ExecutionContextWrapper::injectDelay = false;
#endif

// 为对象接口组装事务客户端和独立的 DMA 池，实际启动留给 start。
StorageClientBlobImpl::StorageClientBlobImpl(const ClientId &clientId,
                                             const Config &config,
                                             hf3fs::client::ICommonMgmtdClient &mgmtdClient)
    // 基类保存客户端身份和配置，内部事务沿用同一身份。
    : StorageClient(clientId, config),
      // 用对象客户端的池配置约束编码、恢复等操作的临时内存。
      allocator_(config.dma_pool()) {
  // 独占事务客户端，它从外部管理客户端获取路由，再向存储节点发送请求。
  txnClient_ = std::make_unique<txn::StorageClientTxn>(clientId, config, mgmtdClient);
}

// 依次启动底层请求通道、缓冲池和直写 EC 所需的路由监听。
Result<Void> StorageClientBlobImpl::start(folly::Executor::KeepAlive<> executor) {
  XLOGF(INFO, "Starting blob client {}", clientId_);

#ifndef NDEBUG
  testExec_ = executor;
#endif

  // 底层启动失败就返回原错误，此时尚未启动池或注册映射监听。
  RETURN_ON_ERROR(txnClient_->start(executor));
  // 同步等待池启动，但未检查返回值，块大小配置无效时仍会继续注册监听。
  folly::coro::blockingWait(allocator_.start(executor));

  // blob::atomic_concurrent_user_calls is statically zero-initialized; no per-method init needed.

  // 取得事务客户端当前持有的路由快照，供首次构建链映射使用。
  auto routingInfo = getCurrentRoutingInfo();
  // 用已有快照初始化映射，从取快照到注册监听之间发生的变更在这里没有补读。
  updateCrEcMapping(routingInfo);
  // 管理客户端在监听表写锁内按名称插入，同名注册会失败。
  bool addListenerOK = txnClient_->getMgmtdClient().addRoutingInfoListener(
      // 用客户端标识和固定后缀组成停止时可复用的注销键。
      fmt::to_string(clientId_) + "updateCrEcMapping",
      // 回调只借用当前实例，管理客户端持监听表读锁逐个通知新路由。
      [this](auto &&routingInfo) { updateCrEcMapping(routingInfo); });

  // 注册失败时底层客户端已启动且池已尝试初始化，本分支没有就地回滚。
  if (!addListenerOK) {
    XLOGF(CRITICAL, "Failed to add routing info listener with name {}", fmt::to_string(clientId_));
    // 工厂收到启动错误会释放实例，由析构函数调用 stop 收尾。
    return makeError(StorageClientCode::kRoutingError);
  }

  // 监听注册成功即可返回，映射缺失时直写路径还能转走 CR。
  return Void{};
}

// 调用方须先结束在途操作并归还池块，再拆除监听和底层资源。
void StorageClientBlobImpl::stop() {
#ifndef NDEBUG
  testExec_ = {};
#endif

  // 显式停止后析构还会进入这里，已释放的事务客户端不能再解引用。
  if (txnClient_) {
    // 管理客户端取写锁等在途通知退出后按名称删除，即使本实例注册失败也会尝试注销同名监听。
    txnClient_->getMgmtdClient().removeRoutingInfoListener(fmt::to_string(clientId_) + "updateCrEcMapping");
    // 底层另有路由监听，注销后还要停止通信组件并等待它们退出。
    txnClient_->stop();
    // 释放唯一所有权，此后依赖事务客户端的访问器也失效。
    txnClient_.reset();
  }
  // 等待池的后台任务退出，池本身不会替调用方等待在途分配和归还。
  folly::coro::blockingWait(allocator_.stop());
}

// 启动和路由通知共用此入口，按管理端的映射定义更新直写查找表。
void StorageClientBlobImpl::updateCrEcMapping(std::shared_ptr<const hf3fs::client::RoutingInfo> routing) {
  // 原子取得共享快照，比较期间即使其他线程发布新表也能继续引用旧表。
  auto mapping = crEcMapping_.load();
  // 首次加载、上次构建失败或映射定义改变才重建，其他路由变动沿用原表。
  if (!mapping || mapping->needUpdate(routing->raw())) {
    // 在局部展开整张链表，避免读者看到只填了一部分的映射。
    auto newMapping = CrEcMapping::create(routing->raw());
    if (newMapping) {
      // 原子替换共享指针，已取得旧快照的写协程仍可用完它。
      crEcMapping_.store(std::move(*newMapping));
    } else {
      XLOGF(ERR, "failed to create ec cr mapping!");
      // 清空入口后，新取映射的直写请求回退到 CR，下次通知即使定义未变也会重建。
      crEcMapping_.store({});
    }
  }
}

// 为一次对象操作申请一组 DMA 缓冲区，只有慢路径需要通知事务调度器。
CoTryTask<std::unique_ptr<Allocation>> StorageClientBlobImpl::allocateDma(ExecutionContextWrapper &context,
                                                                          std::span<const uint32_t> sizes) {
  // 每段字节数须为正，整组总量不能超过 chunk_bytes，超时只约束排队等配额的阶段。
  auto handle = allocator_.startAlloc(sizes, config_.dma_pool_alloc_timeout());
  // 同步准入失败时没有可等待的句柄，直接把错误传给读写或编码流程。
  CO_RETURN_ON_ERROR(handle);
  // 池中已有可立即交付的块时无需挂起事务。
  if (handle->ready()) {
    // 一次性取走结果交给 Allocation，析构时由它向原池归还块。
    co_return std::make_unique<Allocation>(handle->take(), allocator_);
  }
  // 排队或等新块注册时，队列模式通知收集器先处理其他事务，直调模式只等待分配结果。
  auto result = co_await context.wait(handle->wait());
  // 超时或分配失败沿协程返回，调用方不能继续使用未取得的缓冲区。
  CO_RETURN_ON_ERROR(result);
  // 慢路径也把整组块交给同一个所有者，引用其中切片时须保留它。
  co_return std::make_unique<Allocation>(std::move(*result), allocator_);
}

// 按物理块查询副本状态，保留整次查询和各项应答两层错误。
CoTryTask<std::vector<Result<QueryChunkRsp>>> StorageClientBlobImpl::queryChunk(const QueryChunkReq &req) {
  // 原请求直接交给底层查询，调用方可逐项检查部分失败。
  co_return co_await txnClient_->queryChunk(req);
}

// 从指定链的目标副本读取物理块元数据，分页规则由存储客户端校验。
CoTryTask<ChunkMetaVector> StorageClientBlobImpl::getAllChunkMetadata(const ChainId &chainId,
                                                                      const TargetId &targetId,
                                                                      ChunkId begin,
                                                                      uint32_t batchSize,
                                                                      std::optional<ChunkId> *nextBegin) {
  // 移交本页起点并透传可空的续页输出指针，调用方须让输出位置存活到任务完成。
  return txnClient_->getAllChunkMetadata(chainId, targetId, std::move(begin), batchSize, nextBegin);
}

// 按节点查询空间统计，范围覆盖节点返回的存储信息。
CoTryTask<SpaceInfoRsp> StorageClientBlobImpl::querySpaceInfo(NodeId nodeId) {
  // 等底层按节点路由请求，将响应或错误直接交还调用方。
  co_return co_await txnClient_->querySpaceInfo(nodeId);
}

// 将创建存储目标的控制请求交给指定节点。
CoTryTask<CreateTargetRsp> StorageClientBlobImpl::createTarget(NodeId nodeId, const CreateTargetReq &req) {
  // 原样传递目标参数，创建是否成功以底层应答为准。
  co_return co_await txnClient_->createTarget(nodeId, req);
}

// 请求节点将指定目标下线，保留后续移除的独立操作。
CoTryTask<OfflineTargetRsp> StorageClientBlobImpl::offlineTarget(NodeId nodeId, const OfflineTargetReq &req) {
  // 等待下线应答并向上传递节点拒绝或通信失败。
  co_return co_await txnClient_->offlineTarget(nodeId, req);
}

// 在节点上请求移除目标，区别于按对象范围删除数据。
CoTryTask<RemoveTargetRsp> StorageClientBlobImpl::removeTarget(NodeId nodeId, const RemoveTargetReq &req) {
  // 保留请求中的移除条件，目标状态检查由下层完成。
  co_return co_await txnClient_->removeTarget(nodeId, req);
}

// 获取指定节点的目标信息，供调用方检查目标状态。
CoTryTask<QueryTargetsRsp> StorageClientBlobImpl::queryTargets(NodeId nodeId, const QueryTargetsReq &req) {
  // 透传查询条件和完整应答，不在对象层按链映射筛选。
  co_return co_await txnClient_->queryTargets(nodeId, req);
}

// 请求存储节点启用目标，供控制面推进目标状态。
CoTryTask<EnableTargetRsp> StorageClientBlobImpl::enableTarget(NodeId nodeId, const EnableTargetReq &req) {
  // 返回启用请求本身的结果，路由映射另由管理端通知刷新。
  co_return co_await txnClient_->enableTarget(nodeId, req);
}

}  // namespace hf3fs::storage::client::blob