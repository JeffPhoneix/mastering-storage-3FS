#pragma once

#include <folly/Likely.h>

#include "common/serde/CallContext.h"
#include "common/utils/Coroutine.h"
#include "fbs/storage/Common.h"
#include "fbs/storage/Service.h"
#include "storage/service/StorageOperator.h"

namespace hf3fs::storage {

// 将存储协议的方法绑定到服务协程，在操作器外统一采集排队和请求结果。
class StorageService : public serde::ServiceWrapper<StorageService, storage::StorageSerde> {
 public:
  // 从服务组件借用同一个操作器，所有方法共享其目标表和并发限制。
  StorageService(StorageOperator &storageOperator)
      // 保存引用而不复制操作器，服务处理请求期间组件必须存活。
      : storageOperator_(storageOperator) {}

  // 批量读按请求顺序返回各项状态，数据可内联或经独立的 RDMA 路径传输。
  CoTryTask<BatchReadRsp> batchRead(serde::CallContext &ctx, const BatchReadReq &req);

  // 接收客户端写，调用方还需检查响应链表中各项的长度或错误。
  CoTryTask<WriteRsp> write(serde::CallContext &ctx, const WriteReq &req);

  // 接收副本更新，版本不匹配时响应可能同时携带失败结果和较新链路由。
  CoTryTask<UpdateRsp> update(serde::CallContext &ctx, const UpdateReq &req);

  // 按查询范围返回末块、累计长度和是否还有更多块等信息。
  CoTryTask<QueryLastChunkRsp> queryLastChunk(serde::CallContext &ctx, const QueryLastChunkReq &req);

  // 按输入顺序返回各块的截断结果，调用成功仍需检查每项状态。
  CoTryTask<TruncateChunksRsp> truncateChunks(serde::CallContext &ctx, const TruncateChunksReq &req);

  // 每个范围单独返回已删块数、状态及是否还有后续块，某一范围失败后仍会处理下一范围。
  CoTryTask<RemoveChunksRsp> removeChunks(serde::CallContext &ctx, const RemoveChunksReq &req);

  // 为前驱提供同步起始信息，元数据可通过拉取协议传送。
  CoTryTask<TargetSyncInfo> syncStart(serde::CallContext &ctx, const SyncStartReq &req);

  // 按给定边界和已提交块数量上限读取一页同步信息。
  CoTryTask<SyncChunkPage> syncScan(serde::CallContext &ctx, const SyncScanReq &req);

  // 成功表示接收端已按链版本发布本地 UPTODATE 状态，公开状态仍由管理路由决定。
  CoTryTask<SyncDoneRsp> syncDone(serde::CallContext &ctx, const SyncDoneReq &req);

  // 返回各磁盘空间信息和所匹配的用户限流规则索引。
  CoTryTask<SpaceInfoRsp> spaceInfo(serde::CallContext &ctx, const SpaceInfoReq &req);

  // 先校验管理身份，再请求本地存储创建目标。
  CoTryTask<CreateTargetRsp> createTarget(serde::CallContext &ctx, const CreateTargetReq &req);

  // 授权后按链或目标定位待离线对象，发布前可再次检查请求期限。
  CoTryTask<OfflineTargetRsp> offlineTarget(serde::CallContext &ctx, const OfflineTargetReq &req);

  // 授权后校验不可恢复离线状态及剩余引用，再移除目标。
  CoTryTask<RemoveTargetRsp> removeTarget(serde::CallContext &ctx, const RemoveTargetReq &req);

  // 从单个快照返回目标列表，清除进程内的存储对象引用。
  CoTryTask<QueryTargetsRsp> queryTargets(serde::CallContext &ctx, const QueryTargetsReq &req);

  // 先发布启用决定再等待目标就绪，可指定目的链，等待超时不会撤销已发布的决定。
  CoTryTask<EnableTargetRsp> enableTarget(serde::CallContext &ctx, const EnableTargetReq &req);

  // 按磁盘和块大小返回引擎空间与分组统计。
  CoTryTask<ChunkEngineUsageRsp> chunkEngineUsage(serde::CallContext &ctx, const ChunkEngineUsageReq &req);

  // 按链号查目标，指定块的元数据查询即使失败，响应仍可携带目标信息。
  CoTryTask<QueryChunkRsp> queryChunk(serde::CallContext &ctx, const QueryChunkReq &req);

  // 获取目标块元数据，页大小为零时走非分页路径。
  CoTryTask<GetAllChunkMetadataRsp> getAllChunkMetadata(serde::CallContext &ctx, const GetAllChunkMetadataReq &req);

  // 按块号或时间范围列出块，按输入下标保留结果。
  CoTryTask<ListChunksRsp> listChunks(serde::CallContext &ctx, const ListChunksReq &req);

  // 在同一目标快照上跨不同链合并查询，并给返回块标明来源链。
  CoTryTask<MergeQueryChunksRsp> mergeQueryChunks(serde::CallContext &ctx, const MergeQueryChunksReq &req);

  // 按序执行复制，通道锁定后将相应错误传给本批剩余项。
  CoTryTask<BatchCopyRsp> batchCopy(serde::CallContext &ctx, const BatchCopyReq &req);

 private:
  // 有服务端时间戳时采集批量读排队耗时。
  void reportReadQueueLatency(serde::CallContext &ctx);
  // 将客户端写和链上更新的排队耗时归入同一指标。
  void reportUpdateQueueLatency(serde::CallContext &ctx);
  // 为其余接口采集公共排队指标，包含实际使用同步池的方法。
  void reportDefaultQueueLatency(serde::CallContext &ctx);

 private:
  // 引用由组件集合持有，网络组退出后服务不再通过它发起操作。
  StorageOperator &storageOperator_;
};

}  // namespace hf3fs::storage
