#pragma once

#include <functional>
#include <span>
#include <vector>

#include "common/net/Client.h"
#include "common/net/RequestOptions.h"
#include "common/serde/MessagePacket.h"
#include "common/utils/Address.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

// 把存储请求交给网络客户端，调用方需让地址、请求及借用的可选参数活到协程使用完毕。
class StorageMessenger {
 public:
  // The network config and anything captured by the policy must outlive this messenger.
  // 借用网络配置并保存策略回调，默认允许无缓冲区风险的请求在超时后保留连接。
  StorageMessenger(
      const hf3fs::net::Client::Config &config,
      std::function<bool()> keepTransportOnNonRdmaTimeout = [] { return true; });

  // 启动底层网络客户端，初始化失败由上层接收并处理。
  Result<Void> start(const std::string &name = "StorageMsgr") { return client_.start(name); }

  // 停止网络客户端并等待其工作线程退出。
  void stopAndJoin() { client_.stopAndJoin(); }

  // 借出网络线程池组，存储客户端可从中选择后台执行器。
  hf3fs::net::ThreadPoolGroup &getThreadPoolGroup() { return client_.tpg(); }

  // 借出拉取接收器，批读发送前由调用方登记目的缓冲区并持有票据。
  net::RDMAPullReceiver &rdmaPullReceiver() const { return client_.rdmaPullReceiver(); }

  // 返回批读响应，调用方须先核对项数并完成可选的 RDMA 拉取，再按请求顺序回填结果。
  CoTryTask<BatchReadRsp> batchRead(const hf3fs::net::AddressList &addresses,
                                    const BatchReadReq &request,
                                    const net::UserRequestOptions *options = nullptr,
                                    serde::Timestamp *timestamp = nullptr);

  // 普通批写逐项调用此接口，组合更新则用一条载荷链发起一次调用。
  CoTryTask<WriteRsp> write(const hf3fs::net::AddressList &addresses,
                            const WriteReq &request,
                            const net::UserRequestOptions *options = nullptr,
                            serde::Timestamp *timestamp = nullptr);

  // 向复制链后继转发更新，响应可携带后继所见的新版链路由。
  CoTryTask<UpdateRsp> update(const hf3fs::net::AddressList &addresses,
                              const UpdateReq &request,
                              const net::UserRequestOptions *options = nullptr,
                              serde::Timestamp *timestamp = nullptr);

  // 查询各链指定范围的末块及长度统计，单项状态随结果返回。
  CoTryTask<QueryLastChunkRsp> queryLastChunk(const hf3fs::net::AddressList &addresses,
                                              const QueryLastChunkReq &request,
                                              const net::UserRequestOptions *options = nullptr,
                                              serde::Timestamp *timestamp = nullptr);

  // 按范围返回删除状态和已删块数，某范围中途失败时仍可能报告已删进度。
  CoTryTask<RemoveChunksRsp> removeChunks(const hf3fs::net::AddressList &addresses,
                                          const RemoveChunksReq &request,
                                          const net::UserRequestOptions *options = nullptr,
                                          serde::Timestamp *timestamp = nullptr);

  // 批量调整块长度，每项可单独指定是否只允许扩展。
  CoTryTask<TruncateChunksRsp> truncateChunks(const hf3fs::net::AddressList &addresses,
                                              const TruncateChunksReq &request,
                                              const net::UserRequestOptions *options = nullptr,
                                              serde::Timestamp *timestamp = nullptr);

  // 获取节点各存储路径的容量、空闲量和关联目标。
  CoTryTask<SpaceInfoRsp> querySpaceInfo(const hf3fs::net::AddressList &addresses,
                                         const SpaceInfoReq &request,
                                         const net::UserRequestOptions *options = nullptr,
                                         serde::Timestamp *timestamp = nullptr);

  // 发起副本同步，返回元数据或接收拉取结果所需的信息。
  CoTryTask<TargetSyncInfo> syncStart(const hf3fs::net::AddressList &addresses,
                                      const SyncStartReq &request,
                                      const net::UserRequestOptions *options = nullptr,
                                      serde::Timestamp *timestamp = nullptr);

  // 按目标和扫描边界读取一页同步所需的块信息。
  CoTryTask<SyncChunkPage> syncScan(const hf3fs::net::AddressList &addresses,
                                    const SyncScanReq &request,
                                    const net::UserRequestOptions *options = nullptr,
                                    serde::Timestamp *timestamp = nullptr);

  // 通知对端该版本链已同步完成，调用方还须检查 result.lengthInfo，成功值为零字节。
  CoTryTask<SyncDoneRsp> syncDone(const hf3fs::net::AddressList &addresses,
                                  const SyncDoneReq &request,
                                  const net::UserRequestOptions *options = nullptr,
                                  serde::Timestamp *timestamp = nullptr);

  // 请求在指定磁盘创建目标，是否接受已有目标由请求决定。
  CoTryTask<CreateTargetRsp> createTarget(const hf3fs::net::AddressList &addresses,
                                          const CreateTargetReq &request,
                                          const net::UserRequestOptions *options = nullptr,
                                          serde::Timestamp *timestamp = nullptr);

  // 下线时优先按指定的版本化链定位目标，未指定链才按目标号查找。
  CoTryTask<OfflineTargetRsp> offlineTarget(const hf3fs::net::AddressList &addresses,
                                            const OfflineTargetReq &request,
                                            const net::UserRequestOptions *options = nullptr,
                                            serde::Timestamp *timestamp = nullptr);

  // 请求移除目标，强制标志随请求透传给存储服务。
  CoTryTask<RemoveTargetRsp> removeTarget(const hf3fs::net::AddressList &addresses,
                                          const RemoveTargetReq &request,
                                          const net::UserRequestOptions *options = nullptr,
                                          serde::Timestamp *timestamp = nullptr);

  // 获取该节点的目标列表，供调用方查看各目标状态。
  CoTryTask<QueryTargetsRsp> queryTargets(const hf3fs::net::AddressList &addresses,
                                          const QueryTargetsReq &request,
                                          const net::UserRequestOptions *options = nullptr,
                                          serde::Timestamp *timestamp = nullptr);

  // 启用目标时可同时指定要迁入的链。
  CoTryTask<EnableTargetRsp> enableTarget(const hf3fs::net::AddressList &addresses,
                                          const EnableTargetReq &request,
                                          const net::UserRequestOptions *options = nullptr,
                                          serde::Timestamp *timestamp = nullptr);

  // 按链查询本地目标，块号为空时只查目标，非空时还需单独检查响应中的 meta 结果。
  CoTryTask<QueryChunkRsp> queryChunk(const hf3fs::net::AddressList &addresses,
                                      const QueryChunkReq &request,
                                      const net::UserRequestOptions *options = nullptr,
                                      serde::Timestamp *timestamp = nullptr);

  // 页大小按块数计，零表示忽略起点并请求全量，分页时从上一页的 nextBegin 所指块开始。
  CoTryTask<GetAllChunkMetadataRsp> getAllChunkMetadata(const hf3fs::net::AddressList &addresses,
                                                        const GetAllChunkMetadataReq &request,
                                                        const net::UserRequestOptions *options = nullptr,
                                                        serde::Timestamp *timestamp = nullptr);

  // 各范围分别返回块列表，按时间扫描时取满一页就会提示可能还有后续项。
  CoTryTask<ListChunksRsp> listChunks(const hf3fs::net::AddressList &addresses,
                                      const ListChunksReq &request,
                                      const net::UserRequestOptions *options = nullptr,
                                      serde::Timestamp *timestamp = nullptr);

  // 让单个节点按请求中的链顺序打破同号平局，跨节点归并由客户端完成。
  CoTryTask<MergeQueryChunksRsp> mergeQueryChunks(const hf3fs::net::AddressList &addresses,
                                                  const MergeQueryChunksReq &request,
                                                  const net::UserRequestOptions *options = nullptr,
                                                  serde::Timestamp *timestamp = nullptr);

  // 批量请求存储节点复制块，客户端接收各项结果而无需中转块内容。
  CoTryTask<BatchCopyRsp> batchCopy(const hf3fs::net::AddressList &addresses,
                                    const BatchCopyReq &request,
                                    const net::UserRequestOptions *options = nullptr,
                                    serde::Timestamp *timestamp = nullptr);

  // All RDMA addresses of the node (may be empty); the net layer handles
  // per-address health tracking and failover.
  // 提取全部候选地址，空列表由上层识别为没有可用的 RDMA 接口。
  net::AddressList selectAddresses(const hf3fs::flat::NodeInfo &nodeInfo) const;

 private:
  // 每次创建调用任务时读取策略，回调捕获的配置须保持有效。
  std::function<bool()> keepTransport_;
  // 持有网络客户端，供各方法共用连接、线程池和拉取接收器。
  hf3fs::net::Client client_;
};

}  // namespace hf3fs::storage::client
