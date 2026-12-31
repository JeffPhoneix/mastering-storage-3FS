#include "StorageMessenger.h"

#include <algorithm>
#include <boost/core/ignore_unused.hpp>
#include <concepts>

#include "RpcRdmaSafety.h"
#include "common/serde/ClientContext.h"
#include "common/serde/Service.h"
#include "common/utils/RobinHood.h"
#include "fbs/storage/Common.h"
#include "fbs/storage/Service.h"

namespace hf3fs::storage::client {

// 将超时策略与网络客户端绑定，普通请求和更新请求可使用不同的网络配置。
StorageMessenger::StorageMessenger(const hf3fs::net::Client::Config &config,
                                   std::function<bool()> keepTransportOnNonRdmaTimeout)
    // 移入回调本身，后续每次投递再读取开关值。
    : keepTransport_(std::move(keepTransportOnNonRdmaTimeout)),
      // 用外部配置构造客户端，网络线程由 start 另行启动。
      client_(config) {}

// 由请求类型和实际载荷决定超时连接策略，再等待指定的序列化 RPC 返回。
template <typename Req, typename Rsp, auto rpcMethod>
CoTryTask<Rsp> callSerdeRpcMethod(hf3fs::net::Client &client,
                                  bool keepTransportOnNonRdmaTimeout,
                                  const hf3fs::net::AddressList &addresses,
                                  const Req &request,
                                  const net::UserRequestOptions *options,
                                  serde::Timestamp *timestamp) {
  // SAFETY: developers changing storage RPC fields (including nested payloads),
  // transfer modes, or server-side buffer access must review this policy and its
  // timeout tests. A request may keep its connection only if it exposes no caller
  // buffer to unprotected one-sided RDMA after timeout. Check every chained IO;
  // a new remote buffer in a currently message-only request needs a fence too.
  // Decide from the wire payload, not transmission hints or global client options.
  // Unknown request types retain the conservative RDMA lifetime fence.
  // 标记拉取或写前核验协议，关闭普通消息的连接复用优化时仍沿用这些协议的超时策略。
  bool protectedProtocol = false;
  // 未识别的请求默认要求超时关闭连接，防止返回后对端仍单边访问调用方内存。
  bool needsFence = true;
  // If read/write protocols gain another RDMA field, update the value-level
  // checks too: existing inline fields do not make the new descriptor safe.
  // 批读要看每个目的缓冲区，批次级的传输标志无法排除混合模式。
  if constexpr (std::same_as<Req, BatchReadReq>) {
    // Even a zero-length remote buffer is conservatively treated as exposed.
    // Pull requests clear all legacy remote buffers and protect their own lifetime.
    // 任一读项仍允许服务端直接写入，就要保护整个请求的缓冲区。
    needsFence = std::any_of(request.payloads.begin(), request.payloads.end(), [](const auto &io) {
      // 有效性只看远端地址是否非零，即使长度为零也按已暴露处理。
      return io.rdmabuf.valid();
    });
    // 拉取票据有效且所有旧式描述符都已清空，才完全由拉取协议管理生命周期。
    protectedProtocol = request.rdmaPull.valid() && !needsFence;
  // 客户端写和副本转发共用链式载荷，服务端可能从发送方读取数据。
  } else if constexpr (std::same_as<Req, WriteReq> || std::same_as<Req, UpdateReq>) {
    // 先按载荷判断是否可能发生远端读，随后再检查整条请求是否启用了写前核验。
    needsFence = false;
    // 从首项沿 next 走到链尾，前面的内联写不能替后面的写排除风险。
    for (const auto *io = &request.payload; io; io = io->next.get()) {
      // Matches StorageOperator's RDMA Read path. Do not trust rdmabuf.valid()
      // or INLINEXMIT_ONLY here: missing inline data still selects that path.
      // 删除、截断、扩展和提交本身不要求从发送方读取写入数据。
      const bool metadataOnly = io->isRemove() || io->isTruncate() || io->isExtend() || io->isCommit();
      // 读锁等未列出的操作保守处理，非空写缺少内联数据时服务端会走远端读取路径。
      if ((!io->isWrite() && !metadataOnly) || (io->isWrite() && io->length != 0 && io->inlinebuf.data.empty())) {
        // 只要一项存在风险，就要求超时时关闭整条传输连接。
        needsFence = true;
        // 后续项无法抵消已经发现的风险，结束扫描。
        break;
      }
    }
    // Preserve the existing protocol-specific exemption; this flag is not a
    // classification of whether the request transfers data.
    // handleUpdate 持有整批块锁并完成所需的 RDMA 读后，才按原报文编号反查发送方是否仍在等待。
    if (BITFLAGS_CONTAIN(request.featureFlags, FeatureFlags::CHECK_RDMA_BUFFER)) {
      // 反查失败或原请求已不在等待时，服务端在修改任何块之前拒绝整批。
      needsFence = false;
      // 标明这是独立受保护的协议，关闭普通消息优化时仍保留原行为。
      protectedProtocol = true;
    }
  // 仅为显式列出的请求放宽超时策略，新增 RPC 默认仍走关闭连接路径。
  } else if constexpr (std::same_as<Req, QueryLastChunkReq> || std::same_as<Req, RemoveChunksReq> ||
                       std::same_as<Req, TruncateChunksReq> || std::same_as<Req, SpaceInfoReq> ||
                       std::same_as<Req, SyncStartReq> || std::same_as<Req, SyncScanReq> ||
                       std::same_as<Req, SyncDoneReq> || std::same_as<Req, CreateTargetReq> ||
                       std::same_as<Req, OfflineTargetReq> || std::same_as<Req, RemoveTargetReq> ||
                       std::same_as<Req, EnableTargetReq> || std::same_as<Req, QueryChunkReq> ||
                       std::same_as<Req, QueryTargetsReq> || std::same_as<Req, GetAllChunkMetadataReq> ||
                       std::same_as<Req, ListChunksReq> || std::same_as<Req, MergeQueryChunksReq> ||
                       std::same_as<Req, BatchCopyReq>) {
    // Adding RDMA fields (including nested fields) requires removing the request
    // from this unconditional exemption or implementing a reviewed value-level
    // policy. Never weaken the static check just to keep an RPC exempt.
    // 编译期递归核对请求字段，新增远端描述符或无法证明安全的类型会阻止编译。
    static_assert(detail::definitelyNoRdmaRemoteBuffer<Req>(),
                  "Message-only RPC may contain RDMA buffers: remove its exemption or add a reviewed timeout policy");
    // These requests expose no caller buffers. syncStart's optional pull has
    // its own lifetime protection; batchCopy moves data between storage nodes.
    // 这些请求未携带调用方的远端缓冲区描述符，是否保留连接还要看下面的复用开关。
    needsFence = false;
  }
  // 同步启动既可直接返回元数据，也可以另走受保护的拉取流程。
  if constexpr (std::same_as<Req, SyncStartReq>) {
    // 有效拉取请求保留原有超时策略，普通同步启动仍受回退开关控制。
    protectedProtocol = request.rdmaPull.valid();
  }
  // The rollback switch affects only the new safe-request optimization. Existing
  // protected protocols retain their timeout behavior; unsafe requests still close.
  // 禁用复用优化时，除独立受保护的协议外，所有请求超时都要求关闭连接。
  if (!keepTransportOnNonRdmaTimeout && !protectedProtocol) needsFence = true;
  // Own the options across the nested coroutine and never mutate the caller's
  // options. In particular, a caller cannot disable a required legacy fence.
  // 在协程帧中复制调用选项，未提供时构造默认覆盖项，避免改动调用方对象。
  auto requestOptions = options ? *options : net::UserRequestOptions{};
  // 覆盖调用方选项，等待响应超时且已绑定传输时，置位会等待 closeIB 并降低该地址优先级。
  // 清除此位仍会触发连接检查，超时错误照常返回。
  requestOptions.closeTransportOnTimeout = needsFence;
  // 后续序列化和错误日志统一读取本次调用持有的副本。
  options = &requestOptions;
  // 将候选地址交给网络层建立调用上下文，由其选择健康连接。
  auto clientCtx = client.serdeCtx(addresses);

  // These control RPCs check expiry on the server even when the caller does not collect timing metrics.
  // 为没有传入计时对象的控制请求预留跨挂起点有效的时间戳。
  serde::Timestamp controlTimestamp;
  // ClientContext 将超时换算为微秒写入报文，服务端从本地收包时刻起算，只有正值才启用过期判断。
  if constexpr (std::same_as<Req, SyncStartReq> || std::same_as<Req, SyncScanReq> || std::same_as<Req, SyncDoneReq> ||
                std::same_as<Req, OfflineTargetReq> || std::same_as<Req, GetAllChunkMetadataReq>) {
    // 仅在缺省时借用局部对象，保留调用方读取时间戳的机会。
    if (!timestamp) timestamp = &controlTimestamp;
  }
  // 获取连接和等待响应各用一次完整超时，报文交给网络层后才为响应等待项设置定时器。
  auto packedRsp = co_await rpcMethod(clientCtx, request, options, timestamp);

  // 外层调用失败时没有可分发的业务响应，保留原始错误供上层决定是否重试。
  if (!packedRsp) {
    // 后继转发有单独的准入错误分类，其他方法仍走统一报错路径。
    if constexpr (std::same_as<Req, UpdateReq>) {
      // 读取返回码区分请求被拒和普通通信故障。
      const auto code = packedRsp.error().code();
      // 拒绝访问、拒收和过期都跳过通用错误日志，带宽限流仅在来源为重同步时跳过。
      if (code == StatusCode::kAccessDenied || code == RPCCode::kRequestRefused || code == RPCCode::kRequestExpired ||
          (request.options.fromResyncWorker && code == StorageClientCode::kBandwidthThrottled)) {
        // 转发层会把同一错误写入每个结果，是否重试仍由转发层决定。
        co_return packedRsp;
      }
    }
    // 日志优先显示本次指定的超时，缺省时取网络客户端配置。
    auto timeout = options && options->timeout ? options->timeout.value() : client.options()->timeout;
    XLOGF(ERR,
          "RPC communication error: {}, request: {}, timeout: {}, peer address: {}",
          packedRsp.error(),
          fmt::ptr(&request),
          timeout,
          addresses);
    // 记录诊断信息后把原错误交还调用者，本层不重新投递。
    co_return makeError(packedRsp.error());
  }

  // 外层成功只交付响应对象，逐项状态、长度和校验仍由上层检查。
  co_return packedRsp;
}

// 为一次批读绑定读请求与响应类型，保留全部读项供超时策略检查。
CoTryTask<BatchReadRsp> StorageMessenger::batchRead(const hf3fs::net::AddressList &addresses,
                                                    const BatchReadReq &request,
                                                    const net::UserRequestOptions *options,
                                                    serde::Timestamp *timestamp) {
  // 将批读交给统一调用协程，返回后由发送方核对结果数并完成可能的拉取。
  return callSerdeRpcMethod<BatchReadReq,
                            BatchReadRsp,
                            hf3fs::storage::StorageSerde<>::batchRead<serde::ClientContext>>(client_,
                                                                                             // 在创建任务时读取本次复用策略，挂起期间不再重新取值。
                                                                                             keepTransport_(),
                                                                                             addresses,
                                                                                             request,
                                                                                             options,
                                                                                             timestamp);
}

// 普通批写在 sendWriteRequestsSequentially 中等本项成功才发下一项，失败后本轮不再投递尾项。
CoTryTask<WriteRsp> StorageMessenger::write(const hf3fs::net::AddressList &addresses,
                                            const WriteReq &request,
                                            const net::UserRequestOptions *options,
                                            serde::Timestamp *timestamp) {
  // 组合更新也走此入口，调用方要求结果链与载荷等长，且不接受部分成功。
  return callSerdeRpcMethod<WriteReq, WriteRsp, hf3fs::storage::StorageSerde<>::write<serde::ClientContext>>(
      client_,
      keepTransport_(),
      addresses,
      request,
      options,
      timestamp);
}

// 复制链转发方通过此入口向后继提交已有版本信息的更新。
CoTryTask<UpdateRsp> StorageMessenger::update(const hf3fs::net::AddressList &addresses,
                                              const UpdateReq &request,
                                              const net::UserRequestOptions *options,
                                              serde::Timestamp *timestamp) {
  // 绑定后继更新方法，让转发方在返回后核对结果链长度及提交版本。
  return callSerdeRpcMethod<UpdateReq, UpdateRsp, hf3fs::storage::StorageSerde<>::update<serde::ClientContext>>(
      client_,
      keepTransport_(),
      addresses,
      request,
      options,
      timestamp);
}

// 将上层已按节点组好的末块查询批次投递给存储服务。
CoTryTask<QueryLastChunkRsp> StorageMessenger::queryLastChunk(const hf3fs::net::AddressList &addresses,
                                                              const QueryLastChunkReq &request,
                                                              const net::UserRequestOptions *options,
                                                              serde::Timestamp *timestamp) {
  // 选用末块查询方法，保留各范围的统计和错误供批次完成逻辑分发。
  return callSerdeRpcMethod<QueryLastChunkReq,
                            QueryLastChunkRsp,
                            hf3fs::storage::StorageSerde<>::queryLastChunk<serde::ClientContext>>(client_,
                                                                                                  keepTransport_(),
                                                                                                  addresses,
                                                                                                  request,
                                                                                                  options,
                                                                                                  timestamp);
}

// 投递范围删除请求，删除进度保存在各自的响应项中。
CoTryTask<RemoveChunksRsp> StorageMessenger::removeChunks(const hf3fs::net::AddressList &addresses,
                                                          const RemoveChunksReq &request,
                                                          const net::UserRequestOptions *options,
                                                          serde::Timestamp *timestamp) {
  // 交给删除接口执行本轮范围操作，后续是否继续由上层根据结果判断。
  return callSerdeRpcMethod<RemoveChunksReq,
                            RemoveChunksRsp,
                            hf3fs::storage::StorageSerde<>::removeChunks<serde::ClientContext>>(client_,
                                                                                                keepTransport_(),
                                                                                                addresses,
                                                                                                request,
                                                                                                options,
                                                                                                timestamp);
}

// 将多项块长度变更送往对应存储节点。
CoTryTask<TruncateChunksRsp> StorageMessenger::truncateChunks(const hf3fs::net::AddressList &addresses,
                                                              const TruncateChunksReq &request,
                                                              const net::UserRequestOptions *options,
                                                              serde::Timestamp *timestamp) {
  // 绑定截断接口，原样传递每项的目标长度和只扩展约束。
  return callSerdeRpcMethod<TruncateChunksReq,
                            TruncateChunksRsp,
                            hf3fs::storage::StorageSerde<>::truncateChunks<serde::ClientContext>>(client_,
                                                                                                  keepTransport_(),
                                                                                                  addresses,
                                                                                                  request,
                                                                                                  options,
                                                                                                  timestamp);
}

// 通过候选地址查询一个存储节点的空间信息。
CoTryTask<SpaceInfoRsp> StorageMessenger::querySpaceInfo(const hf3fs::net::AddressList &addresses,
                                                         const SpaceInfoReq &request,
                                                         const net::UserRequestOptions *options,
                                                         serde::Timestamp *timestamp) {
  // 将客户端查询映射到服务端 spaceInfo 方法，保留请求中的强制刷新选项。
  return callSerdeRpcMethod<SpaceInfoReq,
                            SpaceInfoRsp,
                            hf3fs::storage::StorageSerde<>::spaceInfo<serde::ClientContext>>(client_,
                                                                                             keepTransport_(),
                                                                                             addresses,
                                                                                             request,
                                                                                             options,
                                                                                             timestamp);
}

// 为重同步工作线程向对端请求初始元数据。
CoTryTask<TargetSyncInfo> StorageMessenger::syncStart(const hf3fs::net::AddressList &addresses,
                                                      const SyncStartReq &request,
                                                      const net::UserRequestOptions *options,
                                                      serde::Timestamp *timestamp) {
  // 绑定同步启动方法，拉取请求由公共逻辑单独判定超时保护方式。
  return callSerdeRpcMethod<SyncStartReq,
                            TargetSyncInfo,
                            hf3fs::storage::StorageSerde<>::syncStart<serde::ClientContext>>(client_,
                                                                                             keepTransport_(),
                                                                                             addresses,
                                                                                             request,
                                                                                             options,
                                                                                             timestamp);
}

// 将同步范围和当前扫描边界提交给对端。
CoTryTask<SyncChunkPage> StorageMessenger::syncScan(const hf3fs::net::AddressList &addresses,
                                                    const SyncScanReq &request,
                                                    const net::UserRequestOptions *options,
                                                    serde::Timestamp *timestamp) {
  // 请求单页结果，下一次扫描从何处继续由同步工作线程决定。
  return callSerdeRpcMethod<SyncScanReq, SyncChunkPage, hf3fs::storage::StorageSerde<>::syncScan<serde::ClientContext>>(
      client_,
      keepTransport_(),
      addresses,
      request,
      options,
      timestamp);
}

// 将指定链版本的同步完成通知送往对端。
CoTryTask<SyncDoneRsp> StorageMessenger::syncDone(const hf3fs::net::AddressList &addresses,
                                                  const SyncDoneReq &request,
                                                  const net::UserRequestOptions *options,
                                                  serde::Timestamp *timestamp) {
  // 调用同步收尾方法，保留对端返回的操作状态供工作线程核对。
  return callSerdeRpcMethod<SyncDoneReq, SyncDoneRsp, hf3fs::storage::StorageSerde<>::syncDone<serde::ClientContext>>(
      client_,
      keepTransport_(),
      addresses,
      request,
      options,
      timestamp);
}

// 向选定节点提交目标创建参数。
CoTryTask<CreateTargetRsp> StorageMessenger::createTarget(const hf3fs::net::AddressList &addresses,
                                                          const CreateTargetReq &request,
                                                          const net::UserRequestOptions *options,
                                                          serde::Timestamp *timestamp) {
  // 绑定创建接口，磁盘选择和已有目标的处理策略随请求一起编码。
  return callSerdeRpcMethod<CreateTargetReq,
                            CreateTargetRsp,
                            hf3fs::storage::StorageSerde<>::createTarget<serde::ClientContext>>(client_,
                                                                                                keepTransport_(),
                                                                                                addresses,
                                                                                                request,
                                                                                                options,
                                                                                                timestamp);
}

// 针对指定目标发出下线请求。
CoTryTask<OfflineTargetRsp> StorageMessenger::offlineTarget(const hf3fs::net::AddressList &addresses,
                                                            const OfflineTargetReq &request,
                                                            const net::UserRequestOptions *options,
                                                            serde::Timestamp *timestamp) {
  // 走带过期检查所需时间戳的下线路径，传递可选的链版本信息。
  return callSerdeRpcMethod<OfflineTargetReq,
                            OfflineTargetRsp,
                            hf3fs::storage::StorageSerde<>::offlineTarget<serde::ClientContext>>(client_,
                                                                                                 keepTransport_(),
                                                                                                 addresses,
                                                                                                 request,
                                                                                                 options,
                                                                                                 timestamp);
}

// 将移除目标的请求发往持有该目标的节点。
CoTryTask<RemoveTargetRsp> StorageMessenger::removeTarget(const hf3fs::net::AddressList &addresses,
                                                          const RemoveTargetReq &request,
                                                          const net::UserRequestOptions *options,
                                                          serde::Timestamp *timestamp) {
  // 选择移除接口，保留用户身份和强制选项供对端判断。
  return callSerdeRpcMethod<RemoveTargetReq,
                            RemoveTargetRsp,
                            hf3fs::storage::StorageSerde<>::removeTarget<serde::ClientContext>>(client_,
                                                                                                keepTransport_(),
                                                                                                addresses,
                                                                                                request,
                                                                                                options,
                                                                                                timestamp);
}

// 将目标启用及可选的链变更放在一次请求中发送。
CoTryTask<EnableTargetRsp> StorageMessenger::enableTarget(const hf3fs::net::AddressList &addresses,
                                                          const EnableTargetReq &request,
                                                          const net::UserRequestOptions *options,
                                                          serde::Timestamp *timestamp) {
  // 绑定启用接口，未指定新链时不在投递层补写链号。
  return callSerdeRpcMethod<EnableTargetReq,
                            EnableTargetRsp,
                            hf3fs::storage::StorageSerde<>::enableTarget<serde::ClientContext>>(client_,
                                                                                                keepTransport_(),
                                                                                                addresses,
                                                                                                request,
                                                                                                options,
                                                                                                timestamp);
}

// 查询当前节点上指定链的一个块，多个副本由上层分别访问。
CoTryTask<QueryChunkRsp> StorageMessenger::queryChunk(const hf3fs::net::AddressList &addresses,
                                                      const QueryChunkReq &request,
                                                      const net::UserRequestOptions *options,
                                                      serde::Timestamp *timestamp) {
  // 返回包含目标信息和元数据查询结果的响应，块级错误仍保留在响应内。
  return callSerdeRpcMethod<QueryChunkReq,
                            QueryChunkRsp,
                            hf3fs::storage::StorageSerde<>::queryChunk<serde::ClientContext>>(client_,
                                                                                              keepTransport_(),
                                                                                              addresses,
                                                                                              request,
                                                                                              options,
                                                                                              timestamp);
}

// 为调用者读取单个节点持有的目标集合。
CoTryTask<QueryTargetsRsp> StorageMessenger::queryTargets(const hf3fs::net::AddressList &addresses,
                                                          const QueryTargetsReq &request,
                                                          const net::UserRequestOptions *options,
                                                          serde::Timestamp *timestamp) {
  // 绑定目标枚举方法，服务端从本节点取得列表，无需逐目标发送请求。
  return callSerdeRpcMethod<QueryTargetsReq,
                            QueryTargetsRsp,
                            hf3fs::storage::StorageSerde<>::queryTargets<serde::ClientContext>>(client_,
                                                                                                keepTransport_(),
                                                                                                addresses,
                                                                                                request,
                                                                                                options,
                                                                                                timestamp);
}

// 按目标读取全量元数据或由起点限定的一页。
CoTryTask<GetAllChunkMetadataRsp> StorageMessenger::getAllChunkMetadata(const hf3fs::net::AddressList &addresses,
                                                                        const GetAllChunkMetadataReq &request,
                                                                        const net::UserRequestOptions *options,
                                                                        serde::Timestamp *timestamp) {
  // StorageClientImpl 允许首请求收到旧端的全量响应，续页遇到全量响应则返回不支持。
  return callSerdeRpcMethod<GetAllChunkMetadataReq,
                            GetAllChunkMetadataRsp,
                            hf3fs::storage::StorageSerde<>::getAllChunkMetadata<serde::ClientContext>>(client_,
                                                                                                       keepTransport_(),
                                                                                                       addresses,
                                                                                                       request,
                                                                                                       options,
                                                                                                       timestamp);
}

// 将按节点聚集的范围查询投递到各链独立列举的接口。
CoTryTask<ListChunksRsp> StorageMessenger::listChunks(const hf3fs::net::AddressList &addresses,
                                                      const ListChunksReq &request,
                                                      const net::UserRequestOptions *options,
                                                      serde::Timestamp *timestamp) {
  // 返回逐操作的块列表，调用方按原操作次序接收各自的范围进度。
  return callSerdeRpcMethod<ListChunksReq,
                            ListChunksRsp,
                            hf3fs::storage::StorageSerde<>::listChunks<serde::ClientContext>>(client_,
                                                                                              keepTransport_(),
                                                                                              addresses,
                                                                                              request,
                                                                                              options,
                                                                                              timestamp);
}

// 请求节点先归并本地链的范围结果，减少跨节点汇总前的返回量。
CoTryTask<MergeQueryChunksRsp> StorageMessenger::mergeQueryChunks(const hf3fs::net::AddressList &addresses,
                                                                  const MergeQueryChunksReq &request,
                                                                  const net::UserRequestOptions *options,
                                                                  serde::Timestamp *timestamp) {
  // 保留请求中的链顺序和全局条数上限，客户端会复核响应顺序与来源。
  return callSerdeRpcMethod<MergeQueryChunksReq,
                            MergeQueryChunksRsp,
                            hf3fs::storage::StorageSerde<>::mergeQueryChunks<serde::ClientContext>>(client_,
                                                                                                    keepTransport_(),
                                                                                                    addresses,
                                                                                                    request,
                                                                                                    options,
                                                                                                    timestamp);
}

// 将复制操作列表交给存储节点执行。
CoTryTask<BatchCopyRsp> StorageMessenger::batchCopy(const hf3fs::net::AddressList &addresses,
                                                    const BatchCopyReq &request,
                                                    const net::UserRequestOptions *options,
                                                    serde::Timestamp *timestamp) {
  // 发送复制描述并等待逐项结果，节点间数据搬运不需要暴露调用者的读写缓冲区。
  return callSerdeRpcMethod<BatchCopyReq,
                            BatchCopyRsp,
                            hf3fs::storage::StorageSerde<>::batchCopy<serde::ClientContext>>(client_,
                                                                                             keepTransport_(),
                                                                                             addresses,
                                                                                             request,
                                                                                             options,
                                                                                             timestamp);
}

// 从节点公布的服务组中收集网络客户端可使用的地址。
net::AddressList StorageMessenger::selectAddresses(const hf3fs::flat::NodeInfo &nodeInfo) const {
  // Pass all RDMA addresses of the node: the net layer picks a healthy one and
  // fails over between them (endpoint rotation is no longer needed here).
  // 仅保留 RDMA 地址并组成候选列表，具体选址和失败切换留给网络层。
  return net::AddressList::from(flat::extractAllAddresses(nodeInfo.app.serviceGroups, net::Address::Type::RDMA));
}

}  // namespace hf3fs::storage::client
