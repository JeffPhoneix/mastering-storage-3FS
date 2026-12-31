#pragma once

#include <vector>

#include "common/net/Transport.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/LockManager.h"
#include "common/utils/RobinHood.h"
#include "common/utils/Shards.h"
#include "common/utils/Size.h"
#include "fbs/storage/Common.h"
#include "storage/service/TargetMap.h"

namespace hf3fs::storage {

// 组件集合持有执行更新的 StorageOperator，去重层只借用它。
struct Components;
// 真正的块锁、写入、转发和提交由该操作器管理。
class StorageOperator;
// 公平调度的待处理信息由客户端写入口在协程内持有。
struct PendingFairDispatch;

// 在写入口和执行层之间传递准入信息，让去重层识别尚未动盘的拒绝。
struct WriteAdmissionContext {
  // Only the client write RPC follows the current head version and uses fair dispatch.
  // 非空时借用客户端的调度信息，副本写传入的上下文将此指针留空。
  PendingFairDispatch *clientDispatch{};
  // 准入失败时置位，调用方据此保留通道上一次执行的记录。
  bool rejected = false;
};

// 去重开启时按客户端、链和通道查记录，同一目标上抢不到通道锁的请求立即返回。
class ReliableUpdate {
 public:
  // 控制后台检查任务何时可以移除客户端的整组去重结果。
  struct Config : ConfigBase<Config> {
    // 默认保留缓存，开启后仍需取得非空的活跃客户端集合。
    CONFIG_HOT_UPDATED_ITEM(clean_up_expired_clients, false);
    // 从最近一次查找缓存开始计算空闲期，默认一小时。
    CONFIG_HOT_UPDATED_ITEM(expired_clients_timeout, 1_h);
  };
  // 配置和组件均由外部持有，必须覆盖在途更新的执行期。
  ReliableUpdate(const Config &config, Components &components)
      : config_(config),
        components_(components) {}

  // 复制写借用源区间直到更新结束，命中缓存时直接返回整批结果，无需重读源块。
  CoTask<IOResult> update(ServiceRequestContext &requestCtx,
                          UpdateReq &req,
                          const net::TransportPtr &tr,
                          TargetPtr &target,
                          std::span<const SourceChunk> sourceChunks = {},
                          WriteAdmissionContext *writeAdmission = nullptr);

  // 只清除既不活跃又已超时的非零客户端，空名单不会触发全量清除。
  Result<Void> cleanUpExpiredClients(const robin_hood::unordered_set<std::string> &activeClients);

  // 通知后续走去重路径的请求停止进入，已经执行的请求自行收尾。
  void beforeStop() { stopped_ = true; }

  // Call only after requests and background workers have stopped. Intentionally
  // leave the cache allocated for the OS to reclaim when the process exits.
  // 仅在请求和后台任务停止后移走缓存，省去退出时逐项析构的开销。
  void speedUpQuit();

 private:
  // 记录去重组件自身的构造与析构，独立于单次请求计时。
  ConstructLog<"storage::ReliableUpdate"> constructLog_;
  // 借用热更新配置，清扫时读取开关和超时时长。
  const Config &config_;
  // 通过共享组件访问执行层，缓存命中时可跳过该层。
  Components &components_;
  // 停服线程写入，更新协程在进入缓存前读取。
  std::atomic<bool> stopped_ = false;
  // 当前实现未使用这把协程锁，缓存结构和请求执行分别依赖分片锁与通道锁。
  folly::coro::Mutex mutex_;

  // 每个客户端在每条链的每个通道只保留最近记录的请求身份和结果，不保存原始载荷。
  struct ReqResult {
    // 拒绝更小序号的重发，即使缓存中的那次执行失败也会比较序号。
    SERDE_STRUCT_FIELD(channelSeqnum, ChannelSeqNum{0});
    // 同一目标代次内，相同序号必须对应同一请求标识。
    SERDE_STRUCT_FIELD(requestId, RequestId{0});
    // 保存整批结果，只有首项长度有效时才从缓存直接返回。
    SERDE_STRUCT_FIELD(updateResult, IOResult{});
    // 本地 StorageTarget 构造时取得的代次用来识别实例重建，链版本变化本身不会改变它。
    SERDE_STRUCT_FIELD(generationId, uint32_t{});
  };

  // 将一个客户端的通道记录与清扫所需的时间戳放在同一个共享对象中。
  struct ClientStatus {
    // 链号区分不同复制链，通道号区分同一客户端在链上的并发请求流。
    std::unordered_map<std::pair<ChainId, ChannelId>, ReqResult> channelMap;
    // 记录查找通道时的 UTC 时间，命中缓存和抢锁失败也会刷新它。
    UtcTime lastUsedTime;
  };
  // 分片表持有客户端状态，在途协程可通过别名指针延长整份状态的寿命。
  using ClientMap = std::unordered_map<ClientId, std::shared_ptr<ClientStatus>>;
  // 按客户端散列到 1024 个分片，查找和清扫只互斥访问当前分片。
  Shards<ClientMap, 1024> shards_;
};

}  // namespace hf3fs::storage
