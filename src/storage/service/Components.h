#pragma once

#include <folly/concurrency/AtomicSharedPtr.h>

#include "client/mgmtd/MgmtdClientForServer.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageMessenger.h"
#include "common/net/RDMAPull.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/LockManager.h"
#include "common/utils/RobinHood.h"
#include "core/new_service/NewCoreService.h"
#include "fbs/storage/Service.h"
#include "storage/aio/AioReadWorker.h"
#include "storage/service/BufferPool.h"
#include "storage/service/HotChunkCache.h"
#include "storage/service/RemoteChunkReader.h"
#include "storage/service/StorageOperator.h"
#include "storage/service/TargetMap.h"
#include "storage/service/TopK.h"
#include "storage/store/StorageTargets.h"
#include "storage/sync/ResyncWorker.h"
#include "storage/sync/VerifyWorker.h"
#include "storage/worker/AllocateWorker.h"
#include "storage/worker/CheckWorker.h"
#include "storage/worker/DumpWorker.h"
#include "storage/worker/SyncMetaKvWorker.h"

namespace hf3fs::storage {

// 声明负责把链上更新传给后继节点的转发组件。
class ReliableForwarding;

// 集中持有单个存储服务实例的网络、目标和后台任务，供操作器按引用协作。
struct Components {
  // 汇集启动时读取的子配置和运行中可调整的策略。
  struct Config : public ConfigBase<Config> {
    // 设置网络基类的默认监听布局，实际分组由加载后的配置决定。
    CONFIG_OBJ(base, net::Server::Config, [](net::Server::Config &c) {
      // 默认分开承载存储数据请求与核心管理请求。
      c.set_groups_length(2);
      // 第一组默认在 8000 端口接收存储请求。
      c.groups(0).listener().set_listen_port(8000);
      // 数据组采用支持远程直接内存访问的传输。
      c.groups(0).set_network_type(net::Address::RDMA);
      // 按存储协议的服务名匹配严格注册入口。
      c.groups(0).set_services({"StorageSerde"});

      // 核心管理组通过普通 TCP 接入。
      c.groups(1).set_network_type(net::Address::TCP);
      // 管理接口默认监听 9000 端口。
      c.groups(1).listener().set_listen_port(9000);
      // 管理组使用独立线程池，避免与数据组共用同一批执行线程。
      c.groups(1).set_use_independent_thread_pool(true);
      // 核心服务注册时按此名称选择监听组。
      c.groups(1).set_services({"Core"});

      // 公共线程池默认用三十二个线程处理网络事件。
      c.thread_pool().set_num_io_threads(32);
      // 另配三十二个处理线程，也供目标装载和缓冲区分配使用。
      c.thread_pool().set_num_proc_threads(32);
    });

    // 未注入网络客户端时按此创建访问管理端的出站连接。
    CONFIG_OBJ(client, net::Client::Config);
    // 本地创建服务端管理客户端时使用的心跳和路由参数。
    CONFIG_OBJ(mgmtd, hf3fs::client::MgmtdClientForServer::Config);
    // 指定本机目标路径及其块引擎和元数据存储设置。
    CONFIG_OBJ(targets, StorageTargets::Config);
    // 控制操作器的并发限制、用户服务质量和目标管理鉴权。
    CONFIG_OBJ(storage, StorageOperator::Config);
    // 控制后继更新失败时的转发重试行为。
    CONFIG_OBJ(reliable_forwarding, ReliableForwarding::Config);
    // 配置按客户端和通道维护的可靠更新状态。
    CONFIG_OBJ(reliable_update, ReliableUpdate::Config);
    // 规定普通及大块 RDMA 缓冲区的容量和数量。
    CONFIG_OBJ(buffer_pool, BufferPool::Config);
    // 为读数据及同步元数据的拉取式传输配置发送端。
    CONFIG_OBJ(rdma_pull, net::RDMAPullConfig);
    // 设置本机异步读作业的执行方式。
    CONFIG_OBJ(aio_read_worker, AioReadWorker::Config);
    // 控制副本重新同步时的扫描和传输。
    CONFIG_OBJ(sync_worker, ResyncWorker::Config);
    // 控制副本间元数据和数据校验工作。
    CONFIG_OBJ(verify_worker, VerifyWorker::Config);
    // 设置磁盘巡检及过期客户端清理等周期任务。
    CONFIG_OBJ(check_worker, CheckWorker::Config);
    // 设置目标块元数据的导出位置和策略。
    CONFIG_OBJ(dump_worker, DumpWorker::Config);
    // 调整块引擎预留空间及分组整理阈值。
    CONFIG_OBJ(allocate_worker, AllocateWorker::Config);
    // 设置后台刷新引擎元数据的策略。
    CONFIG_OBJ(sync_meta_kv_worker, SyncMetaKvWorker::Config);
    // 转发和同步各自创建通信器，但共用此网络配置。
    CONFIG_OBJ(forward_client, net::Client::Config);
    // 单独限制批量读的协程和排队容量。
    CONFIG_OBJ(coroutines_pool_read, DynamicCoroutinesPool::Config);
    // 控制客户端写和链上更新共用的处理容量。
    CONFIG_OBJ(coroutines_pool_update, DynamicCoroutinesPool::Config);
    // 为同步启动、扫描及全量元数据查询分配独立容量。
    CONFIG_OBJ(coroutines_pool_sync, DynamicCoroutinesPool::Config);
    // 约束未单独分池的方法及首组通用请求。
    CONFIG_OBJ(coroutines_pool_default, DynamicCoroutinesPool::Config);
    // 配置复制操作读取远端源块所用的存储客户端。
    CONFIG_OBJ(remote_storage_client, client::StorageClient::Config);
    // 控制按链和块统计访问热度的行为。
    CONFIG_OBJ(top_chunks, TopK::Config);
    // 配置热点数据的缓存准入和容量。
    CONFIG_OBJ(hot_chunk_cache, HotChunkCache::Config);
    // 标记旧版读写池开关为废弃项，当前按方法编号选池。
    CONFIG_DEPRECATED(use_coroutines_pool_read, use_coroutines_pool_update);
    // Keep the transport on timeout for RPCs without one-sided RDMA data access.
    // Disabling this does not affect CHECK_RDMA_BUFFER or RDMA pull exemptions.
    // 默认允许无单边数据访问的调用超时后保留连接，通信器按请求读取此值。
    CONFIG_HOT_UPDATED_ITEM(keep_transport_on_non_rdma_timeout, true);
    // 默认在进程退出时跳过部分大型缓存的逐项析构。
    CONFIG_HOT_UPDATED_ITEM(speed_up_quit, true);
  };

  // 子组件及其热更新回调借用配置，配置须存活到组件析构完成。
  Components(const Config &config);

  // 在网络组启动前依次建立本地资源、管理连接和路由监听。
  Result<Void> start(const flat::AppInfo &appInfo, net::ThreadPoolGroup &tpg);
  // 反复试装路由，直到启动快照中的目标都不处于 SERVING、SYNCING 或 WAITING。
  Result<Void> startMgmtdClient(const flat::AppInfo &appInfo, folly::CPUThreadPoolExecutor &executor);
  // 将管理端缓存应用到正式目标表，首轮成功后安装持续监听。
  Result<Void> waitRoutingInfo(const flat::AppInfo &appInfo);
  // 读取已有路由快照并更新目标表，返回本地应用结果。
  Result<Void> refreshRoutingInfo();
  // 按依赖顺序停止后台任务，并借助传入的处理线程释放缓冲。
  Result<Void> stopAndJoin(CPUExecutorGroup &executor);
  // 先停止管理客户端，再停止并释放它使用的网络客户端。
  Result<Void> stopMgmtdClient();
  // 返回组件保存的节点信息引用，使用者不得超过组件的生命周期。
  const flat::AppInfo &getAppInfo() const { return appInfo; }

  // 向巡检任务提供可用于清理去重记录的活跃客户端集合。
  Result<robin_hood::unordered_set<std::string>> getActiveClientsList();
  // 由巡检任务消费累计标志，合并额外心跳和路由刷新请求。
  void triggerHeartbeatIfNeed();
  // 请求管理客户端调度路由刷新，调用返回时新版本可能尚未到达。
  void triggerRoutingInfoRefresh(std::string_view reason);
  // A storage peer runs a newer version of a local chain. Install its routing if this node can
  // follow it, and schedule a refresh either way.
  // 仅当本机已知该链且版本落后时才请求异步刷新，并按配置尝试发布对端提供的单链路由。
  void followChainRouting(const ChainRouting &routing, std::string_view refreshReason);

  // 按存储协议方法号返回组件持有的协程池，调用方只借用该池。
  inline DynamicCoroutinesPool &getCoroutinesPool(uint16_t methodId) {
    // 同类方法共享容量，方法号仅在存储服务内部解释。
    switch (methodId) {
      // 批量读独占读池，元数据读也使用此入口。
      case StorageSerde<>::batchReadMethodId:
        return readPool;
      // 客户端写与副本更新都进入写池。
      case StorageSerde<>::writeMethodId:
      case StorageSerde<>::updateMethodId:
        return writePool;
      // 同步启动和分页扫描都可能集中读取块元数据。
      case StorageSerde<>::syncStartMethodId:
      case StorageSerde<>::syncScanMethodId:
      // 全量块元数据查询与上述同步请求共用同步池。
      case StorageSerde<>::getAllChunkMetadataMethodId:
        return syncPool;
      // 同步完成、目标管理和其他未列出的方法落到默认池。
      default:
        return defaultPool;
    }
  }

 protected:
  // 按目标快照重建心跳内容，启动和停机可强制把上报状态改成离线。
  void updateHeartbeatPayload(const TargetMap &map, bool offline = false);

 public:
  // 记录组件集合本身的构造与析构时点。
  ConstructLog<"storage::Components"> constructLog_;
  // 借用服务配置，使子组件和回调能够读取更新后的策略。
  const Config &config;
  // 保存启动时的节点身份和已发布的服务地址。
  flat::AppInfo appInfo;
  // 独占管理端通信使用的网络客户端，可能由外部移交。
  std::unique_ptr<net::Client> netClient;
  // 各请求原子取得管理客户端的共享引用，装配前允许为空。
  folly::atomic_shared_ptr<hf3fs::client::IMgmtdClientForServer> mgmtdClient;
  // 为读写和副本传输提供可归还的注册内存。
  BufferPool rdmabufPool;
  // 统一发布本机目标及链版本快照，读者可在更新后继续持有旧快照。
  AtomicallyTargetMap targetMap;
  // 持有按磁盘组织的块引擎，负责加载、创建和移除本地目标。
  StorageTargets storageTargets;
  // 统计链内块的访问次数，供读缓存准入和巡检日志使用。
  TopK topChunks;
  // note: declared after storageTargets so that it is destroyed first, releasing the pinned
  // chunk references before the chunk engines are destroyed.
  // 逆序析构时先释放缓存字节和块身份弱引用，实际读作业另持物理块强引用。
  HotChunkCache hotChunkCache;
  // 接收已完成块定位和缓冲准备的异步读作业。
  AioReadWorker aioReadWorker;
  // 为批量读和同步启动提供拉取协议的发送端。
  net::RDMAPullSender rdmaPullSender;
  // 承载链上转发以及副本校验发起的读请求。
  client::StorageMessenger messenger;
  // 独立发送同步扫描、完成通知及相关目标管理请求。
  client::StorageMessenger syncMessenger;
  // 驱动副本间差异扫描和数据补齐。
  ResyncWorker resyncWorker;
  // 对照副本元数据及内容，必要时发起离线操作。
  VerifyWorker verifyWorker;
  // 周期检查磁盘、重载目标并消费待发送的管理通知。
  CheckWorker checkWorker;
  // 从目标快照选取可用目标并导出块元数据。
  DumpWorker dumpWorker;
  // 按磁盘维护块分组的预留空间。
  AllocateWorker allocateWorker;
  // 逐引擎刷新元数据并跟踪失败情况。
  SyncMetaKvWorker syncMetaKvWorker;
  // 负责向后继发送更新并处理重试与链版本差异。
  ReliableForwarding reliableForwarding;
  // 承接批量读请求，停机先关按键准入再停池。
  DynamicCoroutinesPool readPool;
  // 客户端写入和副本更新共享此池的并发额度。
  DynamicCoroutinesPool writePool;
  // 隔离大批量同步元数据工作与普通读写。
  DynamicCoroutinesPool syncPool;
  // 承接未单列的存储方法和首组其他协议，是否携带调度用户号不参与选池。
  DynamicCoroutinesPool defaultPool;
  // 网络服务借用此操作器执行目标定位和数据操作。
  StorageOperator storageOperator;
  // 按客户端、链和通道识别重复更新并复用已有结果。
  ReliableUpdate reliableUpdate;
  // 远端源块读取专用客户端在管理连接建立后创建，部分启动失败时可能为空。
  std::shared_ptr<client::StorageClient> remoteClient;  // only used to read remote chunks
  // 复制路径通过此对象组装远端读并感知服务停机。
  RemoteChunkReader remoteReader;
  // 初值零表示暂无额外心跳，内容变化时累加，巡检时一次取走并清零。
  std::atomic<uint32_t> triggerHeartbeatFlag{};
  // 转发重试路径遇到非准入类失败时累加，巡检每轮至多据此请求一次刷新。
  std::atomic<uint32_t> refreshRoutingInfoFlag{};
  // 串行化上次心跳向量的比较和替换，不覆盖网络心跳的发送过程。
  std::mutex lastHeartbeatPayloadMu_;
  // 保存上次构造的目标列表作变化比较，不能代表管理端已确认的内容。
  std::vector<flat::LocalTargetInfo> lastHeartbeatPayload_;
  // 仅新版核心服务分支持有此引用，管理客户端通过弱引用回调它。
  std::shared_ptr<core::NewCoreService> coreService{};
};

}  // namespace hf3fs::storage
