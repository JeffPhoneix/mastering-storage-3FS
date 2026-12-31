#pragma once

#include <atomic>
#include <cassert>
#include <fmt/core.h>
#include <folly/Executor.h>
#include <folly/Synchronized.h>
#include <folly/container/F14Set.h>
#include <folly/functional/Invoke.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "analytics/StructuredTraceLog.h"
#include "client/mgmtd/IMgmtdClientForServer.h"
#include "common/app/ClientId.h"
#include "common/app/NodeId.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/serde/Serde.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/String.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "meta/event/Event.h"
#include "meta/store/FileSession.h"
#include "meta/store/Inode.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

// 汇总持久化写会话供 GC 查阅，并结合客户端心跳清理遗留会话。
class SessionManager {
 public:
  // 分别限制全量扫描、失活判定、清理事务和后续关闭的工作量。
  class Config : public ConfigBase<Config> {
    // 关闭后仍发布扫描结果并合并心跳，只跳过复扫、删除会话和清除标记。
    CONFIG_HOT_UPDATED_ITEM(enable, true);
    // 控制全量扫描任务的周期，运行时重新读取。
    CONFIG_HOT_UPDATED_ITEM(scan_interval, 30_s, [](Duration v) { return v > 0_s; });
    // 限制同轮并行扫描的分片数，最多覆盖全部会话分片。
    CONFIG_HOT_UPDATED_ITEM(scan_concurrent, 8u, [](uint32_t v) { return v > 0 && v <= FileSession::kShard; });
    // 限制普通写会话每页记录数，快照扫描和清理复扫共用。
    CONFIG_HOT_UPDATED_ITEM(scan_batch, 4096u, [](uint32_t v) { return v > 0 && v <= 65536; });
    // 控制清理任务检查新扫描代次的周期。
    CONFIG_HOT_UPDATED_ITEM(cleanup_interval, 1_min, [](Duration v) { return v > 0_s; });
    // 开启后清理事务成功即排队请求核对长度，即使重读时会话已消失。
    CONFIG_HOT_UPDATED_ITEM(sync_on_prune_session, false);
    // Advance a file's mtime/ctime in the transaction removing its pruned write session.
    // 默认在删除仍存在的会话时一并推进可修改文件的时间戳。
    CONFIG_HOT_UPDATED_ITEM(update_time_on_prune, true);
    // 会话年龄、客户端末次活动和本机观察时长都用此超时门槛。
    CONFIG_HOT_UPDATED_ITEM(session_timeout, 15_min);
    // Prune records (sessions a client asked to prune) are read and removed in transactions of at
    // most prune_batch records, and one cleanup round handles at most prune_max_per_round records.
    // 限制每次读取或删除客户端清理标记的数量。
    CONFIG_HOT_UPDATED_ITEM(prune_batch, 1024u, [](uint32_t v) { return v > 0 && v <= 16384; });
    // 限制一轮纳入的显式清理标记数，不限制超时会话数。
    CONFIG_HOT_UPDATED_ITEM(prune_max_per_round, 131072u, [](uint32_t v) { return v > 0; });
    // Accepted for configuration compatibility; scan_concurrent controls scanning.
    // 兼容旧配置名称，当前扫描由并发窗口调度。
    CONFIG_DEPRECATED(scan_workers);
    // 关闭池随管理器启动，sync_on_prune_session 只决定是否向池中投递。
    CONFIG_OBJ(close_workers, CoroutinesPoolBase::Config, [](auto &c) {
      // 默认由三十二个协程消费关闭任务。
      c.set_coroutines_num(32);
      // 默认队列容量为一千零二十四，队满时清理协程等待入队。
      c.set_queue_size(1024);
    });
  };

  // 借用配置和事件日志，共享数据库与管理客户端，后台任务由外部显式启动。
  SessionManager(const Config &cfg,
                 flat::NodeId nodeId,
                 std::shared_ptr<kv::IKVEngine> kvEngine,
                 std::shared_ptr<hf3fs::client::ICommonMgmtdClient> mgmtd,
                 analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog)
      : config_(cfg),
        nodeId_(nodeId),
        kvEngine_(kvEngine),
        mgmtd_(mgmtd),
        metaEventTraceLog_(metaEventTraceLog) {}
  // 析构前等待引用本对象的后台协程退出。
  ~SessionManager() { stopAndJoin(); }

  // 在执行器组上启动关闭任务池和两个独立周期任务。
  void start(CPUExecutorGroup &exec);
  // 先停止生产任务再停止关闭池，返回时后台协程已退出。
  void stopAndJoin();

  // 关闭回调借用任务构造的请求，等待结束后仅保留成功或错误状态。
  using CloseFunc = std::function<CoTryTask<void>(const meta::CloseReq &)>;
  // 由 MetaOperator 注入正常关闭路径，供后台任务复用。
  void setCloseFunc(CloseFunc close) { close_ = close; }
  // Granularity of meta's own timestamps, Config::time_granularity of the meta server.
  // 保存动态读取服务时间粒度的回调，清理时据此对齐服务端时间。
  void setTimeGranularity(std::function<Duration()> granularity) { timeGranularity_ = std::move(granularity); }

  // A complete scan, assembled across independent read transactions. It is not an FDB snapshot.
  // Every Meta scans the whole key space, so these counts must not be summed across Meta nodes.
  // 记录本节点一次完整分片遍历的汇总，各页可能来自不同读版本。
  struct Snapshot {
    // 以扫描开始的 UTC 时刻判龄，内存模式下 GC 从该时刻扣除宽限期来限制文件入口，重试键免扣。
    UtcTime startedAt;
    // 扫描开始的单调时刻，用于计算视图年龄和本机观察时长。
    SteadyTime steadyStartedAt;
    // 首次发布为一，只有完整扫描成功发布才递增。
    uint64_t generation = 0;
    // 只记录各页读到过写会话的文件，GC 在内存模式下命中就推迟回收。
    folly::F14FastSet<InodeId> writingInodes;
    // 统计扫描到的会话条数，同一文件的多次打开可分别计数。
    size_t sessionCount = 0;
    // 按客户端 UUID 保存扫描到的最新会话时间，供合并管理端心跳。
    std::map<Uuid, UtcTime> clientTimestamps;
  };
  // 读者共享不可变视图，发布新代次后旧视图仍可被已有读者使用。
  using SnapshotPtr = std::shared_ptr<const Snapshot>;
  // 首次发布前返回空指针，之后即使扫描失败也返回上一代，时效由 GcManager::sessionView 另行检查。
  SnapshotPtr snapshot() const { return snapshot_.copy(); }

 private:
  friend class TestGcQueues;
  friend class TestSessionSnapshot;
  // try to close and sync
  // 在清理事务之后独立发起带长度更新的关闭请求。
  class CloseTask {
   public:
    // 按值接收会话并移入任务，使任务可在扫描页释放后运行。
    CloseTask(FileSession session)
        : session_(std::move(session)) {}
    // 等待管理器注入的关闭回调，错误不回滚已经完成的清理。
    CoTryTask<void> run(SessionManager &manager);

   private:
    // 保存重建关闭请求所需的文件、客户端及会话身份。
    FileSession session_;
  };

  // 合并会话时间和管理端心跳，心跳视图未就绪时阻止本轮清理。
  CoTryTask<void> updateActiveClients(const Snapshot &snapshot);
  // 以同一轮扫描起点为判定基准，复扫并处理过期或被点名的会话。
  CoTryTask<void> cleanDeadSessions(UtcTime utcTs, SteadyTime steadyTs);
  // 在单个读写事务中移除会话，并按配置尝试推进文件时间。
  CoTryTask<void> pruneSession(const FileSession &session);

  // 执行一次全量扫描并记录结果，失败时保留上次发布的视图。
  CoTask<void> scanTask();
  // 每轮只取最新一代，扫描快于清理时可跳过中间代次，同一代至多尝试一次。
  CoTask<void> cleanupTask();
  // 等所有分片扫描成功后才替换共享视图。
  CoTryTask<void> refreshSnapshot();
  // 分页读取指定分片，短暂独占构建中的视图合并每页数据。
  CoTryTask<void> scanShard(size_t shard, size_t batch, folly::Synchronized<Snapshot *> &next);
  // 按会话 UUID 汇集本轮限额内的显式清理标记。
  CoTryTask<std::map<Uuid, FileSession>> loadPrune();
  // 分批提交标记删除，先前批次不随之后的失败回滚。
  CoTryTask<void> removePrune(const std::map<Uuid, FileSession> &prune);

  // 从上一页末条会话之后读取一页，空游标表示从分片开头读取。
  CoTryTask<FileSession::ScanResult> loadSessions(size_t shard, std::optional<FileSession> prev, size_t batch);

  // 同时跟踪本机观察起点和外部活动时间，避免刚发现旧会话便认定客户端失活。
  struct ClientStatus {
    // 首次纳入本机跟踪时的单调时刻，收到新心跳时不重置。
    SteadyTime found;
    // 保存历次观察中最新的会话创建时间或管理端续期时间。
    UtcTime lastExtend;

    // 对照扫描起点判断客户端在两种时钟下是否都已超过宽限期。
    bool isDeadAt(UtcTime utcTs, SteadyTime steadyTs, Duration timeout) {
      // 两个时间差都必须严格超时，扫描起点不晚于对应记录或刚好到期时仍保留客户端。
      return (utcTs > lastExtend && utcTs - lastExtend > timeout) && (steadyTs > found && steadyTs - found > timeout);
    }
  };

  // 停止时置位且 start 不会复位，扫描与清理在分页或发布边界检查它。
  std::atomic_bool stop_{false};
  // 借用服务配置，为各轮扫描和清理提供可更新参数。
  const Config &config_;
  // 与当前路由中最小的活跃 Meta 编号比较，决定本机是否实施清理。
  flat::NodeId nodeId_;
  // 共享持有引擎，为各页读取和每次清理分别创建事务。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 提供心跳列表和选取清理节点所需的路由视图。
  std::shared_ptr<hf3fs::client::ICommonMgmtdClient> mgmtd_;
  // 同一调度器管理扫描与清理，停机时一起等待退出。
  std::unique_ptr<BackgroundRunner> scanRunner_;
  // 队列独占待关闭任务，消费者接手后负责等待回调结束。
  std::unique_ptr<CoroutinesPool<std::unique_ptr<CloseTask>>> closeWorkers_;
  // 保护已发布指针的复制与替换，构建中的分片汇总另用一把锁。
  folly::Synchronized<SnapshotPtr> snapshot_;
  // Only cleanupTask accesses client liveness and the consumed generation.
  // 仅清理协程按客户端 UUID 维护跨代次的存活信息。
  std::map<Uuid, ClientStatus> clients_;
  // 保存上次已尝试处理的代次，即使该次维护失败也不回退。
  uint64_t cleanupGeneration_ = 0;
  // 保存服务注入的回调，任务池退出前回调目标必须有效。
  CloseFunc close_;
  // 未注入粒度读取器时直接使用当前 UTC 时刻。
  std::function<Duration()> timeGranularity_;

  // 借用服务事件日志，在执行删除前记录待清理会话。
  analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog_;
};

}  // namespace hf3fs::meta::server

FMT_BEGIN_NAMESPACE

// 为清理日志提供统一的会话标识，区分同一文件上的多个写者。
template <>
struct formatter<hf3fs::meta::server::FileSession> : formatter<std::string_view> {
  // 将文件、客户端和会话编号一起写入调用方的格式化缓冲。
  template <typename FormatContext>
  auto format(const hf3fs::meta::server::FileSession &session, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(),
                          "{{inodeId {}, client {}, session {}}}",
                          session.inodeId,
                          session.clientId,
                          session.sessionId);
  }
};

FMT_END_NAMESPACE
