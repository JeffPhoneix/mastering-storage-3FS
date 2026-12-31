#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <folly/Function.h>
#include <folly/Likely.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/app/NodeId.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/PriorityCoroutinePool.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "core/user/UserStoreEx.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fdb/FDBRetryStrategy.h"
#include "fmt/core.h"
#include "meta/base/Config.h"
#include "meta/components/GcDirectoryPermits.h"
#include "meta/components/GcWorkerQueue.h"
#include "meta/components/InodeIdAllocator.h"
#include "meta/components/ReadSessionManager.h"
#include "meta/event/Event.h"
#include "meta/store/DirEntry.h"

namespace hf3fs::blobdir {
// 通过共享指针持有 Blob 目录协议对象，具体清扫实现留在源文件中调用。
class BlobDirectory;
}  // namespace hf3fs::blobdir

namespace hf3fs::meta::server {

// 文件助手提供空间样本，并按文件布局删除存储块。
class FileHelper;
// 旧版目录迁移器把历史遗留任务交给当前队列。
class GcLegacyQueues;
// 持久队列负责从入口等待、执行派发到失败重排的状态转换。
class GcQueues;
// 队列通过管理客户端的路由快照发现可接收任务的元数据节点。
using ICommonMgmtdClient = hf3fs::client::ICommonMgmtdClient;

// Capture once per transaction attempt so file admission and checks use a consistent view.
// 把写会话检查策略与一次完整扫描绑定，避免同次准入和查找使用不同快照。
struct GcSessionView {
  // 控制是否检查写会话，关闭时文件无需做写入占用判断。
  bool check = false;
  // 记录是否选择内存扫描模式，目录派发还会独立检查此标志。
  bool memory = false;
  // 持有已通过时间校验的扫描结果，空指针表示本次未取得可用快照。
  SessionManager::SnapshotPtr snapshot{};

  // 仅在启用检查且选择内存模式时，用快照中的写入集合判断文件忙闲。
  bool usesMemory() const { return check && memory; }
  // 文件只有依赖内存检查时才需等快照，事务检查可直接访问会话键。
  bool ready() const { return !usesMemory() || snapshot != nullptr; }
};

// GC facade owned by the meta server: delay policy, worker pools, storage removal, permission and
// orphan handling, and the transaction helpers the queues run on. Queue persistence, scheduling
// and file/blob execution live in GcQueues; GcDirectoryTask owns ordinary-directory traversal.
// Pre-v2 `GC-Node-*` directories are migrated by GcLegacyQueues.
// 元数据服务通过该对象衔接前台摘链事务和后台分队列回收。
class GcManager {
 public:
  // 借用服务配置和事件日志，共享元数据、会话及存储依赖，要求节点有效且至少有一个存储客户端。
  GcManager(const Config &config,
            flat::NodeId nodeId,
            analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog,
            std::shared_ptr<kv::IKVEngine> kvEngine,
            std::shared_ptr<ICommonMgmtdClient> mgmtd,
            std::shared_ptr<InodeIdAllocator> idAlloc,
            std::shared_ptr<FileHelper> fileHelper,
            std::shared_ptr<SessionManager> sessionManager,
            std::shared_ptr<core::UserStoreEx> userStore,
            std::vector<std::shared_ptr<storage::client::StorageClient>> storageClients);
  // 默认析构只按成员生命周期释放资源，服务关闭时显式等待后台工作结束。
  ~GcManager();

  // 先提交受保护路径的创建或修复，再建立本节点的队列和迁移器。
  CoTryTask<void> init();

  // 初始化完成并装好读会话回调后，启动工作池、延迟刷新和队列扫描。
  void start();
  // 首次调用负责停止派发并等待工作协程退出，重复调用直接返回。
  void stopAndJoin();

  // The fixed orphan path cannot be moved, deleted or unprotected through filesystem operations.
  // 排除文件系统根和回收树根后，按已提交的目录编号识别两级固定路径。
  bool isProtectedDirectory(InodeId id) const { return !id.isTreeRoot() && (id == trashDir_ || id == orphanDir_); }

  // now: the caller's clock sample for the ctime of a remaining link, so a transaction samples once.
  // 在调用方事务内摘除名字并修改传入的节点，最后一条链接消失时按类型决定是否入队。
  CoTryTask<void> removeEntry(IReadWriteTransaction &txn,
                              const DirEntry &entry,
                              Inode &inode,
                              GcInfo gcInfo,
                              std::optional<UtcTime> now = std::nullopt);

  // Required before starting GC with read protection. A result has one optional entry per inode;
  // nullopt means the owner did not answer and that file stays pending. An error means no inode
  // was answered.
  // 批量查询按输入顺序返回读会话状态，单项缺答和整批错误都不能作为无人读取的证据。
  using ReadSessionCheckFunc = std::function<CoTryTask<ReadSessionManager::CheckResult>(std::vector<InodeId>)>;
  // 启动前由元数据操作层注入查询函数，扫描协程在事务外等待其结果。
  void setReadSessionCheck(ReadSessionCheckFunc check) { readSessionCheck_ = std::move(check); }

 private:
  // 队列可读取准入策略、选择工作池并调用实际回收接口。
  friend class GcQueues;
  // 目录遍历任务复用管理器的权限判断、孤儿迁移和并发许可。
  friend class GcDirectoryTask;
  // 历史队列迁移借用本节点身份与事务重试入口。
  friend class GcLegacyQueues;
  friend class TestGcQueues;
  friend class TestGcDirectoryBatch;
  friend class TestGcLegacyQueues;
  template <typename T>
  friend class TestGcManager;
  friend class TestFileHelperStatFs;

  // Metric lanes, orthogonal to the queues. Files are classified by length.
  // 这些分类用于区分任务指标，枚举值不决定工作池出队顺序。
  enum class GcLane {
    // 普通目录遍历在独立协程池中执行。
    DIRECTORY = 0,
    // 中等文件与墓碑轮流使用同档剩余机会。
    FILE_MEDIUM,
    // 大文件在剩余名额分配时排在超大文件之后。
    FILE_LARGE,
    // 小文件可合批执行，一个任务可包含多个文件。
    FILE_SMALL,
    // Blob 目录按对象范围清扫，单独统计删除量。
    BLOB_DIRECTORY,
    // 超大文件在分配剩余名额时优先。
    FILE_XLARGE,
  };

  // "instance" tag value used to break GC metrics down by lane
  // 将任务分类映射到固定的指标标签，队首等待和执行结果可按相同名称关联。
  static const char *instanceOf(GcLane lane) {
    // 各分类显式映射到标签，避免枚举值调整改变已有指标名称。
    switch (lane) {
      // 普通目录与 Blob 目录的等待和执行成本分开统计。
      case GcLane::DIRECTORY:
        return "directory";
      // 中等文件单独归组，避免与同档调度的墓碑混计。
      case GcLane::FILE_MEDIUM:
        return "file_medium";
      // 大文件沿用独立标签，便于和超大文件比较。
      case GcLane::FILE_LARGE:
        return "file_large";
      // 超大文件即使优先级字节不同也归入这一组。
      case GcLane::FILE_XLARGE:
        return "file_xlarge";
      // 小文件按批次上报执行结果，每个成功文件另计删除量。
      case GcLane::FILE_SMALL:
        return "file_small";
      // 墓碑清扫样本归到专属标签，不计入普通目录。
      case GcLane::BLOB_DIRECTORY:
        return "blob_directory";
    }
    // 未识别的分类无法生成指标标签，按致命内部错误处理。
    XLOGF(FATAL, "invalid GC lane {}", (int)lane);
  }

  // Metric lane and worker priority of a file batch. The file queue is a priority queue, so the
  // batch's priority byte drives both; priorities are ranges so tiers can be inserted later.
  // 把持久化优先级的区间起点与对应的文件指标分类配对。
  struct FileLane {
    // 记录本档起始字节，第一档还覆盖更小的历史取值。
    uint8_t priority;
    // 供队首年龄、执行结果和删除块数统一分组。
    GcLane lane;
  };
  // Each priority starts its lane. The first lane also covers all lower priorities.
  // 按优先级字节升序排列，后一项的起点就是前一档的排他上界。
  static constexpr auto kFileLanes = std::to_array<FileLane>({{GcFilePriority::kXLarge, GcLane::FILE_XLARGE},
                                                              {GcFilePriority::kLarge, GcLane::FILE_LARGE},
                                                              {GcFilePriority::kMedium, GcLane::FILE_MEDIUM},
                                                              {GcFilePriority::kSmall, GcLane::FILE_SMALL}});
  // 按持久化批次的优先级还原分类，执行时无需按最新大小配置重新分档。
  static GcLane fileLaneOf(uint8_t priority);
  // 将批次优先级转换成内存队列下标，避免直接用持久化字节索引数组。
  static GcWorkerPriority::Lane workerPriorityOf(uint8_t priority);

  // 新建文件批次时按字节长度确定分类，等于阈值的文件进入更大一档。
  static GcLane fileLane(uint64_t length, const GcConfig &config) {
    // 小于小文件上界才可进入小文件合批通道。
    if (length < config.small_file_size()) return GcLane::FILE_SMALL;
    // 已排除小文件后，尚未达到大文件阈值的归入中档。
    if (length < config.large_file_size()) return GcLane::FILE_MEDIUM;
    // 达到大文件阈值但不足超大文件阈值的归入大档。
    if (length < config.xlarge_file_size()) return GcLane::FILE_LARGE;
    // 长度达到最后一道阈值后归入超大档。
    return GcLane::FILE_XLARGE;
  }

  // One unit of work for the worker pools; `lane` selects the result metrics, `name` is for logs.
  // 扫描器把持久记录封装成一次内存派发，任务完成后的队列变更由闭包负责。
  struct GcJob {
    // 选择本次执行的成功、失败和耗时标签。
    GcLane lane;
    // 保存队列类型和排序键，失败日志可据此定位源记录。
    std::string name;
    // 可移动闭包持有执行所需的条目与会话视图，返回值供工作池统计。
    folly::Function<CoTryTask<void>()> job;
  };

  // 依据空间压力和会话保护窗口发布三类入口延迟。
  void refreshGcDelays();
  // 为当前准入或事务尝试取得经过时效校验的写会话视图。
  GcSessionView sessionView() const;

  // 文件基础等待时间按毫秒上报，不含读会话下限。
  static monitor::ValueRecorder gcFileDelayMs_;
  // 普通目录基础等待时间按毫秒上报，不含跨节点安全窗口。
  static monitor::ValueRecorder gcDirectoryDelayMs_;
  // 保留上次空间策略的结果及样本来源，供下一轮识别变化。
  struct GcDelayState {
    // 尚未叠加会话约束的基础等待时长。
    Duration delay;
    // 标记阶梯策略因样本不全而受默认延迟上限约束。
    bool fallback;
    // 标记本轮是否使用过仍有效的历史节点样本。
    bool usingHistory;
    // 任一字段变化都触发重新评估是否记录策略切换。
    bool operator==(const GcDelayState &) const = default;
  };
  // Last published base delays, for transition logging. Only initialization and the single
  // background refresher update policy state.
  // 文件和目录各自记住上次状态，空值代表首次发布。
  std::optional<GcDelayState> fileDelayState_, directoryDelayState_;
  // Published entry delays: files include the read-protection floor, directories the
  // cluster-wide memory-session safety floor in both checking modes.
  // Directory dispatch requires a fresh snapshot; admitted tasks retain it while running.
  // 文件入口按纳秒读取基础延迟与读保护下限的较大值，写快照另限制扫描截止时间。
  std::atomic<int64_t> gcFileDelayNs_{0};
  // 普通目录入口按纳秒读取含快照最大年龄和宽限期的等待时间。
  std::atomic<int64_t> gcDirectoryDelayNs_{0};
  // 墓碑入口按纳秒读取文件基础延迟与缓存布局保护时间之和。
  std::atomic<int64_t> gcBlobDelayNs_{0};

  // 在同一个事务里核实两个根并准备固定路径，成功后才公布目录编号。
  CoTryTask<void> initOrphanDirectories();
  // 按递归删除发起者的编号恢复权限检查所需的用户和组。
  CoTryTask<flat::UserAttr> getGcUser(flat::Uid uid);
  // 非递归检查只拦截不可变标志，递归检查还验证目录访问权限。
  static bool directoryAclAllowsGc(const Acl &acl, const flat::UserAttr &user, bool checkRecursive);
  // Whether the entry was moved to the orphan directory.
  // 返回真表示本事务已经安排迁移，遍历器应跳过该项的后续删除。
  CoTryTask<bool> moveToOrphanIfNeeded(IReadWriteTransaction &txn,
                                       const DirEntry &entry,
                                       Inode &inode,
                                       const flat::UserAttr &user,
                                       const GcInfo &parentInfo);
  // remove all logical objects stored under a blob directory's chunk id prefix — both the index and
  // data namespaces, on every chain of the directory's layout — and return how many were removed
  // (0 means the sweep found nothing and the tombstone can be dropped). Runs through the
  // BlobDirectory protocol layer over one of the GC storage clients, so each object goes through
  // the backend's logical deletion state machine, never a physical prefix drop
  // 返回本轮逻辑删除数，只有成功且为零才允许调用方移除墓碑。
  CoTryTask<size_t> scavengeBlobDirChunks(const Inode &inode);
  // 记录已完成文件的归属、长度和本轮删除块数。
  void logFileGc(const GcFile &file, size_t chunks, GcLane lane);
  // 用已删除目录保留的父编号和名称写入回收事件。
  void logDirectoryGc(const Inode &inode);

  // 在工作协程中安装停机感知上下文并按闭包结果统计一次任务。
  CoTask<void> runGcJob(GcJob job);

  // 对可重试的事务错误重新执行整个处理函数，调用方需能识别可能已提交的操作。
  template <typename H>
  std::invoke_result_t<H, IReadWriteTransaction &> runReadWrite(H handler) {
    // 退避上限设为一秒，最多重试十次，允许重试提交结果不确定的事务。
    auto retry = kv::FDBRetryStrategy({1_s, 10, true});
    // 每次处理成功后由事务包装器提交，最终失败则向调用协程返回错误。
    co_return co_await kv::WithTransaction(retry).run(kvEngine_->createReadWriteTransaction(), std::move(handler));
  }

  // 服务持有配置本体，后台刷新和扫描持续读取热更新值。
  const Config &config_;
  // 首次停机置位，扫描循环、任务和存储请求共用此停止信号。
  std::atomic_bool stop_{false};
  // 持有并发配置回调的注册凭据，释放工作池前先撤销回调。
  std::unique_ptr<config::ConfigCallbackGuard> guard_;
  // 用于构造本地分片编号和筛选属于本节点的旧目录。
  flat::NodeId nodeId_;
  // Set once after initialization commits, before serving requests or starting GC workers.
  // 固定路径的上层目录编号，防止通过修改父级绕过保护。
  InodeId trashDir_{};
  // 保存无法直接回收的子项所用的目标目录编号。
  InodeId orphanDir_{};
  // 借用服务事件日志，记录回收完成及孤儿迁移尝试。
  analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog_;
  // 为扫描和持久任务交接提供只读或读写事务。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 提供活动元数据节点列表，供分布式回收选择写入节点。
  std::shared_ptr<ICommonMgmtdClient> mgmtd_;
  // 固定路径缺失时为新目录分配全局节点编号。
  std::shared_ptr<InodeIdAllocator> idAlloc_;
  // 共享空间样本缓存和按主副布局清理文件块的实现。
  std::shared_ptr<FileHelper> fileHelper_;
  // 提供完整写会话扫描，任务可持有旧快照直到本次检查结束。
  std::shared_ptr<SessionManager> sessionManager_;
  // 保存操作层提供的读会话查询，缺失时开启读保护的文件不能据此放行。
  ReadSessionCheckFunc readSessionCheck_;
  // 递归处理时查询原发起者的当前用户属性。
  std::shared_ptr<core::UserStoreEx> userStore_;

  // Storage clients used for GC chunk removal. Round-robined per file so deletion load spreads across
  // them. Holds a single shared client by default (MetaServer::Config::num_gc_storage_clients == 0),
  // or the dedicated extra clients when configured.
  // 持有默认共享客户端或专用回收客户端，构造完成后集合保持不变。
  std::vector<std::shared_ptr<storage::client::StorageClient>> storageClients_;
  // 并发文件任务共享轮转计数，初始选择第一个客户端。
  std::atomic<size_t> storageClientCounter_{0};

  // 为一个文件选定客户端，后续分批删除可复用同一实例。
  std::shared_ptr<storage::client::StorageClient> pickStorageClient() {
    // 只需原子分配轮转序号，构造时已保证取模分母非零。
    auto idx = storageClientCounter_.fetch_add(1, std::memory_order_relaxed) % storageClients_.size();
    // 返回共享引用，使异步删除期间客户端保持存活。
    return storageClients_[idx];
  }

  // Blob-directory facades over storageClients_, one each, constructed once at startup
  // (FileHelper::createBlobDirectory) and round-robined like the clients themselves.
  // Empty when the configured client type cannot serve blob directories — blob tombstone
  // sweeps then fail with an error and their GC entries stay queued.
  // 仅保留能访问 Blob 索引的协议对象，数量可能少于存储客户端数。
  std::vector<std::shared_ptr<blobdir::BlobDirectory>> blobDirs_;
  // 墓碑清扫独立轮转，不受普通文件删除次数影响。
  std::atomic<size_t> blobDirCounter_{0};

  // 为一轮清扫选取协议对象，允许调用方区分缺少能力与目录为空。
  std::shared_ptr<blobdir::BlobDirectory> pickBlobDir() {
    // 没有可用协议对象时必须先退出，避免对空集合取模。
    if (UNLIKELY(blobDirs_.empty())) {
      // 由清扫入口把空指针转为配置错误并保留墓碑。
      return nullptr;
    }
    // 在可用对象之间原子轮转，无需借计数器同步其他状态。
    auto idx = blobDirCounter_.fetch_add(1, std::memory_order_relaxed) % blobDirs_.size();
    // 返回共享引用覆盖索引和数据两部分清扫。
    return blobDirs_[idx];
  }

  // 独占回收线程组，扫描和工作协程都退出后才释放。
  std::unique_ptr<CPUExecutorGroup> executor_;
  // 单独调度延迟刷新，避免串在某个队列扫描之后。
  std::unique_ptr<BackgroundRunner> gcRunner_;
  // 持有本地分片和扫描器，其生命周期覆盖工作池内捕获队列的闭包。
  std::unique_ptr<GcQueues> queues_;
  // 历史迁移器引用当前队列，停止时先结束迁移。
  std::unique_ptr<GcLegacyQueues> legacy_;

  // 文件池引用的独立配置副本，同时记录已同步的目标并发数。
  PriorityCoroutinePoolConfig gcFileWorkerConfig_;
  // 文件和墓碑共享支持保留名额的自定义队列。
  using FileWorkerPool = PriorityCoroutinePool<GcJob, GcWorkerQueue<GcJob>>;
  // 拥有执行文件批次和墓碑清扫的工作协程。
  std::unique_ptr<FileWorkerPool> gcWorkers_;
  // 在目录任务及其并行子批次之间共享并发预算，停机关闭以唤醒等待者。
  GcDirectoryPermits directoryPermits_;
  // 目录池单独保存并发目标，避免文件池调节影响目录任务数。
  PriorityCoroutinePoolConfig gcDirWorkerConfig_;
  // 普通目录只使用一个优先级，子批次并行度另受许可约束。
  std::unique_ptr<PriorityCoroutinePool<GcJob>> gcDirWorkers_;
  // 串行化启动补同步和热更新回调，防止较早读到的目标覆盖新值。
  std::mutex concurrencyMutex_;  // start() and the config callback both sync the pools.

  // 对比配置副本后直接调整两个池，并让目录许可上限跟随目录池。
  void syncConcurrency();
};

}  // namespace hf3fs::meta::server
