#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>

#include "chunk_engine/src/cxx.rs.h"
#include "common/monitor/Recorder.h"
#include "common/utils/CoLockManager.h"
#include "common/utils/Path.h"
#include "fbs/storage/Common.h"
#include "storage/aio/BatchReadJob.h"
#include "storage/store/ChunkEngine.h"
#include "storage/store/PhysicalConfig.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {

// 一个本地目标封装共享盘引擎中的一个键前缀，目标表和在途更新可共同持有它。
class StorageTarget : public enable_shared_from_this<StorageTarget> {
 public:
  // 沿用块引擎配置，读缓冲、点查策略和提交同步选项都从这里取得。
  using Config = ChunkEngine::Config;

 protected:
  // 由目标管理器按盘号构造，先绑定引擎，再通过创建或加载确定目标身份。
  StorageTarget(const Config &config, uint32_t diskIndex, chunk_engine::Engine &engine, std::string_view diskModel);

 public:
  // create storage target.
  // 允许目录已存在，检查到正式配置时拒绝创建，检查和写入分两步执行。
  Result<Void> create(const PhysicalConfig &config);

  // load storage target.
  // 从指定目录恢复目标身份，布局、路径或设备校验失败时不安装配置。
  Result<Void> load(const Path &path);

  // get target id. [guaranteed loaded]
  // 将配置中的整数包装成目标表使用的强类型编号。
  TargetId targetId() const { return TargetId{targetConfig_.target_id}; }

  // get chain id. [guaranteed loaded]
  // 返回当前绑定的复制链号，尚未绑定时可以为零。
  ChainId chainId() const { return ChainId{targetConfig_.chain_id}; }

  // get prefix for chunk engine. [guaranteed loaded]
  // for older versions of the target, use the chain ID as the prefix; for newer versions of the target, the assigned
  // engine ID will be used as the prefix.
  // 读写和清理都用同一物理前缀，迁链后它可以与当前链号不同。
  PrefixId prefixId() const { return PrefixId{targetConfig_.prefix()}; }

  // set chain id.
  // 默认只绑定尚未分链的目标，迁链时由目标表显式要求覆盖。
  Result<Void> setChainId(ChainId chainId, bool force = false);

  // set max disk space usage ratio.
  // 保存新的容量比例阈值，写配置失败时保留内存中的旧值。
  Result<Void> setMaxDiskSpaceUsageRatio(double ratio);

  // get disk index.
  // 返回根目录在节点配置中的下标，更新工作线程据此选择磁盘队列。
  uint32_t diskIndex() const { return diskIndex_; }

  // get target path. [guaranteed loaded]
  // 返回目标子目录的副本，父目录用于反查共享引擎。
  Path path() const { return targetConfig_.path; }

  // get max disk space usage ratio for current target.
  // 巡检将目标用量除以整盘容量后与此阈值比较。
  double maxDiskSpaceUsageRatio() const { return targetConfig_.max_disk_space_usage_ratio; }

  // A page starts at pageBegin (inclusive) in this target's metadata key order.
  // Administrative scans always supply a count. Internal full sync and dumps omit it.
  // 省略数量时忽略起点并扫描整个目标，显式传零则在校验游标后返回空页。
  // 全量扫描把仅有在写版本的块追加到末尾，不能用全量结果的顺序推算分页游标。
  Result<Void> getAllMetadata(ChunkMetaVector &metadataVec,
                              const ChunkId *pageBegin = nullptr,
                              std::optional<uint32_t> maxCount = std::nullopt);
  // 返回严格排在末项之后的首个现存键，成功但无值表示已到末尾。
  Result<std::optional<ChunkId>> nextMetadataChunkId(const ChunkId &lastId);

  // Fresh per-call metadata view; writing entries may increase the page size beyond maxCommitted.
  // 本次视图只覆盖 [begin, coveredEnd)，重试或续页会重新取视图，边界可能变化。
  Result<SyncChunkPage> querySyncChunkPage(const SyncChunkBoundary &begin,
                                           const SyncChunkBoundary &upperBound,
                                           uint32_t maxCommitted);

  // lock chunk.
  // 同步和更新按目标内的块编号互斥，未立即获得锁时调用方须等待守卫。
  auto lockChunk(folly::coro::Baton &baton, const ChunkId &chunk, const std::string &tag) {
    // 队列借用调用方的通知对象，守卫记录的是申请时的队首标签，等待期间不会刷新。
    return chunkLocks_.lock(baton, chunk.data(), tag);
  }

  // try lock chunk shared.
  // 只尝试取得共享锁，发生冲突时返回未持锁的守卫且不排队。
  auto tryLockChunkShared(folly::coro::Baton &baton, const ChunkId &chunk, const std::string &tag) {
    // 已有读者时也要检查等待队列，后来的读者不能越过已排队的写者。
    return chunkLocks_.tryLockShared(baton, chunk.data(), tag);
  }

  // lock a batch of chunks.
  // 对去重后的块集合按固定顺序取独占锁，返回值同时维持通知对象与锁的寿命。
  CoTask<std::pair<std::unique_ptr<folly::coro::Baton[]>, std::vector<CoLockManager<>::Guard>>> lockChunks(
      const std::set<ChunkId> &chunkIds,
      const std::string &tag) {
    // 一把锁独占一个通知对象，等待不同块时不能复用已触发的信号。
    auto batons = std::make_unique<folly::coro::Baton[]>(chunkIds.size());
    // 保存已经取得的锁，后续等待期间仍排斥对这些块的更新。
    std::vector<CoLockManager<>::Guard> lockGuards;
    // 按去重后的块数一次预留全部守卫的位置。
    lockGuards.reserve(chunkIds.size());
    // 下标关联有序集合中的当前块和它的通知对象。
    auto i = 0ul;
    // 按块号递增取锁，避免两批请求反序持锁并相互等待。
    for (auto &chunkId : chunkIds) {
      // 用块号的原始字节与单块同步操作竞争同一个队列。
      auto lockGuard = chunkLocks_.lock(batons[i], chunkId.data(), tag);
      // 已排队但尚未获得锁时才挂起当前协程。
      if (!lockGuard.locked()) {
        XLOGF(DBG1, "write wait lock on chunk {}, current owner: {}, req: {}", chunkId, lockGuard.currentTag(), tag);
        // 等前一持有者释放并通知本项后再申请下一把锁。
        co_await lockGuard.lock();
      }
      // 移交守卫，防止本轮局部对象析构时提前解锁。
      lockGuards.push_back(std::move(lockGuard));
      // 下一块使用尚未触发的通知对象。
      ++i;
    }
    // 将整批锁交给调用方，守卫析构时仍可访问数组中的通知对象。
    co_return std::make_pair(std::move(batons), std::move(lockGuards));
  }

  // Lock a sorted batch with true for shared reads and false for exclusive updates.
  // 更新入口已拒绝同批重复块，按块号取齐锁后还须复查路由和存储实例是否仍匹配。
  CoTask<std::pair<std::unique_ptr<folly::coro::Baton[]>, std::vector<CoLockManager<>::Guard>>> lockChunks(
      const std::map<ChunkId, bool> &chunkModes,
      const std::string &tag) {
    // 通知数组的元素数对应不同块的数量，与同一块出现的请求数无关。
    auto batons = std::make_unique<folly::coro::Baton[]>(chunkModes.size());
    // 同一个容器管理共享和独占守卫，退出作用域时逐一释放。
    std::vector<CoLockManager<>::Guard> lockGuards;
    // 为每个块的最终锁模式预留一个位置。
    lockGuards.reserve(chunkModes.size());
    // 从首个通知对象开始，与有序映射同步推进。
    auto i = 0ul;
    // 共享和独占请求遵守相同的取锁次序，避免混合批次反序等待。
    for (const auto &[chunkId, shared] : chunkModes) {
      // 真值申请共享锁，假值独占该键，互斥范围限于使用本锁表的操作。
      auto lockGuard = shared ? chunkLocks_.lockShared(batons[i], chunkId.data(), tag)
                              : chunkLocks_.lock(batons[i], chunkId.data(), tag);
      // 若队列尚未放行本项，先记录所等的锁模式和持有者。
      if (!lockGuard.locked()) {
        XLOGF(DBG1,
              "{} wait lock on chunk {}, current owner: {}, req: {}",
              shared ? "read" : "write",
              chunkId,
              lockGuard.currentTag(),
              tag);
        // 保留前面已取得的锁，直到当前块也允许按所选模式访问。
        co_await lockGuard.lock();
      }
      // 把已获准的访问权转入结果集合，继续申请剩余块。
      lockGuards.push_back(std::move(lockGuard));
      // 将下一个块与新的等待信号配对。
      ++i;
    }
    // 一并返回守卫引用的通知数组，避免协程返回后引用失效。
    co_return std::make_pair(std::move(batons), std::move(lockGuards));
  }

  // try lock channel.
  // 可靠更新按客户端和通道组成的键尝试独占，争用时由上层返回通道忙供重试。
  auto tryLockChannel(folly::coro::Baton &baton, const std::string &key) { return channelLocks_.tryLock(baton, key); }

  // prepare aio batch read. These jobs must belong to the same chain.
  // 同批任务须全部已持有块引用或全部需要查表，调用方逐项检查 preparedResult。
  void aioPrepareBatchRead(std::span<AioReadJob *> jobs,
                           bool readUncommitted = false,
                           bool updateAccessTsPrimary = false,
                           bool updateAccessTsSecondary = false);

  // update chunk (write/remove/truncate).
  // 更新线程将本地更新结果写入任务并通知等待者，提交另由元数据队列执行。
  void updateChunk(UpdateJob &job);

  // 丢弃已暂存的候选，保留已提交版本，调用方须持有对应块锁直到任务完成。
  void discardChunks(UpdateJob &job);

  // Process a batch of persist and commit jobs from the same disk.
  // 同盘任务可跨目标合批，批处理填好各自结果后逐个唤醒。
  void commitChunks(std::span<UpdateJob *> jobs);

  // Query one encoding region. The chunk engine returns IDs beginning with >= 0x80 in ascending byte order;
  // lower IDs retain the legacy complemented-byte scan order.
  // 在单一编码区间查询，返回顺序取决于块编号采用的键编码。
  Result<std::vector<std::pair<ChunkId, ChunkMetadata>>> queryChunks(const ChunkIdRange &chunkIdRange);

  // Batch query with the same per-range ordering and encoding restrictions as queryChunks.
  // With any positive maxNumChunkIdsToProcess, end == begin.rangeEndForCurrentChunk() selects an exact point.
  // 按输入区间分组返回元数据，任一区间编码非法会使批量调用失败。
  Result<std::vector<std::vector<std::pair<ChunkId, ChunkMetadata>>>> batchQueryChunks(
      const std::vector<ChunkIdRange> &chunkIdRanges);

  // 按微秒时间区间 [begin, end) 扫描，续页时跳过起始时间下已读到的 lastChunkId。
  Result<std::vector<ChunkMeta>> queryChunksByTimestamp(const TimestampRange &range, uint32_t maxCount);

  // query chunk.
  // 精确查找一个块，缺失时保留元数据未找到错误供上层区分。
  Result<ChunkMetadata> queryChunk(const ChunkId &chunkId);

  // 按前缀累计整段物理容量的字节数，读取计数失败时记日志并返回零，与没有用量无法区分。
  uint64_t usedSize() const { return ChunkEngine::chainUsedSize(engine_, prefixId()); }

  // 列举本前缀下尚未提交的块编号，查询失败与空集合分别返回。
  Result<std::vector<ChunkId>> uncommitted() const { return ChunkEngine::queryUncommittedChunks(engine_, prefixId()); }

  // Commit pending writes when recovering the last serving replica.
  // 恢复期间调用方须暂停该前缀的前台操作，引擎会提交在写表中的全部候选，包括待删除项。
  Result<Void> resetUncommitted(ChainVer chainVer);

  // record real read.
  // 读段满足所需长度后，按实际返回字节和从任务开始算起的耗时采样。
  void recordRealRead(uint32_t bytes, Duration latency) const;

  // disk monitor tag.
  // 读取按盘号聚合的标签，供读失败等磁盘指标使用。
  auto &tag() const { return diskTag_; }

  // Disk write metrics, including the disk model prefix.
  // 批量提交从首个任务取此标签，同盘写指标带有设备型号前缀。
  auto &writeTag() const { return writeTag_; }

  // target tag.
  // 以目标编号区分同盘各目标的用量与读取字节数。
  auto &targetTag() const { return targetTag_; }

  // target tag.
  // 同步更新使用带额外线程标记的目标标签，与普通更新分开统计。
  auto &syncingTargetTag() const { return syncingTargetTag_; }

  // check alive or not.
  // 下线时把存活标记留给目标表，旧快照或在途作业仍持有本对象时，弱引用就不会过期。
  std::weak_ptr<bool> aliveWeakPtr() const { return alive_; }

  // global serial number.
  // 可靠更新先拒绝旧序号，同序号再核对实例代次，重载后不复用上代的成功响应。
  auto generationId() const { return generationId_; }

 private:
  // 在物理配置就绪后用真实目标编号替换构造时的占位标签。
  void initTargetTags();

  // 借用节点配置中的目标子配置，操作时读取相应开关。
  const Config &config_;
  // 由目标持有存活标记，外部观察弱引用是否过期，无需读取布尔值。
  std::shared_ptr<bool> alive_ = std::make_shared<bool>();
  // 同一根目录内的目标共享盘号和对应的工作队列。
  uint32_t diskIndex_;
  // 每次构造从进程内原子计数器取得新代次，不写入物理配置。
  uint32_t generationId_;
  // 借用管理器按盘持有的引擎，目标自身不负责关闭它。
  chunk_engine::Engine &engine_;
  // 用盘号标识磁盘级读请求和实际读段。
  monitor::TagSet diskTag_;
  // 在盘号基础上附加设备型号的前十六个字节。
  monitor::TagSet writeTag_;
  // 创建或加载成功后按实际目标编号构造的指标维度。
  monitor::TagSet targetTag_;
  // 从目标标签派生并附加同步标记，供同步写路径选择。
  monitor::TagSet syncingTargetTag_;
  // 保存目录身份、复制链、物理键前缀及容量阈值的内存副本。
  PhysicalConfig targetConfig_;
  // 只串行化本实例的两个配置写接口，链号和容量比例的读取接口不取此锁。
  std::mutex configMutex_;
  // 以块编号为键协调本目标的同步、校验和更新，作用域限于当前对象。
  CoLockManager<> chunkLocks_;
  // 独立于块锁，保护可靠更新对同一客户端通道的去重检查与结果更新。
  CoLockManager<> channelLocks_;
};

}  // namespace hf3fs::storage
