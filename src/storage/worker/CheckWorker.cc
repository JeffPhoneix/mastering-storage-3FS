#include "storage/worker/CheckWorker.h"

#include <atomic>
#include <fcntl.h>
#include <fstream>
#include <thread>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "common/utils/FileUtils.h"
#include "common/utils/RobinHood.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "folly/File.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"

namespace hf3fs::storage {
namespace {

// 按目标标签记录使用字节数，供对照单目标占盘比例。
monitor::ValueRecorder targetUsedSize{"storage.target.used_size", std::nullopt, false};
// 按盘统计参与本轮容量统计且持有实例的目标数。
monitor::ValueRecorder chunkEngineTargetCount{"storage.chunk_engine.new", std::nullopt, false};
// 每种块大小以仍有存活块对象的不同位置数计数。
monitor::ValueRecorder chunk_count = monitor::ValueRecorder{"storage.chunk_engine.chunk_count", std::nullopt, false};
// 分配器已分配的槽位总字节数包含预留空间。
monitor::ValueRecorder allocated_size =
    monitor::ValueRecorder{"storage.chunk_engine.allocated_size", std::nullopt, false};
// 记录空闲槽对应的字节数，包含预分配的空组。
monitor::ValueRecorder reserved_size =
    monitor::ValueRecorder{"storage.chunk_engine.reserved_size", std::nullopt, false};
// 统计全部槽位都已占用的组。
monitor::ValueRecorder full_groups = monitor::ValueRecorder{"storage.chunk_engine.full_groups", std::nullopt, false};
// 部分占用的组计为活动组，整理时冻结的组仍在此数内。
monitor::ValueRecorder active_groups =
    monitor::ValueRecorder{"storage.chunk_engine.active_groups", std::nullopt, false};
// 已预分配且没有占用槽位的组可供后续分配。
monitor::ValueRecorder empty_groups = monitor::ValueRecorder{"storage.chunk_engine.empty_groups", std::nullopt, false};
// 汇总节点各引擎尚待补算分片校验和的块数。
monitor::ValueRecorder chunk_engine_backfill_remain =
    monitor::ValueRecorder{"storage.chunk_engine.backfill_remain", std::nullopt, false};
// 汇总元数据缓存条目数，区别于下方热点数据的字节量。
monitor::ValueRecorder meta_cache_size =
    monitor::ValueRecorder{"storage.chunk_engine.meta_cache_size", std::nullopt, false};
// 热点缓存清空后仍上报零条目，避免沿用此前的非零值。
monitor::ValueRecorder hotChunkCacheChunkCount{"storage.hot_chunk_cache.chunk_count",
                                               std::nullopt,
                                               /*resetWhenCollect=*/false,
                                               /*reportZero=*/true};
// 热点缓存占用按字节上报，采集后保留最近值。
monitor::ValueRecorder hotChunkCacheMemoryBytes{"storage.hot_chunk_cache.memory_bytes",
                                                std::nullopt,
                                                /*resetWhenCollect=*/false,
                                                /*reportZero=*/true};

// 每个数据盘独享一组记录器，盘号与目录列表下标一致。
struct Recorders {
  // 保存最近成功查询的文件系统总容量，供目标占比计算复用。
  monitor::ValueRecorder disk_capacity;
  // 本盘或共享目录探测异常时置一，采集和后续探测成功都不清零。
  monitor::ValueRecorder disk_readonly;
  // 汇合文件系统可用字节与引擎内部预留字节后的估计值。
  monitor::ValueRecorder disk_available;
  // 记录文件系统向调用者报告的可用字节数。
  monitor::ValueRecorder disk_free;
  // 空间查询成功后才开始计量，后续检查提前跳出会记作失败。
  monitor::OperationRecorder check_disk;
  // 记录所有规格中仍被存活块对象引用的不同位置数。
  monitor::ValueRecorder position_count;
  // 按存活块对象计数，同一位置可对应多个对象，区别于智能指针强引用数。
  monitor::ValueRecorder position_rc;

  // 将同一盘的路径和设备信息绑定到各项指标。
  Recorders(const monitor::TagSet &tag)
      : disk_capacity("storage.disk_info.capacity", tag, false),
        disk_readonly("storage.disk_info.read_only", tag, false),
        disk_available("storage.disk_info.available", tag, false),
        disk_free("storage.disk_info.free", tag, false),
        check_disk("storage.check_disk", tag),
        position_count("storage.chunk_engine.position_count", tag, false),
        position_rc("storage.chunk_engine.position_rc", tag, false) {}
};

}  // namespace

// 先创建主循环所需的线程池，启动时再按探测路径数扩容。
CheckWorker::CheckWorker(const Config &config, Components &components)
    : config_(config),
      components_(components),
      // 初始只配置一个线程，实际探测规模由启动参数决定。
      executors_(std::make_pair(1u, 1u), std::make_shared<folly::NamedThreadFactory>("Check")) {}

// start check worker.
// 为每个路径提交独立探测任务，最后提交读取这些结果的主循环。
Result<Void> CheckWorker::start(const std::vector<Path> &targetPaths,
                                const std::vector<SysResource::DiskInfo> &diskInfos,
                                const Path &metaRocksdbPath) {
  // 清空旧盘序的结果指针，按本次路径顺序重建。
  writableFlags_.clear();
  // 成功时间数组必须与可写标志使用相同下标。
  lastWritableTimestamps_.clear();
  // 默认没有共享路径，主循环据此跳过额外检查。
  metaPathWritableFlag_ = nullptr;
  // 同时释放工作器对旧共享时间戳的引用。
  metaPathLastWritableTimestamp_ = nullptr;
  // 为主循环和每个目录各留一个线程，使单个探测阻塞时仍可检查超时。
  executors_.setNumThreads(1 + targetPaths.size() + !metaRocksdbPath.empty(), true);
  // 按输入盘序建立状态，各探测任务只更新自己的一对原子量。
  for (auto &targetPath : targetPaths) {
    // 初始假定可写，首次探测明确失败时再反转。
    auto writableFlag = std::make_shared<std::atomic<bool>>(true);
    // 以启动时刻作为初始基线，首次探测卡住也能超时。
    auto lastWritableTimestamp = std::make_shared<std::atomic<RelativeTime>>(RelativeTime::now());
    // 按值捕获目录和两个共享指针，调用方的参数离开作用域后仍可使用。
    executors_.add([this, targetPath, writableFlag, lastWritableTimestamp] {
      // 将原子对象按引用交给循环，任务持有的共享指针保证其存活。
      checkWritableLoop(targetPath, *writableFlag, *lastWritableTimestamp);
    });
    // 工作器保留同一结果对象，供主循环按盘号读取。
    writableFlags_.push_back(std::move(writableFlag));
    // 将计时对象放入配对位置，移动局部指针不影响任务的副本。
    lastWritableTimestamps_.push_back(std::move(lastWritableTimestamp));
  }

  // 只有独立部署元数据目录时才需要跨盘共享的探测结果。
  if (!metaRocksdbPath.empty()) {
    // 首次成功或失败之前沿用初始可写状态。
    metaPathWritableFlag_ = std::make_shared<std::atomic<bool>>(true);
    // 共享目录也从任务提交前开始计算超时。
    metaPathLastWritableTimestamp_ = std::make_shared<std::atomic<RelativeTime>>(RelativeTime::now());
    // 复制可写状态的所有权，供异步任务按值捕获。
    auto writableFlag = metaPathWritableFlag_;
    // 保持时间戳与标志的生命周期一致。
    auto lastWritableTimestamp = metaPathLastWritableTimestamp_;
    // 共享路径单独执行探测，不占用任一数据盘的线程。
    executors_.add([this, metaRocksdbPath, writableFlag, lastWritableTimestamp] {
      // 使用同一套同步写入与读回校验规则。
      checkWritableLoop(metaRocksdbPath, *writableFlag, *lastWritableTimestamp);
    });
  }

  // 状态数组构造完成后再提交汇总任务，三个输入均复制到任务中。
  executors_.add([this, targetPaths, diskInfos, metaRocksdbPath] { loop(targetPaths, diskInfos, metaRocksdbPath); });
  // 标记主循环已入队，停止方从此需要等待它退出。
  started_ = true;
  // 启动成功只确认提交，不等待所有路径首次探测通过。
  return Void{};
}

// stop check worker. End all tasks immediately.
// 先等待汇总循环结束，再由线程池等待所有路径探测返回。
Result<Void> CheckWorker::stopAndJoin() {
  // 主循环和探测循环都读取此标志，已开始的系统调用继续执行。
  stopping_ = true;
  // 唤醒主循环的定时等待，探测线程通过短休眠自行退出。
  cond_.notify_one();
  // 仅当已启动且主循环未结束时轮询，探测线程不写此完成位。
  for (int i = 0; started_ && !stopped_; ++i) {
    XLOGF_IF(INFO, i % 5 == 0, "Waiting for CheckWorker@{}::loop stop...", fmt::ptr(this));
    // 不持有主循环的等待锁，每百毫秒检查一次。
    std::this_thread::sleep_for(100_ms);
  }
  // 主循环退出后仍须等待可能阻塞在目录读写中的探测任务。
  executors_.join();
  return Void{};
}

// 串行调度各项维护，用独立时间基线控制每项工作的频率。
void CheckWorker::loop(const std::vector<Path> &targetPaths,
                       const std::vector<SysResource::DiskInfo> &diskInfos,
                       const Path &metaRocksdbPath) {
  // 0. initialize records.
  // 在进入长循环前建立整组记录器，让历史值跨轮保留。
  auto recorders = [&] {
    // 用独立对象保存各盘指标，向量只移动所有权指针。
    std::vector<std::unique_ptr<Recorders>> recorders;
    // 每个目标根目录占一个下标，后续状态数组沿用该顺序。
    for (auto i = 0ul; i < targetPaths.size(); ++i) {
      // 用盘号标识实例，并附上路径和厂商方便定位设备。
      auto tag = monitor::instanceTagSet(std::to_string(i), targetPaths[i].string() + ":" + diskInfos[i].manufacturer);
      // 将记录器放入与对应引擎相同的位置。
      recorders.push_back(std::make_unique<Recorders>(tag));
    }
    // 交给主循环持有，退出时一并释放。
    return recorders;
  }();
  // 保存最近一次通过检查时的低空间判断，两次检查之间的目标刷新复用该值。
  std::vector<bool> lowSpaceVec(targetPaths.size(), false);
  // 记录整盘的扩容限制，稍后还会合并各目标自身的占比限制。
  std::vector<bool> rejectCreateChunkVec(targetPaths.size(), false);
  // 按盘抑制连续空间查询失败事件，查询恢复后复位。
  std::vector<bool> diskReadFailureReported(targetPaths.size(), false);
  // 写探测事件独立去重，空间查询成功不会直接复位它。
  std::vector<bool> diskWriteFailureReported(targetPaths.size(), false);
  // 所有盘共用一个元数据路径告警位，避免同一故障按盘重复上报。
  bool metaPathFailureReported = false;

  // 磁盘检查从默认时间点起算，首轮是否到期由相对时钟差决定。
  RelativeTime lastCheckDiskStatusTime{};
  // 会话清理独立计时，不依赖磁盘检查是否成功。
  RelativeTime lastCleanUpExpiredClientsTime{};
  // 触发请求的消费频率与目标用量刷新分开计算。
  RelativeTime lastTriggerHeartbeatTime{};
  // 目标用量从启动时开始等满首个配置周期。
  RelativeTime lastUpdateTargetUsedSizeTime = RelativeTime::now();
  // 热点块日志按自己的配置周期输出。
  RelativeTime lastDumpTopChunksTime = RelativeTime::now();
  // 补算状态首次采集需等三秒，开关变化也在此阶段应用。
  RelativeTime lastReportBackfillTime = RelativeTime::now();
  // 缓存清理间隔从主循环初始化时开始计算。
  RelativeTime lastHotChunkCacheCleanupTime = RelativeTime::now();
  // 借用前台读路径共用的热点缓存，清理由缓存内部按分片加锁。
  auto &hotChunkCache = components_.hotChunkCache;
  // 每次进入新一轮前检查停机，本轮已开始的维护步骤仍会继续。
  while (!stopping_) {
    // 等待时释放锁，唤醒后持有到本轮结束，停止方和探测线程都无需此锁。
    auto lock = std::unique_lock(mutex_);
    // 停止谓词为真便退出，普通超时才进入维护步骤。
    if (cond_.wait_for(lock, 100_ms, [&] { return stopping_.load(); })) {
      break;
    }

    // Reclaim cached bytes with expired chunk identities before disk checks.
    // 单独取清理时间，避免把后续磁盘检查耗时算到本轮之前。
    auto cleanupNow = RelativeTime::now();
    // 每轮读取缓存自身的清理配置。
    auto cleanupInterval = hotChunkCache.config().cleanup_interval();
    // 仅正间隔启用清理，距离上轮足够久才扫描。
    if (cleanupInterval > 0_s && cleanupNow - lastHotChunkCacheCleanupTime >= cleanupInterval) {
      // 先记录尝试时间，即使本次没有淘汰条目也按周期等待。
      lastHotChunkCacheCleanupTime = cleanupNow;
      // 分片锁内限量摘除身份已失效的条目，锁外释放移出的引用。
      hotChunkCache.evictUnreferenced();
    }
    // 未到清理时间也刷新当前条目数。
    hotChunkCacheChunkCount.set(hotChunkCache.totalEntries());
    // 单独读取总字节数，与条目数并非同一原子快照。
    hotChunkCacheMemoryBytes.set(hotChunkCache.totalBytes());

    // 1. reload offline targets.
    // 每轮都检查可重载目标，旧实例仍在或加载失败就留待后续轮次，盘错目标直接跳过。
    reloadOfflineTargets();

    // 2. check disk status.
    // 重载可能耗时，完成后重新取磁盘检查的时间基准。
    auto now = RelativeTime::now();
    // 本轮各盘共用同一空间预警比例。
    auto diskLowSpaceThreshold = config_.disk_low_space_threshold();
    // 独立读取限制创建的比例，两个阈值分别比较。
    auto diskRejectCreateChunkThreshold = config_.disk_reject_create_chunk_threshold();
    // 每隔至少三秒汇总探测状态，探测线程按自己的节奏运行。
    if (now - lastCheckDiskStatusTime >= 3_s) {
      // 从检查开始计时，单盘出错不会导致下一轮立即重试。
      lastCheckDiskStatusTime = now;
      XLOGF(DBG9, "check disk status start");

      // check the standalone meta rocksdb path. all chunk engines depend on it,
      // so a failure here offlines the targets on all disks.
      // 本轮各盘共用一次判定，下一轮会重查目录，但不会据此清除目标的盘错标记。
      bool metaPathBroken = false;
      // 未配置独立元数据目录时只需判断各盘自身状态。
      if (metaPathWritableFlag_ != nullptr) {
        // 读取探测线程发布的最近一次校验结果。
        bool writable = metaPathWritableFlag_->load(std::memory_order_acquire);
        // 成功时刻另行读取，两次原子加载并不构成一致快照。
        auto lastWritableTimestamp = metaPathLastWritableTimestamp_->load(std::memory_order_acquire);
        // 在读取时间戳后取当前时间，用于判断探测是否停滞。
        now = RelativeTime::now();
        // 明确失败立即判坏，仍显示可写但迟迟无新成功记录也判坏。
        if (!writable || lastWritableTimestamp + config_.check_disk_writable_timeout() <= now) {
          // 保留本轮故障判断，让每个通过本地检查的盘也执行下线。
          metaPathBroken = true;
          // 从上次成功或初始化起计算持续时长，便于区分失败和超时。
          auto elapsed = now - lastWritableTimestamp;
          // 连续故障只在首次尝试报告，逐轮检查和下线仍继续。
          if (!metaPathFailureReported) {
            // 将共享目录故障归为数据库事件，上报异常不会阻止后续下线。
            ImportantEvent::reportNoexcept(ImportantEvent::Type::RocksDBFailure,
                                           "disk_check",
                                           [&](ImportantEvent &event) {
                                             // 回调同步填入目录、探测结果与经过秒数，供故障定位。
                                             event.addField("operation", "meta_path_writable_check")
                                                 .addField("kv_path", metaRocksdbPath.string())
                                                 .addField("writable", writable)
                                                 .addField("elapsed_seconds", elapsed.asSec())
                                                 .addMetricTag(monitor::TagKey::kTag, "meta_path_writable_check");
                                           });
            // 即使事件发送未成功也抑制本段故障的重复报告。
            metaPathFailureReported = true;
          }
          XLOGF(CRITICAL,
                "check meta rocksdb path failed {}, writable {}, last writable elapsed {}",
                metaRocksdbPath,
                writable,
                elapsed.asSec());
        } else {
          // 下次再失败时允许重新报告共享目录故障。
          metaPathFailureReported = false;
        }
      }

      // 逐盘检查空间和可写性，单盘提前跳出不影响其余盘。
      for (auto i = 0ul; i < targetPaths.size(); ++i) {
        // 使用根目录查询文件系统，也用它匹配要下线的目标。
        auto &targetPath = targetPaths[i];
        // 通过同一下标更新该盘的指标和容量缓存。
        auto &recorder = *recorders[i];
        boost::system::error_code ec{};
        // 先查询文件系统空间，失败时不能用返回值计算使用率。
        auto spaceInfo = boost::filesystem::space(targetPath, ec);
        // 空间查询出错就按读故障下线，本轮不取该盘的探测结果，独立探测线程仍继续运行。
        if (UNLIKELY(ec.failed())) {
          // 同一盘连续读失败只触发一次重要事件。
          if (!diskReadFailureReported[i]) {
            // 报告空间查询故障，诊断回调执行失败也不会中断巡检。
            ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskReadFailure,
                                           "disk_check",
                                           [&](ImportantEvent &event) {
                                             // 同时记录盘号、目录及系统错误码，区分不同设备上的同类错误。
                                             event.addField("operation", "space_query")
                                                 .addField("disk_index", i)
                                                 .addField("disk_path", targetPath.string())
                                                 .addField("error_code", ec.value())
                                                 .addField("error", ec.message())
                                                 .addMetricTag(monitor::TagKey::kTag, "space_query");
                                           });
            // 在下次空间查询成功前保持读事件抑制。
            diskReadFailureReported[i] = true;
          }
          XLOGF(CRITICAL, "check disk failed {}, errno: {}", targetPath, ec.message());
          // 目标表按父目录匹配，跳过已有不可恢复标记的目标，其余置为 diskError 和 OFFLINE。
          components_.targetMap.offlineTargets(targetPath);
          // 本盘沿用此前的容量和限制状态，继续检查下一盘。
          continue;
        }

        // 缓存总字节数供稍后的单目标占比计算使用。
        recorder.disk_capacity.set(spaceInfo.capacity);
        // 此处取调用者可用空间，可能小于文件系统全部空闲空间。
        recorder.disk_free.set(spaceInfo.available);
        // 用可用字节占比的补数估算使用率，分母至少为一以避免除零。
        const double diskUsage = 1.0 - static_cast<double>(spaceInfo.available) / std::max(1ul, spaceInfo.capacity);
        // 本次查询成功后允许下次读故障重新上报。
        diskReadFailureReported[i] = false;

        // 计量后续可写性判断，提前离开作用域时守卫会自动记录失败。
        auto recordGuard = recorder.check_disk.record();
        // 读取本盘探测结果，避免汇总线程亲自执行可能阻塞的写入。
        bool writable = writableFlags_[i]->load(std::memory_order_acquire);
        // 成功时刻单独读取，可能读到新可写标志和旧时间戳的组合。
        auto lastWritableTimestamp = lastWritableTimestamps_[i]->load(std::memory_order_acquire);
        // 空间查询可能耗时，按此刻重新判断当前盘的超时。
        now = RelativeTime::now();
        // 写入或回读失败以及最后成功记录过期都会令本盘下线。
        if (!writable || lastWritableTimestamp + config_.check_disk_writable_timeout() <= now) {
          // 只读指标反映巡检结论，不修改文件系统挂载属性。
          recorder.disk_readonly.set(1);
          // 记录距最近成功的时长，超时时即使可写位仍为真也能定位。
          auto elapsed = now - lastWritableTimestamp;
          // 每盘独立抑制连续写故障，其他盘仍可报告。
          if (!diskWriteFailureReported[i]) {
            // 以磁盘写故障报告探测异常，读回内容不符也进入这里。
            ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskWriteFailure,
                                           "disk_check",
                                           [&](ImportantEvent &event) {
                                             // 附上盘号与探测状态，让事件能区分明确失败和超时。
                                             event.addField("operation", "writable_probe")
                                                 .addField("disk_index", i)
                                                 .addField("disk_path", targetPath.string())
                                                 .addField("writable", writable)
                                                 .addField("elapsed_seconds", elapsed.asSec())
                                                 .addMetricTag(monitor::TagKey::kTag, "writable_probe");
                                           });
            // 标记本盘已尝试上报，下次通过写检查才复位。
            diskWriteFailureReported[i] = true;
          }
          XLOGF(CRITICAL,
                "check disk failed {}, writable {}, last writable elapsed {}",
                targetPath,
                writable,
                elapsed.asSec());
          // 新快照中的盘错标记阻止自动重载，持有旧快照的请求仍可能引用原实例。
          components_.targetMap.offlineTargets(targetPath);
          // 跳过共享目录归因和空间阈值计算，优先保留本盘故障原因。
          continue;
        }
        // 本地探测恢复后允许报告新的写故障，与共享目录状态无关。
        diskWriteFailureReported[i] = false;
        // 本盘可写也依赖共享元数据目录，后者异常时同样不能通过。
        if (metaPathBroken) {
          // 用同一只读指标反映共享目录导致的不可用。
          recorder.disk_readonly.set(1);
          // 逐盘以数据库故障为原因下线，目标表仍会设置磁盘错误位。
          components_.targetMap.offlineTargets(targetPath, "rocksdb_failure");
          // 不把共享路径故障误记为成功检查，也不更新分配限制。
          continue;
        }
        // 仅在本地与共享路径均通过时结束成功计量。
        recordGuard.succ();

        // 达到预警线便标记空间紧张，后续按目标写入心跳信息。
        lowSpaceVec[i] = diskUsage >= diskLowSpaceThreshold;
        // 单独计算整盘拒绝标志，等于阈值也会触发。
        rejectCreateChunkVec[i] = diskUsage >= diskRejectCreateChunkThreshold;
        // 关闭扩组许可后仍可用已有空组，后台补组下限降为零，回收上限不变。
        components_.storageTargets.engines()[i]->set_allow_to_allocate(!rejectCreateChunkVec[i]);
      }
      XLOGF(DBG9, "check disk status finished");
    }

    // 3. clean up expired clients.
    // 重新取时，磁盘扫描耗时计入会话清理间隔。
    now = RelativeTime::now();
    // 清理到期才向管理服务查询，避免每轮都发起远程调用。
    if (now - lastCleanUpExpiredClientsTime >= config_.clean_up_expired_clients_interval()) {
      // 即使查询失败也推迟到下个周期再尝试。
      lastCleanUpExpiredClientsTime = now;
      // 阻塞等待带心跳的会话列表，管理服务初始化期间返回路由错误。
      auto result = components_.getActiveClientsList();
      // 只用成功获得的客户端集合判断过期，查询失败不触碰去重记录。
      if (result) {
        // 清理启用且列表非空时，仅移除不在列表、非零且超时的客户端状态。
        components_.reliableUpdate.cleanUpExpiredClients(*result);
      // 路由错误在此跳过额外日志，其他错误保留诊断信息。
      } else if (result.error().code() != StorageClientCode::kRoutingError) {
        XLOGF(ERR, "get active clients list error: {}", result.error());
      }
    }

    // 4. update target used size.
    // 会话查询可能阻塞，刷新后再判断目标用量是否到期。
    now = RelativeTime::now();
    // 按目标刷新周期合并最近盘状态与当前目标占用。
    if (now - lastUpdateTargetUsedSizeTime >= config_.update_target_size_interval()) {
      // 以本次刷新起点作为下一轮的计时基线。
      lastUpdateTargetUsedSizeTime = now;
      // 先在目标表锁内按现有快照刷新心跳用量，此时尚未应用本批空间标志。
      components_.targetMap.updateTargetUsedSize();

      // 每盘从零统计符合条件的本地目标。
      std::vector<uint32_t> targetCounts(targetPaths.size());
      // 固定本次遍历使用的表版本，存储实例由快照持有。
      auto snapshot = components_.targetMap.snapshot();
      // 以目标完整路径为键，值依次表示低空间和拒绝新建。
      robin_hood::unordered_map<Path, std::pair<bool, bool>> targetDiskState;
      // 遍历快照内所有目标，将同盘目标归入同一个计数槽。
      for (auto &[targetId, target] : snapshot->getTargets()) {
        // 排除不可恢复、已离线或没有实例的目标，避免访问失效存储对象。
        if (!target.unrecoverableOffline() && target.localState != flat::LocalTargetState::OFFLINE &&
            target.storageTarget != nullptr) {
          // 按目标记录的盘号累计，容量未知也保留目标计数。
          ++targetCounts[target.diskIndex];
          // 从实例读取当前使用字节数，表快照并未冻结用量。
          const auto usedSize = target.storageTarget->usedSize();
          // 使用目标自身标签上报，避免同盘多个目标合并。
          targetUsedSize.set(usedSize, target.storageTarget->targetTag());
          // 复用最近成功读取的整盘容量，避免逐目标重复查询。
          auto capacity = recorders[target.diskIndex]->disk_capacity.value();
          // 容量为零时不计算占比，也不向本批状态表写入该目标。
          if (capacity) {
            // 分母为整盘总容量，分子只计当前目标的用量。
            const auto ratio = static_cast<double>(usedSize) / capacity;
            // 单个目标达到占盘上限只影响自身的拒绝标志，不关闭整盘扩组许可。
            bool targetSizeExceed = ratio >= target.storageTarget->maxDiskSpaceUsageRatio();
            // 即使本目标未达上限，也要继承整盘的拒绝标志。
            bool rejectCreateChunk = rejectCreateChunkVec[target.diskIndex] || targetSizeExceed;
            // 空间预警继承自所在盘，拒绝标志则是合并后的目标级判断。
            targetDiskState[target.path] = std::make_pair(lowSpaceVec[target.diskIndex], rejectCreateChunk);
          }
        }
      }
      // 按路径发布两项标志，未列出的目标保留原值，心跳载荷只取其中的 lowSpace。
      components_.targetMap.batchUpdateDiskState(targetDiskState);
      // 按根目录遍历所有引擎，没有在线目标的盘也刷新指标。
      for (auto i = 0ul; i < targetPaths.size(); ++i) {
        // 盘号标签把整盘指标与下方分规格指标关联起来。
        auto tag = monitor::instanceTagSet(std::to_string(i));
        // 没有符合条件的目标时把计数写为零，该记录器默认不发送零值样本。
        chunkEngineTargetCount.set(targetCounts[i], tag);
        // 从引擎汇总所有规格的分配器计数。
        auto rawUsedSize = components_.storageTargets.engines()[i]->raw_used_size();
        // 取该盘记录器以复用上次文件系统查询的可用空间。
        auto &recorder = *recorders[i];
        // 将内部可复用空槽与文件系统可用空间相加，此估计值不参与前面的阈值判断。
        recorder.disk_available.set(rawUsedSize.reserved_size + recorder.disk_free.value());
        // 上报存活块对象所占的不同位置数。
        recorder.position_count.set(rawUsedSize.position_count);
        // 同时上报对象总数，便于观察同一位置对应多个对象的情况。
        recorder.position_rc.set(rawUsedSize.position_rc);

        // 由引擎填入各分配器对应的块大小。
        std::vector<uint64_t> chunk_size_list{};
        // 统计向量与大小向量按下标配对。
        std::vector<chunk_engine::RawUsedSize> used_size_list{};
        // 一次调用取回规格和对应统计，避免分别遍历时错配。
        components_.storageTargets.engines()[i]->raw_count_chunk_sizes(chunk_size_list, used_size_list);

        // 每轮为一个块大小生成一组带盘号的指标。
        for (auto j = 0ul; j < chunk_size_list.size(); ++j) {
          // 用块字节数构造可读的规格标签。
          auto chunk_size = chunk_size_list[j];
          // 同下标取得该规格的槽位和组计数。
          auto used_size = used_size_list[j];

          // 为当前规格重新建立标签集，避免沿用上一规格。
          auto tag = monitor::instanceTagSet(std::to_string(i));
          // 将规格写入通用标签维度，使同盘不同大小分开统计。
          tag.addTag(monitor::TagKey::kTag, Size::toString(chunk_size));
          // 这里按不同位置计块数，同一位置的多个对象只算一次。
          chunk_count.set(used_size.position_count, tag);
          // 已分配字节按分配槽位总数乘以块大小计算。
          allocated_size.set(used_size.allocated_size, tag);
          // 预留字节只计其中尚空闲的槽位。
          reserved_size.set(used_size.reserved_size, tag);
          // 满组的全部槽位都已使用。
          full_groups.set(used_size.full_groups, tag);
          // 部分使用的组包含整理过程中暂时冻结的组。
          active_groups.set(used_size.active_groups, tag);
          // 空组已经预分配，可直接交给后续取组请求。
          empty_groups.set(used_size.empty_groups, tag);
        }
      }
    }

    // 5. trigger heartbeat if need.
    // 沿用目标刷新前的时间样本，按间隔检查是否积累了触发请求。
    if (now - lastTriggerHeartbeatTime >= config_.heartbeat_interval()) {
      // 即使当前没有请求也推进下次检查时间。
      lastTriggerHeartbeatTime = now;
      // 分别取走心跳和路由刷新请求，额外心跳入队失败时不会把已清零的计数加回。
      components_.triggerHeartbeatIfNeed();
    }

    // 6. dump top k chunks.
    // 热点块排行使用独立周期，不随目标刷新次数输出。
    if (now - lastDumpTopChunksTime >= components_.config.top_chunks().interval()) {
      // 记录本次排行输出时间，避免每轮重复记录。
      lastDumpTopChunksTime = now;
      // 使用当前排行配置输出热点统计，不读取块数据正文。
      components_.topChunks.log(components_.config.top_chunks());
    }

    // 7. backfill count.
    // 每三秒查询补算进度并检查是否需要切换后台任务。
    if (now - lastReportBackfillTime >= 3_s) {
      // 本轮所有引擎使用同一份补算开关值。
      auto enabled = config_.enable_fragment_checksums_backfill();
      // 原子交换返回旧值，仅新旧不同才向全部引擎下发启停操作。
      auto do_switch = (enable_fragment_checksums_backfill_.exchange(enabled, std::memory_order_acq_rel) != enabled);

      // 从零汇总本轮尚未处理的块数。
      auto totalRemain = 0ul;
      // 按盘遍历各引擎，先采集状态再执行本轮开关变化。
      for (auto i = 0ul; i < targetPaths.size(); ++i) {
        // 借用盘号对应的引擎，任务本身由 Rust 引擎持有。
        auto &engine = components_.storageTargets.engines()[i];
        // 获取切换前的补算状态，其中包含后台任务留下的错误。
        auto status = engine->raw_query_backfill_status();
        // 用启动时扫描的总数扣除已处理和跳过的块数，估算值为零也不能断定线程已退出。
        totalRemain += status->remaining();
        // 引擎留有错误时按调试致命级别记录，此分支不主动重启任务。
        if (status->has_error()) {
          XLOGF(DFATAL, "{}", std::string{status->error()});
        }

        // 开关未变化时只观察进度，任务自行结束也不会在此自动重启。
        if (do_switch) {
          // 按新值选择启动或等待停止，各盘依次执行。
          if (enabled) {
            // 引擎在工作器锁内检查运行状态，已在运行时不重复创建线程。
            engine->raw_start_backfill_worker();
          } else {
            // 引擎请求补算线程退出并等待结束，可能推迟下一盘的检查。
            engine->raw_stop_backfill_worker();
          }
        }
      }
      // 上报切换前采集到的各盘剩余块数之和。
      chunk_engine_backfill_remain.set(totalRemain);

      // 元数据缓存独立计数，不与热点数据缓存字节数混用。
      uint64_t totalMetaCacheSize = 0;
      // 所有引擎均参与统计，与补算是否启用无关。
      for (auto &engine : components_.storageTargets.engines()) {
        // 累加每个引擎元数据缓存的条目数。
        totalMetaCacheSize += engine->raw_meta_cache_len();
      }
      // 将全节点缓存条目总数写入本轮指标。
      meta_cache_size.set(totalMetaCacheSize);

      // 以本轮使用的时间样本安排下一次状态检查。
      lastReportBackfillTime = now;
    }
  }
  // 通知停止方主循环已结束，独立探测线程可能仍在执行。
  stopped_ = true;
  XLOGF(INFO, "CheckWorker@{}::loop stopped", fmt::ptr(this));
}

// 对一个目录反复做写入回读校验，并向主循环发布结果和成功时间。
void CheckWorker::checkWritableLoop(const Path &path,
                                    std::atomic<bool> &writableFlag,
                                    std::atomic<RelativeTime> &lastWritableTimestamp) {
  // 每轮探测前检查停止位，在途文件操作不会被这个标志取消。
  while (!stopping_) {
    // 同步执行一次完整探测，阻塞期间由主循环根据旧时间戳判断超时。
    bool writable = checkWritable(path);
    // 只有读回内容一致才推进成功时间。
    if (writable) {
      // 先发布可写结果，读取方此时仍可能取得上一次成功时间。
      writableFlag.store(true, std::memory_order_release);
      // 再发布本次成功时刻，供主循环下轮检查新鲜度。
      lastWritableTimestamp.store(RelativeTime::now(), std::memory_order_release);
    } else {
      // 失败立即发布不可写，保留旧时间戳以计算距上次成功的时长。
      writableFlag.store(false, std::memory_order_release);
    }

    // sleep 3s.
    // 最多休眠三十小段，每段前检查停止请求，避免退出时等满三秒。
    for (auto i = 0; !stopping_ && i < 30; ++i) {
      // 单段等待一百毫秒，实际探测间隔还包含文件操作时间。
      std::this_thread::sleep_for(100_ms);
    }
  }
}

// 启动加载与周期巡检通过同一探测文件校验目录的同步写入和读回能力。
bool CheckWorker::checkWritable(const Path &path) {
  // 每次复用目录中的固定文件，探测结束后保留它。
  auto file_path = path / ".hf3fs_check";
  // 用本次时间生成对照内容，以便识别读回的旧数据。
  auto content = fmt::format("{}", UtcClock::now());

  try {
    // 创建或截断探测文件并同步写入，局部文件对象在回读前关闭描述符。
    auto f = folly::File(file_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_SYNC);
    // 单次写入完整时间文本，直接检查返回的实际字节数。
    auto ret = ::write(f.fd(), content.data(), content.length());
    // 负值和短写都判为失败，本次不循环补写。
    if (ret != (ssize_t)content.length()) {
      XLOGF(ERR, "write {} failed: {} != {}", file_path, ret, content.length());
      // 将写入异常交给启动检查或后台探测调用者处理。
      return false;
    }
  // 将打开文件等操作抛出的标准异常收敛为探测失败。
  } catch (std::exception &e) {
    XLOGF(ERR, "write {} failed: {}", file_path, e.what());
    // 不再读回可能未完整更新的文件。
    return false;
  }

  // 写端离开作用域后重新按路径读取文件内容。
  auto result = loadFile(file_path);
  // 即使写入长度正确，无法回读也不能确认目录可用。
  if (result.hasError()) {
    XLOGF(ERR, "open {} failed: {}", file_path, result.error());
    // 把回读错误与写入失败统一反馈为不可写。
    return false;
  }
  // 逐字节一致才返回成功，读到旧内容或额外数据都算失败。
  return *result == content;
}

}  // namespace hf3fs::storage
