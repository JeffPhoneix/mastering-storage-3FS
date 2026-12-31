#include <folly/experimental/coro/BlockingWait.h>
#include <folly/init/Init.h>
#include <gflags/gflags.h>
#include <thread>

#include "client/blob_kv/cli/CliSupport.h"
#include "client/blob_kv/maintenance/KeyChainMaintainers.h"
#include "client/blob_kv/maintenance/LeakSweeper.h"
#include "client/blob_kv/maintenance/MaintenanceLoop.h"
#include "client/blob_kv/maintenance/StatsJournal.h"
#include "client/blob_kv/maintenance/StatsScanner.h"
#include "client/blob_kv/maintenance/TableDirectory.h"
#include "client/blob_kv/maintenance/TablePurger.h"

// 服务配置给出集群配置位置和维护参数，启动时必须指定路径。
DEFINE_string(config, "", "Service TOML path (references cluster_config)");

// 常驻入口把目录发现、统计合并、快速回收和七类逐表任务放到同一执行器。
int main(int argc, char **argv) {
  gflags::SetUsageMessage("BlobKV maintenance service: --config=maintenance.toml");
  // 初始化 Folly 并解析命令行，之后才能读取配置路径。
  folly::init(&argc, &argv);
  using namespace hf3fs;
  using namespace hf3fs::blob_kv;
  using namespace hf3fs::blob_kv::maintenance;
  // 缺少路径时在创建客户端和后台线程前退出。
  if (FLAGS_config.empty()) {
    fmt::print(stderr, "Require --config\n");
    return EXIT_FAILURE;
  }
  // 让 SIGINT 和 SIGTERM 只置停止标志，由各循环在检查点收尾。
  cli::installStopHandlers();
  // 主线程、目录和在途扫描都观察同一个原子标志。
  std::atomic<bool> &stopRequested = cli::stopRequested();
  // 运行时持有访问 KeyStore 和 ChunkStore 的客户端，寿命覆盖退出时的合并。
  internal::Runtime runtime(FLAGS_config);
  // 保留维护配置的引用，各循环在调度时另取快照。
  const auto &config = runtime.maintenanceConfig();
  // 线程数只在启动时读取，各类扫描的链并发另由配置分配。
  folly::CPUThreadPoolExecutor executor(config.threads(),
                                        std::make_shared<folly::NamedThreadFactory>("BlobKvMaintain"));
  // All four outlive the loops that use them.
  // 跨循环共享每张表最近一次 Pending 和候选写入的时间。
  TableActivity activity;
  // 目录集中读取表和统计记录，刷新时也清除已退出维护的活动记录。
  TableDirectory directory(stopRequested, activity);
  // 把按表积累的增量交给使用同一运行时的 Catalog 合并回调。
  StatsJournalBuffer journal(catalogStatsMerge(runtime));
  // 退出时不排空或持久化提示，重启后仍可由启用的回收扫描重新发现候选。
  ReclaimQueue reclaimQueue(kDefaultReclaimQueueCapacity);
  // 依赖集合只借用主线程对象，复制到各表维护器也不会转移所有权。
  const MaintainerDeps deps{.runtime = runtime,
                            .activity = activity,
                            .journal = journal,
                            .stop = stopRequested,
                            .reclaimQueue = reclaimQueue};
  // 后台运行器统一跟踪已提交的协程，退出时可一次请求取消并等待结束。
  BackgroundRunner runner(&executor);
  // 目录任务自行循环，首次发现完成前逐表任务读到空指针。
  runner.startOnce("Catalog", [&] { return directory.run(runtime); });
  // 独立定时合并让扫描步骤无须等待每次统计写入。
  runner.startOnce("StatsJournal", [&] { return journal.run(stopRequested); });
  // 快速回收按到期提示点查候选，与逐链扫描使用不同的并发份额。
  runner.startOnce("FastReclaim",
                   [&] { return runFastReclaimLoop(runtime, directory, reclaimQueue, journal, stopRequested); });
  // Pending, Candidate, Reclaim and Compaction keep a cursor per key chain for each table.
  // 按固定的键链列表分配游标，不能用随版本变化的 HDD 链数代替。
  const size_t keyChains = runtime.client().keyStore().chains().size();
  // 每类工作只向运行器登记一次，协程内部持续轮询，停用后也能响应重新启用。
  const auto start = [&](MaintenanceLoop loop, MaintainerFactory newMaintainer) {
    // 调度名称供运行器标识任务，是否启用由循环持续检查。
    runner.startOnce(std::string(loopSchedule(config, loop).name),
                     // 按值保留循环类型和工厂，避免异步执行时引用已返回的形参。
                     [&, loop, newMaintainer] { return runMaintenanceLoop(deps, directory, loop, newMaintainer); });
  };
  using enum MaintenanceLoop;
  // 收集 Pending 的同时记录活动，供统计和空闲跳过判断使用。
  start(kPending, [&] { return std::make_unique<PendingCollector>(deps, keyChains); });
  // 检查循环负责观察引用，只有单槽且允许回收时才兼做删除。
  start(kCandidate, [&] { return std::make_unique<CandidateMaintainer>(deps, keyChains, kCandidate); });
  // 回收扫描另建游标，即使快速队列丢失提示也能按表补查。
  start(kReclaim, [&] { return std::make_unique<CandidateMaintainer>(deps, keyChains, kReclaim); });
  // 压缩器按表保留未装满窗口的源块编号。
  start(kCompaction, [&] { return std::make_unique<Compactor>(deps, keyChains); });
  // 统计扫描器独立保存跨步骤的范围进度和最近统计记录。
  start(kStats, [&] { return std::make_unique<StatsScanner>(deps); });
  // 泄漏扫描器针对启用统计日志的表检查 HDD 引用。
  start(kLeakSweep, [&] { return std::make_unique<LeakSweeper>(deps); });
  // 清理循环从删除目录取表，推进过期表的清理和验证。
  start(kPurge, [&] { return std::make_unique<TablePurger>(deps); });
  XLOGF(INFO, "BlobKV maintenance service started; online reclaim={}", config.reclaim());
  // 主线程按调度周期检查信号，后台协程自行推进各表。
  while (!stopRequested.load(std::memory_order_relaxed)) {
    // 空表标识代表服务心跳，不能据此认定某张表已完成一轮。
    recordMaintenanceProgress(Uuid{}, "service");
    // 仅阻塞主线程，维护线程池继续工作。
    std::this_thread::sleep_for(kScheduleInterval);
  }
  // Signal first, then drain all loops before destroying their executor or Runtime.
  // 请求取消并等运行器的在途计数归零，此后各循环不再追加增量。
  folly::coro::blockingWait(runner.stopAll());
  // The loops have stopped adding changes: merge what they left once more.
  // 在线程池销毁前再取一批，包含周期合并失败后回填的增量，本次失败不再重试。
  folly::coro::blockingWait(journal.mergeAtExit().scheduleOn(&executor));
  // 退出码表示服务完成收尾，未承诺所有表的增量都已写入。
  return EXIT_SUCCESS;
}
