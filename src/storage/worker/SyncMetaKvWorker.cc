#include "storage/worker/SyncMetaKvWorker.h"

#include <memory>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "storage/event/Event.h"
#include "storage/service/Components.h"
#include "storage/store/ChunkEngine.h"

namespace hf3fs::storage {
namespace {

// 按盘统计同步耗时和成败，包括清理脏标记的时间。
monitor::OperationRecorder flushChunkEngineRecorder{"storage.engine_flush"};
// 成功时采样本次清理涉及的不同块数，单位为块。
monitor::DistributionRecorder flushChunkEngineSize{"storage.engine_flush.size"};

}  // namespace

// 将节点引擎的定期同步交给专用线程池。
SyncMetaKvWorker::SyncMetaKvWorker(const Config &config, Components &components)
    : config_(config),
      components_(components),
      // 八个线程中调度循环占用一个，其余可执行各盘同步。
      executors_(std::make_pair(8u, 8u), std::make_shared<folly::NamedThreadFactory>("SyncMetaKv")) {}

// 提交持有当前对象指针的长期任务，返回时可能尚未执行。
Result<Void> SyncMetaKvWorker::start() {
  // 后续定时等待和末轮同步都由这一个循环负责。
  executors_.add([this] { loop(); });
  // 记录停机时需要等候的任务已经入队。
  started_ = true;
  return Void{};
}

// 等调度循环完成收尾并回收执行同步的线程。
Result<Void> SyncMetaKvWorker::stopAndJoin() {
  // 发布退出请求，正在等待整批结果的线程会在批次结束后观察它。
  stopping_ = true;
  // 唤醒定时等待以尽快进入末轮。
  cond_.notify_one();
  // 未启动时跳过轮询，否则等待末轮结束标志。
  for (int i = 0; started_ && !stopped_; ++i) {
    XLOGF_IF(INFO, i % 5 == 0, "Waiting for SyncMetaKvWorker@{}::loop stop...", fmt::ptr(this));
    // 每百毫秒复查一次，单盘阻塞会延长停机等待。
    std::this_thread::sleep_for(100_ms);
  }
  // 确认执行器内没有继续访问组件的任务。
  executors_.join();
  return Void{};
}

// 以相对时钟调度同步，正常轮次和停机轮次串行执行。
void SyncMetaKvWorker::loop() {
  // 从循环启动时算起，首次定期同步也要等满间隔。
  RelativeTime lastFlushChunkEngineTime = RelativeTime::now();
  // 每批完成后重新判断是否转入停机收尾。
  while (!stopping_) {
    // 定时等待释放此锁，返回后持锁到本轮结束，停止方直接写原子位。
    auto lock = std::unique_lock(mutex_);
    // 谓词为真时跳出周期调度，仍会执行循环外的同步。
    if (cond_.wait_for(lock, 100_ms, [&] { return stopping_.load(); })) {
      break;
    }

    // 用本次唤醒时刻衡量距上次开始已经过去多久。
    const auto now = RelativeTime::now();
    // 每次检查都重读间隔，缩短间隔可使本轮立即到期。
    if (now - lastFlushChunkEngineTime >= config_.flush_chunk_engine_interval()) {
      // 先推进时间起点，批次耗时也计入下一次间隔。
      lastFlushChunkEngineTime = now;
      // 等全部引擎返回才进入下轮，避免并发重置失败记录。
      flushChunkEngines();
    }
  }

  // 即使刚做过定期同步也再试一批，切换代次后的新写入仍可能留下脏标记。
  flushChunkEngines();
  XLOGF(INFO, "SyncMetaKvWorker@{}::loop stopped", fmt::ptr(this));
  // 只确认收尾尝试结束，磁盘错误由日志和事件反映。
  stopped_ = true;
}

// 构造绑定到本工作器线程池的逐盘任务并集中等待。
void SyncMetaKvWorker::flushChunkEngines() {
  // 暂存已指定执行器的协程，交给批量收集器启动。
  std::vector<folly::coro::TaskWithExecutor<Void>> tasks;
  // 引擎数量变化时旧下标对应的告警状态可能已失效。
  if (chunkEngineFlushFailed_.size() != components_.storageTargets.engines().size()) {
    // 在派发协程前统一重置，执行期间不调整底层数组。
    chunkEngineFlushFailed_.assign(components_.storageTargets.engines().size(), false);
  }
  // 盘号从零起，与引擎及路径列表的顺序一致。
  auto idx = 0;
  // 每个引擎只对应本批一个任务，彼此写不同的失败标志。
  for (auto &engine : components_.storageTargets.engines()) {
    // 按值固定盘号并借用引擎，外层会等待所有借用结束。
    tasks.push_back(folly::coro::co_invoke([this, &engine, idx]() -> CoTask<Void> {
                      // 以盘号关联本次操作指标和清理数量。
                      auto tag = monitor::instanceTagSet(std::to_string(idx));
                      // 成功路径显式结束计量，其他路径由守卫析构记录失败。
                      auto guard = flushChunkEngineRecorder.record(tag);

                      // Rust 桥接层通过此字符串返回错误，成功时保持为空。
                      std::string error;
                      // 原始错误类别仅在有错误文本时用于事件分类。
                      uint8_t rawErrorKind = 0;
                      // 引擎先切换代次，syncfs 失败时保留旧标记，已推进的代次不回退。
                      // 同步成功后每满 4096 条标记提交一次删除，后续出错不会回滚已提交的批次。
                      auto cnt = engine->raw_sync_and_clear_dirty_chunks(rawErrorKind, error);
                      // 零块既可能是成功也可能是失败，须以错误串区分。
                      if (error.empty()) {
                        // 任一次成功都结束本盘连续告警抑制期。
                        chunkEngineFlushFailed_[idx] = false;
                        // 将同步和标记清理合并记作一次成功操作。
                        guard.succ();
                        // 返回值按块标识去重，同一块仍可能带有更新代次的脏标记。
                        flushChunkEngineSize.addSample(cnt, tag);
                      } else {
                        // 将桥接层字节还原成引擎错误类别。
                        const auto errorKind = static_cast<ChunkEngineErrorKind>(rawErrorKind);
                        // 仅数据库和输入输出错误进入重要事件通道。
                        const bool reportable =
                            errorKind == ChunkEngineErrorKind::RocksDB || errorKind == ChunkEngineErrorKind::Io;
                        // 同一盘首次出现这两类错误之一时尝试告警，随后两类共用同一个抑制标志。
                        if (!chunkEngineFlushFailed_[idx] && reportable) {
                          // 将数据库故障与磁盘写故障分开统计。
                          const auto eventType = errorKind == ChunkEngineErrorKind::RocksDB
                                                     ? ImportantEvent::Type::RocksDBFailure
                                                     : ImportantEvent::Type::DiskWriteFailure;
                          // 通过回调补充当前盘的现场信息，报告失败不改变协程结果。
                          ImportantEvent::reportNoexcept(eventType, "chunk_engine_flush", [&](ImportantEvent &event) {
                            // 盘号对应同下标目标根目录，错误文本保留底层原因。
                            event.addField("operation", "flush")
                                .addField("disk_index", idx)
                                .addField("disk_path", components_.storageTargets.targetPaths()[idx].string())
                                .addField("error", error)
                                .addMetricTag(monitor::TagKey::kTag, "flush");
                          });
                          // 即使报告未送达也抑制重复告警，后续批次仍照常同步此盘。
                          chunkEngineFlushFailed_[idx] = true;
                        }
                        XLOGF(ERR, "flush chunk engine {} failed: {}", idx, error);
                      }

                      // 单盘失败也返回 Void，本批不重试，末批失败也不传给停机方。
                      co_return Void{};
                    }).scheduleOn(&executors_));
    // 下一任务使用下一盘号，不改变已捕获的下标。
    idx += 1;
  }

  // 阻塞调度线程直至整批协程结束，随后才可复用逐盘状态。
  folly::coro::blockingWait(folly::coro::collectAllRange(std::move(tasks)));
}

}  // namespace hf3fs::storage
