#pragma once

#include <atomic>
#include <folly/Random.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <memory>
#include <vector>

#include "common/utils/BoundedQueue.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Result.h"
#include "storage/aio/AioStatus.h"
#include "storage/aio/BatchReadJob.h"
#include "storage/store/StorageTargets.h"

namespace hf3fs::test {
struct StorageShutdownTestHelper;
}

namespace hf3fs::storage {

// 多个常驻任务共享读队列，每个任务独占一个环并串行处理取到的批次切片。
class AioReadWorker {
 public:
  // 由服务组件持有配置，队列和线程池在构造时确定容量。
  class Config : public ConfigBase<Config> {
    // 同时决定常驻任务数和停机时投递的退出标记数。
    CONFIG_ITEM(num_threads, 32ul);
    // 队列按迭代器计容量，一个槽位可以代表多笔读。
    CONFIG_ITEM(queue_size, 4096u);
    // 每轮按物理段数限流，一笔读跨越的文件区间过多时可分轮提交。
    CONFIG_ITEM(max_events, 512u);
    // 每轮回收都重读此阈值，实际等待数还受已提交段数限制。
    CONFIG_HOT_UPDATED_ITEM(min_complete, 128u);

    // 保留旧开关，启动路径直接创建 io_uring 状态。
    CONFIG_ITEM(enable_io_uring, false);                    // deprecated.
    // 旧等待策略已停用，当前循环会排空本轮在途段。
    CONFIG_HOT_UPDATED_ITEM(wait_all_inflight, false);      // deprecated.
    // 旧偏移量不参与当前按环深度执行的限流。
    CONFIG_HOT_UPDATED_ITEM(inflight_control_offset, 128);  // deprecated.
    // 兼容旧引擎名称，当前工作线程不据此选择后端。
    CONFIG_HOT_UPDATED_ITEM(ioengine, "libaio");            // deprecated.
  };

  // 借用配置并预设固定线程数，让每个阻塞取队列的任务都有执行线程。
  AioReadWorker(const Config &config)
      : config_(config),
        // 有界队列满时让后续生产者等待空位。
        queue_(config.queue_size()),
        // 线程池的最小和最大线程数相同，线程名用于定位读任务。
        executors_(std::make_pair(config_.num_threads(), config_.num_threads()),
                   std::make_shared<folly::NamedThreadFactory>("AioRead")) {}
  // 析构时也执行停机流程，回收仍在执行的任务。
  ~AioReadWorker();

  // 调用方须传入可解引用的切片，入队返回后仍须保留批次并等待 complete。
  CoTask<void> enqueue(AioReadJobIterator job) { co_await queue_.co_enqueue(job); }

  // 等所有任务报告建环结果，有失败就向组件启动方返回错误。
  Result<Void> start();

  // 通过队列通知各任务停止，并同步等到线程池退出。
  Result<Void> stopAndJoin();

 protected:
  // 在所属线程内反复取切片，收到空指针标记才结束。
  Result<Void> run(IoUringStatus &aioStatus);

 private:
  // 允许停机测试检查私有队列和执行器状态。
  friend struct hf3fs::test::StorageShutdownTestHelper;

  // 记录读工作器对象的构造与析构边界。
  ConstructLog<"storage::AioReadWorker"> constructLog_;
  // 热更新项由任务运行时读取，配置对象须覆盖工作器生命周期。
  const Config &config_;
  // 队列按值保存游标、过滤策略和计时起点，请求与结果仍由调用方持有。
  BoundedQueue<AioReadJobIterator> queue_;

  // 每个常驻任务在此池内同步等待队列和内核完成事件。
  folly::CPUThreadPoolExecutor executors_;
  // 原子累计已结束初始化的任务数，建环失败也占一个名额。
  std::atomic<uint32_t> initialized_{};
  // 互斥锁串行化各线程的错误写入和启动方读取，成功任务不覆盖失败。
  folly::Synchronized<Result<Void>, std::mutex> initResult_{Void{}};
};

}  // namespace hf3fs::storage
