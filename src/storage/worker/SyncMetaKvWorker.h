#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <mutex>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/Duration.h"

namespace hf3fs::storage {

// 节点组件提供按盘排列的块引擎和告警所需的路径。
struct Components;

// 定期并行同步各盘文件系统并清理同步所覆盖的脏块标记。
class SyncMetaKvWorker {
 public:
  // 同步节奏可热更新，停机时另做一次收尾同步。
  class Config : public ConfigBase<Config> {
    // 旧元数据键值库的同步间隔已退出调度逻辑。
    CONFIG_DEPRECATED(sync_meta_kv_interval);
    // 从上批开始计时，默认三秒到期，零间隔仍须等下一次 100 毫秒轮询。
    CONFIG_HOT_UPDATED_ITEM(flush_chunk_engine_interval, 3_s);
  };

  // 借用配置与组件，直到最后一批同步协程全部结束。
  SyncMetaKvWorker(const Config &config, Components &components);

  // 仅提交调度循环，首轮同步由间隔决定。
  Result<Void> start();

  // 已启动时等待末轮同步结束，单盘失败不会通过此接口返回。
  Result<Void> stopAndJoin();

 protected:
  // 定时触发整批同步，观察到停机请求后再执行最后一批。
  void loop();

  // 每个引擎运行一个协程，调用线程等所有协程返回。
  void flushChunkEngines();

 private:
  // 记录工作器的对象生命周期，独立于各盘同步指标。
  ConstructLog<"storage::SyncMetaKvWorker"> constructLog_;
  // 调度循环通过此引用读取最新同步间隔。
  const Config &config_;
  // 组件须保留各盘引擎和路径，直到末批协程用完引擎并填完故障事件。
  Components &components_;
  // 同一线程池承担等待整批完成的循环和执行同步的协程。
  folly::CPUThreadPoolExecutor executors_;

  // 条件等待使用此锁，单盘协程不靠它保护各自的失败位。
  std::mutex mutex_;
  // 允许停止方提前唤醒正在等待下次检查的循环。
  std::condition_variable cond_;
  // 发布停机请求，不取消已开始的引擎同步。
  std::atomic<bool> stopping_ = false;
  // 记录是否提交过调度任务，供停机方决定是否等待。
  std::atomic<bool> started_ = false;
  // 末轮全部返回后置位，即使其中某盘失败也可退出。
  std::atomic<bool> stopped_ = false;
  // 每盘独占一个字节，记录是否尝试过告警，同步成功或引擎数量变化时重置。
  std::vector<uint8_t> chunkEngineFlushFailed_;
};

}  // namespace hf3fs::storage
