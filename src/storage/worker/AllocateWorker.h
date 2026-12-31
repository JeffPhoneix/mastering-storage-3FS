#pragma once

#include <atomic>
#include <condition_variable>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <mutex>

#include "storage/service/TargetMap.h"

namespace hf3fs::storage {

// 节点组件持有工作器及其访问的磁盘引擎。
struct Components;

// 用两条后台循环分别维护预分配空组库存和迁移分散的块。
class AllocateWorker {
 public:
  // 引擎按物理槽宽分别统计空组数和空闲字节，恰好 4 MiB 仍属普通规格。
  class Config : public ConfigBase<Config> {
    // 普通规格空组少于下限时补组，盘禁止扩容时引擎将下限置零。
    CONFIG_HOT_UPDATED_ITEM(min_remain_groups, 4ul);
    // 普通规格空组超过上限才回收多余组。
    CONFIG_HOT_UPDATED_ITEM(max_remain_groups, 8ul);
    // 大于 4 MiB 的规格默认无需主动补组。
    CONFIG_HOT_UPDATED_ITEM(min_remain_ultra_groups, 0ul);  // greater than 4MiB
    // 禁止扩容时仍按此上限回收多余的大块空组。
    CONFIG_HOT_UPDATED_ITEM(max_remain_ultra_groups, 4ul);
    // Free slot bytes per size class, including preallocated empty groups.
    // 普通规格空闲槽总字节数严格超过此值才尝试整理。
    CONFIG_HOT_UPDATED_ITEM(max_reserved_bytes, 1_TB);
    // 大块规格单独判断整理阈值，计量单位也是字节。
    CONFIG_HOT_UPDATED_ITEM(max_reserved_ultra_bytes, 1_TB);
    // 旧的块数配置已废弃，整理路径只读取字节阈值。
    CONFIG_DEPRECATED(max_reserved_chunks, max_reserved_ultra_chunks);
  };

  // 借用配置和组件，调用方需保持两者存活至线程池退出。
  AllocateWorker(const Config &config, Components &components);

  // 提交两个常驻任务，无需等待首次扫描完成。
  Result<Void> start();

  // 等待两条循环退出并回收线程，已派发的整理任务会先收尾。
  Result<Void> stopAndJoin();

 protected:
  // 默认逐盘调整空组数，整理模式则按盘和规格类别派发任务并等待整批完成。
  void loop(bool isCompact = false);

 private:
  // 跟踪对象构造和析构，线程退出另由计数确认。
  ConstructLog<"storage::AllocateWorker"> constructLog_;
  // 保存热更新配置引用，供循环按轮读取。
  const Config &config_;
  // 从所属组件取得按相同盘序排列的引擎和设备信息。
  Components &components_;
  // 常驻循环和被等待的整理任务共享线程池。
  folly::CPUThreadPoolExecutor executors_;

  // 只配合条件变量等待，不串行化两个循环的引擎调用。
  std::mutex mutex_;
  // 停机唤醒一个等待者，另一个可在超时后检查停止位。
  std::condition_variable cond_;
  // 两条循环共用退出请求，初值允许进入首轮。
  std::atomic<bool> stopping_ = false;
  // 两个任务都提交后置位，未启动时无需等退出计数。
  std::atomic<bool> started_ = false;
  // 从零开始按循环计数，达到二表示分配和整理均已退出。
  std::atomic<uint32_t> stopped_{};
};

}  // namespace hf3fs::storage
