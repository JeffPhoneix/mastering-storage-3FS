#pragma once

#include <atomic>
#include <condition_variable>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <mutex>

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/SysResource.h"
#include "storage/service/TargetMap.h"

namespace hf3fs::storage {

// 组件提供目标表、块引擎、热点缓存以及管理服务客户端。
struct Components;

// 独立探测每个目录的可写性，由主循环汇总健康状态并维护节点信息。
class CheckWorker {
 public:
  // 这些热更新项分别控制容量判断、探测时效和周期维护。
  class Config : public ConfigBase<Config> {
    // 到期采集目标用量并应用最近的盘级判断，磁盘检查另按三秒间隔调度。
    CONFIG_HOT_UPDATED_ITEM(update_target_size_interval, 10_s);
    // 旧紧急回收比例已废弃，当前按两个使用率阈值判断。
    CONFIG_DEPRECATED(emergency_recycling_ratio);
    // 使用率达到此比例就标记空间紧张，供目标心跳携带。
    CONFIG_HOT_UPDATED_ITEM(disk_low_space_threshold, 0.96);
    // 达到此比例时先关闭整盘扩组许可，目标的拒绝标志等刷新用量时再合并。
    CONFIG_HOT_UPDATED_ITEM(disk_reject_create_chunk_threshold, 0.98);
    // 从最近成功或启动时刻起算，达到时限就判异常，无需等阻塞的探测返回。
    CONFIG_HOT_UPDATED_ITEM(check_disk_writable_timeout, 60_s);
    // 配置变化时统一启停各引擎的分片校验和补算线程。
    CONFIG_HOT_UPDATED_ITEM(enable_fragment_checksums_backfill, false);
    // 控制消费心跳和路由刷新请求的频率，不保证每次都发包。
    CONFIG_HOT_UPDATED_ITEM(heartbeat_interval, 1_s);
    // Interval between expired-client cleanups.  Each round calls mgmtd
    // ListClientSessions (one RPC per storage node), so keep it long to avoid
    // piling load onto mgmtd in large clusters.  Test setups override this
    // with a short interval to exercise the cleanup.
    // 按此间隔向管理服务查询活跃会话，查询失败也等待下一周期。
    CONFIG_HOT_UPDATED_ITEM(clean_up_expired_clients_interval, 1_h);
  };

  // 组件和配置均由外部持有，需要覆盖全部探测任务的生命周期。
  CheckWorker(const Config &config, Components &components);

  // start check worker. `metaRocksdbPath` is the optional standalone root path of
  // chunk engine meta RocksDBs. if non-empty, its writability is checked as well and
  // all targets are offlined when it fails.
  // 路径与设备信息按盘号对应，独立元数据库目录非空时增加共享探测任务。
  Result<Void> start(const std::vector<Path> &targetPaths,
                     const std::vector<SysResource::DiskInfo> &diskInfos,
                     const Path &metaRocksdbPath = {});

  // stop check worker. End all tasks immediately.
  // 请求主循环和各探测循环退出，等待在途系统调用返回。
  Result<Void> stopAndJoin();

  // check hf3fs path writable or not.
  // 同步写入并读回一致才成功，启动加载直接检查返回值，后台探测则把结果交给主循环。
  static bool checkWritable(const Path &path);

 protected:
  // 汇总各盘探测结果，更新目标状态并调度缓存清理和心跳等维护工作。
  void loop(const std::vector<Path> &targetPaths,
            const std::vector<SysResource::DiskInfo> &diskInfos,
            const Path &metaRocksdbPath);

  // 每个目录单独循环，失败只发布失败位，保留上次成功时间。
  void checkWritableLoop(const Path &path,
                         std::atomic<bool> &writableFlag,
                         std::atomic<RelativeTime> &lastWritableTimestamp);

  // 仅在本地离线、公开状态或迁移计划允许且旧实例已释放时尝试重载，盘错目标除外。
  void reloadOfflineTargets();

 private:
  // 记录对象的构造与析构，区分工作器寿命和任务运行时间。
  ConstructLog<"storage::CheckWorker"> constructLog_;
  // 主循环按检查阶段读取当前配置，探测线程使用固定休眠间隔。
  const Config &config_;
  // 借助所属组件发布目标变更并查询管理服务。
  Components &components_;
  // 线程数按一个主循环加每个探测路径一个线程设置。
  folly::CPUThreadPoolExecutor executors_;

  // 盘号映射到最近一次读写校验结果，主循环与探测任务共享原子对象。
  std::vector<std::shared_ptr<std::atomic<bool>>> writableFlags_;
  // 同盘最后成功时刻按相同下标保存，用于识别阻塞中的探测。
  std::vector<std::shared_ptr<std::atomic<RelativeTime>>> lastWritableTimestamps_;
  // 未配置独立元数据路径时为空，否则其故障影响所有数据盘。
  std::shared_ptr<std::atomic<bool>> metaPathWritableFlag_;
  // 共享目录单独计时，避免数据盘成功掩盖元数据库路径阻塞。
  std::shared_ptr<std::atomic<RelativeTime>> metaPathLastWritableTimestamp_;

  // 主循环在条件等待时释放此锁，探测线程通过原子量传递结果。
  std::mutex mutex_;
  // 停机时只需唤醒主循环，各探测线程分段休眠并自行复查。
  std::condition_variable cond_;
  // 所有循环共用停止请求，置位不能中断正在阻塞的读写。
  std::atomic<bool> stopping_ = false;
  // 主循环入队后置位，未启动时停止方跳过等待。
  std::atomic<bool> started_ = false;
  // 只表示主循环退出，各路径探测任务另由线程池回收。
  std::atomic<bool> stopped_ = false;
  // 保存上次应用的补算开关，初值关闭，只有变化时才向引擎下发。
  std::atomic<bool> enable_fragment_checksums_backfill_ = false;
};

}  // namespace hf3fs::storage
