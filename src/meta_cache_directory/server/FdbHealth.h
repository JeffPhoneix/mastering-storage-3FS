#pragma once

#include <algorithm>
#include <mutex>
#include <optional>

#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::meta_cache_directory::server {

// One per directory server, updated only by shard lifecycle observations and
// read by RPC probes. This is a snapshot, not an independent health worker.
// Recovery, capacity and individual shard ownership do not affect this state.
// 本机所有分片共用一个时间戳，单片持续读失败可能被其他分片的成功读取掩盖。
class FdbHealth {
 public:
  // Grant one startup grace period before publishing any shard. Starting a
  // later shard must not renew it or overwrite an actual successful read.
  // 监听就绪后按当时的检查周期给首轮控制读取留出时间。
  void start(Duration cadence = 0_ns) {
    // 与后台成功记录互斥，避免启动时间覆盖先完成的真实观测。
    std::lock_guard lock(mutex_);
    // 只允许尚无时间基准的节点初始化宽限期。
    if (!lastSuccess_) {
      // 用启动时钟计时，后续探测从这个固定时刻计算经过时间。
      lastSuccess_ = BootClock::now();
      // 保留启动时采用的调度间隔，直到控制读取成功。
      lastSuccessCadence_ = cadence;
    }
  }

  // 正常控制轮次的首个分片读取成功即刷新快照，后续迁移事务和登记恢复不调用此入口。
  void recordSuccess(Duration cadence = 0_ns) {
    // 与探测共用锁，使时间戳和周期始终来自同一次更新。
    std::lock_guard lock(mutex_);
    // 记录读操作完成时刻，后续安装失败不会撤销这次观测。
    lastSuccess_ = BootClock::now();
    // 用本次读取后的配置替换旧周期余量。
    lastSuccessCadence_ = cadence;
  }

  // 批量探测传入当前超时容忍量和检查周期，整个检查只访问内存。
  Result<Void> check(Duration timeout, Duration cadence) {
    // 持锁到判定结束，避免读取一半时其他分片刷新快照。
    std::lock_guard lock(mutex_);
    // A shorter hot-updated cadence wakes the lifecycle, but a probe may run
    // before that new observation completes. Preserve the old scheduling
    // allowance until a real success adopts the new cadence. Its deadline is
    // still anchored to lastSuccess_: configuration changes never renew it.
    // 周期缩短时沿用较大余量，周期变长时也允许等到下一轮检查。
    return checkLocked(timeout + std::max(cadence, lastSuccessCadence_));
  }

 private:
  // 调用者已持锁，按传入的完整有效窗口判断最近一次观测是否过期。
  Result<Void> checkLocked(Duration validFor) const {
    // 还没有时间基准时放行，已有基准则到达截止点即失效。
    if (lastSuccess_ && BootClock::now() - *lastSuccess_ >= std::chrono::nanoseconds(validFor))
      // 返回请求拒绝供控制器判断失败持续时间，本地不直接修改分片模式。
      return makeError(RPCCode::kRequestRefused, "directory server cannot access FDB");
    // 监听已启动但 start 尚未设置基准时也放行，成功不代表目标分片已激活。
    return Void{};
  }

  // 串行化各分片后台写入和各探测批次读取的同一对字段。
  std::mutex mutex_;
  // 空值表示尚未初始化，之后保存启动基准或最近成功的启动时钟时间。
  std::optional<BootTime> lastSuccess_;
  // 与上方时间配对的调度余量，未指定周期时不额外延长。
  Duration lastSuccessCadence_ = 0_ns;
};

}  // namespace hf3fs::meta_cache_directory::server
