#pragma once

#include <memory>
#include <mutex>
#include <string_view>

#include "common/utils/Duration.h"
#include "common/utils/FdWrapper.h"
#include "common/utils/Path.h"

namespace hf3fs::net {

// One inbound bandwidth bucket per local RDMA port. Keep the file linked in a
// host-local directory scoped to the current boot (e.g. /dev/shm) while clients run.
// 同一主机目录内按设备名和端口号共享入站带宽预算。
class NodeSharedRDMABandwidth {
 public:
  // 用端口线速、比例和突发秒数建立映射，启动即参与时必须与活跃策略一致。
  static Result<std::unique_ptr<NodeSharedRDMABandwidth>> open(const Path &directory,
                                                               std::string_view deviceName,
                                                               uint8_t portNum,
                                                               uint64_t lineRateBytesPerSec,
                                                               double ratio,
                                                               double burstSeconds,
                                                               bool participate = true);
  // 释放本地映射并随描述符关闭撤销成员锁，文件中的预留继续保留。
  ~NodeSharedRDMABandwidth();

  // Hot joins pin the published policy even when the requested settings differ.
  // False means the join succeeded with different settings. A leave returns true
  // and preserves all outstanding reservations.
  // 热加入返回假表示已持成员锁并跟随现行策略，退出成功返回真且保留已有预留。
  Result<bool> setParticipating(bool participate, double ratio, double burstSeconds);

  // On success the bytes are charged. Wait the indicated duration before admission.
  // On timeout the bucket is unchanged. Rate zero denotes unlimited bandwidth.
  // Call only for requests admitted to the shared path. They may finish reserving
  // on this mapping after the client switches to local admission.
  // 空结果表示本次未扣费，零时长表示可立即继续，正时长表示已预留且需等待。
  std::optional<Duration> reserve(uint64_t bytes, Duration maxWait) const;

  // Publish a change to all attachments. Concurrent clients applying the same change
  // converge; a conflicting update returns an error without changing the shared policy.
  // 用换算后的每秒字节数和突发秒数比对旧策略，已发布目标策略时也算成功。
  Result<Void> updatePolicy(double oldRatio, double oldBurstSeconds, double newRatio, double newBurstSeconds);

 private:
  // 映射中的策略与虚拟到达时间由同一端口的所有成员共享。
  struct State;
  // 接管已完成格式检查的映射和维护成员锁的文件描述符。
  NodeSharedRDMABandwidth(FdWrapper fd, State *state, uint64_t lineRateBytesPerSec, bool participating)
      // 保留打开文件描述，避免离开初始化函数就撤销成员锁。
      : fd_(std::move(fd)),
        // 保存映射首地址供预留、发布和析构使用。
        state_(state),
        // 固定本次附着时的字节线速，后续用它还原新旧策略。
        lineRateBytesPerSec_(lineRateBytesPerSec),
        // 初始参与状态与打开时是否取得成员锁一致。
        participating_(participating) {}

  // 通过此描述符串行化跨进程更新并维护本句柄成员身份。
  FdWrapper fd_;
  // 指向共享文件的读写映射，退出共享模式后仍可服务先前的请求。
  State *state_;
  // 端口每秒可传字节数，零线速不能用于正比例限流。
  uint64_t lineRateBytesPerSec_;
  // 同一打开文件描述上的文件锁不能区分本对象的线程，先用互斥量串行更新。
  std::mutex updateMutex_;
  // 在更新锁下记录是否持有成员读锁，未参与时禁止发布策略。
  bool participating_;
};

}  // namespace hf3fs::net
