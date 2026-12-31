#pragma once

#include <cstddef>

namespace hf3fs::net {

// Used only by the CQ polling thread. A CQE without an event can be a normal race;
// require several consecutive productive periodic polls (each finding completions
// before rearming, with no channel event in between) before retiring the CQ.
// 每个 IBSocket 各自计数，只有轮询该连接的事件循环线程读写 polls_。
class CQNotificationWatchdog {
 public:
  // `required` consecutive productive periodic polls retire the connection; values
  // below kMinPolls (including zero) disable detection.
  // 返回真时由 pollWith 标记本地通知停滞并尝试将 QP 置错，在途 RDMA 仍须等到末项完成。
  bool observe(size_t required, bool receivedEvent, bool periodicPoll, bool hadCompletions) {
    // 两次轮询结束后若连接不处于 READY，pollWith 就传入零阈值，清除之前的计数。
    if (required < kMinPolls || receivedEvent) {
      // cqGetEvent 实际取到通知也会打断计数，无需等套接字向设备批量确认。
      reset();
      return false;
    }
    // 只有 handleEvents(0) 对应周期补查，普通 epoll 回调没读到通知时保留原计数。
    if (!periodicPoll) {
      return false;
    }
    // hadCompletions 只反映重新订阅前的第一次轮询。
    if (!hadCompletions) {
      // 第一次轮询为空就打断连续命中，第二次读到的完成可能刚好在重新订阅期间到达。
      reset();
      return false;
    }
    // 阈值可热更新，调低后若已有轮数足够，本轮无需再递增。
    if (polls_ < required) {
      // 同一轮读到多个完成项也只算一次。
      ++polls_;
    }
    // 达标后若 QP 置错失败，IBSocket 通过 cqRecoveryPending_ 在后续轮询中重试，无需重新累计。
    return polls_ >= required;
  }

 private:
  // 只清除连续命中记录，已上报的停滞标志仍由 IBSocket 保留。
  void reset() { polls_ = 0; }

  // 单次补查可能恰好先于通知到达，阈值小于两轮时停用检测。
  static constexpr size_t kMinPolls = 2;
  // 按本连接被补查的轮次计数，事件循环轮到其他桶时不会推进。
  size_t polls_ = 0;
};

}  // namespace hf3fs::net
