#pragma once

#include <cstddef>

namespace hf3fs::net {

// Used only by the CQ polling thread. A CQE without an event can be a normal race;
// require several consecutive productive periodic polls (each finding completions
// before rearming, with no channel event in between) before retiring the CQ.
// 每个套接字由轮询线程独自记录通知缺失的轮次，避免把一次正常的通知竞态判成故障。
class CQNotificationWatchdog {
 public:
  // `required` consecutive productive periodic polls retire the connection; values
  // below kMinPolls (including zero) disable detection.
  // pollWith 每轮调用一次，返回真时由调用方停用连接并尝试将队列对转入错误态。
  bool observe(size_t required, bool receivedEvent, bool periodicPoll, bool hadCompletions) {
    // 阈值小于二时停用检测，非 READY 时调用方传零，实际取到通道事件也会打断计数。
    if (required < kMinPolls || receivedEvent) {
      // 清掉之前积累的轮次，重新启用检测后从头判断。
      reset();
      // 本轮已有通知或检测已停用，无需触发恢复。
      return false;
    }
    // 有 epoll 事件驱动但没取到通道通知时，不能当作周期补查。
    if (!periodicPoll) {
      // 保留已有轮次，等待下一次周期补查或真实通知。
      return false;
    }
    // 只看重新订阅前的完成项，订阅后第二次轮询才发现的完成项不计入。
    if (!hadCompletions) {
      // 周期补查为空会打断连续命中，即使通道一直没有事件。
      reset();
      // 空队列本身不能证明通知停滞。
      return false;
    }
    // 已达到当前阈值就停止累加，避免计数持续增长。
    if (polls_ < required) {
      // 同一轮读到多个完成项也只算一次。
      ++polls_;
    }
    // 达标后 pollWith 会尝试强制 QP 进入错误态，失败则留待下轮重试，仍须轮询终态完成项。
    return polls_ >= required;
  }

 private:
  // 轮询线程直接清零，通道事件的批量确认由套接字另行管理。
  void reset() { polls_ = 0; }

  // 至少两轮才能排除仅一次补查命中的情形。
  static constexpr size_t kMinPolls = 2;
  // 保存连续有完成项却无通知的周期轮数，初始尚无命中。
  size_t polls_ = 0;
};

}  // namespace hf3fs::net
