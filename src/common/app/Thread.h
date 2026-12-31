#pragma once

namespace hf3fs {

// 只调整调用线程的信号掩码，新线程继承创建者当时的设置。
class Thread {
 public:
  // 启动工作线程前屏蔽 SIGINT 和 SIGTERM，返回掩码操作是否成功。
  static bool blockInterruptSignals();
  // 解除当前线程对这两个信号的屏蔽，不恢复启动前的掩码，失败返回假。
  static bool unblockInterruptSignals();
};

}  // namespace hf3fs
