#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <sys/types.h>

#include "common/utils/FdWrapper.h"
#include "common/utils/Path.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// One in-flight count for clients sharing a local directory on a host or inside one container.
// Each acquisition uses its caller's current threshold. A successful acquisition must be
// released once by the acquiring process. The kernel recovers outstanding permits on exit.
// 同一 IPC 命名空间内共享登记文件的客户端合计各端口已占名额，各自使用自己的并发上限。
class NodeSharedConcurrency {
 public:
  // 在指定目录加入已有计数或恢复中断的创建，身份校验失败时拒绝接入。
  static Result<std::shared_ptr<NodeSharedConcurrency>> open(const Path &directory);

  // 句柄在原进程析构时补还未释放的名额，独占登记文件后才尝试删除集合。
  ~NodeSharedConcurrency();
  // 以调用者本次上限尝试占一个名额，返回假表示暂不可用，错误则应停止轮询。
  Result<bool> tryAcquire(uint32_t callerLimit);
  // 只能归还本进程通过本句柄取得的名额，系统调用失败时恢复本地计数。
  Result<Void> release();

 private:
  // 接管已验证的集合编号和两个打开的文件描述符。
  NodeSharedConcurrency(int semid, FdWrapper directory, FdWrapper membership);

  // 后续增减都凭内核编号定位集合，不再按可能复用的键查找。
  int semid_;
  // 记录打开者身份，阻止子进程沿用父进程的撤销账目。
  pid_t pid_;
  // 加入和离开都对目录加排他锁，避免清理与新成员接入交错。
  FdWrapper directory_;
  // 存活期间在登记文件上持有共享锁，最后退出时尝试升级。
  FdWrapper membership_;
  // 仅统计此句柄尚未归还的数量，初始为零，跨进程总量由内核维护。
  std::atomic<uint32_t> held_{};
};

}  // namespace hf3fs::net
