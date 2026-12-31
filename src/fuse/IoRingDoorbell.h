#pragma once

#include <folly/File.h>
#include <map>
#include <memory>
#include <mutex>
#include <sys/types.h>
#include <unordered_map>
#include <utility>

#include "common/utils/Result.h"

namespace hf3fs::fuse {
// The doorbells of io rings registered by fd. A client library makes one pipe
// per process and mount and names it in every ring registration; it writes a
// byte to it when it submits IOs or frees CQ slots, in place of posting the
// /dev/shm submit semaphore. The daemon opens the pipe's read end once (rings of
// the same pipe share it), waits on all doorbells with epoll and scans the rings
// once per ring of a doorbell, as it does per post of the semaphore. A pipe
// stays attached while a ring using it lives.
// 按描述符注册的环在提交请求或回收完成槽时通过管道提示守护进程扫描本挂载的所有环。
class IoRingDoorbells {
 public:
  // 环持有这个句柄，同一管道的最后一个句柄释放时撤销登记。
  class Doorbell;

  // 启动监听线程前创建事件集合及专用唤醒通道，失败返回系统错误。
  Result<Void> init();

  // adopts `pipe`, a read end of the pipe with identity (dev, ino); `shared`
  // tells whether a ring already attached the same pipe
  // 接管已核对属主的匿名管道非阻塞读端，成功时用 shared 区分复用和新建。
  Result<std::shared_ptr<Doorbell>> attach(folly::File pipe, dev_t dev, ino_t ino, bool &shared);

  // waits up to timeoutMs (-1 for no limit) for a doorbell to ring or for
  // wake(), drains the rung doorbells; returns how many times they rang
  // 超时以毫秒计，返回读出的管道字节总数，单次等待超时或出错都返回零。
  size_t wait(int timeoutMs);
  // ends the current or next wait()
  // 让停止回调打断阻塞等待，不增加请求扫描次数。
  void wake();

  // 查询当前登记的管道条目数，共用管道的多个环只占一项。
  size_t attached() const;

 private:
  // 将事件描述符和索引放在一起，供监听器与存活的句柄共同使用。
  struct State;
  // 初始化成功后才发布状态，句柄可让它延续到最后一次清理。
  std::shared_ptr<State> state_;
};
}  // namespace hf3fs::fuse
