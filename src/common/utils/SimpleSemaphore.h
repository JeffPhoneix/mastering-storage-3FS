#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>

namespace hf3fs {
// 为执行器阻塞队列提供按等待登记次序分配许可的线程信号量。
class SimpleSemaphore {
 public:
  // 保留队列模板统一要求的选项类型，本实现没有额外等待参数。
  struct Options {};

  // 接受队列传入的空配置，初始无许可且无人等待。
  SimpleSemaphore(Options opts);

  // 发布一份许可，优先直接交给队首，本实现无论是否唤醒线程都返回真。
  bool post();
  // 阻塞到取得一份许可，返回时该份许可已经消费。
  void wait();
  // 不登记等待节点，只有能立即取走许可才成功。
  bool try_wait();
  // 毫秒时长只传给条件变量，首次取锁和醒后重新取锁都可能推迟返回。
  bool try_wait_for(std::chrono::milliseconds time);

 private:
  // 调用者须持有互斥量，检查排队情况并尝试消耗积存许可。
  bool fastWait();

  // 同时保护许可计数、等待链表及节点完成标记，串行化超时与通知。
  std::mutex mu_;
  // 仅累计无人接收时发布的许可，等待人数由链表单独表示。
  int64_t count_{0};

  // 等待节点由阻塞调用的栈帧持有，信号量仅借用其地址。
  struct Waiter;
  // 指向最早登记的等待者，空指针表示新许可应存入计数。
  Waiter *head = nullptr;
};
}  // namespace hf3fs
