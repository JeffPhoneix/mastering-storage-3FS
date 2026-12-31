#include "SimpleSemaphore.h"

#include <folly/logging/xlog.h>

namespace hf3fs {
// 每次阻塞申请在栈上建立一个节点，以独立条件变量接收定向通知。
struct SimpleSemaphore::Waiter {
  // 链内指向下一名等待者，空指针同时标记未入链或已摘除。
  Waiter *next = nullptr;
  // 反向链接使超时者可直接退出，队首的前驱就是队尾。
  Waiter *prev = nullptr;
  // 发布方只需通知被选中的节点，无需唤醒整条队列。
  std::condition_variable cv;
  // 仅当发布方已把一份许可交给本节点时置真，超时摘链不会置真。
  bool done = false;

  // 在互斥量保护下将新节点接到环形链表尾部，返回更新后的队首。
  static Waiter *add(Waiter *head, Waiter *waiter) {
    // 没有旧等待者时需要单独建立首尾相接的环。
    if (!head) {
      // 单节点的后继指回自身，摘链时据此识别最后一人。
      waiter->next = waiter;
      // 反向也指向自身，使下次追加能统一通过队首找到尾部。
      waiter->prev = waiter;
      // 只要没有先超时摘链，该节点就会收到下一份许可。
      return waiter;
    }
    // 在改动队首前驱前保存原尾节点。
    auto *p = head->prev;
    // 新尾的后继绕回最早登记的等待者。
    waiter->next = head;
    // 新节点保留原尾作为前驱，便于中途超时退出。
    waiter->prev = p;
    // 让正向遍历经过新尾后再回到队首。
    p->next = waiter;
    // 更新尾部入口，下一次追加将接在本节点之后。
    head->prev = waiter;
    // 追加不改变下一份许可的接收顺序。
    return head;
  }

  // 发布方和等待方共用摘链操作，允许对已经移除的节点再次清理。
  static Waiter *remove(Waiter *head, Waiter *waiter) {
    // 发布方可能在唤醒线程前就已摘下该节点。
    if (waiter->next == nullptr) {
      // 不再改动链表，保留其他等待者当前的先后顺序。
      return head;
    }
    // 自环表示这是最后一个等待者。
    if (waiter->next == waiter) {
      // list only contains waiter, new head is nullptr after remove
      // 清空入口，之后发布的许可可以积存在计数中。
      head = nullptr;
    } else {
      // remove waiter from list
      // 多人等待时先定位待移除节点两侧的邻居。
      auto *p = waiter->prev;
      // 后继也可能成为下一位接收许可的人。
      auto *n = waiter->next;
      // 前驱跳过退出者，避免再沿正向链接访问其栈内存。
      p->next = n;
      // 补齐反向链接，保证之后仍能从队首定位队尾。
      n->prev = p;
      // 只有移除最早登记者才需要移动入口。
      if (head == waiter) {
        // 让下一位等待者优先接收后续许可。
        head = n;
      }
    }
    // reset next and prev to distinguish dangling waiter
    // 清空后继作为已摘链标记，等待线程恢复后据此跳过重复删除。
    waiter->next = nullptr;
    // 断开反向引用，不再保留其他线程的栈地址。
    waiter->prev = nullptr;
    // 调用处用返回值替换入口，兼顾队首退出与中途超时。
    return head;
  }
};

// 队列只传入占位选项，许可计数与链表入口采用成员初值。
SimpleSemaphore::SimpleSemaphore([[maybe_unused]] Options opts) {}

// 将一份新许可直接交给最早等待者，或在无人等待时保留。
bool SimpleSemaphore::post() {
  // 与超时摘链互斥，避免选中节点后其所属线程先行返回。
  auto lock = std::unique_lock(mu_);
  // 队首存在时直接交付，后来的尝试者不能取走这份许可。
  if (auto *node = head; node) {
    // 先移除接收者，下一次发布就不会重复选中它。
    head = Waiter::remove(head, node);
    // 先写完成标记，使等待者重新持锁后能确认自己已获许可。
    node->done = true;
    // 仍在锁内通知，接收方必须重新拿到锁才能销毁栈上节点。
    node->cv.notify_one();
  } else {
    // 无人排队时累积一份许可供后续快速申请消费。
    ++count_;
  }
  // 两条路径都报告成功，不能用该返回值判断是否真的唤醒了线程。
  return true;
}

// 在调用者已持锁的前提下检查能否免排队取得许可。
bool SimpleSemaphore::fastWait() {
  // 既要有积存许可又要没有在先等待者，防止新请求插队。
  if (!head && count_ > 0) {
    // 在同一临界区扣减，其他消费者不会取得同一份许可。
    --count_;
    // 返回成功后调用者无需再登记节点。
    return true;
  }
  // 保持计数不变，由调用方选择排队或直接失败。
  return false;
}

// 无时限等待使用栈节点，退出前必须确认链表不再引用它。
void SimpleSemaphore::wait() {
  // 每个等待线程独享条件变量和完成标记。
  Waiter waiter;
  // 从检查余量到入队连续持锁，防止发布方在两步间错过本请求。
  auto lock = std::unique_lock(mu_);
  // 未直接取得许可才进入阻塞路径。
  if (!fastWait()) {
    // 将栈节点登记到队尾后，发布方才能按次序找到它。
    head = Waiter::add(head, &waiter);
    // 等待时释放互斥量，醒来重新加锁并用完成标记排除伪唤醒。
    waiter.cv.wait(lock, [&waiter] { return waiter.done; });
    // 正常通知已经摘链，重复清理会识别空后继并保留当前队首。
    head = Waiter::remove(head, &waiter);
  }
}

// 即时申请只竞争内部互斥量，不等待下一次发布。
bool SimpleSemaphore::try_wait() {
  // 与发布者和已排队线程共享同一个计数保护范围。
  auto lock = std::unique_lock(mu_);
  // 原样交回是否扣到许可的结果，失败不留下节点。
  return fastWait();
}

// 在毫秒级等待结束后统一裁决通知与超时，并撤销链表引用。
bool SimpleSemaphore::try_wait_for(std::chrono::milliseconds time) {
  // 栈节点初始未完成，只有发布方能将结果改为成功。
  Waiter waiter;
  // 在同一把锁内完成快速检查和后续登记。
  auto lock = std::unique_lock(mu_);
  // 优先使用已积存的许可，即使等待预算耗尽也可立即成功。
  if (fastWait()) {
    // 已扣除许可，退出时没有链表引用需要清理。
    return true;
  }
  // 按正常等待顺序入队，限时请求不享有更高优先级。
  head = Waiter::add(head, &waiter);
  // 在指定时长内等待完成标记，返回时已重新取得互斥量。
  waiter.cv.wait_for(lock, time, [&waiter] { return waiter.done; });
  // 超时则自行摘链，若发布方已先行交付则这里不再修改队列。
  head = Waiter::remove(head, &waiter);
  // 即使时限已到，只要发布方先取得锁并置位，本次仍返回成功。
  return waiter.done;
}
}  // namespace hf3fs
