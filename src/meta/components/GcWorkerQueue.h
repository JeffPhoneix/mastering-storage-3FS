#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <deque>
#include <folly/experimental/coro/Task.h>
#include <folly/fibers/Semaphore.h>
#include <mutex>
#include <optional>
#include <utility>

namespace hf3fs::meta::server {

// 文件批次和 Blob 墓碑共用工作池，普通目录由另一池处理。
struct GcWorkerPriority {
  // 前五项直接用作队列下标，末项只表示通道数，不能用于投递。
  enum Lane : int8_t { kXLarge, kLarge, kMedium, kBlob, kSmall, kCount };
};

// Guarantee running slots while capacity allows; for very small pools guarantee starts
// instead. In both cases idle reservations go to the highest-priority queued work.
// 每个工作协程取任务时先分配保留机会，再把闲置容量交给高优先级任务。
template <class Job>
class GcWorkerQueue {
 public:
  // 协程池按这个类型接收调度通道，持久化的优先级字节须先转换。
  using Priority = GcWorkerPriority::Lane;

  // 接管任务闭包并排到指定通道末尾，同一通道按入队顺序取出。
  void addWithPriority(Job job, Priority priority) {
    {
      // 与出队共用互斥锁，避免消费者在尾部插入期间访问同一个双端队列。
      std::lock_guard lock(mutex_);
      // 闭包中的队列引用和待执行条目随任务移入容器。
      queues_[priority].push_back(std::move(job));
    }
    // 先解锁再发布一个可取名额，唤醒的协程无需等待本次入队释放锁。
    available_.signal();
  }

  // The pool uses a null job to retire a worker on shrink or stop.
  // 缩容或停池时每次登记一个退出请求，正在执行的任务仍可收尾。
  void addUrgent(std::nullopt_t) {
    {
      // 与取任务共用锁，确保每个退出请求只能被一个消费者领走。
      std::lock_guard lock(mutex_);
      // 退出请求独立计数，取出时可以越过所有排队任务。
      ++retirements_;
    }
    // 即使没有业务任务，也要唤醒一个空闲协程退出。
    available_.signal();
  }

  // 协程池调整目标并发数时重算每个通道可优先占用的运行名额。
  void setConcurrency(uint32_t concurrency) {
    // 把限额变更和选队串行化，已派发的任务继续计入原通道。
    std::lock_guard lock(mutex_);
    // 不足五个协程时改用轮流启动，否则每道至少保留一个名额，较大池按并发数的八分之一取整。
    floor_ = concurrency < P::kCount ? 0u : std::max(1u, concurrency / 8);
  }

  // One consumer per worker coroutine. A dispatched job counts until its handler finishes.
  // 每个工作协程独占一份消费状态，跨越任务挂起点记住要归还的名额。
  struct Consumer {
    // 借用池内队列，池等待所有工作协程退出后才销毁队列。
    GcWorkerQueue &queue;
    // 只有成功取到业务任务后，这个下标才指向本次占用的通道。
    size_t lane = 0;

    // 返回空值时协程直接退出，只有实际执行任务才需调用完成通知。
    folly::coro::Task<std::optional<Job>> co_dequeue() {
      // 等待期间不持队列锁，生产者仍能提交任务或退出请求。
      co_await queue.available_.co_wait();
      // 信号量只保证有一项可取，具体通道在取得队列锁后决定。
      co_return queue.pop(&lane);
    }

    // 池等待处理函数结束后调用一次，即使捕获到处理异常也会归还名额。
    void complete() {
      // 与下次选队互斥，让其他协程能按更新后的运行数补足保留名额。
      std::lock_guard lock(queue.mutex_);
      // 完成只减少在途数，没有新增待取任务，因此不发信号。
      --queue.running_[lane];
    }
  };
  // 为每个工作协程单独保存通道下标，避免并发完成时扣错计数。
  Consumer consumer() { return Consumer{*this}; }

  // 停池等所有协程退出后，循环调用此接口销毁尚未执行的闭包。
  bool try_dequeue() {
    // 没有剩余信号就结束清理，停池线程不会阻塞等待新任务。
    if (!available_.try_wait()) return false;
    // 空指针表示直接丢弃，不能为无人执行的任务增加在途数。
    pop(nullptr);
    // 告知停池循环本轮清掉了一项，可以继续尝试。
    return true;
  }

 private:
  // 用同一套枚举常量访问任务队列、运行计数和轮转位置。
  using P = GcWorkerPriority;

  // 调用方持锁且确认有任务，按剩余容量的优先顺序选出非空通道。
  size_t highestPriority() {
    // 超大文件优先获得无需保留的名额。
    if (!queues_[P::kXLarge].empty()) return P::kXLarge;
    // 没有超大文件等待时才轮到大文件。
    if (!queues_[P::kLarge].empty()) return P::kLarge;
    // Blob tombstones previously shared medium priority. Split their reservations,
    // and alternate surplus starts while both are queued at this priority.
    // 仅当中等文件和墓碑同时竞争这一档时才消耗交替机会。
    if (!queues_[P::kMedium].empty() && !queues_[P::kBlob].empty()) {
      // 首次竞争由中等文件先取，此后按上次留下的选择位分配。
      const auto lane = preferBlob_ ? P::kBlob : P::kMedium;
      // 为下一次双方同时积压时切换首选通道。
      preferBlob_ = !preferBlob_;
      // 本次仍返回切换前选中的通道。
      return lane;
    }
    // 只有中等文件排队时直接派发，不改变下次竞争次序。
    if (!queues_[P::kMedium].empty()) return P::kMedium;
    // 只剩墓碑和可能的小文件时先派墓碑。
    if (!queues_[P::kBlob].empty()) return P::kBlob;
    // 退出请求和其他通道均已排除，可取的任务必在小文件队列。
    return P::kSmall;
  }

  // 持锁选择下一项，把保留名额用于有积压的通道，空闲名额允许借用。
  size_t selectLane() {
    // 池能覆盖所有通道时按当前运行数补缺，无需抢占已启动任务。
    if (floor_) {
      // 最多走遍五个通道，找到首个未达保留数且有任务的通道即停。
      for (size_t i = 0; i < P::kCount; ++i) {
        // 从上次补缺位置的下一道开始，越过最后一道后回到首道。
        const auto lane = (nextLane_ + i) % P::kCount;
        // 只给有任务且在途数不足的通道补位，空队列不占住协程。
        if (running_[lane] < floor_ && !queues_[lane].empty()) {
          // 下次让后续通道先检查，避免总从超大文件开始补缺。
          nextLane_ = (lane + 1) % P::kCount;
          // 返回选中的通道，由外层在同一临界区登记运行数。
          return lane;
        }
      }
      // 各道都已满足保留数或暂无任务，剩余机会按优先级分配。
      return highestPriority();
    }
    // Fewer workers than lanes: alternate priority and round-robin reservations.
    // 小池按出队次数分配启动机会，任务运行时长不参与轮转。
    const auto turn = smallPoolTurn_;
    // 每两次取任务为一个通道留一次机会，十次后回到首道。
    smallPoolTurn_ = (turn + 1) % (2 * P::kCount);
    // 相邻的偶数轮和奇数轮对应同一个候选通道。
    const auto reserved = turn / 2;
    // 奇数轮优先给指定非空通道，偶数轮或指定通道为空时按优先级取。
    return turn % 2 && !queues_[reserved].empty() ? reserved : highestPriority();
  }

  // 每消耗一个信号就取走一项，退出请求优先于业务任务。
  std::optional<Job> pop(size_t *runningLane) {
    // 把检查退出、选队、记账和摘取放在同一锁内，避免多个协程重复占用最后一个保留名额。
    std::lock_guard lock(mutex_);
    // 有退出请求时不推进调度游标，也不取走业务闭包。
    if (retirements_) {
      // 本次只抵消一个缩容名额，其他协程各自领取剩余请求。
      --retirements_;
      // 空结果让池跳出消费循环，无需扣减任何通道的运行数。
      return std::nullopt;
    }
    // 信号对应的可取项已排除退出请求，此时至少有一个业务队列非空。
    const auto lane = selectLane();
    // 只有实际执行任务的消费者才提供归还名额所需的下标地址。
    if (runningLane) {
      // 把本轮通道写回协程私有状态，完成时无需重新判断任务类型。
      *runningLane = lane;
      // 出队时就占用名额，直到异步处理结束才释放。
      ++running_[lane];
    }
    // 选定通道后只修改其队首，其他通道保持原有顺序。
    auto &queue = queues_[lane];
    // 先移出任务所有权，避免弹出节点时销毁待执行的闭包。
    auto job = std::move(queue.front());
    // 移除已被取走的队首，与之前消耗的一个信号对应。
    queue.pop_front();
    // 返回后释放队列锁，处理函数在临界区外执行。
    return job;
  }

  // 初始无可取项，业务入队和协程退出请求各贡献一个信号。
  folly::fibers::Semaphore available_{0};
  // 统一保护各道队列、运行数、退出计数和选队游标，不跨协程等待持有。
  std::mutex mutex_;
  // 每个下标保存该通道已派到内存但尚未开始的任务。
  std::array<std::deque<Job>, P::kCount> queues_;
  // 每道从零开始统计已取出且处理函数尚未结束的任务数。
  std::array<size_t, P::kCount> running_{};
  // 每道优先保证的在途数，零表示按小池规则分配启动次数。
  size_t floor_ = 0;
  // 尚未被工作协程领取的退出请求数，独立于业务队列长度。
  size_t retirements_ = 0;
  // 下次检查运行名额缺口的起点，按通道数循环。
  size_t nextLane_ = 0;
  // 小池下一次出队的轮次，初始第零轮按优先级选择。
  size_t smallPoolTurn_ = 0;
  // 只在中等文件与墓碑争用同一优先级时翻转，初始偏向中等文件。
  bool preferBlob_ = false;
};

}  // namespace hf3fs::meta::server
