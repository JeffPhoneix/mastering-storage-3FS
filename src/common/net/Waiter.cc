#include "common/net/Waiter.h"

namespace hf3fs::net {

// 为登记和到期比较提供同一单调时钟基准。
static int64_t nowMS() {
  using namespace std::chrono;
  // 截为整毫秒，与任务的绝对期限保持相同单位。
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

// 异步 RPC 共用编号分配器、等待表和计时线程，同步调用直接在借出的连接上等响应。
Waiter &Waiter::instance() {
  // 首次访问时构造，后续请求复用已启动的计时器。
  static Waiter w;
  return w;
}

// 在各分片及同步成员初始化后启动后台循环。
Waiter::Waiter() {
  // 工作线程持有当前对象地址，析构必须等待它退出。
  thread_ = std::jthread(&Waiter::run, this);
  // 为计时线程设置可识别的名称，便于区分收发线程。
  folly::setThreadName(thread_.get_id(), "Timer");
}

// 请求计时线程退出，通知条件变量后等待线程结束。
Waiter::~Waiter() {
  // 循环在下一轮入口检查停止标志。
  stop_.store(true, std::memory_order_relaxed);
  {
    // 与休眠前的期限复查互斥，避免在持锁检查和等待之间提前通知。
    std::unique_lock lock(mutex_);
    // 若计时线程已重置本轮最早期限，休眠前复查时会看到零并回到循环入口。
    nearestRunTime_ = 0;
  }
  // 释放锁再唤醒，等待线程可重新取得互斥锁。
  cond_.notify_one();
  // 替换可连接的线程对象会等待旧线程结束。
  thread_ = std::jthread{};
}

// 在发送线程选中的暂存片内登记一笔响应期限。
bool Waiter::TaskShard::schedule(uint64_t uuid, int64_t runTime) {
  // 追加和片内最小值必须同时对交换任务的线程可见。
  std::unique_lock lock(mutex_);
  // 即使无需提前唤醒也保留任务，等待下一轮合并。
  tasks_.emplace_back(Task{uuid, runTime});
  // 只有打破片内最小值才可能改变全局休眠期限。
  if (runTime < nearestRunTime_) {
    // 记录本次交换前已知的最早执行时刻。
    nearestRunTime_ = runTime;
    // 让调用者继续比较全局期限。
    return true;
  }
  // 同片更早的任务已负责通知，省去全局锁竞争。
  return false;
}

// 将本轮累积任务整批交给计时线程，缩短生产者被阻塞的时间。
void Waiter::TaskShard::exchangeTasks(std::vector<Task> &out) {
  // 锁定本片直到任务和最早期限都完成重置。
  std::unique_lock lock(mutex_);
  // 空片沿用现有向量，无需交换容量。
  if (!tasks_.empty()) {
    // 调用者已清空输出向量，交换后本片可立即接收下一批。
    out.swap(tasks_);
    // 清除已交付批次的最小值，下一笔登记要重新参与全局比较。
    nearestRunTime_ = std::numeric_limits<int64_t>::max();
  }
}

// 将发送后的相对超时转换为计时线程可直接比较的期限。
void Waiter::schedule(uint64_t uuid, std::chrono::milliseconds timeout) {
  // 获取连接不占这段预算，调用方传入的 Duration 截为整毫秒，不足一毫秒时本轮即可到期。
  const int64_t runTime = nowMS() + timeout.count();
  // 按提交线程散列分散写入，同一请求的应答仍按编号查表。
  auto idx = std::hash<std::thread::id>{}(std::this_thread::get_id()) % taskShards_.size();
  // 先发布任务再决定是否唤醒，返回时已释放片内锁。
  auto earlier = taskShards_[idx].schedule(uuid, runTime);
  // 片内期限未提前时不必干扰正在休眠的计时线程。
  if (earlier) {
    // 用全局锁衔接后台线程的最后一次检查与条件等待。
    std::unique_lock lock(mutex_);
    // 已有更早唤醒安排时，新任务可等到那一轮再收取。
    if (runTime < nearestRunTime_) {
      // 发布更早期限，使正在处理堆的线程也能看到新任务。
      nearestRunTime_ = runTime;
      // 先解锁，让收到通知的线程立即恢复检查。
      lock.unlock();
      // 只有一个计时消费者需要被唤醒。
      cond_.notify_one();
    }
  }
}

// 反复收集新任务、处理到期项，并睡到下一个期限或新通知。
void Waiter::run() {
  // 未到期任务跨轮保留在私有堆中，生产者无需持有堆锁。
  std::vector<Task> tasks;
  // 为常规批量登记预留元素空间，后续仍可增长。
  tasks.reserve(4096);

  // 每次唤醒或放弃休眠后重新检查析构发出的停止请求。
  while (!stop_.load(std::memory_order_relaxed)) {
    {
      // 重置全局期限时与新登记互斥，随后逐片取走已发布任务。
      std::unique_lock lock(mutex_);
      // 从此处起记录扫描期间新出现的更早期限，堆内旧期限另行比较。
      nearestRunTime_ = std::numeric_limits<int64_t>::max();
    }

    // 每轮遍历全部暂存片，逐片加锁取出新增记录。
    for (auto &shard : taskShards_) {
      // 清空上一片的元素，避免交换时将旧任务送回生产者。
      reserved_.clear();
      // 按向量元素容量检查峰值，此处比较的是任务个数。
      if (reserved_.capacity() > 1_MB) {
        // 请求释放过大的临时容量，避免下一片继续保留峰值空间。
        reserved_.shrink_to_fit();
      }
      // 交换返回后已无片内锁，后续查等待表不会嵌套该锁。
      shard.exchangeTasks(reserved_);

      // 对刚取出的每个编号检查调用方是否仍在等待。
      for (auto &task : reserved_) {
        // 快速应答可能早于本次收集，已完成的请求无需入堆。
        if (Waiter::instance().contains(task.uuid)) {
          // 将仍有效的期限加入堆尾，之后发生的完成由到期查表识别。
          tasks.push_back(task);
          // 按反向比较调整堆，使最近期限排在首位。
          std::push_heap(tasks.begin(), tasks.end());
        }
      }
    }

    // 扫描期间登记的任务可能已随某片入堆，也可能留在刚扫过的片中。
    bool pullAgain = false;
    // 连续处理已到期的堆顶，直到堆空、尚未到期或需要重新收集。
    while (!tasks.empty()) {
      // 弹堆会移动元素，先保存本次要通知的编号及期限。
      Task task1 = tasks.front();
      // 最早的任务尚未到期，堆中其余任务也无需执行。
      if (task1.runTime > nowMS()) {
        // 转入休眠期限计算，保留堆顶供下轮检查。
        break;
      }

      {
        // 与提交线程同步查看本轮收集期间新发布的最小值。
        std::unique_lock lock(mutex_);
        // 暂存区可能有更早的请求，优先将其并入堆。
        if (task1.runTime > nearestRunTime_) {
          // 提醒外层循环跳过休眠和当前堆顶的弹出。
          pullAgain = true;
          // 离开作用域释放全局锁，再重新扫描分片。
          break;
        }
      }

      // 将最早任务移到末尾，余下元素继续保持堆序。
      std::pop_heap(tasks.begin(), tasks.end());
      // 从私有队列移除本次任务，避免下一轮重复执行。
      tasks.pop_back();
      // 入堆后收到应答不会撤销定时记录，到期时再按编号摘表，找不到就跳过。
      Waiter::instance().timeout(task1.uuid);
    }
    // 新期限优先时立即开始下一轮收集。
    if (pullAgain) {
      // 保留当前堆内容，与新取到的任务一起重新排序。
      continue;
    }

    // 空堆默认无限期等待，直到有生产者通知。
    int64_t nextRunTime = std::numeric_limits<int64_t>::max();
    // 有未完成的计时记录时只需考察最早一项。
    if (!tasks.empty()) {
      // 取绝对期限，实际等待前再扣除处理耗时。
      nextRunTime = tasks.front().runTime;
    }

    {
      // 在同一锁下完成最后复查和进入等待，协调并发提交。
      std::unique_lock lock(mutex_);
      // 新登记若早于拟休眠期限，当前堆还不足以决定唤醒时刻。
      if (nextRunTime > nearestRunTime_) {
        // 退出临界区直接收集新任务，避免睡过其期限。
        continue;
      } else {
        // 公布实际准备等待的期限，供后续生产者判断是否通知。
        nearestRunTime_ = nextRunTime;
      }

      // 没有有限期限时无需定时轮询。
      if (nextRunTime == std::numeric_limits<int64_t>::max()) {
        // 等待期间释放互斥锁，收到通知或虚假唤醒后重新扫描。
        cond_.wait(lock);
      } else {
        // 重新读取时钟，避免把前面处理任务的耗时再等一次。
        auto now = nowMS();
        // 若期限已经到达，直接回到循环处理。
        if (nextRunTime > now) {
          // 仅等待剩余毫秒数，更早任务或停止通知都可以提前结束等待。
          cond_.wait_for(lock, std::chrono::milliseconds(nextRunTime - now));
        }
      }
    }
  }
}

}  // namespace hf3fs::net
