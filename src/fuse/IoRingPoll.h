#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <poll.h>
#include <shared_mutex>
#include <thread>
#include <utility>
#include <vector>

namespace hf3fs::fuse {
// Failed sends retain their poll handle and retry with capped exponential backoff.
// 同一挂载的各个环共用重试线程，发送失败只重试轮询通知，不重新执行读写。
class IoRingPollSession : public std::enable_shared_from_this<IoRingPollSession> {
 public:
  // 底层通知返回非零时安排退避，订阅对外返回零也可能表示会话已关闭。
  using Notify = std::function<int()>;

  // 最后一个会话引用消失时也执行关闭流程。
  ~IoRingPollSession() { close(); }

  // 把持有内核轮询句柄的发送函数包装成环可保存的一次性订阅。
  Notify subscribe(Notify send) {
    // 每次注册单独保存发送函数、排队标志和退避进度。
    auto pending = std::make_shared<Pending>(std::move(send));
    // 闭包持有会话和订阅，重试队列只需保存弱引用。
    return [session = shared_from_this(), pending] { return session->notify(pending); };
  }

  // 挂载清理时先阻断新发送并等待重试线程退出，调用方随后才能销毁 FUSE 会话。
  void close() {
    // 显式关闭和析构可能先后发生，只有一次负责回收线程。
    std::call_once(closed_, [&] {
      {
        // 独占会话锁等待正在发送的共享持锁者退出。
        std::unique_lock lock(mutex_);
        // 后续通知即使还持有闭包也不能再调用底层轮询接口。
        active_ = false;
      }
      {
        // 释放会话锁后再修改等待条件，让重试线程能进入关闭分支。
        std::lock_guard lock(retryMutex_);
        // 让后台循环放弃尚未到期的通知。
        stopping_ = true;
      }
      // 同时打断空队列等待和带期限的等待。
      retryCv_.notify_all();
      // 仅失败过的会话可能启动线程，等待时不占用线程所需的锁。
      if (worker_.joinable()) worker_.join();
      // 工作线程退出且已禁止新发送，可以清空剩余弱引用。
      retries_.clear();
    });
  }

 private:
  // 使用单调时钟安排退避，不受系统时间校准影响。
  using Clock = std::chrono::steady_clock;
  // 首次发送失败后等待十毫秒再试。
  static constexpr auto kInitialRetryDelay = std::chrono::milliseconds(10);
  // 连续失败时重试间隔最多增长到一秒。
  static constexpr auto kMaxRetryDelay = std::chrono::milliseconds(1000);

  // 同一订阅的完成通知和定时重试共享这一份发送状态。
  struct Pending {
    // 接管捕获轮询句柄的闭包，直到成功、失效或订阅释放。
    explicit Pending(Notify send)
        : send(std::move(send)) {}
    // 串行同一订阅的发送与排队，防止两个调用同时消费句柄。
    std::mutex mutex;
    // 成功后清空发送函数，后续调用据此识别已消费的订阅。
    Notify send;
    // 已安排重试时，新完成事件不得提前触发发送。
    bool queued = false;
    // 记录本次安排的绝对唤醒时刻，作为有序队列的键。
    Clock::time_point retryAt{};
    // 每次失败为下一轮加倍间隔，成功后恢复初值。
    std::chrono::milliseconds retryDelay{kInitialRetryDelay};
  };

  // 普通发布和到期重试共用发送入口，只有到期调用能解除排队限制。
  int notify(const std::shared_ptr<Pending> &pending, bool retry = false) {
    // 共享持锁覆盖底层发送，关闭方取得独占锁时所有正在发送的调用已退出。
    std::shared_lock lock(mutex_);
    // 按会话锁再订阅锁的顺序进入，其他订阅仍可并发发送。
    std::lock_guard pendingLock(pending->mutex);
    // 定时任务已从队列取出，若再次失败允许重新排队。
    if (retry) pending->queued = false;
    // 会话已关闭或发送函数已消费时不再触碰内核句柄。
    if (!active_ || !pending->send) {
      // 释放闭包持有的句柄引用。
      pending->send = {};
      // 返回零让环停止为该订阅保留通知资格。
      return 0;
    }
    // Only the scheduled retry may bypass this gate. New completions must not
    // turn a failed notification back into an unbounded completion-rate retry.
    // 退避期间向环返回暂不可用，避免按完成速率反复调用内核。
    if (!retry && pending->queued) return -EAGAIN;
    // 通过 fuse_lowlevel_notify_poll 提示内核重新查询就绪状态。
    auto result = pending->send();
    // 发送成功后这一代订阅已完成使命。
    if (result == 0) {
      // 定时重试成功也在此释放句柄，环上若还留有闭包，下次调用只会返回零。
      pending->send = {};
      // 标记不再等待定时重试。
      pending->queued = false;
      // 成功后将退避间隔恢复到首次失败的等待值。
      pending->retryDelay = kInitialRetryDelay;
    // 非零返回且尚未排队时才插入一个重试项。
    } else if (!pending->queued) {
      // 从本次失败时刻起算等待时间。
      auto now = Clock::now();
      // 持队列锁插入期限并检查线程状态，避免并发创建多个工作线程。
      std::lock_guard retryLock(retryMutex_);
      // 当前轮使用尚未翻倍的间隔。
      pending->retryAt = now + pending->retryDelay;
      // 按到期顺序存弱引用，替换订阅后无需主动遍历删除。
      retries_.emplace(pending->retryAt, pending);
      // 只为下一次失败增加等待，达到一秒后保持不变。
      pending->retryDelay = std::min(pending->retryDelay * 2, kMaxRetryDelay);
      // 普通发布从此只能等待这次定时重试。
      pending->queued = true;
      // One lazily started retry worker per mount, never one per IOR.
      // 第一次需要重试时才为本挂载启动一个后台线程。
      if (!worker_.joinable()) worker_ = std::thread([this] { retryLoop(); });
      // 新任务可能比原队首更早到期，唤醒线程重新比较。
      retryCv_.notify_one();
    }
    // 原样返回发送结果，环据此决定是否保留订阅。
    return result;
  }

  // 按最早期限批量取出到期通知，锁外逐个尝试发送。
  void retryLoop() {
    // 读取停止标志和有序队列都要持锁，条件等待期间会暂时解锁。
    std::unique_lock lock(retryMutex_);
    // 每轮醒来重新检查停止条件和队首时间。
    while (true) {
      // 队列为空时休眠，虚假唤醒后继续核对两个条件。
      while (!stopping_ && retries_.empty()) retryCv_.wait(lock);
      // 关闭优先于剩余重试，直接结束供关闭方回收。
      if (stopping_) return;

      // 固定本轮时间，用同一截止点选取到期项。
      auto now = Clock::now();
      // 有序表首项给出最近一次发送期限。
      auto next = retries_.begin()->first;
      // 尚未到期时允许新增任务或关闭请求提前唤醒。
      if (next > now) {
        // 等待时释放队列锁，到期或被唤醒后重新竞争这把锁。
        retryCv_.wait_until(lock, next);
        // 醒来后原队首可能已变，重新选择到期时间。
        continue;
      }

      // 临时列表保留弱引用，让退订在实际发送前仍可生效。
      std::vector<std::weak_ptr<Pending>> retries;
      // 只移出本轮截止点之前和恰好到期的项。
      while (!retries_.empty() && retries_.begin()->first <= now) {
        // 将队首订阅转移给本轮发送列表。
        retries.push_back(std::move(retries_.begin()->second));
        // 在发送前摘掉旧期限，失败时会按新期限插回。
        retries_.erase(retries_.begin());
      }
      // 发送失败需要重新取得队列锁，先解锁也避免与会话锁形成反向等待。
      lock.unlock();
      // 每份订阅独立判断是否仍有人持有。
      for (auto &weak : retries) {
        // Detach/re-registration cancels retries by releasing the subscription.
        // 订阅已释放就跳过，提升成功后即使环同时解绑，本次发送仍可能执行。
        if (auto pending = weak.lock()) notify(pending, true);
      }
      // 重新持锁后再查看关闭标志和发送期间新增的任务。
      lock.lock();
    }
  }

  // 共享侧允许不同订阅同时发送，独占侧用于关闭会话。
  std::shared_mutex mutex_;
  // 关闭时永久撤销发送许可，存活的订阅也受此约束。
  bool active_ = true;
  // 使多次关闭共享一次线程回收过程。
  std::once_flag closed_;
  // 保护停止标志、重试表和首次创建线程的操作。
  std::mutex retryMutex_;
  // 新任务和停止请求都能改变下一次等待的结束时间。
  std::condition_variable retryCv_;
  // 后台循环在队列锁内读取此退出条件。
  bool stopping_ = false;
  // 同一时刻可有多份订阅到期，弱引用不会强留已撤销的句柄。
  std::multimap<Clock::time_point, std::weak_ptr<Pending>> retries_;
  // 线程借用会话对象，关闭流程在对象销毁前等待其退出。
  std::thread worker_;
};

// One poll descriptor per ring; dup/epoll share that descriptor's subscription.
// 每个环只接受一个轮询描述符，描述符的副本共用一次性通知状态。
class IoRingPoll {
 public:
  // 轮询文件通过 ioctl 绑定环时才占用唯一名额，单独打开文件不会占用。
  bool attach() {
    // 把检查和占用放在同一临界区，避免两个打开者同时成功。
    std::lock_guard lock(mutex_);
    // 已有描述符或环已注销时拒绝新的绑定。
    if (attached_ || stopped_) return false;
    // 标记当前描述符可登记通知。
    attached_ = true;
    // 调用方可将环引用保存到虚拟文件句柄中。
    return true;
  }

  // 文件句柄释放时取消当前订阅，并允许仍在用的环重新绑定。
  void detach() {
    // 与注册和发布结果回写互斥，保证解绑后的状态不会被旧回调恢复。
    std::lock_guard lock(mutex_);
    // 释放描述符占用，已关闭的环仍受停止标志限制。
    attached_ = false;
    // 使正在锁外发送的旧回调失去回写资格。
    ++generation_;
    // 后续发布可直接跳过已解绑的描述符。
    armed_.store(false);
    // 放弃环持有的订阅，未被其他调用持有的重试随之失效。
    notify_ = {};
  }

  // 在同一临界区登记可选通知并查询完成队列是否可读。
  template <typename Ready>
  unsigned poll(std::function<int()> notify, Ready &&ready) {
    // 注册期间阻止发布者取走半更新的订阅状态。
    std::lock_guard lock(mutex_);
    // 环已注销或描述符已解绑时同时报告错误和挂断。
    if (stopped_ || !attached_) return POLLERR | POLLHUP;
    // 仅查询就绪状态的调用不替换已有订阅。
    if (notify) {
      // 新闭包替代上一次登记的轮询句柄。
      notify_ = std::move(notify);
      // 分配新一代标记，让旧发送结果无法清除新订阅。
      ++generation_;
      // 开放一次发送机会，发布者随后可在锁内领取。
      armed_.store(true);
    }
    // Register before checking the CQ; publication either sees the registration
    // or is already visible in this check.
    // 注册后再查未读完成项，覆盖发布者此前尚未看到订阅的情况。
    return ready() ? POLLIN | POLLRDNORM : 0;
  }

  // 完成或注销时尝试唤醒一次轮询等待者，锁外发送后按代次回写。
  void publish() {
    // 没有待发订阅时避免每批完成都争用互斥锁。
    if (!armed_.load()) return;
    // 局部副本保证解锁后回调及其捕获对象仍然存活。
    std::function<int()> notify;
    // 保存领取时的代次以识别发送期间的替换或解绑。
    uint64_t generation;
    {
      // 在锁内共同取得回调、代次和本次发送权。
      std::lock_guard lock(mutex_);
      // 其他完成者可能已抢先领取，或描述符已解绑。
      if (!armed_.load()) return;
      // 复制而非取走环上的订阅，失败时仍有强引用支持重试。
      notify = notify_;
      // 记下这次发送针对哪一代订阅。
      generation = generation_;
      // 消耗一次发送权，避免并发发布重复调用同一回调。
      armed_.store(false);
    }
    // 没有有效回调时无需进入底层发送路径。
    if (!notify) return;
    // 锁外通知内核，允许同时重新登记或关闭描述符。
    auto result = notify();
    // 再次持锁后才能修改环中仍有效的订阅。
    std::lock_guard lock(mutex_);
    // 发送期间若换代，旧结果无权覆盖当前回调。
    if (generation != generation_) return;
    // 返回零表示会话已处理完本次通知。
    if (result == 0) {
      // 清除环上的强引用，等待下一次轮询注册。
      notify_ = {};
    } else {
      // The session also retries without another publish. Retain its weakly
      // queued subscription until success, replacement or detach.
      // 失败时保留订阅，后续发布仍受会话的退避限制。
      armed_.store(true);
    }
  }

  // 摘表前永久停止接收注册，并尝试通知已有订阅，后续查询返回错误和挂断。
  void shutdown() {
    {
      // 在注册使用的同一把锁内设置停止状态。
      std::lock_guard lock(mutex_);
      // 重复注销无需再尝试唤醒。
      if (stopped_) return;
      // 先使后续轮询可观察到挂断，再发通知。
      stopped_ = true;
    }
    // 释放互斥锁后调用需要重新取锁的发布路径。
    publish();
  }

 private:
  // 原子标记供完成路径无锁筛查，实际领取仍需锁内复查。
  std::atomic<bool> armed_{false};
  // 保护绑定、停止、代次和回调之间的一致性。
  std::mutex mutex_;
  // 表示已有轮询文件占用本环，解绑时可清除。
  bool attached_ = false;
  // 环注销后保持为真，后续打开和轮询均不能恢复。
  bool stopped_ = false;
  // 每次替换或解绑时递增，用于拒绝过期的发送结果。
  uint64_t generation_ = 0;
  // 直接发送成功会清除此闭包，后台重试成功只清空内部发送函数。
  std::function<int()> notify_;
};
}  // namespace hf3fs::fuse
