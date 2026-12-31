#pragma once

#include <atomic>
#include <folly/Function.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Baton.h>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/utils/BoundedQueue.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"

namespace hf3fs {

// 自管执行器的可调并发池，普通模式运行常驻消费者，启用 UID 策略后按名额派发。
class DynamicCoroutinesPool {
 public:
  // 每条规则为选中的每个用户分别指定并发、排队和保留比例。
  class UidRuleConfig : public ConfigBase<UidRuleConfig> {
    // 比例允许取两个端点，零在不同配额中有不同含义。
    static bool validRatio(double value) { return value >= 0.0 && value <= 1.0; }

    // A selector with two endpoints covers [begin, end).
    // 用有符号端点承接配置，校验时允许右端点等于最大 UID 加一。
    CONFIG_ITEM(uid_range, std::vector<int64_t>{});
    // 不用区间时列举非空用户集合，集合顺序也供后续二分查找。
    CONFIG_ITEM(uids, std::set<int64_t>{});
    // 按可供 UID 使用的并发数折算上限，显式为零表示禁用该用户。
    CONFIG_ITEM(coroutine_ratio, 1.0, validRatio);
    // 按 UID 排队总容量折算每人积压上限，零仍允许有名额时直接派发。
    CONFIG_ITEM(queue_ratio, 1.0, validRatio);
    // 为每个命中用户独占的并发比例，不能超过该用户的并发上限比例。
    CONFIG_ITEM(reserved_coroutine_ratio, 0.0, validRatio);
  };

  // 开关决定构造哪条调度路径，规则可在运行中整体替换。
  class UidQosConfig : public ConfigBase<UidQosConfig> {
    // 校验选择器互斥、取值范围和后写覆盖后的总保留比例。
    static bool validRules(const std::vector<UidRuleConfig> &rules);

    // 默认走普通有界队列，只有构造时开启才创建 UID 调度状态。
    CONFIG_ITEM(enabled, false);
    // The last matching rule supplies all three ratios.
    // 有重叠时最后命中的规则同时决定三项比例。
    CONFIG_HOT_UPDATED_ITEM(rules, std::vector<UidRuleConfig>{}, validRules);
  };

  // 队列容量在构造时固定，线程和协程预算可分别调整。
  class Config : public ConfigBase<Config> {
    // 等待派发的总槽位数，已获得运行名额的请求不占这些槽位。
    CONFIG_ITEM(queue_size, 1024u);
    // 所有执行器分片共享此线程预算，每个分片至少需要一个线程。
    CONFIG_HOT_UPDATED_ITEM(threads_num, 8ul, ConfigCheckers::checkPositive);
    // 普通模式指定消费者数，按 UID 调度时限制同时获准执行的任务数。
    CONFIG_HOT_UPDATED_ITEM(coroutines_num, 64u, ConfigCheckers::checkPositive);
    // 同次更新包含此子节时，先回调替换规则，父节回调再尝试调整并发数。
    CONFIG_OBJ(uid_qos, UidQosConfig);
  };

  // 已接收但尚未派发的请求通过回调区分过期、停机、禁用和配额不足。
  enum class KeyedDiscardReason { kExpired, kStopped, kUidDisabled, kUidFull };
  // 立即拒绝由提交方处理，kEnqueued 表示池已接手，丢弃回调可能在提交返回前就已执行。
  enum class KeyedEnqueueResult { kEnqueued, kUidDisabled, kUidFull, kPoolFull, kExpired, kStopped };
  // Processor 将调度依据和拒绝应答入口随业务协程一起交给池。
  struct KeyedRequest {
    // 同一 UID 的待派发请求共享队列和运行计数。
    uint32_t uid;
    // 启用过期拒绝且换算和相加均不溢出时，Processor 将正数微秒预算加到接收时刻，空值跳过队列过期检查。
    std::optional<RelativeTime> deadline;
    // Called once for an accepted job discarded before dispatch. Can run on an enqueuing thread, a pool
    // executor or the timer thread.
    // 派发前被摘除时在队列锁外调用，获准执行则在等待业务协程前释放回调。
    folly::Function<void(KeyedDiscardReason)> onDiscard;
    // The owner sets this before discarding its pending jobs and keeps it alive until they drain.
    // 借用所属处理器的停止标记，其地址还用于在共享池内区分请求来源。
    const std::atomic<bool> *ownerStopped{};
  };

  // 按名称和分片数建立执行器，可绑定 NUMA 并为无 UID 工作预留并发和排队空间。
  DynamicCoroutinesPool(const Config &config,
                        std::string_view name = "pool",
                        uint32_t executorShards = 1,
                        bool bindNuma = false,
                        uint32_t reserveUnkeyed = 0);

  // 销毁队列和执行器前统一收尾。
  ~DynamicCoroutinesPool();

  // 应用当前并发目标，若线程预算已低于分片数或无法启动过期扫描线程则返回错误。
  Result<Void> start();

  // 注销配置回调并等待调度路径退出，最后回收所有执行器线程。
  Result<Void> stopAndJoin();

  // 返回配置目标，热更新被拒时可能与实际生效值不同。
  uint32_t capacity() const { return config_.coroutines_num(); }
  // 返回总排队预算，未扣除无 UID 任务的预留部分。
  uint32_t queueCapacity() const { return config_.queue_size(); }

  // Processor 据此决定是否尝试预解析请求并提取 UID。
  bool keyedQueueEnabled() const { return keyedQueue_ != nullptr; }
  // 只统计仍挂在各 UID 等待链上的请求，已占名额但尚未开始执行的请求也不计入。
  uint32_t keyedPending() const;
  // StorageServer 可先关闭全池 UID 准入，无 UID 工作仍可继续。
  void stopKeyedAdmission();
  // 生成仅清理指定处理器积压的闭包，调用前由所有者设置停止标记。
  folly::Function<void()> makeKeyedOwnerStopper(const std::atomic<bool> &ownerStopped) const;
  // 不等空位，能直接派发时不占排队额度，否则按用户和全池的等待上限决定是否接收。
  KeyedEnqueueResult tryEnqueueKeyed(CoTask<void> &&task, KeyedRequest request);

  // 同步等待无 UID 队列空位，按 UID 调度的池停机时可放弃提交。
  void enqueue(CoTask<void> &&task);

  // 两种模式都会先移走任务，队满或 UID 模式下全池停机时返回 false，重试须另建任务。
  bool tryEnqueue(CoTask<void> &&task);

  /// Enqueue with backpressure: when the bounded queue is full, suspend the
  /// caller until a slot frees up instead of dropping the task like
  /// tryEnqueue(). The wait honours the caller's cancellation token.
  // 等空位时可被取消，UID 模式下若观察到全池停机也会正常返回，此时任务已销毁且不会执行。
  CoTask<void> coEnqueue(CoTask<void> &&task);

 protected:
  // 以零作为普通池的停止目标，非零时同时应用线程预算。
  Result<Void> setCoroutinesNum(uint32_t num);

  // 普通模式每个常驻协程循环消费，读到空指针退出。
  CoTask<void> run();

  // 普通模式由消费者和池自身分别释放计数，最后一方通知停机。
  void afterCoroutineStop();

 private:
  // 集中管理按用户排队、保留名额、过期扫描和无 UID 生产者等待。
  struct KeyedQueue;

  // 借用外部配置，读取热更新值并在停机时解除订阅。
  const Config &config_;
  // 普通模式用独占指针传递任务，空指针留作退出哨兵。
  BoundedQueue<std::unique_ptr<CoTask<void>>> queue_;

  // 串行调整线程和协程目标，UID 队列另有调度锁。
  std::mutex mutex_;
  // 池独占的执行器分片，创建后只调整各自线程数。
  std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> executors_;
  // 普通模式按存活计数记录，UID 模式取容量与在途数的较大值。
  monitor::Recorder::TagRef<monitor::ValueRecorder> coroutinesNumRecorder_;
  // 保存名称副本，供队列按池实例区分积压指标。
  std::string name_;
  // 仅开启策略时存在，异步派发闭包可暂时共享队列所有权。
  std::shared_ptr<KeyedQueue> keyedQueue_;

  // 首次停机置位，后续非零扩缩容请求会被拒绝。
  std::atomic<bool> stopped_{false};
  // 普通模式等待所有消费者及池自身的计数归零。
  folly::coro::Baton baton_;
  // 上次应用的目标协程数，初值零表示尚未分配名额。
  uint32_t coroutinesNum_{};
  // 初值包含池自身的一份，普通消费者退出时在独立锁下扣减。
  folly::Synchronized<uint32_t, std::mutex> currentRunning_{1};
  // 父配置订阅同时响应线程数和协程数变更。
  std::unique_ptr<ConfigCallbackGuard> guard_;
  // 仅启用 UID 策略时持有子配置订阅，停机时单独注销。
  std::unique_ptr<ConfigCallbackGuard> uidQosGuard_;
};

}  // namespace hf3fs
