#include "common/utils/DynamicCoroutinesPool.h"

#include <algorithm>
#include <boost/intrusive/list.hpp>
#include <condition_variable>
#include <folly/CancellationToken.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/small_vector.h>
#include <limits>
#include <list>
#include <map>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>

#include "common/monitor/Recorder.h"
#include "common/utils/NumaThreadFactory.h"

namespace hf3fs {
namespace {

// 按池实例记录协程计数，普通模式还包含停机前的池自身计数。
monitor::ValueRecorder currentCoroutinesNum{"common.coroutines_num.current", std::nullopt, false};
// 记录等待派发的 UID 请求数，不含已授权任务和无 UID 队列。
monitor::ValueRecorder pendingKeyedRequests{"common.rpc.keyed_queue.pending", std::nullopt, false};

// 用宽于 UID 的类型表示整个取值域的开区间右端点。
constexpr uint64_t kUidEnd = uint64_t{std::numeric_limits<uint32_t>::max()} + 1;
// 不超过此值的 UID 可直接按下标查表，避免为稀疏高值分配大数组。
constexpr uint32_t kDenseUidLimit = 300000;
// 保留最大下标标记未命中规则的区间。
constexpr uint32_t kNoRule = std::numeric_limits<uint32_t>::max();

// 将每用户比例换算为整数名额，小于一个名额的正比例可能得到零。
uint32_t slotsFor(double ratio, uint32_t capacity) {
  // 并发与排队分别传入各自扣除预留后的容量。
  const auto slots = ratio * capacity;
  // Correct rounding at an integer boundary, such as 0.58 * 50 landing just below 29.
  // 截断前补偿浮点乘法的边界误差，避免整数名额少算一个。
  return static_cast<uint32_t>(slots + slots * std::numeric_limits<double>::epsilon());
}

// 同一用户在当前容量和规则下可用的调度额度。
struct UidLimits {
  // 用户最多同时持有的执行名额。
  uint32_t maxActive;
  // 只限制等待队列长度，直接派发不消耗此额度。
  uint32_t maxPending;
  // 优先从该用户专属的保留名额中扣减并发。
  uint32_t reserved;
  // 区分显式禁用和正比例取整为零，供拒绝应答选择错误码。
  bool disabled{};
};

// 保留配置顺序，后出现的选择器覆盖先前命中。
using UidRules = std::vector<DynamicCoroutinesPool::UidRuleConfig>;

// Store the rule index at each interval boundary. Overlays count exactly which
// UIDs each rule still covers after later ranges and explicit UIDs replace it.
// 用有序边界将重叠选择器拆成互不重叠的最终区间。
struct ResolvedUidRanges {
  // 校验总保留比例和构造查询表都使用同一种覆盖算法。
  explicit ResolvedUidRanges(const UidRules &rules) {
    // 按配置先后依次写入，规则下标同时标识最终归属。
    for (size_t i = 0; i < rules.size(); ++i) {
      // 读取本条规则的区间或离散集合。
      const auto &rule = rules[i];
      // 校验已保证非空区间含两个合法端点。
      if (!rule.uid_range().empty()) {
        // 一次覆盖整个左闭右开区间，无需展开每个 UID。
        overlay(rule.uid_range()[0], rule.uid_range()[1], i);
      } else {
        // 离散集合逐个覆盖，集合外的旧归属不变。
        for (auto uid : rule.uids()) {
          // 单个 UID 等价于长度为一的区间，最大 UID 也有可表示的右端点。
          overlay(uid, uid + 1, i);
        }
      }
    }
  }

  // 改写指定区间的规则，同时保留左右两侧原有归属。
  void overlay(uint64_t begin, uint64_t end, uint32_t rule) {
    // 删除边界前先查出右端点原本生效的规则，以便在区间结束后恢复。
    const auto after = std::prev(boundaries.upper_bound(end))->second;
    // 清掉被覆盖的内部切分点，保留右端点本身。
    boundaries.erase(boundaries.lower_bound(begin), boundaries.lower_bound(end));
    // 从左端点起启用新规则。
    boundaries.emplace(begin, rule);
    // 右端点已有边界时直接沿用，否则补回原来的归属。
    boundaries.try_emplace(end, after);
    // 保存最远右界，限制后面低值查表的分配长度。
    lastEnd = std::max(lastEnd, end);
  }

  // 向访问者提供有效区间的两端和最终规则下标。
  void forEachMatched(auto &&visit) const {
    // 最后一个边界只充当右端点，保证当前项总有后继。
    for (auto it = boundaries.begin(); it->first < kUidEnd; ++it) {
      // 未配置区间使用默认额度，不参与保留名额统计。
      if (it->second != kNoRule) {
        // 相邻边界之差就是这一段实际命中的用户数。
        visit(it->first, std::next(it)->first, it->second);
      }
    }
  }

  // 初始两端之间均未匹配，零边界也保证查找右端点时存在前驱。
  std::map<uint64_t, uint32_t> boundaries{{0, kNoRule}, {kUidEnd, kNoRule}};
  // 没有规则时保持零，不必建立低值查表。
  uint64_t lastEnd{};
};

// 把已校验配置编译成只读策略，容量改变时仍可复用选择器。
struct UidQosPolicy {
  // 规则保存原始比例及选择器，另记覆盖后的有效人数。
  struct Rule {
    // 乘以带 UID 并发容量得到每人运行上限。
    double coroutineRatio;
    // 乘以带 UID 队列容量得到每人积压上限。
    double queueRatio;
    // 每个最终命中的用户各自享有这份比例。
    double reservedCoroutineRatio;
    // 宽端点容纳最大 UID 之后的排他边界。
    struct Range {
      // 从此 UID 开始匹配。
      uint64_t begin;
      // 此值本身归入后继区间。
      uint64_t end;
    };
    // 有区间时直接比较端点，否则搜索离散列表。
    std::optional<Range> range;
    // 从有序集合复制，保持二分查找需要的升序。
    std::vector<uint32_t> uids;
    // 只累计未被后续规则覆盖的用户数，完全被覆盖时为零。
    uint64_t matchedCount{};

    // 复制配置快照，后续调度不必再访问可热更新的规则对象。
    explicit Rule(const DynamicCoroutinesPool::UidRuleConfig &config)
        : coroutineRatio(config.coroutine_ratio()),
          queueRatio(config.queue_ratio()),
          reservedCoroutineRatio(config.reserved_coroutine_ratio()) {
      // 两种选择器只需保存一种。
      if (!config.uid_range().empty()) {
        // 通过合法性检查后再将有符号端点转为宽无符号值。
        range = Range{static_cast<uint64_t>(config.uid_range()[0]), static_cast<uint64_t>(config.uid_range()[1])};
      } else {
        // 顺序复制集合，避免每次高值查询都遍历所有用户。
        uids.assign(config.uids().begin(), config.uids().end());
      }
    }

    // 高值 UID 按原始选择器判断，规则优先级由外层倒序遍历保证。
    bool matches(uint32_t uid) const {
      // 区间排除右端点，离散规则要求精确命中。
      return range ? uid >= range->begin && uid < range->end : std::ranges::binary_search(uids, uid);
    }

    // 用当前两种容量重新折算单个用户的三项名额。
    UidLimits limits(uint32_t coroutineCapacity, uint32_t queueCapacity) const {
      // 并发上限包括此用户自己的保留部分。
      return {slotsFor(coroutineRatio, coroutineCapacity),
              // 排队比例独立于运行比例，允许只直接派发。
              slotsFor(queueRatio, queueCapacity),
              // 保留名额与运行上限使用相同的并发基数。
              slotsFor(reservedCoroutineRatio, coroutineCapacity),
              // 只有配置明确为零才按禁用处理。
              coroutineRatio == 0.0};
    }
  };

  // 预计算低值 UID 的最终规则和所有规则的有效覆盖人数。
  explicit UidQosPolicy(const UidRules &configuration) {
    // 提前为全部规则留空间，保持下标与配置位置一致。
    rules.reserve(configuration.size());
    // 按原始次序复制，供高值查询反向匹配。
    for (const auto &rule : configuration) {
      // 构造独立规则快照，暂不绑定具体池容量。
      rules.emplace_back(rule);
    }
    // 解析重叠范围，避免同一用户被重复计算保留份额。
    const ResolvedUidRanges ranges(configuration);
    // 只分配实际覆盖上界和稠密上限中较小的长度，空洞默认无规则。
    dense.resize(std::min<uint64_t>(ranges.lastEnd, kDenseUidLimit + 1), kNoRule);
    // 遍历覆盖完成后的互斥区间，同时准备计数和快速查询。
    ranges.forEachMatched([&](uint64_t begin, uint64_t end, uint32_t index) {
      // 同一规则可能被切成多段，逐段累加长度。
      rules[index].matchedCount += end - begin;
      // 只写与低值数组有交集的区间。
      if (begin < dense.size()) {
        // 在数组末端截断跨界区间，高值部分仍可反向查询。
        std::fill(dense.begin() + begin, dense.begin() + std::min<uint64_t>(end, dense.size()), index);
      }
    });
  }

  // 给指定用户查找最终规则，再按调用时的容量计算配额。
  UidLimits limits(uint32_t uid, uint32_t coroutineCapacity, uint32_t queueCapacity) const {
    // 数组内已消解覆盖关系，只需一次下标访问。
    if (uid < dense.size()) {
      // 空洞直接使用默认额度，无需再扫描规则。
      if (auto index = dense[uid]; index != kNoRule) {
        // 使用最终命中的单条规则计算全部限制。
        return rules[index].limits(coroutineCapacity, queueCapacity);
      }
    // 超过稠密上限才需慢查，表尾至上限之间没有规则覆盖。
    } else if (uid > kDenseUidLimit) {
      // 从末尾查起以实现最后命中优先。
      for (auto it = rules.rbegin(); it != rules.rend(); ++it) {
        // 第一条匹配即覆盖所有更早的配置。
        if (it->matches(uid)) {
          // 返回该规则在当前容量下的名额。
          return it->limits(coroutineCapacity, queueCapacity);
        }
      }
    }
    // 未命中规则的用户没有专属名额，实际可用并发还要扣除其他用户闲置的保留份额。
    return {coroutineCapacity, queueCapacity, 0};
  }

  // 计算所有用户的专属名额总数，包括当前没有请求的用户。
  uint32_t reservedTotal(uint32_t capacity) const {
    // 用宽整数累加区间人数与单人名额的乘积。
    uint64_t slots = 0;
    // 每条规则只贡献最终覆盖到的用户。
    for (const auto &rule : rules) {
      // 先对单人份额取整再乘人数，和逐用户准入的口径一致。
      slots += rule.matchedCount * slotsFor(rule.reservedCoroutineRatio, capacity);
    }
    // 返回调度时需要从共享容量中扣除的初始总量。
    return slots;
  }

  // 保留完整规则供高值匹配和容量重算使用。
  std::vector<Rule> rules;
  // 下标是低值 UID，元素为规则下标或未匹配标记。
  std::vector<uint32_t> dense;
};

}  // namespace

// 配置生效前检查单条选择器及所有生效用户合计的保留预算。
bool DynamicCoroutinesPool::UidQosConfig::validRules(const std::vector<UidRuleConfig> &rules) {
  // 规则下标不能占用未命中标记，任一规则非法即拒绝整组。
  if (rules.size() > kNoRule || !std::ranges::all_of(rules, [](const auto &rule) {
        // 获取可能为空的区间端点序列。
        const auto &range = rule.uid_range();
        // 离散集合必须与区间二选一。
        const auto &uids = rule.uids();
        // 拒绝负数和超出 32 位无符号范围的用户编号。
        const auto validUid = [](int64_t uid) { return uid >= 0 && uid < static_cast<int64_t>(kUidEnd); };
        // 未给区间时必须列出至少一个用户，且每项都合法。
        const bool validSelector = range.empty() ? !uids.empty() && std::ranges::all_of(uids, validUid)
                                                 // 使用区间时禁止混填集合，先确认端点个数再访问下标。
                                                 : uids.empty() && range.size() == 2 && validUid(range[0]) &&
                                                       // 区间必须非空，排他的右端点允许比最大 UID 大一。
                                                       range[0] < range[1] && range[1] <= static_cast<int64_t>(kUidEnd);
        // 单人保留份额超过其可用并发上限时无法兑现。
        return validSelector && rule.reserved_coroutine_ratio() <= rule.coroutine_ratio();
      })) {
    // 无效选择器不能送入后续边界覆盖算法。
    return false;
  }
  // 只按最终生效的规则计费，避免重叠区间重复占用预算。
  const ResolvedUidRanges ranges(rules);
  // 以较高精度累加大量用户的比例。
  long double reservedRatio = 0;
  // 每段覆盖的用户都独立享有一份保留比例。
  ranges.forEachMatched([&](uint64_t begin, uint64_t end, uint32_t index) {
    // 以区间长度乘单人比例，不依赖当前池容量的取整结果。
    reservedRatio += (end - begin) * static_cast<long double>(rules[index].reserved_coroutine_ratio());
  });
  // Tolerate rounding of decimal percentages parsed as doubles.
  // 合计不能超过全部并发预算，仅容忍十进制比例的微小舍入误差。
  return reservedRatio <= 1.0L + 1e-12L;
}

// 同一把队列锁协调两类任务的准入、名额分配和移除，锁外执行用户代码。
struct DynamicCoroutinesPool::KeyedQueue {
  // 将链表钩子嵌入任务，使入队、过期和丢弃可直接转移节点。
  struct Job : boost::intrusive::list_base_hook<> {
    // 同时接管业务协程和调度信息，无 UID 任务使用空请求信息。
    explicit Job(CoTask<void> task, KeyedRequest request = {})
        : task(std::move(task)),
          request(std::move(request)) {}

    // 获得执行名额后由 execute 移出并等待的业务协程。
    CoTask<void> task;
    // 排队时保留截止时间、来源和丢弃回调。
    KeyedRequest request;
  };

  // Owns the jobs linked into it. Linking a job never allocates.
  // 对侵入式链表补充节点所有权，移出节点时须显式交接。
  struct Jobs : boost::intrusive::list<Job> {
    // 空列表可直接接收新任务或其他列表转来的节点。
    Jobs() = default;
    // 允许批次跨作用域移动并带走整条任务链。
    Jobs(Jobs &&) = default;
    // 销毁仍挂在链上的节点，丢弃应答由显式 discard 负责。
    ~Jobs() { clear_and_dispose(std::default_delete<Job>()); }
  };

  // A flow stays cached while its UID is idle, so the address is stable for running jobs.
  // 每个 UID 共享一个稳定的流对象，运行中的任务用其地址归还额度。
  struct Flow {
    // 同一用户按提交顺序等待，直接派发不能越过队首。
    Jobs pending;
    // 挂入普通就绪表，供共享名额可用时轮选。
    boost::intrusive::list_member_hook<> ready;
    // 独立钩子允许同时进入仍有保留名额的就绪表。
    boost::intrusive::list_member_hook<> readyReserved;
    // 缓存当前用户额度，规则变化和扩缩容时重算。
    UidLimits limits{};
    // 已授权且尚未完成的本用户任务数。
    uint32_t active{};

    // 既无运行引用也无待派发节点时才允许删除缓存。
    bool idle() const { return active == 0 && pending.empty(); }
  };
  // 通过不同成员钩子把同一个流挂入两张非拥有型链表。
  template <auto Hook>
  using FlowList =
      boost::intrusive::list<Flow,
                             boost::intrusive::member_hook<Flow, boost::intrusive::list_member_hook<>, Hook>,
                             boost::intrusive::constant_time_size<false>>;

  // 锁内已记入运行数、锁外待启动或接续执行的任务。
  struct ReadyJob {
    // 出队后独占任务，避免仍被过期扫描或停机清理选中。
    std::unique_ptr<Job> job;
    // 带 UID 任务完成时据此归还用户额度，空指针只归还全池名额。
    Flow *flow{};  // Null for unkeyed work.
    // 单独启动时使用的执行器下标，接续执行则沿用当前协程。
    size_t executor{};
  };

  // 等待空位的生产协程与唤醒方共享信号，取消也可触发它。
  using ProducerWakeups = std::list<std::shared_ptr<folly::coro::Baton>>;

  // Work collected under the lock and carried out after releasing it.
  // 批量带出锁内决策，避免持锁启动任务、恢复生产者或发送拒绝应答。
  struct Batch {
    // 常见的一次派发可直接放在内联空间中。
    folly::small_vector<ReadyJob, 1> jobs;
    // 取队首或定时扫描时摘下的过期任务。
    Jobs expired;
    // 从等待表转出的信号由 finish 在解锁后逐个触发。
    ProducerWakeups wakeups;
  };

  // 规则或容量变化可能让原先排队的用户失去所有执行名额。
  struct PolicyDiscards {
    // 显式禁用的任务由 Processor 按访问被拒应答。
    Jobs uidDisabled;
    // 取整后无运行名额的任务按配额不足应答。
    Jobs uidFull;
  };

  // 从池配置建立初始规则，并分别计算总排队预算和 UID 可用部分。
  explicit KeyedQueue(DynamicCoroutinesPool &pool, uint32_t reserveUnkeyed)
      : pool(pool),
        // 固定两类待派发任务共同遵守的队列上限。
        queueSize(pool.config_.queue_size()),
        // 同一预留参数还用于后续每次调整运行容量。
        reserveUnkeyed(reserveUnkeyed),
        // 为无 UID 工作扣留排队空间，总容量非零时至少留一个 UID 槽位。
        keyedQueueSize(queueSize - std::min(reserveUnkeyed, queueSize > 0 ? queueSize - 1 : 0)),
        // 按所属池名称绑定等待请求数。
        pendingRecorder(pendingKeyedRequests.getRecoderWithTag(monitor::instanceTagSet(pool.name_))),
        // 构造策略快照，供首批请求和初次容量设置使用。
        policy(std::make_unique<const UidQosPolicy>(pool.config_.uid_qos().rules())) {
    // 新队列尚未接收任何待派发请求。
    pendingRecorder->set(0);
  }

  // 首次启用非零容量时启动独立扫描线程，业务协程全忙时仍可清理过期请求。
  Result<Void> startExpiryTimer() {
    // 扩缩容复用已有线程，不重复启动扫描。
    if (expiryThread.joinable()) {
      // 已有线程时直接报告成功。
      return Void{};
    }
    try {
      // 线程借用队列对象，停机时必须先通知再等待退出。
      expiryThread = std::thread([this] { expireJobs(); });
    // 在线程创建边界捕获系统错误，交给设置容量的调用者处理。
    } catch (const std::system_error &error) {
      // 返回操作系统错误，本次尚未写入新的协程目标。
      return makeError(StatusCode::kOSError, fmt::format("Unable to start keyed queue expiry timer: {}", error.what()));
    }
    // 线程创建成功后才允许调用者继续启用容量。
    return Void{};
  }

  // 在同一临界区切换运行容量并摘下失去执行资格的请求。
  PolicyDiscards setCapacity(uint32_t value) {
    // 按原因收集节点，交给调用方离锁后应答。
    PolicyDiscards discarded;
    // 与入队、完成和超时清理互斥，防止使用新容量配旧额度派发。
    std::lock_guard lock(mutex);
    // 写入两类任务共用的运行上限，缩容不会撤回已授权任务。
    capacity = value;
    // 先扣除无 UID 预留，再作为各用户比例的计算基数。
    keyedCapacity = keyedCapacityFor(capacity);
    // 此时新容量已落地，不再等待后续扩容兑现名额。
    refreshActiveLimits(discarded, keyedCapacity);
    // 缩容期间保留仍在执行的超额任务计数。
    updateWorkerGauge();
    // 将丢弃列表移交外层，避免在队列锁下回调。
    return discarded;
  }

  // 子配置回调先替换规则，再按父配置可能带来的容量变化处理积压。
  void updatePolicy(const UidQosConfig &config) {
    // 在加队列锁之前构建索引，缩短阻塞提交与完成路径的时间。
    auto next = std::make_unique<const UidQosPolicy>(config.rules());
    // 留存因本轮策略变化要拒绝的旧请求。
    PolicyDiscards discarded;
    {
      // 将策略切换和所有缓存额度重算合在一次加锁中。
      std::lock_guard lock(mutex);
      // 旧策略随局部对象在锁外销毁。
      policy.swap(next);
      // A parent configuration update applies the rules before resizing the pool.
      // 按此刻读到的父配置估算扩容效果，尚未更新到的父节字段仍是旧值。
      const auto targetCapacity =
          // 线程不足以覆盖分片时调整会被拒绝，只能按现有容量判断。
          pool.config_.threads_num() >= pool.executors_.size() ? pool.config_.coroutines_num() : capacity;
      // 当前额度仍用实际容量，目标容量仅用于判断哪些积压应保留。
      refreshActiveLimits(discarded, keyedCapacityFor(targetCapacity));
    }
    // 让执行器处理重新派发和拒绝应答，避免在配置回调内同步执行。
    scheduleDispatch(std::move(discarded));
  }

  // 配置更新后异步处理新获得的名额和已摘除的节点。
  void scheduleDispatch(PolicyDiscards discarded) {
    // Configuration callbacks hold their config lock. Waking producers and replying can run other code.
    // 共享队列并移交丢弃链表，配置回调返回后闭包仍可访问它们。
    pool.executors_.front()->add([queue = pool.keyedQueue_, discarded = std::move(discarded)]() mutable {
      // 有积压被删时即使未派发任务，也需检查是否应唤醒生产者。
      queue->dispatch(!discarded.uidDisabled.empty() || !discarded.uidFull.empty());
      // 对明确禁用的用户逐个通知访问被拒。
      discard(discarded.uidDisabled, KeyedDiscardReason::kUidDisabled);
      // 对无法获得运行名额的用户逐个通知配额不足。
      discard(discarded.uidFull, KeyedDiscardReason::kUidFull);
    });
  }

  // 接管带 UID 的业务协程，锁内决定直接授权、排队或立即拒绝。
  KeyedEnqueueResult push(CoTask<void> task, KeyedRequest request) {
    // 移动请求前保留查找用户流所需的键。
    const auto uid = request.uid;
    // 缓存可选截止时刻，用于入队检查和扫描下界更新。
    const auto deadline = request.deadline;
    // 保存处理器停止标记地址，以便在准入锁内复查。
    const auto *ownerStopped = request.ownerStopped;
    // Allocate and read the clock before taking the lock. A refused job is destroyed after releasing it.
    // 先用独占指针托管，任何早退都会在释放队列锁后销毁任务。
    auto job = std::make_unique<Job>(std::move(task), std::move(request));
    // 准入和队首过期判断共用锁前时刻，等锁或等执行器期间耗尽的预算由 Processor::runPreparedRequest 复查。
    const auto now = RelativeTime::now();
    // 暂存本次提交引起的派发、过期和唤醒动作。
    Batch batch;
    {
      // 将停止检查、容量判断和实际占位串行化，避免并发请求重复使用最后一个名额。
      std::lock_guard lock(mutex);
      // 同时检查全池关闭和所属处理器发布的停止标记，防止清理后再次插入。
      if (keyedClosed || (ownerStopped && ownerStopped->load(std::memory_order_acquire))) {
        // 请求尚未被接收，由提交方负责拒绝应答。
        return KeyedEnqueueResult::kStopped;
      }
      // 截止时刻已到的任务无需占用队列或协程。
      if (deadline && now >= *deadline) {
        // 返回过期结果，不触发只用于已接收任务的回调。
        return KeyedEnqueueResult::kExpired;
      }

      // 先只查缓存，避免为每个被拒绝的新 UID 建立流。
      auto existing = flows.find(uid);
      // 空指针表示该用户没有缓存和在途任务。
      auto *flow = existing == flows.end() ? nullptr : &existing->second;
      // 命中时复用已刷新额度，首次访问按当前两种容量计算。
      const auto limits = flow ? flow->limits : policy->limits(uid, keyedCapacity, keyedQueueSize);
      // 尚未启动时允许普通用户排队，显式禁用即使容量为零也生效。
      if (limits.maxActive == 0 && (capacity != 0 || limits.disabled)) {
        // 显式禁用映射为访问被拒，正比例取整为零则按请求被拒处理，扩容后可能恢复。
        return limits.disabled ? KeyedEnqueueResult::kUidDisabled : KeyedEnqueueResult::kUidFull;
      }
      // 本用户积压既限制排队长度，也决定能否绕过排队。
      const auto pendingForUid = flow ? flow->pending.size() : 0;
      // 在途数用来判断该用户的并发上限和保留份额。
      const auto activeForUid = flow ? flow->active : 0;
      // Direct admission does not overtake eligible work or earlier requests of this UID.
      // 只有没有可先执行的无 UID 任务、同用户积压及其他就绪流时才考虑直接授权。
      if ((!canStartUnkeyed() || unkeyed.empty()) && pendingForUid == 0 && canStartKeyed() && !nextReadyFlow() &&
          // 用户还须未达上限，并有自己的保留名额或可竞争的共享名额。
          activeForUid < limits.maxActive && (activeForUid < limits.reserved || hasSharedSlot())) {
        // 首次获准的用户需要稳定的流对象供完成时记账。
        if (!flow) {
          // 将本次查得的额度写入新流。
          flow = &addFlow(uid, limits);
        }
        // 直接占用运行名额，不消耗排队预算。
        batch.jobs.push_back(grant(std::move(job), *flow));
      } else {
        // 不能直接执行时先判断用户积压上限，零排队额度也在此拒绝。
        if (pendingForUid >= limits.maxPending) {
          // 同时触及多个上限时优先报告用户额度不足。
          return KeyedEnqueueResult::kUidFull;
        }
        // 总队列已满或带 UID 部分用尽都不能再排队。
        if (full() || pendingKeyed >= keyedQueueSize) {
          // 返回池满，保留给无 UID 工作的空间不会被借用。
          return KeyedEnqueueResult::kPoolFull;
        }
        // 至此已确认能入队，再为首次排队的用户建立流。
        if (!flow) {
          // 新流缓存与本次准入判断相同的配额。
          flow = &addFlow(uid, limits);
        }
        // 没有截止时间的请求不影响过期扫描时机。
        if (deadline) {
          // 只向前移动扫描下界，不为每次入队唤醒扫描线程。
          nextDeadline = std::min(nextDeadline, *deadline);
        }
        // 将节点所有权移到用户队尾，保持同一用户的等待顺序。
        flow->pending.push_back(*job.release());
        // 只有实际排队才增加全池 UID 积压数。
        pendingRecorder->set(++pendingKeyed);
        // 根据用户剩余名额决定是否加入两张就绪表。
        updateReady(*flow);
        // 当场为所有能执行的任务授权，可能先选中其他用户。
        drain(now, batch);
      }
    }
    // 离锁后才启动已选任务并通知等待者。
    finish(batch);
    // 此时另一线程可能已撤回刚排队的请求并执行回调，Processor 收到 kEnqueued 后无需再应答。
    return KeyedEnqueueResult::kEnqueued;
  }

  // 无 UID 非阻塞路径只检查停机和总排队空间。
  bool tryPushUnkeyed(CoTask<void> task) {
    // 不携带用户回调，失败时由局部指针销毁协程。
    auto job = std::make_unique<Job>(std::move(task));
    // 为本次派发时可能检查的 UID 队首采样时钟。
    const auto now = RelativeTime::now();
    // 收集两类任务共享容量后产生的派发动作。
    Batch batch;
    {
      // 检查空位与插入节点必须和其他生产者互斥。
      std::lock_guard lock(mutex);
      // 单独关闭 UID 准入不影响这条路径。
      if (stopping || full()) {
        // 停机或队满时立即失败，不登记等待者。
        return false;
      }
      // 任务转交无 UID 先进先出队列。
      unkeyed.push_back(*job.release());
      // 若有可用运行名额，本次提交即可触发出队。
      drain(now, batch);
    }
    // 解锁后再启动任务，避免业务重入同一队列锁。
    finish(batch);
    // 成功仅表示池已接收该任务。
    return true;
  }

  // 同步提交无 UID 工作，队满时阻塞调用线程。
  void pushUnkeyed(CoTask<void> task) {
    // 等待期间由提交者持有尚未入队的协程。
    auto job = std::make_unique<Job>(std::move(task));
    // 批次存活到离开队列临界区之后。
    Batch batch;
    {
      // 使用可解锁的锁，让条件变量等待时消费者能腾出空间。
      std::unique_lock lock(mutex);
      // 记录同步等待者，使释放空位的路径知道需要通知条件变量。
      ++waitingProducers;
      // 等待时释放锁，重新获得锁后复查停机或空位，防止多个生产者争用同一槽位。
      changed.wait(lock, [&] { return stopping || !full(); });
      // 离开等待后立即撤销登记，包括因停机醒来的情况。
      --waitingProducers;
      // 停机优先于可用空位，禁止再向正在排空的队列追加任务。
      if (stopping) {
        // 无返回状态，未提交的任务随局部对象释放。
        return;
      }
      // 仍持锁时占用刚确认的空位。
      unkeyed.push_back(*job.release());
      // 以等待结束后的时刻判断其他待派发任务是否过期。
      drain(RelativeTime::now(), batch);
    }
    // 在调用线程离锁后执行批次动作。
    finish(batch);
  }

  // 协程提交用独立信号等待空位，挂起期间不占用执行线程。
  CoTask<void> coPushUnkeyed(CoTask<void> task) {
    // 多轮争抢空位期间始终由当前协程持有任务。
    auto job = std::make_unique<Job>(std::move(task));
    // 使用调用方的取消令牌，允许上游中止背压等待。
    const auto &cancel = co_await folly::coro::co_current_cancellation_token;
    // 每次醒来先检查取消，再重新争取空位。
    while (!cancel.isCancellationRequested()) {
      // 空指针表示本轮没有登记等待，可直接完成派发。
      std::shared_ptr<folly::coro::Baton> wait;
      // 每次尝试只处理本轮产生的动作。
      Batch batch;
      {
        // 将空位判断和登记等待合并，避免错过中间发生的出队通知。
        std::lock_guard lock(mutex);
        // 池停机时不再接收无 UID 工作。
        if (stopping) {
          // 正常返回并销毁未入队任务，此分支不报告取消异常。
          co_return;
        }
        // 当前有空位时直接在锁内完成所有权转移。
        if (!full()) {
          // 入队成功后局部指针不再拥有任务。
          unkeyed.push_back(*job.release());
          // 趁仍持锁选出本轮可运行的任务。
          drain(RelativeTime::now(), batch);
        } else {
          // 队满时把信号同时交给等待表和当前协程持有。
          wait = producers.emplace_back(std::make_shared<folly::coro::Baton>());
        }
      }
      // 没有登记等待意味着任务已经入队。
      if (!wait) {
        // 在锁外完成派发及可能的其他生产者唤醒。
        finish(batch);
        // 提交已完成，不再参加下一轮空位竞争。
        co_return;
      }
      {
        // 取消与空位通知共用同一信号，令牌取消时也能恢复协程。
        folly::CancellationCallback cb(cancel, [wait] { wait->post(); });
        // 不持队列锁挂起，信号先到也能被观察到。
        co_await *wait;
      }
      // 先销毁取消回调再加锁，清理本次等待记录。
      std::lock_guard lock(mutex);
      // 取消先到时主动移除，若已转到唤醒批次则无需再删。
      producers.remove(wait);
    }
    // 通过协程错误通道把取消传回等待提交的调用方。
    co_yield folly::coro::co_error(folly::OperationCancelled());
  }

  // 空指针关闭所有 UID 准入，指定地址时只撤回该处理器尚未派发的请求。
  void stopAdmission(const std::atomic<bool> *ownerStopped = nullptr) {
    // 暂存释放空位后要唤醒的生产者及可启动任务。
    Batch batch;
    // 将被撤回的节点集中带出锁外通知。
    Jobs discarded;
    // 全池关闭后重新派发使用同一时钟样本。
    const auto now = RelativeTime::now();
    {
      // 与 push 和 takeReady 互斥，确保每个节点只会被派发或撤回一次。
      std::lock_guard lock(mutex);
      // 处理器局部停止依赖调用方已置位的标记，不关闭共享池。
      if (!ownerStopped) {
        // 全池关闭后拒绝新 UID 请求并禁止继续派发积压。
        keyedClosed = true;
      }
      // 同一处理器的请求可能分布在多个用户流中。
      for (auto &[uid, flow] : flows) {
        // 检查流内所有等待节点，保留其他处理器的相对顺序。
        for (auto job = flow.pending.begin(); job != flow.pending.end();) {
          // 先推进迭代器，当前节点可能被移入另一条链表。
          auto current = job++;
          // 以标记地址识别来源，全池关闭则无需区分。
          if (!ownerStopped || current->request.ownerStopped == ownerStopped) {
            // 只撤回等待节点，已获名额但尚未执行的请求由 Processor::runPreparedRequest 复查停止标记。
            discarded.splice(discarded.end(), flow.pending, current);
          }
        }
        // 移除后重新判断流能否继续参与调度。
        updateReady(flow);
      }
      // 按实际移出的节点数一次扣减积压。
      pendingKeyed -= discarded.size();
      // 同步发布清理后的等待数。
      pendingRecorder->set(pendingKeyed);
      // 局部停止不释放其他用户的保留名额。
      if (ownerStopped) {
        // 将腾出的排队空间通知无 UID 生产者。
        wakeProducers(batch.wakeups);
      } else {
        // Closing keyed admission makes its idle reservations available to unkeyed work.
        // 全池关闭允许无 UID 工作占用闲置保留名额，并强制检查等待者。
        drain(now, batch, true);
      }
    }
    // 解锁后先启动可运行工作并恢复生产者。
    finish(batch);
    // 逐项通知停机拒绝，Processor 可据此应答并释放请求引用。
    discard(discarded, KeyedDiscardReason::kStopped);
  }

  // 完全停机撤回 UID 积压，等待已授权工作及可执行的无 UID 积压结束。
  void stopAndJoin() {
    // 暂存从未获得执行容量的无 UID 任务，离锁后销毁。
    Jobs neverStarted;
    {
      // 在同一临界区封住两种入口并检查能否排空。
      std::lock_guard lock(mutex);
      // 阻止无 UID 提交，并让定时线程结束循环。
      stopping = true;
      // 同时禁止新的 UID 授权，避免等待节点继续转入运行态。
      keyedClosed = true;
      // 没有执行容量时等待无 UID 队列自然清空会一直阻塞。
      if (capacity == 0) {
        // 移出无法启动的任务，不把它们计入后续排空条件。
        neverStarted.splice(neverStarted.end(), unkeyed);
      }
      // 让扫描线程无需等满轮询间隔即可观察停机。
      expiryWake.notify_one();
    }
    // 释放队列锁后调用全局撤回路径，内部会重新加锁并尝试派发无 UID 工作。
    stopAdmission();
    {
      // 等待时让完成路径取得队列锁并推进剩余任务。
      std::unique_lock lock(mutex);
      // 最后一次完成会通知此处，醒来还要确认没有积压等待接续执行。
      changed.wait(lock, [&] { return active == 0 && unkeyed.empty(); });
      // 排空后撤销运行容量。
      capacity = 0;
      // 此时在途数与容量都已归零。
      updateWorkerGauge();
    }
    // 未启动或启动线程失败时没有线程可等待。
    if (expiryThread.joinable()) {
      // 在锁外等待扫描及其最后一批回调结束。
      expiryThread.join();
    }
  }

  // 查询带 UID 的等待数快照，不包含无 UID 任务。
  uint32_t pending() const {
    // 与入队、派发及移除共用锁，避免读到更新中的计数。
    std::lock_guard lock(mutex);
    // 返回瞬时积压，调用者不能据此预占名额。
    return pendingKeyed;
  }

 private:
  // 每十毫秒轮询一次过期下界，实际通知时间还取决于线程调度和锁等待。
  static constexpr auto kExpiryInterval = std::chrono::milliseconds(10);
  // 新增流触发缓存清理的初始门槛为一千零二十四个用户。
  static constexpr size_t kMinCachedFlows = 1024;
  // 最大时间值表示没有已知的待处理截止时刻。
  static constexpr auto kNoDeadline = RelativeTime(std::chrono::nanoseconds::max());

  // 由总并发预算推导用户任务可占用的上限。
  uint32_t keyedCapacityFor(uint32_t total) const {
    // 预留数最多扣到剩一个 UID 名额，零容量时避免无符号下溢。
    return total - std::min(reserveUnkeyed, total > 0 ? total - 1 : 0);
  }

  // 两类积压共同消耗排队预算，运行中的任务不计入。
  bool full() const { return unkeyed.size() + pendingKeyed >= queueSize; }

  // 必须仍开放 UID 准入，并且总并发和 UID 并发都有余量。
  bool canStartKeyed() const { return !keyedClosed && active < capacity && activeKeyed < keyedCapacity; }

  // 判断无 UID 任务能否使用专属或共享名额。
  bool canStartUnkeyed() const {
    // 从总在途数扣掉带 UID 部分即可得到无 UID 占用。
    const auto activeUnkeyed = active - activeKeyed;
    // 用实际扣除量计算预留，兼容小容量下的截断。
    const auto reservedUnkeyed = capacity - keyedCapacity;
    // 无论是否关闭 UID 准入，都不能突破总运行上限。
    return active < capacity &&
           // 关闭后可用全部空位，否则先用自己的预留，再避开未使用的用户保留。
           (keyedClosed || activeUnkeyed < reservedUnkeyed || uint64_t{active} + unusedReserved < capacity);
  }

  // 判断没有专属余额的用户能否再占一个共享名额。
  bool hasSharedSlot() const {
    // 两种上限都要扣除未用保留数，先扩宽再相加避免计数溢出。
    return uint64_t{active} + unusedReserved < capacity && uint64_t{activeKeyed} + unusedReserved < keyedCapacity;
  }

  // 根据共享名额余量选择本轮候选流，不扫描被配额挡住的用户。
  Flow *nextReadyFlow() {
    // 共享空间存在时所有符合自身上限的流都有机会。
    if (hasSharedSlot()) {
      // 普通表头是下一位参与轮选的用户，空表表示没有候选。
      return ready.empty() ? nullptr : &ready.front();
    }
    // 只剩专属空间时仅允许尚未用完自身保留的流出队。
    return readyReserved.empty() ? nullptr : &readyReserved.front();
  }

  // 首次接收某个用户的请求时建立流，并按需清理旧缓存。
  Flow &addFlow(uint32_t uid, const UidLimits &limits) {
    // 到达门槛才遍历缓存，避免每次新增都全表扫描。
    if (flows.size() >= flowTrimSize) {
      // 仅删除无排队也无在途引用的流，执行中的任务仍需原地址。
      std::erase_if(flows, [](const auto &entry) { return entry.second.idle(); });
      // 以清理后规模的两倍设置下次门槛，小表至少保留初始门槛。
      flowTrimSize = std::max(kMinCachedFlows, 2 * flows.size());
    }
    // 在映射中就地构造，使侵入式钩子始终属于同一对象。
    auto &flow = flows.try_emplace(uid).first->second;
    // 缓存准入阶段算出的限制，后续提交可直接复用。
    flow.limits = limits;
    // 返回稳定引用供挂队或直接授权。
    return flow;
  }

  // 在队列锁下重算所有流，只有失去运行资格时才撤回积压。
  void refreshActiveLimits(PolicyDiscards &discarded, uint32_t targetKeyedCapacity) {
    // 从全部保留名额开始，逐流扣除已被相应用户使用的部分。
    unusedReserved = policy->reservedTotal(keyedCapacity);
    // 父配置即将扩容时，当前取整为零的配额可能很快恢复。
    const bool growing = targetKeyedCapacity > keyedCapacity;
    // 逐个更新缓存，循环内可删除已空闲的流。
    for (auto it = flows.begin(); it != flows.end();) {
      // 用户编号用于重新匹配规则，流对象保留原有在途计数。
      auto &[uid, flow] = *it;
      // 按实际已生效容量更新限制，排队上限降低不会在此截短队列。
      flow.limits = policy->limits(uid, keyedCapacity, keyedQueueSize);
      // 超过保留数的在途任务占共享空间，不能多扣保留余额。
      unusedReserved -= std::min(flow.active, flow.limits.reserved);
      // 仅当运行上限已为零且确有积压时考虑撤回。
      if (flow.limits.maxActive == 0 && !flow.pending.empty() &&
          // 显式禁用立即撤回，无需等待新容量。
          (flow.limits.disabled ||
           // 尚未启动或即将扩容后能运行时保留请求，其余零名额积压需拒绝。
           (capacity != 0 && (!growing || policy->limits(uid, targetKeyedCapacity, keyedQueueSize).maxActive == 0)))) {
        // 整条流的等待任务都将离队，运行中任务继续持有名额。
        pendingKeyed -= flow.pending.size();
        // 区分策略禁用和可用名额不足，供锁外回调选择应答。
        auto &jobs = flow.limits.disabled ? discarded.uidDisabled : discarded.uidFull;
        // 整链转移保留节点和回调，避免在锁内析构请求。
        jobs.splice(jobs.end(), flow.pending);
      }
      // 额度或积压变化后同步更新两张就绪表。
      updateReady(flow);
      // 确认没有待派发任务和完成路径引用才删除流。
      if (flow.idle()) {
        // 使用删除操作返回的后继继续遍历。
        it = flows.erase(it);
      } else {
        // 保留活跃流并前进到下一个用户。
        ++it;
      }
    }
    // 所有流处理完后一次发布剩余积压。
    pendingRecorder->set(pendingKeyed);
  }

  // 通过指定钩子调整流在一张就绪表中的成员资格。
  static void link(auto &queue, const auto &hook, Flow &flow, bool shouldQueue) {
    // 资格未变时保留原位置，避免后续入队改变轮选顺序。
    if (shouldQueue == hook.is_linked()) {
      // 已挂入或已移除的节点无需再次操作。
      return;
    }
    // 新取得资格的流排在本轮其他候选之后。
    if (shouldQueue) {
      // 将流本身挂到队尾，无需复制其任务列表。
      queue.push_back(flow);
    } else {
      // 用对应钩子定位后直接摘除，不销毁流。
      queue.erase(queue.iterator_to(flow));
    }
  }

  // 依据当前积压和名额同步两张表，派发时可强制暂时离表。
  void updateReady(Flow &flow, bool dispatchable = true) {
    // 只有允许参与、有任务且尚未达到用户上限的流才就绪。
    const bool eligible = dispatchable && !flow.pending.empty() && flow.active < flow.limits.maxActive;
    // When common capacity is exhausted, this second list finds reservation owners
    // with a usable slot without walking over requests that cannot start.
    // 普通表包含所有合格用户，包括仍有专属名额的用户。
    link(ready, flow.ready, flow, eligible);
    // 专属表只保留下一项仍能用自身保留名额的用户。
    link(readyReserved, flow.readyReserved, flow, eligible && flow.active < flow.limits.reserved);
  }

  // 在任务真正启动前锁定运行名额，避免其他提交重复获得同一空位。
  ReadyJob grant(std::unique_ptr<Job> job, Flow &flow) {
    // 两类任务都受总在途数约束。
    ++active;
    // 额外记录用户任务占用，保护无 UID 的预留空间。
    ++activeKeyed;
    // 用递增前的数量判断本项是否落在用户保留额度内。
    if (flow.active < flow.limits.reserved) {
      // 已兑现的专属名额无需再从共享空位中扣留。
      --unusedReserved;
    }
    // 记录用户占用，后续资格判断使用更新后的数值。
    ++flow.active;
    // 有剩余积压和名额的流可重新排到候选队尾。
    updateReady(flow);
    // 随任务传递归还名额所需的流地址，并轮选启动分片。
    return {std::move(job), &flow, nextExecutor++ % pool.executors_.size()};
  }

  // 每次最多授予一个运行名额，遇到过期队首则移出并继续查找。
  std::optional<ReadyJob> takeReady(RelativeTime now, Jobs &expired) {
    // 扩缩容后在途数也可能暂时超过新上限。
    if (active >= capacity) {
      // 等后续完成释放足够空间再派发。
      return std::nullopt;
    }
    // 无 UID 队列有任务且能合法占位时优先取其队首。
    if (!unkeyed.empty() && canStartUnkeyed()) {
      // 将侵入式节点交给独占指针准备出队。
      std::unique_ptr<Job> job(&unkeyed.front());
      // 摘链后该节点不再占用等待空间。
      unkeyed.pop_front();
      // 无 UID 工作只计入总在途数。
      ++active;
      // 以空流指针标记完成时无需扣减用户计数。
      return ReadyJob{std::move(job), nullptr, nextExecutor++ % pool.executors_.size()};
    }
    // 尚有 UID 执行空间时可跳过任意多个过期节点。
    while (canStartKeyed()) {
      // 依据是否还有共享名额选择就绪表。
      auto *flow = nextReadyFlow();
      // 无可用候选时即使存在积压也不能越过保留限制。
      if (!flow) {
        // 结束本轮选择，等待名额或规则变化。
        break;
      }
      // 先查看队首的截止时间，决定移交给执行还是丢弃路径。
      auto &head = flow->pending.front();
      // 两条路径都会让队首离开积压，因此统一扣减一次。
      pendingRecorder->set(--pendingKeyed);
      // 在本批采样时刻已到期的请求不能再获得运行名额。
      if (head.request.deadline && *head.request.deadline <= now) {
        // The flow keeps its turn. The periodic sweep handles jobs behind the head.
        // 将过期节点移到锁外回调列表，保留本用户本轮位置。
        expired.splice(expired.end(), flow->pending, flow->pending.begin());
        // 若还有合格任务就保持原位，否则从就绪表摘除。
        updateReady(*flow);
        // 过期不消耗名额，继续尝试同一轮调度。
        continue;
      }
      // 正常派发前先从两张表摘除，授权后仍合格才会排回队尾。
      updateReady(*flow, false);
      // 节点从等待链摘下，侵入式链表不会销毁对象。
      flow->pending.pop_front();
      // 将节点所有权交给授权结果，并记录全池及用户占用。
      return grant(std::unique_ptr<Job>(&head), *flow);
    }
    // 当前已无可合法启动的工作，通知 drain 停止收集。
    return std::nullopt;
  }

  // Start everything that can run now. Every state change calls this in the same
  // critical section, so runnable work never waits for another event.
  // 在同一临界区用尽可分配的名额，并记录是否腾出了等待空间。
  void drain(RelativeTime now, Batch &batch, bool pendingRemoved = false) {
    // 每轮选择都会更新计数或移除过期节点，直到无法再派发。
    while (auto job = takeReady(now, batch.expired)) {
      // 暂存授权结果，锁内只占位不启动协程。
      batch.jobs.push_back(std::move(*job));
    }
    // 外部删除、正常出队或过期都可能解除生产者的背压。
    if (pendingRemoved || !batch.jobs.empty() || !batch.expired.empty()) {
      // 把待通知的协程信号交给本批次带出锁外。
      wakeProducers(batch.wakeups);
    }
  }

  // 在队列锁下同时检查同步和异步生产者是否需要恢复。
  void wakeProducers(ProducerWakeups &wakeups) {
    // 只有存在等待者且有空位或正在停机才通知，停机无需等待空位。
    if ((waitingProducers != 0 || !producers.empty()) && (stopping || !full())) {
      // 整批转走协程信号，由恢复者重新竞争空位。
      wakeups.splice(wakeups.end(), producers);
      // 条件变量唤醒同步等待线程，各自重新检查谓词。
      changed.notify_all();
    }
  }

  // 对已从调度结构摘下的节点逐项执行同一种拒绝通知。
  static void discard(Jobs &discarded, KeyedDiscardReason reason) {
    // 从链上逐个摘下节点，回调返回后再释放协程持有的请求引用。
    discarded.clear_and_dispose([reason](Job *job) {
      // 回调期间保持任务和请求存活，返回后自动销毁节点。
      std::unique_ptr<Job> owner(job);
      // 未提供回调时只释放任务资源。
      if (owner->request.onDiscard) {
        // Processor 根据丢弃原因选择过期、访问被拒或请求被拒应答。
        owner->request.onDiscard(reason);
      }
    });
  }

  // 执行锁外动作，完成路径可跳过留给当前协程接续的首项。
  void finish(Batch &batch, size_t firstJob = 0) {
    // 从首个需要独立启动的下标遍历授权任务。
    for (auto i = firstJob; i < batch.jobs.size(); ++i) {
      // 将任务及其完成记账信息移交执行协程。
      launch(std::move(batch.jobs[i]));
    }
    // 遍历已脱离等待表的生产者信号。
    for (auto &wait : batch.wakeups) {
      // 允许等待协程恢复并重查空位，唤醒本身不预留槽位。
      wait->post();
    }
    // 最后对本批移出的过期请求发送过期通知。
    discard(batch.expired, KeyedDiscardReason::kExpired);
  }

  // 扫描所有等待位置，清除被长时任务或较晚截止的队首挡住的请求。
  void sweepExpired(RelativeTime now, Jobs &expired) {
    // 从无截止时间开始重建仍在排队的最早期限。
    auto next = kNoDeadline;
    // 记下调用前已有的过期数，避免重复扣减。
    const auto alreadyExpired = expired.size();
    // 每个用户流都可能包含已到期但无法派发的任务。
    for (auto &[uid, flow] : flows) {
      // 保存本流扫描前的数量，用差值判断是否需要更新就绪状态。
      const auto before = expired.size();
      // 逐项检查，提交顺序不保证截止时间有序。
      for (auto job = flow.pending.begin(); job != flow.pending.end();) {
        // 提前保存后继，当前任务可能被转移。
        auto current = job++;
        // 没有期限的请求不参与过期判断。
        if (const auto &deadline = current->request.deadline; !deadline) {
          // 保留该节点并继续检查其后的请求。
          continue;
        // 截止时刻等于当前样本也算过期。
        } else if (*deadline <= now) {
          // 在锁内转移节点，确保派发路径无法再选中它。
          expired.splice(expired.end(), flow.pending, current);
        } else {
          // 仅用未过期且有期限的任务更新下一次扫描下界。
          next = std::min(next, *deadline);
        }
      }
      // 本流确实移除了节点才可能改变就绪资格。
      if (expired.size() != before) {
        // 若已无积压，及时从候选表移除。
        updateReady(flow);
      }
    }
    // 替换可能因先前派发而过早的旧下界。
    nextDeadline = next;
    // 只扣本次扫描新发现的过期数。
    pendingKeyed -= expired.size() - alreadyExpired;
    // 发布扣减后的带 UID 等待数。
    pendingRecorder->set(pendingKeyed);
  }

  // Requests behind a stalled pool still get a timely reply. Enqueueing never wakes
  // this thread: it polls a lower bound of the pending deadlines.
  // 独立线程定期检查过期下界，不依赖工作协程完成才能应答。
  void expireJobs() {
    // 持有可反复释放的锁以协调等待、扫描和锁外通知。
    std::unique_lock lock(mutex);
    // 每轮重新检查停机标记，已开始的锁外通知会先完成。
    while (!stopping) {
      // 休眠期间释放队列锁，停机通知可以提前结束等待。
      expiryWake.wait_for(lock, kExpiryInterval);
      // 重新得到锁后采样本轮扫描时刻。
      const auto now = RelativeTime::now();
      // 已停机或还未到最早可能期限时跳过全量遍历。
      if (stopping || now < nextDeadline) {
        // 回到循环开头复查是否应退出。
        continue;
      }
      // 本轮只收集过期节点和生产者信号。
      Batch batch;
      // 清理包括非队首在内的过期请求并重算下界。
      sweepExpired(now, batch.expired);
      // 旧下界对应的请求可能早已派发，本轮没有实际释放空间。
      if (batch.expired.empty()) {
        // 无通知需要发送，直接进入下一轮等待。
        continue;
      }
      // 利用清理腾出的空位恢复被背压的提交者。
      wakeProducers(batch.wakeups);
      // 先解锁，避免应答和协程恢复时重入队列造成死锁。
      lock.unlock();
      // 在扫描线程发出唤醒和过期回调。
      finish(batch);
      // 重新加锁后才能复查并发停机和新提交改变的状态。
      lock.lock();
    }
  }

  // 配置回调安排的异步派发在执行时重新检查队列状态。
  void dispatch(bool pendingRemoved = false) {
    // 将本轮选出的任务和通知收集到局部批次。
    Batch batch;
    // 以实际执行派发时的时刻检查队首期限。
    const auto now = RelativeTime::now();
    {
      // 与提交和任务完成互斥，防止对同一流重复授权。
      std::lock_guard lock(mutex);
      // 传入配置更新是否移过积压，以便没有新派发时也能通知生产者。
      drain(now, batch, pendingRemoved);
    }
    // 离开调度锁后才执行批次动作。
    finish(batch);
  }

  // 为未由当前协程接续的任务创建独立执行循环。
  void launch(ReadyJob job) {
    // 在移动任务之前取出授权时轮选的分片。
    auto *executor = pool.executors_[job.executor].get();
    // 启动后不保留返回句柄，停机依靠在途数和执行器回收等待。
    execute(std::move(job)).scheduleOn(executor).start([](auto &&) {});
  }

  // Runs a job, then keeps the worker for the next job its completion makes runnable.
  // 在同一执行协程中连续处理完成时获得的后继任务。
  CoTask<void> execute(ReadyJob ready) {
    // 只要完成路径交回下一项，就可沿用当前执行上下文。
    while (true) {
      // 先保存归还额度所需的地址，活跃计数防止流被清理。
      auto *flow = ready.flow;
      {
        // 归还调度名额前先销毁本节点，Processor 的在途计数另由 PreparedJob 的最后一个引用释放。
        auto job = std::move(ready.job);
        // 已进入执行路径，释放丢弃回调捕获的请求引用。
        job->request.onDiscard = nullptr;
        // 等待业务协程结束，连同其挂起期间都占用名额。
        auto result = co_await folly::coro::co_awaitTry(std::move(job->task));
        // 逃逸到池的异常按致命错误记录，池不负责重试业务。
        if (UNLIKELY(result.hasException())) {
          XLOGF(FATAL, "DynamicCoroutinesPool has exception: {}", result.exception().what());
        }
      }
      // 归还本次占用并尝试获取可以立即接续的首项。
      auto next = complete(flow);
      // 没有后继时该执行循环无需再常驻等待。
      if (!next) {
        // 结束当前协程，之后的提交会按需另行启动。
        co_return;
      }
      // 接管已记账的下一项，无需重新入队或切换分片。
      ready = std::move(*next);
    }
  }

  // 在一个临界区内归还名额并分配给后续任务，最多交回一项供当前协程接续。
  std::optional<ReadyJob> complete(Flow *flow) {
    // 收集本次释放引起的全部调度结果。
    Batch batch;
    // 用完成时的时间样本过滤等待过久的队首。
    const auto now = RelativeTime::now();
    {
      // 与配置重算共用锁，确保归还时使用最新的用户保留额度。
      std::lock_guard lock(mutex);
      // 先释放一个总名额，两种任务都必须执行。
      --active;
      // 只有携带流地址的任务需要恢复用户额度。
      if (flow) {
        // 归还带 UID 的并发预算。
        --activeKeyed;
        // 此后判断用户是否还能继续运行使用减后的数量。
        --flow->active;
        // 减后低于当前保留数意味着腾出了一个专属名额。
        if (flow->active < flow->limits.reserved) {
          // 把该名额重新从共享空间中扣留给其所属用户。
          ++unusedReserved;
        }
        // 运行数下降可能让受限流重新有资格参与调度。
        updateReady(*flow);
      }
      // 缩容尚未消化完或正在停机时需要跟踪实际在途数下降。
      const bool refreshGauge = active >= capacity || stopping;
      // 仍持锁时重新分配刚释放的空间，防止新提交越过就绪流。
      drain(now, batch);
      // 仅在容量不能代表原有在途规模或停机时刷新。
      if (refreshGauge) {
        // 以本轮重新派发后的状态记录并发规模。
        updateWorkerGauge();
      }
      // 停机期间确认重新派发后仍无在途任务才通知等待线程。
      if (stopping && active == 0) {
        // 停机方醒来还要检查无 UID 队列是否为空。
        changed.notify_all();
      }
    }
    // 默认没有可以接续的任务。
    std::optional<ReadyJob> next;
    // 若派发产生多项，第一项可免去另启执行循环。
    if (!batch.jobs.empty()) {
      // 移出首项并保留它已获授的名额。
      next = std::move(batch.jobs.front());
    }
    // 跳过被接续的首项，启动其他任务并发送本轮通知。
    finish(batch, next ? 1 : 0);
    // 将首项或空值交给 execute 决定继续还是退出。
    return next;
  }

  // 缩容不强停已有任务，记录容量和实际在途数中较大的一项。
  void updateWorkerGauge() { pool.coroutinesNumRecorder_->set(std::max(capacity, active)); }

  // 借用外层池的配置、执行器和指标，外层销毁前需完成停机。
  DynamicCoroutinesPool &pool;
  // 两种等待链合计最多容纳的任务数。
  const uint32_t queueSize;
  // 无 UID 工作希望独占的运行和排队名额，实际值分别按容量截断。
  const uint32_t reserveUnkeyed;
  // 扣除无 UID 排队预留后的带 UID 积压上限。
  const uint32_t keyedQueueSize;
  // 仅反映带 UID 的等待节点数。
  monitor::Recorder::TagRef<monitor::ValueRecorder> pendingRecorder;
  // 最新的不可变规则快照，更新时在队列锁内整体交换。
  std::unique_ptr<const UidQosPolicy> policy;
  // 保护流表、就绪链、名额、期限和等待者，锁外才启动业务与回调。
  mutable std::mutex mutex;
  // 同步生产者等空位、停机方等排空，各自使用不同谓词。
  std::condition_variable changed;
  // 供停机提前唤醒过期轮询，不在每次入队时通知。
  std::condition_variable expiryWake;
  // 独立处理过期通知，队列销毁前必须等待其退出。
  std::thread expiryThread;
  // 按 UID 持有流对象，空闲流可缓存，活跃流地址供完成路径使用。
  std::unordered_map<uint32_t, Flow> flows;
  // 所有自身仍可运行的积压流按轮选次序排列。
  FlowList<&Flow::ready> ready;
  // 只含尚能使用自身专属名额的就绪流。
  FlowList<&Flow::readyReserved> readyReserved;
  // 无 UID 工作按先进先出等待，共享全池容量。
  Jobs unkeyed;
  // 队满挂起的协程生产者，每次重新等待都会登记新信号。
  ProducerWakeups producers;
  // No pending job expires earlier. A dispatched job can leave it stale until the next sweep.
  // 等待期限的下界，队首被取走后允许提前触发一次空扫描。
  RelativeTime nextDeadline{kNoDeadline};
  // 下次插入新用户时触发空闲流回收的表大小。
  size_t flowTrimSize{kMinCachedFlows};
  // 每次授权都推进分片序号，complete 交回的首项沿用当前协程，跳过这次选出的分片。
  size_t nextExecutor{};
  // 两类任务的运行名额总数，启动前为零。
  uint32_t capacity{};
  // 所有带 UID 任务合计的并发上限，也是各用户并发比例的计算基数。
  uint32_t keyedCapacity{};
  // 已授权但尚未归还的任务总数，包括等待执行器调度的任务。
  uint32_t active{};
  // 在途任务中归属具体用户的数量。
  uint32_t activeKeyed{};
  // 所有用户未使用的专属运行名额，其他用户不能借用。
  uint32_t unusedReserved{};
  // 各流等待链长度之和，不包含无 UID 等待链。
  uint32_t pendingKeyed{};
  // 登记在条件变量上的同步生产者数量。
  uint32_t waitingProducers{};
  // 只封闭 UID 通道时置位，无 UID 工作仍可获准运行。
  bool keyedClosed{};
  // 完全停机标记，终止过期轮询和无 UID 生产者等待。
  bool stopping{};
};

// 借用配置，按线程预算构造固定数量的执行器分片并安装更新回调。
DynamicCoroutinesPool::DynamicCoroutinesPool(const Config &config,
                                             std::string_view name,
                                             uint32_t executorShards,
                                             bool bindNuma,
                                             uint32_t reserveUnkeyed)
    : config_(config),
      // 即使启用 UID 调度也构造普通队列，提交时再按模式分流。
      queue_(config_.queue_size()),
      // 用传入名称区分不同池的协程规模。
      coroutinesNumRecorder_(currentCoroutinesNum.getRecoderWithTag(monitor::instanceTagSet(std::string{name}))),
      // 复制名称，避免保存调用方字符串视图。
      name_(name) {
  // 分片数必须非零且每片至少能分到一个线程。
  if (executorShards == 0 || executorShards > config.threads_num()) {
    // 构造失败通过现有状态异常报告参数错误，此时尚未启动工作循环。
    throw StatusException(Status(StatusCode::kInvalidArg, "executor shards must be between 1 and threads_num"));
  }
  // 请求 NUMA 绑定时为各分片准备对应线程工厂。
  auto factories =
      bindNuma ? createNumaThreadFactories(name, executorShards) : std::vector<std::shared_ptr<folly::ThreadFactory>>{};
  // 分片数量固定，后续热更新只会改变片内线程数。
  executors_.reserve(executorShards);
  // 逐片分配线程并创建本池独占的执行器。
  for (auto i = 0u; i < executorShards; ++i) {
    // 整除后的余数按下标从小到大每片补一个线程。
    auto threads = config.threads_num() / executorShards + (i < config.threads_num() % executorShards);
    // 单分片保留原名，多分片追加序号以便辨认。
    auto threadName = executorShards == 1 ? std::string(name) : fmt::format("{}-{}", name, i);
    // 将新执行器的所有权交给池，停机时逐个等待。
    executors_.push_back(std::make_unique<folly::CPUThreadPoolExecutor>(
        // 初始最小和最大线程数都使用该片预算。
        std::make_pair(threads, threads),
        // 根据绑定开关选取分片工厂或普通命名线程工厂。
        bindNuma ? factories[i] : std::make_shared<folly::NamedThreadFactory>(threadName)));
  }
  // 调度模式只在构造时选择，规则热更新不会切换模式。
  if (config_.uid_qos().enabled()) {
    // 存储默认池传入 1，并发和排队分别预留一个名额，各自容量不足两个时取消该项预留。
    keyedQueue_ = std::make_shared<KeyedQueue>(*this, reserveUnkeyed);
    // 子配置变更时替换用户策略并安排重新调度。
    uidQosGuard_ = config_.uid_qos().addCallbackGuard([this] { keyedQueue_->updatePolicy(config_.uid_qos()); });
  }
  // 父配置回调同时应用线程数和协程数，返回状态未向配置更新方传递。
  guard_ = config_.addCallbackGuard([this] { setCoroutinesNum(config_.coroutines_num()); });
}

// 即使调用方未显式停止也要在成员销毁前回收线程。
DynamicCoroutinesPool::~DynamicCoroutinesPool() { stopAndJoin(); }

// 普通队列不区分用户，因此不计入按 UID 等待的请求数。
uint32_t DynamicCoroutinesPool::keyedPending() const { return keyedQueue_ ? keyedQueue_->pending() : 0; }

// 存储服务可在组件彻底停机之前先拒绝带 UID 的新工作。
void DynamicCoroutinesPool::stopKeyedAdmission() {
  // 普通模式没有按用户排队的节点需要撤回。
  if (keyedQueue_) {
    // 不指定所有者即关闭全队列 UID 准入，并拒绝相关积压。
    keyedQueue_->stopAdmission();
  }
}

// 为共享池的某个 Processor 构造定向撤回入口。
folly::Function<void()> DynamicCoroutinesPool::makeKeyedOwnerStopper(const std::atomic<bool> &ownerStopped) const {
  // 弱引用避免停止闭包延长队列寿命，停止标记仍由处理器持有。
  return [queue = std::weak_ptr<KeyedQueue>(keyedQueue_), &ownerStopped] {
    // 调用时临时取得队列所有权，队列已销毁则无需清理。
    if (auto state = queue.lock()) {
      // 以停止标记地址筛选待派发任务，其他处理器不受影响。
      state->stopAdmission(&ownerStopped);
    }
  };
}

// 提交已解析出 UID 的请求，返回值由 Processor 决定是否立即拒绝。
DynamicCoroutinesPool::KeyedEnqueueResult DynamicCoroutinesPool::tryEnqueueKeyed(CoTask<void> &&task,
                                                                                 KeyedRequest request) {
  // 未启用该队列时按停止拒绝，不绕过规则退到普通通道。
  return keyedQueue_ ? keyedQueue_->push(std::move(task), std::move(request)) : KeyedEnqueueResult::kStopped;
}

// 提交无 UID 工作，调用线程可能阻塞到队列腾出空位。
void DynamicCoroutinesPool::enqueue(CoTask<void> &&task) {
  // 开启策略后两类任务共用一套容量计数。
  if (keyedQueue_) {
    // 走条件变量等待路径，完全停机时可提前返回。
    keyedQueue_->pushUnkeyed(std::move(task));
  } else {
    // 普通队列用非空指针传递任务，等到取得可写信号才入队。
    queue_.enqueue(std::make_unique<CoTask<void>>(std::move(task)));
  }
}

// 无 UID 请求即使进入启用策略的池也走此入口，Processor 将失败统一按池满处理。
bool DynamicCoroutinesPool::tryEnqueue(CoTask<void> &&task) {
  // 启用策略时检查共享等待空间和完全停机标记。
  return keyedQueue_ ? keyedQueue_->tryPushUnkeyed(std::move(task))
                     // 普通模式只尝试获取一次可写信号，失败即释放临时任务。
                     : queue_.try_enqueue(std::make_unique<CoTask<void>>(std::move(task)));
}

// 此处只等提交，纠删码重同步的 runResyncStep 另等任务写好结果并触发 done。
CoTask<void> DynamicCoroutinesPool::coEnqueue(CoTask<void> &&task) {
  // 将队列共享引用保存在协程帧中，覆盖整个挂起过程。
  if (auto queue = keyedQueue_) {
    // 策略模式等待生产者信号并在恢复后重查空位。
    co_await queue->coPushUnkeyed(std::move(task));
  } else {
    // 普通模式异步取得有界队列的可写信号再移交任务。
    co_await queue_.co_enqueue(std::make_unique<CoTask<void>>(std::move(task)));
  }
}

// 复用热更新路径建立初始并发，并将启动错误交回调用方。
Result<Void> DynamicCoroutinesPool::start() { return setCoroutinesNum(config_.coroutines_num()); }

// 先解除配置订阅，再等待对应调度模式停止，最后回收所有分片。
Result<Void> DynamicCoroutinesPool::stopAndJoin() {
  // 原子交换选出唯一收尾者，并让后续非零调整失败。
  if (stopped_.exchange(true)) {
    XLOGF(DBG, "coroutines pool {} is already stopped.", fmt::ptr(this));
    // 重复调用返回成功，不会等待首次调用结束。
    return Void{};
  }
  // 先阻止父配置回调继续调整执行器和并发数。
  if (guard_) {
    // 注销并等待正在运行的父配置回调结束。
    guard_->dismiss();  // disable coroutines num hot updated.
  }
  // 普通模式未注册规则订阅。
  if (uidQosGuard_) {
    // 确保没有新的策略回调继续向执行器提交派发闭包。
    uidQosGuard_->dismiss();
  }
  // 用局部共享引用覆盖后续等待过程。
  std::shared_ptr<KeyedQueue> queue;
  {
    // 与扩缩容临界区同步，离锁后再等待队列和工作协程。
    std::lock_guard lock(mutex_);
    // 取得当前调度状态以选择对应的收尾协议。
    queue = keyedQueue_;
  }
  // 有 UID 队列时没有普通模式的常驻消费者可投递哨兵。
  if (queue) {
    // 撤回用户积压并等待在途、无 UID 队列和扫描线程收尾。
    queue->stopAndJoin();
  } else {
    // 普通模式只排入退出哨兵，提交接口仍可写入，调用方须先停投以免任务排在最后一个哨兵之后。
    RETURN_AND_LOG_ON_ERROR(setCoroutinesNum(0));
    // 释放池自身的计数，未启动过的池也能到达零。
    afterCoroutineStop();
    // 等待全部常驻循环释放计数，再回收执行器。
    folly::coro::blockingWait(baton_);
  }
  // 每个分片都可能仍有协程收尾或异步调度闭包。
  for (auto &executor : executors_) {
    // 等该分片线程退出，之后才能销毁池成员。
    executor->join();
  }
  // 所有分片回收完成后报告成功。
  return Void{};
}

// 串行应用线程预算与协程目标，按调度模式选择改名额或增减消费者。
Result<Void> DynamicCoroutinesPool::setCoroutinesNum(uint32_t num) {
  // 用池锁保护目标差额计算和执行器调整，内层调度状态另由队列锁保护。
  auto lock = std::unique_lock(mutex_);
  // 停机后只允许零目标，防止回调重新建立工作循环。
  if (num != 0 && stopped_.load()) {
    // 向显式调用者报告池已不可恢复运行。
    return makeError(StatusCode::kInvalidArg, "cannot resize a stopped coroutine pool");
  }
  // 即使协程目标未变也需读取新的线程预算。
  auto threads = config_.threads_num();
  // 非零目标要求所有既有分片都有可用线程。
  if (num != 0 && threads < executors_.size()) {
    // 在改变任何分片之前拒绝不足的预算。
    return makeError(StatusCode::kInvalidArg, "threads_num must be at least the number of executor shards");
  }
  // Stopping must still drain workers if a rejected config update left an invalid thread count.
  // 停机保留现有线程以执行剩余任务和退出哨兵。
  if (num != 0) {
    // 依次检查各分片，热更新沿用构造时的余数分配规则。
    for (auto i = 0ul; i < executors_.size(); ++i) {
      // 前几个分片各多承担一个无法整除的线程。
      auto count = threads / executors_.size() + (i < threads % executors_.size());
      // 跳过线程数未变化的执行器。
      if (executors_[i]->numThreads() != count) {
        // 把该分片的线程数量调整到新的分配值。
        executors_[i]->setNumThreads(count, true);
      }
    }
  }

  // 策略模式按任务启动执行循环，只需调整可分配名额。
  if (keyedQueue_) {
    // 协程目标未变时无需重算容量或再次派发。
    if (num != coroutinesNum_) {
      // 只有非零容量需要过期扫描线程。
      if (num != 0) {
        // 创建失败保留原协程目标，前面已调整的执行器线程数不会回滚。
        RETURN_ON_ERROR(keyedQueue_->startExpiryTimer());
      }
      // 保存本次已接受的目标供下一次调整比较。
      coroutinesNum_ = num;
      // 在队列锁下重算用户额度，带回无法继续排队的请求。
      auto discarded = keyedQueue_->setCapacity(num);
      // 先释放池锁再安排异步通知，避免持锁进入后续派发。
      lock.unlock();
      // 由执行器重新分配名额并处理因配额变化产生的拒绝应答。
      keyedQueue_->scheduleDispatch(std::move(discarded));
    }
    // 策略模式至此完成容量调整，不创建固定消费者。
    return Void{};
  }

  // 普通模式目标未变时无需增减工作循环。
  if (num == coroutinesNum_) {
    // 读取独立计数锁下的存活量，其中可能还有尚未退出的消费者。
    coroutinesNumRecorder_->set(*currentRunning_.lock());
    // 即便只调整线程预算也从这里报告成功。
    return Void{};
  }

  XLOGF(INFO, "pool {} coroutines num {} -> {}", fmt::ptr(this), coroutinesNum_, num);
  // 目标增加时按差额创建常驻消费者。
  if (coroutinesNum_ < num) {
    // increase coroutines num.
    // 先保存差额，循环会逐步修改原目标。
    auto inc = num - coroutinesNum_;
    // 从原目标序号开始补齐新协程。
    for (; coroutinesNum_ < num; ++coroutinesNum_) {
      // 按序号对分片数取模分散消费者，启动后由退出计数追踪。
      run().scheduleOn(executors_[coroutinesNum_ % executors_.size()].get()).start();
    }
    // 与退出路径互斥，避免批量增加时覆盖已发生的退出。
    auto guard = currentRunning_.lock();
    // 把本批增量加到实际存活计数并更新记录。
    coroutinesNumRecorder_->set(*guard += inc);
  } else {
    // decrease coroutines num.
    // 每少一个目标消费者就排入一个退出哨兵。
    for (; coroutinesNum_ > num; --coroutinesNum_) {
      // 空指针与业务共用有界队列，队满时要等空位且不会越过先前积压。
      queue_.enqueue(nullptr);
    }
  }
  // 缩容返回时哨兵可能仍在队列中，实际退出由计数跟踪。
  return Void{};
}

// 普通模式在指定分片循环等待任务，按队列顺序接收退出哨兵。
CoTask<void> DynamicCoroutinesPool::run() {
  // 循环结束时统一扣减存活数并检查是否唤醒停机方。
  SCOPE_EXIT { afterCoroutineStop(); };

  // 每个消费者等待当前任务结束后才会取下一项。
  while (true) {
    // 取走指针即归还一个排队空位，业务执行可能尚未开始。
    auto task = co_await queue_.co_dequeue();
    // 空指针只用于要求一个消费者退出。
    if (task == nullptr) {
      // 结束循环并触发作用域中的退出记账。
      co_return;
    }

    // 等待业务协程并检查是否有未被业务层消化的异常。
    auto result = co_await folly::coro::co_awaitTry(std::move(*task));
    // 任务异常走致命日志路径，池没有自动重投机制。
    if (UNLIKELY(result.hasException())) {
      XLOGF(FATAL, "DynamicCoroutinesPool has exception: {}", result.exception().what());
      // 此分支不再取下一项任务。
      co_return;
    }
  }
}

// 普通池在每个消费者退出和停机释放自身计数时共用此入口。
void DynamicCoroutinesPool::afterCoroutineStop() {
  // 与扩容批量登记共用计数锁，串行确定最后的释放者。
  auto guard = currentRunning_.lock();
  // 每次调用恰好交还一个计数。
  auto now = --*guard;
  // 记录扣减后仍未释放的数量。
  coroutinesNumRecorder_->set(now);
  // 只有池自身与所有工作循环都已释放才达到零。
  if (now == 0) {
    // 唤醒等待方，后续逐片 join 还会等待执行器上的收尾代码。
    baton_.post();
  }
}

}  // namespace hf3fs
