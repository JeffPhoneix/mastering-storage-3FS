#include "common/utils/NumaThreadFactory.h"

#include <atomic>
#include <cerrno>
#include <cstring>
#include <folly/executors/thread_factory/InitThreadFactory.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <folly/logging/xlog.h>
#include <numa.h>
#include <numaif.h>

namespace hf3fs {
namespace {
// 用共享所有权保留 libnuma 位图，最后一个持有者按分配时指定的释放函数回收。
using Mask = std::shared_ptr<bitmask>;

// 保存同一节点可供多个分片复用的绑定参数和日志状态。
struct Binding {
  // 系统节点编号，经过筛选后可能不连续。
  int node;
  // 节点处理器集合与启动时允许集合的交集。
  Mask cpus;
  // 只置目标节点位，供线程设置后续内存分配策略。
  Mask memory;
  // 同一绑定上首次完全成功的线程负责输出成功日志。
  std::atomic_flag logged = ATOMIC_FLAG_INIT;
  // 一份绑定的两类错误共用首次失败标志，不阻止其他线程继续尝试。
  std::atomic_flag failed = ATOMIC_FLAG_INIT;

  // 在线程初始化回调内应用策略，名称用于定位发起绑定的分片。
  void apply(const std::string &name) {
    // Use the startup mask: a resize may create this worker from another bound shard.
    // 参数零指当前线程，直接使用发现阶段保存的处理器交集。
    if (numa_sched_setaffinity(0, cpus.get()) != 0) {
      // 立即传递本次系统调用的错误号，区分处理器绑定失败。
      logFailure(name, "CPU affinity", errno);
      // 跳过内存绑定，初始化回调返回后线程仍可继续工作。
      return;
    }
    // 仅在处理器绑定成功后为当前线程设置目标节点内存策略。
    if (set_mempolicy(MPOL_BIND, memory->maskp, memory->size) != 0) {
      // 日志明确指出处理器亲和性已生效，便于识别部分成功。
      logFailure(name, "memory policy (CPU affinity applied)", errno);
      // 保留刚设置的处理器亲和性，此处没有回滚或重试。
      return;
    }
    // 多个线程可能同时初始化，由原子标志选出第一个成功记录者。
    if (!logged.test_and_set()) {
      XLOGF(INFO,
            "NUMA worker binding {}: node {}, CPUs {}, memory policy MPOL_BIND",
            name,
            node,
            numa_bitmask_weight(cpus.get()));
    }
  }

  // 按节点共享的绑定对象限制告警次数，保留失败阶段与错误原因。
  void logFailure(const std::string &name, const char *operation, int error) {
    // 只有首次置位的线程输出警告，成功标志独立维护。
    if (!failed.test_and_set()) {
      XLOGF(WARN, "NUMA worker binding {} to node {}: {} failed: {}", name, node, operation, strerror(error));
    }
  }
};

// 在创建分片工厂前找出处理器和内存都允许使用的节点。
std::vector<std::shared_ptr<Binding>> discoverBindings() {
  // 系统不提供 NUMA 能力时无需继续查询位图。
  if (numa_available() < 0) {
    XLOG(WARN, "NUMA worker binding unavailable; retaining inherited policies");
    // 返回空候选列表，让外层仍按分片创建基础工厂。
    return {};
  }
  // 分配用于接收当前线程亲和性的处理器位图。
  Mask allowedCpus(numa_allocate_cpumask(), numa_bitmask_free);
  // 用独立的节点位图接收允许分配内存的范围。
  Mask allowedMemory(numa_allocate_nodemask(), numa_bitmask_free);
  // 任一权限范围读取失败都无法可靠筛选候选节点。
  if (numa_sched_getaffinity(0, allowedCpus.get()) < 0 ||
      // 查询允许的内存节点集合，作为逐节点过滤条件。
      get_mempolicy(nullptr, allowedMemory->maskp, allowedMemory->size, nullptr, MPOL_F_MEMS_ALLOWED) != 0) {
    XLOGF(WARN, "Cannot discover allowed NUMA CPUs/memory: {}; retaining inherited policies", strerror(errno));
    // 放弃本次自动绑定，局部位图随作用域退出释放。
    return {};
  }
  // 按实际发现顺序保存可用绑定，供分片按下标轮选。
  std::vector<std::shared_ptr<Binding>> bindings;
  // 从零扫描到最大节点编号，逐个排除不可用的节点。
  for (int node = 0; node <= numa_max_node(); ++node) {
    // 内存策略不能指向允许范围外的节点。
    if (!numa_bitmask_isbitset(allowedMemory.get(), node)) continue;
    // 为当前候选单独分配处理器集合，避免覆盖已保存的节点信息。
    Mask cpus(numa_allocate_cpumask(), numa_bitmask_free);
    // 读取节点处理器列表失败时仅跳过该节点。
    if (numa_node_to_cpus(node, cpus.get()) != 0) continue;
    // 遍历位图的每个处理器编号以求出允许的交集。
    for (unsigned long cpu = 0; cpu < cpus->size; ++cpu) {
      // 清除启动线程亲和性范围之外的处理器位。
      if (!numa_bitmask_isbitset(allowedCpus.get(), cpu)) numa_bitmask_clearbit(cpus.get(), cpu);
    }
    // 交集为空则没有可绑定的处理器，继续检查下一节点。
    if (!numa_bitmask_weight(cpus.get())) continue;
    // 为通过两项筛选的节点创建可共享的初始化参数。
    auto binding = std::make_shared<Binding>();
    // 保留系统编号，后续用它定位内存掩码中的位。
    binding->node = node;
    // 转移筛选后的位图，在线程实际启动时仍可使用。
    binding->cpus = std::move(cpus);
    // 单独分配目标掩码，避免将全部允许节点都传给绑定策略。
    binding->memory = Mask(numa_allocate_nodemask(), numa_bitmask_free);
    // 把内存分配目标限定到处理器所在节点。
    numa_bitmask_setbit(binding->memory.get(), node);
    // 仅把完整的绑定加入轮选列表。
    bindings.push_back(std::move(binding));
  }
  // 所有节点均被过滤时提示调用方将沿用已有策略。
  if (bindings.empty()) {
    XLOG(WARN, "No common allowed NUMA CPU/memory node; retaining inherited policies");
  }
  // 空列表和有效列表都交由工厂创建逻辑统一处理。
  return bindings;
}
}  // namespace

// 为每个分片选定基础工厂，具备候选节点时附加线程初始化动作。
std::vector<std::shared_ptr<folly::ThreadFactory>>
createNumaThreadFactories(std::string_view name, size_t shards, std::shared_ptr<folly::ThreadFactory> baseFactory) {
  // 单分片沿用继承策略，多分片只在创建工厂时发现一次可用节点。
  auto bindings = shards > 1 ? discoverBindings() : std::vector<std::shared_ptr<Binding>>{};
  // 工厂顺序与调用方使用的分片编号一致。
  std::vector<std::shared_ptr<folly::ThreadFactory>> factories;
  // 每个分片生成一个入口，即使绑定不可用也不减少工厂数。
  for (size_t shard = 0; shard < shards; ++shard) {
    // CPUExecutorGroup 已传入工厂，分片名只用于日志，DynamicCoroutinesPool 还用它创建命名工厂。
    auto threadName = shards == 1 ? std::string(name) : fmt::format("{}-{}", name, shard);
    // 优先保留调用方提供的线程创建行为，缺省时再按分片命名。
    auto factory = baseFactory ? baseFactory : std::make_shared<folly::NamedThreadFactory>(threadName);
    // 没有候选节点时直接保留基础工厂，避免对空集合取模。
    if (!bindings.empty()) {
      // 分片数超过可用节点数时回绕，同一节点共享位图和日志标志。
      auto binding = bindings[shard % bindings.size()];
      XLOGF(INFO, "NUMA shard {} maps to node {}", threadName, binding->node);
      // 在基础工厂外包一层初始化器，实际绑定发生在新线程中。
      factory =
          // 按值捕获绑定和名称，使工厂返回后新增的线程仍能应用同一策略。
          std::make_shared<folly::InitThreadFactory>(factory, [binding, threadName] { binding->apply(threadName); });
    }
    // 将工厂放入与分片编号相同的槽位。
    factories.push_back(std::move(factory));
  }
  // 返回可直接按分片索引使用的工厂列表。
  return factories;
}
}  // namespace hf3fs
