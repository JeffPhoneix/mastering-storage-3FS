#pragma once

#include <atomic>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <memory>

#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::mgmtd {

/// Per-node hot data updated by heartbeat. Lives outside RCU to avoid deep-copy overhead.
/// All fields are mutable atomic — safe to read/write through const references
/// (ConcurrentHashMap only exposes const iterators).
// 每个节点独立维护心跳进度，快路径无需取得路由写锁即可更新各原子字段。
struct NodeHotData {
  // 记录管理端接收心跳的 UTC 微秒数，初值零，供路由响应展示。
  mutable std::atomic<int64_t> lastHeartbeatTsUs{0};
  // 超时扫描使用本机单调时钟计数，新任期装载时会重新设置起点。
  mutable std::atomic<int64_t> steadyTsNs{0};
  // 同一 MgmtdState 重载时保留已有版本，新建条目从零开始，版本零的心跳也会被拒绝。
  mutable std::atomic<uint64_t> hbVersion{0};

  // 把管理端采样时间转成微秒单独写入，不与版本或单调时间组成原子快照。
  void setLastHeartbeatTs(UtcTime ts) const { lastHeartbeatTsUs.store(ts.toMicroseconds(), std::memory_order_relaxed); }
  // 路由构造时按协议要求还原最近接收时间。
  UtcTime getLastHeartbeatTs() const {
    // 读到的是该字段的一次采样，不要求与其他热字段来自同一轮心跳。
    return UtcTime::fromMicroseconds(lastHeartbeatTsUs.load(std::memory_order_relaxed));
  }

  // 注册、启停、重载和心跳均可刷新节点的超时起点。
  void setSteadyTs(SteadyTime ts) const { steadyTsNs.store(ts.time_since_epoch().count(), std::memory_order_relaxed); }
  // 心跳检查器以这个时间加上失联间隔来判定超时。
  SteadyTime getSteadyTs() const {
    // 按写入时的原生时钟周期恢复时间点，不与 UTC 时间相减。
    return SteadyTime(SteadyTime::duration(steadyTsNs.load(std::memory_order_relaxed)));
  }

  // 直接覆盖版本会跳过新旧比较，心跳准入使用下方的条件更新。
  void setHbVersion(flat::HeartbeatVersion v) const { hbVersion.store(v.toUnderType(), std::memory_order_relaxed); }
  // 预检和过期应答读取已占用的版本，对应心跳可能仍在等待存储提交。
  flat::HeartbeatVersion getHbVersion() const {
    // 转回协议版本类型，读完后并发心跳仍可能继续推进。
    return flat::HeartbeatVersion(hbVersion.load(std::memory_order_relaxed));
  }

  /// Atomically advance hbVersion to newVer if newVer > current.
  /// Returns true on success, false if current >= newVer (stale heartbeat).
  // 快慢路径都在这里抢占版本，慢路径随后持久化失败也不回退，原版本重发会被判为过期。
  bool tryAdvanceHbVersion(flat::HeartbeatVersion newVer) const {
    // 先取比较基准，不能仅凭此前读取路由时的预检放行。
    auto cur = hbVersion.load(std::memory_order_relaxed);
    // 只有请求版本仍领先才重试，竞争者已追平时直接退出循环。
    while (cur < newVer.toUnderType()) {
      // 仅当基准未变才写入，失败后按回填的当前版本重新判断。
      if (hbVersion.compare_exchange_weak(cur, newVer.toUnderType(), std::memory_order_relaxed)) {
        // 此处只保证版本递增，并发心跳随后写入时间戳和目标用量的顺序可能与版本顺序不同。
        return true;
      }
      // cur is updated by compare_exchange_weak on failure
    }
    // 调用方返回过期错误并附带服务端版本，发送方可据此提高下次版本。
    return false;  // current >= newVer, stale
  }
};

/// Per-target hot data updated by heartbeat. Lives outside RCU to avoid deep-copy overhead.
/// All fields are mutable atomic — safe to read/write through const references.
// 单个存储目标的高频上报值允许独立于链和节点映射更新。
struct TargetHotData {
  // 已用字节数初值为零，存储端按目标前缀累计分配的块大小后随心跳上报。
  mutable std::atomic<uint64_t> usedSize{0};
  // 同一时钟计数既供离线检查，也供链更新任务筛选近期变动的目标。
  mutable std::atomic<int64_t> steadyTsNs{0};

  // 存储心跳直接覆盖目标用量，不触发路由版本递增。
  void setUsedSize(uint64_t s) const { usedSize.store(s, std::memory_order_relaxed); }
  // 仅在重新构建路由时采样，已缓存的响应不会随之改变。
  uint64_t getUsedSize() const { return usedSize.load(std::memory_order_relaxed); }

  // 心跳和后台任务都可覆盖此值，链更新器回写的是本轮扫描起点，可能早于并发心跳的采样时间。
  void setSteadyTs(SteadyTime ts) const { steadyTsNs.store(ts.time_since_epoch().count(), std::memory_order_relaxed); }
  // 链更新器筛选晚于上次成功扫描起点的目标，失联检查器选出超时目标后不再核对时间就写入离线状态。
  SteadyTime getSteadyTs() const {
    // 沿用单调时钟自身的计数单位，避免经过墙上时间转换。
    return SteadyTime(SteadyTime::duration(steadyTsNs.load(std::memory_order_relaxed)));
  }
};

/// Container for all hot data. Keyed by NodeId / TargetId.
///
/// Values are stored as std::unique_ptr so that references/pointers to
/// NodeHotData / TargetHotData remain valid regardless of ConcurrentHashMap
/// internal reorganizations (folly::ConcurrentHashMap non-SIMD does not
/// guarantee reference stability across rehashes; unique_ptr sidesteps it
/// by keeping the payload on the heap at a fixed address).
///
/// Reads of the atomic fields inside each entry are lock-free. Inserts are
/// internally synchronized by ConcurrentHashMap.
// 管理状态持有这两张只增不删的表，换主重载时沿用已有对象。
struct HotData {
  // 同一节点编号的并发心跳竞争同一个版本计数器。
  folly::ConcurrentHashMap<flat::NodeId, std::unique_ptr<NodeHotData>> nodes;
  // 按目标编号定位用量与活跃时间，目标是否仍在链上由路由快照决定。
  folly::ConcurrentHashMap<flat::TargetId, std::unique_ptr<TargetHotData>> targets;

  /// Get or create a node entry. Safe to call concurrently.
  // 注册或心跳需要更新节点时按编号复用已有条目。
  const NodeHotData &getOrCreateNode(flat::NodeId id) {
    // 已存在时直接借用堆对象，避免每次心跳都分配候选值。
    if (auto it = nodes.find(id); it != nodes.cend()) return *it->second;
    // 未命中后其他协程仍可能抢先插入，条件插入不会覆盖对方的心跳进度。
    auto [it, _] = nodes.try_emplace(id, std::make_unique<NodeHotData>());
    // 无论谁插入成功，都返回表中实际持有的对象。
    return *it->second;
  }

  /// Get or create a target entry. Safe to call concurrently.
  // 为目标上报或链状态更新取得共享的计时条目。
  const TargetHotData &getOrCreateTarget(flat::TargetId id) {
    // 命中时保留此前记录的用量和时间，调用方按需改写。
    if (auto it = targets.find(id); it != targets.cend()) return *it->second;
    // 并发首次上报只保留一个目标对象，未被采用的候选对象自动释放。
    auto [it, _] = targets.try_emplace(id, std::make_unique<TargetHotData>());
    // 使用插入结果中的引用，保证竞争双方更新同一条目。
    return *it->second;
  }

  /// Find a node entry (lock-free). Returns nullptr if not found.
  /// The returned pointer is stable for the lifetime of MgmtdState
  /// because entries are never erased and payloads live on the heap.
  // 查询路由和检查超时时只查节点，不为缺失项补造心跳。
  const NodeHotData *findNode(flat::NodeId id) const {
    // 查找范围限于当前节点编号，热表命中不代表节点仍已注册。
    auto it = nodes.find(id);
    // 缺失时由调用方选择保留原字段或使用默认时间点。
    return it != nodes.cend() ? it->second.get() : nullptr;
  }

  /// Find a target entry (lock-free). Returns nullptr if not found.
  // 按目标编号只读查找，返回值只能在所属管理状态存活期间使用。
  const TargetHotData *findTarget(flat::TargetId id) const {
    // 查找不创建目标，避免扫描本身改变热表内容。
    auto it = targets.find(id);
    // 空指针让响应构造方保留路由中原有的用量。
    return it != targets.cend() ? it->second.get() : nullptr;
  }

  // No erase/clear: HotData is append-only. Combined with unique_ptr values,
  // this guarantees that pointers returned by findNode()/findTarget() remain
  // valid for the lifetime of MgmtdState. See MgmtdLeaseExtender.cc for rationale.
};

}  // namespace hf3fs::mgmtd
