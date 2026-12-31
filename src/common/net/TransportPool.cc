#include "common/net/TransportPool.h"

#include <algorithm>
#include <folly/Random.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/net/IOWorker.h"
#include "common/net/Transport.h"
#include "common/serde/ClientContext.h"
#include "common/utils/Duration.h"

namespace hf3fs::net {
namespace {

// 所有管理器共用接入计数，各分片可并发增减。
std::atomic<uint32_t> incomeCount{};
// 出站计数按池中成员统计，同槽替换不改变总数。
std::atomic<uint32_t> outcomeCount{};

monitor::ValueRecorder incomeCountRecorder("common.net.transports",
                                           monitor::TagSet({{monitor::TagKey::kInstance, "income"}}),
                                           /*resetWhenCollect=*/false);

monitor::ValueRecorder outcomeCountRecorder("common.net.transports",
                                            monitor::TagSet({{monitor::TagKey::kInstance, "outcome"}}),
                                            /*resetWhenCollect=*/false);

monitor::CountRecorder incomeAddCountRecorder("common.net.transport_change",
                                              monitor::TagSet({{monitor::TagKey::kInstance, "income_add"}}));
monitor::CountRecorder incomeRemoveCountRecorder("common.net.transport_change",
                                                 monitor::TagSet({{monitor::TagKey::kInstance, "income_remove"}}));

monitor::CountRecorder outcomeAddCountRecorder("common.net.transport_change",
                                               monitor::TagSet({{monitor::TagKey::kInstance, "outcome_add"}}));
monitor::CountRecorder outcomeRemoveCountRecorder("common.net.transport_change",
                                                  monitor::TagSet({{monitor::TagKey::kInstance, "outcome_remove"}}));

folly::Logger debugLogger("common.net.debug");

// Lower bound of the per-address time slice used by the multi-address acquire.
// 多地址切换尽量给单次获取留出一百毫秒，剩余总预算更短时服从总预算。
constexpr Duration kMinFailoverSlice = 100_ms;
// Limit explicit retryable TCP failures independently of timeout retries.
// TCP 明确报告的可重试失败累计三次即终止，等待超时不占次数。
constexpr uint32_t kMaxTcpConnectFailures = 3;

// Local-only provenance: RDMA also uses kConnectFailed for transient setup
// failures, so the code alone cannot identify exhausted TCP negotiation retries.
// 用本地状态载荷区分 TCP 重试耗尽和 RDMA 自身的暂时建连失败。
struct TcpConnectRetryExhausted {};

// 只有失败码与专用载荷同时匹配，外层才能判定协商重试已耗尽。
bool isTcpConnectRetryExhausted(const Status &error) {
  // 先验证载荷存在，再检查具体类型以免误判普通建连失败。
  return error.code() == RPCCode::kConnectFailed && error.hasPayload() && error.payload<TcpConnectRetryExhausted>();
}

// 将最后一次 TCP 错误转成可被上层识别的终止状态。
Status tcpConnectRetryExhausted(const Status &error) {
  // 保留底层报错文本，使等待者仍能看到最后一次失败原因。
  return Status(RPCCode::kConnectFailed, error.message(), TcpConnectRetryExhausted{});
}

// 按当前候选的协议决定后续轮次是否还应尝试该地址。
bool shouldRetryConnect(Address addr, const Status &error) {
  // 非 RDMA 入口只接受明确列出的暂时错误。
  if (!addr.isRDMA()) {
    // 建连超时、通用超时和可重试的套接字错误均可进入下一轮。
    return error.code() == RPCCode::kConnectTimeout || error.code() == RPCCode::kTimeout ||
           error.code() == RPCCode::kConnectRetryable;
  }
  // RDMA negotiation/setup can fail transiently (e.g. the peer refuses a queued
  // request or a port is temporarily down). kIBDeviceNotFound also covers ports
  // that are temporarily inactive, so it remains retryable. Propagate exhausted
  // TCP negotiation retries without treating RDMA's own kConnectFailed as final.
  // TCP 协商耗尽时常规建连淘汰该别名，预填在 doConnect 中另行保留它。
  if (isTcpConnectRetryExhausted(error)) {
    return false;
  }
  // 对 RDMA 只排除初始化和参数配置类错误。
  switch (error.code()) {
    // 设备管理器未初始化与暂时找不到活动端口需要区别对待。
    case RPCCode::kIBDeviceNotInitialized:
    case RPCCode::kInvalidAddr:
    case StatusCode::kInvalidArg:
    case StatusCode::kInvalidConfig:
      // 继续轮询无法修正当前地址或配置，交由上层处理。
      return false;
    default:
      // 端口暂时不可用等其余错误仍有机会随设备恢复而消失。
      return true;
  }
}

// 判断本机是否具备同时试用不同端口的条件。
bool hasMultipleActiveLocalPorts() {
  // 未初始化时不能据设备列表启动并行建连。
  if (!IBManager::initialized()) {
    return false;
  }
  // 跨设备记住是否已见到第一个可用端口。
  bool found = false;
  // 遍历所有本地设备，同一设备的不同端口也能构成候选。
  for (const auto &device : IBDevice::all()) {
    // 逐端口读取当前属性，避免把设备数量误当成可用路径数。
    for (const auto &[port, info] : device->ports()) {
      // 在属性读锁内复制状态，后续判断不继续持锁。
      auto state = info.attr.rlock()->state;
      // 两种活动状态都计入并行尝试所需的端口数。
      if (state == IBV_PORT_ACTIVE || state == IBV_PORT_ACTIVE_DEFER) {
        // 找到第二个活动端口即可结束扫描。
        if (found) {
          return true;
        }
        // 第一个可用端口只能满足单路尝试。
        found = true;
      }
    }
  }
  // 不足两个时由普通建连路径负责选端口。
  return false;
}

// 巡检先查空闲期限，再决定是否需要向 RDMA 套接字发起存活检查。
auto transportExpiredOrFailed(Transport &tr, Duration expiredTime) -> bool {
  // 零时长跳过空闲淘汰，非零时从创建或最近一次进入 doRead 起算，单独发送不会续期。
  if (tr.expired(expiredTime)) {
    // 已过期的成员直接摘除，无需再投递检查请求。
    return true;
  }
  // 只有 RDMA 需要进一步检查连接状态和队列对。
  if (auto addr = tr.serverAddr(); addr.isRDMA()) {
    // 检查报错才摘除，READY 状态下可能已有空写在途，本轮无需等它完成。
    return tr.check().hasError();
  }
  // 未过期的非 RDMA 连接在此轮保留。
  return false;
}

}  // namespace

// ===== TransportSet (unchanged logic from old TransportPool) =====

// 从组内索引取得共享引用，空槽留给后续建连填充。
TransportPtr TransportSet::acquire(uint32_t idx) {
  // 查询也可能扩容，因此共享池查询须持有出站分片锁。
  ensureSize(idx);
  // 通过槽位直接定位成员表节点，避免遍历同组全部连接。
  auto it = idxToTransport_[idx];
  // 末尾迭代器代表空槽，非空时复制强引用供锁外使用。
  return UNLIKELY(it == transports_.end()) ? nullptr : it->first;
}

// 在同一分片锁内维护连接到槽号和槽号到连接的双向映射。
TransportPtr TransportSet::add(TransportPtr tr, uint32_t idx) {
  // 先让新增的高编号槽也有可写的索引项。
  ensureSize(idx);
  // If the slot is occupied by a different transport, remove the old one from
  // the set and return it, otherwise it would stay in transports_ forever
  // (unreachable from any slot) and leak the connection.
  // 暂存被替换对象的强引用，调用方解锁后才能执行失效回调。
  TransportPtr displaced;
  // 从目标槽查出旧成员，区分重复发布和实际替换。
  auto old = idxToTransport_[idx];
  // 仅当槽内是另一条连接时才摘除原节点。
  if (old != transports_.end() && old->first != tr) {
    // 先保留旧对象，避免删除成员表节点时释放最后一份引用。
    displaced = old->first;
    // 删掉旧成员，避免巡检仍遍历到已无槽位的连接。
    transports_.erase(old);
    // 将刚失效的迭代器替换为空槽标记。
    idxToTransport_[idx] = transports_.end();
  }
  // 以对象为键插入，已有成员则复用原节点。
  auto [it, inserted] = transports_.try_emplace(std::move(tr), idx);
  // 同一对象改换槽位时还要修正原槽的反向引用。
  if (!inserted && it->second != idx) {
    // The transport was already in the set at another slot: clear the stale
    // slot to avoid leaving a dangling iterator behind.
    // 以成员表记录的旧槽号定位旧索引。
    ensureSize(it->second);
    // 仅清除仍指向当前节点的映射，避免擦掉别的成员。
    if (idxToTransport_[it->second] == it) {
      idxToTransport_[it->second] = transports_.end();
    }
    // 更新反查槽号，使后续按对象删除能找到新位置。
    it->second = idx;
  }
  // 新槽指向最终保留的成员节点。
  idxToTransport_[idx] = it;
  // 无替换时返回空，管理器据此区分新增和替换。
  return displaced;
}

// 在当前宽度内优先复用编号最小的空槽或失效槽。
std::optional<uint32_t> TransportSet::findAvailableSlot(uint32_t maxConnections) {
  // 零宽度没有候选槽，也不能对无符号上界减一。
  if (UNLIKELY(maxConnections == 0)) {
    return std::nullopt;
  }
  // 一次扩到最后一个允许的下标，不扫描热缩容后超限的槽。
  ensureSize(maxConnections - 1);
  // 按槽号顺序找首个可填位置，找到即停止。
  for (uint32_t idx = 0; idx < maxConnections; ++idx) {
    auto it = idxToTransport_[idx];
    // 已标记失效但还没收到移除回调的连接也可被替换。
    if (it == transports_.end() || it->first->invalidated()) {
      return idx;
    }
  }
  // 全部槽都有有效成员，调用方可选择复用或放弃新增。
  return std::nullopt;
}

// 按对象移除，防止旧连接的迟到回调误删同槽新连接。
bool TransportSet::remove(TransportPtr tr) {
  // 用传入的共享指针查成员表，无需依赖可能变化的槽号。
  auto it = transports_.find(tr);
  // 已被替换或清理的对象不再计入本次移除。
  if (UNLIKELY(it == transports_.end())) {
    return false;
  }
  // 同步清掉反向索引后才向管理器报告成功。
  erase(it);
  return true;
}

// 清空组内成员并返回数量，保留槽位数组供下次使用。
uint32_t TransportSet::dropAll() {
  uint32_t removed{};
  // 遍历实际成员，空槽不参与扣数。
  for (auto it = transports_.begin(); it != transports_.end();) {
    // 删除当前节点后使用返回的后继继续，不能再递增原迭代器。
    it = erase(it);
    ++removed;
  }
  // 将实际减少的成员数交给分片外层汇总。
  return removed;
}

// 按统一的空闲和存活策略筛除本组连接。
uint32_t TransportSet::checkAll(Duration expiredTime) {
  uint32_t removed{};
  // 每轮只处理一个成员，删除与保留采用不同的推进方式。
  for (auto it = transports_.begin(); it != transports_.end();) {
    // 空闲到期或套接字检查报错都需要释放池引用。
    if (transportExpiredOrFailed(*it->first, expiredTime)) {
      // 清除对应槽位并接续遍历，避免跳过相邻故障成员。
      it = erase(it);
      ++removed;
    } else {
      // 健康成员继续留在原槽，显式前进到下一个节点。
      ++it;
    }
  }
  // 外层只在确实移除成员时刷新缓存版本。
  return removed;
}

// 按需扩展反向索引，不因配置缩小而丢失已有成员的槽号。
void TransportSet::ensureSize(uint32_t idx) {
  auto size = idxToTransport_.size();
  // 常用槽已在索引范围内时无需重新分配。
  if (LIKELY(idx < size)) {
    return;
  }
  // 槽号从零开始，容量必须严格大于目标下标。
  while (size <= idx) {
    // 从默认的非零容量成倍扩展，减少连续补槽时的分配次数。
    size *= 2;
  }
  // 新槽统一标为空，已有槽继续指向原成员表节点。
  idxToTransport_.resize(size, transports_.end());
}

// 先解除槽位引用再销毁节点，避免索引留下悬空迭代器。
TransportSet::TransportMap::iterator TransportSet::erase(TransportMap::iterator it) {
  // 按成员记录的槽号准备反向索引。
  ensureSize(it->second);
  // 若槽已改指其他节点则保留新映射。
  if (idxToTransport_[it->second] == it) {
    // 把仍归该成员占用的槽交还给下一轮选槽。
    idxToTransport_[it->second] = transports_.end();
  }
  // 释放成员表的强引用并把后继传给清理循环。
  return transports_.erase(it);
}

// ===== ConnectionManager =====

// 析构时连同接入连接一起清池，等待异步任务由 IOWorker 提前完成。
ConnectionManager::~ConnectionManager() { dropConnections(true, true); }

// 工作线程停事件循环前先终止建连等待，直到已登记的任务全部退出。
void ConnectionManager::stopAndJoin() {
  // Step 1: signal stop and wake all waiters.
  // 发布停止标志，让新登记者和正在重试的循环看到停机请求。
  stopped_.store(true, std::memory_order_release);
  // 逐片加锁扫描，与同片获取请求的二次停机检查和任务预留互斥。
  stateShards_.iterate([&](ConnStateMap &map) {
    // 逐组处理等待集合，尚在执行的握手仍由各自任务收尾。
    for (auto &[addr, state] : map) {
      // 每个等待者可能正被独立超时任务完成。
      for (auto &waiter : state.waiters) {
        bool expected = false;
        // 只有抢到完成权的停机路径才能写错误并通知。
        if (waiter->fulfilled.compare_exchange_strong(expected, true)) {
          // 以建连失败向调用方区分停机和等待超时。
          waiter->error = Status(RPCCode::kConnectFailed, "ConnectionManager stopping");
          // 写完状态再唤醒，恢复的协程才能读取完整结果。
          waiter->baton.post();
        }
      }
      // 释放集合持有的引用，超时任务仍可凭自己的引用退出。
      state.waiters.clear();
    }
  });

  // Step 2: wait for all in-flight async tasks to complete.
  // 放开所有状态锁后再等计数归零，允许建连和超时任务回到分片收尾。
  while (pendingTasks_.load(std::memory_order_acquire) > 0) {
    // 短暂让出当前线程，周期性检查任务守卫是否已全部扣数。
    std::this_thread::sleep_for(10ms);
  }
}

// 接管服务端接收的连接，事件注册失败时由工作线程撤销。
void ConnectionManager::addIncome(TransportPtr tr) {
  // 接入端点为空，用对象地址区分同一协议的不同会话。
  auto *ptr = reinterpret_cast<void *>(tr.get());
  // 在共享指针移入池前保存描述符供调试。
  auto fd = tr->fd();
  // 加锁范围与按对象移除一致，确保同一对象只登记一次。
  incomeShards_.withLock(
      [&](IncomeMap &map) {
        // 插入成功才转移引用并累计接入数量。
        if (auto [it, succeed] = map.try_emplace(ptr, std::move(tr)); succeed) {
          if (logDebugInfo_) {
            FB_LOGF(debugLogger, DBG3, "ConnectionManager accept add fd={}", fd);
          }
          // 更新当前存量并记录一次新增事件。
          incomeCountRecorder.set(++incomeCount);
          incomeAddCountRecorder.addSample(1);
        }
      },
      ptr);
}

// 固定槽发布入口不传 RDMA 运行状态，内部握手路径另用带运行状态的重载。
TransportPtr ConnectionManager::addOutcome(TransportPtr tr, uint32_t idx) {
  // 将指定下标交给统一的发布仲裁逻辑。
  return addOutcome(std::move(tr), idx, nullptr);
}

// 在出站分片锁内决定最终成员，释放锁后再关闭落选连接。
TransportPtr ConnectionManager::addOutcome(TransportPtr tr, std::optional<uint32_t> slot, IBSocketRuntime *runtime) {
  // 按完整端点归组，同一组可经不同协商地址建连。
  auto addr = tr->endpoint();
  XLOGF_IF(DFATAL, addr.empty(), "addOutcome called with invalid address");
  // 保留已被新连接替换的旧成员。
  TransportPtr displaced;
  // 收集因缩容、竞态或状态变化未能入池的新连接。
  TransportPtr redundant;
  // 返回值指向获胜的池成员，发布失败时为空。
  TransportPtr published;
  // 用组键锁住查槽、复查和插入，避免预填与故障修复同时占用同一槽。
  outcomeShards_.withLock(
      [&](OutcomeMap &map) {
        // 建连期间宽度可能热更新，在发布点重新读取并保底一个槽。
        auto maxConnections = std::max(config_.max_connections(), 1u);
        // 拒绝超限槽，带运行状态的 RDMA 连接还须确认未停机、未失效且仍就绪。
        if ((slot && *slot >= maxConnections) ||
            (runtime && (stopped_.load(std::memory_order_acquire) || tr->invalidated() || !tr->ibSocket()->ready()))) {
          // 将拒绝的对象移到锁外处理，避免失效回调重入当前分片。
          redundant = std::move(tr);
          return;
        }
        // 通过检查后才按需创建该组的成员集合。
        auto &set = map[addr];
        // 并行候选没有固定发布位置，按完成时的实际空位分配。
        if (!slot) {
          // 在同一临界区寻找可填槽，其他发布者不能在此期间插入。
          slot = set.findAvailableSlot(maxConnections);
          // 已无空位时放弃这条并行结果，不挤掉有效成员。
          if (!slot) {
            redundant = std::move(tr);
            return;
          }
        }
        // 固定本次发布用的槽号，后续网卡映射与成员索引必须一致。
        auto idx = *slot;
        // Prefill and a failover-triggered connect loop may race for the same
        // empty slot. Keep whichever valid connection was published first so
        // a waiter is never handed a transport that another publisher displaces.
        // 建连期间已有其他任务占槽时，以先发布且未失效的连接为准。
        if (auto existing = set.acquire(idx); existing && !existing->invalidated()) {
          // 把已在使用的连接交给等待者，避免返回即将关闭的新对象。
          published = std::move(existing);
          // 新连接落选，留待解锁后按管理操作关闭。
          redundant = std::move(tr);
          return;
        }
        // 只有传入 RDMA 运行状态的发布才登记网卡路径。
        if (runtime) {
          // 若关闭或轮询错误已抢先改变延迟归因状态，则不能再发布。
          if (!tr->enablePathFailureAttribution()) {
            redundant = std::move(tr);
            return;
          }
          // 以握手实际选中的远端网卡为准，而非推测的候选设备。
          auto nic = tr->ibSocket()->remoteNicId();
          // 记下槽与网卡的对应关系，后续修复可优先恢复原路径。
          runtime->setSlotNic(addr, idx, nic);
          // 成功发布解除该组对应远端网卡的路径抑制。
          runtime->markPathSuccess(addr, nic);
        }
        // 同步更新双向索引，取出仍占槽的失效旧对象。
        displaced = set.add(std::move(tr), idx);
        // 从最终槽位复制强引用给锁外的调用方。
        published = set.acquire(idx);
        // 替换只各记一次移除和新增，存量保持不变。
        if (displaced) {
          // Replaced an existing transport in the same slot: net count unchanged.
          outcomeRemoveCountRecorder.addSample(1);
        } else {
          // 填入空槽才增加出站存量。
          ++outcomeCount;
        }
        outcomeCountRecorder.set(outcomeCount);
        outcomeAddCountRecorder.addSample(1);
      },
      addr);
  // 出站锁已释放，失效回调现在可以重新进入 remove。
  if (redundant) {
    XLOGF(DBG, "ConnectionManager: {} has no slot for transport {}", addr, redundant->describe());
    // 管理性关闭不把发布竞争失败归咎于远端路径。
    redundant->invalidate(/*logError=*/false);
  }
  // 旧成员已标记失效，重复调用 invalidate 不会覆盖首次关闭原因。
  if (displaced) {
    // Close the displaced transport instead of leaking it. NOTE: invalidate()
    // calls back into ConnectionManager::remove(), so it must be done outside
    // of the shard lock to avoid a deadlock.
    XLOGF(WARNING, "ConnectionManager: transport to {} displaced from slot {}, invalidating it", addr, *slot);
    // 按旧对象身份失效，不会摘掉刚发布的新成员。
    displaced->invalidate(/*logError=*/false);
  }
  // 交付胜出的连接，空值让调用方决定重选槽或结束预填。
  return published;
}

// 按对象撤销池成员身份，允许事件注册回滚和失效清理重复到达。
void ConnectionManager::remove(TransportPtr tr) {
  // 端点来自连接创建时保存的组键，不随本次失败地址改变。
  auto addr = tr->endpoint();
  // 接入对象没有目标地址组，走按指针索引的分片。
  if (addr.empty()) {
    // 复用接入登记时的对象地址定位同一张表。
    auto *ptr = reinterpret_cast<void *>(tr.get());
    auto fd = tr->fd();
    // 同一对象的登记和摘除在该分片内串行。
    incomeShards_.withLock(
        [&](IncomeMap &map) {
          auto it = map.find(ptr);
          // 已清池或重复移除时无需再释放引用或扣数。
          if (it == map.end()) {
            return;
          }
          // 只释放接入池的引用，外部读写任务可继续持有对象。
          map.erase(it);
          if (logDebugInfo_) {
            FB_LOGF(debugLogger, DBG3, "ConnectionManager accept remove fd={}", fd);
          }
          // 仅为确实存在的成员扣减接入存量。
          incomeCountRecorder.set(--incomeCount);
          incomeRemoveCountRecorder.addSample(1);
        },
        ptr);
  } else {
    // 出站按完整组加锁，避免与同槽替换并发修改双向索引。
    outcomeShards_.withLock(
        [&](OutcomeMap &map) {
          auto it = map.find(addr);
          // 组键已被删除时忽略迟到的移除回调。
          if (it == map.end()) {
            return;
          }
          auto &set = it->second;
          // 按连接对象查找，旧连接关闭不能误删替代者。
          bool succ = set.remove(std::move(tr));
          // 只有真实成员离池才需要更新版本和存量。
          if (succ) {
            // 发布新版本，让各线程下次查询丢弃旧弱引用。
            poolVersion_.fetch_add(1, std::memory_order_release);
            // 从出站存量扣除这一个已摘除的对象。
            outcomeCountRecorder.set(--outcomeCount);
            outcomeRemoveCountRecorder.addSample(1);
          }
        },
        addr);
  }
}

// 批量释放管理器持有的池引用，不在这里逐个调用失效回调。
void ConnectionManager::dropConnections(bool dropAll /* = true */, bool dropIncome /* = false */) {
  // 总开关关闭时跳过两类连接池，即使单独指定了清理接入池。
  if (dropAll) {
    // 跨分片累计实际移除的出站成员数。
    uint32_t removeOutcome{};
    // 每次只锁一个分片，已扫过的分片仍可能接收新发布。
    outcomeShards_.iterate([&](OutcomeMap &map) {
      uint32_t removed{};
      // 清表前遍历分片内各组，按连接数而非组数统计。
      for (auto &pair : map) {
        // 只计算成员表中的对象，未填充的槽不计入。
        removed += pair.second.transports().size();
      }
      // 连同组索引一起释放，外部强引用仍可让对象存活。
      map.clear();
      // 空分片没有旧成员需要让线程缓存遗忘。
      if (removed != 0) {
        // 在分片解锁前发布移除版本，使后续查找重新核对成员身份。
        poolVersion_.fetch_add(1, std::memory_order_release);
        removeOutcome += removed;
      }
    });
    // 汇总所有分片的存量变化和移除次数。
    outcomeCountRecorder.set(outcomeCount -= removeOutcome);
    outcomeRemoveCountRecorder.addSample(removeOutcome);
    // 工作线程停机时会指定同时清理接入连接。
    if (dropIncome) {
      uint32_t removeIncome{};
      // 接入表独立加锁，出站清理不持有接入分片锁。
      incomeShards_.iterate([&](IncomeMap &map) {
        // 接入表每个键只对应一个对象，可直接按表大小扣数。
        removeIncome += map.size();
        // 释放分片内全部接入强引用。
        map.clear();
      });
      // 按各片实际清除的总数更新接入存量。
      incomeCountRecorder.set(incomeCount -= removeIncome);
      incomeRemoveCountRecorder.addSample(removeIncome);
    }
  }
}

// 单地址删除按接入协议或出站组成员关系决定影响范围。
void ConnectionManager::dropConnections(Address addr) {
  // 接入连接的服务地址只保留协议类型，地址和端口均为零。
  if (addr.ipAndPort() == 0) {
    uint32_t removed{};
    // 接入表按对象分片，按协议删除必须扫描所有分片。
    incomeShards_.iterate([&](IncomeMap &map) {
      // 删除时取后继，保留时递增，保证每个对象只检查一次。
      for (auto it = map.begin(); it != map.end();) {
        // 完整地址相等才删除，因此不会跨协议清空接入池。
        if (auto &tr = *it->second; tr.serverAddr() == addr) {
          ++removed;
          // 释放匹配对象的池引用并继续检查下一项。
          it = map.erase(it);
        } else {
          // 跳过协议不匹配的接入连接。
          ++it;
        }
      }
    });
    // 接入计数只扣除本次协议匹配的对象。
    incomeCountRecorder.set(incomeCount -= removed);
    incomeRemoveCountRecorder.addSample(removed);
  } else {
    uint32_t removed{};
    // 单个地址可能属于多个端点组，无法直接用它定位唯一分片。
    outcomeShards_.iterate([&](OutcomeMap &map) {
      uint32_t shardRemoved{};
      // 逐组检查成员关系，重叠的地址组都可能命中。
      for (auto &[endpoint, set] : map) {
        // 只要包含指定地址就清空整组，包括经其他别名建立的连接。
        if (endpoint.contains(addr)) {
          // 保留组键和槽数组，累计本组实际释放的连接数。
          shardRemoved += set.dropAll();
        }
      }
      // 仅有成员变化的分片需要使缓存失效。
      if (shardRemoved != 0) {
        // 先更新版本再解锁，防止后续查询继续信任已摘除的有效对象。
        poolVersion_.fetch_add(1, std::memory_order_release);
        removed += shardRemoved;
      }
    });
    // 各组清理完成后统一扣减出站存量。
    outcomeCountRecorder.set(outcomeCount -= removed);
    outcomeRemoveCountRecorder.addSample(removed);
  }
}

// 已知完整端点时只清一个组，保留共享部分地址的其他组。
void ConnectionManager::dropConnections(const AddressList &endpoint) {
  // 按规范化组键锁住对应出站分片。
  outcomeShards_.withLock(
      [&](OutcomeMap &map) {
        auto it = map.find(endpoint);
        // 组不存在时直接结束，不为清理创建空集合。
        if (it == map.end()) {
          return;
        }
        // 清除全部槽位引用并取得准确的成员减少量。
        auto removed = it->second.dropAll();
        // 重复清空同一组不会额外刷新版本或扣数。
        if (removed != 0) {
          // 通知所有线程旧缓存可能包含已离池的成员。
          poolVersion_.fetch_add(1, std::memory_order_release);
          // 更新出站存量和本次整组移除的事件数。
          outcomeCountRecorder.set(outcomeCount -= removed);
          outcomeRemoveCountRecorder.addSample(removed);
        }
      },
      endpoint);
}

// 按单地址巡检时，接入连接和出站组采用不同的筛选条件。
void ConnectionManager::checkConnections(Address addr, Duration expiredTime) {
  uint32_t removed{};
  // 零地址触发全接入池巡检，此处不再按协议过滤。
  if (addr.ipAndPort() == 0) {
    // 分片锁防止巡检期间同一接入表被注册或移除路径修改。
    incomeShards_.iterate([&](IncomeMap &map) {
      // 遍历分片内所有接入对象，逐个决定是否继续保留。
      for (auto it = map.begin(); it != map.end();) {
        // 传入零时长只关闭空闲淘汰，仍会检查 RDMA 套接字。
        if (transportExpiredOrFailed(*it->second, expiredTime)) {
          ++removed;
          // 当前对象已过期或检查失败，从返回的下一个成员继续。
          it = map.erase(it);
        } else {
          // 保留检查通过的连接并推进迭代器。
          ++it;
        }
      }
    });
    // 将跨分片清理总量从接入计数扣除。
    incomeCountRecorder.set(incomeCount -= removed);
    incomeRemoveCountRecorder.addSample(removed);
  } else {
    // 出站组可能重叠，按单地址检查需要遍历每个出站分片。
    outcomeShards_.iterate([&](OutcomeMap &map) {
      uint32_t shardRemoved{};
      // 同一服务地址可命中多个不同的组键。
      for (auto &[endpoint, set] : map) {
        // 地址只用于筛选组，命中后连经其他地址建立的成员也要检查。
        if (endpoint.contains(addr)) {
          // 保留组内健康成员，返回值只统计本次淘汰数量。
          shardRemoved += set.checkAll(expiredTime);
        }
      }
      // 没有成员被淘汰时继续沿用线程缓存。
      if (shardRemoved != 0) {
        // 本分片发生摘除时发布新版本，并汇入全局移除数。
        poolVersion_.fetch_add(1, std::memory_order_release);
        removed += shardRemoved;
      }
    });
    // 按实际淘汰数量修正出站存量。
    outcomeCountRecorder.set(outcomeCount -= removed);
    outcomeRemoveCountRecorder.addSample(removed);
  }
}

// 请求超时且已知完整端点时，仅复查该组，避免扩大故障影响。
void ConnectionManager::checkConnections(const AddressList &endpoint, Duration expiredTime) {
  // 锁住目标组所在分片，使检查和释放成员在同一临界区完成。
  outcomeShards_.withLock(
      [&](OutcomeMap &map) {
        auto it = map.find(endpoint);
        // 巡检前整组已不存在，无需重建索引。
        if (it == map.end()) {
          return;
        }
        // 超时路径可传零跳过空闲判断，仍检查各条 RDMA 连接。
        auto removed = it->second.checkAll(expiredTime);
        // 只有成员被摘除才要求各线程重新查询共享池。
        if (removed != 0) {
          // 先发布版本变化，再更新该批淘汰数量。
          poolVersion_.fetch_add(1, std::memory_order_release);
          outcomeCountRecorder.set(outcomeCount -= removed);
          outcomeRemoveCountRecorder.addSample(removed);
        }
      },
      endpoint);
}

// 为 ConnectionProbe 采集候选，探测器随后会过滤掉 TCP。
std::vector<ConnectionManager::OutcomeTransportRef> ConnectionManager::snapshotOutcomeTransports() {
  // 结果只保存弱引用，排队等待探测不会阻碍空闲回收。
  std::vector<OutcomeTransportRef> snapshot;
  // 逐片持锁复制，整个结果并非同一时刻的全池视图。
  outcomeShards_.iterate([&](OutcomeMap &map) {
    // 每个组都参与快照，不只采集最近发送过请求的组。
    for (auto &[addr, set] : map) {
      // 遍历实际成员表，包含平时很少被选中的备用连接。
      for (auto &[transport, idx] : set.transports()) {
        // 已失效但尚未完成移除的对象不应进入探测队列。
        if (!transport->invalidated()) {
          // 保存实际协商地址和对象身份，后续不能拿同组其他连接代测。
          snapshot.push_back({transport->serverAddr(), transport});
        }
      }
    }
  });
  // 释放分片锁后，探测器按并发上限发送回声请求。
  return snapshot;
}

// 在探测前后确认原连接仍有效且尚未离池。
TransportPtr ConnectionManager::acquireOutcomeTransport(const OutcomeTransportRef &ref) {
  // 尝试延长原对象寿命，弱引用过期时不会触发重连。
  auto transport = ref.transport.lock();
  // 排除已销毁、已失效或服务地址与快照不符的对象。
  if (!transport || transport->invalidated() || transport->serverAddr() != ref.addr) {
    return nullptr;
  }
  // 锁住原组再确认成员身份，单凭强引用无法判断是否已被管理性摘除。
  return outcomeShards_.withLock(
      [&](OutcomeMap &map) -> TransportPtr {
        auto it = map.find(transport->endpoint());
        // 获取锁期间可能已清组或发生失效，必须再次核对。
        if (it == map.end() || transport->invalidated()) {
          return nullptr;
        }
        // 只交回仍在成员表的同一对象，槽位被复用也不会误认。
        return it->second.transports().contains(transport) ? transport : nullptr;
      },
      transport->endpoint());
}

// ===== Address health (multi-address failover) =====

// 按具体服务地址更新失败记录，供多地址排序和修复限流读取。
void ConnectionManager::markAddressFailure(Address addr) {
  // 零地址没有可供客户端重试的协商入口。
  if (UNLIKELY(addr.ipAndPort() == 0)) {
    return;
  }
  // 对同一地址的失败累加和成功清除在健康分片内互斥。
  healthShards_.withLock(
      [&](HealthMap &map) {
        // 首次失败按需创建记录，不改变同组其他别名的状态。
        auto &health = map[addr];
        // 累计自上次成功以来的失败次数。
        ++health.consecutiveFailures;
        // 最近一次失败重新确定冷却起点。
        health.lastFailure = RelativeTime::now();
      },
      addr);
}

// 成功后清除该协议地址的计数和时间戳。
void ConnectionManager::markAddressSuccess(Address addr) {
  // 用与失败写入相同的分片锁删除整条记录。
  healthShards_.withLock([&](HealthMap &map) { map.erase(addr); }, addr);
}

// 判断当前地址是否应后移，已有连接的网卡健康另行检查。
bool ConnectionManager::addressSuppressed(Address addr) {
  // 读取当前配置，热更新也会影响已有记录的冷却终点。
  auto cooldown = config_.failover_cooldown();
  // 在健康分片锁内读取成对的次数和时间戳。
  auto suppressed = healthShards_.withLock(
      [&](HealthMap &map) {
        auto it = map.find(addr);
        // 本地址没有失败记录时，仍可能受对应 TCP 地址影响。
        if (it == map.end()) {
          return false;
        }
        // 冷却到期即可再次优先尝试，无需先删除历史。
        return it->second.consecutiveFailures > 0 && RelativeTime::now() < it->second.lastFailure + cooldown;
      },
      addr);
  // An RDMA negotiation shares its TCP reachability. The TCP attempt can finish
  // after a short RDMA waiter has left, so consult its recorded failure directly
  // rather than attributing the caller's slice timeout to the RDMA address.
  // 释放本地址锁后才递归查 TCP，避免两种地址散列到同一把锁时重入。
  return suppressed || (addr.isRDMA() && addressSuppressed(addr.tcp()));
}

// ===== Connection acquisition =====

// 用随机起点环扫全部可见槽，供允许使用可疑路径的调用方兜底。
TransportPtr ConnectionManager::tryGetReadyFromPool(const AddressList &addr) {
  // 至少扫描一个槽，同时避免随机下标对零取余。
  auto maxConnections = std::max(config_.max_connections(), 1u);
  // 分散不同请求的首选槽，避免总是命中零号连接。
  auto start = folly::Random::rand32() % maxConnections;
  // 连续绕回至多一圈，空槽不会阻止使用后续成员。
  for (uint32_t k = 0; k < maxConnections; ++k) {
    // 按当前宽度回绕下标，命中首个未失效对象即返回。
    if (auto transport = tryGetReadyFromPool(addr, (start + k) % maxConnections)) {
      return transport;
    }
  }
  // 没有可复用的成员，是否发起建连由上层决定。
  return nullptr;
}

// 获取时优先选未被远端网卡冷却策略降级的连接。
TransportPtr ConnectionManager::tryGetReadyHealthy(const AddressList &addr, IOWorker &ioWorker) {
  // 以本次读取的有效宽度限定搜索范围。
  auto maxConnections = std::max(config_.max_connections(), 1u);
  // 健康连接之间也随机分担首选流量。
  auto start = folly::Random::rand32() % maxConnections;
  // 即使某槽的路径可疑也要继续检查备用槽。
  for (uint32_t k = 0; k < maxConnections; ++k) {
    // 先按成员身份和失效标志筛出可用对象。
    auto transport = tryGetReadyFromPool(addr, (start + k) % maxConnections);
    // 由工作线程按端点与远端网卡判断路径，普通 TCP 不受此筛选影响。
    if (transport && !ioWorker.transportPathSuspect(*transport)) {
      return transport;
    }
  }
  // 健康路径未命中不代表池中没有仍能发送的连接。
  return nullptr;
}

// 查询单个槽，先验证线程缓存，再到共享池补充弱引用。
TransportPtr ConnectionManager::tryGetReadyFromPool(const AddressList &addr, uint32_t idx) {
  // 1. Thread-local cache (fast path, no lock).
  // 只修改当前线程的缓存表，无需与其他线程共用表锁。
  auto &cache = *tlsCache_;
  // 配对读取移除路径发布的版本，识别仍被外部持有的离池对象。
  auto version = poolVersion_.load(std::memory_order_acquire);
  // 全池任一分片移除成员都可能使本线程的缓存过期。
  if (cache.version != version) {
    // 版本未记录具体槽位，因此一次清掉全部旧映射。
    cache.transports.clear();
    // 记录已处理的版本，让后续同版本查询继续走缓存。
    cache.version = version;
  }
  // 组键加槽号定位独立缓存项，首次查询得到空弱引用。
  auto &cached = cache.transports[TransportCacheKey{addr, idx}];
  // 提升为强引用后才能在本次调用中安全访问对象。
  auto transport = cached.lock();
  // 对象存活仍可能已失效，只有两项检查都通过才直接复用。
  if (LIKELY(transport != nullptr && !transport->invalidated())) {
    return transport;
  }

  // 2. Shared pool lookup (under shard lock).
  // 缓存未命中时和发布、清理共用出站分片锁。
  return outcomeShards_.withLock(
      [&](OutcomeMap &map) -> TransportPtr {
        auto it = map.find(addr);
        // 没有该组就返回空，不为查询新增池成员。
        if (it == map.end()) {
          return nullptr;
        }
        auto &set = it->second;
        // 从组内反向索引取指定槽，锁也覆盖可能发生的索引扩容。
        auto transport = set.acquire(idx);
        // 发布后到移除前可能已标为失效，不能将其写回缓存。
        if (LIKELY(transport != nullptr && !transport->invalidated())) {
          // 缓存只留弱引用，调用方取得本次使用的强引用。
          cached = transport;
          return transport;
        }
        // 槽为空或对象无效时让外层继续扫描。
        return nullptr;
      },
      addr);
}

// 给本轮建连选择目标槽，此时尚未占用该位置。
uint32_t ConnectionManager::pickOutcomeSlot(const AddressList &addr) {
  // 每轮重新读取配置，保证可选范围至少有一个位置。
  auto maxConnections = std::max(config_.max_connections(), 1u);
  // 在出站分片锁下检查组内空位，返回后仍需应对并发发布。
  return outcomeShards_.withLock(
      [&](OutcomeMap &map) -> uint32_t {
        auto it = map.find(addr);
        // 首次建组直接从零号槽开始。
        if (it == map.end()) {
          return 0;
        }
        // Prefer filling an empty/invalidated slot; if all slots hold valid
        // transports, pick a random one and doConnect will reuse it.
        // 有空位优先补齐，满池时让 doConnect 从随机槽复用已有对象。
        return it->second.findAvailableSlot(maxConnections).value_or(folly::Random::rand32() % maxConnections);
      },
      addr);
}

// 在启动修复前检查是否有位置容纳新路径。
bool ConnectionManager::hasAvailableSlot(const AddressList &addr) {
  // 按当前配置宽度检查，缩容范围外的空槽不算可用。
  auto maxConnections = std::max(config_.max_connections(), 1u);
  // 用与插入相同的组锁读取槽索引和失效标志。
  return outcomeShards_.withLock(
      [&](OutcomeMap &map) {
        auto it = map.find(addr);
        // 新组尚无成员，可直接启动首次建连。
        if (it == map.end()) {
          return true;
        }
        // 失效对象即使尚未摘除也能为修复提供位置。
        return it->second.findAvailableSlot(maxConnections).has_value();
      },
      addr);
}

// 不登记等待者的调用方在状态锁内竞争唯一的后台启动权。
void ConnectionManager::startConnectIfIdle(const AddressList &addr, IOWorker &ioWorker, bool respectCooldown) {
  // 将停机检查、建连占位和任务计数合并在一个状态临界区。
  bool shouldStartConnect = stateShards_.withLock(
      [&](ConnStateMap &map) {
        // 已开始停机时拒绝新增后台任务。
        if (stopped_.load(std::memory_order_acquire)) {
          return false;
        }
        auto it = map.find(addr);
        // 组内已有循环负责建连时不再向执行器重复投递。
        if (it != map.end() && it->second.state != ConnState::kIdle) {
          return false;
        }
        // 仅要求遵守冷却的 RDMA 请求在状态锁内进一步查询重试分片。
        if (respectCooldown && addr.front().isRDMA() &&
            rdmaConnectRetries_.withLock(
                [&](RDMAConnectRetryMap &retries) {
                  // 以整个端点为键检查后台失败，区别于单个协商地址的降级。
                  auto retry = retries.find(addr);
                  // 有后台失败时间且冷却未满才阻止本次启动。
                  return retry != retries.end() && retry->second.backgroundFailureAt &&
                         RelativeTime::now() - *retry->second.backgroundFailureAt < config_.failover_cooldown();
                },
                addr)) {
          // 保持原状态，让冷却结束后的调用重新竞争启动权。
          return false;
        }
        // 解锁前先声明该组已有负责建连的循环。
        map[addr].state = ConnState::kConnecting;
        // 在停机扫描能进入本片前预留任务计数，覆盖尚未调度的窗口。
        pendingTasks_.fetch_add(1, std::memory_order_acq_rel);
        return true;
      },
      addr);
  // 只有抢到启动权的线程才在状态锁外提交任务。
  if (shouldStartConnect) {
    // 后台标志允许即使无人等待也进行首轮尝试。
    connectLoop(addr, ioWorker, /*background=*/true).scheduleOn(&ioWorker.connExecutor_).start();
  }
}

// 连接清理或可疑路径兜底后，按空位和健康状态决定是否修复。
void ConnectionManager::repairPathInBackground(const AddressList &addr, IOWorker &ioWorker) {
  // TCP 没有此处按远端网卡修复的流程。
  if (!addr.front().isRDMA()) {
    return;
  }
  // Only worth a connect attempt if there is a free slot to put a healthy-path
  // connection in. Check both alias and endpoint cooldowns before starting a repair.
  // 先确认存在空槽，避免满池时重复建连又立即丢弃。
  if (hasAvailableSlot(addr) &&
      // 至少一个别名及其协商入口已脱离冷却才值得尝试。
      std::any_of(addr.begin(), addr.end(), [&](Address candidate) { return !addressSuppressed(candidate); })) {
    // 再检查整组后台失败时间并与已有循环去重。
    startConnectIfIdle(addr, ioWorker, /*respectCooldown=*/true);
  }
}

// 为异步发送和可选缓存读取提供不挂起的连接查询。
TransportPtr ConnectionManager::getReady(AddressList addr, IOWorker &ioWorker, bool respectCooldown) {
  // 首选健康路径，已有可用连接时无需等待后台动作。
  auto transport = tryGetReadyHealthy(addr, ioWorker);
  // 命中即交给调用方发送，冷却选项只限制未命中后的建连。
  if (transport) {
    return transport;
  }
  // Fall back to a path-suspect (but valid) transport rather than queueing the send,
  // and try to build a healthy-path replacement in the background.
  // 放宽网卡筛选再找一次，仍然排除失效对象。
  transport = tryGetReadyFromPool(addr);
  // 路径受抑制时，现有连接仍可能传输数据。
  if (transport) {
    // 尝试在空槽修复路径，本次发送不等修复完成。
    repairPathInBackground(addr, ioWorker);
    // 返回当前可用连接，后续请求可优先选修复后的路径。
    return transport;
  }

  // 未命中且正在停机时不再派发后台连接任务。
  if (stopped_.load(std::memory_order_acquire)) {
    return nullptr;
  }

  // 要求遵守冷却且所有地址都受抑制时直接返回空。
  if (respectCooldown && std::all_of(addr.begin(), addr.end(), [&](Address a) { return addressSuppressed(a); })) {
    return nullptr;
  }

  // No ready transport. Trigger a background connect (fire-and-forget).
  // The sendAsync caller will get nullptr and retry later.
  // 只尝试启动共享循环，不为本次非阻塞查询注册等待者。
  startConnectIfIdle(addr, ioWorker, respectCooldown);
  // sendAsync 把写列表交给 retryAsync 筛出仍有等待者的请求，目录缓存读取则可直接旁路。
  return nullptr;
}

// 单地址获取沿用端点状态机，允许外层指定是否首次失败就换地址。
CoTryTask<TransportPtr> ConnectionManager::acquire(Address addr, IOWorker &ioWorker, Duration timeout, bool failFast) {
  // 将单地址转成单成员组，保留调用方给出的等待时长和失败策略。
  return acquireEndpoint(addr, ioWorker, timeout, failFast);
}

// 对一个池键完成快速复用、并发登记、独立超时和结果交付。
CoTryTask<TransportPtr> ConnectionManager::acquireEndpoint(AddressList addr,
                                                           IOWorker &ioWorker,
                                                           Duration timeout,
                                                           bool failFast) {
  // Check if stopped.
  // 进入此处时若已停机，连现成连接也不再查找。
  if (UNLIKELY(stopped_.load(std::memory_order_acquire))) {
    // 用建连失败通知 RPC 层本次获取无法继续。
    co_return makeError(Status(RPCCode::kConnectFailed, "ConnectionManager is stopping"));
  }

  // Fast path: already have a ready connection on a healthy path.
  // 先扫描健康槽，命中时省去等待条目和超时任务。
  auto transport = tryGetReadyHealthy(addr, ioWorker);
  // 连接已可复用，直接把强引用交给请求协程。
  if (transport) {
    co_return transport;
  }

  // A multi-address acquire must try sibling addresses before falling back to a
  // valid transport on a suspect path. If every slot is already occupied, a new
  // connect attempt would only rediscover and return that same suspect transport.
  // 快速失败模式下若已满且仍有有效成员，新建连只能复用现有槽。
  if (failFast && !hasAvailableSlot(addr) && tryGetReadyFromPool(addr)) {
    // 多次查池之间可能发生发布或冷却到期，报错前再试健康路径。
    if (auto ready = tryGetReadyHealthy(addr, ioWorker)) {
      co_return ready;
    }
    // 仅剩可疑路径时让外层先试同一服务器的其他地址。
    co_return makeError(Status(RPCCode::kConnectFailed, "only path-suspect transports are available"));
  }

  // Path-suspect fallback (single-address endpoints): a valid pooled transport on a
  // suppressed path is returned immediately instead of blocking the caller until a
  // healthy-path connection is established (which may take up to the full timeout if
  // reconnects keep failing while the pooled transport still works). A healthy-path
  // replacement is built in the background instead; the next acquire picks it up.
  // Multi-address acquires (failFast) skip this: they prefer trying a sibling address
  // on a healthy path first, and their per-address time slice is bounded.
  // 不要求快速失败的单地址或纯 RDMA 组可以立即降级复用。
  if (!failFast) {
    // 放宽路径限制但仍要求对象尚未失效。
    if (auto suspect = tryGetReadyFromPool(addr)) {
      // 让后台寻找可补的空位，当前获取不承担修复延迟。
      repairPathInBackground(addr, ioWorker);
      // 本次请求继续使用仍然有效的连接。
      co_return suspect;
    }
  }

  // Slow path: need to wait for a connection.
  // 未找到符合本次选路条件的连接，才为调用方分配独立的等待条目。
  auto entry = std::make_shared<WaiterEntry>();
  // 保存本次策略，供失败广播筛选需要立即换地址的请求。
  entry->failFast = failFast;
  // 从登记前开始计时，执行器排队耗时也会消耗等待预算。
  entry->deadline = RelativeTime::now() + timeout;
  // 只有使组从空闲转入建连的调用方负责投递循环。
  bool shouldStartConnect = false;
  // 把修复意图带到锁外，避免启动修复时重入同一状态锁。
  bool shouldRepairPath = false;

  // 与发布后的唤醒共用状态分片锁，使复查和入队之间不会漏掉通知。
  bool running = stateShards_.withLock(
      [&](ConnStateMap &map) {
        // 首次查池期间停机扫描可能已完成，此时不能追加等待者。
        if (stopped_.load(std::memory_order_acquire)) {
          return false;
        }
        // Publication adds the transport to the pool before taking this lock
        // to wake waiters. Recheck here so we cannot miss the first READY while
        // the connect loop is still waiting for another candidate.
        // 发布方先放开出站锁再取状态锁，此处持状态锁复查池，若仍未命中就能赶在广播前入队。
        transport = tryGetReadyHealthy(addr, ioWorker);
        // 普通等待者在锁内复查时同样允许降级使用可疑路径。
        if (!transport && !failFast) {
          // 检查刚刚出现且仍有效的任意组内成员。
          transport = tryGetReadyFromPool(addr);
          // 只有降级复用成功才需要在解锁后尝试修复。
          shouldRepairPath = transport != nullptr;
        }
        // 已取得连接时跳过登记和计数，直接返回给外层处理。
        if (transport) {
          return true;
        }
        // 用完整组键合并并发到达的等待请求。
        auto &state = map[addr];
        // 先登记条目，确保循环开始后能发现当前调用方。
        state.waiters.insert(entry);
        // 已有负责人时只加入集合，空闲时才抢占启动权。
        if (state.state == ConnState::kIdle) {
          // 在锁内切换状态，阻止其他获取者重复启动。
          state.state = ConnState::kConnecting;
          // 将实际调度推迟到分片解锁以后。
          shouldStartConnect = true;
        }
        // Reserve the timeout task and any new connect loop before stop can sweep the waiters.
        // 每份等待预留一个超时任务，首个启动者还要为共享循环多计一个。
        pendingTasks_.fetch_add(shouldStartConnect ? 2 : 1, std::memory_order_acq_rel);
        return true;
      },
      addr);
  // 二次停机检查未通过时没有登记任务，无需再等待信号。
  if (!running) {
    co_return makeError(Status(RPCCode::kConnectFailed, "ConnectionManager is stopping"));
  }
  // 锁内复查成功的路径没有超时协程，不应进入下方等待。
  if (transport) {
    // 仅对放宽路径条件后取得的对象尝试后台修复。
    if (shouldRepairPath) {
      // 现在状态锁已经释放，修复可以重新竞争启动权。
      repairPathInBackground(addr, ioWorker);
    }
    // 直接交付复查得到的连接。
    co_return transport;
  }

  // 新循环由抢到启动权的请求投递，其余请求共用该循环。
  if (shouldStartConnect) {
    // 连接执行器负责握手和重试，调用方只等待自己的条目。
    connectLoop(addr, ioWorker).scheduleOn(&ioWorker.connExecutor_).start();
  }

  // Schedule the timeout for this waiter.
  // 超时协程按值持有条目和组键，管理器及原子变量由停机计数保护生命周期。
  auto timeoutTask = [](WaiterEntryPtr e,
                        AddressList addr,
                        ConnectionManager &manager,
                        std::atomic<uint32_t> &pending,
                        const std::atomic<bool> &stopped) -> CoTask<void> {
    // 无论提前完成、停机还是到期，退出时都释放预留的超时任务计数。
    auto guard = folly::makeGuard([&pending] { pending.fetch_sub(1, std::memory_order_acq_rel); });
    // Poll with short intervals so stop() unblocks join() quickly instead of waiting
    // for the full timeout duration. The last sleep is clamped to the remaining time
    // so the timeout does not overshoot (multi-address acquire relies on accurate
    // per-address slices to preserve the total budget of the remaining addresses).
    // 沿用登记时的截止点，调度延迟不能重新开始一整段等待。
    auto deadline = e->deadline;
    // 每次挂起恢复后重新判断是否还需要负责超时。
    while (true) {
      // 其他路径已取得完成权时停止轮询，无需读取尚在写入的结果。
      if (e->fulfilled.load(std::memory_order_acquire)) {
        co_return;  // already woken by connect success/failure: stop polling early
      }
      // 重新计算剩余时间，防止多次睡眠累积延长地址时间片。
      auto remaining = deadline - RelativeTime::now();
      // 预算用尽才转入与成功通知竞争的阶段。
      if (remaining <= Duration::zero()) {
        break;
      }
      // 停机扫描负责通知等待者，超时任务可以提前退出。
      if (stopped.load(std::memory_order_acquire)) {
        co_return;
      }
      // 每次休眠限制在一到一百毫秒，兼顾短时间片和停机响应。
      auto sleepMs = std::clamp<int64_t>(remaining.asMs().count(), 1, 100);
      // 挂起协程，让连接执行器继续推进其他握手。
      co_await folly::coro::sleep(std::chrono::milliseconds(sleepMs));
    }
    bool expected = false;
    // 只有超时抢先完成时才可修改结果，迟到的成功通知会跳过此条。
    if (e->fulfilled.compare_exchange_strong(expected, true)) {
      // 报告本次获取超时，不把它直接当作地址故障。
      e->error = Status(RPCCode::kConnectTimeout, "acquire connection timed out");
      // 仅从组中摘除当前条目，不取消其他等待者共享的在途握手。
      manager.removeWaiter(addr, e);
      // 先摘除再通知，避免恢复后的请求仍占据旧等待集合。
      e->baton.post();
    }
    co_return;
  };
  // 同组请求各有自己的计时任务，长短等待可独立完成。
  timeoutTask(entry, addr, *this, pendingTasks_, stopped_).scheduleOn(&ioWorker.connExecutor_).start();

  // Wait for either connect success or timeout.
  // 等待结果写入后的通知，建连先于挂起完成时也可消费已发出的信号。
  co_await entry->baton;

  // 先看错误字段，只有成功通知才会给条目写入连接。
  if (entry->error.has_value()) {
    // Last resort: a valid (but possibly path-suspect) pooled transport is better
    // than failing a single-address request. Multi-address callers must first try
    // the sibling addresses; the outer acquire performs fallback after a full round.
    // 即使超时或停机赢得通知，普通获取也会再查池，快速失败则把错误交给外层轮询。
    if (!failFast) {
      // 再查整组所有槽，允许网卡路径仍在冷却。
      if (auto fallback = tryGetReadyFromPool(addr)) {
        // 若已有可用对象，直接用它满足本次获取。
        co_return fallback;
      }
    }
    // 没有可接受的替代时保留原始失败状态及其载荷。
    co_return makeError(std::move(*entry->error));
  }

  // 唤醒到协程恢复之间连接可能失效，交付前再次验证。
  if (entry->transport && !entry->transport->invalidated()) {
    // 快速失败调用还要检查此时的路径健康，给其他地址优先机会。
    if (failFast && ioWorker.transportPathSuspect(*entry->transport)) {
      // 把路径降级报告给外层轮询，避免立即使用可疑连接。
      co_return makeError(Status(RPCCode::kConnectFailed, "connected transport is path-suspect"));
    }
    // 将等待条目的强引用移交给本次请求。
    co_return std::move(entry->transport);
  }
  // 空结果或恢复前失效都不能作为建连成功交付。
  co_return makeError(Status(RPCCode::kConnectFailed, "connection failed"));
}

// 根据地址列表的协议组成选择整组建连或逐地址切换。
CoTryTask<TransportPtr> ConnectionManager::acquire(AddressList addrs, IOWorker &ioWorker, Duration timeout) {
  // 地址列表会过滤零地址，过滤后为空就没有有效目标。
  if (UNLIKELY(addrs.empty())) {
    // 返回发送失败，阻止后续访问候选和启动无目标建连。
    co_return makeError(Status(RPCCode::kSendFailed, "no valid address to acquire"));
  }
  // 全部是 RDMA 时共用规范化组键，协商别名由组内循环切换。
  if (std::all_of(addrs.begin(), addrs.end(), [](Address addr) { return addr.isRDMA(); })) {
    // 整个列表共享本次超时和等待队列，不为每个别名单独建 RDMA 池。
    co_return co_await acquireEndpoint(std::move(addrs), ioWorker, timeout);
  }
  // 非纯 RDMA 的单地址无需建立轮询状态。
  if (LIKELY(addrs.size() == 1)) {
    // Single-address endpoints do not need address failover.
    // 将完整等待预算交给唯一地址的获取过程。
    co_return co_await acquire(addrs.front(), ioWorker, timeout);
  }

  // Classify addresses by health. Suppressed addresses (recent failures) are
  // deprioritized but never excluded.
  // 先保留未受抑制的地址，供快速查池优先使用。
  folly::small_vector<Address, 4> candidates;
  // 近期失败的地址暂存到另一列表，后续仍有机会参与轮询。
  folly::small_vector<Address, 4> suppressed;
  // 按规范顺序遍历同一服务器的地址，保持各类别内相对顺序。
  for (auto addr : addrs) {
    // 依据地址冷却状态分组，与已建连接的路径健康分开判断。
    (addressSuppressed(addr) ? suppressed : candidates).push_back(addr);
  }

  // Fast path: reuse a ready connection on a healthy path to a healthy address,
  // in canonical order.
  // 只在未降级地址中先找可直接使用的连接。
  for (auto addr : candidates) {
    // 复用健康成员可省去后续的时间片分配和异步登记。
    if (auto transport = tryGetReadyHealthy(addr, ioWorker)) {
      co_return transport;
    }
  }
  // 将受抑制地址放到末尾，确保首选全部失败后还能尝试。
  candidates.insert(candidates.end(), suppressed.begin(), suppressed.end());

  // Retry addresses according to their transport's error policy. Non-retryable
  // failures are returned after trying the other addresses.
  // This list belongs to this acquire only; a later caller may retry every address.
  // 复制出可删减的重试列表，保留原列表供每轮结束时查池。
  auto retryCandidates = candidates;
  // 此计数跨地址和轮次共享，但不会传给下一次获取。
  uint32_t tcpFailures = 0;
  // 所有候选和轮间休眠共享同一个总截止点。
  const auto deadline = RelativeTime::now() + timeout;
  // 尚未得到具体错误就用尽预算时返回获取超时。
  auto lastError = Status(RPCCode::kConnectTimeout, "acquire connection timed out");
  // 每轮重试上轮保留下来的地址，直到成功或满足终止条件。
  while (true) {
    // 逐个分配等待时间片，失败类型决定向前移动还是删除当前项。
    for (auto it = retryCandidates.begin(); it != retryCandidates.end();) {
      // 切换地址前观察停机状态，避免再登记新的等待任务。
      if (UNLIKELY(stopped_.load(std::memory_order_acquire))) {
        co_return makeError(Status(RPCCode::kConnectFailed, "ConnectionManager is stopping"));
      }
      // 上一地址实际消耗的时间从剩余总预算中扣除。
      auto remaining = deadline - RelativeTime::now();
      // 轮中预算已耗尽时直接交回最近错误，不再尝试下一个地址。
      if (remaining <= Duration::zero()) {
        co_return makeError(std::move(lastError));
      }
      // Split the remaining time across addresses not yet tried in this round.
      // 计算包含当前项在内的未尝试地址数。
      auto leftInRound = retryCandidates.end() - it;
      // 将余量均分并受配置的单地址切换时长限制。
      auto slice = std::min(Duration(remaining / leftInRound), config_.failover_slice());
      // 给短时间片设置下限，同时绝不分配超过总余量的时长。
      slice = std::clamp(slice, std::min(kMinFailoverSlice, remaining), remaining);

      // 复制当前地址，后续可能从候选表删除对应项。
      auto addr = *it;
      // 要求首次失败即通知，避免在单个地址上等完整重试循环。
      auto result = co_await acquire(addr, ioWorker, slice, /*failFast=*/true);
      // 一旦取得连接便结束轮询，把引用交给 RPC 发送方。
      if (result.hasValue()) {
        co_return std::move(result.value());
      }
      // Only connectLoop records failures. A slice timeout can race with a
      // successful connect and must not suppress the address by itself.
      XLOGF(INFO,
            "ConnectionManager: acquire {} of endpoint {} failed ({}), try next address",
            addr,
            addrs,
            result.error());
      // 保存本次结果，单个等待时间片耗尽不直接触发地址冷却。
      lastError = std::move(result.error());
      // Fail-fast acquires can start a fresh connectLoop on each round. Keep
      // this limit across addresses/rounds, and do not count slice timeouts as
      // completed socket failures. A shared loop may report its final failure
      // as an already marked kConnectFailed; that still counts as one failure.
      // TCP 的 kConnectRetryable 和内层耗尽标记各算一次，时间片超时不计数。
      if (addr.isTCP() && (lastError.code() == RPCCode::kConnectRetryable || isTcpConnectRetryExhausted(lastError)) &&
          ++tcpFailures >= kMaxTcpConnectFailures) {
        // 达到跨地址上限后保留最后错误文本并标记耗尽。
        lastError = tcpConnectRetryExhausted(lastError);
        // 先退出本轮候选遍历，仍允许下方查池兜底。
        break;
      }
      // 按当前协议判断失败是否值得在下一轮重试。
      if (shouldRetryConnect(addr, lastError)) {
        // 保留暂时失败的地址，本轮先让其他候选尝试。
        ++it;
      } else {
        // 仅从本次轮询中删去该地址，轮末查池和下次获取仍会考虑它。
        it = retryCandidates.erase(it);
      }
    }

    // Check every address for an existing connection before returning or retrying.
    // Preserve the "suppression never excludes" contract, including addresses
    // whose connect attempt failed while another connection became available.
    // 重新遍历原始候选，包含已降级或从重试列表删除的地址。
    for (auto fallbackAddr : candidates) {
      // 轮询期间其他协程可能已发布连接，此时也接受可疑但有效的路径。
      if (auto fallback = tryGetReadyFromPool(fallbackAddr)) {
        co_return fallback;
      }
    }
    // 查池耗时也要从下一轮可用时间中扣除。
    auto left = deadline - RelativeTime::now();
    // 无候选、明确失败次数耗尽或到达截止点时停止轮询。
    if (retryCandidates.empty() || tcpFailures >= kMaxTcpConnectFailures || left <= Duration::zero()) {
      break;
    }
    // 短暂停顿以避免立即失败时忙循环，最多休眠剩余时长。
    co_await folly::coro::sleep(std::min(Duration(100_ms), left).asMs());
  }
  // 全部兜底都未命中时返回最后一次失败原因。
  co_return makeError(std::move(lastError));
}

// 一个循环负责同组等待者的建连与重试，成功通知后还可继续补齐备用槽。
CoTask<void> ConnectionManager::connectLoop(AddressList addr, IOWorker &ioWorker, bool background) {
  // 循环退出才归还任务计数，包含等待预填和并行端口收尾的时间。
  auto guard = folly::makeGuard([this] { pendingTasks_.fetch_sub(1, std::memory_order_acq_rel); });
  // 保存后续单地址时限翻倍时的上限。
  Duration maxWait = config_.connect_retry_max_wait();
  // 本次循环的总重试时长独立于每个等待者的截止点。
  Duration maxRetryTime = config_.connect_retry_max_time();
  // Initial connect timeout comes from the configured tcp/rdma connect timeout.
  // 按端点协议选择初始单地址建连时长。
  Duration connectTimeout =
      addr.front().isRDMA() ? ioWorker.config_.rdma_connect_timeout() : ioWorker.config_.tcp_connect_timeout();

  // 复制可重排的候选列表，轮换或淘汰别名不改变池键。
  std::vector<Address> candidates(addr.begin(), addr.end());
  // 在本循环各轮之间传递已经试过的网卡组合。
  RDMAConnectHistory history;
  // 只有 RDMA 需要从先前循环恢复选路进度。
  if (addr.front().isRDMA()) {
    // 历史有效期覆盖整个故障冷却窗口。
    auto maxAge = std::max(kRDMAConnectHistoryMaxAge, config_.failover_cooldown());
    // 在重试分片锁内复制记录，后续握手跨挂起点使用本地副本。
    history = rdmaConnectRetries_.withLock(
        [&](RDMAConnectRetryMap &retries) {
          auto it = retries.find(addr);
          // 首次尝试从空历史开始，不创建无失败的记录。
          if (it == retries.end()) {
            return RDMAConnectHistory{};
          }
          // 过旧的失败组合不再限制当前设备选择。
          if (RelativeTime::now() - it->second.historyAt > maxAge) {
            // 删除过期历史及其后台失败时间。
            retries.erase(it);
            return RDMAConnectHistory{};
          }
          // 保留仍有效的超时网卡和握手失败组合。
          return it->second.history;
        },
        addr);
  }
  // 从首轮尝试前开始计算整个循环的时间开销。
  auto startTime = RelativeTime::now();
  // 单个 TCP 循环独立累计明确失败，新的循环重新计数。
  uint32_t tcpFailures = 0;
  // 首轮决定能否无等待者启动及是否采用快速切换时限。
  bool firstRound = true;
  // 若预算不足以发起任何一次尝试，仍有明确超时状态可通知。
  auto lastError = Status(RPCCode::kConnectTimeout, "connect retry budget exhausted");

  // 每轮重新核对停机、剩余预算和仍在等待的调用方。
  while (true) {
    // Check if stopped.
    // 停机后不再发起下一轮，转到统一错误收尾。
    if (stopped_.load(std::memory_order_acquire)) {
      break;
    }

    // Cap connect timeout by remaining retry budget.
    // 握手、调度和轮间暂停均消耗总预算。
    auto elapsed = RelativeTime::now() - startTime;
    auto remaining = maxRetryTime - elapsed;
    // 不足以继续尝试时用当前最后错误结束等待。
    if (remaining <= Duration::zero()) {
      break;
    }
    // 先按每个剩余候选一份时限估算整轮预算，再受循环余量限制。
    auto thisTimeout = std::min(connectTimeout * candidates.size(), remaining);
    // Expire waiters and retire an empty loop under the same lock used by new
    // acquires. A later caller must either join live work or start a fresh loop;
    // an expired caller's deadline must never fail newly arrived waiters.
    // 本轮是否有活跃等待者会决定后续前台或后台策略。
    bool hasWaiters = false;
    // 与新请求登记共用状态锁，原子完成过期清扫和空循环退出判断。
    bool retire = stateShards_.withLock(
        [&](ConnStateMap &map) {
          auto it = map.find(addr);
          // 组状态已被撤销时不再为它建连。
          if (it == map.end()) {
            return true;
          }
          // 使用同一时刻判断所有条目，避免遍历顺序改变到期分类。
          auto now = RelativeTime::now();
          // 最早截止点初值已受本轮最大预算限制。
          auto earliestDeadline = now + thisTimeout;
          // 最晚截止点只由仍有效的等待者向后推进。
          auto latestDeadline = now;
          auto &waiters = it->second.waiters;
          // 先收集待摘除条目，避免遍历哈希集合时删除使迭代器失效。
          folly::small_vector<WaiterEntryPtr, 4> expired;
          // 逐个筛出已完成或已经用完独立预算的请求。
          for (const auto &waiter : waiters) {
            // 已抢到完成权的超时任务可能还在等这把锁来摘除自身。
            if (waiter->fulfilled.load(std::memory_order_acquire) || waiter->deadline <= now) {
              // 暂存共享引用，使后续删除集合元素后仍可尝试通知。
              expired.push_back(waiter);
            } else {
              // 至少有一个有效等待者，本轮需要按前台请求处理。
              hasWaiters = true;
              // 记录最短等待余量，首轮给短请求留出切换别名的机会。
              earliestDeadline = std::min(earliestDeadline, waiter->deadline);
              // 保留最长等待预算，后续轮次允许较慢的协商完成。
              latestDeadline = std::max(latestDeadline, waiter->deadline);
            }
          }
          // 对刚筛出的条目逐个摘除并尝试交付超时。
          for (const auto &waiter : expired) {
            // 即使独立计时任务已获胜，也不能再把该条目计入下一轮。
            waiters.erase(waiter);
            bool expected = false;
            // 只有未被其他完成路径认领的条目才由循环负责通知。
            if (waiter->fulfilled.compare_exchange_strong(expected, true)) {
              // 与独立超时任务使用相同的获取超时状态。
              waiter->error = Status(RPCCode::kConnectTimeout, "acquire connection timed out");
              // 错误已就绪，允许获取协程恢复。
              waiter->baton.post();
            }
          }
          // 无等待者时仅后台首轮仍有理由主动建连。
          if (!hasWaiters && !(background && firstRound)) {
            // 在登记锁内撤销旧循环的状态，让新到请求可独立启动。
            map.erase(it);
            return true;
          }
          // 只有多地址组且有等待者时才按等待期限裁剪本轮预算。
          if (addr.size() > 1 && hasWaiters) {
            // The first round gives short waiters a chance to reach a sibling.
            // Later rounds must let longer waiters finish a slow negotiation,
            // even while new short waiters keep joining. In-flight attempts are
            // not preempted by callers arriving after this snapshot.
            // 首轮取最早截止点，后续取最晚截止点，锁释放后加入的短请求不会截断本轮握手。
            auto deadline = firstRound ? earliestDeadline : latestDeadline;
            // 等待期限只能缩短本轮，不能突破总重试预算。
            thisTimeout = std::min(thisTimeout, deadline - now);
          }
          return false;
        },
        addr);
    // 已在锁内让出资格的循环直接退出，避免误唤醒新一批等待者。
    if (retire) {
      co_return;
    }
    // 只有存在等待者的首轮需要额外限制单地址切换时间。
    bool fastFailover = firstRound && hasWaiters;
    // 后续重试即使有新等待者加入也不再视作首轮。
    firstRound = false;

    // Attempt to connect with the current (exponentially growing) timeout.
    // Pick the target slot once so that the pool re-check in doConnect and the
    // final addOutcome refer to the same slot; otherwise a newly created
    // transport may displace a healthy one in another slot (connection leak).
    // 每轮只选一次槽，单路建连成功后仍用该下标发布。
    auto idx = pickOutcomeSlot(addr);
    // 接收并行尝试中被远端拒绝的备用路径及其状态。
    std::optional<FailedStandby> failedStandby;
    // 交给本轮建连逻辑切换别名，候选删减与选路历史会传入下一轮。
    auto result = co_await doConnect(addr,
                                     candidates,
                                     ioWorker,
                                     connectTimeout,
                                     thisTimeout,
                                     idx,
                                     fastFailover,
                                     // 根据锁内快照选择前台分时或后台按完整单地址预算尝试。
                                     hasWaiters ? ConnectMode::Foreground : ConnectMode::Background,
                                     &history,
                                     &failedStandby);

    // 成功结果可能来自复用、已发布的并行连接或尚待发布的新对象。
    if (result.hasValue()) {
      // 第二个返回值决定是否还需占用目标槽。
      auto &[transport, isNew] = result.value();
      // 仅单路新建连接需要在此处完成发布。
      if (isNew) {
        // RDMA 发布须登记网卡并复核就绪，TCP 无需运行状态。
        auto *runtime = transport->isRDMA() ? &ioWorker.ibsocketRuntime_ : nullptr;
        // 使用仲裁后的实际成员，其他任务可能已抢先填好同槽。
        transport = addOutcome(std::move(transport), idx, runtime);
        // 发布失败直接回到轮首复查预算和等待者，跳过下方的失败计数、休眠和时限翻倍。
        if (!transport) {
          continue;  // max_connections shrank while this connect was in flight
        }
      }
      // RDMA 成功后不再沿用此前失败的路径选择历史。
      if (addr.front().isRDMA()) {
        // 按完整组清掉重试记录和后台冷却时间。
        rdmaConnectRetries_.withLock([&](RDMAConnectRetryMap &retries) { retries.erase(addr); }, addr);
      }
      // 通知剩余等待者并恢复空闲状态，后续修复可与下方的预填并发争用同一空槽。
      wakeWaitersSuccess(addr, std::move(transport));
      // Fill additional slots after the parallel attempts finish.
      // 仅开启预填的 RDMA 组继续补充备用路径。
      if (addr.front().isRDMA() && config_.prefill_connections()) {
        // 将备用失败交给预填处理，当前循环的任务计数保持到它退出。
        co_await prefillConnections(addr, ioWorker, std::move(failedStandby));
      }
      // 成功路径已通知等待者，无需再进入重试逻辑。
      co_return;
    }

    // Connect failed.
    // 保存最近一次尝试的具体错误，供终止或快速失败通知使用。
    lastError = std::move(result.error());
    // TCP 只对明确可重试的失败累加次数，超时由总预算约束。
    if (addr.front().isTCP() && lastError.code() == RPCCode::kConnectRetryable &&
        ++tcpFailures >= kMaxTcpConnectFailures) {
      // 到达上限后附加本地耗尽标记，让外层 RDMA 协商也能识别。
      lastError = tcpConnectRetryExhausted(lastError);
    }
    // 候选已空或 TCP 错误不可再试时直接结束整组等待。
    if (candidates.empty() || (addr.front().isTCP() && !shouldRetryConnect(addr.front(), lastError))) {
      // Preserve the error message when a failure cannot be retried or the TCP
      // failure limit is reached. Do not sleep or retry after reaching the limit.
      // 交回原始错误或携带耗尽标记的状态，并删除组状态。
      wakeWaitersError(addr, std::move(lastError));
      co_return;
    }
    // Wake fail-fast waiters with the error so multi-address acquires can move on
    // to another address immediately instead of waiting out their time slice.
    // 可重试时先放走需要立即换地址的等待者，保留其他请求。
    wakeFailFastWaiters(addr, lastError);

    // Check if there are still waiters; if not, reset the state and exit.
    // 通知和重新加锁之间可能有请求加入或超时，不能沿用旧快照。
    hasWaiters = false;
    // 在登记锁内确认是否仍需要当前循环。
    stateShards_.withLock(
        [&](ConnStateMap &map) {
          auto it = map.find(addr);
          // 组状态已移除，无需再启动一轮。
          if (it == map.end()) {
            return;
          }
          // 所有等待者都已离开时放弃建连资格。
          if (it->second.waiters.empty()) {
            // 将状态恢复为空闲后移除空记录。
            it->second.state = ConnState::kIdle;
            map.erase(it);
          } else {
            // 还有普通等待者或刚加入的请求，仍由本循环负责。
            hasWaiters = true;
          }
        },
        addr);
    // 无人等待时后台失败也只尝试这一轮。
    if (!hasWaiters) {
      co_return;
    }

    XLOGF(INFO,
          "ConnectionManager: connect to {} failed ({}), next timeout {}ms",
          addr,
          lastError,
          connectTimeout.asMs().count() * 2);

    // Brief pause before retrying to avoid busy-looping when connect fails immediately.
    // 固定暂停一百毫秒，防止对立即拒绝的地址持续忙重试。
    co_await folly::coro::sleep(100_ms);

    // Exponential backoff: double the connect timeout for next attempt.
    // 下一轮翻倍的是单地址建连时限，增长受配置上限约束。
    connectTimeout = std::min(connectTimeout * 2, maxWait);
  }

  // Max retry time exceeded.
  XLOGF(WARNING,
        "ConnectionManager: giving up connecting to {} after {}ms (max {}ms)",
        addr,
        (RelativeTime::now() - startTime).asMs().count(),
        maxRetryTime.asMs().count());
  // 停机或总预算耗尽后把最后错误交给仍未完成的条目。
  wakeWaitersError(addr, std::move(lastError));
}

// 已有就绪连接后补齐 RDMA 备用槽，并对明确不可用的网卡持续查询状态。
CoTask<void> ConnectionManager::prefillConnections(AddressList addr,
                                                   IOWorker &ioWorker,
                                                   std::optional<FailedStandby> failedStandby) {
  // At most one prefill per address. A prefill stuck in the DOWN-NIC probe loop can
  // be long-lived, and every subsequent successful connectLoop (e.g. a failure-
  // triggered repair) would otherwise stack another prefill probing the same address.
  // The running prefill re-scans the slots on every iteration, so slots freed while
  // it is alive are already covered.
  // 在资格分片锁内按组去重，与并行端口尝试共用同一份集合。
  bool started = prefillingShards_.withLock([&](PrefillingSet &set) { return set.insert(addr).second; }, addr);
  // 另一任务已负责该组时退出，不重复启动可能长期存在的探测。
  if (!started) {
    co_return;
  }
  // 所有退出路径都归还本组资格，允许之后的成功建连再次预填。
  auto prefillingGuard = folly::makeGuard(
      [this, addr] { prefillingShards_.withLock([&](PrefillingSet &set) { set.erase(addr); }, addr); });

  // 预填使用 RDMA 初始时限，不继承前台循环已增长的时限。
  auto connectTimeout = ioWorker.config_.rdma_connect_timeout();
  // 为主动补槽准备独立于前台获取的重试预算。
  auto maxRetryTime = config_.connect_retry_max_time();
  // 普通重试共用此截止点，网卡状态探测结束后会重设。
  auto retryDeadline = RelativeTime::now() + maxRetryTime;
  // 首次暂时失败时才根据路径冷却时间确定退避长度。
  Duration retryDelay = Duration::zero();  // set on first failure
  // 在多次补槽间沿用候选顺序和仍可重试的协商地址。
  std::vector<Address> candidates(addr.begin(), addr.end());
  // 记录失败历史对应的槽号，切换槽时重新选择握手组合。
  std::optional<uint32_t> retrySlot;
  // 预填维护自己的候选历史，不直接沿用前台的失败组合。
  RDMAConnectHistory history;
  // 每轮重新扫描池，允许同时发生的失效和发布改变目标槽。
  while (true) {
    // 停机时退出预填，释放资格并让上层循环归还计数。
    if (stopped_.load(std::memory_order_acquire)) {
      co_return;
    }
    // 计算当前主动重试窗口还能容纳多长尝试。
    auto remaining = retryDeadline - RelativeTime::now();
    // 普通重试预算已耗尽，保留已有连接并停止补槽。
    if (remaining <= Duration::zero()) {
      XLOGF(INFO, "ConnectionManager: stop prefilling {} after retry budget {}", addr, maxRetryTime);
      co_return;
    }
    // 每轮重读热更新后的宽度，缩容时无需继续填旧槽。
    auto maxConnections = std::max(config_.max_connections(), 1u);
    // 记录组内是否还有未失效成员，避免持续探测已完全离线的服务。
    bool anyValid = false;
    // 在同一出站分片锁下观察存活成员和首个空位。
    auto slot = outcomeShards_.withLock(
        [&](OutcomeMap &map) -> std::optional<uint32_t> {
          // 取得当前组，若刚被清池则新集合中没有存活成员。
          auto &set = map[addr];
          // 遍历实际成员表确认至少一条连接仍可用。
          for (auto &[tr, idx] : set.transports()) {
            // 尚未摘除的失效成员不足以支持继续预填。
            if (!tr->invalidated()) {
              // 找到首个有效成员后无需继续检查存活数量。
              anyValid = true;
              break;
            }
          }
          // 按当前宽度选择空槽或可替换的失效槽。
          return set.findAvailableSlot(maxConnections);
        },
        addr);
    // 已无空缺时结束，避免无意义的协商流量。
    if (!slot.has_value()) {
      co_return;  // all slots hold valid transports
    }
    // No established connection remains: the endpoint may be gone, so stop retrying
    // here instead of probing a dead server forever. The next successful connectLoop
    // restarts prefill.
    // 整组失去有效连接后交由下一次正常建连重新启动预填。
    if (!anyValid) {
      co_return;
    }
    // 协商候选已全部被淘汰时无法再填此槽。
    if (candidates.empty()) {
      co_return;
    }
    // 目标槽变化时不能把上一槽失败的组合直接排除。
    if (slot != retrySlot) {
      // 记住当前槽，让同槽的连续重试可以沿用历史。
      retrySlot = slot;
      // 只重置精确握手组合，保留其他选路信息。
      history.failedHandshakes.clear();
    }
    // An alias may repair TCP negotiation, but must not turn a target-NIC failure
    // into a successful connection on a different NIC before backoff/probing.
    // 取出并清空并行轮次带来的备用失败，确保只消费一次。
    auto previousFailure = std::exchange(failedStandby, std::nullopt);
    // 已有明确失败时先恢复失败目标与当前空槽的关联。
    if (previousFailure) {
      // 后续状态查询必须针对被拒绝的远端网卡。
      ioWorker.ibsocketRuntime_.setSlotNic(addr, *slot, previousFailure->remoteNic);
    }
    // 有上轮错误就直接进入退避判断，否则按预填策略尝试新连接。
    auto result = previousFailure ? Result<std::pair<TransportPtr, bool>>(makeError(std::move(previousFailure->error)))
                                  : co_await doConnect(addr,
                                                       candidates,
                                                       ioWorker,
                                                       connectTimeout,
                                                       // 整轮时限同时受剩余地址数量和预填剩余预算约束。
                                                       std::min(connectTimeout * candidates.size(), remaining),
                                                       *slot,
                                                       /*fastFailover=*/false,
                                                       // 预填模式在设备查询成功后的失败处停止切换别名。
                                                       ConnectMode::Prefill,
                                                       &history);
    // 失败后区分明确设备不可用和需要有限退避的暂时错误。
    if (result.hasError()) {
      XLOGF(INFO, "ConnectionManager: prefill connect to {} slot {} failed: {}", addr, *slot, result.error());

      auto code = result.error().code();
      // 找不到设备或端口打开失败时改查设备列表，避免反复创建队列对。
      if (code == RPCCode::kIBDeviceNotFound || code == RPCCode::kIBOpenPortFailed) {
        // Do not keep attempting QP setup against an explicitly unavailable NIC.
        // Drop any stale device list, wait one query-cache interval, then probe with
        // a fresh IBConnect::query. If the NIC is still DOWN it is absent from that
        // response and no connection is attempted against it; if it is UP again,
        // normal slot selection reconnects it.
        // 从槽位映射取出要确认是否恢复的远端网卡。
        auto targetNic = ioWorker.ibsocketRuntime_.slotNic(addr, *slot);
        // 标识为零时没有可跟踪的目标，停止本次预填。
        if (targetNic == 0) {
          XLOGF(INFO, "ConnectionManager: stop prefilling {} because failed slot {} has no remote NIC", addr, *slot);
          co_return;
        }
        // 把整组协商地址转换为 TCP 入口，供设备查询逐个使用。
        auto tcpAddrs = addr.tcp();
        // 游标跨探测轮次保留，避免每轮都被同一无响应入口耗尽预算。
        size_t probeAddress = 0;
        XLOGF(INFO,
              "ConnectionManager: switch {} slot {} remote NIC {} to status probing after error {}",
              addr,
              *slot,
              targetNic,
              result.error());
        // 每轮探测前检查停机和组内可用连接，探测循环不受主动补槽的重试截止点限制。
        while (!stopped_.load(std::memory_order_acquire) && tryGetReadyFromPool(addr)) {
          // 按设备查询缓存有效期安排探测，间隔至少一百毫秒。
          auto probeInterval = std::max(ioWorker.config_.ibsocket().query_cache_ttl(), Duration(100_ms));
          // 为本次探测确定固定唤醒时间，分段等待不会重启间隔。
          auto probeAt = RelativeTime::now() + probeInterval;
          // 等待期间分段观察停机标志，避免长间隔拖住任务退出。
          while (!stopped_.load(std::memory_order_acquire)) {
            auto left = probeAt - RelativeTime::now();
            // 时间已到即可进入本轮 TCP 查询。
            if (left <= Duration::zero()) {
              break;
            }
            // 每段最多睡一百毫秒，最后一段按剩余时间缩短。
            co_await folly::coro::sleep(std::min(Duration(100_ms), left).asMs());
          }
          // 醒来后若已停机，跳过所有新的协商请求。
          if (stopped_.load(std::memory_order_acquire)) {
            co_return;
          }
          // Acquiring a TCP connection alone cannot fail over after an RPC
          // error. Probe each alias explicitly and retain progress when one
          // unresponsive alias consumes this round's entire probe budget.
          // 每轮查询共用一个截止点，获取 TCP 与等待查询应答都要扣时。
          auto probeDeadline = RelativeTime::now() + connectTimeout;
          // 空值表示没有有效应答，假值表示远端确认目标网卡仍不在列表。
          std::optional<bool> active;
          // 每轮每个 TCP 别名最多尝试一次，首个成功应答即结束。
          for (size_t tried = 0; tried < tcpAddrs.size(); ++tried) {
            // 重新核算上一入口消耗后还可用的查询时间。
            auto left = probeDeadline - RelativeTime::now();
            // 预算结束或停机时不再切换到下一入口。
            if (left <= Duration::zero() || stopped_.load(std::memory_order_acquire)) {
              break;
            }
            // 保存当前索引，若查询成功可在下一轮优先复用。
            auto current = probeAddress;
            // 选定本次设备查询所绑定的 TCP 地址。
            auto tcpAddr = tcpAddrs[current];
            // 等待前先推进游标，即使当前地址耗尽预算也能接续轮换。
            probeAddress = (current + 1) % tcpAddrs.size();
            // 通过同一工作线程的 TCP 池取得协商连接，最多等待本轮余量。
            auto tcpTransport = co_await ioWorker.acquireTransport(tcpAddr, left);
            // 本次未取得 TCP 连接，无法判断目标网卡状态，余量允许时再试下一个入口。
            if (tcpTransport.hasError()) {
              XLOGF(INFO,
                    "ConnectionManager: remote NIC probe TCP acquisition for {} via {} failed: {}",
                    addr,
                    tcpAddr,
                    tcpTransport.error());
              continue;
            }
            // 扣除取得 TCP 所花的时间，避免查询再获得完整时限。
            left = probeDeadline - RelativeTime::now();
            // 时间用尽则留到下一轮从已推进的游标继续。
            if (left <= Duration::zero()) {
              break;
            }
            // 将查询绑定在刚取得的连接上，强引用在等待应答期间仍存活。
            auto tcpCtx = serde::ClientContext(*tcpTransport, tcpAddr);
            // 主动查询远端设备列表并刷新组缓存，按网卡标识检查目标是否存在。
            auto probe = co_await IBSocket::probeRemoteNic(tcpCtx, left, ioWorker.ibsocketRuntime_, targetNic, addr);
            // 查询 RPC 失败不代表网卡离线，应尝试另一协商地址。
            if (probe.hasError()) {
              XLOGF(INFO, "ConnectionManager: remote NIC probe for {} via {} failed: {}", addr, tcpAddr, probe.error());
              continue;
            }
            // A successful response is authoritative, even if the NIC is still
            // absent. Prefer this responsive alias for the next probe round.
            // 成功应答的入口在下轮优先使用，即使网卡仍未恢复。
            probeAddress = current;
            // 保存明确的在列或缺失结论，不再用其他别名覆盖。
            active = *probe;
            break;
          }
          // 没有获得权威结果时等待下个探测周期。
          if (!active.has_value()) {
            continue;
          }
          // 远端确认网卡仍缺失时只继续探测，不发起数据路径握手。
          if (!*active) {
            XLOGF(DBG, "ConnectionManager: remote NIC {} for {} remains DOWN", targetNic, addr);
            continue;
          }
          XLOGF(INFO, "ConnectionManager: remote NIC {} for {} is UP again", targetNic, addr);
          // 目标重新出现在设备列表后解除路径抑制，实际就绪仍需重新握手。
          ioWorker.ibsocketRuntime_.markPathSuccess(addr, targetNic);
          // 结束状态查询，回到常规补槽流程。
          break;
        }
        // 探测期间如果最后一条连接也消失，则停止预填。
        if (!tryGetReadyFromPool(addr)) {
          co_return;
        }
        // DOWN-state waiting is status probing, not active connection retry time.
        // Give transient connection attempts a fresh budget once the probe runs.
        // 重新给予主动建连完整预算，不把等待设备恢复的时间算进重试。
        retryDeadline = RelativeTime::now() + maxRetryTime;
        // 清除探测前累积的退避延迟。
        retryDelay = Duration::zero();
        // 设备状态已变化，允许此前失败的网卡对重新参与握手。
        history.failedHandshakes.clear();
        // 回到循环顶部重新查槽，防止沿用探测前的旧位置。
        continue;
      }

      // Retry transient failures at a low frequency within connect_retry_max_time.
      // Exponential backoff caps the probe rate.
      //
      // The first delay is at least the path failover cooldown: a remote-path failure
      // is suppressed for that period, and retrying earlier would divert the slot to
      // an already-healthy NIC, creating a duplicate connection there.
      // 普通失败首次退避时参考远端网卡路径冷却期。
      if (retryDelay <= Duration::zero()) {
        // 至少等待路径冷却结束和一百毫秒，避免太早转向已占用网卡。
        retryDelay = std::max(ioWorker.config_.ibsocket().path_failover_cooldown(), Duration(100_ms));
      } else {
        // 连续失败将休眠间隔翻倍，受最大等待配置限制。
        retryDelay = std::min(retryDelay * 2, config_.connect_retry_max_wait());
      }
      // 将本轮握手消耗计入预填预算。
      remaining = retryDeadline - RelativeTime::now();
      // 预算已用完就不再安排退避或尝试。
      if (remaining <= Duration::zero()) {
        co_return;
      }
      // 把下次尝试时间限制在重试截止点以内。
      auto retryAt = RelativeTime::now() + std::min(retryDelay, remaining);
      // 把退避拆成小段，使停机可以提前结束等待。
      while (!stopped_.load(std::memory_order_acquire)) {
        auto left = retryAt - RelativeTime::now();
        // 到达重试时间后重新扫描槽位。
        if (left <= Duration::zero()) {
          break;
        }
        // 每次挂起最多一百毫秒，不阻塞执行器上的其他建连任务。
        co_await folly::coro::sleep(std::min(Duration(100_ms), left).asMs());
      }
      // 失败分支结束后重新检查停机、预算和池内成员。
      continue;
    }
    // 成功结果区分已在池中的对象和仍需发布的新连接。
    auto &[transport, isNew] = result.value();
    // 并发填槽导致的复用无需再发布。
    if (isNew) {
      // 握手期间可能缩容，先检查原槽是否仍在允许范围。
      if (*slot >= std::max(config_.max_connections(), 1u)) {
        // 超限连接按管理操作关闭，不把缩容视为远端故障。
        transport->invalidate(/*logError=*/false);
        // 目标槽已取消，结束当前补齐任务。
        co_return;
      }
      XLOGF(INFO, "ConnectionManager: prefilled connection to {} at slot {}", addr, *slot);
      // 带网卡运行状态在锁内再次仲裁，若发布失败则停止预填。
      if (!addOutcome(std::move(transport), *slot, &ioWorker.ibsocketRuntime_)) {
        co_return;
      }
    }
    // 本槽已经满足，下次选槽重新初始化握手历史。
    retrySlot.reset();
    // 成功后清零退避，下一槽的首次失败重新按路径冷却计算。
    retryDelay = Duration::zero();  // reset backoff after a success
  }
}

// 经一个 TCP 入口并行试用本地端口，按就绪顺序发布并汇总每条路径的结果。
CoTryTask<TransportPtr> ConnectionManager::connectLocalPorts(const AddressList &endpoint,
                                                             Address addr,
                                                             IOWorker &ioWorker,
                                                             Duration timeout,
                                                             uint32_t slot,
                                                             bool &rdmaSetupStarted,
                                                             RDMAConnectHistory &history,
                                                             std::optional<FailedStandby> &failedStandby) {
  // TCP 获取、设备查询和各路握手共用该协商地址的截止点。
  auto deadline = SteadyClock::now() + timeout;
  // 先取得对应的 TCP 连接，后续查询和建连请求都绑定到它。
  auto tcp = co_await ioWorker.acquireTransport(addr.tcp(), timeout);
  // TCP 获取失败时直接返回，调用方仍可改试其他协商地址。
  CO_RETURN_ON_ERROR(tcp);
  // 上方强引用在所有并行任务结束前保持协商连接存活。
  auto tcpCtx = serde::ClientContext(*tcp, addr.tcp());
  // 同一工作线程通过运行状态共享设备缓存、网卡选择起点与路径健康。
  auto &runtime = ioWorker.ibsocketRuntime_;
  // 从套接字配置读取设备查询有效期和路径冷却时长。
  auto &config = ioWorker.config_.ibsocket();
  // 允许复用本组缓存的设备列表，未命中时在共同期限内查询远端。
  auto query = co_await IBSocket::queryDevices(tcpCtx, deadline, runtime, endpoint, config.query_cache_ttl());
  // 设备信息未取得时不进入路径选择，也不把失败记到具体网卡。
  CO_RETURN_ON_ERROR(query);
  // 从这里起错误可能来自设备或数据路径，外层不再直接降级协商地址。
  rdmaSetupStarted = true;

  // 获取该组稳定的选择起点，使槽号可以分散到不同远端网卡。
  auto base = runtime.deviceSelectorBase(endpoint);
  // 引用历史中的临时超时列表，后续重选会直接更新它。
  auto &timedOutNics = history.timedOutNics;
  // 握手失败按本地和远端网卡组合排除，不一概否定整个远端。
  auto &failedHandshakes = history.failedHandshakes;
  // 选择器同时参考跨请求的路径冷却与本次历史里的超时网卡。
  auto suppressed = [&](uint64_t nic) {
    // 处于冷却或已超时的网卡优先级低于其他可用网卡。
    return runtime.isPathSuppressed(endpoint, nic, config.path_failover_cooldown()) ||
           std::ranges::find(timedOutNics, nic) != timedOutNics.end();
  };
  auto description = fmt::format("RDMA connection to {}", endpoint);
  // 从设备匹配结果中选至多两个不同本地端口，避开失败组合。
  auto select = [&] { return query->selectDevices(description, base, slot, 2, suppressed, {}, failedHandshakes); };
  // 按当前槽和历史先尝试最严格的一次筛选。
  auto matches = select();
  // 有临时超时记录且候选为空或首选也受抑制时，尝试放宽筛选。
  if (matches && !timedOutNics.empty() && (matches->empty() || suppressed(matches->front().remoteNicId()))) {
    // 清空临时记录，运行状态中的路径冷却保持不变。
    timedOutNics.clear();
    // 沿用同一设备应答重新排序，无需重复查询。
    matches = select();
  }
  // 匹配过程成功但所有组合都被排除时允许重新试用旧组合。
  if (matches && matches->empty()) {
    // 重启握手组合的筛选周期，避免永久排除可恢复的路径。
    failedHandshakes.clear();
    // 放宽排除条件后重新选取并行候选。
    matches = select();
  }
  // 选路失败或远端明确报告设备变化时丢弃旧设备列表。
  auto invalidateQuery = [&] {
    // 查询缓存以整组 TCP 地址为键，所有协商别名共用。
    auto key = endpoint.tcp();
    // 在缓存分片锁内删除组记录，让下一次查询重新取设备信息。
    runtime.queryCache.withLock([&](auto &cache) { cache.erase(key); }, key);
  };
  // 匹配返回错误与因排除历史得到空集合不同。
  if (!matches) {
    // 当前列表无法提供匹配设备，先撤销缓存再返回。
    invalidateQuery();
    // 将设备选择错误交回上层决定重试或结束。
    co_return makeError(std::move(matches.error()));
  }

  // 单个候选携带路径和失败阶段，供汇合处判定应记录哪类历史。
  struct Attempt {
    // 保留准确的本地与远端网卡对，即使连接对象创建失败也能定位候选。
    RDMAPath path;
    // 标记远端建连服务明确返回的拒绝或设备错误。
    bool remoteConnectFailed;
    // 标记已确定远端网卡后的建连失败或就绪等待失败。
    bool dataPathFailed;
    // 成功携带可发布对象，失败携带原始状态。
    Result<TransportPtr> transport;
  };
  // 每个匹配组合独立创建连接，协程按值保存自身的候选。
  auto connect = [&](IBQueryRsp::Match match) -> CoTask<Attempt> {
    // 提前取出路径身份，避免只凭错误码推断故障网卡。
    auto path = match.path();
    // 单地址用于本次协商，完整端点用于后续归池。
    auto tr = Transport::create(addr, ioWorker, endpoint);
    // 此时已取得设备列表，但尚未为这对端口发起建连 RPC。
    if (!tr) {
      // 两个归因标志均为假，外层收到无效地址错误。
      co_return Attempt{path, false, false, makeError(RPCCode::kInvalidAddr, "failed to create RDMA transport")};
    }
    // 建立就绪通知并推迟路径归因，未发布对象的清理不能误伤其他候选。
    tr->deferPathFailureAttribution();
    // 下层仅在收到特定远端服务错误时写回真值。
    bool remoteConnectFailed = false;
    // 在共享 TCP 上交换所选端口的队列对信息，受本地址截止点约束。
    auto result = co_await tr->ibSocket()->connectSelected(tcpCtx, match, deadline, &remoteConnectFailed);
    // 已知实际远端网卡后才把此处失败计作数据路径失败。
    bool dataPathFailed = !result && tr->ibSocket()->remoteNicId() != 0;
    // 协商成功才能把新套接字交给事件循环。
    if (result) {
      // 注册边沿触发读写事件，使完成队列状态能驱动就绪通知。
      result = ioWorker.eventLoopPool_.add(tr, (EPOLLIN | EPOLLOUT | EPOLLET), true);
      // 注册失败时不会等一个无人投递的就绪信号。
      if (result) {
        // 只用地址剩余预算等事件处理确认可写且套接字已就绪。
        result = co_await tr->waitForRDMAReady(Duration(deadline - SteadyClock::now()));
        // 超时、关闭或轮询错误都不能把该候选交给请求方。
        if (!result) {
          // 记录精确握手组合，供下一批候选避开。
          dataPathFailed = true;
          // 关闭未发布对象，由汇合逻辑统一决定如何记录路径故障。
          tr->invalidate(/*logError=*/false);
        }
      }
    }
    // 协商、注册和就绪阶段的失败都带回各自状态。
    if (!result) {
      // 返回路径和失败阶段，允许其他候选继续完成。
      co_return Attempt{path, remoteConnectFailed, dataPathFailed, makeError(std::move(result.error()))};
    }
    // 就绪对象交给结果消费者，在那里统一仲裁槽位。
    co_return Attempt{path, false, false, std::move(tr)};
  };

  // 若没有可交付对象也没有更具体错误，则报告未就绪。
  Status lastError(RPCCode::kConnectFailed, "no RDMA connection became ready");
  // 汇总曾经就绪的网卡，即使最终没占到槽也能证明路径可用。
  folly::small_vector<uint64_t, 2> readyNics;
  // 分开保存远端明确拒绝和仅仅等待超时的网卡。
  folly::small_vector<uint64_t, 4> failedRemoteNics, timedOutRemoteNics;
  // 暂存最近的拒绝，等同网卡其他候选完成后再决定是否交给预填。
  std::optional<FailedStandby> rejectedStandby;
  // 远端建连服务报告设备缺失或端口打开失败时，汇合后丢弃整组设备缓存。
  bool queryCacheStale = false;
  // 保留最近一次发布成功的连接，允许首条连接提前满足等待者。
  TransportPtr published;
  // 并行消费一批候选，返回是否发生值得换组合的数据路径错误。
  auto connectMatches = [&](std::vector<IBQueryRsp::Match> candidates) -> CoTask<bool> {
    // 用同一异步作用域跟踪本批任务，退出前等待全部收尾。
    folly::coro::AsyncScope scope;
    // 每个协程产生一份独立的路径尝试结果。
    std::vector<CoTask<Attempt>> tasks;
    // 为本批每个端口组合准备建连协程。
    for (auto &match : candidates) {
      // 将候选移入对应任务，保证异步执行时匹配信息仍有效。
      tasks.push_back(connect(std::move(match)));
    }
    // 按实际完成顺序取结果，慢端口不会挡住先就绪的端口。
    auto results = folly::coro::makeUnorderedTryAsyncGenerator(scope, std::move(tasks));
    // 只要本批有数据路径失败，全部未就绪时就可考虑再选一批。
    bool dataPathFailed = false;
    // 逐个消费完成结果，首次发布后仍要处理其余连接的去留。
    while (auto result = co_await results.next()) {
      // 异步任务以异常结束时缺少可信路径结果。
      if (result->hasException()) {
        // 转成建连失败状态供调用方消费，继续等待其余候选。
        lastError = Status(RPCCode::kConnectFailed, result->exception().what().toStdString());
        continue;
      }
      // 取出当前路径、失败阶段及连接结果，后续按阶段而非仅按错误码归因。
      auto &[path, remoteConnectFailed, failedAfterNegotiation, transport] = result->value();
      // 以远端网卡标识合并不同本地端口得到的证据。
      auto nic = path.remoteNic;
      // 失败结果只更新历史，不参与槽位仲裁。
      if (!transport) {
        // 保存最近失败，所有候选都不可用时返回。
        lastError = std::move(transport.error());
        auto code = lastError.code();
        // 已进入数据路径后失败时优先记录精确组合。
        if (failedAfterNegotiation) {
          // 允许本批全败时利用剩余时限尝试其他组合。
          dataPathFailed = true;
          // 避开失败的本地与远端配对，仍允许另一本地端口连同一网卡。
          failedHandshakes.push_back(path);
        // 远端明确拒绝时延后判定，其他端口可能已连通同一网卡。
        } else if (remoteConnectFailed) {
          // 收集待核对的远端网卡，待本批任务完成后再标记故障。
          failedRemoteNics.push_back(nic);
          // 保留对应状态，使备用槽能区分暂时拒绝和设备缺失。
          rejectedStandby = FailedStandby{nic, lastError};
          // 设备不存在或端口打开失败说明缓存列表可能已过期。
          queryCacheStale |= code == RPCCode::kIBDeviceNotFound || code == RPCCode::kIBOpenPortFailed;
        // 未得到明确拒绝的超时只作为临时选路依据。
        } else if (code == RPCCode::kConnectTimeout || code == RPCCode::kTimeout) {
          // 暂存本次超时，最终找不到连接才合并进重试历史。
          timedOutRemoteNics.push_back(nic);
        }
        // 跳过本候选发布，继续接收其他任务结果。
        continue;
      }

      // Record a working data path even if another result already filled the pool.
      // 先记下就绪事实，避免同网卡的失败结果覆盖成功证据。
      readyNics.push_back(nic);
      // 尚未有发布成功的连接时，握手已能证明协商入口可用。
      if (!published) {
        // 清除本次 RDMA 地址的失败记录。
        markAddressSuccess(addr);
        // 同时恢复承担查询和建连 RPC 的 TCP 地址。
        markAddressSuccess(addr.tcp());
      }
      // 尚无可靠成员、已有成员失效或路径可疑、允许预填时都可接纳新结果。
      if (!published || published->invalidated() || config_.prefill_connections() ||
          ioWorker.transportPathSuspect(*published)) {
        // 不预指定槽号，让发布方在锁内按当前空位分配。
        if (auto ready = addOutcome(std::move(*transport), std::nullopt, &runtime)) {
          // 立即通知已登记者，但保持建连中状态以便本轮继续收集其他端口。
          wakeWaitersSuccess(endpoint, ready, /*roundFinished=*/false);
          // 记住实际入池的对象，后续候选据此判断是否还需发布。
          published = std::move(ready);
        }
      } else {
        // 已有健康成员且无需预填时管理性关闭多余连接。
        (*transport)->invalidate(/*logError=*/false);
      }
    }
    // 等所有并行协程退出，确保借用的上下文不会提前销毁。
    co_await scope.joinAsync();
    // 把是否发生数据路径错误交给下一批候选的启动判断。
    co_return dataPathFailed;
  };

  // 第一批的组合需独立保存，候选对象稍后会移动给子任务。
  folly::small_vector<RDMAPath, 2> firstWave;
  // 逐一记录本批试过的路径，包括未进入握手失败历史的候选。
  for (const auto &match : *matches) {
    firstWave.push_back(match.path());
  }
  // 启动第一批匹配并等其全部收尾，等待者可能已提前拿到连接。
  auto dataPathFailed = co_await connectMatches(std::move(*matches));
  // 全部未就绪且出现数据路径失败时，仅在未停机并有剩余时间时再试。
  if (readyNics.empty() && dataPathFailed && !stopped_.load(std::memory_order_acquire) &&
      SteadyClock::now() < deadline) {
    // Try other pairs within the remaining address budget. History also retains
    // the failed handshakes when this wave uses all of the time.
    // 复制已失败的组合，避免把仅本轮排除的路径写入长期历史。
    auto excluded = failedHandshakes;
    // 本轮第二批还要排除第一批全部组合，防止原样重试。
    excluded.insert(excluded.end(), firstWave.begin(), firstWave.end());
    // 在原设备列表和同一槽位偏好下寻找至多两条替代路径。
    auto alternate = query->selectDevices(description, base, slot, 2, suppressed, {}, excluded);
    // 没有新匹配时沿用已有失败证据。
    if (alternate && !alternate->empty()) {
      // 第二批共用原截止点，并继续累积就绪和失败结果。
      co_await connectMatches(std::move(*alternate));
    }
  }

  // 汇总远端明确拒绝的各个网卡，结果不依赖任务先后顺序。
  for (auto nic : failedRemoteNics) {
    // 同一远端网卡只要有一路就绪就不因其他端口失败而降级。
    if (std::ranges::find(readyNics, nic) == readyNics.end()) {
      // 没有成功证据时才把该组的远端路径记为失败。
      runtime.markPathFailure(endpoint, nic);
    }
  }
  // 设备信息可能过期时，即使另一路成功也需要刷新缓存。
  if (queryCacheStale) {
    // 删除旧设备列表，供后续补槽或重连重新查询。
    invalidateQuery();
  }
  // 只有被拒绝的备用网卡从未就绪才需要把错误传给预填。
  if (rejectedStandby && std::ranges::find(readyNics, rejectedStandby->remoteNic) == readyNics.end()) {
    // 将故障网卡和错误一并交给上层，避免补槽误换目标。
    failedStandby = std::move(rejectedStandby);
  }
  // 最后发布的对象仍有效时直接复用，外层无需再次入池。
  if (published && !published->invalidated()) {
    co_return published;
  }
  // 若发布落选或对象又失效，再查同组是否已有其他可用成员。
  if (auto existing = tryGetReadyFromPool(endpoint)) {
    co_return existing;
  }
  // 只有整组仍无可用连接时才延续本批超时网卡记录。
  for (auto nic : timedOutRemoteNics) {
    // 同一网卡可能有多个超时结果，合并历史时只保留一份。
    if (std::ranges::find(timedOutNics, nic) == timedOutNics.end()) {
      // 让后续选路先尝试没有发生超时的远端网卡。
      timedOutNics.push_back(nic);
    }
  }
  // 交回最近错误，由外层决定是否改试另一个协商入口。
  co_return makeError(std::move(lastError));
}

// 在一个端点的轮次预算内依次尝试协商地址，返回连接和是否还需发布的标记。
CoTryTask<std::pair<TransportPtr, bool>> ConnectionManager::doConnect(const AddressList &endpoint,
                                                                      std::vector<Address> &candidates,
                                                                      IOWorker &ioWorker,
                                                                      Duration connectTimeout,
                                                                      Duration roundTimeout,
                                                                      uint32_t idx,
                                                                      bool fastFailover,
                                                                      ConnectMode mode,
                                                                      RDMAConnectHistory *history,
                                                                      std::optional<FailedStandby> *failedStandby) {
  // 选槽到执行之间可能已有任务完成发布，先复查原槽。
  if (auto existing = tryGetReadyFromPool(endpoint, idx)) {
    // 复用已有成员时返回假，防止调用方重复插入或关闭它。
    co_return std::make_pair(std::move(existing), false);
  }

  // A single loop owns the endpoint's connection attempt. TCP negotiation
  // addresses may fail over without creating independent RDMA pools or waiters.
  // 按地址冷却状态稳定分组，组内保持上次轮换留下的顺序。
  std::stable_partition(candidates.begin(), candidates.end(), [&](Address addr) { return !addressSuppressed(addr); });
  // 用整轮时限确定截止点，换协商地址不会重启预算。
  const auto deadline = RelativeTime::now() + roundTimeout;
  // 首个地址从完整轮次余量开始分配。
  auto remaining = roundTimeout;
  // 预填希望恢复指定网卡，设备查询后的失败要交回预填协程。
  const bool preserveNic = mode == ConnectMode::Prefill;
  // Capture the original allocation before permanent failures remove candidates.
  // A full round can lose a little time between attempts to timer/scheduling
  // overhead. Tolerate at most 1% (capped at 10ms) for address-failure attribution
  // only; the actual deadline and NIC-failure policy remain unchanged.
  // 在永久错误删减候选前判断原始预算是否足够覆盖每个地址。
  const bool fullRoundBudget = roundTimeout >= connectTimeout * candidates.size();
  // 仅为故障归因容忍至多百分之一且不超过十毫秒的调度损耗。
  const auto attributionSlack = std::min(10_ms, Duration(connectTimeout / 100));
  // 尚未尝试就耗尽时限时以建连超时结束。
  auto lastError = Status(RPCCode::kConnectTimeout, "connect attempt timed out");
  // 记录整轮是否曾跨过设备查询阶段，决定失败后是否保存选路进度。
  bool attemptedRDMASetup = false;
  // 保存当前有效槽已使用的远端网卡，供新路径尽量分散。
  folly::small_vector<uint64_t, 2> occupiedRemoteNics;
  // 汇集应避开的本地端口、已占用的远端和待恢复槽原来的网卡。
  RDMAPathPreference preference;
  // TCP 不涉及网卡组合选择，无需扫描组内路径。
  if (endpoint.front().isRDMA()) {
    // 只统计当前配置仍允许使用的槽。
    auto maxConnections = std::max(config_.max_connections(), 1u);
    // 持出站分片锁复制路径信息，协商期间不再持有该锁。
    outcomeShards_.withLock(
        [&](OutcomeMap &map) {
          // 没有成员集合的组无需避让现存路径。
          if (auto it = map.find(endpoint); it != map.end()) {
            // 从每个有效槽的套接字提取实际使用的端口。
            for (const auto &[transport, slot] : it->second.transports()) {
              // 失效对象和缩容范围外的成员都不占用本轮选路名额。
              if (slot < maxConnections && !transport->invalidated()) {
                // 读取已建连接的本地与远端网卡身份。
                const auto *ib = transport->ibSocket();
                // 选取一条现有路径的本地端口作为避让目标。
                if (!preference.avoidLocalNic) {
                  // 新连接优先换用其他本地端口，无法满足时选择器仍可回退。
                  preference.avoidLocalNic = ib->localNicId();
                }
                // 收集所有已用远端网卡，优先扩大备用路径覆盖。
                occupiedRemoteNics.push_back(ib->remoteNicId());
              }
            }
          }
        },
        endpoint);
    // 偏好引用本协程保存的列表，跨握手挂起期间仍然有效。
    preference.occupiedRemoteNics = occupiedRemoteNics;
    // 有现存本地路径需要避让时才尝试恢复指定槽原有远端。
    if (preference.avoidLocalNic) {
      // 零标识表示该槽尚无可用的网卡映射。
      if (auto previousNic = ioWorker.ibsocketRuntime_.slotNic(endpoint, idx); previousNic != 0) {
        // 修复时优先重建原网卡路径，减少多槽集中在同一远端。
        preference.preferredRemoteNic = previousNic;
      }
    }
  }
  // 并行尝试只用于可回传历史和备用失败、尚无已占用远端的 RDMA 建连。
  const bool tryLocalPorts =
      history && failedStandby && occupiedRemoteNics.empty() && endpoint.front().isRDMA() &&
      // 至少要有两个活动本地端口才值得启动并行选择。
      hasMultipleActiveLocalPorts() &&
      // 在资格锁内与预填互斥，未取得资格时仍可走普通单路尝试。
      prefillingShards_.withLock([&](auto &set) { return set.insert(endpoint).second; }, endpoint);
  // 用退出守卫覆盖提前成功返回、失败和预算耗尽等路径。
  auto guard = folly::makeGuard([&] {
    // 仅由实际插入标记的轮次释放资格。
    if (tryLocalPorts) {
      // 删除本组并行标记，使随后的预填可以接手。
      prefillingShards_.withLock([&](auto &set) { set.erase(endpoint); }, endpoint);
    }
  });
  // 逐个尝试仍可用的协商地址，永久错误会直接缩短候选表。
  for (auto it = candidates.begin(); it != candidates.end();) {
    // 预算用尽或收到停机信号时不再启动下一次握手。
    if (remaining <= Duration::zero() || stopped_.load(std::memory_order_acquire)) {
      // Preserve progress if the shared budget ended before every address got
      // an attempt. AddressList itself is canonical and cannot encode a cursor.
      // 将第一个尚未尝试的地址移到表头，下一轮可从此处接续。
      std::rotate(candidates.begin(), it, candidates.end());
      break;
    }
    // 保存当前地址，在本次尝试结束后再决定是否从列表移除。
    auto addr = *it;
    // 按单地址时限和整轮余量分配参数，单地址串行 RDMA 的协商与就绪等待可分别使用这段时长。
    auto timeout = std::min(connectTimeout, remaining);
    // 单独记录首轮切换策略是否实质缩短了正常时限。
    bool sliceClipped = false;
    // Waiting callers share the remaining budget between candidates so one
    // unresponsive NIC cannot consume the whole acquire. Background work can
    // give each address its full allowance within the shared retry deadline.
    // 多地址前台轮次需要为尚未尝试的别名预留时间。
    if (endpoint.size() > 1 && mode == ConnectMode::Foreground) {
      // 按本轮剩余候选数均分，正常单地址时限仍是上限。
      timeout = std::min(timeout, Duration(remaining / (candidates.end() - it)));
      // 只有带等待者的首轮额外应用快速切换时间片。
      if (fastFailover) {
        // 在本次分配时读取可热更新的切换时长。
        auto slice = config_.failover_slice();
        // 裁剪单个慢地址的占用时间，让后续地址也有尝试机会。
        timeout = std::min(timeout, slice);
        // 考虑最低时间片后判断配置是否真的压缩预算，供超时归因使用。
        sliceClipped = std::max(slice, std::min(kMinFailoverSlice, connectTimeout)) < connectTimeout;
      }
      // 尽量保留最低尝试时间，但不超过单地址时限或整轮余量。
      timeout = std::clamp(timeout, std::min({kMinFailoverSlice, connectTimeout, remaining}), remaining);
    }
    // 区分实际预算裁剪和完整轮次内的轻微调度损耗，避免误报地址故障。
    bool shortTimeout = endpoint.size() > 1 && timeout < connectTimeout &&
                        (!fullRoundBudget || sliceClipped || connectTimeout - timeout > attributionSlack);
    // 下层成功取得设备列表后会置位，用来界定协商入口的责任。
    bool rdmaSetupStarted = false;
    // 满足并行条件时让同一协商地址承载多个本地端口尝试。
    if (tryLocalPorts) {
      // 清掉上个别名的备用错误，避免误用于本次成功后的预填。
      failedStandby->reset();
      // 在本地址预算内尝试多条路径，回传选路进度和备用失败。
      auto result = co_await connectLocalPorts(endpoint,
                                               addr,
                                               ioWorker,
                                               timeout,
                                               idx,
                                               rdmaSetupStarted,
                                               *history,
                                               *failedStandby);
      // 并行分支已自行发布或复用连接。
      if (result) {
        // 返回假告知外层无需按原槽再发布一次。
        co_return std::make_pair(std::move(*result), false);
      }
      // 保留并行尝试的最终错误，转入统一的归因和换址判断。
      lastError = std::move(result.error());
    // 单路尝试按当前地址选择套接字类型，同时保存完整组键。
    } else if (auto transport = Transport::create(addr, ioWorker, endpoint)) {
      // 在协商前固定截止点，供多地址 RDMA 计算剩余就绪时间。
      auto readyDeadline = SteadyClock::now() + timeout;
      // 只有 RDMA 需要单独等待异步握手就绪。
      if (addr.isRDMA()) {
        // 创建握手通知并推迟故障归因，直到发布时重新核验。
        transport->deferPathFailureAttribution();
      }
      // TCP 直接连接，RDMA 则通过 TCP 查询设备并交换队列对参数。
      auto result = co_await transport->connect(addr,
                                                timeout,
                                                ioWorker.ibsocketRuntime_,
                                                idx,
                                                // 让下层报告是否已取得设备列表，区分协商错误和后续路径错误。
                                                &rdmaSetupStarted,
                                                history,
                                                // 将已有槽的网卡占用和恢复偏好交给设备选择器。
                                                preference,
                                                // 预填关闭建连 RPC 超时网卡跟踪，避免暂时超时改变修复目标。
                                                /*trackConnectRPCTimeouts=*/!preserveNic);
      // RDMA 失败且已经识别远端网卡时才记录数据路径失败。
      bool dataPathFailed = !result && addr.isRDMA() && transport->ibSocket()->remoteNicId() != 0;
      // 套接字连接成功后还需接入工作线程的事件循环。
      if (result.hasValue()) {
        // 注册读写边沿事件，RDMA 还要靠后续事件确认就绪。
        result = ioWorker.eventLoopPool_.add(transport, (EPOLLIN | EPOLLOUT | EPOLLET), transport->isRDMA());
        // 注册成功的 RDMA 连接不能仅凭协商完成就发布。
        if (result && addr.isRDMA()) {
          // 单地址沿用完整就绪时限，多地址只使用本地址协商后的余量。
          auto readyTimeout = endpoint.size() == 1 ? timeout : Duration(readyDeadline - SteadyClock::now());
          // handleEvents 在轮询可写且套接字为 READY 时通知成功，恢复后还要复查失效位和 READY 状态。
          result = co_await transport->waitForRDMAReady(readyTimeout);
          // 就绪超时或连接关闭时不可让该对象进入池中。
          if (!result) {
            // 将未完成握手的网卡组合列为后续避让对象。
            dataPathFailed = true;
            // 管理性关闭未发布连接，避免清理路径重复归因。
            transport->invalidate(/*logError=*/false);
          }
        }
      }
      // 只有注册成功且所需握手已完成才恢复地址健康。
      if (result.hasValue()) {
        // 清除本次连接使用地址的失败记录。
        markAddressSuccess(addr);
        // RDMA 握手还验证了对应 TCP 协商入口可达。
        if (addr.isRDMA()) {
          // Negotiation may reuse a pooled TCP connection whose earlier RPC
          // timed out. This successful handshake also proves that alias works.
          // 即使复用旧 TCP 连接，也要清掉该入口之前的超时记录。
          markAddressSuccess(addr.tcp());
        }
        // 真值表示这是新对象，调用方还需在目标槽仲裁发布。
        co_return std::make_pair(std::move(transport), true);
      }
      // 有历史容器且失败已定位到数据路径时才记录网卡对。
      if (history && dataPathFailed) {
        // 从本次套接字读取实际选择结果，不能只按槽号猜测。
        auto *ib = transport->ibSocket();
        // 后续选路避开该精确组合，仍可尝试相同远端的其他本地端口。
        history->failedHandshakes.push_back({ib->localNicId(), ib->remoteNicId()});
      }
      // 保留协商、事件注册或握手阶段的具体状态。
      lastError = std::move(result.error());
    } else {
      // 无法为地址类型创建传输对象时按无效地址处理。
      lastError = Status(RPCCode::kInvalidAddr, "failed to create transport");
    }
    // 累积各别名的设备查询进度，后续入口失败不能抹掉之前的尝试。
    attemptedRDMASetup |= rdmaSetupStarted;
    auto code = lastError.code();
    // A clipped query timeout and failures after device selection are not
    // enough to mark this negotiation address down.
    // 预算缩短只影响两种超时码的归因，其他错误仍要看是否已取得设备列表。
    bool clippedTimeout = shortTimeout && (code == RPCCode::kConnectTimeout || code == RPCCode::kTimeout);
    // 已进入设备选择或只因短时间片超时时，不足以判定协商地址不可达。
    if (!clippedTimeout && !rdmaSetupStarted) {
      // 记录当前地址失败，后续轮次会优先尝试未冷却的别名。
      markAddressFailure(addr);
    }
    XLOGF(INFO, "ConnectionManager: connect {} of endpoint {} failed: {}", addr, endpoint, lastError);
    // A NIC failure must reach prefill's backoff/probe logic. Trying another TCP
    // alias after suppression could silently fill this slot on an existing NIC.
    // 预填在设备查询后失败时必须保留目标网卡，不继续切换协商地址。
    if (preserveNic && rdmaSetupStarted) {
      // 将原始错误交回预填逻辑选择退避或仅查询设备。
      co_return makeError(std::move(lastError));
    }
    // Exhausting one TCP acquire's retries must not permanently remove a
    // prefill alias: a listener can recover during the next backoff. Foreground
    // acquires still return the exhausted error promptly; permanent negotiation
    // errors before NIC setup continue to exclude the candidate in every mode.
    // 常规暂时错误保留候选，预填还允许下轮再试本次 TCP 重试耗尽的入口。
    if (shouldRetryConnect(addr, lastError) || (preserveNic && isTcpConnectRetryExhausted(lastError))) {
      // 保留本地址供下轮重试，本轮继续尝试下一个别名。
      ++it;
    } else {
      // 删除不可重试的候选，返回的迭代器已指向下一地址。
      it = candidates.erase(it);
    }
    // 从统一截止点重新计算余量，计入协商及错误处理耗时。
    remaining = deadline - RelativeTime::now();
  }
  // 常规轮次失败且至少取得过设备列表时才跨循环保存历史，停机或预填不写回。
  if (mode != ConnectMode::Prefill && attemptedRDMASetup && history && !stopped_.load(std::memory_order_acquire)) {
    // 同一次更新用统一时间戳计算历史有效期和后台冷却。
    auto now = RelativeTime::now();
    // 在重试分片锁内比较、更新并回收本组所在分片的旧记录。
    rdmaConnectRetries_.withLock(
        [&](RDMAConnectRetryMap &retries) {
          // 前台短预算耗尽不能直接触发整个端点的后台冷却。
          if (mode == ConnectMode::Foreground) {
            // 查找先前保存的组合，避免无变化时无端延长历史寿命。
            auto it = retries.find(endpoint);
            // 没有旧记录且本次组合为空也视为没有变化。
            bool unchanged = it == retries.end() ? history->failedHandshakes.empty()
                                                 : it->second.history.failedHandshakes == history->failedHandshakes;
            // 精确失败组合不变时跳过写回，保留原时间戳。
            if (unchanged) {
              return;
            }
            // 组合已清空且没有后台失败时间需要保留时可删除整条记录。
            if (it != retries.end() && history->failedHandshakes.empty() && !it->second.backgroundFailureAt) {
              // 避免为已恢复选择范围的前台请求保留空历史。
              retries.erase(it);
              return;
            }
          }
          // 确需写回时才为组创建或复用重试记录。
          auto &retry = retries[endpoint];
          // 后续循环据这次更新时间判断历史是否过期。
          retry.historyAt = now;
          // 后台轮次有独立于前台等待者的故障冷却策略。
          if (mode == ConnectMode::Background) {
            // 启动整组后台冷却，让后续修复请求暂缓建连。
            retry.backgroundFailureAt = now;
            // 后台保留超时网卡和具体握手失败组合两类进度。
            retry.history = *history;
          } else {
            // A foreground waiter can run out of time on an otherwise viable NIC.
            // Carry only exact pairs forward, without cooling down the endpoint.
            // 前台短时间片可能误伤可用网卡，更新历史时清掉网卡级超时。
            retry.history.timedOutNics.clear();
            // 仅延续具体失败的网卡组合，不刷新已有后台失败时间。
            retry.history.failedHandshakes = history->failedHandshakes;
          }
          // 当前分片超过阈值才顺带清理过期历史，阈值并非容量上限。
          if (retries.size() > 256) {
            // 回收窗口不能短于整组冷却时间。
            auto maxAge = std::max(kRDMAConnectHistoryMaxAge, config_.failover_cooldown());
            // 逐项检查当前分片，其他重试分片仍可独立读写。
            for (auto it = retries.begin(); it != retries.end();) {
              // 删除过期项后接续后继，未过期项保留并正常前进。
              it = now - it->second.historyAt > maxAge ? retries.erase(it) : std::next(it);
            }
          }
        },
        endpoint);
  }
  // 本轮没有取得连接，交由共享循环或预填协程消费最后错误。
  co_return makeError(std::move(lastError));
}

// 把就绪连接交给同组等待者，并按是否为最终结果决定能否再启动循环。
void ConnectionManager::wakeWaitersSuccess(const AddressList &addr, TransportPtr transport, bool roundFinished) {
  // 与获取方锁内复查共用状态锁，保证入队和本次广播有确定顺序。
  stateShards_.withLock(
      [&](ConnStateMap &map) {
        auto it = map.find(addr);
        // 组已退出时忽略迟到通知，不重建等待集合。
        if (it == map.end()) return;
        auto &state = it->second;
        // 对当前所有等待者交付同一条连接，各自获得独立强引用。
        for (auto &waiter : state.waiters) {
          bool expected = false;
          // 已被超时或停机认领的条目不能再写入成功结果。
          if (waiter->fulfilled.compare_exchange_strong(expected, true)) {
            // 在唤醒前保留连接，避免发布者退出后等待者拿不到对象。
            waiter->transport = transport;
            // 通知获取协程恢复并复核失效与路径状态。
            waiter->baton.post();
          }
        }
        // 释放本批登记引用，后到请求会进入新的等待集合。
        state.waiters.clear();
        // 并行首个就绪结果只交付连接，其他端口尚未收尾时仍保留启动权。
        if (roundFinished) {
          // 最终结果到达后才允许下一批请求启动新循环。
          state.state = ConnState::kIdle;
        }
      },
      addr);
}

// 单次可重试失败先通知希望切换地址的请求，其余请求继续等待。
void ConnectionManager::wakeFailFastWaiters(const AddressList &addr, const Status &error) {
  // 用状态分片锁保护筛选和摘除，防止与登记或超时删除交错。
  stateShards_.withLock(
      [&](ConnStateMap &map) {
        auto it = map.find(addr);
        // 状态已被撤销时没有快速失败条目可通知。
        if (it == map.end()) {
          return;
        }
        auto &waiters = it->second.waiters;
        // 先拷贝待摘除条目的共享引用，避免遍历期间修改原集合。
        folly::small_vector<WaiterEntryPtr, 4> failFastWaiters;
        // 逐项检查同组调用者各自的失败策略。
        for (auto &waiter : waiters) {
          // 只有明确要求快速失败的等待者才离开当前重试轮次。
          if (waiter->failFast) {
            // 暂存目标条目，保留普通请求在原集合中的位置。
            failFastWaiters.push_back(waiter);
          }
        }
        // 逐个摘除已选条目，再与其独立超时任务竞争结果写入权。
        for (auto &waiter : failFastWaiters) {
          // 从共享等待集合移除，避免后续重试成功重复交付。
          waiters.erase(waiter);
          bool expected = false;
          // 若超时已经获胜则由超时任务负责最终通知。
          if (waiter->fulfilled.compare_exchange_strong(expected, true)) {
            // 复制本次状态，外层可据错误类型决定是否保留该地址。
            waiter->error = error;
            // 唤醒轮询协程，让它及时把剩余预算分给下一地址。
            waiter->baton.post();
          }
        }
      },
      addr);
}

// 独立计时任务获胜后只撤销自己的等待记录。
void ConnectionManager::removeWaiter(const AddressList &addr, const WaiterEntryPtr &waiter) {
  // 与批量唤醒和循环退出共用状态分片锁。
  stateShards_.withLock(
      [&](ConnStateMap &map) {
        auto it = map.find(addr);
        // 原组可能已结束，迟到清理不能创建新的状态条目。
        if (it != map.end()) {
          // 按条目身份删除，不影响其他等待者或同地址的新一轮请求。
          it->second.waiters.erase(waiter);
        }
      },
      addr);
}

// 共享循环遇到终止错误时结束整批等待并移除建连状态。
void ConnectionManager::wakeWaitersError(const AddressList &addr, Status error) {
  // 通知和撤销组状态在同一把锁内完成，后到请求可重新发起建连。
  stateShards_.withLock(
      [&](ConnStateMap &map) {
        auto it = map.find(addr);
        // 状态已不存在时无需向后续请求补发旧错误。
        if (it == map.end()) return;
        auto &state = it->second;
        // 所有尚在等待的调用方都应收到最终状态，无需再区分快速失败策略。
        for (auto &waiter : state.waiters) {
          bool expected = false;
          // 独立超时或停机已经认领的条目保留先到的结果。
          if (waiter->fulfilled.compare_exchange_strong(expected, true)) {
            // 为每个成功认领的条目复制错误，保留底层消息与本地标记。
            waiter->error = error;
            // 发布错误后唤醒对应获取协程，由它决定是否再查池兜底。
            waiter->baton.post();
          }
        }
        // 释放状态表对本批条目的引用，计时任务仍可自行退出。
        state.waiters.clear();
        // 终止当前循环对该组的建连占用。
        state.state = ConnState::kIdle;
        // 删除失败状态，后续请求重新创建等待集合和重试循环。
        map.erase(it);
      },
      addr);
}

}  // namespace hf3fs::net
