#include "UserQosFairQueue.h"

#include <algorithm>
#include <cassert>
#include <deque>
#include <folly/experimental/coro/Promise.h>
#include <folly/experimental/coro/Timeout.h>
#include <mutex>
#include <set>
#include <tuple>
#include <unordered_map>
#include <utility>

namespace hf3fs::storage {

// 同一把锁保护所有磁盘的排队和授权，使跨盘批次不会只占到部分槽位。
struct UserQosFairQueue::State {
  // A service tag accumulates 64-bit request costs. Relative ranks can be
  // negative when another disk has delayed a multi-disk request.
  // 用浮点服务量累计大额成本，并允许相对磁盘时钟的差值为负。
  using Tag = long double;
  // 请求本体随申请协程存活，各盘队列只借用其地址，协程返回前必须全部摘除。
  struct Request {
    // 同一用户在每块盘上各有一条先进先出队列。
    uint32_t uid;
    // 排序后每盘一项，申请成功时整份清单交给许可。
    std::vector<Charge> charges;
    // 保存本次申请采用的每盘槽位上限。
    uint32_t depth;
    // 从进入调度开始计时，排序和等锁也占用等待预算。
    RelativeTime arrival;
    // 正值限定等待时长，非正值只允许当场尝试。
    Duration maxWait;
    // 标记是否仍被各盘引用，超时收尾时据此避免重复摘除。
    bool linked{};
    // 摘除时记录是否已占位，唤醒本身不能证明授权成功。
    bool granted{};
    // 混合调度每轮重算各盘相对服务量的平均值。
    Tag rank{};
    // 全局入队序号让相同服务量的请求在所有盘上顺序一致。
    uint64_t sequence{};
    // 记录最先需要腾出槽位的盘在申请清单中的位置。
    std::optional<size_t> drainPivot{};
    // 首个瓶颈缓解后保持联合等待，避免空位在各盘间反复错开。
    bool drainAll{};
    // 只有正等待预算才按时间判过期，恰好耗尽时也不再授权。
    bool expired() const { return maxWait > Duration::zero() && RelativeTime::now() - arrival >= maxWait; }
    // 确定需要挂起才安装通知端，摘除时移交给锁外唤醒列表。
    folly::coro::Promise<void> wake{};
  };

  // 每条流代表一个用户在一块盘上的已获服务量和未授权请求。
  struct Flow {
    // 发放许可时加上整笔成本，队列暂空时仍可能保留领先量。
    Tag finish{};
    // 同用户后来的小请求不能越过尚未获准的大批次。
    std::deque<Request *> waiting;
  };

  // 每盘独立计量在途槽位和虚拟服务时间，读写共用这些状态。
  struct Disk {
    // 只统计已授权且尚未归还的槽位，超大批次按深度封顶。
    uint64_t inFlight{};
    // 新用户从此处起算，归还槽位时若已无在途和排队请求则归零。
    Tag clock{};
    // 按用户编号保存活跃队列及仍领先于时钟的空闲流。
    std::unordered_map<uint32_t, Flow> flows;
    // One ordered entry per active uid, plus unspent service debt for idle uids.
    // 每个活跃用户只索引队首，先比较已获服务量再比较入队序号。
    std::set<std::tuple<Tag, uint64_t, Request *>> heads;
    // 按已获服务量排列无积压的用户，时钟追上后即可删除其记录。
    std::set<std::pair<Tag, uint32_t>> dormant;
    // 统计涉及本盘的多盘等待请求，包括尚未到达队首的请求。
    size_t multiPending{};
    // 仅在本轮混合选择中阻止后续候选使用此盘，不代表已经占位。
    bool blocked{};  // scratch for the atomic multi-disk pass
  };

  // A continuation may run inline and re-enter the scheduler. Declare these
  // before the lock so they signal only after unlocking. A detached promise
  // keeps its own state alive if the waiting coroutine concurrently times out.
  // 在锁守卫之前构造，利用逆序析构把可能重入调度器的通知推迟到解锁后。
  struct Wakeups {
    // 移入通知端后，即使申请协程超时退出也无须再解引用请求。
    std::vector<folly::coro::Promise<void>> promises;
    // 当前临界区的状态变更全部完成后才批量通知。
    ~Wakeups() {
      // 逐个完成本轮已摘除请求的通知端。
      for (auto &promise : promises) {
        // 只通知等待结束，协程需重新加锁检查授权结果。
        promise.setValue();
      }
    }
  };

  // 串行化申请、许可归还与超时撤队，防止检查容量后被其他路径抢占。
  std::mutex mutex;
  // 物理盘索引映射到调度状态，首次申请时建立。
  std::unordered_map<uint32_t, Disk> disks;
  // 在锁内跨盘统一分配序号，避免各盘对同时到达的批次排序不同。
  uint64_t nextSequence{};

  // 在锁内检查整批容量，此处不改变任何盘的占用。
  bool fits(const Request &req) const {
    // 任一参与盘不足就不能立即发放整批许可。
    return std::ranges::all_of(req.charges, [&](const Charge &charge) {
      // 槽位需求已截到深度以内，改用减法比较可避免在途量加法溢出。
      return disks.at(charge.diskIndex).inFlight <= req.depth - charge.ios;
    });
  }

  // An idle uid retains the cost of service it already received. Once the disk
  // clock catches up, a returning uid would start at that clock anyway.
  // 回收已被磁盘时钟追上的空闲流，再次到达时从当前时钟起算即可。
  static void pruneDormant(Disk &disk) {
    // 按完成标记从小到大删除，首项仍领先时后续项也都应保留。
    while (!disk.dormant.empty() && disk.dormant.begin()->first <= disk.clock) {
      // 从用户表中移除已无等待者和剩余领先量的流。
      disk.flows.erase(disk.dormant.begin()->second);
      // 同步删除空闲索引，下一轮检查新的最小标记。
      disk.dormant.erase(disk.dormant.begin());
    }
  }

  // 将同一请求挂到所有参与盘，只有各盘都排到本用户队首才可授权。
  void enqueue(Request &req) {
    // 即便跨越多块盘也只领取一个全局序号。
    req.sequence = nextSequence++;
    // 进入排队状态，后续退出必须通过移除路径清理所有引用。
    req.linked = true;
    // 每盘独立维护本用户的排队次序和服务起点。
    for (const auto &charge : req.charges) {
      // 申请检查阶段已创建所有盘记录。
      auto &disk = disks.at(charge.diskIndex);
      // 新用户从默认空流开始，老用户沿用已有服务记录。
      auto &flow = disk.flows[req.uid];
      // 仅空队列转为活跃时需要建立新的队首索引。
      if (flow.waiting.empty()) {
        // 用户重新活跃，移出可回收集合以免等待期间被清理。
        disk.dormant.erase({flow.finish, req.uid});
        // 保留先前多获的服务量，久未活动也不能积攒额外优先权。
        flow.finish = std::max(flow.finish, disk.clock);
        // 用本次服务前的标记排序，首笔成本再大也有机会轮到。
        disk.heads.emplace(flow.finish, req.sequence, &req);
      }
      // 追加借用指针，已有队首时后继不单独参加排序。
      flow.waiting.push_back(&req);
      // 多盘请求即使排在队尾也会使该盘进入混合调度。
      disk.multiPending += req.charges.size() > 1;
    }
  }

  // 统一摘除获准、过期或取消的请求，只有获准才占槽并计费。
  void remove(Request &req, bool grant, Wakeups &wakeups) {
    // 在同一临界区逐盘清理，其他申请看不到部分摘除的状态。
    for (const auto &charge : req.charges) {
      // 按入队时的盘号找到对应队首索引。
      auto &disk = disks.at(charge.diskIndex);
      // 入队时建立的用户流在摘除前必须仍然存在。
      auto it = disk.flows.find(req.uid);
      auto &flow = it->second;
      // 只有队首变动才需要重建有序索引。
      bool head = flow.waiting.front() == &req;
      // 队首获准或退出后，同用户的下一笔才有资格竞争。
      if (head) {
        // 暂存时钟候选值，等新队首确定后再限制推进幅度。
        auto nextClock = disk.clock;
        // 过期或取消的队首不占用容量，也不推进虚拟时间。
        if (grant) {
          // Compare attained service before this IO; even a very expensive
          // first IO gets a turn. Advance virtual time by the portion of new
          // service earned by each backlogged uid. The uid pays its full cost.
          // 先记入实际预留槽位，后续调度立即看到剩余容量。
          disk.inFlight += charge.ios;
          // 用移除前的活跃用户数平分时钟增量，起点不早于当前用户标记。
          nextClock = std::max(disk.clock, flow.finish) + static_cast<Tag>(charge.cost) / disk.heads.size();
        }
        // 必须在更改用户标记前用旧排序键删除队首。
        disk.heads.erase({flow.finish, req.sequence, &req});
        // 获准用户承担完整成本，其他用户只受磁盘时钟推进影响。
        if (grant) {
          // 大批次即使槽位被截断也按原始成本推迟下一次服务。
          flow.finish += charge.cost;
        }
        // 从用户队列去掉当前请求，后续不再通过该盘访问它。
        flow.waiting.pop_front();
        // 仍有积压时让下一笔继承更新后的服务标记。
        if (!flow.waiting.empty()) {
          // 只提升最早到达的后继，保持用户内顺序。
          auto *next = flow.waiting.front();
          // 用后继自身的序号打破跨用户平局。
          disk.heads.emplace(flow.finish, next->sequence, next);
        // 队列已空但服务标记领先时保留记录，防止重新排队抹去成本。
        } else if (flow.finish > disk.clock) {
          // 将空闲用户按标记挂入待回收集合。
          disk.dormant.emplace(flow.finish, req.uid);
        } else {
          // 没有积压也没有领先量，用户记录可立即删除。
          disk.flows.erase(it);
        }
        // 仅发放槽位后才提交新时钟，无须等磁盘操作完成。
        if (grant) {
          // A large grant must not place a newcomer far behind a small
          // backlogged tenant. Its next turn starts with the least-served head.
          // 还有其他队首时，用最少获服务者限制新用户的起点。
          if (!disk.heads.empty()) {
            // 避免一次昂贵授权把新用户推到现有队首很远之后。
            nextClock = std::min(nextClock, std::get<0>(*disk.heads.begin()));
          }
          // 即使队首落后也不让磁盘时钟倒退。
          disk.clock = std::max(disk.clock, nextClock);
          // 及时释放已被新时钟追上的空闲用户记录。
          pruneDormant(disk);
        }
      } else {
        // 非队首只能撤销，调度器不得越过前驱授权。
        assert(!grant);
        // Cancellation can remove a follower from the bounded per-uid FIFO.
        // 删除中途退出的后继，无须改变当前队首的排序键。
        std::erase(flow.waiting, &req);
      }
      // 与入队时逐盘递增配对，最后一笔跨盘等待离开后可恢复单盘调度。
      disk.multiPending -= req.charges.size() > 1;
    }
    // 所有盘上的借用指针已清除，恢复的协程无须再次撤队。
    req.linked = false;
    // 独立保存是否取得槽位，供即时返回和异步恢复两条路径读取。
    req.granted = grant;
    // 当场完成的申请还没有通知端，不需要额外唤醒。
    if (req.wake.valid()) {
      // 转移通知责任，避免在持有调度锁时同步恢复等待协程。
      wakeups.promises.push_back(std::move(req.wake));
    }
  }

  // Independent disks need only the front of the ordered head set. A grant
  // updates one tenant in O(log(active uids)), even when many slots free up.
  // 没有跨盘依赖时只需反复考察本盘服务量最小的队首。
  void dispatchSingles(Disk &disk, Wakeups &wakeups) {
    // 每次移除都可能提升新的队首，直到队列清空或容量不足。
    while (!disk.heads.empty()) {
      // 从有序索引首项取出当前应优先服务的请求。
      auto *req = std::get<2>(*disk.heads.begin());
      // 过期请求只需摘除，不再为它检查容量。
      bool grant = !req->expired();
      // 未过期的首选请求放不下时停止，防止小请求连续绕过它。
      if (grant && !fits(*req)) {
        break;
      }
      // 授权或清理过期项后重新按更新过的服务量选择。
      remove(*req, grant, wakeups);
    }
  }

  // A batch must head its uid's FIFO on every participating disk. Among
  // competing heads use mean attained service relative to their disks, then
  // enqueue order. This gives crossing batches the same ordering on each disk.
  // 对涉及多盘的竞争统一排序，每轮允许互不重叠的批次分别获准。
  void dispatchMixed(Wakeups &wakeups) {
    // 临时列表只在锁内借用各申请协程中的请求。
    std::vector<Request *> heads;
    // 有授权或过期移除就重新计算队首，直到本轮没有进展。
    for (;;) {
      // 丢弃上轮次序，服务量和队首都可能已变化。
      heads.clear();
      // 扫描全部盘以覆盖通过其他批次间接相连的队列。
      for (auto &[index, disk] : disks) {
        // 上一轮的阻挡只影响当轮选择，不跨轮保留。
        disk.blocked = false;
        // 没有多盘等待者的盘可独立连续授权。
        if (!disk.multiPending) {
          // 直接处理本盘所有能推进的单盘队首。
          dispatchSingles(disk, wakeups);
          // 独立盘不再参与本轮全局排序。
          continue;
        }
        // 枚举本盘各用户的第一笔请求，后继暂不参与。
        for (const auto &entry : disk.heads) {
          // 有序索引的第三项指向跨盘共享的请求本体。
          auto *req = std::get<2>(entry);
          // 只由排序后的首盘收集请求，避免同一批次多次入选。
          if (req->charges.front().diskIndex != index) {
            continue;
          }
          // 累加相对各盘时钟的差值，避免比较不同盘的绝对时间。
          Tag sum = 0;
          // 先假设所有盘都已轮到本请求，遇到前驱即撤销资格。
          bool head = true;
          // 逐盘确认同一用户没有排在本批次之前的请求。
          for (const auto &charge : req->charges) {
            // 每盘都有自己的虚拟时钟和用户流。
            const auto &other = disks.at(charge.diskIndex);
            // 使用同一用户在该盘上的服务历史参与比较。
            const auto &tenant = other.flows.at(req->uid);
            // 任一盘尚有前驱时整批不能出队。
            if (tenant.waiting.front() != req) {
              // 排除该候选，已经累加的部分服务量不再使用。
              head = false;
              break;
            }
            // 差值越小表示相对该盘进度已获服务越少。
            sum += tenant.finish - other.clock;
          }
          // 只有所有盘都排在本用户队首的批次才能参加排序。
          if (head) {
            // 取平均避免仅因涉及盘数多就放大相对服务差距。
            req->rank = sum / req->charges.size();
            // 收集一次供本轮统一比较，尚未占用槽位。
            heads.push_back(req);
          }
        }
      }
      // 用同一顺序解决多个批次在不同盘上的交叉竞争。
      std::ranges::sort(heads, [](const Request *a, const Request *b) {
        // 先选平均相对服务量小的批次，相同时先入队者优先。
        return std::tie(a->rank, a->sequence) < std::tie(b->rank, b->sequence);
      });
      // 仅移除请求才算进展，单纯标记阻挡不能触发忙循环。
      bool progress = false;
      // 依次尝试本轮候选，较早的选择会限制后续可用磁盘。
      for (auto *req : heads) {
        // 过期检查先于阻挡检查，受阻请求也能及时退出。
        if (req->expired()) {
          // 清除所有盘上的引用并通知未获准。
          remove(*req, false, wakeups);
          // 移除可能暴露后继，下一轮需重新选取。
          progress = true;
          continue;
        }
        // 与本轮已选或正为前序请求腾位的盘重叠时跳过整批。
        if (std::ranges::any_of(req->charges, [&](const Charge &c) { return disks.at(c.diskIndex).blocked; })) {
          continue;
        }
        // 比较每盘剩余容量与已经截断的槽位需求。
        auto deficient = [&](const Charge &c) { return disks.at(c.diskIndex).inFlight > req->depth - c.ios; };
        // 找出清单中首个放不下本批次的盘。
        auto full = std::ranges::find_if(req->charges, deficient);
        // 全部盘容量足够才能一次授权。
        if (full == req->charges.end()) {
          // 本轮先标记全部参与盘，避免沿用旧排名再次分配同盘。
          for (const auto &charge : req->charges) {
            // 后续与该盘重叠的请求留待重新排序。
            disks.at(charge.diskIndex).blocked = true;
          }
          // 同步更新各盘占用和用户成本，通知延迟到解锁后。
          remove(*req, true, wakeups);
          // 已改变队首和容量，允许下一轮继续分配。
          progress = true;
        } else {
          // Drain one deficient disk first. Other disks can continue to serve
          // any number of requests. Once that disk is ready, drain all the
          // participating disks so the batch cannot chase free slots forever.
          // 初次受阻才选择瓶颈，后续不随瞬时空位反复切换。
          if (!req->drainPivot) {
            // 保存申请内下标，后续即使首个不足的盘变化也能找回原盘。
            req->drainPivot = full - req->charges.begin();
          }
          // 从请求自身的稳定清单取得要优先腾位的盘。
          const auto &pivot = req->charges[*req->drainPivot];
          // 首个瓶颈盘已有足够空位而其他盘仍不足时，从本轮起改为给所有参与盘腾位。
          req->drainAll |= !deficient(pivot);
          // 已进入联合阶段时阻止后续候选消耗任一参与盘的空位。
          if (req->drainAll) {
            // 遍历整批涉及的盘，包括已经有足够空位的盘。
            for (const auto &charge : req->charges) {
              // 只阻挡本轮后续分配，仍未向请求发放部分许可。
              disks.at(charge.diskIndex).blocked = true;
            }
          } else {
            // 首个瓶颈尚未缓解时只保护这块盘，其他盘仍可服务。
            disks.at(pivot.diskIndex).blocked = true;
          }
        }
      }
      // 没有授权或过期移除时退出，等待下一次容量或队列变化。
      if (!progress) {
        return;
      }
    }
  }

  // 根据变动盘是否牵涉跨盘等待选择调度范围。
  void dispatch(const std::vector<Charge> &changed, Wakeups &wakeups) {
    // 只要一块变动盘关联多盘请求，就可能影响清单外的盘。
    if (std::ranges::any_of(changed, [&](const Charge &c) { return disks.at(c.diskIndex).multiPending; })) {
      // 重新计算所有相互依赖的候选及其顺序。
      dispatchMixed(wakeups);
    } else {
      // 没有跨盘依赖时只访问此次变动的盘。
      for (const auto &charge : changed) {
        // 用该盘的有序队首直接填补可用槽位。
        dispatchSingles(disks.at(charge.diskIndex), wakeups);
      }
    }
  }

  // 许可释放时先归还整批槽位，再让等待请求竞争空位。
  void release(const std::vector<Charge> &charges) {
    // 通知列表比锁守卫晚析构，恢复的协程可以重新进入调度。
    Wakeups wakeups;
    // 归还与申请共用状态锁，防止新申请看到只归还了一半的批次。
    std::lock_guard lock(mutex);
    // 汇总任一变动盘是否有等待者，避免无事可做时重排。
    bool hasWaiters = false;
    // 每盘按许可实际取得的数量归还一次。
    for (const auto &charge : charges) {
      // 有效许可只引用授权时已存在的磁盘。
      auto &disk = disks.at(charge.diskIndex);
      // 任一盘队首非空就需要在整批归还后尝试调度。
      hasWaiters |= !disk.heads.empty();
      // 归还量不能超过在途量，否则无符号减法会回绕。
      assert(disk.inFlight >= charge.ios);
      // 只释放并发槽位，已计入的服务成本不会随完成撤销。
      disk.inFlight -= charge.ios;
      // 盘上既无在途也无排队请求时结束这一轮服务历史。
      if (disk.inFlight == 0 && disk.heads.empty()) {
        // 清掉空闲索引，避免旧标记影响下一轮竞争。
        disk.dormant.clear();
        // 此时没有活跃队列，可以一起清掉保留的用户记录。
        disk.flows.clear();
        // 下次从相同的零起点开始比较各用户。
        disk.clock = 0;
      }
    }
    // 有等待者时才用最新容量重新选择。
    if (hasWaiters) {
      // 仍在锁内完成再分配，等待者在解锁后收到通知。
      dispatch(charges, wakeups);
    }
  }
};

// 创建由队列和后续许可共同持有的状态。
UserQosFairQueue::UserQosFairQueue()
    : state_(std::make_shared<State>()) {}

// 将本次授权的状态引用和逐盘归还清单一并移入许可。
UserQosFairQueue::Permit::Permit(std::shared_ptr<State> state, std::vector<Charge> charges)
    : state_(std::move(state)),
      charges_(std::move(charges)) {}

// 替换许可时先结清当前占位，再接手来源批次。
UserQosFairQueue::Permit &UserQosFairQueue::Permit::operator=(Permit &&other) noexcept {
  // 自移动不能归还仍由自身持有的槽位。
  if (this != &other) {
    // 空许可或已移走的许可没有待归还资源。
    if (state_) {
      // 归还旧批次可能唤醒新的申请者，必须使用旧清单。
      state_->release(charges_);
    }
    // 转移强引用后来源许可不再承担释放责任。
    state_ = std::move(other.state_);
    // 与新状态配套接管每块盘的实际占位数。
    charges_ = std::move(other.charges_);
  }
  return *this;
}

// 正常离开作用域和错误早退共用同一归还路径。
UserQosFairQueue::Permit::~Permit() {
  // 状态指针为空表示没有授权或责任已转走。
  if (state_) {
    // 批量释放并触发等待队列重新调度。
    state_->release(charges_);
  }
}

// 尝试整体占位，不能立即完成时以协程内请求排队并在恢复后核对授权。
CoTask<std::optional<UserQosFairQueue::Permit>> UserQosFairQueue::acquire(uint32_t uid,
                                                                          std::vector<Charge> charges,
                                                                          uint32_t maxInFlight,
                                                                          uint32_t maxPendingPerUid,
                                                                          Duration maxWait,
                                                                          folly::Function<void() noexcept> onQueued) {
  // 深度为零或没有磁盘工作时直接返回有值的空许可。
  if (maxInFlight == 0 || charges.empty()) {
    co_return Permit{};
  }
  // 在排序和取锁前开始计时，准备开销也计入等待上限。
  const auto arrival = RelativeTime::now();
  // 保留当前协程的取消令牌，异步恢复后还需复查。
  const auto &cancel = co_await folly::coro::co_current_cancellation_token;
  // 开始前已取消就拒绝，不留下任何队列记录。
  if (cancel.isCancellationRequested()) {
    co_return std::nullopt;
  }
  // Callers aggregate physical IOs per disk. Reject duplicate disk entries
  // before altering any state. Clamp only the number of occupied slots, never
  // the service cost of an oversized batch.
  // 按盘号排序使重复项相邻，也确定混合调度的唯一收集盘。
  std::ranges::sort(charges, {}, &Charge::diskIndex);
  // 在改动共享状态之前逐项检查并规范化请求。
  for (size_t i = 0; i < charges.size(); ++i) {
    // 就地修改申请副本，后续许可沿用同一份清单。
    auto &charge = charges[i];
    // 重复盘会重复挂队，零次操作不会占位，两者都拒绝。
    if ((i && charges[i - 1].diskIndex == charge.diskIndex) || charge.ios == 0) {
      co_return std::nullopt;
    }
    // 超深度批次要等本盘调度槽位全部归还，未走公平队列的读写不计入在途量。
    charge.ios = std::min<uint64_t>(maxInFlight, charge.ios);
    // 最小成本为一，避免零成本请求反复占用相同服务标记。
    charge.cost = std::max<uint64_t>(1, charge.cost);
  }

  // 协程跨挂起持有状态，恢复和清理无需再访问队列外壳。
  auto state = state_;
  // 请求存放在协程帧内，直到所有盘都摘除其地址才能结束。
  State::Request req{.uid = uid,
                     .charges = std::move(charges),
                     .depth = maxInFlight,
                     .arrival = arrival,
                     .maxWait = maxWait};
  // 等待端留在锁外作用域，只有真正排队才绑定通知。
  folly::coro::Future<void> future;
  {
    // 即时调度也可能唤醒其他请求，先创建延迟通知列表。
    State::Wakeups wakeups;
    // 在同一锁内完成容量检查、入队和通知端安装，避免错过归还。
    std::lock_guard lock(state->mutex);
    // 只有所有盘都无排队且放得下才可走直接授权路径。
    bool uncontended = true;
    // 即使某盘有竞争也继续检查其他盘的用户排队上限。
    for (const auto &c : req.charges) {
      // 首次访问按盘号建立状态，后续调度可直接按键查找。
      auto &disk = state->disks[c.diskIndex];
      // 有任何排队者时不能凭空闲槽位越过已有顺序。
      uncontended &= disk.heads.empty() && disk.inFlight <= maxInFlight - c.ios;
      // 只查询当前用户，不为尚未获准的检查创建空流。
      auto it = disk.flows.find(uid);
      // 任一盘上该用户已有积压且达到上限就拒绝整批，每批只算一个等待名额，获准后不再计入。
      if (it != disk.flows.end() && !it->second.waiting.empty() && it->second.waiting.size() >= maxPendingPerUid) {
        co_return std::nullopt;
      }
    }
    // 正等待预算可能在取锁期间耗尽，此时连空闲盘也不再占用。
    if (req.expired()) {
      co_return std::nullopt;
    }
    // 所有盘都能直接接收时跳过队列和通知对象的创建。
    if (uncontended) {
      // 在同一把锁内更新整批磁盘的服务时钟和在途量。
      for (const auto &c : req.charges) {
        // 复用前一轮容量检查建立的盘状态。
        auto &disk = state->disks.at(c.diskIndex);
        // 即便无人等候，该用户仍可能留有领先的服务标记。
        auto it = disk.flows.find(uid);
        // 存在历史记录时先计入此前已获的服务量。
        if (it != disk.flows.end()) {
          // 时钟至少推进到该用户原来的标记，避免重返时抹去成本。
          disk.clock = std::max(disk.clock, it->second.finish);
        }
        // 没有其他排队用户分摊，整笔成本都推进磁盘时钟。
        disk.clock += c.cost;
        // 新时钟可能已追上其他空闲用户的标记。
        State::pruneDormant(disk);
        // 扣除规范化后的槽位，许可释放时按同一数值归还。
        disk.inFlight += c.ios;
      }
      // 直接把整批归还责任移交调用方，不触发排队回调。
      co_return Permit{state, std::move(req.charges)};
    }
    // 有竞争时先进入所有盘的用户队列，再按公平顺序选择。
    state->enqueue(req);
    // 新请求本身放得下才立即发起一轮竞争。
    if (state->fits(req)) {
      // 容量足够也可能由其他用户先获准，需再检查自身状态。
      state->dispatch(req.charges, wakeups);
    }
    // 本轮获准就直接返回，不创建异步等待端。
    if (req.granted) {
      co_return Permit{state, std::move(req.charges)};
    }
    // 已被摘除却未获准表示调度期间过期，无须再次撤队。
    if (!req.linked) {
      co_return std::nullopt;  // elapsed deadline during dispatch
    }
    // 积压上限或等待时长为零仍可参与上面的即时调度，未获准就必须撤队。
    if (maxPendingPerUid == 0 || maxWait <= Duration::zero() || req.expired()) {
      // 从所有盘撤销借用指针，不计服务成本。
      state->remove(req, false, wakeups);
      // 撤队可能让其他批次成为队首，立即重新尝试分配。
      state->dispatch(req.charges, wakeups);
      co_return std::nullopt;
    }
    // 在锁内配对通知端和等待端，解锁后即使立刻获准也不会漏信号。
    auto pair = folly::coro::makePromiseContract<void>();
    // 请求携带通知端，供摘除路径移走并完成。
    req.wake = std::move(pair.first);
    // 协程保留等待端用于锁外限时等待。
    future = std::move(pair.second);
  }
  // 只有进入等待路径且提供回调时才通知调用方开始观测。
  if (onQueued) {
    // 锁外调用等待统计回调，此时其他线程可能已经完成授权。
    onQueued();
  }

  // timeoutNoDiscard preserves a winning notification when its timer races
  // dispatch. If cancellation wins after a grant, the temporary permit below
  // still releases all slots.
  // 扣除检查、排队和回调耗时，避免重新获得一整段等待预算。
  auto remaining = maxWait - (RelativeTime::now() - req.arrival);
  // 把通知或异常收进结果，先处理并发授权再决定是否返回失败。
  auto notified = co_await folly::coro::co_awaitTry(
      // 负余量按零处理，转为定时器所用的微秒时舍去不足一微秒的部分。
      folly::coro::timeoutNoDiscard(std::move(future), std::max(remaining, Duration::zero()).asUs()));
  // 临时许可在锁外析构，取消与授权同时发生时也能安全归还。
  Permit permit;
  {
    // 撤队可能带动其他请求获准，继续将唤醒推迟到解锁后。
    State::Wakeups wakeups;
    // 重新取得同一把锁，核实等待期间调度器是否已经摘除请求。
    std::lock_guard lock(state->mutex);
    // 仍在队列说明等待先结束，必须主动撤回协程帧中的地址。
    if (req.linked) {
      // 按未授权移除，不为超时或取消额外收费。
      state->remove(req, false, wakeups);
      // 原本被此请求挡住的后继现在可以重新竞争。
      state->dispatch(req.charges, wakeups);
    }
    // 已授权时先接管槽位，即使稍后判定取消也不会泄漏。
    if (req.granted) {
      // 将整批归还责任转入临时许可，离开临界区后才可能释放。
      permit = Permit{state, std::move(req.charges)};
    }
  }
  // 即使已获准，等待异常或此时发现取消也返回空值，临时许可归还槽位但不回滚授权时的计费。
  if (notified.hasException() || cancel.isCancellationRequested() || !req.granted) {
    co_return std::nullopt;
  }
  // 成功时把唯一的归还责任移给调用方。
  co_return std::move(permit);
}

}  // namespace hf3fs::storage
