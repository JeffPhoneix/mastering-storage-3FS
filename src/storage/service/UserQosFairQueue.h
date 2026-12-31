#pragma once

#include <cstdint>
#include <folly/Function.h>
#include <memory>
#include <optional>
#include <vector>

#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"

namespace hf3fs::storage {

// Equal-share fair queue for low-priority disk IO. All operations on the same
// physical disk share its service clock and in-flight IO budget.
// 低优先级客户端读写按用户竞争同一物理盘的槽位，即使读写分桶限速也共用调度深度。
class UserQosFairQueue {
  // 调度状态由队列、申请协程和已发放的许可共同持有。
  struct State;

 public:
  // 调用方先把同一物理盘的读段或写负载合并为一笔申请。
  struct Charge {
    // 物理盘索引决定与哪些请求共享在途计数和服务时钟。
    uint32_t diskIndex{};
    // 限流器按带宽与操作数估算服务纳秒数，用于比较用户已获服务量。
    uint64_t cost{};  // estimated disk service time, in a common unit for reads and writes
    // 默认占一个槽位，超深度批次按整盘深度占位但保留完整成本。
    uint64_t ios{1};  // number of physical IOs submitted together
  };

  // 许可持有各盘槽位，批读在本地作业完成后、链头写在转发前主动归还，早退由析构归还。
  class Permit {
   public:
    // 空许可无须归还槽位，可表示调度关闭时的成功。
    Permit() = default;
    // 禁止复制构造，避免同一批槽位被归还两次。
    Permit(const Permit &) = delete;
    // 禁止复制赋值，持有者只能转交归还责任。
    Permit &operator=(const Permit &) = delete;
    // 移动构造转走状态指针，源对象析构时不再释放。
    Permit(Permit &&) noexcept = default;
    // 移动赋值先归还旧批次，调用方也可赋空值提前释放。
    Permit &operator=(Permit &&other) noexcept;
    // 即使磁盘操作前发生错误，析构也会归还已取得的槽位。
    ~Permit();

   private:
    // 仅队列可以把成功的调度结果包装为有效许可。
    friend class UserQosFairQueue;
    // 接管调度状态和已按深度折算的逐盘占位清单。
    Permit(std::shared_ptr<State> state, std::vector<Charge> charges);

    // 强引用使许可可在队列外壳销毁后继续归还槽位。
    std::shared_ptr<State> state_;
    // 释放依据是实际占用的槽位数，服务成本已经在授权时记账。
    std::vector<Charge> charges_;
  };

  // 每个队列建立一套跨盘共享的调度状态。
  UserQosFairQueue();
  // 禁止复制出另一个共享同一调度域的队列入口。
  UserQosFairQueue(const UserQosFairQueue &) = delete;
  // 禁止通过赋值替换仍有请求排队的调度状态。
  UserQosFairQueue &operator=(const UserQosFairQueue &) = delete;

  // One charge per participating disk. A permit reserves all disks together and
  // returns their slots on destruction. An indivisible batch larger than a disk's
  // depth occupies it alone. Zero depth disables scheduling; zero wait is try-only.
  // Invoke onQueued only when the request must wait, outside the scheduler lock.
  // 返回有值后 dispatchUserQos 仍须预留等级额度，空值在请求未过期时转为限流错误。
  CoTask<std::optional<Permit>> acquire(uint32_t uid,
                                        std::vector<Charge> charges,
                                        uint32_t maxInFlight,
                                        uint32_t maxPendingPerUid,
                                        Duration maxWait,
                                        folly::Function<void() noexcept> onQueued = {});

 private:
  // 所有申请从此取得同一状态，互斥锁和逐盘索引封装在实现中。
  std::shared_ptr<State> state_;
};

}  // namespace hf3fs::storage
