#pragma once

#include <folly/experimental/coro/Baton.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <queue>
#include <unordered_map>
#include <utility>

#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Shards.h"

namespace hf3fs {

// 同一限流器的各个键共用这份上限配置，实际占用量按键分别统计。
class ConcurrencyLimiterConfig : public ConfigBase<ConcurrencyLimiterConfig> {
  // 默认每个键只放行一个任务，热更新时要求上限为正，避免队列失去接手机会。
  CONFIG_HOT_UPDATED_ITEM(max_concurrency, 1u, ConfigCheckers::checkPositive);
};

// 按 Key 分配并发名额，N 决定哈希分片数，落入同一分片的不同键只共享互斥锁。
template <class Key, size_t N = 16>
class ConcurrencyLimiter {
 private:
  // 每个活跃键保留一份计数和等待队列，两者都在所属分片锁内修改。
  struct State {
    // 计入已经交给被唤醒协程的名额，尚在队列中的申请不占名额。
    uint32_t concurrency{};
    // 先进先出地借用等待协程帧中的信号，排队期间这些帧必须存活。
    std::queue<std::reference_wrapper<folly::coro::Baton>> queue{};
  };
  // 同一键的并发申请复用同一项，最后一个名额归还时才清除该项。
  using Map = std::unordered_map<Key, State>;
  // 守卫跨越分片临界区保存迭代器，使用期间须避免同片哈希表重哈希使其失效。
  using It = typename Map::iterator;
  // 借用外部配置，申请和归还时都读取当时的上限。
  const ConcurrencyLimiterConfig &config_;
  // 各分片独立持有状态表和互斥锁，锁只覆盖名额管理。
  Shards<Map, N> shards_;

 public:
  // 配置对象须比限流器活得更久，构造时不复制热更新值。
  ConcurrencyLimiter(const ConcurrencyLimiterConfig &config)
      : config_(config) {}

  // 一个守卫占一个名额，ResyncWorker 按块持有至重试结束，VerifyWorker 则按批持有至转发收齐结果。
  struct Guard {
    // 记住发放名额的限流器、分片和表项，以便退出作用域时原路归还。
    Guard(ConcurrencyLimiter &limiter, std::size_t pos, It it)
        : limiter_(&limiter),
          pos_(pos),
          it_(it) {}
    // 禁止复制，避免两个析构函数重复归还同一名额。
    Guard(const Guard &) = delete;
    // 移动守卫时连同表项位置一起转移归还责任。
    Guard(Guard &&o)
        // 清空原守卫的指针，使协程返回过程中被移走的临时对象析构时跳过归还。
        : limiter_(std::exchange(o.limiter_, nullptr)),
          pos_(o.pos_),
          it_(o.it_) {}
    // 正常退出和错误早退均由仍持有名额的守卫触发交接。
    ~Guard() { limiter_ == nullptr ? void() : limiter_->unlock(pos_, it_); }

   private:
    // 非空表示仍需归还，外部必须保证限流器在此期间存活。
    ConcurrencyLimiter *limiter_;
    // 归还时据此取得与申请时相同的分片锁。
    std::size_t pos_;
    // 指向当前键的计数和队列，归还时无需再次查键。
    It it_;
  };

  // 重同步的元数据和转发阶段各用独立实例申请键零，同一阶段的所有链共享上限。
  CoTask<Guard> lock(const Key &key) {
    // 每次申请独享一个信号，排队时将它留在挂起的协程帧中。
    folly::coro::Baton baton;
    // 对键哈希取模，后续入队和交接都使用这个位置。
    auto pos = shards_.position(key);
    // 在同一把分片锁内完成余量检查和占用或入队，避免归还方错过等待者。
    auto [it, succ] = shards_.withLockAt(
        [&](Map &map) {
          // 首次申请创建零计数状态，键已存在时沿用其计数和队列。
          auto [it, succ] = map.emplace(key, State{});
          // 无论是否新建都操作表内原项，让归还方看到本轮修改。
          auto &state = it->second;
          // 调大上限本身不会唤醒队首，新申请即使看到已有排队者也能先用新增名额。
          if (state.concurrency < config_.max_concurrency()) {
            // 离开临界区前先计入本次占用，防止其他申请重复领取。
            ++state.concurrency;
            // 外层的成功标志表示已获名额，与插入表项是否成功无关。
            return std::make_pair(it, true);
          }
          // 满额时只登记信号引用，让持有者归还时按队首顺序唤醒。
          state.queue.push(std::ref(baton));
          // 保留原表项位置供唤醒后构造守卫，标志为假表示仍需等交接。
          return std::make_pair(it, false);
        },
        pos);
    // 出锁后归还方可能先发信号，Baton 会保留通知，随后等待也能直接继续。
    if (!succ) {
      // 这里只等归还方移交名额，没有超时出队路径，分页重同步拿到守卫后还要复查停机和路由。
      co_await baton;
    }
    // 两条路径都已占有一个名额，被唤醒者无需再次增加计数。
    co_return Guard{*this, pos, it};
  }

 private:
  // 根据守卫保存的位置归还一个名额，同时处理等待者和运行中下调的上限。
  void unlock(size_t pos, It it) {
    // 与申请方互斥，避免交接队首时另一归还方重复选中它。
    shards_.withLockAt(
        [&](Map &map) {
          // 通过守卫的迭代器取回该键状态，最后一个持有者退出前表项应仍存在。
          auto &state = it->second;
          // 只有曾经计入占用的守卫才能进入归还路径。
          assert(state.concurrency > 0);
          // 有等待者时优先判断能否直接转交，避免先减计数再重新竞争。
          if (!state.queue.empty()) {
            // 当前占用未超过新上限时原名额可复用，等于上限也无需缩减。
            if (state.concurrency <= config_.max_concurrency()) {
              // wake up the next waiting baton.
              // 先取出信号引用的副本，弹出队首后仍可通知对应协程。
              auto next = std::move(state.queue.front());
              // 在发信号前移除队首，后续归还只会看到剩余等待者。
              state.queue.pop();
              // 在分片锁内通知一个等待者，计数保持不变，通知后不再访问该信号。
              next.get().post();
            } else {
              // give up.
              // 缩容后占用仍超限，本次只收回名额，队首继续等后续归还。
              --state.concurrency;
            }
          // 无人接手时扣减占用，只有最后一个守卫负责删除表项。
          } else if (--state.concurrency == 0) {
            // remove current state.
            // 此时既无等待者也无持有者，下一次申请可从零开始。
            map.erase(it);
          }
        },
        pos);
  }
};

}  // namespace hf3fs
