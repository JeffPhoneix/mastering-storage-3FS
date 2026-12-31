#pragma once

#include <cassert>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/small_vector.h>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>

#include "common/utils/Coroutine.h"
#include "common/utils/Shards.h"

namespace hf3fs {

// 按完整字符串键排队，N 个分片只分摊队列管理开销，同片不同键可同时执行业务。
template <std::size_t N = 256>
class CoLockManager {
  // 每次成功登记都占一个节点，从等待到持有沿用同一份状态。
  struct State {
    // 保存调用方给出的操作标签，供后来者记录队首正在做什么。
    std::string tag;
    // 借用本次请求独有且初始未通知的信号，调用方须让它活到守卫销毁。
    folly::coro::Baton &baton;
    // 记录本次是否请求共享访问，交接时据此划分连续读者。
    bool shared;
  };
  // 守卫凭链表迭代器删除自己的节点，允许同批读者乱序退出。
  using StateIterator = typename std::list<State>::iterator;
  // 每个键的链表前缀是已授权者，余下节点按到达顺序等待。
  struct Queue {
    // 保留持有者直到解锁，使队首标签和等待顺序可在同一把分片锁下读取。
    std::list<State> states;
    // 计入已获授权但尚未从等待中恢复的请求，零表示可以交接。
    std::size_t owners = 0;
    // 只描述当前持有组的模式，队尾可能已有不同模式的请求。
    bool shared = false;

    // 判断新请求能否直接加入当前持有组。
    bool canLock(bool requestShared) const {
      // Do not let a new reader bypass an already queued writer.
      // 空队列允许任意模式进入，非空时只有全员持有且双方都共享才能合并。
      return states.empty() || (shared && requestShared && owners == states.size());
    }
  };
  // 哈希冲突仍按完整键区分队列，最后一个节点离开时删除该键。
  using Map = robin_hood::unordered_map<std::string, Queue>;

 public:
  // 守卫接管一个已登记请求的等待和释放责任，构造完成时可能尚未获锁。
  struct Guard {
    // 用超出分片范围的位置标记尝试失败或已移交责任的守卫。
    static constexpr auto kInvalidPos = std::numeric_limits<std::size_t>::max();
    // 同时保存通知对象和队列定位信息，析构时无需重新按标签查找。
    Guard(CoLockManager &manager,
          folly::coro::Baton &baton,
          std::size_t pos,
          std::string key,
          std::string currentTag,
          StateIterator state)
        // 管理器拥有分片和队列，必须比借用它的守卫活得更久。
        : manager_(manager),
          // 等待和解锁校验都使用登记节点时传入的同一个信号。
          baton_(baton),
          // 失败的非阻塞尝试没有节点，传入无效位置以跳过清理。
          pos_(pos),
          // 自持键值，原调用参数销毁后仍可找到该队列。
          key_(std::move(key)),
          // 固定申请时看到的标签，后续队首变动不会改写这份快照。
          currentTag_(std::move(currentTag)),
          // 保存本次节点的位置，只有有效守卫才可用它解锁。
          state_(state) {}
    // 禁止复制，避免两个析构函数删除同一节点。
    Guard(const Guard &) = delete;
    // 批量锁块时可把局部守卫移入向量，节点和通知对象仍留在原处。
    Guard(Guard &&o)
        : manager_(o.manager_),
          baton_(o.baton_),
          // 取走分片号并使源对象失效，确保只有新守卫负责交接。
          pos_(std::exchange(o.pos_, kInvalidPos)),
          key_(std::move(o.key_)),
          currentTag_(std::move(o.currentTag_)),
          state_(o.state_) {}
    // 已排队的请求即使提前离开作用域也要等到获锁再释放。
    ~Guard() {
      // 跳过未排队的失败尝试和移走后的空守卫。
      if (pos_ != kInvalidPos) {
        // 尚未收到授权时不能按持有者路径扣减计数。
        if (!locked()) {
          // 这里会阻塞析构线程，正常调用应在协程中先等待授权。
          folly::coro::blockingWait(lock());
        }
        // 用登记时的信号和节点归还本键的访问权。
        manager_.unlock(baton_, pos_, key_, state_);
      }
    }

    // check locked or not.
    // 普通申请未就绪时可等待，试锁未就绪则没有排队，移走后的守卫仍引用原信号。
    bool locked() const { return baton_.ready(); }

    // get current locked tag.
    // 试锁成功时返回空串，其余情况返回申请时的队首标签，共享组也只取首位读者的标签。
    auto &currentTag() const { return currentTag_; }

    // lock.
    // 只等待已登记节点的通知，尝试失败后调用此方法不会重新入队。
    [[nodiscard]] CoTask<void> lock() { co_await baton_; }

   private:
    // 借用原管理器以便退出时修改同一张分片表。
    CoLockManager &manager_;
    // 信号由外部持有，批量锁块时由随守卫一起返回的数组提供。
    folly::coro::Baton &baton_;
    // 分片号也承担标识守卫是否需要析构解锁的职责。
    std::size_t pos_;
    // 同一分片可能包含多个块，用原键精确定位。
    std::string key_;
    // 诊断快照不参与授权判定，也不随等待进度更新。
    std::string currentTag_;
    // 指向本请求的链表节点，其他读者先释放不影响该位置。
    StateIterator state_;
  };

  // 申请独占访问，冲突时返回已排队的守卫供调用方等待。
  auto lock(folly::coro::Baton &baton, const std::string &key, const std::string &tag = "") {
    // 关闭共享和仅尝试两种模式，让同键更新依次进入。
    return lockImpl(baton, key, tag, false, false);
  }

  // 申请可与其他读者并行的访问，遇到在先写者仍须排队。
  auto lockShared(folly::coro::Baton &baton, const std::string &key, const std::string &tag = "") {
    // 允许合并读者，不能立即合并时保留等待位置。
    return lockImpl(baton, key, tag, true, false);
  }

  // 可靠更新按目标内的客户端和通道试锁，冲突时直接返回 kChannelIsLocked。
  auto tryLock(folly::coro::Baton &baton, const std::string &key, const std::string &tag = "") {
    // 仅在能立即独占时登记，失败后由上层决定是否重试。
    return lockImpl(baton, key, tag, false, true);
  }

  // 尝试共享访问，排在前面的写请求也能使本次尝试失败。
  auto tryLockShared(folly::coro::Baton &baton, const std::string &key, const std::string &tag = "") {
    // 共享且不排队，调用者只能凭就绪状态判断是否获准进入。
    return lockImpl(baton, key, tag, true, true);
  }

 private:
  // 将判断、排队和登记持有者合并在同一次分片加锁中。
  Guard lockImpl(folly::coro::Baton &baton, const std::string &key, const std::string &tag, bool shared, bool tryOnly) {
    // 预先确定键的分片，守卫释放时复用该下标。
    auto pos = shards_.position(key);
    // 在锁内取出授权结果、标签副本和节点位置，离开回调后才通知。
    auto [acquired, currentTag, state] = shards_.withLockAt(
        [&](Map &map) {
          // 首次访问创建空队列，已有请求则沿用其持有组与等待次序。
          auto &queue = map.try_emplace(key).first->second;
          // 插入前判定能否立即授权，避免把本次请求算作在先等待者。
          auto acquired = queue.canLock(shared);
          // 仅尝试模式遇到冲突时不得留下无人接收通知的节点。
          if (!acquired && tryOnly) {
            // 此时队列必非空，复制队首标签并以尾后位置表示没有登记。
            return std::make_tuple(false, queue.states.front().tag, queue.states.end());
          }
          // 即使立即获锁也保留节点，后续才能按守卫逐个释放。
          auto state = queue.states.emplace(queue.states.end(), State{tag, baton, shared});
          // 排队者的持有计数由前一组最后退出的人登记。
          if (acquired) {
            // 先占用名额，防止发出通知前另一个写者也获准进入。
            ++queue.owners;
            // 新组由首个请求确定模式，加入已有组的只能是读者。
            queue.shared = shared;
          }
          // 成功的非阻塞尝试省去标签复制，其余路径记录此刻队首。
          return std::make_tuple(acquired, acquired && tryOnly ? std::string{} : queue.states.front().tag, state);
        },
        pos);
    // 只有立即获准的请求由申请方自行发信号。
    if (acquired) {
      // 分片锁已释放，返回的守卫可直接通过就绪检查。
      baton.post();
    }
    // 仅尝试失败时放弃析构责任，排队中的普通申请仍须保留分片号。
    return Guard{*this, baton, acquired || !tryOnly ? pos : Guard::kInvalidPos, key, std::move(currentTag), state};
  }

  // 撤销本节点的授权，最后一位持有者负责选出下一组。
  void unlock(folly::coro::Baton &baton, size_t pos, const std::string &key, StateIterator state) {
    // 暂存待通知的信号地址，单个写者可放进内联空间。
    folly::small_vector<folly::coro::Baton *, 1> next;
    // 与同键申请共用分片锁，防止删除旧组与选出新组之间有人插队。
    shards_.withLockAt(
        [&](Map &map) {
          // 用守卫保留的键查找，释放时不应创建新队列。
          auto it = map.find(key);
          // 有效守卫应始终对应一个尚未删除的键。
          if (UNLIKELY(it == map.end())) {
            assert(false);
            // 断言关闭时也要退出回调，避免访问尾后位置。
            return;
          }
          // 后续只改动这个键的持有计数和链表。
          auto &queue = it->second;
          // 没有持有者或节点信号与守卫不符时，不能替其他请求解锁。
          if (UNLIKELY(queue.owners == 0 || &state->baton != &baton)) {
            assert(false);
            // 保留原计数和队列，避免错误交接。
            return;
          }
          // 精确移除本次持有记录，同组其余读者可以继续工作。
          queue.states.erase(state);
          // 只要还有读者未退出，就不能把键交给后面的写者。
          if (--queue.owners != 0) {
            // 本轮不收集通知对象，交接留给最后退出的守卫。
            return;
          }
          // 所有持有者已退出且无人等待时无需保留空队列。
          if (queue.states.empty()) {
            // 回收键和队列，下次申请会重新建立状态。
            map.erase(it);
            // 队列已销毁，不能再读取队首模式。
            return;
          }
          // Grant one writer or the consecutive reader group at the head of the queue.
          // 新队首决定本轮是独占一次还是合并一批读者。
          queue.shared = queue.states.front().shared;
          // 从最早等待的节点开始，按队列顺序划出可同时进入的前缀。
          for (auto &waiter : queue.states) {
            // 首个节点一定获准，之后若已授予写者或遇到下一个写者就停止。
            if (queue.owners != 0 && (!queue.shared || !waiter.shared)) {
              // 保留边界及其后所有节点的等待顺序。
              break;
            }
            // 在唤醒任何协程前先把整组计入持有者。
            ++queue.owners;
            // 只带出外部信号的地址，锁外不再遍历可能变化的链表。
            next.push_back(&waiter.baton);
          }
        },
        pos);
    // Posting can resume a coroutine inline, so it must happen outside the shard mutex.
    // 整组已计入 owners，即使首个读者在通知下一人前就解锁，也不会提前放行写者。
    for (auto *baton : next) {
      // 被唤醒者可能当场执行并解锁，通知后不再访问其节点。
      baton->post();
    }
  }

 private:
  // 每片互斥量仅保护表与队列变更，业务执行期间由节点维持访问权。
  Shards<Map, N> shards_;
};

}  // namespace hf3fs
