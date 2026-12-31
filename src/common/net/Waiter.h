#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <folly/experimental/coro/Baton.h>
#include <mutex>
#include <vector>

#include "common/net/Network.h"
#include "common/net/RDMAControl.h"
#include "common/net/Transport.h"
#include "common/serde/MessagePacket.h"
#include "common/utils/Duration.h"
#include "common/utils/RobinHood.h"
#include "common/utils/Shards.h"
#include "common/utils/Status.h"

namespace hf3fs::net {

// Wake up the waiting caller.
// 异步调用按编号等待响应，发送失败、定时到期或断链清扫也能结束等待。
class Waiter {
 public:
  // is singleton.
  // 发送线程、解包线程和定时线程必须访问同一张等待表。
  static Waiter &instance();
  // 停止并等候计时线程退出，避免它继续访问即将销毁的分片。
  ~Waiter();

  // 等待项由 ClientContext 调用协程持有，表内仅保存引用。
  struct Item {
    // 调用方在发送后等待此信号，即使应答提前到达也能观察到完成。
    folly::coro::Baton baton;
    // 持有响应正文的底层字节，直到调用方读完包内的载荷视图。
    IOBufPtr buf;
    // 保存解出的响应包，业务返回值由唤醒后的协程继续反序列化。
    serde::MessagePacket<> packet;
    // 收到响应时保留 OK，业务成败还要由 ClientContext 解码载荷中的 Result 才能确定。
    Status status = Status::OK;
    // 指向最近绑定的发送连接，准备重试时可暂时清空。
    TransportPtr transport;
    // 反向流控申请成功后由此项持有传输配额，完成时归还。
    RDMATransmissionPermit permit;
    // 从等待项构造计到反向申请开始，接管许可时重置，归还时再算占用时长。
    RelativeTime timestamp = RelativeTime::now();
  };

  // 在组包前登记调用方的等待项，返回写入请求包的编号。
  size_t bind(Item &item) {
    // 每个发送线程独享一段左闭右开的编号区间。
    thread_local size_t start = 0, end = 0;
    // 首次使用或本段用尽时才竞争全局计数器。
    if (UNLIKELY(start >= end)) {
      // 一次领取整段编号，其他线程从后续区间开始。
      start = uuid_idx_.fetch_add(kShardsSize);
      // 记录本段上界，避免继续取到别的线程已领取的编号。
      end = start + kShardsSize;
    }

    // 当前编号交给本次请求，下一次从紧邻位置继续。
    auto uuid = start++;
    // 在编号对应的分片锁内登记引用，与查找和移除互斥。
    shards_.withLock([&](Map &map) { map.emplace(uuid, item); }, uuid);
    // 调用方用同一编号关联线上包、写节点和定时任务。
    return uuid;
  }

  // 为在途请求绑定实际连接，传入空指针可解除旧连接关联。
  bool setTransport(size_t uuid, TransportPtr transport) {
    // 在同一把分片锁内查找并改绑，避免连接清理插入两步之间。
    return shards_.withLock(
        [&](Map &map) {
          // 只更新仍登记的请求，不能凭旧写节点重新创建等待项。
          auto it = map.find(uuid);
          // 超时或应答可能先于重发到达。
          if (it == map.end()) {
            // 通知写链过滤掉已无调用方等待的节点。
            return false;
          }
          // 绑定时保留强引用供反向查询和超时处置，解绑只清空连接，保留编号和原期限。
          it->second.transport = std::move(transport);
          // 允许写链保留这个请求，离锁后仍可能发生超时。
          return true;
        },
        uuid);
  }

  // 将获准的 RDMA 配额交给原请求，成功时返回反向申请前的准备耗时。
  std::optional<Duration> setTransmissionPermit(size_t uuid,
                                                RDMATransmissionPermit &&permit,
                                                RelativeTime startTime,
                                                const Transport *expectedTransport = nullptr) {
    // 和完成路径共用编号分片锁，避免配额装入已经摘除的等待项。
    return shards_.withLock(
        [&](Map &map) -> std::optional<Duration> {
          // 申请配额可能挂起，恢复后须重新定位原请求。
          auto it = map.find(uuid);
          // 请求已结束、已有许可或指定连接与当前绑定不符时拒绝移交。
          if (it == map.end() || it->second.permit ||
              (expectedTransport && it->second.transport.get() != expectedTransport)) {
            // 保留调用方的许可所有权，让 RDMAControl 立即归还配额。
            return std::nullopt;
          }
          // 此后由应答或失败路径负责释放这份许可。
          it->second.permit = std::move(permit);
          // 用申请开始时间减旧起点排除排队等待，并从接管时刻重新计时。
          return startTime - std::exchange(it->second.timestamp, RelativeTime::now());
        },
        uuid);
  }

  // 普通响应只按编号匹配，即使请求已改绑，旧连接上的响应仍可先完成它。
  void post(const serde::MessagePacket<> &packet, IOBufPtr buff) {
    // 摘除编号取得唯一完成权，迟到或重复的应答找不到目标。
    auto item = find(packet.uuid);
    // 仅获胜的应答能写入调用方仍在等待的对象。
    if (item) {
      // 先接管底层缓冲，保证下方复制的载荷视图仍有存储支撑。
      item->buf = std::move(buff);
      // 保存包头、时间戳及载荷视图，业务解码留给调用方。
      item->packet = packet;
      // 没有参与反向流控的请求无需返还配额。
      if (item->permit) {
        // 按接管许可后的实际时长归还资源，随后才允许调用方继续。
        item->permit.release(RelativeTime::now() - item->timestamp);
      }
      // 发布结果后调用协程可能销毁等待项，此后不能再解引用。
      item->baton.post();
    }
  }

  // 失败路径须先摘除映射或持有分片锁，空指针表示本次未取得完成权。
  static void error(Item *item, Status status) {
    // 仅持有有效等待项的路径可以发布错误。
    if (item) {
      // 调用协程先检查此状态，失败时跳过响应解码。
      item->status = status;
      // 失败也必须解除已取得的传输配额占用。
      if (item->permit) {
        // 用同一传输起点统计失败前的占用时间。
        item->permit.release(RelativeTime::now() - item->timestamp);
      }
      // 状态和许可处理完毕后才唤醒，唤醒后不再访问该项。
      item->baton.post();
    }
  }

  // 供重试和定时任务过滤已结束的请求，结果只反映查询瞬间。
  bool contains(size_t uuid) {
    // 在分片锁内读取成员关系，不把表内引用带出锁外。
    return shards_.withLock([&](Map &map) { return map.contains(uuid); }, uuid);
  }

  // A reverse RPC may only confirm a request sent on its own connection.
  // 反向状态查询还须证明当前连接就是原请求的发送连接。
  bool contains(size_t uuid, const Transport *transport) {
    // 在同一临界区观察编号和连接，防止重试改绑导致误判。
    return shards_.withLock(
        [&](Map &map) {
          // 反向请求携带的是原请求编号，查询本身不夺取完成权。
          auto it = map.find(uuid);
          // 拒绝空连接，避免与等待重新分配连接的空绑定匹配。
          return transport != nullptr && it != map.end() && it->second.transport.get() == transport;
        },
        uuid);
  }

  // 到期任务先摘除等待项，只有仍在途的请求会收到超时。
  void timeout(size_t uuid) { error(find(uuid), Status(RPCCode::kTimeout)); }
  // 发送失败同样竞争完成权，但返回独立错误码以区分等待超时。
  void sendFail(size_t uuid) { error(find(uuid), Status(RPCCode::kSendFailed)); }

  // 连接两侧收尾后，结束仍绑定此连接且未被移交重试的请求。
  void clearPendingRequestsOnTransportFailure(Transport *tr) {
    // 逐片持锁扫描，其他分片仍可独立绑定或完成请求。
    shards_.iterate([tr](Map &map) {
      // 删除会改变迭代位置，因此由两个分支分别推进游标。
      for (auto it = map.begin(); it != map.end();) {
        // 表中引用指向协程持有的对象，唤醒后不能继续访问它。
        Item *item = &it->second;
        // 跳过其他连接以及已解绑准备重发的请求。
        if (item->transport.get() == tr) {
          // 即使原期限未到也按超时唤醒，此处先通知再删除，分片锁阻止其他路径重复完成。
          error(item, Status(RPCCode::kTimeout));
          // 从表内删除引用并接续遍历，避免再次通知同一请求。
          it = map.erase(it);
        } else {
          // 不匹配的项仍要等待各自的应答或期限。
          ++it;
        }
      }
    });
  }

  // ClientContext 交接后登记一次，计时记录只含编号和毫秒期限，换连接重发不重新计时。
  void schedule(uint64_t uuid, std::chrono::milliseconds timeout);

 private:
  // 首次构造单例时启动专用计时线程。
  Waiter();

  // 在一个临界区完成查找和摘除，返回值只供获胜者结束请求。
  Item *find(size_t uuid) {
    // 与改绑、许可移交和断链扫描使用同一编号分片锁。
    return shards_.withLock(
        [&](Map &map) -> Item * {
          // 根据响应或定时任务携带的编号查找原调用。
          auto it = map.find(uuid);
          // 其他路径已摘除时不能再次触碰调用协程。
          if (it == map.end()) {
            // 让应答和错误入口都能静默忽略重复完成。
            return nullptr;
          }
          // 先取得外部等待项地址，删除映射不会销毁协程中的对象。
          auto item = &it->second;
          // 在解锁前撤销可见性，阻止下一条完成路径取得同一地址。
          map.erase(it);
          // 返回后由调用者填写结果并发信号结束等待。
          return item;
        },
        uuid);
  }

  // 在后台合并新任务，按最早期限唤醒仍挂起的请求。
  void run();

 private:
  // 全局计数器指向下一段可领取的编号起点，零也是有效编号。
  std::atomic<size_t> uuid_idx_{0};

  // 用八位确定等待表的分片规模。
  constexpr static auto kShardsBit = 8u;
  // 这 256 个分片的数量同时用作每线程取号步长。
  constexpr static auto kShardsSize = (1u << kShardsBit);
  // 编号映射到协程内的等待项引用，表不拥有其生命周期。
  using Map = robin_hood::unordered_map<size_t, Item &>;
  // 按编号散列选择互斥锁，断链时逐片扫描全部映射。
  Shards<Map, kShardsSize> shards_;

  // for timer.
  // 定时记录只保留值，调用协程先结束也不会留下悬空引用。
  struct Task {
    // 到期时用编号重新争取完成权。
    uint64_t uuid;
    // 保存单调时钟的绝对毫秒数，避免系统时间校准改变等待期限。
    int64_t runTime;
    // 反转比较方向，让标准堆顶始终对应最早到期任务。
    bool operator<(const Task &o) const { return runTime > o.runTime; }
  };

  // 发送线程分片暂存新期限，由计时线程批量取走。
  class TaskShard {
   public:
    // 返回新任务是否提前了本片最早期限，供上层决定是否通知。
    bool schedule(uint64_t uuid, int64_t runTime);
    // 用调用方清空的向量换走本片任务，堆操作留在锁外。
    void exchangeTasks(std::vector<Task> &out);

   private:
    // 串行化生产者追加和计时线程交换，保护任务与片内最小值的一致性。
    std::mutex mutex_;
    // 最大值表示自上次取走后尚无任务。
    int64_t nearestRunTime_ = std::numeric_limits<int64_t>::max();
    // 同片线程只在此追加，任务顺序稍后由计时堆决定。
    std::vector<Task> tasks_;
  };

  // 析构时请求后台循环退出，配合条件变量唤醒等待线程。
  std::atomic<bool> stop_ = false;
  // 计时任务按生产线程分到十三片，与请求编号分片相互独立。
  constexpr static auto kTaskShardNum = 13u;
  // 各片独立收集期限，计时线程每轮逐个交换。
  std::array<TaskShard, kTaskShardNum> taskShards_;

  // 保护全局最近期限与进入条件等待的衔接，避免生产者通知被漏掉。
  std::mutex mutex_;
  // 新期限提前或析构时通知唯一的计时线程。
  std::condition_variable cond_;
  // 汇总新登记的最早期限，休眠前还会与私有堆顶比较。
  int64_t nearestRunTime_ = std::numeric_limits<int64_t>::max();
  // 计时线程复用此向量接收各片任务，减少批量搬运时的分配。
  std::vector<Task> reserved_;

  // 单个后台线程独占到期堆，生产者只操作暂存分片。
  std::jthread thread_;
};

}  // namespace hf3fs::net
