#include "common/net/WriteItem.h"

#include <atomic>
#include <utility>

#include "common/monitor/Recorder.h"
#include "common/net/Transport.h"
#include "common/net/Waiter.h"

namespace hf3fs::net {

monitor::CountRecorder toIOVecCPUTime{"common_net_to_io_vec_cpu_time"};
monitor::CountRecorder advanceCPUTime{"common_net_advance_cpu_time"};

// 放弃链中剩余节点，部分写过的首项也按发送失败收尾。
void WriteList::clear() {
  // 以首项为游标直到整条链清空。
  while (head_ != nullptr) {
    // 响应和原始数据没有本地等待项，只需回收。
    if (head_->isReq()) {
      // 竞争该编号的完成权，超时已先发生时不会重复通知。
      Waiter::instance().sendFail(head_->uuid);
    }
    // 用池指针托住旧首项，取出后继后再让它析构。
    WriteItemPtr old{head_};
    // 在旧节点仍有效时推进链头，避免回池后访问其链接。
    head_ = head_->next.load(std::memory_order_acquire);
  }
  // 清除已失效的尾地址，恢复空链边界。
  tail_ = nullptr;
}

// 连接发送失败后，拆出可从帧首重新发送的请求链。
WriteList WriteList::extractForRetry() {
  // 新链在遇到第一个合格请求前保持为空。
  WriteItem *newHead = nullptr;
  // 单独维护尾指针以按遍历顺序串接保留项。
  WriteItem *newTail = nullptr;

  // 每轮从原链移走一项，留下的节点最终由返回值持有。
  while (head_ != nullptr) {
    // 先保存原后继，当前节点可能被重新链接或立即释放。
    auto next = head_->next.load(std::memory_order_acquire);
    // 只对请求递增计数，用旧值比较上限，预算为零时不重试。
    if (head_->isReq() && head_->retryTimes++ < head_->maxRetryTimes) {
      // 尝试解绑以避开旧连接清扫，忽略返回值，重试调度前还会按编号过滤。
      Waiter::instance().setTransport(head_->uuid, nullptr);
      // 第一项没有前驱，需同时建立新链两端。
      if (newTail == nullptr) {
        // 保留原节点及完整帧，旧连接的短写偏移不会随它转移。
        newHead = newTail = head_;
      } else {
        // 把上一个保留项接到当前项，跨过中间被丢弃的节点。
        newTail->next.store(head_, std::memory_order_release);
        // 新的末项将在循环结束时统一截断。
        newTail = head_;
      }
    } else {
      // 仅耗尽重试次数的请求需要通知发送方。
      if (head_->isReq()) {
        // 仍在等待的请求以 kSendFailed 结束，随后断链清扫不会再将它记作超时。
        Waiter::instance().sendFail(head_->uuid);
      }
      // 预算耗尽的请求和不能重发的响应在此回池。
      WriteItemPtr old{head_};
    }
    // 继续沿保存的原链前进，避免走入刚拼好的新链。
    head_ = next;
  }

  // 原链已被消费，析构时不再拥有任何节点。
  tail_ = nullptr;
  // 若曾保留节点，末项仍可能指向被剔除的后继。
  if (newTail) {
    // 截断尾链，防止重发遍历访问已回收节点。
    newTail->next.store(nullptr, std::memory_order_release);
  }
  // 把筛选后的首尾所有权一起交给重试路径。
  return WriteList{newHead, newTail};
}

// 每次安排延迟重试前重新确认调用方仍在等待。
WriteList WriteList::extractAliveRequests() {
  // 以空结果开始，所有请求均已结束时可停止重试循环。
  WriteItem *newHead = nullptr;
  // 用末项记录下一笔存活请求的接入位置。
  WriteItem *newTail = nullptr;

  // 遍历整个待重试批次，各请求可能有不同的截止时间。
  while (head_ != nullptr) {
    // 缓存原后继，使删除当前项不影响后续检查。
    auto next = head_->next.load(std::memory_order_acquire);
    // 仅保留仍有本地等待者的请求，检查本身不移除等待项。
    if (head_->isReq() && Waiter::instance().contains(head_->uuid)) {
      // keep it: the caller is still waiting for this request.
      // 首个存活请求决定返回链的起点。
      if (newTail == nullptr) {
        // 以该节点同时初始化首尾，无需复制其正文。
        newHead = newTail = head_;
      } else {
        // 跳过失效节点，将后续存活项串回结果链。
        newTail->next.store(head_, std::memory_order_release);
        // 移动尾游标以便继续追加。
        newTail = head_;
      }
    } else {
      // drop it: non-request item, or the request has already completed/timed out.
      // 直接回收已无等待者的项，无需再上报发送失败。
      WriteItemPtr old{head_};
    }
    // 从删除或保留之前记录的位置继续。
    head_ = next;
  }

  // 原链不再持有被分离出的节点。
  tail_ = nullptr;
  // 全部失效时没有可写的尾节点。
  if (newTail) {
    // 清掉最后一个存活项对原链剩余部分的引用。
    newTail->next.store(nullptr, std::memory_order_release);
  }
  // 空结果使 IOWorker 放弃下一次延迟调度。
  return WriteList{newHead, newTail};
}

// 在进入连接发送队列前逐项改绑，顺便移除已结束的请求。
void WriteList::setTransport(std::shared_ptr<Transport> tr) {
  // 用栈上哨兵统一首节点和后续节点的插入方式。
  WriteItem newHead;
  // 结果为空时尾游标始终停在哨兵上。
  tail_ = &newHead;

  // 逐项检查，避免一个请求超时使同批其他请求也被丢弃。
  while (head_ != nullptr) {
    // 改写链接或释放节点之前先保留后继。
    auto next = head_->next.load(std::memory_order_acquire);
    // 响应无需登记连接，请求必须在分片锁内成功改绑才继续发送。
    if (!head_->isReq() || Waiter::instance().setTransport(head_->uuid, tr)) {
      // keep it.
      // 将保留项接到哨兵或前一有效节点之后。
      tail_->next.store(head_, std::memory_order_release);
      // 让下次追加从最新保留项开始。
      tail_ = head_;
    } else {
      // remove it.
      // 改绑失败表明等待项已消失，释放尚未排队的帧。
      WriteItemPtr old(head_);
    }
    // 转向原链下一项，保留链的尾部稍后统一封闭。
    head_ = next;
  }

  // 去掉栈上哨兵，使首指针只指向真实节点。
  head_ = newHead.next.load(std::memory_order_acquire);
  // 清除末项遗留的原链接，防止串入已剔除节点。
  tail_->next.store(nullptr, std::memory_order_release);
  // 尾游标未移动说明没有任何项通过筛选。
  if (tail_ == &newHead) {
    // 不把栈上哨兵地址留给后续调用。
    tail_ = nullptr;
  }
}

// 将待写链的未发送部分映射到本轮套接字可用的向量数组。
uint32_t WriteListWithProgress::toIOVec(struct iovec *iovec, uint32_t len, size_t &size) {
  // 离开函数时记录构造写向量的耗时，范围不含实际发送。
  auto guard = folly::makeGuard([startTime = std::chrono::steady_clock::now()] {
    auto elapsed = std::chrono::steady_clock::now() - startTime;
    toIOVecCPUTime.addSample(std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  });

  // 统计填入的向量数，和下面累计的字节数分开返回。
  uint32_t n = 0;
  // 仅首项可能已有短写进度，后续二进制帧或原始响应都从首字节开始。
  uint32_t offset = firstOffset_;
  // 重置本轮期望写入量，供调用方识别短写。
  size = 0;
  // 按链顺序逐项填充，遇到链尾或耗尽向量槽即停止。
  for (auto p = head_; p != nullptr && n < len; p = p->next.load(std::memory_order_acquire)) {
    // 一个节点占用一个向量，底层字节仍由原节点持有。
    auto &iov = iovec[n++];
    // 跳过首项已经发出的前缀，让套接字从断点继续读取。
    iov.iov_base = const_cast<uint8_t *>(p->writeBuf()) + offset;
    // 将本段剩余长度同时计入向量和本轮总量。
    size += iov.iov_len = p->writeLength() - offset;
    // 只有第一项存在历史偏移，后续项从头发送。
    offset = 0;
  }
  // 返回实际使用的向量数量，避免套接字访问未填充槽位。
  return n;
}

// 用本轮实际写入字节推进链头，写完节点只释放缓冲，不唤醒应答等待者。
void WriteListWithProgress::advance(size_t written) {
  // 统计本次推进和回收所耗时间，包含短写提前返回的分支。
  auto guard = folly::makeGuard([startTime = std::chrono::steady_clock::now()] {
    auto elapsed = std::chrono::steady_clock::now() - startTime;
    advanceCPUTime.addSample(std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  });

  // 加回此前已发送的前缀，才能与首项完整长度比较。
  written += firstOffset_;
  // 逐项抵扣本次覆盖的字节，直到抵扣完或链已空。
  while (head_ != nullptr && written > 0) {
    // 每换一个节点都要按其实际协议取得完整长度。
    auto currentSize = head_->writeLength();
    // 套接字已接纳整个节点就可回池，之后断链时写链已无法重发这一项。
    if (written >= currentSize) {
      // 余量用于计算下一项已写多少字节。
      written -= currentSize;
      // 让旧首项在此分支结束时析构并归还对象池。
      WriteItemPtr old{head_};
      // 在回收之前取得后继，写完最后一项后首指针为空。
      head_ = head_->next.load(std::memory_order_acquire);
    } else {
      // 剩余量不足一帧，记录相对于当前首项的累计偏移。
      firstOffset_ = written;
      // 保留当前节点，下一轮构造向量时跳过此前缀。
      return;
    }
  }
  // 落在节点边界或整链耗尽时不再有部分写入的前缀。
  firstOffset_ = 0;
}

// 用区别于空指针的哨兵表示生产者已发布链头但尚未接回旧链。
constexpr uintptr_t kUnconnectedState = ~0UL;

// 多个生产者分别以一次原子交换发布各自独占的非空链。
void MPSCWriteList::add(WriteList list) {
  // 先封住尾部，防止消费者把尚未填好的链接误认作链尾。
  list.tail_->next.store(reinterpret_cast<WriteItem *>(kUnconnectedState), std::memory_order_release);
  // 将首项交给共享队列并取得交换前的链头，源链析构不再回收节点。
  auto prevHead = head_.exchange(std::exchange(list.head_, nullptr), std::memory_order_acq_rel);
  // 发布真实后继并放弃尾指针，等待读取此链接的消费者可以继续。
  std::exchange(list.tail_, nullptr)->next.store(prevHead, std::memory_order_release);
}

// 取走当前共享链并逐节点反转，后续入队会形成另一批。
WriteList MPSCWriteList::takeOut() {
  // 将共享入口置空，获得本次需要处理的全部可达节点。
  auto item = head_.exchange(nullptr, std::memory_order_acq_rel);
  // 原首项在反转后成为返回链的末项。
  WriteItem *tail = item;
  // 已反转部分初始为空，第一项将指向空后继。
  WriteItem *prev = nullptr;

  // reverse the list.
  // 逐节点反转整个摘下的链，多节点批次内部顺序也会随之反转。
  while (item) {
    // 保存生产者写入的后继，防止反向链接覆盖遍历路径。
    WriteItem *next;
    // 生产者可能刚交换链头就被抢占，须等它写回旧链头后才能反转当前链接。
    [&] {
      // 只要仍看到未接链标记，就不能解引用或覆盖这个后继。
      for (;;) {
        // 以获取语义读取生产者最后发布的链接。
        next = item->next.load(std::memory_order_acquire);
        // 真实节点和空指针都表示接链已经完成。
        if (reinterpret_cast<uintptr_t>(next) != kUnconnectedState) return;
        // 逐步增加两次检查之间的自旋间隔，减少争用。
        for (int n = 1; n < 1024; n <<= 1) {
          // 每次复查前的暂停次数从 1 逐轮翻倍到 512。
          for (int i = 0; i < n; ++i) {
            folly::asm_volatile_pause();
          }
          // 退避后重新观察链接，不能沿用上次的哨兵值。
          next = item->next.load(std::memory_order_acquire);
          // 一旦生产者补好链接就退出等待，保留取得的后继。
          if (reinterpret_cast<uintptr_t>(next) != kUnconnectedState) return;
        }
        // 多轮自旋仍未接好时让出执行机会，再从头检查。
        std::this_thread::yield();
      }
    }();

    // 将已确认完成发布的节点接到反转部分之前。
    item->next.store(prev, std::memory_order_release);
    // 当前节点成为已反转部分的新首项。
    prev = item;
    // 沿覆盖前保存的后继继续，遇到空指针结束。
    item = next;
  }
  // 新链交给写任务或失败清理路径独占，空批次两端均为空。
  return WriteList{prev, tail};
}

}  // namespace hf3fs::net
