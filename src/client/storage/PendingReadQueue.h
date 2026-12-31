#pragma once

#include <folly/Try.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/Mutex.h>
#include <list>
#include <memory>
#include <vector>

#include "common/utils/Coroutine.h"

namespace hf3fs::storage::client {

// Pending batches stay mutable until their sender has both concurrency permits.
// Each entry is one indivisible batch produced by the caller.
// 同一节点上等待并发许可的读批次可以合并，普通读和多段读各用一条队列。
template <typename Params, typename Value>
class PendingReadQueue {
 public:
  // 创建队列时固定目的节点，后续入队无需再次比较节点号。
  explicit PendingReadQueue(uint32_t node)
      : node_(node) {}

  // 一个发送方与所有合入者共享批次，封批后发送方才能在锁外展开读指针。
  struct Batch {
    // 首个提交者确定整批的请求参数和两项容量上限。
    Batch(const Params &params, uint32_t node, size_t maxOps, size_t maxBytes)
        // 复制参数也保留了路由快照的共享所有权。
        : params(params),
          node(node),
          maxOps(maxOps),
          maxBytes(maxBytes) {}

    // 合批要求路由、用户及只读标记、重试轮次、超时、校验和传输选项都相符。
    Params params;
    // 发送时将这个整数还原为目的 NodeId。
    uint32_t node;
    // 按展开后的 ReadIO 数限制合入量，首份即使超限也要整份保留。
    size_t maxOps;
    // 另一项上限按请求读取的字节数计算。
    size_t maxBytes;
    // 已入队的批次只能持队列锁追加，独占的新批次可由创建者直接填充。
    void append(Value value, size_t numOps, size_t numBytes) {
      // 移入的是读指针视图，提交协程仍须让指针数组及读对象活到完成通知。
      entries.push_back(std::move(value));
      // 累计各份视图的元素数，封批后据此为扁平指针数组预留空间。
      ops += numOps;
      // 用本次请求的长度扣减后续可用额度，实际返回长度此时尚未知。
      bytes += numBytes;
    }

    // 每个元素保留一份完整提交，发送方依次拼接并通过原指针回填各项结果。
    std::vector<Value> entries{};
    // 空批次还没有读操作，首次追加后才占用操作额度。
    size_t ops = 0;
    // 合入前从零开始累计字节，避免只按条数限制大块读取。
    size_t bytes = 0;
    // 发送方在结果写入且批次离队后统一唤醒等待者。
    folly::coro::Baton done{};
    // 保存发送协程的布尔结果或异常，各项读是否成功仍要检查各自的 lengthInfo。
    folly::Try<bool> result{};
    // 默认等待两级许可，符合内联条件的独立批次可由提交方置位跳过。
    bool bypassSemaphores = false;
  };

  // 入队同时分配发送责任，合入者只等待同一份结果。
  struct EnqueueResult {
    // 即使封批从链表移除，提交者也能凭共享引用等到完成。
    std::shared_ptr<Batch> batch;
    // 只有新建批次的协程负责申请许可并发送。
    bool sender;
  };

  // Join only if the entire caller batch fits; never split a contribution.
  // 在一次加锁内选批、追加并确定发送方，防止两个提交者同时占用剩余额度。
  CoTask<EnqueueResult> enqueue(const Params &params,
                                Value value,
                                size_t ops,
                                size_t bytes,
                                size_t maxOps,
                                size_t maxBytes) {
    // 与封批共用协程锁，持锁期间只修改队列和批次，不等待发送许可。
    auto lock = co_await mutex_.co_scoped_lock();
    // 空指针表示目前还没有可接纳整份请求的批次。
    std::shared_ptr<Batch> selected;
    // 按入队先后检查仍开放的批次，允许跳过参数不同或容量不足的早期批次。
    for (const auto &batch : pending_) {
      // Subtraction avoids overflow and keeps oversized atomic batches alone.
      // 先确认上限及参数一致且存量未超限，再用剩余额度同时容纳全部操作和字节。
      if (batch->maxOps == maxOps && batch->maxBytes == maxBytes && batch->params == params && batch->ops <= maxOps &&
          batch->bytes <= maxBytes && ops <= maxOps - batch->ops && bytes <= maxBytes - batch->bytes) {
        // 保留命中批次的共享引用，离开锁后仍能等待它。
        selected = batch;
        // 命中首个可用批次就停止，避免重复加入。
        break;
      }
    }
    // 未命中才由本次提交者担任发送方。
    bool sender = !selected;
    // 即使这份请求单独超限，也创建独立批次而不拆分。
    if (sender) {
      // 沿用本队列的目的节点并记录当前限制，防止跨配置合批。
      selected = std::make_shared<Batch>(params, node_, maxOps, maxBytes);
    }
    // 新建与合入都只追加一次，后来的提交者会看到更新后的余量。
    selected->append(std::move(value), ops, bytes);
    // 已命中的批次仍在链表中，无需再次登记。
    if (sender) {
      // 发送方等待许可期间，其他协程可以找到这个批次。
      pending_.push_back(selected);
    }
    // 返回时释放作用域锁，调用方按角色发送或等待完成通知。
    co_return EnqueueResult{std::move(selected), sender};
  }

  // 正常取得两级许可后封批，提前失败时也要先封批再允许等待者释放视图。
  CoTask<void> seal(std::shared_ptr<Batch> batch) {
    // 等待正在追加的协程离开临界区，使最后一份提交也能被发送方看到。
    auto lock = co_await mutex_.co_scoped_lock();
    // 仅撤销队列持有的引用，后续入队再也选不到这个批次。
    pending_.remove(batch);
  }

 private:
  // 节点标识在队列存续期固定，供每个新批次继承。
  const uint32_t node_;
  // 串行化查找、额度更新和移除，封批后的结果发布由完成通知协调。
  folly::coro::Mutex mutex_;
  // 只保存仍接受合入的批次，已发送或清理中的封闭批次由提交者继续持有。
  std::list<std::shared_ptr<Batch>> pending_;
};

}  // namespace hf3fs::storage::client
