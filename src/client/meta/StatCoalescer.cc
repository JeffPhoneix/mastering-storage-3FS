#include "StatCoalescer.h"

#include <exception>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>
#include <string_view>
#include <utility>

#include "common/monitor/Recorder.h"

namespace hf3fs::meta::client {
namespace {
// 每个取得批次终态的调用者计一次请求，包括共享错误的调用者。
monitor::CountRecorder requests("meta_client.stat_coalesce.requests");
// 每批领读者计一次查询，回调内部的多次 RPC 尝试仍归为一次。
monitor::CountRecorder queries("meta_client.stat_coalesce.queries");
// 只有直接取用本批结果、未执行回调的跟随者才计入合并数。
monitor::CountRecorder merged("meta_client.stat_coalesce.merged");

// Count on completion, when the returned inode type is known. These operation
// labels describe query shape, not the caller: by-path maps to FUSE LOOKUP and
// by-inode maps to GETATTR, but non-FUSE MetaClient callers are included too.
// 按有无路径、批内角色和最终返回的 inode 类型统计本次调用。
void recordCompletion(bool byPath, bool leader, const folly::Try<Result<Inode>> &result) {
  // 异常、业务失败或未识别的类型都归到 unknown，仍计入请求总数。
  std::string type = "unknown";
  // 先排除回调异常，再排除业务错误，避免统计过程提前抛出批次异常。
  if (result.hasValue() && result.value().hasValue()) {
    // 只借用共享结果做分类，后续等待者仍需读取同一份 inode。
    const auto &inode = result.value().value();
    // 按应答中的实际节点类型归类，按路径和按编号都可能查到目录。
    if (inode.isDirectory())
      type = "dir";
    // 普通文件单独计数，避免把所有非目录查询都算作文件查询。
    else if (inode.isFile())
      type = "file";
    // 未跟随末尾链接时可能直接收到符号链接本身。
    else if (inode.isSymlink())
      type = "symlink";
    // 把管道、套接字等特殊节点与未取得 inode 的情况区分开。
    else if (inode.isSpecial())
      type = "special";
  }
  // 只按路径是否存在划分 lookup 和 getattr，标签不要求调用来自 FUSE。
  const monitor::TagSet tags{{monitor::TagKey::kIo, byPath ? "lookup" : "getattr"}, {monitor::TagKey::kTag, type}};
  // 领读者和跟随者都贡献一次完成记录，作为计算合并比例的总量。
  requests.addSample(1, tags);
  // The first pending reader leads a fresh query: waiting alone saves no RPC.
  // 即使等过上一批，只要自己发起本批读取就计入 queries。
  (leader ? queries : merged).addSample(1, tags);
}
}  // namespace

// 为同一用户、位置和标志组合计算稳定的分片与查表依据。
size_t StatCoalescer::Hash::operator()(const Key &key) const {
  // Spread same-path traffic across users/flags without hashing variable-sized
  // tokens/groups. Full credential equality still determines whether keys match.
  // 用用户编号、主组和标志分散热点路径上的查询，未参与哈希的凭据仍由 Key 比较。
  return folly::hash::hash_combine(key.user.uid.toUnderType(),
                                   key.user.gid.toUnderType(),
                                   key.flags.toUnderType(),
                                   // 把起点 inode 纳入哈希，区分不同目录下的同名查询。
                                   key.path.parent.u64(),
                                   // 单独编码路径是否存在，以区分按 inode 查询和显式传入空路径。
                                   key.path.path.has_value(),
                                   // 直接借用原生路径字节计算哈希，缺省路径只提供空视图。
                                   key.path.path ? std::string_view(key.path.path->native()) : std::string_view{});
}

// 从 MetaClientImpl 接管请求和回调，让同批调用共同等待一次完整查询。
CoTryTask<Inode> StatCoalescer::stat(StatReq request, Read read) {
  // A leader's cancellation must not cancel the shared read for other callers.
  // Deliberately ignore caller cancellation; every caller waits for its batch.
  // Read exceptions still publish a terminal result and wake all waiters.
  // 用空取消令牌运行整个分批过程，避免领读者被取消后留下无人通知的批次。
  co_return co_await folly::coro::co_withCancellation(CancellationToken{}, run(std::move(request), std::move(read)));
}

// 先在分片内决定由谁读，再在锁外等待或执行回调并发布终态。
CoTryTask<Inode> StatCoalescer::run(StatReq request, Read read) {
  // 回调会移走请求，保留原键供收尾时查表和区分 lookup、getattr。
  const Key key{request.user, request.path, request.flags};
  // 记住本键所属分片，入队、接手和清理都必须锁住同一张表。
  const auto shard = shards_.position(Hash{}(key));
  // 每个调用者独立持有所属批次，避免出锁后依赖表项的生命周期。
  std::shared_ptr<Batch> batch;
  // 只有创建待执行批次的调用者需要保留前批，供等待和接手时核对。
  std::shared_ptr<Batch> previous;
  // 默认只等结果，只有在锁内创建批次的调用者才取得领读权。
  bool leader = false;
  // 在同一片锁下查表并登记批次，确保同一批只有一个调用者负责读取。
  shards_.withLockAt(
      [&](Map &map) {
        // 按完整键查找，哈希相同的其他用户不会进入本次查询的队列。
        auto it = map.find(key);
        // 没有在途批次时，首个调用可以直接开始读取。
        if (it == map.end()) {
          // 为这次读取单独分配结果和完成信号，避免复用上一次的通知。
          batch = std::make_shared<Batch>();
          // 直接登记为 active，随后到达的同键请求即使赶在回调前也只能排下一批。
          map.emplace(key, State{batch, nullptr});
          // 新键的首个调用无需等待前驱，出锁后自行执行回调。
          leader = true;
        } else {
          // 已有批次可能已取得旧快照，新请求只能使用它之后的读取。
          auto &state = it->second;
          // 待执行位置为空时，本次调用负责安排下一次读取。
          if (!state.pending) {
            // 从登记到提升为 active 期间都可加入，即使前批已通知、接手者还没拿到锁。
            state.pending = std::make_shared<Batch>();
            // 保存前批的强引用，出锁后即使通知先到也能等待同一个 Baton。
            previous = state.active;
            // 仅创建 pending 的调用者负责把它提升为 active。
            leader = true;
          }
          // 创建者和后续加入者都持有同一批次，后者无需各自等待前批。
          batch = state.pending;
        }
      },
      shard);

  // 跟随者跳过读回调，也不参与索引交接。
  if (!leader) {
    // 在分片锁外等待本批发布，领读者才能重新加锁完成清理。
    co_await batch->done;
    // 通知到达后结果已可读，先按跟随者记账再取出可能含异常的值。
    recordCompletion(key.path.path.has_value(), false, batch->result);
    // 复制业务结果返回，若外层 Try 保存了异常则在此向该调用者传播。
    co_return batch->result.value();
  }

  // 只有排在已有读取之后的领读者需要等待交接。
  if (previous) {
    // 只依赖前批的完成通知，即使前批失败也要为新成员重新查询。
    co_await previous->done;
    // 与新请求竞争同一把片锁，谁先拿到锁决定新请求能否赶上本批。
    shards_.withLockAt(
        [&](Map &map) {
          // 挂起期间同片其他键可能引起重排，接手时按键重新查找表项。
          auto it = map.find(key);
          // 前批有后继时应保留表项，任一批次身份不符都触发致命检查。
          XLOGF_IF(FATAL,
                   it == map.end() || it->second.active != previous || it->second.pending != batch,
                   "StatCoalescer pending batch missing or replaced");
          auto &state = it->second;
          // Seal membership BEFORE starting the next read, including retries.
          // 在发起读取及其重试之前清空待执行位置，后来的请求将另建一批。
          state.active = std::exchange(state.pending, nullptr);
        },
        shard);
  }

  // Also catch exceptions thrown while constructing the callback's task.
  // 把调用回调和等待协程都纳入捕获范围，避免异常绕过通知步骤。
  try {
    // statUncoalesced 内部完成 RPC 重试和必要的文件长度解析，合并器不再重试返回的错误。
    batch->result = folly::Try<Result<Inode>>(co_await read(request));
  // 回调抛异常时仍走与正常返回相同的清理和唤醒路径。
  } catch (...) {
    // 将当前异常存入共享结果，所有成员随后从各自的取值点收到它。
    batch->result = folly::Try<Result<Inode>>(folly::exception_wrapper(std::current_exception()));
  }
  // 读取期间可能有新请求排队，必须重新锁住分片再决定是否删除表项。
  shards_.withLockAt(
      [&](Map &map) {
        // 用读取前保留的键定位当前批次，回调此时可能已移走请求内容。
        auto it = map.find(key);
        // 接手者必须等到通知才能替换 active，提前被替换说明交接约束已破坏。
        XLOGF_IF(FATAL,
                 it == map.end() || it->second.active != batch,
                 "StatCoalescer active batch missing or replaced");
        // 有后继时保留前后两批供接手者校验，无后继才结束这个键的队列。
        if (!it->second.pending) {
          // 移除该键并解锁后，新请求可以在本批 post 前另起查询，本批成员仍持有结果。
          map.erase(it);
        }
      },
      shard);
  // Trigger waiter scheduling/wakeup only after releasing the shard lock.
  // 解锁后一次唤醒本批等待者和可能存在的下一批领读者，允许它们立即继续执行。
  batch->done.post();
  // 通知发出后领读者仍持有本批结果，可独立完成查询计数。
  recordCompletion(key.path.path.has_value(), true, batch->result);
  // Each caller receives its own copy; FUSE can modify attributes independently.
  // 按值交付结果供上层独立调整属性，回调异常也在通知之后才向领读者传播。
  co_return batch->result.value();
}

}  // namespace hf3fs::meta::client
