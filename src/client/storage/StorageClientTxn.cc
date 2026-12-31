#include "StorageClientTxn.h"

#include <array>
#include <optional>
#include <unordered_set>

#include "ClientRequestContext.h"
#include "StorageClientHelper.h"
#include "common/utils/SemaphoreGuard.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"
#include "fmt/format.h"

namespace hf3fs::storage::client::txn {

// 汇总各收集器当前轮次计入的可运行事务数，离开轮次时扣回。
std::atomic_int64_t atomic_runnable_transactions;
// 汇总各活动轮次中等待外部任务的事务数。
std::atomic_int64_t atomic_suspended_transactions;
// 统计活跃收集轮次观察到的已退出事务数，不是历史完成总量。
std::atomic_int64_t atomic_completed_transactions;
// 普通读按在途读指针数量计数。
std::atomic_int64_t atomic_pending_raw_reads;
// 组合读按包装对象数计数，一个对象可包含多项读。
std::atomic_int64_t atomic_pending_multi_reads;
// 普通更新包装后与显式组合更新共用在途计数。
std::atomic_int64_t atomic_pending_multi_updates;

// 按状态和轮次采集事务计数的分布。
monitor::DistributionRecorder transaction_states{"txn_client.transaction_states"};
// 记录各类派发任务进入和离开时的在途规模。
monitor::DistributionRecorder pending_io_works{"txn_client.pending_io_works"};
// 按派发容器的元素数观察本轮合批规模。
monitor::DistributionRecorder io_batch_size{"txn_client.io_batch_size"};
// 汇总各组实际结果长度，失败项没有有效长度时贡献零。
monitor::DistributionRecorder io_batch_bytes{"txn_client.io_batch_bytes"};
// 记录收集器收到全部退出通知时的轮次下标。
monitor::DistributionRecorder num_io_loops{"txn_client.num_io_loops"};

// 事务入口、主动等待和存储耗时使用不同标签写入此指标。
monitor::LatencyRecorder transaction_duration{"txn_client.transaction_duration"};
// 分开计量收集、派发和唤醒等阶段的耗时。
monitor::LatencyRecorder io_worker_duration{"txn_client.io_worker_duration"};

// Shared boilerplate for dispatching a batch of IOs with monitoring, latency, and metrics recording.
// 等待一组同类操作完成，按原始读指针或组合对象汇总结果长度。
template <typename Container, typename DispatchFn>
CoTryTask<void> dispatchAndRecord(Container &ios,
                                  std::atomic_int64_t &atomicCounter,
                                  const char *ioType,
                                  const std::string &loopTag,
                                  uint64_t userCallId,
                                  size_t numLoops,
                                  DispatchFn dispatchFn) {
  // 空组无需启动派发，也不产生空批次样本。
  if (ios.empty()) co_return Void{};
  // 将操作类型和收集轮次关联到同一组指标。
  auto tagSet = monitor::instanceTagSet(ioType, loopTag);
  // 进入时增加本组在途项数，退出时由守卫扣回。
  monitor::ScopedCounterWriter counterWriter(pending_io_works, atomicCounter, ios.size(), tagSet);
  // 从派发前计时到当前协程离开，包含等待客户端的时间。
  monitor::ScopedLatencyWriter latencyWriter(io_worker_duration,
                                             monitor::instanceTagSet(fmt::format("processIOs.{}", ioType), loopTag));

  // 等待客户端写回操作结果，此处未将派发函数的返回状态向上转发。
  co_await dispatchFn();
  XLOGF(DBG3, "[{}#{}] Done {} {}", userCallId, numLoops, ios.size(), ioType);

  // 累加各项 resultLen()，无有效长度的子项计零，组合失败时仍可能计入成功子项的字节数。
  auto totalBytes = std::accumulate(ios.begin(), ios.end(), 0ULL, [](size_t sum, const auto &elem) {
    // 编译期识别普通读指针容器，组合读写则按对象访问。
    if constexpr (std::is_pointer_v<std::decay_t<decltype(elem)>>)
      // 从调用方持有的原始读对象取结果长度。
      return sum + elem->resultLen();
    else
      // 组合对象的结果长度由其子操作长度相加得到。
      return sum + elem.resultLen();
  });
  // 按本组元素数采样，组合项不展开计数。
  io_batch_size.addSample(ios.size(), tagSet);
  // 单独记录同组返回的字节总数。
  io_batch_bytes.addSample(totalBytes, tagSet);
  // 包装协程正常结束，逐项成败仍需查看操作结果。
  co_return Void{};
}

// 提交资格检查失败时，直接把错误写回原始操作，不再等待收集器。
void IOWork::setError(Status status) {
  // 按载荷实际类型访问，空载荷的状态通知没有结果需要改写。
  std::visit(
      [&status](auto &p) {
        // 去掉引用和限定符，使分支能匹配变体中声明的类型。
        using T = std::decay_t<decltype(p)>;
        // 组合对象的结果设置接口会同时更新它引用的每个子项。
        if constexpr (std::is_same_v<T, MultiReadIO> || std::is_same_v<T, MultiUpdateIO>) {
          // 将公共状态转换为组合读写使用的结果类型。
          p.setResult(IOResult(status));
        // 普通批次只保存数组视图，没有可统一设置的外层结果。
        } else if constexpr (std::is_same_v<T, std::span<ReadIO>> || std::is_same_v<T, std::span<UpdateOp>>) {
          // 逐项写回失败，调用方恢复后可直接检查原数组。
          for (auto &io : p) io.setErrorCode(status);
        }
      },
      payload);
}

// 在唤醒提交者前把本项端到端耗时记入来源上下文。
void IOWork::complete(hf3fs::SteadyClock::time_point now) {
  // 统一完成时刻减入队前时刻，得到单调时钟刻度数。
  auto elapsed = (now - startTime).count();
  // 按原始提交类型归类，不受派发阶段重新包装的影响。
  switch (event) {
    // 普通读按一次提交累计，数组中多项共享这段等待。
    case ExecutionEvent::BatchRead:
      from->batchReadLatency.fetch_add(elapsed, std::memory_order_relaxed);
      break;
    // 组合读单独归入来源事务的组合读统计。
    case ExecutionEvent::MultiRead:
      from->multiReadLatency.fetch_add(elapsed, std::memory_order_relaxed);
      break;
    // 逐项包装的普通更新仍归入普通更新耗时。
    case ExecutionEvent::BatchUpdate:
      from->batchUpdateLatency.fetch_add(elapsed, std::memory_order_relaxed);
      break;
    // 显式组合更新按整组等待时长记账。
    case ExecutionEvent::MultiUpdate:
      from->multiUpdateLatency.fetch_add(elapsed, std::memory_order_relaxed);
      break;
    // 状态通知不属于存储耗时分类。
    default:
      break;
  }
  // 有等待者才发信号，唤醒后提交协程可能立即销毁信号对象。
  if (completed) completed->post();
}

// 检查当前事务可提交后转移工作项，协程帧保留完成信号直到被唤醒。
CoTask<void> ExecutionContext::enqueueWork(IOWork work) {
  // 原子核对可运行状态但不改变它，允许同一上下文的多个子协程提交。
  auto ok = enterStateOrFail(ExecutionState::Runnable, ExecutionState::Runnable);
  // 处于外部等待或已结束等状态时不能向收集器送工作。
  if (!ok) {
    // 失败直接回填载荷，避免调用方看到未初始化结果。
    work.setError(ok);
    // 未入队就没有对应的完成通知，必须在等待前返回。
    co_return;
  }

  // 计时从提交前开始，包含排队和合批等待。
  work.startTime = hf3fs::SteadyClock::now();
  // 每次提交独占一个信号，其存储位于本次协程帧中。
  folly::coro::Baton baton;
  // 队列项借用信号地址，所有权仍在提交者。
  work.completed = &baton;
  // 将工作项移入共享队列，交给收集器分组和派发。
  ioQueue->enqueue(std::move(work));
  // 即使本组先返回，也要等收集器收齐本轮各组结果并通知本项，唤醒后仍须逐项检查成败。
  co_await baton;
}

// 将调用方提供的非空同链读数组作为一个组合工作项排队。
CoTask<void> ExecutionContext::multiRead(std::span<ReadIO> readIOs,
                                         bool failFastIfChainUnavailable,
                                         std::string_view callerInfo,
                                         void *userCtx,
                                         TargetSelectionMode targetSelectionMode) {
  // 把调用来源传给每个子读，便于定位具体失败项。
  for (auto &io : readIOs) io.callerInfo = callerInfo;
  // 组合对象借用原数组，以首项确定链号并携带快速失败设置和用户指针。
  auto multiReadIO = client->createMultiReadIO(readIOs, failFastIfChainUnavailable, userCtx);
  // 组级失败日志也需要关联同一调用来源。
  multiReadIO.callerInfo = callerInfo;
  // 将组合包装和本次读模式交给队列，返回供调用方等待的任务。
  return enqueueWork(IOWork(this, ExecutionEvent::MultiRead, std::move(multiReadIO), targetSelectionMode));
}

// 保留同链更新的分组边界，等待收集器统一提交。
CoTask<void> ExecutionContext::multiUpdate(std::span<UpdateOp> updateOps,
                                           bool failFastIfChainUnavailable,
                                           std::string_view callerInfo,
                                           void *userCtx) {
  // 为每个子更新记录调用来源。
  for (auto &op : updateOps) op.callerInfo = callerInfo;
  // 用非空数组创建组合更新，快速失败策略和用户指针挂在组上。
  auto multiUpdateIO = client->createMultiUpdateIO(updateOps, failFastIfChainUnavailable, userCtx);
  // 给外层包装补齐组级诊断信息。
  multiUpdateIO.callerInfo = callerInfo;
  // 更新不按读模式分组，只需携带事件和组合载荷。
  return enqueueWork(IOWork(this, ExecutionEvent::MultiUpdate, std::move(multiUpdateIO)));
}

// 提交普通读数组视图，收集器可跨事务合并同一模式的读。
CoTask<void> ExecutionContext::batchRead(std::span<ReadIO> readIOs,
                                         bool failFastIfChainUnavailable,
                                         std::string_view callerInfo,
                                         TargetSelectionMode targetSelectionMode) {
  // 普通读没有组合包装，逐项设置提交属性。
  for (auto &io : readIOs) {
    // 每个读项各自保留调用来源供后续错误日志使用。
    io.callerInfo = callerInfo;
    // 开启后链不可用按永久错误分类，是否仍重试取决于 retry_permanent_error。
    io.failFastIfChainUnavailable = failFastIfChainUnavailable;
  }
  // 将数组视图与模式一起送入队列，原数组须保持到等待结束。
  return enqueueWork(IOWork(this, ExecutionEvent::BatchRead, readIOs, targetSelectionMode));
}

// 以普通更新事件提交数组，单项包装推迟到收集阶段。
CoTask<void> ExecutionContext::batchUpdate(std::span<UpdateOp> updateOps,
                                           bool failFastIfChainUnavailable,
                                           std::string_view callerInfo) {
  // 逐项准备后续拆分仍需保留的属性。
  for (auto &op : updateOps) {
    // 保存原调用来源供子操作诊断。
    op.callerInfo = callerInfo;
    // 拆分时会将此标志传给每个单项组合更新。
    op.failFastIfChainUnavailable = failFastIfChainUnavailable;
  }
  // 队列仅接收视图，结果最终写入该数组。
  return enqueueWork(IOWork(this, ExecutionEvent::BatchUpdate, updateOps));
}

// 直接执行也按本次提交确定读模式，与收集器分组路径一致。
ReadOptions DirectExecutionContext::readOptions(TargetSelectionMode targetSelectionMode) const {
  // Mirrors groupAndDispatchIO: the submission's target selection mode overrides the one
  // configured in options.read().
  // 复制基础读配置，避免并发提交互相改写模式。
  auto opts = options_.read();
  // 即使提交值为默认模式也覆盖原值，后续读选路会补上默认策略。
  opts.targetSelection().set_mode(targetSelectionMode);
  // 返回独立配置，调用协程持有它直到批读结束。
  return opts;
}

// 单事务直接派发一项组合读，省去工作队列往返。
CoTask<void> DirectExecutionContext::multiRead(std::span<ReadIO> readIOs,
                                               bool failFastIfChainUnavailable,
                                               std::string_view callerInfo,
                                               void *userCtx,
                                               TargetSelectionMode targetSelectionMode) {
  // 从准备组合读之前开始计时。
  auto startTime = hf3fs::SteadyClock::now();
  // 逐项关联原始调用，便于子读错误追踪。
  for (auto &io : readIOs) io.callerInfo = callerInfo;
  // 非空同链读共用一个组合请求号，用户指针随包装传递。
  auto multiReadIO = client->createMultiReadIO(readIOs, failFastIfChainUnavailable, userCtx);
  // 组合层报告错误时也能定位原调用。
  multiReadIO.callerInfo = callerInfo;
  // 保持本次覆盖后的读配置跨越异步调用。
  auto readOpts = readOptions(targetSelectionMode);
  // 将局部组合对象作为长度为一的批次，等待其子项结果写回。
  co_await client->batchMultiRead({&multiReadIO, 1}, userInfo_, readOpts);
  // 并发子协程可能同时结束，原子累加本次组合读历时。
  multiReadLatency.fetch_add((hf3fs::SteadyClock::now() - startTime).count(), std::memory_order_relaxed);
}

// 单事务把整组同链更新直接送入组合更新接口。
CoTask<void> DirectExecutionContext::multiUpdate(std::span<UpdateOp> updateOps,
                                                 bool failFastIfChainUnavailable,
                                                 std::string_view callerInfo,
                                                 void *userCtx) {
  // 计时覆盖包装和等待更新结果的阶段。
  auto startTime = hf3fs::SteadyClock::now();
  // 为组内每个更新保留调用来源。
  for (auto &op : updateOps) op.callerInfo = callerInfo;
  // 以首项确定链号，保留整组快速失败策略和用户上下文。
  auto multiUpdateIO = client->createMultiUpdateIO(updateOps, failFastIfChainUnavailable, userCtx);
  // 外层组合项沿用子项的调用来源。
  multiUpdateIO.callerInfo = callerInfo;
  // 等待唯一组合项完成，原始子操作承接实际结果。
  co_await client->batchMultiUpdate({&multiUpdateIO, 1}, userInfo_, options_.write());
  // 将本次等待计入组合更新，避免与普通更新混计。
  multiUpdateLatency.fetch_add((hf3fs::SteadyClock::now() - startTime).count(), std::memory_order_relaxed);
}

// 直接执行普通读，构造原对象地址列表后进入读重试流程。
CoTask<void> DirectExecutionContext::batchRead(std::span<ReadIO> readIOs,
                                               bool failFastIfChainUnavailable,
                                               std::string_view callerInfo,
                                               TargetSelectionMode targetSelectionMode) {
  // 没有读项时不构造请求上下文，也不累计耗时。
  if (readIOs.empty()) co_return;
  // 计时包含指针数组的准备开销。
  auto startTime = hf3fs::SteadyClock::now();
  // 本地列表只借用读对象，不复制数据缓冲区。
  std::vector<ReadIO *> readIOPtrs;
  // 一次预留全部地址空间，遍历时无需扩容。
  readIOPtrs.reserve(readIOs.size());
  // 逐个读取原对象并补齐独立派发所需的信息。
  for (auto &io : readIOs) {
    // 每个操作都能独立报告调用来源。
    io.callerInfo = callerInfo;
    // 链不可用时按本次选择决定是否快速失败。
    io.failFastIfChainUnavailable = failFastIfChainUnavailable;
    // 保留原地址，让重试和结果收集操作同一对象。
    readIOPtrs.push_back(&io);
  }
  // 生成仅用于本次普通读的配置副本。
  auto readOpts = readOptions(targetSelectionMode);
  // 等待带校验和重试的批读结束，随后本地指针数组才可释放。
  co_await client->batchReadDirect(readIOPtrs, userInfo_, readOpts);
  // 按一次普通读提交累计时间，多个子协程之间用原子加合并。
  batchReadLatency.fetch_add((hf3fs::SteadyClock::now() - startTime).count(), std::memory_order_relaxed);
}

// 普通更新逐项包装后一次派发，允许原数组包含不同链。
CoTask<void> DirectExecutionContext::batchUpdate(std::span<UpdateOp> updateOps,
                                                 bool failFastIfChainUnavailable,
                                                 std::string_view callerInfo) {
  // 空数组无需构建组合对象或调用客户端。
  if (updateOps.empty()) co_return;
  // 从构造派发容器前开始计量普通更新。
  auto startTime = hf3fs::SteadyClock::now();
  // Same shape as groupAndDispatchIO: each op in its own MultiUpdateIO, all dispatched in
  // one batchMultiUpdate call.
  // 局部容器持有每个单项包装，底层操作仍属调用方。
  std::vector<MultiUpdateIO> multiUpdates;
  // 每个原始更新对应一个组合对象，按输入规模预留。
  multiUpdates.reserve(updateOps.size());
  // 逐项构造独立组合，避免把跨链操作放进同一个组合。
  for (auto &op : updateOps) {
    // 记录子更新的来源供客户端诊断。
    op.callerInfo = callerInfo;
    // 原操作也保存链不可用时的快速失败选择。
    op.failFastIfChainUnavailable = failFastIfChainUnavailable;
    // 单元素视图让包装从当前操作取得自己的链号。
    multiUpdates.push_back(client->createMultiUpdateIO({&op, 1}, failFastIfChainUnavailable));
  }
  // 使用事务写配置等待所有包装项处理结束。
  co_await client->batchMultiUpdate(multiUpdates, userInfo_, options_.write());
  // 包装只改变派发形式，统计仍按普通更新归类。
  batchUpdateLatency.fetch_add((hf3fs::SteadyClock::now() - startTime).count(), std::memory_order_relaxed);
}

// 创建可重复执行的事务对象，此处还不调用用户协程。
Transaction StorageClientTxn::createTransaction(TransactionUDF userFunc, std::string description) {
  // 原子领取客户端请求号，只要求编号分配互斥，无需同步其他数据。
  RequestId requestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed));
  // 将回调及描述移入事务，使它们跨多轮尝试保留。
  return Transaction(requestId, std::move(userFunc), std::move(description));
}

// 为整批事务建立请求上下文，执行重试后收集每个事务的最终状态。
CoTryTask<void> StorageClientTxn::batchTransaction(std::span<Transaction> transactions,
                                                   const flat::UserInfo &userInfo,
                                                   const TransactionOptions &options,
                                                   std::vector<Transaction *> *failedTransactions) {
  // 用有效用户身份、调试配置和原始事务数建立跨轮共享的请求记录。
  ClientRequestContext requestCtx(MethodType::batchTransaction,
                                  effectiveUserInfo(userInfo),
                                  &options.debug(),
                                  config_,
                                  transactions.size());

  // 重试框架每轮传入尚待执行的事务子集。
  auto sendOps = [this, &requestCtx, &userInfo, &options](const std::vector<Transaction *> &ops) -> auto {
    // 每次调用重新建立执行上下文，复用同一批请求记录和选项。
    return batchTransactionWithoutRetry(requestCtx, ops, effectiveUserInfo(userInfo), options);
  };

  // 保留调用方事务地址，重试时只重排或筛选指针。
  std::vector<Transaction *> transactionPtrs = createVectorOfPtrsFromOps(transactions);

  // 没有外部接收者时用局部容器承接失败项，便于统一统计。
  std::vector<Transaction *> failedTransactionVec;
  // 外部列表不会清空，后续统计会遍历旧条目，若只统计本批应传空列表。
  if (failedTransactions == nullptr) failedTransactions = &failedTransactionVec;

  // 合并客户端与事务重试选项，按回调写回的结果筛出下一轮事务。
  co_await sendOpsWithRetry<Transaction>(requestCtx,
                                         transactionPtrs,
                                         sendOps,
                                         config_.retry().mergeWith(options.retry()));

  // 回看原始整批，收集各次尝试结束后仍失败的事务。
  collectFailedOps(transactionPtrs, *failedTransactions, requestCtx);
  // 按最终错误码上报失败数，并检查失败对象自身的通道。
  reportNumFailedOps(*failedTransactions, requestCtx);
  // 批次流程完成，逐事务错误保留在对象和可选失败列表中。
  co_return Void{};
}

// 执行当前待处理子集的一轮尝试，子集缩至一个时也可走直接路径。
CoTryTask<void> StorageClientTxn::batchTransactionWithoutRetry(ClientRequestContext &requestCtx,
                                                               const std::vector<Transaction *> &transactions,
                                                               const flat::UserInfo &userInfo,
                                                               const TransactionOptions &options) {
  // 按本轮剩余数判断，多事务首轮合批后若只剩一项重试，也可改为直接派发。
  if (transactions.size() == 1 && config_.direct_single_transaction()) {
    // A single transaction has no siblings to batch IO with, so skip the collector
    // coroutine: IOs dispatch inline and nothing goes through the queue or batons.
    // 直接路径没有收集协程，改在这里记录开始执行前的等待。
    requestCtx.logWaitingTime(requestCtx.userTagSet);
    // 局部上下文借用本轮身份和配置，执行期间始终存活。
    DirectExecutionContext context(transactions[0], this, userInfo, options);
    // 等待回调结束，外层重试依据事务对象中保存的结果。
    co_await transactions[0]->execute(&context);
    // 单项已执行完毕，无需再建立队列或发送退出事件。
    co_return Void{};
  }

  // 本轮所有事务共享一条队列，下一轮重试会重建。
  IOQueue ioQueue;
  // 由外层容器持有上下文，保证事件中的裸指针在收集期间有效。
  std::vector<std::shared_ptr<ExecutionContext>> contexts;
  // 同时保存各事务任务和唯一的收集任务。
  std::vector<CoTryTask<void>> tasks;

  // 每个待处理事务需要一个独立的状态和耗时记录。
  contexts.reserve(transactions.size());
  // 按事务顺序建立上下文，使两个容器的同一下标相互对应。
  for (auto transaction : transactions) {
    // 绑定所属事务、当前客户端和本轮共享队列。
    contexts.push_back(std::make_shared<ExecutionContext>(transaction, this, ioQueue));
  }

  // 除事务任务外再为收集协程预留一个位置。
  tasks.reserve(transactions.size() + 1);

  // Transactions run inline on the calling thread — no scheduleOn, no executor hop.
  // Each runs until it suspends at co_await baton (inside enqueueWork), then the next starts.
  // 按原顺序构造执行任务，此时尚未逐个等待结果。
  for (size_t tidx = 0; tidx < transactions.size(); tidx++) {
    // 传入对应上下文的借用指针，执行入口会核对事务身份。
    tasks.push_back(transactions[tidx]->execute(contexts[tidx].get()));
  }

  // IO pump is last: by the time it starts, all transactions have enqueued their first IOWork.
  // co_reschedule_on_current_executor moves it to a worker thread (1 hop) so it runs concurrently.
  // 将收集任务排在事务任务之后，引用的局部对象由外层协程保活。
  tasks.push_back(folly::coro::co_invoke([&]() -> CoTryTask<void> {
    // 在当前执行器重新调度收集协程，给已提交的事务工作提供消费方。
    co_await folly::coro::co_reschedule_on_current_executor;
    // 持续收集、派发和通知，直到本轮事务全部退出。
    co_return co_await collectAndProcessIO(requestCtx, contexts, ioQueue, userInfo, options);
  }));

  // 等待事务和收集器全部结束后才释放队列与上下文，返回结果数组未在这里展开。
  co_await folly::coro::collectAllRange(std::move(tasks));

  // 单轮调度结束，逐事务结果由外层重试循环读取。
  co_return Void{};
}

// 反复收集一轮可派发的操作，等整轮执行结束再通知各提交者。
CoTryTask<void> StorageClientTxn::collectAndProcessIO(ClientRequestContext &requestCtx,
                                                      const std::vector<std::shared_ptr<ExecutionContext>> &contexts,
                                                      IOQueue &ioQueue,
                                                      const flat::UserInfo &userInfo,
                                                      const TransactionOptions &options) {
  // 保存本轮所有需要发完成信号的工作项，状态事件不进入此容器。
  std::vector<IOWork> ioWorks;
  // 按上下文数预留，多个子协程同时提交时仍可继续增长。
  ioWorks.reserve(contexts.size());

  // 初始假设所有事务都能提交，后续由收集到的事件修正。
  size_t numRunnable = contexts.size();
  // 已退出事务数跨轮累加，达到总数时结束。
  size_t numCompleted = 0;
  // 初始没有已知的外部等待，后续按总数减去可运行和已退出数推算。
  ssize_t numSuspended = 0;
  // 使用从零开始的轮次下标关联各阶段指标。
  ssize_t numLoops = 0;

  // log the waiting time before IO collection
  // 队列路径以收集器准备开始工作为记录等待时间的时点。
  requestCtx.logWaitingTime(requestCtx.userTagSet);

  // 每轮先消费事件，若还未收齐退出通知则派发并唤醒等待者。
  for (numLoops = 0;; numLoops++) {
    // 同一轮的状态和耗时样本使用相同标签。
    auto loopTag = fmt::format("loop {}", numLoops);

    {
      // 只计量收集阶段，包含等待上游产生事件的时间。
      monitor::ScopedLatencyWriter w(io_worker_duration, monitor::instanceTagSet("collectIOs", loopTag));
      // 通过引用带回待派发列表和三种状态数量，作为本轮判断依据。
      co_await collectIOWorks(requestCtx,
                              contexts,
                              ioQueue,
                              ioWorks,
                              numRunnable,
                              numSuspended,
                              numCompleted,
                              numLoops);
    }

    // 计入本轮可运行数，离开本轮作用域时从共享计数中扣回。
    monitor::ScopedCounterWriter runnableCounterWriter(transaction_states,
                                                       atomic_runnable_transactions,
                                                       numRunnable,
                                                       monitor::instanceTagSet("runnable", loopTag));
    // 计入当前推算的外部等待数，包含此前尚未恢复的事务。
    monitor::ScopedCounterWriter suspendedCounterWriter(transaction_states,
                                                        atomic_suspended_transactions,
                                                        numSuspended,
                                                        monitor::instanceTagSet("suspended", loopTag));
    // 按截至本轮累计的退出数采样，守卫只在本轮存活。
    monitor::ScopedCounterWriter completedCounterWriter(transaction_states,
                                                        atomic_completed_transactions,
                                                        numCompleted,
                                                        monitor::instanceTagSet("completed", loopTag));

    XLOGF(DBG3,
          "[{}#{}] Collected {} io works from {} execution contexts ({} runnable, {} suspended, {} completed)",
          requestCtx.userCallId,
          numLoops,
          ioWorks.size(),
          contexts.size(),
          numRunnable,
          numSuspended,
          numCompleted);

    // 推算挂起数为负说明可运行与已退出合计超过上下文总数。
    XLOGF_IF(FATAL,
             numSuspended < 0,
             "[{}#{}] Num of suspended should not be negative",
             requestCtx.userCallId,
             numLoops);

    // 全部事务已退出时直接结束，不再创建空派发任务。
    if (numCompleted == contexts.size()) break;

    {
      // 将分组准备和等待并行组结束计入处理阶段。
      monitor::ScopedLatencyWriter w(io_worker_duration, monitor::instanceTagSet("processIOs", loopTag));
      // 等待所有派发组，若分组函数返回错误则在本轮通知之前退出。
      CO_RETURN_ON_ERROR(co_await groupAndDispatchIO(requestCtx, ioWorks, userInfo, options, numLoops));
    }

    {
      // 单独测量逐项唤醒和清空工作列表的成本。
      monitor::ScopedLatencyWriter w(io_worker_duration, monitor::instanceTagSet("notifyCompletion", loopTag));
      // 为整轮取同一个完成时刻，避免通知先后改变后续项的计时。
      auto completionTime = hf3fs::SteadyClock::now();
      // 按工作项逐个通知，同一上下文可能有多个不同的等待者。
      for (auto &work : ioWorks) {
        XLOGF(DBG5,
              "[{}#{}] Send {} completion event to execution context {} via baton {}",
              requestCtx.userCallId,
              numLoops,
              magic_enum::enum_name(work.event),
              fmt::ptr(work.from),
              fmt::ptr(work.completed));
        // 先向来源上下文累加耗时，再唤醒持有该信号的提交协程。
        work.complete(completionTime);
      }
      // 丢弃已通知的工作项，保留容器容量供下一轮复用。
      ioWorks.clear();
    }
  }

  // 记录退出轮的零基下标，最后一次只收退出事件的循环不会再递增。
  num_io_loops.addSample(numLoops);

  // 所有上下文已退出，收集协程可以结束。
  co_return Void{};
}

// 以来源上下文去重判断本轮进度，同时保留每次实际提交的工作项。
CoTask<void> StorageClientTxn::collectIOWorks(ClientRequestContext &requestCtx,
                                              const std::vector<std::shared_ptr<ExecutionContext>> &contexts,
                                              IOQueue &ioQueue,
                                              std::vector<IOWork> &ioWorks,
                                              size_t &numRunnable,
                                              ssize_t &numSuspended,
                                              size_t &numCompleted,
                                              ssize_t numLoops) {
  // 用当前轮次标识本次收集。
  auto loopTag = fmt::format("loop {}", numLoops);

  // 记录本轮已提交工作或已恢复的上下文，多项提交只计一次。
  std::unordered_set<ExecutionContext *> runnableCtx;
  // 记录本轮收到阻塞且尚未恢复的来源。
  std::unordered_set<ExecutionContext *> suspendedCtx;
  // 只保留本轮新退出的上下文，历史退出数另行累计。
  std::unordered_set<ExecutionContext *> completedCtx;

  // 本轮和此前退出数已覆盖整批时停止取队列，避免等待不存在的事件。
  while (completedCtx.size() + numCompleted < contexts.size()) {
    XLOGF(DBG5,
          "[{}#{}] Waiting for io work ({}/{} runnable, {}/{} suspended, {}/{} completed)",
          requestCtx.userCallId,
          numLoops,
          runnableCtx.size(),
          numRunnable,
          suspendedCtx.size(),
          numSuspended,
          completedCtx.size(),
          numCompleted);

    // 每次取一个事件，同一派发轮可连续消费多次。
    std::optional<IOWork> work;
    // 尚无可运行来源和待派发工作时，即使全员已阻塞也要等新事件，避免空转。
    // 其余情况只比较本轮三组计数之和与上轮可运行数，不要求逐一匹配上轮的来源。
    if ((runnableCtx.empty() && ioWorks.empty()) ||
        (runnableCtx.size() + suspendedCtx.size() + completedCtx.size() < numRunnable)) {
      // 挂起收集协程直到下一个工作项或状态事件入队。
      work.emplace(co_await ioQueue.dequeue());
    } else {
      // 已满足收集条件后只取现成事件，不让已到齐的工作继续等待。
      auto maybeWork = ioQueue.try_dequeue();
      // 队列暂空就结束本轮，稍后到达的事件留给下一轮。
      if (!maybeWork) break;
      // 移入刚取出的事件，保留其中的载荷和完成信号地址。
      work.emplace(std::move(*maybeWork));
    }

    /* execution state transition

                  +--+
                  |  |
                  |  v
      start ---> runnable <--> suspended
                  |
                  v
                  completed

    */

    // 以稳定的上下文地址标识来源，不按请求数统计事务数。
    auto from = work->from;
    // 在移动工作项之前保存事件类型，供分类和后续诊断使用。
    auto event = work->event;

    // 存储事件保留载荷，状态事件只调整本轮集合。
    switch (event) {
      // 四种读写事件均表示该来源仍可运行，并需要本轮派发。
      case ExecutionEvent::BatchRead:
      case ExecutionEvent::MultiRead:
      case ExecutionEvent::BatchUpdate:
      case ExecutionEvent::MultiUpdate:
        // 同一事务的并发提交只增加一次可运行来源数。
        runnableCtx.insert(from);
        // 每个提交都有自己的完成信号，不能随来源去重而丢弃。
        ioWorks.push_back(std::move(*work));
        break;
      // 外部等待结束时撤销本轮可能已观察到的阻塞。
      case ExecutionEvent::Resumed:
        // 若阻塞发生在先前轮次，本轮集合里可能没有该来源。
        suspendedCtx.erase(from);
        // 恢复本身也算本轮进展，即使还没有新读写。
        runnableCtx.insert(from);
        break;
      // 事务开始等待外部任务，本轮无需等它继续提交。
      case ExecutionEvent::Blocked:
        // 移除此前记录的可运行状态，但已收集的工作项仍保留。
        runnableCtx.erase(from);
        // 将阻塞事件计入已见来源，避免为了凑齐提交而一直等待。
        suspendedCtx.insert(from);
        break;
      // 退出通知只改变事务计数，无需再发完成信号。
      case ExecutionEvent::Exited:
        // 已退出的来源不会参与下一轮可运行数。
        runnableCtx.erase(from);
        // 本轮按来源去重，结束收集时再累加到历史退出数。
        completedCtx.insert(from);
        break;
    };

    XLOGF(DBG5,
          "[{}#{}] Received {} request from execution context {}",
          requestCtx.userCallId,
          numLoops,
          magic_enum::enum_name(event),
          fmt::ptr(from));
  }

  // Recompute accumulated counts from this iteration's state sets.
  // 下一轮以本轮观察到的可运行来源数为收集依据。
  numRunnable = runnableCtx.size();
  // 退出状态不可逆，只追加本轮新退出数。
  numCompleted += completedCtx.size();
  // 用差额包含此前已阻塞且本轮没有事件的事务。
  numSuspended = (ssize_t)contexts.size() - numRunnable - numCompleted;
}

// 按读模式和载荷类型合并工作，并行派发后把通知责任交还收集器。
CoTryTask<void> StorageClientTxn::groupAndDispatchIO(ClientRequestContext &requestCtx,
                                                     std::vector<IOWork> &ioWorks,
                                                     const flat::UserInfo &userInfo,
                                                     const TransactionOptions &options,
                                                     ssize_t numLoops) {
  // 让不同派发组的指标都能对应到当前收集轮次。
  auto loopTag = fmt::format("loop {}", numLoops);

  // Group read IOs by TargetSelectionMode so reads with different target selection
  // strategies are dispatched separately, while writes use a single flat batch.
  // 以有效读模式作数组下标，枚举上界仅用于确定容量。
  std::array<ReadGroup, TargetSelectionMode::EndOfMode> readGroups;
  // 所有更新共用一个容器，不受读副本策略影响。
  std::vector<MultiUpdateIO> multiUpdates;

  // 遍历本轮实际提交，保留工作项本身以便稍后唤醒。
  for (auto &work : ioWorks) {
    // 事件类型决定载荷是原始数组视图还是已建好的组合对象。
    switch (work.event) {
      // 普通读允许跨提交合并单项地址。
      case ExecutionEvent::BatchRead: {
        // 直接按提交模式索引，调用方须传入枚举上界以内的值。
        auto &group = readGroups[work.targetSelectionMode];
        // 逐项借用原读地址，确保结果直接回到各自提交者的数组。
        for (auto &io : std::get<std::span<ReadIO>>(work.payload)) group.rawReads.push_back(&io);
        break;
      }
      // 组合读需要保留同链子项之间的分组。
      case ExecutionEvent::MultiRead: {
        // 与相同模式的普通读共用选项，但分容器派发。
        auto &group = readGroups[work.targetSelectionMode];
        // 移走组合包装，工作项仍保留来源、时刻和通知地址。
        group.multiReads.push_back(std::get<MultiReadIO>(std::move(work.payload)));
        break;
      }
      // 普通更新没有预设组合边界，逐项创建包装。
      case ExecutionEvent::BatchUpdate:
        // 按原数组顺序访问每个更新，允许相邻操作属于不同链。
        for (auto &op : std::get<std::span<UpdateOp>>(work.payload)) {
          // 单项视图使每个组合独立取链号并继承该项快速失败标志。
          multiUpdates.push_back(createMultiUpdateIO({&op, 1}, op.failFastIfChainUnavailable));
        }
        break;
      // 显式组合更新保留调用方确定的边界。
      case ExecutionEvent::MultiUpdate:
        // 整体移入更新容器，避免把原本同组的操作重新拆分。
        multiUpdates.push_back(std::get<MultiUpdateIO>(std::move(work.payload)));
        break;
      // 其他事件不产生派发任务，通常已在收集阶段消费。
      default:
        break;
    }
  }

  // Build per-group ReadOptions with the overridden target selection mode.
  // Cache them so they outlive the dispatch coroutines.
  // 让每组读配置在所有引用它的派发协程结束前保持有效。
  std::array<ReadOptions, TargetSelectionMode::EndOfMode> readOptsPerGroup;
  // 遍历有效模式，数组下标与提交时写入的模式对应。
  for (int m = 0; m < TargetSelectionMode::EndOfMode; m++) {
    // 两类读都为空时无需复制该模式的配置。
    if (readGroups[m].empty()) continue;
    // 从事务级读配置复制本组的重试、调试等设置。
    readOptsPerGroup[m] = options.read();
    // 提交 Default 也会覆盖事务配置中的模式，普通读和组合读随后都按 LoadBalance 补默认值。
    readOptsPerGroup[m].targetSelection().set_mode(static_cast<TargetSelectionMode>(m));
  }

  // Collect all dispatch coroutines and run them in parallel.
  // 暂存绑定执行器的任务，所有组准备好后一起等待。
  std::vector<folly::coro::TaskWithExecutor<folly::Expected<folly::Unit, hf3fs::Status>>> dispatchTasks;
  // 保持当前执行器存活，各组均调度到此执行器。
  const folly::Executor::KeepAlive<> dispatchExecutor = co_await folly::coro::co_current_executor;

  // 每个模式至多生成普通读和组合读两项任务。
  for (int m = 0; m < TargetSelectionMode::EndOfMode; m++) {
    // 引用当前模式持有的两个容器，分组数组在等待期间不会销毁。
    auto &rg = readGroups[m];
    // 两类读共享同一份已经覆盖模式的选项。
    auto &readOpts = readOptsPerGroup[m];
    // 仅当收到了原始读指针时创建普通读任务。
    if (!rg.rawReads.empty()) {
      // 为普通读绑定独立的在途计数和本轮指标。
      dispatchTasks.push_back(dispatchAndRecord(rg.rawReads,
                                                atomic_pending_raw_reads,
                                                "batchReads",
                                                loopTag,
                                                requestCtx.userCallId,
                                                numLoops,
                                                // 派发时直接使用现成指针列表，省去重新包装。
                                                [&]() { return batchReadDirect(rg.rawReads, userInfo, readOpts); })
                                  // 将普通读任务绑定到收集器所在执行器。
                                  .scheduleOn(dispatchExecutor));
    }
    // 同一模式的组合读可与普通读分别调度。
    if (!rg.multiReads.empty()) {
      // 在途规模按组合项计数，底层子读无需在此展开。
      dispatchTasks.push_back(dispatchAndRecord(rg.multiReads,
                                                atomic_pending_multi_reads,
                                                "multiReads",
                                                loopTag,
                                                requestCtx.userCallId,
                                                numLoops,
                                                // 通过组合读入口执行整组，保留每个组合内部的链约束。
                                                [&]() { return batchMultiRead(rg.multiReads, userInfo, readOpts); })
                                  // 组合读使用同一执行器，等待时与其他组并发推进。
                                  .scheduleOn(dispatchExecutor));
    }
  }

  // 只有本轮存在更新时才追加写任务。
  if (!multiUpdates.empty()) {
    // 普通更新和显式组合更新已统一为一个批次。
    dispatchTasks.push_back(
        // 共用组合更新的在途统计和实际结果长度汇总。
        dispatchAndRecord(multiUpdates,
                          atomic_pending_multi_updates,
                          "multiUpdates",
                          loopTag,
                          requestCtx.userCallId,
                          numLoops,
                          // 将全部更新交给客户端按写配置继续选路和拆批。
                          [&]() { return batchMultiUpdate(multiUpdates, userInfo, options.write()); })
            // 写任务与各读组共用当前执行器。
            .scheduleOn(dispatchExecutor));
  }

  // Dispatch all groups in parallel.
  // 只有状态变化而没有实际操作时可直接跳过等待。
  if (!dispatchTasks.empty()) {
    // 等所有任务结束后才能释放被引用的分组容器和选项。
    auto results = co_await folly::coro::collectAllRange(std::move(dispatchTasks));
    // dispatchAndRecord 正常结束时统一返回成功，子项错误留给被唤醒的事务回调检查。
    for (auto &r : results) {
      // 遇到包装层错误立即返回，此时其他组也已结束。
      CO_RETURN_ON_ERROR(r);
    }
  }

  // 本轮派发流程结束，上层可以逐个通知提交者。
  co_return Void{};
}

// 复用普通读的校验与重试流程，直接接收已汇集的读指针。
CoTryTask<void> StorageClientTxn::batchReadDirect(const std::vector<ReadIO *> &readIOs,
                                                  const flat::UserInfo &userInfo,
                                                  const ReadOptions &options) {
  // 为本组创建独立读请求上下文，操作数按读指针数计算。
  ClientRequestContext requestCtx(MethodType::batchRead, userInfo, &options.debug(), config_, readIOs.size());
  // 局部列表承接最终失败项，原始读对象仍由各提交者检查。
  std::vector<ReadIO *> failedIOs;
  // 等待范围校验、选路重试和失败收集，向派发层返回批读流程结果。
  co_return co_await batchReadWithRetry(requestCtx, readIOs, userInfo, options, failedIOs);
}

}  // namespace hf3fs::storage::client::txn
