#pragma once
#include <folly/experimental/coro/UnboundedQueue.h>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "StorageClient.h"
#include "StorageClientImpl.h"
#include "UpdateChannelAllocator.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "common/net/Client.h"
#include "common/utils/Address.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/CountDownLatch.h"
#include "common/utils/Result.h"
#include "common/utils/Semaphore.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::txn {

// 事务执行、外部等待及各类存储操作共用此耗时指标，按标签区分。
extern monitor::LatencyRecorder transaction_duration;

/* Read/write transactions */

// 队列事件只借用执行上下文，完整类型在工作项之后定义。
class ExecutionContext;

// 区分需要派发的存储操作和只改变收集器计数的状态通知。
enum class ExecutionEvent {
  // 普通读保留原始数组，收集时按指针展开。
  BatchRead,
  // 组合读把同链子项作为一个整体提交。
  MultiRead,
  // 普通更新在派发时拆成各含一项的组合更新。
  BatchUpdate,
  // 组合更新保留调用方指定的同链分组。
  MultiUpdate,
  // 外部等待结束，将上下文重新计入可运行集合。
  Resumed,
  // 事务等待其他任务，本轮不再要求它提交存储操作。
  Blocked,
  // 回调执行结束，收集器据此判断何时可以退出。
  Exited,
};

// 每次执行尝试有独立状态，队列事件另由收集器异步消费。
enum class ExecutionState {
  // 新上下文尚未进入事务回调。
  Start,
  // 可以提交存储操作，等待存储完成信号期间也保留此状态。
  Runnable,
  // 通过上下文等待外部任务时暂时禁止提交存储工作。
  Suspended,
  // 本次执行已经结束，再次尝试需要新上下文。
  Completed,
};

// 只移动的工作项将一次提交及其完成通知送至同批收集器。
class IOWork : folly::MoveOnly {
 public:
  // 组合对象按值保存但借用底层数组，普通批次只保存视图，状态通知无载荷。
  using Payload = std::variant<MultiReadIO, MultiUpdateIO, std::span<ReadIO>, std::span<UpdateOp>, std::nullopt_t>;

  // 构造时记录来源和事件，真正入队前才绑定完成信号。
  IOWork(ExecutionContext *from,
         ExecutionEvent event,
         Payload payload = std::nullopt,
         TargetSelectionMode targetSelectionMode = TargetSelectionMode::Default)
      : from(from),
        event(event),
        payload(payload),
        completed(nullptr),
        targetSelectionMode(targetSelectionMode) {}

 public:
  // 指向提交事务的上下文，用于按来源去重和累计耗时。
  ExecutionContext *from;
  // 决定如何解释载荷以及是否需要唤醒提交者。
  ExecutionEvent event;
  // 工作项拥有变体本身，原始操作须由提交者保持到完成。
  Payload payload;
  // 在入队前读取单调时钟，计时包含排队和等待同轮其他组的时间。
  hf3fs::SteadyClock::time_point startTime;
  // 每次提交借用独立的 Baton，同一事务的并发提交需要分别唤醒，状态事件不带信号。
  folly::coro::Baton *completed;
  // 读请求以此为分组下标，更新不按读策略拆分。
  TargetSelectionMode targetSelectionMode = TargetSelectionMode::Default;

  // 使用同轮统一时间累计耗时，再通知本项提交者继续执行。
  void complete(hf3fs::SteadyClock::time_point now);
  // 无法入队时直接把状态写回载荷关联的原始操作。
  void setError(Status status);
};

// 同一轮事务尝试共用无界队列，工作项和状态通知沿同一路径传递。
using IOQueue = folly::coro::UnboundedQueue<IOWork>;

// 执行上下文借用所属事务以便在启动时核对身份。
class Transaction;
// 提交存储操作时通过事务客户端复用已有读写接口。
class StorageClientTxn;

// 为一次事务尝试提供稳定地址，队列中的来源指针依赖该地址。
class ExecutionContext : public folly::NonCopyableNonMovable {
 public:
  // 队列模式借用本批的队列和客户端，初始状态等待执行入口切换。
  ExecutionContext(const Transaction *transaction, StorageClientTxn *client, IOQueue &ioQueue)
      : transaction(transaction),
        ioQueue(&ioQueue),
        state(ExecutionState::Start),
        client(client) {}

  // 允许通过基类销毁直接执行上下文。
  virtual ~ExecutionContext() = default;

  // 将非空同链读数组作为一项提交，用户指针随组合对象传递，模式决定读分组。
  virtual CoTask<void> multiRead(std::span<ReadIO> readIOs,
                                 bool failFastIfChainUnavailable = false,
                                 std::string_view callerInfo = "",
                                 void *userCtx = nullptr,
                                 TargetSelectionMode targetSelectionMode = TargetSelectionMode::Default);

  // 提交者须保持非空同链数组有效至返回，组内块号重复会使整组被标为 kInvalidArg。
  virtual CoTask<void> multiUpdate(std::span<UpdateOp> updateOps,
                                   bool failFastIfChainUnavailable = false,
                                   std::string_view callerInfo = "",
                                   void *userCtx = nullptr);

  // 普通读可跨链，每项独立保留链不可用时是否快速失败的设置。
  virtual CoTask<void> batchRead(std::span<ReadIO> readIOs,
                                 bool failFastIfChainUnavailable = false,
                                 std::string_view callerInfo = "",
                                 TargetSelectionMode targetSelectionMode = TargetSelectionMode::Default);

  // 普通更新逐项分组，结果写回调用方的原始数组。
  virtual CoTask<void> batchUpdate(std::span<UpdateOp> updateOps,
                                   bool failFastIfChainUnavailable = false,
                                   std::string_view callerInfo = "");
  // 队列模式下等待外部任务要让收集器知道本事务暂时不会提交，否则可能拖住其他事务的派发。
  template <typename T>
  CoTask<T> wait(CoTask<T> task) {
    // 单独标记事务主动等待其他任务的时间。
    const static auto waitFuncTagSet = monitor::instanceTagSet("waitFunc");
    // 作用域计时覆盖挂起和恢复，退出时统一记录。
    monitor::ScopedLatencyWriter latencyWriter(transaction_duration, waitFuncTagSet);

    // 直接模式没有收集器，只有队列模式需要改变参与收集的状态。
    if (!direct()) {
      // 仅允许可运行上下文进入等待，防止重复阻塞。
      auto ok = enterStateOrFail(ExecutionState::Runnable, ExecutionState::Suspended);
      // 状态切换成功才发阻塞事件，失败也会继续等待传入任务。
      if (ok) ioQueue->enqueue(IOWork(this, ExecutionEvent::Blocked));
    }

    // 守卫退出时总会尝试恢复队列上下文，即使进入等待时的状态检查失败。
    auto guard = folly::makeGuard([this]() {
      // 直接执行没有待恢复的队列状态。
      if (direct()) return;
      // 等待结束时只允许从挂起恢复，避免覆盖其他状态。
      auto ok = enterStateOrFail(ExecutionState::Suspended, ExecutionState::Runnable);
      // 切换成功再通知收集器重新接纳该上下文。
      if (ok) ioQueue->enqueue(IOWork(this, ExecutionEvent::Resumed));
    });

    // 编译期区分无结果任务，避免构造不存在的返回值。
    if constexpr (std::is_void_v<T>) {
      // 转移任务所有权并等待其完成。
      co_await std::move(task);
      // 返回前守卫会执行恢复逻辑。
      co_return;
    } else {
      // 有结果时把任务的返回值原样交给事务回调。
      co_return co_await std::move(task);
    }
  }

 private:
  // 仅在当前状态符合预期时切换，失败以客户端内部错误报告。
  Status enterStateOrFail(ExecutionState from, ExecutionState to) {
    // 原子比较并交换，失败时局部变量 from 会被改写为观察到的状态。
    bool ok = state.compare_exchange_strong(from, to);
    // 匹配成功也包括从可运行到自身的提交资格检查。
    if (ok) {
      XLOGF(DBG5,
            "Execution context {} enters {} from {}",
            fmt::ptr(this),
            magic_enum::enum_name(to),
            magic_enum::enum_name(from));
      // 调用方据此继续提交工作或发送状态通知。
      return Status::OK;
    }

    // 失败后再次读取状态用于诊断，该读数可能与比较时不同。
    auto errorMsg = fmt::format("Execution context {} not in {} state: {}",
                                fmt::ptr(this),
                                magic_enum::enum_name(from),
                                magic_enum::enum_name(state.load()));
    XLOGF(DFATAL, errorMsg);
    // 将非法转换交给调用点决定是返回错误还是跳过通知。
    return Status(StorageClientCode::kFoundBug, errorMsg);
  }

  // 将工作移入共享队列，等待收集器写回结果并发出信号。
  CoTask<void> enqueueWork(IOWork work);

 protected:
  // True for DirectExecutionContext: IOs dispatch inline, so wait() and Transaction::execute
  // must not enqueue state events into the (unconsumed) IO queue.
  // 基类采用队列模式，等待和退出都要向收集器发送事件。
  virtual bool direct() const { return false; }

  // For DirectExecutionContext only: no collector consumes a queue, so none is created and
  // ioQueue stays null. All code paths touching ioQueue are guarded by !direct().
  // 直接模式不创建队列，派生类必须自行派发所有读写。
  ExecutionContext(const Transaction *transaction, StorageClientTxn *client)
      : transaction(transaction),
        ioQueue(nullptr),
        state(ExecutionState::Start),
        client(client) {}

 private:
  // 允许工作项访问所属上下文的内部信息。
  friend class IOWork;
  // 允许事务核对上下文归属并驱动开始和退出状态。
  friend class Transaction;
  // 允许事务客户端协调一批执行上下文。
  friend class StorageClientTxn;
  // 借用的事务指针必须与调用执行入口的对象一致。
  const Transaction *transaction;
  // 指向本次尝试共用的队列，直接执行时为空。
  IOQueue *ioQueue;
  // 原子状态用于校验提交和等待的先后关系，不替代队列中的事件计数。
  std::atomic<ExecutionState> state;

 protected:
  // 借用创建本次执行的客户端，供组合操作构造和直接派发使用。
  StorageClientTxn *client;
  // Accumulated IO time per event type, reported by Transaction::execute. Atomic because a
  // transaction may submit IOs from concurrent sub-coroutines: the collector serializes its
  // additions in IOWork::complete, but DirectExecutionContext adds inline.
  // 以单调时钟刻度累计普通读耗时，并发子协程可分别累加。
  std::atomic<hf3fs::SteadyClock::duration::rep> batchReadLatency{0};
  // 组合读按整次提交计时，不按子项重复累加。
  std::atomic<hf3fs::SteadyClock::duration::rep> multiReadLatency{0};
  // 普通更新即使被包装成组合请求，也计入原提交类型。
  std::atomic<hf3fs::SteadyClock::duration::rep> batchUpdateLatency{0};
  // 累加调用方显式提交的组合更新耗时。
  std::atomic<hf3fs::SteadyClock::duration::rep> multiUpdateLatency{0};
};

// 将事务外层的重试策略与内部存储读写的选项分开保存。
class TransactionOptions : public hf3fs::ConfigBase<TransactionOptions> {
  // 为整批事务请求上下文提供调试选项。
  CONFIG_OBJ(debug, DebugOptions);
  // 与客户端默认值合并，控制失败事务回调的再次执行。
  CONFIG_OBJ(retry, RetryOptions);
  // 提供内部读选项，目标选择模式由每次提交覆盖。
  CONFIG_OBJ(read, ReadOptions);
  // 所有更新组使用该写入配置。
  CONFIG_OBJ(write, WriteOptions);
};

// Used when a batch contains a single transaction: with no sibling transactions to batch IO
// with, the collector coroutine and queue/baton round-trips add pure overhead, so every
// submission dispatches inline and the transaction coroutine never suspends on a baton.
// 单事务可直接等待存储客户端，无需收集器和逐项唤醒信号。
class DirectExecutionContext final : public ExecutionContext {
 public:
  // 在本次执行期间借用用户和配置，基类队列指针保持为空。
  DirectExecutionContext(const Transaction *transaction,
                         StorageClientTxn *client,
                         const flat::UserInfo &userInfo,
                         const TransactionOptions &options)
      : ExecutionContext(transaction, client),
        userInfo_(userInfo),
        options_(options) {}

  // 将非空同链读封装成唯一的组合项并等待批量接口。
  CoTask<void> multiRead(std::span<ReadIO> readIOs,
                         bool failFastIfChainUnavailable,
                         std::string_view callerInfo,
                         void *userCtx,
                         TargetSelectionMode targetSelectionMode) override;

  // 将非空同链更新作为一个组合项派发，保留用户上下文。
  CoTask<void> multiUpdate(std::span<UpdateOp> updateOps,
                           bool failFastIfChainUnavailable,
                           std::string_view callerInfo,
                           void *userCtx) override;

  // 普通读直接构造指针列表，沿用带重试的读路径。
  CoTask<void> batchRead(std::span<ReadIO> readIOs,
                         bool failFastIfChainUnavailable,
                         std::string_view callerInfo,
                         TargetSelectionMode targetSelectionMode) override;

  // 普通更新逐项包装后合并调用一次批量组合更新。
  CoTask<void> batchUpdate(std::span<UpdateOp> updateOps,
                           bool failFastIfChainUnavailable,
                           std::string_view callerInfo) override;

 protected:
  // 标记直接模式，使基类等待和事务退出都跳过队列通知。
  bool direct() const override { return true; }

 private:
  // 返回本次提交专用的读配置副本，避免覆盖并发提交的模式。
  ReadOptions readOptions(TargetSelectionMode targetSelectionMode) const;

  // 引用本批有效用户身份，生命周期由外层调用维持。
  const flat::UserInfo &userInfo_;
  // 引用本次执行共享的选项，按需复制读配置。
  const TransactionOptions &options_;
};

// 用户协程接收当前尝试的上下文及可跨重试保留的事务对象。
using TransactionUDF = std::function<CoTryTask<void>(ExecutionContext &, Transaction &)>;

// 事务把用户回调的结果接入通用操作重试流程，本身不绑定具体数据块。
class Transaction : public OpBase<Result<Void>> {
 public:
  // 保存请求号并接管回调和描述，链号用零占位。
  Transaction(const RequestId &requestId, TransactionUDF userFunc, std::string description = "")
      : OpBase<Result<Void>>(requestId, ChainId{0}, nullptr),
        userFunc_(std::move(userFunc)),
        description_(std::move(description)) {}

  // 事务销毁时随成员释放回调捕获的资源。
  ~Transaction() override = default;

  // 具体块范围由回调提交的子操作描述。
  ChunkIdRange chunkRange() const override { return ChunkIdRange{}; };
  // 事务层不累计子操作处理的块数。
  uint32_t numProcessedChunks() const override { return 0; };
  // 事务可能跨链，外层没有直接参与选路的块标识列表。
  std::vector<ChunkId> chunkIds() const override { return {}; }
  // 与空标识列表一致，外层块标识数量为零。
  size_t numChunkIds() const override { return 0; }

  // 优先用调用方描述标识事务，空描述回退到通用名称。
  std::string logContext() const override { return description_.empty() ? "Transaction" : description_; }

  // 执行一次用户回调，保存结果并在退出时结束本次上下文。
  virtual CoTryTask<void> execute(ExecutionContext *executionCtx) {
    // 将整次尝试的耗时与内部各类操作耗时区分。
    const static auto overallTagSet = monitor::instanceTagSet("overall");
    // 作用域结束时记录总时长，也覆盖进入状态失败的早退。
    monitor::ScopedLatencyWriter latencyWriter(transaction_duration, overallTagSet);

    // 错配上下文会将完成事件和耗时记给其他事务，因此按致命错误检查。
    XLOGF_IF(FATAL,
             executionCtx->transaction != this,
             "Execution context {} is created for {}, but this transaction is {}",
             fmt::ptr(executionCtx),
             fmt::ptr(executionCtx->transaction),
             fmt::ptr(this));

    // 每个上下文只能从初始状态进入执行一次。
    auto ok = executionCtx->enterStateOrFail(ExecutionState::Start, ExecutionState::Runnable);
    // 启动失败直接返回，此时还没有安装退出通知守卫。
    if (!ok) co_return makeError(ok);

    // 无论回调返回成功还是错误，都在离开执行入口时结束上下文。
    auto guard = folly::makeGuard([executionCtx]() {
      // 正常退出要求外部等待已经恢复到可运行状态。
      auto ok = executionCtx->enterStateOrFail(ExecutionState::Runnable, ExecutionState::Completed);
      // 只有成功结束的状态转换才发送退出事件，直接模式没有消费者。
      if (ok && !executionCtx->direct()) executionCtx->ioQueue->enqueue(IOWork(executionCtx, ExecutionEvent::Exited));
    });

    XLOGF(DBG3, "Transaction #{} started, execution context: {}", requestId, fmt::ptr(executionCtx));

    // 子操作的错误由回调解释，例如 KV 缓存可保留原始业务错误并返回转换后的事务错误。
    auto res = co_await userFunc_(*executionCtx, *this);
    // 外层依据这里保存的状态决定是否重跑整个回调，已完成的子操作不会由调度器回滚。
    setResult(res);

    // 为全部存储耗时及四种提交类型分别准备指标标签。
    const static auto ioLatencyTagSet = monitor::instanceTagSet("ioLatency");
    const static auto batchReadLatencyTagSet = monitor::instanceTagSet("ioLatency.batchRead");
    const static auto multiReadLatencyTagSet = monitor::instanceTagSet("ioLatency.multiRead");
    const static auto batchUpdateLatencyTagSet = monitor::instanceTagSet("ioLatency.batchUpdate");
    const static auto multiUpdateLatencyTagSet = monitor::instanceTagSet("ioLatency.multiUpdate");
    // 将普通读累计刻度还原为时长，此处只读取统计值。
    auto batchReadLatency =
        hf3fs::SteadyClock::duration(executionCtx->batchReadLatency.load(std::memory_order_relaxed));
    // 单独读取组合读耗时，保留原提交粒度。
    auto multiReadLatency =
        hf3fs::SteadyClock::duration(executionCtx->multiReadLatency.load(std::memory_order_relaxed));
    // 读取普通更新的累计时长。
    auto batchUpdateLatency =
        hf3fs::SteadyClock::duration(executionCtx->batchUpdateLatency.load(std::memory_order_relaxed));
    // 读取显式组合更新的累计时长。
    auto multiUpdateLatency =
        hf3fs::SteadyClock::duration(executionCtx->multiUpdateLatency.load(std::memory_order_relaxed));
    // 并行子任务的等待可能重叠，累计值可能超过事务实际历时。
    auto totalLatency = batchReadLatency + multiReadLatency + batchUpdateLatency + multiUpdateLatency;
    // 本次有正的存储耗时才记录合计样本。
    if (totalLatency.count() > 0) transaction_duration.addSample(totalLatency, ioLatencyTagSet);
    // 普通读累计为零时不写入该类型的分布。
    if (batchReadLatency.count() > 0) transaction_duration.addSample(batchReadLatency, batchReadLatencyTagSet);
    // 组合读只报告有耗时的尝试。
    if (multiReadLatency.count() > 0) transaction_duration.addSample(multiReadLatency, multiReadLatencyTagSet);
    // 普通更新未产生正耗时时跳过该样本。
    if (batchUpdateLatency.count() > 0) transaction_duration.addSample(batchUpdateLatency, batchUpdateLatencyTagSet);
    // 组合更新独立判断，避免空样本影响分布。
    if (multiUpdateLatency.count() > 0) transaction_duration.addSample(multiUpdateLatency, multiUpdateLatencyTagSet);

    XLOGF(DBG3, "Transaction #{} finished, status: {}", requestId, status());
    // 返回与事务对象中保存的一致的回调结果，退出守卫随后收尾。
    co_return res;
  }

 private:
  // 回调随事务保留，重试时捕获的可变状态也会保留。
  TransactionUDF userFunc_;
  // 用于失败日志的调用方描述，由事务持有字符串。
  std::string description_;
};

// 在普通存储客户端之上执行可重试的事务回调并合并它们的存储请求。
class StorageClientTxn : public StorageClientImpl {
 public:
  // 复用基础客户端的身份、配置和管理端路由来源。
  StorageClientTxn(const ClientId &clientId, const Config &config, hf3fs::client::ICommonMgmtdClient &mgmtdClient)
      : StorageClientImpl(clientId, config, mgmtdClient) {}

  // 为回调分配请求号并构造事务，实际执行延迟到批量入口。
  Transaction createTransaction(TransactionUDF userFunc, std::string description = "");

  // 正常返回只表示调度结束，逐项检查事务结果，失败列表追加的是调用方数组中的对象地址。
  CoTryTask<void> batchTransaction(std::span<Transaction> transactions,
                                   const flat::UserInfo &userInfo,
                                   const TransactionOptions &options = TransactionOptions{},
                                   std::vector<Transaction *> *failedTransactions = nullptr);

 private:
  // 允许直接上下文使用私有的指针批读入口。
  friend class DirectExecutionContext;

  // 对当前待处理子集执行一次，事务级重试由外层统一控制。
  CoTryTask<void> batchTransactionWithoutRetry(ClientRequestContext &requestCtx,
                                               const std::vector<Transaction *> &transactions,
                                               const flat::UserInfo &userInfo,
                                               const TransactionOptions &options);

  // 驱动共享队列直到收齐退出事件，每轮派发完成后唤醒提交者。
  CoTryTask<void> collectAndProcessIO(ClientRequestContext &requestCtx,
                                      const std::vector<std::shared_ptr<ExecutionContext>> &contexts,
                                      IOQueue &ioQueue,
                                      const flat::UserInfo &userInfo,
                                      const TransactionOptions &options);

  // ReadGroup groups read IOs by TargetSelectionMode for per-mode dispatch.
  // 同一读模式下仍区分原始读和组合读，两者走不同客户端接口。
  struct ReadGroup {
    // 借用各提交者的原始读对象，可跨事务合并指针。
    std::vector<ReadIO *> rawReads;
    // 持有移入的组合包装对象，底层读数组仍归提交者所有。
    std::vector<MultiReadIO> multiReads;
    // 两种容器都为空时该模式无需准备读配置。
    bool empty() const { return rawReads.empty() && multiReads.empty(); }
    // 丢弃分组记录，不接管原始操作数组的释放。
    void clear() {
      // 清除借用地址，不销毁其指向的读操作。
      rawReads.clear();
      // 销毁组合包装对象，底层数组仍由调用者管理。
      multiReads.clear();
    }
  };

  /// Collect IO works from the queue, categorize events, and update counts.
  // 收集一轮事件，更新跨轮计数并保留每个待通知的工作项。
  CoTask<void> collectIOWorks(ClientRequestContext &requestCtx,
                              const std::vector<std::shared_ptr<ExecutionContext>> &contexts,
                              IOQueue &ioQueue,
                              std::vector<IOWork> &ioWorks,
                              size_t &numRunnable,
                              ssize_t &numSuspended,
                              size_t &numCompleted,
                              ssize_t numLoops);

  /// Group IO works by type/mode, dispatch reads and writes in parallel, and return.
  // 按读模式和操作类型并发派发，等待所有组返回后交还通知责任。
  CoTryTask<void> groupAndDispatchIO(ClientRequestContext &requestCtx,
                                     std::vector<IOWork> &ioWorks,
                                     const flat::UserInfo &userInfo,
                                     const TransactionOptions &options,
                                     ssize_t numLoops);

  /// Batch read from pre-collected ReadIO pointers (bypasses MultiReadIO wrapping).
  // 直接接收分散的读指针，借用普通读的重试与结果收集流程。
  CoTryTask<void> batchReadDirect(const std::vector<ReadIO *> &readIOs,
                                  const flat::UserInfo &userInfo,
                                  const ReadOptions &options);
};

}  // namespace hf3fs::storage::client::txn
