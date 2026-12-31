#include <atomic>
#include <folly/experimental/coro/Sleep.h>

#include "MgmtdConfig.h"
#include "MgmtdOperator.h"
#include "MgmtdState.h"
#include "common/kv/WithTransaction.h"
#include "core/utils/ServiceOperation.h"

// 在作用域退出时向指定记录器报告经过的单调时间，提前返回也会触发。
#define RECORD_LATENCY(latency)                                                                                       \
  auto FB_ANONYMOUS_VARIABLE(guard) = folly::makeGuard([lat = &(latency), begin = std::chrono::steady_clock::now()] { \
    lat->addSample(std::chrono::steady_clock::now() - begin);                                                         \
  })

namespace hf3fs::mgmtd {
// 为配置、链和路由等强类型版本计算后继值，不修改传入的旧版本。
template <typename T>
inline T nextVersion(T version) {
  // 在当前值上加一，调用方负责选择正确的版本基准。
  auto v = version + 1;
  // 恢复原版本类型，避免在后续接口中混用不同版本。
  return T(v);
}

// 仅当本机拥有可采信的租约时成功，否则返回非主节点错误。
CoTryTask<Void> ensureSelfIsPrimary(MgmtdState &state);

// 为请求和后台操作提供执行前的本机主节点检查，不替代事务内的任期校验。
template <typename Handler>
inline std::invoke_result_t<Handler> doAsPrimary(MgmtdState &state, Handler &&handler) {
  // 用当前时间检查本地租约，尚在装载时也无法通过。
  auto ret = co_await ensureSelfIsPrimary(state);
  // 未通过时保留错误中的主节点提示，不执行回调。
  CO_RETURN_ON_ERROR(ret);
  // 等待业务协程结束并透传其结果，等待期间不会锁住租约。
  co_return co_await handler();
}

// Records MgmtdService.RoutingInfoVersionBumpCount with instance=ctx.getOpName() and
// tag="{storage|memory}-{bumped version}" so version bumps can be attributed to their
// trigger (background BumpRoutingInfoVersion/UpdateChains vs admin ops etc.) on monitor.
// 将一次版本推进归到触发操作，区分存储提交和内存变更。
void recordRoutingInfoVersionBump(const core::ServiceOperation &ctx, bool stored, flat::RoutingInfoVersion version);

// 在调用方已保护的路由对象上推进版本并清除待更新标志。
void updateMemoryRoutingInfo(RoutingInfo &alreadyLockedRoutingInfo, core::ServiceOperation &ctx);

// 调用方持有写锁，在一个快照副本中合并版本推进和具体路由变更。
template <typename Handler>
inline CoTask<void> updateMemoryRoutingInfo(MgmtdState &state, core::ServiceOperation &ctx, Handler &&handler) {
  // 使用当前数据的副本，避免读者看到只改了版本的中间状态。
  state.rcuUpdateData([&](MgmtdData &data) {
    // 先递增内存版本并消费此前积累的待更新标志。
    updateMemoryRoutingInfo(data.routingInfo, ctx);
    // 同步执行调用方提供的路由修改，回调结束后外层才发布副本。
    handler(data.routingInfo);
  });
  // 返回时新快照已可加载，本函数没有执行存储事务。
  co_return;
}

// 没有额外路由字段需要改写时只发布版本变化。
CoTask<void> updateMemoryRoutingInfo(MgmtdState &state, core::ServiceOperation &ctx);

// With expectSelfPrimary, every attempt checks that the stored lease is still ours and is the lease
// the written data was computed under: `expectedLeaseStart`, or by default the lease of the current
// MgmtdData, captured once before the first attempt (writers hold writerMu_, so the data cannot be
// republished under a new lease meanwhile). Without this, an attempt stuck across a failover and
// back could commit values computed in an earlier lease over the newer ones in FDB.
// 将租约校验、业务回调和提交放在同一读写事务中，重试可能再次执行回调。
template <typename Handler, typename Result = std::invoke_result_t<Handler, kv::IReadWriteTransaction &>>
inline Result withReadWriteTxn(MgmtdState &state,
                               Handler &&handler,
                               bool expectSelfPrimary = true,
                               std::optional<UtcTime> expectedLeaseStart = std::nullopt) {
  // 外层次数不含首次执行，零禁止额外尝试，负一不限制可重试错误的轮数。
  int maxRetryTimes = state.config_.retry_times_on_txn_errors();
  // 两轮独立事务之间固定等待一秒，与单轮内部退避分开。
  constexpr auto retryInterval = std::chrono::milliseconds(1000);
  // 按当前配置取得内部重试策略，每个新事务会重新初始化重试进度。
  auto strategy = state.createRetryStrategy();
  // 默认取调用此函数时的数据任期，新主装载还没发布新数据，须显式传入刚取得的租约起点。
  if (expectSelfPrimary && !expectedLeaseStart) {
    // 只在循环前读取一次，避免重试时改用后来取得的新租约。
    expectedLeaseStart = state.loadData()->leaseStart;
  }
  // The strategy already retried the retryable errors; this outer loop gives an attempt that ran
  // out of them a fresh transaction. Errors that cannot succeed on a fresh attempt -- e.g. a
  // transaction, key or value beyond the FDB limits -- are returned at once instead of being
  // retried forever, which only keeps writerMu_ (heartbeats need it too) held.
  // 从首次执行开始计数，每轮都创建独立事务。
  for (int i = 0;; ++i) {
    // 内层封装只在回调成功后提交，提交失败同样交由策略判断是否重试。
    auto res = co_await kv::WithTransaction(strategy).run(
        // 从当前服务环境取得读写事务，交给封装持有至本轮结束。
        state.env_->kvEngine()->createReadWriteTransaction(),
        // 内部重试会重新进入此回调，租约检查也随之重做。
        [&](kv::IReadWriteTransaction &txn) -> Result {
          // 争取租约时传入 false 跳过此前提，普通主节点写还受配置开关控制。
          if (expectSelfPrimary && state.config_.validate_lease_on_write()) {
            // 用普通读核对持有者、期限和任期起点，让校验后发生的租约改写也能在提交时触发冲突。
            CO_RETURN_ON_ERROR(
                co_await state.store_.ensureLeaseValid(txn, state.selfId(), state.utcNow(), expectedLeaseStart));
          }
          // 将事务借给业务协程，成功结果仍须经过外层提交确认。
          co_return co_await handler(txn);
        });
    // 只有仍有次数且错误可重试才另开事务，提交结果未知也可重试，回调不能假定上次写入一定未生效。
    if (res || i == maxRetryTimes || !kv::TransactionHelper::isRetryable(res.error(), /*allowMaybeCommitted=*/true))
      // 将最后一次结果交还调用方，由其决定是否继续发布内存状态。
      co_return res;
    XLOGF(CRITICAL, "Transaction failed: {}\nretryCount: {}", res.error(), i);
    // 挂起协程后再新建事务，调用方已持有的写锁不会随等待自动释放。
    co_await folly::coro::sleep(retryInterval);
  }
}

// 为目标信息分批装载等读取提供单轮事务重试，不执行写提交。
template <typename Handler, typename Result = std::invoke_result_t<Handler, kv::IReadOnlyTransaction &>>
inline Result withReadOnlyTxn(MgmtdState &state, Handler &&handler) {
  // 只读操作同样采用当前服务的事务退避和重试限制。
  auto strategy = state.createRetryStrategy();
  // 读取失败由内部策略处理，结果直接返回，没有读写事务的外层循环。
  co_return co_await kv::WithTransaction(strategy).run(
      // 每次调用创建独立只读事务，多批加载不共用一个读取版本。
      state.env_->kvEngine()->createReadonlyTransaction(),
      // 把本轮事务传给读取回调，重试时可重新读取本批数据。
      [&](kv::IReadOnlyTransaction &txn) -> Result { co_return co_await handler(txn); });
}

// 把下一路由版本和业务修改写入同一事务，成功后仍需调用方发布内存变更。
template <typename Handler>
inline CoTryTask<void> updateStoredRoutingInfo(MgmtdState &state, core::ServiceOperation &ctx, Handler &&handler) {
  // 保留同一份快照，同时取得版本基准及其所属任期。
  auto dataPtr = state.loadData();
  // 重试复用同一版本，链更新器分批调用时尚未推进内存版本，各批也写入同一个后继值。
  auto nextv = nextVersion(dataPtr->routingInfo.routingInfoVersion);
  // 等待包含租约检查和最终提交的完整读写流程。
  auto res = co_await withReadWriteTxn(
      state,
      // 每次尝试都在所提供的事务中重做版本和业务写入。
      [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
        // 先写版本键，写入失败则跳过业务回调，此处成功尚未提交。
        CO_RETURN_ON_ERROR(co_await state.store_.storeRoutingInfoVersion(txn, nextv));
        XLOG_OP_INFO(ctx, "RoutingInfo: bump storage version to {}", nextv);
        // 业务回调失败时事务封装不会提交前面的版本写入。
        co_return co_await handler(txn);
      },
      // 要求按主节点写入规则执行这次路由变更。
      /*expectSelfPrimary=*/true,
      // 显式绑定计算下一版本时的租约，避免旧数据在后来任期下提交。
      dataPtr->leaseStart);
  // Record after the transaction succeeds so retried transactions are not double counted.
  // 仅在事务报告成功后记录一次存储版本推进。
  if (res) recordRoutingInfoVersionBump(ctx, /*stored=*/true, nextv);
  // 任一步骤报错都交还调用方跳过内存发布，提交结果未知时不能据此断定存储未变化。
  co_return res;
}

// 后台合并更新时可只提交版本键，不附加业务记录。
CoTryTask<void> updateStoredRoutingInfo(MgmtdState &state, core::ServiceOperation &ctx);

// 用协程包装带日志的存储更新，可选参数用于传入同事务业务回调。
#define logAndUpdateStoredRoutingInfo(state, ctx, ...)                                    \
  [&]() -> CoTryTask<void> {                                                              \
    XLOGF(INFO, "Updating stored routing info ...");                                      \
    co_return co_await updateStoredRoutingInfo((state), (ctx)__VA_OPT__(, ) __VA_ARGS__); \
  }()

// 根据链成员构造管理端目标初值，公开状态沿用链记录，本地状态从离线开始。
flat::TargetInfo makeTargetInfo(flat::ChainId chainId, const flat::ChainTargetInfo &info);

// 按版本尝试应用本机配置，成功后的版本登记由调用方完成。
Result<Void> updateSelfConfig(MgmtdState &state, const flat::ConfigInfo &cfg);

// 以管理服务桩接口表示向其他管理节点发起调用的能力。
using MgmtdStub = mgmtd::IMgmtdServiceStub;
// 工厂按管理服务接口提供客户端桩，隔离具体传输实现。
using MgmtdStubFactory = stubs::IStubFactory<MgmtdStub>;

// 节点标签与通用标签共用合并规则，返回按键排序的新集合或删除参数错误。
Result<std::vector<flat::TagPair>> updateTags(core::ServiceOperation &op,
                                              flat::SetTagMode mode,
                                              const std::vector<flat::TagPair> &oldTags,
                                              const std::vector<flat::TagPair> &updates);
}  // namespace hf3fs::mgmtd
