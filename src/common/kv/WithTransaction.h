#pragma once

#include <folly/Utility.h>
#include <folly/logging/xlog.h>
#include <memory.h>
#include <memory>
#include <type_traits>
#include <utility>

#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

namespace hf3fs::kv {

// 重试会再次调用同一个回调，事务重置不会撤销回调对外部对象的修改。
template <typename RetryStrategy>
class WithTransaction : public folly::MoveOnly {
 public:
  // 按值接收策略，将本次执行的退避和重试状态留在包装对象内。
  WithTransaction(RetryStrategy strategy)
      : strategy_(std::move(strategy)) {}

  // 接管非空只读事务，外层协程在所有尝试结束前持有它。
  template <typename Handler>
  std::invoke_result_t<Handler, IReadOnlyTransaction &> run(std::unique_ptr<IReadOnlyTransaction> txn,
                                                            Handler &&handler) {
    // 解引用后选择只读重载，转发回调并等待最终读取结果。
    co_return co_await run(*txn, std::forward<Handler>(handler));
  }

  // 接管非空读写事务，保证从首次业务写入到最后一次提交都能使用该对象。
  template <typename Handler>
  std::invoke_result_t<Handler, IReadWriteTransaction &> run(std::unique_ptr<IReadWriteTransaction> txn,
                                                             Handler &&handler) {
    // 事务所有权留在本层，内层按引用执行可重试的读写流程。
    co_return co_await run(*txn, std::forward<Handler>(handler));
  }

  // 借用调用方的只读事务和回调，二者须在整个异步执行期间有效。
  template <typename Handler>
  std::invoke_result_t<Handler, IReadOnlyTransaction &> run(IReadOnlyTransaction &txn, Handler &&handler) {
    // 策略的计数和退避进度由各轮共用，同一包装对象上的多次 run 应串行执行。
    auto result = strategy_.init(&txn);
    // 设置后端重试参数失败时还未执行回调，直接返回初始化错误。
    CO_RETURN_ON_ERROR(result);

    // 只要策略能恢复事务，就在同一对象上重新执行全部读取。
    while (true) {
      // 等待本轮回调完成后再决定是否重试，避免重置仍在读取的事务。
      auto result = co_await handler(txn);
      // 只读回调成功即完成，即使底层对象支持写入也不调用提交。
      if (!result.hasError()) {
        // 直接移交读取结果，允许回调返回只能移动的分页对象。
        co_return std::move(result);
      }
      // 将本轮错误交给策略，等待其决定停止或完成退避和事务恢复。
      auto retryResult = co_await strategy_.onError(&txn, std::move(result.error()));
      // 策略失败就向上传播其错误，成功才回到循环顶部。
      CO_RETURN_ON_ERROR(retryResult);
    }
  }

  // 借用读写事务执行回调，只有回调和提交都成功才向业务层报告成功。
  template <typename Handler>
  std::invoke_result_t<Handler, IReadWriteTransaction &> run(IReadWriteTransaction &txn, Handler &&handler) {
    // 在首次写入前建立本次执行共用的重试预算和退避参数。
    auto result = strategy_.init(&txn);
    // 初始化未通过时跳过写入与提交，错误不进入重试循环。
    CO_RETURN_ON_ERROR(result);

    // 每轮都从业务回调开始，以便重置后重新建立读冲突和待提交写集。
    while (true) {
      // 回调和提交共用重试额度，提交冲突后也要重跑回调中的读取和校验。
      auto result = co_await runAndCommit(txn, std::forward<Handler>(handler));
      // 这个成功结果已经过提交确认，无需再次提交。
      if (!result.hasError()) {
        // Distributor::update 在非退出路径上若收到 true，就另开事务回读已更新的名单。
        co_return std::move(result);
      }
      // 提交结果未知时能否重放由策略决定，包装层不会自行判作未提交。
      auto retryResult = co_await strategy_.onError(&txn, std::move(result.error()));
      // 额度耗尽或恢复失败时终止，防止在未恢复的事务上继续写入。
      CO_RETURN_ON_ERROR(retryResult);
    }
  }

  // 返回内部策略的引用，访问它时包装对象必须仍然存活。
  RetryStrategy &getStrategy() { return strategy_; }

 private:
  // 执行一次读写尝试，把提交错误转换为与业务回调相同的结果类型。
  template <typename Handler>
  std::invoke_result_t<Handler, IReadWriteTransaction &> runAndCommit(IReadWriteTransaction &txn, Handler &&handler) {
    // 回调先读取并暂存变更，返回值暂时保留到提交结束。
    auto result = co_await handler(txn);
    // 回调失败只跳过提交，策略若不再重试，借入的事务仍可能保留部分写入。
    if (!result.hasError()) {
      // 跟踪事务带着目录登记发起原生提交后还会等待 Writer::complete，未知结果留给目录服务恢复。
      auto commitResult = co_await txn.commit();
      // 提交错误优先于暂存的成功值，由外层据此决定是否重放。
      CO_RETURN_ON_ERROR(commitResult);
    }
    // 未提交时返回原业务错误，提交确认后才返回原成功值。
    co_return std::move(result);
  }

  // 策略跨轮保存重试计数和退避进度，不随单轮回调销毁。
  RetryStrategy strategy_;
};

// Like TransactionHelper::listByPrefix, but splits the scan across multiple read-only
// transactions (each batch retried via the given strategy) so that listing a large range
// does not hit single-transaction limits (e.g. FDB 5s transaction_too_old).
// Note: there is no snapshot consistency across batches.
// 每批用新事务取一页，批次之间若有新键插到已扫过的区间，本次列举不会回头补读。
template <typename RetryStrategy>
CoTryTask<std::vector<IReadOnlyTransaction::KeyValue>> listByPrefixMultiTxn(
    IKVEngine &engine,
    std::string_view prefix,
    TransactionHelper::ListByPrefixOptions options,
    RetryStrategy strategy,
    size_t batchLimit = 8192) {
  // 前缀首字节受限，保证按字节进位能得到排他上界。
  assert(!prefix.empty() && prefix[0] != '\xff');
  // 每批至少允许一条记录，否则无法按末键推进。
  assert(batchLimit > 0);
  // 保存可修改的续扫键，原 prefix 视图还要用于逐条核对返回值。
  String beginKey(prefix);
  // 所有事务共用原键族的排他上界，续扫只改变下界。
  String endKey = TransactionHelper::prefixListEndKey(prefix);
  // 首批沿用调用方对前缀本身的包含规则，后续批次排除上批末键。
  bool inclusive = options.inclusive;
  // 跨事务保留已成功读取的键值，单批重试不会重复追加。
  std::vector<IReadOnlyTransaction::KeyValue> res;
  // 总量未达标时继续开新事务，零上限表示读到后端不再返回续页标志。
  while (options.limit == 0 || res.size() < options.limit) {
    // 每批默认至多取 8192 条，有总上限时还要扣除之前已收的条数。
    size_t limit = options.limit == 0 ? batchLimit : std::min(batchLimit, options.limit - res.size());
    // 每批复制策略并独立初始化预算，失败时只重试当前范围。
    auto batch = co_await WithTransaction(strategy).run(
        // run 会直接解引用工厂结果，调用方须确保引擎能返回非空事务。
        engine.createReadonlyTransaction(),
        // 回调借用本批边界和额度，等待重试结束前外层不会移动游标。
        [&](IReadOnlyTransaction &txn) -> CoTryTask<IReadOnlyTransaction::GetRangeResult> {
          // 每次重试按同一末键和包含规则重建下界。
          IReadOnlyTransaction::KeySelector begin(beginKey, inclusive);
          // 排除相邻键族的第一条可能记录。
          IReadOnlyTransaction::KeySelector end(endKey, false);
          // 快照选项只控制这一批的读冲突语义，不能固定跨批次读版本。
          if (options.snapshot) {
            // 按后端要求传入有符号行数，单批额度应在 int32_t 可表示范围内。
            co_return co_await txn.snapshotGetRange(begin, end, static_cast<int32_t>(limit));
          }
          // 关闭快照时使用普通范围读取，仍由只读重载接收结果。
          co_return co_await txn.getRange(begin, end, static_cast<int32_t>(limit));
        });
    // 本批最终失败就返回错误，前几批不会作为成功的部分清单交付。
    CO_RETURN_ON_ERROR(batch);
    // 按后端顺序接收本批记录，保持末键可用于续扫。
    for (auto &kv : batch->kvs) {
      // 若返回其他键族的数据就触发致命错误，避免用越界键继续扫描。
      XLOGF_IF(FATAL, !kv.key.starts_with(prefix), "key {} not start with {}", kv.key, prefix);
      // 将键值移入跨批次结果，使其不依赖本批事务或页对象的寿命。
      res.push_back(std::move(kv));
    }
    // 后端已读尽范围时无需再创建只读事务。
    if (!batch->hasMore) {
      // 直接结束扫描，允许实际条数少于请求上限。
      break;
    }
    // 要求有续页时本批非空，避免重复从旧游标发起请求。
    assert(!batch->kvs.empty());
    // 键值已移出页对象，从累计结果复制最后一个已交付的键。
    beginKey = res.back().key;
    // 后续事务从严格大于该键的位置开始，避免再次收录边界记录。
    inclusive = false;
  }
  // 返回按键顺序拼接的多批结果，调用方再逐条解析业务值。
  co_return res;
}

}  // namespace hf3fs::kv
