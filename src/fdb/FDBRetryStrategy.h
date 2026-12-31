#pragma once

#include <algorithm>
#include <chrono>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/symbolizer/Symbolizer.h>
#include <folly/logging/xlog.h>
#include <foundationdb/fdb_c_types.h>
#include <string_view>
#include <utility>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "fdb/FDBTransaction.h"

namespace hf3fs::kv {

// 判断一次失败后能否重试，业务回放由 OperationDriver 或 WithTransaction 执行。
class FDBRetryStrategy {
 public:
  // 初始基数为 10 毫秒，若首轮就走本地退避，即使上限更小也按此基数计算。
  static constexpr Duration kMinBackoff = 10_ms;  // same with FDB, 0.01s

  // 调用方按操作的重放条件配置退避和重试次数。
  struct Config {
    // 传给 FDB 时截为整毫秒，本地则用它限制下一轮加随机抖动前的基数。
    Duration maxBackoff = 1_s;
    // 首次执行不占额度，设为零时第一次失败即返回。
    size_t maxRetryCount = 10;
    // 允许重试未知结果时，上层须能处理前一次提交已经生效的情况。
    bool retryMaybeCommitted = true;
  };

  // 未指定策略时采用配置中各项的默认值。
  FDBRetryStrategy()
      : FDBRetryStrategy(Config()) {}
  // 按值保存本次业务的重试配置，进度由策略实例独立维护。
  FDBRetryStrategy(Config config)
      : config_(config),
        // 为可能走本地等待的错误准备初始时长。
        backoff_(kMinBackoff),
        // 新实例尚未消耗重试额度。
        retry_(0) {}

  // 在业务循环外初始化一次，事务由外层持有，策略仅借用指针。
  template <typename Txn>
  Result<Void> init(Txn *txn) {
    // 复用策略时清除上一请求消耗的额度。
    retry_ = 0;
    // 新请求不继承此前连续失败积累的长等待。
    backoff_ = kMinBackoff;

    // 从接口指针识别 FDB 事务，包括派生的跟踪事务。
    if (auto *fdbTransaction = dynamic_cast<FDBTransaction *>(txn)) {
      // 原生事务尚未创建时只暂存上限，立即设置失败则阻止业务开始。
      RETURN_ON_ERROR(fdbTransaction->setMaxRetryDelay(config_.maxBackoff));
    }

    // 其他后端无需设置 FDB 选项即可进入首次执行。
    return Void{};
  }

  // 处理本轮业务或提交错误，成功返回允许调用者重新执行整个处理函数。
  template <typename Txn>
  CoTryTask<void> onError(Txn *txn, Status error) {
    // 已用尽重试次数时不再重置事务或等待。
    if (retry_ >= config_.maxRetryCount) {
      XLOGF(ERR, "Transaction failed after retry {} times, error {}", retry_, error.describe());
      // 将最后一次操作的失败原样交还外层循环。
      co_return makeError(std::move(error));
    }
    // 按状态码类别过滤，权限或参数等业务错误无需数据库退避。
    if (!TransactionHelper::isTransactionError(error)) {
      XLOGF(DBG, "Not transaction error {}", error);
      // 保留非事务错误，也不消耗下方的重试额度。
      co_return makeError(std::move(error));
    }
    XLOGF(DBG, "Transaction error {}", error);

    // 从这里开始，即使后续判定不可重试也会在退出时更新进度。
    SCOPE_EXIT {
      // update retry and backoff before exit.
      // 使用旧基数完成本轮退避，下一轮翻倍并限制到配置上限。
      backoff_ = std::min(config_.maxBackoff, Duration(backoff_ * 2));
      // 原生和本地分支共用计数，切换路径不会重新获得额度。
      retry_++;
    };

    // 只读接口也可能指向 FDBTransaction，按实际对象选择恢复路径。
    auto *fdbTransaction = dynamic_cast<FDBTransaction *>(txn);
    // 原生事务优先使用客户端提供的恢复机制。
    if (fdbTransaction) {
      // 原生退避也会推进上面的基数，后续改走本地退避时沿用该进度。
      co_return co_await fdbBackoff(fdbTransaction, std::move(error));
    } else {
      // 其他实现通过通用状态判断和显式重置恢复。
      co_return co_await defaultBackoff(txn, std::move(error));
    }
  }

  // 依据所链接客户端的错误判定选择是否调用原生恢复接口。
  CoTryTask<void> fdbBackoff(FDBTransaction *txn, Status error) {
    // 错误槽由并行操作共用，原生恢复成功也不清零，此处不校验留存码与传入状态是否对应。
    auto errcode = txn->errcode();
    // 原始码为零时无法向 FDB 指明失败原因。
    if (UNLIKELY(!errcode)) {
      // 上层也能产生过旧或可重试状态，其他缺码情况额外记录调用栈。
      XLOGF_IF(CRITICAL,
               error.code() != TransactionCode::kTooOld && error.code() != TransactionCode::kRetryable,
               "Failed to get FDB errcode, error {}, stacktrace {}",
               error,
               folly::symbolizer::getStackTraceStr());
      // 例如跟踪事务在进入基类提交前发现写许可过期，若槽中无码就按 kRetryable 重置。
      co_return co_await defaultBackoff(txn, std::move(error));
    }

    // 禁止重放未知提交时，要求错误同时满足可重试和确定未提交。
    FDBErrorPredicate predict =
        config_.retryMaybeCommitted ? FDB_ERROR_PREDICATE_RETRYABLE : FDB_ERROR_PREDICATE_RETRYABLE_NOT_COMMITTED;
    // 用客户端谓词判定，兼容不同 FDB 版本的可重试错误集合。
    if (!fdb_error_predicate(predict, errcode)) {
      XLOGF(ERR, "Transaction error not retryable: {}, errcode {}", error, errcode);
      // 不满足所选条件时直接终止，保留触发判断的状态。
      co_return makeError(std::move(error));
    }

    XLOGF(DBG, "FDBRetryStrategy backoff by FoundationDB");
    // 等待客户端恢复并重新应用默认选项，协程取消异常会跳过下方的布尔结果判断。
    auto ok = co_await txn->onError(errcode);
    // 恢复失败时不能把事务交给下一轮。
    if (!ok) {
      // 布尔恢复结果没有错误详情，向调用方返回最初的操作错误。
      co_return makeError(std::move(error));
    }
    // 上层可重新执行处理函数，包括本轮依赖的读取。
    co_return Void{};
  }

  // 缺少可用原始码时按通用事务契约重置并等待。
  template <typename Txn>
  CoTryTask<void> defaultBackoff(Txn *txn, Status error) {
    // fallback to our backoff implementation
    // 通用规则允许冲突、限流等暂态错误，提交不明还须检查业务开关。
    if (!TransactionHelper::isRetryable(error, config_.retryMaybeCommitted)) {
      XLOGF(ERR, "Transaction error not retryable: {}", error);
      // 网络错误、取消、超限等未获准状态在这里结束重试。
      co_return makeError(std::move(error));
    }
    XLOGF(WARN, "Transaction retryable error: {}", error);

    XLOGF(DBG, "FDBRetryStrategy backoff transaction {}ms", backoff_.count());
    // 等待前丢弃本轮修改，避免重放时混入旧写集。
    txn->reset();

    // 基数按纳秒整除 100 后再乘 80 至 119 的随机整数，结果可能超过 maxBackoff。
    auto duration = Duration(backoff_ / 100 * folly::Random::rand32(80, 120));
    // 将纳秒粒度的时长转换为微秒，挂起当前协程等待。
    co_await folly::coro::sleep(duration.asUs());
    // OperationDriver 在下轮入口复查期限，WithTransaction 则直接重跑回调。
    co_return Void{};
  }

 private:
  // 保存本次循环使用的策略，元数据驱动可在构造前按操作覆盖未知提交开关。
  Config config_;
  // 当前本地等待基数，实际睡眠还要乘随机比例。
  Duration backoff_;
  // 记录通过入口两项检查的错误处理次数，由同一业务循环顺序更新。
  size_t retry_;
};

}  // namespace hf3fs::kv