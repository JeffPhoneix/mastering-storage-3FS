#pragma once

#include <memory>
#include <optional>

#include "client/storage/StorageClient.h"

namespace hf3fs::storage::client::blob {

// The ReadOptions of the two fast-path rounds: transport checksum always on (the result
// checksum is combined client-side from the fragment reads, so every fragment must be
// verified first), and the retry time capped so failures fall back to the transaction
// path (which owns the full retry semantics) instead of retrying here for long.
// 从调用者选项的副本生成两轮快速读共用的配置，保留原配置供事务回退。
inline ReadOptions fastPathReadOptions(ReadOptions options, Duration retryCap, const RetryOptions &clientRetry) {
  // 开启传输校验，使后续能复用通过校验的分片结果。
  options.set_enableChecksum(true);
  // 上限为零表示不额外限制重试，仍保留已开启的校验。
  if (retryCap == Duration::zero()) return options;
  // Zero fields mean "inherit the client-level config" (RetryOptions::mergeWith), so
  // resolve them first: the cap must only ever shorten the effective retry time, never
  // extend it past a client-level value smaller than the cap.
  // 先以客户端默认值补齐请求中的零值，再比较实际生效的重试时长。
  auto retry = clientRetry.mergeWith(options.retry());
  // 仅在合并后仍未设置或超过快速读上限时调整，保留更短的预算。
  if (retry.max_retry_time() == Duration::zero() || retry.max_retry_time() > retryCap) {
    // 将单轮底层读取的最大重试时长限制在快速读预算内。
    retry.set_max_retry_time(retryCap);
  }
  // ExponentialBackoffRetry lifts the effective retry time back up to max_wait_time
  // (maxRetryTime_ = max(maxWaitTime_, maxRetryTime)), so the wait times must be capped
  // too or the cap above would be void whenever it is below the client max_wait_time.
  // 单次等待不能超过总重试预算，否则退避策略会反向调高总时长。
  if (retry.max_wait_time() == Duration::zero() || retry.max_wait_time() > retry.max_retry_time()) {
    // 把缺省或过长的等待上限收紧到有效重试时长。
    retry.set_max_wait_time(retry.max_retry_time());
  }
  // 初次退避也要受单次等待上限约束。
  if (retry.init_wait_time() == Duration::zero() || retry.init_wait_time() > retry.max_wait_time()) {
    // 用调整后的最大等待值补齐或截短初始等待。
    retry.set_init_wait_time(retry.max_wait_time());
  }
  // 将合并后的整组重试参数写回副本，保留其他重试策略。
  options.retry() = retry;
  // 返回独立配置，调用者可将它缓存为只读对象。
  return options;
}

// One entry per worker; in-flight reads keep their immutable options across replacement.
// 每个调用线程维护一个缓存项，跨协程挂起靠共享所有权保留旧配置。
class FastReadOptionsCache {
 public:
  // 根据请求选项、快速读时限和客户端重试默认值查找可复用配置。
  std::shared_ptr<const ReadOptions> get(const ReadOptions &options,
                                         Duration retryCap,
                                         const RetryOptions &clientRetry) {
    // 首次使用或任一输入值变化都要重算，避免沿用热更新前的参数。
    if (!entry_ || entry_->retryCap != retryCap || !sameValues(entry_->source, options) ||
        !sameValues(entry_->clientRetry, clientRetry)) {
      // 替换缓存只释放本线程持有的旧引用，在途批次仍保留自己的引用。
      entry_.emplace(options, retryCap, clientRetry);
    }
    // 按值返回共享指针，两轮读取无需再次访问线程局部缓存。
    return entry_->value;
  }

 private:
  // 按配置项内容比较输入，允许不同对象复用相同参数的结果。
  template <class T>
  static bool sameValues(const T &a, const T &b) {
    // RetryConfig derives from RetryOptions to provide different defaults.
    // 只留一个差异记录槽，判断能否命中无需列出全部变化。
    config::IConfig::ItemDiff diff;
    // 没有任何差异才视为同值。
    return a.diffWith(b, "", std::span(&diff, 1), 0) == 0;
  }

  // 一项同时保存生成结果和生成时的三个输入快照。
  struct Entry {
    // 先复制输入，再用这些副本构造对应的不可变读选项。
    Entry(const ReadOptions &options, Duration cap, const RetryOptions &retry)
        // 保留尚未强制校验或裁剪时长的请求值供下次比较。
        : source(options),
          // 保存客户端默认值，识别请求继承的配置变化。
          clientRetry(retry),
          // 单独记录快速路径预算，零也参与缓存比较。
          retryCap(cap),
          // 用同一组快照派生实际传给底层客户端的选项。
          value(std::make_shared<const ReadOptions>(fastPathReadOptions(source, retryCap, clientRetry))) {}

    // 原始读配置参与比较，包含重试之外的目标选择等选项。
    const ReadOptions source;
    // 客户端重试设置决定请求中未指定字段的有效值。
    const RetryOptions clientRetry;
    // 此项生成时应用的额外重试时长上限。
    const Duration retryCap;
    // 缓存与所有在途使用者共享只读结果，最后一个引用释放后销毁。
    std::shared_ptr<const ReadOptions> value;
  };
  // 空值表示本线程尚未生成配置，后续只保留最近一组输入。
  std::optional<Entry> entry_;
};

}  // namespace hf3fs::storage::client::blob
