#pragma once

#include <algorithm>
#include <chrono>
#include <string_view>

#include "client/blob_kv/Deadline.h"
#include "client/storage/StorageClient.h"

namespace hf3fs::blob_kv {

// 为 KeyStore 和 ChunkStore 的单次读写派发生成受当前预算限制的选项。
template <typename Options>
Result<Options> makeRetryOptionsForDispatch(Deadline deadline,
                                            const hf3fs::storage::client::RetryOptions &configured,
                                            std::string_view nextStep) {
  // 复制共享配置，避免某次请求的短期限缩短其他请求的重试时间。
  auto retry = configured;
  // 初始等待、最大单次等待和总重试时长都必须显式非零，即使期限无限也要检查。
  if (retry.init_wait_time() == Duration::zero() || retry.max_wait_time() == Duration::zero() ||
      retry.max_retry_time() == Duration::zero()) {
    // 在提交前报告配置错误，附上派发步骤和三个原始时长供定位。
    return makeError(StorageClientCode::kBadConfig,
                     fmt::format("{} requires concrete non-zero StorageClient retry durations: "
                                 "init_wait_time={}, max_wait_time={}, max_retry_time={}",
                                 nextStep,
                                 retry.init_wait_time(),
                                 retry.max_wait_time(),
                                 retry.max_retry_time()));
  }

  // 有限期限按此刻的余量裁剪，无限期限直接沿用配置副本。
  if (auto remaining = deadline.remaining()) {
    // StorageClient truncates retry durations to milliseconds. Do not dispatch
    // when less than one usable millisecond remains.
    // 按存储客户端退避算法的整毫秒粒度向下取整。
    auto remainingMs = remaining->asMs();
    // 即使尚有不足一毫秒的正余量，也无法提供一个可用时间单位。
    if (remainingMs <= std::chrono::milliseconds::zero()) {
      // 将未能开始的步骤写进超时状态，调用方可在创建存储请求前返回。
      return makeError(deadlineExceeded(nextStep));
    }
    // 将整毫秒余量转回配置时长，供三个上限分别比较。
    auto cap = Duration(remainingMs);
    // 首次退避最多使用当前余量，保留原先更短的等待。
    retry.set_init_wait_time(std::min(retry.init_wait_time(), cap));
    // 限制后续指数退避的单次等待上限。
    retry.set_max_wait_time(std::min(retry.max_wait_time(), cap));
    // 同时限制总重试窗口，此处不会中断在途请求。
    retry.set_max_retry_time(std::min(retry.max_retry_time(), cap));
  }

  // 读写选项的其余字段保持各自默认值。
  Options options;
  // 只替换本次派发使用的重试策略。
  options.retry() = std::move(retry);
  // 调用者仍可按读写路径设置校验等选项。
  return options;
}

}  // namespace hf3fs::blob_kv
