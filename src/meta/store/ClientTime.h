#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "common/monitor/MetricTags.h"
#include "common/monitor/Recorder.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::meta::server {

// Only for automatic client clock samples, never explicit utimens values. Older samples are
// legitimate for delayed writes and retries, so only excessive clock lead triggers fallback.
// 创建、同步、关闭和设时共用此检查，显式指定的文件时间由 SetAttr::setTime 单独取整。
inline UtcTime checkedClientTime(UtcTime sample,
                                 UtcTime now,
                                 Duration maxAhead,
                                 std::string_view source,
                                 Duration resolution = 1_us) {
  // 把客户端样本换成微秒，与超前容限使用同一单位。
  auto clientUs = sample.toMicroseconds();
  // 使用调用方传入的服务端时刻，比较与回退共用同一时间基准。
  auto serverUs = now.toMicroseconds();
  // 延迟上报和重试都可能带来较旧样本，这里不设滞后下限。
  if (clientUs <= serverUs) {
    // 保留原采样时间，避免把旧写入的时间推迟到请求到达时。
    return sample;
  }
  // Unsigned subtraction also handles opposite-sign timestamps without signed overflow.
  // 已知客户端更晚，转为无符号数再相减可容纳跨越纪元的正差值。
  uint64_t skew = uint64_t(clientUs) - uint64_t(serverUs);
  // 配置校验保证容限非负，按整微秒比较，恰好达到上限仍保留客户端样本。
  if (skew <= uint64_t(maxAhead.asUs().count())) {
    // 通过检查的样本原样返回，精度参数只作用于回退值。
    return sample;
  }

  // 进程内复用计数器，只有超过容限才记一次回退。
  static monitor::CountRecorder fallbacks("meta_server.client_time_fallback");
  // 单独记录异常超前量的分布，便于区分偏差大小。
  static monitor::DistributionRecorder skewSeconds("meta_server.client_time_fallback_skew_seconds");
  // 把调用点传入的时间来源复制到标签中，区分不同更新路径。
  monitor::TagSet tags{{monitor::TagKey::kTag, std::string(source)}};
  // 按来源累计被替换的样本数。
  fallbacks.addSample(1, tags);
  // 将完整超前量从微秒换成秒，保留不足一秒的偏差。
  skewSeconds.addSample(double(skew) / 1'000'000, tags);
  // 用服务端时间替换异常样本，按调用方指定的时间粒度对齐。
  return now.castGranularity(resolution);
}

}  // namespace hf3fs::meta::server
