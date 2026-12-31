#pragma once

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"

namespace hf3fs::meta::server {

// Best-effort read protection. Meta forwards client reports to the meta cache
// directory, which owns them, and GC asks the directory before reclaiming.
// 配置读者上报时效和本机回收前的检查，读者状态由目录分片维护。
struct ReadSessionConfig : ConfigBase<ReadSessionConfig> {
  // Controls local GC checks only. Every Meta forwards reports and answers queries
  // so a reader routed here remains visible to nodes that enable protection.
  // 关闭时本机仍转发上报和查询，开启时文件入口延迟至少取 normal_gc_min_delay。
  // Meta 配置校验要求启用时该延迟严格大于 ttl、max_report_age 与十秒余量之和。
  CONFIG_HOT_UPDATED_ITEM(enable, false);
  // Must equal the directory's read_session_ttl; GC refuses answers with another TTL.
  // Covers a 5min successful-report gap, control-record propagation and the bounded
  // query/commit interval.
  // 保护期至少六分钟且小于二的三十一次方秒，查询时按向上取整的秒数核对目录答复。
  CONFIG_ITEM(ttl, 6_min, [](Duration v) { return v >= 6_min && v < 1_s * (1ull << 31); });
  // 同批 RPC 重试沿用原采样时间，Meta 每次接收都按此上限检查样本年龄。
  CONFIG_ITEM(max_report_age, 30_s, [](Duration v) { return v > 0_s; });
};

}  // namespace hf3fs::meta::server
