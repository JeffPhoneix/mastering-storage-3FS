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
  // 默认关闭本机 GC 的读保护检查，其他节点仍能通过本机转发上报和查询。
  CONFIG_HOT_UPDATED_ITEM(enable, false);
  // Must equal the directory's read_session_ttl; GC refuses answers with another TTL.
  // Covers a 5min successful-report gap, control-record propagation and the bounded
  // query/commit interval.
  // 保护期至少六分钟且小于二的三十一次方秒，查询时按向上取整的秒数核对目录答复。
  CONFIG_ITEM(ttl, 6_min, [](Duration v) { return v >= 6_min && v < 1_s * (1ull << 31); });
  // 限制采样到 Meta 接收之间允许的延迟，过期批次不能再给已关闭的读者续期。
  CONFIG_ITEM(max_report_age, 30_s, [](Duration v) { return v > 0_s; });
};

}  // namespace hf3fs::meta::server
