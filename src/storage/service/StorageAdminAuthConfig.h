#pragma once

#include "common/utils/ConfigBase.h"

namespace hf3fs::storage {

// 四种目标变更共用这组热更新参数，配置管理请求另走核心服务的校验入口。
class StorageAdminAuthConfig : public ConfigBase<StorageAdminAuthConfig> {
  // Enable after all mgmtd nodes and management callers support user authentication.
  // Registered storage peer IPs are trusted; other callers require a valid admin token.
  // 默认沿用请求自报的用户身份，开启后先查存储节点登记，再验证其余调用者的令牌。
  CONFIG_HOT_UPDATED_ITEM(enabled, false);
  // 远程鉴权预算必须为正，默认五秒，若请求剩余时间更短则取后者，迟到的成功应答也会被拒绝。
  CONFIG_HOT_UPDATED_ITEM(timeout, 5_s, [](Duration value) { return value > Duration::zero(); });
  // 每个操作器默认允许 16 次并发远程校验，可调范围为 1 到 4096，名额用尽时直接拒绝。
  CONFIG_HOT_UPDATED_ITEM(max_concurrency, 16u, [](uint32_t value) { return value > 0 && value <= 4096; });
};

}  // namespace hf3fs::storage
