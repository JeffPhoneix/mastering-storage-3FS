#pragma once

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"

namespace hf3fs::kv {

// 管理服务等在创建重试策略时读取这组热更新配置，已构造的 FDB 策略持有当时的值。
struct TransactionRetry : ConfigBase<TransactionRetry> {
  // 默认将原生重试延迟上限和回退算法加抖动前的退避上限设为一秒。
  CONFIG_HOT_UPDATED_ITEM(max_backoff, 1_s);
  // 首次执行不计入默认十次重试额度，设为零时第一次失败就返回。
  CONFIG_HOT_UPDATED_ITEM(max_retry_count, 10u);
};

}  // namespace hf3fs::kv
