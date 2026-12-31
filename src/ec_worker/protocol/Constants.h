#pragma once

#include <string>
#include <string_view>

#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::ec_worker::server {
// 每条已持久化的 EC 链对应一份 ResyncChainStatus，listResync 按此前缀分事务读取，包括已恢复正常的链。
constexpr std::string_view kResyncStatusPrefix = "SINGEcWorkerResyncStatus";
// Index prefix: the key exists iff the chain is in a non-NORMAL (resyncing) state.
// Maintained atomically with the status key in EcWorkerOperatorImpl::persistTargetData.
// listActiveResync 只读键尾的链号，协调器据此统计故障盘，选择备用盘时再查各链状态核算预留空间。
constexpr std::string_view kResyncActivePrefix = "SINGEcWorkerResyncActive";

// 持久化和初始化点查都用待恢复的 EC 链号定位进度，备用链号保存在值中。
inline std::string getResyncStatusKey(flat::ChainId chainId) {
  // 前缀后直接接十进制链号，扫描端 getChainIdFromKey 跳过前缀后用 stoull 还原。
  return std::string(kResyncStatusPrefix) + std::to_string(chainId.toUnderType());
}

// persistTargetData 在写状态的同一事务内为非 NORMAL 链写入空值，回到 NORMAL 时删除此键。
inline std::string getResyncActiveKey(flat::ChainId chainId) {
  // 沿用状态键的链号后缀，协调器初始化时可根据读到的状态补建或清除对应索引。
  return std::string(kResyncActivePrefix) + std::to_string(chainId.toUnderType());
}
}  // namespace hf3fs::ec_worker::server
