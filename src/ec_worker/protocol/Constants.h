#pragma once

#include <string>
#include <string_view>

#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::ec_worker::server {
// 链恢复 NORMAL 后仍保留 ResyncChainStatus，listResync 分事务扫描此前缀，各批可能读到不同版本。
constexpr std::string_view kResyncStatusPrefix = "SINGEcWorkerResyncStatus";
// Index prefix: the key exists iff the chain is in a non-NORMAL (resyncing) state.
// Maintained atomically with the status key in EcWorkerOperatorImpl::persistTargetData.
// listActiveResync 从键尾取 EC 链号，协调器按路由中的原目标所在盘去重，统计并发恢复占用的盘数。
// 选备用盘时另开事务逐链查状态，只为仍处于 TARGET_CREATED 且能定位备用盘的链累计预留字节数。
constexpr std::string_view kResyncActivePrefix = "SINGEcWorkerResyncActive";

// 用原 EC 链号定位进度，备用链号和剩余待重建的 CR 链列表保存在值中，页游标不落库。
inline std::string getResyncStatusKey(flat::ChainId chainId) {
  // 前缀后直接接十进制链号，扫描端 getChainIdFromKey 跳过前缀后用 stoull 还原。
  return std::string(kResyncStatusPrefix) + std::to_string(chainId.toUnderType());
}

// persistTargetData 在写状态的同一事务内为非 NORMAL 链写入空值，回到 NORMAL 时删除此键。
inline std::string getResyncActiveKey(flat::ChainId chainId) {
  // 协调器初始化时仅在读到状态记录后才回写状态，按同一链号补建或清除索引。
  return std::string(kResyncActivePrefix) + std::to_string(chainId.toUnderType());
}
}  // namespace hf3fs::ec_worker::server
