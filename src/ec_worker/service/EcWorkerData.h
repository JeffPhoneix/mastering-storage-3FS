#pragma once

#include "EcWorkerOperation.h"
#include "common/utils/CoroSynchronized.h"
#include "common/utils/RobinHoodUtils.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/ec_worker/SerdeService.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::ec_worker::server {

// 协调器按持久化阶段选择下一步，重启后可从记录的阶段继续。
enum class ChainResyncState {
  // 检查链健康状况，持久化此状态时移除活跃恢复索引。
  NORMAL = 0,
  // 初次恢复或重新选盘都先禁用原链各目标，再中断关联 CR 链上的编码，随后创建备用目标和临时链。
  NEED_RESYNC = 1,
  // 临时链已建立，按剩余 CR 链逐条重建，选盘时仍需计入空间预留。
  TARGET_CREATED = 2,
  // 重建清单已耗尽，启用前若找不到备用目标或查出盘故障，仍要退回 NEED_RESYNC。
  RECONSTRUCTED = 3,
};

// 协调器按原 EC 链号读取恢复记录，初始化时即使校正活跃索引失败，仍用读到的记录发布快照。
DEFINE_SERDE_HELPER_STRUCT(ResyncChainStatus) {
  // 与活跃索引在同一事务更新，只有非 NORMAL 状态保留索引键。
  SERDE_STRUCT_FIELD(state, ChainResyncState::NORMAL);
  // 仅在整条 CR 链重建完成后移除尾项并写回，重启时没有页内游标可供续读。
  SERDE_STRUCT_FIELD(reconstructRemainChains, std::vector<flat::ChainId>{});
  // 标识接收重建数据的备用目标，供查盘和启用阶段定位。
  SERDE_STRUCT_FIELD(backupTargetId, flat::TargetId{});
  // 记录创建备用目标时为其分配的临时链编号，与原 EC 链编号分开。
  SERDE_STRUCT_FIELD(backupChainId, flat::ChainId{});
  // 离线超时从最近写入的巡检或恢复完成时间起算，零值不能单凭超时触发恢复。
  SERDE_STRUCT_FIELD(lastServeTime, UtcTime{});
  // 启用后刷新到的链版本须严格大于此记录值，写回 NORMAL 时仍保留原值。
  SERDE_STRUCT_FIELD(ecChainVersion, flat::ChainVersion{});
  // where the backup target was placed, recorded so reservation accounting does not depend on
  // the backup target being visible in a routing info snapshot. 0 = written by an old version.
  // 记录选盘所在节点，旧记录为零时预留统计退回路由快照查找目标。
  SERDE_STRUCT_FIELD(backupNodeId, flat::NodeId{});
  // 与节点编号组成预留空间的统计键，盘序号零本身也可表示第一块盘。
  SERDE_STRUCT_FIELD(backupDiskIndex, uint32_t{0});
};

// handle 在局部副本上推进一步，persistData 的事务返回错误时不替换已发布的快照。
struct EcWorkerChainData {
  // 只清除恢复阶段和待重建清单，保留目标位置、时间及版本。
  void clear();

  // 默认先检查健康状况，后续由 handle 按阶段分派。
  ChainResyncState state{ChainResyncState::NORMAL};
  // 若失败后仍处于 TARGET_CREATED，下次从尾项所指 CR 链的 Blob 范围起点重新列举。
  std::vector<flat::ChainId> reconstructRemainChains;
  // 当前恢复使用的目标编号，重建和启用时据此核对目标。
  flat::TargetId backupTargetId;
  // 重建分片写入此临时链，启用时先请求从该链移除备用目标。
  flat::ChainId backupChainId;
  // 缓存创建目标时选定的节点，路由尚未包含新目标时仍可定位备用盘。
  flat::NodeId backupNodeId;
  // 仅在记录了备用节点号时，才把该节点同盘其他目标报告的盘错误也算作恢复盘故障。
  uint32_t backupDiskIndex = 0;
  // 例行巡检未超过记录间隔时只改局部时间，下次仍按快照中的旧时间判断。
  UtcTime lastServeTime;
  // 用于判断启用后的路由是否已经越过恢复前的链版本。
  flat::ChainVersion ecChainVersion;
};

// 每条链同时保留写侧工作副本和供读者独立持有的不可变快照。
struct EcWorkerChainState {
  // 构造时即提供默认快照，使首次读取无需判断空指针。
  EcWorkerChainState();
  // 重置写侧恢复进度并发布新快照，不删除链表项或 KV 记录。
  void clear();

  // 各链共用操作器的 writerMutex_，协调器持锁等待恢复事务并发布副本，其他链的写入也须等待。
  EcWorkerChainData mutableData;
  // 无写锁的 withConstData 以 acquire 读取此指针，旧快照由在读的共享引用保活。
  folly::atomic_shared_ptr<const EcWorkerChainData> sharedData;
};

// 操作器在进程内按原 EC 链管理恢复状态，跨进程恢复依赖 KV 记录。
struct EcWorkerState {
  // 并发哈希表保护编号到状态对象的映射，表内对象的可变字段仍需写侧互斥。
  folly::ConcurrentHashMap<flat::ChainId, std::shared_ptr<EcWorkerChainState>> chainStates;

  // 查不到时返回独立的默认状态，读取不会顺带登记链。
  std::shared_ptr<EcWorkerChainState> getChain(flat::ChainId chainId) const;
  // 写侧须先确保表内有对应对象，后续发布才会被其他读取者看到。
  void ensureChainExist(flat::ChainId chainId);
  // 只移除指定链的内存映射，已持有的共享引用仍可访问旧对象。
  void clearChain(flat::ChainId chainId);
};

}  // namespace hf3fs::ec_worker::server