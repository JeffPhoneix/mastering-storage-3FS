#pragma once

#include "common/app/NodeId.h"
#include "common/utils/Address.h"
#include "common/utils/Result.h"
#include "common/utils/StrongType.h"
#include "common/utils/Uuid.h"

namespace hf3fs::flat {
// 管理端结合旧链顺序和本地上报结果计算的目标状态，供路由消费者判断副本角色。
enum class PublicTargetState : uint8_t {
  // 尚未分配有效的公开状态，不能据此选择服务副本。
  INVALID = 0,
  // 处于链的服务部分，存储客户端从这些目标中选择请求目的地。
  SERVING = 1,
  // generateNewChain 尚未选出服务副本时，首个本地为 ONLINE 或 UPTODATE 的旧 LASTSRV 可恢复服务。
  LASTSRV = 2,
  // 正在追赶服务副本，本地报告已追平后可转入服务状态。
  SYNCING = 4,
  // 已有服务副本且尚无同步目标时，仅本地为 ONLINE 的等待者可转入 SYNCING，UPTODATE 仍等待。
  WAITING = 8,
  // 排在等待者之后争取同步机会，本地恢复为 ONLINE 时也可直接从 OFFLINE 转入 SYNCING。
  OFFLINE = 16,
  // 公开状态的下界包含尚未初始化的值。
  MIN = INVALID,
  // 离线是公开状态编码的上界，中间的编码并不连续。
  MAX = OFFLINE
};

// 存储节点在心跳中报告的本地状态，管理端还要结合原有公开状态决定链内角色。
enum class LocalTargetState : uint8_t {
  // 默认占位值，存储心跳中出现它会导致请求失败。
  INVALID = 0,
  // 本地数据已追平，管理端可将正在同步的目标提升为服务副本。
  UPTODATE = 1,
  // 本地目标已上线，是否还需同步取决于它此前在链中的角色。
  ONLINE = 2,
  // 本地不可用，管理端也会在目标心跳超时后将其置为此值。
  OFFLINE = 4,
  // 本地状态编码从无效占位值开始。
  MIN = INVALID,
  // 本地状态的最大编码对应离线。
  MAX = OFFLINE
};

// 路由中的节点状态，客户端据此判断节点是否活跃，目标副本另有独立状态。
enum class NodeStatus : uint8_t {
  // 持有主租约的管理节点，无需向自己发心跳也能通过活跃筛选。
  PRIMARY_MGMTD = 0,
  // 管理端已接受节点心跳，节点可进入活跃候选集合。
  HEARTBEAT_CONNECTED = 1,
  // 节点刚登记、恢复或解除禁用，尚待心跳确认。
  HEARTBEAT_CONNECTING = 2,
  // 超过心跳容许间隔，后续有效心跳可将节点重新置为已连接。
  HEARTBEAT_FAILED = 3,
  // 管理员禁用了该节点，心跳无法直接使其恢复在线。
  DISABLED = 4,
  // 普通心跳状态的下界排除了编码为零的管理主节点。
  MIN = HEARTBEAT_CONNECTED,
  // 禁用是节点状态范围的上界。
  MAX = DISABLED
};

// 管理端按角色区分配置表，并据此区分节点心跳与客户端续期。
enum class NodeType : uint8_t {
  // 管理服务参与主租约竞争，非主节点向主节点发送心跳。
  MGMTD = 0,
  // 元数据服务，元数据客户端从这类活跃节点中查找服务地址。
  META = 1,
  // 存储服务，其心跳额外上报本地目标列表。
  STORAGE = 2,
  // 普通客户端会话的默认角色。
  CLIENT = 3,
  // 挂载进程使用独立的会话类型，以获取挂载端配置。
  FUSE = 4,
  // 纠删码工作节点通过专用心跳登记。
  EC_WORKER = 5,
  // 垃圾回收工作节点使用独立的配置和心跳类型。
  GC_WORKER = 6,
  // 缓存库选择键值缓存配置时使用的会话类型。
  KVCACHE = 7,
  // 缓存库选择 VECACHE 运行配置时用此角色续期。
  VECACHE = 8,
  // 元数据缓存目录服务使用独立心跳，与元数据节点分开登记。
  META_CACHE_DIRECTORY = 9,
  // 节点类型范围从管理节点开始，默认持久化记录也取该值。
  MIN = MGMTD,
  // 目录服务是当前节点类型范围的上界。
  MAX = META_CACHE_DIRECTORY
};

// 标签更新可整组替换、按键新增或覆盖、按键删除，删除时请求中的值必须为空。
enum class SetTagMode : uint8_t { REPLACE = 0, UPSERT = 1, REMOVE = 2, MIN = REPLACE, MAX = REMOVE };

// 标识一个存储目标，管理端在同一份心跳内按此编号检查重复项。
STRONG_TYPEDEF(uint64_t, TargetId);
// 按节点递增的心跳序号，同一管理进程重新装载租约时保留热表中的旧序号。
STRONG_TYPEDEF(uint64_t, HeartbeatVersion);
// 标识整份路由快照的版本，客户端已持有当前版本时无需返回完整路由。
STRONG_TYPEDEF(uint64_t, RoutingInfoVersion);
// 每类节点单独推进的配置版本，用于决定是否下发新正文。
STRONG_TYPEDEF(uint64_t, ConfigVersion);
// 首次请求默认序号为 1，建会后服务端仍记 0，若期间没有其他续期，原样重发一次仍能通过序号检查。
// 此后序号未递增会返回 kClientSessionVersionStale，管理客户端修正缓存序号，留待下次续期使用。
STRONG_TYPEDEF(uint64_t, ClientSessionVersion);

// ChainVersion is space sensitive and uint32 is enough for changes of one chain
// 启用过滤时，已入表目标上报的非零链版本若落后，管理端跳过本地状态等变更，仍刷新用量和活动时间。
STRONG_TYPEDEF(uint32_t, ChainVersion);

// 定位一张链表，表内按顺序保存链编号。
STRONG_TYPEDEF(uint32_t, ChainTableId);
// 区分同一张链表的不同版本，副本链与纠删码链的映射会引用具体版本。
STRONG_TYPEDEF(uint32_t, ChainTableVersion);
// 定位单条复制链，供路由查询和目标归属检查使用。
STRONG_TYPEDEF(uint32_t, ChainId);
// 标识一组副本链表与纠删码链表之间的映射关系。
STRONG_TYPEDEF(uint32_t, CrEcMappingId);

// Key of the universal tag that marks an EC chain for manual resync. Written by the admin CLI mark-ec-resync,
// honored and cleared by the EC worker's ResyncCoordinator, checked by the admin CLI enable-target(s).
// 把链编号拼入通用标签键，管理命令与纠删码协调器据此读写同一条手动重同步标记。
inline std::string resyncMarkTagKey(ChainId chainId) { return "ResyncMark" + std::to_string(chainId); }

}  // namespace hf3fs::flat
