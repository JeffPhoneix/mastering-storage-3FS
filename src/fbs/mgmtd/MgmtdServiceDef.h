// 客户端桩、服务实现和操作分发分别展开此清单，四参数条目在第三个参数后拼接 Req 和 Rsp 得到消息类型。
#include "fbs/macros/SerdeDef.h"

// 探测当前主节点，优先读可信租约，必要时通过只读事务查询持久化租约。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, getPrimaryMgmtd, GetPrimaryMgmtd, 1)
// 2 is deprecated
// 节点资料、连接状态和目标路由均无需改写时，心跳只更新热数据并检查配置更新。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, heartbeat, Heartbeat, 3)
// 注册未占用的非零节点号，节点记录与新路由版本在同一事务中写入。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, registerNode, RegisterNode, 4)
// 客户端按版本查询路由，只有周期刷新会尝试让从节点用主节点确认过的快照回答。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, getRoutingInfo, GetRoutingInfo, 5)
// 按节点类型追加配置版本，提交成功后才发布到内存配置表。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, setConfig, SetConfig, 6)
// 按指定版本精确读取，或只在客户端落后时下发最新配置。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, getConfig, GetConfig, 7)
// 发布有序链表，链序列和有效描述均未变化时复用当前版本。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, setChainTable, SetChainTable, 8)
// 移除禁用标签后将节点置为 HEARTBEAT_CONNECTING，返回前无需等到下一次心跳。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, enableNode, EnableNode, 9)
// 为节点持久化禁用标签，后续心跳将被拒绝。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, disableNode, DisableNode, 10)
// 按客户端标识创建或续期会话，同时带回该类型的配置更新和关联标签。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, extendClientSession, ExtendClientSession, 11)
// 逐片读取会话，元数据和存储服务可只取客户端标识与最近续期时间。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, listClientSessions, ListClientSessions, 12)
// 修改节点标签时同步检查禁用标记，使节点状态与标签一致。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, setNodeTags, SetNodeTags, 13)
// 注销前检查节点已禁用或心跳失败，存储节点还须解除目标引用。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, unregisterNode, UnregisterNode, 14)
// 批量创建新链，遇到已有链只校验成员集合，不借此调整顺序。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, setChains, SetChains, 15)
// 按通用标识更新共享标签，事务成功后再替换内存中的标签集合。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, setUniversalTags, SetUniversalTags, 16)
// 读取单个通用标识的标签，找不到时返回空列表。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, getUniversalTags, GetUniversalTags, 17)
// 汇总各节点类型的最新配置版本，调用方无需下载配置正文。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, getConfigVersions, GetConfigVersions, 18)
// 查询单个客户端的会话及其引用的标签，同时报告主节点是否仍在启动期。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, getClientSession, GetClientSession, 19)
// 轮换 LASTSRV 链头或指定新链头，实际发生变化才递增链版本。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, rotateLastSrv, RotateLastSrv, 20)
// 从主节点的孤立目标索引复制目标信息，供调用方核对未归入正常路由的上报。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, listOrphanTargets, ListOrphanTargets, 21)
// 保存目标偏好顺序，单独修改偏好不会推进路由版本。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, setPreferredTargetOrder, SetPreferredTargetOrder, 22)
// 尝试向已保存的偏好顺序轮换一步，返回本轮实际链状态。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, rotateAsPreferredOrder, RotateAsPreferredOrder, 23)
// 在指定链增删单个目标，普通移除会删除目标记录，强制移除则保留记录供强制添加时复用。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, updateChain, UpdateChain, 24)
// 建立链式复制与纠删码链表之间的映射，先核对表版本、分组及占用情况。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, addCrEcMapping, AddCrEcMapping, 25)
// 仅允许删除已清空目标的链，提交后再从内存路由移除。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, removeChain, RemoveChain, 26)
// 按映射号删除持久化关联，并从内存映射表移除该项。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, removeCrEcMapping, RemoveCrEcMapping, 27)
// 登记禁用时间，后台负责持久化，客户端另行等待目标离线。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, disableTarget, DisableTarget, 28)
// 同时切换映射两端的表版本，扩容必须保留原有链序列作为前缀。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, updateCrEcMapping, UpdateCrEcMapping, 29)
// 30 is deprecated
// 按通用标识前缀列出标签并排序，方法 31 在来源权限表中按写请求准入。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, listUniversalTags, ListUniversalTags, 31)
// 存储服务在特权操作前限时核验可写管理员令牌，可向非主节点发起。
DEFINE_SERDE_SERVICE_METHOD(Mgmtd, validateStorageAdmin, ValidateStorageAdmin, 32)
// getRoutingInfo sent by a follower mgmtd to the primary (mgmtd::RoutingInfoRelay), under an id of its
// own so that the primary admits it apart from the getRoutingInfo requests of clients (MgmtdServer).
// 从节点用自己的缓存版本向主节点确认路由，接收方即使看到 allowFollower 也不会再次中继。
DEFINE_SERDE_SERVICE_METHOD_FULL(Mgmtd,
                                 getRoutingInfoForRelay,
                                 GetRoutingInfoForRelay,
                                 33,
                                 GetRoutingInfoReq,
                                 GetRoutingInfoRsp)

// 清除本轮展开用的宏，下一处包含清单时可重新定义分发方式。
#include "fbs/macros/Undef.h"
