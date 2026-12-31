#pragma once

#include "ChainSetting.h"
#include "ClientSession.h"
#include "ClientSessionData.h"
#include "ConfigInfo.h"
#include "CrEcMappingInfo.h"
#include "HeartbeatInfo.h"
#include "NodeInfo.h"
#include "PersistentNodeInfo.h"
#include "RoutingInfo.h"
#include "common/app/ConfigStatus.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::mgmtd {
// 存储节点在执行特权操作前向管理服务核验令牌，读取用户记录时绕过缓存并限制等待时间。
DEFINE_SERDE_HELPER_STRUCT(ValidateStorageAdminReq) {
  // 先与接收节点的集群标识做全等比较，不匹配就返回 kClusterIdMismatch。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 按令牌查实际持有人，非管理员和只读令牌均返回 kNotAdmin。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 存储端复查取消状态、请求期限和鉴权预算后，才用令牌持有人的 uid 记录操作身份。
DEFINE_SERDE_HELPER_STRUCT(ValidateStorageAdminRsp) { SERDE_STRUCT_FIELD(uid, flat::Uid{}); };

// 客户端尚不知道主节点或需要重新探测时，可向候选管理节点查询租约。
DEFINE_SERDE_HELPER_STRUCT(GetPrimaryMgmtdReq) {
  // 探测目标必须属于客户端配置的集群，避免采用其他集群的主节点地址。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 探测只传集群标识即可，操作不对默认用户执行管理员校验。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 本地租约缺失、剩余时间不足或本机仍在装载新任期数据时，改查持久化租约，读取失败则返回错误。
DEFINE_SERDE_HELPER_STRUCT(GetPrimaryMgmtdRsp) {
  // 没有租约记录时为空，客户端能定位所报主节点且当前应答来自其他节点时，会继续向主节点探测。
  SERDE_STRUCT_FIELD(primary, std::optional<flat::PersistentNodeInfo>{});
};

// 服务节点向主节点报告存活和本地状态，主节点拒绝已禁用节点的心跳。
DEFINE_SERDE_HELPER_STRUCT(HeartbeatReq) {
  // 在处理节点号和目标列表前排除发往错误集群的上报。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 主节点按节点号原子推进心跳序号，慢路径先推进再写节点记录，事务失败也不回退序号。
  // 收到 kHeartbeatVersionStale 时客户端校正序号，本轮最多为此重新组包一次。
  // 存储节点还上报本地目标，同一包中重复的目标号会使校验失败。
  SERDE_STRUCT_FIELD(info, flat::HeartbeatInfo{});
  // 换址重发沿用心跳序号并重取 UTC 时间，主节点按微秒比较双向偏差，窗口为零时跳过检查。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});
  // 心跳按来源白名单准入，处理器不依赖这里的用户令牌判断节点身份。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 节点配置落后时 config 携带最新版，监听器拒绝更新时客户端保留旧版本以便下次再取。
DEFINE_SERDE_HELPER_STRUCT(HeartbeatRsp) { SERDE_STRUCT_FIELD(config, std::optional<flat::ConfigInfo>{}); };

// 管理员预先登记节点号及类型，主节点在写锁内检查冲突并持久化记录。
DEFINE_SERDE_HELPER_STRUCT(RegisterNodeReq) {
  // 集群不匹配时直接返回，避免在错误的节点表中占用编号。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 编号由调用方指定，零值和已登记的编号都会触发 kRegisterFail。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId(0));
  // 登记类型用于核对后续心跳，类型不符的上报不能覆盖原记录。
  SERDE_STRUCT_FIELD(type, flat::NodeType(flat::NodeType::MIN));
  // 开启认证时，注册者必须提供具备写权限的管理员令牌。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 节点和路由版本提交并更新内存后返回空占位，节点是否已报活还需查看路由。
DEFINE_SERDE_HELPER_STRUCT(RegisterNodeRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 客户端刷新和从节点向主节点确认快照共用此请求，方法号决定是否可走中继。
DEFINE_SERDE_HELPER_STRUCT(GetRoutingInfoReq) {
  // 中继使用本机所属集群的标识，接收端同样先核对集群。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 普通刷新传客户端已有版本，首次拉取或强制刷新传零，主节点对零版本请求另查整图缓存的年龄。
  // 方法 33 传中继自己缓存的版本，无缓存时传零，主节点拒绝超前版本并返回 kInvalidRoutingInfoVersion。
  SERDE_STRUCT_FIELD(routingInfoVersion, flat::RoutingInfoVersion(0));
  // 路由查询可使用默认用户，方法 33 的来源限制由服务权限表单独执行。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // The requester accepts an answer from a follower mgmtd (see mgmtd::RoutingInfoRelay). Without it
  // only the primary answers, so requests from old binaries and mgmtd-to-mgmtd requests keep getting
  // kNotPrimary from followers.
  // 仅方法 5 在此值为真、请求版本非零且上游超时非零时允许从节点应答。
  // 从节点未取得确认或确认的版本落后于客户端时返回 kNotPrimary，客户端再向主节点查询。
  SERDE_STRUCT_FIELD(allowFollower, false);
};

// 两种路由方法都可按快照指针复用序列化结果，共享期间服务端将快照视为只读。
DEFINE_SERDE_HELPER_STRUCT(GetRoutingInfoRsp) {
  // A null shared_ptr means "no update". Serializes identically to the original
  // std::optional<flat::RoutingInfo> (a single Optional marker), so the wire format stays compatible;
  // do NOT wrap it in std::optional again (that would add a redundant Optional marker).
  // 同版返回空指针，方法 33 据此确认中继已有的快照，若客户端版本更旧，从节点仍通过方法 5 返回整图。
  // 客户端收到空指针时沿用原图并刷新时间，只有发布非空应答中的路由才通知监听器。
  SERDE_STRUCT_FIELD(info, std::shared_ptr<flat::RoutingInfo>{});
};

// 主节点串行分配同类配置的下一版本，事务失败时不向内存配置表发布。
DEFINE_SERDE_HELPER_STRUCT(SetConfigReq) {
  // 写配置前校验目标集群，错误返回发生在分配版本之前。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 每类节点独立维护版本序列，配置表没有该类型时拒绝写入。
  SERDE_STRUCT_FIELD(nodeType, flat::NodeType(flat::NodeType::MIN));
  // 配置正文随新版本存储，节点在心跳或会话续期收到更新后交给监听器。
  SERDE_STRUCT_FIELD(content, String{});
  // 描述与正文一起保存，后续可用于生成配置变更说明。
  SERDE_STRUCT_FIELD(desc, String{});
  // 认证启用时按令牌检查管理员身份及写权限，再进入主节点写入流程。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// configVersion 表示配置已发布，即使本机 MGMTD 的更新回调拒绝应用，仍返回新版本号。
DEFINE_SERDE_HELPER_STRUCT(SetConfigRsp) { SERDE_STRUCT_FIELD(configVersion, flat::ConfigVersion(0)); };

// 从主节点的配置快照读取历史版本或检查更新，两种模式都先校验版本上界。
DEFINE_SERDE_HELPER_STRUCT(GetConfigReq) {
  // 先核对集群，避免将另一个集群的配置交给本地更新器。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 用节点类型选择版本表，枚举无效或表为空都会返回参数错误。
  SERDE_STRUCT_FIELD(nodeType, flat::NodeType(flat::NodeType::MIN));
  // 精确查询时指目标版本，检查更新时指调用方已有版本，超前则返回 kInvalidConfigVersion。
  SERDE_STRUCT_FIELD(configVersion, flat::ConfigVersion(0));
  // 默认只取比已有版本新的最新配置，置真后按版本键查找且不回退到最新版。
  SERDE_STRUCT_FIELD(exactVersion, bool{false});
  // 客户端读取配置时省略用户参数，处理器只校验集群和配置查询条件。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 检查更新时版本相同或精确查询未命中，均以成功响应中的空 info 表示。
DEFINE_SERDE_HELPER_STRUCT(GetConfigRsp) { SERDE_STRUCT_FIELD(info, std::optional<flat::ConfigInfo>{}); };

// 主节点在写锁内校验链并比较最新表，避免并发更新基于同一旧版本分配新号。
DEFINE_SERDE_HELPER_STRUCT(SetChainTableReq) {
  // 集群标识限定本次发布所引用的链和链表。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 表号定位一组历史版本，首次创建从版本 1 开始。
  SERDE_STRUCT_FIELD(chainTableId, flat::ChainTableId(0));
  // 链号序列不能为空且每条链必须存在，顺序变化也会产生新版。
  // 已用作纠删码映射端的表可跳过各链目标数量一致性检查。
  SERDE_STRUCT_FIELD(chains, std::vector<flat::ChainId>{});
  // 更新已有表时空描述沿用上一版，单独修改描述也会推进版本。
  SERDE_STRUCT_FIELD(desc, String{});
  // 写入链表前按认证配置校验调用者的管理员令牌。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// chainTableVersion 返回实际采用的版本，重复提交相同内容可直接得到原版本。
DEFINE_SERDE_HELPER_STRUCT(SetChainTableRsp) { SERDE_STRUCT_FIELD(chainTableVersion, flat::ChainTableVersion(0)); };

// 恢复已禁用节点时移除禁用标签并转入等待心跳状态。
DEFINE_SERDE_HELPER_STRUCT(EnableNodeReq) {
  // 先核对集群再查节点，节点编号只在该集群内有意义。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 不能启用接收请求的管理节点自身，节点表中找不到该编号也会失败。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId(0));
  // 开启认证时用此令牌核验解除禁用的权限。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 空响应也涵盖节点原本已启用的情况，成功不代表已收到新心跳。
DEFINE_SERDE_HELPER_STRUCT(EnableNodeRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 主节点在写锁内将节点改为 DISABLED，并将禁用标签写入持久化节点记录。
DEFINE_SERDE_HELPER_STRUCT(DisableNodeReq) {
  // 集群不符时拒绝更改节点的心跳准入状态。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 禁止禁用接收请求的管理节点自身，已禁用的节点直接返回成功。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId(0));
  // 启用认证后只允许可写管理员令牌发起禁用。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 空占位只确认禁用请求成功，节点记录仍然保留以供重新启用。
DEFINE_SERDE_HELPER_STRUCT(DisableNodeRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 主节点先读取配置和通用标签，再按客户端标识锁住会话分片，创建或续期对应记录。
DEFINE_SERDE_HELPER_STRUCT(ExtendClientSessionReq) {
  // 续期必须发往客户端配置的集群，否则不会刷新存活时间。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 非空标识决定会话分片，开启严格检查时还须能解析为十六进制 UUID。
  SERDE_STRUCT_FIELD(clientId, String{});
  // 客户端从 1 起报，首次建会话只填写基础信息，服务端另存的序号仍为零。
  // 已有会话只接受大于保存值的序号，核对会话属性通过后才记下本次序号。
  // 收到 kClientSessionVersionStale 时本轮仍返回错误，下轮用服务端序号加一，解析失败则将本地序号加一。
  SERDE_STRUCT_FIELD(clientSessionVersion, flat::ClientSessionVersion(1));
  // 上报当前配置版本，落后时随响应补发最新配置，超前则在修改会话前失败。
  SERDE_STRUCT_FIELD(configVersion, flat::ConfigVersion(0));
  // 通用标识、描述、服务组和发布版本在同一会话内必须保持不变。
  SERDE_STRUCT_FIELD(data, flat::ClientSessionData{});
  // 每轮由客户端重新读取配置状态，成功续期时与版本和最近续期时间一起更新。
  SERDE_STRUCT_FIELD(configStatus, ConfigStatus::NORMAL);
  // 决定配置所属类型，仅 CLIENT、FUSE、KVCACHE 和 VECACHE 可通过此路径续期。
  SERDE_STRUCT_FIELD(type, flat::NodeType::CLIENT);
  // 由客户端会话载荷填入，服务端按 clientId 查找记录，不以此用户作为分片键。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 客户端重建续期请求时沿用管理客户端实例的创建时间，同一会话改变此值会触发 kExtendClientSessionMismatch。
  SERDE_STRUCT_FIELD(clientStart, UtcTime{});
};

// 在会话分片锁释放后返回本轮读取的配置与标签。
DEFINE_SERDE_HELPER_STRUCT(ExtendClientSessionRsp) {
  // 无更新时为空，客户端在监听器接受或未注册监听器时推进下次上报的配置版本。
  SERDE_STRUCT_FIELD(config, std::optional<flat::ConfigInfo>{});
  // 服务端按 universalId 附带标签，MgmtdClient 的续期操作只消费配置，未向调用方转交标签。
  SERDE_STRUCT_FIELD(tags, std::vector<flat::TagPair>{});
};

// 主节点按分片依次加共享锁复制会话，各片之间可穿插新的续期。
DEFINE_SERDE_HELPER_STRUCT(ListClientSessionsReq) {
  // 服务端核对集群后才允许遍历会话分片。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 元数据和存储服务都以默认用户发起轻量查询。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // When true, only return clientId + lastExtend (lightweight mode for meta/storage).
  // Avoids locking data_ and skips referencedTags population, reducing lock contention.
  // 轻量查询中元数据服务按 clientId 更新最近续期时间，存储服务只收集活跃客户端标识。
  SERDE_STRUCT_FIELD(onlyHeartbeats, bool(false));
};

// 完整查询与轻量查询使用同一响应，调用方应按请求模式解释缺省字段。
DEFINE_SERDE_HELPER_STRUCT(ListClientSessionsRsp) {
  // 完整模式按主租约开始后的启动窗口计算，轻量模式保留默认 false，无法据此判断引导是否结束。
  SERDE_STRUCT_FIELD(bootstrapping, bool(false));
  // 每条记录对应一个客户端，轻量模式下其余默认字段不能用来判断配置状态。
  SERDE_STRUCT_FIELD(sessions, std::vector<flat::ClientSession>{});
  // 完整模式从遍历分片前取得的快照按 universalId 查标签，同一标识只返回一份。
  SERDE_STRUCT_FIELD(referencedTags, RHStringHashMap<std::vector<flat::TagPair>>{});
};

// 主节点持写锁读取原标签并计算新集合，只有集合变化才写节点记录和路由版本。
DEFINE_SERDE_HELPER_STRUCT(SetNodeTagsReq) {
  // 集群校验在标签校验前完成，避免跨集群修改同号节点。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 指定已登记的节点，修改主节点自身时还会同步其本地节点信息。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId(0));
  // 标签键不能为空，禁用标签的增删还会改变节点是否等待心跳。
  SERDE_STRUCT_FIELD(tags, std::vector<flat::TagPair>{});
  // 默认整体替换，UPSERT 保留未提及的键，REMOVE 只接受空值并按键删除。
  SERDE_STRUCT_FIELD(mode, flat::SetTagMode(flat::SetTagMode::REPLACE));
  // 认证开启时需通过管理员校验，修改禁用标记也走此检查。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// info 返回计算后的节点状态和完整标签，未发生变化时直接返回原节点。
DEFINE_SERDE_HELPER_STRUCT(SetNodeTagsRsp) { SERDE_STRUCT_FIELD(info, flat::NodeInfo{}); };

// 仅禁用或心跳失败的节点允许注销，主节点在写锁内核对状态和引用。
DEFINE_SERDE_HELPER_STRUCT(UnregisterNodeReq) {
  // 目标集群必须匹配，才会继续检查删除权限。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 按编号查节点，存储节点仍被路由中的目标引用时拒绝注销。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId(0));
  // 开启认证后用令牌核验删除节点记录的管理权限。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 清除持久化记录并移出内存节点表后返回空占位，再次注销会报告节点不存在。
DEFINE_SERDE_HELPER_STRUCT(UnregisterNodeRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 一次提交一批链定义，先校验整批，再将新增链与路由版本写入同一事务。
DEFINE_SERDE_HELPER_STRUCT(SetChainsReq) {
  // 限定新链及目标编号所属的集群，校验失败时不进入主节点写路径。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 批次不能为空，每条链须有非零编号和至少一个目标，新链目标号不能与已有目标或本批新目标重复。
  // 新链按输入顺序从版本 1 建立，已有链只比较排序后的目标号，重报不会改写顺序或偏好。
  SERDE_STRUCT_FIELD(chains, std::vector<flat::ChainSetting>{});
  // 认证开启时批量登记使用同一份可写管理员凭据。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 空响应表示整批校验通过且所需写入已完成，全部为匹配的旧链时可跳过事务。
DEFINE_SERDE_HELPER_STRUCT(SetChainsRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 修改按通用标识共享的标签，同一标识下的会话可在后续续期时读到新集合。
DEFINE_SERDE_HELPER_STRUCT(SetUniversalTagsReq) {
  // 先校验集群，再从所属集群的通用标签表取旧值。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 此键与会话数据中的 universalId 对应，多个客户端可引用同一项。
  SERDE_STRUCT_FIELD(universalId, String{});
  // 每个更新项都须有键，按键合并时同名更新以最后一个值为准。
  SERDE_STRUCT_FIELD(tags, std::vector<flat::TagPair>{});
  // 默认用请求集合替换旧值，增补模式保留其他键，删除模式要求更新值为空。
  SERDE_STRUCT_FIELD(mode, flat::SetTagMode(flat::SetTagMode::REPLACE));
  // 通用标签会影响多个会话，开启认证时需可写管理员令牌。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// tags 返回合并后的完整集合，结果与旧值相同则直接返回并省去持久化。
DEFINE_SERDE_HELPER_STRUCT(SetUniversalTagsRsp) { SERDE_STRUCT_FIELD(tags, std::vector<flat::TagPair>{}); };

// 从主节点当前数据快照中精确查找一组共享标签。
DEFINE_SERDE_HELPER_STRUCT(GetUniversalTagsReq) {
  // 查询限定在接收节点配置的集群内，不匹配则返回错误。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 按完整通用标识查表，前缀匹配由列表接口提供。
  SERDE_STRUCT_FIELD(universalId, String{});
  // 读取单组标签时客户端可省略用户信息，查询键只取通用标识。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 未找到该标识也会成功返回空 tags，仅凭列表长度无法区分未配置与空集合。
DEFINE_SERDE_HELPER_STRUCT(GetUniversalTagsRsp) { SERDE_STRUCT_FIELD(tags, std::vector<flat::TagPair>{}); };

// 遍历主节点快照中的通用标签表，一次返回符合前缀条件的条目。
DEFINE_SERDE_HELPER_STRUCT(ListUniversalTagsReq) {
  // 前缀筛选只在集群标识通过校验后执行。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // Only universal ids starting with this prefix are returned; empty lists everything.
  // 按字符串开头匹配通用标识，空串可匹配全部记录。
  SERDE_STRUCT_FIELD(prefix, String{});
  // 处理器不按用户筛选条目，调用来源仍受方法 31 的权限分类约束。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 列表中每项保留标签所属的通用标识，便于区分不同会话组。
DEFINE_SERDE_HELPER_STRUCT(UniversalTagsEntry) {
  // 服务端按此字符串升序排列结果，消除哈希表遍历次序的影响。
  SERDE_STRUCT_FIELD(universalId, String{});
  // 复制该标识下的整组键值，前缀条件不作用于标签键。
  SERDE_STRUCT_FIELD(tags, std::vector<flat::TagPair>{});
};

// 客户端取出有序的 entries，前缀未命中时得到空向量。
DEFINE_SERDE_HELPER_STRUCT(ListUniversalTagsRsp) { SERDE_STRUCT_FIELD(entries, std::vector<UniversalTagsEntry>{}); };

// 一次查询所有已配置节点类型的最新版本，无需逐个请求配置正文。
DEFINE_SERDE_HELPER_STRUCT(GetConfigVersionsReq) {
  // 校验集群后才从主节点快照枚举配置表。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 客户端只传集群标识，用户字段不参与版本表选择。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 返回同一份配置快照内各类型的版本上界。
DEFINE_SERDE_HELPER_STRUCT(GetConfigVersionsRsp) {
  // 键取节点类型的字符串表示，值取该类型有序版本表的最大键。
  SERDE_STRUCT_FIELD(versions, RHStringHashMap<flat::ConfigVersion>{});
};

// 主节点按客户端标识对单个分片加共享锁，复制会话后释放锁再关联标签。
DEFINE_SERDE_HELPER_STRUCT(GetClientSessionReq) {
  // 集群不匹配时先返回错误，不把跨集群查询当作会话缺失。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 空标识作为参数错误返回，非空但未命中则保留响应中的空会话。
  SERDE_STRUCT_FIELD(clientId, String{});
  // 查询使用客户端标识定位会话，处理器不按调用用户过滤。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 将启动阶段、会话本身和关联标签分开返回，缺失会话仍可判断启动阶段。
DEFINE_SERDE_HELPER_STRUCT(GetClientSessionRsp) {
  // 主租约开始后尚未经过配置的启动时长时为真，此时会话可能尚未重新上报。
  SERDE_STRUCT_FIELD(bootstrapping, bool(false));
  // 成功查到时带回会话副本，未命中时为空且不再查标签。
  SERDE_STRUCT_FIELD(session, std::optional<flat::ClientSession>{});
  // 用命中会话的通用标识查出标签，未配置时保留空向量。
  SERDE_STRUCT_FIELD(referencedTags, std::vector<flat::TagPair>{});
};

// 主节点按当前目标状态计算新链头，顺序或状态变化时持久化递增后的链版本。
DEFINE_SERDE_HELPER_STRUCT(RotateLastSrvReq) {
  // 先确认链所在集群，避免在其他集群轮换同号链。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 链号必须非零且存在，服务端在写锁内取该链及各目标状态。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId(0));
  // 开启认证时先校验轮换权限，再检查链号和候选目标。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 指定链内目标时直接将其移到链首，省略时仅在原链头为 LASTSRV 且有后继时将原链头移到末尾。
  // 轮换后新链头的公开状态为 LASTSRV，其余为 OFFLINE，各目标的本地上报状态保持不变。
  SERDE_STRUCT_FIELD(first, std::optional<flat::TargetId>{});
};

// chain 返回实际顺序和公开状态，未轮换时仍返回原链及其版本。
DEFINE_SERDE_HELPER_STRUCT(RotateLastSrvRsp) { SERDE_STRUCT_FIELD(chain, flat::ChainInfo{}); };

// 读取主节点根据存储心跳维护的孤立目标索引。
DEFINE_SERDE_HELPER_STRUCT(ListOrphanTargetsReq) {
  // 仅列出当前集群的上报结果，集群错误不会返回空列表冒充成功。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 该查询不按用户划分目标，客户端可用默认用户请求。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// targets 收集按目标号索引的孤立记录，响应未额外按节点分组。
DEFINE_SERDE_HELPER_STRUCT(ListOrphanTargetsRsp) { SERDE_STRUCT_FIELD(targets, std::vector<flat::TargetInfo>()); };

// 保存偏好后可显式请求轮换，开启自动调序时后台也会在重算后全链均为 SERVING 时尝试轮换。
DEFINE_SERDE_HELPER_STRUCT(SetPreferredTargetOrderReq) {
  // 限定偏好设置作用的集群，校验成功后才处理目标列表。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 链号必须非零，成员检查基于写锁内取得的当前链。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId{0});
  // 列表须非空、无重复且全部属于该链，允许只列出部分成员。
  SERDE_STRUCT_FIELD(preferredTargetOrder, std::vector<flat::TargetId>{});
  // 持久化偏好前依据认证配置检查管理员写权限。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// chain 带回保存的偏好，当前目标顺序和路由版本不会因本次设置而改变。
DEFINE_SERDE_HELPER_STRUCT(SetPreferredTargetOrderRsp) { SERDE_STRUCT_FIELD(chain, flat::ChainInfo{}); };

// 按已保存的偏好尝试一步轮换，在首个错位处检查期望目标能否服务。
DEFINE_SERDE_HELPER_STRUCT(RotateAsPreferredOrderReq) {
  // 接收端先校验集群，防止读取另一集群的偏好顺序。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 只需指定非零链号，主节点从这条链的记录中读取偏好和当前顺序。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId(0));
  // 认证开启时，触发实际轮换也需要可写管理员令牌。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 首个错位处的期望目标尚未服务时返回原链，否则将原占位目标移到链尾并把公开状态改为 OFFLINE。
// 每次至多移走一个成员，返回的顺序可能仍未满足偏好。
DEFINE_SERDE_HELPER_STRUCT(RotateAsPreferredOrderRsp) { SERDE_STRUCT_FIELD(chain, flat::ChainInfo{}); };

// 在主节点写锁内修改一条链的成员，事务提交成功后才同步内存链和相关目标。
DEFINE_SERDE_HELPER_STRUCT(UpdateChainReq) {
  // 操作码随请求传输，服务端只接受这里列出的四种取值。
  enum class Mode : uint8_t {
    // 新增尚未登记的目标，初始公开状态为 OFFLINE，并追加到链尾。
    ADD = 0,
    // 仅当链内目标的公开状态为 OFFLINE 时才移除，同时清除持久化目标信息及内存目标记录。
    REMOVE = 1,
    // 无需等待离线即可解除成员关系，保留目标记录，已不在链内时直接成功。
    FORCE_REMOVE = 2,
    // 复用已有且未被其他链占用的目标，实际追加前要求原成员均为 OFFLINE 或 LASTSRV。
    FORCE_ADD = 3,
  };
  // 先校验链与目标所属集群，再检查操作权限和编号。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 普通和强制操作共用管理员校验，强制模式不会绕过认证。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 必须指定非零且已存在的链，找不到时返回 kChainNotFound。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId(0));
  // 目标号不能为零，其记录应已存在还是尚未创建由操作模式决定。
  SERDE_STRUCT_FIELD(targetId, flat::TargetId(0));
  // 省略时走普通新增路径，复用旧记录须显式选择 FORCE_ADD。
  SERDE_STRUCT_FIELD(mode, Mode::ADD);
};

// chain 包含操作完成后的成员及链版本，强制模式遇到已满足的成员关系可返回原链。
DEFINE_SERDE_HELPER_STRUCT(UpdateChainRsp) { SERDE_STRUCT_FIELD(chain, flat::ChainInfo{}); };

// 创建链式复制表与纠删码表的分组映射，主节点在写锁内排查既有映射冲突。
DEFINE_SERDE_HELPER_STRUCT(AddCrEcMappingReq) {
  // 两端链表均从接收节点所属集群查找，集群不符时拒绝关联。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 方法按默认写权限准入，启用认证时仍须另行通过管理员令牌校验。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 复制表按 crGroupSize 分组，纠删码表按数据分片数与校验分片数之和分组，两表都须整分且组数相等。
  // 创建时还会逐条检查纠删码表中的链是否只有一个目标。
  SERDE_STRUCT_FIELD(crEcMapping, flat::CrEcMappingInfo{});
};

// 映射与路由版本一并提交并发布至内存后返回空占位，不回传链表内容。
DEFINE_SERDE_HELPER_STRUCT(AddCrEcMappingRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 解除已登记的两表关联，操作只清除映射记录。
DEFINE_SERDE_HELPER_STRUCT(RemoveCrEcMappingReq) {
  // 先校验所属集群，防止误删同号映射。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 删除映射时按认证开关检查令牌持有人的管理权限和写权限。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 按映射号精确删除，不存在时返回参数错误，重复删除也会失败。
  SERDE_STRUCT_FIELD(mappingId, flat::CrEcMappingId{});
};

// 空响应确认映射已从持久化存储和内存路由移除，两端链表仍保留。
DEFINE_SERDE_HELPER_STRUCT(RemoveCrEcMappingRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 对已有映射做双端扩容，沿用原表号和分组参数，仅切换表版本。
DEFINE_SERDE_HELPER_STRUCT(UpdateCrEcMappingReq) {
  // 新旧表版本均在指定集群中比较，集群错误先于版本校验返回。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 更新映射即使只传版本号，启用认证时也要验证管理员写权限。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 用已有映射查出两端的表号及旧版本，映射缺失时拒绝更新。
  SERDE_STRUCT_FIELD(mappingId, flat::CrEcMappingId{});
  // 复制表的新版本必须存在、链数增加且逐项保留旧链序列前缀。
  SERDE_STRUCT_FIELD(crChainTableVersion, flat::ChainTableVersion{});
  // 纠删码表也须保留原前缀并扩展，扩展后两端完整分组数必须一致。
  // 两端追加的链号都不能已被现有映射占用，扩容时未对新增纠删码链重复执行单目标检查。
  SERDE_STRUCT_FIELD(ecChainTableVersion, flat::ChainTableVersion{});
};

// 两端验证通过后用同一条映射记录发布新版本组合，成功响应不含表数据。
DEFINE_SERDE_HELPER_STRUCT(UpdateCrEcMappingRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 保留的纠删码重同步查询结构，当前服务清单没有注册对应方法。
DEFINE_SERDE_HELPER_STRUCT(ListEcResyncReq) {
  // 结构保留集群标识，现有 list-ec-resync 命令通过 ResyncUtils 直接查询。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 该用户字段没有对应的管理服务处理器读取。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
};

// 预留响应以 targets 表示目标列表，当前命令读取的是重同步状态记录。
DEFINE_SERDE_HELPER_STRUCT(ListEcResyncRsp) { SERDE_STRUCT_FIELD(targets, std::vector<flat::TargetInfo>()); };

// 删除已清空的链，主节点在同一写锁内检查成员并执行删除。
DEFINE_SERDE_HELPER_STRUCT(RemoveChainReq) {
  // 删除只针对匹配的集群，集群校验失败时不会进入链查找。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 开启认证时必须使用可写管理员令牌删除链记录。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 链不存在或仍含目标都会返回参数错误，须先完成成员移除。
  SERDE_STRUCT_FIELD(chainId, flat::ChainId(0));
};

// 链记录与路由版本的事务成功且内存链已移除后，返回空占位。
DEFINE_SERDE_HELPER_STRUCT(RemoveChainRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

// 主节点持写锁在内存路由中标记禁用，本次 RPC 不直接写入目标记录或递增路由版本。
DEFINE_SERDE_HELPER_STRUCT(DisableTargetReq) {
  // 先检查集群归属，防止把禁用时间记到其他集群的同号目标。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 来源通过写权限检查后，认证开启时还需校验可写管理员令牌。
  SERDE_STRUCT_FIELD(user, flat::UserInfo{});
  // 主节点查不到正式目标时返回 StorageCode::kTargetNotFound，孤立目标不参与禁用。
  SERDE_STRUCT_FIELD(targetId, flat::TargetId{});
  // 客户端以本次 UTC 时间作为等待下界，零值由服务端补齐，已禁用目标只接受更新的时间。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});
};

// 空响应仅确认内存已满足请求，后台持久化后再回填 disabledPersistTimestamp。
// 客户端等到禁用标记有效、两时间戳相等且不早于请求、目标本地已离线才返回成功。
// 轮询时目标缺失即返回 MgmtdCode::kTargetNotFound，条件未齐则等待 100 毫秒再查。
// 轮数上限取配置时长除以 100 毫秒与 1000 中的较大值，耗尽后返回 kTimeout，不撤销禁用。
DEFINE_SERDE_HELPER_STRUCT(DisableTargetRsp) { SERDE_STRUCT_FIELD(dummy, Void{}); };

}  // namespace hf3fs::mgmtd
