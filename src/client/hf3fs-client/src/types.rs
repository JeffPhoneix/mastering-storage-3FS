use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Strong-typed IDs (transparent newtypes)
// ---------------------------------------------------------------------------

// 节点编号以单个 32 位整数传输，关联目标位置和节点服务地址。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct NodeId(pub u32);

// 目标编号保留完整的 64 位宽度，透明包装不会给 JSON 增加对象层。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct TargetId(pub u64);

// 链编号标识一组副本，类型上与同宽的节点编号隔离。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct ChainId(pub u32);

// 链表编号只确定表的身份，定位具体内容还需要链表版本。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct ChainTableId(pub u32);

// ---------------------------------------------------------------------------
// Enums
// ---------------------------------------------------------------------------

// 节点角色决定配置表的选择，枚举按管理协议的大写名称传输。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Default)]
pub enum NodeType {
    // 管理节点维护路由和配置，主从身份另看节点状态。
    Mgmtd,
    // 元数据节点提供按路径或 inode 编号查询属性的服务。
    Meta,
    // 存储节点承载目标，副本查询需定位到它的服务地址。
    Storage,
    // 普通客户端通过续约维持会话，也是 Rust 缺省的角色。
    #[default]
    Client,
    // FUSE 挂载进程以独立角色登记客户端会话。
    Fuse,
    // 纠删码工作进程使用节点心跳上报状态。
    EcWorker,
    // 回收工作进程通过节点服务提供磁盘和链的回收进度。
    GcWorker,
    // 键值缓存客户端按协议使用连写的 KVCACHE，并通过会话续约。
    #[serde(rename = "KVCACHE")]
    KvCache,
    // VECACHE 同样使用无下划线的名称，以便与管理端会话类型匹配。
    #[serde(rename = "VECACHE")]
    VeCache,
    // 元数据缓存目录服务归入心跳节点，独立于普通元数据角色。
    MetaCacheDirectory,
}

// 节点活跃性由管理端发布，选择服务节点时还需结合角色。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Default)]
pub enum NodeStatus {
    // 主管理节点属于活跃节点，承担需要主节点执行的请求。
    PrimaryMgmtd,
    // 心跳已连接，管理端的活跃节点选择器会纳入此状态。
    HeartbeatConnected,
    // 建连中是缺省值，缺少状态字段不会被解释成心跳正常。
    #[default]
    HeartbeatConnecting,
    // 心跳已失败，仍能从快照读到节点记录。
    HeartbeatFailed,
    // 被管理端停用的节点不在活跃节点集合内。
    Disabled,
}

// 管理端根据链上各目标的本地状态推导对外角色，供路由使用。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Default)]
pub enum PublicTargetState {
    // 缺失公开状态时保留无效值，不能据此选择服务副本。
    #[default]
    Invalid,
    // 已进入链的服务副本集合，实际顺序取自链成员列表。
    Serving,
    // 服务副本全失时保留的恢复候选，需等其恢复或调整链顺序。
    Lastsrv,
    // 当前处于同步阶段，完成后还要由管理端重新判定角色。
    Syncing,
    // 已在等待队列，转入同步还需要服务副本和空闲的同步位置。
    Waiting,
    // 目标未参与当前服务，重新上线后仍需经过链状态判断。
    Offline,
}

// 存储端报告本地就绪程度，管理端结合原有公开角色计算下一状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Default)]
pub enum LocalTargetState {
    // 缺少本地状态时不能断言目标在线或已追平。
    #[default]
    Invalid,
    // 本地已追平，可供链状态更新逻辑判断同步是否完成。
    Uptodate,
    // 目标已在线，单凭此值无法确认它已获准对外服务。
    Online,
    // 本地已离线，具体原因需要查存储节点的目标标志。
    Offline,
}

// 配置状态补充版本号，区分内容差异、检查失败和版本落后。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Default)]
pub enum ConfigStatus {
    // 节点报告正常，仍需另行比较该角色的最新版本。
    Normal,
    // 运行配置与渲染并应用环境覆盖后的预期配置有差异。
    Dirty,
    // 渲染或装载预期配置等步骤失败，无法正常完成比对。
    Failed,
    // 旧响应未提供配置状态时，Rust 保留未知状态。
    #[default]
    Unknown,
    // 表示上报的配置版本尚未追上对应类型的最新版本。
    Stale,
}

// ---------------------------------------------------------------------------
// Data structs
// ---------------------------------------------------------------------------

// 节点标签按键值对传递，下列默认解码的结构允许旧响应缺少字段。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct TagPair {
    // 标签名决定匹配维度，例如按流量区域挑选节点。
    pub key: String,
    // 标签内容用于与所需区域等筛选条件比较。
    pub value: String,
}

// 记录节点或会话的构建标识，字段沿用旧版布局，解释时要区分版本。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ReleaseVersion {
    // C++ 用此字节区分旧版与新版编码，值为一时使用新版布局。
    pub major_version: u8,
    // 在新版布局中此字段承载是否为发布版本的标记。
    pub minor_version: u8,
    // 旧版直接存放补丁号，新版需从复合字段解出。
    pub patch_version: u8,
    // 提交哈希的短值可区分不同源码构建。
    pub commit_hash_short: u32,
    // 旧版记录构建时间的秒数，新版高 32 位存标签日期，低 32 位存补丁号。
    pub build_time_in_seconds: u64,
    // 构建流水线编号与配置版本独立，可用于定位发布产物。
    pub build_pipeline_id: u32,
}

// 同一组服务共享一组端点，解析地址时应先匹配服务名。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ServiceGroupInfo {
    // 记录本组可处理的服务名，例如 StorageSerde。
    pub services: Vec<String>,
    // 以文本保留该组网络地址，调用方再按传输类型选取端点。
    pub endpoints: Vec<String>,
}

// 节点上报的进程信息把逻辑节点编号关联到运行位置和可访问服务。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct AppInfo {
    // 对应路由节点表的数字键，查询 HashMap 前需转成字符串。
    pub node_id: u32,
    // 主机名用于辨认部署位置，实际访问地址取自服务组。
    pub hostname: String,
    // 上报进程在所在系统的进程号，可辅助辨认重启后的实例。
    pub pid: u32,
    // 按服务分组保留地址，避免把其他服务的端口用于当前 RPC。
    pub service_groups: Vec<ServiceGroupInfo>,
    // 记录进程所运行的二进制版本，独立于动态配置版本。
    pub release_version: ReleaseVersion,
    // 保存容器环境的 Pod 名称，未上报时解码为空串。
    pub podname: String,
}

// 路由中的节点记录同时提供寻址信息、活跃状态和配置进度。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct NodeInfo {
    // 通过进程信息取得节点编号、主机名和各服务的地址。
    pub app: AppInfo,
    // 协议键为 type，Rust 使用 node_type 避开关键字。
    #[serde(rename = "type")]
    pub node_type: NodeType,
    // 结合角色筛选当前可用的服务节点。
    pub status: NodeStatus,
    // 管理端构造快照时可从热数据补入最近心跳时间，缓存命中时沿用旧值。
    pub last_heartbeat_ts: String,
    // 节点附带的标签集合支持按区域等条件进一步筛选。
    pub tags: Vec<TagPair>,
    // 节点上报的配置版本，可与同角色最新版本比较。
    pub config_version: u64,
    // 标明该节点的配置检查结果，版本相同仍可能存在内容差异。
    pub config_status: ConfigStatus,
}

// 链成员条目只携带目标标识和公开状态，物理位置另查目标表。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChainTargetInfo {
    // 转成十进制字符串后可在同一份路由的 targets 中查找。
    pub target_id: u64,
    // 保留这一版链中成员的服务或恢复阶段。
    pub public_state: PublicTargetState,
}

// 一条链的版本化成员顺序决定如何按位置解释各个副本。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChainInfo {
    // 供文件布局或块查询引用的链编号。
    pub chain_id: u32,
    // 单链变更使用独立版本，不能用全局路由版本代替。
    pub chain_version: u32,
    // 按服务端给出的链顺序遍历成员，逐项关联目标和节点。
    pub targets: Vec<ChainTargetInfo>,
    // 记录期望的目标编号顺序，当前实际顺序仍以 targets 为准。
    pub preferred_target_order: Vec<u64>,
}

// 管理端的目标视图把链成员、物理位置和禁用持久化进度关联起来。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct TargetInfo {
    // 目标自身编号，即使脱离目标表单独返回也可识别。
    pub target_id: u64,
    // 对外路由状态由管理端维护，可能与本地上报阶段不同。
    pub public_state: PublicTargetState,
    // 来自存储端的本地状态，是管理端调整链成员角色的输入。
    pub local_state: LocalTargetState,
    // 记录目标关联的链，孤立目标也可能保留上报的链编号。
    pub chain_id: u32,
    // 缺少节点编号时无法沿 targets → nodes 找到副本地址，GC 选取负责节点时也会跳过该目标。
    pub node_id: Option<u32>,
    // 节点内磁盘下标可缺失，零号盘和位置未知需要分开表示。
    pub disk_index: Option<u32>,
    // 目标占用字节数，常规路由快照构造时可由热数据补入。
    pub used_size: u64,
    // 禁用标记独立于在线状态，存储端据此限制自动恢复。
    pub disabled: bool,
    // 记录启用或禁用状态的变更时间，管理端据此比较更新先后。
    pub disabled_timestamp: String,
    // 后台事务成功后回填已保存的时间，与变更时间不同表示尚未追平。
    pub disabled_persist_timestamp: String,
}

// 链表把布局引用的有序位置映射到实际链编号。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChainTable {
    // 标识同一组历史版本，在路由的外层映射中定位。
    pub chain_table_id: u32,
    // 标识该表的具体版本，决定布局看到哪一组链。
    pub chain_table_version: u32,
    // C++ 的 RoutingInfo::getChainId 拒绝表内索引零，对正索引按 (索引 - 1) % 表长取实际链号。
    pub chains: Vec<u32>,
    // 保存该版链表的说明文字，不参与槽位计算。
    pub desc: String,
}

// 编码后端和矩阵类型按枚举名传输，未知名称会使包含它的快照解码失败。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Default)]
pub enum EncodingType {
    // 缺少编码类型时默认使用 Jerasure 的柯西矩阵方案。
    #[default]
    JerasureRsCauchy,
    // 使用 Jerasure 的范德蒙德矩阵方案。
    JerasureRsVand,
    // 对应协议名 ISA_L_RS_CAUCHY，选择 ISA-L 柯西矩阵实现。
    IsaLRsCauchy,
    // 对应 ISA_L_RS_VAND，表示 ISA-L 范德蒙德矩阵实现。
    IsaLRsVand,
    // 此变体含额外的 e，自动生成的名称与服务端 LIBERASURECODE_RS_VAND 有差异。
    LiberasureecodeRsVand,
}

// 纠删码映射携带的编码参数决定每组分片构成。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct EncodingArgs {
    // 标识编码实现，解析路由时只保存选择结果。
    pub encoding_type: EncodingType,
    // 每组原始数据分片数，与校验分片数相加得到组宽。
    pub data_fragments: u32,
    // 每组额外的校验分片数，参与计算所需的分片链数量。
    pub parity_fragments: u32,
    // 编码字长参数，Rust 缺字段补零，C++ 结构的初始值为八。
    pub word_size: u32,
}

// 将指定版本的链复制表与纠删码表及其分组方式绑定。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct CrEcMappingInfo {
    // 映射自身的标识，对应路由中 crEcMappings 的键。
    pub cr_ec_mapping_id: u32,
    // 源端链复制表编号，用于查找参与分组的普通链。
    pub cr_chain_table_id: u32,
    // 固定源表版本，避免按其他版本的顺序解释源链。
    pub cr_chain_table_version: u32,
    // 目标纠删码表编号，定位承载分片的链序列。
    pub ec_chain_table_id: u32,
    // 与目标表编号共同确定可用于放置分片的链表。
    pub ec_chain_table_version: u32,
    // 每组包含的复制链数量，独立于纠删码分片总数。
    pub cr_group_size: u32,
    // 描述目标分组的数据与校验分片配比及编码方式。
    pub encoding_args: EncodingArgs,
}

// 管理端返回的完整路由视图，JSON 对象的各级数字键在这里均按字符串保存。
/// Full routing information snapshot from mgmtd.
///
/// Note: C++ serializes `robin_hood::unordered_map<uint32_t, T>` with string
/// keys (e.g. `"10001"`), so all maps use `HashMap<String, T>`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct RoutingInfo {
    // 快照的全局版本，可原样带入下一次条件查询。
    pub routing_info_version: u64,
    // 记录构造快照时主节点是否仍在租约启动窗口内，命中缓存时不会按请求时间重算。
    pub bootstrapping: bool,
    // 以节点编号索引进程及服务地址，是目标寻址的最后一跳。
    pub nodes: HashMap<String, NodeInfo>,
    // 外层键是表号，内层键是版本号，要找最新版需按数值比较版本，不能按字符串排序或取迭代末项。
    pub chain_tables: HashMap<String, HashMap<String, ChainTable>>,
    // 以链编号取有序成员，供布局解析和副本查询共用。
    pub chains: HashMap<String, ChainInfo>,
    // 以目标编号关联所在节点、磁盘和禁用状态。
    pub targets: HashMap<String, TargetInfo>,
    // 以映射编号定位两类链表之间的对应关系。
    pub cr_ec_mappings: HashMap<String, CrEcMappingInfo>,
}

// ---------------------------------------------------------------------------
// RPC Request / Response types
// ---------------------------------------------------------------------------

// 只提交集群和本地路由版本，省略的 allowFollower 在管理协议中默认为假。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetRoutingInfoReq {
    // 主节点读取路由前先核对请求所属集群。
    pub cluster_id: String,
    // 主节点拒绝超前版本，同版时省略快照，落后时返回完整快照而非版本间的差量。
    pub routing_info_version: u64,
}

// 允许管理端在成功响应中省去未变化的路由。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetRoutingInfoRsp {
    // 有值时可替换整份缓存，空值表示本次没有可安装的新快照。
    pub info: Option<RoutingInfo>,
}

// 读取某类节点的配置，版本号与精确匹配开关共同决定查询模式。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetConfigReq {
    // 限定配置所属集群，管理端在访问配置表前校验。
    pub cluster_id: String,
    // 选择独立维护版本历史的角色，未知角色会被管理端拒绝。
    pub node_type: NodeType,
    // 版本超过该角色的最新值时返回业务错误。
    pub config_version: u64,
    // 为真按版本查找，为假仅当最新版本更高时返回其正文。
    pub exact_version: bool,
}

// 保存同一版本的配置内容和发布说明。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ConfigInfo {
    // 标明返回正文实际所属的版本，查询最新配置时由服务端决定。
    pub config_version: u64,
    // 原始配置文本，含模板时还需结合节点信息渲染。
    pub content: String,
    // 保留发布者提交的说明，便于识别版本间的变化。
    pub desc: String,
}

// 配置查询成功后仍可能没有匹配记录。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetConfigRsp {
    // 精确版本缺失或没有更新时为空，调用方需先检查再取正文。
    pub info: Option<ConfigInfo>,
}

// 列举指定集群的会话，省略轻量开关时服务端走完整查询。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ListClientSessionsReq {
    // 用于管理端校验所属集群，不限定单个会话。
    pub cluster_id: String,
}

// 管理端按客户端续约维护记录，缺失的兼容字段由 Rust 默认值补齐。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ClientSession {
    // 标识续约客户端，管理端按此值区分会话记录。
    pub client_id: String,
    // 客户端在续约数据中发布的服务和地址。
    pub service_groups: Vec<ServiceGroupInfo>,
    // 当前 C++ 会话未单列此字段，缺失时为空，应使用 client_id 识别客户端。
    pub session_id: String,
    // 当前协议用 start 表达会话起点，此兼容字段可能为空。
    pub create_time: String,
    // 当前会话结构未直接发送到期时间，空串无法用于判定失效。
    pub expire_time: String,
    // 客户端续约时报告的配置版本，可对照对应角色的配置表。
    pub config_version: u64,
    // 管理端创建该会话记录的时间，可能晚于进程启动时间。
    pub start: String,
    // 最近一次续约时间，可用于判断客户端多久未续约。
    pub last_extend: String,
    // 管理端用这个标识查找会话关联的通用标签。
    pub universal_id: String,
    // 客户端随续约数据提供的描述，未设置时为空。
    pub description: String,
    // 上报会话的客户端构建版本，供区分不同发布批次。
    pub release_version: ReleaseVersion,
    // 客户端上报的配置检查状态，缺字段时按未知处理。
    pub config_status: ConfigStatus,
    // 以 type 区分普通客户端、FUSE 及缓存客户端等会话角色。
    #[serde(rename = "type")]
    pub node_type: NodeType,
    // 客户端自己上报的启动时间，与管理端建会话时间分开保留。
    pub client_start: String,
}

// 保留会话与启动状态，服务端额外返回的 referencedTags 未在此建模。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ListClientSessionsRsp {
    // 主节点逐分片加读锁复制现存记录，遍历时不按 last_extend 过滤，不能据此断言客户端仍在线。
    pub sessions: Vec<ClientSession>,
    // 按主节点租约开始时间和启动窗口计算，帮助解释启动期的会话列表。
    pub bootstrapping: bool,
}

// 发布配置的请求体未携带 user，HTTP 令牌与管理端用户校验需分开考虑。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct SetConfigReq {
    // 先校验目标集群，避免将配置写入其他集群。
    pub cluster_id: String,
    // 主节点按角色在写锁内选择旧版本并生成后继版本。
    pub node_type: NodeType,
    // 正文随新版本在读写事务中持久化。
    pub content: String,
    // 发布说明随配置写入同一条版本记录。
    pub desc: String,
}

// 发布应答只确认管理端产生的版本，节点通过后续心跳或续约获取更新。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct SetConfigRsp {
    // 管理端完成事务并更新内存配置表后返回的新版本号。
    pub config_version: u64,
}

// Rust 启用封装的请求布局，当前 Mgmtd 方法表未注册 enableTarget。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct EnableTargetReq {
    // 由管理客户端附带的集群名，不能用它定位具体存储服务。
    pub cluster_id: String,
    // 指定希望恢复的目标，此请求没有携带迁移目的链。
    pub target_id: u64,
}

// 空载荷仅表示封装预期的成功形态，未提供实际目标状态。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct EnableTargetRsp {}

// 向管理端请求禁用目标，省略时间戳时由管理端使用当前时间。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct DisableTargetReq {
    // 管理端在执行管理员权限检查前先验证这个集群标识。
    pub cluster_id: String,
    // 主节点按编号在目标表查找，已禁用且时间未更新时可保持原记录。
    pub target_id: u64,
}

// 空应答没有持久化凭据，管理端另由后台任务写入目标状态。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct DisableTargetRsp {}

// ---------------------------------------------------------------------------
// Storage service types
// ---------------------------------------------------------------------------

// 磁盘介质按服务端名称解码，保留未知分支以兼容新增类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum DiskMediaType {
    // 机械盘上报 HDD，调用方可按介质区分同节点的磁盘。
    HDD,
    // 固态盘上报 SSD，与磁盘序号和规则编号分别保存。
    SSD,
    // 未识别的名称和缺失的介质字段都归入未知，回写时统一为 UNKNOWN。
    #[default]
    #[serde(other, rename = "UNKNOWN")]
    Unknown,
}

// 节点按存储路径返回空间快照，包含文件系统与块引擎两种统计口径。
/// Storage::spaceInfo response
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct SpaceInfo {
    // 存储根目录，服务端按目标目录的父路径归集目标编号。
    pub path: String,
    // 文件系统报告的总容量，单位为字节。
    pub capacity: u64,
    // 空闲字节数包含文件系统空闲量和块引擎可复用的预留量。
    pub free: u64,
    // 文件系统直接报告的可用字节数，未加回引擎预留量。
    pub available: u64,
    // 此路径下的目标编号，可与管理路由中的目标记录关联。
    pub target_ids: Vec<u64>,
    // 按磁盘下标取得的设备厂商信息，旧响应缺失时为空。
    pub manufacturer: String,
    // 设备固件信息随磁盘返回，与节点应用版本分开记录。
    pub firmware: String,
    // 指示路径对应的物理介质，未知值仍允许解码其余容量信息。
    pub media_type: DiskMediaType,
    // 最后命中的磁盘限速规则从零编号，无匹配时为空。
    /// Zero-based index of the last matching rule in `disk_rules`, if any.
    pub qos_rule_index: Option<u32>,
}

// 指定本次空间查询能否复用存储节点缓存。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct SpaceInfoReq {
    // 为真时跳过有效期判断并重查磁盘，NodeClient 默认传假。
    pub force: bool,
}

// 节点收集完所有路径后统一返回，任一路径查询失败可导致整个 RPC 失败。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct SpaceInfoRsp {
    // 顺序对应节点的存储路径列表，数组下标也用于匹配磁盘限速规则。
    pub space_infos: Vec<SpaceInfo>,
}

// 节点目标快照比管理端 TargetInfo 多出本地路径、链角色和离线原因。
/// Storage::queryTargets response
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct StorageTarget {
    // 用于和管理端路由的同一目标核对状态。
    pub target_id: u64,
    // 目标目录，父目录通常对应空间查询的磁盘路径。
    pub path: String,
    // 磁盘错误会阻止自动恢复，也会汇总为引擎用量响应中的磁盘错误。
    pub disk_error: bool,
    // 标识目标所在磁盘空间偏低，是否拒绝新建块另有开关。
    pub low_space: bool,
    // 指示写入需要新建块时是否拒绝创建。
    pub reject_create_chunk: bool,
    // 标识本地目标是否承担当前链头角色。
    pub is_head: bool,
    // 标识本地目标是否处于链尾，单副本时两端角色可重合。
    pub is_tail: bool,
    // Rust 此处要求整数，服务端 VersionedChainId 含链号和版本两个字段，对象形态会解码失败。
    pub v_chain_id: u64,
    // 存储端自身的就绪状态，可与管理端记录对照。
    pub local_state: LocalTargetState,
    // 存储端持有的公开角色，取决于它已接收的路由更新。
    pub public_state: PublicTargetState,
    // 此处要求字符串，服务端的可选后继含节点和目标信息，结构化值或 null 均不匹配。
    pub successor: String,
    // 目标在本节点上的磁盘下标，可关联空间列表中的同一位置。
    pub disk_index: u32,
    // 当前关联的链编号，用于定位副本集合。
    pub chain_id: u32,
    // 记录主动请求离线的原因，阻止目标自行恢复。
    pub offline_upon_user_request: bool,
    // 标识该目标是否使用块引擎承载数据。
    pub use_chunk_engine: bool,
    // 停止流程导致的离线也会阻止自动恢复。
    pub offline_caused_by_stop: bool,
    // Rust 按字符串数组读取，服务端 ReplicaAddress 还携带目标和节点信息，需留意元素形态。
    pub chain_addresses: Vec<String>,
    // 块引擎在块编号前拼接此值隔离目标，旧目标可用链号作为前缀。
    pub prefix_id: u32,
    // 最近一次校验的时间文本，独立于节点心跳时间。
    pub last_verify_timestamp: String,
    // 禁用时即便没有磁盘错误，目标也不能自行恢复。
    pub disabled: bool,
    // 当前启禁状态对应的操作时间，供比较状态更新顺序。
    pub disabled_timestamp: String,
    // 管理端确认写入的时间，存储端启用流程会检查它是否已追平。
    pub disabled_persist_timestamp: String,
    // 有迁移目的链时还需核对实际链号是否已经切换。
    pub move_to_chain_id: Option<u32>,
}

// 空请求将查询范围限定为所连接节点的全部本地目标。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct QueryTargetsReq {}

// 存储端复制同一份目标映射快照并清除进程内句柄后返回。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct QueryTargetsRsp {
    // 每项描述一个本地目标，查找特定成员应匹配编号而非依赖数组位置。
    pub targets: Vec<StorageTarget>,
}

// ---------------------------------------------------------------------------
// GC Worker types
// ---------------------------------------------------------------------------

// GcDiskStatus types (getDiskStatus RPC, service method #3)

// GC 服务把样本压缩为分位摘要，单位由引用它的年龄或次数字段决定。
/// TDigest-based distribution with min, percentiles, and max.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct Distribution {
    // 样本下界，空分布也可能给出零。
    pub min: f32,
    // 下四分位数，用于判断较低一段样本的分布。
    pub p25: f32,
    // 中位数代表居中样本，不能按链直接相加。
    pub p50: f32,
    // 上四分位数与下四分位数共同描述中间一半样本。
    pub p75: f32,
    // 九成分位点反映较高的复用年龄或访问次数。
    pub p90: f32,
    // 九十九分位点用于观察接近上界的长尾样本。
    pub p99: f32,
    // 最大观测值，空样本时需结合样本量解读。
    pub max: f32,
}

// 每条热点记录聚合相同根键下的对象，随所属表的扫描结果返回。
/// A single hotspot root entry: the root key, blob count, total size, and user tag.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct HotspotEntry {
    // 返回的根键可能已被缩略，不能直接当作完整对象键使用。
    pub root: String,
    // 该热点下计入统计的对象数。
    pub blob_count: u64,
    // 这些对象合计的字节数，可与对象数一起判断空间集中程度。
    pub total_size: u64,
    // 根键关联的用户标签，供区分热点来源。
    pub user: String,
    // 按秒记录热点对象的年龄分布。
    /// Blob age distribution (seconds).
    pub age_distribution: Distribution,
    // 保存副本访问次数合并后的分位摘要。
    /// Blob access count distribution.
    pub access_count_distribution: Distribution,
    // 合并后从未访问的对象占比，无样本时也返回零。
    /// Fraction in [0, 1] of this hotspot's blobs with a zero merged access count.
    pub zero_access_count_ratio: f32,
}

// 同一条链内按表汇总，保留量与扫描时的访问统计使用不同样本范围。
/// Per-table blob count and size within a chain.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GcTableStats {
    // 按映射后的表名汇总，条件删除时仍按对象原属的物理表分组。
    pub table: String,
    // 保留对象数量，可因淘汰而低于扫描样本数。
    pub blob_count: u64,
    // 保留对象的总字节数，供按表核算空间。
    pub total_size: u64,
    // 淘汰后遍历未删除对象才计算最早访问时间，未进入淘汰阶段时即使表非空也可能是零时间。
    /// Oldest access timestamp among retained blobs in this table.
    pub oldest_access_time: String,
    // 最近的有效访问时间，与最早时间共同界定保留范围。
    /// Newest access timestamp among retained blobs in this table.
    pub newest_access_time: String,
    // JSON 键是字节大小的十进制文本，值为该大小对应的对象数。
    /// Blob count grouped by blob size (bytes).  Key = blob size as string, value = count.
    pub blob_count_by_size: HashMap<String, u64>,
    // 回收进程按总字节数选出热点根键，关闭热点统计时列表可为空。
    /// Top-K hotspot root keys for this table, ranked by total size.
    pub hotspots: Vec<HotspotEntry>,
    // 以最后访问时间减创建时间，按秒描述对象被复用时已有多老。
    /// Distribution (seconds) of each blob's (accessTime - createTime): how long
    /// a blob had already existed when it was last reused ("reuse age").
    pub reuse_age_distribution: Distribution,
    // 仅统计被访问过的 STATE 对象，主访问时间早于创建时间时按零秒计。
    /// Reuse age distribution (seconds) for accessed STATE blobs, using only the
    /// primary access timestamp merged across replicas. Ages are clamped to zero;
    /// blobs without a create time contribute zero, and an empty distribution is zero.
    pub state_reuse_age_distribution: Distribution,
    // 扫描样本包含各副本都未访问过的对象，因此分位数可以为零。
    /// Distribution of the merged access count over every scanned blob of the
    /// table, including blobs never accessed on any replica (count 0).
    pub access_count_distribution: Distribution,
    // 零访问对象数除以扫描样本数，无法仅从分位数反推此比例。
    /// Fraction in [0, 1] of the table's scanned blobs with a zero merged access
    /// count. Exact count ratio, complementary to the distribution percentiles.
    pub zero_access_count_ratio: f32,
    // 合并多条链的零访问比例时用此分母加权，淘汰后仍保留扫描时计数。
    /// Number of scanned blobs behind `access_count_distribution` and
    /// `zero_access_count_ratio` (the ratio's denominator). Not reduced by
    /// eviction, unlike `blob_count`, so ratios can be merged across chains as
    /// a sample-count weighted mean.
    pub access_count_samples: u64,
}

// 查询按链号补入最近发布的进度，链号、回收归属和容量上限仍取自该盘快照。
/// Per-chain GC summary within a disk.
/// For local-head chains, all status fields are populated;
/// for non-head chains, only chain_id and is_local_head are meaningful.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GcChainSummary {
    // 关联当前磁盘上的链，也是服务端查找实时状态的键。
    pub chain_id: u32,
    // GC 从有节点号的 UPTODATE 目标中选取目标号与节点号组合哈希最高者，写链头可在别处。
    // 选中的存储节点与 GC 进程同主机且心跳已连接时置真，供扫描器筛选任务。
    pub is_local_head: bool,
    // LISTING 初期仍可读到上轮统计，列举失败或合并中止也会回到 IDLE。
    /// Current processing state: 0=IDLE, 1=LISTING, 2=MERGING, 3=EVICTING.
    pub state: String,
    // 本轮或最近一轮开始列举链头对象的时间。
    pub scan_start_time: String,
    // 第一阶段从链头扫描到的对象总数，尚未扣除淘汰项。
    pub total_blobs: u64,
    // 扫描对象的总字节数，可与本链容量限制对照。
    pub total_size: u64,
    // 合并副本访问信息后生成的逐表摘要。
    /// Per-table breakdown of blob count and size.
    pub table_stats: Vec<GcTableStats>,
    // 从磁盘空间及纠删码分配情况算出的本链容量上限，单位为字节。
    pub capacity_limit: u64,
    // 从链头列举对象所耗的毫秒数。
    /// Phase 1 (list) duration in milliseconds.
    pub last_list_duration_ms: i64,
    // 从其他副本合并访问元数据所耗的毫秒数。
    /// Phase 2 (merge) duration in milliseconds.
    pub last_merge_duration_ms: i64,
    // 进入淘汰阶段即记录时间，即使最终没有候选对象也会更新，跳过该阶段则沿用旧值。
    pub last_gc_start_time: String,
    // 条件删除所在淘汰阶段的耗时，单位为毫秒。
    /// Phase 3 (evict) duration in milliseconds.
    pub last_gc_duration_ms: i64,
    // 最近一次完成淘汰阶段时删除成功的对象数，本轮提前退出时仍可保留上轮计数。
    pub evicted_blobs: u64,
    // 按删除成功对象的扫描长度逐项累加字节数，不能据此推算磁盘空闲量的增幅。
    pub evicted_size: u64,
    // 条件删除逐项返回的所有失败都计入，因预算耗尽而未提交的对象不计入。
    pub skipped_blobs: u64,
    // 最近一次链处理结束的时间，区别于开始扫描或开始淘汰的时间。
    pub last_gc_time: String,
    // 记录该链处理期间最近的错误，磁盘查询成功时也可携带。
    pub last_error: String,
    // 配合错误消息判断异常发生在哪一轮。
    pub last_error_time: String,
    // 标识最近一轮待淘汰量超限后是否启用加速删除。
    /// Whether boost mode engaged in the last round because the bytes marked for
    /// eviction exceeded gc_evict_size_limit_per_chain.
    pub delete_boost_active: bool,
    // 加速后单批条件删除的规模，未启用时为零。
    /// Effective delete batch size reached by boost mode; 0 when not boosted.
    pub delete_boost_batch_size: u32,
    // 加速时并行执行的条件删除批次数，未启用时为零。
    /// Number of concurrent conditional-remove batches used by boost mode;
    /// 0 when not boosted.
    pub delete_boost_concurrency: u32,
    // 应用倍率后的单轮淘汰字节预算，实际释放量另看 evicted_size。
    /// Per-round eviction budget used by boost mode after applying
    /// evict_size_limit_multiplier; 0 when not boosted.
    pub delete_boost_evict_size_limit: u64,
    // 限制积压比例对基础批量的放大程度，关闭加速时为零。
    /// Backlog-ratio cap applied to the base delete batch size by boost mode
    /// (gc_delete_boost.max_batch_ratio); 0 when not boosted.
    pub delete_boost_max_batch_ratio: f64,
}

// 每盘记录来自 GC 工作进程的快照，查询时再按链补入实时状态。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GcDiskStatus {
    // 磁盘所属存储节点编号，不能用接收请求的 GC 节点编号替代。
    pub node_id: u32,
    // 节点内从零开始的下标，与空间查询返回顺序对应。
    pub disk_index: u32,
    // 取自存储端空间快照的磁盘根路径。
    pub disk_path: String,
    // 文件系统总容量字节数，供分配各链的容量限额。
    pub disk_capacity: u64,
    // 采样时记录的空闲字节数，查询本身不会重新扫描磁盘。
    pub disk_free: u64,
    // 统计在本盘有目标的复制链，同一条链只计一次。
    pub total_chains: u32,
    // 本盘所列复制链中由本机负责回收的链数，同一条链跨盘出现时扫描器只调度一次。
    pub local_head_chains: u32,
    // 盘上纠删码目标的已用字节合计，供区分两类空间占用。
    /// Sum of usedSize for all EC targets on this disk.
    pub ec_target_used_size: u64,
    // 按链列出本盘成员和回收归属，处理状态可能晚于磁盘快照。
    pub chains: Vec<GcChainSummary>,
    // 标记磁盘快照更新时间，单链完成时间另存于链摘要。
    pub last_update_time: String,
}

// 按存储节点筛选 GC 工作进程已保存的磁盘快照。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetDiskStatusReq {
    // 空数组选择全部节点，非空时服务端按编号集合过滤。
    pub node_ids: Vec<u32>,
}

// 服务端在读锁内复制磁盘快照，释放后过滤并逐链读取处理状态。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetDiskStatusRsp {
    // 返回匹配的磁盘集合，没有匹配节点时列表为空。
    pub disks: Vec<GcDiskStatus>,
}

// ---------------------------------------------------------------------------
// ChunkEngine observability types (StorageSerde method #21)
// ---------------------------------------------------------------------------

// 存储端按分配规格拆分块引擎计数，便于区分已用空间和预留空间。
/// Per-chunk-size usage statistics within a single disk.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChunkEngineUsageBySize {
    // 本条分配规格的块大小，单位为字节。
    pub chunk_size: u64,
    // 仍有活跃块对象的不同位置数，同一位置的多份引用不重复计数。
    pub position_count: u64,
    // 分配器按已分配块数乘该规格块大小得到的字节数。
    pub allocated_size: u64,
    // 引擎预留的字节数，空间查询会把预留量加回空闲量。
    pub reserved_size: u64,
    // 该规格下已无空位的组数。
    pub full_groups: u64,
    // 仍有部分位置可分配且已有占用的组数。
    pub active_groups: u64,
    // 已预分配磁盘空间但尚无占用的组数。
    pub empty_groups: u64,
}

// 每个引擎对应一项磁盘用量，并附上从本地目标快照汇总的故障标志。
/// Per-disk chunk engine usage snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChunkEngineUsagePerDisk {
    // 引擎在节点内的下标，也是归并同盘目标错误的键。
    pub disk_index: u32,
    // 由下标查得的目标根目录，无对应路径时服务端返回空串。
    pub disk_path: String,
    // 按引擎返回的规格逐项配对块大小和分配计数。
    pub usage_by_size: Vec<ChunkEngineUsageBySize>,
    // 同盘任一目标报告磁盘错误就置位，旧响应缺失时默认为假。
    /// At least one local target on this disk carries the disk-error offline flag.
    pub disk_error: bool,
}

// 节点级用量查询以空对象发起，响应包含逐盘引擎统计。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChunkEngineUsageRsp {
    // 按节点引擎列表顺序返回，一块盘可有多种分配规格。
    pub disks: Vec<ChunkEngineUsagePerDisk>,
}

// ---------------------------------------------------------------------------
// Mgmtd additional types
// ---------------------------------------------------------------------------

// 版本与说明的组合类型，批量查询最新版本时直接读取整数映射。
/// Config versions
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ConfigVersion {
    // 记录某一版配置的编号，与节点类型合用才能定位配置。
    pub config_version: u64,
    // 仅携带该版的说明，不含实际配置文本。
    pub desc: String,
}

// 请求各角色配置表的最新版本，省去逐个拉取正文的开销。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetConfigVersionsReq {
    // 由管理端校验集群，无需指定单个角色。
    pub cluster_id: String,
}

// 服务端从每类配置表的末项提取版本，以角色名作为键。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct GetConfigVersionsRsp {
    // 当前 MgmtdTypes.h 将 ConfigVersion 定义为 64 位整数，值无需再解包对象。
    /// Maps node type string (e.g. "STORAGE") to latest config version number.
    /// The C++ side serialises ConfigVersion (a StrongTypedef<uint32_t>) as a
    /// plain integer, so we deserialise as u64 here.
    pub versions: HashMap<String, u64>,
}

// 独立查询管理端的孤立目标索引，常规路由只收录其目标表中的成员。
/// Orphan targets
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ListOrphanTargetsReq {
    // 主节点校验集群名后才遍历孤立目标索引。
    pub cluster_id: String,
}

// 主节点遍历按目标编号维护的孤立集合并复制各项。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ListOrphanTargetsRsp {
    // 返回的是记录列表，定位具体目标时需看每项的 target_id。
    pub targets: Vec<TargetInfo>,
}

// ---------------------------------------------------------------------------
// QueryChunk types (StorageSerde method #12)
// ---------------------------------------------------------------------------

// 向指定存储节点查询目标和块元数据，内联块的正文也会随 inlineData 以 Base64 返回。
/// Request to query chunk metadata from a single storage target.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct QueryChunkReq {
    // 按链号查本地目标时跳过版本比较，仍要求本地未离线、有存储实例且公开状态为 SERVING、SYNCING 或 WAITING。
    pub chain_id: u32,
    // 十六进制文本解码后与目标前缀拼成引擎键，空键会跳过点查并保留 meta 的初始错误 kInvalidArg。
    /// Chunk ID as the readable dash-separated hex string, e.g.
    /// "00000000-00000000-03E80000-00000000"
    pub chunk_id: String,
}

// 这是块元数据的部分字段投影，实际查询响应保留原始 JSON 供调用方选择解析。
/// Per-chunk metadata returned by a single storage target.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ChunkMeta {
    // 块引擎查询路径把原始块版本填入提交版本。
    pub commit_ver: u64,
    // 该路径用同一个块版本填入更新版本，不能仅凭这两项判断副本一致。
    pub update_ver: u64,
    // 记录块元数据中的链版本，可与目标当前持有的链版本比较。
    pub chain_ver: u64,
    // 来自块元数据的有效长度，单位为字节，区别于分配容量。
    pub size: u64,
    // 原样保留块状态，当前块引擎的 copyMeta 将它设为已提交。
    pub chunk_state: serde_json::Value, // raw from server (enum u8)
    // 回收状态与提交状态分别传递，块引擎查询路径填入正常状态。
    pub recycle_state: serde_json::Value,
    // 保留协议中的校验算法标识，解释校验值时需一并读取。
    pub checksum_type: serde_json::Value,
    // 块引擎路径对内部校验值按位取反，得到外部 CRC32C 值。
    pub checksum_value: u32,
    // 预留给上次操作的节点编号，当前 copyMeta 未填充它，不能据此定位副本。
    pub last_node_id: u32,
    // 映射引擎元数据中的位置，区别于用户文件内的逻辑偏移。
    pub inner_offset: u64,
    // 服务端将引擎微秒时间转换为 UTC 时间，此处保留序列化表示。
    pub timestamp: serde_json::Value,
    // 当前副本记录的访问次数，尚未与其他副本合并。
    pub access_count: u32,
    // primaryTs 和 secondaryTs 分别记录最近读取和检查的时间，精度为秒，零值展开为纪元起点。
    pub access_timestamp: serde_json::Value,
    // 服务端复制分片校验值及访问记录后，用 release_raw_chunk 归还本次查询持有的引用。
    pub fragment_checksums: Vec<u32>,
}

// 外层成功表示已取得目标信息，还需检查嵌套的块元数据结果。
/// Response from a single storage target for queryChunk.
/// `target` is kept as raw JSON so every field from the server is preserved.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct QueryChunkRsp {
    // 保留目标的完整序列化形态，调用方可从 vChainId 对象取链版本。
    pub target: serde_json::Value,
    // 只有缺字段或 null 才解为 None，点查未命中时仍是 Some，需读取 meta.error，命中则读取 meta.value。
    /// None if the target doesn't have the chunk or returned an error.
    pub meta: Option<serde_json::Value>,
}

// ---------------------------------------------------------------------------
// BatchStat types (MetaSerde method #20) — look up inode by ID
// ---------------------------------------------------------------------------

// 简化的用户身份字段，实际批量查询另行构造含认证令牌的 JSON。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct UserInfo {
    // 发起查询的用户编号，区别于查到的 inode 所有者。
    pub uid: u32,
    // 请求用户的主要组编号。
    pub gid: u32,
    // 此结构存放附加组编号，NodeClient 手工构造请求时使用 groups 键。
    pub gids: Vec<u32>,
}

// 按编号查询属性的简化模型，NodeClient 实际另补客户端标识与布局能力位。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct BatchStatReq {
    // 请求身份放在 user 下，与 HTTP 认证头分开。
    pub user: UserInfo,
    // 保留请求顺序用于匹配响应，实际可读协议由 NodeClient 把编号转成字符串。
    #[serde(rename = "inodeIds")]
    pub inode_ids: Vec<u64>,
}

// 文件布局决定块序号到链槽位的映射，具体链列表或范围仍需从原始布局取出。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct InodeLayout {
    // 用链表编号定位路由中的版本集合。
    pub table_id: u32,
    // ChainRange 必须指定非零表版本，File::getChainId 找不到该版时返回路由未就绪，不回退到最新版。
    // 对显式链列表，表号和版本均为零时 RoutingInfo::getChainId 直接把槽内的值当作链号。
    pub table_version: u32,
    // 每个逻辑块的字节大小，用来将文件内偏移换算为块序号。
    pub chunk_size: u64,
    // 条带宽度以链槽位计，chain_slot 遇到零宽度会返回错误。
    pub stripe_size: u32,
    // 渐进模式先让每个新增槽位分到 Q 块，从块号 Q × stripe_size 起回到槽零并按全宽轮转。
    /// Q: initial chunks per chain (1..254), not bytes; (0,0) is legacy mapping.
    /// Directory templates reserve (255,255) for force-disable; files store resolved values.
    pub stripe_quota_chunks: u8,
    // 累计宽度按倍率增长并截到条带宽度，双零或双 255 从首块全宽轮转，单个零、单个 255 或倍率一均报错。
    /// G: cumulative width multiplier (2..254). Exactly one 255 is invalid.
    pub stripe_growth_factor: u8,
}

// 简化文件属性模型，批量查询保留原始 inode 以兼容不同类型的嵌套布局。
/// Simplified inode representation (file-relevant fields only).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct InodeInfo {
    // 文件系统对象编号，可用于下一次按编号查询。
    pub id: u64,
    // 简化模型中的父目录编号，缺字段补零不能证明父目录身份。
    pub parent: u64,
    // 提供计算槽位所需的条带参数，不含完整链范围描述。
    pub layout: InodeLayout,
    // 保留长度的原始表示，以兼容带版本的长度对象和单个整数。
    pub length: serde_json::Value, // VersionedLength or u64
    // 文件内容最近修改时间，保留服务端的时间编码。
    pub mtime: serde_json::Value,
    // inode 状态最近变更的时间，不用于推断创建时间。
    pub ctime: serde_json::Value,
    // 硬链接数，同一 inode 可能被多个目录项引用。
    pub nlink: u32,
    // 文件所有者编号，实际协议中的权限信息还需查看 ACL。
    pub uid: u32,
    // 文件所属组编号，独立于请求用户的主要组。
    pub gid: u32,
}

// 按输入位置返回可选 inode，当前客户端没有发送条件查询的缓存版本。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct BatchStatRsp {
    // 缺失对象保留空位，加载错误可使整批失败，成功项保留原始类型与布局。
    pub inodes: Vec<Option<serde_json::Value>>,
}

// ---------------------------------------------------------------------------
// RPC Result envelope
// ---------------------------------------------------------------------------

// 结构化 RPC 失败详情，HTTP 层仅返回字符串的错误体不满足此结构。
/// Error detail returned by the server inside `{"error": {...}}`.
#[derive(Debug, Clone, Deserialize)]
pub struct RpcError {
    // 状态码是必填字段，缺失会使整个信封解码失败。
    pub code: u16,
    // 允许服务端仅返回错误码，缺少说明时补空串。
    #[serde(default)]
    pub msg: String,
    // 从可选的 type 读取状态名，两个客户端都只将其作为诊断信息透传。
    /// Human-readable status code name (e.g. "RPC::InvalidMessageType").
    /// Informational only; not used for dispatch.
    #[serde(default, rename = "type")]
    pub error_type: String,
}

// 两类 HTTP 客户端共用的外层结果，按小写键选择成功或错误分支。
/// Generic RPC response envelope that directly mirrors the C++ `Result<T>`
/// serialization format.
///
/// - On success the server returns `{"value": {...}}`.
/// - On error it returns `{"error": {"code": N, "msg": "...", "type": "..."}}`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RpcResult<T> {
    // 成功分支按调用指定的响应类型解码，内部可选值仍由业务方判断。
    Value(T),
    // 错误分支携带业务状态，管理客户端会继续尝试剩余地址。
    Error(RpcError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, Deserialize, PartialEq)]
    struct TestRsp {
        val: String,
    }

    #[test]
    fn kvcache_session_types_round_trip() {
        for (name, node_type) in [
            ("KVCACHE", NodeType::KvCache),
            ("VECACHE", NodeType::VeCache),
        ] {
            let session: ClientSession = serde_json::from_value(serde_json::json!({
                "type": name,
                "configVersion": 42
            }))
            .unwrap();
            assert_eq!(session.node_type, node_type);
            assert_eq!(session.config_version, 42);
            assert_eq!(serde_json::to_value(session).unwrap()["type"], name);
        }
    }

    #[test]
    fn space_info_preserves_disk_media_and_qos_rule_and_accepts_legacy_responses() {
        let rsp: SpaceInfoRsp = serde_json::from_value(serde_json::json!({
            "spaceInfos": [
                {"path": "/hdd", "mediaType": "HDD", "qosRuleIndex": 0},
                {"path": "/ssd", "mediaType": "SSD", "qosRuleIndex": null},
                {"path": "/legacy"},
                {"path": "/new-media", "mediaType": "FUTURE_MEDIA", "qosRuleIndex": 2}
            ]
        }))
        .unwrap();

        assert_eq!(
            rsp.space_infos
                .iter()
                .map(|disk| disk.media_type)
                .collect::<Vec<_>>(),
            [
                DiskMediaType::HDD,
                DiskMediaType::SSD,
                DiskMediaType::Unknown,
                DiskMediaType::Unknown,
            ]
        );
        assert_eq!(
            rsp.space_infos
                .iter()
                .map(|disk| disk.qos_rule_index)
                .collect::<Vec<_>>(),
            [Some(0), None, None, Some(2)]
        );
        let serialized = serde_json::to_value(rsp).unwrap();
        assert_eq!(serialized["spaceInfos"][0]["mediaType"], "HDD");
        assert_eq!(serialized["spaceInfos"][1]["mediaType"], "SSD");
        assert_eq!(serialized["spaceInfos"][2]["mediaType"], "UNKNOWN");
        assert_eq!(serialized["spaceInfos"][0]["qosRuleIndex"], 0);
    }

    #[test]
    fn chunk_engine_usage_without_disk_error_defaults_to_false() {
        let disk: ChunkEngineUsagePerDisk = serde_json::from_value(serde_json::json!({
            "diskIndex": 3,
            "diskPath": "/storage/3",
            "usageBySize": [{"chunkSize": 4096, "allocatedSize": 8192}]
        }))
        .unwrap();

        assert!(!disk.disk_error);
        assert_eq!(disk.disk_index, 3);
        assert_eq!(disk.disk_path, "/storage/3");
        assert_eq!(disk.usage_by_size[0].allocated_size, 8192);
    }

    #[test]
    fn chunk_engine_usage_preserves_disk_errors() {
        let result: RpcResult<ChunkEngineUsageRsp> = serde_json::from_value(serde_json::json!({
            "value": {"disks": [
                {"diskIndex": 0, "diskPath": "/storage/0", "diskError": true},
                {"diskIndex": 1, "diskPath": "/storage/1", "diskError": false}
            ]}
        }))
        .unwrap();
        let RpcResult::Value(rsp) = result else {
            panic!("expected Value");
        };

        assert!(rsp.disks[0].disk_error);
        assert!(!rsp.disks[1].disk_error);
        let serialized = serde_json::to_value(rsp).unwrap();
        assert_eq!(serialized["disks"][0]["diskError"], true);
        assert_eq!(serialized["disks"][1]["diskError"], false);
    }

    #[test]
    fn gc_table_stats_without_state_reuse_age_defaults_to_zero() {
        let stats: GcTableStats = serde_json::from_value(serde_json::json!({
            "table": "legacy",
            "reuseAgeDistribution": {"max": 120.0}
        }))
        .unwrap();

        assert_eq!(stats.reuse_age_distribution.max, 120.0);
        assert_eq!(
            serde_json::to_value(stats.state_reuse_age_distribution).unwrap(),
            serde_json::json!({
                "min": 0.0, "p25": 0.0, "p50": 0.0, "p75": 0.0,
                "p90": 0.0, "p99": 0.0, "max": 0.0
            })
        );
    }

    #[test]
    fn disk_status_preserves_state_reuse_age_distribution() {
        let distribution = serde_json::json!({
            "min": 1.0, "p25": 2.0, "p50": 3.0, "p75": 4.0,
            "p90": 5.0, "p99": 6.0, "max": 7.0
        });
        let result: RpcResult<GetDiskStatusRsp> = serde_json::from_value(serde_json::json!({
            "value": {"disks": [{"chains": [{"tableStats": [{
                "table": "state-table",
                "reuseAgeDistribution": {"max": 120.0},
                "stateReuseAgeDistribution": distribution
            }]}]}]}
        }))
        .unwrap();
        let RpcResult::Value(rsp) = result else {
            panic!("expected Value");
        };

        let stats = &rsp.disks[0].chains[0].table_stats[0];
        assert_eq!(stats.reuse_age_distribution.max, 120.0);
        assert_eq!(stats.state_reuse_age_distribution.max, 7.0);
        let serialized = serde_json::to_value(rsp).unwrap();
        assert_eq!(
            serialized["disks"][0]["chains"][0]["tableStats"][0]["stateReuseAgeDistribution"],
            distribution
        );
    }

    #[test]
    fn gc_table_stats_without_access_count_stats_defaults_to_zero() {
        let stats: GcTableStats = serde_json::from_value(serde_json::json!({
            "table": "legacy",
            "reuseAgeDistribution": {"max": 120.0}
        }))
        .unwrap();

        assert_eq!(stats.access_count_distribution.max, 0.0);
        assert_eq!(stats.zero_access_count_ratio, 0.0);
        assert_eq!(stats.access_count_samples, 0);
    }

    #[test]
    fn disk_status_preserves_access_count_stats() {
        let distribution = serde_json::json!({
            "min": 0.0, "p25": 0.0, "p50": 1.0, "p75": 2.0,
            "p90": 3.0, "p99": 4.0, "max": 5.0
        });
        let result: RpcResult<GetDiskStatusRsp> = serde_json::from_value(serde_json::json!({
            "value": {"disks": [{"chains": [{"tableStats": [{
                "table": "table",
                "accessCountDistribution": distribution,
                "zeroAccessCountRatio": 0.25,
                "accessCountSamples": 7,
                "hotspots": [{
                    "root": "root",
                    "zeroAccessCountRatio": 0.5
                }]
            }]}]}]}
        }))
        .unwrap();
        let RpcResult::Value(rsp) = result else {
            panic!("expected Value");
        };

        let stats = &rsp.disks[0].chains[0].table_stats[0];
        assert_eq!(stats.access_count_distribution.max, 5.0);
        assert_eq!(stats.zero_access_count_ratio, 0.25);
        assert_eq!(stats.access_count_samples, 7);
        assert_eq!(stats.hotspots[0].zero_access_count_ratio, 0.5);
        let serialized = serde_json::to_value(rsp).unwrap();
        let table = &serialized["disks"][0]["chains"][0]["tableStats"][0];
        assert_eq!(table["accessCountDistribution"], distribution);
        assert_eq!(table["zeroAccessCountRatio"], serde_json::json!(0.25));
        assert_eq!(table["accessCountSamples"], serde_json::json!(7));
        assert_eq!(
            table["hotspots"][0]["zeroAccessCountRatio"],
            serde_json::json!(0.5)
        );
    }

    #[test]
    fn rpc_result_value() {
        let json = r#"{"value":{"val":"hello"}}"#;
        let result: RpcResult<TestRsp> = serde_json::from_str(json).unwrap();
        match result {
            RpcResult::Value(rsp) => assert_eq!(rsp.val, "hello"),
            RpcResult::Error(_) => panic!("expected Value"),
        }
    }

    #[test]
    fn rpc_result_error() {
        let json = r#"{"error":{"code":2000,"msg":"failed","type":"RPC::InvalidMessageType"}}"#;
        let result: RpcResult<TestRsp> = serde_json::from_str(json).unwrap();
        match result {
            RpcResult::Value(_) => panic!("expected Error"),
            RpcResult::Error(err) => {
                assert_eq!(err.code, 2000);
                assert_eq!(err.msg, "failed");
                assert_eq!(err.error_type, "RPC::InvalidMessageType");
            }
        }
    }

    #[test]
    fn rpc_result_error_no_type() {
        // The "type" field is optional (serde(default)).
        let json = r#"{"error":{"code":1,"msg":"oops"}}"#;
        let result: RpcResult<TestRsp> = serde_json::from_str(json).unwrap();
        match result {
            RpcResult::Value(_) => panic!("expected Error"),
            RpcResult::Error(err) => {
                assert_eq!(err.code, 1);
                assert_eq!(err.msg, "oops");
                assert_eq!(err.error_type, "");
            }
        }
    }

    #[test]
    fn rpc_result_error_empty_msg() {
        let json = r#"{"error":{"code":42}}"#;
        let result: RpcResult<TestRsp> = serde_json::from_str(json).unwrap();
        match result {
            RpcResult::Value(_) => panic!("expected Error"),
            RpcResult::Error(err) => {
                assert_eq!(err.code, 42);
                assert_eq!(err.msg, "");
                assert_eq!(err.error_type, "");
            }
        }
    }
}
