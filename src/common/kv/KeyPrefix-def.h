// 此清单供 KeyPrefix.h 重复包含，未指定展开方式时让各项展开为空。
#ifndef DEFINE_PREFIX
#define DEFINE_PREFIX(...)
#endif

// clang-format off
// Inode 按编号定位，跟踪事务要求该键具有点依赖。
DEFINE_PREFIX(Inode,            "INOD")
// 目录项写入既要登记完整键的点依赖，也要登记前十二字节的父目录前缀依赖。
DEFINE_PREFIX(Dentry,           "DENT")
// Distributor 在前缀后拼接连字符和节点编号，按此前缀加载服务节点集合。
DEFINE_PREFIX(MetaDistributor,  "META")
// UserStore 在前缀后序列化用户编号，枚举用户时共用这一范围。
DEFINE_PREFIX(User,             "USER")
// 管理服务按节点编号存取持久化节点信息。
DEFINE_PREFIX(NodeTable,        "NODE")
// Single is used for some single keys (not tables)
// 管理租约和路由版本等独立记录靠后缀名称区分。
DEFINE_PREFIX(Single,           "SING")
// 链表编号后还带版本号，同一张链表可保存多个版本。
DEFINE_PREFIX(ChainTable,       "CHIT")
// 单条链的记录以链编号区分，与带版本的链表分开扫描。
DEFINE_PREFIX(ChainInfo,        "CHIF")
// 文件会话按 inode 编号聚集，再用会话标识区分打开记录。
DEFINE_PREFIX(InodeSession,     "INOS")
// 按客户端组织会话的旧键族仍保留编码，当前文件会话走 INOS。
DEFINE_PREFIX(ClientSession,    "CLIS") // deperated
// 幂等键依次拼接请求 UUID 和客户端 UUID，重发须沿用两者才能查回尚未清理的结果。
DEFINE_PREFIX(MetaIdempotent,   "IDEM")
// 通用标签在此前缀后拼接标识，管理服务也可按前缀整体列举。
DEFINE_PREFIX(UniversalTags,    "UTGS")
// 配置按节点类型分组，组内反向编码版本号使新版排在前面。
DEFINE_PREFIX(Config,           "CONF")
// 目标编号按八字节大端序追加，按键续扫时编号也递增。
DEFINE_PREFIX(TargetInfo,       "TGIF")
// 管理服务按映射编号区分各条 CR 与 EC 映射记录。
DEFINE_PREFIX(CrEcMappingInfo,  "CEMI")
// 清单为 KV 表分配的编码与管理服务的链表编码分离。
DEFINE_PREFIX(KvTable,          "KVTB")
// KV 命名空间使用独立前缀，按键族比较时与表记录区分。
DEFINE_PREFIX(KvNamespace,      "KVNS")
// KV 工作组的编码也参与枚举反查时的重复值检查。
DEFINE_PREFIX(KvWorkerGroup,    "KVWG")
// 缓存目录控制键追加一字节分片号，控制视图据此区分分片。
DEFINE_PREFIX(MetaCacheControl, "RDCC")
// 缓存提交屏障键追加四字节大端令牌，写冲突范围只需覆盖这个八字节键。
DEFINE_PREFIX(MetaCacheFence,   "RDCF")
// 持久化回收队列再按节点、队列类型和分片划分连续键区间。
DEFINE_PREFIX(GcQueue,          "GCQU")
// clang-format on

// 撤销本轮展开规则，下一次包含可改用另一种宏定义。
#undef DEFINE_PREFIX
