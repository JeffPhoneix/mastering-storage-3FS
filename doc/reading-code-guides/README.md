# 3FS 源码导读

**[在线查看交互式架构图集](https://jeffphoneix.github.io/mastering-storage-3FS/)**　16 章 · 54 张图　｜　[下载离线版 HTML](https://github.com/JeffPhoneix/mastering-storage-3FS/raw/refs/heads/reading-code-branch-vnext/doc/reading-code-guides/3fs-atlas.html)

打开图集，切换章节即可对照系统定位图与局部详图。点击组件名查看内部层次，在「沿箭头查源码」中选择一条路径，查看触发条件和两端源码。

**[先读架构与组件分层](architecture.md)**　·　[按 C++ 类型找持有关系](classes.md)　·　[按判断找源码](architecture.md#questions)

用户写入 12 KiB。第一块只剩 4 KiB，第二块接住另外 8 KiB。如果第二条链的回包丢了，第一条链已经写进去的内容怎么办？从 [06 跨块寻址](06-layout.md) 开始，沿缓冲区、块标识和确认信号找到答案。

[![3FS 系统分层与交互](images/architecture.svg)](images/architecture.svg)

[沿图中箭头查发起方、接收方和生效条件](architecture.md#arrows)

## 按组件查实现

| 职责区域 | 按角色进入独立详图 |
|---|---|
| 控制面与元数据 | [校验目录](architecture.md#role-d)　·　[Meta](architecture.md#role-m)　·　[FDB 接口](architecture.md#role-k)　·　[Mgmtd](architecture.md#role-g) |
| 数据面 | [FUSE](architecture.md#role-f)　·　[客户端库](architecture.md#role-c)　·　[Storage](architecture.md#role-s)　·　[块引擎](architecture.md#role-e) |
| 后台任务与共用设施 | [Migration](architecture.md#role-t)　·　[EC Worker](architecture.md#role-w)　·　[GC Worker](architecture.md#role-j)　·　[RPC 与 RDMA](architecture.md#role-n) |

[![3FS 各组件内部分层总览](images/layers.svg)](images/layers.svg)

静态走读基线为 [d547caaa78](https://github.com/JeffPhoneix/mastering-storage-3FS/tree/d547caaa7873483688aff59253b2ed2630b49432)。源码链接指向本阅读分支，点击图片可放大。

## 选择一条路线

- **第一次读存储数据面**　[06 跨块寻址](06-layout.md) → [07 链式复制](07-replication.md) → [08 块引擎](08-engine.md) → [09 读取与空洞](09-read.md)。写完再读回同一段，记录数据位置、候选版本和有效长度。
- **排查换链期间的异常**　[01 启动与注册](01-boot.md) → [02 路由与心跳](02-routing.md) → [12 重同步](12-recovery.md) → [07 链式复制](07-replication.md)。分别记录本地状态、公开状态、路由快照和请求里的链版本。
- **理解命名空间与一致性**　[03 打开文件](03-namespace.md) → [04 事务重试](04-transactions.md) → [05 缓存一致性](05-cache.md) → [13 删除与迁移](13-reclaim.md)。从一次打开走到结果丢失、缓存验证和删除。
- **寻找排队和资源占用**　[11 共享内存](11-usrbio.md) → [10 网络完成](10-network.md) → [16 并发控制](16-runtime.md)。区分应用完成项、网络响应及网卡工作完成。
- **跟踪对象与分片**　[15 对象与键](15-blob.md) → [14 纠删编码](14-ec.md)。先辨别目录、键值与缓存入口，再看分片生成、发布和修复。

## 先在纸上写下这五个数

| 量 | 本书算例 | 沿途要核对的条件 |
|---|---:|---|
| 文件偏移 | 1,044,480 B | 文件已存在且足够长，普通文件，按主布局访问 |
| 请求长度 | 12,288 B | 用户区间左闭右开，右端 1,056,768 |
| 块长 | 1,048,576 B | 普通条带宽度为 2，不使用渐进式条带 |
| 首段长度 | 4,096 B | 块 0 的末尾，条带槽 0，假定链 11 |
| 次段长度 | 8,192 B | 块 1 的开头，条带槽 1，假定链 17 |

取普通 FUSE 直写分支，关闭客户端写缓冲，子操作长度上限至少为 8 KiB，链表索引 1、2 映射到上述两条链。取链 11 的 A、B、C 三个服务副本做推演。数字用于演算，不代表实际集群配置。对象编码、共享环、不同传输和缓存策略在相关章节重新声明前提。

## 根据现象回到源码

假设链 11 已确认，链 17 的回复丢失。先在客户端区分已确认、结果未知和没有发出三类操作，再沿同一通道和块版本查服务端。链 11 的结果不会因为另一条链超时就自动撤销。要确定应用看到了什么，还得回到 FUSE 的结果归并和短写分支。

| 遇到的现象 | 先记录什么 | 按顺序核对 |
|---|---|---|
| 三个目标都在线，却只有一个开始追赶 | 旧公开状态、离线版本、可用同步位置 | [01 启动与注册](01-boot.md) → [02 路由与心跳](02-routing.md) → [12 重同步](12-recovery.md) |
| 打开时看到 false，随后却能查到会话 | 会话键、独占写凭证、事务结果 | [03 打开文件](03-namespace.md) → [04 事务重试](04-transactions.md) |
| 数据库版本为 83，缓存却要求 84 | 同桶写者数量、内部上界、公开值 | [05 缓存一致性](05-cache.md) |
| 一个批次里既有超时，又有未发送项 | 每项偏移、发送顺序、通道序号和代次 | [06 跨块寻址](06-layout.md) → [07 链式复制](07-replication.md) → [10 网络完成](10-network.md) |
| 写失败后重新读取，部分内容已改变 | 已提交的块、有效前缀、空洞和文件长度 | [08 块引擎](08-engine.md) → [09 读取与空洞](09-read.md) |
| 已领取整批，却只取到两项结果 | 完成队列容量、逐项发布点、调用者缓冲大小 | [11 共享内存](11-usrbio.md) |
| 文件名已消失，回收任务又出现 | 收尾事务、原批次、失败子集 | [13 删除与迁移](13-reclaim.md) |
| 写完分片却没换布局，或同名对象仍读到旧数据 | 原链标签、当前代次、读版本和完整长度 | [14 纠删编码](14-ec.md) → [15 对象与键](15-blob.md) |
| 等待被取消，盘上的额度由谁归还 | 等待链、授予标记、局部许可和最终返回值 | [16 并发控制](16-runtime.md) |

## 顺序阅读

| 章节 | 要回答的问题 | 核心观察点 | 模块数 |
|---|---|---|---:|
| [01 启动与注册](01-boot.md) | 启动时，哪些条件决定一个服务可以接收请求？ | 启动依赖与关闭次序 | 15 |
| [02 路由与心跳](02-routing.md) | 一条链的路由如何传到客户端？ | 谁能改变副本链 | 19 |
| [03 打开文件](03-namespace.md) | 打开一个文件时，路径怎样变成可写的 inode？ | 名字、inode 与租约 | 14 |
| [04 事务重试](04-transactions.md) | 一次元数据请求为什么可以重试？ | 丢包与提交结果未知 | 9 |
| [05 缓存一致性](05-cache.md) | 怎样判断缓存里的元数据还能用？ | 缓存命中的证据 | 9 |
| [06 跨块寻址](06-layout.md) | 一笔跨块写入会拆成几个操作？ | 文件区间到两个块 | 12 |
| [07 链式复制](07-replication.md) | 副本写到哪里，客户端才能收到成功？ | 去重与逐跳确认 | 5 |
| [08 块引擎](08-engine.md) | Rust 块引擎如何让新旧版本共存？ | 暂存、发布和重开 | 17 |
| [09 读取与空洞](09-read.md) | 一次读请求何时可以交还缓冲区？ | 短读、空洞与归并 | 4 |
| [10 网络完成](10-network.md) | RPC 返回与 RDMA 完成有什么区别？ | 超时和缓冲区归属 | 19 |
| [11 共享内存](11-usrbio.md) | 共享内存队列如何绕过常规读写路径？ | 提交、领取与归还 | 10 |
| [12 重同步](12-recovery.md) | 掉线副本如何重新进入服务链？ | 副本追平与重新服务 | 3 |
| [13 删除与迁移](13-reclaim.md) | 删除、目录回收与迁移何时真正结束？ | 名字、旧布局与空间 | 10 |
| [14 纠删编码](14-ec.md) | 完整副本如何转换成纠删分片？ | 对象转换和重建 | 18 |
| [15 对象与键](15-blob.md) | 对象目录、BlobKV 和 KVCache 如何找到数据？ | 三种对象寻址方式 | 25 |
| [16 并发控制](16-runtime.md) | 协程、锁与限流如何约束在途请求？ | 入队、许可和带宽 | 12 |

## 怎样核对源码

点击粗体源码标题可定位到摘录在源文件中的起始行，摘录保留连续代码和其间的中文注释。建议在阅读分支用 VS Code 预览。网页或其他预览器对相对路径的行号片段支持可能不同。共享定位索引见 [source_refs.json](source_refs.json)。

**证据边界**　时序图展示可由源码推出的一条具体路径。没有运行服务、测量时延或验证部署参数。外部 KV 的持久性、设备掉电行为、实际选中的后端和故障发生次序需要结合环境判断。某项返回成功的含义以消费该结果的代码为准。

## 201 个子模块的源码入口

从基线的 2,767 个跟踪项中选出 1,056 个核心生产文件。排除前端和 Web 专用接口、测试、基准、示例、部署运维、构建、第三方和独立诊断展示等 1,711 项。混合文件跳过测试段。下表将每个模块列在一个主章节下，跨章复用的实现可在正文继续追踪。文件数按唯一归属统计。源码入口是代表性定位，章节组织依据是真实调用顺序。

### [01 启动与注册](01-boot.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 008 | storage/service · 存储服务装配 | 9 | [Components.cc](../../src/storage/service/Components.cc#L147) |
| 047 | fuse · 配置与能力 | 12 | [UserConfig.cc](../../src/fuse/UserConfig.cc#L83) |
| 050 | fuse · 挂载与主循环 | 7 | [FuseMainLoop.cc](../../src/fuse/FuseMainLoop.cc#L14) |
| 067 | meta/service · 服务接入 | 4 | [MetaServer.cc](../../src/meta/service/MetaServer.cc#L107) |
| 090 | fbs/core/user | 2 | [User.cc](../../src/fbs/core/user/User.cc#L153) |
| 143 | common/utils · 配置装载 | 5 | [ConfigBase.cc](../../src/common/utils/ConfigBase.cc#L109) |
| 152 | common/app · 应用生命周期 | 9 | [OnePhaseApplication.h](../../src/common/app/OnePhaseApplication.h#L102) |
| 171 | common/app · 动态配置与标识 | 8 | [ConfigManager.cc](../../src/common/app/ConfigManager.cc#L31) |
| 179 | core/user | 5 | [UserStore.cc](../../src/core/user/UserStore.cc#L155) |
| 185 | core/app | 14 | [MgmtdClientFetcher.cc](../../src/core/app/MgmtdClientFetcher.cc#L61) |
| 186 | core/service | 10 | [ConfigAdminAuth.cc](../../src/core/service/ConfigAdminAuth.cc#L10) |
| 193 | core/user_token | 2 | [UserToken.cc](../../src/core/user_token/UserToken.cc#L77) |
| 194 | core/new_service | 2 | [NewCoreService.cc](../../src/core/new_service/NewCoreService.cc#L100) |
| 198 | core/service/ops | 7 | [RenderConfigOperation.h](../../src/core/service/ops/RenderConfigOperation.h#L22) |
| 199 | core/utils | 2 | [ServiceOperation.h](../../src/core/utils/ServiceOperation.h#L154) |

### [02 路由与心跳](02-routing.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 006 | storage/service · 目标路由快照 | 2 | [TargetMap.cc](../../src/storage/service/TargetMap.cc#L410) |
| 072 | mgmtd/background · 租约心跳与路由 | 12 | [MgmtdLeaseExtender.cc](../../src/mgmtd/background/MgmtdLeaseExtender.cc#L205) |
| 073 | mgmtd/service · 路由与链变更 | 9 | [RoutingInfoRelay.cc](../../src/mgmtd/service/RoutingInfoRelay.cc#L107) |
| 074 | mgmtd/service · 集群内存状态 | 12 | [MgmtdData.cc](../../src/mgmtd/service/MgmtdData.cc#L127) |
| 075 | mgmtd/ops · 心跳和成员 | 16 | [HeartbeatOperation.cc](../../src/mgmtd/ops/HeartbeatOperation.cc#L234) |
| 076 | mgmtd/ops · 链配置和轮换 | 14 | [UpdateChainOperation.cc](../../src/mgmtd/ops/UpdateChainOperation.cc#L10) |
| 077 | mgmtd/store | 2 | [MgmtdStore.cc](../../src/mgmtd/store/MgmtdStore.cc#L369) |
| 078 | mgmtd/ops · 路由配置与权限 | 19 | [SetConfigOperation.cc](../../src/mgmtd/ops/SetConfigOperation.cc#L7) |
| 079 | mgmtd/background · 链状态推进 | 8 | [MgmtdTargetInfoPersister.cc](../../src/mgmtd/background/MgmtdTargetInfoPersister.cc#L23) |
| 080 | mgmtd/ops · 目标与映射 | 10 | [UpdateCrEcMappingOperation.cc](../../src/mgmtd/ops/UpdateCrEcMappingOperation.cc#L9) |
| 081 | mgmtd | 7 | [MgmtdServer.cc](../../src/mgmtd/MgmtdServer.cc#L59) |
| 082 | mgmtd/service · 管理服务与操作 | 4 | [MgmtdService.h](../../src/mgmtd/service/MgmtdService.h#L35) |
| 087 | fbs/mgmtd · 会话与节点类型 | 13 | [ClientSession.h](../../src/fbs/mgmtd/ClientSession.h#L16) |
| 088 | fbs/mgmtd · 服务消息和接口 | 4 | [Rpc.h](../../src/fbs/mgmtd/Rpc.h#L420) |
| 089 | fbs/mgmtd · 链与路由结构 | 12 | [RoutingInfo.cc](../../src/fbs/mgmtd/RoutingInfo.cc#L34) |
| 133 | client/mgmtd · 管理客户端主循环 | 2 | [MgmtdClient.cc](../../src/client/mgmtd/MgmtdClient.cc#L376) |
| 187 | client/mgmtd · 分角色管理接口 | 6 | [MgmtdClientForAdmin.h](../../src/client/mgmtd/MgmtdClientForAdmin.h#L8) |
| 189 | client/mgmtd · 路由缓存与冷却 | 6 | [RoutingInfo.h](../../src/client/mgmtd/RoutingInfo.h#L55) |
| 200 | stubs/mgmtd | 3 | [MgmtdServiceStub.cc](../../src/stubs/mgmtd/MgmtdServiceStub.cc#L62) |

### [03 打开文件](03-namespace.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 051 | fuse · 文件会话与并发 | 7 | [ReadSessionRegistry.h](../../src/fuse/ReadSessionRegistry.h#L21) |
| 055 | meta/components · 分配器 | 5 | [BalancedChainAllocator.cc](../../src/meta/components/BalancedChainAllocator.cc#L693) |
| 057 | meta/store/ops · 打开与属性 | 5 | [Open.cc](../../src/meta/store/ops/Open.cc#L53) |
| 060 | meta/store · 路径解析和目录 | 4 | [DirEntry.cc](../../src/meta/store/DirEntry.cc#L397) |
| 064 | meta/store · 文件与会话 | 4 | [Inode.cc](../../src/meta/store/Inode.cc#L221) |
| 066 | meta/base | 3 | [RootAccess.h](../../src/meta/base/RootAccess.h#L27) |
| 068 | meta/store/ops · 目录创建和链接 | 5 | [Mkdirs.cc](../../src/meta/store/ops/Mkdirs.cc#L32) |
| 070 | meta/store/ops · 目录查询和清理 | 4 | [List.cc](../../src/meta/store/ops/List.cc#L54) |
| 084 | fbs/meta · 通用类型和缓存 | 5 | [Utils.h](../../src/fbs/meta/Utils.h#L107) |
| 085 | fbs/meta · 元数据编码 | 4 | [Schema.cc](../../src/fbs/meta/Schema.cc#L86) |
| 086 | fbs/meta · 元数据服务协议 | 1 | [Service.h](../../src/fbs/meta/Service.h#L1828) |
| 128 | client/meta · 元数据请求实现 | 2 | [MetaClientImpl.cc](../../src/client/meta/MetaClientImpl.cc#L670) |
| 164 | client/meta · 路由和目录遍历 | 5 | [RecursiveDirectoryIterator.cc](../../src/client/meta/RecursiveDirectoryIterator.cc#L59) |
| 195 | stubs/MetaService | 3 | [MetaServiceStub.h](../../src/stubs/MetaService/MetaServiceStub.h#L11) |

### [04 事务重试](04-transactions.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 054 | meta/store/ops · 批量请求 | 2 | [BatchOperation.cc](../../src/meta/store/ops/BatchOperation.cc#L530) |
| 056 | meta/components · 文件操作与分发 | 7 | [Distributor.cc](../../src/meta/components/Distributor.cc#L316) |
| 061 | meta/service · 操作分派 | 4 | [MetaOperator.cc](../../src/meta/service/MetaOperator.cc#L363) |
| 063 | meta/store · 操作和事务 | 6 | [Operation.h](../../src/meta/store/Operation.h#L229) |
| 069 | meta/event | 2 | [Event.cc](../../src/meta/event/Event.cc#L52) |
| 098 | fdb · 引擎初始化与切换 | 9 | [FDBContext.cc](../../src/fdb/FDBContext.cc#L104) |
| 099 | fdb · 事务和重试 | 3 | [FDBRetryStrategy.h](../../src/fdb/FDBRetryStrategy.h#L24) |
| 173 | common/kv/mem | 3 | [MemTransaction.h](../../src/common/kv/mem/MemTransaction.h#L455) |
| 177 | common/kv | 7 | [WithTransaction.h](../../src/common/kv/WithTransaction.h#L119) |

### [05 缓存一致性](05-cache.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 053 | meta/components · 缓存查找 | 6 | [MetaCache.cc](../../src/meta/components/MetaCache.cc#L1171) |
| 059 | meta/components · 会话管理 | 7 | [AtimeTracker.cc](../../src/meta/components/AtimeTracker.cc#L351) |
| 092 | fbs/meta/eviction | 2 | [S3FifoQueue.h](../../src/fbs/meta/eviction/S3FifoQueue.h#L124) |
| 114 | meta_cache_directory/server · 分片服务与健康 | 10 | [MetaCacheDirectoryServer.cc](../../src/meta_cache_directory/server/MetaCacheDirectoryServer.cc#L25) |
| 115 | meta_cache_directory/client · 读会话和事务 | 9 | [Writer.cc](../../src/meta_cache_directory/client/Writer.cc#L200) |
| 116 | meta_cache_directory/common | 5 | [ControlStore.cc](../../src/meta_cache_directory/common/ControlStore.cc#L433) |
| 117 | meta_cache_directory/client · 目录控制 | 6 | [Directory.cc](../../src/meta_cache_directory/client/Directory.cc#L435) |
| 118 | meta_cache_directory/server · 读会话持久化 | 4 | [ReadSessionStore.cc](../../src/meta_cache_directory/server/ReadSessionStore.cc#L111) |
| 190 | client/meta · 查询缓存与合并 | 4 | [StatCoalescer.cc](../../src/client/meta/StatCoalescer.cc#L80) |

### [06 跨块寻址](06-layout.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 028 | client/storage · 批量读写与路由重试 | 1 | [StorageClientImpl.cc](../../src/client/storage/StorageClientImpl.cc#L235) |
| 032 | client/storage · 副本选择与更新通道 | 7 | [StorageClientTxn.cc](../../src/client/storage/StorageClientTxn.cc#L679) |
| 033 | client/storage · 存储客户端入口 | 2 | [StorageClient.h](../../src/client/storage/StorageClient.h#L1136) |
| 036 | client/storage · 请求与执行状态声明 | 1 | [StorageClientImpl.h](../../src/client/storage/StorageClientImpl.h#L1341) |
| 038 | client/storage · 请求投递和批次状态 | 6 | [StorageMessenger.cc](../../src/client/storage/StorageMessenger.cc#L26) |
| 040 | fuse · 异步文件操作 | 2 | [AsyncFuse.cc](../../src/fuse/AsyncFuse.cc#L3530) |
| 042 | fuse · 客户端装配 | 2 | [FuseClients.cc](../../src/fuse/FuseClients.cc#L83) |
| 048 | fuse · 向量读写与直读 | 5 | [PioV.cc](../../src/fuse/PioV.cc#L230) |
| 083 | fbs/storage · 数据块与操作类型 | 2 | [Common.cc](../../src/fbs/storage/Common.cc#L380) |
| 097 | client/fs | 4 | [Client.cc](../../src/client/fs/Client.cc#L566) |
| 156 | client/hf3fs-client/src · 客户端和数据类型 | 3 | [client.rs](../../src/client/hf3fs-client/src/client.rs#L125) |
| 183 | client/hf3fs-client/src · 布局和存储 | 3 | [storage.rs](../../src/client/hf3fs-client/src/storage.rs#L264) |

### [07 链式复制](07-replication.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 001 | storage/service · 存储请求执行 | 2 | [StorageOperator.cc](../../src/storage/service/StorageOperator.cc#L1837) |
| 010 | storage/service · 用户限流与调度 | 4 | [UserQosFairQueue.cc](../../src/storage/service/UserQosFairQueue.cc#L469) |
| 013 | storage/service · 写入转发与远程读取 | 6 | [ReliableForwarding.cc](../../src/storage/service/ReliableForwarding.cc#L352) |
| 024 | storage/update | 3 | [UpdateWorker.cc](../../src/storage/update/UpdateWorker.cc#L73) |
| 093 | fbs/storage · 存储服务协议 | 2 | [Service.h](../../src/fbs/storage/Service.h#L38) |

### [08 块引擎](08-engine.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 002 | storage/chunk_engine/src | 2 | [cxx.rs](../../src/storage/chunk_engine/src/cxx.rs#L1815) |
| 003 | storage/chunk_engine/src/core · 块生命周期与持久化 | 1 | [engine.rs](../../src/storage/chunk_engine/src/core/engine.rs#L862) |
| 004 | storage/chunk_engine/src/meta · 元数据读写 | 1 | [meta_store.rs](../../src/storage/chunk_engine/src/meta/meta_store.rs#L438) |
| 005 | storage/chunk_engine/src/alloc · 块分配与更新 | 3 | [chunk.rs](../../src/storage/chunk_engine/src/alloc/chunk.rs#L618) |
| 007 | storage/store · 存储目标与物理布局 | 5 | [StorageTargets.cc](../../src/storage/store/StorageTargets.cc#L27) |
| 009 | storage/store · 块引擎桥接 | 3 | [ChunkEngine.cc](../../src/storage/store/ChunkEngine.cc#L598) |
| 015 | storage/chunk_engine/src/utils · 内存与分片工具 | 9 | [worker.rs](../../src/storage/chunk_engine/src/utils/worker.rs#L75) |
| 018 | storage/chunk_engine/src/types · 元数据与校验 | 7 | [chunk_meta.rs](../../src/storage/chunk_engine/src/types/chunk_meta.rs#L158) |
| 019 | storage/chunk_engine/src/alloc · 槽位分配器 | 2 | [allocators.rs](../../src/storage/chunk_engine/src/alloc/allocators.rs#L24) |
| 020 | storage/chunk_engine/src/meta · 批次落库 | 3 | [rocksdb.rs](../../src/storage/chunk_engine/src/meta/rocksdb.rs#L227) |
| 021 | storage/chunk_engine/src/types · 位置与同步类型 | 6 | [merge_state.rs](../../src/storage/chunk_engine/src/types/merge_state.rs#L78) |
| 022 | storage/chunk_engine/src/file | 4 | [cluster.rs](../../src/storage/chunk_engine/src/file/cluster.rs#L216) |
| 023 | storage/chunk_engine/src/meta · 键布局与合并 | 2 | [meta_key.rs](../../src/storage/chunk_engine/src/meta/meta_key.rs#L8) |
| 025 | storage/chunk_engine/src/core · 后台回填与写入 | 3 | [backfill.rs](../../src/storage/chunk_engine/src/core/backfill.rs#L127) |
| 026 | storage/chunk_engine/src/alloc · 组分配与计数 | 3 | [group_allocator.rs](../../src/storage/chunk_engine/src/alloc/group_allocator.rs#L47) |
| 027 | storage/chunk_engine/src/utils · 校验码 | 2 | [crc32c.rs](../../src/storage/chunk_engine/src/utils/crc32c.rs#L30) |
| 160 | kv | 9 | [RocksDBStore.cc](../../src/kv/RocksDBStore.cc#L240) |

### [09 读取与空洞](09-read.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 011 | storage/aio | 6 | [BatchReadJob.cc](../../src/storage/aio/BatchReadJob.cc#L345) |
| 017 | storage/service · 数据缓存与缓冲 | 4 | [BufferPool.cc](../../src/storage/service/BufferPool.cc#L241) |
| 034 | client/storage/blob · 数据缓冲区 | 2 | [DmaPoolAllocator.cc](../../src/client/storage/blob/DmaPoolAllocator.cc#L386) |
| 046 | fuse · 内核通知与请求观测 | 15 | [FuseOps.cc](../../src/fuse/FuseOps.cc#L614) |

### [10 网络完成](10-network.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 094 | fbs/macros | 6 | [Stub.h](../../src/fbs/macros/Stub.h#L38) |
| 100 | common/net/ib · 套接字收发 | 2 | [IBSocket.cc](../../src/common/net/ib/IBSocket.cc#L1014) |
| 101 | common/net · 远程拉取与带宽 | 9 | [RDMAPull.cc](../../src/common/net/RDMAPull.cc#L357) |
| 102 | common/net · 连接池 | 2 | [TransportPool.cc](../../src/common/net/TransportPool.cc#L1636) |
| 103 | common/net · 收发和等待 | 9 | [Transport.cc](../../src/common/net/Transport.cc#L477) |
| 104 | common/net/ib · 设备与内存注册 | 2 | [IBDevice.cc](../../src/common/net/ib/IBDevice.cc#L559) |
| 105 | common/net · 服务端分发 | 10 | [Processor.h](../../src/common/net/Processor.h#L355) |
| 106 | common/net/ib · 连接握手 | 3 | [IBConnect.cc](../../src/common/net/ib/IBConnect.cc#L1085) |
| 107 | common/net · 事件循环与监听 | 8 | [EventLoop.cc](../../src/common/net/EventLoop.cc#L210) |
| 108 | common/net · 连接与探测 | 7 | [AccessControlList.cc](../../src/common/net/AccessControlList.cc#L269) |
| 109 | common/net/ib · 注册内存池 | 2 | [RDMABuf.cc](../../src/common/net/ib/RDMABuf.cc#L260) |
| 110 | common/net/ib · 寻址和完成队列 | 6 | [GidQuery.cc](../../src/common/net/ib/GidQuery.cc#L112) |
| 111 | common/net/tcp | 2 | [TcpSocket.cc](../../src/common/net/tcp/TcpSocket.cc#L299) |
| 112 | common/net/http | 2 | [HttpParser.cc](../../src/common/net/http/HttpParser.cc#L189) |
| 113 | common/net/sync | 3 | [ConnectionPool.cc](../../src/common/net/sync/ConnectionPool.cc#L9) |
| 136 | common/serde · 消息与服务分发 | 12 | [ClientContext.h](../../src/common/serde/ClientContext.h#L56) |
| 141 | common/serde · 结构编解码 | 5 | [Serde.h](../../src/common/serde/Serde.h#L746) |
| 197 | stubs/common | 4 | [StubFactory.h](../../src/stubs/common/StubFactory.h#L48) |
| 201 | stubs/core | 4 | [CoreClient.h](../../src/client/core/CoreClient.h#L8) |

### [11 共享内存](11-usrbio.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 041 | fuse/virt · 控制节点与虚拟树 | 16 | [IovsNode.cc](../../src/fuse/virt/IovsNode.cc#L181) |
| 043 | fuse · 共享内存队列 | 6 | [IoRing.cc](../../src/fuse/IoRing.cc#L19) |
| 044 | fuse/virt · 对象虚拟目录 | 12 | [BlobFileNode.cc](../../src/fuse/virt/BlobFileNode.cc#L223) |
| 045 | fuse · 对象直通 | 5 | [BlobUsrbioRecord.h](../../src/fuse/BlobUsrbioRecord.h#L40) |
| 049 | fuse · 用户缓冲区 | 4 | [IovTable.cc](../../src/fuse/IovTable.cc#L210) |
| 135 | lib/api · 共享内存接口 | 2 | [FuseIo.cc](../../src/lib/api/FuseIo.cc#L509) |
| 161 | lib/api · 高层接口 | 5 | [HighLevelFuseIo.cc](../../src/lib/api/HighLevelFuseIo.cc#L229) |
| 175 | lib/py | 2 | [fuse_io_binding.cc](../../src/lib/py/fuse_io_binding.cc#L66) |
| 188 | lib/common | 2 | [Shm.cc](../../src/lib/common/Shm.cc#L167) |
| 192 | hf3fs_fuse | 3 | [io.py](../../hf3fs_fuse/io.py#L172) |

### [12 重同步](12-recovery.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 012 | storage/sync · 增量同步 | 2 | [ResyncWorker.cc](../../src/storage/sync/ResyncWorker.cc#L755) |
| 014 | storage/worker | 6 | [CheckWorker.cc](../../src/storage/worker/CheckWorker.cc#L170) |
| 016 | storage/sync · 副本校验 | 2 | [VerifyWorker.cc](../../src/storage/sync/VerifyWorker.cc#L282) |

### [13 删除与迁移](13-reclaim.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 052 | meta/components · 回收队列 | 4 | [GcQueues.cc](../../src/meta/components/GcQueues.cc#L965) |
| 058 | meta/components · 目录回收 | 2 | [GcDirectoryTask.cc](../../src/meta/components/GcDirectoryTask.cc#L1286) |
| 062 | meta/components · 回收调度 | 3 | [GcManager.cc](../../src/meta/components/GcManager.cc#L239) |
| 065 | meta/store/ops · 重命名与删除 | 2 | [Rename.cc](../../src/meta/store/ops/Rename.cc#L342) |
| 071 | meta/store/ops · 迁移 | 3 | [StartMigration.cc](../../src/meta/store/ops/StartMigration.cc#L25) |
| 095 | fbs/migration | 1 | [SerdeService.h](../../src/fbs/migration/SerdeService.h#L178) |
| 154 | migration/worker | 8 | [CopyTask.cc](../../src/migration/worker/CopyTask.cc#L8) |
| 184 | sql | 5 | [Table.h](../../src/sql/Table.h#L61) |
| 191 | migration/service | 5 | [Server.cc](../../src/migration/service/Server.cc#L28) |
| 196 | migration/store | 3 | [FileStore.h](../../src/migration/store/FileStore.h#L35) |

### [14 纠删编码](14-ec.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 029 | client/storage/blob · 对象客户端 | 2 | [StorageClientBlobImpl.h](../../src/client/storage/blob/StorageClientBlobImpl.h#L1006) |
| 030 | client/storage/blob · 对象清点与回收 | 6 | [AdminCli.cc](../../src/client/storage/blob/AdminCli.cc#L226) |
| 031 | client/storage/blob · 副本和纠删读 | 6 | [ECRead.cc](../../src/client/storage/blob/ECRead.cc#L476) |
| 035 | client/storage/blob · 写入截断和删除 | 4 | [Remove.cc](../../src/client/storage/blob/Remove.cc#L28) |
| 037 | client/storage/blob · 纠删编解码及重建 | 5 | [Encode.cc](../../src/client/storage/blob/Encode.cc#L372) |
| 039 | client/storage/blob · 枚举与回收 | 4 | [ListChunks.cc](../../src/client/storage/blob/ListChunks.cc#L245) |
| 091 | fbs/gc_worker | 3 | [SerdeService.h](../../src/fbs/gc_worker/SerdeService.h#L134) |
| 096 | fbs/ec_worker | 4 | [Constants.h](../../src/ec_worker/protocol/Constants.h#L24) |
| 119 | ec_worker/service · 纠删操作 | 5 | [EcWorkerOperatorImpl.cc](../../src/ec_worker/service/EcWorkerOperatorImpl.cc#L778) |
| 120 | ec_worker/background · 重同步编排 | 2 | [ResyncCoordinator.cc](../../src/ec_worker/background/ResyncCoordinator.cc#L829) |
| 121 | ec_worker/service · 纠删服务运行态 | 8 | [EcWorkerServer.cc](../../src/ec_worker/service/EcWorkerServer.cc#L26) |
| 122 | ec_worker/background · 纠删任务执行 | 4 | [EcTask.cc](../../src/ec_worker/background/EcTask.cc#L31) |
| 123 | ec_worker/utils | 3 | [ResyncUtils.cc](../../src/ec_worker/utils/ResyncUtils.cc#L126) |
| 124 | gc_worker/service · 回收服务和扫描 | 13 | [GcChainLocator.cc](../../src/gc_worker/service/GcChainLocator.cc#L223) |
| 125 | gc_worker/service · 链处理 | 2 | [GcChainProcessor.cc](../../src/gc_worker/service/GcChainProcessor.cc#L1046) |
| 126 | gc_worker/service · 访问统计与索引 | 5 | [GcAccessStats.cc](../../src/gc_worker/service/GcAccessStats.cc#L87) |
| 127 | gc_worker/service · 扫描 | 2 | [GcScanner.cc](../../src/gc_worker/service/GcScanner.cc#L59) |
| 169 | erasure_coding | 7 | [IsalErasureCodeHelper.cc](../../src/erasure_coding/IsalErasureCodeHelper.cc#L273) |

### [15 对象与键](15-blob.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 129 | client/kvcache · 缓存客户端与选项 | 1 | [KvCacheClient.h](../../src/client/kvcache/KvCacheClient.h#L1810) |
| 130 | client/blobdir · 对象读取与删除 | 6 | [Read.cc](../../src/client/blobdir/Read.cc#L261) |
| 131 | client/blob_kv · 客户端接口 | 3 | [BlobKVClient.cc](../../src/client/blob_kv/BlobKVClient.cc#L964) |
| 132 | client/blob_kv · 空间整理 | 3 | [Cleanup.cc](../../src/client/blob_kv/Cleanup.cc#L374) |
| 134 | client/blob_kv/maintenance · 维护循环与进度 | 8 | [MaintenanceLoop.h](../../src/client/blob_kv/maintenance/MaintenanceLoop.h#L226) |
| 137 | client/kvcache · 索引和遍历 | 5 | [KvCacheList.cc](../../src/client/kvcache/KvCacheList.cc#L27) |
| 138 | client/kvcache · 回收与巡检 | 4 | [KvCacheRemove.cc](../../src/client/kvcache/KvCacheRemove.cc#L397) |
| 139 | client/blob_kv · 候选项维护 | 2 | [CandidateMaintenance.cc](../../src/client/blob_kv/CandidateMaintenance.cc#L1336) |
| 140 | client/blob_kv · 表目录和扫描 | 7 | [PendingMaintenance.cc](../../src/client/blob_kv/PendingMaintenance.cc#L549) |
| 142 | client/kvcache · 缓存写入和迁移 | 2 | [KvCacheWrite.cc](../../src/client/kvcache/KvCacheWrite.cc#L1021) |
| 145 | client/blob_kv · 对象打包和写入 | 5 | [PackEngine.cc](../../src/client/blob_kv/PackEngine.cc#L280) |
| 146 | client/kvcache/lib · 导出接口 | 3 | [KvCacheLib.cc](../../src/client/kvcache/lib/KvCacheLib.cc#L996) |
| 147 | client/kvcache · 缓存读取及恢复 | 2 | [KvCacheRead.cc](../../src/client/kvcache/KvCacheRead.cc#L756) |
| 148 | client/blob_kv · 对象读取 | 7 | [ReadPlanner.cc](../../src/client/blob_kv/ReadPlanner.cc#L318) |
| 149 | client/blob_kv · 块分配与落点 | 7 | [ChunkFooter.cc](../../src/client/blob_kv/ChunkFooter.cc#L172) |
| 150 | client/blob_kv · 请求类型和特性 | 6 | [BlobKVTypes.h](../../src/client/blob_kv/BlobKVTypes.h#L739) |
| 151 | client/blob_kv · 表目录持久化 | 2 | [TableCatalog.cc](../../src/client/blob_kv/TableCatalog.cc#L1168) |
| 155 | client/blobdir · 写入与并发控制 | 3 | [Write.cc](../../src/client/blobdir/Write.cc#L889) |
| 157 | client/blob_kv · 键索引与覆盖 | 4 | [LWW.cc](../../src/client/blob_kv/LWW.cc#L364) |
| 162 | client/blob_kv/maintenance · 表回收与泄漏排查 | 5 | [TablePurger.h](../../src/client/blob_kv/maintenance/TablePurger.h#L42) |
| 167 | client/blob_kv/lib | 4 | [BlobKvLib.cc](../../src/client/blob_kv/lib/BlobKvLib.cc#L132) |
| 170 | client/blob_kv · 块读写接口 | 3 | [ChunkStore.cc](../../src/client/blob_kv/ChunkStore.cc#L373) |
| 174 | client/kvcache · 客户端启动 | 1 | [KvCacheClient.cc](../../src/client/kvcache/KvCacheClient.cc#L617) |
| 178 | client/blob_kv/internal | 5 | [Runtime.cc](../../src/client/blob_kv/internal/Runtime.cc#L218) |
| 182 | client/kvcache/lib · 参数和缓冲区 | 6 | [KvCacheLibConfig.cc](../../src/client/kvcache/lib/KvCacheLibConfig.cc#L112) |

### [16 并发控制](16-runtime.md)

| 编号 | 模块职责或目录 | 文件数 | 代表性源码 |
|---|---|---:|---|
| 144 | common/utils · 协程池 | 4 | [DynamicCoroutinesPool.cc](../../src/common/utils/DynamicCoroutinesPool.cc#L281) |
| 153 | common/utils · 协程调度 | 10 | [CPUExecutorGroup.cc](../../src/common/utils/CPUExecutorGroup.cc#L98) |
| 158 | common/utils · 状态与错误 | 8 | [StatusCode.cc](../../src/common/utils/StatusCode.cc#L52) |
| 159 | common/utils · 字符串和集合工具 | 11 | [StringUtils.cc](../../src/common/utils/StringUtils.cc#L79) |
| 163 | common/utils · 并发容器与共享内存 | 7 | [Shards.h](../../src/common/utils/Shards.h#L27) |
| 165 | common/utils · 锁和信号量 | 11 | [CoLockManager.h](../../src/common/utils/CoLockManager.h#L194) |
| 166 | common/utils · 路径和系统资源 | 13 | [SysResource.cc](../../src/common/utils/SysResource.cc#L236) |
| 168 | common/utils · 类型包装和反射 | 9 | [TypeTraits.h](../../src/common/utils/TypeTraits.h#L229) |
| 172 | common/utils · 标识和时间 | 10 | [Duration.cc](../../src/common/utils/Duration.cc#L54) |
| 176 | common/utils · 重试与限流 | 7 | [TokenBucketRateLimiter.h](../../src/common/utils/TokenBucketRateLimiter.h#L128) |
| 180 | memory/common | 7 | [GlobalMemoryAllocator.cc](../../src/memory/common/GlobalMemoryAllocator.cc#L34) |
| 181 | common/utils · 编码与校验 | 10 | [DownwardBytes.h](../../src/common/utils/DownwardBytes.h#L120) |
