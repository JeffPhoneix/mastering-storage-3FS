# 3FS 架构导读

[首页](README.md)　·　[按组件查实现](#roles)　·　[按判断查源码](#questions)　·　[C++ 持有关系](classes.md)

给文件写入 12 KiB 时，先分开三个问题。**名字由 Meta 解释，链成员由 Mgmtd 发布，字节由 Storage 保存。** FUSE 先通过元数据路径取得文件身份和布局，普通数据写按客户端快照选择链头。管理服务不会替用户转发这 12 KiB。

<a id="map"></a>

## 系统分层与交互

[![3FS 系统分层与交互](images/architecture.svg)](images/architecture.svg)

图中 12 个框对应本书涉及的服务、进程内模块和外部接口。虚线表示控制信息，实线表示数据路径或执行依赖。按箭头方向读动作。反向的结果、事件和回调另画一条线，普通回包省略。同一角色可以有多个实例。

### 同一笔写有三种身份

| 从哪里进入 | 追到哪里 | 在哪里换了计量单位 |
|---|---|---|
| [挂载端的输入](06-layout.md) | [向量切分](../../src/fuse/PioV.cc#L283) | 文件偏移 1,044,480，跨边界后换成块内 0，用户指针却已前进 4096 字节 |
| [存储更新](07-replication.md) | [通道判断](../../src/storage/service/ReliableUpdate.cc#L115) | 链定位目标，通道序号、目标代次和请求身份用于识别重传 |
| [引擎更新](08-engine.md) | [块版本选择](../../src/storage/chunk_engine/src/core/engine.rs#L984) | 普通显式版本要接续已提交版本。链版本、块版本和通道序号分别比较 |

一条链成功、另一条链的回复丢失时，保留第一条链的结果，单独追查第二条是否已提交。最后回到 [FUSE 的刷写循环](../../src/fuse/AsyncFuse.cc#L648) 和[读回的空洞处理](09-read.md)。写操作的返回长度由归并决定，不能从成功副本数推导。

### 三个容易看错的进程边界

- [Meta 启动目录客户端](../../src/meta/service/MetaServer.cc#L313) 后在本进程执行校验。写者把登记交给[目录接口](../../src/meta_cache_directory/client/Writer.cc#L323)，另一侧是[独立注册的服务](../../src/meta_cache_directory/server/MetaCacheDirectoryServer.cc#L200)。读许可、桶的公开字和 FDB 提交结果分别检查。
- [迁移进程](../../src/migration/main.cpp) 同时依赖[管理、元数据、存储客户端](../../src/migration/worker/JobExecutor.cc#L38)。布局切换必须回到 Meta，复制成功只回答目标数据是否准备好。Meta 的文件回收队列和 [GC Worker 的注册](../../src/gc_worker/service/GcWorkerServer.cc#L119) 分属两条路径。
- [EC Worker](../../src/ec_worker/service/EcWorkerServer.cc#L114) 调度转换，客户端编码路径负责写片和更新原链。服务进程内的 RDMA、执行池和 Rust 引擎分别提供传输、准入和本地存储，框数不等于进程数。

<a id="arrows"></a>

### 沿箭头查源码

按组件名称及动作查找连线。主图保留影响结果判断的应答和回调，其余应答省略。层名概括代码职责，具体入口见下方组件表。查找回调时先确定谁保留等待状态，再查谁有权移除它。

| 方向与动作 | 接口或传递方式 | 何时发生，接收方做什么 | 源码依据 |
|---|---|---|---|
| [Meta](#role-m) → [校验目录](#role-d)　登记写者 | 目录 RPC | 目录启用时，Meta 内的写者批量登记。分片维护桶状态，事务完成后再撤销或公布上界。 | [发起登记](../../src/meta_cache_directory/client/Writer.cc#L323) · [分片接收](../../src/meta_cache_directory/server/DirectoryShard.cc#L350) |
| [Meta](#role-m) → [FDB 接口](#role-k)　提交事务 | FDB 事务接口 | 以启用幂等记录的成功写为例，修改与重放结果一起提交。返回不确定时另查重试策略。 | [提交修改](../../src/meta/store/Operation.h#L351) · [等待底层提交](../../src/fdb/FDBTransaction.cc#L737) |
| [Mgmtd](#role-g) → [FDB 接口](#role-k)　读租约 | FDB 只读事务 | 路由中继需要核实主节点时，可从 FDB 读取租约。此路径不负责续约。 | [选用只读事务](../../src/mgmtd/service/RoutingInfoRelay.cc#L281) · [加载租约键](../../src/mgmtd/service/RoutingInfoRelay.cc#L285) |
| [FUSE](#role-f) → [客户端库](#role-c)　发起批写 | 进程内批写 | 挂载端按块及长度切开，存储客户端按选出的目标组织批次。 | [提交向量](../../src/fuse/PioV.cc#L381) · [组织批次](../../src/client/storage/StorageClientImpl.cc#L2561) |
| [客户端库](#role-c) → [Storage](#role-s)　请求写块 | Serde RPC | 普通写发到链头。收到请求后进入可靠更新，链头仍须等待转发和本地提交。 | [发写请求](../../src/client/storage/StorageMessenger.cc#L189) · [进入更新](../../src/storage/service/StorageOperator.cc#L1677) |
| [Storage](#role-s) → [块引擎](#role-e)　提交块 | C++ / Rust 桥接 | 本地目标移交作业，C++ 桥接把持久化和提交两类指针传给 Rust 实现。 | [提交作业](../../src/storage/store/StorageTarget.cc#L562) · [进入引擎](../../src/storage/store/ChunkEngine.cc#L978) |
| [客户端库](#role-c) → [Meta](#role-m)　打开文件 | Meta RPC | 按标志构造打开请求，Meta 校验用户并决定是否走写事务。 | [构造请求](../../src/client/meta/MetaClientImpl.cc#L1689) · [接收打开](../../src/meta/service/MetaOperator.cc#L654) |
| [客户端库](#role-c) → [Mgmtd](#role-g)　查路由 | 管理 RPC | 客户端带版本请求路由。服务端可以省略同版本的完整数据，客户端维护自己的快照。 | [发起查询](../../src/client/mgmtd/MgmtdClient.cc#L1568) · [同版省略内容](../../src/mgmtd/service/MgmtdData.cc#L135) |
| [Storage](#role-s) → [客户端库](#role-c)　读取缓存 | 进程内读取 | 启动试装和正式刷新都读取管理客户端的缓存，读取缓存本身不会发出远程查询。 | [刷新目标](../../src/storage/service/Components.cc#L309) · [读取缓存](../../src/client/mgmtd/MgmtdClient.cc#L1058) |
| [Storage](#role-s) → [Mgmtd](#role-g)　报心跳 | 心跳 RPC | Storage 经管理客户端报告本地状态。心跳处理与客户端随后采用路由是两个时点。 | [触发心跳](../../src/storage/service/Components.cc#L291) · [更新目标状态](../../src/mgmtd/ops/HeartbeatOperation.cc#L470) |
| [Storage](#role-s) → [Storage](#role-s)　转发更新 | Serde RPC | 有后继才转发原版本更新，沿链返回后检查后继结果。 | [发送更新](../../src/client/storage/StorageMessenger.cc#L204) · [后继接收](../../src/storage/service/StorageOperator.cc#L1725) |
| [Migration](#role-t) → [Meta](#role-m)　登记迁移 | Meta RPC | 复制前先让 Meta 记录迁移。 | [请求迁移](../../src/migration/worker/CopyTask.cc#L16) · [处理迁移](../../src/meta/store/ops/StartMigration.cc#L78) |
| [Migration](#role-t) → [客户端库](#role-c)　请求复制 | 进程内接口 | 将目的块交给存储客户端。复制成功还要另行请求布局切换。 | [批量复制](../../src/migration/worker/CopyTask.cc#L199) · [客户端接收](../../src/client/storage/StorageClientImpl.cc#L4173) |
| [EC Worker](#role-w) → [客户端库](#role-c)　发起编码 | 进程内接口 | EC 后台任务提交编码，客户端跟踪分片写和原链更新。 | [提交编码](../../src/ec_worker/background/EcTask.cc#L81) · [执行编码](../../src/client/storage/blob/Encode.cc#L782) |
| [GC Worker](#role-j) → [客户端库](#role-c)　查询空间 | 进程内接口 | GC 选择链时查询节点空间。查询本身不删除对象。 | [查询节点](../../src/gc_worker/service/GcChainLocator.cc#L393) · [客户端查询](../../src/client/storage/StorageClientImpl.cc#L4339) |
| [客户端库](#role-c) → [RPC 与 RDMA](#role-n)　发送请求 | Serde RPC | 写请求经序列化客户端发出。RPC 的等待项以 UUID 关联，与 RDMA 工作标识分开。 | [写请求](../../src/client/storage/StorageMessenger.cc#L189) · [登记等待](../../src/common/serde/ClientContext.h#L197) |
| [Storage](#role-s) → [客户端库](#role-c)　返回写结果 | Serde 应答 | 以普通单项写为例，链头回复 WriteRsp。客户端把结果写回 WriteIO，FUSE 稍后才计算整笔长度。 | [发送侧返回](../../src/storage/service/StorageOperator.cc#L1711) · [接收侧保存](../../src/client/storage/StorageClientImpl.cc#L2756) |
| [Mgmtd](#role-g) → [客户端库](#role-c)　回传路由 | 管理 RPC 应答 | 查询的应答可以携带新路由，也可以用空内容确认同版。它不代表管理端主动发起更新。 | [主端应答](../../src/mgmtd/ops/GetRoutingInfoOperation.cc#L50) · [处理应答](../../src/client/mgmtd/MgmtdClient.cc#L1633) |

<a id="roles"></a>

## 组件与层次

| 职责区域 | 按角色进入独立详图 |
|---|---|
| 控制面与元数据 | [校验目录](architecture.md#role-d)　·　[Meta](architecture.md#role-m)　·　[FDB 接口](architecture.md#role-k)　·　[Mgmtd](architecture.md#role-g) |
| 数据面 | [FUSE](architecture.md#role-f)　·　[客户端库](architecture.md#role-c)　·　[Storage](architecture.md#role-s)　·　[块引擎](architecture.md#role-e) |
| 后台任务与共用设施 | [Migration](architecture.md#role-t)　·　[EC Worker](architecture.md#role-w)　·　[GC Worker](architecture.md#role-j)　·　[RPC 与 RDMA](architecture.md#role-n) |

按总图中的组件名找到对应区域。层名所在的虚线框标出职责边界，内侧实框为具体成员。同一行的成员并列，层的上下位置不表示执行顺序。进入章节后，红框在相同位置标出参与方，第二张图只展开当前判断所在的组件。

[![各组件内部分层总览](images/layers.svg)](images/layers.svg)

<a id="role-d"></a>

## 校验目录 · 读取许可与写入上界

控制面与元数据　/　[服务端](#layer-d1)

[![校验目录内部职责](images/role-D.svg)](images/role-D.svg)

**目录写者 → 目录分片**　[批量登记桶写入](../../src/meta_cache_directory/client/Writer.cc#L323)。完成登记逐项撤销，最后一位退出才公开上界。

<a id="layer-d1"></a>

### 服务端

| 实现入口 | 状态、条件和交接 |
|---|---|
| [MetaCacheDirectoryServer](../../src/meta_cache_directory/server/MetaCacheDirectoryServer.cc#L200) | 注册目录服务，目录分片另行管理桶状态。 |
| [DirectoryShard](../../src/meta_cache_directory/server/DirectoryShard.cc#L479) | 合并写者的版本上界，最后一位退出后才公开新值。 |

[回到总图](#map)　·　[第 05 章](05-cache.md)

<a id="role-m"></a>

## Meta · 文件名字与会话

控制面与元数据　/　[请求入口](#layer-m1)　·　[事务操作](#layer-m2)　·　[校验端](#layer-m3)　·　[后台清理](#layer-m4)

[![Meta内部职责](images/role-M.svg)](images/role-M.svg)

**MetaOperator → MetaStore::open**　[分派 OpenReq](../../src/meta/service/MetaOperator.cc#L654)。写会话随事务登记。

<a id="layer-m1"></a>

### 请求入口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [MetaOperator](../../src/meta/service/MetaOperator.cc#L654) | 校验用户后把打开请求交给元数据操作。 |
| [PathResolve](../../src/meta/store/PathResolve.cc#L500) | 以父目录和名字读目录项，供按路径访问使用。 |

<a id="layer-m2"></a>

### 事务操作

| 实现入口 | 状态、条件和交接 |
|---|---|
| [Open](../../src/meta/store/ops/Open.cc#L284) | 写会话随事务登记，成功后客户端才保存租约。 |
| [Idempotent](../../src/meta/store/Idempotent.h#L98) | 按身份复查历史结果，拒绝误用别的请求记录。 |

<a id="layer-m3"></a>

### 校验端

| 实现入口 | 状态、条件和交接 |
|---|---|
| [Validator](../../src/meta_cache_directory/client/Validator.cc#L67) | Meta 进程的读者先验许可，再比较公开字和读版本。 |
| [Writer](../../src/meta_cache_directory/client/Writer.cc#L395) | 提交结果未知时保留不确定性，不能提前解锁。 |

<a id="layer-m4"></a>

### 后台清理

| 实现入口 | 状态、条件和交接 |
|---|---|
| [GcQueues](../../src/meta/components/GcQueues.cc#L1698) | 批量删除后保留失败项，独立于前台名字删除。 |
| [GcDirectoryTask](../../src/meta/components/GcDirectoryTask.cc#L1278) | 用游标保存目录遍历进度，重开时接续前缀。 |

[回到总图](#map)　·　[第 03 章](03-namespace.md)　·　[第 04 章](04-transactions.md)　·　[第 05 章](05-cache.md)　·　[第 13 章](13-reclaim.md)

<a id="role-k"></a>

## FDB 接口 · 事务边界与重试

控制面与元数据　/　[提交契约](#layer-k1)

[![FDB 接口内部职责](images/role-K.svg)](images/role-K.svg)

**事务调用者 → FDBTransaction**　[请求提交事务](../../src/fdb/FDBTransaction.cc#L737)。提交结果未知时按策略判断能否重试。

**FDBTransaction → 事务调用者**　[提交成功或返回错误](../../src/fdb/FDBTransaction.cc#L744)，再看[接收后的处理](../../src/meta/store/Operation.h#L351)。

<a id="layer-k1"></a>

### 提交契约

| 实现入口 | 状态、条件和交接 |
|---|---|
| [FDBTransaction](../../src/fdb/FDBTransaction.cc#L737) | 完成状态来自提交结果，设备内部协议在本书范围外。 |
| [FDBRetryStrategy](../../src/fdb/FDBRetryStrategy.h#L123) | 按配置区分可重试和已知未提交的可重试错误。 |

[回到总图](#map)　·　[第 04 章](04-transactions.md)

<a id="role-g"></a>

## Mgmtd · 路由版本与链状态

控制面与元数据　/　[请求入口](#layer-g1)　·　[路由决策](#layer-g2)

[![Mgmtd内部职责](images/role-G.svg)](images/role-G.svg)

**存储节点 → HeartbeatOperation**　[上报目标状态](../../src/mgmtd/ops/HeartbeatOperation.cc#L470)。路由还须重新计算并由客户端采纳。

<a id="layer-g1"></a>

### 请求入口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [MgmtdService](../../src/mgmtd/MgmtdServer.cc#L123) | 绑定管理操作，接受心跳与路由查询。 |
| [HeartbeatOperation](../../src/mgmtd/ops/HeartbeatOperation.cc#L468) | 把存储节点上报交给状态维护路径。 |

<a id="layer-g2"></a>

### 路由决策

| 实现入口 | 状态、条件和交接 |
|---|---|
| [updateChain](../../src/mgmtd/service/updateChain.cc#L102) | 同步位置受新集合约束，不能按旧集合逐项独立决定。 |
| [MgmtdData](../../src/mgmtd/service/MgmtdData.cc#L131) | 比较请求版本，版本相同省去整图。 |

[回到总图](#map)　·　[第 01 章](01-boot.md)　·　[第 02 章](02-routing.md)　·　[第 12 章](12-recovery.md)

<a id="role-f"></a>

## FUSE · 挂载与共享队列

数据面　/　[接入](#layer-f1)　·　[区间处理](#layer-f2)

[![FUSE内部职责](images/role-F.svg)](images/role-F.svg)

**AsyncFuse → PioV**　[传入区间与缓冲](../../src/fuse/AsyncFuse.cc#L593)。写入结束后归并各段长度。

<a id="layer-f1"></a>

### 接入

| 实现入口 | 状态、条件和交接 |
|---|---|
| [AsyncFuse](../../src/fuse/AsyncFuse.cc#L3653) | 取得注册缓冲，将文件偏移和长度交给刷写路径。 |
| [IoRing](../../src/fuse/IoRing.cc#L392) | 共享队列取得条目后复用向量读写。 |

<a id="layer-f2"></a>

### 区间处理

| 实现入口 | 状态、条件和交接 |
|---|---|
| [PioV](../../src/fuse/PioV.cc#L283) | 按块及单次上限切分，构造存储操作。 |
| [IoResult](../../src/fuse/IoResult.h#L94) | 按原向量归并，满足空洞条件时填零。 |

[回到总图](#map)　·　[第 03 章](03-namespace.md)　·　[第 06 章](06-layout.md)　·　[第 09 章](09-read.md)　·　[第 11 章](11-usrbio.md)

<a id="role-c"></a>

## 客户端库 · 路由快照与请求

数据面　/　[文件接口](#layer-c1)　·　[对象接口](#layer-c2)　·　[存储请求](#layer-c3)

[![客户端库内部职责](images/role-C.svg)](images/role-C.svg)

**StorageClientImpl → buildBatchesFromOps**　[按目标和上限组批](../../src/client/storage/StorageClientImpl.cc#L2561)。各项的结果仍需分别检查。

**buildBatchesFromOps → StorageClientImpl**　[返回分组批次](../../src/client/storage/StorageClientImpl.cc#L2561)，再看[接收后的处理](../../src/client/storage/StorageClientImpl.cc#L2625)。

<a id="layer-c1"></a>

### 文件接口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [MetaClientImpl](../../src/client/meta/MetaClientImpl.cc#L1872) | 维护共享租约引用，最后一位取走会话。 |
| [MgmtdClient](../../src/client/mgmtd/MgmtdClient.cc#L1679) | 发布本地快照，供选链读取。 |

<a id="layer-c2"></a>

### 对象接口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [BlobDir](../../src/client/blobdir/Read.cc#L385) | 数据错误后重查版本，避免跨代读。 |
| [BlobKVClient](../../src/client/blob_kv/BlobKVClient.cc#L1045) | 只筛出可发布的键。 |
| [KvCacheRead](../../src/client/kvcache/KvCacheRead.cc#L529) | 按保存形式选副本读或纠删读。 |

<a id="layer-c3"></a>

### 存储请求

| 实现入口 | 状态、条件和交接 |
|---|---|
| [StorageClientImpl](../../src/client/storage/StorageClientImpl.cc#L2546) | 写入选链头并组批，分别追踪操作结果。 |
| [Encode](../../src/client/storage/blob/Encode.cc#L653) | 将分片写与原链上的发布分开。 |

[回到总图](#map)　·　[第 02 章](02-routing.md)　·　[第 03 章](03-namespace.md)　·　[第 04 章](04-transactions.md)　·　[第 06 章](06-layout.md)　·　[第 07 章](07-replication.md)　·　[第 10 章](10-network.md)　·　[第 11 章](11-usrbio.md)　·　[第 14 章](14-ec.md)　·　[第 15 章](15-blob.md)

<a id="role-s"></a>

## Storage · 链复制与本地目标

数据面　/　[服务入口](#layer-s1)　·　[链内更新](#layer-s2)　·　[后台与准入](#layer-s3)

[![Storage内部职责](images/role-S.svg)](images/role-S.svg)

**StorageOperator → ReliableUpdate**　[调用 update](../../src/storage/service/StorageOperator.cc#L1677)。普通写入口先校验载荷与目标。

**ReliableUpdate → StorageOperator**　[交回更新结果](../../src/storage/service/ReliableUpdate.cc#L148)，再看[接收后的处理](../../src/storage/service/StorageOperator.cc#L1677)。

<a id="layer-s1"></a>

### 服务入口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [StorageServer](../../src/storage/service/StorageServer.cc#L36) | 把 StorageService 绑定到当前组件集合的处理器。 |
| [Components](../../src/storage/service/Components.cc#L259) | 试装路由并检查目标公开状态。 |

<a id="layer-s2"></a>

### 链内更新

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ReliableUpdate](../../src/storage/service/ReliableUpdate.cc#L115) | 用通道、代次与请求身份辨认重传。 |
| [ReliableForwarding](../../src/storage/service/ReliableForwarding.cc#L314) | 有后继则转发，否则报告链尾。 |
| [StorageOperator](../../src/storage/service/StorageOperator.cc#L2763) | 检查转发结果后完成本地提交。 |

<a id="layer-s3"></a>

### 后台与准入

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ResyncWorker](../../src/storage/sync/ResyncWorker.cc#L708) | 发送同步完成请求并检查返回。 |
| [UserQosFairQueue](../../src/storage/service/UserQosFairQueue.cc#L614) | 在锁内拆分仍排队和已经获准两种情况。 |

[回到总图](#map)　·　[第 01 章](01-boot.md)　·　[第 02 章](02-routing.md)　·　[第 07 章](07-replication.md)　·　[第 08 章](08-engine.md)　·　[第 09 章](09-read.md)　·　[第 12 章](12-recovery.md)　·　[第 15 章](15-blob.md)　·　[第 16 章](16-runtime.md)

<a id="role-e"></a>

## 块引擎 · 版本与物理位置

数据面　/　[桥接](#layer-e1)　·　[版本索引](#layer-e2)

[![块引擎内部职责](images/role-E.svg)](images/role-E.svg)

**StorageTarget → ChunkEngine**　[提交更新作业](../../src/storage/store/StorageTarget.cc#L562)。桥接返回后逐个唤醒作业。

<a id="layer-e1"></a>

### 桥接

| 实现入口 | 状态、条件和交接 |
|---|---|
| [StorageTarget](../../src/storage/store/StorageTarget.cc#L562) | 发起批量提交并唤醒等待作业。 |
| [ChunkEngine](../../src/storage/store/ChunkEngine.cc#L978) | 把两组指针交给同一 Rust 引擎。 |

<a id="layer-e2"></a>

### 版本索引

| 实现入口 | 状态、条件和交接 |
|---|---|
| [engine.rs](../../src/storage/chunk_engine/src/core/engine.rs#L984) | 核对普通更新的连续性，同步请求另行处理。 |
| [publish_positions](../../src/storage/chunk_engine/src/core/engine.rs#L1765) | 提交后切换位置，重新打开时另查未完成集合。 |

[回到总图](#map)　·　[第 07 章](07-replication.md)　·　[第 08 章](08-engine.md)

<a id="role-t"></a>

## Migration · 文件布局迁移

后台任务与共用设施　/　[任务执行](#layer-t1)

[![Migration内部职责](images/role-T.svg)](images/role-T.svg)

**CopyTask → Meta**　[请求登记迁移](../../src/migration/worker/CopyTask.cc#L16)。登记迁移状态后才能复制。

<a id="layer-t1"></a>

### 任务执行

| 实现入口 | 状态、条件和交接 |
|---|---|
| [CopyTask](../../src/migration/worker/CopyTask.cc#L199) | 比对复制数量和摘要，由 Meta 维护迁移状态。 |
| [CleanupTask](../../src/migration/worker/CleanupTask.cc#L61) | 删旧块前再次验证，避免清理仍需读取的副本。 |

[回到总图](#map)　·　[第 13 章](13-reclaim.md)

<a id="role-w"></a>

## EC Worker · 副本转分片

后台任务与共用设施　/　[转换任务](#layer-w1)

[![EC Worker内部职责](images/role-W.svg)](images/role-W.svg)

**EcTask → 存储客户端**　[提交编码批次](../../src/ec_worker/background/EcTask.cc#L81)。批次成功后逐项核对。

<a id="layer-w1"></a>

### 转换任务

| 实现入口 | 状态、条件和交接 |
|---|---|
| [EcWorkerOperatorImpl](../../src/ec_worker/service/EcWorkerOperatorImpl.cc#L953) | 按链分页并限制入队量。 |
| [EcTask](../../src/ec_worker/background/EcTask.cc#L79) | 调用存储客户端，分别检查批次与每个编码结果。 |

[回到总图](#map)　·　[第 14 章](14-ec.md)

<a id="role-j"></a>

## GC Worker · 对象空间回收

后台任务与共用设施　/　[按链清理](#layer-j1)

[![GC Worker内部职责](images/role-J.svg)](images/role-J.svg)

**GcChainLocator → 存储客户端**　[查询节点空间](../../src/gc_worker/service/GcChainLocator.cc#L393)。空间结果参与链选择，查询不会直接回收。

<a id="layer-j1"></a>

### 按链清理

| 实现入口 | 状态、条件和交接 |
|---|---|
| [GcChainLocator](../../src/gc_worker/service/GcChainLocator.cc#L393) | 查节点空间供选链使用。 |
| [GcChainProcessor](../../src/gc_worker/service/GcChainProcessor.cc#L1616) | 删除时携带扫描所见的标签，防止误删后来的值。 |

[回到总图](#map)　·　[第 14 章](14-ec.md)

<a id="role-n"></a>

## RPC 与 RDMA · 请求分派与传输

后台任务与共用设施　/　[请求分派](#layer-n1)　·　[传输完成](#layer-n2)

[![RPC 与 RDMA内部职责](images/role-N.svg)](images/role-N.svg)

**ClientContext → Waiter**　[按 UUID 登记超时](../../src/common/serde/ClientContext.h#L197)。RPC 等待与 RDMA 完成分开。

**Waiter → ClientContext**　[投递应答并唤醒等待者](../../src/common/net/Waiter.h#L130)，再看[接收后的处理](../../src/common/serde/ClientContext.h#L199)。

<a id="layer-n1"></a>

### 请求分派

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ClientContext](../../src/common/serde/ClientContext.h#L197) | 登记 UUID 和超时等待项。 |
| [Processor](../../src/common/net/Processor.cc#L301) | 把处理交给执行池，拒绝时检查回复责任。 |

<a id="layer-n2"></a>

### 传输完成

| 实现入口 | 状态、条件和交接 |
|---|---|
| [IBSocket](../../src/common/net/ib/IBSocket.cc#L955) | 由完成队列的工作标识取回 RDMA 上下文，和 RPC 等待项分开。 |

[回到总图](#map)　·　[第 10 章](10-network.md)　·　[第 16 章](16-runtime.md)

<a id="questions"></a>

## 从实现反查系统位置

先选正在看的文件和判断。左边回到组件，中间直达源码，右边回到完整场景。

| 位置 | 核对判断 | 场景 |
|---|---|
| [Storage / 服务入口](#layer-s1) | [Components.cc · 还有目标处于 SERVING、SYNCING 或 WAITING 吗](../../src/storage/service/Components.cc#L259) | [01　启动时，哪些条件决定一个服务可以接收请求？](01-boot.md) |
| [Mgmtd / 路由决策](#layer-g2) | [updateChain.cc · 新集合是否还空着同步位置](../../src/mgmtd/service/updateChain.cc#L102) | [02　一条链的路由如何传到客户端？](02-routing.md) |
| [客户端库 / 文件接口](#layer-c1) | [MetaClientImpl.cc · 减一后 references 是否归零](../../src/client/meta/MetaClientImpl.cc#L1872) | [03　打开一个文件时，路径怎样变成可写的 inode？](03-namespace.md) |
| [FDB 接口 / 提交契约](#layer-k1) | [FDBRetryStrategy.h · 允许重试可能已提交的错误吗](../../src/fdb/FDBRetryStrategy.h#L123) | [04　一次元数据请求为什么可以重试？](04-transactions.md) |
| [Meta / 校验端](#layer-m3) | [Validator.cc · 公开上界是否超过读版本](../../src/meta_cache_directory/client/Validator.cc#L67) | [05　怎样判断缓存里的元数据还能用？](05-cache.md) |
| [FUSE / 区间处理](#layer-f2) | [PioV.cc · 每次最多能交出多少字节](../../src/fuse/PioV.cc#L283) | [06　一笔跨块写入会拆成几个操作？](06-layout.md) |
| [Storage / 链内更新](#layer-s2) | [ReliableUpdate.cc · 请求身份与上次一致吗](../../src/storage/service/ReliableUpdate.cc#L115) | [07　副本写到哪里，客户端才能收到成功？](07-replication.md) |
| [块引擎 / 版本索引](#layer-e2) | [engine.rs · 新版本能否接续当前版本](../../src/storage/chunk_engine/src/core/engine.rs#L984) | [08　Rust 块引擎如何让新旧版本共存？](08-engine.md) |
| [FUSE / 区间处理](#layer-f2) | [IoResult.h · 缺口之后又读到了有效字节吗](../../src/fuse/IoResult.h#L94) | [09　一次读请求何时可以交还缓冲区？](09-read.md) |
| [RPC 与 RDMA / 请求分派](#layer-n1) | [ClientContext.h · 用哪个标识找回等待者](../../src/common/serde/ClientContext.h#L197) | [10　RPC 返回与 RDMA 完成有什么区别？](10-network.md) |
| [FUSE / 接入](#layer-f1) | [IoRingQueue.cc · 完成队列是否留足整批空间](../../src/fuse/IoRingQueue.cc#L69) | [11　共享内存队列如何绕过常规读写路径？](11-usrbio.md) |
| [Mgmtd / 路由决策](#layer-g2) | [updateChain.cc · 心跳报告的本地状态是哪一种](../../src/mgmtd/service/updateChain.cc#L80) | [12　掉线副本如何重新进入服务链？](12-recovery.md) |
| [Meta / 后台清理](#layer-m4) | [GcQueues.cc · 收齐结果时管理器是否正在停止](../../src/meta/components/GcQueues.cc#L1688) | [13　删除、目录回收与迁移何时真正结束？](13-reclaim.md) |
| [客户端库 / 存储请求](#layer-c3) | [Encode.cc · 编码策略返回参数了吗](../../src/client/storage/blob/Encode.cc#L753) | [14　完整副本如何转换成纠删分片？](14-ec.md) |
| [客户端库 / 对象接口](#layer-c2) | [Read.cc · 当前条目还指向原来的版本吗](../../src/client/blobdir/Read.cc#L385) | [15　对象目录、BlobKV 和 KVCache 如何找到数据？](15-blob.md) |
| [Storage / 后台与准入](#layer-s3) | [UserQosFairQueue.cc · 调用方最终能拿到 Permit 吗](../../src/storage/service/UserQosFairQueue.cc#L629) | [16　协程、锁与限流如何约束在途请求？](16-runtime.md) |

静态走读基线为 [d547caaa78](https://github.com/JeffPhoneix/mastering-storage-3FS/tree/d547caaa7873483688aff59253b2ed2630b49432)。源码链接指向本阅读分支，点击图片可放大。 图中覆盖本书所读生产路径。外部系统只说明可见接口，未依据部署配置推断实例数量。

[返回首页](README.md)　·　[图与版本记录](../.repo-knowledge/README.md)
