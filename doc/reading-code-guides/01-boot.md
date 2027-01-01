# 01　启动时，哪些条件决定一个服务可以接收请求？

上一篇 [总图](README.md)　·　[目录](README.md)　·　下一篇 [02 路由与心跳](02-routing.md)

[交接依据](architecture.md#arrows)　/　[S Storage 详图](images/role-S.svg)　/　[S1 服务入口](architecture.md#layer-s1)　｜　相关角色　[Mgmtd](architecture.md#role-g)

[![3FS 系统定位 · Storage](images/loc-01.svg)](images/loc-01.svg)

如果进程已经存在，为什么一笔写请求还可能找不到链头？先看 3FS 如何把配置变成可接受请求的服务，再检查每个进程拿到的第一份路由。这里选用存储服务、独立 Meta 服务和普通 FUSE 客户端。

[![S1 服务入口 · 还有目标处于 SERVING、SYNCING 或 WAITING 吗](images/01-boot.svg)](images/01-boot.svg)

启动时先查候选副本里的公开状态。即使循环放行，正式目标表也还没有因此完成刷新。把这两次 updateRouting 分开读，才能解释进程已启动却尚未接单的窗口。

从[服务启动边界](../../src/common/net/Server.cc#L55)进入。关键判断见[逐个检查候选图的公开状态](../../src/storage/service/Components.cc#L259)。Meta 和 FUSE 是另外两个进程。对照三者各自的就绪条件，注意服务组启动和路由可用的时间差。

## 01　哪一步之前不能接流量？

**[服务启动边界 · Server.cc L55–63](../../src/common/net/Server.cc#L55)**

<a href="../../src/common/net/Server.cc#L55">

```cpp
RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Server::beforeStart", beforeStart());
// 按组启动网络处理，较早启动的组可能已在接收请求。
for (auto &group : groups_) {
  auto desc = fmt::format("Start group ({})", fmt::join(group->serviceNameList(), ","));
  // 某组启动失败时立即返回，已启动的组仍需停机路径清理。
  RETURN_ON_ERROR_LOG_WRAPPED(INFO, desc, group->start());
}
// 后置钩子失败也向调用方报错，此时各组已启动。
RETURN_ON_ERROR_LOG_WRAPPED(INFO, "Server::afterStart", afterStart());
```

</a>

常规启动由 [ServerLauncher](../../src/core/app/ServerLauncher.h#L91) 选择入口。未提供自定义启动器时，[StorageServer 继承的单参数 start](../../src/storage/service/StorageServer.h#L90) 进入[公共 Server](../../src/common/net/Server.cc#L48)。[注入客户端的多参数重载](../../src/storage/service/StorageServer.cc#L137) 另行接收客户端实例。服务组循环位于两个钩子之间，任一步返回错误都会中断这条成功路径。排查时先确认失败发生在装配阶段还是某个 group 启动阶段，后者可能已经有更早的 group 成功。这里看不到跨组原子回滚保证。

**[服务组选择执行池 · StorageServer.cc L61–71](../../src/storage/service/StorageServer.cc#L61)**

<a href="../../src/storage/service/StorageServer.cc#L61">

```cpp
const bool primary = group == groups().front();
// 把首组判断按值保留给逐包调用的处理器，组件仍由服务持有。
group->setCoroutinesPoolGetter([this, primary](const serde::MessagePacket<> &packet) {
  // 先核对服务号，避免其他协议的同号方法被当作存储操作。
  if (packet.serviceId == StorageSerde<>::kServiceID) {
    // 选中池后由池限制容量，拒收时处理器不会改投通用执行器。
    return &components_.getCoroutinesPool(packet.methodId);
  }
  // 首组的其他协议使用默认池，非首组返回空指针以沿用处理器自身调度。
  return primary ? &components_.defaultPool : nullptr;
});
```

</a>

存储服务按 service ID 辨认业务，再把 method ID 交给组件选择协程池。读、写、同步任务各有等待资源。若把慢速修复和前台读都塞进单一队列，修复积压会直接拖长前台排队时间。拆池能隔离排队，但设备和网络仍共享。沿 [创建执行池](../../src/storage/service/Components.cc#L89) 查看每一步的错误处理。

## 02–04　已经启动网络，为什么还要等？

**[在副本上试装路由 · Components.cc L242–251](../../src/storage/service/Components.cc#L242)**

<a href="../../src/storage/service/Components.cc#L242">

```cpp
auto refreshResult =
    folly::coro::blockingWait(mgmtdClient.load()->refreshRoutingInfo(false, "storage_server_startup"));
// 刷新失败时无法判断旧状态是否已退出，保留原快照继续等待。
if (UNLIKELY(!refreshResult)) {
  XLOGF(ERR, "refresh routing info error {}", refreshResult.error());
  // 下一轮重新发心跳并拉取路由。
  continue;
}
// 把缓存路由装进副本，第二个参数只关闭链首、链尾角色变化的告警。
auto result = copy->updateRouting(mgmtdClient.load()->getRoutingInfo(), false);
```

</a>

存储端先向管理服务报告本地情况，再把路由装进候选副本。取路由失败会继续循环，取回后还要能解析。仅凭心跳有回复，无法知道目标排列是否可用。把候选图和正在使用的图分开，读者才有稳定的查找起点。

**[安装双向通知 · Components.cc L287–296](../../src/storage/service/Components.cc#L287)**

<a href="../../src/storage/service/Components.cc#L287">

```cpp
targetMap.setUpdateCallback([this](const TargetMap &map) { updateHeartbeatPayload(map); });
// 重新读取管理客户端的当前缓存并正式发布，失败直接返回，不再回到试装循环。
RETURN_AND_LOG_ON_ERROR(refreshRoutingInfo());
// 尝试立即发送按真实本地状态构造的心跳，不以发送结果决定监听注册。
folly::coro::blockingWait(mgmtdClient.load()->heartbeat());
XLOGF(INFO, "Initial target map: {}", serde::toJsonString(targetMap.snapshot()->getTargets()));
// 同名监听器会使注册失败，注册成功也不会补发首次应用路由到注册之间的通知。
bool succ = mgmtdClient.load()->addRoutingInfoListener(std::string{kRoutingInfoListenerName},
                                                       // 回调忽略通知参数，重新获取最新缓存，后续更新错误不从此回调返回。
                                                       [this](auto) { refreshRoutingInfo(); });
```

</a>

目标变化要进入下一次心跳，路由变化要回到本地 TargetMap。沿 [refreshRoutingInfo](../../src/storage/service/Components.cc#L309) 看两条方向如何闭合。单次拉取能解决冷启动，却接不到后续换链。只设监听又会把首次可用性寄托在下一次通知上。

## 05–06　客户端和服务端各自缺什么？

**[对照 Meta 的首次刷新 · MetaServer.cc L169–174](../../src/meta/service/MetaServer.cc#L169)**

<a href="../../src/meta/service/MetaServer.cc#L169">

```cpp
folly::coro::blockingWait(mgmtdClient_->start(&tpg().bgThreadPool().randomPick()));
// 同步等待一次非强制路由刷新，让依赖路由的存储客户端随后再启动。
auto mgmtdClientRefreshRes =
    folly::coro::blockingWait(mgmtdClient_->refreshRoutingInfo(/*force=*/false, "meta_server_startup"));
// 初始路由刷新失败会触发致命日志，无法走普通错误返回路径。
XLOGF_IF(FATAL, !mgmtdClientRefreshRes, "Failed to refresh initial routing info!");
```

</a>

Meta 在同类失败处使用致命日志。随后看 [KV 引擎选择](../../src/meta/service/MetaServer.cc#L178)，区分显式注入与按配置选择的后端。第 4 章专讲 FoundationDB 路径，不能把它的提交语义套给所有运行配置。

**[挂载侧先建立客户端会话 · FuseClients.cc L226–236](../../src/fuse/FuseClients.cc#L226)**

<a href="../../src/fuse/FuseClients.cc#L226">

```cpp
folly::coro::blockingWait(mgmtdClient->start(&client->tpg().bgThreadPool().randomPick()));
// 等待非强制路由刷新，刷新返回错误也继续尝试建立会话。
folly::coro::blockingWait(mgmtdClient->refreshRoutingInfo(/*force=*/false, "fuse_startup"));
// 会话建立重试耗尽则返回错误，不再继续创建存储客户端。
RETURN_ON_ERROR(establishClientSession(*mgmtdClient));

// 工厂按配置创建并启动存储实现，共用管理路由和后台执行器。
storageClient = storage::client::StorageClient::create(clientId,
                                                       fuseConfig.storage(),
                                                       *mgmtdClient,
                                                       &client->tpg().bgThreadPool().randomPick());
```

</a>

FUSE 此处调用刷新，紧跟着显式检查 establishClientSession。它把统一的管理客户端交给存储客户端。[挂载失败分支](../../src/fuse/FuseMainLoop.cc#L181) 与服务端自检相互独立。即使成功挂载，某条链没有可写目标仍可能使具体请求失败。

**[停机时反查依赖 · Components.cc L331–342](../../src/storage/service/Components.cc#L331)**

<a href="../../src/storage/service/Components.cc#L331">

```cpp
LOG_COMMAND(INFO, "Stop verifyWorker", verifyWorker.stopAndJoin());
// 等待重新同步任务结束，此时本地异步读仍可用。
LOG_COMMAND(INFO, "Stop resyncWorker", resyncWorker.stopAndJoin());
// 清除读均值回调，停止更新线程并关闭事件跟踪日志。
LOG_COMMAND(INFO, "Stop storageOperator", storageOperator.stopAndJoin());
// 转发重试由先前的停止标志控制，此收尾钩子本身不等待任务。
LOG_COMMAND(INFO, "Stop reliableForwarding", reliableForwarding.stopAndJoin());
// In-flight resync/forwarding tasks can still enqueue local reads while draining.
// 确认可能提交本地读的上游任务已收尾后再停异步读执行器。
LOG_COMMAND(INFO, "Stop aioReadWorker", aioReadWorker.stopAndJoin());
// 关闭普通转发和校验使用的通信器。
LOG_COMMAND(INFO, "Stop messenger", messenger.stopAndJoin());
```

</a>

先看哪些后台任务仍会发起传输，再看谁停止处理请求，最后才到 AIO、消息通道和 [执行池回收](../../src/storage/service/Components.cc#L361)。过早关掉下游可能让上游永远等不到完成。配置热更新走另外的控制入口，检查 [配置管理器](../../src/common/app/ConfigManager.cc#L31) 时不要把运行中更新与重新启动混为一谈。

## 重启演算　为什么第一次心跳要说自己离线？

同一台机器重新拉起，磁盘上的目标还在，管理服务可能也仍把它列为可服务。新进程还没有完成装配。沿这两个问题读启动循环，先看它向外报告什么，再看它要求外界已经忘掉什么。

**[起步时强制报告离线 · Components.cc L223–229](../../src/storage/service/Components.cc#L223)**

<a href="../../src/storage/service/Components.cc#L223">

```cpp
auto currentMap = targetMap.snapshot();
// 先将心跳内容强制设为离线，避免重启节点过早以旧状态重新加入链。
updateHeartbeatPayload(*currentMap, true);
// 等待管理客户端登记后台任务，start 不返回业务状态，也不等待首份路由到达。
folly::coro::blockingWait(mgmtdClient.load()->start(&executor));
// 首轮立即检查，之后反复发送心跳和读取路由，循环没有固定重试次数。
for (auto sleep = 0;; ++sleep) {
```

</a>

这里的 true 对应 [心跳的 offline 参数](../../src/storage/service/Components.cc#L478)。它覆盖发出的 localState，不会顺手把快照里的真实状态改掉。启动循环每次发送心跳、克隆最初取得的图，再拉取路由。下面是能让循环继续等待的精确条件。

**[逐个检查候选图的公开状态 · Components.cc L259–271](../../src/storage/service/Components.cc#L259)**

<a href="../../src/storage/service/Components.cc#L259">

```cpp
bool needWaiting = false;
// 遍历临时表中本机各目标，检查管理端公布的状态。
for (auto &[targetId, target] : copy->getTargets()) {
  // 服务中、同步中或等待中的任一状态都会阻止本轮启动放行。
  if (target.publicState == flat::PublicTargetState::SERVING ||
      target.publicState == flat::PublicTargetState::SYNCING ||
      target.publicState == flat::PublicTargetState::WAITING) {
    XLOGF(WARNING, "waiting for chain {} target {}", targetId, serde::toJsonString(target));
    // 记下需要重新轮询，避免跳出内层循环后误判完成。
    needWaiting = true;
    // 已找到阻塞目标，无需继续检查本轮其余目标。
    break;
  }
```

</a>

**换一个条件推演**　把本机表缩到只剩一个 LASTSRV，再换成 WAITING。前者不会置位 needWaiting，后者会让外层循环继续。两种情况都要把试装副本与稍后注册的正式回调分开。

对照[在副本上试装路由](../../src/storage/service/Components.cc#L242)，再回到[S1 服务入口](architecture.md#layer-s1)。

| 这一轮看到了什么 | 下一步 |
|---|---|
| 拉取失败，或候选图无法解析 | 继续下一轮，第二轮起会先等待一秒 |
| 目标 X 已离线，目标 Y 仍在 WAITING | Y 单独就能阻止退出 |
| 所有目标都避开这三种状态 | 从 [退出判断](../../src/storage/service/Components.cc#L274) 离开，继续装配后台任务和操作器 |

注意两个名字相近的函数。上面的循环位于 startMgmtdClient。后面的 [waitRoutingInfo](../../src/storage/service/Components.cc#L284) 才在正式目标图上设置回调、刷新并再发心跳。候选图通过检查只允许启动继续，具体目标何时可以服务还要沿[下一章的状态分组](02-routing.md)判断。

## 如果试装后的表里只剩 LASTSRV，这里怎样退出？

**[退出旧路由检查 · Components.cc L274–280](../../src/storage/service/Components.cc#L274)**

<a href="../../src/storage/service/Components.cc#L274">

```cpp
  if (!needWaiting) {
    // 退出外层循环后才能继续启动同步和巡检任务。
    break;
  }
}
// 此时通过的是旧状态检查，正式路由还要由后续步骤发布。
return Void{};
```

</a>

这个返回值只覆盖旧状态检查。后续安装回调和首次正式刷新仍各有失败出口。

## 顺着源码复盘

复盘顺序为 Server::start → StorageServer::beforeStart → Components::startMgmtdClient → TargetMap → 服务组。再切到 FuseClients，记录会话建立和路由获取各自的返回值。

**自测**　若路由 RPC 成功但无法装入目标图，应该先看哪里？从候选副本的 updateRouting 和紧接的错误分支往回找，挂载是否成功无法回答这个问题。

**关联阅读**　[02　一条链的路由如何传到客户端？](02-routing.md)　·　[回到 Storage](architecture.md#role-s)

上一篇 [总图](README.md)　·　[目录](README.md)　·　下一篇 [02 路由与心跳](02-routing.md)
