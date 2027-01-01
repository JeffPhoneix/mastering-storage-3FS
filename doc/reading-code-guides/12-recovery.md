# 12　掉线副本如何重新进入服务链？

上一篇 [11 共享内存](11-usrbio.md)　·　[目录](README.md)　·　下一篇 [13 删除与迁移](13-reclaim.md)

[交接依据](architecture.md#arrows)　/　[G Mgmtd 详图](images/role-G.svg)　/　[G2 路由决策](architecture.md#layer-g2)　｜　相关角色　[Storage](architecture.md#role-s)

[![3FS 系统定位 · Mgmtd](images/loc-12.svg)](images/loc-12.svg)

回到链 11。假设新加入的目标缺少文件块 0，又留着已在源端删除的旧块。重新上线只能证明它可通信，读者还需要知道它是否完整、是否属于此轮链配置。

[![G2 路由决策 · 心跳报告的本地状态是哪一种](images/12-recovery.svg)](images/12-recovery.svg)

沿旧 SYNCING 组读这次转换。存储节点报告本地进度，Mgmtd 据此计算公开状态，客户端还要取得新快照。三处观察到的状态可以暂时不同。

从[选择同步协议](../../src/storage/sync/ResyncWorker.cc#L380)进入。关键判断见[管理端将同步目标推进为服务目标](../../src/mgmtd/service/updateChain.cc#L80)。01 的配置来自第 2 章。02–04 在有序范围内比较，05–07 决定何时可被重新选择。先看开启分页的路径，最后看旧协议的回退门槛。

## 01–03　两端每页大小不同，怎么比较？

**[选择同步协议 · ResyncWorker.cc L380–390](../../src/storage/sync/ResyncWorker.cc#L380)**

<a href="../../src/storage/sync/ResyncWorker.cc#L380">

```cpp
if (config_.enable_paged_sync()) {
  // 分页路径借用退出标志，可把资源忙反馈给统一清理动作。
  auto result = co_await handlePagedSync(vChainId, retryWithoutDelay);
  // 仅允许明确的接口不支持信号进入整表路径，成功或其他错误原样结束。
  if (result || result.error().code() != RPCCode::kInvalidMethodID) {
    co_return result;
  }
  XLOGF(INFO, "chain {} source or successor does not support paged sync, use syncStart", vChainId);
}
// 未启用分页或首次探测不支持时，仍在当前链占用下读取整表。
co_return co_await handleLegacySync(vChainId, retryWithoutDelay);
```

</a>

开关允许时先走分页。普通错误直接传回，只有特定的不支持方法错误能到旧协议入口。[校验远端页](../../src/storage/sync/ResyncWorker.cc#L573) 对照 begin 与上界，不能按“本地第七页等于远端第七页”比较。

**[只在本地出现的块 · ResyncWorker.cc L631–639](../../src/storage/sync/ResyncWorker.cc#L631)**

<a href="../../src/storage/sync/ResyncWorker.cc#L631">

```cpp
if (remoteIndex == remoteEnd || (localIndex < local.entries.size() &&
                                 compareSyncChunkIds(local.entries[localIndex].chunkId.data(),
                                                     remote.entries[remoteIndex].chunkId.data()) < 0)) {
  // 只消费本地记录并安排整块补写，保留较大的远端键继续比较。
  pending.emplace_back(std::move(local.entries[localIndex++].chunkId), UpdateType::WRITE);
  // 将单边缺失与同名块版本差异分开统计。
  ++stats.remoteMissCount;
  // 累计本轮已规划的补写数量。
  ++writeCount;
```

</a>

同一覆盖范围内，远端用尽或本地标识更小，说明当前本地项没有对应的远端项。把块 0 加入 WRITE，推进本地游标。若两端切页不同，必须看 [当前页的覆盖边界](../../src/storage/sync/ResyncWorker.cc#L621)，否则会把下一页的块误判成缺失。

**[只在远端出现的块 · ResyncWorker.cc L641–648](../../src/storage/sync/ResyncWorker.cc#L641)**

<a href="../../src/storage/sync/ResyncWorker.cc#L641">

```cpp
} else if (localIndex == local.entries.size() ||
           compareSyncChunkIds(remote.entries[remoteIndex].chunkId.data(),
                               local.entries[localIndex].chunkId.data()) < 0) {
  // Only declare a remote ID absent after the local page has covered it.
  // 只消费远端记录并计划删除，实际执行前还会在源块锁下核实。
  pending.emplace_back(std::move(remote.entries[remoteIndex++].chunkId), UpdateType::REMOVE);
  // 删除候选单独计数，不计入后继缺块。
  ++removeCount;
```

</a>

反过来，追赶目标保有源侧没有的旧项，应安排 REMOVE。若只复制缺失数据而从不删除旧项，被删除的内容可能在副本重新提供读取后再次出现。删除判断只对本次确认的范围和目标成立。

## 04　同名块一定相同吗？

**[比较元数据后选择动作 · ResyncWorker.cc L654–666](../../src/storage/sync/ResyncWorker.cc#L654)**

<a href="../../src/storage/sync/ResyncWorker.cc#L654">

```cpp
const auto decision = compareSyncChunks(target, vChainId, localMeta, remoteMeta, heavyFullSync, stats);
// 严重冲突不能继续发送本子页已积累的动作。
if (decision == SyncDecision::Fatal) {
  // 发送前在源端复核路由，下线请求未带链版本，接收端只按目标号定位。
  CO_RETURN_ON_ERROR(checkTarget());
  // 构造针对本轮接收目标的管理请求。
  OfflineTargetReq offlineReq;
  // 下线对象固定为扫描时的后继编号。
  offlineReq.targetId = destinationId;
  // 强制标志允许接收方跳过最后一个在线目标的下线保护。
  offlineReq.force = true;
  // 等待下线请求结果，失败时优先传回该错误。
  CO_RETURN_ON_ERROR(co_await components_.syncMessenger.offlineTarget(addresses, offlineReq, &options));
```

</a>

相同标识时进入 compareSyncChunks。严重分歧先复核目标并请求下线，还有 [重新校验与补写](../../src/storage/sync/ResyncWorker.cc#L671) 等路径。[按批转发](../../src/storage/sync/ResyncWorker.cc#L490) 前复查目标，等每一批结果再清空 pending。更小的批次减少占用，却增加往返和检查次数。

## 05–07　谁能宣告恢复完成？

**[完成通知需要两层成功 · ResyncWorker.cc L708–717](../../src/storage/sync/ResyncWorker.cc#L708)**

<a href="../../src/storage/sync/ResyncWorker.cc#L708">

```cpp
CO_RETURN_ON_ERROR(checkTarget());
// 完成通知按版本化链号定位接收方。
SyncDoneReq done;
done.vChainId = vChainId;
// 等待后继将本地状态发布为 UPTODATE，公开服务状态仍由路由决定。
auto response = co_await components_.syncMessenger.syncDone(addresses, done);
// 先检查通信和远端方法执行是否成功。
CO_RETURN_ON_ERROR(response);
// 后继发布成功后将 lengthInfo 置为零，这里检查的是结果是否成功。
CO_RETURN_ON_ERROR(response->result.lengthInfo);
```

</a>

本地覆盖范围走完后再核目标。RPC 有响应还不够，响应内的 lengthInfo 也必须成功。若回包丢失，目标可能已推进而发起方仍得到错误，下一次查看双方状态时必须带上具体链版本。

**[目标本地写入 UPTODATE · TargetMap.cc L383–384](../../src/storage/service/TargetMap.cc#L383)**

<a href="../../src/storage/service/TargetMap.cc#L383">

```cpp
target->localState = flat::LocalTargetState::UPTODATE;
return Void{};
```

</a>

从 [接收 RPC](../../src/storage/service/StorageOperator.cc#L3911) 进入 [目标图发布检查](../../src/storage/service/TargetMap.cc#L1279)，过期请求会被拒绝。这里修改 localState。此时没有证据说明其他客户端已接收新路由。

**[管理端将同步目标推进为服务目标 · updateChain.cc L80–93](../../src/mgmtd/service/updateChain.cc#L80)**

<a href="../../src/mgmtd/service/updateChain.cc#L80">

```cpp
for (const auto &ti : oldTargetsByPs[PS::SYNCING]) {
  // 只有同步成员报告 UPTODATE 才走这条完成路径。
  if (ti.localState == LS::UPTODATE) {
    // 即使原服务副本全部失效，已追平的同步副本也能接替，稍后会撤销暂留的 LASTSRV。
    dispatch(newTargetsByPs, ti, PS::SERVING, "");
  // 仅报告 ONLINE 说明仍需同步来源。
  } else if (ti.localState == LS::ONLINE) {
    // 检查前面各组是否已经选出服务成员。
    if (!newTargetsByPs[PS::SERVING].empty()) {
      // 有来源时维持同步角色，后面的等待者不能再占此位置。
      dispatch(newTargetsByPs, ti, PS::SYNCING, "Has SERVING");
    } else {
      // 失去来源时退回等待，避免安排没有服务前驱的同步。
      dispatch(newTargetsByPs, ti, PS::WAITING, "No SERVING");
```

</a>

管理端取得本地上报后，原先的 SYNCING 目标在 UPTODATE 条件下进入 SERVING。若只有 ONLINE，还要看链上有无其他服务者。更新后的视图仍需经 [客户端发布](../../src/client/mgmtd/MgmtdClient.cc#L1679)，读请求才可能使用新目标。

**换一个条件推演**　把时间停在本地写入 UPTODATE 以后、管理端收到心跳以前。此时旧路由仍可能把目标列为 SYNCING。再往前走到客户端采用新快照，才能解释下一笔读会选谁。

对照[目标本地写入 UPTODATE](../../src/storage/service/TargetMap.cc#L383)，再回到[G2 路由决策](architecture.md#layer-g2)。

## 兼容分支　能否在运行中切回旧协议？

**[保留已经取得的进展边界 · ResyncWorker.cc L723–728](../../src/storage/sync/ResyncWorker.cc#L723)**

<a href="../../src/storage/sync/ResyncWorker.cc#L723">

```cpp
auto result = co_await run();
// 非首次扫描产生的方法不存在错误不能泄漏为整表回退信号。
if (!result && result.error().code() == RPCCode::kInvalidMethodID && !allowLegacyFallback) {
  // 复查、转发或完成通知报方法不存在时，本轮可能已有修复生效，不能再从整表开始。
  result = makeError(StorageCode::kSyncSendStartFailed, "unsupported RPC after starting paged sync");
}
```

</a>

[第一张远端页](../../src/storage/sync/ResyncWorker.cc#L560) 就不支持方法，和中途方法消失有不同处理。内部会按是否仍允许回退转换错误，外层才决定要不要调用 handleLegacySync。避免在未知进度上无条件展开第二套同步协议。

## 两层兼容选择　整表同步里还会调用 syncScan 吗？

会。先决定本轮用分页扫描还是整表同步，遇到需要复查的单个块时还要再选一次查询方法。两处都可能遇到 kInvalidMethodID，但可接受的退路不同。

**[单块复查何时切换方法 · ResyncWorker.cc L1444–1458](../../src/storage/sync/ResyncWorker.cc#L1444)**

<a href="../../src/storage/sync/ResyncWorker.cc#L1444">

```cpp
if (page) {
  // 核验覆盖进度、键序及范围，单键区间内至多能有一条合法记录。
  CO_RETURN_ON_ERROR(validateSyncChunkPage(*page, req.begin, req.upperBound));
  // 通过校验的空页才表示此刻后继没有该块。
  if (page->entries.empty()) co_return std::nullopt;
  // 移出唯一候选，避免返回指向临时页的引用。
  co_return std::move(page->entries.front());
}
// 仅整表探测遇到方法不存在可换接口，分页复查或其他失败都必须上抛。
if (method != RecheckMethod::ProbeSyncScan || page.error().code() != RPCCode::kInvalidMethodID) {
  // 保留扫描失败原因，不把超时等错误误解为后继缺块。
  co_return makeError(std::move(page.error()));
}
// 把兼容方式写回本轮共享变量，后续候选直接使用旧查询。
method = RecheckMethod::QueryChunk;
```

</a>

| 发起复查的路径 | 初始方法 | 遇到不支持的方法 |
|---|---|---|
| [分页同步](../../src/storage/sync/ResyncWorker.cc#L412) | SyncScan | 将错误交回本轮，不就地改成 queryChunk |
| [整表同步](../../src/storage/sync/ResyncWorker.cc#L1024) | ProbeSyncScan | 改为 QueryChunk，后面的复查沿用旧查询 |

假设整表路径第一次复查成功，第二次复查遇到不支持的方法。成功分支直接返回条目，未改变探测模式，第二次仍有机会切换。切换后还要看 [空块标识的限制](../../src/storage/sync/ResyncWorker.cc#L1463)。反过来，已经成功取得分页结果后扫描方法消失，不能把“后续失败”解释成“从未进行过分页”。

重新加入链时还要再检查一次历史。[目标重载时保留的离线版本](../../src/storage/service/TargetMap.cc#L333) 在 [离线转同步的检查](../../src/storage/service/TargetMap.cc#L687) 中起作用。假定链 17 的离线决定在版本 8 作出，即使重载后当前报告版本归零，版本 7 和 8 也不能让它开始同步。版本 9 仅通过版本比较，还需满足链身份、本地状态和存储对象等条件。

## 顺着源码复盘

复盘时把链版本、begin、coveredEnd、pending、localState 和 publicState 各写一列。让目标同时缺一块、多一块，手动推进两个游标，确认各自何时前进。

**自测**　看到 syncDone 成功是否可以立即定向读这个目标？仍需查看管理端公开状态和读客户端实际持有的快照。

**关联阅读**　[02　一条链的路由如何传到客户端？](02-routing.md)　·　[回到 Mgmtd](architecture.md#role-g)

上一篇 [11 共享内存](11-usrbio.md)　·　[目录](README.md)　·　下一篇 [13 删除与迁移](13-reclaim.md)
