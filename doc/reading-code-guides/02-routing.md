# 02　一条链的路由如何传到客户端？

上一篇 [01 启动与注册](01-boot.md)　·　[目录](README.md)　·　下一篇 [03 打开文件](03-namespace.md)

客户端拿到链号 17，不能据此直接发包。它还要知道此刻哪些目标属于这条链，谁可以接写，以及这份判断对应哪个版本。下面把一份心跳沿管理面追到客户端。

![路由快照从哪里来](images/02-routing.svg)

01 和 02 是状态生产侧，03 至 04 是快照发布侧，05 至 06 在客户端本地完成。图中的快照是数据结构，取链号无需为每个块远程请求管理服务。

## 01　谁有权改变路由？

**[租约变化先进入引导阶段 · MgmtdLeaseExtender.cc L437–443](../../src/mgmtd/background/MgmtdLeaseExtender.cc#L437)**

<a href="../../src/mgmtd/background/MgmtdLeaseExtender.cc#L437">

```cpp
leaseInfo.lease = newLease;
// 本机接任或重试装载时先标为不可用，观察到远端主节点无需本地装载。
leaseInfo.bootstrapping = newLease.primary.nodeId == state.selfId() && leaseChanged;
// 在移交租约副本前保存本轮是否需要执行装载的决定。
bool bootstrapping = leaseInfo.bootstrapping;
// 独立原子发布租约槽，普通续租不排队等待路由写锁。
state.storeLease(std::move(leaseInfo));
```

</a>

新租约指向自己且发生变化时进入 bootstrapping。沿 [装载新任期](../../src/mgmtd/background/MgmtdLeaseExtender.cc#L464) 追到清除引导标记。存储端可以继续报告心跳，而管理端仍在恢复全局视图。[后台链更新](../../src/mgmtd/background/MgmtdChainsUpdater.cc#L135) 还需主节点身份，避免多个进程各自决定链顺序。

**[把存储心跳写入路由状态 · HeartbeatOperation.cc L468–471](../../src/mgmtd/ops/HeartbeatOperation.cc#L468)**

<a href="../../src/mgmtd/ops/HeartbeatOperation.cc#L468">

```cpp
if (hb.type() == flat::NodeType::STORAGE) {
  // 重建该节点的孤立目标索引，并按链版本过滤更新已知目标的状态和位置。
  data.routingInfo.localUpdateTargets(nodeId, hb.asStorage().targets, state.config_);
}
```

</a>

先检查 [心跳版本推进](../../src/mgmtd/ops/HeartbeatOperation.cc#L393)，再区分节点级与目标级更新。一台机器可能仍可上报，但其某块盘已经退出。只记录整机状态会丢掉这层差异。

**[按目标计算超时候选 · MgmtdHeartbeatChecker.cc L80–90](../../src/mgmtd/background/MgmtdHeartbeatChecker.cc#L80)**

<a href="../../src/mgmtd/background/MgmtdHeartbeatChecker.cc#L80">

```cpp
for (const auto &[tid, ti] : ri.getTargets()) {
  // 按目标自身的编号查热记录，不能用节点时间代替。
  auto *h = state.hotData_.findTarget(tid);
  // 记录缺失时同样以默认时间点作为比较基准。
  auto targetSteadyTs = h ? h->getSteadyTs() : SteadyTime{};
  // 跳过已经离线的目标，仅对其余目标检查是否超过失效间隔。
  if (ti.base().localState != flat::LocalTargetState::OFFLINE &&
      targetSteadyTs + heartbeatFailInterval < steadyNow) {
    // 保存需要置为离线的目标，暂不改动链中的公开状态。
    candidateTargetIds.push_back(tid);
  }
```

</a>

用单调时间与失败间隔比较。加入候选集和最终离线之间还有后续复核，不能把扫描瞬间当作所有客户端的切换时刻。过短的间隔会把瞬时延迟放大为频繁切换，过长则延长访问旧目标的窗口。

## 02　失去服务副本后，谁能接替？

**[最后服务副本的特殊地位 · updateChain.cc L62–72](../../src/mgmtd/service/updateChain.cc#L62)**

<a href="../../src/mgmtd/service/updateChain.cc#L62">

```cpp
for (const auto &ti : oldTargetsByPs[PS::LASTSRV]) {
  // 只有尚无可服务成员时才允许旧 LASTSRV 恢复服务。
  if (newTargetsByPs[PS::SERVING].empty()) {
    // 恢复来源已在线或已追平时可直接接管服务。
    if (ti.localState == LS::ONLINE || ti.localState == LS::UPTODATE) {
      // 选中后后续 LASTSRV 将看到非空服务组。
      dispatch(newTargetsByPs, ti, PS::SERVING, "first LASTSRV");
    } else {
      // 尚不能接管时先保留恢复资格，待所有组处理完再决定是否撤销。
      dispatch(newTargetsByPs, ti, PS::LASTSRV, "following LASTSRVs");
    }
```

</a>

先处理原有 SERVING 集合，再考察 LASTSRV。没有可服务目标时，只在本地状态满足要求时选回一个。若已有服务者，这一分组走另一条分支。保存来源信息让管理端能区分曾参与最后服务的副本与任意刚上线的盘。重同步晋升见第 12 章。

## 03–04　空响应表示集群空了吗？

**[版本相同省去整图 · MgmtdData.cc L131–138](../../src/mgmtd/service/MgmtdData.cc#L131)**

<a href="../../src/mgmtd/service/MgmtdData.cc#L131">

```cpp
const auto &info = routingInfo;
// 调用方应当已在这份快照上完成版本上界检查。
assert(version <= info.routingInfoVersion);
// 同版直接回答无变化，即使热字段已刷新也不重建。
if (version == info.routingInfoVersion) {
  // 响应中空指针让客户端沿用已有路由内容。
  return nullptr;
}
```

</a>

请求带已知版本。相等时返回空指针，落后时才需要生成或复用服务端缓存。对照 [管理 RPC 桩](../../src/stubs/mgmtd/MgmtdServiceStub.cc#L62)，区分 RPC 失败与成功返回但没有变化。

**[客户端发布新包装对象 · MgmtdClient.cc L1677–1679](../../src/client/mgmtd/MgmtdClient.cc#L1677)**

<a href="../../src/client/mgmtd/MgmtdClient.cc#L1677">

```cpp
auto ri = std::make_shared<RoutingInfo>(newRoutingInfo ? newRoutingInfo : curRoutingInfo, SteadyClock::now());
// 先以释放语义发布完整对象，回调中重新读取也能看到已发布路由。
routingInfo_.store(ri, std::memory_order_release);
```

</a>

没带新图时复用旧内容并刷新时间。release 发布与 [acquire 读取](../../src/client/mgmtd/MgmtdClient.cc#L1058) 配对。切换主节点期间，[引导期检查](../../src/client/mgmtd/MgmtdClient.cc#L1664) 在配置允许的条件下可以保留已有完整视图。首次启动无旧图时不能靠这一招。

## 05–06　怎样从布局取到链号？

**[链表索引从一开始 · RoutingInfo.cc L45–54](../../src/fbs/mgmtd/RoutingInfo.cc#L45)**

<a href="../../src/fbs/mgmtd/RoutingInfo.cc#L45">

```cpp
const auto *table = getChainTable(tid, tv);
// 缺表或缺版本时无法解释位置，文件层据此返回路由未就绪。
if (!table) return std::nullopt;

// 表位置从一开始，先拒绝零可避免无符号减一回绕。
if (index == 0) return std::nullopt;
// 先转成零基下标再按表长循环，取模依赖 SetChainTable 拒绝空链号列表。
index = (index - 1) % table->chains.size();
// 取出该位置存放的真实链号，此步无需读取成员或判断是否有目标正在服务。
return table->chains[index];
```

</a>

普通表引用由表号、版本和索引组成。四条链按 11、17、23、29 排列时，索引 2 和 6 都指向 17。零索引无效。另看 [直接链号分支](../../src/fbs/mgmtd/RoutingInfo.cc#L39)，表号和版本都为零时直接解释 index。随后用 [getChain](../../src/fbs/mgmtd/RoutingInfo.cc#L58) 找链信息。不要把表下标当成副本编号。

## 顺着源码复盘

复盘时并排写下 hbVersion、routingInfoVersion、tableVersion 和 chainVer。前两个分别限制心跳与整图的新旧，后两个用于还原文件布局和检查当前链配置。

**自测**　旧客户端带着相同快照版本刷新，结果为空，该不该清空路由？看构造 RoutingInfo 的条件表达式，沿旧指针分支读到原子发布。

上一篇 [01 启动与注册](01-boot.md)　·　[目录](README.md)　·　下一篇 [03 打开文件](03-namespace.md)
