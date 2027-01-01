# 13　删除、目录回收与迁移何时真正结束？

上一篇 [12 重同步](12-recovery.md)　·　[目录](README.md)　·　下一篇 [14 纠删编码](14-ec.md)

[交接依据](architecture.md#arrows)　/　[M Meta 详图](images/role-M.svg)　/　[M4 后台清理](architecture.md#layer-m4)　｜　相关角色　[Migration](architecture.md#role-t)

[![3FS 系统定位 · Meta](images/loc-13.svg)](images/loc-13.svg)

文件从目录里消失时，存储节点未必已经释放数据。反过来，迁移产生第二套副本时，用户也不应该看见两个名字。把名字、可达数据和物理空间分三栏，追踪它们何时分离。

[![M4 后台清理 · 收齐结果时管理器是否正在停止](images/13-reclaim.svg)](images/13-reclaim.svg)

把删除结果和队列记录分成两本账。批内操作已经结束时，旧队列项仍可能存在，必须再追到失败项移交与旧记录擦除。

先看[从前台操作移交清理](../../src/meta/store/ops/Remove.cc#L291)。关键判断见[收齐删除结果后先检查停机](../../src/meta/components/GcQueues.cc#L1688)。01–05 走需要后台清理的删除分支。后半章对照迁移的三个持久状态，不能把迁移当成先删再建。二者共同约束是禁止过早丢失定位旧数据的依据。

## 01–02　为什么先把回收责任交给队列？

**[从前台操作移交清理 · Remove.cc L291–293](../../src/meta/store/ops/Remove.cc#L291)**

<a href="../../src/meta/store/ops/Remove.cc#L291">

```cpp
auto result = co_await gcManager().removeEntry(txn, entry, inode, gcInfo, ts);
// 摘名、节点写回或入队失败都会阻止本轮删除提交。
CO_RETURN_ON_ERROR(result);
```

</a>

[不跟随最后一个符号链接](../../src/meta/store/ops/Remove.cc#L87) 关联的是名字本身。某些 [普通空目录](../../src/meta/store/ops/Remove.cc#L233) 能直接在事务中删除。需要延迟处理时，入口把事务、目录项、inode、来源信息一起交给管理器。[目录入队](../../src/meta/components/GcQueues.cc#L795) 还会区分对象目录和普通目录。

**[目录任务记住已处理前缀 · GcDirectoryTask.cc L1278–1282](../../src/meta/components/GcDirectoryTask.cc#L1278)**

<a href="../../src/meta/components/GcDirectoryTask.cc#L1278">

```cpp
auto &cursor = result_.stack[index].cursor;
// 用连续前缀最后一项的名称作候选边界。
const auto &name = page.entries[end - 1].name;
// 重新从头读取可能看到更小的名称，游标只向前移动。
if (cursor < name) cursor = name;
```

</a>

深目录不能假定一次事务就能扫完。各层有自己的 cursor。[遍历推进](../../src/meta/components/GcDirectoryTask.cc#L1286) 与 [拆分范围](../../src/meta/components/GcDirectoryTask.cc#L780) 一起看，当前页末尾并不等于子树已经清空。这里的游标描述任务内部进度，别把每次赋值都理解成一次持久化。

## 03–05　删除部分成功如何收尾？

**[携带文件信息删除块 · GcQueues.cc L1672–1675](../../src/meta/components/GcQueues.cc#L1672)**

<a href="../../src/meta/components/GcQueues.cc#L1672">

```cpp
co_return co_await manager_.fileHelper_->remove(*manager_.pickStorageClient(),
                                                file,
                                                manager_.config_.gc().retry_remove_chunks(),
                                                manager_.config_.gc().remove_chunks_batch_size());
```

</a>

执行者调用 FileHelper 并传递重试与批量上限。再追 [FileOperation 调用点](../../src/meta/components/FileHelper.cc#L383)。对于第 6 章的文件，两段分别属于链 11 与 17，单凭路径字符串无法找回这些块。

**[把失败子集转入重试 · GcQueues.cc L1698–1710](../../src/meta/components/GcQueues.cc#L1698)**

<a href="../../src/meta/components/GcQueues.cc#L1698">

```cpp
for (size_t i = 0; i < results.size(); ++i) {
  // 成功项不进入重试集合，即使实际删除数为零也算成功。
  if (results[i]) continue;
  XLOGF(ERR, "GC file {} failed: {}", batch.files[i].id, results[i].error());
  // 复制失败描述符，后续重试无需恢复已删除的 inode。
  failed.files.push_back(batch.files[i]);
}
// 把失败子集入队和整批源键清除合并为一次可重放交接。
CO_RETURN_ON_ERROR(co_await finish(entry, [&](IReadWriteTransaction &txn) -> CoTryTask<void> {
  // 全部成功时不生成空批次，交接只需清除源键。
  if (!failed.files.empty()) CO_RETURN_ON_ERROR(co_await retry(txn, Payload{failed}));
  co_return Void{};
}));
```

</a>

批量执行后保留原始下标。正常完成收尾事务后，后续只重试失败的子集。finish 的事务回调组合本轮收尾和下轮登记。若在这两步中间独立提交，进程退出时就可能漏记失败文件。

## 迁移对照　为什么要保留两套布局？

**[建立 MIGRATING 状态 · StartMigration.cc L78–82](../../src/meta/store/ops/StartMigration.cc#L78)**

<a href="../../src/meta/store/ops/StartMigration.cc#L78">

```cpp
auto nextLayoutVersion = ((uint32_t)inode->asFile().layout.version + 1) % std::numeric_limits<int16_t>::max();
// 提交后普通和批量打开路径看到 MIGRATING 都会拒绝非只读打开。
inode->asFile().secondaryLayoutStatus = SecondaryLayoutStatus::MIGRATING;
// 在 inode 的副本上补全目标布局，保留原请求供事务重试使用。
inode->asFile().secondaryLayout = req_.layout;
```

</a>

迁移请求先检查 [已有辅助布局](../../src/meta/store/ops/StartMigration.cc#L59) 和文件是否允许迁移。新布局使用不同的版本，普通文件写入还要看 [迁移期间的打开限制](../../src/meta/store/ops/Open.cc#L230)。源块和目的块由不同布局定位，不能只凭相同 inode、偏移判断两者相同。

**[复制后校验数量和内容摘要 · CopyTask.cc L199–201](../../src/migration/worker/CopyTask.cc#L199)**

<a href="../../src/migration/worker/CopyTask.cc#L199">

```cpp
auto copyRes = co_await storageClient_.batchCopy(copyIOs, userInfo_);
// 只检查批调用结果，客户端另行收集的逐项失败未在此读取。
CO_RETURN_AND_LOG_ON_ERROR(copyRes);
```

</a>

[组装源区间](../../src/migration/worker/CopyTask.cc#L143) 时保留源版本、块内偏移和长度。目的端块长变化时，一段源数据的边界不一定正好落在目的块边界。批量复制返回后还有 [数量检查](../../src/migration/worker/CopyTask.cc#L217) 和 [校验值比较](../../src/migration/worker/CopyTask.cc#L228)。不通过就不会顺着这条路径调用 completeMigration。

**[切换为 STALE · CompleteMigration.cc L70–74](../../src/meta/store/ops/CompleteMigration.cc#L70)**

<a href="../../src/meta/store/ops/CompleteMigration.cc#L70">

```cpp
inode->asFile().secondaryLayoutStatus = SecondaryLayoutStatus::STALE;
// 连同版本和链映射一起交换，默认寻址转向目标，CleanupTask 仍可按副布局找到源块。
std::swap(inode->asFile().secondaryLayout.value(), inode->asFile().layout);
// 一次写回条带范围、状态和两套布局，校验或写入失败时不返回切换成功。
CO_RETURN_ON_ERROR(co_await inode->store(txn));
```

</a>

交换后，旧主布局仍然可由 secondaryLayout 找到。若此时进程停止，后续清理依然知道旧数据在哪里。把复制与切换合成前台长事务会延长持有时间，而分阶段方案需要额外空间、持久状态和重入检查。

**[清理前再次检查 · CleanupTask.cc L61–66](../../src/migration/worker/CleanupTask.cc#L61)**

<a href="../../src/migration/worker/CleanupTask.cc#L61">

```cpp
XLOGF(INFO, "Verified checksums of src/dst chunks of file {}: {}", fileInSync, dstChunkChecksum);

// 元数据服务复查过期状态后清空副布局并存回 inode，此调用不直接删除物理块。
auto removeLayoutRes = co_await metaClient_.removeSecondLayout(userInfo_, fileInSync.inodeId);
// 远端报错时将该文件交给批次记为清理失败。
CO_RETURN_AND_LOG_ON_ERROR(removeLayoutRes);
```

</a>

清理任务从 [STALE 前提](../../src/migration/worker/CleanupTask.cc#L22) 出发，分别列出布局并比较校验值。这里调用的是元数据接口。要判断设备是否释放空间，还得找实际的块删除和分配器行为。

**[撤销旧布局指针 · RemoveSecondLayout.cc L53–59](../../src/meta/store/ops/RemoveSecondLayout.cc#L53)**

<a href="../../src/meta/store/ops/RemoveSecondLayout.cc#L53">

```cpp
inode->asFile().secondaryLayoutStatus = SecondaryLayoutStatus::INVALID;
// 直接重置可选值，无需解引用旧映射，保留切换后的主布局和版本。
inode->asFile().secondaryLayout = std::nullopt;
// 将两处变更写到同一个 inode 键，失败时交由驱动判断是否重试。
CO_RETURN_ON_ERROR(co_await inode->store(txn));
// 客户端收到成功后，CleanupTask 在汇总批次时另记 Cleaned，物理块是否释放不在响应中。
co_return RemoveSecondLayoutRsp();
```

</a>

状态为 INVALID 且辅助布局为空，随后写回 inode。这个片段能证明旧布局不再由此字段引用，无法单独证明所有设备都已完成物理回收。

## A 已删，B 失败，重启后会再看到谁？

把结果数组写成 [成功，失败]，然后在三个地方暂停阅读。这里假定没有另一位执行者改动队列。光看删除 RPC 的回包，三个位置的答案完全一样。队列里的内容却可能不同。

[![何时可以忘掉已经成功的文件 A](images/13-cases.svg)](images/13-cases.svg)

**[收齐删除结果后先检查停机 · GcQueues.cc L1688–1694](../../src/meta/components/GcQueues.cc#L1688)**

<a href="../../src/meta/components/GcQueues.cc#L1688">

```cpp
auto results = co_await folly::coro::collectAllWindowed(std::move(tasks), window);
// Shutting down: leave the batch in its queue. A restart re-runs it and chunk removal is
// idempotent, whereas deferring it here would delay the retry by retry_delay.
// 停机时保留原批次，已删的块允许重启后再次尝试删除。
if (manager_.stop_) co_return Void{};
// 新批次只收集本轮未成功的文件。
GcFileBatch failed;
```

</a>

**换一个条件推演**　让进程在收齐结果后立即停机。此时看到普通返回值也不能断言旧队列项已删除。继续执行时还要查旧项存在性、交接和擦除事务。布局迁移另有状态条件，不复用这个完成标志。

对照[把失败子集转入重试](../../src/meta/components/GcQueues.cc#L1698)，再回到[M4 后台清理](architecture.md#layer-m4)。

| 暂停位置 | 队列中可以找到的文件 | 依据 |
|---|---|---|
| 收齐结果时已要求停机 | 原批次 A、B | 尚未筛选失败项就返回 |
| 已在内存里选出 B，收尾事务尚未提交 | 原批次 A、B | 其他事务读不到未提交的交接 |
| 交接和移除原项的事务成功提交 | 仅重试 B | [登记失败项](../../src/meta/components/GcQueues.cc#L1708) 和移除旧项共用事务 |

**[收尾函数的正常返回有几种来源 · GcQueues.cc L1628–1635](../../src/meta/components/GcQueues.cc#L1628)**

<a href="../../src/meta/components/GcQueues.cc#L1628">

```cpp
  if (!*present) co_return Void{};
  // 回调在同一事务内登记后继或更新墓碑，失败时不清源。
  CO_RETURN_ON_ERROR(co_await handoff(txn));
  // 清除这一个版本的源任务，与回调写入一起提交。
  co_return co_await erase(txn, entry);
});
// 已确认提交或收到停机信号都结束等待，后者可能仍留有源任务。
if (result || manager_.stop_) co_return Void{};
```

</a>

旧项已经消失时不会再登记一次。停机也能让函数结束，因此仅凭返回成功，不能断言本轮完成了交接。排查重复删除时，先找旧队列项和重试项，再去查 A 的两次调用。

迁移里也有类似的误判。设第一次切换已经提交，回复却丢了。[交换两套布局并标记 STALE](../../src/meta/store/ops/CompleteMigration.cc#L70) 后，下一次进入同一操作时会发生什么？

**[重新进入时先检查迁移状态 · CompleteMigration.cc L47–52](../../src/meta/store/ops/CompleteMigration.cc#L47)**

<a href="../../src/meta/store/ops/CompleteMigration.cc#L47">

```cpp
if (inode->asFile().secondaryLayoutStatus != SecondaryLayoutStatus::MIGRATING) {
  // 若上次提交结果未知，重试读到 STALE 会返回 kMigrationFailed，驱动不会重放上次的成功响应。
  co_return makeError(
      MetaCode::kMigrationFailed,
      fmt::format("{} is not migrating, status {}", inode->id, int(inode->asFile().secondaryLayoutStatus)));
}
```

</a>

第二次会在交换前返回错误。要判断第一次是否生效，得核对当前主布局版本和辅助布局状态。再往后，[清理查询](../../src/migration/worker/CleanupTask.cc#L142) 同时列出 Copied 和 CleanFailed，[加入本轮清理列表](../../src/migration/worker/CleanupTask.cc#L159) 却只选早于时间界限的 Copied。看到 CleanFailed 出现在查询条件中，还不能据此承诺下一轮会自动重试。

## 顺着源码复盘

复盘删除时按 removeEntry → transfer → 文件任务 → failed.files → finish。复盘迁移时按 INVALID → MIGRATING → STALE → INVALID，记录每步主布局和辅助布局分别指向哪一份数据。

**自测**　块复制已经成功，进程在交换之前退出，新打开的文件应按哪份布局理解？先读仍持久化的主布局，不能用后台复制成功替代切换提交。

**关联阅读**　[03　打开一个文件时，路径怎样变成可写的 inode？](03-namespace.md)　·　[回到 Meta](architecture.md#role-m)

上一篇 [12 重同步](12-recovery.md)　·　[目录](README.md)　·　下一篇 [14 纠删编码](14-ec.md)
