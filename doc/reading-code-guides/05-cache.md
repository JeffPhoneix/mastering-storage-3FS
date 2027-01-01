# 05　怎样判断缓存里的元数据还能用？

上一篇 [04 事务重试](04-transactions.md)　·　[目录](README.md)　·　下一篇 [06 跨块寻址](06-layout.md)

[交接依据](architecture.md#arrows)　/　[M Meta 详图](images/role-M.svg)　/　[M3 校验端](architecture.md#layer-m3)　｜　相关角色　[校验目录](architecture.md#role-d)

[![3FS 系统定位 · Meta](images/loc-05.svg)](images/loc-05.svg)

设一个缓存项来自版本 80，同一桶即将写到 83。缓存里的字节仍然完好，如何知道它能否服务当前请求？先分清三件事。合并相同查询减少重复工作，缓存保存旧值，目录负责提供能否沿用旧值的证据。

[![M3 校验端 · 公开上界是否超过读版本](images/05-cache.svg)](images/05-cache.svg)

把读版本固定为 83。先排除锁定的桶，再比较版本上界。桶是多个写者共享的，某次提交的版本不能直接当成它最后公开的值。

从[同批跟随者等待结果](../../src/client/meta/StatCoalescer.cc#L125)进入。关键判断见[再读公开字](../../src/meta_cache_directory/client/Validator.cc#L67)。只看启用目录校验的路径。01–02 演示读判定，03–07 回到写端，解释为什么两次相同的查询可能得到不同判定。

## 01–02　已有值还缺什么证明？

**[同批跟随者等待结果 · StatCoalescer.cc L125–129](../../src/client/meta/StatCoalescer.cc#L125)**

<a href="../../src/client/meta/StatCoalescer.cc#L125">

```cpp
co_await batch->done;
// 通知到达后结果已可读，先按跟随者记账再取出可能含异常的值。
recordCompletion(key.path.path.has_value(), false, batch->result);
// 复制业务结果返回，若外层 Try 保存了异常则在此向该调用者传播。
co_return batch->result.value();
```

</a>

[StatCoalescer 分组](../../src/client/meta/StatCoalescer.cc#L92) 在分片锁中区分 active 与 pending。已有活动批次时，后来的请求可以形成下一批。跟随者等所属批次的 done，不能直接拿上批尚未完成的值。复用一次调用的结果与验证缓存版本是两件事。

**[先核对分片许可和版本下界 · Validator.cc L89–94](../../src/meta_cache_directory/client/Validator.cc#L89)**

<a href="../../src/meta_cache_directory/client/Validator.cc#L89">

```cpp
if (!permit) co_return Verdict::Unavailable;
// 从同一控制记录取得版本下限和读取目标。
const auto &control = *permit->control;
// A value older than the shard's floor is stale without a read.
// 旧于本代下限的副本即使桶值很小也不能使用。
if (probe.readVersion < control.floorVersion) co_return Verdict::Stale;
```

</a>

读端持目录快照，通过 bucket 取得许可。没有许可时返回不可用，低于 floorVersion 时直接判过旧。分片切换后，即使还能读到某个桶，旧版本也可能已经越过可信边界。

**[再读公开字 · Validator.cc L67–69](../../src/meta_cache_directory/client/Validator.cc#L67)**

<a href="../../src/meta_cache_directory/client/Validator.cc#L67">

```cpp
if (word.isLocked()) return Verdict::Locked;
// 只有副本读版本覆盖已发布的写入上界时才能命中。
return word.raw <= readVersion ? Verdict::Valid : Verdict::Stale;
```

</a>

[读取目标桶](../../src/meta_cache_directory/client/Validator.cc#L97) 后先识别锁，再比较版本。假设 floor 为 75，读版本 80 遇到上界 79 可以通过，遇到 83 判旧，遇到锁先停止比较。把锁当成普通数值会丢失“写入还没有结论”的信息。

**换一个条件推演**　两位写者落在同一桶，即使都报告 83，第二次合并也可能把校验上界推到 84。若还有写者，读端会先看到 Locked，根本不会做这个大小比较。

对照[合并上界、扣除写者、最后发布](../../src/meta_cache_directory/server/DirectoryShard.cc#L479)，再回到[M3 校验端](architecture.md#layer-m3)。

**[判定如何影响实际返回 · MetaCache.cc L705–716](../../src/meta/components/MetaCache.cc#L705)**

<a href="../../src/meta/components/MetaCache.cc#L705">

```cpp
for (size_t position = 0; position < probed.size(); ++position) {
  // 探针跳过了本地缺失项，先找回该键在原批次中的位置。
  const auto index = probed[position];
  // 记录命中类型或失败原因，并按对象身份移除不合格副本。
  outcomes[index] = settle(keys[index], entries[index], verdicts[position]);
  // 有效候选保留原句柄，后续仍可能抽样读库复核。
  if (verdicts[position] == Verdict::Valid) continue;
  // 校验失败都要回源，只有 Stale 允许再尝试缓存这次读到的值。
  admit[index] = verdicts[position] == Verdict::Stale;
  // 释放本批对失败候选的引用，让加载阶段将其列为缺失。
  entries[index].reset();
}
```

</a>

服务端对批量结果逐项处理。通过才保留候选，其他情况清掉当前候选。Stale 可重新准入，Locked 与 Unavailable 不在这行获得同样待遇。桶粒度较粗时，一个键变化会让无关键也需要重新读取，换来更小的目录。

## 03–04　为何提交前先登记？

**[准备完成后发现取消 · TrackedTransaction.h L219–230](../../src/meta_cache_directory/client/TrackedTransaction.h#L219)**

<a href="../../src/meta_cache_directory/client/TrackedTransaction.h#L219">

```cpp
auto attempt = co_await writer_.prepare(*this, dependencies_);
// 准备失败尚未进入原生提交，保留本轮写集供再次准备。
CO_RETURN_ON_ERROR(attempt);
// 登记期间屏蔽了取消，必须在发起不可随意中断的提交前复查。
if (cancellation.isCancellationRequested()) {
  // 业务写入尚未提交，用空版本上界结束登记。
  co_await writer_.abandon(std::move(*attempt));
  // 再取消底层事务，清除已跟踪的变更。
  CO_RETURN_ON_ERROR(co_await cancel());
  // 清理成功后才向调用方报告取消。
  co_return makeError(TransactionCode::kCanceled);
}
```

</a>

事务还未提交时已可能在各分片留下登记，所以取消要调用 abandon。若先改 KV 再通知目录，间隙内读者可能把旧值判为有效。把准备前移会延长锁窗口，写端还要承担失败清理。

**[多个写者共享一把公开锁 · DirectoryShard.cc L338–344](../../src/meta_cache_directory/server/DirectoryShard.cc#L338)**

<a href="../../src/meta_cache_directory/server/DirectoryShard.cc#L338">

```cpp
void DirectoryShard::publish(uint64_t bucket) {
  // 取所有共表分片共同使用的本地位置。
  const auto local = Layout::localBucket(bucket);
  // 完成路径只处理已有登记，因此必须存在对应私有状态。
  const auto &current = buckets_.at(local);
  // 尚有任何写者时继续锁定，最后一名退出才公开累积的安全上界。
  publish(bucket, current.writers ? kLocked : current.upperBound);
```

</a>

[开始写入时发布锁](../../src/meta_cache_directory/server/DirectoryShard.cc#L404)。有两个写者时，第一位完成不能让读者提前通过。直到最后一位离开，才可以发布累计上界。由此可知目录锁在此用于读校验，不能把它当成让所有写事务串行运行的互斥量。

## 05–07　提交超时能直接解锁吗？

**[保护底层提交阶段 · TrackedTransaction.h L256–264](../../src/meta_cache_directory/client/TrackedTransaction.h#L256)**

<a href="../../src/meta_cache_directory/client/TrackedTransaction.h#L256">

```cpp
auto committed = co_await folly::coro::co_withCancellation(folly::CancellationToken{}, Base::commit());
// 清除本轮写集和读版本并关闭缓存，后续重试需重置事务。
forget(CacheUse::None);
// The directory fences these keys from here on; dropping the local copies
// now only spares the next reader a Stale verdict and a reload.
// 确定成功后先淘汰本地旧副本，减少下一次读取遇到过期项的机会。
if (committed) policy_.committed(keys);
// 移交登记并等待前台收尾，未知提交或通知失败由服务端恢复。
co_await writer_.complete(std::move(*attempt), *this, committed);
```

</a>

Base::commit 在隔离取消的等待中运行。成功时才把受影响的键通知策略，随后把尝试和提交结果交给 Writer。准备成功只说明进入受保护阶段。

**[未决结果保留不确定性 · Writer.cc L395–403](../../src/meta_cache_directory/client/Writer.cc#L395)**

<a href="../../src/meta_cache_directory/client/Writer.cc#L395">

```cpp
if (outcome != CommitOutcome::Unknown) {
  // 屏蔽取消并等待一次前台通知，服务端在最后一位写者退出后才发布版本。
  co_await folly::coro::co_withCancellation(folly::CancellationToken{}, finish(attempt));
} else {
  // No client-side barrier or guessed upper bound: only the server can
  // recover this registration using the fence recorded by begin.
  // 未知结果不发送猜测的版本，记录待服务端按版本或令牌恢复的项数。
  finishAbandoned.addSample(attempt.completions_.size(), {{monitor::TagKey::kTag, "unknown"}});
}
```

</a>

明确结果走 finish，Unknown 走计数和放弃当前完成动作的分支。若实际已经提交，贸然按未提交释放会让旧值重新通过。后续恢复要结合 [分片退役条件](../../src/meta_cache_directory/common/ControlStore.cc#L433) 和新的许可边界，不能从这里推断解锁时限。

## 两位写者拿到相同的提交版本会怎样？

考虑两笔修改不同键的事务，恰好映射到同一个桶，且都取得 FDB 提交版本 83。第一位写者手中的单次修改结果未必反映第二位的修改。如果两次完成后只取最大值 83，读取路径的“小于等于”会放行恰好标为 83 的旧候选。

[![相同的提交版本如何影响读者](images/05-cases.svg)](images/05-cases.svg)

**[合并上界、扣除写者、最后发布 · DirectoryShard.cc L479–498](../../src/meta_cache_directory/server/DirectoryShard.cc#L479)**

<a href="../../src/meta_cache_directory/server/DirectoryShard.cc#L479">

```cpp
if (upperBound) {
  // 较新的提交或恢复上界必须覆盖旧值，较小值不能让版本倒退。
  if (*upperBound > current.upperBound) {
    // 先在私有状态中保存较大值，暂不让读者绕过其他写者。
    current.upperBound = *upperBound;
  // 上界相等且未达最大合法版本时再加一，同一屏障恢复同桶的两份登记也适用。
  } else if (*upperBound == current.upperBound && current.upperBound < kVersionLimit - 1) {
    // Different transactions can share one FDB commit version. Neither
    // mutation payload is a snapshot of their combined effects, so reject
    // candidates tagged with that version once both registrations finish.
    // Saturate at the largest legal word; direct commit-value candidates
    // at that version are forbidden, while real snapshots remain usable.
    // 例如两份登记都报 80，桶上界从 79 升到 80 再升到 81，读版本 80 就会被判旧。
    ++current.upperBound;
  }
}
// 每份登记对一个去重后的桶只释放一名写者。
--current.writers;
// 根据剩余计数维持锁定或发布最终上界，并在空闲时移除私有桶。
publish(bucket);
```

</a>

| 步骤 | 内部上界 | writers | 读者能看到的公开字 |
|---|---:|---:|---|
| 两位写者均已登记 | 79 | 2 | LOCKED |
| 第一位带 83 完成 | 83 | 1 | LOCKED |
| 第二位也带 83 完成 | 84 | 0 | 84 |

84 在这里是保守的校验界限，不代表底层又提交了一次。标为 83 的候选会失效，代价是多读一次，收益是避免误用只看见部分修改的候选。接近版本表示范围上限时，代码另有限制，不能把加一推广到所有数值。

再把第二位的结果改成未知。[Writer 的提交分类](../../src/meta_cache_directory/client/Writer.cc#L376) 决定是否给登记项带回版本，Unknown 无法按上表完成正常收尾。此时优先查许可和恢复状态，不能自己把 writers 清成零。

## Meta 侧准备写入时，把一批登记交给谁？

**[跨进程的登记入口 · Writer.cc L321–329](../../src/meta_cache_directory/client/Writer.cc#L321)**

<a href="../../src/meta_cache_directory/client/Writer.cc#L321">

```cpp
const auto count = registrations.size();
// 等待各服务端的登记结果，成功项对应的桶已发布锁标记。
auto begun = co_await directory_.beginBatch(std::move(registrations));
// 整批失败时不能排除部分登记已生效。
if (!begun) {
  beginFailed.addSample(1);
  // 保留全部完成项，让外层放弃路径逐项通知。
  co_return makeError(begun.error());
}
```

</a>

这里的 directory_ 是目录接口。沿独立目录服务的注册点和服务端分片继续查，才能找到读者最终观察到的公开字。

## 顺着源码复盘

复盘顺序为 readVersion → permit → floorVersion → word → Verdict → entries。切换到写端后追 prepare、Base::commit、complete，检查哪个阶段已经有对外可见的变化。

**自测**　读版本 80，公开上界 79，分片下界 81，能否命中？先在下界处判旧，后面的 79 没有机会使它重新有效。

**关联阅读**　[04　一次元数据请求为什么可以重试？](04-transactions.md)　·　[回到 Meta](architecture.md#role-m)

上一篇 [04 事务重试](04-transactions.md)　·　[目录](README.md)　·　下一篇 [06 跨块寻址](06-layout.md)
