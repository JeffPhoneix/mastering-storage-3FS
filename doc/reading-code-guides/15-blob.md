# 15　对象目录、BlobKV 和 KVCache 如何找到数据？

上一篇 [14 纠删编码](14-ec.md)　·　[目录](README.md)　·　下一篇 [16 并发控制](16-runtime.md)

同样是“按键读取”，名字可能指向某代对象、一个打包块的局部区间，或者一组可恢复的缓存分片。三个入口共用下层存储设施，定位依据和故障处理不同。先问哪一条记录有权决定当前可见版本。

![三种对象入口如何找到字节](images/15-blob.svg)

第一节和末节与图并列。中间 01–07 以两个非内联值共享一个打包块为例。追踪发布时分别记录数据写入是否成功、键是否可见、剩余空间由谁回收。

## 入口一　目录里的名字会指向下一代对象

**[批次完成还要检查索引更新 · Write.cc L993–1003](../../src/client/blobdir/Write.cc#L993)**

<a href="../../src/client/blobdir/Write.cc#L993">

```cpp
auto multiIO = client.createMultiUpdateIO(std::span<storage::client::UpdateOp>(ops));
// 等待批接口完成其内部重试，随后分别检查更新单元及各项返回值。
auto batch = co_await client.batchMultiUpdate(std::span(&multiIO, 1), userInfo);
// 批调用失败无法提供可用的冲突标签，向上返回错误以保留现场。
CO_RETURN_ON_ERROR(batch);

// 原子更新整体成功即可确认本代已经发布。
if (multiIO.success()) {
  // 空可选值通知上层无需执行冲突处理。
  co_return std::nullopt;
}
```

</a>

从 [提交一次 PutSession](../../src/client/blobdir/Write.cc#L384) 读到 [选择索引更新条件](../../src/client/blobdir/Write.cc#L931)。索引可能要求原先不存在，或要求原有标签匹配。正文先写到相应代次，再由索引决定按名字能找到哪份。被替换的旧代有 [独立清理路径](../../src/client/blobdir/Write.cc#L513)。

**[读取时核对代次 · Read.cc L273–287](../../src/client/blobdir/Read.cc#L273)**

<a href="../../src/client/blobdir/Read.cc#L273">

```cpp
if (length == 0) co_return 0;
// 从属性同时取得 UUID 与序号，作为后续复查基准。
const auto id = attr.version();
// 直接按属性读取可不提供共享状态，句柄读则需验证其身份。
if (version) {
  // 若标志属于另一版本，继续读取会错误传播失效通知。
  if (version->id != id) {
    auto message = fmt::format("blob read version ({}, {}) does not match attribute version ({}, {})",
                               version->id.uuid,
                               version->id.seq,
                               id.uuid,
                               id.seq);
    XLOGF(ERR, "{}", message);
    // 身份错配属于调用约定错误，不能通过刷新索引掩盖。
    co_return makeError(StorageClientCode::kFoundBug, std::move(message));
```

</a>

目录索引给出属性，非空范围读取还会比对读版本。一个长对象分段读取时，若第一段来自旧代而第二段来自新代，合并长度可能完全正确，内容却不存在于任何一次完整发布中。

## 入口二　01–04 为什么先写一条 Pending？

**[为外置写入留下可追踪的组 · BlobKVClient.cc L1007–1011](../../src/client/blob_kv/BlobKVClient.cc#L1007)**

<a href="../../src/client/blob_kv/BlobKVClient.cc#L1007">

```cpp
if (states.empty()) {
  num_chunks_per_batch.addSample(0);
} else {
  // 先确认每组的 SSD 分配版本，失败组不会进入物理任务序列。
  co_await allocatePendingGroups(*keyStore_, table, keyRecordContext, groups, userInfo, deadline, &states, &results);
```

</a>

[规划打包](../../src/client/blob_kv/BlobKVClient.cc#L914) 后，各键保留自己的原始位置。外置路径先登记组，再 [写 HDD 数据](../../src/client/blob_kv/BlobKVClient.cc#L1018)。若写到一半进程停止，后续扫描仍能从 Pending 发现这个组。内联键走 [独立编码](../../src/client/blob_kv/BlobKVClient.cc#L1060)，不必套这段外置分配时序。

**[筛选可发布的键 · BlobKVClient.cc L1045–1057](../../src/client/blob_kv/BlobKVClient.cc#L1045)**

<a href="../../src/client/blob_kv/BlobKVClient.cc#L1045">

```cpp
for (const auto &state : states) {
  // 只有全部分片确认写入才允许对外建立引用。
  if (state.stage == WriteGroupStage::kWritten) {
    // 合包按键展开，多片则合成一条带完整位置列表的记录。
    state.appendKeyRecordsToPublish(keyRecordContext, toPublish);
    // 留待仲裁后判断发布状态，不能在此标记为未发布。
    continue;
  }
  // 未写完整的组不会进入发布队列，逐块标明其引用结果。
  for (const auto &chunk : state.plan->chunks) {
    // 同一多片请求可能出现多次，各片都确定没有通过本次发布建立引用。
    for (const auto &entry : chunk.entries) publication[entry.reqIndex] = Publication::kUnpublished;
  }
```

</a>

两个小值共用一个数据块。整组没有达到 kWritten 时，不能把该块的指针交给键索引。成功写完只获得发布资格，后续两个键各自还可能遇到冲突。打包降低小对象开销，同时把空间回收粒度和键的生命周期分开了。

## 05–07　同一批键能否部分成功？

**[用读到的标签作覆盖前提 · LWW.cc L532–539](../../src/client/blob_kv/LWW.cc#L532)**

<a href="../../src/client/blob_kv/LWW.cc#L532">

```cpp
ops.push_back(KeyStore::WriteOp{.chunkId = entry.chunkId, .data = entry.data, .expectedTag = previous.etag});
// Keep only this attempt's hint; the decoded old record is no longer needed.
// 写项与尝试信息按相同次序配对，暂不修改最终结论。
attempts.push_back({index,
                    // 区分替换墓碑和替换有效值，删除接口据此判断是否命中。
                    existing->tombstone ? LWWOutcome::kOverwrittenTombstone : LWWOutcome::kOverwrittenValue,
                    // 按表容量检查被替换版本的位置，暂存提示直到本次写成功。
                    captureRemoveRef(entry.chunkId, std::move(*existing), tableConfig)});
```

</a>

[发布调用](../../src/client/blob_kv/BlobKVClient.cc#L1067) 经策略比较后用 previous.etag 构造更新。之前读到的键已被别人改过，就可能在 [写结果分类](../../src/client/blob_kv/LWW.cc#L575) 处重新判断。不能把 last write wins 简化成最后到达网络的包无条件胜出。

**[按发布结果结束这一组分配 · BlobKVClient.cc L1113–1120](../../src/client/blob_kv/BlobKVClient.cc#L1113)**

<a href="../../src/client/blob_kv/BlobKVClient.cc#L1113">

```cpp
co_await closeAllocations(*keyStore_,
                          table,
                          states,
                          publication,
                          // 限制关闭记录携带的条目长度数，超出时维护端可另读尾部。
                          config_.allocation_entry_lengths_max_entries(),
                          userInfo,
                          deadline);
```

</a>

一个键发布、另一个键被拒绝时，仍有一个有效指针指向这块数据。应带着 publication 交给 closeAllocations。后续沿 [候选整理](../../src/client/blob_kv/CandidateMaintenance.cc#L1336) 和 [表清理](../../src/client/blob_kv/Cleanup.cc#L374) 对照键引用和块存活状态。立即删整块会破坏已发布的键。

## 入口三　缓存选择副本还是分片？

**[先检查 EC 发布结果再切换标签 · KvCacheWrite.cc L995–1000](../../src/client/kvcache/KvCacheWrite.cc#L995)**

<a href="../../src/client/kvcache/KvCacheWrite.cc#L995">

```cpp
co_await context.multiUpdate({updates.begin(), updates.end()}, false, context.ioTagCache.writeEC_commit);
// 检查所有操作，避免把回收块版本冲突误判为提交成功。
CO_RETURN_ON_ERROR(findBatchRootError({updates.begin(), updates.end()}));

// 将存储层写入的版本号填入返回给调用方的元数据。
meta.etag = newEtag;
```

</a>

KVCache 有自己的 [CR 写入](../../src/client/kvcache/KvCacheWrite.cc#L379) 和 [EC 写入](../../src/client/kvcache/KvCacheWrite.cc#L729)。后者经过开始、分片、提交三步。此处先检查批次根错误，成功后才把新标签交给结果对象。

**[按存储类型决定读取方式 · KvCacheRead.cc L532–545](../../src/client/kvcache/KvCacheRead.cc#L532)**

<a href="../../src/client/kvcache/KvCacheRead.cc#L532">

```cpp
if (meta.storageType == StorageType::CR) {
  // 传入首轮结果和完整用户缓冲区，复用已读正文或补读并核验版本。
  auto dataLen = co_await readAndValidateCRData(context, crChainId, blobId, req.key, meta, *crResult, req.buffer);
  // 补读冲突或校验失败时不能发布缓冲区中的数据。
  CO_RETURN_ON_ERROR(dataLen);
  // 将实际读取字节数和对应版本的元数据一并交给调用方。
  co_return KvBlobReadRsp{std::move(meta), *dataLen};
} else {
  // 等待分片读取、必要的解码及受限的读后修复结束，读错误直接返回。
  CO_RETURN_ON_ERROR(co_await readEC(context, crChainId, blobId, req.key, meta, req.buffer));
  // 移走元数据前保存逻辑长度，排除对齐和校验片占用的空间。
  auto len = meta.length;
  // 调用方只消费缓冲区前面这段有效原文。
  co_return KvBlobReadRsp{std::move(meta), len};
```

</a>

同一个键的元数据可以描述 CR 正文或 EC 分片。前者走数据校验，后者按布局收片。两者在上层都交回元数据与有效长度。文件系统中的条带号无法直接用于推算这里的分片编号。

**[读出内容与修复冗余分开 · KvCacheRead.cc L1472–1481](../../src/client/kvcache/KvCacheRead.cc#L1472)**

<a href="../../src/client/kvcache/KvCacheRead.cc#L1472">

```cpp
auto reconstructResult =
    co_await reconstructOnRead(context, crChainId, blobId, blobKey, meta, buffer, ecGroup, fragmentStates);
// 即使修复协程返回错误，也只报告诊断而不改变主读结果。
if (!reconstructResult) {
  XLOGF(WARN,
        "Best-effort reconstructOnRead failed for blob key={} chain={}: {}",
        blobKey,
        crChainId,
        reconstructResult.error());
}
```

</a>

[读时重建策略](../../src/client/kvcache/KvCacheRead.cc#L1431) 和带宽、期限可能让修复被跳过。此处记录尽力修复失败。它不等价于用户内容无法解码，判断读成功要回到前面的有效片和数据校验。

## 顺着源码复盘

复盘时给三种入口分别记一行。BlobDirectory 从名字找代次，BlobKV 从键记录找块内区间，KVCache 从元数据选择 CR 或 EC。沿 [准备批量读取](../../src/client/blob_kv/ReadPlanner.cc#L318) 和 [块读取接口](../../src/client/blob_kv/ChunkStore.cc#L373) 核对 BlobKV 怎样交付缓冲。

**自测**　外置数据已全部写完，调用者却读不到某个键。先查哪个步骤？看该组能否发布以及这个键单独的发布结果，再沿分配记录判断是否要回收。

上一篇 [14 纠删编码](14-ec.md)　·　[目录](README.md)　·　下一篇 [16 并发控制](16-runtime.md)
