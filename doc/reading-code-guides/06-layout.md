# 06　一笔跨块写入会拆成几个操作？

上一篇 [05 缓存一致性](05-cache.md)　·　[目录](README.md)　·　下一篇 [07 链式复制](07-replication.md)

[交接依据](architecture.md#arrows)　/　[F FUSE 详图](images/role-F.svg)　/　[F2 区间处理](architecture.md#layer-f2)　｜　相关角色　[客户端库](architecture.md#role-c)

[![3FS 系统定位 · FUSE](images/loc-06.svg)](images/loc-06.svg)

假设已有普通文件足够长，主布局块长为 1 MiB，普通条带宽度为 2，两个槽分别引用表内索引 1、2。关闭写缓冲，先把单次子操作上限设为 8192 字节，再降到 4096 字节作对照。在文件偏移 1,044,480 处写 12,288 字节，先算出数据落点，再讨论副本。

[![F2 区间处理 · 每次最多能交出多少字节](images/06-layout.svg)](images/06-layout.svg)

在同一个文件区间上做两次切分。第一次按块边界决定寻址，第二次按单项上限决定请求数。最后再看客户端如何组批，才能估计真实的发包数。

从[取得注册过的负载](../../src/fuse/AsyncFuse.cc#L3653)进入。关键判断见[对每个块再次按上限切分](../../src/fuse/PioV.cc#L283)。01–03 跟踪地址，04–05 跟踪字节。06–07 跟踪收到的各项结果。第 7 章再展开链内的确认过程。这里假定两条链均正常，且当前写入不需要前置截断。[支持的块长列表](../../src/fbs/storage/Common.h#L1963) 包含 1_MB，代码用二进制单位计数。

## 01　用户交来哪一段内存？

**[取得注册过的负载 · AsyncFuse.cc L3653–3661](../../src/fuse/AsyncFuse.cc#L3653)**

<a href="../../src/fuse/AsyncFuse.cc#L3653">

```cpp
auto memh = co_await registeredPayload(buffer);
// 准备失败时只回报当前写的错误，已刷出的旧数据不会回滚。
if (!memh) {
  XLOGF(CRITICAL, "Failed to allocate RDMA buffer: {}", memh.error());
  handle_error(req, memh);
  co_return;
}
// 不强制补齐短写，实际进度由底层块结果决定。
auto ret = co_await flushBuf(req, pi, off, *memh, size, false);
```

</a>

[直写条件](../../src/fuse/AsyncFuse.cc#L3634) 包含直接 I/O 或禁用写缓冲。本例选后一种。取不到 memh 就立即向内核报错。有写缓冲的另一条路径可能先把数据留在客户端，不能把本例回包时间直接套过去。

**[把已完成长度同时加到两端 · AsyncFuse.cc L591–595](../../src/fuse/AsyncFuse.cc#L591)**

<a href="../../src/fuse/AsyncFuse.cc#L591">

```cpp
res[0] = 0;
// 按用户的单块传输上限建立本批操作集合。
PioV ioExec(*d.storageClient, d.userConfig.getConfig(user).chunk_size_limit(), res);
// 文件偏移和内存指针跳过相同前缀，此时只规划块请求。
auto retAdd = ioExec.addWrite(0, inode, off + done, len - done, memh.data() + done, memh);
```

</a>

done 初始为 0。若需要继续发送，文件位置和内存起点都向前移 done，剩余长度减去同一个值。只改文件位置会把缓冲区开头重复写到后续位置。

[![同一请求的三个坐标系](images/offsets.svg)](images/offsets.svg)

## 02–03　同一笔 I/O 有几种地址？

**[先切出首块尾部 · PioV.cc L248–256](../../src/fuse/PioV.cc#L248)**

<a href="../../src/fuse/PioV.cc#L248">

```cpp
for (size_t lastL = 0, l = std::min((size_t)(chunkSize - chunkOff), len);  // l is within a chunk
     // 允许候选右端越过请求末尾不足一块，以便最后一轮处理尾片。
     l < len + chunkSize;                                                  // for the last chunk
     // 保存刚处理的右端作为下一轮起点，再向后试探一个整块。
     lastL = l, l += chunkSize) {
  // 把候选右端裁到请求末尾，避免尾片越界。
  l = std::min(l, len);  // l is always growing longer
  // 将本轮起点换回绝对文件偏移，供布局选链和计算块号使用。
  auto opOff = off + lastL;
```

</a>

l 是相对这笔请求的累计右端，lastL 是上个右端。第一轮 l 为 4096，第二轮被限制到 12288。两者相减才是本块长度。第一轮 opOff 为 1044480，第二轮为 1048576。

**[组成逻辑块标识 · Schema.cc L96–104](../../src/fbs/meta/Schema.cc#L96)**

<a href="../../src/fbs/meta/Schema.cc#L96">

```cpp
auto chunk = offset / currentLayout.chunkSize;
// 在缩窄为四字节块号之前检查上界。
if (chunk > std::numeric_limits<uint32_t>::max()) {
  XLOGF(CRITICAL, "File {} ,offset {}, chunk {} > uint32_max", *this);
  // 拒绝超过编码范围的偏移，避免与已有低位块号冲突。
  return MAKE_ERROR_F(MetaCode::kFileTooLarge, "offset {} chunk id {} > uint32_max", offset, chunk);
}
// 同一文件迁移前后的块靠布局版本隔离。
return ChunkId(id, currentLayout.version, chunk);
```

</a>

文件偏移整除块长得到 0 和 1。块号与 inode ID、布局版本共同组成 ChunkId。第 13 章迁移布局时，同一 inode 的相同字节偏移可以生成另一套标识。超过 32 位可表示范围会返回错误。

**[从条带槽取得链引用 · Schema.cc L385–387](../../src/fbs/meta/Schema.cc#L385)**

<a href="../../src/fbs/meta/Schema.cc#L385">

```cpp
auto stripe = chainSlot(chunkIndex);
// 保留表版本交给路由层，避免将槽号直接当作链号。
return ChainRef{tableId, tableVersion, chains[stripe]};
```

</a>

[普通条带取模](../../src/fbs/meta/Schema.cc#L317) 将两块映射到槽 0、1。若链表按 11、17、23、29 排列，[解析引用](../../src/fbs/mgmtd/RoutingInfo.cc#L45) 后得到链 11 和 17。布局槽从零开始，表内索引从一开始。渐进式条带走后续分支，不能沿用本例的取模式。

## 04–05　两块一定对应两个操作吗？

**[对每个块再次按上限切分 · PioV.cc L283–289](../../src/fuse/PioV.cc#L283)**

<a href="../../src/fuse/PioV.cc#L283">

```cpp
for (size_t co = 0; co < chunkLen; co += rcs) {
  // 同步交付块内偏移和剩余范围内的片长，末片可以短于上限。
  consumeChunk(*chain, chunk, chunkSize, chunkOff + co, std::min(rcs, chunkLen - co));
}

// 首块之后均从新块起点开始，不能沿用首块的偏移。
chunkOff = 0;  // chunks other than first always starts from 0
```

</a>

第一块用完后重置 chunkOff。维持上限不小于 8192 时得到两段。只把上限改为 4096，第二块会分两次调用 consumeChunk，块内起点分别为 0、4096。此时两块产生三个子操作。

**换一个条件推演**　在纸上给用户缓冲区画出 0、4096、8192、12288 四个刻度。把上限减半，只会多出后一块内部的切点。两块、三项和最终的批次数分别由不同条件决定。

对照[再按目标和容量组批](../../src/client/storage/StorageClientImpl.cc#L2561)，再回到[F2 区间处理](architecture.md#layer-f2)。

**[移动内存指针而保留同一结果槽 · PioV.cc L209–220](../../src/fuse/PioV.cc#L209)**

<a href="../../src/fuse/PioV.cc#L209">

```cpp
wios_.emplace_back(storageClient_.createWriteIO(chain,
                                                chunk,
                                                chunkOff,
                                                chunkLen,
                                                chunkSize,
                                                // 仅借用当前片的源地址，提交完成前调用方须保持数据有效。
                                                (uint8_t *)buf + bufOff,
                                                &memh,
                                                // 保存原请求下标，供写前失败筛选和最终长度合并共用。
                                                reinterpret_cast<void *>(idx)));
// 游标前移后已包含本片长度，下一片从紧邻位置取数据。
bufOff += chunkLen;
```

</a>

第一个操作读用户缓冲区 [0,4096)，第二个读 [4096,12288)。两个 userCtx 都指向原请求编号。分割完后沿 [executeWrite](../../src/fuse/PioV.cc#L317)，越过可能的前置截断，追到 [batchWrite](../../src/fuse/PioV.cc#L381)。

## 06–07　路由怎样参与组批和重试？

**[写入选择链头 · StorageClientImpl.cc L2546–2554](../../src/client/storage/StorageClientImpl.cc#L2546)**

<a href="../../src/client/storage/StorageClientImpl.cc#L2546">

```cpp
TargetSelectionSnapshot targetSelectionOptions(options.targetSelection(), TargetSelectionMode::HeadTarget);

auto routingStart = hf3fs::SteadyClock::now();
// 取得本轮完整路由与精简表的共同快照。
auto completeRoutingInfo = currentRoutingInfo_.load(std::memory_order_acquire);
// 首轮为全部写项选路，后续只为待重试项选路，找不到目标的项就地记错。
auto targetedIOs = selectRoutingTargetForOps(requestCtx, completeRoutingInfo.get(), targetSelectionOptions, writeIOs);
// 批协程通过共享所有权继续使用这份节点表。
auto routingInfo = convertRoutingInfo(std::move(completeRoutingInfo));
```

</a>

[重试外层](../../src/client/storage/StorageClientImpl.cc#L2504) 会再次调用单轮路径。每一轮重新取路由快照。本例使用[默认选择模式](../../src/client/storage/TargetSelection.h#L101)，按 HeadTarget 取[可选服务目标中的首项](../../src/client/storage/TargetSelection.cc#L147)。下一轮可能接到不同的链头，文件区间仍由上面两个 ChunkId 表达。

**[再按目标和容量组批 · StorageClientImpl.cc L2561–2566](../../src/client/storage/StorageClientImpl.cc#L2561)**

<a href="../../src/client/storage/StorageClientImpl.cc#L2561">

```cpp
auto batches = buildBatchesFromOps(requestCtx,
                                   targetedIOs,
                                   config_.traffic_control().write().max_batch_size(),
                                   config_.traffic_control().write().max_batch_bytes(),
                                   config_.traffic_control().write().random_shuffle_requests(),
                                   config_.traffic_control().write().batch_packing_mode());
```

</a>

批次受数量、字节上限和打包方式约束。普通写可以把多个操作一起调度，发送时仍逐项发出请求。还要把每项的结果交回 PioV 归并，才能回答用户究竟写进了多少字节。

## 三个子操作，同一批，实际发出了几条消息？

把本章的长度上限改成 4096。假设选出的链 11 与链 17 的写目标恰好在同一节点，三项按原顺序进入同一个普通写批次。沿 [单轮调度](../../src/client/storage/StorageClientImpl.cc#L2616) 查发送函数。批次先统一检查路由和通道，进入循环后才逐项发送。

[![一次普通写批次里的三个区间](images/06-cases.svg)](images/06-cases.svg)

**[每轮等待一个普通写请求 · StorageClientImpl.cc L3117–3124](../../src/client/storage/StorageClientImpl.cc#L3117)**

<a href="../../src/client/storage/StorageClientImpl.cc#L3117">

```cpp
status_code_t firstError = StatusCode::kOK;
// 计时覆盖顺序等待的全部请求，包括导致中止的尝试。
auto startTime = hf3fs::SteadyClock::now();

// 批内按顺序推进，不要求不同批之间串行。
for (auto &writeIO : writeIOs) {
  // 等当前写回填状态后才决定是否发下一项。
  co_await sendWriteRequest(requestCtx, writeIO, *nodeInfo, userInfo, options);
```

</a>

**[在失败项处结束循环 · StorageClientImpl.cc L3166–3171](../../src/client/storage/StorageClientImpl.cc#L3166)**

<a href="../../src/client/storage/StorageClientImpl.cc#L3166">

```cpp
} else {
  // 保存触发中止的错误，稍后作为批级返回值。
  firstError = writeIO->statusCode();
  // 未发尾项保留初始状态或上轮错误，预算耗尽时只给仍未初始化的项补超时。
  break;
}
```

</a>

| 项 | 文件区间 | 第二项遇错时的状态 | 后续判断 |
|---|---|---|---|
| A | [1044480, 1048576) | 已成功并归还通道 | 保留已有结果 |
| B | [1048576, 1052672) | RPC 已发出，得到错误 | 查看错误类别，超时时还要考虑远端可能已执行 |
| C | [1052672, 1056768) | 本轮没有执行到它 | 查下一轮保留集合和剩余时限 |

所以这次循环实际调用两次 sendWriteRequest。进入待处理集合也不保证最终能再发。外层 [检查写范围](../../src/client/storage/StorageClientImpl.cc#L2516) 以及轮内 [校验路由与分配通道](../../src/client/storage/StorageClientImpl.cc#L2596) 都可能提前返回。

### 再把上限放宽到 8192

现在又是 4096 和 8192 两项。若两项都带注册缓冲，max_inline_write_bytes 为 8192，能内联吗？先看传给选择函数的范围，再算长度。

**[内联阈值约束本次传入的集合 · StorageClientImpl.cc L2633–2644](../../src/client/storage/StorageClientImpl.cc#L2633)**

<a href="../../src/client/storage/StorageClientImpl.cc#L2633">

```cpp
size_t requestedBytes = 0;
// 按各项定义汇总字节，读锁用于比较的内联数据也占用预算。
for (auto op : ops) requestedBytes += op->dataLen();
// 读取允许直接放入消息的写字节上限。
const auto maxInlineWriteBytes = requestCtx.clientConfig.max_inline_write_bytes();
// 零阈值关闭小批内联优化，恰好达到非零上限仍可内联。
const bool inlineSmallPayload = maxInlineWriteBytes > 0 && maxInlineWriteBytes >= requestedBytes;
// 对每个子项保存本轮决定，便于后续组包和分类统计。
for (auto op : ops) {
  // 没有注册缓冲区时必须内联，即使整批超过阈值。
  op->inlineXmit = op->buffer == nullptr || inlineSmallPayload;
}
```

</a>

普通写调用时 [范围长度只有 1](../../src/client/storage/StorageClientImpl.cc#L2697)，两项各自满足阈值。组合更新的 [调用点](../../src/client/storage/StorageClientImpl.cc#L5153) 传入整个 updateOps。假设该集合含上述两个有缓冲的写，合计 12288，超过阈值。调度批的字节数不能直接拿来预测内联方式。

最后回到挂载端。[本例的 flushAll 为 false](../../src/fuse/AsyncFuse.cc#L3661)，若归并结果只有 8192，[循环条件](../../src/fuse/AsyncFuse.cc#L648) 不会要求这一层再补齐。前一段短写、后一段仍有有效数据时还须检查 [内部空洞处理](../../src/fuse/IoResult.h#L114)，不能只把两项长度相加。

## 顺着源码复盘

复盘表可写成两行。块 0，链 11，块内 [1044480,1048576)，来源 [0,4096)。块 1，链 17，块内 [0,8192)，来源 [4096,12288)。拼接后的文件右端为 1056768。

**自测**　若请求刚好结束在 1048576，还要创建长度为零的第二个操作吗？把 len 换成 4096，检查外层循环的严格小于条件。

**关联阅读**　[07　副本写到哪里，客户端才能收到成功？](07-replication.md)　·　[回到 FUSE](architecture.md#role-f)

上一篇 [05 缓存一致性](05-cache.md)　·　[目录](README.md)　·　下一篇 [07 链式复制](07-replication.md)
