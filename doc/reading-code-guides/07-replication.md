# 07　副本写到哪里，客户端才能收到成功？

上一篇 [06 跨块寻址](06-layout.md)　·　[目录](README.md)　·　下一篇 [08 块引擎](08-engine.md)

[交接依据](architecture.md#arrows)　/　[S Storage 详图](images/role-S.svg)　/　[S2 链内更新](architecture.md#layer-s2)　｜　相关角色　[客户端库](architecture.md#role-c)　·　[块引擎](architecture.md#role-e)

[![3FS 系统定位 · Storage](images/loc-07.svg)](images/loc-07.svg)

把上一章的 4096 字节交给链 11。假设当前链为 A、B、C，未旁路磁盘，普通用户写开启通道去重。要回答“成功意味着什么”，先分开本地更新、暂存、向后转发、提交和给客户端返回。

[![S2 链内更新 · 请求身份与上次一致吗](images/07-replication.svg)](images/07-replication.svg)

同一通道序号可能对应重建前的目标。先核对代次和请求身份，随后检查缓存是否有成功长度以及载荷项数是否相符。只有这些检查通过，才沿缓存路径返回。

从[选择存储写方法](../../src/client/storage/StorageMessenger.cc#L189)进入。关键判断见[相同序号还要核对目标代次和请求身份](../../src/storage/service/ReliableUpdate.cc#L115)。01 将请求交给链头。02–03 中 A 和 B 都有后继，向下游发出请求后还要等回程。04–06 沿反方向结算。链尾没有后继与连接后继失败是两种情况。

## 01　谁认领重发的写请求？

**[选择存储写方法 · StorageMessenger.cc L189–195](../../src/client/storage/StorageMessenger.cc#L189)**

<a href="../../src/client/storage/StorageMessenger.cc#L189">

```cpp
return callSerdeRpcMethod<WriteReq, WriteRsp, hf3fs::storage::StorageSerde<>::write<serde::ClientContext>>(
    client_,
    keepTransport_(),
    addresses,
    request,
    options,
    timestamp);
```

</a>

从 [构造 WriteReq](../../src/client/storage/StorageClientImpl.cc#L2732) 对上 [协议的写方法编号](../../src/fbs/storage/Service.h#L38)。StorageMessenger 交给 Serde，跨进程部分在第 10 章拆开。RPC 自己的等待标识和业务请求中的 tag 有不同寿命。

**[服务端转换成可靠更新 · StorageOperator.cc L1677–1677](../../src/storage/service/StorageOperator.cc#L1677)**

<a href="../../src/storage/service/StorageOperator.cc#L1677">

```cpp
rsp.result = co_await components_.reliableUpdate.update(requestCtx, updateReq, tr, target, {}, &writeAdmission);
```

</a>

[写入准入](../../src/storage/service/StorageOperator.cc#L1661) 可能在任何块操作之前就拒绝请求。随后转换成 UpdateReq，标明来自客户端，再应用链头去重策略。接下来的结论限定于进入通道记录的路径。

**[相同序号还要核对目标代次和请求身份 · ReliableUpdate.cc L115–126](../../src/storage/service/ReliableUpdate.cc#L115)**

<a href="../../src/storage/service/ReliableUpdate.cc#L115">

```cpp
if (req.tag.channel.seqnum == reqResult->channelSeqnum &&
    target->storageTarget->generationId() == reqResult->generationId) {
  // 同一序号被不同请求占用表明标签冲突，不能把另一笔写的成功结果交给它。
  if (req.tag.requestId != reqResult->requestId) {
    XLOGF(DFATAL,
          "[BUG] Message tag {} is already assigned to another update, cached result: {}, req: {}",
          req.tag,
          *reqResult,
          req);
    // 返回整批协议错误并保留原来的通道记录。
    co_return list_make_error(req.payload, makeError(StorageClientCode::kFoundBug));
  }
```

</a>

按 [客户端、链与通道](../../src/storage/service/ReliableUpdate.cc#L61) 找记录，再看通道锁。落后的序号被拒绝。相同序号且代次匹配时要核对 requestId。若有成功结果，还需检查结果链与载荷链的项数是否相同。这里并未比较各项内容或用户字节。再看[非扩展写的长度修正](../../src/storage/service/ReliableUpdate.cc#L151)，这里检查首项的字节数，前面检查的是结果链的项数。满足条件才可走 [缓存返回](../../src/storage/service/ReliableUpdate.cc#L163)。进程内记录不能当作跨重启的永久去重账本。

**换一个条件推演**　让链尾已处理、链头的应答在途中丢失。重发前先查链头是否跳过去重，再比较 generationId。只看相同 seqnum 会把目标重建前后的记录混在一起。

对照[链头是否设置跳过去重](../../src/storage/service/StorageOperator.cc#L1715)，再回到[S2 链内更新](architecture.md#layer-s2)。

## 02–03　为什么要等两次？

**[排队之后还要等作业 · StorageOperator.cc L2961–2963](../../src/storage/service/StorageOperator.cc#L2961)**

<a href="../../src/storage/service/StorageOperator.cc#L2961">

```cpp
co_await updateWorker_.enqueue(&job);
// 等待目标用引擎结果唤醒作业，此时还没有整批提交。
co_await job.complete();
```

</a>

第一行等到入队完成，第二行等真正作业完成。[工作线程](../../src/storage/update/UpdateWorker.cc#L67) 调用目标更新，写入候选块。若网络需要读取远端缓冲，先沿 [RDMA 取数](../../src/storage/service/StorageOperator.cc#L2158) 查看字节何时就绪。

**[持有候选版本再转发 · StorageOperator.cc L2614–2621](../../src/storage/service/StorageOperator.cc#L2614)**

<a href="../../src/storage/service/StorageOperator.cc#L2614">

```cpp
auto persistResult =
    co_await doPersist(requestCtx, commitCtx, req.options, req.featureFlags, target->storageTarget);
// 持久化失败时停止转发，直接返回该阶段结果。
if (UNLIKELY(persistResult.lengthInfo.hasError())) {
  XLOGF(ERR, "persist failed, req {}, result {}", req, persistResult);
  recordGuard.reportWithCode(persistResult.lengthInfo.error().code());
  co_return persistResult;
}
```

</a>

更新失败时在更早的批次判断结束。暂存失败在这里返回，尚未执行 [forwardWithRetry](../../src/storage/service/StorageOperator.cc#L2630)。成功路径在转发前 [释放调度许可](../../src/storage/service/StorageOperator.cc#L2626)，避免本地的执行名额一直被远端往返占用。候选版本仍由提交上下文持有。

## 04–05　谁先提交？

**[无后继是链尾信号 · ReliableForwarding.cc L314–320](../../src/storage/service/ReliableForwarding.cc#L314)**

<a href="../../src/storage/service/ReliableForwarding.cc#L314">

```cpp
if (!target->successor.has_value()) {
  // use the latest chain version.
  // 只把本轮快照的链版本写入各项，块提交版本沿用上下文当前值。
  LIST_FOREACH(commit, commitCtx) { commit->commitIO.commitChainVer = target->vChainId.chainVer; }
  // 用专用标记通知执行层按链尾处理，避免伪造后继的校验和。
  co_return list_make_error(req.payload, makeError(StorageCode::kNoSuccessorTarget));
}
```

</a>

转发层在此记下链版本并返回专用状态。存在后继的节点则要等 [远端结果](../../src/storage/service/ReliableForwarding.cc#L323)，取回 commitVer 和 commitChainVer。中间节点还要检查 [版本是否一致](../../src/storage/service/StorageOperator.cc#L2663) 及普通写的 [校验和](../../src/storage/service/StorageOperator.cc#L2685)。

**[调用者解释链尾状态 · StorageOperator.cc L2721–2727](../../src/storage/service/StorageOperator.cc#L2721)**

<a href="../../src/storage/service/StorageOperator.cc#L2721">

```cpp
} else if (forward->lengthInfo.error().code() == StorageCode::kNoSuccessorTarget) {
  // 将链尾标记转换为零长度成功，最终长度从更新结果恢复。
  forward->lengthInfo = 0;
} else {
  // 其他转发失败保留原错误并中止本批。
  batchHasError = true;
}
```

</a>

只有专用的无后继状态在这里被转成可以继续的结果。真正的后继错误进入失败处理。[按错误码丢弃候选](../../src/storage/service/StorageOperator.cc#L2737) 有明确条件，不能推断每一次超时都会立即清掉未提交版本。

**[每一跳都要完成本地提交 · StorageOperator.cc L2763–2768](../../src/storage/service/StorageOperator.cc#L2763)**

<a href="../../src/storage/service/StorageOperator.cc#L2763">

```cpp
auto commitResult = co_await doCommit(requestCtx, commitCtx, req.options, req.featureFlags, target->storageTarget);
// 提交结果也应满足批内一致的成功或失败状态。
XLOGF_IF(DFATAL,
         !list_all_same(commitResult, [](auto &r) { return r.lengthInfo.hasError(); }),
         "commit results should be all success or all failure: {}",
         commitResult);
```

</a>

C 首先走到这里，B 等 C 回包，A 又等 B。[提交结果合并](../../src/storage/service/StorageOperator.cc#L2780) 把本地更新的长度和校验写回成功项，失败仍会使批次报错。若 B 在 C 成功后失联，A 不能推断 C 从未改过数据，也不能直接向客户端宣告成功。

## 06　回包丢失时留下什么？

**[写入通道记录 · ReliableUpdate.cc L189–195](../../src/storage/service/ReliableUpdate.cc#L189)**

<a href="../../src/storage/service/ReliableUpdate.cc#L189">

```cpp
if (writeAdmission && writeAdmission->rejected) {
  // 将准入错误交还入口，旧请求仍可命中原记录，新请求也可重试。
  co_return updateResult;
}

// 持锁写回本次身份、结果和目标代次，即使执行失败也拒绝更小序号，但允许同一请求重试。
*reqResult = {req.tag.channel.seqnum, req.tag.requestId, updateResult, target->storageTarget->generationId()};
```

</a>

准入拒绝提前返回，其他结果带序号、请求 ID 和当前代次写入记录。若 A 提交完成后回包丢失，再次到达 A 的同一请求有条件通过前面的记录检查。换链或重启时要重新判断这些前提。

**[把结果还给内核 · AsyncFuse.cc L3666–3669](../../src/fuse/AsyncFuse.cc#L3666)**

<a href="../../src/fuse/AsyncFuse.cc#L3666">

```cpp
if (ret >= 0) {
  // 按实际完成字节数返回，允许短写。
  fuse_reply_write(req, ret);
}
```

</a>

回到 [完成批次](../../src/fuse/AsyncFuse.cc#L627)，经 [按原始请求归并](../../src/fuse/PioV.cc#L396)，检查 [负结果与已完成长度](../../src/fuse/AsyncFuse.cc#L634)，再由 finishWrite 收尾。这里跟踪的是链 11 上的第一段。第二段也成功且归并长度为 12288 时，才按这笔写入的完整长度返回。

## 同一条写重发，会走哪条返回路径？

先判定请求有没有经过通道去重，再区分通道记录和块版本。它们解决的问题不同。假设链头刚处理过通道 3、序号 42 的一笔写，返回消息丢失。

**[链头是否设置跳过去重 · StorageOperator.cc L1715–1721](../../src/storage/service/StorageOperator.cc#L1715)**

<a href="../../src/storage/service/StorageOperator.cc#L1715">

```cpp
void StorageOperator::applyHeadDeduplicationPolicy(UpdateReq &req, const Target &target) const {
  // 非链头保留前驱传来的选项，避免自行变更重放策略。
  if (target.isHead &&
      (config_.skip_deduplication() || BITFLAGS_CONTAIN(req.featureFlags, FeatureFlags::SKIP_DEDUPLICATION))) {
    // 可靠更新层看到此标志会直接进入实际更新流程。
    req.options.skipDeduplication = true;
  }
```

</a>

如果进入 [直接执行分支](../../src/storage/service/ReliableUpdate.cc#L31)，这次请求不会用下面的通道缓存来回答。如果走可靠路径，按如下顺序检查。

| 后来的请求 | 在通道记录处的结果 |
|---|---|
| 序号 41，历史记录已经到 42 | 过旧，返回重复更新错误 |
| 序号 42，代次相同，请求 ID 不同 | 身份冲突，返回错误 |
| 序号 42，代次和请求 ID 都相同，缓存为成功 | 检查结果链和载荷链的项数，相符才可复用 |
| 缓存结果是失败，或目标代次已经改变 | 不能凭这份记录直接返回成功，继续看后续处理 |

**[修正返回副本的首项长度 · ReliableUpdate.cc L148–153](../../src/storage/service/ReliableUpdate.cc#L148)**

<a href="../../src/storage/service/ReliableUpdate.cc#L148">

```cpp
updateResult = reqResult->updateResult;

// 普通操作的首项应答长度应等于请求长度，扩展操作允许两者不同。
if (*updateResult.lengthInfo != req.payload.length && !req.payload.isExtend()) {
  // 只改返回副本的首项字节数，其他项和版本信息保持原值。
  updateResult.lengthInfo = req.payload.length;
```

</a>

这里复制的是历史执行结果。若首项长度不同且请求不是 extend，代码调整返回副本的长度。前面的 [载荷链检查](../../src/storage/service/ReliableUpdate.cc#L129) 比较项数，未逐项比较块号、偏移和用户字节。上游必须保持同一请求标识与原操作的对应关系。

再看 [已提交版本分支](../../src/storage/service/StorageOperator.cc#L2504)。它根据块版本处理已提交更新，[批次检查](../../src/storage/service/StorageOperator.cc#L2578) 还要看其他条目。仅凭版本不高于当前已提交版本，无法证明到达的是同一请求。遇到这种日志时，应把通道标识和块版本分别记下。

## 顺着源码复盘

复盘顺序为 tag → 通道锁 → 候选块 → Persist → 后继结果 → Commit → lengthInfo → res[0]。在每个箭头旁标出谁还在等谁。

**自测**　链 11 成功而链 17 失败，能否说两个块都没有变化？无法这样推断。这里的副本确认沿单链推进，跨链请求没有在这条路径上获得整体回滚保证。

**关联阅读**　[08　Rust 块引擎如何让新旧版本共存？](08-engine.md)　·　[回到 Storage](architecture.md#role-s)

上一篇 [06 跨块寻址](06-layout.md)　·　[目录](README.md)　·　下一篇 [08 块引擎](08-engine.md)
