# 09　一次读请求何时可以交还缓冲区？

上一篇 [08 块引擎](08-engine.md)　·　[目录](README.md)　·　下一篇 [10 网络完成](10-network.md)

[交接依据](architecture.md#arrows)　/　[F FUSE 详图](images/role-F.svg)　/　[F2 区间处理](architecture.md#layer-f2)　｜　相关角色　[Storage](architecture.md#role-s)

[![3FS 系统定位 · FUSE](images/loc-09.svg)](images/loc-09.svg)

从 1044480 读回 12288 字节。即使两个设备都成功，第二段也可能先返回。正确性要求数据放回原位置、区分空洞与错误，并且在底层仍能写缓冲时不把它交给下一次使用。

[![F2 区间处理 · 缺口之后又读到了有效字节吗](images/09-read.svg)](images/09-read.svg)

在一个原始向量里发现短读时，先记下缺口，继续读后续项。只有后面又读到数据，才能区分内部空洞和文件末尾。本例允许读路径补零。

从[外层调用与每项结果](../../src/fuse/AsyncFuse.cc#L3373)进入。关键判断见[先看见后续数据，再补内部空洞](../../src/fuse/IoResult.h#L94)。01–02 沿用第 6 章的几何边界，读操作有自己的副本选择。03–04 在存储进程内部，05 选普通 RDMA 回写，06 才回到原始请求。其他传输路径见第 10 章。

## 01–02　读调用完成，为什么还要归并？

**[外层调用与每项结果 · AsyncFuse.cc L3373–3381](../../src/fuse/AsyncFuse.cc#L3373)**

<a href="../../src/fuse/AsyncFuse.cc#L3373">

```cpp
auto retExec = co_await withRequestInfo(req, ioExec.executeRead(userInfo, d.config->storage_io().read()));
// 整批失败直接应答，不执行空洞补零。
if (retExec.hasError()) {
  handle_error(req, retExec);
  co_return false;
}

// 按逻辑顺序汇总块结果，允许区间内部出现空洞。
ioExec.finishIo(true);
```

</a>

executeRead 失败直接返回错误。调用整体成功后仍须 finishIo，[实现](../../src/fuse/PioV.cc#L389) 在读分支把每个子操作传给 concatIoRes。第一段目标为缓冲区开头，第二段从第 4096 字节开始。

**[交给存储读客户端 · PioV.cc L307–313](../../src/fuse/PioV.cc#L307)**

<a href="../../src/fuse/PioV.cc#L307">

```cpp
auto start = SteadyClock::now();
// 客户端按目标组批并回填原描述符，网络完成顺序不改变 finishIo 遍历的文件区间顺序。
auto res = co_await storageClient_.batchRead(rios_, userInfo, options);
// 协程恢复后记录整批耗时，包含客户端内部限流等待和重试。
storageExecLatency.addSample(SteadyClock::now() - start, kReadTag);
// 只转交批次状态，单片错误需要继续检查 lengthInfo。
co_return res;
```

</a>

沿 [带重试批读](../../src/client/storage/StorageClientImpl.cc#L2411) 到每轮选点。写入从链头进入，读的可选目标还要结合读选项和路由可用性。[服务端入口定义](../../src/fbs/storage/Service.h#L35) 对应 batchRead。后端可能从缓存、内联值或物理位置取得数据。

## 03–04　为什么看到入队后仍然不能发回结果？

**[仅把需要处理的作业交给 AIO · StorageOperator.cc L1248–1255](../../src/storage/service/StorageOperator.cc#L1248)**

<a href="../../src/storage/service/StorageOperator.cc#L1248">

```cpp
for (uint32_t start = 0; start < batch.size(); start += jobSplitSize) {
  // 过滤仅作用于当前下标区间。
  AioReadJobIterator jobs(&batch, start, jobSplitSize, filter);
  // 若该段全被过滤则无需排队。
  if (jobs) {
    // 等待入队只交接作业，数据完成由批次通知确认。
    co_await components_.aioReadWorker.enqueue(jobs);
  }
```

</a>

检查上一行过滤器。启用缓存命中分流时，读池会 [自行设置缓存结果](../../src/storage/service/StorageOperator.cc#L1264)。其余项按 jobSplitSize 切给异步读线程。快路径也要参与批次的完成统计，否则最后一项永远凑不齐。

**[提交后回收在途工作 · AioReadWorker.cc L109–120](../../src/storage/aio/AioReadWorker.cc#L109)**

<a href="../../src/storage/aio/AioReadWorker.cc#L109">

```cpp
status.collect();

// 3. submit a batch of read jobs.
// 尝试提交本轮队列，部分提交留下的段仍计入在途数。
status.submit();

// 4. wait a batch of events.
// 直到已提交和未被内核接收的段都结算后才补充新段。
while (status.inflight()) {
  // 按最新等待阈值回收完成项，必要时重试排队段。
  status.reap(config_.min_complete());
};
```

</a>

[出队入口](../../src/storage/aio/AioReadWorker.cc#L88) 收到空迭代器时退出。普通工作先收集再提交，inflight 非零时继续收割完成事件。文件系统返回的数据仍可能需要 [分片校验](../../src/storage/aio/BatchReadJob.cc#L345)。这里的提交和存储写协议的 Commit 含义不同。

**[最后一个结果唤醒批次 · BatchReadJob.cc L666–671](../../src/storage/aio/BatchReadJob.cc#L666)**

<a href="../../src/storage/aio/BatchReadJob.cc#L666">

```cpp
if (++finishedCount_ == jobs_.size()) {
  // 在唤醒调用方之前采样，计时区间不含后续响应传输。
  batchReadLatency.addSample(RelativeTime::now() - startTime());
  // 发布完成通知后等待协程可立即销毁批次，不再访问任何任务。
  baton_.post();
}
```

</a>

按 jobs_.size() 计数，最后一项 post。[等待方](../../src/storage/service/StorageOperator.cc#L1275) 继续检查各项 lengthInfo。快的一段不决定慢的一段是否成功，完成计数也没有编码成功与否。

## 05　磁盘读完，用户缓冲在哪里？

**[传输也是独立的失败点 · StorageOperator.cc L1523–1529](../../src/storage/service/StorageOperator.cc#L1523)**

<a href="../../src/storage/service/StorageOperator.cc#L1523">

```cpp
auto postResult = FAULT_INJECTION_POINT(debugFlags.injectServerError(),
                                        makeError(RPCCode::kRDMAPostFailed),
                                        (co_await writeBatch.post(config_.rdma_write_post_timeout())));

// 写批失败时无法逐项确认远端数据是否可用。
if (UNLIKELY(!postResult)) {
  waitPostRecordGuard.reportWithCode(postResult.error().code());
```

</a>

普通远程写路径等待 writeBatch.post。若失败，[逐项改写错误](../../src/storage/service/StorageOperator.cc#L1532)。显式目的布局的拉取协议改走 [sendBorrowedExplicit](../../src/storage/service/StorageOperator.cc#L1437)，两条路线不应串起来读。小数据也可能通过响应携带。

## 06　第一段缺失，第二段有数据怎么办？

**[先看见后续数据，再补内部空洞 · IoResult.h L94–107](../../src/fuse/IoResult.h#L94)**

<a href="../../src/fuse/IoResult.h#L94">

```cpp
if (read && allowHoles) {  // zerofill the hole we found
  // 回到首个短片，不能从最后一个缺块的位置开始补。
  auto &hio = ios[*holeIo];
  // 仅清零首片未返回的后缀，保留存储已经写入的前缀。
  memset(hio.data + holeOff, 0, hio.length - holeOff);
  // holeSize -= hio.length - holeOff;
  // 遍历首片之后到当前片之前的全空片，当前片已有数据，必须排除。
  for (size_t j = *holeIo + 1; j < i; ++j) {
    // 按各片实际请求范围清零，避免暴露缓冲区原有内容。
    memset(ios[j].data, 0, ios[j].length);
  }

  // 补齐后才把整个缺口计入连续返回长度，当前片的数据另在循环末尾累加。
  res[iovIdx] += holeSize;
```

</a>

同一请求内，若第一块未找到而第二块返回 8192 字节，允许空洞时可以将前 4096 字节清零并累计长度。[缺块分支](../../src/fuse/IoResult.h#L120) 单独记下这一事实。一般错误仍按负值传播。禁用空洞时遇到内部缺口会走另一条错误路径。

**换一个条件推演**　第一块只读回 3 KiB，下一块读回 8 KiB。开启空洞处理且满足后续有效数据的条件时，中间那 1 KiB 需要清零。去掉后段，缺口就落在末尾，必须重新计算可报告的长度。

对照[最后一个结果唤醒批次](../../src/storage/aio/BatchReadJob.cc#L666)，再回到[F2 区间处理](architecture.md#layer-f2)。

**[迁移期间复查布局 · AsyncFuse.cc L3384–3390](../../src/fuse/AsyncFuse.cc#L3384)**

<a href="../../src/fuse/AsyncFuse.cc#L3384">

```cpp
auto layoutTimeout = d.config->migration_layout_timeout();
// 只有缺块且快照超过已配置期限时才额外查询元数据。
if (hasChunkNotFound[0] && layoutTimeout && SteadyClock::now() - inodeTime > *layoutTimeout) {
  // 以此次查询开始时间标记新布局。
  auto timestamp = SteadyClock::now();
  // 按节点编号重取布局，核实缺块是否来自迁移。
  auto rr = co_await withRequestInfo(req, d.metaClient->stat(userInfo, inode.id, std::nullopt, false));
```

</a>

缺块且 inode 快照超过配置的布局时限时重新 stat。布局已变就要重新理解原始偏移。末段短读还需检查 [尾部补零策略](../../src/fuse/AsyncFuse.cc#L3430)，直接读还会对照 [截断序号](../../src/fuse/AsyncFuse.cc#L3462)。把所有短读补到请求长度会误把文件末尾当作内部空洞。

**[最终向内核报告有效字节数 · AsyncFuse.cc L3501–3503](../../src/fuse/AsyncFuse.cc#L3501)**

<a href="../../src/fuse/AsyncFuse.cc#L3501">

```cpp
XLOGF(OP_LOG_LEVEL, "  read bytes, {}", res[0]);
// 发送最终有效前缀，返回后本地缓冲才可归还。
fuse_reply_buf(req, (char *)memh->data(), res[0]);
```

</a>

若归并失败，走 [错误转换](../../src/fuse/AsyncFuse.cc#L3488)。成功路径使用 res[0] 而非分配容量。长度和数据都已确定，才可让内核读这段内存。

## 一个逻辑块跨两个磁盘区间，谁宣布它读完了？

上一节的 finishedCount_ 统计整批作业。先向下追一层。一个作业可能有多个物理段，设备按段返回，作业只有一个最终结果。

**[最后一段负责提交作业结果 · AioStatus.cc L41–55](../../src/storage/aio/AioStatus.cc#L41)**

<a href="../../src/storage/aio/AioStatus.cc#L41">

```cpp
void finishReadSegment(AioReadJob &job) {
  // 同一任务的段由同一个消费者结算，计数保存在任务内以跨轮累积。
  auto &state = job.state();
  // 已失败的段也要计数，未收齐前不能唤醒批次并释放其他段。
  if (++state.finishedReadSegments == state.readSegments.size()) {
    // 全部段都未留下错误时才交付有效数据长度。
    if (state.readResult) {
      // 交给校验阶段的是裁到块尾的请求长度，不能累加各段实际读回的字节数。
      job.setResult(state.dataLength);
    } else {
      // 转交累计错误，调用后任务及所属段都可能随批次销毁。
      job.setResult(makeError(std::move(state.readResult.error())));
    }
    // The final completion can destroy the entire batch, including this segment.
  }
```

</a>

假设作业拆成 S₀、S₁ 两段。S₁ 先返回足够字节，此时 finishedReadSegments 为 1，无法向批次宣布完成。S₀ 随后返回 3072 字节，而该段 requiredLength 为 4096。即使返回值为正，仍然不满足 [所需长度检查](../../src/storage/aio/AioStatus.cc#L67)。最后一段会把此前记录的错误交给作业，不能用 S₁ 成功覆盖它。

提交路径的失败又是另一类情况。[io_uring 的提交收尾](../../src/storage/aio/AioStatus.cc#L240) 会等待在途计数与待结算列表相符。对于还没有错误的作业，[设置资源忙](../../src/storage/aio/AioStatus.cc#L264) 后继续走相同的分段完成计数。这里不能据错误直接断定磁盘读坏了。

### 读到正确字节，为什么下一次仍可能未命中缓存？

**[填充前复查作业结果和条目资格 · StorageOperator.cc L1549–1557](../../src/storage/service/StorageOperator.cc#L1549)**

<a href="../../src/storage/service/StorageOperator.cc#L1549">

```cpp
for (const auto &[job, key] : populateJobs) {
  auto &state = job->state();
  // 扩读取消、结果失败、缓冲缺失或缓存策略已变化时放弃填充。
  if (!state.cachePopulate || !job->result().lengthInfo || !state.localbuf.valid() ||
      !hotChunkCache.canStore(key, state.chunkLen)) {
    continue;
  }
  // 仅在能取得弱身份凭据时缓存，避免长期持有读块。
  if (auto identity = state.chunkHolder.downgrade()) {
```

</a>

假设扩读已取得完整块且校验通过，普通 RDMA 回写随后失败。前面的失败分支会把错误写回每项 lengthInfo。即使内存中的块完整，这里仍会跳过填充。[退出清理](../../src/storage/service/StorageOperator.cc#L1020) 归还的是填充资格，[真正插入](../../src/storage/service/StorageOperator.cc#L1563) 还要求取得对应块身份。等待者被允许再试，不能由此断言它会命中。

## 顺着源码复盘

复盘顺序为 rios_ → batchRead → AioReadJobIterator → finishedCount_ → lengthInfo → res[0]。让第二段先完成，再问第一段是短读、缺块还是一般错误。

**自测**　只有第二段缺失时，能否直接套用内部空洞补零逻辑？留意代码是否已经看到缺口之后的有效字节，再去看 FUSE 的尾部策略。

**关联阅读**　[10　RPC 返回与 RDMA 完成有什么区别？](10-network.md)　·　[回到 FUSE](architecture.md#role-f)

上一篇 [08 块引擎](08-engine.md)　·　[目录](README.md)　·　下一篇 [10 网络完成](10-network.md)
