# 11　共享内存队列如何绕过常规读写路径？

上一篇 [10 网络完成](10-network.md)　·　[目录](README.md)　·　下一篇 [12 重同步](12-recovery.md)

[交接依据](architecture.md#arrows)　/　[F FUSE 详图](images/role-F.svg)　/　[F1 接入](architecture.md#layer-f1)　｜　相关角色　[客户端库](architecture.md#role-c)

[![3FS 系统定位 · FUSE](images/loc-11.svg)](images/loc-11.svg)

普通 FUSE 读写让内核递交请求。另一种入口让应用把数据放进共享内存，把操作参数放入队列。它绕开常规读写递交路径，仍会使用挂载进程的执行器、路由和存储客户端。本章选普通文件与严格批次。

[![F1 接入 · 完成队列是否留足整批空间](images/11-usrbio.svg)](images/11-usrbio.svg)

严格模式先累计到批尾，再一次性检查完成队列容量。即使还放得下两个结果，也不能先领取三项作业中的前两项。

从[按块登记共享数据](../../src/lib/common/Shm.cc#L192)进入。关键判断见[看到批尾时才决定是否领取](../../src/fuse/IoRingQueue.cc#L69)。先区分三块空间。数据缓冲保存用户字节，参数槽保存位置与长度，提交和完成队列保存索引及交接信息。01–03 移交工作，04–05 复用文件路径，06–07 归还结果。

## 01　为什么不能只传一个进程指针？

**[按块登记共享数据 · Shm.cc L192–194](../../src/lib/common/Shm.cc#L192)**

<a href="../../src/lib/common/Shm.cc#L192">

```cpp
auto res = sc.registerIOBuffer(bufStart + blockSize * i, std::min(size - blockSize * i, blockSize));
// 失败只记日志，不重试也不通知该块，首次等待该块的协程可能一直挂起。
if (!res) {
```

</a>

不同进程的虚拟地址可能不同。守护端在自己的映射上按块执行注册，最后一块只取剩余长度。沿 [共享内存注册入口](../../src/lib/common/Shm.cc#L167) 对照 [应用建立 IOV](../../src/lib/api/FuseIo.cc#L509)。建立共享映射和取得可用于传输的注册对象是两步。

**[准备参数槽 · FuseIo.cc L1819–1827](../../src/lib/api/FuseIo.cc#L1819)**

<a href="../../src/lib/api/FuseIo.cc#L1819">

```cpp
args.fileIid = regfd->iid.u64();
// 文件起始字节位置独立于前面的共享内存偏移。
args.fileOff = off;
// 保存请求字节数，最高位另用于标识严格批次的末项。
args.ioLen = len;
// 这里保存一份上下文，完成项实际取自下方写入的 SQE，守护端无需解引用该指针。
args.userdata = userdata;
// 清除复用槽上可能遗留的批尾位，只有显式提交才设置新批尾。
args.setSubmit(false);
```

</a>

以一笔 12288 字节读取为例，文件偏移仍是 1044480，userdata 可以指向应用自己的请求标识。它由调用者解释，消费端负责原样交还。setSubmit(false) 先清掉旧的批尾状态。

**[严格提交与普通提交分开 · FuseIo.cc L1833–1843](../../src/lib/api/FuseIo.cc#L1833)**

<a href="../../src/lib/api/FuseIo.cc#L1833">

```cpp
auto strictBatch = ring.flags & HF3FS_IOR_STRICT_BATCH;
// 严格模式按未提交数偏移写入，普通模式在进程内队列锁下写项并推进共享队头。
auto res = strictBatch ? ring.addSqeOnly(*idx, userdata, iorh.submitted) : ring.addSqe(*idx, userdata);
// 参数槽与提交队列分别检查容量，后者满时本次请求未发布。
if (!res) {
  // Out-of-order completions can free args before the oldest job retires SQEs.
  // 只归还本次参数槽，严格环此前准备的条目和待提交计数都保留。
  ring.slots.dealloc(*idx);
  // 返回暂时无空间，调用方仍须自行重试这笔请求。
  return -EAGAIN;
}
```

</a>

准备阶段选择 addSqeOnly 或 addSqe。放入队列失败时必须退回已拿到的槽并返回 EAGAIN，否则反复遇到队列满会耗尽可用索引。本次未入队的那一项不会产生完成通知，之前已提交的项仍需正常收回。

## 02–03　批次边界和门铃分别做什么？

**[标记批尾后通知 · FuseIo.cc L1890–1902](../../src/lib/api/FuseIo.cc#L1890)**

<a href="../../src/lib/api/FuseIo.cc#L1890">

```cpp
if (ring.flags & HF3FS_IOR_STRICT_BATCH) {
  // submit(0) would re-mark a stale sqe whose slot may have been reused
  // 空批不能标记前一个位置，否则可能改写已复用的参数槽。
  if (iorh.submitted > 0) {
    // 先设置末项长度的最高位，再一次推进队头，守护进程由此识别完整批次。
    ring.submit(iorh.submitted);
  }
  // only strict batches count their IOs, other rings may be submitted from several threads
  // 清零本地待发布数，让下一批从新的共享队头开始。
  iorh.submitted = 0;
}
// 即使没有新批次也提示重新扫描，唤醒写入结果不会转成逐项状态。
ringDoorbell(iorh);
```

</a>

submitted 非零才标记本轮批尾，随后清零并通知。[严格模式领取](../../src/fuse/IoRingQueue.cc#L71) 要看到提交标记且 CQ 有足够空位才领取整批。若只剩一个完成位置，两个请求不能作为一个严格批次被取走。普通模式可以使用不同的拆批策略。

## 04–05　哪条路径把它送进存储层？

**[重用向量读写 · IoRing.cc L392–399](../../src/fuse/IoRing.cc#L392)**

<a href="../../src/fuse/IoRing.cc#L392">

```cpp
auto execRes =
    // 读路径将本环用户身份传给批量读取。
    co_await (forRead_ ? ioExec.executeRead(userInfo_,
                                            // 在协程私有选项副本上应用允许读取未提交数据的环标志。
                                            state.prepareReadOptions(storageIo.read(),
                                                                     flags & HF3FS_IOR_ALLOW_READ_UNCOMMITTED))
                       // 写路径沿用挂载的写选项执行已拆出的块操作。
                       : ioExec.executeWrite(userInfo_, storageIo.write()));
```

</a>

普通文件任务从 [准备各项](../../src/fuse/IoRing.cc#L354) 回到第 6 和第 9 章的 PioV。读选项还会从环的 flags 取得是否允许未提交读取。[对象直通](../../src/fuse/IoRing.cc#L615) 另外处理，再按原始下标回填，不能把对象路径误装成普通文件块。

## 06–07　什么时候可以归还参数槽？

**[先完成条目再发布通知 · IoRing.cc L626–628](../../src/fuse/IoRing.cc#L626)**

<a href="../../src/fuse/IoRing.cc#L626">

```cpp
completeSqes(sqes, res);
// 结果发布后再提示内核复查，其他消费者此时可能已取空完成队列。
poll.publish();
```

</a>

对写操作还可以往前追 [finishWrite](../../src/fuse/IoRing.cc#L601)。发布时各结果已经归位。门铃唤醒和完成项交付没有一一对应关系，一个通知可以对应多个条目。

**[在受保护区中更新完成队列 · IoRingQueue.cc L299–316](../../src/fuse/IoRingQueue.cc#L299)**

<a href="../../src/fuse/IoRingQueue.cc#L299">

```cpp
  for (int i = 0; i < toProc; ++i) {
    // 使用副本中的参数槽号，不能再读已释放的提交位置。
    const auto &sqe = sqes[i];
    // 结果向量按任务内下标排列，非负值是完成字节数。
    auto r = res[i];
    // 将内部负状态码转成客户端负错误号，预留成立时写入不应失败。
    if (!addCqe(sqe.index, r >= 0 ? r : -static_cast<ssize_t>(StatusCode::toErrno(-r)), sqe.userdata)) {
      // 预留与实际容量失配会丢失完成项，现有实现按致命错误处理。
      XLOGF(FATAL, "failed to add cqe");
    }
  }
  // 整批已逐项发布，客户端可能已消费部分结果，此时一次扣回整批预留。
  processing_ -= toProc;
  // 归还一个任务名额，后续扫描可继续领取。
  --outstandingJobs_;
}
// 锁外每批通知一次，等待者醒来后按完成队列实际内容取结果。
sem_post(cqeSem.get());
```

</a>

结果为负时按 errno 语义转换，随后扣除 processing_ 和 outstandingJobs_，离开锁后才发信号。若先唤醒再放入结果，等待者可能看见空环并继续睡眠。

**[消费者竞争同一个尾指针 · FuseIo.cc L1989–2002](../../src/lib/api/FuseIo.cc#L1989)**

<a href="../../src/lib/api/FuseIo.cc#L1989">

```cpp
cqes[filled].index = cqe.index;
// 保留实际传输长度或守护进程换算后的负错误码。
cqes[filled].result = cqe.result;
// 高层线程池把任务下标编码在这里，按它回填结果，短读时只拷回实际读到的字节。
cqes[filled].userdata = cqe.userdata;

// then we inc the tail, to make sure we're the only one taking it as output
// 仅当共享尾部仍等于刚读的下标时才取得消费权，下一位置按环长回绕。
if (!ring.cqeTail.compare_exchange_strong(
        t,
        (t + 1) % ring.entries)) {  // another thread is also popping out cqe, we'll yield
  // 竞争失败不递增输出计数，下一轮可覆盖刚才暂存的候选结果。
  break;
}
```

</a>

先复制字段，再用 CAS 争取这条完成项。竞争失败时不能计入 filled。成功后才 [释放参数槽](../../src/lib/api/FuseIo.cc#L2009)。即使拿到了通知，也必须按返回条数读取结果，用 index 或 userdata 对应原请求。

## 领到整批工作，应用也会一次看到整批结果吗？

设环有 8 项，已经存在 3 项未消费的 CQE，另有 2 项在处理中。根据 [完成空间公式](../../src/fuse/IoRingQueue.cc#L57)，可再承诺的完成位置只有 8 − 1 − 3 − 2 = 2。队首有一个 3 项的严格批次，后面还有一个单项批次。

**[看到批尾时才决定是否领取 · IoRingQueue.cc L69–83](../../src/fuse/IoRingQueue.cc#L69)**

<a href="../../src/fuse/IoRingQueue.cc#L69">

```cpp
cnt++;
// 只有遇到已标记的最后一项才能确定完整批长。
if (args.getSubmit()) {
  // 放不下整批就停止，不能越过它先领取后面的批次。
  if (cqeAvail < cnt) break;
  // 按确定的边界生成一个独立任务。
  jobs.emplace_back(claimJob(head, cnt));
  // 下一批从刚才的批尾之后开始，必要时回绕。
  head = (spt + i + 1) % entries;
  // 本轮剩余容量也要扣除刚预留的槽位。
  cqeAvail -= cnt;
  // 清零后重新统计下一批长度。
  cnt = 0;
  // 达到调用方本轮任务配额就结束扫描。
  if ((int)jobs.size() == maxJobs) break;
```

</a>

前一个批次放不下就 break。不能跳过它先取后面的小批次。消费者拿走一个旧 CQE 后，可承诺位置变为 3，下一次扫描才有机会领取队首批次。这个选择保留了批次边界，代价是队首大批次可能让后续工作等待。

**换一个条件推演**　把批尾标志放在第三项，先让消费者腾出两个槽，再多腾出一个。领取是按批检查的，完成项却可以逐条发布。两种粒度并存，看到第一条完成记录也不能推算整批已结束。

对照[写完一条就公布新的队头](../../src/fuse/IoRing.h#L565)，再回到[F1 接入](architecture.md#layer-f1)。

**[写完一条就公布新的队头 · IoRing.h L565–576](../../src/fuse/IoRing.h#L565)**

<a href="../../src/fuse/IoRing.h#L565">

```cpp
auto &cqe = cqeSection[h];
// 返回原参数槽号，让客户端知道应归还哪一槽。
cqe.index = idx;
// 保存实际字节数或已转换的负错误号。
cqe.result = res;
// 将提交时的用户指针随结果返还。
cqe.userdata = userdata;

// 先写完结果再推进头标，客户端此后可以取走该项。
cqeHead.store((h + 1) % entries);
// 成功表示结果已发布，整批通知由外层统一发送。
return true;
```

</a>

完成端在循环内逐项调用 addCqe，每一项都有自己的 cqeHead.store。循环外才执行 sem_post。[主动取结果的一端](../../src/lib/api/FuseIo.cc#L1968) 可以先查 cqeCount。因此轮询者可能看到部分完成项，即使整批的通知尚未发出。

当应用只给两个结果位置时，[min_results 还会被截到容量](../../src/lib/api/FuseIo.cc#L1953)。消费端应按实际返回的条数处理，再继续等待剩余项。严格领取、完成可见和应用一次取走多少条是三种不同的边界。

## 顺着源码复盘

复盘顺序为 prep_io → submitted → submit_ios → jobsToProcStrict → process → completeSqes → wait_for_ios。按顺序标出槽号、参数、批尾、结果和归还动作。

**自测**　应用提交成功后马上覆盖写缓冲会发生什么？服务器取数可能还没有开始。严格批次只规定工作边界，调用者仍需等对应完成，且要检查结果。

**关联阅读**　[06　一笔跨块写入会拆成几个操作？](06-layout.md)　·　[回到 FUSE](architecture.md#role-f)

上一篇 [10 网络完成](10-network.md)　·　[目录](README.md)　·　下一篇 [12 重同步](12-recovery.md)
