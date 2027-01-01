# 10　RPC 返回与 RDMA 完成有什么区别？

上一篇 [09 读取与空洞](09-read.md)　·　[目录](README.md)　·　下一篇 [11 共享内存](11-usrbio.md)

[交接依据](architecture.md#arrows)　/　[N RPC 与 RDMA 详图](images/role-N.svg)　/　[N1 请求分派](architecture.md#layer-n1)　｜　相关角色　[客户端库](architecture.md#role-c)

[![3FS 系统定位 · RPC 与 RDMA](images/loc-10.svg)](images/loc-10.svg)

读请求里有一块由客户端提供、服务端可能写入的内存。如果请求超时，客户端希望立刻复用它。问题在于停止等待响应和远端不再访问这块内存，可能发生在不同时间。

[![N1 请求分派 · 用哪个标识找回等待者](images/10-network.svg)](images/10-network.svg)

把 RPC 等待项和数据传输上下文分别记账。前者随消息或超时被唤醒，后者依靠完成事件找回。判断应用缓冲能否复用时要看后者的寿命。

从[检查整批远端地址](../../src/client/storage/StorageMessenger.cc#L50)进入。关键判断见[安排超时再等待](../../src/common/serde/ClientContext.h#L197)。以普通远端写入为例。01–02 看消息，03–04 看数据，05–06 回到消息。普通 TCP、内联值、受保护的拉取协议有各自的条件。不能把 RDMA 完成队列画进所有 RPC。

## 01　发包之前，谁判断超时风险？

**[检查整批远端地址 · StorageMessenger.cc L50–55](../../src/client/storage/StorageMessenger.cc#L50)**

<a href="../../src/client/storage/StorageMessenger.cc#L50">

```cpp
needsFence = std::any_of(request.payloads.begin(), request.payloads.end(), [](const auto &io) {
  // 有效性只看远端地址是否非零，即使长度为零也按已暴露处理。
  return io.rdmabuf.valid();
});
// 拉取票据有效且所有旧式描述符都已清空，才完全由拉取协议管理生命周期。
protectedProtocol = request.rdmaPull.valid() && !needsFence;
```

</a>

批读只要有一个直接远端缓冲就会影响整次请求的处理。拉取协议还要求没有这类地址才采用相应保护判断。[写和副本更新分支](../../src/client/storage/StorageMessenger.cc#L57) 则遍历链式载荷，区分内联数据、元数据操作及缓冲检查协议。

**[把决策写进本次请求选项 · StorageMessenger.cc L116–123](../../src/client/storage/StorageMessenger.cc#L116)**

<a href="../../src/client/storage/StorageMessenger.cc#L116">

```cpp
auto requestOptions = options ? *options : net::UserRequestOptions{};
// 覆盖调用方选项，等待响应超时且已绑定传输时，置位会等待 closeIB 并降低该地址优先级。
// 清除此位仍会触发连接检查，超时错误照常返回。
requestOptions.closeTransportOnTimeout = needsFence;
// 后续序列化和错误日志统一读取本次调用持有的副本。
options = &requestOptions;
// 将候选地址交给网络层建立调用上下文，由其选择健康连接。
auto clientCtx = client.serdeCtx(addresses);
```

</a>

看 [策略覆盖](../../src/client/storage/StorageMessenger.cc#L112) 后再读赋值。对于纯消息方法还有 [编译期类型检查](../../src/client/storage/RpcRdmaSafety.h#L31)。每次超时都关连接会拖累同一连接上的其他请求，忽略所有超时又可能过早复用内存。这里先按协议决定是否需要隔离。

## 02　相同连接上的回复靠什么区分？

**[消息与等待项共享 UUID · ClientContext.h L126–137](../../src/common/serde/ClientContext.h#L126)**

<a href="../../src/common/serde/ClientContext.h#L126">

```cpp
auto writeItemResult = net::WriteItem::createMessage(packet, options);
// 超大消息等构包错误发生在发送前，此时等待项已登记。
if (UNLIKELY(!writeItemResult)) {
  // 通过失败通知摘除等待项，避免表中残留即将销毁的引用。
  net::Waiter::instance().sendFail(uuid);
  // 将具体编码错误交还调用者，保留未发送标记。
  co_return makeError(std::move(writeItemResult.error()));
}
// 接管写项，后续将其移入传输的写列表。
auto writeItem = std::move(*writeItemResult);
// 写项也保存关联号，供传输绑定连接或报告某笔发送失败。
writeItem->uuid = uuid;
```

</a>

打包失败必须给等待表发送失败通知。成功后沿 [Transport 发送](../../src/common/serde/ClientContext.h#L171) 追入连接，关注谁拥有 writeItem。这个 UUID 用来找到本次网络调用，无法替代第 7 章跨重试使用的通道序号。

**[安排超时再等待 · ClientContext.h L197–199](../../src/common/serde/ClientContext.h#L197)**

<a href="../../src/common/serde/ClientContext.h#L197">

```cpp
net::Waiter::instance().schedule(uuid, options.timeout);
// 响应、超时或发送失败取得等待项后写入结果并唤醒，迟到响应按编号丢弃。
co_await item.baton;
```

</a>

[定时入口](../../src/common/net/Waiter.cc#L74) 将 UUID 与到期时刻联系起来。唤醒后要 [检查状态](../../src/common/serde/ClientContext.h#L216)，成功才继续解析负载。baton 有信号只说明可以继续判断，失败或超时也需要把调用者叫醒。

**换一个条件推演**　假设先观察到 RPC 超时。先沿请求选项检查连接是否需要关闭，再去查数据操作的完成和缓冲区持有者。仅销毁消息等待项无法证明远端访问已经停止。

对照[完成队列用工作标识找回上下文](../../src/common/net/ib/IBSocket.cc#L955)，再回到[N1 请求分派](architecture.md#layer-n1)。

**[处理侧保留负载的所有者 · Processor.cc L233–246](../../src/common/net/Processor.cc#L233)**

<a href="../../src/common/net/Processor.cc#L233">

```cpp
auto guard = folly::makeGuard([&] { subProcessing(); });
// 包里的载荷只是一段视图，协程参数负责延长底层存储的寿命。
(void)buf;  // Keep packet.payload alive.
// 按实际传输类型选择服务表，再用服务号定位实现和方法查找函数。
auto &service = serdeServices_.getServiceById(packet.serviceId, tr->isRDMA());
// 上下文接管连接引用并沿用原始接收时间，将排队耗时计入预算。
serde::CallContext ctx(packet, std::move(tr), service, receivedAt);
// 鉴权失败已走错误响应路径，只有通过者继续。
if (authorizeSerdeCall(ctx, service)) {
  // 在处理线程读取本次生效的过期检查和压缩配置。
  configureSerdeCall(ctx);
  // 未注册的服务或方法在此走 invalidId，有效方法正常返回且尚未自行响应时由框架发送结果。
  co_await ctx.handle();
}
```

</a>

服务端 [分配处理任务](../../src/common/net/Processor.cc#L301) 后按 serviceId 和传输类型定位服务。buf 仍在协程帧中，保证 packet.payload 引用有效。鉴权和上下文设置先于 handle。过载时可在进入这里前就被拒绝。

## 03–04　投递返回错误，为什么还要等？

**[先处理尚未结清的完成通知 · IBSocket.cc L1758–1767](../../src/common/net/ib/IBSocket.cc#L1758)**

<a href="../../src/common/net/ib/IBSocket.cc#L1758">

```cpp
bool completionPending = false;
// 返回码表示提交成败，输出标志独立表示是否存在终结完成。
auto ret = rdmaPostWR(ctx, completionPending, postSend);
// 全部成功和部分成功后补投排空请求都必须等待。
if (completionPending) {
  // A partial post also has a terminal drain WR. Keep its context, buffers and
  // all reserved credits until that completion has been consumed.
  // 直到轮询端处理末项才允许清理守卫释放额度和登记。
  co_await ctx.baton;
}
```

</a>

把一串工作请求投给网卡时可能只有前缀成功。如果先看 ret 就销毁栈上的 ctx，前缀的完成事件还可能携带对它的引用。[部分投递的收尾请求](../../src/common/net/ib/IBSocket.cc#L1928) 设置带信号的 drain，随后仍要求等待。

**[完成队列用工作标识找回上下文 · IBSocket.cc L955–960](../../src/common/net/ib/IBSocket.cc#L955)**

<a href="../../src/common/net/ib/IBSocket.cc#L955">

```cpp
int IBSocket::onRDMAFinished(const ibv_wc &wc, Events &) {
  // 从末项标识取回提交协程持有的上下文。
  WRId wr(wc.wr_id);
  // 先记录完成时间再通知等待方，不生成字节流读写事件。
  wr.rdmaPostCtx()->finish();
  return 0;
```

</a>

这里读 wc.wr_id，定位投递上下文并调用 finish。回到 [投递方](../../src/common/net/ib/IBSocket.cc#L1769)，分别判断投递错误和完成状态。一次网卡完成没有携带“整个文件写入成功”的业务结论。

## 同一个超时，连接和地址会发生什么？

沿第 01 步生成的 closeTransportOnTimeout 追到实际消费者。下面只讨论 IOWorker 提供连接、等待项返回 kTimeout 的路径。调用者直接传 Transport 时，前面的 [连接来源判断](../../src/common/serde/ClientContext.h#L218) 就会改变路线。

**[先找本次使用的连接和地址 · ClientContext.h L223–231](../../src/common/serde/ClientContext.h#L223)**

<a href="../../src/common/serde/ClientContext.h#L223">

```cpp
auto *ioWorker = std::get<net::IOWorker *>(connectionSource_);
// 优先使用实际发送地址，没有传输记录时退回候选首地址。
auto checkAddr = item.transport ? item.transport->serverAddr() : destAddrs_.front();
// 尚无绑定的传输就无法关闭具体连接，后面仍可按地址检查。
if (!item.transport) {
  XLOGF(INFO, "req timeout but no transport");
// 是否关闭由本次选项决定，依赖单边访问隔离的调用需等待关闭。
} else if (options.closeTransportOnTimeout) {
  XLOGF(INFO, "req timeout and close transport {}", fmt::ptr(item.transport.get()));
```

</a>

| 条件 | 对连接的处理 | 对后续选择的影响 |
|---|---|---|
| 没有 transport | 不能关闭不存在的对象 | 以目标列表首地址为检查依据 |
| 有连接且要求隔离 | 等待 closeIB，再标记当前地址失败 | 后续多地址选择可优先其他地址 |
| 有连接且允许保留 | 沿用连接 | 仍要检查存活情况 |

**[连接端点和单地址检查的选择 · ClientContext.h L245–253](../../src/common/serde/ClientContext.h#L245)**

<a href="../../src/common/serde/ClientContext.h#L245">

```cpp
}
// 有完整端点身份时按端点检查，保留连接的策略也会走到这里。
if (item.transport && !item.transport->endpoint().empty()) {
  // 零时长禁用空闲淘汰，仍检查该组 RDMA 连接的状态。
  ioWorker->checkConnections(item.transport->endpoint(), Duration::zero());
} else {
  // Without an outgoing endpoint identity, retain address-based checking.
  // 缺少端点信息时按先前选定的单个地址发起检查。
  ioWorker->checkConnections(checkAddr, Duration::zero());
```

</a>

关闭连接、降低某地址的优先级、发起存活检查分别针对传输对象、寻址选择和后续探测。它们都没有读取业务提交记录。若超时的是第 7 章的写，仍要沿相同业务标识检查副本结果。若是读，还要检查已经暴露给对端的缓冲区由哪种协议保护。

## 顺着源码复盘

05–06 继续沿客户端 [响应反序列化](../../src/common/serde/ClientContext.h#L289) 回到调用层。复盘时画两列，左列填 UUID、timeout 和 item.status，右列填 WRId、completionPending 和 ctx.status。只允许画源码中确有等待关系的箭头。

**自测**　响应等了很久，能否只看超时值决定何时复用缓冲？先检查协议是否公开远端地址，再核对超时隔离策略和未完成工作。永久设备故障下的最长等待时间无法从这段成功路径推出。

**关联阅读**　[09　一次读请求何时可以交还缓冲区？](09-read.md)　·　[回到 RPC 与 RDMA](architecture.md#role-n)

上一篇 [09 读取与空洞](09-read.md)　·　[目录](README.md)　·　下一篇 [11 共享内存](11-usrbio.md)
