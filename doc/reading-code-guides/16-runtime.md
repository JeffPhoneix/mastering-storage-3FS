# 16　协程、锁与限流如何约束在途请求？

上一篇 [15 对象与键](15-blob.md)　·　[目录](README.md)　·　下一篇 [回到总图](README.md)

[交接依据](architecture.md#arrows)　/　[S Storage 详图](images/role-S.svg)　/　[S3 后台与准入](architecture.md#layer-s3)　｜　相关角色　[RPC 与 RDMA](architecture.md#role-n)

[![3FS 系统定位 · Storage](images/loc-16.svg)](images/loc-16.svg)

同一笔写入可能被拒绝在处理池入口，也可能已经开始却仍等磁盘或网络。看到“请求在途”时先问它占着什么，后面还缺什么。队列位置、使用中的磁盘 I/O 数和未来可消耗的字节预算，单位各不相同。

[![S3 后台与准入 · 调用方最终能拿到 Permit 吗](images/16-runtime.svg)](images/16-runtime.svg)

在授予后画出局部 Permit 的作用域。取消若抢在移动之前发生，调用者拿不到许可，但已扣除的额度仍有归还者。

从[交接失败时谁回复](../../src/common/net/Processor.cc#L301)进入。关键判断见[最后决定是否把许可交给调用方](../../src/storage/service/UserQosFairQueue.cc#L629)。01 比较处理池的入队方式。02–05 追踪准入和释放。06 从返回路径核对资源守卫。下面选取不同限流实现解释各自约束，不能假定所有方法都经过全部关卡。

## 01　池满了，调用者还能等到结果吗？

**[交接失败时谁回复 · Processor.cc L301–309](../../src/common/net/Processor.cc#L301)**

<a href="../../src/common/net/Processor.cc#L301">

```cpp
if (pool->tryEnqueue(processSerdeRequest(std::move(buf), packet, tr, receivedAt))) {
  // 入队成功后改由请求协程退出守卫归还处理名额。
  guard.dismiss();
} else {
  // 普通入队只返回成败，即使因池停机拒收也统一记为池满，由入口守卫归还名额。
  refuseSerdeRequest(packet, std::move(tr), flags, RefuseReason::PoolFull);
}
// 专用池拒收也不回退到通用执行器，以免绕过其容量限制。
return;
```

</a>

Processor 将处理任务交给池。成功后撤销当前守卫，[真正处理协程的守卫](../../src/common/net/Processor.cc#L233) 会负责减计数。队列满则立刻拒绝。若交接后两边都减计数，接下来的限流会低估在途请求。

**[不同队列后端有不同入口 · DynamicCoroutinesPool.cc L1357–1362](../../src/common/utils/DynamicCoroutinesPool.cc#L1357)**

<a href="../../src/common/utils/DynamicCoroutinesPool.cc#L1357">

```cpp
bool DynamicCoroutinesPool::tryEnqueue(CoTask<void> &&task) {
  // 启用策略时检查共享等待空间和完全停机标记。
  return keyedQueue_ ? keyedQueue_->tryPushUnkeyed(std::move(task))
                     // 普通模式只尝试获取一次可写信号，失败即释放临时任务。
                     : queue_.try_enqueue(std::make_unique<CoTask<void>>(std::move(task)));
}
```

</a>

该池依据 keyedQueue_ 选择实现。这里是非阻塞尝试，对照 [可以等待的入队](../../src/common/utils/DynamicCoroutinesPool.cc#L1369)。直接拒绝能限制内存和尾部排队，代价是客户端要决定何时再来。没有上限的等待则可能积累已经超过请求期限的任务。

**[普通队列消费与退出 · DynamicCoroutinesPool.cc L1520–1530](../../src/common/utils/DynamicCoroutinesPool.cc#L1520)**

<a href="../../src/common/utils/DynamicCoroutinesPool.cc#L1520">

```cpp
while (true) {
  // 取走指针即归还一个排队空位，业务执行可能尚未开始。
  auto task = co_await queue_.co_dequeue();
  // 空指针只用于要求一个消费者退出。
  if (task == nullptr) {
    // 结束循环并触发作用域中的退出记账。
    co_return;
  }

  // 等待业务协程并检查是否有未被业务层消化的异常。
  auto result = co_await folly::coro::co_awaitTry(std::move(*task));
```

</a>

普通路径没有任务时挂起，收到空任务时退出。每次取出的任务仍要等待执行完成。按键队列另有 [独立停机路径](../../src/common/utils/DynamicCoroutinesPool.cc#L1406)，不要用空指针退出的细节解释所有后端。

## 02–05　一个操作占用两块盘怎么办？

**[逐盘检查用户与容量 · UserQosFairQueue.cc L524–534](../../src/storage/service/UserQosFairQueue.cc#L524)**

<a href="../../src/storage/service/UserQosFairQueue.cc#L524">

```cpp
for (const auto &c : req.charges) {
  // 首次访问按盘号建立状态，后续调度可直接按键查找。
  auto &disk = state->disks[c.diskIndex];
  // 有任何排队者时不能凭空闲槽位越过已有顺序。
  uncontended &= disk.heads.empty() && disk.inFlight <= maxInFlight - c.ios;
  // 只查询当前用户，不为尚未获准的检查创建空流。
  auto it = disk.flows.find(uid);
  // 任一盘上该用户已有积压且达到上限就拒绝整批，每批只算一个等待名额，获准后不再计入。
  if (it != disk.flows.end() && !it->second.waiting.empty() && it->second.waiting.size() >= maxPendingPerUid) {
    co_return std::nullopt;
  }
```

</a>

在同一把状态锁下查看这笔请求的所有 charge。假设两块盘各允许 8 个在途操作，各占 7 个，新请求在第一块需要 1 个、第二块需要 2 个，第二块不能走无争用快路。若先占第一块再无限等第二块，会把等待扩散到本来有空间的磁盘。

**[许可的析构归还原始计费项 · UserQosFairQueue.cc L460–465](../../src/storage/service/UserQosFairQueue.cc#L460)**

<a href="../../src/storage/service/UserQosFairQueue.cc#L460">

```cpp
UserQosFairQueue::Permit::~Permit() {
  // 状态指针为空表示没有授权或责任已转走。
  if (state_) {
    // 批量释放并触发等待队列重新调度。
    state_->release(charges_);
  }
```

</a>

[等待之前](../../src/storage/service/UserQosFairQueue.cc#L587) 注册唤醒对象，离开锁后再等待。超时与授予可能相遇，要在 [恢复后重新取得状态](../../src/storage/service/UserQosFairQueue.cc#L612)。成功取得的 Permit 持有自己的 charges，离开作用域时归还。对照 [读批次完成后释放](../../src/storage/service/StorageOperator.cc#L1277) 和 [写转发前释放](../../src/storage/service/StorageOperator.cc#L2626)，两个位置对应的工作不同。

## 另一种预算　能等多久才有带宽？

**[把消耗换算成未来时间 · TokenBucketRateLimiter.h L151–164](../../src/common/utils/TokenBucketRateLimiter.h#L151)**

<a href="../../src/common/utils/TokenBucketRateLimiter.h#L151">

```cpp
uint64_t newTat = base + cost;
// Allowed at time (newTat - burst); reject without charging if that exceeds maxWait.
// 只等待超出突发窗口的部分，先比较再相减以避免负值回绕。
uint64_t wait = newTat - now > burst ? newTat - now - burst : 0;
// 恰好等于允许等待时长仍可预留，超过才拒绝。
if (wait > maxWaitNanos) {
  // 拒绝只保证本桶本次未扣费，不会撤销调用者在其他维度已取得的预留。
  return std::nullopt;
}
// 比较交换成功才占有该位置，失败时回调须把最新队尾写回 tat。
if (compareExchange(tat, newTat)) {
  // 返回有值的等待时长，零也表示已经成功计费。
  return Duration{std::chrono::nanoseconds(wait)};
}
```

</a>

假设新截止点比现在晚 12 毫秒，允许突发抵扣 5 毫秒，就还要等 7 毫秒。最大等待只有 6 毫秒则拒绝且不推进 tat。能等 7 毫秒时还须 CAS 成功，同一份突发额度不能被两个并发请求领取。这里返回等待长度，睡眠由调用者安排。

## 06　失败分支也能把名额还回去吗？

**[已取得的信号量才归还 · SemaphoreGuard.h L19–28](../../src/common/utils/SemaphoreGuard.h#L19)**

<a href="../../src/common/utils/SemaphoreGuard.h#L19">

```cpp
~SemaphoreGuard() { release(); }

// 可在作用域结束前主动让出名额，之后析构不会重复归还。
void release() {
  // 获取失败或已经释放时不允许凭空增加一份许可。
  if (acquired_) {
    // 归还交给信号量决定是抵扣缩容欠额还是供其他请求使用。
    semaphore_.signal();
    // 清除本次归还责任，使后续释放成为空操作。
    acquired_ = false;
```

</a>

把 acquired_ 当成一张收据。显式 release 后清掉标志，析构再次经过这里也不会重复 signal。跟到 [写服务的 tryWait](../../src/storage/service/StorageOperator.cc#L1661)，把未获准、获得后失败、正常结束三条路径并排画出来。重试还要受第 4 章的总预算约束。

## 调度器已授予许可，调用者为何还能拿到空结果？

沿第一个等待者的时间线走一遍。它已经入队，另一笔 I/O 恰好归还额度，此时调用方又撤销了请求。要同时回答两个问题。谁能继续执行？刚才记到盘上的用量由谁归还？

[![已经授予的额度最终交给谁](images/16-cases.svg)](images/16-cases.svg)

**[先取得等待结果，保留异常信息 · UserQosFairQueue.cc L603–609](../../src/storage/service/UserQosFairQueue.cc#L603)**

<a href="../../src/storage/service/UserQosFairQueue.cc#L603">

```cpp
auto remaining = maxWait - (RelativeTime::now() - req.arrival);
// 把通知或异常收进结果，先处理并发授权再决定是否返回失败。
auto notified = co_await folly::coro::co_awaitTry(
    // 负余量按零处理，转为定时器所用的微秒时舍去不足一微秒的部分。
    folly::coro::timeoutNoDiscard(std::move(future), std::max(remaining, Duration::zero()).asUs()));
// 临时许可在锁外析构，取消与授权同时发生时也能安全归还。
Permit permit;
```

</a>

**[在锁内区分还在排队与已经获准 · UserQosFairQueue.cc L614–627](../../src/storage/service/UserQosFairQueue.cc#L614)**

<a href="../../src/storage/service/UserQosFairQueue.cc#L614">

```cpp
  std::lock_guard lock(state->mutex);
  // 仍在队列说明等待先结束，必须主动撤回协程帧中的地址。
  if (req.linked) {
    // 按未授权移除，不为超时或取消额外收费。
    state->remove(req, false, wakeups);
    // 原本被此请求挡住的后继现在可以重新竞争。
    state->dispatch(req.charges, wakeups);
  }
  // 已授权时先接管槽位，即使稍后判定取消也不会泄漏。
  if (req.granted) {
    // 将整批归还责任转入临时许可，离开临界区后才可能释放。
    permit = Permit{state, std::move(req.charges)};
  }
}
```

</a>

**[最后决定是否把许可交给调用方 · UserQosFairQueue.cc L629–633](../../src/storage/service/UserQosFairQueue.cc#L629)**

<a href="../../src/storage/service/UserQosFairQueue.cc#L629">

```cpp
if (notified.hasException() || cancel.isCancellationRequested() || !req.granted) {
  co_return std::nullopt;
}
// 成功时把唯一的归还责任移给调用方。
co_return std::move(permit);
```

</a>

**换一个条件推演**　在授予的一刻暂停，再把取消插到返回前。队列已经扣账，但调用者仍可得到空值。检查归还次数要追踪 Permit 当前由谁持有，不能只盯着 granted。

对照[许可的析构归还原始计费项](../../src/storage/service/UserQosFairQueue.cc#L460)，再回到[S3 后台与准入](architecture.md#layer-s3)。

| 重新拿锁时的情况 | 本次结果 | 额度去向 |
|---|---|---|
| 仍挂在等待队列 | 移除请求并再调度，未获准时返回空 | 没有取得额度 |
| 已授予，等待没有异常，取消检查通过 | 返回持有计费项的许可 | 调用方使用完毕后释放 |
| 已授予，但等待有异常或已经观察到取消 | 返回空 | 局部许可离开作用域，析构时归还 |

最后一行最容易漏读。若先看取消就直接返回，已经授出的额度会失去归还者。现在把等待预算改成零，也不能仅看时长判断是否成功，仍要看锁内状态和最终检查。

还有两个外观相似的结果值得分开。[关闭上限或没有计费项](../../src/storage/service/UserQosFairQueue.cc#L476) 时返回的是一个默认构造的 Permit，外层 optional 有值，允许继续。上表中的空结果是 nullopt，调用方并未拿到许可。

## 顺着源码复盘

复盘整笔请求。打开时确认会话与权限，分块时换算地址，选链时确认路由，传输时保护缓冲，复制时等回程，读取时合并有效区间，异常时区分结果未知和明确失败。最后逐个注销未完成的责任。

**自测**　看到处理池队列很短，能断言存储负载很低吗？继续核对已经出队的协程、各盘在途量、等待远端确认的请求与网络完成上下文。它们不会全部体现在同一个队列长度里。

**关联阅读**　[10　RPC 返回与 RDMA 完成有什么区别？](10-network.md)　·　[回到 Storage](architecture.md#role-s)

上一篇 [15 对象与键](15-blob.md)　·　[目录](README.md)　·　下一篇 [回到总图](README.md)
