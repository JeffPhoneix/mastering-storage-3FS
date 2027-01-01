# 04　一次元数据请求为什么可以重试？

上一篇 [03 打开文件](03-namespace.md)　·　[目录](README.md)　·　下一篇 [05 缓存一致性](05-cache.md)

[交接依据](architecture.md#arrows)　/　[K FDB 接口 详图](images/role-K.svg)　/　[K1 提交契约](architecture.md#layer-k1)　｜　相关角色　[Meta](architecture.md#role-m)　·　[客户端库](architecture.md#role-c)

[![3FS 系统定位 · FDB 接口](images/loc-04.svg)](images/loc-04.svg)

设一个递归删除请求已经提交，回包丢失。客户端观察到的是超时。再次执行删除可能得到“名字不存在”，而用户更想知道原来的请求是否成功。沿 [RemoveOp 的选择条件](../../src/meta/store/ops/Remove.cc#L57) 进入本章，假设请求 UUID 有效且重发时保持不变。

[![K1 提交契约 · 允许重试可能已提交的错误吗](images/04-transactions.svg)](images/04-transactions.svg)

提交请求已经发出，客户端只知道没有拿到确定结果。先看错误谓词允许什么，再看重放时能否按原身份找回结果。两个判断缺一不可。

从[客户端的时间预算](../../src/client/meta/MetaClientImpl.cc#L684)进入。关键判断见[提交结果未知时收窄重试条件](../../src/fdb/FDBRetryStrategy.h#L123)。01–04 跟踪第一次执行。05–07 假定第一次结果记录尚未清理。第 07 章将对照存储侧的通道去重，两者的保存期限和作用对象都不同。

## 01–02　重试的是请求还是事务？

**[客户端的时间预算 · MetaClientImpl.cc L684–692](../../src/client/meta/MetaClientImpl.cc#L684)**

<a href="../../src/client/meta/MetaClientImpl.cc#L684">

```cpp
auto opName = MetaSerde<>::getRpcName(req);
// 选点和 RPC 共用毫秒级退避状态，等待间隔逐次倍增。
ExponentialBackoffRetry backoff(retryConfig.retry_init_wait().asMs(),
                                retryConfig.retry_max_wait().asMs(),
                                retryConfig.retry_total_time().asMs());
// 为本次逻辑请求建立跨重试复用的网络选项。
auto options = net::UserRequestOptions();
// 此路径仅覆盖单次超时，发送次数沿用网络选项默认值。
options.timeout = retryConfig.rpc_timeout();
```

</a>

一次网络等待使用 rpc_timeout，退避策略另有初始等待、最大等待和总时长。网络暂时失败可以重新选点，RPC 超时则只证明调用者没有按时拿到答案。进入服务端后还有自己的事务重试循环。

**[由操作声明适用范围 · Operation.h L333–343](../../src/meta/store/Operation.h#L333)**

<a href="../../src/meta/store/Operation.h#L333">

```cpp
Uuid clientId, requestId;
// 保存本次调用的只读属性，后续据此限制查重和提交。
auto readonly = handler.isReadOnly();
// 只对写操作询问去重策略，由具体请求决定是否提供一对有效标识。
auto idem = !readonly && operation_.needIdempotent(clientId, requestId);
// 启用去重后，读取旧记录必须先于任何业务修改。
if (idem) {
  // 统计进入幂等路径的尝试次数，实际命中另由完成守卫统计。
  OperationRecorder::server().addIdempotentCount();
  // 查到已提交结果就直接重放，避免重复删除或再次交换两个名字。
  IDEMPOTENT_CHECK();
```

</a>

先判断只读，再询问具体 operation。递归删除或启用相应配置的普通删除可走这条路，前提是标识有效。没有选中幂等路径的处理见 [普通提交](../../src/meta/store/Operation.h#L368)。不要把所有重试都描述成恰好一次执行。

**[从同一个键查找结果 · Idempotent.h L75–88](../../src/meta/store/Idempotent.h#L75)**

<a href="../../src/meta/store/Idempotent.h#L75">

```cpp
Record<Void> record;
// 填入客户端标识以限定重放范围。
record.clientId = clientId;
// 复用本次请求号定位之前提交的结果。
record.requestId = requestId;
// 使用普通事务读，让同键的并发写入参与提交冲突检测。
auto res = co_await txn.get(record.packKey());
// 存储读取失败交给外层重试策略判断，不能据此重复执行业务。
CO_RETURN_ON_ERROR(res);
// 首次查重读空才执行业务，失败后重置事务再读空则只保存错误。
if (!res->has_value()) {
  // 用空可选值与已记录的失败结果区分开。
  co_return std::nullopt;
}
```

</a>

记录由调用方和请求共同定位。缺失时才继续。[重复命中分支](../../src/meta/store/Operation.h#L319) 将已保存结果直接交回。重发若换了请求 ID，即使路径和参数相同也失去这种关联。

## 03–04　业务修改与回执能否分开写？

**[同一事务写入结果 · Operation.h L345–351](../../src/meta/store/Operation.h#L345)**

<a href="../../src/meta/store/Operation.h#L345">

```cpp
auto result = co_await handler(txn);
// 拿到正常响应时，业务写入和可重放的结果需要一起生效。
if (result) {
  // 把响应登记在同一事务，登记失败就跳过提交并返回错误。
  CO_RETURN_ON_ERROR(co_await Idempotent::store(txn, clientId, requestId, result));
  // 一并提交元数据和结果，提交状态不明时下一轮可先按原键查证。
  CO_RETURN_ON_ERROR(co_await txn.commit());
```

</a>

若先提交删除，之后另写结果，二者之间的停机会让后续请求无法判断删除是否发生。这里把结果写进同一事务，提交失败的处理由外层接管。代价是每个适用的请求多读写一条记录，还要 [清理历史记录](../../src/meta/store/Idempotent.h#L143)。

**[确定性结果也可能需要保存 · Operation.h L356–362](../../src/meta/store/Operation.h#L356)**

<a href="../../src/meta/store/Operation.h#L356">

```cpp
txn.reset();
// 复查命中时用并发请求的结果替代本轮错误，未命中也会重新登记该键的读冲突。
IDEMPOTENT_CHECK();
// 新视图仍未命中时只写入失败结果，避免重做已确定的失败操作。
CO_RETURN_ON_ERROR(co_await Idempotent::store(txn, clientId, requestId, result));
// 等待仅含结果记录的事务提交，提交失败优先交给外层策略处理。
CO_RETURN_ON_ERROR(co_await txn.commit());
```

</a>

对进入该分支的结果，先 reset 放弃本次业务修改，重新查重，再保存结果。重查避免在先前尝试和重置之间有人已经完成同一个请求。可重试的暂态错误不应被永久记为最终答案。

**[FoundationDB 的成功标记 · FDBTransaction.cc L744–748](../../src/fdb/FDBTransaction.cc#L744)**

<a href="../../src/fdb/FDBTransaction.cc#L744">

```cpp
CHECK_FDB_ERRCODE(op, result.error());
// 仅确认提交成功后开放版本查询，纯读事务仍可能没有提交版本。
commitSucceeded_ = true;
// 有目录依赖的跟踪事务还会等待 Writer::complete 返回，目录通知失败不改写本次提交结果。
co_return Void{};
```

</a>

从 [真正调用底层提交](../../src/fdb/FDBTransaction.cc#L737) 读到此处。返回值经过错误检查，之后才置成功。这里解释的是 FDB 适配层的控制流，外部集群如何复制日志由 FoundationDB 实现决定。

## 05–07　为什么不能遇错就重做？

**[由重试策略决定是否继续 · Operation.h L291–301](../../src/meta/store/Operation.h#L291)**

<a href="../../src/meta/store/Operation.h#L291">

```cpp
operation_.retry(result.error());
// 等待策略检查错误类型和次数，可重试时由底层错误处理或显式重置准备下一轮。
auto retry = co_await strategy.onError(txn.get(), result.error());
// 非事务错误、次数耗尽或退避失败都会在这里结束重试。
if (retry.hasError()) {
  // 采用策略返回的错误作为最终状态。
  result = makeError(retry.error());
  break;
}
// 守卫的尝试次数初值为一，每获准重试便递增，下一轮仍要检查期限。
recorder.retry()++;
```

</a>

失败后先给 operation 清理本轮状态的机会，再问策略。若策略拒绝，把它的错误交回上层。事务重试不会自动重置操作对象里所有局部缓存，具体清理要看各操作的 retry。

**[提交结果未知时收窄重试条件 · FDBRetryStrategy.h L123–130](../../src/fdb/FDBRetryStrategy.h#L123)**

<a href="../../src/fdb/FDBRetryStrategy.h#L123">

```cpp
FDBErrorPredicate predict =
    config_.retryMaybeCommitted ? FDB_ERROR_PREDICATE_RETRYABLE : FDB_ERROR_PREDICATE_RETRYABLE_NOT_COMMITTED;
// 用客户端谓词判定，兼容不同 FDB 版本的可重试错误集合。
if (!fdb_error_predicate(predict, errcode)) {
  XLOGF(ERR, "Transaction error not retryable: {}, errcode {}", error, errcode);
  // 不满足所选条件时直接终止，保留触发判断的状态。
  co_return makeError(std::move(error));
}
```

</a>

[策略入口](../../src/meta/store/Operation.h#L246) 从具体操作取得 retryMaybeCommitted。允许时使用较宽的可重试谓词，否则要求明确未提交。对结果未知的非幂等操作盲目重放，计数等副作用可能发生两次。全部拒绝重试则会把瞬时冲突直接暴露给用户。

**换一个条件推演**　把“提交结果未知”和“已确定事务冲突”分别代入。前者可能已经留下业务结果。检查重放安全性时，必须回到同一事务中保存的身份和结果，并确认该操作启用了去重。

对照[同一事务写入结果](../../src/meta/store/Operation.h#L345)，再回到[K1 提交契约](architecture.md#layer-k1)。

## 把“重复请求”还原成三层不同的结果

查重的返回值里同时包含“查询本身是否成功”“有没有这一条记录”“原业务是成功还是失败”。例如一次确定性拒绝已经被保存。重发时查找和解码都成功，最后仍应把拒绝还给用户。把这三个结果压成一个布尔值，就无法区分重放旧错误与本轮查重失败。

**[先核对记录身份，再解码业务结果 · Idempotent.h L98–107](../../src/meta/store/Idempotent.h#L98)**

<a href="../../src/meta/store/Idempotent.h#L98">

```cpp
if (record.clientId != clientId || record.requestId != requestId) {
  XLOGF(DFATAL, "IdempotentRecord mismatch, request {}, record {}", req, record);
  // 能解码但身份不符属于元数据不一致。
  co_return makeError(MetaCode::kInconsistent, "IdempotentRecord uuid mismatch");
}

// 先放入错误占位值，避免要求响应类型提供默认成功值。
Result<T> result = makeError(StatusCode::kUnknown);
// 按本次操作的响应类型还原包含成功值或错误状态的完整结果。
auto desResult = serde::deserialize(result, record.result);
```

</a>

| 读取情况 | 可以进入业务函数吗 | 原因 |
|---|---|---|
| 键不存在 | 可以继续当前尝试 | 返回空的可选值 |
| 记录内的 UUID 不匹配 | 不可以 | 键对应的内容不可信，返回不一致 |
| 结果字节无法解码 | 不可以 | 返回数据损坏，不能当成从未执行 |
| 记录内保存了业务失败 | 不再执行 | 取回原结果，失败本身也是需要交付的答案 |

**[在下一次事务尝试之前检查期限 · Operation.h L269–282](../../src/meta/store/Operation.h#L269)**

<a href="../../src/meta/store/Operation.h#L269">

```cpp
if (deadline_ && deadline_.value() <= SteadyClock::now()) {
  XLOGF(ERR, "Request {} timeout, return error {}", describe(), result);
  // 退出时不改写结果，因此退避后超时可能返回上一轮错误。
  break;
}
// run opration
// 每次尝试都根据操作的只读判定选择执行路径。
if (operation_.isReadOnly()) {
  // 只读查询直接取响应，不写去重记录也不提交事务。
  result = co_await operation_.run(*txn);
} else {
  // 写路径负责查重和提交，提交错误会替代本轮业务返回值。
  result = co_await runAndCommit(*txn, operation_, duplicate);
}
```

</a>

再回到最外面的循环。result 初始为 [操作超时](../../src/meta/store/Operation.h#L262)。第一次进入前期限已到，循环带着初值退出；若已经尝试过一次，此处 break 并未改写 result，可能保留上次错误。排查超时时应同时核对哪一轮停止、最后一轮返回了什么，不能只按最终错误码判断是否耗尽时间。

### 名字被复用后，旧的删除会误伤新目录吗？

历史结果由[单独的清理流程](../../src/meta/store/Idempotent.h#L185)比较时间。查询路径不会因为时钟刚跨过这个界限就自动当成查无记录。历史项真的被移除后，递归删除还有一层保护。

**[在重试循环外取得删除对象的身份 · MetaClientImpl.cc L2310–2319](../../src/client/meta/MetaClientImpl.cc#L2310)**

<a href="../../src/client/meta/MetaClientImpl.cc#L2310">

```cpp
if (req.recursive) {
  // 不跟随末级链接，以当前名字实际指向的目录项为准。
  auto res = co_await stat(req.user, req.path.parent, req.path.path, false);
  // 无法读出目标时不继续删除。
  CO_RETURN_ON_ERROR(res);
  // 绑定查到的编号，服务端发现名字已经改指时会返回未找到。
  req.inodeId = res->id;
}
// 提交删除并只向调用方返回状态，具体类型检查由请求字段决定。
co_return (co_await retry(&IMetaServiceStub::remove, req)).then(RETURN_VOID);
```

</a>

**[重新解析名字后再核对身份 · Remove.cc L105–107](../../src/meta/store/ops/Remove.cc#L105)**

<a href="../../src/meta/store/ops/Remove.cc#L105">

```cpp
if (req_.inodeId && resolveResult->dirEntry->id != req_.inodeId) {
  co_return MAKE_ERROR_F(MetaCode::kNotFound, "remove {}, inodeId != {}", *resolveResult->dirEntry, *req_.inodeId);
}
```

</a>

假设原来的 tmp 对应 inode 41，删除后又创建了同名的 72。原请求仍携带 41，重试时会在这里得到 kNotFound。若应用重新发起一次递归删除，客户端可能已经查到 72。业务上同样是“再删一次”，两条请求能影响的对象却不同。

## 顺着源码复盘

复盘时用同一对 UUID 走两遍。第一次读空，写业务和回执，提交。第二次读到结果，在进入 handler 前返回。再把 requestId 改掉，找出两条路线第一次分开的地方。

**自测**　如果第一次提交结果未知，能否只依据超时去重？不能。还要看重试资格、请求身份、保存结果的事务边界及记录是否依然可查。

**关联阅读**　[05　怎样判断缓存里的元数据还能用？](05-cache.md)　·　[回到 FDB 接口](architecture.md#role-k)

上一篇 [03 打开文件](03-namespace.md)　·　[目录](README.md)　·　下一篇 [05 缓存一致性](05-cache.md)
