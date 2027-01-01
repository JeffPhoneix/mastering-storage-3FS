# 03　打开一个文件时，路径怎样变成可写的 inode？

上一篇 [02 路由与心跳](02-routing.md)　·　[目录](README.md)　·　下一篇 [04 事务重试](04-transactions.md)

[交接依据](architecture.md#arrows)　/　[C 客户端库 详图](images/role-C.svg)　/　[C1 文件接口](architecture.md#layer-c1)　｜　相关角色　[FUSE](architecture.md#role-f)　·　[Meta](architecture.md#role-m)

[![3FS 系统定位 · 客户端库](images/loc-03.svg)](images/loc-03.svg)

假设用户以 O_RDWR 打开 /data/a。这里有三个不同的对象。目录项回答名字指向谁，inode 保存布局和属性，文件句柄记录本次打开持有的资源。删除一个名字时仍可能存在句柄，理解这层关系才能解释第 13 章的延迟回收。

[![C1 文件接口 · 减一后 references 是否归零](images/03-namespace.svg)](images/03-namespace.svg)

顺着句柄向下找共享租约。只有拿走会话的关闭者才能决定是否清理，判断点在互斥锁内，可能挂起的清理在锁外。

从[用父目录和名字取目录项](../../src/meta/store/PathResolve.cc#L500)进入。关键判断见[最后一个释放者取走会话](../../src/client/meta/MetaClientImpl.cc#L1872)。01 之前先解决名字。02–04 只跟需要写会话的分支。05–06 之间一旦失败，就沿已经获得的租约往回找释放点。

## 01　名字什么时候消失在请求里？

**[用父目录和名字取目录项 · PathResolve.cc L500–504](../../src/meta/store/PathResolve.cc#L500)**

<a href="../../src/meta/store/PathResolve.cc#L500">

```cpp
auto loadEntryResult = co_await DirEntry::snapshotLoad(txn_, parentId, name.native());
// 读取失败和解码失败逐层返回，只有正常缺键才保留空项。
CO_RETURN_ON_ERROR(loadEntryResult);
// 一并移交父目录和可选目录项，避免本层替创建方决定缺键是否报错。
co_return ResolveResult(std::move(*result), std::move(loadEntryResult.value()));
```

</a>

路径逐级解析时先看 [目录搜索权限](../../src/meta/store/PathResolve.cc#L465)，再看当前名字。[符号链接递归](../../src/meta/store/PathResolve.cc#L519) 分别限制深度与次数。这里的 snapshotLoad 只负责这次读取，冲突保护要沿具体更新路径核对。FUSE 低层 open 已拿到 inode 编号，不能假设每次都从根目录重走整条路径。

**[只为可写打开走 openV2 · AsyncFuse.cc L3183–3194](../../src/fuse/AsyncFuse.cc#L3183)**

<a href="../../src/fuse/AsyncFuse.cc#L3183">

```cpp
std::unique_ptr<meta::client::WriteLease> lease;
// 只有写入或读写访问模式才调用远端打开。
if ((fi->flags & O_ACCMODE) == O_WRONLY || (fi->flags & O_ACCMODE) == O_RDWR) {
  // 打开只带节点号，后缀判断沿用该节点最近登记的名称，硬链接间共用此标记。
  auto res = co_await withRequestInfo(req, d.metaClient->openV2(userInfo, ino, fi->flags, sessionlessWrite(*ptr)));
  // 远端打开失败不再尝试截断。
  if (res.hasError()) {
    handle_error(req, res);
    co_return;
  }
  // 暂时持有租约，待截断成功后才交给新句柄。
  lease = std::move(res->lease);
```

</a>

读写标志从 flags 的访问模式位提取。若内存中找不到对应 inode，[前置检查](../../src/fuse/AsyncFuse.cc#L3176) 已经向内核报错。只读路径跳过这里的写租约请求。

## 02–04　服务端究竟拿到什么？

**[构造带会话的 OpenReq · MetaClientImpl.cc L1687–1696](../../src/client/meta/MetaClientImpl.cc#L1687)**

<a href="../../src/client/meta/MetaClientImpl.cc#L1687">

```cpp
auto requestOpen = [&](SessionId session, bool ownsSession) {
  // 每次打开都要让服务端根据当前用户和标志检查请求。
  auto req = OpenReq(userInfo,
                     PathAt(inodeId),
                     // 将客户端身份和选定的组会话号一起发送。
                     SessionInfo(clientId_, session),
                     flags,
                     dynStripe_ && config_.dynamic_stripe());
  // 延后清零并跳过旧长度探测，错误回调可设置本次清理标记。
  return openCreate(&IMetaServiceStub::open, req, nullptr, nullptr, ownsSession, &opened, &needPrune, false);
```

</a>

传入 PathAt(inodeId)，没有附路径字符串。客户端把自己的身份和会话组合后交给 openCreate。对照 [无会话路径](../../src/client/meta/MetaClientImpl.cc#L1663)，它会传空会话并构造本地租约对象。因此看到 WriteLease 指针不等于服务器一定新建了会话。

**[服务入口检查用户 · MetaOperator.cc L654–658](../../src/meta/service/MetaOperator.cc#L654)**

<a href="../../src/meta/service/MetaOperator.cc#L654">

```cpp
CoTryTask<OpenRsp> MetaOperator::open(OpenReq req) {
  // 在打开目标并检查访问权限前核实调用者。
  AUTHENTICATE(req.user);
  // 仅无会话、不含 O_CREAT 和 O_TRUNC 的纯读打开能跳过写事务提交。
  co_return co_await runOp(&MetaStore::open, req);
```

</a>

RPC 把 OpenReq 交给 MetaOperator，再经 runOp 进入 MetaStore。网络身份通过后仍要做 inode 级权限检查。这两层分别解决调用者是谁、调用者可不可以改这个文件。

**[按编号进入已存在文件分支 · Open.cc L62–71](../../src/meta/store/ops/Open.cc#L62)**

<a href="../../src/meta/store/ops/Open.cc#L62">

```cpp
if (!req_.path.path.has_value()) {
  // open by inodeId
  // 按编号直接读快照，不遍历目录或展开链接，链接数为零时返回 kNotFound。
  auto inode =
      co_await this->resolve(txn, req_.user)
          .inode(req_.path, AtFlags(AT_SYMLINK_FOLLOW) /* open/create follow symlink*/, true /* checkRefCnt */);
  // 找不到目标或读取失败时不再登记写会话。
  CO_RETURN_ON_ERROR(inode);
  // 没有目录项可供核对父目录或创建标识，只对目标执行已有对象检查。
  auto rsp = co_await openExists(txn, std::nullopt, std::move(*inode), this->config().check_file_hole());
```

</a>

没有路径时按 inode 查找并检查引用。带名字的调用走 [另一条解析分支](../../src/meta/store/ops/Open.cc#L80)，目录项不存在还要区分创建和打开。二者最后汇到 openExists。

**[会话写入依赖事务 · Open.cc L284–294](../../src/meta/store/ops/Open.cc#L284)**

<a href="../../src/meta/store/ops/Open.cc#L284">

```cpp
if (!rdonly) {
  // 有会话时将写者登记与可能的凭证更新放在同一事务中。
  if (req_.session.has_value()) {
    // 确认操作未被归为只读，实际提交要等本轮打开成功。
    BEGIN_WRITE();
    // 登记成功时会话键已暂存，返回 false 只表示 inode 上的凭证未变。
    auto session = co_await createSession(rwTxn, inode, req_.flags);
    // 会话写入失败时停止构造成功响应。
    CO_RETURN_ON_ERROR(session);
    // 合并凭证变化，保留此前权限位被清除的写回需求。
    dirty |= *session;
```

</a>

对普通文件先查 [迁移和权限条件](../../src/meta/store/ops/Open.cc#L230)。本例以写权限打开并携带会话，进入写事务。createSession 的布尔结果只贡献一个写回 inode 的条件。没有会话也有 [配置和读冲突检查](../../src/meta/store/ops/Open.cc#L299)。省掉会话可以减少写放大，却要另找并发变化的检测点。

## 05–06　申请到了，为什么还可能打不开？

**[首次成功才安装会话 · MetaClientImpl.cc L1710–1720](../../src/client/meta/MetaClientImpl.cc#L1710)**

<a href="../../src/client/meta/MetaClientImpl.cc#L1710">

```cpp
if (!state->session) {
  // 每一代新会话使用独立随机编号。
  session = SessionId::random();
  // 持组锁等待首开及其重试，最终失败且曾触发清理标志时由 openCreate 登记会话号。
  auto result = co_await requestOpen(session, true);
  // 失败退出不发布会话，后续等待者仍可发起首开。
  CO_RETURN_ON_ERROR(result);
  // 只有成功后组内其他调用才可复用该编号。
  state->session = session;
  // 保留重试成功前积累的清理需要。
  state->needPrune = needPrune;
```

</a>

同一 inode 的共享状态受 [协程互斥量](../../src/client/meta/MetaClientImpl.cc#L1704) 保护。先生成 ID，远端成功后才记入 state，避免其他打开使用尚未建立的会话。每次都新建会增加服务端状态，复用时则要处理最后一个持有者的关闭。

**[截断异常归还租约 · AsyncFuse.cc L3196–3204](../../src/fuse/AsyncFuse.cc#L3196)**

<a href="../../src/fuse/AsyncFuse.cc#L3196">

```cpp
if (res->needTruncate) {
  // 复用打开快照及令牌，在独占门锁下截断到零。
  auto truncated = co_await withRequestInfo(req, truncate(userInfo, ptr, 0, &*res));
  // 截断失败时打开尚未交付，必须主动关闭。
  if (truncated.hasError()) {
    // 先交回租约，向内核仍报告原始截断错误。
    co_await closeUngated(userInfo, *ptr, std::move(lease));
    handle_error(req, truncated);
    co_return;
```

</a>

如果服务端要求完成截断，FUSE 先执行截断。这里要区分打开结果、文件长度变化和句柄交付三个时点。失败后关闭已经取得的租约，然后返回错误。

**[内核没有接收句柄时清理 · AsyncFuse.cc L3210–3218](../../src/fuse/AsyncFuse.cc#L3210)**

<a href="../../src/fuse/AsyncFuse.cc#L3210">

```cpp
prepareFileOpen(userInfo, ptr, *fi, std::move(lease));
// 应答失败后内核不会负责释放这个句柄。
if (fuse_reply_open(req, &fi.value()) < 0) {
  auto *fh = (FileHandle *)fi->fh;
  // 若已取得写租约，先完成关闭尝试再销毁句柄。
  if (fh->writeLease) co_await closeUngated(userInfo, *ptr, std::move(fh->writeLease));
  // 释放节点引用、用户登记和读会话凭据。
  delete fh;
}
```

</a>

本地 prepareFileOpen 先把租约放进句柄，随后尝试应答。如果接收失败，句柄无法指望未来的 release 来收尾，这里主动关闭并释放。漏掉此处会留下没有使用者的本地对象。

## 两个写句柄交错关闭，谁还欠一次远端 close？

设进程内第一次打开成功，引用计数为 1。第二次打开同一 inode，客户端找到现有 session。复用会话只省去分配新身份，仍然会发 open 请求。

**[先增加引用再离锁请求 · MetaClientImpl.cc L1727–1734](../../src/client/meta/MetaClientImpl.cc#L1727)**

<a href="../../src/client/meta/MetaClientImpl.cc#L1727">

```cpp
  session = *state->session;
  // Keep the session alive until this RPC either returns a handle or rolls back.
  // 先占一份引用，避免其他句柄关闭时提前结束远端会话。
  ++state->references;
}

// 此时已归还 operations，靠预留的 references 保住会话，多个复用请求可并发发包。
auto result = co_await requestOpen(session, false);
```

</a>

| 时间 | 动作 | references | 远端会话的关闭责任 |
|---|---|---:|---|
| t₀ | 第一个写句柄已交付 | 1 | 第一个句柄持有 |
| t₁ | 第二次复用，RPC 尚未回来 | 2 | 第二次尝试也占一份 |
| t₂ | 第一个句柄关闭 | 1 | 仍有尝试在途，不能取走 session |
| t₃ | 第二次打开失败 | 0 | 失败路径取得最后一份关闭责任 |

**[最后一个释放者取走会话 · MetaClientImpl.cc L1872–1888](../../src/client/meta/MetaClientImpl.cc#L1872)**

<a href="../../src/client/meta/MetaClientImpl.cc#L1872">

```cpp
  auto lock = co_await state->mutex.co_scoped_lock();
  // 包括非最后引用早退在内，都在组锁内归还操作计数。
  SCOPE_EXIT { releaseSharedLeaseState(state); };
  // 只有带有效会话的已登记引用才可从此处释放。
  assert(state->references && state->session);
  // 递减后仍有引用时保留会话，当前关闭只需处理自己的属性。
  if (--state->references) co_return std::nullopt;
  // Retire the UUID and its uncertainty together before allowing a new open.
  // 最后一个引用在锁内摘下会话号，新打开无法再复用它。
  session = std::exchange(state->session, std::nullopt);
  // 同时取走并清空该代会话的清理标志。
  needPrune = std::exchange(state->needPrune, false);
}
// 锁外为旧会话登记延迟清理，新一代首开无需等待旧会话的关闭应答。
if (needPrune) co_await pruneSession(*session);
// 将正常关闭旧会话的责任交给最后释放者。
co_return session;
```

</a>

[复用失败分支](../../src/client/meta/MetaClientImpl.cc#L1744) 先放下本次 lease，再释放共享引用。只有拿到 closing 才发出后续关闭。若 t₂ 尚未发生，计数仍为 1，失败的打开就不能替第一个句柄关闭会话。这里说的是谁有权发 close，远端是否成功还要检查其返回值。

**换一个条件推演**　记下两个句柄共同持有的 session。第一次关闭只改引用数，第二次才在锁内交换出 session 和 needPrune。锁外的清理条件来自这次交换，不能从关闭次数猜测。

对照[会话写入依赖事务](../../src/meta/store/ops/Open.cc#L284)，再回到[C1 文件接口](architecture.md#layer-c1)。

追踪时把 operations 与 references 分开。[共享表清理](../../src/client/meta/MetaClientImpl.cc#L1638) 同时检查两者。一个描述仍在操作这份共享状态的过程，另一个描述保留会话的引用。单独看后者无法判断此刻能不能从表里抹掉对象。

### 返回 false 时，会话可能已经写入

**[先登记会话，再比较独占写凭证 · FileSession.cc L334–342](../../src/meta/store/FileSession.cc#L334)**

<a href="../../src/meta/store/FileSession.cc#L334">

```cpp
CO_RETURN_ON_ERROR(co_await store(txn));
// 直接引用调用方文件属性，避免只更新局部副本。
auto &current = inode.asFile().exclusiveWriteToken;
// 在覆盖前比较新旧凭证，判断凭证变化是否要求额外写回节点。
const bool dirty = current != token;
// 打开响应可带回新凭证，截断同步验证该凭证时要在同批会话被删除前查出唯一写者。
current = token;
// 返回的是节点是否变化，即使为假也已有待提交的会话写入。
co_return dirty;
```

</a>

设当前凭证为空，本次也不授予独占权。两个值相等，dirty 为 false，但事务里已经有了[按 inode 和会话号写入的记录](../../src/meta/store/FileSession.cc#L355)。打开路径对 dirty 做按位或，之前由权限位变化等原因置上的标记仍然有效。要回答“会话是否生效”，还要继续跟到事务提交。

## 顺着源码复盘

复盘顺序为目录项 → inode → OpenReq.session → state.session → fi.fh。分别在第一次远端打开失败、截断失败、内核拒收三个位置停下，写出谁还拥有租约。

**自测**　为何不能见到 openV2 返回成功就开始写？若 needTruncate 仍为真，句柄还没有交给内核，必须先处理截断及其失败收尾。

**关联阅读**　[04　一次元数据请求为什么可以重试？](04-transactions.md)　·　[回到 客户端库](architecture.md#role-c)

上一篇 [02 路由与心跳](02-routing.md)　·　[目录](README.md)　·　下一篇 [04 事务重试](04-transactions.md)
