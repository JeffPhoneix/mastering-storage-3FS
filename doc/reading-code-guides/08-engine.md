# 08　Rust 块引擎如何让新旧版本共存？

上一篇 [07 链式复制](07-replication.md)　·　[目录](README.md)　·　下一篇 [09 读取与空洞](09-read.md)

[交接依据](architecture.md#arrows)　/　[E 块引擎 详图](images/role-E.svg)　/　[E2 版本索引](architecture.md#layer-e2)　｜　相关角色　[Storage](architecture.md#role-s)

[![3FS 系统定位 · 块引擎](images/loc-08.svg)](images/loc-08.svg)

沿链头的一台机器继续。假定块 0 已有版本 7，覆盖其末端 4096 字节。旧读者、正在转发的写者和重启后的恢复者需要回答三个问题。原来的字节在哪里，新候选是否存在，哪一版已经提交？

[![E2 版本索引 · 新版本能否接续当前版本](images/08-engine.svg)](images/08-engine.svg)

选择普通更新，先把同步写和自动分配版本排除。新版本只比已提交版本大还不够，必须紧接在它之后。越过检查也只代表版本可接受。

从[传递键与可变请求](../../src/storage/store/ChunkEngine.cc#L714)进入。关键判断见[版本序号必须连续](../../src/storage/chunk_engine/src/core/engine.rs#L984)。01 跟数据更新，02–03 跟暂存，04–07 跟提交。元数据批次并不包含所有用户数据，内联、小块和外部物理位置要分别判断。

## 01　从 C++ 跨入 Rust 时交接什么？

**[传递键与可变请求 · ChunkEngine.cc L714–716](../../src/storage/store/ChunkEngine.cc#L714)**

<a href="../../src/storage/store/ChunkEngine.cc#L714">

```cpp
std::string error{};
// Rust 取缓存项锁读取旧版本后释放该锁，再校验条件并生成独占写对象，尚未提交。
auto chunk = engine.update_raw_chunk(toSlice(key), req, error);
```

</a>

C++ 交给 [桥接层](../../src/storage/chunk_engine/src/cxx.rs#L1815) 一个键视图和请求。追到 [update_chunk](../../src/storage/chunk_engine/src/core/engine.rs#L862) 时注意请求带输入字段，也带 out_commit_ver 等返回字段。单看名字容易把“已经算出的目标版本”误读成“提交已完成”。

**[版本序号必须连续 · engine.rs L984–1006](../../src/storage/chunk_engine/src/core/engine.rs#L984)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L984">

```rust
let new_chunk_ver = if req.is_syncing {
    req.update_ver
// 非同步且显式指定版本时，只接受紧接已提交版本的更新。
} else if req.update_ver > 0 {
    // 相同或更小的版本按已提交更新报告，供上层识别重复请求。
    if req.update_ver <= req.out_commit_ver {
        return Err(Error::ChunkCommittedUpdate(format!(
            "committed update {} <= {}",
            req.update_ver, req.out_commit_ver
        )));
    // 跳过下一版本说明中间更新缺失，拒绝在不完整基线上改写。
    } else if req.update_ver > req.out_commit_ver + 1 {
        return Err(Error::ChunkMissingUpdate(format!(
            "missing update {} > {} + 1",
            req.update_ver, req.out_commit_ver
        )));
    }
    // 连续性检查通过后保留上游分配的版本号。
    req.update_ver
} else {
    // 零表示普通写未指定版本，在当前已提交版本上递增。
    req.out_commit_ver + 1
};
```

</a>

普通非同步路径中，显式传 7 或更小意味着已经提交过，传 9 会跳过 8，传 0 由引擎递增到 8。重同步优先走独立分支，因为它拿到的是源端选择的版本。版本连续只能约束该块，链成员变化由另一类版本表示。

**换一个条件推演**　再试一次版本 7，会碰到已经提交的分支。若传入 0 则由引擎推导 8。同步请求先走 is_syncing，不能拿恢复过程中的版本跳跃推翻普通写的连续性检查。

对照[发布位置并替换索引项](../../src/storage/chunk_engine/src/core/engine.rs#L1765)，再回到[E2 版本索引](architecture.md#layer-e2)。

**[覆盖已有区间时保留旧视图 · engine.rs L1164–1170](../../src/storage/chunk_engine/src/core/engine.rs#L1164)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L1164">

```rust
old_chunk.copy_on_write(
    data,
    req,
    // 重新分配位置时遵守当前扩容开关。
    self.allow_to_allocate.load(Ordering::Acquire),
    &self.allocators,
)?
```

</a>

检查 [覆盖条件](../../src/storage/chunk_engine/src/core/engine.rs#L1149)。对落入这条分支的旧块，引擎用 copy_on_write 建候选。满足其他条件的 [增长追加](../../src/storage/chunk_engine/src/core/engine.rs#L1173) 可以利用既有位置，没有旧块时另建。每次一律复制会抬高追加成本，直接覆盖已可读字节又会破坏旧版本。位置复用与逻辑版本必须分开看。

## 02–03　为什么暂存也进入提交队列？

**[批次返回后逐个唤醒 · StorageTarget.cc L562–569](../../src/storage/store/StorageTarget.cc#L562)**

<a href="../../src/storage/store/StorageTarget.cc#L562">

```cpp
void StorageTarget::commitChunks(std::span<UpdateJob *> jobs) {
  // 持久化借用写入块，提交移交所有权，批量失败时引擎封装为每个任务填入错误。
  ChunkEngine::batchPersistAndCommit(engine_, jobs, config_.kv_store().sync_when_write());
  // 等批内结果全部就绪再遍历通知，成功和失败任务都要唤醒。
  for (auto job : jobs) {
    // 只触发任务信号，保留底层已构造的逐项结果，之后不再访问该任务。
    job->wakeUp();
  }
```

</a>

从 [按盘队列](../../src/storage/update/UpdateWorker.cc#L73) 到 [提交一组作业](../../src/storage/update/UpdateWorker.cc#L128)。StorageTarget 把配置中的同步选择传给引擎。wakeUp 只通知等待者可读取结果，不能代替等待者对错误的判断。

**[交给同一引擎的两组指针 · ChunkEngine.cc L978–986](../../src/storage/store/ChunkEngine.cc#L978)**

<a href="../../src/storage/store/ChunkEngine.cc#L978">

```cpp
engine.persist_and_commit_raw_chunks(
    // 持久化指针只借用，失败后仍由提交上下文管理。
    rust::Slice<const chunk_engine::WritingChunk *const>{persistReqs.data(), persistReqs.size()},
    // Rust 入口先用 Box 收回全部提交对象，即使随后拒绝重复键，也不能用原指针重试。
    rust::Slice<chunk_engine::WritingChunk *const>{commitReqs.data(), commitReqs.size()},
    // sync 只选择 RocksDB 写批次的同步选项，外部块在更新阶段写文件，内联内容随元数据写入。
    sync,
    metrics,
    error);
```

</a>

[按作业种类分类](../../src/storage/store/ChunkEngine.cc#L922)。暂存只借用 writing_chunk，提交路径会取出对象并设置链版本。两组可以来自不同请求。不能因接口名含有 persist 和 commit，就认定每次调用都把每个候选直接提交。

**[记录未完成的写 · engine.rs L1370–1376](../../src/storage/chunk_engine/src/core/engine.rs#L1370)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L1370">

```rust
self.meta_store.persist_writing_chunk_mut(
    &chunk.chunk_id,
    chunk.meta(),
    // 单独保存删除标志，恢复时不能仅凭块长度推断删除意图。
    chunk.is_remove,
    write_batch,
)?;
```

</a>

暂存路径将块标识、候选元数据和删除意图加入批次。[特定 WAL 配置](../../src/storage/chunk_engine/src/core/engine.rs#L1364) 下还会记录非内联数据的脏块。暂存让恢复路径有线索，正常读者是否采用新版本还需查已提交索引。

## 04–07　哪个操作改变了内存里的可见版本？

**[批次成功后更新内存 · engine.rs L1816–1825](../../src/storage/chunk_engine/src/core/engine.rs#L1816)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L1816">

```rust
self.meta_store.write(write_batch, sync)?;
let update_end = std::time::Instant::now();

// 先发布提交结果并释放旧持有者和条目锁，再登记新候选。
self.commit_chunks_finish(commit_chunks, entries)?;
// 记录提交组完成时刻，后续只计量在写表登记。
let commit_finish_end = std::time::Instant::now();

// 登记冲突会让 C++ 向整批作业报告元数据写入失败，但不会撤销已发布的提交或已登记的候选。
self.persist_chunks_finish(persist_chunks)?;
```

</a>

写批次先交给元数据存储，再分别收尾。沿 [RocksDB 写参数](../../src/storage/chunk_engine/src/meta/rocksdb.rs#L600) 和 [同步选项](../../src/storage/chunk_engine/src/meta/rocksdb.rs#L293) 看 sync 的去向。设备缓存、文件系统与部署参数影响掉电表现，不能从函数名推导物理落盘时刻。

**[发布位置并替换索引项 · engine.rs L1765–1771](../../src/storage/chunk_engine/src/core/engine.rs#L1765)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L1765">

```rust
self.publish_positions(
    old_chunk.as_ref().map(|c| c.meta()),
    Some(chunk.meta()),
    chunk.chunk.owner(),
);
// 从写句柄克隆已提交块放入缓存，使之独立于句柄析构。
entry.insert(chunk.deref().into());
```

</a>

非删除分支传入旧、新位置，再把新对象放进 entry。删除则走 [移除索引项](../../src/storage/chunk_engine/src/core/engine.rs#L1762)。定位旧块时还要看读者持有的引用和分配器，不能把替换索引等同于所有旧位置已经可重用。

**[重开引擎时重建未提交集合 · engine.rs L219–228](../../src/storage/chunk_engine/src/core/engine.rs#L219)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L219">

```rust
writing_list.insert(
    chunk_id.clone(),
    WritingHolder {
        chunk,
        // 重启前的写句柄已不存在，标为中止以允许替换或显式丢弃。
        abort: true,
        // 恢复提交须按原意执行删除，不能把删除占位当成新数据。
        is_remove: *is_remove,
    },
);
```

</a>

假设 03 后进程停止，写入记录得以保留。[重开时遍历](../../src/storage/chunk_engine/src/core/engine.rs#L202) 重建占用关系，把记录放进 writing_list，带 abort 标识。恢复时发现候选与已经成功发布是两件事。继续读 [未提交项枚举](../../src/storage/chunk_engine/src/core/engine.rs#L1847) 核对可见范围。

## 一批写返回错误，哪些变化可能已经发生？

把上文的两个指针列表具体化。A 做提交，候选版本为 8；B 只做暂存。假设元数据写入已成功，A 已完成 commit_chunks_finish，随后 B 在 persist_chunks_finish 中发现相同键仍有活动写入。

**[暂存登记遇到活动持有者 · engine.rs L1499–1506](../../src/storage/chunk_engine/src/core/engine.rs#L1499)**

<a href="../../src/storage/chunk_engine/src/core/engine.rs#L1499">

```rust
std::collections::hash_map::Entry::Occupied(occupied_entry) => {
    // 此错误发生在写库之后，调用方不能据此推断数据库没有变化。
    return Err(Error::InvalidArg(format!(
        "chunk {} is in writing ({:?})",
        hex::encode_upper(&chunk.chunk_id),
        occupied_entry.get().chunk.meta(),
    )));
}
```

</a>

**[桥接层把整组作业标为失败 · ChunkEngine.cc L990–997](../../src/storage/store/ChunkEngine.cc#L990)**

<a href="../../src/storage/store/ChunkEngine.cc#L990">

```cpp
if (UNLIKELY(!error.empty())) {
  // 批级错误覆盖每个任务，包括同批中只有读锁的任务。
  for (auto job : jobs) {
    // 按原操作链重建等长错误链，替换前面预填的成功结果。
    job->result() = list_make_error(job->commitCtx(), makeError(StorageCode::kChunkMetadataSetError, error));
  }
  // 监控与任务使用一致的元数据写入失败码。
  recordGuard.reportWithCode(StorageCode::kChunkMetadataSetError);
```

</a>

| 观察处 | 这一时刻能确定的事实 |
|---|---|
| Rust 已提交索引 | 假设中的 A 已发布，B 的后续错误没有把它换回版本 7 |
| 暂存表 | B 没能通过本次登记，已有持有者如何退出要另外追踪 |
| C++ 等待者 | 作业收到元数据错误，无法仅靠错误码定位失败发生在写库前还是写库后 |

这是用执行顺序检查错误边界的假设。调用方是否会在某个部署中组织出这一组竞争请求，单靠错误分支无法判定。对比 meta_store.write 自身失败的情况，那条路径在调用两组 finish 之前就退出。

### 后台回填显示剩余为零，能否保证所有块都有校验和？

**[计数中同时扣除成功和跳过 · backfill.rs L74–78](../../src/storage/chunk_engine/src/core/backfill.rs#L74)**

<a href="../../src/storage/chunk_engine/src/core/backfill.rs#L74">

```rust
let processed = self.processed.load(Ordering::Relaxed);
// 跳过数也独立采样，读取期间工作线程可以继续清理队列。
let skipped = self.skipped.load(Ordering::Relaxed);
// 两次扣减都在零处截断，避免跨时刻取得的计数使无符号剩余数下溢。
let remaining = total.saturating_sub(processed).saturating_sub(skipped);
```

</a>

回填读取旧对象后放开锁计算。此时另一次读即使只改变访问计数，也可能 [创建新的 Arc](../../src/storage/chunk_engine/src/core/engine.rs#L655)。回填重新取得条目后用 [对象身份比较](../../src/storage/chunk_engine/src/core/backfill.rs#L205) 防止把旧计算结果覆盖到新对象上。

**[条目已经变化时如何收尾 · backfill.rs L228–234](../../src/storage/chunk_engine/src/core/backfill.rs#L228)**

<a href="../../src/storage/chunk_engine/src/core/backfill.rs#L228">

```rust
_ => {
    // chunk is updated or deleted by other thread. the fragment checksums must have been handled already.
    // 不检查新对象是否已有分片校验和，删键成功后下轮扫描也不会重试这一项。
    self.meta_store.remove_backfill(chunk_id, false)?;
    // 清理成功后记为跳过，离开回调时释放未发布副本持有的块引用。
    self.backfill_state.skipped.fetch_add(1, Ordering::Relaxed);
}
```

</a>

若 total 为 100、processed 为 99、skipped 为 1，remaining 仍是 0。判断覆盖情况要查跳过原因及块的实际元数据。该计数能描述这批工作是否还有待处理条目，不能证明被跳过的块后来一定补齐。

## 顺着源码复盘

复盘时把 committed=7、candidate=8 分两列，依次标注写候选、记录暂存、后继确认、批次写入、entry.insert。对照 [分配入口](../../src/storage/chunk_engine/src/alloc/group_allocator.rs#L47) 和 [位置校验](../../src/storage/chunk_engine/src/types/chunk_meta.rs#L158)，判断逻辑键与物理地址何时关联。

**自测**　如果 meta_store.write 返回错误，紧随其后的内存发布会执行吗？看 Rust 的问号传播。它中断当前调用，但单凭此处无法推断外部设备已经写了哪些字节。

**关联阅读**　[09　一次读请求何时可以交还缓冲区？](09-read.md)　·　[回到 块引擎](architecture.md#role-e)

上一篇 [07 链式复制](07-replication.md)　·　[目录](README.md)　·　下一篇 [09 读取与空洞](09-read.md)
