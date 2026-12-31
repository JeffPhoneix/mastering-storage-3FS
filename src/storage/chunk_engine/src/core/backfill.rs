use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, RwLock,
};

use lockmap::LruLockMap;

use crate::{
    Allocators, Bytes, ChunkArc, Engine, Error, MetaKey, MetaStore, Result, RocksDB, WorkerState,
};

// 引擎通过跨语言接口返回这份进度，CheckWorker 汇总剩余数并检查错误。
/// Status of the fragment checksums backfill operation.
/// This is used to report progress to external monitoring or management tools.
#[derive(Clone, Debug, Default)]
pub struct BackfillStatus {
    // Worker 在线程启动前置位、正常退出循环后清零，运行中也可能尚未统计待办键。
    /// Whether the backfill worker is currently running.
    pub is_running: bool,
    // 总数按本轮开始时扫描到的回填键计算，只包含已排队的块。
    /// Total number of chunks detected in the system at the start of the operation.
    pub total: u64,
    // 用总数扣除成功和跳过的条目估算，停止后仍可能有未处理项。
    /// Number of chunks still waiting to be processed.
    pub remaining: u64,
    // 仅统计写批提交成功且已替换缓存条目的块。
    /// Number of chunks successfully upgraded with fragment checksums.
    pub processed: u64,
    // 跳过只表示已清理待办键，不能据此断定当前块已有分片校验和。
    /// Number of chunks skipped (already upgraded, deleted, or in-flight).
    pub skipped: u64,
    // 只记录任务返回的错误，主动停止和线程 panic 都不会在这里生成错误文本。
    /// Fatal error message if the worker crashed.
    pub error: Option<String>,
}

// 每次启动回填时从引擎取得共享资源，线程结束后释放本轮持有的引用。
/// A background worker responsible for migrating existing chunks to the new
/// fine-grained checksum format.
pub struct BackfillWorker {
    // 与前台共用元数据存储，从中扫描待办键并提交块元数据变更。
    pub meta_store: Arc<MetaStore>,
    // 以块标识字节为键保存共享块对象，前台和回填通过同一条目锁协调替换。
    pub meta_cache: Arc<LruLockMap<Bytes, ChunkArc>>,
    // 缓存未命中时用引擎的分配器为持久化元数据所指的物理块建立引用。
    pub allocators: Allocators,
    // 引擎也持有这份状态，线程退出后仍能查询最后一轮的结果。
    pub backfill_state: Arc<BackfillState>,
}

// 工作线程逐项更新进度，查询方可独立读取各计数，无需锁住整个扫描过程。
/// Thread-safe state for the backfill worker, allowing status queries
/// while the worker is running in the background.
#[derive(Default)]
pub struct BackfillState {
    // 只有本轮计数扫描成功才覆盖总数，启动时可能暂时保留上轮值。
    pub total: AtomicU64,
    // 每次成功发布新块对象后递增，下一轮开始时清零。
    pub processed: AtomicU64,
    // 每清理一个无需发布新对象的回填键就递增一次。
    pub skipped: AtomicU64,
    // 写锁保护错误文本的清空和替换，查询方在读锁内复制文本。
    pub error: RwLock<Option<String>>,
}

// 将线程运行标志与共享的扫描进度汇总为可独立持有的查询结果。
impl BackfillState {
    // 引擎读取运行标志后已释放句柄锁，采集进度期间可能切换到下一轮。
    /// Captures a snapshot of the current backfill progress.
    pub fn status(&self, is_running: bool) -> BackfillStatus {
        // 读取本轮计数扫描的结果，不为查询重新遍历数据库。
        let total = self.total.load(Ordering::Relaxed);
        // 只需读取单项进度，宽松顺序不用于同步缓存中块对象的发布。
        let processed = self.processed.load(Ordering::Relaxed);
        // 跳过数也独立采样，读取期间工作线程可以继续清理队列。
        let skipped = self.skipped.load(Ordering::Relaxed);
        // 两次扣减都在零处截断，避免跨时刻取得的计数使无符号剩余数下溢。
        let remaining = total.saturating_sub(processed).saturating_sub(skipped);
        // 持读锁复制可选错误，返回的状态无需继续占用锁。
        let error = self.error.read().unwrap().clone();

        // 将估算值和独立采集的字段一并交给查询方，停止状态仍可带有错误。
        BackfillStatus {
            is_running,
            total,
            remaining,
            processed,
            skipped,
            error,
        }
    }
}

// 回填任务每次启动只扫描一轮，进度与错误留在引擎共享的状态中。
impl BackfillWorker {
    // 作为 Worker 的线程回调重置本轮统计，并将执行结果转换为停止指令。
    /// The entry point for the background backfill thread.
    ///
    /// Manages worker lifecycle, state cleanup, and error reporting.
    pub fn backfill_worker_task(&self, stopping: &AtomicBool) -> WorkerState {
        // Reset state and get total count.
        // 清除上轮成功数，总数留待内部扫描成功后更新。
        self.backfill_state.processed.store(0, Ordering::Relaxed);
        // 跳过数也从零累计，避免重复扣除上轮已经清理的键。
        self.backfill_state.skipped.store(0, Ordering::Relaxed);
        // 在写锁下取走旧错误，释放锁后才开始可能耗时的数据库扫描。
        self.backfill_state.error.write().unwrap().take();

        // 计数阶段不检查停止标志，停机方可能要等到第二次扫描才被响应。
        let result = self.backfill_worker_task_inner(stopping);
        // 主动中断已在内层转换为成功，只有返回的错误需要公布。
        if let Err(e) = &result {
            // 取得独占写锁，避免查询方在替换错误文本时读取它。
            let mut error_guard = self.backfill_state.error.write().unwrap();
            // 保存可跨线程查询的错误说明，CheckWorker 会通过状态接口读取。
            *error_guard = Some(e.to_string());
        }
        // 完成、中断或出错都不自动重试，CheckWorker 只在回填开关切到启用时请求启动。
        WorkerState::Stop
    }

    // 先统计回填键，再逐键补算校验和，任一未处理的错误都会终止本轮。
    /// Inner implementation of the backfill worker task.
    ///
    /// It processes chunks in batches, reading their data, regenerating checksums,
    /// and updating the metadata store.
    fn backfill_worker_task_inner(&self, stopping: &AtomicBool) -> Result<()> {
        // 从低于第 3 版的格式升级时已按主键登记任务，这里只统计库中尚存的回填键。
        let total = self.meta_store.count_backfill()?;
        // 发布本轮待办总数，后续删除队列键时只更新成功数或跳过数。
        self.backfill_state.total.store(total, Ordering::Relaxed);

        // 队列为空就无需再创建迭代器或读取块数据。
        if total == 0 {
            tracing::info!("backfill worker completed: no chunks to process");
            // 空队列按正常完成处理，外层仍会通知线程退出。
            return Ok(());
        }

        // 处理阶段另建迭代器，与前面的计数扫描不共用同一快照。
        let mut it = self.meta_store.iterator();
        // 从回填前缀起逐键调用闭包，值为空，闭包报错时迭代器立即停止推进。
        let result = it.iterate(MetaKey::backfill_key_prefix(), |key, _| {
            // 每个键开始处理前检查停止请求，已经开始的读块和提交不会被此检查打断。
            let need_stop = stopping.load(Ordering::Relaxed);
            // 收到停止请求时尚未修改当前键，后续启动仍能扫描到它。
            if need_stop {
                tracing::info!("backfill worker stopping as requested");
                // 用中断错误跳出整个前缀遍历，避免仅跳过当前键又继续处理下一项。
                return Err(Error::Interrupted(
                    "backfill worker stopping as requested".into(),
                ));
            }

            // 1. Get the next chunk ID from the backfill queue.
            // 去掉单字节回填标记，剩余字节就是完整块标识，只在本次回调内借用。
            let chunk_id = &key[1..];

            // 2. Lock the chunk in the cache.
            // 按块标识锁住缓存条目，使查找和缺失时的装载不会与同键替换交错。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 命中时核对归属，未命中只装载已提交记录，不叠加在写表中的候选版本。
            Engine::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)?;

            // 装载后条目仍为空表示查不到块元数据，队列中的旧键已失去对应块。
            let Some(old_chunk) = entry.get() else {
                // Chunk has been deleted, just remove from backfill queue.
                // 锁内以非同步写选项删除孤立键，删除失败直接返回且不计入跳过数。
                self.meta_store.remove_backfill(chunk_id, false)?;
                // 删除成功才把该项从估算的剩余数中扣除。
                self.backfill_state.skipped.fetch_add(1, Ordering::Relaxed);
                // 仅结束当前回调并释放条目锁，迭代器继续扫描下一个键。
                return Ok(());
            };
            // 复制共享引用以保留原对象及其物理块，稍后还要用它核对缓存身份。
            let old_chunk = old_chunk.clone();
            // 在整块读取前释放条目锁，允许前台并发替换或删除这个块。
            drop(entry);

            // 3. Check if fragment checksums already exist or if it's an inline chunk.
            // 从保留的旧对象读取元数据，后续缓存替换不会改变这份视图。
            let meta = old_chunk.meta();
            // 已有分片校验和的块无需重算，内联块没有要按物理位置读取的数据块。
            if !meta.fragment_checksums.is_empty() || meta.is_inline() {
                // 此路径已释放条目锁，直接删除回填键，不改动块元数据。
                self.meta_store.remove_backfill(chunk_id, false)?;
                // 只有队列键清理成功才计为跳过，删除错误会中止本轮。
                self.backfill_state.skipped.fetch_add(1, Ordering::Relaxed);
                // 返回后释放本次持有的旧对象引用，继续处理后续键。
                return Ok(());
            }

            // 4. Read the full chunk data.
            // 克隆 Chunk 时复制元数据并逐槽取得共享引用，重算只改副本。
            let mut new_chunk = old_chunk.as_ref().clone();
            // 读取长度向上对齐到 4 KiB，只校验有效字节，读失败或整块校验不符就保留任务并结束本轮。
            new_chunk.regenerate_fragment_checksums(chunk_id)?;

            // 5. lock chunk and write the updated meta and remove from backfill queue.
            // 重新取得同一块的条目锁，直到复查和提交结束才允许前台再次替换它。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 直接检查当前缓存对象，条目为空时这里不会再次从数据库装载。
            match entry.get() {
                // 缓存里的 Arc 必须仍指向解锁前的对象，块标识和物理位置相同也不足以通过复查。
                Some(chunk) if Arc::ptr_eq(chunk, &old_chunk) => {
                    // 把本块的队列删除和元数据更新放进同一写批，避免只提交其中一项。
                    let mut write_batch = RocksDB::new_write_batch();
                    // 先把删除回填键的操作追加到批中，此时数据库仍保留该键。
                    self.meta_store
                        .remove_backfill_mut(chunk_id, &mut write_batch);
                    // 只改写块主记录，不刷新时间索引副本，序列化失败时同批删除也不会提交。
                    self.meta_store.update_fragment_checksums_mut(
                        chunk_id,
                        new_chunk.meta(),
                        &mut write_batch,
                    )?;
                    // 持锁等待写库返回但不要求同步 WAL，写失败时不替换缓存，也不增加成功数。
                    self.meta_store.write(write_batch, false)?;

                    // 数据库接受写批后再发布新对象，已持有旧引用的读者仍可使用原对象。
                    entry.insert(Arc::new(new_chunk));
                    // 在缓存替换完成后记一次成功，查询方据此扣减剩余数。
                    self.backfill_state
                        .processed
                        .fetch_add(1, Ordering::Relaxed);
                }
                // 条目消失或对象改变都放弃副本，例如 batch_get 仅更新访问次数也会换入新的 Arc。
                _ => {
                    // chunk is updated or deleted by other thread. the fragment checksums must have been handled already.
                    // 不检查新对象是否已有分片校验和，删键成功后下轮扫描也不会重试这一项。
                    self.meta_store.remove_backfill(chunk_id, false)?;
                    // 清理成功后记为跳过，离开回调时释放未发布副本持有的块引用。
                    self.backfill_state.skipped.fetch_add(1, Ordering::Relaxed);
                }
            }

            // 正常返回使迭代器推进一项，条目锁不会跨到下一个块。
            Ok(())
        });

        // 按遍历结果区分主动停止、处理失败和前缀扫描完成。
        match result {
            // 将中断视为协作停止，已经提交的块保持生效，尚未处理的键留在队列中。
            Err(Error::Interrupted(_)) => {
                tracing::info!("backfill worker interrupted and stopping");
                // 不向共享错误字段写入停机消息，剩余进度仍可查询。
                Ok(())
            }
            // 其他错误终止本轮，先前各块独立提交的写批不会回滚。
            Err(e) => {
                tracing::error!("backfill worker failed: {e:?}");
                // 将原错误交给外层保存，后续重新启动时从仍存在的回填键继续。
                Err(e)
            }
            // 迭代器返回成功完成回调的次数，包含跳过项，不能当作实际升级数。
            Ok(n) => {
                tracing::info!("backfill worker completed: processed {n} chunks");
                // 遍历结束且迭代器状态正常，本轮无需记录错误。
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::meta::MetaBatch;
    use crate::*;

    #[test]
    fn test_backfill_fragment_checksums() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 1. First create engine and write chunks with fragment checksums (current version).
        let engine = Engine::open(&config).unwrap();

        for i in 0..10u32 {
            let chunk_id = i.to_le_bytes();
            let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            engine.write(&chunk_id, &data, 0, checksum).unwrap();
        }

        // 2. Simulate old data by clearing fragment checksums and adding to backfill queue.
        // Note: We DON'T clear the cache here because that causes allocator state issues.
        // In reality, backfill is populated during version upgrade before any get() calls.
        {
            let mut write_batch = RocksDB::new_write_batch();
            for i in 0..10u32 {
                let chunk_id = i.to_le_bytes();
                let mut meta = engine
                    .meta_store
                    .get_chunk_meta(&chunk_id)
                    .unwrap()
                    .unwrap();
                meta.fragment_checksums.clear();
                engine
                    .meta_store
                    .update_fragment_checksums_mut(&chunk_id, &meta, &mut write_batch)
                    .unwrap();
                engine
                    .meta_store
                    .add_backfill_mut(&chunk_id, &mut write_batch);
            }
            engine.meta_store.write(write_batch, true).unwrap();
        }
        drop(engine);
        let engine = Engine::open(&config).unwrap();

        // 3. Verify chunks are in the backfill queue.
        let status = engine.query_backfill_status();
        assert!(!status.is_running);
        assert_eq!(status.processed, 0);
        assert_eq!(status.skipped, 0);
        assert!(status.error.is_none());

        // 4. Start the backfill worker.
        engine.start_backfill_worker();

        // Wait for backfill to complete.
        let start = std::time::Instant::now();
        loop {
            let status = engine.query_backfill_status();
            if status.remaining == 0 && !status.is_running {
                break;
            }
            assert!(start.elapsed() <= std::time::Duration::from_secs(10));
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        // 5. Verify the backfill completed successfully.
        let status = engine.query_backfill_status();
        assert!(!status.is_running);
        assert_eq!(status.total, 10);
        assert_eq!(status.remaining, 0);
        assert_eq!(status.processed, 10);
        assert_eq!(status.skipped, 0);
        assert!(status.error.is_none());

        // 6. Verify chunks now have fragment checksums by checking the meta_store directly.
        for i in 0..10u32 {
            let chunk_id = i.to_le_bytes();
            let meta = engine
                .meta_store
                .get_chunk_meta(&chunk_id)
                .unwrap()
                .unwrap();

            assert!(!meta.fragment_checksums.is_empty());
            assert_eq!(meta.fragment_checksums.len(), 1); // CHUNK_SIZE_SMALL is 64KiB = 1 fragment.

            // Verify the fragment checksum is correct.
            let expected_checksum = crc32c::crc32c(&vec![i as u8; CHUNK_SIZE_SMALL.into()]);
            assert_eq!(meta.fragment_checksums[0], expected_checksum);
            assert_eq!(meta.checksum, expected_checksum);
        }
    }

    #[test]
    fn test_backfill_worker_reentrant() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        let engine = Engine::open(&config).unwrap();

        // Start should be reentrant - calling multiple times is safe.
        engine.start_backfill_worker();
        engine.start_backfill_worker();
        engine.start_backfill_worker();
        std::thread::sleep(std::time::Duration::from_millis(10));

        // Stop should be reentrant - calling multiple times is safe.
        engine.stop_backfill_worker();
        engine.stop_backfill_worker();
        engine.stop_backfill_worker();

        // Start/stop should work after stopping.
        engine.start_backfill_worker();
        engine.stop_backfill_worker();
    }

    #[test]
    fn test_backfill_skips_chunks_with_existing_checksums() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 1. Create engine and write chunks.
        let engine = Engine::open(&config).unwrap();
        const N: u64 = 30;

        for i in 0..N {
            let chunk_id = i.to_le_bytes();
            let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            engine.write(&chunk_id, &data, 0, checksum).unwrap();
        }

        // 2. Simulate mixed old/new data - some with checksums, some without.
        {
            let mut write_batch = RocksDB::new_write_batch();
            for i in 0..N {
                let chunk_id = i.to_le_bytes();

                let mut meta = engine
                    .meta_store
                    .get_chunk_meta(&chunk_id)
                    .unwrap()
                    .unwrap();

                if i % 3 == 1 {
                    meta.fragment_checksums.clear();
                    engine
                        .meta_store
                        .update_fragment_checksums_mut(&chunk_id, &meta, &mut write_batch)
                        .unwrap();
                } else if i % 3 == 2 {
                    engine.remove(&chunk_id).unwrap();
                }

                // Add all to backfill queue.
                engine
                    .meta_store
                    .add_backfill_mut(&chunk_id, &mut write_batch);
            }
            engine.meta_store.write(write_batch, true).unwrap();
        }
        drop(engine);

        let engine = Engine::open(&config).unwrap();
        engine.start_backfill_worker();

        // Wait for completion.
        let start = std::time::Instant::now();
        loop {
            let status = engine.query_backfill_status();
            if !status.is_running {
                break;
            }
            assert!(start.elapsed() <= std::time::Duration::from_secs(10));
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        let status = engine.query_backfill_status();
        assert_eq!(status.total, N);
        assert_eq!(status.processed, N / 3);
        assert_eq!(status.skipped, N / 3 * 2);
        assert!(status.error.is_none());
    }

    #[test]
    fn test_backfill_stops_on_drop() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        {
            let engine = Engine::open(&config).unwrap();
            engine.start_backfill_worker();
            // Engine drops here, should stop the worker.
        }

        // Reopen to ensure no issues.
        let engine = Engine::open(&config).unwrap();
        let status = engine.query_backfill_status();
        assert!(!status.is_running);
    }

    #[test]
    fn test_backfill_version_upgrade() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 1. Create engine with V2 version.
        {
            let meta_config = MetaStoreConfig {
                rocksdb: RocksDBConfig {
                    path: dir.path().join("meta"),
                    create: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            let meta_store = MetaStore::open(&meta_config).unwrap();
            meta_store
                .set_version(MetaStore::V2_TIMESTAMP_WITH_META)
                .unwrap();
        }

        // 2. Open engine - this should trigger version upgrade.
        let engine = Engine::open(&config).unwrap();

        // Verify all migrations completed.
        let version = engine.meta_store.get_version().unwrap();
        assert_eq!(version, MetaStore::LATEST_VERSION);
    }

    #[test]
    fn test_backfill_with_checksum_mismatched() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        const N: u64 = 20000;

        // 1. Create engine and write chunks.
        let engine = Engine::open(&config).unwrap();
        let chunk_id = &N.to_be_bytes();
        let data = b"world";
        let checksum = crc32c::crc32c(data);
        let chunk = engine.write(chunk_id, data, 0, checksum).unwrap();

        // 2. Corrupt the chunk data on disk to simulate checksum mismatch.
        chunk.pwrite(b"corrupted", 0, false).unwrap();

        // 3. Simulate old data by clearing fragment checksums and adding to backfill queue.
        let mut write_batch = RocksDB::new_write_batch();
        let mut meta = chunk.meta().clone();
        meta.fragment_checksums.clear();
        engine
            .meta_store
            .update_fragment_checksums_mut(chunk_id, &meta, &mut write_batch)
            .unwrap();
        engine.meta_store.write(write_batch, true).unwrap();

        // 4. Add lots of inline chunks. This is to ensure that backfill processes multiple chunks
        //    and reports progress before hitting the corrupted chunk.
        let chunk_id = 0u64.to_be_bytes();
        let bytes = "hello world!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            ..Default::default()
        };
        let chunk = engine.update(&chunk_id, &mut req).unwrap();
        let meta = chunk.meta().clone();
        assert!(chunk.meta().is_inline());

        let mut batch = MetaBatch::new();
        for i in 0..N {
            engine
                .meta_store
                .add_chunk_mut(&i.to_be_bytes(), &meta, &mut batch)
                .unwrap();
        }
        engine.meta_store.write(batch.finish(), true).unwrap();

        engine
            .meta_store
            .set_version(MetaStore::V2_TIMESTAMP_WITH_META)
            .unwrap();

        drop(engine);

        // 5. Reopen engine - this should trigger backfill.
        let engine = Engine::open(&config).unwrap();
        engine.start_backfill_worker();
        std::thread::sleep(std::time::Duration::from_millis(100));
        engine.stop_backfill_worker();
        engine.start_backfill_worker();

        // Wait for backfill to complete.
        let start = std::time::Instant::now();
        loop {
            let status = engine.query_backfill_status();
            if !status.is_running {
                break;
            }
            assert!(start.elapsed() <= std::time::Duration::from_secs(10));
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        // 6. Verify that backfill reported an error due to checksum mismatch.
        let status = engine.query_backfill_status();
        println!("error: {}", status.error.unwrap());

        // 7. Restarting the backfill worker.
        engine.start_backfill_worker();
        loop {
            let status = engine.query_backfill_status();
            if !status.is_running {
                break;
            }
            assert!(start.elapsed() <= std::time::Duration::from_secs(10));
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        // 8. Re-verify that backfill reported an error due to checksum mismatch.
        let status = engine.query_backfill_status();
        println!("error: {}", status.error.unwrap());
    }
}
