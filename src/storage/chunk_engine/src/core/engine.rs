// 引入引擎共享的块类型、分配器、元数据接口及后台任务类型。
use super::super::*;
// 元数据批次会在结束组批时合并空间用量变更。
use crate::meta::MetaBatch;
// 缓存通过条目守卫把单键锁的持有期交给调用方控制。
use lockmap::{LruEntry, LruLockMap};
use serde::Deserialize;
// 有序映射用于批读和分页，有序集合用于统一加锁顺序及限制候选数量。
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::path::PathBuf;

// 扩容许可只需传递一个布尔状态，线程句柄的增删另用互斥锁。
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

// 打开一个块引擎时分别配置数据目录、元数据库和内存缓存。
#[derive(Debug, Default, Deserialize)]
pub struct EngineConfig {
    // 分配器在这个根目录下管理块文件，独立元数据库路径不会改变它。
    pub path: PathBuf,
    // 创建模式允许初始化目录，重开模式要求独立元数据库路径已存在。
    pub create: bool,
    // 完整块键开头的命名空间字节数，同时决定在写表的分组边界。
    pub prefix_len: usize,
    // 为预写日志启用直接 I/O 时，另记磁盘块脏标记供启动校验。
    pub use_direct_io_for_wal: bool,
    // 将直接读取选项传给元数据库，块文件读取另走分配器。
    pub use_direct_reads: bool,
    // 限定元数据库后台作业配置，引擎预分配线程数另行指定。
    pub max_background_jobs: u32,
    // 按字节配置 RocksDB 的块缓存，零值沿用库的缓存配置。
    /// Size of the RocksDB block cache in bytes. 0 means no custom block cache.
    pub block_cache_size: u64,
    // 按块 ID 条目数限制引擎缓存，打开时零值取默认上限。
    /// Maximum number of entries in the metadata cache (LRU). 0 means use the default (1 << 30).
    #[serde(default)]
    pub meta_cache_max_size: usize,
    // 指定后单独校验此路径，缺省时沿用数据目录下的 meta 子目录。
    /// Optional standalone path for the chunk meta RocksDB.
    /// `None` (default) keeps the legacy layout: `{path}/meta`.
    #[serde(default)]
    pub meta_rocksdb_path: Option<PathBuf>,
    // 选择 RocksDB 统计采集级别，运行中也可通过引擎调整。
    /// RocksDB statistics level, numbered as in the C++ `StatsLevel`.
    #[serde(default)]
    pub stats_level: StatsLevel,
}

// 批读按块指定需推进的访问时间，两种标志可以同时生效。
/// Per-chunk options for [`Engine::batch_get`].
#[derive(Clone, Copy, Debug, Default)]
pub struct GetOption {
    // 主访问每次都尝试增加计数，即使同一秒内时间值未变。
    /// If true, update `access_timestamp.primary_ts` and increment `access_count`.
    pub update_primary_ts: bool,
    // 次访问只推进第二个时间分量，单独启用时保留原计数。
    /// If true, update `access_timestamp.secondary_ts` (does **not** increment `access_count`).
    pub update_secondary_ts: bool,
}

// 引擎副本共享元数据、物理分配状态、在写记录和后台任务。
#[derive(Clone)]
pub struct Engine {
    // 保存已提交索引、待提交日志及恢复所需的脏标记。
    pub meta_store: Arc<MetaStore>,
    // 按容量管理磁盘位置，块引用决定已删除位置何时能复用。
    pub allocators: Allocators,
    // 完整块 ID 对应已提交版本，条目锁串行化同键装载和替换。
    pub meta_cache: Arc<LruLockMap<Bytes, ChunkArc>>,
    // 互斥锁保护预分配线程句柄表，启动追加与停机取走不能同时进行。
    pub workers: Arc<Mutex<Vec<Worker>>>,
    // 前台写入关闭扩组后仍可取空槽，压实迁移和预分配线程不读取此开关。
    pub allow_to_allocate: Arc<AtomicBool>,
    // 从块键切出此前缀定位在写表，同一前缀下再按完整键查找。
    pub prefix_len: usize,
    // 保留打开时的日志模式，普通持久化和物理迁移都据此决定是否记脏。
    pub use_direct_io_for_wal: bool,
    // 按命名空间保存持久化后的候选块，中止的记录也会继续持有位置。
    pub writing_list: Arc<WritingList>,
    // 启停与状态查询共用此锁，防止并发启动覆盖已有回填线程句柄。
    backfill_worker: Arc<Mutex<Worker>>,
    // 后台回填更新的进度由前台状态接口共享读取。
    backfill_state: Arc<BackfillState>,
    // 批读把访问统计交给有界队列，由单个线程合批写库。
    background_writer: Arc<BackgroundWriter>,
}

// 元数据页按去重后的块 ID 数限制结果，调用方可请求更大的扫描量。
const MAX_CHUNK_METADATA_RESULTS: u32 = 1 << 22;

// 条目守卫借用缓存，批操作保存守卫即可跨越数据库写入持有同键锁。
type CacheEntry<'a> = LruEntry<'a, Bytes, ChunkArc>;

// 这里协调块文件、元数据库与缓存之间的版本切换。
impl Engine {
    // 打开元数据库并重建未提交块的物理引用，恢复完成后才交出引擎。
    pub fn open(config: &EngineConfig) -> Result<Self> {
        // 仅显式指定的独立路径需要下面这组存在性检查。
        let meta_rocksdb_path = if let Some(path) = &config.meta_rocksdb_path {
            // 区分路径不存在与无法查询路径，后者直接返回 I/O 错误。
            let exists = path.try_exists().map_err(|e| {
                Error::IoError(format!("check meta rocksdb path {path:?} fail: {e:?}"))
            })?;
            // 拒绝在已有独立目录上创建，避免接入原来的元数据。
            if config.create && exists {
                return Err(Error::InvalidArg(format!(
                    "meta rocksdb path {path:?} already exists in create mode"
                )));
            }
            // 重开时缺失独立目录就报参数错误，不能静默改用默认库。
            if !config.create && !exists {
                return Err(Error::InvalidArg(format!(
                    "meta rocksdb path {path:?} does not exist in non-create mode"
                )));
            }
            // 复制配置中的路径供数据库配置接管。
            path.clone()
        } else {
            // 未指定独立路径时继续使用原有目录布局。
            config.path.join("meta")
        };
        // 只有新建引擎才主动补齐目录层级。
        if config.create {
            // RocksDB only creates the final DB directory itself; make sure the
            // whole path exists when a standalone meta path is configured.
            // 在打开 RocksDB 前递归建目录，失败时带上目标路径返回。
            std::fs::create_dir_all(&meta_rocksdb_path).map_err(|e| {
                Error::IoError(format!(
                    "create meta rocksdb dir {meta_rocksdb_path:?} fail: {e:?}"
                ))
            })?;
        }
        // 将数据库选项和块键编码使用的前缀长度一起传给元数据层。
        let meta_config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                // 使用刚才检查过的实际路径，后续数据分配仍取配置根目录。
                path: meta_rocksdb_path,
                create: config.create,
                // 恢复阶段也可能写入临时占位，因此重开同样需要读写权限。
                read_only: false,
                // 日志写与数据库读取分别控制直接 I/O。
                use_direct_io_for_wal: config.use_direct_io_for_wal,
                use_direct_reads: config.use_direct_reads,
                max_background_jobs: config.max_background_jobs,
                // 数据库缓存预算和统计级别独立于引擎的条目缓存。
                block_cache_size: config.block_cache_size,
                stats_level: config.stats_level,
            },
            // 读写元数据键必须与引擎拆分命名空间使用同一前缀长度。
            prefix_len: config.prefix_len,
        };

        // 先完成元数据库打开和版本迁移，再按当前格式解释恢复记录。
        let mut meta_store = MetaStore::open(&meta_config)?;
        // 临时占用候选独有的位置，允许上次恢复中断后重遇同键映射，其他键占用则报错。
        let uncommitted_chunks = meta_store.occupy_uncommitted_positions()?;
        // 独占恢复步骤结束后，分配器与后台写线程可共享同一个库。
        let meta_store = Arc::new(meta_store);
        // 分配器加载组状态时必须已能看到临时占位，以免重复分配。
        let allocators = Allocators::new(&config.path, config.create, meta_store.clone())?;
        // 正数直接作为条目上限，零值在打开时转换为默认容量。
        let meta_cache_max_size = if config.meta_cache_max_size > 0 {
            // 显式上限以缓存条目为单位，和数据库按字节配置的块缓存独立。
            config.meta_cache_max_size
        } else {
            // 默认值是十亿量级的条目上限，并非立即分配同等数量的块。
            1 << 30
        };
        // 按完整块键建立带条目锁的 LRU，读和提交共享这份缓存。
        let meta_cache = Arc::new(LruLockMap::with_options(meta_cache_max_size, 1 << 20, 256));
        // 限制单次淘汰量，避免一次维护集中释放过多块引用。
        meta_cache.set_max_evict(4);

        // 启动访问统计写线程，队列最多缓冲 4096 个写批。
        let background_writer = BackgroundWriter::new(meta_store.clone(), 4096);

        // 先组装引擎，恢复时即可复用正常读取和分配器引用路径。
        let engine = Self {
            meta_store: meta_store.clone(),
            allocators,
            meta_cache,
            // 预分配线程由调用方另行启动，此时句柄表为空。
            workers: Default::default(),
            // 初始允许扩容，之后可由所有副本共享的开关调整。
            allow_to_allocate: Arc::new(AtomicBool::new(true)),
            prefix_len: config.prefix_len,
            use_direct_io_for_wal: config.use_direct_io_for_wal,
            // 先建空表，后面按恢复记录逐个填入持有者。
            writing_list: Default::default(),
            // 回填句柄与进度分开初始化，打开本身不启动回填。
            backfill_worker: Default::default(),
            backfill_state: Default::default(),
            // 把已启动的写线程交给引擎副本共同管理。
            background_writer: Arc::new(background_writer),
        };

        // 无待恢复记录时无需清理临时映射。
        if !uncommitted_chunks.is_empty() {
            // resume writing chunks in memory.
            // 逐块恢复，保留独占位置集合和原操作是否删除的信息。
            for (chunk_id, meta, occupied, is_remove) in &uncommitted_chunks {
                // 先按已提交状态装载共享位置，缺块时本次查询返回空值，候选仍可独立恢复。
                engine.get(chunk_id)?;

                // 按完整键的前缀把恢复记录归入对应命名空间。
                let prefix: Bytes = chunk_id[..engine.prefix_len].into();
                // 持有该分片的写守卫直到本轮插入完成，出错返回也会释放。
                let mut writing_list = engine.writing_list.entry(prefix).or_default();
                // 独占段以 Recovered 引用接管，丢弃候选时共享段仍有已提交占用。
                let chunk = engine.allocators.reference_with_kinds(
                    // 与已提交读使用相同的所有者指纹，才能引用同一块的共享段。
                    ChunkOwner::from_chunk_id(chunk_id),
                    meta.clone(),
                    // 这里只列待提交版本独占的位置，其余位置按已提交引用处理。
                    occupied,
                )?;
                // 让在写表接管块引用，撤销临时映射后仍能阻止位置复用。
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
            }
            // 所有引用就绪后再撤销临时索引和占用位，保留待提交日志。
            meta_store.vacate_uncommitted_positions(uncommitted_chunks)?;
        }

        // MetaStore::open already completed the migrations. This idempotent call
        // uses the public entry point retained for API compatibility; it is not
        // a separate migration path.
        // 通过兼容入口幂等确认升级完成，失败时不返回半初始化引擎。
        engine.upgrade_version()?;

        // 候选仍留在在写表中，StorageTargets 取得引擎后还要检查脏块。
        Ok(engine)
    }

    // 汇总标准和精确尺寸分配器的空间计数。
    pub fn used_size(&self) -> UsedSize {
        self.allocators.used_size()
    }

    // 按分配器返回容量及对应使用量，保留各尺寸档的独立统计。
    pub fn count_chunk_sizes(&self) -> Vec<(Size, UsedSize)> {
        self.allocators.count_chunk_sizes()
    }

    /// Return the current number of entries in the metadata LRU cache.
    // 查询当前驻留的元数据条目数，磁盘上未缓存的块不计入。
    pub fn meta_cache_len(&self) -> usize {
        self.meta_cache.len()
    }

    /// Number of point lookups and their total microseconds since the previous call to this
    /// method.
    // 取本采样区间元数据库点查次数及总耗时，时间单位为微秒。
    pub fn take_rocksdb_db_get_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.meta_store.take_rocksdb_db_get_count_micros()
    }

    /// Number of iterator seeks and their total microseconds since the previous call to this
    /// method.
    // 取迭代器定位次数和累计微秒数，逐项前进与定位分开统计。
    pub fn take_rocksdb_db_seek_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.meta_store.take_rocksdb_db_seek_count_micros()
    }

    /// Block cache hit count since the previous call to this method.
    // 读取本区间 RocksDB 块缓存命中量，引擎 LRU 另行计数。
    pub fn take_rocksdb_block_cache_hit_count(&self) -> u64 {
        self.meta_store.take_rocksdb_block_cache_hit_count()
    }

    /// Block cache miss count since the previous call to this method.
    // 读取本区间数据库块缓存未命中量，不能直接当作缺失的块 ID 数。
    pub fn take_rocksdb_block_cache_miss_count(&self) -> u64 {
        self.meta_store.take_rocksdb_block_cache_miss_count()
    }

    /// Write bytes since the previous call to this method.
    // 取元数据库写入字节增量，块文件数据写另计。
    pub fn take_rocksdb_db_write_bytes(&self) -> u64 {
        self.meta_store.take_rocksdb_db_write_bytes()
    }

    /// `DB::Write` count and microseconds since the previous call to this method.
    // 获取数据库写调用次数和总微秒数，一个写批可包含多块。
    pub fn take_rocksdb_db_write_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.meta_store.take_rocksdb_db_write_count_micros()
    }

    /// WAL fdatasync count and microseconds since the previous call to this method.
    // 单独采样预写日志同步次数与耗时，区别于整个写批耗时。
    pub fn take_rocksdb_wal_sync_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.meta_store.take_rocksdb_wal_sync_count_micros()
    }

    /// Immutable memtables waiting to be flushed, current value.
    // 读取当前等待刷出的不可变内存表数量，连续查询不会清零。
    pub fn rocksdb_immutable_memtable_count(&self) -> u64 {
        self.meta_store.rocksdb_immutable_memtable_count()
    }

    /// Metadata RocksDB flush write bytes since the previous call to this method.
    /// The first call returns writes since open; discard it to establish a baseline.
    /// All clones and callers share this counter's baseline. Compaction sampling is independent.
    /// Excludes compaction, WAL and chunk-file writes. Progress is published near
    /// flush completion, so short-interval rates can be uneven.
    // 取刷表写入字节增量，各引擎副本共用采样基线。
    pub fn take_rocksdb_flush_write_bytes(&self) -> u64 {
        self.meta_store.take_rocksdb_flush_write_bytes()
    }

    /// Files in level 0, current value.
    // 返回当前第零层文件数，可直接观察文件积压。
    pub fn rocksdb_level0_file_count(&self) -> u64 {
        self.meta_store.rocksdb_level0_file_count()
    }

    /// Metadata RocksDB compaction write bytes since the previous call to this method.
    /// The first call returns writes since open; discard it to establish a baseline.
    /// All clones and callers share this counter's baseline. Flush sampling is independent.
    /// Includes manual compactions; excludes WAL, flush and chunk-file writes.
    /// RocksDB publishes progress in batches, so short-interval rates can be uneven.
    // 取数据库压实写入字节增量，与块文件迁移的写入量分开。
    pub fn take_rocksdb_compaction_write_bytes(&self) -> u64 {
        self.meta_store.take_rocksdb_compaction_write_bytes()
    }

    /// Write stall microseconds since the previous call to this method.
    /// The first call returns stalls since open; discard it to establish a baseline.
    /// All clones and callers share this counter's baseline.
    // 取自上次采样以来数据库写停顿的微秒数，首次从打开算起。
    pub fn take_rocksdb_stall_micros(&self) -> u64 {
        self.meta_store.take_rocksdb_stall_micros()
    }

    /// Hot-update the maximum number of entries in the metadata LRU cache.
    // 在线修改共享缓存上限，直接传入条目数，不再套用打开时的零值默认。
    pub fn set_meta_cache_max_size(&self, max_size: u64) {
        self.meta_cache.set_max_size(max_size as usize)
    }

    // 将统计级别变更应用到所有副本使用的元数据库。
    pub fn set_rocksdb_stats_level(&self, rocksdb_stats_level: StatsLevel) {
        self.meta_store.set_rocksdb_stats_level(rocksdb_stats_level)
    }

    // 对普通尺寸档逐档调整空闲组数，返回完成的分配与回收任务总数。
    pub fn allocate_groups(
        &self,
        min_remain: usize,
        max_remain: usize,
        batch_size: usize,
    ) -> usize {
        // 每档最多执行指定批量的任务，某档失败会停止该档本轮处理。
        self.allocators.allocate_groups(
            // 读取共享开关，关闭时把补充空闲组的下限降为零。
            if self.allow_to_allocate.load(Ordering::Acquire) {
                min_remain
            } else {
                // 将最低空闲组数置零后，分配器不会因储备不足而新建普通组。
                0
            },
            // 保留回收上限和每档任务预算，关闭扩容仍可回收多余组。
            max_remain,
            batch_size,
            // 按槽宽筛选不超过 4 MiB 的标准档和已登记的精确档。
            false,
        )
    }

    // 对超过大块档的分配器单独调节空闲组储备。
    pub fn allocate_ultra_groups(
        &self,
        min_remain: usize,
        max_remain: usize,
        batch_size: usize,
    ) -> usize {
        // 沿用普通组的任务计数方式，返回值包含回收任务。
        self.allocators.allocate_groups(
            // 禁止扩容时取消最低储备要求，仍传递原回收上限。
            if self.allow_to_allocate.load(Ordering::Acquire) {
                min_remain
            } else {
                // 超大组也只撤销最低储备要求，回收条件仍由上限决定。
                0
            },
            max_remain,
            batch_size,
            // 只维护槽宽严格大于 4 MiB 的档位。
            true,
        )
    }

    /// Select up to one group per eligible size class whose [`UsedSize::reserved_size`]
    /// exceeds `max_reserved_bytes`. Return the group count and bytes passed to
    /// chunk-file writes during this call.
    // 从预留空间超过阈值的尺寸档选组，统计成功迁移的组数与写字节数。
    pub fn compact_groups(
        &self,
        max_reserved_bytes: u64,
        ultra_group: bool,
    ) -> CompactGroupsResult {
        // 每个符合尺寸和空间条件的分配器至多给出一个候选组。
        let group_ids = self
            .allocators
            .get_compact_tasks(max_reserved_bytes, ultra_group);

        // 跨组累计交给写调用的字节数，即使复制后未能发布也可能已计入。
        let mut metrics = CompactGroupsResult::default();
        // 逐组扫描位置反向索引，单组失败后仍继续其余候选组。
        for group_id in group_ids {
            // 只有本组至少发布了一次迁移，完整扫描才计入成功组数。
            let mut moved = false;
            // 每组新建迭代器，扫描期间索引指向的块可能已被其他线程更新。
            let mut it = self.meta_store.iterator();
            // 按组前缀遍历位置到块 ID 的映射，回调报错会结束本组扫描。
            let result = it.iterate(
                MetaKey::group_to_chunks_key_prefix(group_id),
                |key, chunk_id| {
                    // 从索引键还原选中位置，迁移前用它排除已失效的映射。
                    let pos = MetaKey::parse_pos_to_chunk_key(key)?;
                    // 累积是否迁移过，同时继续尝试后续位置并累计写字节数。
                    moved |= self
                        .move_chunk_with_write_bytes(chunk_id, Some(pos), &mut metrics.write_bytes)?
                        .is_some();
                    Ok(())
                },
            );
            // 分开统计完整扫描、无可迁移块和中途出错的组。
            match result {
                // 即使迁移了多个块，一个成功扫描的组也只累计一次。
                Ok(_) if moved => metrics.compacted_groups += 1,
                // 完整扫描却未发布迁移时不增加成功组数。
                Ok(_) => {}
                // 记录组内失败，之前已发布的迁移不会回滚。
                Err(e) => tracing::error!("compact group {:?} failed: {:?}", group_id, e),
            }
            // 成败都结束该组压实任务，避免一直保留任务状态。
            self.allocators.finish_compact_task(group_id);
        }

        metrics
    }

    // 启动指定数量的普通组预分配线程并保存句柄供停机等待。
    pub fn start_allocate_workers(&self, num: usize) {
        // 每个编号对应一个独立线程，多次调用会追加线程。
        let workers = (0..num)
            .map(|i| {
                // 线程持有分配器副本，无需一直锁住线程句柄表。
                let allocators = self.allocators.clone();
                WorkerBuilder::default()
                    .name(format!("Allocate{i}"))
                    // 每轮直接调用分配器，未经过引擎入口的扩容开关判断。
                    .spawn(move |_| {
                        // 按一组下限、两组上限维护，每个尺寸档每轮至多执行两项任务。
                        let finish = allocators.allocate_groups(1, 2, 2, false);
                        // 本轮有进展就立即再试，无任务完成则让线程等待。
                        if finish != 0 {
                            // 有分配或回收任务完成时无需等待下一次定时唤醒。
                            WorkerState::Continue
                        } else {
                            // 空转时等待一百毫秒，避免连续扫描分配器。
                            WorkerState::Wait(std::time::Duration::from_millis(100))
                        }
                    })
            })
            .collect::<Vec<_>>();

        // 线程先启动再加锁登记，若停机先取得锁，本次新线程不在它等待的列表中。
        self.workers.lock().unwrap().extend(workers);
    }

    // 依次等待回填、预分配和访问统计写线程退出。
    pub fn stop_and_join(&self) {
        // 先停止可能继续读写块元数据的校验和回填任务。
        self.stop_backfill_worker();

        // 锁住已登记的预分配线程列表，守卫一直保留到后台写线程也结束。
        let mut workers = self.workers.lock().unwrap();
        // 逐个移出并等待退出，后续停机调用不会重复取到这些句柄。
        for mut worker in workers.drain(..) {
            // 发出停止请求并等待该线程退出，防止后台分配继续访问共享资源。
            worker.stop_and_join();
        }

        // 发送停止标记并等待写线程结束，后台写库错误由线程记录。
        self.background_writer.stop_and_join();
    }

    // 发布扩容开关，后续前台分配和显式组维护以获取语义读取。
    pub fn set_allow_to_allocate(&self, val: bool) {
        // 用释放语义写入新值，已经取得旧许可的分配操作不会被取消。
        self.allow_to_allocate.store(val, Ordering::Release)
    }

    // 仅供进程退出时跳过大表析构，丢失的强引用不会自动回收。
    pub fn speed_up_quit(&self) {
        // There is a memory leak and should only be called when the process exits.
        // 保留缓存强引用，避免退出时逐条释放已提交块。
        let _ = Arc::into_raw(self.meta_cache.clone());
        // 同样保留在写表及其候选块的位置引用。
        let _ = Arc::into_raw(self.writing_list.clone());
    }

    // 按完整块键读取已提交版本，缺失返回空值，读库错误向上传递。
    pub fn get(&self, chunk_id: &[u8]) -> Result<Option<ChunkArc>> {
        // 在同键条目锁内完成查询和回填，防止覆盖并发提交的新版本。
        let mut entry = self.meta_cache.entry_by_ref(chunk_id);
        // 返回的强引用可以在条目守卫释放后继续保护当前块。
        Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)
    }

    /// Fetch a chunk by ID, using the provided cache entry to avoid redundant lookups.
    ///
    /// If the chunk is not in the cache, it is loaded from the metadata store.
    // 复用调用方已锁定的条目，避免对同一块重复加锁。
    pub(crate) fn get_with_entry(
        chunk_id: &[u8],
        entry: &mut CacheEntry,
        meta_store: &MetaStore,
        allocators: &Allocators,
    ) -> Result<Option<ChunkArc>> {
        // 从完整键计算进程内的 32 位所有者指纹，用于检测归属冲突，指纹相同仍可能碰撞。
        let owner = ChunkOwner::from_chunk_id(chunk_id);
        // 在守卫保护下区分已缓存、所有者冲突和需要读库三种情况。
        match entry.get() {
            // 缓存中的所有者指纹不符时报告元数据错误，不能交给当前读者。
            Some(chunk) if chunk.owner() != owner => Err(Error::MetaError(format!(
                "cached chunk owner mismatch: key {}, position {:?}, owner {:?}",
                hex::encode_upper(chunk_id),
                chunk.meta().pos,
                chunk.owner(),
            ))),
            // 命中时只增加强引用，读者与缓存共享同一版本对象。
            Some(chunk) => Ok(Some(chunk.clone())),
            None => {
                // 未命中只查已提交元数据，未提交版本由批读另行叠加。
                let meta = meta_store.get_chunk_meta(chunk_id)?;
                // 库中确有记录才构造位置引用，缺失不写入负缓存。
                if let Some(mut meta) = meta {
                    // 为缺少标签的旧记录补默认值，使点查和范围查询行为一致。
                    meta.set_default_etag_if_need();
                    // 按已提交状态引用主位置及附加位置，布局校验失败则不填缓存。
                    let chunk =
                        Arc::new(allocators.reference(owner, meta, ReferenceKind::Persisted)?);
                    // 缓存保留一份强引用，另一份返回给调用者。
                    entry.insert(chunk.clone());
                    Ok(Some(chunk))
                } else {
                    // 正常缺块与元数据读取失败分开返回，允许上层走首次写入。
                    Ok(None)
                }
            }
        }
    }

    /// Fetch chunks by IDs in batch.
    ///
    /// Each entry in `chunk_map` maps a chunk ID to a `(GetOption, Option<ChunkArc>)` pair.
    /// The `GetOption` controls per-chunk behaviour:
    /// - `update_primary_ts`: update the chunk's `access_timestamp.primary_ts` to the current
    ///   second-level timestamp (monotonically) and increment `access_count`.
    /// - `update_secondary_ts`: same for `secondary_ts` (does **not** increment `access_count`).
    ///
    /// If `allow_uncommitted` is true, after fetching committed data the function overlays
    /// any in-progress (uncommitted) writes from the writing list for all chunks in the batch.
    ///
    /// A single second-level timestamp is obtained per call and shared across all chunks
    /// that request a timestamp update. Changes are submitted to the background writer
    /// for asynchronous persistence to RocksDB and the in-memory cache is updated
    /// immediately so subsequent reads see the new values.
    /// Returns `Ok(true)` if the submit to the background writer had to wait
    /// (channel was full), `Ok(false)` otherwise.
    // 为一批读请求取得块引用，先更新已提交版本的访问统计，再按需叠加待提交版本。
    pub fn batch_get(
        &self,
        chunk_map: &mut BTreeMap<&[u8], (GetOption, Option<ChunkArc>)>,
        allow_uncommitted: bool,
    ) -> Result<bool> {
        // 空批无需入队，也不能从首键截取命名空间。
        if chunk_map.is_empty() {
            return Ok(false);
        }

        // 同一批共享秒级时刻，避免逐块取时跨秒。
        let now_secs = AccessTimestamp::now_secs();
        // 将各块访问统计的变化合并为一次后台提交。
        let mut write_batch = RocksDB::new_write_batch();

        // 保存所有条目守卫，直到访问统计回填和可选的在写覆盖完成。
        let mut entries = Vec::with_capacity(chunk_map.len());
        // 桥接层已按完整键去重，重复读共用一次统计更新，锁顺序与批量提交和删除一致。
        for (chunk_id, (opt, value)) in chunk_map.iter_mut() {
            // 从读取计数到回填缓存一直持有同键锁，避免并发批读从同一旧值递增。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 先取得已提交版本，后面的候选版本不会参与计数计算。
            let mut old_chunk =
                Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)?;

            // 两个开关来自各自的读请求，同一批中不同块可以不同。
            let update_primary_ts = opt.update_primary_ts;
            let update_secondary_ts = opt.update_secondary_ts;
            // 两个时间分量都不更新时跳过统计写入。
            if update_primary_ts || update_secondary_ts {
                // 缺少已提交版本时即使稍后能读到候选块，也不新建访问记录。
                if let Some(chunk) = &old_chunk {
                    // 保存原时间和计数，用于判断是否需要写入独立访问键。
                    let old_ts = chunk.meta().access_timestamp;
                    let old_access_count = chunk.meta().access_count;
                    // 以旧时间为起点，未请求的分量保持原值。
                    let mut new_ts = old_ts;
                    // 请求主访问时单调推进主时间，时钟回退不会降低记录值。
                    if update_primary_ts {
                        // 仅在本批时间较新时替换主分量，并保留次分量。
                        new_ts = new_ts.with_primary_ts(now_secs);
                    }
                    // 次时间独立更新，两种访问标志同时为真时两者都会推进。
                    if update_secondary_ts {
                        // 从可能已推进主时间的副本继续更新，避免丢失同批主访问。
                        new_ts = new_ts.with_secondary_ts(now_secs);
                    }
                    // Increment access_count only when update_primary_ts is requested.
                    // 只有主访问参与计次，次访问单独发生时沿用旧值。
                    let new_access_count = if update_primary_ts {
                        // 计数达到上限后保持饱和，避免回绕到零。
                        old_access_count.saturating_add(1)
                    } else {
                        // 仅更新次时间时沿用旧次数，即使次时间发生变化也不增加计数。
                        old_access_count
                    };
                    // Write if timestamp changed OR access_count changed.
                    // 同秒的主访问仍可能改变计数，任一变化都要写入。
                    if new_ts != old_ts || new_access_count != old_access_count {
                        // 仅将访问键变更加入本批，此处还没有向数据库提交。
                        self.meta_store.update_access_timestamp_mut(
                            chunk_id,
                            // 元数据层当前不比较旧时间，单调性由上面的锁内计算保证。
                            old_ts,
                            new_ts,
                            new_access_count,
                            // 写批里的访问值用八字节时间和四字节计数共同编码。
                            &mut write_batch,
                        );

                        // 克隆块再修改统计，让已持有旧强引用的读者继续看到原值。
                        let mut new_chunk = chunk.as_ref().clone();
                        // 新副本一起更新两个时间分量和访问计数。
                        new_chunk.update_access_timestamp(new_ts, new_access_count);
                        // 暂存新版本，等整个批次准备完成后再替换缓存。
                        old_chunk = Some(Arc::new(new_chunk));
                    }
                }
            }

            // 把当前结果写回调用方槽位，缺块仍保留空值。
            *value = old_chunk;
            // 按遍历顺序保存守卫，后面可与结果槽位一一配对。
            entries.push(entry);
        }

        // 没有统计变化时不经过队列，默认无需等待。
        let mut waited = false;
        // 只有写批非空才提交并刷新这批已存在的缓存项。
        if !write_batch.is_empty() {
            // 队列满时持有整批条目锁等待空位，通道断开时重发失败也会把 waited 置为真。
            waited = !self.background_writer.submit(write_batch);
            // 沿原键序配对守卫和结果，不必再次查找或获取条目锁。
            for (entry, (_, value)) in entries.iter_mut().zip(chunk_map.values()) {
                // 只发布存在的已提交版本，后台写库尚可能未完成。
                if let Some(chunk) = value {
                    // 缓存与返回结果共享更新后的强引用，后台失败不会撤回这个值。
                    entry.insert(chunk.clone());
                }
            }
        }

        // 调用方允许读未提交数据时才访问在写表。
        if allow_uncommitted {
            // 整批只查首键所属命名空间，调用方应按相同前缀组批。
            let prefix: Bytes = chunk_map.first_key_value().unwrap().0[..self.prefix_len].into();
            // 先持块条目锁再锁在写表分片，覆盖期间同分片的持有者不能被移除。
            let writing_list = self.writing_list.entry(prefix).or_default();
            // 逐键尝试覆盖，找不到候选的结果保留已提交视图。
            for (&chunk_id, (_, value)) in chunk_map.iter_mut() {
                // 只看记录是否存在，中止和待删除的持有者也会命中。
                if let Some(holder) = writing_list.get(chunk_id) {
                    // 只覆盖返回槽，C++ 读路径按候选版本填 updateVer，按候选版本减一填 commitVer。
                    *value = Some(Arc::new(holder.chunk.clone()));
                }
            }
        }

        // 布尔值供桥接层统计队列等待，不能据此判断后台写库成功。
        Ok(waited)
    }

    /// Relocate a disk chunk, skipping missing or inline chunks and versions
    /// that change before the relocation can be committed.
    /// When `expected_pos` is provided, skip chunks without it and relocate
    /// chunks with a 64 KiB tail only from its group.
    // 按可选物理位置迁移磁盘块，跳过时返回空值。
    pub fn move_chunk(
        &self,
        chunk_id: &[u8],
        expected_pos: Option<Position>,
    ) -> Result<Option<ChunkArc>> {
        // 单块入口不向外报告写入量，使用临时计数器复用迁移实现。
        self.move_chunk_with_write_bytes(chunk_id, expected_pos, &mut 0)
    }

    // 锁外复制数据，重新加锁确认仍是原对象后才替换元数据。
    fn move_chunk_with_write_bytes(
        &self,
        chunk_id: &[u8],
        expected_pos: Option<Position>,
        write_bytes: &mut u64,
    ) -> Result<Option<ChunkArc>> {
        // 1. get chunk and keep reference.
        // 取得强引用保护复制源，后续释放条目锁也不会提前回收旧位置。
        let old_chunk = match self.get(chunk_id)? {
            Some(chunk) => chunk,
            // 索引扫描后块可能已删除，按无须迁移返回。
            None => return Ok(None),
        };
        // A compaction snapshot can outlive a replacement or inline conversion.
        // Relocate the chunk only if it still contains the selected position.
        // 内联块没有磁盘位置，指定位置已不在当前布局时也跳过。
        if old_chunk.is_inline()
            || expected_pos.is_some_and(|pos| !old_chunk.meta().contains_position(pos))
        {
            return Ok(None);
        }

        // 2. Preserve layouts with a 64 KiB tail by relocating extents from
        // the selected group. Other layouts consolidate when moved.
        // 末段为 64 KiB 的多段布局只复制选中组的段，未指定组则复制各段，其他布局可合并。
        let new_chunk = old_chunk.copy_chunk_with_write_bytes(
            &self.allocators,
            // 未指定预期位置时不限制来源组，允许迁移整份布局。
            expected_pos.map(|pos| pos.group_id()),
            // 复制路径在发出写调用前累计字节数，后续失败不会扣回。
            write_bytes,
        )?;

        // 3. replace chunk.
        // 数据复制结束再锁定同键条目，缩短阻塞前台提交的时间。
        let mut entry = self.meta_cache.entry_by_ref(chunk_id);
        // 重新检查缓存身份，锁外复制期间发生的替换不能被旧副本覆盖。
        match entry.get() {
            // 即使版本号没变，批读更新访问统计也会换掉缓存对象，此时必须放弃迁移副本。
            Some(chunk) if Arc::ptr_eq(chunk, &old_chunk) => {
                // Mark the new chunk as dirty if using Direct I/O for WAL.
                // This is required because copy_chunk() performs pwrite() directly,
                // which bypasses persist_chunks_prepare() logic that normally adds dirty chunk entries.
                // 把脏标记和物理位置变更放入同一元数据批次。
                let mut batch = MetaBatch::new();
                // 直接日志模式下迁移绕过正常持久化准备，需为磁盘副本单独记脏。
                if self.use_direct_io_for_wal && !new_chunk.meta().is_inline() {
                    self.meta_store
                        .add_dirty_chunk_mut(chunk_id, batch.as_write_batch_mut());
                }

                // 按新旧布局的差集更新反向索引和组位图，未搬迁的共享段保持原占用。
                self.meta_store.move_chunk_mut(
                    chunk_id,
                    old_chunk.meta(),
                    new_chunk.meta(),
                    // 物理迁移不代表逻辑提交，不能清除同键的待提交记录。
                    false, // Physical relocation does not commit an in-flight write.
                    &mut batch,
                )?;

                // 同步写批失败就退出，不发布新位置也不替换缓存。
                self.meta_store.write(batch.finish(), true)?;

                // 数据库成功后再切换分配器所有权，共享位置维持原状。
                self.publish_positions(
                    Some(old_chunk.meta()),
                    Some(new_chunk.meta()),
                    new_chunk.owner(),
                );

                // 让缓存和返回值共享新对象，旧读者仍持有复制前的对象。
                let new_chunk = Arc::new(new_chunk);
                // 在释放条目锁前完成替换，后来的点查可以直接命中新布局。
                entry.insert(new_chunk.clone());
                Ok(Some(new_chunk))
            }
            // 条目消失或对象已变时放弃副本，离开作用域释放其引用。
            _ => Ok(None), // chunk is updated or deleted by other thread.
        }
    }

    // 把借用的数据切片封装成一次按字节偏移写入并完成本地提交。
    pub fn write(
        &self,
        chunk_id: &[u8],
        data: &[u8],
        offset: u32,
        checksum: u32,
    ) -> Result<ChunkArc> {
        // 走统一更新入口，沿用其版本分配和持久化顺序。
        self.update(
            chunk_id,
            &mut UpdateReq {
                // 校验值对应本次传入的数据，长度由切片的字节数给出。
                checksum,
                length: data.len() as _,
                offset,
                // 在本次调用内借用切片地址，写句柄不接管调用者的缓冲区。
                data: data.as_ptr() as u64,
                ..Default::default()
            },
        )
    }

    // 删除也经过候选版本和提交阶段，便于沿用在写记录清理逻辑。
    pub fn remove(&self, chunk_id: &[u8]) -> Result<ChunkArc> {
        self.update(
            chunk_id,
            &mut UpdateReq {
                // 使用删除标志区分无数据的删除与普通空写。
                is_remove: true,
                ..Default::default()
            },
        )
    }

    // 按目标字节长度截断块，实际布局由更新路径决定。
    pub fn truncate(&self, chunk_id: &[u8], length: u32) -> Result<ChunkArc> {
        self.update(
            chunk_id,
            &mut UpdateReq {
                // 截断请求把目标长度放在偏移字段，数据长度保持默认零值。
                is_truncate: true,
                offset: length,
                ..Default::default()
            },
        )
    }

    // 单块便捷入口连续执行暂存和提交，存储服务则在两阶段之间处理副本转发。
    pub fn update(&self, chunk_id: &[u8], req: &mut UpdateReq) -> Result<ChunkArc> {
        // 先完成数据操作并取得拥有候选块的写句柄。
        let chunk = self.update_chunk(chunk_id, req)?;
        // 借用句柄写待提交日志，这个便捷入口不要求同步日志。
        self.persist_chunks(&[&chunk], false, &mut Default::default())?;
        // 把句柄交给提交阶段，失败时由析构路径标记已有持有者中止。
        self.commit_chunk(chunk, false)
    }

    // 校验请求并生成候选版本，成功返回仍需由上层决定持久化与提交时机。
    pub fn update_chunk(&self, chunk_id: &[u8], req: &mut UpdateReq) -> Result<WritingChunk> {
        // 重置上次请求的校验诊断，只有发现不匹配时才填入来源和两个校验值。
        req.out_checksum_mismatch_source = ChecksumMismatchSource::Unknown as u8;
        req.out_checksum_mismatch_expected = 0;
        req.out_checksum_mismatch_actual = 0;
        // Allocation and data mutation are writes. Individual pread failures
        // override this value at their source.
        // 默认把分配和数据修改失败归为写错误，读取旧数据失败时由读取点改写。
        req.out_io_error_source = UpdateIoErrorSource::Write as u8;

        // 后续按固定字节数切分命名空间，键过短必须提前拒绝。
        if chunk_id.len() < self.prefix_len {
            return Err(Error::InvalidArg(format!(
                "chunk id {:?} is too short for prefix {}",
                chunk_id, self.prefix_len
            )));
        }
        // 副本同步按完整内容替换，非零起始偏移无法作为同步请求执行。
        if req.is_syncing && req.offset != 0 {
            // syncing chunk must start from offset 0.
            return Err(Error::InvalidArg(format!(
                "chunk id {:?} syncing chunk must start from offset 0",
                chunk_id
            )));
        }

        // 删除跳过范围检查，其余请求的字节偏移与长度之和不得溢出或超过 64 MiB。
        if !req.is_remove
            && req
                .offset
                // 使用受检加法，防止末端回绕后绕过容量校验。
                .checked_add(req.length)
                .is_none_or(|len| len as u64 > CHUNK_SIZE_ULTRA.0)
        {
            return Err(Error::InvalidArg(
                "chunk length exceeds maximum capacity".into(),
            ));
        }

        // 1. prepare update info.
        // 只有非空载荷才从外部地址构造切片，零长度无需可解引用的数据地址。
        let data = if req.length != 0 {
            // 调用方必须保证这段内存在处理期间连续、有效且可读。
            let data =
                unsafe { std::slice::from_raw_parts(req.data as *const _, req.length as usize) };
            // 是否自行计算由请求标志决定，不能把数值为零的校验值当作缺失。
            if req.without_checksum {
                // 把本地算出的 CRC32C 写回请求，后续写入仍能使用统一的校验字段。
                req.checksum = crc_fast::crc32_iscsi(data);
            }
            data
        } else {
            // 空载荷使用安全的空切片，截断等操作仍可依赖偏移字段。
            &[]
        };

        // 2. get old chunk.
        // 限定条目锁作用域，只在获取旧版本时持锁，数据改写阶段靠强引用保留旧块。
        let old_chunk = {
            // 从申请条目之前开始计时，把锁等待与元数据查询分开统计。
            let begin = std::time::Instant::now();
            // 复用已锁定的缓存条目，读取期间同键提交不能更换缓存对象。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 累加加锁次数和微秒耗时，供桥接层汇总写入延迟。
            req.meta_lock_times += 1;
            req.meta_lock_latency += begin.elapsed().as_micros() as u64;
            // 重新取时，后续查询可能包含数据库读取及物理位置引用。
            let begin = std::time::Instant::now();
            // 获取已提交基线，查库失败会释放守卫并提前返回。
            let chunk =
                Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)?;
            // 只在成功完成查询后累计查找次数和耗时，正常缺块也计一次。
            req.meta_lookup_times += 1;
            req.meta_lookup_latency += begin.elapsed().as_micros() as u64;
            // 带出可选强引用，离开此作用域即释放条目锁。
            chunk
        };
        // 先把已提交状态写入输出字段，条件检查失败时上层仍可获得基线。
        let old_access_timestamp = match &old_chunk {
            // 已存在的块提供版本、校验值、标签及访问时间。
            Some(chunk) => {
                let meta = chunk.meta();
                // 旧提交版本和链版本分别用于更新连续性与过期链请求检查。
                req.out_commit_ver = meta.chunk_ver;
                req.out_chain_ver = meta.chain_ver;
                // 保留旧块校验值与标签，供条件写判断和失败诊断使用。
                req.out_checksum = meta.checksum;
                req.out_etag = meta.etag.as_slice().into();
                // 非删除更新以这份快照为下限逐分量合并访问时间，不会重读解锁后发生的访问。
                meta.access_timestamp
            }
            // 没有已提交元数据时构造首次操作的版本基线。
            None => {
                // 带显式版本的缺块删除把前一版本当作基线，使本次删除通过连续性检查。
                if req.is_remove && req.update_ver > 0 {
                    // 先前已确认版本大于零，此处减一不会下溢。
                    req.out_commit_ver = req.update_ver - 1;
                } else {
                    // 其他缺块请求以零为起点，自动分配时首个版本为一。
                    req.out_commit_ver = 0;
                }
                // 缺块没有旧链版本可比较，沿用请求链版本并清空校验值。
                req.out_chain_ver = req.chain_ver;
                req.out_checksum = 0;
                // 向上层标记原块不存在，并清空用于条件匹配的旧标签。
                req.out_non_existent = true;
                req.out_etag.clear();
                // 新块的两个历史访问时间分量都从零开始。
                AccessTimestamp::default()
            }
        };

        // 3. check version.
        // 即使是同步请求也不能用更旧的链版本覆盖当前版本。
        if req.chain_ver < req.out_chain_ver {
            return Err(Error::ChainVersionMismatch(format!(
                "req.chain_ver {} < meta.chain_ver {}",
                req.chain_ver, req.out_chain_ver
            )));
        }

        // 同步直接采用来源块版本，连零值也照用，前面的链版本检查仍然生效。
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

        // 仅创建请求遇到现存块时报冲突，副本同步不受此条件限制。
        if req.fail_if_exists && !req.is_syncing && old_chunk.is_some() {
            // 上层可据此区分创建冲突与校验标签不匹配。
            return Err(Error::ChunkAlreadyExists);
        }

        // 普通请求提供非空预期标签时，才将其与已提交版本的标签比较。
        if !req.is_syncing && !req.expected_tag.is_empty() && req.expected_tag != req.out_etag {
            // If the chunk does not exist and tag_match_or_create is set, bypass the ETag
            // check and proceed as a creation. If the chunk exists, the mismatch is still an error.
            // 只在缺块且允许匹配或创建时豁免标签不符。
            let non_existent_tolerated = old_chunk.is_none() && req.tag_match_or_create;
            // 已存在的块即使允许创建也必须匹配，否则返回标签冲突。
            if !non_existent_tolerated {
                // 若原块不存在，桥接调用方还会依据缺块标志把冲突转成元数据不存在。
                return Err(Error::ChunkETagMismatch(format!(
                    "expected {} != real {}",
                    hex::encode_upper(req.expected_tag),
                    hex::encode_upper(&req.out_etag)
                )));
            }
        }

        // 非同步请求的非零访问时间上限用于阻止覆盖近期被访问的块。
        if !req.is_syncing && req.max_access_timestamp != 0 {
            // 对已存在的块读取旧访问时间，缺块按两个分量均为零比较。
            let access_timestamp = match &old_chunk {
                // 使用最初锁内取得的旧块快照，比较期间不重新读库。
                Some(chunk) => chunk.meta().access_timestamp,
                // 不存在的块没有历史访问，默认值不会超过任一无符号上限。
                None => AccessTimestamp::default(),
            };
            // 解开请求中的两个时间分量，避免直接比较打包整数。
            let max = AccessTimestamp::from_u64(req.max_access_timestamp);
            // Both components of the chunk's access_timestamp must be <= the bound.
            // This tolerates minor per-replica divergence: any replica whose
            // access_timestamp falls within [0, max] on both axes is allowed through.
            // 主时间或次时间任一超过对应上限即拒绝，相等仍可更新。
            if access_timestamp.primary_ts() > max.primary_ts()
                || access_timestamp.secondary_ts() > max.secondary_ts()
            {
                return Err(Error::ChunkAccessTimestampMismatch(format!(
                    "access_timestamp {} exceeds max {}",
                    access_timestamp, max
                )));
            }
        }

        // 4. do update.
        // 根据旧块布局和操作类型选择删除、整块替换、局部改写或追加。
        let mut new_chunk = match old_chunk {
            // 删除现存块时保留旧块引用与元数据，真正移除索引留给提交阶段。
            Some(old_chunk) if req.is_remove => old_chunk.as_ref().clone(),
            // InlineChunk already specifies a whole-chunk replacement, including
            // when the previous version was stored on disk.
            // 显式内联请求替换全部内容，旧版本在磁盘上也可切换为内联。
            _ if req.inline_chunk => self.update_inline_chunk(chunk_id, req, data)?,
            // 已有内联数据没有普通文件位置，不能直接走磁盘追加路径。
            Some(old_chunk) if old_chunk.is_inline() => {
                // 非同步转换必须是完整放置操作，同时禁止截断和扩展。
                if !req.is_syncing && (!req.is_put || req.is_truncate || req.is_extend) {
                    return Err(Error::InvalidArg(
                        "replacing an inline chunk with a non-inline chunk requires PutChunk"
                            .into(),
                    ));
                }
                // A PUT does not preserve old bytes. Allocate a new disk chunk
                // without reading the inline chunk through the file I/O path.
                // 新建磁盘布局承载全部载荷，无需从旧内联内容读取字节。
                self.write_new_chunk(chunk_id, req, data)?
            }
            // 缺块删除使用零容量内联占位，供后续记录删除意图而无需分配磁盘块。
            None if req.is_remove => self
                .allocators
                .allocate_inline_chunk(ChunkOwner::from_chunk_id(chunk_id), Size::zero())?,
            // 启用固定分段且未指定精确尺寸时，按每段 64 KiB 选择更新策略。
            Some(old_chunk) if req.uses_64kib_extents() => {
                // 同步和整块放置都舍弃旧布局，直接建立新版本。
                if req.is_syncing || req.is_put {
                    // 从零开始的空替换没有数据段可供逐段校验，单独验证空内容校验值。
                    if data.is_empty() && req.offset == 0 {
                        // 预期空内容的校验值为零，不匹配时标记为传入数据错误。
                        Chunk::verify_rewrite_checksum(
                            0,
                            req.checksum,
                            ChecksumMismatchSource::IncomingWrite,
                            req,
                        )?;
                    }
                    // 整块替换从新位置开始写，不复用旧版本中的有效字节。
                    self.write_new_chunk(chunk_id, req, data)?
                } else {
                    // 局部更新要区分逻辑长度、请求末端与已有物理容量。
                    let len = old_chunk.meta().len;
                    let end = req.offset + req.length;
                    // 物理容量包含尚未成为有效数据的尾部，不能用逻辑长度代替。
                    let capacity = old_chunk.capacity();
                    // 超出容量的部分按分片大小向上取整，容量足够时增量为零。
                    let growth = end
                        .saturating_sub(capacity)
                        .next_multiple_of(FRAGMENT_SIZE as u32);
                    // 本次改写或追加沿用同一次读取的扩容许可。
                    let allow = self.allow_to_allocate.load(Ordering::Acquire);
                    // 固定分段只要旧布局有余量且同键有候选就隔离尾槽，不要求本次写越过旧末端。
                    let pending_tail = self.pending_append_tail(chunk_id, &old_chunk, capacity);
                    // 缩短或写入旧有效区会影响旧读者，需要重写涉及的段。
                    if (req.offset < len && (req.is_truncate && !req.is_extend || !data.is_empty()))
                        // 分片校验数量与旧长度不匹配时，不能依赖增量校验追加。
                        || old_chunk.meta().fragment_checksums.len()
                            != (len as usize).div_ceil(FRAGMENT_SIZE)
                        // 补齐整段后超出容量上限，或尾段需要隔离时也改走重写。
                        || u64::from(capacity + growth) > CHUNK_SIZE_ULTRA.0
                        || pending_tail.is_some()
                    {
                        // 仅起点对齐、有效长度不变且非空的未改写 64 KiB 槽可复用，还要排除待隔离尾槽。
                        old_chunk.rewrite_64kib_extents(
                            data,
                            req,
                            &self.allocators,
                            allow,
                            pending_tail,
                        )?
                    } else {
                        // 可安全追加时先复制布局引用，保持旧版本的元数据不变。
                        let mut new_chunk = old_chunk.as_ref().clone();
                        // 容量不足时追加固定大小的段，再写入新增内容。
                        new_chunk.append_growing(data, req, &self.allocators, allow)?;
                        new_chunk
                    }
                }
            }
            // 其他磁盘布局按整块替换、旧数据覆盖和尾部可复用性选择写时复制。
            Some(old_chunk)
                // 同步和整块放置都不能沿用普通追加语义。
                if req.is_syncing
                    || req.is_put
                    // A shorter version must not share a position with an older
                    // reader: a later append could overwrite that reader's tail.
                    // 缩短后若继续共享尾部，未来的追加可能覆盖旧读者仍可见的字节。
                    || (req.is_truncate && !req.is_extend && req.offset < old_chunk.meta().len)
                    // 非空写落在原逻辑长度内时，必须保护旧版本的数据。
                    || (req.length > 0 && req.offset < old_chunk.meta().len)
                    // 跨容量追加只有在允许优化且容量适合按倍数增长时才可原布局扩展。
                    || (req.offset + req.length > old_chunk.capacity()
                        // 禁止追加优化或指定精确尺寸时，超容量写转为重新分配。
                        && (req.disable_append_optimization || req.exact_chunk_size
                            // 非二次幂或小于标准最小档的容量不走倍增路径。
                            || !old_chunk.capacity().is_power_of_two()
                            || old_chunk.capacity() < CHUNK_SIZE_SMALL.0 as u32))
                    // 非空旧块没有分片校验值时，改走可重新建立校验的复制路径。
                    || (old_chunk.meta().len > 0
                        && old_chunk.meta().fragment_checksums.is_empty())
                    // 追加可能覆盖早先候选写进的尾部，即使当前候选另有位置也要检查。
                    || self.append_needs_pending_isolation(chunk_id, &old_chunk, req.offset + req.length) =>
            {
                // 把数据与请求交给写时复制路径，按需保留未覆盖的旧内容。
                old_chunk.copy_on_write(
                    data,
                    req,
                    // 重新分配位置时遵守当前扩容开关。
                    self.allow_to_allocate.load(Ordering::Acquire),
                    &self.allocators,
                )?
            }
            // 剩余情况可以共享已有布局，写入不能破坏旧版本的有效区。
            Some(old_chunk) => {
                // 克隆块引用和元数据，长度与校验更新只作用于新对象。
                let mut new_chunk = old_chunk.as_ref().clone();
                // 先按需要扩展物理容量，再写入追加部分并更新校验。
                new_chunk.append_growing(
                    data,
                    req,
                    &self.allocators,
                    // 即使允许复用旧段，申请新段也要遵守当前扩容许可。
                    self.allow_to_allocate.load(Ordering::Acquire),
                )?;
                new_chunk
            }
            // 没有旧版本可复用时按请求尺寸和布局策略新建磁盘块。
            None => self.write_new_chunk(chunk_id, req, data)?,
        };

        // 成功时 C++ 用此值填 updateVer，用它减一填 commitVer，同步跳版时后者未必是旧版本。
        req.out_commit_ver = new_chunk_ver;
        // 输出申请的链版本和新块实际校验值，供后续副本结果比较。
        req.out_chain_ver = req.chain_ver;
        req.out_checksum = new_chunk.meta().checksum;
        // 填入请求标识和标签，标成未提交，非删除操作还会单调合并访问时间。
        new_chunk.update_meta(req.deref(), req.is_remove, old_access_timestamp);

        // 交出拥有候选块的句柄，此时尚未向在写表登记。
        Ok(WritingChunk {
            // 复制完整键，句柄的寿命可以超过传入的键切片。
            chunk_id: chunk_id.into(),
            chunk: new_chunk,
            // 共享在写表并记住前缀长度，析构时可按原键定位持有者。
            list: self.writing_list.clone(),
            prefix_len: self.prefix_len as _,
            // 保留删除意图，提交时据此决定移除还是发布块。
            is_remove: req.is_remove,
            // 析构只按键查表，未标成功就会中止同键持有者，因此上层须串行处理同键写入。
            commit_succ: false,
        })
    }

    // 判断普通追加是否必须另分配位置，以保护尚未提交的尾部数据。
    fn append_needs_pending_isolation(&self, chunk_id: &[u8], committed: &Chunk, end: u32) -> bool {
        // A persisted append may already use the committed allocation's spare tail.
        // Even a single-slot append with extent growth disabled must preserve those
        // bytes until the replacement's own WAL batch succeeds.
        // 以已提交逻辑长度为界，容量内的剩余字节可能已有其他读者。
        let len = committed.meta().len;
        // 只有越过旧末端且原位置还有余量的写才可能复用这段尾部。
        end > len
            && len < committed.capacity()
            // 只查同键记录是否存在，不要求它仍活跃，也不比较当前候选和旧块的物理位置。
            && self
                .writing_list
                .get(&chunk_id[..self.prefix_len])
                .is_some_and(|holders| holders.contains_key(chunk_id))
    }

    // 固定分段改写需要知道应隔离的具体尾位置，其他段仍可共享。
    fn pending_append_tail(
        &self,
        chunk_id: &[u8],
        committed: &Chunk,
        capacity: u32,
    ) -> Option<Position> {
        // 没有剩余容量或表中没有同键候选时，无需指定隔离位置。
        if committed.meta().len >= capacity
            || !self
                .writing_list
                .get(&chunk_id[..self.prefix_len])
                .is_some_and(|holders| holders.contains_key(chunk_id))
        {
            // 返回空值允许后续判断继续选择普通追加。
            return None;
        }
        // Readers of a superseded pending append can still use this tail
        // even when the current pending write has a separate one.
        // 取已提交布局的最后一段，较早候选的读者仍可能引用它。
        committed.meta().positions().last()
    }

    // 校验完整内联载荷并复制到新块，不通过块文件做局部写。
    fn update_inline_chunk(
        &self,
        chunk_id: &[u8],
        req: &mut UpdateReq,
        data: &[u8],
    ) -> Result<Chunk> {
        // 内联替换必须从头开始，非零偏移直接报参数错误。
        if req.offset != 0 {
            Err(Error::InvalidArg(format!(
                "inline chunk with offset {} != 0",
                req.offset
            )))
        // 即使偏移为零，也不支持对内联内容执行截断或扩展。
        } else if req.is_truncate || req.is_extend {
            Err(Error::InvalidArg(
                "inline chunk doesn't support truncate".into(),
            ))
        // 普通内联写不能生成空块，缺块删除的空占位另行创建。
        } else if req.length == 0 {
            Err(Error::InvalidArg(
                "inline chunk doesn't support being empty".into(),
            ))
        } else {
            // 以完整键对应的所有者和载荷长度构造内联块。
            let mut new_chunk = self.allocators.allocate_inline_chunk(
                ChunkOwner::from_chunk_id(chunk_id),
                Size::from(req.length),
            )?;
            // 上游提供了校验值才需要重算比较，否则入口已计算本地值。
            if !req.without_checksum {
                // 对本次完整载荷计算 CRC32C，尚未把内容交给新块。
                let checksum = crc_fast::crc32_iscsi(data);
                // 不匹配时记录诊断并退出，已分配的临时块随返回释放。
                if checksum != req.checksum {
                    // 标记错误来自传入数据，方便存储端区分旧盘数据损坏。
                    req.out_checksum_mismatch_source = ChecksumMismatchSource::IncomingWrite as u8;
                    // 保留上游预期值与本地实算值，桥接层会读出这两个字段。
                    req.out_checksum_mismatch_expected = req.checksum;
                    req.out_checksum_mismatch_actual = checksum;
                    // 校验失败不产生可持久化的写句柄。
                    return Err(Error::ChecksumMismatch(format!(
                        "invalid checksum local {:08X} != remote {:08X}",
                        checksum, req.checksum
                    )));
                }
            }
            // 校验通过才复制内容和校验值，后续不再依赖外部缓冲区。
            new_chunk.copy_inline_chunk(data, req.checksum);
            Ok(new_chunk)
        }
    }

    // 为没有可复用旧数据的写分配初始布局，再按请求末端补足容量。
    fn write_new_chunk(&self, chunk_id: &[u8], req: &mut UpdateReq, data: &[u8]) -> Result<Chunk> {
        // 首段分配单独计时，后续扩展还会累加分配耗时。
        let begin = std::time::Instant::now();
        // 请求末端决定所需字节数，起始偏移前的空洞也占逻辑空间。
        let size = Size::from(req.offset + req.length);
        // 读取本次分配能否扩容的共享设置。
        let allow = self.allow_to_allocate.load(Ordering::Acquire);
        // 从完整块键取得位置所有者，所有附加段也沿用此身份。
        let owner = ChunkOwner::from_chunk_id(chunk_id);
        // 请求精确尺寸时即使启用了固定分段也优先按精确尺寸处理。
        let use_64kib_extents = req.uses_64kib_extents();
        // 固定分段从标准最小档起步，后续按相同大小逐段追加。
        let mut new_chunk = if use_64kib_extents {
            // 直接使用选中档位分配，避免通用分配失败后换成更大的档位。
            self.allocators
                .select_by_size(CHUNK_SIZE_SMALL)?
                // 从最小档取得首段，禁止扩容且无可复用空间时可返回空间不足。
                .allocate(owner, allow)?
        // 精确尺寸按 4 KiB 对齐且至少为 32 KiB，命中标准档时复用标准分配器。
        } else if req.exact_chunk_size {
            // 命中标准档时沿用普通分配的换档规则，非标准精确档失败则直接返回错误。
            self.allocators.allocate_exact(owner, size, allow)?
        } else {
            // 禁止扩组且所需容量不超过 256 KiB 时，首选档分配失败会再试一次 512 KiB 档。
            self.allocators.allocate(owner, size, allow)?
        };
        // 记录首个分配阶段的微秒耗时，数据写入耗时不计在这里。
        let latency = std::time::Instant::now().duration_since(begin).as_micros() as _;
        // 首段成功只计一次，即使分配器内部换过档，后续每加一段再累加一次。
        req.allocate_times = 1;
        req.allocate_latency = latency;
        // 固定分段的首段放不下请求末端时才需要继续分配。
        if use_64kib_extents && size > CHUNK_SIZE_SMALL {
            // 逐段扩到所需容量并写入数据，失败时局部新布局随返回释放。
            new_chunk.append_growing(data, req, &self.allocators, allow)?;
        } else {
            // 单个分配已可容纳全部内容，按新块路径初始化并写入。
            new_chunk.write_new(data, req)?;
        }

        // 返回持有位置的新块，版本与请求标识由更新入口统一补充。
        Ok(new_chunk)
    }

    // 把各候选版本及必要的脏标记加入调用方的写批，暂不发布到在写表。
    fn persist_chunks_prepare(
        &self,
        chunks: &[&WritingChunk],
        write_batch: &mut WriteBatch,
    ) -> Result<()> {
        // 逐个借用写句柄，批次构造失败不会消耗调用方的句柄。
        for chunk in chunks {
            // 比较完整键算出的指纹与块内指纹，发现不符即停止组批。
            chunk.validate_owner()?;
            // update_chunk has finished all data I/O. Only now sample the dirty
            // epoch: cleanup's subsequent syncfs must cover every older epoch.
            // 只有直接日志模式下的非删除磁盘写才需记录恢复检查标记。
            if self.use_direct_io_for_wal && !chunk.is_remove && !chunk.meta().is_inline() {
                // 数据写完后才采样脏标记代次，使随后跨代的文件系统同步覆盖这次写入。
                self.meta_store
                    .add_dirty_chunk_mut(&chunk.chunk_id, write_batch);
            }
            // 将候选元数据和删除标志一起序列化到待提交键，重启可还原操作意图。
            self.meta_store.persist_writing_chunk_mut(
                &chunk.chunk_id,
                chunk.meta(),
                // 单独保存删除标志，恢复时不能仅凭块长度推断删除意图。
                chunk.is_remove,
                write_batch,
            )?;
        }
        Ok(())
    }

    // 批量记录待提交版本，写库成功后才建立可供未提交读使用的内存引用。
    pub fn persist_chunks(
        &self,
        chunks: &[&WritingChunk],
        sync: bool,
        metrics: &mut RocksDBMetrics,
    ) -> Result<()> {
        // 空批直接成功，不提交数据库写入或改写延迟统计。
        if chunks.is_empty() {
            return Ok(());
        }

        // 从组批前开始计时，后续分别测量写库和登记持有者的耗时。
        let begin = std::time::Instant::now();
        // 为本次持久化单独构造写批，准备失败时随作用域丢弃。
        let mut write_batch = RocksDB::new_write_batch();
        // 写入前先验证整批所有者并编码待提交记录。
        self.persist_chunks_prepare(chunks, &mut write_batch)?;
        // 分别记录数据库操作条数和序列化字节数，一个块可能产生多项操作。
        metrics.write_batch_len = write_batch.len() as u64;
        metrics.write_batch_bytes = write_batch.size_in_bytes() as u64;
        // 从这里开始单独计算元数据库写入耗时。
        let prepare_end = std::time::Instant::now();

        // 同步选项作用于数据库写批，失败时不会执行内存登记。
        self.meta_store.write(write_batch, sync)?;
        // 记下写库返回时刻，将后续在写表操作单独计时。
        let update_end = std::time::Instant::now();

        // 逐块登记候选版本，若发现活跃冲突，已写入数据库的记录不会自动撤销。
        self.persist_chunks_finish(chunks)?;
        let finish_end = std::time::Instant::now();

        // 成功后按微秒报告组批、数据库更新与内存登记三个阶段。
        metrics.persist_prepare_latency = prepare_end.duration_since(begin).as_micros() as _;
        metrics.update_latency = update_end.duration_since(prepare_end).as_micros() as _;
        metrics.persist_finish_latency = finish_end.duration_since(update_end).as_micros() as _;
        Ok(())
    }

    /// Discard an explicitly rejected batch while the caller still owns the
    /// persisted writing handles and holds its per-chunk write locks.
    // 后继因访问时间冲突或空间不足拒绝写入时，存储端仍持逐块写锁并交回待丢弃句柄。
    pub fn discard_chunks(&self, chunks: Vec<WritingChunk>) -> Result<()> {
        // 生产路径同步删除待提交日志，成功后才允许析构释放对应持有者。
        self.discard_chunks_with(chunks, |batch| self.meta_store.write(batch, true))
    }

    // 先核对整批写句柄仍对应当前候选，再调用一次写入回调执行删除。
    fn discard_chunks_with(
        &self,
        mut chunks: Vec<WritingChunk>,
        write: impl FnOnce(WriteBatch) -> Result<()>,
    ) -> Result<()> {
        // 没有待丢弃句柄时无需调用写入回调。
        if chunks.is_empty() {
            return Ok(());
        }
        // 删除操作先暂存在本地，避免发现无效句柄时只删掉前半批日志。
        let mut batch = RocksDB::new_write_batch();
        // 逐项借用句柄检查，真正的析构发生在整批处理结束后。
        for chunk in &chunks {
            // 依照句柄保存的前缀长度锁住其在写表分片，本轮结束即释放。
            let list = chunk.list.get(&chunk.chunk_id[..chunk.prefix_len as usize]);
            // 缺少命名空间或同键记录都表示无法确认当前写入身份。
            let holder = list.as_ref().and_then(|list| list.get(&chunk.chunk_id));
            // 要求句柄来自本引擎共享的在写表，防止跨引擎误删日志。
            if !Arc::ptr_eq(&chunk.list, &self.writing_list)
                // 同键记录还必须存在、仍活跃，且操作类型和元数据均相符。
                || !holder.is_some_and(|h| {
                    !h.abort && h.is_remove == chunk.is_remove && h.chunk.meta() == chunk.meta()
                })
            {
                // 任一不匹配就拒绝整批删除，未标成功的句柄按中止规则析构。
                return Err(Error::InvalidArg(format!(
                    "chunk {} is not the active persisted write",
                    hex::encode_upper(&chunk.chunk_id)
                )));
            }
            // 只删除待提交键，保留已提交块和可能仍需检查的脏标记。
            self.meta_store
                .remove_writing_chunk_mut(&chunk.chunk_id, &mut batch);
        }
        // 删除失败也会消耗句柄，析构只把同键持有者标为中止，不能用原指针重试。
        write(batch)?;
        // Commit and discard both retire the writing holder on drop. A failed
        // WAL deletion instead follows the usual abort path and pins its data.
        // 日志删除成功后逐个切换析构行为，不再保留候选版本。
        for chunk in &mut chunks {
            // 这里的成功标志只控制移除持有者，丢弃不会发布候选块。
            chunk.commit_succ();
        }
        Ok(())
    }

    // 在数据库已接受待提交批次后，为每个候选版本保留一份内存引用。
    fn persist_chunks_finish(&self, chunks: &[&WritingChunk]) -> Result<()> {
        // 逐块登记，后续冲突不会撤销前面已经插入的持有者。
        for &chunk in chunks {
            // 从完整键截取命名空间，内层表仍使用完整块键。
            let prefix: Bytes = chunk.chunk_id[..self.prefix_len].into();
            // 获取分片写守卫，检查旧状态和替换记录在同一锁内完成。
            let mut writing_list = self.writing_list.entry(prefix).or_default();
            // 区分已中止、仍在写和首次登记三种同键状态。
            match writing_list.entry(chunk.chunk_id.clone()) {
                // 只有旧持有者已中止时，才允许新持久化记录取代它。
                std::collections::hash_map::Entry::Occupied(mut occupied_entry)
                    if occupied_entry.get().abort =>
                {
                    // 替换时释放表对旧候选的引用，其他读者持有的副本仍有效。
                    occupied_entry.insert(WritingHolder {
                        chunk: chunk.chunk.clone(),
                        // 新候选恢复为活跃状态，并携带本次删除意图。
                        abort: false,
                        is_remove: chunk.is_remove,
                    });
                }
                // 已存在活跃写时拒绝覆盖，外层逐块写锁应避免这种冲突。
                std::collections::hash_map::Entry::Occupied(occupied_entry) => {
                    // 此错误发生在写库之后，调用方不能据此推断数据库没有变化。
                    return Err(Error::InvalidArg(format!(
                        "chunk {} is in writing ({:?})",
                        hex::encode_upper(&chunk.chunk_id),
                        occupied_entry.get().chunk.meta(),
                    )));
                }
                // 首次登记时由空槽接管候选块副本。
                std::collections::hash_map::Entry::Vacant(vacant_entry) => {
                    // 保留独立于调用方写句柄的引用，未成功提交时仍可供恢复使用。
                    vacant_entry.insert(WritingHolder {
                        chunk: chunk.chunk.clone(),
                        // 新记录尚有写句柄负责收尾，不能被当作中止项清理。
                        abort: false,
                        is_remove: chunk.is_remove,
                    });
                }
            }
        }

        Ok(())
    }

    /// Publish physical ownership after the metadata batch succeeds. Shared blocks
    /// stay committed while old readers continue to pin blocks removed by a move.
    // 仅在元数据写批成功后向分配器发布两个布局之间的位置差集。
    fn publish_positions(
        &self,
        old: Option<&ChunkMeta>,
        new: Option<&ChunkMeta>,
        owner: ChunkOwner,
    ) {
        // 创建或替换有新布局，纯删除跳过新增位置处理。
        if let Some(new) = new {
            // 只遍历新布局独有的位置，保留双方共享位置的原状态。
            for pos in new.positions_missing_from(old) {
                // 将新位置标记为该所有者的有效占用，避免最后一个临时引用释放时回收。
                self.allocators.mark_alive(pos, owner);
            }
        }
        // 替换或删除有旧布局，首次创建不需要撤销旧位置。
        if let Some(old) = old {
            // 从旧布局中筛出新版本不再引用的位置。
            for pos in old.positions_missing_from(new) {
                // 撤销已提交占用，仍有旧读者引用的位置不能立即复用。
                self.allocators.mark_deleted(pos, owner);
            }
        }
    }

    // 消费一个写句柄，在同键锁内完成数据库变更与缓存发布。
    pub fn commit_chunk(&self, mut chunk: WritingChunk, sync: bool) -> Result<ChunkArc> {
        // 先拒绝所有者不匹配的句柄，避免按错误块键变更索引。
        chunk.validate_owner()?;
        // 仅清除候选副本的未提交位，析构成功标志还要等写库完成。
        chunk.set_committed();
        // 后续数据库与缓存操作都以句柄携带的完整键为准。
        let chunk_id = &chunk.chunk_id;
        // 克隆候选块形成返回引用，删除成功时也会返回这份对象。
        let new_chunk: ChunkArc = (&chunk).into();

        // 删除与写入分开收尾，删除不会把候选对象放入已提交缓存。
        if chunk.is_remove {
            // 锁定目标条目直到删除完成，阻止其他读取把旧元数据重新填入。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 在锁内重新取得当前已提交布局，物理位置可能已经迁移。
            match Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)? {
                // 已提交块存在时要同时清除索引、占用和待提交日志。
                Some(old_chunk) => {
                    // 先按当前布局写入删除批次，失败时保留原缓存与已提交占用。
                    self.meta_store.remove(chunk_id, old_chunk.meta(), sync)?;
                    // 数据库删除成功才通知分配器撤销旧布局。
                    self.publish_positions(Some(old_chunk.meta()), None, old_chunk.owner());
                }
                // 缺块删除没有可撤销的位置，但仍可能有本次删除的待提交记录。
                None => {
                    // 仅移除待提交键，使缺块删除也能正常结束。
                    self.meta_store.remove_writing_chunk(chunk_id, sync)?;
                }
            }
            // 清空条目，后续已提交读应得到缺块结果。
            entry.remove();
            // 显式释放条目锁，再让写句柄的析构路径访问在写表。
            drop(entry);
            // 标记句柄可在析构时删除同键持有者。
            chunk.commit_succ();
            // 返回删除操作对应的块引用，不能据此判断缓存中仍有该块。
            return Ok(new_chunk);
        }

        // update rocksdb under lock protection.
        // 写入路径同样持有条目锁跨过查库、数据库更新和缓存替换。
        let mut entry = self.meta_cache.entry_by_ref(chunk_id);
        // 依据锁内读到的当前版本选择替换或首次创建。
        match Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)? {
            // 有旧布局时只需变更新旧位置差集。
            Some(old_chunk) => {
                // 逻辑替换在同一批次更新索引并删除待提交记录。
                self.meta_store
                    .move_chunk(chunk_id, old_chunk.meta(), new_chunk.meta(), sync)?;
                // 将已写入数据库的位置差异同步给内存分配器。
                self.publish_positions(
                    Some(old_chunk.meta()),
                    Some(new_chunk.meta()),
                    new_chunk.owner(),
                );
            }
            // 没有旧版本时建立完整的已提交映射。
            None => {
                // 写入新块元数据、位置占用及适用的时间索引，同时清掉待提交键。
                self.meta_store
                    .add_chunk(chunk_id, new_chunk.meta(), sync)?;
                // 新建块的所有磁盘位置都需发布为有效占用。
                self.publish_positions(None, Some(new_chunk.meta()), new_chunk.owner());
            }
        }
        // 替换缓存后新读者可见已提交版本，旧强引用继续保护原对象。
        entry.insert(new_chunk.clone());
        // 解锁后才进入句柄收尾，避免把条目锁带入析构。
        drop(entry);

        // 所有发布步骤完成后标记成功，返回时析构移除在写记录。
        chunk.commit_succ();
        Ok(new_chunk)
    }

    // 按统一键序锁住整批条目，构造提交写批并把锁交给完成阶段。
    fn commit_chunks_prepare<'a>(
        &'a self,
        chunks: &mut Vec<WritingChunk>,
        chunk_ids: &BTreeSet<Bytes>,
        batch: &mut MetaBatch,
    ) -> Result<FastHashMap<Bytes, CacheEntry<'a>>> {
        // 在取得任一缓存锁前先检查全部写句柄。
        for chunk in chunks.iter() {
            // 所有者不匹配就停止，避免用其他块的位置修改本键索引。
            chunk.validate_owner()?;
        }
        // lock it.
        // 用完整块键保存条目守卫，后续可以按原请求顺序取回。
        let mut entries = FastHashMap::with_capacity(chunk_ids.len());
        // 按有序集合逐键加锁，让重叠批次以相同顺序等待。
        for chunk_id in chunk_ids {
            // 进入当前键的临界区，前面取得的锁仍由守卫表持有。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 视需要从库中装载旧版本，失败时已收集的守卫自动释放。
            Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)?;
            // 保存守卫跨越数据库写入，避免提交前旧布局被并发替换。
            entries.insert(chunk_id.clone(), entry);
        }

        // 全部锁就绪后按输入顺序生成各块的数据库操作。
        for chunk in chunks {
            // 只清除提交副本的未提交位，在写表中的副本保持原样，写库失败时仍可供恢复。
            chunk.set_committed();
            // 删除请求依据当前是否存在已提交版本决定清理范围。
            if chunk.is_remove {
                // 每个键都已在前一轮锁定，因此可以直接查对应守卫。
                match entries.get_mut(&chunk.chunk_id).unwrap().get() {
                    // 存在旧版本时把索引、位置及访问记录的删除加入同一批次。
                    Some(old_chunk) => {
                        // 旧布局提供位置和时间索引键，供本批一起撤销。
                        self.meta_store
                            .remove_mut(&chunk.chunk_id, old_chunk.meta(), batch)?
                    }
                    // 缺块时只清理待提交日志，不产生空间扣减。
                    None => self
                        .meta_store
                        .remove_writing_chunk_mut(&chunk.chunk_id, batch.as_write_batch_mut()),
                }
            } else {
                // 非删除请求从锁定的缓存项判断应替换还是新增。
                match entries.get_mut(&chunk.chunk_id).unwrap().get() {
                    // 已有块按布局差集变更位置，避免重复占用共享段。
                    Some(old_chunk) => self.meta_store.move_chunk_mut(
                        &chunk.chunk_id,
                        old_chunk.meta(),
                        chunk.meta(),
                        // 这里是逻辑提交，需要同时移除待提交日志。
                        true,
                        batch,
                    )?,
                    // 新块把全部位置和元数据登记到同一提交批次。
                    None => self
                        .meta_store
                        .add_chunk_mut(&chunk.chunk_id, chunk.meta(), batch)?,
                }
            }
        }

        // 将守卫所有权移交给写库阶段，调用者须保留至发布完成。
        Ok(entries)
    }

    // 消费整批写句柄，拒绝重复键并在一次数据库写入后发布结果。
    pub fn commit_chunks(
        &self,
        mut chunks: Vec<WritingChunk>,
        sync: bool,
        metrics: &mut RocksDBMetrics,
    ) -> Result<()> {
        // 准备阶段耗时包含去重、等待条目锁和构造元数据批次。
        let begin = std::time::Instant::now();
        // 收集有序唯一键，为整批提供确定的加锁顺序。
        let chunk_ids = chunks
            .iter()
            .map(|c| c.chunk_id.clone())
            .collect::<BTreeSet<_>>();
        // 去重后数量减少说明同键出现多次，无法共用一个旧版本执行两次提交。
        if chunk_ids.len() != chunks.len() {
            return Err(Error::InvalidArg("same chunk id in the batch!".into()));
        }

        // 用元数据批次合并位置变更产生的空间统计操作。
        let mut batch = MetaBatch::new();
        // 准备写批并保留条目守卫，发生错误时句柄仍按未成功析构。
        let entries = self.commit_chunks_prepare(&mut chunks, &chunk_ids, &mut batch)?;
        // 读取批次长度会先写入累计的空间变化，使操作数和字节数包含这些变更。
        metrics.write_batch_len = batch.len() as u64;
        metrics.write_batch_bytes = batch.size_in_bytes() as u64;
        // 将构造写批的时间与结束组批及写库的时间分开。
        let prepare_end = std::time::Instant::now();

        // 结束组批并按请求同步级别写库，失败则不会发布新布局。
        self.meta_store.write(batch.finish(), sync)?;
        // 从写库返回时开始计量持锁发布与句柄收尾。
        let update_end = std::time::Instant::now();

        // 写库成功后把句柄和锁一起交给完成阶段。
        self.commit_chunks_finish(chunks, entries)?;
        let finish_end = std::time::Instant::now();

        // 把准备、数据库写入和内存发布的时间分别换算为微秒。
        metrics.commit_prepare_latency = prepare_end.duration_since(begin).as_micros() as _;
        metrics.update_latency = update_end.duration_since(prepare_end).as_micros() as _;
        metrics.commit_finish_latency = finish_end.duration_since(update_end).as_micros() as _;
        Ok(())
    }

    // 消费准备阶段留下的守卫和写句柄，逐项发布已经写库的提交结果。
    pub fn commit_chunks_finish(
        &self,
        mut chunks: Vec<WritingChunk>,
        mut entries: FastHashMap<Bytes, CacheEntry>,
    ) -> Result<()> {
        // 整批守卫仍在，逐块更新过程中其他同键读者不能抢先装载。
        for chunk in &mut chunks {
            // 标记成功，函数结束时由句柄析构移除对应在写记录。
            chunk.commit_succ();
            // 使用准备阶段锁住的同一条目，避免再次加锁。
            let entry = entries.get_mut(&chunk.chunk_id).unwrap();
            // 暂持旧版本强引用，确保计算布局差集期间旧位置仍受保护。
            let old_chunk = entry.get().as_ref().cloned();
            // 删除提交只需撤销旧占用并清空缓存。
            if chunk.is_remove {
                // 旧块缺失时传入空布局，分配器无需处理物理位置。
                self.publish_positions(
                    old_chunk.as_ref().map(|c| c.meta()),
                    None,
                    chunk.chunk.owner(),
                );
                // 清掉缓存映射，已持有旧引用的读者仍能完成读取。
                entry.remove();
            } else {
                // 写入提交按新旧布局差异发布位置，共享段继续归原所有者。
                self.publish_positions(
                    old_chunk.as_ref().map(|c| c.meta()),
                    Some(chunk.meta()),
                    chunk.chunk.owner(),
                );
                // 从写句柄克隆已提交块放入缓存，使之独立于句柄析构。
                entry.insert(chunk.deref().into());
            }
        }
        Ok(())
    }

    // 为不同任务合并持久化和提交，前者借用候选句柄，后者接管句柄所有权。
    pub fn persist_and_commit_chunks(
        &self,
        persist_chunks: &[&WritingChunk],
        mut commit_chunks: Vec<WritingChunk>,
        sync: bool,
        metrics: &mut RocksDBMetrics,
    ) -> Result<()> {
        // 分开记录两类任务的准备与收尾时间，共用一次数据库更新耗时。
        let begin = std::time::Instant::now();
        // 只对提交集合排序去重，持久化集合不在这里获取已提交条目锁。
        let chunk_ids = commit_chunks
            .iter()
            .map(|c| c.chunk_id.clone())
            .collect::<BTreeSet<_>>();
        // 拒绝提交集合内部的重复键，此处没有检查两组之间是否重叠。
        if chunk_ids.len() != commit_chunks.len() {
            return Err(Error::InvalidArg("same chunk id in the batch!".into()));
        }
        // 先用元数据批次归并提交造成的位置和空间变化。
        let mut batch = MetaBatch::new();
        // 准备提交并锁住相关条目，直到共用写批成功且提交结果发布。
        let entries = self.commit_chunks_prepare(&mut commit_chunks, &chunk_ids, &mut batch)?;
        // 提交组的加锁及索引准备到此为止，接下来计入持久化准备。
        let commit_prepare_end = std::time::Instant::now();

        // Finishing the MetaBatch flushes its used-size operands; the persist
        // phase only adds WAL records and cannot touch used size.
        // 先把累计的空间变更并入写批，之后可直接追加待提交记录。
        let mut write_batch = batch.finish();
        // 对借入的候选编码日志和脏标记，准备失败则整份写批不送库。
        self.persist_chunks_prepare(persist_chunks, &mut write_batch)?;
        // 合并后的操作条数及字节数供上层统计本次数据库负载。
        metrics.write_batch_len = write_batch.len() as u64;
        metrics.write_batch_bytes = write_batch.size_in_bytes() as u64;
        // 写批内容已确定，之后单独测量两组共用的数据库耗时。
        let persist_prepare_end = std::time::Instant::now();

        // 写库失败时提交句柄随返回析构并中止已有记录，暂存句柄仍归 C++ 提交上下文。
        self.meta_store.write(write_batch, sync)?;
        let update_end = std::time::Instant::now();

        // 先发布提交结果并释放旧持有者和条目锁，再登记新候选。
        self.commit_chunks_finish(commit_chunks, entries)?;
        // 记录提交组完成时刻，后续只计量在写表登记。
        let commit_finish_end = std::time::Instant::now();

        // 登记冲突会让 C++ 向整批作业报告元数据写入失败，但不会撤销已发布的提交或已登记的候选。
        self.persist_chunks_finish(persist_chunks)?;
        // 所有组均成功后才填报完整的分阶段延迟。
        let persist_finish_end = std::time::Instant::now();

        // 分别报告两组准备时间，避免把提交加锁耗时算入持久化。
        metrics.commit_prepare_latency = commit_prepare_end.duration_since(begin).as_micros() as _;
        metrics.persist_prepare_latency = persist_prepare_end
            .duration_since(commit_prepare_end)
            .as_micros() as _;
        // 数据库写入只计一次，两个完成阶段分别计时。
        metrics.update_latency = update_end.duration_since(persist_prepare_end).as_micros() as _;
        metrics.commit_finish_latency =
            commit_finish_end.duration_since(update_end).as_micros() as _;
        // 最后一段只覆盖向在写表登记新候选的时间。
        metrics.persist_finish_latency = persist_finish_end
            .duration_since(commit_finish_end)
            .as_micros() as _;

        Ok(())
    }

    // 列出指定命名空间的全部在写项，C++ 查询接口只取去掉前缀的块 ID。
    pub fn query_uncommitted_chunks(&self, prefix: &[u8]) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 获取命名空间分片写守卫，缺失时会建立空表。
        let writing_list = self.writing_list.entry(prefix.into()).or_default();
        // 依照锁内的记录数预留结果空间。
        let mut uncommitted_chunks = Vec::with_capacity(writing_list.len());
        // 遍历持有者时不按活跃状态筛选，返回顺序取决于哈希表。
        for (chunk_id, holder) in writing_list.iter() {
            // 复制键和元数据，返回值无需继续持有分片锁或块引用。
            uncommitted_chunks.push((chunk_id.clone(), holder.chunk.meta().clone()));
        }
        Ok(uncommitted_chunks)
    }

    /// Discard a namespace's pending writes instead of recovering them by commit.
    ///
    /// Call only after a successful `open`, during exclusive startup recovery,
    /// before normal writes or background maintenance begin. The caller must
    /// explicitly decide that these writes no longer need recovery. Rejecting
    /// active holders is a guard against misuse, not a concurrency guarantee:
    /// `abort` does not distinguish startup entries from writes dropped later.
    /// `prefix` must contain exactly `self.prefix_len` bytes.
    ///
    /// Pending WAL deletions are synced before their holders are released. On
    /// write failure, all holders and their position reservations remain intact.
    /// Independent positions are reclaimed after their last reader is dropped;
    /// positions shared with committed chunks remain occupied. Committed
    /// metadata and dirty markers are preserved, so startup dirty verification
    /// must still run for the remaining data. Returns the number discarded;
    /// an absent or already discarded namespace returns zero.
    // 仅在启动独占恢复期间，按完整命名空间丢弃不再需要恢复的候选版本。
    pub fn discard_uncommitted_chunks(&self, prefix: &[u8]) -> Result<u64> {
        // 同步删除日志后才释放引用，已提交元数据和脏标记留给后续检查。
        self.discard_uncommitted_chunks_with(prefix, |batch| self.meta_store.write(batch, true))
    }

    // 把删除动作交给一次性回调，失败时仍由原表持有全部候选块。
    fn discard_uncommitted_chunks_with(
        &self,
        prefix: &[u8],
        write: impl FnOnce(WriteBatch) -> Result<()>,
    ) -> Result<u64> {
        // 要求精确的命名空间长度，不能用短前缀跨多个命名空间清理。
        if prefix.len() != self.prefix_len {
            return Err(Error::InvalidArg(format!(
                "prefix.len() != prefix len: {prefix:?}, {}",
                self.prefix_len
            )));
        }
        // 锁住该分片直到日志删除完成，防止在检查与移除之间换掉持有者。
        let entry = match self.writing_list.entry(prefix.into()) {
            // 已存在的表项连同写守卫一起交给下面的检查和清理步骤。
            dashmap::Entry::Occupied(entry) => entry,
            // 命名空间不存在或已被清理时直接返回零，不新建空表。
            dashmap::Entry::Vacant(_) => return Ok(0),
        };
        // 为整个命名空间构造一份删除批次，先检查完再写库。
        let mut batch = RocksDB::new_write_batch();
        // 遍历该前缀下所有持有者，任一仍活跃都会阻止整批丢弃。
        for (chunk_id, holder) in entry.get() {
            // 未中止说明仍可能有写句柄执行提交，不能在这里抢先回收。
            if !holder.abort {
                return Err(Error::InvalidArg(format!(
                    "cannot discard chunk {} while it is in writing",
                    hex::encode_upper(chunk_id)
                )));
            }
            // 只把候选日志键加入删除批次，不改已提交位置索引。
            self.meta_store
                .remove_writing_chunk_mut(chunk_id, &mut batch);
        }
        // 移除表项前保存本次实际要丢弃的记录数。
        let count = entry.get().len() as u64;
        // 空表无需写库，但仍会在下方清除空的命名空间表项。
        if count != 0 {
            // 回调失败时守卫自动解锁，表项仍在，保留原引用以便重试。
            write(batch)?;
        }
        // Successful open already removed temporary recovery mappings. Dropping
        // holders handles independent and shared positions without mark_deleted.
        // 删除成功后取出并释放整张子表，独占位置等最后一个引用消失才回收。
        drop(entry.remove());
        Ok(count)
    }

    // 路由更新让目标从 LASTSRV 转入 SERVING、SYNCING 或 WAITING 且仍有本地实例时，按新链版本恢复提交。
    pub fn handle_uncommitted_chunks(
        &self,
        prefix: &[u8],
        chain_ver: u32,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 调用方须暂停该命名空间的前台操作，分片锁不覆盖后续提交，遍历也不排除活跃项。
        let mut writing_list = self.writing_list.entry(prefix.into()).or_default();

        // 为提交句柄与返回的元数据副本分别预留空间。
        let mut chunks = Vec::with_capacity(writing_list.len());
        let mut uncommitted_chunks = Vec::with_capacity(writing_list.len());
        // commit it!
        // 遍历全部候选，待删除项也需恢复为对应的提交操作。
        for (chunk_id, holder) in writing_list.iter_mut() {
            // 先就地修改持有者的链版本，后续提交失败也不会恢复旧值。
            holder.chunk.set_chain_ver(chain_ver);
            // 克隆块让提交句柄持有位置，原持有者在提交收尾前仍在表中。
            let chunk = holder.chunk.clone();
            // 重新构造拥有完整键和在写表引用的写句柄，复用正常提交路径。
            chunks.push(WritingChunk {
                chunk_id: chunk_id.clone(),
                chunk,
                // 析构通过同一共享表和前缀长度定位原持有者。
                list: self.writing_list.clone(),
                prefix_len: self.prefix_len as _,
                // 沿用原删除意图，默认失败时保留中止记录。
                is_remove: holder.is_remove,
                commit_succ: false,
            });
            // 在提交清除未提交位之前复制返回元数据，保留恢复时的候选视图。
            uncommitted_chunks.push((chunk_id.clone(), holder.chunk.meta().clone()));
        }
        // 先释放分片锁，避免提交获取缓存锁或句柄析构回到同一分片时互相等待。
        drop(writing_list);
        // 恢复提交不要求同步日志，失败时重建的句柄析构并中止同键记录，表中保留改过的链版本。
        self.commit_chunks(chunks, false, &mut Default::default())?;
        // 成功后 C++ 用提交前的副本记录恢复详情，不能凭其中的未提交位判断提交失败。
        Ok(uncommitted_chunks)
    }

    /// Query chunks within a single range [begin, end) with a maximum count limit.
    /// Bounds and returned IDs are original application IDs, including the namespace.
    /// Each range must stay within one namespace and one encoding region. IDs whose
    /// first byte after `prefix_len` is >= 0x80 use ascending byte order; lower IDs
    /// retain legacy scan order. A range ending exactly at the 0x80 boundary is
    /// allowed for the legacy region. Crossing regions returns `InvalidArg`.
    ///
    /// `access_timestamp` values are merged from the separate
    /// ACCESS_TIMESTAMP_KEY_PREFIX inside `meta_store.query_chunks`.
    // 按含命名空间的左闭右开边界查询已提交块，单个区间须符合键编码分区约束。
    pub fn query_chunks(
        &self,
        begin: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 元数据层执行范围校验、限量扫描和独立访问统计合并。
        let mut chunks = self.meta_store.query_chunks(begin, end, max_count)?;
        // 遍历实际返回的记录，不改变底层扫描顺序。
        for (_, meta) in &mut chunks {
            // 旧记录没有标签时用校验值的小端字节补齐。
            meta.set_default_etag_if_need();
        }
        Ok(chunks)
    }

    /// Merge committed chunks from `(engine, namespace_prefix)` sources.
    ///
    /// `begin` and `end` exclude the namespace and define `[begin, end)`. Both
    /// must be nonempty and start with a byte >= 0x80. All engines must use the
    /// same `prefix_len`, and each prefix must have exactly that length. These
    /// requirements are checked even for a zero limit or an empty range. Empty
    /// bounds do not represent an unbounded range.
    ///
    /// Returns at most `max_count` entries in ascending namespace-relative ID
    /// order, with full original IDs and the same metadata as `query_chunks`.
    /// Equal suffixes are all retained, ordered by input source index. Repeated
    /// sources likewise produce repeated results. Valid `begin >= end`, zero
    /// limits and empty source lists return no entries.
    ///
    /// Each source uses its own snapshot for metadata and access counters; there
    /// is no atomic snapshot across databases. Any read error fails the call.
    /// The merge uses O(K + N) memory and O(K + N log K) comparisons for K sources
    /// and N results, without fetching `max_count` metadata records per source.
    ///
    /// If a limit splits equal suffixes, resuming at the last suffix plus `[0]`
    /// skips its remaining duplicates. This API does not provide a merge cursor.
    // 跨来源按去掉命名空间后的块键归并，保留同后缀的各来源记录。
    pub fn merge_query_chunks(
        sources: &[(&Engine, &[u8])],
        begin: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 保留输入来源顺序和重复项，相同后缀按来源下标决定先后。
        let stores: Vec<_> = sources
            .iter()
            // 每个来源仅借用元数据库和命名空间前缀，不叠加引擎在写表。
            .map(|(engine, prefix)| (engine.meta_store.as_ref(), *prefix))
            .collect();
        // 由元数据层在各自快照上归并并应用总量上限，任一来源出错即返回。
        let mut chunks =
            MetaStore::merge_query_chunks(&stores, begin.as_ref(), end.as_ref(), max_count)?;
        // 按归并完成后的顺序遍历结果，无需再按完整键排序。
        for (_, meta) in &mut chunks {
            // 与单区间查询一样为没有标签的已提交块生成默认标签。
            meta.set_default_etag_if_need();
        }
        Ok(chunks)
    }

    /// Query chunks across multiple ranges in the same snapshot to ensure consistency.
    /// Each range is specified as (begin, end, max_count) and results are returned
    /// in the same order as the input ranges.
    ///
    /// This method ensures that all queries are performed against the same database
    /// snapshot, providing a consistent view of the data across all ranges.
    /// A range with `end` equal to `begin` followed by one zero byte performs an
    /// exact point lookup on the shared iterator for any positive `max_count`.
    /// For a valid range, a missing point key or zero count produces an empty result.
    ///
    /// # Arguments
    /// * `ranges` - A slice of tuples, each containing (begin, end, max_count)
    ///
    /// # Returns
    /// A vector where each element corresponds to the query results for the respective
    /// input range. Each inner vector uses the ordering documented by `query_chunks`.
    /// Different ranges may use different regions, but a single invalid range fails
    /// the entire batch, including when that range has a zero count limit.
    ///
    /// # Example
    /// ```rust,ignore
    /// let ranges = vec![
    ///     (b"a".as_slice(), b"b".as_slice(), 10u64),
    ///     (b"c".as_slice(), b"d".as_slice(), 5u64),
    /// ];
    /// let results = engine.batch_query_chunks(&ranges)?;
    /// // results[0] contains up to 10 chunks from range [a, b)
    /// // results[1] contains up to 5 chunks from range [c, d)
    /// ```
    // 在同一数据库快照上批查多个区间，按输入顺序保留各区间的独立结果。
    pub fn batch_query_chunks<'a>(
        &self,
        ranges: impl IntoIterator<Item = (&'a [u8], &'a [u8], u64)> + 'a,
    ) -> Result<Vec<Vec<(Bytes, ChunkMeta)>>> {
        // 一次交给元数据层共享快照，任一区间非法会使整批失败。
        let mut results = self.meta_store.batch_query_chunks(ranges)?;

        // Apply etag handling for all results.
        // Note: access_timestamps are already loaded (merged from the separate
        // ACCESS_TIMESTAMP_KEY_PREFIX) inside meta_store.batch_query_chunks ->
        // query_chunks_from_iterator -> load_access_timestamps.
        // 外层按输入区间遍历，空区间仍保留对应的结果槽。
        for chunks in &mut results {
            // 内层只访问该区间实际命中的块，访问统计已由元数据层合并。
            for (_, meta) in chunks {
                // 对每份结果补齐缺省标签，重叠区间中的同键各自处理。
                meta.set_default_etag_if_need();
            }
        }

        Ok(results)
    }

    /// Read a fresh, coordinated page of committed and writing metadata for resync.
    ///
    /// `prefix` must contain exactly `self.prefix_len` bytes. Entry IDs and
    /// `ChunkId` boundaries exclude that prefix, so boundaries can be passed to
    /// a replica with a different namespace prefix. IDs follow
    /// [`compare_sync_chunk_ids`], the marker-dependent committed-key order.
    ///
    /// The page completely covers `[begin, covered_end)` in this call's view.
    /// `max_committed` must be positive and limits only committed entries: writing
    /// entries, including aborted writes and pending deletions, can increase the
    /// result count beyond this limit. Writing metadata overrides committed
    /// metadata with the same ID. The next committed ID supplies the exclusive
    /// boundary and is left, together with its writing metadata, for the next page.
    ///
    /// Each call walks the namespace's writing list and may temporarily copy
    /// O(W) IDs and compact metadata. No lock, iterator or snapshot survives the
    /// call. Retries and later pages can see different data or boundaries;
    /// replication must handle subsequent changes in already covered intervals.
    // 为副本同步生成一页不含命名空间前缀的记录，已提交数量决定覆盖边界。
    pub fn query_sync_chunk_page(
        &self,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        upper_bound: &SyncChunkBoundary,
        max_committed: u64,
    ) -> Result<SyncChunkPage> {
        // 先校验前缀、区间边界和正数上限，空区间也不能绕过校验。
        self.meta_store
            .validate_sync_chunk_page(prefix, begin, upper_bound, max_committed)?;
        // 起止相同表示合法空区间，无需访问在写表或创建迭代器。
        if begin == upper_bound {
            // 返回空页并明确已到上界，调用方无需用同一游标继续。
            return Ok(SyncChunkPage {
                entries: Vec::new(),
                // 空区间的排他终点就是请求上界，不需要另选下页起点。
                covered_end: upper_bound.clone(),
                reached_upper_bound: true,
            });
        }

        // 在同一个分片锁保护窗口内取得候选副本和已定位的数据库视图。
        let (writing, mut it) = self.capture_sync_chunk_page(
            prefix,
            begin,
            upper_bound,
            max_committed,
            #[cfg(test)]
            || {},
        )?;
        // 锁外完成已提交扫描和候选覆盖，迭代器只在本次调用内有效。
        self.finish_sync_chunk_page(&mut it, writing, prefix, begin, upper_bound, max_committed)
    }

    // 提交先写库再移除候选，持锁捕获两份视图可避免读到旧库后又漏掉刚移除的候选。
    fn capture_sync_chunk_page(
        &self,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        upper_bound: &SyncChunkBoundary,
        max_committed: u64,
        #[cfg(test)] after_view_created: impl FnOnce(),
    ) -> Result<(FastHashMap<Bytes, SyncChunkMeta>, RocksDBIterator<'_>)> {
        // Even an absent namespace needs the shard guard until the iterator has
        // been created and sought. A commit publishes RocksDB before removing
        // its writing entry; holding this guard bridges the two representations.
        // 即使表项为空也持有分片守卫，直到数据库视图定位完成才允许增删候选。
        let writing_entry = self.writing_list.entry(prefix.into());
        // 临时表按去掉命名空间的 ID 索引，后续可与其他副本的边界比较。
        let mut writing = FastHashMap::new();
        // 存在该命名空间才复制持有者，空槽无需插入默认表。
        if let dashmap::Entry::Occupied(occupied) = &writing_entry {
            // 遍历全部在写项，包括中止版本和待删除项，不占已提交数量配额。
            for (chunk_id, holder) in occupied.get().iter() {
                // 取相对 ID，避免副本间不同的命名空间前缀影响比较。
                let id = &chunk_id[prefix.len()..];
                // 按同步键序保留大于等于起点且严格小于上界的候选。
                if !begin.cmp_chunk_id(id).is_gt() && upper_bound.cmp_chunk_id(id).is_gt() {
                    // 只复制同步需要的元数据，释放锁后无需保留原持有者。
                    writing.insert(id.into(), SyncChunkMeta::from(holder.chunk.meta()));
                }
            }
        }
        // 持锁创建并定位已提交迭代器，失败时守卫随错误返回释放。
        let it = self
            .meta_store
            .sync_chunk_iterator(prefix, begin, max_committed)?;
        #[cfg(test)]
        after_view_created();
        // 两份视图都固定后立即解锁，不让整页数据库扫描阻塞在写表。
        drop(writing_entry);
        // 把候选副本和所定位的迭代器一并交给合并阶段。
        Ok((writing, it))
    }

    // 按已提交扫描确定的实际覆盖范围叠加候选，并恢复同步键序。
    fn finish_sync_chunk_page(
        &self,
        it: &mut RocksDBIterator<'_>,
        writing: FastHashMap<Bytes, SyncChunkMeta>,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        upper_bound: &SyncChunkBoundary,
        max_committed: u64,
    ) -> Result<SyncChunkPage> {
        // 读取至已提交上限，用下一条未消费的键或请求上界作为排他终点。
        let mut page = self.meta_store.query_sync_chunk_page_from_iterator(
            it,
            prefix,
            begin,
            upper_bound,
            max_committed,
        )?;
        // 暂时改用按相对 ID 索引的表，让同键候选直接替换旧版本。
        let mut entries: FastHashMap<_, _> = page.entries.into_iter().collect();
        // 遍历捕获时整个请求区间内的候选，实际页可能比请求区间更短。
        for (id, meta) in writing {
            // 严格排除页尾及之后的候选，边界上的两种版本都留给下一页。
            if page.covered_end.cmp_chunk_id(&id).is_gt() {
                // 同键覆盖，新增候选则可能使结果数量超过已提交上限。
                entries.insert(id, meta);
            }
        }
        // 把合并结果放回原页，沿用已提交扫描给出的终点和到界标志。
        page.entries = entries.into_iter().collect();
        // 哈希表无序，按同步协议的编码顺序重新排序。
        page.entries
            .sort_unstable_by(|(left, _), (right, _)| compare_sync_chunk_ids(left, right));
        Ok(page)
    }

    /// List up to `max_count` records from one namespace in committed-key order.
    /// An empty `begin` starts the scan. Otherwise `begin` is an inclusive full ID
    /// with the given namespace prefix, as returned in the results. To read pages of
    /// N records below the result limit, request N + 1 and resume with the first unconsumed ID.
    /// A zero limit returns an empty page after validating the prefix and cursor. A request
    /// may ask for up to u32::MAX records, but a result over 2^22 distinct IDs fails.
    /// Use smaller pages for larger namespaces.
    ///
    /// Each call uses a fresh view. As in [`Self::query_all_chunks`], pending entries
    /// (including pending deletions and aborted writes) override committed records.
    /// Metadata retains the extent layout and capacity. Inline chunks keep their inline
    /// status but omit their contents; fragment checksums are omitted for all chunks.
    // 从不小于完整起始键的首项列出精简元数据，同键候选覆盖已提交项且只占一个名额。
    pub fn query_chunk_metadata_page(
        &self,
        prefix: &[u8],
        begin: &[u8],
        max_count: u32,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 区分调用方请求条数与引擎对实际不同 ID 数量的硬上限。
        self.query_chunk_metadata_page_with_limit(
            prefix,
            begin,
            max_count,
            MAX_CHUNK_METADATA_RESULTS,
        )
    }

    // 有界归并在写表与已提交迭代器，相同块只占一个结果名额。
    fn query_chunk_metadata_page_with_limit(
        &self,
        prefix: &[u8],
        begin: &[u8],
        max_count: u32,
        result_limit: u32,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 先验证命名空间长度，避免后续相对键切片越界。
        self.meta_store.check_prefix(prefix)?;
        // 空游标从命名空间开头扫描，非空游标直接作为完整起始键。
        let full_begin = if begin.is_empty() { prefix } else { begin };
        // 拒绝跨命名空间游标，取出的后缀用于和候选键比较。
        let begin_id = full_begin.strip_prefix(prefix).ok_or_else(|| {
            Error::InvalidArg("metadata page begin must include the namespace prefix".into())
        })?;
        // 零条请求仍需通过前缀与游标校验，随后直接返回空页。
        if max_count == 0 {
            return Ok(Vec::new());
        }
        // 保留原请求数量，以区分正常截页和实际结果超限。
        let requested = max_count as usize;
        // 在写候选和已输出行合计最多保留两种上限中的较小值。
        let capacity = max_count.min(result_limit) as usize;
        // 两种来源都可能触发超限，统一提示调用方缩小分页。
        let too_large = || {
            Error::InvalidArg(format!(
                "chunk metadata exceeds {result_limit} IDs; use pagination"
            ))
        };

        // 按编码后缀排序候选，便于从两端取最小项或淘汰最大项。
        let mut pending = BTreeMap::new();
        // 仅在捕获视图期间持有分片锁，返回迭代器后即可解除。
        let mut it = {
            // Capture both views under the shard lock so a concurrent commit cannot disappear.
            // 锁住在写表分片，阻止并发提交在数据库视图确定前移除候选。
            let writing = self.writing_list.entry(prefix.into());
            // 从完整起始键定位已提交记录，持锁期间只建立视图。
            let it = self
                .meta_store
                .chunk_meta_iterator(full_begin, u64::from(max_count))?;
            // 空命名空间无需收集候选，也不创建新的在写子表。
            if let dashmap::Entry::Occupied(list) = &writing {
                // 未排序的在写表必须完整遍历，靠后访问的键也可能排在页首。
                for (id, holder) in list.get() {
                    // 去掉共同前缀，与游标后缀按相同规则比较。
                    let suffix = &id[prefix.len()..];
                    // 跳过严格早于游标的候选，等于游标的仍需纳入。
                    if compare_sync_chunk_ids(suffix, begin_id).is_lt() {
                        continue;
                    }
                    // 若请求超过硬上限，已满后再遇到不同候选即足以判定超限。
                    if pending.len() == capacity && requested > capacity {
                        return Err(too_large());
                    }
                    // Keep the smallest eligible pending IDs for a bounded page.
                    // 对已剥离命名空间的后缀用零前缀长度编码，使其能与数据库键直接比较。
                    let key = MetaKey::encoded_chunk_id(suffix, 0).collect::<Bytes>();
                    // 正常限量页已满时，只保留排序最靠前的一组候选。
                    if pending.len() == capacity {
                        // 新键排在当前最大键之后或相等时，不会进入本页。
                        if key >= *pending.last_key_value().unwrap().0 {
                            continue;
                        }
                        // 更小的候选挤掉现有末项，保持暂存数量有界。
                        pending.pop_last();
                    }
                    // 保留完整原键与布局，候选副本省去内联内容和分片校验数组。
                    pending.insert(key, (id.clone(), holder.chunk.meta().for_metadata_page()));
                }
            }
            // 将已定位迭代器移出锁作用域，后面只读取捕获的候选副本。
            it
        };

        // Merge in scan order. pending and rows contain disjoint IDs and together
        // never exceed capacity. An overlapping pending record replaces the committed one.
        // 生成元数据键族和命名空间的公共前缀，用于识别扫描终点。
        let prefix_key = MetaKey::chunk_meta_key(prefix, self.prefix_len);
        // 输出按数据库键序累积，已输出的候选会从暂存表移走。
        let mut rows = Vec::new();
        // 逐次选择两个来源的最小键，达到请求条数或耗尽本命名空间时结束。
        while rows.len() < requested {
            // 无当前键可能是遍历结束或迭代失败，退出后统一检查状态。
            let Some(key) = it.key() else { break };
            // 一旦离开该元数据前缀就停止，不能把相邻命名空间并入本页。
            let Some(suffix) = key.strip_prefix(prefix_key.as_ref()) else {
                break;
            };
            // 有待输出候选时先比较其最小键与当前数据库后缀。
            if let Some((pending_key, _)) = pending.first_key_value() {
                // 两边均为编码后的字节串，比较结果与数据库扫描顺序一致。
                let order = pending_key.as_slice().cmp(suffix);
                // 候选排在前面或同键时，优先输出候选版本。
                if !order.is_gt() {
                    // 键相等才同时消费数据库记录，避免同一块占用两个名额。
                    if order.is_eq() {
                        // 跳过被覆盖的旧值，无需反序列化它的元数据。
                        it.next();
                    }
                    // 从暂存表移走最小候选并交给结果，合计占用不变。
                    rows.push(pending.pop_first().unwrap().1);
                    // 回到循环重新比较，候选更小时仍保留当前数据库键。
                    continue;
                }
            }
            // 当前已提交键是额外的不同 ID，加入前先检查合计容量。
            if rows.len() + pending.len() == capacity {
                // 调用方请求超过硬上限时不能假装正常截页，必须报告实际超限。
                if requested > capacity {
                    return Err(too_large());
                }
                // This committed key precedes the last pending ID in the bounded page.
                // 正常分页时当前键更靠前，应淘汰暂存候选中最大的键。
                pending.pop_last();
            }
            // 返回带命名空间的原始键，直接以末键续查时，仍存在的末项会再次入页。
            let id = MetaKey::parse_chunk_meta_key(key, self.prefix_len);
            // 在移动迭代器前借用当前元数据值。
            let value = it.value().unwrap();
            // 解码失败时附上记录类型和查询位置，整页按错误返回。
            let mut meta: ChunkMeta = derse::Deserialize::deserialize(value).map_err(|e| {
                Error::deserialize_err("ChunkMeta", "query_chunk_metadata_page", value, e)
            })?;
            // 清除内联载荷，空物理位置仍能表明这是内联块。
            meta.inline_data = None;
            // 省去分片校验数组，继续保留容量和多段布局。
            meta.fragment_checksums = Default::default();
            // 已提交记录缺少标签时根据整块校验值补齐。
            meta.set_default_etag_if_need();
            // 保存已解码结果后再推进迭代器，避免遗漏当前键。
            rows.push((id, meta));
            // 只在当前记录已输出或已被同键候选覆盖后才移动游标。
            it.next();
        }
        // 检查底层迭代错误，防止把读取失败当作正常页尾。
        it.status()?;
        // 已提交扫描结束后按序接上剩余候选，合计容量已在循环内限制。
        rows.extend(pending.into_values());
        // 使用相同迭代器视图读取独立的访问统计，避免跨快照拼接。
        self.meta_store.merge_access_timestamps(
            // 只给已提交行合并访问记录，候选保留自己的时间和计数。
            rows.iter_mut().filter(|(_, meta)| !meta.uncommitted),
            &mut it,
        )?;
        Ok(rows)
    }

    // returns an unordered list of chunks (including chunks being written).
    // 已提交记录按前缀扫描，在写表只查与参数完全相等的命名空间键。
    pub fn query_all_chunks(&self, prefix: &[u8]) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 在同一分片守卫作用域中取得在写副本和数据库迭代器。
        let (mut writing_list, mut it) = match self.writing_list.entry(prefix.into()) {
            // 命名空间存在时先复制持有者的元数据，避免在前缀扫描期间一直持锁。
            dashmap::Entry::Occupied(occupied_entry) => {
                let mut map = FastHashMap::new();
                // 每个完整块键只保留当前持有者对应的一份元数据。
                for (chunk_id, holder) in occupied_entry.get() {
                    // 保留完整元数据，包括分页接口会省去的内容。
                    map.insert(chunk_id.clone(), holder.chunk.meta().clone());
                }
                // 在释放分片守卫之前建立数据库视图，衔接并发提交的两种表示。
                (map, self.meta_store.iterator())
            }
            // 空槽使用空候选表，仍取得同一时段的已提交视图。
            dashmap::Entry::Vacant(_) => (Default::default(), self.meta_store.iterator()),
        };

        // 在锁外按前缀读取全部已提交记录，不应用精简分页的数量上限。
        let mut chunks =
            self.meta_store
                .query_chunks_by_prefix_from_iterator(&mut it, prefix, u64::MAX)?;
        // 逐条查找同键候选，同时从临时表消耗已匹配的项。
        for (chunk_id, meta) in &mut chunks {
            // 先为已提交版本补默认标签，随后命中的候选会整体覆盖它。
            meta.set_default_etag_if_need();
            // 命中在写版本时以其元数据为准，移出临时表可避免重复追加。
            if let Some(writing) = writing_list.remove(chunk_id) {
                *meta = writing;
            }
        }
        // 剩余项只有候选版本，按哈希表迭代顺序追加。
        chunks.extend(writing_list);
        Ok(chunks)
    }

    /// Query chunks by timestamp range.
    ///
    /// **Note:** The returned `access_timestamp` values come only from the
    /// serialized `ChunkMeta` in the timestamp index.  Updates written to the
    /// separate ACCESS_TIMESTAMP_KEY_PREFIX (via `batch_get`) are **not**
    /// merged here.  See `MetaStore::query_chunks_by_timestamp` for details.
    // 按时间索引查询磁盘块，不额外合并批读写入的独立访问统计。
    pub fn query_chunks_by_timestamp(
        &self,
        prefix: &[u8],
        begin: u64,
        end: u64,
        last_chunk_id: Option<&[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 按内容更新时间的微秒区间 [begin, end) 扫描，续页传入上页末项的时间和完整块键以跳过它。
        let mut chunks = self.meta_store.query_chunks_by_timestamp(
            prefix,
            begin,
            end,
            last_chunk_id,
            max_count,
        )?;
        // 按时间索引返回顺序逐项检查标签，不读取在写表。
        for (_, meta) in &mut chunks {
            // 对旧索引值补默认标签，访问时间仍来自索引内序列化的副本。
            meta.set_default_etag_if_need();
        }
        Ok(chunks)
    }

    // 收集前缀内可删除的中止写入，同时检查是否还有活跃持有者。
    fn collect_aborted_chunk_ids(&self, prefix: &[u8], max_count: u64) -> Result<BTreeSet<Bytes>> {
        // 有序集合按原始完整键去重，最多保存删除预算允许的候选数。
        let mut ids = BTreeSet::new();
        // 同一个访问闭包跨命名空间累计候选，共用全局数量上限。
        let mut visit = |map: &FastHashMap<Bytes, WritingHolder>| -> Result<()> {
            // 逐项检查，即使候选已满也不能漏掉后面的活跃写入。
            for (chunk_id, holder) in map.iter() {
                // 前缀可能长于命名空间，只处理完整块键也匹配的记录。
                if !chunk_id.starts_with(prefix) {
                    continue;
                }
                // 匹配项仍有活跃写入时拒绝批删，避免清掉正在等待提交的日志。
                if !holder.abort {
                    return Err(Error::InvalidArg(format!(
                        "chunk {} is in writing",
                        hex::encode_upper(chunk_id),
                    )));
                }
                // Each committed deletion consumes one slot and displaces at most
                // one candidate. The smallest max_count pending IDs always suffice.
                // 已达预算时只需留下排序最小的一组中止键。
                if ids.len() as u64 == max_count {
                    // 空集合没有可替换项，或新键不小于当前最大键时直接跳过。
                    if ids.last().is_none_or(|last| chunk_id >= last) {
                        continue;
                    }
                    // 移除最大候选，为更小的键让出名额。
                    ids.pop_last();
                }
                // 复制键后集合独立于分片读守卫，后续可在锁外处理。
                ids.insert(chunk_id.clone());
            }
            Ok(())
        };

        // 前缀足以确定命名空间时，只需查询一个在写子表。
        if prefix.len() >= self.prefix_len {
            // 只有命中该命名空间才扫描，缺失表示没有候选。
            if let Some(map) = self.writing_list.get(&prefix[..self.prefix_len]) {
                // 在读守卫有效时完成检查，遇到活跃写立即返回错误。
                visit(&map)?;
            }
        } else {
            // 短前缀可能覆盖多个命名空间，逐个检查外层表项。
            for entry in self.writing_list.iter() {
                // 仅进入命名空间键也匹配此前缀的子表。
                if entry.key().starts_with(prefix) {
                    // 把当前子表的中止项合入同一集合，跨表仍保持数量有界。
                    visit(entry.value())?;
                }
            }
        }
        Ok(ids)
    }

    /// Release holders only after their WAL deletions have been synced.
    // 待提交日志同步删除后，按命名空间从内存移除已中止的持有者。
    fn prune_aborted_uncommitted(&self, chunk_ids: &[Bytes]) {
        // 暂存移出的持有者，延迟到分片解锁后才释放其物理引用。
        let mut removed = Vec::new();
        // 把相邻且命名空间相同的键分组，每组只取一次分片写守卫。
        for group in chunk_ids.chunk_by(|a, b| a[..self.prefix_len] == b[..self.prefix_len]) {
            // 分组保证非空，首键的前缀即可定位整组。
            let ns = &group[0][..self.prefix_len];
            // 当前命名空间已经消失时无需清理，继续下一组。
            let Some(mut map) = self.writing_list.get_mut(ns) else {
                continue;
            };
            // 在写守卫内逐键复查持有者状态，避免移除尚活跃的记录。
            for id in group {
                // 仅清除仍存在且已中止的条目，缺失或活跃时保留现状。
                if map.get(id).is_some_and(|holder| holder.abort) {
                    // 将移出的持有者转入临时容器，避免在锁内析构块。
                    removed.extend(map.remove(id));
                }
            }
            // 在锁内记录是否可能需要连同命名空间一起清理。
            let empty = map.is_empty();
            // 先释放分片写守卫，再回收块引用或重新进入同一张表。
            drop(map);
            // Releasing the last reference may free extents. Do this outside the shard lock.
            // 清空临时容器，最后一份引用消失时分配器才可能回收位置。
            removed.clear();
            // 仅对先前已空的子表尝试移除，减少再次获取分片锁的次数。
            if empty {
                // 重新加锁后复查仍为空，避免删掉间隙中新插入的持有者。
                self.writing_list.remove_if(ns, |_, map| map.is_empty());
            }
        }
    }

    /// Remove up to `max_count` matching chunks and return the number of IDs selected for deletion.
    ///
    /// Callers must keep writes and recovery for the target prefix stopped throughout
    /// the call. The active-write check only sees writes persisted via `persist_chunks`.
    // 在调用方暂停目标前缀写入和恢复期间，优先删除已提交块，再清理剩余中止日志。
    pub fn batch_remove(&self, prefix: impl AsRef<[u8]>, max_count: u64) -> Result<u64> {
        // 每批最多选取 4096 个键，限制同时持锁数量和数据库写批规模。
        const BATCH_SIZE: u64 = 4096;
        // 零预算不扫描也不检查活跃写入，直接返回零。
        if max_count == 0 {
            return Ok(0);
        }
        // 后续扫描和候选过滤共用调用方传入的原始前缀。
        let prefix = prefix.as_ref();
        // 首次删除前检查活跃持有者，尚未登记的写仍需由上层阻止。
        let mut pending = self.collect_aborted_chunk_ids(prefix, max_count)?;
        // 已提交块及其同键中止日志合计只占一个名额，只有日志的键另用剩余额度。
        let mut count = 0;
        // 初始游标为空，由元数据层从目标前缀起点定位。
        let mut start = Vec::new();
        // 只要还有预算就分批扫描已提交记录，先前成功的批次不会因后续错误回滚。
        while count < max_count {
            // 同时受剩余删除额度和单批上限约束。
            let limit = (max_count - count).min(BATCH_SIZE);
            // Drop the iterator before deleting so it does not pin SSTs across batches.
            // 把迭代器限制在取键阶段，避免删除时仍占着旧数据库文件。
            let mut chunk_ids = {
                // 每批重新创建迭代器，无需跨批保留快照。
                let mut it = self.meta_store.iterator_with_max_count(limit);
                // 只查询前缀和游标范围内的块 ID，完整布局稍后在条目锁内获取。
                self.meta_store
                    .query_chunk_ids_by_prefix_from_iterator(&mut it, prefix, &start, limit)?
            };
            // 本批没有已提交键时停止扫描，剩余预算可用于仅有日志的键。
            let Some(last_id) = chunk_ids.last() else {
                break;
            };
            // 保存本批键数，后续删除会把原数组改为锁顺序。
            let batch_count = chunk_ids.len() as u64;
            // Capture the last key in database order before sorting IDs for locks.
            // 排序前用数据库顺序的最后一个 ID 还原实际编码键。
            let last_key = MetaKey::chunk_meta_key(last_id, self.prefix_len);
            // 复用游标缓冲区，用本批末键替换上一批起点。
            start.clear();
            start.extend_from_slice(last_key.as_ref());
            // The smallest key strictly greater than the last key is its 0x00 extension.
            // 在末键追加零字节得到严格后继，下一批不会重复消费末键。
            start.push(0);
            // 同步删除本批元数据及同键日志，失败时不执行本批持有者回收。
            self.remove_chunk_batch(&mut chunk_ids)?;
            // 有中止候选时，还要排除与本批已提交键重叠的记录。
            if !pending.is_empty() {
                // A committed ID may have a pending overwrite outside the bounded set.
                // 检查本批所有键，覆盖未进入有界候选集合的同键中止写。
                self.prune_aborted_uncommitted(&chunk_ids);
                // 逐键从候选集中去掉已随提交版本删除的日志。
                for id in &chunk_ids {
                    // 移除重复项，使后面的纯日志删除不会再次占用预算。
                    pending.remove(id);
                }
            }
            // 只在本批成功后按选中的已提交键数计入进度。
            count += batch_count;
            // 返回数少于本批限额表明前缀已扫完，无需再开迭代器。
            if batch_count < limit {
                break;
            }
        }
        // The committed scan is exhausted if budget remains. These IDs only have
        // WAL records, so no metadata lookup or cache entry lock is needed.
        // 将剩余有序集合转为消耗型迭代器，每个中止键最多处理一次。
        let mut pending = pending.into_iter();
        // 同时还有预算和候选时才继续，此时剩余键只需删除日志。
        while count < max_count && pending.len() != 0 {
            // 纯日志批次也受单批上限和总预算约束。
            let limit = (max_count - count).min(BATCH_SIZE) as usize;
            // 消费本轮键并保留列表，写库成功后要按同一列表释放引用。
            let ids: Vec<_> = pending.by_ref().take(limit).collect();
            // 纯日志删除没有空间统计变更，可以直接使用数据库写批。
            let mut batch = RocksDB::new_write_batch();
            // 逐键加入待提交记录删除操作，无需装载已提交缓存。
            for id in &ids {
                // 只构造删除操作，整批同步成功之前候选仍由在写表持有。
                self.meta_store.remove_writing_chunk_mut(id, &mut batch);
            }
            // 同步写入失败时保留本批在写表引用，之前完成的批次仍有效。
            self.meta_store.write(batch, true)?;
            // 日志删除成功才移除中止持有者，避免重启时日志指向已复用位置。
            self.prune_aborted_uncommitted(&ids);
            // 累计本批实际取到的键数，末批可能少于限额。
            count += ids.len() as u64;
        }
        // 返回两类删除合计选中的不同块 ID 数。
        Ok(count)
    }

    // 锁住本批已提交条目，同步删除数据库记录后再释放物理占用与缓存。
    fn remove_chunk_batch(&self, chunk_ids: &mut [Bytes]) -> Result<()> {
        // 按原始完整键排序，与批读和批提交采用同样的多键加锁顺序。
        chunk_ids.sort(); // acquire locks in sequence to avoid deadlocks.

        // 汇总本批索引删除和位置释放产生的空间计数变化。
        let mut meta_batch = MetaBatch::new();
        // 保存每个条目守卫，写库成功前不能让同键提交插入。
        let mut entries = Vec::with_capacity(chunk_ids.len());
        // 按排序后的键依次加锁并构造删除操作。
        for chunk_id in chunk_ids.iter() {
            // 在同一条目锁内查找旧布局并保留到删除结果确定。
            let mut entry = self.meta_cache.entry_by_ref(chunk_id);
            // 当前版本可能与取键时不同，必须基于锁内取得的元数据清理。
            match Self::get_with_entry(chunk_id, &mut entry, &self.meta_store, &self.allocators)? {
                // 存在已提交版本时同时撤销所有位置以及相关元数据索引。
                Some(chunk) => {
                    // 只向批次添加操作，任一准备错误都会放弃尚未写出的整批。
                    self.meta_store
                        .remove_mut(chunk_id, chunk.meta(), &mut meta_batch)?;
                }
                // 已提交版本已不存在时仍须清除可能残留的待提交日志。
                None => {
                    // The committed version is already gone. Still retire any pending WAL.
                    // 只删日志键，避免对已消失的位置再次扣减空间。
                    self.meta_store
                        .remove_writing_chunk_mut(chunk_id, meta_batch.as_write_batch_mut());
                }
            }
            // 将锁交给守卫列表，后续失败返回也会统一释放。
            entries.push(entry);
        }

        // 准备时可能已把旧块载入缓存，写库失败则保留旧映射和占用，不执行下面的删除。
        self.meta_store.write(meta_batch.finish(), true)?;

        // 逐一取出已锁定条目，每轮结束后释放当前键的锁。
        for mut entry in entries {
            // 仅有旧块的条目才需通知分配器撤销位置。
            if let Some(old_chunk) = entry.get() {
                // 用旧布局和空新布局发布删除，读者持有的引用继续保护数据。
                self.publish_positions(
                    Some(old_chunk.meta()),
                    None,
                    // 从实际锁定的键计算所有者，确保释放针对当前块。
                    ChunkOwner::from_chunk_id(entry.key()),
                );
            }
            // 移除缓存映射，后续读请求须重新查询已删除的元数据。
            entry.remove();
        }
        Ok(())
    }

    /// Ensure all metadata migrations, including the fixed V6 key encoding, are complete.
    // 复用元数据层的幂等升级流程，确认固定键编码等迁移已完成。
    pub fn upgrade_version(&self) -> Result<()> {
        self.meta_store.upgrade_version()
    }

    /// Start the background worker for generating fragment checksums.
    /// This function is reentrant - calling it multiple times is safe.
    // 启动一次分片校验和回填，任务已经运行时不重复创建线程。
    pub fn start_backfill_worker(&self) {
        // 启动与停止共用句柄锁，把运行检查和句柄替换放在同一临界区。
        let mut worker_guard = self.backfill_worker.lock().unwrap();
        // 仍在运行时保留原任务及进度，直接返回。
        if !worker_guard.stopped() {
            // Worker is already running.
            return;
        }

        // 让回填任务持有共享资源，后台扫描可复用前台的缓存和位置管理。
        let backfill_worker = BackfillWorker {
            // 元数据库提供扫描视图，条目缓存用于核对回填目标是否已变化。
            meta_store: self.meta_store.clone(),
            // 共享前台条目锁，避免用扫描时取得的旧结果覆盖新的块版本。
            meta_cache: self.meta_cache.clone(),
            // 分配器负责引用磁盘块，共享进度对象供状态查询读取。
            allocators: self.allocators.clone(),
            // 任务在该对象中记录已处理数、跳过数及可能的失败信息。
            backfill_state: self.backfill_state.clone(),
        };
        // 持锁安装新线程句柄，停机路径据此请求停止并等待。
        *worker_guard = WorkerBuilder::default()
            .name("BackfillWorker".into())
            // 回填出错后保存错误并结束线程，不自动重试，下一次启动的任务会清空旧错误。
            .spawn(move |stopping| backfill_worker.backfill_worker_task(stopping));
        tracing::info!("started backfill worker for fragment checksums");
    }

    /// Stop the background worker for generating fragment checksums.
    /// This function is reentrant - calling it multiple times is safe.
    // 请求结束回填并等待线程退出，重复调用时不会再次等待已取走的句柄。
    pub fn stop_backfill_worker(&self) {
        // 等待期间持有句柄锁，其他启动者必须等旧任务结束才可替换。
        let mut worker_guard = self.backfill_worker.lock().unwrap();
        // 设置停止标志并唤醒等待线程，取走存在的线程句柄完成等待。
        worker_guard.stop_and_join();
        tracing::info!("stopped backfill worker for fragment checksums");
    }

    /// Query the current status of the backfill operation.
    // 组合线程运行标志、回填计数和最近错误，供外部查询进度。
    pub fn query_backfill_status(&self) -> BackfillStatus {
        // 仅在读取线程运行状态时持有句柄锁，读取进度前释放。
        let is_running = {
            // 与启停互斥，避免读取正在被替换的句柄。
            let worker_guard = self.backfill_worker.lock().unwrap();
            // 取反得到运行标志，线程自然完成后也会显示为停止。
            !worker_guard.stopped()
        };
        // 进度单独采样，运行标志与各计数并非同一瞬间的原子快照。
        self.backfill_state.status(is_running)
    }

    /// Sync all filesystem metadata and clear dirty chunk entries.
    ///
    /// Switch dirty epochs before `syncfs`, then clear only older epochs.
    /// Foreground writes and other cleanups can continue without a write lock.
    /// The caller guarantees startup recovery completes before cleanup begins.
    ///
    /// Returns distinct chunk IDs whose old markers were visited. They may
    /// still have newer dirty markers; concurrent cleanup counts can overlap.
    // 切换脏标记代次并同步块文件系统，只清理同步覆盖的旧代标记。
    pub fn sync_and_clear_dirty_chunks(&self) -> Result<u64> {
        // 元数据层先推进代次，文件系统同步失败时保留标记但不回退代次。
        let count = self
            .meta_store
            // 同步成功后每满 4096 条标记就写一次删除批次，末批请求同步，后续失败不撤销已写批次。
            .sync_and_clear_dirty_chunks(|| self.allocators.syncfs())?;
        tracing::info!("synced and cleared {} dirty chunks", count);
        // 按块 ID 去重计数，新代标记和扫描视图建立后才写入的旧代标记留待后续清理。
        Ok(count)
    }

    /// Check dirty chunks on engine load and verify data integrity.
    /// Verify and clear all dirty chunks during engine startup.
    ///
    /// # Arguments
    /// * `force_verify` - If true, always read and verify checksum even without unwritten extents
    ///
    /// For each dirty chunk (extent metadata may not be persisted):
    /// 1. Check both committed and pending versions using FIEMAP
    /// 2. If unwritten extents, read raw data from block device
    /// 3. If no unwritten extents, read data from file normally (or skip if !force_verify)
    /// 4. Verify data using CRC32C checksum
    /// 5. Clear dirty flag for successfully verified chunks
    ///
    /// Returns Ok(()) if all dirty chunks were verified successfully and their dirty flags cleared.
    /// Returns Err if any dirty chunk fails verification (read error or checksum mismatch).
    /// Call during startup, before allowing foreground operations or background
    /// maintenance. Repeated checks also require exclusive access from callers.
    // 在启动独占阶段检查脏块的已提交和候选数据，全部通过后才同步清理。
    pub fn check_dirty_chunks_on_load(&self, force_verify: bool) -> Result<()> {
        // 合并旧格式与各代脏标记，按完整块键去重后再检查。
        let chunk_ids = self.meta_store.query_dirty_chunks()?;
        // 保存待检查的不同键数，后面遍历将消耗集合。
        let count = chunk_ids.len();
        // 逐个检查同键的两种版本，任一错误会阻止本轮最终清理。
        for chunk_id in chunk_ids {
            // 先取得已提交强引用，缺块仍需继续查找可能存在的候选。
            let committed = self.get(&chunk_id)?;
            // The dirty key covers data persisted before commit as well. Pin
            // that version and release the writing-list lock before doing I/O.
            // 锁内克隆候选块以保留其位置，表达式结束释放分片守卫再执行磁盘读取。
            let pending = self
                .writing_list
                .get(&chunk_id[..self.prefix_len])
                // 只要同键持有者存在便检查其块，中止状态也不能排除未同步数据。
                .and_then(|list| list.get(&chunk_id).map(|holder| holder.chunk.clone()));

            // Even if both versions share a position, their logical lengths and
            // checksums may differ after an in-place append or truncate. Restoring
            // the first version can mark their shared extent as written, so the
            // second version must not skip its checksum based on that new state.
            // 两个版本可能共享物理位置却具有不同长度和校验值。
            let shared_position =
                committed
                    .as_deref()
                    // 两个版本同时存在时才可能共享，否则无须额外强制校验。
                    .zip(pending.as_ref())
                    .is_some_and(|(old, new)| {
                        // 逐个检查已提交位置，只要候选也引用其中一处就判为共享。
                        old.meta()
                            .positions()
                            // 找到任意一个共同位置即可停止搜索，无需两个布局完全相同。
                            .any(|pos| new.meta().contains_position(pos))
                    });
            // 先检查已提交版本，再检查候选，缺失的版本由迭代器跳过。
            for chunk in committed.as_deref().into_iter().chain(pending.as_ref()) {
                // 内联和零长度块没有需要通过块文件恢复的有效数据。
                if !chunk.is_inline() && chunk.meta().len != 0 {
                    // 显式强制或两版共享位置时逐版验算，否则仅在探测到未写入区段时验算。
                    chunk.verify_data(&chunk_id, force_verify || shared_position)?;
                }
            }
        }

        // 全部检查成功后同步可能重写的数据，再清除同步覆盖的脏标记。
        self.sync_and_clear_dirty_chunks()?;

        tracing::info!("dirty chunk check complete: {} chunks verified", count);

        Ok(())
    }

    /// Count the number of dirty chunks.
    // 按不同块 ID 统计脏块，同一块跨代出现多次也只计一次。
    pub fn count_dirty_chunks(&self) -> Result<u64> {
        self.meta_store.count_dirty_chunks()
    }
}

// 每个引擎副本析构时都会请求停止共享任务，不能假定只在最后一个副本上触发。
impl Drop for Engine {
    // 在自动释放引擎字段前执行后台线程收尾。
    fn drop(&mut self) {
        // 复用显式停机顺序，等待回填、预分配和后台写线程结束。
        self.stop_and_join();
    }
}

// 为包含共享锁和后台资源的引擎提供简短调试表示。
impl std::fmt::Debug for Engine {
    // 格式化时只输出结构名，无需遍历缓存或获取任务锁。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine").finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn test_discard_uncommitted_write_failure_keeps_pending_reserved() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();
        let id = b"pchunk";
        let data = vec![7; 8192];
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            without_checksum: true,
            use_normal_fd: true,
            ..Default::default()
        };
        let pending = engine.update_chunk(id, &mut req).unwrap();
        let meta = pending.meta().clone();
        engine
            .persist_chunks(&[&pending], true, &mut Default::default())
            .unwrap();
        // A rejected foreground operation consumes its handle even if deleting
        // the WAL fails. Its pending data must still be recoverable on reopen.
        let error = Error::RocksDBError("injected discard write failure".into());
        let used = engine.used_size();
        let result = engine.discard_chunks_with(vec![pending], |batch| {
            assert_eq!(batch.len(), 1);
            Err(error.clone())
        });
        assert_eq!(result, Err(error.clone()));
        let after = engine.used_size();
        assert_eq!(
            after.allocated_size - after.reserved_size,
            used.allocated_size - used.reserved_size
        );
        assert_eq!(after.position_count, used.position_count);
        assert_eq!(
            engine.query_uncommitted_chunks(b"p").unwrap(),
            vec![(Bytes::from(id.as_slice()), meta.clone())]
        );
        drop(engine);

        config.create = false;
        let engine = Engine::open(&config).unwrap();
        let used = engine.used_size();
        let key = MetaKey::writing_chunk_key(id);
        let read_wal = || {
            let mut it = engine.meta_store.iterator();
            it.seek(&key).unwrap();
            (it.key() == Some(key.as_ref())).then(|| it.value().unwrap().to_vec())
        };
        let wal = read_wal().unwrap();
        let result = engine.discard_uncommitted_chunks_with(b"p", |batch| {
            assert_eq!(batch.len(), 1);
            Err(error.clone())
        });
        assert_eq!(result, Err(error));
        assert_eq!(engine.used_size(), used);
        assert_eq!(read_wal().unwrap(), wal);
        assert_eq!(
            engine.query_uncommitted_chunks(b"p").unwrap(),
            vec![(Bytes::from(id.as_slice()), meta.clone())]
        );
        let probe = engine.update_chunk(b"pprobe", &mut req).unwrap();
        assert_ne!(probe.meta().pos, meta.pos);
        drop(probe);

        assert_eq!(engine.discard_uncommitted_chunks(b"p").unwrap(), 1);
        assert_eq!(read_wal(), None);
        assert!(!engine.writing_list.contains_key(b"p".as_slice()));
        let used = engine.used_size();
        assert_eq!(used.allocated_size, used.reserved_size);
    }

    #[test]
    fn test_update_latencies_inline_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();

        let mut invalid_req = UpdateReq::default();
        assert!(matches!(
            engine.update_chunk(b"", &mut invalid_req),
            Err(Error::InvalidArg(_))
        ));
        assert_eq!(invalid_req.meta_lock_times, 0);
        assert_eq!(invalid_req.meta_lookup_times, 0);
        assert_eq!(invalid_req.allocate_times, 0);
        assert_eq!(invalid_req.pread_times, 0);
        assert_eq!(invalid_req.pwrite_times, 0);

        let chunk_id = b"inline".as_slice();
        let data = b"hello";
        let mut req = UpdateReq {
            inline_chunk: true,
            without_checksum: true,
            data: data.as_ptr() as _,
            length: data.len() as _,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.meta_lock_times, 1);
        assert_eq!(req.meta_lookup_times, 1);
        assert_eq!(req.allocate_times, 0);
        assert_eq!(req.pread_times, 0);
        assert_eq!(req.pwrite_times, 0);

        // Metadata is timed both with a cached entry and after loading it from RocksDB.
        for evict in [false, true] {
            assert!(engine.meta_cache.get(chunk_id).is_some());
            if evict {
                assert!(engine.meta_cache.remove(chunk_id).is_some());
            }
            let mut req = UpdateReq {
                is_remove: true,
                ..Default::default()
            };
            let writing = engine.update_chunk(chunk_id, &mut req).unwrap();
            assert_eq!(writing.meta().len, data.len() as u32);
            assert_eq!(req.meta_lock_times, 1);
            assert_eq!(req.meta_lookup_times, 1);
            assert_eq!(req.allocate_times, 0);
            assert_eq!(req.pread_times, 0);
            assert_eq!(req.pwrite_times, 0);
        }
    }

    #[test]
    fn test_update_latencies_data_paths() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        })
        .unwrap();
        let chunk_id = b"chunk";
        let data = b"abc";
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            checksum: crc32c::crc32c(data),
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.allocate_times, 1);
        assert_eq!(req.pread_times, 0);
        assert_eq!(req.pwrite_times, 1);

        let data = b"def";
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            offset: 3,
            checksum: crc32c::crc32c(data),
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.allocate_times, 0);
        assert_eq!(req.pread_times, 1);
        assert_eq!(req.pwrite_times, 1);

        let mut req = UpdateReq {
            is_truncate: true,
            offset: 4,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.allocate_times, 1);
        assert_eq!(req.pread_times, 1);
        assert_eq!(req.pwrite_times, 1);
        assert_eq!(req.copy_on_write_times, 1);
        assert_eq!(req.safe_write_truncate_shorten, 0);

        let data = b"X";
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            offset: 1,
            checksum: crc32c::crc32c(data),
            ..Default::default()
        };
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.allocate_times, 1);
        assert_eq!(req.pread_times, 1);
        assert_eq!(req.pwrite_times, 1);
        let mut actual = [0; 4];
        chunk.pread(&mut actual, 0, false).unwrap();
        assert_eq!(&actual, b"aXcd");

        // A full slot has no tail write, even though write_new_chunk is used.
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        data.fill(7);
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            checksum: crc32c::crc32c(&data),
            ..Default::default()
        };
        engine.update(b"full_slot", &mut req).unwrap();
        assert_eq!(req.pwrite_times, 1);
    }

    #[test]
    fn test_chunk_metadata_pages_match_full_dump() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let request = |chain_ver| UpdateReq {
            inline_chunk: true,
            data: b"dump".as_ptr() as _,
            length: 4,
            without_checksum: true,
            chain_ver,
            ..Default::default()
        };
        for id in [
            b"p".as_slice(),
            b"p\x80",
            b"p\xff\0",
            b"pa",
            b"pa\0",
            b"qother",
        ] {
            engine.update(id, &mut request(1)).unwrap();
        }
        // Exercise both an updated committed ID and writes with no committed counterpart.
        for id in [b"p\x80".as_slice(), b"p\x80\0", b"p\xff", b"pz", b"pa\xff"] {
            let write = engine.update_chunk(id, &mut request(2)).unwrap();
            engine
                .persist_chunks(&[&write], false, &mut Default::default())
                .unwrap();
        }
        let mut batch = RocksDB::new_write_batch();
        let access = AccessTimestamp::from(u64::MAX);
        engine.meta_store.update_access_timestamp_mut(
            b"pa",
            Default::default(),
            access,
            31,
            &mut batch,
        );
        engine.meta_store.write(batch, false).unwrap();

        let mut expected = engine.query_all_chunks(b"p").unwrap();
        expected.sort_by(|a, b| compare_sync_chunk_ids(&a.0[1..], &b.0[1..]));
        assert_eq!(expected.len(), 9);
        assert_eq!(expected[0].0.as_slice(), b"p");
        assert_eq!(
            expected.iter().filter(|(_, meta)| meta.uncommitted).count(),
            5
        );
        let (_, accessed) = expected
            .iter()
            .find(|(id, _)| id.as_slice() == b"pa")
            .unwrap();
        assert_eq!(
            (accessed.access_timestamp, accessed.access_count),
            (access, 31)
        );
        for (_, meta) in &mut expected {
            assert!(meta.inline_data.take().is_some());
            meta.fragment_checksums = Default::default();
        }

        assert_eq!(
            engine.query_chunk_metadata_page(b"p", b"", 3).unwrap(),
            expected[..3]
        );
        for (index, (id, _)) in expected.iter().enumerate() {
            let page = engine.query_chunk_metadata_page(b"p", id, 3).unwrap();
            assert_eq!(page, expected[index..(index + 3).min(expected.len())]);
        }
        // Seek a missing cursor, as can happen after deletion between pages.
        assert_eq!(
            engine.query_chunk_metadata_page(b"p", b"p\x81", 1).unwrap()[0]
                .0
                .as_slice(),
            b"p\xff"
        );
        assert!(engine
            .query_chunk_metadata_page(b"p", b"pa", 0)
            .unwrap()
            .is_empty());
        for count in [0, 1] {
            assert!(matches!(
                engine.query_chunk_metadata_page(b"wrong prefix", b"", count),
                Err(Error::InvalidArg(_))
            ));
            assert!(matches!(
                engine.query_chunk_metadata_page(b"p", b"qother", count),
                Err(Error::InvalidArg(_))
            ));
        }
        assert!(engine
            .query_chunk_metadata_page(b"x", b"", 1)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn test_chunk_metadata_page_result_limit_counts_distinct_ids() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let request = || UpdateReq {
            inline_chunk: true,
            without_checksum: true,
            data: b"a".as_ptr() as _,
            length: 1,
            ..Default::default()
        };
        let write_pending = |id: &[u8]| {
            let writing = engine.update_chunk(id, &mut request()).unwrap();
            engine
                .persist_chunks(&[&writing], false, &mut Default::default())
                .unwrap();
        };
        for id in [b"p\x80a", b"p\x80b", b"q\x80a"] {
            engine.update(id, &mut request()).unwrap();
        }

        let read = |prefix: &[u8], begin: &[u8], count| {
            engine.query_chunk_metadata_page_with_limit(prefix, begin, count, 2)
        };
        let too_large = |result| {
            assert!(matches!(result, Err(Error::InvalidArg(msg))
            if msg.contains("2 IDs") && msg.contains("pagination")))
        };

        // The pending version of a committed ID occupies only one slot.
        write_pending(b"p\x80a");
        let exact = read(b"p", b"", u32::MAX).unwrap();
        assert_eq!(exact.len(), 2);
        assert!(exact[0].1.uncommitted);
        write_pending(b"p\x80c");
        too_large(read(b"p", b"", u32::MAX));
        let page = read(b"p", b"", 2).unwrap();
        assert_eq!(page, exact);
        assert_eq!(read(b"p", b"p\x80c", 2).unwrap().len(), 1);

        // The first excess committed ID is rejected without decoding its corrupt value.
        let mut batch = RocksDB::new_write_batch();
        batch.put(MetaKey::chunk_meta_key(b"p\x80d", 1), [0xff]);
        engine.meta_store.write(batch, false).unwrap();
        too_large(read(b"p", b"p\x80b", u32::MAX));
        assert!(matches!(
            read(b"p", b"p\x80d", u32::MAX),
            Err(Error::SerializationError(_))
        ));

        // All three records in this namespace are pending. Smaller pages still work.
        for id in [b"w\x80a", b"w\x80b", b"w\x80c"] {
            write_pending(id);
        }
        too_large(read(b"w", b"", u32::MAX));
        assert_eq!(read(b"w", b"", 2).unwrap().len(), 2);
    }

    #[test]
    fn test_sync_chunk_page_commit_during_capture() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let id = b"pchunk";
        let data = b"sync metadata";
        let writing = engine
            .update_chunk(
                id,
                &mut UpdateReq {
                    inline_chunk: true,
                    length: data.len() as _,
                    data: data.as_ptr() as _,
                    without_checksum: true,
                    chain_ver: 7,
                    ..Default::default()
                },
            )
            .unwrap();
        engine
            .persist_chunks(&[&writing], false, &mut Default::default())
            .unwrap();
        let expected = SyncChunkMeta::from(writing.meta());
        assert!(expected.uncommitted);

        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let (published_tx, published_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let engine_ref = &engine;
            let commit = scope.spawn(move || {
                start_rx.recv().unwrap();
                // Use the actual batch-commit stages to stop precisely after
                // RocksDB publication and before writing-list removal.
                let mut chunks = vec![writing];
                let ids = chunks.iter().map(|chunk| chunk.chunk_id.clone()).collect();
                let mut batch = MetaBatch::new();
                let entries = engine_ref
                    .commit_chunks_prepare(&mut chunks, &ids, &mut batch)
                    .unwrap();
                engine_ref.meta_store.write(batch.finish(), false).unwrap();
                published_tx.send(()).unwrap();
                engine_ref.commit_chunks_finish(chunks, entries).unwrap();
            });

            let (captured, mut it) = engine
                .capture_sync_chunk_page(
                    b"p",
                    &SyncChunkBoundary::Start,
                    &SyncChunkBoundary::End,
                    1,
                    || {
                        start_tx.send(()).unwrap();
                        published_rx.recv().unwrap();
                        // Publication is allowed, but removal cannot pass the
                        // guard that protected writing capture and iterator seek.
                        assert!(matches!(
                            engine.writing_list.try_get(b"p".as_slice()),
                            dashmap::try_result::TryResult::Locked
                        ));
                    },
                )
                .unwrap();
            commit.join().unwrap();
            assert!(engine.writing_list.get(b"p".as_slice()).unwrap().is_empty());
            assert!(
                !engine
                    .meta_store
                    .get_chunk_meta(id)
                    .unwrap()
                    .unwrap()
                    .uncommitted
            );

            // The iterator really was established before publication: its old
            // committed view is empty even though live writing is now empty too.
            let committed = engine
                .meta_store
                .query_sync_chunk_page_from_iterator(
                    &mut it,
                    b"p",
                    &SyncChunkBoundary::Start,
                    &SyncChunkBoundary::End,
                    1,
                )
                .unwrap();
            assert!(committed.entries.is_empty());
            let page = engine
                .finish_sync_chunk_page(
                    &mut it,
                    captured,
                    b"p",
                    &SyncChunkBoundary::Start,
                    &SyncChunkBoundary::End,
                    1,
                )
                .unwrap();
            assert_eq!(page.entries, vec![(b"chunk".as_slice().into(), expected)]);
            assert_eq!(page.covered_end, SyncChunkBoundary::End);
            assert!(page.reached_upper_bound);
        });

        // A later call has a fresh view and sees the completed commit.
        let page = engine
            .query_sync_chunk_page(b"p", &SyncChunkBoundary::Start, &SyncChunkBoundary::End, 1)
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        assert!(!page.entries[0].1.uncommitted);
    }

    #[test]
    fn test_engine_normal() {
        let dir = tempfile::tempdir().unwrap();

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();

        let mut config: EngineConfig = toml::from_str(&format!(
            r#"
                path = {:?}
                create = true
                prefix_len = 0
                use_direct_io_for_wal = false
                use_direct_reads = false
                max_background_jobs = 8
                block_cache_size = 0
            "#,
            dir.path()
        ))
        .unwrap();

        {
            let engine = Engine::open(&config).unwrap();
            let _ = format!("{:?}", engine);
            assert!(engine.get(chunk_id).unwrap().is_none());
            assert_eq!(engine.used_size(), UsedSize::default());
            engine
                .count_chunk_sizes()
                .into_iter()
                .for_each(|(_, size)| {
                    assert_eq!(size, UsedSize::default());
                });
            assert!(engine.move_chunk(chunk_id, None).is_ok());

            let allocator = engine.allocators.select_by_size(CHUNK_SIZE_NORMAL).unwrap();
            for _ in 0..1000 {
                let chunk = allocator
                    .allocate(ChunkOwner::from_chunk_id(b"allocator-test"), true)
                    .unwrap();
                assert_eq!(chunk.meta().pos, Position::default());
            }

            let s = CHUNK_SIZE_NORMAL * GroupId::COUNT;
            assert_eq!(engine.used_size().allocated_size, s);
            assert_eq!(engine.used_size().reserved_size, s);

            engine.speed_up_quit();
        }

        {
            let engine = Engine::open(&config).unwrap();
            assert!(engine.get(chunk_id).unwrap().is_none());
            assert_eq!(engine.used_size(), UsedSize::default());
            assert!(engine.write(chunk_id, bytes, 0, 0).is_err());

            let checksum = crc32c::crc32c(bytes);
            let chunk = engine.write(chunk_id, bytes, 0, checksum).unwrap();
            assert_eq!(chunk.meta().pos.chunk_size(), CHUNK_SIZE_SMALL);
            assert_eq!(chunk.meta().pos.group(), 0);
            assert_eq!(chunk.meta().pos.cluster(), 0);
            assert_eq!(chunk.meta().chunk_ver, 1);

            let s = CHUNK_SIZE_SMALL * GroupId::COUNT;
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL);

            let chunk = engine.get(chunk_id).unwrap().unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
            assert_eq!(chunk.meta().len, 12);

            let mut buf = [0u8; 12];
            assert!(chunk.pread(&mut buf, 0, false).is_ok());
            assert_eq!(buf, bytes);
            assert_eq!(chunk.meta().checksum, crc32c::crc32c(&buf));

            let fd_and_offset = chunk.fd_and_offset();
            assert_ne!(fd_and_offset.direct_fd, 0);
            assert_eq!(fd_and_offset.offset, chunk.meta().pos.offset());
        }

        {
            config.create = false;
            let engine = Engine::open(&config).unwrap();

            let mut chunk_map = BTreeMap::new();
            chunk_map.insert(chunk_id, (GetOption::default(), None));
            engine.batch_get(&mut chunk_map, false).unwrap();
            let chunk0 = chunk_map.remove(chunk_id).unwrap().1.unwrap();

            let s = CHUNK_SIZE_SMALL * GroupId::COUNT;
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL);

            let mut buf = [0u8; 12];
            assert!(chunk0.pread(&mut buf, 0, false).is_ok());
            assert_eq!(buf, bytes);
            assert_eq!(chunk0.meta().pos.chunk_size(), CHUNK_SIZE_SMALL);
            assert_eq!(chunk0.meta().pos.group(), 0);
            assert_eq!(chunk0.meta().pos.cluster(), 0);
            assert_eq!(chunk0.meta().checksum, crc32c::crc32c(&buf));

            let chunk1 = engine.move_chunk(chunk_id, None).unwrap().unwrap();
            let mut buf = [0u8; 12];
            assert!(chunk1.pread(&mut buf, 0, false).is_ok());
            assert_eq!(buf, bytes);
            assert_eq!(chunk1.meta().pos.chunk_size(), CHUNK_SIZE_SMALL);
            assert_eq!(chunk1.meta().pos.index(), 1);
            assert_eq!(chunk1.meta().checksum, crc32c::crc32c(&buf));
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL * 2);

            let allocator = engine.allocators.select_by_size(CHUNK_SIZE_SMALL).unwrap();
            assert_eq!(
                allocator
                    .allocate(ChunkOwner::from_chunk_id(b"allocator-test"), true)
                    .unwrap()
                    .meta()
                    .pos,
                Position::new(GroupId::new(CHUNK_SIZE_SMALL, 0, 0), 2)
            );
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL * 2);

            drop(chunk0);
            assert_eq!(
                allocator
                    .allocate(ChunkOwner::from_chunk_id(b"allocator-test"), true)
                    .unwrap()
                    .meta()
                    .pos,
                Position::new(GroupId::new(CHUNK_SIZE_SMALL, 0, 0), 0)
            );
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL);

            drop(chunk1); // still in cache.
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL);

            let chunk2 = engine
                .write(chunk_id, bytes, 12, crc32c::crc32c(bytes))
                .unwrap();
            assert_eq!(chunk2.meta().len, 24);
            assert_eq!(chunk2.meta().pos.index(), 1);
            assert_eq!(chunk2.meta().chunk_ver, 2);
            let mut buf = [0u8; 12];
            chunk2.pread(&mut buf, 12, false).unwrap();
            assert_eq!(buf, bytes);
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL);

            let empty = [0u8; 12];
            let chunk3 = engine
                .write(chunk_id, &empty, 0, crc32c::crc32c(&empty))
                .unwrap();
            assert_eq!(chunk3.meta().len, 24);
            assert_eq!(chunk3.meta().pos.index(), 0);
            assert_eq!(chunk3.meta().chunk_ver, 3);
            let mut buf = [0u8; 12];
            chunk3.pread(&mut buf, 0, false).unwrap();
            assert_eq!(buf, [0u8; 12]);
            chunk3.pread(&mut buf, 12, false).unwrap();
            assert_eq!(buf, bytes);
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL * 2);

            engine.remove(chunk_id).unwrap();
            engine.remove(chunk_id).unwrap();
            assert!(engine.get(chunk_id).unwrap().is_none());
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL * 2);

            let mut buf = [0u8; 12];
            chunk3.pread(&mut buf, 0, false).unwrap();
            assert_eq!(buf, [0u8; 12]);
            chunk3.pread(&mut buf, 12, false).unwrap();
            assert_eq!(buf, bytes);

            drop(chunk3);
            assert_eq!(engine.used_size().reserved_size, s - CHUNK_SIZE_SMALL);

            drop(chunk2);
            assert_eq!(engine.used_size().reserved_size, s);
        }

        {
            let engine = Engine::open(&config).unwrap();
            let s = CHUNK_SIZE_SMALL * GroupId::COUNT;
            assert_eq!(engine.used_size().reserved_size, s);

            engine.start_allocate_workers(2);
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    #[test]
    fn test_engine_separate_meta_rocksdb_path() {
        let data_dir = tempfile::tempdir().unwrap();
        let meta_dir = tempfile::tempdir().unwrap();
        // Use a nested, not-yet-existing path to verify directories are created.
        let meta_path = meta_dir.path().join("nested").join("meta_db");

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let checksum = crc32c::crc32c(bytes);

        let mut config = EngineConfig {
            path: data_dir.path().into(),
            create: true,
            meta_rocksdb_path: Some(meta_path.clone()),
            ..Default::default()
        };

        {
            let engine = Engine::open(&config).unwrap();
            let chunk = engine.write(chunk_id, bytes, 0, checksum).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }

        // The meta RocksDB lives in the standalone dir; no "meta" dir under data path.
        assert!(meta_path.join("CURRENT").exists());
        assert!(!data_dir.path().join("meta").exists());

        // Reopen with create = false; data should still be readable.
        config.create = false;
        let engine = Engine::open(&config).unwrap();
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert_eq!(chunk.meta().len, 12);
        let mut buf = [0u8; 12];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(buf, bytes);

        // The default (None) still uses the legacy `{path}/meta` layout.
        drop(engine);
        let legacy_dir = tempfile::tempdir().unwrap();
        let legacy_config = EngineConfig {
            path: legacy_dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&legacy_config).unwrap();
        drop(engine);
        assert!(legacy_dir.path().join("meta").join("CURRENT").exists());
    }

    #[test]
    fn test_engine_validates_separate_meta_rocksdb_path() {
        let data_dir = tempfile::tempdir().unwrap();
        let meta_dir = tempfile::tempdir().unwrap();
        let existing_meta_path = meta_dir.path().join("existing");
        std::fs::create_dir(&existing_meta_path).unwrap();

        let config = EngineConfig {
            path: data_dir.path().into(),
            create: true,
            meta_rocksdb_path: Some(existing_meta_path.clone()),
            ..Default::default()
        };
        assert_eq!(
            Engine::open(&config).err(),
            Some(Error::InvalidArg(format!(
                "meta rocksdb path {existing_meta_path:?} already exists in create mode"
            )))
        );

        let missing_meta_path = meta_dir.path().join("missing");
        let config = EngineConfig {
            path: data_dir.path().into(),
            create: false,
            meta_rocksdb_path: Some(missing_meta_path.clone()),
            ..Default::default()
        };
        assert_eq!(
            Engine::open(&config).err(),
            Some(Error::InvalidArg(format!(
                "meta rocksdb path {missing_meta_path:?} does not exist in non-create mode"
            )))
        );
    }

    #[test]
    fn test_engine_list_chunks() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();
        let align: usize = ALIGN_SIZE.into();
        const N: usize = 512;
        for i in 1..=N {
            let mut data = create_aligned_vec(Size::from(i * align));
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            let chunk = engine
                .write(&i.to_be_bytes(), &data, (i * align) as u32, checksum)
                .unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }

        // 3. list all chunks.
        drop(engine);
        let engine = Engine::open(&config).unwrap();
        let chunks = engine.query_chunks([], [0x80], u64::MAX).unwrap();
        assert_eq!(chunks.len(), N);
        let mut buffer = create_aligned_vec(CHUNK_SIZE_ULTRA);
        for (i, (chunk_id, chunk_meta)) in chunks.iter().enumerate() {
            let i = N - i; // reversed order.
            assert_eq!(&i.to_be_bytes(), &chunk_id[..]);
            let offset = i * align;
            let data_len = i * align;
            let total = Size::from(offset + data_len);
            assert_eq!(chunk_meta.len, total);
            assert_eq!(
                chunk_meta.pos.chunk_size(),
                std::cmp::max(total.next_power_of_two(), CHUNK_SIZE_SMALL)
            );

            let chunk = engine.get(chunk_id).unwrap().unwrap();
            assert_eq!(chunk.meta(), chunk_meta);

            chunk.pread(&mut buffer[..total.into()], 0, false).unwrap();
            assert!(buffer[..offset].iter().all(|v| *v == 0));
            assert!(buffer[offset..total.into()].iter().all(|v| *v == i as u8));
        }

        let mut chunk_map = BTreeMap::new();
        for (chunk_id, _) in &chunks {
            chunk_map.insert(chunk_id.as_slice(), (GetOption::default(), None));
        }
        engine.batch_get(&mut chunk_map, false).unwrap();
        for (_, (_, chunk)) in chunk_map {
            assert!(chunk.is_some());
        }

        let key = vec![1u8; 1 << 20];
        engine.write(&key, &[], 0, 0).unwrap();

        let count = engine.batch_remove([], u64::MAX).unwrap();
        assert_eq!(count, 1 + N as u64);
        for i in 1..=N {
            assert!(engine.get(&i.to_be_bytes()).unwrap().is_none());
        }
        let count = engine.batch_remove([], u64::MAX).unwrap();
        assert_eq!(count, 0);

        let chunks = engine.query_chunks([], [0x80], u64::MAX).unwrap();
        assert!(chunks.is_empty());

        let chunk_id = vec![0u8; 20];
        engine.write(&chunk_id, &[], 0, 0).unwrap();
        let chunks = engine.query_chunks([], [0x80], u64::MAX).unwrap();
        assert_eq!(chunks.len(), 1);

        let chunks = engine.query_chunks([], [0], u64::MAX).unwrap();
        assert!(chunks.is_empty());
    }

    #[test]
    fn test_engine_load() {
        let dir = tempfile::tempdir().unwrap();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .init();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();
        const N: usize = 512;

        let timestamp1 = ChunkMeta::now();
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..N {
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            let chunk = engine.write(&i.to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }
        let timestamp2 = ChunkMeta::now();

        let vec = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(vec.len(), N);

        let vec = engine
            .query_chunks_by_timestamp(&[], timestamp1, timestamp2, None, 10000)
            .unwrap();
        assert_eq!(vec.len(), N);

        for i in 0..N / 2 {
            engine.remove(&i.to_le_bytes()).unwrap();
        }

        let vec = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(vec.len(), N / 2);

        assert_eq!(engine.allocate_groups(0, 0, 8), 1);

        drop(engine);
        let engine = Engine::open(&config).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        let mut buf = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..N {
            let chunk = engine.get(&i.to_le_bytes()).unwrap();
            if i < N / 2 {
                assert!(chunk.is_none());
            } else {
                let chunk = chunk.unwrap();
                chunk.pread(&mut buf, 0, false).unwrap();
                assert!(buf.iter().all(|&v| v == i as u8));
                assert_eq!(
                    chunk.meta().checksum,
                    crc32c::crc32c(&[i as u8; CHUNK_SIZE_SMALL.0 as _])
                );

                data.fill(!i as u8);
                let checksum = crc32c::crc32c(&data);
                let chunk = engine.write(&i.to_le_bytes(), &data, 0, checksum).unwrap();
                assert_eq!(chunk.meta().chunk_ver, 2);
            }
        }
        let timestamp3 = ChunkMeta::now();
        let vec = engine
            .query_chunks_by_timestamp(&[], timestamp1, timestamp2, None, 10000)
            .unwrap();
        assert_eq!(vec.len(), 0);
        let vec = engine
            .query_chunks_by_timestamp(&[], timestamp2, timestamp3, None, 10000)
            .unwrap();
        assert_eq!(vec.len(), N / 2);

        let mut vec1 = engine
            .query_chunks_by_timestamp(&[], timestamp2, timestamp3, None, 100)
            .unwrap();
        assert_eq!(vec1.len(), 100);
        let (last_chunk_id, last_chunk_meta) = vec1.last().unwrap().clone();
        let vec2 = engine
            .query_chunks_by_timestamp(
                &[],
                last_chunk_meta.timestamp,
                timestamp3,
                Some(&last_chunk_id),
                10000,
            )
            .unwrap();
        assert_eq!(vec2.len(), 156);
        vec1.extend(vec2);
        assert_eq!(vec, vec1);

        drop(engine);
        let engine = Engine::open(&config).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        for i in 0..N {
            let chunk = engine.get(&i.to_le_bytes()).unwrap();
            if i < N / 2 {
                assert!(chunk.is_none());
            } else {
                let chunk = chunk.unwrap();
                chunk.pread(&mut buf, 0, false).unwrap();
                assert!(buf.iter().all(|&v| v == !i as u8));
                assert_eq!(
                    chunk.meta().checksum,
                    crc32c::crc32c(&[!i as u8; CHUNK_SIZE_SMALL.0 as _])
                );
            }
        }

        let vec = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(vec.len(), N / 2);

        let vec = engine
            .query_chunks_by_timestamp(&[], 0, u64::MAX, None, 10000)
            .unwrap();
        assert_eq!(vec.len(), N / 2);
    }

    #[test]
    fn test_engine_compact() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();

        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..512u32 {
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            let chunk = engine.write(&i.to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }

        engine.remove(&255u32.to_le_bytes()).unwrap();
        let chunk1 = engine.allocators.allocate(
            ChunkOwner::from_chunk_id(b"allocator-test"),
            CHUNK_SIZE_SMALL,
            true,
        );
        engine.remove(&511u32.to_le_bytes()).unwrap();
        let chunk2 = engine.allocators.allocate(
            ChunkOwner::from_chunk_id(b"allocator-test"),
            CHUNK_SIZE_SMALL,
            true,
        );

        // 3. remove some chunks.
        for i in 0..512u32 {
            if i % 2 == 0 {
                engine.remove(&i.to_le_bytes()).unwrap();
            }
        }
        assert_eq!(engine.used_size().allocated_size, CHUNK_SIZE_SMALL * 512);
        assert_eq!(engine.used_size().reserved_size, CHUNK_SIZE_SMALL * 256);
        assert_eq!(engine.allocate_groups(0, 0, 16), 0);

        // 4. start a bg read thread.
        let stop = Arc::new(AtomicBool::default());
        let stop_clone = stop.clone();
        let engine_clone = engine.clone();
        let thread = std::thread::spawn(move || {
            let engine = engine_clone;
            let stop = stop_clone;
            while !stop.load(Ordering::Acquire) {
                let mut buf = create_aligned_vec(CHUNK_SIZE_SMALL);
                for i in 0..512u32 {
                    let chunk = engine.get(&i.to_le_bytes()).unwrap();
                    if i % 2 == 0 || i == 255 || i == 511 {
                        assert!(chunk.is_none());
                    } else {
                        let chunk = chunk.unwrap();
                        chunk.pread(&mut buf, 0, false).unwrap();
                        assert!(buf.iter().all(|&v| v == i as u8));
                        assert_eq!(
                            chunk.meta().checksum,
                            crc32c::crc32c(&[i as u8; CHUNK_SIZE_SMALL.0 as _])
                        );
                    }
                }
            }
        });

        // 5. compact.
        assert_eq!(
            engine.compact_groups(CHUNK_SIZE_SMALL.0 * 256, false),
            CompactGroupsResult::default()
        );
        assert_eq!(engine.compact_groups(0, false).compacted_groups, 1);
        assert_eq!(engine.used_size().allocated_size, CHUNK_SIZE_SMALL * 512);
        assert_eq!(engine.used_size().reserved_size, CHUNK_SIZE_SMALL * 256);

        // 6. deallocate previous group.
        drop(chunk1);
        drop(chunk2);
        assert_eq!(engine.compact_groups(0, false).compacted_groups, 1);
        assert_eq!(engine.allocate_groups(0, 0, 16), 1);
        assert_eq!(engine.used_size().allocated_size, CHUNK_SIZE_SMALL * 256);
        assert_eq!(engine.used_size().reserved_size, CHUNK_SIZE_SMALL * 2);
        assert_eq!(
            engine
                .compact_groups(CHUNK_SIZE_SMALL.0 * 2 - 1, false)
                .compacted_groups,
            1
        );

        // 7. stop read chunks.
        stop.store(true, Ordering::SeqCst);
        thread.join().unwrap();
    }

    #[test]
    fn test_engine_truncate() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..512u32 {
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            let chunk = engine.write(&i.to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }

        // 3. extend chunks.
        for i in 0..512u32 {
            let length = i * 131;
            let chunk = engine.write(&i.to_le_bytes(), &[], length, 0).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 2);
            assert_eq!(
                chunk.meta().len,
                std::cmp::max(length, CHUNK_SIZE_SMALL.into())
            );
        }

        // 4. truncate and check.
        let mut buf = create_aligned_vec(CHUNK_SIZE_NORMAL);
        for i in 0..512u32 {
            let length = i * 137;
            let chunk = engine.truncate(&i.to_le_bytes(), length).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 3);
            assert_eq!(chunk.meta().len, length);
            chunk
                .pread(
                    &mut buf[..length.next_multiple_of(ALIGN_SIZE.into()) as usize],
                    0,
                    false,
                )
                .unwrap();

            let bound = std::cmp::min(length, CHUNK_SIZE_SMALL.into()) as usize;
            assert!(buf[..bound].iter().all(|v| *v == i as u8));
            assert!(buf[bound..length as usize].iter().all(|v| *v == 0));
            assert_eq!(
                chunk.meta().checksum,
                crc32c::crc32c(&buf[..length as usize])
            );
        }

        // 4. check version.
        let chunk_id = &511u32.to_le_bytes();
        let mut req = UpdateReq {
            update_ver: 4,
            ..Default::default()
        };
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.out_chain_ver, 0);
        assert_eq!(req.out_commit_ver, 4);
        assert_eq!(req.out_checksum, chunk.meta().checksum);

        engine.update(chunk_id, &mut req).unwrap_err();
        assert_eq!(req.out_chain_ver, 0);
        assert_eq!(req.out_commit_ver, 4);
        assert_eq!(req.out_checksum, chunk.meta().checksum);

        req.update_ver = 6;
        engine.update(chunk_id, &mut req).unwrap_err();
        assert_eq!(req.out_chain_ver, 0);
        assert_eq!(req.out_commit_ver, 4);
        assert_eq!(req.out_checksum, chunk.meta().checksum);

        req.is_syncing = true;
        engine.update(chunk_id, &mut req).unwrap();
        req.is_syncing = false;
        assert_eq!(req.out_chain_ver, 0);
        assert_eq!(req.out_commit_ver, 6);
        assert_eq!(req.out_checksum, 0);
        assert_eq!(req.length, 0);

        req.chain_ver = 1;
        req.update_ver = 7;
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert_eq!(req.out_chain_ver, 1);
        assert_eq!(req.out_commit_ver, 7);
        assert_eq!(req.out_checksum, chunk.meta().checksum);

        req.chain_ver = 0;
        req.update_ver = 8;
        engine.update(chunk_id, &mut req).unwrap_err();
        assert_eq!(req.out_chain_ver, 1);
        assert_eq!(req.out_commit_ver, 7);
        assert_eq!(req.out_checksum, chunk.meta().checksum);

        assert_eq!(
            format!("{:?}", chunk.as_ref()),
            format!("{:?}", chunk.meta())
        );
    }

    #[test]
    fn test_engine_extend() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..512u32 {
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            let chunk = engine.write(&i.to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }

        // 3. extend chunks.
        for i in 0..512u32 {
            let mut req = UpdateReq {
                is_truncate: true,
                is_extend: true,
                offset: i * 17,
                ..Default::default()
            };
            let chunk = engine.update(&i.to_le_bytes(), &mut req).unwrap();
            assert_eq!(
                chunk.meta().len,
                std::cmp::max(CHUNK_SIZE_SMALL.0 as u32, i * 17)
            );
        }

        // 4. check content.
        let mut data = create_aligned_vec(CHUNK_SIZE_NORMAL);
        for i in 0..512u32 {
            let chunk = engine.get(&i.to_le_bytes()).unwrap().unwrap();
            let len = chunk.meta().len as usize;
            assert_eq!(
                len,
                std::cmp::max(CHUNK_SIZE_SMALL.0 as usize, (i * 17) as usize)
            );
            chunk.pread(&mut data[..len], 0, false).unwrap();
            assert!(data[..CHUNK_SIZE_SMALL.0 as usize]
                .iter()
                .all(|&c| c == i as u8));
            assert!(data[CHUNK_SIZE_SMALL.0 as usize..len]
                .iter()
                .all(|&c| c == 0));
        }

        // 5. truncate chunks.
        for i in 0..512u32 {
            let mut req = UpdateReq {
                is_truncate: true,
                is_extend: false,
                offset: i * 17,
                ..Default::default()
            };
            let chunk = engine.update(&i.to_le_bytes(), &mut req).unwrap();
            assert_eq!(chunk.meta().len, i * 17);
            let len = chunk.meta().len as usize;
            chunk.pread(&mut data[..len], 0, false).unwrap();
            assert!(
                data[..std::cmp::min(CHUNK_SIZE_SMALL.0 as usize, len as usize)]
                    .iter()
                    .all(|&c| c == i as u8)
            );
        }
    }

    #[test]
    fn test_engine_checksum() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();

        let data = b"etc";
        let checksum = crc32c::crc32c(data);
        engine.write(b"chunk", data, 0, checksum).unwrap();

        let data = b"zzz";
        let checksum = crc32c::crc32c(data);
        let chunk = engine.write(b"chunk", data, 3, checksum).unwrap();

        let mut buf = [0u8; 6];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(crc32c::crc32c(&buf), chunk.meta().checksum);

        // 3. write without checksum
        engine
            .update(
                b"chunk",
                &mut UpdateReq {
                    without_checksum: true,
                    length: data.len() as _,
                    offset: 6,
                    data: data.as_ptr() as u64,
                    expected_tag: unsafe {
                        std::mem::transmute::<&[u8], &[u8]>(chunk.meta().etag.as_slice())
                    },
                    desired_tag: b"desired_tag",
                    ..Default::default()
                },
            )
            .unwrap();

        let err = engine
            .update(
                b"chunk",
                &mut UpdateReq {
                    without_checksum: true,
                    length: data.len() as _,
                    offset: 6,
                    data: data.as_ptr() as u64,
                    expected_tag: b"mismatch",
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(matches!(err, Error::ChunkETagMismatch(_)));

        let err = engine
            .update(
                b"chunk",
                &mut UpdateReq {
                    without_checksum: true,
                    length: data.len() as _,
                    offset: 6,
                    data: data.as_ptr() as u64,
                    fail_if_exists: true,
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(matches!(err, Error::ChunkAlreadyExists));
    }

    #[test]
    fn test_set_allow_to_allocate() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks.
        let engine = Engine::open(&config).unwrap();
        assert_eq!(engine.allocate_ultra_groups(0, 1, 1), 0);

        engine.set_allow_to_allocate(false);
        assert_eq!(engine.allocate_groups(1, 1, 1), 0);
        assert_eq!(engine.allocate_ultra_groups(0, 1, 1), 0);

        let data = b"etc";
        let checksum = crc32c::crc32c(data);
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            checksum,
            ..Default::default()
        };
        let err = engine.update_chunk(b"chunk", &mut req).unwrap_err();
        assert!(matches!(err, Error::NoSpace));
        assert_eq!(req.meta_lock_times, 1);
        assert_eq!(req.meta_lookup_times, 1);
        assert_eq!(req.allocate_times, 0);
        assert_eq!(req.allocate_latency, 0);
        assert_eq!(req.pread_times, 0);
        assert_eq!(req.pwrite_times, 0);
    }

    #[test]
    fn test_remove_update() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let data = b"etc";
        let checksum = crc32c::crc32c(data);
        {
            let config = EngineConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();

            engine.write(b"chunk", data, 0, checksum).unwrap();
        }

        // 2. remove.
        {
            let config = EngineConfig {
                path: dir.path().into(),
                create: false,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();
            let mut req = UpdateReq {
                is_remove: true,
                is_syncing: true,
                ..Default::default()
            };
            engine.update(b"chunk", &mut req).unwrap();
            assert!(!req.out_non_existent);
            assert_eq!(req.out_checksum, checksum);
            assert_eq!(engine.meta_store.query_used_size(&[]).unwrap(), 0);

            engine.remove(b"chunk").unwrap();
            assert_eq!(engine.meta_store.query_used_size(&[]).unwrap(), 0);
        }
    }

    #[test]
    fn test_engine_writing_list() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunks = engine.query_all_chunks(&[]).unwrap();
        assert!(chunks.is_empty());

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        assert!(engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());
        drop(chunk);

        let mut chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        engine
            .persist_chunks(&[], false, &mut Default::default())
            .unwrap();
        engine
            .persist_chunks(&[&chunk], false, &mut Default::default())
            .unwrap();

        let chunks = engine.query_chunks([], [0x80], u64::MAX).unwrap();
        assert!(chunks.is_empty());

        let chunks = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(&chunks[0].1, chunk.meta());

        chunk.chunk.set_chain_ver(3);
        let mut meta = chunk.meta().clone();
        engine
            .commit_chunks(vec![chunk], false, &mut Default::default())
            .unwrap();
        assert!(engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());

        let chunks = engine.query_chunks([], [0x80], u64::MAX).unwrap();
        assert_eq!(chunks.len(), 1);
        meta.uncommitted = false;
        assert_eq!(chunks[0].1, meta);

        let mut writing_chunks = vec![];
        let remove = engine
            .update_chunk(
                b"remove",
                &mut UpdateReq {
                    is_remove: true,
                    ..Default::default()
                },
            )
            .unwrap();
        writing_chunks.push(remove);

        let new_chunk = engine
            .update_chunk(
                b"new_chunk",
                &mut UpdateReq {
                    length: bytes.len() as _,
                    data: bytes.as_ptr() as _,
                    without_checksum: true,
                    ..Default::default()
                },
            )
            .unwrap();
        writing_chunks.push(new_chunk);

        let update = engine
            .update_chunk(
                chunk_id,
                &mut UpdateReq {
                    offset: bytes.len() as _,
                    length: bytes.len() as _,
                    data: bytes.as_ptr() as _,
                    without_checksum: true,
                    chain_ver: 3,
                    ..Default::default()
                },
            )
            .unwrap();
        writing_chunks.push(update);
        let refs = writing_chunks.iter().collect::<Vec<_>>();
        engine
            .persist_chunks(&refs, false, &mut Default::default())
            .unwrap();

        assert_eq!(
            engine
                .writing_list
                .entry(Default::default())
                .or_default()
                .len(),
            3
        );

        assert_eq!(engine.query_chunks([], [0x80], u64::MAX).unwrap().len(), 1);
        let chunks = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(chunks.len(), 3);
        for (id, meta) in chunks {
            if id == chunk_id {
                assert_eq!(meta.len as usize, bytes.len() * 2);
            } else if id.as_slice() == b"new_chunk" {
                assert_eq!(meta.len as usize, bytes.len());
            } else {
                assert_eq!(id.as_slice(), b"remove");
            }
        }

        engine
            .commit_chunks(Default::default(), false, &mut Default::default())
            .unwrap();
        engine
            .persist_and_commit_chunks(&[], writing_chunks, false, &mut Default::default())
            .unwrap();
        assert!(engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());
    }

    #[test]
    fn test_engine_persist_writing_list() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        assert!(engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());
        engine
            .persist_chunks(&[&chunk], false, &mut Default::default())
            .unwrap();
        assert!(!engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());

        let mut chunks = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(&chunks[0].1, chunk.meta());
        assert!(chunk.meta().uncommitted);

        let uncommitted_chunks = engine.query_uncommitted_chunks(&[]).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        assert_eq!(chunks, uncommitted_chunks);

        drop(chunk);
        drop(engine);

        let engine = Engine::open(&config).unwrap();
        let uncommitted_chunks = engine.query_uncommitted_chunks(&[]).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        assert_eq!(chunks, uncommitted_chunks);

        assert!(engine.get(chunk_id).unwrap().is_none());
        let chain_ver = 233;
        let uncommitted_chunks = engine.handle_uncommitted_chunks(&[], chain_ver).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        for chunk in &mut chunks {
            chunk.1.chain_ver = chain_ver;
        }
        assert_eq!(chunks, uncommitted_chunks);

        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert!(!chunk.meta().uncommitted);
        assert_eq!(chunk.meta().chain_ver, chain_ver);
    }

    #[test]
    fn test_engine_persist_writing_list_2() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            ..Default::default()
        };
        let _ = engine.update(chunk_id, &mut req).unwrap();
        assert!(engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            offset: bytes.len() as _,
            without_checksum: true,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        engine
            .persist_chunks(&[&chunk], false, &mut Default::default())
            .unwrap();
        assert!(!engine
            .writing_list
            .entry(Default::default())
            .or_default()
            .is_empty());

        let mut chunk_map = BTreeMap::new();
        engine.batch_get(&mut chunk_map, false).unwrap();
        chunk_map.insert(chunk_id, (GetOption::default(), None));
        engine.batch_get(&mut chunk_map, false).unwrap();
        assert!(
            !chunk_map
                .get(chunk_id)
                .unwrap()
                .1
                .as_ref()
                .unwrap()
                .meta()
                .uncommitted
        );
        chunk_map.insert(chunk_id, (GetOption::default(), None));
        engine.batch_get(&mut chunk_map, true).unwrap();
        assert!(
            chunk_map
                .get(chunk_id)
                .unwrap()
                .1
                .as_ref()
                .unwrap()
                .meta()
                .uncommitted
        );

        let chunks = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(&chunks[0].1, chunk.meta());
        assert!(chunk.meta().uncommitted);

        let uncommitted_chunks = engine.query_uncommitted_chunks(&[]).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        assert_eq!(chunks, uncommitted_chunks);

        drop(chunk);

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            offset: bytes.len() as _,
            without_checksum: true,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        engine
            .persist_and_commit_chunks(&[&chunk], vec![], false, &mut Default::default())
            .unwrap();
        drop(chunk);

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            offset: bytes.len() as _,
            without_checksum: true,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        engine
            .persist_and_commit_chunks(&[&chunk], vec![], false, &mut Default::default())
            .unwrap();
        drop(chunk);

        drop(engine);

        let engine = Engine::open(&config).unwrap();
        let chunks = engine.query_uncommitted_chunks(&[]).unwrap();
        assert_eq!(chunks.len(), 1);

        engine.handle_uncommitted_chunks(&[], 2).unwrap();
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert_eq!(chunk.meta().len as usize, bytes.len() * 2);
    }

    fn test_engine_persist_writing_list_remove(inline_chunk: bool) {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap();

        let mut req = UpdateReq {
            is_remove: true,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        engine
            .persist_chunks(&[&chunk], false, &mut Default::default())
            .unwrap();

        let mut chunks = engine.query_all_chunks(&[]).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(&chunks[0].1, chunk.meta());
        assert!(chunk.meta().uncommitted);

        let uncommitted_chunks = engine.query_uncommitted_chunks(&[]).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        assert_eq!(chunks, uncommitted_chunks);

        drop(chunk);
        drop(engine);

        let engine = Engine::open(&config).unwrap();
        let uncommitted_chunks = engine.query_uncommitted_chunks(&[]).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        assert_eq!(chunks, uncommitted_chunks);

        assert!(engine.get(chunk_id).unwrap().is_some());
        let chain_ver = 233;
        let uncommitted_chunks = engine.handle_uncommitted_chunks(&[], chain_ver).unwrap();
        assert_eq!(uncommitted_chunks.len(), 1);
        for chunk in &mut chunks {
            chunk.1.chain_ver = chain_ver;
        }
        assert_eq!(chunks, uncommitted_chunks);

        let chunk = engine.get(chunk_id).unwrap();
        assert!(chunk.is_none());
    }

    #[test]
    fn test_writing_chunk_not_in_list_3() {
        test_engine_persist_writing_list_remove(false);
    }

    #[test]
    fn test_writing_chunk_not_in_list_4() {
        test_engine_persist_writing_list_remove(true);
    }

    #[test]
    fn test_engine_concurrent_update_and_get() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let checksum = crc32c::crc32c(bytes);

        let start = std::time::Instant::now();
        let duration = std::time::Duration::from_secs(2);
        let engine_clone = engine.clone();
        let commit_thread = std::thread::spawn(move || {
            while std::time::Instant::now().duration_since(start) < duration {
                engine.write(chunk_id, bytes, 0, checksum).unwrap();
                engine.remove(chunk_id).unwrap();
            }
        });

        let get_thread = std::thread::spawn(move || {
            while std::time::Instant::now().duration_since(start) < duration {
                let _ = engine_clone.get(chunk_id).unwrap();
            }
        });

        get_thread.join().unwrap();
        commit_thread.join().unwrap();
    }

    #[test]
    fn test_engine_inline_chunk() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = "chunk01".as_bytes();
        let bytes = "hello world!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            ..Default::default()
        };
        let _ = engine.update(chunk_id, &mut req).unwrap();

        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert!(chunk.is_inline());
        assert_eq!(chunk.meta().len, bytes.len() as u32);
        assert_eq!(chunk.meta().inline_data.as_ref().unwrap(), bytes);
        drop(chunk);

        let bytes = "hi!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            ..Default::default()
        };
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert!(chunk.is_inline());
        assert_eq!(chunk.meta().len, bytes.len() as u32);
        assert_eq!(chunk.meta().inline_data.as_ref().unwrap(), bytes);
        drop(chunk);

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            offset: 1,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap_err();

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            is_truncate: true,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap_err();

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: false,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap_err();

        // The inline limit is inclusive: exactly CHUNK_SIZE_INLINE bytes fit.
        let bytes = vec![1u8; CHUNK_SIZE_INLINE.0 as usize];
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            ..Default::default()
        };
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert!(chunk.is_inline());
        assert_eq!(chunk.meta().len, bytes.len() as u32);
        assert_eq!(chunk.meta().inline_data.as_ref().unwrap(), bytes.as_slice());
        drop(chunk);

        // One byte beyond the inline limit is rejected.
        let bytes = vec![1u8; CHUNK_SIZE_INLINE.0 as usize + 1];
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap_err();

        let mut req = UpdateReq {
            length: 0,
            data: 0,
            without_checksum: true,
            inline_chunk: true,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap_err();

        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            is_syncing: true,
            ..Default::default()
        };
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert!(!chunk.is_inline());
        let mut buf = vec![0u8; bytes.len()];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(bytes.as_slice(), buf.as_slice());
        drop(chunk);

        let bytes = "hi!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            is_syncing: true,
            ..Default::default()
        };
        let chunk = engine.update(chunk_id, &mut req).unwrap();
        assert!(chunk.is_inline());
        assert_eq!(chunk.meta().len, bytes.len() as u32);
        assert_eq!(chunk.meta().inline_data.as_ref().unwrap(), bytes);
        drop(chunk);

        let bytes = "hi!".as_bytes();
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            without_checksum: true,
            inline_chunk: true,
            is_syncing: true,
            offset: 1,
            ..Default::default()
        };
        engine.update(chunk_id, &mut req).unwrap_err();

        let bytes = "hi!".as_bytes();
        let checksum = 12345u32;
        let mut req = UpdateReq {
            length: bytes.len() as _,
            data: bytes.as_ptr() as _,
            checksum,
            inline_chunk: true,
            is_syncing: true,
            ..Default::default()
        };
        let err = engine.update(chunk_id, &mut req).unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch(_)));

        drop(engine);

        let engine = Engine::open(&config).unwrap();
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert!(chunk.is_inline());
        assert_eq!(chunk.meta().len, 3);
        assert_eq!(chunk.meta().inline_data.as_ref().unwrap(), b"hi!");
        engine.move_chunk(chunk_id, None).unwrap();
        engine.remove(chunk_id).unwrap();
    }

    #[test]
    fn test_append_growth_adds_extents() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write a small chunk.
        let engine = Engine::open(&config).unwrap();
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        data.fill(1);
        let checksum = crc32c::crc32c(&data);
        let chunk = engine.write(b"hello", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), CHUNK_SIZE_SMALL);
        drop(chunk);

        let chunk = engine
            .update_chunk(
                b"hello",
                &mut UpdateReq {
                    length: data.len() as _,
                    offset: data.len() as _,
                    data: data.as_ptr() as u64,
                    checksum,
                    ..Default::default()
                },
            )
            .unwrap();
        let chunk = engine.commit_chunk(chunk, false).unwrap();
        assert_eq!(chunk.capacity(), CHUNK_SIZE_SMALL.0 as u32 * 2);
        assert_eq!(chunk.meta().positions().count(), 2);

        let chunk = engine
            .update_chunk(
                b"hello",
                &mut UpdateReq {
                    length: data.len() as _,
                    offset: CHUNK_SIZE_SMALL.0 as u32 * 4,
                    data: data.as_ptr() as u64,
                    checksum,
                    ..Default::default()
                },
            )
            .unwrap();
        let chunk = engine.commit_chunk(chunk, false).unwrap();
        assert_eq!(chunk.capacity(), CHUNK_SIZE_NORMAL.0 as u32);
        assert_eq!(chunk.meta().positions().count(), 4);
    }

    #[test]
    fn test_batch_query_chunks() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write chunks with different prefixes.
        let engine = Engine::open(&config).unwrap();

        let align: usize = ALIGN_SIZE.into();

        // Write chunks in range [a000, a999]
        for i in 0..10 {
            let chunk_id = format!("a{:03}", i);
            let mut data = create_aligned_vec(ALIGN_SIZE);
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            engine
                .write(chunk_id.as_bytes(), &data, 0, checksum)
                .unwrap();
        }

        // Write chunks in range [b000, b999]
        for i in 0..8 {
            let chunk_id = format!("b{:03}", i);
            let mut data = create_aligned_vec(ALIGN_SIZE * 2);
            data.fill((i + 10) as u8);
            let checksum = crc32c::crc32c(&data);
            engine
                .write(chunk_id.as_bytes(), &data, 0, checksum)
                .unwrap();
        }

        // Write chunks in range [c000, c999]
        for i in 0..5 {
            let chunk_id = format!("c{:03}", i);
            let mut data = create_aligned_vec(ALIGN_SIZE);
            data.fill((i + 20) as u8);
            let checksum = crc32c::crc32c(&data);
            engine
                .write(chunk_id.as_bytes(), &data, 0, checksum)
                .unwrap();
        }

        // 3. test single range query
        let ranges = vec![(b"a".as_slice(), b"b".as_slice(), 100u64)];
        let results = engine.batch_query_chunks(ranges).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].len(), 10);

        // Verify the chunks are correct
        for (idx, (chunk_id, chunk_meta)) in results[0].iter().enumerate() {
            let expected_id = format!("a{:03}", 9 - idx); // reversed order
            assert_eq!(chunk_id.as_slice(), expected_id.as_bytes());
            assert_eq!(chunk_meta.len, align as u32);
        }

        // 4. test multiple range query
        let ranges = vec![
            (b"a".as_slice(), b"b".as_slice(), 5u64),
            (b"b".as_slice(), b"c".as_slice(), 3u64),
            (b"c".as_slice(), b"d".as_slice(), 10u64),
        ];
        let results = engine.batch_query_chunks(ranges).unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].len(), 5); // first 5 from 'a' range
        assert_eq!(results[1].len(), 3); // first 3 from 'b' range
        assert_eq!(results[2].len(), 5); // all 5 from 'c' range

        // Verify chunk IDs
        for (chunk_id, _) in &results[0] {
            assert!(chunk_id.starts_with(b"a"));
        }
        for (chunk_id, _) in &results[1] {
            assert!(chunk_id.starts_with(b"b"));
        }
        for (chunk_id, _) in &results[2] {
            assert!(chunk_id.starts_with(b"c"));
        }

        // 5. test empty ranges
        let empty_ranges = vec![];
        let results = engine.batch_query_chunks(empty_ranges).unwrap();
        assert_eq!(results.len(), 0);

        // 6. test ranges with no matching chunks
        let ranges = vec![
            (b"x".as_slice(), b"y".as_slice(), 10u64),
            (b"z".as_slice(), b"zz".as_slice(), 10u64),
        ];
        let results = engine.batch_query_chunks(ranges).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].len(), 0);
        assert_eq!(results[1].len(), 0);

        // 7. test mixed ranges (some with results, some without)
        let ranges = vec![
            (b"a".as_slice(), b"b".as_slice(), 2u64),
            (b"x".as_slice(), b"y".as_slice(), 10u64),
            (b"c".as_slice(), b"d".as_slice(), 3u64),
        ];
        let results = engine.batch_query_chunks(ranges).unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].len(), 2); // 2 from 'a' range
        assert_eq!(results[1].len(), 0); // none from 'x' range
        assert_eq!(results[2].len(), 3); // 3 from 'c' range
    }

    #[test]
    fn test_batch_query_chunks_consistency() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        let engine = Engine::open(&config).unwrap();

        // Write initial chunks
        for i in 0..20 {
            let chunk_id = format!("test{:03}", i);
            let mut data = create_aligned_vec(Size::from(1024));
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            engine
                .write(chunk_id.as_bytes(), &data, 0, checksum)
                .unwrap();
        }

        // Test that batch query results match individual queries
        let ranges = vec![
            (b"test000".as_slice(), b"test010".as_slice(), 100u64),
            (b"test010".as_slice(), b"test020".as_slice(), 100u64),
        ];

        let batch_results = engine.batch_query_chunks(ranges).unwrap();

        let individual_result1 = engine.query_chunks(b"test000", b"test010", 100).unwrap();
        let individual_result2 = engine.query_chunks(b"test010", b"test020", 100).unwrap();

        assert_eq!(batch_results[0], individual_result1);
        assert_eq!(batch_results[1], individual_result2);
    }

    #[test]
    fn test_batch_query_chunks_with_max_count_limits() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        let engine = Engine::open(&config).unwrap();

        // Write 50 chunks with the same prefix
        for i in 0..50 {
            let chunk_id = format!("prefix{:03}", i);
            let mut data = create_aligned_vec(Size::from(1024));
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            engine
                .write(chunk_id.as_bytes(), &data, 0, checksum)
                .unwrap();
        }

        // Test max_count limits
        let ranges = vec![
            (b"prefix".as_slice(), b"prefiy".as_slice(), 0u64), // no seek or results
            (b"prefix".as_slice(), b"prefiy".as_slice(), 1u64), // smallest list
            (b"prefix".as_slice(), b"prefiy".as_slice(), 10u64), // should limit to 10
            (b"prefix".as_slice(), b"prefiy".as_slice(), 25u64), // should limit to 25
            (b"prefix".as_slice(), b"prefiy".as_slice(), 100u64), // should get all 50
            (b"prefix".as_slice(), b"prefiy".as_slice(), u64::MAX), // unlimited
        ];

        let results = engine.batch_query_chunks(ranges).unwrap();
        assert_eq!(results.len(), 6);
        assert!(results[0].is_empty());
        assert_eq!(results[1].len(), 1);
        assert_eq!(results[2].len(), 10);
        assert_eq!(results[3].len(), 25);
        assert_eq!(results[4].len(), 50);
        assert_eq!(results[5], results[4]);
        for chunks in &results[1..4] {
            assert_eq!(chunks, &results[5][..chunks.len()]);
        }
    }

    #[test]
    fn test_commit_chunks() {
        let dir = tempfile::tempdir().unwrap();

        // 1. prepare.
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 2. write a small chunk.
        let engine = Engine::open(&config).unwrap();

        for i in 0..2 {
            let chunk1 = engine
                .update_chunk(
                    b"hello",
                    &mut UpdateReq {
                        without_checksum: true,
                        data: b"world".as_ptr() as _,
                        length: 5,
                        ..Default::default()
                    },
                )
                .unwrap();
            let chunk2 = engine
                .update_chunk(
                    b"hello",
                    &mut UpdateReq {
                        without_checksum: true,
                        data: b"world".as_ptr() as _,
                        length: 5,
                        ..Default::default()
                    },
                )
                .unwrap();

            if i == 0 {
                engine
                    .commit_chunks(vec![chunk1, chunk2], false, &mut Default::default())
                    .unwrap_err();
            } else {
                engine
                    .persist_and_commit_chunks(
                        &[],
                        vec![chunk1, chunk2],
                        false,
                        &mut Default::default(),
                    )
                    .unwrap_err();
            }
        }
    }

    #[test]
    fn test_fragment_checksums() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Test 1: Write data smaller than one fragment (64 KiB)
        let small_data = vec![1u8; 1024];
        let checksum = crc32c::crc32c(&small_data);
        let chunk = engine.write(b"small", &small_data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 1);
        assert_eq!(
            chunk.meta().fragment_checksums[0],
            crc32c::crc32c(&small_data)
        );

        // Test 2: Write exactly one fragment (64 KiB)
        let one_fragment = vec![2u8; FRAGMENT_SIZE];
        let checksum = crc32c::crc32c(&one_fragment);
        let chunk = engine
            .write(b"one_frag", &one_fragment, 0, checksum)
            .unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 1);
        assert_eq!(
            chunk.meta().fragment_checksums[0],
            crc32c::crc32c(&one_fragment)
        );

        // Test 3: Write two fragments (128 KiB)
        let two_fragments = vec![3u8; 2 * FRAGMENT_SIZE];
        let checksum = crc32c::crc32c(&two_fragments);
        let chunk = engine
            .write(b"two_frag", &two_fragments, 0, checksum)
            .unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 2);
        assert_eq!(
            chunk.meta().fragment_checksums[0],
            crc32c::crc32c(&two_fragments[..FRAGMENT_SIZE])
        );
        assert_eq!(
            chunk.meta().fragment_checksums[1],
            crc32c::crc32c(&two_fragments[FRAGMENT_SIZE..])
        );

        // Test 4: Write partial second fragment (64 KiB + 1024 bytes)
        let partial = vec![4u8; FRAGMENT_SIZE + 1024];
        let checksum = crc32c::crc32c(&partial);
        let chunk = engine.write(b"partial", &partial, 0, checksum).unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 2);
        assert_eq!(
            chunk.meta().fragment_checksums[0],
            crc32c::crc32c(&partial[..FRAGMENT_SIZE])
        );
        assert_eq!(
            chunk.meta().fragment_checksums[1],
            crc32c::crc32c(&partial[FRAGMENT_SIZE..])
        );

        // Test 5: Append data and verify fragment checksums are updated
        let append_data = vec![5u8; 1024];
        let append_checksum = crc32c::crc32c(&append_data);
        let chunk = engine
            .write(
                b"small",
                &append_data,
                small_data.len() as u32,
                append_checksum,
            )
            .unwrap();
        // Total is now 2048 bytes, still one fragment
        assert_eq!(chunk.meta().fragment_checksums.len(), 1);
        // The fragment checksum should be for the combined data
        let mut combined = small_data.clone();
        combined.extend(&append_data);
        assert_eq!(
            chunk.meta().fragment_checksums[0],
            crc32c::crc32c(&combined)
        );

        // Test 6: Truncate and verify fragment checksums are updated
        let chunk = engine.truncate(b"two_frag", FRAGMENT_SIZE as u32).unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 1);
        assert_eq!(
            chunk.meta().fragment_checksums[0],
            crc32c::crc32c(&two_fragments[..FRAGMENT_SIZE])
        );

        // Test 7: Inline chunks should have empty fragment checksums
        let inline_data = b"inline data".to_vec();
        let inline_checksum = crc32c::crc32c(&inline_data);
        let mut req = UpdateReq {
            length: inline_data.len() as _,
            data: inline_data.as_ptr() as _,
            checksum: inline_checksum,
            inline_chunk: true,
            ..Default::default()
        };
        let chunk = engine.update(b"inline", &mut req).unwrap();
        assert!(chunk.is_inline());
        assert!(chunk.meta().fragment_checksums.is_empty());

        // Test 8: Append data that crosses a fragment boundary.
        let append_data = vec![8u8; FRAGMENT_SIZE];
        let append_checksum = crc32c::crc32c(&append_data);
        let chunk = engine
            .write(
                b"partial",
                &append_data,
                partial.len() as u32 + 1,
                append_checksum,
            )
            .unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 3);
        let mut combined = partial.clone();
        combined.push(0u8);
        combined.extend(&append_data);
        assert_eq!(chunk.meta().checksum, crc32c::crc32c(&combined));
        assert_eq!(chunk.meta().len, combined.len() as u32);
        for (fragment, &crc32c) in combined
            .chunks(FRAGMENT_SIZE)
            .zip(&chunk.meta().fragment_checksums)
        {
            assert_eq!(crc32c::crc32c(fragment), crc32c);
        }

        // Test 9: Append data with hole.
        let chunk = engine
            .write(
                b"partial",
                &append_data,
                FRAGMENT_SIZE as u32 * 4 + 1024,
                append_checksum,
            )
            .unwrap();
        assert_eq!(chunk.meta().fragment_checksums.len(), 6);
        combined.extend(&vec![0u8; FRAGMENT_SIZE * 2 - 1]);
        combined.extend(&append_data);
        assert_eq!(chunk.meta().checksum, crc32c::crc32c(&combined));
        for (fragment, &crc32c) in combined
            .chunks(FRAGMENT_SIZE)
            .zip(&chunk.meta().fragment_checksums)
        {
            assert_eq!(crc32c::crc32c(fragment), crc32c);
        }
    }

    #[test]
    fn test_prefix_len() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 3,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let data = "hello".as_bytes();
        let checksum = crc32c::crc32c(data);
        engine.write(b"ab", data, 0, checksum).unwrap_err();
        engine.write(b"abc", data, 0, checksum).unwrap();
    }

    #[test]
    fn test_checksum_mismatch() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // aligned safe write.
        let mut data = AlignedBuffer::new(CHUNK_SIZE_SMALL.into());
        data.fill(1);
        let checksum = crc32c::crc32c(&data);
        let err = engine
            .write(b"chunk01", &data, 0, checksum ^ 1)
            .unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch(_)));
        engine.write(b"chunk01", &data, 0, checksum).unwrap();

        // unaligned safe write.
        let data = b"hello";
        let checksum = crc32c::crc32c(data);
        let err = engine
            .write(b"chunk01", data, CHUNK_SIZE_SMALL.into(), checksum ^ 1)
            .unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch(_)));
        engine
            .write(b"chunk01", data, CHUNK_SIZE_SMALL.into(), checksum)
            .unwrap();

        // cow skip read.
        let err = engine.write(b"chunk01", data, 0, checksum ^ 1).unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch(_)));
        engine.write(b"chunk01", data, 0, checksum).unwrap();

        // cow not skip read.
        let data = vec![0u8; CHUNK_SIZE_SMALL.0 as usize + 10];
        let checksum = crc32c::crc32c(&data);
        let err = engine
            .write(b"chunk01", &data, 0, checksum ^ 1)
            .unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch(_)));
        engine.write(b"chunk01", &data, 0, checksum).unwrap();
    }

    #[test]
    fn test_update_checksum_mismatch_sources() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"checksum_source";
        let original = vec![0xA5u8; (ALIGN_SIZE.0 * 2) as usize];
        let original_checksum = crc32c::crc32c(&original);
        let chunk = engine
            .write(chunk_id, &original, 0, original_checksum)
            .unwrap();

        // A bad checksum on a correct partial-write payload is classified as
        // incoming before copy_on_write reads the old chunk.
        let patch = b"new payload";
        let patch_checksum = crc32c::crc32c(patch);
        let mut incoming_req = UpdateReq {
            length: patch.len() as _,
            offset: 1,
            data: patch.as_ptr() as _,
            checksum: patch_checksum ^ 1,
            ..Default::default()
        };
        let err = engine
            .update_chunk(chunk_id, &mut incoming_req)
            .err()
            .unwrap();
        assert!(matches!(err, Error::ChecksumMismatch(_)));
        assert_eq!(
            incoming_req.out_checksum_mismatch_source,
            ChecksumMismatchSource::IncomingWrite as u8
        );
        assert_eq!(
            incoming_req.out_checksum_mismatch_expected,
            patch_checksum ^ 1
        );
        assert_eq!(incoming_req.out_checksum_mismatch_actual, patch_checksum);
        assert_eq!(incoming_req.allocate_times, 1);
        assert_eq!(incoming_req.pread_times, 0);
        assert_eq!(incoming_req.pwrite_times, 0);

        // Corrupt the old chunk on disk, then submit a valid partial payload.
        // copy_on_write must attribute the mismatch to the stored data read.
        let corrupt = b"corrupted!!";
        chunk.pwrite(corrupt, 0, false).unwrap();
        let mut corrupted = original.clone();
        corrupted[..corrupt.len()].copy_from_slice(corrupt);
        let corrupted_checksum = crc32c::crc32c(&corrupted);

        let mut stored_req = UpdateReq {
            length: patch.len() as _,
            offset: 1,
            data: patch.as_ptr() as _,
            checksum: patch_checksum,
            ..Default::default()
        };
        let err = engine
            .update_chunk(chunk_id, &mut stored_req)
            .err()
            .unwrap();
        assert!(matches!(err, Error::ChecksumMismatch(_)));
        assert_eq!(
            stored_req.out_checksum_mismatch_source,
            ChecksumMismatchSource::StoredDataRead as u8
        );
        assert_eq!(stored_req.out_checksum_mismatch_expected, original_checksum);
        assert_eq!(stored_req.out_checksum_mismatch_actual, corrupted_checksum);
        assert_eq!(stored_req.allocate_times, 1);
        assert_eq!(stored_req.pread_times, 1);
        assert_eq!(stored_req.pwrite_times, 0);
    }

    #[test]
    fn test_update_stored_data_read_io_error_source() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"read_io_source";
        let original = vec![0xA5u8; (ALIGN_SIZE.0 * 2) as usize];
        let chunk = engine
            .write(chunk_id, &original, 0, crc32c::crc32c(&original))
            .unwrap();
        let fd_and_offset = chunk.fd_and_offset();
        let truncate_result = unsafe {
            libc::ftruncate(fd_and_offset.normal_fd, fd_and_offset.offset as libc::off_t)
        };
        assert_eq!(truncate_result, 0);

        let patch = b"valid payload";
        let mut req = UpdateReq {
            length: patch.len() as _,
            offset: 1,
            data: patch.as_ptr() as _,
            checksum: crc32c::crc32c(patch),
            ..Default::default()
        };
        let err = engine.update_chunk(chunk_id, &mut req).err().unwrap();
        assert!(matches!(err, Error::IoError(_)));
        assert_eq!(
            req.out_io_error_source,
            UpdateIoErrorSource::StoredDataRead as u8
        );
        assert_eq!(req.allocate_times, 1);
        assert_eq!(req.pread_times, 0);
        assert_eq!(req.pread_latency, 0);
        assert_eq!(req.pwrite_times, 0);
        assert_eq!(req.copy_on_write_read_times, 0);
    }

    #[test]
    fn test_dirty_chunk_sync_flow() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            use_direct_io_for_wal: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Initially no dirty chunks.
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);

        // Manually add some dirty chunk entries via meta_store for testing.
        let mut write_batch = RocksDB::new_write_batch();
        engine
            .meta_store
            .add_dirty_chunk_mut(b"chunk1", &mut write_batch);
        engine
            .meta_store
            .add_dirty_chunk_mut(b"chunk2", &mut write_batch);
        engine
            .meta_store
            .add_dirty_chunk_mut(b"chunk3", &mut write_batch);
        engine.meta_store.write(write_batch, true).unwrap();

        // Now we have 3 dirty chunks.
        assert_eq!(engine.count_dirty_chunks().unwrap(), 3);

        // Sync and clear dirty chunks.
        let count = engine.sync_and_clear_dirty_chunks().unwrap();
        assert_eq!(count, 3);

        // No more dirty chunks.
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);

        // Call again should return 0.
        let count = engine.sync_and_clear_dirty_chunks().unwrap();
        assert_eq!(count, 0);

        const N: u32 = 4096 + 1;
        let data = b"demo data";
        let checksum = crc32c::crc32c(data);
        for i in 0..N {
            engine.write(&i.to_be_bytes(), data, 0, checksum).unwrap();
        }

        let count = engine.sync_and_clear_dirty_chunks().unwrap();
        assert_eq!(count, N as u64);
    }

    #[test]
    fn test_dirty_chunk_check_on_load() {
        let target_dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target"));
        std::fs::create_dir_all(&target_dir).unwrap();
        let dir = tempfile::tempdir_in(target_dir).unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            use_direct_io_for_wal: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write some actual chunks.
        let data1 = vec![1u8; 1024];
        let checksum1 = crc32c::crc32c(&data1);
        engine.write(b"chunk1", &data1, 0, checksum1).unwrap();

        let data2 = vec![2u8; 2048];
        let checksum2 = crc32c::crc32c(&data2);
        engine.write(b"chunk2", &data2, 0, checksum2).unwrap();

        // Manually add dirty chunk entries for testing.
        let mut write_batch = RocksDB::new_write_batch();
        engine
            .meta_store
            .add_dirty_chunk_mut(b"chunk1", &mut write_batch);
        engine
            .meta_store
            .add_dirty_chunk_mut(b"chunk2", &mut write_batch);
        engine
            .meta_store
            .add_dirty_chunk_mut(b"nonexistent", &mut write_batch);
        engine.meta_store.write(write_batch, true).unwrap();

        assert_eq!(engine.count_dirty_chunks().unwrap(), 3);

        // Check dirty chunks - data should be valid since we just wrote it.
        if let Err(e) = engine.check_dirty_chunks_on_load(true) {
            if e.to_string().contains("FIEMAP not supported") {
                return; // Skip test on filesystems without FIEMAP support.
            }
            panic!("unexpected error: {e}");
        }

        // After check, all chunks are cleared since:
        // - chunk1 and chunk2 were verified
        // - nonexistent chunk was deleted (considered resolved, no data integrity concern)
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);
    }

    #[test]
    fn test_dirty_chunk_check_inline_chunk() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            use_direct_io_for_wal: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write an inline chunk.
        let data = b"inline data".to_vec();
        let checksum = crc32c::crc32c(&data);
        let mut req = UpdateReq {
            length: data.len() as _,
            data: data.as_ptr() as _,
            checksum,
            inline_chunk: true,
            ..Default::default()
        };
        engine.update(b"inline_chunk", &mut req).unwrap();

        // Manually mark it as dirty.
        let mut write_batch = RocksDB::new_write_batch();
        engine
            .meta_store
            .add_dirty_chunk_mut(b"inline_chunk", &mut write_batch);
        engine.meta_store.write(write_batch, true).unwrap();

        // Check dirty chunks - inline chunks are skipped and cleared.
        engine.check_dirty_chunks_on_load(true).unwrap();

        // Inline chunk should be cleared
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);
    }

    #[test]
    fn test_dirty_chunk_empty_chunk() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            use_direct_io_for_wal: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write a chunk and then truncate it to 0.
        let data = vec![1u8; 1024];
        let checksum = crc32c::crc32c(&data);
        engine.write(b"chunk", &data, 0, checksum).unwrap();
        engine.truncate(b"chunk", 0).unwrap();

        // Manually mark it as dirty.
        let mut write_batch = RocksDB::new_write_batch();
        engine
            .meta_store
            .add_dirty_chunk_mut(b"chunk", &mut write_batch);
        engine.meta_store.write(write_batch, true).unwrap();

        // Check dirty chunks - empty chunks are verified (no data to read).
        engine.check_dirty_chunks_on_load(true).unwrap();

        // Empty chunk should be cleared
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);
    }

    #[test]
    fn test_dirty_chunk_checksum_mismatched() {
        let target_dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target"));
        std::fs::create_dir_all(&target_dir).unwrap();
        let dir = tempfile::tempdir_in(target_dir).unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            use_direct_io_for_wal: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write a chunk and then truncate it to 0.
        let data = vec![1u8; 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = engine.write(b"chunk", &data, 0, checksum).unwrap();

        chunk.pwrite(b"coruppted", 0, false).unwrap();
        drop(engine);

        let engine = Engine::open(&config).unwrap();
        // Check dirty chunks - corrupted data should cause checksum mismatch.
        let err = engine.check_dirty_chunks_on_load(true).unwrap_err();
        let err_str = err.to_string();
        if err_str.contains("FIEMAP not supported") {
            return; // Skip test on filesystems without FIEMAP support.
        }
        assert_eq!(err_str, "ChecksumMismatch(\"chunk 6368756E6B checksum mismatch: expected 6A3E2D83, actual 13E64445\")");

        engine.check_dirty_chunks_on_load(false).unwrap();
    }

    #[test]
    fn test_dirty_chunk_move_chunk_marks_dirty() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            use_direct_io_for_wal: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let data = vec![1u8; 1024];
        let checksum = crc32c::crc32c(&data);
        engine.write(b"chunk1", &data, 0, checksum).unwrap();

        let _ = engine.sync_and_clear_dirty_chunks().unwrap();
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);

        let moved_chunk = engine.move_chunk(b"chunk1", None).unwrap().unwrap();

        assert_eq!(engine.count_dirty_chunks().unwrap(), 1);

        let mut buf = vec![0u8; 1024];
        moved_chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(buf, data);

        let count = engine.sync_and_clear_dirty_chunks().unwrap();
        assert_eq!(count, 1);
        assert_eq!(engine.count_dirty_chunks().unwrap(), 0);
    }

    #[test]
    fn test_engine_lru_eviction() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            meta_cache_max_size: 1,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        const N: usize = 512;
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..N {
            data.fill(i as u8);
            let checksum = crc32c::crc32c(&data);
            let chunk = engine.write(&i.to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
        }

        assert!(engine.meta_cache.len() < N);

        // Verify all 512 chunks are still readable despite LRU cache size of 1.
        let mut buf = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..N {
            let chunk = engine.get(&i.to_le_bytes()).unwrap().unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
            chunk.pread(&mut buf, 0, false).unwrap();
            assert!(buf.iter().all(|&v| v == i as u8));
            assert_eq!(
                chunk.meta().checksum,
                crc32c::crc32c(&[i as u8; CHUNK_SIZE_SMALL.0 as _])
            );
        }

        let mut chunks = vec![];
        for i in 0..N {
            data.fill(255 - i as u8);
            let chunk = engine
                .update_chunk(
                    &i.to_le_bytes(),
                    &mut UpdateReq {
                        length: data.len() as _,
                        data: data.as_ptr() as _,
                        without_checksum: true,
                        ..Default::default()
                    },
                )
                .unwrap();
            chunks.push(chunk);
        }

        engine
            .commit_chunks(chunks, true, &mut RocksDBMetrics::default())
            .unwrap();

        // Verify all 512 chunks are still readable despite LRU cache size of 1.
        let mut buf = create_aligned_vec(CHUNK_SIZE_SMALL);
        for i in 0..N {
            let chunk = engine.get(&i.to_le_bytes()).unwrap().unwrap();
            assert_eq!(chunk.meta().chunk_ver, 2);
            chunk.pread(&mut buf, 0, false).unwrap();
            assert!(buf.iter().all(|&v| v == 255 - i as u8));
        }

        // Update all chunks with inline data.
        assert_eq!(engine.batch_remove([], u64::MAX).unwrap(), N as u64);
        assert_eq!(engine.used_size().position_count, 0);

        let mut chunks = vec![];
        let mut data = create_aligned_vec(CHUNK_SIZE_INLINE);
        for i in 0..N {
            data.fill(255 - i as u8);
            let chunk = engine
                .update_chunk(
                    &i.to_le_bytes(),
                    &mut UpdateReq {
                        length: data.len() as _,
                        data: data.as_ptr() as _,
                        without_checksum: true,
                        inline_chunk: true,
                        ..Default::default()
                    },
                )
                .unwrap();
            chunks.push(chunk);
        }

        engine
            .commit_chunks(chunks, true, &mut RocksDBMetrics::default())
            .unwrap();

        // Verify all 512 chunks are still readable despite LRU cache size of 1.
        for i in 0..N {
            let chunk = engine.get(&i.to_le_bytes()).unwrap().unwrap();
            assert_eq!(chunk.meta().chunk_ver, 1);
            assert!(chunk.is_inline());
            assert_eq!(
                chunk.meta().inline_data.as_deref(),
                Some(vec![255 - i as u8; data.len()].as_ref())
            )
        }
        assert_eq!(engine.used_size().position_count, 0);

        assert_eq!(engine.batch_remove([], u64::MAX).unwrap(), N as u64);
    }

    #[test]
    fn test_engine_pending_chunk() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            meta_cache_max_size: 1,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write a chunk and do not commit it.
        let mut data = create_aligned_vec(CHUNK_SIZE_SMALL);
        data.fill(233);
        let chunk = engine
            .update_chunk(
                b"demo",
                &mut UpdateReq {
                    length: data.len() as _,
                    data: data.as_ptr() as _,
                    without_checksum: true,
                    ..Default::default()
                },
            )
            .unwrap();
        let chunk_pos = chunk.meta().pos;
        drop(chunk);

        let chunk = engine
            .update_chunk(
                b"demo2",
                &mut UpdateReq {
                    length: data.len() as _,
                    data: data.as_ptr() as _,
                    without_checksum: true,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(chunk.meta().pos, chunk_pos);
    }

    #[test]
    fn test_engine_access_timestamp_batch_get() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write a chunk.
        let chunk_id = b"access_ts_chunk";
        let data = b"hello";
        let checksum = crc32c::crc32c(data);
        let chunk = engine.write(chunk_id, data, 0, checksum).unwrap();

        // Chunk should have access_timestamp set (non-zero, set via update_meta).
        let write_ts = chunk.meta().access_timestamp;
        assert_ne!(write_ts, AccessTimestamp::default());
        // Both primary_ts and secondary_ts should be set on write.
        assert_ne!(write_ts.primary_ts(), 0);
        assert_ne!(write_ts.secondary_ts(), 0);

        std::thread::sleep(std::time::Duration::from_secs(1));

        // batch_get with no update flags should not update anything.
        let mut chunk_map = BTreeMap::new();
        chunk_map.insert(chunk_id.as_slice(), (GetOption::default(), None));
        engine.batch_get(&mut chunk_map, false).unwrap();
        assert!(chunk_map[chunk_id.as_slice()].1.is_some());

        // The returned chunk should still have the write-time access_timestamp.
        let returned = chunk_map[chunk_id.as_slice()].1.as_ref().unwrap();
        assert_eq!(returned.meta().access_timestamp, write_ts);

        // batch_get with update_primary_ts=true should keep primary_ts >= write_ts.primary_ts().
        let primary_opt = GetOption {
            update_primary_ts: true,
            ..Default::default()
        };
        let mut chunk_map = BTreeMap::new();
        chunk_map.insert(chunk_id.as_slice(), (primary_opt, None));
        engine.batch_get(&mut chunk_map, false).unwrap();
        let returned = chunk_map[chunk_id.as_slice()].1.as_ref().unwrap();
        assert!(returned.meta().access_timestamp.primary_ts() >= write_ts.primary_ts());

        // batch_get with update_secondary_ts=true.
        let secondary_opt = GetOption {
            update_secondary_ts: true,
            ..Default::default()
        };
        let mut chunk_map = BTreeMap::new();
        chunk_map.insert(chunk_id.as_slice(), (secondary_opt, None));
        engine.batch_get(&mut chunk_map, false).unwrap();
        let returned = chunk_map[chunk_id.as_slice()].1.as_ref().unwrap();
        assert!(returned.meta().access_timestamp.secondary_ts() >= write_ts.secondary_ts());

        // batch_get with both flags.
        let both_opt = GetOption {
            update_primary_ts: true,
            update_secondary_ts: true,
        };
        let mut chunk_map = BTreeMap::new();
        chunk_map.insert(chunk_id.as_slice(), (both_opt, None));
        chunk_map.insert(b"dummy chunk", (both_opt, None));
        engine.batch_get(&mut chunk_map, false).unwrap();
        let returned = chunk_map[chunk_id.as_slice()].1.as_ref().unwrap();
        let ts = returned.meta().access_timestamp;
        assert!(ts.primary_ts() >= write_ts.primary_ts());
        assert!(ts.secondary_ts() >= write_ts.secondary_ts());

        // Reload from RocksDB (bypass cache) and verify access_timestamp is preserved.
        drop(engine);
        let engine = Engine::open(&config).unwrap();
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        let final_ts = chunk.meta().access_timestamp;
        assert_ne!(final_ts.primary_ts(), 0);
        assert_ne!(final_ts.secondary_ts(), 0);
    }

    #[test]
    fn test_engine_access_timestamp_remove_cleanup() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write a chunk - update_meta sets access_timestamp with both primary_ts and secondary_ts.
        let chunk_id = b"rm_ts_chunk";
        let data = b"world";
        let checksum = crc32c::crc32c(data);
        let chunk = engine.write(chunk_id, data, 0, checksum).unwrap();
        assert_ne!(chunk.meta().access_timestamp, AccessTimestamp::default());

        // Manually write a known access_timestamp to the separate prefix.
        let ts = AccessTimestamp::new(999, 888);
        let mut write_batch = RocksDB::new_write_batch();
        engine.meta_store.update_access_timestamp_mut(
            chunk_id,
            chunk.meta().access_timestamp,
            ts,
            5,
            &mut write_batch,
        );
        engine.meta_store.write(write_batch, false).unwrap();
        assert_eq!(
            engine.meta_store.get_access_timestamp(chunk_id).unwrap(),
            (ts, 5)
        );

        // Remove the chunk.
        engine.remove(chunk_id).unwrap();

        // The separate access_timestamp key should be cleaned up.
        assert_eq!(
            engine.meta_store.get_access_timestamp(chunk_id).unwrap(),
            (AccessTimestamp::default(), 0)
        );

        // The chunk should be gone.
        assert!(engine.get(chunk_id).unwrap().is_none());
    }

    #[test]
    fn test_engine_max_access_timestamp() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"mat_chunk";
        let data = b"test";
        let checksum = crc32c::crc32c(data);
        let chunk = engine.write(chunk_id, data, 0, checksum).unwrap();
        // access_timestamp is set to the current time on write, so both components are > 0.
        let ts = chunk.meta().access_timestamp;
        assert_ne!(ts, AccessTimestamp::default());

        let new_data = b"data";
        let new_checksum = crc32c::crc32c(new_data);

        // Exact match: max == meta → both components equal, should succeed.
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum: new_checksum,
                    length: new_data.len() as _,
                    offset: 0,
                    data: new_data.as_ptr() as u64,
                    max_access_timestamp: ts.as_u64(),
                    ..Default::default()
                },
            )
            .unwrap();

        // max > meta: both components strictly above the chunk's timestamp → succeed.
        let generous_max = AccessTimestamp::new(u32::MAX, u32::MAX);
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum: new_checksum,
                    length: new_data.len() as _,
                    offset: 0,
                    data: new_data.as_ptr() as u64,
                    max_access_timestamp: generous_max.as_u64(),
                    ..Default::default()
                },
            )
            .unwrap();

        // primary_ts too small: meta.primary_ts > max.primary_ts → fail.
        let max_low_primary = AccessTimestamp::new(0, u32::MAX);
        let result = engine.update(
            chunk_id,
            &mut UpdateReq {
                checksum: new_checksum,
                length: new_data.len() as _,
                offset: 0,
                data: new_data.as_ptr() as u64,
                max_access_timestamp: max_low_primary.as_u64(),
                ..Default::default()
            },
        );
        assert!(matches!(
            result,
            Err(Error::ChunkAccessTimestampMismatch(_))
        ));

        // secondary_ts too small: meta.secondary_ts > max.secondary_ts → fail.
        let max_low_secondary = AccessTimestamp::new(u32::MAX, 0);
        let result = engine.update(
            chunk_id,
            &mut UpdateReq {
                checksum: new_checksum,
                length: new_data.len() as _,
                offset: 0,
                data: new_data.as_ptr() as u64,
                max_access_timestamp: max_low_secondary.as_u64(),
                ..Default::default()
            },
        );
        assert!(matches!(
            result,
            Err(Error::ChunkAccessTimestampMismatch(_))
        ));

        // max_access_timestamp=0 disables the check entirely → always succeed.
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum: new_checksum,
                    length: new_data.len() as _,
                    offset: 0,
                    data: new_data.as_ptr() as u64,
                    max_access_timestamp: 0,
                    ..Default::default()
                },
            )
            .unwrap();
    }

    #[test]
    fn test_engine_max_access_timestamp_nonexistent() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // A non-existent chunk has access_timestamp = (0, 0), which satisfies
        // any non-zero max bound (0 <= anything), so the write should succeed.
        let chunk_id = b"nonexistent";
        let data = b"test";
        let checksum = crc32c::crc32c(data);
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum,
                    length: data.len() as _,
                    offset: 0,
                    data: data.as_ptr() as u64,
                    max_access_timestamp: AccessTimestamp::new(1, 1).as_u64(),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    #[test]
    fn test_tag_match_or_create() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"chunk";
        let data = b"hello";
        let checksum = crc32c::crc32c(data);

        // 1. Chunk does not exist yet: tag_match_or_create=true should allow the write even
        //    though expected_tag cannot possibly match (chunk has no etag).
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    length: data.len() as _,
                    offset: 0,
                    data: data.as_ptr() as u64,
                    checksum,
                    expected_tag: b"any_tag",
                    tag_match_or_create: true,
                    ..Default::default()
                },
            )
            .unwrap();

        // Confirm the chunk was actually created with the expected content.
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        let mut buf = [0u8; 5];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, data);

        // 2. Chunk now exists: tag_match_or_create=true with the correct etag should succeed.
        let etag: Vec<u8> = chunk.meta().etag.as_slice().to_vec();
        let data2 = b"world";
        let checksum2 = crc32c::crc32c(data2);
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    length: data2.len() as _,
                    offset: 0,
                    data: data2.as_ptr() as u64,
                    checksum: checksum2,
                    is_put: true,
                    expected_tag: unsafe { std::mem::transmute::<&[u8], &[u8]>(etag.as_slice()) },
                    tag_match_or_create: true,
                    ..Default::default()
                },
            )
            .unwrap();

        // 3. Chunk exists: tag_match_or_create=true with a *wrong* etag must still fail.
        let err = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    length: data2.len() as _,
                    offset: 0,
                    data: data2.as_ptr() as u64,
                    checksum: checksum2,
                    expected_tag: b"wrong_tag",
                    tag_match_or_create: true,
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(matches!(err, Error::ChunkETagMismatch(_)));

        // 4. Chunk does not exist + tag_match_or_create=false (default): must still fail.
        let err = engine
            .update(
                b"nonexistent",
                &mut UpdateReq {
                    length: data.len() as _,
                    offset: 0,
                    data: data.as_ptr() as u64,
                    checksum,
                    expected_tag: b"any_tag",
                    tag_match_or_create: false,
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(matches!(err, Error::ChunkETagMismatch(_)));
    }

    #[test]
    fn test_engine_access_timestamp_query_chunks() {
        let dir = tempfile::tempdir().unwrap();

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write multiple chunks.
        for i in 0u32..5 {
            let chunk_id = i.to_be_bytes();
            let data = vec![i as u8; 64];
            let checksum = crc32c::crc32c(&data);
            engine.write(&chunk_id, &data, 0, checksum).unwrap();
        }

        std::thread::sleep(std::time::Duration::from_secs(1));

        // Update access_timestamp for chunk 2 via batch_get with primary_ts.
        let chunk_id_2 = 2u32.to_be_bytes();
        let primary_opt = GetOption {
            update_primary_ts: true,
            ..Default::default()
        };
        let mut chunk_map = BTreeMap::new();
        chunk_map.insert(chunk_id_2.as_slice(), (primary_opt, None));
        engine.batch_get(&mut chunk_map, false).unwrap();

        // query_chunks should return the updated access_timestamp for chunk 2.
        let chunks = engine.query_chunks([], [0x80], u64::MAX).unwrap();
        for (chunk_id, meta) in &chunks {
            if chunk_id.as_ref() == chunk_id_2.as_slice() {
                assert_ne!(meta.access_timestamp.primary_ts(), 0);
            }
        }
    }

    /// Helper: write a chunk using exact_chunk_size via UpdateReq.
    fn write_exact(
        engine: &Engine,
        chunk_id: &[u8],
        data: &[u8],
        offset: u32,
        checksum: u32,
    ) -> Result<ChunkArc> {
        engine.update(
            chunk_id,
            &mut UpdateReq {
                checksum,
                length: data.len() as _,
                offset,
                data: data.as_ptr() as u64,
                exact_chunk_size: true,
                ..Default::default()
            },
        )
    }

    /// Basic exact size-class: write, read back, verify chunk_size and data.
    #[test]
    fn test_exact_chunk_write_read() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // 100 KiB data -> chunk_size should be exactly 100 KiB (already 4K-aligned).
        let data = vec![0xABu8; 100 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"chunk01", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
        assert_eq!(chunk.meta().len, 100 * 1024);
        assert_eq!(chunk.meta().checksum, checksum);
        assert_eq!(chunk.meta().chunk_ver, 1);

        // Read back and verify data integrity.
        let chunk = engine.get(b"chunk01").unwrap().unwrap();
        let mut buf = vec![0u8; 100 * 1024];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&v| v == 0xAB));
        assert_eq!(chunk.meta().checksum, crc32c::crc32c(&buf));
    }

    /// Exact size-class: non-4K-aligned data size gets rounded up.
    #[test]
    fn test_exact_chunk_alignment() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // 101 KiB data -> should be rounded up to 104 KiB chunk.
        let data = vec![0xCDu8; 101 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"chunk01", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(104));
        assert_eq!(chunk.meta().len, 101 * 1024);

        // 50 KiB data -> rounded up to 52 KiB, uses exact allocator (>= 32 KiB minimum).
        let data = vec![0xEFu8; 50 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"chunk02", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(52));

        // Exactly 64 KiB -> power of two, should use standard allocator.
        let data = vec![0x11u8; 64 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"chunk03", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), CHUNK_SIZE_SMALL);

        // 260 KiB data (already 4K-aligned, non-power-of-two).
        let data = vec![0x22u8; 260 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"chunk04", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(260));
    }

    /// Exact size-class: power-of-two sizes should use the standard allocator, not exact.
    #[test]
    fn test_exact_chunk_power_of_two_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let sizes_and_expected = [
            (64 * 1024, CHUNK_SIZE_SMALL),
            (128 * 1024, Size::kibibyte(128)),
            (256 * 1024, Size::kibibyte(256)),
            (512 * 1024, CHUNK_SIZE_NORMAL),
            (1024 * 1024, Size::mebibyte(1)),
        ];

        for (i, (data_size, expected_chunk_size)) in sizes_and_expected.iter().enumerate() {
            let data = vec![i as u8; *data_size];
            let checksum = crc32c::crc32c(&data);
            let chunk =
                write_exact(&engine, &(i as u32).to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(
                chunk.meta().pos.chunk_size(),
                *expected_chunk_size,
                "data_size={data_size} expected chunk_size={expected_chunk_size}"
            );
        }

        // No exact allocators should have been created since all sizes are power-of-two.
        assert!(engine.allocators.exact.is_empty());
    }

    /// Exact size-class: multiple writes to same size share the allocator.
    #[test]
    fn test_exact_chunk_allocator_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write 10 chunks of 100 KiB each.
        for i in 0u32..10 {
            let data = vec![i as u8; 100 * 1024];
            let checksum = crc32c::crc32c(&data);
            let chunk = write_exact(&engine, &i.to_le_bytes(), &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
        }

        // Only one exact allocator should exist.
        assert_eq!(engine.allocators.exact.len(), 1);
        assert!(engine.allocators.exact.contains_key(&Size::kibibyte(100)));

        // All chunks should be in the same group.
        for i in 0u32..10 {
            let chunk = engine.get(&i.to_le_bytes()).unwrap().unwrap();
            assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
            assert_eq!(chunk.meta().pos.group(), 0);
            assert_eq!(chunk.meta().pos.index(), i as u8);
        }
    }

    /// Exact size-class: copy_on_write triggered by overwrite at offset 0.
    #[test]
    fn test_exact_chunk_copy_on_write() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write 100 KiB chunk.
        let data1 = vec![0xAAu8; 100 * 1024];
        let checksum1 = crc32c::crc32c(&data1);
        let chunk = write_exact(&engine, b"cow_test", &data1, 0, checksum1).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
        let old_pos = chunk.meta().pos;

        // Overwrite at offset 0 with same size data -> triggers copy_on_write.
        let data2 = vec![0xBBu8; 100 * 1024];
        let checksum2 = crc32c::crc32c(&data2);
        let chunk = write_exact(&engine, b"cow_test", &data2, 0, checksum2).unwrap();
        // With exact_chunk_size, the new chunk should still be 100 KiB.
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
        assert_eq!(chunk.meta().len, 100 * 1024);
        assert_eq!(chunk.meta().checksum, checksum2);
        assert_eq!(chunk.meta().chunk_ver, 2);
        // Position should have changed (new allocation from COW).
        assert_ne!(chunk.meta().pos, old_pos);

        // Read back and verify new data.
        let mut buf = vec![0u8; 100 * 1024];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&v| v == 0xBB));
    }

    /// Exact size-class: copy_on_write when overwrite size exceeds capacity.
    #[test]
    fn test_exact_chunk_cow_size_change() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write 100 KiB chunk.
        let data1 = vec![0x11u8; 100 * 1024];
        let checksum1 = crc32c::crc32c(&data1);
        let chunk = write_exact(&engine, b"grow", &data1, 0, checksum1).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));

        // Overwrite with 200 KiB data -> exceeds capacity, triggers COW with new size.
        let data2 = vec![0x22u8; 200 * 1024];
        let checksum2 = crc32c::crc32c(&data2);
        let chunk = write_exact(&engine, b"grow", &data2, 0, checksum2).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(200));
        assert_eq!(chunk.meta().len, 200 * 1024);
        assert_eq!(chunk.meta().chunk_ver, 2);

        // Verify data.
        let mut buf = vec![0u8; 200 * 1024];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&v| v == 0x22));
    }

    /// Exact size-class: remove and verify space is reclaimed.
    #[test]
    fn test_exact_chunk_remove() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let size_100k = Size::kibibyte(100);
        let group_size = size_100k * GroupId::COUNT as u64;

        // Write a chunk.
        let data = vec![0xFFu8; 100 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"remove_me", &data, 0, checksum).unwrap();
        assert_eq!(chunk.meta().pos.chunk_size(), size_100k);

        // used_size should reflect the allocation.
        let used = engine.used_size();
        assert_eq!(used.allocated_size, group_size);
        assert_eq!(used.reserved_size, group_size - size_100k);

        // Remove the chunk.
        drop(chunk);
        engine.remove(b"remove_me").unwrap();
        assert!(engine.get(b"remove_me").unwrap().is_none());

        let used = engine.used_size();
        assert_eq!(used.reserved_size, group_size);
    }

    /// Exact size-class: restart recovery - data persists across engine restarts.
    #[test]
    fn test_exact_chunk_restart_recovery() {
        let dir = tempfile::tempdir().unwrap();

        let chunk_id = b"persist_me";
        let data = vec![0x42u8; 100 * 1024];
        let checksum = crc32c::crc32c(&data);

        // Phase 1: Write chunk with exact size-class.
        {
            let config = EngineConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();
            let chunk = write_exact(&engine, chunk_id, &data, 0, checksum).unwrap();
            assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
            assert!(engine.allocators.exact.contains_key(&Size::kibibyte(100)));
        }

        // Phase 2: Reopen engine and verify chunk is recovered.
        {
            let config = EngineConfig {
                path: dir.path().into(),
                create: false,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();

            // Exact allocator should be recovered from disk.
            assert!(engine.allocators.exact.contains_key(&Size::kibibyte(100)));

            // Chunk should be readable.
            let chunk = engine.get(chunk_id).unwrap().unwrap();
            assert_eq!(chunk.meta().pos.chunk_size(), Size::kibibyte(100));
            assert_eq!(chunk.meta().len, 100 * 1024);
            assert_eq!(chunk.meta().checksum, checksum);
            assert_eq!(chunk.meta().chunk_ver, 1);

            // Read back and verify data.
            let mut buf = vec![0u8; 100 * 1024];
            chunk.pread(&mut buf, 0, false).unwrap();
            assert!(buf.iter().all(|&v| v == 0x42));
        }
    }

    /// Exact size-class: coexistence with standard size-class chunks.
    #[test]
    fn test_exact_chunk_coexist_with_standard() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write a standard chunk (not exact).
        let data_std = vec![0x11u8; 100 * 1024];
        let checksum_std = crc32c::crc32c(&data_std);
        let chunk_std = engine
            .write(b"standard", &data_std, 0, checksum_std)
            .unwrap();
        // Standard path: 100KiB -> next_power_of_two = 128KiB.
        assert_eq!(chunk_std.meta().pos.chunk_size(), Size::kibibyte(128));

        // Write an exact chunk with same data size.
        let data_exact = vec![0x22u8; 100 * 1024];
        let checksum_exact = crc32c::crc32c(&data_exact);
        let chunk_exact = write_exact(&engine, b"exact", &data_exact, 0, checksum_exact).unwrap();
        // Exact path: 100KiB (4K-aligned, stays at 100KiB).
        assert_eq!(chunk_exact.meta().pos.chunk_size(), Size::kibibyte(100));

        // Both should be independently readable.
        let mut buf = vec![0u8; 100 * 1024];
        let c = engine.get(b"standard").unwrap().unwrap();
        c.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&v| v == 0x11));

        let c = engine.get(b"exact").unwrap().unwrap();
        c.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&v| v == 0x22));

        // Used size should include both.
        let used = engine.used_size();
        assert!(used.allocated_size > Size::zero());

        // count_chunk_sizes should include both 128KiB (standard) and 100KiB (exact).
        let sizes = engine.count_chunk_sizes();
        assert!(sizes
            .iter()
            .any(|(s, u)| *s == Size::kibibyte(128) && u.allocated_size > Size::zero()));
        assert!(sizes
            .iter()
            .any(|(s, u)| *s == Size::kibibyte(100) && u.allocated_size > Size::zero()));
    }

    /// Exact size-class: multiple different exact sizes in one engine.
    #[test]
    fn test_exact_chunk_multiple_sizes() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // Write chunks of various non-power-of-two sizes.
        let test_sizes: &[usize] = &[100 * 1024, 200 * 1024, 300 * 1024, 500 * 1024, 700 * 1024];
        for (i, &size) in test_sizes.iter().enumerate() {
            let data = vec![i as u8; size];
            let checksum = crc32c::crc32c(&data);
            let chunk =
                write_exact(&engine, &(i as u32).to_le_bytes(), &data, 0, checksum).unwrap();
            let expected_chunk_size = Size::new((size as u64).div_ceil(4096) * 4096);
            assert_eq!(
                chunk.meta().pos.chunk_size(),
                expected_chunk_size,
                "data_size={size} expected={expected_chunk_size}"
            );
        }

        // Should have 5 exact allocators (none of these sizes are powers of two).
        assert_eq!(engine.allocators.exact.len(), 5);

        // Verify all data is readable.
        for (i, &size) in test_sizes.iter().enumerate() {
            let chunk = engine.get(&(i as u32).to_le_bytes()).unwrap().unwrap();
            assert_eq!(chunk.meta().len as usize, size);
            let mut buf = vec![0u8; size];
            chunk.pread(&mut buf, 0, false).unwrap();
            assert!(buf.iter().all(|&v| v == i as u8));
        }
    }

    /// Exact size-class: concurrent writes to different exact sizes.
    #[test]
    fn test_exact_chunk_concurrent() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let engine_arc = Arc::new(engine);
        let handles: Vec<_> = (0..4u32)
            .map(|thread_id| {
                let engine = engine_arc.clone();
                std::thread::spawn(move || {
                    // Each thread writes 10 chunks of a unique size.
                    let data_size = (100 + thread_id as usize * 50) * 1024;
                    for i in 0u32..10 {
                        let chunk_id = format!("t{thread_id}_c{i}");
                        let data = vec![thread_id as u8; data_size];
                        let checksum = crc32c::crc32c(&data);
                        let chunk = engine
                            .update(
                                chunk_id.as_bytes(),
                                &mut UpdateReq {
                                    checksum,
                                    length: data.len() as _,
                                    offset: 0,
                                    data: data.as_ptr() as u64,
                                    exact_chunk_size: true,
                                    ..Default::default()
                                },
                            )
                            .unwrap();
                        let expected_size = Size::new((data_size as u64).div_ceil(4096) * 4096);
                        assert_eq!(chunk.meta().pos.chunk_size(), expected_size);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        // Should have 4 exact allocators (100K, 150K, 200K, 250K — but 150K rounds to 152K, etc.)
        // 100 KiB, 150 KiB -> 152 KiB, 200 KiB, 250 KiB -> 252 KiB
        // 200 KiB is exact. 100 KiB is exact.
        assert_eq!(engine_arc.allocators.exact.len(), 4);

        // Verify all data.
        for thread_id in 0..4u32 {
            let data_size = (100 + thread_id as usize * 50) * 1024;
            for i in 0u32..10 {
                let chunk_id = format!("t{thread_id}_c{i}");
                let chunk = engine_arc.get(chunk_id.as_bytes()).unwrap().unwrap();
                assert_eq!(chunk.meta().len as usize, data_size);
                let mut buf = vec![0u8; data_size];
                chunk.pread(&mut buf, 0, false).unwrap();
                assert!(buf.iter().all(|&v| v == thread_id as u8));
            }
        }
    }

    /// Exact size-class: move_chunk works correctly.
    #[test]
    fn test_exact_chunk_move() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let data = vec![0xCCu8; 100 * 1024];
        let checksum = crc32c::crc32c(&data);
        let chunk = write_exact(&engine, b"moveme", &data, 0, checksum).unwrap();
        let old_pos = chunk.meta().pos;
        assert_eq!(old_pos.chunk_size(), Size::kibibyte(100));
        drop(chunk);

        // Move the chunk to a new position.
        let new_chunk = engine.move_chunk(b"moveme", None).unwrap().unwrap();
        assert_eq!(new_chunk.meta().pos.chunk_size(), Size::kibibyte(100));
        assert_ne!(new_chunk.meta().pos, old_pos);

        // Data should be intact.
        let mut buf = vec![0u8; 100 * 1024];
        new_chunk.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&v| v == 0xCC));
        assert_eq!(new_chunk.meta().checksum, checksum);
    }

    /// Exact size-class: checksum mismatch error handling.
    #[test]
    fn test_exact_chunk_checksum_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let data = vec![0xAAu8; 100 * 1024];
        let checksum = crc32c::crc32c(&data);

        // Wrong checksum should fail.
        let err = write_exact(&engine, b"bad_cksum", &data, 0, checksum ^ 1).unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch(_)));

        // Correct checksum should succeed.
        write_exact(&engine, b"bad_cksum", &data, 0, checksum).unwrap();
    }

    /// Exact size-class: used_size is correctly tracked.
    #[test]
    fn test_exact_chunk_used_size_tracking() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let size_100k = Size::kibibyte(100);
        let group_size = size_100k * GroupId::COUNT as u64;

        assert_eq!(engine.used_size(), UsedSize::default());

        // Write first chunk -> allocates a group of 256 * 100KiB.
        let data = vec![0u8; 100 * 1024];
        let checksum = crc32c::crc32c(&data);
        write_exact(&engine, b"c1", &data, 0, checksum).unwrap();

        let used = engine.used_size();
        assert_eq!(used.allocated_size, group_size);
        assert_eq!(used.reserved_size, group_size - size_100k);

        // Write second chunk of same size -> same group, one more allocated.
        write_exact(&engine, b"c2", &data, 0, checksum).unwrap();

        let used = engine.used_size();
        assert_eq!(used.allocated_size, group_size);
        assert_eq!(used.reserved_size, group_size - size_100k * 2);

        // Remove both -> reserved goes back to full group size.
        engine.remove(b"c1").unwrap();
        engine.remove(b"c2").unwrap();

        let used = engine.used_size();
        assert_eq!(used.reserved_size, group_size);
    }

    #[test]
    fn test_is_put_replace_existing_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // 1. Write initial chunk with "hello world!" (12 bytes).
        let chunk_id = b"put_chunk";
        let data1 = b"hello world!";
        let checksum1 = crc32c::crc32c(data1);
        let chunk = engine.write(chunk_id, data1, 0, checksum1).unwrap();
        assert_eq!(chunk.meta().len, 12);
        assert_eq!(chunk.meta().chunk_ver, 1);

        // 2. PUT replace with shorter data "hi" (2 bytes).
        let data2 = b"hi";
        let checksum2 = crc32c::crc32c(data2);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    length: data2.len() as _,
                    offset: 0,
                    data: data2.as_ptr() as u64,
                    checksum: checksum2,
                    ..Default::default()
                },
            )
            .unwrap();

        // Verify: length should be 2 (not max(12, 2)), content should be "hi".
        assert_eq!(chunk.meta().len, 2);
        assert_eq!(chunk.meta().chunk_ver, 2);
        assert_eq!(chunk.meta().checksum, checksum2);

        let mut buf = [0u8; 2];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"hi");

        // 3. Re-read from engine cache and verify.
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert_eq!(chunk.meta().len, 2);
        let mut buf = [0u8; 2];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"hi");
    }

    #[test]
    fn test_is_put_replace_with_longer_data() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // 1. Write initial chunk with "ab" (2 bytes).
        let chunk_id = b"put_longer";
        let data1 = b"ab";
        let checksum1 = crc32c::crc32c(data1);
        let chunk = engine.write(chunk_id, data1, 0, checksum1).unwrap();
        assert_eq!(chunk.meta().len, 2);

        // 2. PUT replace with longer data "hello world!!!" (14 bytes).
        let data2 = b"hello world!!!";
        let checksum2 = crc32c::crc32c(data2);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    length: data2.len() as _,
                    offset: 0,
                    data: data2.as_ptr() as u64,
                    checksum: checksum2,
                    ..Default::default()
                },
            )
            .unwrap();

        assert_eq!(chunk.meta().len, 14);
        assert_eq!(chunk.meta().checksum, checksum2);

        let mut buf = [0u8; 14];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"hello world!!!");
    }

    #[test]
    fn test_is_put_on_nonexistent_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // PUT on a chunk that doesn't exist yet — should create it.
        let chunk_id = b"put_new";
        let data = b"brand new data";
        let checksum = crc32c::crc32c(data);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    length: data.len() as _,
                    offset: 0,
                    data: data.as_ptr() as u64,
                    checksum,
                    ..Default::default()
                },
            )
            .unwrap();

        assert_eq!(chunk.meta().len, 14);
        assert_eq!(chunk.meta().checksum, checksum);
        assert_eq!(chunk.meta().chunk_ver, 1);

        let mut buf = [0u8; 14];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"brand new data");
    }

    #[test]
    fn test_is_put_without_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        // 1. Write initial chunk.
        let chunk_id = b"put_no_cksum";
        let data1 = b"initial data here";
        let checksum1 = crc32c::crc32c(data1);
        engine.write(chunk_id, data1, 0, checksum1).unwrap();

        // 2. PUT replace with without_checksum.
        let data2 = b"replaced";
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    without_checksum: true,
                    length: data2.len() as _,
                    offset: 0,
                    data: data2.as_ptr() as u64,
                    ..Default::default()
                },
            )
            .unwrap();

        assert_eq!(chunk.meta().len, 8);
        assert_eq!(chunk.meta().checksum, crc32c::crc32c(data2));

        let mut buf = [0u8; 8];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"replaced");
    }

    #[test]
    fn test_is_put_multiple_replacements() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"put_multi";

        // Perform multiple PUT operations, each replacing the previous content entirely.
        let writes: &[&[u8]] = &[b"first", b"second longer data", b"3rd", b"fourth and final"];
        for (i, data) in writes.iter().enumerate() {
            let checksum = crc32c::crc32c(data);
            let chunk = engine
                .update(
                    chunk_id,
                    &mut UpdateReq {
                        is_put: true,
                        length: data.len() as _,
                        offset: 0,
                        data: data.as_ptr() as u64,
                        checksum,
                        ..Default::default()
                    },
                )
                .unwrap();

            assert_eq!(chunk.meta().len, data.len() as u32);
            assert_eq!(chunk.meta().checksum, checksum);
            assert_eq!(chunk.meta().chunk_ver, (i + 1) as u32);

            let got = engine.get(chunk_id).unwrap().unwrap();
            assert_eq!(got.meta().len, data.len() as u32);
            let mut buf = vec![0u8; data.len()];
            got.pread(&mut buf, 0, false).unwrap();
            assert_eq!(&buf, *data);
        }
    }

    #[test]
    fn test_is_put_with_aligned_data() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"put_aligned";

        // 1. Write initial aligned data.
        let mut data1 = create_aligned_vec(CHUNK_SIZE_SMALL);
        data1.fill(0xAA);
        let checksum1 = crc32c::crc32c(&data1);
        engine.write(chunk_id, &data1, 0, checksum1).unwrap();

        // 2. PUT replace with different aligned data (same size).
        let mut data2 = create_aligned_vec(CHUNK_SIZE_SMALL);
        data2.fill(0xBB);
        let checksum2 = crc32c::crc32c(&data2);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    length: data2.len() as _,
                    offset: 0,
                    data: data2.as_ptr() as u64,
                    checksum: checksum2,
                    ..Default::default()
                },
            )
            .unwrap();

        assert_eq!(chunk.meta().len, data2.len() as u32);
        assert_eq!(chunk.meta().checksum, checksum2);

        let mut buf = create_aligned_vec(CHUNK_SIZE_SMALL);
        chunk.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&b| b == 0xBB));

        // 3. PUT replace with smaller aligned data.
        let smaller_size = Size::from(4096u32);
        let mut data3 = create_aligned_vec(smaller_size);
        data3.fill(0xCC);
        let checksum3 = crc32c::crc32c(&data3);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    length: data3.len() as _,
                    offset: 0,
                    data: data3.as_ptr() as u64,
                    checksum: checksum3,
                    ..Default::default()
                },
            )
            .unwrap();

        assert_eq!(chunk.meta().len, 4096);
        assert_eq!(chunk.meta().checksum, checksum3);

        let mut buf = create_aligned_vec(smaller_size);
        chunk.pread(&mut buf, 0, false).unwrap();
        assert!(buf.iter().all(|&b| b == 0xCC));
    }

    #[test]
    fn test_is_put_default_false() {
        // Verify is_put defaults to false in UpdateReq.
        let req = UpdateReq::default();
        assert!(!req.is_put);

        // Verify normal write (without is_put) preserves old behavior:
        // writing at offset preserves earlier content.
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"default_put";
        let data1 = b"AAAA";
        engine
            .write(chunk_id, data1, 0, crc32c::crc32c(data1))
            .unwrap();

        // Normal write at offset 4 (append) — old content at [0,4) should be preserved.
        let data2 = b"BBBB";
        let chunk = engine
            .write(chunk_id, data2, 4, crc32c::crc32c(data2))
            .unwrap();
        assert_eq!(chunk.meta().len, 8);
        let mut buf = [0u8; 8];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"AAAABBBB");

        // With is_put=true at offset 0, only new data remains.
        let data3 = b"CC";
        let checksum3 = crc32c::crc32c(data3);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    length: data3.len() as _,
                    offset: 0,
                    data: data3.as_ptr() as u64,
                    checksum: checksum3,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(chunk.meta().len, 2);
        let mut buf = [0u8; 2];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf, b"CC");
    }

    #[test]
    fn test_is_put_persists_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        // 1. Write initial data and PUT replace.
        {
            let engine = Engine::open(&config).unwrap();
            let data1 = b"original long data here";
            engine
                .write(b"persist", data1, 0, crc32c::crc32c(data1))
                .unwrap();

            let data2 = b"short";
            let checksum2 = crc32c::crc32c(data2);
            engine
                .update(
                    b"persist",
                    &mut UpdateReq {
                        is_put: true,
                        length: data2.len() as _,
                        offset: 0,
                        data: data2.as_ptr() as u64,
                        checksum: checksum2,
                        ..Default::default()
                    },
                )
                .unwrap();
        }

        // 2. Reopen engine and verify data persisted.
        {
            let config = EngineConfig {
                path: dir.path().into(),
                create: false,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();
            let chunk = engine.get(b"persist").unwrap().unwrap();
            assert_eq!(chunk.meta().len, 5);
            assert_eq!(chunk.meta().checksum, crc32c::crc32c(b"short"));
            let mut buf = [0u8; 5];
            chunk.pread(&mut buf, 0, false).unwrap();
            assert_eq!(&buf, b"short");
        }
    }

    #[test]
    fn test_is_put_checksum_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"put_cksum_err";
        let data1 = b"some data";
        engine
            .write(chunk_id, data1, 0, crc32c::crc32c(data1))
            .unwrap();

        // PUT with wrong checksum should fail.
        let data2 = b"new data";
        let wrong_checksum = 0xDEADBEEF;
        let result = engine.update(
            chunk_id,
            &mut UpdateReq {
                is_put: true,
                length: data2.len() as _,
                offset: 0,
                data: data2.as_ptr() as u64,
                checksum: wrong_checksum,
                ..Default::default()
            },
        );
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::ChecksumMismatch(_)));

        // Verify original data is intact.
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert_eq!(chunk.meta().len, 9);
    }

    #[test]
    fn test_is_put_with_nonzero_offset() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"put_offset";

        // 1. Write initial chunk: "AAAAAAAAAAAA" (12 bytes).
        let data1 = b"AAAAAAAAAAAA";
        engine
            .write(chunk_id, data1, 0, crc32c::crc32c(data1))
            .unwrap();

        // 2. PUT with offset=4 and data "BBBB" (4 bytes).
        //    Expected result: [0x00 * 4] + "BBBB", total length = 8.
        //    The old content "AAAA..." is NOT preserved — [0, offset) is zero-filled.
        let data2 = b"BBBB";
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    without_checksum: true,
                    length: data2.len() as _,
                    offset: 4,
                    data: data2.as_ptr() as u64,
                    ..Default::default()
                },
            )
            .unwrap();

        // Length is offset + data.len() = 4 + 4 = 8, NOT max(12, 8).
        assert_eq!(chunk.meta().len, 8);

        let mut buf = [0u8; 8];
        chunk.pread(&mut buf, 0, false).unwrap();
        // [0, 4) should be zeros (not old "AAAA"), [4, 8) should be "BBBB".
        assert_eq!(&buf[..4], &[0u8; 4]);
        assert_eq!(&buf[4..], b"BBBB");
        assert_eq!(chunk.meta().checksum, crc32c::crc32c(&buf));

        // 3. Verify re-read from engine.
        let chunk = engine.get(chunk_id).unwrap().unwrap();
        assert_eq!(chunk.meta().len, 8);
        let mut buf = [0u8; 8];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf[..4], &[0u8; 4]);
        assert_eq!(&buf[4..], b"BBBB");

        // 4. Contrast with normal write (is_put=false) at offset — old content preserved.
        //    First reset with a PUT.
        let data3 = b"CCCCCCCCCCCC";
        engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_put: true,
                    without_checksum: true,
                    length: data3.len() as _,
                    offset: 0,
                    data: data3.as_ptr() as u64,
                    ..Default::default()
                },
            )
            .unwrap();

        //    Normal write at offset 4: old [0,4) "CCCC" should be preserved.
        let data4 = b"DDDD";
        let chunk = engine
            .write(chunk_id, data4, 4, crc32c::crc32c(data4))
            .unwrap();
        assert_eq!(chunk.meta().len, 12); // max(12, 4+4) = 12
        let mut buf = [0u8; 8];
        chunk.pread(&mut buf, 0, false).unwrap();
        assert_eq!(&buf[..4], b"CCCC"); // old content preserved
        assert_eq!(&buf[4..], b"DDDD");
    }

    /// Test that UpdateReq.access_timestamp overrides the default wall-clock timestamp.
    #[test]
    fn test_engine_write_with_access_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"ts_chunk";
        let data = b"hello";
        let checksum = crc32c::crc32c(data);

        // Write a new chunk with a specific access_timestamp.
        let requested_ts = AccessTimestamp::new(1000, 2000);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum,
                    length: data.len() as _,
                    data: data.as_ptr() as u64,
                    access_timestamp: requested_ts.as_u64(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(chunk.meta().access_timestamp, requested_ts);

        // Overwrite with a newer primary_ts but older secondary_ts.
        // Result should be component-wise max.
        let ts2 = AccessTimestamp::new(3000, 500);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum,
                    length: data.len() as _,
                    data: data.as_ptr() as u64,
                    access_timestamp: ts2.as_u64(),
                    ..Default::default()
                },
            )
            .unwrap();
        // primary_ts = max(1000, 3000) = 3000
        // secondary_ts = max(2000, 500) = 2000
        assert_eq!(
            chunk.meta().access_timestamp,
            AccessTimestamp::new(3000, 2000)
        );

        // Write with access_timestamp = 0 should use wall-clock time, which
        // is larger than both 3000 and 2000 (current epoch seconds).
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum,
                    length: data.len() as _,
                    data: data.as_ptr() as u64,
                    access_timestamp: 0,
                    ..Default::default()
                },
            )
            .unwrap();
        let ts = chunk.meta().access_timestamp;
        assert!(ts.primary_ts() > 3000);
        assert!(ts.secondary_ts() > 2000);
    }

    /// Test that syncing writes also respect the access_timestamp field.
    #[test]
    fn test_engine_syncing_write_with_access_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let chunk_id = b"sync_ts";
        let data = create_aligned_vec(CHUNK_SIZE_SMALL);
        let checksum = crc32c::crc32c(&data);

        // First write to create the chunk.
        let ts1 = AccessTimestamp::new(5000, 6000);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    checksum,
                    length: data.len() as _,
                    data: data.as_ptr() as u64,
                    access_timestamp: ts1.as_u64(),
                    update_ver: 1,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(chunk.meta().access_timestamp, ts1);

        // Syncing write with a different access_timestamp: component-wise max.
        let ts2 = AccessTimestamp::new(4000, 7000);
        let chunk = engine
            .update(
                chunk_id,
                &mut UpdateReq {
                    is_syncing: true,
                    checksum,
                    length: data.len() as _,
                    data: data.as_ptr() as u64,
                    access_timestamp: ts2.as_u64(),
                    update_ver: 2,
                    ..Default::default()
                },
            )
            .unwrap();
        // primary_ts = max(5000, 4000) = 5000
        // secondary_ts = max(6000, 7000) = 7000
        assert_eq!(
            chunk.meta().access_timestamp,
            AccessTimestamp::new(5000, 7000)
        );
    }

    #[test]
    fn test_set_meta_cache_max_size() {
        let dir = tempfile::tempdir().unwrap();
        let data = create_aligned_vec(CHUNK_SIZE_SMALL);
        let checksum = crc32c::crc32c(&data);

        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            meta_cache_max_size: 1,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let n = 512;
        for i in 0..n {
            engine
                .write(&(i as u64).to_le_bytes(), &data, 0, checksum)
                .unwrap();
        }
        assert!(engine.meta_cache_len() < n);

        engine.set_meta_cache_max_size((n * 2) as u64);

        for i in 0..n {
            engine
                .write(&((i + n) as u64).to_le_bytes(), &data, 0, checksum)
                .unwrap();
        }
        assert!(engine.meta_cache_len() > n);

        assert!(engine.get(&0_u64.to_le_bytes()).unwrap().is_some());
        assert!(engine
            .get(&((2 * n - 1) as u64).to_le_bytes())
            .unwrap()
            .is_some());
    }

    #[test]
    fn test_batch_remove_by_prefix() {
        let prefixes: [[u8; 2]; 4] = [[0x00, 0x00], [0x00, 0x01], [0x01, 0x00], [0x01, 0x01]];
        let chunks_per_prefix = 10u32;

        // Test removing each prefix independently. Each iteration creates a
        // fresh engine with all 4 prefixes, removes one, and verifies the rest.
        for target_idx in 0..prefixes.len() {
            let dir = tempfile::tempdir().unwrap();
            let config = EngineConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();

            // Write chunks: key = prefix ++ index (4 bytes LE).
            for prefix in &prefixes {
                for i in 0..chunks_per_prefix {
                    let mut chunk_id = Vec::from(prefix.as_slice());
                    chunk_id.extend_from_slice(&i.to_le_bytes());
                    engine.write(&chunk_id, &[], 0, 0).unwrap();
                }
            }

            // Verify all 40 chunks exist.
            let total = prefixes.len() as u32 * chunks_per_prefix;
            let all = engine.query_all_chunks(&[]).unwrap();
            assert_eq!(all.len(), total as usize);

            // Remove the target prefix.
            let target_prefix = &prefixes[target_idx];
            let removed = engine
                .batch_remove(target_prefix.as_slice(), u64::MAX)
                .unwrap();
            assert_eq!(removed, chunks_per_prefix as u64);

            // Verify chunks with the target prefix are gone.
            for i in 0..chunks_per_prefix {
                let mut chunk_id = Vec::from(target_prefix.as_slice());
                chunk_id.extend_from_slice(&i.to_le_bytes());
                assert!(
                    engine.get(&chunk_id).unwrap().is_none(),
                    "prefix {:?} chunk {} should have been removed",
                    target_prefix,
                    i
                );
            }

            // Verify all other prefixes still have their chunks intact.
            for (idx, prefix) in prefixes.iter().enumerate() {
                if idx == target_idx {
                    continue;
                }
                for i in 0..chunks_per_prefix {
                    let mut chunk_id = Vec::from(prefix.as_slice());
                    chunk_id.extend_from_slice(&i.to_le_bytes());
                    assert!(
                        engine.get(&chunk_id).unwrap().is_some(),
                        "prefix {:?} chunk {} should still exist (removed prefix {:?})",
                        prefix,
                        i,
                        target_prefix
                    );
                }
            }

            // Verify total count.
            let remaining = engine.query_all_chunks(&[]).unwrap();
            assert_eq!(remaining.len(), (total - chunks_per_prefix) as usize);
        }
    }

    fn persist_uncommitted_update(
        engine: &Engine,
        chunk_id: &[u8],
        data: &[u8],
        offset: u32,
        is_remove: bool,
    ) -> WritingChunk {
        let mut req = UpdateReq {
            offset,
            length: data.len() as _,
            data: data.as_ptr() as _,
            checksum: if is_remove { 0 } else { crc32c::crc32c(data) },
            is_remove,
            ..Default::default()
        };
        let chunk = engine.update_chunk(chunk_id, &mut req).unwrap();
        engine
            .persist_chunks(&[&chunk], true, &mut Default::default())
            .unwrap();
        chunk
    }

    fn assert_chunk_bytes(chunk: &Chunk, expected: &[u8]) {
        assert_eq!(chunk.meta().len as usize, expected.len());
        let mut actual = vec![0u8; expected.len()];
        chunk.pread(&mut actual, 0, false).unwrap();
        assert_eq!(actual, expected);
    }

    fn check_batch_remove_cleans_uncommitted_chunks(reopen_before_remove: bool) {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 2,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let payload = b"committed-payload";
        let overwrite_data = b"aborted-overwrite-payload";
        let append_tail = b"-aborted-tail";
        let new_data = b"uncommitted-new-chunk";
        let sibling_data = b"sibling-uncommitted-chunk";

        let a_committed: &[u8] = b"a:committed";
        let a_new: &[u8] = b"a:new";
        let a_overwrite: &[u8] = b"a:overwrite";
        let a_append: &[u8] = b"a:append";
        let a_pending_rm: &[u8] = b"a:pending_rm";
        let b_committed: &[u8] = b"b:committed";
        let b_new: &[u8] = b"b:new";

        // Committed chunks in target and sibling namespaces.
        for chunk_id in [
            a_committed,
            a_overwrite,
            a_append,
            a_pending_rm,
            b_committed,
        ] {
            engine
                .write(chunk_id, payload, 0, crc32c::crc32c(payload))
                .unwrap();
        }

        // Persisted but uncommitted writes/removes dropped without committing.
        drop(persist_uncommitted_update(
            &engine, a_new, new_data, 0, false,
        ));
        drop(persist_uncommitted_update(
            &engine,
            a_overwrite,
            overwrite_data,
            0,
            false,
        ));
        drop(persist_uncommitted_update(
            &engine,
            a_append,
            append_tail,
            payload.len() as u32,
            false,
        ));
        drop(persist_uncommitted_update(
            &engine,
            a_pending_rm,
            &[],
            0,
            true,
        ));
        drop(persist_uncommitted_update(
            &engine,
            b_new,
            sibling_data,
            0,
            false,
        ));

        let engine = if reopen_before_remove {
            drop(engine);
            Engine::open(&config).unwrap()
        } else {
            engine
        };

        assert_eq!(engine.query_uncommitted_chunks(b"a:").unwrap().len(), 4);
        assert_eq!(engine.batch_remove(b"a:", u64::MAX).unwrap(), 5);
        assert!(!engine.writing_list.contains_key(b"a:".as_slice()));
        assert!(engine.query_uncommitted_chunks(b"a:").unwrap().is_empty());
        assert!(engine
            .handle_uncommitted_chunks(b"a:", 9)
            .unwrap()
            .is_empty());

        // Reopen and verify no removed uncommitted chunks survive in RocksDB or resurrect.
        drop(engine);
        let engine = Engine::open(&config).unwrap();
        assert!(engine.query_uncommitted_chunks(b"a:").unwrap().is_empty());
        assert!(engine
            .handle_uncommitted_chunks(b"a:", 10)
            .unwrap()
            .is_empty());
        for chunk_id in [a_committed, a_new, a_overwrite, a_append, a_pending_rm] {
            assert!(
                engine.get(chunk_id).unwrap().is_none(),
                "chunk {:?} resurrected after reopen",
                std::str::from_utf8(chunk_id)
            );
        }
        assert!(engine.query_all_chunks(b"a:").unwrap().is_empty());
        assert_eq!(engine.meta_store.query_used_size(b"a:").unwrap(), 0);

        // Sibling namespace must be completely untouched (committed + uncommitted).
        assert_chunk_bytes(&engine.get(b_committed).unwrap().unwrap(), payload);
        let b_uncommitted = engine.query_uncommitted_chunks(b"b:").unwrap();
        assert_eq!(b_uncommitted.len(), 1);
        assert_eq!(b_uncommitted[0].0.as_ref(), b_new);
        engine.handle_uncommitted_chunks(b"b:", 11).unwrap();
        assert_chunk_bytes(&engine.get(b_new).unwrap().unwrap(), sibling_data);
    }

    #[test]
    fn test_batch_remove_cleans_aborted_uncommitted_chunks() {
        check_batch_remove_cleans_uncommitted_chunks(false);
    }

    #[test]
    fn test_batch_remove_cleans_reopened_uncommitted_chunks() {
        check_batch_remove_cleans_uncommitted_chunks(true);
    }

    #[test]
    fn test_batch_remove_rejects_active_inline_write_beyond_limit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 2,
            ..Default::default()
        })
        .unwrap();
        drop(persist_uncommitted_update(
            &engine, b"p:a", b"first", 0, false,
        ));
        let data = [207u8; 8192];
        let mut req = UpdateReq {
            data: data.as_ptr() as _,
            length: data.len() as _,
            inline_chunk: true,
            without_checksum: true,
            ..Default::default()
        };
        let active = engine.update_chunk(b"p:z", &mut req).unwrap();
        engine
            .persist_chunks(&[&active], true, &mut Default::default())
            .unwrap();

        // The limit bounds selection, but the active-write check covers the whole prefix.
        assert_eq!(
            engine.batch_remove(b"p:", 1),
            Err(Error::InvalidArg(format!(
                "chunk {} is in writing",
                hex::encode_upper(b"p:z")
            )))
        );
        assert_eq!(engine.query_uncommitted_chunks(b"p:").unwrap().len(), 2);
        engine.commit_chunk(active, true).unwrap();
    }

    #[test]
    fn test_batch_remove_counts_overlapping_pending_ids_once() {
        // The committed ID can be inside or outside the first two pending IDs.
        for (committed, remaining) in [(b"p:a", b"p:z"), (b"p:z", b"p:b")] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = EngineConfig {
                path: dir.path().into(),
                create: true,
                prefix_len: 2,
                ..Default::default()
            };
            let engine = Engine::open(&config).unwrap();
            engine
                .write(committed, b"old", 0, crc32c::crc32c(b"old"))
                .unwrap();
            for id in [b"p:z", b"p:b", b"p:a"] {
                drop(persist_uncommitted_update(&engine, id, b"new", 0, false));
            }
            let candidates = engine.collect_aborted_chunk_ids(b"p:", 2).unwrap();
            assert_eq!(candidates.len(), 2);
            assert!(!candidates.contains(b"p:z".as_slice()));
            assert_eq!(engine.batch_remove(b"p:", 2).unwrap(), 2);
            assert!(engine.get(committed).unwrap().is_none());
            let pending = engine.query_uncommitted_chunks(b"p:").unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].0.as_slice(), remaining);
            assert_eq!(engine.used_size().position_count, 1);
            drop(engine);

            config.create = false;
            let engine = Engine::open(&config).unwrap();
            let recovered = engine.handle_uncommitted_chunks(b"p:", 1).unwrap();
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].0.as_slice(), remaining);
        }
    }

    #[test]
    fn test_batch_remove_rejects_active_write_and_handles_subprefix_and_pagination() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        };
        let engine = Engine::open(&config).unwrap();

        let p_committed: &[u8] = b"p/committed";
        let p_active: &[u8] = b"p/active";
        let p_sub_uncommitted: &[u8] = b"p/sub/uncommitted";
        let q_active: &[u8] = b"q/active";
        let data = b"payload";
        let crc = crc32c::crc32c(data);

        engine.write(p_committed, data, 0, crc).unwrap();
        let active_p = persist_uncommitted_update(&engine, p_active, data, 0, false);
        drop(persist_uncommitted_update(
            &engine,
            p_sub_uncommitted,
            data,
            0,
            false,
        ));
        let active_q = persist_uncommitted_update(&engine, q_active, data, 0, false);

        // Active in-flight write in target prefix must be rejected without mutating state.
        assert!(matches!(
            engine.batch_remove(b"p", u64::MAX),
            Err(Error::InvalidArg(_))
        ));
        assert!(engine.get(p_committed).unwrap().is_some());

        // max_count == 0 is a no-op.
        assert_eq!(engine.batch_remove(b"p", 0).unwrap(), 0);

        // Sub-prefix removal does not collide with active write outside that sub-prefix.
        assert_eq!(engine.batch_remove(b"p/sub/", u64::MAX).unwrap(), 1);
        assert!(engine.get(p_committed).unwrap().is_some());

        // Abort active_p while keeping active_q alive in sibling namespace.
        drop(active_p);

        // Paginated removal with max_count == 1 removes committed then uncommitted-only chunk.
        assert_eq!(engine.batch_remove(b"p", 1).unwrap(), 1);
        assert_eq!(engine.batch_remove(b"p", 1).unwrap(), 1);
        assert_eq!(engine.batch_remove(b"p", 1).unwrap(), 0);
        assert!(engine.query_all_chunks(b"p").unwrap().is_empty());
        assert!(engine.query_uncommitted_chunks(b"p").unwrap().is_empty());

        // Sibling active write must still commit cleanly.
        let committed_q = engine.commit_chunk(active_q, true).unwrap();
        assert_chunk_bytes(&committed_q, data);
        drop(committed_q);

        // Empty prefix (shorter than prefix_len) cleans committed + uncommitted across all namespaces.
        drop(persist_uncommitted_update(
            &engine,
            b"r/uncommitted",
            data,
            0,
            false,
        ));
        assert_eq!(engine.batch_remove([], u64::MAX).unwrap(), 2);
        assert!(engine.query_uncommitted_chunks(b"r").unwrap().is_empty());
        assert!(engine.query_all_chunks(b"q").unwrap().is_empty());
        assert_eq!(engine.used_size().position_count, 0);
        assert_eq!(engine.used_size().position_rc, 0);
    }
}
