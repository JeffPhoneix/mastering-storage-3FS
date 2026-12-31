// 脏标记写入和清理共享一个原子代号，用统一的顺序划分同步范围。
use std::sync::atomic::{AtomicU64, Ordering};
// 线程内复用序列化缓冲，恢复时另用哈希表检查同批位置冲突。
use std::{cell::RefCell, collections::HashMap, ops::DerefMut};
// 用反序包装把最大堆变成按块标识选最小值的归并堆。
use std::{cmp::Reverse, collections::BinaryHeap};

// 块布局、键编码和错误类型由块引擎统一提供。
use super::super::*;
// 元数据批次在普通写批之外还按命名空间累计容量变化。
use super::MetaBatch;
// 访问记录和容量等定长值按小端格式存取。
use byteorder::{ByteOrder, LittleEndian};
// 块元数据和位图操作数沿用引擎的序列化协议。
use derse::{Deserialize, DownwardBytes, Serialize};

// 打开元数据库时同时确定底层选项和块标识的切分位置。
#[derive(Debug, Default, Clone)]
pub struct MetaStoreConfig {
    // 数据库路径、只读模式及统计选项随配置传给底层。
    pub rocksdb: RocksDBConfig,
    // 命名空间占块标识开头的字节数，零表示所有块共用空前缀。
    pub prefix_len: usize,
}

// 恢复结果依次持有完整标识、待提交元数据、独立预留位置和删除意图，供引擎重建在写表。
/// Pending chunk ID, metadata, independently reserved positions, and remove flag.
pub type UncommittedChunkReservation = (Bytes, ChunkMeta, Vec<Position>, bool);

// 每个实例管理一个库的已提交记录、辅助索引和重启恢复标记。
pub struct MetaStore {
    // 迭代器借用此句柄，不能在数据库释放后继续读取。
    rocksdb: RocksDB,
    // 保存打开时的配置副本，后续构键和拆键须使用相同的前缀长度。
    config: MetaStoreConfig,
    // 写入方读取当前代号，清理方原子递增后只删除旧代及更早的标记。
    dirty_epoch: AtomicU64,
}

// 普通路径负责升级格式，离线检查路径保留库内原始编码。
impl MetaStore {
    // 每个线程单独持有缓冲，多个元数据库实例在同一线程复用它。
    thread_local! {
        // 初始预留 1 MiB，编码闭包返回后在归还可变借用前清空。
        static BYTES: RefCell<DownwardBytes> = RefCell::new(DownwardBytes::with_capacity(Size::MB.into()));
    }

    // 正常打开须先完成格式迁移，再确定本次运行可用的脏标记代号。
    pub fn open(config: &MetaStoreConfig) -> Result<Self> {
        // 注册元数据合并操作，使组位图和已用容量的增量能在读取时归并。
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config.rocksdb)?;

        // 在交给引擎共享前独占实例，初始化失败时局部句柄随返回释放。
        let mut this = MetaStore {
            rocksdb,
            // 复制配置以解除实例对调用方配置生命周期的依赖。
            config: config.clone(),
            // 先用首代占位，稍后扫描已有标记确定实际起点。
            dirty_epoch: AtomicU64::new(1),
        };

        // 先验证旧键能按新格式解释，迁移失败时不交出半初始化实例。
        this.upgrade_version()?;
        // 从库内残留的最大代号继续，避免新写与旧标记重名。
        this.init_dirty_epoch()?;

        // 此时引擎才能按当前键格式恢复未提交位置。
        Ok(this)
    }

    // 离线检查允许保留旧版本，调用方须按读出的版本选择解码方式。
    /// Open a read-only store for offline inspection without upgrading it.
    ///
    /// This accepts V0..V3 and V6/V7 databases in read-only mode.
    /// Callers must decode keys according to [`MetaStore::get_version`]:
    /// V0..V3 metadata keys use the all-complemented codec
    /// (`MetaKey::parse_v3_chunk_meta_key`); V6/V7 use the mixed codec.
    /// On a legacy database, use the returned store only for inspection.
    pub fn open_for_inspection(config: &MetaStoreConfig) -> Result<Self> {
        // 检查入口只接受显式只读配置，在打开文件前拒绝可写请求。
        if !config.rocksdb.read_only {
            return Err(Error::InvalidArg(
                "inspection requires a read-only metadata store".into(),
            ));
        }
        // 即使只读也要注册合并操作，才能解释尚未合并的增量。
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config.rocksdb)?;
        // 构造检查用实例，跳过正常打开路径的所有升级写入。
        let mut this = MetaStore {
            rocksdb,
            config: config.clone(),
            // 只读实例也从库内恢复代号，初值仅用于完成构造。
            dirty_epoch: AtomicU64::new(1),
        };
        // 版本键缺失按最早的零版解释，读取错误直接上返。
        let version = this.get_version()?;
        // 未知版本的键布局无法判定，不能按当前规则猜测解码。
        if !Self::is_supported_version(version) {
            return Err(Error::MetaError(format!(
                "database version {version} is not supported for inspection"
            )));
        }
        // 检查配置与库内命名空间宽度是否一致，避免错读编码标志位。
        this.validate_format_prefix_len(version)?;
        // 扫描已有脏标记只更新内存状态，不向检查库写入。
        this.init_dirty_epoch()?;
        Ok(this)
    }

    // 离线工具用此判断选择旧版逐字节取反的解码器。
    /// Whether `version` stores metadata keys with the legacy V0..V3
    /// all-complemented chunk-ID codec.
    pub fn uses_v3_chunk_id_keys(version: u8) -> bool {
        // 零至三版均沿用旧编码，返回假仍需另外确认版本受支持。
        version <= Self::V3_FRAGMENT_CHECKSUMS_BACKFILL
    }

    // 取本库两次采样之间的点查次数和累计微秒数。
    /// Number of point lookups and their total microseconds since this metadata DB's
    /// previous sample.
    pub fn take_rocksdb_db_get_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.rocksdb.take_db_get_count_micros()
    }

    // 取迭代器重新定位的次数和耗时，顺序前进不算一次定位。
    /// Number of iterator seeks and their total microseconds since this metadata DB's
    /// previous sample.
    pub fn take_rocksdb_db_seek_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.rocksdb.take_db_seek_count_micros()
    }

    // 读取本采样间隔内由块缓存直接满足的请求次数。
    /// Block cache hit count since this metadata DB's previous sample.
    pub fn take_rocksdb_block_cache_hit_count(&self) -> u64 {
        self.rocksdb.take_block_cache_hit_count()
    }

    // 读取同期块缓存未命中次数，可与命中增量一起计算比例。
    /// Block cache miss count since this metadata DB's previous sample.
    pub fn take_rocksdb_block_cache_miss_count(&self) -> u64 {
        self.rocksdb.take_block_cache_miss_count()
    }

    // 取数据库写入字节增量，统计范围与块数据文件分开。
    /// Write bytes since this metadata DB's previous sample.
    pub fn take_rocksdb_db_write_bytes(&self) -> u64 {
        self.rocksdb.take_db_write_bytes()
    }

    // 取数据库写调用次数及总耗时，一个批次可包含多条键操作。
    /// `DB::Write` count and microseconds since this metadata DB's previous sample.
    pub fn take_rocksdb_db_write_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.rocksdb.take_db_write_count_micros()
    }

    // 单独统计预写日志同步次数和耗时，单位为微秒。
    /// WAL fdatasync count and microseconds since this metadata DB's previous sample.
    pub fn take_rocksdb_wal_sync_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.rocksdb.take_wal_sync_count_micros()
    }

    // 读取当前等待刷盘的不可变内存表数量，这是瞬时值。
    /// Immutable memtables waiting to be flushed, current value.
    pub fn rocksdb_immutable_memtable_count(&self) -> u64 {
        self.rocksdb.immutable_memtable_count()
    }

    // 取内存表刷盘产生的写入字节增量。
    /// Flush write bytes since this metadata DB's previous flush sample.
    pub fn take_rocksdb_flush_write_bytes(&self) -> u64 {
        self.rocksdb.take_flush_write_bytes()
    }

    // 返回当前第零层文件数，连续采样无需相减。
    /// Files in level 0, current value.
    pub fn rocksdb_level0_file_count(&self) -> u64 {
        self.rocksdb.level0_file_count()
    }

    // 取后台压实重写的字节增量，与内存表刷盘分开计量。
    /// Compaction write bytes since this metadata DB's previous compaction sample.
    pub fn take_rocksdb_compaction_write_bytes(&self) -> u64 {
        self.rocksdb.take_compaction_write_bytes()
    }

    // 取写入受阻的累计微秒增量，用于观察数据库写压力。
    /// Write stall microseconds since this metadata DB's previous sample.
    pub fn take_rocksdb_stall_micros(&self) -> u64 {
        self.rocksdb.take_stall_micros()
    }

    // 将采样详细程度的变更传给当前数据库的统计对象。
    pub fn set_rocksdb_stats_level(&self, rocksdb_stats_level: StatsLevel) {
        self.rocksdb.set_stats_level(rocksdb_stats_level)
    }

    // 引擎缓存未命中时读取已提交版本，再用独立访问记录补齐统计。
    pub fn get_chunk_meta(&self, chunk_id: &[u8]) -> Result<Option<ChunkMeta>> {
        // 前缀后的首字节决定其余标识字节采用哪种编码。
        let chunk_meta_key = MetaKey::chunk_meta_key(chunk_id, self.config.prefix_len);
        // 借用数据库固定住的值完成解码，底层读错与键不存在分开返回。
        let value = self.rocksdb.get(chunk_meta_key)?;

        // 仅主记录存在时才查访问键，孤立的访问统计不能证明块存在。
        if let Some(value) = value {
            // 解码失败返回序列化错误，错误文本最多展示原值的前 64 字节。
            let mut meta = ChunkMeta::deserialize(value.as_ref()).map_err(|e| {
                Error::deserialize_err("ChunkMeta", "get_chunk_meta", value.as_ref(), e)
            })?;
            // Load access_timestamp and access_count from the separate prefix and take the max.
            // 两次独立点查未绑定同一迭代器快照，访问记录可能更新得更晚。
            let (access_ts, access_count) = self.get_access_timestamp(chunk_id)?;
            // 按打包整数整体取大，先比较高位主时间，再比较低位次时间。
            if access_ts > meta.access_timestamp {
                // 只替换返回对象中的时间，本次点查不会改写数据库。
                meta.access_timestamp = access_ts;
            }
            // 次数独立取大，即使时间未更新也可补上更高计数。
            if access_count > meta.access_count {
                // 覆盖为较大的累计值，避免两份统计重复相加。
                meta.access_count = access_count;
            }
            // 返回拥有自身数据的元信息，缓存层据此引用已持久化位置。
            Ok(Some(meta))
        } else {
            // 调用方可据此区分缺块和读取失败。
            Ok(None)
        }
    }

    // 在建立视图和消费视图时统一检查同步分页参数。
    pub(crate) fn validate_sync_chunk_page(
        &self,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        upper_bound: &SyncChunkBoundary,
        max_committed: u64,
    ) -> Result<()> {
        // 同步边界不含命名空间，必须先核对调用方单独给出的前缀宽度。
        self.check_prefix(prefix)?;
        // 页容量为零会让首条记录反复成为下一页起点，无法推进。
        if max_committed == 0 {
            return Err(Error::InvalidArg("max_committed must be positive".into()));
        }
        // 按编码扫描顺序比较哨兵和实际标识，允许两端相等的空页。
        if begin > upper_bound {
            return Err(Error::InvalidArg(
                "sync page begin must not follow upper_bound in scan order".into(),
            ));
        }
        Ok(())
    }

    // 引擎复制在写项后仍持有分片锁，直到这里定位完毕，提交方才能撤下对应的在写项。
    /// Establish the committed read view while the caller holds the prefix's
    /// writing-list lock. Seeking here also covers iterators that acquire their
    /// implicit snapshot lazily on their first seek.
    pub(crate) fn sync_chunk_iterator(
        &self,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        max_committed: u64,
    ) -> Result<RocksDBIterator<'_>> {
        // 引擎已排除空区间，以起始哨兵开页时从命名空间首键开始。
        let mut chunk_id = Bytes::from(prefix);
        // 具体边界携带去掉前缀的原始字节，空标识也属于具体边界。
        if let SyncChunkBoundary::ChunkId(id) = begin {
            // 拼回完整标识后才能按配置定位编码标志位。
            chunk_id.extend_from_slice(id);
        }
        // 在调用方释放分片锁前完成首次定位，使后续扫描沿用此视图。
        self.chunk_meta_iterator(&chunk_id, max_committed)
    }

    // 创建借用当前库的主记录游标并定位到包含下界的位置。
    pub(crate) fn chunk_meta_iterator(
        &self,
        begin: &[u8],
        max_count: u64,
    ) -> Result<RocksDBIterator<'_>> {
        // 数量只用于选择预读策略，实际页长由扫描循环限制。
        let mut it = self.iterator_with_max_count(max_count);
        // 定位到首个不小于目标的编码键，目标已删除时可从下一键继续。
        it.seek(MetaKey::chunk_meta_key(begin, self.config.prefix_len))?;
        Ok(it)
    }

    // 从已定位的视图提取同步所需字段，把首个未收录的标识留作续页边界。
    /// Scan an already positioned committed view, projecting each record before
    /// retaining it. The next record after the limit supplies only the boundary;
    /// its metadata is left for the next page. No access metadata is read.
    pub(crate) fn query_sync_chunk_page_from_iterator(
        &self,
        it: &mut RocksDBIterator<'_>,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        upper_bound: &SyncChunkBoundary,
        max_committed: u64,
    ) -> Result<SyncChunkPage> {
        // 此处只校验范围和限额，游标位置依赖调用方先前的定位。
        self.validate_sync_chunk_page(prefix, begin, upper_bound, max_committed)?;
        // 默认覆盖整个请求区间，只有发现额外记录时才收窄。
        let mut page = SyncChunkPage {
            // 页内只保存去前缀标识和同步摘要，不保留完整布局。
            entries: Vec::new(),
            // 没有更多记录时仍覆盖到请求上界，供引擎筛选在写项。
            covered_end: upper_bound.clone(),
            // 正好装满但没有后继记录时也算到达上界。
            reached_upper_bound: true,
        };
        // 半开区间两端相等时无需读取当前位置的键值。
        if begin == upper_bound {
            // 空页也要传播游标错误，避免把读失败报告为扫描完成。
            it.status()?;
            return Ok(page);
        }

        // 编码前缀同时限定主记录类型和命名空间。
        let prefix_key = MetaKey::chunk_meta_key(prefix, self.config.prefix_len);
        // 配额只限制已提交记录，合并页内不同标识的在写项后总条数可能超过配额。
        let mut committed_count = 0;
        // 逐条前进到命名空间末尾、排他上界或首条超额记录。
        while it.valid() {
            // 有效游标缺键属于元数据错误，不能据此缩短页面。
            let key = it
                .key()
                .ok_or_else(|| Error::MetaError("sync iterator has no key".into()))?;
            // 离开连续的前缀区间后不再解析其他命名空间的记录。
            if !key.starts_with(prefix_key.as_ref()) {
                break;
            }
            // 先用完整前缀宽度还原逻辑标识，再截取副本间可比较的部分。
            let chunk_id = MetaKey::parse_chunk_meta_key(key, self.config.prefix_len);
            // 复制后缀供返回页持有，游标前进后仍然有效。
            let id = Bytes::from(&chunk_id[prefix.len()..]);
            // 具体上界需要按同步顺序比较，结束哨兵则覆盖整个剩余前缀。
            if let SyncChunkBoundary::ChunkId(upper_id) = upper_bound {
                // 等于上界的记录也排除，先判范围再判限额可避免多报一页。
                if !compare_sync_chunk_ids(&id, upper_id).is_lt() {
                    break;
                }
            }
            // 超额记录只需读取键，本页无需解码它的值。
            if committed_count == max_committed {
                // 下一页从该标识开始，本页合并在写项也必须止于它之前。
                page.covered_end = SyncChunkBoundary::ChunkId(id);
                // 通知调用方仍有未覆盖区间。
                page.reached_upper_bound = false;
                break;
            }
            // 仅对本页收录的键要求值存在，缺值要中止整页。
            let value = it
                .value()
                .ok_or_else(|| Error::MetaError("sync iterator has no value".into()))?;
            // 本页任一值解码失败就返回错误，调用方拿不到可用于续页的终点。
            let meta = ChunkMeta::deserialize(value).map_err(|e| {
                Error::deserialize_err("ChunkMeta", "query_sync_chunk_page", value, e)
            })?;
            // 只提取链版本、块版本、校验和及未提交标志，无需查询访问统计。
            page.entries.push((id, SyncChunkMeta::from(&meta)));
            // 成功附加摘要后才消耗一个名额。
            committed_count += 1;
            // 即使刚好装满也向前探一条，以判断是否需要续页。
            it.next();
        }
        // An invalid iterator can mean an I/O/merge error as well as EOF.
        // 检查最后一次前进是否出错，正常耗尽才可返回页面。
        it.status()?;
        Ok(page)
    }

    // 在单个命名空间内按逻辑半开区间查询，结果顺序取决于所在编码区。
    /// Query logical IDs in [begin, end) within one namespace and encoding region.
    /// IDs whose first byte after the namespace is >= 0x80 are returned in
    /// ascending byte order; lower IDs retain the legacy scan order.
    /// An exclusive end exactly at namespace + [0x80] is valid for a legacy range.
    pub fn query_chunks(
        &self,
        begin: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 以本次上限选择预读大小，一次查询独享一个迭代器。
        let mut it = self.iterator_with_max_count(max_count);
        // 主记录扫描与访问统计补读共用同一个读视图。
        self.query_chunks_from_iterator(&mut it, begin, end, max_count)
    }

    // 批量查询保留输入区间顺序，所有区间及其访问统计共用同一快照。
    /// Query chunks across multiple ranges, ensuring snapshot consistency.
    /// A single iterator is reused for all range queries, so all queries are performed
    /// on the same snapshot to ensure true consistency.
    /// Ranges with `end == begin + [0]` use an exact-key seek on that iterator
    /// for any positive `max_count`, including for their access metadata.
    ///
    /// # Arguments
    /// * `ranges` - A slice of tuples, each containing (begin, end, max_count)
    ///
    /// # Returns
    /// A vector where each element corresponds to the query results for the respective
    /// input range.
    pub fn batch_query_chunks<'a>(
        &self,
        ranges: impl IntoIterator<Item = (&'a [u8], &'a [u8], u64)> + 'a,
    ) -> Result<Vec<Vec<(Bytes, ChunkMeta)>>> {
        // 收集一次性输入，便于先整体校验再按原顺序执行。
        let ranges: Vec<_> = ranges.into_iter().collect();
        // Validate the entire batch before reading metadata, even for zero limits.
        // 逐段检查命名空间和编码区域，零配额也不能掩盖非法边界。
        for (begin, end, _) in &ranges {
            // 此阶段只关心合法性，各段在执行时再选扫描方式。
            self.query_range_is_ordered(begin, end)?;
        }
        // 每次重新定位只服务一个区间，取最大单段上限作为预读提示。
        let max_count = ranges.iter().map(|range| range.2).max().unwrap_or(0);
        // 每个输入区间都保留一个结果槽，包括未命中的区间。
        let mut results = Vec::with_capacity(ranges.len());
        // Readahead serves individual seeks, so use the largest range's limit,
        // not their sum. Reuse one iterator to preserve the shared snapshot.
        // 循环外创建游标，避免后面的区间看到另一次提交后的版本。
        let mut it = self.iterator_with_max_count(max_count);

        // 每轮重用游标并恢复本段自己的数量上限。
        for (begin, end, max_count) in ranges {
            // 任一段读错即返回错误，已收集的部分结果随局部变量释放。
            let chunks = self.query_chunks_from_iterator(&mut it, begin, end, max_count)?;
            // 按输入顺序追加，重叠区间的命中不会相互去重。
            results.push(chunks);
        }

        Ok(results)
    }

    // 按去前缀标识归并多个有序来源，各来源内部保持快照一致，来源之间各有视图。
    /// Merge ordered namespace ranges without reading each source's full limit.
    /// Keep each iterator alive through the access-metadata merge so both reads
    /// use that source's snapshot. Independent sources have independent snapshots.
    pub(crate) fn merge_query_chunks(
        sources: &[(&MetaStore, &[u8])],
        begin: &[u8],
        end: &[u8],
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 下界和排他上界都应是不含命名空间的有序区标识。
        for bound in [begin, end] {
            // 空边界或低于分界值的首字节无法按普通字节序归并。
            if !bound.first().is_some_and(|byte| *byte >= 0x80) {
                return Err(Error::InvalidArg(
                    "merge query bounds must exclude the namespace and start with a byte >= 0x80"
                        .into(),
                ));
            }
        }
        // 取首个库的命名空间宽度供公共解码逻辑使用，空列表暂用零。
        let prefix_len = sources
            .first()
            .map_or(0, |(store, _)| store.config.prefix_len);
        // 逐一核对各库与所给前缀，再检查跨库宽度是否一致。
        for (store, prefix) in sources {
            // 先确保本来源的前缀刚好占满其命名空间。
            store.check_prefix(prefix)?;
            // 宽度不同时不能共用同一个后缀切分位置。
            if store.config.prefix_len != prefix_len {
                return Err(Error::InvalidArg(
                    "merge query sources must have the same prefix_len".into(),
                ));
            }
        }
        // 参数合法后，零配额、空区间或无来源都无需打开游标。
        if max_count == 0 || begin >= end || sources.is_empty() {
            return Ok(Vec::new());
        }

        // Store only keys in the heap. In particular, a losing head's metadata
        // need not be decoded (or have its access metadata fetched).
        // 每个来源只把当前候选的后缀和来源序号放进堆。
        let head = |it: &RocksDBIterator, end_key: &MetaKey, source: usize| {
            // 先区分游标故障和正常耗尽，避免静默丢失一个来源。
            it.status()?;
            // 定位已保证下界，只需确认当前键存在且尚未到达上界。
            Ok(match it.key() {
                // 使用该来源自己的完整编码上界，排除相邻命名空间。
                Some(key) if key < end_key.as_ref() => {
                    // 从主键还原原始标识，堆中无需持有游标借用。
                    let id = MetaKey::parse_chunk_meta_key(key, prefix_len);
                    // 反转元组顺序使最小后缀优先，相同后缀按来源序号决胜。
                    Some(Reverse((Bytes::from(&id[prefix_len..]), source)))
                }
                // 耗尽或越界的来源不再参与竞争。
                _ => None,
            })
        };
        // 按来源序号保存游标、排他上界及该来源已选中的记录。
        let mut cursors = Vec::with_capacity(sources.len());
        // 暂存各非空来源的首个候选，随后一次建堆。
        let mut heads = Vec::with_capacity(sources.len());
        // 枚举顺序既是游标下标，也是相同后缀的稳定次序。
        for (source, (store, prefix)) in sources.iter().enumerate() {
            // 将公共下界拼到本来源前缀后面，得到完整逻辑起点。
            let mut begin_id = Bytes::from(*prefix);
            begin_id.extend_from_slice(begin);
            // 上界也要拼回同一前缀，避免用裸后缀比较数据库键。
            let mut end_id = Bytes::from(*prefix);
            end_id.extend_from_slice(end);
            // 保存编码后的排他上界，后续前进无需重复构键。
            let end_key = MetaKey::chunk_meta_key(&end_id, prefix_len);
            // The global limit does not predict this source's contribution.
            // Retain automatic readahead instead of 4 MiB per disk for large limits.
            // 单来源最多按四千零九十六条提示预读，避免每盘都启用大块预读。
            let mut it = store.iterator_with_max_count(max_count.min(4096));
            // 定位到该命名空间第一个可能命中的键。
            it.seek(MetaKey::chunk_meta_key(&begin_id, prefix_len))?;
            // 只有区间内确有候选才加入初始堆。
            if let Some(entry) = head(&it, &end_key, source)? {
                heads.push(entry);
            }
            // 空来源也占一个游标槽，保证来源序号始终可直接索引。
            cursors.push((it, end_key, Vec::new()));
        }

        // Equal suffixes are retained and resolved by input source order, never
        // by namespace bytes. Track output order without cloning ChunkMeta.
        // 每个活跃来源至多保留一个候选，堆顶就是全局下一条。
        let mut heap = BinaryHeap::from(heads);
        // 只记录来源顺序，初始预留量不限制最终输出条数。
        let mut order = Vec::with_capacity(max_count.min(4096) as usize);
        // 后缀追加零是紧邻的字典序后继，此区间每个来源最多命中一次。
        let point_query = end.strip_suffix(&[0]) == Some(begin);
        // 每轮取出最小候选，堆空表示所有来源都已用尽。
        while let Some(Reverse((_, source))) = heap.pop() {
            // 只推进胜出来源，其余游标仍停在各自入堆的键上。
            let (it, end_key, chunks) = &mut cursors[source];
            // 入堆后游标尚未移动，此处还原包含命名空间的完整返回标识。
            let chunk_id = MetaKey::parse_chunk_meta_key(it.key().unwrap(), prefix_len);
            // 到选中时才借用值，未入选记录无需解码。
            let value = it.value().unwrap();
            // 任一入选记录损坏都使本次归并失败。
            let meta = ChunkMeta::deserialize(value)
                .map_err(|e| Error::deserialize_err("ChunkMeta", "merge_query_chunks", value, e))?;
            // 按本来源的扫描次序保存，稍后顺序补读访问记录。
            chunks.push((chunk_id, meta));
            // 每存一条就记一次来源，保留跨库重复后缀。
            order.push(source);
            // 达到全局上限立即停止，不额外探测任何来源。
            if order.len() as u64 == max_count {
                break;
            }
            // An exact range has at most one match per source. Do not advance
            // into a neighboring key just to discover that it is out of range.
            // 精确查询仍要继续消费其他来源的同名候选。
            if point_query {
                continue;
            }
            // 范围查询只让刚出堆的来源向前走一步。
            it.next();
            // 重新检查状态和上界，仍有候选才补回堆中。
            if let Some(entry) = head(it, end_key, source)? {
                heap.push(entry);
            }
        }

        // 每个来源准备一个已补齐访问统计的消费迭代器。
        let mut selected = Vec::with_capacity(sources.len());
        // 将原库与对应游标配对，保证补读仍使用选取主记录时的视图。
        for ((store, _), (mut it, _, chunks)) in sources.iter().zip(cursors) {
            // 仅对入选块做访问键归并，结果移入各自的迭代器。
            selected.push(store.load_access_timestamps(chunks, &mut it)?.into_iter());
        }
        // 重放来源序列，每次移出该来源下一条记录，无需复制完整元数据。
        Ok(order
            .into_iter()
            .map(|source| selected[source].next().unwrap())
            .collect())
    }

    // 校验范围并判断编码是否保留逻辑升序，旧区也沿物理键升序走，但要另算起点。
    fn query_range_is_ordered(&self, begin: &[u8], end: &[u8]) -> Result<bool> {
        // 前缀长度同时决定命名空间终点和编码模式字节位置。
        let n = self.config.prefix_len;
        // 先排除短边界，后续切片才能完整取出命名空间。
        if begin.len() < n || end.len() < n {
            return Err(Error::InvalidArg(
                "query bounds are shorter than prefix_len".into(),
            ));
        }
        // 两端必须属于同一命名空间，即使请求的数量为零。
        if begin[..n] != end[..n] {
            // 跨命名空间没有统一的后缀扫描区间，按参数错误上返。
            return Err(Error::InvalidArg("query range crosses namespaces".into()));
        }
        // 空区间没有扫描方向要求，调用方会在定位前直接返回。
        if begin >= end {
            return Ok(false);
        }
        // 前缀后的首字节达到 0x80 才属于有序区，缺少该字节也按旧区处理。
        let ordered = begin.get(n).is_some_and(|byte| *byte >= 0x80);
        // 下界在旧区时，上界可在旧区内，也可恰好是前缀后接单字节 0x80。
        if !ordered
            && end.get(n).is_some_and(|byte| *byte >= 0x80)
            && !(end.len() == n + 1 && end[n] == 0x80)
        {
            return Err(Error::InvalidArg(
                "query range crosses chunk ID encoding regions".into(),
            ));
        }
        // 返回假也可能是合法旧区间，只有错误结果表示拒绝查询。
        Ok(ordered)
    }

    // 在调用方的快照上区分精确点查、有序扫描和旧编码扫描。
    pub fn query_chunks_from_iterator(
        &self,
        it: &mut RocksDBIterator,
        begin: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 借用两端的原始二进制标识，比较时保留内嵌零字节。
        let begin = begin.as_ref();
        let end = end.as_ref();
        // 先判断区间能否用单一编码规则扫描。
        let ordered = self.query_range_is_ordered(begin, end)?;
        // 零配额或下界不小于上界时不改变游标位置。
        if max_count == 0 || begin >= end {
            return Ok(Vec::new());
        }
        // Chunk IDs have variable length: appending one zero byte is the
        // immediate lexicographic successor, so [begin, end) contains only begin.
        // 仅相差末尾一个零字节时，半开区间内唯一可能的键就是下界。
        if end.strip_suffix(&[0]) == Some(begin) {
            // 使用主记录编码构造精确目标，兼容两种标识区域。
            let key = MetaKey::chunk_meta_key(begin, self.config.prefix_len);
            // 在批查询原游标上定位，不能另做一次独立点查。
            it.seek(&key)?;
            // 定位可能落在后继键或库尾，只有完全相等才算命中。
            if it.key() != Some(key.as_ref()) {
                return Ok(Vec::new());
            }
            // 命中后直接读取当前位置，不需要再向前探测。
            let value = it.value().unwrap();
            // 损坏的主记录作为解码错误上返，不能视为未命中。
            let meta = ChunkMeta::deserialize(value).map_err(|e| {
                Error::deserialize_err("ChunkMeta", "query_chunks_from_iterator", value, e)
            })?;
            // Keep both reads on the batch's iterator snapshot. Do not advance
            // into a neighboring record after reading the exact match.
            // 保留完整标识并在同一快照上补读这一条访问记录。
            return self.load_access_timestamps(vec![(Bytes::from(begin), meta)], it);
        }

        // 有序区内编码保留后缀的升序关系，可直接比较物理边界。
        if ordered {
            // 两端都转为带记录类型的数据库键，避免混用逻辑字节。
            let begin_key = MetaKey::chunk_meta_key(begin, self.config.prefix_len);
            let end_key = MetaKey::chunk_meta_key(end, self.config.prefix_len);
            // 从包含下界的首条记录开始顺扫。
            it.seek(&begin_key)?;
            // 以物理键严格小于上界作为继续条件，同时受本段配额限制。
            let chunks = self.scan_chunk_metadata(it, max_count, |key| key < end_key.as_ref())?;
            // 只在主记录扫描完毕后才将游标切到访问记录区。
            return self.load_access_timestamps(chunks, it);
        }

        // 旧区间要从逻辑上界一侧寻找物理起点。
        let n = self.config.prefix_len;
        // 恰以有序区最小标识结尾时，直接编码上界会落到有序区开头。
        if end.len() == n + 1 && end[n] == 0x80 {
            // The logical split point encodes to the START of the ordered region.
            // Seek the physical legacy region instead, without visiting ordered IDs.
            // 保留命名空间并选取旧区最大的模式字节。
            let mut legacy_start = Vec::from(&end[..n]);
            // 0x7f 取反得到 0x80，正好是旧区的物理起点。
            legacy_start.push(0x7f);
            // 跳过物理上排在旧区之前的有序标识。
            it.seek(MetaKey::chunk_meta_key(&legacy_start, n))?;
        } else {
            // 普通旧区上界先复制到可追加的缓冲，不修改调用方输入。
            let mut corrected_end = Vec::from(end);
            // 补零编码后得到连续 16 个 0xff，使定位键排在上界本身及其较短的补零扩展之后。
            corrected_end.extend_from_slice(&[0u8; 16]);
            // 从修正后的编码键开始，再以解码后的真实上界过滤。
            it.seek(MetaKey::chunk_meta_key(&corrected_end, n))?;
        }

        // 跳过仍在排他上界之外的键，保留第一条可能命中的当前位置。
        loop {
            // 游标无效时先确认是正常耗尽还是读取失败。
            if !it.valid() {
                it.status()?;
                break;
            }

            // 离开主记录区后不能再套用块标识解码规则。
            if it.key().unwrap()[0] != MetaKey::CHUNK_META_KEY_PREFIX {
                break;
            }

            // 还原逻辑标识后才能同未编码的上界比较。
            let chunk_id = MetaKey::parse_chunk_meta_key(it.key().unwrap(), self.config.prefix_len);
            // 等于上界也要跳过，以维持左闭右开语义。
            if chunk_id.as_ref() >= end {
                it.next(); // [begin, end)
            } else {
                // 首个低于上界的标识交给后续循环检查下界。
                break;
            }
        }

        // 从已修正的位置按旧编码顺序收集，碰到下界之外即停止。
        let chunks = self.query_chunks_from_iterator_impl(it, begin, max_count)?;
        // 沿用同一快照和物理顺序合并访问统计。
        self.load_access_timestamps(chunks, it)
    }

    // 这里只扫描已提交记录，Engine::query_all_chunks 随后用在写副本覆盖同键结果。
    pub fn query_chunks_by_prefix_from_iterator(
        &self,
        it: &mut RocksDBIterator,
        prefix: impl AsRef<[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 零配额直接返回，不为前缀扫描重定位。
        if max_count == 0 {
            return Ok(Vec::new());
        }
        // 将逻辑前缀编码成包含主记录类型的匹配串。
        let prefix_key = MetaKey::chunk_meta_key(prefix.as_ref(), self.config.prefix_len);
        // 从首个不小于该前缀的键开始。
        it.seek(&prefix_key)?;
        // 只收集连续匹配此前缀的记录，首个不匹配键终止扫描。
        let chunks =
            self.scan_chunk_metadata(it, max_count, |key| key.starts_with(prefix_key.as_ref()))?;
        // 复用游标按相同的标识编码顺序追赶访问键。
        self.load_access_timestamps(chunks, it)
    }

    // 批删只取完整标识，Engine::batch_remove 在末项的编码键后补零，作为下一批的包含式下界。
    /// Return chunk IDs in encoded key order, starting at the inclusive encoded key `start`.
    pub(crate) fn query_chunk_ids_by_prefix_from_iterator(
        &self,
        it: &mut RocksDBIterator,
        prefix: &[u8],
        start: &[u8],
        max_count: u64,
    ) -> Result<Vec<Bytes>> {
        // 没有输出名额时无需触碰游标。
        if max_count == 0 {
            return Ok(Vec::new());
        }
        // 前缀仍是逻辑字节，先转成与续扫起点相同的键格式。
        let prefix_key = MetaKey::chunk_meta_key(prefix, self.config.prefix_len);
        // 选两个物理下界中较大的一个，避免回到前缀之前。
        it.seek(start.max(prefix_key.as_ref()))?;
        // 限制初始分配，结果仍可随实际命中量增长。
        let mut ids = Vec::with_capacity(max_count.min(4096) as usize);
        // 每轮最多收录一个标识，达到请求上限即结束。
        for _ in 0..max_count {
            // 无当前键时退出，循环后统一检查底层状态。
            let Some(key) = it.key() else {
                break;
            };
            // 遇到相邻前缀就停止，不能把它的标识带入本页。
            if !key.starts_with(prefix_key.as_ref()) {
                break;
            }
            // 只解码键并持有标识副本，跳过整个元数据值。
            ids.push(MetaKey::parse_chunk_meta_key(key, self.config.prefix_len));
            // 前进到下一候选，已复制的标识不受游标移动影响。
            it.next();
        }
        // 最后一次前进出错也要上报，避免交付不完整列表。
        it.status()?;
        Ok(ids)
    }

    // 扫描已定位的主记录区间，由调用方提供物理上界或前缀条件。
    /// Read an encoded interval. Both callers constrain the keys to family 1;
    /// preserve this order for the access-metadata merge on the same iterator.
    fn scan_chunk_metadata(
        &self,
        it: &mut RocksDBIterator,
        max_count: u64,
        contains: impl Fn(&[u8]) -> bool,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 只预留有限的结果槽，防止巨大请求上限触发等量预分配。
        let mut out = Vec::with_capacity(max_count.min(4096) as usize);
        // 按物理键顺序逐条解码，输出顺序供后续双指针合并使用。
        for _ in 0..max_count {
            // 游标耗尽或出错都先离开循环，随后统一查状态。
            if !it.valid() {
                break;
            }
            // 当前键仅在本次游标移动前借用。
            let key = it.key().unwrap();
            // 先判范围再解码，区间外记录的值不会影响本次查询。
            if !contains(key) {
                break;
            }
            // 把物理键还原为带命名空间的逻辑标识。
            let chunk_id = MetaKey::parse_chunk_meta_key(key, self.config.prefix_len);
            // 在游标前进前取出当前主记录的值。
            let value = it.value().unwrap();
            // 解码失败时附上操作名和值的十六进制摘要，整段查询随即中止。
            let meta = ChunkMeta::deserialize(value).map_err(|e| {
                Error::deserialize_err("ChunkMeta", "scan_chunk_metadata", value, e)
            })?;
            // 保存解码结果后才可移动底层游标。
            out.push((chunk_id, meta));
            it.next();
        }
        // 即便正好用完配额也检查最后一次移动的结果。
        it.status()?;
        Ok(out)
    }

    // 旧编码扫描由调用方排除上界，本段负责包含下界和数量限制。
    fn query_chunks_from_iterator_impl(
        &self,
        it: &mut RocksDBIterator,
        begin: impl AsRef<[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 预留至多四千零九十六项，避免按无限扫描上限分配。
        let mut out = Vec::<(Bytes, ChunkMeta)>::with_capacity(max_count.min(4096) as usize);

        // 每轮检查当前位置能否作为下一条旧区记录返回。
        for _ in 0..max_count {
            // 无效时先传播迭代错误，正常到尾才结束本段。
            if !it.valid() {
                it.status()?;
                break;
            }

            // 记录类型已经改变时停止，避免把其他索引键解释成块标识。
            if it.key().unwrap()[0] != MetaKey::CHUNK_META_KEY_PREFIX {
                break;
            }

            // 旧区逐字节取反，范围判断使用还原后的逻辑字节。
            let chunk_id = MetaKey::parse_chunk_meta_key(it.key().unwrap(), self.config.prefix_len);
            // 等于下界的块也属于请求范围。
            if begin.as_ref() <= chunk_id.as_ref() {
                // 仅解码命中项，失败时用当前值的字节摘要定位问题。
                let chunk_meta = ChunkMeta::deserialize(it.value().unwrap()).map_err(|e| {
                    Error::deserialize_err(
                        "ChunkMeta",
                        "query_chunks_from_iterator_impl",
                        it.value().unwrap(),
                        e,
                    )
                })?;
                // 按数据库顺序追加，不按逻辑标识重新排序。
                out.push((chunk_id, chunk_meta))
            } else {
                // 一旦低于下界就结束本段扫描。
                break;
            }

            // 处理完一条命中记录后继续向物理后继移动。
            it.next();
        }
        // 检查因达到数量上限而未进入下一轮的移动结果。
        it.status()?;

        Ok(out)
    }

    // 消费主记录向量，在原快照内就地补齐访问字段后交还所有权。
    /// Load access_timestamps from the separate prefix for a batch of chunks using a
    /// two-pointer approach with an iterator over ACCESS_TIMESTAMP_KEY_PREFIX.
    /// Both CHUNK_META_KEY_PREFIX and ACCESS_TIMESTAMP_KEY_PREFIX use the same ID
    /// encoding for chunk IDs, so entries appear in the same order under both prefixes.
    /// The chunks slice must be ordered by the same key ordering as returned by
    /// `query_chunks_from_iterator_impl` (i.e., by encoded key order).
    fn load_access_timestamps(
        &self,
        mut chunks: Vec<(Bytes, ChunkMeta)>,
        it: &mut RocksDBIterator,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 传入可变引用序列，合并无需复制块布局和内联数据。
        self.merge_access_timestamps(chunks.iter_mut(), it)?;
        Ok(chunks)
    }

    // 主键和访问键使用同一标识编码，按物理顺序合并时访问游标只需前进。
    pub(crate) fn merge_access_timestamps<'a>(
        &self,
        chunks: impl Iterator<Item = &'a mut (Bytes, ChunkMeta)>,
        it: &mut RocksDBIterator,
    ) -> Result<()> {
        // 先窥看首项以确定定位键，同时保留它参加后面的匹配。
        let mut chunks = chunks.peekable();
        // 空结果无需访问辅助索引，也不会改变现有游标位置。
        let Some((first_id, _)) = chunks.peek() else {
            return Ok(());
        };
        // 从首个命中块的访问键开始，跳过更早的无关统计。
        let access_ts_key = MetaKey::access_timestamp_key(first_id, self.config.prefix_len);
        // 在原迭代器上切换记录类型，保持与主记录相同的读视图。
        it.seek(&access_ts_key)?;

        // 逐块更新借入的元数据，输入须按编码键顺序排列。
        for (chunk_id, meta) in chunks {
            // 目标键包含访问记录类型，比较时可识别已越过该记录区的情况。
            let target_key = MetaKey::access_timestamp_key(chunk_id, self.config.prefix_len);
            // Advance the iterator until we reach or pass the target key.
            // 访问键落后时向前追赶，相等就合并，超过目标则留在原位供下一块比较。
            loop {
                // 游标失效时先检查错误，正常耗尽则保留块内原值。
                if !it.valid() {
                    it.status()?;
                    break;
                }

                // 借用当前键和值，只有键相等时才会解释值的内容。
                let key = it.key().unwrap();
                let value = it.value().unwrap();
                // 必须精确匹配，不能把相邻块的访问次数归给当前块。
                if key == target_key.as_ref() {
                    // Check if the iterator points exactly at the target key.
                    // New format: 12 bytes (access_timestamp u64 + access_count u32).
                    // Old format: 8 bytes (access_timestamp only, access_count = 0).
                    // Other lengths: skip (corrupted data).
                    // 实现只接收十二字节记录，八字节旧值和其他长度都保留主记录原值。
                    if value.len() == std::mem::size_of::<u64>() + std::mem::size_of::<u32>() {
                        // 前八字节按小端还原访问时间的打包值。
                        let access_ts = AccessTimestamp::from(LittleEndian::read_u64(&value[..8]));
                        // 紧随其后的四字节是累计访问次数。
                        let access_count = LittleEndian::read_u32(&value[8..12]);
                        // 按打包时间整体取大，主时间优先，次时间不单独取最大值。
                        if access_ts > meta.access_timestamp {
                            // 只修改返回的主记录副本，不回写访问索引。
                            meta.access_timestamp = access_ts;
                        }
                        // 次数与时间分开比较，不能将两处累计次数相加。
                        if access_count > meta.access_count {
                            // 保留两个累计值中的较大者，避免同一次访问重复入账。
                            meta.access_count = access_count;
                        }
                    }
                    // 即使值长度不符也结束当前匹配，下一块会自行推进。
                    break;
                } else if key > target_key.as_ref() {
                    break;
                }
                // 只有当前键较小时才向前移动，下一轮检查移动结果。
                it.next();
            }
        }
        Ok(())
    }

    // 时间索引按时间和后缀排序，返回索引内的元数据副本，不追加最新访问统计。
    /// Query chunks within a time range using the TIMESTAMP_KEY_PREFIX index.
    ///
    /// **Note:** The returned `access_timestamp` values come only from the
    /// serialized `ChunkMeta` stored alongside the timestamp index.  The
    /// separate ACCESS_TIMESTAMP_KEY_PREFIX entries (written by `batch_get`
    /// when `update_primary_ts` / `update_secondary_ts` is set) are **not** merged
    /// here, because the timestamp index has a different key ordering that
    /// prevents efficient two-pointer traversal.  If up-to-date
    /// `access_timestamp` values are needed, use `get_chunk_meta` or
    /// `query_chunks` instead.
    pub fn query_chunks_by_timestamp(
        &self,
        prefix: &[u8],
        begin: u64,
        end: u64,
        last_chunk_id: Option<&[u8]>,
        max_count: u64,
    ) -> Result<Vec<(Bytes, ChunkMeta)>> {
        // 请求零条时无需构造时间索引游标。
        if max_count == 0 {
            return Ok(Vec::new());
        }
        // 按页大小选择预读策略，循环单独执行条数限制。
        let mut it = self.iterator_with_max_count(max_count);
        // 为小页按需分配，较大的页随后按实际命中数扩容。
        let mut out = Vec::with_capacity(max_count.min(4096) as usize);

        // 用原始命名空间和大端微秒时间构键，使同一前缀下时间递增。
        let mut begin_key = MetaKey::timestamp_key_filter(prefix, begin);
        // 续页须把 begin 设为末项的微秒时间，并传入同一命名空间的完整 ID，构键时才会截去前缀。
        begin_key.timestamp_key_extend_last_chunk_id(last_chunk_id, self.config.prefix_len);
        // 定位包含目标键本身，续页键已在末项后补零，恰好等于该键的下一块也能读到。
        it.seek(&begin_key)?;

        // 按时间索引的存储次序读取，最多返回本页配额。
        for _ in 0..max_count {
            // 无效游标先查状态，避免把定位后的读错误当作时间区间结束。
            if !it.valid() {
                it.status()?;
                break;
            }

            // 从当前物理键先检查索引类型和命名空间。
            let key = it.key().unwrap();
            // 越过时间索引区后停止，不能再按时间布局拆键。
            if key[0] != MetaKey::TIMESTAMP_KEY_PREFIX {
                break;
            }
            // 键需容纳前缀且命名空间一致，调用方须提供配置宽度的前缀。
            if key.len() <= prefix.len() || &key[1..1 + self.config.prefix_len] != prefix {
                break;
            }

            // 解析器要求八字节时间后还有标识后缀，即使时间完整，空后缀也会使整页报错。
            let (timestamp, chunk_id) = MetaKey::parse_timestamp_key(key, self.config.prefix_len)?;
            // 结束时间不包含在内，同一时刻的记录不会跨过此边界。
            if timestamp < end {
                // 直接解码时间索引保存的副本，无需回查主记录。
                let chunk_meta = ChunkMeta::deserialize(it.value().unwrap()).map_err(|e| {
                    Error::deserialize_err(
                        "ChunkMeta",
                        "query_chunks_by_timestamp",
                        it.value().unwrap(),
                        e,
                    )
                })?;
                // 按时间顺序保存完整标识及该索引中的元数据。
                out.push((chunk_id, chunk_meta))
            } else {
                // 同前缀的后续时间不会更早，达到上界即可结束。
                break;
            }

            // 前进到同一时刻的下一块或更晚的时间。
            it.next();
        }
        // 最后一次移动的错误也会使整页失败。
        it.status()?;

        Ok(out)
    }

    // 消费整批元数据操作，按调用方选择的同步级别提交给数据库。
    #[inline(always)]
    pub fn write(&self, write_batch: WriteBatch, sync: bool) -> Result<()> {
        // sync 选择 RocksDB 的日志同步选项，块文件系统另由分配器执行 syncfs。
        // 写批已交给 RocksDB，失败时这里不重试，逻辑提交路径也会跳过位置和缓存发布。
        self.rocksdb.write(write_batch, sync)
    }

    // 把单块新增、物理占用和在写日志删除组装成一次提交。
    pub fn add_chunk(&self, chunk_id: &[u8], chunk_meta: &ChunkMeta, sync: bool) -> Result<()> {
        // 使用可汇总容量增量的批次，准备失败时局部批次直接释放。
        let mut batch = MetaBatch::new();
        // 所有位置都成功入批后才允许写库。
        self.add_chunk_mut(chunk_id, chunk_meta, &mut batch)?;
        // 收尾时把尚未写入的非零容量增量并入同一批。
        self.write(batch.finish(), sync)
    }

    // 引擎持有对应缓存条目且未找到旧版本时，用此方法准备新增记录。
    pub(crate) fn add_chunk_mut(
        &self,
        chunk_id: &[u8],
        chunk_meta: &ChunkMeta,
        batch: &mut MetaBatch,
    ) -> Result<()> {
        // 在时间键和容量统计按前缀切片前排除过短标识。
        self.check_chunk_id(chunk_id)?;
        // 仅有附加位置时在此处执行多段布局校验。
        if !chunk_meta.additional_positions.is_empty() {
            // 拒绝内联块携带磁盘段、重复位置以及不合规的容量或对齐。
            chunk_meta.validate_positions()?;
        }

        // 1. add chunk meta with timestamp.
        // 主键按完整块标识定位，保存可供点查的已提交版本。
        let chunk_meta_key = MetaKey::chunk_meta_key(chunk_id, self.config.prefix_len);
        // 时间索引以命名空间、时间和标识后缀组织，支持按时间续扫。
        let timestamp_key =
            MetaKey::timestamp_key(chunk_meta.timestamp, chunk_id, self.config.prefix_len);
        // 两个索引共用一次序列化结果，离开闭包后缓冲可被下一次调用复用。
        Self::with_tls_bytes(|bytes| {
            // 编码失败直接上返，调用方不能继续提交未完成的批次。
            chunk_meta
                .serialize_to(bytes)
                .map_err(|e| Error::serialize_err("ChunkMeta", "add_chunk_mut", e))?;
            // 写批复制序列化值，随后清空线程缓冲不会改变批内数据。
            batch.put(chunk_meta_key, &bytes[..]);
            // only non-inline chunks record timestamps.
            // 内联块只写主记录，不参加磁盘块的时间索引扫描。
            if !chunk_meta.is_inline() {
                // 时间键也保存完整副本，时间查询可直接解码。
                batch.put(timestamp_key, &bytes[..]);
            }
            Ok(())
        })?;

        // 2. acquire every physical extent.
        // 按布局顺序处理主位置和附加位置，空位置已由迭代器过滤。
        for pos in chunk_meta.positions() {
            // 每段同时记录反向归属、组占用位和命名空间容量增量。
            self.acquire_pos(chunk_id, pos, batch)?;
        }

        // 3. remove writing chunk log.
        // 同批删除待提交日志，避免重启时再把该版本当作在写块。
        self.remove_writing_chunk_mut(chunk_id, batch.as_write_batch_mut());

        Ok(())
    }

    // 单独提交逻辑替换时，同时清除对应的待提交记录。
    /// Commit a metadata replacement and remove its pending WAL in the same batch.
    pub fn move_chunk(
        &self,
        chunk_id: &[u8],
        old_meta: &ChunkMeta,
        new_meta: &ChunkMeta,
        sync: bool,
    ) -> Result<()> {
        // 用同一个批次抵消同命名空间的释放量和新增量。
        let mut batch = MetaBatch::new();
        // 此入口固定选择逻辑提交，物理搬迁由引擎另传假值。
        self.move_chunk_mut(chunk_id, old_meta, new_meta, true, &mut batch)?;
        // 展开剩余容量增量后一次提交索引和布局变化。
        self.write(batch.finish(), sync)
    }

    // 只增减新旧布局中不共享的段，commit 为真时同批删除在写日志，在写表仍由引擎更新。
    /// Update chunk metadata and its position. Only logical version commits
    /// (`commit = true`) consume the pending WAL; physical relocation preserves it.
    pub(crate) fn move_chunk_mut(
        &self,
        chunk_id: &[u8],
        old_meta: &ChunkMeta,
        new_meta: &ChunkMeta,
        commit: bool,
        batch: &mut MetaBatch,
    ) -> Result<()> {
        // 逻辑提交在条目锁内读取旧布局，搬迁则在锁外复制后重新加锁，确认缓存仍指向原对象。
        self.check_chunk_id(chunk_id)?;
        // 新布局含多个物理段时先验证，避免为无效布局排入删除操作。
        if !new_meta.additional_positions.is_empty() {
            // 重复段会破坏位置差集和容量统计，验证失败立即返回。
            new_meta.validate_positions()?;
        }

        // 1. remove old timestamp->chunk map.
        // 用旧版本时间构造待撤销的索引键，不能用新时间代替。
        let timestamp_key =
            MetaKey::timestamp_key(old_meta.timestamp, chunk_id, self.config.prefix_len);
        // 先删再写，即使新旧时间相同也由后续写入保留新副本。
        batch.delete(timestamp_key);

        // 2. change chunk meta and timestamp.
        // 逻辑标识不随物理搬迁变化，主记录仍覆盖原键。
        let chunk_meta_key = MetaKey::chunk_meta_key(chunk_id, self.config.prefix_len);
        // 新时间可能改变索引位置，必须重新计算时间键。
        let timestamp_key =
            MetaKey::timestamp_key(new_meta.timestamp, chunk_id, self.config.prefix_len);
        // 使用线程缓冲仅编码一次新版本。
        Self::with_tls_bytes(|bytes| {
            // 若编码失败，调用方须丢弃已排入旧索引删除的批次。
            new_meta
                .serialize_to(bytes)
                .map_err(|e| Error::serialize_err("ChunkMeta", "move_chunk_mut", e))?;
            // 主记录总要替换，包括从磁盘布局转为内联的情况。
            batch.put(chunk_meta_key, bytes.as_slice());
            // only non-inline chunks record timestamps.
            // 转为内联时只清除旧时间键，无需建立新时间键。
            if !new_meta.is_inline() {
                // 新磁盘布局在时间索引中保留同一份元数据副本。
                batch.put(timestamp_key, bytes.as_slice());
            }
            Ok(())
        })?;

        // 3. Preserve shared extents. An append only acquires its new tail;
        // relocation and replacement release extents absent from the new layout.
        // 只遍历新版本不再引用的旧位置，共享段保留原有归属。
        for pos in old_meta.positions_missing_from(Some(new_meta)) {
            // 撤销旧段反向映射并按该段容量扣减占用。
            self.release_pos(chunk_id, pos, batch)?;
        }
        // 只遍历旧版本未持有的新位置，追加写通常只增加尾段。
        for pos in new_meta.positions_missing_from(Some(old_meta)) {
            // 新段入账与旧段释放在同一批中计算净变化。
            self.acquire_pos(chunk_id, pos, batch)?;
        }

        // 4. Only a logical commit finishes the pending write. A relocation can
        // race with persist, so it must leave the WAL untouched in either order.
        // 搬迁可与在写日志持久化交错，只有逻辑提交才有权消费日志。
        if commit {
            // 删除操作随主键替换一起生效，单纯搬迁保留其他在写版本。
            self.remove_writing_chunk_mut(chunk_id, batch.as_write_batch_mut());
        }

        Ok(())
    }

    // 按调用方提供的旧布局构造并提交一次完整删除。
    pub fn remove(&self, chunk_id: &[u8], chunk_meta: &ChunkMeta, sync: bool) -> Result<()> {
        // 本地批次承接每个物理段的容量扣减。
        let mut batch = MetaBatch::new();
        // 删除准备失败时不把已排入的部分操作写库。
        self.remove_mut(chunk_id, chunk_meta, &mut batch)?;
        // 收齐容量变化后按请求的同步选项提交。
        self.write(batch.finish(), sync)
    }

    // 引擎删除已存在的块时传入缓存中的旧版本，以定位所有关联记录。
    pub(crate) fn remove_mut(
        &self,
        chunk_id: &[u8],
        chunk_meta: &ChunkMeta,
        batch: &mut MetaBatch,
    ) -> Result<()> {
        // 先保证能够从完整标识中提取命名空间。
        self.check_chunk_id(chunk_id)?;

        // 1. delete chunk meta.
        // 按当前编码构造点查使用的主键。
        let chunk_meta_key = MetaKey::chunk_meta_key(chunk_id, self.config.prefix_len);
        // 排入主记录删除，实际可见性由外层批次提交决定。
        batch.delete(chunk_meta_key);

        // 2. release every physical extent.
        // 遍历旧版本所有非空物理段，内联块不涉及磁盘位置。
        for pos in chunk_meta.positions() {
            // 逐段撤销占用并累计负容量，数据文件的引用由引擎另行管理。
            self.release_pos(chunk_id, pos, batch)?;
        }

        // 3. delete timestamp->chunk map.
        // 时间索引只能由旧元数据中的时间和块标识共同定位。
        let timestamp_key =
            MetaKey::timestamp_key(chunk_meta.timestamp, chunk_id, self.config.prefix_len);
        // 删除相应副本，避免时间查询继续返回已删除块。
        batch.delete(timestamp_key);

        // 4. remove writing chunk log.
        // 删除意图提交后不再需要重启恢复该在写记录。
        self.remove_writing_chunk_mut(chunk_id, batch.as_write_batch_mut());

        // 5. delete access_timestamp.
        // 独立访问统计有自己的键，删除主记录不会级联清理。
        let access_ts_key = MetaKey::access_timestamp_key(chunk_id, self.config.prefix_len);
        // 同批删除库内的访问记录，此处不等待后台写入器排空先前入队的访问更新。
        batch.delete(access_ts_key);

        Ok(())
    }

    // 分配器预分配文件空间后才同步写入空位图，写库失败不会在这里撤销预分配。
    pub fn allocate_group(&self, group_id: GroupId) -> Result<()> {
        // 组标识决定整组位置共用的位图键。
        let group_bits_key = MetaKey::group_bits_key(group_id);
        // 此处直接覆盖为空位图，调用方须确保该组可以初始化。
        self.rocksdb
            .put(group_bits_key, GroupState::empty().as_bytes(), true)
    }

    // 分配器先同步删除空组位图，成功后才对文件区间打洞，打洞失败也不会自动补回位图。
    pub fn remove_group(&self, group_id: GroupId) -> Result<()> {
        // 以完整组标识定位，避免影响同一容量规格的其他组。
        let group_bits_key = MetaKey::group_bits_key(group_id);
        // 直接返回删除结果，让调用方感知数据库故障。
        self.rocksdb.delete(group_bits_key, true)
    }

    // 点查独立访问记录，缺失或长度不符时返回默认时间和零次数。
    /// Read the access_timestamp and access_count from the separate prefix for a given chunk.
    /// Returns `(AccessTimestamp::default(), 0)` if no entry exists.
    ///
    /// Value format (current): 12 bytes = access_timestamp(u64 LE) + access_count(u32 LE).
    /// Old format: 8 bytes = access_timestamp(u64 LE) only, access_count defaults to 0.
    pub fn get_access_timestamp(&self, chunk_id: &[u8]) -> Result<(AccessTimestamp, u32)> {
        // 访问键与主键使用相同的标识编码，仅记录类型不同。
        let key = MetaKey::access_timestamp_key(chunk_id, self.config.prefix_len);
        // 底层读取失败经问号传播，只有成功读取后才判断值格式。
        match self.rocksdb.get(key)? {
            // New format: 12 bytes (access_timestamp u64 LE + access_count u32 LE).
            // 此分支严格要求十二字节，八字节旧记录也会落入下方默认分支。
            Some(value)
                if value.len() == std::mem::size_of::<u64>() + std::mem::size_of::<u32>() =>
            {
                // 小端整数高低各三十二位分别保存主、次访问时间，单位为秒。
                let ts = AccessTimestamp::from(LittleEndian::read_u64(&value.as_ref()[..8]));
                // 后四字节是独立累计次数，不从时间值推算。
                let count = LittleEndian::read_u32(&value.as_ref()[8..12]);
                Ok((ts, count))
            }
            // 无可用统计时由调用方保留主记录中的较大值。
            _ => Ok((AccessTimestamp::default(), 0)),
        }
    }

    // 批量读取路径把更新后的时间和计数单独入批，无需重写整块元数据。
    /// Write the access_timestamp and access_count to the separate prefix for a given chunk.
    pub fn update_access_timestamp_mut(
        &self,
        chunk_id: &[u8],
        old_access_timestamp: AccessTimestamp,
        new_access_timestamp: AccessTimestamp,
        new_access_count: u32,
        write_batch: &mut WriteBatch,
    ) {
        // 旧时间不参与条件写入，是否更新已由持有缓存条目的调用方判断。
        let _ = old_access_timestamp;
        // 使用同一标识覆盖访问记录，时间变化不会改变键。
        let key = MetaKey::access_timestamp_key(chunk_id, self.config.prefix_len);
        // 固定十二字节与点查和批量合并的长度检查一致。
        let mut buf = [0u8; 12];
        // 把主、次时间打包为一个小端整数写入前八字节。
        LittleEndian::write_u64(&mut buf[..8], new_access_timestamp.as_u64());
        // 主访问即使发生在同一秒也会饱和加一，仅更新次时间时沿用原计数。
        LittleEndian::write_u32(&mut buf[8..12], new_access_count);
        // batch_get 尝试入队后就更新缓存，后台写库失败只记日志，不重试也不回传给读请求。
        write_batch.put(key, buf);
    }

    // 创建借用数据库的默认游标，适合无明确条数上限的扫描。
    pub fn iterator(&self) -> RocksDBIterator<'_> {
        // 默认路径采用大范围扫描的预读设置。
        self.rocksdb.new_iterator()
    }

    // 传递预计条数选择预读方式，迭代器本身不强制截断。
    /// Hint the expected scan count without limiting iteration or its snapshot.
    pub fn iterator_with_max_count(&self, max_count: u64) -> RocksDBIterator<'_> {
        // 预计超过 4096 条时为每个相关 SST 设置 4 MiB 预读，否则沿用自动预读。
        self.rocksdb.new_iterator_with_max_count(max_count)
    }

    // 将一个物理段的归属、位图和容量变化加入调用方批次。
    fn acquire_pos(&self, chunk_id: &[u8], pos: Position, batch: &mut MetaBatch) -> Result<()> {
        // 空位置没有磁盘资源，不能为它建立反向映射或计费。
        if !pos.is_null() {
            // 1. add pos->chunk map.
            // 用物理位置构键，反查时无需先知道命名空间。
            let pos_to_chunk_key = MetaKey::pos_to_chunk_key(pos);
            // 记录完整块标识作为所有者，此处不额外读取旧映射验冲突。
            batch.put(pos_to_chunk_key, chunk_id);

            // 2. update group bits.
            // 同组多个位置共享一个位图键，各次变更以合并操作数表达。
            let group_bits_key = MetaKey::group_bits_key(pos.group_id());
            // 借用线程缓冲编码本次置位操作。
            Self::with_tls_bytes(|bytes| {
                // 只指定组内下标，避免读改写整张位图覆盖其他位置的变化。
                MergeState::acquire(pos.index())
                    .serialize_to(bytes)
                    .map_err(|e| Error::serialize_err("MergeState", "acquire_pos", e))?;
                // 合并器按操作顺序将置位变化应用到已有组状态。
                batch.merge(group_bits_key, &bytes[..]);
                Ok(())
            })?;

            // 3. record used-size delta; the batch folds it into one operand per
            // namespace and flushes when finished.
            // 按命名空间累计正增量，计入整段物理容量而非块的有效数据长度。
            batch.add_used_size(
                &chunk_id[..self.config.prefix_len],
                pos.chunk_size().0 as i64,
            );
        }

        Ok(())
    }

    // 撤销一个物理段的持久化归属，并从对应命名空间扣减容量。
    fn release_pos(&self, chunk_id: &[u8], pos: Position, batch: &mut MetaBatch) -> Result<()> {
        // 空位置从未计入磁盘用量，释放时也必须跳过。
        if !pos.is_null() {
            // 1. delete pos->chunk map.
            // 从旧位置构造反向索引键，删除不依赖块的新布局。
            let pos_to_chunk_key = MetaKey::pos_to_chunk_key(pos);
            // 此处不重新核对所有者，调用方必须传入应释放的旧段。
            batch.delete(pos_to_chunk_key);

            // 2. release position.
            // 按位置所属组选择要清位的位图。
            let group_bits_key = MetaKey::group_bits_key(pos.group_id());
            // 在临时缓冲中序列化清位操作，不复制整组状态。
            Self::with_tls_bytes(|bytes| {
                // 仅清除当前段在组内对应的占用位。
                MergeState::release(pos.index())
                    .serialize_to(bytes)
                    .map_err(|e| Error::serialize_err("MergeState", "release_pos", e))?;
                // 把清位与反向键删除放进同一批，避免两种记录分开提交。
                batch.merge(group_bits_key, &bytes[..]);
                Ok(())
            })?;

            // 3. record used-size delta; the batch folds it into one operand per
            // namespace and flushes when finished.
            // 先转有符号数再取负，同批等容量搬迁可抵消为零。
            batch.add_used_size(
                &chunk_id[..self.config.prefix_len],
                -(pos.chunk_size().0 as i64),
            );
        }
        Ok(())
    }

    // 将候选布局和删除意图写入批次，重启时据此恢复在写表，已提交主记录保持不变。
    pub fn persist_writing_chunk_mut(
        &self,
        chunk_id: &[u8],
        chunk_meta: &ChunkMeta,
        is_remove: bool,
        write_batch: &mut WriteBatch,
    ) -> Result<()> {
        // 多段在写布局可能在重启时恢复，写日志前先检查其合法性。
        if !chunk_meta.additional_positions.is_empty() {
            // 这里只检查单块布局内的重复位置和容量等约束，跨块归属冲突由恢复路径另查。
            chunk_meta.validate_positions()?;
        }
        // 在写键直接拼接原始完整标识，与已提交主键编码分开。
        let chunk_meta_key = MetaKey::writing_chunk_key(chunk_id);
        // 临时借用序列化缓冲，持久化操作只借用在写块的元数据。
        Self::with_tls_bytes(|bytes| {
            // 将删除意图与元数据一起保存，重启后可区分待删和待写版本。
            (chunk_meta, is_remove).serialize_to(bytes).map_err(|e| {
                Error::serialize_err("(ChunkMeta,bool)", "add_writing_chunk_mut", e)
            })?;
            // 直接 I/O 写 WAL 时，调用方已为非删除、非内联的候选在同一批中加入脏标记。
            write_batch.put(chunk_meta_key, &bytes[..]);
            Ok(())
        })
    }

    // 单块提交删除时若查不到已提交版本，只需清掉可能存在的在写日志。
    pub fn remove_writing_chunk(&self, chunk_id: &[u8], sync: bool) -> Result<()> {
        // 用原始标识定位恢复记录，无需访问主记录。
        let chunk_meta_key = MetaKey::writing_chunk_key(chunk_id);
        // 同步与否由调用方决定，失败直接返回数据库错误。
        self.rocksdb.delete(chunk_meta_key, sync)
    }

    // 让日志删除随外层提交生效，删除不存在的块时也可单独排入此操作。
    pub fn remove_writing_chunk_mut(&self, chunk_id: &[u8], write_batch: &mut WriteBatch) {
        // 此处仅修改借入的写批，不提前向数据库发布删除。
        write_batch.delete(MetaKey::writing_chunk_key(chunk_id));
    }

    // 引擎启动时先临时占住待提交版本独有的段，让分配器加载时避开这些位置。
    /// Temporarily publish only pending extents absent from committed metadata.
    /// The returned position list lets recovery retain each such reservation
    /// without treating shared committed extents as independent allocations.
    pub fn occupy_uncommitted_positions(&mut self) -> Result<Vec<UncommittedChunkReservation>> {
        // 空前缀用于一次遍历全部命名空间的在写日志。
        let mut prefix_len = 0;
        // 独占实例期间暂把校验宽度换成零，原宽度保存在局部变量。
        std::mem::swap(&mut self.config.prefix_len, &mut prefix_len);
        // 先保留查询结果，不在前缀配置恢复前用问号提前退出。
        let list = self.query_uncommitted_chunks(&[]);
        // 后续已提交记录查询必须按原宽度解释混合编码。
        std::mem::swap(&mut self.config.prefix_len, &mut prefix_len);
        // 即使日志遍历失败，返回时配置也已恢复。
        let list = list?;

        // 保存供引擎重建在写表的元数据及每块独立预留的位置。
        let mut uncommitted_chunks = vec![];
        // 全部记录通过检查后才发布临时映射，此批不计入已提交容量。
        let mut write_batch = RocksDB::new_write_batch();
        // 数据库看不到尚未提交的批内操作，另用位置表检查本轮重复认领。
        let mut pending_owners = HashMap::<Position, Bytes>::new();
        // 日志统计的是独立预留位置总数，一个块可贡献零个或多个位置。
        let mut count = 0;
        // 逐条消费恢复日志，删除标志原样传给在写表。
        for (chunk_id, writing_meta, is_remove) in list {
            // 对含附加段的历史日志重新验证布局。
            if !writing_meta.additional_positions.is_empty() {
                // 非法布局使整批恢复中止，之前暂存的操作尚未写库。
                writing_meta.validate_positions()?;
            }
            // 查同标识已提交布局，识别追加写仍然共享的物理段。
            let committed_meta = self.get_chunk_meta(&chunk_id)?;
            // 每块独立记录本次预留范围，稍后仅撤销这些临时占用。
            let mut occupied = Vec::new();
            // 例如追加后布局从 [A] 变成 [A, B]，这里只预留 B，既不重占 A 也不复查 A 的反向映射。
            for pos in writing_meta.positions_missing_from(committed_meta.as_ref()) {
                // Validate the entire batch before publishing any temporary mappings.
                // 同批已有认领者时拒绝第二次预留，不能让后写的反向映射覆盖前者。
                if let Some(owner) = pending_owners.get(&pos) {
                    return Err(Error::MetaError(format!(
                        "uncommitted position owner conflict: pos {pos:?}, chunk_id {chunk_id:?}, owner {owner:?}"
                    )));
                }
                // 对批内首次出现的位置还需检查库内现存归属。
                let pos_to_chunk_key = MetaKey::pos_to_chunk_key(pos);
                // 读取反向映射，分开处理其他块占用、同块重入和无映射三种情况。
                match self.rocksdb.get(&pos_to_chunk_key)? {
                    // 已归其他块所有时拒绝恢复，错误中保留冲突双方标识。
                    Some(owner) if owner.as_ref() != chunk_id.as_ref() => {
                        return Err(Error::MetaError(format!(
                            "uncommitted position owner conflict: pos {pos:?}, chunk_id {chunk_id:?}, owner {:?}",
                            owner.as_ref()
                        )));
                    }
                    // Recovery may have stopped after installing this temporary mapping.
                    // 上次启动可能在撤销临时映射前中断，同一块可再次置位，无需先清位。
                    Some(_) => {}
                    // 缺少反向记录还不足以说明位置空闲。
                    None => {
                        // 组位图存在时须解码核对，没有组记录则继续预留。
                        if let Some(bits) =
                            self.rocksdb.get(MetaKey::group_bits_key(pos.group_id()))?
                        {
                            // 位图显示占用却没有所有者时拒绝覆盖，位图解码错误也向上传播。
                            if GroupState::from(bits.as_ref())?.check(pos.index()) {
                                return Err(Error::MetaError(format!(
                                    "uncommitted position has no owner but is occupied: pos {pos:?}, chunk_id {chunk_id:?}"
                                )));
                            }
                        }
                    }
                }
                // 登记本轮所有者，使后续日志在提交前就能发现冲突。
                pending_owners.insert(pos, chunk_id.clone());
                // reference_with_kinds 将清单内的段按 Recovered 引用，共享段按 Persisted 引用。
                occupied.push(pos);
                // 只统计实际参与临时预留的段。
                count += 1;
                // 排入临时反向映射，已提交主记录仍保持原样。
                write_batch.put(pos_to_chunk_key, &chunk_id);
                // 根据物理段确定启动加载时需要标记的组。
                let group_bits_key = MetaKey::group_bits_key(pos.group_id());
                // 借用临时缓冲生成与正常分配相同的位图操作数。
                Self::with_tls_bytes(|bytes| {
                    // 编码组内置位，失败时丢弃整批临时映射。
                    MergeState::acquire(pos.index())
                        .serialize_to(bytes)
                        .map_err(|e| {
                            Error::serialize_err("MergeState", "occupy_uncommitted_positions", e)
                        })?;
                    // 只合并占用位，不调用会增加已用容量的正常分配路径。
                    write_batch.merge(group_bits_key, &bytes[..]);
                    Ok(())
                })?;
            }
            // 即使没有新增位置也要交还在写版本及删除意图。
            uncommitted_chunks.push((chunk_id, writing_meta, occupied, is_remove));
        }
        // 判断的是日志条数，全部共享或内联时写批也可能为空。
        if !uncommitted_chunks.is_empty() {
            // 同步发布整批临时占用，成功后引擎才据此创建分配器。
            self.write(write_batch, true)?;
            tracing::info!("occupy {} positions for writing chunks", count);
        }
        // 把预留清单交给引擎，待其建立内存引用后再撤销库内临时标记。
        Ok(uncommitted_chunks)
    }

    // 引擎已用在写表持有恢复出的块，此时只撤销启动期间的临时数据库占用。
    pub fn vacate_uncommitted_positions(
        &self,
        uncommitted_chunks: Vec<UncommittedChunkReservation>,
    ) -> Result<()> {
        // 汇集所有临时位置的反向键删除和位图清位。
        let mut write_batch = RocksDB::new_write_batch();
        // 统计本轮撤销的物理段数量，区别于恢复的块数量。
        let mut count = 0;
        // 消费预留清单，只取独立位置列表，不从完整布局重新推算。
        for (_, _, occupied, _) in uncommitted_chunks {
            // 逐个撤销临时段，共享的已提交段从未进入此列表。
            for pos in occupied {
                // 每个独立位置只计一次，空列表不产生释放操作。
                count += 1;
                // 去掉临时所有者映射，保留在写日志供再次重启恢复。
                write_batch.delete(MetaKey::pos_to_chunk_key(pos));
                // 找到临时置位时使用的同一组键。
                let group_bits_key = MetaKey::group_bits_key(pos.group_id());
                // 复用缓冲编码本次撤销操作。
                Self::with_tls_bytes(|bytes| {
                    // 只清对应的组内位置，其他块占用位保持不变。
                    MergeState::release(pos.index())
                        .serialize_to(bytes)
                        .map_err(|e| {
                            Error::serialize_err("MergeState", "vacate_uncommitted_positions", e)
                        })?;
                    // 临时占用未增加容量，撤销时也不扣减。
                    write_batch.merge(group_bits_key, &bytes[..]);
                    Ok(())
                })?;
            }
        }
        // 清理失败会使 Engine::open 返回错误，下次打开仍可从在写日志重建预留清单。
        self.write(write_batch, true)?;
        tracing::info!("vacate {} positions for writing chunks", count);
        Ok(())
    }

    // 读取在写日志及可选删除标志，启动恢复使用空前缀扫描整个记录区。
    fn query_uncommitted_chunks(&self, prefix: &[u8]) -> Result<Vec<(Bytes, ChunkMeta, bool)>> {
        // 校验给定前缀与当前宽度一致，恢复调用方已暂时把宽度置零。
        self.check_prefix(prefix)?;

        // 用单个视图读取全部待恢复记录。
        let mut it = self.iterator();
        // 初始预留四千零九十六项，恢复数量没有分页上限。
        let mut out = Vec::<(Bytes, ChunkMeta, bool)>::with_capacity(4096);

        // 在写键保留原始标识字节，空前缀只产生类型字节。
        let end_key = MetaKey::writing_chunk_key(prefix);
        // 从前缀键本身或其物理后继开始。
        it.seek(&end_key)?;

        // 排除恰等于起始键的记录，空前缀下这类键没有块标识。
        if it.key() == Some(end_key.as_ref()) {
            it.next(); // [begin, end)
        }

        // 连续遍历在写记录区，遇到其他类型或数据库末尾结束。
        loop {
            // 无效时检查底层状态，读取中断不能当作恢复完成。
            if !it.valid() {
                it.status()?;
                break;
            }

            // 到达下一个记录类型时不再尝试解码在写值。
            if it.key().unwrap()[0] != MetaKey::WRITING_CHUNK_KEY_PREFIX {
                break;
            }

            // 启动扫描已跳过只有类型字节的键，这里直接取回未经混合编码的完整标识。
            let chunk_id = MetaKey::parse_writing_chunk_key(it.key().unwrap())?;
            // 此处只比较下界，启动时以空前缀接纳所有命名空间。
            if prefix <= chunk_id.as_ref() {
                // 使用可推进的切片读完元数据后再看剩余字节。
                let mut buf = it.value().unwrap();
                // 主体解码失败会终止整个恢复扫描。
                let chunk_meta = ChunkMeta::deserialize_from(&mut buf).map_err(|e| {
                    Error::deserialize_err("ChunkMeta", "query_uncommitted_chunks", buf, e)
                })?;
                // 旧日志可能只保存元数据，没有尾随的删除标志。
                let is_remove = if buf.is_empty() {
                    // 缺少标志时按普通待写版本恢复。
                    false
                } else {
                    // 只要存在尾部就尝试解析布尔值，格式错误不能默认为普通写。
                    bool::deserialize_from(&mut buf).map_err(|e| {
                        Error::deserialize_err("bool", "query_uncommitted_chunks", buf, e)
                    })?
                };
                // 保存拥有独立数据的恢复项，随后才能移动游标。
                out.push((chunk_id, chunk_meta, is_remove))
            } else {
                // 低于给定下界的标识不会加入恢复列表。
                break;
            }

            // 处理完当前日志后前进，下一轮检查状态和类型。
            it.next();
        }
        // 返回前确认底层没有迭代错误，避免只恢复一部分在写块。
        it.status()?;

        Ok(out)
    }

    // 这里只保证可按前缀切片，标识恰好等于命名空间也能通过，时间索引解析另要求非空后缀。
    fn check_chunk_id(&self, chunk_id: &[u8]) -> Result<()> {
        // 使用当前库固定的字节宽度作为切片下限。
        let prefix_len = self.config.prefix_len;
        // 标识过短会使时间键或容量统计切片越界，在组批前拒绝。
        if chunk_id.len() < prefix_len {
            return Err(Error::InvalidArg(format!(
                "chunk_id.len() < prefix len: {chunk_id:?}, {prefix_len}"
            )));
        }
        Ok(())
    }

    // 只接收恰好一个命名空间，不能把标识后缀混入前缀。
    pub(crate) fn check_prefix(&self, prefix: &[u8]) -> Result<()> {
        // 零宽度配置对应的合法输入只有空切片。
        let prefix_len = self.config.prefix_len;
        // 过短会扩大扫描范围，过长会把一个命名空间误分成多个统计键。
        if prefix.len() != prefix_len {
            return Err(Error::InvalidArg(format!(
                "prefix.len() != prefix len: {prefix:?}, {prefix_len}"
            )));
        }
        Ok(())
    }

    // 查询该命名空间已提交物理段的累计容量，单位为字节。
    pub fn query_used_size(&self, prefix: &[u8]) -> Result<u64> {
        // 先排除宽度不符的统计键，避免把查错前缀误报为零。
        self.check_prefix(prefix)?;

        // 容量键直接使用原始命名空间，不含块标识后缀。
        let used_size_key = MetaKey::used_size_key(prefix);
        // 底层合并器把已有总量与有符号增量合并后再返回。
        let value = self.rocksdb.get(used_size_key)?;
        // 存在的值必须通过长度检查，不能将损坏数据视为未使用。
        if let Some(size) = value {
            // 容量固定占八字节，长度异常时拒绝读取并附带原值。
            if size.len() != std::mem::size_of::<u64>() {
                Err(Error::InvalidArg(format!(
                    "invalid size length: {:?}",
                    size.as_ref()
                )))
            } else {
                // 合并器按 i64 累加，这里把同一组小端字节读作 u64，不另检查总量是否为负。
                Ok(LittleEndian::read_u64(size.as_ref()))
            }
        } else {
            // 尚无容量记录时按零字节处理。
            Ok(0)
        }
    }

    // 在当前线程短暂借出可复用的序列化缓冲，闭包结束后统一清理。
    fn with_tls_bytes<F, R>(f: F) -> R
    where
        F: FnOnce(&mut DownwardBytes) -> R,
    {
        // 同线程的各次编码共享这份存储，不需要跨线程互斥锁。
        Self::BYTES.with(|v| {
            // 闭包执行期间持有 RefCell 的可变借用，同线程重入会触发 panic。
            let mut bytes = v.borrow_mut();
            // 先保存闭包返回值，使返回错误结果时也能执行清理。
            let result = f(bytes.deref_mut());
            // 清空已编码内容并将过大的缓冲缩回预留规模。
            bytes.clear_and_shrink_to(Size::MB.into());
            // 原样交还闭包结果，由外层决定是否继续组批。
            result
        })
    }

    // 格式校验要在迁移前完成，前缀宽度决定从哪个字节判断混合编码。
    /// The namespace length determines the byte at which V6 chooses its codec.
    /// Validate it before any migration, recovery, or metadata decoding.
    fn validate_format_prefix_len(&self, version: u8) -> Result<()> {
        // 先确认配置宽度可无损写入四字节格式字段。
        u32::try_from(self.config.prefix_len)
            .map_err(|_| Error::InvalidArg("prefix_len does not fit in u32".into()))?;
        // 容量统计使用的前缀长度键同时充当混合编码的持久化约束。
        let stored_len = match self.rocksdb.get(MetaKey::used_size_prefix_len_key())? {
            // 已记录宽度时先验证值的物理格式。
            Some(value) => {
                // 只有恰好四字节的值才允许解码，不能截取损坏的长值。
                if value.len() != std::mem::size_of::<u32>() {
                    return Err(Error::InvalidArg(format!(
                        "invalid used size prefix length: {:?}",
                        value.as_ref()
                    )));
                }
                // 按小端读出库内宽度，再转成切片所需的本机长度类型。
                Some(LittleEndian::read_u32(value.as_ref()) as usize)
            }
            // 保留缺失状态，稍后结合版本和库是否为空判断。
            None => None,
        };
        // 分别处理已固定宽度、新版缺项和旧版省略零值。
        match stored_len {
            // 宽度变化会重新解释现存键并拆分容量统计，因此拒绝打开。
            Some(len) if len != self.config.prefix_len => Err(Error::InvalidArg(format!(
                "prefix_len is fixed: stored {len}, requested {}",
                self.config.prefix_len
            ))),
            // 库内已有相同宽度，无需改写格式记录。
            Some(_) => Ok(()),
            // 六版起即使零宽度也必须显式保存，缺失视为格式错误。
            None if version >= Self::V6_MIXED_CHUNK_ID_KEYS => Err(Error::MetaError(
                "versioned metadata is missing its fixed prefix_len".into(),
            )),
            // 旧库无宽度键时还需区分从未初始化的空库。
            None => {
                // Legacy stores with prefix_len=0 omitted this key. Only a
                // genuinely empty DB may initialize a different prefix length.
                // 用全库游标检查任意类型的现存键，不能只查块主记录。
                let mut it = self.iterator();
                // 空字节串定位到全库第一条记录，定位错误由底层传播。
                it.seek([])?;
                // 非空旧库省略该键表示零宽度，因此不能改为非零。
                if it.valid() && self.config.prefix_len != 0 {
                    Err(Error::InvalidArg(format!(
                        "legacy prefix_len is 0, requested {}",
                        self.config.prefix_len
                    )))
                } else {
                    // 空库可采用新宽度，非空旧库则已确认请求宽度为零。
                    Ok(())
                }
            }
        }
    }

    // 第一版标记历史时间修正阶段，升级时仍需执行第二版之前的迁移。
    pub const V1_FIX_TIMESTAMP: u8 = 1;
    // 第二版起时间索引携带元数据副本。
    pub const V2_TIMESTAMP_WITH_META: u8 = 2;
    // 第三版引入已有块的分片校验和回填队列。
    pub const V3_FRAGMENT_CHECKSUMS_BACKFILL: u8 = 3;
    // 第六版固定命名空间宽度，并按标识模式字节选择编码。
    pub const V6_MIXED_CHUNK_ID_KEYS: u8 = 6;
    // 第七版允许一个块的元数据引用多个物理段。
    pub const V7_MULTI_EXTENT_CHUNKS: u8 = 7;
    // 正常打开完成后允许写入的目标格式版本。
    pub const LATEST_VERSION: u8 = Self::V7_MULTI_EXTENT_CHUNKS;

    // 仅接受明确可解释的版本，版本号小于最新版也未必受支持。
    fn is_supported_version(version: u8) -> bool {
        // 旧编码覆盖零至三版，后续只接受六版和七版，排除四、五版。
        Self::uses_v3_chunk_id_keys(version)
            || matches!(
                version,
                Self::V6_MIXED_CHUNK_ID_KEYS | Self::V7_MULTI_EXTENT_CHUNKS
            )
    }

    // 读取单字节格式版本，未写过版本键的库从零版开始。
    pub fn get_version(&self) -> Result<u8> {
        // 读取失败直接传播，不能把数据库错误降级为旧版本。
        match self.rocksdb.get(MetaKey::version_key())? {
            // 长度正确时先返回原始版本号，支持性由打开路径判断。
            Some(value) if value.len() == 1 => Ok(value[0]),
            // 版本键存在但长度异常属于无效格式。
            Some(value) => Err(Error::InvalidArg(format!(
                "invalid version: {:?}",
                value.as_ref()
            ))),
            // 缺键同时涵盖新建空库和未标版本的历史库。
            None => Ok(0),
        }
    }

    // 同步写入版本字节，调用方负责先完成该版本所依赖的迁移。
    pub fn set_version(&self, version: u8) -> Result<()> {
        // 将数据库写入结果直接上返，失败时不能宣告升级完成。
        self.rocksdb.put(MetaKey::version_key(), [version], true)
    }

    // 先完成旧格式兼容检查和历史迁移，再发布允许多段写入的版本。
    /// Complete legacy metadata upgrades before enabling V7 multi-extent writes.
    /// Legacy V0..V3 encoded keys must have a mode byte below 0x80 in their
    /// original IDs; verify this before any migration writes.
    pub(crate) fn upgrade_version(&self) -> Result<()> {
        // 后续阶段均按入口读到的版本选择，重开时从已发布版本继续。
        let version = self.get_version()?;
        // 未知版本在任何迁移写入前被拒绝。
        if !Self::is_supported_version(version) {
            return Err(Error::MetaError(format!(
                "unsupported database version {version}"
            )));
        }
        // 最新版也不能跳过宽度检查，否则已有主键会被错误解码。
        self.validate_format_prefix_len(version)?;
        // 已到目标版本时直接成功，重复调用不会再扫描回填队列。
        if version == Self::LATEST_VERSION {
            return Ok(());
        }
        // 需要升级的只读库无法通过正常入口打开，可由离线检查入口读取。
        if self.config.rocksdb.read_only {
            return Err(Error::MetaError(format!(
                "database version {version} requires a writable upgrade to V7"
            )));
        }

        // 只有零至三版需要确认全取反键能否直接沿用。
        if Self::uses_v3_chunk_id_keys(version) {
            // 在删除旧索引前检查主记录和独立访问记录，发现歧义则保留原库。
            self.check_legacy_chunk_id_markers()?;
            // 零版和一版的旧时间索引不满足携带元数据副本的要求。
            if version < Self::V2_TIMESTAMP_WITH_META {
                // 用独立批次清除旧索引，后续主记录改写分批执行。
                let mut batch = RocksDB::new_write_batch();
                // 只排入时间索引区间删除，不触及主记录。
                self.remove_range_mut(MetaKey::TIMESTAMP_KEY_PREFIX, &mut batch)?;
                // 先同步提交删除，后续迁移失败也不会回滚这一步。
                self.write(batch, true)?;
                // 从现有校验和改写主记录的实体标签，此调用不重建时间索引。
                self.upgrade_etag_to_checksum()?;
            }
            // 版本低于 V3 时重新扫描全部主键，上次中断前已登记的任务会被同键覆盖。
            if version < Self::V3_FRAGMENT_CHECKSUMS_BACKFILL {
                // 扫描旧主键逐块入队，实际计算由后台回填流程完成。
                self.add_existing_chunks_to_backfill()?;
            }
            // 将固定前缀宽度和六版标志放在同一新批次中。
            let mut batch = RocksDB::new_write_batch();
            // 同批发布两项，防止新编码生效却缺失切分依据。
            self.publish_v6_format_mut(&mut batch);
            // 同步写入六版后若最后一步失败，重开时可跳过旧格式迁移。
            self.write(batch, true)?;
        }
        // Publish the gate before a caller can persist multi-extent metadata.
        // 六版记录可沿用，先同步标记七版再允许调用方写入多段布局。
        self.set_version(Self::LATEST_VERSION)?;
        tracing::info!(
            "upgrade version {version} -> {} successful!",
            Self::LATEST_VERSION
        );
        Ok(())
    }

    // 通过旧键的物理顺序检查会被新解码器误认成有序标识的记录。
    /// V3 complements every ID byte, so original markers >= 0x80 are stored
    /// below 0x80. Within each namespace those unsafe keys precede all safe
    /// markers. Once a safe marker is reached, seek past the entire namespace
    /// instead of walking every chunk. Access-only records need the same check.
    fn check_legacy_chunk_id_markers(&self) -> Result<()> {
        // 最多输出十个冲突样本，避免损坏范围较大时日志失控。
        const MAX_DIAGNOSTICS: usize = 10;
        // 标志位位于类型字节和固定宽度命名空间之后。
        let prefix_len = self.config.prefix_len;
        // 记录实际发现并输出的样本数，达到上限后不再求总数。
        let mut invalid = 0;
        // 共用一个视图检查两类使用相同标识编码的键。
        let mut it = self.iterator();
        // 主记录与独立访问键都要检查，后者可能没有对应主记录。
        'families: for family in [
            MetaKey::CHUNK_META_KEY_PREFIX,
            MetaKey::ACCESS_TIMESTAMP_KEY_PREFIX,
        ] {
            // 每轮重新定位到当前类型的第一条记录。
            it.seek([family])?;
            // 在该类型内按命名空间推进，遇到安全标志后可整段跳过。
            while it.valid() {
                // 只检查键字节，无需读取或重写块内容。
                let key = it.key().unwrap();
                // 已越过本类记录，退出内层循环换下一个类型。
                if key.first() != Some(&family) {
                    break;
                }
                // 跳过类型字节再按配置宽度取标志，短键可能没有该字节。
                let Some(&marker) = key[1..].get(prefix_len) else {
                    // A short prefix or namespace-only ID has no mode marker.
                    // Do not skip its descendants, which may contain unsafe IDs.
                    // 无标志的键可能是其他标识的前缀，只前进一步以免漏检后继。
                    it.next();
                    continue;
                };
                // 旧编码取反后的标志小于 0x80，说明原标志会被新版按有序区域解释。
                if marker < 0x80 {
                    // 必须按旧规则逐字节还原，才能向操作者报告真实冲突标识。
                    let chunk_id = MetaKey::parse_v3_chunk_meta_key(key);
                    // 同时记录物理键和逻辑标识，便于定位不同编码下的同一条记录。
                    let diagnostic = format!(
                        "chunk_engine: refusing legacy ID upgrade: family={family} prefix_len={prefix_len} db_key={} chunk_id={}",
                        hex::encode(key),
                        hex::encode(&chunk_id),
                    );
                    eprintln!("{diagnostic}");
                    tracing::error!("{diagnostic}");
                    // 两类记录共用诊断限额，计数并非全库冲突总数。
                    invalid += 1;
                    // 达到样本上限就退出两层循环，已有证据足以拒绝升级。
                    if invalid == MAX_DIAGNOSTICS {
                        break 'families;
                    }
                    // 当前命名空间还可能有其他冲突键，继续逐个检查。
                    it.next();
                } else {
                    // 首个安全标志之后不会再有更小标志，截取类型和命名空间来计算后继。
                    let mut next_namespace = key[..1 + prefix_len].to_vec();
                    // Including the family byte handles an all-0xff namespace
                    // and prefix_len=0 by seeking to the next metadata family.
                    // 从右向左找小于 0xff 的字节，前缀为空或全为 0xff 时可向类型字节进位。
                    let last = next_namespace
                        .iter()
                        .rposition(|byte| *byte != 0xff)
                        .unwrap();
                    // 增加最右侧未达到最大值的字节，跨过当前命名空间。
                    next_namespace[last] += 1;
                    // 去掉进位点之后的字节，得到下一段最短的定位下界。
                    next_namespace.truncate(last + 1);
                    // 直接跳过剩余安全键，避免按块遍历大命名空间。
                    it.seek(next_namespace)?;
                }
            }
            // 正常退出每类扫描后检查迭代错误，防止漏检被当作兼容。
            it.status()?;
        }
        // 任一冲突都会阻止后续升级，已输出的数量受样本上限约束。
        if invalid != 0 {
            return Err(Error::MetaError(format!(
                "cannot upgrade legacy metadata to V6: chunk ID markers >= 0x80 exist; printed {invalid} key(s) to stderr (limit {MAX_DIAGNOSTICS})"
            )));
        }
        Ok(())
    }

    // 在调用方写批中同时登记混合编码版本和固定前缀宽度。
    fn publish_v6_format_mut(&self, batch: &mut WriteBatch) {
        // 即使宽度为零也显式写入，转换范围已在升级前检查。
        batch.put(
            MetaKey::used_size_prefix_len_key(),
            (self.config.prefix_len as u32).to_le_bytes(),
        );
        // 六版标识与解码所需的宽度同批生效。
        batch.put(MetaKey::version_key(), [Self::V6_MIXED_CHUNK_ID_KEYS]);
    }

    // 把旧库现存主记录逐个登记到分片校验和回填队列。
    fn add_existing_chunks_to_backfill(&self) -> Result<()> {
        // 按编码后的写批大小每满 16 MiB 提交一次，任务条数随标识长度而变。
        const BATCH_SIZE_BYTES: usize = 16 << 20;
        // 任务键使用普通写批，不涉及位置或容量变动。
        let mut batch = RocksDB::new_write_batch();
        // 在同一个主记录视图中遍历，写回的队列键不会成为扫描目标。
        let mut it = self.iterator();
        // 每个主键生成一个回填任务，无需读取元数据内容。
        it.iterate(MetaKey::chunk_meta_key_prefix(), |key, _| {
            // 此时尚未发布六版，必须用旧取反规则恢复完整标识。
            let chunk_id = MetaKey::parse_v3_chunk_meta_key(key);
            // 同一块重复入队覆盖同一空值键，便于迁移中断后再扫描。
            self.add_backfill_mut(&chunk_id, &mut batch);
            // 达到字节阈值就提交，最后一个任务可能让批次略超阈值。
            if batch.size_in_bytes() >= BATCH_SIZE_BYTES {
                // 取走满批并换入空批，阶段性提交不单独请求同步。
                self.write(std::mem::take(&mut batch), false)?;
            }
            Ok(())
        })?;
        // 仅在存在尾批时执行此处的同步写。
        if !batch.is_empty() {
            // 尾批写入失败时上层不会继续发布新版格式。
            self.write(batch, true)?;
        }
        Ok(())
    }

    // 用现有校验和的小端字节重设每条主记录的实体标签并统计改写条数。
    pub fn upgrade_etag_to_checksum(&self) -> Result<u64> {
        // 以 16 MiB 为分批阈值，最后一条主记录可能使写批超过该值。
        const BATCH_SIZE_BYTES: usize = 16 << 20;

        // 普通写批只替换原键的值，物理位置和容量不变。
        let mut write_batch = RocksDB::new_write_batch();
        // 固定一次遍历视图，分批覆盖的记录不会重新参与计数。
        let mut it = self.iterator();
        // 按成功组批的主记录计数，整次迁移成功后才返回。
        let mut total: u64 = 0;

        // 顺序扫描主记录，回调失败会终止遍历，已提交的批次仍保留。
        it.iterate(MetaKey::chunk_meta_key_prefix(), |key, value| {
            // 从原值解码出完整布局，只替换标签字段。
            let mut chunk_meta = ChunkMeta::deserialize(value)
                .map_err(|e| Error::deserialize_err("ChunkMeta", "upgrade_etag", value, e))?;
            // 标签由已有校验和确定，重试时重复赋值得到相同字节。
            chunk_meta.etag = ETag::from(chunk_meta.checksum.to_le_bytes().as_slice());
            // 借用线程缓冲重新编码修改后的整条元数据。
            Self::with_tls_bytes(|bytes| {
                // 序列化失败时不把残缺值写进当前批次。
                chunk_meta
                    .serialize_to(bytes)
                    .map_err(|e| Error::serialize_err("ChunkMeta", "upgrade_etag", e))?;
                // 沿用迭代器给出的原始物理键，避免改变历史标识编码。
                write_batch.put(key, &bytes[..]);
                Ok(())
            })?;
            // 一条完整记录入批后增加改写计数。
            total += 1;

            // 每轮检查当前批大小，达到阈值后提交本批并腾出缓冲空间。
            if write_batch.size_in_bytes() >= BATCH_SIZE_BYTES {
                // 换入空批继续扫描，阶段写失败则停止升级。
                self.write(std::mem::take(&mut write_batch), false)?;
            }
            Ok(())
        })?;

        // 只有未提交的尾批非空时才在此请求同步。
        if !write_batch.is_empty() {
            // 同步提交剩余记录，写错时不返回成功条数。
            self.write(write_batch, true)?;
        }

        // 返回遍历改写的主记录总数，不代表标签实际变化的数量。
        Ok(total)
    }

    // 按单字节记录类型排入整段删除，保留块定位和容量核算所依赖的键。
    pub fn remove_range_mut(&self, prefix: u8, write_batch: &mut WriteBatch) -> Result<()> {
        // 禁止整段清除主记录、组位图、位置归属、容量总量和固定前缀长度。
        if prefix == MetaKey::CHUNK_META_KEY_PREFIX
            || prefix == MetaKey::GROUP_BITS_KEY_PERFIX
            || prefix == MetaKey::POS_TO_CHUNK_KEY_PREFIX
            || prefix == MetaKey::USED_SIZE_KEY_PREFIX
            || prefix == MetaKey::USED_SIZE_PREFIX_LEN_KEY
        {
            // 保护范围命中时返回参数错误，借入的写批不会增加删除操作。
            return Err(Error::InvalidArg(format!("invalid remove range: {prefix}")));
        }

        // 删除从当前类型起到下一类型之前的所有键，调用方须传入可递增的类型字节。
        write_batch.delete_range(&[prefix], &[prefix + 1]);
        Ok(())
    }

    // 将块标识登记为待补算分片校验和的任务。
    /// Add a chunk ID to the backfill queue.
    pub fn add_backfill_mut(&self, chunk_id: &[u8], write_batch: &mut WriteBatch) {
        // 任务按完整标识构键，同一块不会因重复登记产生多个任务。
        let key = MetaKey::backfill_key(chunk_id);
        // 空值仅表示任务存在，实际元数据由回填时重新获取。
        write_batch.put(key, []);
    }

    // 块已删除、内联或已有分片校验和时直接撤销任务，锁外计算后发现缓存对象变化也走此路径。
    /// Remove a chunk ID from the backfill queue.
    pub fn remove_backfill(&self, chunk_id: &[u8], sync: bool) -> Result<()> {
        // 只定位回填任务，不删除对应主记录。
        let key = MetaKey::backfill_key(chunk_id);
        // 按指定同步选项立即提交删除并返回底层结果。
        self.rocksdb.delete(key, sync)
    }

    // 成功回填时将任务删除和元数据更新安排在同一次写入中。
    /// Remove a chunk ID from the backfill queue in a write batch.
    pub fn remove_backfill_mut(&self, chunk_id: &[u8], write_batch: &mut WriteBatch) {
        // 仅向借入的批次追加删除，后续编码失败仍可放弃整批。
        write_batch.delete(MetaKey::backfill_key(chunk_id));
    }

    // 回填线程重获缓存条目并核对仍是原对象后，用新校验和替换主记录。
    /// Update the chunk meta with new fragment checksums.
    pub fn update_fragment_checksums_mut(
        &self,
        chunk_id: &[u8],
        chunk_meta: &ChunkMeta,
        write_batch: &mut WriteBatch,
    ) -> Result<()> {
        // 通过当前标识编码定位主键，此路径不刷新时间索引副本。
        let chunk_meta_key = MetaKey::chunk_meta_key(chunk_id, self.config.prefix_len);
        // 使用线程缓冲承接调用方已补算校验和的完整元数据。
        Self::with_tls_bytes(|bytes| {
            // 编码错误使外层同时放弃队列删除，避免丢失待完成任务。
            chunk_meta.serialize_to(bytes).map_err(|e| {
                Error::serialize_err("ChunkMeta", "update_fragment_checksums_mut", e)
            })?;
            // 同批写成功后调用方才会用新对象替换缓存条目。
            write_batch.put(chunk_meta_key, bytes.as_slice());
            Ok(())
        })
    }

    // 按回填键数量统计当前视图中尚未撤销的任务。
    /// Count the remaining backfill chunks.
    pub fn count_backfill(&self) -> Result<u64> {
        // 为这次统计建立独立的迭代视图。
        let mut it = self.iterator();
        // 遍历器负责按前缀计数和检查状态，空回调无需读取块内容。
        let count = it.iterate(MetaKey::backfill_key_prefix(), |_, _| Ok(()))?;
        Ok(count as u64)
    }

    // 打开数据库时从尚存的分代脏键推导新写入的起始代号。
    fn init_dirty_epoch(&mut self) -> Result<()> {
        // 未发现分代记录时最大值保持零，首次写入使用第一代。
        let mut max_epoch = 0;
        // 引擎尚未共享此实例，可在初始化阶段独占设置代号。
        let mut it = self.iterator();
        // 只扫描带代号的新格式键，旧式标记没有可复用的代号。
        it.iterate(MetaKey::dirty_chunk_epoch_key_prefix(), |key, _| {
            // 从键中解析代号，损坏的分代键会阻止打开。
            let (epoch, _) = MetaKey::parse_dirty_chunk_epoch_key(key)?;
            // 跨所有块保留最大代号，不能仅参考某个命名空间。
            max_epoch = max_epoch.max(epoch);
            Ok(())
        })?;
        // No delayed batch or cleanup survives a process restart. Existing
        // keys are the only epochs that must not be reused by new writes.
        // 重启后没有上次进程的延迟写批，只需避开库中仍存在的代号。
        let next = max_epoch
            // 达到整数上限则报错，不能回绕并复用旧代。
            .checked_add(1)
            .ok_or_else(|| Error::MetaError("dirty epoch exhausted".into()))?;
        // 按与写入和清理相同的原子顺序发布初始代号。
        self.dirty_epoch.store(next, Ordering::SeqCst);
        Ok(())
    }

    // 调用方完成物理写入后才取代号，脏标记和对应主记录或在写日志同批发布。
    /// Mark a chunk dirty AFTER its physical writes have completed. Publish
    /// this marker in the same batch as the corresponding metadata or WAL.
    /// Sampling the epoch before I/O would let a cleanup miss unsynced data.
    pub fn add_dirty_chunk_mut(&self, chunk_id: &[u8], write_batch: &mut WriteBatch) {
        // 与清理方的原子递增排序，读到旧代说明数据写入先于本轮切换完成。
        let epoch = self.dirty_epoch.load(Ordering::SeqCst);
        // 同一块跨代使用不同键，旧代清理不能删除新一轮写入的标记。
        let key = MetaKey::dirty_chunk_epoch_key(epoch, chunk_id);
        // 空值只标识该代有过写入，同代同块的多次写入共用一键。
        write_batch.put(key, []);
    }

    // 在单个快照内遍历旧式脏键和不超过指定代号的分代脏键。
    /// Visit a single snapshot of legacy markers and epochs up to `max_epoch`.
    fn for_each_dirty_chunk(
        &self,
        max_epoch: u64,
        mut visit: impl FnMut(&[u8], Bytes) -> Result<()>,
    ) -> Result<()> {
        // 两次前缀定位复用同一游标，避免统计或清理混用两个时间点的记录。
        let mut it = self.iterator();
        // 先访问无代号的历史标记，再按代号升序访问新格式标记。
        for prefix in [
            MetaKey::dirty_chunk_key_prefix(),
            MetaKey::dirty_chunk_epoch_key_prefix(),
        ] {
            // 每类标记从自己的类型字节开始扫描。
            it.seek(&prefix)?;
            // 每轮处理一个物理标记，同一块可能跨代多次出现。
            while it.valid() {
                // 保留当前原始键供回调精确删除，避免只按块标识误删其他代。
                let key = it.key().unwrap();
                // 超出当前标记区后停止本轮，不能把后面的索引键当脏键。
                if !key.starts_with(prefix.as_ref()) {
                    break;
                }
                // 旧式标记不受代号上界限制，每轮清理都可以纳入。
                let chunk_id = if key[0] == MetaKey::DIRTY_CHUNK_KEY_PREFIX {
                    // 去掉旧类型字节并校验标识格式。
                    MetaKey::parse_dirty_chunk_key(key)?
                } else {
                    // 新格式同时还原大端代号和完整标识。
                    let (epoch, chunk_id) = MetaKey::parse_dirty_chunk_epoch_key(key)?;
                    // 大端代号在键中递增，首个超界键之后的标记都应留待后续处理。
                    if epoch > max_epoch {
                        break;
                    }
                    chunk_id
                };
                // 回调借用物理键并接收独立的标识，回调失败立即中止遍历。
                visit(key, chunk_id)?;
                // 回调返回后才移动游标，前一个键的借用到此结束。
                it.next();
            }
            // 切换前缀前检查状态，避免重新定位掩盖上一轮读错误。
            it.status()?;
        }
        Ok(())
    }

    // 启动检查通过或运行中清理时，先切换代号，再同步块文件系统并分批删除已覆盖的标记。
    /// Seal the current epoch, sync its physical data, then remove its markers.
    /// `sync` must flush the chunk filesystem and report any failure. Startup
    /// data recovery must finish before this method is used for maintenance.
    ///
    /// A writer that sampled an old epoch finished its I/O before the switch,
    /// so even a late marker is safe to delete after `sync`. A marker published
    /// after the cleanup snapshot can remain until the next cleanup. Writers
    /// sampling a newer epoch use different keys and cannot be deleted here.
    /// Concurrent cleanups each keep their own cutoff; failed syncs never roll
    /// the epoch back. Returns distinct chunk IDs in the cleaned snapshot,
    /// which may still have newer markers or also be visited by another cleanup.
    pub fn sync_and_clear_dirty_chunks(&self, sync: impl FnOnce() -> Result<()>) -> Result<u64> {
        // 按物理标记数每四千零九十六条提交一次，区别于去重后的块数。
        const BATCH_SIZE: usize = 4096;
        // 原子更新返回切换前的值，作为本轮包含在内的最大代号。
        let cutoff = self
            .dirty_epoch
            // 并发清理各自取得独立上界，竞争重试时只计算新代号。
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |epoch| {
                // 加一溢出时拒绝切换，避免代号回绕导致误删。
                epoch.checked_add(1)
            })
            .map_err(|_| Error::MetaError("dirty epoch exhausted".into()))?;
        // 同步失败时本轮不发出删除操作，也不回退代号，其他清理仍可按各自上界继续。
        sync()?;

        // New writes never use legacy keys. All epoch keys selected below
        // refer to I/O covered by this sync, even if published after it.
        // 用集合合并同一块的旧式标记和多代记录，按块报告数量。
        let mut cleared = FastHashSet::default();
        // 文件系统同步成功后才准备数据库删除批次。
        let mut write_batch = RocksDB::new_write_batch();
        // 旧代写批若在快照建立后才提交，本轮看不到它，下轮仍会扫描此前各代。
        self.for_each_dirty_chunk(cutoff, |key, chunk_id| {
            // 按原始键精确删除，不影响同一块新代的标记。
            write_batch.delete(key);
            // 同一标识不论对应多少删除操作都只计一次。
            cleared.insert(chunk_id);
            // 批次大小按删除操作计数，不能用已去重的块数判断。
            if write_batch.len() >= BATCH_SIZE {
                // 先提交满批且暂不请求同步，后续出错不会撤销已提交的批次。
                self.write(std::mem::take(&mut write_batch), false)?;
            }
            Ok(())
        })?;
        // An empty final batch also syncs previous full batches, including the
        // case where the marker count is an exact multiple of BATCH_SIZE.
        // 只要曾选中标记就执行最终同步，即使刚好整批提交完毕。
        if !cleared.is_empty() {
            // 尾批为空也发起同步写，覆盖之前未单独请求同步的满批。
            self.write(write_batch, true)?;
        }
        // 返回本轮选中的不同块数，同一块仍可能有新代标记，并发清理也可能重复计到它。
        Ok(cleared.len() as u64)
    }

    // 汇总所有格式和代号的脏块标识，供恢复路径逐块检查。
    /// Query distinct dirty chunk IDs, including legacy and multiple epochs.
    pub fn query_dirty_chunks(&self) -> Result<Vec<Bytes>> {
        // 每个逻辑块只需保留一份标识，即使存在多条物理标记。
        let mut ids = FastHashSet::default();
        // 以最大代号遍历整个快照，包含当前仍可写入的代。
        self.for_each_dirty_chunk(u64::MAX, |_, chunk_id| {
            // 只保留块标识，查询不会删除原始标记。
            ids.insert(chunk_id);
            Ok(())
        })?;
        // 将集合所有权转为列表，返回次序不承诺与数据库一致。
        Ok(ids.into_iter().collect())
    }

    // 统计不同脏块的数量，成本包括全量遍历和标识去重。
    /// Count the number of dirty chunks.
    pub fn count_dirty_chunks(&self) -> Result<u64> {
        // 沿用查询的错误传播和去重规则，不能直接把物理键数当作块数。
        Ok(self.query_dirty_chunks()?.len() as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sync_test_store(prefix_len: usize) -> (tempfile::TempDir, MetaStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = MetaStore::open(&MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            prefix_len,
        })
        .unwrap();
        (dir, store)
    }

    fn persist_recovery_chunks(store: &MetaStore, chunks: &[(&[u8], ChunkMeta, bool)]) {
        let mut batch = RocksDB::new_write_batch();
        for (id, meta, is_remove) in chunks {
            store
                .persist_writing_chunk_mut(id, meta, *is_remove, &mut batch)
                .unwrap();
        }
        store.write(batch, true).unwrap();
    }

    fn recovery_group_state(store: &MetaStore, group: GroupId) -> GroupState {
        match store.rocksdb.get(MetaKey::group_bits_key(group)).unwrap() {
            Some(bits) => GroupState::from(bits.as_ref()).unwrap(),
            None => GroupState::empty(),
        }
    }

    #[test]
    fn test_multi_extent_commit_preserves_shared_positions_and_accounts_capacity() {
        let (_dir, store) = sync_test_store(1);
        let group = GroupId::new(CHUNK_SIZE_SMALL, 0, 0);
        let initial = ChunkMeta {
            pos: Position::new(group, 0),
            len: CHUNK_SIZE_SMALL.0 as u32,
            ..Default::default()
        };
        store.add_chunk(b"p/chunk", &initial, true).unwrap();
        let grown = ChunkMeta {
            additional_positions: vec![Position::new(group, 1)].into(),
            len: initial.len + 1,
            ..initial.clone()
        };
        store
            .move_chunk(b"p/chunk", &initial, &grown, true)
            .unwrap();
        assert_eq!(store.query_used_size(b"p").unwrap(), 2 * CHUNK_SIZE_SMALL.0);
        assert_eq!(recovery_group_state(&store, group).count(), 2);
        for pos in grown.positions() {
            assert_eq!(
                store
                    .rocksdb
                    .get(MetaKey::pos_to_chunk_key(pos))
                    .unwrap()
                    .unwrap()
                    .as_ref(),
                b"p/chunk"
            );
        }
        // Replacing the head while retaining the old second extent exercises
        // position set differences independently of their logical indices.
        let moved = ChunkMeta {
            pos: Position::new(group, 2),
            ..grown.clone()
        };
        store.move_chunk(b"p/chunk", &grown, &moved, true).unwrap();
        assert_eq!(store.query_used_size(b"p").unwrap(), 2 * CHUNK_SIZE_SMALL.0);
        assert!(!recovery_group_state(&store, group).check(0));
        assert!(recovery_group_state(&store, group).check(1));
        assert!(recovery_group_state(&store, group).check(2));
        assert_eq!(store.get_chunk_meta(b"p/chunk").unwrap().unwrap(), moved);
        store.remove(b"p/chunk", &moved, true).unwrap();
        assert_eq!(store.query_used_size(b"p").unwrap(), 0);
        assert!(recovery_group_state(&store, group).is_empty());
        for pos in moved.positions() {
            assert!(store
                .rocksdb
                .get(MetaKey::pos_to_chunk_key(pos))
                .unwrap()
                .is_none());
        }
    }

    #[test]
    fn test_multi_extent_recovery_reserves_only_new_tail() {
        let (_dir, mut store) = sync_test_store(1);
        let group = GroupId::new(CHUNK_SIZE_SMALL, 0, 0);
        let committed = ChunkMeta {
            pos: Position::new(group, 0),
            additional_positions: vec![Position::new(group, 1)].into(),
            len: 2 * CHUNK_SIZE_SMALL.0 as u32,
            ..Default::default()
        };
        store.add_chunk(b"p/chunk", &committed, true).unwrap();
        let mut pending = committed.clone();
        let tail = Position::new(group, 2);
        pending.additional_positions.push(tail);
        pending.len += 1;
        persist_recovery_chunks(&store, &[(b"p/chunk", pending.clone(), false)]);
        let recovered = store.occupy_uncommitted_positions().unwrap();
        assert_eq!(recovered[0].2, vec![tail]);
        assert_eq!(recovered, store.occupy_uncommitted_positions().unwrap());
        assert_eq!(recovery_group_state(&store, group).count(), 3);
        // Temporary pending reservations never contribute to committed usage.
        assert_eq!(
            store.query_used_size(b"p").unwrap(),
            committed.capacity() as u64
        );
        store.vacate_uncommitted_positions(recovered).unwrap();
        assert_eq!(recovery_group_state(&store, group).count(), 2);
        assert!(!recovery_group_state(&store, group).check(tail.index()));
        for pos in committed.positions() {
            assert_eq!(
                store
                    .rocksdb
                    .get(MetaKey::pos_to_chunk_key(pos))
                    .unwrap()
                    .unwrap()
                    .as_ref(),
                b"p/chunk"
            );
        }
    }

    #[test]
    fn test_multi_extent_recovery_rejects_secondary_owner_collision_atomically() {
        let (_dir, mut store) = sync_test_store(1);
        let group = GroupId::new(CHUNK_SIZE_SMALL, 0, 0);
        let owner = ChunkMeta {
            pos: Position::new(group, 0),
            ..Default::default()
        };
        store.add_chunk(b"p/owner", &owner, true).unwrap();
        let pending = ChunkMeta {
            pos: Position::new(group, 1),
            additional_positions: vec![owner.pos].into(),
            len: CHUNK_SIZE_SMALL.0 as u32 + 1,
            ..Default::default()
        };
        persist_recovery_chunks(&store, &[(b"p/pending", pending.clone(), false)]);
        assert!(matches!(
            store.occupy_uncommitted_positions(),
            Err(Error::MetaError(_))
        ));
        assert_eq!(recovery_group_state(&store, group).count(), 1);
        assert!(store
            .rocksdb
            .get(MetaKey::pos_to_chunk_key(pending.pos))
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_v6_contiguous_metadata_upgrades_to_v7_without_rewriting_records() {
        let (dir, store) = sync_test_store(1);
        let meta = ChunkMeta {
            pos: Position::default(),
            ..Default::default()
        };
        store.add_chunk(b"p/chunk", &meta, true).unwrap();
        let key = MetaKey::chunk_meta_key(b"p/chunk", 1);
        let old_bytes = store.rocksdb.get(&key).unwrap().unwrap().as_ref().to_vec();
        store
            .set_version(MetaStore::V6_MIXED_CHUNK_ID_KEYS)
            .unwrap();
        let mut config = store.config.clone();
        drop(store);
        config.rocksdb.create = false;
        config.rocksdb.read_only = true;
        assert!(matches!(MetaStore::open(&config), Err(Error::MetaError(_))));
        config.rocksdb.read_only = false;
        let store = MetaStore::open(&config).unwrap();
        assert_eq!(
            store.get_version().unwrap(),
            MetaStore::V7_MULTI_EXTENT_CHUNKS
        );
        assert_eq!(store.get_chunk_meta(b"p/chunk").unwrap().unwrap(), meta);
        assert_eq!(store.rocksdb.get(key).unwrap().unwrap().as_ref(), old_bytes);
        drop(store);
        drop(dir);
    }

    #[test]
    fn test_recovery_rejects_pending_collision_with_committed_position() {
        for missing_mapping in [false, true] {
            let (_dir, mut store) = sync_test_store(1);
            let meta = ChunkMeta::default();
            store.add_chunk(b"a/chunk", &meta, true).unwrap();
            persist_recovery_chunks(&store, &[(b"b/chunk", meta.clone(), false)]);
            let key = MetaKey::pos_to_chunk_key(meta.pos);
            if missing_mapping {
                store.rocksdb.delete(&key, true).unwrap();
            }

            assert!(matches!(
                store.occupy_uncommitted_positions(),
                Err(Error::MetaError(_))
            ));
            assert_eq!(store.config.prefix_len, 1);
            let owner = store.rocksdb.get(key).unwrap();
            assert_eq!(
                owner.as_ref().map(|owner| owner.as_ref()),
                if missing_mapping {
                    None
                } else {
                    Some(b"a/chunk".as_slice())
                }
            );
            assert!(recovery_group_state(&store, meta.pos.group_id()).check(meta.pos.index()));
        }
    }

    #[test]
    fn test_recovery_rejects_pending_collision_before_publishing_batch() {
        let (_dir, mut store) = sync_test_store(1);
        let meta = ChunkMeta::default();
        persist_recovery_chunks(
            &store,
            &[
                (b"a/chunk", meta.clone(), false),
                (b"b/chunk", meta.clone(), false),
            ],
        );

        assert!(matches!(
            store.occupy_uncommitted_positions(),
            Err(Error::MetaError(message)) if message.contains("uncommitted position owner conflict")
        ));
        assert!(store
            .rocksdb
            .get(MetaKey::pos_to_chunk_key(meta.pos))
            .unwrap()
            .is_none());
        assert!(recovery_group_state(&store, meta.pos.group_id()).is_empty());
        for id in [b"a/chunk", b"b/chunk"] {
            assert!(store
                .rocksdb
                .get(MetaKey::writing_chunk_key(id))
                .unwrap()
                .is_some());
        }
    }

    #[test]
    fn test_recovery_does_not_validate_committed_reverse_mapping() {
        for cow in [false, true] {
            for missing_mapping in [false, true] {
                let (_dir, mut store) = sync_test_store(1);
                let meta = ChunkMeta::default();
                store.add_chunk(b"a/chunk", &meta, true).unwrap();
                let mut writing_meta = meta.clone();
                writing_meta.chunk_ver += 1;
                if cow {
                    writing_meta.pos = Position::new(meta.pos.group_id(), 1);
                }
                persist_recovery_chunks(&store, &[(b"a/chunk", writing_meta.clone(), false)]);
                let key = MetaKey::pos_to_chunk_key(meta.pos);
                if missing_mapping {
                    store.rocksdb.delete(&key, true).unwrap();
                } else {
                    store.rocksdb.put(&key, b"b/chunk", true).unwrap();
                }

                // Recovery trusts committed metadata and only checks conflicts
                // for independent pending positions before reserving them.
                let recovered = store.occupy_uncommitted_positions().unwrap();
                assert_eq!(
                    recovered,
                    vec![(
                        b"a/chunk".as_slice().into(),
                        writing_meta.clone(),
                        if cow { vec![writing_meta.pos] } else { vec![] },
                        false
                    )]
                );
                let owner = store.rocksdb.get(key).unwrap();
                assert_eq!(
                    owner.as_ref().map(|owner| owner.as_ref()),
                    if missing_mapping {
                        None
                    } else {
                        Some(b"b/chunk".as_slice())
                    }
                );
                let bits = recovery_group_state(&store, meta.pos.group_id());
                assert_eq!(bits.count(), if cow { 2 } else { 1 });
                assert!(bits.check(meta.pos.index()));
                if cow {
                    assert_eq!(
                        store
                            .rocksdb
                            .get(MetaKey::pos_to_chunk_key(writing_meta.pos))
                            .unwrap()
                            .unwrap()
                            .as_ref(),
                        b"a/chunk"
                    );
                }
                store.vacate_uncommitted_positions(recovered).unwrap();
                assert_eq!(recovery_group_state(&store, meta.pos.group_id()).count(), 1);
            }
        }
    }

    #[test]
    fn test_recovery_append_cow_inline_and_idempotent_occupy() {
        let (_dir, mut store) = sync_test_store(1);
        let group = GroupId::default();
        let meta_at = |index| ChunkMeta {
            pos: Position::new(group, index),
            ..Default::default()
        };
        let inline = ChunkMeta {
            pos: Position::null(),
            ..Default::default()
        };
        let committed = [
            (b"p/append".as_slice(), meta_at(0)),
            (b"p/remove", meta_at(1)),
            (b"p/cow", meta_at(2)),
            (b"p/to-inline", meta_at(3)),
            (b"p/from-inline", inline.clone()),
        ];
        for (id, meta) in &committed {
            store.add_chunk(id, meta, true).unwrap();
        }
        let mut append = meta_at(0);
        append.chunk_ver += 1;
        append.len += 1;
        persist_recovery_chunks(
            &store,
            &[
                (b"p/append", append, false),
                (b"p/remove", meta_at(1), true),
                (b"p/cow", meta_at(4), false),
                (b"p/to-inline", inline.clone(), false),
                (b"p/from-inline", meta_at(5), false),
                (b"p/new", meta_at(6), false),
                (b"p/new-inline", inline, false),
            ],
        );

        let recovered = store.occupy_uncommitted_positions().unwrap();
        assert_eq!(recovered.len(), 7);
        assert_eq!(
            recovered
                .iter()
                .filter(|(_, _, occupied, _)| !occupied.is_empty())
                .count(),
            3
        );
        for (id, meta, occupied, is_remove) in &recovered {
            assert_eq!(
                !occupied.is_empty(),
                [b"p/cow".as_slice(), b"p/from-inline", b"p/new"].contains(&id.as_ref())
            );
            assert_eq!(*is_remove, id.as_ref() == b"p/remove");
            if !meta.pos.is_null() {
                assert_eq!(
                    store
                        .rocksdb
                        .get(MetaKey::pos_to_chunk_key(meta.pos))
                        .unwrap()
                        .unwrap()
                        .as_ref(),
                    id.as_ref()
                );
            }
        }
        assert_eq!(recovery_group_state(&store, group).count(), 7);
        assert!(store
            .rocksdb
            .get(MetaKey::pos_to_chunk_key(Position::null()))
            .unwrap()
            .is_none());

        // A restart after occupy but before vacate must preserve the original owner.
        assert_eq!(recovered, store.occupy_uncommitted_positions().unwrap());
        store.vacate_uncommitted_positions(recovered).unwrap();
        let bits = recovery_group_state(&store, group);
        assert_eq!(bits.count(), 4);
        for (id, meta) in &committed {
            if !meta.pos.is_null() {
                assert_eq!(
                    store
                        .rocksdb
                        .get(MetaKey::pos_to_chunk_key(meta.pos))
                        .unwrap()
                        .unwrap()
                        .as_ref(),
                    *id
                );
                assert!(bits.check(meta.pos.index()));
            }
        }
        for index in 4..7 {
            let pos = Position::new(group, index);
            assert!(!bits.check(index));
            assert!(store
                .rocksdb
                .get(MetaKey::pos_to_chunk_key(pos))
                .unwrap()
                .is_none());
        }
    }

    fn sync_committed_page(
        store: &MetaStore,
        prefix: &[u8],
        begin: &SyncChunkBoundary,
        upper: &SyncChunkBoundary,
        max: u64,
    ) -> Result<SyncChunkPage> {
        store.validate_sync_chunk_page(prefix, begin, upper, max)?;
        let mut it = store.sync_chunk_iterator(prefix, begin, max)?;
        store.query_sync_chunk_page_from_iterator(&mut it, prefix, begin, upper, max)
    }

    #[test]
    fn test_sync_page_validation_and_empty_ranges() {
        use SyncChunkBoundary::{ChunkId, End, Start};
        let (_dir, store) = sync_test_store(1);
        assert!(matches!(
            sync_committed_page(&store, b"p", &Start, &End, 0),
            Err(Error::InvalidArg(_))
        ));
        for prefix in [b"".as_slice(), b"pp"] {
            assert!(matches!(
                sync_committed_page(&store, prefix, &Start, &End, 1),
                Err(Error::InvalidArg(_))
            ));
        }
        let empty_id = ChunkId(Bytes::new());
        for (begin, upper) in [(&End, &Start), (&empty_id, &Start), (&End, &empty_id)] {
            assert!(matches!(
                sync_committed_page(&store, b"p", begin, upper, 1),
                Err(Error::InvalidArg(_))
            ));
        }
        for bound in [&Start, &empty_id, &End] {
            let page = sync_committed_page(&store, b"p", bound, bound, 1).unwrap();
            assert!(page.entries.is_empty());
            assert_eq!(&page.covered_end, bound);
            assert!(page.reached_upper_bound);
        }
        let page = sync_committed_page(&store, b"p", &Start, &End, u64::MAX).unwrap();
        assert!(page.entries.is_empty());
        assert_eq!(page.covered_end, End);
        assert!(page.reached_upper_bound);
    }

    #[test]
    fn test_sync_page_binary_order_prefix_isolation_and_limit() {
        use SyncChunkBoundary::{ChunkId, End, Start};
        let (_dir, store) = sync_test_store(2);
        let prefix = [0x00, 0xff];
        let ids: &[&[u8]] = &[&[], &[0xff], &[0xff, 0], &[0xff, 0xff], &[0], &[0, 0]];
        for (index, id) in ids.iter().enumerate() {
            let meta = ChunkMeta {
                chain_ver: 17,
                chunk_ver: index as u32,
                checksum: 100 + index as u32,
                ..Default::default()
            };
            let mut full_id = prefix.to_vec();
            full_id.extend_from_slice(id);
            store.add_chunk(&full_id, &meta, false).unwrap();
            // Corrupt access fields would fail the old full query; sync must not
            // read this separate key space at all.
            store
                .rocksdb
                .put(MetaKey::access_timestamp_key(&full_id, 2), [], false)
                .unwrap();
        }
        store
            .add_chunk(&[0, 0xfe, 0xff], &ChunkMeta::default(), false)
            .unwrap();
        store
            .add_chunk(&[1, 0xff, 0xff], &ChunkMeta::default(), false)
            .unwrap();

        let mut begin = Start;
        let mut collected = Vec::new();
        for (index, expected_id) in ids.iter().enumerate() {
            let page = sync_committed_page(&store, &prefix, &begin, &End, 1).unwrap();
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].0.as_slice(), *expected_id);
            assert_eq!(
                page.entries[0].1,
                SyncChunkMeta {
                    chain_ver: 17,
                    chunk_ver: index as u32,
                    checksum: 100 + index as u32,
                    uncommitted: false,
                }
            );
            assert!(page.covered_end > begin);
            if index + 1 < ids.len() {
                assert_eq!(page.covered_end, ChunkId(Bytes::from(ids[index + 1])));
                assert!(!page.reached_upper_bound);
            } else {
                assert_eq!(page.covered_end, End);
                assert!(page.reached_upper_bound);
            }
            collected.extend(page.entries);
            begin = page.covered_end;
        }
        assert_eq!(collected.len(), ids.len());
        let empty = sync_committed_page(&store, &[2, 0xff], &Start, &End, 1).unwrap();
        assert!(empty.entries.is_empty());
        assert_eq!(empty.covered_end, End);
    }

    #[test]
    fn test_sync_page_deleted_boundary_and_bounded_subpages() {
        use SyncChunkBoundary::{ChunkId, End, Start};
        let (_dir, store) = sync_test_store(1);
        for id in b"abcdef" {
            store
                .add_chunk(&[b'p', *id], &ChunkMeta::default(), false)
                .unwrap();
        }
        let first = sync_committed_page(&store, b"p", &Start, &End, 1).unwrap();
        assert_eq!(first.entries[0].0.as_slice(), b"f");
        assert_eq!(first.covered_end, ChunkId(Bytes::from(b"e".as_slice())));
        store
            .rocksdb
            .delete(MetaKey::chunk_meta_key(b"pe", 1), false)
            .unwrap();

        let upper = ChunkId(Bytes::from(b"a".as_slice()));
        let mut begin = first.covered_end;
        let mut ids = Vec::new();
        loop {
            let page = sync_committed_page(&store, b"p", &begin, &upper, 1).unwrap();
            assert!(page.covered_end > begin);
            for (id, _) in page.entries {
                assert!(begin.cmp_chunk_id(&id).is_le());
                assert!(upper.cmp_chunk_id(&id).is_gt());
                ids.push(id);
            }
            begin = page.covered_end;
            if page.reached_upper_bound {
                break;
            }
        }
        assert_eq!(begin, upper);
        assert_eq!(
            ids,
            vec![
                Bytes::from(b"d".as_slice()),
                Bytes::from(b"c".as_slice()),
                Bytes::from(b"b".as_slice())
            ]
        );
    }

    #[test]
    fn test_sync_page_metadata_errors_and_boundary_only_record() {
        use SyncChunkBoundary::{ChunkId, End, Start};
        let (_dir, store) = sync_test_store(0);
        store.add_chunk(b"b", &ChunkMeta::default(), false).unwrap();
        store
            .rocksdb
            .put(MetaKey::chunk_meta_key(b"a", 0), [], false)
            .unwrap();

        let first = sync_committed_page(&store, b"", &Start, &End, 1).unwrap();
        assert_eq!(first.entries[0].0.as_slice(), b"b");
        assert_eq!(first.covered_end, ChunkId(Bytes::from(b"a".as_slice())));
        assert!(!first.reached_upper_bound);
        assert!(matches!(
            sync_committed_page(&store, b"", &first.covered_end, &End, 1),
            Err(Error::SerializationError(_))
        ));
        assert!(matches!(
            sync_committed_page(&store, b"", &Start, &End, 2),
            Err(Error::SerializationError(_))
        ));
        // A corrupt value at the excluded upper bound is not part of the page.
        let bounded = sync_committed_page(&store, b"", &Start, &first.covered_end, 2).unwrap();
        assert_eq!(bounded.entries.len(), 1);
        assert_eq!(bounded.covered_end, first.covered_end);
        assert!(bounded.reached_upper_bound);
    }

    #[test]
    fn test_sync_page_iterator_errors_from_seek_and_next() {
        use SyncChunkBoundary::{ChunkId, End, Start};
        let (_dir, store) = sync_test_store(0);
        store.add_chunk(b"b", &ChunkMeta::default(), false).unwrap();
        // The merge operator deliberately rejects chunk-meta operands, causing
        // an iterator error when a seek or next reaches this key.
        let mut batch = RocksDB::new_write_batch();
        batch.merge(MetaKey::chunk_meta_key(b"a", 0), []);
        store.write(batch, false).unwrap();

        assert!(matches!(
            store.sync_chunk_iterator(b"", &ChunkId(Bytes::from(b"a".as_slice())), 1),
            Err(Error::RocksDBError(_))
        ));
        let mut it = store.sync_chunk_iterator(b"", &Start, 1).unwrap();
        assert_eq!(
            MetaKey::parse_chunk_meta_key(it.key().unwrap(), 0).as_slice(),
            b"b"
        );
        assert!(matches!(
            store.query_sync_chunk_page_from_iterator(&mut it, b"", &Start, &End, 1),
            Err(Error::RocksDBError(_))
        ));
    }

    #[test]
    fn test_query_uncommitted_chunks_propagates_iterator_error() {
        let dir = tempfile::tempdir().unwrap();
        let meta_store = MetaStore::open(&MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();

        let mut write_batch = RocksDB::new_write_batch();
        meta_store
            .persist_writing_chunk_mut(b"a", &ChunkMeta::default(), false, &mut write_batch)
            .unwrap();
        // MetaMergeOp does not support merge operands for writing-chunk keys. RocksDB
        // reports this corruption only when iteration advances from the valid entry.
        write_batch.merge(MetaKey::writing_chunk_key(b"b"), []);
        meta_store.write(write_batch, false).unwrap();

        assert!(matches!(
            meta_store.query_uncommitted_chunks(&[]),
            Err(Error::RocksDBError(_))
        ));
    }

    #[test]
    fn test_meta_store_normal() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        let chunk_id = "1000".as_bytes();
        let chunk_meta = meta_store.get_chunk_meta(chunk_id).unwrap();
        assert!(chunk_meta.is_none());

        let chunk_meta_in = ChunkMeta {
            chunk_ver: 1,
            ..Default::default()
        };
        meta_store
            .add_chunk(chunk_id, &chunk_meta_in, false)
            .unwrap();

        let chunk_id = "1000".as_bytes();
        let chunk_meta_out = meta_store.get_chunk_meta(chunk_id).unwrap().unwrap();
        assert_eq!(chunk_meta_in, chunk_meta_out);
        assert_eq!(meta_store.query_chunks([], "2", 10).unwrap().len(), 1);

        meta_store.remove(chunk_id, &chunk_meta_out, false).unwrap();

        let mut write_batch = RocksDB::new_write_batch();
        meta_store
            .remove_range_mut(MetaKey::CHUNK_META_KEY_PREFIX, &mut write_batch)
            .unwrap_err();

        meta_store
            .rocksdb
            .put(MetaKey::version_key(), [], false)
            .unwrap();
        meta_store.get_version().unwrap_err();
    }

    #[test]
    fn test_v6_format_locks_prefix_len_and_reopens_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            prefix_len: 1,
        };
        let id = b"p\x80\0\xff";
        let meta = ChunkMeta {
            chunk_ver: 42,
            ..Default::default()
        };
        let store = MetaStore::open(&config).unwrap();
        assert_eq!(store.get_version().unwrap(), MetaStore::LATEST_VERSION);
        assert_eq!(
            store
                .rocksdb
                .get(MetaKey::used_size_prefix_len_key())
                .unwrap()
                .unwrap()
                .as_ref(),
            &1u32.to_le_bytes()
        );
        store.add_chunk(id, &meta, true).unwrap();
        drop(store);

        config.rocksdb.create = false;
        config.prefix_len = 0;
        assert!(matches!(
            MetaStore::open(&config),
            Err(Error::InvalidArg(_))
        ));
        config.prefix_len = 2;
        assert!(matches!(
            MetaStore::open(&config),
            Err(Error::InvalidArg(_))
        ));
        config.prefix_len = 1;
        config.rocksdb.read_only = true;
        let store = MetaStore::open(&config).unwrap();
        assert_eq!(store.get_chunk_meta(id).unwrap(), Some(meta));
        assert_eq!(store.get_version().unwrap(), MetaStore::LATEST_VERSION);
    }

    #[test]
    fn test_legacy_format_upgrade_preserves_all_prior_migrations() {
        for version in 0..=MetaStore::V3_FRAGMENT_CHECKSUMS_BACKFILL {
            let dir = tempfile::tempdir().unwrap();
            let config = MetaStoreConfig {
                rocksdb: RocksDBConfig {
                    path: dir.path().into(),
                    create: true,
                    ..Default::default()
                },
                prefix_len: 1,
            };
            let id = b"p\x7f\0\xff";
            let meta = ChunkMeta {
                timestamp: 42,
                checksum: 123,
                etag: ETag::from(b"legacy etag".as_slice()),
                ..Default::default()
            };
            let mut serialized = DownwardBytes::with_capacity(1024);
            meta.serialize_to(&mut serialized).unwrap();
            let db = RocksDB::open::<MetaMergeOp>(&config.rocksdb).unwrap();
            let mut batch = RocksDB::new_write_batch();
            batch.put(MetaKey::used_size_prefix_len_key(), 1u32.to_le_bytes());
            if version != 0 {
                batch.put(MetaKey::version_key(), [version]);
            }
            batch.put(MetaKey::v3_chunk_meta_key(id), &serialized[..]);
            batch.put(MetaKey::timestamp_key(42, id, 1), &serialized[..]);
            db.write(batch, true).unwrap();
            drop(db);

            let store = MetaStore::open(&config).unwrap();
            assert_eq!(store.get_version().unwrap(), MetaStore::LATEST_VERSION);
            let upgraded = store.get_chunk_meta(id).unwrap().unwrap();
            assert_eq!(upgraded.checksum, meta.checksum);
            let expected_etag = if version < MetaStore::V2_TIMESTAMP_WITH_META {
                ETag::from(meta.checksum.to_le_bytes().as_slice())
            } else {
                meta.etag.clone()
            };
            assert_eq!(upgraded.etag, expected_etag);
            assert_eq!(
                store
                    .rocksdb
                    .get(MetaKey::timestamp_key(42, id, 1))
                    .unwrap()
                    .is_some(),
                version >= MetaStore::V2_TIMESTAMP_WITH_META
            );
            assert_eq!(
                store
                    .rocksdb
                    .get(MetaKey::backfill_key(id))
                    .unwrap()
                    .is_some(),
                version < MetaStore::V3_FRAGMENT_CHECKSUMS_BACKFILL
            );
            // Low-mode metadata keys keep their exact V3 bytes.
            assert!(store
                .rocksdb
                .get(MetaKey::v3_chunk_meta_key(id))
                .unwrap()
                .is_some());
        }
    }

    #[test]
    fn test_open_for_inspection_reads_legacy_without_upgrade() {
        let versions = (0..=MetaStore::V3_FRAGMENT_CHECKSUMS_BACKFILL)
            .chain([MetaStore::V6_MIXED_CHUNK_ID_KEYS, MetaStore::LATEST_VERSION]);
        for version in versions {
            let dir = tempfile::tempdir().unwrap();
            let mut config = MetaStoreConfig {
                rocksdb: RocksDBConfig {
                    path: dir.path().into(),
                    create: true,
                    ..Default::default()
                },
                prefix_len: 1,
            };
            // A marker >= 0x80 would make the writable V3 upgrade refuse.
            let id = b"p\x81\0\xff";
            let meta = ChunkMeta {
                timestamp: 42,
                checksum: 123,
                ..Default::default()
            };
            let mut serialized = DownwardBytes::with_capacity(1024);
            meta.serialize_to(&mut serialized).unwrap();
            let legacy = MetaStore::uses_v3_chunk_id_keys(version);
            let key = if legacy {
                MetaKey::v3_chunk_meta_key(id)
            } else {
                MetaKey::chunk_meta_key(id, 1)
            };
            let db = RocksDB::open::<MetaMergeOp>(&config.rocksdb).unwrap();
            let mut batch = RocksDB::new_write_batch();
            batch.put(MetaKey::used_size_prefix_len_key(), 1u32.to_le_bytes());
            if version != 0 {
                batch.put(MetaKey::version_key(), [version]);
            }
            batch.put(&key, &serialized[..]);
            db.write(batch, true).unwrap();
            drop(db);

            config.rocksdb.create = false;
            config.rocksdb.read_only = false;
            assert!(matches!(
                MetaStore::open_for_inspection(&config),
                Err(Error::InvalidArg(_))
            ));
            config.rocksdb.read_only = true;
            let store = MetaStore::open_for_inspection(&config).unwrap();
            assert_eq!(store.get_version().unwrap(), version);
            let mut it = store.iterator();
            let mut seen = vec![];
            it.iterate(MetaKey::chunk_meta_key_prefix(), |key, value| {
                let chunk_id = if legacy {
                    MetaKey::parse_v3_chunk_meta_key(key)
                } else {
                    MetaKey::parse_chunk_meta_key(key, 1)
                };
                seen.push((chunk_id, ChunkMeta::deserialize(value).unwrap()));
                Ok(())
            })
            .unwrap();
            assert_eq!(seen, vec![(Bytes::from(&id[..]), meta.clone())]);
            drop(it);
            drop(store);

            // Inspection left the database at its original version.
            let db = RocksDB::open::<MetaMergeOp>(&config.rocksdb).unwrap();
            let stored = db.get(MetaKey::version_key()).unwrap();
            assert_eq!(stored.map(|v| v[0]).unwrap_or(0), version);
        }
    }

    #[test]
    fn test_missing_legacy_prefix_len_means_zero_and_upgrade_requires_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            prefix_len: 0,
        };
        let db = RocksDB::open::<MetaMergeOp>(&config.rocksdb).unwrap();
        db.put(
            MetaKey::version_key(),
            [MetaStore::V3_FRAGMENT_CHECKSUMS_BACKFILL],
            true,
        )
        .unwrap();
        drop(db);

        config.prefix_len = 1;
        assert!(matches!(
            MetaStore::open(&config),
            Err(Error::InvalidArg(_))
        ));
        config.prefix_len = 0;
        config.rocksdb.read_only = true;
        assert!(matches!(MetaStore::open(&config), Err(Error::MetaError(_))));
        config.rocksdb.read_only = false;
        let store = MetaStore::open(&config).unwrap();
        assert_eq!(store.get_version().unwrap(), MetaStore::LATEST_VERSION);
        assert_eq!(
            store
                .rocksdb
                .get(MetaKey::used_size_prefix_len_key())
                .unwrap()
                .unwrap()
                .as_ref(),
            &0u32.to_le_bytes()
        );
    }

    #[test]
    fn test_invalid_format_metadata_is_rejected_before_mutation() {
        for (version, prefix_value) in [
            (vec![4], Some(0u32.to_le_bytes().to_vec())),
            (vec![5], Some(0u32.to_le_bytes().to_vec())),
            (
                vec![MetaStore::LATEST_VERSION + 1],
                Some(0u32.to_le_bytes().to_vec()),
            ),
            (vec![MetaStore::LATEST_VERSION], None),
            (vec![MetaStore::LATEST_VERSION], Some(vec![0])),
            (
                vec![MetaStore::LATEST_VERSION, 0],
                Some(0u32.to_le_bytes().to_vec()),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = MetaStoreConfig {
                rocksdb: RocksDBConfig {
                    path: dir.path().into(),
                    create: true,
                    ..Default::default()
                },
                prefix_len: 0,
            };
            let db = RocksDB::open::<MetaMergeOp>(&config.rocksdb).unwrap();
            db.put(MetaKey::version_key(), &version, true).unwrap();
            if let Some(value) = &prefix_value {
                db.put(MetaKey::used_size_prefix_len_key(), value, true)
                    .unwrap();
            }
            drop(db);
            assert!(MetaStore::open(&config).is_err());
            config.rocksdb.create = false;
            config.rocksdb.read_only = true;
            assert!(MetaStore::open_for_inspection(&config).is_err());
            let db = RocksDB::open::<MetaMergeOp>(&config.rocksdb).unwrap();
            assert_eq!(
                db.get(MetaKey::version_key()).unwrap().unwrap().as_ref(),
                version
            );
            assert_eq!(
                db.get(MetaKey::used_size_prefix_len_key())
                    .unwrap()
                    .map(|value| value.as_ref().to_vec()),
                prefix_value
            );
        }
    }

    #[test]
    fn test_ordered_ranges_match_logical_byte_order() {
        let (_dir, store) = sync_test_store(2);
        let prefix = [0xff, 0x00];
        let mut ids = Vec::new();
        for marker in [0x80, 0x81, 0xfe, 0xff] {
            ids.push([prefix.as_slice(), &[marker]].concat());
            for byte in [0x00, 0x01, 0x7f, 0x80, 0xff] {
                ids.push([prefix.as_slice(), &[marker, byte]].concat());
                ids.push([prefix.as_slice(), &[marker, byte, 0]].concat());
            }
        }
        ids.push([prefix.as_slice(), &[0x80], &[0; 32]].concat());
        ids.sort();
        for (index, id) in ids.iter().enumerate() {
            let mut batch = MetaBatch::new();
            store
                .add_chunk_mut(
                    id,
                    &ChunkMeta {
                        chunk_ver: index as u32,
                        access_timestamp: AccessTimestamp::new(1, 1),
                        access_count: 1,
                        ..Default::default()
                    },
                    &mut batch,
                )
                .unwrap();
            if index % 2 == 0 {
                store.update_access_timestamp_mut(
                    id,
                    AccessTimestamp::default(),
                    AccessTimestamp::new(10, 10),
                    10,
                    batch.as_write_batch_mut(),
                );
            }
            store.write(batch.finish(), false).unwrap();
        }
        let mut bounds = ids.clone();
        bounds.push([prefix.as_slice(), &[0x82]].concat()); // missing bound
        bounds.push([prefix.as_slice(), &[0xff; 4]].concat());
        for max_count in [0, 1, 2, 128, u64::MAX] {
            let mut ranges = Vec::new();
            let mut expected = Vec::new();
            for begin in &bounds {
                for end in &bounds {
                    ranges.push((begin.as_slice(), end.as_slice(), max_count));
                    expected.push(
                        ids.iter()
                            .filter(|id| begin <= *id && *id < end)
                            .take(max_count.min(ids.len() as u64) as usize)
                            .cloned()
                            .collect::<Vec<_>>(),
                    );
                }
            }
            let results = store.batch_query_chunks(ranges).unwrap();
            assert_eq!(results.len(), expected.len());
            for (chunks, expected_ids) in results.iter().zip(expected) {
                let actual: Vec<_> = chunks.iter().map(|(id, _)| id.to_vec()).collect();
                assert_eq!(actual, expected_ids, "limit {max_count}");
                for (id, meta) in chunks {
                    let index = ids.binary_search(&id.to_vec()).unwrap();
                    assert_eq!(meta.chunk_ver, index as u32);
                    let access = if index % 2 == 0 { 10 } else { 1 };
                    assert_eq!(meta.access_timestamp, AccessTimestamp::new(access, access));
                    assert_eq!(meta.access_count, access);
                }
            }
        }
        // Resume from the immediate successor, including prefix-related IDs.
        let mut begin = [prefix.as_slice(), &[0x80]].concat();
        let end = [prefix.as_slice(), &[0xff; 4]].concat();
        let mut collected = Vec::new();
        loop {
            let page = store.query_chunks(&begin, &end, 2).unwrap();
            if page.is_empty() {
                break;
            }
            begin = page.last().unwrap().0.to_vec();
            begin.push(0);
            collected.extend(page.into_iter().map(|(id, _)| id.to_vec()));
        }
        assert_eq!(collected, ids);
    }

    #[test]
    fn test_query_regions_and_exclusive_split_boundary() {
        let (_dir, store) = sync_test_store(1);
        for id in [
            b"p\x7fa".as_slice(),
            b"p\x7fb",
            b"p\x80",
            b"p\x80a",
            b"p\x80b",
            b"p\x81",
        ] {
            store.add_chunk(id, &ChunkMeta::default(), false).unwrap();
        }
        let ranges = [
            (b"p\x7f".as_slice(), b"p\x80".as_slice(), 10),
            (b"p\x80".as_slice(), b"p\x81".as_slice(), 10),
        ];
        let results = store.batch_query_chunks(ranges).unwrap();
        let ids = |chunks: &Vec<(Bytes, ChunkMeta)>| {
            chunks.iter().map(|(id, _)| id.to_vec()).collect::<Vec<_>>()
        };
        assert_eq!(
            ids(&results[0]),
            vec![b"p\x7fb".to_vec(), b"p\x7fa".to_vec()]
        );
        assert_eq!(
            ids(&results[1]),
            vec![b"p\x80".to_vec(), b"p\x80a".to_vec(), b"p\x80b".to_vec()]
        );
        for max in [0, 1, u64::MAX] {
            for (begin, end) in [
                (b"p\x7f".as_slice(), b"p\x80\0".as_slice()),
                (b"p".as_slice(), b"p\xff".as_slice()),
                (b"p\x80".as_slice(), b"q\x80".as_slice()),
                (b"".as_slice(), b"p".as_slice()),
            ] {
                assert!(matches!(
                    store.query_chunks(begin, end, max),
                    Err(Error::InvalidArg(_))
                ));
                assert!(matches!(
                    store.batch_query_chunks([ranges[0], (begin, end, max)]),
                    Err(Error::InvalidArg(_))
                ));
            }
        }
        assert!(store
            .query_chunks(b"p\x81", b"p\x80", 10)
            .unwrap()
            .is_empty());
        assert!(store
            .query_chunks(b"p\x80", b"p\x80", 10)
            .unwrap()
            .is_empty());
        assert!(store.batch_query_chunks([]).unwrap().is_empty());
        let mut it = store.iterator();
        let exact_prefix = store
            .query_chunks_by_prefix_from_iterator(&mut it, b"p\x80a", 10)
            .unwrap();
        assert_eq!(ids(&exact_prefix), vec![b"p\x80a".to_vec()]);
    }

    #[test]
    fn test_prefix_scan_with_inclusive_lower_bound() {
        let (_dir, store) = sync_test_store(1);
        for id in [
            b"p\x80a".as_slice(),
            b"p\x81",
            b"p\x81a",
            b"p\x81b",
            b"p\x82a",
        ] {
            store.add_chunk(id, &ChunkMeta::default(), false).unwrap();
        }
        let mut it = store.iterator();
        let cases: [(&[u8], &[&[u8]]); 5] = [
            (b"p\x80a", &[b"p\x81", b"p\x81a", b"p\x81b"]),
            (b"p\x81", &[b"p\x81", b"p\x81a", b"p\x81b"]),
            (b"p\x81a", &[b"p\x81a", b"p\x81b"]),
            (b"p\x81a\0", &[b"p\x81b"]),
            (b"p\x82a", &[]),
        ];
        for (start, expected) in cases {
            let cursor = MetaKey::chunk_meta_key(start, 1);
            let chunks = store
                .query_chunk_ids_by_prefix_from_iterator(&mut it, b"p\x81", cursor.as_ref(), 10)
                .unwrap();
            let ids: Vec<_> = chunks.iter().map(|id| id.as_ref()).collect();
            assert_eq!(ids, expected, "start: {start:?}");
        }
    }

    #[test]
    fn test_mixed_region_queries_share_metadata_and_access_snapshot() {
        let (_dir, store) = sync_test_store(1);
        let write_version = |version| {
            let mut batch = MetaBatch::new();
            for id in [b"p\x7fa", b"p\x80a", b"p\x81a"] {
                store
                    .add_chunk_mut(
                        id,
                        &ChunkMeta {
                            chunk_ver: version,
                            ..Default::default()
                        },
                        &mut batch,
                    )
                    .unwrap();
                store.update_access_timestamp_mut(
                    id,
                    AccessTimestamp::default(),
                    AccessTimestamp::new(version + 10, version + 10),
                    version + 10,
                    batch.as_write_batch_mut(),
                );
            }
            store.write(batch.finish(), false).unwrap();
        };
        write_version(1);
        let mut it = store.iterator_with_max_count(10);
        let before = store
            .query_chunks_from_iterator(&mut it, b"p\x80", b"p\x82", 10)
            .unwrap();
        assert_eq!(before.len(), 2);
        write_version(2);
        store
            .add_chunk(b"p\x80b", &ChunkMeta::default(), false)
            .unwrap();
        for (begin, end) in [
            (b"p\x7fa".as_slice(), b"p\x7fa\0".as_slice()),
            (b"p\x80a".as_slice(), b"p\x80a\0".as_slice()),
        ] {
            let point = store
                .query_chunks_from_iterator(&mut it, begin, end, 2)
                .unwrap();
            assert_eq!(point.len(), 1);
            assert_eq!(point[0].1.chunk_ver, 1);
            assert_eq!(point[0].1.access_timestamp, AccessTimestamp::new(11, 11));
            assert_eq!(point[0].1.access_count, 11);
        }
        assert_eq!(
            store
                .query_chunks_from_iterator(&mut it, b"p\x80", b"p\x82", 10)
                .unwrap(),
            before
        );
        let fresh = store
            .batch_query_chunks([(b"p\x80".as_slice(), b"p\x82".as_slice(), 10)])
            .unwrap();
        assert_eq!(fresh[0].len(), 3);
        assert_eq!(fresh[0][0].1.chunk_ver, 2);
        assert_eq!(fresh[0][0].1.access_timestamp, AccessTimestamp::new(12, 12));
        assert_eq!(fresh[0][0].1.access_count, 12);
    }

    #[test]
    fn test_ordered_query_errors() {
        let (_dir, store) = sync_test_store(0);
        store
            .add_chunk(b"\x80a", &ChunkMeta::default(), false)
            .unwrap();
        let bad = MetaKey::chunk_meta_key(b"\x80b", 0);
        store.rocksdb.put(&bad, [], false).unwrap();
        assert!(matches!(
            store.query_chunks(b"\x80", b"\x81", 10),
            Err(Error::SerializationError(_))
        ));
        let mut batch = RocksDB::new_write_batch();
        batch.merge(&bad, []);
        store.write(batch, false).unwrap();
        assert!(matches!(
            store.query_chunks(b"\x80", b"\x81", 10),
            Err(Error::RocksDBError(_))
        ));
        store
            .add_chunk(b"\x80b", &ChunkMeta::default(), false)
            .unwrap();
        let mut batch = RocksDB::new_write_batch();
        batch.merge(MetaKey::access_timestamp_key(b"\x80b", 0), []);
        store.write(batch, false).unwrap();
        assert!(matches!(
            store.query_chunks(b"\x80", b"\x81", 10),
            Err(Error::RocksDBError(_))
        ));
    }

    #[test]
    fn test_batch_query_point_reads_binary_ids() {
        let (_dir, store) = sync_test_store(0);
        let ids: &[&[u8]] = &[
            b"",
            b"\0",
            b"\0\0",
            b"\0\xff",
            b"\xff",
            b"\xff\0",
            b"\xff\xff",
        ];
        for (index, id) in ids.iter().enumerate() {
            let meta = ChunkMeta {
                chunk_ver: index as u32,
                ..Default::default()
            };
            store.add_chunk(id, &meta, false).unwrap();
        }
        let ends: Vec<_> = ids.iter().map(|id| [*id, &[0]].concat()).collect();
        for max_count in [0, 1, 2, 128, u64::MAX] {
            let results = store
                .batch_query_chunks(
                    ids.iter()
                        .zip(&ends)
                        .map(|(id, end)| (*id, end.as_slice(), max_count)),
                )
                .unwrap();
            for (index, chunks) in results.iter().enumerate() {
                assert_eq!(
                    chunks.len(),
                    usize::from(max_count > 0),
                    "limit {max_count}"
                );
                if max_count > 0 {
                    assert_eq!(chunks[0].0.as_ref(), ids[index]);
                    assert_eq!(chunks[0].1.chunk_ver, index as u32);
                }
                assert_eq!(
                    store
                        .query_chunks(ids[index], &ends[index], max_count)
                        .unwrap(),
                    *chunks
                );
            }
        }

        // A seek can land on an extension of a missing key; that is not a hit.
        store
            .add_chunk(b"missing\0", &ChunkMeta::default(), false)
            .unwrap();
        for max_count in [0, 1, 2, 128, u64::MAX] {
            let results = store
                .batch_query_chunks([(b"missing".as_slice(), b"missing\0".as_slice(), max_count)])
                .unwrap();
            assert!(results[0].is_empty());
            assert!(store
                .query_chunks(b"missing", b"missing\0", max_count)
                .unwrap()
                .is_empty());
        }
    }

    #[test]
    fn test_point_and_range_reads_share_iterator_snapshot() {
        let (_dir, store) = sync_test_store(0);
        let write_version = |version| {
            let mut batch = MetaBatch::new();
            for id in [b"c1", b"c2"] {
                store
                    .add_chunk_mut(
                        id,
                        &ChunkMeta {
                            chunk_ver: version,
                            access_timestamp: AccessTimestamp::new(version, version),
                            access_count: version,
                            ..Default::default()
                        },
                        &mut batch,
                    )
                    .unwrap();
                store.update_access_timestamp_mut(
                    id,
                    AccessTimestamp::default(),
                    AccessTimestamp::new(version + 10, version + 10),
                    version + 10,
                    batch.as_write_batch_mut(),
                );
            }
            store.write(batch.finish(), false).unwrap();
        };
        write_version(1);
        let mut it = store.iterator_with_max_count(10);
        let before = store
            .query_chunks_from_iterator(&mut it, b"c", b"d", 10)
            .unwrap();
        assert_eq!(before.len(), 2);
        assert_eq!(before[1].1.access_timestamp, AccessTimestamp::new(11, 11));
        assert_eq!(before[1].1.access_count, 11);

        write_version(2);
        store
            .add_chunk(b"c3", &ChunkMeta::default(), false)
            .unwrap();
        for max_count in [1, 2, u64::MAX] {
            let point = store
                .query_chunks_from_iterator(&mut it, b"c1", b"c1\0", max_count)
                .unwrap();
            assert_eq!(point, before[1..]);
            assert!(store
                .query_chunks_from_iterator(&mut it, b"c3", b"c3\0", max_count)
                .unwrap()
                .is_empty());
            assert_eq!(
                store
                    .query_chunks_from_iterator(&mut it, b"c", b"d", 10)
                    .unwrap(),
                before
            );
        }

        let fresh = store
            .batch_query_chunks([(b"c1".as_slice(), b"c1\0".as_slice(), 2)])
            .unwrap();
        assert_eq!(fresh[0][0].1.chunk_ver, 2);
        assert_eq!(fresh[0][0].1.access_timestamp, AccessTimestamp::new(12, 12));
        assert_eq!(fresh[0][0].1.access_count, 12);
    }

    #[test]
    fn test_batch_query_point_read_errors() {
        let (_dir, store) = sync_test_store(0);
        let range = [(b"bad".as_slice(), b"bad\0".as_slice(), 2)];
        store
            .rocksdb
            .put(MetaKey::chunk_meta_key(b"bad", 0), [], false)
            .unwrap();
        assert!(matches!(
            store.batch_query_chunks(range),
            Err(Error::SerializationError(_))
        ));
        assert!(store
            .batch_query_chunks([(range[0].0, range[0].1, 0)])
            .unwrap()[0]
            .is_empty());

        // Unsupported merges make the iterator invalid with an error, not a miss.
        let mut batch = RocksDB::new_write_batch();
        batch.merge(MetaKey::chunk_meta_key(b"bad", 0), []);
        store.write(batch, false).unwrap();
        assert!(matches!(
            store.batch_query_chunks(range),
            Err(Error::RocksDBError(_))
        ));

        store
            .add_chunk(b"bad", &ChunkMeta::default(), false)
            .unwrap();
        let mut batch = RocksDB::new_write_batch();
        batch.merge(MetaKey::access_timestamp_key(b"bad", 0), []);
        store.write(batch, false).unwrap();
        assert!(matches!(
            store.batch_query_chunks(range),
            Err(Error::RocksDBError(_))
        ));
    }

    #[test]
    fn test_meta_get_set() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        let group_id = GroupId::default();
        let mut chunk_meta = ChunkMeta::default();
        for i in 0..128u32 {
            chunk_meta.pos = Position::new(group_id, 2 * i as u8);
            meta_store
                .add_chunk(&i.to_be_bytes(), &chunk_meta, false)
                .unwrap();
        }

        let vec = meta_store
            .query_chunks(10u32.to_be_bytes(), 20u32.to_be_bytes(), 30)
            .unwrap();
        assert_eq!(vec.len(), 10);
        assert_eq!(vec.first().unwrap().0.as_ref(), &19u32.to_be_bytes());
        assert_eq!(vec.last().unwrap().0.as_ref(), &10u32.to_be_bytes());

        let vec = meta_store
            .query_chunks(80u32.to_be_bytes(), 100u32.to_be_bytes(), 30)
            .unwrap();
        assert_eq!(vec.len(), 20);

        let mut it = meta_store.iterator();
        let mut count = 0;
        it.iterate(MetaKey::group_bits_key_prefix(), |_key, value| {
            count += 1;
            let bits = GroupState::from(value)?;
            assert_eq!(bits.count(), 128);
            for i in 0..128 {
                assert!(bits.check(i * 2));
                assert!(!bits.check(i * 2 + 1));
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 1);

        for i in 0..128u32 {
            chunk_meta.pos = Position::new(group_id, 1 + 2 * i as u8);
            meta_store
                .add_chunk(&i.to_be_bytes(), &chunk_meta, false)
                .unwrap();
        }

        let mut it = meta_store.iterator();
        let mut count = 0;
        it.iterate(MetaKey::group_bits_key_prefix(), |_key, value| {
            count += 1;
            let bits = GroupState::from(value)?;
            assert_eq!(bits.count(), 256);
            assert!(bits.is_full());
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn test_meta_store_open_failed() {
        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: "/proc/test".into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        assert!(MetaStore::open(&config).is_err());
    }

    #[test]
    fn test_meta_store_update_used_size() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            prefix_len: 4,
        };

        let meta_store = MetaStore::open(&config).unwrap();

        let chunk_id = [0, 1, 2, 3];
        let group_id = GroupId::default();
        let chunk_meta = ChunkMeta {
            pos: Position::new(group_id, 0_u8),
            ..Default::default()
        };
        meta_store
            .add_chunk(&chunk_id[..3], &chunk_meta, false)
            .unwrap_err();
        meta_store.add_chunk(&chunk_id, &chunk_meta, false).unwrap();

        meta_store.query_used_size(&chunk_id[..3]).unwrap_err();
        assert_eq!(
            meta_store.query_used_size(&chunk_id).unwrap(),
            CHUNK_SIZE_NORMAL
        );
        assert_eq!(meta_store.query_used_size(&0u32.to_le_bytes()).unwrap(), 0);

        meta_store
            .query_chunks_by_timestamp(&0u32.to_le_bytes(), 0, u64::MAX, None, u64::MAX)
            .unwrap();

        meta_store.remove(&chunk_id, &chunk_meta, false).unwrap();
        assert_eq!(meta_store.query_used_size(&chunk_id).unwrap(), 0);

        let key = MetaKey::used_size_key(&chunk_id);
        meta_store.rocksdb.put(key, [], false).unwrap();
        meta_store.query_used_size(&chunk_id).unwrap_err();

        meta_store
            .rocksdb
            .put(MetaKey::used_size_prefix_len_key(), [233], false)
            .unwrap();
        drop(meta_store);
        assert!(MetaStore::open(&config).is_err());
    }

    #[test]
    fn test_meta_store_rejects_prefix_len_change_without_changing_used_size() {
        let dir = tempfile::tempdir().unwrap();

        let mut config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            prefix_len: 0,
        };

        const N: u64 = 1024;
        let start = ChunkMeta::now();
        let meta_store = MetaStore::open(&config).unwrap();
        for i in 0..N {
            let chunk_id = i.to_le_bytes();
            let id = i as u8;
            let chunk_size = if id.is_multiple_of(2) {
                CHUNK_SIZE_NORMAL
            } else {
                CHUNK_SIZE_SMALL
            };

            let pos = Position::new(GroupId::new(chunk_size, 0, 0), id);
            let meta = ChunkMeta {
                pos,
                ..Default::default()
            };
            meta_store.add_chunk(&chunk_id, &meta, false).unwrap();
        }

        let size = meta_store.query_used_size(&[]).unwrap();
        assert_eq!(size, N / 2 * (CHUNK_SIZE_NORMAL.0 + CHUNK_SIZE_SMALL.0));

        let mut write_batch = RocksDB::new_write_batch();
        write_batch.put("m", "m");
        meta_store.write(write_batch, false).unwrap();

        let end = ChunkMeta::now();
        let vec = meta_store
            .query_chunks_by_timestamp(&[], 0, start, None, u64::MAX)
            .unwrap();
        assert!(vec.is_empty());
        let vec = meta_store
            .query_chunks_by_timestamp(&[], start, end + 1, None, u64::MAX)
            .unwrap();
        assert_eq!(vec.len(), N as usize);

        drop(meta_store);

        config.prefix_len = 1;
        assert!(matches!(
            MetaStore::open(&config),
            Err(Error::InvalidArg(_))
        ));
        config.prefix_len = 0;
        let meta_store = MetaStore::open(&config).unwrap();
        assert_eq!(meta_store.query_used_size(&[]).unwrap(), size);

        for i in 0..N {
            let chunk_id = i.to_le_bytes();
            let meta = meta_store.get_chunk_meta(&chunk_id).unwrap().unwrap();
            meta_store.remove(&chunk_id, &meta, false).unwrap();
        }
        assert_eq!(meta_store.query_used_size(&[]).unwrap(), 0);

        drop(meta_store);
        config.prefix_len = 0;
        let meta_store = MetaStore::open(&config).unwrap();
        let size = meta_store.query_used_size(&[]).unwrap();
        assert_eq!(size, 0);
    }

    #[test]
    fn test_meta_store_dirty_chunks() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        // Initially no dirty chunks.
        assert_eq!(meta_store.count_dirty_chunks().unwrap(), 0);
        assert!(meta_store.query_dirty_chunks().unwrap().is_empty());

        // Add some dirty chunks.
        let mut write_batch = RocksDB::new_write_batch();
        meta_store.add_dirty_chunk_mut(b"chunk1", &mut write_batch);
        meta_store.add_dirty_chunk_mut(b"chunk2", &mut write_batch);
        meta_store.add_dirty_chunk_mut(b"chunk3", &mut write_batch);
        meta_store.write(write_batch, true).unwrap();

        // Verify count and query.
        assert_eq!(meta_store.count_dirty_chunks().unwrap(), 3);
        let dirty_chunks = meta_store.query_dirty_chunks().unwrap();
        assert_eq!(dirty_chunks.len(), 3);
        assert!(dirty_chunks.iter().any(|c| c.as_slice() == b"chunk1"));
        assert!(dirty_chunks.iter().any(|c| c.as_slice() == b"chunk2"));
        assert!(dirty_chunks.iter().any(|c| c.as_slice() == b"chunk3"));

        // Remove some dirty chunks.
        let mut write_batch = RocksDB::new_write_batch();
        write_batch.delete(MetaKey::dirty_chunk_epoch_key(1, b"chunk2"));
        meta_store.write(write_batch, true).unwrap();

        // Verify count and query.
        assert_eq!(meta_store.count_dirty_chunks().unwrap(), 2);
        let dirty_chunks = meta_store.query_dirty_chunks().unwrap();
        assert_eq!(dirty_chunks.len(), 2);
        assert!(dirty_chunks.iter().any(|c| c.as_slice() == b"chunk1"));
        assert!(dirty_chunks.iter().any(|c| c.as_slice() == b"chunk3"));
        assert!(!dirty_chunks.iter().any(|c| c.as_slice() == b"chunk2"));

        // Remove all remaining dirty chunks.
        let mut write_batch = RocksDB::new_write_batch();
        write_batch.delete(MetaKey::dirty_chunk_epoch_key(1, b"chunk1"));
        write_batch.delete(MetaKey::dirty_chunk_epoch_key(1, b"chunk3"));
        meta_store.write(write_batch, true).unwrap();

        // Verify empty.
        assert_eq!(meta_store.count_dirty_chunks().unwrap(), 0);
        assert!(meta_store.query_dirty_chunks().unwrap().is_empty());
    }

    #[test]
    fn test_meta_store_access_timestamp() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        let chunk_id = b"ats_chunk";

        // No access_timestamp stored initially.
        assert_eq!(
            meta_store.get_access_timestamp(chunk_id).unwrap(),
            (AccessTimestamp::default(), 0)
        );

        // Write an access_timestamp with access_count = 1.
        let ts = AccessTimestamp::new(100, 200);
        let mut write_batch = RocksDB::new_write_batch();
        meta_store.update_access_timestamp_mut(
            chunk_id,
            AccessTimestamp::default(),
            ts,
            1,
            &mut write_batch,
        );
        meta_store.write(write_batch, false).unwrap();

        assert_eq!(meta_store.get_access_timestamp(chunk_id).unwrap(), (ts, 1));

        // Add a chunk with access_timestamp in meta = AccessTimestamp::new(50, 50).
        let meta_ts = AccessTimestamp::new(50, 50);
        let chunk_meta = ChunkMeta {
            chunk_ver: 1,
            access_timestamp: meta_ts,
            ..Default::default()
        };
        meta_store.add_chunk(chunk_id, &chunk_meta, false).unwrap();

        // get_chunk_meta should return max(meta_ts, ts) = ts (100,200 > 50,50).
        let loaded = meta_store.get_chunk_meta(chunk_id).unwrap().unwrap();
        assert_eq!(loaded.access_timestamp, ts);
        assert_eq!(loaded.access_count, 1);

        // Update separate prefix to a smaller value; max should still be from the larger one.
        let small_ts = AccessTimestamp::new(30, 30);
        let mut write_batch = RocksDB::new_write_batch();
        meta_store.update_access_timestamp_mut(chunk_id, ts, small_ts, 2, &mut write_batch);
        meta_store.write(write_batch, false).unwrap();
        let loaded = meta_store.get_chunk_meta(chunk_id).unwrap().unwrap();
        assert_eq!(loaded.access_timestamp, meta_ts); // max(50,50 vs 30,30) = (50,50)
        assert_eq!(loaded.access_count, 2); // max(0, 2) = 2

        // Remove chunk should clean up the access_timestamp key.
        meta_store.remove(chunk_id, &loaded, false).unwrap();
        assert_eq!(
            meta_store.get_access_timestamp(chunk_id).unwrap(),
            (AccessTimestamp::default(), 0)
        );
    }

    #[test]
    fn test_meta_store_load_access_timestamps() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        // Set up access_timestamps for several chunk IDs.
        let ts1 = AccessTimestamp::new(100, 50);
        let ts2 = AccessTimestamp::new(200, 100);
        let mut write_batch = RocksDB::new_write_batch();
        meta_store.update_access_timestamp_mut(
            b"c1",
            AccessTimestamp::default(),
            ts1,
            3,
            &mut write_batch,
        );
        meta_store.update_access_timestamp_mut(
            b"c2",
            AccessTimestamp::default(),
            ts2,
            5,
            &mut write_batch,
        );
        meta_store.write(write_batch, false).unwrap();

        // Prepare chunk list in the same order as produced by query_chunks_from_iterator_impl
        // (ascending encoded key order = descending chunk_id order: c3, c2, c1).
        let big_ts = AccessTimestamp::new(300, 300);
        let small_ts = AccessTimestamp::new(50, 25);
        let chunks = vec![
            (
                Bytes::from(b"c3".as_slice()),
                ChunkMeta {
                    access_timestamp: AccessTimestamp::default(),
                    ..Default::default()
                },
            ),
            (
                Bytes::from(b"c2".as_slice()),
                ChunkMeta {
                    access_timestamp: big_ts,
                    access_count: 10,
                    ..Default::default()
                },
            ),
            (
                Bytes::from(b"c1".as_slice()),
                ChunkMeta {
                    access_timestamp: small_ts,
                    access_count: 1,
                    ..Default::default()
                },
            ),
        ];

        let mut it = meta_store.iterator();
        let chunks = meta_store.load_access_timestamps(chunks, &mut it).unwrap();

        // c3: max(default, default) = default (no stored value)
        assert_eq!(chunks[0].1.access_timestamp, AccessTimestamp::default());
        assert_eq!(chunks[0].1.access_count, 0);
        // c2: max(big_ts, ts2) = big_ts (300,300 > 200,100); max(10, 5) = 10
        assert_eq!(chunks[1].1.access_timestamp, big_ts);
        assert_eq!(chunks[1].1.access_count, 10);
        // c1: max(small_ts, ts1) = ts1 (100,50 > 50,25); max(1, 3) = 3
        assert_eq!(chunks[2].1.access_timestamp, ts1);
        assert_eq!(chunks[2].1.access_count, 3);
    }

    #[test]
    fn test_upgrade_etag_to_checksum() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        // Insert chunks with random (non-checksum-derived) ETags to simulate V1 data.
        let chunks: Vec<(Vec<u8>, ChunkMeta)> = (0..5u32)
            .map(|i| {
                let chunk_id = format!("chunk_{i}").into_bytes();
                let checksum = 1000 + i;
                let meta = ChunkMeta {
                    chunk_ver: 1,
                    checksum,
                    etag: ETag::from(((i as u64) * 0xDEAD).to_le_bytes().as_slice()),
                    ..Default::default()
                };
                (chunk_id, meta)
            })
            .collect();

        for (id, meta) in &chunks {
            meta_store.add_chunk(id, meta, false).unwrap();
        }

        // Verify ETags are the old random values before upgrade.
        for (id, original) in &chunks {
            let loaded = meta_store.get_chunk_meta(id).unwrap().unwrap();
            assert_eq!(loaded.etag, original.etag);
            assert_ne!(
                loaded.etag,
                ETag::from(original.checksum.to_le_bytes().as_slice()),
                "etag should not yet equal checksum-derived value"
            );
        }

        // Run the upgrade.
        let count = meta_store.upgrade_etag_to_checksum().unwrap();
        assert_eq!(count, 5);

        // Verify every chunk's ETag is now derived from its checksum.
        for (id, original) in &chunks {
            let loaded = meta_store.get_chunk_meta(id).unwrap().unwrap();
            let expected_etag = ETag::from(original.checksum.to_le_bytes().as_slice());
            assert_eq!(loaded.etag, expected_etag);
            // All other fields must be preserved.
            assert_eq!(loaded.checksum, original.checksum);
            assert_eq!(loaded.chunk_ver, original.chunk_ver);
        }
    }

    #[test]
    fn test_upgrade_etag_to_checksum_idempotent() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        let chunk_id = b"idem_chunk";
        let checksum = 42u32;
        let meta = ChunkMeta {
            chunk_ver: 7,
            checksum,
            etag: ETag::from(0xCAFEu64.to_le_bytes().as_slice()),
            ..Default::default()
        };
        meta_store.add_chunk(chunk_id, &meta, false).unwrap();

        // Run upgrade twice — the second call must produce the same result.
        let count1 = meta_store.upgrade_etag_to_checksum().unwrap();
        assert_eq!(count1, 1);
        let after_first = meta_store.get_chunk_meta(chunk_id).unwrap().unwrap();

        let count2 = meta_store.upgrade_etag_to_checksum().unwrap();
        assert_eq!(count2, 1);
        let after_second = meta_store.get_chunk_meta(chunk_id).unwrap().unwrap();

        assert_eq!(after_first, after_second);
        assert_eq!(
            after_second.etag,
            ETag::from(checksum.to_le_bytes().as_slice())
        );
    }

    #[test]
    fn test_upgrade_etag_to_checksum_empty() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        // No chunks — upgrade should succeed with count 0.
        let count = meta_store.upgrade_etag_to_checksum().unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn test_upgrade_etag_to_checksum_batching() {
        let dir = tempfile::tempdir().unwrap();

        let config = MetaStoreConfig {
            rocksdb: RocksDBConfig {
                path: dir.path().into(),
                create: true,
                ..Default::default()
            },
            ..Default::default()
        };

        let meta_store = MetaStore::open(&config).unwrap();

        // Insert more than 16 MiB of metadata to exercise the intermediate flush path.
        const N: u32 = 5_000;
        for i in 0..N {
            let chunk_id = i.to_be_bytes();
            let meta = ChunkMeta {
                checksum: i.wrapping_mul(7),
                etag: ETag::from(0xFFu64.to_le_bytes().as_slice()),
                inline_data: Some(vec![0; 4096].into()),
                ..Default::default()
            };
            meta_store.add_chunk(&chunk_id, &meta, false).unwrap();
        }

        let count = meta_store.upgrade_etag_to_checksum().unwrap();
        assert_eq!(count, N as u64);

        // Spot-check a few entries.
        for i in [0u32, 1, 100, N / 2, N - 1] {
            let loaded = meta_store
                .get_chunk_meta(&i.to_be_bytes())
                .unwrap()
                .unwrap();
            let expected_etag = ETag::from(i.wrapping_mul(7).to_le_bytes().as_slice());
            assert_eq!(loaded.etag, expected_etag);
        }
    }
}
