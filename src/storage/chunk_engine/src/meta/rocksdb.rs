// 沿用块引擎的错误类型、直方图样本和字节单位，便于经 MetaStore 返回结果。
use crate::{Error, Result, RocksDBHistogramCountMicros, Size};
// 配置反序列化时先读取数字，再按本模块支持的统计级别校验。
use serde::Deserialize;
// 开库配置持有目录路径，调用时只需借用。
use std::path::PathBuf;
// 每项统计量单独锁住上一次采样值，业务读写无需获取这些锁。
use std::sync::Mutex;

// 区分数据库属性、累计统计以及读写选项，底层统计级别另取别名以免混用。
use sfzhou_rocksdb::{
    properties,
    statistics::{Histogram, StatsLevel as RocksdbStatsLevel, Ticker},
    BlockBasedOptions, Cache, DBRawIterator, Options, ReadOptions, WriteOptions, DB,
};
// 引擎可借助 DBPinnableSlice 直接读取点查结果，也可构造和遍历原生写批次。
pub use sfzhou_rocksdb::{DBPinnableSlice, WriteBatch, WriteBatchIterator};

// 汇集一次打开元数据库所需的路径、访问模式、缓存和统计策略。
#[derive(Debug, Clone)]
pub struct RocksDBConfig {
    // 指定 RocksDB 元数据目录，块文件的数据路径由引擎另行管理。
    pub path: PathBuf,
    // 允许常规读写打开时创建缺失的库，已有库不会因此被清空。
    pub create: bool,
    // 为真时选择只读打开接口，写操作仍由底层检查权限。
    pub read_only: bool,
    // 控制 RocksDB 预写日志的直接 I/O，提交是否等待同步另由写选项决定。
    pub use_direct_io_for_wal: bool,
    // 启用直接读取时，新建的扫描迭代器还会关闭块缓存填充。
    pub use_direct_reads: bool,
    // 后台作业数传给 RocksDB 前会转成有符号整数并至少取八。
    pub max_background_jobs: u32,
    // 按字节指定自建块缓存的容量，零表示保留底层默认缓存配置。
    /// Size of the RocksDB block cache in bytes. 0 means no custom block cache
    /// (RocksDB will use its built-in 32 MiB default).
    pub block_cache_size: u64,
    // 指定开库时的统计粒度，运行中可通过共享统计对象调整。
    /// Statistics level to open the DB with.
    pub stats_level: StatsLevel,
}

// 给未显式指定的开库选项提供统一初值。
impl Default for RocksDBConfig {
    // 默认以读写方式打开已有库，实际目录由调用方提供。
    fn default() -> Self {
        Self {
            // 空路径只作为初值，构造配置时尚未访问文件系统。
            path: Default::default(),
            // 默认不自动创建缺失的元数据库。
            create: Default::default(),
            // 只读检查需要调用方显式开启只读模式。
            read_only: Default::default(),
            // 默认不要求预写日志走直接 I/O。
            use_direct_io_for_wal: false,
            // 默认读取允许使用系统页缓存。
            use_direct_reads: false,
            // 初值与开库时后台作业数的下限一致。
            max_background_jobs: 8,
            // 默认跳过自建 LRU 缓存及其配套的索引固定设置。
            block_cache_size: 0,
            // 沿用统计枚举指定的默认级别，避免这里再维护数字映射。
            stats_level: StatsLevel::default(),
        }
    }
}

// 配置数字遵循 C++ 的统计级别，反序列化和跨语言开库共用同一校验。
/// RocksDB statistics level, named and numbered as in the C++ `StatsLevel`.
///
/// `kExceptHistogramOrTimers` (1) is absent because the rocksdb crate cannot select it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(try_from = "u8")]
#[repr(u8)]
pub enum StatsLevel {
    // 级别零关闭统计采集，仍保留统计对象供后续调整。
    /// Record nothing.
    DisableAll = 0,
    // 默认级别二跳过点查和定位计时，运行中调回此级别时封装层不会清空采样基线。
    #[default]
    ExceptTimers = 2,
    // 级别三启用常规计时，省去互斥锁内和压缩耗时的细粒度测量。
    /// Record every statistic except time spent inside mutex locks and time spent on
    /// compression.
    ExceptDetailedTimers = 3,
    // 级别四进一步记录压缩耗时，仍避免在互斥锁内读时钟。
    /// Record every statistic except the ones that read the clock inside the mutex lock.
    ExceptTimeForMutex = 4,
    // 级别五包含锁内读时钟的统计，采集范围最广。
    /// Record every statistic, including the ones that read the clock inside the mutex
    /// lock.
    All = 5,
}

// 集中维护引擎枚举到 Rust 绑定枚举的数值对应关系。
impl StatsLevel {
    // 根据传给底层的整数选择变体，绑定中的同名项可能代表不同级别。
    /// The crate variant carrying this level's discriminant.
    ///
    /// The crate passes the discriminant to C unchanged, so the variant is chosen by
    /// number rather than by name. Its names are offset from C's, e.g. our `ExceptTimers`
    /// is 2, which the crate calls `ExceptHistogramOrTimers`.
    fn to_crate(self) -> RocksdbStatsLevel {
        // A crate upgrade that renumbers its variants must break the build here rather
        // than silently open the DB with a different level.
        // 编译期核对关闭统计的编号，防止依赖升级后静默改变采集行为。
        static_assertions::const_assert_eq!(
            StatsLevel::DisableAll as i32,
            RocksdbStatsLevel::DisableAll as i32
        );
        // 核对引擎默认级别二在绑定中对应的变体。
        static_assertions::const_assert_eq!(
            StatsLevel::ExceptTimers as i32,
            RocksdbStatsLevel::ExceptHistogramOrTimers as i32
        );
        // 核对开启常规计时所需的编号三。
        static_assertions::const_assert_eq!(
            StatsLevel::ExceptDetailedTimers as i32,
            RocksdbStatsLevel::ExceptTimers as i32
        );
        // 核对仅排除锁内计时的编号四。
        static_assertions::const_assert_eq!(
            StatsLevel::ExceptTimeForMutex as i32,
            RocksdbStatsLevel::ExceptDetailedTimers as i32
        );
        // 核对完整统计实际传给底层的编号五。
        static_assertions::const_assert_eq!(
            StatsLevel::All as i32,
            RocksdbStatsLevel::ExceptTimeForMutex as i32
        );

        // 按已校验的编号逐项转换，开库和动态调级都复用这张映射。
        match self {
            // 关闭统计在两端使用相同的变体名。
            StatsLevel::DisableAll => RocksdbStatsLevel::DisableAll,
            // 默认级别要传二，直接使用绑定的同名项会传三。
            StatsLevel::ExceptTimers => RocksdbStatsLevel::ExceptHistogramOrTimers,
            // 绑定以 ExceptTimers 表示底层编号三。
            StatsLevel::ExceptDetailedTimers => RocksdbStatsLevel::ExceptTimers,
            // 绑定以 ExceptDetailedTimers 表示底层编号四。
            StatsLevel::ExceptTimeForMutex => RocksdbStatsLevel::ExceptDetailedTimers,
            // 完整统计通过绑定中编号为五的变体启用。
            StatsLevel::All => RocksdbStatsLevel::ExceptTimeForMutex,
        }
    }
}

// 将配置文件或 C++ 传入的单字节编号收窄为可表达的统计级别。
impl TryFrom<u8> for StatsLevel {
    // 转换失败沿用引擎错误，便于开库入口将原因返回调用方。
    type Error = Error;

    // 只接受绑定能准确传递给 RocksDB 的编号。
    fn try_from(level: u8) -> Result<Self> {
        // 显式列举支持值，避免把编号空缺当成相邻级别。
        Ok(match level {
            // 零是合法的关闭请求，不能当作缺省值。
            0 => StatsLevel::DisableAll,
            // 编号二显式选择默认级别，跳过计时器。
            2 => StatsLevel::ExceptTimers,
            // 三允许采集点查和定位等常规耗时。
            3 => StatsLevel::ExceptDetailedTimers,
            // 四仅排除锁内计时。
            4 => StatsLevel::ExceptTimeForMutex,
            // 五启用所有统计项目。
            5 => StatsLevel::All,
            // 绑定无法选择编号一，其他未知编号也一并拒绝。
            _ => {
                // 保留原始编号供调用方定位配置错误，不静默回退到默认级别。
                return Err(Error::InvalidArg(format!(
                    "rocksdb stats level {level} is not supported"
                )))
            }
        })
    }
}

// 每个打开的库独立持有读写句柄、共享统计入口和各指标的采样进度。
pub struct RocksDB {
    // 点查、写入和创建迭代器都通过此句柄访问同一个库。
    db: DB,
    // 保留开库选项以访问库正在更新的统计对象，运行时调级也走此入口。
    // Retain access to the Statistics instance shared with the opened DB.
    db_options: Options,
    // 记录上次点查累计次数和总微秒数，单独串行化点查采样。
    db_get_baseline: Mutex<RocksDBHistogramCountMicros>,
    // 记录按键定位的累计样本，顺序前进不消耗该基线。
    db_seek_baseline: Mutex<RocksDBHistogramCountMicros>,
    // 块缓存命中次数独立取差，采集命中时不推进未命中基线。
    block_cache_hit_baseline: Mutex<u64>,
    // 保存上次未命中总次数，无法据此直接推断物理读次数。
    block_cache_miss_baseline: Mutex<u64>,
    // 保存上次采样时全库写批次的累计字节数，与单次提交的 write_batch_bytes 分开计量。
    db_write_bytes_baseline: Mutex<u64>,
    // 保存整次数据库写调用的累计次数和微秒数。
    db_write_baseline: Mutex<RocksDBHistogramCountMicros>,
    // 单独跟踪预写日志同步的次数和总微秒数，多次写入可能共享一次同步。
    wal_sync_baseline: Mutex<RocksDBHistogramCountMicros>,
    // 记录已完成刷表作业公布的累计写入字节数。
    flush_write_bytes_baseline: Mutex<u64>,
    // 压实写入单独累计，采集时不会清掉刷表统计。
    compaction_write_bytes_baseline: Mutex<u64>,
    // 保存写停顿的累计微秒数，供下一轮计算新增等待时间。
    stall_micros_baseline: Mutex<u64>,
    // 按同步标志转换出的下标复用选项，零为普通写，一为等待日志同步。
    write_options: [WriteOptions; 2], // 0 for non-sync, 1 for sync.
    // 记住开库时的直接读模式，决定扫描是否向块缓存填入新块。
    use_direct_reads: bool,
}

// 由具体元数据格式解释合并操作数，RocksDB 在需要归并记录时调用。
pub trait MergeOp {
    // 旧值缺失时 MetaMergeOp 从空位图或用量为零开始合并，返回 None 表示无法生成最终值。
    fn full_merge<'a>(
        key: &[u8],
        value: Option<&[u8]>,
        operands: impl Iterator<Item = &'a [u8]>,
    ) -> Option<Vec<u8>>;

    // 只合并同键增量，例如位图分支仍返回 MergeState，留待完整合并时更新 GroupState。
    fn partial_merge<'a>(key: &[u8], operands: impl Iterator<Item = &'a [u8]>) -> Option<Vec<u8>>;
}

// 把原生数据库调用封装成引擎使用的读写、采样和扫描接口。
impl RocksDB {
    // 按配置打开元数据库并绑定长期有效的合并回调，失败时不返回半初始化句柄。
    pub fn open<T: MergeOp + 'static>(config: &RocksDBConfig) -> Result<Self> {
        // 从默认数据库选项开始覆盖引擎关心的设置。
        let mut db_options = Options::default();
        // 将缺库时能否新建的决定交给开库配置。
        db_options.create_if_missing(config.create);
        // 注册同一名称下的两种回调，MetaStore 在这里选用 MetaMergeOp。
        db_options.set_merge_operator(
            "merge",
            // 完整合并传入已有值，首次合并时该值可以为空。
            |key, value, operands| T::full_merge(key, value, operands.iter()),
            // 部分合并只消费本组操作数，保留与旧值合并的机会。
            |key, _value, operands| T::partial_merge(key, operands.iter()),
        );
        // 刷表和压实固定使用直接 I/O，独立于日志及前台读取开关。
        db_options.set_use_direct_io_for_flush_and_compaction(true);
        // 仅为数据库自身的预写日志选择 I/O 模式。
        db_options.set_use_direct_io_for_wal(config.use_direct_io_for_wal);
        // 把直接读开关应用到数据库，扫描时还会据此调整缓存策略。
        db_options.set_use_direct_reads(config.use_direct_reads);
        // 先转换到绑定要求的整数类型，再把小于八的结果提升到八。
        db_options.set_max_background_jobs(std::cmp::max(config.max_background_jobs as i32, 8));
        // 先创建共享统计对象，后续取样和动态切换级别都依赖它。
        db_options.enable_statistics();
        // 按底层编号设置采集粒度，关闭统计也沿用同一初始化路径。
        db_options.set_statistics_level(config.stats_level.to_crate());

        // // All keys in this DB use a 1-byte prefix to distinguish data types (chunk_meta,
        // // group_bits, pos_to_chunk, etc.). Setting a prefix extractor enables prefix bloom
        // // filters, which allows iterators to skip irrelevant SST blocks during prefix seeks.
        // db_options.set_prefix_extractor(SliceTransform::create_fixed_prefix(1));
        // db_options.set_memtable_prefix_bloom_ratio(0.1);

        // 单独配置基于块的表格式，上面的前缀提取器配置仍处于注释状态。
        let mut table_options = BlockBasedOptions::default();
        // 为布隆过滤器指定每键十位的预算，用于排除不可能命中的查询。
        table_options.set_bloom_filter(10.0, true);

        // 只有显式给出正容量才替换默认块缓存并启用下面的索引策略。
        if config.block_cache_size > 0 {
            // 按配置的字节容量创建最近最少使用缓存。
            let block_cache = Cache::new_lru_cache(config.block_cache_size as usize);
            // 表选项保留缓存引用，局部缓存句柄离开分支后库仍可使用它。
            table_options.set_block_cache(&block_cache);
            // 索引和过滤器块也放进该缓存，与数据块共享容量。
            table_options.set_cache_index_and_filter_blocks(true);
            // 固定第零层的索引和过滤器块，减少它们被其他读入块淘汰的机会。
            table_options.set_pin_l0_filter_and_index_blocks_in_cache(true);
        }

        // 开库前装入表工厂，使过滤器和缓存选项对该库生效。
        db_options.set_block_based_table_factory(&table_options);

        // 按只读标志选择底层打开接口，两条路径共用前面设置的合并规则。
        let db = if config.read_only {
            // 末参数为假，存在预写日志本身不会触发只读打开失败。
            DB::open_for_read_only(&db_options, &config.path, false)
        } else {
            // 普通模式允许后续写入，目录缺失时遵循前面的创建开关。
            DB::open(&db_options, &config.path)
        }
        // 两种打开方式的错误统一转成引擎错误并提前返回。
        .map_err(|err| Error::RocksDBError(format!("open rocksdb fail: {err:?}")))?;

        // 为要求同步的请求准备独立选项，避免并发写入时改动共享配置。
        let mut sync_write_options = WriteOptions::new();
        // sync 为真时要求同步 RocksDB 的预写日志，此选项不负责同步引擎另存的块文件。
        sync_write_options.set_sync(true);

        // 仅在打开成功后建立该实例的采样基线和写选项表。
        Ok(Self {
            // 把已打开的句柄移入封装对象，供后续读写借用。
            db,
            // 与句柄一起保存原选项，确保采样访问同一个统计实例。
            db_options,
            // 点查首次取差从零开始，涵盖开库后已记录的点查。
            db_get_baseline: Mutex::new(RocksDBHistogramCountMicros::default()),
            // 定位样本独立从零累计，点查采样不会改变它。
            db_seek_baseline: Mutex::new(RocksDBHistogramCountMicros::default()),
            // 首次命中采样返回开库以来的命中总数。
            block_cache_hit_baseline: Mutex::new(0),
            // 未命中单独从零计数，可与命中指标分开采样。
            block_cache_miss_baseline: Mutex::new(0),
            // 首次写入量从零计算，包含采样前的所有已统计写批次。
            db_write_bytes_baseline: Mutex::new(0),
            // 数据库写调用的次数和耗时都从零基线起算。
            db_write_baseline: Mutex::new(RocksDBHistogramCountMicros::default()),
            // 日志同步初始样本为空，与写调用分开计时。
            wal_sync_baseline: Mutex::new(RocksDBHistogramCountMicros::default()),
            // 刷表字节基线从零开始，等待作业完成后公布的计数。
            flush_write_bytes_baseline: Mutex::new(0),
            // 压实字节单独从零起算，避免和刷表写入混算。
            compaction_write_bytes_baseline: Mutex::new(0),
            // 首次停顿采样收集开库后已累计的等待微秒数。
            stall_micros_baseline: Mutex::new(0),
            // 固定两套选项的顺序，使布尔值可直接选中对应同步策略。
            write_options: [WriteOptions::new(), sync_write_options],
            // 保留读模式供以后每次构造迭代器时使用。
            use_direct_reads: config.use_direct_reads,
        })
    }

    // 从指定耗时直方图取一次区间样本，供上层同时上报次数和总微秒数。
    fn take_histogram_count_micros(
        &self,
        histogram: Histogram,
        baseline: &Mutex<RocksDBHistogramCountMicros>,
    ) -> RocksDBHistogramCountMicros {
        // 从读取样本到更新基线一直持锁，避免重复取差，锁中毒时 unwrap 会触发 panic。
        let mut previous = baseline.lock().unwrap();
        // 在锁内读取共享统计对象，锁只约束采集者，RocksDB 仍可并发更新直方图。
        let data = self.db_options.get_histogram_data(histogram);
        // 将本次累计读数保存为一组，供当前取差和下次采样共用。
        let current = RocksDBHistogramCountMicros {
            // 取直方图已记录的事件总数，计时关闭时可能没有样本。
            count: data.count(),
            // 取所有样本的微秒总和，保留次数供上层计算平均值。
            total_us: data.sum(),
        };
        // `HistogramStat::Add` updates a histogram with a plain load and store, so
        // concurrent writers can move the totals backwards; clamp instead of wrapping.
        // 分别计算两个累计量的差，某一项回退时只将该项本轮增量截为零。
        let delta = RocksDBHistogramCountMicros {
            // 次数回退时避免无符号下溢产生异常大的事件数。
            count: current.count.saturating_sub(previous.count),
            // 总耗时独立截断，避免一次并发读数回退放大延迟指标。
            total_us: current.total_us.saturating_sub(previous.total_us),
        };
        // Store the sample even when it moved backwards. Keeping the higher value would
        // avoid counting the recovery twice, but a real counter wrap or statistics reset
        // would then pin the baseline forever and silence the metric.
        // 回退后也更新基线，统计重置后能继续取差，但短暂回退再恢复时可能重复计数。
        *previous = current;
        // 交回区间样本，离开函数时释放该直方图的基线锁。
        delta
    }

    // 向监控端提供点查次数与耗时，包含固定切片读取，排除迭代扫描。
    /// `rocksdb.db.get.micros` since the previous sample.
    ///
    /// The count is the number of point lookups (`get_pinned` included); iterator scans are
    /// not included. Empty below `kExceptDetailedTimers`. The first sample covers lookups
    /// since open.
    pub fn take_db_get_count_micros(&self) -> RocksDBHistogramCountMicros {
        // 只推进点查基线，统计级别不足时无计时样本可取。
        self.take_histogram_count_micros(Histogram::DbGet, &self.db_get_baseline)
    }

    // 采集按键定位的次数和总耗时，连续调用 next 不增加定位次数。
    /// `rocksdb.db.seek.micros` since the previous sample.
    ///
    /// The count is the number of timed keyed seeks (`Seek` and `SeekForPrev`); `Next` does
    /// not contribute. Empty below `kExceptDetailedTimers`. The first sample covers seeks
    /// since open.
    pub fn take_db_seek_count_micros(&self) -> RocksDBHistogramCountMicros {
        // 定位与点查使用不同直方图，分开取差才能区分两类读取成本。
        self.take_histogram_count_micros(Histogram::DbSeek, &self.db_seek_baseline)
    }

    // 汇总各类块的缓存命中增量，包含启用缓存的索引和过滤器块。
    /// `rocksdb.block.cache.hit` since the previous sample.
    ///
    /// Total block cache hits, for example data blocks, index and filter blocks, and
    /// compression dictionaries. Index and filter blocks are cached only when
    /// `cache_index_and_filter_blocks` is enabled. The first sample covers hits since open.
    pub fn take_block_cache_hit_count(&self) -> u64 {
        // 独占命中基线直到写回，其他采集者随后只能取走新的命中次数。
        let mut previous = self.block_cache_hit_baseline.lock().unwrap();
        // 从共享统计中读取累计命中次数，不清空 RocksDB 计数器。
        let current = self.db_options.get_ticker_count(Ticker::BlockCacheHit);
        // 按无符号回绕计算差值，计数器若被重置也会按回绕解释。
        let delta = current.wrapping_sub(*previous);
        // 在释放锁前记住此次读数，下一轮从这里起算。
        *previous = current;
        delta
    }

    // 取块缓存未命中次数，系统页缓存仍可能满足这些读取。
    /// `rocksdb.block.cache.miss` since the previous sample.
    ///
    /// Total block cache misses. A miss may still be served from the page cache, so it does
    /// not imply a disk read. The first sample covers misses since open.
    pub fn take_block_cache_miss_count(&self) -> u64 {
        // 只锁未命中基线，命中与未命中两次取样并非同一时刻的快照。
        let mut previous = self.block_cache_miss_baseline.lock().unwrap();
        // 读取所有受统计块类型的未命中总次数。
        let current = self.db_options.get_ticker_count(Ticker::BlockCacheMiss);
        // 按回绕规则取新增次数，不采用直方图的截零策略。
        let delta = current.wrapping_sub(*previous);
        // 推进未命中采样进度，保留命中指标的独立采样区间。
        *previous = current;
        delta
    }

    // 统计全库写批次的字节增量，包括前台提交以外的写入，刷表和压实另计。
    /// `rocksdb.bytes.written` since the previous sample.
    ///
    /// The batch bytes of every write this DB applies, not only the commits. Divided by the
    /// count from `take_db_write_count_micros` it gives the mean bytes per write. The first
    /// sample covers writes since open.
    pub fn take_db_write_bytes(&self) -> u64 {
        // 锁住字节基线，避免并发采样把同一批写入量上报两次。
        let mut previous = self.db_write_bytes_baseline.lock().unwrap();
        // 此计数与写调用次数分别加锁，两次采样之间仍可插入新的写入。
        let current = self.db_options.get_ticker_count(Ticker::BytesWritten);
        // 对累计字节数做回绕减法，得到本轮写入量。
        let delta = current.wrapping_sub(*previous);
        // 保存最新字节读数，写调用次数仍由另一基线负责。
        *previous = current;
        delta
    }

    // 按数据库写调用采集次数和耗时，包含调用中等待日志同步的时间。
    /// `rocksdb.db.write.micros` since the previous sample.
    ///
    /// One entry per `DB::Write` call, covering the whole call including the WAL sync.
    /// Every writer of this DB counts, so it differs from `RocksDBMetrics::update_latency`,
    /// which times only the engine's own foreground persist and commit batches. The first
    /// sample covers calls since open.
    pub fn take_db_write_count_micros(&self) -> RocksDBHistogramCountMicros {
        // 从整库写直方图取差，覆盖范围大于引擎前台提交计时。
        self.take_histogram_count_micros(Histogram::DbWrite, &self.db_write_baseline)
    }

    // 采集实际日志同步次数及耗时，不能据此直接推算提交请求数。
    /// `rocksdb.wal.file.sync.micros` since the previous sample.
    ///
    /// One entry per WAL sync, so the count is the number of syncs rather than the number of
    /// writers. The first sample covers syncs since open.
    pub fn take_wal_sync_count_micros(&self) -> RocksDBHistogramCountMicros {
        // 单独读取预写日志同步直方图，避免把整个写调用耗时归到同步阶段。
        self.take_histogram_count_micros(Histogram::WalFileSyncMicros, &self.wal_sync_baseline)
    }

    // 读取当前等待刷表的不可变内存表数量，连续读取不会消耗计数。
    /// Memtables waiting to be flushed, current value.
    ///
    /// Writers stop adding new memtables once this reaches
    /// `max_write_buffer_number`.
    pub fn immutable_memtable_count(&self) -> u64 {
        self.db
            // 查询数据库当前属性，观察刷表尚未消化的积压。
            .property_int_value(properties::NUM_IMMUTABLE_MEM_TABLE)
            // 将查询报错转成缺值，使监控采样无需传播数据库错误。
            .ok()
            // 把属性不存在和属性读取失败归并为同一种缺值。
            .flatten()
            // 缺值按零上报，因此零也可能表示属性不可获取。
            .unwrap_or(0)
    }

    // 采集已完成刷表作业新增的写入字节，供磁盘写入量统计汇总。
    /// Flush write bytes published since the previous flush sample.
    ///
    /// Reported at job completion, so short-interval rates can be uneven. The first sample
    /// covers writes since open. Sampling and baseline updates are serialized independently
    /// of compaction sampling, and the RocksDB counter is not reset.
    pub fn take_flush_write_bytes(&self) -> u64 {
        // 刷表采集者共用此锁，压实采集可以同时进行。
        let mut previous = self.flush_write_bytes_baseline.lock().unwrap();
        // 读取刷表累计写入量，尚未公布结果的作业留待以后采集。
        let current = self.db_options.get_ticker_count(Ticker::FlushWriteBytes);
        // 按回绕规则计算本轮刷表字节数，短周期内可能集中增长。
        let delta = current.wrapping_sub(*previous);
        // 只更新刷表基线，不重置底层累计量。
        *previous = current;
        delta
    }

    // 读取第零层当前文件数，用于观察尚未被压实消化的文件积压。
    /// Files in level 0, current value.
    ///
    /// Each flush produces one file, and L0 files have overlapping key ranges, so every
    /// point lookup and prefix seek visits all of them. This is the read amplification
    /// that compaction has not absorbed yet.
    pub fn level0_file_count(&self) -> u64 {
        self.db
            // 明确查询第零层，避免将其他层的文件数计入该指标。
            .property_int_value(properties::num_files_at_level(0))
            // 属性查询失败时放弃错误详情，监控读取仍可返回数值。
            .ok()
            // 把查询失败和未提供该属性统一视为没有读数。
            .flatten()
            // 缺少读数时也返回零，不能据此断言第零层为空。
            .unwrap_or(0)
    }

    // 汇总自动及手动压实产生的写入字节，不含预写日志和块文件。
    /// Compaction write bytes published since the previous compaction sample.
    ///
    /// Both automatic and manual compactions count. The counter excludes the WAL and the
    /// engine's chunk files. The first sample covers writes since open. Sampling and baseline
    /// updates are serialized, so concurrent callers cannot count the same bytes twice or move
    /// the baseline backwards. Does not consume pending flush bytes or reset the RocksDB
    /// counter.
    pub fn take_compaction_write_bytes(&self) -> u64 {
        // 串行化压实采样和基线写回，防止较早的读数覆盖较新的读数。
        let mut previous = self.compaction_write_bytes_baseline.lock().unwrap();
        // 读取压实作业已公布的累计写入字节数。
        let current = self.db_options.get_ticker_count(Ticker::CompactWriteBytes);
        // 按无符号回绕取本轮增量，供上层叠加到磁盘写入统计。
        let delta = current.wrapping_sub(*previous);
        // 只消费压实增量，刷表字节仍由独立采样接口读取。
        *previous = current;
        delta
    }

    // 返回上次采样以来新增的写停顿微秒数。
    /// `rocksdb.stall.micros` since the previous sample. The first sample covers stalls
    /// since open.
    pub fn take_stall_micros(&self) -> u64 {
        // 用专属锁防止多个采集者重复计算同一段停顿。
        let mut previous = self.stall_micros_baseline.lock().unwrap();
        // 读取累计停顿时长，单位为微秒而非停顿发生次数。
        let current = self.db_options.get_ticker_count(Ticker::StallMicros);
        // 按回绕减法扣除上轮已经上报的等待时间。
        let delta = current.wrapping_sub(*previous);
        // 将当前累计时长记为下一次采样的起点。
        *previous = current;
        delta
    }

    // 运行中调整已打开库的统计粒度，无需重新打开数据库。
    pub fn set_stats_level(&self, level: StatsLevel) {
        // 通过开库时共享的统计对象应用新编号，此处不重置各项采样基线。
        self.db_options.set_statistics_level(level.to_crate());
    }

    // 按完整键点查，命中后返回生命周期受数据库借用约束的值句柄。
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<DBPinnableSlice<'_>>> {
        // 请求固定结果，调用方可在句柄存活期间直接解析值字节。
        match self.db.get_pinned(key) {
            // 键缺失返回 Ok(None)，例如 query_used_size 会将缺失的用量键解释为零字节。
            Ok(v) => Ok(v),
            // 读取或合并失败单独返回数据库错误，避免把损坏记录当作缺失。
            Err(e) => Err(Error::RocksDBError(format!("RocksDB fail: {e:?}"))),
        }
    }

    // 直接写入单个键值，适用于单独更新数据库版本等场景。
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>, sync: bool) -> Result<()> {
        // 这次调用直接访问数据库，不会等待后续批次统一提交。
        match self
            .db
            // 用同步标志选取预建选项，为真时等待日志同步。
            .put_opt(key, value, &self.write_options[sync as usize])
        {
            // 底层按所选策略完成后向调用方返回成功。
            Ok(v) => Ok(v),
            // 保留原生错误详情，调用方据此中止依赖这次写入的后续步骤。
            Err(e) => Err(Error::RocksDBError(format!("RocksDB fail: {e:?}"))),
        }
    }

    // 直接提交单键删除，需与其他变动一起生效的删除应放入批次。
    pub fn delete(&self, key: impl AsRef<[u8]>, sync: bool) -> Result<()> {
        // 按调用方指定的同步策略写删除记录，不预先查询键是否存在。
        match self.db.delete_opt(key, &self.write_options[sync as usize]) {
            // 删除调用成功不说明此前一定存在该键。
            Ok(v) => Ok(v),
            // 底层拒绝删除时把错误交回调用方，此层不重试。
            Err(e) => Err(Error::RocksDBError(format!("RocksDB fail: {e:?}"))),
        }
    }

    // MetaBatch 用它收集位置变更，单独暂存候选块时引擎也可直接使用原生批次。
    pub fn new_write_batch() -> WriteBatch {
        // 批次由调用方持有，构造时还未绑定一次数据库写入。
        WriteBatch::default()
    }

    // MetaStore::write 原样转交批次和同步标志，混合提交的两组操作共用一次 write_opt。
    pub fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        // 混合提交按块 ID 顺序锁住提交组的缓存条目，写库期间一直持锁，sync 为真时还要等待日志同步。
        match self.db.write_opt(batch, &self.write_options[sync as usize]) {
            // 混合提交随后才发布位置、更新缓存并登记暂存组，登记冲突仍可使整批返回错误。
            Ok(v) => Ok(v),
            // 本层不重试已移交的批次，混合提交收到错误后跳过两个收尾步骤。
            Err(e) => Err(Error::RocksDBError(format!("RocksDB fail: {e:?}"))),
        }
    }

    // 为没有预计条数上限的遍历创建借用数据库的迭代器。
    pub fn new_iterator(&self) -> RocksDBIterator<'_> {
        // 用最大值选择大范围预读策略，实际结束位置由扫描逻辑判断。
        self.new_iterator_with_max_count(u64::MAX)
    }

    // 依据预计记录数选择预读策略，分页调用方仍需自行判断停止位置。
    /// Use the expected scan limit as a readahead hint, not an iteration bound.
    /// Limits up to 4096 retain RocksDB's automatic readahead instead of eagerly
    /// reading 4 MiB from each SST. Larger and unlimited scans keep bulk readahead.
    /// Record sizes vary, so this is a scan-size heuristic, not a byte budget.
    pub fn new_iterator_with_max_count(&self, max_count: u64) -> RocksDBIterator<'_> {
        // 预计不超过四千零九十六条时沿用自动预读，阈值按条数计算。
        const SMALL_SCAN_MAX_COUNT: u64 = 4096;
        // 每个迭代器单独设置读选项，避免扫描策略影响普通点查。
        let mut read_options = ReadOptions::default();
        // 超过阈值才启用大块预读，实际条数仍由 query_chunks_by_timestamp 等调用方限制。
        if max_count > SMALL_SCAN_MAX_COUNT {
            // 大范围扫描为每个相关 SST 设置 4 MiB 的预读量。
            read_options.set_readahead_size(Size::mebibyte(4).into());
        }
        // 直接读模式下还需单独控制 RocksDB 自身的块缓存。
        if self.use_direct_reads {
            // 扫描时不把新读入的块填进缓存，减少对已有热点块的挤占。
            read_options.fill_cache(false);
        }
        // 把读选项交给原生迭代器，调用方须先定位再访问当前键值。
        RocksDBIterator(self.db.raw_iterator_opt(read_options))
    }
}

// 在封装对象销毁时记录关闭入口，数据库资源由字段自身的析构逻辑释放。
impl Drop for RocksDB {
    // 这里仅记录即将关闭，日志不代表数据已经完成刷盘。
    fn drop(&mut self) {
        tracing::info!("RocksDB {:?} is closing...", self.db);
    }
}

// 封装借用数据库的原生游标，迭代器不能比所属数据库活得更久。
pub struct RocksDBIterator<'a>(DBRawIterator<'a>);

// 既支持按前缀回调遍历，也允许分页查询自行控制游标。
impl RocksDBIterator<'_> {
    // 对连续匹配前缀的每对键值同步调用一次回调，成功时返回处理条数。
    pub fn iterate<P, Fn>(&mut self, prefix: P, mut func: Fn) -> Result<usize>
    where
        // 允许直接传入元数据键或字节切片，定位和前缀检查使用相同编码。
        P: AsRef<[u8]>,
        // 回调可修改外部累积结果，键值只在当前借用期间可用。
        Fn: FnMut(&[u8], &[u8]) -> Result<()>,
    {
        // 独占底层游标，保证检查、读取和前进都针对同一位置。
        let it = &mut self.0;
        // 先移到首个不小于前缀的键，定位结果仍可能落在下一个键族。
        it.seek(prefix.as_ref());
        // 每次遍历重新计数，空范围正常返回零。
        let mut count = 0;
        // 先确认游标有效再解包键，遇到首个不同前缀或游标失效就停止。
        while it.valid() && it.key().unwrap().starts_with(prefix.as_ref()) {
            // 缺值时传空切片，回调报错就停在当前键，回填任务等已分批写入的记录不会撤销。
            func(it.key().unwrap(), it.value().unwrap_or(&[]))?;
            // 回调成功后才前进，上一项键值切片不能跨这次移动继续使用。
            it.next();
            // 只累计已成功交给回调处理的记录。
            count += 1;
        }
        // 检查定位或前进是否出错，避免把读取中断误报为正常结束。
        self.status()?;
        // 仅在回调和游标状态均正常时交付总条数。
        Ok(count)
    }

    // 定位到不小于目标字节串的首键，调用方另行确认是否匹配范围。
    pub fn seek<P>(&mut self, prefix: P) -> Result<()>
    where
        P: AsRef<[u8]>,
    {
        // 从当前迭代器的读视图重新定位，允许目标键本身不存在。
        self.0.seek(prefix.as_ref());
        // 立即传播定位错误，成功也可能已到末尾，取值前仍需检查有效性。
        self.status()
    }

    // 判断当前位置能否读取键值，失效原因要结合状态接口判断。
    pub fn valid(&self) -> bool {
        // 原样返回底层有效标志，不移动游标。
        self.0.valid()
    }

    // 让手动扫描方在游标失效时区分自然结束和底层故障。
    pub fn status(&self) -> Result<()> {
        self.0
            // 读取迭代器保存的操作状态，不依赖当前是否还有键。
            .status()
            // 把游标错误转换为块引擎可传播的数据库错误。
            .map_err(|e| Error::RocksDBError(e.to_string()))
    }

    // 前进一步后由调用方检查有效性，并在扫描结束时核对状态。
    pub fn next(&mut self) {
        // 移动会结束当前键值的借用，需保留的数据应在移动前复制。
        self.0.next();
    }

    // 借用当前位置的键字节，供上层校验键族或分页边界。
    pub fn key(&self) -> Option<&[u8]> {
        // 游标无效时返回空选项，不为缺失的键构造占位字节。
        self.0.key()
    }

    // 借用当前记录的值，调用方可就地反序列化元数据。
    pub fn value(&self) -> Option<&[u8]> {
        // 保留无值与空字节串的区别，由具体扫描接口选择缺值策略。
        self.0.value()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_rocksdb_create_get_set() {
        use super::super::*;
        let dir = tempfile::tempdir().unwrap();

        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();

        let value = rocksdb.get("merry".as_bytes()).unwrap();
        assert!(value.is_none());

        rocksdb
            .put("merry".as_bytes(), "world".as_bytes(), false)
            .unwrap();

        let value = rocksdb.get("merry".as_bytes()).unwrap();
        assert_eq!(value.as_deref(), Some("world".as_bytes()));

        let mut batch = RocksDB::new_write_batch();
        batch.put("merry", "RocksDB");
        batch.put("peace", "love");
        rocksdb.write(batch, false).unwrap();

        let value = rocksdb.get("merry".as_bytes()).unwrap();
        assert_eq!(value.as_deref(), Some("RocksDB".as_bytes()));
        let value = rocksdb.get("peace".as_bytes()).unwrap();
        assert_eq!(value.as_deref(), Some("love".as_bytes()));

        let mut batch = RocksDB::new_write_batch();
        batch.merge("merry", "1");
        batch.merge("merry", "2");
        for i in 0..16 {
            batch.merge("merge", format!("{i}"));
        }
        rocksdb.write(batch, false).unwrap();

        let value = rocksdb.get("merry".as_bytes()).unwrap();
        assert_eq!(value.as_deref(), Some("RocksDB12".as_bytes()));
        let value = rocksdb.get("merge".as_bytes()).unwrap();
        assert_eq!(value.as_deref(), Some("0123456789101112131415".as_bytes()));

        let mut it = rocksdb.new_iterator();
        let mut count = 0;
        let mut runner = |_: &[u8], _: &[u8]| {
            count += 1;
            crate::Result::Ok(())
        };

        assert_eq!(it.iterate("m", &mut runner).unwrap(), 2);
        assert_eq!(it.iterate("a", &mut runner).unwrap(), 0);
        assert_eq!(it.iterate("z", &mut runner).unwrap(), 0);

        let config = RocksDBConfig {
            path: std::path::Path::new("/proc/test").into(),
            create: true,
            ..Default::default()
        };
        assert!(RocksDB::open::<MetaMergeOp>(&config).is_err());
    }

    #[test]
    fn test_rocksdb_metrics_since_last_sample() {
        use super::super::*;

        let dir = tempfile::tempdir().unwrap();
        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            // RocksDB still creates its default block cache; zero only keeps the wrapper from
            // enabling `cache_index_and_filter_blocks`, so filter and index blocks stay out of
            // the hit and miss tickers.
            block_cache_size: 0,
            stats_level: StatsLevel::ExceptDetailedTimers,
            ..Default::default()
        };
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();
        let mut batch = RocksDB::new_write_batch();
        batch.put("key", vec![0x5a; 4096]);
        rocksdb.write(batch, true).unwrap();

        assert!(rocksdb.take_db_write_bytes() > 0);
        assert!(rocksdb.take_db_write_count_micros().count > 0);
        assert!(rocksdb.take_wal_sync_count_micros().count > 0);

        assert_eq!(rocksdb.take_db_write_bytes(), 0);
        assert_eq!(
            rocksdb.take_db_write_count_micros(),
            crate::RocksDBHistogramCountMicros::default()
        );
        assert_eq!(
            rocksdb.take_wal_sync_count_micros(),
            crate::RocksDBHistogramCountMicros::default()
        );

        rocksdb.db.flush().unwrap();
        // The first lookup fills the cold block cache; the repeats hit it.
        for _ in 0..3 {
            assert!(rocksdb.get(b"key").unwrap().is_some());
        }
        let mut iter = rocksdb.new_iterator();
        iter.seek(b"key").unwrap();
        assert!(iter.valid());

        assert_eq!(rocksdb.take_db_get_count_micros().count, 3);
        assert_eq!(rocksdb.take_db_seek_count_micros().count, 1);
        // The first get loads the single data block and misses; the two later gets and the
        // seek each hit it.
        assert_eq!(rocksdb.take_block_cache_miss_count(), 1);
        assert_eq!(rocksdb.take_block_cache_hit_count(), 3);

        // `Next` advances the iterator without a new keyed seek.
        iter.next();
        assert_eq!(rocksdb.take_db_seek_count_micros().count, 0);

        // Sampling drains the deltas.
        assert_eq!(
            rocksdb.take_db_get_count_micros(),
            crate::RocksDBHistogramCountMicros::default()
        );
        assert_eq!(
            rocksdb.take_db_seek_count_micros(),
            crate::RocksDBHistogramCountMicros::default()
        );
        assert_eq!(rocksdb.take_block_cache_hit_count(), 0);
        assert_eq!(rocksdb.take_block_cache_miss_count(), 0);
    }

    #[test]
    fn test_set_stats_level_applies_to_open_db() {
        use super::super::*;

        let dir = tempfile::tempdir().unwrap();
        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            stats_level: StatsLevel::DisableAll,
            ..Default::default()
        };
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();
        let write = || {
            let mut batch = RocksDB::new_write_batch();
            batch.put("key", vec![0x5a; 4096]);
            rocksdb.write(batch, true).unwrap();
        };

        write();
        assert_eq!(
            rocksdb.take_db_write_count_micros(),
            crate::RocksDBHistogramCountMicros::default()
        );
        assert_eq!(rocksdb.take_db_write_bytes(), 0);

        rocksdb.set_stats_level(StatsLevel::ExceptDetailedTimers);
        write();
        assert!(rocksdb.take_db_write_count_micros().count > 0);
        assert!(rocksdb.take_db_write_bytes() > 0);

        rocksdb.set_stats_level(StatsLevel::DisableAll);
        write();
        assert_eq!(
            rocksdb.take_db_write_count_micros(),
            crate::RocksDBHistogramCountMicros::default()
        );
        assert_eq!(rocksdb.take_db_write_bytes(), 0);
    }

    #[test]
    fn test_level0_and_immutable_memtable_counts() {
        use super::super::*;

        let dir = tempfile::tempdir().unwrap();
        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();
        rocksdb
            .db
            .set_options(&[("disable_auto_compactions", "true")])
            .unwrap();

        assert_eq!(rocksdb.level0_file_count(), 0);
        assert_eq!(rocksdb.immutable_memtable_count(), 0);

        // Each flush publishes one level-0 file; with auto compaction off they accumulate.
        for files in 1..=2 {
            let mut batch = RocksDB::new_write_batch();
            batch.put("key", vec![0x5a; 4096]);
            rocksdb.write(batch, false).unwrap();
            rocksdb.db.flush().unwrap();
            assert_eq!(rocksdb.level0_file_count(), files);
            assert_eq!(rocksdb.immutable_memtable_count(), 0);
        }
    }

    #[test]
    fn test_write_bytes_since_last_sample() {
        use super::super::*;
        use sfzhou_rocksdb::{statistics::Ticker, BottommostLevelCompaction, CompactOptions};
        use std::sync::Barrier;

        let dir = tempfile::tempdir().unwrap();
        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();
        rocksdb
            .db
            .set_options(&[("disable_auto_compactions", "true")])
            .unwrap();
        let totals = || {
            (
                rocksdb
                    .db_options
                    .get_ticker_count(Ticker::CompactWriteBytes),
                rocksdb.db_options.get_ticker_count(Ticker::FlushWriteBytes),
            )
        };
        let write = |version| {
            let mut batch = RocksDB::new_write_batch();
            for index in 0..128 {
                batch.put(format!("key_{index:06}"), vec![version; 4096]);
            }
            rocksdb.write(batch, true).unwrap();
        };
        let mut options = CompactOptions::default();
        options.set_bottommost_level_compaction(BottommostLevelCompaction::Force);
        let compact = || {
            rocksdb
                .db
                .compact_range_opt(None::<&[u8]>, None::<&[u8]>, &options);
        };
        assert_eq!(totals(), (0, 0));

        // Overlapping SSTs require real compaction I/O, not just a trivial move.
        for version in 0..2 {
            let before = totals();
            write(version);
            assert_eq!(totals(), before, "WAL writes must not count");
            rocksdb.db.flush().unwrap();
            assert_eq!(totals().0, 0);
            assert!(totals().1 > before.1);
        }
        let before_compaction = totals();
        compact();
        let first = totals();
        assert!(first.0 > 0);
        assert_eq!(first.1, before_compaction.1);

        // Sampling compaction repeatedly must leave all pending flush bytes intact.
        // Each first sample includes all writes since open, then consumes them.
        assert_eq!(rocksdb.take_compaction_write_bytes(), first.0);
        assert_eq!(rocksdb.take_compaction_write_bytes(), 0);
        assert_eq!(rocksdb.take_flush_write_bytes(), first.1);
        assert_eq!(rocksdb.take_flush_write_bytes(), 0);

        write(2);
        rocksdb.db.flush().unwrap();
        let after_flush = totals();
        assert_eq!(rocksdb.take_compaction_write_bytes(), 0);
        let flush = rocksdb.take_flush_write_bytes();
        assert!(flush > 0);
        assert_eq!(flush, after_flush.1 - first.1);
        assert_eq!(rocksdb.take_flush_write_bytes(), 0);

        compact();
        let after_compaction = totals();
        assert_eq!(rocksdb.take_flush_write_bytes(), 0);
        let compaction = rocksdb.take_compaction_write_bytes();
        assert!(compaction > 0);
        assert_eq!(compaction, after_compaction.0 - after_flush.0);
        assert_eq!(rocksdb.take_compaction_write_bytes(), 0);

        // Reverse the order: frequent flush samples must preserve pending compaction.
        write(3);
        rocksdb.db.flush().unwrap();
        compact();
        let reversed = totals();
        assert!(reversed.0 > after_compaction.0);
        assert!(reversed.1 > after_compaction.1);
        assert_eq!(
            rocksdb.take_flush_write_bytes(),
            reversed.1 - after_compaction.1
        );
        assert_eq!(rocksdb.take_flush_write_bytes(), 0);
        assert_eq!(
            rocksdb.take_compaction_write_bytes(),
            reversed.0 - after_compaction.0
        );
        assert_eq!(rocksdb.take_compaction_write_bytes(), 0);

        // Concurrent collectors share each baseline, including across later rounds.
        for version in 4..6 {
            let before = totals();
            write(version);
            rocksdb.db.flush().unwrap();
            compact();
            let after = totals();
            let pending = (after.0 - before.0, after.1 - before.1);
            assert!(pending.0 > 0);
            assert!(pending.1 > 0);
            let barrier = Barrier::new(8);
            let sampled = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            (
                                rocksdb.take_compaction_write_bytes(),
                                rocksdb.take_flush_write_bytes(),
                            )
                        })
                    })
                    .collect();
                handles.into_iter().fold((0, 0), |total, handle| {
                    let sample = handle.join().unwrap();
                    (total.0 + sample.0, total.1 + sample.1)
                })
            });
            assert_eq!(sampled, pending);
            assert_eq!(rocksdb.take_compaction_write_bytes(), 0);
            assert_eq!(rocksdb.take_flush_write_bytes(), 0);
        }
        drop(rocksdb);

        // Statistics belong to an open DB instance and are not persisted.
        let reopened = RocksDB::open::<MetaMergeOp>(&RocksDBConfig {
            create: false,
            ..config
        })
        .unwrap();
        assert_eq!(reopened.take_compaction_write_bytes(), 0);
        assert_eq!(reopened.take_flush_write_bytes(), 0);
    }

    #[test]
    fn test_rocksdb_parallel_write() {
        use super::super::*;
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();

        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        let rocksdb = Arc::new(RocksDB::open::<MetaMergeOp>(&config).unwrap());

        const T: usize = 16;
        const N: usize = 1000;
        let mut threads = vec![];
        for i in 0..T {
            let rocksdb = rocksdb.clone();
            threads.push(
                std::thread::Builder::new()
                    .name(format!("test-{i}"))
                    .spawn(move || {
                        for j in 0..N {
                            let value = [j as u8; 32];
                            let mut batch = RocksDB::new_write_batch();
                            batch.put(format!("a{}atesta", i * N + j), value);
                            batch.put(format!("b{}btestb", i * N + j), value);
                            batch.merge(format!("m{}mtestm", i * N + j), value);
                            rocksdb.write(batch, false).unwrap();
                        }
                    })
                    .unwrap(),
            )
        }

        for thread in threads {
            thread.join().unwrap();
        }
    }

    #[test]
    fn test_rocksdb_invalid_merge() {
        use super::super::*;
        let dir = tempfile::tempdir().unwrap();

        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        };

        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();

        let mut batch = RocksDB::new_write_batch();
        batch.merge("invalid_merge", "");
        rocksdb.write(batch, false).unwrap();

        assert!(rocksdb.get("invalid_merge").is_err());

        let mut runner = |_: &[u8], _: &[u8]| crate::Result::Ok(());
        let mut it = rocksdb.new_iterator();
        assert!(it.iterate("invalid_merge", &mut runner).is_err());

        assert!(it.seek("invalid_merge").is_err());

        assert!(rocksdb.put("invalid_merge", "ok", false).is_ok());
        assert!(rocksdb.get("invalid_merge").is_ok());
        drop(it);

        let mut it = rocksdb.new_iterator();
        assert_eq!(it.iterate("invalid_merge", &mut runner), Ok(1));

        it.seek("invalid_merge").unwrap();
        assert!(it.valid());
        assert_eq!(it.key().unwrap(), "invalid_merge".as_bytes());
        assert_eq!(it.value().unwrap(), "ok".as_bytes());

        it.next();
        assert!(!it.valid());
        assert!(it.status().is_ok());

        drop(it);
        drop(rocksdb);
        let config = RocksDBConfig {
            path: dir.path().into(),
            create: false,
            read_only: true,
            ..Default::default()
        };
        RocksDB::open::<MetaMergeOp>(&config).unwrap();
    }

    #[test]
    fn test_small_iterator_avoids_large_sst_readahead() {
        use super::*;
        use sfzhou_rocksdb::{statistics::Ticker, DBCompressionType};

        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_use_direct_reads(true);
        options.set_compression_type(DBCompressionType::None);
        options.set_disable_auto_compactions(true);
        options.enable_statistics();

        // An uncompressed SST larger than the full-scan readahead prevents
        // compression or reaching EOF from hiding the extra physical reads.
        let db = DB::open(&options, dir.path()).unwrap();
        let mut batch = WriteBatch::default();
        let value = vec![42; 2048];
        for index in 0..4096 {
            batch.put(format!("key_{index:06}"), &value);
        }
        db.write(batch).unwrap();
        db.flush().unwrap();
        drop(db);

        let rocksdb = RocksDB {
            db: DB::open(&options, dir.path()).unwrap(),
            db_options: options.clone(),
            db_get_baseline: std::sync::Mutex::new(RocksDBHistogramCountMicros::default()),
            db_seek_baseline: std::sync::Mutex::new(RocksDBHistogramCountMicros::default()),
            block_cache_hit_baseline: std::sync::Mutex::new(0),
            block_cache_miss_baseline: std::sync::Mutex::new(0),
            db_write_bytes_baseline: std::sync::Mutex::new(0),
            db_write_baseline: std::sync::Mutex::new(RocksDBHistogramCountMicros::default()),
            wal_sync_baseline: std::sync::Mutex::new(RocksDBHistogramCountMicros::default()),
            flush_write_bytes_baseline: std::sync::Mutex::new(0),
            compaction_write_bytes_baseline: std::sync::Mutex::new(0),
            stall_micros_baseline: std::sync::Mutex::new(0),
            write_options: [WriteOptions::default(), WriteOptions::default()],
            use_direct_reads: true,
        };
        // These file-reader counters include prefetch bytes, unlike
        // PerfMetric::BlockReadByte, which counts requested blocks only.
        let read_bytes = || {
            options.get_ticker_count(Ticker::LastLevelReadBytes)
                + options.get_ticker_count(Ticker::NonLastLevelReadBytes)
        };
        let scan = |max_count| {
            let before = read_bytes();
            let mut it = rocksdb.new_iterator_with_max_count(max_count);
            it.seek(b"key_000000").unwrap();
            for index in 0..8 {
                assert_eq!(it.key().unwrap(), format!("key_{index:06}").as_bytes());
                assert_eq!(it.value().unwrap(), value.as_slice());
                it.next();
            }
            it.status().unwrap();
            drop(it);
            read_bytes() - before
        };

        // Both iterators read the same records, and direct-read scans do not
        // populate the data block cache, keeping both measurements comparable.
        let bounded_bytes = scan(8);
        let unlimited_bytes = scan(u64::MAX);
        assert!(bounded_bytes > 0, "the bounded scan must read the SST");
        assert!(
            unlimited_bytes > bounded_bytes * 16,
            "bounded scan read {bounded_bytes} bytes; unlimited scan read {unlimited_bytes} bytes"
        );
    }

    #[test]
    fn test_rocksdb_direct_reads_with_block_cache() {
        use super::super::*;
        let dir = tempfile::tempdir().unwrap();

        let config = RocksDBConfig {
            path: dir.path().into(),
            create: true,
            use_direct_reads: true,
            block_cache_size: 64 * 1024 * 1024, // 64 MiB
            ..Default::default()
        };

        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();
        assert!(rocksdb.use_direct_reads);

        // Write enough data to span multiple SST blocks.
        const N: usize = 1000;
        for i in 0..N {
            let key = format!("key_{:06}", i);
            let value = vec![i as u8; 512];
            rocksdb.put(key.as_bytes(), &value, false).unwrap();
        }

        // Flush memtable to SST so that reads go through direct I/O path.
        rocksdb.db.flush().unwrap();

        // Point reads should work correctly.
        for i in 0..N {
            let key = format!("key_{:06}", i);
            let value = rocksdb.get(key.as_bytes()).unwrap().unwrap();
            assert_eq!(value.len(), 512);
            assert_eq!(value[0], i as u8);
        }

        // Iterator scan should work correctly (fill_cache=false when direct reads).
        let mut it = rocksdb.new_iterator();
        let mut count = 0;
        let mut runner = |key: &[u8], value: &[u8]| {
            assert!(key.starts_with(b"key_"));
            assert_eq!(value.len(), 512);
            count += 1;
            crate::Result::Ok(())
        };
        assert_eq!(it.iterate("key_", &mut runner).unwrap(), N);

        // Reopen with direct reads disabled — iterator should still work.
        drop(it);
        drop(rocksdb);
        let config = RocksDBConfig {
            path: dir.path().into(),
            create: false,
            use_direct_reads: false,
            block_cache_size: 64 * 1024 * 1024,
            ..Default::default()
        };
        let rocksdb = RocksDB::open::<MetaMergeOp>(&config).unwrap();
        assert!(!rocksdb.use_direct_reads);

        let value = rocksdb.get("key_000000".as_bytes()).unwrap().unwrap();
        assert_eq!(value[0], 0u8);

        let mut it = rocksdb.new_iterator();
        let mut runner = |_: &[u8], _: &[u8]| crate::Result::Ok(());
        assert_eq!(it.iterate("key_", &mut runner).unwrap(), N);
    }
}
