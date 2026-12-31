// 批读按完整块键排序去重，与引擎逐键取得缓存条目的顺序一致。
use std::collections::BTreeMap;
// 从裸指针临时还原读句柄时抑制析构，保留调用方的强引用。
use std::mem::ManuallyDrop;
// 将路径或游标的判空结果取反，非空输入才作为显式选项传递。
use std::ops::Not;
// 把调用期间借用的目录名复制为配置持有的路径。
use std::path::PathBuf;
// 固定 C++ 提供的可变对象，原地回填请求、错误串和统计。
use std::pin::Pin;
// 读任务以强引用保留磁盘位置，热块缓存只需弱引用识别同一份分配。
use std::sync::{Arc, Weak};

// 引入库根汇集的引擎、元数据与错误类型。
use crate::*;
// 使用外部 cxx 库的容器类型与本地同名桥接模块区分。
pub use ::cxx::{CxxString, CxxVector};

// 把存储端的布局选项归并为引擎各条写路径共用的判断。
impl ffi::UpdateReq {
    // 判断本次分配或改写是否按 64 KiB 分段。
    pub(crate) fn uses_64kib_extents(&self) -> bool {
        // 精确大小模式优先，即使两个开关同时打开也不走固定分段路径。
        self.use_64kib_extents && !self.exact_chunk_size
    }
}

// 为存储目标打开引擎，成功交出所有权，失败同时返回错误类别和文本。
fn create(
    path: &str,
    option: &ffi::EngineOption,
    out_error_kind: &mut u8,
    error: Pin<&mut CxxString>,
) -> *mut Engine {
    // 先重置类别，调用方只在打开失败时解释这个输出。
    *out_error_kind = ErrorKind::Other as u8;
    // 按 RocksDB 的 C++ 编号校验统计等级，避免把无效值传入打开流程。
    let stats_level = match StatsLevel::try_from(option.stats_level) {
        // 合法编号转换成引擎配置接受的枚举。
        Ok(level) => level,
        // 等级无效时还未打开数据库或创建数据目录。
        Err(e) => {
            // 保留可供存储端分类的错误种类和具体诊断。
            *out_error_kind = e.kind() as u8;
            error.push_str(&e.to_string());
            // 空指针阻止调用方将失败结果接管为引擎对象。
            return std::ptr::null_mut();
        }
    };
    // 将桥接选项转成引擎独立持有的配置。
    let config = EngineConfig {
        // 数据文件以这个根目录定位，元数据库也可使用它的子目录。
        path: PathBuf::from(path),
        // 创建与重开对独立元数据目录的存在性要求相反。
        create: option.create,
        // 块键开头的命名空间字节数用于切分写入表和索引键。
        prefix_len: option.prefix_len as usize,
        // 启用 WAL 直接写时，暂存非删除的磁盘块会在同一写批中加入脏标记。
        use_direct_io_for_wal: option.use_direct_io_for_wal,
        // 这里控制元数据库读取，块数据读写另选文件描述符。
        use_direct_reads: option.use_direct_reads,
        // 将后台任务并发限制交给 RocksDB。
        max_background_jobs: option.max_background_jobs,
        // 块缓存容量按字节传递。
        block_cache_size: option.block_cache_size,
        // 元数据缓存上限按条目数传递，零值由打开流程换成默认值。
        meta_cache_max_size: option.meta_cache_max_size as usize,
        // 空路径保留默认的根目录下 meta 布局。
        meta_rocksdb_path: option
            .meta_rocksdb_path
            .is_empty()
            .not()
            // 仅为非空的独立数据库路径分配自有副本。
            .then(|| PathBuf::from(&option.meta_rocksdb_path)),
        // 使用已通过编号校验的统计等级。
        stats_level,
    };
    // 重开时把待写记录恢复为中止项并保留其位置，脏块检查由 StorageTargets 接管引擎后另行发起。
    match Engine::open(&config) {
        // C++ 的 StorageTargets 用 rust::Box 接管这块堆内存。
        Ok(engine) => Box::into_raw(Box::new(engine)),
        // 打开失败时由 Rust 回收已构造的局部对象。
        Err(e) => {
            // 将具体错误类别交给加载流程，避免上层解析文本分类。
            *out_error_kind = e.kind() as u8;
            error.push_str(&e.to_string());
            // 失败时没有可供调用方释放的引擎句柄。
            std::ptr::null_mut()
        }
    }
}

// 按值接收唯一所有权，函数退出触发引擎析构并等待后台工作结束。
fn release(_engine: Box<Engine>) {}

// 汇合多个命名空间的已提交记录，相同相对键按来源顺序保留。
fn merge_query_raw_chunks(
    sources: &[ffi::MergeQuerySource<'_>],
    begin: &[u8],
    end: &[u8],
    max_count: u64,
    mut error: Pin<&mut CxxString>,
) -> Box<RawChunks> {
    // 先清除旧诊断，让本轮空结果也能明确表示成功。
    error.as_mut().clear();
    // 收集借用的引擎和前缀，查询期间由调用方保持两者有效。
    let sources: Vec<_> = sources
        .iter()
        // 按输入顺序保留来源，重复来源也参与归并。
        .map(|source| (source.engine, source.prefix))
        .collect();
    // 边界使用不含前缀的有序键，数量上限作用于归并后的整体。
    match Engine::merge_query_chunks(&sources, begin, end, max_count) {
        // 结果持有带前缀的完整键和元数据，脱离输入切片仍可读取。
        Ok(vec) => Box::new(RawChunks { vec }),
        // 任一来源校验或查询失败都不向调用方交付部分结果。
        Err(e) => {
            error.push_str(&e.to_string());
            // 空容器兼作错误占位，须先检查错误串。
            Box::default()
        }
    }
}

// 持有异步日志线程的守卫，释放守卫时才触发其收尾。
#[allow(dead_code)]
struct LogGuard(tracing_appender::non_blocking::WorkerGuard);

// 为引擎安装进程级日志订阅器并交出后台写入守卫。
fn init_log(path: &str, error: Pin<&mut CxxString>) -> *mut LogGuard {
    // 先打开滚动文件，失败时不安装全局订阅器。
    match rolling_file::BasicRollingFileAppender::new(
        path,
        // 单个文件的滚动阈值为 500 MiB。
        rolling_file::RollingConditionBasic::new().max_size(Size::mebibyte(500).into()),
        // 将滚动文件的保留参数设为二十。
        20,
    ) {
        // 文件可用后再建立异步写入通道。
        Ok(file_appender) => {
            // 写入端交给订阅器，守卫另行保存以免函数返回就关闭线程。
            let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
            // 初始化全局订阅器，调用方需避免重复安装。
            tracing_subscriber::fmt()
                // 文件记录包含信息、警告和错误级别。
                .with_max_level(tracing::Level::INFO)
                // 日志事件先交给异步写入端。
                .with_writer(non_blocking)
                // 文件中省去终端颜色控制序列。
                .with_ansi(false)
                .init();
            // 返回持有守卫的堆指针，调用结束后后台线程仍可工作。
            Box::into_raw(Box::new(LogGuard(guard)))
        }
        // 文件初始化失败时通过错误串说明原因，空指针表示没有守卫。
        Err(e) => {
            error.push_str(&e.to_string());
            std::ptr::null_mut()
        }
    }
}

// 热块缓存只保留这次分配的身份，让旧块的磁盘槽位仍能回收。
/// The allocation identity of one read handle, held without pinning its disk extents.
pub struct WeakChunk(Weak<Chunk>);

// 弱句柄只提供身份比较和失效检查，不提供块内容。
impl WeakChunk {
    // 同一块键更新后可能对应新对象，缓存命中还须核对当前读对象。
    /// Compare with a chunk held alive by the current read.
    pub fn matches(&self, current: &Chunk) -> bool {
        // The weak reference keeps the Arc allocation address reserved even after
        // its Chunk has been dropped. Comparing addresses never dereferences it.
        // 弱引用保留分配地址，比较时无需解引用可能已经销毁的旧块。
        std::ptr::eq(self.0.as_ptr(), current)
    }

    // 判断创建该弱句柄时的读对象是否已失去全部强引用。
    /// True once the last strong owner of this particular Chunk has gone away.
    pub fn expired(&self) -> bool {
        // 强计数为零后该对象无法再被升级为强引用。
        self.0.strong_count() == 0
    }
}

// 读句柄通过借用暴露固定字段和变长数据，调用方须保持块存活。
impl Chunk {
    // 将块元数据开头的定长字段视为 C++ 共享结构。
    fn raw_meta(&self) -> &ffi::RawMeta {
        // 此转换依赖两侧前缀字段顺序和布局一致，末尾断言只核对对齐。
        unsafe { std::mem::transmute(self.meta()) }
    }

    // 借出当前版本的标签字节，供读响应复制。
    fn raw_etag(&self) -> &[u8] {
        &self.meta().etag
    }

    // 只有允许读待写版本且实际读到候选块时，批读响应才把提交版本填为所读版本减一。
    fn uncommitted(&self) -> bool {
        self.meta().uncommitted
    }

    // 把可选内联内容转换成 C++ 可借用的字节切片。
    fn raw_inline_data(&self) -> &[u8] {
        // 有内联数据时直接引用元数据中的缓冲区。
        if let Some(data) = &self.meta().inline_data {
            data
        // 缺失与零长度内容都表现为空切片，布局还要看位置字段。
        } else {
            &[]
        }
    }

    // 按逻辑顺序借出每个 64 KiB 分片的 CRC32C。
    fn raw_fragment_checksums(&self) -> &[u32] {
        &self.meta().fragment_checksums
    }

    // 将主访问秒数放在高半部，次访问秒数放在低半部。
    /// Return the raw u64 representation of the chunk's access_timestamp.
    fn raw_access_timestamp(&self) -> u64 {
        self.meta().access_timestamp.as_u64()
    }

    // 返回主访问更新累计值，单独更新次时间不会增加计数。
    /// Return the access_count of the chunk.
    fn raw_access_count(&self) -> u32 {
        self.meta().access_count
    }
}

// 写句柄直接持有候选块，以下读取均观察这个版本。
impl WritingChunk {
    // 供提交任务在交出句柄前读取候选版本号、长度和时间。
    fn raw_meta(&self) -> &ffi::RawMeta {
        self.chunk.raw_meta()
    }

    // 复制响应标签前从新块借用字节，区别于请求里保留的旧标签。
    fn raw_etag(&self) -> &[u8] {
        self.chunk.raw_etag()
    }

    // 查看候选块的提交位，持久化待写记录本身不会清除此位。
    fn uncommitted(&self) -> bool {
        self.chunk.uncommitted()
    }

    // 直接借用候选块的内联字节，转交写句柄前须结束借用。
    fn raw_inline_data(&self) -> &[u8] {
        self.chunk.raw_inline_data()
    }

    // 从候选布局取得分片校验值，避免混用旧版本的校验信息。
    fn raw_fragment_checksums(&self) -> &[u32] {
        self.chunk.raw_fragment_checksums()
    }

    // 返回更新合并后的两路访问时间编码。
    fn raw_access_timestamp(&self) -> u64 {
        self.chunk.raw_access_timestamp()
    }

    // 给更新响应提供候选元数据中的主访问计数。
    fn raw_access_count(&self) -> u32 {
        self.chunk.raw_access_count()
    }

    // 允许 ChunkHolder 借看内部块，不能把该地址交给强引用释放接口。
    fn raw_chunk(&self) -> *const Chunk {
        // 地址来自写对象的内嵌成员，写句柄移交后原借用必须结束。
        &self.chunk
    }

    // 提交前用本次提交上下文的链版本修正候选元数据。
    fn set_chain_ver(&mut self, chain_ver: u32) {
        // 此处仅修改内存，后续提交负责写入元数据存储。
        self.chunk.set_chain_ver(chain_ver);
    }
}

// 将引擎操作转换为 C++ 可接收的值、借用或显式拥有的句柄。
impl Engine {
    // 汇总各规格分配器的容量和位置引用计数。
    fn raw_used_size(&self) -> ffi::RawUsedSize {
        // 按值转换要求两侧字段顺序、大小和对齐保持一致。
        unsafe { std::mem::transmute(self.used_size()) }
    }

    // 将当前内存元数据缓存条目数扩展为接口的无符号计数。
    fn raw_meta_cache_len(&self) -> u64 {
        self.meta_cache_len() as u64
    }

    // 取出点查次数和总微秒数的增量，迭代扫描不计入点查。
    fn take_raw_rocksdb_db_get_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.take_rocksdb_db_get_count_micros()
    }

    // 采集迭代器按键定位的增量，顺序前进不会增加该计数。
    fn take_raw_rocksdb_db_seek_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.take_rocksdb_db_seek_count_micros()
    }

    // 取得本采样区间各类 RocksDB 块缓存命中的总次数。
    fn take_raw_rocksdb_block_cache_hit_count(&self) -> u64 {
        self.take_rocksdb_block_cache_hit_count()
    }

    // 缓存未命中仍可能由系统页缓存满足，不能直接当作磁盘读次数。
    fn take_raw_rocksdb_block_cache_miss_count(&self) -> u64 {
        self.take_rocksdb_block_cache_miss_count()
    }

    // 汇总数据库所有写入者自上次采样以来写入的字节。
    fn take_raw_rocksdb_db_write_bytes(&self) -> u64 {
        self.take_rocksdb_db_write_bytes()
    }

    // 写操作耗时包含日志同步，不能再把同步耗时叠加到总时长。
    fn take_raw_rocksdb_db_write_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.take_rocksdb_db_write_count_micros()
    }

    // 以实际日志同步为计数单位，多个写入者可能共享一次同步。
    fn take_raw_rocksdb_wal_sync_count_micros(&self) -> RocksDBHistogramCountMicros {
        self.take_rocksdb_wal_sync_count_micros()
    }

    // 读取当前等待刷盘的不可变内存表数量，不推进增量采样基线。
    fn raw_rocksdb_immutable_memtable_count(&self) -> u64 {
        self.rocksdb_immutable_memtable_count()
    }

    // 单独推进刷盘字节基线，保留压实写入的独立采样区间。
    fn take_raw_rocksdb_flush_write_bytes(&self) -> u64 {
        self.take_rocksdb_flush_write_bytes()
    }

    // 返回当前第零层文件数，用于观察压实积压。
    fn raw_rocksdb_level0_file_count(&self) -> u64 {
        self.rocksdb_level0_file_count()
    }

    // 取得压实写出字节的增量，后台分批发布进度可能造成短期波动。
    fn take_raw_rocksdb_compaction_write_bytes(&self) -> u64 {
        self.take_rocksdb_compaction_write_bytes()
    }

    // 返回本区间 RocksDB 写入停顿的累计微秒数。
    fn take_raw_rocksdb_stall_micros(&self) -> u64 {
        self.take_rocksdb_stall_micros()
    }

    // 在已打开的数据库上动态调整统计详细程度。
    fn set_rocksdb_stats_level_cxx(
        &self,
        rocksdb_stats_level: u8,
        error: Pin<&mut CxxString>,
    ) -> bool {
        // 沿用创建引擎时的编号校验，拒绝绑定无法表达的等级。
        match StatsLevel::try_from(rocksdb_stats_level) {
            // 通过校验后才改变当前数据库的统计设置。
            Ok(level) => {
                self.set_rocksdb_stats_level(level);
                // 清掉调用方复用的旧错误串并报告成功。
                error.clear();
                true
            }
            // 失败时保留原统计等级，返回诊断和否定结果。
            Err(e) => {
                error.push_str(&e.to_string());
                false
            }
        }
    }

    // 单键查询用指针和错误串共同区分命中、缺失与读取失败。
    fn get_raw_chunk(&self, chunk_id: &[u8], error: Pin<&mut CxxString>) -> *const Chunk {
        // 在该键缓存条目保护下查找，缓存未命中再读取元数据存储。
        match self.get(chunk_id) {
            // 正常缺失也返回空指针，清空错误串使其区别于故障。
            Ok(None) => {
                error.clear();
                std::ptr::null()
            }
            // 命中时移交一个独立强引用。
            Ok(Some(c)) => {
                error.clear();
                // 调用方用完后须恰好释放一次，裸指针本身不会自动减计数。
                Arc::into_raw(c)
            }
            // 读取故障附带诊断，不能按不存在的块处理。
            Err(e) => {
                error.push_str(&e.to_string());
                std::ptr::null()
            }
        }
    }

    // 批读须使用同一命名空间，允许读待写版本时引擎只查排序后首键所属的写入表。
    fn get_raw_chunks(
        &self,
        reqs: &mut [GetReq],
        allow_uncommitted: bool,
        error: Pin<&mut CxxString>,
    ) -> bool {
        // 以完整键排序去重，让批读与批提交按相同顺序获取缓存条目锁。
        let mut chunk_map = reqs
            .iter()
            // 每个输入先产生读取选项和待回填的位置。
            .map(|r| {
                // 两个开关只更新命中的已提交块，刷新主时间还会饱和递增访问次数。
                let opt = GetOption {
                    // 主时间对应读访问。
                    update_primary_ts: r.update_primary_ts,
                    // 次时间对应检查访问。
                    update_secondary_ts: r.update_secondary_ts,
                };
                // 每个键只保留一组选项，重复请求的时间标志不会按位合并。
                (r.chunk_id, (opt, None))
            })
            .collect::<BTreeMap<_, (GetOption, Option<ChunkArc>)>>();
        // 允许读待写版本时，同键候选会覆盖已提交查询结果，包括仍留在表中的中止项。
        let waited = match self.batch_get(&mut chunk_map, allow_uncommitted) {
            // 队满或通道断开都会触发阻塞发送并使 waited 为真，发送或后台写库失败只记日志。
            Ok(waited) => waited,
            // 整批查找失败时尚未向任何请求移交新指针。
            Err(e) => {
                error.push_str(&e.to_string());
                // 失败和正常无等待都返回假，存储端先检查错误串再消费各项。
                return false;
            }
        };

        // 按原顺序回填，重复键的每个读任务也要单独持有引用。
        for req in reqs {
            // 从去重后的结果查回当前请求对应的版本。
            match chunk_map.get(req.chunk_id) {
                // 每次克隆增加一份强引用，使各任务可独立结束和释放。
                Some((_, Some(c))) => req.chunk_ptr = Arc::into_raw(c.clone()),
                // 缺失项只给本任务返回空指针，其他命中项仍可读取。
                _ => req.chunk_ptr = std::ptr::null_mut(),
            }
        }
        // aioPrepareBatchRead 用返回值统计等待，按错误串和各项指针判断查找结果。
        error.clear();
        waited
    }

    // 只观察读句柄所在分配的强计数，不能据此推断物理位置是否独占。
    /// Snapshot the strong-reference count of the Rust `Arc<Chunk>`, or zero
    /// for null. This does not change the count, read metadata, or lock the
    /// allocator. Other threads may change the count immediately after it is read.
    /// Counts this Arc's owners, including the caller, not all references to
    /// the chunk ID or physical position.
    ///
    /// # Safety
    /// A non-null pointer must come from `Arc::into_raw`, as used by
    /// `get_raw_chunk` and `get_raw_chunks`. The caller must retain its owning
    /// strong reference for the whole call. In particular, do not pass the
    /// borrowed pointer returned by `WritingChunk::raw_chunk`.
    pub unsafe fn raw_chunk_strong_count(&self, chunk: *const Chunk) -> usize {
        // 空指针没有对应的强引用，直接按零计。
        if chunk.is_null() {
            return 0;
        }
        // Borrow the caller's raw Arc without adding or releasing a reference.
        // 临时还原 Arc 并禁止自动析构，避免消耗 C++ 持有的那一份。
        let chunk = ManuallyDrop::new(unsafe { Arc::from_raw(chunk) });
        // 返回瞬时计数，其他线程随后仍可克隆或释放句柄。
        Arc::strong_count(&chunk)
    }

    // 为缓存建立弱身份，调用期间原始读引用必须有效。
    /// Create a weak identity handle. A null pointer yields an expired handle.
    ///
    /// # Safety
    /// A non-null pointer must be an owned raw Arc from `get_raw_chunk` or
    /// `get_raw_chunks`, held alive by the caller throughout this call.
    /// `WritingChunk::raw_chunk` returns a borrowed pointer and is ineligible.
    pub unsafe fn downgrade_raw_chunk(&self, chunk: *const Chunk) -> Box<WeakChunk> {
        // 没有读对象时仍返回可调用的盒装句柄，其状态始终为已失效。
        if chunk.is_null() {
            return Box::new(WeakChunk(Weak::new()));
        }
        // Leave ownership of the raw strong reference with the caller.
        // 只借用原强引用，退出时不替调用方释放它。
        let chunk = ManuallyDrop::new(unsafe { Arc::from_raw(chunk) });
        // 新建的弱引用保留身份而不阻止块对象析构。
        Box::new(WeakChunk(Arc::downgrade(&chunk)))
    }

    // 配对回收单查或批查交出的一个强引用。
    unsafe fn release_raw_chunk(&self, chunk: *const Chunk) {
        // 未命中时没有需要归还的引用。
        if !chunk.is_null() {
            // 恢复 Arc 后立即析构，最后一个强引用消失时才销毁这份块对象。
            Arc::from_raw(chunk);
        }
    }

    // 回收尚未被提交或丢弃接口接管的写句柄。
    unsafe fn release_writing_chunk(&self, chunk: *mut WritingChunk) {
        // 空指针表示没有待销毁的写对象。
        if !chunk.is_null() {
            // 析构只把已有的同键表项标为中止，未登记的候选不会因此进入写入表。
            let _ = Box::from_raw(chunk);
        }
    }

    // 将数据更新结果交给 C++ 继续持久化或提交，失败则回填存储状态码。
    fn update_raw_chunk(
        &self,
        chunk_id: &[u8],
        mut req: Pin<&mut ffi::UpdateReq>,
        error: Pin<&mut CxxString>,
    ) -> *mut WritingChunk {
        // 引擎查旧版本、校验条件并准备新数据，成功时新元数据仍处于未提交状态。
        match self.update_chunk(chunk_id, &mut req) {
            // 由 ChunkHolder 接管独占写句柄，后续只能移交或释放一次。
            Ok(chunk) => Box::into_raw(Box::new(chunk)),
            // 失败时保留引擎已写入请求的旧版本信息和错误来源。
            Err(e) => {
                error.push_str(&e.to_string());
                // 数字与 C++ 存储错误码对应，调用方还会按来源细分读写失败。
                req.out_error_code = match e {
                    // 更新阶段的旧数据读取故障由上层根据来源改报块读取失败。
                    Error::IoError(_) => 4011,                      // ChunkWriteFailed
                    // 数据库故障映射为元数据写入错误。
                    Error::RocksDBError(_) => 4003,                 // ChunkMetadataSetError
                    // 无法取得有效块元数据时按元数据读取失败上报。
                    Error::MetaError(_) => 4002,                    // ChunkMetadataGetError
                    // 非法偏移、长度或操作组合由调用方修正参数。
                    Error::InvalidArg(_) => 3,                      // InvalidArg
                    // 操作被中断时保留独立状态，供上层识别。
                    Error::Interrupted(_) => 999,                   // Interrupted
                    // 元数据解码失败与元数据读取失败共用返回码。
                    Error::SerializationError(_) => 4002,           // ChunkMetadataGetError
                    // 校验失败还可从请求取出输入数据或旧数据的预期值和实测值。
                    Error::ChecksumMismatch(_) => 4080,             // ChecksumMismatch
                    // 任一访问时间分量超过允许上界都会拒绝条件更新。
                    Error::ChunkAccessTimestampMismatch(_) => 4093, // ChunkAccessTimestampMismatch
                    // 请求链版本落后于旧块记录时阻止覆盖。
                    Error::ChainVersionMismatch(_) => 4081,         // ChainVersionMismatch
                    // 标签不符时上层结合旧块是否存在决定是否转报未找到。
                    Error::ChunkETagMismatch(_) => 4083,            // ChunkETagMismatch
                    // 仅允许新建的普通写遇到现存块时拒绝替换。
                    Error::ChunkAlreadyExists => 4084,              // ChunkAlreadyExists
                    // 指定版本已提交或更旧，上层可识别重复更新。
                    Error::ChunkCommittedUpdate(_) => 4008,         // ChunkCommittedUpdate
                    // 指定版本跳过了应有的下一版，不能直接接续。
                    Error::ChunkMissingUpdate(_) => 4007,           // ChunkMissingUpdate
                    // 空间不足单独上报，区别于数据写入故障。
                    Error::NoSpace => 7021,                         // NoSpace
                };
                // 未交出任何写句柄，调用方须读取错误串和请求输出。
                std::ptr::null_mut()
            }
        }
    }

    // 批量记录待提交写入，原写句柄的所有权留在调用方。
    fn persist_raw_chunks(
        &self,
        chunks: &[*const WritingChunk],
        sync: bool,
        metrics: Pin<&mut RocksDBMetrics>,
        error: Pin<&mut CxxString>,
    ) {
        // 引擎先写待提交记录，成功后再把候选块副本登记到写入表。
        match self.persist_chunks(
            // 将指针切片借作共享引用，所有元素都须非空且在调用期间保持有效。
            unsafe { std::mem::transmute::<&[*const WritingChunk], &[&WritingChunk]>(chunks) },
            // 同步选项传给元数据库写批次，数据文件同步另有入口。
            sync,
            // 将批次规模和各阶段耗时写回调用方的统计对象。
            metrics.get_mut(),
        ) {
            // 成功分支不清空旧诊断，调用方应传入空错误串。
            Ok(_) => (),
            // 登记阶段也可能失败，收到错误不能推定数据库从未写入。
            Err(e) => error.push_str(&e.to_string()),
        }
    }

    // 单块提交接管候选对象，调用后原指针失效。
    unsafe fn commit_raw_chunk(
        &self,
        new_chunk: *mut WritingChunk,
        sync: bool,
        error: Pin<&mut CxxString>,
    ) {
        // 从唯一的非空写指针恢复所有权，后续失败也由 Rust 析构。
        let new_chunk = Box::from_raw(new_chunk);
        // 在缓存条目锁内完成元数据变更并发布位置，再更新或移除缓存项。
        match self.commit_chunk(*new_chunk, sync) {
            // 释放提交返回的临时强引用，接口只向调用方报告错误。
            Ok(_) => (),
            // 失败后不能拿原裸指针再次提交。
            Err(e) => error.push_str(&e.to_string()),
        }
    }

    // 在调用方独占这些块键时撤销已成功持久化的活动写入。
    unsafe fn discard_raw_chunks(&self, chunks: &[*mut WritingChunk], error: Pin<&mut CxxString>) {
        // 逐个接管互不重复的写对象，校验开始前整批所有权已转移。
        let chunks = chunks.iter().map(|c| *Box::from_raw(*c)).collect();
        // 逐项核对引擎、活动状态、删除意图和元数据，全部匹配才同步删除待写日志。
        if let Err(e) = self.discard_chunks(chunks) {
            // 校验或写库失败也会析构整批句柄，仍在表中的同键项会被标为中止。
            error.push_str(&e.to_string());
        }
    }

    // 一次提交多份候选元数据，所有输入写句柄均被消费。
    unsafe fn commit_raw_chunks(
        &self,
        reqs: &[*mut WritingChunk],
        sync: bool,
        metrics: Pin<&mut RocksDBMetrics>,
        error: Pin<&mut CxxString>,
    ) {
        // 每个指针须唯一有效，底层按块键查重发生在恢复所有权之后。
        let chunks = reqs.iter().map(|c| *Box::from_raw(*c)).collect::<Vec<_>>();
        // 按键排序锁定缓存条目，写批成功后才发布位置和缓存变更。
        match self.commit_chunks(chunks, sync, metrics.get_mut()) {
            Ok(_) => (),
            // 即使批次被拒绝也不能重复释放或复用这些指针。
            Err(e) => error.push_str(&e.to_string()),
        }
    }

    // 支持同一批作业中部分仅持久化、部分正式提交。
    unsafe fn persist_and_commit_raw_chunks(
        &self,
        persist_chunks: &[*const WritingChunk],
        commit_reqs: &[*mut WritingChunk],
        sync: bool,
        metrics: Pin<&mut RocksDBMetrics>,
        error: Pin<&mut CxxString>,
    ) {
        // 先收回提交组的全部所有权，持久化组仍由 C++ 管理。
        let commit_chunks = commit_reqs
            .iter()
            // 各指针必须来自不同的独占写句柄，不能与借用组共用对象。
            .map(|c| *Box::from_raw(*c))
            .collect::<Vec<_>>();
        // 仅提交组在写库前按键查重，暂存组在写批成功且提交组发布后才逐项登记。
        match self.persist_and_commit_chunks(
            // 仅对持久化组临时构造共享引用，调用期间不能释放或修改这些对象。
            unsafe {
                std::mem::transmute::<&[*const WritingChunk], &[&WritingChunk]>(persist_chunks)
            },
            // 提交组按值传入，任何错误路径都会消耗这些句柄。
            commit_chunks,
            // 两组共用这次元数据写入的同步策略。
            sync,
            // 整批写入共用一份统计，准备与收尾耗时按组区分。
            metrics.get_mut(),
        ) {
            Ok(_) => (),
            // 若同键已有活动写入导致登记失败，C++ 给整批作业返回元数据写错误，先前的发布和登记不会回滚。
            Err(e) => error.push_str(&e.to_string()),
        }
    }

    // 按完整块键查询左闭右开区间内的已提交记录，不用写入表中的候选覆盖结果。
    fn query_raw_chunks(
        &self,
        begin: &[u8],
        end: &[u8],
        max_count: u64,
        error: Pin<&mut CxxString>,
    ) -> Box<RawChunks> {
        // 下层校验命名空间和编码区间，查询后补齐旧记录的默认标签。
        match self.query_chunks(begin, end, max_count) {
            // 将键和元数据整体移入结果，借用字段的寿命由结果控制。
            Ok(vec) => Box::new(RawChunks { vec }),
            // 非法范围或读取故障通过诊断区别于正常空区间。
            Err(e) => {
                error.push_str(&e.to_string());
                Default::default()
            }
        }
    }

    // 取出指定前缀下的块记录，不要求调用方构造结束键。
    fn query_all_raw_chunks(&self, prefix: &[u8], error: Pin<&mut CxxString>) -> Box<RawChunks> {
        // 在写入表保护下复制候选项并创建迭代器，同键以候选项覆盖已提交记录。
        match self.query_all_chunks(prefix) {
            // 仅有候选的键按哈希表遍历顺序追加，不能把全量结果的末项当成有序分页游标。
            Ok(vec) => Box::new(RawChunks { vec }),
            // 失败时返回空集合占位，错误串保留具体原因。
            Err(e) => {
                error.push_str(&e.to_string());
                Default::default()
            }
        }
    }

    // 分页读取单个命名空间的精简元数据，并区分参数错误与存储故障。
    fn query_raw_chunk_metadata_page(
        &self,
        prefix: &[u8],
        begin: &[u8],
        max_count: u32,
        invalid_arg: &mut bool,
        mut error: Pin<&mut CxxString>,
    ) -> Box<RawChunks> {
        // 允许复用输出对象，每页先清空上一次的错误。
        error.as_mut().clear();
        // 默认不归类为参数问题，成功和存储错误均保持此值。
        *invalid_arg = false;
        // 非空起点包含前缀且参与本页，下一页应从首个未消费的键继续。
        match self.query_chunk_metadata_page(prefix, begin, max_count) {
            // 保留各段容量与待提交状态，精简页省略内联内容和分片校验值。
            Ok(vec) => Box::new(RawChunks { vec }),
            // 失败时同时提供可分支的分类和可诊断的文本。
            Err(e) => {
                // 仅无效参数置位，包含游标不合法或实际结果超限的情形。
                *invalid_arg = matches!(e, Error::InvalidArg(_));
                error.push_str(&e.to_string());
                // 空页本身不能区分正常扫完和本次失败。
                Default::default()
            }
        }
    }

    // 为副本同步取得一段连续覆盖范围和其中的版本摘要。
    fn query_raw_sync_chunk_page(
        &self,
        prefix: &[u8],
        begin: &ffi::RawSyncChunkBoundary,
        upper_bound: &ffi::RawSyncChunkBoundary,
        max_committed: u64,
        mut error: Pin<&mut CxxString>,
    ) -> Box<RawSyncChunkPage> {
        // 清掉旧诊断后再校验边界，避免把上一页失败带到本页。
        error.as_mut().clear();
        // 用同一条错误返回路径处理边界转换和存储扫描。
        let result = (|| {
            // 起点转换失败时不再访问上界或数据库。
            let begin = SyncChunkBoundary::try_from(begin)?;
            // 同样检查上界的类型及哨兵载荷。
            let upper_bound = SyncChunkBoundary::try_from(upper_bound)?;
            // 非空区间先在写入表分片锁内复制候选并定位已提交迭代器，解锁后才扫描和合并。
            self.query_sync_chunk_page(prefix, &begin, &upper_bound, max_committed)
        })();
        // 同时检查转换结果和底层查询结果。
        match result {
            // 已提交扫描决定排他终点，合并终点前仅有候选的键后，页长可能超过已提交限额。
            Ok(page) => Box::new(RawSyncChunkPage(page)),
            // 出错时保留诊断并构造不可当作已完成的占位页。
            Err(e) => {
                error.push_str(&e.to_string());
                // An error must never resemble a successful terminal page.
                Box::new(RawSyncChunkPage(SyncChunkPage {
                    // 不交付失败扫描中的部分条目。
                    entries: Vec::new(),
                    // 重置覆盖终点，调用方不得用它推进已有游标。
                    covered_end: SyncChunkBoundary::Start,
                    // 明确标记尚未到达上界，避免空页提前结束同步。
                    reached_upper_bound: false,
                }))
            }
        }
    }

    // 从更新时间索引分批扫描，允许在同一微秒内按块键续查。
    fn query_raw_chunks_by_timestamp(
        &self,
        prefix: &[u8],
        begin: u64,
        end: u64,
        last_chunk_id: &[u8],
        max_count: u64,
        error: Pin<&mut CxxString>,
    ) -> Box<RawChunks> {
        // 以起始时间定位索引，遇到结束时间或其他前缀即停止。
        match self.query_chunks_by_timestamp(
            prefix,
            begin,
            end,
            // 空键从起始时间首项开始，非空完整键去前缀后追加零字节以跳过上次末项。
            last_chunk_id.is_empty().not().then_some(last_chunk_id),
            max_count,
        ) {
            // 访问时间和次数取自时间索引中的副本，不合并批读另写的访问统计。
            Ok(vec) => Box::new(RawChunks { vec }),
            // 迭代或反序列化失败时不交出残缺的一页。
            Err(e) => {
                error.push_str(&e.to_string());
                Default::default()
            }
        }
    }

    // 在一次调用中查询多个范围，每个范围保留独立结果。
    fn batch_query_raw_chunks(
        &self,
        ranges: &[ffi::BatchQueryRange],
        error: Pin<&mut CxxString>,
    ) -> Box<RawBatchChunks> {
        // 按原顺序借用边界和各自限额，避免跨范围共用一个计数。
        let rust_ranges = ranges.iter().map(|r| (r.begin, r.end, r.max_count));
        // 各范围共用同一迭代器视图，结束键恰为起始键追加一个零字节才表示精确点查。
        match self.batch_query_chunks(rust_ranges) {
            // 直接移交嵌套向量，空范围也保留下标。
            Ok(results) => Box::new(RawBatchChunks { chunks: results }),
            // 任一范围出错时整批失败，不能继续按原范围数索引空结果。
            Err(e) => {
                error.push_str(&e.to_string());
                Box::default()
            }
        }
    }

    // 分批删除匹配前缀的记录，返回已完成操作的计数。
    fn raw_batch_remove(&self, prefix: &[u8], max_count: u64, error: Pin<&mut CxxString>) -> u64 {
        // 非零限额下先拒绝匹配的活动写入，再按每批至多 4096 个键清理已提交块，余量用于仅有中止记录的键。
        match self.batch_remove(prefix, max_count) {
            // 达到数量上限或匹配项耗尽时返回实际删除数。
            Ok(cnt) => cnt,
            // 后续批次失败不撤销已完成批次，错误时的零值不能说明未发生删除。
            Err(e) => {
                error.push_str(&e.to_string());
                0
            }
        }
    }

    // 按已提交布局统计该命名空间的槽位字节数，包含末段余量，内联数据不占槽位。
    fn query_raw_used_size(&self, prefix: &[u8], error: Pin<&mut CxxString>) -> u64 {
        // 元数据层检查前缀长度并按小端格式读取用量键。
        match self.meta_store.query_used_size(prefix) {
            // 用量键不存在时也会成功返回零。
            Ok(size) => size,
            // 键值格式异常或读取失败时必须先处理错误串。
            Err(e) => {
                error.push_str(&e.to_string());
                0
            }
        }
    }

    // 只查看写入表中的候选记录，不改变其恢复状态。
    fn query_uncommitted_raw_chunks(
        &self,
        prefix: &[u8],
        error: Pin<&mut CxxString>,
    ) -> Box<RawChunks> {
        // 在前缀所在分片的锁内复制全部候选，包括已中止的写入和待删除项。
        match self.query_uncommitted_chunks(prefix) {
            // 返回独立副本，调用方遍历期间不再持有写入表锁。
            Ok(chunks) => Box::new(RawChunks { vec: chunks }),
            // 查询错误与当前没有待写项共用空容器，需看诊断。
            Err(e) => {
                error.push_str(&e.to_string());
                Default::default()
            }
        }
    }

    // 将指定前缀的待写项按给定链版本恢复提交。
    fn handle_uncommitted_raw_chunks(
        &self,
        prefix: &[u8],
        chain_ver: u32,
        error: Pin<&mut CxxString>,
    ) -> Box<RawChunks> {
        // 持分片锁改链版本并复制候选，解锁后以 sync=false 批量提交，调用方须隔离同目标的并发更新。
        match self.handle_uncommitted_chunks(prefix, chain_ver) {
            // resetUncommittedChunks 用这些已改链版本的提交前副本记录恢复详情，以错误串判断成败。
            Ok(chunks) => Box::new(RawChunks { vec: chunks }),
            // 提交失败时不返回候选列表，先前对表中链版本的修改已发生。
            Err(e) => {
                error.push_str(&e.to_string());
                Box::default()
            }
        }
    }

    // 仅在启动期独占访问且决定放弃恢复时按完整前缀丢弃待写项。
    fn discard_uncommitted_raw_chunks(&self, prefix: &[u8], mut error: Pin<&mut CxxString>) -> u64 {
        // 先清空旧错误，便于识别本轮确实没有待丢弃记录的情况。
        error.as_mut().clear();
        // 持分片锁排除活动写入并同步删除待写日志，保留已提交记录和脏标记，启动时仍须检查脏块。
        match self.discard_uncommitted_chunks(prefix) {
            // 返回移除的待写项数，共享位置仍可能由已提交块或读者保留。
            Ok(count) => count,
            // 日志删除失败时原持有者继续保留位置，调用方应先读取错误。
            Err(e) => {
                error.push_str(&e.to_string());
                0
            }
        }
    }

    // 将各容量规格和对应占用统计追加到两个平行向量。
    fn raw_count_chunk_sizes(
        &self,
        mut chunk_size_list: Pin<&mut CxxVector<u64>>,
        mut used_size_list: Pin<&mut CxxVector<ffi::RawUsedSize>>,
    ) {
        // 每轮取一个规格的字节数及同一规格的分配器计数。
        for (size, used_size) in self.count_chunk_sizes() {
            // 先追加规格键，调用方按相同下标匹配后一个向量。
            chunk_size_list.as_mut().push(size.0);
            // 按共享布局复制统计值，不会清空调用方已有的元素。
            used_size_list
                .as_mut()
                .push(unsafe { std::mem::transmute::<UsedSize, ffi::RawUsedSize>(used_size) });
        }
    }

    // 在工作线程锁下检查运行状态，已有回填任务时不会再启动一份。
    fn raw_start_backfill_worker(&self) {
        self.start_backfill_worker();
    }

    // 通知回填线程停止并等待退出，重复停止由下层处理。
    fn raw_stop_backfill_worker(&self) {
        self.stop_backfill_worker();
    }

    // 先在句柄锁内判断线程是否运行，再分别采集进度和错误，各字段可能来自不同时间点。
    fn raw_query_backfill_status(&self) -> Box<RawBackfillStatus> {
        Box::new(RawBackfillStatus(self.query_backfill_status()))
    }

    // 同步文件系统并清理旧代脏标记，允许新写入在新一代继续登记。
    fn raw_sync_and_clear_dirty_chunks(
        &self,
        out_error_kind: &mut u8,
        error: Pin<&mut CxxString>,
    ) -> u64 {
        // 重置错误类别，成功与否需结合错误串判断。
        *out_error_kind = ErrorKind::Other as u8;
        // 先切换脏标记代次再执行 syncfs，只清理同步覆盖的旧代。
        match self.sync_and_clear_dirty_chunks() {
            // 返回访问过的不同块键数，这些块仍可能有更新的脏标记。
            Ok(count) => count,
            // syncfs 失败时尚未开始删除，清理中途失败则已写入的整批删除不会回滚。
            Err(e) => {
                // 同时保留机器可读类别和底层诊断供同步工作线程处理。
                *out_error_kind = e.kind() as u8;
                error.push_str(&e.to_string());
                0
            }
        }
    }

    // 启动阶段独占核验已提交和待写版本，全部通过后才同步清理。
    fn raw_check_dirty_chunks_on_load(
        &self,
        force_verify: bool,
        out_error_kind: &mut u8,
        error: Pin<&mut CxxString>,
    ) -> bool {
        // 清除上一次加载故障的分类。
        *out_error_kind = ErrorKind::Other as u8;
        // StorageTargets 传入 false 时，非空磁盘块若与另一版本共享位置或探测到未写入区段，仍会回读校验。
        match self.check_dirty_chunks_on_load(force_verify) {
            // 校验及后续清理均成功才报告通过。
            Ok(()) => true,
            // 任一版本读取或校验失败都会中止本轮加载检查。
            Err(e) => {
                // StorageTargets 按非空错误串中止加载，再按类别区分数据库、I/O 和校验故障。
                *out_error_kind = e.kind() as u8;
                error.push_str(&e.to_string());
                false
            }
        }
    }

    // 统计仍有脏标记的块，查询本身不会触发同步。
    fn raw_count_dirty_chunks(&self, error: Pin<&mut CxxString>) -> u64 {
        // 交给元数据层统计，避免遍历所有块数据文件。
        match self.count_dirty_chunks() {
            // 无脏记录时正常返回零。
            Ok(count) => count,
            // 读取失败同样返回零，错误串决定该样本是否有效。
            Err(e) => {
                error.push_str(&e.to_string());
                0
            }
        }
    }
}

// 单组查询结果由 Rust 管理，默认空值也用于失败占位。
#[derive(Default)]
struct RawChunks {
    // 每项共同持有块键和元数据，所有按下标返回的借用都依赖此向量。
    vec: Vec<(Bytes, ChunkMeta)>,
}

// 批量范围查询按输入分组，保留没有命中的范围。
#[derive(Default)]
struct RawBatchChunks {
    // 外层下标选择范围，内层下标选择该范围中的记录。
    chunks: Vec<Vec<(Bytes, ChunkMeta)>>, // Store results directly without flattening
}

// 同步页同时持有版本摘要和覆盖信息，空页也可能覆盖有效区间。
struct RawSyncChunkPage(SyncChunkPage);

// 将跨语言的标签和载荷还原为引擎内部互斥的边界类型。
impl TryFrom<&ffi::RawSyncChunkBoundary> for SyncChunkBoundary {
    // 边界格式错误沿用引擎错误，便于与扫描失败统一返回。
    type Error = Error;

    // 校验输入标签与块键载荷的组合。
    fn try_from(boundary: &ffi::RawSyncChunkBoundary) -> Result<Self> {
        use ffi::RawSyncChunkBoundaryKind as Kind;
        // 共享枚举可能携带未知编号，必须显式处理未识别值。
        match boundary.kind {
            // 复制相对键，即使键为空也代表具体位置，不能与起止哨兵混用。
            Kind::ChunkId => Ok(Self::ChunkId(boundary.chunk_id.as_slice().into())),
            // 首尾哨兵不能附带键，否则拒绝含义冲突的输入。
            Kind::Start | Kind::End if !boundary.chunk_id.is_empty() => Err(Error::InvalidArg(
                "sync page Start/End boundaries must have an empty chunk_id".into(),
            )),
            // 空载荷的起始哨兵表示从整个命名空间开头扫描。
            Kind::Start => Ok(Self::Start),
            // 空载荷的结束哨兵表示命名空间末尾。
            Kind::End => Ok(Self::End),
            // 将未知编号作为参数错误返回，不能默认解释为扫描结束。
            _ => Err(Error::InvalidArg(format!(
                "unknown sync page boundary kind: {}",
                boundary.kind.repr
            ))),
        }
    }
}

// 将引擎覆盖终点转为 C++ 可独立保存的续查游标。
impl From<&SyncChunkBoundary> for ffi::RawSyncChunkBoundary {
    // 从借用的内部边界构造拥有自身字节的桥接值。
    fn from(boundary: &SyncChunkBoundary) -> Self {
        use ffi::RawSyncChunkBoundaryKind as Kind;
        // 根据边界种类同时确定标签与载荷，保持往返转换一致。
        let (kind, chunk_id) = match boundary {
            // 起始位置无需伪造最小块键。
            SyncChunkBoundary::Start => (Kind::Start, Vec::new()),
            // 复制相对键，使游标可在原页面销毁后继续使用。
            SyncChunkBoundary::ChunkId(chunk_id) => (Kind::ChunkId, chunk_id.to_vec()),
            // 结束位置只由标签表示，载荷必须为空。
            SyncChunkBoundary::End => (Kind::End, Vec::new()),
        };
        // 将配对后的类型和字节一起交给调用方。
        Self { kind, chunk_id }
    }
}

// 同步页只提供重同步需要的摘要和逻辑边界。
impl RawSyncChunkPage {
    // 以合并后的实际条目数约束下标，不能直接拿已提交限额遍历。
    fn len(&self) -> usize {
        self.0.entries.len()
    }

    // 按页内下标借用不含命名空间前缀的块键。
    fn chunk_id(&self, pos: usize) -> &[u8] {
        self.0.entries[pos].0.as_ref()
    }

    // 按值导出同步摘要，调用方保存它无需持有整页。
    fn chunk_meta(&self, pos: usize) -> ffi::RawSyncChunkMeta {
        // 键和摘要使用同一条目，下标必须小于本页长度。
        let meta = &self.0.entries[pos].1;
        // 逐字段复制以免依赖完整块元数据的内存布局。
        ffi::RawSyncChunkMeta {
            // 保留该记录所属的链版本。
            chain_ver: meta.chain_ver,
            // 传出副本间用于对比的块版本。
            chunk_ver: meta.chunk_ver,
            // 同版本数据也可通过整块校验值比对。
            checksum: meta.checksum,
            // 保留待提交状态，避免把候选记录当作已完成版本。
            uncommitted: meta.uncommitted,
        }
    }

    // 返回本页覆盖区间的排他终点，下一页可从这里继续。
    fn covered_end(&self) -> ffi::RawSyncChunkBoundary {
        // 转换会复制键字节，跨页不必保留上一页对象。
        (&self.0.covered_end).into()
    }

    // 使用扫描器给出的到界标志，不能由条目数反推。
    fn reached_upper_bound(&self) -> bool {
        self.0.reached_upper_bound
    }
}

// 单组查询按零起始下标访问，所有引用最多与结果对象同寿命。
impl RawChunks {
    // 给调用方提供所有逐项访问器共用的下标上限。
    fn len(&self) -> usize {
        self.vec.len()
    }

    // 借用记录中的原始键，跨结果生命周期保存时须复制。
    fn chunk_id(&self, pos: usize) -> &[u8] {
        self.vec[pos].0.as_ref()
    }

    // 只借出定长前缀，变长字段另由专用访问器提供。
    fn chunk_meta(&self, pos: usize) -> &ffi::RawMeta {
        // 依赖 ChunkMeta 与 RawMeta 的前缀布局一致，不复制其后的容器。
        unsafe { std::mem::transmute(&self.vec[pos].1) }
    }

    // 按字节累加所有物理段，末段余量也计入容量，内联块即使有内容也返回零。
    fn chunk_capacity(&self, pos: usize) -> u32 {
        self.vec[pos].1.capacity()
    }

    // 取得查询结果保留的版本标签，避免从校验值推断自定义标签。
    fn chunk_etag(&self, pos: usize) -> &[u8] {
        &self.vec[pos].1.etag
    }

    // 标识同键的待写覆盖或待删除记录。
    fn chunk_uncommitted(&self, pos: usize) -> bool {
        self.vec[pos].1.uncommitted
    }

    // 访问结果携带的内联内容，精简元数据页不会携带该内容。
    fn chunk_inline_data(&self, pos: usize) -> &[u8] {
        // 存在内联缓冲区时直接借用，结果释放后不能再访问。
        if let Some(data) = &self.vec[pos].1.inline_data {
            data
        // 无载荷时返回空切片，不能据此推断该块一定在磁盘上。
        } else {
            &[]
        }
    }

    // 借出记录保留的分片校验数组，精简页在此返回空数组。
    fn chunk_fragment_checksums(&self, pos: usize) -> &[u32] {
        &self.vec[pos].1.fragment_checksums
    }

    // 将查询所得的两路秒级访问时间打包为一个整数。
    fn chunk_access_timestamp(&self, pos: usize) -> u64 {
        self.vec[pos].1.access_timestamp.as_u64()
    }

    // 获取该条记录保存的主访问次数，读取结果本身不会增加计数。
    fn chunk_access_count(&self, pos: usize) -> u32 {
        self.vec[pos].1.access_count
    }
}

// 批查保留范围和记录两级索引，调用方须分别检查边界。
impl RawBatchChunks {
    // 取外层向量长度，未命中的范围仍占一个位置。
    fn range_count(&self) -> usize {
        self.chunks.len()
    }

    // 获取指定范围的命中数，作为第二级下标的上限。
    fn range_len(&self, range_idx: usize) -> usize {
        self.chunks[range_idx].len()
    }

    // 计算所有范围合计返回的条目数。
    fn total_chunk_count(&self) -> usize {
        // 逐组累加长度，重叠范围返回的同一块会重复计数。
        self.chunks.iter().map(|range| range.len()).sum()
    }

    // 从指定范围借用完整键，索引与输入范围一一对应。
    fn chunk_id(&self, range_idx: usize, pos: usize) -> &[u8] {
        self.chunks[range_idx][pos].0.as_ref()
    }

    // 将选定记录的定长字段作为只读视图交给 C++。
    fn chunk_meta(&self, range_idx: usize, pos: usize) -> &ffi::RawMeta {
        // 按相同前缀布局解释元数据，引用不能脱离批查结果。
        unsafe { std::mem::transmute(&self.chunks[range_idx][pos].1) }
    }

    // 通过所有物理段计算容量，避免只看首段位置低估占用。
    fn chunk_capacity(&self, range_idx: usize, pos: usize) -> u32 {
        self.chunks[range_idx][pos].1.capacity()
    }

    // 按范围和记录下标借出标签，复制后才可独立保存。
    fn chunk_etag(&self, range_idx: usize, pos: usize) -> &[u8] {
        &self.chunks[range_idx][pos].1.etag
    }

    // 返回该项自身的提交状态，不对整个范围作统一推断。
    fn chunk_uncommitted(&self, range_idx: usize, pos: usize) -> bool {
        self.chunks[range_idx][pos].1.uncommitted
    }

    // 提供当前范围内单块的内联字节视图。
    fn chunk_inline_data(&self, range_idx: usize, pos: usize) -> &[u8] {
        // 有内联数据时直接引用内层向量中的记录。
        if let Some(data) = &self.chunks[range_idx][pos].1.inline_data {
            data
        // 没有内联载荷时提供合法的零长借用。
        } else {
            &[]
        }
    }

    // 借出所选记录按分片排列的校验值。
    fn chunk_fragment_checksums(&self, range_idx: usize, pos: usize) -> &[u32] {
        &self.chunks[range_idx][pos].1.fragment_checksums
    }

    // 保留主次时间在高低半部的编码，供批查结果还原访问时间。
    fn chunk_access_timestamp(&self, range_idx: usize, pos: usize) -> u64 {
        self.chunks[range_idx][pos].1.access_timestamp.as_u64()
    }

    // 从同一范围的同一记录取出主访问计数。
    fn chunk_access_count(&self, range_idx: usize, pos: usize) -> u32 {
        self.chunks[range_idx][pos].1.access_count
    }
}

// 回填状态是一次采样的副本，后续进度需要重新查询。
struct RawBackfillStatus(BackfillStatus);

// 逐项读取快照，不再锁定引擎的后台线程句柄。
impl RawBackfillStatus {
    // 返回采样时工作线程是否仍处于运行状态。
    fn is_running(&self) -> bool {
        self.0.is_running
    }

    // 剩余量由初始总数饱和减去已处理数和跳过数得到。
    fn remaining(&self) -> u64 {
        self.0.remaining
    }

    // 统计已成功补齐分片校验值的块。
    fn processed(&self) -> u64 {
        self.0.processed
    }

    // 内联、已有校验值、已删除或回读后缓存对象改变的块，清掉待办键后都计入跳过数。
    fn skipped(&self) -> u64 {
        self.0.skipped
    }

    // 以可选错误是否存在判断失败，避免依赖消息长度。
    fn has_error(&self) -> bool {
        self.0.error.is_some()
    }

    // 借用快照保存的错误文本，释放快照前需复制要保留的诊断。
    fn error(&self) -> &str {
        // 没有错误时返回空串，是否确有错误由独立标志判断。
        self.0.error.as_deref().unwrap_or("")
    }
}

// 在指定的 C++ 命名空间生成共享值类型及 Rust 对象的调用入口。
// CXX derives Clone by cloning every field, including Copy fields in structs
// that also own strings or vectors. Limit this allowance to generated bridge code.
#[allow(clippy::clone_on_copy)]
#[::cxx::bridge(namespace = "hf3fs::chunk_engine")]
pub mod ffi {
    // 存储端按磁盘构造打开选项，路径根目录通过 create 的独立参数传入。
    #[derive(Default, Clone, PartialEq, Eq, Debug)]
    struct EngineOption {
        // 真值要求新建，假值用于加载已有引擎。
        create: bool,
        // 完整块键中命名空间前缀占用的字节数。
        prefix_len: u64,
        // 控制 RocksDB 日志直写，并影响磁盘块持久化时的脏标记登记。
        use_direct_io_for_wal: bool,
        // 决定元数据库读取是否走直接输入输出。
        use_direct_reads: bool,
        // 数据库打开时将后台任务上限至少设为八。
        max_background_jobs: u32,
        // StorageTargets 将非零总预算按盘均分，每盘至少一字节，零值沿用默认缓存设置。
        /// Size of the RocksDB block cache in bytes. 0 means no custom block cache.
        block_cache_size: u64,
        // 元数据缓存以条目为单位，打开时零值采用默认上限 2^30 条。
        /// Maximum number of entries in the metadata cache (LRU). 0 means use the default.
        meta_cache_max_size: u64,
        // 独立元数据目录留空时沿用数据根目录下的 meta 子目录。
        /// Optional standalone path for the chunk meta RocksDB.
        /// Empty string (default) keeps the legacy layout: `{path}/meta`.
        meta_rocksdb_path: String,
        // 使用 C++ 统计等级编号，零关闭统计，编号一无法由当前绑定映射。
        /// RocksDB `StatsLevel` in C++ enum numbering: 0 `kDisableAll`, 2
        /// `kExceptTimers`, 3 `kExceptDetailedTimers`, 4 `kExceptTimeForMutex`, 5 `kAll`.
        /// 1 (`kExceptHistogramOrTimers`) is rejected because the Rust binding has no
        /// level numbered 1: it numbers its levels one higher from there and passes the
        /// number to C unchanged. A field left unset is 0, which turns statistics off, so
        /// set it explicitly.
        stats_level: u8,
    }

    // 将两次采样间的计时直方图压缩成次数和耗时之和。
    /// A timer histogram's operation count and summed microseconds since the previous sample.
    ///
    /// RocksDB records timer histograms only at `kExceptDetailedTimers` and above, so a DB
    /// opened below that reports an empty histogram.
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    struct RocksDBHistogramCountMicros {
        // 区间内被计时的操作数，关闭对应计时后可能为零。
        count: u64,
        // 区间内累计微秒数，计算平均值前需检查次数是否非零。
        total_us: u64,
    }

    // C++ 为每次更新初始化请求，Rust 原地回填版本、诊断及本次操作统计。
    #[derive(Default, Clone, PartialEq, Eq, Debug)]
    struct UpdateReq {
        // 截断时以偏移字段传递目标长度，数据长度为零。
        is_truncate: bool,
        // 与截断标志合用表示只扩展，目标更小时不缩短旧块。
        is_extend: bool,
        // 标记删除操作，正式提交时移除旧元数据。
        is_remove: bool,
        // 副本同步从零偏移开始并采用传入版本，跳过普通写的标签条件。
        is_syncing: bool,
        // 请求整块内联替换，要求非空、从头写入且不能截断。
        inline_chunk: bool,
        // 普通更新发现旧块时直接拒绝，供仅允许创建的写入使用。
        fail_if_exists: bool,
        // 输入未带校验值时由引擎计算数据的 CRC32C。
        without_checksum: bool,
        // 数据文件写入及相关回读选用普通描述符，假值走直接输入输出路径。
        use_normal_fd: bool,
        // 按 4 KiB 对齐选择精确规格，优先于固定分段选项。
        /// Use exact size-class allocation (4KiB-aligned) instead of power-of-two rounding.
        /// This minimizes wasted space when the data size is a fixed, known value.
        exact_chunk_size: bool,
        // 启用后常规布局超容量追加改走写时复制，容量内追加仍须避开同键候选可能占用的尾部。
        /// Disable allocation of additional extents when an append outgrows capacity.
        /// Growth uses contiguous CoW; existing extents and in-capacity appends remain valid.
        /// Defaults to false so Rust callers retain multi-extent append behavior.
        disable_append_optimization: bool,
        // 整块替换由本次请求决定新长度和内容，无需合并旧数据。
        /// When true, this is a PUT (replace) operation: the chunk data and length are entirely
        /// determined by the current write. The old chunk content is NOT read or merged —
        /// the new data fully replaces any previous content.
        is_put: bool,
        // 仅当块不存在时放宽预期标签条件，已有块仍要匹配。
        /// When true and `expected_tag` is non-empty, a non-existent chunk bypasses the ETag
        /// check and the write proceeds as a creation. If the chunk exists, the normal
        /// `expected_tag` comparison is still enforced.
        tag_match_or_create: bool,
        // 非同步更新传零时自动递增，显式版本须接续旧版，缺块删除则以指定版本减一为基准。
        update_ver: u32,
        // 低于现有链版本的请求会被拒绝，提交阶段还可更新链版本。
        chain_ver: u32,
        // 写入数据的引擎侧 CRC32C，C++ 传入协议校验值时先逐位取反。
        checksum: u32,
        // 从数据地址借用的字节数，零值时引擎不会解引用该地址。
        length: u32,
        // 普通写从此块内字节偏移开始，截断或扩展时表示目标长度。
        offset: u32,
        // C++ 将数据指针编码为整数，非空写入期间须保持对应内存可读。
        data: u64,
        // 保存最近一次更新的请求号，与客户端标识共同记录请求来源。
        last_request_id: u64,
        // 客户端标识前八字节按调用端的整数表示传入。
        last_client_low: u64,
        // 客户端标识后八字节与前半部一并写入块元数据。
        last_client_high: u64,
        // 借用调用方的旧标签条件，空切片表示不比较。
        expected_tag: &'static [u8],
        // 非空时复制为新标签，空时由整块校验值的小端字节生成。
        desired_tag: &'static [u8],
        // 普通写非零上界按主次分量分别检查，任一超限都拒绝更新。
        // When non-zero, requires that both components of the chunk's access_timestamp are
        // no greater than the corresponding components of this value, i.e.
        // meta.primary_ts <= max_access_timestamp.primary_ts AND
        // meta.secondary_ts <= max_access_timestamp.secondary_ts.
        // This allows updates to proceed even when replicas have slightly different
        // access_timestamps, as long as they all fall within the given bound.
        max_access_timestamp: u64,
        // 非删除操作用非零输入替代当前秒数，再与旧值逐分量取大。
        // When non-zero, override the chunk's access_timestamp with this value instead
        // of using the current wall-clock time.  If the chunk already exists, the
        // resulting access_timestamp is the component-wise maximum of the old timestamp
        // and this value (i.e. each of primary_ts and secondary_ts is independently
        // maximised).  This also applies when is_syncing is true.
        access_timestamp: u64,
        // 启用固定分段时可复用未改动的段，精确规格模式会屏蔽此选项。
        /// Use 64 KiB extents for new disk layouts and append allocations.
        /// Overwrites reuse unchanged 64 KiB extents. Defaults to false.
        /// Applies when `exact_chunk_size` is false and overrides `disable_append_optimization`.
        use_64kib_extents: bool,

        // 旧块缺失时置位，供删除响应和标签失败分类使用。
        out_non_existent: bool,
        // 更新失败时写入供 C++ 转换为存储错误的数值码。
        out_error_code: u16,
        // 区分传入数据校验失败和回读旧数据校验失败。
        // Machine-readable details for Error::ChecksumMismatch.  Source values
        // are defined by ChecksumMismatchSource in utils/result.rs.
        out_checksum_mismatch_source: u8,
        // 发生不匹配时记录对应来源提供的预期 CRC32C。
        out_checksum_mismatch_expected: u32,
        // 保存引擎实算的 CRC32C，供上层与预期值一同报告。
        out_checksum_mismatch_actual: u32,
        // 默认按写入归类，旧数据读取出错时改为读取来源。
        // Machine-readable origin for Error::IoError during update. Source
        // values are defined by UpdateIoErrorSource in utils/result.rs.
        out_io_error_source: u8,
        // 查旧块时记录版本基准，成功后改填候选版本，ChunkEngine::update 据此填写 updateVer 和小一版的 commitVer。
        out_commit_ver: u32,
        // 保存旧链版本供冲突检查，成功时回填本次请求的链版本。
        out_chain_ver: u32,
        // 先保留旧块校验值，成功时换成候选块的整块校验值。
        out_checksum: u32,
        // 自有向量保留旧标签供失败响应复制，成功响应从写句柄读取新标签。
        out_etag: Vec<u8>, // returns the original etag when chunk etag mismatch.

        // metrics.
        // 记录本次更新走写时复制路径的次数。
        copy_on_write_times: u64,
        // 写时复制阶段计时，单位为微秒。
        copy_on_write_latency: u64,
        // 回读旧数据的字节数包含对齐填充，可能超过保留到新版本的有效字节数。
        copy_on_write_read_bytes: u64,
        // 写时复制过程中读取旧数据的次数。
        copy_on_write_read_times: u64,
        // 写时复制回读旧数据的累计微秒数。
        copy_on_write_read_latency: u64,

        // 可沿用现成校验结果时记录复用次数。
        checksum_reuse: u64,
        // 通过拼接已有校验结果计算新校验值的次数。
        checksum_combine: u64,
        // 需要重新计算数据校验值的次数。
        checksum_recalculate: u64,

        // 记录无需经临时缓冲区拼接的数据追加。
        safe_write_direct_append: u64,
        // 记录先在临时缓冲区拼接再写出的追加。
        safe_write_indirect_append: u64,
        // 保留旧统计字段兼容接口，缩短块现走写时复制。
        /// Retained for compatibility; shrinking truncates now use copy-on-write.
        safe_write_truncate_shorten: u64,
        // 记录扩展时用零填充逻辑间隙的操作。
        safe_write_truncate_extend: u64,
        // 记录为保留未对齐的旧尾部而发起的回读。
        safe_write_read_tail_times: u64,
        // 尾部回读按对齐单元统计字节，包含有效尾部之外的空间。
        safe_write_read_tail_bytes: u64,

        // 查旧版本前取得按块键保护的缓存条目的次数。
        meta_lock_times: u64,
        // 取得缓存条目所耗微秒数，与取得后查询元数据的耗时分开。
        meta_lock_latency: u64,
        // 统计取得缓存条目后完成的旧块查找。
        meta_lookup_times: u64,
        // 旧块查找耗时包含未命中时访问元数据库的时间，单位为微秒。
        meta_lookup_latency: u64,
        // 记录新块或附加物理段的分配操作次数。
        allocate_times: u64,
        // 分配物理存储的累计微秒数。
        allocate_latency: u64,
        // 按读取范围跨过的物理段计次，段内短读重试不另计。
        pread_times: u64,
        // 读取数据文件的累计耗时，单位为微秒。
        pread_latency: u64,
        // 更新期间的数据文件写入计数，跨段写可分成多次。
        pwrite_times: u64,
        // 数据写入累计微秒数，元数据写批另行统计。
        pwrite_latency: u64,
    }

    // 批读的每个输入槽位同时接收自己的读句柄。
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct GetReq {
        // 借用包含前缀的完整键，C++ 必须保证批查期间底层缓冲区稳定。
        chunk_id: &'static [u8],
        // 调用前置空，成功命中后持有一个必须单独释放的强引用。
        chunk_ptr: *const Chunk,
        // 请求刷新主访问秒数并饱和递增访问计数。
        update_primary_ts: bool,
        // 独立刷新次访问秒数，单独启用时不增加访问计数。
        update_secondary_ts: bool,
    }

    // 一个范围限定在同一命名空间和编码区，单个非法范围会使整批失败。
    /// Query [begin, end) using original IDs, including their namespace prefix.
    /// A range must stay within one namespace and one encoding region. Markers >=
    /// 0x80 (the first byte after prefix_len) return ascending IDs; lower markers
    /// preserve legacy ordering. Ending exactly at the 0x80 boundary is allowed
    /// for a legacy range. Different batch ranges may use different regions.
    /// Invalid ranges fail the whole batch, including those with a zero count.
    /// With a positive max_count, end == begin + one zero byte selects begin only.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct BatchQueryRange {
        // 包含前缀的原始起始键，命中该键时将其计入结果。
        begin: &'static [u8],
        // 排他结束键，起始键后追加一个零字节可表达精确点查。
        end: &'static [u8],
        // 该范围独立的返回上限，零值也不免除边界校验。
        max_count: u64,
    }

    // 每个归并来源借用一个引擎和其中一个命名空间。
    /// One namespace to query. Both borrows must remain valid during the call.
    /// The prefix must have exactly engine.prefix_len bytes; engines may repeat
    /// with different prefixes. All sources must share the same prefix_len.
    #[derive(Clone, Copy)]
    struct MergeQuerySource<'a> {
        // 同一引擎可重复参与，各来源不共享跨库原子快照。
        engine: &'a Engine,
        // 前缀长度须与引擎配置相同，所有来源的前缀长度也须一致。
        prefix: &'a [u8],
    }

    // 只映射 ChunkMeta 起始的定长字段，增删字段时须同步检查两侧偏移。
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    struct RawMeta {
        // 首个物理位置的编码值，零表示内联，不能直接当作文件偏移。
        pos: u64,
        // 记录该版本对应的复制链版本。
        chain_ver: u32,
        // 块内容版本，用于检查重复更新和版本缺口。
        chunk_ver: u32,
        // 块的逻辑字节数，不包含最后一个物理段的填充。
        len: u32,
        // 整块内容的引擎侧校验值，与分片数组分开存放。
        checksum: u32,
        // 更新时间按 Unix 纪元以来的微秒数保存，区别于秒级访问时间。
        timestamp: u64,
        // 最近更新请求号须结合客户端标识解释。
        last_request_id: u64,
        // 记录该请求客户端标识的前八字节。
        last_client_low: u64,
        // 保存其余八字节以还原完整客户端标识。
        last_client_high: u64,
    }

    // 同步按已提交键排序，空相对键最先，其后是首字节至少为 0x80 的升序区，最后是逐字节取反排序的旧区。
    /// Logical positions ordered by the committed key's inverted-byte ordering.
    #[repr(u8)]
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum RawSyncChunkBoundaryKind {
        // 位于所有相对块键之前的起始哨兵。
        Start = 0,
        // 用命名空间内的具体块键定位扫描位置。
        ChunkId = 1,
        // 位于所有相对块键之后的终止哨兵。
        End = 2,
    }

    // 独立持有游标字节，使上一页释放后仍能构造下一页请求。
    #[derive(Clone, PartialEq, Eq, Debug)]
    struct RawSyncChunkBoundary {
        // 先按标签判断边界含义，再解释键字节。
        kind: RawSyncChunkBoundaryKind,
        // 具体键不包含前缀，起止哨兵要求向量为空。
        /// Namespace-relative ID; must be empty for Start and End.
        chunk_id: Vec<u8>,
    }

    // 重同步只交换版本、校验值和提交状态，不依赖完整元数据布局。
    /// Independent of RawMeta's layout; contains only fields needed by resync.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct RawSyncChunkMeta {
        // 用链版本区分记录所在的复制链状态。
        chain_ver: u32,
        // 用块版本判断副本持有的更新进度。
        chunk_ver: u32,
        // 用整块校验值比较副本内容。
        checksum: u32,
        // 标识来自写入表的待提交版本。
        uncommitted: bool,
    }

    // 共享分配器统计布局，区分已经分配的容量和其中仍可用的槽位。
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    struct RawUsedSize {
        // 已分配槽位的总字节数，包含尚未使用的预留槽位。
        allocated_size: u64,
        // 所有未占用槽位的字节数，包含迁移期间冻结组内暂时无法分配的空槽。
        reserved_size: u64,
        // 当前有活跃块对象引用的不同物理位置数。
        position_count: u64,
        // 统计块对象对位置的引用，克隆同一个 Arc 不会增加此值。
        position_rc: u64,
        // 所有槽位均已占用的组数。
        /// Number of fully occupied groups for this chunk size.
        full_groups: u64,
        // 部分占用的组数，迁移时冻结的组仍计入此项。
        /// Number of partially used groups for this chunk size.
        active_groups: u64,
        // 已预分配但尚无槽位被占用的组数。
        /// Number of fallocated-but-empty groups waiting to be used.
        empty_groups: u64,
    }

    // 将一个物理位置解析成文件描述符和文件内起点，文件仍由引擎管理。
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    struct FdAndOffset {
        // 普通缓冲读写使用的文件描述符。
        normal_fd: i32,
        // 直接读写使用的文件描述符，调用方须满足对齐要求。
        direct_fd: i32,
        // 该槽位在对应文件中的起始字节偏移。
        offset: u64,
    }

    // 物理段按逻辑顺序返回，异步读取全部结束前须保留原块句柄。
    /// One physical extent in logical order. The Chunk owns its disk reservation
    /// and must remain alive until every asynchronous read has completed.
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    struct RawReadExtent {
        // 当前段所在文件的普通读写描述符。
        normal_fd: i32,
        // 当前段对应的直接读写描述符。
        direct_fd: i32,
        // 此段在所属文件中的字节起点，不是块内逻辑偏移。
        offset: u64,
        // 当前段的完整分配字节数，末段可能超过剩余有效数据长度。
        length: u32,
    }

    // 一次元数据批处理的阶段计时和写入规模，由 C++ 按批上报。
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    pub struct RocksDBMetrics {
        // 提交组校验、获取缓存条目及构造变更所耗微秒数。
        pub commit_prepare_latency: u64,
        // 构造待写日志等持久化记录所耗微秒数。
        pub persist_prepare_latency: u64,
        // 执行数据库写批所耗微秒数，混合批次只计一次。
        pub update_latency: u64,
        // 写批成功后发布提交结果所耗微秒数。
        pub commit_finish_latency: u64,
        // 将持久化候选项登记到内存写入表所耗微秒数。
        pub persist_finish_latency: u64,
        // 数据库批内操作数，一个块可对应多条索引变更。
        pub write_batch_len: u64,
        // 序列化批次的总字节数，含批头和记录编码。
        /// Serialized write batch size in bytes, including its header and record encoding.
        pub write_batch_bytes: u64,
    }

    // 汇报本轮文件组整理的有效组数和请求写入量。
    #[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
    pub struct CompactGroupsResult {
        // 仅统计扫描成功且实际迁移过块的组。
        /// Successfully scanned groups that relocated at least one chunk.
        pub compacted_groups: usize,
        // 统计请求写入的字节，包含槽位填充和失败写的请求长度。
        /// Bytes passed to chunk-file writes by this call, including slot padding.
        /// Failed writes count at their requested length.
        pub write_bytes: u64,
    }

    // 以下入口由 Rust 实现，C++ 通过生成的绑定调用。
    extern "Rust" {
        // 引擎是不透明对象，内部持有元数据存储、分配器和后台任务。
        type Engine;
        // 打开失败返回空指针并回填类别和文本，成功指针应由唯一的盒装对象接管。
        fn create(
            path: &str,
            option: &EngineOption,
            out_error_kind: &mut u8,
            error: Pin<&mut CxxString>,
        ) -> *mut Engine;
        // 仅移交仍有所有权的引擎，释放后其借用不能继续使用。
        fn release(engine: Box<Engine>);

        // 按相对键归并多个来源，结果保留完整键，相同后缀不会去重。
        /// Merge committed chunks by namespace-relative ID in [begin, end).
        /// Bounds exclude the namespace and must start with a byte >= 0x80.
        /// max_count applies to the combined result, whose IDs retain prefixes.
        /// Equal suffixes are retained in source order. Each source has its own
        /// snapshot; there is no atomic snapshot across engines. Clears error
        /// before querying; check it before using the returned RawChunks.
        fn merge_query_raw_chunks(
            sources: &[MergeQuerySource<'_>],
            begin: &[u8],
            end: &[u8],
            max_count: u64,
            error: Pin<&mut CxxString>,
        ) -> Box<RawChunks>;

        // 各规格的容量和引用计数分别采样后相加，并发分配时各字段可能来自不同时刻。
        fn raw_used_size(&self) -> RawUsedSize;
        // 查询当前元数据缓存条目数，可与运行时上限对照。
        /// Number of entries in the in-memory metadata LRU cache.
        fn raw_meta_cache_len(&self) -> u64;
        // 取点查次数及累计微秒增量，引擎副本共用这一采样基线。
        /// `rocksdb.db.get.micros` count and microseconds since the previous call to this
        /// method; the count is the number of point lookups, and iterator scans are not
        /// included.
        /// Empty below `kExceptDetailedTimers`. First call covers lookups since open. Engine
        /// clones share this histogram's baseline.
        fn take_raw_rocksdb_db_get_count_micros(&self) -> RocksDBHistogramCountMicros;
        // 取按键定位的计时增量，不包含迭代器顺序前进。
        /// `rocksdb.db.seek.micros` count and microseconds since the previous call to this
        /// method; the count is the number of timed keyed seeks (`Seek` and `SeekForPrev`).
        /// `Next` does not contribute. Empty below `kExceptDetailedTimers`. First call covers
        /// seeks since open. Engine clones share this histogram's baseline.
        fn take_raw_rocksdb_db_seek_count_micros(&self) -> RocksDBHistogramCountMicros;
        // 统计上次采样以来数据块、索引块等合计命中次数。
        /// `rocksdb.block.cache.hit` since the previous call to this method; total block
        /// cache hits, for example data blocks, index and filter blocks, and compression
        /// dictionaries. First call covers hits since open. Engine clones share this
        /// counter's baseline.
        fn take_raw_rocksdb_block_cache_hit_count(&self) -> u64;
        // 取块缓存未命中增量，底层页缓存仍有可能命中。
        /// `rocksdb.block.cache.miss` since the previous call to this method; total block
        /// cache misses. A miss may still be served from the page cache. First call covers
        /// misses since open. Engine clones share this counter's baseline.
        fn take_raw_rocksdb_block_cache_miss_count(&self) -> u64;
        // 取所有写入者合计的数据库写字节增量。
        /// Write bytes since the previous call to this method; all writers of this DB are
        /// included. First call covers writes since open. Engine clones share this
        /// counter's baseline.
        fn take_raw_rocksdb_db_write_bytes(&self) -> u64;
        // 取包含日志同步在内的数据库写次数和耗时增量。
        /// `rocksdb.db.write.micros` count and microseconds since the previous call to this
        /// method; each write records its full duration, WAL sync included, and every writer
        /// of this DB counts. Empty below `kExceptDetailedTimers`. First call covers calls
        /// since open. Engine clones share this histogram's baseline.
        fn take_raw_rocksdb_db_write_count_micros(&self) -> RocksDBHistogramCountMicros;
        // 按日志同步事件采样，多次写入可能只触发一次同步。
        /// `rocksdb.wal.file.sync.micros` count and microseconds since the previous call to
        /// this method; each WAL sync is timed once, so the count is syncs rather than
        /// writers. Empty below `kExceptDetailedTimers`. First call covers syncs since open.
        /// Engine clones share this histogram's baseline.
        fn take_raw_rocksdb_wal_sync_count_micros(&self) -> RocksDBHistogramCountMicros;
        // 观察当前待刷出的内存表积压量，达到阈值会阻塞写入。
        /// Immutable memtables waiting to be flushed, current value. Writers stall once this
        /// reaches `max_write_buffer_number`.
        fn raw_rocksdb_immutable_memtable_count(&self) -> u64;
        // 读取刷盘写出字节的增量，不消耗压实统计。
        /// Flush write bytes since the previous call to this method; excludes compactions.
        /// First call covers writes since open. Engine clones share this counter's baseline.
        /// Advances only the flush baseline; compaction sampling is independent.
        fn take_raw_rocksdb_flush_write_bytes(&self) -> u64;
        // 读取第零层现有文件总数，连续采样无需累加。
        /// Files in level 0, current value.
        fn raw_rocksdb_level0_file_count(&self) -> u64;
        // 压实写入单独计量，短周期采样可能受批量更新影响。
        /// Compaction write bytes since the previous call to this method; excludes flushes.
        /// First call covers writes since open. Engine clones share this counter's baseline.
        /// Progress is published in batches, so short-interval rates can be uneven.
        fn take_raw_rocksdb_compaction_write_bytes(&self) -> u64;
        // 统计本次采样距上次采样的写入停顿微秒数。
        /// `rocksdb.stall.micros` since the previous call to this method. First call covers
        /// stalls since open. Engine clones share this counter's baseline.
        fn take_raw_rocksdb_stall_micros(&self) -> u64;
        // 在线改变元数据缓存的条目上限，参数按条数计。
        fn set_meta_cache_max_size(&self, max_size: u64);
        // 对已打开的引擎应用统计等级，编号无效时返回假并提供错误文本。
        /// Change the RocksDB statistics level of the open engine, numbered as in
        /// `EngineOption::stats_level`.
        fn set_rocksdb_stats_level_cxx(
            &self,
            rocksdb_stats_level: u8,
            error: Pin<&mut CxxString>,
        ) -> bool;
        // 槽宽不超过 4 MiB 的各档分别按批次上限扩组或缩组，某档出错只停止该档，返回成功操作总数。
        fn allocate_groups(&self, min_remain: usize, max_remain: usize, batch_size: usize)
            -> usize;
        // 仅维护槽宽超过 4 MiB 的各档，返回零可能是空组数已达标，也可能是维护失败。
        fn allocate_ultra_groups(
            &self,
            min_remain: usize,
            max_remain: usize,
            batch_size: usize,
        ) -> usize;
        // 仅当该档空闲槽位总字节数超过阈值且有可选活动组时，才迁移其中编号最大的一组。
        /// Select up to one group per eligible size class whose free slot bytes
        /// exceed max_reserved_bytes.
        fn compact_groups(&self, max_reserved_bytes: u64, ultra_group: bool)
            -> CompactGroupsResult;

        // 关闭扩组后仍可领取已有空槽，组维护把空组下限降为零，已开始的扩组不会被取消。
        fn set_allow_to_allocate(&self, val: bool);
        // 仅限进程退出时使用，此操作刻意保留缓存和写入表的强引用以省去析构。
        fn speed_up_quit(&self);

        // 非空结果拥有读引用，空结果须通过错误串区分缺失和失败。
        fn get_raw_chunk(&self, chunk_id: &[u8], error: Pin<&mut CxxString>) -> *const Chunk;
        // 同一前缀内批查，允许待写时优先返回对应候选版本，返回值仅指示入队慢路径。
        fn get_raw_chunks(
            &self,
            reqs: &mut [GetReq],
            allow_uncommitted: bool,
            error: Pin<&mut CxxString>,
        ) -> bool;
        // 只接受仍由调用方持有的读引用，计数快照不能作为独占凭证。
        /// Snapshot the Rust Arc strong count; null returns zero.
        /// Keep the owning get_raw_chunk/get_raw_chunks reference alive during
        /// this call. Do not pass a borrowed WritingChunk::raw_chunk pointer.
        unsafe fn raw_chunk_strong_count(&self, chunk: *const Chunk) -> usize;
        // 从拥有的读引用派生弱身份，不能传入写句柄内部的借用。
        /// Create a weak identity while holding an owning read reference from
        /// get_raw_chunk/get_raw_chunks. Null yields an expired identity.
        /// WritingChunk::raw_chunk is a borrowed pointer and is ineligible.
        unsafe fn downgrade_raw_chunk(&self, chunk: *const Chunk) -> Box<WeakChunk>;
        // 每个非空读结果分别归还一次，即使多个结果地址相同。
        unsafe fn release_raw_chunk(&self, chunk: *const Chunk);
        // 仅回收尚未转交提交或丢弃流程的独占写对象。
        unsafe fn release_writing_chunk(&self, chunk: *mut WritingChunk);

        // 成功返回待提交句柄，失败时读取请求中的状态码和来源信息。
        fn update_raw_chunk(
            &self,
            chunk_id: &[u8],
            req: Pin<&mut UpdateReq>,
            error: Pin<&mut CxxString>,
        ) -> *mut WritingChunk;

        // 借用有效的写句柄记录待写日志，调用后仍由原持有者管理。
        fn persist_raw_chunks(
            &self,
            chunks: &[*const WritingChunk],
            sync: bool,
            metrics: Pin<&mut RocksDBMetrics>,
            error: Pin<&mut CxxString>,
        );

        // 转交单个写句柄并按同步选项提交，出错也不返还所有权。
        unsafe fn commit_raw_chunk(
            &self,
            new_chunk: *mut WritingChunk,
            sync: bool,
            error: Pin<&mut CxxString>,
        );

        // 独占相关块键时撤销本引擎已持久化的活动写入，每个句柄只能传入一次。
        /// Consumes every handle, including on error. Each pointer must be a distinct,
        /// non-null owning handle from this engine's successful persist. The caller
        /// must retain exclusive access to these chunk IDs throughout the call.
        unsafe fn discard_raw_chunks(
            &self,
            chunks: &[*mut WritingChunk],
            error: Pin<&mut CxxString>,
        );

        // 接管整组写对象并提交，重复块键会使批次失败。
        unsafe fn commit_raw_chunks(
            &self,
            reqs: &[*mut WritingChunk],
            sync: bool,
            metrics: Pin<&mut RocksDBMetrics>,
            error: Pin<&mut CxxString>,
        );

        // 同批写入待写和提交记录，前一组只借用，后一组在失败时也会被消费。
        unsafe fn persist_and_commit_raw_chunks(
            &self,
            persist_chunks: &[*const WritingChunk],
            commit_reqs: &[*mut WritingChunk],
            sync: bool,
            metrics: Pin<&mut RocksDBMetrics>,
            error: Pin<&mut CxxString>,
        );

        // 以带前缀的原始键指定左闭右开范围，结果受数量上限约束。
        fn query_raw_chunks(
            &self,
            begin: &[u8],
            end: &[u8],
            max_count: u64,
            error: Pin<&mut CxxString>,
        ) -> Box<RawChunks>;

        // 合并已提交和待写记录，同键用待写版本覆盖，另附仅存在于写入表的项。
        fn query_all_raw_chunks(&self, prefix: &[u8], error: Pin<&mut CxxString>)
            -> Box<RawChunks>;

        // 每页重新取视图，非空起点为包含在本页的完整键，参数错误另有标志。
        /// Scan a fresh view of one namespace. Empty begin starts the scan. Otherwise
        /// begin is an inclusive full ID with the requested prefix, as returned by chunk_id.
        /// Up to 2^22 distinct records may be returned. Requests above that limit succeed
        /// when the actual result fits. For smaller pages request one extra entry and copy
        /// the first unconsumed ID for the next call. A valid zero limit returns an empty page.
        /// Check error before reading RawChunks. invalid_arg identifies a bad cursor, prefix
        /// or oversized result.
        /// Pending deletions and retained aborted writes are included as uncommitted.
        /// chunk_capacity includes every extent. chunk_inline_data and chunk_fragment_checksums
        /// return empty slices for all entries, including inline chunks.
        fn query_raw_chunk_metadata_page(
            &self,
            prefix: &[u8],
            begin: &[u8],
            max_count: u32,
            invalid_arg: &mut bool,
            error: Pin<&mut CxxString>,
        ) -> Box<RawChunks>;

        // 每页在写入表保护下建立已提交迭代视图，先检查错误再消费覆盖范围。
        /// Fresh coordinated view of [begin, covered_end); max_committed must be > 0.
        /// Writing entries can increase len() beyond max_committed. Check error first.
        fn query_raw_sync_chunk_page(
            &self,
            prefix: &[u8],
            begin: &RawSyncChunkBoundary,
            upper_bound: &RawSyncChunkBoundary,
            max_committed: u64,
            error: Pin<&mut CxxString>,
        ) -> Box<RawSyncChunkPage>;

        // 按微秒更新时间查询至排他上界，同一时间续查须传入上次末项的完整键。
        fn query_raw_chunks_by_timestamp(
            &self,
            prefix: &[u8],
            begin: u64,
            end: u64,
            last_chunk_id: &[u8],
            max_count: u64,
            error: Pin<&mut CxxString>,
        ) -> Box<RawChunks>;

        // 一次提交多个范围，先排除整批错误再按输入下标取结果。
        fn batch_query_raw_chunks(
            &self,
            ranges: &[BatchQueryRange],
            error: Pin<&mut CxxString>,
        ) -> Box<RawBatchChunks>;

        // 按前缀和数量上限分批删除，失败时已完成的批次可能仍然生效。
        fn raw_batch_remove(
            &self,
            prefix: &[u8],
            max_count: u64,
            error: Pin<&mut CxxString>,
        ) -> u64;

        // 读取指定命名空间的用量键，零值需结合错误串解释。
        fn query_raw_used_size(&self, prefix: &[u8], error: Pin<&mut CxxString>) -> u64;

        // 复制当前前缀下尚未提交的记录供检查，不触发提交。
        fn query_uncommitted_raw_chunks(
            &self,
            prefix: &[u8],
            error: Pin<&mut CxxString>,
        ) -> Box<RawChunks>;

        // 按传入链版本批量提交，成功返回的是改链版本后、清除待提交标志前的候选副本。
        fn handle_uncommitted_raw_chunks(
            &self,
            prefix: &[u8],
            chain_ver: u32,
            error: Pin<&mut CxxString>,
        ) -> Box<RawChunks>;

        // 仅在启动独占阶段放弃恢复时使用，先检查错误再解释丢弃计数。
        /// Discard pending writes for an exact configured prefix after a successful open.
        /// Call only after deciding to abandon recovery, with exclusive startup access,
        /// before normal writes or background maintenance. Check error before the count.
        fn discard_uncommitted_raw_chunks(&self, prefix: &[u8], error: Pin<&mut CxxString>) -> u64;

        // 将规格字节数和对应占用追加到等长输出向量，按共同下标读取。
        fn raw_count_chunk_sizes(
            &self,
            chunk_size_list: Pin<&mut CxxVector<u64>>,
            used_size_list: Pin<&mut CxxVector<RawUsedSize>>,
        );

        // 请求启动分片校验和回填，返回时后台扫描可能尚未完成。
        fn raw_start_backfill_worker(&self);
        // 停止回填并等待线程结束，不影响引擎的其他工作线程。
        fn raw_stop_backfill_worker(&self);
        // 每次查询返回独立进度副本，需要新进度时再次调用。
        fn raw_query_backfill_status(&self) -> Box<RawBackfillStatus>;

        // 文件系统同步后清理旧代标记，返回涉及的不同块数而非当前剩余量。
        fn raw_sync_and_clear_dirty_chunks(
            &self,
            out_error_kind: &mut u8,
            error: Pin<&mut CxxString>,
        ) -> u64;
        // 前台和维护任务开始前独占调用，失败时按类别和文本诊断恢复问题。
        fn raw_check_dirty_chunks_on_load(
            &self,
            force_verify: bool,
            out_error_kind: &mut u8,
            error: Pin<&mut CxxString>,
        ) -> bool;
        // 仅查询带脏标记的不同块数，不执行数据核验。
        fn raw_count_dirty_chunks(&self, error: Pin<&mut CxxString>) -> u64;
    }

    // 日志初始化独立于各个磁盘引擎的生命周期。
    extern "Rust" {
        // 不透明守卫持有异步日志工作线程的收尾资源。
        type LogGuard;
        // 安装全局订阅器并保留返回的守卫，打开文件失败时读取错误串。
        fn init_log(path: &str, error: Pin<&mut CxxString>) -> *mut LogGuard;
    }

    // 读对象提供数据位置和元数据视图，切片不取得底层存储所有权。
    extern "Rust" {
        // 读任务持有的块对象同时保留其磁盘位置。
        type Chunk;
        // 借出定长元数据，释放读引用前复制需要长期保存的字段。
        fn raw_meta(&self) -> &RawMeta;
        // 返回包含所有物理段的分配容量，读取有效长度以元数据为准。
        fn capacity(&self) -> u32;
        // 按字节借用标签，无需假定内容为文本。
        fn raw_etag(&self) -> &[u8];
        // 标识本次读取是否观察到待提交版本。
        fn uncommitted(&self) -> bool;
        // 借用内联载荷，空切片也可能表示没有载荷。
        fn raw_inline_data(&self) -> &[u8];
        // 按逻辑分片借用 CRC32C，旧记录可能尚未回填。
        fn raw_fragment_checksums(&self) -> &[u32];
        // 读取高位主访问时间和低位次访问时间，两个分量均按秒计。
        /// Return the raw u64 encoding of the chunk's access_timestamp.
        /// High 32 bits = primary_ts (seconds), low 32 bits = secondary_ts (seconds).
        fn raw_access_timestamp(&self) -> u64;
        // 返回累计主访问次数，达到无符号上限后不再增加。
        /// Return the access_count of the chunk.
        fn raw_access_count(&self) -> u32;
        // 只解析首个位置，多段读取应使用完整物理段列表。
        fn fd_and_offset(&self) -> FdAndOffset;
        // 读任务将对齐范围与各段求交，全部异步读取结束前须保留块引用。
        /// All physical extents in logical order, including allocated tail padding.
        fn read_extents(&self) -> Vec<RawReadExtent>;
    }

    // 热块缓存借助弱身份判断缓存数据是否仍对应当前读取对象。
    extern "Rust" {
        // 弱身份不持有可供读取的数据，也不延长磁盘位置占用。
        type WeakChunk;
        // 需要传入本次读取仍持有的块，比较的是对象身份。
        /// Compare against the live Chunk held by the current read request.
        fn matches(&self, current: &Chunk) -> bool;
        // 最后一份强引用消失后可据此淘汰旧缓存项。
        /// True once this Chunk has no strong owners.
        fn expired(&self) -> bool;
    }

    // 写句柄在移交前可供读取候选信息和修正提交链版本。
    extern "Rust" {
        // 独占的待写对象，提交、丢弃或显式释放都会结束其使用期。
        type WritingChunk;
        // 借出候选版本的定长元数据，用于构造提交响应。
        fn raw_meta(&self) -> &RawMeta;
        // 获取更新后标签，必须在转交句柄前完成复制。
        fn raw_etag(&self) -> &[u8];
        // 查询候选块的提交位，不能用于判断日志同步进度。
        fn uncommitted(&self) -> bool;
        // 在写句柄有效期间借用内联替换后的内容。
        fn raw_inline_data(&self) -> &[u8];
        // 返回候选数据的分片校验数组，借用不延长写句柄寿命。
        fn raw_fragment_checksums(&self) -> &[u32];
        // 读取更新后的主次访问时间组合值。
        /// Return the raw u64 encoding of the chunk's access_timestamp.
        /// High 32 bits = primary_ts (seconds), low 32 bits = secondary_ts (seconds).
        fn raw_access_timestamp(&self) -> u64;
        // 取得写入结果对应的访问次数供响应回填。
        /// Return the access_count of the chunk.
        fn raw_access_count(&self) -> u32;
        // 返回写对象内部地址，不得降级为弱引用或按读引用释放。
        fn raw_chunk(&self) -> *const Chunk;
        // 在正式提交前将候选链版本替换为提交上下文指定的版本。
        fn set_chain_ver(&mut self, chain_ver: u32);
    }

    // 单组结果的所有下标从零开始，先检查查询错误再调用访问器。
    extern "Rust" {
        // 盒装结果拥有完整的键和元数据集合。
        type RawChunks;
        // 返回当前可访问的记录数，所有位置必须小于此值。
        fn len(&self) -> usize;
        // 借出所选记录的键，作为后续游标使用前需复制。
        fn chunk_id(&self, pos: usize) -> &[u8];
        // 读取同一下标的定长元数据视图。
        fn chunk_meta(&self, pos: usize) -> &RawMeta;
        // 取所有段的总容量，精简元数据页也保留此信息。
        fn chunk_capacity(&self, pos: usize) -> u32;
        // 借用该项的版本标签字节。
        fn chunk_etag(&self, pos: usize) -> &[u8];
        // 识别待写版本，精简页中的待删除项也会置位。
        fn chunk_uncommitted(&self, pos: usize) -> bool;
        // 精简页省略内联数据，空切片不能证明原块没有内联内容。
        fn chunk_inline_data(&self, pos: usize) -> &[u8];
        // 借用查询保留的分片校验数组，精简页始终返回空切片。
        fn chunk_fragment_checksums(&self, pos: usize) -> &[u32];
        // 以一个整数返回所选记录的两路访问秒数。
        fn chunk_access_timestamp(&self, pos: usize) -> u64;
        // 获取与该记录对应的主访问累计次数。
        fn chunk_access_count(&self, pos: usize) -> u32;
    }

    // 批查结果按范围分组，必须先验证范围下标再验证组内下标。
    extern "Rust" {
        // 由一个盒装对象共同管理全部范围的结果和借用寿命。
        type RawBatchChunks;
        // 返回外层分组数，正常空范围仍保留分组。
        fn range_count(&self) -> usize;
        // 取该组实际命中数，限定后续访问的组内位置。
        fn range_len(&self, range_idx: usize) -> usize;
        // 合计各组记录数，可用于预留空间，不能作为单组下标上限。
        fn total_chunk_count(&self) -> usize;
        // 借出指定范围内该条记录的完整块键。
        fn chunk_id(&self, range_idx: usize, pos: usize) -> &[u8];
        // 从两级下标定位定长元数据，引用随批查结果释放而失效。
        fn chunk_meta(&self, range_idx: usize, pos: usize) -> &RawMeta;
        // 取得选定块的物理总容量，包含末段未使用空间。
        fn chunk_capacity(&self, range_idx: usize, pos: usize) -> u32;
        // 获取对应版本标签，跨批次保存需复制。
        fn chunk_etag(&self, range_idx: usize, pos: usize) -> &[u8];
        // 检查所选块的元数据是否标记为待提交。
        fn chunk_uncommitted(&self, range_idx: usize, pos: usize) -> bool;
        // 直接借用该记录中的内联字节，缺失时返回空切片。
        fn chunk_inline_data(&self, range_idx: usize, pos: usize) -> &[u8];
        // 按逻辑分片顺序借出校验值，旧块尚未回填时可为空。
        fn chunk_fragment_checksums(&self, range_idx: usize, pos: usize) -> &[u32];
        // 读取该组指定项的复合访问时间编码。
        fn chunk_access_timestamp(&self, range_idx: usize, pos: usize) -> u64;
        // 返回相同下标记录的主访问计数。
        fn chunk_access_count(&self, range_idx: usize, pos: usize) -> u32;
    }

    // 同步调用方按页遍历相对键，并用覆盖终点推进扫描。
    extern "Rust" {
        // 页对象持有摘要条目和本轮覆盖区间信息。
        type RawSyncChunkPage;
        // 返回包含写入表合并结果的实际页长。
        fn len(&self) -> usize;
        // 相对键借自本页，不含外部传入的命名空间前缀。
        /// Borrowed namespace-relative ID; pos must be less than len().
        fn chunk_id(&self, pos: usize) -> &[u8];
        // 版本摘要按值返回，保存时无需延长页面寿命。
        /// Metadata is returned by value; pos must be less than len().
        fn chunk_meta(&self, pos: usize) -> RawSyncChunkMeta;
        // 复制排他终点作为后续请求的起点，页面释放后仍有效。
        /// Owned logical cursor, reusable after this page is destroyed.
        fn covered_end(&self) -> RawSyncChunkBoundary;
        // 用此值判断是否已覆盖指定上界，空页还须先排除查询错误。
        fn reached_upper_bound(&self) -> bool;
    }

    // 以下字段均来自同一次回填状态查询。
    extern "Rust" {
        // 状态对象持有错误文本和采样到的各项计数。
        type RawBackfillStatus;
        // 判断采样时回填线程是否在运行，停止原因需另查错误。
        fn is_running(&self) -> bool;
        // 估算仍待处理的块数，计数分开采集时不会发生减法下溢。
        fn remaining(&self) -> u64;
        // 返回本轮成功补齐分片校验值的数量。
        fn processed(&self) -> u64;
        // 获取无需升级或本轮未能处理而跳过的块数。
        fn skipped(&self) -> u64;
        // 区分正常结束和后台任务记录了错误的情况。
        fn has_error(&self) -> bool;
        // 借用错误消息，未记录错误时返回空字符串。
        fn error(&self) -> &str;
    }
}

// 校验元数据前缀视图的对齐要求，字段偏移仍须由两侧定义保持一致。
static_assertions::const_assert_eq!(
    std::mem::align_of::<ChunkMeta>(),
    std::mem::align_of::<ffi::RawMeta>()
);
// 按值转换分配统计前要求 Rust 与桥接结构占用相同字节数。
static_assertions::const_assert_eq!(
    std::mem::size_of::<UsedSize>(),
    std::mem::size_of::<ffi::RawUsedSize>()
);
// 统计结构的对齐也必须一致，大小相等不足以验证各字段布局。
static_assertions::const_assert_eq!(
    std::mem::align_of::<UsedSize>(),
    std::mem::align_of::<ffi::RawUsedSize>()
);
// 将写指针切片借作引用切片依赖两种元素具有相同宽度。
static_assertions::const_assert_eq!(
    std::mem::size_of::<&WritingChunk>(),
    std::mem::size_of::<*const WritingChunk>()
);
// 元素对齐一致仍不能证明指针有效，非空和存活期由提供方保证。
static_assertions::const_assert_eq!(
    std::mem::align_of::<&WritingChunk>(),
    std::mem::align_of::<*const WritingChunk>()
);

#[cfg(test)]
mod discard_uncommitted_tests {
    use super::*;

    #[test]
    fn raw_discard_uncommitted_reports_count_and_prefix_errors() {
        const PAYLOAD: &[u8] = b"pending";
        let dir = tempfile::tempdir().unwrap();
        let mut config = EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        };
        {
            let engine = Engine::open(&config).unwrap();
            let writing = engine
                .update_chunk(
                    b"pa",
                    &mut UpdateReq {
                        inline_chunk: true,
                        data: PAYLOAD.as_ptr() as u64,
                        length: PAYLOAD.len() as u32,
                        without_checksum: true,
                        ..Default::default()
                    },
                )
                .unwrap();
            engine
                .persist_chunks(&[&writing], false, &mut Default::default())
                .unwrap();
        }
        config.create = false;
        let engine = Engine::open(&config).unwrap();
        ::cxx::let_cxx_string!(error = "stale error");
        assert_eq!(
            engine.discard_uncommitted_raw_chunks(b"", error.as_mut()),
            0
        );
        assert!(!error.is_empty());
        assert!(!error.to_str().unwrap().contains("stale error"));
        assert_eq!(engine.query_uncommitted_chunks(b"p").unwrap().len(), 1);

        assert_eq!(
            engine.discard_uncommitted_raw_chunks(b"p", error.as_mut()),
            1
        );
        assert!(error.is_empty());
        assert!(engine.query_uncommitted_chunks(b"p").unwrap().is_empty());
        assert_eq!(
            engine.discard_uncommitted_raw_chunks(b"p", error.as_mut()),
            0
        );
        assert!(error.is_empty());
    }
}

#[cfg(test)]
mod metadata_page_tests {
    use super::*;

    #[test]
    fn raw_metadata_page_preserves_extent_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let id = b"p:extents";
        let data = vec![0x5a; FRAGMENT_SIZE];
        let checksum = crc32c::crc32c(&data);
        let append = |offset| UpdateReq {
            offset,
            data: data.as_ptr() as u64,
            length: data.len() as u32,
            checksum,
            use_normal_fd: true,
            ..Default::default()
        };
        engine.update(id, &mut append(0)).unwrap();
        let writing = engine
            .update_chunk(id, &mut append(data.len() as u32))
            .unwrap();
        let meta = writing.chunk.meta();
        assert_eq!(meta.positions().count(), 2);
        assert_eq!(meta.fragment_checksums.as_slice(), &[checksum; 2]);
        let expected_capacity = meta.capacity();
        engine
            .persist_chunks(&[&writing], false, &mut Default::default())
            .unwrap();

        let check_page = |uncommitted| {
            ::cxx::let_cxx_string!(error = "");
            let mut invalid_arg = true;
            let page =
                engine.query_raw_chunk_metadata_page(b"p", id, 1, &mut invalid_arg, error.as_mut());
            assert!(!invalid_arg);
            assert!(error.is_empty(), "{error}");
            assert_eq!(page.len(), 1);
            assert_eq!(page.chunk_id(0), id);
            assert_eq!(page.chunk_uncommitted(0), uncommitted);
            assert_eq!(page.chunk_capacity(0), expected_capacity);
            assert!(page.chunk_fragment_checksums(0).is_empty());
        };
        check_page(true);
        engine.commit_chunk(writing, false).unwrap();
        check_page(false);
    }

    #[test]
    fn raw_metadata_page_distinguishes_invalid_requests_from_storage_errors() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let mut invalid_arg = false;
        ::cxx::let_cxx_string!(error = "");
        let page = engine.query_raw_chunk_metadata_page(
            b"p",
            b"qbad",
            1,
            &mut invalid_arg,
            error.as_mut(),
        );
        assert_eq!(page.len(), 0);
        assert!(invalid_arg && !error.is_empty());
        let mut batch = RocksDB::new_write_batch();
        batch.put(MetaKey::chunk_meta_key(b"pbad", 1), [0xff]);
        engine.meta_store.write(batch, false).unwrap();
        let page =
            engine.query_raw_chunk_metadata_page(b"p", b"", 1, &mut invalid_arg, error.as_mut());
        assert_eq!(page.len(), 0);
        assert!(!invalid_arg && !error.is_empty());
    }
}

#[cfg(test)]
mod merge_query_tests {
    use super::*;

    fn open_engine(prefix_len: usize) -> (tempfile::TempDir, Engine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len,
            ..Default::default()
        })
        .unwrap();
        (dir, engine)
    }

    fn write_inline(engine: &Engine, id: &[u8], chain_ver: u32) {
        const PAYLOAD: &[u8] = b"merge query payload";
        engine
            .update(
                id,
                &mut UpdateReq {
                    inline_chunk: true,
                    data: PAYLOAD.as_ptr() as u64,
                    length: PAYLOAD.len() as u32,
                    checksum: crc32c::crc32c(PAYLOAD),
                    chain_ver,
                    ..Default::default()
                },
            )
            .unwrap();
    }

    #[test]
    fn raw_merge_query_retains_full_ids_and_owned_metadata() {
        let (_dir_a, engine_a) = open_engine(1);
        let (_dir_b, engine_b) = open_engine(1);
        for id in [b"z\x80a", b"z\x80c"] {
            write_inline(&engine_a, id, 11);
        }
        for id in [b"a\x80a", b"a\x80b"] {
            write_inline(&engine_b, id, 22);
        }
        // This neighboring namespace must not contribute any result.
        write_inline(&engine_a, b"y\x80", 33);

        ::cxx::let_cxx_string!(error = "stale error");
        let result = {
            // Prefix storage is borrowed for this call, without a 'static lifetime.
            let prefix_a = vec![b'z'];
            let prefix_b = vec![b'a'];
            let sources = [
                ffi::MergeQuerySource {
                    engine: &engine_a,
                    prefix: &prefix_a,
                },
                ffi::MergeQuerySource {
                    engine: &engine_b,
                    prefix: &prefix_b,
                },
            ];
            merge_query_raw_chunks(&sources, b"\x80", b"\x81", 3, error.as_mut())
        };
        assert!(error.is_empty(), "{}", error.to_string_lossy());
        drop(engine_a);
        drop(engine_b);

        assert_eq!(result.len(), 3);
        for (pos, (id, chain_ver)) in [
            (b"z\x80a".as_slice(), 11),
            (b"a\x80a".as_slice(), 22),
            (b"a\x80b".as_slice(), 22),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(result.chunk_id(pos), id);
            assert_eq!(result.chunk_meta(pos).chain_ver, chain_ver);
            assert_eq!(result.chunk_inline_data(pos), b"merge query payload");
            assert_eq!(
                result.chunk_etag(pos),
                result.chunk_meta(pos).checksum.to_le_bytes()
            );
            assert!(!result.chunk_uncommitted(pos));
        }
    }

    #[test]
    fn raw_merge_query_validates_all_sources_and_propagates_errors() {
        let (_dir_a, engine_a) = open_engine(1);
        let (_dir_b, engine_b) = open_engine(2);
        let source = ffi::MergeQuerySource {
            engine: &engine_a,
            prefix: b"a",
        };
        ::cxx::let_cxx_string!(error = "");
        for (begin, end) in [
            (b"".as_slice(), b"\x81".as_slice()),
            (b"\x7f".as_slice(), b"\x81".as_slice()),
            (b"\x80".as_slice(), b"".as_slice()),
            (b"\x80".as_slice(), b"\x7f".as_slice()),
        ] {
            let result = merge_query_raw_chunks(&[source], begin, end, 0, error.as_mut());
            assert!(!error.is_empty());
            assert_eq!(result.len(), 0);
        }

        for invalid in [
            ffi::MergeQuerySource {
                engine: &engine_a,
                prefix: b"aa",
            },
            ffi::MergeQuerySource {
                engine: &engine_b,
                prefix: b"bb",
            },
        ] {
            let result =
                merge_query_raw_chunks(&[source, invalid], b"\x80", b"\x81", 0, error.as_mut());
            assert!(!error.is_empty());
            assert_eq!(result.len(), 0);
        }

        let result = merge_query_raw_chunks(&[source], b"\x80", b"\x81", 0, error.as_mut());
        assert!(error.is_empty(), "{}", error.to_string_lossy());
        assert_eq!(result.len(), 0);

        write_inline(&engine_a, b"a\x80a", 1);
        let mut corrupt = RocksDB::new_write_batch();
        corrupt.put(MetaKey::chunk_meta_key(b"b\x80b", 1), [0xff]);
        engine_a.meta_store.write(corrupt, false).unwrap();
        let result = merge_query_raw_chunks(
            &[
                source,
                ffi::MergeQuerySource {
                    engine: &engine_a,
                    prefix: b"b",
                },
            ],
            b"\x80",
            b"\x81",
            2,
            error.as_mut(),
        );
        assert!(error.to_str().unwrap().contains("SerializationError"));
        assert_eq!(result.len(), 0);

        let result = merge_query_raw_chunks(&[], b"\x80", b"\x81", 10, error.as_mut());
        assert!(error.is_empty(), "{}", error.to_string_lossy());
        assert_eq!(result.len(), 0);
    }
}

#[cfg(test)]
mod batch_query_tests {
    use super::*;

    #[test]
    fn raw_batch_query_transparently_supports_ordered_ids() {
        const PAYLOAD: &[u8] = b"inline payload";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let checksum = crc32c::crc32c(PAYLOAD);
        for id in [
            b"\xeea0".as_slice(),
            b"\xeea1",
            b"\xee\x80a",
            b"\xee\x80a\0",
            b"\xee\x80a\0\xff",
            b"\xee\x81",
            b"\xee\xff\0",
            b"\xee\xffmissing\0",
        ] {
            engine
                .update(
                    id,
                    &mut UpdateReq {
                        inline_chunk: true,
                        data: PAYLOAD.as_ptr() as _,
                        length: PAYLOAD.len() as _,
                        checksum,
                        chain_ver: 7,
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        type QueryCase = (&'static [u8], &'static [u8], u64, &'static [&'static [u8]]);
        const CASES: &[QueryCase] = &[
            (b"\xee\x80", b"\xee\x82", 2, &[b"\xee\x80a", b"\xee\x80a\0"]),
            (
                b"\xee\x80",
                b"\xee\x82",
                u64::MAX,
                &[
                    b"\xee\x80a",
                    b"\xee\x80a\0",
                    b"\xee\x80a\0\xff",
                    b"\xee\x81",
                ],
            ),
            (b"\xee\x80a", b"\xee\x80a\0", 2, &[b"\xee\x80a"]),
            (b"\xee\xffmissing", b"\xee\xffmissing\0", 2, &[]),
            // The exclusive boundary does not include any new-region ID.
            (b"\xeea", b"\xee\x80", 10, &[b"\xeea1", b"\xeea0"]),
            (b"\xee\x80", b"\xee\x82", 0, &[]),
            (b"\xee\x82", b"\xee\x80", 10, &[]),
        ];
        let ranges: Vec<_> = CASES
            .iter()
            .map(|&(begin, end, max_count, _)| ffi::BatchQueryRange {
                begin,
                end,
                max_count,
            })
            .collect();
        ::cxx::let_cxx_string!(error = "");
        let result = engine.batch_query_raw_chunks(&ranges, error.as_mut());
        assert!(error.is_empty(), "{}", error.to_string_lossy());
        assert_eq!(result.range_count(), CASES.len());
        for (range_idx, &(begin, end, max_count, expected_ids)) in CASES.iter().enumerate() {
            let single = engine.query_raw_chunks(begin, end, max_count, error.as_mut());
            assert!(error.is_empty(), "{}", error.to_string_lossy());
            assert_eq!(single.vec, result.chunks[range_idx]);
            assert_eq!(result.range_len(range_idx), expected_ids.len());
            for (pos, id) in expected_ids.iter().enumerate() {
                assert_eq!(result.chunk_id(range_idx, pos), *id);
                let meta = result.chunk_meta(range_idx, pos);
                assert_eq!(meta.chain_ver, 7);
                assert_eq!(meta.len, PAYLOAD.len() as u32);
                assert_eq!(meta.checksum, checksum);
                assert_eq!(result.chunk_etag(range_idx, pos), checksum.to_le_bytes());
                assert_eq!(result.chunk_inline_data(range_idx, pos), PAYLOAD);
            }
        }

        for (begin, end) in [
            (b"\xeea".as_slice(), b"\xee\x80a".as_slice()),
            (b"\xee\x80".as_slice(), b"\xef\x81".as_slice()),
            (b"".as_slice(), b"\xee\x80".as_slice()),
        ] {
            for max_count in [0, 1] {
                error.as_mut().clear();
                let invalid = engine.query_raw_chunks(begin, end, max_count, error.as_mut());
                assert!(!error.is_empty());
                assert!(invalid.vec.is_empty());

                error.as_mut().clear();
                let mixed = [
                    ranges[0],
                    ffi::BatchQueryRange {
                        begin,
                        end,
                        max_count,
                    },
                ];
                let invalid = engine.batch_query_raw_chunks(&mixed, error.as_mut());
                assert!(!error.is_empty());
                assert_eq!(invalid.range_count(), 0);
            }
        }
    }

    #[test]
    fn raw_batch_query_mixes_ranges_and_exact_points() {
        const PAYLOAD: &[u8] = b"inline payload";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            ..Default::default()
        })
        .unwrap();
        let checksum = crc32c::crc32c(PAYLOAD);
        for chunk_id in [
            b"a0".as_slice(),
            b"a1",
            b"a2",
            b"b\0\xff",
            b"b\0\xff\0",
            b"missing\0",
        ] {
            engine
                .update(
                    chunk_id,
                    &mut UpdateReq {
                        inline_chunk: true,
                        data: PAYLOAD.as_ptr() as u64,
                        length: PAYLOAD.len() as u32,
                        checksum,
                        chain_ver: 7,
                        ..Default::default()
                    },
                )
                .unwrap();
        }

        let ranges = [
            ffi::BatchQueryRange {
                begin: b"a",
                end: b"b",
                max_count: 2,
            },
            // Storage RPCs request one extra result to detect pagination.
            ffi::BatchQueryRange {
                begin: b"a1",
                end: b"a1\0",
                max_count: 2,
            },
            // The exclusive endpoint exists, but the requested point does not.
            ffi::BatchQueryRange {
                begin: b"missing",
                end: b"missing\0",
                max_count: 2,
            },
            ffi::BatchQueryRange {
                begin: b"b\0\xff",
                end: b"b\0\xff\0",
                max_count: u64::MAX,
            },
            // A count limit of one still uses reverse order for a wider range.
            ffi::BatchQueryRange {
                begin: b"a",
                end: b"b",
                max_count: 1,
            },
            ffi::BatchQueryRange {
                begin: b"a0",
                end: b"a0\0",
                max_count: 1,
            },
            ffi::BatchQueryRange {
                begin: b"a1",
                end: b"a1\0",
                max_count: 0,
            },
        ];
        ::cxx::let_cxx_string!(error = "");
        let result = engine.batch_query_raw_chunks(&ranges, error.as_mut());
        assert!(error.is_empty(), "{}", error.to_string_lossy());

        let expected: [&[&[u8]]; 7] = [
            &[b"a2", b"a1"],
            &[b"a1"],
            &[],
            &[b"b\0\xff"],
            &[b"a2"],
            &[b"a0"],
            &[],
        ];
        assert_eq!(result.range_count(), ranges.len());
        assert_eq!(result.total_chunk_count(), 6);
        for (range_idx, expected_ids) in expected.iter().enumerate() {
            assert_eq!(result.range_len(range_idx), expected_ids.len());
            for (pos, expected_id) in expected_ids.iter().enumerate() {
                assert_eq!(result.chunk_id(range_idx, pos), *expected_id);
                let meta = result.chunk_meta(range_idx, pos);
                assert_eq!(meta.chain_ver, 7);
                assert_eq!(meta.len, PAYLOAD.len() as u32);
                assert_eq!(meta.checksum, checksum);
                assert_eq!(result.chunk_etag(range_idx, pos), checksum.to_le_bytes());
                assert_eq!(result.chunk_inline_data(range_idx, pos), PAYLOAD);
                assert!(!result.chunk_uncommitted(range_idx, pos));
            }
        }
    }
}

#[cfg(test)]
mod sync_page_tests {
    use super::*;

    #[test]
    fn sync_boundary_roundtrip_and_validation() {
        for boundary in [
            SyncChunkBoundary::Start,
            SyncChunkBoundary::ChunkId([].as_slice().into()),
            SyncChunkBoundary::ChunkId([0xff, 0x00, 0xff].as_slice().into()),
            SyncChunkBoundary::End,
        ] {
            let raw = ffi::RawSyncChunkBoundary::from(&boundary);
            assert_eq!(SyncChunkBoundary::try_from(&raw).unwrap(), boundary);
        }

        for kind in [
            ffi::RawSyncChunkBoundaryKind::Start,
            ffi::RawSyncChunkBoundaryKind::End,
            ffi::RawSyncChunkBoundaryKind { repr: 0xff },
        ] {
            let raw = ffi::RawSyncChunkBoundary {
                kind,
                chunk_id: vec![0],
            };
            assert!(matches!(
                SyncChunkBoundary::try_from(&raw),
                Err(Error::InvalidArg(_))
            ));
        }
        let unknown = ffi::RawSyncChunkBoundary {
            kind: ffi::RawSyncChunkBoundaryKind { repr: 3 },
            chunk_id: Vec::new(),
        };
        assert!(matches!(
            SyncChunkBoundary::try_from(&unknown),
            Err(Error::InvalidArg(_))
        ));
    }

    #[test]
    fn raw_sync_page_accessors_preserve_fields_and_owned_cursor() {
        let page = RawSyncChunkPage(SyncChunkPage {
            entries: vec![(
                [0xff, 0x00].as_slice().into(),
                SyncChunkMeta {
                    chain_ver: 11,
                    chunk_ver: 22,
                    checksum: 0x1234_5678,
                    uncommitted: true,
                },
            )],
            covered_end: SyncChunkBoundary::ChunkId([0x00, 0xff].as_slice().into()),
            reached_upper_bound: false,
        });
        assert_eq!(page.len(), 1);
        assert_eq!(page.chunk_id(0), &[0xff, 0x00]);
        assert_eq!(
            page.chunk_meta(0),
            ffi::RawSyncChunkMeta {
                chain_ver: 11,
                chunk_ver: 22,
                checksum: 0x1234_5678,
                uncommitted: true,
            }
        );
        assert!(!page.reached_upper_bound());
        let cursor = page.covered_end();
        drop(page);
        assert_eq!(cursor.kind, ffi::RawSyncChunkBoundaryKind::ChunkId);
        assert_eq!(cursor.chunk_id, &[0x00, 0xff]);
    }

    #[test]
    fn raw_sync_page_query_reports_errors_and_paginates() {
        const PAYLOAD: &[u8] = b"x";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&EngineConfig {
            path: dir.path().into(),
            create: true,
            prefix_len: 1,
            ..Default::default()
        })
        .unwrap();
        let begin = ffi::RawSyncChunkBoundary::from(&SyncChunkBoundary::Start);
        let end = ffi::RawSyncChunkBoundary::from(&SyncChunkBoundary::End);
        ::cxx::let_cxx_string!(error = "stale error");

        let invalid = engine.query_raw_sync_chunk_page(&[0x70], &begin, &end, 0, error.as_mut());
        assert!(!error.is_empty());
        assert_eq!(invalid.len(), 0);
        assert!(!invalid.reached_upper_bound());

        let invalid_boundary = ffi::RawSyncChunkBoundary {
            kind: ffi::RawSyncChunkBoundaryKind { repr: 42 },
            chunk_id: Vec::new(),
        };
        let invalid =
            engine.query_raw_sync_chunk_page(&[0x70], &invalid_boundary, &end, 1, error.as_mut());
        assert!(error.to_str().unwrap().contains("boundary kind"));
        assert!(!invalid.reached_upper_bound());

        for suffix in [0xff, 0x00] {
            engine
                .update(
                    &[0x70, suffix],
                    &mut UpdateReq {
                        inline_chunk: true,
                        data: PAYLOAD.as_ptr() as u64,
                        length: PAYLOAD.len() as u32,
                        without_checksum: true,
                        chain_ver: 4,
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let writing = engine
            .update_chunk(
                &[0x70, 0xff, 0x00],
                &mut UpdateReq {
                    inline_chunk: true,
                    data: PAYLOAD.as_ptr() as u64,
                    length: PAYLOAD.len() as u32,
                    without_checksum: true,
                    chain_ver: 5,
                    ..Default::default()
                },
            )
            .unwrap();
        engine
            .persist_chunks(&[&writing], false, &mut Default::default())
            .unwrap();

        let page = engine.query_raw_sync_chunk_page(&[0x70], &begin, &end, 1, error.as_mut());
        assert!(error.is_empty());
        assert_eq!(page.len(), 2);
        assert_eq!(page.chunk_id(0), &[0xff]);
        assert_eq!(page.chunk_meta(0).chain_ver, 4);
        assert!(!page.chunk_meta(0).uncommitted);
        assert_eq!(page.chunk_id(1), &[0xff, 0x00]);
        assert_eq!(page.chunk_meta(1).chain_ver, 5);
        assert!(page.chunk_meta(1).uncommitted);
        assert!(!page.reached_upper_bound());
        let cursor = page.covered_end();
        drop(page);

        let page = engine.query_raw_sync_chunk_page(&[0x70], &cursor, &end, 1, error.as_mut());
        assert!(error.is_empty());
        assert_eq!(page.len(), 1);
        assert_eq!(page.chunk_id(0), &[0x00]);
        assert!(page.reached_upper_bound());
        assert_eq!(page.covered_end(), end);

        let mut corrupt = RocksDB::new_write_batch();
        corrupt.put(MetaKey::chunk_meta_key(&[0x70, 0xff], 1), [0xff]);
        engine.meta_store.write(corrupt, false).unwrap();
        let page = engine.query_raw_sync_chunk_page(&[0x70], &begin, &end, 1, error.as_mut());
        assert!(error.to_str().unwrap().contains("SerializationError"));
        assert_eq!(page.len(), 0);
        assert!(!page.reached_upper_bound());
    }
}
