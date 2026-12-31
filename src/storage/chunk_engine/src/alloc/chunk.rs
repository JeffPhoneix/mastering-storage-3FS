use super::super::*;
use crate::cxx::ffi;
use std::cell::RefCell;
use std::io::IoSlice;
use std::sync::{Arc, LazyLock};

// 一个逻辑块版本同时持有元数据和各物理槽的引用，读者持有期间位置不能复用。
pub struct Chunk {
    // 保存逻辑长度、校验值及有序布局，首个位置直接存放在这里。
    meta: ChunkMeta,
    // 首槽所属尺寸档的分配器也持有底层文件，内联块以空位置跳过引用计数。
    allocator: Arc<Allocator>,
    // 从完整块键得到的进程内指纹，克隆和迁移时沿用同一归属。
    owner: ChunkOwner,
    // 顺序对应元数据中的附加位置，每个槽都可使用不同尺寸档的分配器。
    additional_blocks: Vec<ChunkBlock>,
}

// 追加槽单独管理生命周期，多个版本可同时持有同一个物理位置。
/// An independently pinned physical allocation. Metadata versions may share blocks,
/// but each block is released only after its last reader/writer and committed owner.
struct ChunkBlock {
    // 记录本次持有的物理槽，迁移时与替换块交换。
    pos: Position,
    // 保留该槽对应的文件和分配状态，释放时必须回到原尺寸档。
    allocator: Arc<Allocator>,
    // 归还引用时用原所有者指纹检查是否误释放其他块的位置。
    owner: ChunkOwner,
}

// 让附加槽随容器销毁或构造中途失败自动归还引用。
impl Drop for ChunkBlock {
    // 每个槽对象只归还自己取得的一次持有。
    fn drop(&mut self) {
        // 底层在分配锁内扣减计数，仅无提交归属且无人持有时清位。
        self.allocator.dereference(self.pos, self.owner);
    }
}

// 共享同一个块快照只增加 Arc 强引用，不逐槽增加分配器计数。
pub type ChunkArc = Arc<Chunk>;

// 首次使用时建立全局只读零缓冲，供空洞和容量尾部共用。
static ZERO: LazyLock<AlignedBuffer> = LazyLock::new(|| {
    // 按最大块容量申请对齐空间，使单次填充能覆盖整个槽。
    let mut vec = create_aligned_vec(CHUNK_SIZE_ULTRA);
    // 初始化后只暴露不可变切片，多个写入可以同时借用。
    vec.fill(0);
    vec
});

// 从零缓冲借用指定字节数，调用者须把范围限制在最大容量内。
fn zero_padding(len: usize) -> &'static [u8] {
    &ZERO[..len]
}

// 给更新期间读取旧数据的错误标注来源，便于存储层区分读失败和写失败。
fn record_update_read_error<T>(result: Result<T>, req: &mut UpdateReq) -> Result<T> {
    // 成功值直接透传，只有错误路径需要修改请求输出。
    result.map_err(|error| {
        // 只给底层 I/O 错误分类，参数错误等保留原有诊断。
        if matches!(error, Error::IoError(_)) {
            // 将旧数据读取来源写回跨语言请求，原错误仍向上传播。
            req.out_io_error_source = UpdateIoErrorSource::StoredDataRead as u8;
        }
        error
    })
}

// 在同一逻辑布局上实现版本更新、数据迁移和跨槽读写。
impl Chunk {
    // 各线程复用独立的对齐暂存区，借用期间不能在本线程再次可变借用。
    thread_local! {
        static BUFFER: RefCell<AlignedBuffer> = RefCell::new(create_aligned_vec(CHUNK_SIZE_ULTRA));
    }

    // 接管调用方已取得的首槽引用，其他槽须在发布块之前另行挂接。
    pub(crate) fn new(meta: ChunkMeta, allocator: Arc<Allocator>, owner: ChunkOwner) -> Self {
        Self {
            meta,
            allocator,
            owner,
            // 从空的附加引用列表开始，避免把元数据中的位置误当作已取得引用。
            additional_blocks: Vec::new(),
        }
    }

    // 为已有布局补上一份附加槽持有，调用方负责元数据中的位置顺序。
    pub(crate) fn add_referenced_block(
        &mut self,
        pos: Position,
        allocator: Arc<Allocator>,
        kind: ReferenceKind,
    ) -> Result<()> {
        // 先按来源检查占用和归属，失败时不能构造会在析构时扣数的对象。
        allocator.reference_position(self.owner, pos, kind)?;
        // 把已取得的引用和对应尺寸档一起移交给块的附加列表。
        self.additional_blocks.push(ChunkBlock {
            pos,
            allocator,
            owner: self.owner,
        });
        Ok(())
    }

    // 按逻辑字节顺序遍历实际持有的槽，让不同尺寸的槽各自找到正确文件。
    fn blocks(&self) -> impl Iterator<Item = (Position, &Arc<Allocator>)> {
        // 首槽由块本身管理，排在所有附加槽之前。
        std::iter::once((self.meta.pos, &self.allocator))
            // 跳过内联块的空位置，避免将元数据内容当作文件地址。
            .filter(|(pos, _)| !pos.is_null())
            // 接续各附加槽的物理位置及分配器，顺序决定跨槽偏移。
            .chain(
                self.additional_blocks
                    .iter()
                    .map(|block| (block.pos, &block.allocator)),
            )
    }

    // 取得版本之间共享的所有者指纹，供发布和释放位置时核对。
    /// Owner fingerprint, independent of metadata versions and LRU residency.
    pub fn owner(&self) -> ChunkOwner {
        self.owner
    }

    // 借用本版本元数据，读取布局无需克隆任何槽位引用。
    pub fn meta(&self) -> &ChunkMeta {
        &self.meta
    }

    // 首位置为空表示数据走内联路径，不可发起普通磁盘读写。
    pub fn is_inline(&self) -> bool {
        self.meta.is_inline()
    }

    // 汇总元数据中各槽的字节容量，包含逻辑末尾以外的预留区域。
    pub fn capacity(&self) -> u32 {
        self.meta.capacity()
    }

    // 数据更新完成后填入版本、请求身份和时间信息，供待提交记录使用。
    pub fn update_meta(
        &mut self,
        req: &UpdateReq,
        is_remove: bool,
        old_access_timestamp: AccessTimestamp,
    ) {
        // update_chunk 已把 out_commit_ver 从旧基线改为候选版本号，此时尚未提交。
        self.meta.chunk_ver = req.out_commit_ver;
        self.meta.chain_ver = req.chain_ver;
        // 同时记录请求号和客户端标识的两部分，供识别重复请求。
        self.meta.last_request_id = req.last_request_id;
        self.meta.last_client_low = req.last_client_low;
        self.meta.last_client_high = req.last_client_high;
        // 调用方未指定标签时，从更新后的整块校验值派生默认标签。
        if req.desired_tag.is_empty() {
            // 按小端字节序构造标签，保持跨平台表示一致。
            self.meta.etag = ETag::from(self.meta.checksum.to_le_bytes().as_slice());
        } else {
            // 显式标签优先，内容校验值仍独立保存在元数据中。
            self.meta.etag = req.desired_tag.into();
        }
        // 数据写完只产生候选版本，正式提交时才清除此标志。
        self.meta.uncommitted = true;
        // 删除请求沿用已有时间字段，无需把删除记作一次内容访问。
        if !is_remove {
            // 内容更新时间取 Unix 纪元以来的微秒数，下方两个访问时间分量以秒计。
            self.meta.timestamp = ChunkMeta::now();
            // 非零输入携带调用方指定的两个访问时间分量。
            let new_ts = if req.access_timestamp != 0 {
                // 解包请求中的整数，保留两个分量各自的值。
                AccessTimestamp::from_u64(req.access_timestamp)
            } else {
                // 零值表示未指定，两个分量取同一次采样的当前秒数。
                let now_secs = AccessTimestamp::now_secs();
                AccessTimestamp::new(now_secs, now_secs)
            };
            // Take the component-wise max of the old chunk's access_timestamp and
            // the new value so that neither primary_ts nor secondary_ts ever goes
            // backward.  For new chunks old_access_timestamp is default (0).
            // 分别保留旧值与新值中的较大者，避免一个分量增长掩盖另一个回退。
            self.meta.access_timestamp = old_access_timestamp.component_max(new_ts);
        }
    }

    // 访问统计更新路径直接接收调用方算好的时间和次数。
    pub fn update_access_timestamp(
        &mut self,
        access_timestamp: AccessTimestamp,
        access_count: u32,
    ) {
        // 覆盖两个统计字段，此处不再取最大值或累加次数。
        self.meta.access_timestamp = access_timestamp;
        self.meta.access_count = access_count;
    }

    // 恢复待提交记录时按当前链版本重设元数据。
    pub fn set_chain_ver(&mut self, chain_ver: u32) {
        self.meta.chain_ver = chain_ver;
    }

    // 只改变当前版本的内存标记，数据库写入成功后才发布物理位置。
    pub fn set_committed(&mut self) {
        self.meta.uncommitted = false;
    }

    // 迁移整块时不限制源组，调用者也无需接收写入字节统计。
    /// Copy a disk chunk to new positions. Inline chunks have no disk data to relocate.
    pub fn copy_chunk(&self, allocators: &Allocators) -> Result<Chunk> {
        // 传入临时计数器复用带统计的迁移实现。
        self.copy_chunk_with_write_bytes(allocators, None, &mut 0)
    }

    // 迁移按整槽累计尝试写入的字节数，复制后若缓存对象已变，引擎会放弃副本但保留计数。
    pub(crate) fn copy_chunk_with_write_bytes(
        &self,
        allocators: &Allocators,
        source_group: Option<GroupId>,
        write_bytes: &mut u64,
    ) -> Result<Chunk> {
        // 内联数据没有可迁出的文件位置，直接拒绝磁盘迁移。
        if self.is_inline() {
            return Err(Error::InvalidArg(
                "cannot relocate an inline chunk to a disk position".into(),
            ));
        }
        // A 64 KiB tail is added by the fixed-size growth path (and by the
        // first legacy doubling). Preserve the layout for future small writes.
        // 只看最后一个附加槽是否为 64 KiB，传统模式从 64 KiB 首次翻倍后也走逐槽迁移。
        if self
            .additional_blocks
            .last()
            .is_some_and(|block| block.pos.chunk_size() == CHUNK_SIZE_SMALL)
        {
            // 逐槽路径可只搬指定源组，其余位置与原版本共享。
            return self.copy_extents(source_group, write_bytes);
        }

        // 1. allocate new chunk.
        // 其余布局按原总容量合并为一个新槽，即使指定了源组也会复制整块。
        let mut new_chunk =
            allocators.allocate_exact(self.owner, Size::from(self.capacity()), true)?;

        // 2. copy meta.
        // 继承版本和校验信息，用单一新位置替代旧布局。
        new_chunk.meta = ChunkMeta {
            pos: new_chunk.meta.pos,
            // 清空附加位置，否则容量和后续偏移会重复计入旧槽。
            additional_positions: Default::default(),
            ..self.meta.clone()
        };

        // 3. copy data + zero-fill tail in a single pwrite so the full slot
        //    is in written-extent state (eliminates unwritten extents).
        // 以实际分配容量确定整槽写入终点。
        let capacity = new_chunk.capacity() as usize;
        // 在当前线程暂存完整数据，读写失败时新块随错误返回而释放。
        Self::BUFFER.with(|v| {
            let mut vec = v.borrow_mut();
            // 将读取长度上取整至对齐边界，逻辑长度保持不变。
            let len = self.meta.len.next_multiple_of(ALIGN_SIZE.into()) as usize;
            // 从旧布局起点跨槽读取，允许底层在满足对齐条件时使用直接 I/O。
            self.pread(&mut vec[..len], 0, false)?;
            // Zero-fill from data end to capacity.
            // 只清零对齐读取终点之后的容量，末页中的对齐字节随原数据复制。
            vec[len..capacity].fill(0);
            let buf = &vec[..capacity];
            // 在发起写入前计入整槽字节数，失败时该计数也可能已经增加。
            *write_bytes += buf.len() as u64;
            // 整槽写入成功才返回候选块，原元数据映射尚未切换。
            new_chunk.pwrite(buf, 0, false)
        })?;

        Ok(new_chunk)
    }

    // 先克隆所有槽位引用，再逐一替换需要搬迁的位置。
    fn copy_extents(&self, source_group: Option<GroupId>, write_bytes: &mut u64) -> Result<Chunk> {
        // 克隆使未迁移的槽仍受保护，中途失败也能统一释放已取得的引用。
        let mut new_chunk = self.clone();
        // 各轮复用同一暂存区，每次只需容纳当前物理槽。
        Self::BUFFER.with(|buffer| {
            let mut buffer = buffer.borrow_mut();
            // 记录当前槽在逻辑布局中的字节起点。
            let mut offset = 0;
            // 枚举首槽和各附加槽，下标同时决定替换哪一份位置记录。
            for (index, (pos, allocator)) in self.blocks().enumerate() {
                // 从本槽尺寸取得物理写入长度，末槽有效数据可能更短。
                let capacity = pos.chunk_size().0 as usize;
                // 用剩余逻辑长度限制复制范围，完全位于尾部的预留槽有效长度为零。
                let len = (self.meta.len as usize)
                    .saturating_sub(offset)
                    .min(capacity);
                // 即使当前槽无需搬迁，下一轮也必须按完整槽宽推进。
                offset += capacity;
                // 指定源组时只迁出匹配位置，其他槽保留克隆取得的引用。
                if source_group.is_some_and(|group| pos.group_id() != group) {
                    continue;
                }
                // 从同一尺寸档申请替换槽，后面只需交换位置即可转交引用。
                let mut replacement = allocator.allocate(self.owner, true)?;
                // 暂存区截到当前槽容量，避免写入上一轮更大槽的残留内容。
                let buf = &mut buffer[..capacity];
                // 完全空闲的逻辑尾槽不读旧数据，直接写零初始化。
                if len != 0 {
                    // 读取向上对齐，随后以真实有效长度为界清零。
                    let aligned_len = len.next_multiple_of(ALIGN_SIZE.into());
                    // 偏移零相对当前槽，文件内的起始字节由 pos 决定。
                    allocator
                        .clusters
                        .pread(pos, &mut buf[..aligned_len], 0, false)?;
                }
                // 清掉末页填充和其余预留空间，避免带入旧槽尾部字节。
                buf[len..].fill(0);
                // 按整槽计入尝试写入量，成功写完后才交换引用。
                *write_bytes += capacity as u64;
                // 写入失败会释放临时槽并放弃新布局，原块仍持有旧槽。
                replacement.pwrite(buf, 0, false)?;

                // The slots share an allocator. Transfer the new reference to
                // the layout and let replacement drop the superseded reference.
                // 首槽由元数据直接持有，交换后临时对象负责归还旧槽引用。
                if index == 0 {
                    std::mem::swap(&mut new_chunk.meta.pos, &mut replacement.meta.pos);
                } else {
                    // 附加数组不含首槽，逻辑下标减一后先更新可持久化的位置。
                    new_chunk.meta.additional_positions[index - 1] = replacement.meta.pos;
                    // 同步换入实际持有的槽位，临时块析构时扣减被替换位置的引用。
                    std::mem::swap(
                        &mut new_chunk.additional_blocks[index - 1].pos,
                        &mut replacement.meta.pos,
                    );
                }
            }
            Result::Ok(())
        })?;
        Ok(new_chunk)
    }

    // 为覆盖、缩短或整块替换构造独立版本，使旧读者仍可访问原字节。
    pub fn copy_on_write(
        &self,
        data: &[u8],
        req: &mut UpdateReq,
        allow_to_allocate: bool,
        allocators: &Allocators,
    ) -> Result<Chunk> {
        // 请求偏移以逻辑块起点为零，校验值对应传入数据。
        let offset = req.offset;
        let checksum = req.checksum;
        // 同步和整块替换都不保留旧内容，普通局部更新才需要合并。
        let is_syncing = req.is_syncing;
        let is_put = req.is_put;
        // 为真时要求走普通文件描述符，否则底层还会检查对齐条件。
        let use_normal_fd = req.use_normal_fd;
        // 只有普通无数据截短才舍弃旧尾部，扩展请求不能走缩短分支。
        let is_shrinking_truncate = !is_syncing
            && !is_put
            && req.is_truncate
            && !req.is_extend
            && data.is_empty()
            && offset < self.meta.len;

        // 1. allocate new chunk.
        // For syncing or put (replace) writes, the chunk length is determined entirely
        // by the current write; old content is not preserved.
        // 替换后长度取本次写入终点，update_chunk 已拒绝非零偏移的同步请求，Put 可留出零前缀。
        let new_len = if is_syncing || is_put {
            offset + data.len() as u32
        // 截短后的前缀独占新位置，后续追加不会覆盖旧读者的尾部。
        } else if is_shrinking_truncate {
            // Keep only the requested prefix in a new position so later appends
            // cannot overwrite data still needed by readers of the old version.
            offset
        } else {
            // 普通覆盖保留未触及的旧后缀，写过原末尾时才增加长度。
            std::cmp::max(self.meta.len, offset + data.len() as u32)
        };
        // 单独计量分配阶段，后续读写耗时从分配结束开始计算。
        let begin = std::time::Instant::now();
        // Replacement capacity depends only on the resulting logical length.
        // Append growth is handled separately by retaining and adding extents.
        // 根据新逻辑长度选档，原布局的剩余容量不参与选择。
        let mut new_chunk = if req.exact_chunk_size {
            // 精确档将长度向上对齐到 4 KiB，最小分配容量为 32 KiB。
            allocators.allocate_exact(self.owner, Size::from(new_len), allow_to_allocate)?
        } else {
            // 常规档向上取二次幂，禁止扩组且新长度不超过 256 KiB 时，首档分配失败可改试一次 512 KiB 档。
            allocators.allocate(self.owner, Size::from(new_len), allow_to_allocate)?
        };
        // 记录成功分配的结束时刻，用微秒回填本次分配耗时。
        let begin2 = std::time::Instant::now();
        let latency = begin2.duration_since(begin).as_micros() as _;
        // 此次整体替换只记录一次分配和一次写时复制。
        req.allocate_times = 1;
        req.allocate_latency = latency;
        req.copy_on_write_times = 1;

        // 2. write data.
        // All paths assemble a full-capacity buffer and write it in a single
        // pwrite so that the entire slot is in written-extent state (no unwritten
        // extents, which lets the filesystem merge extents and reduce metadata).
        // 后续整槽写以实际容量为界，校验只覆盖新逻辑长度。
        let capacity = new_chunk.capacity() as usize;
        // 整体替换或从零完整覆盖时无需读取任何旧字节。
        let skip_read =
            is_syncing || is_put || (offset == 0 && data.len() >= self.meta.len as usize);
        // 对齐暂存区同时容纳保留的旧内容、新数据和容量填充。
        Self::BUFFER.with(|v| {
            let mut vec = v.borrow_mut();
            // 需要合并旧数据时，先独立检查收到的写入内容。
            if !skip_read {
                // 仅对传入切片计算校验值，避免把保留的旧字节算入请求校验。
                let crc32c = crc_fast::crc32_iscsi(data);
                // 输入不符时尚未读取旧块，记录来源并放弃新分配。
                if checksum != crc32c {
                    // 存储层依据来源区分写入数据异常和旧数据损坏。
                    req.out_checksum_mismatch_source =
                        ChecksumMismatchSource::IncomingWrite as u8;
                    // 同时返回请求期望值和本地计算值供错误事件使用。
                    req.out_checksum_mismatch_expected = checksum;
                    req.out_checksum_mismatch_actual = crc32c;
                    return Err(Error::ChecksumMismatch(format!(
                        "checksum mismatch in copy_on_write: calculated={:08X}, provided={:08X}",
                        crc32c, checksum
                    )));
                }

                // aligned read.
                // 按旧逻辑长度对齐读取，即使截短也要校验完整旧版本。
                let len = self.meta.len.next_multiple_of(ALIGN_SIZE.into());
                let begin = std::time::Instant::now();
                // 从旧布局读到暂存区，跨多个槽时由块内读取路径拆分。
                let read_result = self.pread(&mut vec[..len as usize], 0, use_normal_fd);
                // 旧数据读取失败先标注来源，再退出并释放候选块。
                record_update_read_error(read_result, req)?;
                let latency = std::time::Instant::now().duration_since(begin).as_micros() as u64;
                // 空读不增加普通读统计，非空按涉及的槽数计次。
                if len != 0 {
                    // 统计物理槽访问次数，底层短读重试不单独计数。
                    req.pread_times += self.io_count(0, len as usize);
                    req.pread_latency += latency;
                }
                // 单列写时复制读放大，字节数包含对齐填充。
                req.copy_on_write_read_times = self.io_count(0, len as usize);
                req.copy_on_write_read_bytes = len as u64;
                req.copy_on_write_read_latency = latency;

                // Verify old chunk data integrity before merging.
                // 整块校验只覆盖原逻辑内容，忽略最后一页的填充。
                let old_crc32c = crc_fast::crc32_iscsi(&vec[..self.meta.len as usize]);
                // 旧数据已损坏时停止合并，避免为损坏字节重新生成有效校验。
                if old_crc32c != self.meta.checksum {
                    // 将异常归为已存数据读取，便于上层报告读校验失败。
                    req.out_checksum_mismatch_source =
                        ChecksumMismatchSource::StoredDataRead as u8;
                    // 以原元数据为期望值记录这次读回的实际校验值。
                    req.out_checksum_mismatch_expected = self.meta.checksum;
                    req.out_checksum_mismatch_actual = old_crc32c;
                    return Err(Error::ChecksumMismatch(format!(
                        "copy_on_write: old chunk checksum mismatch: calculated={:08X}, stored={:08X}",
                        old_crc32c, self.meta.checksum
                    )));
                }
            }

            // 从零完整替换时暂存区不需要保留任何前缀。
            if skip_read && offset == 0 {
                // Fast path: data starts at 0 and fully replaces old content.
                // Assemble data + zero tail into buffer and write the full capacity.
                // 复制全部有效数据，并将剩余容量初始化为零。
                vec[..data.len()].copy_from_slice(data);
                vec[data.len()..capacity].fill(0);
                let begin = std::time::Instant::now();
                // 一次写出整个新槽，返回成功后仍需完成输入校验。
                new_chunk.pwrite(&vec[..capacity], 0, use_normal_fd)?;
                let latency = std::time::Instant::now().duration_since(begin).as_micros() as u64;
                // 此路径只写一个替换槽，耗时以微秒计入请求。
                req.pwrite_times += 1;
                req.pwrite_latency += latency;
            } else {
                // 跳过旧读但写入不从零开始时，前缀不能沿用暂存区原值。
                if skip_read {
                    // For put/syncing: zero-fill everything before offset since
                    // we didn't read old data.
                    // 仅当偏移非零时才需要初始化前缀。
                    if offset > 0 {
                        vec[..offset as usize].fill(0);
                    }
                // 保留旧数据且写点越过旧末尾时，只补齐中间空洞。
                } else if self.meta.len < offset {
                    vec[self.meta.len as usize..offset as usize].fill(0);
                }
                // 用传入内容覆盖指定范围，未触及且仍有效的旧后缀保持不变。
                vec[offset as usize..][..data.len()].copy_from_slice(data);
                // Clear the capacity tail, including any data discarded by truncate.
                // 从新逻辑末尾清零到容量末尾，截掉的旧数据也在此清除。
                vec[new_len as usize..capacity].fill(0);
                let begin = std::time::Instant::now();
                // 把合并结果与预留区一起写入独立位置。
                new_chunk.pwrite(&vec[..capacity], 0, use_normal_fd)?;
                let latency = std::time::Instant::now().duration_since(begin).as_micros() as u64;
                // 只有写入成功才累计写次数及本次调用耗时。
                req.pwrite_times += 1;
                req.pwrite_latency += latency;
            };

            // 从零整块替换时，输入切片本身就是完整的新逻辑内容。
            if skip_read && offset == 0 {
                // 记录可直接使用输入的路径，实际校验仍由下方重新计算。
                req.checksum_reuse = 1;
                // 一并更新长度、整块校验和分片校验，不包含物理填充。
                new_chunk.meta.update_checksums_for_rewrite(data);
                // 此处写入已经完成，校验失败仍会丢弃未提交的新位置。
                if checksum != new_chunk.meta.checksum {
                    // 将差异标为输入异常，并回填期望值和新块的实际校验值。
                    req.out_checksum_mismatch_source =
                        ChecksumMismatchSource::IncomingWrite as u8;
                    req.out_checksum_mismatch_expected = checksum;
                    req.out_checksum_mismatch_actual = new_chunk.meta.checksum;
                    return Err(Error::ChecksumMismatch(format!(
                        "checksum mismatch in copy_on_write: calculated={:08X}, provided={:08X}",
                        new_chunk.meta.checksum, checksum
                    )));
                }
            } else {
                // Either we read old data (!skip_read) and merged in-buffer,
                // or skip_read with offset > 0 (e.g. is_put with offset) where
                // the full content (zeros + data) is in the buffer.
                // 合并旧数据时已校验输入，非零偏移的 Put 则只重算补零后的整块和分片校验，不与请求值比较。
                req.checksum_recalculate = 1;
                // 只取新逻辑长度以内的字节，忽略容量尾部。
                new_chunk
                    .meta
                    .update_checksums_for_rewrite(&vec[..new_len as usize]);
            }
            Result::Ok(())
        })?;
        // 汇总分配完成后的读、写和校验耗时，失败路径不会执行到这里。
        let latency = std::time::Instant::now().duration_since(begin2).as_micros() as u64;
        req.copy_on_write_latency = latency;

        // 返回尚待引擎填写版本信息并提交的独立块。
        Ok(new_chunk)
    }

    // 给旧块副本追加或扩展新块的首槽时，先领齐所需的附加槽再写数据。
    /// Grow a chunk without copying any existing data.
    /// All allocations are pinned before writing, so errors release only new blocks.
    pub fn append_growing(
        &mut self,
        data: &[u8],
        req: &mut UpdateReq,
        allocators: &Allocators,
        allow_to_allocate: bool,
    ) -> Result<()> {
        // 以请求声明的字节数计算写入终点，溢出或超过最大块容量均拒绝。
        let new_len = req
            .offset
            .checked_add(req.length)
            .filter(|len| *len as u64 <= CHUNK_SIZE_ULTRA.0)
            .ok_or_else(|| Error::InvalidArg("chunk length exceeds maximum capacity".into()))?;
        // 保存原容量以判断本次追加是否需要初始化新分配的尾部。
        let old_capacity = self.capacity();
        let mut capacity = old_capacity;
        // 固定分片开关仅在未启用精确尺寸时生效。
        let use_64kib_extents = req.uses_64kib_extents();
        // 每轮追加一个槽，直到总容量能容纳本次写入终点。
        while capacity < new_len {
            // 固定模式每次加一个小槽，传统模式按当前总容量选择增长档。
            let size = if use_64kib_extents {
                CHUNK_SIZE_SMALL
            } else {
                Size::from(capacity)
            };
            // 从选档开始计量本轮分配开销。
            let begin = std::time::Instant::now();
            // Allocate from the selected size class without the oversized fallback.
            // 直接选用对应尺寸的分配器，避免空间不足时换成更大档破坏布局。
            let block = allocators
                .select_by_size(size)?
                .allocate(self.owner, allow_to_allocate)?;
            // 每取得一个新槽累加一次分配及其微秒耗时。
            req.allocate_times += 1;
            req.allocate_latency += begin.elapsed().as_micros() as u64;
            // 按实际容量推进，再将临时块的引用交给候选布局。
            capacity += block.capacity();
            self.append_disk_block(block);
        }
        // Initialize newly allocated capacity, including its padding, in the same
        // writes as the append. Existing logical bytes are never copied.
        // 扩容时写满新尾槽，失败后引擎丢弃候选块并释放引用，已写入共享槽的字节不会回滚。
        self.safe_write_impl(data, req, capacity > old_capacity)
    }

    // 把单槽临时块移入当前布局，转交引用而不额外增加计数。
    fn append_disk_block(&mut self, mut block: Chunk) {
        // 限定传入对象只有首槽，避免转移时遗漏附加位置。
        debug_assert!(block.additional_blocks.is_empty());
        // 只接收同一所有者的磁盘位置，内联块没有可转移的槽。
        debug_assert!(block.owner == self.owner && !block.is_inline());
        // Transfer the allocation's reference to this layout.
        // 取走首位置并留下空哨兵，临时块析构时就不会再扣这次引用。
        let pos = std::mem::replace(&mut block.meta.pos, Position::null());
        // 元数据位置与实际持有对象按相同顺序追加。
        self.meta.additional_positions.push(pos);
        // 由新槽对象接管释放责任，并保留该尺寸档的分配器。
        self.additional_blocks.push(ChunkBlock {
            pos,
            allocator: block.allocator.clone(),
            owner: block.owner,
        });
    }

    // 按 64 KiB 重建布局，未改动且可安全共享的旧槽只增加引用。
    /// Replace only modified 64 KiB slots and slots that cannot be shared with
    /// the fixed-size layout. This also isolates a shortened partial last slot.
    pub(crate) fn rewrite_64kib_extents(
        &self,
        data: &[u8],
        req: &mut UpdateReq,
        allocators: &Allocators,
        allow_to_allocate: bool,
        pending_tail: Option<Position>,
    ) -> Result<Chunk> {
        // 从输入校验开始计量本次分片写时复制的总耗时。
        let begin = std::time::Instant::now();
        // 非空写入先校验传入数据，纯截断没有需要校验的负载。
        if !data.is_empty() {
            // 校验失败归为输入异常，此时尚未读旧数据或申请替换槽。
            Self::verify_rewrite_checksum(
                crc_fast::crc32_iscsi(data),
                req.checksum,
                ChecksumMismatchSource::IncomingWrite,
                req,
            )?;
        }

        // 将旧长度与写入偏移转换为切片使用的字节下标。
        let old_len = self.meta.len as usize;
        let offset = req.offset as usize;
        // 写入右端点不包含在覆盖范围内。
        let end = offset + data.len();
        // 纯截断直接采用目标偏移，普通更新不能丢掉未覆盖的旧后缀。
        let new_len = if req.is_truncate && !req.is_extend && data.is_empty() {
            offset
        } else {
            old_len.max(end)
        };
        // 保留范围最多延伸到新旧逻辑末尾中较早的一处。
        let kept_len = old_len.min(new_len);
        // 保留区非空且未被本次写入完全覆盖时才依赖旧内容。
        let needs_old_data = kept_len > 0 && (offset > 0 || end < kept_len);
        // 已有分片校验按逻辑分片索引，与物理槽大小无关。
        let old_checksums = self.meta.fragment_checksums.as_slice();
        // 需要旧字节但分片校验数量不匹配时，退回整块读取和校验。
        let read_all = needs_old_data && old_checksums.len() != old_len.div_ceil(FRAGMENT_SIZE);
        // 所有新分片均从固定小槽尺寸档申请，避免出现跨片的新槽。
        let allocator = allocators.select_by_size(CHUNK_SIZE_SMALL)?;
        // 构造可向前查看的旧槽迭代器，跟随新分片起点单向推进。
        let mut old_blocks = self
            .blocks()
            // 累加各槽实际容量，为每个旧位置附上逻辑字节起点。
            .scan(0, |offset, (pos, allocator)| {
                let start = *offset;
                // 下一槽起点取决于旧槽宽度，旧布局可能含有较大的合并槽。
                *offset += pos.chunk_size().0 as usize;
                Some((start, pos, allocator))
            })
            .peekable();

        // 在同一暂存区完成整块或逐片读取，出错时已组装的局部布局自动析构。
        let new_chunk = Self::BUFFER.with(|buffer| -> Result<Chunk> {
            let mut buffer = buffer.borrow_mut();
            // 旧校验表不完整时先验证整块，再从缓冲区分别取出各片。
            if read_all {
                // 对齐读覆盖末页，计算校验时只取旧逻辑长度。
                let len = old_len.next_multiple_of(ALIGN_SIZE.into());
                // 不指定单槽，让读取路径按旧布局拆分并记录读放大。
                self.read_for_64kib_rewrite(&mut buffer[..len], 0, None, req)?;
                // 用旧整块校验值验证缓冲内容，失败时不能继续生成新分片校验。
                Self::verify_rewrite_checksum(
                    crc_fast::crc32_iscsi(&buffer[..old_len]),
                    self.meta.checksum,
                    ChecksumMismatchSource::StoredDataRead,
                    req,
                )?;
            }

            // 第一轮产生首槽，后续轮次向同一个候选块追加位置。
            let mut new_chunk: Option<Chunk> = None;
            // 累积是否有非空重写片需要重算校验，最终按请求计一次。
            let mut recalculated = false;
            // 逐片覆盖新逻辑长度，即使长度为零也保留一个磁盘槽。
            for index in 0..new_len.div_ceil(FRAGMENT_SIZE).max(1) {
                // 起点以整片宽度推进，尾片的有效字节数可能不足一个槽。
                let start = index * FRAGMENT_SIZE;
                let fragment_len = (new_len - start).min(FRAGMENT_SIZE);
                // 超出旧末尾的新片没有旧字节，饱和减法避免下溢。
                let old_fragment_len = old_len.saturating_sub(start).min(FRAGMENT_SIZE);
                // 求写入范围与当前有效片段的交集，两端均为块内绝对偏移。
                let write_start = start.max(offset);
                let write_end = (start + fragment_len).min(end);
                // 两区间仅接触边界时没有字节需要覆盖。
                let has_write = write_start < write_end;

                // 跳过已完全落在本片之前的旧槽，跨越本片起点的大槽留待判断。
                while old_blocks.peek().is_some_and(|(block_start, pos, _)| {
                    block_start + pos.chunk_size().0 as usize <= start
                }) {
                    // 每轮只消费一个已结束的旧槽，避免错过后续可复用位置。
                    old_blocks.next();
                }
                // 查看当前旧槽而不消费，较大旧槽可能覆盖多个新片。
                let old_block = old_blocks
                    .peek()
                    .and_then(|&(block_start, pos, allocator)| {
                        // 起点和槽宽都与新片完全一致时才能单独引用或从槽首读取。
                        (block_start == start && pos.chunk_size() == CHUNK_SIZE_SMALL)
                            .then_some((pos, allocator))
                    });
                // 暂存区按逻辑起点分片，整块预读的数据可直接在原处修改。
                let scratch = &mut buffer[start..start + FRAGMENT_SIZE];
                // 仅复用未写入、非空且有效长度不变的小槽，缩短的尾片必须隔离。
                let reuse = old_block.filter(|(pos, _)| {
                    !has_write
                        && fragment_len != 0
                        && fragment_len == old_fragment_len
                        // 已提交块还有余量且写入表有同键记录时，排除已提交布局的末槽，即使记录已标记中止。
                        && Some(*pos) != pending_tail
                });
                // 满足共享条件时跳过新槽分配和磁盘写入。
                let (block, checksum) = if let Some((pos, allocator)) = reuse {
                    // 整块预读说明旧分片表不可靠，改用已验证的有效字节计算本片校验。
                    let checksum = if read_all {
                        crc_fast::crc32_iscsi(&scratch[..fragment_len])
                    } else {
                        // 旧表项数匹配时沿用该片校验值，共享槽的内容在这条路径上没有读回验证。
                        old_checksums[index]
                    };
                    // 仅用旧位置构造单槽元数据，长度和校验在拼装后统一填写。
                    let meta = ChunkMeta {
                        pos,
                        ..Default::default()
                    };
                    (
                        // 增加同一所有者的共享引用，旧版本释放后新版本仍可读取该槽。
                        allocator.reference_first(self.owner, meta, ReferenceKind::Shared)?,
                        checksum,
                    )
                } else {
                    // 新旧有效区重叠的字节才可能需要从旧版本保留。
                    let preserved = fragment_len.min(old_fragment_len);
                    // 没有写入或写入未覆盖整个重叠区时，需要保留原字节。
                    let keep_old = preserved > 0
                        && (!has_write || write_start > start || write_end < start + preserved);
                    // 尚未整块预读时，只为确实要保留旧内容的分片发起读取。
                    if keep_old && !read_all {
                        // 按旧片有效长度对齐，截短时也要读够原片才能验证旧校验。
                        let len = old_fragment_len.next_multiple_of(ALIGN_SIZE.into());
                        // 匹配独立小槽时直接读槽，否则按旧逻辑布局定位。
                        self.read_for_64kib_rewrite(&mut scratch[..len], start, old_block, req)?;
                        // 先校验完整旧片再改写，避免把损坏字节带入新版本。
                        Self::verify_rewrite_checksum(
                            crc_fast::crc32_iscsi(&scratch[..old_fragment_len]),
                            old_checksums[index],
                            ChecksumMismatchSource::StoredDataRead,
                            req,
                        )?;
                    }
                    // 有旧内容时从保留区之后清零，否则从片首初始化整个槽。
                    let zero_start = if keep_old { preserved } else { 0 };
                    // 同时清掉扩展空洞和有效尾部以外的填充。
                    scratch[zero_start..].fill(0);
                    // 交集非空才切片，避免用不相交区间计算相对下标。
                    if has_write {
                        // 目标下标相对片首，源下标相对请求起点，两者复制同样多的字节。
                        scratch[write_start - start..write_end - start]
                            .copy_from_slice(&data[write_start - offset..write_end - offset]);
                    }

                    // 仅对无法共享的分片计量新槽分配耗时。
                    let begin = std::time::Instant::now();
                    // 保持原所有者并遵守扩组开关，空间不足时放弃本次组装。
                    let block = allocator.allocate(self.owner, allow_to_allocate)?;
                    // 按成功领到的槽数累计分配次数及微秒耗时。
                    req.allocate_times += 1;
                    req.allocate_latency += begin.elapsed().as_micros() as u64;
                    // 单独计量整个固定槽的写入时间。
                    let begin = std::time::Instant::now();
                    // 写满包括零填充在内的物理槽，成功后才将它并入候选布局。
                    block.pwrite(scratch, 0, req.use_normal_fd)?;
                    // 每次成功写槽记录一次物理写和对应耗时。
                    req.pwrite_times += 1;
                    req.pwrite_latency += begin.elapsed().as_micros() as u64;
                    // 一旦有非空重写片就保留重算标志，后续共享片不能清除它。
                    recalculated |= fragment_len != 0;
                    // 物理写入覆盖整个槽，校验值仅覆盖有效字节。
                    (block, crc_fast::crc32_iscsi(&scratch[..fragment_len]))
                };

                // 将共享或新写出的单槽块按逻辑顺序拼成一个候选版本。
                let chunk = match &mut new_chunk {
                    Some(chunk) => {
                        // 已有首槽时转移本轮位置引用，随后更新同一份聚合元数据。
                        chunk.append_disk_block(block);
                        chunk
                    }
                    // 首轮直接接管单槽块作为结果，无需再次引用。
                    None => new_chunk.insert(block),
                };
                // 零长度布局虽保留首槽，却没有对应的有效分片校验。
                if fragment_len != 0 {
                    // 按逻辑顺序存储分片校验，供下次局部重写复用。
                    chunk.meta.fragment_checksums.push(checksum);
                    // 合并校验需要本片长度，完整片可用固定长度的专用算法。
                    chunk.meta.checksum = if fragment_len == FRAGMENT_SIZE {
                        crc32c_combine_full_fragment(chunk.meta.checksum, checksum)
                    } else {
                        // 末片按实际有效长度合并，不能把尾部填充算进整块校验。
                        crc32c_combine(chunk.meta.checksum, checksum, fragment_len)
                    };
                }
            }
            // 循环至少执行一次，因此即使截到零也已有首槽。
            let mut chunk = new_chunk.expect("disk layout has at least one extent");
            // 以请求推导的有效长度覆盖临时单槽的初始长度。
            chunk.meta.len = new_len as u32;
            // 整块预读或非空片重写都按一次请求记录重算。
            req.checksum_recalculate += u64::from(recalculated || read_all);
            // 有实际内容的布局才记录一次分片校验合并。
            req.checksum_combine += u64::from(new_len != 0);
            Ok(chunk)
        })?;
        // 全部分片组装成功后累计本次写时复制及总耗时。
        req.copy_on_write_times += 1;
        req.copy_on_write_latency += begin.elapsed().as_micros() as u64;
        Ok(new_chunk)
    }

    // 为分片重写统一读取旧数据，并同时维护总读量和写时复制读量。
    fn read_for_64kib_rewrite(
        &self,
        buffer: &mut [u8],
        offset: usize,
        block: Option<(Position, &Arc<Allocator>)>,
        req: &mut UpdateReq,
    ) -> Result<()> {
        // 计时覆盖定位和读取，错误路径在记账前返回。
        let begin = std::time::Instant::now();
        // 已定位独立小槽时从其物理起点读一次，忽略块内逻辑偏移。
        let (result, times) = if let Some((pos, allocator)) = block {
            (
                // 普通文件描述符开关透传到底层，对齐允许时才可能使用直接读取。
                allocator.clusters.pread(pos, buffer, 0, req.use_normal_fd),
                1,
            )
        } else {
            (
                // 无独立槽时按逻辑偏移跨槽读取，可覆盖整个旧版本。
                self.pread(buffer, offset as u32, req.use_normal_fd),
                // 以实际相交的物理槽数作为读次数。
                self.io_count(offset as u32, buffer.len()),
            )
        };
        // 底层读失败先回填错误来源，不能继续把缓冲区用于校验。
        record_update_read_error(result, req)?;
        // 本次成功读取的微秒耗时同时进入两类统计。
        let latency = begin.elapsed().as_micros() as u64;
        // 总读次数和耗时涵盖写时复制触发的旧数据读取。
        req.pread_times += times;
        req.pread_latency += latency;
        // 写时复制单列相同的读次数，并按对齐缓冲长度累计字节。
        req.copy_on_write_read_times += times;
        req.copy_on_write_read_bytes += buffer.len() as u64;
        req.copy_on_write_read_latency += latency;
        Ok(())
    }

    // 比较重写所用的校验值，统一向调用方报告来源和差异。
    pub(crate) fn verify_rewrite_checksum(
        actual: u32,
        expected: u32,
        source: ChecksumMismatchSource,
        req: &mut UpdateReq,
    ) -> Result<()> {
        // 只有校验不一致时才改写请求中的错误诊断字段。
        if actual != expected {
            // 调用处决定是输入还是旧数据异常，保留两侧数值供上层记录。
            req.out_checksum_mismatch_source = source as u8;
            req.out_checksum_mismatch_expected = expected;
            req.out_checksum_mismatch_actual = actual;
            // 立即终止当前重写，交由调用方释放已取得的候选槽。
            return Err(Error::ChecksumMismatch(format!(
                "64 KiB rewrite checksum mismatch: calculated={actual:08X}, expected={expected:08X}"
            )));
        }
        Ok(())
    }

    // 在已有容量内写入，不要求初始化逻辑末尾之后的全部预留区。
    pub fn safe_write(&mut self, data: &[u8], req: &mut UpdateReq) -> Result<()> {
        // 传假保留普通追加的写入范围，必要时仍会按页对齐。
        self.safe_write_impl(data, req, false)
    }

    // 初始化新槽时把预留区随数据一起写出，逻辑长度只统计有效内容。
    /// Initialize a newly allocated slot, writing data and zero padding together.
    /// Writing the full capacity converts unwritten extents to written state,
    /// allowing the filesystem to merge extents. Padding after the logical data
    /// is excluded from the chunk length and checksums.
    pub(crate) fn write_new(&mut self, data: &[u8], req: &mut UpdateReq) -> Result<()> {
        // 内联块没有文件槽，不能使用这条初始化路径。
        assert!(!self.is_inline());
        // 新槽必须从零长度开始，避免把已写数据当成空白区域覆盖。
        assert_eq!(self.meta.len, 0);
        // 开启尾部补零，逻辑末尾之后的填充不计入长度和校验。
        self.safe_write_impl(data, req, true)
    }

    // 统一处理新写、追加和补零扩展，先写数据再推进候选元数据。
    fn safe_write_impl(
        &mut self,
        data: &[u8],
        req: &mut UpdateReq,
        fill_remaining: bool,
    ) -> Result<()> {
        // 请求偏移按逻辑字节计，校验值仅针对传入负载。
        let offset = req.offset;
        let checksum = req.checksum;
        // 调用方可要求普通文件访问，未强制时由底层根据对齐选择。
        let use_normal_fd = req.use_normal_fd;

        // 共享布局不能就地缩短，否则后续追加可能破坏旧读者可见的尾部。
        if req.is_truncate && !req.is_extend && offset < self.meta.len {
            // 返回参数错误，要求上游改走隔离旧位置的写时复制路径。
            return Err(Error::InvalidArg(
                "shrinking truncate requires copy-on-write".into(),
            ));
        }

        // Verify caller-provided checksum matches actual data.
        // 空负载可只做扩展或初始化，无需比较传入数据校验值。
        if !data.is_empty() {
            // 在产生磁盘写入之前校验完整输入切片。
            let actual_crc = crc_fast::crc32_iscsi(data);
            // 输入不符就停止，避免把错误内容写进尚可共享的尾部。
            if actual_crc != checksum {
                // 将来源和两侧校验值交给存储层生成写入异常事件。
                req.out_checksum_mismatch_source = ChecksumMismatchSource::IncomingWrite as u8;
                req.out_checksum_mismatch_expected = checksum;
                req.out_checksum_mismatch_actual = actual_crc;
                return Err(Error::ChecksumMismatch(format!(
                    "checksum mismatch in safe_write: calculated={:08X}, provided={:08X}",
                    actual_crc, checksum
                )));
            }
        }

        // 旧末尾、写点和非空数据都满足对齐要求时可直接组织向量写。
        if is_aligned_len(self.meta.len)
            && is_aligned_len(offset)
            && (data.is_empty() || is_aligned_buf(data))
        {
            // All segments are aligned, so the caller's data and the shared
            // zero buffer can be written together without copying them.
            // 旧末尾到写点的空洞视为有效零字节，偏移较小时不发生下溢。
            let padding = offset.saturating_sub(self.meta.len) as usize;
            // 只有初始化新容量才把写入终点以后的物理空间也补零。
            let tail = if fill_remaining {
                self.capacity() as usize - offset as usize - data.len()
            } else {
                // 普通追加不会额外写满预留区。
                0
            };
            // 非空负载只能从旧末尾或更远处开始，覆盖操作应由上游分流。
            if !data.is_empty() {
                assert!(self.meta.len <= offset);
            }
            // 空洞、负载和尾部都为空时跳过文件写入。
            if padding != 0 || !data.is_empty() || tail != 0 {
                // 从准备向量写开始计量各槽合计耗时。
                let begin = std::time::Instant::now();
                // 按空洞、数据、容量尾部的顺序从旧末尾写出，无需拼接复制。
                self.pwritev(
                    &mut [
                        IoSlice::new(zero_padding(padding)),
                        IoSlice::new(data),
                        IoSlice::new(zero_padding(tail)),
                    ],
                    self.meta.len,
                    use_normal_fd,
                )?;
                let latency = std::time::Instant::now().duration_since(begin).as_micros() as u64;
                // 按包含物理填充的写入范围统计跨过的槽数。
                req.pwrite_times += self.io_count(self.meta.len, padding + data.len() + tail);
                req.pwrite_latency += latency;
            }
            // 空洞属于扩展出的逻辑内容，必须先于负载加入校验。
            if padding != 0 {
                // 追加零字节并推进长度，旧块缺失分片校验时这里仍可能返回错误。
                self.meta.update_for_append(&ZERO[..padding])?;
                // 标记发生补零扩展，并单独计入一次增量校验。
                req.safe_write_truncate_extend = 1;
                req.checksum_combine += 1;
            }

            // 仅有真实负载时才继续更新数据段，容量尾部始终不进入校验。
            if !data.is_empty() {
                // 补洞完成后逻辑末尾必须恰好对准请求写点。
                assert!(offset == self.meta.len);
                // 延续原整块校验并补齐未满分片，必要时生成新的分片项。
                self.meta.update_for_append(data)?;
                // 标记未经过暂存复制的追加，并记录数据段的校验更新。
                req.safe_write_direct_append = 1;
                req.checksum_combine += 1;
            }
        // 未满足对齐且逻辑末尾确实向后移动时，通过暂存区执行读改写。
        } else if self.meta.len < offset + data.len() as u32 {
            // copy to buffer and write.
            // 即使使用暂存区也只支持追加，不能改动原有有效字节。
            assert!(self.meta.len <= offset);
            // 复用线程内对齐缓冲，在相同逻辑下标处拼出本次写入范围。
            Self::BUFFER.with(|v| {
                let mut vec = v.borrow_mut();
                // 向下对齐旧末尾，确定需保留的最后一页起点。
                let start = self.meta.len & !(ALIGN_SIZE.0 as u32 - 1);
                // 旧末尾在页中间时必须先读回前缀，避免整页写回时破坏旧内容。
                if start != self.meta.len {
                    // 记录本次尾页读取的次数和固定页字节数。
                    req.safe_write_read_tail_times = 1;
                    req.safe_write_read_tail_bytes = ALIGN_SIZE.0;
                    let begin = std::time::Instant::now();
                    // 读回旧末尾所在的 4 KiB 页，页首有效字节会原样写回，这里不重新校验旧内容。
                    let read_result = self.pread(
                        &mut vec[start as usize..][..ALIGN_SIZE.into()],
                        start,
                        use_normal_fd,
                    );
                    // 读失败时标为旧数据读取错误并停止写回。
                    record_update_read_error(read_result, req)?;
                    let latency =
                        std::time::Instant::now().duration_since(begin).as_micros() as u64;
                    // 成功读回一页后累计一次读取和微秒耗时。
                    req.pread_times += 1;
                    req.pread_latency += latency;
                }
                // 写点越过旧末尾时标记扩展，并把间隔初始化为逻辑零字节。
                if self.meta.len < offset {
                    req.safe_write_truncate_extend = 1;
                    vec[self.meta.len as usize..offset as usize].fill(0);
                }
                // 把负载放到请求指定的逻辑下标，保留页首的原内容。
                vec[offset as usize..][..data.len()].copy_from_slice(data);
                // 区分新逻辑末尾和下面实际写回的右边界。
                let new_len = offset as usize + data.len();
                // 新分配容量需写满尾部，普通追加只需覆盖到最后一个对齐页。
                let write_len = if fill_remaining {
                    // 以所有物理槽的总容量为初始化边界。
                    let capacity = self.capacity() as usize;
                    // Initialize the entire tail once, including the partial
                    // final page, before writing the full slot from this buffer.
                    // 对新逻辑末尾到容量末尾的整个区间显式清零。
                    vec[new_len..capacity].fill(0);
                    capacity
                } else {
                    // 普通追加只上取整写入终点，暂存区中随页写出的额外字节不保证为零，也不参与校验。
                    new_len.next_multiple_of(ALIGN_SIZE.into())
                };
                // 单独计时写回过程，不把前面的尾页读取算入写延迟。
                let begin = std::time::Instant::now();
                // 从对齐页首写回，包含保留前缀、补零空洞、负载及必要的对齐区域。
                self.pwrite(&vec[start as usize..write_len], start, use_normal_fd)?;
                let latency = std::time::Instant::now().duration_since(begin).as_micros() as u64;
                // 以实际写回区间统计槽数，其中可能包含重写的旧尾页。
                req.pwrite_times += self.io_count(start, write_len - start as usize);
                req.pwrite_latency += latency;
                // 校验只追加旧逻辑末尾之后的新增内容，排除已计过的前缀和对齐尾部。
                self.meta
                    .update_for_append(&vec[self.meta.len as usize..new_len])?;
                // 标记使用暂存区的间接追加，空洞和负载合并计一次校验更新。
                req.safe_write_indirect_append = 1;
                req.checksum_combine += 1;
                Result::Ok(())
            })?;
        } else {
            // 未对齐且没有增长时只能是空操作，非空覆盖不应进入本函数。
            assert!(data.is_empty());
        }
        Ok(())
    }

    // 将整份内联负载放进元数据，尺寸和请求校验由上层内联路径检查。
    pub fn copy_inline_chunk(&mut self, data: &[u8], checksum: u32) {
        // 取得独立数据副本，并用实际字节数更新逻辑长度。
        self.meta.inline_data = Some(data.into());
        self.meta.len = data.len() as _;
        // 沿用上层传入的校验值，此处不再重新计算。
        self.meta.checksum = checksum;
        // Inline chunks are at most CHUNK_SIZE_INLINE (8 KiB) and don't need fragment
        // checksums (a single 64 KiB fragment cannot be full). They could have a
        // single fragment checksum, but we leave it empty since inline chunks are
        // stored directly in metadata.
        // 内联数据不沿用磁盘分片表，避免留下上一布局的校验项。
        self.meta.fragment_checksums.clear();
    }

    // 将块内连续读取拆到各槽所属文件，依次填满调用方缓冲区。
    pub fn pread(&self, buf: &mut [u8], offset: u32, use_normal_fd: bool) -> Result<()> {
        // 先检查整个读取范围，允许为对齐读取逻辑末尾之后的容量。
        self.check_io_range(offset, buf.len())?;
        // 保留尚未填充的可变切片，初始跳过量是块内字节偏移。
        let mut remaining = buf;
        let mut skip = offset as usize;
        // 逐槽定位起点，命中之后依次读取直到目标切片耗尽。
        for (pos, allocator) in self.blocks() {
            // 每个槽可能属于不同尺寸档，跨槽时按实际容量换算。
            let capacity = pos.chunk_size().0 as usize;
            // 起点恰在槽尾也属于下一槽，整槽扣除后继续定位。
            if skip >= capacity {
                skip -= capacity;
                continue;
            }
            // 取目标剩余量和当前槽剩余量中的较小值，避免越过槽界。
            let len = remaining.len().min(capacity - skip);
            // 将本轮可写范围与后续缓冲分离，避免重复填充。
            let (part, rest) = remaining.split_at_mut(len);
            // 在该槽对应文件内按相对偏移读满，失败时前面已读的内容不会回滚。
            allocator
                .clusters
                .pread(pos, part, skip as u32, use_normal_fd)?;
            // 推进未读切片，后续槽均从槽首开始。
            remaining = rest;
            skip = 0;
            // 缓冲已填满就停止，布局其余预留槽不参与读取。
            if remaining.is_empty() {
                break;
            }
        }
        Ok(())
    }

    // 计算非空逻辑区间涉及的物理槽数，供读写统计使用。
    fn io_count(&self, offset: u32, len: usize) -> u64 {
        // 零字节请求没有相交槽，即使起点位于某个槽内部。
        if len == 0 {
            return 0;
        }
        // 请求区间左闭右开，偏移加长度得到首个无需访问的字节位置。
        let end = offset as usize + len;
        // 从首槽的逻辑起点开始累计，初始没有命中任何槽。
        let mut block_start = 0usize;
        let mut count = 0;
        // 逐槽按真实宽度推进，跨尺寸档时不能用固定槽宽相除。
        for (pos, _) in self.blocks() {
            // 当前槽的右边界同时是下一槽的起点。
            let block_end = block_start + pos.chunk_size().0 as usize;
            // 只有越过请求起点的槽才相交，刚好抵达起点的不计。
            if block_end > offset as usize {
                count += 1;
            }
            // 已覆盖请求末尾就退出，避免计入紧随其后的槽。
            if block_end >= end {
                break;
            }
            // 只有请求尚未覆盖完时才推进到下一槽。
            block_start = block_end;
        }
        count
    }

    // 统一检查文件访问边界，物理容量可以大于当前逻辑长度。
    fn check_io_range(&self, offset: u32, len: usize) -> Result<()> {
        // 内联块禁止文件访问，偏移和长度拓宽后相加以免按三十二位回绕。
        if self.is_inline() || offset as u64 + len as u64 > self.capacity() as u64 {
            // 在任何槽产生读写副作用之前拒绝无效范围。
            return Err(Error::InvalidArg("disk I/O exceeds chunk capacity".into()));
        }
        Ok(())
    }

    // 元数据迁移时重建分片校验，必须与原整块校验一致才能接受。
    /// Regenerates fragment checksums for the chunk by reading its data from disk.
    ///
    /// This is a maintenance operation used during metadata migrations. It reads the entire
    /// chunk data, computes fine-grained fragment checksums, and verifies them against the
    /// existing aggregate checksum to ensure data integrity before the upgrade.
    ///
    /// Note: This performs a full chunk read, which can be IO-intensive.
    pub fn regenerate_fragment_checksums(&mut self, chunk_id: &[u8]) -> Result<()> {
        // 先保存原值，重算会直接覆盖当前候选元数据中的校验字段。
        let original_checksum = self.meta.checksum;
        // 借用线程缓冲读取整个块，避免为每个分片分别发起读取。
        Self::BUFFER.with(|v| {
            let mut vec = v.borrow_mut();
            // 为直接读取向上对齐末页，计算校验时再裁去填充。
            let len = self.meta.len.next_multiple_of(ALIGN_SIZE.into());
            // 从首槽开始读满对齐范围，读取失败时尚未修改校验表。
            self.pread(&mut vec[..len as usize], 0, false)?;
            // 以有效内容重建整块和逐片校验，原分片表被替换。
            self.meta.update_checksums_for_rewrite(&vec[..self.meta.len as usize]);
            // 整块结果不符时返回错误，当前对象已重算，调用方不能发布它。
            if self.meta.checksum != original_checksum {
                return Err(Error::ChecksumMismatch(format!(
                    "regenerate_fragment_checksums chunk {} checksum mismatch: calculated={:08X}, stored={:08X}",
                    hex::encode_upper(chunk_id),
                    self.meta.checksum, original_checksum
                )));
            }
            Ok(())
        })
    }

    // 将连续输入按槽界拆开写入，此处不修改逻辑长度或校验值。
    pub fn pwrite(&self, buf: &[u8], offset: u32, use_normal_fd: bool) -> Result<()> {
        // 先确认总范围有效，避免写到一半才发现容量不足。
        self.check_io_range(offset, buf.len())?;
        // 保存待写后缀和相对首槽的起始偏移。
        let mut remaining = buf;
        let mut skip = offset as usize;
        // 按布局顺序推进，直到所有输入都已交给对应槽。
        for (pos, allocator) in self.blocks() {
            // 以当前物理槽的实际宽度确定本轮上限。
            let capacity = pos.chunk_size().0 as usize;
            // 写点落在后续槽时跳过整槽，并把偏移换算到下一槽。
            if skip >= capacity {
                skip -= capacity;
                continue;
            }
            // 当前写入最多到达槽尾，剩余输入留给下一轮。
            let len = remaining.len().min(capacity - skip);
            // 文件层遇短写只补写余段，遇中断重试，写入零字节或发生其他错误时终止，已写前缀不会撤销。
            allocator
                .clusters
                .pwrite(pos, &remaining[..len], skip as u32, use_normal_fd)?;
            // 仅在本段写完后消费输入，下一段从新槽起点写入。
            remaining = &remaining[len..];
            skip = 0;
            // 输入耗尽立即结束，后续槽保持原状。
            if remaining.is_empty() {
                break;
            }
        }
        Ok(())
    }

    // 把多个借用切片视作连续字节流，按物理槽边界重组向量。
    fn pwritev<const N: usize>(
        &self,
        bufs: &mut [IoSlice<'_>; N],
        offset: u32,
        use_normal_fd: bool,
    ) -> Result<()> {
        // 合计所有切片的字节数，后续每轮扣除一个槽实际接收的部分。
        let mut len: usize = bufs.iter().map(|buf| buf.len()).sum();
        // 在拆向量前统一验证包含空洞和填充的完整范围。
        self.check_io_range(offset, len)?;
        // 单槽布局无需拆分，直接把原向量交到底层。
        if self.additional_blocks.is_empty() {
            // 底层会跳过空切片、推进短写后的剩余切片并重新检查对齐。
            return self
                .allocator
                .clusters
                .pwritev(self.meta.pos, bufs, offset, use_normal_fd);
        }
        // 多槽路径保留尚未消费的向量视图，首切片可能只剩后半段。
        let mut remaining = bufs.as_mut_slice();
        // 初始偏移相对整个布局，命中首个写入槽后转为槽内偏移。
        let mut skip = offset as usize;
        // 逐槽截取当前可写的向量前缀，所有字节消费完即停止。
        for (pos, allocator) in self.blocks() {
            let capacity = pos.chunk_size().0 as usize;
            // 写点尚未落入本槽时只扣减偏移，不能提前消费输入向量。
            if skip >= capacity {
                skip -= capacity;
                continue;
            }
            // 本槽接收的字节数受未写总量和槽内剩余空间双重限制。
            let part_len = len.min(capacity - skip);
            // 用独立余量跟踪本轮还要从各切片收集多少字节。
            let mut needed = part_len;
            // Splitting at an extent boundary cannot add vectors. Keep the
            // caller's bound on the stack (gap, data, tail: three vectors).
            // 栈上数组只保存借用视图，切分一个槽不会增加所需的向量上限。
            let mut parts = [IoSlice::new(&[]); N];
            // 只把实际非空的向量前缀交给文件层。
            let mut part_count = 0;
            // 从未消费的首切片开始，依次补足当前槽需要的字节数。
            for buf in remaining.iter() {
                // 一个切片可跨越槽界，本轮只取落在当前槽的前缀。
                let take = needed.min(buf.len());
                // 跳过空切片，避免无效指针影响底层对齐判断。
                if take != 0 {
                    // 借用原数据构造本槽向量，原始字节无需搬移。
                    parts[part_count] = IoSlice::new(&buf[..take]);
                    part_count += 1;
                }
                // 按已收集的长度更新本轮余量。
                needed -= take;
                // 本槽所需字节已齐，余下切片留到下轮再取。
                if needed == 0 {
                    break;
                }
            }
            // 在对应文件写完临时向量，出错时停止向后续槽提交。
            allocator.clusters.pwritev(
                pos,
                &mut parts[..part_count],
                skip as u32,
                use_normal_fd,
            )?;
            // 成功后按字节推进原向量视图，保留跨界切片未写的后缀。
            IoSlice::advance_slices(&mut remaining, part_len);
            // 扣减总剩余量并把下一槽的起始偏移归零。
            len -= part_len;
            skip = 0;
            // 所有切片已经写完，不再遍历其余预留槽。
            if len == 0 {
                break;
            }
        }
        Ok(())
    }

    // 向 C++ 异步读取导出有序物理区段，调用方须另持块引用维持位置有效。
    pub fn read_extents(&self) -> Vec<ffi::RawReadExtent> {
        // 只遍历实际磁盘槽，内联布局得到空列表。
        self.blocks()
            // 每个槽独立查找所属文件，不能假设相邻槽在同一文件中。
            .map(|(pos, allocator)| {
                // 取得借用的文件描述符编号和该槽在文件内的起始字节偏移。
                let fd = allocator.clusters.fd_and_offset(pos);
                ffi::RawReadExtent {
                    // 缓冲读取使用普通文件描述符。
                    normal_fd: fd.normal_fd,
                    // 直接读取使用对应文件的直接 I/O 描述符。
                    direct_fd: fd.direct_fd,
                    // 文件偏移供读取任务叠加段内偏移以定位实际起点。
                    offset: fd.offset,
                    // 导出完整槽宽供累加逻辑起点，读取任务另按块长度裁剪必读范围。
                    length: pos.chunk_size().0 as u32,
                }
            })
            .collect()
    }

    // 只返回首槽对应的文件和偏移，多槽读取应使用完整区段列表。
    pub fn fd_and_offset(&self) -> FdAndOffset {
        self.allocator.clusters.fd_and_offset(self.meta.pos)
    }

    // 恢复检查先探测未写入区段，必要时读取并校验，验证通过才允许写回。
    /// Verify chunk data integrity and recover from unwritten extents if needed.
    ///
    /// # Arguments
    /// * `chunk_id` - Chunk identifier for error reporting
    /// * `force_verify` - If true, always read and verify checksum even without unwritten extents
    ///
    /// # Process
    /// 1. Perform a dry run via blkreader to detect unwritten extents
    ///    - Dry run checks extent state without actual I/O
    ///    - Returns `used_fallback=true` if data is fully written (reliable)
    ///    - Returns `used_fallback=false` if unwritten extents exist (needs recovery)
    /// 2. Skip verification if no unwritten extents and `force_verify` is false
    /// 3. For unwritten extents, read directly from block device using blkreader
    ///    - blkreader handles device resolution, Direct I/O, and extent-based reading
    ///    - Global block device cache improves performance for repeated reads
    /// 4. Verify checksum matches metadata
    /// 5. Write recovered data back to file if read from block device
    ///
    /// # Returns
    /// * `Ok(())` - Data is reliable or recovered successfully
    /// * `Err(Error)` - Verification failed
    pub fn verify_data(&self, chunk_id: &[u8], force_verify: bool) -> Result<()> {
        // Read data to verify: from block device for unwritten extents, otherwise from file
        // 借用对齐缓冲承接探测和后续真实读取。
        Self::BUFFER.with(|v| {
            let mut vec = v.borrow_mut();
            // 保留逻辑长度用于校验，实际读写范围上取整至对齐边界。
            let len = self.meta.len as usize;
            let aligned_len = len.next_multiple_of(ALIGN_SIZE.into());
            // 将探测与恢复限制在包含有效数据的对齐范围内。
            let buf = &mut vec[..aligned_len];

            // First, perform a dry run read to check for unwritten extents
            // 先以探测模式遍历相关槽，此时缓冲尚不能用于计算校验。
            let has_unwritten_extents = self.read_from_block_devices(chunk_id, buf, true)?;

            // 未发现待恢复区段且未要求强制校验时可省去实际读取。
            if !has_unwritten_extents && !force_verify {
                // No unwritten extents and no forced verification; data is reliable
                return Ok(());
            }

            // Read from underlying block device to recover data that wasn't flushed to extents
            // 关闭探测模式重新读取，底层可从设备取回未写入区段中的原始字节。
            self.read_from_block_devices(chunk_id, buf, false)?;

            // 排除末页对齐填充，按元数据声明的有效字节数计算校验。
            let checksum = crc_fast::crc32_iscsi(&buf[..len]);
            // 校验失败时报告块键与两侧数值，禁止将不可信内容写回文件。
            if checksum != self.meta.checksum {
                return Err(Error::ChecksumMismatch(format!(
                    "chunk {} checksum mismatch: expected {:08X}, actual {:08X}",
                    hex::encode_upper(chunk_id),
                    self.meta.checksum,
                    checksum
                )));
            }

            // 仅探测出未写入区段时才修复文件，单纯强制校验无需重写。
            if has_unwritten_extents {
                // Persist recovered data back to file to prevent future recovery attempts
                tracing::info!("chunk {} re-write", hex::encode_upper(chunk_id));
                // 将已验证内容连同对齐尾部写回原布局，写入失败继续向上传播。
                self.pwrite(&buf[..aligned_len], 0, false)?;
            }

            Ok(())
        })
    }
    // 逐槽调用块设备读取器，汇总是否有区段未使用常规文件回退。
    fn read_from_block_devices(
        &self,
        chunk_id: &[u8],
        buf: &mut [u8],
        dry_run: bool,
    ) -> Result<bool> {
        // 从逻辑起点验证整个目标范围，排除内联布局和越界读取。
        self.check_io_range(0, buf.len())?;
        // 未填充切片逐轮缩短，初始假设没有需要恢复的区段。
        let mut remaining = buf;
        let mut unwritten = false;
        // 依次处理首槽和附加槽，探测与实际读取共用相同边界。
        for (pos, allocator) in self.blocks() {
            // 空缓冲或目标已覆盖时不再访问剩余槽。
            if remaining.is_empty() {
                break;
            }
            // 以本槽容量限制读取长度，最后一槽可能只读部分内容。
            let len = remaining.len().min(pos.chunk_size().0 as usize);
            // 分离本槽目标区域和下轮继续处理的后缀。
            let (part, rest) = remaining.split_at_mut(len);
            // 把探测开关传给底层读取器，任一槽出错都终止整次检查。
            let state = allocator
                .clusters
                .read_from_block_device(chunk_id, pos, part, dry_run)?;
            // 按读取器返回的回退标志取反并累积，后续正常槽不能抹去先前命中。
            unwritten |= !state.used_fallback;
            // 无论探测还是读取，都按本轮覆盖范围推进缓冲。
            remaining = rest;
        }
        // 返回所有已访问槽的汇总判断，供调用方决定是否继续读取或修复。
        Ok(unwritten)
    }
}

// 克隆产生独立元数据快照，并为每个共享物理位置单独增加引用。
impl Clone for Chunk {
    // 原对象在克隆期间仍存活，已有磁盘位置必须能够通过共享引用检查。
    fn clone(&self) -> Self {
        // 先复制元数据并取得首槽持有，内联空位置由分配器跳过。
        let mut chunk = self
            .allocator
            .reference_first(self.owner, self.meta.clone(), ReferenceKind::Shared)
            .expect("live chunk must retain ownership of its position");
        // 按原布局顺序逐一补齐附加槽，不能只复制位置数组。
        for block in &self.additional_blocks {
            // 从每个槽自己的分配器取得同一所有者的引用，失败说明原持有关系已失配。
            chunk
                .add_referenced_block(block.pos, block.allocator.clone(), ReferenceKind::Shared)
                .expect("live chunk must retain ownership of every block");
        }
        // 全部槽的引用就绪后才交出可独立释放的新版本。
        chunk
    }
}

// 块自身负责首槽，附加槽由字段自动析构时分别释放。
impl Drop for Chunk {
    // 共享同一 Arc 的最后一个持有者退出时才会析构其内部块。
    fn drop(&mut self) {
        // 归还首槽引用，内联块和已转交首槽的临时块因位置为空而跳过。
        self.allocator.dereference(self.meta.pos, self.owner);
    }
}

// 调试展示沿用元数据格式，避免展开分配器及其文件状态。
impl std::fmt::Debug for Chunk {
    // 借用元数据执行格式化，不增加物理位置引用。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.meta, f)
    }
}
