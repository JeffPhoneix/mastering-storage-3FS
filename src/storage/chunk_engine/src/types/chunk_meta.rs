use super::super::*;
use thin_vec::ThinVec;

// 已提交记录和暂存记录共用这份元数据，暂存时另存删除标志，写入批次由 MetaStore 提交。
#[derive(derse::Serialize, derse::Deserialize, Clone, PartialEq, Eq, Debug)]
#[repr(C)]
pub struct ChunkMeta {
    // 首个物理位置对应逻辑偏移零，空位置标识内联块。
    pub pos: Position,
    // 本次更新携带的复制链版本，独立于块自身的提交版本。
    pub chain_ver: u32,
    // 保存引擎选定的更新版本，未提交时同步页把前一版作为提交进度。
    pub chunk_ver: u32,
    // 逻辑正文的有效字节数，末段为对齐多分配的空间不计入长度。
    pub len: u32,
    // 覆盖全部有效字节的 CRC32C，未指定标签时还用它生成默认标签。
    pub checksum: u32,
    // 非删除更新记录的 Unix 微秒时间，与按秒保存的读访问时间分开维护。
    pub timestamp: u64,
    // 记录最近更新请求的编号，与下方客户端标识一起标明请求来源。
    pub last_request_id: u64,
    // 存储层从客户端标识的前八个字节取出这一半。
    pub last_client_low: u64,
    // 存储层从同一客户端标识的后八个字节取出另一半。
    pub last_client_high: u64,
    // 写入方未指定标签时取整块 CRC32C 的四个小端字节，后续条件更新按字节比较。
    pub etag: ETag,
    // 提交准备只清除写句柄中的标志，已登记的在写副本要等成功标记后的句柄析构才移除。
    pub uncommitted: bool,
    // 随元数据保存的内联正文，分页摘要也会省略它，不能仅据此判断存储方式。
    pub inline_data: Option<InlineData>,
    /// Fragment checksums for fine-grained read IO checksum verification.
    /// Each element is a CRC32C checksum for a 64 KiB fragment.
    // 第零项从块首开始，每项对应连续的六十四 KiB，末项只覆盖有效尾部，内联块可留空。
    pub fragment_checksums: FragmentChecksums,
    /// Combined access timestamp recording when this chunk was last read / checked.
    /// High 32 bits: `primary_ts` (seconds since epoch) — last read access.
    /// Low  32 bits: `secondary_ts` (seconds since epoch) — last check access.
    /// Used by external GC services with independent rules per field.
    /// Defaults to 0 for backward compatibility with old data.
    // 高位记录读取、低位记录检查，加载独立访问记录时按打包整数比较新旧。
    pub access_timestamp: AccessTimestamp,
    /// Number of times the access_timestamp's primary_ts has been updated.
    /// Incremented on each read access (update_primary_ts). Not incremented for
    /// secondary_ts-only updates. Capped at u32::MAX.
    /// Defaults to 0 for backward compatibility with old data.
    // batch_get 命中已提交块且请求更新读取时间就饱和加一，同秒也计数，无需等正文读取成功。
    pub access_count: u32,
    /// Physical extents following `pos`, in logical byte order. Missing in legacy
    /// records, whose data occupies only `pos`. Each extent contributes its full
    /// capacity; only the final extent may extend beyond `len`.
    // 按逻辑顺序接在首位置之后的物理段，旧的单段记录在此没有额外位置。
    pub additional_positions: ThinVec<Position>,
}

// 集中维护布局、长度和两级校验值，磁盘读写与版本发布由外层引擎完成。
impl ChunkMeta {
    // 按附加位置数选择查找方式，布局较短时直接扫描可省去哈希表。
    pub(crate) const MAX_LINEAR_POSITION_SEARCH: usize = 16;

    // 为新记录和非删除更新取得微秒时间。
    pub fn now() -> u64 {
        std::time::SystemTime::now()
            // 以 Unix 纪元为起点计算时长，若系统时间早于纪元，解包会触发恐慌。
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            // 取整微秒写入时间字段，不与秒级访问时间混用。
            .as_micros() as _
    }

    // 加载元数据时为缺少标签的记录补出与写入路径相同的默认值。
    pub fn set_default_etag_if_need(&mut self) {
        // 已有自定义标签必须保留，即使它与整块校验值不同。
        if self.etag.is_empty() {
            // 按小端顺序复制四个校验字节，校验值为零时标签仍有四字节。
            self.etag = ETag::from(self.checksum.to_le_bytes().as_slice());
        }
    }

    /// Preserve the extent layout and capacity while omitting inline data and fragment checksums.
    // 将在写项合入元数据页时省去正文和分片表，仍保留计算物理容量所需的完整布局。
    pub(crate) fn for_metadata_page(&self) -> Self {
        Self {
            // 复制标签，使返回页可以脱离在写记录独立存在。
            etag: self.etag.clone(),
            // 省去内联正文，首位置仍保留原有的内联标记。
            inline_data: None,
            // 省去逐片校验列表，整块校验值仍随其余字段复制。
            fragment_checksums: Default::default(),
            // 复制附加位置，否则多段块的分页结果会少算容量。
            additional_positions: self.additional_positions.clone(),
            // 其余可复制字段沿用来源记录，包括首位置、逻辑长度和版本。
            ..*self
        }
    }

    // 只根据首位置判断内联状态，分页时即使没有正文也能正确识别。
    pub fn is_inline(&self) -> bool {
        self.pos.is_null()
    }

    // 按逻辑顺序枚举真正占用磁盘的位置，返回值按值复制，迭代期间借用布局。
    pub fn positions(&self) -> impl Iterator<Item = Position> + '_ {
        // 先提供首位置，让单段和多段布局共用同一遍历入口。
        std::iter::once(self.pos)
            // 再依次接入附加位置，不能按磁盘地址重新排序。
            .chain(self.additional_positions.iter().copied())
            // 跳过空位置，使内联块不向分配器提供任何磁盘段。
            .filter(|pos| !pos.is_null())
    }

    // 判断另一版本是否仍引用给定物理位置。
    pub fn contains_position(&self, pos: Position) -> bool {
        // 排除空标记后先查首位置，未命中再线性查找附加段。
        !pos.is_null() && (self.pos == pos || self.additional_positions.contains(&pos))
    }

    /// Preserve physical layout order while skipping positions shared with another version.
    // 元数据批次用新旧布局的双向差集更新位置映射，写成功后引擎再据此发布分配器状态。
    pub(crate) fn positions_missing_from<'a>(
        &'a self,
        other: Option<&'a Self>,
    ) -> impl Iterator<Item = Position> + 'a {
        // 只为被反复查询的另一份布局考虑建立索引。
        let indexed = other
            // 另一版本不存在时无需分配索引，当前版本的所有有效位置都会保留。
            .filter(|other| {
                // 当前附加段达到阈值才可能有足够多的查询来摊薄建表开销。
                self.additional_positions.len() >= Self::MAX_LINEAR_POSITION_SEARCH
                    // 另一侧也要达到阈值，短列表仍可直接扫描。
                    && other.additional_positions.len() >= Self::MAX_LINEAR_POSITION_SEARCH
            })
            // 把另一版本的有效位置收集为集合，首位置也参与查重。
            .map(|other| other.positions().collect::<FastHashSet<_>>());
        // 逐个筛选当前版本的位置，集合只负责查找，不改变输出次序。
        self.positions().filter(move |pos| {
            // 取反后只留下未命中的位置，共享段不会被重复发布或标记删除。
            !indexed.as_ref().map_or_else(
                // 没有索引时按需线性查找，缺少另一版本就视作未命中。
                || other.is_some_and(|other| other.contains_position(*pos)),
                // 已有索引时直接按完整物理位置检查成员关系。
                |indexed| indexed.contains(pos),
            )
        })
    }

    /// Total physical capacity. Loaded layouts are validated before use.
    // 累加有效磁盘段的分配容量，内联块在此得到零。
    pub fn capacity(&self) -> u32 {
        // 从零开始逐段累计，末段未使用的空间也属于物理容量。
        self.positions().fold(0u32, |capacity, pos| {
            // 用饱和加法避免累加回绕，非法布局由单独的校验路径拒绝。
            capacity.saturating_add(pos.chunk_size().0 as u32)
        })
    }

    // 分配器在取得首段引用前校验布局，暂存路径仅在存在附加段时调用此检查。
    pub fn validate_positions(&self) -> Result<()> {
        // 首位置为空时走内联规则，不用磁盘容量限制正文长度。
        if self.is_inline() {
            // 内联标记与附加磁盘段不能同时出现。
            if !self.additional_positions.is_empty() {
                // 拒绝混合布局，避免内联读取绕过实际登记的磁盘段。
                return Err(Error::MetaError("inline chunk has disk extents".into()));
            }
            // 没有附加段就完成布局检查，此处不核验内联正文。
            return Ok(());
        }
        // 用更宽的整数逐段累计，先检查总量上限再供窄字段使用。
        let mut capacity = 0u64;
        // 附加段较多时创建已见集合，较少时只查询前面检查过的部分。
        let mut seen = (self.additional_positions.len() >= Self::MAX_LINEAR_POSITION_SEARCH)
            .then(FastHashSet::default);
        // 从首位置开始遍历未过滤的原始布局，让非法空段也能被发现。
        for (index, pos) in std::iter::once(self.pos)
            .chain(self.additional_positions.iter().copied())
            // 统一从零编号，附加数组中的下标比这里的段号小一。
            .enumerate()
        {
            // 从位置编码提取该段的分配字节数。
            let size = pos.chunk_size().0;
            // 磁盘布局的任何一段都不能使用内联空标记。
            if pos.is_null()
                // 单段大小必须落在三十二 KiB 到六十四 MiB 的闭区间内。
                || !(CHUNK_SIZE_EXACT_MIN.0..=CHUNK_SIZE_ULTRA.0).contains(&size)
                // 即使大小未越界，也必须是四 KiB 的整数倍。
                || size % CHUNK_SIZE_EXACT_ALIGN.0 != 0
                // 按布局规模选择查重路径，同一物理位置不能贡献两次容量。
                || seen.as_mut().map_or_else(
                    || {
                        // 首段没有前驱，只有附加段需要与先前位置比较。
                        index > 0
                            // 先排除与首位置重复的附加段。
                            && (pos == self.pos
                                // 再查附加数组中已经遍历的前缀，切片终点排除当前段自身。
                                || self.additional_positions[..index - 1].contains(&pos))
                    },
                    // 集合插入返回假表示此前已出现过该位置。
                    |seen| !seen.insert(pos),
                )
            {
                // 返回出错段号和位置，让调用方能定位损坏的布局。
                return Err(Error::MetaError(format!(
                    "invalid chunk extent {index}: {pos:?}"
                )));
            }
            // 仅在单段大小、对齐和唯一性均通过后计入容量。
            capacity += size;
            // 各段分别合法也可能合计超过单块上限。
            if capacity > CHUNK_SIZE_ULTRA.0 {
                // 总量超过六十四 MiB 立即拒绝，后续段无法抵消超限。
                return Err(Error::MetaError(
                    "chunk extent capacity exceeds maximum".into(),
                ));
            }
        }
        // 这里只检查逻辑长度能否放进总容量，不要求正文一定延伸到最后一段。
        if u64::from(self.len) > capacity {
            // 报告逻辑长度与实际容量，阻止后续按越界长度读取。
            return Err(Error::MetaError(format!(
                "chunk length {} exceeds extent capacity {capacity}",
                self.len
            )));
        }
        // 所有物理段和总长度均通过布局校验。
        Ok(())
    }

    /// Refresh both overall checksum and fragment checksums from data.
    /// Each fragment is 64 KiB (FRAGMENT_SIZE bytes).
    // 整块重写和后台补算都从有效正文重建两级校验值，补算方还要比对原整块校验值。
    pub fn update_checksums_for_rewrite(&mut self, data: &[u8]) {
        // 按传入切片确定新长度，调用方应先去掉物理对齐填充。
        self.len = data.len() as u32;
        // 先丢弃旧分片，避免缩短后仍留有旧尾部的校验值。
        self.fragment_checksums.clear();

        // 空正文没有可供迭代的分片。
        if data.is_empty() {
            // 整块校验值也要清零，不能沿用重写前的内容。
            self.checksum = 0;
            // 直接结束，空块不会额外产生一个空分片。
            return;
        }

        // Compute overall checksum directly on full data (avoids N combine operations).
        // 一次扫描完整正文得到整块校验值，无需逐片拼接校验结果。
        self.checksum = crc_fast::crc32_iscsi(data);

        // Compute per-fragment checksums individually.
        // 从偏移零开始每六十四 KiB 切一片，最后不足一片也参与计算。
        for fragment in data.chunks(FRAGMENT_SIZE) {
            // 按逻辑顺序追加各片独立的校验值，供读取端按偏移索引。
            self.fragment_checksums
                .push(crc_fast::crc32_iscsi(fragment));
        }
    }

    /// Incrementally update `len`, overall checksum, and fragment checksums when appending data.
    ///
    /// This should be called whenever bytes are appended to the end of the chunk data that
    /// `ChunkMeta` describes. It keeps `len`, the overall CRC32C checksum (`checksum`), and
    /// the per-fragment CRC32C checksums in `fragment_checksums` consistent with the on-disk
    /// data layout, where each fragment covers `FRAGMENT_SIZE` bytes.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidArg` if `self.len > 0` but `self.fragment_checksums` is empty.
    /// This ensures that we don't accidentally lose fine-grained checksum tracking. Chunks
    /// without fragment checksums should be converted (e.g., via Copy-on-Write) before
    /// appending; this conversion is performed automatically by the Engine when appending
    /// data (see `Engine::update_chunk`).
    ///
    /// Normal operation:
    /// - The overall checksum is updated by continuing the CRC32C computation from the
    ///   existing internal state (via `crc32c_append`), without any combine operations.
    /// - If there is a partially filled last fragment (i.e. `self.len % FRAGMENT_SIZE != 0`
    ///   before the append), the new data is first used to complete that fragment, updating
    ///   the last entry in `fragment_checksums`.
    /// - Remaining full fragments in `data` are then processed in `FRAGMENT_SIZE` chunks,
    ///   each producing a new entry in `fragment_checksums`.
    ///
    /// Invariants:
    /// - After a successful call, `fragment_checksums.len()` matches the number of full or
    ///   partial fragments implied by `len` and `FRAGMENT_SIZE`.
    // safe_write_impl 写成功后只传入新增的逻辑字节，计入空洞补零，排除块尾对齐或填满容量的补零。
    pub fn update_for_append(&mut self, mut data: &[u8]) -> Result<()> {
        // 非空块即使恰好按片对齐也不能缺表，否则新增的首项会被当作第零片。
        if self.len > 0 && self.fragment_checksums.is_empty() {
            // 此处在修改长度前报错，引擎对缺表的非空磁盘块会预先改走写时复制或分段重写。
            return Err(Error::InvalidArg(
                "chunk has len > 0 but no fragment_checksums".to_string(),
            ));
        }

        // Compute overall checksum in one shot by directly hashing append data
        // continuing from the existing CRC state (no combine needed).
        // 先用完整追加切片续算整块校验值，后面切走补尾部分也不会漏算。
        let new_checksum = crc32c_append(self.checksum, data);

        // 必须按旧长度取余，余数为零表示没有需要续算的尾片。
        let last_fragment_len = self.len as usize % FRAGMENT_SIZE;
        // 一次把所有新增字节计入逻辑长度，后面只移动切片起点。
        self.len += data.len() as u32;
        // 旧尾片未满时优先延长它，不能直接新建一个分片。
        if last_fragment_len > 0 {
            // 取尾片剩余空间和新增字节数的较小值，短追加可能仍填不满尾片。
            let fragment_len = std::cmp::min(FRAGMENT_SIZE - last_fragment_len, data.len());
            // 取得旧尾片的可变校验值，入口检查保证非空块至少有一项。
            let last_fragment_crc32c = self
                .fragment_checksums
                .last_mut()
                .expect("fragment_checksums should not be empty");
            // 用本次追加的前缀续算旧尾片，原地替换其校验值。
            *last_fragment_crc32c = crc32c_append(*last_fragment_crc32c, &data[..fragment_len]);
            // 跳过已计入旧尾片的字节，避免在新分片中重复计算。
            data = &data[fragment_len..];
        }

        // 追加内容未被旧尾片全部吸收时才需要增加条目。
        if !data.is_empty() {
            // 余下数据从新片边界开始分组，最后一组允许不足六十四 KiB。
            for fragment in data.chunks(FRAGMENT_SIZE) {
                // 每个新片独立起算，按出现顺序接到旧列表末尾。
                self.fragment_checksums
                    .push(crc_fast::crc32_iscsi(fragment));
            }
        }

        // 分片列表更新完成后保存先前算出的整块校验值。
        self.checksum = new_checksum;
        // 返回成功只表示内存中的校验信息已更新，版本提交仍由外层负责。
        Ok(())
    }
}

// 提供构造块记录的初始字段，实际物理位置由分配路径填写。
impl Default for ChunkMeta {
    // 初始化空内容和零版本，同时记录构造时间。
    fn default() -> Self {
        Self {
            // 默认位置的容量为 Size::GB，超过布局上限，分配时须换成实际位置或内联空标记。
            pos: Position::new(GroupId::new(Size::GB, 0, 0), 0),
            // 链版本和块版本都从零开始，更新时再由请求填入。
            chain_ver: 0,
            chunk_ver: 0,
            // 初始有效长度和整块校验值均为零。
            len: 0,
            checksum: 0,
            // 构造时读取当前微秒数，后续非删除更新会刷新该值。
            timestamp: Self::now(),
            // 尚无最近请求，编号及客户端标识的两半都先置零。
            last_request_id: 0,
            last_client_low: 0,
            last_client_high: 0,
            // 标签初始为空，留给更新或加载路径按需填充。
            etag: Default::default(),
            // 默认不标记为在写，准备更新时才会置位。
            uncommitted: false,
            // 初始未携带内联正文，区别于显式保存的空正文。
            inline_data: Default::default(),
            // 空内容无需预先分配分片列表。
            fragment_checksums: Default::default(),
            // 两类访问时间和读取计数均从零开始。
            access_timestamp: AccessTimestamp::default(),
            access_count: 0,
            // 默认没有后续物理段，扩展布局时再添加。
            additional_positions: Default::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use derse::{Deserialize, Serialize};

    #[test]
    fn test_chunk_meta_seralization() {
        let mut ser = ChunkMeta {
            pos: Position::new(GroupId::default(), 88),
            chain_ver: 1,
            chunk_ver: 1,
            len: 2,
            timestamp: 0,
            etag: ETag::from(b"hello".as_slice()),
            ..Default::default()
        };

        let bytes: derse::DownwardBytes = ser.serialize().unwrap();
        assert_eq!(
            bytes.as_slice(),
            &[
                78, 88, 0, 0, 0, 0, 0, 8, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 5, b'h', b'e', b'l', b'l', b'o', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0,
            ]
        );

        let der = ChunkMeta::deserialize(&bytes[..]).unwrap();
        assert_eq!(ser, der);

        ser.update_for_append(&[1, 2, 3, 4, 5]).unwrap_err();
    }

    #[test]
    fn test_chunk_meta_seralization_with_fragment_checksums() {
        let ser = ChunkMeta {
            pos: Position::new(GroupId::default(), 88),
            chain_ver: 1,
            chunk_ver: 1,
            len: 128 * 1024,
            timestamp: 0,
            etag: ETag::from(b"hello".as_slice()),
            fragment_checksums: vec![0x12345678, 0x9abcdef0].into(),
            ..Default::default()
        };

        let bytes: derse::DownwardBytes = ser.serialize().unwrap();
        let der = ChunkMeta::deserialize(&bytes[..]).unwrap();
        assert_eq!(ser, der);
        assert_eq!(der.fragment_checksums, vec![0x12345678, 0x9abcdef0]);
    }

    #[test]
    fn test_chunk_meta_backward_compatibility() {
        // Old serialized data without access_timestamp should deserialize with access_timestamp=0.
        let old_bytes: &[u8] = &[
            65, 88, 0, 0, 0, 0, 0, 8, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            5, b'h', b'e', b'l', b'l', b'o', 0, 0, 0,
        ];
        let meta = ChunkMeta::deserialize(old_bytes).unwrap();
        assert_eq!(meta.chain_ver, 1);
        assert_eq!(meta.chunk_ver, 1);
        assert_eq!(meta.len, 2);
        assert_eq!(meta.access_timestamp, AccessTimestamp::default());
        assert!(meta.fragment_checksums.is_empty());
    }

    #[test]
    fn test_chunk_meta_access_timestamp_roundtrip() {
        let ts = AccessTimestamp::new(100, 200);
        let ser = ChunkMeta {
            pos: Position::new(GroupId::default(), 42),
            chain_ver: 3,
            chunk_ver: 5,
            len: 1024,
            timestamp: 100,
            access_timestamp: ts,
            etag: ETag::from(b"tag".as_slice()),
            ..Default::default()
        };
        let bytes: derse::DownwardBytes = ser.serialize().unwrap();
        let der = ChunkMeta::deserialize(&bytes[..]).unwrap();
        assert_eq!(ser, der);
        assert_eq!(der.access_timestamp, ts);
        assert_eq!(der.access_timestamp.primary_ts(), 100);
        assert_eq!(der.access_timestamp.secondary_ts(), 200);
    }
}
