use super::super::{Bytes, Error, GroupId, Position, Result};
use byteorder::{BigEndian, ByteOrder};

// MetaKey 自持键字节，短键可放在 Bytes 的 28 字节内联空间中，构造后不再借用原始块 ID。
pub struct MetaKey(Bytes);

// 同一 RocksDB 中用首字节区分记录类型，后续字节决定该类型内的扫描顺序。
impl MetaKey {
    // 主记录按编码后的块 ID 定位，值为序列化的 ChunkMeta。
    pub const CHUNK_META_KEY_PREFIX: u8 = 1;
    // 每个分配组共用一个位图键，合并回调据此选择槽位占用规则。
    pub const GROUP_BITS_KEY_PERFIX: u8 = 2;
    // 位置反查索引把物理槽位映射回原始块 ID。
    pub const POS_TO_CHUNK_KEY_PREFIX: u8 = 3;
    // 按命名空间累计已提交位置的容量，恢复时的临时占位不计入用量。
    pub const USED_SIZE_KEY_PREFIX: u8 = 4;
    // 此单字节键保存固定的命名空间长度，打开库时据此核对编码分界。
    pub const USED_SIZE_PREFIX_LEN_KEY: u8 = 5;
    // 非内联块按命名空间和元数据时间建立范围索引。
    pub const TIMESTAMP_KEY_PREFIX: u8 = 6;
    // pub const WRITING_CHUNK_KEY_PREFIX: u8 = 7;
    // 单独保存库格式版本，打开时据此选择升级和校验路径。
    pub const VERSION_KEY: u8 = 8;
    // 写入日志按块 ID 保存待提交的元数据和删除标志。
    pub const WRITING_CHUNK_KEY_PREFIX: u8 = 9;
    // 分片校验和回填队列用键标识待处理块，值为空。
    pub const BACKFILL_KEY_PREFIX: u8 = 10;
    // 旧脏键在类型字节后直接存原始块 ID，清理时不受轮次上限限制。
    pub const DIRTY_CHUNK_KEY_PREFIX: u8 = 11;
    // 访问时间与次数独立更新，键内块 ID 的顺序与主记录一致。
    pub const ACCESS_TIMESTAMP_KEY_PREFIX: u8 = 12;
    // 带轮次的脏标记使用独立首字节，避免把旧块 ID 的开头误读成轮次。
    pub const DIRTY_CHUNK_EPOCH_KEY_PREFIX: u8 = 20;
    pub const TEST_KEY_PREFIX: u8 = b'm';

    // 构造只含类型标记的键，既可直接查单例，也可继续追加索引字段。
    fn prefix(mark: u8) -> Self {
        let mut vec = Bytes::new();
        // 单例键到此结束，复合键的第一个字段从下标 1 开始。
        vec.push(mark);
        Self(vec)
    }

    // 扫描全部主记录时只限定类型，不限定命名空间。
    pub fn chunk_meta_key_prefix() -> Self {
        Self::prefix(Self::CHUNK_META_KEY_PREFIX)
    }

    // 只编码 ID 部分，让同步比较器和数据库键构造复用同一字节序。
    /// Encode the ID without a metadata-family prefix. Namespace bytes always
    /// retain their legacy complemented representation. A marker >= 0x80 is
    /// shifted into the lower half of the key space and its suffix stays in
    /// ascending byte order; lower markers retain the complete V3 encoding.
    /// Short namespace prefixes have no marker and are complemented throughout.
    pub(crate) fn encoded_chunk_id(
        chunk_id: &[u8],
        prefix_len: usize,
    ) -> impl Iterator<Item = u8> + '_ {
        // 同步比较器已去掉命名空间，传 0 让首字节决定顺序，扫描前缀未越过分界时则没有标记。
        let ordered = chunk_id.get(prefix_len).is_some_and(|byte| *byte >= 0x80);
        // 惰性遍历原始 ID，逐字节输出等长编码，比较时无需先构造完整键。
        chunk_id.iter().enumerate().map(move |(index, byte)| {
            // 旧模式覆盖整个 ID，两种模式的命名空间部分也都沿用取反规则。
            if !ordered || index < prefix_len {
                // 低半区的原始标记取反后落在高半区，与升序标记互不重叠。
                !byte
            // 升序模式只在命名空间后的第一个字节变换标记。
            } else if index == prefix_len {
                // 减去高位权值使同一命名空间内的升序键排在旧模式键之前。
                byte - 0x80
            } else {
                // 保留标记后的原字节，使同一标记下的后缀按原字典序排列。
                *byte
            }
        })
    }

    // 用库中固定的命名空间长度构造主记录的点查键或扫描前缀。
    pub fn chunk_meta_key(chunk_id: &[u8], prefix_len: usize) -> Self {
        // 先占用类型字节，使编码器的下标始终相对块 ID。
        let mut out = Self::chunk_meta_key_prefix();
        // 点查和前缀扫描共用此编码，不能把原始命名空间直接拼到类型字节后。
        out.0.extend(Self::encoded_chunk_id(chunk_id, prefix_len));
        out
    }

    // 还原主记录或访问记录的块 ID，调用方须提供含类型字节的键及写入时的分界。
    pub fn parse_chunk_meta_key(key: &[u8], prefix_len: usize) -> Bytes {
        // 跳过首字节而不检查类型，传入空切片会越界。
        let encoded = &key[1..];
        // 编码后低半区表示升序模式，缺少标记时按全取反规则还原。
        let ordered = encoded.get(prefix_len).is_some_and(|byte| *byte < 0x80);
        encoded
            .iter()
            .enumerate()
            .map(|(index, byte)| {
                // 旧模式的全部字节和升序模式的命名空间都需要再次取反。
                if !ordered || index < prefix_len {
                    !byte
                } else if index == prefix_len {
                    // 仅把标记移回高半区，后缀不参与这次加法。
                    byte + 0x80
                } else {
                    *byte
                }
            })
            // 收集为独立的 Bytes，数据库迭代器前进后仍能使用该 ID。
            .collect()
    }

    // 构造 V3 旧键供格式核查，不能用它查找采用升序标记的新记录。
    /// The original all-complemented representation, for V3 format inspection
    /// and migration only. Normal engine lookups must use `chunk_meta_key`.
    pub fn v3_chunk_meta_key(chunk_id: &[u8]) -> Self {
        // 旧格式与混合格式共用主记录首字节，差异只在 ID 编码。
        let mut out = Self::chunk_meta_key_prefix();
        // 旧格式不区分命名空间、标记和后缀，遍历整个块 ID。
        for byte in chunk_id {
            // 即使原始标记落在高半区也取反，保留旧库的实际键形态。
            out.0.push(!byte);
        }
        out
    }

    // 旧库中编码标记小于 0x80 意味着原标记高位为 1，升级检查按 V3 还原并拒绝升级。
    pub fn parse_v3_chunk_meta_key(key: &[u8]) -> Bytes {
        // 旧库升级登记回填任务时也要用还原后的原始 ID。
        let mut out = Bytes::new();
        // 跳过调用方已识别的类型字节，主记录和访问记录均可使用。
        for num in &key[1..] {
            // 逐字节撤销旧编码，不根据标记切换规则。
            out.push(!num);
        }
        out
    }

    // 获取覆盖所有块规格的组位图扫描前缀。
    pub fn group_bits_key_prefix() -> Self {
        Self::prefix(Self::GROUP_BITS_KEY_PERFIX)
    }

    // 分配器加载某一块规格的组时，用高四字节限定扫描范围。
    pub fn group_bits_chunk_size_prefix(group_id: GroupId) -> Self {
        let mut out = Self::group_bits_key_prefix();
        // GroupId 的前四字节是每槽容量（字节），分配器按组号、集群号的顺序找出缺失的组。
        out.0.extend_from_slice(&group_id.to_be_bytes()[..4]);
        out
    }

    // 为一个具体分配组构造读写占用位图的完整键。
    pub fn group_bits_key(group_id: GroupId) -> Self {
        let mut out = Self::group_bits_key_prefix();
        // 大端 GroupId 依次占用 4 字节块大小、3 字节组号和 1 字节集群号。
        out.0.extend_from_slice(&group_id.to_be_bytes());
        out
    }

    // 从位图扫描结果恢复组标识，类型由扫描前缀限定。
    pub fn parse_group_bits_key(key: &[u8]) -> Result<GroupId> {
        // 完整键必须恰含一个类型字节和八字节组标识，规格前缀本身不能解析。
        if key.len() == std::mem::size_of::<u8>() + std::mem::size_of::<u64>() {
            // 按写入时的大端顺序读出全部组字段。
            let group_id = BigEndian::read_u64(&key[1..]);
            // 包装原始位模式，供分配器按组号和集群恢复状态。
            Ok(GroupId::from(group_id))
        } else {
            // 长度异常时携带原键返回元数据错误，中止本次组加载。
            Err(Error::MetaError(format!(
                "parse group bits key fail: {key:?}"
            )))
        }
    }

    // 为反查物理位置所属块的索引提供公共前缀。
    pub fn pos_to_chunk_key_prefix() -> Self {
        Self::prefix(Self::POS_TO_CHUNK_KEY_PREFIX)
    }

    // 构造覆盖同一组全部 256 个槽位的反查前缀。
    pub fn group_to_chunks_key_prefix(group_id: GroupId) -> Self {
        // 先选择位置索引，扫描结果的值才是块 ID。
        let mut out = Self::pos_to_chunk_key_prefix();
        // Position 将集群号移入块大小的低字节，直接截短 GroupId 会丢掉集群号。
        out.0
            .extend_from_slice(&Position::new(group_id, 0).to_be_bytes());
        // 去掉大端位置末尾的槽号，保留块规格、集群号和组号。
        out.0.pop();
        out
    }

    // 用完整位置定位所属块，恢复候选独占位置时若此键已指向其他块，便拒绝占位。
    pub fn pos_to_chunk_key(pos: Position) -> Self {
        let mut out = Self::pos_to_chunk_key_prefix();
        // 保留大端位置的末字节，使同一组内的各槽位可单独寻址。
        out.0.extend_from_slice(&pos.to_be_bytes());
        out
    }

    // 组扫描从完整反查键中恢复含槽号的物理位置。
    pub fn parse_pos_to_chunk_key(key: &[u8]) -> Result<Position> {
        // 只校验固定宽度，调用方须先用位置前缀筛选记录。
        if key.len() == std::mem::size_of::<u8>() + std::mem::size_of::<u64>() {
            // 略过类型字节，按大端恢复 Position 以便提取组和槽号。
            Ok(Position::from(BigEndian::read_u64(&key[1..])))
        } else {
            // 缺少槽号或带多余字节都返回元数据错误，避免按错误位置处理块。
            Err(Error::MetaError(format!(
                "parse pos to chunk key fail: {key:?}"
            )))
        }
    }

    // 用量计数按类型聚集，合并回调通过首字节识别有符号字节增量。
    pub fn used_size_key_prefix() -> Self {
        Self::prefix(Self::USED_SIZE_KEY_PREFIX)
    }

    // 批量更新和查询用同一原始命名空间定位已分配字节数。
    pub fn used_size_key(prefix: &[u8]) -> Self {
        let mut out = Self::used_size_key_prefix();
        // 直接追加前缀而不取反，零长度命名空间共用一个单字节计数键。
        out.0.extend_from_slice(prefix);
        out
    }

    // 定位全库唯一的前缀长度记录，读取方按小端 u32 解释其值。
    pub fn used_size_prefix_len_key() -> Self {
        // 键中不带命名空间，启动时可在确认前缀长度之前读取。
        Self::prefix(Self::USED_SIZE_PREFIX_LEN_KEY)
    }

    // 时间索引先按原始命名空间分段，每段内才按元数据时间排序。
    pub fn timestamp_key_prefix() -> Self {
        Self::prefix(Self::TIMESTAMP_KEY_PREFIX)
    }

    // 构造时间范围的查找下界，省略块后缀时从该时刻第一条记录开始。
    pub fn timestamp_key_filter(prefix: &[u8], timestamp: u64) -> Self {
        // 先选择时间索引，后续字段不沿用主键的混合编码。
        let mut out = Self::timestamp_key_prefix();
        // 原始命名空间排在时间之前，范围扫描可在切换命名空间时停止。
        out.0.extend_from_slice(prefix);
        // 大端微秒时间戳使字典序与时间先后相同，便于在排他上界停下。
        out.0.extend_from_slice(&timestamp.to_be_bytes());
        out
    }

    // 续查时下界须用上一页末项的时间，否则会在另一个微秒内按该 ID 截断结果。
    pub fn timestamp_key_extend_last_chunk_id(
        &mut self,
        last_chunk_id: Option<&[u8]>,
        prefix_len: usize,
    ) {
        // 首次查询没有末项，保留原下界以包含起始时刻的所有块。
        if let Some(chunk_id) = last_chunk_id {
            // 调用方须传同一命名空间的完整 ID，这里不比对前缀，长度不足会越界。
            self.0.extend_from_slice(&chunk_id[prefix_len..]);
            // 追加零后 seek 跳过末项，若另一个 ID 恰好多出一个零字节，仍能命中它。
            self.0.push(0);
        }
    }

    // 为非内联块建立时间索引，同一时刻用原始 ID 后缀区分各块。
    pub fn timestamp_key(timestamp: u64, chunk_id: &[u8], prefix_len: usize) -> Self {
        // 按固定分界切出命名空间，调用方须保证 ID 至少有这么多字节。
        let mut out = Self::timestamp_key_filter(&chunk_id[..prefix_len], timestamp);
        // 把剩余字节原样放在时间之后，分页时可直接用相同后缀构造游标。
        out.0.extend_from_slice(&chunk_id[prefix_len..]);
        out
    }

    // 从时间索引还原微秒时间戳和完整块 ID，类型及命名空间由扫描方筛选。
    pub fn parse_timestamp_key(key: &[u8], prefix_len: usize) -> Result<(u64, Bytes)> {
        // 固定开销为一个类型字节和八个时间字节，另需计入命名空间长度。
        const L: usize = std::mem::size_of::<u8>() + std::mem::size_of::<u64>();
        // check_chunk_id 允许 ID 恰等于命名空间，但这里要求时间之后至少还有一个 ID 字节。
        if key.len() > L + prefix_len {
            // 先复制类型字节之后的原始命名空间，作为返回 ID 的开头。
            let mut chunk_id = Bytes::from(&key[1..1 + prefix_len]);
            // 从命名空间末端读取八字节大端时间，不把后缀算入时间值。
            let timestamp = BigEndian::read_u64(&key[1 + prefix_len..]);
            // 跳过插入的时间字段，将余下字节接回原始 ID。
            chunk_id.extend_from_slice(&key[L + prefix_len..]);
            // query_chunks_by_timestamp 只在时间小于 end 时读取索引值，不回查独立的访问记录。
            Ok((timestamp, chunk_id))
        } else {
            // 解析失败会中断整页查询，调用方拿不到此前已收集的条目。
            Err(Error::MetaError(format!(
                "parse timestamp key fail: {key:?}"
            )))
        }
    }

    // 打开元数据库时通过固定键读取或更新格式版本。
    pub fn version_key() -> Self {
        // 版本号保存在值内，键本身不随升级改变。
        Self::prefix(Self::VERSION_KEY)
    }

    // 恢复扫描用独立前缀寻找尚未提交的写入日志。
    pub fn writing_chunk_key_prefix() -> Self {
        // 日志和已提交主记录可同时存在，首字节将两者分开。
        Self::prefix(Self::WRITING_CHUNK_KEY_PREFIX)
    }

    // 按原始 ID 定位候选版本，move_chunk_mut 仅在提交时删日志，迁移已提交块的位置时保留它。
    pub fn writing_chunk_key(chunk_id: &[u8]) -> Self {
        let mut out = Self::writing_chunk_key_prefix();
        // 原样保留块 ID，使日志前缀查找无需判断主键编码模式。
        out.0.extend_from_slice(chunk_id);
        out
    }

    // 从写入日志键取回待恢复块的原始 ID。
    pub fn parse_writing_chunk_key(key: &[u8]) -> Result<Bytes> {
        // 扫描方已检查类型，此处只要求首字节之后仍有内容。
        if key.len() > 1 {
            // 将 ID 复制出来，恢复流程可在迭代器移位后继续使用。
            Ok(Bytes::from(&key[1..]))
        } else {
            // 空键或仅含类型的键不能定位待恢复块，返回元数据错误。
            Err(Error::MetaError(format!(
                "parse writing chunk key fail: {key:?}"
            )))
        }
    }

    // 回填任务扫描和队列计数共用这一前缀。
    pub fn backfill_key_prefix() -> Self {
        Self::prefix(Self::BACKFILL_KEY_PREFIX)
    }

    // 以块 ID 作为回填任务身份，重复加入同一块会命中同一个键。
    pub fn backfill_key(chunk_id: &[u8]) -> Self {
        let mut out = Self::backfill_key_prefix();
        // 队列值为空，扫描方直接从首字节之后取得原始块 ID。
        out.0.extend_from_slice(chunk_id);
        out
    }

    // 兼容旧库中没有轮次的脏标记，清理时与新标记分开扫描。
    /// Legacy dirty markers, read and cleared but no longer written by Engine.
    pub fn dirty_chunk_key_prefix() -> Self {
        // 旧标记的首字节后直接跟块 ID，不能按新格式跳过八字节。
        Self::prefix(Self::DIRTY_CHUNK_KEY_PREFIX)
    }

    // 还原旧格式中每个块唯一的脏标记键。
    pub fn dirty_chunk_key(chunk_id: &[u8]) -> Self {
        let mut out = Self::dirty_chunk_key_prefix();
        // 完整保留任意二进制 ID，开头的字节也属于块标识。
        out.0.extend_from_slice(chunk_id);
        out
    }

    // 从历史脏标记中取回恢复或清理所需的块 ID。
    pub fn parse_dirty_chunk_key(key: &[u8]) -> Result<Bytes> {
        // 同时核对旧类型和非空 ID，使用 first 让空输入也走错误分支。
        if key.first() == Some(&Self::DIRTY_CHUNK_KEY_PREFIX) && key.len() > 1 {
            // 跳过旧标记后复制剩余全部字节，不解释其中的数值。
            Ok(Bytes::from(&key[1..]))
        } else {
            // 类型不符或缺失 ID 时中止遍历，避免按错误标识清理。
            Err(Error::MetaError(format!(
                "parse dirty chunk key fail: {key:?}"
            )))
        }
    }

    // 扫描带轮次的脏标记时，从所有轮次共同的首字节开始。
    pub fn dirty_chunk_epoch_key_prefix() -> Self {
        // 开库时 init_dirty_epoch 扫描这些键，从最大轮次的下一轮开始记脏。
        Self::prefix(Self::DIRTY_CHUNK_EPOCH_KEY_PREFIX)
    }

    // add_dirty_chunk_mut 在数据写完后读取轮次，同一块跨轮次写入会留下不同记录。
    /// Epoch comes first so a cleanup can stop before newer epochs.
    /// A separate prefix keeps arbitrary legacy chunk IDs unambiguous.
    pub fn dirty_chunk_epoch_key(epoch: u64, chunk_id: &[u8]) -> Self {
        // 使用新类型标记，使旧键无需迁移即可与新键共存。
        let mut out = Self::dirty_chunk_epoch_key_prefix();
        // 清理先推进轮次再同步，成功后按大端轮次扫描，遇到比推进前轮次更大的键就停止。
        out.0.extend_from_slice(&epoch.to_be_bytes());
        // 同一轮次内按原始 ID 区分块，同一块的重复标记共用一个键。
        out.0.extend_from_slice(chunk_id);
        out
    }

    // 校验新脏键并分离清理边界所需的轮次和恢复所需的块 ID。
    pub fn parse_dirty_chunk_epoch_key(key: &[u8]) -> Result<(u64, Bytes)> {
        // 一个类型字节加八字节轮次后至少要有一个 ID 字节，先检查再切片。
        if key.first() != Some(&Self::DIRTY_CHUNK_EPOCH_KEY_PREFIX) || key.len() <= 9 {
            // 把格式错误交给扫描方，避免将残缺记录当作可清理的块。
            return Err(Error::MetaError(format!(
                "parse dirty chunk epoch key fail: {key:?}"
            )));
        }
        // 固定读取第 1 至 8 字节为大端轮次，剩下的 ID 独立于迭代器保存。
        Ok((BigEndian::read_u64(&key[1..9]), Bytes::from(&key[9..])))
    }

    // 访问记录与主记录使用相同的 ID 排序，批量查询可同步推进两个有序序列。
    /// Uses the same marker-dependent encoding as `chunk_meta_key` so that keys
    /// under ACCESS_TIMESTAMP_KEY_PREFIX share the same ordering as
    /// CHUNK_META_KEY_PREFIX, enabling efficient two-pointer traversal.
    pub fn access_timestamp_key_prefix() -> Self {
        Self::prefix(Self::ACCESS_TIMESTAMP_KEY_PREFIX)
    }

    // 访问记录的值由小端 u64 时间和 u32 次数组成，更新它无需改写主键或时间索引。
    pub fn access_timestamp_key(chunk_id: &[u8], prefix_len: usize) -> Self {
        // merge_access_timestamps 按主记录顺序向前查找，依赖两类键对任意两个 ID 排序一致。
        let mut out = Self::chunk_meta_key(chunk_id, prefix_len);
        // 主键至少含一个类型字节，只替换该字节即可保留全部编码载荷。
        out.0[0] = Self::ACCESS_TIMESTAMP_KEY_PREFIX;
        out
    }
}

// 让数据库读写和迭代接口直接借用 MetaKey 持有的连续字节。
impl AsRef<[u8]> for MetaKey {
    // 返回切片的生命周期受键约束，调用时无需另行复制键。
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn marker_encoding_is_bijective_and_preserves_both_regions() {
        use super::MetaKey;
        use std::collections::BTreeSet;

        let suffixes: &[&[u8]] = &[
            &[],
            &[0],
            &[0, 0],
            &[0, 0xff],
            &[0x7f],
            &[0x80],
            &[0xff],
            &[0xff, 0],
            &[0xff, 0xff],
            &[0; 64],
            &[0xff; 64],
        ];
        for prefix in [b"".as_slice(), &[0xff], &[0x80, 0, 0xff]] {
            let mut encoded_ids = BTreeSet::new();
            let mut ordered = Vec::new();
            for marker in 0..=u8::MAX {
                for suffix in suffixes {
                    let id = [prefix, &[marker], *suffix].concat();
                    let key = MetaKey::chunk_meta_key(&id, prefix.len());
                    let access_key = MetaKey::access_timestamp_key(&id, prefix.len());
                    assert_eq!(
                        MetaKey::parse_chunk_meta_key(key.as_ref(), prefix.len()).as_ref(),
                        id
                    );
                    assert_eq!(
                        MetaKey::parse_chunk_meta_key(access_key.as_ref(), prefix.len()).as_ref(),
                        id
                    );
                    assert_eq!(&key.as_ref()[1..], &access_key.as_ref()[1..]);
                    assert!(
                        encoded_ids.insert(key.as_ref().to_vec()),
                        "collision for {id:?}"
                    );
                    let expected_marker = if marker < 0x80 {
                        !marker
                    } else {
                        marker - 0x80
                    };
                    assert_eq!(key.as_ref()[prefix.len() + 1], expected_marker);
                    if marker < 0x80 {
                        assert_eq!(key.as_ref(), MetaKey::v3_chunk_meta_key(&id).as_ref());
                    } else {
                        assert_eq!(&key.as_ref()[prefix.len() + 2..], *suffix);
                        ordered.push((id, key.as_ref().to_vec()));
                    }
                }
            }
            // An independent original-ID sort must equal stored-key order across
            // every new marker, including prefix-related IDs and binary suffixes.
            ordered.sort_by(|left, right| left.0.cmp(&right.0));
            assert!(ordered.windows(2).all(|pair| pair[0].1 < pair[1].1));
            let lowest_legacy = MetaKey::chunk_meta_key(&[prefix, &[0x7f]].concat(), prefix.len());
            assert!(ordered
                .iter()
                .all(|(_, key)| key.as_slice() < lowest_legacy.as_ref()));
        }
    }

    #[test]
    fn short_namespace_prefixes_do_not_select_an_encoding_mode() {
        use super::MetaKey;

        let id = [0xff, 0x80, 0, 0x7f];
        for prefix_len in 0..=id.len() {
            for length in 0..=prefix_len {
                let prefix = &id[..length];
                let key = MetaKey::chunk_meta_key(prefix, prefix_len);
                assert_eq!(key.as_ref(), MetaKey::v3_chunk_meta_key(prefix).as_ref());
                assert_eq!(
                    MetaKey::parse_chunk_meta_key(key.as_ref(), prefix_len).as_ref(),
                    prefix
                );
            }
        }
        assert_eq!(
            MetaKey::chunk_meta_key(&[0xff, 0x80, 0x80, 0, 0xff], 2).as_ref(),
            &[MetaKey::CHUNK_META_KEY_PREFIX, 0, 0x7f, 0, 0, 0xff]
        );
    }

    #[test]
    fn test_meta_key_create() {
        use super::super::super::*;

        let prefix = MetaKey::chunk_meta_key_prefix();
        assert_eq!(prefix.as_ref(), [MetaKey::CHUNK_META_KEY_PREFIX]);

        let meta_key = MetaKey::chunk_meta_key(&[1, 2, 3, 4], 0);
        assert_eq!(
            meta_key.as_ref(),
            [MetaKey::CHUNK_META_KEY_PREFIX, !1, !2, !3, !4]
        );

        let group_id = GroupId::new(CHUNK_SIZE_NORMAL, 1, 2);
        let pos = Position::new(group_id, 3);
        let pos_to_chunk_key = MetaKey::pos_to_chunk_key(pos);
        assert_eq!(pos_to_chunk_key.as_ref().len(), 1 + 8);
        let parsed_pos = MetaKey::parse_pos_to_chunk_key(pos_to_chunk_key.as_ref()).unwrap();
        assert_eq!(pos, parsed_pos);

        let group_to_chunks_key_prefix = MetaKey::group_to_chunks_key_prefix(group_id);
        assert_eq!(group_to_chunks_key_prefix.as_ref().len(), 8);

        assert!(MetaKey::parse_group_bits_key(&[]).is_err());
        assert!(MetaKey::parse_pos_to_chunk_key(&[]).is_err());

        let timestamp_key = MetaKey::timestamp_key(1024, &[1, 2, 3, 4], 2);
        let (timestamp, chunk) = MetaKey::parse_timestamp_key(&timestamp_key.0, 2).unwrap();
        assert_eq!(timestamp, 1024);
        assert_eq!(chunk, [1, 2, 3, 4].as_slice());

        MetaKey::parse_timestamp_key(&[MetaKey::TIMESTAMP_KEY_PREFIX, 0, 1, 2, 3, 4, 5, 6, 7], 0)
            .unwrap_err();

        MetaKey::parse_writing_chunk_key(MetaKey::writing_chunk_key_prefix().as_ref()).unwrap_err();

        // Test dirty chunk key functions
        let dirty_key = MetaKey::dirty_chunk_key(&[1, 2, 3, 4]);
        assert_eq!(
            dirty_key.as_ref(),
            [MetaKey::DIRTY_CHUNK_KEY_PREFIX, 1, 2, 3, 4]
        );
        let parsed_dirty = MetaKey::parse_dirty_chunk_key(dirty_key.as_ref()).unwrap();
        assert_eq!(parsed_dirty.as_slice(), &[1, 2, 3, 4]);

        MetaKey::parse_dirty_chunk_key(MetaKey::dirty_chunk_key_prefix().as_ref()).unwrap_err();
    }
}
