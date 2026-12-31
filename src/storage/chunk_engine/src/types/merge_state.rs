// 合并操作数解码失败时，使用引擎统一的反序列化错误携带上下文。
use super::super::*;
// 沿用 derse 的结构体边界和变长整数，使位图能与旧集合编码互读。
use derse::{Deserialize, Deserializer, Serialize, Serializer, VarInt64};

// 每种操作用四个 64 位字，与完整组位图的四段槽位一一对应。
/// 256 bits cover every position index inside one group.
const WORDS: usize = 4;
// 两个集合各自最多写两个计数字节和 256 个槽号，固定缓冲区足以容纳整个正文。
/// Two varint counts (at most two bytes each) plus two 256-byte position sets.
const BODY_CAPACITY: usize = 520;

// 同一组的多次变更可先折叠为两张掩码，直到完整合并时才需要读取原位图。
/// 256-bit acquire/release masks of the positions inside one group.
///
/// The on-disk encoding must stay identical to the historical
/// `HashSet<u8>` representation: a derse length-delimited struct body holding
/// the acquire set followed by the release set, each a varint count plus raw
/// position bytes. The bitmap is only an in-memory representation; the legacy
/// wire format is preserved byte for byte so old and new engines can read each
/// other's merge operands. Set counts and the body length use derse's
/// big-endian base-128 varints, reproduced exactly by `put_varint`. Trailing
/// fields may be omitted: derse's derived decoder defaults missing trailing
/// sets to empty, and this decoder mirrors that for historical operands.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MergeState {
    // 置一的槽需要标为占用，其余槽是否保留还要看释放掩码。
    pub acquire: [u64; WORDS],
    // 置一的槽需要清空，应用到组位图时这一步排在占用之后。
    pub release: [u64; WORDS],
}

// 将一个组内槽号加入指定操作集合，重复加入同一槽只保留一个标记。
#[inline]
fn set_bit(bits: &mut [u64; WORDS], pos: u8) {
    // 高两位选字，低六位选字内位置，按位或保留该字中的其他操作。
    bits[pos as usize >> 6] |= 1 << (pos & 63);
}

// 为集合元素个数写入高位组在前的变长整数，调用方用返回长度定位首个槽号。
/// Encodes `value` as derse's big-endian base-128 varint, returning its length.
#[inline]
fn put_varint(out: &mut [u8], mut value: u64) -> usize {
    // 每组承载七位数据，十组足以暂存任意 64 位无符号数。
    let mut groups = [0u8; 10];
    // 记录已拆出的七位组数，随后只反向输出有效部分。
    let mut len = 0;
    // 至少执行一次，让空集合的计数零也有一个明确的编码字节。
    loop {
        // 先取最低七位，暂时不设置表示后续还有数据的最高位。
        groups[len] = (value & 0x7f) as u8;
        // 把刚写入的组计入最终编码长度。
        len += 1;
        // 丢弃已保存的七位，下一轮继续取更高部分。
        value >>= 7;
        // 高位已无剩余数据时，不再写多余的前导零组。
        if value == 0 {
            // 结束拆分，转入按相反顺序输出的阶段。
            break;
        }
    }
    // 从最高有效组写起，使 derse 解码器能依次左移累积数值。
    for (index, group) in groups[..len].iter().rev().enumerate() {
        // Every byte but the last carries a continuation bit.
        // 后面还有组时置最高位，最后一个字节清除此位以结束当前整数。
        out[index] = group | if index + 1 < len { 0x80 } else { 0 };
    }
    // 返回实际写入字节数，区别于整数本身表示的元素个数。
    len
}

// 计算一个操作集合中不同槽号的数量。
#[inline]
fn count_bits(bits: &[u64; WORDS]) -> u64 {
    // 逐字累计置位数，让序列化计数与随后枚举的槽号数一致。
    bits.iter().map(|word| word.count_ones() as u64).sum()
}

// 构造单槽操作并按先后顺序合并，未涉及的槽保持原有变更。
impl MergeState {
    // 给完整合并和部分合并提供没有任何操作的初始值。
    pub fn empty() -> Self {
        // 两个数组默认全零，对已有组位图没有影响。
        Self::default()
    }

    // 从数据库提供的单条合并操作数恢复两张掩码。
    pub fn from(value: &[u8]) -> Result<Self> {
        // 按旧集合格式读取正文，解出的位图独立于输入切片。
        Self::deserialize(value)
            // 补充类型、入口和输入信息，合并回调遇到此错误会返回空结果。
            .map_err(|e| Error::deserialize_err("MergeState", "MergeState::from", value, e))
    }

    // 为元数据批次构造只占用一个物理槽的增量。
    pub fn acquire(pos: u8) -> Self {
        // 从空掩码起步，避免影响同组其他块的位置。
        let mut bits = Self::empty();
        // 只在占用集合中登记位置的最低字节。
        set_bit(&mut bits.acquire, pos);
        // 交给调用方序列化并按组键加入批次。
        bits
    }

    // 为位置移除构造只释放一个槽的增量。
    pub fn release(pos: u8) -> Self {
        // 起始时两个集合均为空，无须读取该组当前的占用状态。
        let mut bits = Self::empty();
        // 将目标槽记入释放集合，之后合并时可抵消较早的占用。
        set_bit(&mut bits.release, pos);
        // 返回待合并的操作数，内存槽位能否复用还取决于引用是否释放。
        bits
    }

    // 把右侧操作接在已累计的变更之后，同一槽的最终状态取决于操作顺序。
    /// Applies `right` after `self`: an acquire sets the bit and clears the
    /// release mark, a later release clears the bit and sets the release mark.
    /// Bitwise equivalent of the historical per-position HashSet loop.
    pub fn merge(&mut self, right: &Self) {
        // 每轮并行处理一个字覆盖的 64 个槽，其他字留给后续轮次。
        for index in 0..WORDS {
            // 取出本轮较晚发生的占用操作。
            let acquire = right.acquire[index];
            // 累计新增占用，同时保留此前对其他槽的占用。
            self.acquire[index] |= acquire;
            // 抹掉同一槽较早的释放，避免新占用在完整合并时被清除。
            self.release[index] &= !acquire;
            // 再取本轮释放掩码，使同一操作数内的释放排在占用之后。
            let release = right.release[index];
            // 记住所有这次要求释放的槽。
            self.release[index] |= release;
            // 撤销这些槽先前或本轮的占用标记，保留其他槽的历史结果。
            self.acquire[index] &= !release;
        }
    }

    // 将一张掩码还原成旧格式的元素个数和连续单字节槽号。
    fn encode_set(bits: &[u64; WORDS], out: &mut [u8]) -> usize {
        // 先写去重后的槽数，写入游标从变长计数之后开始。
        let mut len = put_varint(out, count_bits(bits));
        // 按字序遍历四段槽位，使输出下标从小到大排列。
        for (index, word) in bits.iter().enumerate() {
            // 用副本记录尚未输出的位，保留原掩码供后续合并。
            let mut pending = *word;
            // 只枚举置一的位，空字无需写任何槽号。
            while pending != 0 {
                // 找到当前字中尚未输出的最小位号。
                let bit = pending.trailing_zeros() as usize;
                // 加上该字的起始槽号，结果最大为 255，恰能存入一个字节。
                out[len] = (index * 64 + bit) as u8;
                // 每写出一个槽号，下一次写入位置后移一个字节。
                len += 1;
                // 清掉最低的置位，让下一轮从下一个待输出槽继续。
                pending &= pending - 1;
            }
        }
        // 返回包含计数前缀在内的总长度，供下一个集合紧接着写入。
        len
    }
}

// 将内存掩码编码为数据库可继续合并的旧版操作数。
impl Serialize for MergeState {
    // 在本地拼好两个集合，再交给从后向前写入的序列化器。
    fn serialize_to<S: Serializer>(&self, serializer: &mut S) -> derse::Result<()> {
        // 正文暂存区按两个集合都覆盖整组的情况预留，外层长度单独写入。
        let mut body = [0u8; BODY_CAPACITY];
        // 占用集合放在正文开头，解码端按相同顺序识别字段。
        let mut len = Self::encode_set(&self.acquire, &mut body);
        // 从占用集合末尾追加释放集合，累计得到实际正文长度。
        len += Self::encode_set(&self.release, &mut body[len..]);
        // The serializer prepends, so write the body before its length prefix.
        // 仅前插已使用的正文，缓冲区写入失败时直接返回错误。
        serializer.prepend(&body[..len])?;
        // 最后前插正文的字节数，使读端能一次划出整条记录的范围。
        VarInt64(len as u64).serialize_to(serializer)
    }
}

// 按旧版结构体边界读取操作数，并兼容缺省尾字段和新追加的字段。
impl<'a> Deserialize<'a> for MergeState {
    // 从外层游标消费一条记录，返回持有自身位图的增量。
    fn deserialize_from<D: Deserializer<'a>>(buf: &mut D) -> derse::Result<Self> {
        // 先读正文长度，长度前缀不完整时立即向上传递错误。
        let VarInt64(body_len) = VarInt64::deserialize_from(buf)?;
        // 按声明长度截取子游标并推进外层输入，正文不足时不能当成省略字段。
        let mut body = buf.advance(body_len as usize)?;
        // 先将两种操作都设为空，让未出现的尾字段保留默认值。
        let mut state = Self::empty();
        // 先还原占用再还原释放，每轮只向当前字段的掩码写位。
        for bits in [&mut state.acquire, &mut state.release] {
            // derse's derived struct decoder treats missing trailing fields as
            // default (empty) values, so truncated historical operands must
            // keep decoding instead of failing the whole merge.
            // 只有在读取下一个字段之前正文恰好耗尽，才允许省略其余集合。
            if body.is_empty() {
                // 停止读字段，保留已经解出的操作和其余空掩码。
                break;
            }
            // 字段已经起始就必须读到完整的元素计数，否则解码失败。
            let VarInt64(count) = VarInt64::deserialize_from(&mut body)?;
            // 一次取足声明数量的槽号再逐个遍历，缺少任意一个字节都会返回错误。
            for &pos in body.pop(count as usize)?.as_ref() {
                // 将每个槽号映射到对应位，重复槽号自然合并为一次操作。
                set_bit(bits, pos);
            }
        }
        // Remaining body bytes are future trailing fields; the outer cursor has
        // already moved past the whole body, so they are skipped like derse does.
        // 返回已知的两个集合，子游标内未识别的尾部字节不会影响下一条记录。
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use derse::{Deserialize, DownwardBytes, Serialize, VarInt64};
    use std::collections::HashSet;

    /// Historical representation, kept only to verify byte-level compatibility.
    #[derive(Debug, PartialEq, derse::Deserialize, derse::Serialize)]
    struct LegacyMergeState {
        acquire: HashSet<u8>,
        release: HashSet<u8>,
    }

    /// A newer writer could append a trailing field; derse struct bodies are
    /// length-delimited so old readers must ignore it.
    #[derive(derse::Deserialize, derse::Serialize)]
    struct LegacyMergeStateWithExtra {
        acquire: HashSet<u8>,
        release: HashSet<u8>,
        extra: u8,
    }

    fn positions(bits: &[u64; WORDS]) -> HashSet<u8> {
        let mut out = HashSet::new();
        for (index, word) in bits.iter().enumerate() {
            let mut pending = *word;
            while pending != 0 {
                let bit = pending.trailing_zeros() as usize;
                out.insert((index * 64 + bit) as u8);
                pending &= pending - 1;
            }
        }
        out
    }

    #[test]
    fn wire_format_matches_legacy_single_bit() {
        // Golden bytes from the historical HashSet serialization.
        let empty = MergeState::empty().serialize::<DownwardBytes>().unwrap();
        assert_eq!(empty.as_slice(), &[2, 0, 0]);
        let acquire = MergeState::acquire(5).serialize::<DownwardBytes>().unwrap();
        assert_eq!(acquire.as_slice(), &[3, 1, 5, 0]);
        let release = MergeState::release(3).serialize::<DownwardBytes>().unwrap();
        assert_eq!(release.as_slice(), &[3, 0, 1, 3]);

        for pos in 0..=255u8 {
            for state in [MergeState::acquire(pos), MergeState::release(pos)] {
                let bytes = state.serialize::<DownwardBytes>().unwrap();
                let legacy: LegacyMergeState =
                    LegacyMergeState::deserialize(bytes.as_slice()).unwrap();
                assert_eq!(legacy.acquire, positions(&state.acquire));
                assert_eq!(legacy.release, positions(&state.release));
                assert_eq!(MergeState::from(bytes.as_slice()).unwrap(), state);
            }
        }
    }

    #[test]
    fn wire_format_matches_legacy_multi_bit() {
        let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..500 {
            let mut state = MergeState::empty();
            for _ in 0..8 {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let pos = (rng & 0xff) as u8;
                state.merge(&if rng & 0x100 == 0 {
                    MergeState::acquire(pos)
                } else {
                    MergeState::release(pos)
                });
            }
            let bytes = state.serialize::<DownwardBytes>().unwrap();
            let legacy: LegacyMergeState = LegacyMergeState::deserialize(bytes.as_slice()).unwrap();
            assert_eq!(legacy.acquire, positions(&state.acquire));
            assert_eq!(legacy.release, positions(&state.release));

            // Old writer -> new reader, including arbitrary HashSet order.
            let legacy = LegacyMergeState {
                acquire: positions(&state.acquire),
                release: positions(&state.release),
            };
            let bytes = legacy.serialize::<DownwardBytes>().unwrap();
            assert_eq!(MergeState::from(bytes.as_slice()).unwrap(), state);
        }
    }

    #[test]
    fn put_varint_matches_derse_varint64() {
        for value in [0u64, 1, 127, 128, 255, 256, 16_383, 16_384, u64::MAX] {
            let mut out = [0u8; 10];
            let len = put_varint(&mut out, value);
            let encoded = VarInt64(value).serialize::<DownwardBytes>().unwrap();
            assert_eq!(&out[..len], encoded.as_slice(), "varint {value}");
            let mut input = encoded.as_slice();
            assert_eq!(
                VarInt64::deserialize_from(&mut input).unwrap(),
                VarInt64(value)
            );
        }
    }

    /// A set with at least 128 positions makes the set count and the body
    /// length two-byte varints; that path must stay byte-compatible with the
    /// legacy encoder too.
    #[test]
    fn wire_format_matches_legacy_large_sets() {
        let mut state = MergeState::empty();
        for pos in 0..=199u8 {
            state.merge(&MergeState::acquire(pos));
        }
        state.merge(&MergeState::release(255));
        let bytes = state.serialize::<DownwardBytes>().unwrap();

        let mut header = bytes.as_slice();
        let VarInt64(body_len) = VarInt64::deserialize_from(&mut header).unwrap();
        assert_eq!(header.len(), body_len as usize);
        assert!(body_len >= 128);
        let VarInt64(acquire_count) = VarInt64::deserialize_from(&mut header).unwrap();
        assert_eq!(acquire_count, 200);
        assert!(acquire_count >= 128);

        let legacy: LegacyMergeState = LegacyMergeState::deserialize(bytes.as_slice()).unwrap();
        assert_eq!(legacy.acquire, positions(&state.acquire));
        assert_eq!(legacy.release, positions(&state.release));

        let legacy_bytes = legacy.serialize::<DownwardBytes>().unwrap();
        assert_eq!(MergeState::from(legacy_bytes.as_slice()).unwrap(), state);
    }

    #[test]
    fn trailing_body_fields_are_ignored() {
        let legacy = LegacyMergeStateWithExtra {
            acquire: HashSet::from([7, 250]),
            release: HashSet::from([9]),
            extra: 1,
        };
        let bytes = legacy.serialize::<DownwardBytes>().unwrap();
        let mut expected = MergeState::empty();
        expected.merge(&MergeState::acquire(7));
        expected.merge(&MergeState::acquire(250));
        expected.merge(&MergeState::release(9));
        assert_eq!(MergeState::from(bytes.as_slice()).unwrap(), expected);
    }

    #[test]
    fn malformed_operands_are_rejected() {
        assert!(MergeState::from(&[]).is_err());
        // Body length exceeds the input.
        assert!(MergeState::from(&[5, 0, 0]).is_err());
        // A set count exceeds the remaining body.
        assert!(MergeState::from(&[2, 5, 0]).is_err());
        // The declared body is shorter than the input body.
        assert!(MergeState::from(&[2, 1]).is_err());
    }

    /// derse's derived decoder accepts operands whose trailing sets were
    /// omitted (body length shorter than the full struct). The hand-written
    /// decoder must accept and decode exactly the same byte sequences.
    #[test]
    fn truncated_trailing_fields_match_legacy_decoder() {
        for bytes in [
            &[][..],
            &[0][..],
            &[1][..],
            &[1, 0][..],
            &[2, 1, 5][..],
            &[2, 0, 0][..],
            &[2, 1, 5, 0][..],
            &[3, 1, 5][..],
            &[3, 1, 5, 0][..],
            &[3, 1, 5, 0, 9][..],
            &[2, 0][..],
            &[2, 1][..],
            &[3, 1, 5, 1][..],
        ] {
            let legacy = LegacyMergeState::deserialize(bytes);
            let new = MergeState::from(bytes);
            match (legacy, new) {
                (Ok(legacy), Ok(new)) => {
                    assert_eq!(legacy.acquire, positions(&new.acquire), "{bytes:02x?}");
                    assert_eq!(legacy.release, positions(&new.release), "{bytes:02x?}");
                }
                (Err(_), Err(_)) => {}
                (legacy, new) => panic!("decoder mismatch for {bytes:02x?}: {legacy:?} vs {new:?}"),
            }
        }
    }

    #[test]
    fn test_merge_bits() {
        fn group_bits_apply(mut bits: GroupState, merge_bits: &MergeState) -> GroupState {
            bits.update(merge_bits);
            bits
        }

        let state = GroupState::empty();

        assert_eq!(group_bits_apply(state, &MergeState::empty()), state);

        let acquire_first_bit = MergeState::acquire(0);
        let state_after_acquire = group_bits_apply(state, &acquire_first_bit);
        assert_eq!(state_after_acquire.as_bytes()[0], 1);
        assert_eq!(state_after_acquire.as_bytes()[1..], state.as_bytes()[1..]);

        let release_first_bit = MergeState::release(0);
        let state_after_release = group_bits_apply(state_after_acquire, &release_first_bit);
        assert_eq!(state_after_release, state);

        let mut merge_bits = acquire_first_bit;
        merge_bits.merge(&release_first_bit);
        assert_eq!(merge_bits, release_first_bit);
        assert_eq!(state, group_bits_apply(state, &merge_bits));

        let mut merge_bits = MergeState::empty();
        for i in 0..=255 {
            merge_bits.merge(&MergeState::acquire(i));
        }
        let full_state = group_bits_apply(state, &merge_bits);
        assert!(full_state.is_full());

        for i in 0..=255 {
            merge_bits.merge(&MergeState::release(i));
        }
        let empty_state = group_bits_apply(full_state, &merge_bits);
        assert_eq!(empty_state, state);

        assert!(MergeState::from(&[]).is_err());
    }
}
