use std::cmp::Ordering;

use crate::{Bytes, ChunkMeta, MetaKey};

/// The metadata needed to compare chunks during resynchronization.
// 同步扫描只复制跨副本比对所需的四项信息，无需保留块正文或物理位置。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncChunkMeta {
    // 记录这次块更新所属的复制链版本。
    pub chain_ver: u32,
    // 保留块自身的更新版本，与复制链版本分开比较。
    pub chunk_ver: u32,
    // 携带整块内容的校验值，供副本间核对数据。
    pub checksum: u32,
    // 标记写入尚未提交，避免把覆盖已提交记录的在写条目当成稳定版本。
    pub uncommitted: bool,
}

// 让数据库记录和内存中在写的块共用同一套同步字段。
impl From<&ChunkMeta> for SyncChunkMeta {
    // 从借用的完整元数据中复制标量，结果不依赖原块句柄。
    fn from(meta: &ChunkMeta) -> Self {
        Self {
            // 按原值保留两个版本号，跨语言接口也分别导出这两个字段。
            chain_ver: meta.chain_ver,
            chunk_ver: meta.chunk_ver,
            // 取整块校验值，同步页不携带分片列表。
            checksum: meta.checksum,
            // 沿用来源记录的提交状态，不能仅凭版本号推断是否已提交。
            uncommitted: meta.uncommitted,
        }
    }
}

/// Compare logical chunk IDs in committed-key scan order.
///
/// IDs exclude the engine's namespace prefix, so the first byte is the encoding
/// marker. IDs beginning with >= 0x80 precede legacy IDs and follow ordinary
/// ascending byte order. Legacy IDs retain their complemented-byte order.
/// An empty ID precedes both regions; a prefix always precedes its extensions.
/// All sync filtering, merging and pagination use this same committed-key order.
// 让过滤、合并和翻页都遵循已提交键的顺序，新编码区在旧编码区之前。
pub fn compare_sync_chunk_ids(left: &[u8], right: &[u8]) -> Ordering {
    // 标识已去掉命名空间，前缀长度传零使首字节决定编码方式，再逐字节比较编码结果。
    MetaKey::encoded_chunk_id(left, 0).cmp(MetaKey::encoded_chunk_id(right, 0))
}

/// A logical scan position, independent of the replica and namespace prefix.
///
/// `Start` precedes every ID and `End` follows every ID. `ChunkId` holds the
/// original binary ID **without** the namespace prefix. An empty ID is a valid
/// position distinct from both sentinels. Boundaries use committed-key order;
/// see [`compare_sync_chunk_ids`].
// 用显式哨兵区分扫描起止与真实的空标识，跨副本传递时无需携带目标前缀。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncChunkBoundary {
    // 位于所有真实标识之前，可从命名空间开头扫描。
    Start,
    // 持有未编码的逻辑标识，空字节串也表示一个真实位置。
    ChunkId(Bytes),
    // 位于全部标识之后，用作无更小上界时的排他终点。
    End,
}

// 在写列表过滤时可直接拿边界和借用的逻辑标识比较。
impl SyncChunkBoundary {
    // 返回边界相对候选标识的顺序，起点允许相等，终点必须严格大于候选。
    pub(crate) fn cmp_chunk_id(&self, id: &[u8]) -> Ordering {
        // 按边界种类判断，只有实际标识才需要执行键编码。
        match self {
            // 起始哨兵小于任何候选，包括空标识。
            Self::Start => Ordering::Less,
            // 使用与数据库扫描相同的比较函数，避免旧编码区的顺序颠倒。
            Self::ChunkId(boundary_id) => compare_sync_chunk_ids(boundary_id, id),
            // 结束哨兵大于所有候选，因此作为上界时不会截掉最后一项。
            Self::End => Ordering::Greater,
        }
    }
}

// 为任意两个分页边界定义全序，便于校验请求区间。
impl Ord for SyncChunkBoundary {
    // 先处理哨兵，再按已提交键顺序比较两个真实位置。
    fn cmp(&self, other: &Self) -> Ordering {
        use SyncChunkBoundary::*;
        // 按匹配顺序优先排除相同哨兵，防止后续通配分支误判。
        match (self, other) {
            // 两个相同哨兵构成空区间，扫描可直接返回空页。
            (Start, Start) | (End, End) => Ordering::Equal,
            // 左侧为起点或右侧为终点时，除已排除的相等情形外左侧较小。
            (Start, _) | (_, End) => Ordering::Less,
            // 左侧为终点或右侧为起点时，剩余情形均为左侧较大。
            (End, _) | (_, Start) => Ordering::Greater,
            // 两个实际位置复用页内排序规则，保证续页与扫描方向一致。
            (ChunkId(left), ChunkId(right)) => compare_sync_chunk_ids(left, right),
        }
    }
}

// 让区间关系运算沿用边界的全序定义。
impl PartialOrd for SyncChunkBoundary {
    // 任何两种边界都可比较，因此始终返回确定的顺序。
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A complete view of `[begin, covered_end)` for one sync-page call.
///
/// IDs exclude the namespace prefix and entries follow [`compare_sync_chunk_ids`].
/// Writing entries override committed entries with the same ID, including
/// uncommitted deletions and retained aborted writes. The committed limit does
/// not bound writing entries, so `entries.len()` may exceed that limit.
///
/// Each call creates a new view. Pages and retries do not share a snapshot.
// 每次调用单独取得一页视图，引擎在持有在写表分片锁时建立数据库迭代器，跨页不共用快照。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncChunkPage {
    // 按已提交键顺序列出逻辑标识和摘要，同名在写项覆盖已提交项，新增在写项可使总数超过限额。
    pub entries: Vec<(Bytes, SyncChunkMeta)>,
    /// Exclusive coverage end and inclusive start for the next page.
    // 达到已提交条数上限时用首个未消费的标识续页，本页也排除该处的在写项。
    pub covered_end: SyncChunkBoundary,
    /// Whether `covered_end` equals the requested exclusive upper bound.
    // 只有覆盖到请求的排他上界才为真，不能根据合并后的条目数量推断。
    pub reached_upper_bound: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sync_id_order_matches_committed_keys() {
        let mut ids: Vec<Vec<u8>> = vec![vec![]];
        for byte in [0x00, 0x01, 0x7f, 0x80, 0x81, 0xfe, 0xff] {
            ids.push(vec![byte]);
            for second in [0x00, 0x01, 0x7f, 0xfe, 0xff] {
                ids.push(vec![byte, second]);
                ids.push(vec![byte, second, 0x00]);
                ids.push(vec![byte, second, 0xff]);
            }
        }
        for left in &ids {
            for right in &ids {
                assert_eq!(
                    compare_sync_chunk_ids(left, right),
                    MetaKey::chunk_meta_key(left, 0)
                        .as_ref()
                        .cmp(MetaKey::chunk_meta_key(right, 0).as_ref()),
                    "left={left:?}, right={right:?}"
                );
            }
        }
        assert_eq!(compare_sync_chunk_ids(&[0xff], &[0]), Ordering::Less);
        assert_eq!(compare_sync_chunk_ids(&[0xff], &[0xff, 0]), Ordering::Less);
        assert_eq!(
            compare_sync_chunk_ids(&[0x80, 0xff], &[0x81]),
            Ordering::Less
        );
        assert_eq!(
            compare_sync_chunk_ids(&[0x80, 0], &[0x80, 0xff]),
            Ordering::Less
        );
        assert_eq!(
            compare_sync_chunk_ids(&[0x7f, 0], &[0x7f, 0xff]),
            Ordering::Greater
        );
    }

    #[test]
    fn test_sync_boundaries_distinguish_empty_id_and_sentinels() {
        let positions = [
            SyncChunkBoundary::Start,
            SyncChunkBoundary::ChunkId(Bytes::new()),
            SyncChunkBoundary::ChunkId(Bytes::from([0x80].as_slice())),
            SyncChunkBoundary::ChunkId(Bytes::from([0x80, 0].as_slice())),
            SyncChunkBoundary::ChunkId(Bytes::from([0x80, 0xff].as_slice())),
            SyncChunkBoundary::ChunkId(Bytes::from([0xff].as_slice())),
            SyncChunkBoundary::ChunkId(Bytes::from([0xff, 0].as_slice())),
            SyncChunkBoundary::ChunkId(Bytes::from([0x7f].as_slice())),
            SyncChunkBoundary::ChunkId(Bytes::from([0].as_slice())),
            SyncChunkBoundary::End,
        ];
        for (left_index, left) in positions.iter().enumerate() {
            for (right_index, right) in positions.iter().enumerate() {
                assert_eq!(left.cmp(right), left_index.cmp(&right_index));
                assert_eq!(left.partial_cmp(right), Some(left.cmp(right)));
                if let SyncChunkBoundary::ChunkId(id) = right {
                    assert_eq!(left.cmp_chunk_id(id), left.cmp(right));
                }
            }
        }
    }
}
