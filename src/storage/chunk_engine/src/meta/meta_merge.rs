use byteorder::{ByteOrder, LittleEndian};
use derse::{DownwardBytes, Serialize};

use super::super::{GroupState, MergeState, MetaKey};

// MetaStore 打开 RocksDB 时注册的无状态合并算子，每次回调只处理同一键的操作数。
pub struct MetaMergeOp;

// 完整合并返回可读取的值，部分合并返回能继续参与合并的操作数。
impl super::MergeOp for MetaMergeOp {
    // 将可选旧值与按序传入的增量合成新值，返回的缓冲区独立于回调借用的输入。
    fn full_merge<'a>(
        key: &[u8],
        value: Option<&[u8]>,
        operands: impl Iterator<Item = &'a [u8]>,
    ) -> Option<Vec<u8>> {
        // 引擎生成的键至少含类型字节，直接取首字节分派，空键会越界。
        match key[0] {
            // 组位图的旧值是占用位图，操作数则分别记录申请和释放的槽号。
            MetaKey::GROUP_BITS_KEY_PERFIX => {
                // 从没有任何槽位变更开始，以便保留旧位图中未被操作的槽。
                let mut merge_bits = MergeState::empty();
                // 按传入顺序折叠同组操作，同一槽位后来的申请或释放覆盖先前决定。
                for op in operands {
                    // 解码失败立即返回 None，同一操作数内先合入申请再合入释放。
                    merge_bits.merge(&MergeState::from(op).ok()?);
                }

                // 有旧值时必须以它为基础，不能只保留本次修改涉及的槽位。
                let mut bits = if let Some(group_bits) = value {
                    // 旧位图须恰为 32 字节，长度异常则整次合并失败而非重置占用状态。
                    GroupState::from(group_bits).ok()?
                } else {
                    // 键尚无基值时从 256 个槽位全部空闲开始。
                    GroupState::empty()
                };
                // 将申请槽的占用位设为 1，释放槽的占用位清零，再重新统计已占用槽数。
                bits.update(&merge_bits);
                // 只复制位图本体交还数据库，内存中的占用计数由读取方重新计算。
                Some(Vec::from(bits.as_bytes()))
            }
            // 同一命名空间的用量按物理分配字节累加，释放位置会产生负增量。
            MetaKey::USED_SIZE_KEY_PREFIX => {
                // 用有符号总数容纳正负差额，尚无历史用量时基数为零。
                let mut total = 0i64;
                // 遍历该键积累的各批差额，包括此前部分合并产生的净变化。
                for op in operands {
                    // 每个差额必须恰为八字节，防止短读或忽略多余字节。
                    if op.len() != std::mem::size_of_val(&total) {
                        // 任何一项宽度错误都拒绝生成总量，不能跳过该项继续计数。
                        return None;
                    }
                    // 按 MetaBatch 写入的小端有符号格式累加，保留释放产生的负号。
                    total += LittleEndian::read_i64(op);
                }
                // 只有完整合并计入已有总量，键不存在时直接使用本轮净变化。
                if let Some(value) = value {
                    // 对旧值也检查八字节宽度，防止把异常计数当作有效基数。
                    if value.len() != std::mem::size_of_val(&total) {
                        // 旧值无效时返回合并失败，不用本轮差额覆盖历史用量。
                        return None;
                    }
                    // 旧值仅加一次，此处不对负结果做归零处理。
                    total += LittleEndian::read_i64(value);
                }
                // 为最终计数预留一个 i64 的空间，结果大小与增量个数无关。
                let mut vec = Vec::with_capacity(std::mem::size_of_val(&total));
                // 按小端写回八字节，查询端会将同一位模式读作 u64。
                vec.extend_from_slice(&total.to_le_bytes());
                // 交还独立的总量字节，后续完整合并可把它作为旧值。
                Some(vec)
            }
            MetaKey::TEST_KEY_PREFIX => {
                let mut out = Vec::<u8>::new();
                if let Some(value) = value {
                    out.extend_from_slice(value);
                }
                for op in operands {
                    out.extend_from_slice(op);
                }
                Some(out)
            }
            // 其他记录类型没有完整合并规则，返回 None 表示无法生成该键的值。
            _ => None,
        }
    }

    // 不读取旧值，只将一段连续增量压缩成一个可替代它们的操作数。
    fn partial_merge<'a>(key: &[u8], operands: impl Iterator<Item = &'a [u8]>) -> Option<Vec<u8>> {
        // 按非空键的类型选择压缩规则，回调不需要解析具体组号或命名空间。
        match key[0] {
            // 位图增量须保留申请和释放两类信息，才能在未知旧值时组合。
            MetaKey::GROUP_BITS_KEY_PERFIX => {
                // 两组掩码初始均为空，区分未触及的槽与明确释放的槽。
                let mut merge_bits = MergeState::empty();
                // 按原顺序合并每次变更，避免较早的释放覆盖后来重新申请的槽。
                for op in operands {
                    // 逐项解码后覆盖同槽的旧决定，坏操作数会使本次压缩返回 None。
                    merge_bits.merge(&MergeState::from(op).ok()?);
                }

                // 按兼容旧格式的槽号集合重新序列化，后续回调仍用 MergeState 解码。
                if let Ok(bytes) = merge_bits.serialize::<DownwardBytes>() {
                    // 复制序列化后的有效区间，使返回值不依赖临时缓冲区。
                    Some(Vec::from(bytes.as_slice()))
                } else {
                    // 序列化失败时放弃本次部分合并，不返回会抹掉变更的空增量。
                    None
                }
            }
            // 用量增量相加仍是增量，部分合并无需知道命名空间当前总量。
            MetaKey::USED_SIZE_KEY_PREFIX => {
                // 从零累计这一段净差额，避免在后续完整合并时重复计入旧值。
                let mut total = 0i64;
                // 逐项合计分配与释放，净值可能为正、为负或恰好抵消。
                for op in operands {
                    // 操作数必须与批处理中写出的八字节有符号差额等宽。
                    if op.len() != std::mem::size_of_val(&total) {
                        // 宽度异常时拒绝替换原操作数序列，避免遗漏部分用量。
                        return None;
                    }
                    // 使用小端有符号解码，使释放与分配可在此阶段抵消。
                    total += LittleEndian::read_i64(op);
                }
                // 为合并后的单个差额预留固定八字节空间。
                let mut vec = Vec::with_capacity(std::mem::size_of_val(&total));
                // 净变化继续使用原操作数的字节布局，允许再次部分合并。
                vec.extend_from_slice(&total.to_le_bytes());
                // 即使差额为零也返回编码后的零，和无法部分合并的 None 区分。
                Some(vec)
            }
            // 未定义部分合并的键不产生替代操作数，完整合并另行判断。
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;

    #[test]
    fn test_meta_merge_op() {
        let slice = [233u8].as_slice();
        assert_eq!(
            MetaMergeOp::partial_merge(&[233], vec![slice].into_iter()),
            None
        );
    }

    #[test]
    fn test_used_size_merge() {
        let mut ops = Vec::new();
        for i in 0..10 {
            let mut vec = Vec::with_capacity(std::mem::size_of::<i64>());
            vec.extend_from_slice(&(i as i64).to_le_bytes());
            ops.push(vec);
        }

        let merged = MetaMergeOp::partial_merge(
            &[MetaKey::USED_SIZE_KEY_PREFIX],
            ops.iter().map(|v| v.as_slice()),
        )
        .unwrap();
        assert_eq!(LittleEndian::read_i64(&merged), (0..10).sum::<i64>());

        // test full merge.
        let mut ops = Vec::new();
        for i in 0..10 {
            let mut vec = Vec::with_capacity(std::mem::size_of::<i64>());
            vec.extend_from_slice(&(i as i64).to_le_bytes());
            ops.push(vec);
        }

        let value = 10i64;
        let merged = MetaMergeOp::full_merge(
            &[MetaKey::USED_SIZE_KEY_PREFIX],
            Some(value.to_le_bytes().as_slice()),
            ops.iter().map(|v| v.as_slice()),
        )
        .unwrap();
        assert_eq!(
            LittleEndian::read_i64(&merged),
            (0..10).sum::<i64>() + value
        );

        // test invalid ops.
        let invalid_ops = [vec![1, 2, 3]];
        assert_eq!(
            MetaMergeOp::partial_merge(
                &[MetaKey::USED_SIZE_KEY_PREFIX],
                invalid_ops.iter().map(|v| v.as_slice()),
            ),
            None
        );
    }
}
