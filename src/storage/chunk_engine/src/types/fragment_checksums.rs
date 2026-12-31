use crate::{InlineVec, InlineVecIntoIter};
use derse::{Deserialize, Deserializer, Serialize, Serializer, VarInt64};
use thin_vec::ThinVec;

/// Fragment CRC32C values stored inline for small chunks.
///
/// This occupies 16 bytes on 64-bit targets. Up to three checksums fit in the
/// same space as one, without allocating to construct, clone, or decode from a
/// byte slice. Larger lists use ThinVec to retain amortized append growth.
/// The wire format remains identical to Vec<u32>: count + little-endian values.
// 每 64 KiB 逻辑数据占一项，最多三项可放在对象内，第四项加入时整张表转入 ThinVec。
pub type FragmentChecksums = InlineVec<u32, 3, ThinVec<u32>>;

/// An owning FragmentChecksums iterator that transfers storage without allocating.
// 消费列表时接管原存储，按顺序交出每个分片的校验值。
pub type FragmentChecksumsIntoIter = InlineVecIntoIter<u32, 3, thin_vec::IntoIter<u32>>;

// 维持原有整数向量的磁盘格式，隐藏内联与堆存储的差别。
impl Serialize for FragmentChecksums {
    // 编码时只写元素个数和各项校验值。
    fn serialize_to<S: Serializer>(&self, serializer: &mut S) -> derse::Result<()> {
        // derse writes backwards. Derived enum/struct framing would change
        // persisted metadata, so write exactly the original Vec<u32> encoding.
        // 序列化器向前写入，倒序遍历才能让第零片在磁盘上排在最前。
        for value in self.iter().rev() {
            // 每项按小端整数写入，任一项失败便停止编码。
            value.serialize_to(serializer)?;
        }
        // 前插的是分片个数，读取端还需换算成字节数。
        VarInt64(self.len() as u64).serialize_to(serializer)
    }
}

// 从连续字节恢复校验列表，输入地址无需按整数对齐。
impl<'a> Deserialize<'a> for FragmentChecksums {
    // 解码只核对表本身的字节数，读请求准备阶段才按块长检查非空表能否覆盖块尾。
    fn deserialize_from<D: Deserializer<'a>>(buf: &mut D) -> derse::Result<Self> {
        // 把变长计数转换为平台索引，禁止直接截掉高位。
        let len = usize::try_from(VarInt64::deserialize_from(buf)?.0)
            // 计数无法用本机索引表示时返回非法值错误。
            .map_err(|_| derse::Error::InvalidValue("checksum count exceeds usize".into()))?;
        // 按每项四字节计算要从元数据中取出的总长度。
        let byte_len = len
            // 乘法单独检查溢出，即使计数本身可表示也可能超出地址范围。
            .checked_mul(std::mem::size_of::<u32>())
            // 拒绝回绕的长度，避免把残余校验值误作后续字段。
            .ok_or_else(|| derse::Error::InvalidValue("checksum byte length overflows".into()))?;
        // Check the full payload before reserving space for an untrusted count.
        // Decode explicit little-endian values; persisted bytes may be unaligned.
        // 输入不足时先返回解码错误，避免仅凭声明的项数预分配校验表。
        let bytes = buf.pop(byte_len)?;
        Ok(bytes
            // 按四字节切成定长数组，前面的精确乘法保证没有余数。
            .as_chunks::<{ std::mem::size_of::<u32>() }>()
            .0
            .iter()
            // 逐项从小端字节还原整数，不把可能未对齐的输入强转成整数指针。
            .map(|value| u32::from_le_bytes(*value))
            // 按原顺序收集，分片下标与写入时一致。
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversions_and_iterators_preserve_inline_and_heap_values() {
        for len in [0, 1, 2, 3, 4, 127, 128, 1024] {
            let values: Vec<u32> = (0..len)
                .map(|i| (i as u32).wrapping_mul(0x9e37_79b9))
                .collect();
            let checksums: FragmentChecksums = values.iter().copied().collect();
            assert_eq!(checksums, values);
            assert_eq!(FragmentChecksums::from(values.clone()), checksums);
            assert_eq!(FragmentChecksums::from(values.as_slice()), checksums);
            assert_eq!(
                (&checksums).into_iter().copied().collect::<Vec<_>>(),
                values
            );

            let mut iter = checksums.into_iter();
            let mut expected = values.into_iter();
            while !expected.as_slice().is_empty() {
                assert_eq!(iter.len(), expected.len());
                assert_eq!(iter.next(), expected.next());
                assert_eq!(iter.next_back(), expected.next_back());
            }
            assert_eq!(iter.size_hint(), (0, Some(0)));
            assert_eq!(iter.next(), None);
            assert_eq!(iter.next_back(), None);
        }
    }
}
