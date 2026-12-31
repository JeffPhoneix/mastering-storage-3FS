use crate::{InlineVec, InlineVecIntoIter};
use derse::{Deserialize, Deserializer, Serialize, Serializer, VarInt64};
use std::borrow::Cow;

/// An arbitrary byte tag stored inline up to 16 bytes, or in an exact-size box.
///
/// This occupies 24 bytes on 64-bit targets. Constructing, cloning, or decoding
/// an inline tag from a byte slice does not allocate. The wire format is length
/// + raw bytes, identical to the previous representations.
// 标签按原始字节比较，默认的四字节校验标签可直接放在对象内，超过 16 字节才使用堆切片。
pub type ETag = InlineVec<u8, 16, Box<[u8]>>;

/// An owning ETag iterator that transfers storage without allocating.
// 消费标签时按值移交存储，逐字节迭代无需再复制整段数据。
pub type ETagIntoIter = InlineVecIntoIter<u8, 16, std::vec::IntoIter<u8>>;

// 手写编码让内联和堆上的标签沿用同一种持久化格式。
impl Serialize for ETag {
    // 按前插顺序构造长度在前、标签原文在后的字节序列。
    fn serialize_to<S: Serializer>(&self, serializer: &mut S) -> derse::Result<()> {
        // Do not derive on either type: that would add enum/struct framing.
        // 先整体写入有效字节，失败时立即返回，不再写长度。
        serializer.prepend(self.as_slice())?;
        // 空标签照常编码为零长度，加载时由 ChunkMeta::set_default_etag_if_need 按需补值。
        VarInt64(self.len() as u64).serialize_to(serializer)
    }
}

// 解码后的标签自行持有内容，不依赖输入缓冲区的寿命。
impl<'a> Deserialize<'a> for ETag {
    // 16 字节只决定存储方式，解码时仍按长度前缀读取完整标签。
    fn deserialize_from<D: Deserializer<'a>>(buf: &mut D) -> derse::Result<Self> {
        // 读取变长字节数并检查本机索引能否表示，避免截断后读错下一个字段。
        let len = usize::try_from(VarInt64::deserialize_from(buf)?.0)
            // 超出地址宽度时返回非法值错误。
            .map_err(|_| derse::Error::InvalidValue("ETag length exceeds usize".into()))?;
        // Validate the whole payload before allocating. The slice deserializer
        // borrows these bytes, so inline tags need no temporary heap buffer.
        // 一次取足声明的字节，输入截短时在构造标签前传播错误。
        Ok(match buf.pop(len)? {
            // 借用的字节需复制进标签，短标签直接写入对象内部。
            Cow::Borrowed(bytes) => Self::from(bytes),
            // 把已有向量交给按值转换，长标签可转为装箱切片。
            Cow::Owned(bytes) => Self::from(bytes),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iterators_preserve_bytes_on_both_sides_of_inline_capacity() {
        for len in [0, 1, 15, 16, 17, 32, 128] {
            let bytes: Vec<u8> = (0..len).map(|i| (i * 37) as u8).collect();
            let tag: ETag = bytes.iter().copied().collect();
            assert_eq!(tag.as_slice(), bytes);
            assert_eq!((&tag).into_iter().copied().collect::<Vec<_>>(), bytes);
            let mut iter = tag.clone().into_iter();
            assert_eq!(iter.len(), len);
            if len > 0 {
                assert_eq!(iter.next_back(), bytes.last().copied());
                assert_eq!(iter.len(), len - 1);
                assert_eq!(iter.collect::<Vec<_>>(), bytes[..len - 1]);
            }
            assert_eq!(tag.into_iter().collect::<Vec<_>>(), bytes);
        }
    }
}
