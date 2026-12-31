use derse::{Deserialize, Deserializer, Serialize, Serializer, VarInt64};
use std::ops::{Deref, DerefMut};

/// Inline chunk bytes with a pointer-sized header and a bulk byte codec.
///
/// The transparent wrapper preserves ThinVec's niche: Option<InlineData> is
/// one word, and None and Some(empty) are distinct without allocating. The
/// wire format is identical to Vec<u8>: a count followed by raw bytes.
// 内联正文随元数据保存，分页摘要可省略正文，判断内联布局要看 ChunkMeta 的首位置。
#[derive(Clone, Debug, Eq)]
#[repr(transparent)]
pub struct InlineData(thin_vec::ThinVec<u8>);

// 封装正文缓冲区，长度和容量均以字节计。
impl InlineData {
    // 容器可表示零字节正文，但 Engine::update_inline_chunk 会拒绝长度为零的写入。
    pub fn new() -> Self {
        Self(thin_vec::ThinVec::new())
    }

    // 只借出已写入的字节，序列化不会读到备用空间。
    pub fn as_slice(&self) -> &[u8] {
        self.0.as_slice()
    }

    // 返回底层缓冲可容纳的字节数，不能用它推断块的逻辑长度。
    pub fn capacity(&self) -> usize {
        self.0.capacity()
    }

    // 把一个字节追加到正文末尾，容量不足时由底层向量扩容。
    pub fn push(&mut self, value: u8) {
        self.0.push(value);
    }

    /// Release the allocation as well as its contents.
    // 清空正文时一并交还原缓冲占用的空间。
    pub fn clear(&mut self) {
        // 用新的空向量替换旧值，赋值时旧向量随即析构。
        *self = Self::new();
    }
}

// 为需要默认正文的调用方提供空容器。
impl Default for InlineData {
    // 默认构造与显式新建共用同一空值表示。
    fn default() -> Self {
        Self::new()
    }
}

// 允许只读操作直接使用切片的长度、索引和迭代接口。
impl Deref for InlineData {
    // 解引用只暴露连续字节，隐藏底层向量的分配信息。
    type Target = [u8];

    // 借用当前正文，返回的切片不能比容器活得更久。
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

// 独占借用正文时允许原地修改已存在的字节。
impl DerefMut for InlineData {
    // 可变切片只覆盖当前长度，不能借此改变向量大小。
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.as_mut_slice()
    }
}

// 让接收通用字节视图的接口也能读取内联正文。
impl AsRef<[u8]> for InlineData {
    // 转换为共享切片，不转移缓冲区所有权。
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

// 允许与任意可借作字节切片的对象比较，包括不定长切片。
impl<T: AsRef<[u8]> + ?Sized> PartialEq<T> for InlineData {
    // 相等只取决于有效长度和字节内容。
    fn eq(&self, other: &T) -> bool {
        // 两侧都按切片比较，忽略各自的容量和分配地址。
        self.as_slice() == other.as_ref()
    }
}

// Chunk::copy_inline_chunk 复制请求切片，让候选版本在请求缓冲区释放后仍持有完整正文。
impl From<&[u8]> for InlineData {
    // 按输入的实际长度准备容器并复制全部字节。
    fn from(value: &[u8]) -> Self {
        // 一次预留整段正文的空间，避免逐字节追加时反复扩容。
        let mut bytes = thin_vec::ThinVec::with_capacity(value.len());
        // 把源切片复制到新向量，解除对请求缓冲区的借用。
        bytes.extend_from_slice(value);
        Self(bytes)
    }
}

// 接收普通向量时需要转换到带自身长度和容量头的存储布局。
impl From<Vec<u8>> for InlineData {
    // 消费源向量，只保留其中已经使用的字节。
    fn from(value: Vec<u8>) -> Self {
        // ThinVec needs its own allocation to accommodate the length/capacity
        // header. Copy just the used bytes, discarding any spare Vec capacity.
        // 复用切片复制路径，返回时源向量连同多余容量一起释放。
        Self::from(value.as_slice())
    }
}

// 允许将按顺序产生的字节直接收集成内联正文。
impl FromIterator<u8> for InlineData {
    // 消费输入迭代器，由底层向量按迭代顺序构造内容。
    fn from_iter<I: IntoIterator<Item = u8>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

// 按值遍历会把整个缓冲区移交给迭代器。
impl IntoIterator for InlineData {
    // 每一步交出一个字节值，调用方无需持有原容器。
    type Item = u8;
    // 底层迭代器接管分配，即使提前结束遍历也由它释放存储。
    type IntoIter = thin_vec::IntoIter<u8>;

    // 拆开包装并转交向量，避免额外创建一份正文。
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

// 借用遍历保留原容器，适用于读取后仍需使用正文的调用方。
impl<'a> IntoIterator for &'a InlineData {
    // 返回的字节引用受正文借用期约束。
    type Item = &'a u8;
    // 沿用切片迭代器，在有效字节范围内前进。
    type IntoIter = std::slice::Iter<'a, u8>;

    // 通过解引用取得共享切片的迭代器，不消耗正文。
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

// 延续普通字节向量的编码，内存中的向量头不写入元数据。
impl Serialize for InlineData {
    // 按前插顺序一次写正文，再写变长字节数。
    fn serialize_to<S: Serializer>(&self, serializer: &mut S) -> derse::Result<()> {
        // derse writes backwards. Preserve the sequence format without derived
        // struct framing or one serializer call per byte.
        // 整体前插有效切片，写入失败就停止，避免继续添加长度。
        serializer.prepend(self.as_slice())?;
        // 最后前插长度，使解码器先看到正文占用的字节数。
        VarInt64(self.len() as u64).serialize_to(serializer)
    }
}

// 从带长度的元数据字段恢复独立持有的内联正文。
impl<'a> Deserialize<'a> for InlineData {
    // 长度前缀只描述本字段占用的字节数，解码时不与外层 ChunkMeta.len 比对。
    fn deserialize_from<D: Deserializer<'a>>(buf: &mut D) -> derse::Result<Self> {
        // 解出变长整数并检查它能否用本机切片长度表示。
        let len = usize::try_from(VarInt64::deserialize_from(buf)?.0)
            // 拒绝超出本机索引范围的长度，防止截断后错读后续字段。
            .map_err(|_| derse::Error::InvalidValue("inline data length exceeds usize".into()))?;
        // Validate the entire payload before allocating. Slice decoding borrows
        // these bytes, then copies into one exact-size ThinVec allocation.
        // 输入不足时直接传回解码错误，尚未按声明长度构造向量。
        let bytes = buf.pop(len)?;
        // 把完整字段复制进自有向量，返回值不再借用解码缓冲区。
        Ok(Self::from(bytes.as_ref()))
    }
}
