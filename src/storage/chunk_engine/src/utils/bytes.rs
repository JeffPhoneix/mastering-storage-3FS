// 元数据键和缓存中的块标识使用自有字节序列，内联可容纳 28 字节，超出后可转到堆上。
pub type Bytes = tinyvec::TinyVec<[u8; 28]>;
