use super::super::Size;

// 内联写允许恰好 8 KiB，超过上限时内联分配返回 InvalidArg，不会自动改用文件槽。
/// Maximum payload size for inline chunks, stored in RocksDB metadata.
pub const CHUNK_SIZE_INLINE: Size = Size::kibibyte(8);
// 标准分配器从 64 KiB 起步，按小块扩展时也用这一档追加物理位置。
pub const CHUNK_SIZE_SMALL: Size = Size::kibibyte(64);
// 禁止新分配整组时，标准分配失败且请求不超过 256 KiB，可再尝试 512 KiB 档的空槽。
pub const CHUNK_SIZE_NORMAL: Size = Size::kibibyte(512);
// 分配器按是否严格大于 4 MiB 区分超大组，等于此值仍归普通组。
pub const CHUNK_SIZE_LARGE: Size = Size::mebibyte(4);
// 非删除更新的偏移加长度不得超过 64 MiB，布局校验还要求各物理段的总容量不超过此值。
pub const CHUNK_SIZE_ULTRA: Size = Size::mebibyte(64);
// 标准容量为二的幂，其二进制尾零数减去 16 就是分配器数组下标。
pub const CHUNK_SIZE_SHIFT: usize = 16; // 64KiB is 2^16
// 从 64 KiB 连续翻倍到 64 MiB 共十一档，另建的精确容量档不计入数组。
pub const CHUNK_SIZE_NUMBER: usize = 11; // from 64KiB to 64MiB

// 从逻辑块首每 64 KiB 计算一个校验值，跨物理段不重新分片，末片只计有效字节。
/// Fragment size for fine-grained read IO checksum verification (64 KiB).
pub const FRAGMENT_SIZE: usize = 64 * 1024;

// 精确分配先对齐再取至少 32 KiB，补足的是物理容量，逻辑长度仍由块元数据记录。
/// Minimum on-disk chunk size for exact size-class allocation (32 KiB).
///
/// Below this size, data is still stored but padded to this minimum.
/// This is smaller than `CHUNK_SIZE_SMALL` (64 KiB), which is the minimum
/// for the standard power-of-two allocators.
pub const CHUNK_SIZE_EXACT_MIN: Size = Size::kibibyte(32);

// 精确分配向上对齐到 4 KiB，结果落在标准容量档时复用标准分配器。
/// Alignment for exact size-class chunk allocation (4 KiB).
///
/// When exact chunk allocation is enabled, the requested data size is rounded
/// up to the nearest multiple of this value to determine the chunk size.
/// This minimizes wasted space compared to the default power-of-two rounding.
pub const CHUNK_SIZE_EXACT_ALIGN: Size = Size::kibibyte(4);
