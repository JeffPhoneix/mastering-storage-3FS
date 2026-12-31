// 容量常量用引擎的 Size 表示字节数，分配器按这个值选择文件集合。
use super::super::Size;

// 走内联分配时，恰好 8 KiB 仍可随元数据保存，无需占用文件槽位。
/// Maximum payload size for inline chunks, stored in RocksDB metadata.
pub const CHUNK_SIZE_INLINE: Size = Size::kibibyte(8);
// 标准分配器从 64 KiB 起步，按小块扩展时也用这一档追加物理位置。
pub const CHUNK_SIZE_SMALL: Size = Size::kibibyte(64);
// 默认组标识使用 512 KiB 槽位，默认位置由该组的首槽构造。
pub const CHUNK_SIZE_NORMAL: Size = Size::kibibyte(512);
// 分配器按是否严格大于 4 MiB 区分超大组，等于此值仍归普通组。
pub const CHUNK_SIZE_LARGE: Size = Size::mebibyte(4);
// 写入路径检查扩展后的长度，超过 64 MiB 就越过引擎支持的上限。
pub const CHUNK_SIZE_ULTRA: Size = Size::mebibyte(64);
// 标准容量为二的幂，其二进制尾零数减去 16 就是分配器数组下标。
pub const CHUNK_SIZE_SHIFT: usize = 16; // 64KiB is 2^16
// 从 64 KiB 连续翻倍到 64 MiB 共十一档，另建的精确容量档不计入数组。
pub const CHUNK_SIZE_NUMBER: usize = 11; // from 64KiB to 64MiB

// 分片校验按每 65536 字节一个校验值定位，末段即使不足一片也单独计入。
/// Fragment size for fine-grained read IO checksum verification (64 KiB).
pub const FRAGMENT_SIZE: usize = 64 * 1024;

// 精确分配先对齐再取至少 32 KiB，补足的是物理容量，逻辑长度仍由块元数据记录。
/// Minimum on-disk chunk size for exact size-class allocation (32 KiB).
///
/// Below this size, data is still stored but padded to this minimum.
/// This is smaller than `CHUNK_SIZE_SMALL` (64 KiB), which is the minimum
/// for the standard power-of-two allocators.
pub const CHUNK_SIZE_EXACT_MIN: Size = Size::kibibyte(32);

// 精确分配向上取整到 4 KiB 的整数倍，使同一对齐区间的请求复用同档分配器。
/// Alignment for exact size-class chunk allocation (4 KiB).
///
/// When exact chunk allocation is enabled, the requested data size is rounded
/// up to the nearest multiple of this value to determine the chunk size.
/// This minimizes wasted space compared to the default power-of-two rounding.
pub const CHUNK_SIZE_EXACT_ALIGN: Size = Size::kibibyte(4);
