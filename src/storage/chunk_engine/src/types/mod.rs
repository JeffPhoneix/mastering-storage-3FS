// 把最近读取和最近检查的秒级时间合存在一个字段中。
mod access_timestamp;
// 定义块版本、逻辑长度及一个或多个物理位置组成的元数据。
mod chunk_meta;
// 由带目标前缀的块标识生成进程内所有者指纹，用于位置引用核对。
mod chunk_owner;
// 集中定义容量档位、精确分配对齐量和分片校验粒度。
mod constants;
// 提供块标签的字节容器，小标签可直接存入容器内部。
mod etag;
// 保存按数据分片排列的 CRC32C 值，供局部读校验使用。
mod fragment_checksums;
// 把槽容量、文件号和组号组合成分配器与元数据共用的组键。
mod group_id;
// 记录整组物理槽位的占用状态和内存计数。
mod group_state;
// 封装随元数据保存的块内容，区分无内联字段和空字节串。
mod inline_data;
// 将同组的占用和释放操作折叠为可序列化的增量。
mod merge_state;
// 定义单个物理槽的编码及其到文件偏移的换算。
mod position;
// 定义副本重新同步时的比较字段、块标识顺序和分页边界。
mod sync_chunk;

// 导出 AccessTimestamp，供访问记录分别更新读取时间与检查时间。
pub use access_timestamp::*;
// 导出 ChunkMeta，让元数据存储和块句柄共用同一份布局定义。
pub use chunk_meta::*;
// 导出 ChunkOwner，供分配和释放路径核对位置归属。
pub use chunk_owner::*;
// 让分配器和读写路径共用相同的容量边界与校验分片大小。
pub use constants::*;
// 向使用块标签的代码提供 ETag 及其按值迭代器。
pub use etag::*;
// 向校验路径提供分片校验值容器及其按值迭代器。
pub use fragment_checksums::*;
// 导出 GroupId，供文件层定位整组空间并供恢复扫描推进组键。
pub use group_id::*;
// 导出 GroupState，让分配器与完整合并回调按同一位序解释组值。
pub use group_state::*;
// 导出 InlineData，供内联块读写直接访问元数据里的字节。
pub use inline_data::*;
// 导出 MergeState，让批次写入端和合并回调共用操作数格式。
pub use merge_state::*;
// 导出 Position，贯通块元数据、位置反查键和文件读写。
pub use position::*;
// 导出同步页、边界和比较函数，让跨页扫描沿用已提交键的排序规则。
pub use sync_chunk::*;
