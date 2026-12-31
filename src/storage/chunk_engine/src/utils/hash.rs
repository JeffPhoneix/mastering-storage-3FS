//! Hash collections for the engine's in-memory hot paths.

// 三种容器共用 foldhash 的快速哈希构造器类型，散列值只用于内存查找，不参与块数据校验。
use foldhash::fast::RandomState;

// WritingList 的内层表以完整块 ID 查找 WritingHolder，同一前缀下的不同块各自保留候选版本。
pub type FastHashMap<K, V> = std::collections::HashMap<K, V, RandomState>;
// ChunkMeta 校验布局时在附加段达到 16 个后用集合查重，比较版本时则要求两侧都达到该阈值才建索引。
pub type FastHashSet<T> = std::collections::HashSet<T, RandomState>;
// WritingList 按块 ID 前缀取分片写锁，persist_chunks_finish 在同一守卫下检查旧项的 abort 标记并决定能否替换。
pub type FastDashMap<K, V> = dashmap::DashMap<K, V, RandomState>;

// ShardsMap 和 ShardsSet 通过这两个扩展的 with_capacity 为各分片预留容量并使用上述哈希构造器。
pub use foldhash::{HashMapExt, HashSetExt};
