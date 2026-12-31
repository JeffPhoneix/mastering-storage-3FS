//! Hash collections for the engine's in-memory hot paths.

// 三种容器共用 foldhash 的快速哈希构造器类型，散列值只用于内存查找，不参与块数据校验。
use foldhash::fast::RandomState;

// 在写列表的内层表用完整块标识索引 WritingHolder，读写该表时由外层分片锁保护。
pub type FastHashMap<K, V> = std::collections::HashMap<K, V, RandomState>;
// 长布局校验用集合识别重复的物理位置，比较版本时也可用它筛掉共享位置。
pub type FastHashSet<T> = std::collections::HashSet<T, RandomState>;
// 在写列表按块标识前缀查找内层表，取得可变守卫后独占对应分片，守卫释放后其他线程才能修改该分片。
pub type FastDashMap<K, V> = dashmap::DashMap<K, V, RandomState>;

// 重新导出构造扩展，分片映射和集合可用 with_capacity 预留容量并采用上述哈希构造器。
pub use foldhash::{HashMapExt, HashSetExt};
