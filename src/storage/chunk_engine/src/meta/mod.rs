// 封装元数据组批过程，集中结算命名空间的已用容量。
mod batch;
// 定义不同元数据记录的键前缀和二进制布局。
mod meta_key;
// 实现组位图和已用容量的 RocksDB 合并回调。
mod meta_merge;
// MetaStore 组装块记录和索引变更，也允许引擎将多个块的操作追加到同一批次。
mod meta_store;
// 封装数据库打开、写入、迭代和统计采样。
mod rocksdb;

// MetaBatch 仅在引擎 crate 内可见，混合提交通过 finish 取出已结算用量的 WriteBatch。
pub(crate) use batch::MetaBatch;
// 导出键编码接口，供构造查询范围和识别记录类型使用。
pub use meta_key::*;
// MetaStore 开库时注册 MetaMergeOp，按键前缀区分位图更新和容量增减。
pub use meta_merge::*;
// 向上层提供元数据存储及其配置入口。
pub use meta_store::*;
// 统一导出数据库封装、迭代器和原生批次等类型。
pub use rocksdb::*;
