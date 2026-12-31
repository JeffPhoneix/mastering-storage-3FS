// 封装元数据组批过程，集中结算命名空间的已用容量。
mod batch;
// 定义不同元数据记录的键前缀和二进制布局。
mod meta_key;
// 实现组位图和已用容量的 RocksDB 合并回调。
mod meta_merge;
// 把块的增删、迁移和查询转换为底层键值操作。
mod meta_store;
// 封装数据库打开、写入、迭代和统计采样。
mod rocksdb;

// 仅向本 crate 的引擎等调用方开放组批类型。
pub(crate) use batch::MetaBatch;
// 导出键编码接口，供构造查询范围和识别记录类型使用。
pub use meta_key::*;
// 导出元数据合并算子，开库时用它解释批次中的合并记录。
pub use meta_merge::*;
// 向上层提供元数据存储及其配置入口。
pub use meta_store::*;
// 统一导出数据库封装、迭代器和原生批次等类型。
pub use rocksdb::*;
