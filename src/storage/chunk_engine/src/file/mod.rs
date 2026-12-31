// 单个簇文件按组预留或打洞，按字节位置读写槽内数据。
mod cluster;
// 每种槽位容量对应一张文件表，组号和槽位位置都携带选文件用的簇号。
mod clusters;
// 打开文件表前按目录探测一次文件系统类型，决定第二个句柄的标志。
mod fs_type;

// 由 crate 根模块统一再导出单簇、文件表及其打开配置和文件系统分类。
pub use cluster::*;
pub use clusters::*;
pub use fs_type::*;
