// 分配器管理文件组和物理槽位，读块与待提交块在这里持有磁盘位置。
mod alloc;
// 引擎串联元数据和数据文件，并管理访问时间后台写入与校验和回填。
mod core;
// 集中定义 C++ 共享结构和句柄转换，隔离跨语言的裸指针操作。
mod cxx;
// 文件层把物理位置映射到数据文件、描述符和文件内偏移。
mod file;
// 元数据层负责 RocksDB 键编码、批量变更和范围扫描。
mod meta;
// 块布局、所有者、访问时间和同步边界在各层共用同一套表示。
mod types;
// 对齐缓冲区、校验计算和错误类型由公共工具模块提供。
mod utils;

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod test_nofile_limit;

// 从库根导出分配器及持有位置引用的块类型。
pub use alloc::*;
// 让 Rust 调用方直接使用 Engine 和 EngineConfig 打开存储。
pub use core::*;
// 仅转出 Rust 侧也要构造或消费的桥接类型，桥接模块本身保持私有。
pub use cxx::{
    // 共享请求和统计结构采用与 C++ 接口一致的字段布局。
    ffi::{
        CompactGroupsResult, FdAndOffset, GetReq, RocksDBHistogramCountMicros, RocksDBMetrics,
        UpdateReq,
    },
    // 同时暴露跨语言字符串与不延长块寿命的弱身份句柄。
    CxxString, WeakChunk,
};
// 导出数据文件集合及文件系统相关类型。
pub use file::*;
// 公开元数据存储和键类型，内部批处理仍受自身可见性限制。
pub use meta::*;
// 让调用方能直接解释块元数据、物理位置与同步页。
pub use types::*;
// 对外复用引擎的结果类型、字节容器和容量单位。
pub use utils::*;
