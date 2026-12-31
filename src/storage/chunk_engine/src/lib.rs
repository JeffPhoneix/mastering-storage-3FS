// 分配器管理文件组和物理槽位，读块与待提交块在这里持有磁盘位置。
mod alloc;
// 引擎协调已提交缓存和待写表，后台线程分别写入访问统计和回填分片校验和。
mod core;
// CXX 桥接层用 Arc 移交读引用，用 Box 移交独占写句柄。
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
// 对外导出元数据存储和键类型，汇总位置与用量变更的 MetaBatch 仅供库内使用。
pub use meta::*;
// 让调用方能直接解释块元数据、物理位置与同步页。
pub use types::*;
// 对外复用引擎的结果类型、字节容器和容量单位。
pub use utils::*;
