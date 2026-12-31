// 回填线程负责为旧格式块补算分片校验和。
mod backfill;
// 将回填任务、共享进度和查询结果提供给引擎及上层接口。
pub use backfill::*;

// 引擎协调块缓存、分配器和元数据存储，并管理回填线程与写线程的启停。
mod engine;
// 通过核心模块导出 Engine，供包根继续公开给调用方。
pub use engine::*;

// 写线程接收批量读产生的访问统计更新，合并后写入元数据存储。
mod writer;
// 导出 BackgroundWriter，合并写批的内部迭代器仍留在子模块中。
pub use writer::*;
