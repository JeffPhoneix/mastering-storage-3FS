// 回填线程按升级时登记的待办键补算分片校验和，自行提交块主记录和待办键的变更。
mod backfill;
// 将回填任务、共享进度和查询结果提供给引擎及上层接口。
pub use backfill::*;

// 引擎协调块缓存、分配器和元数据存储，并管理回填线程与写线程的启停。
mod engine;
// 库根通过这里导出 Engine、打开引擎用的 EngineConfig 和批读选项 GetOption。
pub use engine::*;

// 写线程合并批读产生的访问记录，块版本提交另由引擎直接写库。
mod writer;
// 导出 BackgroundWriter，合并写批的内部迭代器仍留在子模块中。
pub use writer::*;
