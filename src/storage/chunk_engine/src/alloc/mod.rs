// 封装单一块大小的分配入口，用互斥锁和条件变量协调前台缺组时的等待与补组。
mod allocator;
// 维护每种块大小的槽位、组别和位置引用计数，并换算成字节统计。
mod allocator_counter;
// 按请求大小选择标准或精确规格的分配器，汇总各规格的容量。
mod allocators;
// 由块对象及其附加块持有物理位置引用，析构时交还给对应分配器。
mod chunk;
// 用组位图选择槽位，结合持久化状态和内存引用判断何时可复用位置。
mod chunk_allocator;
// 管理已预分配的空组与待分配编号，为前台写入和后台容量维护提供整组操作。
mod group_allocator;
// 跟踪写入中的块，句柄释放时按提交结果移除记录或标记中止。
mod writing_chunk;

// 导出 Allocator，供块对象按所属规格申请和释放位置引用。
pub use allocator::*;
// 导出共享计数器与 UsedSize，供引擎采样及跨语言接口传递统计。
pub use allocator_counter::*;
// 导出 Allocators，作为引擎跨规格分配与恢复位置引用的入口。
pub use allocators::*;
// 导出 Chunk 和 ChunkArc，让读写路径能够持有块及其位置引用。
pub use chunk::*;
// 导出槽位分配器、位置状态和引用类型，区分持久化加载、共享和恢复。
pub use chunk_allocator::*;
// 导出组分配器与任务枚举，让外层可在锁外执行整组文件操作。
pub use group_allocator::*;
// 导出写入句柄、持有记录和按前缀组织的写入表，供引擎衔接更新与提交。
pub use writing_chunk::*;
