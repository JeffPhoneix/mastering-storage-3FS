// 封装单一块大小的分配入口，用互斥锁和条件变量协调前台缺组时的等待与补组。
mod allocator;
// 分档统计槽位、组别和位置引用，只有总槽数和空闲槽数需要换算为字节。
mod allocator_counter;
// 按请求大小选择标准或精确规格的分配器，汇总各规格的容量。
mod allocators;
// 由块对象及其附加块持有物理位置引用，析构时交还给对应分配器。
mod chunk;
// 用组位图选择槽位，结合持久化状态和内存引用判断何时可复用位置。
mod chunk_allocator;
// 管理已预分配的空组与待分配编号，为前台写入和后台容量维护提供整组操作。
mod group_allocator;
// 写入句柄析构时检查 commit_succ，成功则移除在写记录，否则给仍在表中的记录标记中止。
mod writing_chunk;

// 单档分配由 Allocator 持锁选槽，缺组时可放锁申请文件空间，重新加锁后再通知等待者。
pub use allocator::*;
// 导出共享计数器与 UsedSize，供引擎采样及跨语言接口传递统计。
pub use allocator_counter::*;
// 导出 Allocators，作为引擎跨规格分配与恢复位置引用的入口。
pub use allocators::*;
// 克隆 Chunk 会逐段增加位置引用，克隆 ChunkArc 只共享原有块对象。
pub use chunk::*;
// 导出槽位分配器、位置状态和引用类型，区分持久化加载、共享和恢复。
pub use chunk_allocator::*;
// 导出组分配器与任务枚举，让外层可在锁外执行整组文件操作。
pub use group_allocator::*;
// 导出写入句柄、持有记录和按前缀组织的写入表，供引擎衔接更新与提交。
pub use writing_chunk::*;
