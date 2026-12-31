// 封装簇文件读写所用的对齐分配和检查。
mod aligned;
// 定义元数据键与块标识共用的短字节容器。
mod bytes;
// 提供追加数据和合并分段校验值的 CRC32C 运算。
mod crc32c;
// 集中指定引擎内存哈希表使用的散列器。
mod hash;
// 标签和分片校验值共用内联数组，各自通过类型参数选定溢出后的堆容器。
mod inline_vec;
// 统一块引擎的失败类型与跨语言错误来源编码。
mod result;
// 按键分片保存分配组状态和位置引用信息。
mod shards_map;
// 按组标识分片维护分配器的成员集合。
mod shards_set;
// 封装字节数的单位换算、运算与显示。
mod size;
// 管理后台分配和校验回填任务的线程生命周期。
mod worker;

// lib.rs 通过 pub use utils::* 再导出下列接口，文件层和分配器可从库根取得同一对齐常量。
pub use aligned::*;
// 导出 Bytes，供元数据解析结果在输入切片失效后继续持有键。
pub use bytes::*;
// 让校验计算路径可以直接调用追加与合并函数。
pub use crc32c::*;
// 一并导出集合别名和构造指定散列器所需的扩展特征。
pub use hash::*;
// 公开内联容器、堆策略接口和按值迭代器。
pub use inline_vec::*;
// 让业务代码和桥接层共享 Result、错误类别及来源枚举。
pub use result::*;
// 分配器通过映射条目区分新位置与已有引用，表本身不负责加锁。
pub use shards_map::*;
// 组分配器可先借用集合迭代器取出组号副本，再从原集合移除该组号。
pub use shards_set::*;
// 供块大小常量和文件偏移计算复用 Size。
pub use size::*;
// 供引擎创建工作线程并用回调返回值控制下一轮调度。
pub use worker::*;
