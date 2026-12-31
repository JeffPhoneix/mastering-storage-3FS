// 管理客户端按集群访问多个 mgmtd 地址，并统一封装调用错误。
pub mod client;
// InodeLayout::chain_slot 接收文件内的零基块号，返回布局链序列的零基槽位。
pub mod layout;
// 按 GCC 10 的洗牌算法复现布局创建时对连续链索引的重排。
pub mod shuffle;
// 单节点客户端向选定地址发送存储、元数据和 GC 查询。
pub mod storage;
// 集中定义两个客户端共用的 JSON 信封及各服务的请求和响应。
pub mod types;

// 调用方可直接从包根构造管理客户端并匹配失败原因。
pub use client::{ClientError, MgmtdClient};
// expand_chain_range 总会执行洗牌，NO_SHUFFLE 区间应按原顺序取一基索引。
pub use shuffle::expand_chain_range;
// NodeClient 只访问调用方指定的地址，失败时不会像管理客户端那样轮换端点。
pub use storage::NodeClient;
// 公开路由、配置和节点查询类型，调用方无需依赖内部模块路径。
pub use types::*;
