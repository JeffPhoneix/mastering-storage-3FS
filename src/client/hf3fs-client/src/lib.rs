// 管理客户端按集群访问多个 mgmtd 地址，并统一封装调用错误。
pub mod client;
// 文件布局在这里把全局块序号换算成文件链序列内的槽位。
pub mod layout;
// 复现 GCC 10 的洗牌顺序，使相同种子展开出相同的链表下标。
pub mod shuffle;
// 单节点客户端向选定地址发送存储、元数据和 GC 查询。
pub mod storage;
// 集中定义两个客户端共用的 JSON 信封及各服务的请求和响应。
pub mod types;

// 调用方可直接从包根构造管理客户端并匹配失败原因。
pub use client::{ClientError, MgmtdClient};
// 导出连续链表区间的展开函数，供布局解析者按槽位取下标。
pub use shuffle::expand_chain_range;
// 选定副本所在节点后，可从包根取得单地址 RPC 入口。
pub use storage::NodeClient;
// 公开路由、配置和节点查询类型，调用方无需依赖内部模块路径。
pub use types::*;
