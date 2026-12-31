// GcWorkerService 在包含本清单前定义方法声明宏，SerdeDef 只为尚未定义的宏提供默认展开方式。
#include "fbs/macros/SerdeDef.h"

// 方法 1 显式指定回显专用的请求和响应类型，展开为接收调用上下文与只读请求引用的协程声明。
DEFINE_SERDE_SERVICE_METHOD_FULL(GcWorker, echo, Echo, 1, GcWorkerReq, GcWorkerRsp)
// Method ID 2 was getGcStatus, removed in favor of enriched getDiskStatus.
// 方法 3 与 GcWorkerSerde 的磁盘查询契约对应，服务协程把请求交给操作器并返回含链摘要的响应。
DEFINE_SERDE_SERVICE_METHOD_FULL(GcWorker, getDiskStatus, GetDiskStatus, 3, GetDiskStatusReq, GetDiskStatusRsp)

// 清除本次展开使用的方法宏，避免同一编译单元随后包含其他服务清单时沿用这些定义。
#include "fbs/macros/Undef.h"
