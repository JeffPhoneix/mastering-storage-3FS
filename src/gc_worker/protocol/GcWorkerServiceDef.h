// GcWorkerService 预定义的宏只用方法名和消息类型声明协程，实际分派编号由 GcWorkerSerde 定义。
#include "fbs/macros/SerdeDef.h"

// 回显使用 GcWorkerReq 和 GcWorkerRsp，不能按 Echo 前缀推导消息类型。
DEFINE_SERDE_SERVICE_METHOD_FULL(GcWorker, echo, Echo, 1, GcWorkerReq, GcWorkerRsp)
// Method ID 2 was getGcStatus, removed in favor of enriched getDiskStatus.
// getDiskStatus 直接返回 GcWorkerOperator 读取的快照，不等待正在执行的链任务结束。
DEFINE_SERDE_SERVICE_METHOD_FULL(GcWorker, getDiskStatus, GetDiskStatus, 3, GetDiskStatusReq, GetDiskStatusRsp)

// 清除本次展开使用的方法宏，避免同一编译单元随后包含其他服务清单时沿用这些定义。
#include "fbs/macros/Undef.h"
