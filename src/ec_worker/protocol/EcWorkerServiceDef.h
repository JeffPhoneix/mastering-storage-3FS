// 两个类分别带着自己的声明宏包含本文件，SerdeDef 只为尚未定义的宏提供默认展开方式。
#include "fbs/macros/SerdeDef.h"

// EcWorkerService 展开为接收调用上下文和请求的协程，EcWorkerOperator 则声明接收请求和对端信息的协程。
// 两处声明都显式使用 EcWorkerReq 和 EcWorkerRsp，实际方法号由 EcWorkerSerde 注册，服务直接回显。
DEFINE_SERDE_SERVICE_METHOD_FULL(EcWorker, echo, Echo, 1, EcWorkerReq, EcWorkerRsp)

// 清除本轮声明宏，让同一翻译单元能按另一个类的签名再次展开方法表。
#include "fbs/macros/Undef.h"