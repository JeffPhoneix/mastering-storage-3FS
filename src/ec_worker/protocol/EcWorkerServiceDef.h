// 本文件需要重复包含，SerdeDef 保留每个包含方预先定义的方法声明宏。
#include "fbs/macros/SerdeDef.h"

// EcWorkerService::echo 接收调用上下文和请求，直接回显消息，不转调带对端信息的 EcWorkerOperator::echo。
// 两个声明宏都忽略这里的编号，RPC 分派使用 SerdeService.h 中 EcWorkerSerde 为 echo 指定的方法号。
DEFINE_SERDE_SERVICE_METHOD_FULL(EcWorker, echo, Echo, 1, EcWorkerReq, EcWorkerRsp)

// 清除本轮声明宏，让同一翻译单元能按另一个类的签名再次展开方法表。
#include "fbs/macros/Undef.h"