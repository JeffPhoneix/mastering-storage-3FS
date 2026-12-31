// 包含方先定义本轮规则，再引入服务清单；例如 MgmtdServiceBase 登记反射信息，MgmtdServiceStub.cc 生成发送方法。
#ifndef DEFINE_SERDE_SERVICE_METHOD_FULL
// 未定义完整规则时，显式六参数条目和经默认简写转来的条目都展开为空。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(ServiceName, methodName, MethodName, MethodId, RequestType, ResponseType)
#endif

#ifndef DEFINE_SERDE_SERVICE_METHOD
// 默认用清单给出的 MethodName 拼接 Req 和 Rsp，保留 methodName 和 MethodId 供客户端匹配和服务端分发。
// Mgmtd 方法 5 由 GetRoutingInfo 拼出消息类型，方法 33 用完整写法复用这对类型，客户端 send 按方法名区分两者。
// MgmtdServer::poolForMethod 将 5 交给路由查询池，33 则走普通处理路径，仍受处理器并发上限约束。
#define DEFINE_SERDE_SERVICE_METHOD(ServiceName, methodName, MethodName, MethodId) \
  DEFINE_SERDE_SERVICE_METHOD_FULL(ServiceName, methodName, MethodName, MethodId, MethodName##Req, MethodName##Rsp)
#endif
