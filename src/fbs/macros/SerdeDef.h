// 每轮包含服务清单时保留调用方预定义的展开规则，让同一条目能分别生成反射信息、桩或服务实现。
#ifndef DEFINE_SERDE_SERVICE_METHOD_FULL
// 未提供六参数规则时显式条目展开为空，经下方简写转来的条目也不产生声明。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(ServiceName, methodName, MethodName, MethodId, RequestType, ResponseType)
#endif

// 调用方可单独接管四参数条目，只有缺省时才按统一命名推导消息类型。
#ifndef DEFINE_SERDE_SERVICE_METHOD
// 保留服务名、方法名和编号，用大写开头的 MethodName 拼出请求与响应类型，交给本轮完整规则。
// 例如 getRoutingInfo 的编号为 5，而编号 33 的转发方法用完整写法复用同一对消息类型。
#define DEFINE_SERDE_SERVICE_METHOD(ServiceName, methodName, MethodName, MethodId) \
  DEFINE_SERDE_SERVICE_METHOD_FULL(ServiceName, methodName, MethodName, MethodId, MethodName##Req, MethodName##Rsp)
#endif
