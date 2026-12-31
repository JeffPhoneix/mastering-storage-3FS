// 每轮服务清单结束后都要检查简写宏，包括由包含方自行提供的版本。
#ifdef DEFINE_SERDE_SERVICE_METHOD
// 移除四参数入口，让下一轮可以重新选择消息类型的推导规则。
#undef DEFINE_SERDE_SERVICE_METHOD
#endif

// 完整规则可能来自服务基类、客户端桩或操作实现，也可能是 SerdeDef 提供的空展开。
#ifdef DEFINE_SERDE_SERVICE_METHOD_FULL
// 清除六参数入口，避免下一次包含时沿用本轮的声明或方法体。
#undef DEFINE_SERDE_SERVICE_METHOD_FULL
#endif
