// 服务清单末尾撤销两种规则，包括包含方自定义的版本；下一轮包含 SerdeDef.h 时会重新补齐缺省定义。
#ifdef DEFINE_SERDE_SERVICE_METHOD
#undef DEFINE_SERDE_SERVICE_METHOD
#endif

// 即使本轮清单只写了四参数条目，也要清除它们转用的六参数规则。
#ifdef DEFINE_SERDE_SERVICE_METHOD_FULL
#undef DEFINE_SERDE_SERVICE_METHOD_FULL
#endif
