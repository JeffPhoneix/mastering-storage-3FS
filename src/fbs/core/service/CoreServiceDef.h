// 此清单由协议、服务和客户端分别展开，默认宏按方法类型名拼出请求与响应类型。
#include "fbs/macros/SerdeDef.h"

// 方法 1 原样返回回显消息，请求和响应使用同一消息结构。
DEFINE_SERDE_SERVICE_METHOD(Core, echo, Echo, 1)
// 方法 2 按配置键读取目标进程的当前 TOML 内容。
DEFINE_SERDE_SERVICE_METHOD(Core, getConfig, GetConfig, 2)
// 方法 3 在目标节点渲染模板，可选在副本上验证更新效果。
DEFINE_SERDE_SERVICE_METHOD(Core, renderConfig, RenderConfig, 3)
// 方法 4 请求实际修改运行配置，进入管理权限和身份校验路径。
DEFINE_SERDE_SERVICE_METHOD(Core, hotUpdateConfig, HotUpdateConfig, 4)
// 方法 5 查询最近一次推送尝试的结果，不能用来确认方法 4 是否成功。
DEFINE_SERDE_SERVICE_METHOD(Core, getLastConfigUpdateRecord, GetLastConfigUpdateRecord, 5)
// 方法 6 请求目标进程向自身发送终止信号，受管理访问级别限制。
DEFINE_SERDE_SERVICE_METHOD(Core, shutdown, Shutdown, 6)

// 展开结束后清理方法宏，以便其他包含点重新指定展开方式。
#include "fbs/macros/Undef.h"
