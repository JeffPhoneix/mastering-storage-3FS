// 项目关闭了 toml++ 的纯头文件模式，在这个编译单元启用实现。
#define TOML_IMPLEMENTATION
// 包含时展开解析器和格式化器定义，供其他只引入声明的配置代码链接。
#include "common/utils/Toml.hpp"
