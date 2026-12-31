#pragma once

#include <cstdint>
#include <string_view>

namespace hf3fs {
// NOTE: `StatusCode` is used as the namespace name so here we use `status_code_t` as the type name.
// 状态的存储和序列化共用十六位无符号编号，Status 将它放在指针高位。
using status_code_t = uint16_t;

// 公共条目直接在 StatusCode 下声明常量，调用方无需指定子系统。
#define RAW_STATUS(name, value)                   \
  namespace StatusCode {                          \
  inline constexpr status_code_t k##name = value; \
  }

// 其余条目把所属模块拼入命名空间，数值仍须在全表唯一才能用同一个 switch 分派。
#define STATUS(ns, name, value)                     \
  namespace ns##Code {                              \
    inline constexpr status_code_t k##name = value; \
  }

// 这里把清单展开为常量，源文件还会按同一清单生成名称和分类分支。
#include "StatusCodeDetails.h"

// 展开后清理入口宏，避免后续包含沿用本轮的声明规则。
#undef STATUS
#undef RAW_STATUS

// 分类由清单逐项指定，例如 11020 属于 KvService，编号除以一千得不到该枚举值。
enum class StatusCodeType {
  // 未登记的编号落入 Invalid，元数据重试判断走默认分支，与已登记的公共码 kUnknown 不同。
  Invalid = -1,
  // 公共状态包含零码和跨模块错误，元数据重试判断对此类直接返回否。
  Common = 0,
  // 事务类交由事务助手进一步判断能否重试。
  Transaction,
  // 通信类在文件系统出口统一映射为远端输入输出错误。
  RPC,
  // 元数据类还需结合预期错误和重试区间解读。
  Meta,
  // 服务端块操作返回的原始错误，客户端接收后可能换码。
  Storage,
  // 管理服务返回的路由、注册及会话错误。
  Mgmtd,
  // 管理客户端本地获取主节点或路由时的失败。
  MgmtdClient,
  // 存储客户端统一后的操作结果所属类别，重复转换时原样保留。
  StorageClient,
  // 客户端代理的文件句柄和共享缓冲区错误。
  ClientAgent,
  // 命令用法错误与服务调用失败分别归类。
  Cli,
  // 对象存储服务的表、租约及读写错误归入此类。
  KvService,
};

namespace StatusCode {
// 返回静态名称视图，未登记编号也有固定的占位名称。
std::string_view toString(status_code_t code);

// 只按清单中实际登记的编号分类，未命中返回 Invalid。
StatusCodeType typeOf(status_code_t code);

// 返回正的 errno，调用方须先排除成功并还原负状态码，传入 kOK 也会得到 EIO。
int toErrno(status_code_t code);
}  // namespace StatusCode
}  // namespace hf3fs
