#pragma once

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/utils/Result.h"

namespace hf3fs::fuse {
// Reserved transport for future operations bound to an opened file/directory.
// Pure byte framing; identity comes separately from the FUSE inode, never JSON.
// 虚拟命令文件和普通节点共用内联格式，普通节点的绑定身份由 handleIoctl 另传 inode。
struct MetaJsonIoctl {
  // 输入输出字节数须相等且至少为二，虚拟命令文件的零容量命令另走句柄接口。
  static Result<std::string> request(std::span<const char> input, size_t outputSize);
  // 构造恰好占满指定容量的回包，拒绝无法完整表示的字符串。
  static Result<std::vector<char>> response(std::string_view payload, size_t capacity);
};
}  // namespace hf3fs::fuse
