#pragma once

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/utils/Result.h"

namespace hf3fs::fuse {
// Reserved transport for future operations bound to an opened file/directory.
// Pure byte framing; identity comes separately from the FUSE inode, never JSON.
// 封装元数据 JSON 的定长双向缓冲区，虚拟命令文件与绑定节点的调用共用此格式。
struct MetaJsonIoctl {
  // 校验输入输出等长并复制首个零字节前的非空载荷，语义解析留给下游。
  static Result<std::string> request(std::span<const char> input, size_t outputSize);
  // 构造恰好占满指定容量的回包，拒绝无法完整表示的字符串。
  static Result<std::vector<char>> response(std::string_view payload, size_t capacity);
};
}  // namespace hf3fs::fuse
