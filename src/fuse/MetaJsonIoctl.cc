#include "MetaJsonIoctl.h"

#include <algorithm>

#include "lib/api/fuse.h"

namespace hf3fs::fuse {
// 从内联 ioctl 的输入副本中取出可移交给元数据客户端的请求串。
Result<std::string> MetaJsonIoctl::request(std::span<const char> input, size_t outputSize) {
  // 至少容纳一个内容字节和终止符，容量还须能编码进命令字且与输入长度一致。
  if (outputSize < 2 || outputSize > lib::fuse::kMetaJsonIoctlMaxCapacity || input.size() != outputSize) {
    // 在发起 JSON 请求前以参数错误拒绝不合法的缓冲区。
    return makeError(StatusCode::kInvalidArg, "invalid meta JSON ioctl buffer capacity");
  }
  // 只在本次输入范围内寻找首个零字节，避免越过缓冲区。
  auto end = std::find(input.begin(), input.end(), '\0');
  // 首字节即终止表示空请求，查到末尾则表示缺少终止符。
  if (end == input.begin() || end == input.end()) {
    // 两种情况都拒绝转发，避免把填充或截断内容当作命令。
    return makeError(StatusCode::kInvalidArg, "meta JSON ioctl requires nonempty NUL-terminated JSON");
  }
  // 只复制首个零字节之前的内容，不检查尾部填充，也不在这里解析 JSON。
  return std::string(input.begin(), end);
}

// handleIoctl 在元数据请求成功并处理失效通知后才封装回包，这里报错不会撤销操作。
Result<std::vector<char>> MetaJsonIoctl::response(std::string_view payload, size_t capacity) {
  // 独立检查回包容量是否落在内联命令可表示的区间内。
  if (capacity < 2 || capacity > lib::fuse::kMetaJsonIoctlMaxCapacity) {
    // 容量越界时直接返回参数错误，不按该长度分配内存。
    return makeError(StatusCode::kInvalidArg, "invalid meta JSON ioctl buffer capacity");
  }
  // 与传给 jsonRequest 的 capacity - 1 上限一致，空响应也可用单个零字节终止。
  if (payload.size() >= capacity) {
    // 以响应过大报错，避免截断后仍返回成功。
    return makeError(MetaCode::kFileTooLarge, "meta JSON ioctl response has no room for its NUL terminator");
  }
  // 载荷中已有零字节会让按字符串读取的调用方提前停止。
  if (payload.find('\0') != std::string_view::npos) {
    // 将异常响应归为输入输出错误，与调用方容量错误区分。
    return makeError(StatusCode::kIOError, "meta JSON ioctl received an embedded NUL in the response");
  }
  // 按调用方容量全量补零，终止符和未用尾部都有确定内容。
  std::vector<char> output(capacity, '\0');
  // 只覆盖载荷所占的前缀，保留紧随其后的零字节。
  std::copy(payload.begin(), payload.end(), output.begin());
  // 交给 handleIoctl 按整个缓冲区大小调用 fuse_reply_ioctl。
  return output;
}
}  // namespace hf3fs::fuse
