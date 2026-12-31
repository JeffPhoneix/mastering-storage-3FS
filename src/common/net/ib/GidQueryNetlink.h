#pragma once

#include <cstdint>
#include <linux/netlink.h>
#include <optional>
#include <string_view>
#include <sys/socket.h>

namespace hf3fs::net::detail {

// 两阶段共用同一发送布局，枚举设备只发消息头，查询字符设备才附带两个属性。
struct GidNetlinkRequest {
  // 消息头指定发送长度、查询命令、请求标志和用于核对回复的序号。
  nlmsghdr header;
  // 标记随后四字节为 RDMA 设备索引。
  nlattr indexAttr;
  // 保存按设备名匹配到的编号，第二阶段用它限定查询对象。
  uint32_t index;
  // 声明字符设备类型字符串的长度，含结束符但不含对齐填充。
  nlattr typeAttr;
  // 存放 uverbs、结尾零和一个对齐字节。
  char type[8];
};

// 核对整体布局等于消息头加两项各自对齐后的长度，避免多发额外填充。
static_assert(sizeof(GidNetlinkRequest) == NLMSG_HDRLEN + NLA_ALIGN(NLA_HDRLEN + 4) + NLA_ALIGN(NLA_HDRLEN + 7));

// 接收回调沿用 recvmsg 的描述符、消息缓冲区和标志约定，返回实际接收字节数或错误。
using GidRecvmsg = ssize_t (*)(int, msghdr *, int);
// chardev 为假时枚举设备，为真时按 index 查询该设备的 uverbs 驱动。
GidNetlinkRequest makeGidNetlinkRequest(bool chardev, uint32_t index) noexcept;
// 从 fd 逐包解析回复，首阶段匹配 deviceName 返回设备索引，次阶段返回驱动编号，失败返回空值。
std::optional<uint32_t> receiveGidNetlinkReply(int fd,
                                               bool chardev,
                                               std::string_view deviceName,
                                               GidRecvmsg recvFn = ::recvmsg) noexcept;

}  // namespace hf3fs::net::detail
