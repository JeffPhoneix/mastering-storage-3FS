#pragma once

#include <chrono>
#include <folly/Range.h>
#include <memory>
#include <optional>
#include <sys/uio.h>

#include "common/net/Network.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 为连接状态机统一 TCP、域套接字和 RDMA 的就绪通知及字节收发接口。
class Socket {
 public:
  // 连接持有基类指针，释放时须执行具体套接字的析构。
  virtual ~Socket() = default;

  // describe this socket.
  // 供连接故障日志标识具体通信端点。
  virtual std::string describe() = 0;
  // 提供对端地址，处理器可据此计算连接访问级别。
  virtual folly::IPAddressV4 peerIP() = 0;

  // Peer IP extracted from the RoCE GID carried in the connection setup (data plane).
  // Only IBSocket on a RoCE link with an IPv4-mapped GID returns a value.
  // 默认没有数据面地址，只有能从 RoCE 标识还原 IPv4 的实现才提供该值。
  virtual std::optional<folly::IPAddressV4> peerIPFromGID() const { return std::nullopt; }

  // file descriptor monitored by epoll.
  // 事件循环监听此描述符，RDMA 实现通过完成事件驱动收发。
  virtual int fd() const = 0;

  // 将底层事件转换为连接层共用的位掩码，允许同时读写。
  using Events = uint32_t;
  // 通知读任务尝试取数据，一次通知可能涵盖多帧。
  constexpr static auto kEventReadableFlag = (1u << 0);
  // 通知写任务可继续提交，仍须有待发消息才能启动。
  constexpr static auto kEventWritableFlag = (1u << 1);
  // poll read and/or write events for this socket.
  // 接收原始 epoll 事件，返回可用方向或令连接进入清理的错误。
  virtual Result<Events> poll(uint32_t events) = 0;

  // receive a piece of buffer. return the received size.
  // 成功返回写入范围内的字节数，零让读任务尝试挂起，TCP 读到流末尾则返回关闭错误。
  virtual Result<size_t> recv(folly::MutableByteRange buf) = 0;
  // send a batch of buffers. return the send size.
  // len 是向量数，成功值是已接纳的前缀字节数，TCP 发送中可能改写向量的起点和长度。
  // 返回错误时不提供累计进度，即使前面的向量已经交给内核或网卡。
  virtual Result<size_t> send(struct iovec iov[], uint32_t len) = 0;
  // flush the write buffers.
  // RDMA 提交未满的尾槽，成功返回时无需等到网卡报告完成。
  virtual Result<Void> flush() = 0;
  // check the liveness of the socket.
  // 供连接检查路径探测底层状态，成功不代表某笔请求已应答。
  virtual Result<Void> check() = 0;
};
// 为需要共同持有套接字的调用方提供共享所有权类型。
using SocketPtr = std::shared_ptr<Socket>;

}  // namespace hf3fs::net
