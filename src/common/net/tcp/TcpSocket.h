#pragma once

#include <folly/IPAddressV4.h>

#include "common/net/Socket.h"
#include "common/utils/Address.h"
#include "common/utils/Duration.h"
#include "common/utils/FdWrapper.h"

namespace hf3fs::net {

// 为异步 Transport 和同步连接池封装流式套接字，接入端也用它承接 Unix 域连接。
class TcpSocket : public Socket {
 public:
  // 主动建连时先创建空对象，等 Folly 建连成功再接管描述符。
  TcpSocket() = default;
  // 接管调用方传入的描述符，调试开关只控制打开和关闭时的跟踪日志。
  explicit TcpSocket(int fd, bool logDebugInfo = false);

  // 同步请求出错未归还连接时，局部智能指针析构也会走到这里释放描述符。
  ~TcpSocket() override { close(); }

  // file descriptor monitored by epoll. [Socket]
  // 借出当前描述符供事件循环注册，所有权仍留在本对象。
  int fd() const final { return fd_; }

  // start the connection with timeout in the IO thread pool executor.
  // 须在 IOThreadPoolExecutor 上调用，成功仅表示本次建连和初始化完成，尚未注册事件或入池。
  CoTryTask<void> connect(Address addr, Duration timeout);

  // describe the address of the peer.
  // 用缓存地址生成诊断信息，收发失败时无需再向内核查询对端。
  std::string describe() final { return peerAddr_.str(); }

  // return the address of the peer.
  // 返回地址副本，IOWorker 据其中的类型创建入站 Transport。
  auto peerAddr() const { return peerAddr_; }

  // 访问控制读取缓存的 IPv4，入站 Unix 域连接经 init(true) 后按 0.0.0.0 匹配。
  folly::IPAddressV4 peerIP() final { return folly::IPAddressV4::fromLong(peerAddr_.ip); }

  // poll read and/or write events for this socket.
  // 将事件循环已取得的 epoll 位转换为读写就绪位，错误和挂断优先返回失败。
  Result<Events> poll(uint32_t events) final;

  // receive a piece of buffer. return the received size.
  // 成功值是本次填入的字节数，非空范围暂时无数据可返回零，读到流末尾则返回 kSocketClosed。
  Result<size_t> recv(folly::MutableByteRange buf) final;

  // send a batch of buffers. return the send size.
  // len 是段数，短写可改动传入的 iovec，调用者须按成功返回的字节数推进原始队列。
  Result<size_t> send(struct iovec iov[], uint32_t len) final;

  // flush the write buffers. ignore for TCP.
  // 数据已由 sendmsg 交给内核，这里没有额外的用户态发送批次需要提交。
  Result<Void> flush() final { return Void{}; }

  // check the liveness of the socket.
  // 此接口直接成功，调用者无法据此判断对端是否仍在线。
  Result<Void> check() final { return Void{}; };

  // close this socket.
  // 释放所持描述符，允许 Transport 提前关闭后由析构函数再次调用。
  void close();

  // initialize this socket.
  // 为事件循环设置描述符属性，接入 Unix 域连接时调用方需显式传入 true。
  Result<Void> init(bool isDomainSocket = false);

  // valid.
  // 同步池借出连接时只检查描述符是否为有效值，后续读写仍可能发现断连。
  bool valid() const { return fd_.valid(); }

  // ::poll with timeout.
  // 输入 poll 事件位，成功返回 Socket 就绪位，单次等待超时或中断均返回空掩码。
  Result<Events> pollWithTimeout(short events, Duration timeout);

  // send a buffer in sync mode.
  // 从 buff 发送 size 字节，只有仍需等待可写时才检查从 startTime 算起的请求期限。
  Result<Void> sendSync(uint8_t *buff, uint32_t size, RelativeTime startTime, Duration timeout);

  // receive a piece of buffer in sync mode.
  // 读满指定范围才成功，callSync 读取帧头和正文时沿用发送阶段的起点和时限。
  Result<Void> recvSync(folly::MutableByteRange buf, RelativeTime startTime, Duration timeout);

 private:
  // 独占描述符，初值和关闭后的值均为 -1。
  FdWrapper fd_;
  // 初始为全零地址，异步路径由 init 填充，同步池自行建连时保留初值。
  Address peerAddr_{0};
  // 默认关闭描述符跟踪，入站路径从 IOWorker 配置传入开关。
  bool logDebugInfo_{false};
};

}  // namespace hf3fs::net
