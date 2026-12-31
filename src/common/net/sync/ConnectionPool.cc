#include "common/net/sync/ConnectionPool.h"

#include "common/utils/Duration.h"
#include "common/utils/FdWrapper.h"

namespace hf3fs::net::sync {

// 为一次同步调用借出目标地址的套接字，获取失败时由 callSync 统一向上返回连接失败。
Result<std::unique_ptr<TcpSocket>> ConnectionPool::acquire(Address addr) {
  // 在查找队列前记录起点，未能复用连接时查表耗时也计入建连预算。
  auto startTime = RelativeTime::now();
  // 只读取一次建连时限，后续轮询始终使用同一个截止时间。
  auto deadlineTime = startTime + config_.tcp_connect_timeout();
  // 定位目标地址的共享队列，返回后已不持有地址表锁。
  auto connections = getConnections(addr);

  // acquire from existing connections.
  // 先用空指针接收出队的所有权，未命中时再用它管理新建套接字。
  std::unique_ptr<TcpSocket> socket;
  // 只尝试出队一次，取到后仅检查本地描述符有效性，无法据此排除对端已断开。
  if (LIKELY(connections->try_dequeue(socket) && socket->valid())) {
    // 命中就直接交给调用方收发，跳过建连和可写等待。
    return std::move(socket);
  }

  // establish a new connection.
  // 队列为空或取出的描述符无效时立即新建流套接字，按地址类型选择 Unix 域或 IPv4。
  socket = std::make_unique<TcpSocket>(::socket(addr.isUNIX() ? AF_UNIX : AF_INET, SOCK_STREAM, 0));
  // 系统调用未取得有效描述符时，后续非阻塞设置和连接都无法进行。
  if (UNLIKELY(!socket->valid())) {
    auto msg = fmt::format("Create socket failed, addr {}, errno {}", addr, errno);
    XLOG(ERR, msg);
    // 把目标地址和创建时的系统错误随套接字错误一起返回。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }
  // 用 Folly 的句柄视图设置同一描述符，关闭责任仍在 TcpSocket。
  folly::NetworkSocket sock(socket->fd());
  // 先改为非阻塞模式，使尚未完成的连接可以交给带时限的轮询等待。
  int ret = folly::netops::set_socket_non_blocking(sock);
  // 设置失败时不能依赖非阻塞建连语义，直接终止本次获取。
  if (UNLIKELY(ret == -1)) {
    auto msg = fmt::format("EpollWorker set_socket_non_blocking({}) failed: errno {}", sock.toFd(), errno);
    XLOG(ERR, msg);
    // 返回错误时局部智能指针析构并关闭刚创建的描述符。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }
  // 设置执行新程序时自动关闭，避免新程序继承池中的连接。
  ret = folly::netops::set_socket_close_on_exec(sock);
  // 设置失败时放弃这个套接字，不继续向目标发起连接。
  if (UNLIKELY(ret == -1)) {
    auto msg = fmt::format("EpollWorker set_socket_close_on_exec({}) failed: errno {}", sock.toFd(), errno);
    XLOG(ERR, msg);
    // 将标志设置失败归为套接字错误，退出时同样由 TcpSocket 关闭描述符。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }

  // Unix 域地址用文件系统路径定位监听端，不能直接按 IPv4 地址和端口连接。
  if (addr.isUNIX()) {
    // 为内核准备含路径的 Unix 域地址结构。
    struct sockaddr_un destAddr;
    // 预先清零路径数组，让限长复制后保留的最后一个字节为零。
    memset(&destAddr, 0, sizeof(destAddr));
    // 地址族与创建流套接字时选择的 AF_UNIX 对应。
    destAddr.sun_family = AF_UNIX;
    // 这里直接解引用路径结果，要求 ip 是有效的路径前缀索引，端口用作路径后缀。
    auto path = addr.domainSocketPath();
    // 最多复制路径数组长度减一的字节，超长路径会被截断。
    ::strncpy(destAddr.sun_path, path->c_str(), sizeof(destAddr.sun_path) - 1);
    // 向内核传递整个 Unix 域地址结构的长度。
    socklen_t destAddrLen = sizeof(destAddr);
    // 向该路径发起非阻塞连接，返回值留到两个地址分支汇合后判断。
    ret = ::connect(socket->fd(), (struct sockaddr *)&destAddr, destAddrLen);
  // 所有非 Unix 域地址都走 IPv4 流套接字分支。
  } else {
    // IPv4 目标由地址和端口共同标识。
    struct sockaddr_in destAddr;
    // 清零结构中未显式填写的填充字节。
    memset(&destAddr, 0, sizeof(destAddr));
    // 让内核按 IPv4 布局解释后面的地址和端口。
    destAddr.sin_family = AF_INET;
    // 直接沿用 Address 中保存的 IPv4 地址字节。
    destAddr.sin_addr.s_addr = addr.ip;
    // 端口以主机序保存，交给内核前转为网络字节序。
    destAddr.sin_port = htons(addr.port);
    // 本分支按 IPv4 地址结构的大小传参。
    socklen_t destAddrLen = sizeof(destAddr);
    // 向指定 IP 和端口发起连接，未立即完成时由下方轮询接续。
    ret = ::connect(socket->fd(), (struct sockaddr *)&destAddr, destAddrLen);
  }
  // 立即成功和 EINPROGRESS 都进入等待阶段，其他错误直接结束本次建连。
  if (UNLIKELY(ret != 0 && errno != EINPROGRESS)) {
    auto msg = fmt::format("Socket connect failed, errno {}", errno);
    XLOG(ERR, msg);
    // 连接失败的套接字随局部变量释放，不放回空闲队列。
    return makeError(RPCCode::kConnectFailed, std::move(msg));
  }

  // 即使 connect 立即成功也走此循环，每轮只等待同一个套接字，不重新建连。
  while (true) {
    // 每轮重新读取当前时间，避免空事件或信号中断重置等待预算。
    auto now = RelativeTime::now();
    // 到达截止时间就停止等待，包括首次轮询前预算已用尽的情形。
    if (now >= deadlineTime) {
      auto msg = fmt::format("RPC connect timeout {}", (now - startTime).asMs());
      XLOG(ERR, msg);
      // 池内以超时错误记录本次失败，未交给调用方的套接字在退出时关闭。
      return makeError(RPCCode::kTimeout, std::move(msg));
    }
    // 只用剩余时间等待可写、错误或挂断，轮询超时以及 EINTR、EAGAIN 都可能返回空事件。
    auto result = socket->pollWithTimeout(POLLOUT | POLLERR | POLLHUP, deadlineTime - now);
    // 轮询失败或检测到错误、挂断时直接传播错误，避免将这些连接交给收发逻辑。
    RETURN_AND_LOG_ON_ERROR(result);
    // 以可写标志作为结束等待的条件，空事件则回到循环顶部复查截止时间。
    if (result.value() & Socket::kEventWritableFlag) {
      // 跳出轮询后才转移套接字，实际请求仍需由 callSync 发送。
      break;
    }
  }
  // 返回独占连接，后续收发或解码失败时由调用方释放它。
  return std::move(socket);
}

// callSync 成功解码响应结果后按原地址归还连接，即使结果中携带业务错误也可复用。
void ConnectionPool::restore(Address addr, std::unique_ptr<TcpSocket> socket) {
  // 归还和借出使用同一地址表，其他线程也能取到这条空闲连接。
  auto connections = getConnections(addr);
  // 队列满时 try_enqueue 不移走指针，函数返回即关闭多余连接，不改变已解码的结果。
  connections->try_enqueue(std::move(socket));
}

// 先查本线程缓存，首次访问该地址时再到全池共享表中查找或创建队列。
ConnectionPool::Connections *ConnectionPool::getConnections(Address addr) {
  // 按地址取得本线程的指针槽，新插入的槽初始化为空指针。
  auto &cached = (*tlsCache_)[addr];
  // 非空说明本线程此前已取得队列，池内没有单独删除地址队列的路径。
  if (LIKELY(cached != nullptr)) {
    // 复用稳定的堆对象地址，绕过共享表的查找和加锁。
    return cached;
  }

  // 其他线程也可能首次访问该地址，用独占锁把共享表插入和队列初始化放在一起。
  auto lock = std::unique_lock(mutex_);
  // 在锁内查找或插入地址槽，先到线程已经创建的队列会在这里被找到。
  auto &connections = map_[addr];
  // 只在共享槽仍为空时创建，避免覆盖其他线程已缓存指针的队列。
  if (connections == nullptr) {
    // 用此刻配置的容量创建有界队列，后续访问沿用这次分配的容量。
    connections = std::make_unique<Connections>(config_.max_connection_num());
  }
  // 只把裸指针写入线程缓存，所有权留在共享表，返回时释放表锁。
  return cached = connections.get();
}

}  // namespace hf3fs::net::sync
