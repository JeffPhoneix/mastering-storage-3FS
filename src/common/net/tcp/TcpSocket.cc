#include "common/net/tcp/TcpSocket.h"

#include <cerrno>
#include <folly/Likely.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncSocketException.h>
#include <folly/io/coro/Transport.h>
#include <folly/logging/xlog.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/socket.h>

#include "common/net/Network.h"
#include "common/utils/Duration.h"

namespace hf3fs::net {
namespace {
// 将描述符开关记录送到单独的网络调试日志类别。
folly::Logger debugLogger("common.net.debug");

// 把 Folly 建连异常映射为连接管理器判断超时和重试次数所用的状态码。
status_code_t connectErrorCode(const folly::exception_wrapper &error) {
  // 尝试从异常包装中取出带有套接字错误类型和系统错误号的对象。
  auto *socketError = error.get_exception<folly::AsyncSocketException>();
  // 其他异常缺少这里能识别的瞬时失败依据。
  if (!socketError) {
    // 普通建连失败会让 TCP 重试策略停止重试该错误。
    return RPCCode::kConnectFailed;
  }
  // Folly 自身的计时器和内核都可能先报告超时。
  if (socketError->getType() == folly::AsyncSocketException::TIMED_OUT || socketError->getErrno() == ETIMEDOUT) {
    // 超时单独返回，不计入连接循环对可重试错误的三次限制。
    return RPCCode::kConnectTimeout;
  }
  // NOT_OPEN ("Socket not open") also covers transient connect failures. Use
  // the saved errno, not the exception type or message, to decide retryability.
  // 按异常保存的错误号分类，协程恢复时当前线程的 errno 可能已改变。
  switch (socketError->getErrno()) {
    // 拒绝、重置或中止只说明这一次连接未建立，允许后续重新发起。
    case ECONNREFUSED:
    case ECONNRESET:
    case ECONNABORTED:
    // 网络或目标主机暂不可达时，连接管理器仍可在剩余时间内再试。
    case ENETUNREACH:
    case EHOSTUNREACH:
    // 内核缓冲区或内存短缺也归入可恢复的资源压力。
    case ENOBUFS:
    case ENOMEM:
    // newConnectedSocket does not bind a source address, so EADDRNOTAVAIL can
    // indicate exhausted ephemeral ports rather than an invalid bind address.
    // 未指定源地址时，临时端口耗尽也可能导致地址不可用。
    case EADDRNOTAVAIL:
    // 暂时无法执行或被信号中断时同样交给上层重新建连。
    case EAGAIN:
    case EINTR:
      // 连接循环累计三次此类 TCP 失败后会转为带耗尽标记的建连失败。
      return RPCCode::kConnectRetryable;
    // 未列出的错误没有进入 TCP 瞬时错误集合。
    default:
      // 保留普通失败分类，由外层决定是否还有其他地址可用。
      return RPCCode::kConnectFailed;
  }
}

// 从出现 EPOLLERR 的描述符提取具体原因，供事件处理路径报告。
String getEpollErrMessage(int fd) {
  // 单独保存内核挂在套接字上的待取错误，避免与查询调用的 errno 混淆。
  int err = 0;
  // 传入错误码缓冲区的字节容量，内核会回填实际长度。
  socklen_t len = sizeof(err);
  // 读取并清除 SO_ERROR，调用失败时只能解释查询本身为何失败。
  if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) == -1) {
    // 用当前 errno 描述读取选项失败的原因。
    return fmt::format("Unable to retrieve socket error: {} {}", errno, std::strerror(errno));
  }
  // 查询成功且有待取错误时，采用内核返回的套接字错误号。
  if (err != 0) {
    // 同时保留数字和文本，便于对应系统错误。
    return fmt::format("socket error: {} {}", err, std::strerror(err));
  }
  // 即使没有取到具体错误，调用方仍会将原来的 EPOLLERR 上报为失败。
  return fmt::format("EPOLLERR detected, but no specific error reported");
}
}  // namespace

// 各连接共享按目标地址记录的最近报错时刻，并发容器的查询与更新分两步完成。
static folly::ConcurrentHashMap<Address, RelativeTime> lastLogErrorTime;

// 接收监听器移交的连接或同步池刚创建的套接字，构造时不查询对端。
TcpSocket::TcpSocket(int fd, bool logDebugInfo)
    // 用包装器接管原描述符，后续初始化失败也会随对象释放。
    : fd_(fd),
      // 保存本次开关，使关闭日志与打开日志使用相同条件。
      logDebugInfo_(logDebugInfo) {
  // 仅在调用方要求跟踪时记录传入的描述符编号。
  if (logDebugInfo) {
    FB_LOGF(debugLogger, DBG3, "TcpSocket open fd={}", fd);
  }
}

// 统一处理 Transport 显式关闭和对象析构两条释放路径。
void TcpSocket::close() {
  // 只在仍持有描述符时记录关闭，避免析构时重复打印。
  if (logDebugInfo_ && fd_.valid()) {
    FB_LOGF(debugLogger, DBG3, "TcpSocket close fd={}", static_cast<int>(fd_));
  }
  // 包装器只关闭有效描述符并将其置为 -1，后续关闭会跳过系统调用。
  fd_.close();
}

// 为出站 Transport 建立一次连接，重试和等待者唤醒由连接管理器负责。
CoTryTask<void> TcpSocket::connect(Address addr, Duration timeout) {
  // 获取当前协程的执行器，后续要从它取得驱动建连的事件循环。
  auto executor = co_await folly::coro::co_current_executor;
  // 检查执行器是否提供 I/O 线程池的 EventBase 接口。
  auto ioExecutor = dynamic_cast<folly::IOThreadPoolExecutor *>(executor);
  // 执行器类型不符时无法按此路径调度异步建连。
  if (UNLIKELY(ioExecutor == nullptr)) {
    auto msg = fmt::format("this is not IOThreadPoolExecutor!");
    XLOG(ERR, msg);
    // 在发起网络操作前返回参数错误，避免将调度问题归为对端故障。
    co_return makeError(StatusCode::kInvalidArg, std::move(msg));
  }

  // 等待建连结束，用 Try 接住异步异常以便按原因返回项目状态码。
  auto result = co_await co_awaitTry(
      // 在池内事件循环上连接转换后的目标地址，传给 Folly 的时限以毫秒计。
      folly::coro::Transport::newConnectedSocket(ioExecutor->getEventBase(), addr.toFollyAddress(), timeout.asMs()));
  // 失败时没有可移交的连接，先判断本次是否需要打印错误。
  if (UNLIKELY(result.hasException())) {
    // 用相对时钟计算与同一目标上次报错的间隔。
    auto now = RelativeTime::now();
    // 间隔不足十秒时跳过日志，并发失败可能同时通过这次检查。
    if (now - lastLogErrorTime[addr] >= 10_s) {
      XLOGF(ERR, "connect {} failed: {}", addr.str(), result.exception().what());
      // 仅打印后更新该地址的时间，持续失败不会因每次跳过而延长抑制期。
      lastLogErrorTime.insert_or_assign(addr, now);
    }
    // 日志被抑制时仍返回分类后的错误和原始异常信息。
    co_return makeError(connectErrorCode(result.exception()), fmt::format("error: {}", result.exception().what()));
  }

  // 在结果存活期间借用 Folly 传输对象以提取底层连接。
  auto &tr = result.value();
  // 从 AsyncSocket 分离描述符交给 fd_，使临时传输对象销毁后连接仍可使用。
  fd_ = tr.getTransport()->getUnderlyingTransport<folly::AsyncSocket>()->detachNetworkSocket().toFd();
  // 按默认非域套接字路径初始化，失败时描述符仍由本对象持有。
  CO_RETURN_AND_LOG_ON_ERROR(init());
  // 本地连接已可交给上层注册 epoll，此时尚未通知连接池等待者。
  co_return Void{};
}

// 解码 Transport 传来的事件快照，此处不会再次等待内核事件。
Result<TcpSocket::Events> TcpSocket::poll(uint32_t events) {
  // 错误与读写或挂断同时出现时优先提取套接字错误。
  if (events & EPOLLERR) {
    // 返回错误后 Transport 会把读写两侧都纳入错误处理。
    return makeError(RPCCode::kSocketError, getEpollErrMessage(fd()));
  }
  // 没有 EPOLLERR 时仍要单独识别挂断，即使同时带有可读位。
  if (events & EPOLLHUP) {
    // 挂断直接返回套接字错误，不再交付同一批事件中的就绪位。
    return makeError(RPCCode::kSocketError, "socket hang up (peer closed connection)");
  }
  // 从空集合开始，只向上层传递 Socket 接口定义的位。
  TcpSocket::Events out{};
  // 有输入事件时允许 Transport 调度读任务。
  if (events & EPOLLIN) {
    // 标记可尝试读取，完整消息仍需上层按帧解析。
    out |= kEventReadableFlag;
  }
  // 独立检查输出位，保留同时可读可写的情况。
  if (events & EPOLLOUT) {
    // 标记可尝试发送，实际调度还取决于是否有待写消息。
    out |= kEventWritableFlag;
  }
  // 仅有未映射的事件时返回空掩码。
  return out;
}

// 在一次读就绪处理中尽量读尽现有数据，适配边沿触发的事件循环。
Result<size_t> TcpSocket::recv(folly::MutableByteRange buf) {
  // 累计本次多次读取的字节数，空范围直接得到零。
  size_t readSize = 0;
  // 只要目标范围还有空间就继续尝试，避免用零长度读取判断断连。
  while (!buf.empty()) {
    // 从当前未填充区间的起点读取，最多写入其剩余容量。
    int ret = ::read(fd_, buf.data(), buf.size());
    // 正数只表示这次取得了数据，仍可能有更多字节可读。
    if (LIKELY(ret > 0)) {
      // 将本轮进度计入上层追加到读缓冲区的总长度。
      readSize += ret;
      // 只移动局部视图，下一轮不会覆盖刚收到的数据。
      buf.advance(ret);
      // 即使发生短读也继续尝试，直到填满或内核报告暂时无数据。
      continue;
    // 非空范围读到零表示流已到达末尾。
    } else if (ret == 0) {
      auto msg = fmt::format("connection is closed: fd {}, peer {}", fd_, describe());
      XLOG(INFO, msg);
      // 即使本轮调用此前读到过数据也返回关闭错误，Transport 将进入清理。
      return makeError(RPCCode::kSocketClosed, std::move(msg));
    // 非阻塞读取暂时无数据时结束本轮，保留已经取得的进度。
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      // 返回零时 Transport 会检查是否有新唤醒，再决定挂起或重试。
      return readSize;
    // 信号中断没有带来新字节，保留当前写入位置。
    } else if (errno == EINTR) {
      // 直接重试读取，无需等待下一次边沿通知。
      continue;
    // 其他读错误会终止本次收包并记录描述符和对端。
    } else {
      auto msg = fmt::format("read error: fd {}, peer {}, errno {}", fd_, describe(), errno);
      XLOG(INFO, msg);
      // 将系统读取失败与正常流结束区分开，交由调用方收尾。
      return makeError(RPCCode::kSocketError, std::move(msg));
    }
  }
  // 目标已填满，返回实际写入的总字节数。
  return readSize;
}

// 把单次发送的字节数分摊到各段，按引用更新首个未发完的段下标。
static void updateIOVec(struct iovec iov[], uint32_t len, uint32_t &begin, size_t written) {
  // 从 begin 起逐段扣除已发送长度，到达段数 len 时整批完成。
  while (begin < len) {
    // 直接引用调用方的段描述符，让下一次 sendmsg 看到更新后的范围。
    auto &current = iov[begin];
    // 本轮剩余进度不足以覆盖当前段时，后续段尚未发送。
    if (written < current.iov_len) {
      // 按字节跳过已发送的前缀，避免重复发送。
      current.iov_base = reinterpret_cast<uint8_t *>(current.iov_base) + written;
      // 同步缩短长度，使段尾仍落在原缓冲区边界。
      current.iov_len -= written;
      // 停在这个未发完的段，保留 begin 供下轮使用。
      break;
    // 当前段全部发完，剩余进度可能还跨过后面的段。
    } else {
      // 扣除整段长度，只将余量用于下一段。
      written -= current.iov_len;
      // 越过已完成的段，恰好写到段尾时也要推进下标。
      ++begin;
    }
  }
}

// 尽量写出一批分散缓冲区，返回内核接受的字节数供上层推进发送队列。
Result<size_t> TcpSocket::send(struct iovec iov[], uint32_t len) {
  // 累计整批进度，套接字一开始就不可写时可返回零。
  size_t writeSize = 0;
  // 从下标零开始，随每次成功发送推进首个待发段的位置。
  uint32_t begin = 0;

  // 整批复用消息头，每轮只更新待发向量的范围。
  struct msghdr msghdr;
  // 清空目标地址和控制信息等字段，沿已建立的连接发送。
  memset(&msghdr, 0, sizeof(msghdr));

  // 只要还有未完成的段就继续发送，空批次不调用内核。
  while (begin < len) {
    // 指向首个待发段，其起点可能已因短写而改变。
    msghdr.msg_iov = &iov[begin];
    // 传入剩余段数，排除已完整写出的前缀。
    msghdr.msg_iovlen = len - begin;
    // 禁止断流写入触发 SIGPIPE，让调用方通过返回值处理失败。
    int ret = ::sendmsg(fd_, &msghdr, MSG_NOSIGNAL);

    // 正数表示内核接受了数据，无法据此判断对端是否已处理请求。
    if (LIKELY(ret > 0)) {
      // 累计多轮进度，供 Transport 推进原始待写列表。
      writeSize += ret;
      // 只用本轮返回值移动游标，避免重复扣除先前已发送的字节。
      updateIOVec(iov, len, begin, ret);
      // 有进展时立即尝试发送余下部分，无需先等可写事件。
      continue;
    // 此实现将非空段列表发送返回零视为连接关闭。
    } else if (ret == 0) {
      auto msg = fmt::format("connection is closed: fd {}, peer {}", fd_, describe());
      XLOG(INFO, msg);
      // 返回关闭错误，避免在同一位置空转。
      return makeError(RPCCode::kSocketClosed, std::move(msg));
    // 内核暂时无法接收更多数据时，将未发送部分留给上层续写。
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      // Transport 按累计值推进队列，若不足预期则检查能否挂起写任务。
      return writeSize;
    // 信号中断未提交本轮数据，保持向量和累计值不变。
    } else if (errno == EINTR) {
      // 从同一段和偏移重试系统调用。
      continue;
    // 其他写失败需要记录对端和系统错误号。
    } else {
      auto msg = fmt::format("write error: fd {}, peer {}, errno {}", fd_, describe(), errno);
      XLOG(INFO, msg);
      // 即使先前已有部分写入也只返回错误，Transport 转入失败清理。
      return makeError(RPCCode::kSocketError, std::move(msg));
    }
  }
  // 所有段已交给内核，调用方可以从队列移除相应字节。
  return writeSize;
}

// 在连接交给事件循环前设置描述符属性并缓存对端信息。
Result<Void> TcpSocket::init(bool isDomainSocket /* = false */) {
  // 用 Folly 的套接字类型调用网络接口，关闭责任仍在 fd_。
  folly::NetworkSocket sock(fd_);
  // 设置非阻塞模式，使读写循环在暂时无法推进时能够退出。
  int ret = folly::netops::set_socket_non_blocking(sock);
  // 设置失败后继续读写可能阻塞负责其他连接的工作线程。
  if (UNLIKELY(ret == -1)) {
    auto msg = fmt::format("EpollWorker set_socket_non_blocking({}) failed: errno {}", sock.toFd(), errno);
    XLOG(ERR, msg);
    // 终止初始化，调用方不会把这条连接注册到事件循环。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }
  // 设置执行新程序时关闭描述符，避免连接被新程序继承。
  ret = folly::netops::set_socket_close_on_exec(sock);
  // 第二项设置失败时，前面的非阻塞属性仍然生效。
  if (UNLIKELY(ret == -1)) {
    auto msg = fmt::format("EpollWorker set_socket_close_on_exec({}) failed: errno {}", sock.toFd(), errno);
    XLOG(ERR, msg);
    // 返回初始化错误，由持有 TcpSocket 的对象负责关闭。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }

  // 监听器接收 Unix 域连接时显式选择此分支，无需解析 IPv4 地址。
  if (isDomainSocket) {
    // 域连接没有 IPv4 对端，访问控制看到的地址为 0.0.0.0。
    peerAddr_.ip = 0;
    // 端口同样使用零占位。
    peerAddr_.port = 0;
    // 标记域套接字类型，让入站 Transport 能按类型查询对端进程凭据。
    peerAddr_.type = Address::UNIX;
    // 地址标记已齐备，跳过下方的 IPv4 查询。
    return Void{};
  }

  // 为内核返回的 IPv4 对端地址和端口准备空间。
  struct sockaddr_in addr;
  // 输入可写字节数，由 getpeername 回填地址长度。
  socklen_t addrlen = sizeof(addr);
  // 查询已连接描述符的实际对端，入站连接由此取得远端源地址。
  ret = ::getpeername(fd_, (struct sockaddr *)&addr, &addrlen);
  // 查询失败时无法为上层提供可用的对端地址。
  if (UNLIKELY(ret == -1)) {
    XLOGF(ERR, "::getpeername({}) failed: errno {}", sock.toFd(), errno);
    // 将查询失败作为套接字错误返回，停止交付此连接。
    return makeError(RPCCode::kSocketError, fmt::format("::getpeername({}) failed: errno {}", sock.toFd(), errno));
  }
  // 保留 IPv4 的网络字节序，与 peerIP 使用的 fromLong 相匹配。
  peerAddr_.ip = addr.sin_addr.s_addr;
  // 把网络字节序端口转换为 Address 使用的主机序数值。
  peerAddr_.port = ntohs(addr.sin_port);

  // 地址已缓存，后续诊断无需再次查询内核。
  return Void{};
}

// 同步路径用一次 poll 等待单个描述符，整体截止时间由外层循环掌握。
Result<Socket::Events> TcpSocket::pollWithTimeout(short events, Duration timeout) {
  // 本轮只等待当前连接，不复用异步 Transport 的事件循环。
  struct pollfd fds[1];
  // 监听本对象持有的描述符。
  fds[0].fd = fd_;
  // 建连和发送等待可写，接收等待可读，具体掩码由调用方给出。
  fds[0].events = events;
  // 清空返回位，后续只解释本轮内核报告的事件。
  fds[0].revents = 0;
  // 将剩余等待时长换成毫秒，阻塞当前调用线程。
  int ret = ::poll(fds, 1, timeout.asMs().count());
  // 除暂时不可用和信号中断外，负返回值都终止本次等待。
  if (UNLIKELY(ret < 0 && (errno != EAGAIN && errno != EINTR))) {
    auto msg = fmt::format("Poll connection failed, errno {}", errno);
    XLOG(ERR, msg);
    // 同步收发期间的此类轮询失败也使用建连失败码。
    return makeError(RPCCode::kConnectFailed, std::move(msg));
  }
  // 超时返回零，前面放行的两类负返回值也走空事件路径。
  if (ret <= 0) {
    // 连接池会再检查期限，收发循环则先重试一次非阻塞操作。
    return Events{};
  }
  // 即使同时就绪，错误或挂断也优先终止同步等待。
  if (UNLIKELY(fds[0].revents & (POLLERR | POLLHUP))) {
    auto msg = fmt::format("Poll connection failed, events {:X}", fds[0].revents);
    XLOG(ERR, msg);
    // 把实际事件掩码随失败带回，阻止调用方继续使用本次连接。
    return makeError(RPCCode::kConnectFailed, std::move(msg));
  }
  // 分别映射可读和可写位，其他未处理的位不会出现在结果中。
  return ((fds[0].revents & POLLIN) ? kEventReadableFlag : 0) | ((fds[0].revents & POLLOUT) ? kEventWritableFlag : 0);
}

// 同步发送序列化后的整段请求，仅在仍有未发送字节时检查等待期限。
Result<Void> TcpSocket::sendSync(uint8_t *buff, uint32_t size, RelativeTime startTime, Duration timeout) {
  // 用累计字节数记录原缓冲区内的下一发送位置。
  uint32_t written = 0;
  // 从 ClientContext 给出的请求起点计算截止时刻，建连耗时也占用预算。
  auto deadlineTime = startTime + timeout;
  // 逐轮发送剩余字节，长度为零时直接成功。
  while (written < size) {
    // 每轮重建单段向量，避免沿用 send 在短写时改动过的描述符。
    struct iovec iov;
    // 从原始缓冲区跳过累计已发送的前缀。
    iov.iov_base = buff + written;
    // 限制本轮长度到原请求末尾。
    iov.iov_len = size - written;
    // 先尝试非阻塞发送，能一次写完就无需调用 poll。
    auto result = this->send(&iov, 1);
    // 写失败直接退出，callSync 不会将这条连接归还同步池。
    RETURN_AND_LOG_ON_ERROR(result);
    // 用本轮实际接受的字节数更新偏移，零进度也会进入等待判断。
    written += result.value();
    // 已发完整段时无需再检查时间或等待可写。
    if (LIKELY(written >= size)) {
      // 退出发送循环，调用方随后可以开始读取响应头。
      break;
    }

    // 未发完时重新取时，把刚才发送所耗的时间计入预算。
    auto now = RelativeTime::now();
    // 仍需发送且预算耗尽时才判定发送超时。
    if (now >= deadlineTime) {
      auto msg = fmt::format("RPC send timeout {}", (now - startTime).asMs());
      XLOG(ERR, msg);
      // 返回请求超时，已经交给内核的前缀无法在这里撤回。
      return makeError(RPCCode::kTimeout, std::move(msg));
    }
    // 最多等待剩余时长，轮询错误直接返回，空事件也回到循环重新试写。
    RETURN_AND_LOG_ON_ERROR(pollWithTimeout(POLLOUT | POLLERR | POLLHUP, deadlineTime - now));
  }
  // 全部请求字节已提交给内核，RPC 结果仍需从响应中取得。
  return Void{};
}

// 同步读满调用方指定的响应区域，避免把分次到达的数据当成完整响应。
Result<Void> TcpSocket::recvSync(folly::MutableByteRange buf, RelativeTime startTime, Duration timeout) {
  // 响应头和正文都沿用发送时的请求起点，读取正文不会重新获得完整时限。
  auto deadlineTime = startTime + timeout;
  // 只读取尚未填满的范围，空正文无需等待网络事件。
  while (!buf.empty()) {
    // 先取走当前可读的字节，传给 recv 的范围是局部副本。
    auto result = this->recv(buf);
    // 断连或读取失败时立即返回，调用方不会解析这段不完整的数据。
    RETURN_AND_LOG_ON_ERROR(result);
    // 按实际读取量推进外层视图，下一轮从未填充的位置继续。
    buf.advance(result.value());
    // 读满指定区域就具备交给上层解析的条件。
    if (LIKELY(buf.empty())) {
      // 直接结束，避免等待属于下一段数据的可读事件。
      break;
    }

    // 仍缺字节时重新计算已耗时间，短读不会延长截止时刻。
    auto now = RelativeTime::now();
    // 到达截止时刻仍未读满才报告接收超时。
    if (now >= deadlineTime) {
      auto msg = fmt::format("RPC recv timeout {}", (now - startTime).asMs());
      XLOG(ERR, msg);
      // 请求超时后由 callSync 释放连接，避免迟到的响应被下一请求读取。
      return makeError(RPCCode::kTimeout, std::move(msg));
    }
    // 仅用剩余预算等待可读，错误直接返回，空事件后仍先试读再判断期限。
    RETURN_AND_LOG_ON_ERROR(pollWithTimeout(POLLIN | POLLERR | POLLHUP, deadlineTime - now));
  }
  // 本次指定区域已完整，可据响应头确定正文长度或对正文反序列化。
  return Void{};
}

}  // namespace hf3fs::net
