#include "fuse/IoRingDoorbell.h"

#include <cerrno>
#include <fmt/format.h>
#include <folly/logging/xlog.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include "common/utils/StatusCode.h"

namespace hf3fs::fuse {
namespace {
// epoll data of the wake eventfd; doorbells use ids from 1
// 零号事件留给停止回调，不能把 eventfd 的计数算作扫描轮次。
constexpr uint64_t kWakeId = 0;
}  // namespace

// 监听线程和各管道句柄共享这组描述符与双向索引。
struct IoRingDoorbells::State {
  // 持有同时监听管道读端与停止事件的事件集合。
  folly::File epoll;
  // 专用计数描述符允许停止回调在没有客户端活动时唤醒等待者。
  folly::File wakeFd;

  // 一个登记项把内核返回的编号关联到可读描述符和管道身份。
  struct Entry {
    // 仅读取句柄持有的描述符，负值表示尚未指向有效读端。
    int fd = -1;  // owned by the Doorbell
    // 销毁时用原设备号和节点号查找反向索引。
    std::pair<dev_t, ino_t> pipe;
    // 索引仅持弱引用，避免与句柄持有的状态构成环。
    std::weak_ptr<Doorbell> handle;
  };
  // 串行更新两张表，并覆盖从查找描述符到读完管道的整个借用期。
  mutable std::mutex mutex;
  // 管道编号从 1 起递增，旧句柄失效后再挂接同一管道也分配新编号。
  uint64_t nextId = kWakeId + 1;
  // 监听线程按事件编号查表，忽略已经移除的旧事件。
  std::unordered_map<uint64_t, Entry> entries;
  // 注册路径按管道身份查编号，不依赖各进程的描述符数值。
  std::map<std::pair<dev_t, ino_t>, uint64_t> byPipe;
};

// 一个句柄拥有一个管道读端，同管道的环共享它的生命周期。
class IoRingDoorbells::Doorbell {
 public:
  // 保存登记编号并接管读端，析构时仍能通过强引用访问索引。
  Doorbell(std::shared_ptr<State> state, uint64_t id, folly::File pipe)
      : state_(std::move(state)),
        id_(id),
        pipe_(std::move(pipe)) {}
  // the entry goes first, under the lock wait() reads it with, so wait() never
  // reads a closed (or reused) fd; closing the only fd of the open file then
  // also drops it from the epoll set
  // 最后一个引用释放时先撤销索引，再由成员析构关闭读端。
  ~Doorbell() {
    // 等待读取者结束借用，防止关闭后描述符被复用却仍被旧事件读取。
    std::lock_guard lock(state_->mutex);
    // 只按自身编号找登记项，同一管道可能已经重新挂接。
    auto it = state_->entries.find(id_);
    // 已经不在表中的条目无需再次移除。
    if (it != state_->entries.end()) {
      // 反查该管道当前对应的编号。
      auto pit = state_->byPipe.find(it->second.pipe);
      // 旧句柄析构可能晚于新注册，只有仍指向自己才能删反向映射。
      if (pit != state_->byPipe.end() && pit->second == id_) {
        // 允许后续注册为这个管道建立新映射。
        state_->byPipe.erase(pit);
      }
      // 移除正向条目后，已返回的旧事件也无法再借用读端。
      state_->entries.erase(it);
    }
  }

 private:
  // 使索引和事件集合至少活到本句柄撤销登记。
  std::shared_ptr<State> state_;
  // 记录本次登记身份，区分同一管道先后创建的句柄。
  uint64_t id_;
  // 独占非阻塞读端，析构函数体退出后才关闭。
  folly::File pipe_;
};

// 先在局部构造完整监听状态，任一步失败都不发布半成品。
Result<Void> IoRingDoorbells::init() {
  // 局部状态负责在失败返回时释放已经接管的资源。
  auto state = std::make_shared<State>();
  // 创建不跨程序执行继承的事件集合。
  int ep = epoll_create1(EPOLL_CLOEXEC);
  // 创建失败时尚无可用集合，向挂载初始化路径返回系统错误。
  if (ep < 0) {
    return makeError(StatusCode::kOSError, fmt::format("epoll_create1 failed: {}", strerror(errno)));
  }
  // 将新描述符交给文件对象，后续失败也能自动关闭。
  state->epoll = folly::File(ep, true);
  // 用初值为零的非阻塞计数器接收独立于请求的唤醒信号。
  int wfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  // 唤醒通道创建失败时放弃本次初始化。
  if (wfd < 0) {
    return makeError(StatusCode::kOSError, fmt::format("eventfd failed: {}", strerror(errno)));
  }
  // 接管计数器描述符供停止回调写入。
  state->wakeFd = folly::File(wfd, true);
  // 清零事件结构后再指定监听条件和标识。
  struct epoll_event ev {};
  // 计数器有未消费的写入时触发可读事件。
  ev.events = EPOLLIN;
  // 用保留编号让等待路径识别内部唤醒。
  ev.data.u64 = kWakeId;
  // 注册失败会使停止请求无法打断等待，因此初始化也失败。
  if (epoll_ctl(ep, EPOLL_CTL_ADD, wfd, &ev) < 0) {
    return makeError(StatusCode::kOSError, fmt::format("epoll_ctl failed: {}", strerror(errno)));
  }
  // 唤醒通道可用后才把状态交给注册和等待路径。
  state_ = std::move(state);
  // 调用方可在此后启动监听线程。
  return Void{};
}

// 注册已由虚拟目录打开的管道读端，优先复用仍存活的同管道句柄。
Result<std::shared_ptr<IoRingDoorbells::Doorbell>> IoRingDoorbells::attach(folly::File pipe,
                                                                           dev_t dev,
                                                                           ino_t ino,
                                                                           bool &shared) {
  // 查重、加入监听集合和发布两张索引必须连续完成，避免同时注册两份读端。
  std::lock_guard lock(state_->mutex);
  // 不同描述符可指向同一管道，用设备号和节点号合并登记。
  auto key = std::make_pair(dev, ino);
  // 反向表命中时仍需确认对应句柄没有开始析构。
  if (auto pit = state_->byPipe.find(key); pit != state_->byPipe.end()) {
    // 提升弱引用成功才可把旧读端的生命周期延长到新环。
    if (auto handle = state_->entries.at(pit->second).handle.lock()) {
      // 通知注册方本环复用了已有监听。
      shared = true;
      // 返回原句柄，传入的多余读端由局部文件对象关闭。
      return handle;
    }
    // the last ring of this pipe is being destroyed: attach a fresh entry
  }

  // 即使旧句柄尚未清表也分配新编号，避免旧事件指向新条目。
  auto id = state_->nextId++;
  // 为这次独立登记构造事件描述。
  struct epoll_event ev {};
  // 按水平触发监听，等待路径一次读到暂时无数据为止。
  ev.events = EPOLLIN;
  // 内核事件携带登记编号，读取时再查当前有效的描述符。
  ev.data.u64 = id;
  // 取出读端数值供内核登记，所有权暂留在参数中。
  int fd = pipe.fd();
  // 加入监听失败时两张表都未更新，IovsNode 随后尝试撤销已注册的共享区。
  if (epoll_ctl(state_->epoll.fd(), EPOLL_CTL_ADD, fd, &ev) < 0) {
    // 报告此通知方式不可用，传入读端随返回关闭。
    return makeError(StatusCode::kNotSupported, fmt::format("cannot watch ior doorbell: {}", strerror(errno)));
  }
  // 监听成功后把读端转交给各环共享的句柄。
  auto handle = std::make_shared<Doorbell>(state_, id, std::move(pipe));
  // 发布编号到读端的映射，等待者取得锁后即可查询。
  state_->entries[id] = State::Entry{fd, key, handle};
  // 让后续注册命中新编号，覆盖正在析构的旧句柄记录。
  state_->byPipe[key] = id;
  // 标明这次创建了独立监听。
  shared = false;
  // 注册方将强引用转交给环，索引本身不延长句柄寿命。
  return handle;
}

// 等待本轮事件并按读出的管道字节数统计客户端通知。
size_t IoRingDoorbells::wait(int timeoutMs) {
  // 单次最多从内核取回六十四个就绪事件。
  struct epoll_event evs[64];
  // 等待期间不占索引锁，注册与析构仍可进行。
  int n = epoll_wait(state_->epoll.fd(), evs, std::size(evs), timeoutMs);
  // 超时、中断及其他等待错误都按本轮无通知返回。
  if (n <= 0) {
    return 0;  // timeout or EINTR
  }

  // 累计所有就绪管道的通知字节，单个事件可对应多次提交或回收。
  size_t rings = 0;
  // 分段读取积压的通知，只关心长度。
  char buf[512];
  // 逐个区分内部唤醒、失效登记和仍可读取的管道。
  for (int i = 0; i < n; ++i) {
    // 保留编号对应停止回调写入的计数器。
    if (evs[i].data.u64 == kWakeId) {
      // 按计数器接口一次读出八字节值。
      uint64_t v;
      // 消费累计唤醒信号，读取结果不参与扫描计数。
      [[maybe_unused]] auto r = ::read(state_->wakeFd.fd(), &v, sizeof(v));
      // 同批其余管道事件仍可继续处理。
      continue;
    }
    // 从查表到读完都持锁，使析构无法在读操作之间关闭这个描述符。
    std::lock_guard lock(state_->mutex);
    // 用登记编号校验等待期间管道是否仍在表中。
    auto it = state_->entries.find(evs[i].data.u64);
    // 等待返回后若最后一个环已释放，直接跳过过期事件。
    if (it == state_->entries.end()) {
      continue;  // detached after epoll_wait() returned
    }
    // 只在当前临界区内借用读端。
    auto fd = it->second.fd;
    // 先记下挂断或错误，仍要收取管道中残留的字节。
    bool hangup = evs[i].events & (EPOLLHUP | EPOLLERR);
    // 循环排空非阻塞管道，直到暂时无数据、到达末尾或读取失败。
    while (true) {
      // 一次读取多条单字节通知，减少积压时的系统调用。
      auto r = ::read(fd, buf, sizeof(buf));
      // 正数表示实际读出的通知数量。
      if (r > 0) {
        // 每字节只提示一次扫描，watchDoorbells 每次醒来最多调用 1024 次 scanIoRings。
        rings += r;
        // 短读也继续尝试，避免遗漏随后到达的数据。
        continue;
      }
      // 信号打断没有消费字节，继续读同一个管道。
      if (r < 0 && errno == EINTR) {
        continue;
      }
      // EOF: every write end is closed, the client is gone. its rings are swept
      // when its iovs dir handle is released; stop watching so the hangup does
      // not keep the level-triggered epoll ready until then
      // 零字节表示写端全部关闭，暂时无数据的负返回值不会单独触发摘除。
      hangup |= r == 0;
      // 其他错误也结束本管道本轮读取。
      break;
    }
    // 仅收到 EPOLLHUP、EPOLLERR 或读到文件末尾时才尝试撤销监听。
    if (hangup) {
      // 不检查撤销结果，登记项和读端仍保留到最后一个句柄引用释放。
      epoll_ctl(state_->epoll.fd(), EPOLL_CTL_DEL, fd, nullptr);
    }
  }
  // 返回通知总量，专用唤醒和已失效事件不贡献扫描次数。
  return rings;
}

// 通过独立计数器唤醒当前或下一次等待。
void IoRingDoorbells::wake() {
  // 每次写入一个计数即可让描述符变为可读。
  uint64_t one = 1;
  // 非阻塞写入不等待监听线程确认，调用方也不检查返回值。
  [[maybe_unused]] auto r = ::write(state_->wakeFd.fd(), &one, sizeof(one));
}

// 统计仍有登记记录的管道，包括挂断后尚未析构的句柄。
size_t IoRingDoorbells::attached() const {
  // 与注册和析构共用索引锁，读取同一时刻的表大小。
  std::lock_guard lock(state_->mutex);
  // 以登记编号计数，多个环共用一个句柄时只计一次。
  return state_->entries.size();
}
}  // namespace hf3fs::fuse
