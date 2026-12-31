#include "IBSocket.h"

#include <algorithm>
#include <array>
#include <asm-generic/errno.h>
#include <atomic>
#include <bits/types/struct_timespec.h>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <fmt/core.h>
#include <folly/IPAddressV4.h>
#include <folly/Likely.h>
#include <folly/Memory.h>
#include <folly/Random.h>
#include <folly/Range.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/IOExecutor.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/experimental/coro/Task.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/fibers/BatchSemaphore.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/coro/Transport.h>
#include <folly/logging/LogLevel.h>
#include <folly/logging/xlog.h>
#include <folly/net/NetworkSocket.h>
#include <folly/portability/Asm.h>
#include <folly/small_vector.h>
#include <infiniband/verbs.h>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <span>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/net/EventLoop.h"
#include "common/net/Network.h"
#include "common/net/Processor.h"
#include "common/net/Socket.h"
#include "common/net/WriteItem.h"
#include "common/net/ib/IBConnect.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"

// IBDBG use to print logs on data path, disable it by default.
#ifndef ENABLE_IBDBG
#define ENABLE_IBDBG 0
#endif

#if ENABLE_IBDBG
#define IBDBG(...) XLOGF(DBG, __VA_ARGS__)
#define IBDBG_IF(...) XLOGF_IF(DBG, __VA_ARGS__)
#else
#define IBDBG(...) (void)0
#define IBDBG_IF(...) (void)0
#endif

FMT_BEGIN_NAMESPACE

// 为完成日志解码本地工作请求标识和可选的对端控制信息。
template <>
struct formatter<ibv_wc> : formatter<std::string_view> {
  // 根据完成状态选择可解释的字段，错误项单独输出设备错误码。
  template <typename FormatContext>
  auto format(const ibv_wc &wc, FormatContext &ctx) const {
    // 先取回提交时编码的类型和负载。
    hf3fs::net::IBSocket::WRId wr(wc.wr_id);
    // 成功完成才按操作码解释字节数和立即数。
    if (wc.status == IBV_WC_SUCCESS) {
      // 仅带立即数标志的接收完成携带对端控制信息。
      if ((wc.opcode == IBV_WC_RECV || wc.opcode == IBV_WC_RECV_RDMA_WITH_IMM) && wc.wc_flags & IBV_WC_WITH_IMM) {
        // 将网络序控制字段还原为 ACK 数量或关闭标记。
        hf3fs::net::IBSocket::ImmData imm(wc.imm_data);
        return fmt::format_to(ctx.out(),
                              "{{WR: {}, opcode {}, immdata: {}, bytes: {}, status: SUCCESS}}",
                              wr.describe(),
                              magic_enum::enum_name(wc.opcode),
                              imm.describe(),
                              wc.byte_len);
      } else {
        // 普通成功项只展示操作和长度，避免解读无效立即数。
        return fmt::format_to(ctx.out(),
                              "{{WR: {}, opcode {}, bytes: {}, status: SUCCESS}}",
                              wr.describe(),
                              magic_enum::enum_name(wc.opcode),
                              wc.byte_len);
      }
    } else {
      // 失败项保留通用状态和厂商错误以定位硬件原因。
      return fmt::format_to(ctx.out(),
                            "{{WR: {}, error: {}, vendor_error: {}}}",
                            wr.describe(),
                            ibv_wc_status_str(wc.status),
                            wc.vendor_err);
    }
  }
};

FMT_END_NAMESPACE

namespace hf3fs::net {

namespace {
// 记录当前存活的套接字对象数，析构时抵消。
monitor::CountRecorder connections("common.ib.connections", {}, false);  // total connections
// 每次构造都累计一次，尚未完成握手也计入。
monitor::CountRecorder newConnections("common.ib.new_connections");
// 在主动端仍等待首包完成时统计失败完成项。
monitor::CountRecorder connectSendFailed("common.ib.connect_send_failed");  // failed to send first msg
// 被动端超过首包等待期限时记录。
monitor::CountRecorder acceptTimeout("common.ib.accept_timeout");           // wait client first msg timeout
// 跟踪管理器中尚未析构的排空对象数。
monitor::CountRecorder draining("common.ib.draining", {}, false);           // draining connections

// 汇总数据发送、确认和关闭请求的失败完成。
monitor::CountRecorder sendFailed("common.ib.send_failed");
// 记录单边操作失败，首次冲刷错误也会计入。
monitor::CountRecorder rdmaFailed("common.ib.rdma_failed");
// 空写探测失败单独计数，便于区别于业务传输。
monitor::CountRecorder checkFailed("common.ib.check_failed");

// 按实际分配和释放的收发区字节数增减。
monitor::CountRecorder memused("common.ib.memused", {}, false);
// 累加每轮 pollWith 的经过时间，单位为微秒。
monitor::CountRecorder pollTime{"common.ib.poll_cpu_time"};
// 按提交前的 SEND 长度累计，不表示远端已收到。
monitor::CountRecorder sendBytes("common.ib.send_bytes");
// 普通接收完成入队时累计，早于上层复制。
monitor::CountRecorder recvBytes("common.ib.recv_bytes");
// 按轮询返回的负值区分读取完成队列的失败。
monitor::CountRecorder pollCqFailed("common.ib.poll_cq_failed");
// 统计定时轮询在无通道事件时重订阅前取到的完成项。
monitor::CountRecorder cqFallbackCompletions("common.ib.cq_fallback_completions");
// 记录连续无通知导致连接被淘汰的次数。
monitor::CountRecorder cqNotificationStalls("common.ib.cq_notification_stalled");
// 从首次短写到再次有槽可用时统计发送等待时长。
monitor::LatencyRecorder waitSendBufLatency("common.ib.wait_send_buf");
// RDMA performance counter
// 成功读批次按实际散布段长度累计字节数。
monitor::CountRecorder rdmaReadBytes("common.ib.rdma_read_bytes");
// 成功写批次单独累计推送到对端的字节数。
monitor::CountRecorder rdmaWriteBytes("common.ib.rdma_write_bytes");
// 记录批次开始到第一次提交之间的耗时。
monitor::LatencyRecorder rdmaWaitLatency("common.ib.rdma_wait_latency");
// 读批次按最早提交到最晚完成的跨度采样。
monitor::LatencyRecorder rdmaReadLatency("common.ib.rdma_read_latency");
// 写批次使用相同时间边界，按方向分开统计。
monitor::LatencyRecorder rdmaWriteLatency("common.ib.rdma_write_latency");

}  // namespace

// 将热更新配置转换为本次握手传递的固定 QP 和缓冲参数。
IBConnectConfig IBSocket::Config::toIBConnectConfig(bool roce) const {
  // 按链路类型从 IBManager 选择默认分区键索引。
  auto default_pkey_index = roce ? IBManager::instance().config().default_roce_pkey_index()
                                 : IBManager::instance().config().default_pkey_index();
  // 把双方需一致的发送、接收及限流参数放入协商结构。
  return IBConnectConfig{
      // 地址句柄沿用配置的服务级别。
      .sl = sl(),
      // 未单独配置流量类别时沿用全局默认值。
      .traffic_class = traffic_class().value_or(IBManager::instance().config().default_traffic_class()),
      // 此处将索引设为零，实际 RoCE 地址由端口选择。
      .gid_index = 0,  // gid_index().value_or(IBManager::instance().config().default_gid_index()),
      // 两类链路都优先使用 pkey_index，未设置才使用前面选出的默认值。
      .pkey_index = pkey_index().value_or(default_pkey_index),
      // 保留零值，主动建连时再生成随机初始包序号。
      .start_psn = start_psn(),
      // 将接收端未就绪的最小等待编码交给 RTR 设置。
      .min_rnr_timer = min_rnr_timer(),
      // 硬件确认超时随 RTS 参数传递。
      .timeout = timeout(),
      // 普通重试和接收端未就绪重试分别配置。
      .retry_cnt = retry_cnt(),
      .rnr_retry = rnr_retry(),
      // 限制每条单边请求可聚合的本地段数。
      .max_sge = max_sge(),
      // 为单边操作划定发送队列总额度。
      .max_rdma_wr = max_rdma_wr(),
      // 约束一次提交的链长，供批次切分使用。
      .max_rdma_wr_per_post = max_rdma_wr_per_post(),
      // 让两端按协商深度设置读和原子操作上限。
      .max_rd_atomic = max_rd_atomic(),
      // 同步槽宽，确保接收区能容纳对端满槽发送。
      .buf_size = buf_size(),
      // 按数据槽数计算发送环和对端接收队列容量。
      .send_buf_cnt = send_buf_cnt(),
      // 接收方每读尽并补投这么多个槽，就把该数量编码进 ACK 立即数。
      .buf_ack_batch = buf_ack_batch(),
      // 本地发送完成可合并多次 SEND 的计数。
      .buf_signal_batch = buf_signal_batch(),
      // 通道事件单独批量确认，与对端数据 ACK 无关。
      .event_ack_batch = event_ack_batch(),
      // 保留发起方是否要求按对端记录传输时延。
      .record_latency_per_peer = record_latency_per_peer(),
  };
}

/** IBSocket::Bufs */
// 为全部发送和接收槽分配连续内存并注册到选定设备。
Result<IBSocket::BufferMem> IBSocket::BufferMem::create(const IBDevice *dev,
                                                        size_t bufSize,
                                                        size_t bufCnt,
                                                        unsigned int flags) {
  // 取系统页大小作为整块分配的对齐边界。
  static size_t kPageSize = sysconf(_SC_PAGESIZE);
  // 用局部所有者承接各步资源，后续失败也能自动清理。
  IBSocket::BufferMem mem;
  // 记住注册设备，析构时由它注销 MR。
  mem.dev = dev;
  // 按每槽字节数和两区总槽数计算分配量。
  mem.total = bufSize * bufCnt;
  // 一次分配让收发视图可用固定步长定位每个槽。
  mem.ptr = ((uint8_t *)hf3fs::memory::memalign(kPageSize, mem.total));
  // 分配失败时还没有可向设备注册的地址。
  if (!mem.ptr) {
    auto msg = fmt::format("IBSocket failed to allocate buffer.");
    XLOG(CRITICAL, msg);
    // 向 initBufs 报告内存不足，跳过注册。
    return makeError(StatusCode::kNotEnoughMemory, std::move(msg));
  }
  // 分配成功即计入占用，注册失败时由局部对象析构抵消。
  memused.addSample(mem.total);
  // 按调用方传入的访问标志注册整块内存以获取本地键。
  mem.mr = dev->regMemory(mem.ptr, mem.total, flags);
  // 未取得注册句柄时不能组装有效散布段。
  if (!mem.mr) {
    auto msg = fmt::format("IBSocket failed to register buffer.");
    XLOG(ERR, msg);
    // 返回设备注册错误，已分配内存随局部对象释放。
    return makeError(RPCCode::kRDMAError, std::move(msg));
  }

  // 将注册和释放责任一起转移给调用方。
  return mem;
}

// 依次撤销设备注册并返还底层内存，兼容只完成分配的失败路径。
IBSocket::BufferMem::~BufferMem() {
  // 移走或注册失败的对象没有 MR 需要注销。
  if (mr) {
    // 有效注册句柄必须保留原设备。
    assert(dev);
    // 在释放地址前请求设备撤销访问映射。
    auto ret = dev->deregMemory(mr);
    // 清除本地句柄，注销失败在下方记录。
    mr = nullptr;
    XLOGF_IF(DFATAL, UNLIKELY(ret != 0), "IBSocket failed to dereg buffer {} ({} bytes)", (void *)ptr, total);
  }
  // 即使注册失败，只要分配成功就要释放内存。
  if (ptr) {
    // 将页对齐的整块内存还给原分配器。
    hf3fs::memory::deallocate(ptr);
    ptr = nullptr;
    // 扣回创建时登记的字节数。
    memused.addSample(-total);
  }
}

/** IBSocket::SendBuffers */
// 初始化发送环的槽视图，额度由 QP 进入 RTS 后另行发布。
void IBSocket::SendBuffers::init(uint8_t *ptr, ibv_mr *mr, size_t bufSize, size_t bufCnt) {
  // 绑定发送区首地址、共享 MR 和槽布局。
  IBSocket::Buffers::init(ptr, mr, bufSize, bufCnt);
  // 初始头部指向零号槽，整个槽都可供后续填充。
  front_ = std::make_pair(0, folly::MutableByteRange(getBuf(0), getBufSize()));
}

// 轮询端只增加可用边界，不修改写任务正在推进的槽视图。
void IBSocket::SendBuffers::push(size_t cnts) { tailIdx_.fetch_add(cnts, std::memory_order_relaxed); }

// 用累计消费量和发放量判断是否还有可写槽。
bool IBSocket::SendBuffers::empty() {
  // 消费的槽数不能超过初始发放和后续回收之和。
  assert(frontIdx_.load(std::memory_order_seq_cst) <= tailIdx_.load(std::memory_order_seq_cst));
  // 两个计数相等时即使持有头部视图也不能继续写入。
  return frontIdx_.load(std::memory_order_relaxed) == tailIdx_.load(std::memory_order_relaxed);
}

// 将剩余区间按引用交给 send，使短段复制能接着上次位置写。
std::pair<size_t, folly::MutableByteRange &> IBSocket::SendBuffers::front() { return {front_.first, front_.second}; }

// 消耗当前槽并准备下一个物理槽的完整可写区间。
void IBSocket::SendBuffers::pop() {
  // 剩余空间不能大于单槽容量。
  assert(front_.second.size() <= getBufSize());
  // 取得递增后的逻辑位置，与累计发放量比较时无需回绕。
  auto nextIdx = frontIdx_.fetch_add(1, std::memory_order_relaxed) + 1;
  // 只有映射回实际内存时才对环容量取模。
  auto nextBufIdx = nextIdx % getBufCnt();
  // 换槽会覆盖旧视图，调用方须提前保存旧槽号和发送长度。
  front_ = std::make_pair(nextBufIdx, folly::MutableByteRange(getBuf(nextBufIdx), getBufSize()));
}

/** IBSocket::RecvBuffers */
// 为已完成的接收槽建立有界队列。
void IBSocket::RecvBuffers::init(uint8_t *ptr, ibv_mr *mr, size_t bufSize, size_t bufCnt) {
  // 绑定发送区之后的内存区以及同一个 MR。
  IBSocket::Buffers::init(ptr, mr, bufSize, bufCnt);
  // 每个预投槽最多对应一条未消费的接收完成记录。
  queue_ = folly::MPMCQueue<std::pair<uint32_t, uint32_t>>(bufCnt);
}

// 轮询端发布槽号和有效长度，把实际复制留给读任务。
void IBSocket::RecvBuffers::push(uint32_t idx, uint32_t len) {
  // 这里统计收到的字节，后续分次读取不会重复计数。
  recvBytes.addSample(len);
  // 队列只传递位置和长度，注册内存仍由套接字持有。
  bool succ __attribute__((unused)) = queue_.write(std::make_pair(idx, len));
  // 槽读完前不会重新投递，因此队列容量应足够。
  assert(succ);
}

// 当前槽还有未读数据时沿用原视图，否则尝试取下一条完成记录。
bool IBSocket::RecvBuffers::empty() { return !front_.has_value() && !pop(); }

// 向 recv 返回可原地推进的未读区间。
std::pair<size_t, folly::ByteRange &> IBSocket::RecvBuffers::front() {
  // 调用方先通过 empty 确认已经取得接收记录。
  auto &f = front_.value();
  // 拷贝槽号并保留对区间的引用，供跨次读取。
  return {f.first, f.second};
}

// 从轮询端填入的软件队列取下一槽，读任务无需直接访问硬件 CQ。
bool IBSocket::RecvBuffers::pop() {
  // 暂存轮询端发布的槽号和本次实际字节数。
  std::pair<uint32_t, uint32_t> next;
  // 非阻塞读取成功才建立新的可读视图。
  if (queue_.read(next)) {
    // 按完成长度截取数据，避免把槽中未写部分交给上层。
    front_ = std::make_pair(next.first, folly::MutableByteRange(getBuf(next.first), next.second));
    // 零字节握手包也算一条待消费记录。
    return true;
  }
  // 没有后继记录时清掉旧视图，避免重复确认同一槽。
  front_ = std::nullopt;

  // 让 empty 告知读任务当前没有更多完成记录。
  return false;
}

/** IBSocket::RDMAReqBatch */
// 单段追加先检查对端设备是否有对应的 rkey 及长度是否合规，实际访问结果由完成项报告。
Result<Void> IBSocket::RDMAReqBatch::add(const RDMARemoteBuf &remoteBuf, RDMABuf localBuf) {
  // 本条请求从调用方指定的远端区间起点开始。
  auto raddr = remoteBuf.addr();
  // 按协商的对端设备编号查远端键，本地设备编号用于稍后查 lkey。
  auto rkey = remoteBuf.getRkey(socket_->peerInfo_.dev);
  // 本地句柄无效、缺少远端键或长度超出授权范围都不能提交。
  if (UNLIKELY(!localBuf || !rkey.has_value() || localBuf.size() > remoteBuf.size() ||
               // 单个请求还必须满足本地端口的最大消息长度。
               localBuf.size() > socket_->port_.attr().max_msg_sz)) {
    auto msg = fmt::format("RDMAReqBatch::add invalid args, {} {} {} {} {}",
                           localBuf.valid(),
                           rkey.has_value(),
                           localBuf.size(),
                           remoteBuf.size(),
                           socket_->port_.attr().max_msg_sz);
    XLOG(ERR, msg);
    // 失败发生在修改批次数组之前，本次追加没有留下请求。
    return makeError(StatusCode::kInvalidArg, std::move(msg));
  }
  // 持有本地注册内存的引用，直至批次清空或销毁。
  localBufs_.emplace_back(std::move(localBuf));
  // 末尾新加入的一个本地段对应一条远端请求。
  reqs_.emplace_back(raddr, rkey.value(), localBufs_.size() - 1, 1);
  // 从移入后的句柄取长度，累计批次载荷。
  totalBytes_ += localBufs_.back().size();
  // 这里只完成组批，调用方仍需等待 post。
  return Void{};
}

// 将多个本地段分组映射到连续远端区间，远端游标只在副本上推进。
Result<Void> IBSocket::RDMAReqBatch::add(RDMARemoteBuf remoteBuf, std::span<RDMABuf> localBufs) {
  // 各组访问同一远端注册区，可共用所选设备的访问键。
  auto rkey = remoteBuf.getRkey(socket_->peerInfo_.dev);
  // 找不到匹配设备的键时整次追加都无法进行。
  if (UNLIKELY(!rkey.has_value())) {
    // 在保存任何本地句柄前返回，调用方可直接放弃本次组批。
    return makeError(StatusCode::kInvalidArg, "cannot get rkey");
  }
  // 每轮从剩余视图取一组，直到所有本地段都有对应请求。
  while (!localBufs.empty()) {
    // 一条 WR 的段数不能超过协商的散布表上限。
    auto cnt = std::min((size_t)socket_->connectConfig_.max_sge, localBufs.size());
    // 保存本组的连续视图，以便校验和复制句柄。
    auto lbufs = localBufs.first(cnt);
    // 下一轮从当前组末尾继续，不改变调用方的数组。
    localBufs = localBufs.subspan(cnt);
    // 每条 WR 独立计算总字节数，供远端边界检查。
    size_t total = 0;
    // 逐段验证本地内存并累计这一组的有效长度。
    for (auto &buf : lbufs) {
      // 空句柄无法提供后续网卡访问地址。
      if (UNLIKELY(!buf)) {
        auto msg = fmt::format("RDMAReqBatch::add found invalid localbuf");
        XLOG(ERR, msg);
        // 终止追加，之前成功写入批次的组仍然保留。
        return makeError(StatusCode::kInvalidArg, std::move(msg));
      }
      // 按字节推进远端地址，不能用段数代替。
      total += buf.size();
    }
    // 先记下起点，成功推进后游标将指向下一组。
    auto raddr = remoteBuf.addr();
    // 剩余远端空间不够时 advance 返回假且不推进。
    auto advance = remoteBuf.advance(total);
    // 除远端范围外还要检查整组是否超过单条消息上限。
    if (UNLIKELY(!advance || total > socket_->port_.attr().max_msg_sz)) {
      auto msg =
          fmt::format("RDMAReqBatch::add invalid args, {} {} {}", advance, total, socket_->port_.attr().max_msg_sz);
      XLOG(ERR, msg);
      // 不拆短单个段，超限时把参数错误交给组批者。
      return makeError(StatusCode::kInvalidArg, std::move(msg));
    }
    // 复制共享句柄以延续底层内存寿命，调用方原句柄仍可用。
    localBufs_.insert(localBufs_.end(), lbufs.begin(), lbufs.end());
    // 用追加后的数组长度反推出本组首段下标，扩容也不会使下标失效。
    reqs_.emplace_back(raddr, rkey.value(), localBufs_.size() - lbufs.size(), lbufs.size());
    // 只将已经建立请求的组计入载荷总数。
    totalBytes_ += total;
  }

  // 所有分组已追加，空段列表在键有效时也能直接成功。
  return Void{};
}

/** IBSocket */
// 创建普通套接字，主动端可在协商选路时再绑定端口。
IBSocket::IBSocket(const IBSocket::Config &config, IBPort port)
    // 只借用配置，调用方需保证配置覆盖连接生命周期。
    : config_(config),
      port_(port) {
  // 统计对象存活数和累计创建数，握手尚未开始。
  connections.addSample(1);
  newConnections.addSample(1);
}

// 接入服务在创建前已预留名额，此构造函数接管归还责任。
IBSocket::IBSocket(const IBSocket::Config &config, IBPort port, std::shared_ptr<std::atomic<int64_t>> connectionCount)
    : config_(config),
      port_(port),
      // 保留共享计数器，使接入服务返回后仍可在析构时扣减。
      connectionCount_(std::move(connectionCount)) {
  // 接入对象与主动端共用连接统计，预留名额不在这里重复增加。
  connections.addSample(1);
  newConnections.addSample(1);
}

// 先阻断外部扫描访问，再处理 QP 和尚未确认的通道事件。
IBSocket::~IBSocket() {
  // Clear the registered QP before releasing any verbs resources. A concurrent
  // port-down sweep either finishes force-erroring first or observes nullptr.
  // 只有创建并登记过 QP 的套接字才有端口登记。
  if (portRegistration_) {
    // 在登记对象锁内置空 QP，等待正在执行的端口掉线处理结束。
    portRegistration_->clear();
    // 仍可取得设备时从对应端口集合移除登记。
    if (port_.dev() != nullptr) {
      // 按原端口注销，已复制登记的扫描者也只会看到空指针。
      port_.dev()->unregisterSocket(portRegistration_, port_.portNum());
    }
    // 放弃套接字持有的登记引用。
    portRegistration_.reset();
  }

  // Unregister from the timed-post sweep first: after unregisterTimedPostSocket returns,
  // IBSocketManager's periodic sweep can no longer reference this socket.
  // 临时持有管理器，方便释放本地锁后再注销。
  std::shared_ptr<IBSocketManager> timedPostManager;
  {
    // 锁住本连接的提交链表，和周期扫描互斥。
    auto guard = timedPosts_.lock();
    // 移出曾接收登记的管理器，避免在本地锁内申请全局登记锁。
    timedPostManager = std::move(guard->manager);
    // 析构时仍有在途节点意味着调用方未等完借用套接字的协程。
    XLOGF_IF(DFATAL,
             !guard->posts.empty(),
             "IBSocket {} destroyed with {} in-flight timed RDMA posts",
             describe(),
             guard->posts.size());
  }
  // 没有登记过带期限操作的连接无需访问管理器集合。
  if (timedPostManager) {
    // 与持锁扫描裸指针的路径同步，返回后管理器不能再进入本对象。
    timedPostManager->unregisterTimedPostSocket(this);
  }

  // 无论握手是否成功都抵消构造时的存活计数。
  connections.addSample(-1);
  // 仅服务端接入对象持有预留连接名额。
  if (connectionCount_) {
    // 即使接入中途失败也在这里归还一次名额。
    connectionCount_->fetch_sub(1, std::memory_order_relaxed);
  }
  XLOGF(DBG, "IBSocket destructor {}", describe());
  // QP 创建前失败的对象直接跳过硬件切换。
  if (qp_) {
    // 析构前要求硬件冲刷仍在队列中的工作请求。
    ibv_qp_attr attr{.qp_state = IBV_QPS_ERR};
    // 只修改 QP 状态，失败由日志记录。
    int ret = ibv_modify_qp(qp_.get(), &attr, IBV_QP_STATE);
    XLOGF_IF(CRITICAL, ret != 0, "IBSocket {} failed to modify QP to ERR, ret {}", describe(), ret);
  }
  // 未达到批量确认门槛的事件也须在销毁 CQ 前结清。
  if (cq_ && unackedEvents_) {
    // 向 verbs 确认已从完成通道取走的剩余事件。
    ibv_ack_cq_events(cq_.get(), unackedEvents_);
    // 剩余事件全部计入本次确认。
    unackedEvents_ = 0;
  }
}

// Transport 的事件回调通过默认 verbs 操作进入统一轮询流程。
Result<IBSocket::Events> IBSocket::poll(uint32_t events) { return pollWith(CQOperations{}, events); }

// 一轮内兼顾通知重订阅、完成分派、异常恢复及发送额度回收。
Result<IBSocket::Events> IBSocket::pollWith(const CQOperations &ops, uint32_t epollEvents) {
  // 用作用域守卫覆盖正常返回和错误早退的耗时。
  auto guard = folly::makeGuard([startTime = std::chrono::steady_clock::now()] {
    auto elapsed = std::chrono::steady_clock::now() - startTime;
    // 统一换算成微秒后累计本轮耗时。
    pollTime.addSample(std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  });

  // Notification failures must not prevent consuming terminal completions. The
  // periodic poll also comes through here when the completion channel is broken.
  // 两次轮询将可读和可写信号合并到同一掩码。
  Events events = 0;
  // 保留进入本轮时的通道事件总数，稍后检测有无新通知。
  auto previousEvents = cqEvents_;
  // 累计实际完成项数，一条通道通知可对应多个完成。
  size_t completions = 0;
  // 先读尽边沿触发的完成通道，失败也继续轮询 CQ。
  if (UNLIKELY(cqGetEvent(ops.getEvent))) {
    // 标记连接异常，仍让后续完成唤醒在途协程。
    state_ = State::ERROR;
  }
  // 第一轮先消费订阅前积累的完成。
  if (UNLIKELY(cqPoll(events, ops.poll, completions))) {
    // 读取失败时保留错误状态，不跳过重订阅和复查。
    state_ = State::ERROR;
  }
  // 只把重订阅前的完成用于判断是否漏通知。
  auto beforeRearm = completions;
  // 重新请求下一次通知，缩小仅靠定时轮询推进的窗口。
  if (UNLIKELY(cqRequestNotify(ops.requestNotify))) {
    // 通知无法恢复时让 Transport 进入错误清理。
    state_ = State::ERROR;
  }
  // 再查一次，覆盖第一次读空到重新订阅之间到达的完成。
  if (UNLIKELY(cqPoll(events, ops.poll, completions))) {
    // 复查失败同样使本轮不能返回正常就绪位。
    state_ = State::ERROR;
  }

  // 通道事件总数变化才说明本轮实际读到了通知。
  auto receivedEvent = cqEvents_ != previousEvents;
  // 定时调用在没有通知时取到旧完成，单独统计兜底轮询的贡献。
  if (epollEvents == 0 && beforeRearm != 0 && !receivedEvent) {
    cqFallbackCompletions.addSample(beforeRearm, tag_);
  }
  // 只有已就绪连接检测通知停滞，其他状态传零重置观察。
  auto requiredPolls = state_.load() == State::READY ? config_.cq_notification_stall_polls() : 0;
  // 检测开启时，收到通知或定时补查为空会清零，非定时回调未读到通知时保留已有轮数。
  if (cqNotificationWatchdog_.observe(requiredPolls, receivedEvent, epollEvents == 0, beforeRearm != 0)) {
    // 供 IOWorker 识别本地通知故障，避免把责任记到远端网卡。
    cqNotificationStalled_ = true;
    cqNotificationStalls.addSample(1, tag_);
    XLOGF(ERR,
          "IBSocket {} CQ notification stalled: fd {}, qp {}, cq {}, {} productive polls without an event, retiring "
          "connection",
          describe(),
          fd(),
          qp_->qp_num,
          fmt::ptr(cq_.get()),
          requiredPolls);
    // 要求本轮尝试把停滞连接的 QP 切入错误态。
    cqRecoveryPending_ = true;
  }
  // 上一轮硬件切换失败时，即使软件已报错也继续重试。
  if (cqRecoveryPending_) {
    // Keep polling this CQ even after invalidation; only terminal WCs release RDMA contexts.
    // 仅在硬件操作失败时保留重试标记，不能直接释放在途上下文。
    cqRecoveryPending_ = forceQpError() != 0;
  }

  // check send buffer available
  // 本地完成后才能覆盖发送内存，对端补投并确认后才有接收容量，按两者较小值回收槽。
  auto sendAvailable = std::min(sendAcked_, sendSignaled_);
  // 任一方尚未提供额度时保留另一方的累计量。
  if (sendAvailable) {
    // 将配对成功的槽数发布给写任务。
    sendBufs_.push(sendAvailable);
    // 从远端归还量中扣除已使用部分。
    sendAcked_ -= sendAvailable;
    // 同步扣除本地完成量，多出的部分留待后续轮询。
    sendSignaled_ -= sendAvailable;
    // 通知 Transport 可恢复先前因短写挂起的写任务。
    events |= kEventWritableFlag;
  }

  // check QP error.
  // 完成已处理完毕，连接错误优先于本轮收集到的就绪信号。
  if (auto state = state_.load(std::memory_order_seq_cst); UNLIKELY(state == State::ERROR)) {
    // Transport::handleEvents 先轮询再检查失效位，已失效的连接仍能在这里处理单边完成。
    return makeError(RPCCode::kSocketError);
  }

  IBDBG("IBSocket {} poll return {}", describe(), events);
  // 返回合并的就绪位，零表示本轮无需启动普通读写。
  return events;
}

// 分批读取共享 CQ，逐项分派并让后续终结完成仍有机会被消费。
int IBSocket::cqPoll(Events &events, int (*poll)(ibv_cq *, int, ibv_wc *), size_t &completions) {
  // 每次最多取十六条，满批时才继续向设备读取。
  static constexpr int kPollCQBatch = 16;
  // 使用栈上数组承接本次返回的完成记录。
  std::array<ibv_wc, kPollCQBatch> wcArr;

  int ret = 0;
  // 正数表示取得完成项，零表示暂空，负数留到循环后报错。
  while ((ret = poll(cq_.get(), kPollCQBatch, &wcArr[0])) > 0) {
    // 把成功项和错误项都计入本轮实际取出的完成数。
    completions += ret;
    IBDBG("IBSocket {} get {} WCs", describe(), ret);
    // 保持 CQ 返回顺序，前面的失败要先于末项唤醒写入上下文。
    for (int i = 0; i < ret; i++) {
      const ibv_wc &wc = wcArr[i];
      // 硬件报告失败时跳过普通成功处理。
      if (UNLIKELY(wc.status != IBV_WC_SUCCESS)) {
        // 记录首个单边错误，末项出错也会发出结束信号。
        wcError(wc);
        // 标记整条连接不可用，继续消费同批其他项。
        state_ = State::ERROR;
      // 成功完成的后续处理也可能失败，例如控制槽重新投递失败。
      } else if (UNLIKELY(wcSuccess(wc, events) != 0)) {
        // 将分派失败传递到 pollWith 最终的状态检查。
        state_ = State::ERROR;
      }
    }

    // break out of the loop if the CQ is empty
    // 短批说明本次读取时已取尽可见完成，结束这轮读取。
    if (ret < kPollCQBatch) break;
  }
  // NOTE: We pre-allocate enough size for CQ, so CQ overrun shouldn't happen!
  // 负返回值表明读 CQ 本身失败，与单个 WR 失败分开处理。
  if (UNLIKELY(ret < 0)) {
    XLOGF(ERR, "IBSocket {} failed to poll CQ, ret {}", describe(), ret);
    pollCqFailed.addSample(1, {{monitor::TagKey::kTag, folly::to<std::string>(ret)}});
    // 向轮询主流程传递设备返回的负值。
    return ret;
  }
  // 读取成功时，各完成项的错误已通过连接状态体现。
  return 0;
}

// 在非阻塞通道上读尽通知，按事件数批量确认。
int IBSocket::cqGetEvent(int (*getEvent)(ibv_comp_channel *, ibv_cq **, void **)) {
  IBDBG("IBSocket {} get CQ event.", describe());
  // channel fd is registered with EPOLLET, drain all events until EAGAIN.
  // 即使循环因错误返回，也结算已读到的通知。
  auto guard = folly::makeGuard([this] {
    // 未满批的数量跨轮保留，最终在析构时补齐。
    if (unackedEvents_ >= connectConfig_.event_ack_batch) {
      // 这里确认的是本地通道事件，不给对端增加发送额度。
      ibv_ack_cq_events(cq_.get(), unackedEvents_);
      // 重新从零累计下一批事件。
      unackedEvents_ = 0;
    }
  });
  // 每轮取一条通知，直到通道暂空或发生不可恢复错误。
  while (true) {
    // 为 verbs 返回的关联 CQ 和用户上下文提供存放位置。
    ibv_cq *cq = nullptr;
    void *context = nullptr;
    // 消费一次通道通知，实际 WR 结果仍要通过轮询取得。
    int ret = getEvent(channel_.get(), &cq, &context);
    // 读取失败时区分中断、已读空和通道故障。
    if (ret < 0) {
      // 先保存系统错误码，避免后续调用覆盖。
      const int error = errno;
      // 被信号打断不能视为通道已空。
      if (error == EINTR) {
        // 重试同一通道，直至读尽本次边沿对应的通知。
        continue;
      }
      // 排除非阻塞读空后，其余错误都会使连接失效。
      if (UNLIKELY(error != EAGAIN && error != EWOULDBLOCK)) {
        // Polling must keep draining completions after a channel failure. Report the
        // first failure independently of socket state, without flooding later polls.
        // 仅第一次通道故障输出严重日志，后续仍返回失败。
        if (!std::exchange(cqEventErrorLogged_, true)) {
          XLOGF(CRITICAL, "IBSocket {} failed to get comp_channel event, errno {}", describe(), error);
        }
        // 通知通道出错，由上层继续尝试消费 CQ。
        return -1;
      }
      // 暂无事件是正常结束条件，等待下一次通知。
      return 0;
    }
    // 每取走一条就增加尚待向设备确认的数量。
    unackedEvents_++;
    // 单独维护不受批量清零影响的累计数，供停滞检测使用。
    ++cqEvents_;
  }
}

// 为共享 CQ 重新请求一次完成通知。
int IBSocket::cqRequestNotify(int (*requestNotify)(ibv_cq *, int)) {
  IBDBG("IBSocket {} request notify CQ.", describe());
  // 第二个参数为零，任意符合条件的完成都能触发通知。
  int ret = requestNotify(cq_.get(), 0);
  // 订阅失败意味着后续完成可能无法通过通道唤醒。
  if (UNLIKELY(ret)) {
    XLOGF(ERR, "IBSocket {} failed to request notify CQ, errno {}", describe(), ret);
    // 向轮询或排空路径报告通知失败。
    return -1;
  }
  // 成功订阅后调用方仍需检查已到达的完成。
  return 0;
}

// 处理失败完成，区分握手失败、单边操作终结和普通冲刷。
void IBSocket::wcError(const ibv_wc &wc) {
  // 失败项依靠本地标识定位请求，不能依赖成功时的操作码。
  WRId wr(wc.wr_id);
  // 主动端尚未就绪时单独记录首包阶段的异常。
  if (UNLIKELY(state_.load() == State::CONNECTING)) {
    XLOGF(ERR,
          "IBSocket {} failed to send first msg, WC {}, port {}, closed {}",
          describe(),
          wc,
          port_,
          closed_.load());
    connectSendFailed.addSample(1);
  }

  // QP 置错后可能连续收到冲刷错误，默认降低这类日志级别。
  bool skipLog = wc.status == IBV_WC_WR_FLUSH_ERR;
  // 单边链的任一失败都要先记入共享上下文。
  if (wr.type() == WRType::RDMA || wr.type() == WRType::RDMA_LAST) {
    // 首次错误决定等待协程最终看到的设备状态。
    if (wr.rdmaPostCtx()->setError(wc.status)) {
      // 即使首错是冲刷也保留完整诊断。
      skipLog = false;
    }
    // 中间项失败不能提前释放后续请求仍引用的内存。
    if (wr.type() == WRType::RDMA_LAST) {
      // 只有终结项才能唤醒提交者，此后不可再解引用上下文。
      wr.rdmaPostCtx()->finish();
    }
  }

  XLOGF_IF(DBG, skipLog, "IBSocket {} get failed WC {}", describe(), wc);
  // 普通冲刷不重复进入下面的失败分类统计。
  if (!skipLog) {
    // 根据提交类型区分发送、单边传输和探测失败。
    switch (wr.type()) {
      // 数据、确认与关闭共用发送失败计数。
      case WRType::SEND:
      case WRType::ACK:
      case WRType::CLOSE:
        sendFailed.addSample(1);
        break;
      // 链中失败和末项失败都归入单边传输。
      case WRType::RDMA:
      case WRType::RDMA_LAST:
        rdmaFailed.addSample(1);
        break;
      // 探测失败单独统计并按警告级别记录。
      case WRType::CHECK:
        checkFailed.addSample(1);
        break;
      // 接收失败不增加发送类计数，外层仍会置错连接。
      case WRType::RECV:
        break;
    }
    XLOGF_IF(ERR,
             wr.type() != WRType::CHECK,
             "IBSocket {} get failed WC {}, closed {}",
             describe(),
             wc,
             closed_.load());
    XLOGF_IF(WARN,
             wr.type() == WRType::CHECK,
             "IBSocket {} get failed WC {}, closed {}",
             describe(),
             wc,
             closed_.load());
  }
}

// 根据提交时写入的类型处理成功完成，必要时追加读写事件。
int IBSocket::wcSuccess(const ibv_wc &wc, Events &events) {
  // 失败完成由 wcError 负责，不能走额度归还路径。
  assert(wc.status == IBV_WC_SUCCESS);
  IBDBG("IBSocket {} get success WC {}", describe(), wc);

  // 解开本地标识，用它区分同一操作码承载的不同协议消息。
  WRId wr(wc.wr_id);
  switch (wr.type()) {
    // 普通 SEND 还可能是主动端的零长度首包。
    case WRType::SEND:
      return onSended(wc, events);
    // 接收处理会进一步区分数据、确认和关闭通知。
    case WRType::RECV:
      return onRecved(wc, events);
    // 本端发出的 ACK 已完成，可补发积欠的确认。
    case WRType::ACK:
      return onAckSended(wc, events);
    // 单边链仅对末项请求成功通知。
    case WRType::RDMA_LAST:
      return onRDMAFinished(wc, events);
    // 本端关闭消息发送完成，尝试发布关闭状态。
    case WRType::CLOSE: {
      // 先读取当前软件状态，避免覆盖并发置错。
      auto state = state_.load(std::memory_order_seq_cst);
      // 弱比较交换失败会刷新状态，观察到错误即停止。
      while (state != State::ERROR) {
        // 只有状态仍与刚读取的一致才切换成关闭。
        if (state_.compare_exchange_weak(state, State::CLOSE)) {
          XLOGF(INFO, "IBSocket {} closed.", describe());
          // 唤醒读任务，使其在已收数据耗尽后观察关闭。
          events |= kEventReadableFlag;
          break;
        }
      }
      // 已经出错时保留原状态，由外层统一报错。
      return 0;
    }
    // 空写探测完成后允许下一次存活检查。
    case WRType::CHECK:
      // 清掉在途标记，无需唤醒普通读写任务。
      checkMsgSended_ = false;
      return 0;
    // 非末项未要求成功通知，收到此类完成不符合组链约定。
    case WRType::RDMA:
      XLOGF(DFATAL, "IBSocket {} get unexpected wc op type {}", describe(), magic_enum::enum_name(wr.type()));
      // 将意外完成反馈给 cqPoll 以置错连接。
      return -1;
    // 未定义的本地标记无法安全解释负载。
    default:
      XLOGF(FATAL, "IBSocket {} get unexpected wc op type {}", describe(), magic_enum::enum_name(wr.type()));
  }
}

// 处理本地 SEND 完成，主动首包还承担发布连接就绪的职责。
int IBSocket::onSended(const ibv_wc &wc, Events &events) {
  // 从标识取出该次通知覆盖的发送槽数。
  WRId wr(wc.wr_id);
  // 获取首包可能仍在等待的连接状态。
  auto state = state_.load(std::memory_order_seq_cst);
  // 仅允许 CONNECTING 转为 READY，避免复活并发关闭或出错的连接。
  if (UNLIKELY(state == State::CONNECTING && state_.compare_exchange_strong(state, State::READY))) {
    // turn QP to READY when first msg sended
    XLOGF(INFO, "IBSocket {} turn to READY from CONNECTING.", describe());
    // Transport 复查 READY 后通知候选等待者，写任务还须有待发消息才能启动。
    events |= kEventWritableFlag;
  }
  // 首包强制通知可先完成握手，若未凑满 buf_signal_batch，其槽数留到首批凑齐时再计入。
  sendSignaled_ += wr.sendSignalCount();
  return 0;
}

// 处理接收完成，在被动端完成握手后区分控制信息和普通字节。
int IBSocket::onRecved(const ibv_wc &wc, Events &events) {
  // 保存接收请求标识，稍后据此找回预投槽。
  WRId wr(wc.wr_id);

  // 服务端在收到首条消息前只把 QP 配置为可接收。
  if (UNLIKELY(state_.load(std::memory_order_seq_cst) == State::ACCEPTED)) {
    // turn QP from ACCEPTED to RTS when receive first msg from peer.
    // 切换硬件为可发送并初始化各类额度，失败时不能发布 READY。
    if (qpReadyToSend() != 0) {
      // 让外层将握手失败记为连接错误。
      return -1;
    }
    // 限制本次状态转换的起点为等待首包。
    auto state = State::ACCEPTED;
    // 若并发路径已置错则保留错误，不能改回就绪。
    if (state_.compare_exchange_strong(state, State::READY)) {
      XLOGF(INFO, "IBSocket {} turn to READY from ACCEPTED.", describe());
      // 允许 Transport 开始发送此前积压的消息。
      events |= kEventWritableFlag;
    }
  }

  // 接收槽可能承载数据或立即数，两者复用预投的接收队列。
  auto recvBufIdx = wr.recvBufIndex();
  // 带立即数的消息按控制协议消费，不交给 RPC 解析。
  if (wc.wc_flags & IBV_WC_WITH_IMM) {
    // special WR with immediate date
    // 将网络字节序的字段解码成控制类型和计数。
    auto imm = ImmData(wc.imm_data);
    // 先应用确认或关闭语义，未知消息导致本轮分派失败。
    if (onImmData(imm, events) != 0) {
      // 控制信息无效时不再补投该槽，外层会置错连接。
      return -1;
    }
    // 控制消息不应同时携带普通载荷。
    assert(wc.byte_len == 0);  // shouldn't contains data if contains immdata
    // 控制槽已消费完，立即重新投递，无需等待数据 ACK 批次。
    return postRecv(recvBufIdx);
  }

  // 普通接收长度必须落在预投的单槽容量内。
  XLOGF_IF(FATAL, wc.byte_len > recvBufs_.getBufSize(), "{} > {}", wc.byte_len, recvBufs_.getBufSize());
  // 零字节首包同样入队，让 recv 消费并计入确认额度。
  recvBufs_.push(recvBufIdx, wc.byte_len);
  // 通知读任务取走新记录，数据槽要等读完后再投递。
  events |= kEventReadableFlag;

  return 0;
}

// 本端 ACK 完成时回补一个额度，若存在欠账就接续提交。
int IBSocket::onAckSended(const ibv_wc &, Events &) {
  // 递增前为负说明读任务已为待发确认预扣了额度。
  if (UNLIKELY(ackBufAvailable_.fetch_add(1, std::memory_order_relaxed) < 0)) {
    // there is some pending ACK msg, send it
    XLOGF(DBG, "IBSocket {} ACK buf available, send ack", describe());
    // 直接补发一批，无需再次扣减，失败由完成分派层置错。
    return postAck();
  }
  // 没有积欠时把释放的额度留给下一轮 recv。
  return 0;
}

// 单边末项成功时结束对应提交，之前记录的错误仍然保留。
int IBSocket::onRDMAFinished(const ibv_wc &wc, Events &) {
  // 从末项标识取回提交协程持有的上下文。
  WRId wr(wc.wr_id);
  // 先记录完成时间再通知等待方，不生成字节流读写事件。
  wr.rdmaPostCtx()->finish();
  return 0;
}

// 消费对端随零载荷消息发送的立即数。
int IBSocket::onImmData(ImmData imm, Events &events) {
  // 按高八位类型解释剩余字段。
  switch (imm.type()) {
    // 对端已重新挂好一批接收槽。
    case ImmData::Type::ACK:
      // 先累计远端归还量，再由 pollWith 与本地完成量配对。
      sendAcked_ += imm.data();
      return 0;
    // 收到对端关闭通知时唤醒读任务观察连接终止。
    case ImmData::Type::CLOSE: {
      // change state to CLOSE
      // 取得当前状态作为比较交换的预期值。
      auto state = state_.load(std::memory_order_seq_cst);
      // 失败时按更新后的状态重试，禁止覆盖 ERROR。
      while (state != State::ERROR) {
        // 在没有并发状态变化时发布 CLOSE。
        if (state_.compare_exchange_weak(state, State::CLOSE)) {
          XLOGF(INFO, "IBSocket {} closed.", describe());
          // 即使没有新字节也要让读任务检查关闭状态。
          events |= kEventReadableFlag;
          break;
        }
      }
      return 0;
    }
    // 未定义的控制类型不能当作数据或额度。
    default:
      assert(false);
      // 断言未启用时仍返回失败，交给外层置错。
      return -1;
  }
}

// 为普通发送、空读和单边提交提供一致的可用性检查。
Result<Void> IBSocket::checkState() {
  // 按本次原子快照决定是否允许继续。
  switch (state_.load(std::memory_order_seq_cst)) {
    // 只有握手完成的套接字可以开始数据操作。
    case State::READY:
      return Void{};
    // 正常关闭单独返回关闭码，方便调用方识别。
    case State::CLOSE:
      return makeError(RPCCode::kSocketClosed);
    // 初始化、握手未完成或故障均按当前套接字不可用处理。
    default:
      return makeError(RPCCode::kSocketError);
  }
}

// 依序接收 Transport 整理的多个字节段，最多消费一个连续前缀。
Result<size_t> IBSocket::send(struct iovec *iov, uint32_t cnt) {
  // 累计本次可从上层写队列移除的字节数。
  ssize_t total = 0;
  // 按原顺序处理 cnt 个向量，避免跨过未写完的段。
  for (size_t i = 0; i < cnt; i++) {
    // 将当前段包装成只读视图交给连续发送路径。
    auto result = send(folly::ByteRange((uint8_t *)iov[i].iov_base, iov[i].iov_len));
    // 任一段失败都不返回前缀长度，Transport 不推进本轮写链，清理时仅筛出尚有预算的请求重发。
    RETURN_ON_ERROR(result);

    // 累加实际复制量，不能假设整个向量都已写入。
    total += result.value();
    // 当前段有未消费后缀时后续段必须一同保留。
    if ((size_t)result.value() < iov[i].iov_len) {
      // Transport 保留未写后缀，连接仍有效时按有无新可写通知决定重试或挂起。
      break;
    }
  }

  // Transport 按这个长度推进写列表并判断是否需要挂起。
  return total;
}

// 将输入前缀复制到已注册的发送环，满槽立即提交。
Result<size_t> IBSocket::send(folly::ByteRange buf) {
  // 未就绪或已关闭时不能再向发送环写入。
  RETURN_ON_ERROR(checkState());

  // 上次发生短写且本轮已有额度时才结束等待计时。
  if (sendWaitBufBegin_ && !sendBufs_.empty()) {
    // record wait send buf latency
    // 取走起始计数并复位，避免同一轮等待重复上报。
    auto begin = sendWaitBufBegin_.exchange(0);
    // 用相同单调时钟求得跨调用等待间隔。
    auto dur = SteadyClock::now().time_since_epoch().count() - begin;
    waitSendBufLatency.addSample(std::chrono::nanoseconds(dur));
  }

  // 只累计已复制进套接字缓冲区的字节。
  size_t total = 0;
  // 保存原始长度，后续输入视图会不断缩短。
  size_t wanted = buf.size();
  // 只使用初始发放或已同时取得本地完成和对端确认的槽。
  while (!sendBufs_.empty()) {
    // 输入已经用尽时保留未满的尾槽，供下次追加或 flush。
    if (buf.empty()) {
      break;
    }

    // 同时取得物理槽号和当前尚可写入的尾部。
    auto [sendBufIdx, sendBuf] = sendBufs_.front();
    // 复制量受本段剩余字节和本槽剩余空间双重限制。
    size_t wsize = std::min(buf.size(), sendBuf.size());
    // 将上层字节复制到网卡可访问的注册区。
    memcpy(sendBuf.data(), buf.data(), wsize);

    // 推进持久的槽内位置，下次写入紧接本段。
    sendBuf.advance(wsize);
    // 只推进本次传入的视图副本。
    buf.advance(wsize);
    // 记录上层可以释放或跳过的输入前缀。
    total += wsize;

    // 槽已填满才在这里发出，未满的槽可以合并后续向量。
    if (sendBuf.empty()) {
      // 先消费该槽，提交时使用之前保存的下标。
      sendBufs_.pop();
      // 按完整槽宽提交数据 SEND，成功仍需等完成与确认。
      if (UNLIKELY(postSend(sendBufIdx, sendBufs_.getBufSize()))) {
        // 已推进的槽不回滚，向 Transport 报告发送失败。
        return makeError(RPCCode::kSendFailed, "IBSocket failed to post send.");
      }
    }
  }

  // 未复制完整个输入说明可用槽已经用尽。
  if (UNLIKELY(total < wanted)) {
    // no enough send buf, need wait send buf available
    // 只允许尚未计时的短写设置起点。
    auto zero = (uint64_t)0;
    // 取单调时钟计数，供后续重新获得槽时计算间隔。
    auto now = SteadyClock::now().time_since_epoch().count();
    // 连续短写不会覆盖首次开始等待的时间。
    sendWaitBufBegin_.compare_exchange_strong(zero, now);
  }

  // 返回实际接纳量，零也可能只是暂时无额度。
  return total;
}

// 写队列暂空时把未满的尾槽提交出去，防止短消息一直滞留。
Result<Void> IBSocket::flush() {
  // 必须有可用槽且该槽已有数据，空槽无需发送。
  if (!sendBufs_.empty() && sendBufs_.front().second.size() != sendBufs_.getBufSize()) {
    // 在切换视图前保存当前物理槽号和剩余区间。
    auto [sendBufIdx, sendBuf] = sendBufs_.front();
    // 槽容量减剩余空间即本次实际发送长度。
    auto size = sendBufs_.getBufSize() - sendBuf.size();
    // 消耗整个发送额度，即便本次只使用了部分容量。
    sendBufs_.pop();
    // 仅发送有效前缀，未写尾部不进入消息。
    if (UNLIKELY(postSend(sendBufIdx, size))) {
      // 此槽已从发送环取走，Transport::doWrite 未检查 flush 的返回值，不会据此重发尾槽。
      return makeError(RPCCode::kSendFailed, "IBSocket failed to post send.");
    }
  }
  // 无待发尾部或已经提交均正常返回，不等待本地完成。
  return Void{};
}

// 从已接收的数据槽顺序复制，完整消费后批量补投并向对端确认。
Result<size_t> IBSocket::recv(folly::MutableByteRange buf) {
  // 累计填入调用方可写区间的字节数。
  size_t total = 0;
  // 先使用未读完的槽，再从轮询线程发布的队列中取新槽。
  while (!recvBufs_.empty()) {
    // 目标已满时保留下一个未消费区间，等待下次读取。
    if (buf.empty()) {
      break;
    }

    // 保存槽下标，剩余区间按引用推进以支持部分读取。
    auto [recvedBufIdx, recvedBuf] = recvBufs_.front();
    // 最多复制当前槽的有效数据和调用方剩余空间中的较小值。
    size_t rsize = std::min(recvedBuf.size(), buf.size());
    // 将注册区内的数据复制给 Transport 的读缓冲区。
    memcpy(buf.data(), recvedBuf.data(), rsize);

    // 记录本槽尚未交给上层的后缀。
    recvedBuf.advance(rsize);
    // 下一段接在本次复制的字节之后。
    buf.advance(rsize);
    // 只累计实际字节，空握手包不会增加返回值。
    total += rsize;

    // 包括零长度首包在内，必须整槽耗尽才能再次交给网卡。
    if (recvedBuf.empty()) {
      // 切换到下一条记录，后续用已保存的旧槽号归还额度。
      recvBufs_.pop();
      // Consumed buffers are reposted together right before they are ACKed.  This keeps recv WRs sufficient:
      // the peer's data in flight plus the buffers received but not yet ACKed never exceed send_buf_cnt, as
      // the peer only reuses send credits after an ACK, so a consumed-but-unposted buffer always has a
      // matching credit the peer cannot use.  ACK and close messages keep their own WRs (qpAckBufs() + 1),
      // which onRecved reposts immediately; buf_ack_batch <= send_buf_cnt keeps the peer able to complete a batch.
      // 把刚读尽的槽加入待投数组，此时对端仍不能复用对应额度。
      recvPending_[recvNotAcked_++] = recvedBufIdx;
      // 本次待投和此前已投未确认的槽合计达到协商批量才发送 ACK。
      bool ackNow = recvNotAcked_ + ackPendingReposted_ == connectConfig_.buf_ack_batch;
      // 凑够确认批次或暂存数组已满都要先补充接收队列。
      if (ackNow || recvNotAcked_ == kMaxRecvPending) {
        // 把所有已消费的待投槽串成一条接收请求链。
        auto ret = postRecvBatch(recvPending_.data(), recvNotAcked_);
        // 前缀可能已投递，失败时既不重投整链也不发 ACK，由 Transport::doRead 清理连接。
        if (UNLIKELY(ret)) {
          // The socket is broken; drop the pending buffers so that the pending count stays within its array.
          // 重置数组写入位置，避免错误后继续访问越界位置。
          recvNotAcked_ = 0;
          // 放弃先前已补投但还未确认的批内计数。
          ackPendingReposted_ = 0;
          // 即使本轮已经复制数据也优先报告连接错误。
          return makeError(RPCCode::kSocketError, "IBSocket failed to post recv.");
        }
        // Only reachable without ackNow when buf_ack_batch exceeds the pending array.
        // 将刚补投的槽转入已投未确认计数，支持大于数组容量的批次。
        ackPendingReposted_ += recvNotAcked_;
        // 腾空下标数组，下一组可从头填入。
        recvNotAcked_ = 0;
      }
      // 只有整个确认批次均已重新投递后才允许归还额度。
      if (ackNow) {
        // 本批已转交 ACK 发送路径，下一批重新计数。
        ackPendingReposted_ = 0;
        // 原子预扣一个 ACK 请求，旧值至少为一才可立即投递。
        auto ackBufAvailable = ackBufAvailable_.fetch_sub(1, std::memory_order_relaxed) >= 1;
        // 额度不足时负数记录积欠，由 onAckSended 在完成时接力补发。
        if (UNLIKELY(!ackBufAvailable)) {
          XLOGF(DBG, "IBSocket {} ACK buf not available, wait ACK WR signaled.", describe());
        // 已取得额度时立即向对端发送固定批量的确认。
        } else if (UNLIKELY(postAck())) {
          // 提交失败意味着对端无法正常回收额度，通知上层清理连接。
          return makeError(RPCCode::kSocketError, "IBSocket failed to post ACK.");
        }
      }
    }
  }

  // 已读到字节时先交给上层，即使同时收到了关闭消息。
  if (LIKELY(total)) {
    // Transport 依此追加读缓冲长度并继续解析。
    return total;
  }

  // 没有可交付字节时才向读任务暴露关闭或错误状态。
  RETURN_ON_ERROR(checkState());
  // 就绪但无数据时返回零，Transport 据此检查能否挂起。
  return 0;
}

// 显式关闭先尝试通知对端，有限等待后请求硬件结束剩余工作。
CoTask<void> IBSocket::close() {
  XLOGF(INFO, "IBSocket {} close", describe());

  // set a flags to notify we are going to close this socket
  // 提前标记关闭意图，协商过程可据此停止并区分失败原因。
  closed_ = true;
  // 根据当前软件状态判断是否存在需要切换的 QP。
  auto state = state_.load(std::memory_order_seq_cst);
  // 初始化阶段或尚未创建 QP 就失败时无需投递关闭通知。
  if (state == State::INIT || (state == State::ERROR && !qp_)) {
    // 由后续析构清理已取得的其他资源。
    co_return;
  }
  // 其他可关闭状态依赖有效 QP 才能执行硬件切换。
  XLOGF_IF(FATAL,
           !qp_,
           "IBSocket {} state is {}, but QP is nullptr!!",
           describe(),
           magic_enum::enum_name(state_.load()));

  // 此处只给显式关闭约二百毫秒等待，与后台排空期限分开。
  static constexpr auto kTimeout = 200_ms;
  // 从尝试发送关闭消息前开始计算预算。
  auto begin = SteadyClock::now();
  // 只有确实提交了关闭通知才值得等待。
  if (closeGracefully()) {
    // 仍可发送或尚在主动握手时等待状态变化，关闭或错误即退出。
    while ((state_.load() == State::READY || state_.load() == State::CONNECTING) &&
           // 即使未见完成也不无限等待对端。
           SteadyClock::now() - begin < kTimeout) {
      // 挂起协程让轮询路径推进关闭状态，每五十毫秒复查。
      co_await folly::coro::sleep(std::chrono::milliseconds(50));
    }
  }

  // modify QP to ERROR state
  XLOGF(DBG, "IBSocket {} modify QP to ERROR", describe());

  // 无论是否完成优雅关闭，最后都请求硬件转入错误态。
  ibv_qp_attr attr{.qp_state = IBV_QPS_ERR};
  // 这里只切换硬件，未直接唤醒单边操作等待者。
  int ret = ibv_modify_qp(qp_.get(), &attr, IBV_QP_STATE);
  XLOGF_IF(CRITICAL, ret != 0, "IBSocket {} failed to modify QP to ERR, ret {}", describe(), ret);
}

// 超时扫描、通知停滞或部分提交失败时直接中止整个 QP。
int IBSocket::forceQpError() {
  XLOGF(INFO, "IBSocket {} force QP to ERROR", describe());
  // Stop admitting new work before asking hardware to flush existing WRs. CQ
  // polling must continue until those WRs report their terminal completions.
  // 先发布软件错误，后续检查不再接纳新工作。
  state_ = State::ERROR;
  // 让仍在进行的协商路径也能看到关闭意图。
  closed_ = true;
  // 没有硬件队列时软件标记已足够。
  if (UNLIKELY(qp_ == nullptr)) {
    // 返回零表示无需再尝试硬件切换。
    return 0;
  }
  // 指定错误状态，让设备冲刷已接收的工作请求。
  ibv_qp_attr attr{.qp_state = IBV_QPS_ERR};
  // 切换失败也不撤回上面的软件错误状态。
  int ret = ibv_modify_qp(qp_.get(), &attr, IBV_QP_STATE);
  XLOGF_IF(CRITICAL, ret != 0, "IBSocket {} failed to force QP to ERR, ret {}", describe(), ret);
  // 保留设备返回值，供恢复路径判断是否继续尝试。
  return ret;
}

// Listener 在接入等待结束后复查是否仍缺少客户端首包。
bool IBSocket::checkConnectFinished() const {
  // 等待时长由 Listener::checkRDMA 控制，这里只查状态，另一路 check 才比较 acceptTimeout_。
  if (UNLIKELY(state_ == State::ACCEPTED)) {
    XLOGF(CRITICAL, "IBSocket {} accept timeout, port {}", describe(), port_);
    acceptTimeout.addSample(1);
    // 让监听端识别未完成首包握手的连接。
    return false;
  }
  // 已离开 ACCEPTED 即通过此项检查，不能据此断言仍为 READY。
  return true;
}

// 按连接阶段执行存活检查，已就绪时提交一次无载荷单边写。
Result<Void> IBSocket::check() {
  // 不同阶段分别使用立即报错、检查首包期限或硬件探测。
  switch (state_.load(std::memory_order_seq_cst)) {
    // 正常关闭直接报告关闭码，避免再次投递。
    case State::CLOSE:
      return makeError(RPCCode::kSocketClosed);
    // 已知故障不需要等待下一轮硬件完成。
    case State::ERROR:
      return makeError(RPCCode::kSocketError);
    // 通过首包握手后才可继续构造探测请求。
    case State::READY:
      break;
    // 被动端尚未切换到可发送状态，只检查首包期限。
    case State::ACCEPTED:
      // 超过 accept 设置的绝对时间时认定对端未完成握手。
      if (SteadyClock::now() > acceptTimeout_) {
        auto msg = fmt::format("IBSocket {} accept timeout, port {}", describe(), port_);
        XLOG(CRITICAL, msg);
        acceptTimeout.addSample(1);
        // 将接入超时作为套接字错误交给调用方。
        return makeError(RPCCode::kSocketError, std::move(msg));
      }
      // 期限内继续等待首包，不占用发送队列。
      return Void{};
    // 初始化和主动协商阶段跳过本次探测。
    case State::INIT:
    case State::CONNECTING:
    default:
      // socket is connecting
      return Void{};
  }

  // 原子占用唯一探测位置，防止重复检查堆积空写。
  if (checkMsgSended_.exchange(true)) {
    // 已有探测就直接返回，不在这里等待或转交该次探测的结果。
    return Void{};
  }

  // post a empty RDMA msg to check liveness
  RDMAPostCtx ctx;
  // 构造不带本地数据段的单边写，无需对端消费数据接收槽。
  ibv_send_wr wr{
      // 仅用类型标识完成，不把栈上上下文交给网卡。
      .wr_id = WRId::check(),
      .next = nullptr,
      .sg_list = nullptr,
      .num_sge = 0,
      // 采用普通 RDMA 写，不携带对端立即数。
      .opcode = IBV_WR_RDMA_WRITE,
      // 要求产生本地完成，以便成功后清除在途标记。
      .send_flags = IBV_SEND_SIGNALED | IBV_SEND_INLINE,
      .imm_data = 0,
  };
  ibv_send_wr *badWr = nullptr;
  // 立即向当前 QP 投递探测，设备完成由后续轮询处理。
  int ret = ibv_post_send(qp_.get(), &wr, &badWr);
  // 同步拒绝时不会再有完成项替本次探测收尾。
  if (UNLIKELY(ret)) {
    // 释放探测位置，避免一直误判已有请求在途。
    checkMsgSended_ = false;
    auto msg =
        fmt::format("IBSocket {} failed to post check msg, closed {}, errno {}", describe(), closed_.load(), ret);
    XLOG(CRITICAL, msg);
    // 将本地提交失败直接报告给检查方。
    return makeError(RPCCode::kSocketError, std::move(msg));
  }

  // 此时只确认提交成功，传输故障仍可能随后出现。
  return Void{};
}

// disconnect gracefully
// 显式关闭与后台排空共用一次关闭尝试，调用方依据返回值决定是否等待。
bool IBSocket::closeGracefully(PostSend postSend) {
  // 即使不能通知对端也要先让建连路径看到关闭意图。
  closed_ = true;
  // 先占用唯一一次尝试，即使下面状态不符或提交失败，析构移交时也不会再投。
  if (closeMsgSended_.exchange(true)) {
    // close message already sended
    // 已有尝试时本调用不再等待新的关闭完成。
    return false;
  }

  // 检查软件阶段，后面还要单独核对硬件是否曾允许发送。
  auto state = state_.load(std::memory_order_seq_cst);
  // 仅主动握手中或已就绪的连接可能需要通知对端。
  if (state != State::READY && state != State::CONNECTING) {
    // QP is not ready to send, can't close gracefully
    // 未具备条件时直接交给调用方执行后续清理。
    return false;
  }
  // 主动端协商时可能仍在 INIT 或 RTR，不能把关闭排在首包之前。
  if (!qpSendReady()) {
    // CONNECTING is published right after the QP is created: a connect that failed or is
    // still negotiating leaves the QP in INIT/RTR. The peer has nothing to be told yet,
    // and a WR posted now may be queued by the provider and sent ahead of the handshake
    // message once the QP reaches RTS.
    XLOGF(ERR,
          "IBSocket {} can't post close msg: QP has not reached RTS (state {}), closing without notifying peer",
          describe(),
          magic_enum::enum_name(state));
    // 不尝试提交，避免未就绪 QP 日后发送提前排队的关闭消息。
    return false;
  }

  XLOGF(DBG, "IBSocket {} send close msg.", describe());

  // post close msg, a empty RDMA write with ImmData::close(),
  // this also notify peer this socket has been closed.
  RDMAPostCtx ctx;
  // 构造零长度带立即数写，让对端通过接收完成感知关闭。
  ibv_send_wr wr{
      // 本地完成用关闭类型分派，不依赖栈上临时对象。
      .wr_id = WRId::close(),
      .next = nullptr,
      .sg_list = nullptr,
      .num_sge = 0,
      // 带立即数的写会在对端产生可识别的控制完成。
      .opcode = IBV_WR_RDMA_WRITE_WITH_IMM,
      // 请求本地成功通知，使主动关闭方也能结束等待。
      .send_flags = IBV_SEND_SIGNALED | IBV_SEND_INLINE,
      // 对端从网络序立即数中识别关闭类型。
      .imm_data = ImmData::close(),
  };
  ibv_send_wr *badWr = nullptr;
  // 通过传入的提交函数投递这一条消息。
  int ret = postSend(qp_.get(), &wr, &badWr);
  // 同步失败时不会出现可等待的关闭完成。
  if (UNLIKELY(ret)) {
    XLOGF(WARN, "IBSocket {} failed to post close msg, errno {}", describe(), ret);
    // 通知调用方无需进入排空等待，本次关闭标记仍然保留。
    return false;
  }

  // 返回真只说明关闭工作请求已被接收。
  return true;
}

// 将指定槽的有效字节包装为 SEND，按批请求本地完成。
int IBSocket::postSend(uint32_t idx, size_t len, uint32_t flags) {
  IBDBG("IBSocket {} post send buffer, idx {}, len {}, flags {}.", describe(), idx, len, flags);
  // 记录计划发送的字节数，计数发生在设备接受之前。
  sendBytes.addSample(len);

  // 单槽对应一个连续散布段，空握手也沿用此格式。
  ibv_sge sge{
      // 由调用方保存的物理槽号恢复注册区地址。
      .addr = (uint64_t)sendBufs_.getBuf(idx),
      // 满槽、尾槽和首包分别使用完整、部分和零长度。
      .length = (uint32_t)len,
      // 本地访问键来自收发共用的注册块。
      .lkey = sendBufs_.getMr()->lkey,
  };

  // 默认本条不归还累计槽数，即使首包额外要求通知。
  uint32_t signal = 0;
  // 先把本条计入批次，再判断是否需要请求本地完成。
  if (++sendNotSignaled_ >= connectConfig_.buf_signal_batch) {
    // 把本批覆盖的槽数放进末条标识，完成时一次性计入。
    signal = sendNotSignaled_;
    // 下一条 SEND 从新的批次开始累计。
    sendNotSignaled_ = 0;
    // 保留调用方传入的标记并增加成功通知请求。
    flags |= IBV_SEND_SIGNALED;
  }
  // 一条 SEND 独立提交，载荷取自已消费的发送槽。
  ibv_send_wr wr{
      // 标识只携带本批完成槽数，onSended 另查 CONNECTING 状态识别握手。
      .wr_id = WRId::send(signal),
      .next = nullptr,
      // 指向上面构造的单个本地段。
      .sg_list = &sge,
      .num_sge = 1,
      // 普通 SEND 消耗对端接收请求，按数据路径归还额度。
      .opcode = IBV_WR_SEND,
      // 首包可强制要求通知，不必等到整批填满。
      .send_flags = flags,
  };
  ibv_send_wr *badWr = nullptr;
  // 同步提交描述符，槽内数据仍需保留到满足回收条件。
  int ret = ibv_post_send(qp_.get(), &wr, &badWr);
  XLOGF_IF(CRITICAL, ret != 0, "IBSocket {} failed to post send, closed {}, errno {}", describe(), closed_.load(), ret);
  // 非零结果由首包协商、普通发送或尾槽刷新各自转换为错误。
  return ret;
}

// 在接收槽已补齐后发送一批额度确认。
int IBSocket::postAck() {
  IBDBG("IBSocket {} post ACK.", describe());

  // 确认数量只放在立即数中，无需单独注册载荷。
  ibv_send_wr wr{
      // 本地完成仅表示控制请求额度可以回收。
      .wr_id = WRId::ack(),
      .next = nullptr,
      .sg_list = nullptr,
      .num_sge = 0,
      // 使用带立即数的 SEND，让对端走控制接收分支。
      .opcode = IBV_WR_SEND_WITH_IMM,
      // 每条 ACK 都请求完成，积欠的确认依赖它继续投递。
      .send_flags = IBV_SEND_SIGNALED,
      // 固定归还协商数量的槽，不能按最后一次补投的数组长度确认。
      .imm_data = ImmData::ack(connectConfig_.buf_ack_batch),
  };
  ibv_send_wr *badWr = nullptr;
  // 提交方已经预扣控制额度，失败时向调用路径报告。
  int ret = ibv_post_send(qp_.get(), &wr, &badWr);
  XLOGF_IF(CRITICAL,
           ret != 0,
           "IBSocket {} failed to post send for ACK, closed {}, errno {}",
           describe(),
           closed_.load(),
           ret);
  // 读任务或完成回调依据返回码决定是否终止连接。
  return ret;
}

// 将已消费槽的下标数组转换成一次可提交的接收链。
int IBSocket::postRecvBatch(const uint32_t *idx, size_t cnt) {
  // 只有一个槽时无需准备两组批量描述符。
  if (cnt == 1) {
    // 沿用初始化和控制消息使用的单槽投递过程。
    return postRecv(idx[0]);
  }
  // 每个槽分别需要一个散布段和一个工作请求。
  ibv_sge sges[kMaxRecvPending];
  ibv_recv_wr wrs[kMaxRecvPending];
  // 调用者必须在暂存数组填满时及时补投。
  assert(cnt <= kMaxRecvPending);
  // 按消费顺序为每个槽生成一对相互对应的描述符。
  for (size_t i = 0; i < cnt; ++i) {
    // 槽已读尽，下一条消息可以重新使用整槽。
    sges[i] = ibv_sge{
        // 以实际槽号定位，消费顺序不要求物理地址连续。
        .addr = (uint64_t)recvBufs_.getBuf(idx[i]),
        // 恢复完整接收容量，不能沿用上一条消息长度。
        .length = (uint32_t)recvBufs_.getBufSize(),
        // 所有槽共用接收区所在 MR 的本地键。
        .lkey = recvBufs_.getMr()->lkey,
    };
    // 构造接收请求并串接后继项。
    wrs[i] = ibv_recv_wr{
        // 完成时凭原始槽号找回数据，不能把链内序号当成槽号。
        .wr_id = WRId::recv(idx[i]),
        // 最后一项显式断链，避免设备继续读取数组外描述符。
        .next = i + 1 < cnt ? &wrs[i + 1] : nullptr,
        // 每条请求只引用本槽的散布段。
        .sg_list = &sges[i],
        .num_sge = 1,
    };
  }
  ibv_recv_wr *badWr = nullptr;
  // 从链首一次投递，失败时调用方不会为这批槽发出确认。
  int ret = ibv_post_recv(qp_.get(), wrs, &badWr);
  XLOGF_IF(CRITICAL, ret != 0, "IBSocket {} failed to post recv, closed {}, errno {}", describe(), closed_.load(), ret);
  // 返回设备结果，部分接收失败也按连接异常处理。
  return ret;
}

// 初次进入 RTR 或控制消息消费后为指定槽投递接收请求。
int IBSocket::postRecv(uint32_t idx) {
  IBDBG("IBSocket {} post recv buffer {}.", describe(), idx);

  // 为整个槽构造可写入的本地内存描述。
  ibv_sge sge{
      // 由区内下标计算注册内存起点。
      .addr = (uint64_t)recvBufs_.getBuf(idx),
      // 允许下一条消息使用完整槽宽。
      .length = (uint32_t)recvBufs_.getBufSize(),
      // 本地访问键须与该接收区的注册设备匹配。
      .lkey = recvBufs_.getMr()->lkey,
  };
  // 此次只提交一条接收请求，不连接其他槽。
  ibv_recv_wr wr{
      // 保存槽号，供接收完成时恢复数据位置。
      .wr_id = WRId::recv(idx),
      .next = nullptr,
      // 绑定唯一的本地接收区间。
      .sg_list = &sge,
      .num_sge = 1,
  };
  ibv_recv_wr *badWr = nullptr;
  // 把可写槽交给硬件，直到接收完成前不能再次投递它。
  int ret = ibv_post_recv(qp_.get(), &wr, &badWr);
  XLOGF_IF(CRITICAL, ret != 0, "IBSocket {} failed to post recv, closed {}, errno {}", describe(), closed_.load(), ret);
  // 调用处将非零结果转为握手失败或接收分派失败。
  return ret;
}

// 将同向请求拆成若干提交，等全部协程退出后再交还批次存储。
CoTryTask<void> IBSocket::rdmaBatch(ibv_wr_opcode opcode,
                                    const std::span<const RDMAReq> reqs,
                                    const std::span<RDMABuf> localBufs,
                                    std::chrono::nanoseconds &waitLatency,
                                    std::chrono::nanoseconds &transferLatency,
                                    Duration postTimeout) {
  IBDBG("IBSocket {} rdmaBatch: opcode {}, {} reqs, {} localBufs",
        describe(),
        magic_enum::enum_name(opcode),
        reqs.size(),
        localBufs.size());

  // 只允许单边读写，普通发送和控制消息有各自的额度与完成协议。
  if (UNLIKELY(opcode != IBV_WR_RDMA_WRITE && opcode != IBV_WR_RDMA_READ)) {
    XLOGF(ERR, "IBSocket {} postRdma with invalid opcode {}", describe(), magic_enum::enum_name(opcode));
    // 非法方向在申请发送额度前直接拒绝。
    co_return makeError(StatusCode::kInvalidArg, "Invalid RDMA opcode.");
  }

  // 使用同一起点计算批次等待时长和所有子提交的截止时间。
  auto begin = std::chrono::steady_clock::now();
  // 空批次不需要连接就绪，也不产生完成通知。
  if (UNLIKELY(reqs.empty())) {
    // 直接成功返回，不写入两个耗时输出。
    co_return Void{};
  }
  // Reject before reserving credits or enqueuing semaphore waiters. Once a
  // waiter is enqueued it must acquire its credits before its context can exit.
  // 趁等待节点尚未入队先拒绝不可用连接，避免留下悬空等待者。
  CO_RETURN_ON_ERROR(checkState());

  // 每次链式提交最多占用协商数量的 WR。
  size_t wrsPerPost = connectConfig_.max_rdma_wr_per_post;
  // 向上取整，为不足整链的尾部也分配一个上下文。
  size_t numPosts = (reqs.size() + wrsPerPost - 1) / wrsPerPost;
  // Keep the common single-post context in the coroutine frame.
  // 常见的单次提交直接借用协程帧中的对象。
  RDMAPostCtx singlePost;
  // 需要多次提交时一次分配全部上下文，避免在途指针因扩容失效。
  std::vector<RDMAPostCtx> multiplePosts(numPosts == 1 ? 0 : numPosts);
  // 统一用可变视图初始化和等待两种存储中的上下文。
  std::span<RDMAPostCtx> posts = numPosts == 1 ? std::span(&singlePost, 1) : std::span(multiplePosts);

  // The deadline also covers the wait on rdmaSem_, matching the previous behavior where the
  // caller armed a timer before awaiting post().
  // 各链共用批次截止点，零值跳过登记，调用方此前等待设备级信号量的时间不计入。
  auto deadline = postTimeout != Duration::zero() ? SteadyTime(begin + postTimeout) : SteadyTime{};

  /* setup post info and wait on semaphore */
  // 按请求顺序为每条链切分区间并一次申请整条链的额度。
  for (size_t i = 0; i < numPosts; i++) {
    // 后续信号量和完成标识都引用这个固定位置的上下文。
    auto &post = posts[i];
    // 后续链不会因提交较晚而获得额外时间。
    post.deadline = deadline;
    // 整批保持同一传输方向。
    post.opcode = opcode;
    // 跳过前面完整链的请求，末链只取实际剩余条数。
    post.reqs = reqs.subspan(i * wrsPerPost, std::min(reqs.size() - i * wrsPerPost, wrsPerPost));
    // 请求中的首段下标相对整个批次，不能同时截短本地段数组。
    post.localBufs = localBufs;
    // 信号量节点按本链实际 WR 数等待，末链可少占额度。
    post.waiter.emplace(post.reqs.size());
    // 立即取得额度时无需等待，否则节点已进入信号量队列。
    if (rdmaSem_.try_wait(post.waiter.value(), post.reqs.size())) {
      // 清除未入队的等待节点，rdmaPost 可直接检查连接。
      post.waiter = std::nullopt;
    }
  }

  // 单链路径无需创建任务集合。
  if (posts.size() == 1) {
    // 等待这条链的同步提交结果和可能的异步终结完成。
    auto result = co_await rdmaPost(posts[0]);
    // 失败时跳过成功批次的耗时和字节汇总。
    CO_RETURN_ON_ERROR(result);
  } else {
    // 多条链各自等待额度和完成，批次协程持有全部上下文。
    std::vector<CoTryTask<void>> tasks;
    // 提前为所有子任务分配位置。
    tasks.reserve(numPosts);
    // 每个已申请额度的上下文都必须交给一个提交协程收尾。
    for (size_t i = 0; i < numPosts; i++) {
      // 保存任务，稍后统一启动并等待。
      tasks.emplace_back(rdmaPost(posts[i]));
    }

    // 等到所有子任务退出，某条链失败也不能提前释放其他链的内存。
    auto results = co_await folly::coro::collectAllRange(std::move(tasks));
    // 按结果数组顺序检查各次提交。
    for (auto &result : results) {
      // 遇首个错误即返回，其他已完成的传输不会回滚。
      CO_RETURN_ON_ERROR(result);
    }
  }

  // 所有子提交都成功后才统计批次载荷。
  auto bytes = 0;
  // 先用首个上下文的起止时间初始化覆盖区间。
  auto transferBegin = posts[0].postBegin;
  auto transferEnd = posts[0].postEnd;
  // 并发提交的完成顺序未必等于请求排列顺序，逐项求边界。
  for (auto &post : posts) {
    // 取首次真正调用提交函数的时间。
    transferBegin = std::min(post.postBegin, transferBegin);
    // 取轮询端最后发出终结信号的时间。
    transferEnd = std::max(post.postEnd, transferEnd);
    // 按每次实际组装的散布段长度合计字节数。
    bytes += post.bytes;
  }

  // 从批次开始到最早提交包含额度等待和准备时间。
  waitLatency = transferBegin - begin;
  // 首次提交到最后完成之间还可能有后续链等待额度的时间，不能视作纯网卡传输耗时。
  transferLatency = transferEnd - transferBegin;

  // 字节统计按本地开关决定是否细分对端。
  const auto &bytesTag = config_.record_bytes_per_peer() ? peerTag_ : tag_;
  // 只要本地或协商快照要求按对端记录，就使用细分时延标签。
  const auto &latencyTag =
      (config_.record_latency_per_peer() || connectConfig_.record_latency_per_peer) ? peerTag_ : tag_;
  // 此开关只控制时延采样，上面的两个耗时已经回填。
  const bool recordLatency = config_.record_rdma_latency();
  // 等待时延对读写采用相同统计口径。
  if (recordLatency) rdmaWaitLatency.addSample(waitLatency, latencyTag);
  // 按传输方向分开汇总字节与可选时延。
  if (opcode == IBV_WR_RDMA_READ) {
    // 单边读统计从对端拉取到本地的字节。
    rdmaReadBytes.addSample(bytes, bytesTag);
    // 关闭采样时仍保留读字节计数和批次耗时输出。
    if (recordLatency) rdmaReadLatency.addSample(transferLatency, latencyTag);
  } else {
    // 单边写统计由本地推送到对端的字节。
    rdmaWriteBytes.addSample(bytes, bytesTag);
    // 仅在启用时延记录时上报本次写传输的时间跨度。
    if (recordLatency) rdmaWriteLatency.addSample(transferLatency, latencyTag);
  }

  // 全部链完成后才向存储层或 RPC 调用方报告传输成功。
  co_return Void{};
}

// 在单次提交的整个等待期内保留上下文、超时登记及已取得的额度。
CoTryTask<void> IBSocket::rdmaPost(RDMAPostCtx &ctx, PostSend postSend) {
  IBDBG("IBSocket {} postRdma: opcode {}, {} reqs", describe(), magic_enum::enum_name(ctx.opcode), ctx.reqs.size());

  // 空时间点表示本次不参与超时扫描。
  const bool timed = ctx.deadline != SteadyTime{};
  // rdmaBatch 已尝试取得额度，未取得时节点已入队，在挂起等许可前登记期限。
  if (timed) {
    // 让周期扫描能发现尚未取得发送额度的请求。
    registerTimedPost(&ctx);
  }
  // 设置跨协程挂起的清理守卫，所有返回路径都会经过它。
  auto timedGuard = folly::makeGuard([&]() {
    // 未登记的上下文无需操作侵入链表。
    if (timed) {
      // 在协程退出前摘除节点，避免扫描访问已释放的批次存储。
      unregisterTimedPost(&ctx);
    }
  });

  // 只有 try_wait 未立即成功的提交仍保留等待节点。
  if (ctx.waiter.has_value()) {
    // 已入队就要等节点获得额度，即使其间连接被强制置错。
    co_await ctx.waiter->baton;
  }
  // 从取得许可起，无论复查失败还是正常完成都归还整条链的额度。
  auto guard = folly::makeGuard([&]() { rdmaSem_.signal(ctx.reqs.size()); });
  // 复查的是连接状态，若已过期但扫描尚未置错，仍可能提交。
  CO_RETURN_ON_ERROR(checkState());

  // 先假设没有在途工作，再由提交过程告知是否必须等待。
  bool completionPending = false;
  // 返回码表示提交成败，输出标志独立表示是否存在终结完成。
  auto ret = rdmaPostWR(ctx, completionPending, postSend);
  // 全部成功和部分成功后补投排空请求都必须等待。
  if (completionPending) {
    // A partial post also has a terminal drain WR. Keep its context, buffers and
    // all reserved credits until that completion has been consumed.
    // 直到轮询端处理末项才允许清理守卫释放额度和登记。
    co_await ctx.baton;
  }
  // 同步提交错误优先于为排空已提交前缀产生的冲刷状态。
  if (UNLIKELY(ret != 0)) {
    // 向上层明确报告请求链未能完整提交。
    co_return makeError(RPCCode::kRDMAPostFailed);
  }
  // 已全部提交也可能在执行期间出现传输错误。
  if (ctx.status != IBV_WC_SUCCESS) {
    // 使用完成路径保留的首个设备错误生成诊断。
    auto msg = fmt::format("IBSocket {} RDMA failed, error {}", describe(), ibv_wc_status_str(ctx.status));
    XLOG(DBG, msg);
    // 把执行失败与同步提交失败分开返回。
    co_return makeError(RPCCode::kRDMAError, std::move(msg));
  }

  // 本链完成且未记录错误，多链批次还须等其他链收尾才能向调用方返回。
  co_return Void{};
}

// 把单次请求组编码成 WR 链，部分提交时补建可等待的终结项。
int IBSocket::rdmaPostWR(RDMAPostCtx &ctx, bool &completionPending, PostSend postSend) {
  // 构造阶段失败或首条就被拒绝时无需等待 CQ。
  completionPending = false;
  // 每个线程复用请求描述数组，仅在本次同步提交期间借用。
  static thread_local folly::small_vector<ibv_send_wr, 256> wrs;
  // 散布段另存在线程本地数组中，真正的数据由批次句柄保活。
  static thread_local folly::small_vector<ibv_sge, 2048> sges;
  // 清空上次描述，保留已分配的容量。
  wrs.clear();
  sges.clear();

  // 后面要标记链尾，调用方必须保证本组非空。
  XLOGF_IF(FATAL, ctx.reqs.empty(), "Empty reqs");

  // 先计算所有请求共需多少段，避免建立指针后数组再扩容。
  size_t numSges = 0;
  // 每条 WR 引用的本地段数可以不同。
  for (auto &req : ctx.reqs) {
    // 累加实际段数而非按最大段数预留。
    numSges += req.localBufCnt;
  }
  // 固定请求数组大小，后续 next 直接指向数组元素。
  wrs.resize(ctx.reqs.size());
  // 固定散布段数组大小，逐条 WR 引用其中的连续区间。
  sges.resize(numSges);

  // 两个游标分别跟踪下一条 WR 和下一个散布段。
  size_t wrId = 0, sgeId = 0;
  // 按本次实际组装的段重新统计传输字节。
  ctx.bytes = 0;
  // 每个远端区间生成一条请求，按原顺序串成链。
  for (auto &req : ctx.reqs) {
    // 请求至少要有一个本地段，才能取得下面的首段地址。
    assert(req.localBufCnt > 0);

    // 取下一条尚未填充的描述符。
    auto &wr = wrs[wrId++];
    // 先统一标为中间项，出错时仍能定位共享上下文。
    wr.wr_id = WRId::rdma(&ctx, false);
    // 按数组顺序连接，循环结束后显式截断最后一项。
    wr.next = &wr + 1;
    // 指向当前请求在扁平散布表中的起点。
    wr.sg_list = &sges[sgeId];
    // 只允许设备访问本请求分配的段数。
    wr.num_sge = req.localBufCnt;
    // 沿用本次提交统一的单边读写方向。
    wr.opcode = ctx.opcode;
    // 中间项默认不请求成功通知，错误仍会产生完成。
    wr.send_flags = 0;
    // 填入组批时保存的远端起始字节地址。
    wr.wr.rdma.remote_addr = req.raddr;
    // 使用对端设备的远端键授权这次访问。
    wr.wr.rdma.rkey = req.rkey;

    // 沿批次原始段下标取出本条请求对应的本地句柄。
    for (auto &buf : ctx.localBufs.subspan(req.localBufFirst, req.localBufCnt)) {
      // 按当前 QP 所在本地设备查该段的注册信息。
      auto mr = buf.getMR(port_.dev()->id());
      // 缺少 MR 就无法为该段提供可用的本地访问键。
      if (UNLIKELY(!mr)) {
        XLOGF(ERR, "IBSocket {} failed to get RDMABufMR", describe());
        // 尚未调用提交函数，直接报错且不等待任何完成。
        return -1;
      }

      // 每个本地段占用散布表中一个位置。
      auto &sge = sges[sgeId++];
      // 取缓冲视图起点，保留子区间已经应用的偏移。
      sge.addr = (uint64_t)buf.ptr();
      // 只传输该视图实际覆盖的字节数。
      sge.length = (uint32_t)buf.size();
      // 本地键与本地设备上的 MR 配套，不能使用远端键。
      sge.lkey = mr->lkey;
      // 为批次完成后的统计累计本链载荷。
      ctx.bytes += sge.length;
    }
  }

  // 截断末项，防止设备继续访问请求数组末尾之外。
  wrs.rbegin()->next = nullptr;
  // 将唯一能唤醒提交协程的正常终结标记放在链尾。
  wrs.rbegin()->wr_id = WRId::rdma(&ctx, true);
  // 强制末项产生成功完成，让前面无通知的请求也有结束边界。
  wrs.rbegin()->send_flags |= IBV_SEND_SIGNALED;

  IBDBG("IBSocket {} post opcode {}, {} WRs, {} bytes.",
        describe(),
        magic_enum::enum_name(ctx.opcode),
        wrs.size(),
        ctx.bytes);

  // 在实际调用提交函数前记时，此前的组装归到等待阶段。
  ctx.postBegin = std::chrono::steady_clock::now();

  // 失败时由提供方写入第一条未接受的请求地址。
  ibv_send_wr *bad = nullptr;
  // 从首项一次提交整条链，非零返回也可能已有前缀在途。
  const int ret = postSend(qp_.get(), &wrs[0], &bad);
  // 全部被接受时原来的末项就能提供结束信号。
  if (LIKELY(ret == 0)) {
    // 要求调用方等待完成，不能把提交成功当作传输完成。
    completionPending = true;
    // 同步阶段成功，设备执行状态稍后由 CQ 给出。
    return 0;
  }

  // A provider must identify the first unsubmitted WR. Without that boundary we
  // cannot determine whether the original RDMA_LAST is in flight or reserve a
  // slot for a drain WR, so returning could free a context still used by the NIC.
  // 逐个比较地址确认拒绝位置确实属于本次提交链。
  auto badIt = std::find_if(wrs.begin(), wrs.end(), [bad](auto &wr) { return &wr == bad; });
  // 无法定位边界就不能安全释放上下文，现有实现按致命错误处理。
  XLOGF_IF(FATAL,
           badIt == wrs.end(),
           "IBSocket {} failed to post RDMA with invalid badwr {}, errno {}",
           describe(),
           fmt::ptr(bad),
           ret);
  // 第一条即被拒绝时没有在途前缀，保持无需等待的初始标志。
  if (bad == &wrs[0]) {
    XLOGF(CRITICAL, "IBSocket {} failed to post RDMA, closed {}, errno {}", describe(), closed_.load(), ret);
  } else {
    // 其余情况只有前缀被接受，原定的终结项没有进入队列。
    XLOGF(ERR,
          "IBSocket {} partially posted RDMA, closed {}, errno {}, posted {} of {} WRs; draining QP",
          describe(),
          closed_.load(),
          ret,
          std::distance(wrs.begin(), badIt),
          wrs.size());
    // 停止接纳新工作并要求硬件冲刷已提交前缀。
    auto errorRet = forceQpError();
    // 无法进入错误态时不能依赖后续排空完成来释放内存。
    XLOGF_IF(FATAL, errorRet != 0, "IBSocket {} cannot drain partial RDMA post, errno {}", describe(), errorRet);

    // Like ib_drain_sq(), append an empty WR after entering ERR. Its flush WC
    // establishes that the preceding WRs and their CQEs are finished, including
    // unsignaled WRs that succeeded before ERR and will not produce flush WCs.
    // At least one original WR was rejected, so this consumes an already reserved
    // SQ/CQ slot. The original RDMA_LAST was not submitted.
    // 已成功的无信号前缀可能没有完成项，借被拒绝项的额度补一条空写作为排空边界。
    ibv_send_wr drain{
        // 沿用原上下文并标为末项，让错误完成路径也能结束等待。
        .wr_id = WRId::rdma(&ctx, true),
        .next = nullptr,
        // 空写不引用额外数据，避免引入新的缓冲区寿命要求。
        .sg_list = nullptr,
        .num_sge = 0,
        // 用独立的单边写排在已接受前缀之后。
        .opcode = IBV_WR_RDMA_WRITE,
        // 明确请求完成通知，作为前缀可以释放的依据。
        .send_flags = IBV_SEND_SIGNALED,
    };
    ibv_send_wr *badDrain = nullptr;
    // 在已置错的 QP 上追加排空请求，等待对应冲刷完成。
    auto drainRet = postSend(qp_.get(), &drain, &badDrain);
    // Without a terminal completion there is no safe way to release the posted
    // prefix's context/buffers. Fail-stop instead of returning dangling wr_ids.
    // 若补投也失败，现有实现终止进程以避免悬空的工作请求标识。
    XLOGF_IF(FATAL, drainRet != 0, "IBSocket {} failed to post partial RDMA drain WR, errno {}", describe(), drainRet);
    // 即使下面返回原提交错误，调用方也必须先等排空完成。
    completionPending = true;
  }

  // 保留最初的提交错误，排空成功并不代表本批数据传输成功。
  return ret;
}

// 将带期限的提交登记到连接内，首次登记再让管理器发现本连接。
void IBSocket::registerTimedPost(RDMAPostCtx *ctx) {
  // 先在本地锁内决定由哪个调用者负责全局登记。
  bool registerSocket = false;
  {
    // 串行化链表修改和首次登记判断，避免与定时扫描交错。
    auto guard = timedPosts_.lock();
    // 直接链接协程持有的上下文，不额外复制或分配节点。
    guard->posts.push_back(*ctx);
    // 同一连接只在第一次加入带期限请求时尝试全局登记。
    if (!guard->socketRegistered) {
      // 在释放锁之前占住登记资格，其他提交只需挂入链表。
      guard->socketRegistered = true;
      // 把跨对象操作推迟到退出本地锁作用域后。
      registerSocket = true;
    }
  }
  // 仅首次调用需要申请管理器的套接字集合锁。
  if (registerSocket) {
    // NOTE: never touch the manager's registry while holding timedPosts_: the sweep takes
    // the two locks in the opposite order (manager registry -> socket timedPosts_).
    // 若此时没有管理器，首次登记标志仍为真，后续提交也不会为这条连接补登记。
    if (auto manager = IBManager::socketManager()) {
      // 此时未持有连接锁，避免与扫描的全局锁到连接锁顺序相反。
      manager->registerTimedPostSocket(this);
      // 全局登记完成再单独加锁保存管理器，供析构时注销。
      timedPosts_.lock()->manager = std::move(manager);
    }
  }
}

// 单次提交退出时只移除自己的期限节点，保留连接级登记。
void IBSocket::unregisterTimedPost(RDMAPostCtx *ctx) {
  // 等待同一连接正在进行的期限遍历结束。
  auto guard = timedPosts_.lock();
  // 通过嵌入节点直接定位并删除，之后上下文才可随批次销毁。
  guard->posts.erase(guard->posts.iterator_to(*ctx));
}

// 管理器按统一时间检查本连接，超期时尝试中止整个 QP。
void IBSocket::checkTimedPosts(SteadyTime now) {
  // 零表示尚未发现严格超过期限的提交。
  auto maxOverdue = Duration::zero();
  {
    // 持有连接锁期间上下文不能被退出守卫摘除。
    auto guard = timedPosts_.lock();
    // 按登记顺序逐个检查，不假定不同批次的期限有序。
    for (const auto &ctx : guard->posts) {
      // 只考虑已经到达截止时刻的上下文。
      if (ctx.deadline <= now) {
        // 保留最长超期时长，让多条超期提交共用一次置错操作。
        maxOverdue = std::max(maxOverdue, Duration(now - ctx.deadline));
      }
    }
  }
  // 恰好到期时差值为零，严格超期才置错，解锁后即使该提交已摘除也不会复查。
  if (maxOverdue != Duration::zero()) {
    XLOGF(ERR, "IBSocket {} RDMA post deadline exceeded {} ago, forcing QP to ERROR", describe(), maxOverdue);
    // forceQpError logs hardware-transition failures. Keep admission closed and
    // preserve the posts on failure: a later sweep retries, and only terminal
    // completions may release the contexts/buffers, even after a successful force.
    // 不直接摘除节点或唤醒协程，仍超期的请求可在下一轮再次触发。
    (void)forceQpError();
  }
}

// 接管已脱离 Transport 的连接，只有还能等待关闭完成时才建立排空对象。
IBSocket::Drainer::Ptr IBSocket::Drainer::create(IBSocket::Ptr socket, std::weak_ptr<IBSocketManager> manager) {
  // 无套接字或无法提交关闭消息时不需要监听完成通道。
  if (!socket || !socket->closeGracefully()) {
    // 按值接收的套接字随返回释放，调用方拿到空指针。
    return {};
  }

  // The close msg was posted to a QP that had reached RTS; it is only worth waiting for
  // its completion while the QP has not entered ERROR since.
  // 准备读取实际 QP 状态，软件发送资格只表示曾进入 RTS。
  ibv_qp_attr attr;
  ibv_qp_init_attr init_attr;
  // 提交关闭消息后再查询，覆盖期间已经切换到错误态的情况。
  auto ret = ibv_query_qp(socket->qp_.get(), &attr, IBV_QP_STATE, &init_attr);
  // 查询失败或硬件已离开可发送状态时不再等待。
  if (ret != 0 || attr.qp_state != IBV_QPS_RTS) {
    XLOGF_IF(CRITICAL, ret != 0, "ibv_query_qp failed, errno {}", ret);
    // 放弃排空，交给套接字析构完成资源回收。
    return {};
  }

  // 排空对象独占套接字并弱引用管理器，接纳后管理器的活动集合持有排空对象的强引用。
  return std::make_shared<Drainer>(std::move(socket), manager);
}

// 构造独占套接字的事件处理器，等待本地或远端关闭完成。
IBSocket::Drainer::Drainer(IBSocket::Ptr socket, std::weak_ptr<IBSocketManager> manager)
    // 移入的套接字让完成通道在 Transport 析构后继续有效。
    : socket_(std::move(socket)),
      // 管理器持有排空对象的强引用，反向引用保持为弱引用。
      manager_(manager) {
  // 从对象建立到最后引用释放期间均计入排空数量。
  draining.addSample(1);
}

// 最后一个引用消失时扣除排空数，随后成员释放套接字。
IBSocket::Drainer::~Drainer() { draining.addSample(-1); }

// 完成通道触发后检查是否可以停止等待关闭。
void IBSocket::Drainer::handleEvents(uint32_t /* epollEvents */) {
  // 只执行关闭阶段的轮询，不再向 Transport 分发普通数据。
  auto finished = socket_->drain();
  // 观察到任一方向的关闭或遇到错误就撤销监听，暂时读空 CQ 则继续等待。
  if (finished) {
    // 临时取得负责该通道的事件循环。
    auto eventloop = eventLoop_.lock();
    // 先撤掉描述符监听，再释放管理器持有的对象引用。
    eventloop->remove(this);
    // 尝试取得仍存活的管理器，停机时弱引用可能已失效。
    auto manager = manager_.lock();
    // 只有管理器仍在才需要主动从排空集合移除。
    if (manager) {
      // 通过共享引用保证移除过程中对象仍有效。
      manager->remove(shared_from_this());
    }
  }
}

// drain CQ on close.
// 关闭阶段只判断能否结束等待，不再处理常规收发业务。
bool IBSocket::drain() {
  XLOGF(DBG, "IBSocket {} drain get event", describe());

  // 先读尽通道并重新订阅，任一失败都不再依靠后续通知。
  if (cqGetEvent(ibv_get_cq_event) != 0 || cqRequestNotify(ibv_req_notify_cq) != 0) {
    // 此处返回真表示结束排空，也包括错误退出。
    return true;
  }

  // 每次只读一条完成，以便碰到关闭信号立即停止。
  ibv_wc wc;
  int ret = 0;
  // 队列暂空时退出循环，负值则进入错误处理。
  while ((ret = ibv_poll_cq(cq_.get(), 1, &wc)) != 0) {
    // 设备无法读取 CQ 时继续等待没有可靠的完成来源。
    if (ret < 0) {
      // CQ overrun shouldn't happen.
      XLOGF(CRITICAL, "IBSocket {} failed to poll CQ while draining, errno {}", describe(), ret);
      // 通知管理器结束监听并回收连接。
      return true;
    }

    // 还原提交类型，区分本地关闭和携带对端通知的接收项。
    auto wr = WRId(wc.wr_id);
    XLOGF(DBG, "IBSocket drain {} get WC {}", describe(), wc);
    // 任意错误完成都终止关闭等待。
    if (wc.status != IBV_WC_SUCCESS) {
      XLOGF(WARN, "IBSocket {} get error {}, stop drain.", describe(), ibv_wc_status_str(wc.status));
      // 不把失败完成当作正常业务结果分派。
      return true;
    }
    // 本端发出的关闭消息已经完成。
    auto localClose = wr.type() == WRType::CLOSE;
    // 对端关闭必须同时满足接收类型、立即数标记和关闭编码。
    auto remoteClose =
        wr.type() == WRType::RECV && (wc.wc_flags & IBV_WC_WITH_IMM) && ImmData(wc.imm_data) == ImmData::close();
    // 任一方向观察到关闭就足以结束排空。
    if (localClose || remoteClose) {
      XLOGF(INFO, "IBSocket {} closed.", describe());
      // 让回调撤销监听并释放管理器强引用。
      return true;
    }
    // 排空阶段不应再有等待唤醒的单边末项，出现时按致命错误处理。
    XLOGF_IF(FATAL, wr.type() == WRType::RDMA_LAST, "IBSocket {} get RDMA_LAST while draining.", describe());
  }

  // 暂时读空但未见关闭或错误，继续保留事件处理器。
  return false;
}

// 创建由 IBManager 注册到事件循环的周期扫描器。
std::shared_ptr<IBSocketManager> IBSocketManager::create() {
  // 用非阻塞单调时钟定时器，避免系统墙钟调整改变扫描节奏。
  auto fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
  // 无法取得描述符时管理器不能提供周期事件。
  if (fd < 0) {
    XLOGF(ERR, "Failed to create timer fd, errno {}", errno);
    // 返回空指针，由 IBManager 初始化路径检查。
    return {};
  }

  // 首次触发和后续间隔均为二百毫秒，超期检测按轮次执行。
  itimerspec spec{{0, 200000000}, {0, 200000000}};
  // 使用相对时间启动周期定时器。
  auto ret = timerfd_settime(fd, 0, &spec, nullptr);
  // 已创建但无法启动的定时器不能支撑扫描，当前按致命错误处理。
  XLOGF_IF(FATAL, ret != 0, "timerfd_settime failed, errno {}", errno);
  // 由共享管理器接管描述符，供事件循环和登记连接引用。
  return std::make_shared<IBSocketManager>(fd);
}

// 管理器停机时给已提交的关闭请求一段有限的自然完成时间。
void IBSocketManager::stopAndJoin() {
  // 停机等待预算为五百毫秒，独立于单连接排空配置。
  static constexpr auto kDrainTimeout = 500ms;
  XLOGF(INFO, "IBSocketManager::stopAndJoin");
  // 用单调时间确定本次停机等待的起点。
  auto begin = SteadyClock::now();
  // 只在总预算内重查排空集合。
  while (SteadyClock::now() < begin + kDrainTimeout) {
    // 在临时锁下读取数量，进入休眠前已经释放集合锁。
    if (auto draining = drainers_.lock()->size(); draining != 0) {
      XLOGF(INFO, "IBSocketManager wait {} sockets draining.", draining);
      // 让事件回调有机会移除已完成的连接，再复查集合。
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    } else {
      // 已无排空对象时提前结束等待。
      break;
    }
  }

  // 再次取得集合锁，避免清空过程中和回调同时修改集合。
  auto drainers = drainers_.lock();
  // 超过等待预算仍有对象时记录剩余数量。
  XLOGF_IF(CRITICAL, !drainers->empty(), "IBSocketManager {} sockets drain timeout", drainers->size());
  // 释放集合持有的全部强引用，不再逐连接等待完成。
  drainers->clear();
  XLOGF(INFO, "IBSocketManager stopped!");
}

// 接收 IBManager 移交的套接字，并限制后台排空对象的数量。
void IBSocketManager::close(IBSocket::Ptr socket) {
  // 空所有权无需创建处理器。
  if (UNLIKELY(!socket)) {
    return;
  }

  // 读取当前容量配置，供两次接纳检查使用。
  auto maxDraining = IBManager::instance().config().max_draining_sockets();
  // 已超过配置量的一倍半时提前拒绝，避免额外的关闭投递和查询。
  if (drainers_.lock()->size() > maxDraining * 3 / 2) {
    XLOGF(WARN, "IBSocket {} force-closed without drain, draining sockets exceeded limit.", socket->describe());
    // 不再保留传入的唯一指针，返回时由析构直接清理。
    return;
  }

  // 创建期间保持管理器存活，排空对象内部只保留弱引用。
  auto manager = shared_from_this();
  // 转移套接字前先取出该连接的排空等待时长。
  auto timeout = socket->config_.drain_timeout();
  // 尝试发送关闭消息并核对 QP 状态，失败时已释放套接字。
  auto drainer = IBSocket::Drainer::create(std::move(socket), manager);
  // 只有值得继续等待的连接才加入管理器。
  if (drainer) {
    {
      // 加锁串行化容量复查和插入，防止并发关闭同时通过快照检查。
      auto guard = drainers_.lock();
      // 构造处理器期间其他连接可能已占用余量，因此再次核对。
      if (guard->size() > maxDraining * 3 / 2) {
        XLOGF(WARN, "IBSocket {} force-closed without drain, draining sockets exceeded limit.", drainer->describe());
        // 未加入管理器的排空对象随返回释放。
        return;
      }
      // 集合持有强引用，保证异步等待期间套接字仍然存在。
      guard->insert(drainer);
    }
    // 释放集合锁后单独写入截止时间索引，弱引用不延长正常关闭的寿命。
    deadlines_.lock()->emplace(SteadyClock::now() + timeout, drainer);
    // 由 IBManager 的事件循环接替 Transport 监听完成通道，此处未检查注册结果。
    IBManager::instance().eventLoop_->add(drainer, (EPOLLIN | EPOLLOUT | EPOLLET));
  }
}

// 每次定时唤醒先回收排空连接，再检查带期限的单边操作。
void IBSocketManager::handleEvents(uint32_t /* events */) {
  // 用临时缓冲读取定时器累计的到期计数。
  std::array<char, 64> buf;
  // 读取消费事件，不按错过的周期次数重复扫描。
  while (true) {
    // 非阻塞读取使本次定时就绪状态得到消费。
    auto readed = ::read(timer_, buf.data(), buf.size());
    // 短读或出错都结束读取，接下来仍执行本轮维护。
    if (readed < (int)buf.size()) {
      break;
    }
  }

  XLOGF(DBG, "IBSocketManager handleEvents running");

  // 重新读取容量上限，以便运行时缩小上限后回收多余连接。
  auto maxDraining = IBManager::instance().config().max_draining_sockets();
  // 本轮所有期限比较共用同一单调时刻。
  auto now = SteadyClock::now();

  // 暂存待移除对象的强引用，把解除监听推迟到索引解锁后。
  std::vector<IBSocket::Drainer::Ptr> victims;

  {
    // 先取得活动集合大小快照，不与期限表同时持锁。
    auto currentSize = drainers_.lock()->size();
    // 独占期限索引，避免并发新增连接干扰迭代和删除。
    auto guard = deadlines_.lock();

    // FIFO eviction: if over capacity, collect oldest drainers
    // 从最早截止的记录开始，超额淘汰后可沿同一迭代器继续。
    auto it = guard->begin();
    // 超过目标容量时逐项取出，直到估计数量达标或索引耗尽。
    while (currentSize > maxDraining && it != guard->end()) {
      // 尝试提升弱引用，已经正常结束的连接可能只留下索引项。
      auto drainer = std::dynamic_pointer_cast<IBSocket::Drainer>(it->second.lock());
      // 只有仍能取得对象时才计为一项实际淘汰。
      if (drainer) {
        // 将对象保留到锁外统一移除。
        victims.push_back(std::move(drainer));
        // 只调整本轮估计值，真实集合稍后再变更。
        --currentSize;
      }
      // 无论引用是否有效均删除已检查项，并取得下一项。
      it = guard->erase(it);
    }

    // Timeout eviction: collect expired drainers
    // 继续收集已到截止时间的连接，遇到未来时间即可停止。
    while (it != guard->end() && it->first <= now) {
      // 正常完成时不会同步删除期限记录，因此仍需检查弱引用。
      auto drainer = std::dynamic_pointer_cast<IBSocket::Drainer>(it->second.lock());
      // 已经释放的对象无需再次解除监听。
      if (drainer) {
        // 保存仍存活的超时对象，避免在索引锁内执行回收。
        victims.push_back(std::move(drainer));
      }
      // 清除已过期条目，避免后续轮次重复检查。
      it = guard->erase(it);
    }
  }

  // Batch force-close outside the deadlines_ lock
  // 释放期限表锁后再逐个访问事件循环和排空集合。
  for (auto &drainer : victims) {
    XLOGF(WARN, "IBSocket {} force-closed (drain eviction).", drainer->describe());
    // 先停止后续完成通道通知，避免继续等待关闭。
    IBManager::instance().eventLoop_->remove(drainer.get());
    // 从活动集合移除，临时数组仍保留本轮回收需要的引用。
    remove(drainer);
  }

  // Sweep sockets with timed RDMA posts: force the QP to ERROR when an in-flight post has
  // passed its deadline (see RDMAReqBatch::post timeout). Sockets unregister themselves in
  // ~IBSocket, so the raw pointers are valid while timedPostSockets_ is locked.
  {
    // 持有登记锁遍历套接字，析构必须在同一把锁上完成注销。
    auto guard = timedPostSockets_.lock();
    // 即使当前链表已空，登记的套接字也会保留到析构。
    for (auto *socket : *guard) {
      // 由全局登记锁进入单连接锁，登记和注销路径避免反向嵌套。
      socket->checkTimedPosts(now);
    }
  }
}

}  // namespace hf3fs::net
