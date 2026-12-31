#include "common/net/ib/IBConnect.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/IPAddressV4.h>
#include <folly/IPAddressV6.h>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/Range.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <infiniband/verbs.h>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/net/Client.h"
#include "common/net/ib/IBConnectService.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/IBSocket.h"
#include "common/serde/ClientContext.h"
#include "common/utils/Address.h"
#include "common/utils/Duration.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/RobinHood.h"
#include "common/utils/SysResource.h"
#include "common/utils/UtcTime.h"

#ifdef NDEBUG
#define INJECT_DELAY()
#define INJECT_CONNECTION_LOST()
#else
#define INJECT_DELAY()                                               \
  do {                                                               \
    if (IBConnectService::delayMs() != 0) {                          \
      auto delay = folly::Random::rand32(delayMs());                 \
      co_await folly::coro::sleep(std::chrono::milliseconds(delay)); \
    }                                                                \
  } while (0)
#define INJECT_CONNECTION_LOST()                           \
  do {                                                     \
    if (IBConnectService::connectionLost()) {              \
      XLOGF(WARN, "Inject connection lost");               \
      co_return hf3fs::makeError(RPCCode::kConnectFailed); \
    }                                                      \
  } while (0)
#endif

// 正值检查只记错误日志，遇到零仍会继续执行后面的容量计算。
#define CHECK_CONFIG_POSITIVE(v)                                                 \
  do {                                                                           \
    if ((v) <= 0) {                                                              \
      XLOGF(ERR, "IBSocket {} invalid config, " #v " {} <= 0", describe(), (v)); \
    }                                                                            \
  } while (0)

// 上限检查一旦越界就从配置校验函数返回失败。
#define CHECK_CONFIG_LE(v1, v2)                                                                   \
  do {                                                                                            \
    if ((v1) > (v2)) {                                                                            \
      XLOGF(ERR, "IBSocket {} invalid config, " #v1 " {} > " #v2 " {}.", describe(), (v1), (v2)); \
      return -1;                                                                                  \
    }                                                                                             \
  } while (0)

namespace hf3fs::net {

namespace {
// 统计尚未退出的客户端建连尝试，首包完成等待在外层另计。
monitor::CountRecorder connecting("common.ib.connecting", {}, false);
// 服务端只在进入套接字接入函数后计入并发数。
monitor::CountRecorder accepting("common.ib.accepting", {}, false);
// 失败标签取自客户端退出时尚未完成的阶段。
monitor::CountRecorder connectFailed("common.ib.connect_failed");
// 记录套接字接入失败，限流拒绝发生在这一步之前。
monitor::CountRecorder acceptedFailed("common.ib.accept_failed");
// 区分存量连接名额不足和握手并发过高。
monitor::CountRecorder acceptRejectedByConnLimit("common.ib.accept_rejected_conn_limit");
// 统计并发等待前预算用尽或等待未取得令牌的请求。
monitor::CountRecorder acceptRejectedByConcurrency("common.ib.accept_rejected_concurrency");

// 从尝试开始计到返回，失败也计入总耗时。
monitor::LatencyRecorder connectLatency("common.ib.connect_latency");
// 接入耗时覆盖本地准备接收路径的过程。
monitor::LatencyRecorder acceptLatency("common.ib.accept_latency");

// Per-stage latency for connect
// 查询耗时同时记录缓存命中和成功远程查询。
monitor::LatencyRecorder connectQueryLatency("common.ib.connect_query_latency");
// 客户端本地准备阶段计到 QP 初始化成功。
monitor::LatencyRecorder connectSetupLatency("common.ib.connect_setup_latency");
// 从构造本端信息计到收到成功的连接应答。
monitor::LatencyRecorder connectRpcLatency("common.ib.connect_rpc_latency");
// 就绪阶段采样截止于投递首包，不含完成事件等待。
monitor::LatencyRecorder connectReadyLatency("common.ib.connect_ready_latency");

// 将一次客户端尝试的统计生命周期绑定到协程作用域。
struct ConnectAttemptStats {
  // 构造时计入在途尝试，后续任何早退都由析构配平。
  ConnectAttemptStats() { connecting.addSample(1); }

  // 成功或失败退出时统一结算，避免各分支重复记账。
  ~ConnectAttemptStats() {
    // 结束本次在途计数。
    connecting.addSample(-1);
    // 使用单调时钟计算本次尝试的总耗时。
    connectLatency.addSample(SteadyClock::now() - begin);
    // 只有首包投递成功才清空阶段指针。
    if (stage) {
      // 以最后进入的阶段标记失败，区分查询、选路和 QP 操作。
      connectFailed.addSample(1, {{monitor::TagKey::kTag, stage}});
    }
  }

  // 多地址单路径建连从这里起算剩余预算，并行候选沿用连接管理器给出的截止点。
  SteadyTime begin = SteadyClock::now();
  // 初始化检查失败保留初始标签，后续通过引用更新。
  const char *stage = "init";
};
}  // namespace

/* IBConnectService */
// TCP 查询不依赖请求体，向客户端公布当前可选的设备端口。
CoTryTask<IBQueryRsp> IBConnectService::query(serde::CallContext &ctx, const IBQueryReq &req) {
  INJECT_DELAY();
  // 注册服务前应已初始化设备管理器，违反此前提会触发致命日志。
  XLOGF_IF(FATAL, !IBManager::initialized(), "IBDevice not initialized.");

  XLOGF(DBG, "IBConnectService::query get request from {}", ctx.peer());
  // 从实际承载请求的连接核实协议，避免从非 TCP 通道发起协商。
  if (!ctx.transport()->isTCP()) {
    XLOGF(ERR, "IBConnectService::query from a non TCP transport!");
    // 查询入口将传输类型错误报告为参数无效。
    co_return makeError(StatusCode::kInvalidArg);
  }

  // 先构造空应答，允许本轮没有活动设备。
  IBQueryRsp rsp;
  // 逐台收集设备信息，保留客户端回传时可校验的编号和名称。
  for (const auto &dev : IBDevice::all()) {
    // 每轮独立构造端口列表，避免混入前一设备的端口。
    IBDeviceInfo devInfo;
    // 服务端后续按编号查找设备。
    devInfo.dev = dev->id();
    // 名称用于客户端识别网卡和服务端复核目标。
    devInfo.dev_name = dev->name();
    // 检查该设备的每一个已登记端口。
    for (const auto &[portNum, port] : dev->ports()) {
      // 短暂持有属性读锁读取状态，设备更新路径在写锁下修改同一份属性。
      if (auto state = port.attr.rlock()->state; state != IBV_PORT_ACTIVE && state != IBV_PORT_ACTIVE_DEFER) {
        XLOGF(WARN, "Skip IBDevice {} port {}, state {}", dev->name(), portNum, static_cast<int>(state));
        // 当前端口不能接入时仍要检查同设备的其他端口。
        continue;
      }
      // 通过状态检查后才向应答追加端口记录。
      auto &portInfo = devInfo.ports.emplace_back();
      // 保留真实端口号，过滤后的列表下标不能用作目标端口。
      portInfo.port = portNum;
      // 重新取读锁读取链路层，与前面的状态读取之间可能发生更新。
      portInfo.link_layer = port.attr.rlock()->link_layer;
      // 按集合顺序枚举区域，客户端的有序求交依赖这一顺序。
      for (const auto &zone : port.zones) {
        // 将区域名称复制到应答，脱离设备对象也能序列化。
        portInfo.zones.push_back(zone);
      }
    }
    // 设备没有通过筛选的端口就无法形成候选。
    if (devInfo.ports.empty()) {
      XLOGF(WARN, "Skip IBDevice {}, no active ports", devInfo.dev_name);
      // 略过整台设备，继续寻找其他可用设备。
      continue;
    }
    // 把完整设备记录加入本次查询快照。
    rsp.devices.push_back(devInfo);
  }

  XLOGF(DBG, "IBConnectService::query return {}", rsp);

  // 将空列表与 RPC 错误区分开，由客户端判断是否可选路。
  co_return rsp;
}

// 接收客户端指定的目标端口，完成服务端接收准备后回送本端参数。
CoTryTask<IBConnectRsp> IBConnectService::connect(serde::CallContext &ctx, const IBConnectReq &req) {
  INJECT_DELAY();

  // 读取本次请求允许消耗的排队时间，后续等待并发令牌也计入。
  auto maxQueueTime = config_.ibconnect_max_queue_time();
  // 有时间戳时从 Processor 解包后写入的 UTC 微秒值起算，否则无法计入进入本函数前的排队时间。
  auto received =
      ctx.packet().timestamp ? UtcTime::fromMicroseconds(ctx.packet().timestamp->serverReceived) : UtcClock::now();
  // 非正时长关闭排队超时检查。
  if (maxQueueTime.count() > 0) {
    // 以同一 UTC 时基计算请求进入处理函数前已用的时间。
    auto queued = UtcClock::now() - received;
    // 已超过预算时无需再占用并发令牌或分配 QP。
    if (queued > maxQueueTime) {
      // 保留实际等待时间和限制值以说明拒绝原因。
      auto msg = fmt::format("IBConnect request rejected, queued {} > {}", queued, maxQueueTime);
      XLOGF(WARN, "{}", msg);
      // 入口超时报请求被拒，后面等待并发名额耗尽预算则报建连失败。
      co_return makeError(RPCCode::kRequestRefused, std::move(msg));
    }
  }

  // 设备查找依赖已完成的 IB 管理器初始化。
  XLOGF_IF(FATAL, !IBManager::initialized(), "IBDevice not initialized.");

  XLOGF(DBG,
        "IBConnectService::connect get request from {}, target device {}:{}",
        ctx.peer(),
        req.target_devname,
        req.target_port);
  // 接入必须来自 TCP，后面还要读取该连接的对端地址。
  if (!ctx.transport()->isTCP()) {
    XLOGF(ERR, "IBConnectService::connect from a non TCP transport!");
    // 连接入口把错误的传输类型报告为配置错误。
    co_return makeError(StatusCode::kInvalidConfig);
  }

  // 此快照决定本次是否申请和归还令牌，等待期间信号量容量仍可热调。
  auto maxConcurrent = config_.max_concurrent_accepts();
  // 仅正值启用并发限制，关闭时不取得也不归还令牌。
  if (maxConcurrent > 0) {
    // 区分成功获得令牌和限时等待失败。
    bool acquired;
    // 开启排队预算时，信号量只能使用尚未耗尽的部分。
    if (maxQueueTime.count() > 0) {
      // 再扣除入口检查以来的耗时，避免重新获得完整预算。
      auto remaining = maxQueueTime - (UtcClock::now() - received);
      // 即使入口恰好未超限，此时也可能没有等待时间。
      if (remaining.count() <= 0) {
        // 将预算耗尽计入并发拒绝。
        acceptRejectedByConcurrency.addSample(1);
        // 此处尚未取得令牌，直接退出不会漏还。
        co_return makeError(RPCCode::kConnectFailed, "too many concurrent accepts");
      }
      // 有空闲令牌就立即取得，否则限时等待，超时与授予并发时以实际等待结果为准。
      acquired = co_await acceptSem_.co_try_wait_for(remaining);
    } else {
      // 未设置时间上限时一直等到取得令牌。
      co_await acceptSem_.co_wait();
      // 无时限等待正常返回即持有一个名额。
      acquired = true;
    }
    // 等待失败时不能进入下方的令牌归还作用域。
    if (!acquired) {
      XLOGF(WARN, "IBConnectService::connect rejected: accept concurrency limit reached (max {})", maxConcurrent);
      // 单独记录排队等待未成功的拒绝。
      acceptRejectedByConcurrency.addSample(1);
      // 告知客户端本轮接入失败，此时尚未预占连接。
      co_return makeError(RPCCode::kConnectFailed, "too many concurrent accepts");
    }
  }
  // 从此处起成功返回及各个早退分支都要配平本次等待。
  auto acceptSemGuard = folly::makeGuard([this, maxConcurrent]() {
    // 按进入时的配置判断是否确实持有令牌。
    if (maxConcurrent > 0) {
      // 归还令牌，若刚缩容则先抵扣尚未收回的额度。
      acceptSem_.signal();
    }
  });

  // Atomically reserve a connection slot before the accept work. A load/check
  // followed by a later increment allows concurrent requests to exceed maxConn.
  // 上限同时覆盖接入中的预留和仍存活的套接字，零只关闭拒绝判断。
  auto maxConn = config_.max_accepted_connections();
  // 用原子加一返回的旧值判断名额归属，避免并发请求同时看到余量。
  auto previousCount = connectionCount_->fetch_add(1, std::memory_order_acq_rel);
  // 旧值已达上限说明刚预占的是超额名额。
  if (maxConn > 0 && previousCount >= static_cast<int64_t>(maxConn)) {
    // 回滚本次加一，不能扣掉其他接入请求的预留。
    connectionCount_->fetch_sub(1, std::memory_order_acq_rel);
    XLOGF(WARN, "IBConnectService::connect rejected: connection count {} >= max {}", previousCount, maxConn);
    // 将存量超限单独计数。
    acceptRejectedByConnLimit.addSample(1);
    // 若此前取得了并发令牌，退出时仍由守卫归还。
    co_return makeError(RPCCode::kConnectFailed, "too many connections");
  }
  // 在套接字接管前，设备或端口查找失败都由守卫撤销预占。
  auto connectionReservation = folly::makeGuard([this] { connectionCount_->fetch_sub(1, std::memory_order_acq_rel); });

  // 按查询时公布的目标编号查本机设备。
  auto dev = IBDevice::get(req.target_dev);
  // 即使编号仍存在，也要核对名称以识别过期映射。
  if (!dev || dev->name() != req.target_devname) {
    XLOGF(ERR, "IBConnectService can't find device {} {}:{}", req.target_dev, req.target_devname, req.target_port);
    // 让客户端丢弃可能已过时的设备快照。
    co_return makeError(RPCCode::kIBDeviceNotFound);
  }
  // 原生 IB 没有可用于推断网络区域的对端 GID。
  std::optional<ibv_gid> peerGid;
  // 仅从 RoCE 地址分支提取客户端实际使用的地址。
  if (auto *roceInfo = std::get_if<IBConnectRoCEInfo>(&req.linklayer)) {
    // 保留地址副本，供显式区域无法选中 GID 时推断。
    peerGid = roceInfo->gid;
  }
  // Prefer the zone the client negotiated & reported; openPort falls back to
  // inferring the zone from the peer GID when this one is unusable/empty.
  // 重查目标端口，只有 RoCE 才依次尝试指定区域、对端 GID 推断和默认 GID。
  auto port = dev->openPort(req.target_port, req.zone, peerGid);
  // 打开失败时尚无套接字接管名额。
  if (port.hasError()) {
    XLOGF(CRITICAL,
          "IBConnectService::connect failed to open {}:{}, result {}",
          dev->name(),
          req.target_port,
          port.error());
    // 即使 openPort 报设备失效或端口不存在，对外也统一返回 kIBOpenPortFailed。
    co_return makeError(RPCCode::kIBOpenPortFailed);
  }

  // 把端口和共享计数交给新套接字，之后析构会扣减一次。
  auto ibsocket = std::make_unique<IBSocket>(config_, std::move(*port), connectionCount_);
  // IBSocket owns the reservation now and releases it in its destructor.
  // 撤销临时回滚，避免后续接入失败时重复扣减。
  connectionReservation.dismiss();
  // 用 TCP 对端地址、客户端参数及当前首包超时配置准备接收路径。
  if (auto result = ibsocket->accept(ctx.transport()->peerIP(), req, acceptTimeout_()); result.hasError()) {
    XLOGF(ERR,
          "IBConnectService::connect failed to accept from {}, error {}",
          ctx.transport()->peerIP().str(),
          result.error());
    // 保留接入错误返回，局部套接字随之析构。
    co_return makeError(result.error());
  }
  // 在移交所有权前提取已建立的服务端 QP 和端口地址。
  auto info = ibsocket->getConnectInfo();
  // 提取失败则不向监听器交付半成品。
  CO_RETURN_ON_ERROR(info);

  // Listener::acceptRDMA 登记失败也会正常返回，下面仍用已复制的 QP 参数构造成功应答。
  accept_(std::move(ibsocket));

  // 返回独立的参数副本，客户端仍需通过 RDMA 发送首包。
  co_return IBConnectInfo(*info);
}

/* IBSocket */
// 这份纯编号的配对描述未参与下方选路，实际候选使用查询应答的 Match。
struct MatchedDevice {
  // 远端设备编号与本地编号分属不同主机。
  uint8_t remote;
  // 与远端编号共同定位目标端口。
  uint8_t remotePort;
  // 本地设备只保留编号，不持有设备对象。
  uint8_t local;
  // 本地端口号用于区分同一设备的不同出口。
  uint8_t localPort;
  // 可选的两端共有网络区域。
  std::string zone;

  // 输出以设备编号表示的配对信息。
  std::string describe() const {
    // 空区域时仅展示两端的设备和端口。
    if (zone.empty()) {
      return fmt::format("{{local {}:{} remote {}:{}}}", local, localPort, remote, remotePort);
    } else {
      return fmt::format("{{local {}:{}, remote {}:{}, zone {}}}", local, localPort, remote, remotePort, zone);
    }
  }
};

// 为当前端口对计算共有区域，同时检查本地活动状态和链路兼容性。
static bool checkDeviceMatch(const IBDeviceInfo::PortInfo &remotePort,
                             const IBDevice &local,
                             const IBDevice::Port &localPort,
                             int8_t localPortNum,
                             std::set<std::string> &zones) {
  // 远端按集合顺序发送区域，本地也是有序集合，可直接求交。
  std::set_intersection(remotePort.zones.begin(),
                        remotePort.zones.end(),
                        localPort.zones.begin(),
                        localPort.zones.end(),
                        // 把所有共有区域写入调用方为本轮创建的集合。
                        std::inserter(zones, zones.begin()));

  // 在同一个属性读锁下检查状态与链路类型，阻止端口更新穿插其中。
  auto attr = localPort.attr.rlock();
  // 本地只接受与查询端相同的两种活动状态。
  if (attr->state != IBV_PORT_ACTIVE && attr->state != IBV_PORT_ACTIVE_DEFER) {
    XLOGF(WARN, "Skip inactive port {}:{}", local.name(), localPortNum);
    // 当前本地端口不可选，返回时释放读锁。
    return false;
  }
  // 原生 IB 的 LID 与 RoCE 的 GID 无法互作目的地址。
  if (attr->link_layer != remotePort.link_layer) {
    XLOGF(WARN,
          "Skip port {}:{}, linklayer {} != {}",
          local.name(),
          localPortNum,
          fmt::ibvLinklayerName(remotePort.link_layer),
          fmt::ibvLinklayerName(attr->link_layer));
    // 拒绝链路类型不一致的组合，即使区域相同也不例外。
    return false;
  }
  // 区域交集是否必须非空由外层匹配策略决定。
  return true;
}

// 枚举远端和本地的端口组合，将兼容候选按链路分别收集。
void IBQueryRsp::findMatchDevices(const std::string &describe,
                                  std::vector<IBQueryRsp::Match> &ibMatches,
                                  std::vector<IBQueryRsp::Match> &roceMatches,
                                  bool checkZone) {
  // 只搜索服务端在这份快照中公布的设备。
  for (const auto &remote : devices) {
    // 同一设备的不同端口可能属于不同区域。
    for (const auto &remotePort : remote.ports) {
      // 无法构造对应地址变体的远端链路不参与配对。
      if (remotePort.link_layer != IBV_LINK_LAYER_INFINIBAND && remotePort.link_layer != IBV_LINK_LAYER_ETHERNET) {
        XLOGF(WARN, "Skip remote port {}:{} with invalid linklayer", remote.dev_name, remotePort.port);
        // 跳过该端口的全部本地组合。
        continue;
      }
      // 对每个有效远端端口重新考察全部本地设备。
      for (const auto &local : IBDevice::all()) {
        // 逐端口比较，允许同一远端形成多个本地候选。
        for (const auto &[localPortNum, localPort] : local->ports()) {
          // 每对端口单独求交，不能沿用上一对的区域。
          std::set<std::string> zones;
          // 本地设备和端口号用于定位不兼容的组合。
          if (!checkDeviceMatch(remotePort, *local, localPort, localPortNum, zones)) {
            // 状态或链路不符时继续尝试下一个本地端口。
            continue;
          }
          // 严格轮次要求至少共享一个网络区域。
          if (checkZone && zones.empty()) {
            // 缺少交集的组合只能在允许放宽区域时入选。
            continue;
          }
          // 将已通过筛选的两端信息封装为可独立复制的候选。
          IBQueryRsp::Match match;
          // 保存连接请求要回传的设备编号。
          match.remoteDev = remote.dev;
          // 一并保留服务端复核所需的名称。
          match.remoteDevName = remote.dev_name;
          // 目标端口取自远端应答。
          match.remotePort = remotePort.port;
          // 持有本地设备以供选中后调用开端口接口。
          match.localDev = local;
          // 记录本地出口，避免重新遍历设备。
          match.localPort = localPortNum;
          // 取共有区域中字典序最小的一项，放宽检查后无交集则留空。
          match.zone = zones.empty() ? "" : *zones.begin();
          // 再次在读锁下取得链路类型，决定放入哪个候选列表。
          if (localPort.attr.rlock()->link_layer == IBV_LINK_LAYER_INFINIBAND) {
            // 原生 IB 独立收集以支持优先使用该链路的配置。
            ibMatches.push_back(match);
          } else {
            // 其余已通过链路匹配的组合归入 RoCE。
            roceMatches.push_back(match);
          }
          XLOGF(DBG, "IBSocket {} find match devices {}", describe, match.describe());
        }
      }
    }
  }
}

// 为只需要一条路径的调用方复用多候选排序规则。
Result<IBQueryRsp::Match> IBQueryRsp::selectDevice(const std::string &describe,
                                                   uint64_t base,
                                                   uint32_t slot,
                                                   const std::function<bool(uint64_t nicId)> &suppressed) {
  // 限定只取一个结果且不传排除路径，兼容候选不会被全部过滤。
  auto matches = selectDevices(describe, base, slot, 1, suppressed);
  // 无设备或没有兼容组合时直接传递选路错误。
  RETURN_ON_ERROR(matches);
  // 移出唯一候选，使其持有的设备在临时列表销毁后仍有效。
  return std::move(matches->front());
}

// 为连接池槽位选择一条或多条路径，先限定候选范围，再按健康和占用情况排序。
Result<std::vector<IBQueryRsp::Match>> IBQueryRsp::selectDevices(const std::string &describe,
                                                                 uint64_t base,
                                                                 uint32_t slot,
                                                                 size_t maxMatches,
                                                                 const std::function<bool(uint64_t nicId)> &suppressed,
                                                                 RDMAPathPreference preference,
                                                                 std::span<const RDMAPath> excludedPaths) {
  // 调用方不需要候选时无需检查对端设备。
  if (maxMatches == 0) {
    // 零配额返回成功的空列表。
    return std::vector<Match>{};
  }
  // 查询成功也可能没有一台设备具备活动端口。
  if (devices.empty()) {
    XLOGF(ERR, "IBSocket {} peer doesn't have active port", describe);
    // 报告设备缺失，让建连方淘汰该缓存。
    return makeError(RPCCode::kIBDeviceNotFound, fmt::format("IBSocket {} peer doesn't have active port", describe));
  }

  // 拆出本地避让、远端偏好和连接池已占用的远端列表。
  const auto &[avoidLocalNic, preferredRemoteNic, occupiedRemoteNics] = preference;
  // 先要求区域相交，仅在这一轮没有兼容组合时考虑放宽。
  for (auto checkZone : {true, false}) {
    // 第二轮开始前检查是否允许忽略区域限制。
    if (!checkZone) {
      // 配置禁止未知区域时不能跨区域继续匹配。
      if (!IBManager::instance().config().allow_unknown_zone()) {
        // 结束两轮搜索，走统一的无匹配错误出口。
        break;
      } else {
        XLOGF(WARN, "IBSocket {} can't select device by zone, fallback to any zone.", describe);
      }
    }

    // 每轮重建原生 IB 候选，避免混入前轮结果。
    std::vector<Match> ibMatches;
    // 单独保存 RoCE 组合以便配置选择。
    std::vector<Match> roceMatches;
    // 按本轮区域约束枚举全部链路兼容的端口对。
    findMatchDevices(describe, ibMatches, roceMatches, checkZone);

    // 准备允许混用两类链路时的候选序列。
    std::vector<Match> allMatches;
    // 先放入原生 IB，首次出现顺序影响后面的远端轮转。
    allMatches.insert(allMatches.end(), ibMatches.begin(), ibMatches.end());
    // 再追加 RoCE，保留各自列表内部顺序。
    allMatches.insert(allMatches.end(), roceMatches.begin(), roceMatches.end());
    // 当前区域策略下连一对兼容端口也没有。
    if (allMatches.empty()) {
      // 进入下一轮或在策略耗尽后报告错误。
      continue;
    }
    // 启用原生 IB 优先且存在匹配时只在该子集内选择，后面排除路径也不会切回 RoCE。
    auto &matches = (!ibMatches.empty() && IBManager::instance().config().prefer_ibdevice()) ? ibMatches : allMatches;

    // Group by remote NIC and rotate to the slot's target before ordering by health.
    // 用顺序表保存远端首次出现顺序，不依赖哈希表遍历次序。
    std::vector<uint64_t> nics;
    // 同一远端下保留所有匹配的本地出口，实际连通性要等首包完成才能判断。
    std::unordered_map<uint64_t, std::vector<const Match *>> byRemoteNic;
    // 每个候选按远端名称和端口归组。
    for (const auto &match : matches) {
      // 同一远端经不同本地出口访问时共享标识。
      auto nic = match.remoteNicId();
      // 首次遇到该标识时创建空组。
      auto &group = byRemoteNic[nic];
      // 只在首个组合到来时建立轮转位置。
      if (group.empty()) {
        // 每个远端只占一个位置，避免本地组合多的远端获得更多槽位。
        nics.push_back(nic);
      }
      // 留下原候选地址，稍后在组内挑选本地出口。
      group.push_back(&match);
    }
    // 用端点稳定偏移加槽号确定起点，按远端数量循环分布。
    std::rotate(nics.begin(), nics.begin() + (base + slot) % nics.size(), nics.end());
    // 未提供抑制回调时整个序列视作健康。
    auto healthyEnd = nics.end();
    // 有健康信息时才重新分区。
    if (suppressed) {
      // 未被抑制的远端排在前面，两区内部保留轮转顺序。
      healthyEnd = std::stable_partition(nics.begin(), nics.end(), [&](uint64_t nic) { return !suppressed(nic); });
    }
    // 尝试恢复调用方指定的远端偏好。
    if (preferredRemoteNic) {
      // 只在当前链路和区域策略允许的列表内查找。
      auto preferred = std::find(nics.begin(), nics.end(), *preferredRemoteNic);
      // 偏好目标已不在列表中时保持现状。
      if (preferred != nics.end()) {
        // 被抑制的偏好目标最多提前到受抑制分区首位。
        auto first = preferred < healthyEnd ? nics.begin() : healthyEnd;
        // 只旋转到目标为止的前缀，其他网卡相对顺序不变。
        std::rotate(first, preferred, preferred + 1);
      }
    }
    // 在每个健康等级内部再区分连接池是否已有该远端。
    auto prioritizeUnusedNics = [&](auto first, auto last) {
      // 未提供占用列表时全部按未占用处理。
      if (occupiedRemoteNics.empty()) {
        // 返回区间尾作为未占用段的右开边界。
        return last;
      }
      // 稳定分区使同等占用条件下仍保留先前的偏好。
      return std::stable_partition(first, last, [&](uint64_t nic) {
        // 仅当已有连接没有覆盖该标识时才排在前段。
        return std::ranges::find(occupiedRemoteNics, nic) == occupiedRemoteNics.end();
      });
    };
    // 划分健康远端的未占用段和复用段。
    auto unusedHealthyEnd = prioritizeUnusedNics(nics.begin(), healthyEnd);
    // 受抑制远端单独划分，防止越过健康远端。
    auto unusedSuppressedEnd = prioritizeUnusedNics(healthyEnd, nics.end());

    // 累积本次已选路径，和调用方已有连接的占用列表分开判断。
    std::vector<Match> selected;
    // 从指定远端区间挑一个组合，允许额外避让一个本地端口。
    auto pick = [&](auto first, auto last, std::optional<uint64_t> avoid) -> const Match * {
      // 后续候选以首条路径的设备为参照，首轮没有设备约束。
      const auto *firstDevice = selected.empty() ? nullptr : selected.front().localDev.get();
      // 空指针表示整个区间暂时没有合格组合。
      const Match *best = nullptr;
      // 两项都为真对应复用远端且与首选同设备的最低偏好。
      std::pair bestRank{true, true};
      // 依次考察该区间内每个远端的本地出口。
      for (auto it = first; it != last; ++it) {
        // 取回分组时保存的候选指针，组内至少有一项。
        const auto &group = byRemoteNic.at(*it);
        // 把本轮已选数量计入起点，使后续选择在组内继续轮转。
        auto start = (base + slot + selected.size()) % group.size();
        // 判断本次返回列表是否已覆盖该远端，允许必要时重复。
        auto remoteUsed = std::ranges::any_of(selected, [&](const Match &match) { return match.remoteNicId() == *it; });
        // 最多扫描一圈，起点之前的组合也有机会被选中。
        for (size_t offset = 0; offset < group.size(); ++offset) {
          // 取模将越过末尾的下标绕回组首。
          auto *match = group[(start + offset) % group.size()];
          // 本地去重按端口而非整台设备判断。
          auto localNic = match->localNicId();
          // 跳过要求避让的本地端口和历史失败的精确端口对。
          if (avoid == localNic || std::ranges::find(excludedPaths, RDMAPath{localNic, *it}) != excludedPaths.end() ||
              // 同一批结果绝不重复使用本地端口。
              std::ranges::any_of(selected, [&](const Match &other) { return other.localNicId() == localNic; })) {
            // 当前组合不可选，继续检查同一远端的其他出口。
            continue;
          }
          // 即使端口号不同，也要判断是否仍共用首选设备。
          auto sameLocalDevice = match->localDev.get() == firstDevice;
          // 新远端且本地设备也分散时已达到本区间最优条件。
          if (!remoteUsed && !sameLocalDevice) {
            // 同等最优时采用轮转顺序中首先遇到的组合。
            return match;
          }
          // Cover a new remote NIC first, then prefer a different local device.
          // 布尔对按字典序比较，先看远端复用，再看本地设备复用。
          auto rank = std::pair{remoteUsed, sameLocalDevice};
          // 仅严格更优时替换，平分时保留先遇到的候选。
          if (!best || rank < bestRank) {
            // 记录可在没有理想组合时使用的路径。
            best = match;
            // 同步更新后续比较所用的等级。
            bestRank = rank;
          }
        }
      }
      // 一圈后交回最优备选，全部被过滤则返回空指针。
      return best;
    };

    // 在同一占用区间内先遵循本地避让偏好。
    auto pickFromRange = [&](auto first, auto last) {
      // 首次搜索保持调用方给出的本地端口约束。
      auto *match = pick(first, last, avoidLocalNic);
      // 只有尚未选出任何路径时才放宽本地避让。
      if (!match && selected.empty() && avoidLocalNic) {
        // Reuse a local port when needed to reach a preferred remote NIC.
        // 重查当前区间，历史失败和本批本地去重仍然生效。
        match = pick(first, last, std::nullopt);
      }
      // 将候选或空指针交给上层决定是否换区间。
      return match;
    };
    // 同一健康等级内先覆盖已有连接未用到的远端。
    auto pickInTier = [&](auto first, auto unusedEnd, auto last) {
      // 尝试未占用的前半段，包括必要时放宽本地避让。
      if (auto *match = pickFromRange(first, unusedEnd)) {
        // 选到路径后不再考察已占用段。
        return match;
      }
      // 没有空闲远端可用时允许复用已有远端。
      return pickFromRange(unusedEnd, last);
    };
    // 每轮至多补一条，达到调用方上限即停止。
    while (selected.size() < maxMatches) {
      // 每次优先搜索健康远端，先未占用再已占用。
      auto *match = pickInTier(nics.begin(), unusedHealthyEnd, healthyEnd);
      // 健康区没有可用组合才放宽健康条件。
      if (!match) {
        // 受抑制区同样先尝试未占用远端。
        match = pickInTier(healthyEnd, unusedSuppressedEnd, nics.end());
      }
      // 两个区间都没有符合硬约束的路径。
      if (!match) {
        // 保留已有结果，允许数量不足甚至为空。
        break;
      }
      XLOGF(DBG, "IBSocket {} use devices {}", describe, match->describe());
      // 复制选中组合，下一轮据此排除已用本地端口。
      selected.push_back(*match);
    }
    // 已有兼容组合就结束区域搜索，即使全部被排除也返回空列表，不再放宽区域。
    return selected;
  }

  XLOGF(ERR, "IBSocket {} can't find match device to connect.", describe);
  // 所有允许的区域策略都没有兼容端口对。
  return makeError(RPCCode::kIBDeviceNotFound, "No match device to connect");
}

// 双方在创建 QP 后提取对端配置接收路径所需的本端信息。
Result<IBConnectInfo> IBSocket::getConnectInfo() const {
  // 首次读取主机名后复用，读取失败仍可用占位名称握手。
  static auto hostname = SysResource::hostname().value_or("unknown");
  // 构造独立快照，避免把端口或 QP 指针传到对端。
  IBConnectInfo info;
  // 写入对端连接描述使用的主机名称。
  info.hostname = hostname;
  // 公开实际打开设备的进程内编号。
  info.dev = port_.dev()->id();
  // 设备名与端口号一起标识本条路径。
  info.dev_name = port_.dev()->name();
  // 采用打开后的端口号而非候选下标。
  info.port = port_.portNum();

  // 公布本地活动 MTU，供对端取双方较小值。
  info.mtu = port_.attr().active_mtu;
  // 从已创建的硬件队列对取得目的寻址所需的编号。
  info.qp_num = qp_->qp_num;
  // 原生 IB 使用子网内地址。
  if (port_.isInfiniband()) {
    // 把端口 LID 放入原生 IB 地址分支。
    info.linklayer = IBConnectIBInfo{port_.attr().lid};
  // 以太网端口需要通告 RoCEv2 全局地址。
  } else if (port_.isRoCE()) {
    // 只传实际选中的 GID，其索引仅在本机有效。
    info.linklayer = IBConnectRoCEInfo{port_.getRoCEv2Gid().first};
  } else {
    XLOGF(ERR, "IBSocket port {} unknown linklayer!", port_);
    // 未知链路无法构造对端地址，停止握手。
    return makeError(RPCCode::kIBOpenPortFailed);
  }
  // 返回可嵌入请求或应答的连接信息。
  return info;
}

// 双方在分配队列资源前检查打开时取得的端口快照。
Result<Void> IBSocket::checkPort() const {
  // 未绑定设备的端口不能继续读取属性。
  if (!port_) {
    XLOGF(ERR, "IBSocket port {} is not set", port_);
    // 用开端口失败向上层报告缺失的端口。
    return makeError(RPCCode::kIBOpenPortFailed);
  }
  // 仅 ACTIVE 或 ACTIVE_DEFER 满足活动条件。
  if (!port_.isActive()) {
    XLOGF(ERR, "IBSocket port {} is not valiable, state {}", port_, static_cast<int>(port_.attr().state));
    // 即使查询时可用，打开时不活动也要终止。
    return makeError(RPCCode::kIBOpenPortFailed);
  }
  // 只允许后续能配置地址向量的两种链路。
  if (!port_.isInfiniband() && !port_.isRoCE()) {
    XLOGF(ERR, "IBSocket port {} is not IB or RoCE", port_);
    // 拒绝无对应握手地址格式的端口。
    return makeError(RPCCode::kIBOpenPortFailed);
  }
  // 通过检查后才能继续验证设备容量。
  return Void{};
}

// 多个协程按具体协商地址共享最近一次查询错误日志的时间。
static folly::ConcurrentHashMap<Address, RelativeTime> lastLogErrorTime;

// 连接池回退探测直接查询远端，检查目标网卡是否重新出现在活动列表。
CoTryTask<bool> IBSocket::probeRemoteNic(serde::ClientContext &ctx,
                                         Duration timeout,
                                         IBSocketRuntime &runtime,
                                         uint64_t nic,
                                         AddressList endpoint) {
  // 为这次探测单独设置 RPC 选项。
  net::UserRequestOptions opts;
  // 采用调用方传入的剩余探测时长。
  opts.timeout = timeout;
  // 查询协议没有按网卡筛选的请求字段。
  IBQueryReq query;
  // 绕过本地缓存发送查询，避免用旧快照判定恢复。
  auto queryRsp = co_await IBConnect<>::query(ctx, query, &opts);
  // 查询失败无法判断网卡是否已恢复。
  if (queryRsp.hasError()) {
    // 本次不改缓存，预填协程可换下一个 TCP 地址继续探测。
    co_return makeError(std::move(queryRsp.error()));
  }

  // 未显式提供地址组时取上下文地址，统一转为 TCP 缓存键。
  endpoint = (endpoint.empty() ? ctx.addrs() : endpoint).tcp();
  // 接管应答，扫描结束后还要将完整快照移入缓存。
  auto rsp = std::move(*queryRsp);
  // 默认未找到，空设备列表也会得到假。
  bool found = false;
  // 逐设备读取名称以重建远端标识。
  for (const auto &dev : rsp.devices) {
    // 每个活动端口分别参与匹配。
    for (const auto &port : dev.ports) {
      // 使用与正常选路相同的网卡标识算法。
      if (rdmaNicId(dev.dev_name, port.port) == nic) {
        // 命中只证明查询可见，尚未验证 RDMA 通路。
        found = true;
        // 命中后无需再检查本设备的其余端口。
        break;
      }
    }
    // 将内层命中传递到设备循环。
    if (found) {
      // 停止扫描，但仍要更新缓存。
      break;
    }
  }
  // 按端点取得缓存分片互斥锁，与正常查询回填及失败删除互斥。
  runtime.queryCache.withLock(
      [&](auto &cache) {
        // 即使目标缺席也替换完整列表，并从本次写入起计算有效期。
        cache.insert_or_assign(endpoint, IBSocketRuntime::CachedQueryRsp{std::move(rsp), SteadyClock::now()});
      },
      endpoint);
  // 预填协程见真才解除降权并重试握手，见假则结束本轮查询，留待下轮再探。
  co_return found;
}

// 为同一运行时内的端点地址组保留稳定的选路起点。
uint64_t IBSocketRuntime::deviceSelectorBase(const AddressList &endpoint) {
  // TCP 协商地址组和对应 RDMA 地址组共用同一个键。
  auto key = endpoint.tcp();
  // 在同一分片锁内完成首次插入和赋值，其他线程不会读到中间值。
  return selectorBase.withLock(
      [&](SelectorBaseMap &map) -> uint64_t {
        // 已有映射直接复用，只有新键先以零占位。
        auto [iter, inserted] = map.try_emplace(key, 0);
        // 同一端点仅在首次出现时抽取偏移。
        if (inserted) {
          // 用随机起点分散不同客户端的首选远端。
          iter->second = folly::Random::rand64();
        }
        // 按值返回偏移，离开回调后释放分片锁。
        return iter->second;
      },
      key);
}

// 单路径和并行建连共用设备查询，按是否提供截止时间选择超时语义。
static CoTryTask<IBQueryRsp> queryDevicesImpl(serde::ClientContext &ctx,
                                              Duration timeout,
                                              std::optional<SteadyTime> deadline,
                                              IBSocketRuntime &runtime,
                                              const AddressList &endpoint,
                                              Duration cacheTtl) {
  // 取本次实际协商地址，区别于缓存使用的整个地址组。
  auto addr = ctx.addr();
  // 控制面查询必须使用 TCP，即使缓存可命中也先检查。
  if (!addr.isTCP()) {
    // 在发包前报告协商地址类型错误。
    co_return makeError(RPCCode::kInvalidAddr, "RDMA device query requires a TCP address");
  }
  // 查询计时从查缓存之前开始。
  auto begin = SteadyClock::now();
  // 仅在端点对应的分片锁内查表并复制，后续网络等待不占锁。
  auto cached = runtime.queryCache.withLock(
      [&](auto &cache) -> std::optional<IBQueryRsp> {
        // 用整个端点查找，允许多个协商地址共享设备快照。
        auto it = cache.find(endpoint);
        // 仅复用年龄严格小于有效期的记录，零有效期相当于禁用命中。
        if (it != cache.end() && SteadyClock::now() - it->second.cachedAt < cacheTtl) {
          // 返回副本，其他协程随后可安全删除或覆盖缓存项。
          return it->second.rsp;
        }
        // 缺失和过期都触发远程刷新。
        return std::nullopt;
      },
      endpoint);
  // 命中时不需要计算远程查询的剩余预算。
  if (cached) {
    // 记录本地查表和复制的开销。
    connectQueryLatency.addSample(SteadyClock::now() - begin);
    // 将独立快照交给选路方。
    co_return std::move(*cached);
  }

  // 有统一截止时间时重新计算本阶段可用时长。
  if (deadline) {
    // 扣除调用方此前步骤和本地查表已经消耗的时间。
    timeout = Duration(*deadline - SteadyClock::now());
    // 已无预算时不再排队发送查询。
    if (timeout <= Duration::zero()) {
      // 以建连超时结束，调用方尚未进入设备选择。
      co_return makeError(RPCCode::kConnectTimeout, "RDMA negotiation timeout before query");
    }
  }
  // 只为这一次控制面请求设置选项。
  UserRequestOptions opts;
  // 无统一截止时间时保留调用方给出的单次 RPC 时长。
  opts.timeout = timeout;
  // 多阶段共享预算时避免内部发送重试占用下一次尝试的时间。
  if (deadline) {
    // 显式关闭这次 RPC 的发送重试。
    opts.sendRetryTimes = 0;
  }
  // 在分片锁外挂起等待 TCP 查询，其他并发未命中也能发起查询。
  auto result = co_await IBConnect<>::query(ctx, IBQueryReq{}, &opts);
  // 失败应答不会写入设备缓存。
  if (result.hasError()) {
    // 用相对时钟计算距该地址上次记错的时间。
    auto now = RelativeTime::now();
    // 按地址做十秒日志节流，判断和写回是分开的并发操作。
    if (now - lastLogErrorTime[addr] >= 10_s) {
      XLOGF(ERR, "IBSocket failed to query {}, error {}, timeout {}", addr, result.error(), timeout);
      // 只有实际打印后才更新节流起点。
      lastLogErrorTime.insert_or_assign(addr, now);
    }
    // 日志被抑制也要把原错误传给连接管理器。
    co_return makeError(std::move(result.error()));
  }
  // 请求成功后重新取得缓存分片锁，不持锁跨越协程挂起点。
  runtime.queryCache.withLock(
      [&](auto &cache) {
        // 并发查询按回填顺序覆盖，较早发出的请求也可能最后写入并重置有效期。
        cache.insert_or_assign(endpoint, IBSocketRuntime::CachedQueryRsp{*result, SteadyClock::now()});
      },
      endpoint);
  // 成功未命中的耗时包含远端查询和本地回填。
  connectQueryLatency.addSample(SteadyClock::now() - begin);
  // 移交应答，调用者可在锁外独立筛选。
  co_return std::move(*result);
}

// 并行建连先共享一次设备查询，再由连接管理器为多个候选分别握手。
CoTryTask<IBQueryRsp> IBSocket::queryDevices(serde::ClientContext &ctx,
                                             SteadyTime deadline,
                                             IBSocketRuntime &runtime,
                                             const AddressList &endpoint,
                                             Duration cacheTtl) {
  // 本地管理器未初始化时不能枚举本地设备配对。
  if (!IBManager::initialized()) {
    XLOGF(CRITICAL, "IBDevice not initialized!");
    // 返回初始化错误，不向远端请求设备列表。
    co_return makeError(RPCCode::kIBDeviceNotInitialized);
  }
  // 用显式端点或上下文地址组生成统一的缓存键。
  auto key = (endpoint.empty() ? ctx.addrs() : endpoint).tcp();
  // 由绝对截止时间决定查询时长，零值仅占用相对时长参数。
  co_return co_await queryDevicesImpl(ctx, Duration::zero(), deadline, runtime, key, cacheTtl);
}

// 单路径入口负责查询、选路并投递首包，连接池随后另等就绪事件。
CoTryTask<void> IBSocket::connect(serde::ClientContext &ctx,
                                  Duration timeout,
                                  IBSocketRuntime &runtime,
                                  uint32_t slot,
                                  AddressList endpoint,
                                  bool *rdmaSetupStarted,
                                  Duration minTimeoutForPathFailure,
                                  RDMAConnectHistory *history,
                                  RDMAPathPreference preference,
                                  bool trackConnectRPCTimeouts) {
  // 调用者可选择是否跟踪协商地址和数据路径的失败边界。
  if (rdmaSetupStarted) {
    // 查询前的失败仍属于尚未开始 RDMA 设置的阶段。
    *rdmaSetupStarted = false;
  }
  // 从入口开始统计本次尝试并记录共享预算的起点。
  ConnectAttemptStats stats;
  // 设备管理器缺失时不能开始本地路径准备。
  if (!IBManager::initialized()) {
    XLOGF(CRITICAL, "IBDevice not initialized!");
    // 在查询之前结束本次尝试。
    co_return makeError(RPCCode::kIBDeviceNotInitialized);
  }

  // 统一使用 TCP 地址组索引缓存、槽位和健康记录。
  endpoint = (endpoint.empty() ? ctx.addrs() : endpoint).tcp();
  // Preserve the per-RPC timeout for legacy single-address connections.
  // 默认没有共享截止时间，单地址的两次 RPC 分别计时。
  std::optional<SteadyTime> deadline;
  // 地址组有多个候选时为当前协商地址限定一份预算。
  if (endpoint.size() > 1) {
    // 从入口计时，后续查询和连接都要扣除已用部分。
    deadline = stats.begin + timeout;
  }
  // 将查询或缓存访问期间的失败归入查询阶段。
  stats.stage = "query";
  // 使用本套接字配置的缓存有效期获取远端端口快照。
  auto query = co_await queryDevicesImpl(ctx, timeout, deadline, runtime, endpoint, config_.query_cache_ttl());
  // 查询错误直接返回，不将协商失败归咎于某块网卡。
  CO_RETURN_ON_ERROR(query);

  // 成功取得快照后才更新调用方的阶段标志。
  if (rdmaSetupStarted) {
    // 连接池据此避免把后续选路和握手失败记为地址故障。
    *rdmaSetupStarted = true;
  }
  // 接下来区分无匹配设备与查询失败。
  stats.stage = "select_device";
  // 同一端点重试沿用稳定偏移，槽号决定轮转位置。
  auto base = runtime.deviceSelectorBase(endpoint);
  // 读取共享远端故障记录的冷却时长。
  auto pathCooldown = config_.path_failover_cooldown();
  // 冷却期内只降低远端优先级，其他路径都不可选时仍可使用。
  auto permanentlySuppressed = [&](uint64_t nicId) { return runtime.isPathSuppressed(endpoint, nicId, pathCooldown); };
  // 只有提供历史、存在共享截止时间且允许跟踪时才记录临时超时。
  auto *timedOutNics = history && deadline && trackConnectRPCTimeouts ? &history->timedOutNics : nullptr;
  // 合并运行时共享故障与当前重试周期的超时记录。
  auto suppressed = [&](uint64_t nicId) {
    // 任一来源命中就降低优先级，仍保留兜底机会。
    return permanentlySuppressed(nicId) ||
           (timedOutNics && std::find(timedOutNics->begin(), timedOutNics->end(), nicId) != timedOutNics->end());
  };
  // 用当前 TCP 地址标识本次协商的日志来源。
  auto description = fmt::format("RDMA://{}", ctx.addr().toFollyAddress().describe());
  // 每次重选都重新读取历史，清空记录后不沿用旧视图。
  auto select = [&] {
    // 有历史时精确排除握手失败的端口对，缺省不排除。
    auto excluded = history ? std::span<const RDMAPath>(history->failedHandshakes) : std::span<const RDMAPath>{};
    // 按当前槽位只取一个候选，同时应用连接池布局偏好。
    return query->selectDevices(description, base, slot, 1, suppressed, preference, excluded);
  };
  // 首轮保留所有历史约束。
  auto matches = select();
  // 有临时超时记录且选路本身成功时才考虑重置。
  if (matches && timedOutNics && !timedOutNics->empty() &&
      // 没有剩余候选或首选也受抑制，说明没有可直接优先尝试的路径。
      (matches->empty() || suppressed(matches->front().remoteNicId()))) {
    // All candidates were suppressed. Start a new temporary selection cycle
    // while retaining the shared path failures.
    // 只解除本轮超时降级，保留共享冷却和失败端口对。
    timedOutNics->clear();
    // 用原快照重选，无需再发查询。
    matches = select();
  }
  // 成功却为空说明兼容组合被历史排除，允许重新尝试。
  if (history && matches && matches->empty()) {
    // 清空精确端口对记录，避免永久排除全部路径。
    history->failedHandshakes.clear();
    // 重新应用健康排序和端口偏好。
    matches = select();
  }
  // 真正的选路错误不会通过清空历史解决。
  if (matches.hasError()) {
    // 按端点删掉当前缓存项，即使其他协程已在选路期间回填了新快照。
    runtime.queryCache.withLock([&](auto &cache) { cache.erase(endpoint); }, endpoint);
    // 返回原选路错误，尚未为该尝试创建 QP。
    co_return makeError(std::move(matches.error()));
  }
  // 单候选请求已解除耗尽的排除条件，取首项供后续协程使用。
  const auto &match = matches->front();
  // 槽位先记下选中的远端，即使握手失败，预填也能据此确定探测目标。
  runtime.setSlotNic(endpoint, slot, match.remoteNicId());
  // 把单路径需要的共享健康表、超时阈值和可选历史传给握手实现。
  LegacyConnectHealth legacy{runtime, endpoint, minTimeoutForPathFailure, timedOutNics};
  // 等待内部协程返回，确保候选引用和健康上下文在挂起期间有效。
  co_return co_await connectSelectedImpl(ctx, match, timeout, deadline, stats.stage, &legacy, nullptr);
}

// 并行任务直接使用连接管理器分配的候选，共用外层截止时间。
CoTryTask<void> IBSocket::connectSelected(serde::ClientContext &ctx,
                                          const IBQueryRsp::Match &match,
                                          SteadyTime deadline,
                                          bool *remoteConnectFailed) {
  // 每条并行路径独立记录本地准备及连接阶段耗时。
  ConnectAttemptStats stats;
  // 调用者需要区分远端拒绝和本地错误时提供输出位置。
  if (remoteConnectFailed) {
    // 只有收到特定服务端错误才会改写为真。
    *remoteConnectFailed = false;
  }
  // 跳过查询和选路，使用绝对截止时间并让上层汇总健康状态。
  co_return co_await connectSelectedImpl(ctx,
                                         match,
                                         Duration::zero(),
                                         deadline,
                                         stats.stage,
                                         nullptr,
                                         remoteConnectFailed);
}

// 两种入口共享从打开本地端口到投递首个带完成通知的空消息的过程。
CoTryTask<void> IBSocket::connectSelectedImpl(serde::ClientContext &ctx,
                                              const IBQueryRsp::Match &match,
                                              Duration timeout,
                                              std::optional<SteadyTime> deadline,
                                              const char *&stage,
                                              const LegacyConnectHealth *legacy,
                                              bool *remoteConnectFailed) {
  // 从控制面上下文取出本次对端地址。
  auto addr = ctx.addr();
  // 预选路径入口也必须检查协商通道类型。
  if (!addr.isTCP()) {
    // 非 TCP 地址不进入设备设置。
    co_return makeError(RPCCode::kInvalidAddr, "RDMA negotiation requires a TCP address");
  }
  {
    // 写锁保护连接描述，与其他线程调用 describe 时的读锁互斥。
    auto description = describe_.wlock();
    // 尚无对端 QP 信息，先用协商地址标识连接，离开块后释放锁。
    *description = fmt::format("[connect RDMA://{}]", addr.toFollyAddress().describe());
  }
  XLOGF(INFO, "IBSocket {} connect with dev {}", describe(), match.describe());

  // 通过引用更新外层统计对象，早退时据此记录失败阶段。
  stage = "setup";
  // 以准备阶段的起点复查剩余预算。
  auto stageBegin = SteadyClock::now();
  // 即使查询命中缓存也可能已到截止时间。
  if (deadline && stageBegin >= *deadline) {
    // 预算用尽时避免继续分配设备资源。
    co_return makeError(RPCCode::kConnectTimeout, "RDMA negotiation timeout before setup");
  }
  // The negotiated zone may have no RoCEv2 GID on our side (e.g. it came from a netdev
  // address or an allow_unknown_zone fallback), in which case openPort falls back to
  // another GID. Capture the zone we ACTUALLY opened with: reporting the negotiated one
  // would let the server trust a zone we never used and pick a cross-zone GID.
  // 接收本地实际命中的区域，默认 GID 或非 RoCE 时留空。
  std::string localZone;
  // 按候选端口和区域开端口，此时还没有服务端 GID 可供推断。
  auto port = match.localDev->openPort(match.localPort, match.zone, {}, &localZone);
  // 打开失败保留设备层返回的具体错误。
  CO_RETURN_ON_ERROR(port);
  // 将端口快照转入套接字供 QP 创建及寻址使用。
  port_ = std::move(*port);
  // 复核端口状态与链路，查询以来端口可能已变化。
  CO_RETURN_ON_ERROR(checkPort());

  // 从配置副本生成本次握手参数，按链路选取默认分区键索引。
  connectConfig_ = config_.clone().toIBConnectConfig(port_.isRoCE());
  // 零配置表示本次连接自行选择初始包序号。
  if (connectConfig_.start_psn == 0) {
    // pick a random 24-bit PSN per connection so stale packets from a previous
    // QP pair won't be accepted; server adopts it from IBConnectReq::config
    // 只取低 24 位，随后将同一序号发送给接收端。
    connectConfig_.start_psn = folly::Random::rand32() & 0xffffff;
  }
  // 先用本地硬件能力检查队列和批量参数。
  if (checkConfig() != 0) {
    // 上限越界按配置错误退出，不尝试创建队列。
    co_return makeError(StatusCode::kInvalidConfig, "IBSocket invalid configuration");
  }
  // 创建完成通道、完成队列、可靠连接 QP 和收发缓冲区。
  if (qpCreate() != 0) {
    // 任一资源准备失败都阻止发送连接请求。
    co_return makeError(RPCCode::kConnectFailed, "IBSocket failed to create QP.");
  }
  // 将 QP 绑定本地端口并开启远程读写权限。
  if (qpInit() != 0) {
    // 初始化失败时对端还没有收到本机 QP 参数。
    co_return makeError(RPCCode::kConnectFailed, "IBSocket failed to init QP.");
  }
  // 本地准备耗时统计到硬件进入 INIT 为止。
  connectSetupLatency.addSample(SteadyClock::now() - stageBegin);

  // set state to CONNECTING
  // 软件状态预期仍是初始态，与硬件 QP 状态分开维护。
  auto old = State::INIT;
  // 仅允许从 INIT 原子转入 CONNECTING，失败时旧值被实际状态覆盖。
  if (!state_.compare_exchange_strong(old, State::CONNECTING)) {
    // 并发错误或关闭已经抢先发生，不能覆盖其终态。
    if (old == State::ERROR || closed_) {
      // 将已关闭情况交给上层清理。
      co_return makeError(RPCCode::kSocketClosed, "IBSocket closed before connected");
    }
    // 其余旧状态违反一次性建连约束，原实现按致命错误处理。
    XLOGF(FATAL, "IBSocket {} old state {} != INIT", describe(), magic_enum::enum_name(old));
  }

  // 状态切换成功后再次检查独立关闭标志，覆盖切换期间的关闭。
  if (UNLIKELY(closed_)) {
    XLOGF(WARN, "IBSocket {} closed before connected!", describe());
    // 不再为已关闭套接字发起连接 RPC。
    co_return makeError(RPCCode::kSocketClosed);
  }

  // 从收集本端信息起进入连接请求阶段。
  stage = "connect_rpc";
  // 重置本阶段计时起点，绝对截止时间保持不变。
  stageBegin = SteadyClock::now();

  // 读取本地 QP 编号及与链路匹配的地址。
  auto info = getConnectInfo();
  // 无法生成地址时不发送不完整请求。
  CO_RETURN_ON_ERROR(info);

  // 组合本地接收参数、远端指定端口和双方共用配置。
  IBConnectReq connect(*info, match.remoteDev, match.remoteDevName, match.remotePort, connectConfig_);
  // Report the zone our local GID actually belongs to (empty when we fell back to the
  // default GID) so the server picks a same-zone GID instead of inferring it from our
  // GID. Empty -> server falls back to peer-GID inference.
  // 发送实际选区，未命中时留给服务端按客户端 GID 推断。
  connect.zone = std::move(localZone);
  // 为连接 RPC 重新构造选项，单地址沿用每次独立计时。
  UserRequestOptions opts;
  // 共享预算需扣除本地 QP 创建及组包时间。
  if (deadline) {
    // 用剩余时长覆盖最初的相对超时。
    timeout = Duration(*deadline - SteadyClock::now());
    // 发包前已耗尽预算时不记远端故障。
    if (timeout <= Duration::zero()) {
      // 此处尚未安装路径失败守卫。
      co_return makeError(RPCCode::kConnectTimeout, "RDMA negotiation timeout before connect");
    }
    // 关闭内部发送重试，把换路机会留给连接管理器。
    opts.sendRetryTimes = 0;
  }
  // 将本轮实际可用时长交给 RPC 层。
  opts.timeout = timeout;

  // 以选路时的远端标识为失败记录的键。
  auto selectedNic = match.remoteNicId();
  // Retain the existing remote health policy for single-path connection calls.
  // Parallel candidates leave attribution to the connection manager.
  // 从发起连接请求开始，未主动撤销的退出路径执行归因。
  auto pathGuard = folly::makeGuard([&] {
    // 单路径未关闭且未发现本地端口异常时才归因远端，查不到本地端口也按可用处理。
    if (legacy && !closed_ && localPortActive()) {
      // 更新共享故障时间，使后续选路在冷却期内降低其优先级。
      legacy->runtime.markPathFailure(legacy->endpoint, selectedNic);
    }
  });

  // 等待 TCP 连接应答，此时本地 QP 还没有对端地址。
  auto connectRsp = co_await IBConnect<>::connect(ctx, connect, &opts);
  // 控制面失败时不能继续切换到可接收状态。
  if (connectRsp.hasError()) {
    XLOGF(ERR, "IBSocket {} failed to connect, error {}, timeout {}", describe(), connectRsp.error(), timeout);
    // 用错误码区分远端明确拒绝、超时和过期设备信息。
    auto code = connectRsp.error().code();
    // 并行调用者通过可选输出接收远端失败分类。
    if (remoteConnectFailed) {
      // The caller supplies a bound TCP transport. Local send and waiter failures
      // use kSendFailed or kTimeout. These statuses come from the connect service.
      // 这四种错误交给并行建连方汇总，同一远端已有路径就绪时不因本次失败降权。
      *remoteConnectFailed = code == RPCCode::kIBDeviceNotFound || code == RPCCode::kIBOpenPortFailed ||
                             code == RPCCode::kRequestRefused || code == RPCCode::kConnectFailed;
    }
    // 单路径在当前协程内处理超时历史和缓存失效。
    if (legacy) {
      // 同时识别建连超时与普通 RPC 等待超时。
      if (code == RPCCode::kConnectTimeout || code == RPCCode::kTimeout) {
        // 未启用临时跟踪时该指针为空。
        auto *timedOutNics = legacy->timedOutNics;
        // 同一轮中每块远端网卡只需登记一次。
        if (timedOutNics && std::find(timedOutNics->begin(), timedOutNics->end(), selectedNic) == timedOutNics->end()) {
          // 下轮选择会暂时降低这块远端网卡的优先级。
          timedOutNics->push_back(selectedNic);
        }
        // 分给本次 RPC 的时间太短，超时不足以判定共享路径故障。
        if (timeout < legacy->minTimeoutForPathFailure) {
          // 保留可选的临时超时记录，撤销共享故障写入。
          pathGuard.dismiss();
        }
      }
      // 远端设备不存在或无法开端口时，旧列表可能已经失效。
      if (code == RPCCode::kIBDeviceNotFound || code == RPCCode::kIBOpenPortFailed) {
        // 按地址组锁定缓存分片并删除快照，让后续重试重新查询。
        legacy->runtime.queryCache.withLock([&](auto &cache) { cache.erase(legacy->endpoint); }, legacy->endpoint);
      }
    }
    // 返回原始 RPC 错误，未撤销的路径守卫在退出时运行。
    co_return makeError(std::move(connectRsp.error()));
  }
  // 成功应答标志参数交换结束，数据通路仍待验证。
  connectRpcLatency.addSample(SteadyClock::now() - stageBegin);

  INJECT_CONNECTION_LOST();

  // 统计阶段切到本地配置对端路径及投递首包。
  stage = "ready";
  // 重新计量从收到应答到首包提交的时间。
  stageBegin = SteadyClock::now();
  // 保存 TCP 地址与应答参数，发布远端标识供外层识别协商后失败。
  setPeerInfo(folly::IPAddressV4::fromLong(ctx.addr().ip), *connectRsp);
  // 先转入 RTR 并投递接收缓冲区，允许接收对端返回的消息。
  if (qpReadyToRecv() != 0) {
    // 若关闭与接收准备并发，优先返回关闭状态。
    if (closed_) {
      // 上层可区分套接字关闭与普通建连失败。
      co_return makeError(RPCCode::kSocketClosed, "IBSocket closed before connected");
    }
    // 接收路径未建立，不能继续发送。
    co_return makeError(RPCCode::kConnectFailed);
  }
  // 客户端主动转入 RTS，以便发出首个空消息。
  if (qpReadyToSend() != 0) {
    // 发送状态切换失败也需复查关闭标志。
    if (closed_) {
      // 关闭导致的失败不再由守卫计入远端故障。
      co_return makeError(RPCCode::kSocketClosed, "IBSocket closed before connected");
    }
    // 未进入 RTS 时禁止投递首包。
    co_return makeError(RPCCode::kConnectFailed);
  }

  // post a empty msg to generate a event and notify remote side,
  // after this msg send success, state will change to State::READY
  // 从刚开放的发送额度中取首个缓冲区索引。
  auto bufIdx = sendBufs_.front().first;
  // 空消息也占一个发送槽，后续按发送完成和对端确认回收。
  sendBufs_.pop();
  // 强制生成首包发送完成项以驱动 READY，未凑满发送批次时该完成项归还的槽数仍为零。
  if (auto ret = postSend(bufIdx, 0, IBV_SEND_SIGNALED); ret != 0) {
    XLOGF(CRITICAL, "IBSocket {} failed to send empty msg, errno {}", describe(), ret);
    // 撤销单路径的远端降权，但连接管理器仍可凭已发布的远端标识记录失败端口对。
    pathGuard.dismiss();  // a local post failure, do not blame the remote NIC
    // 上层收到失败后不会把此连接当作已就绪连接。
    co_return makeError(RPCCode::kConnectFailed, "IBSocket failed to post first msg");
  }
  XLOGF(INFO, "IBSocket {} connected", describe());

  // 此处只统计到投递成功，发送完成由事件循环处理。
  connectReadyLatency.addSample(SteadyClock::now() - stageBegin);
  // 清空阶段让外层析构时跳过失败计数。
  stage = nullptr;
  // 成功提交后不再由当前协程标记共享故障。
  pathGuard.dismiss();

  // 连接池还需注册事件并等待 onSended 将 CONNECTING 改为 READY，由 Transport 转发可写通知。
  co_return Void{};
}

// 服务端按请求建立接收路径，首包到达后才补齐发送路径。
Result<Void> IBSocket::accept(folly::IPAddressV4 ip, const IBConnectReq &req, Duration acceptTimeout) {
  // 从套接字接入开始计时，不含服务层排队和开端口时间。
  auto begin = SteadyClock::now();
  // 计入当前正在准备接收路径的套接字。
  accepting.addSample(1);
  // 各个错误出口与成功出口共用统计收尾。
  SCOPE_EXIT {
    // 每次退出都归还一次在途计数。
    accepting.addSample(-1);
    // 无论成功与否都记录本地接入耗时。
    acceptLatency.addSample(SteadyClock::now() - begin);
  };
  // 默认按失败结算，只有成功发布接入状态才撤销。
  auto failedGuard = folly::makeGuard([]() { acceptedFailed.addSample(1); });

  // 开端口成功后仍要确认活动状态和链路类型。
  RETURN_ON_ERROR(checkPort());

  {
    // 持写锁更新描述，避免并发日志读取半写入的字符串。
    auto des = describe_.wlock();
    // 暂用发起协商的 TCP 对端地址，稍后替换为 QP 信息。
    *des = fmt::format("[accept RDMA://{}]", ip.str());
  }
  // 采用客户端发来的配置，确保起始序号和缓冲区批量约定一致。
  connectConfig_ = req.config;
  // 客户端能支持的容量仍可能超出服务端硬件上限。
  if (checkConfig() != 0) {
    // 参数越界时在创建 QP 前拒绝接入。
    return makeError(StatusCode::kInvalidConfig);
  }

  // create QP, init QP and modify to RTR.
  // 先分配服务端完成通道、收发队列及注册内存。
  if (qpCreate() != 0) {
    // 资源准备失败时返回接入错误，调用方销毁局部套接字。
    return makeError(RPCCode::kConnectFailed, "IBSocket failed to create QP");
  }
  // 把新 QP 初始化到请求指定的分区和本地目标端口。
  if (qpInit() != 0) {
    // 硬件初始化失败时无法继续绑定客户端路径。
    return makeError(RPCCode::kConnectFailed, "IBSocket failed to init QP.");
  }
  // 从请求基类取客户端地址和 QP 编号，保留 TCP 对端 IP。
  setPeerInfo(ip, req);
  // 用客户端参数建立接收路径并预投递所有接收槽。
  if (qpReadyToRecv() != 0) {
    // 接收准备失败时先辨别是否已被关闭。
    if (closed_) {
      // 将并发关闭单独报告给服务层。
      return makeError(RPCCode::kSocketClosed, "IBSocket closed before connected");
    }
    // 其余接收准备失败作为建连失败返回。
    return makeError(RPCCode::kConnectFailed, "IBSocket failed to modify QP to RTR.");
  }

  // client will send a empty msg to server, then server's QP will turn to READY
  // 此时硬件已可接收，软件状态仍应为 INIT。
  auto state = State::INIT;
  // 以原子比较交换发布 ACCEPTED，防止覆盖已发生的错误。
  if (!state_.compare_exchange_strong(state, State::ACCEPTED)) {
    // 失败时比较值带回当前状态，同时检查独立关闭标志。
    if (state == State::ERROR || closed_) {
      // 已终止的套接字不能移交监听器。
      return makeError(RPCCode::kSocketClosed, "IBSocket closed before accepted");
    }
    // 其他状态说明接入次序异常，原实现触发致命日志。
    XLOGF(FATAL, "State is not INIT!!!");
  }
  // 发布状态后复查关闭，避免将已关闭连接报告为成功。
  if (UNLIKELY(closed_)) {
    XLOGF(WARN, "IBSocket {} closed before accepted!", describe());
    // 退出时仍由失败守卫统计此次接入失败。
    return makeError(RPCCode::kSocketClosed);
  }
  XLOGF(INFO, "IBSocket {} accepted", describe());

  // 本地接入已成功，后续等待首包超时由其他路径处理。
  failedGuard.dismiss();
  // IBSocket::check 按此截止点检查 ACCEPTED，监听器另起延时任务复查状态。
  acceptTimeout_ = SteadyClock::now() + acceptTimeout;

  // 服务层可返回 QP 参数，首次接收完成时由 onRecved 转入 RTS 和 READY。
  return Void{};
}

// 双方用同一入口保存对端地址，更新路径标识、指标标签和描述。
void IBSocket::setPeerInfo(folly::IPAddressV4 ip, const IBConnectInfo &info) {
  // 保留控制面 IPv4 地址，与可能从 RoCE GID 提取的地址区分。
  peerIP_ = ip;
  // 复制对端参数供接收路径配置及后续访问控制使用。
  peerInfo_ = info;
  // 以释放语义发布远端端口标识，连接池用获取语义读取并判断握手进度。
  remoteNicId_.store(rdmaNicId(info.dev_name, info.port), std::memory_order_release);

  // use instance to store local dev info, use tag to store remote hostname
  // 以打开端口所属设备区分本机网卡。
  auto local = fmt::format("{}", port_.dev()->name());
  // 对端未通告名称时退回 TCP 地址作为可读标识。
  auto peer = info.hostname.empty() ? ip.str() : info.hostname;
  // 默认采样只按本地设备区分。
  tag_ = monitor::TagSet{{monitor::TagKey::kInstance, local}};
  // 启用按对端记录时另附主机名或地址。
  peerTag_ = monitor::TagSet{{monitor::TagKey::kInstance, local}, {monitor::TagKey::kTag, peer}};

  {
    // 与读取描述的共享锁互斥，整串替换临时描述。
    auto des = describe_.wlock();
    // 加入远端设备、端口和 QP 编号以区分同主机的多条连接。
    *des = fmt::format("RDMA://{}/{}:{}/{}", peer, info.dev_name, info.port, info.qp_num);
  }
}

// 为处理业务请求时的访问控制提取可选的 RDMA 对端 IPv4。
std::optional<folly::IPAddressV4> IBSocket::peerIPFromGID() const {
  // 先检查地址变体，只有 RoCE 分支带全局地址。
  auto *roceInfo = std::get_if<IBConnectRoCEInfo>(&peerInfo_.linklayer);
  // 原生 IB 的 LID 无法按 IPv4 地址解释。
  if (roceInfo == nullptr) {
    XLOGF(DBG, "IBSocket {} linklayer is not RoCE, no GID to extract peer IP", describe());
    // 返回缺失，让访问控制按配置处理可用的地址来源。
    return std::nullopt;
  }
  // 借用握手时保存的对端地址，不读取本机 GID 表。
  const ibv_gid &gid = roceInfo->gid;
  // In the 16 bytes of a RoCE v2 GID, the IPv4 address is encoded as IPv4-mapped IPv6
  // (::ffff:a.b.c.d), with the last 4 bytes being the peer IP.
  // 按完整的 16 字节网络地址解析 GID。
  auto ipv6 = folly::IPAddressV6::fromBinary(folly::ByteRange(gid.raw, sizeof(gid.raw)));
  // 仅 IPv4 映射格式允许还原成四字节地址。
  if (!ipv6.isIPv4Mapped()) {
    XLOGF(DBG, "IBSocket {} RoCE GID {} is not IPv4-mapped, can't extract peer IP", describe(), gid);
    // 普通 IPv6 地址不能直接截取末尾字节。
    return std::nullopt;
  }
  // 通过已验证的映射关系构造 IPv4 对象。
  auto peerIP = ipv6.createIPv4();
  XLOGF(DBG, "IBSocket {} extract peer IP {} from RoCE GID {}", describe(), peerIP, gid);
  // 交给传输层，与 TCP 对端地址一起供访问控制判断。
  return peerIP;
}

// 在创建 QP 前复核连接配置，正值检查与上限检查的失败行为不同。
int IBSocket::checkConfig() const {
  // 读取硬件能力以前必须已有绑定设备。
  XLOGF_IF(FATAL, device() == nullptr, "device() == nullptr");

  // 发送工作请求需要可用的散布聚集项，以下正值检查仅记录日志。
  CHECK_CONFIG_POSITIVE(connectConfig_.max_sge);
  // RDMA 并发额度为零时无法向发送方发放许可。
  CHECK_CONFIG_POSITIVE(connectConfig_.max_rdma_wr);
  // 单批投递数量决定每次提交的工作请求上限。
  CHECK_CONFIG_POSITIVE(connectConfig_.max_rdma_wr_per_post);
  // 读操作的发起和响应深度使用同一个参数。
  CHECK_CONFIG_POSITIVE(connectConfig_.max_rd_atomic);
  // 收发槽位按该字节数划分内存。
  CHECK_CONFIG_POSITIVE(connectConfig_.buf_size);
  // 客户端首包需要至少一个发送槽。
  CHECK_CONFIG_POSITIVE(connectConfig_.send_buf_cnt);
  // 确认批量也是计算确认槽数的除数，零值在此只会记错。
  CHECK_CONFIG_POSITIVE(connectConfig_.buf_ack_batch);
  // 发送完成通知批量决定何时累计本地完成额度。
  CHECK_CONFIG_POSITIVE(connectConfig_.buf_signal_batch);
  // 事件确认批量控制完成通道的待确认事件数。
  CHECK_CONFIG_POSITIVE(connectConfig_.event_ack_batch);
  // 重复检查仍只记日志，若继续执行到 qpAckBufs，零批量会成为除数。
  CHECK_CONFIG_POSITIVE(connectConfig_.buf_ack_batch);

  // 以下任一上限检查失败都立即返回负值，首先核对单请求分段能力。
  CHECK_CONFIG_LE(connectConfig_.max_sge, (uint32_t)device()->attr().max_sge);
  // 一批提交不能超过整条连接的 RDMA 请求额度。
  CHECK_CONFIG_LE(connectConfig_.max_rdma_wr_per_post, connectConfig_.max_rdma_wr);
  // 约束配置的读和原子操作深度不超过设备提供的上限。
  CHECK_CONFIG_LE(connectConfig_.max_rd_atomic, (uint32_t)device()->attr().max_qp_rd_atom);
  // 把数据、控制消息和 RDMA 额度合计后再对照单个 QP 容量。
  CHECK_CONFIG_LE(connectConfig_.qpMaxSendWR(), (uint32_t)device()->attr().max_qp_wr);
  // 收发共用 CQ，必须能容纳两侧所需的完成项。
  CHECK_CONFIG_LE(connectConfig_.qpMaxCQEntries(), (uint32_t)device()->attr().max_cqe);
  // 确认批量过大会使发送槽耗尽时对端仍凑不齐一批。
  CHECK_CONFIG_LE(connectConfig_.buf_ack_batch, connectConfig_.send_buf_cnt);
  // 发送槽用尽前也要能得到本地完成通知。
  CHECK_CONFIG_LE(connectConfig_.buf_signal_batch, connectConfig_.send_buf_cnt);

  // 返回零表示没有触发上限拒绝，不能据此推断所有参数非零。
  return 0;
}

// 为单条连接建立完成事件通道、共享完成队列和可靠连接队列对。
int IBSocket::qpCreate() {
  XLOGF(DBG, "IBSocket {} create QP.", describe());
  // 再检查打开时的端口快照，实时端口故障另由设备事件处理。
  if (!port_.isActive()) {
    XLOGF(ERR, "IBSocket {} dev {}:{} not active", describe(), device()->name(), port_.portNum());
    // 非活动端口不能继续分配队列。
    return -1;
  }

  // 在当前设备上下文创建完成通道，由套接字成员接管资源。
  channel_.reset(ibv_create_comp_channel(device()->context()));
  // 创建失败时没有可注册到事件循环的描述符。
  if (UNLIKELY(!channel_)) {
    XLOGF(ERR, "IBSocket {} failed to create complection channel, errno {}", describe(), errno);
    // 让建连或接入方将资源创建失败返回上层。
    return -1;
  }
  // 读取原有文件状态标志以便保留其他设置。
  int flags = fcntl(channel_->fd, F_GETFL);
  // 无法取得原标志时不再尝试覆盖它们。
  if (UNLIKELY(flags == -1)) {
    XLOGF(ERR, "IBSocket {} failed to get fd flags of complection channel, errno {}", describe(), errno);
    // 已持有的通道随套接字清理。
    return -1;
  }
  // 追加非阻塞标志，使事件处理可以读到暂时无事件为止。
  if (UNLIKELY(fcntl(channel_->fd, F_SETFL, flags | O_NONBLOCK))) {
    XLOGF(ERR, "IBSocket {} failed to set O_NONBLOCK on fd of complection channel, errno {}", describe(), errno);
    // 非阻塞设置失败时不向事件循环交付该通道。
    return -1;
  }

  // 按本机配置从设备支持的完成向量中选择一个。
  const auto compVector = device()->selectCQVector(config_.cq_vector_strategy());
  // 空结果表示没有可用于创建 CQ 的向量。
  if (!compVector) {
    XLOGF(ERR, "IBSocket {} failed to select a valid CQ completion vector", describe());
    // 在调用设备接口前结束本次创建。
    return -1;
  }
  XLOGF(DBG,
        "IBSocket {} create CQ with vector {} of {}",
        describe(),
        *compVector,
        device()->context()->num_comp_vectors);
  // 按收发所需总容量创建 CQ，将完成事件路由到本通道和所选向量。
  cq_.reset(ibv_create_cq(device()->context(), connectConfig_.qpMaxCQEntries(), nullptr, channel_.get(), *compVector));
  // 完成队列缺失时收发两侧都无法绑定。
  if (UNLIKELY(!cq_)) {
    XLOGF(ERR, "IBSocket {} failed to create CQ, errno {}", describe(), errno);
    // 不继续申请依赖该 CQ 的队列对。
    return -1;
  }

  // 订阅下一次完成通知，传零表示不局限于请求通知的接收事件。
  int ret = ibv_req_notify_cq(cq_.get(), 0);
  // 首次订阅失败时无法依赖通道唤起处理。
  if (UNLIKELY(ret)) {
    XLOGF(ERR, "IBSocket {} failed to request notify CQ, errno {}", describe(), ret);
    // 放弃当前连接的队列初始化。
    return -1;
  }

  // 组装创建 QP 所需的队列绑定和容量参数。
  ibv_qp_init_attr attr;
  // 未显式使用的可选属性从零开始。
  memset(&attr, 0, sizeof(attr));
  // 不通过 QP 上下文传递套接字指针。
  attr.qp_context = nullptr;
  // 发送完成写入本连接的 CQ。
  attr.send_cq = cq_.get();
  // 接收完成也进同一队列，轮询时按工作请求标识分派。
  attr.recv_cq = cq_.get();
  // 不绑定共享接收队列，每条连接自行投递接收槽。
  attr.srq = nullptr;
  // 为普通发送、确认、RDMA 和控制消息预留发送深度。
  attr.cap.max_send_wr = connectConfig_.qpMaxSendWR();
  // 接收深度与稍后分配的接收槽数一致。
  attr.cap.max_recv_wr = connectConfig_.qpMaxRecvWR();
  // 发送允许使用协商的多个内存片段。
  attr.cap.max_send_sge = connectConfig_.max_sge;
  // 每次接收只引用一个连续缓冲区。
  attr.cap.max_recv_sge = 1;
  // 此处不要求设备提供内联发送容量。
  attr.cap.max_inline_data = 0;
  // 使用可靠连接模式，每个 QP 绑定一个对端。
  attr.qp_type = IBV_QPT_RC;
  // 由投递方显式指定哪些发送需要完成通知，支持批量回收。
  attr.sq_sig_all = 0;

  // 在本设备保护域中创建 QP，与后续注册内存使用同一设备。
  qp_.reset(ibv_create_qp(device()->pd(), &attr));
  // 硬件拒绝创建时没有可公布的本端 QP 编号。
  if (UNLIKELY(!qp_)) {
    XLOGF(ERR, "IBSocket {} failed to create QP, errno {}", describe(), errno);
    // 已创建的通道和 CQ 留给套接字成员清理。
    return -1;
  }

  // Register in the device's per-port socket registry so a local port-down event can
  // force this QP to ERROR immediately (see IBDevice::closeSocketsOnPort).
  // 按端口登记 QP 以响应端口失效，析构时先清除登记再释放硬件资源。
  portRegistration_ = device()->registerSocket(qp_.get(), port_.portNum());

  // 最后分配并注册收发内存，其失败也使整个创建过程失败。
  return initBufs();
}

// 将刚创建的 QP 从 RESET 转入 INIT，绑定本端端口与访问权限。
int IBSocket::qpInit() {
  XLOGF(DBG, "IBSocket {} init QP.", describe());

  // 准备本次状态迁移使用的属性块。
  ibv_qp_attr attr;
  // 清零后只提交掩码声明的属性。
  memset(&attr, 0, sizeof(attr));
  // 目标是硬件初始化态，此时还没有对端路径。
  attr.qp_state = IBV_QPS_INIT;
  // 允许对端发起远程读写，实际访问仍依赖内存注册权限。
  attr.qp_access_flags = IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;
  // 使用双方约定的分区键表索引。
  attr.pkey_index = connectConfig_.pkey_index;
  // 绑定当前套接字实际打开的设备端口。
  attr.port_num = port_.portNum();

  // 一次向设备提交状态、分区、端口及访问标志。
  int ret = ibv_modify_qp(qp_.get(), &attr, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
  // 设备拒绝任一初始化参数时终止握手。
  if (ret != 0) {
    XLOGF(ERR, "IBSocket {} failed to init QP, errno {}", describe(), errno);
    // 将设备调用失败映射为上层检查的负值。
    return -1;
  }

  // 成功后仍需取得对端信息才能准备接收。
  return 0;
}

// 双方取得对端信息后配置接收路径并为首包预投递接收请求。
int IBSocket::qpReadyToRecv() {
  XLOGF(DBG, "IBSocket {} modify QP to RTR.", describe());

  // 准备从 INIT 迁移到 RTR 的硬件属性。
  ibv_qp_attr attr;
  // 清除未用地址字段，后续按链路类型填写。
  memset(&attr, 0, sizeof(attr));
  // RTR 只表示队列对可接收，发送仍需切换到 RTS。
  attr.qp_state = IBV_QPS_RTR;
  // 路径 MTU 不能超过任一端口当前通告的上限。
  attr.path_mtu = std::min(port_.attr().active_mtu, (enum ibv_mtu)peerInfo_.mtu);
  // 将本地可靠连接指向握手中通告的对端 QP。
  attr.dest_qp_num = peerInfo_.qp_num;
  // 接收起始序号必须与对端发送起始序号一致。
  attr.rq_psn = connectConfig_.start_psn;
  // 设定响应对端读或原子操作的并发深度。
  attr.max_dest_rd_atomic = connectConfig_.max_rd_atomic;
  // 本地接收未就绪时用该编码告知对端重试等待时间。
  attr.min_rnr_timer = connectConfig_.min_rnr_timer;

  // 在访问地址变体前复核两端链路，防止将 GID 按 LID 解读。
  if (port_.attr().link_layer != peerInfo_.getLinkerLayerType()) {
    XLOGF(ERR,
          "IBSocket local linklayer {} != remote linklayer {}",
          fmt::ibvLinklayerName(port_.attr().link_layer),
          fmt::ibvLinklayerName(static_cast<int>(peerInfo_.getLinkerLayerType())));
    // 类型不一致时不能生成可用的地址向量。
    return -1;
  }
  // 原生 IB 按子网内的目的 LID 寻址。
  if (port_.attr().link_layer == IBV_LINK_LAYER_INFINIBAND) {
    // 前面的类型校验保证可以读取原生 IB 分支。
    auto conn = std::get<IBConnectIBInfo>(peerInfo_.linklayer);
    // 本路径不使用全局路由头。
    attr.ah_attr.is_global = 0;
    // 目的地址取自对端端口的本地标识。
    attr.ah_attr.dlid = conn.lid;
  // 以太网链路使用 RoCE 的全局路由参数。
  } else if (port_.attr().link_layer == IBV_LINK_LAYER_ETHERNET) {
    // 读取对端实际选择并通告的 GID。
    auto conn = std::get<IBConnectRoCEInfo>(peerInfo_.linklayer);
    XLOGF(DBG,
          "IBSocket {} modify QP to RTR, linklayer ETHERNET, dgid {}, tc {}",
          describe(),
          conn.gid,
          connectConfig_.traffic_class);
    // 启用全局路由头，使下列全局地址参数生效。
    attr.ah_attr.is_global = 1;
    // 目的 GID 来自对端握手信息。
    attr.ah_attr.grh.dgid = conn.gid;
    // 此处不指定额外流标签。
    attr.ah_attr.grh.flow_label = 0;
    // 源地址使用本机开端口时选定的表索引，和已通告的 GID 配对。
    attr.ah_attr.grh.sgid_index = port_.getRoCEv2Gid().second;
    // 将全局路由的跳数上限设为 255。
    attr.ah_attr.grh.hop_limit = 255;
    // 使用客户端提供的流量类别。
    attr.ah_attr.grh.traffic_class = connectConfig_.traffic_class;
  } else {
    // 正常端口检查应已排除其他类型，调试构建在此断言。
    assert(false);
    XLOGF(ERR, "IBSocket unknown linklayer {}", port_.attr().link_layer);
    // 未启用断言时仍返回失败，不提交未知地址。
    return -1;
  }

  // 两类链路共用配置中的服务级别。
  attr.ah_attr.sl = connectConfig_.sl;
  // 源路径位取零，不附加其他路径选择位。
  attr.ah_attr.src_path_bits = 0;
  // 地址向量的本地出口与初始化时绑定的端口一致。
  attr.ah_attr.port_num = port_.portNum();
  // 掩码列出此次要生效的路径、序号和接收侧资源参数。
  int mask = IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC |
             IBV_QP_MIN_RNR_TIMER;
  // 提交完整的 RTR 迁移，随后才能挂接本地接收缓冲区。
  int ret = ibv_modify_qp(qp_.get(), &attr, mask);
  // 修改失败时不能继续预投递接收请求。
  if (ret != 0) {
    // 区分并发关闭和普通配置失败，后者记录对端及配置详情。
    if (closed_) {
      XLOGF(WARN, "IBSocket {} closed before connected, can't modify QP to RTR, errno {}", describe(), ret);
    } else {
      XLOGF(ERR,
            "IBSocket {} failed to modify QP to RTR, errno {}, peer {}, config {}",
            describe(),
            ret,
            peerInfo_,
            connectConfig_);
    }
    // 两种失败都由调用方结合关闭标志转换为具体状态。
    return -1;
  }

  // post receive buffer
  // 遍历全部接收槽，包括为确认和关闭预留的容量。
  for (size_t idx = 0; idx < recvBufs_.getBufCnt(); idx++) {
    // 每个索引投递一个接收请求，首包到达时才有可写缓冲区。
    if (UNLIKELY(postRecv(idx))) {
      // 部分投递失败也放弃整条连接，已投递项随 QP 清理。
      return -1;
    }
  }

  // 只有全部接收槽都已投递才报告接收准备完成。
  return 0;
}

// 客户端在发送首包前调用，服务端在首次接收完成时调用。
int IBSocket::qpReadyToSend() {
  XLOGF(DBG, "IBSocket {} modify QP to RTS.", describe());

  // 准备从 RTR 进入 RTS 所需的发送参数。
  ibv_qp_attr attr;
  // 清零本次无需修改的属性。
  memset(&attr, 0, sizeof(attr));
  // 硬件切换成功后才允许提交发送工作请求。
  attr.qp_state = IBV_QPS_RTS;
  // 使用传输层确认超时编码，独立于连接协程截止时间。
  attr.timeout = connectConfig_.timeout;
  // 设置等待确认失败时的发送重试计数。
  attr.retry_cnt = connectConfig_.retry_cnt;
  // 接收端未就绪时采用独立的重试策略。
  attr.rnr_retry = connectConfig_.rnr_retry;
  // 发送首包序号与对端在 RTR 设置的接收序号配对。
  attr.sq_psn = connectConfig_.start_psn;
  // 限制本端主动发起的读或原子操作深度。
  attr.max_rd_atomic = connectConfig_.max_rd_atomic;
  // 同时提交发送状态及其重试、序号和并发参数。
  int ret = ibv_modify_qp(
      qp_.get(),
      &attr,
      IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC);
  // 迁移失败时不能发布可发送标志或放出任何额度。
  if (ret != 0) {
    // 并发关闭时降低日志级别，其余情况按设备操作失败记录。
    if (closed_) {
      XLOGF(WARN, "IBSocket {} closed before connected, can't modify QP to RTS, errno {}", describe(), errno);
    } else {
      XLOGF(ERR, "IBSocket {} failed to modify QP to RTS, errno {}", describe(), errno);
    }
    // 将失败交给客户端握手或服务端首次接收处理路径。
    return -1;
  }
  // Publish only after the transition succeeded: from here on send WRs may be posted.
  // 以释放语义发布硬件可发送状态，关闭路径据此判断能否投递关闭消息。
  qpSendReady_.store(true, std::memory_order_release);
  // 一次开放全部发送槽，客户端随后会取走一个用于空消息。
  sendBufs_.push(sendBufs_.getBufCnt());
  // 释放协商数量的 RDMA 工作请求许可，约束并发投递。
  rdmaSem_.signal(connectConfig_.max_rdma_wr);
  // 初始化确认消息可用槽数，发送确认完成后再归还。
  ackBufAvailable_.store(connectConfig_.qpAckBufs());

  // 返回时硬件发送就绪，软件 READY 仍由相应完成处理发布。
  return 0;
}

// 一次分配并注册连续内存，按固定槽长切分为发送和接收两段。
int IBSocket::initBufs() {
  XLOGF(DBG, "IBSocket {} init socket buffers.", describe());

  // 收发共用同一字节步长，后面据此计算接收区起点。
  size_t bufSize = connectConfig_.buf_size;
  // 发送区仅按数据发送槽数分配。
  size_t numSend = connectConfig_.send_buf_cnt;
  // 接收区覆盖完整接收队列，包括额外控制消息容量。
  size_t numRecv = connectConfig_.qpMaxRecvWR();
  // 在本设备注册两段共用的内存，允许本地写入并请求宽松排序。
  auto bufMem =
      BufferMem::create(device(), bufSize, numSend + numRecv, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_RELAXED_ORDERING);
  // 内存分配或注册失败都不能继续初始化缓冲区视图。
  if (bufMem.hasError()) {
    // 向队列创建方报告失败，临时内存对象负责回收。
    return -1;
  }
  // 套接字持有注册内存，供后续投递引用地址和本地键。
  mem_.emplace(std::move(*bufMem));

  // 发送区从首字节开始，实际可用额度等到 RTS 后才发布。
  sendBufs_.init(mem_->ptr, mem_->mr, bufSize, numSend);
  // 跳过整个发送段后初始化接收槽，两段共用同一个内存注册句柄。
  recvBufs_.init(mem_->ptr + bufSize * numSend, mem_->mr, bufSize, numRecv);

  // 视图建立完毕，接收请求将在进入 RTR 后逐个投递。
  return 0;
}

}  // namespace hf3fs::net
