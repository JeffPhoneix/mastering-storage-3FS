#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bits/types/struct_iovec.h>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fmt/core.h>
#include <folly/CancellationToken.h>
#include <folly/Conv.h>
#include <folly/IPAddressV4.h>
#include <folly/IntrusiveList.h>
#include <folly/Likely.h>
#include <folly/MPMCQueue.h>
#include <folly/Memory.h>
#include <folly/Optional.h>
#include <folly/Range.h>
#include <folly/String.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/experimental/StampedPtr.h>
#include <folly/experimental/coro/AsyncGenerator.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/Promise.h>
#include <folly/experimental/coro/SharedMutex.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/fibers/BatchSemaphore.h>
#include <folly/io/coro/Transport.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <folly/net/NetworkSocket.h>
#include <folly/small_vector.h>
#include <functional>
#include <gtest/gtest_prod.h>
#include <infiniband/verbs.h>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <set>
#include <span>
#include <string>
#include <tuple>
#include <type_traits>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/monitor/Sample.h"
#include "common/net/EventLoop.h"
#include "common/net/Network.h"
#include "common/net/Socket.h"
#include "common/net/WriteItem.h"
#include "common/net/ib/CQNotificationWatchdog.h"
#include "common/net/ib/IBConnect.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Address.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/FdWrapper.h"
#include "common/utils/Result.h"
#include "common/utils/Shards.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"

namespace hf3fs {

namespace serde {
// 建连查询和协商 RPC 借用调用方提供的 TCP 上下文。
class ClientContext;
};

namespace net {
// 服务端在建连请求中创建套接字并读取本端 QP 信息。
class IBConnectService;
// 管理器接管待关闭连接，并定期检查单边操作的期限。
class IBSocketManager;

namespace test {
class TestIBSocketPeerIP_PeerIPFromGID_Test;
class TestIBSocketPostTimeout;
class TestIBSocketCompletionFailure;
class TestIBSocketPartialPost;
class TestIBSocketSendReady;
}  // namespace test

// 同一 IOWorker 的连接尝试共享设备查询、槽位选择和路径故障记录。
struct IBSocketRuntime {
  // 把服务端公布的设备列表和本次缓存写入时间放在同一条目中。
  struct CachedQueryRsp {
    // 选路时从响应中匹配本地端口和远端设备。
    IBQueryRsp rsp;
    // 用单调时钟判断响应是否仍在 query_cache_ttl 内。
    SteadyTime cachedAt;
  };
  // 同一组协商地址共用一份查询结果。
  using QueryCacheMap = std::unordered_map<AddressList, CachedQueryRsp>;
  // 地址组对应固定随机起点，重连沿用原来的分布。
  using SelectorBaseMap = std::unordered_map<AddressList, uint64_t>;
  // 从地址组和池槽位的组合键查上次选择的远端网卡。
  using SlotNicMap = std::unordered_map<uint64_t, uint64_t>;

  // Stable per-endpoint random base used to spread the slot -> NIC-pair mapping
  // across clients (no longer incremented per connect; the mapping is rotated by
  // path suppression instead).
  // 首次选择在分片锁内生成随机数，避免并发建连各自选取起点。
  Shards<SelectorBaseMap, 31> selectorBase;
  // 查询和替换响应只锁对应分片，发起 TCP 查询时已释放锁。
  Shards<QueryCacheMap, 31> queryCache;

  // 按端点取得稳定基数，再由选路逻辑结合槽号分散连接。
  uint64_t deviceSelectorBase(const AddressList &endpoint);

  // 同一槽位经不同类型的地址访问时应命中同一条记录。
  static uint64_t slotKey(const AddressList &endpoint, uint32_t slot) {
    // 统一转为 TCP 地址组后再混入槽号，区分同一服务器的并行连接。
    return folly::hash::hash_combine(std::hash<AddressList>{}(endpoint.tcp()), slot);
  }
  // 记录槽位的目标网卡，单路径建连在协商前就写入，不能据此判断握手成功。
  void setSlotNic(const AddressList &endpoint, uint32_t slot, uint64_t nic) {
    // 写入与修复查询采用相同的组合键。
    auto key = slotKey(endpoint, slot);
    // 在所属分片锁内覆盖旧选择，读者只取出网卡编号。
    slotNics.withLock([&](SlotNicMap &map) { map[key] = nic; }, key);
  }
  // 修复连接时查找该槽的目标网卡，零表示没有记录。
  uint64_t slotNic(const AddressList &endpoint, uint32_t slot) {
    // 按槽号定位，避免拿同一端点其他连接的网卡做探测。
    auto key = slotKey(endpoint, slot);
    // 持锁完成查找和复制，避免并发更新使迭代器失效。
    return slotNics.withLock(
        [&](SlotNicMap &map) {
          auto it = map.find(key);
          // 未命中直接返回零，不为只读探测创建条目。
          return it == map.end() ? uint64_t{0} : it->second;
        },
        key);
  }
  // 槽位记录独立于连接对象，连接被移出池后仍可查询。
  Shards<SlotNicMap, 31> slotNics;

  // ===== RDMA path health (remote-NIC failover) =====
  // A "path" is a remote NIC of a server, identified by (endpoint address group, nic id)
  // where nic id = rdmaNicId(remote dev name, remote port). The two parts are combined
  // into a single 64-bit key (hash collisions are negligible and benign here).

  // 每条路径只保留最近一次失败的相对时间。
  using PathHealthMap = std::unordered_map<uint64_t, RelativeTime>;

  // Normalize address types so TCP negotiation addresses and RDMA endpoint
  // addresses identify the same group, independent of the address used to connect.
  // 将同组地址下同一远端网卡的故障合并到一个键。
  static uint64_t pathKey(const AddressList &endpoint, uint64_t nic) {
    // 网卡编号与端点共同参与哈希，避免跨服务器共用故障状态。
    return folly::hash::hash_combine(std::hash<AddressList>{}(endpoint.tcp()), nic);
  }

  // Failure entries are only erased by markPathSuccess, so paths of departed servers
  // would accumulate forever. When a shard grows past this threshold, entries much
  // older than any realistic cooldown are dropped opportunistically on the next mark.
  // 单个分片超过此条目数才顺带清理历史故障。
  static constexpr size_t kPathHealthGCThreshold = 256;
  // 清理时按失败距今的时长淘汰，判定是否降权另用调用方的冷却期。
  static constexpr Duration kPathHealthGCMaxAge = 10_min;

  // Record a failure on this path. [thread-safe]
  // 连接协商或传输失败后刷新远端路径的冷却起点。
  void markPathFailure(const AddressList &endpoint, uint64_t nic) {
    // 缺少地址组或尚未识别网卡时无法归因。
    if (endpoint.empty() || nic == 0) {
      // 跳过这次记录，已有路径判定仍可复用。
      return;
    }
    // 故障和恢复都以同一端点及网卡为单位。
    auto key = pathKey(endpoint, nic);
    // 本轮写入和清理使用同一时间基准。
    auto now = RelativeTime::now();
    // 同一分片的覆盖、清理和恢复删除互斥，防止边遍历边改表。
    pathHealth.withLock(
        [&](PathHealthMap &map) {
          // 重复失败将从本次时刻重新计算冷却期。
          map[key] = now;
          // 小表无需为每次失败扫描整个分片。
          if (UNLIKELY(map.size() > kPathHealthGCThreshold)) {
            // 检查分片内所有端点，连已离线且不再重连的记录也能清除。
            for (auto it = map.begin(); it != map.end();) {
              // 删除时沿返回的迭代器继续，保留时才显式前进。
              it = (now - it->second >= kPathHealthGCMaxAge) ? map.erase(it) : std::next(it);
            }
          }
        },
        key);
    // 表更新后发布新版本，使 IOWorker 放弃缓存的健康结论。
    pathHealthVersion.fetch_add(1, std::memory_order_release);
  }

  // Reset the failure state of this path after a successful connect. [thread-safe]
  // 连接入池或探测到远端重新公布该网卡时解除降权，后者仍须重新握手。
  void markPathSuccess(const AddressList &endpoint, uint64_t nic) {
    // 只恢复建连成功的远端网卡。
    auto key = pathKey(endpoint, nic);
    // 在分片锁内删除并取得实际删除数量，避免先查后删的竞态。
    bool erased = pathHealth.withLock([&](PathHealthMap &map) { return map.erase(key) > 0; }, key);
    // 原先健康的路径无需使其他缓存失效。
    if (erased) {
      // 发布删除结果，让其他连接重查路径状态。
      pathHealthVersion.fetch_add(1, std::memory_order_release);
    }
  }

  // A path is suppressed if it failed recently (within cooldown). [thread-safe]
  // 新建和复用连接都可按当前冷却期判断路径是否应降低优先级。
  bool isPathSuppressed(const AddressList &endpoint, uint64_t nic, Duration cooldown) {
    // 用与失败记录一致的键查找最近失败时间。
    auto key = pathKey(endpoint, nic);
    // 读时间戳期间排除同分片上的刷新和清理。
    return pathHealth.withLock(
        [&](PathHealthMap &map) {
          auto it = map.find(key);
          // 冷却期内仍可作为备选，到期即解除降权，无需等条目删除。
          return it != map.end() && RelativeTime::now() < it->second + cooldown;
        },
        key);
  }

  // 路径记录按组合键分片，独立于设备列表的缓存期限。
  Shards<PathHealthMap, 31> pathHealth;
  // Bumped on every path health change; used by transports to cache the verdict.
  // 版本只反映表的变化，IOWorker 对已降权路径另行复查时间。
  std::atomic<uint64_t> pathHealthVersion{0};
};

// 以可靠连接 QP 同时承载 RPC 字节流和单边 RDMA，收发共用完成队列。
class IBSocket : public Socket, folly::MoveOnly {
 public:
  // 建连参数会复制到连接快照，轮询和统计开关可在运行中读取。
  struct Config : public ConfigBase<Config> {
    // for recorder
    // 决定单边读写字节数是否再按对端分组。
    CONFIG_HOT_UPDATED_ITEM(record_bytes_per_peer, false);
    // 本地或协商配置任一要求细分时，时延标签包含对端。
    CONFIG_HOT_UPDATED_ITEM(record_latency_per_peer, false);
    // common.ib.rdma_{wait,read,write}_latency; byte counters are always recorded.
    // The returned per-batch wait/transfer latencies are measured either way.
    // 关闭时仍给成功批次回填耗时，只跳过 RDMA 时延采样。
    CONFIG_HOT_UPDATED_ITEM(record_rdma_latency, true);

    // Temporary per-pool override for new CQs. INHERIT uses the global IBDevice
    // strategy; hot-update back to INHERIT to clear an override. Existing CQs stay unchanged.
    // 创建完成队列时选择通知向量，继承模式沿用设备策略。
    CONFIG_HOT_UPDATED_ITEM(cq_vector_strategy, CQVectorStrategy::INHERIT);

    // connection param
    // 显式分区键索引优先于按链路类型选出的设备默认值。
    CONFIG_HOT_UPDATED_ITEM(pkey_index, std::optional<uint16_t>());
    // 此项单独声明，当前生成连接快照时读取的是 pkey_index。
    CONFIG_HOT_UPDATED_ITEM(roce_pkey_index, std::optional<uint16_t>());  // RoCE pkey should be 0
    // 设置到对端地址句柄的服务级别。
    CONFIG_HOT_UPDATED_ITEM(sl, (uint8_t)0);
    // RoCE 全局路由使用此流量类别，未指定时取管理器默认值。
    CONFIG_HOT_UPDATED_ITEM(traffic_class, std::optional<uint8_t>());  // for RoCE
    // CONFIG_HOT_UPDATED_ITEM(gid_index, std::optional<uint8_t>());      // for RoCE

    // 客户端把零配置换成随机的 24 位初始包序号，再与服务端共享。
    CONFIG_HOT_UPDATED_ITEM(start_psn, (uint32_t)0);  // 0: client picks a random PSN per connection
    // 对端接收队列未就绪时使用的最小等待时间编码。
    CONFIG_HOT_UPDATED_ITEM(min_rnr_timer, (uint8_t)1);
    // 设置可靠连接等待确认的硬件超时编码，独立于协程截止时间。
    CONFIG_HOT_UPDATED_ITEM(timeout, (uint8_t)14);  // ibv_qp_attr.timeout
    // 限制可靠连接发送失败后的硬件重试次数。
    CONFIG_HOT_UPDATED_ITEM(retry_cnt, (uint8_t)7);
    // 单独配置对端暂时没有接收请求时的重试策略。
    CONFIG_HOT_UPDATED_ITEM(rnr_retry, (uint8_t)0);

    // 单个工作请求能引用的本地散布段上限，超过后拆分请求。
    CONFIG_HOT_UPDATED_ITEM(max_sge, 16u, ConfigCheckers::checkPositive);
    // 限制该 QP 上同时占用发送队列的单边工作请求数。
    CONFIG_HOT_UPDATED_ITEM(max_rdma_wr, 128u, ConfigCheckers::checkPositive);  // max number of RDMA WRs in send queue
    // 每次链式提交的请求数上限不得超过单边总额度。
    CONFIG_HOT_UPDATED_ITEM(max_rdma_wr_per_post,
                            32u,
                            ConfigCheckers::checkPositive);  // max number of RDMA WRs per ibv_post_send
    // 设置 QP 发起和响应读或原子操作的并发深度。
    CONFIG_HOT_UPDATED_ITEM(max_rd_atomic, 16u, ConfigCheckers::checkPositive);  // ibv_qp_attr.max_rd_atomic

    // 收发区按相同字节数切槽，尾槽可只发送已填部分。
    CONFIG_HOT_UPDATED_ITEM(buf_size, (16u * 1024), ConfigCheckers::checkPositive);
    // 数据发送环的槽数也决定对端预投的数据接收容量。
    CONFIG_HOT_UPDATED_ITEM(send_buf_cnt, 32u, ConfigCheckers::checkPositive);
    // 每完整消费这么多数据槽，向对端归还一批发送额度。
    CONFIG_HOT_UPDATED_ITEM(buf_ack_batch, 8u, ConfigCheckers::checkPositive);
    // 每累计这么多数据 SEND 就在末条回报整批槽数，零字节首包也计入。
    CONFIG_HOT_UPDATED_ITEM(buf_signal_batch, 8u, ConfigCheckers::checkPositive);
    // 读完通道后若累计事件数达到此阈值就一次确认全部，未满时留到下轮或析构。
    CONFIG_HOT_UPDATED_ITEM(event_ack_batch, 128u, ConfigCheckers::checkPositive);

    // Consecutive productive periodic polls without a CQ event before retiring the
    // connection. Zero disables recovery; one is rejected as insufficient evidence.
    // 连续多轮定时轮询有完成却无通知才淘汰连接，零关闭检测。
    CONFIG_HOT_UPDATED_ITEM(cq_notification_stall_polls, 3u, [](uint32_t value) { return value == 0 || value >= 2; });

    // 后台排空按此时长设置截止点，管理器周期检查，超出容量时可提前淘汰。
    CONFIG_HOT_UPDATED_ITEM(drain_timeout, 5_s);
    // 此值增减都会触发 IOWorker 清空出站连接池，入站连接不受此回调影响。
    CONFIG_HOT_UPDATED_ITEM(drop_connections, 0u);
    // 设备查询结果超过此时长后需重新通过 TCP 查询。
    CONFIG_HOT_UPDATED_ITEM(query_cache_ttl, 30_s);
    // An RDMA path (remote NIC) is suppressed for this duration after a failure.
    // Suppressed paths are deprioritized when selecting devices for new connections
    // and when picking pooled connections; they are never excluded entirely.
    // 近期失败的远端网卡在该时段内优先级较低，仍可兜底。
    CONFIG_HOT_UPDATED_ITEM(path_failover_cooldown, 5_s);
    // 建连服务把请求排队和等待接入许可计入此预算，非正值关闭限时。
    CONFIG_HOT_UPDATED_ITEM(ibconnect_max_queue_time, 3_s);

    // 限制服务端已预留的连接槽数，零表示不设总数上限。
    CONFIG_HOT_UPDATED_ITEM(max_accepted_connections, (size_t)0);
    // 限制同时执行接入流程的请求数，零时跳过信号量等待。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_accepts, (size_t)64);

   public:
    // 按是否为 RoCE 选择默认分区键，生成双方设置 QP 所需的参数。
    IBConnectConfig toIBConnectConfig(bool roce) const;
  };

  // 套接字由单一所有者持有，Transport 析构时可转交管理器。
  using Ptr = std::unique_ptr<IBSocket>;

  // 借用长寿命配置，主动连接可等选路完成后再确定端口。
  IBSocket(const Config &config, IBPort port = {});
  // 接入端同时接管服务已预留的连接名额，析构时归还。
  IBSocket(const Config &config, IBPort port, std::shared_ptr<std::atomic<int64_t>> connectionCount);
  // 撤销端口及超时扫描登记，再交由成员析构释放硬件资源。
  ~IBSocket() override;

  // Connect to the server behind ctx. `slot` is the connection-pool slot index of this
  // socket: it deterministically stripes connections to the same endpoint over
  // distinct remote NICs (see IBQueryRsp::selectDevice). An explicit endpoint keeps
  // that identity stable when ctx uses a different TCP negotiation address.
  // rdmaSetupStarted becomes true after a successful device query. A connect RPC
  // given less than minTimeoutForPathFailure cannot suppress the NIC on timeout;
  // zero preserves the ordinary path-failure policy.
  // history temporarily avoids failed RDMA handshake pairs. Across negotiation
  // aliases it can also track NICs whose connect RPCs timed out.
  // 按槽位和历史记录选路并提交首包，成功返回后仍须等待发送完成。
  CoTryTask<void> connect(serde::ClientContext &ctx,
                          // 单地址按 RPC 使用超时，多地址共享一次尝试的期限。
                          Duration timeout,
                          // 复用同一 IOWorker 的查询缓存与路径记录。
                          IBSocketRuntime &runtime,
                          // 由连接池传入槽号以稳定分配远端网卡。
                          uint32_t slot = 0,
                          // 未指定地址组时从协商上下文取得端点。
                          AddressList endpoint = {},
                          // 可选输出在查询成功后置真，便于区分查询失败和后续建连失败。
                          bool *rdmaSetupStarted = nullptr,
                          // 剩余超时不足该值时，协商超时不触发共享路径降权。
                          Duration minTimeoutForPathFailure = Duration::zero(),
                          // 可选历史记录保存暂避的握手组合及超时网卡。
                          RDMAConnectHistory *history = nullptr,
                          // 把调用方的路径偏好交给设备匹配过程。
                          RDMAPathPreference preference = {},
                          // 允许多地址尝试在历史中暂记发生 RPC 超时的网卡。
                          bool trackConnectRPCTimeouts = true);

  // Query once on an acquired TCP connection for all candidate QPs in this attempt.
  // 候选连接共享一次设备查询，缓存过期后按剩余期限发送 RPC。
  static CoTryTask<IBQueryRsp> queryDevices(serde::ClientContext &ctx,
                                            SteadyTime deadline,
                                            IBSocketRuntime &runtime,
                                            const AddressList &endpoint,
                                            Duration cacheTtl);

  // Use an acquired TCP connection to negotiate the selected pair and post its
  // initial SEND. The caller waits for READY and updates shared path health.
  // 对给定端口组合执行协商，调用方根据就绪事件决定是否发布连接。
  CoTryTask<void> connectSelected(serde::ClientContext &ctx,
                                  const IBQueryRsp::Match &match,
                                  SteadyTime deadline,
                                  // 可选输出只标识服务端返回的特定建连错误，供候选路径归因。
                                  bool *remoteConnectFailed = nullptr);

  // Fetch a fresh remote-device list and report whether `nic` is advertised as active.
  // The fresh response replaces the runtime query cache used by the next connect.
  // 跳过旧缓存探测目标网卡，即使未找到也用成功响应刷新设备列表。
  static CoTryTask<bool> probeRemoteNic(serde::ClientContext &ctx,
                                        Duration timeout,
                                        IBSocketRuntime &runtime,
                                        uint64_t nic,
                                        AddressList endpoint = {});
  // 服务端用 TCP 来源地址和请求参数进入待接收状态，限时等待首包。
  Result<Void> accept(folly::IPAddressV4 ip, const IBConnectReq &req, Duration acceptTimeout = 15_s);

  // Identity of the remote NIC this socket is connected to (rdmaNicId of the remote
  // dev name and port), or 0 if unknown (not connected yet).
  // 读取协商时发布的远端网卡编号，零表示尚不可归因。
  uint64_t remoteNicId() const { return remoteNicId_.load(std::memory_order_acquire); }
  // 本地端口未选定时返回零，选定后按设备名和端口生成编号。
  uint64_t localNicId() const { return port_ ? rdmaNicId(port_.dev()->name(), port_.portNum()) : 0; }
  // Readable remote NIC name ("dev:port") for logging.
  // 用对端设备名和端口定位故障日志对应的路径。
  std::string remoteNicName() const { return fmt::format("{}:{}", peerInfo_.dev_name, peerInfo_.port); }

  // Live state of the local port this socket uses (port_.attr() is a snapshot taken at
  // open time; this reads the device's continuously-updated attributes). Used to tell
  // local faults from remote ones when attributing a transport failure.
  // 归因前读取设备最新端口状态，只有明确的本地异常才排除远端归因。
  bool localPortActive() const {
    // 从已选端口回到设备维护的实时端口表。
    const auto *dev = port_.dev();
    // 尚未绑定设备时没有本地掉线证据。
    if (dev == nullptr) {
      return true;
    }
    // 按实际端口号读取，不能沿用打开端口时的状态快照。
    auto it = dev->ports().find(port_.portNum());
    // 表中缺少该端口时也沿用默认可用判断。
    if (it == dev->ports().end()) {
      return true;
    }
    // 在属性读锁内复制状态，避免与设备事件更新交错读取。
    auto state = it->second.attr.rlock()->state;
    // 将活动和延迟活动两种状态都视为本地链路可用。
    return state == IBV_PORT_ACTIVE || state == IBV_PORT_ACTIVE_DEFER;
  }

  // 通过 Socket 接口读取描述，读锁与建连更新描述的写锁配对。
  std::string describe() override { return *describe_.rlock(); };
  // 常量调用者也只拿到副本，解锁后不持有内部字符串引用。
  std::string describe() const { return *describe_.rlock(); }

  // Peer IP taken from the TCP peer that initiated the connect request (control plane).
  // 返回协商所用的对端 IPv4 地址。
  folly::IPAddressV4 peerIP() override { return peerIP_; };

  // Peer IP extracted from the peer RoCE GID (data plane). Only valid when the link
  // layer is RoCE (Ethernet) and the GID encodes an IPv4 address as IPv4-mapped IPv6;
  // otherwise returns std::nullopt.
  // 仅当 RoCE 的 GID 映射了 IPv4 时返回数据链路地址。
  std::optional<folly::IPAddressV4> peerIPFromGID() const override;

  // 事件循环监听完成通道描述符，从 CQ 另取实际完成项。
  int fd() const override { return channel_->fd; }

  // 汇总读写就绪位，事件掩码为零时走定时轮询判定。
  Result<Events> poll(uint32_t events) override;

  // 返回已复制进发送环的前缀字节数，其中未满的尾槽可能尚未提交。
  Result<size_t> send(folly::ByteRange buf);
  // 按顺序消费 cnt 个向量，短写后由 Transport 保留未写后缀。
  Result<size_t> send(struct iovec *iov, uint32_t cnt) override;
  // 把尚未填满的发送槽提交给 QP，不等待对端确认。
  Result<Void> flush() override;
  // 补投和确认未出错时优先返回已复制的字节数，仅在零字节时检查连接状态。
  Result<size_t> recv(folly::MutableByteRange buf) override;

  // Transport 等待读写任务退出后调用，给关闭消息有限的完成时间。
  CoTask<void> close();

  // Publish the software ERROR state and transition the QP to ERROR, without the graceful
  // close handshake. Existing posts retain their buffers until polling consumes their
  // terminal completions. Returns the ibv_modify_qp result (zero when there is no QP).
  // Used by the timed-post sweep and by tests to simulate a remote crash.
  // 先让后续状态检查失败，再尝试把 QP 置错，已通过检查的提交仍可能并发执行。
  int forceQpError();

  // IOWorker 据此识别本地通知异常，避免误记远端网卡故障。
  bool cqNotificationStalled() const { return cqNotificationStalled_.load(std::memory_order_relaxed); }

  // Send a empty message to check the liveness of the socket.
  // - if socket is known to be broken, return corresponding error.
  // - else send check message and return immediately
  //   - if the message cannot be delivered, an error will be returned in future during poll.
  // 就绪时最多保留一个在途探测，异步错误经 poll 上报。
  Result<Void> check() override;

  // A snapshot for opportunistic one-sided IO; normal posting still checks state.
  // 快照供连接池筛选，实际提交前还会重新检查状态。
  bool ready() const { return state_.load(std::memory_order_acquire) == State::READY; }

  // Socket should already turn from ACCEPTED state to READY or ERROR state
  // Listener 到期复核首包是否仍未收到，返回真也可能已出错。
  bool checkConnectFinished() const;

  /** RDMA operations. */
  // 将远端连续区读到一个本地注册缓冲区。
  CoTryTask<void> rdmaRead(const RDMARemoteBuf &remoteBuf, RDMABuf &localBuf) {
    // 用单元素视图复用多段读路径，调用期间保留原缓冲区。
    return rdmaRead(remoteBuf, std::span(&localBuf, 1));
  }
  // 按本地段的先后顺序承接远端数据。
  CoTryTask<void> rdmaRead(const RDMARemoteBuf &remoteBuf, std::span<RDMABuf> localBufs) {
    // 以读操作码建立批次，使网卡写入本地段。
    return rdma(IBV_WR_RDMA_READ, remoteBuf, localBufs);
  }

  // 将单个本地缓冲区的内容写入远端授权范围。
  CoTryTask<void> rdmaWrite(const RDMARemoteBuf &remoteBuf, RDMABuf &localBuf) {
    // 不转移调用方句柄，按单段视图进入批量写路径。
    return rdmaWrite(remoteBuf, std::span(&localBuf, 1));
  }
  // 将多个本地段顺序写入同一远端连续区。
  CoTryTask<void> rdmaWrite(const RDMARemoteBuf &remoteBuf, std::span<RDMABuf> localBufs) {
    // 以写操作码提交，本地缓冲区在传输完成前仍须有效。
    return rdma(IBV_WR_RDMA_WRITE, remoteBuf, localBufs);
  }

 private:
  // 一个请求对应一条单边 WR，以索引引用批次内的本地段。
  struct RDMAReq {
    // 本条请求访问的远端起始字节地址。
    uint64_t raddr;
    // 对端所选设备为该内存区提供的访问键。
    uint32_t rkey;
    // 第一段在整个批次的缓冲数组中的下标，拆分提交后仍沿用。
    uint32_t localBufFirst;
    // 本条 WR 使用的连续本地段数，受 max_sge 限制。
    uint32_t localBufCnt;

    // 默认构造空描述，实际组装 WR 要求至少有一个本地段。
    RDMAReq()
        : RDMAReq(0, 0, 0, 0) {}
    // 将远端访问参数和本地段区间关联起来。
    RDMAReq(uint64_t raddr, uint32_t rkey, uint32_t localBufFirst, uint32_t localBufCnt)
        : raddr(raddr),
          rkey(rkey),
          localBufFirst(localBufFirst),
          localBufCnt(localBufCnt) {}
  };

 public:
  // 批次持有本地缓冲句柄，提交期间请求数组及其下标必须保持稳定。
  class RDMAReqBatch {
   public:
    // 默认批次没有套接字，使用前须先绑定有效批次。
    RDMAReqBatch()
        : RDMAReqBatch(nullptr, ibv_wr_opcode(-1)) {}
    // 借用套接字并固定本批次全部请求的传输方向。
    RDMAReqBatch(IBSocket *socket, ibv_wr_opcode opcode)
        : socket_(socket),
          opcode_(opcode),
          reqs_(),
          localBufs_() {}

    // 单段重载按值接收句柄，校验通过后移入批次。
    Result<Void> add(const RDMARemoteBuf &remoteBuf, RDMABuf localBuf);
    // 多段重载复制本地句柄并按段数拆分，后续组失败不回滚已追加的组。
    Result<Void> add(RDMARemoteBuf remoteBuf, std::span<RDMABuf> localBufs);

    // 分别按预计 WR 数和本地段数预留容量，二者可能不同。
    void reserve(size_t numReqs, size_t numLocalBufs) {
      // 为远端地址与段区间描述预留空间。
      reqs_.reserve(numReqs);
      // 为所有请求共用的本地句柄数组预留空间。
      localBufs_.reserve(numLocalBufs);
    }

    // 等待提交结束后可清空批次，保留套接字和操作方向。
    void clear() {
      // 清除引用旧段下标的请求。
      reqs_.clear();
      // 释放批次持有的本地缓冲引用。
      localBufs_.clear();
      // 下一批从零累计有效载荷字节数。
      totalBytes_ = 0;
      // 清除上次等待首个提交的耗时。
      waitLatency_ = std::chrono::nanoseconds(0);
      // 清除上次从首次提交到最后完成的耗时。
      transferLatency_ = std::chrono::nanoseconds(0);
    }

    // 供调用方区分从远端读和向远端写。
    ibv_wr_opcode opcode() const { return opcode_; }
    // Total payload bytes added to this batch (sum of local buffer sizes).
    // 返回已追加的本地段总字节数，即使尚未提交也可读取。
    size_t totalBytes() const { return totalBytes_; }
    // If timeout is non-zero and the batch does not complete within it, IBSocketManager's
    // periodic sweep (~200ms resolution) attempts to force the QP to ERROR. Submitted
    // WRs are still awaited until their terminal completions are consumed, keeping
    // their buffers alive. Permanent device/CQ failures can therefore prevent completion;
    // a successful WC racing the timeout may still produce a successful result.
    // 从取得任务到等待结束须保留套接字和批次，期间不能追加、清空或移动批次。
    CoTryTask<void> post(Duration timeout = Duration::zero()) {
      // 非零超时包含等待 WR 额度的时间，扫描发现超期会尝试将整个 QP 置错，批次仍可能成功。
      return socket_->rdmaBatch(opcode_,
                                {reqs_.data(), reqs_.size()},
                                {localBufs_.data(), localBufs_.size()},
                                waitLatency_,
                                transferLatency_,
                                timeout);
    }

    // 非空批次成功后可读取从开始到首次提交的纳秒数。
    std::chrono::nanoseconds waitLatency() const { return waitLatency_; };
    // 非空批次成功后可读取所有提交覆盖的传输时间跨度。
    std::chrono::nanoseconds transferLatency() const { return transferLatency_; };

   private:
    // 套接字由外层连接持有，必须活过批次的异步操作。
    IBSocket *socket_;
    // 同一批中的所有 WR 都使用这个读写方向。
    ibv_wr_opcode opcode_;
    // A single-buffer request, the most common shape, needs no heap storage.
    // 请求描述按追加顺序排列，单条请求可直接放在对象内。
    folly::small_vector<RDMAReq, 1> reqs_;
    // 句柄共享底层注册内存，避免只保留失去所有者的裸地址。
    folly::small_vector<RDMABuf, 1> localBufs_;
    // 按有效段长度累计，clear 时归零。
    size_t totalBytes_ = 0;
    // 成功处理非空批次时由 rdmaBatch 回填等待时间。
    std::chrono::nanoseconds waitLatency_;
    // 记录首尾时间差，多个并发提交的耗时不会逐个相加。
    std::chrono::nanoseconds transferLatency_;
  };

  // 存储写入可用读批次从客户端拉取数据。
  RDMAReqBatch rdmaReadBatch() { return RDMAReqBatch(this, IBV_WR_RDMA_READ); }
  // 用写批次把本地数据推入对端提供的注册区。
  RDMAReqBatch rdmaWriteBatch() { return RDMAReqBatch(this, IBV_WR_RDMA_WRITE); }

  // 存储层按本地设备编号查找设备级并发许可。
  const IBDevice *device() const { return port_.dev(); }
  // 返回连接选定的端口及打开时取得的属性。
  const IBPort &port() const { return port_; }

 private:
  // 当前拆批使用协商的 max_rdma_wr_per_post，此常量未参与计算。
  static constexpr size_t kRDMAPostBatch = 8;

  // 软件连接状态由协商、完成轮询和强制关闭路径共同推进。
  enum class State {
    // 尚未发布主动或被动建连状态。
    INIT,
    // 主动端已创建 QP，协商期间未必能发送。
    CONNECTING,
    // 被动端已投递接收请求，正等待对端首包。
    ACCEPTED,
    // 首包握手完成，允许普通收发和单边操作。
    READY,
    // 收到关闭通知或本地关闭请求已完成。
    CLOSE,
    // 轮询或强制置错已判定连接不可用，仍需消费终结完成项。
    ERROR,
  };

  // 每次链式提交独占一个上下文，由批次协程保活到最后完成。
  struct RDMAPostCtx {
    // 带期限的提交直接挂入本连接链表，退出时按节点摘除。
    folly::IntrusiveListHook timedHook;  // links this post into timedPosts_ while it has a deadline
    // 可选的额度信号量引用，当前提交路径直接使用套接字的 rdmaSem_。
    std::optional<std::reference_wrapper<folly::fibers::BatchSemaphore>> sem;
    // 未立即取得额度时保留已入队的等待节点，直到收到许可。
    std::optional<folly::fibers::BatchSemaphore::Waiter> waiter;

    // 决定整条工作请求链的数据流向。
    ibv_wr_opcode opcode;
    // 当前提交负责的请求子区间，末组可能较短。
    std::span<const RDMAReq> reqs;
    // 保留完整批次视图，使各请求能按原始下标定位本地段。
    std::span<RDMABuf> localBufs;
    // 组装散布表时累计本次提交涉及的字节数。
    size_t bytes = 0;

    // 原链尾或补投的排空 WR 完成时唤醒，额度等待另用 waiter 的信号。
    folly::coro::Baton baton;
    // 保存轮询端看到的首个失败，避免后续冲刷错误覆盖原因。
    ibv_wc_status status = IBV_WC_SUCCESS;
    // If set (non-epoch), IBSocketManager's periodic sweep forces the QP to ERROR when this
    // post is still in flight past the deadline. Registered in IBSocket::timedPosts_.
    // 空时间点表示无需管理器检查，非空时同批各提交共享截止点。
    SteadyTime deadline{};
    // 组装完成后在调用提交函数前记时。
    std::chrono::steady_clock::time_point postBegin;
    // 轮询线程处理末条完成时记时，排除协程恢复调度延迟。
    std::chrono::steady_clock::time_point postEnd;

    // 可选等待封装在已有额度时直接结束。
    CoTask<void> waitSem() {
      // 只有排入信号量队列的节点才需要等待。
      if (waiter.has_value()) {
        // 这里等的是发送队列额度，尚未向硬件提交。
        co_await waiter->baton;
      }
    }

    // 由完成轮询路径保存首次错误并告知调用者是否首次记录。
    bool setError(ibv_wc_status error) {
      // 前序 WR 已经失败时保留原状态。
      if (status == IBV_WC_SUCCESS) {
        // 将首个失败原因留给被唤醒的提交协程。
        status = error;
        // 首次错误即使属于冲刷也需要记录。
        return true;
      }
      // 后续失败不会改变整个提交的返回原因。
      return false;
    }

    // 仅在终结完成到达时发布结束时间并唤醒等待者。
    __attribute__((no_sanitize("thread"))) void finish() {
      // 在发信号前写入时间，恢复后的协程会读取它。
      postEnd = std::chrono::steady_clock::now();
      // 通知后等待方可能立即销毁上下文，此后不再访问成员。
      baton.post();
    }
  };

  // 用本地 WR 标记区分数据、控制消息和单边请求的末项。
  enum class WRType : uint16_t { SEND, RECV, ACK, RDMA, RDMA_LAST, CLOSE, CHECK };

 public:  // note: public to formatter
  // 把类型与计数、槽号或上下文指针编码进 verbs 回传的 wr_id。
  struct WRId : private folly::StampedPtr<void> {
    // 借用带标签指针的布局，让整数负载和指针共用同一字段。
    using Base = folly::StampedPtr<void>;

    // 发送完成携带本次可累计的本地完成槽数。
    static uint64_t send(uint32_t signalCount) { return WRId::pack(signalCount, WRType::SEND); }
    // 接收完成靠槽号找到网卡实际写入的缓冲区。
    static uint64_t recv(uint32_t bufIndex) { return WRId::pack(bufIndex, WRType::RECV); }
    // 本地 ACK 完成释放一个控制额度，有积欠时用于补发下一批 ACK。
    static uint64_t ack() { return WRId::pack(nullptr, WRType::ACK); }
    // 同一链共享上下文，只有末项允许结束等待。
    static uint64_t rdma(RDMAPostCtx *ptr, bool last) {
      // 即使补投的是排空用空写，也用末项标记唤醒原提交者。
      return WRId::pack(ptr, last ? WRType::RDMA_LAST : WRType::RDMA);
    }
    // 本地关闭消息完成时驱动软件状态切换。
    static uint64_t close() { return WRId::pack(nullptr, WRType::CLOSE); }
    // 探测完成时据此解除在途标记。
    static uint64_t check() { return WRId::pack(nullptr, WRType::CHECK); }

    // 将计数或槽号存到指针位置，解码时按整数取回。
    static uint64_t pack(uint32_t val, WRType type) { return Base::pack((void *)(uint64_t)val, (uint16_t)type); }
    // 上下文指针直接随类型写入，不在这里获得所有权。
    static uint64_t pack(void *ptr, WRType type) { return Base::pack(ptr, (uint16_t)type); }

    // 从完成项的原始标识恢复本地提交信息。
    WRId(uint64_t raw)
        : Base{raw} {}

    // 读取标签以选择正确的负载解释方式。
    WRType type() const { return static_cast<WRType>(stamp()); }

    // 提取这次 SEND 完成代表的累计槽数。
    uint32_t sendSignalCount() const {
      // 防止把接收槽号误计为发送完成数量。
      assert(type() == WRType::SEND);
      // 还原编码时放入指针位置的整数。
      return (uint32_t)(uint64_t)ptr();
    }
    // 取回预投接收请求时记录的槽下标。
    uint32_t recvBufIndex() const {
      // 只有接收标识才携带有效接收下标。
      assert(type() == WRType::RECV);
      // 以整数形式交给接收缓冲区定位逻辑。
      return (uint32_t)(uint64_t)ptr();
    }
    // 找到仍由批次协程持有的提交上下文。
    RDMAPostCtx *rdmaPostCtx() const {
      // 普通单边错误和末项完成均可访问同一个上下文。
      assert(type() == WRType::RDMA || type() == WRType::RDMA_LAST);
      // 仅在通知完成之前解引用这个非拥有指针。
      return (RDMAPostCtx *)ptr();
    }

    // 为完成日志按类型解释负载，单边请求只展示地址。
    std::string describe() const {
      // 发送显示累计数，接收显示槽号，控制请求仅需名称。
      switch (type()) {
        case WRType::SEND:
          return fmt::format("[WRType::SEND, signal {}]", sendSignalCount());
        case WRType::RECV:
          return fmt::format("[WRType::RECV, bufIndex {}]", recvBufIndex());
        case WRType::ACK:
          return fmt::format("[WRType::ACK]");
        case WRType::RDMA:
          return fmt::format("[WRType::RDMA, ctx {}]", ptr());
        case WRType::RDMA_LAST:
          return fmt::format("[WRTpe::RDMA_LAST, ctx {}]", ptr());
        case WRType::CLOSE:
          return fmt::format("[WRType::CLOSE]");
        case WRType::CHECK:
          return fmt::format("[WRType::CHECK]");
      }
      // 未知标记违反本地编码约定，断言关闭时保留原始值供排查。
      assert(false);
      return fmt::format("[INVALID 0x{:016x}]", raw);
    }

    // 只比较编码值，同一链的中间项共用上下文和类型，彼此相等。
    bool operator==(const WRId &other) const { return raw == other.raw; }
  };

  // 对端可见的立即数承载 ACK 或关闭通知，与本地 wr_id 分开。
  class ImmData {
    // 高八位保存控制消息类型。
    static constexpr size_t kTypeOffset = 24;
    // 余下二十四位限定一次能表示的确认计数。
    static constexpr uint32_t kValMax = (1 << kTypeOffset) - 1;
    // 解码数据时用掩码去掉高位类型。
    static constexpr uint32_t kValMask = kValMax;
    // 内部按主机字节序保存，交给 verbs 时再转换。
    uint32_t val;

   public:
    // 收到带立即数的完成项后按此类型分派。
    enum class Type : uint8_t {
      // 低位表示对端已经重新投递的接收槽数。
      ACK,
      // 关闭通知不携带槽数，触发读端检查连接状态。
      CLOSE,
    };

    // 从网络序解出立即数，默认零对应零计数确认。
    ImmData(__be32 val = 0)
        : val(folly::Endian::big32(val)) {}

    // 把可归还给发送方的槽数编码为 ACK。
    static ImmData ack(uint32_t count) { return create(Type::ACK, count); }
    // 关闭只使用类型位，数据部分固定为零。
    static ImmData close() { return create(Type::CLOSE, 0); }
    // 合并类型和计数后按网络序送入构造函数。
    static ImmData create(Type type, uint32_t val) {
      // 发送端仅定义了两种控制消息。
      assert(type == Type::ACK || type == Type::CLOSE);
      // 计数越界会污染类型位。
      assert(val <= kValMax);
      // 类型左移到高位，低位保留确认数量。
      return folly::Endian::big32(((uint8_t)type << kTypeOffset) | val);
    }

    // 从主机序值的高八位提取分派标记。
    Type type() const { return Type(val >> kTypeOffset); }
    // 取回低位计数供发送端累计对端额度。
    uint32_t data() const { return val & kValMask; }

    // 完成日志中把控制消息解释为确认数量或关闭通知。
    std::string describe() const {
      // 未识别的类型保留整个十六进制值供排查。
      switch (type()) {
        case Type::ACK:
          return fmt::format("[ACK, count {}]", data());
        case Type::CLOSE:
          return fmt::format("[CLOSE]");
        default:
          return fmt::format("[INVALID 0x{:08x}]", val);
      }
    }

    // 填写工作请求的 imm_data 时转换回网络字节序。
    operator __be32() const { return folly::Endian::big(val); }
  };
  // 确保控制字段可装入 verbs 的四字节立即数。
  static_assert(sizeof(ImmData) == sizeof(__be32));

 private:
  // 统一拥有收发槽所在的连续内存和设备注册句柄，只能移动。
  struct BufferMem : folly::MoveOnly {
    // 注销时必须使用注册这块内存的设备。
    const IBDevice *dev = nullptr;
    // 记录整块分配的字节数，释放时抵消内存统计。
    int64_t total = 0;
    // 指向页对齐分配的起点，空值表示没有待释放内存。
    uint8_t *ptr = nullptr;
    // 注册成功后保存 MR，注册失败时仍需释放底层内存。
    ibv_mr *mr = nullptr;

    // 按槽大小和总槽数分配整块内存，再按 flags 注册设备访问权限。
    static Result<BufferMem> create(const IBDevice *dev, size_t bufSize, size_t bufCnt, unsigned int flags);
    // 空对象允许创建失败时按已取得的资源逐步清理。
    BufferMem() = default;
    // 转移设备、长度、地址及注册句柄，并清空源对象防止重复释放。
    BufferMem(BufferMem &&o)
        : dev(std::exchange(o.dev, nullptr)),
          total(std::exchange(o.total, 0)),
          ptr(std::exchange(o.ptr, nullptr)),
          mr(std::exchange(o.mr, nullptr)) {}
    // 先注销设备映射再归还内存。
    ~BufferMem();
  };

  // 收发两区分别持有同一注册块的非拥有视图。
  class Buffers {
   public:
    // 由 initBufs 划定本区起点、共享 MR、槽宽和槽数。
    void init(uint8_t *ptr, ibv_mr *mr, size_t bufSize, size_t bufCnt) {
      // 记录本区首地址，接收区从发送区末尾开始。
      ptr_ = ptr;
      // 两个区域通过同一注册句柄取得本地访问键。
      mr_ = mr;
      // 后续按此字节步长计算槽地址。
      bufSize_ = bufSize;
      // 保存当前区域可索引的槽数。
      bufCnt_ = bufCnt;
    }

    // 调用方传入区内下标，返回对应槽的首字节。
    uint8_t *getBuf(size_t idx) { return ptr_ + idx * bufSize_; }
    // 组装散布段时读取注册句柄的 lkey。
    ibv_mr *getMr() { return mr_; }
    // 发送端据此回绕，接收端据此预投全部槽。
    size_t getBufCnt() const { return bufCnt_; }
    // 返回单槽容量，供满槽判断及接收长度校验。
    size_t getBufSize() const { return bufSize_; }

   protected:
    // 当前分区的起始地址，释放责任在 BufferMem。
    uint8_t *ptr_ = nullptr;
    // 引用整块内存的注册信息，不单独注销。
    ibv_mr *mr_ = nullptr;
    // 每个相邻槽起点之间的字节距离。
    size_t bufSize_ = 0;
    // 本分区的槽数量，初始为零。
    size_t bufCnt_ = 0;
  };

  // 发送任务推进环头，完成轮询按可复用槽数扩展可用范围。
  class SendBuffers : public Buffers {
   public:
    // 准备首个可写视图，等 QP 进入 RTS 后再发放额度。
    void init(uint8_t *ptr, ibv_mr *mr, size_t bufSize, size_t bufCnt);
    // 按数量一次发布初始槽或回收的槽。
    void push(size_t cnts);
    // 已消费数追上已发放数时暂停复制。
    bool empty();
    // 返回槽号及剩余空间的引用，允许跨次发送继续填充。
    std::pair<size_t, folly::MutableByteRange &> front();
    // 消耗当前槽并把视图切到下一槽，使用前仍须检查额度。
    void pop();

   private:
    // 累计发放的槽数，独立对齐以减少与发送端写入的缓存行争用。
    alignas(folly::hardware_destructive_interference_size) std::atomic<uint64_t> tailIdx_{0};
    // 累计消耗的槽数，仅定位实际内存时才取模。
    alignas(folly::hardware_destructive_interference_size) std::atomic<uint64_t> frontIdx_{0};
    // 发送方独占当前物理槽下标和未填充的尾部区间。
    std::pair<size_t, folly::MutableByteRange> front_;
  };

  // 轮询端发布已接收的槽，读任务持有当前槽直到数据耗尽。
  class RecvBuffers : public Buffers {
   public:
    // 为每个接收槽预留一条完成记录的空间。
    void init(uint8_t *ptr, ibv_mr *mr, size_t bufSize, size_t bufCnt);
    // 只排入槽号和有效字节数，数据留在注册区内。
    void push(uint32_t idx, uint32_t len);
    // 当前无缓存时尝试取下一条完成记录。
    bool empty();
    // 返回当前槽号和可推进的未读区间引用。
    std::pair<size_t, folly::ByteRange &> front();
    // 切换到下一条接收记录，队列暂空时返回假。
    bool pop();

   private:
    // 线程间传递完成记录，消费方读完前不会重新投递对应槽。
    folly::MPMCQueue<std::pair<uint32_t, uint32_t>> queue_;
    // 保存读任务尚未复制完的区间，空值时需要从队列取数据。
    std::optional<std::pair<size_t, folly::ByteRange>> front_;
  };

  // 建连服务需要读取本端协商信息以构造回复。
  friend class IBConnectService;
  friend class test::TestIBSocketPeerIP_PeerIPFromGID_Test;
  friend class test::TestIBSocketPostTimeout;
  friend class test::TestIBSocketCompletionFailure;
  friend class test::TestIBSocketPartialPost;
  friend class test::TestIBSocketSendReady;

  // 对照本机硬件上限和批次之间的约束校验协商值。
  int checkConfig() const;
  // 要求端口已选定、活动且链路类型可用。
  Result<Void> checkPort() const;

  // 单路径建连把故障归因所需的数据借给公共协商过程。
  struct LegacyConnectHealth {
    // 在此运行时刷新路径失败记录或清除过期设备列表。
    IBSocketRuntime &runtime;
    // 按完整地址组归因，避免各 TCP 别名单独降权。
    const AddressList &endpoint;
    // 低于此预算的超时不作为远端网卡故障依据。
    Duration minTimeoutForPathFailure;
    // 可空输出，记录本轮尝试需暂避的超时网卡。
    std::vector<uint64_t> *timedOutNics;
  };
  // 共用 QP 创建、TCP 协商及首包提交，按调用方式分配故障归因职责。
  CoTryTask<void> connectSelectedImpl(serde::ClientContext &ctx,
                                      const IBQueryRsp::Match &match,
                                      Duration timeout,
                                      // 提供总期限时各阶段按剩余时间设置 RPC 超时。
                                      std::optional<SteadyTime> deadline,
                                      // 写回当前阶段以定位失败，成功后清空。
                                      const char *&stage,
                                      // 并行候选不传此结构，统一由连接管理方评估路径。
                                      const LegacyConnectHealth *legacy,
                                      // 需要时向候选调度方报告服务端明确返回的连接失败。
                                      bool *remoteConnectFailed);
  // 收集本端 QP 号、端口、MTU 和链路地址供对端配置。
  Result<IBConnectInfo> getConnectInfo() const;
  // 保存对端协商信息，发布网卡编号并在写锁内更新描述。
  void setPeerInfo(folly::IPAddressV4 ip, const IBConnectInfo &info);

  // ibv_create_qp & ibv_modify_qp
  // 创建完成通道、共享 CQ 和可靠连接 QP，注册端口后初始化缓冲区。
  [[nodiscard]] int qpCreate();
  // 将 QP 切到 INIT 并设置端口、分区键及访问权限。
  [[nodiscard]] int qpInit();
  // 按对端信息切到 RTR，再为每个接收槽预投请求。
  [[nodiscard]] int qpReadyToRecv();
  // 切到 RTS 成功后发布发送资格，并发放数据、单边及 ACK 额度。
  [[nodiscard]] int qpReadyToSend();
  // 此处仅有置错声明，当前强制关闭入口为 forceQpError。
  void qpError();

  // Whether send WRs may be posted to the QP: true once qpReadyToSend() has moved it to
  // RTS. READY implies this, but CONNECTING does not: it is published while the QP is
  // still in INIT and stays there for the whole connect RPC. Providers need not reject
  // an early post (mlx5 queues the WR and rings the doorbell), so a path that may run in
  // CONNECTING must consult this flag instead of relying on ibv_post_send failing.
  // Never cleared: a QP that later enters ERROR accepts posts and flushes them.
  // 判断 QP 是否曾成功进入 RTS，避免协商期间提前排入关闭消息。
  bool qpSendReady() const { return qpSendReady_.load(std::memory_order_acquire); }

  // send、非空单边批次和未读到字节的 recv 在此区分 READY、正常关闭与其他状态。
  Result<Void> checkState();

  // 封装完成通道和队列操作，供同一轮询流程调用。
  struct CQOperations {
    // 从非阻塞通道取一条通知，返回关联队列和上下文。
    int (*getEvent)(ibv_comp_channel *, ibv_cq **, void **) = ibv_get_cq_event;
    // 从指定 CQ 取至多给定数量的工作完成项。
    int (*poll)(ibv_cq *, int, ibv_wc *) = ibv_poll_cq;
    // 重新订阅下一次完成通知。
    int (*requestNotify)(ibv_cq *, int) = ibv_req_notify_cq;
  };
  // 顺序执行取事件、轮询、重订阅和复查，最终合并读写事件。
  Result<Events> pollWith(const CQOperations &ops, uint32_t epollEvents = 0);
  // 累加本轮完成数量并分派各项，负值表示读取 CQ 失败。
  int cqPoll(Events &events, int (*poll)(ibv_cq *, int, ibv_wc *), size_t &completions);
  // 读尽通道通知并按批向设备确认事件。
  int cqGetEvent(int (*getEvent)(ibv_comp_channel *, ibv_cq **, void **));
  // 请求下一次任意完成通知，失败时交由轮询层标错。
  int cqRequestNotify(int (*requestNotify)(ibv_cq *, int));
  // 保存单边失败原因，遇末项错误也要唤醒等待者。
  void wcError(const ibv_wc &wc);
  // 按本地提交标识处理成功完成，并把就绪位并入本轮结果。
  int wcSuccess(const ibv_wc &wc, Events &events);
  // 推进主动端握手并累计本地已完成的数据槽数。
  int onSended(const ibv_wc &wc, Events &events);
  // 推进被动端握手，再按立即数或普通数据分别处理。
  int onRecved(const ibv_wc &wc, Events &events);
  // 归还控制请求额度，有积欠时立即补发一批确认。
  int onAckSended(const ibv_wc &wc, Events &events);
  // 处理单边请求链末项，唤醒等待该次提交的协程。
  int onRDMAFinished(const ibv_wc &wc, Events &events);
  // 解析对端确认或关闭消息，未知类型返回失败。
  int onImmData(ImmData imm, Events &events);

  // 提交函数接收链首地址，并通过输出指针定位首条未接收的 WR。
  using PostSend = decltype(&ibv_post_send);

  // 为数据和控制消息划分共用注册区的收发槽。
  int initBufs();
  // 提交指定发送槽的有效前缀，首包可额外要求完成通知。
  int postSend(uint32_t idx, size_t len, uint32_t flags = 0);
  // 预投接收槽，也用于控制消息处理完毕或数据批次只需补投一个槽时。
  int postRecv(uint32_t idx);
  // Posts the buffers as one chained work request list (one QP lock and doorbell).
  // 一次提交 cnt 个已消费槽，成功后才能向对端确认。
  int postRecvBatch(const uint32_t *idx, size_t cnt);
  // 通过零载荷立即数归还固定一批数据槽。
  int postAck();

  // 管理器可接管内部排空对象并检查单边请求期限。
  friend class IBSocketManager;
  // 在 Transport 释放所有权后继续监听关闭消息的完成。
  class Drainer : public EventLoop::EventHandler, public std::enable_shared_from_this<Drainer> {
   public:
    // 管理器用强引用保留仍在排空的连接。
    using Ptr = std::shared_ptr<Drainer>;
    // 期限索引仅存弱引用，正常关闭后无需等超时释放。
    using WeakPtr = std::weak_ptr<Drainer>;

    // 接管套接字，仅当关闭消息已提交且 QP 仍可发送时返回对象。
    static Ptr create(IBSocket::Ptr socket, std::weak_ptr<IBSocketManager> manager);

    // 独占待排空连接，反向只弱引用管理器以免循环持有。
    Drainer(IBSocket::Ptr socket, std::weak_ptr<IBSocketManager> manager);
    // 最后一个引用释放时结清排空统计并随成员释放套接字。
    ~Drainer() override;

    // 供管理器记录超时淘汰的具体连接。
    std::string describe() const { return socket_->describe(); }

    // 继续使用该套接字的完成通道作为事件源。
    int fd() const override { return socket_->fd(); }
    // 每次通知尝试排空，结束后解除监听并移出管理器。
    void handleEvents(uint32_t /* epollEvents */) override;

   private:
    // 持有 QP 和 CQ 直到关闭完成或被淘汰。
    IBSocket::Ptr socket_;
    // 管理器可能已退出，回调需先尝试提升弱引用。
    std::weak_ptr<IBSocketManager> manager_;
  };
  // Post the CLOSE message. Returns false without posting when the QP cannot send yet
  // (see qpSendReady) or the socket is not in a state that allows a graceful close.
  // 只尝试一次带立即数的关闭通知，返回真表示提交成功。
  bool closeGracefully(PostSend postSend = ibv_post_send);
  // 返回真时可停止监听，返回假时尚未看到关闭或错误。
  bool drain();

  // 将一次连续远端访问转为可拆分的批次操作。
  CoTryTask<void> rdma(ibv_wr_opcode opcode, const RDMARemoteBuf &remoteBuf, std::span<RDMABuf> localBufs) {
    // 让协程帧持有批次，跨越下面的异步等待。
    RDMAReqBatch batch(this, opcode);
    // 校验并保存本地段，失败时不提交任何已追加的前缀。
    CO_RETURN_ON_ERROR(batch.add(remoteBuf, localBufs));
    // 等待整批完成并把错误原样交给调用者。
    co_return co_await batch.post();
  }

  // 按每次 WR 上限拆分批次，等待全部提交结束后回填耗时。
  CoTryTask<void> rdmaBatch(ibv_wr_opcode opcode,
                            const std::span<const RDMAReq> reqs,
                            const std::span<RDMABuf> localBufs,
                            std::chrono::nanoseconds &waitLatency,
                            std::chrono::nanoseconds &transferLatency,
                            Duration postTimeout = Duration::zero());
  // 管理单次提交从排队、检查状态到收到终结完成的全过程。
  CoTryTask<void> rdmaPost(RDMAPostCtx &ctx, PostSend postSend = ibv_post_send);
  // 组装并提交链表，独立返回提交错误和尚须等待完成的标志。
  int rdmaPostWR(RDMAPostCtx &ctx, bool &completionPending, PostSend postSend);

  // Deadline tracking of in-flight RDMA posts (see RDMAReqBatch::post timeout). Each timed
  // post registers itself here for the duration of rdmaPost; IBSocketManager's periodic
  // timerfd sweep calls checkTimedPosts and forces the QP to ERROR on expiration. This
  // avoids any per-post timer/coroutine on the hot path.
  // 将带期限的上下文挂入本连接，首次还需登记套接字。
  void registerTimedPost(RDMAPostCtx *ctx);
  // 在上下文释放前移除链表节点，阻止后续扫描访问。
  void unregisterTimedPost(RDMAPostCtx *ctx);
  // 按本轮统一时刻检查所有提交，超期时尝试置错整个 QP。
  void checkTimedPosts(SteadyTime now);

  // 借用外部配置，运行中可读取更新后的轮询和统计策略。
  const Config &config_;
  // 主动端生成或被动端接收的参数快照，决定本连接的队列和槽容量。
  IBConnectConfig connectConfig_;

  // 被选中的本地端口，提供注册设备和消息大小上限。
  IBPort port_;
  // declared before qp_/cq_/channel_ so buffers are deregistered and freed after the QP is destroyed
  // 按成员逆序析构，确保 QP 销毁后才注销收发内存。
  std::optional<BufferMem> mem_;
  // 通道拥有事件循环所监听的文件描述符。
  std::unique_ptr<ibv_comp_channel, IBDevice::Deleter> channel_;
  // 收发共用的完成队列，销毁前须确认剩余通道事件。
  std::unique_ptr<ibv_cq, IBDevice::Deleter> cq_;
  // 独占可靠连接队列对，先于完成队列释放。
  std::unique_ptr<ibv_qp, IBDevice::Deleter> qp_;

  // 保存建连 TCP 对端地址，可能不同于数据端口地址。
  folly::IPAddressV4 peerIP_;  // IP of TCP socket to setup connection
  // 协商得到的对端设备编号用于选取远端内存键。
  IBConnectInfo peerInfo_;
  // 发布按远端设备名和端口计算的标识，零表示尚未设置。
  std::atomic<uint64_t> remoteNicId_{0};  // set by setPeerInfo
  // 协商时写入连接描述，日志读取时用共享锁复制。
  folly::Synchronized<std::string> describe_;

  // 按本地设备名聚合单边传输统计。
  monitor::TagSet tag_;
  // 细分时加入对端主机名，缺失时回退到协商地址。
  monitor::TagSet peerTag_;

  // 被动端等首包的单调时钟截止点，仅在 ACCEPTED 下检查。
  SteadyTime acceptTimeout_;
  // 完成线程与建连、关闭路径共享的软件连接状态。
  std::atomic<State> state_ = State::INIT;
  // 仅在 RTS 切换成功后置真，后续出错也不回退。
  std::atomic<bool> qpSendReady_ = false;  // QP has reached RTS, see qpSendReady()
  // 标记已发起关闭，协商失败时据此区分本地主动退出。
  std::atomic<bool> closed_ = false;
  // 原子抢占一次关闭尝试，防止显式关闭和后台排空重复投递。
  std::atomic<bool> closeMsgSended_ = false;
  // 已取出但尚未向 verbs 确认的通道事件数。
  size_t unackedEvents_ = 0;
  // 记住是否报告过通道读取异常，后续轮询仍继续收割完成。
  bool cqEventErrorLogged_ = false;
  // 累计读到的通道通知数，用前后差值判断本轮是否有通知。
  uint64_t cqEvents_ = 0;
  // 仅由轮询路径维护连续缺少通知的有效轮次。
  CQNotificationWatchdog cqNotificationWatchdog_;
  // 将本地通知停滞的判定交给 IOWorker 做路径归因。
  std::atomic<bool> cqNotificationStalled_ = false;
  // 强制切换硬件状态失败时保留，供下一轮重试。
  bool cqRecoveryPending_ = false;  // Retry a failed QP transition on subsequent polls.

  // socket send
  // 写任务使用的发送环，轮询端只补充可用额度。
  SendBuffers sendBufs_;
  // 尚未计入批量完成标识的数据 SEND 数，首包即使已单独完成也可能仍在其中。
  size_t sendNotSignaled_ = 0;
  // 本地已完成、尚未与对端确认配对的槽数。
  size_t sendSignaled_ = 0;
  // 对端已归还、尚未与本地完成配对的槽数。
  size_t sendAcked_ = 0;
  // 首次短写时的单调时钟计数，零表示没有待统计的等待。
  std::atomic<uint64_t> sendWaitBufBegin_ = 0;

  // socket recv
  // 保存已完成接收的队列和读任务当前消费位置。
  RecvBuffers recvBufs_;
  // Recv buffers consumed since the last ACK; they are reposted in one batch right before the ACK.
  // 每次至多暂存三十二个槽号，较大确认批次分次重新投递。
  static constexpr uint32_t kMaxRecvPending = 32;
  // 数组中已消费且尚未重新投递的槽数。
  uint32_t recvNotAcked_ = 0;
  // 已经重新投递但还在等凑齐确认批次的槽数。
  uint32_t ackPendingReposted_ = 0;  // consumed, already reposted but not yet ACKed (buf_ack_batch > 32 only)
  // 只记录槽下标，重新投递时从注册区恢复地址。
  std::array<uint32_t, kMaxRecvPending> recvPending_{};
  // 正值为可立即投递的 ACK 条数，零表示额度用尽，负值的绝对值为待补发批数。
  std::atomic<int32_t> ackBufAvailable_ = 0;

  // RDMA
  // 按 WR 条数而非批次数限流，进入 RTS 后才发放初始额度。
  folly::fibers::BatchSemaphore rdmaSem_{0};

  // in-flight RDMA posts with a deadline, swept by IBSocketManager. The socket registers
  // itself in the manager on the first timed post and unregisters in the destructor;
  // per-post bookkeeping only touches this socket-local lock: an O(1) link or
  // unlink of the post's own hook, with no allocation.
  // 在套接字粒度下共同维护提交链表和首次登记状态。
  struct TimedPosts {
    // 侵入链表借用协程上下文，摘除节点后协程才可释放。
    folly::IntrusiveList<RDMAPostCtx, &RDMAPostCtx::timedHook> posts;
    // 锁内抢占首次登记资格，避免并发提交重复注册。
    bool socketRegistered = false;
    // 保留实际接收登记的管理器，析构时向同一实例注销。
    std::shared_ptr<IBSocketManager> manager;
  };
  // 互斥锁保护本连接链表，申请管理器登记锁前必须释放它。
  folly::Synchronized<TimedPosts, std::mutex> timedPosts_;

  // connection count tracking (shared with IBConnectService)
  // 服务端预留名额的共享计数，主动端未持有时无需归还。
  std::shared_ptr<std::atomic<int64_t>> connectionCount_;

  // check
  // 只允许一个未完成的空写探测，成功完成或提交失败时复位。
  std::atomic<bool> checkMsgSended_ = false;

  // Independent QP registration used by local port-down handling.
  // 设备端口掉线时通过此登记访问 QP，析构前先清空其中的指针。
  IBDevice::PortSocketRegistrationPtr portRegistration_;
};

// 通过同一周期定时器清理关闭超时的连接并检查单边操作期限。
class IBSocketManager : public EventLoop::EventHandler, public std::enable_shared_from_this<IBSocketManager> {
 public:
  // 创建并启动定时描述符，交给 IBManager 的事件循环监听。
  static std::shared_ptr<IBSocketManager> create();

  // 接管已设置周期的文件描述符，由包装器负责关闭。
  IBSocketManager(int fd)
      : timer_(fd) {}

  // 停机时短暂等待自然排空，再释放集合中的强引用。
  void stopAndJoin();

  // 接收 Transport 移交的套接字，尝试异步关闭或直接释放。
  void close(IBSocket::Ptr socket);

  // Registry of sockets that have (or had) timed RDMA posts (see IBSocket::timedPosts_).
  // The periodic sweep in handleEvents force-errors QPs with expired in-flight posts.
  // A registered socket must unregister before destruction.
  // 在登记锁内保存裸指针，扫描期间析构注销必须等待。
  void registerTimedPostSocket(IBSocket *socket) { timedPostSockets_.lock()->insert(socket); }
  // 返回后新的扫描无法再访问该套接字。
  void unregisterTimedPostSocket(IBSocket *socket) { timedPostSockets_.lock()->erase(socket); }

  // 事件循环监听单调时钟定时器，独立于各连接完成通道。
  int fd() const override { return timer_; }
  // 消费定时事件，先淘汰排空对象，再逐连接检查超期请求。
  void handleEvents(uint32_t /* events */) override;

 private:
  // 允许排空回调在收到关闭完成时主动移出集合。
  friend class IBSocket::Drainer;
  // 在集合锁内撤掉强引用，期限表中的弱引用留待扫描清理。
  void remove(IBSocket::Drainer::Ptr drainer) { drainers_.lock()->erase(drainer); }

  // 管理周期扫描所用的定时器生命周期。
  FdWrapper timer_;
  // 强引用集合由新增、正常完成和超时淘汰路径共同加锁修改。
  folly::Synchronized<std::set<IBSocket::Drainer::Ptr>, std::mutex> drainers_;
  // 按截止时刻排序并允许同一时刻对应多个待关闭连接。
  folly::Synchronized<std::multimap<SteadyTime, IBSocket::Drainer::WeakPtr>, std::mutex> deadlines_;
  // 扫描持锁遍历裸指针，析构通过同一把锁注销后才能释放成员。
  folly::Synchronized<std::set<IBSocket *>, std::mutex> timedPostSockets_;
};

}  // namespace net
}  // namespace hf3fs
