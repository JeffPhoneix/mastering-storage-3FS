#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/IPAddressV4.h>
#include <folly/Likely.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/detail/IPAddressSource.h>
#include <folly/logging/xlog.h>
#include <gtest/gtest_prod.h>
#include <infiniband/verbs.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <set>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/net/EventLoop.h"
#include "common/net/IfAddrs.h"
#include "common/net/ib/CQVectorSelector.h"
#include "common/utils/Address.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/StrongType.h"

namespace hf3fs::net {

class TestIBNotInitialized;
class TestIBDevice;

// FUSE 和服务启动时传入这组进程级配置，设备枚举与后续建连共用它。
class IBConfig : public ConfigBase<IBConfig> {
 public:
  // 无法从地址或默认配置确定区域时使用此名称，管理器不会把它加入区域索引。
  static constexpr std::string_view kUnknownZone = "UNKNOWN";
  // 用 IPv4 地址和前缀长度统一表示本地分区规则与远端地址过滤条件。
  class Network : public folly::CIDRNetworkV4 {
   public:
    // 只接受 IPv4 网段，非 IPv4 或解析时捕获的 std::runtime_error 转为 kInvalidArg。
    static Result<Network> from(std::string_view str);
    // 保留 Folly 已解析的地址与前缀，供子网匹配直接使用。
    Network(folly::CIDRNetworkV4 network)
        : folly::CIDRNetworkV4(network) {}
    // 取出用于 inSubnet 比较的网络地址。
    folly::IPAddressV4 ip() const { return first; }
    // 返回前缀位数，调用方无需再拆分点分掩码。
    uint8_t mask() const { return second; }
    // 以配置可读的 CIDR 形式输出地址和前缀。
    std::string toString() const { return fmt::format("{}/{}", ip().str(), mask()); }
  };

  // 一条规则可将同一网段归入多个区域，重叠规则也会参与匹配。
  class Subnet : public ConfigBase<Subnet> {
    // 接口地址和映射为 IPv4 的 GID 都按此前缀判断归属。
    CONFIG_ITEM(subnet, Network({}));
    // 至少配置一个区域，按对端地址推断时优先尝试列表靠前的名称。
    CONFIG_ITEM(network_zones, std::vector<std::string>{std::string(kUnknownZone)}, [](auto &v) { return !v.empty(); });
  };

  // Process-wide policy, captured when devices are opened. ROUND_ROBIN starts
  // at a random offset; PROCESS_RANDOM keeps one random vector per device.
  // Changing this policy requires restarting the process.
  // 为未自行指定策略的连接确定创建完成队列时使用的向量策略。
  CONFIG_ITEM(cq_vector_strategy, CQVectorStrategy::ROUND_ROBIN, [](CQVectorStrategy strategy) {
    // 进程级策略已是继承终点，不能再次指定继承。
    return strategy != CQVectorStrategy::INHERIT;
  });
  // Keeps ROUND_ROBIN and PROCESS_RANDOM off vector 0 unless the device has only one vector. ZERO, and releases
  // before these strategies, put every CQ on vector 0, so the CPU handling its IRQ is the busiest; on hosts where
  // it was pinned to a CPU busy with softirqs, completions there waited 1-2 ms. Captured when devices are opened.
  // 自动构造候选集时默认避开零号向量，只有一个向量时仍用零号。
  CONFIG_ITEM(cq_vector_skip_zero, true);
  // Completion vectors ROUND_ROBIN and PROCESS_RANDOM choose from, e.g. to confine RDMA completion IRQs to the CPUs
  // those vectors' IRQs are pinned to. Empty uses every vector, minus vector 0 under cq_vector_skip_zero; non-empty
  // ignores cq_vector_skip_zero. A device with usable ports but without every listed vector fails to open. Captured
  // when devices are opened.
  // 显式列表覆盖自动筛选，设备必须支持其中每个编号才能使用其端口。
  CONFIG_ITEM(cq_vectors, std::vector<uint32_t>());

  // 仅允许枚举成功后筛选结果为空，无法枚举或系统没有设备仍会报错。
  CONFIG_ITEM(allow_no_usable_devices, false);
  // 启动时跳过非活动端口后，后台刷新也不会再将它加入端口表。
  CONFIG_ITEM(skip_inactive_ports, true);
  // 单台设备打开失败时允许继续枚举其余设备。
  CONFIG_ITEM(skip_unusable_device, true);

  // 关闭后，任一入选端口只有 UNKNOWN 就拒绝整台设备，选路时也要求两端区域有交集。
  CONFIG_ITEM(allow_unknown_zone, true);
  // 空列表放行全部端口，否则匹配设备名或该端口对应的网络接口名。
  CONFIG_ITEM(device_filter, std::vector<std::string>());
  // 无区域匹配时使用非空默认值，美元符号开头表示从环境变量取值。
  CONFIG_ITEM(default_network_zone, std::string(kUnknownZone), [](auto &v) { return !v.empty(); });
  // 按配置顺序匹配对端地址，同时为本地 GID 建立区域映射。
  CONFIG_ITEM(subnets, std::vector<Subnet>());
  // 启用时在首次打开设备前请求 verbs 初始化 fork 支持。
  CONFIG_ITEM(fork_safe, true);
  // 原生 IB 连接未指定分区键索引时从这里取值。
  CONFIG_ITEM(default_pkey_index, uint16_t(0));
  // 以太网端口单独选择默认分区键表项。
  CONFIG_ITEM(default_roce_pkey_index, uint16_t(0));  // for RoCE, should just use default value 0
  // CONFIG_ITEM(default_gid_index, uint8_t(0));      // for RoCE
  // 连接未覆盖流量类别时使用此值填写 RoCE 路由参数。
  CONFIG_ITEM(default_traffic_class, uint8_t(0));  // for RoCE
  // 启用且本轮有原生 IB 匹配时只在其中选路，即使随后排除全部路径也不改选 RoCE。
  CONFIG_ITEM(prefer_ibdevice, true);              // prefer use ibdevice instead of RoCE device.
  // 控制延迟关闭队列的淘汰水位，积压超过其一点五倍时可跳过排空。
  CONFIG_ITEM(max_draining_sockets, 4096u, ConfigCheckers::checkPositive);
  // 管理器就绪后，AppInfo 按非空网段列表筛选远端地址，无一匹配时清空候选。
  CONFIG_ITEM(remote_address_filter, std::vector<Network>());
  // On a local port-down event (IBV_EVENT_PORT_ERR / IBV_EVENT_DEVICE_FATAL), immediately
  // force all QPs on the affected port to ERROR. Pending work is flushed and transports
  // observe the failure at once, so peers/retries fail over to another NIC instead of
  // waiting out QP timeouts.
  // 控制掉线事件、属性刷新及新 QP 登记时的主动置错，关闭后仍会更新端口和设备故障状态。
  CONFIG_ITEM(close_connections_on_port_down, true);
};

// 建连时返回的端口对象会持有设备并保存本次查询结果。
class IBPort;
// 由进程级管理器组织设备发现、事件监听和停止顺序。
class IBManager;
// 每个已打开的设备共享一套 verbs 上下文和保护域，供多个端口及连接使用。
class IBDevice : public std::enable_shared_from_this<IBDevice> {
 public:
  // 管理器和事件处理器共同持有设备，端口也可延长其寿命。
  using Ptr = std::shared_ptr<IBDevice>;
  // 设备配置与管理器启动时接收的配置使用相同类型。
  using Config = IBConfig;
  // 以设备名和物理端口号为键，查到系统网络接口名后才能关联接口地址。
  using IB2NetMap = std::map<std::pair<std::string, uint8_t>, std::string>;

  // 客户端比较累计值以丢弃旧连接，应用主循环也会检查是否发生过致命故障。
  static std::atomic<uint64_t> fatalEvent;

  // 设备表中的端口保留启动时的拓扑信息和可独立刷新的实时属性。
  struct Port {
    // 取自 IfAddrs 首次加载的同名接口 IPv4 记录，刷新端口属性不会更新此表。
    std::vector<folly::IPAddressV4> addrs;
    // 握手直接比较两端的区域集合，默认区域也能参与求交，但未必对应本地 RoCEv2 GID。
    std::set<std::string> zones;
    // 每个端口独立加锁，事件和轮询更新时读者只能取到完整的属性快照。
    mutable folly::Synchronized<ibv_port_attr> attr;
  };

  // 为设备和套接字的独占句柄配对 verbs 释放函数，失败时记录返回码。
  struct Deleter {
    // 设备销毁时先归还保护域，再由上下文成员关闭设备。
    void operator()(ibv_pd *pd) const {
      // 释放由 ibv_alloc_pd 取得的保护域，依赖它的 MR 和 QP 应已释放。
      auto ret = ibv_dealloc_pd(pd);
      XLOGF_IF(CRITICAL, ret != 0, "ibv_dealloc_pd failed {}", ret);
    }
    // 设备的最后一个持有者退出后关闭 verbs 上下文。
    void operator()(ibv_context *context) const {
      // 关闭上下文也结束对其异步事件描述符的使用。
      auto ret = ibv_close_device(context);
      XLOGF_IF(CRITICAL, ret != 0, "ibv_close_device failed {}", ret);
    }
    // 套接字释放队列对后再销毁收发共用的完成队列。
    void operator()(ibv_cq *cq) const {
      // 将完成队列交还驱动，失败只记日志。
      auto ret = ibv_destroy_cq(cq);
      XLOGF_IF(CRITICAL, ret != 0, "ibv_destroy_cq failed {}", ret);
    }
    // 套接字析构先清除注册项内的借用指针，再销毁队列对。
    void operator()(ibv_qp *qp) const {
      // 此处释放实际 QP，端口故障扫描只修改其状态。
      auto ret = ibv_destroy_qp(qp);
      XLOGF_IF(CRITICAL, ret != 0, "ibv_destroy_qp failed {}", ret);
    }
    // 完成队列销毁后才轮到它使用的通知通道。
    void operator()(ibv_comp_channel *channel) const {
      // 由 verbs 回收通道及其通知描述符。
      auto ret = ibv_destroy_comp_channel(channel);
      XLOGF_IF(CRITICAL, ret != 0, "ibv_destroy_comp_channel failed {}", ret);
    }
  };

  // RDMABuf 的 MR 和远端密钥数组按设备编号索引，容量固定为四。
  static constexpr size_t kMaxDeviceCnt = 4;
  // RDMABuf::Inner 注册和析构都遍历此表，需在管理器清表前销毁仍带注册的块。
  static const std::vector<IBDevice::Ptr> &all();
  // 按触发原因记录实时设备和地址，诊断失败不会向调用者抛出异常。
  static void dumpAllDevices(std::string_view reason) noexcept;
  // 服务端用握手请求中的目标设备编号查找本机设备。
  static IBDevice::Ptr get(uint8_t devId) {
    // 编号等于设备数时会越过此判断，随后 at 抛出 std::out_of_range，握手方收不到空指针。
    if (all().size() < devId) {
      // 返回空指针让握手服务报告找不到目标设备。
      return nullptr;
    }
    // 复制共享指针，使调用方在查找后仍持有设备。
    return all().at(devId);
  }

  // 返回本轮枚举中已接纳设备的连续下标，供请求选择对应的密钥。
  uint8_t id() const { return devId_; }
  // 返回握手校验和接口映射共同使用的 verbs 设备名。
  const std::string &name() const { return name_; }
  // 借用打开时取得的硬件能力，端口实时状态另行查询。
  const ibv_device_attr &attr() const { return attr_; }
  // 暴露借用的上下文供创建完成队列和查询 GID，所有权仍归设备。
  ibv_context *context() const { return context_.get(); }
  // 建立 QP 前选择完成通知向量，空结果会让套接字放弃创建 CQ。
  std::optional<int> selectCQVector(CQVectorStrategy overrideStrategy = CQVectorStrategy::INHERIT) const {
    // 仅在连接指定继承时采用设备默认策略，各端口共享轮询进度。
    return cqVectorSelector_->select(overrideStrategy, cqVectorStrategy_);
  }
  // 旧版 verbs 查询 GID 类型时使用此驱动编号，缺失时可尝试 sysfs。
  std::optional<uint32_t> gidDriverId() const { return gidDriverId_; }
  // 套接字用此保护域创建 QP，以便使用同域注册的本地内存。
  ibv_pd *pd() const { return pd_.get(); }
  // 返回启动时纳入的物理端口表，读取其中的可变属性仍需加锁。
  const std::map<uint8_t, Port> &ports() const { return ports_; }

  // Open a port and pick the local RoCEv2 GID for a connection. GID priority:
  //   1. `zone` — the zone the peer negotiated and reported via connect,
  //   2. a zone inferred from `peerGid`'s IP,
  //   3. the port's default GID.
  // When `chosenZone` is non-null, it is set to the zone whose GID was actually used
  // (empty when the default GID fell back, or on a non-RoCE port).
  // 成功时才写回 chosenZone，回退到默认 GID 或使用原生 IB 时写空串，活动性由 IBSocket::checkPort 检查。
  Result<IBPort> openPort(size_t portNum,
                          const std::string &zone = "",
                          std::optional<ibv_gid> peerGid = {},
                          std::string *chosenZone = nullptr) const;

  // Best-effort physical link speed of this device in Gbit/sec, derived from the active
  // ports' (active_speed x active_width). Returns the maximum across active ports, or 0 if
  // it cannot be determined (e.g. no active port). Useful for deriving a bandwidth budget
  // as a fraction of the line rate.
  // 返回最快活动端口的估算线速，存储端将其换算为每秒字节数。
  uint64_t linkSpeedGbps() const;
  // 按指定端口估算带宽，端口缺失、未激活或编码未知时返回零。
  uint64_t linkSpeedGbps(uint8_t portNum) const;

  // 在本设备保护域注册从 addr 起的 length 字节，失败返回空指针，成功后调用方负责维持内存并注销 MR。
  ibv_mr *regMemory(void *addr, size_t length, int access) const;
  // 传入仍有效的注册句柄，返回 verbs 注销状态，底层缓冲区另由持有者释放。
  int deregMemory(ibv_mr *mr) const;

  // ===== live socket registry (port-down handling) =====
  // QPs register per local port once created. The registry owns independent
  // registration objects instead of IBSocket pointers, so socket destruction can
  // clear the QP under lock before releasing its verbs resources.

  // 用独立注册项协调端口故障扫描与套接字销毁，扫描无需持有套接字。
  class PortSocketRegistration {
   public:
    // Returns true if a live QP was present and an error transition was attempted.
    // 返回值只表示找到活的 QP 并尝试切换状态，不能据此判断完成队列已排空。
    bool forceQpError() const;
    // 套接字释放 QP 前清空借用指针，使已有快照也能发现它已失效。
    void clear();

   private:
    // 只有设备注册路径能为新建的 QP 创建注册项。
    friend class IBDevice;
    // 记录由套接字独占的 QP，注册项自身不负责销毁它。
    explicit PortSocketRegistration(ibv_qp *qp)
        : qp_(qp) {}

    // 同一把互斥锁覆盖修改 QP 的整个调用和析构时的清空操作。
    mutable folly::Synchronized<ibv_qp *, std::mutex> qp_;
  };
  // 注册表、套接字和扫描快照可分别持有同一注册项。
  using PortSocketRegistrationPtr = std::shared_ptr<PortSocketRegistration>;

  // Registration is serialized with closeSocketsOnPort and immediately errors a new
  // QP if the live port state is already down, preventing a missed port-down event.
  // qpCreate 在初始化收发缓冲区前登记 QP，即使后续建连失败，套接字析构也要清空并移除登记项。
  PortSocketRegistrationPtr registerSocket(ibv_qp *qp, uint8_t portNum) const;
  // 从指定端口移除凭据，已复制到扫描快照的引用仍可存在。
  void unregisterSocket(const PortSocketRegistrationPtr &registration, uint8_t portNum) const;

  // Force all registered sockets on this port to QP ERROR. Returns the number of
  // sockets affected. [thread-safe]
  // 对该端口的注册快照逐项尝试置错，返回尝试次数。
  size_t closeSocketsOnPort(uint8_t portNum) const;

 private:
  // 管理器负责打开设备并安装私有事件处理器。
  friend class IBManager;
  friend class TestIBAsyncEvent;
  // 定时补查异步事件和各端口属性，弥补通知遗漏。
  class BackgroundRunner;
  // 单台设备的异步描述符就绪时立即消费事件。
  class AsyncEventHandler;

  // 枚举并筛选设备，返回的顺序决定缓冲区注册时的设备编号。
  static Result<std::vector<IBDevice::Ptr>> openAll(const IBConfig &config);
  // 为候选设备建立上下文和保护域，再按接口映射、地址及配置筛选端口。
  static Result<IBDevice::Ptr> open(ibv_device *dev,
                                    uint8_t devId,
                                    std::map<std::pair<std::string, uint8_t>, std::string> ib2net,
                                    std::multimap<std::string, IfAddrs::Addr> ifaddrs,
                                    const IBConfig &config);

  FRIEND_TEST(TestIBDevice, IBConfig);
  // 通过设备名与端口号关联网络接口，返回同名接口下的 IPv4 地址。
  static std::vector<folly::IPAddressV4> getIBPortAddrs(const IB2NetMap &ibdev2netdev,
                                                        const IfAddrs::Map &ifaddrs,
                                                        const std::string &devName,
                                                        uint8_t portNum);
  // 对所有地址和子网规则取区域并集，空集留给调用方决定如何回退。
  static std::set<std::string> getZonesByAddrs(std::vector<folly::IPAddressV4> addrs,
                                               const IBConfig &config,
                                               const std::string &devName,
                                               uint8_t portNum);
  // 地址无法定位区域时解析默认配置，环境变量缺失时返回未知区域。
  static std::set<std::string> getDefaultZone(const IBConfig &config, const std::string &devName, uint8_t portNum);

  // 按实时表长记录指定端口的全部 GID，单个槽位失败仍可继续。
  static void dumpGidTable(ibv_context *context,
                           std::string_view name,
                           std::optional<uint32_t> driverId,
                           uint8_t port,
                           const ibv_port_attr &attr,
                           std::string_view reason) noexcept;

  // 默认从非阻塞设备描述符取事件，每个成功取出的事件都需确认。
  void checkAsyncEvent(int (*getEvent)(ibv_context *, ibv_async_event *) = ::ibv_get_async_event) const;
  // 按事件类别更新故障状态，指定的诊断回调可替代全设备转储。
  void handleAsyncEvent(const ibv_async_event &event, void (*dumpDevices)(std::string_view) noexcept = nullptr) const;
  // 先将已管理端口的缓存状态置为掉线，避免后续查询失败时继续沿用活动状态。
  void markPortDown(uint8_t portNum) const;
  // 在端口写锁内重查硬件属性，必要时解锁后通知该端口上的连接。
  Result<Void> updatePort(size_t portNum) const;

  // 由已接纳设备数量分配，零是首台设备的有效编号。
  uint8_t devId_ = 0;
  // 复制设备名以便枚举列表释放后仍能匹配握手请求。
  std::string name_;
  // 持有打开的设备上下文，声明在保护域之前以便最后关闭。
  std::unique_ptr<ibv_context, Deleter> context_;
  // 兼容查询路径缓存的驱动编号，使用扩展查询时可以为空。
  std::optional<uint32_t> gidDriverId_;
  // 设备打开时固定的进程默认完成向量策略。
  CQVectorStrategy cqVectorStrategy_ = CQVectorStrategy::ROUND_ROBIN;
  // 各连接共用候选向量和原子轮询下标。
  std::unique_ptr<CQVectorSelector> cqVectorSelector_;
  // 同一设备上的内存注册与队列对共用此保护域。
  std::unique_ptr<ibv_pd, Deleter> pd_;
  // 启动查询得到的设备能力，其中物理端口数限定枚举范围。
  ibv_device_attr attr_;
  // 物理端口号从一开始，过滤掉的端口在表中没有占位。
  std::map<uint8_t, Port> ports_;
  // A fatal device cannot be recovered by refreshing its port attributes.
  // 致命事件一旦置位，本设备对象就拒绝后续开端口和属性刷新。
  mutable std::atomic<bool> deviceFailed_{false};

  // Live QP registrations per port (see registerSocket).
  // 按共享所有权区分注册项，即使 QP 指针已清空也能定位原条目。
  using PortSocketSet = std::set<PortSocketRegistrationPtr, std::owner_less<PortSocketRegistrationPtr>>;
  // 设备级互斥锁保护端口号到注册集合的映射，扫描复制集合后释放它。
  mutable folly::Synchronized<std::map<uint8_t, PortSocketSet>, std::mutex> portSockets_;
};

// 为一条连接保存设备引用、端口属性和本地源 GID，后续刷新不会改写快照。
class IBPort {
 public:
  // 默认参数构造未绑定端口，绑定 RoCE 端口时必须同时提供 GID 及表下标。
  IBPort(std::shared_ptr<const IBDevice> dev = {},
         uint8_t portNum = 0,
         ibv_port_attr attr = {},
         std::optional<std::pair<ibv_gid, uint8_t>> rocev2Gid = {});

  // 返回 QP 配置和故障注册使用的本地物理端口号。
  uint8_t portNum() const { return portNum_; }
  // 借用快照持有的设备，未绑定时返回空指针。
  const IBDevice *dev() const { return dev_.get(); }
  // 复制开端口时的属性，供连接检查链路状态与 MTU。
  const ibv_port_attr attr() const { return attr_; }
  // 按绑定端口回查设备持有的地址列表，默认构造的对象不能调用。
  const std::vector<folly::IPAddressV4> &addrs() const { return dev_->ports().at(portNum_).addrs; }
  // 取得该端口全部候选区域，实际选中的源地址区域由 openPort 另行返回。
  const std::set<std::string> &zones() const { return dev_->ports().at(portNum_).zones; }

  // 以太网链路使用 RoCE 的全局路由参数。
  bool isRoCE() const { return attr().link_layer == IBV_LINK_LAYER_ETHERNET; }
  // 原生 IB 链路走基于本地标识符的寻址路径。
  bool isInfiniband() const { return attr().link_layer == IBV_LINK_LAYER_INFINIBAND; }
  // 建连检查接受活动和延迟活动两种状态。
  bool isActive() const { return attr().state == IBV_PORT_ACTIVE || attr().state == IBV_PORT_ACTIVE_DEFER; }
  // 握手发送 GID 值，配置全局路由时使用同一表项的源索引。
  std::pair<ibv_gid, uint8_t> getRoCEv2Gid() const {
    // 原生 IB 快照没有此路由信息，误用触发致命日志。
    XLOGF_IF(FATAL, !isRoCE(), "port is not RoCE");
    // 绑定的 RoCE 快照在构造时已检查可选值存在。
    return *rocev2Gid_;
  }

  // 布尔判断只验证已绑定设备和非零端口，链路是否活动还需单独判断。
  operator bool() const { return dev_ && portNum_ != 0; }

 private:
  // 保持设备及其上下文存活，供套接字使用借出的 verbs 资源。
  std::shared_ptr<const IBDevice> dev_;
  // 零表示尚未绑定物理端口。
  uint8_t portNum_;
  // 保存本次查询结果，独立于设备表中受锁保护的属性。
  ibv_port_attr attr_;
  // 仅 RoCE 连接需要同时保存源地址与其硬件表位置。
  std::optional<std::pair<ibv_gid, uint8_t>> rocev2Gid_;
};

// 关闭时由传输层移交独占所有权的连接对象。
class IBSocket;
// 管理等待排空的连接和带超时的 RDMA 提交。
class IBSocketManager;

// 为进程统一管理设备、区域索引以及异步事件线程。
class IBManager {
 public:
  // 所有静态入口访问同一个管理器，首次调用才构造。
  static IBManager &instance() {
    // 局部静态实例退出时也会执行资源回收。
    static IBManager instance;
    // 返回引用使启动、查找与关闭作用于同一组设备。
    return instance;
  }
  // 用传入配置启动一次，已启动时直接成功且不替换配置。
  static Result<Void> start(IBConfig config) { return instance().startImpl(config); }
  // 停止事件处理并撤销管理器对设备的引用。
  static void stop() { return instance().reset(); }
  // 接管 Transport 移出的套接字，允许后台等待关闭完成。
  static void close(std::unique_ptr<IBSocket> socket);
  // 查询启动流程是否已完成，此标志不锁定设备容器。
  static bool initialized() { return instance().inited_; }
  // 提供共享引用供连接登记有超时的提交，未创建或停止后可为空。
  static std::shared_ptr<IBSocketManager> socketManager() { return instance().socketManager_; }

  // 静态实例析构复用显式停止的清理顺序。
  ~IBManager();

  // 调用方遍历的是管理器持有的列表，应在停止清空前完成访问。
  const std::vector<IBDevice::Ptr> &allDevices() const { return devices_; }
  // 索引副本会继续持有设备，握手选路则由 IBQueryRsp::findMatchDevices 直接遍历端口表。
  const std::multimap<std::string, std::pair<IBDevice::Ptr, uint8_t>> zone2port() const { return zone2port_; }
  // 建连和故障路径读取启动时保存的配置。
  const auto &config() const { return config_; }

 private:
  // 仅允许单例入口构造初始未启动的管理器。
  IBManager();

  // 启动中途出错和正常停止共用此清理路径。
  void reset();

  // 依次初始化 verbs、打开设备、安装事件处理器并建立区域索引。
  Result<Void> startImpl(IBConfig config);
  // 内部停止入口同样撤销当前运行状态。
  void stopImpl() { return reset(); }
  // 套接字管理器不存在时由参数离开作用域直接销毁连接。
  void closeImpl(std::unique_ptr<IBSocket> socket);

  // 套接字管理器需要访问事件循环以监听和移除排空中的连接。
  friend class IBSocketManager;

  // 保存本次启动参数，供后续 GID 匹配和断链策略查询。
  IBConfig config_;
  // 监听和索引就绪后置位，清理前复位，调用方仍须串行安排启动和停止。
  std::atomic<bool> inited_ = false;
  // 下标与本地设备编号一致，缓冲区按此顺序注册。
  std::vector<IBDevice::Ptr> devices_;
  // 一个已知区域可对应多个端口，UNKNOWN 不进入此表。
  std::multimap<std::string, std::pair<IBDevice::Ptr, uint8_t>> zone2port_;
  // 同一循环分发设备通知、定时巡检和套接字排空事件。
  std::shared_ptr<EventLoop> eventLoop_;
  // 持有排空队列及超时扫描器，退出时先给连接留出排空时间。
  std::shared_ptr<IBSocketManager> socketManager_;
  // 持有巡检定时器，避免事件循环中的弱引用提前失效。
  std::shared_ptr<IBDevice::BackgroundRunner> devBgRunner_;
  // 为每台设备保留一个强引用，直到事件线程退出后才释放。
  std::vector<std::shared_ptr<IBDevice::AsyncEventHandler>> devEventHandlers_;
};
}  // namespace hf3fs::net

FMT_BEGIN_NAMESPACE

// 将链路层编码转换为端口日志中可辨别的寻址方式。
inline std::string_view ibvLinklayerName(int linklayer) {
  // 原生 IB 和以太网分别命名，其余编码统一显示为未指定。
  switch (linklayer) {
    case IBV_LINK_LAYER_INFINIBAND:
      return "INFINIBAND";
    case IBV_LINK_LAYER_ETHERNET:
      return "ETHERNET";
    default:
      return "UNSPECIFIED";
  }
}

// 把端口状态快照转换为日志名称，便于对照刷新前后的状态。
inline std::string_view ibvPortStateName(ibv_port_state state) {
  // 保留两种活动状态的区别，未识别的状态使用未知标记。
  switch (state) {
    case IBV_PORT_NOP:
      return "NOP";
    case IBV_PORT_DOWN:
      return "DOWN";
    case IBV_PORT_INIT:
      return "INIT";
    case IBV_PORT_ARMED:
      return "ARMED";
    case IBV_PORT_ACTIVE:
      return "ACTIVE";
    case IBV_PORT_ACTIVE_DEFER:
      return "ACTIVE_DEFER";
    default:
      return "UNKNOWN";
  }
}

// 为 GID 提供按原始字节排列的日志表示。
template <>
struct formatter<ibv_gid> : formatter<std::string_view> {
  template <typename FormatContext>
  // 以十六进制逐字节输出，便于对照设备 GID 表。
  auto format(const ibv_gid &gid, FormatContext &ctx) const {
    std::string str = fmt::format("{:x}", fmt::join(&gid.raw[0], &gid.raw[sizeof(gid.raw)], ":"));
    return formatter<std::string_view>::format(str, ctx);
  }
};

// 让端口地址列表可直接通过 fmt 拼接。
template <>
struct formatter<folly::IPAddressV4> : formatter<std::string_view> {
  template <typename FormatContext>
  // 使用 Folly 的 IPv4 文本表示写入调用方的格式化上下文。
  auto format(const folly::IPAddressV4 &ipv4, FormatContext &ctx) const {
    return formatter<std::string_view>::format(ipv4.str(), ctx);
  }
};

// 端口刷新日志展示用于判断属性变化的四个字段。
template <>
struct formatter<ibv_port_attr> : formatter<std::string_view> {
  template <typename FormatContext>
  // 同时输出链路类型、状态、本地标识符和当前 MTU。
  auto format(const ibv_port_attr &attr, FormatContext &ctx) const {
    std::string str = fmt::format("{{linklayer: {}, state: {}, lid: {}, mtu: {}}}",
                                  ibvLinklayerName(attr.link_layer),
                                  ibvPortStateName(attr.state),
                                  attr.lid,
                                  magic_enum::enum_name(attr.active_mtu));
    return formatter<std::string_view>::format(str, ctx);
  }
};

// 连接日志将本次端口快照与设备保存的拓扑信息一并展示。
template <>
struct formatter<hf3fs::net::IBPort> : formatter<std::string_view> {
  template <typename FormatContext>
  // 格式化时需要有效设备引用和已纳入设备表的端口号。
  auto format(const hf3fs::net::IBPort &port, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(),
                          "{{{}:{}, ifaddrs [{}], zones [{}], {}, {}}}",
                          port.dev()->name(),
                          port.portNum(),
                          fmt::join(port.addrs().begin(), port.addrs().end(), ";"),
                          fmt::join(port.zones().begin(), port.zones().end(), ";"),
                          ibvLinklayerName(port.attr().link_layer),
                          ibvPortStateName(port.attr().state));
  }
};

// 让区域匹配日志可以直接输出命中的网络规则。
template <>
struct formatter<hf3fs::net::IBDevice::Config::Network> : formatter<std::string_view> {
  template <typename FormatContext>
  // 将地址和前缀位数写成可与配置对照的 CIDR 文本。
  auto format(const hf3fs::net::IBDevice::Config::Network &network, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}/{}", network.ip().str(), network.mask());
  }
};

FMT_END_NAMESPACE
