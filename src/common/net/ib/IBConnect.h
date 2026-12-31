#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <folly/Overload.h>
#include <folly/container/BitIterator.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/lang/Bits.h>
#include <functional>
#include <infiniband/verbs.h>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "common/net/ib/IBDevice.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// Compact identity of a NIC (device name and port). Returns 0 for an unknown NIC.
// 选路、探测和故障记录都用设备名与端口号识别网卡。
inline uint64_t rdmaNicId(std::string_view devName, uint8_t port) {
  // 缺少名称时不能仅靠端口号区分设备。
  if (devName.empty()) {
    // 零标识不会写入路径故障表。
    return 0;
  }
  // 按实际字节数散列名称，再混入端口号以区分多端口设备。
  auto id = folly::hash::hash_combine(folly::hash::fnv64_buf(devName.data(), devName.size()), port);
  // 把零值留给未知网卡。
  return id == 0 ? 1 : id;
}

// 以有方向的端口对记录数据通路握手失败。
struct RDMAPath {
  // 本地端口不同仍可尝试同一远端。
  uint64_t localNic;
  // 远端标识在当前端点地址组内使用。
  uint64_t remoteNic;

  // 排除已失败路径时要求两端标识都相同。
  bool operator==(const RDMAPath &) const = default;
};

// Temporary selection history for client connection retries.
// 连接管理器在重试之间保留两种粒度的失败记录。
struct RDMAConnectHistory {
  // 单路径可记录连接 RPC 超时，按端口并行尝试时仅在整组无可用连接后合并超时记录。
  std::vector<uint64_t> timedOutNics;
  // 数据通路握手失败时排除具体端口对，候选耗尽可重置。
  std::vector<RDMAPath> failedHandshakes;
};

// 连接池补建连接时传入当前布局，尽量分散两端端口。
struct RDMAPathPreference {
  // 首条路径在当前健康和占用分组内找不到其他出口时可复用此端口，后续候选仍须避开。
  std::optional<uint64_t> avoidLocalNic;
  // 槽位上次选中的远端在健康和占用情况相同时优先，先前握手未必成功。
  std::optional<uint64_t> preferredRemoteNic;
  // 借用调用方保存的已占用远端列表，选路期间须保持有效。
  std::span<const uint64_t> occupiedRemoteNics;
};

// 查询应答按服务端设备汇总可参与握手的端口。
struct IBDeviceInfo {
 public:
  // 各端口独立公布区域和链路层，供客户端逐对比较。
  struct PortInfo {
    // 设备内的端口号，客户端据此指定连接目标。
    SERDE_STRUCT_FIELD(port, uint8_t(0));
    // 按服务端有序集合的遍历顺序填入，客户端据此求交集。
    SERDE_STRUCT_FIELD(zones, std::vector<std::string>());
    // 默认未指定，匹配阶段只接受原生 IB 或以太网。
    SERDE_STRUCT_FIELD(link_layer, uint8_t(IBV_LINK_LAYER_UNSPECIFIED));
  };

  // 服务端进程内的设备编号，供握手时反查。
  SERDE_STRUCT_FIELD(dev, uint8_t(0));
  // 名称与编号一起回传校验，也用于计算网卡标识。
  SERDE_STRUCT_FIELD(dev_name, std::string());
  // 只收录查询时处于 ACTIVE 或 ACTIVE_DEFER 的端口。
  SERDE_STRUCT_FIELD(ports, std::vector<PortInfo>());
};

// 客户端通过 TCP 查询活动端口，再在本地按链路和区域配对。
struct IBQueryReq {
  // 空占位字段无需携带区域或设备条件。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 应答可按端点缓存，每次选路仍需重新匹配本地端口。
struct IBQueryRsp {
  // 空列表也能成功返回，由选路阶段报告没有设备。
  SERDE_STRUCT_FIELD(devices, std::vector<IBDeviceInfo>());

 public:
  // 每个候选同时保留本地开端口所需对象及远端请求所需标识。
  struct Match {
    // 远端设备编号来自本次查询快照。
    uint8_t remoteDev;
    // 远端用此名称校验编号仍指向同一设备。
    std::string remoteDevName;
    // 指定服务端在哪个端口建立队列对。
    uint8_t remotePort;
    // 共享持有本地设备，候选复制到异步任务后仍可开端口。
    IBDevice::Ptr localDev;
    // 本地端口号在所属设备内解释。
    uint8_t localPort;
    // 优先取两端共有的首个区域，放宽匹配时可为空。
    std::string zone;

    // 生成本地端口避让与去重使用的键。
    uint64_t localNicId() const { return rdmaNicId(localDev->name(), localPort); }
    // 无需访问远端设备对象即可对候选分组。
    uint64_t remoteNicId() const { return rdmaNicId(remoteDevName, remotePort); }
    // 并行建连用端口对记录失败路径，第二批还要避开第一批试过的所有组合。
    RDMAPath path() const { return {localNicId(), remoteNicId()}; }

    // 描述选路结果时同时显示两端名称和端口。
    std::string describe() const {
      // 没有共有区域时省略区域字段。
      if (zone.empty()) {
        return fmt::format("{{local {}:{} remote {}:{}}}", localDev->name(), localPort, remoteDevName, remotePort);
      } else {
        return fmt::format("{{local {}:{}, remote {}:{}, zone {}}}",
                           localDev->name(),
                           localPort,
                           remoteDevName,
                           remotePort,
                           zone);
      }
    }
  };
  // Select a (local, remote) NIC pair for a new connection.
  //
  // Matches are grouped by remote NIC and striped remote-NIC-major: connection slot i
  // targets the ((base + slot) % nic-count)-th remote NIC, so a pool with as many slots
  // as the server has NICs keeps one connection per remote NIC. `base` is a stable
  // per-address random offset to spread load across clients.
  //
  // `suppressed` (optional) deprioritizes recently-failed remote NICs (by rdmaNicId):
  // the first non-suppressed NIC starting from the slot's target is chosen; if all NICs
  // are suppressed, the slot's target is used anyway (never exclude entirely).
  // 按端点偏移和池槽位选一对端口，回调返回真只降低远端优先级。
  Result<Match> selectDevice(const std::string &describe,
                             uint64_t base,
                             uint32_t slot,
                             const std::function<bool(uint64_t nicId)> &suppressed = {});

  // Keep the primary slot preference, then pick distinct local ports and prefer
  // different remote ports among equally healthy choices. A standby prefers an
  // unrepresented remote NIC and a different local port, with reuse as a fallback.
  // Returns an empty selection if every compatible pair is excluded.
  // 零配额或兼容路径全被排除时成功返回空列表，正配额下无兼容端口则报 kIBDeviceNotFound。
  Result<std::vector<Match>> selectDevices(const std::string &describe,
                                           uint64_t base,
                                           uint32_t slot,
                                           size_t maxMatches,
                                           const std::function<bool(uint64_t nicId)> &suppressed = {},
                                           RDMAPathPreference preference = {},
                                           std::span<const RDMAPath> excludedPaths = {});

  // Backward-compatible helper: stripe by counter only.
  // 旧调用方只传计数值时用它决定轮转起点。
  Result<Match> selectDevice(const std::string &describe, uint64_t counter) {
    // 固定槽位为零，沿用单候选接口的错误传播。
    return selectDevice(describe, counter, 0);
  }

  // 向两类输出列表追加匹配对，启用区域检查时必须存在交集。
  void findMatchDevices(const std::string &describe,
                        std::vector<IBQueryRsp::Match> &ibMatches,
                        std::vector<IBQueryRsp::Match> &roceMatches,
                        bool checkZone);
};

// 发起端随请求发送配置快照，接收端按自身设备能力复核。
struct IBConnectConfig {
  // 地址向量使用的服务级别。
  SERDE_STRUCT_FIELD(sl, uint8_t(0));
  // RoCE 全局路由头使用的流量类别。
  SERDE_STRUCT_FIELD(traffic_class, uint8_t(0));
  // 保留线格式字段，实际源 GID 索引取自打开的端口。
  SERDE_STRUCT_FIELD(gid_index, uint8_t(0));  // unused
  // 双方将此分区键表索引写入各自的 QP。
  SERDE_STRUCT_FIELD(pkey_index, uint16_t(0));

  // 配置为零时客户端抽取 24 位初始包序号，两端收发共用。
  SERDE_STRUCT_FIELD(start_psn, uint32_t(0));
  // 接收方未就绪时建议对端等待的时间编码。
  SERDE_STRUCT_FIELD(min_rnr_timer, uint8_t(0));
  // QP 等待确认的超时编码，独立于 TCP 握手时间预算。
  SERDE_STRUCT_FIELD(timeout, uint8_t(0));
  // 可靠连接发送队列的传输重试计数。
  SERDE_STRUCT_FIELD(retry_cnt, uint8_t(0));
  // 对端报告接收未就绪时使用单独的重试参数。
  SERDE_STRUCT_FIELD(rnr_retry, uint8_t(0));

  // 每个发送工作请求可引用的散布聚集项上限。
  SERDE_STRUCT_FIELD(max_sge, uint32_t(0));
  // 并发 RDMA 工作请求额度，也计入发送队列深度。
  SERDE_STRUCT_FIELD(max_rdma_wr, uint32_t(0));
  // 单次批量投递的工作请求数不得超过总额度。
  SERDE_STRUCT_FIELD(max_rdma_wr_per_post, uint32_t(0));
  // 同时约束本端发起和响应的未完成读或原子操作数。
  SERDE_STRUCT_FIELD(max_rd_atomic, uint32_t(0));

  // 每个收发缓冲区的字节数。
  SERDE_STRUCT_FIELD(buf_size, uint32_t(0));
  // 本地发送缓冲区个数，也是对端接收数据所需的基础槽数。
  SERDE_STRUCT_FIELD(send_buf_cnt, uint32_t(0));
  // 接收方每消费并补投这么多个普通接收槽就向对端确认一次，零字节首包也计入。
  SERDE_STRUCT_FIELD(buf_ack_batch, uint32_t(0));
  // 包括首包在内的 SEND 累计到此数量时，才把整批槽数写入工作请求标识供完成时回收。
  SERDE_STRUCT_FIELD(buf_signal_batch, uint32_t(0));
  // 完成通道累计到此事件数时批量确认 CQ 事件。
  SERDE_STRUCT_FIELD(event_ack_batch, uint32_t(0));

  // 传递发起方的采样偏好，各端将它与本机当前配置取或，决定是否附加对端标签。
  SERDE_STRUCT_FIELD(record_latency_per_peer, false);

 public:
  // 按每批一次确认向上取整并额外留四个槽，计算依赖批量非零。
  uint32_t qpAckBufs() const { return (send_buf_cnt + buf_ack_batch - 1) / buf_ack_batch + 4; }
  // 计算共用发送队列所需的工作请求容量。
  uint32_t qpMaxSendWR() const {
    // 数据、确认和 RDMA 操作之外，为关闭及探活各留一项。
    return send_buf_cnt + qpAckBufs() + max_rdma_wr + 1 /* slot to send close msg */ + 1 /* slot to send check msg. */;
  }
  // 接收队列还要容纳确认和关闭消息。
  uint32_t qpMaxRecvWR() const { return send_buf_cnt + qpAckBufs() + 1 /* slot to recv close msg */; }
  // 收发共用一个完成队列，按两侧容量之和申请。
  uint32_t qpMaxCQEntries() const { return qpMaxSendWR() + qpMaxRecvWR(); }
};

// 原生 IB 在握手中交换子网内的本地标识。
struct IBConnectIBInfo {
  // 对端把本值写入地址向量的目的 LID。
  SERDE_STRUCT_FIELD(lid, uint16_t(0));

 public:
  // 由变体类型推导链路层，供转入接收态前校验。
  static constexpr auto kType = IBV_LINK_LAYER_INFINIBAND;
};

// RoCE 在握手中交换端口选定的全局地址。
struct IBConnectRoCEInfo {
  // 只传 GID 内容，源表索引由各端自行确定。
  SERDE_STRUCT_FIELD(gid, ibv_gid{});

 public:
  // 将此分支映射到以太网链路类型。
  static constexpr auto kType = IBV_LINK_LAYER_ETHERNET;
};

// 请求和应答都公布发送方本次打开的端口与已创建的 QP。
struct IBConnectInfo {
  // 对端用于连接描述与按主机区分的指标。
  SERDE_STRUCT_FIELD(hostname, std::string());
  // 标识发送方设备，区别于请求中指定的服务端目标。
  SERDE_STRUCT_FIELD(dev, uint8_t(0));
  // 与端口号一起生成对端网卡标识。
  SERDE_STRUCT_FIELD(dev_name, std::string());
  // 本次实际打开的设备端口号。
  SERDE_STRUCT_FIELD(port, uint8_t(0));

  // 端口活动 MTU 的枚举值，双方取较小值。
  SERDE_STRUCT_FIELD(mtu, uint8_t(0));
  // 对端配置接收路径时使用的目标 QP 编号。
  SERDE_STRUCT_FIELD(qp_num, uint32_t(0));
  // 由变体分支区分原生 IB 的 LID 和 RoCE 的 GID。
  SERDE_STRUCT_FIELD(linklayer, (std::variant<IBConnectIBInfo, IBConnectRoCEInfo>()));

 public:
  // 提取当前地址对应的链路类型，避免按错误分支解释地址。
  auto getLinkerLayerType() const {
    // 访问实际持有的地址类型并返回其静态标记。
    return folly::variant_match(linklayer, [](auto &v) { return std::decay_t<decltype(v)>::kType; });
  }
};

// 请求在客户端端口信息之外指定服务端应打开的目标和双方配置。
struct IBConnectReq : IBConnectInfo {
  // 服务端用此编号查设备。
  SERDE_STRUCT_FIELD(target_dev, uint8_t(0));
  // 服务端同时核对名称以识别过期的查询结果。
  SERDE_STRUCT_FIELD(target_devname, std::string());
  // 服务端按此端口号重新查询硬件属性。
  SERDE_STRUCT_FIELD(target_port, uint8_t(0));
  // 携带客户端已选定的起始包序号及队列参数。
  SERDE_STRUCT_FIELD(config, IBConnectConfig());
  // Zone the client's local NIC belongs to, negotiated with the server during
  // query/select (see IBQueryRsp::selectDevice). The server prefers this over
  // inferring the zone from the client's GID, so both sides pick a same-zone GID.
  // Empty when the client is old or the zone is unknown (or unusable locally, in which
  // case the client fell back to another GID), and the server then infers the zone from
  // the client GID.
  // NOTE: this field must stay at the very end of the wire record. The binary format only
  // tolerates missing/extra *trailing* fields, so any future field must likewise be
  // appended after this one — never inserted before it.
  // 仅客户端按区域选中 RoCE GID 时填写，使用默认 GID、原生 IB 或旧请求缺字段时均为空。
  SERDE_STRUCT_FIELD(zone, std::string());

 public:
  // 为反序列化提供尚未指定端口的空请求。
  IBConnectReq()
      : IBConnectReq({}, 0, "", 0, {}) {}
  // 从本地握手信息和选路结果构造请求，实际区域稍后填入。
  IBConnectReq(IBConnectInfo info,
               uint8_t target_dev,
               std::string target_devname,
               uint8_t target_port,
               IBConnectConfig config)
      // 基类保存客户端自身的端口与队列信息。
      : IBConnectInfo(info),
        // 目标编号来自服务端候选。
        target_dev(target_dev),
        // 接管按值传入的名称，避免依赖候选的生命周期。
        target_devname(std::move(target_devname)),
        // 将目标端口和客户端本地端口分开存放。
        target_port(target_port),
        // 复制配置，后续配置变更不会改写此请求。
        config(config) {}
};
// 编译期验证请求具备二进制和 JSON 序列化能力。
static_assert(serde::SerializableToBytes<IBConnectReq> && serde::SerializableToJson<IBConnectReq>);

// 应答基类携带服务端接收路径参数，客户端据此配置本地 QP。
struct IBConnectRsp : IBConnectInfo {
  // 派生应答没有额外业务数据。
  SERDE_STRUCT_FIELD(dummy, Void{});

 public:
  // 支持空构造，也允许服务端直接从本端连接信息构造应答。
  IBConnectRsp(IBConnectInfo info = {})
      // 复制端口快照，使应答不依赖已移交给监听器的套接字。
      : IBConnectInfo(info) {}
};
// 应答也须满足两种序列化接口。
static_assert(serde::SerializableToBytes<IBConnectRsp> && serde::SerializableToJson<IBConnectRsp>);

}  // namespace hf3fs::net

// 为 verbs 的 GID 定义固定长度的二进制表示。
template <>
struct hf3fs::serde::SerdeMethod<ibv_gid> {
  // 编码时借用原始地址内存，视图不能比输入存活更久。
  static constexpr std::string_view serdeTo(const ibv_gid &gid) {
    // 显式保留完整长度，地址中的零字节不会截断内容。
    return std::string_view((const char *)&gid.raw[0], sizeof(ibv_gid::raw));
  }
  // 解码时只接受恰好一个 GID 的字节数。
  static Result<ibv_gid> serdeFrom(std::string_view s) {
    // 拒绝截短或带额外字节的地址。
    if (s.length() != sizeof(ibv_gid::raw)) {
      // 将长度不符报告为数据损坏，避免复制到定长数组。
      return makeError(StatusCode::kDataCorruption);
    } else {
      // 在本地构造独立于输入视图的地址对象。
      ibv_gid gid;
      // 保持原始字节顺序，不做文本解析。
      memcpy(gid.raw, s.data(), s.length());
      // 按值交给 RoCE 握手字段持有。
      return gid;
    }
  }
};
