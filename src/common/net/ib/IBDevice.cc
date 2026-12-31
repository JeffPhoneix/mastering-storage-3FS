#include "IBDevice.h"

#include <algorithm>
#include <arpa/inet.h>
#include <asm-generic/errno.h>
#include <bits/types/struct_itimerspec.h>
#include <bits/types/struct_timespec.h>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/Conv.h>
#include <folly/IPAddress.h>
#include <folly/IPAddressV4.h>
#include <folly/IPAddressV6.h>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/Range.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/Subprocess.h>
#include <folly/Synchronized.h>
#include <folly/experimental/TimerFD.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <folly/small_vector.h>
#include <folly/system/Shell.h>
#include <folly/system/ThreadName.h>
#include <ifaddrs.h>
#include <infiniband/verbs.h>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <optional>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <sys/epoll.h>
#include <sys/timerfd.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <variant>
#include <vector>

#include "GidQuery.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/net/EventLoop.h"
#include "common/net/IfAddrs.h"
#include "common/net/ib/IBSocket.h"
#include "common/utils/Duration.h"
#include "common/utils/FdWrapper.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/String.h"

using namespace folly::literals::shell_literals;

namespace hf3fs::net {

namespace {
// 按设备端口和区域记录活动状态，活动取一，非活动取负一。
monitor::ValueRecorder deviceCnt("common.ib.devicecnt", {});
// 按设备统计已注册且未成功注销的 MR，缓冲块回池后保留的注册也计在内。
monitor::CountRecorder mrcnt("common.ib.mrcnt", {}, false);
// 按注册区字节数累计增减，同一段内存在多台设备上分别计入。
monitor::CountRecorder mrSize("common.ib.mrsize", {}, false);
// 注册失败按 errno 归类，注销失败按 verbs 返回码归类。
monitor::CountRecorder mrError("common.ib.mrerr");
// 仅成功注册时采样，纳秒数还包含驱动返回后到记录耗时前的日志和计数开销。
monitor::LatencyRecorder mrLatency("common.ib.mr_reg_latency");
// 按事件类别及受影响的设备或端口累计异步通知。
monitor::CountRecorder events("common.ib.events");
// 单独统计读取事件本身失败的次数，排空和信号中断不计入。
monitor::CountRecorder asyncEventReadFailed("common.ib.async_event_read_failed");

// 为初始化、刷新和强制下线生成一致的端口状态标签。
monitor::TagSet getPortTags(const IBDevice &device, uint8_t portNum, const std::set<std::string> &ports) {
  // 将实例与区域组合成状态记录的键，供同一端口的多次刷新复用。
  monitor::TagSet tag;
  // 设备名和物理端口号共同标识实例，区分同一网卡上的多个端口。
  tag.addTag(monitor::TagKey::kInstance, fmt::format("{}:{}", device.name(), portNum));
  // 参数 ports 实际传入的是区域集合，按集合顺序拼成稳定的标签。
  tag.addTag(monitor::TagKey::kTag, fmt::format("{}", fmt::join(ports.begin(), ports.end(), ";")));
  // 返回的标签供状态记录器覆盖对应端口的旧值。
  return tag;
}

// Number of physical lanes encoded by ibv_port_attr::active_width.
// The encoding is a bitmask defined by the IB spec: 1x=1, 4x=2, 8x=4, 12x=8, 2x=16.
// 将协商宽度的编码还原为并行通道数，供估算整条链路的速率。
uint32_t ibWidthToLanes(uint8_t activeWidth) {
  // 宽度编码与通道数并非线性对应，尤其编码十六表示双通道。
  switch (activeWidth) {
    case 1:
      return 1;  // 1x
    case 2:
      return 4;  // 4x
    case 4:
      return 8;  // 8x
    case 8:
      return 12;  // 12x
    case 16:
      return 2;  // 2x
    // 未知宽度使最终估算归零，避免用原始编码放大带宽。
    default:
      return 0;
  }
}

// Per-lane signaling rate (Gbit/sec) encoded by ibv_port_attr::active_speed.
// Values rounded to the nearest Gbps; FDR10/FDR fractional rates are close enough for
// budgeting purposes.
// 将速率编码换算成单通道每秒吉比特数，用于带宽预算。
uint32_t ibSpeedToGbpsPerLane(uint8_t activeSpeed) {
  // 按传输代际查整数近似值，QDR 和 FDR10 在此采用相同预算。
  switch (activeSpeed) {
    case 1:
      return 2;  // SDR  2.5
    case 2:
      return 5;  // DDR  5
    case 4:
      return 10;  // QDR  10
    case 8:
      return 10;  // FDR10 10.3125
    case 16:
      return 14;  // FDR  14.0625
    case 32:
      return 25;  // EDR  25
    case 64:
      return 50;  // HDR  50
    case 128:
      return 100;  // NDR  100
    // 此分支列出了 XDR 编码，但当前八位入参无法表示二百五十六。
    case 256:
      return 200;  // XDR  200
    // 无法识别速率时向上层报告线速未知。
    default:
      return 0;
  }
}

// 一次端口扫描同时产出默认源地址和按网络区域可选的源地址。
struct RoCEv2GIDResult {
  // 保存有效 GID 及原始硬件下标，只有找到候选时才返回结果。
  std::pair<ibv_gid, uint8_t> defaultGid;
  // 每个区域保留扫描顺序中首个匹配项，同一地址可以服务多个区域。
  std::map<std::string, std::pair<ibv_gid, uint8_t>> zoneGids;
};

// 启动探测与每次打开 RoCE 端口时都重新查询该端口的可用源地址。
Result<RoCEv2GIDResult> queryAllRoCEv2GIDs(const IBDevice &device,
                                           uint8_t portNum,
                                           int gidTableLength,
                                           const std::vector<IBConfig::Subnet> &subnets) {
  // 取设备名使查询错误能定位到具体设备、端口和槽位。
  const auto &devname = device.name();
  // 按硬件下标递增保存候选，后续首选规则依赖此顺序。
  std::vector<std::pair<ibv_gid, uint8_t>> allGids;
#if !HF3FS_HAVE_IBV_QUERY_GID_EX
  // 旧接口只读地址，补查类型时复用打开设备时解析的驱动编号。
  auto driverId = device.gidDriverId();
#endif
  // Keep the existing connection-path scan budget; diagnostics dump the full table.
  // 以端口表长和三十二项中的较小值为界，超出范围的地址不参与建连。
  for (int index = 0; index < std::min(gidTableLength, 32); index++) {
    // 扩展接口同时返回地址和类型，旧接口先排除无效地址再补查类型。
    ibv_gid gid{};
    uint32_t gidType = 0;
#if HF3FS_HAVE_IBV_QUERY_GID_EX
    ibv_gid_entry entry{};
    auto ret = ibv_query_gid_ex(device.context(), portNum, index, &entry, 0);
    gid = entry.gid;
    gidType = entry.gid_type;
#else
    auto ret = ibv_query_gid(device.context(), portNum, index, &gid);
#endif
    // 查询失败时先区分空槽与会使本次扫描失效的错误。
    if (ret != 0) {
      // 兼容直接返回正错误码和负值配合 errno 两种约定。
      auto error = ret > 0 ? ret : errno;
      // 表中间允许存在空槽，后面仍可能有可用地址。
      if (error == ENODATA) {
        // 跳过没有数据的下标，保留此前找到的候选。
        continue;
      }
      // 其他查询错误中止整个扫描，调用方不能使用不完整的区域映射。
      return makeError(RPCCode::kIBOpenPortFailed,
                       fmt::format("{}:{} GID[{}] query failed, errno {}", devname, portNum, index, error));
    }
    // 按 IPv6 地址解释完整 GID，也能识别其中映射的 IPv4 地址。
    auto ip = folly::IPAddressV6::fromBinary(folly::ByteRange(gid.raw, sizeof(gid.raw)));
    // 全零条目即使查询成功也没有可用源地址。
    if (ip.isZero()) {
      // 旧版接口在此跳过补查类型，扩展接口则丢弃已读出的条目。
      continue;
    }
    // 链路本地地址不参与这里的 RoCEv2 路由选择。
    if (ip.isLinkLocal()) {
      XLOGF(DBG, "{}:{} skip GID {}, ip {}", devname, portNum, index, ip.str());
      // 跳过该地址，不让它成为默认候选。
      continue;
    }
#if !HF3FS_HAVE_IBV_QUERY_GID_EX
    // 旧接口按相同端口和下标补查协议类型，优先尝试 ioctl 再回退到 sysfs。
    auto type = queryGidType(device.context(), portNum, index, driverId);
    // 类型查询出错时无法确认该地址能否用于 RoCEv2。
    if (type.hasError()) {
      // 将兼容查询的具体错误传回设备探测或建连路径。
      return makeError(std::move(type.error()));
    }
    // 两种接口从这里开始使用相同的类型筛选规则。
    gidType = *type;
#endif
    // 排除非二代协议以及兼容查询期间消失而返回零类型的条目。
    if (gidType != kGidTypeRoCEv2) {
      XLOGF(DBG, "{}:{} skip GID {}, type {} is not RoCE v2", devname, portNum, index, gidType);
      // 协议不符只淘汰当前候选，不影响后续槽位。
      continue;
    }

    XLOGF(DBG, "{}:{} found RoCE v2 GID, index {}, ip {}", devname, portNum, index, ip.str());
    // 记录原表下标，QP 配置源 GID 时不能使用过滤后的数组位置。
    allGids.emplace_back(gid, index);
  }

  // 没有候选就无法为以太网端口构造带源 GID 的快照。
  if (allGids.empty()) {
    XLOGF(ERR, "{}:{} RoCE v2 GID not found", devname, portNum);
    // 返回开端口失败，启动探测时此错误也会使当前设备打开失败。
    return makeError(RPCCode::kIBOpenPortFailed, "RoCE v2 GID not found");
  }

  // 先填充所有区域，再单独决定没有命中区域时使用哪个地址。
  RoCEv2GIDResult result;

  // Build zoneGids: for each GID, match its IPv4 against subnets to determine zones.
  // 按硬件顺序依次尝试把每个有效 GID 归入配置区域。
  for (const auto &[gid, index] : allGids) {
    // 重新从候选地址识别可供 IPv4 子网规则匹配的部分。
    auto ip = folly::IPAddressV6::fromBinary(folly::ByteRange(gid.raw, sizeof(gid.raw)));
    // 原生 IPv6 地址仍能作为默认候选，但无法命中这里的 IPv4 规则。
    if (ip.isIPv4Mapped()) {
      // 取出映射地址中的四字节 IPv4 值。
      auto ipv4 = ip.createIPv4();
      // 检查所有网段，允许重叠前缀把地址分配给不同区域。
      for (const auto &subnet : subnets) {
        // 以规则中的网络地址和前缀位数判断归属。
        if (ipv4.inSubnet(subnet.subnet().ip(), subnet.subnet().mask())) {
          // 每个命中网段可声明多个区域，逐个建立查找项。
          for (const auto &zone : subnet.network_zones()) {
            // 同一区域已命中更小下标时沿用原值。
            if (!result.zoneGids.contains(zone)) {
              // 保存本地源地址与源索引，供显式选区和对端地址推断共用。
              result.zoneGids[zone] = {gid, index};
            }
          }
        }
      }
    }
  }

  // 将区域与索引成对记录，便于比对默认地址和按区选择的结果。
  std::vector<std::string> zoneEntries;
  // 按去重后的区域数预留日志条目空间。
  zoneEntries.reserve(result.zoneGids.size());
  // 遍历最终映射，只展示每个区域实际保留的下标。
  for (const auto &[z, p] : result.zoneGids) {
    // 使用硬件表下标让日志能直接对应完整 GID 转储。
    zoneEntries.push_back(fmt::format("{}:{}", z, p.second));
  }

  // defaultGid: prefer first GID matching a subnet, else first valid GID.
  // 未命中任何配置网段时仍可使用最早找到的有效地址。
  result.defaultGid = allGids.front();
  // 从小到大重扫候选，避免按区域名称的排序决定默认地址。
  for (const auto &[gid, index] : allGids) {
    // 只有能转换成 IPv4 的 GID 才可能替换初始默认值。
    auto ip = folly::IPAddressV6::fromBinary(folly::ByteRange(gid.raw, sizeof(gid.raw)));
    // 跳过无法应用 IPv4 子网配置的地址。
    if (ip.isIPv4Mapped()) {
      // 用映射出的 IPv4 地址核对候选是否属于已配置网络。
      auto ipv4 = ip.createIPv4();
      // 这里只需命中任意一条网络规则，无需再次构造区域集合。
      for (const auto &subnet : subnets) {
        // 首个落入配置网段的候选优先于表中更早的未匹配地址。
        if (ipv4.inSubnet(subnet.subnet().ip(), subnet.subnet().mask())) {
          // 同步替换默认地址和下标，避免握手通告与 QP 实际使用的地址不一致。
          result.defaultGid = {gid, index};
          XLOGF(INFO,
                "{}:{} queryAllRoCEv2GIDs: {} GIDs, default index {}, zones [{}]",
                devname,
                portNum,
                allGids.size(),
                index,
                fmt::join(zoneEntries, ", "));
          // 立即返回使后续匹配项不能覆盖首选地址。
          return result;
        }
      }
    }
  }

  XLOGF(INFO,
        "{}:{} queryAllRoCEv2GIDs: {} GIDs, no subnet match, default index {}, zones [{}]",
        devname,
        portNum,
        allGids.size(),
        result.defaultGid.second,
        fmt::join(zoneEntries, ", "));
  // 全部规则均未命中时保留最初的默认值，扫描仍算成功。
  return result;
}

}  // namespace

// 用设备名和物理端口号共同标识一条 RDMA 链路。
using IBDevPort = std::pair<std::string, uint8_t>;
// 系统网络接口名是连接设备枚举结果和接口地址表的中间键。
using NetDev = std::string;

// 读取系统工具输出，把 verbs 端口对应到可查询 IP 的网络接口。
static Result<std::map<IBDevPort, NetDev>> ibdev2netdev() {
  // 在清空继承环境的登录 shell 中调用指定路径下的映射工具。
  auto command = "env -i bash -l -c /usr/sbin/ibdev2netdev"_shellify();
  // 通过管道接收子进程标准输出，以便逐行解析映射。
  auto subprocess = folly::Subprocess(command, folly::Subprocess::Options().pipeStdout());
  // 先拼接所有读取块，避免把跨块的一行误拆成多条记录。
  String output;
  // 持续消费管道直到读到文件末尾或出现读取错误。
  while (true) {
    // 每次最多从管道取四千零九十六字节。
    char buf[4096];
    // 读取实际字节数决定本轮追加范围，输出无需以空字符结尾。
    ssize_t rsize = ::read(subprocess.stdoutFd(), buf, sizeof(buf));
    // 零字节表示管道已结束，仍需检查子进程退出状态。
    if (rsize == 0) {
      // 结束收集后再统一清理输出首尾空白。
      break;
    // 负值使已收集的部分输出失效，这里没有单独重试中断。
    } else if (rsize < 0) {
      XLOGF(ERR, "Failed to run ibdev2netdev, read from stdout failed, errno {}", errno);
      // folly::Subprocess aborts if destroyed without being waited on
      // 读取失败后终止子进程，避免它继续向无人读取的管道写入。
      subprocess.kill();
      // 等待回收后才可安全析构 Folly 子进程对象。
      subprocess.wait();
      // 将映射失败交给 openAll 决定是否降级。
      return makeError(RPCCode::kIBInitFailed, "Failed to run ibdev2netdev");
    }
    // 仅追加本轮实际读取的字节，保留跨块的行分隔符。
    output.append(&buf[0], &buf[rsize]);
  }
  // 去掉首尾空白，减少解析出空字段的机会。
  output = folly::trimWhitespace(output);

  // 管道结束只说明已无输出，等待进程才能判断工具是否成功。
  auto ret = subprocess.wait();
  // 退出码非零时放弃解析，即使工具曾输出部分映射。
  if (ret.exitStatus() != 0) {
    XLOGF(ERR, "Failed to run ibdev2netdev, ret code {}", ret.exitStatus());
    // 以初始化错误表示映射工具失败，上层可继续使用空映射。
    return makeError(RPCCode::kIBInitFailed, "Failed to run ibdev2netdev");
  }

  XLOGF(INFO, "ibdev2netdev: {}", output);
  // 同一设备端口重复出现时以后写入的接口名为准。
  std::map<IBDevPort, NetDev> map;
  std::vector<String> lines;
  // 按换行拆出非空记录，后续按工具固定列读取。
  folly::split('\n', output, lines, true);
  // 每行建立一个物理端口到网络接口的对应关系。
  for (const auto &line : lines) {
    std::vector<String> fields;
    // 忽略连续空格产生的空字段，以下索引假定至少存在五列。
    folly::split(" ", line, fields, true);
    // 首列对应 ibv_get_device_name 返回的名称。
    auto devName = fields[0];
    // 第三列按端口表使用的八位编号解析。
    auto port = folly::tryTo<uint8_t>(fields[2]);
    // 第五列用于在 IfAddrs 中查找同名接口的全部地址。
    auto netDev = fields[4];
    // todo: test with multiple port devices!
    // 转换失败仅记录错误，下面的写表语句仍会解引用转换结果。
    if (port.hasError()) {
      XLOGF(ERR, "Failed to parse port {} from ibdev2netdev output!", fields[2]);
    // 非一号端口触发多端口告警，但仍会写入映射。
    } else if (*port != 1) {
      XLOGF(WARN, "IBDevice is not tested with multiple port devices!!!");
    }
    // 同名设备的不同物理端口分别保存，供端口级过滤和地址查询。
    map[{devName, *port}] = netDev;
    XLOGF(INFO, "ibdev2netdev parsed: {} => {}", devName, netDev);
  }

  // 返回完整映射，输出为空时得到空表。
  return map;
}

// 只比较建连关注的链路层、状态、LID 和活动 MTU。
static bool comparePortAttr(ibv_port_attr a, ibv_port_attr b) {
  // 仅速率或宽度变化不会触发 openPort 补查，定时刷新仍会更新整份属性。
  return a.link_layer == b.link_layer && a.state == b.state && a.lid == b.lid && a.active_mtu == b.active_mtu;
}

// 将文本子网转为设备配置使用的 IPv4 前缀，统一报告非法参数。
Result<IBConfig::Network> IBConfig::Network::from(std::string_view str) {
  try {
    // 让 Folly 解析地址及掩码，再核对地址族。
    auto [ip, mask] = folly::IPAddress::createNetwork(str);
    // 只有 IPv4 网络能参与端口区域和远端候选地址筛选。
    if (ip.isV4()) {
      // 将已解析的地址和前缀位数一起交给配置层。
      return IBConfig::Network{folly::CIDRNetworkV4(ip.asV4(), mask)};
    }
    XLOGF(ERR, "Subnet {} is not IPV4", str);
  // 捕获解析库报告的运行时错误，避免异常越过配置转换接口。
  } catch (std::runtime_error &ex) {
    XLOGF(ERR, "Failed to parse subnet {}, exception: {}", str, ex.what());
  }
  // 非 IPv4 网络和解析异常都归为输入无效。
  return makeError(StatusCode::kInvalidArg);
}

/* IBDevice */
// 所有内存注册和设备巡检共用管理器接纳的设备列表。
const std::vector<IBDevice::Ptr> &IBDevice::all() { return IBManager::instance().allDevices(); }

// 汇总接口信息与 verbs 枚举结果，只为最终接纳的设备分配连续编号。
Result<std::vector<IBDevice::Ptr>> IBDevice::openAll(const IBConfig &config) {
  // 先取得端口到系统接口名的映射，后续可按任一名称筛选。
  auto ib2net = ibdev2netdev();
  // 映射工具失败时仍可依靠设备名和 RoCE GID 发现端口。
  if (ib2net.hasError()) {
    XLOGF(WARN, "Failed to load ibdev2netdev, maybe running in container.");
    // 用成功的空表替换错误结果，后续可统一传给单设备打开函数。
    ib2net = std::map<IBDevPort, NetDev>();
  }

  // IfAddrs::load 连首次失败也会缓存，同一进程重启管理器不会重新枚举接口地址。
  auto ifaddrs = IfAddrs::load();
  // 接口地址加载错误与缺少个别接口映射不同，会中止初始化。
  if (ifaddrs.hasError()) {
    XLOGF(ERR, "Failed to load ifaddrs, error {}", ifaddrs.error());
    // 在获取 verbs 列表前就返回初始化失败。
    return makeError(RPCCode::kIBInitFailed);
  }

  // 由 verbs 填写系统可见设备数，后续筛选可能减少该数量。
  int deviceCnt = 0;
  // 取得待探测设备列表，列表寿命覆盖所有单设备打开调用。
  auto deviceList = ibv_get_device_list(&deviceCnt);
  // 空指针表示枚举调用失败，无法继续读取设备项。
  if (deviceList == nullptr) {
    XLOGF(ERR, "Failed to load verbs device list, errno {}", errno);
    // 将枚举失败直接传给管理器，单设备跳过策略不适用。
    return makeError(RPCCode::kIBInitFailed, "Failed to load verbs devices.");
  }
  // 从这里开始任何返回路径都释放枚举列表，已打开的上下文由设备另行持有。
  SCOPE_EXIT { ibv_free_device_list(deviceList); };
  // 系统没有 RDMA 设备时直接失败，不走筛选后空列表的容许分支。
  if (deviceCnt <= 0) {
    XLOGF(WARN, "No RDMA devices!!!");
    // 返回初始化错误使上层能区别系统无设备和端口全部被过滤。
    return makeError(RPCCode::kIBInitFailed, "No usable RDMA devices.");
  }

  // 只收集有入选端口的设备，局部容器在中途失败时会释放已收集引用。
  std::vector<IBDevice::Ptr> devices;
  // 按驱动枚举顺序逐台探测，跳过的设备不留下编号空洞。
  for (int idx = 0; idx < deviceCnt; idx++) {
    // 借用枚举列表中的当前设备描述符。
    auto dev = deviceList[idx];
    // 以下一个可插入位置作为编号，确保与 MR 数组下标一致。
    auto devId = devices.size();
    // 在打开失败时也能通过枚举项报告对应设备名。
    auto devName = ibv_get_device_name(dev);

    // 用同一批接口数据和配置为当前设备创建保护域并筛选端口。
    auto device = IBDevice::open(dev, devId, *ib2net, *ifaddrs, config);
    // 打开失败可能来自硬件查询、GID 探测或配置校验。
    if (device.hasError()) {
      // 允许跳过不可用设备时，保留此前成功打开的设备。
      if (config.skip_unusable_device()) {
        XLOGF(CRITICAL, "Failed to open IBDevice {}, error {}, skip it", devName, device.error());
        // 继续探测下一台设备并复用当前候选编号。
        continue;
      }
      XLOGF(ERR, "IBDevice failed to open device {}, error {}", devName, device.error());
      // 严格模式把单设备错误原样返回，放弃本轮设备集合。
      return makeError(device.error());
    }
    // 即使上下文创建成功，没有入选端口也无法用该设备建连。
    if (device.value()->ports().empty()) {
      XLOGF(INFO, "IBDevice skip {} because it doesn't have available ports.", devName);
      // 不将无端口设备计入可用设备总数。
      continue;
    }
    XLOGF(INFO, "IBDevice add {}, id {}, {} available ports", devName, devId, device.value()->ports().size());
    // 转移共享引用到结果列表，下一台可用设备的编号随之递增。
    devices.emplace_back(std::move(*device));
  }

  // 最终数量必须适配每个缓冲区的固定 MR 和密钥数组。
  if (devices.size() > kMaxDeviceCnt) {
    XLOGF(CRITICAL,
          "too many ibdevices {} > kMaxDeviceCnt {}, please specify device_filter",
          devices.size(),
          kMaxDeviceCnt);
    // 超出容量要求调整过滤配置，不能截断后静默返回部分设备。
    return makeError(StatusCode::kInvalidArg);
  }

  // 允许返回成功的空列表，是否继续启动由管理器配置决定。
  return devices;
}

// IP 和 GID 都未确定区域时，为指定设备端口解析一个默认区域。
std::set<std::string> IBDevice::getDefaultZone(const IBConfig &config, const std::string &devName, uint8_t portNum) {
  // 默认配置为空时仍用 UNKNOWN 占位，保持端口区域集合非空。
  auto fallback =
      config.default_network_zone().empty() ? std::string(IBConfig::kUnknownZone) : config.default_network_zone();
  // 美元符号前缀表示配置值引用了进程环境变量。
  if (fallback.starts_with("$")) {
    // 去掉前缀后才是要查询的变量名。
    auto envName = fallback.substr(1);
    // 在设备打开时读取环境值，端口后续使用保存的区域名。
    auto env = std::getenv(envName.c_str());
    // 未设置和空字符串都不能作为有效的环境区域名。
    if (!env || strlen(env) == 0) {
      XLOGF(CRITICAL,
            "IBDevice default network zone ENV {} not set, {}:{} fallback to {}!",
            envName,
            devName,
            portNum,
            IBConfig::kUnknownZone);
      // 交回未知区域，由打开设备时的策略决定能否接受。
      return {std::string(IBConfig::kUnknownZone)};
    } else {
      XLOGF(INFO, "IBDevice {}:{} set to default zone {}, specified by ENV {}", devName, portNum, env, envName);
      // 复制环境中的名称，避免端口依赖环境变量指针的寿命。
      return {std::string(env)};
    }
  }
  XLOGF(CRITICAL, "IBDevice {}:{} can't set zone by IP, fallback to {}", devName, portNum, fallback);
  // 普通配置值直接形成只含一个区域的集合。
  return {fallback};
}

// 为单台候选设备建立共享资源并确定可参与建连的端口。
Result<IBDevice::Ptr> IBDevice::open(ibv_device *dev,
                                     uint8_t devId,
                                     std::map<std::pair<std::string, uint8_t>, std::string> ib2net,
                                     std::multimap<std::string, IfAddrs::Addr> ifaddrs,
                                     const IBConfig &config) {
  // 先用共享指针托管半初始化对象，后续早退会按成员析构顺序回收句柄。
  IBDevice::Ptr device(new IBDevice());
  // 保存 openAll 按已接纳设备数分配的候选下标。
  device->devId_ = devId;
  // 复制枚举项名称，供接口匹配和握手时核对设备身份。
  device->name_ = ibv_get_device_name(dev);
  // 将打开的上下文直接交给独占指针，以便失败时自动关闭。
  device->context_.reset(ibv_open_device(dev));
  // 打开失败便无法继续查询硬件或创建保护域。
  if (!device->context_) {
    XLOGF(ERR, "IBDevice failed to open {}, errno {}", device->name_, errno);
    // 返回单设备初始化失败，外层可按配置跳过这台设备。
    return makeError(RPCCode::kIBInitFailed);
  }
  // 从已打开的上下文取得创建完成队列时可用的向量总数。
  const auto numVectors = device->context()->num_comp_vectors;
  // 没有有效向量时连固定使用零号的策略也无法工作。
  if (numVectors <= 0) {
    XLOGF(ERR, "IBDevice {} has no completion vectors: {}", device->name_, numVectors);
    // 在分配保护域之前拒绝没有完成向量的设备。
    return makeError(RPCCode::kIBInitFailed);
  }
#if !HF3FS_HAVE_IBV_QUERY_GID_EX
  // 缺少扩展 GID 接口时提前解析驱动编号，失败仍可尝试 sysfs。
  device->gidDriverId_ = queryGidDriverId(device->name());
  XLOGF_IF(WARN, !device->gidDriverId_, "{} cannot resolve GID ioctl driver ID; trying sysfs", device->name());
#endif
  // 在此上下文内分配保护域，让本设备的 QP 和 MR 使用同一访问范围。
  device->pd_.reset(ibv_alloc_pd(device->context_.get()));
  // 保护域创建失败时设备不能承载任何本地注册缓冲区。
  if (!device->pd_) {
    XLOGF(ERR, "IBDevice failed to alloc pd for {}, errno {}", device->name_, errno);
    // 退出时由设备对象释放先前打开的上下文。
    return makeError(RPCCode::kIBInitFailed);
  }
  // 查询设备能力以取得物理端口个数并保留能力快照。
  if (auto ret = ibv_query_device(device->context_.get(), &device->attr_); ret != 0) {
    XLOGF(ERR, "IBDevice failed to query device {}, errno {}", device->name_, errno);
    // 查询失败时连同已分配的保护域一起回收，避免发布不完整设备。
    return makeError(RPCCode::kIBInitFailed);
  }

  // 将配置列表捕获为只读匹配依据，设备名和网络接口名共用同一规则。
  auto filter = [&filter = config.device_filter()](std::string name) {
    // 未指定名称时放行，否则必须精确命中列表中的一个名称。
    return filter.empty() || std::find(filter.begin(), filter.end(), name) != filter.end();
  };

  // 先记录按名称入选的物理端口号，尚未判断链路可用性。
  std::set<uint8_t> ports;
  // 从一号物理端口开始枚举，零号留给未绑定的端口对象。
  for (uint8_t portNum = 1; portNum <= device->attr_.phys_port_cnt; portNum++) {
    // 按当前设备名和端口号查找对应的系统网络接口。
    auto iter = ib2net.find({device->name_, portNum});
    // 缺少映射时保留空值，设备名称本身仍可匹配。
    auto netdev = (iter != ib2net.end()) ? std::optional(iter->second) : std::nullopt;
    // 匹配设备名可放行整台设备，匹配接口名则只放行对应端口。
    if (filter(device->name_) || (netdev && filter(*netdev))) {
      // 纳入下一阶段的硬件属性查询范围。
      ports.emplace(portNum);
    } else {
      XLOGF(INFO, "Skip device {}, port {} because it's not in device filter.", device->name_, portNum);
    }
  }

  // 先读出异步描述符原有状态，以免设置非阻塞时覆盖其他标志。
  auto flags = fcntl(device->context()->async_fd, F_GETFL);
  // 获取失败便无法在保留原标志的情况下更新模式。
  if (flags < 0) {
    XLOGF(ERR, "IBDevice {} failed to get async fd flags, errno {}", device->name(), errno);
    // 拒绝把状态不明的描述符交给事件循环。
    return makeError(RPCCode::kIBInitFailed);
  }
  // 让事件处理器能够连续读取到队列为空而不阻塞其他设备。
  auto ret = fcntl(device->context()->async_fd, F_SETFL, flags | O_NONBLOCK);
  // 非阻塞模式设置失败会破坏边沿触发下的排空约定。
  if (ret < 0) {
    XLOGF(ERR, "IBDevice {} failed to set async fd to NONBLOCK, errno {}", device->name(), errno);
    // 返回初始化错误，管理器不会为此上下文注册事件。
    return makeError(RPCCode::kIBInitFailed);
  }

  // 第二次按物理端口顺序遍历，只对名称筛选通过者执行硬件探测。
  for (uint8_t portNum = 1; portNum <= device->attr_.phys_port_cnt; portNum++) {
    // 未入选的端口无需查询属性，也不参与区域匹配。
    if (!ports.contains(portNum)) {
      // 跳过当前端口，继续检查同一设备的其余端口。
      continue;
    }

    // 将驱动返回的属性暂存在本地，通过全部检查后才写入端口表。
    ibv_port_attr portAttr;
    // 读取链路层、活动状态及 GID 表长，决定后续探测路径。
    if (auto ret = ibv_query_port(device->context_.get(), portNum, &portAttr); ret != 0) {
      XLOGF(ERR, "IBDevice failed to query port {} of device {}, errno {}", portNum, device->name_, ret);
      // 入选端口查询出错会使整台设备打开失败。
      return makeError(RPCCode::kIBInitFailed);
    }
    // 连接代码只支持以太网上的 RoCE 和原生 InfiniBand。
    if (portAttr.link_layer != IBV_LINK_LAYER_ETHERNET && portAttr.link_layer != IBV_LINK_LAYER_INFINIBAND) {
      XLOGF(WARN,
            "IBDevice skip port {} of device {}, linklayer {} is not RoCE or INFINIBAND.",
            portNum,
            device->name_,
            portAttr.link_layer);
      // 未知链路层只排除此端口，其他端口仍可用。
      continue;
    }
    // 与套接字检查保持一致，两种活动状态都可用于建连。
    bool inactive = (portAttr.state != IBV_PORT_ACTIVE && portAttr.state != IBV_PORT_ACTIVE_DEFER);
    XLOGF_IF(WARN,
             inactive,
             "IBDevice {} port {} is not active, state {}, skip {}",
             device->name_,
             portNum,
             magic_enum::enum_name(portAttr.state),
             config.skip_inactive_ports());
    // 允许保留非活动端口时仍需通过后续探测，RoCE 端口此时就必须有可用 GID。
    if (inactive && config.skip_inactive_ports()) {
      // 被跳过的端口不会进入后台巡检范围。
      continue;
    }

    // 先在局部对象内组装地址、区域和初始属性。
    Port port;
    // 按接口映射提取 IPv4 列表，找不到地址也允许继续探测。
    port.addrs = getIBPortAddrs(ib2net, ifaddrs, device->name_, portNum);
    // 以太网链路需要额外确认存在可用于建连的 RoCEv2 源地址。
    if (portAttr.link_layer == IBV_LINK_LAYER_ETHERNET) {
      // 接口有地址时先收集其区域，缺少地址仍可通过 GID 补充。
      if (!port.addrs.empty()) {
        // 用接口上全部地址匹配配置网段，保留重叠规则的并集。
        port.zones = getZonesByAddrs(port.addrs, config, device->name_, portNum);
      }
      // 按本端口报告的表长扫描 GID，同时获取能按区选择的源地址。
      auto gidResult = queryAllRoCEv2GIDs(*device, portNum, portAttr.gid_tbl_len, config.subnets());
      // 即使接口已匹配区域，缺少可用 GID 也会使设备打开失败。
      RETURN_ON_ERROR(gidResult);
      // 这里只收集区域名，连接建立时会重新查询实际 GID 和下标。
      for (const auto &[zone, gidPair] : gidResult->zoneGids) {
        // 与接口匹配结果合并，同一区域只保留一次。
        port.zones.insert(zone);
      }
    } else {
      // 原生 IB 不依赖 RoCE 源地址，直接使用接口地址推导区域。
      port.zones = getZonesByAddrs(port.addrs, config, device->name_, portNum);
    }
    // 地址和适用的 GID 规则都未提供区域时才启用默认值。
    if (port.zones.empty()) {
      // 解析默认区域或环境变量，让后续区域索引总有可检查的名称。
      port.zones = getDefaultZone(config, device->name_, portNum);
    }
    // 发布前写入初始属性，后续事件和定时查询会独立刷新这一份数据。
    port.attr = portAttr;
    // 禁用未知区域时只拒绝恰好仅含 UNKNOWN 的集合，混有已知区域仍通过。
    if (!config.allow_unknown_zone() && port.zones == std::set<std::string>{std::string(IBConfig::kUnknownZone)}) {
      XLOGF(CRITICAL, "IBDevice {}:{}'s zone is unknown!!!", device->name_, portNum);
      // 单个端口违反区域要求即返回设备级配置错误。
      return makeError(StatusCode::kInvalidConfig);
    }
    XLOGF(INFO,
          "IBDevice {} add active port {}, linklayer {}, addrs {}, zones {}",
          device->name_,
          portNum,
          fmt::ibvLinklayerName(portAttr.link_layer),
          fmt::join(port.addrs.begin(), port.addrs.end(), ";"),
          fmt::join(port.zones.begin(), port.zones.end(), ";"));
    // 以真实物理端口号入表，保留筛选造成的编号空隙。
    device->ports_[portNum] = std::move(port);
  }

  // 保存进程默认策略，连接创建 CQ 时可显式覆盖。
  device->cqVectorStrategy_ = config.cq_vector_strategy();
  // 由向量总数、跳零选项和显式列表计算排序去重后的候选集。
  auto cqVectors = CQVectorSelector::candidates(numVectors, config.cq_vector_skip_zero(), config.cq_vectors());
  // Only validate cq_vectors on devices with usable ports: openAll drops the others, and
  // a device excluded by device_filter must not fail to open over vectors it never uses.
  // 有端口可用却没有合法候选时拒绝设备，无端口设备留给外层剔除。
  if (cqVectors.empty() && !device->ports_.empty()) {
    XLOGF(ERR,
          "IBDevice {} has {} completion vectors, cq_vectors {} names a vector it does not have",
          device->name_,
          numVectors,
          fmt::join(config.cq_vectors(), ","));
    // 越界的配置不会退回到自动分配，以免使用预期之外的中断向量。
    return makeError(RPCCode::kIBInitFailed);
  }
  // 每台设备只取一次随机起点，供固定随机策略和轮询策略共享。
  device->cqVectorSelector_ =
      std::make_unique<CQVectorSelector>(numVectors, std::move(cqVectors), folly::Random::rand32());
  XLOGF(INFO,
        "IBDevice {} CQ vector strategy {}, completion vectors {}, candidate vectors [{}], process-random vector {}",
        device->name_,
        magic_enum::enum_name(device->cqVectorStrategy_),
        numVectors,
        fmt::join(device->cqVectorSelector_->candidateVectors(), ","),
        device->cqVectorSelector_->processRandomVector());

  // 返回已托管的设备，是否加入进程列表还取决于端口表是否为空。
  return device;
}

// 通过端口与接口的对应关系，提取该接口上所有已加载的 IPv4 地址。
std::vector<folly::IPAddressV4> IBDevice::getIBPortAddrs(const IB2NetMap &ibdev2netdev,
                                                         const IfAddrs::Map &ifaddrs,
                                                         const std::string &devName,
                                                         uint8_t portNum) {
  // 同名设备可有多个端口，必须使用组合键查找接口。
  auto key = IBDevPort{devName, portNum};
  // 缺少端口映射时无法用系统接口名关联地址。
  if (!ibdev2netdev.contains(key)) {
    XLOGF(WARN, "IBDevice {}:{}'s netdev is unknown, maybe running in container.", devName, portNum);
    // 空列表允许上层继续尝试 GID 规则或默认区域。
    return {};
  }
  // 取得映射中的接口名，作为地址多重映射的键。
  auto netdev = ibdev2netdev.at(key);
  // 一次取得同名接口的完整区间，避免只保留首个地址。
  auto [begin, end] = ifaddrs.equal_range(netdev);
  // 有接口映射也可能没有对应的 IPv4 地址记录。
  if (begin == end) {
    XLOGF(WARN, "IfAddr of {}:{} -> {} not found, maybe running in container!", devName, portNum, netdev);
    // 返回空地址列表，保留设备参与其他区域推断的机会。
    return {};
  }
  XLOGF_IF(WARN, begin == end, "IfAddr of {} not found!!", netdev);
  // 结果只保留 IP，子网前缀取自 IB 配置。
  std::vector<folly::IPAddressV4> addrs;
  // 按同名记录数预留空间，避免逐项复制时反复扩容。
  addrs.reserve(std::distance(begin, end));
  // 只遍历当前接口的记录，不跨入下一个接口名。
  while (begin != end) {
    // 提取地址时未按接口 up 标志过滤，链路活动性另看 verbs 端口状态。
    addrs.push_back(begin->second.ip);
    // 推进到下一条同名记录，直到到达区间末端。
    begin++;
  }
  XLOGF(INFO, "IBDevice {}:{} IP addrs {}", devName, portNum, fmt::join(addrs.begin(), addrs.end(), ","));
  // 将全部地址交给端口保存并参与区域匹配。
  return addrs;
}

// 合并本端口所有 IPv4 地址命中的网络区域，设备名和端口号用于定位匹配记录。
std::set<std::string> IBDevice::getZonesByAddrs(std::vector<folly::IPAddressV4> addrs,
                                                const IBConfig &config,
                                                const std::string &devName,
                                                uint8_t portNum) {
  // 用集合消除多地址或重叠网络带来的重复区域。
  std::set<std::string> zones;
  // 同一接口可能配置多个地址，每个地址都有机会贡献区域。
  for (const auto addr : addrs) {
    // 遍历所有配置网段，首次命中后也继续检查更宽或更窄的前缀。
    for (const auto &subnet : config.subnets()) {
      // 依据配置前缀比较，接口自身的掩码不参与此判断。
      if (addr.inSubnet(subnet.subnet().ip(), subnet.subnet().mask())) {
        XLOGF(INFO,
              "IBDevice {}:{} addr {} in subnet {}, add network zones {}",
              devName,
              portNum,
              addr,
              subnet.subnet(),
              fmt::join(subnet.network_zones().begin(), subnet.network_zones().end(), ","));
        // 将匹配规则声明的每个区域都纳入端口候选。
        for (const auto &zone : subnet.network_zones()) {
          // 以区域名去重，后续建连按成员关系查找。
          zones.insert(zone);
        }
      }
    }
  }
  // 未匹配时交回空集，使 RoCE 路径能先尝试 GID 再应用默认区域。
  return zones;
}

// 为一次握手查询端口快照，并为 RoCE 连接选择本地源地址。
Result<IBPort> IBDevice::openPort(size_t portNum,
                                  const std::string &zone,
                                  std::optional<ibv_gid> peerGid,
                                  std::string *chosenZone) const {
  // 已发生设备级致命错误时禁止重新使用该设备。
  if (deviceFailed_) {
    // 以设备不可用结束本次选择，不再访问驱动。
    return makeError(RPCCode::kIBDeviceNotFound, fmt::format("device {} has failed", name_));
  }
  // 只接受启动时保留在端口表中的端口。
  if (!ports_.contains(portNum)) {
    XLOGF(ERR, "IBDevice {} doesn't have port {}", name_, portNum);
    // 被过滤的端口与不存在的端口都按找不到目标处理。
    return makeError(RPCCode::kIBDeviceNotFound, fmt::format("port {}:{} not found", name_, portNum));
  }
  // 独立保存本次建连的查询结果，避免直接借用可变缓存。
  ibv_port_attr attr;
  // 建连时重新读硬件，避免仅依据上一次巡检的状态配置 QP。
  if (auto ret = ibv_query_port(context(), portNum, &attr); ret != 0) {
    XLOGF(CRITICAL, "IBDevice failed to query port {} of device {}, errno {}", portNum, name_, ret);
    // 实时查询失败时拒绝使用旧属性继续建连。
    return makeError(RPCCode::kIBOpenPortFailed, fmt::format("query port {}:{} failed, err {}", name_, portNum, ret));
  }
  // 在该端口读锁下比较关键字段，条件求值结束即释放读锁。
  if (!comparePortAttr(attr, *ports_.at(portNum).attr.rlock())) {
    // 写锁内重查只更新共享缓存，失败则中止建连，成功也不替换本次快照中的 attr。
    RETURN_ON_ERROR(updatePort(portNum));
  }

  // 原生 IB 保持空值，RoCE 必须在返回前填好地址与索引。
  std::optional<std::pair<ibv_gid, uint8_t>> rocev2Gid;
  // Zone whose GID was actually chosen; empty when the default GID is used (or on a
  // non-RoCE port). Reported back through `chosenZone` so callers can tell which zone
  // their connection really landed on.
  // 初始为空，只有通过区域命中源地址时才写入区域名。
  std::string selectedZone;
  // 仅以太网链路需要按区域选择本地 RoCEv2 GID。
  if (attr.link_layer == IBV_LINK_LAYER_ETHERNET) {
    // 用本次查询的表长和管理器的子网配置重建候选，避免沿用已变化的索引。
    auto gidResult = queryAllRoCEv2GIDs(*this, portNum, attr.gid_tbl_len, IBManager::instance().config().subnets());
    // 无有效候选或表查询出错时无法构造 RoCE 快照。
    RETURN_ON_ERROR(gidResult);

    // Determine the local RoCEv2 GID for this port. Priority:
    //   1. explicit `zone` (the zone the peer negotiated and reported via connect),
    //   2. zone inferred from the peer GID IP,
    //   3. the port's default GID.
    // 显式区域和推断区域都从同一份本地映射取值。
    auto lookupZoneGid = [&](const std::string &z) -> std::optional<std::pair<ibv_gid, uint8_t>> {
      // Never match an empty zone: an empty network_zone in the config (illegal but not
      // currently rejected) would otherwise surface as an empty key in zoneGids and make
      // an empty-zone request spuriously hit a GID.
      // 空名称表示没有指定区域，即使配置存在空键也不能匹配。
      if (z.empty()) {
        // 返回未命中，让上层继续尝试推断或默认地址。
        return std::nullopt;
      }
      // 仅检索本端口确有源地址的区域，端口区域集合本身不足以证明这一点。
      auto it = gidResult->zoneGids.find(z);
      // 区域存在于配置中也可能没有对应的有效 GID。
      if (it == gidResult->zoneGids.end()) {
        // 未命中不会直接使握手失败。
        return std::nullopt;
      }
      // 返回配对的本地地址和源表下标，避免引用局部映射。
      return it->second;
    };

    // 1. explicit zone from the caller (server path: zone reported by the client).
    // 优先尝试连接协商出的区域，服务端从请求中取得该值。
    if (auto gid = lookupZoneGid(zone)) {
      // 使用该区域最先匹配的本地地址。
      rocev2Gid = gid;
      // 记录确实命中的区域，供客户端填入握手请求。
      selectedZone = zone;
    }
    // 2. infer the peer's zone from its GID IP, then answer with a same-zone GID.
    // 显式区域未能选出地址且握手携带对端 GID 时才推断对端区域。
    if (!rocev2Gid && peerGid) {
      // 将对端通告的地址按完整 IPv6 字节序列解释。
      auto ip = folly::IPAddressV6::fromBinary(folly::ByteRange(peerGid->raw, sizeof(peerGid->raw)));
      // 本地子网规则只接受 IPv4，无法映射时保留默认回退路径。
      if (ip.isIPv4Mapped()) {
        // 取出对端 IPv4 地址用于查找双方可能共用的区域。
        auto ipv4 = ip.createIPv4();
        // 按配置顺序尝试包含对端地址的网段。
        for (const auto &subnet : IBManager::instance().config().subnets()) {
          // 与对端地址无关的网段不能为本次连接提供区域依据。
          if (!ipv4.inSubnet(subnet.subnet().ip(), subnet.subnet().mask())) {
            // 跳过该网段的整个区域列表。
            continue;
          }
          // 同一网段有多个区域时依照声明顺序查找本地可用项。
          for (const auto &z : subnet.network_zones()) {
            // 只有本端口也有该区域的源 GID 才算双方匹配。
            if (auto gid = lookupZoneGid(z)) {
              // 使用本地表项作为源地址，对端 GID 只用于推断。
              rocev2Gid = gid;
              // 保存推断命中的名称，供对照请求区域和实际区域。
              selectedZone = z;
              // 本网段已找到可用源地址，结束区域搜索。
              break;
            }
          }
          // 外层也检查命中结果，防止后续重叠网段覆盖首选项。
          if (rocev2Gid) {
            // 已确定源地址，无需再尝试剩余网段。
            break;
          }
        }
      }
    }

    // 按区命中时保留实际区域，多区域端口额外输出选中的索引。
    if (rocev2Gid) {
      XLOGF_IF(INFO,
               gidResult->zoneGids.size() > 1,
               "IBDevice {}:{} openPort using GID index {} for zone {}",
               name_,
               portNum,
               rocev2Gid->second,
               selectedZone);
      // The caller asked for a specific zone but this port could only satisfy it via
      // peer-GID inference. Warn so a cross-zone GID selection / subnet-config drift is
      // visible instead of silently landing on a different zone.
      // 请求区域非空却只能匹配其他区域时告警，仍使用推断结果。
      if (!zone.empty() && zone != selectedZone) {
        XLOGF(WARN,
              "IBDevice {}:{} openPort zone '{}' unavailable on this port, using GID index {} for zone '{}'",
              name_,
              portNum,
              zone,
              rocev2Gid->second,
              selectedZone);
      }
    } else {
      // 3. fall back to the port's default GID.
      // 两条按区路径均未命中时采用默认地址，实际区域名保持为空。
      rocev2Gid = gidResult->defaultGid;
      XLOGF_IF(WARN,
               !zone.empty(),
               "IBDevice {}:{} openPort zone '{}' not usable, using default GID index {}",
               name_,
               portNum,
               zone,
               rocev2Gid->second);
    }
  }

  // 扫描期间可能收到设备致命事件，交付快照前再次检查。
  if (deviceFailed_) {
    // 若设备已失效，放弃本次选择且不改写调用方的区域输出。
    return makeError(RPCCode::kIBDeviceNotFound, fmt::format("device {} has failed", name_));
  }
  // 客户端将此结果填入 connect.zone，服务端收到空串时仍可从客户端 GID 推断区域。
  if (chosenZone) {
    // 写回命中的名称，默认回退和原生 IB 都会清空输出。
    *chosenZone = std::move(selectedZone);
  }
  // 套接字先按快照检查活动性，登记新 QP 时才按掉线策略复查端口缓存。
  return IBPort(shared_from_this(), portNum, attr, rocev2Gid);
}

namespace {
// 依据一份端口属性估算活动链路的理论线速。
uint64_t activeLinkSpeedGbps(const ibv_port_attr &attr) {
  // 非活动状态下即使保留上次协商的宽度和速率也不计入预算。
  if (attr.state != IBV_PORT_ACTIVE && attr.state != IBV_PORT_ACTIVE_DEFER) {
    // 用零表示当前没有可用的线速估计。
    return 0;
  }
  // 将物理通道数乘以单通道速率，任一编码未知都会得到零。
  return uint64_t{ibWidthToLanes(attr.active_width)} * ibSpeedToGbpsPerLane(attr.active_speed);
}
}  // namespace

// 为按端口计算额度的 RDMAControl 提供每秒吉比特数。
uint64_t IBDevice::linkSpeedGbps(uint8_t portNum) const {
  // 查找已接纳的端口，避免为被过滤的端口创建记录。
  auto it = ports_.find(portNum);
  // 未找到时返回零，命中时持读锁取同一次刷新中的状态、宽度和速率。
  return it == ports_.end() ? 0 : activeLinkSpeedGbps(*it->second.attr.rlock());
}

// 给按设备限流的调用方返回最快活动端口的线速估计。
uint64_t IBDevice::linkSpeedGbps() const {
  // 初始值也覆盖所有端口均不可估算的情况。
  uint64_t best = 0;
  // 逐端口独立读取缓存，各端口的采样时刻可能不同。
  for (const auto &[portNum, port] : ports_) {
    // 每次只持当前端口的读锁，取最大值而不叠加多端口带宽。
    best = std::max(best, activeLinkSpeedGbps(*port.attr.rlock()));
  }
  // 调用方按每吉比特一亿两千五百万字节换算每秒预算。
  return best;
}

// 让建连补查、周期巡检和异步事件共用同一条端口刷新路径。
Result<Void> IBDevice::updatePort(size_t portNum) const {
  // 驱动可能通知启动时未纳入管理的端口，刷新不会动态新增端口。
  if (!ports_.contains(portNum)) {
    XLOGF(ERR, "IBDevice {} doesn't have port {}", name_, portNum);
    // 返回端口打开错误，调用方可据此放弃本次建连。
    return makeError(RPCCode::kIBOpenPortFailed, fmt::format("port {}:{} not found", name_, portNum));
  }

  // 固定端口记录的位置，刷新只改属性而不重建地址和区域。
  const auto &port = ports_.at(portNum);
  // 将查询与写回放在同一端口写锁内，防止较早查询的旧值晚于新值发布。
  auto wlock = port.attr.wlock();
  // 拿锁等待期间设备可能已被标记失效，此时不能再刷新为活动状态。
  if (deviceFailed_) {
    // 退出时自动释放写锁，保留设备故障处理留下的端口状态。
    return makeError(RPCCode::kIBDeviceNotFound, fmt::format("device {} has failed", name_));
  }
  // 用临时对象接收查询结果，失败时不会部分覆盖缓存。
  ibv_port_attr attr;
  // 持锁重新查询硬件，避免使用 openPort 在锁外取得的旧快照。
  if (auto ret = ibv_query_port(context(), portNum, &attr); ret != 0) {
    XLOGF(CRITICAL, "IBDevice failed to query port {} of device {}, errno {}", portNum, name_, ret);
    // 本次查询失败保留原缓存，后续巡检仍可再次尝试。
    return makeError(RPCCode::kIBOpenPortFailed, fmt::format("query port {}:{} failed, err {}", name_, portNum, ret));
  }

  // 关键属性是否变化只决定日志级别，不限制后面整份属性的更新。
  if (!comparePortAttr(attr, *wlock)) {
    // 变化后的端口不可用时提高告警级别，恢复活动则记普通信息。
    if (attr.state != IBV_PORT_ACTIVE && attr.state != IBV_PORT_ACTIVE_DEFER) {
      XLOGF(WARN, "IBDevice {}:{} port attr update, old {} => new {}", name_, portNum, *wlock, attr);
    } else {
      XLOGF(INFO, "IBDevice {}:{} port attr update, old {} => new {}", name_, portNum, *wlock, attr);
    }
  } else {
    XLOGF(DBG, "IBDevice {}:{} port attr update, old {} => new {}", name_, portNum, *wlock, attr);
  }

  // 覆盖旧值前识别从活动到非活动的边沿，持续掉线不会每轮重复触发扫描。
  auto becameInactive = (wlock->state == IBV_PORT_ACTIVE || wlock->state == IBV_PORT_ACTIVE_DEFER) &&
                        attr.state != IBV_PORT_ACTIVE && attr.state != IBV_PORT_ACTIVE_DEFER;
  // 整份写回使链路宽度和速率等未参与比较的字段也能更新。
  *wlock = attr;
  // 按与建连检查相同的两种活动状态更新端口指标。
  if (attr.state == IBV_PORT_ACTIVE || attr.state == IBV_PORT_ACTIVE_DEFER) {
    // 活动时用正值覆盖该端口先前的下线记录。
    deviceCnt.set(1, getPortTags(*this, portNum, port.zones));
  } else {
    // 其他状态统一记为负值，标签仍对应同一设备端口和区域集合。
    deviceCnt.set(-1, getPortTags(*this, portNum, port.zones));
  }
  // 先释放端口写锁再访问注册表，避免与持有注册表锁并等待读端口的线程互相等待。
  wlock.unlock();

  // The registry takes its lock before the port lock during registration.
  // Close only after releasing the port lock, including when the periodic query detects a missed event.
  // 仅新发现掉线且策略开启时补做故障扫描，覆盖错过异步事件的情形。
  if (becameInactive && IBManager::instance().config().close_connections_on_port_down()) {
    // 对注册快照中的存活 QP 尝试置错，实际工作请求由完成路径收尾。
    auto closed = closeSocketsOnPort(portNum);
    XLOGF_IF(WARN, closed != 0, "IBDevice {} force {} sockets on port {} to error", name(), closed, portNum);
  }

  // 刷新成功只表示属性已发布，不保证所有 QP 都已切换成功。
  return Void{};
}

// 将调用方的缓冲区注册到本设备保护域，供套接字收发或单边传输使用。
ibv_mr *IBDevice::regMemory(void *addr, size_t length, int access) const {
  // 从调用驱动前开始计时，成功后才提交注册耗时样本。
  auto begin = SteadyClock::now();
  // 按起始地址、字节数和访问标志登记已有内存，底层存储仍由调用方管理。
  auto *mr = ibv_reg_mr(pd_.get(), addr, length, access);
  // 空句柄表示本设备未取得可用的本地键和远端键。
  if (UNLIKELY(!mr)) {
    XLOGF(CRITICAL,
          "IBDevice {} failed to reg_mr, addr {}, length {}, access {}, errno {}",
          name(),
          addr,
          length,
          access,
          errno);
    // 用设备名和系统错误号记录失败，不增加在用区域数。
    mrError.addSample(1,
                      {{monitor::TagKey::kInstance, name()}, {monitor::TagKey::kTag, folly::to<std::string>(errno)}});
    // 多设备注册在此中止，临时 Inner 析构时逐一尝试注销已有 MR，套接字的 BufferMem::create 则返回 kRDMAError。
    return nullptr;
  }

  XLOGF(DBG, "IBDevice {} reg_mr, addr {}, length {}, access {}, mr {}", name(), addr, length, access, (void *)mr);
  // 按设备归集成功注册的数量、字节和耗时，注销使用相同实例名。
  auto tag = monitor::TagSet{{monitor::TagKey::kInstance, name()}};
  // 每个成功取得的 MR 在本设备上占一个登记项。
  mrcnt.addSample(1, tag);
  // 计入整段注册长度，即使后续请求只使用其中一个子区间。
  mrSize.addSample(length, tag);
  // 统计注册开销，此时尚未向 QP 提交数据传输。
  mrLatency.addSample(SteadyClock::now() - begin, tag);
  // rdmaPostWR 按本地设备号取 MR 的 lkey，远端键表则供对端按握手获知的设备号查 rkey。
  return mr;
}

// 由缓冲区持有者在不再使用注册区时调用，按驱动返回码报告注销结果。
int IBDevice::deregMemory(ibv_mr *mr) const {
  // 成功注销后不能再读句柄，所以提前保存注册长度。
  auto length = mr ? mr->length : 0;
  // 直接把句柄交给 verbs 注销，上面的判空不会跳过此调用。
  auto ret = ibv_dereg_mr(mr);
  // 非零状态表示不能按成功释放处理，保留原有计数。
  if (UNLIKELY(ret)) {
    XLOGF(CRITICAL, "IBDevice {} failed to dereg_mr {}, ret {}", name(), (void *)mr, ret);
    // 注销错误以返回码为标签，和注册时读取 errno 的路径区分开。
    mrError.addSample(1, {{monitor::TagKey::kInstance, name()}, {monitor::TagKey::kTag, folly::to<std::string>(ret)}});
    // 原样返回非零码，Inner 和 BufferMem 析构时都按 DFATAL 记录，均不重试注销。
    return ret;
  }

  XLOGF(DBG, "IBDevice {} dereg_mr mr {}", name(), (void *)mr);
  // 使用注册时相同的设备标签冲减在用量。
  auto tag = monitor::TagSet{{monitor::TagKey::kInstance, name()}};
  // 仅成功注销才扣除一个注册项。
  mrcnt.addSample(-1, tag);
  // 按注销前保存的完整长度扣减登记字节数。
  mrSize.addSample(-length, tag);
  // 返回零表示注销成功，内存释放由调用方另行决定。
  return ret;
}

// 通过事件循环中的定时器补查设备事件和属性，无需为每台设备另建线程。
class IBDevice::BackgroundRunner : public EventLoop::EventHandler,
                                   public std::enable_shared_from_this<BackgroundRunner> {
 public:
  // 创建周期任务并把定时描述符所有权交给处理器。
  static std::shared_ptr<BackgroundRunner> create() {
    // 使用不受墙钟调整影响的非阻塞定时器，避免阻塞同一循环上的设备事件。
    auto fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
    // 创建失败时没有可供 epoll 监听的描述符。
    if (fd < 0) {
      XLOGF(ERR, "Failed to create timer fd, errno {}", errno);
      // 返回空指针，由启动流程转换为初始化错误并清理已建资源。
      return {};
    }

// 定义 NDEBUG 时每十五秒巡检一次，否则缩短到五秒。
#ifdef NDEBUG
#define IB_RUNNER_INTERVAL 15
#else
#define IB_RUNNER_INTERVAL 5
#endif
    // 间隔必须为正，零值会让定时器无法按期触发。
    static_assert(IB_RUNNER_INTERVAL > 0);

    // 首次到期和后续周期使用相同秒数，启动后不会立即执行巡检。
    itimerspec spec{{IB_RUNNER_INTERVAL, 0}, {IB_RUNNER_INTERVAL, 0}};
    // 以相对时间启动周期定时器。
    auto ret = timerfd_settime(fd, 0, &spec, nullptr);
    // 设置失败走致命日志路径，与创建描述符失败的空返回不同。
    XLOGF_IF(FATAL, ret != 0, "timerfd_settime failed, errno {}", errno);
    // 交由共享对象保管描述符，以便管理器维持回调寿命。
    return std::make_shared<BackgroundRunner>(fd);
  }

  // 接管工厂创建的描述符，随处理器析构自动关闭。
  BackgroundRunner(int fd)
      : timer_(fd) {}

  // 向事件循环提供定时器的监听目标。
  int fd() const override { return timer_; }
  // 每次就绪合并处理累计到期次数，完成一轮全设备检查。
  void handleEvents(uint32_t /* events */) override {
    // 只需消费定时器通知，无需按到期次数逐次重放。
    std::array<char, 64> buf;
    // 尝试读走待处理的计时通知，短读即结束。
    while (true) {
      // 读取 timerfd 会消费累计到期计数，返回值是读取的字节数。
      auto read = ::read(timer_, buf.data(), buf.size());
      // 正常的八字节计数和负错误码都会使本轮停止读取。
      if (read < (int)buf.size()) {
        // 退出读取循环后仍执行一次巡检。
        break;
      }
    }

    // 遍历管理器保留的设备，逐台补查通知和端口。
    for (auto &dev : IBDevice::all()) {
      // 先消费待处理事件，使致命状态能阻止后续属性刷新。
      dev->checkAsyncEvent();
      // 即使没有异步通知也逐个查询启动时保留的端口。
      for (auto &[portNum, port] : dev->ports()) {
        // 单次刷新错误不会中断其他端口巡检，下一周期可再次查询。
        dev->updatePort(portNum);
      }
    }
  }

 private:
  // 处理器持有定时描述符，事件循环停止后随引用释放。
  FdWrapper timer_;
};

// 每台设备有独立的事件处理器，把描述符就绪转为 verbs 事件消费。
class IBDevice::AsyncEventHandler : public EventLoop::EventHandler {
 public:
  // 持有设备引用，保证就绪回调期间上下文仍有效。
  AsyncEventHandler(IBDevice::Ptr dev)
      : dev_(dev) {}

  // 返回设备自己的异步事件描述符，与各连接的 CQ 通知通道分开。
  int fd() const override { return dev_->context()->async_fd; }
  // 忽略 epoll 位图，具体事件类型由 verbs 读取结果决定。
  void handleEvents(uint32_t /* epollEvents */) override { return dev_->checkAsyncEvent(); }

 private:
  // 管理器释放处理器时才撤销这份设备引用。
  IBDevice::Ptr dev_;
};

// 全进程累计设备致命事件，管理器停止时不会把计数清零。
std::atomic<uint64_t> IBDevice::fatalEvent{0};

// 在注册项互斥锁内尝试把仍存在的队列对切换到错误状态。
bool IBDevice::PortSocketRegistration::forceQpError() const {
  // 持锁直到驱动调用返回，防止套接字并发清空指针后销毁 QP。
  auto qp = qp_.lock();
  // 快照可能早于套接字析构，取得锁时必须重新检查借用指针。
  if (*qp == nullptr) {
    // 已清空的注册项不会计入本轮置错尝试数。
    return false;
  }
  // 仅准备错误状态，其他队列对属性无需改变。
  ibv_qp_attr attr{.qp_state = IBV_QPS_ERR};
  // 请求驱动使未完成的工作进入冲刷流程，具体完成结果由套接字读取 CQ。
  auto ret = ibv_modify_qp(*qp, &attr, IBV_QP_STATE);
  // 驱动拒绝状态切换时仅记录错误，不在这里销毁或重试 QP。
  XLOGF_IF(CRITICAL, ret != 0, "failed to force QP to ERR, ret {}", ret);
  // 即使驱动返回错误也算尝试过，端口扫描按此布尔值累计。
  return true;
}

// 等待正在置错的调用退出后清空指针，令所有旧快照都无法再操作该 QP。
void IBDevice::PortSocketRegistration::clear() { *qp_.lock() = nullptr; }

// QP 创建后立即按本地端口登记，并在同一个注册表临界区补查掉线状态。
IBDevice::PortSocketRegistrationPtr IBDevice::registerSocket(ibv_qp *qp, uint8_t portNum) const {
  // 创建与套接字寿命独立的注册项，只借用套接字拥有的队列对。
  auto registration = PortSocketRegistrationPtr(new PortSocketRegistration(qp));
  // 与端口扫描复制集合、析构移除条目共用设备级互斥锁。
  auto guard = portSockets_.lock();
  // 先登记再复查，后续扫描可见此项，若扫描已取走快照则由下方检查补做置错。
  guard->operator[](portNum).insert(registration);

  // Serialize this check with closeSocketsOnPort. If a port-down event updated the
  // live port state before this QP reached the registry, the event sweep may already
  // have completed; force the newly registered QP to ERROR here so it cannot miss the
  // event and wait for the normal QP timeout.
  // 查找设备实时端口记录，建连快照可能仍显示故障前的状态。
  auto port = ports_.find(portNum);
  // 仅在启用主动置错且端口受管理时补查，其他情况仍保留注册项。
  if (IBManager::instance().config().close_connections_on_port_down() && port != ports_.end()) {
    // 在注册表锁内短暂持有属性读锁，取出最近一次发布的端口状态。
    auto state = port->second.attr.rlock()->state;
    // 致命故障可能先于逐端口标记，设备标志和端口状态任一异常都需置错。
    if (deviceFailed_ || (state != IBV_PORT_ACTIVE && state != IBV_PORT_ACTIVE_DEFER)) {
      // 若掉线扫描正等待注册表锁，它稍后还可能对同一 QP 再次尝试置错。
      registration->forceQpError();
    }
  }
  // 即使已尝试置错也返回注册凭据，析构仍需清空并移除它。
  return registration;
}

// 套接字清空借用指针后从端口集合撤销注册。
void IBDevice::unregisterSocket(const PortSocketRegistrationPtr &registration, uint8_t portNum) const {
  // 与新注册和扫描快照串行修改端口到注册集合的映射。
  auto guard = portSockets_.lock();
  // 按创建 QP 时的端口号定位集合，查找不会创建新条目。
  auto it = guard->find(portNum);
  // 端口没有登记项时无需再做清理。
  if (it != guard->end()) {
    // 仅移除当前凭据，已被扫描复制的共享引用仍然有效。
    it->second.erase(registration);
    // 最后一条连接移除后同步清理端口键。
    if (it->second.empty()) {
      // 避免后续扫描把空集合当作仍有连接的端口。
      guard->erase(it);
    }
  }
}

// 截取指定端口的注册快照，在设备级锁外逐个请求 QP 置错。
size_t IBDevice::closeSocketsOnPort(uint8_t portNum) const {
  // 局部集合延长注册项寿命，实际 QP 仍可能被套接字清空。
  PortSocketSet registrations;
  {
    // 复制期间禁止同一设备上的注册和移除改变集合。
    auto guard = portSockets_.lock();
    // 本次只取指定端口的登记项，设备致命事件会对每个受管端口分别调用。
    auto it = guard->find(portNum);
    // 没有该端口的记录就没有需要操作的 QP。
    if (it == guard->end()) {
      // 返回零且作用域退出时自动释放注册表锁。
      return 0;
    }
    // 复制共享指针后立即离开锁作用域，避免驱动调用拖住整张表。
    registrations = it->second;
  }

  // 累计实际拿到非空 QP 的次数，结果只用于记录影响范围。
  size_t closed = 0;
  // 快照不再变化，但每一项仍需与对应套接字的析构同步。
  for (const auto &registration : registrations) {
    // 被并发清空的项贡献零，存活项即使切换失败也贡献一。
    closed += registration->forceQpError();
  }
  // 返回尝试数，套接字移除和在途工作完成各有独立路径。
  return closed;
}

// 从非阻塞异步队列逐项读取、分派并确认本设备的事件。
void IBDevice::checkAsyncEvent(int (*getEvent)(ibv_context *, ibv_async_event *)) const {
  XLOGF(DBG, "IBDevice {} check async event.", name());

  // The async fd is registered with EPOLLET and is non-blocking: drain *all* pending
  // events until EAGAIN, otherwise events beyond the first would be lost until the
  // next edge (e.g. simultaneous port-down events on multiple ports).
  // 边沿触发下必须连续读取，直到驱动报告暂时无事件或读取失败。
  while (true) {
    // 每轮使用独立事件对象，使确认动作与本轮成功读取配对。
    ibv_async_event event;
    // 通过传入的读取函数填充事件，生产路径默认调用 ibv_get_async_event。
    auto ret = getEvent(context(), &event);
    // 读取未成功时没有可供分派或确认的事件。
    if (ret != 0) {
      // 在日志和指标调用之前保存系统错误号。
      auto error = errno;
      // 信号中断无法证明队列已空。
      if (error == EINTR) {
        // 在本次就绪回调中立即重试，避免等待下一次边沿。
        continue;
      }
      // 暂无数据是正常排空终点，其他错误才计入读取失败。
      if (error != EAGAIN && error != EWOULDBLOCK) {
        // 用设备名和错误号区分驱动读取故障与已读取的设备事件。
        asyncEventReadFailed.addSample(
            1,
            {{monitor::TagKey::kInstance, name()}, {monitor::TagKey::kTag, fmt::format("{}", error)}});
        XLOGF(CRITICAL, "IBDevice {} failed to get async event, fd {}, errno {}", name(), context()->async_fd, error);
      }
      // 本次停止排空，后续就绪通知或周期巡检还会再次尝试。
      return;
    }
    // Event objects must stay alive through ack; do not destroy their verbs resources in handleAsyncEvent.
    // 每轮离开作用域时确认已取得的事件，随后才读取下一个。
    SCOPE_EXIT { ibv_ack_async_event(&event); };
    // 在确认前使用事件关联的 verbs 对象，处理器不负责释放这些对象。
    handleAsyncEvent(event);
  }
}

// 先将已知端口标为掉线，使即将注册的连接能看到故障。
void IBDevice::markPortDown(uint8_t portNum) const {
  // 异步通知来自设备所有物理端口，可能包含已被过滤者。
  auto port = ports_.find(portNum);
  // 未纳入管理的端口没有属性缓存或区域标签。
  if (port == ports_.end()) {
    // 忽略该端口而不创建新的管理记录。
    return;
  }
  // 用端口写锁只改状态字段，保留原有链路参数供之后重新查询。
  port->second.attr.wlock()->state = IBV_PORT_DOWN;
  // 此时属性写锁已释放，并发刷新可能已恢复活动状态，不能用该指标代替端口缓存判定。
  deviceCnt.set(-1, getPortTags(*this, portNum, port->second.zones));
}

// 按 verbs 事件类型区分局部队列异常、端口变化和整台设备失效。
void IBDevice::handleAsyncEvent(const ibv_async_event &event, void (*dumpDevices)(std::string_view) noexcept) const {
  // 先把事件类型转换为可供日志、指标和诊断共用的名称。
  auto eventName = std::string(magic_enum::enum_name(event.event_type));
  // 当前枚举表可能尚未收录驱动报告的新事件。
  if (eventName.empty()) {
    // 附带原始数值以区分不同的未知事件。
    eventName = fmt::format("UNKNOWN_{}", static_cast<int>(event.event_type));
  }
  // 端口事件传入端口号，队列或设备事件只使用设备名。
  auto recordEvent = [&](std::optional<int> portNum = {}) {
    // 以事件名区分类型，按设备或设备端口累计发生次数。
    events.addSample(1,
                     {{monitor::TagKey::kInstance, eventName},
                      {monitor::TagKey::kTag, portNum ? fmt::format("{}:{}", name(), *portNum) : name()}});
  };
  // 按事件类型选择联合体中有效的成员及对应的恢复范围。
  switch (event.event_type) {
    // 完成队列出错可能丢失完成通知，普通 QP 冲刷无法证明在途操作已结束。
    case IBV_EVENT_CQ_ERR:
      // 按设备记录 CQ 故障，不走端口掉线扫描。
      recordEvent();
      // CQ failure can lose completions; the normal QP flush path cannot safely recover its in-flight RDMA.
      XLOGF(DFATAL, "IBDevice {} get event {}, cq {}", name(), eventName, fmt::ptr(event.element.cq));
      break;
    // 队列对致命错误、请求错误、访问错误及路径迁移失败共用 QP 诊断。
    case IBV_EVENT_QP_FATAL:
    case IBV_EVENT_QP_REQ_ERR:
    case IBV_EVENT_QP_ACCESS_ERR:
    case IBV_EVENT_PATH_MIG_ERR:
      // 在事件确认前读取关联 QP 信息，这里不修改整台设备的可用性。
      recordEvent();
      XLOGF(ERR,
            "IBDevice {} get event {}, qp {} (qpn {})",
            name(),
            eventName,
            fmt::ptr(event.element.qp),
            event.element.qp->qp_num);
      break;
    // 共享接收队列错误只记录关联对象，不触发所有端口下线。
    case IBV_EVENT_SRQ_ERR:
      // 将共享接收队列异常计入设备事件。
      recordEvent();
      XLOGF(ERR, "IBDevice {} get event {}, srq {}", name(), eventName, fmt::ptr(event.element.srq));
      break;
    // 工作队列致命错误的作用对象是 WQ，不等同于设备致命故障。
    case IBV_EVENT_WQ_FATAL:
      // 记录工作队列事件后仍由外层统一确认。
      recordEvent();
      XLOGF(ERR, "IBDevice {} get event {}, wq {}", name(), eventName, fmt::ptr(event.element.wq));
      break;
    // 通信建立、发送队列排空、迁移成功和最后工作项通知都关联 QP。
    case IBV_EVENT_COMM_EST:
    case IBV_EVENT_SQ_DRAINED:
    case IBV_EVENT_PATH_MIG:
    case IBV_EVENT_QP_LAST_WQE_REACHED:
      // 这些通知仅用于观察队列状态，RDMA 批次完成仍由 CQ 路径判断。
      recordEvent();
      XLOGF(DBG,
            "IBDevice {} get event {}, qp {} (qpn {})",
            name(),
            eventName,
            fmt::ptr(event.element.qp),
            event.element.qp->qp_num);
      break;
    // 共享接收队列达到阈值与共享队列本身出错分开记录。
    case IBV_EVENT_SRQ_LIMIT_REACHED:
      // 记录阈值通知，不修改端口属性。
      recordEvent();
      XLOGF(DBG, "IBDevice {} get event {}, srq {}", name(), eventName, fmt::ptr(event.element.srq));
      break;
    // 整台设备失效后要阻止新建连接，并视配置处理已有连接。
    case IBV_EVENT_DEVICE_FATAL:
      // 按设备累计一次致命通知，随后逐端口更新可用状态。
      recordEvent();
      XLOGF(CRITICAL, "IBDevice {} get event {}", name(), eventName);
      // 先发布不可恢复标志，阻止新开端口和后续巡检把设备恢复为可用。
      deviceFailed_ = true;
      // 第一轮先让所有受管端口都对读者显示不可用。
      for (auto &[portNum, _] : ports_) {
        // 在各自的属性写锁下标记掉线并更新该端口的状态值。
        markPortDown(portNum);
      }
      // 关闭主动置错只跳过这里的逐端口扫描，下方仍会递增全局故障计数。
      if (IBManager::instance().config().close_connections_on_port_down()) {
        // 第二轮逐端口扫描注册快照，此时没有持有任何端口属性锁。
        for (auto &[portNum, _] : ports_) {
          // 让存活 QP 尽快报告失败，实际回收仍由套接字负责。
          auto closed = closeSocketsOnPort(portNum);
          XLOGF_IF(CRITICAL, closed != 0, "IBDevice {} force {} sockets on port {} to error", name(), closed, portNum);
        }
      }
      // Client 发现计数增加会清理全部出入站连接，非纯 TCP 的应用主循环见到非零值就进入退出路径。
      ++IBDevice::fatalEvent;
      break;
    // 单端口故障可通过后续查询恢复，不设置整台设备的永久故障标志。
    case IBV_EVENT_PORT_ERR:
      // 记录事件携带的物理端口号，区分同一设备的不同链路。
      recordEvent(event.element.port_num);
      XLOGF(CRITICAL, "IBDevice {}:{} get event {}", name(), event.element.port_num, eventName);
      // 在重查前先置为掉线，即使查询失败也不会继续显示旧的活动状态。
      markPortDown(event.element.port_num);
      // 立即尝试获取最新状态，查询失败不会阻止下方按事件处理旧连接。
      updatePort(event.element.port_num);
      // 启用主动置错时，即使重查已恢复活动也会扫描，恢复后到截取快照前新登记的 QP 也可能被置错。
      if (IBManager::instance().config().close_connections_on_port_down()) {
        // 仅尝试置错事件所指端口的 QP，其他端口无需断开。
        auto closed = closeSocketsOnPort(event.element.port_num);
        XLOGF_IF(CRITICAL,
                 closed != 0,
                 "IBDevice {} force {} sockets on port {} to error",
                 name(),
                 closed,
                 event.element.port_num);
      }
      break;
    // 端口恢复、标识符或分区变化等通知统一触发属性重查。
    case IBV_EVENT_PORT_ACTIVE:
    case IBV_EVENT_LID_CHANGE:
    case IBV_EVENT_PKEY_CHANGE:
    case IBV_EVENT_SM_CHANGE:
    case IBV_EVENT_CLIENT_REREGISTER:
    case IBV_EVENT_GID_CHANGE:
      // 按受影响端口记录变化，便于同后续查询结果对照。
      recordEvent(event.element.port_num);
      XLOGF(INFO, "IBDevice {}:{} get event {}", name(), event.element.port_num, eventName);
      // 刷新属性失败留给后续巡检，区域表不重建，GID 在下次开端口时重查。
      updatePort(event.element.port_num);
      break;
    // 未识别事件没有可安全假定的联合体成员。
    default:
      // 只记录设备级信息并继续外层确认流程。
      recordEvent();
      XLOGF(WARN, "IBDevice {} get unexpected async event {}", name(), eventName);
      break;
  }
  // 仅端口故障、恢复或 GID 变化触发全设备现场记录。
  if (event.event_type == IBV_EVENT_PORT_ERR || event.event_type == IBV_EVENT_PORT_ACTIVE ||
      event.event_type == IBV_EVENT_GID_CHANGE) {
    // 传入回调时用它接收事件名，否则由默认诊断函数查询当前系统状态。
    (dumpDevices ? dumpDevices : &IBDevice::dumpAllDevices)(eventName);
  }
}

// 按触发原因转储指定设备端口的实时 GID 表，保留空槽和不可读槽位的区别。
void IBDevice::dumpGidTable(ibv_context *context,
                            std::string_view name,
                            [[maybe_unused]] std::optional<uint32_t> driverId,
                            uint8_t port,
                            const ibv_port_attr &attr,
                            std::string_view reason) noexcept {
  // 将整次诊断限制在异常边界内，避免干扰启动或异步事件确认。
  try {
    XLOGF(INFO, "IBDevice {}:{} GID table begin, reason {}, entries {}", name, port, reason, attr.gid_tbl_len);
    // 依据本次查询到的完整表长遍历，包含建连扫描上限之外的槽位。
    for (int index = 0; index < attr.gid_tbl_len; ++index) {
      // 为当前槽位准备独立地址，避免沿用之前的表项。
      ibv_gid gid{};
      // 类型从零开始，旧版查询未补查的条目会保留此值。
      uint32_t gidType = 0;
#if HF3FS_HAVE_IBV_QUERY_GID_EX
      // 扩展接口可在同一次调用中获取地址和类型。
      ibv_gid_entry entry{};
      // 在指定上下文和端口查询当前索引，保留原始位置供日志对照。
      auto ret = ibv_query_gid_ex(context, port, index, &entry, 0);
      // 取出完整地址以识别全零槽位。
      gid = entry.gid;
      // 取出协议类型，诊断时也保留非 RoCEv2 项。
      gidType = entry.gid_type;
#else
      // 旧接口仅填充地址，非空以太网条目稍后再补类型。
      auto ret = ibv_query_gid(context, port, index, &gid);
#endif
      // 兼容两种错误码返回形式，成功时避免误用遗留的 errno。
      auto error = ret > 0 ? ret : (ret ? errno : 0);
      // 无数据代表空槽，其他错误则表示本次无法读出该项。
      if (error && error != ENODATA) {
        XLOGF(INFO, "IBDevice {}:{} GID[{}] unavailable, errno {}", name, port, index, error);
        // 当前索引不可读时继续记录其余表项。
        continue;
      }
      // 同时检查地址的两个半部，将全零地址和无数据都归为空槽。
      bool empty = error == ENODATA || (gid.global.subnet_prefix == 0 && gid.global.interface_id == 0);
      // 空槽没有可信的地址或协议类型。
      if (empty) {
        // 清除查询失败时可能留下的部分地址。
        gid = {};
        // 用零表示该空槽没有可展示的协议类型。
        gidType = 0;
      }
#if !HF3FS_HAVE_IBV_QUERY_GID_EX
      // 旧接口只需为非空的以太网 GID 补查 RoCE 类型。
      if (!empty && attr.link_layer == IBV_LINK_LAYER_ETHERNET) {
        // 传入可选驱动编号，兼容查询也可通过 sysfs 读取。
        auto type = queryGidType(context, port, index, driverId);
        // 类型查不到时仍可展示已经读取的地址及具体错误。
        if (type.hasError()) {
          XLOGF(INFO, "IBDevice {}:{} GID[{}] {}, type unavailable: {}", name, port, index, gid, type.error());
          // 跳过通用输出，避免把缺失类型误报为已确认的零值。
          continue;
        }
        // 将补查得到的类型连同相同索引的地址一起记录。
        gidType = *type;
      }
#endif
      XLOGF(INFO, "IBDevice {}:{} GID[{}] {}, type {}, empty {}", name, port, index, gid, gidType, empty);
    }
    XLOGF(INFO, "IBDevice {}:{} GID table end, reason {}", name, port, reason);
  // 格式化等异常终止本次端口转储，调用者仍可继续检查其他端口。
  } catch (...) {
    // A diagnostic dump is best effort, including allocation/formatting failures.
  }
}

// 启动或链路变化时重新枚举系统接口和设备，诊断结果不写回管理器。
void IBDevice::dumpAllDevices(std::string_view reason) noexcept {
  try {
    XLOGF(INFO, "RDMA inventory begin, reason {}", reason);
    // IfAddrs::load() caches its first result. Diagnostics must query live data.
    // 接收本次系统调用分配的接口链表，绕开首次加载的缓存。
    ifaddrs *addresses = nullptr;
    // 成功取得实时地址后再遍历，失败仍继续检查 verbs 设备。
    if (getifaddrs(&addresses) == 0) {
      // 无论正常离开还是诊断抛出异常都归还系统分配的链表。
      SCOPE_EXIT { freeifaddrs(addresses); };
      // 遍历每条地址记录，同一接口可能同时具有多个地址。
      for (auto address = addresses; address; address = address->ifa_next) {
        // 部分接口条目没有地址，无法读取地址族。
        if (!address->ifa_addr) {
          // 跳过缺失地址的记录，继续检查下一项。
          continue;
        }
        // 根据地址族确定底层套接字地址结构。
        auto family = address->ifa_addr->sa_family;
        // 这里只展示 IPv4 和 IPv6，排除链路层等其他地址。
        if (family != AF_INET && family != AF_INET6) {
          // 其他地址族不能按下面的两种结构解释。
          continue;
        }
        // 从对应结构中提取网络字节序地址，排除端口号等非地址字段。
        const void *bytes =
            family == AF_INET
                ? static_cast<const void *>(&reinterpret_cast<sockaddr_in *>(address->ifa_addr)->sin_addr)
                : static_cast<const void *>(&reinterpret_cast<sockaddr_in6 *>(address->ifa_addr)->sin6_addr);
        // 按较长的 IPv6 文本格式预留输出空间。
        char text[INET6_ADDRSTRLEN];
        // 转换成功才记录接口名、地址和系统启用标志。
        if (inet_ntop(family, bytes, text, sizeof(text))) {
          XLOGF(INFO,
                "Network interface {}, addr {}, up {}",
                address->ifa_name,
                text,
                (address->ifa_flags & IFF_UP) != 0);
        }
      }
    } else {
      XLOGF(WARN, "RDMA inventory cannot query interface addresses, errno {}", errno);
    }

    // 重新统计当前可见的设备，数量可与管理器接纳的设备数不同。
    int count = 0;
    // 现场枚举包含被启动配置过滤掉的设备。
    auto list = ibv_get_device_list(&count);
    // 取不到列表时无法继续设备诊断。
    if (!list) {
      XLOGF(WARN, "RDMA inventory cannot enumerate devices, errno {}", errno);
      // 仅结束本次记录，保留管理器已有的设备状态。
      return;
    }
    // 确保临时上下文使用完枚举项后再释放列表。
    SCOPE_EXIT { ibv_free_device_list(list); };
    // 按系统可见范围逐台读取硬件和端口信息。
    for (int i = 0; i < count; ++i) {
      // 用设备名关联已打开的上下文，枚举下标不等于管理器编号。
      const auto name = ibv_get_device_name(list[i]);
      // 尚未匹配时将该设备视为需要临时打开的候选。
      const IBDevice *managed = nullptr;
      // 只在本轮启动保留的设备中查找可复用的上下文。
      for (const auto &device : all()) {
        // 同名时直接使用受管设备已持有的资源。
        if (device->name() == name) {
          // 借用设备指针，所有权继续留在管理器的列表中。
          managed = device.get();
          // 找到名称匹配项即停止搜索。
          break;
        }
      }
      // Reuse managed contexts; briefly open other visible devices without PDs,
      // sockets, event registration, or changing the manager's device/zone maps.
      // 为未受管设备准备只在本轮循环内存在的上下文句柄。
      std::unique_ptr<ibv_context, decltype(&ibv_close_device)> temporary(nullptr, ibv_close_device);
      // 只有管理器未持有此设备时才额外打开。
      if (!managed) {
        // 临时句柄离开本轮作用域就关闭，不分配保护域或注册回调。
        temporary.reset(ibv_open_device(list[i]));
      }
      // 后续查询统一使用借用的受管上下文或刚打开的临时上下文。
      auto context = managed ? managed->context() : temporary.get();
      // 临时打开失败时没有可用于查询的设备句柄。
      if (!context) {
        XLOGF(WARN, "RDMA inventory cannot open device {}, errno {}", name, errno);
        // 当前设备不可访问不妨碍继续枚举其他设备。
        continue;
      }
      // 独立接收诊断所需的设备属性，避免修改启动缓存。
      ibv_device_attr attr{};
      // 现场查询固件信息和物理端口数，决定下一层遍历边界。
      if (auto ret = ibv_query_device(context, &attr); ret != 0) {
        XLOGF(WARN, "RDMA inventory cannot query device {}, errno {}", name, ret);
        // 无法确定端口范围时跳过该设备并释放临时句柄。
        continue;
      }
      // 扩展接口无需驱动编号，兼容路径才会填写可选值。
      std::optional<uint32_t> driverId;
#if !HF3FS_HAVE_IBV_QUERY_GID_EX
      // 受管设备复用缓存编号，临时设备按名称另查。
      driverId = managed ? managed->gidDriverId() : queryGidDriverId(name);
      XLOGF_IF(WARN, !managed && !driverId, "{} cannot resolve GID ioctl driver ID; trying sysfs", name);
#endif
      XLOGF(INFO,
            "RDMA device {}, managed {}, firmware {}, vendor {}, hardware {}, ports {}",
            name,
            managed != nullptr,
            attr.fw_ver,
            attr.vendor_id,
            attr.hw_ver,
            attr.phys_port_cnt);
      // 遍历全部物理端口，包含未通过启动筛选的端口。
      for (unsigned port = 1; port <= attr.phys_port_cnt; ++port) {
        // 每个端口独立接收最新属性及 GID 表长。
        ibv_port_attr portAttr{};
        // 直接从设备查询，避免把缓存的掉线状态当成实时查询结果。
        if (auto ret = ibv_query_port(context, port, &portAttr); ret != 0) {
          XLOGF(WARN, "RDMA inventory cannot query port {}:{}, errno {}", name, port, ret);
          // 属性查询失败时跳过本端口的区域与 GID 记录。
          continue;
        }
        XLOGF(INFO, "RDMA port {}:{}, {}", name, port, portAttr);
        // 只有受管设备才有启动时确定的端口区域信息。
        if (managed) {
          // 按物理端口号对照管理器保留的拓扑记录。
          auto configured = managed->ports().find(port);
          // 被过滤的物理端口仍可转储 GID，但没有已配置的区域可展示。
          if (configured != managed->ports().end()) {
            XLOGF(INFO, "RDMA port {}:{} configured zones {}", name, port, fmt::join(configured->second.zones, ";"));
          }
        }
        // 将本端口的实时属性、驱动编号和触发原因传给完整表转储。
        dumpGidTable(context, name, driverId, port, portAttr, reason);
      }
    }
    XLOGF(INFO, "RDMA inventory end, reason {}, devices {}", reason, count);
  // 即使诊断中途异常也不向启动流程或事件分派器传播。
  } catch (...) {
    // Diagnostics, including allocation and logging, must never escape.
  }
}

/* IBPort */
// 构造连接专属的端口快照，并检查绑定设备与 RoCE 源地址的约束。
IBPort::IBPort(std::shared_ptr<const IBDevice> dev,
               uint8_t portNum,
               ibv_port_attr attr,
               std::optional<std::pair<ibv_gid, uint8_t>> rocev2Gid)
    // 保留设备共享引用，防止建连期间上下文随外部引用释放。
    : dev_(dev),
      // 保存物理端口号，用于配置 QP 和登记掉线通知。
      portNum_(portNum),
      // 复制本次查询结果，后续设备缓存变化不影响此快照。
      attr_(attr),
      // 将选中的本地源地址和表下标一起保留给握手及路由配置。
      rocev2Gid_(rocev2Gid) {
  // 允许未绑定的默认对象，绑定后端口号必须存在于该设备的端口表。
  XLOGF_IF(FATAL, (dev && !dev->ports().contains(portNum)), "IBDevice {} doesn't have port {}!", dev->name(), portNum);
  // 已绑定的以太网端口必须有源 GID，缺失时视为构造约束被破坏。
  XLOGF_IF(FATAL, (dev && isRoCE() && !rocev2Gid_), "{}:{} doesn't find RoCE v2 GID", dev->name(), portNum);
}

/* IBManager */
// 接收 Transport 释放的套接字所有权，转交进程管理器决定是否延迟关闭。
void IBManager::close(std::unique_ptr<IBSocket> socket) { return instance().closeImpl(std::move(socket)); }

// 单例构造时尚未打开设备，实际资源由启动流程建立。
IBManager::IBManager() = default;
// 进程退出时按显式停止的顺序回收仍持有的资源。
IBManager::~IBManager() { reset(); }

// 在入口配置下建立整套设备和事件资源，最后才发布已初始化状态。
Result<Void> IBManager::startImpl(IBConfig config) {
  // 已完成启动时复用现有设备，不应用本次传入的新配置。
  if (inited_) {
    // 重复启动直接报告成功，不再向事件循环重复添加处理器。
    return Void{};
  }
  // 在首次可能失败的操作前安排统一回滚，覆盖下面各个提前返回点。
  SCOPE_EXIT {
    // 只有走到末尾发布成功标志后才跳过清理。
    if (!inited_) {
      // 按实际创建进度停止后台组件并撤销已保存的设备引用。
      reset();
    }
  };

  // 进程内记住 verbs 的 fork 初始化进度，管理器重启不清除此值。
  static bool forkInited = false;
  // 仅在启用 fork 安全且此前未完成初始化时调用底层接口。
  if (!forkInited && config.fork_safe()) {
    // 在设备打开和内存注册前请求 verbs 准备 fork 支持。
    auto ret = ibv_fork_init();
    // 当前实现仅将负返回值判为失败。
    if (ret < 0) {
      auto msg = fmt::format("ibv_fork_init failed {}", ret);
      XLOG(CRITICAL, msg);
      // 将底层返回值随初始化错误交回，保留以后再尝试初始化的机会。
      return makeError(RPCCode::kIBInitFailed, msg);
    }
    // 非负返回值都会置位，即使本轮稍后启动失败，下次启动也会跳过 ibv_fork_init。
    forkInited = true;
  }

  // 先保存本轮配置，后续异步回调和建连路径都从管理器读取。
  config_ = config;
  // 按进程配置枚举设备，获取已通过筛选的设备集合。
  auto devices = IBDevice::openAll(config_);
  // 枚举或设备初始化错误不受允许空设备列表选项影响。
  if (devices.hasError()) {
    XLOGF(ERR, "Failed to open all IBDevices, error {}", devices.error());
    // 保留原始错误码，离开函数时触发启动回滚。
    return makeError(devices.error());
  // 只有探测成功却没有保留设备时才进入空列表分支。
  } else if (devices->empty()) {
    // 允许空表时仍可完成启动，RDMABuf 的逐设备注册循环也会直接结束，得不到任何设备键。
    if (config_.allow_no_usable_devices()) {
      XLOGF(WARN, "IBManager can't find available device!");
    } else {
      XLOGF(ERR, "IBManager can't find available device!");
      // 禁止空列表时报告设备未找到，不启动后台线程。
      return makeError(RPCCode::kIBDeviceNotFound);
    }
  }

  // 先接管设备列表，现场诊断和后台巡检从此处取得设备。
  devices_ = std::move(*devices);
  // 在启动事件处理前记录受管设备与系统实际可见设备的差异。
  IBDevice::dumpAllDevices("startup");
  // 创建供套接字管理、周期巡检和异步设备事件共用的循环。
  eventLoop_ = EventLoop::create();
  // 启动命名事件线程，为后续描述符注册准备 epoll。
  auto result = eventLoop_->start("IBManager");
  // 启动失败时立即返回并由作用域清理已接管的设备。
  RETURN_ON_ERROR(result);

  // 创建套接字定时处理器，负责排空超时和在途提交的超时检查。
  socketManager_ = IBSocketManager::create();
  // 定时描述符创建失败时无法提供超时处理。
  if (!socketManager_) {
    // 返回初始化错误，已启动的事件线程由回滚路径停止。
    return makeError(RPCCode::kIBInitFailed, "Failed to create IBSocketManager");
  }
  // 将套接字管理器的定时器加入边沿触发监听，注册失败同样回滚。
  RETURN_ON_ERROR(eventLoop_->add(socketManager_, (EPOLLIN | EPOLLOUT | EPOLLET)));

  // 另建低频巡检定时器，周期补查设备状态和遗漏的事件。
  devBgRunner_ = IBDevice::BackgroundRunner::create();
  // 创建巡检器失败时不发布缺少巡检能力的管理器。
  if (!devBgRunner_) {
    // 通过统一清理路径停止此前启动的套接字管理器和事件循环。
    return makeError(RPCCode::kIBInitFailed, "Failed to create IBDevice::BackgroundRunner");
  }
  // 在逐设备监听之前安装全局巡检器，注册错误会中止启动。
  RETURN_ON_ERROR(eventLoop_->add(devBgRunner_, (EPOLLIN | EPOLLOUT | EPOLLET)));

  // 为每台已接纳设备注册异步描述符并建立区域索引。
  for (const auto &dev : devices_) {
    // 处理器持有当前设备，回调可以直接从对应上下文读取事件。
    auto handler = std::make_shared<IBDevice::AsyncEventHandler>(dev);
    // 采用边沿触发，处理器必须将非阻塞事件队列读到暂时为空。
    RETURN_ON_ERROR(eventLoop_->add(handler, (EPOLLIN | EPOLLOUT | EPOLLET)));
    // 事件循环保存弱引用，管理器必须另存强引用以维持监听。
    devEventHandlers_.push_back(handler);
    // 遍历已筛选的端口，沿用启动时确定的区域归属。
    for (const auto &port : dev->ports()) {
      // 若默认区域回退后仍为空，视为设备打开阶段的约束被破坏。
      XLOGF_IF(FATAL, port.second.zones.empty(), "Zone is empty for port {}:{}", dev->name(), port.first);
      // 同一端口可以在多个区域下分别登记。
      for (const auto &zone : port.second.zones) {
        // 未知区域保留在端口自身，不能作为已知区域加入反向索引。
        if (zone != IBConfig::kUnknownZone) {
          // 为区域追加设备引用和端口号，保留同一区域的其他可选链路。
          zone2port_.emplace(zone, std::pair<IBDevice::Ptr, uint8_t>{dev, port.first});
        }
      }
      // 事件线程已运行，需在读锁下取得可能刚被刷新的端口状态。
      auto state = port.second.attr.rlock()->state;
      // 用与巡检相同的正负值约定上报初始活动情况。
      deviceCnt.set(state == IBV_PORT_ACTIVE || state == IBV_PORT_ACTIVE_DEFER ? 1 : -1,
                    getPortTags(*dev, port.first, port.second.zones));
    }
  }

  // 设备、监听器和区域索引都就绪后才置位，同时阻止退出时回滚。
  inited_ = true;
  // 启动成功后调用方可以使用本轮设备和配置。
  return Void{};
}

// 按回调依赖顺序停止管理组件，同时容许启动中途只有部分资源存在。
void IBManager::reset() {
  // 先撤销就绪标志，后续清理尚未完成时查询者已能看到停止状态。
  inited_ = false;

  // 只有套接字管理器创建成功后才有待排空的连接需要处理。
  if (socketManager_) {
    // 事件循环继续处理完成通知，套接字管理器按 500 毫秒预算等待，随后清除剩余排空项。
    socketManager_->stopAndJoin();
    // 撤销管理器持有的共享引用，其他持有者仍可延长对象寿命。
    socketManager_.reset();
  }
  // 启动可能在创建事件循环前失败，此时无需等待线程。
  if (eventLoop_) {
    // 等待事件线程退出，避免清空设备列表时巡检回调仍在遍历。
    eventLoop_->stopAndJoin();
    // 释放管理器对事件循环的引用，后面再撤销各个处理器。
    eventLoop_.reset();
  }

  // 解除逐设备处理器持有的设备引用。
  devEventHandlers_.clear();
  // 释放巡检对象及其定时描述符。
  devBgRunner_.reset();
  // 清空按编号查找的设备列表，区域索引和外部快照仍可能持有设备。
  devices_.clear();
  // 最后释放各区域保存的设备引用，实际关闭取决于最后一个共享持有者。
  zone2port_.clear();
}

// 根据套接字管理器是否可用决定连接的最终持有者。
void IBManager::closeImpl(IBSocket::Ptr socket) {
  // 没有后台管理器时不再移交，独占参数会在返回时析构。
  if (socketManager_) {
    // 移交后由套接字管理器决定是否排空，完成、超时或积压淘汰都可结束等待。
    socketManager_->close(std::move(socket));
  }
}

}  // namespace hf3fs::net
