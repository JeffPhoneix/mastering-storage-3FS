#pragma once

#include <cerrno>
#include <folly/FBString.h>
#include <folly/IPAddressV4.h>
#include <folly/Range.h>
#include <folly/experimental/Bits.h>
#include <folly/logging/xlog.h>
#include <folly/system/Shell.h>
#include <map>
#include <net/if.h>
#include <sys/ioctl.h>
#include <vector>

#include "common/utils/Result.h"
#include "ifaddrs.h"

namespace hf3fs::net {

// 为监听地址筛选和 IB 设备匹配提供可复用的 IPv4 接口快照。
class IfAddrs {
 public:
  // 每条记录对应接口上的一个地址，同名接口可以有多条记录。
  struct Addr {
    // 保留主机位，供监听器绑定具体的本机地址。
    folly::IPAddressV4 ip;
    // 以连续前缀的位数表示掩码，范围为零到三十二。
    size_t mask;
    // 记录查询时是否设置 IFF_UP，查询失败也按未启用处理。
    bool up;

    // 复制地址、前缀长度和启用状态，使记录脱离系统接口链表。
    Addr(folly::IPAddressV4 ip, size_t mask, bool up)
        : ip(ip),
          mask(mask),
          up(up) {}
    // 清除主机位后配上前缀长度，得到该地址所属的网络。
    folly::CIDRNetworkV4 subnet() const { return {ip.mask(mask), mask}; }
  };
  // 用接口名作可重复的键，避免后一个地址覆盖同一网卡的其他地址。
  using Map = std::multimap<String, Addr>;

  // 返回首次枚举的结果副本，调用方修改副本不会改变缓存。
  static Result<std::multimap<String, Addr>> load() {
    // 监听器和 IB 设备枚举共用首次结果，首次失败也会缓存，后续调用不会重新探测。
    static Result<std::multimap<String, Addr>> result = loadOnce();
    return result;
  }

 private:
  // 从系统接口链表提取具备有效 IPv4 掩码的地址和接口标志。
  static Result<Map> loadOnce() {
    // 汇集有效地址，把网卡名和网络类型的筛选留给监听器。
    Map net2addr;
    // 成功枚举后链表由本函数负责释放。
    struct ifaddrs *ifaddrList;
    // 系统枚举失败时没有可遍历的地址列表。
    if (getifaddrs(&ifaddrList)) {
      XLOGF(ERR, "Failed to call getifaddrs, errno {}", errno);
      // Listener 将枚举错误转为 kListenFailed，IB 设备初始化则返回 kIBInitFailed。
      return makeError(StatusCode::kOSError, "Failed to call getifaddrs");
    }

    // 沿链表逐个检查地址节点，某个地址不适用时继续检查下一项。
    for (auto ifaddrIter = ifaddrList; ifaddrIter != nullptr; ifaddrIter = ifaddrIter->ifa_next) {
      // 名称指针借自当前节点，插入映射时会复制为字符串。
      auto name = ifaddrIter->ifa_name;
      // 地址和掩码缺一就无法计算子网，也不能读取缺失对象的地址族。
      if (ifaddrIter->ifa_addr == nullptr || ifaddrIter->ifa_netmask == nullptr) {
        XLOGF(DBG,
              "Skip ifaddr of {}, ifa_addr {} or ifa_netmask {} missing.",
              name,
              (void *)ifaddrIter->ifa_addr,
              (void *)ifaddrIter->ifa_netmask);
        // 跳过不完整节点，保留此前收集的地址。
        continue;
      }
      // 两个地址族都必须是 IPv4，才能按 sockaddr_in 读取。
      if (ifaddrIter->ifa_addr->sa_family != AF_INET || ifaddrIter->ifa_netmask->sa_family != AF_INET) {
        XLOGF(DBG,
              "Skip ifaddr of {}, address family {} {} != AF_INET",
              name,
              ifaddrList->ifa_addr->sa_family,
              ifaddrIter->ifa_netmask->sa_family);
        // 排除 IPv6 和链路层等其他类型的记录。
        continue;
      }

      // 从接口地址取出 IPv4 主机地址。
      auto ip = folly::IPAddressV4(((sockaddr_in *)ifaddrIter->ifa_addr)->sin_addr);
      // 将掩码展开为四个字节，以便核对每一位的位置。
      auto mask = folly::IPAddressV4(((sockaddr_in *)ifaddrIter->ifa_netmask)->sin_addr).toByteArray();
      // 统计置一位数作为候选网络前缀长度。
      auto maskBits = folly::Bits<uint8_t>::count(mask.begin(), mask.end());
      // 用候选长度生成标准掩码再逐字节比较，识别中间有空洞的掩码。
      if (folly::IPAddressV4::fetchMask(maskBits) != mask) {
        XLOGF(WARN, "IfAddr of {}, addr {}, mask {} is not valid!!!", name, ip.str(), folly::IPAddressV4(mask).str());
        // 非连续掩码不能表示成 CIDR 前缀，舍弃该地址。
        continue;
      }

      // 在接口标志查询成功前保持不可用状态。
      bool up = false;
      // 创建临时数据报套接字，用于向内核查询接口标志。
      int sock = socket(AF_INET, SOCK_DGRAM, 0);
      // 无法创建查询句柄时中断整次枚举。
      if (sock < 0) {
        // 此处直接返回错误，未经过循环后的链表释放点。
        return makeError(StatusCode::kOSError, "Failed to create socket {}", errno);
      } else {
        // 通过同一个结构传入接口名并接收内核填写的标志。
        struct ifreq ifr;
        // 按接口名定位要查询的设备，拷贝长度限制在名称字段内。
        strncpy(ifr.ifr_name, ifaddrIter->ifa_name, IFNAMSIZ - 1);
        // 读取接口标志失败时仍保留地址记录，供调用方按状态筛选。
        if (ioctl(sock, SIOCGIFFLAGS, &ifr) != 0) {
          XLOG(ERR, "Failed to query status of {}, errno {}", name, errno);
          // 监听器会跳过这条无法确认已启用的记录。
          up = false;
        } else {
          // 这里只判断管理上的启用标志，未检查链路是否连通。
          up = (ifr.ifr_flags & IFF_UP);
        }
        // 标志查询无论成败都关闭本轮临时套接字。
        close(sock);
      }

      // 将通过掩码检查的地址与刚查询的接口状态合并。
      auto addr = Addr{ip, maskBits, up};
      // 先保存记录，下面的名称前缀仅决定是否打印日志。
      net2addr.emplace(name, addr);

      // 在系统链表仍有效时借用名称做前缀匹配。
      auto fbs = folly::StringPiece(ifaddrIter->ifa_name);
      XLOGF_IF(INFO,
               fbs.startsWith("en") || fbs.startsWith("eth") || fbs.startsWith("ib"),
               "Get ifaddr of {}, addr {}, subnet {}, up {}",
               ifaddrIter->ifa_name,
               addr,
               addr.subnet(),
               up);
    }

    // 所需名称和地址都已复制，正常遍历结束后释放系统链表。
    freeifaddrs(ifaddrList);

    // 即使没有合格地址也返回成功的空映射，由监听器判断能否建立监听。
    return net2addr;
  }
};

}  // namespace hf3fs::net

FMT_BEGIN_NAMESPACE

// 接口地址的文本保留主机位，方便对照监听地址。
template <>
struct formatter<hf3fs::net::IfAddrs::Addr> : formatter<std::string_view> {
  // 将主机地址和前缀长度写入调用方提供的格式化上下文。
  template <typename FormatContext>
  auto format(const hf3fs::net::IfAddrs::Addr &addr, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}/{}", addr.ip.str(), addr.mask);
  }
};

// 子网的文本使用网络起始地址，便于和具体接口地址区分。
template <>
struct formatter<folly::CIDRNetworkV4> : formatter<std::string_view> {
  // 按 CIDR 二元组的地址和位数输出网络范围。
  template <typename FormatContext>
  auto format(const folly::CIDRNetworkV4 &network, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}/{}", network.first.str(), network.second);
  }
};

FMT_END_NAMESPACE