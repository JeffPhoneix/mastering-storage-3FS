#pragma once

#include <algorithm>
#include <cstdint>
#include <fmt/core.h>
#include <folly/IPAddressV4.h>
#include <folly/SocketAddress.h>
#include <folly/hash/Hash.h>
#include <folly/small_vector.h>
#include <scn/scn.h>
#include <span>
#include <utility>

#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"

namespace hf3fs::net {

// UNIX 地址用 ip 选择路径前缀，零号槽留空，后两个槽分别对应通用和 KV 套接字。
constexpr const char *kUnixDomainSocketPrefix[] = {nullptr, "/tmp/domain_socket.", "/tmp/hf3fs_kv_sock."};

// 将地址、端口和传输类型合在八字节内，供序列化、判等和连接查找共用。
struct Address {
  // IPv4 的四个字节按点分顺序存放，UNIX 类型复用此字段作为前缀下标。
  uint32_t ip{};
  // 保存数值端口，UNIX 类型将它用作套接字文件名的十进制后缀。
  uint16_t port{};
  // 传输标记占两字节，枚举名同时用于可读地址的协议部分。
  enum Type : uint16_t { TCP, RDMA, IPoIB, LOCAL, UNIX };
  // 省略协议时使用 TCP，其零值使全零对象可充当空地址。
  Type type = Type::TCP;
  // 通知 serde 可按对象表示复制，字段布局也就参与二进制编码。
  using is_serde_copyable = void;

  // 按完整的八字节编码恢复各字段，默认传零构造空地址。
  explicit Address(uint64_t addr = 0) { *reinterpret_cast<uint64_t *>(this) = addr; }
  // 按调用方给定的地址字节、端口和协议组装端点，不在这里校验可连接性。
  Address(uint32_t ip, uint16_t port, Type type)
      : ip(ip),
        port(port),
        type(type) {}

  // 传输层把 IPoIB、本地和 UNIX 端点也归入 TCP 套接字处理分支。
  bool isTCP() const { return type == Type::TCP || type == Type::IPoIB || type == Type::LOCAL || type == Type::UNIX; }
  // 只有显式 RDMA 标记会触发连接管理器的 RDMA 路径选择。
  bool isRDMA() const { return type == Type::RDMA; }
  // 监听和同步连接代码据此切换到文件系统套接字路径。
  bool isUNIX() const { return type == Type::UNIX; }

  // 比较完整编码，同一 IP 和端口使用不同协议时仍是两个地址。
  bool operator==(const Address &other) const { return uint64_t(*this) == uint64_t(other); }

  // 保留 IP 和端口生成 TCP 副本，供协商地址和路径键复用。
  Address tcp() { return Address{ip, port, Type::TCP}; }

  // 读取本机布局下的完整编码，供比较、排序和散列使用。
  operator uint64_t() const { return *reinterpret_cast<const uint64_t *>(this); }
  // 只保留 IP 与端口参与判空，避免协议位掩盖全零端点。
  uint64_t ipAndPort() const {
    // 要求 TCP 编码为零，否则清除协议后仍可能被判为有效。
    static_assert(TCP == 0);
    // Normalize address type to TCP (0) for comparison purposes
    // This allows comparing addresses regardless of their transport type
    // Used for detecting invalid addresses (0.0.0.0:0) across different protocols
    // 复制后再改写，调用方持有的原地址仍保留协议。
    auto v = *this;
    // 把类型字段归零，其他字节保持原样。
    v.type = TCP;
    // 借助整数转换交回可直接与零比较的编码。
    return v;
  }
  // 生成带协议名和数值端口的可读地址。
  std::string str() const {
    // 按内存顺序读取开头四字节，与点分地址解析时的写入顺序对应。
    auto &arr = *reinterpret_cast<const std::array<uint8_t, 4> *>(this);
    // 协议取枚举名称，UNIX 类型在这里也按数字字段展示。
    return fmt::format("{}://{}.{}.{}.{}:{}", magic_enum::enum_name(type), arr[0], arr[1], arr[2], arr[3], port);
  }
  // 向通用字符串转换入口提供完整端点文本。
  std::string toString() const { return str(); }
  // 可读序列化沿用带协议格式，读回时可恢复传输类型。
  std::string serdeToReadable() const { return toString(); }
  // 只输出点分地址，省略协议和端口。
  std::string ipStr() const {
    // 借用 IP 字段的四个字节，避免把整型数值直接当作十进制地址。
    auto &arr = *reinterpret_cast<const std::array<uint8_t, 4> *>(this);
    // 逐段输出四个字节，顺序与完整地址一致。
    return fmt::format("{}.{}.{}.{}", arr[0], arr[1], arr[2], arr[3]);
  }
  // 将 UNIX 端点还原为监听和连接双方约定的本地路径。
  Result<std::string> domainSocketPath() const {
    // 只有 UNIX 类型才允许把 IP 字段解释成前缀编号。
    if (UNLIKELY(type != Type::UNIX)) {
      // 协议不符时返回格式错误，阻止普通地址进入路径拼接。
      return makeError(StatusCode::kInvalidFormat, "invalid type: {} != UNIX", type);
    }
    // 排除空槽和越界编号，保证所选前缀可供格式化。
    if (UNLIKELY(ip == 0 || ip >= sizeof(kUnixDomainSocketPrefix) / sizeof(kUnixDomainSocketPrefix[0]))) {
      // 把无效下标交给直接调用方，便于定位错误的端点配置。
      return makeError(StatusCode::kInvalidFormat, "invalid ip: {}", ip);
    }
    // 在固定前缀后拼入端口号，生成双方使用的同一文件名。
    return fmt::format("{}{}", kUnixDomainSocketPrefix[ip], port);
  }

  // 转换为 Folly 套接字地址，供监听和异步连接使用。
  folly::SocketAddress toFollyAddress() const {
    // UNIX 地址按路径初始化，跳过 IPv4 转换。
    if (UNLIKELY(type == Type::UNIX)) {
      // 先保留默认地址，路径无效时本接口没有独立的错误返回通道。
      folly::SocketAddress ret;
      // 复用前缀校验和文件名拼接规则。
      auto result = domainSocketPath();
      // 仅在路径构造成功后设置套接字地址。
      if (LIKELY(bool(result))) {
        // 让 Folly 按本地套接字路径解释字符串。
        ret.setFromPath(*result);
      }
      // 路径错误时交回未设置路径的默认对象。
      return ret;
    }
    // 其余类型均用 IPv4 字节和端口构造套接字地址，协议仍由外层持有。
    return folly::SocketAddress{folly::IPAddressV4::fromLong(ip).toAddr(), port};
  }
  // 按 Folly 的 IPv4 整数表示转换，不携带端口和传输类型。
  folly::IPAddressV4 toFollyIP() const { return folly::IPAddressV4::fromLong(ip); }

  // 从含 IP 的 Folly 地址提取端点，传输类型由调用方另行指定。
  static Address fromFollyAddress(const folly::SocketAddress &follyAddr, Type type) {
    // 先取 IP 对象以判断能否装入四字节字段。
    auto IPAddr = follyAddr.getIPAddress();
    // 非 IPv4 时只把 IP 置零，端口和传入的协议仍会保留。
    return Address{IPAddr.isV4() ? IPAddr.asV4().toLong() : 0, follyAddr.getPort(), type};
  }

  // 按指定协议解析不含前缀的点分地址和端口。
  static Address fromString(std::string_view sv, Type type) {
    // 先写入传输类型，扫描只负责填充 IP 与端口。
    Address addr(0, 0, type);
    // 把四段数字直接写到地址对象起始的四个字节中。
    auto &arr = *reinterpret_cast<std::array<uint8_t, 4> *>(&addr);
    // 按四段八位数和一个十六位端口扫描，此处不另查尾部剩余文本。
    auto r = scn::scan(sv, "{}.{}.{}.{}:{}", arr[0], arr[1], arr[2], arr[3], addr.port);
    // 扫描失败就丢弃可能已写入的部分字段，统一返回全零地址。
    return r ? addr : Address{};
  }

  // 解析带可选协议前缀的地址，缺省按 TCP 读取。
  static Address fromString(std::string_view sv) {
    // 协议与数字地址用固定分隔串分开。
    constexpr std::string_view delimiter = "://";
    // 以首次出现的位置确定协议名范围。
    auto pos = sv.find(delimiter);
    // 找到分隔串才尝试解析协议枚举。
    if (pos != sv.npos) {
      // 只截取分隔串之前的名称，保留原输入用于回退。
      auto addressType = sv.substr(0, pos);
      // 忽略大小写匹配枚举，允许不同大小写的协议写法。
      auto opt = magic_enum::enum_cast<Type>(addressType, magic_enum::case_insensitive);
      // 仅识别出协议时才剥离前缀。
      if (opt) {
        // 将剩余的数字地址交给指定类型的扫描入口。
        return fromString(sv.substr(pos + delimiter.size()), *opt);
      }
    }
    // 缺少或无法识别协议时用完整输入尝试 TCP 解析，未知前缀仍在输入中。
    return fromString(sv, Type::TCP);
  }

  // 为需要错误状态的调用方包装返回空地址的解析接口。
  static Result<Address> from(std::string_view sv) {
    // 先按可选协议规则生成八字节端点。
    auto addr = fromString(sv);
    // 这里检查完整编码，协议非零的零 IP 零端口仍可能通过。
    if (UNLIKELY(!addr)) {
      // 全零结果转成格式错误并带回原始输入。
      return makeError(StatusCode::kInvalidFormat, "invalid address: {}", sv);
    }
    // 返回解析所得端点，后续加入地址列表时还会独立判空。
    return addr;
  }

  // 可读反序列化通过 Result 将格式错误传回配置读取方。
  static Result<Address> serdeFromReadable(std::string_view sv) { return from(sv); }
};
// 编译期限制地址总宽度，防止新增字段超出整数编码容量。
static_assert(sizeof(Address) == sizeof(uint64_t), "sizeof(Address) != sizeof(uint64_t)");

// A canonical sorted list of equivalent addresses that all point to the same
// server (e.g. one address per NIC). Insertion order does not affect identity or
// connection preference; callers must consistently supply the complete list.
// Invalid (0.0.0.0:0) addresses and duplicates are dropped on insertion.
// 连接管理器以同一服务端的完整地址集合为键，重试顺序另存于候选数组。
struct AddressList {
  // 空集合可表示尚未提供目的端点。
  AddressList() = default;
  // 单地址隐式转换也经过判空，空地址不会占据首位。
  /* implicit */ AddressList(Address addr) { push(addr); }
  // 从初始化列表构造时统一执行排序和去重。
  AddressList(std::initializer_list<Address> list) {
    // 逐个取出输入端点，原始排列不会改变最终键。
    for (auto addr : list) {
      // 复用单项插入规则，跳过空地址及完全重复的项。
      push(addr);
    }
  }

  // 从只读连续区间复制地址，结果不依赖源区间的生命周期。
  static AddressList from(std::span<const Address> list) {
    // 从空集合开始积累有效端点。
    AddressList addrs;
    // 逐项读取视图，允许上游传入未排序的地址。
    for (auto addr : list) {
      // 在复制时完成归位，避免把输入顺序带入哈希键。
      addrs.push(addr);
    }
    // 即使输入全部无效也返回可判空的集合。
    return addrs;
  }

  // 插入单个端点并保持集合有序且无重复。
  void push(Address addr) {
    // 忽略协议位后 IP 与端口同时为零才被过滤。
    if (addr.ipAndPort() == 0) {
      // 空地址不参与后续连接候选和端点散列。
      return;
    }
    // 在已有序列中找首个编码不小于新地址的位置。
    auto it = std::lower_bound(addrs_.begin(), addrs_.end(), addr, [](Address lhs, Address rhs) {
      // 按包含协议的完整整数排序，与单地址判等使用相同字段。
      return uint64_t(lhs) < uint64_t(rhs);
    });
    // 落在尾后或当前位置不是同一地址时才需要扩充集合。
    if (it == addrs_.end() || *it != addr) {
      // 在定位处插入以保持顺序，已有迭代器可能失效。
      addrs_.insert(it, addr);
    }
  }

  // 供连接方判断过滤后是否还有候选地址。
  bool empty() const { return addrs_.empty(); }
  // 返回去重后的候选数，连接管理器据此识别多地址端点。
  size_t size() const { return addrs_.size(); }
  // Return the first address in canonical order, or an invalid address if empty.
  // 连接管理器可从规范顺序的首项读取协议，空集合返回全零值。
  Address front() const { return addrs_.empty() ? Address{} : addrs_.front(); }
  // 按规范顺序取副本，调用方负责保证下标小于集合大小。
  Address operator[](size_t idx) const { return addrs_[idx]; }
  // 提供只读遍历起点，避免就地改写破坏排序。
  auto begin() const { return addrs_.begin(); }
  // 提供尾后位置，空集合的起点与终点相同。
  auto end() const { return addrs_.end(); }
  // 按完整地址匹配，协议不同的同一网卡地址不会命中。
  bool contains(Address addr) const { return std::find(addrs_.begin(), addrs_.end(), addr) != addrs_.end(); }
  // 规范顺序使逐项比较能识别以不同顺序构造的同一端点集合。
  bool operator==(const AddressList &other) const { return addrs_ == other.addrs_; }

  // 为 RDMA 路径和槽位键生成统一的 TCP 地址集合。
  AddressList tcp() const {
    // 另建集合，保留调用方原有的传输类型。
    AddressList addrs;
    // 遍历所有网卡地址，逐个转换协议。
    for (auto addr : addrs_) {
      // 重新插入以合并转换后相同的 IP 和端口。
      addrs.push(addr.tcp());
    }
    // 交回重新排序去重后的 TCP 端点。
    return addrs;
  }

  // 为日志生成单地址或列表形式的端点描述。
  std::string str() const {
    // 只有一个地址时沿用单地址的显示格式。
    if (addrs_.size() == 1) {
      // 直接返回完整地址，不加列表括号。
      return addrs_.front().str();
    }
    // 空集合和多个地址都用方括号包围。
    std::string out = "[";
    // 按规范顺序输出，使同一集合的日志不受构造顺序影响。
    for (size_t i = 0; i < addrs_.size(); ++i) {
      // 仅在相邻地址之间补分隔符。
      if (i != 0) {
        out += ", ";
      }
      // 每个成员都保留协议和端口以区分不同传输路径。
      out += addrs_[i].str();
    }
    // 补齐右括号，空集合得到一对空括号。
    out += "]";
    return out;
  }
  // 通用字符串入口沿用集合的日志格式。
  std::string toString() const { return str(); }

 private:
  // 内联容纳四个地址，更多网卡仍可扩容，外部只能经插入接口修改。
  folly::small_vector<Address, 4> addrs_;
};

}  // namespace hf3fs::net

// 为单地址哈希键提供与完整编码判等一致的散列。
template <>
struct std::hash<hf3fs::net::Address> {
  // 混合全部八字节，协议字段也参与计算。
  size_t operator()(const hf3fs::net::Address &addr) const { return folly::hash::twang_mix64(addr); }
};

// 为按服务端维护的连接和 RDMA 查询缓存提供集合散列。
template <>
struct std::hash<hf3fs::net::AddressList> {
  // 沿规范顺序合并地址，插入次序不同的等价集合得到相同散列。
  size_t operator()(const hf3fs::net::AddressList &addrs) const {
    // 以零为起点，空集合直接保留此值。
    size_t hash = 0;
    // 逐个取出去重后的端点，遍历次序与判等一致。
    for (auto addr : addrs) {
      // 把前缀散列和当前地址的完整编码一起混合。
      hash = folly::hash::hash_combine(hash, uint64_t(addr));
    }
    // 返回整个地址集合的散列值。
    return hash;
  }
};

FMT_BEGIN_NAMESPACE

// 让 fmt 接受单地址并沿用字符串格式选项。
template <>
struct formatter<hf3fs::net::Address> : formatter<std::string_view> {
  // 将带协议和端口的文本写入当前日志上下文。
  template <typename FormatContext>
  auto format(const hf3fs::net::Address &address, FormatContext &ctx) const {
    // 格式化期间使用临时字符串，写完即返回输出位置。
    return formatter<std::string_view>::format(address.str(), ctx);
  }
};

// 让连接池日志直接格式化规范地址集合。
template <>
struct formatter<hf3fs::net::AddressList> : formatter<std::string_view> {
  // 复用集合自身的单项和多项显示规则。
  template <typename FormatContext>
  auto format(const hf3fs::net::AddressList &addrs, FormatContext &ctx) const {
    // 将整个集合当作一段文本应用字符串格式设置。
    return formatter<std::string_view>::format(addrs.str(), ctx);
  }
};

FMT_END_NAMESPACE
