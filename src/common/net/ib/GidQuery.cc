#include "GidQuery.h"

#include <array>
#include <cerrno>
#include <cstring>
#include <fmt/format.h>
#include <folly/FileUtil.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <linux/netlink.h>
#include <memory>
#include <new>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#include "GidQueryIoctl.h"
#include "GidQueryNetlink.h"

namespace hf3fs::net {
namespace {

// 缺少驱动编号或 ioctl 查询失败时，从同一设备、端口和槽位的 sysfs 属性补查类型。
Result<uint32_t> querySysfsType(const ibv_device &device, uint8_t port, int index) {
  // 以 verbs 设备的 sysfs 路径定位端口属性目录，读失败时还需单独检查此目录。
  auto attributes = fmt::format("{}/ports/{}/gid_attrs", device.ibdev_path, port);
  // 类型文件按 GID 表下标命名，与先前读取地址时的 index 对应。
  auto path = fmt::format("{}/types/{}", attributes, index);
  // 在本次查询内持有文件文本，供去除空白后的字符串视图引用。
  std::string contents;
  // 只有完整读取成功才按内核提供的类型名称分类。
  if (folly::readFile(path.c_str(), contents)) {
    // 去掉文件末尾换行等空白，避免合法名称比较失败。
    auto type = folly::trimWhitespace(contents);
    // 识别能进入以太网端口候选表的版本。
    if (type == "RoCE v2") {
      // 返回与扩展 verbs 查询一致的 RoCE v2 类型码。
      return kGidTypeRoCEv2;
    }
    // 内核用同一文本表示原生 IB 或第一版 RoCE。
    if (type == "IB/RoCE v1") {
      // 此处按第一版返回，扫描方会跳过这个槽位。
      return uint32_t{1};
    }
    // 未知名称不能据此判断版本，带上原始名称和路径向上报告开端口失败。
    return makeError(RPCCode::kIBOpenPortFailed, fmt::format("unknown GID type '{}' at {}", type, path));
  }

  // 在检查父目录前保留读文件的错误码，避免被 stat 覆盖。
  auto error = errno;
  // Old kernels without gid_attrs only support RoCE v1. A missing individual
  // entry or an unreadable directory must not be mistaken for that case.
  // 单独准备目录元数据缓冲区，只使用 stat 的成功与失败信息。
  struct stat attr {};
  // 只有整个属性目录查询返回 ENOENT 才按旧内核兼容路径处理。
  if (stat(attributes.c_str(), &attr) != 0 && errno == ENOENT) {
    // 缺少类型属性目录时按第一版处理，不选作 RoCE v2 地址。
    return uint32_t{1};
  }
  // 目录存在但单项不可读，或目录检查遇到其他错误时，报告最初的读取失败。
  return makeError(RPCCode::kIBOpenPortFailed, fmt::format("cannot read GID type at {}, errno {}", path, error));
}

// Fixed IDs from the public Linux RDMA netlink UAPI. Keeping them local
// allows compilation with headers predating the GID ioctl and GET_CHARDEV.
// 将 RDMA 设备管理客户端编号移到消息类型高位，低位留给具体命令。
constexpr uint16_t kNldev = 5 << 10;
// 首轮用设备枚举命令查找名称对应的索引。
constexpr uint16_t kGetDevice = 1;
// 次轮按设备索引和字符设备类型查询驱动信息。
constexpr uint16_t kGetChardev = 15;
// 设备索引既是枚举结果属性，也是下一轮的输入属性。
constexpr uint16_t kDeviceIndex = 1;
// 枚举回复中的设备名用于和 verbs 设备名逐字节比较。
constexpr uint16_t kDeviceName = 2;
// 字符设备类型属性将第二轮查询限定为 uverbs。
constexpr uint16_t kChardevType = 69;
// 取出此属性的数值作为后续设备 ioctl 的驱动编号。
constexpr uint16_t kDriverId = 73;

// 将系统的可变参数 ioctl 包装成与查询回调一致的固定签名。
int systemIoctl(int fd, unsigned long request, void *arg) { return ioctl(fd, request, arg); }

}  // namespace

namespace detail {

// 依据 chardev 决定发送设备枚举头还是携带索引的字符设备查询。
GidNetlinkRequest makeGidNetlinkRequest(bool chardev, uint32_t index) noexcept {
  // 整体清零，让属性对齐填充和未设置的头字段保持为零。
  GidNetlinkRequest request{};
  // 枚举只发送消息头，第二轮才把末尾的两项属性计入长度。
  request.header.nlmsg_len = chardev ? sizeof(request) : NLMSG_HDRLEN;
  // 把设备管理客户端与本轮命令合成接收端也会校验的消息类型。
  request.header.nlmsg_type = kNldev | (chardev ? kGetChardev : kGetDevice);
  // 两轮都标记请求，仅枚举需要内核分批返回设备列表。
  request.header.nlmsg_flags = NLM_F_REQUEST | (chardev ? 0 : NLM_F_DUMP);
  // 每轮使用独立套接字，接收端只接受序号为一的回复。
  request.header.nlmsg_seq = 1;
  // 索引属性的声明长度包括属性头和四字节编号。
  request.indexAttr = {NLA_HDRLEN + sizeof(uint32_t), kDeviceIndex};
  // 首轮的占位编号不会发送，次轮使用已匹配设备的索引。
  request.index = index;
  // 类型属性把字符串结束符算入有效长度，排除末尾对齐字节。
  request.typeAttr = {NLA_HDRLEN + sizeof("uverbs"), kChardevType};
  // 连同结束符复制 uverbs，让内核按字符设备类别筛选。
  memcpy(request.type, "uverbs", sizeof("uverbs"));
  // 调用方按头部声明的有效长度发送这个值对象。
  return request;
}

// 逐包查找本轮目标属性，只有同一条消息中的匹配条件和数值都满足才返回。
std::optional<uint32_t> receiveGidNetlinkReply(int fd,
                                               bool chardev,
                                               std::string_view deviceName,
                                               GidRecvmsg recvFn) noexcept {
  // 使接收区起点满足消息头的对齐要求，便于按 Netlink 宏遍历。
  struct alignas(nlmsghdr) ReceiveBuffer {
    // 每次最多接收六十四 KiB，超出后由截断标志判为失败。
    std::array<char, 65536> data;
  };
  // 在堆上分配可跨多次接收复用的缓冲区，函数退出时自动释放。
  std::unique_ptr<ReceiveBuffer> buffer(new (std::nothrow) ReceiveBuffer);
  // 分配失败时没有可供内核写入的接收区。
  if (!buffer) {
    // 返回空值让设备打开流程继续使用 sysfs。
    return {};
  }
  // 用是否含值表示匹配状态，编号零也可作为有效结果。
  std::optional<uint32_t> result;
  // 多段枚举尚未命中时继续接收，直至找到目标或发现终止及异常消息。
  while (!result) {
    // 每轮都允许本次数据报使用整个缓冲区。
    iovec iov{buffer->data.data(), buffer->data.size()};
    // 单独接收发送端地址，后续检查是否来自内核。
    sockaddr_nl sender{};
    // 重建消息描述符，避免沿用上一包的标志和地址长度。
    msghdr msg{};
    // 让接收调用把来源地址写入本轮的 sender。
    msg.msg_name = &sender;
    // 告知内核可写入的地址结构大小。
    msg.msg_namelen = sizeof(sender);
    // 将消息正文指向本轮准备好的连续接收区。
    msg.msg_iov = &iov;
    // 一段缓冲区即可承接包含多条消息的数据报。
    msg.msg_iovlen = 1;
    // 使用调用方提供的接收函数读一包，实际字节数限定后续遍历范围。
    auto length = recvFn(fd, &msg, 0);
    // 接收失败或超时、空包、数据截断及来源端口号非零均不能提供可靠结果。
    if (length <= 0 || (msg.msg_flags & MSG_TRUNC) || sender.nl_pid != 0) {
      // 放弃本轮查询，不解析残缺数据或非内核回复。
      return {};
    }
    // 记录本包是否至少包含一条长度合法的消息。
    bool valid = false;
    // 按对齐后的消息长度前进并扣减剩余字节，每次先确认完整消息在包内。
    for (auto h = reinterpret_cast<nlmsghdr *>(buffer->data.data()); NLMSG_OK(h, length); h = NLMSG_NEXT(h, length)) {
      // 通过基本长度检查后再核对请求对应关系。
      valid = true;
      // This also rejects NLMSG_ERROR and a dump ending without a match.
      // 拒绝被中断的枚举及序号不符的消息。
      if ((h->nlmsg_flags & NLM_F_DUMP_INTR) || h->nlmsg_seq != 1 ||
          // 只接受本轮命令的回复，错误消息和未命中时的结束消息也在此退出。
          h->nlmsg_type != (kNldev | (chardev ? kGetChardev : kGetDevice))) {
        // 放弃解析，避免把控制消息的载荷当作设备属性。
        return {};
      }
      // 跳过消息头，从当前消息的第一项属性开始读取。
      auto data = static_cast<const char *>(NLMSG_DATA(h));
      // 将可读范围限制在当前消息内，不能跨到下一条消息取值。
      size_t remaining = h->nlmsg_len - NLMSG_HDRLEN;
      // 每条消息重新收集数值，避免把上一设备的索引配给当前设备名。
      std::optional<uint32_t> value;
      // 字符设备已在请求中指定索引，只有枚举阶段还需核对设备名。
      bool matches = chardev;
      // 剩余空间够读一个属性头才进入下一轮，循环结束后再检查尾部残片。
      while (remaining >= NLA_HDRLEN) {
        // 使用局部属性头副本读取长度和类型。
        nlattr attr;
        // 按字节复制头部，避免直接将载荷地址解引用为属性对象。
        memcpy(&attr, data, sizeof(attr));
        // 下一属性从对齐边界开始，步长需包含本项尾部填充。
        size_t step = NLA_ALIGN(attr.nla_len);
        // 属性必须容纳自身头部，且计入填充后也不能越过消息末尾。
        if (attr.nla_len < NLA_HDRLEN || step > remaining) {
          // 长度非法时无法可靠定位下一属性，终止整次解析。
          return {};
        }
        // 跳过属性头得到值的起点。
        auto payload = data + NLA_HDRLEN;
        // 比较数值宽度或字符串时只计算有效载荷，排除对齐填充。
        size_t size = attr.nla_len - NLA_HDRLEN;
        // 屏蔽嵌套等标志位后按属性编号分派。
        auto type = attr.nla_type & NLA_TYPE_MASK;
        // 首轮取设备索引，次轮取驱动编号，只接受恰好四字节的整数。
        if (type == (chardev ? kDriverId : kDeviceIndex) && size == sizeof(uint32_t)) {
          // 使用本地整数接收原始载荷，避免依赖载荷地址的整数对齐。
          uint32_t number;
          // 已确认载荷宽度，按本机整数布局复制编号。
          memcpy(&number, payload, sizeof(number));
          // 暂存编号，允许设备名属性排在编号之后。
          value = number;
        }
        // 枚举阶段先确认名称载荷非空且以零结尾，才读取字符串。
        if (!chardev && type == kDeviceName && size && payload[size - 1] == '\0') {
          // 去掉结束符后比较完整名称，避免只按前缀匹配同系列设备。
          matches = std::string_view(payload, size - 1) == deviceName;
        }
        // 无关属性也按相同步长跳过，继续寻找本条消息所需字段。
        data += step;
        // 同步扣减已消费的属性和填充字节。
        remaining -= step;
      }
      // 有尾部字节却不足以容纳属性头，说明属性序列不完整。
      if (remaining) {
        // 即使前面已找到编号，也不采纳这条残缺消息。
        return {};
      }
      // 必须在当前消息内同时满足目标匹配和编号存在两个条件。
      if (matches && value) {
        // 只保存数值，返回结果不依赖接收缓冲区的生命周期。
        result = value;
        // 命中后停止扫描本包，外层也不再等待枚举结束消息。
        break;
      }
      // 单段回复未给出所需值时，不会再有后续分段可供查找。
      if (!(h->nlmsg_flags & NLM_F_MULTI)) {
        // 以未找到结束，避免无意义地等待接收超时。
        return {};
      }
    }
    // 还未命中时，只有包内存在完整消息且恰好消耗全部字节才允许继续收包。
    if (!result && (!valid || length != 0)) {
      // 空消息序列或多余残片都不能作为有效分段继续拼接。
      return {};
    }
  }
  // 返回本阶段找出的设备索引或驱动编号。
  return result;
}

}  // namespace detail

// 旧版 verbs 路径在打开设备时按名称解析驱动编号，失败允许后续逐槽改查 sysfs。
std::optional<uint32_t> queryGidDriverId(std::string_view deviceName) noexcept {
  // Resolve the device index, then its uverbs driver ID using a fresh socket.
  // 首轮结果作为次轮输入，只有次轮成功才把值交给设备缓存。
  std::optional<uint32_t> result;
  // 先枚举设备再查字符设备，前一轮未找到索引就不能进行后一轮。
  for (bool chardev : {false, true}) {
    // 每轮新建独立的 RDMA Netlink 套接字，避免上一轮未读完的枚举回复混入。
    auto fd = socket(AF_NETLINK, SOCK_RAW | SOCK_CLOEXEC, NETLINK_RDMA);
    // 内核不支持该协议或无法创建套接字时跳过驱动查询。
    if (fd < 0) {
      // 无可用描述符时直接返回空值。
      return {};
    }
    // 本轮结束或中途返回都会关闭描述符，下一轮不会继承残留数据报。
    SCOPE_EXIT { close(fd); };
    // 将单次阻塞接收的超时设为一秒。
    timeval timeout{1, 0};
    // 在发送前设置接收超时，避免缺失回复时无限等待。
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout))) {
      // 无法设置等待上限就退出，作用域守卫负责关闭套接字。
      return {};
    }
    // 首轮以零占位且不发送索引，次轮带上刚查到的设备编号。
    auto request = detail::makeGidNetlinkRequest(chardev, result.value_or(0));
    // 目标地址清零保留内核端口号零和空组播掩码。
    sockaddr_nl kernel{};
    // 指定目标地址属于 Netlink 协议族。
    kernel.nl_family = AF_NETLINK;
    // 只发送本轮消息头声明的字节，并核对实际发送长度。
    if (sendto(fd, &request, request.header.nlmsg_len, 0, reinterpret_cast<sockaddr *>(&kernel), sizeof(kernel)) !=
        request.header.nlmsg_len) {
      // 发送失败或长度不符时不再等候回复。
      return {};
    }
    // 在同一描述符上接收本轮结果，用驱动编号替换首轮设备索引。
    result = detail::receiveGidNetlinkReply(fd, chardev, deviceName);
    // 按是否有值判断成功，不能把编号零误判为缺失。
    if (!result) {
      // 任一阶段失败都不向上返回中间索引。
      return {};
    }
  }
  // 两阶段均完成后，结果才可填入设备查询头的 driverId。
  return result;
}

// 为旧版 verbs 已读出的 GID 补查槽位类型，不修改调用方持有的地址。
Result<uint32_t> queryGidType(ibv_context *context,
                              uint8_t port,
                              int index,
                              std::optional<uint32_t> driverId,
                              GidIoctl ioctlFn) {
  // 只有拿到驱动编号才能构造 ioctl 请求，缺失时直接转至 sysfs。
  if (driverId) {
    // 在栈上保留内核回填区，直到同步调用结束并取出类型。
    detail::GidEntry entry{};
    // 将请求及全部属性清零，保留字段和未另行赋值的查询标志维持零值。
    detail::GidIoctlRequest request{};
    // 报告包含四项属性的完整请求长度，命令号中只编码头部长度。
    request.length = sizeof(request);
    // 将方法作用于已打开的设备对象。
    request.objectId = 0;  // UVERBS_OBJECT_DEVICE
    // 选择单个 GID 槽位查询方法，避免为一个类型读取整表。
    request.methodId = 6;  // UVERBS_METHOD_QUERY_GID_ENTRY
    // 声明三个输入属性和一个输出属性。
    request.numAttrs = 4;
    // 使用与当前设备对应的 uverbs 驱动编号。
    request.driverId = *driverId;
    // 逐一初始化端口、槽号、标志和回填区的属性头。
    for (uint16_t i = 0; i < 4; ++i) {
      // 此方法的四个属性编号恰好与数组下标相同。
      request.attrs[i].attrId = i;
      // 四项均要求内核识别，缺少支持时由下方兼容路径接手。
      request.attrs[i].flags = detail::kMandatory;
    }
    // 端口号按接口规定的八字节宽度内联传递。
    request.attrs[0].len = sizeof(uint64_t);
    // 使用当前物理端口号，不能用设备索引代替。
    request.attrs[0].data = port;
    // GID 表下标也按八字节输入编码。
    request.attrs[1].len = sizeof(uint64_t);
    // 使用此前读取 GID 地址的同一个槽位编号。
    request.attrs[1].data = index;
    // 标志属性只声明四字节，沿用请求初始化时的零值。
    request.attrs[2].len = sizeof(uint32_t);  // flags = 0
    // 输出属性声明完整回填区大小，不能只给类型字段留空间。
    request.attrs[3].len = sizeof(entry);
    // 将回填区地址编码到数据字段，调用期间该局部对象仍然有效。
    request.attrs[3].data = reinterpret_cast<uintptr_t>(&entry);
    // 优先采用传入的查询回调，默认通过系统 ioctl 访问设备。
    auto call = ioctlFn ? ioctlFn : systemIoctl;
    // 清除之前系统调用留下的错误码，避免把旧的 ENODATA 当成本次结果。
    errno = 0;
    // 在当前上下文的命令描述符上同步查询，返回零才可消费回填内容。
    if (call(context->cmd_fd, detail::kGidIoctlCommand, &request) == 0) {
      // 只取槽位类型，交由端口扫描方判断是否保留该地址。
      return entry.gidType;
    }
    // 调用失败却未设置错误码时按通用 I/O 错误记录。
    auto error = errno ? errno : EIO;
    // 地址读取与类型查询分两步，期间槽位可能已被移除。
    if (error == ENODATA) {
      // 用类型零让扫描方跳过该槽，避免再从 sysfs 读取可能已变化的类型。
      return uint32_t{0};
    }
    // 告警记录本槽的失败原因，回退只影响这次查询，下一槽仍可用缓存的驱动编号尝试 ioctl。
    XLOGF(WARN,
          "GID type ioctl failed for {}:{} GID[{}], errno {}; trying sysfs",
          context->device->name,
          port,
          index,
          error);
  }
  // 未解析到驱动或 ioctl 遇到其他错误时改查相同槽位，最终将读取结果或错误交回调用方。
  return querySysfsType(*context->device, port, index);
}

}  // namespace hf3fs::net
