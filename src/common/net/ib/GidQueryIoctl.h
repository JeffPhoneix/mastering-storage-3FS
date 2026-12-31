#pragma once

#include <cstddef>
#include <cstdint>
#include <sys/ioctl.h>

namespace hf3fs::net::detail {

// Only gidType is consumed. The remaining fields preserve the kernel ABI.
// queryGidType 只取回填的类型，未将这里的 GID 与先前 ibv_query_gid 读出的地址做一致性校验。
struct alignas(8) GidEntry {
  // 为完整的十六字节 GID 留位，保持后续字段的偏移。
  uint8_t unusedGid[16]{};
  // 内核返回的槽号占四字节，调用方沿用扫描时的下标。
  uint32_t unusedIndex = 0;
  // 保留回填端口号的位置，避免把它读作类型。
  uint32_t unusedPort = 0;
  // 查询成功后只把此类型值返回给 RoCE v2 筛选逻辑。
  uint32_t gidType = 0;
  // 尾部网络接口索引计入输出缓冲区长度，本次选址不读取它。
  uint32_t unusedNetdevIndex = 0;
};

// 校验回填区的总字节数和对齐，属性长度直接取此结构大小。
static_assert(sizeof(GidEntry) == 32 && alignof(GidEntry) == 8);
// 固定类型字段的读取位置，防止布局变化导致误判地址类型。
static_assert(offsetof(GidEntry, gidType) == 24);

// Stable Linux RDMA UAPI subset. Do not include rdma_user_ioctl_cmds.h here:
// older distro kernel headers conflict with rdma-core's rdma_driver_id enum.
// 用固定大小的属性描述端口、槽号、查询标志和输出地址。
struct GidIoctlAttr {
  // 属性编号指定本项在查询方法中的含义。
  uint16_t attrId;
  // 记录实际数据的字节数，输出属性填写整个回填结构的大小。
  uint16_t len;
  // 必选位要求内核识别该属性才能执行请求。
  uint16_t flags;
  // 请求整体清零使未使用的属性头字段保持为零。
  uint16_t reserved;
  // 八字节对齐的数据区直接放短整数，较大的回填区通过用户地址传递。
  alignas(8) uint64_t data;
};

// 将设备查询头和四项属性放在连续内存中，供一次同步 ioctl 读取。
struct GidIoctlRequest {
  // 依次指定请求总字节数、设备对象号、查询方法号和紧随的属性个数。
  uint16_t length, objectId, methodId, numAttrs;
  // 头部保留八字节零值，确保驱动编号落在内核约定的位置。
  alignas(8) uint64_t reserved1;
  // 填入第二轮 Netlink 返回的 uverbs 驱动编号，首轮设备索引不能替代它。
  uint32_t driverId, reserved2;
  // 前三项传入查询条件，最后一项指向调用栈上的 GidEntry。
  GidIoctlAttr attrs[4];
};

// 属性数组按十六字节步长排列，内核据此定位下一项。
static_assert(sizeof(GidIoctlAttr) == 16);
// 属性前八字节为头部，后八字节承载数值或指针。
static_assert(offsetof(GidIoctlAttr, data) == 8);
// 约束首个属性紧跟在二十四字节请求头之后。
static_assert(offsetof(GidIoctlRequest, attrs) == 24);
// 连同四个属性共八十八字节，该值写入请求的 length 字段。
static_assert(sizeof(GidIoctlRequest) == 88);
// RDMA_VERBS_IOCTL encodes the 24-byte header, not the complete request.
// 双向命令号仅编码头部大小，完整请求长度另由头部声明。
inline constexpr unsigned long kGidIoctlCommand = _IOC(_IOC_READ | _IOC_WRITE, 0x1b, 1, 24);
// 四项属性都设置此位，防止内核静默忽略无法识别的查询条件。
inline constexpr uint16_t kMandatory = 1;

}  // namespace hf3fs::net::detail
