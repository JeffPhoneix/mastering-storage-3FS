#pragma once

#include <cstdint>
#include <infiniband/verbs.h>
#include <optional>
#include <string_view>

#include "common/utils/Result.h"

namespace hf3fs::net {

// queryAllRoCEv2GIDs 用同一类型码筛选扩展查询和兼容查询的结果，入选地址连同原槽号一起保留。
inline constexpr uint32_t kGidTypeRoCEv2 = 2;

// Resolve the public kernel driver ID when opening a device context.
// 缺少 ibv_query_gid_ex 时，IBDevice::open 缓存查询结果，未查到编号的设备随后逐槽走 sysfs。
std::optional<uint32_t> queryGidDriverId(std::string_view deviceName) noexcept;

// 查询函数接收设备命令描述符、命令号和请求地址，失败时通过 errno 区分空槽与其他错误。
using GidIoctl = int (*)(int, unsigned long, void *);
// Compatibility helper for verbs versions without ibv_query_gid_ex.
// Query only the type: ioctl first, sysfs if unavailable. ENODATA returns type 0
// so a slot removed during the scan is not selected as RoCE v2.
// 旧版接口读出非零且非链路本地的 GID 后，按原端口和槽号补查类型，返回错误会中止整次端口扫描。
Result<uint32_t> queryGidType(ibv_context *context,
                              uint8_t port,
                              int index,
                              std::optional<uint32_t> driverId,
                              GidIoctl ioctlFn = nullptr);

}  // namespace hf3fs::net
