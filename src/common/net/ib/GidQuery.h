#pragma once

#include <cstdint>
#include <infiniband/verbs.h>
#include <optional>
#include <string_view>

#include "common/utils/Result.h"

namespace hf3fs::net {

// 端口扫描仅保留类型值为二的地址，供后续按网络区域选择 RoCE v2 源地址。
inline constexpr uint32_t kGidTypeRoCEv2 = 2;

// Resolve the public kernel driver ID when opening a device context.
// 缺少 ibv_query_gid_ex 时按设备名查询驱动编号供 IBDevice 缓存，查不到仍可走 sysfs。
std::optional<uint32_t> queryGidDriverId(std::string_view deviceName) noexcept;

// 查询函数接收设备命令描述符、命令号和请求地址，失败时通过 errno 区分空槽与其他错误。
using GidIoctl = int (*)(int, unsigned long, void *);
// Compatibility helper for verbs versions without ibv_query_gid_ex.
// Query only the type: ioctl first, sysfs if unavailable. ENODATA returns type 0
// so a slot removed during the scan is not selected as RoCE v2.
// 按上下文、端口和槽号补查类型，驱动编号可缺省，未传回调时使用系统 ioctl，查询错误由端口扫描方传播。
Result<uint32_t> queryGidType(ibv_context *context,
                              uint8_t port,
                              int index,
                              std::optional<uint32_t> driverId,
                              GidIoctl ioctlFn = nullptr);

}  // namespace hf3fs::net
