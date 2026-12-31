#pragma once

#include <cstdint>

namespace hf3fs {

// 系统探测与存储磁盘信息的 mediaType 字段共用这组单字节取值。
enum class DiskMediaType : uint8_t {
  // 无法判定介质时保留此值，限流规则若指定 HDD 或 SSD 就不会命中该盘。
  UNKNOWN = 0,
  // 整盘的 rotational 属性为 1 时标记为机械盘。
  HDD = 1,
  // 整盘的 rotational 属性为 0 时归入固态盘。
  SSD = 2,
};

}  // namespace hf3fs
