#include "Crc32c.h"

#include <folly/hash/Checksum.h>

// 引入 CXX 生成的切片接口，供下方两个按字节计算的入口调用。
#include "crc32c_ffi/src/cxx.rs.h"

namespace hf3fs::crc32c {

// 为持有连续内存的调用方计算标准 CRC32C。
uint32_t checksum(const void *data, size_t size) noexcept {
  // 空范围不需要构造 Rust 切片，data 此时可以为空指针。
  if (size == 0) {
    // 空串的校验值也可用作分段计算的起点。
    return 0;
  }
  // 按字节借用原缓冲区，Rust 同步算完即返回，不保留指针。
  return detail::checksum(rust::Slice<const uint8_t>(static_cast<const uint8_t *>(data), size));
}

// 将后缀接到 initial 所代表的前缀上，调用方无需保留前缀内容。
uint32_t extend(uint32_t initial, const void *data, size_t size) noexcept {
  // 后缀为空时跳过跨语言调用。
  if (size == 0) {
    // 原样返回已有结果，不能把非空前缀的校验值清零。
    return initial;
  }
  // size 仅描述新增字节，撤销初值的末次异或由 Rust 端负责。
  return detail::extend(initial, rust::Slice<const uint8_t>(static_cast<const uint8_t *>(data), size));
}

// BlobKV 按逻辑分片顺序合并已算好的校验值，避免再扫描拼好的数据。
uint32_t combine(uint32_t crc1, uint32_t crc2, size_t len2) noexcept {
  // crc-fast 1.10 rebuilds GF(2) matrices per call. Folly uses precomputed powers
  // and hardware acceleration, which matters when combining many fragments.
  // 后缀长度为零就忽略 crc2，否则由 Folly 按 len2 推进前缀并合入后缀。
  return len2 == 0 ? crc1 : folly::crc32c_combine(crc1, crc2, len2);
}

}  // namespace hf3fs::crc32c
