#pragma once

#include <cstddef>
#include <cstdint>

namespace hf3fs::crc32c {

// These functions use standard, finalized CRC32C values (the empty checksum is 0).
// To preserve folly's unfinalized CRC state, use ~extend(~rawSeed, data, size).
// A null data pointer is allowed when size is zero.
// 计算从 data 开始的 size 个字节，空输入允许传空指针并返回零。
uint32_t checksum(const void *data, size_t size) noexcept;

// 在已完成末次异或的 initial 上续算 size 字节，持有原始状态的调用方需在出入时各取反一次。
uint32_t extend(uint32_t initial, const void *data, size_t size) noexcept;

// Combine CRC(A) and CRC(B), where len2 is the byte length of B.
// A zero-length suffix leaves crc1 unchanged, regardless of crc2.
// 按前缀 crc1、后缀 crc2 的顺序合并，len2 只计后缀字节数，无需再传原文。
uint32_t combine(uint32_t crc1, uint32_t crc2, size_t len2) noexcept;

}  // namespace hf3fs::crc32c
