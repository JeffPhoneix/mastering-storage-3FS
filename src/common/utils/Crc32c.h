#pragma once

#include <cstddef>
#include <cstdint>

namespace hf3fs::crc32c {

// These functions use standard, finalized CRC32C values (the empty checksum is 0).
// To preserve folly's unfinalized CRC state, use ~extend(~rawSeed, data, size).
// A null data pointer is allowed when size is zero.
// 计算从 data 开始的 size 个字节，空输入允许传空指针并返回零。
uint32_t checksum(const void *data, size_t size) noexcept;

// 从已完成末次异或的 initial 续算 size 字节，storage::ChecksumInfo 在调用前后各取反一次以保留原始状态。
// 网络帧的 Checksum::calcSerde 用 ~0u 起算，取反后只保留高 24 位，低字节另写协议标记和压缩位。
uint32_t extend(uint32_t initial, const void *data, size_t size) noexcept;

// Combine CRC(A) and CRC(B), where len2 is the byte length of B.
// A zero-length suffix leaves crc1 unchanged, regardless of crc2.
// 后缀非空时，crc2 是该段单独计算的校验值，len2 只计该段字节数，合并结果可作为下一轮的 crc1。
uint32_t combine(uint32_t crc1, uint32_t crc2, size_t len2) noexcept;

}  // namespace hf3fs::crc32c
