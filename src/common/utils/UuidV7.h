#pragma once

#include <atomic>
#include <cstdint>

#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"

namespace hf3fs {

// RFC 9562 UUIDv7 helpers operating on plain `hf3fs::Uuid` values so consumers remain unaware of how an ID was minted.
// 在通用 Uuid 上提供第七版的无状态生成、布局校验和时间提取。
struct UuidV7 {
  // 仅开放静态接口，需要记住前次读数时使用下方的生成器。
  UuidV7() = delete;

  // Maximum timestamp representable in RFC 9562 UUIDv7 (48-bit Unix ms + 999 us = 10889-08-02T05:31:50.655999Z).
  // 时间前缀占四十八位，最大值是所有毫秒位均为一。
  static constexpr uint64_t kMaxUnixMs = (uint64_t{1} << 48) - 1;
  // 最大毫秒仍容纳最后九百九十九微秒的偏移，输入上界按微秒表示。
  static constexpr UtcTime kMaxTimestamp = UtcTime::fromMicroseconds(static_cast<int64_t>(kMaxUnixMs * 1000 + 999));

  // Generates an RFC 9562 UUIDv7 as a standard `Uuid`:
  //   [48-bit big-endian Unix ms][4-bit ver = 7][12-bit sub-ms fraction][2-bit RFC variant = 0b10][62-bit CSPRNG]
  // Sub-millisecond microseconds (0..999) are mapped into the 12-bit `rand_a` field per RFC 9562 §6.2 Method 3
  // (~0.244 us resolution) so IDs minted in the same millisecond sort in microsecond order.
  // Timestamps outside [0, kMaxTimestamp] are clamped.
  // 给定时间只决定时间字段，相同读数之间的顺序取决于随机尾部。
  static Uuid generate(UtcTime time);
  // 使用当前实时时钟生成一次，不记录历史读数或修正时钟回拨。
  static Uuid generate() { return generate(UtcTime::now()); }

  // True iff `uuid` carries RFC 9562 version 7 (`data[6] >> 4 == 7`) and the RFC variant (`(data[8] & 0xC0) == 0x80`).
  // 此处只检查版本和变体，TableEventLog::list 还会跳过键和值中 eventId 不一致的记录。
  static constexpr bool isValid(const Uuid &uuid) noexcept {
    // 第七字节高四位须为版本号 7，第九字节高两位须为变体值 0b10。
    return (uuid.data[6] >> 4) == 7 && (uuid.data[8] & 0xC0) == 0x80;
  }

  // Extracts the standard RFC 9562 48-bit Unix millisecond timestamp (aligned with `boost::uuids::uuid::timestamp_v7`).
  // Fails with `StatusCode::kInvalidArg` when `!isValid(uuid)`.
  // 校验通过后只取标准毫秒前缀，不解释其余十二位的生成方式。
  static Result<uint64_t> unixMs(const Uuid &uuid);

  // Same 48-bit RFC 9562 millisecond timestamp wrapped as a `UtcTime`.
  // Fails with `StatusCode::kInvalidArg` when `!isValid(uuid)`.
  // 返回所在毫秒的起点，无法据此恢复原始微秒读数。
  static Result<UtcTime> timestamp(const Uuid &uuid);
};

// Per-instance monotonic RFC 9562 UUIDv7 generator (no global state).
// While below the 48-bit millisecond ceiling (`UuidV7::kMaxUnixMs`, year 10889), each call atomically claims a
// strictly increasing 60-bit tick (`(ms << 12) | sub_ms_12bit`), so sequential calls (including rapid sub-us bursts
// and backward clock jumps) strictly satisfy `u1 < u2` and concurrent calls never share a tick. Once saturated at the
// ceiling, calls clamp to the maximum tick and rely solely on the 62-bit random tail without monotonicity.
// 每个 TableEventLog 独立维护发号顺序，跨实例的键序不能用来推断写入完成顺序。
class UuidV7Generator {
 public:
  // 函数调用形式自动取当前时间，仍走同一原子分配路径。
  Uuid operator()() { return next(UtcTime::now()); }
  // append 用同一次采样填写 timestampUs 和生成键，时钟回拨时键中的毫秒数可能领先于记录时间。
  Uuid next(UtcTime now);

 private:
  // 使用有效六十位刻度之外的值表示尚未分配，使零刻度也可首次领用。
  static constexpr uint64_t kNoTick = UINT64_MAX;
  // 原子记录本实例最近认领的刻度，不承担事件写入完成通知。
  std::atomic<uint64_t> lastTick_{kNoTick};
};

}  // namespace hf3fs
