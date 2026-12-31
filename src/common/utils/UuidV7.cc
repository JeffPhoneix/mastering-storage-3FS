#include "common/utils/UuidV7.h"

#include <cstring>
#include <folly/Random.h>
#include <folly/lang/Bits.h>

namespace hf3fs {
namespace {

// 60-bit monotonic tick: (48-bit unix_ts_ms << 12) | 12-bit sub-ms fraction.
// Incrementing `0xFFF` in the low 12 bits naturally carries into `unix_ts_ms + 1`.
// 用低十二位细分一毫秒，便于将时间和毫秒内顺序一起原子更新。
constexpr uint64_t kSubMsBits = 12;
// 掩码只保留毫秒内刻度，也表示该字段进位前的最大值。
constexpr uint64_t kSubMsMask = (uint64_t{1} << kSubMsBits) - 1;
// 时间和细分字段全部置满后不能再递增，否则会超出编码范围。
constexpr uint64_t kMaxTick = (UuidV7::kMaxUnixMs << kSubMsBits) | kSubMsMask;
// 输入按微秒裁剪，保留最后一个合法毫秒内的全部微秒位置。
constexpr uint64_t kMaxClampedUs = UuidV7::kMaxUnixMs * 1000 + 999;
// 随机尾部清除高两位后只置最高位，构成要求的变体前缀。
constexpr uint64_t kRfcVariantBit = uint64_t{0x8000'0000'0000'0000};
// 低六十二位用于随机数，避免随机值覆盖变体位。
constexpr uint64_t kRandBMask = uint64_t{0x3FFF'FFFF'FFFF'FFFF};

// 将日历读数映射为可直接比较和递增的六十位刻度。
uint64_t toTick(UtcTime time) noexcept {
  // 先保留有符号微秒值，避免纪元前时间转成巨大的无符号数。
  const int64_t rawUs = time.toMicroseconds();
  // 非正读数归零，超过可编码范围的正读数停在最后一微秒。
  const uint64_t clampedUs =
      rawUs <= 0 ? 0 : (static_cast<uint64_t>(rawUs) < kMaxClampedUs ? static_cast<uint64_t>(rawUs) : kMaxClampedUs);
  // 整除得到准备放入标识最前面的 Unix 毫秒数。
  const uint64_t ms = clampedUs / 1000;
  // RFC 9562 §6.2 Method 3: map 0..999 us into 0..4091 (4 or 5 ticks per microsecond) so sub-ms IDs sort in order.
  // 将毫秒内的微秒余数按 4096 等分向下映射，空出的刻度可供连续发号。
  const uint64_t frac12 = ((clampedUs % 1000) << kSubMsBits) / 1000;
  // 高位保存整毫秒，低位保存细分值，跨毫秒进位无需拆开更新。
  return (ms << kSubMsBits) | frac12;
}

// 把已经选定的刻度编码进标准 UUID 布局，再填入独立随机尾部。
Uuid makeFromTick(uint64_t tick) {
  // 右移去掉细分字段，得到时间前缀。
  const uint64_t ms = tick >> kSubMsBits;
  // 单独取出低十二位，给中间插入的版本号留位置。
  const uint64_t frac12 = tick & kSubMsMask;
  // 前八字节依次容纳毫秒、版本七和细分刻度。
  const uint64_t high64 = (ms << 16) | (uint64_t{0x7} << 12) | frac12;
  // 每次重新取随机数，保留低六十二位后补上固定变体位。
  const uint64_t low64 = (folly::Random::secureRandom<uint64_t>() & kRandBMask) | kRfcVariantBit;

  // TableEventLog::list 按各链队首的键从大到小归并，大端前缀让毫秒数先于细分刻度参与比较。
  const uint64_t beHigh = folly::Endian::big(high64);
  // 后半部也转为大端，确保变体位位于第九字节开头。
  const uint64_t beLow = folly::Endian::big(low64);
  // 使用普通 Uuid 承载结果，事件记录无需另设标识类型。
  Uuid uuid;
  // 直接复制前八字节，避免对字节数组施加整数对齐要求。
  std::memcpy(uuid.data, &beHigh, sizeof(beHigh));
  // 从第九字节开始放入变体和随机尾部。
  std::memcpy(uuid.data + sizeof(beHigh), &beLow, sizeof(beLow));
  return uuid;
}

}  // namespace

// 无状态入口按传入时间直接编码，不与任何已分配刻度比较。
Uuid UuidV7::generate(UtcTime time) { return makeFromTick(toTick(time)); }

// 从外部 UUID 恢复标准时间前缀，先验证布局再解释字节。
Result<uint64_t> UuidV7::unixMs(const Uuid &uuid) {
  // 版本或变体不符时不能按第七版解读前六字节。
  if (!isValid(uuid)) {
    // 报告参数错误，避免把无关标识解释成有效日期。
    return makeError(StatusCode::kInvalidArg, "Not an RFC 9562 version 7 UUID");
  }
  // 用对齐的整数暂存包含时间前缀的前八字节。
  uint64_t beHigh = 0;
  // 按字节读取，不依赖 UUID 数据地址满足整数对齐要求。
  std::memcpy(&beHigh, uuid.data, sizeof(beHigh));
  // 还原主机序后丢弃版本和细分位，留下四十八位毫秒数。
  return folly::Endian::big(beHigh) >> 16;
}

// 将标准毫秒时间包装为项目时间点，保留校验失败的原始错误。
Result<UtcTime> UuidV7::timestamp(const Uuid &uuid) {
  // 复用前缀提取逻辑，避免两处采用不同的版本检查。
  auto ms = unixMs(uuid);
  // 输入无效就提前返回，不能以纪元零点替代错误。
  RETURN_ON_ERROR(ms);
  // 毫秒乘一千恢复微秒单位，毫秒内的偏移不参与还原。
  return UtcTime::fromMicroseconds(static_cast<int64_t>(*ms * 1000));
}

// 为并发调用原子认领刻度，顺序以更新成功为准，与调用返回先后可能不同。
Uuid UuidV7Generator::next(UtcTime now) {
  // 每次调用只转换一次外部读数，竞争重试时仍以此为起点。
  const uint64_t tick = toTick(now);
  // 这里只协调一个原子计数，不通过它发布事件内容，因此使用宽松内存序。
  uint64_t prev = lastTick_.load(std::memory_order_relaxed);
  // 直到条件更新成功才退出，竞争失败后依据新读到的刻度重新选择。
  while (true) {
    // 采样刻度领先于已认领的刻度时可直接使用。
    uint64_t chosen = tick;
    // 跳过首次调用的哨兵，之后相同读数或时钟回拨都需要补偿。
    if (prev != kNoTick && chosen <= prev) {
      // 低十二位全满时加一会进到下一毫秒，只有整个六十位刻度饱和后才复用刻度。
      chosen = prev < kMaxTick ? prev + 1 : kMaxTick;
    }
    // 仅当前值仍等于预期时写入，失败时 prev 接收观察值，弱比较也允许偶发失败。
    if (lastTick_.compare_exchange_weak(prev, chosen, std::memory_order_relaxed)) {
      // 认领后才生成随机尾部，若后续事件写入失败，append 只记告警，不退回刻度。
      return makeFromTick(chosen);
    }
  }
}

}  // namespace hf3fs
