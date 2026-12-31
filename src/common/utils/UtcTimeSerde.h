#pragma once

#include "UtcTime.h"
#include "common/serde/Serde.h"

namespace hf3fs::serde {

// 为引入本特化的协议类型指定整数表示，可读模式仍优先使用时间点自身的文本接口。
template <>
struct SerdeMethod<UtcTime> {
  // 写出相对 Unix 纪元的有符号微秒数，保留毫秒以下的精度。
  static constexpr auto serdeTo(UtcTime t) { return t.toMicroseconds(); }
  // 读入整数直接恢复微秒时间点，零值与负值都无需本地时区解析。
  static Result<UtcTime> serdeFrom(int64_t t) { return UtcTime::fromMicroseconds(t); }
};

}  // namespace hf3fs::serde
