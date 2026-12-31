#pragma once

#include "UtcTime.h"
#include "common/serde/Serde.h"

namespace hf3fs::serde {

// ClientSession 的 start、lastExtend 等字段在二进制协议中走此特化，可读模式优先走 UtcTime 的本地时间文本接口。
template <>
struct SerdeMethod<UtcTime> {
  // 写出相对 Unix 纪元的有符号微秒数，保留毫秒以下的精度。
  static constexpr auto serdeTo(UtcTime t) { return t.toMicroseconds(); }
  // 反序列化器先读满 int64_t 才调用这里，零值和负值都可直接恢复为时间点。
  static Result<UtcTime> serdeFrom(int64_t t) { return UtcTime::fromMicroseconds(t); }
};

}  // namespace hf3fs::serde
