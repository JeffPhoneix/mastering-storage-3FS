#include "ChainInfo.h"

#include "common/serde/SerdeComparisons.h"

namespace hf3fs::flat {
// 逐个比较登记的字段，成员顺序、公开状态或偏好顺序不同都会使两份链信息不等。
bool ChainInfo::operator==(const ChainInfo &other) const { return serde::equals(*this, other); }
}  // namespace hf3fs::flat
