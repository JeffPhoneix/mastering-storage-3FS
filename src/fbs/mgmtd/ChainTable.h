#pragma once

#include "ChainInfo.h"
#include "common/serde/SerdeComparisons.h"

namespace hf3fs::flat {
// 每个版本保存一份有序的链号列表，文件布局可指定旧版本继续解析原来的位置。
struct ChainTable : public serde::SerdeHelper<ChainTable> {
  // 整表比较包含表号、版本和描述，链号相同但排列不同也不相等。
  bool operator==(const ChainTable &other) const { return serde::equals(*this, other); }

  // 路由快照先按表号分组，各表独立维护版本序列。
  SERDE_STRUCT_FIELD(chainTableId, ChainTableId(0));
  // 首次设置从一开始，链号序列和有效描述均未变化时沿用当前版本。
  SERDE_STRUCT_FIELD(chainTableVersion, ChainTableVersion(0));
  // SetChainTable 拒绝空表和未知链号，允许同一链号占多个位置。
  // 除已登记为纠删码映射中 EC 端的表外，各链的目标数还须与首条链一致。
  SERDE_STRUCT_FIELD(chains, std::vector<ChainId>{});
  // 更新已有表时，空描述表示继承上一版，单独修改描述也会产生新版本。
  SERDE_STRUCT_FIELD(desc, String{});
};
}  // namespace hf3fs::flat
