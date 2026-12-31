#pragma once

#include "ChainInfo.h"
#include "common/serde/SerdeComparisons.h"
#include "erasure_coding/IErasureCode.h"

namespace hf3fs::flat {
// 把链式复制表与纠删码表按组对应，两个表的组数须相同且各自能分成完整组。
struct CrEcMappingInfo : public serde::SerdeHelper<CrEcMappingInfo> {
  // 比较两侧的表及版本、分组和编码参数，映射编号相同也可能指向不同版本。
  bool operator==(const CrEcMappingInfo &other) const { return serde::equals(*this, other); }
  // 重同步用分片链在 EC 表中的下标除以总分片数求组号，再乘 crGroupSize 定位源表组首。
  uint32_t getEcGroupSize() const { return encodingArgs.dataFragments + encodingArgs.parityFragments; }

  // currently, all fields shouldn't change

  // 新增时拒绝重复的映射编号，重同步任务按此编号从快照取回映射。
  SERDE_STRUCT_FIELD(crEcMappingId, CrEcMappingId(0));
  // 指定复制链所在的源表，新增映射时检查该表是否已被其他映射占用。
  SERDE_STRUCT_FIELD(crChainTableId, ChainTableId(0));
  // 新增映射按版本精确查表，零也不会像布局引用那样选取最新版。
  SERDE_STRUCT_FIELD(crChainTableVersion, ChainTableVersion(0));
  // 新增映射时要求这张表中的每条分片链恰有一个目标。
  SERDE_STRUCT_FIELD(ecChainTableId, ChainTableId(0));
  // 更新映射要求两表都严格增长且保留旧链号前缀，重发已生效的版本会因表长未增加而失败。
  SERDE_STRUCT_FIELD(ecChainTableVersion, ChainTableVersion(0));
  // 每组的复制链数，管理端直接用两侧组宽取模，调用方须保证此值和总分片数均非零。
  SERDE_STRUCT_FIELD(crGroupSize, 1u);
  // 编码参数决定数据与校验分片的数量，管理服务据此校验分片表的分组。
  SERDE_STRUCT_FIELD(encodingArgs, erasure_coding::EncodingArgs{});
};
}  // namespace hf3fs::flat
