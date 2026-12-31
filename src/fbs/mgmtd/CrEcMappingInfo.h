#pragma once

#include "ChainInfo.h"
#include "common/serde/SerdeComparisons.h"
#include "erasure_coding/IErasureCode.h"

namespace hf3fs::flat {
// 把链式复制表与纠删码表按组对应，两个表的组数须相同且各自能分成完整组。
struct CrEcMappingInfo : public serde::SerdeHelper<CrEcMappingInfo> {
  // 比较两侧的表及版本、分组和编码参数，映射编号相同也可能指向不同版本。
  bool operator==(const CrEcMappingInfo &other) const { return serde::equals(*this, other); }
  // 每个数据分片和校验分片各占一个位置，组号乘以总分片数即为纠删码组的起始下标。
  uint32_t getEcGroupSize() const { return encodingArgs.dataFragments + encodingArgs.parityFragments; }

  // currently, all fields shouldn't change

  // 新增时拒绝重复的映射编号，重同步任务按此编号从快照取回映射。
  SERDE_STRUCT_FIELD(crEcMappingId, CrEcMappingId(0));
  // 指定复制链所在的源表，新增映射时检查该表是否已被其他映射占用。
  SERDE_STRUCT_FIELD(crChainTableId, ChainTableId(0));
  // 建映射时按确切版本查源表，扩容操作可在保留原链号前缀后更新版本。
  SERDE_STRUCT_FIELD(crChainTableVersion, ChainTableVersion(0));
  // 指定存放纠删码分片的链表，查找分片时使用这一侧的链号序列。
  SERDE_STRUCT_FIELD(ecChainTableId, ChainTableId(0));
  // 与源表版本一起更新，扩容时也要求原有分片链的位置保持不变。
  SERDE_STRUCT_FIELD(ecChainTableVersion, ChainTableVersion(0));
  // 每组包含的复制链数，源表的零基下标除以该非零值即可得到组号。
  SERDE_STRUCT_FIELD(crGroupSize, 1u);
  // 编码参数决定数据与校验分片的数量，管理服务据此校验分片表的分组。
  SERDE_STRUCT_FIELD(encodingArgs, erasure_coding::EncodingArgs{});
};
}  // namespace hf3fs::flat
