#pragma once

#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/TargetInfo.h"

namespace hf3fs::mgmtd {
/// Wrapper around flat::TargetInfo with mgmtd-internal bookkeeping fields.
/// Timestamps (steadyTs, usedSize) are maintained exclusively in HotData, not here.
// 在路由快照中同时保留目标的协议数据和后台持久化所需的比较基准。
class TargetInfo {
 public:
  // 默认记录尚未核对存储中的位置，持久化任务会跳过它。
  TargetInfo() = default;
  // 接管已有协议记录，位置是否加载完成仍由创建或加载路径标记。
  explicit TargetInfo(flat::TargetInfo info)
      : base_(std::move(info)) {}

  // 写方在目标副本上修改协议字段，再将副本写回目标表。
  flat::TargetInfo &base() { return base_; }
  // 构建对外路由时只读取协议部分，内部进度不随响应发送。
  const flat::TargetInfo &base() const { return base_; }

  // 加载器核对存储后置位，新建目标直接置位，未置位时位置和禁用信息都不会回写。
  bool locationInitLoaded = false;
  // 记录加载或提交后复核通过的节点号，期间心跳更新的当前位置仍保留在 base_ 中。
  std::optional<flat::NodeId> persistedNodeId;
  // 当前节点号非空时，节点号或盘索引任一偏离持久化值就需要回写位置。
  std::optional<uint32_t> persistedDiskIndex;

  // 晚于上次成功扫描时提示路由升版，筛选待重算的链另看 HotData 中的活动时间和调序开关。
  SteadyTime importantInfoChangedTime = SteadyClock::now();

 private:
  // 保存链归属、状态、位置和禁用时间，生成路由时再从热数据补入用量。
  flat::TargetInfo base_;
};
}  // namespace hf3fs::mgmtd
