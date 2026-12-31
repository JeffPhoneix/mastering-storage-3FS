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

  // 加载器查到记录或确认没有记录后置位，避免用未初始化的位置覆盖存储。
  bool locationInitLoaded = false;
  // 最近加载或成功回写的节点号，加载完成后空值表示没有已知持久化节点。
  std::optional<flat::NodeId> persistedNodeId;
  // 与节点号配对比较的盘索引，空值与编号为零的磁盘有别。
  std::optional<uint32_t> persistedDiskIndex;

  // 链更新器与上轮扫描时间比较，捕获本地状态、节点或持久化进度的变化。
  SteadyTime importantInfoChangedTime = SteadyClock::now();

 private:
  // 保存链归属、状态、位置和禁用时间，生成路由时再从热数据补入用量。
  flat::TargetInfo base_;
};
}  // namespace hf3fs::mgmtd
