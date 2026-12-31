#pragma once

#include "common/utils/SimpleRingBuffer.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/NodeInfo.h"
#include "fbs/mgmtd/NodeStatusChange.h"

namespace hf3fs::mgmtd {
/// Wrapper around flat::NodeInfo with status change history.
/// Timestamps (steadyTs, lastHeartbeatTs) and hbVersion are maintained
/// exclusively in HotData, not here.
// 路由节点表在协议记录之外保留本机收集的状态历史。
class NodeInfoWrapper {
 public:
  // 注册或心跳按节点编号新建表项后再填充节点信息。
  NodeInfoWrapper() = default;
  // RoutingInfo::reset 只传入临时节点的协议字段，装载时追加的状态记录不会进入新快照。
  explicit NodeInfoWrapper(flat::NodeInfo info)
      : base_(std::move(info)) {}

  // 写方通过可写节点表更新内容，需要记录状态变化时另行追加历史。
  flat::NodeInfo &base() { return base_; }
  // 生成路由响应时只复制节点本身，随后再从热数据补心跳时间。
  const flat::NodeInfo &base() const { return base_; }

  // 注册、启停和心跳等路径显式追加状态与 UTC 时间，超时扫描直接改写节点状态，不经过这里。
  void recordStatusChange(flat::NodeStatus status, UtcTime now) {
    // 缓冲区满时先淘汰最早一条，否则 push 会拒绝本次记录。
    if (statusChanges_.full()) statusChanges_.pop();
    // 按调用顺序追加，是否发生变化由调用方判断。
    statusChanges_.push(flat::NodeStatusChange::create(status, now));
  }

  // 按写入先后返回独立副本，读取不会消费缓冲区里的记录。
  std::vector<flat::NodeStatusChange> getAllStatusChanges() {
    // 从最旧的有效位置迭代到写入端，跨越回绕点也保持顺序。
    return std::vector<flat::NodeStatusChange>(statusChanges_.begin(), statusChanges_.end());
  }

 private:
  // 节点的应用信息、状态和标签随路由快照一起发布。
  flat::NodeInfo base_;
  // 每个节点最多保留最近一百次显式记录。
  static constexpr size_t kStatusChangeCount = 100;
  // 每个包装器独占自己的历史，替换整个包装器时旧历史不会自动合并。
  SimpleRingBuffer<flat::NodeStatusChange> statusChanges_{kStatusChangeCount};
};
}  // namespace hf3fs::mgmtd
