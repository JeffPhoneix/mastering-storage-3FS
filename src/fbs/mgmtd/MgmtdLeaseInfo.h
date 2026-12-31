#pragma once

#include "PersistentNodeInfo.h"
#include "common/utils/UtcTimeSerde.h"

namespace hf3fs::flat {
// 管理节点在事务中读写的主租约，包含主节点的联系信息、任期边界和版本。
struct MgmtdLeaseInfo : public serde::SerdeHelper<MgmtdLeaseInfo> {
  // 发送心跳的上下文可先默认构造，找到主节点后再填入租约。
  MgmtdLeaseInfo() = default;
  // 调用者只提供主节点和起止时间时，从当前程序取得发布版本。
  MgmtdLeaseInfo(PersistentNodeInfo primaryInfo, UtcTime leaseStart, UtcTime leaseEnd)
      // 接管节点资料副本，租约可独立于运行中的节点表保存。
      : primary(std::move(primaryInfo)),
        // 保存本轮租约的起点，便于区分同一节点的不同任期。
        leaseStart(leaseStart),
        // 结束时间由调用者计算，此处不会额外延长租期。
        leaseEnd(leaseEnd),
        // 使用构建信息生成版本，供启用版本检查的续租路径比较。
        releaseVersion(ReleaseVersion::fromVersionInfo()) {}
  // 存储层构造候选租约时显式传入参与版本比较的发布信息。
  MgmtdLeaseInfo(PersistentNodeInfo primaryInfo, UtcTime leaseStart, UtcTime leaseEnd, ReleaseVersion rv)
      // 把候选主节点的标识与服务地址一同写入候选记录。
      : primary(std::move(primaryInfo)),
        // 新租约从本次取样时间开始，同一主节点续租时存储层会沿用原起点。
        leaseStart(leaseStart),
        // 候选截止时刻通常为当前时间加租期，旧租约已覆盖该时刻时无需改写。
        leaseEnd(leaseEnd),
        // 保留传入版本，开启防回退检查时低于已存版本的候选会被跳过。
        releaseVersion(rv) {}

  // 查询主节点的接口返回这份持久化资料，其他管理节点据此寻找心跳目的端。
  SERDE_STRUCT_FIELD(primary, PersistentNodeInfo{});
  // 任期起始的 UTC 时间，即使节点编号相同，起点变化也会被识别为租约变化。
  SERDE_STRUCT_FIELD(leaseStart, UtcTime{});
  // 存储层在此 UTC 时刻严格早于当前时间时才走过期重建分支。
  SERDE_STRUCT_FIELD(leaseEnd, UtcTime{});
  // 租约持有者的程序版本，独立于该节点的配置版本。
  SERDE_STRUCT_FIELD(releaseVersion, ReleaseVersion());
};
}  // namespace hf3fs::flat
