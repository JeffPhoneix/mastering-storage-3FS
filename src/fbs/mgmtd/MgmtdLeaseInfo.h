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
        // 原持有者延长有效租约时沿用原起点，过期后即使同一节点接任也从本次取样开始。
        leaseStart(leaseStart),
        // extendLease 将微秒租期加到当前 UTC 时刻，旧租约已覆盖该截止时间时无需改写。
        leaseEnd(leaseEnd),
        // 启用防回退检查时先比较发布版本，候选版本较低就返回旧记录，即使旧租约已过期。
        releaseVersion(rv) {}

  // 查询主节点的接口返回这份持久化资料，其他管理节点据此寻找心跳目的端。
  SERDE_STRUCT_FIELD(primary, PersistentNodeInfo{});
  // 任期起始的 UTC 时间，写事务可校验此值，防止同一节点重新接任后提交上一任期的变更。
  SERDE_STRUCT_FIELD(leaseStart, UtcTime{});
  // 存储层在截止时刻早于当前时间时判过期，currentLease 还要求装载完成且剩余时间严格大于安全余量。
  SERDE_STRUCT_FIELD(leaseEnd, UtcTime{});
  // 租约持有者的程序版本，独立于该节点的配置版本。
  SERDE_STRUCT_FIELD(releaseVersion, ReleaseVersion());
};
}  // namespace hf3fs::flat
