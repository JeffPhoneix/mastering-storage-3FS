#pragma once

#include "LocalTargetInfoWithNodeId.h"
#include "fbs/mgmtd/ChainTargetInfo.h"
#include "fbs/mgmtd/TargetInfo.h"

namespace hf3fs::mgmtd {
// 为链成员附上目标表中的本地状态，便于同时判断原有角色和当前恢复进度。
struct ChainTargetInfoEx : public flat::ChainTargetInfo {
  // 缺省成员沿用协议中的空目标号与无效状态。
  ChainTargetInfoEx() = default;
  // 后台重算保留链中记录的公开状态，只从目标表补入本地观测值。
  ChainTargetInfoEx(const flat::ChainTargetInfo &cti, flat::LocalTargetState ls)
      : flat::ChainTargetInfo(cti),
        localState(ls) {}
  // 管理员轮转从完整目标记录中抽取参与比较的三个字段。
  explicit ChainTargetInfoEx(const flat::TargetInfo &ti) {
    // 后续按目标号寻找指定链首或首选位置。
    targetId = ti.targetId;
    // 首选调序检查期望成员是否正在服务，默认轮换则检查链首是否为 LASTSRV。
    publicState = ti.publicState;
    // 保留本地观测，便于比较轮转前后的扩展成员。
    localState = ti.localState;
  }

  // 与协议成员比较时只比较目标号和公开状态。
  bool operator==(const ChainTargetInfo &other) const { return static_cast<const ChainTargetInfo &>(*this) == other; }
  // 比较两份候选链时还要检查本地状态，供调用方判断结果是否变化。
  bool operator==(const ChainTargetInfoEx &other) const {
    // 先复用基类比较，成员身份和公开状态相同才检查本地观测。
    return *this == static_cast<const ChainTargetInfo &>(other) && localState == other.localState;
  }

  // 只提取重排所需字段，不携带目标位置和禁用信息。
  static ChainTargetInfoEx fromTargetInfo(const flat::TargetInfo &ti) { return ChainTargetInfoEx(ti); }

  // 反向转换仅还原三个状态计算字段，不能据此重建完整目标记录。
  static flat::TargetInfo toTargetInfo(const ChainTargetInfoEx &cti) {
    // 链号、节点和磁盘等缺失信息沿用协议默认值。
    flat::TargetInfo ti;
    // 复制成员身份以便与目标表关联。
    ti.targetId = cti.targetId;
    // 保留重算后的公开角色。
    ti.publicState = cti.publicState;
    // 同时带回扩展记录中的本地观测。
    ti.localState = cti.localState;
    // 返回部分填充的目标值，原扩展记录仍归调用方持有。
    return ti;
  }

  // 本地观测默认未知，写入 ChainInfo 时只保留基类字段。
  flat::LocalTargetState localState{flat::LocalTargetState::INVALID};
};

// separate this function just for testing friendly
// 根据旧链顺序和本地状态计算候选成员，版本推进与提交由上层负责。
std::vector<ChainTargetInfoEx> generateNewChain(const std::vector<ChainTargetInfoEx> &oldTargets);

// 首个错位处若期望成员正处于 SERVING，就把当前占位者移到链尾并置为 OFFLINE。
std::vector<ChainTargetInfoEx> rotateAsPreferredOrder(const std::vector<ChainTargetInfoEx> &oldTargets,
                                                      const std::vector<flat::TargetId> &preferredOrder);

// If the head of oldTargets is LASTSRV, move it to the tail and let the next target be the new LASTSRV.
// It's used when a LASTSRV target could not recover in a short time. Admin could let the next target be the new LASTSRV
// to resume the service. NOTE: it's on risk of losing some data forever.
// 链首为 LASTSRV 且有后继才轮换，强制更换恢复来源存在数据丢失风险。
std::vector<ChainTargetInfoEx> rotateLastSrv(const std::vector<ChainTargetInfoEx> &oldTargets);

// 调用者须先确认目标在链内，即使它尚未在线也会成为唯一的 LASTSRV。
std::vector<ChainTargetInfoEx> rotateAsFirst(const std::vector<ChainTargetInfoEx> &oldTargets, flat::TargetId first);

// 关闭时保留成员顺序和可供恢复的服务副本身份，返回待持久化的公开状态。
std::vector<flat::ChainTargetInfo> shutdownChain(const std::vector<flat::ChainTargetInfo> &oldTargets);
}  // namespace hf3fs::mgmtd
