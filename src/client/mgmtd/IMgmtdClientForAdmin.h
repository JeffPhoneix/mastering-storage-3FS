#pragma once

#include "ICommonMgmtdClient.h"
#include "fbs/mgmtd/ChainSetting.h"
#include "fbs/mgmtd/ConfigInfo.h"

namespace hf3fs::client {
// 管理命令通过此接口修改集群状态，写请求携带操作者身份，由管理节点校验集群和管理员权限。
class IMgmtdClientForAdmin : public ICommonMgmtdClient {
 public:
  // 批量建链时，已有链按排序后的目标编号逐项比对，成员相同就保留原顺序和首选顺序。
  virtual CoTryTask<mgmtd::SetChainsRsp> setChains(const flat::UserInfo &userInfo,
                                                   const std::vector<flat::ChainSetting> &chains) = 0;

  // 按给定链编号顺序发布指定链表，空描述沿用已有描述，顺序和描述均未变时返回当前版本。
  virtual CoTryTask<mgmtd::SetChainTableRsp> setChainTable(const flat::UserInfo &userInfo,
                                                           flat::ChainTableId tableId,
                                                           const std::vector<flat::ChainId> &chains,
                                                           const String &desc) = 0;

  // 按节点类型发布配置，返回的是管理端保存的版本，不能据此判断各节点是否已应用。
  virtual CoTryTask<flat::ConfigVersion> setConfig(const flat::UserInfo &userInfo,
                                                   flat::NodeType nodeType,
                                                   const String &content,
                                                   const String &desc) = 0;

  // 管理节点拒绝启用自身，其他已禁用节点启用后进入 HEARTBEAT_CONNECTING，仍需等待心跳。
  virtual CoTryTask<void> enableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) = 0;

  // 把节点标为禁用并保留注册记录，管理主节点拒绝禁用自身。
  virtual CoTryTask<void> disableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) = 0;

  // 用非零且未占用的节点编号登记服务类型，注册后仍需节点自行上报心跳。
  virtual CoTryTask<void> registerNode(const flat::UserInfo &userInfo, flat::NodeId nodeId, flat::NodeType type) = 0;

  // 按替换、插入或更新、移除模式修改节点标签，返回包含最新标签和节点状态的完整信息。
  virtual CoTryTask<flat::NodeInfo> setNodeTags(const flat::UserInfo &userInfo,
                                                flat::NodeId nodeId,
                                                const std::vector<flat::TagPair> &tags,
                                                flat::SetTagMode mode) = 0;

  // 只允许注销已禁用或心跳失败的节点，仍被目标引用的存储节点须先解除引用。
  virtual CoTryTask<void> unregisterNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) = 0;

  // 按通用标识修改标签并返回变更后的标签集，调用者可使用主机名等非节点编号的键。
  virtual CoTryTask<std::vector<flat::TagPair>> setUniversalTags(const flat::UserInfo &userInfo,
                                                                 const String &universalId,
                                                                 const std::vector<flat::TagPair> &tags,
                                                                 flat::SetTagMode mode) = 0;

  // 按通用标识的前缀筛选标签条目，空前缀匹配全部标识。
  virtual CoTryTask<std::vector<mgmtd::UniversalTagsEntry>> listUniversalTags(const String &prefix) = 0;

  // 强行切换恢复来源可能丢失数据，仅当链头为 LASTSRV 且有后继时才轮转，否则成功返回原链。
  virtual CoTryTask<flat::ChainInfo> rotateLastSrv(const flat::UserInfo &userInfo, flat::ChainId chainId) = 0;

  // 首个错位处的首选目标须为 SERVING 才会把当前占位者移到链尾，一次轮转后首选目标仍可能未到位。
  virtual CoTryTask<flat::ChainInfo> rotateAsPreferredOrder(const flat::UserInfo &userInfo, flat::ChainId chainId) = 0;

  // 首选顺序可只指定链的前几位，列表须非空、无重复且成员都在链内，实际轮转另行执行。
  virtual CoTryTask<flat::ChainInfo> setPreferredTargetOrder(
      const flat::UserInfo &userInfo,
      flat::ChainId chainId,
      const std::vector<flat::TargetId> &preferredTargetOrder) = 0;

  // 从管理主节点查询孤立目标清单，供调用者核对待清理的目标信息。
  virtual CoTryTask<mgmtd::ListOrphanTargetsRsp> listOrphanTargets() = 0;

  // 在指定链上增删单个目标并返回链详情，普通移除要求目标的公开状态已为离线。
  virtual CoTryTask<flat::ChainInfo> updateChain(const flat::UserInfo &userInfo,
                                                 flat::ChainId cid,
                                                 flat::TargetId tid,
                                                 mgmtd::UpdateChainReq::Mode mode) = 0;

  // 仅删除已清空目标的链，调用方还需自行核对链表引用。
  virtual CoTryTask<void> removeChain(const flat::UserInfo &userInfo, flat::ChainId chainId) = 0;

  // 建立映射时两侧链表须非空且能各自划分为相同数量的完整分组，EC 表中的每条链须恰有一个目标。
  virtual CoTryTask<void> addCrEcMapping(const flat::UserInfo &userInfo, const flat::CrEcMappingInfo &info) = 0;

  // 按映射编号解除关联，管理节点找不到该映射时返回错误。
  virtual CoTryTask<void> removeCrEcMapping(const flat::UserInfo &userInfo, flat::CrEcMappingId mappingId) = 0;

  // 为已有映射指定两侧扩容后的链表版本，原有链序列必须分别保留为新表的前缀。
  virtual CoTryTask<void> updateCrEcMapping(const flat::UserInfo &userInfo,
                                            flat::CrEcMappingId mappingId,
                                            flat::ChainTableVersion crChainTableVersion,
                                            flat::ChainTableVersion ecChainTableVersion) = 0;

  // 须在同一快照中看到目标已禁用、本地状态为 OFFLINE，且禁用时间戳与持久化值相等并不早于本次请求。
  virtual CoTryTask<void> disableTarget(const flat::UserInfo &userInfo, const flat::TargetId targetId) = 0;
};
}  // namespace hf3fs::client
