#pragma once

#include "ICommonMgmtdClient.h"
#include "fbs/mgmtd/ChainSetting.h"
#include "fbs/mgmtd/ConfigInfo.h"

namespace hf3fs::client {
// 管理命令通过此接口修改集群状态，写请求携带操作者身份，由管理节点校验集群和管理员权限。
class IMgmtdClientForAdmin : public ICommonMgmtdClient {
 public:
  // 批量创建链，已有链只核对目标成员是否一致，不能靠重新提交列表更换成员。
  virtual CoTryTask<mgmtd::SetChainsRsp> setChains(const flat::UserInfo &userInfo,
                                                   const std::vector<flat::ChainSetting> &chains) = 0;

  // 按给定链编号顺序发布指定链表，空描述沿用已有描述，顺序和描述均未变时返回当前版本。
  virtual CoTryTask<mgmtd::SetChainTableRsp> setChainTable(const flat::UserInfo &userInfo,
                                                           flat::ChainTableId tableId,
                                                           const std::vector<flat::ChainId> &chains,
                                                           const String &desc) = 0;

  // 按节点类型提交配置正文和变更说明，返回管理节点保存的版本，各节点随后独立应用。
  virtual CoTryTask<flat::ConfigVersion> setConfig(const flat::UserInfo &userInfo,
                                                   flat::NodeType nodeType,
                                                   const String &content,
                                                   const String &desc) = 0;

  // 启用被禁用的节点会使其进入等待心跳连接的状态，成功返回时节点未必已上线。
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

  // 链头为 LASTSRV 且有后继时将其移到末尾，由后继接替，强行切换可能丢失数据。
  virtual CoTryTask<flat::ChainInfo> rotateLastSrv(const flat::UserInfo &userInfo, flat::ChainId chainId) = 0;

  // 尝试向首选顺序推进一步，若首个错位位置期望的目标尚未服务则返回原链。
  virtual CoTryTask<flat::ChainInfo> rotateAsPreferredOrder(const flat::UserInfo &userInfo, flat::ChainId chainId) = 0;

  // 保存指定链的首选目标顺序，列表须非空、无重复且成员都在链内，实际轮转另行执行。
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

  // 以映射信息中的链表编号、版本和分组参数建立 CR 与 EC 链之间的对应关系。
  virtual CoTryTask<void> addCrEcMapping(const flat::UserInfo &userInfo, const flat::CrEcMappingInfo &info) = 0;

  // 按映射编号解除关联，管理节点找不到该映射时返回错误。
  virtual CoTryTask<void> removeCrEcMapping(const flat::UserInfo &userInfo, flat::CrEcMappingId mappingId) = 0;

  // 为已有映射指定两侧扩容后的链表版本，原有链序列必须分别保留为新表的前缀。
  virtual CoTryTask<void> updateCrEcMapping(const flat::UserInfo &userInfo,
                                            flat::CrEcMappingId mappingId,
                                            flat::ChainTableVersion crChainTableVersion,
                                            flat::ChainTableVersion ecChainTableVersion) = 0;

  // 等待目标被标为禁用、本次或更新的禁用时间戳已持久化且本地状态离线，超时不撤销请求。
  virtual CoTryTask<void> disableTarget(const flat::UserInfo &userInfo, const flat::TargetId targetId) = 0;
};
}  // namespace hf3fs::client
