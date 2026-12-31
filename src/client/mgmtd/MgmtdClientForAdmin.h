#pragma once

#include "CommonMgmtdClient.h"
#include "IMgmtdClientForAdmin.h"

namespace hf3fs::client {
// 管理命令与公共查询共享底层客户端，调用者须在等待返回任务期间保持客户端和引用参数有效。
class MgmtdClientForAdmin : public CommonMgmtdClient<IMgmtdClientForAdmin> {
 public:
  // 为按需发起请求的管理命令设置后台任务和启动期路由策略。
  struct Config : MgmtdClient::Config {
    // 这些初值只影响使用此配置构造的实例，包装已有实例时沿用原配置。
    Config() {
      // 关闭定时刷新，上传链表等命令可在比较旧路由前主动拉取快照。
      set_enable_auto_refresh(false);
      // 管理命令不代表服务节点，默认不发送周期心跳。
      set_enable_auto_heartbeat(false);
      // 管理请求直接携带操作者身份，默认不维护周期续期的客户端会话。
      set_enable_auto_extend_client_session(false);
      // 管理集群引导期间即使仍有节点正在连接，也允许用不完整的新路由替换已有快照。
      set_accept_incomplete_routing_info_during_mgmtd_bootstrapping(true);
    }
  };

  // 文件系统客户端用此构造函数共享已有实例，原有的会话续期和路由刷新开关保持不变。
  explicit MgmtdClientForAdmin(std::shared_ptr<MgmtdClient> client)
      // 基类接管这份共享引用，其他持有者仍可访问同一个工作队列。
      : CommonMgmtdClient(std::move(client)) {}

  // 为指定集群单独建立管理客户端，调用者需确保被引用的配置比底层实例活得久。
  MgmtdClientForAdmin(String clusterId,
                      std::unique_ptr<MgmtdClient::MgmtdStubFactory> stubFactory,
                      const Config &config)
      // 转移集群标识和桩工厂并创建共享实例，后续由公共 start 接口启动工作循环。
      : CommonMgmtdClient(std::make_shared<MgmtdClient>(std::move(clusterId), std::move(stubFactory), config)) {}

  // 上传链定义时保留各目标的原始排列，供新链初始化服务顺序和可选的首选顺序。
  CoTryTask<mgmtd::SetChainsRsp> setChains(const flat::UserInfo &userInfo,
                                           const std::vector<flat::ChainSetting> &chains) final {
    // 主节点先校验整批设置，若全部是成员相同的已有链，直接返回成功。
    return client_->setChains(userInfo, chains);
  }

  // 上传链表时将表编号与有序链列表分开传入，保留各链在表中的位置。
  CoTryTask<mgmtd::SetChainTableRsp> setChainTable(const flat::UserInfo &userInfo,
                                                   flat::ChainTableId tableId,
                                                   const std::vector<flat::ChainId> &chains,
                                                   const String &desc) final {
    // 应答保留实际链表版本，文件系统的 ClientForAdmin::set_chain_table 只检查成败并丢弃版本号。
    return client_->setChainTable(userInfo, tableId, chains, desc);
  }

  // 按节点类型发布一份配置，正文和说明分别存入配置记录。
  CoTryTask<flat::ConfigVersion> setConfig(const flat::UserInfo &userInfo,
                                           flat::NodeType nodeType,
                                           const String &content,
                                           const String &desc) final {
    // 主节点按该类型的最新版本递增，即使重复提交相同正文也会生成新版本。
    return client_->setConfig(userInfo, nodeType, content, desc);
  }

  // 请求恢复指定节点的心跳连接资格。
  CoTryTask<void> enableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) final {
    // 由管理节点移除禁用标签，节点原本未禁用时也可成功返回。
    return client_->enableNode(userInfo, nodeId);
  }

  // 请求禁用节点，保留其身份以便之后重新启用。
  CoTryTask<void> disableNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) final {
    // 节点已禁用时主节点直接返回成功，首次禁用会写入禁用标签并将状态改为 DISABLED。
    return client_->disableNode(userInfo, nodeId);
  }

  // 在管理节点登记节点编号及其服务类型。
  CoTryTask<void> registerNode(const flat::UserInfo &userInfo, flat::NodeId nodeId, flat::NodeType type) final {
    // 将编号和类型连同操作者身份提交，编号冲突由管理节点检查并返回。
    return client_->registerNode(userInfo, nodeId, type);
  }

  // 增删禁用标签也会切换节点状态，调用方可从返回的节点信息核对结果。
  CoTryTask<flat::NodeInfo> setNodeTags(const flat::UserInfo &userInfo,
                                        flat::NodeId nodeId,
                                        const std::vector<flat::TagPair> &tags,
                                        flat::SetTagMode mode) final {
    // 保留调用者选择的标签更新模式，底层从应答中取回完整节点信息。
    return client_->setNodeTags(userInfo, nodeId, tags, mode);
  }

  // 请求移除已退出服务的节点登记。
  CoTryTask<void> unregisterNode(const flat::UserInfo &userInfo, flat::NodeId nodeId) final {
    // 由主节点持写锁核对状态和目标引用，校验或持久化失败会沿任务返回。
    return client_->unregisterNode(userInfo, nodeId);
  }

  // 为指定通用标识设置标签，供会话按相同标识查询。
  CoTryTask<std::vector<flat::TagPair>> setUniversalTags(const flat::UserInfo &userInfo,
                                                         const String &universalId,
                                                         const std::vector<flat::TagPair> &tags,
                                                         flat::SetTagMode mode) final {
    // 底层传递标签修改模式并返回合并后的集合，空标签键会被管理节点拒绝。
    return client_->setUniversalTags(userInfo, universalId, tags, mode);
  }

  // 按标识前缀列举多组通用标签。
  CoTryTask<std::vector<mgmtd::UniversalTagsEntry>> listUniversalTags(const String &prefix) final {
    // 底层将前缀交给主节点匹配，从应答取出各标识及其标签。
    return client_->listUniversalTags(prefix);
  }

  // 请求由当前 LASTSRV 的后继接替链头。
  CoTryTask<flat::ChainInfo> rotateLastSrv(const flat::UserInfo &userInfo, flat::ChainId chainId) final {
    // 此重载不指定接替者，轮转时第二个目标成为 LASTSRV，其余目标的公开状态改为 OFFLINE。
    return client_->rotateLastSrv(userInfo, chainId);
  }

  // 按链中已保存的首选顺序尝试调整目标位置。
  CoTryTask<flat::ChainInfo> rotateAsPreferredOrder(const flat::UserInfo &userInfo, flat::ChainId chainId) final {
    // 将链编号交给主节点结合目标服务状态判断，调用方可从返回的链信息确认是否发生轮转。
    return client_->rotateAsPreferredOrder(userInfo, chainId);
  }

  // 登记首选次序，供后续轮转查找首个与当前排列不同的位置。
  CoTryTask<flat::ChainInfo> setPreferredTargetOrder(const flat::UserInfo &userInfo,
                                                     flat::ChainId chainId,
                                                     const std::vector<flat::TargetId> &preferredTargetOrder) final {
    // 按原顺序提交目标编号，主节点单独持久化偏好，本次设置不递增路由版本。
    return client_->setPreferredTargetOrder(userInfo, chainId, preferredTargetOrder);
  }

  // 提交单个目标的成员变更，链编号和目标编号共同指定操作对象。
  CoTryTask<flat::ChainInfo> updateChain(const flat::UserInfo &userInfo,
                                         flat::ChainId cid,
                                         flat::TargetId tid,
                                         mgmtd::UpdateChainReq::Mode mode) final {
    // FORCE_REMOVE 摘除成员但保留目标记录，重试时若成员已不在链中则返回原链。
    return client_->updateChain(userInfo, cid, tid, mode);
  }

  // 直接返回主节点收集的孤立目标应答，查询本身不会删除目标。
  CoTryTask<mgmtd::ListOrphanTargetsRsp> listOrphanTargets() final { return client_->listOrphanTargets(); }

  // 请求删除指定链的记录，调用前需先移除链内目标。
  CoTryTask<void> removeChain(const flat::UserInfo &userInfo, flat::ChainId chainId) final {
    // 等待主节点检查链是否存在且为空，失败时将错误传回清理命令。
    return client_->removeChain(userInfo, chainId);
  }

  // 新增一组 CR 和 EC 链表之间的映射。
  CoTryTask<void> addCrEcMapping(const flat::UserInfo &userInfo, const flat::CrEcMappingInfo &info) final {
    // 主节点按指定版本查表，文件系统的 ClientForAdmin::add_cr_ec_mapping 将两侧版本都固定为 1。
    return client_->addCrEcMapping(userInfo, info);
  }

  // 删除指定编号的映射，保留所引用的链表。
  CoTryTask<void> removeCrEcMapping(const flat::UserInfo &userInfo, flat::CrEcMappingId mappingId) final {
    // 等待主节点清除持久化记录并更新内存路由，失败时传播错误。
    return client_->removeCrEcMapping(userInfo, mappingId);
  }

  // 在同一映射上同时推进 CR 和 EC 两侧的链表版本。
  CoTryTask<void> updateCrEcMapping(const flat::UserInfo &userInfo,
                                    flat::CrEcMappingId mappingId,
                                    flat::ChainTableVersion crChainTableVersion,
                                    flat::ChainTableVersion ecChainTableVersion) final {
    // 按先 CR 后 EC 的顺序传入版本，主节点核对两侧新增分组是否匹配后再保存。
    return client_->updateCrEcMapping(userInfo, mappingId, crChainTableVersion, ecChainTableVersion);
  }

  // 调用前应已有路由快照，主节点应答后底层即使刷新失败也会直接解引用缓存检查禁用进度。
  CoTryTask<void> disableTarget(const flat::UserInfo &userInfo, const flat::TargetId targetId) final {
    // 从首轮起每十轮刷新一次，快照缺少目标立即报错，条件未齐则等待 100 毫秒。
    // 等待轮数按配置时长除以 100 毫秒计算，至少 1000 轮，耗尽后返回超时且不撤销禁用。
    return client_->disableTarget(userInfo, targetId);
  }
};
}  // namespace hf3fs::client
