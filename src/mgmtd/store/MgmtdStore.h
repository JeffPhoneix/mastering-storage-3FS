#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/ChainInfo.h"
#include "fbs/mgmtd/ChainTable.h"
#include "fbs/mgmtd/ConfigInfo.h"
#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/MgmtdLeaseInfo.h"
#include "fbs/mgmtd/PersistentNodeInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::mgmtd {
// 管理节点把控制面记录映射到调用方传入的 KV 事务，提交和重试由外层负责。
class MgmtdStore {
 public:
  // 实例不保存租约或路由副本，可由管理服务和直接访问 KV 的命令各自构造。
  MgmtdStore() = default;

  // return current lease
  // 尝试取得或延长租约，成功返回的也可能是其他节点的租约或因版本回退而保留的过期记录。
  CoTryTask<flat::MgmtdLeaseInfo> extendLease(kv::IReadWriteTransaction &txn,
                                              const flat::PersistentNodeInfo &nodeInfo,
                                              std::chrono::microseconds leaseLength,
                                              UtcTime now,
                                              flat::ReleaseVersion rv = flat::ReleaseVersion::fromVersionInfo(),
                                              bool checkReleaseVersion = true);
  // With `leaseStart`, also requires the stored lease to be that same lease (not a later lease of
  // the same node).
  // 要求持有者匹配且截止时间不早于 now，传入 leaseStart 时还须属于同一任期。
  CoTryTask<void> ensureLeaseValid(kv::IReadOnlyTransaction &txn,
                                   flat::NodeId nodeId,
                                   UtcTime now,
                                   std::optional<UtcTime> leaseStart = std::nullopt);

  // 按节点编号保存持久字段，心跳中的运行时状态由上层另行维护。
  CoTryTask<void> storeNodeInfo(kv::IReadWriteTransaction &txn, const flat::PersistentNodeInfo &info);
  // 注销时清除指定节点记录，路由版本由调用方在同一事务更新。
  CoTryTask<void> clearNodeInfo(kv::IReadWriteTransaction &txn, flat::NodeId nodeId);
  // 查无节点返回空值，默认普通读取使续租事务能检测并发禁用。
  CoTryTask<std::optional<flat::PersistentNodeInfo>> loadNodeInfo(kv::IReadOnlyTransaction &txn,
                                                                  flat::NodeId nodeId,
                                                                  bool snapshotLoad = false);

  // 读取全局路由版本，尚未建键时以零作为起点。
  CoTryTask<flat::RoutingInfoVersion> loadRoutingInfoVersion(kv::IReadOnlyTransaction &txn);
  // 写入调用方算好的全局版本，本层不自行递增。
  CoTryTask<void> storeRoutingInfoVersion(kv::IReadWriteTransaction &txn, flat::RoutingInfoVersion version);

  // 扫描节点表并核对键值中的编号，供主节点重建节点索引。
  CoTryTask<std::vector<flat::PersistentNodeInfo>> loadAllNodes(kv::IReadOnlyTransaction &txn);

  // 读取共享租约原值，不过滤过期记录，缺键返回空值。
  CoTryTask<std::optional<flat::MgmtdLeaseInfo>> loadMgmtdLeaseInfo(kv::IReadOnlyTransaction &txn);

  // 将指定租约写入事务并回传该租约，调用方仍需等待提交。
  CoTryTask<flat::MgmtdLeaseInfo> storeMgmtdLeaseInfo(kv::IReadWriteTransaction &txn,
                                                      const flat::MgmtdLeaseInfo &leaseInfo);

  // 按节点类型和配置版本保存配置，其他版本仍可读取。
  CoTryTask<void> storeConfig(kv::IReadWriteTransaction &txn, flat::NodeType nodeType, const flat::ConfigInfo &info);

  // 返回各节点类型的历史配置，供新主节点建立分类型版本表。
  CoTryTask<std::vector<std::pair<flat::NodeType, flat::ConfigInfo>>> loadAllConfigs(kv::IReadOnlyTransaction &txn);

  // 取指定类型中版本号最大的配置，缺记录返回空值，首条损坏则报错。
  CoTryTask<std::optional<flat::ConfigInfo>> loadLatestConfig(kv::IReadOnlyTransaction &txn, flat::NodeType type);

  // 按类型和确切版本点查，缺失时不回退到最新版。
  CoTryTask<std::optional<flat::ConfigInfo>> loadConfig(kv::IReadOnlyTransaction &txn,
                                                        flat::NodeType type,
                                                        flat::ConfigVersion version);

  // 按表号和版本保存链表，开启压缩且原始字节数达到阈值才使用压缩格式。
  CoTryTask<void> storeChainTable(kv::IReadWriteTransaction &txn,
                                  const flat::ChainTable &chainTable,
                                  bool compress = false,
                                  uint64_t compressMinSize = 0);

  // 兼容读取原始值和压缩值，返回各版本的完整链编号序列。
  CoTryTask<std::vector<flat::ChainTable>> loadAllChainTables(kv::IReadOnlyTransaction &txn);

  // 以链编号覆盖当前链记录，链版本由更新方维护。
  CoTryTask<void> storeChainInfo(kv::IReadWriteTransaction &txn, const flat::ChainInfo &chainInfo);

  // 清除单条链记录，关联链表和目标记录不在此接口的删除范围内。
  CoTryTask<void> clearChainInfo(kv::IReadWriteTransaction &txn, flat::ChainId chainId);

  // 读取所有链及其成员，供接管时构建链索引和目标索引。
  CoTryTask<std::vector<flat::ChainInfo>> loadAllChains(kv::IReadOnlyTransaction &txn);

  // snapshot=false adds a read-conflict range so concurrent writers of the chain record
  // (e.g. UpdateChain) conflict with this transaction.
  // 默认快照点查，后台持久化目标时传入 snapshot=false，让并发改链参与提交冲突检查。
  CoTryTask<std::optional<flat::ChainInfo>> loadChainInfo(kv::IReadOnlyTransaction &txn,
                                                          flat::ChainId cid,
                                                          bool snapshot = true);

  // test only
  CoTryTask<void> storeRoutingInfo(kv::IReadWriteTransaction &txn, const flat::RoutingInfo &routingInfo);

  // 将非空标识对应的整组标签替换为传入列表。
  CoTryTask<void> storeUniversalTags(kv::IReadWriteTransaction &txn,
                                     std::string_view id,
                                     const std::vector<flat::TagPair> &tags);

  // 快照读取指定标识的标签，缺键和已存空列表都返回空列表。
  CoTryTask<std::vector<flat::TagPair>> loadUniversalTags(kv::IReadOnlyTransaction &txn, std::string_view id);

  // 返回标识及其标签列表，供接管时重建通用标签索引。
  CoTryTask<std::vector<std::pair<String, std::vector<flat::TagPair>>>> loadAllUniversalTags(
      kv::IReadOnlyTransaction &txn);

  // 删除非空标识对应的整组标签记录。
  CoTryTask<void> clearUniversalTags(kv::IReadWriteTransaction &txn, std::string_view id);

  // 在同一事务中推进全局版本，并按停服规则更新发生变化的链。
  CoTryTask<void> shutdownAllChains(kv::IReadWriteTransaction &txn);

  // snapshot=false adds a read-conflict range so concurrent writers of the target record
  // (e.g. UpdateChain REMOVE clearing it) conflict with this transaction.
  // 按目标编号读取可选记录，默认快照读不为该键添加读冲突范围。
  CoTryTask<std::optional<flat::TargetInfo>> loadTargetInfo(kv::IReadOnlyTransaction &txn,
                                                            flat::TargetId tid,
                                                            bool snapshot = true);

  // 写入目标自身的持久状态，后台持久化前由调用方核对链版本。
  CoTryTask<void> storeTargetInfo(kv::IReadWriteTransaction &txn, const flat::TargetInfo &ti);

  // UpdateChain 在普通移除时随链更新清除目标记录，强制移除保留该记录。
  CoTryTask<void> clearTargetInfo(kv::IReadWriteTransaction &txn, flat::TargetId tid);

  // 包含起始编号，非空时加载器用末项目标编号加一续读，直到读到空批次。
  CoTryTask<std::vector<flat::TargetInfo>> loadTargetsFrom(kv::IReadOnlyTransaction &txn, flat::TargetId tid);

  // 按映射编号保存复制链表与纠删码链表的版本对应关系及编码参数。
  CoTryTask<void> storeCrEcMappingInfo(kv::IReadWriteTransaction &txn, const flat::CrEcMappingInfo &mi);

  // 只清除指定映射，保留映射引用的两侧链表。
  CoTryTask<void> clearCrEcMappingInfo(kv::IReadWriteTransaction &txn, flat::CrEcMappingId mid);

  // 快照点查单个映射，缺键时返回空值。
  CoTryTask<std::optional<flat::CrEcMappingInfo>> loadCrEcMappingInfo(kv::IReadOnlyTransaction &txn,
                                                                      flat::CrEcMappingId mid);

  // 读取全部映射值，接管方按值内的映射编号建立索引。
  CoTryTask<std::vector<flat::CrEcMappingInfo>> loadAllCrEcMappingInfo(kv::IReadOnlyTransaction &txn);
};
}  // namespace hf3fs::mgmtd
