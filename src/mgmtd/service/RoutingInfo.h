#pragma once

#include <immer/map.hpp>
#include <memory>

#include "LocalTargetInfoWithNodeId.h"
#include "NodeInfoWrapper.h"
#include "TargetInfo.h"
#include "fbs/mgmtd/ChainInfo.h"
#include "fbs/mgmtd/ChainTable.h"
#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::core {
// 批量改链时借用操作上下文，把新旧链日志关联到发起操作。
struct ServiceOperation;
}

namespace hf3fs::mgmtd {
// 心跳合并时读取是否忽略旧链版本的配置。
struct MgmtdConfig;
// 位置加载器负责补齐目标的持久化基准。
class MgmtdTargetInfoLoader;

namespace testing {
class MgmtdTestHelper;
}

// 节点号索引包含内部状态的节点包装，生成响应时取出协议部分。
using NodeMap = robin_hood::unordered_map<flat::NodeId, NodeInfoWrapper>;
// 同一链表按版本有序保存，便于按指定版本查找或从末尾取最新版。
using ChainTableVersionMap = std::map<flat::ChainTableVersion, flat::ChainTable>;
// 外层按链表编号隔离各自的版本历史。
using ChainTableMap = robin_hood::unordered_map<flat::ChainTableId, ChainTableVersionMap>;
// chains and targets use immer::map for O(1) copy with structural sharing.
// 链号映射到带版本和有序成员的链定义。
using ChainMap = immer::map<flat::ChainId, flat::ChainInfo>;
// 目标号映射到含内部持久化进度的目标，供心跳和链更新器共同读取。
using TargetMap = immer::map<flat::TargetId, TargetInfo>;
// 按映射编号保存复制链与纠删码之间的映射信息。
using CrEcMappingMap = robin_hood::unordered_map<flat::CrEcMappingId, flat::CrEcMappingInfo>;
// 记录每条链进入启动保护期的单调时刻，供后台检查是否到期。
using NewBornChains = robin_hood::unordered_map<flat::ChainId, SteadyTime>;
// 按目标号保存尚未纳入正式目标表的心跳记录，供孤立目标查询。
using OrphanTargetsByTargetId = robin_hood::unordered_map<flat::TargetId, flat::TargetInfo>;
// 保存各节点上次合并冷数据后留下的孤立目标号，心跳快路径不刷新此表。
using OrphanTargetsByNodeId = robin_hood::unordered_map<flat::NodeId, robin_hood::unordered_set<flat::TargetId>>;

// 管理节点的内存路由随 MgmtdData 发布，写方持 writerMu_ 改副本，读方持有旧快照即可继续读。
struct RoutingInfo {
  // 新建路由时分配空节点表，使只读访问始终可解引用。
  RoutingInfo();

  // 尚未提升版本的变更由后台合并处理，内存版本推进时清除此标记。
  bool routingInfoChanged = false;                  // periodicly promote routingInfoVersion
  // 请求版本相同就返回空响应，零版本请求全量路由，仍可复用足够新的同版缓存。
  flat::RoutingInfoVersion routingInfoVersion{1};   // ensure version 0 is less than any valid version
  // 对外路由保留各链表的版本历史，复制管理数据时按值复制。
  ChainTableMap chainTables;                        // persistent (small, not COW)
  // 复制链与纠删码的映射随路由一起下发。
  CrEcMappingMap crEcMappings;                      // persistent (small, not COW)
  // 在保护期内跳过自动改链，给存储节点留出重新上报状态的时间。
  NewBornChains newBornChains;                      // temporal
  // ListOrphanTargets 从这里取详情，构造客户端路由时只遍历正式目标表。
  OrphanTargetsByTargetId orphanTargetsByTargetId;  // temporal
  // 心跳按节点清理旧记录，避免扫描全部孤立目标。
  OrphanTargetsByNodeId orphanTargetsByNodeId;      // temporal

  // ---- nodeMap: shared_ptr COW (small, ~1000 entries) ----
  // 返回当前快照借出的节点表，调用者需保持快照存活。
  const NodeMap &nodeMap() const { return *nodeMap_; }
  // 写方通过此入口取得独立节点表，避免改到读者持有的历史版本。
  NodeMap &mutableNodeMap() {
    // 只有仍与其他快照共用节点表才承担整表复制成本。
    cowIfShared(nodeMap_);
    // 后续修改直接作用于本次待发布的节点表。
    return *nodeMap_;
  }

  // ---- chains/targets: immer::map (structural sharing, O(log N) update) ----
  // 借出有序成员所在的链映射，查找失败可由上层按请求语义处理。
  const ChainMap &chains() const { return chains_; }
  // FORCE_REMOVE 只移除链成员，保留在此表的目标仍可由 FORCE_ADD 接回。
  const TargetMap &getTargets() const { return targets_; }

  // 批量应用已提交的链定义，并把每个成员的公开状态同步到目标表。
  void applyChainTargetChanges(core::ServiceOperation &ctx, const std::vector<flat::ChainInfo> &changedChains);

  // 按来源节点合并存储心跳，依据配置过滤旧版本并重建该节点的孤立目标集合。
  void localUpdateTargets(flat::NodeId nodeId,
                          const std::vector<flat::LocalTargetInfo> &targets,
                          const MgmtdConfig &config);

  // 只替换已存在的链定义，增删成员对应的目标表操作由调用方另行完成。
  void updateChain(flat::ChainId cid, const flat::ChainInfo &chain);
  // 要求链号已验证存在，返回值借用当前链映射中的记录。
  const flat::ChainInfo &getChain(flat::ChainId cid) const;

  // 同时登记新链和全体成员，并为该链开启启动保护期。
  void insertNewChain(const flat::ChainInfo &chain);

  // 新增单个正式目标并清除孤立记录，链成员列表须由上层更新。
  void insertNewTarget(flat::ChainId cid, const flat::ChainTargetInfo &cti);

  // 删除前要求目标已公开离线且指定链已不再引用它。
  void removeTarget(flat::ChainId cid, flat::TargetId tid);

  // 返回值区分实际写入和无需更新，目标不存在时返回错误。
  Result<bool> disableTarget(flat::TargetId tid, UtcTime timestamp);

  // 回调只操作临时目标副本，返回后统一替换映射中的旧值。
  template <typename Fn>
  void updateTarget(flat::TargetId tid, Fn &&func) {
    // 在当前待发布版本中定位记录，避免把缺失目标隐式补成默认值。
    auto *p = targets_.find(tid);
    // 缺失说明调用方所依据的链成员与目标表不符，触发调试致命诊断。
    XLOGF_IF(DFATAL, !p, "tid = {}", tid);
    // 诊断后若继续执行，缺失目标也不会进入回调。
    if (p) {
      // 先复制以隔离共享旧映射的读者。
      auto copy = *p;
      // 同步执行修改，回调不可在返回后继续使用该局部引用。
      func(copy);
      // 保留其余目标的共享结构，将新映射根放回当前路由副本。
      targets_ = std::move(targets_).set(tid, std::move(copy));
    }
  }

  // 按编号直接新增或覆盖完整记录，不检查链归属。
  void setTarget(flat::TargetId tid, TargetInfo ti) { targets_ = std::move(targets_).set(tid, std::move(ti)); }

  // 只删除目标索引项，不执行 removeTarget 的离线和成员校验。
  void eraseTarget(flat::TargetId tid) { targets_ = std::move(targets_).erase(tid); }

  // RemoveChain 已检查成员列表为空，此处只删除链定义。
  void eraseChain(flat::ChainId cid) { chains_ = std::move(chains_).erase(cid); }

  // 注册新的映射编号，重复编号会触发致命检查。
  void insertNewCrEcMapping(const flat::CrEcMappingInfo &mapping);

  // 接任主节点时重建路由，采用接任流程已提交的新版本，孤立目标等待心跳重新上报。
  void reset(flat::RoutingInfoVersion routingInfoVersion,
             NodeMap allNodes,
             ChainTableMap allChainTables,
             ChainMap allChains,
             TargetMap allTargets,
             CrEcMappingMap allCrEcMappings);

 private:
  // 在外层写锁保护下按共享计数分离待写对象，引用计数本身不串行化写入。
  template <typename T>
  static void cowIfShared(std::shared_ptr<T> &ptr) {
    // 其他快照仍持有同一对象时不能原地修改。
    if (ptr.use_count() > 1) {
      // 只让当前副本指向新对象，旧快照继续持有原对象。
      ptr = std::make_shared<T>(*ptr);
    }
  }

  // 目标转为正式成员时同时清除目标详情和节点反向索引。
  void eraseOrphanTarget(flat::TargetId tid);

  // 多个管理快照可共享节点表，首次写入经 mutableNodeMap 分离。
  std::shared_ptr<NodeMap> nodeMap_;  // COW via shared_ptr (small, ~1000 entries)
  // 链修改后替换映射根，旧快照仍能沿原根读取旧成员顺序。
  ChainMap chains_;                   // immer::map (structural sharing)
  // 目标表独立于链表，变更公开状态时必须显式同步两处。
  TargetMap targets_;                 // immer::map (structural sharing)

  friend class testing::MgmtdTestHelper;
};

}  // namespace hf3fs::mgmtd
