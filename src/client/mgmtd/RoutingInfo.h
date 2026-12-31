#pragma once

#include "ServiceInfo.h"
#include "common/utils/Selector.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::client {

// 把管理服务返回的路由表与本地刷新时刻封装在一起，调用方可持有同一份快照完成多次查询。
class RoutingInfo {
 public:
  // 默认对象没有底层路由，单项查询返回空值，批量筛选返回空列表。
  RoutingInfo() = default;
  // 用收到或沿用的路由表和本次刷新时刻构造待发布的快照。
  RoutingInfo(std::shared_ptr<flat::RoutingInfo> info, SteadyTime refreshTime);

  // 借用内部共享指针以直接访问版本和各表，若要跨越包装对象的生命周期需复制指针。
  const auto &raw() const { return info_; }

  // 空应答复用旧表时也会记录新时刻，引导期新表被丢弃时则连包装对象和时刻都保持不变。
  SteadyTime lastRefreshTime() const { return lastRefreshTime_; }

  // 用实际链编号查链及其目标序列，缺失时由存储客户端判为路由错误。
  std::optional<flat::ChainInfo> getChain(flat::ChainId id) const;
  // 按文件布局中的链引用查链，表版本或索引无法解析时返回空值。
  std::optional<flat::ChainInfo> getChain(flat::ChainRef ref) const;
  // 按目标编号取状态和归属信息，命中并不保证目标当前可以服务。
  std::optional<flat::TargetInfo> getTarget(flat::TargetId id) const;
  // 按节点编号取节点副本，调用方仍需核验节点类型及所需服务地址。
  std::optional<flat::NodeInfo> getNode(flat::NodeId id) const;
  // 按映射编号查复制链表与纠删码链表的对应关系及编码参数。
  std::optional<flat::CrEcMappingInfo> getCrEcMapping(flat::CrEcMappingId id) const;

  // 让调用方组合节点类型和状态等条件，只收集谓词接受的节点副本。
  template <UnaryPredicate<flat::NodeInfo> NodeSelector>
  std::vector<flat::NodeInfo> getNodeBy(const NodeSelector &selector) const {
    // 结果独立持有节点，调用方可在路由切换后继续使用。
    std::vector<flat::NodeInfo> res;
    // 没有底层快照时跳过遍历，与没有节点符合条件时一样返回空列表。
    if (info_) {
      // 遍历快照的节点哈希表，不按节点编号排序。
      for ([[maybe_unused]] const auto &[id, info] : info_->nodes) {
        // 将完整节点交给筛选器，例如元数据选址只保留活跃的元数据节点。
        if (selector(info)) res.push_back(info);
      }
    }
    // 元数据客户端已有候选时，若这里筛不出活跃元数据节点，ServerList 会保留旧列表及其路由。
    return res;
  }

  // 先按节点过滤，再在每个入选节点上按服务名聚合地址并应用服务条件。
  template <UnaryPredicate<flat::NodeInfo> NodeSelector, UnaryPredicate<ServiceInfo> ServiceSelector>
  std::vector<ServiceInfo> getServiceBy(const NodeSelector &nodeSelector,
                                        const ServiceSelector &serviceSelector) const {
    // 同名服务分属不同节点时保留多条记录，便于追溯端点来源。
    std::vector<ServiceInfo> res;
    // 未装入路由时两个筛选器都不会执行。
    if (info_) {
      // 逐节点展开服务，聚合范围只覆盖当前节点的服务组。
      for ([[maybe_unused]] const auto &[id, node] : info_->nodes) {
        // 先排除类型或状态不满足调用方条件的节点，避免为其构造地址表。
        if (nodeSelector(node)) {
          // 同名服务按组顺序追加端点，不去重也不按远端子网过滤，即使没有端点也会保留服务名。
          auto smap = node.getAllServices();
          // 每轮取一个服务名和它在本节点的完整地址列表。
          for (auto &[si, addrVec] : smap) {
            // 每个服务单独构造结果，服务表未提供的数字编号沿用零值。
            ServiceInfo info;
            // 用服务组声明的名称供后续谓词匹配具体 RPC 服务。
            info.name = si;
            // 记录发布地址的应用节点编号，以区分多个节点上的同名服务。
            info.nodeId = node.app.nodeId;
            // 保留快照中的节点状态，服务筛选器也能据此判断。
            info.nodeStatus = node.status;
            // 接管临时聚合表中的端点列表，原始路由内的服务组仍可供其他查询使用。
            info.endpoints = std::move(addrVec);

            // 等名称、来源和端点都填好后再判定是否保留该服务。
            if (serviceSelector(info)) {
              // 把通过筛选的记录及地址移入结果，未通过的记录随本轮结束释放。
              res.push_back(std::move(info));
            }
          }
        }
      }
    }
    // 元数据服务端从活跃节点的 MetaSerde 端点提取非零 IP，去重后用于 root 访问策略。
    return res;
  }

 private:
  // 共享持有协议层路由表，版本未变时多个刷新时刻的包装对象可以复用同一张表。
  std::shared_ptr<flat::RoutingInfo> info_;
  // 记录本地单调时钟读数，与管理端缓存的构建时间分开。
  SteadyTime lastRefreshTime_;
};

// 对没有任何目标处于 SERVING 状态的链发出告警，调用方须传入非空包装对象。
void logUnavailableChains(std::shared_ptr<RoutingInfo> routingInfo);
}  // namespace hf3fs::client
