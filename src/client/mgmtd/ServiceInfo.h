#pragma once

#include "common/app/AppInfo.h"
#include "common/utils/Selector.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::client {
// 表示一个节点上按服务名汇总的访问端点，供路由查询的第二层筛选器使用。
struct ServiceInfo {
  // 元数据服务端按服务名选出 MetaSerde，排除同一节点上仅供其他服务使用的端点。
  String name;
  // 数字服务编号默认是零，路由按名称汇总服务时不会填充该字段。
  uint16_t id{0};
  // 默认尚未关联节点，展开服务时填入发布该服务的应用节点编号。
  flat::NodeId nodeId{0};
  // 初始状态为心跳连接中，交给服务筛选器前会覆盖为路由记录中的状态。
  flat::NodeStatus nodeStatus{flat::NodeStatus::HEARTBEAT_CONNECTING};
  // 汇集本节点声明该服务的各组端点，可能混有多种网络类型，服务名存在也可能没有地址。
  std::vector<net::Address> endpoints;

  // 按指定的网络地址类型提取端点，保留原列表供其他类型的查询复用。
  std::vector<net::Address> filterAddress(net::Address::Type type) const {
    // 单独收集匹配地址，空端点列表无需特殊处理。
    std::vector<net::Address> addresses;
    // 遍历全部端点并按原顺序追加匹配项，重复地址也会保留。
    std::copy_if(endpoints.begin(), endpoints.end(), std::back_inserter(addresses), [&](const auto &addr) {
      // 只比较地址类型，不探测端点能否建立连接。
      return addr.type == type;
    });
    // 没有对应类型时返回空列表，不自动改用其他网络。
    return addresses;
  }

  // 允许路由查询先创建空记录，再逐项填入节点和服务信息。
  ServiceInfo() = default;
};
}  // namespace hf3fs::client
