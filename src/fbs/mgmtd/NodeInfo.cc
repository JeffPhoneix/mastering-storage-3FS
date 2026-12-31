#include "NodeInfo.h"

namespace hf3fs::flat {
// 在本节点的所有服务组中查找指定服务，调用方可以进一步限定地址类型。
std::vector<net::Address> NodeInfo::extractAddresses(const String &serviceName,
                                                     std::optional<net::Address::Type> addressType) const {
  // 按服务名和地址类型汇总后，若 IB 管理器已初始化且配置了远端子网，零命中会清空候选。
  return flat::extractAddresses(app.serviceGroups, serviceName, addressType);
}

// RoutingInfo::getServiceBy 先筛选节点，再用这张表为每个入选节点分别构造服务信息。
std::map<String, std::vector<net::Address>> NodeInfo::getAllServices() const {
  // 每个服务名对应一个独立的地址列表，跨组同名服务合并在同一项。
  std::map<String, std::vector<net::Address>> res;
  // 按节点公布的顺序遍历各组，保留端点在不同组间的先后次序。
  for (const auto &group : app.serviceGroups) {
    // 同组服务共享全部端点，因此每个服务名都要接收这组地址。
    for (const auto &service : group.services) {
      // 首次遇到该名称时创建空列表，即使组内没有端点也保留服务名。
      auto &v = res[service];
      // 追加整组原始地址，既不去重也不执行按服务查询时的子网过滤。
      v.insert(v.end(), group.endpoints.begin(), group.endpoints.end());
    }
  }
  // 返回独立的映射，调用者可将各地址列表移入服务信息。
  return res;
}
}  // namespace hf3fs::flat
