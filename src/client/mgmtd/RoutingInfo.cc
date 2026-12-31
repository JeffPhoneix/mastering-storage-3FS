#include "RoutingInfo.h"

#include <folly/Random.h>

#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::client {
// 刷新路径为本轮结果创建包装对象，底层表可以是新响应，也可以沿用上次快照。
RoutingInfo::RoutingInfo(std::shared_ptr<flat::RoutingInfo> info, SteadyTime refreshTime)
    // 接管共享指针以延长整张路由表的寿命，避免逐表复制。
    : info_(std::move(info)),
      // 保存调用方在发布前采集的单调时刻，不根据路由版本推算时间。
      lastRefreshTime_(refreshTime) {}

// 已知链编号时直接查询链表项，无须展开文件布局中的引用。
std::optional<flat::ChainInfo> RoutingInfo::getChain(flat::ChainId id) const {
  // 先确认底层快照存在，再按链编号在该快照的链集合中查找。
  if (auto *c = info_ ? info_->getChain(id) : nullptr) {
    // 复制链信息和目标序列，避免把指向快照内部的指针交给调用方。
    return *c;
  }
  // 缺少快照或链记录时返回空值，存储客户端据此报告路由错误。
  return std::nullopt;
}

// 按布局给出的链引用查链，供元数据服务校验布局中的每个索引。
std::optional<flat::ChainInfo> RoutingInfo::getChain(flat::ChainRef ref) const {
  // 表号和版本均为零时索引就是链号，否则在非空链表中从一开始循环索引，版本零选最新表。
  if (auto *c = info_ ? info_->getChain(ref) : nullptr) {
    // 返回解析出的链副本，布局校验还会拒绝目标列表为空的链。
    return *c;
  }
  // 无快照、缺表、表内索引为零或最终缺链时，布局校验可据此拒绝该引用。
  return std::nullopt;
}

// 按目标编号查询独立目标记录，供存储客户端检查目标归属与状态。
std::optional<flat::TargetInfo> RoutingInfo::getTarget(flat::TargetId id) const {
  // 从当前快照的目标表取记录，尚无快照时不解引用空指针。
  if (auto *t = info_ ? info_->getTarget(id) : nullptr) {
    // 复制目标状态以及可选的节点编号和磁盘下标，保留归属尚未确定的情况。
    return *t;
  }
  // 缺少记录时不构造默认目标，避免把路由缺失当成某种目标状态。
  return std::nullopt;
}

// 查询承载服务的节点，不在这里限定节点必须属于存储角色。
std::optional<flat::NodeInfo> RoutingInfo::getNode(flat::NodeId id) const {
  // 仅在有路由表时按节点编号定位记录，缺失时底层返回空指针。
  if (auto *n = info_ ? info_->getNode(id) : nullptr) {
    // 复制节点应用信息和服务组，供调用方按协议类型提取地址。
    return *n;
  }
  // 返回空值让调用方识别节点不存在，避免使用默认节点参与选址。
  return std::nullopt;
}

// 按映射编号查询复制布局到纠删码布局的转换参数。
std::optional<flat::CrEcMappingInfo> RoutingInfo::getCrEcMapping(flat::CrEcMappingId id) const {
  // 仅查本次快照中的映射表，不从两张链表的内容猜测映射。
  if (auto *n = info_ ? info_->getCrEcMapping(id) : nullptr) {
    // 将链表编号、版本及编码参数一起复制给映射查询方。
    return *n;
  }
  // 没有快照或指定映射时返回空值，调用方需先判断映射是否存在。
  return std::nullopt;
}

// 在同一份快照上逐链诊断可用性，只记录告警，不修改目标状态。
void logUnavailableChains(std::shared_ptr<RoutingInfo> routingInfo) {
  // 空包装指针会触发诊断，随后仍有解引用，因此调用方必须保证指针有效。
  XLOGF_IF(DFATAL, !routingInfo, "empty routinginfo");
  // 借用包装对象持有的底层表，底层为空时无需扫描。
  if (const auto &raw = routingInfo->raw(); raw) {
    // 引导期只多打一条告警，尽管日志写着跳过，控制流仍会进入下面的循环。
    if (raw->bootstrapping) {
      XLOGF(WARN, "Skip log unavailable chains since mgmtd is bootstrapping");
    }
    // 逐链检查该链目标列表中的公开状态，不另查全局目标表。
    for (const auto &[cid, ci] : raw->chains) {
      // 找到首个正在服务的目标即可停止本链搜索。
      auto it = std::find_if(ci.targets.begin(), ci.targets.end(), [](const auto &cti) {
        // 只有公开状态为 SERVING 才能消除这条链的不可用告警。
        return cti.publicState == flat::PublicTargetState::SERVING;
      });
      // 搜索到末尾仍未命中就记录版本和链详情，空目标列表也会触发。
      if (it == ci.targets.end()) {
        XLOGF(WARN,
              "Found unavailable chain in new RoutingInfo {}: {}",
              raw->routingInfoVersion,
              serde::toJsonString(ci));
      }
    }
  }
}
}  // namespace hf3fs::client
