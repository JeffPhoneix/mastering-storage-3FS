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
  // 无底层表或查无此链都返回空值，存储客户端在已有底层表的前提下将缺链报为 kRoutingError。
  return std::nullopt;
}

// 按布局给出的链引用查链，供元数据服务校验布局中的每个索引。
std::optional<flat::ChainInfo> RoutingInfo::getChain(flat::ChainRef ref) const {
  // 表号和版本均为零时直接把索引当链号，绕过表内的零索引检查。
  // 查表时版本零选最新版，非零版本须精确命中，正索引从一开始按表长循环。
  if (auto *c = info_ ? info_->getChain(ref) : nullptr) {
    // 布局校验还会拒绝目标列表为空的链，但不要求其中已有目标处于 SERVING 状态。
    return *c;
  }
  // 包装对象内无底层表、引用解析失败或查无此链时，checkLayoutValid 都将空值转为 kInvalidFileLayout。
  return std::nullopt;
}

// 按目标编号查询独立目标记录，供存储客户端检查目标归属与状态。
std::optional<flat::TargetInfo> RoutingInfo::getTarget(flat::TargetId id) const {
  // 从当前快照的目标表取记录，尚无快照时不解引用空指针。
  if (auto *t = info_ ? info_->getTarget(id) : nullptr) {
    // 存储客户端即使跳过 SERVING 检查，也仍要求目标编号匹配且所属节点编号存在。
    return *t;
  }
  // getTargetInfo 将缺项报为 kRoutingError，将未通过服务状态检查报为 kTargetUnavailable。
  return std::nullopt;
}

// 查询承载服务的节点，不在这里限定节点必须属于存储角色。
std::optional<flat::NodeInfo> RoutingInfo::getNode(flat::NodeId id) const {
  // 仅在有路由表时按节点编号定位记录，缺失时底层返回空指针。
  if (auto *n = info_ ? info_->getNode(id) : nullptr) {
    // 存储客户端用副本中的应用编号核对查找键，再检查节点类型是否为 STORAGE。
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
  // EC 重同步协调器在 ownsChain 中发现映射缺失时返回假，不再认领该链。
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
