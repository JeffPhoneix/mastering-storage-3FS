#include "RoutingInfo.h"

#include <folly/logging/xlog.h>

namespace hf3fs::flat {
// 在本次快照内选择链表版本，既不向管理服务补查，也不改动版本集合。
const ChainTable *RoutingInfo::getChainTable(ChainTableId tableId, ChainTableVersion tableVersion) const {
  // 版本号只在各自的链表内有意义，先按表号找到版本集合。
  auto tit = chainTables.find(tableId);
  // 表号未登记时，即使请求最新版也无表可选。
  if (tit == chainTables.end()) return nullptr;
  // 版本集合为空时不能对 end() 做递减操作。
  if (tit->second.empty()) return nullptr;
  // tv == 0 means latest version
  // 指定版本时精确查找，零版本则从有序映射末尾回退到最大版本号。
  auto vit = tableVersion != 0 ? tit->second.find(tableVersion) : (--tit->second.end());
  // 旧布局指定的版本缺失时不回退到最新版，否则相同位置可能指向另一条链。
  if (vit == tit->second.end()) return nullptr;
  // 返回所选版本的原表地址，调用方使用期间需保持该记录有效。
  return &vit->second;
}

// 可写快照与只读快照共用同一套版本选择规则。
ChainTable *RoutingInfo::getChainTable(ChainTableId tableId, ChainTableVersion tableVersion) {
  // 通过只读视图选择常量重载，避免重入本函数。
  const auto *self = this;
  // 零版本选中的也是快照中已有的表，修改它会影响同一快照内后续的索引解析。
  auto *res = self->getChainTable(tableId, tableVersion);
  // 原对象可写，命中时恢复表记录的可写性，未命中仍返回空指针。
  return const_cast<ChainTable *>(res);
}

// 把文件布局为一个块选出的引用转换为存储请求使用的链号。
std::optional<ChainId> RoutingInfo::getChainId(ChainRef ref) const {
  // 布局已用条带槽位取出了 index，这里还需区分链号与表内位置。
  auto [tid, tv, index] = ref.decode();

  // 只有表号与版本同时为零才使用直接链号，这条路径不检查表内位置。
  if (tid == 0 && tv == 0) {
    // 将位置转成 32 位链号，超出范围的高位会丢失，零号也会作为有值的结果返回。
    return ChainId(index);
  }

  // 表号为零但版本非零仍要查零号表，表号非零而版本为零则选该表的最新版。
  const auto *table = getChainTable(tid, tv);
  // 缺表或缺版本时无法解释位置，文件层据此返回路由未就绪。
  if (!table) return std::nullopt;

  // 表位置从一开始，先拒绝零可避免无符号减一回绕。
  if (index == 0) return std::nullopt;
  // 先转成零基下标再按表长循环，取模依赖 SetChainTable 拒绝空链号列表。
  index = (index - 1) % table->chains.size();
  // 取出该位置存放的真实链号，此步无需读取成员或判断是否有目标正在服务。
  return table->chains[index];
}

// 用已解析的链号读取当前链配置，不再经过链表版本选择。
const ChainInfo *RoutingInfo::getChain(ChainId id) const {
  // 查找实际链号对应的记录，链自身的版本不参与哈希定位。
  auto it = chains.find(id);
  // 命中即返回成员列表所在的记录，即使当前没有可服务成员。
  if (it != chains.end()) return &it->second;
  // 客户端包装层把空指针转为空值，存储客户端的 getChainInfo 据此返回 kRoutingError。
  return nullptr;
}

// 按实际链号借用可写记录，查询本身不推进链版本。
ChainInfo *RoutingInfo::getChain(ChainId id) {
  // 复用只读查询，未知链号仍返回空指针。
  const auto *self = this;
  auto *res = self->getChain(id);
  return const_cast<ChainInfo *>(res);
}

// 在同一快照中完成布局引用到链成员的两步查询。
const ChainInfo *RoutingInfo::getChain(ChainRef ref) const {
  // 先确定链号，直接引用和查表引用在此汇合。
  auto cid = getChainId(ref);
  // 解析失败或链不存在都返回空指针，元数据服务校验非空布局时将其视为 kInvalidFileLayout。
  return cid ? getChain(*cid) : nullptr;
}

// 通过布局引用访问可写链记录，所选链表的槽位保持不变。
ChainInfo *RoutingInfo::getChain(ChainRef ref) {
  // 复用只读查询，多个引用解析到同一链号时取得同一条记录。
  const auto *self = this;
  auto *res = self->getChain(ref);
  return const_cast<ChainInfo *>(res);
}

// 根据宿主编号查节点详情，服务类型和可用性留给选路方判断。
const NodeInfo *RoutingInfo::getNode(NodeId id) const {
  // 只在本快照的节点表中匹配编号，不从目标表推断节点信息。
  auto it = nodes.find(id);
  // 返回节点原记录，存储客户端还会核对其中的应用节点编号。
  if (it != nodes.end()) return &it->second;
  // 找不到宿主时无法继续解析服务地址，向调用者返回空指针。
  return nullptr;
}

// 按节点编号开放本地快照中已有的节点信息。
NodeInfo *RoutingInfo::getNode(NodeId id) {
  // 借用只读查询命中的记录，节点表仍归原快照所有。
  const auto *self = this;
  auto *res = self->getNode(id);
  return const_cast<NodeInfo *>(res);
}

// 由链内的目标编号追到记录宿主位置和启停状态的目标表。
const TargetInfo *RoutingInfo::getTarget(TargetId id) const {
  // 使用目标编号查找，成员在链中的排列位置不影响这次定位。
  auto it = targets.find(id);
  // 命中仅表明有目标记录，调用方还需确认宿主编号和服务状态。
  if (it != targets.end()) return &it->second;
  // 目标缺失时不能用默认节点代替，交给上层报告路由错误。
  return nullptr;
}

// 按编号借用可写目标详情，不修改链内的成员列表。
TargetInfo *RoutingInfo::getTarget(TargetId id) {
  // 直接查目标表，无需先知道所属链或宿主节点。
  const auto *self = this;
  auto *res = self->getTarget(id);
  return const_cast<TargetInfo *>(res);
}

// 为重同步等操作按映射编号查找两侧链表的关联配置。
const CrEcMappingInfo *RoutingInfo::getCrEcMapping(CrEcMappingId id) const {
  // 映射编号独立于两侧表号，必须在映射集合中查询。
  auto it = crEcMappings.find(id);
  // 命中时返回分组参数及表版本，实际链号还要到对应版本的链表中读取。
  if (it != crEcMappings.end()) return &it->second;
  // 未配置该映射时返回空指针，不能仅凭链号推断对应的纠删码组。
  return nullptr;
}

// 可写入口只定位已有映射，不执行管理端对两表分组的校验。
CrEcMappingInfo *RoutingInfo::getCrEcMapping(CrEcMappingId id) {
  // 沿用只读查询的缺失处理，不为未知编号创建默认映射。
  const auto *self = this;
  auto *res = self->getCrEcMapping(id);
  return const_cast<CrEcMappingInfo *>(res);
}

}  // namespace hf3fs::flat
