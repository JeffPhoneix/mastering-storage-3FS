#include "RoutingInfo.h"

#include <folly/logging/xlog.h>

namespace hf3fs::flat {
// 在本次快照内选择链表版本，既不向管理服务补查，也不改动版本集合。
const ChainTable *RoutingInfo::getChainTable(ChainTableId tableId, ChainTableVersion tableVersion) const {
  // 先按表号限定查找范围，不同表的同名版本不能互换。
  auto tit = chainTables.find(tableId);
  // 表号未登记时直接报告缺失，避免查询顺带插入空版本集合。
  if (tit == chainTables.end()) return nullptr;
  // 即使表号存在，也必须至少有一个版本才能从末尾回退取值。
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
  // 保留调用方指定的表号和版本，包括请求最新版的零值。
  auto *res = self->getChainTable(tableId, tableVersion);
  // 原对象可写，命中时恢复表记录的可写性，未命中仍返回空指针。
  return const_cast<ChainTable *>(res);
}

// 把文件布局为一个块选出的引用转换为存储请求使用的链号。
std::optional<ChainId> RoutingInfo::getChainId(ChainRef ref) const {
  // 先保留原始位置，是否需要换算下标取决于表号和版本的组合。
  auto [tid, tv, index] = ref.decode();

  // 只有表号与版本同时为零才使用直接链号，这条路径不检查表内位置。
  if (tid == 0 && tv == 0) {
    // 将位置转成 32 位链号，超出范围的高位会丢失，零号也会作为有值的结果返回。
    return ChainId(index);
  }

  // 普通引用在指定表内选版本，版本为零时由当前快照决定使用哪一版。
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
  // 链号未登记时向上层报告缺失，由存储客户端决定如何处理路由错误。
  return nullptr;
}

// 按实际链号借用可写记录，查询本身不推进链版本。
ChainInfo *RoutingInfo::getChain(ChainId id) {
  // 选用只读入口，避免在可写映射上用下标插入未知链号。
  const auto *self = this;
  // 按编号查询，绕过文件布局的引用解析。
  auto *res = self->getChain(id);
  // 向调用者交还原链记录的可写地址或空指针。
  return const_cast<ChainInfo *>(res);
}

// 在同一快照中完成布局引用到链成员的两步查询。
const ChainInfo *RoutingInfo::getChain(ChainRef ref) const {
  // 先确定链号，直接引用和查表引用在此汇合。
  auto cid = getChainId(ref);
  // 只有解析成功才继续查链，任一步缺失都向调用方返回空指针。
  return cid ? getChain(*cid) : nullptr;
}

// 通过布局引用访问可写链记录，所选链表的槽位保持不变。
ChainInfo *RoutingInfo::getChain(ChainRef ref) {
  // 切换到只读视图以复用两步查询的失败处理。
  const auto *self = this;
  // 传入完整引用，保留指定表版本对位置解析的约束。
  auto *res = self->getChain(ref);
  // 恢复命中链记录的可写性，不为失效引用创建链。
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
  // 限定到只读重载，避免同参数的可写入口递归调用自身。
  const auto *self = this;
  // 沿用节点表的缺失语义，未命中时不会登记节点。
  auto *res = self->getNode(id);
  // 返回可写地址，节点记录的生命周期仍由快照管理。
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
  // 通过只读快照视图选择无插入副作用的查询入口。
  const auto *self = this;
  // 查找目标本身，无需先知道所属链或宿主节点。
  auto *res = self->getTarget(id);
  // 保留未命中的空指针，命中时允许调用方修改原目标记录。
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
  // 以只读视图复用按映射编号查询的实现。
  const auto *self = this;
  // 查询结果可能为空，此处不解引用缺失的映射。
  auto *res = self->getCrEcMapping(id);
  // 把记录地址交还给可写快照的调用方，映射缺失时仍为空。
  return const_cast<CrEcMappingInfo *>(res);
}

}  // namespace hf3fs::flat
