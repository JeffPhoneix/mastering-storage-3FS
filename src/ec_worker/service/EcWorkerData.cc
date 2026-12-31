#include "EcWorkerData.h"

#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::ec_worker::server {

// 重置这份工作数据的恢复进度，目标编号和健康检查记录保持原值。
void EcWorkerChainData::clear() {
  // 让下一次状态分派回到链健康检查。
  state = ChainResyncState::NORMAL;
  // 丢弃上次恢复尚未遍历完的 CR 链，下一次创建目标时重新填充。
  reconstructRemainChains.clear();
}

// 调用方须排除并发写入，此处只通过原子指针同步快照读者。
void EcWorkerChainState::clear() {
  // 先在写侧完成两项重置，读者此时仍可使用旧快照。
  mutableData.clear();
  // 复制整份状态后以 release 发布，与读侧 acquire 配对，避免读到只重置了一半的进度。
  sharedData.store(std::make_shared<const EcWorkerChainData>(mutableData), std::memory_order_release);
}

// 按原 EC 链编号取共享状态，查找本身不修改并发哈希表。
std::shared_ptr<EcWorkerChainState> EcWorkerState::getChain(flat::ChainId chainId) const {
  // 只查询本进程已登记的链，不在此处访问持久化记录。
  auto it = chainStates.find(chainId);
  // 命中时复用写侧发布快照所用的同一对象。
  if (it != chainStates.end()) {
    // 复制共享指针，使调用者可在迭代器销毁后继续持有该对象。
    return it->second;
  } else {
    // 未命中时临时提供 NORMAL 快照，对这个临时对象的修改不会进入表中。
    return std::make_shared<EcWorkerChainState>();
  }
}

// 供 withMutableData 在写入前登记链，避免只更新临时返回值。
void EcWorkerState::ensureChainExist(flat::ChainId chainId) {
  // 先查询已有表项，常规进度更新可复用原状态。
  auto it = chainStates.find(chainId);
  // 仅缺失时才分配写侧数据和初始快照。
  if (it == chainStates.end()) {
    // 按键插入，若已有同键项则不覆盖其已发布的恢复进度。
    chainStates.insert(chainId, std::make_shared<EcWorkerChainState>());
  }
}

// 删除映射后新查询会得到默认状态，直到写侧再次登记该链。
void EcWorkerState::clearChain(flat::ChainId chainId) { chainStates.erase(chainId); }

// 新表项和查询未命中时的临时对象共用这条初始化路径。
EcWorkerChainState::EcWorkerChainState()
    // 独立构造不可变的默认数据，后续对可写副本的修改需再次发布才可见。
    : sharedData(std::make_shared<const EcWorkerChainData>()) {}

}  // namespace hf3fs::ec_worker::server