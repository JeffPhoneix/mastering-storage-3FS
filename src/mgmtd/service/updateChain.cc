#include "updateChain.h"

#include "common/utils/OptionalUtils.h"

namespace hf3fs::mgmtd {
namespace {
// 公开状态决定成员在链中的角色和输出位置。
using PS = enum flat::PublicTargetState;
// 本地状态来自目标观测，决定旧角色能否保留或晋升。
using LS = enum flat::LocalTargetState;
// 每个公开状态对应一个有序列表，追加顺序决定同组成员的先后。
using TargetsByPs = robin_hood::unordered_map<PS, std::vector<ChainTargetInfoEx>>;

// 将成员副本派入指定公开状态组，reason 仅用于说明发生变化的原因。
void dispatch(TargetsByPs &targetsByPs, ChainTargetInfoEx ti, PS ps, std::string_view reason) {
  // 仅在旧角色与目标角色不同的时候记录迁移及当时的本地观测。
  XLOGF_IF(INFO,
           ti.publicState != ps,
           "Dispatch {}({}-{}) to {}: {}",
           ti.targetId,
           magic_enum::enum_name(ti.publicState),
           magic_enum::enum_name(ti.localState),
           magic_enum::enum_name(ps),
           reason);
  // 修改副本的公开角色，保留目标号与本地状态。
  ti.publicState = ps;
  // 按处理顺序追加，使后续分支能看到已经选出的服务和同步成员。
  targetsByPs[ps].push_back(ti);
}
}  // namespace

// 后台重算先确定服务副本，再安排恢复队列，返回值由上层比较后决定是否提交。
std::vector<ChainTargetInfoEx> generateNewChain(const std::vector<ChainTargetInfoEx> &oldTargets) {
  // 分开存放原角色与候选角色，避免刚转组的成员又被当作旧成员处理。
  robin_hood::unordered_map<PS, std::vector<ChainTargetInfoEx>> oldTargetsByPs, newTargetsByPs;
  // 按旧链顺序遍历，使同一角色内部的优先级得以保留。
  for (const auto &ti : oldTargets) {
    // 用旧公开状态分组，本地状态留到各组的迁移规则中判断。
    oldTargetsByPs[ti.publicState].push_back(ti);
  }

  // 先检查原服务成员，后续同步安排依赖是否仍有服务来源。
  for (const auto &ti : oldTargetsByPs[PS::SERVING]) {
    // 原服务副本报告在线或已追平时均可继续服务。
    if (ti.localState == LS::ONLINE || ti.localState == LS::UPTODATE) {
      // 保留可用服务副本的相对次序。
      dispatch(newTargetsByPs, ti, PS::SERVING, "");
    // 首个不可用服务成员暂占恢复候选，最后还会检查是否已有服务副本。
    } else if (newTargetsByPs[PS::LASTSRV].empty()) {
      // If all SERVING offlined, only the first becomes LASTSRV.
      // NOTE: in such cases the whole chain has to wait the HEAD for recovering even
      //       when other replicas are complete.
      // 即使已有成员继续服务，也先保留这个候选，最后统一决定是否转为 OFFLINE。
      dispatch(newTargetsByPs, ti, PS::LASTSRV, "first SERVING");
    } else {
      // 后续失效成员不能再占用首个恢复候选的位置。
      dispatch(newTargetsByPs, ti, PS::OFFLINE, "following SERVINGs");
    }
  }

  // 按旧顺序检查上轮留下的恢复来源，关链后可能有多个。
  for (const auto &ti : oldTargetsByPs[PS::LASTSRV]) {
    // 只有尚无可服务成员时才允许旧 LASTSRV 恢复服务。
    if (newTargetsByPs[PS::SERVING].empty()) {
      // 恢复来源已在线或已追平时可直接接管服务。
      if (ti.localState == LS::ONLINE || ti.localState == LS::UPTODATE) {
        // 选中后后续 LASTSRV 将看到非空服务组。
        dispatch(newTargetsByPs, ti, PS::SERVING, "first LASTSRV");
      } else {
        // 尚不能接管时先保留恢复资格，待所有组处理完再决定是否撤销。
        dispatch(newTargetsByPs, ti, PS::LASTSRV, "following LASTSRVs");
      }
    } else {
      // 此时已有服务副本，旧恢复来源转离线并等待重新同步。
      dispatch(newTargetsByPs, ti, PS::OFFLINE, "Has SERVING");
    }
  }

  // 再看原同步目标，区分已经追平、仍在线和已不可用三种情况。
  for (const auto &ti : oldTargetsByPs[PS::SYNCING]) {
    // 只有同步成员报告 UPTODATE 才走这条完成路径。
    if (ti.localState == LS::UPTODATE) {
      // 即使原服务副本全部失效，已追平的同步副本也能接替，稍后会撤销暂留的 LASTSRV。
      dispatch(newTargetsByPs, ti, PS::SERVING, "");
    // 仅报告 ONLINE 说明仍需同步来源。
    } else if (ti.localState == LS::ONLINE) {
      // 检查前面各组是否已经选出服务成员。
      if (!newTargetsByPs[PS::SERVING].empty()) {
        // 有来源时维持同步角色，后面的等待者不能再占此位置。
        dispatch(newTargetsByPs, ti, PS::SYNCING, "Has SERVING");
      } else {
        // 失去来源时退回等待，避免安排没有服务前驱的同步。
        dispatch(newTargetsByPs, ti, PS::WAITING, "No SERVING");
      }
    } else {
      // 其他本地状态无法继续同步，标为公开离线。
      dispatch(newTargetsByPs, ti, PS::OFFLINE, "");
    }
  }

  // 先从旧等待队列选同步目标，优先级高于刚恢复的离线成员。
  for (const auto &ti : oldTargetsByPs[PS::WAITING]) {
    // 需同时有服务来源、无已选同步成员且本地为 ONLINE。
    if (!newTargetsByPs[PS::SERVING].empty() && newTargetsByPs[PS::SYNCING].empty() && ti.localState == LS::ONLINE) {
      // 首个满足条件的等待者进入同步组，后续成员会看到位置已占用。
      dispatch(newTargetsByPs, ti, PS::SYNCING, "Has SERVING && No SYNCING");
    // WAITING 报告 UPTODATE 仍留在等待组，既不直接服务，也不占用本轮同步位置。
    } else if (ti.localState == LS::ONLINE || ti.localState == LS::UPTODATE) {
      // 留在队列中等待后续重算。
      dispatch(newTargetsByPs, ti, PS::WAITING, "");
    } else {
      // 本地已不可用，移出等待队列。
      dispatch(newTargetsByPs, ti, PS::OFFLINE, "");
    }
  }

  // 最后才从旧离线成员中补选同步目标，已保留或新选出的 SYNCING 都占用这个位置。
  for (const auto &ti : oldTargetsByPs[PS::OFFLINE]) {
    // 已恢复在线且可从服务成员同步时才允许直接开始恢复。
    if (!newTargetsByPs[PS::SERVING].empty() && newTargetsByPs[PS::SYNCING].empty() && ti.localState == LS::ONLINE) {
      // 选入同步组后，本轮其余离线成员无法再通过同一条件。
      dispatch(newTargetsByPs, ti, PS::SYNCING, "Has SERVING && No SYNCING");
    // 本地可用但未进入同步组时，不能仅凭本地观测恢复公开服务。
    } else if (ti.localState == LS::ONLINE || ti.localState == LS::UPTODATE) {
      // 先排入等待组，下一轮按等待成员的规则处理。
      dispatch(newTargetsByPs, ti, PS::WAITING, "");
    } else {
      // 尚无可用的本地观测，保持离线。
      dispatch(newTargetsByPs, ti, PS::OFFLINE, "");
    }
  }

  // 同步完成等后续步骤也可能补出服务成员，因此到这里才清理恢复候选。
  if (!newTargetsByPs[PS::SERVING].empty()) {
    // 遍历本轮暂留的所有 LASTSRV，包括先前失效的服务成员。
    for (auto &ti : newTargetsByPs[PS::LASTSRV]) {
      // 逐个转入离线组，避免链上同时出现服务成员和恢复来源。
      dispatch(newTargetsByPs, std::move(ti), PS::OFFLINE, "Has SERVING");
    }
    // 清空已移走的候选，拼接结果时不能再次加入这些目标。
    newTargetsByPs[PS::LASTSRV].clear();
  }

  // 将按角色分散的成员重新组织为一条有序链。
  std::vector<ChainTargetInfoEx> newTargets;
  // 固定角色顺序使服务成员在前，同步成员紧随其后，离线成员压到链尾。
  for (auto s : {PS::SERVING, PS::LASTSRV, PS::SYNCING, PS::WAITING, PS::OFFLINE}) {
    // 取出当前角色下按派入次序保存的全部成员。
    const auto &v = newTargetsByPs[s];
    // 整组追加，组内不再按目标号排序。
    newTargets.insert(newTargets.end(), v.begin(), v.end());
  }
  // 调试断言检查成员总数，未被上述规则接纳的无效角色会造成数量不符。
  assert(oldTargets.size() == newTargets.size());
  // 返回候选链，函数本身不写存储或目标表。
  return newTargets;
}

// 后台只在重算后全链都能服务时尝试调序，管理员主动调序没有全链要求。
std::vector<ChainTargetInfoEx> rotateAsPreferredOrder(const std::vector<ChainTargetInfoEx> &oldTargets,
                                                      const std::vector<flat::TargetId> &preferredOrder) {
  // 首选列表可短于实际链，长度超出成员数则触发调试诊断。
  XLOGF_IF(DFATAL,
           oldTargets.size() < preferredOrder.size(),
           "oldTargets.size = {}, preferredTargets.size = {}",
           oldTargets.size(),
           preferredOrder.size());
  // 保存目标号到原下标和成员信息的映射，便于按首选编号查询实际角色。
  std::map<flat::TargetId, std::pair<size_t, ChainTargetInfoEx>> oldMapping;
  // 扫描整条旧链，不能只索引首选前缀覆盖的位置。
  for (size_t i = 0; i < oldTargets.size(); ++i) {
    // 同时保留零起始位置和完整状态，后续无需再按号遍历。
    oldMapping[oldTargets[i].targetId] = std::make_pair(i, oldTargets[i]);
  }
  // 从链首逐位比对，只尝试处理第一个不一致的位置。
  for (size_t i = 0; i < preferredOrder.size(); ++i) {
    // 读取此位置期望出现的目标号。
    auto tid = preferredOrder[i];
    // 首选项须属于原链，设置首选顺序的操作已检查成员身份。
    XLOGF_IF(DFATAL, !oldMapping.contains(tid), "{} not in oldTargets", tid);
    // 取出期望目标的实际位置和公开状态。
    const auto &[oldPos, oldInfo] = oldMapping[tid];
    // 实际位置与首选位置一致时不触动当前成员。
    if (oldPos == i) {
      // 已匹配的前缀可保留，继续检查下一位。
      continue;
    }
    // 期望成员尚未服务时不能靠移走前面的成员来完成本步调整。
    if (oldInfo.publicState != PS::SERVING) {
      // 停在首个无法调整的位置，后面的偏好也不再尝试。
      break;
    }
    // 重新构造候选链，本轮移走的是占据位置 i 的成员。
    std::vector<ChainTargetInfoEx> newTargets;
    // 复制已满足偏好的前缀。
    for (size_t j = 0; j < i; ++j) {
      // 保留这些成员原有角色和顺序。
      newTargets.push_back(oldTargets[j]);
    }
    // 后缀只前移一位，例如 A、B、C 首选 C，本轮得到 B、C、A。
    for (size_t j = i + 1; j < oldTargets.size(); ++j) {
      // 后缀只改变下标，不改变各自的角色。
      newTargets.push_back(oldTargets[j]);
    }
    // 取出原占位成员，准备让它以离线身份回到链尾。
    auto info = oldTargets[i];
    // 撤销其公开服务资格，让后续重算重新安排同步。
    info.publicState = PS::OFFLINE;
    // 本地离线只写入候选副本，上层写回目标表时只同步公开状态。
    info.localState = LS::OFFLINE;
    // 将原占位成员移到末尾，保持目标总数不变。
    newTargets.push_back(info);
    // 每次至多移走一个成员，余下错位留待后续调用。
    return newTargets;
  }
  // 首选前缀已满足或被不可用成员阻挡时原样返回。
  return oldTargets;
}

// 管理员未指定接替者时，将原 LASTSRV 移尾，让紧邻的后继承担恢复。
std::vector<ChainTargetInfoEx> rotateLastSrv(const std::vector<ChainTargetInfoEx> &oldTargets) {
  // 至少要有一个后继，且只有当前链首是恢复来源才允许轮换。
  if (oldTargets.size() < 2 || oldTargets[0].publicState != PS::LASTSRV) {
    // 不满足条件时返回原序列，上层比较相等便跳过提交。
    return oldTargets;
  }

  // 用新序列保存左移一位后的链，不改变原输入。
  std::vector<ChainTargetInfoEx> newTargets;
  // 从第二个成员起依次前移，旧链的第二位成为新链首。
  for (size_t i = 1; i < oldTargets.size(); ++i) newTargets.push_back(oldTargets[i]);
  // 原恢复来源移到最末，稍后与其他非首成员一起离线。
  newTargets.push_back(oldTargets[0]);

  // possible conversions:
  // * WAITING -> LASTSRV: it's safer to convert a WAITING to LASTSRV than to SERVING
  // * OFFLINE -> LASTSRV
  // 不检查后继的本地状态，只把它标为恢复来源，能否服务留给后台重算。
  newTargets[0].publicState = PS::LASTSRV;

  // possible conversions:
  // * WAITING -> OFFLINE
  // * OFFLINE -> OFFLINE
  // 除新链首外统一撤销公开角色，保留各自的本地观测。
  for (size_t i = 1; i < newTargets.size(); ++i) newTargets[i].publicState = PS::OFFLINE;

  // 交由轮转操作比较并在有变化时递增链版本。
  return newTargets;
}

// 管理员显式指定恢复来源时直接选出该成员，不要求原链首处于 LASTSRV。
std::vector<ChainTargetInfoEx> rotateAsFirst(const std::vector<ChainTargetInfoEx> &oldTargets, flat::TargetId first) {
  // 负值表示还未找到指定目标，合法下标从零开始。
  int firstIdx = -1;
  // 按成员身份搜索指定目标在旧链中的下标。
  for (size_t i = 0; i < oldTargets.size(); ++i) {
    // 只按目标号匹配，不以本地在线状态限制管理员选择。
    if (oldTargets[i].targetId == first) {
      // 记录原位置，重建剩余列表时据此跳过它。
      firstIdx = i;
    }
  }
  // 调用方必须先校验成员存在，此处诊断后没有缺失目标的恢复分支。
  XLOGF_IF(DFATAL, firstIdx == -1, "{} (first) not in oldTargets", first);

  // 重新构造以指定目标开头的成员序列。
  std::vector<ChainTargetInfoEx> newTargets;
  // 优先放入选定成员，即使原先就在链首也要重设角色。
  newTargets.push_back(oldTargets[firstIdx]);
  // 按旧链顺序补回其余成员。
  for (size_t i = 0; i < oldTargets.size(); ++i) {
    // 跳过已经写入链首的原位置，避免重复。
    if ((int)i != firstIdx) {
      // 保留未选中成员之间的相对顺序。
      newTargets.push_back(oldTargets[i]);
    }
  }

  // 指定成员成为恢复来源，后续能否服务仍由本地状态决定。
  newTargets[0].publicState = PS::LASTSRV;
  // 其他成员全部公开离线，不能同时作为服务或同步目标。
  for (size_t i = 1; i < newTargets.size(); ++i) newTargets[i].publicState = PS::OFFLINE;
  // RotateLastSrvOperation 比较新旧成员序列，只有发生变化才递增链版本并提交。
  return newTargets;
}

// shutdownAllChains 在同一事务中推进全局路由版本，仅对角色有变化的链另升链版本并重写。
std::vector<flat::ChainTargetInfo> shutdownChain(const std::vector<flat::ChainTargetInfo> &oldTargets) {
  // 保留旧列表供调用者判断是否需要提升该链版本。
  std::vector<flat::ChainTargetInfo> newTargets;
  // 逐个复制成员，转换过程中不修改传入的持久化视图。
  for (auto ti : oldTargets) {
    // 关闭路径只依据公开状态，不读取节点心跳。
    switch (ti.publicState) {
      // 每个原服务成员都有资格在下次启动时参与恢复。
      case PS::SERVING:
        // 转为 LASTSRV 而非立即指定唯一恢复者，重启后再按顺序选择。
        ti.publicState = PS::LASTSRV;
        break;
      // 等待者和同步中的副本都尚未成为服务来源。
      case PS::WAITING:
      case PS::SYNCING:
        // 取消未完成的恢复安排，重启后重新排队。
        ti.publicState = PS::OFFLINE;
        break;
      // 原有恢复来源与离线成员都维持原角色。
      case PS::LASTSRV:
      case PS::OFFLINE:
        // keep it as is
        break;
      // 未初始化的公开角色没有可持久化的关闭状态。
      case PS::INVALID:
        // 遇到无效角色触发致命日志，不能按正常关链继续。
        XLOGF(FATAL, "Invalid PublicTargetState: {}", ti.targetId);
    }
    // 按原顺序写入转换结果，使恢复时仍可依次考察原服务成员。
    newTargets.push_back(ti);
  }
  // 返回完整成员列表，事务的写入和错误传播由 shutdownAllChains 负责。
  return newTargets;
}

}  // namespace hf3fs::mgmtd
