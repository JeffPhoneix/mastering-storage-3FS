#include "helpers.h"

namespace hf3fs::mgmtd {
// 后台合并路由变化时只需发布新版本，无须再次修改已更新的字段。
CoTask<void> updateMemoryRoutingInfo(MgmtdState &state, core::ServiceOperation &ctx) {
  // 用空回调复用带业务修改的快照发布流程。
  static const auto handler = [](RoutingInfo &) {};
  // 等待副本上的版本和待更新标志一起对读者可见。
  co_await updateMemoryRoutingInfo(state, ctx, handler);
}

// 为没有附加记录的路由版本推进提供独立的存储步骤。
CoTryTask<void> updateStoredRoutingInfo(MgmtdState &state, core::ServiceOperation &ctx) {
  // 空业务回调允许事务封装直接提交已写入的版本键。
  static const auto handler = [](kv::IReadWriteTransaction &) -> CoTryTask<void> { co_return Void{}; };
  // 把提交结果返回后台更新器，失败时不应推进内存版本。
  co_return co_await updateStoredRoutingInfo(state, ctx, handler);
}

// 装载已有链或新增链成员时，根据链记录建立目标的初始路由信息。
flat::TargetInfo makeTargetInfo(flat::ChainId chainId, const flat::ChainTargetInfo &info) {
  // 从默认记录开始，节点和磁盘位置留给持久位置回填或心跳。
  flat::TargetInfo ti;
  // 目标编号必须与链成员一致，后续按它关联上报记录。
  ti.targetId = info.targetId;
  // 公开状态由链记录决定，即使本地尚未收到心跳也保留。
  ti.publicState = info.publicState;
  // 重载时即使链中仍为 SERVING，本地也从 OFFLINE 开始，等待心跳补回实际状态。
  ti.localState = flat::LocalTargetState::OFFLINE;
  // 记录所属链，目标发生变化时链更新器据此筛选候选链。
  ti.chainId = chainId;
  // 返回基础协议对象，由调用方再包装位置持久化进度。
  return ti;
}

// 取得新租约或收到主节点心跳应答时尝试更新本机管理配置。
Result<Void> updateSelfConfig(MgmtdState &state, const flat::ConfigInfo &cfg) {
  // 传入配置比本机记录更旧会触发致命日志，不能据此回滚配置。
  XLOGF_IF(FATAL,
           state.selfNodeInfo_.configVersion > cfg.configVersion,
           "ConfigVersion in memory ({}) is larger than given ({})",
           state.selfNodeInfo_.configVersion.toUnderType(),
           cfg.configVersion.toUnderType());
  // 同版无需重复调用更新器，直接向调用方报告成功。
  if (state.selfNodeInfo_.configVersion >= cfg.configVersion) return Void{};

  // 使用服务启动时注入的配置回调，把实际应用交给服务环境。
  const auto &updater = state.env_->configUpdater();
  // 缺少监听方时没有可执行的配置应用步骤。
  if (!updater) {
    XLOGF(WARN, "Mgmtd: blindly promote to {} since no listener found", cfg.configVersion);
    // 仍报告成功，允许调用方只推进记录的配置版本。
    return Void{};
  }
  // 应用失败不推进版本，新主仍继续装载，从节点则在后续心跳中继续上报旧版本。
  return updater(cfg.content, cfg.genUpdateDesc());
}

// 依据请求模式生成候选标签，原集合保持不变，持久化由外层操作决定。
Result<std::vector<flat::TagPair>> updateTags(core::ServiceOperation &op,
                                              flat::SetTagMode mode,
                                              const std::vector<flat::TagPair> &oldTags,
                                              const std::vector<flat::TagPair> &updates) {
  // 临时有序表借用两组输入的字符串，既按键去重又固定输出顺序。
  std::map<std::string_view, std::string_view> tagMap;
  // 模式决定旧键是否保留以及请求中的值是否允许非空。
  switch (mode) {
    // 全量替换从空表开始，未提交的旧键自然消失。
    case flat::SetTagMode::REPLACE: {
      // 同一键在请求中多次出现时保留最后一个值。
      for (const auto &tp : updates) tagMap[tp.key] = tp.value;
      break;
    }
    // 增量更新保留请求没有涉及的旧键。
    case flat::SetTagMode::UPSERT: {
      // 先写请求值，让后续补入旧键时不会覆盖它。
      for (const auto &tp : updates) tagMap[tp.key] = tp.value;
      // 只插入尚不存在的键，旧集合若有重名则首个值生效。
      for (const auto &tp : oldTags) tagMap.try_emplace(tp.key, tp.value);
      break;
    }
    // 删除模式以旧集合为基础，按键移除指定项。
    case flat::SetTagMode::REMOVE: {
      // 先按键归并旧标签，再逐一执行删除。
      for (const auto &tp : oldTags) tagMap[tp.key] = tp.value;
      // 每个待删除项都必须通过仅含键的参数检查。
      for (const auto &tp : updates) {
        // 非空值不表示条件删除，整次更新会被拒绝。
        if (!tp.value.empty()) {
          // 通过当前操作返回无效标签错误，之前的删除只影响临时表。
          RETURN_AND_LOG_OP_ERR(op,
                                MgmtdCode::kInvalidTag,
                                "could only pass empty value for REMOVE. key {} value {}",
                                tp.key,
                                tp.value);
        }
        // 键不存在时删除不产生变化，重复请求也可得到相同结果。
        tagMap.erase(tp.key);
      }
      break;
    }
  }

  // 为调用方构造独立拥有字符串的结果，避免借用请求生命周期。
  std::vector<flat::TagPair> newTags;
  // 依次取出按键排序的唯一条目，方便外层直接比较新旧向量。
  for (const auto &[k, v] : tagMap) {
    // 复制键和值，使输入释放后返回的标签仍然有效。
    newTags.emplace_back(String(k), String(v));
  }
  // 返回完整候选集合，由节点或通用标签操作决定是否需要写入。
  return newTags;
}

// 按触发操作及存储或内存阶段记录版本推进，便于核对两次更新。
void recordRoutingInfoVersionBump(const core::ServiceOperation &ctx, bool stored, flat::RoutingInfoVersion version) {
  // Tag keys reuse the existing counter columns: instance = triggering operation name,
  // tag = "{storage|memory}-{bumped version}". Embedding an ever-growing version in the tag
  // value follows existing practice (e.g. VerifyWorker/ResyncWorker tag chainVer).
  static monitor::CountRecorder bumpCount("MgmtdService.RoutingInfoVersionBumpCount");
  monitor::TagSet tags;
  // 取业务操作名区分后台合并与显式管理请求。
  tags.addTag(monitor::TagKey::kInstance, ctx.getOpName());
  // 将阶段和实际版本组合，内存阶段的记录发生在副本发布之前。
  tags.addTag(monitor::TagKey::kTag, fmt::format("{}-{}", stored ? "storage" : "memory", version.toUnderType()));
  // 本次调用只登记一次推进，不承担提交或通知客户端的职责。
  bumpCount.addSample(1, tags);
}

// 调用方已持有写锁，在待发布路由上推进内存版本。
void updateMemoryRoutingInfo(RoutingInfo &alreadyLockedRoutingInfo, core::ServiceOperation &ctx) {
  // 直接操作传入对象，既不重新获取写锁也不创建第二份副本。
  auto &ri = alreadyLockedRoutingInfo;
  // 对应存储侧按旧版本加一计算的版本号。
  ++ri.routingInfoVersion.toUnderType();
  // 本轮版本已覆盖此前累积的变化，后台无需再为它们单独递增。
  ri.routingInfoChanged = false;
  XLOG_OP_INFO(ctx, "RoutingInfo: bump memory version to {}", ri.routingInfoVersion);
  // 记录内存侧进度，实际快照替换仍由外层完成。
  recordRoutingInfoVersionBump(ctx, /*stored=*/false, ri.routingInfoVersion);
}

// 为仅允许主节点执行的操作生成准入结果和可用的重定向提示。
CoTryTask<Void> ensureSelfIsPrimary(MgmtdState &state) {
  // 用当前 UTC 时间排除临近到期或尚未完成装载的租约。
  auto lease = co_await state.currentLease(state.utcNow());
  // 只有拿到可信租约才能判断持有者并提供节点编号。
  if (lease.has_value()) {
    // 持有者与本机编号相同才允许进入业务回调。
    if (lease->primary.nodeId == state.selfId()) {
      // 本次检查不保留租约，后续主节点写事务仅在开启 validate_lease_on_write 时由事务封装复核。
      co_return Void{};
    } else {
      // 已知其他主节点时将编号写入错误消息，供客户端重新定位。
      co_return makeError(MgmtdCode::kNotPrimary, fmt::format("{}", lease->primary.nodeId.toUnderType()));
    }
  }
  // 没有可信租约时只返回非主节点错误，避免提供过期地址线索。
  co_return makeError(MgmtdCode::kNotPrimary);
}
}  // namespace hf3fs::mgmtd
