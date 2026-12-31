#include "SetConfigOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 串行分配配置版本，先提交存储事务，再发布可供查询和心跳读取的副本。
CoTryTask<SetConfigRsp> SetConfigOperation::handle(MgmtdState &state) {
  // 集群标识不一致时立即拒绝，避免向错误的集群写配置。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 开启 authenticate 时校验管理员及令牌写权限，失败时尚未占用写锁。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 以目标类型划分版本序列，其他类型的最大版本不参与分配。
  auto nodeType = req.nodeType;
  // 保存正文副本，持久化记录和本机更新回调使用相同内容。
  auto content = req.content;

  // 主节点检查成功后才进入写流程，外层协程等待闭包用完局部变量。
  auto handler = [&]() -> CoTryTask<SetConfigRsp> {
    // 本机写者从取号到发布共用 writerMu_，事务退避时也不释放，后来的写者只能在本次退出后取号。
    auto writerLock = co_await state.coScopedLock<"SetConfig">();

    // 在短生命周期的协程中只取出版本值，后续等待事务时无需保留整份旧快照。
    auto oldVersionRes = co_await [&]() -> CoTryTask<flat::ConfigVersion> {
      // 加锁后再加载数据，纳入排队期间其他写者已发布的配置。
      auto dataPtr = state.loadData();
      // 借用快照中按类型组织的配置历史，避免复制全部正文。
      const auto &cm = dataPtr->configMap;
      // 按请求类型定位本次要追加的版本表。
      auto it = cm.find(nodeType);
      // 类型尚未登记时不能从空序列推算下一版。
      if (it == cm.end()) {
        // 记录未知类型并返回 kInvalidArg，不在此处创建首版配置。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 StatusCode::kInvalidArg,
                                 "Unknown NodeType {}",
                                 magic_enum::enum_name(nodeType));
      }
      // 依赖已登记类型的版本表非空，从反向首项读出当前最大版本号。
      co_return it->second.rbegin()->first;
    }();
    // 取旧版本失败即退出写区并释放锁，不启动事务。
    CO_RETURN_ON_ERROR(oldVersionRes);

    // 事务重试复用这次分配的版本号，若应答丢失后客户端重发整个 RPC，则会按届时的最大版本重新取号。
    auto newVersion = nextVersion(*oldVersionRes);
    // 将版本、正文和请求说明组成完整记录，供存储和内存共用。
    auto newConfigInfo = flat::ConfigInfo::create(newVersion, content, req.desc);
    // 回调借用本次事务，每次重试都写入预先构造的同一条配置。
    auto storeHandler = [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
      // 以节点类型和配置版本组合成存储键，保留旧版本供精确查询。
      co_return co_await state.store_.storeConfig(txn, nodeType, newConfigInfo);
    };
    // 开启 validate_lease_on_write 后，每次尝试都检查持有者、到期时间和取号所依据的任期起点。
    // 提交结果未知也可能重试，最终报错只会跳过本次内存发布，不能据此断定存储中没有该版本。
    CO_RETURN_ON_ERROR(co_await withReadWriteTxn(state, std::move(storeHandler)));

    // 在写锁内复制当前数据，回调返回后才原子替换读者可见的快照。
    state.rcuUpdateData([&](MgmtdData &data) {
      // 先追加配置历史，即使下方本机应用失败，后续查询也能取到新版本。
      data.configMap[nodeType][newVersion] = newConfigInfo;
      // 只在这里尝试应用本机管理配置，服务节点靠心跳、客户端靠会话续期获取新版。
      if (nodeType == flat::NodeType::MGMTD) {
        // 从服务环境取得可选的本机配置更新函数。
        const auto &updater = state.env_->configUpdater();
        // 未注册回调或用正文和版本说明更新成功才推进本机版本，回调失败不会撤销已提交记录。
        if (!updater || updater(content, newConfigInfo.genUpdateDesc())) {
          // 无回调时记录警告，提示版本推进缺少本机应用确认。
          if (!updater) {
            XLOG_OP_WARN(*this, "blindly promote to {} since no updater found", newVersion);
          }
          // 更新独立保存的本机信息，使其记录本次认可的配置版本。
          state.selfNodeInfo_.configVersion = newVersion;
          // 本机必须已存在于路由节点表，缺失会触发致命日志。
          XLOGF_IF(FATAL, !data.routingInfo.nodeMap().contains(state.selfId()), "Self not found in state");
          // 在待发布副本中定位本机，避免直接修改旧快照。
          auto &self = data.routingInfo.mutableNodeMap()[state.selfId()];
          // 路由记录中的旧版本必须严格小于新版本，否则按内部状态异常终止。
          XLOGF_IF(FATAL,
                   self.base().configVersion >= newVersion,
                   "Self's ConfigVersion {} is larger than newest {}",
                   self.base().configVersion,
                   newVersion);
          // 同步本机路由条目里的配置版本，此处没有递增路由版本。
          self.base().configVersion = newVersion;
        }
      }
    });
    // 客户端收到的是配置历史的新版本号，无法据此判断本机回调或其他节点是否已应用。
    co_return SetConfigRsp::create(newVersion);
  };
  // 等待主节点检查和整个写流程，非主副本在进入写区前返回 kNotPrimary。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
