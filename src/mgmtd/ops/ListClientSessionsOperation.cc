#include "ListClientSessionsOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 按调用方需要返回轻量存活信息或完整会话及其通用标签。
CoTryTask<ListClientSessionsRsp> ListClientSessionsOperation::handle(MgmtdState &state) {
  // 在遍历任何分片前排除集群不匹配的请求。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 两个分支共用应答，轻量路径保留 bootstrapping 的默认假值。
  ListClientSessionsRsp rsp;

  // 元数据服务合并续期时间、存储服务提取活跃标识时选择此模式。
  if (req.onlyHeartbeats) {
    // Lightweight mode: only return clientId + lastExtend.
    // Only locks client session shards (no data_ lock), avoiding contention with
    // high-frequency writers like ExtendClientSession.
    // 轻量回调只访问会话分片，不获取标签快照或计算启动窗口。
    auto handler = [&]() -> CoTryTask<void> {
      // 按各片初始容量之和预留空间，实际返回数量不受此值限制。
      rsp.sessions.reserve(ShardedClientSessionMap::kInitialTotalCapacity);
      // 逐片扫描，上一片解锁后可被续期，因此结果没有全表统一的采样时刻。
      for (size_t shard = 0; shard < ShardedClientSessionMap::kShardCount; ++shard) {
        // 共享锁覆盖当前片的遍历，与同片续期和超时删除互斥。
        auto clientSessionMap = co_await state.clientSessionMap_.coSharedLockShard<"ListClientSessions">(shard);
        // 每个条目只提取存活检查所用的两个字段。
        for (const auto &entry : *clientSessionMap) {
          // 新建默认会话，避免复制描述和服务组等可变长数据。
          flat::ClientSession s;
          // 存储侧以此标识构造活跃客户端集合。
          s.clientId = entry.second.base().clientId;
          // 元数据侧按客户端合并最近续期的 UTC 时间。
          s.lastExtend = entry.second.base().lastExtend;
          // 将精简副本移入响应，离开当前片后仍独立有效。
          rsp.sessions.emplace_back(std::move(s));
        }
      }
      // 所有分片均已释放，回调完成时应答已就绪。
      co_return Void{};
    };
    // 主租约检查失败时传递错误，避免上游把空列表当成没有活跃客户端。
    CO_RETURN_ON_ERROR(co_await doAsPrimary(state, std::move(handler)));
  // 默认完整模式还要向管理命令提供启动标记和可解析的标签表。
  } else {
    // Full mode: return all session data + referencedTags (used by CLI).
    // 以微秒表示主节点启动后等待会话重建的时间窗口。
    const auto bootstrappingLength = state.config_.bootstrapping_length().asUs();
    // 完整查询在同一回调中采样启动状态、枚举会话并关联标签。
    auto handler = [&]() -> CoTryTask<void> {
      // 保留一份快照供所有会话解析标签，扫描过程中不会切换标签版本。
      auto dataPtr = state.loadData();
      // 按租约起点和单调时钟判定，恰好到达窗口末端即结束启动期。
      rsp.bootstrapping = dataPtr->leaseStartTs + bootstrappingLength > SteadyClock::now();
      // 按初始总容量预留完整会话数组，减少持锁复制时的扩容。
      rsp.sessions.reserve(ShardedClientSessionMap::kInitialTotalCapacity);
      // 依次访问所有分片，允许其他分片在本轮复制期间继续续期。
      for (size_t shard = 0; shard < ShardedClientSessionMap::kShardCount; ++shard) {
        // 每轮只持有当前片的共享锁，到本轮末尾自动释放。
        auto clientSessionMap = co_await state.clientSessionMap_.coSharedLockShard<"ListClientSessions">(shard);
        // 遍历锁保护下的记录，超时清理不能同时删除当前项。
        for (const auto &entry : *clientSessionMap) {
          // 复制协议中的完整会话，内部续期序号及超时计时留在服务端。
          rsp.sessions.emplace_back(entry.second.base());
        }
      }

      // 离开所有分片锁后再处理格式诊断和标签关联。
      for (const auto &session : rsp.sessions) {
        // 非法十六进制标识只触发告警，已复制的会话仍在返回列表中。
        if (auto uuidRes = Uuid::fromHexString(session.clientId); uuidRes.hasError()) {
          XLOG_OP_WARN(*this,
                       "ClientId not valid hex uuid. id: {}. session: {}",
                       session.clientId,
                       serde::toJsonString(session));
        }

        // 同一通用标识下的多个客户端可以共用一份标签列表。
        const auto &universalId = session.universalId;
        // 只在首次遇到该键时查表，空列表同样算已处理。
        if (!rsp.referencedTags.contains(universalId)) {
          // 将快照中查得的标签或空列表放入按通用标识索引的应答表。
          rsp.referencedTags[universalId] = dataPtr->universalTagsMap.contains(universalId)
                                                ? dataPtr->universalTagsMap.at(universalId)
                                                : std::vector<flat::TagPair>{};
        }
      }
      // 全部标签引用都已填充，回调将完成状态交给外层。
      co_return Void{};
    };
    // 即使只读完整列表也要确认本机为主，失败不返回默认响应。
    CO_RETURN_ON_ERROR(co_await doAsPrimary(state, std::move(handler)));
  }

  // 按请求模式交回已复制的数据，调用方无需持有服务端锁。
  co_return rsp;
}
}  // namespace hf3fs::mgmtd
