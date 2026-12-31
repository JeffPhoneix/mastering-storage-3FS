#include "SetUniversalTagsOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在全局写锁下完成指定标识的标签读取、合并、持久化和内存发布。
CoTryTask<SetUniversalTagsRsp> SetUniversalTagsOperation::handle(MgmtdState &state) {
  // 请求的 clusterId 必须与本机一致，通用标识只在该集群内查找。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用鉴权时要求可写的管理员令牌，校验失败不进入标签更新。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 空列表也有含义，例如 REPLACE 传空列表会清除已有标签。
  for (const auto &tp : req.tags) {
    // 所有模式都要求非空键，删除模式对值的限制由 updateTags 检查。
    if (tp.key.empty()) {
      // 任一键为空就拒绝整批更新，此时尚未写入任何标签。
      CO_RETURN_AND_LOG_OP_ERR(*this, MgmtdCode::kInvalidTag, "tag key is empty");
    }
  }

  // 将依赖旧标签的计算放在主节点检查之后。
  auto handler = [&]() -> CoTryTask<SetUniversalTagsRsp> {
    // 与其他数据写者共用 writerMu_，从读取旧值到发布都持锁，避免覆盖并发合并结果。
    auto writerLock = co_await state.coScopedLock<"SetUniversalTags">();

    // 未登记的标识以空集合参与比较和合并。
    std::vector<flat::TagPair> oldTags;
    {
      // 获取加锁后的当前快照，确保前一个写者的发布已纳入本次计算。
      auto dataPtr = state.loadData();
      // 借用通用标签表，不读取路由节点自带的标签。
      const auto &m = dataPtr->universalTagsMap;
      // 用完整标识查找，多个会话使用同一 universalId 时共享这组标签。
      auto it = m.find(req.universalId);
      // 只复制命中项，离开作用域释放快照后旧值仍可用于比较和日志。
      if (it != m.end()) oldTags = it->second;
    }

    // REPLACE 和 UPSERT 对重复键取请求中最后一个值，只有 UPSERT 补回未涉及的旧键，REMOVE 则按键删除。
    auto updateRes = updateTags(*this, req.mode, oldTags, req.tags);
    // 删除请求带有非空值时返回 kInvalidTag，写锁随协程退出释放。
    CO_RETURN_ON_ERROR(updateRes);
    // 借用合并结果中的向量，直到存储和快照都用完后再移交响应。
    auto &newTags = *updateRes;

    // 合并结果已按键排序，若旧向量只有顺序不同也会重写。
    if (oldTags == newTags) {
      // 未登记的标识仍不建项，这条路径也不会触发 storeUniversalTags 对空标识的检查。
      co_return SetUniversalTagsRsp::create(std::move(oldTags));
    }

    // Universal tags are not part of the client-served routing info: the memory routing version is never
    // bumped for tag changes, so bumping the stored version here only creates a skew (stored = memory + 1)
    // and a useless FDB write. The lease-validated transaction alone fences a deposed primary.
    // Same pattern as SetConfigOperation.
    // 仅写标签记录，独立于客户端获取的路由版本序列。
    auto storeHandler = [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
      // 存储层拒绝空标识，并将整组标签序列化写入同一键，清空标签也会写入空向量。
      co_return co_await state.store_.storeUniversalTags(txn, req.universalId, newTags);
    };
    // 持锁重试时始终写同一组标签，启用写时租约校验后每次都要核对原任期，最终失败不发布新表。
    CO_RETURN_ON_ERROR(co_await withReadWriteTxn(state, std::move(storeHandler)));

    XLOG_OP_INFO(*this,
                 "change tags of {} from {} to {}",
                 req.universalId,
                 serde::toJsonString(oldTags),
                 serde::toJsonString(newTags));

    // 发布后，加载新快照的会话续期请求即可按标识读到新标签，无需等待路由版本变化。
    state.rcuUpdateData([&](MgmtdData &data) { data.universalTagsMap[req.universalId] = newTags; });

    // 发布后将完整结果移给客户端，响应与内存表各自持有标签。
    co_return SetUniversalTagsRsp::create(std::move(newTags));
  };
  // 本机不是主节点则直接返回租约检查错误，成功进入写区后等待处理完毕。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
