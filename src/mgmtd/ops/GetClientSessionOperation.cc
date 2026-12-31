#include "GetClientSessionOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在主节点查询单个会话，为管理命令提供客户端资料及其引用标签。
CoTryTask<GetClientSessionRsp> GetClientSessionOperation::handle(MgmtdState &state) {
  // 集群不匹配时拒绝查询，避免把错误集群误判为客户端缺失。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));

  // 空串不是合法会话键，非空标识在这里不再做 UUID 校验。
  if (req.clientId.empty()) {
    // 参数错误与正常查询未命中使用不同返回路径。
    CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Empty clientId");
  }

  // 将启动宽限期换成微秒，用于与本次主租约的单调时钟起点相加。
  const auto bootstrappingLength = state.config_.bootstrapping_length().asUs();
  // 外层持有应答，主节点回调按引用填入查询结果。
  GetClientSessionRsp rsp;
  // 只有通过主租约检查才读取当前实例的内存会话。
  auto handler = [&]() -> CoTryTask<void> {
    // 保留配置数据快照直到标签提取结束，等待会话锁期间快照仍有效。
    auto dataPtr = state.loadData();
    // 在等待分片前判断启动窗口，达到截止时间即为假。
    rsp.bootstrapping = dataPtr->leaseStartTs + bootstrappingLength > SteadyClock::now();
    {
      // 按客户端标识哈希选片，共享锁阻止该片续期或超时删除改动迭代器。
      auto clientSessionMap = co_await state.clientSessionMap_.coSharedLock<"GetClientSession">(req.clientId);
      // 只在对应分片按完整标识查找，哈希相同的其他客户端不会混入。
      auto it = clientSessionMap->find(req.clientId);
      // 未命中时保留空可选值，仍可返回启动窗口标记。
      if (it != clientSessionMap->end()) {
        // 锁内复制对外字段，释放锁后不再访问分片里的会话对象。
        rsp.session = it->second.base();
      }
    }
    // 只有命中会话才有可解析的标签引用。
    if (rsp.session) {
      // 通用标签按会话内的 universalId 关联，多个客户端可共享该键。
      const auto &universalId = rsp.session->universalId;
      // 从先前保留的快照复制标签，未配置该键时返回空列表。
      rsp.referencedTags = dataPtr->universalTagsMap.contains(universalId) ? dataPtr->universalTagsMap.at(universalId)
                                                                           : std::vector<flat::TagPair>{};
    }
    // 查询和标签复制均已结束，回调只向外层传递完成状态。
    co_return Void{};
  };
  // 非主错误直接上送，不能把未执行的查询当成未命中。
  CO_RETURN_ON_ERROR(co_await doAsPrimary(state, std::move(handler)));
  // 将拥有独立会话副本的应答交还调用方。
  co_return rsp;
}
}  // namespace hf3fs::mgmtd
