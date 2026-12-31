#include "GetPrimaryMgmtdOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 优先使用可信的本地租约，无法确认时从存储中寻找探测线索。
CoTryTask<GetPrimaryMgmtdRsp> GetPrimaryMgmtdOperation::handle(MgmtdState &state) const {
  // 集群不匹配时终止探测，不提供本地或持久化的主节点地址。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 按管理服务的 UTC 时钟判断本地租约还剩多少有效期。
  auto now = state.utcNow();
  // 仅在租约存在、未处于引导期且剩余时间超过可疑窗口时取得副本。
  auto lease = co_await state.currentLease(now);
  // 本地记录可信即可应答，即使租约指向另一台管理节点。
  if (lease.has_value()) {
    // 移出租约副本里的主节点信息，客户端据节点号和服务组继续探测。
    co_return GetPrimaryMgmtdRsp::create(std::move(lease->primary));
  }
  // 将租约键查询封装成可在只读事务重试时再次执行的回调。
  auto handler = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::optional<flat::MgmtdLeaseInfo>> {
    // 加载并解码集群租约，区分键不存在和读取出错。
    co_return co_await state.store_.loadMgmtdLeaseInfo(txn);
  };
  // 使用服务的事务重试策略，临时错误可在重置事务后重读。
  auto res = co_await kv::WithTransaction(state.createRetryStrategy())
                 // 将只读事务交给执行器持有，直到本次查询及重试结束。
                 .run(state.env_->kvEngine()->createReadonlyTransaction(), std::move(handler));
  // 最终读取失败时传播错误，不能把失败解释成没有主节点。
  CO_RETURN_ON_ERROR(res);
  // 存储中存在租约记录即可提供候选地址，这条路径未再比较到期时间。
  if (res->has_value()) {
    // 返回记录中的主节点，客户端 probePrimary 会核对连接目标并按需继续探测。
    co_return GetPrimaryMgmtdRsp::create(std::move(res->value().primary));
  }
  // 租约键不存在时成功返回空候选，客户端停止这一条探测链。
  co_return GetPrimaryMgmtdRsp::create(std::nullopt);
}
}  // namespace hf3fs::mgmtd
