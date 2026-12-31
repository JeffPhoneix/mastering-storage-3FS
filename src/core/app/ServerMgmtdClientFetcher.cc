#include "ServerMgmtdClientFetcher.h"

#include <folly/experimental/coro/BlockingWait.h>

namespace hf3fs::core::launcher {
// 在渲染服务配置之前从管理客户端缓存读取节点标签。
Result<Void> ServerMgmtdClientFetcher::completeAppInfo(flat::AppInfo &appInfo) {
  // 首次调用等待路由刷新，已有客户端时直接复用，初始化失败交给加载方重试。
  RETURN_ON_ERROR(ensureClientInited());
  // 同步取得协程结果，内部只读取缓存，没有再发起查询请求。
  return folly::coro::blockingWait([&]() -> CoTryTask<void> {
    // 原子读取并持有共享快照，使本次查找得到的节点指针在复制期间有效。
    auto routingInfo = mgmtdClient_->getRoutingInfo();
    // 缺少快照或底层路由时返回未就绪错误，外层重试不会在此强制刷新。
    if (!routingInfo || !routingInfo->raw()) co_return makeError(MgmtdClientCode::kRoutingInfoNotReady);
    // 用应用配置提供的节点号查快照中的节点表，未登记时得到空指针。
    const auto *ni = routingInfo->raw()->getNode(appInfo.nodeId);
    // 仅在节点已登记时覆盖标签，查无节点不阻止服务启动。
    if (ni) {
      // 复制标签到应用信息，使模板渲染无需继续持有路由快照。
      appInfo.tags = ni->tags;
    }
    // 路由可读即完成本次补全，未命中时沿用传入的标签集合。
    co_return Void{};
  }());
}
}  // namespace hf3fs::core::launcher
