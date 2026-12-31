#include "FuseConfigFetcher.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "common/utils/SysResource.h"

namespace hf3fs::fuse {
// 在启动器交出 AppInfo 前按物理主机标识补齐配置渲染所需的标签。
Result<Void> FuseConfigFetcher::completeAppInfo(flat::AppInfo &appInfo [[maybe_unused]]) {
  // 优先取 NODE_NAME，缺失时依次尝试 HOSTNAME 和系统主机名。
  auto hostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
  // 主机名获取失败就返回，避免用无效标识查询标签。
  RETURN_ON_ERROR(hostnameRes);
  // 复用已有客户端或启动网络和管理客户端，初次刷新路由失败也会在此返回。
  RETURN_ON_ERROR(ensureClientInited());
  // 同步等待协程结束，使按引用捕获的主机名结果和调用方对象在等待期间有效。
  return folly::coro::blockingWait([&]() -> CoTryTask<void> {
    // 管理客户端把集群号和主机名一起发给管理服务，等待对应的通用标签。
    auto tagsRes = co_await mgmtdClient_->getUniversalTags(*hostnameRes);
    // 查询失败将错误传回启动器，外层 loadAppInfo 退避重试，累计二十次失败后终止启动。
    CO_RETURN_ON_ERROR(tagsRes);
    // 将返回的整组标签移交给 AppInfo，空列表也会覆盖旧值。
    appInfo.tags = std::move(*tagsRes);
    // 标签写入完毕后向同步等待方报告成功。
    co_return Void{};
  }());
}
}  // namespace hf3fs::fuse
