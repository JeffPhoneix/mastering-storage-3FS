#include "FuseConfigFetcher.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "common/utils/SysResource.h"

namespace hf3fs::fuse {
// 在启动器交出 AppInfo 前按物理主机标识补齐配置渲染所需的标签。
Result<Void> FuseConfigFetcher::completeAppInfo(flat::AppInfo &appInfo [[maybe_unused]]) {
  // 依次取 NODE_NAME、HOSTNAME 和系统主机名，环境变量只要存在就采用，包括空串。
  auto hostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
  // 主机名获取失败就返回，避免用无效标识查询标签。
  RETURN_ON_ERROR(hostnameRes);
  // 已有管理客户端就跳过刷新，首次刷新失败则只保留网络层，供下轮重建管理客户端。
  RETURN_ON_ERROR(ensureClientInited());
  // 同步等待协程结束，使按引用捕获的主机名结果和调用方对象在等待期间有效。
  return folly::coro::blockingWait([&]() -> CoTryTask<void> {
    // 管理客户端把集群号和主机名一起发给管理服务，等待对应的通用标签。
    auto tagsRes = co_await mgmtdClient_->getUniversalTags(*hostnameRes);
    // 错误交给外层 loadAppInfo 重试整个身份加载过程，含首次最多二十轮，模板加载另计。
    CO_RETURN_ON_ERROR(tagsRes);
    // 未登记标签也可成功返回空列表，仍用它替换 AppInfo 中的整组标签。
    appInfo.tags = std::move(*tagsRes);
    // 标签写入完毕后向同步等待方报告成功。
    co_return Void{};
  }());
}
}  // namespace hf3fs::fuse
