#include "MgmtdRoutingInfoVersionUpdater.h"

#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 将多次路由变化合并成一次可追踪的后台升版操作。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "BumpRoutingInfoVersion", "bg"> {
  // 日志使用该名称区分周期升版与管理请求直接升版。
  String toStringImpl() const final { return "BumpRoutingInfoVersion"; }

  // 在同一写锁内检查标记、提交版本，再发布内存快照。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // 持锁覆盖事务重试及退避，其他路由写方不能在读取标记与清除标记之间插入变化。
    auto writerLock = co_await state.coScopedLock<"BumpRoutingInfoVersion">();
    // 读取心跳超时或链检查等路径置位的标记，其他写入也可能已升版并清除它。
    bool needChange = state.loadData()->routingInfo.routingInfoChanged;

    // 仅在仍有未发布变化时访问存储，空轮次不消耗版本号。
    if (needChange) {
      // 重试沿用快照版本加一和原租约起点，启用写校验时即使同一节点重新当选也会拒绝旧任期写入。
      CO_RETURN_ON_ERROR(co_await logAndUpdateStoredRoutingInfo(state, *this));
      // 提交成功才递增内存版本并清标记，getRoutingInfo 此后会为原本同版的请求返回整图。
      co_await updateMemoryRoutingInfo(state, *this);
    }

    // 本轮无需升版或两端版本均已更新，离开作用域后释放写锁。
    co_return Void{};
  }
};
}  // namespace
// 沿用请求路径读写的服务状态，不另设后台版本计数器。
MgmtdRoutingInfoVersionUpdater::MgmtdRoutingInfoVersionUpdater(MgmtdState &state)
    : state_(state) {}

// 由周期调度器触发，先按本地租约筛掉非主节点。
CoTask<void> MgmtdRoutingInfoVersionUpdater::update() {
  // 本轮操作名也用于标识存储和内存两次版本更新的来源。
  Op op;
  // 通过身份检查后才运行升版逻辑，并记录最终状态码。
  auto handler = [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); };

  // 入口检查只反映当前可信租约，事务内校验另由写入配置控制。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 事务最终报错不会清除内存标记，后续轮次取得主节点资格后再检查。
  if (res.hasError()) {
    // 入口或事务发现已非主节点时按跳过处理，其余失败记为错误。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOG_OP_INFO(op, "self is not primary, skip");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  }
}
}  // namespace hf3fs::mgmtd
