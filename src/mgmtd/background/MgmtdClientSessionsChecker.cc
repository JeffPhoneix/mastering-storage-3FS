#include "MgmtdClientSessionsChecker.h"

#include <array>

#include "core/utils/ServiceOperation.h"
#include "core/utils/runOp.h"
#include "mgmtd/service/MgmtdState.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 把整轮会话回收作为一个后台操作统计，分片扫描共用同一操作上下文。
struct Op : core::ServiceOperationWithMetric<"MgmtdService", "CheckClientSessions", "bg"> {
  // 操作日志用该名称区分后台清理与前台续期。
  String toStringImpl() const final { return "CheckClientSessions"; }
  // 先在共享锁内收集候选，再逐片独占复查，避免全程阻塞续期。
  auto handle(MgmtdState &state) -> CoTryTask<void> {
    // 将本轮会话有效期统一换成微秒，筛选与删除沿用同一阈值。
    auto timeout = state.config_.client_session_timeout().asUs();
    // 固定单调时钟的比较时点，扫描期间刚过期的会话留到下轮。
    auto now = SteadyClock::now();

    // 按原分片保存标识副本，解锁后不再引用表内元素。
    std::array<std::vector<String>, ShardedClientSessionMap::kShardCount> timeoutedClients;
    // 每次迭代只锁一个分片，遍历结束即释放，其他分片可照常续期。
    for (size_t shard = 0; shard < ShardedClientSessionMap::kShardCount; ++shard) {
      // 共享锁允许会话查询并行读取，阻止同片续期改写时间或插入新项。
      auto clientSessionMap = co_await state.clientSessionMap_.coSharedLockShard<"CheckClientSessions">(shard);
      // 使用建项或成功续期时记录的单调时间，协议中的 UTC 字段 lastExtend 不参与判定。
      for (const auto &[clientId, sessionData] : *clientSessionMap) {
        // 创建或续期后严格超过有效期才列入候选，刚好到期仍保留。
        if (sessionData.ts() + timeout < now) timeoutedClients[shard].push_back(clientId);
      }
    }

    // 日志汇总的是初筛候选，实际删除数可能因并发续期而减少。
    std::vector<String> timeoutedClientIds;
    // 按扫描顺序汇总各片候选，原分组仍用于选择写锁。
    for (const auto &clients : timeoutedClients) {
      timeoutedClientIds.insert(timeoutedClientIds.end(), clients.begin(), clients.end());
    }

    // 没有候选就免去第二次遍历和独占锁开销。
    if (!timeoutedClientIds.empty()) {
      XLOG_OP_INFO(*this, "remove timeouted client sessions [{}]", fmt::join(timeoutedClientIds, ","));

      // 按候选所属分片重新进入会话表，读锁与写锁之间可能已有续期。
      for (size_t shard = 0; shard < ShardedClientSessionMap::kShardCount; ++shard) {
        // 没有超时候选的分片无需阻塞该片的查询或续期。
        if (timeoutedClients[shard].empty()) continue;

        // 与 ExtendClientSession 互斥，把复查和删除放在同一次加锁内。
        auto clientSessionMap = co_await state.clientSessionMap_.coLockShard<"CheckClientSessions">(shard);
        // 只复查第一遍超时的标识，释放本片写锁后再处理下一片。
        for (const auto &clientId : timeoutedClients[shard]) {
          // 重新查找以容忍换主清表或同一标识重新建会话。
          auto it = clientSessionMap->find(clientId);
          // 用初筛时固定的 now 复查最新时间戳，保留两次加锁之间成功续期或重建的会话。
          if (it != clientSessionMap->end() && it->second.ts() + timeout < now) {
            // 连同旧续期版本一起移除，下次合法续期按新会话建项。
            clientSessionMap->erase(it);
          }
        }
      }
    }
    // 所有候选均已复查，期间续期而保留下来的项也算正常完成。
    co_return Void{};
  }
};
}  // namespace

// 把调度器传入的服务状态绑定到后续各轮清理。
MgmtdClientSessionsChecker::MgmtdClientSessionsChecker(MgmtdState &state)
    : state_(state) {}

// 周期入口在访问会话分片前先检查本机主节点资格。
CoTask<void> MgmtdClientSessionsChecker::check() {
  // 每轮单独记录耗时和执行结果。
  Op op;
  // 延迟到主节点检查通过才执行扫描并记录操作状态码。
  auto handler = [&]() -> CoTryTask<void> { CO_INVOKE_OP_INFO(op, "background", state_); };

  // 入口按当前可信租约判断身份，后续分片操作仍靠各自的锁保护。
  auto res = co_await doAsPrimary(state_, std::move(handler));
  // 本轮错误在后台消化，调度循环仍可再次检查。
  if (res.hasError()) {
    // 租约不可信或指向其他节点时跳过，其他失败按错误记录。
    if (res.error().code() == MgmtdCode::kNotPrimary)
      XLOG_OP_INFO(op, "self is not primary, skip");
    else
      XLOG_OP_ERR(op, "failed: {}", res.error());
  }
}

}  // namespace hf3fs::mgmtd
