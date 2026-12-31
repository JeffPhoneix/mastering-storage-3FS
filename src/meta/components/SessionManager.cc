#include "meta/components/SessionManager.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <fmt/format.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

#include "common/app/ApplicationBase.h"
#include "common/app/NodeId.h"
#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/Coroutine.h"
#include "common/utils/OptionalUtils.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "fbs/meta/Utils.h"
#include "fdb/FDBRetryStrategy.h"
#include "fmt/core.h"
#include "meta/event/Event.h"
#include "meta/store/FileSession.h"
#include "meta/store/Inode.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

namespace {

// 统计清理事务成功返回的会话数，包含重读时已经消失的会话。
monitor::CountRecorder pruned("meta_server.sessions_pruned");
// 记录单条会话清理最终失败的次数。
monitor::CountRecorder pruneFailed("meta_server.sessions_prune_failed");
// 按整轮扫描记录耗时和最终状态码。
monitor::OperationRecorder sessionScan("meta_server.session_scan", std::nullopt, true);
// 统计普通会话分页读取尝试，包含清理复扫和事务重试。
monitor::CountRecorder sessionScanPages("meta_server.session_scan_pages");
// 本节点最新完整扫描看到的会话总数。
monitor::ValueRecorder writeSessions("meta_server.write_sessions", std::nullopt, false, true);
// 本轮各页读到的写会话涉及多少个不同的 inode。
monitor::ValueRecorder writeSessionInodes("meta_server.write_session_inodes", std::nullopt, false, true);
// 从写会话中提取的不同客户端数，不含仅上报心跳的客户端。
monitor::ValueRecorder writeSessionClients("meta_server.write_session_clients", std::nullopt, false, true);
// 上次成功发布时的 Unix 时间戳，单位为秒。
monitor::ValueRecorder sessionScanLastSuccess("meta_server.session_scan_last_success_time", std::nullopt, false, true);

}  // namespace

/** SessionManager::CloseTask */
// 在清理事务之外复用正常关闭路径，尝试补齐文件长度。
CoTryTask<void> SessionManager::CloseTask::run(SessionManager &manager) {
  // 未安装关闭回调属于致命初始化错误，任务无法自行构造关闭服务。
  XLOGF_IF(FATAL, !manager.close_, "close_ not set");
  // 用原会话标识请求更新长度，使合批逻辑不能推迟发布文件长度，两个时间样本均留空。
  auto req = CloseReq({}, session_.inodeId, SessionInfo(session_.clientId, session_.sessionId), true, {}, {});
  // 请求头也携带原客户端身份，供关闭校验和事件记录使用。
  req.client = session_.clientId;
  // 内部发起的请求声明本版本支持的客户端特性。
  req.clientFeatures = kSupportedClientFeatures;
  // 标明本次关闭源于清理，关闭事件可据此区别正常释放。
  req.pruneSession = true;
  // 等待注入的 MetaOperator 关闭操作完成，请求对象在此期间保持存活。
  auto close = co_await manager.close_(req);
  // 文件已不存在时省略错误日志，其他失败记录文件和错误。
  XLOGF_IF(ERR,
           !close && close.error().code() != MetaCode::kNotFound,
           "SessionManager failed to close {}, error {}",
           req.inode,
           close.error());
  // 原样返回关闭结果，任务池回调不会据此重排队或恢复会话。
  co_return close;
}

/** SessionManager */
// 先启动关闭任务消费者，再启动可能产生任务的周期清理。
void SessionManager::start(CPUExecutorGroup &exec) {
  XLOGF(DBG, "SessionManager start");

  // 按配置创建持有独占任务指针的协程池。
  closeWorkers_ = std::make_unique<CoroutinesPool<std::unique_ptr<CloseTask>>>(config_.close_workers());
  // 消费者接手任务并等待关闭结束，随后释放任务且不向扫描方传递结果。
  closeWorkers_->start([&](auto task) -> CoTask<void> { co_await task->run(*this); }, exec);

  // 为扫描和清理选择后台执行器，两项任务各自按周期运行。
  scanRunner_ = std::make_unique<BackgroundRunner>(&exec.pickNext());
  // 扫描持续生成供本机 GC 和清理任务共用的完整视图。
  scanRunner_->start("SessionScan", folly::partial(&SessionManager::scanTask, this), config_.scan_interval_getter());
  // 清理按独立周期消费已发布视图，无需等待下一轮扫描完成。
  scanRunner_->start("SessionCleanup",
                     folly::partial(&SessionManager::cleanupTask, this),
                     config_.cleanup_interval_getter());

  XLOGF(INFO, "SessionManager started!");
}

// 按生产者在前、消费者在后的顺序停止后台活动。
void SessionManager::stopAndJoin() {
  XLOGF(DBG, "SessionManager stop.");
  // 先通知分页循环和发布路径，在下一个检查点中断工作。
  stop_ = true;
  // 未启动或已释放调度器时无需再次等待。
  if (scanRunner_) {
    // 阻塞等待扫描和清理退出，此时仍保留关闭池供在途入队使用。
    folly::coro::blockingWait(scanRunner_->stopAll());
    // 释放不再持有周期回调的调度器。
    scanRunner_.reset();
  }
  // 仅在创建过关闭池时停止消费者。
  if (closeWorkers_) {
    // 取消取任务等待并等工作协程结束，不保证排队任务全部执行。
    closeWorkers_->stopAndJoin();
    // 释放池及其中尚未被消费的任务。
    closeWorkers_.reset();
  }
  XLOGF(INFO, "SessionManager stopped.");
}

// 把完整扫描和管理端心跳合并为跨轮保留的客户端活动记录。
CoTryTask<void> SessionManager::updateActiveClients(const Snapshot &snapshot) {
  // 收集本轮任一来源出现的客户端，用于回收不再出现的历史项。
  std::set<Uuid> clientsWithSession;
  // 两种时间来源共用合并规则，乱序时间不能使活动记录倒退。
  auto updateClientTimestamp = [&](auto uuid, auto extendTs) {
    // 即使时间戳较旧，本轮出现也要保留其状态供复扫判断。
    clientsWithSession.insert(uuid);
    // 首次遇到该客户端才开始计算本机观察时长。
    if (!clients_.contains(uuid)) {
      // 使用单调时钟给予完整观察期，避免启动后立即清除历史会话。
      clients_[uuid].found = SteadyClock::now();
    }
    // 取历史值与本次观察值的较新者，较早的心跳不能覆盖新打开时间。
    clients_[uuid].lastExtend = std::max(clients_[uuid].lastExtend, extendTs);
  };

  // 遍历按客户端汇总的会话时间，每个客户端只需合并一次。
  for (const auto &[client, timestamp] : snapshot.clientTimestamps) {
    // 先纳入本轮扫描证据，后续心跳查询失败也保留这些更新。
    updateClientTimestamp(client, timestamp);
  }

  // 只向管理端请求心跳信息，补充持有旧会话但仍在续期的客户端。
  auto result = co_await mgmtd_->listClientSessions(/*onlyHeartbeats=*/true);
  // 心跳查询失败时终止本轮，不能仅凭会话创建时间执行清理。
  CO_RETURN_ON_ERROR(result);
  // 逐条合并管理端返回的客户端续期记录。
  for (auto &session : result->sessions) {
    // 把管理端十六进制标识转换为与会话索引相同的 UUID。
    auto uuid = Uuid::fromHexString(session.clientId);
    // 无法解析或全零的标识不能作为有效客户端参与合并。
    if (!uuid || *uuid == Uuid::zero()) {
      XLOGF(CRITICAL, "Invalid mgmtd client session {}", session);
      // 只忽略这条异常心跳，继续读取其他客户端。
      continue;
    }
    // 心跳可延长已知客户端的活跃期，也可先于写会话建立跟踪项。
    updateClientTimestamp(*uuid, session.lastExtend);
  }
  // 管理端仍在初始化时返回列表可能不完整，即使已合并部分心跳也暂停清理。
  if (result->bootstrapping) {
    // 以路由未就绪通知上层跳过本代次的失活处置。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, "Mgmtd is bootstrapping");
  }

  // 只有心跳列表就绪后才淘汰历史项，避免初始化期间丢失本机观察起点。
  auto iter = clients_.begin();
  // 逐项检查本轮未再出现的客户端是否已过观察期。
  while (iter != clients_.end()) {
    // 以扫描开始时的双时钟为准，查询耗时不会额外增加失活时长。
    auto dead = iter->second.isDeadAt(snapshot.startedAt, snapshot.steadyStartedAt, config_.session_timeout());
    // 仅当两个来源都未见且已超时时才丢弃历史，仍有会话者留给复扫判断。
    if (!clientsWithSession.contains(iter->first) && dead) {
      // 删除后从返回的下一项继续，不再使用失效迭代器。
      iter = clients_.erase(iter);
    } else {
      // 本项仍需跟踪，保留原发现时间并移向下一项。
      iter++;
    }
  }

  // 两种来源均处理完毕，调用者才可按当前路由决定是否清理。
  co_return Void{};
}

// 复扫实际会话，逐条处理失活客户端遗留项和客户端主动提交的清理请求。
CoTryTask<void> SessionManager::cleanDeadSessions(UtcTime utcTs, SteadyTime steadyTs) {
  // 开关只在复扫前检查，运行中关闭不会中断已开始的这一轮。
  if (!config_.enable()) {
    XLOGF_EVERY_MS(INFO, 60000, "SessionManager cleanup disabled");
    // 禁用视为正常跳过，本代次仍已被消费。
    co_return Void{};
  }

  // 先读入本轮限额内的主动清理标记，用会话编号匹配后续各页。
  auto prune = co_await loadPrune();
  // 任一标记页失败就放弃本轮，避免使用不完整的标记集合。
  CO_RETURN_ON_ERROR(prune);

  // 按分片串行复扫普通写会话，已发布视图并未保存逐条会话内容。
  for (size_t shard = 0; shard < FileSession::kShard; shard++) {
    // 每个分片从头开始，不能沿用上一分片的末键。
    std::optional<FileSession> prev;
    // 逐页推进直到当前分片没有后续记录。
    while (true) {
      // 在开启下一页事务前响应停机，已提交的删除不会回滚。
      if (stop_) co_return makeError(StatusCode::kInterrupted, "stopping");

      // 每页重新读取批量上限，并从上次末键之后继续。
      auto page = co_await loadSessions(shard, prev, config_.scan_batch());
      // 读页失败时中止复扫，尚未进入清理标记删除阶段。
      CO_RETURN_ON_ERROR(page);
      // 在删除会话前复制末条记录，下一页只需它构造排他起点。
      if (!page->sessions.empty()) prev = page->sessions.back();

      // 逐个判断本页会话，命中后等待该条清理事务再继续。
      for (auto &session : page->sessions) {
        // 全零客户端会触发严重日志，此处没有因此跳过该条。
        XLOGF_IF(CRITICAL, session.clientId.uuid == Uuid::zero(), "invalid session {}", session);
        // 默认保留会话，只有超时或命中显式标记才进入清理。
        auto dead = false;
        // The cleanup pass can observe sessions newer than the published scan. A fresh open
        // must not inherit its client's old liveness decision from that earlier scan.
        // 会话本身须在扫描起点前已超时，且客户端已被跟踪并通过双时钟失活判定。
        if (utcTs > session.timestamp && utcTs - session.timestamp > config_.session_timeout() &&
            clients_.contains(session.clientId.uuid) &&
            clients_[session.clientId.uuid].isDeadAt(utcTs, steadyTs, config_.session_timeout())) {
          XLOGF(WARN, "Found expired file session {}", session);
          // 这条会话和所属客户端都已超过宽限期。
          dead = true;
        // 标记只按会话 UUID 匹配，不比较标记与普通会话的客户端编号。
        } else if (prune->contains(session.sessionId)) {
          XLOGF(WARN, "Found file session need prune {}", session);
          // 显式请求可跳过会话年龄和客户端失活判断，但仍须先通过本轮心跳检查。
          dead = true;
        }
        // 未命中两种条件的会话不产生删除或关闭任务。
        if (!dead) continue;

        // 先记录待清理的文件、主机和会话身份，此事件不代表事务已经提交。
        Event(Event::Type::PruneSession)
            .addField("inode", session.inodeId)
            .addField("host", session.clientId.hostname)
            .addField("session", session.sessionId.toHexString())
            .addField("session_ts", session.timestamp.serdeToReadable())
            .log();

        // 结构化追踪保留原客户端及会话时间，便于对应随后可能失败的删除。
        metaEventTraceLog_.append(MetaEventTrace{.eventType = Event::Type::PruneSession,
                                                 .inodeId = session.inodeId,
                                                 .client = session.clientId,
                                                 .extraInfo = session.timestamp.serdeToReadable()});

        // 等待删除和可选时间更新的事务结果，再决定是否安排补充关闭。
        auto result = co_await pruneSession(session);
        // 单条最终失败就停止本轮，避免提前清除尚未处理的请求标记。
        if (result.hasError()) {
          // 只给本次失败的会话计数，前面已提交的条目仍生效。
          pruneFailed.addSample(1);
          XLOGF(ERR, "Prune file session {} failed, result {}", session, result);
          // 向周期任务返回错误，新的扫描代次才有机会再次清理。
          CO_RETURN_ERROR(result);
        }
        // 重读时会话已消失也计作成功，仍按下面的开关决定是否补做关闭。
        pruned.addSample(1);
        // Only after the stamp: an earlier close would remove the session, and the stamp skips
        // sessions already gone, while a close without a length change sets no times.
        // 需要补同步长度时才排队，避免关闭抢先删掉用于判定时间更新的会话。
        if (config_.sync_on_prune_session()) {
          // 队满时复扫在此等待空位，入队后清除标记无需等关闭结果。
          co_await closeWorkers_->enqueue(std::make_unique<CloseTask>(session));
        }
      }
      // 当前分片已到末页才切换分片，空页也由下层保证没有后续。
      if (!page->hasMore) break;
    }
  }

  // 所有普通会话都已复扫后才删除本轮标记，包括未找到对应会话的标记。
  co_return co_await removePrune(*prune);
}

// 分批删除本轮读取的主动清理标记，避免把整轮删除塞入单个事务。
CoTryTask<void> SessionManager::removePrune(const std::map<Uuid, FileSession> &prune) {
  // One transaction per batch keeps each commit far below FDB's size and time limits. A failed
  // batch leaves its records and the later ones to the next round; their sessions are already
  // removed, so that round only removes the records again.
  // 迭代器指向尚未确认提交的第一条标记。
  auto iter = prune.begin();
  // 每轮只提交一段标记，空集合无需创建事务。
  while (iter != prune.end()) {
    // 停机时保留尚未处理的标记供以后重新读取。
    if (stop_) co_return makeError(StatusCode::kInterrupted, "stopping");
    // 固定本批起点，重试时仍删除同一段。
    auto batchBegin = iter;
    // 从起点向后寻找本批不包含的末端位置。
    auto batchEnd = iter;
    // 按当前批量上限或映射末尾中先到者结束划分。
    for (size_t n = config_.prune_batch(); n > 0 && batchEnd != prune.end(); --n) ++batchEnd;
    // 由事务包装器统一处理本批提交和可重试错误。
    auto result = co_await kv::WithTransaction(kv::FDBRetryStrategy{})
                      // 为本段标记单独创建读写事务，不影响前面已提交的批次。
                      .run(kvEngine_->createReadWriteTransaction(), [&](auto &txn) -> CoTryTask<void> {
                        // 遍历固定的半开区间，事务重试也从该批首条重新执行。
                        for (auto it = batchBegin; it != batchEnd; ++it) {
                          // 这里的会话携带特殊 inode 编号，清除的是请求标记键。
                          CO_RETURN_ON_ERROR(co_await it->second.remove(txn));
                        }
                        // 全部清除操作成功交给事务后才允许包装器提交。
                        co_return Void{};
                      });
    // 未获提交确认就停止，若结果不明，下轮重新读标记才能知道哪些仍待删除。
    if (result.hasError()) {
      XLOGF(ERR,
            "Remove prune records failed, {} of {} left, error {}",
            std::distance(iter, prune.end()),
            prune.size(),
            result.error());
      // 本轮直接返回错误，下一轮仍会先复扫普通会话再清除剩余标记。
      CO_RETURN_ERROR(result);
    }
    // 收到成功确认后再越过本批。
    iter = batchEnd;
  }
  // 本轮纳入的标记已全部处理完毕。
  co_return Void{};
}

// 将会话移除和必要的文件时间更新放在同一事务中。
CoTryTask<void> SessionManager::pruneSession(const FileSession &session) {
  // No fallback without the time update: conflicts are transient and succeed on retry or in the
  // next round, while a failing inode read or write is a real incident, not something to hide by
  // dropping the session alone.
  // 固定本次清理的时间策略，重试期间不会因热更新切换分支。
  const auto updateTime = config_.update_time_on_prune();
  // 每条普通会话独立提交，冲突只需重新检查这一条。
  auto txn = kvEngine_->createReadWriteTransaction();
  // 包装器在回调成功后提交，默认策略允许重试提交结果不明的事务。
  co_return co_await kv::WithTransaction(kv::FDBRetryStrategy{})
      // 重试沿用复扫选中的会话，不重新查询心跳或判断超时。
      .run(std::move(txn), [&](IReadWriteTransaction &txn) -> CoTryTask<void> {
        // 禁用时间更新时直接清除会话键，无需加载文件。
        if (!updateTime) co_return co_await session.remove(txn);

        // The client may have written data without a successful sync/close carrying its write
        // time, so treat the pruned write session as a possible write: advance mtime/ctime, which
        // lets timestamp-based change detection notice it. Meta has no write time, so it uses its
        // own clock. Both values strictly increase, even past a future mtime. Length and lazy EOF
        // are left to sync_on_prune_session. Only a session still present is stamped, so a later
        // close or a retry after an unknown commit does not advance them again. Both reads are
        // conflict reads: a concurrent close or owner write retries this transaction.
        // 按文件和会话编号做冲突读，防止并发关闭后仍按扫描旧值更新时间。
        auto exists = co_await FileSession::load(txn, session.inodeId, session.sessionId);
        // 查会话出错不能当成已关闭，交给事务策略判断是否重试。
        CO_RETURN_ON_ERROR(exists);
        // 会话已消失就成功结束，避免提交结果不明后重试再次推进时间。
        if (!exists->has_value()) co_return Void{};
        // 清键后即使 inode 仍存有服务端签发的令牌，截断请求也须通过唯一写会话校验才能用它。
        CO_RETURN_ON_ERROR(co_await session.remove(txn));
        // 在同一事务内重读文件，取得当前类型、不可变标志和时间。
        auto inode = co_await Inode::load(txn, session.inodeId);
        // 文件读取失败时保留错误，不退化成只删除会话。
        CO_RETURN_ON_ERROR(inode);
        // 文件缺失、类型不符或不可变时仍允许提交删除，跳过时间修改。
        if (!inode->has_value() || !(*inode)->isFile() || ((*inode)->acl.iflags & FS_IMMUTABLE_FL)) co_return Void{};
        // 缺少原写入时刻，使用本次尝试的服务端时钟样本。
        auto now = UtcClock::now();
        // 若服务提供粒度回调，先将样本向下对齐。
        if (timeGranularity_) now = now.castGranularity(timeGranularity_());
        // 取样本与旧修改时间加一微秒的较大者，旧值已达上限时饱和。
        SetAttr::advanceAuto((*inode)->mtime, now);
        // 状态变更时间以自身旧值为基准独立推进。
        SetAttr::advanceAuto((*inode)->ctime, now);
        // 文件写入与会话删除一起提交，写入失败会使本次尝试失败。
        co_return co_await (*inode)->store(txn);
      });
}

// 执行一轮全量扫描并按最终状态记录耗时。
CoTask<void> SessionManager::scanTask() {
  // 计时覆盖所有分片读取和最终发布。
  auto guard = sessionScan.record();
  // 等待完整视图构建，任一分片失败都保留旧视图。
  auto result = co_await refreshSnapshot();
  // 按成功或具体错误码结束本轮计量。
  guard.reportWithCode(result ? StatusCode::kOK : result.error().code());
  // 失败只记录日志，下一次周期任务重新发起扫描。
  XLOGF_IF(ERR, !result, "Failed to scan file sessions, {}", result.error());
}

// 将一个分片的会话逐页合并到尚未发布的视图。
CoTryTask<void> SessionManager::scanShard(size_t shard, size_t batch, folly::Synchronized<Snapshot *> &next) {
  // 空游标从该分片首个普通会话开始。
  std::optional<FileSession> prev;
  // 每轮只持有一页结果，直到分片读尽或出现错误。
  while (true) {
    // 每页开始前检查停机，避免继续发起新的范围读。
    if (stop_) co_return makeError(StatusCode::kInterrupted, "stopping");
    // 在汇总锁外等待读页，其他分片可以同时合并结果。
    auto page = co_await loadSessions(shard, prev, batch);
    // 读页失败使整个分片失败，已合并的部分数据不会对外发布。
    CO_RETURN_ON_ERROR(page);
    // 保留最后一个复合键作为下一页的排他起点。
    if (!page->sessions.empty()) prev = page->sessions.back();
    // 仅在合并本页时独占构建锁，防止各分片并发改写同一集合和映射。
    next.withWLock([&](Snapshot *snapshot) {
      // 按实际会话条数累加，同一文件的不同会话各占一条。
      snapshot->sessionCount += page->sessions.size();
      // 逐条提取 GC 需要的文件编号和清理需要的客户端活动时间。
      for (const auto &session : page->sessions) {
        // 异常的零标识只触发日志，仍会参与本页汇总。
        XLOGF_IF(CRITICAL, session.clientId.uuid == Uuid::zero(), "invalid session {}", session);
        // 同一文件只保留一个集合成员，供 GC 按文件查询写者。
        snapshot->writingInodes.insert(session.inodeId);
        // 不同分片上的同一客户端共享一个时间槽。
        auto &timestamp = snapshot->clientTimestamps[session.clientId.uuid];
        // 取最大时间，使分片返回顺序不影响最新活动记录。
        timestamp = std::max(timestamp, session.timestamp);
      }
    });
    // 页已合并且没有后续时结束分片，返回前已释放汇总锁。
    if (!page->hasMore) co_return Void{};
  }
}

// 等所有分片完整读完后一次发布新视图，避免 GC 看到半成品。
CoTryTask<void> SessionManager::refreshSnapshot() {
  // 新视图先由本协程持有，失败时随协程退出释放。
  auto next = std::make_shared<Snapshot>();
  // 以扫描起点标记这代数据，清理不能把扫描耗时算入超时。
  next->startedAt = UtcClock::now();
  // 同时采集单调时刻，GC 用它衡量包括扫描耗时在内的年龄。
  next->steadyStartedAt = SteadyClock::now();
  // Shards run concurrently and add each page to the unpublished snapshot.
  // 同步容器只借用新视图指针，外层共享指针一直保留到分片全部结束。
  folly::Synchronized<Snapshot *> building(next.get());
  // 所有分片沿用本轮开始时读取的分页大小。
  const auto batch = config_.scan_batch();
  // 先收集各片协程，再按配置限制同时运行的数量。
  std::vector<CoTryTask<void>> tasks;
  // 每个普通会话分片对应一个任务。
  tasks.reserve(FileSession::kShard);
  // 为每片传入同一个受锁保护的构建目标。
  for (size_t shard = 0; shard < FileSession::kShard; ++shard) tasks.push_back(scanShard(shard, batch, building));
  // 按窗口并发并等待全部任务结束，之后不再有分片借用构建目标。
  auto results = co_await folly::coro::collectAllWindowed(std::move(tasks), config_.scan_concurrent());
  // 逐项检查分片结果，任一失败都在替换已发布指针前返回。
  for (const auto &result : results) CO_RETURN_ON_ERROR(result);
  // 汇合后再次检查停止标志，已观察到停机就放弃发布。
  if (stop_) co_return makeError(StatusCode::kInterrupted, "stopping");
  // 在发布锁内一起计算代次和交换指针，读者只能取到完整的新旧视图。
  auto previous = snapshot_.withWLock([&](auto &current) {
    // 第一代从一开始，零保留给尚未消费任何视图的清理任务。
    next->generation = current ? current->generation + 1 : 1;
    // 将旧指针带出临界区，避免在发布锁内析构大集合。
    return std::exchange(current, next);
  });
  // Releasing a large inode set must not hold up GC readers of the new snapshot.
  // 在锁外放弃旧视图引用，仍持有它的 GC 或清理任务可继续使用。
  previous.reset();
  // 只在成功发布后更新整轮写会话总量。
  writeSessions.set(next->sessionCount);
  // 按去重后的集合大小报告涉及的文件数。
  writeSessionInodes.set(next->writingInodes.size());
  // 客户端数只来自本次扫描，尚未合并心跳。
  writeSessionClients.set(next->clientTimestamps.size());
  // 把成功发布时间换算成 UTC 秒，与视图中的扫描起点区分。
  sessionScanLastSuccess.set(UtcClock::now().toMicroseconds() / 1000000);
  co_return Void{};
}

// 基于尚未消费的完整扫描更新本机存活表，并按当前路由决定是否负责删除。
CoTask<void> SessionManager::cleanupTask() {
  // 复制共享指针后释放发布锁，后续等待心跳时仍持有同一代视图。
  auto view = snapshot();
  // 停机、尚无成功扫描或本代已处理时均不再执行维护。
  if (stop_ || !view || view->generation == cleanupGeneration_) co_return;
  // Never repeat a liveness decision using an old scan after a failed maintenance pass.
  // 在任何异步操作前记下已消费代次，失败也需等待下一次成功扫描。
  cleanupGeneration_ = view->generation;
  // 每个 Meta 都先合并本地扫描和管理端心跳，保留自己的观察历史。
  auto update = co_await updateActiveClients(*view);
  // 缺少可靠心跳视图时不进入清理，即使本机是首个节点。
  if (!update) {
    XLOGF(ERR, "Failed to update active client list, {}", update);
    // 保留已合并的活动记录，结束本代次处理。
    co_return;
  }
  // 各节点独立按本机路由选编号最小的活跃 Meta，路由视图不同时可能选出不同节点。
  if (isFirstMeta(*mgmtd_, nodeId_)) {
    XLOGF(INFO, "MetaServer {} is first active meta, clean dead sessions", nodeId_);
    // 用同一视图的两种起始时间复扫，避免维护延迟使更多会话越过超时线。
    auto clean = co_await cleanDeadSessions(view->startedAt, view->steadyStartedAt);
    // 清理失败不回退代次，已经提交的事务也不撤销。
    XLOGF_IF(ERR, !clean, "Failed to clean dead sessions, {}", clean);
  }
  co_return;
}

// 从特殊 inode 的键范围分页读取客户端提交的清理标记。
CoTryTask<std::map<Uuid, FileSession>> SessionManager::loadPrune() {
  // Read in pages, each in its own transaction: a single read of every record could outlive
  // FDB's transaction time limit and fail on every retry.
  // 固定本轮可纳入的最大标记数，剩余标记留给后续轮次。
  const size_t maxRecords = config_.prune_max_per_round();
  // 用会话 UUID 索引标记，同时保留删除特殊键所需的完整记录。
  std::map<Uuid, FileSession> prune;
  // 首次从特殊前缀起读，后续按上一页最后的 UUID 续读。
  std::optional<Uuid> prev;
  // 即使还有更多页，达到本轮预算后也停止收集。
  while (prune.size() < maxRecords) {
    // 停机时放弃内存中的部分集合，数据库标记仍未删除。
    if (stop_) co_return makeError(StatusCode::kInterrupted, "stopping");
    // 页大小同时受单次读取上限和本轮剩余额度限制。
    const auto limit = std::min<size_t>(config_.prune_batch(), maxRecords - prune.size());
    // 每一页独立重试，不要求跨页保持同一读取版本。
    auto page = co_await kv::WithTransaction(kv::FDBRetryStrategy{})
                    // 只读事务只取本页，收集期间不修改标记。
                    .run(kvEngine_->createReadonlyTransaction(), [&](auto &txn) -> CoTryTask<FileSession::ScanResult> {
                      // 首次包含范围起点，之后排除上次已返回的末键。
                      co_return co_await FileSession::listPrunePage(txn, prev, limit);
                    });
    // 任一页失败都不把已读的部分标记交给复扫。
    CO_RETURN_ON_ERROR(page);
    // 逐条接管本页记录，并按数据库返回的顺序推进游标。
    for (auto &session : page->sessions) {
      // 移动记录前保存编号，最后一个编号决定下页起点。
      prev = session.sessionId;
      // 保留标记自身的特殊文件编号，方便稍后按原键删除。
      prune.emplace(session.sessionId, std::move(session));
    }
    // 范围已读尽就提前结束，不为凑满配额再开事务。
    if (!page->hasMore) break;
  }
  XLOGF_IF(INFO, !prune.empty(), "SessionManager found {} sessions to prune", prune.size());
  // 将完整的本轮集合交给清理复扫，读取本身不会消费持久化标记。
  co_return prune;
}

// 为快照构建和清理复扫提供同一套普通会话分页读取逻辑。
CoTryTask<FileSession::ScanResult> SessionManager::loadSessions(size_t shard,
                                                                std::optional<FileSession> prev,
                                                                size_t batch) {
  // 每次调用只重试当前页，成功后由上层保存续读位置。
  co_return co_await kv::WithTransaction(kv::FDBRetryStrategy{})
      // 在独立只读事务中执行范围查询，上页事务无需继续存活。
      .run(kvEngine_->createReadonlyTransaction(), [&](auto &txn) -> CoTryTask<FileSession::ScanResult> {
        // 在重试回调内计数，读同一页多次也会产生多个样本。
        sessionScanPages.addSample(1);
        // 按分片和上一条复合键读取，底层拒绝声称还有后续的空页。
        co_return co_await FileSession::scanPage(txn, shard, prev, batch);
      });
}

}  // namespace hf3fs::meta::server
