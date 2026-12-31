#include "ReadSessionManager.h"

#include <chrono>

#include "common/monitor/Recorder.h"
#include "meta_cache_directory/client/ReadSessions.h"

namespace hf3fs::meta::server {
namespace {
// 按时间超前或采样过旧区分被 Meta 拦截的批次数。
monitor::CountRecorder rejectedReadReports("meta_server.read_session_report_rejected");

// 把强类型编号转换为目录接口接收的整数序列，同时保留位置关系。
std::vector<uint64_t> toIds(const std::vector<InodeId> &inodes) {
  std::vector<uint64_t> ids;
  // 为整批编号预留空间，转换过程中无需按分片重排。
  ids.reserve(inodes.size());
  // 重复编号也逐个保留，便于查询结果按原下标回填。
  for (auto inode : inodes) ids.push_back(inode.u64());
  return ids;
}
}  // namespace

// 仅保存外部依赖，读者的续期和过期都留给目录服务。
ReadSessionManager::ReadSessionManager(const ReadSessionConfig &config,
                                       meta_cache_directory::client::ReadSessionClient *client)
    : config_(config),
      client_(client) {}

// 将配置时长转换成目录答复携带的保护期单位。
uint32_t ReadSessionManager::ttlSeconds() const {
  // 不足一秒的尾数也算一秒，避免截短要求的保护期。
  return static_cast<uint32_t>(std::chrono::ceil<std::chrono::seconds>(config_.ttl()).count());
}

// 在任何分片收到请求前先排除非法编号和失效的采样。
CoTryTask<ReportReadSessionsRsp> ReadSessionManager::report(const ReportReadSessionsReq &req) {
  // 只检查编号是否超过 normalMax()，不查 inode 是否存在或仍有打开的句柄。
  CO_RETURN_ON_ERROR(req.valid());
  // 用同一个接收端时刻比较批次的过去和未来两个边界。
  const auto now = UtcClock::now();
  // TTL starts at the directory's receipt. observedAt is only a freshness gate, rejecting
  // old or future batches before they can renew protection with a new receipt timestamp.
  // 容许客户端时钟最多领先五秒，恰好五秒仍可接受。
  const bool future = req.observedAt > now + 5_s;
  // 采样年龄恰好等于上限仍可转发，目录按自身接收时刻向上取整到秒后计算到期时间。
  if (future || now - req.observedAt > config_.max_report_age()) {
    // 按超前或过期记一次拒绝，计量单位为批次。
    rejectedReadReports.addSample(1, {{monitor::TagKey::kTag, future ? "future" : "stale"}});
    // 向上报方返回参数错误，此时还没有目录写入。
    co_return makeError(StatusCode::kInvalidArg, "read-session report is stale or has a future timestamp");
  }
  // 缺少目录客户端时返回未就绪，不能把本地收到请求视为续期成功。
  if (!client_) co_return makeError(MetaCode::kReadSessionNotReady, "read sessions require the meta cache directory");
  // 旁路分片跳过不报错，缺少许可或发送失败则返回未就绪，已成功的续期不回滚。
  CO_RETURN_ON_ERROR(co_await client_->report(toIds(req.inodes)));
  // 成功应答不携带逐项到期时间，客户端仍需周期上报。
  co_return ReportReadSessionsRsp{};
}

// 为本机 GC 保留部分答复，让同页其他文件仍能继续接受回收检查。
CoTryTask<ReadSessionManager::CheckResult> ReadSessionManager::check(std::vector<InodeId> inodes) {
  // 没有可查询的目录时整批失败，阻止 GC 把未知当作空闲。
  if (!client_) co_return makeError(MetaCode::kReadSessionNotReady, "read sessions require the meta cache directory");
  // 目录首次观察到当前实例后须等满一个 TTL 才能答复，旁路分片在查询时也算缺答。
  auto answers = co_await client_->query(toIds(inodes), ttlSeconds());
  // 分片错误和有效答复可以并存，需要区分局部失败与全部不可用。
  if (answers.firstError) {
    // 只要有一项可用就保留结果向量，不能因首错丢弃其他分片的答复。
    bool any = false;
    // 占用和空闲都算有效答复，只有空槽表示未知。
    for (const auto &answer : answers.states) any = any || answer.has_value();
    // 若所有槽位都为空，把首个目录错误交给 GC 处理。
    if (!any) co_return makeError(std::move(*answers.firstError));
  }
  // 移交包含空槽的向量，GC 跳过无答复项并继续处理其他文件。
  co_return CheckResult{std::move(answers.states)};
}

// 兼容仍按剩余秒数判断读保护的旧版 Meta 查询。
CoTryTask<QueryReadSessionsRsp> ReadSessionManager::query(const QueryReadSessionsReq &req) {
  // 与上报共用编号校验，禁止将虚拟编号送入目录分片。
  CO_RETURN_ON_ERROR(req.valid());
  // 无目录时明确报未就绪，避免返回全零误导旧版回收方。
  if (!client_) co_return makeError(MetaCode::kReadSessionNotReady, "read sessions require the meta cache directory");
  // 按本机要求的保护期请求状态，目录客户端负责恢复原序。
  auto answers = co_await client_->query(toIds(req.inodes), ttlSeconds());
  // 旧协议没有未知状态，任何分片失败都不能构造完整应答。
  if (answers.firstError) co_return makeError(std::move(*answers.firstError));
  QueryReadSessionsRsp rsp;
  // 告知对端本次查询所核对的完整保护期。
  rsp.ttlSeconds = ttlSeconds();
  // The directory answers only held or idle. A full TTL bounds the remaining time, so a
  // previous-release peer rechecks a held inode no earlier than needed.
  // 为每个输入编号保留一个剩余时间位置。
  rsp.remainingSeconds.reserve(answers.states.size());
  // 所有分片都已通过校验，此处可以逐项解引用。
  for (auto answer : answers.states)
    // 目录只返回状态，持有项填配置的整秒 TTL，无法据此还原实际到期时刻。
    rsp.remainingSeconds.push_back(*answer == ReadSessionState::kHeld ? rsp.ttlSeconds : 0);
  // 将按请求顺序编码的时间向量返回给旧版调用方。
  co_return rsp;
}

}  // namespace hf3fs::meta::server
