#include "meta_cache_directory/client/Writer.h"

#include <algorithm>
#include <folly/Random.h>
#include <folly/experimental/coro/Sleep.h>
#include <map>

#include "common/monitor/Recorder.h"
#include "common/utils/MagicEnum.hpp"

namespace hf3fs::meta_cache_directory::client {
namespace {

// 统计整批登记失败或逐项检查中发现的失败。
monitor::CountRecorder beginFailed("meta_cache_directory.client.begin_failed");
// 只统计经 Writer 准备且全部分片旁路的成功提交。
monitor::CountRecorder bypassCommits("meta_cache_directory.client.bypass_commit");
// 统计提交成功且有目录登记的尝试。
monitor::CountRecorder registeredCommits("meta_cache_directory.client.registered_commit");
// 记录准备时取不到有效写许可的次数。
monitor::CountRecorder permitMissing("meta_cache_directory.client.permit_missing");
// 每次前台完成通知存在失败时计一次。
monitor::CountRecorder finishFailed("meta_cache_directory.client.finish_failed");
// 按原因累计留给目录自行恢复的登记项数。
monitor::CountRecorder finishAbandoned("meta_cache_directory.client.finish_abandoned");

}  // namespace

// 为未提供专用配置的写入器保留稳定的默认配置对象。
const Writer::Config Writer::kDefaultConfig;

// 保存外部依赖的引用，直到所有已受理写入收尾后才能销毁它们。
Writer::Writer(Directory &directory, ControlView &view, const Config &config)
    : directory_(directory),
      view_(view),
      config_(config) {}

// 析构不等待协程，仍有在途计数意味着调用方未完成排空。
Writer::~Writer() {
  XLOGF_IF(DFATAL, activeCommits_, "Writer destroyed with active attempts; call co_await stop() first");
}

// 返回屏蔽外层取消的停机任务，避免调用者提前销毁目录依赖。
CoTask<void> Writer::stop() {
  // Accepted attempts and foreground RPCs must reach a terminal outcome before
  // their dependencies can be destroyed, even if the caller is cancelled.
  // 使用空取消令牌让等待持续到最后一个尝试释放。
  return folly::coro::co_withCancellation(folly::CancellationToken{}, stopImpl());
}

// 先封闭新请求入口，再等待受理过的请求归零。
CoTask<void> Writer::stopImpl() {
  {
    // 与 prepare 共用互斥锁，使停机与受理计数有明确先后。
    std::lock_guard lock(mutex_);
    // 关闭后新请求会在增加计数前被拒绝。
    accepting_ = false;
  }
  // 每次醒来重新检查，直到所有尝试都已交还计数。
  while (true) {
    {
      // 与 release 同步读取剩余数，不把锁带入休眠。
      std::lock_guard lock(mutex_);
      // 入口已关闭，计数归零后不会再增长。
      if (activeCommits_ == 0) break;
    }
    // 释放锁后挂起一毫秒，允许提交路径并发完成和释放。
    co_await folly::coro::sleep(std::chrono::milliseconds(1));
  }
  // 唤回等待停机的调用方。
  co_return;
}

// 移动时把在途计数的唯一释放责任与登记数据一起交接。
Writer::Attempt &Writer::Attempt::operator=(Attempt &&other) noexcept {
  // 自赋值时避免提前释放自己的计数。
  if (this != &other) {
    // 目的对象若仍绑定旧尝试，先退回旧计数，未通知的登记依赖服务端恢复。
    if (writer_) writer_->release(*this);
    // 置空源指针使源对象析构不再重复扣减。
    writer_ = std::exchange(other.writer_, nullptr);
    // 一并接管可能需要发送完成通知的登记。
    completions_ = std::move(other.completions_);
    // 保留每个许可最初的截止时间，供提交前复查。
    permits_ = std::move(other.permits_);
  }
  return *this;
}

// 生命周期结束时释放本地占用，不推断业务提交结果。
Writer::Attempt::~Attempt() {
  // 已移动或已解绑的尝试没有计数可退。
  if (writer_) writer_->release(*this);
}

// 在原生提交前复查全部分片，旁路许可也受截止时间限制。
bool Writer::Attempt::permitsValid() const {
  // 任何一个许可过期都要求放弃本次登记。
  return std::all_of(permits_.begin(), permits_.end(), [](const Permit &permit) { return permit.valid(); });
}

// 判断能否把本次点写的内容直接当作缓存候选值。
bool Writer::Attempt::allowsCommitValueCache() const {
  // 必须实际取得许可，且每个分片都满足相同的安全条件。
  return !permits_.empty() && std::all_of(permits_.begin(), permits_.end(), [](const Permit &permit) {
    // 旁路没有目标，无法依赖服务端的同版本保护。
    const auto *target = permit.writeTarget();
    // 只写阶段取得的许可不足以回填，旧旁路写仍可能与本次写入共用激活时的下限版本。
    return target && target->commitValueCache && permit.canCacheRead();
  });
}

// 从在途集合中移除一个尝试，停机循环据此判断何时结束。
void Writer::release(Attempt &attempt) {
  // 计数变更与停机检查、受理新请求使用同一把锁。
  std::lock_guard lock(mutex_);
  // 最后一次释放会让下一轮停机检查通过。
  --activeCommits_;
  // 清除绑定，避免同一尝试再次释放。
  attempt.writer_ = nullptr;
}

// 仅发送一次前台完成通知，不以通知结果覆盖业务结果。
CoTask<void> Writer::finish(Attempt &attempt) {
  // 在移交向量前保存预期应答数，供检查部分失败。
  const auto count = attempt.completions_.size();
  // 全旁路或所有登记均确定未发出时无需 RPC。
  if (!count) co_return;
  // Each request belongs to this transaction. A failure leaves only server
  // recovery responsible for the affected registrations; there is no retry.
  // 接管批次并捕获异步异常，避免通知错误改变原生提交结论。
  auto tried = co_await folly::coro::co_awaitTry(directory_.finishBatch(std::move(attempt.completions_)));
  // 默认整批未确认，只有数量匹配的逐项答复能缩小失败范围。
  size_t failed = count;
  // 调用抛出异常时无法确认哪些登记已结束。
  if (tried.hasException()) {
    XLOGF_EVERY_MS(WARN, 1000, "Cache finish threw: {}", tried.exception().what());
  } else {
    // 正常返回仍可能携带整批错误或逐项失败。
    auto &finished = tried.value();
    // 只有应答与请求一一对应时才信任逐项状态。
    if (finished && finished->size() == count) {
      // 成功项无需恢复，累计仍未确认的登记数。
      failed = std::count_if(finished->begin(), finished->end(), [](const auto &item) { return !item; });
    }
  }
  // 每项均已确认时结束前台收尾。
  if (!failed) co_return;
  // 批次失败计一次，另按项数记录恢复负担。
  finishFailed.addSample(1);
  // 未确认的登记若仍活跃，将由分片恢复流程清理。
  finishAbandoned.addSample(failed, {{monitor::TagKey::kTag, "finish_failed"}});
  XLOGF_EVERY_MS(WARN, 1000, "Leaving {} cache registrations to server recovery after finish failure", failed);
}

// 在声明事务冲突和发起登记前先取得一份在途计数。
CoTryTask<Writer::Attempt> Writer::prepare(kv::IReadWriteTransaction &transaction,
                                           std::span<const Dependency> dependencies) {
  {
    // 把检查受理开关和增加计数放在同一临界区，防止停机漏等。
    std::lock_guard lock(mutex_);
    // 停机后直接拒绝，尚未修改事务的冲突集。
    if (!accepting_) co_return makeError(RPCCode::kRequestRefused, "cache writer is stopped");
    // 从准备阶段开始计数，覆盖后续业务提交及完成通知。
    ++activeCommits_;
  }
  // 用局部对象接收逐步建立的许可和登记。
  Attempt attempt;
  // 绑定释放责任，使失败返回也能经析构归还计数。
  attempt.writer_ = this;
  // Own begin through its terminal outcome, including a lost ACK. The caller
  // checks cancellation again before starting the business commit.
  // 同时接住异常和普通错误，两条失败路径都要清理可能送达的登记。
  auto prepared = co_await folly::coro::co_awaitTry(
      // 屏蔽外层取消直到登记获得终态，业务提交前由事务再次检查取消。
      folly::coro::co_withCancellation(folly::CancellationToken{}, prepareImpl(transaction, dependencies, attempt)));
  // 部分登记可能已经到达目录，此时尚未执行原生提交。
  if (prepared.hasException()) {
    // An exception also leaves already-submitted begins uncertain, while this
    // business transaction is known not to have reached commit yet.
    // 以空上界尝试关闭所有可能已生效的登记，不在本次准备中重发 begin。
    co_await abandon(std::move(attempt));
    // 等待清理后继续传播原始异常。
    prepared.exception().throw_exception();
  }
  // 提取准备协程返回的业务状态。
  auto &result = prepared.value();
  // 普通失败同样可能发生在多个分片已登记之后。
  if (!result) {
    // 移交尝试并等待前台撤销通知结束。
    co_await abandon(std::move(attempt));
    // 返回原错误，已向业务事务追加的读冲突不会随登记一起撤销。
    co_return makeError(std::move(result).error());
  }
  // 将计数和登记所有权转给事务，直至完成或放弃。
  co_return std::move(attempt);
}

// 为整个写集固定恢复屏障，再把各分片登记合批发出。
CoTryTask<void> Writer::prepareImpl(kv::IReadWriteTransaction &transaction,
                                    std::span<const Dependency> dependencies,
                                    Attempt &attempt) {
  // 按依赖种类与键计算桶号，排序去重以免同桶重复登记。
  const auto buckets = Dependency::buckets(dependencies);
  // Read once per attempt: the fences declared below and the commit fence
  // carried by registrations must agree with the FATAL check further down.
  // 本次只取一次旁路开关，确保声明冲突与后续许可检查采用相同规则。
  const bool skipFences = config_.unsafe_skip_bypass_write_fences();

  // Fix the commit fence once per attempt. A hot configuration change must
  // not replace the fence of an already registered transaction. The read
  // version is fixed first so that the fences declared below cover every
  // registration or activation from here on. With the fences skipped nothing
  // can be registered (a non-BYPASS permit is fatal), so neither the read
  // version nor a commit fence is needed and no FDB request is made here.
  // 同一业务提交涉及的所有登记共用一个恢复依据。
  CommitFence commitFence;
  // 只有显式跳过旁路屏障时才省略读版本和冲突声明。
  if (!skipFences) {
    // 在登记前固定业务读版本，使之后的控制变更能与事务发生冲突。
    auto readVersion = co_await transaction.getReadVersion();
    // 取版本失败时尚未发送任何登记。
    CO_RETURN_ON_ERROR(readVersion);
    // 排除负版本，防止转无符号数后产生无效上界。
    if (*readVersion < 0) co_return makeError(StatusCode::kInvalidArg, "invalid transaction read version");
    // 读取部署保证的版本跨度，单位是版本号差值。
    const auto gap = config_.max_write_transaction_life_versions();
    // 非零跨度允许目录在恢复时直接采用保守上界。
    if (gap) {
      // 先检查跨度再做减法，确保相加后仍在合法版本范围内。
      if (gap >= kVersionLimit || uint64_t(*readVersion) >= kVersionLimit - gap)
        // 超界配置无法提供可编码的恢复上界，拒绝准备。
        co_return makeError(StatusCode::kInvalidArg,
                            "cache write commit version bound exceeds the cache version range");
      // 用固定读版本加最大跨度得到可能提交的最高版本。
      commitFence = CommitFence::version(uint64_t(*readVersion) + gap);
    } else {
      // 未配置跨度时随机选取令牌，恢复时由控制存储提交屏障取得上界。
      commitFence = CommitFence::token(folly::Random::rand32(kFenceTokenCount));
    }
  }

  // Every write path, including BYPASS, declares the lifecycle fence (the
  // control key) of each shard before any registration; a token fence adds its
  // own key from the independent fence keyspace. The unsafe switch drops both.
  // 用分片号聚合同一逻辑分片内变化的桶。
  std::map<uint32_t, std::vector<uint64_t>> shards;
  // 每个去重桶只进一个分片的登记列表。
  for (auto bucket : buckets) shards[Layout::shardFor(bucket)].push_back(bucket);
  // 常规路径即使最终全部旁路也要保护分片生命周期。
  if (!skipFences) {
    // 对每个涉及的分片分别声明一次读冲突。
    for (const auto &[shard, changed] : shards)
      // 并发激活等控制键写入可使旧读版本的业务提交冲突，声明失败立即返回。
      CO_RETURN_ON_ERROR(co_await transaction.addReadConflict(ControlKeys::control(shard)));
    // 非空写集使用令牌屏障时还需要一个独立冲突键。
    if (!shards.empty() && !commitFence.isVersion())
      // 服务端恢复会写同一令牌键，阻止旧事务越过恢复屏障提交。
      CO_RETURN_ON_ERROR(co_await transaction.addReadConflict(ControlKeys::fence(commitFence.value)));
  }

  // Each shard gets its own attempt id for independent completion. The server
  // also supports sharing an attempt id across shards via (attempt, shard).
  // 为每项分片登记产生可独立完成的客户端序号。
  auto nextId = [this]() -> Result<AttemptId> {
    // 多个事务共用写入器，分配序号时必须互斥。
    std::lock_guard lock(mutex_);
    // 达到最大值时拒绝分配，避免回绕重用旧登记身份。
    if (nextAttempt_ == UINT64_MAX) return makeError(RPCCode::kRequestRefused, "attempt sequence exhausted");
    // 客户端标识与从一开始的序号共同标识尝试。
    return AttemptId{clientId_, ++nextAttempt_};
  };

  // Collect every registration first, then send once as a batch (the RPC
  // client splits it per server). No failure retries begin in this attempt.
  // 收齐全部非旁路目标再交给目录层按地址拆批。
  std::vector<Registration> registrations;
  // 每轮用该分片的写许可决定是否需要登记。
  for (auto &[shard, changed] : shards) {
    // The permit is the only authorization source; never read F in the
    // business transaction. Wait for the next refresh instead.
    // 每片独立取当前许可，刷新可能穿插其间，提交前要逐一复查这些副本的期限。
    auto permit = view_.permit(shard);
    // 首轮刷新尚未提供许可或旧许可已过期时不能继续。
    if (!permit) {
      permitMissing.addSample(1);
      // 交给上层重试，等待控制视图发布有效许可。
      co_return makeError(TransactionCode::kRetryable, "no valid cache write permit; refresh pending");
    }
    // 先保存副本，确保旁路分片也参与提交前的期限复查。
    attempt.permits_.push_back(*permit);
    // 只有旁路许可没有目录目标。
    const auto *descriptor = permit->writeTarget();
    // Skipped fences leave nothing to fence an activation against this write,
    // and registration also needs the token a BYPASS write never declares.
    // 省略冲突却遇到需要登记的目标会失去恢复保护，按致命配置错误处理。
    XLOGF_IF(FATAL,
             skipFences && descriptor,
             "unsafe_skip_bypass_write_fences is enabled but cache shard {} is {}",
             shard,
             magic_enum::enum_name(permit->control->mode));
    // 旁路只省略目录登记，常规路径的控制键冲突仍然保留。
    if (!descriptor) continue;  // BYPASS: commit directly
    // 为该目标分配独立的登记身份。
    auto id = nextId();
    // 序号耗尽时整个批次尚未发出。
    CO_RETURN_ON_ERROR(id);
    // 移交本片变更桶，并附上目标实例与整笔事务共用的屏障。
    registrations.push_back(Registration{*descriptor, *id, std::move(changed), commitFence});
  }
  // 没有需要登记的分片即可返回，由事务继续复查许可。
  if (registrations.empty()) co_return Void{};

  // Preserve every possible registration until the response identifies items
  // that never reached a transport. Lost ACKs still require completion.
  // 发送前为所有可能到达的登记准备完成通知。
  for (const auto &registration : registrations)
    // 初始上界为空，业务未开始时可直接用它撤销登记。
    attempt.completions_.push_back(Completion{registration.descriptor, registration.attempt, std::nullopt});
  // 保存预期结果数，发送后请求数组已移交。
  const auto count = registrations.size();
  // 等待各服务端的登记结果，成功项对应的桶已发布锁标记。
  auto begun = co_await directory_.beginBatch(std::move(registrations));
  // 整批失败时不能排除部分登记已生效。
  if (!begun) {
    beginFailed.addSample(1);
    // 保留全部完成项，让外层放弃路径逐项通知。
    co_return makeError(begun.error());
  }
  // 应答长度不匹配时无法安全地按下标筛选完成项。
  if (begun->size() != count) {
    beginFailed.addSample(1);
    // 返回损坏错误，仍按全部可能送达处理。
    co_return makeError(StatusCode::kDataCorruption, "cache directory begin batch size mismatch");
  }

  // 只向上返回首个错误，但必须检查其余项的发送状态。
  std::optional<Status> beginError;
  // 计数同时指向原地压缩后下一个可写位置。
  size_t pending = 0;
  // 逐项区分确定未发出和可能已登记，不能仅根据成功与否判断。
  for (size_t index = 0; index < count; ++index) {
    // 使用目录层恢复到原请求顺序的状态。
    const auto &item = (*begun)[index];
    // 丢失应答或收到服务端拒绝时仍保留完成项，只有确定未发送的项才可删去。
    if (item.mayHaveRegistered) {
      // 跳过此前确定未发送的空位，避免在下标相同时自移动。
      if (pending != index) attempt.completions_[pending] = std::move(attempt.completions_[index]);
      // 推进保留区间，供失败清理或成功提交后使用。
      ++pending;
    }
    // 只有返回成功且可能已发送才算有效确认。
    if (item.status && item.mayHaveRegistered) continue;
    // 失败状态和自相矛盾的成功状态都计入失败。
    beginFailed.addSample(1);
    // 后续错误不覆盖最早发现的原因。
    if (!beginError) {
      // 确认未发送却报告成功表示协议结果损坏，否则沿用原错误。
      beginError = item.status ? Status(StatusCode::kDataCorruption, "unsent cache registration reported success")
                               : item.status.error();
    }
  }
  // 删除确定未发送的项，避免为其发出多余的完成通知。
  attempt.completions_.resize(pending);
  // 部分失败也禁止业务提交，外层将对保留项执行放弃。
  if (beginError) co_return makeError(*beginError);
  // 所有需登记分片均已确认，可交回事务做最后检查。
  co_return Void{};
}

// 接管已调用原生提交的尝试，按确定程度选择通知或留待恢复。
CoTask<CommitOutcome> Writer::complete(Attempt attempt,
                                       kv::IReadWriteTransaction &transaction,
                                       const Result<Void> &committed) {
  // 已调用原生提交，冲突等明确未生效的错误可撤销登记，取消或网络错误按未知处理。
  auto outcome = kv::classifyCommitOutcome(committed, true);
  // 成功写入需要把实际提交版本作为目录的写入上界。
  if (outcome == CommitOutcome::Committed) {
    // 从同一业务事务取版本，不能用准备阶段的读版本代替。
    auto version = transaction.getCommittedVersionResult();
    // 有非负版本才可填写完成项。
    if (version && *version >= 0) {
      // 一次业务提交的各分片共享同一提交版本。
      for (auto &completion : attempt.completions_) completion.upperBound = uint64_t(*version);
    // 已登记却缺少提交版本时，空上界会错误地表示未写入。
    } else if (!attempt.completions_.empty()) {
      XLOGF(DFATAL, "Committed cache write has no version: {}", version ? "negative" : version.error().describe());
      // 仅把目录收尾降为未知，保留业务成功结果，仍活动的登记由服务端按原屏障恢复。
      outcome = CommitOutcome::Unknown;
    }
    // 按是否有登记区分成功的业务提交，与完成通知是否成功无关。
    (attempt.completions_.empty() ? bypassCommits : registeredCommits).addSample(1);
  }
  // 已提交携带上界，确定无效果则保留空上界。
  if (outcome != CommitOutcome::Unknown) {
    // 屏蔽取消并等待一次前台通知，服务端在最后一位写者退出后才发布版本。
    co_await folly::coro::co_withCancellation(folly::CancellationToken{}, finish(attempt));
  } else {
    // No client-side barrier or guessed upper bound: only the server can
    // recover this registration using the fence recorded by begin.
    // 未知结果不发送猜测的版本，记录待服务端按版本或令牌恢复的项数。
    finishAbandoned.addSample(attempt.completions_.size(), {{monitor::TagKey::kTag, "unknown"}});
  }
  // 返回目录协议使用的分类，事务仍向业务层返回原提交结果。
  co_return outcome;
}

// 原生提交尚未开始，所有可能送达的登记均可以空上界结束。
CoTask<void> Writer::abandon(Attempt attempt) {
  // 屏蔽取消直到通知结束，若服务端先接受 finish，就在关闭记录保留期内拒绝迟到的 begin。
  co_await folly::coro::co_withCancellation(folly::CancellationToken{}, finish(attempt));
}

}  // namespace hf3fs::meta_cache_directory::client
