#include "meta_cache_directory/client/ReadSessions.h"

#include <algorithm>
#include <array>
#include <fmt/format.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"

namespace hf3fs::meta_cache_directory::client {
namespace {
// 按整批上报计失败次数，同一批多个分片失败只记一次。
monitor::CountRecorder reportFailed("meta_cache_directory.client.read_session_report_failed");
// 统计存在未答项的查询批次。
monitor::CountRecorder queryUnanswered("meta_cache_directory.client.read_session_query_unanswered");
}  // namespace

// 在一次遍历中为每个可路由分片建立请求，并保留恢复输入顺序的下标。
std::vector<ReadSessionClient::Group> ReadSessionClient::group(std::span<const uint64_t> inodes,
                                                               std::vector<size_t> &missing,
                                                               std::vector<size_t> &bypassed) const {
  // One snapshot names every owner, so a batch never mixes generations.
  // 固定快照直到描述符复制完毕，避免刷新途中改变同一批的目标实例。
  const auto snapshot = view_.snapshot();
  // Per shard: a group index, or one of the states below.
  // 非负数引用分组，三个负值区分尚未查找、无许可和旁路。
  constexpr int32_t kUnseen = -1, kMissing = -2, kBypassed = -3;
  // 用分片号直接索引路由结果，同一分片只需查一次许可。
  std::array<int32_t, Layout::shardCount()> slot;
  // 首次遇到每个分片时才确定其状态。
  slot.fill(kUnseen);
  // 只为有目录目标的分片分配请求组。
  std::vector<Group> groups;
  // 按位置遍历以保留重复编号，查询结果也逐位置返回。
  for (size_t position = 0; position < inodes.size(); ++position) {
    // 使用会话布局映射 inode，服务端按相同规则校验归属。
    const auto shard = ReadSessionLayout::shardOf(inodes[position]);
    // 同分片后续编号复用首次查询结果。
    if (slot[shard] == kUnseen) {
      // 续报和查询都按写目标路由，分片处于只写或排空阶段也会联系记录中的实例。
      auto permit = snapshot->permit(shard);
      // 快照未提供有效许可时无法判断应向哪个实例发送。
      if (!permit) {
        // 记住缺失状态，后续同分片编号也进入失败列表。
        slot[shard] = kMissing;
      // 有效许可也可能明确表示旁路，包括没有控制记录的隐式旁路。
      } else if (permit->bypass()) {
        // 单独标记旁路，让上报可以忽略而查询仍拒绝给出空闲结论。
        slot[shard] = kBypassed;
      } else {
        // 记录即将追加的组下标，后续扩容不会使下标失效。
        slot[shard] = static_cast<int32_t>(groups.size());
        // 复制实例描述符，分组返回后无需继续持有控制快照。
        groups.push_back(Group{*permit->writeTarget(), {}, {}});
      }
    }
    // 按缓存的路由状态分流本次输入。
    if (slot[shard] == kMissing) {
      // 记录无法取得许可的位置，上报和查询都要报告错误。
      missing.push_back(position);
    // 旁路时没有可接收会话的目标。
    } else if (slot[shard] == kBypassed) {
      // 保存原下标供查询识别缺答，避免构造无目标的 RPC。
      bypassed.push_back(position);
    } else {
      // 取出本分片共享的请求组。
      auto &target = groups[slot[shard]];
      // 追加服务端需要逐项处理的原始编号。
      target.inodes.push_back(inodes[position]);
      // 同步追加回填下标，使两列始终等长。
      target.positions.push_back(position);
    }
  }
  // 只返回需要实际发送的组。
  return groups;
}

// 将通过 Meta 时间检查的会话续报交给各分片，保留首个失败原因。
CoTryTask<void> ReadSessionClient::report(std::span<const uint64_t> inodes) {
  std::vector<size_t> missing, bypassed;
  // 旁路位置不参与发送，也不会单独导致上报失败。
  auto groups = group(inodes, missing, bypassed);
  // 先记录路由错误，仍尽力向其余分片续报。
  std::optional<Status> firstError;
  // 有任何缺失许可就不能确认整批成功。
  if (!missing.empty())
    // 用未就绪状态提示调用方稍后重报。
    firstError = Status(MetaCode::kReadSessionNotReady, "no current cache directory control record");
  // 没有可路由的组时跳过 RPC，缺许可的错误仍由下方返回。
  if (!groups.empty()) {
    // 每个请求携带目标实例和该实例负责的编号。
    std::vector<ReadSessionBatch> batches;
    // 按可发送分片数预留批次空间。
    batches.reserve(groups.size());
    // 上报无需逐项回填，直接移交每组编号的所有权。
    for (auto &group : groups) batches.push_back({group.descriptor, std::move(group.inodes)});
    // 等待目录层按地址合批并收齐各组的发送结果。
    auto results = co_await directory_.reportReadSessions(std::move(batches));
    // 整批调用失败时保留此前更早的路由错误。
    if (!results && !firstError) firstError = results.error();
    // 仅在拿到结果向量时检查逐分片状态。
    for (size_t index = 0; results && index < results->size(); ++index) {
      // 只记首个错误，已续报成功的分片无需回滚。
      if (!(*results)[index] && !firstError) firstError = (*results)[index].error();
    }
  }
  // 任一不可忽略的失败都使整批上报可重试。
  if (firstError) {
    // 一次上报只计一次失败。
    reportFailed.addSample(1);
    // Reports are idempotent: the sender may retry through another Meta or later.
    // 统一返回未就绪，本层不重发，重报通过 Meta 的时效检查后按目录接收时间续期。
    co_return makeError(MetaCode::kReadSessionNotReady, fmt::format("read-session report failed: {}", *firstError));
  }
  // 所有需要发送的组均成功，或本批没有需要发送的组。
  co_return Void{};
}

// 按输入位置返回持有或空闲状态，不能确认的项始终留空。
CoTask<ReadSessionClient::Answers> ReadSessionClient::query(std::span<const uint64_t> inodes, uint32_t ttlSeconds) {
  Answers answers;
  // 先将每个位置初始化为空，只有整组通过检查后才写入。
  answers.states.resize(inodes.size());
  std::vector<size_t> missing, bypassed;
  // 同一份分组同时决定发送目标和答复下标。
  auto groups = group(inodes, missing, bypassed);
  // 无许可和旁路都无法证明 inode 已空闲。
  if (!missing.empty() || !bypassed.empty())
    // 先记录路由失败，其余分片仍可给内部检查提供答案。
    answers.firstError = Status(MetaCode::kReadSessionNotReady, "read-session shard has no serving directory");

  // 存在有效目标时才启动目录查询。
  if (!groups.empty()) {
    // 批次顺序与分组顺序一致，目录层按这个顺序返回。
    std::vector<ReadSessionBatch> batches;
    // 每个可查询分片至多产生一个批次项。
    batches.reserve(groups.size());
    // 复制查询编号，保留原分组中的位置表供异步返回后使用。
    for (auto &group : groups) batches.push_back({group.descriptor, group.inodes});
    // RpcDirectory 先核对每个服务端的应答项数，再按原批次下标回填各组结果。
    auto results = co_await directory_.queryReadSessions(std::move(batches));
    // 分组独立验收，单组错误不丢弃其他组的有效答复。
    for (size_t index = 0; index < groups.size(); ++index) {
      // 每轮重新记录本组错误，避免沿用上一组状态。
      std::optional<Status> error;
      // 外层调用失败表示本批没有可用的逐组结果。
      if (!results) {
        // 将整批错误用于本组，跳过状态解码。
        error = results.error();
      // 例如目录首次观察到新实例后未满一个保护期，查询会被拒绝，此时仍能接收续报。
      } else if (!(*results)[index]) {
        // 保存该分片返回的具体错误。
        error = (*results)[index].error();
      // 目录和 Meta 的有效期必须按秒完全相同。
      } else if ((*results)[index]->ttlSeconds != ttlSeconds) {
        // 过期规则不一致时整组作废，连持有状态也不回填。
        error = Status(MetaCode::kInconsistent, "read-session TTL differs between Meta and the cache directory");
      // 返回项数必须与原组位置表等长才能安全回填。
      } else if ((*results)[index]->states.size() != groups[index].positions.size()) {
        // 长度不符时整组视作损坏，不截取部分答案。
        error = Status(StatusCode::kDataCorruption, "read-session reply size mismatch");
      // 检查所有状态后再写入，防止只接受损坏答复的前半段。
      } else if (!std::ranges::all_of((*results)[index]->states, [](ReadSessionState state) {
                   // 只接受明确的空闲和持有两种协议值。
                   return state == ReadSessionState::kIdle || state == ReadSessionState::kHeld;
                 })) {
        // 未知枚举不能降级为空闲。
        error = Status(StatusCode::kDataCorruption, "unknown read-session state");
      }
      // 任一校验失败都保持这一组的所有位置为空。
      if (error) {
        // 保留最先发现的原因供上层决定整批是否失败。
        if (!answers.firstError) answers.firstError = std::move(error);
        // 继续检查后续分片，以便内部检查使用部分答案。
        continue;
      }
      // 此处状态数量和取值均已校验。
      const auto &states = (*results)[index]->states;
      // 用原始下标还原跨分片交错顺序，包括重复查询的编号。
      for (size_t i = 0; i < states.size(); ++i) answers.states[groups[index].positions[i]] = states[i];
    }
  }
  // 指标按缺答批次计数，日志另列缺答位置数，重复编号也按位置计入。
  if (answers.firstError) {
    queryUnanswered.addSample(1);
    // 统计仍为空的位置，已确认空闲的项不计入缺答。
    const auto unanswered = std::count(answers.states.begin(), answers.states.end(), std::nullopt);
    XLOGF_EVERY_MS(WARN,
                   60000,
                   "read-session query left {} of {} inodes unanswered, first error {}",
                   unanswered,
                   inodes.size(),
                   *answers.firstError);
  }
  // ReadSessionManager 据首错和非空项决定返回部分结果还是报错。
  co_return answers;
}

}  // namespace hf3fs::meta_cache_directory::client
