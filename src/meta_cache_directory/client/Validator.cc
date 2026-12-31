#include "meta_cache_directory/client/Validator.h"

#include <algorithm>
#include <limits>
#include <optional>

#include "common/monitor/Recorder.h"

namespace hf3fs::meta_cache_directory::client {
namespace {

// 按进入解码的探测项计数，同桶复用也分别计入。
monitor::CountRecorder validated("meta_cache_directory.client.validated");
// 记录扣除本地资源旁路后的读取失败。
monitor::CountRecorder readFailed("meta_cache_directory.client.read_failed");
// 单独统计拿不到预注册接收槽的旁路。
monitor::CountRecorder readBufferBypassed("meta_cache_directory.client.read_bypassed",
                                          monitor::TagSet{{monitor::TagKey::kTag, "buffer"}});
// 单独统计没有就绪 RDMA 连接的旁路。
monitor::CountRecorder readConnectionBypassed("meta_cache_directory.client.read_bypassed",
                                              monitor::TagSet{{monitor::TagKey::kTag, "connection"}});

// Accounts for one failed shard lookup. No connection or no staging slot is a
// normal bypass, not a directory failure.
// 将每个失败分片的首个错误归到对应原因。
void countFailure(const Status &error) {
  // 无可用接收槽时读请求放弃缓存。
  if (error.code() == RPCCode::kRDMANoBuf)
    readBufferBypassed.addSample(1);
  // 连接尚未就绪同样允许直接回源。
  else if (error.code() == RPCCode::kConnectRetryable)
    readConnectionBypassed.addSample(1);
  // 其他错误归入目录读取失败。
  else
    readFailed.addSample(1);
}

// A malformed public word is Unavailable.
// 将协议不接受的公开字转换成无观察结果。
std::optional<Word> decode(uint64_t raw) {
  // 最高位为零的值都是合法版本，最高位置位时只接受全一的锁标记。
  auto word = Word::decode(raw);
  // 保留有效公开字，避免拿非法编码参与版本比较。
  return word ? std::optional<Word>(*word) : std::nullopt;
}

// Accounts for a single-word read; the decoded word, or nullopt if the read
// failed or the word is malformed.
// 单桶路径先区分传输失败，再检查返回值编码。
std::optional<Word> accept(const Result<uint64_t> &raw) {
  // 失败结果中没有可以解码的桶值。
  if (!raw) {
    // 按底层错误区分缓冲、连接旁路和其他失败。
    countFailure(raw.error());
    // 让调用者统一返回不可用。
    return std::nullopt;
  }
  // 统计成功取回的字，即使随后发现其编码非法。
  validated.addSample(1);
  // 把原始整数还原为可判锁或比较版本的公开字。
  return decode(*raw);
}

// 在分片下限已满足后，依据桶状态完成单项判定。
Verdict judge(const Word &word, uint64_t readVersion) {
  // 登记未关闭时即使业务提交已经返回，读者仍只能判为锁定。
  if (word.isLocked()) return Verdict::Locked;
  // 只有副本读版本覆盖已发布的写入上界时才能命中。
  return word.raw <= readVersion ? Verdict::Valid : Verdict::Stale;
}

// The permit authorizing a cache read of `bucket`, borrowed from `snapshot`;
// null when the bucket is invalid or its shard is not readable now.
// 从本轮持有的快照借用目标桶的读许可。
const Permit *permitFor(const ControlView::Snapshot &snapshot, uint64_t bucket) {
  // 先排除越界桶，再检查所属分片是否处于有效的 ACTIVE 状态。
  return bucket < Layout::bucketCount() ? snapshot.readPermitRef(Layout::shardFor(bucket)) : nullptr;
}

}  // namespace

// 校验一个缓存副本，能从控制记录确定过期时省去远程读。
CoTask<Verdict> Validator::validateOne(Probe probe) {
  // 持有快照使描述符跨异步读存活，许可期限只在取用时检查，读完不再复查。
  const auto snapshot = view_.snapshot();
  // 以依赖桶号查找读许可，不使用仅能登记写入的许可。
  const auto *permit = permitFor(*snapshot, probe.bucket);
  // 许可缺失时无法信任当前目录实例。
  if (!permit) co_return Verdict::Unavailable;
  // 从同一控制记录取得版本下限和读取目标。
  const auto &control = *permit->control;
  // A value older than the shard's floor is stale without a read.
  // 旧于本代下限的副本即使桶值很小也不能使用。
  if (probe.readVersion < control.floorVersion) co_return Verdict::Stale;

  // 将实例描述符和全局桶号配成单边读请求。
  const WordRead read{&control.descriptor, probe.bucket};
  // 为目录层预留一个可写入版本或错误的结果槽。
  Result<uint64_t> raw = uint64_t{0};
  // 等待单项结果写回，读请求与结果槽均保留在当前协程中。
  co_await directory_.readWords({&read, 1}, {&raw, 1});
  // 读取失败或公开字非法时不再比较版本。
  const auto word = accept(raw);
  // 将锁定、版本判定或不可用直接返回给缓存查找路径。
  co_return word ? judge(*word, probe.readVersion) : Verdict::Unavailable;
}

// 批量校验先合并桶读取，再分别应用每个副本的读版本。
CoTask<std::vector<Verdict>> Validator::validate(std::vector<Probe> probes) {
  // 输出长度始终与输入相同，未能验证的项默认不可用。
  std::vector<Verdict> verdicts(probes.size(), Verdict::Unavailable);
  // 空批和单项无需构造排序及去重数组。
  if (probes.size() <= 1) {
    // 仅有一项时复用单桶的许可与下限检查。
    if (!probes.empty()) verdicts.front() = co_await validateOne(probes.front());
    // 空输入直接得到空结果。
    co_return verdicts;
  }
  // 将桶号和版本拆成按原下标对应的两列。
  std::vector<uint64_t> buckets, versions;
  // 为每个探测保留一个桶号位置。
  buckets.reserve(probes.size());
  // 同步预留版本列，供排序后按原下标读取。
  versions.reserve(probes.size());
  // 保持输入顺序，重复桶仍可能携带不同版本。
  for (const auto &probe : probes) {
    // 桶号用于合并实际读取。
    buckets.push_back(probe.bucket);
    // 各自的版本用于判断能否跳过读取。
    versions.push_back(probe.readVersion);
  }
  // 一次完成许可筛选、跨项去重和目录批读。
  const auto observations = co_await observeMany(buckets, versions);
  // 按输入顺序重新判断每个副本。
  for (size_t index = 0; index < probes.size(); ++index)
    // 相同观察对不同读版本可能产生不同结论。
    verdicts[index] = verdictOf(observations[index], probes[index].readVersion);
  // 调用方按原位置关联缓存条目和校验结果。
  co_return verdicts;
}

// 在尚无候选读版本时取得桶的保守版本下限。
CoTask<Observation> Validator::observe(uint64_t bucket) {
  // 固定描述符所属的快照，避免挂起期间控制记录被释放。
  const auto snapshot = view_.snapshot();
  // 从输入桶号定位可读分片。
  const auto *permit = permitFor(*snapshot, bucket);
  // 无许可时返回默认不可用观察，禁止据此填充。
  if (!permit) co_return Observation{};
  // 读取目标和下限都取自该许可。
  const auto &control = *permit->control;

  // 构造一项与控制实例绑定的桶读取。
  const WordRead read{&control.descriptor, bucket};
  // 使用独立结果槽承接目录返回的值或错误。
  Result<uint64_t> raw = uint64_t{0};
  // 等待读取结束后才能解释槽内数据。
  co_await directory_.readWords({&read, 1}, {&raw, 1});
  // 复用单项错误统计和协议解码。
  const auto word = accept(raw);
  // 无法取得合法公开字时不给出版本下限。
  if (!word) co_return Observation{};
  // 写入尚未结束时单独报告锁定。
  if (word->isLocked()) co_return Observation{Verdict::Locked};
  // 取写入上界和本代下限中的较大值，避免跨代复用旧数据。
  co_return Observation{Verdict::Valid, std::max(word->raw, control.floorVersion)};
}

// 对多个桶执行无候选版本的观察。
CoTask<std::vector<Observation>> Validator::observe(std::span<const uint64_t> buckets) {
  // 单桶直接调用专用路径并保持向量返回形式。
  if (buckets.size() == 1) co_return std::vector<Observation>{co_await observe(buckets.front())};
  // 空版本列表示所有可读桶都需要实际观察。
  co_return co_await observeMany(buckets, {});
}

// 将探测按桶排序，按分片共享许可，最后恢复原输入顺序。
CoTask<std::vector<Observation>> Validator::observeMany(std::span<const uint64_t> buckets,
                                                        std::span<const uint64_t> readVersions) {
  // 预先保留不可用结果，越界或无许可的项无需再写回。
  std::vector<Observation> observations(buckets.size());
  // Buckets in order: each shard becomes one run (one permit lookup), and equal
  // buckets become adjacent (one read, shared by their observations).
  // 用不可能的读取下标标记无需访问目录的项。
  constexpr auto kNoRead = std::numeric_limits<uint32_t>::max();
  // 排序条目同时关联输入位置、去重后的请求和所属许可。
  struct Entry {
    // 全局桶号决定排序次序及所属分片。
    uint64_t bucket;
    // 原始下标用于取候选版本和回填观察。
    uint32_t index;
    // 指向去重后的读取结果，多个条目可以共享它。
    uint32_t read;
    // 借用快照内的许可，在读完后取同一代的下限。
    const Permit *permit;
  };
  // 仅将布局范围内的桶加入排序数组。
  std::vector<Entry> entries;
  // 以输入项数作为排序条目的容量上限。
  entries.reserve(buckets.size());
  // 遍历每个输入位置，暂不合并重复项。
  for (uint32_t index = 0; index < buckets.size(); ++index)
    // 非法桶保持默认结果，合法桶先标为尚未安排读取。
    if (buckets[index] < Layout::bucketCount()) entries.push_back(Entry{buckets[index], index, kNoRead, nullptr});
  // 排序后同分片连续且相同桶相邻，可以只比较上一项。
  std::sort(entries.begin(), entries.end(), [](const Entry &a, const Entry &b) { return a.bucket < b.bucket; });

  // 本轮全部读取共用这份快照，直到回填完成才释放。
  const auto snapshot = view_.snapshot();
  // 实际发送的请求只包含未被下限筛掉的不同桶。
  std::vector<WordRead> reads;
  // 最多为每个合法条目分配一次读取。
  reads.reserve(entries.size());
  // 在同一分片区间内复用许可，包括查找失败的空指针。
  const Permit *permit = nullptr;
  // 用无效分片号保证第一项触发许可查找。
  auto permitShard = std::numeric_limits<uint32_t>::max();
  // 顺序扫描排序后的桶并为需要读取的项建立索引。
  for (auto &entry : entries) {
    // 布局将连续桶区间映射到同一分片。
    const auto shard = Layout::shardFor(entry.bucket);
    // 只有进入新分片才重新检查许可。
    if (shard != permitShard) {
      // 即使查不到许可也记住本次检查的分片号。
      permitShard = shard;
      // 从固定快照借用仍有效的可读许可。
      permit = snapshot->readPermitRef(shard);
    }
    // 整个无许可区间保留默认不可用观察。
    if (!permit) continue;
    // 当前实例的下限独立于桶内记录的写入版本。
    const auto floor = permit->control->floorVersion;
    // A version older than the shard's floor is stale without a read: the
    // floor alone is a stamp above it.
    // 有候选版本且早于下限时，已经足以判定过期。
    if (!readVersions.empty() && readVersions[entry.index] < floor) {
      // 此处的 Valid 只供当前低版本与下限比较，不能拿这个未读桶的结果验证更高版本。
      observations[entry.index] = Observation{Verdict::Valid, floor};
      // 不为该项分配读取，即使同桶其他版本仍需访问目录。
      continue;
    }
    // 保存许可以便异步读取结束后再合并下限。
    entry.permit = permit;
    // An equal bucket belongs to the same shard, hence to the same descriptor.
    // 已安排的最后一次读取若属于同桶，就可以共用。
    if (reads.empty() || reads.back().bucket != entry.bucket)
      // 首次需要读取该桶时才保存描述符和桶号。
      reads.push_back(WordRead{&permit->control->descriptor, entry.bucket});
    // 新增或复用的请求都位于当前队尾。
    entry.read = reads.size() - 1;
  }
  // 所有项均已短路时直接返回，避免空批调用。
  if (reads.empty()) co_return observations;

  // 每个不同桶分配一个结果槽，接收独立的值或错误。
  std::vector<Result<uint64_t>> words(reads.size(), uint64_t{0});
  // 等待目录层完成按服务器分批的所有读操作。
  co_await directory_.readWords(reads, words);

  // Each shard counts as one lookup: a failed word fails all of its shard's
  // observations, and the shard is counted once. A shard's reads are
  // contiguous and share its descriptor.
  // 按实际读取下标记录其分片是否整组读取成功。
  std::vector<bool> usable(reads.size(), true);
  // 每轮处理共享一个描述符的连续区间。
  for (size_t begin = 0, end = 0; begin < reads.size(); begin = end) {
    // 用描述符地址确定该分片区间的右开边界。
    for (end = begin + 1; end < reads.size() && reads[end].descriptor == reads[begin].descriptor;) ++end;
    // 寻找本片首个读取错误，此处尚未解码公开字。
    const auto failed = std::find_if(words.begin() + begin, words.begin() + end, [](const auto &w) { return !w; });
    // 全部传输成功则保留本片的可用标记。
    if (failed == words.begin() + end) continue;
    // 多项读取失败也只按首个错误统计一次。
    countFailure(failed->error());
    // 本片安排了读取的项一律返回 Unavailable，已由下限判旧的项仍会得到 Stale。
    std::fill(usable.begin() + begin, usable.begin() + end, false);
  }

  // 计数按探测条目累计，区别于去重后的读取次数。
  size_t observed = 0;
  // 遍历排序条目并按原始下标分发共享的桶值。
  for (const auto &entry : entries) {
    // 跳过未安排读取或分片读取失败的项，保留先前结论。
    if (entry.read == kNoRead || !usable[entry.read]) continue;
    // 读取成功即计入观察数，随后才检查编码。
    ++observed;
    // 从条目关联的结果槽解释协议值。
    const auto word = decode(*words[entry.read]);
    // 编码错误只影响共用该字的项，同片其他桶仍可判定。
    if (!word) continue;
    // 写回原位置，锁定时不给版本，否则合并桶上界和分片下限。
    observations[entry.index] =
        word->isLocked() ? Observation{Verdict::Locked}
                         : Observation{Verdict::Valid, std::max(word->raw, entry.permit->control->floorVersion)};
  }
  // 仅为实际取到公开字的探测计数。
  if (observed) validated.addSample(observed);
  // 返回与输入逐项对齐的观察，供版本比较或回源填充使用。
  co_return observations;
}

}  // namespace hf3fs::meta_cache_directory::client
