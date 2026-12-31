#include "client/blob_kv/LWW.h"

#include <algorithm>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/coro/Sleep.h>
#include <iterator>
#include <numeric>

#include "client/blob_kv/KeyStore.h"
#include "client/blob_kv/Metrics.h"

namespace hf3fs::blob_kv {

// Consume this key's decoded old UUIDs and route for inspection, not permission to delete
// those chunks. This only builds an in-memory hint; it performs no IO.
// 从旧版键记录提取待检查的块和字节区间，前台在条件写前暂存，压缩迁移在确认切换后按需补建。
std::optional<PendingRecord> captureRemoveRef(const ChunkId &id, KeyRecord &&previous, const TableConfig &config) {
  // 墓碑、内联值和空值没有需要追踪的外置分段。
  if (previous.tombstone || previous.locations.empty()) return std::nullopt;
  // 在内存中组装单键提示，创建时间由确认写入的调用方填写。
  PendingRecord record;
  // 标明移除旧引用，维护方据此与新块分配记录区分。
  record.kind = PendingKind::kRemoveRef;
  // 允许维护方先检查提示中的键，不能据此直接删除整个块。
  record.checkMode = PendingCheckMode::kHintKeysFirst;
  // 从元数据标识中取出用户键，表标识由后续写入路径另行提供。
  record.keys.emplace_back(parseMetaChunkId(id).second);
  // 保留旧数据所在链表的编号，维护时要按原路由找块。
  record.chunkChainTableId = previous.chunkChainTableId;
  // 同时固定旧链表版本，扩容后的当前版本可能把块映射到别处。
  record.chunkChainTableVersion = previous.chunkChainTableVersion;
  // 按分段数预留块表，旧记录即使重复引用同一块也只保留一份块标识。
  record.chunkUuids.reserve(previous.locations.size());
  // 先按表限制核对分段数量、块标识、字节范围和总长度，失败时不采信精确区间。
  const auto valid =
      validateLocations(previous, config.chunk_size(), config.max_value_size(), config.chunkDataCapacity());
  // The old revision is no longer needed: sort locations together so refs keep their UUID association.
  // 排序整个位置对象，让相同块相邻且偏移和长度仍跟随原块。
  std::sort(previous.locations.begin(), previous.locations.end(), [](const auto &a, const auto &b) {
    // 按块标识字节排序，后续只需与末尾标识比较即可去重。
    return a.chunkUuid < b.chunkUuid;
  });
  // 仅当旧位置列表可信时才为每个分段预留引用。
  if (valid) record.refs.reserve(previous.locations.size());
  // 逐段建立块表和指向它的引用，之后不再依赖原逻辑顺序。
  for (auto &loc : previous.locations) {
    // 首段或切换到新块时才需要追加标识。
    if (record.chunkUuids.empty() || record.chunkUuids.back() != loc.chunkUuid) {
      // 转移标识字符串，仍保留当前分段的偏移和长度供下方使用。
      record.chunkUuids.push_back(std::move(loc.chunkUuid));
    }
    // 任一段校验失败就舍弃整条记录的精确区间，仍保留去重后的块列表供维护端复查。
    if (valid)
      // 当前块一定是去重数组的末项，引用存它的零基下标。
      record.refs.push_back({.chunkIndex = Varint32(record.chunkUuids.size() - 1),
                             // 此时提示只有一个键，合并多条提示时才调整键下标。
                             .keyIndex = Varint32(0),
                             // 记录旧分段在块内的起始字节。
                             .offset = loc.offset,
                             // 保留该段字节数，不能把同块其他键的数据一并算入。
                             .size = loc.size});
  }
  // 再按待检查记录的格式检查下标、区间和标识是否合法。
  if (validatePendingRecord(record).hasError()) {
    // 放弃精确引用，若键或块标识仍非法，写出前的复检会丢弃整条提示。
    record.refs.clear();
  }
  // 将提示交给调用方暂存，此时还没有发起存储写入。
  return record;
}

namespace {

// The HDD chain table version a Pending's chunks were written under. Maintenance finds every chunk of a record on its
// chain through this one version, so only hints written under the same version can share a record.
// 一条合并记录只能携带一组历史数据路由。
struct ChunkChainTable {
  // 数据块所属链表编号，与写提示用的键链表分开。
  uint32_t id;
  // 同编号的不同版本也必须拆成不同记录。
  uint32_t version;

  // 按编号再按版本比较，分组排序和接纳检查共用同一判据。
  auto operator<=>(const ChunkChainTable &) const = default;
};

// 提取提示中的历史路由，转成便于比较的固定宽度字段。
ChunkChainTable chunkChainTableOf(const PendingRecord &hint) {
  // 从持久化字段取出数据链表编号。
  return {.id = static_cast<uint32_t>(hint.chunkChainTableId),
          // 版本也参与比较，避免合并后丢失旧块的寻址依据。
          .version = static_cast<uint32_t>(hint.chunkChainTableVersion)};
}

// Upper bounds of a RemoveRef's serde encoding, part by part: a record filled by them encodes within their sum.
// 为每条记录的公共字段及数组计数预留一次编码开销。
constexpr size_t kRecordEncodingBound = 64;  // Kind, check mode, time, chain table and the array counts.
// 每个不同块预留一个 UUID 和最多五字节的长度前缀。
constexpr size_t kChunkEncodingBound = sizeof(Uuid) + 5;
// 每段引用为两个下标、字节偏移、长度和封装共预留 32 字节。
constexpr size_t kRefEncodingBound = 32;  // Two Varint32, two Varint64 and the element's own framing.
// 用户键长度可变，按实际字节数加长度前缀上界估算。
constexpr size_t keyEncodingBound(std::string_view key) { return key.size() + 5; }

// Builds one RemoveRef from consecutive hints written under one chunk chain table. Members stay where they are, viewed
// in place, until build() moves each of their keys, chunk UUIDs and refs into the record exactly once.
// 先借用同一路由下的提示做分组和编号，组确定后再转移字符串。
class RemoveRefBuilder {
 public:
  // 新组沿用首条提示的历史链表，此后不再改变。
  explicit RemoveRefBuilder(ChunkChainTable chunkChainTable)
      : chunkChainTable_(chunkChainTable) {}

  // The bound of the record's encoding with `hint` added, or nullopt when `hint` cannot join: another chunk chain
  // table, a key already here, or past kInlineValueMaxSize. A builder without members takes any hint.
  // 试算加入后的编码上界，不改变已接纳的成员和编号。
  std::optional<size_t> encodingBoundWith(const PendingRecord &hint) const {
    // 首项即使超出内联预算也单独成组，序列化后仍受 KeyStore 单条记录上限约束。
    const bool empty = members_.empty();
    // 非空组不能混用历史链表，否则维护方无法用一组路由找到所有块。
    if (!empty && chunkChainTableOf(hint) != chunkChainTable_) return std::nullopt;
    // 共享块可复用块标识，但每段区间都要计入编码字节数。
    size_t bound = encodingBound_ + hint.refs.size() * kRefEncodingBound;
    // 逐键核对组内唯一性，并按实际键长累计预算。
    for (const std::string &key : hint.keys) {
      // A key replaced twice is two hints: a record lists each key once (validatePendingRecord), and consuming it
      // counts one live key gone per key listed.
      // 同一键再次被覆盖需另起一组，不能把两次旧引用合成一次。
      if (keys_.contains(key)) return std::nullopt;
      // 每个新键都要编码自己的长度和内容。
      bound += keyEncodingBound(key);
    }
    // 遍历提示所列的不同块，计算本组还需增加多少标识。
    for (const std::string &chunk : hint.chunkUuids) {
      // 已有块会复用原下标，编码预算只增加新块的开销。
      if (!chunkIndices_.contains(chunk)) bound += kChunkEncodingBound;
    }
    // 非首项若使整组超出内联阈值，就留给下一组。
    if (!empty && bound > kInlineValueMaxSize) return std::nullopt;
    // 将试算总量交给添加步骤，避免再次遍历计算大小。
    return bound;
  }

  // Adds `hint`, with the bound encodingBoundWith gave. It must stay in place, unchanged, until build().
  // 接纳刚试算通过的提示，构建完成前外部不得移动其字符串。
  void add(PendingRecord &hint, size_t encodingBound) {
    // 保存原对象地址，最终按接纳顺序拼接键数组。
    members_.push_back(&hint);
    // 键集合只借用字符串内容，供后续提示查重。
    keys_.insert(hint.keys.begin(), hint.keys.end());
    // 为当前提示的块建立从原标识到合并后下标的映射。
    for (std::string &chunk : hint.chunkUuids) {
      // 新标识取下一个连续下标，已见标识保持首次分配的编号。
      const auto [it, inserted] = chunkIndices_.try_emplace(chunk, static_cast<uint32_t>(firstChunkUuids_.size()));
      // 每个编号只保留首次出现的字符串地址，最终从这里转移所有权。
      if (inserted) firstChunkUuids_.push_back(&chunk);
    }
    // 引用不会随块去重，累计全部条数供输出数组预留空间。
    refCount_ += hint.refs.size();
    // 合并后只剩一个创建时间，取最大值使记录年龄以最新成员为准。
    createTimestampUs_ = std::max(createTimestampUs_, hint.createTimestampUs);
    // 保存包含当前提示的总预算，供下一次试算接续。
    encodingBound_ = encodingBound;
  }

  // Moves the members into one record: keys in member order, chunks in first-seen order, refs renumbered to both.
  // 消费已分组的成员并重写引用，让返回记录独立拥有所需数据。
  PendingRecord build() && {
    // 新建输出记录，成员仍由输入提示数组持有。
    PendingRecord record;
    // 合并只改变记录布局，保留移除旧引用的用途。
    record.kind = PendingKind::kRemoveRef;
    // 保留优先检查提示键的模式，精确区间另外通过引用数组传递。
    record.checkMode = PendingCheckMode::kHintKeysFirst;
    // 用组内最新时间作为整条记录的年龄起点。
    record.createTimestampUs = createTimestampUs_;
    // 所有成员共享同一个历史数据链表编号。
    record.chunkChainTableId = chunkChainTable_.id;
    // 写回对应版本，供维护方查找历史链表。
    record.chunkChainTableVersion = chunkChainTable_.version;
    // 组内键互不重复，集合大小就是输出键数。
    record.keys.reserve(keys_.size());
    // 按累计段数一次预留引用数组。
    record.refs.reserve(refCount_);
    // 按加入顺序处理成员，每条提示的键在输出中连续排列。
    for (PendingRecord *hint : members_) {
      // 已输出键数是当前成员的局部键下标要加上的基址。
      const uint32_t firstKey = static_cast<uint32_t>(record.keys.size());
      // Chunk UUIDs move last: the index lookups view them.
      // 先解析每段的局部下标，查表期间块标识字符串必须仍有效。
      for (const PendingRef &ref : hint->refs) {
        // 先用原下标取块标识，再换成该块在整组中的唯一编号。
        record.refs.push_back({.chunkIndex = Varint32(chunkIndices_.at(hint->chunkUuids[ref.chunkIndex])),
                               // 将成员内部的键下标平移到合并后的键数组。
                               .keyIndex = Varint32(firstKey + ref.keyIndex),
                               // 数据没有搬迁，块内字节偏移沿用原值。
                               .offset = ref.offset,
                               // 区间长度也不因换号而变化。
                               .size = ref.size});
      }
      // 当前成员的引用已换号，可按原次序移出键字符串。
      std::move(hint->keys.begin(), hint->keys.end(), std::back_inserter(record.keys));
    }
    // 只为首次出现的不同块预留标识空间。
    record.chunkUuids.reserve(firstChunkUuids_.size());
    // 所有查表已结束，按分配下标的顺序移走各块标识。
    for (std::string *chunk : firstChunkUuids_) record.chunkUuids.push_back(std::move(*chunk));
    // 输出记录拥有自己的键、块标识与引用，不再依赖成员地址。
    return record;
  }

 private:
  // 首项决定整组的历史路由，接纳后续成员时据此检查。
  ChunkChainTable chunkChainTable_;
  // 借用输入数组中的记录，组装结束前不能让输入重新分配。
  std::vector<PendingRecord *> members_;
  // 初始只计公共开销，每次接纳后更新为整组编码上界。
  size_t encodingBound_ = kRecordEncodingBound;
  // 已接纳的引用总数，包括指向同一块的不同分段。
  size_t refCount_ = 0;
  // 从零开始累计组内最大的创建时间，单位为微秒。
  uint64_t createTimestampUs_ = 0;
  // Views into the members' strings, valid until build() moves them.
  // 借用键视图判重，构建阶段移出键后不再查询。
  folly::F14FastSet<std::string_view> keys_;
  // 把块标识视图映射到输出下标，用于重写各成员的局部引用。
  folly::F14FastMap<std::string_view, uint32_t> chunkIndices_;  // Index in the record, in first-seen order.
  // 按输出下标保存实际字符串地址，确保共享块只移出一次。
  std::vector<std::string *> firstChunkUuids_;                  // The first member string of each chunk, by index.
};

}  // namespace

// 接管请求内已校验的提示，在不混淆历史路由和键的前提下减少写入条数。
std::vector<PendingRecord> mergeRemoveRefHints(std::vector<PendingRecord> hints) {
  // Hints without refs keep their own records. The rest go by chunk chain table, then first chunk, so a chunk's refs
  // land together.
  // 把没有精确区间的提示分到前段，分界迭代器指向首条有引用的提示。
  const auto withRefs =
      std::partition(hints.begin(), hints.end(), [](const PendingRecord &hint) { return hint.refs.empty(); });
  // 只对有引用的后段排序，此类提示经校验后必有块标识。
  std::sort(withRefs, hints.end(), [](const PendingRecord &a, const PendingRecord &b) {
    // 先按历史链表编号和版本排列，使可共用路由的提示相邻。
    if (const auto order = chunkChainTableOf(a) <=> chunkChainTableOf(b); order != 0) return order < 0;
    // 同一路由下按首个块聚集，提高多键共享块编号的机会。
    return a.chunkUuids.front() < b.chunkUuids.front();
  });
  // `hints` is not resized below: builders view its records in place.
  // 直接移出前段，每条缺少精确引用的提示独立保留。
  std::vector<PendingRecord> records(std::make_move_iterator(hints.begin()), std::make_move_iterator(withRefs));
  // 首条可合并提示到来前没有正在构建的组。
  std::optional<RemoveRefBuilder> builder;
  // 顺序消费后段，分组期间不改变输入数组大小。
  for (auto hint = withRefs; hint != hints.end(); ++hint) {
    // 已有组时先试算，没有组时走相同的新建分支。
    std::optional<size_t> encodingBound = builder ? builder->encodingBoundWith(*hint) : std::nullopt;
    // 首次加入、路由变化、重复键或超预算都需要开启新组。
    if (!encodingBound) {
      // 若有上一组，先消耗其借用的成员并保存完整记录。
      if (builder) records.push_back(std::move(*builder).build());
      // 用当前提示的历史路由重新初始化分组状态。
      builder.emplace(chunkChainTableOf(*hint));
      // 空组接纳任意首项，因此这里可取得包含它的预算。
      encodingBound = builder->encodingBoundWith(*hint);
    }
    // 只有确定归属后才登记成员地址和索引。
    builder->add(*hint, *encodingBound);
  }
  // 循环结束不会再触发换组，需显式收下最后一组。
  if (builder) records.push_back(std::move(*builder).build());
  // 返回独立提示和合并记录，顺序不再对应前台输入下标。
  return records;
}

// 在请求收尾阶段尽力写出旧引用提示，等待本批结束但不向前台返回写提示的错误。
CoTask<void> writeRemoveRefHints(KeyStore &keyStore,
                                 Uuid table,
                                 std::vector<PendingRecord> hints,
                                 const flat::UserInfo &userInfo,
                                 Deadline deadline) {
  // 没有确认移除的外置引用就无需访问键存储。
  if (hints.empty()) co_return;
  // 原请求已经超时则不再花时间合并或派发。
  if (deadline.expired()) {
    // 按合并前的提示数记录本次放弃的工作量。
    remove_ref_dropped.addSample(hints.size());
    // 到期仅终止提示写出，已完成的键替换保持原结果。
    co_return;
  }
  // 合并前剔除不合法的记录，避免换号时按无效下标访问原数组。
  const size_t invalidHints =
      std::erase_if(hints, [](const PendingRecord &hint) { return validatePendingRecord(hint).hasError(); });
  // 这些提示未进入写批次，单独计入丢弃数。
  if (invalidHints) remove_ref_dropped.addSample(invalidHints);
  // 将剩余提示按历史路由和容量分组，保留每组的键数供回执统计。
  const std::vector<PendingRecord> records = mergeRemoveRefHints(std::move(hints));
  // Encoded in full first: the write ops' data spans point into `encoded`, which must not grow after that.
  // 让序列化字符串在协程等待期间持续拥有发送字节。
  std::vector<std::string> encoded;
  // 每条合并记录对应一段独立编码。
  encoded.reserve(records.size());
  // 先完成全部序列化，再借用字符串地址，避免扩容移动短字符串。
  for (const PendingRecord &record : records) encoded.push_back(serde::serialize(record));
  // 每条记录用一项仅创建写入，结果按相同位置对应。
  std::vector<KeyStore::WriteOp> ops;
  ops.reserve(encoded.size());
  // 遍历已固定位置的编码，构造只借用内容的写入项。
  for (const std::string &bytes : encoded) {
    // 用表标识和新随机标识构造待检查块，避免复用原键的元数据地址。
    ops.push_back({.chunkId = makePendingChunkId(table, Uuid::random()),
                   // 视图包含完整二进制编码，长度取字节数而非以零结尾的字符串长度。
                   .data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()},
                   // 随机标识若已占用也不能覆盖别的待检查记录。
                   .failIfExists = true});
  }
  // 使用原用户身份和剩余期限等待写入，编码缓冲区直到此后才可释放。
  Result<Void> written = co_await keyStore.batchWrite(table, ops, userInfo, deadline);
  // A hint names one key, so a record's keys count its hints.
  // 总量只包含已通过校验且准备派发的原始提示。
  uint64_t hintsTotal = 0;
  // 成功数按记录内所含键数累计，不能直接数成功的写操作。
  uint64_t hintsWritten = 0;
  // 合并记录与写入项按同一下标配对。
  for (size_t i = 0; i < ops.size(); ++i) {
    // 一条合并记录可能代表多个键各自的一次旧引用移除。
    hintsTotal += records[i].keys.size();
    // 须先排除整批错误，才能依据单项成功状态确认该组提示写成。
    if (!written.hasError() && ops[i].result.isOK()) hintsWritten += records[i].keys.size();
  }
  // 统计已确认写入的原始提示数。
  remove_ref_written.addSample(hintsWritten);
  // 其余提示计为未确认写成，收尾处不会重做前台发布。
  remove_ref_failed.addSample(hintsTotal - hintsWritten);
}

// 把确定的仲裁结论转换为 PUT 和 DELETE 返回给调用方的状态。
Status lwwStatus(LWWOutcome outcome) {
  // 区分因策略或时间被拒绝与无需实际写入的成功跳过。
  switch (outcome) {
    // 仅新增遇到有效值时向调用方报告键已存在。
    case LWWOutcome::kRejectedExists:
      return Status(StorageClientCode::kChunkAlreadyExists, "key already exists");
    // 墓碑挡住同时间或更早的写值请求，返回版本过旧。
    case LWWOutcome::kRejectedByTombstone:
      return Status(StorageClientCode::kStaleVersion, "put lost LWW arbitration to delete tombstone");
    // 删除没有胜过现有值，同样报告版本过旧。
    case LWWOutcome::kRejectedByValue:
      return Status(StorageClientCode::kStaleVersion, "delete lost LWW arbitration to newer value");
    // 创建、两种替换和两种同类跳过都满足接口的成功条件。
    case LWWOutcome::kFreshWrite:
    case LWWOutcome::kOverwrittenValue:
    case LWWOutcome::kOverwrittenTombstone:
    case LWWOutcome::kSkippedValue:
    case LWWOutcome::kSkippedTombstone:
      // 调用方若要判断是否真的发布，还需检查原始结论。
      return Status::OK;
  }
  // 上述分支已覆盖当前枚举的全部取值。
  __builtin_unreachable();
}

// 按键独立发布前台值或墓碑，通过读版本和条件写解决并发覆盖。
CoTask<std::vector<Result<LWWOutcome>>> executeLWWProtocol(KeyStore &keyStore,
                                                           Uuid table,
                                                           const TableConfig &tableConfig,
                                                           std::span<const LWWWriteEntry> entries,
                                                           LWWWritePolicy policy,
                                                           const flat::UserInfo &userInfo,
                                                           Deadline deadline,
                                                           RemoveRefHints &hints) {
  // 结果槽固定对应输入顺序，初始值只是尚未仲裁时的占位。
  std::vector<Result<LWWOutcome>> results(entries.size(), LWWOutcome::kFreshWrite);
  // 空批直接交回空结果，不创建存储请求。
  if (entries.empty()) co_return results;

  // 整批删除共用墓碑策略，后续据此解释与旧值的时间冲突。
  const bool incomingTombstone = policy == LWWWritePolicy::kDelete;
  // 跨轮只保留仍需读取和仲裁的原始下标。
  std::vector<size_t> pending;
  // 两种写值策略都先抢空位，成功时可省去读取旧记录。
  if (!incomingTombstone) {
    // 在协程内保存首次创建的输入和底层回填状态。
    std::vector<KeyStore::WriteOp> ops;
    // 首轮不筛选条目，写回执可直接按原下标读取。
    ops.reserve(entries.size());
    for (const auto &entry : entries) {
      // 只允许创建，已有值或墓碑都要先读出来再决定能否替换。
      ops.push_back(KeyStore::WriteOp{.chunkId = entry.chunkId, .data = entry.data, .failIfExists = true});
    }
    // 沿用请求身份和截止时间等待首批创建结束。
    auto written = co_await keyStore.batchWrite(table, ops, userInfo, deadline);
    // 整批派发前失败时还没有任何可用的单项回执。
    if (written.hasError()) {
      // 所有输入都受同一错误影响，覆盖初始占位结论。
      std::fill(results.begin(), results.end(), makeError(written.error()));
      // 不再用未派发的结果启动冲突仲裁。
      co_return results;
    }
    // 分别处理创建成功、空位竞争失败和其他存储错误。
    for (size_t i = 0; i < ops.size(); ++i) {
      // 底层已确认创建，包括识别出自身重放的情况。
      if (ops[i].result.isOK()) {
        // 新建没有被替换的旧引用，无需加入后续读批次。
        results[i] = LWWOutcome::kFreshWrite;
      // 只有已存在错误需要读取内容，才能区分墓碑和有效值。
      } else if (ops[i].result.code() == StorageClientCode::kChunkAlreadyExists) {
        // 既有记录可能早已存在，也可能刚被并发创建，首轮只读这些键。
        pending.push_back(i);
      } else {
        // 其他错误不能作为已存在的证据，直接交给该项调用方。
        results[i] = makeError(std::move(ops[i].result));
      }
    }
  } else {
    // 删除要根据旧值判断是否命中，所有键都从读取开始。
    pending.resize(entries.size());
    // 生成连续的输入下标，让删除和写值冲突共用后续仲裁。
    std::iota(pending.begin(), pending.end(), 0);
  }

  // 仲裁没有固定轮数上限，冲突退避与存储层在单次派发内的重试分开计算。
  uint32_t iteration = 0;
  // 直到没有待决键，或整批读写无法继续时停止。
  while (!pending.empty()) {
    // 首次读立即执行，后续轮次才为并发写者让出时间。
    if (iteration > 0) {
      // 从第二轮的两百微秒开始倍增，限制移位次数且最多等待十毫秒。
      auto backoffUs = std::min<uint64_t>(100ULL << std::min<uint32_t>(iteration, 7), 10'000ULL);
      // 休眠时长不按剩余期限截短，醒来后批读才检查是否还剩至少一整毫秒。
      co_await folly::coro::sleep(std::chrono::microseconds(backoffUs));
    }
    // 本轮已开始，若仍冲突则下轮按递增后的轮数退避。
    ++iteration;

    // 为本轮尚未确定结果的键单独组建读取列表。
    std::vector<ChunkId> ids;
    // 按待决数预留空间，已完成项不再占用读取位置。
    ids.reserve(pending.size());
    // 读数组下标与待决数组对应，不能直接当成原输入下标。
    for (auto index : pending) ids.push_back(entries[index].chunkId);
    // 每轮重新获取内容和版本，不能复用冲突前的判断依据。
    auto read = co_await keyStore.batchRead(table, ids, userInfo, deadline);
    // 无法派发本轮读时只影响仍在等待的键。
    if (read.hasError()) {
      // 已结束项保留原结论，其余项写入共同错误。
      for (auto index : pending) results[index] = makeError(read.error());
      // 没有新的版本依据，终止整个仲裁循环。
      break;
    }

    // 保存本轮每个条件写对应的原始位置、预期结论和候选提示。
    struct Attempt {
      // 写批次跳过了已裁决的键，靠此下标找回原结果槽。
      size_t entryIndex;
      // 只在条件写成功后采用这个由旧记录类型决定的结论。
      LWWOutcome successOutcome;
      // 临时持有本轮旧引用，冲突后随本轮尝试销毁。
      std::optional<PendingRecord> removeRefHint;
    };
    // 只有缺块或允许替换的键才会产生写操作。
    std::vector<KeyStore::WriteOp> ops;
    // 与写数组同步追加，保证每个回执都能找到自己的尝试信息。
    std::vector<Attempt> attempts;
    // 本轮每个待读键最多派发一次条件写。
    ops.reserve(pending.size());
    attempts.reserve(pending.size());
    // 逐项检查读结果，部分失败或跳过不影响其他键的发布。
    for (size_t j = 0; j < pending.size(); ++j) {
      // 将当前读位置还原为最初的请求位置。
      const auto index = pending[j];
      // 始终取原始数据和时间，重试不会让旧写变新。
      const auto &entry = entries[index];
      // 按本轮读取顺序取内容及与之对应的版本。
      auto &previous = (*read)[j];
      // 未读到内容时先分清目标缺失还是读操作出错。
      if (!previous.found) {
        // 只有明确缺块才允许尝试创建，其他错误不能推导出空位。
        if (previous.status.code() != StorageClientCode::kChunkNotFound) {
          // 将具体读错误移入对应的原始结果槽。
          results[index] = makeError(std::move(previous.status));
          // 本轮不为读失败的键发起任何写入。
          continue;
        }
        // Absence must still be checked atomically, including when publishing
        // a tombstone for a key that has never existed.
        // 读取后仍可能有其他写者抢占空位，创建墓碑也要原子检查不存在。
        ops.push_back(KeyStore::WriteOp{.chunkId = entry.chunkId, .data = entry.data, .failIfExists = true});
        // 若能创建就没有旧引用需要回收，删除调用方也不会报告命中。
        attempts.push_back({index, LWWOutcome::kFreshWrite, std::nullopt});
        // 缺块分支已准备写入，不再解码空响应。
        continue;
      }

      // 先校验旧记录结构、墓碑和内联载荷，外置分段的范围留到提取旧引用时检查。
      auto existing = decodeMetaChunkRecord(
          std::string_view(reinterpret_cast<const char *>(previous.data.data()), previous.data.size()));
      // 解码失败时无法信任旧时间或记录类型。
      if (existing.hasError()) {
        // 将损坏原因保留给对应请求，不以新值掩盖坏记录。
        results[index] = makeError(std::move(existing.error()));
        // 本项退出仲裁，其他键仍可继续。
        continue;
      }
      // 仅新增遇到有效值直接拒绝，即使新请求时间更晚也不能覆盖。
      if (policy == LWWWritePolicy::kPutIfAbsent && !existing->tombstone) {
        // 此结论会被上层转换为键已存在。
        results[index] = LWWOutcome::kRejectedExists;
        // 不生成替换操作，也不捕获仍在使用的旧引用。
        continue;
      }
      // 只有严格更新的业务时间才能替换，相等时保留现有版本。
      if (entry.timestampUs <= existing->createTimestampUs) {
        // 已有墓碑阻止较早或同时的请求改变删除状态。
        if (existing->tombstone) {
          // 再次删除按成功跳过，写值则因无法复活而被拒绝。
          results[index] = incomingTombstone ? LWWOutcome::kSkippedTombstone : LWWOutcome::kRejectedByTombstone;
        // 当前是有效值且本次要删除，旧删除请求不能抹去它。
        } else if (incomingTombstone) {
          // 上层会把此结论转换成版本过旧错误。
          results[index] = LWWOutcome::kRejectedByValue;
        } else {
          // 两边都是值时保留现有值，settlePutResults 仍向用户返回成功。
          // executeWriteGroups 将本次数据标为未发布，结算共享块时仍需看其他键的发布位。
          results[index] = LWWOutcome::kSkippedValue;
        }
        // 时间仲裁已有结论，不能继续进入条件写。
        continue;
      }

      // 读写之间不持锁，这里直接沿用读回的 ETag，只有非空标签才会触发存储端的版本比较。
      ops.push_back(KeyStore::WriteOp{.chunkId = entry.chunkId, .data = entry.data, .expectedTag = previous.etag});
      // Keep only this attempt's hint; the decoded old record is no longer needed.
      // 写项与尝试信息按相同次序配对，暂不修改最终结论。
      attempts.push_back({index,
                          // 区分替换墓碑和替换有效值，删除接口据此判断是否命中。
                          existing->tombstone ? LWWOutcome::kOverwrittenTombstone : LWWOutcome::kOverwrittenValue,
                          // 按表容量检查被替换版本的位置，暂存提示直到本次写成功。
                          captureRemoveRef(entry.chunkId, std::move(*existing), tableConfig)});
    }
    // 本轮所有键均已跳过、拒绝或失败时无需派发空批。
    if (ops.empty()) break;

    // 创建和替换共用同一批次，每项独立携带自己的条件。
    auto written = co_await keyStore.batchWrite(table, ops, userInfo, deadline);
    // 写批次未能派发时不能发布刚捕获的任何提示。
    if (written.hasError()) {
      // 仅为进入本轮写批次的键填错，保留读阶段已确定的结果。
      for (const auto &attempt : attempts) results[attempt.entryIndex] = makeError(written.error());
      // 结束循环并释放本轮暂存的候选提示。
      break;
    }
    // 下一轮只重新仲裁本轮明确发生条件冲突的键。
    std::vector<size_t> nextPending;
    // 写回执与尝试数组一一对应，已结束项不再参与下一轮。
    for (size_t j = 0; j < ops.size(); ++j) {
      // 取回与当前条件写配对的候选结论和提示。
      auto &attempt = attempts[j];
      // 经原始下标写回结果，避免过滤后的位置错配。
      const auto index = attempt.entryIndex;
      // 只有确认提交才能把本轮推断变成最终结果。
      if (ops[j].result.isOK()) {
        // 按这次实际替换的旧版本类型返回结论。
        results[index] = attempt.successOutcome;
        // 仅替换带外置位置的旧值时才有提示可移交。
        if (attempt.removeRefHint) {
          // Collect only confirmed replacements; reuse the operation time for Pending age filtering.
          // The request tail writes these hints best-effort; delivery is not guaranteed.
          // 保留原操作的微秒时间，维护方对缺少精确引用的块才按最小年龄延后检查。
          attempt.removeRefHint->createTimestampUs = entries[index].timestampUs;
          // 将提示所有权交给请求级集合，由请求尾部集中写出。
          hints.records.push_back(std::move(*attempt.removeRefHint));
        }
      // 只重读标签失配或创建冲突的键，遇到 kUpdateChunkNotFound 也会走下方的错误分支。
      } else if (ops[j].result.code() == StorageClientCode::kChunkETagMismatch ||
                 ops[j].result.code() == StorageClientCode::kChunkAlreadyExists) {
        // 只传递原下标，下一轮须依据重新读到的版本生成提示。
        nextPending.push_back(index);
      } else {
        // 其余错误不再重试，也不交出旧引用，外置写入组会保留未知状态并跳过关闭。
        results[index] = makeError(std::move(ops[j].result));
      }
    }
    // 用冲突子集替换本轮下标，未移交的暂存提示随本轮结束释放。
    pending = std::move(nextPending);
  }
  // 交回按原顺序排列的逐键结果，提示写出仍由调用方负责。
  co_return results;
}

}  // namespace hf3fs::blob_kv
