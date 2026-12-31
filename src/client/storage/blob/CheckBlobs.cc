#include <algorithm>
#include <array>
#include <cassert>
#include <folly/container/Enumerate.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <set>
#include <vector>

#include "client/storage/ClientRequestContext.h"
#include "client/storage/StorageClient.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/OptionalUtils.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 构造单链检查请求，只核对引用这条链的对象。
CheckBlobsOp StorageClientBlobImpl::createCheckBlobsOp(ChainId chainId,
                                                       ChainId ecChainId,
                                                       ChunkId chunkIdBegin,
                                                       ChunkId chunkIdEnd,
                                                       uint32_t maxNumChunkIdsToProcess,
                                                       void *userCtx) {
  // 将单链包装为长度为一的列表，执行时据此选择检查模式。
  return CheckBlobsOp(chainId,
                      std::vector<flat::ChainId>{ecChainId},
                      ChunkIdRange{chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess},
                      userCtx);
}

// 为同一副本链上的一页对象指定要联合检查的分片链。
CheckBlobsOp StorageClientBlobImpl::createCheckBlobsOp(ChainId chainId,
                                                       std::vector<ChainId> ecChainIds,
                                                       ChunkId chunkIdBegin,
                                                       ChunkId chunkIdEnd,
                                                       uint32_t maxNumChunkIdsToProcess,
                                                       void *userCtx) {
  // 记录副本链和对象区间，调用者负责维持用户上下文的有效性。
  return CheckBlobsOp(chainId,
                      // 将链号列表移入操作，后续按原顺序建立各链游标。
                      std::move(ecChainIds),
                      ChunkIdRange{chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess},
                      userCtx);
}

namespace {

// One blob-level inconsistency discovered by checkBlobs, with a category used only for the
// corruption report message.
// 暂存一项待复核的异常，复读只比较元数据标签，不比较提交版本号。
struct Suspect {
  // 分类借用下方字符串字面量，仅用于组织报告。
  std::string_view category;
  // 详情独立持有发生异常时的片号、链号或校验值等信息。
  std::string detail;
};

// Recompute the encode-time invariant of verifyFragmentChecksums (Encode.cc) from listed
// fragment metadata alone: combine(data fragment CRCs) == meta.checksum ⊕ CRC(padding
// zeros). Returns the suspect, or nullopt when the check passes (or cannot apply because
// meta carries no checksum).
// 仅用清点得到的数据片元信息重算编码时的校验关系。
std::optional<Suspect> combinedFragmentCrcMismatch(const BlobMeta &meta,
                                                   const std::vector<const ChunkMeta *> &dataFragments) {
  // 没有原文校验值就直接返回，下面的数据片长度检查也会跳过。
  if (meta.checksum.type == ChecksumType::NONE) {
    return std::nullopt;
  }

  // 片长按原文向上均分计算，包含末尾可能出现的零填充。
  auto fragmentLength = meta.fragmentLength();
  // 从同算法的空串校验值开始，按顺序拼接各片校验值。
  auto combined = ChecksumInfo::create(meta.checksum.type, (const uint8_t *)nullptr, 0);
  // 按编码下标遍历数据片，交换顺序会改变合并结果。
  for (size_t idx = 0; idx < dataFragments.size(); idx++) {
    // 指针借自当前窗口的分片列表，在本轮分类期间有效。
    auto &fragment = *dataFragments[idx];
    // 算法不同就停止拼接，当前片及后续片的长度也不会再查。
    if (fragment.checksum.type != meta.checksum.type) {
      // e.g. checksumming disabled on the storage side: the etag verdict stands, the CRC
      // invariant just cannot be checked.
      XLOGF(WARN,
            "checkBlobs skips crc check: data fragment #{} {} checksum type != meta checksum {}",
            idx,
            fragment,
            meta.checksum);
      return std::nullopt;
    }
    // 分片长度必须与布局一致，否则用预期长度拼接会掩盖尺寸异常。
    if (fragment.length != fragmentLength) {
      // 将具体片号和实际长度交给元数据复核阶段。
      return Suspect{"length-mismatch",
                     fmt::format("data fragment #{} {} length {} != fragment length {}",
                                 idx,
                                 fragment,
                                 fragment.length,
                                 fragmentLength)};
    }
    // 通过后段字节数合并校验值，无需回读分片正文。
    auto result = combined.combine(fragment.checksum, fragmentLength);
    // 合并接口报错也会进入疑点集合，不能直接记作通过。
    if (!result) {
      return Suspect{"crc-mismatch",
                     fmt::format("failed to combine crc of data fragment #{} {}: {}", idx, fragment, result.error())};
    }
  }

  // Every fragment of the blob was present with a matching etag, so the meta's data
  // fragment count must match what we collected; a mismatch is an internal inconsistency,
  // not a corruption report.
  // 数量不符时实际返回长度异常，仍由调用方复读元数据确认。
  if (dataFragments.size() != meta.dataFragments) {
    return Suspect{
        "length-mismatch",
        fmt::format("collected {} data fragments, meta expects {}", dataFragments.size(), (size_t)meta.dataFragments)};
  }

  // The last data fragment is zero padded up to fragmentLength, so extend the full data
  // CRC with the padding CRC before comparing. padding < dataFragments (uint8_t), so a
  // fixed zero block is enough.
  // 以原文校验值为起点，单独构造带填充的预期结果。
  auto expected = meta.checksum;
  // 所有数据片的总容量减去原始字节数就是补零长度。
  uint32_t padding = fragmentLength * meta.dataFragments - meta.length;
  // 能够整除时原文和分片覆盖相同字节，无需追加零段。
  if (padding > 0) {
    // 静态零块覆盖八位数据片计数可能产生的填充。
    static constexpr std::array<uint8_t, 256> kZeros{};
    // 补零长度超出约定范围时触发内部检查，避免越界读取。
    XLOGF_IF(FATAL, padding >= kZeros.size(), "padding {} >= {}", padding, kZeros.size());
    // 只计算实际填充字节的校验值。
    auto paddingCrc = ChecksumInfo::create(meta.checksum.type, kZeros.data(), padding);
    // 把零段作为原文后缀合入，保持与编码端的计算顺序一致。
    auto result = expected.combine(paddingCrc, padding);
    // 无法得到完整预期值时保留填充长度和失败原因。
    if (!result) {
      return Suspect{"crc-mismatch",
                     fmt::format("failed to combine padding crc, padding {}: {}", padding, result.error())};
    }
  }

  // 两边均覆盖补齐后的字节序列，结果不同才产生校验疑点。
  if (combined != expected) {
    return Suspect{"crc-mismatch",
                   fmt::format("combined data fragment crc {} != expected {} (meta checksum {}, padding {})",
                               combined,
                               expected,
                               meta.checksum,
                               padding)};
  }
  // 此处已完成所有适用比较，未发现额外疑点。
  return std::nullopt;
}

// One page of blob metas listed from the CR chain's meta-chunk range.
// 一页副本链元数据同时提供分片扫描窗口和下一页边界。
struct BlobMetaPage {
  // 按归一化对象编号排序，首尾键确定本页覆盖的最小和最大编号。
  std::map<ChunkId, BlobMeta> blobs;
  // Set when more meta chunks remain in range: the `end` of the caller's next page
  // (listChunks iterates from large to small, so pagination shrinks the end).
  // 仅有后续页时携带排他上界，使用对象前缀。
  std::optional<ChunkId> nextEnd;
};

// 在副本链列出一页编码对象，建立本轮检查的参照版本。
CoTryTask<BlobMetaPage> listBlobMetaPage(ExecutionContextWrapper &context,
                                         flat::ChainId crChain,
                                         const ChunkIdRange &range) {
  // 保留页大小，将对象区间转换为元数据块区间。
  auto metaRange = getChunkIdRange(range, ChunkType::MetaChunk);
  // 查询目标是副本链，尚未访问任何分片链。
  auto list = context.createListChunksOp(crChain, metaRange.begin, metaRange.end, metaRange.maxNumChunkIdsToProcess);
  // 等待列表操作写回，操作对象在协程挂起期间仍有效。
  co_await context.listChunks({&list, 1});
  // 缺少参照页就无法界定分片窗口，整页返回错误。
  if (!list.status()) {
    co_return makeError(list.status());
  }

  BlobMetaPage page;
  // 将降序返回的记录逐个解码并按对象编号归档。
  for (auto &chunk : list.result.chunkMetaVec) {
    // 元数据块必须携带布局，缺少内联字节触发致命检查。
    XLOGF_IF(FATAL, chunk.inlineData.empty(), "Blob Meta Chunk {} doesn't have inline data", chunk.chunkId);
    // 去掉元数据类型差异，让后续复读和分片查询共用同一索引。
    auto blobId = getBlobId(chunk.chunkId);
    auto blobMeta = BlobMeta{};
    // 任何记录解码失败都会终止这一页，避免带着残缺布局推进游标。
    CO_RETURN_ON_ERROR(blobMeta.deserialize(crChain, chunk));
    // 复核疑点时以本页标签为准，避免把换代后的分片与旧布局比较所得的差异报成损坏。
    page.blobs[blobId] = blobMeta;
  }
  // 服务端多查到记录时，当前返回页的最后一项才是续扫边界。
  if (list.result.moreChunksInRange) {
    // 使用降序列表的最小键作为下一页不包含的上界。
    page.nextEnd = getBlobId(list.result.chunkMetaVec.back().chunkId);
  }
  co_return page;
}

// Fragment listings collected from the requested EC chains over one blob-id window. A
// failed chain keeps whatever entries it returned before failing: they stay usable as
// positive evidence (present + etag), only absence becomes unknown.
// 汇总本窗口的分片记录和未能完整列举的链。
struct EcFragmentListing {
  // 先按链号再按分片键索引，同一对象在各链上的分片键相同。
  std::map<flat::ChainId, std::map<ChunkId, ChunkMeta>> chunks;
  // 链一旦列举失败，未查到的键只能视作未知。
  std::set<flat::ChainId> failedChains;
  // 仅保存第一个失败原因，所有链都失败时用它返回整页错误。
  std::optional<Status> firstError;  // set iff failedChains is non-empty

  // 返回借用的分片元信息，调用方需结合失败集合解释空指针。
  const ChunkMeta *findFragment(flat::ChainId chain, const ChunkId &fragmentId) const {
    auto chainIt = chunks.find(chain);
    // 没有该链的记录时不向索引插入空表。
    if (chainIt == chunks.end()) return nullptr;
    // 在指定链内精确查找对象的分片键。
    auto it = chainIt->second.find(fragmentId);
    // 命中后直接借用映射内的值，避免复制整条块信息。
    return it == chainIt->second.end() ? nullptr : &it->second;
  }
};

// List the fragment id range on every requested EC chain. Chains paginate independently
// (listChunks iterates from large to small, so each round shrinks the end); one round
// issues a single batched listChunks for all unfinished chains. A chain whose listing
// fails is recorded in `failedChains` instead of failing the whole listing, so the other
// chains' verdicts survive a partial outage.
// 分轮批量列举所有未结束的链，允许各链独立推进或失败。
CoTask<EcFragmentListing> listEcFragments(ExecutionContextWrapper &context,
                                          const std::vector<flat::ChainId> &ecChains,
                                          ChunkId ecBegin,
                                          ChunkId ecEnd,
                                          uint32_t pageSize) {
  // 每条链单独保存下一次查询所需的状态。
  struct ChainCursor {
    // 链号同时用于构造请求和归档结果。
    flat::ChainId chain;
    // 排他上界随降序分页逐轮减小，下界在所有轮次保持不变。
    ChunkId end;
    // 正常读完窗口后不再为该链发请求。
    bool done = false;
    // 失败同样停止翻页，但缺项不能当作确实不存在。
    bool failed = false;
  };
  std::vector<ChainCursor> cursors;
  cursors.reserve(ecChains.size());
  // 为每个请求的链建立独立游标。
  for (auto &chain : ecChains) {
    // 首轮共用本页最大对象对应的排他上界。
    cursors.push_back(ChainCursor{chain, ecEnd});
  }

  // 跨轮保留成功返回的记录，后续失败不丢弃已有证据。
  EcFragmentListing listing;
  // 将当前游标和最终结果中的失败信息一起更新。
  auto markFailed = [&](ChainCursor &cursor, Status status) {
    // 让后续轮次跳过这条链。
    cursor.failed = true;
    // 分类时用失败链集合区分未知和缺片。
    listing.failedChains.insert(cursor.chain);
    // 后续错误不覆盖首次原因，便于全失败时向上传递。
    if (!listing.firstError) listing.firstError = std::move(status);
  };

  // 每轮最多为各活跃链取一页，直到全部结束或失败。
  while (true) {
    // 本轮操作集中存放，等待列表完成后再消费返回值。
    std::vector<ListChunksOp> listOps;
    // 记录紧凑操作数组下标到原始游标下标的对应关系。
    std::vector<size_t> cursorIdx;
    // 按原链序检查各游标是否还需翻页。
    for (size_t idx = 0; idx < cursors.size(); idx++) {
      auto &cursor = cursors[idx];
      // 不再向已读完或已失败的链发送请求。
      if (cursor.done || cursor.failed) continue;
      // 在固定下界与本链最新上界之间继续查询。
      listOps.push_back(context.createListChunksOp(cursor.chain, ecBegin, cursor.end, pageSize));
      // Fail fast when this chain is unavailable: the listing error only degrades the
      // chain to `unverifiedBlobs` (its collected entries stay usable as positive
      // evidence), so retrying for the full retry budget would stall all chains in this
      // round for no benefit — the next scan round re-checks the chain anyway.
      // 允许链不可用时尽快返回，减少其他链等待本轮结束的时间。
      listOps.back().failFastIfChainUnavailable = true;
      // 跳过部分游标后不能直接拿操作下标访问游标数组。
      cursorIdx.push_back(idx);
    }
    // 没有待查链时结束，避免反复提交空批次。
    if (listOps.empty()) break;

    // 等待本轮各项状态写回，再决定各链下一步。
    co_await context.listChunks({listOps.data(), listOps.size()});
    // 逐项消化结果，某一链失败不阻断同批其他链。
    for (size_t opIdx = 0; opIdx < listOps.size(); opIdx++) {
      auto &listEC = listOps[opIdx];
      // 用提交时记录的下标找到应推进的那条链。
      auto &cursor = cursors[cursorIdx[opIdx]];
      // 本轮失败仅停止该链，先前成功页仍留在索引中。
      if (!listEC.status()) {
        XLOGF(WARN, "checkBlobs failed to list EC chain {}: {}", cursor.chain, listEC.status());
        // 将错误纳入全失败判断，并阻止该游标继续发请求。
        markFailed(cursor, listEC.status());
        continue;
      }
      // 将本轮记录追加到该链此前页的索引。
      auto &chainChunks = listing.chunks[cursor.chain];
      // 遍历实际返回的块，窗口内也可能有本页对象以外的分片。
      for (auto &chunk : listEC.result.chunkMetaVec) {
        // 复制记录使其在本轮操作数组销毁后仍能用于校验。
        chainChunks[chunk.chunkId] = chunk;
      }
      // 没有后续页时即使本页为空也算正常完成。
      if (!listEC.result.moreChunksInRange) {
        // 标记整段已查完，此后未命中才可作为缺片证据。
        cursor.done = true;
      // 声称还有记录却未返回任何键时无法收缩上界。
      } else if (listEC.result.chunkMetaVec.empty()) {
        // A page claiming more chunks but returning none cannot advance the cursor;
        // degrade the chain to failed instead of looping forever (or reading back()).
        XLOGF(DFATAL, "checkBlobs got empty page with moreChunksInRange from EC chain {}", cursor.chain);
        // 将无进展的响应记为内部错误，避免再次请求相同范围。
        markFailed(cursor, Status(StorageClientCode::kFoundBug));
      } else {
        // 用降序页尾作下轮排他上界，跳过已归档的最后一片。
        cursor.end = listEC.result.chunkMetaVec.back().chunkId;
      }
    }
  }
  // 同时交出已查到的记录和各链完成情况。
  co_return listing;
}

// Verdict on one blob after checking presence + etag of every fragment we can observe.
// `unknown` is set when a fragment's state cannot be determined this round (its chain is
// not in the caller's set, or its listing failed and the fragment wasn't among the
// collected entries). `bad` (checked first by the caller) is definite evidence from a
// chain we did observe, so it stands regardless of `unknown`.
// 单个对象的检查结果允许同时存在未知项和明确异常。
struct FragmentCheck {
  // 保留首个确切疑点，供外层优先复核。
  std::optional<Suspect> bad;
  // 未覆盖链或失败链上的缺项会阻止整组校验。
  bool unknown = false;
  // 按原始数据片顺序借用已匹配记录，不含校验片。
  std::vector<const ChunkMeta *> dataFragments;
};

// 依照对象自己的链序逐片核对是否存在且属于同一次编码。
FragmentCheck checkFragments(const BlobMeta &meta,
                             const ChunkId &ecFragmentId,
                             const std::vector<flat::ChainId> &blobChains,
                             const std::set<flat::ChainId> &ecChainSet,
                             const EcFragmentListing &listing) {
  FragmentCheck check;
  // 只为可能参与校验值拼接的数据片预留位置。
  check.dataFragments.reserve(meta.dataFragments);
  // 遇未知仍要检查后续链，出现确定疑点才提前结束。
  for (size_t idx = 0; idx < blobChains.size() && !check.bad; idx++) {
    // 洗牌后的下标就是分片编号，不能使用请求链的排列。
    auto chain = blobChains[idx];
    // 请求未覆盖的链没有可供判断的观测结果。
    if (!ecChainSet.contains(chain)) {
      // 标记证据不足后继续寻找其他链上的明确异常。
      check.unknown = true;
      continue;
    }
    // 即使链后来失败，也先利用已成功列出的记录。
    auto *fragment = listing.findFragment(chain, ecFragmentId);
    // 索引未命中时还需确认整条链是否查完。
    if (fragment == nullptr) {
      // 失败链未返回该键可能只是没有扫到对应页。
      if (listing.failedChains.contains(chain)) {
        // 记为未知，不能仅凭本轮缺项指控分片丢失。
        check.unknown = true;
      } else {
        // 已完整扫描的链没有预期键，生成缺片疑点。
        check.bad = Suspect{"missing-fragment", fmt::format("fragment #{} on chain {} not found", idx, chain)};
      }
      // 缺项没有标签可比，转到循环条件决定是否继续。
      continue;
    }
    // 分片标签必须和副本链元数据指向同一编码版本。
    if (fragment->etag != meta.etag) {
      // 保留实际片号和链号，待复核元数据是否仍指向这个版本。
      check.bad = Suspect{"etag-mismatch", fmt::format("fragment #{} on chain {} is {}", idx, chain, *fragment)};
      continue;
    }
    // 校验片只核对存在性和标签，原文拼接只需要前面的数据片。
    if (idx < meta.dataFragments) {
      // 按访问顺序收集引用，后续无需再按链号排序。
      check.dataFragments.push_back(fragment);
    }
  }
  return check;
}

// Per-blob verdicts of one scan round.
// 分开记录匹配、未核实和待复核对象，供组装本页结果。
struct BlobVerdicts {
  // 每个对象至多保留一份疑点详情，复读后才能认定损坏。
  std::map<ChunkId, Suspect> suspects;  // definite inconsistencies, pending the meta re-read
  // 保存符合当前检查模式要求的对象编号。
  std::set<ChunkId> match;
  // 记录因布局解析失败或观测不全而无法判定的对象。
  std::set<ChunkId> unverified;
  // 统计本页无法还原分片链序的对象数。
  size_t unresolvedChainBlobs = 0;
  // 汇总日志只展示首个路由解析错误。
  std::optional<Status> firstResolveError;
};

// 在同一份路由快照上按对象分类，区分单链与整组检查的覆盖要求。
BlobVerdicts classifyBlobs(const std::map<ChunkId, BlobMeta> &blobs,
                           const std::set<flat::ChainId> &ecChainSet,
                           bool groupMode,
                           const EcFragmentListing &listing,
                           const std::shared_ptr<const hf3fs::client::RoutingInfo> &routing) {
  BlobVerdicts verdicts;
  // 以副本链元数据为准遍历对象，孤立分片不会单独产生检查项。
  for (auto &[blobId, meta] : blobs) {
    // 每个对象可能引用不同版本的链表和不同的洗牌种子。
    auto blobChains = meta.ecChains(routing);
    // 无法复原布局时不能断言分片缺失。
    if (!blobChains) {
      // A blob whose EC chain set cannot be resolved (e.g. it was encoded against a
      // chain table version no longer in the routing info) must not fail the op:
      // pagination would then retry the same page forever and the whole CR chain would
      // never get scanned. Report it unverified and move on.
      // 单独统计解析失败，不让单个历史布局阻塞整页。
      verdicts.unresolvedChainBlobs++;
      // 仅首次失败留下日志样本。
      if (!verdicts.firstResolveError) verdicts.firstResolveError = blobChains.error();
      // 将该对象列入未核实清单，继续检查其他对象。
      verdicts.unverified.insert(blobId);
      continue;
    }

    // 先判断请求的链集合是否与对象实际布局有交集。
    bool anyCovered =
        std::any_of(blobChains->begin(), blobChains->end(), [&](auto chain) { return ecChainSet.contains(chain); });
    // 完全无交集时无需查分片索引。
    if (!anyCovered) {
      // Single-chain mode: a blob not referencing this EC chain belongs to another
      // (crChain, ecChain) pair's scan — skip silently, matching the historical
      // semantics. Group mode: the caller expects its set to cover every blob on the
      // CR chain, so a blob with no overlap at all cannot be verified this round —
      // report it unverified so the caller's completeness accounting sees it.
      // 整组模式要求覆盖本页所有对象，单链模式则忽略无关对象。
      if (groupMode) {
        verdicts.unverified.insert(blobId);
      }
      continue;
    }

    // 用同一个分片键在该对象对应的各条链上查询。
    auto ecFragmentId = getChunkId(blobId, ChunkType::ECFragmentChunk);
    // 先检查存在性与标签，再决定是否具备合并校验值的条件。
    auto check = checkFragments(meta, ecFragmentId, *blobChains, ecChainSet, listing);
    // 即使其他链无法观测，明确异常仍优先进入复核。
    if (check.bad) {
      // 将详情移入按对象编号索引的疑点集合。
      verdicts.suspects[blobId] = std::move(*check.bad);
      continue;
    }
    // 单链模式只要求目标链匹配，其余链未覆盖不影响结论。
    if (!groupMode) {
      // 计入单链匹配后跳过整组校验。
      verdicts.match.insert(blobId);
      continue;
    }
    // 整组模式缺少任一观测结果就不能据此确认完整性。
    if (check.unknown) {
      // 留给下一轮重新核实，不把未知对象混入匹配结果。
      verdicts.unverified.insert(blobId);
      continue;
    }
    // All fragments present with matching etags: they belong to the same encode as this
    // meta, so the CRC invariant must hold regardless of concurrent rewrites.
    // 同版本分片齐全后，按数据片顺序复查补零后的校验值。
    if (auto mismatch = combinedFragmentCrcMismatch(meta, check.dataFragments)) {
      // 长度或校验异常与缺片一样需要排除并发改写。
      verdicts.suspects[blobId] = std::move(*mismatch);
    } else {
      // 没有额外疑点即可匹配，也包括校验算法不适用的情形。
      verdicts.match.insert(blobId);
    }
  }
  return verdicts;
}

// Reload the meta chunk of each suspect to rule out concurrent modification: a blob
// removed (kChunkNotFound) or re-encoded (etag changed) in between is not corruption.
// 复读疑点对象的元数据标签，排除跨两次列举发生的删除或重新编码。
CoTryTask<std::vector<BlobList::CorruptBlobInfo>> confirmSuspects(ExecutionContextWrapper &context,
                                                                  flat::ChainId crChain,
                                                                  const std::map<ChunkId, BlobMeta> &blobs,
                                                                  const std::map<ChunkId, Suspect> &suspects) {
  std::vector<ReadIO> reads;
  reads.reserve(suspects.size());
  // 每个疑点只安排一次副本链复读。
  for (const auto &suspect : suspects) {
    // 长度为零只取块状态和标签，无需重新解析内联布局。
    reads.push_back(context.createReadIO(crChain, suspect.first, ChunkType::MetaChunk, 0, 0, nullptr, nullptr));
  }
  // 没有疑点就省去整次批量读取。
  if (!reads.empty()) {
    // 等待读取结束，链不可用时不要求快速失败。
    co_await context.batchRead({reads.begin(), reads.end()}, false);
  }

  std::vector<BlobList::CorruptBlobInfo> corruptBlobs;
  // 逐项检查复读结果，避免把读取故障归为数据损坏。
  for (auto &read : reads) {
    auto status = read.status();
    // 失败状态中仅块不存在可以直接排除本次疑点。
    if (!status) {
      // 元数据已被删除，先前的分片期望不再有效。
      if (status.code() == StorageClientCode::kChunkNotFound) {
        continue;
      }
      // 其他错误使复核不完整，整页返回失败而非局部损坏清单。
      co_return makeError(status);
    }
    // 从元数据键还原查找初次记录所需的对象编号。
    auto blobId = getBlobId(read.chunkId);
    // 取出本页最初建立分片期望时使用的版本。
    auto &meta = blobs.at(blobId);
    // 标签仍相同才报告损坏，版本变化的疑点从本轮结果中略去。
    if (read.result.etag == meta.etag) {
      // 取回首次发现异常时记录的分类和具体证据。
      auto &suspect = suspects.at(blobId);
      auto msg = fmt::format("Blob {}@{} meta {}, {}: {}", blobId, crChain, meta, suspect.category, suspect.detail);
      XLOGF(CRITICAL, "{}", msg);
      // 返回对象编号、原布局和独立持有的报告文本。
      corruptBlobs.push_back({blobId, meta, std::move(msg)});
    }
  }
  co_return corruptBlobs;
}

}  // namespace

// 执行一页对象检查，先列副本元数据，再查分片并复核异常。
CoTryTask<CheckBlobsResult> StorageClientBlobImpl::checkBlobsImpl(ExecutionContextWrapper &context,
                                                                  const CheckBlobsOp &checkBlobs) {
  // 集合既用于发现重复链号，也用于分类时快速判断覆盖范围。
  std::set<flat::ChainId> ecChainSet(checkBlobs.ecChains.begin(), checkBlobs.ecChains.end());
  // 拒绝越界或空区间、零页长以及空或重复的分片链列表。
  if (!inBlobIdRange(checkBlobs.range) || checkBlobs.range.end <= checkBlobs.range.begin ||
      checkBlobs.range.maxNumChunkIdsToProcess == 0 || checkBlobs.ecChains.empty() ||
      ecChainSet.size() != checkBlobs.ecChains.size()) {
    co_return makeError(StorageClientCode::kInvalidArg);
  }

  // Single-chain mode keeps the historical semantics: etag-only check against one EC
  // chain, matched blobs are reported in `blobs`. Group mode (the caller passed the CR
  // group's full EC chain set) additionally requires every fragment present and combines
  // the data fragment CRCs against meta.checksum; blobs whose fragments cannot all be
  // observed this round land in `unverifiedBlobs` instead.
  // 仅按传入链数选择模式，多条链是否覆盖全部布局仍需逐对象判断。
  const bool groupMode = checkBlobs.ecChains.size() > 1;

  // 副本链上的一页元数据决定本轮范围和最终续扫位置。
  auto page = co_await listBlobMetaPage(context, checkBlobs.chainId(), checkBlobs.range);
  // 参照页失败时不能继续生成分片查询。
  CO_RETURN_ON_ERROR(page);
  // 没有编码对象时直接返回空结果，无需访问分片链。
  if (page->blobs.empty()) {
    co_return BlobList();
  }

  // incrementedAsBigEndian() here is the exclusive upper bound of the inclusive blob interval
  // [first, last] — a genuine multi-element range, not a point range like the remove sites that
  // must use rangeEndForCurrentChunk(). It is safe as is: (a) this goes through the listChunks
  // path (batchQueryChunks), which has no CLASSIC point-query rewrite even when the page holds a
  // single blob and end == begin.incrementedAsBigEndian(); (b) no valid 0x03-namespace id sorts
  // inside (ec(last), ec(last)+1) because blob ids cannot be prefixes of each other
  // (length-prefixed table + fixed-size uuid, or fixed 16-byte file-style ids). Caveat: (b) is an
  // encoding invariant, not a contract of incrementedAsBigEndian() — revisit if a
  // prefix-extensible blob id layout ever lands in this namespace.
  // 有序映射的最小键换成分片前缀，作为包含在内的下界。
  ChunkId ecBegin = getChunkId(getBlobId(page->blobs.begin()->first), ChunkType::ECFragmentChunk);
  // 最大对象编号按大端加一后换前缀，使区间包含最后一个对象。
  ChunkId ecEnd =
      getChunkId(getBlobId(page->blobs.rbegin()->first).incrementedAsBigEndian(), ChunkType::ECFragmentChunk);
  // 各链独立翻页查完整个窗口，不假定分片页数与元数据页数相同。
  auto listing =
      co_await listEcFragments(context, checkBlobs.ecChains, ecBegin, ecEnd, checkBlobs.range.maxNumChunkIdsToProcess);
  // The op fails only when every chain failed (which for single-chain mode matches the
  // historical behavior). A partial failure keeps the healthy chains' verdicts: definite
  // evidence (missing fragment / etag mismatch) observed there is still reported, only
  // blobs whose remaining fragments sit on the failed chains degrade to `unverifiedBlobs`.
  // 所有链都失败时没有完整的链可供检查，单链失败也符合此条件。
  if (listing.failedChains.size() == checkBlobs.ecChains.size()) {
    // 传回首个列举错误，调用者不能据此推进本页游标。
    co_return makeError(*listing.firstError);
  }

  // 用当前路由解释每个对象的历史布局，并结合失败链信息分类。
  auto verdicts = classifyBlobs(page->blobs, ecChainSet, groupMode, listing, getCurrentRoutingInfo());
  // 有布局无法解析时按页汇总，结果仍包含这些未核实对象。
  if (verdicts.unresolvedChainBlobs > 0) {
    XLOGF(WARN,
          "checkBlobs on {} could not resolve the EC chains of {} blobs, first error: {}",
          checkBlobs.chainId(),
          verdicts.unresolvedChainBlobs,
          *verdicts.firstResolveError);
  }

  // 只对明确疑点追加副本链读取，降低正常扫描的读取量。
  auto corruptBlobs = co_await confirmSuspects(context, checkBlobs.chainId(), page->blobs, verdicts.suspects);
  // 复读遇到块不存在会略过该对象，其他读错误才会使整页失败。
  CO_RETURN_ON_ERROR(corruptBlobs);

  // 分别组装三类对象以及独立的链级失败信息。
  BlobList blobList;
  // 复读时已消失或换标的对象不计入三类结果，续扫仍以最初列出的元数据页为准。
  if (page->nextEnd) {
    // 保留原扫描下界与每页上限。
    blobList.nextRange = checkBlobs.range;
    // listChunks iterates from large to small, so we advance pagination by shrinking the end (lower bound).
    // 将本页最小对象编号设为下一页排他上界。
    blobList.nextRange->end = *page->nextEnd;
  }
  // 按匹配数预留空间，避免复制元数据时反复扩容。
  blobList.blobs.reserve(verdicts.match.size());
  // 依对象编号升序输出匹配项，翻页仍沿降序进行。
  for (auto &blobId : verdicts.match) {
    // 附带首次列举的布局，结果不借用局部页的存储。
    blobList.blobs.push_back({blobId, page->blobs.at(blobId)});
  }
  // 未核实项单独分配，便于后台统计覆盖情况。
  blobList.unverifiedBlobs.reserve(verdicts.unverified.size());
  // 遍历所有证据不足的对象，包含无法解析链表的对象。
  for (auto &blobId : verdicts.unverified) {
    // 即使缺少分片观测也保留原始元数据。
    blobList.unverifiedBlobs.push_back({blobId, page->blobs.at(blobId)});
  }
  // 失败链先前列出的片仍可匹配，validateBlob 单独汇总链号，不按失败链数推算未核实对象数。
  blobList.failedEcChains.assign(listing.failedChains.begin(), listing.failedChains.end());
  // 将通过版本复核的损坏报告转交给调用者。
  blobList.corruptBlobs = std::move(*corruptBlobs);
  co_return blobList;
}

// 批量运行独立的清点请求，单项状态由原操作对象承载。
CoTryTask<void> StorageClientBlobImpl::batchCheckBlobs(std::span<CheckBlobsOp> checkOps,
                                                       const flat::UserInfo &userInfo,
                                                       const txn::TransactionOptions &options,
                                                       std::vector<CheckBlobsOp *> *failedIOs) {
  // 先逐项验证范围，再为有效操作创建事务并在结束后汇集失败指针。
  co_await startTransactions(MethodType::batchCheckBlobs,
                             checkOps,
                             &StorageClientBlobImpl::checkBlobsImpl,
                             userInfo,
                             options,
                             validateChunkIdRange,
                             failedIOs);
  // validateBlob 遇到单项错误就停止当前源链的翻页，成功页中有未核实项仍可续扫。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob
