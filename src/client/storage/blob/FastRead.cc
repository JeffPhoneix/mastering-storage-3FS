#include <array>
#include <cstring>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/ECReadInternal.h"
#include "client/storage/blob/FastReadOptions.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/Metrics.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/monitor/Sample.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

namespace {

// Why one IO could not be completed on the fast path and must fall back to the
// transaction path. The enumerator name IS the "tag" of num_fast_read_fallback (via
// magic_enum), hence the snake_case.
// 每个未能在快速路径完成的请求保留一个回退原因，枚举名同时用于指标标签。
enum class FallbackReason : size_t {
  // 主动注入失败，首轮和第二轮对元数据的复用条件不同。
  fault_injection = 0,
  // 数据或元数据子读出现缺块以外的错误。
  cr_read_failed,
  // 同组读到两种本应互斥的块，需要事务重新确认。
  meta_and_data,
  // 元数据载荷校验或反序列化失败。
  meta_corrupt,
  // 成功结果缺少用于识别对象版本的标记。
  empty_etag,
  // 元数据中的参数无法得到有效编码器。
  bad_encoding,
  // 当前路由快照无法还原分片链序列。
  routing,
  // 所需链预检不可用，需要交给支持重建的事务路径。
  need_reconstruct,
  // 第二轮缺片，第一轮元数据可能已经过期。
  frag_not_found,
  // 预检通过后实际读取报告链不可用。
  frag_chain_unavailable,
  // 其他分片读取错误，保留交由事务处理的机会。
  frag_read_failed,
  // 分片版本与首轮元数据不一致，不能沿用这份提示。
  frag_etag_mismatch,
  // 分片响应长度与计划不符，不能提交不完整的逻辑结果。
  frag_short_read,
  // 分段校验合并失败或整对象校验值不一致。
  checksum,
};

// Per-reason variants of the request tag set for num_fast_read_fallback. Building a
// TagSet deep-copies the whole tag map, so the variants are created once and cached: the
// fast path serves only batchRead, hence requestTagSet has the same content on every call.
// Do NOT reuse this helper for another methodType or an enriched tag set — the static
// cache would silently keep serving the first caller's tags (the assert below catches it).
// 按回退原因取预生成的批量读标签，避免每次失败都复制整套标签。
const monitor::TagSet &fallbackTagSet(const monitor::TagSet &requestTagSet, FallbackReason reason) {
  // 保存第一次调用的请求标签，供以后核对缓存的适用范围。
  static const auto cachedRequestTagSet = requestTagSet;
  // 首次调用同步构造所有原因对应的标签，之后只读访问。
  static const auto tagSets = [&requestTagSet] {
    // 数组大小随原因项数确定，索引依赖枚举从零连续编号。
    std::array<monitor::TagSet, magic_enum::enum_count<FallbackReason>()> sets;
    // 为每一种可能的回退原因分别派生标签集合。
    for (auto r : magic_enum::enum_values<FallbackReason>()) {
      // 用枚举数值定位槽位，用枚举名称写入可读的原因标签。
      sets[static_cast<size_t>(r)] =
          requestTagSet.newTagSet(monitor::TagKey::kTag, std::string(magic_enum::enum_name(r)));
    }
    // 返回整组标签作为静态缓存，引用不依赖本轮请求存活。
    return sets;
  }();
  // 若以后传入不同的基础标签，缓存会把流量归到错误维度。
  XLOGF_IF(DFATAL,
           requestTagSet != cachedRequestTagSet,
           "BUG: fallbackTagSet called with a tag set different from the cached one");
  // 借用与当前原因对应的静态标签，不复制标签表。
  return tagSets[static_cast<size_t>(reason)];
}

// Mirror of ExecutionContextWrapper::checkReadResult's metric recording, so the per-chunk
// read metrics (num_readed_chunks & co.) keep counting fast-path traffic instead of only
// the fallback's. The slow path's empty-etag FATAL is not replicated here: the fast path
// answers an empty etag by falling back (see classifyCrReadResult), and the transaction
// path enforces the invariant when it re-reads.
// 快速路径绕过事务上下文，需在底层批读完成后自行记录逐块指标。
void recordChunkReadMetrics(std::span<ReadIO> reads,
                            const ChunkTagSets &chunkTags,
                            const monitor::TagSet &requestTagSet) {
  // 逐个统计物理子读，同一逻辑请求可以贡献多个块结果。
  for (auto &read : reads) {
    // 依据块号区分副本数据、元数据和纠删分片。
    const auto &tagset = chunkTags.of(read.chunkId);
    // 长度结果有值即成功，零字节探测也说明块存在。
    if (read.result.lengthInfo) {
      // 计入成功块数，字节指标则使用实际返回长度。
      num_readed_chunks.addSample(1, tagset);
      num_readed_chunk_bytes.addSample(*read.result.lengthInfo, tagset);
      // 记录该块类型的存在次数。
      num_read_chunk_exists.addSample(1, tagset);
    // 除客户端缺块码外，其他失败按状态码单独归类。
    } else if (read.statusCode() != StorageClientCode::kChunkNotFound) {
      // 从请求标签派生错误标签，保留失败原因。
      num_read_chunk_failed.addSample(1, errorTagSet(requestTagSet, read.statusCode()));
    } else {
      // 缺块在形态探测中可能完全正常，单独计数。
      num_read_chunk_not_found.addSample(1, tagset);
    }
  }
}

// Per-ReadIO state across the two fast-path rounds.
// 一个状态对象贯穿两轮快速读，保留原请求、分片位置和回退决策。
struct FastReadState {
  // 借用批次中的原请求，完成时直接写回，回退时也用该地址查提示。
  ReadIO *io = nullptr;
  // 持有首轮解析出的元数据，必要时移动到回退批次的提示表。
  std::optional<BlobMeta> blobMeta;
  // 裁到对象末尾后的有效字节数，只为非空纠删读取设置。
  uint32_t newLength = 0;
  // Round 2 (EC blobs only): the read covers fragments [firstFrag, lastFrag], one
  // contiguous range per fragment (no overwrite range on the fast path), recomputed on
  // the fly by fragmentRange(). fragBegin is the flat index of this IO's first fragment
  // read in the shared fragReads vector.
  // 分片号到目标链的映射，由首轮元数据结合路由快照生成。
  std::vector<flat::ChainId> ecChains;
  // 请求起点所在的分片号，从零开始。
  uint32_t firstFrag = 0;
  // 最后一个有效字节所在的分片号，循环包含这一片。
  uint32_t lastFrag = 0;
  // 本请求在共享分片请求数组中的起始下标。
  size_t fragBegin = 0;
  // 首轮确认可直接读片后置位，控制第二轮构造和验收。
  bool needEC = false;
  // 只供本协程筛除已有结果的项，缺块也算完成，调用者仍要等待批次返回。
  bool done = false;
  // 未完成项必须在移交事务前给出具体原因。
  std::optional<FallbackReason> fallbackReason;
  // 仅在回退原因允许且仍持有元数据时才可传递提示。
  bool metaHintUsable = false;

  // The hint may only be reused by the fallback when the failure says nothing about the
  // meta being stale; not-found/etag-mismatch failures mean it IS stale.
  // 登记回退决策，默认要求事务重新探测元数据。
  void failOver(FallbackReason reason, bool hintUsable = false) {
    // 原因供批次末尾计数，原请求此时尚未完成。
    fallbackReason = reason;
    // 即使失败与版本无关，也只有已解析的元数据能交给事务。
    metaHintUsable = hintUsable && blobMeta.has_value();
  }
};

// Fragment-local intersection of the blob range [offset, end) with fragment `frag`.
// 对已知相交的分片计算请求落在其中的连续片内范围。
IORange fragmentRange(uint32_t frag, uint32_t offset, uint32_t end, uint32_t fragmentLength) {
  // 起点取请求和分片两者较晚的全局位置。
  auto begin = std::max(offset, frag * fragmentLength);
  // 先裁到较早的排他终点，再将起点换算成片内偏移。
  return IORange(begin - frag * fragmentLength, std::min(end, (frag + 1) * fragmentLength) - begin);
}

// Classify one IO from the round-1 single-RPC snapshot: complete it right away (CR data
// present / blob absent / empty read), stage it for the round-2 fragment read (EC blob,
// all chains available), or mark it for fallback. Returns the number of round-2 fragment
// reads the IO needs (0 unless staged).
// 根据同组数据和元数据响应决定直接完成、回退或预留第二轮读片数。
size_t classifyCrReadResult(FastReadState &st,
                            ReadIO &dataRead,
                            ReadIO &metaRead,
                            const std::shared_ptr<const hf3fs::client::RoutingInfo> &routing,
                            const monitor::TagSet &requestTagSet) {
  // 借用原请求，子读响应与最终结果分开保存。
  auto &read = *st.io;

  // 首轮注入故障时尚未验证元数据，不允许向事务传提示。
  if (FAULT_INJECTION()) {
    // 记录模拟失败，避免将其计入真实链故障。
    st.failOver(FallbackReason::fault_injection);
    // 此项不占用第二轮分片数组。
    return 0;
  }

  // 分别取出两种块的状态，单看一侧缺失无法判断存储形态。
  auto dataStatus = dataRead.status();
  auto metaStatus = metaRead.status();
  // 任一侧发生缺块以外的错误时，这组结果不足以判定对象状态。
  if ((!dataStatus && !isChunkNotFound(dataStatus)) || (!metaStatus && !isChunkNotFound(metaStatus))) {
    // 交给事务重新成组探测，不采纳另一侧的部分成功。
    st.failOver(FallbackReason::cr_read_failed);
    // 首轮失败项不追加分片读取。
    return 0;
  }

  // 元数据缺块时直接采用同组数据块的结果，两块都缺失也无需重试。
  if (!metaStatus) {
    // No blob meta: the blob is stored as CR, or absent. Both outcomes are final — the
    // single-RPC snapshot cannot observe a CR<->EC transition halfway, and the
    // transaction path would return the same result without retrying.
    // 数据块存在时可直接采用副本读响应。
    if (dataStatus) {
      // 即使成功读取零字节也要求返回非空版本标记。
      if (dataRead.result.etag.empty()) {
        // The transaction path treats an empty etag on a successful read as a server bug
        // (checkReadResult FATALs) — same as the empty meta etag below, don't return it
        // silently; fall back and let the transaction path enforce the contract.
        // 让事务路径重新读取并执行成功结果的标记检查。
        st.failOver(FallbackReason::empty_etag);
        // 不能将缺少版本标记的结果作为快速读成功发布。
        return 0;
      }
      // 按一次副本命中及实际读回字节数记账。
      num_data_exists.addSample(1, requestTagSet);
      read_cr_bytes.addSample(*dataRead.result.lengthInfo, requestTagSet);
      // sendReadBatch 对有目的地址的内联读调用 setData，只有子读另指别处时才需补拷贝。
      if (dataRead.data != read.data && dataRead.data != nullptr && *dataRead.result.lengthInfo > 0) {
        // inline transmission repointed the sub-read at its allocated buffer
        // 只复制实际返回字节，允许副本在对象末尾短读。
        memcpy(read.data, dataRead.data, *dataRead.result.lengthInfo);
      }
      // 将子读结果移入原请求，保留版本、长度和可能的内联载荷。
      setResultOfOp(st.io, std::move(dataRead.result));
    } else {
      // 同组两块均缺失可直接报告对象不存在，无需发起事务复查。
      setResultOfOp(st.io, IOResult(StorageClientCode::kChunkNotFound));
    }
    // 标记此项已有最终状态，后续移交时会跳过它。
    st.done = true;
    // 副本和缺失结果都无需读片。
    return 0;
  }

  // blob meta exists
  // 已确认元数据存在，此时若数据也存在就违反形态互斥约定。
  if (dataStatus) {
    // Meta + data both present is kFoundBug territory; let the transaction path observe
    // and report it.
    // 让普通探测重新确认冲突，避免任意选择一份数据。
    st.failOver(FallbackReason::meta_and_data);
    // 冲突项不参与第二轮。
    return 0;
  }
  // 按元数据存在计数，后续仍要校验载荷内容。
  num_meta_exists.addSample(1, requestTagSet);
  // 在跨轮状态内构造元数据对象，解析成功后无需额外复制。
  auto &blobMeta = st.blobMeta.emplace();
  // 验证内联载荷并解析布局，同时接管元数据响应中的版本信息。
  if (!blobMeta.deserialize(read.chainId(), read.chunkId, std::move(metaRead.result))) {
    // 丢弃可能仅解析了一部分的对象。
    st.blobMeta.reset();
    // 记录损坏原因，回退时重新读元数据。
    st.failOver(FallbackReason::meta_corrupt);
    // 没有可信布局就无法计算分片数。
    return 0;
  }
  // 根据编码参数获取编码器和统一片长。
  auto ec = blobMeta.getErasureCode();
  // 编码参数不可用时不能安全执行后面的分片除法。
  if (!ec) {
    // 这份元数据也不能作为事务提示。
    st.blobMeta.reset();
    // 将编码参数错误与载荷解析失败分开统计。
    st.failOver(FallbackReason::bad_encoding);
    // 跳过当前请求的分片规划。
    return 0;
  }
  // 两轮之间依靠非空标记识别对象变化，两个空值相等不能证明版本一致。
  if (blobMeta.etag.empty()) {
    // A server that returns no etag (e.g. an old version) voids the etag comparison that
    // protects the window between the two rounds — an empty fragment etag would "match"
    // an empty meta etag. The transaction path rejects empty etags on read.
    // 去掉无法验证代际的元数据。
    st.blobMeta.reset();
    // 交由事务路径执行更严格的成功响应检查。
    st.failOver(FallbackReason::empty_etag);
    // 缺少标记时不启动第二轮。
    return 0;
  }

  // 请求长度为零或起点已到达或越过对象末尾时，凭元数据即可完成。
  if (read.offset >= blobMeta.length || read.length == 0) {
    // 构造空载荷的校验值，保持与普通读一致。
    auto checksum = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
    // 使用元数据中的对象版本和全长发布零字节成功。
    setResultOfOp(st.io, blobMeta.createBlobIOResult(0, checksum));
    // 该请求已完成，无需进入回退列表。
    st.done = true;
    // 空读不消耗第二轮槽位。
    return 0;
  }

  // 将有效长度限制在对象末尾，后面减一时已保证非零。
  st.newLength = std::min(blobMeta.length - read.offset, read.length);
  // 使用编码布局中的统一字节跨度换算分片号。
  auto fragmentLength = ec->fragmentLength;
  // 起始字节除以片长即为首片下标。
  st.firstFrag = read.offset / fragmentLength;
  // 用最后一个有效字节定位末片，恰好在边界结束时不会多读下一片。
  st.lastFrag = (read.offset + st.newLength - 1) / fragmentLength;
  // 用首轮后取得的路由快照恢复实际分片链序。
  auto ecChains = blobMeta.ecChains(routing);
  // 路由未就绪或链表解析失败时不能构造物理请求。
  if (!ecChains) {
    // 路由故障没有直接否定对象版本，事务首轮可用新路由重算。
    st.failOver(FallbackReason::routing, /*hintUsable=*/true);
    // 此轮不提交缺少链映射的分片读。
    return 0;
  }
  // 移交链序列给跨轮状态，第二轮按原片号寻址。
  st.ecChains = std::move(*ecChains);

  // 只预检实际覆盖的数据片，不因无关校验链故障而回退。
  for (auto fragmentIdx = st.firstFrag; fragmentIdx <= st.lastFrag; fragmentIdx++) {
    // 任何一个所需片缺少服务目标就放弃该对象的整组快速读。
    if (!checkChainAvailable(*routing->raw(), st.ecChains.at(fragmentIdx), {})) {
      // Needs reconstruction; only the transaction path does that. The meta itself is
      // not suspect, so pass it along as a hint.
      // 保留已验证的布局，由普通纠删路径选择重建来源。
      st.failOver(FallbackReason::need_reconstruct, /*hintUsable=*/true);
      // 整项回退，不提前提交已通过检查的前几片。
      return 0;
    }
  }
  // 所有目标均通过预检，允许第二轮构造子读。
  st.needEC = true;
  // 首尾片都计入，每片只产生一个连续请求。
  return st.lastFrag - st.firstFrag + 1;
}

// Verify one IO's round-2 fragment reads (status, etag against the round-1 meta, length,
// checksum) and complete it, or mark it for fallback. The data already sits in the user
// buffer; on fallback the transaction path simply overwrites it.
// 逐片验收第二轮结果并按逻辑顺序合并校验，整项通过后才发布成功。
void finishEcRead(FastReadState &st, std::span<ReadIO> fragReads, const monitor::TagSet &requestTagSet) {
  // 原请求给出最终数据区和本次读的全局起点。
  auto &read = *st.io;
  // 首轮保留的元数据用于识别两轮之间的对象变化。
  const auto &blobMeta = *st.blobMeta;

  // 第二轮注入故障时已取得可解析的元数据。
  if (FAULT_INJECTION()) {
    // 允许事务首轮复用提示，模拟故障本身不表明版本变化。
    st.failOver(FallbackReason::fault_injection, /*hintUsable=*/true);
    // 不再采用本轮分片响应。
    return;
  }

  // 空值表示目前检查过的分片均可用，首次异常即停止。
  std::optional<FallbackReason> reason;
  // 默认允许复用元数据，发现缺块、版本冲突或整对象校验冲突时撤销。
  bool metaHintUsable = true;
  // 仅累计通过检查并成功合并校验的字节。
  size_t bytes = 0;
  // 用与发起子读时相同的片长还原每片范围。
  auto fragmentLength = blobMeta.fragmentLength();
  // 读取终点以裁剪后的实际长度计算，不包含末端字节。
  auto readEnd = read.offset + st.newLength;
  // 按片号从空串开始合并，保持与对象字节顺序一致。
  auto checksum = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
  // 从该请求自己的首片下标开始消费共享数组。
  size_t idx = st.fragBegin;
  // Same loop shape as the round-2 build in fastReadAttempt, so idx walks exactly this
  // IO's reads.
  // 整批已返回，按片号遇到的首个错误决定能否复用提示，后续分片不再参与判断。
  for (auto fragmentIdx = st.firstFrag; !reason && fragmentIdx <= st.lastFrag; fragmentIdx++) {
    // 重新计算片内交集，省去跨轮保存每片偏移的空间。
    auto range = fragmentRange(fragmentIdx, read.offset, readEnd, fragmentLength);
    // 先取当前片再前移共享数组游标。
    auto &frag = fragReads[idx++];
    // 从子读状态判断传输和底层校验是否成功。
    auto status = frag.status();
    // 出错时长度不可用，先分类决定是否能保留首轮元数据。
    if (!status) {
      // 缺片可能来自两轮之间的改写或删除。
      if (isChunkNotFound(status)) {
        // The blob was rewritten/removed between the two rounds; the cached meta is
        // stale, so the fallback must re-read it.
        // 记录缺片原因，区别于链暂时无法服务。
        reason = FallbackReason::frag_not_found;
        // 回退后必须重新确认对象是否仍为同一代纠删数据。
        metaHintUsable = false;
      // 链预检与实际读之间可能发生状态变化。
      } else if (status.code() == StorageClientCode::kChainUnavailable) {
        // Chain went down between the pre-check and the read (fail-fast, see the round-2
        // build loop). The meta is not suspect: the fallback reconstructs.
        // 事务首轮可复用元数据，重新取到的路由若仍判该链不可用才安排解码。
        reason = FallbackReason::frag_chain_unavailable;
      } else {
        // 其他读错误也交回事务处理，未直接证实布局过期。
        reason = FallbackReason::frag_read_failed;
      }
      // 当前对象只记录首个异常，后续分片不再参与合并。
      break;
    }
    // 响应成功仍要核对分片是否属于首轮看到的对象版本。
    if (frag.result.etag != blobMeta.etag) {
      // 记录代际冲突，防止新旧分片拼成一次成功读取。
      reason = FallbackReason::frag_etag_mismatch;
      // 不把已经与分片矛盾的元数据传给事务。
      metaHintUsable = false;
      // 到此放弃已累计的部分校验结果。
      break;
    }
    // 分片范围已按实际长度裁剪，任何长度差异都不能作为正常末尾返回。
    if (*frag.result.lengthInfo != frag.length) {
      // 标记读长异常，保留由事务重新读取分片的机会。
      reason = FallbackReason::frag_short_read;
      // 不使用未读满的目标区计算校验。
      break;
    }
    // 用分片全局起点加片内偏移，再减去请求起点定位用户目标。
    auto intended = read.data + fragmentIdx * fragmentLength + range.offset - read.offset;
    // 仅在子读另有非空数据地址时补拷贝，通常底层已写入目标。
    if (frag.data != intended && frag.data != nullptr) {
      // inline transmission repointed the sub-read at its allocated buffer
      // 长度已核对，复制完整片内请求即可。
      memcpy(intended, frag.data, frag.length);
    }
    // Reuse the per-range checksum the server computed and the transport layer already
    // verified against the received bytes (verifyChecksum runs before this loop, and a
    // mismatch would have failed frag.status() above). Re-hashing the user buffer here
    // would be a second CRC32C pass over the same data. Fall back to computing locally
    // only if the server returned no usable CRC32C (e.g. checksum type is NONE).
    // 服务端返回可复用的校验类型时，直接按该段长度拼接。
    if (frag.result.checksum.type == ChecksumType::CRC32C) {
      // 合并也可能失败，失败时不能把前缀校验当成完整结果。
      if (!checksum.combine(frag.result.checksum, frag.length)) {
        // 这里只是校验合并失败，仍允许事务利用元数据。
        reason = FallbackReason::checksum;
        // 终止当前对象的分片验收。
        break;
      }
    } else {
      // 响应缺少可用的同类校验值时，从最终目标字节本地计算。
      auto crc = ChecksumInfo::create(ChecksumType::CRC32C, intended, frag.length);
      // 本地计算的片段也要以追加长度参与同样的顺序合并。
      if (!checksum.combine(crc, frag.length)) {
        // 合并失败转入事务路径，不发布不完整的校验值。
        reason = FallbackReason::checksum;
        // 余下各片无需继续参与本轮合并。
        break;
      }
    }
    // 当前分片通过全部检查后才累计实际字节数。
    bytes += frag.length;
  }
  // 所有片成功才有意义检查消费数量和整对象校验。
  if (!reason) {
    // Guards the loop shape staying in sync with the round-2 build in fastReadAttempt
    // (exactly one read per fragment); a mismatch would silently consume other IOs' reads.
    // 确认验收循环恰好消费本请求预留的分片个数。
    XLOGF_IF(FATAL,
             idx != st.fragBegin + (st.lastFrag - st.firstFrag + 1),
             "BUG: fast read fragment loop out of sync: idx {} fragBegin {} frags [{}, {}]",
             idx,
             st.fragBegin,
             st.firstFrag,
             st.lastFrag);
    // 裁剪后的请求若从零覆盖全长，就能用元数据作独立比对。
    auto fullRead = read.offset == 0 && st.newLength == blobMeta.length;
    // 局部读不能拿区间校验值与整对象校验值比较。
    if (fullRead && checksum != blobMeta.checksum) {
      XLOGF(DFATAL,
            "Blob {}@{} fast read checksum {} != {}, meta {}",
            read.chunkId,
            read.chainId(),
            checksum,
            blobMeta.checksum,
            blobMeta);
      // 各片单独成功仍可能与对象记录不一致，改由事务重新读取。
      reason = FallbackReason::checksum;
      // 此时连首轮元数据也要重新取得，不能继续用作提示。
      metaHintUsable = false;
    }
  }
  // 一处失败会使整个逻辑请求回退，目标区可能已写入部分字节。
  if (reason) {
    // 一并交给移交阶段保存首个原因及元数据能否复用的判定。
    st.failOver(*reason, metaHintUsable);
    // 保持未完成，回退后只能按原请求最终的 lengthInfo 消费目标区，失败时不能使用已写字节。
    return;
  }

  // 只在整个对象请求验收通过后记录快速读交付字节数。
  read_ec_bytes.addSample(bytes, requestTagSet);
  // 用元数据携带的版本和本次合并的区间校验构造最终结果。
  setResultOfOp(st.io, blobMeta.createBlobIOResult(st.newLength, checksum));
  // 移交循环据此跳过本项，其他请求仍可能需要事务重试。
  st.done = true;
}

}  // namespace

// 将整批有效请求拆成一次形态探测和至多一次分片批读，输出需回退的原请求。
CoTask<void> StorageClientBlobImpl::fastReadAttempt(const std::vector<ReadIO *> &readIOs,
                                                    const flat::UserInfo &userInfo,
                                                    const ReadOptions &options,
                                                    const monitor::TagSet &requestTagSet,
                                                    std::vector<ReadIO *> &fallbackIOs,
                                                    std::unordered_map<const ReadIO *, BlobMeta> &metaHints) {
  // 参数筛选后可能没有可读项，此时不访问缓存或下发空批次。
  if (readIOs.empty()) co_return;
  // 统计真正尝试快速读取的逻辑请求数。
  num_fast_read_ops.addSample(readIOs.size(), requestTagSet);

  // 每线程单独更新缓存项，无需在不同工作线程间共享可变条目。
  thread_local FastReadOptionsCache optionsCache;
  // 持有不可变选项的共享引用，协程挂起期间缓存替换不影响这两轮。
  auto readOptions = optionsCache.get(options, config_.read_fast_path_max_retry_time(), config_.retry());
  // Per-chunk-type metric tag sets, prebuilt once per user call like the transaction path
  // does (see ChunkTagSets).
  // 预建本批各块类型的标签，供两轮底层读取共用。
  ChunkTagSets chunkTags{requestTagSet};

  // Round 1: read CR data + blob meta of every IO in one batchMultiRead. Each IO's two
  // sub-reads share one MultiReadIO, so they are served by a single RPC snapshot
  // (CR<->EC transitions flip data/meta atomically w.r.t. one RPC), same as readCR.
  // 状态数组与输入一一对应，跨两次等待保存分流信息。
  std::vector<FastReadState> states;
  // 按输入项数预留容量，批量构造期间无需搬迁已有状态。
  states.reserve(readIOs.size());
  // Two sub-reads per IO, flat: [2*i] = DataChunk (into the user buffer), [2*i+1] =
  // MetaChunk (inline).
  // 两个相邻子读构成一个对象的探测组，数组持有各自响应。
  std::vector<ReadIO> crReads;
  // 每个原请求固定占用两个槽位，后续成组视图依赖其连续存储。
  crReads.reserve(2 * readIOs.size());
  // 按输入顺序先放数据块再放元数据块，与分类时的下标一致。
  for (auto io : readIOs) {
    // 仅借用原请求地址，便于直接回填结果或作为提示表键。
    states.emplace_back().io = io;
    // the blob id already is the DataChunk id
    // A metadata-only probe must not expose a caller's unused buffer to the CR client.
    // 数据块沿用原偏移和长度，零长度时明确屏蔽两个缓冲区参数。
    crReads.push_back(txnClient_->createReadIO(io->chainId(),
                                               io->chunkId,
                                               io->offset,
                                               io->length,
                                               io->length ? io->data : nullptr,
                                               io->length ? io->buffer : nullptr));
    // 元数据块从头内联读取至多四千零九十六字节，不写入用户数据区。
    crReads.push_back(
        txnClient_
            ->createReadIO(io->chainId(), getChunkId(io->chunkId, ChunkType::MetaChunk), 0, 4096, nullptr, nullptr));
  }
  // 每对探测计作一次逻辑副本读。
  num_read_cr.addSample(states.size(), requestTagSet);

  // 组请求借用前面已完整构造的子读数组，等待期间不可使其失效。
  std::vector<MultiReadIO> multiReads;
  // 每个对象对应一个同链读取组，底层可以合批调度多个组。
  multiReads.reserve(states.size());
  // 以状态下标定位同一对象的相邻两个子请求。
  for (size_t i = 0; i < states.size(); i++) {
    // Fail fast on an unavailable chain: kChainUnavailable is not a permanent error, so
    // without this a single bad chain would hold the whole batch hostage for the full
    // retry budget before the fallback (the only path that can read around it) runs.
    // 每对数据和元数据由同一目标成组读取，快照范围限于这一对。
    multiReads.push_back(txnClient_->createMultiReadIO({&crReads[2 * i], 2}, /*failFastIfChainUnavailable=*/true));
  }
  // 仅一块缺失时组合状态也可能报错，须等批读结束后分别检查两个子读。
  co_await txnClient_->batchMultiRead({multiReads.data(), multiReads.size()}, userInfo, *readOptions);
  // 分类前先记下真实块级流量，后续回退的项也已发生这次探测。
  recordChunkReadMetrics({crReads.data(), crReads.size()}, chunkTags, requestTagSet);

  // 首轮完成后取统一路由快照，供本批纠删对象预检。
  auto routing = getCurrentRoutingInfo();
  // 累计第二轮真正要创建的子读数，排除完成项和回退项。
  size_t totalFragReads = 0;
  // 用同一位置的状态及两个子读还原该对象的存储形态。
  for (size_t i = 0; i < states.size(); i++) {
    // 分类会直接回填副本或空读结果，仅待直读的纠删项贡献片数。
    totalFragReads += classifyCrReadResult(states[i], crReads[2 * i], crReads[2 * i + 1], routing, requestTagSet);
  }

  // Round 2: read the EC fragments of all remaining IOs in one batchRead, straight into
  // the user buffers (with no overwrite range every fragment range lands inside the user
  // buffer, so no extra allocation and no copy are needed).
  // 所有待直读的对象共用连续数组，各自记录首片位置。
  std::vector<ReadIO> fragReads;
  // 按分类阶段算出的片数一次预留第二轮容量。
  fragReads.reserve(totalFragReads);
  // 依次展开每个已通过路由预检的纠删请求。
  for (auto &st : states) {
    // 已经完成或必须回退的项都不能在这里读片。
    if (!st.needEC) continue;
    // 从原请求取得用户目标地址和注册区信息。
    auto &read = *st.io;
    // 片长由首轮校验过的对象长度和数据片数确定。
    auto fragmentLength = st.blobMeta->fragmentLength();
    // 排他终点使用裁剪后的长度，避免请求最后一片的填充字节。
    auto readEnd = read.offset + st.newLength;
    // 派生同一对象各链共用的分片块号。
    auto fragChunkId = getChunkId(read.chunkId, ChunkType::ECFragmentChunk);
    // 记录追加前的数组大小，验收时从这个位置开始取片。
    st.fragBegin = fragReads.size();
    // 按首片到末片的顺序连续追加，确保后续能按字节序合并校验。
    for (auto fragmentIdx = st.firstFrag; fragmentIdx <= st.lastFrag; fragmentIdx++) {
      // 计算该片覆盖的片内偏移和长度，首尾片可以只读部分。
      auto range = fragmentRange(fragmentIdx, read.offset, readEnd, fragmentLength);
      // 将片内位置转换为用户目标相对于本次请求首字节的偏移。
      auto dataOffset = fragmentIdx * fragmentLength + range.offset - read.offset;
      // 子读使用该片所在链和片内范围，接收位置则落在原请求目标区。
      fragReads.push_back(txnClient_->createReadIO(st.ecChains.at(fragmentIdx),
                                                   fragChunkId,
                                                   range.offset,
                                                   range.length,
                                                   read.data + dataOffset,
                                                   read.buffer));
      // The chain availability pre-check in classifyCrReadResult races with chain state
      // changes; if a chain goes down in between, give up after one real attempt instead
      // of burning the whole retry budget — only the transaction path can reconstruct
      // around a dead chain.
      // 预检后链仍可能下线，默认让 kChainUnavailable 退出子读重试，等整批返回再回退。
      fragReads.back().failFastIfChainUnavailable = true;
    }
    // 不论覆盖多少分片，每个逻辑请求只计一次纠删读。
    num_read_ec.addSample(1, requestTagSet);
  }

  // 全部首轮完成或回退时可省去第二轮提交。
  if (!fragReads.empty()) {
    // 等待所有分片读结束并保留各自状态，单片成功还不能完成逻辑请求。
    co_await txnClient_->batchRead({fragReads.data(), fragReads.size()}, userInfo, *readOptions);
    // 按真实分片响应统计命中、缺块和失败。
    recordChunkReadMetrics({fragReads.data(), fragReads.size()}, chunkTags, requestTagSet);
  }

  // 逐个对象验收各自的连续结果段，互不借用其他对象的分片。
  for (auto &st : states) {
    // 仅为已构造分片请求的状态执行版本、长度和校验检查。
    if (st.needEC) finishEcRead(st, {fragReads.data(), fragReads.size()}, requestTagSet);
  }

  // Hand over: completed IOs already carry their result; the rest go to the transaction
  // path, with the round-1 meta attached when it is known not to be stale.
  // 两轮都结束后统一分流，只有尚未完成的请求进入事务队列。
  for (auto &st : states) {
    // 已有确定结果的请求无需重新读，即使结果是对象缺失。
    if (st.done) {
      // 此处统计快速路径给出最终结果的次数，包含确定的缺块。
      num_fast_read_completed.addSample(1, requestTagSet);
      // 跳过回退计数及元数据移交。
      continue;
    }
    // 未完成却没有回退原因表示分类或验收遗漏了状态转换。
    XLOGF_IF(FATAL, !st.fallbackReason, "BUG: fast read state neither done nor marked for fallback");
    // 每个回退项仅按最终记录的一个原因计数。
    num_fast_read_fallback.addSample(1, fallbackTagSet(requestTagSet, *st.fallbackReason));
    // 保存指向原请求的指针，事务会在同一对象上覆盖结果。
    fallbackIOs.push_back(st.io);
    // 仅移交仍可复用的元数据，过期或未验证的数据随状态释放。
    if (st.metaHintUsable) {
      // 将元数据移动到外层表，保证本协程结束后事务仍能借用。
      metaHints.emplace(st.io, std::move(*st.blobMeta));
    }
  }
}

// 负责整次快速批读的校验、按项回退和最终失败汇总。
CoTryTask<void> StorageClientBlobImpl::batchReadFastPath(std::span<ReadIO> readIOs,
                                                         const flat::UserInfo &userInfo,
                                                         const ReadOptions &options,
                                                         std::vector<ReadIO *> *failedIOs) {
  // 沿用普通批量读的方法标识，便于两种执行路径合并统计。
  constexpr auto methodType = MethodType::batchRead;
  // 从参数检查前开始计时，覆盖可能发生的事务重试。
  auto startTime = hf3fs::SteadyClock::now();
  // 方法级标签不含用户维度，可供按原因缓存的标签集合复用。
  auto requestTagSet = monitor::instanceTagSet(std::string{magic_enum::enum_name(methodType)});
  // 单独派生用户维度，回退事务和最终统计沿用本次调用身份。
  auto userTagSet = requestTagSet.newTagSet(monitor::TagKey::kUid, fmt::to_string(userInfo.uid));
  // 作用域结束时记录含回退在内的总耗时。
  monitor::ScopedLatencyWriter overallLatency(overall_latency, requestTagSet);
  // 按用户调用计并发，内部两轮读和重试不重复增加调用数。
  monitor::ScopedCounterWriter userCalls(concurrent_user_calls,
                                         atomic_concurrent_user_calls[static_cast<size_t>(methodType)].value,
                                         1,
                                         requestTagSet);
  // 进入批次时增加在途计数。
  num_running_ops.addSample(1, requestTagSet);
  // 作用域退出时对称扣减，跨协程等待期间仍视为在途。
  SCOPE_EXIT { num_running_ops.addSample(-1, requestTagSet); };

  // 保留原数组顺序的指针列表，最后也要汇总未通过校验的项。
  std::vector<ReadIO *> ioPtrs = createVectorOfPtrsFromOps<ReadIO>(readIOs);
  // 调用者未要求导出失败列表时由本协程暂存。
  std::vector<ReadIO *> failedIOVec;
  // 保证统一收尾逻辑始终有可写的失败集合。
  if (failedIOs == nullptr) failedIOs = &failedIOVec;

  // 按地址排序检查非空目标区，任一区间非法会拒绝整批，零长度探测不参与重叠判断。
  auto validOps = validateDataRange<ReadIO>(ioPtrs);
  // 没有有效项时记录诊断，仍继续走统一的失败收集。
  XLOGF_IF(ERR,
           validOps.empty(),
           "Empty list of IOs: all the {} {} IOs are invalid",
           readIOs.size(),
           magic_enum::enum_name(methodType));

  // 从范围有效的请求中再筛选可派生内部块号的对象。
  std::vector<ReadIO *> fastOps;
  // 最多所有通过范围校验的请求都能进入快速读。
  fastOps.reserve(validOps.size());
  // 逐项检查编号，此处单项非法不影响其他有效项。
  for (auto op : validOps) {
    // 非逻辑对象编号不能直接作为副本数据块使用。
    if (!isBlobId(op->chunkId)) {
      // 将参数错误写回原项，末尾统一收集。
      setErrorCodeOfOp(op, Status(StorageClientCode::kInvalidArg, "chunkId is not blobId"));
      // 无效编号不应参与形态探测或事务回退。
      continue;
    }
    // 将合格请求的原地址交给两轮读取流程。
    fastOps.push_back(op);
  }

  // 仅保存快速读不能给出最终结果的请求。
  std::vector<ReadIO *> fallbackIOs;
  // 提示表由外层协程持有，键为原请求地址，值为移交的元数据。
  std::unordered_map<const ReadIO *, BlobMeta> metaHints;
  // 等待两轮尝试完成，此后提示表停止写入，可供多个事务并发只读。
  co_await fastReadAttempt(fastOps, userInfo, options, requestTagSet, fallbackIOs, metaHints);

  // 全部请求已有结果时无需创建事务及其上下文。
  if (!fallbackIOs.empty()) {
    // 用原始选项另起事务重试预算，快速读两轮的耗时不从该预算中扣除。
    auto txnOptions = createOptions(options);
    // metaHints is only read (never mutated) by the concurrently running transactions.
    // 每个回退项运行一笔事务，整批等待结束前提示表和请求均保持有效。
    co_await runTransactions(
        methodType,
        fallbackIOs,
        // 事务回调按引用借用只读提示表，每轮传入对应原请求。
        [this, &metaHints](ExecutionContextWrapper &context, const ReadIO &read) -> CoTask<IOResult> {
          // 缺省从副本链重新探测，只有满足首轮条件才借用提示。
          const BlobMeta *hint = nullptr;
          // iteration 按原请求独立递增，只有该项第零轮能跳过 readCR。
          if (context.iteration == 0) {
            // 按原请求地址查找，避免同一对象的不同读请求互相套用提示。
            if (auto it = metaHints.find(&read); it != metaHints.end()) hint = &it->second;
          }
          // 复用普通读实现，事务框架负责回填原项并根据错误决定是否重试。
          co_return co_await readImplInner(context, read, hint);
        },
        userInfo,
        txnOptions,
        requestTagSet,
        userTagSet);
  }

  // 对原始整批统计最终结果和耗时，包含参数错误与回退项。
  addMetrics(readIOs, requestTagSet, userTagSet, startTime);
  // 按原始顺序将所有非成功项的指针追加到失败列表。
  collectFailedOps(ioPtrs, *failedIOs, methodType, userInfo);
  // 用最终失败列表报告批量读失败数，回退成功的项不算失败。
  reportNumFailedOps(*failedIOs, methodType, userInfo);
  // 批次已处理完毕，调用者仍需检查单项状态或失败列表。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob
