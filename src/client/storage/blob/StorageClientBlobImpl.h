#pragma once

#include <array>
#include <atomic>
#include <boost/core/ignore_unused.hpp>
#include <boost/detail/bitmask.hpp>
#include <chrono>
#include <cstdint>
#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/Expected.h>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/container/Enumerate.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/functional/Partial.h>
#include <folly/hash/Hash.h>
#include <folly/lang/Assume.h>
#include <folly/logging/xlog.h>
#include <folly/small_vector.h>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/DmaPoolAllocator.h"
#include "client/storage/blob/ErasureCode.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/Metrics.h"
#include "common/monitor/Sample.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/RandomUtils.h"
#include "common/utils/Result.h"
#include "common/utils/Shards.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "erasure_coding/IErasureCode.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/ChainTable.h"
#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 编码策略需要查看完整请求，先声明请求类型以便定义回调签名。
class EncodeIO;

// 只有读回完整 CR 数据才调用策略，重试重读后可能再次调用，返回空值即跳过转换。
using GetEncodingArgs = std::function<std::optional<EncodingArgs>(const EncodeIO &encode, const IOResult &readData)>;

enum EncodeTest { NOOP = 0, TEST_INTERRUPT = 1, TEST_CONCURRENT_ENCODE = 2, TEST_CORRUPT_BUFFER = 3 };

// 描述一次从链式复制数据到纠删码分片的转换，结果写回继承的 IO 状态。
class EncodeIO : public IOBase {
 private:
  // 由客户端工厂绑定源对象、调用方缓冲区和目标链表位置。
  EncodeIO(RequestId requestId,
           ChainId chainId,
           ChunkId chunkId,
           uint8_t *data,
           uint32_t length,
           IOBuffer *buffer,
           GetEncodingArgs encoding,
           flat::ChainTableId ecTableId,
           flat::ChainTableVersion ecTableVersion,
           uint32_t ecChainStart,
           void *userCtx)
      // length 是从 data 起可用的字节数，编码取实际读回的块长，基类的 4 MiB 仅作占位。
      : IOBase(requestId, chainId, chunkId, 0, length, 4 << 20 /** not used chunkSize */, data, buffer, userCtx),
        // 请求持有策略对象，异步读完数据后才调用它。
        encoding(std::move(encoding)),
        ecTableId(ecTableId),
        ecTableVersion(ecTableVersion),
        ecChainStart(ecChainStart) {}

 public:
#ifndef NDEBUG
  EncodeTest testAction = EncodeTest::NOOP;
#endif

  // 固定参数和按读结果动态选择的策略共用这一入口。
  const GetEncodingArgs encoding;
  // 指定分片落在哪张 EC 链表上。
  const flat::ChainTableId ecTableId;
  // 固定链表版本，使同一位置能解析出编码时的链组。
  const flat::ChainTableVersion ecTableVersion;
  // 记录链组在表内从零开始的下标，区别于从一开始的链引用。
  const uint32_t ecChainStart;

  friend class StorageClientBlobImpl;
};

// 描述一次按原链位置恢复分片并写到临时目标链的操作。
class ReconstructIO : public IOBase {
 private:
  // 工厂把对象标识、恢复依据和工作缓冲区放入同一个请求。
  ReconstructIO(RequestId requestId,
                ChainId chainId,
                ChunkId chunkId,
                BlobMeta blobMeta,
                flat::ChainId originChainId,
                flat::ChainId targetChainId,
                uint8_t *data,
                uint32_t length,
                IOBuffer *buffer,
                void *userCtx)
      // 借用调用方提供的恢复空间，实现按数据和校验分片总数检查容量。
      : IOBase(requestId, chainId, chunkId, 0, length, 4 << 20 /** not used chunkSize */, data, buffer, userCtx),
        // 将元数据移入请求，异步重建期间可据此解析分片布局。
        blobMeta(std::move(blobMeta)),
        originChainId(originChainId),
        targetChainId(targetChainId) {}

 public:
  // 记录待恢复版本的分片参数和用于校验的对象标签。
  const BlobMeta blobMeta;
  // 在按元数据排好的链序列中查找这条链以确定缺失位置。
  const flat::ChainId originChainId;
  // 重建出的分片写入这条临时链，原链只用于定位。
  const flat::ChainId targetChainId;
  // 按元数据还原链序并找到原链后就填入零基片号，此时尚未检查工作区大小或写入目标链。
  mutable std::optional<uint32_t> fragmentIdx;

  friend class StorageClientBlobImpl;
};

// 把一条回收记录封装成点操作，最终只报告成功或错误。
class GCIO : public PointOpBase<Result<Void>> {
 private:
  // 将扫描得到的记录与所属 CR 链和对象绑定，供首轮直接使用。
  GCIO(RequestId requestId, ChainId chainId, ChunkId chunkId, GcInfo gcInfo, void *userCtx)
      : PointOpBase(requestId, chainId, chunkId, userCtx),
        gcInfo(gcInfo) {}

 public:
  // 保留最初的回收快照，执行时修改副本以跟踪新的条件写标签。
  const GcInfo gcInfo;
  // 首次可能改动存储前置位，重入时改读链上的最新记录，确认记录已消失便按成功结束。
  mutable bool retry = false;

  // 回收应答没有可计入带宽的结果字节。
  uint32_t resultLen() const override { return 0; }
  // 删除分片无需调用方提供数据载荷。
  size_t dataLen() const override { return 0; }
  // 没有用户缓冲区，因此也没有可供范围检查的末地址。
  uint8_t *dataEnd() const override { return nullptr; }
  // 成功按一个对象计数，失败不计入完成的对象量。
  uint32_t numProcessedChunks() const override { return bool(result); }

  friend class StorageClientBlobImpl;
};

// 同一分页结构承载 EC 枚举和核验，区分正常、损坏与证据不足的对象。
struct BlobList {
  // 把逻辑标识和解析出的 EC 布局一起交给后续扫描或恢复流程。
  struct BlobInfo {
    // 用数据块前缀表示逻辑对象，便于派生其他类型的块键。
    ChunkId blobId;
    // 保存分片位置、版本标签和对象校验信息。
    BlobMeta blobMeta;
  };

  // 单独保留已判定异常的对象及其核验依据。
  struct CorruptBlobInfo {
    // 标出发生异常的逻辑对象，便于回查所属块。
    ChunkId blobId;
    // 留下核验时使用的布局，便于比对分片与预期版本。
    BlobMeta blobMeta;
    // 记录缺片、标签或校验不符等具体原因。
    std::string message;
  };

  // 普通枚举返回解析出的对象，核验时收集通过检查的对象。
  std::vector<BlobInfo> blobs;
  // 复读元数据后标签仍与初查一致才报告损坏，已删除或换代的疑点从本页略去。
  std::vector<CorruptBlobInfo> corruptBlobs;
  // Blobs this round could not verify: the blob's EC chain set could not be resolved
  // from the routing info, or (group mode) an EC chain failed to list / the caller's
  // chain set doesn't cover all of the blob's chains. Not evidence of corruption; the
  // caller may rescan them later.
  // 路由无法解析或本轮链覆盖不全的对象留给以后重扫。
  std::vector<BlobInfo> unverifiedBlobs;
  // EC chains whose fragment listing failed this round (the usual reason blobs land in
  // `unverifiedBlobs`). Empty when every requested chain listed successfully.
  // 部分链列举失败时在此列出链号，所有请求链均失败则整项返回首个错误。
  std::vector<flat::ChainId> failedEcChains;
  // 按 CR 元数据页的最小对象键收紧下一页排他上界，核验结果为空也要检查此游标。
  std::optional<ChunkIdRange> nextRange;
};

// 在一条 CR 链上按对象范围枚举已编码对象，结果随操作返回。
class ListECBlobs : public RangeOpBase<Result<BlobList>>, folly::MoveOnly {
 private:
  // 保存逻辑范围和调用方上下文，实际列举时再转换成元数据块范围。
  ListECBlobs(flat::ChainId chainId, ChunkIdRange range, void *userCtx)
      : RangeOpBase(RequestId{}, chainId, range, userCtx) {}

 public:
  // 枚举成功按本页对象数统计，失败时不访问结果容器。
  uint32_t numProcessedChunks() const override { return result ? result->blobs.size() : 0; }

  friend class StorageClientBlobImpl;
};

// 保存一页可交给回收任务的记录和继续扫描的位置。
struct GcInfoList {
  // 记录回收所需的对象键与分片清理信息之间的对应关系。
  struct GcInfoWithChunkId {
    // 从回收块键还原对象标识，供创建点回收请求使用。
    ChunkId blobId;
    // 保存回收进度和标签，避免误删其他编码版本的分片。
    GcInfo gcInfo;
  };

  // 每项都可连同所在链构造一个独立的 GCIO。
  std::vector<GcInfoWithChunkId> gcInfos;
  // 尚有记录时缩小下一页的上界，避免倒序扫描重复处理边界项。
  std::optional<ChunkIdRange> nextRange;
};

// 按逻辑对象范围查找 CR 链上遗留的回收任务。
class ListGCInfos : public RangeOpBase<Result<GcInfoList>>, folly::MoveOnly {
 private:
  // 保留原始范围供结果续页使用，底层扫描另换回收块前缀。
  ListGCInfos(flat::ChainId chainId, ChunkIdRange range, void *userCtx)
      : RangeOpBase(RequestId{}, chainId, range, userCtx) {}

 public:
  // 仅将成功解析并返回的回收记录计入处理量。
  uint32_t numProcessedChunks() const override { return result ? result->gcInfos.size() : 0; }

  friend class StorageClientBlobImpl;
};

// 汇集一次按掩码读取的 CR 状态，未请求或未找到的块对应空项。
struct CRReadResult {
  // 命中时保存实际长度和校验信息，内联读的载荷也随此结果返回。
  std::optional<IOResult> dataResult;
  // 命中元数据块时用其定位 EC 分片，同时读到数据块会被判为状态异常。
  std::optional<BlobMeta> blobMeta;
  // 回收记录可与数据块共存，同时读到元数据块和回收记录则触发致命检查。
  std::optional<GcInfo> gcInfo;
};

// 返回 EC 读出的区间校验信息以及可能需要继续持有的池内存。
struct ECReadResult {
  // 普通读累计所读数据的校验值，覆盖写时对应写入区之前的保留段。
  ChecksumInfo checksum1;
  // 覆盖写时保存写入区之后的校验值，供拼接新数据后计算整块校验。
  ChecksumInfo checksum2;
  // RAII handle for DMA-pool buffers allocated during readEC.
  // Non-null only when the caller did NOT provide rdmabuf (writeEC / truncate paths).
  // The caller must keep this alive while using the `rdmabuf` reference returned
  // by readEC, since rdmabuf aliases into the first block of this allocation.
  // When the caller provided rdmabuf (batchRead / reconstruct), this is always null.
  // 若输出缓冲区借用了池块，必须让该所有者活到最后一次访问结束。
  std::unique_ptr<Allocation> alloc;
};

// 汇报本页成功转入回收状态的记录及后续待扫描范围。
struct InterruptEncodeResult {
  // 仅返回成功轮次改写的回收块物理键，重扫会跳过先前已标为开始回收的记录。
  std::vector<ChunkId> interrupted;
  // 有下一页时用末项对应的逻辑对象标识作为排他上界。
  std::optional<ChunkIdRange> nextRange;
};

// 按范围将尚未进入回收的编码记录改为已启动回收，使旧标签无法提交编码。
class InterruptEncodeOp : public RangeOpBase<Result<InterruptEncodeResult>>, folly::MoveOnly {
 private:
  // 将请求号与扫描范围绑定，便于按操作跟踪中断结果。
  InterruptEncodeOp(RequestId requestId, ChainId chainId, ChunkIdRange chunkRange, void *userCtx)
      : RangeOpBase(requestId, chainId, chunkRange, userCtx) {}

 public:
  // 已经启动回收而跳过的记录不计入本次中断数。
  uint32_t numProcessedChunks() const override { return result ? result->interrupted.size() : 0; }
  friend class StorageClientBlobImpl;
};

// 将逻辑对象的左闭右开区间映射到一种物理块前缀下，保留扫描数量限制。
inline ChunkIdRange getChunkIdRange(ChunkIdRange range, ChunkType prefix) {
  // 起点必须是对象键，终点至多为数据前缀的下一界，倒置范围属于调用错误。
  XLOGF_IF(
      FATAL,
      range.begin > range.end || !isBlobId(range.begin) || range.end.data() > std::string(1, ChunkType::DataChunk + 1),
      "bug, invalid range {}",
      range);
  // 起点替换首字节，保留对象键其余部分的排序关系。
  range.begin = getChunkId(range.begin, prefix);
  // 普通对象终点与起点使用相同的前缀转换。
  if (isBlobId(range.end)) {
    // 仍将该对象排除在当前扫描范围之外。
    range.end = getChunkId(range.end, prefix);
  } else {
    // 全范围终点没有对象后缀，用目标类型的下一前缀截住整个区间。
    range.end = ChunkId(std::string(1, prefix + 1));
  }
  // 返回修改后的副本，调用方还可以用原范围扫描另一种块。
  return range;
}

// 按状态码细分请求或用户指标，使不同失败原因分别计数。
inline monitor::TagSet errorTagSet(const monitor::TagSet &tagset, status_code_t errorCode) {
  // 使用监控系统约定的状态码维度。
  constexpr auto kMetricStatusCodeTag = monitor::TagKey::kStatusCode;
  // 从原标签派生新集合，避免污染同批后续成功项的标签。
  return tagset.newTagSet(kMetricStatusCodeTag, std::string(StatusCode::toString(errorCode)));
}

// The per-chunk-type ("tag": data/meta/gc/ec/other) variants of one request tag set.
// TagSet::newTagSet deep-copies the whole tag map, so deriving the variant per sub-IO
// (checkReadResult / checkUpdateResult / checkAndRecordListResult) costs several small
// allocations per chunk; prebuild the five variants once per user call instead.
// 同一批事务共享一套块类型标签，快速读回退到事务时会另建一套。
struct ChunkTagSets {
  // 按块前缀数值排列四种已知类型，最后一项收容其他前缀。
  explicit ChunkTagSets(const monitor::TagSet &base)
      : sets{base.newTagSet(monitor::TagKey::kTag, "data"),
             base.newTagSet(monitor::TagKey::kTag, "meta"),
             base.newTagSet(monitor::TagKey::kTag, "gc"),
             base.newTagSet(monitor::TagKey::kTag, "ec"),
             base.newTagSet(monitor::TagKey::kTag, "other")} {}

  // 根据非空物理块键选择标签，返回值借用当前标签表。
  const monitor::TagSet &of(const ChunkId &chunkId) const {
    // 首字节按无符号数解释，避免高位为一的前缀产生负下标。
    auto tp = static_cast<size_t>((unsigned char)chunkId.data()[0]);
    // 超过已知类型范围的值统一落在最后一项。
    return sets[std::min(tp, sets.size() - 1)];
  }

  // 固定数组在整批事务完成前为各次采样提供稳定引用。
  std::array<monitor::TagSet, 5> sets;
};

// Validate a listChunks result and record the num_listed_chunks metric. Shared by every listing
// path so they enforce the same invariants: a non-empty result when moreChunksInRange is set, and
// strictly descending chunk ids (chunk-id-range listing only).
// 对成功的列举页检查续页与排序约束，再按物理块类型统计数量。
inline void checkAndRecordListResult(const ListChunksOp &op, const ChunkTagSets &chunkTags) {
  // 失败页没有可依赖的记录或游标，保留原错误交给调用方。
  if (!op.status()) return;
  // 声称仍有下一页却没有末项时无法推进游标，按内部错误处理。
  XLOGF_IF(FATAL,
           op.result.moreChunksInRange && op.result.chunkMetaVec.empty(),
           "BUG: moreChunksInRange set but chunkMetaVec empty");
  // 时间页只检查续页非空，跳过键序检查和按块类型的采样。
  if (op.timestampRange) return;
  // 从第二项起逐对比较相邻键，首项没有前驱。
  for (size_t idx = 1; idx < op.result.chunkMetaVec.size(); idx++) {
    auto &curr = op.result.chunkMetaVec[idx];
    auto &prev = op.result.chunkMetaVec[idx - 1];
    // 重复或逆序都会破坏按末项向更小键续扫的约定。
    XLOGF_IF(FATAL, curr.chunkId >= prev.chunkId, "{} >= {}", curr, prev);
  }
  // 遍历通过校验的整页，分别归到数据、元数据、回收或分片类别。
  for (auto &chunk : op.result.chunkMetaVec) {
    // 每条物理记录贡献一次计数，尚未按逻辑对象合并。
    num_listed_chunks.addSample(1, chunkTags.of(chunk.chunkId));
  }
}

// 复用分页结果，让核验额外返回异常分类及失败链。
using CheckBlobsResult = BlobList;

// 把待核验的 CR 范围和需要对照的 EC 链集合放在同一操作中。
class CheckBlobsOp : public RangeOpBase<Result<CheckBlobsResult>>, folly::MoveOnly {
 private:
  // 调用方给出逻辑范围，构造后请求独占传入的链列表副本。
  CheckBlobsOp(flat::ChainId chainId, std::vector<flat::ChainId> ecChains, ChunkIdRange range, void *const userCtx)
      : RangeOpBase(RequestId{}, chainId, range, userCtx),
        // 移入链列表，使异步扫描无需借用构造参数的容器。
        ecChains(std::move(ecChains)) {}

 public:
  // 只统计实际返回的三类对象，复查时已换代或消失的疑点不计入。
  uint32_t numProcessedChunks() const override {
    return result ? result->blobs.size() + result->corruptBlobs.size() + result->unverifiedBlobs.size() : 0;
  }

 public:
  // Single-chain mode (size == 1): per-fragment etag check against this EC chain only.
  // Group mode (size > 1): the caller passes the CR group's full EC chain set; every
  // fragment of a blob is checked (presence + etag) and the data-fragment CRCs are
  // combined and compared against BlobMeta::checksum.
  // 单链只核对此链分片，多链按完整链组核对分片并组合数据校验值。
  const std::vector<flat::ChainId> ecChains;

  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;
};

using EmptyResult = Result<Void>;

// 每个对象操作独享一份跨重试状态，每次执行再绑定本轮事务上下文。
struct ExecutionContextWrapper {
#ifndef NDEBUG
  static bool injectDelay;
#endif

  // 借用底层事务客户端创建物理请求，并直接派发范围查询。
  txn::StorageClientTxn &client;
  // 只在当前尝试中借用调度上下文，下一轮执行前必须重新绑定。
  txn::ExecutionContext *ctx;
  // 沿用发起这批操作的用户身份，直接列举时也要显式传入。
  const flat::UserInfo &userInfo;
  // 批次持有读写与重试选项，包装器只在批次存活期间引用它们。
  const txn::TransactionOptions &options;
  // 记录本次调用的方法维度，失败时再附加状态码。
  const monitor::TagSet &requestTagSet;
  // Prebuilt per-chunk-type variants of requestTagSet, shared by every context of one
  // user call; must outlive the transactions (see ChunkTagSets).
  // 各事务共用批次预建的类型标签，避免每个子请求复制标签表。
  const ChunkTagSets &chunkTags;

  // 仅供调试构建模拟不可用链，实际分片顺序由 BlobMeta 中的洗牌种子决定。
  uint64_t randomSeed = folly::Random::rand64();
  // 跨轮累计整窗删除成功的对象数，后续窗口出错时可据此判断能否先返回已完成的进度。
  size_t removedBlobs = 0;
  // Transaction retry round, starting at 0; set by runTransactions before each attempt.
  // Lets per-call hints (e.g. a cached BlobMeta from the read fast path) apply to the
  // first attempt only, so retries always re-read fresh state.
  // 首轮编号为零，重试时不再复用快速读留下的元数据提示。
  size_t iteration = 0;
  // encode etags start by this client
  // 直写重试用这些标签比对 MetaChunk 的 etag 和 GcInfo 的 ecEtag，区分已提交与待清理的编码。
  std::set<ETag> encodeEtags;
  // unexpected blob meta etags
  // 普通读遇到缺片或标签冲突后记下布局标签，重读仍是同一版时按 kFoundBug 处理。
  std::set<ETag> unexpectedEtags;
  // Stable etag for FailIfExists creates, generated lazily and kept across transaction
  // retries: a retry that hits kChunkAlreadyExists can recognize the DataChunk written
  // by an earlier attempt whose response was lost.
  // 仅在条件创建时生成一次，重试命中已有块可据此识别先前应答丢失的成功写。
  ETag createEtag;

  // 先绑定整批共享的依赖，执行尝试所需的上下文由事务回调提供。
  ExecutionContextWrapper(txn::StorageClientTxn &client,
                          const flat::UserInfo &userInfo,
                          const txn::TransactionOptions &options,
                          const monitor::TagSet &requestTagSet,
                          const ChunkTagSets &chunkTags)
      : client(client),
        // 构造时尚未进入调度器，不能通过此指针提交子请求。
        ctx(nullptr),
        userInfo(userInfo),
        options(options),
        requestTagSet(requestTagSet),
        chunkTags(chunkTags) {}

  // offset 和 length 均以字节计，读分片时偏移从该片起点算起。
  ReadIO createReadIO(const ChainId &chainId,
                      const ChunkId &blobId,
                      ChunkType chunkType,
                      uint32_t offset,
                      uint32_t length,
                      uint8_t *data,
                      IOBuffer *buffer) {
    // 数据块与逻辑对象共用一个键，可以直接沿用原标识。
    if (chunkType == ChunkType::DataChunk) {
      // the blob id already is the DataChunk id; skip the getChunkId copy
      // 省略前缀转换时仍须检查起始字节确属数据块。
      XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
      // 此处只构造请求，调用方要等关联读或批读返回后才能消费缓冲区。
      return client.createReadIO(chainId, blobId, offset, length, data, buffer);
    }
    // 其他类型保留对象后缀并换用对应前缀，元数据和回收记录可通过内联数据返回。
    return client.createReadIO(chainId, getChunkId(blobId, chunkType), offset, length, data, buffer);
  }

  // 构造数据块或 EC 分片的条件写，携带版本标签、校验值和访问时间限制。
  UpdateOp createWriteUpdate(const ChainId &chainId,
                             const ChunkId &blobId,
                             const ChunkType chunkType,
                             uint32_t offset,
                             uint32_t length,
                             uint32_t chunkSize,
                             uint8_t *data,
                             IOBuffer *buffer,
                             UpdateFlags flags,
                             const ETag &expectedTag,
                             const ETag &desiredTag,
                             std::optional<ChecksumInfo> checksum,
                             uint64_t maxAccessTimestamp = 0) {
    // 只接受对象键和非空新标签，分片还必须无预期标签且禁止覆盖已有块。
    XLOGF_IF(FATAL,
             !isBlobId(blobId)                                                // must be blob
                 || (chunkType != DataChunk && chunkType != ECFragmentChunk)  // should be data or ec fragment
                 || desiredTag.empty()                                        // should set desired etag
                 || (chunkType == ECFragmentChunk && (!expectedTag.empty() || !(flags & UpdateFlags::FailIfExists))),
             "BUG, {} {} {} {}",
             magic_enum::enum_name(chunkType),
             (int)flags,
             expectedTag,
             desiredTag);

    // 零字节写没有源地址时提供稳定的占位地址，不产生有效载荷。
    static uint8_t dummy = 0;
    // 用物理键创建更新操作，调用方仍须保持非空写入数据可用。
    return client.createWriteUpdate(chainId,
                                    getChunkId(blobId, chunkType),
                                    offset,
                                    length,
                                    chunkSize,
                                    // 仅在长度为零且地址为空时启用占位，其他请求保留原始地址。
                                    (length == 0 && !data) ? &dummy : data,
                                    // 占位地址没有对应的注册缓冲区，不能沿用外部缓冲区描述。
                                    (length == 0 && !data) ? nullptr : buffer,
                                    // 保留条件创建等原有标志，并标明更新来自对象客户端。
                                    flags | UpdateFlags::FromBlobClient,
                                    expectedTag,
                                    desiredTag,
                                    checksum,
                                    maxAccessTimestamp);
  }

  // 将小型元数据或回收记录序列化到请求自己持有的内联载荷。
  template <typename T>
  UpdateOp createInlineWrite(flat::ChainId chainId,
                             const ChunkId &blobId,
                             ChunkType chunkType,
                             const T &obj,
                             UpdateFlags flags,
                             ETag expectedTag,
                             ETag desiredTag) {
    // 禁止内联写数据块，必须带旧标签或限定仅创建，且新标签非空并区别于旧值。
    XLOGF_IF(FATAL,
             chunkType == ChunkType::DataChunk || (expectedTag.empty() && !(flags & UpdateFlags::FailIfExists)) ||
                 expectedTag == desiredTag || desiredTag.empty(),
             "BUG, {} {} {} {}",
             magic_enum::enum_name(chunkType),
             (int)flags,
             expectedTag,
             desiredTag);

    // serialize straight into the vector (exact-size pattern, see serializeToUserBuffer)
    // instead of serializeBytes + copy
    // 按序列化长度一次分配载荷，避免中间字节串的二次复制。
    auto bytes = std::vector<uint8_t>(serde::serializeLength(obj));
    // 直接写入最终发送的内存，后续校验与提交使用同一份字节。
    serde::serializeToUserBuffer(obj, bytes.data(), bytes.size());
    // 对实际编码后的字节计算 CRC32C，供存储端核对内联内容。
    auto checksum = ChecksumInfo::create(ChecksumType::CRC32C, bytes.data(), bytes.size());
    // 从偏移零写入容量为 4096 字节的块，长度取实际序列化大小。
    auto update = client.createWriteUpdate(chainId,
                                           getChunkId(blobId, chunkType),
                                           0,
                                           bytes.size(),
                                           4096,
                                           bytes.data(),
                                           nullptr,
                                           // 内联标志让底层随请求携带内容，无需额外的 RDMA 缓冲区。
                                           flags | UpdateFlags::FromBlobClient | UpdateFlags::InlineChunk,
                                           expectedTag,
                                           desiredTag,
                                           checksum);
    // 将底层数据指针所引用的存储移入操作，防止函数返回后指针悬空。
    update.tempbuf = std::move(bytes);
    // 返回带载荷所有权的操作，稍后可与同链条件更新一起提交。
    return update;
  }

  // 构造 CR 数据块的长度变更，保留只扩展限制与版本条件。
  UpdateOp createTruncateUpdate(const ChainId &chainId,
                                const ChunkId &blobId,
                                uint32_t chunkLen,
                                uint32_t chunkSize,
                                bool onlyExtendChunk,
                                UpdateFlags flags,
                                const ETag &expectedTag,
                                const ETag &desiredTag,
                                uint64_t maxAccessTimestamp = 0) {
    // 截断只针对对象数据键，成功变更需要可供后续比对的新标签。
    XLOGF_IF(FATAL, !isBlobId(blobId) || desiredTag.empty(), "bug {} {}", blobId, desiredTag);
    // 同时传递目标字节数和块容量，只扩展模式下不允许缩短已有数据。
    return client.createTruncateUpdate(chainId,
                                       blobId,
                                       chunkLen,
                                       chunkSize,
                                       onlyExtendChunk,
                                       flags | UpdateFlags::FromBlobClient,
                                       expectedTag,
                                       desiredTag,
                                       maxAccessTimestamp);
  }

  // 通过带存在性限制的删除操作，把辅助块必须不存在的条件并入同链更新。
  UpdateOp createCheckNotExists(const ChainId &chainId, const ChunkId &blobId, ChunkType chunkType) {
    // 数据块的创建冲突由数据写自身判断，此探测只用于辅助块。
    XLOGF_IF(FATAL, chunkType == ChunkType::DataChunk, "BUG");
    // 块不存在时无需删除，已存在时令整组条件更新失败以阻止覆盖。
    return client.createRemoveUpdate(chainId,
                                     getChunkId(blobId, chunkType),
                                     UpdateFlags::FromBlobClient | UpdateFlags::FailIfExists,
                                     "");
  }

  // 删除时 maxAccessTimestamp 为零表示不限访问时间，非零时高低各 32 位分别限定主、次访问时间的纪元秒数。
  UpdateOp createRemoveUpdate(const ChainId &chainId,
                              const ChunkId &blobId,
                              ChunkType chunkType,
                              const ETag &expectedTag,
                              uint64_t maxAccessTimestamp = 0) {
    // 只有数据块允许省略预期标签，删除元数据、回收记录或分片必须锁定版本。
    XLOGF_IF(FATAL,
             !isBlobId(blobId) || (chunkType != DataChunk && expectedTag.empty()),
             "bug {} {} {}",
             blobId,
             magic_enum::enum_name(chunkType),
             expectedTag);
    // 把逻辑键改成实际待删块键，并将版本条件交给存储端执行。
    return client.createRemoveUpdate(chainId,
                                     getChunkId(blobId, chunkType),
                                     UpdateFlags::FromBlobClient,
                                     expectedTag,
                                     maxAccessTimestamp);
  }

  // Plain forwarding, not a coroutine: no extra frame per submission. The debug-only
  // delay injection needs a real coroutine, so it lives in delayedMultiRead.
  // 按一组关联读取提交，链不可用时是否快速失败由当前调用决定。
  CoTask<void> multiRead(std::span<ReadIO> readIOs, bool failFastIfChainUnavailable = false) {
#ifndef NDEBUG
    if (injectDelay) return delayedMultiRead(readIOs, failFastIfChainUnavailable);
#endif
    // 在调用点取得故障注入决定，直接返回实际读任务以省去一层协程。
    return multiReadWithInject(readIOs, failFastIfChainUnavailable, FAULT_INJECTION());
  }

#ifndef NDEBUG
  CoTask<void> delayedMultiRead(std::span<ReadIO> readIOs, bool failFastIfChainUnavailable) {
    co_await ctx->wait(folly::coro::sleep(std::chrono::milliseconds(folly::Random::rand32(100, 1000))));
    co_await multiReadWithInject(readIOs, failFastIfChainUnavailable, FAULT_INJECTION());
  }
#endif

  // 统一收集同组读取的逐项状态，供上层区分缺块与读失败。
  CoTask<void> multiReadWithInject(std::span<ReadIO> readIOs, bool failFastIfChainUnavailable, bool inject) {
    // 空组没有需要等待的物理读，也不产生块级指标。
    if (!readIOs.empty()) {
      // 命中注入时跳过真实读取，用逐项错误模拟失败。
      if (inject) {
        // 给组内每个请求独立选择超时或服务端错误。
        for (auto &read : readIOs) {
          // 将错误写入正常结果槽，使调用方沿用实际读失败的处理路径。
          read.result =
              makeError(hf3fs::RandomUtils::randomSelect(
                            std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kServerError}),
                        "fault injection");
        }
      } else {
        // 等待本轮事务完成关联读，返回后才能检查各项长度和标签。
        co_await ctx->multiRead(readIOs, failFastIfChainUnavailable);
      }
      // 模拟与真实结果共用相同的校验及缺块统计。
      checkReadResult(readIOs);
    }
  }

  // Plain forwarding, not a coroutine — see multiRead.
  // 将同链上相互依赖的条件更新作为一个整体提交。
  CoTask<void> multiUpdate(std::span<UpdateOp> updateOps, bool failFastIfChainUnavailable = false) {
#ifndef NDEBUG
    if (injectDelay) return delayedMultiUpdate(updateOps, failFastIfChainUnavailable);
#endif
    // 在转交任务前确定是否注入故障，正常提交无需额外协程帧。
    return multiUpdateWithInject(updateOps, failFastIfChainUnavailable, FAULT_INJECTION());
  }

#ifndef NDEBUG
  CoTask<void> delayedMultiUpdate(std::span<UpdateOp> updateOps, bool failFastIfChainUnavailable) {
    co_await ctx->wait(folly::coro::sleep(std::chrono::milliseconds(folly::Random::rand32(100, 1000))));
    co_await multiUpdateWithInject(updateOps, failFastIfChainUnavailable, FAULT_INJECTION());
  }
#endif

  // 分别模拟提交前失败和提交后丢失应答，后者可能已经改变存储状态。
  CoTask<void> multiUpdateWithInject(std::span<UpdateOp> updateOps, bool failFastIfChainUnavailable, bool inject) {
    // 只有非空更新组才需要派发或检查应答。
    if (!updateOps.empty()) {
      // 两个注入时点复用相同的结果覆盖逻辑。
      auto doInject = [&]() {
        // 整组都改写为错误，单项错误码可不同。
        for (auto &update : updateOps) {
          // 用超时或同批中止替代原结果，迫使上层考虑提交结果不确定的情形。
          update.result = makeError(
              hf3fs::RandomUtils::randomSelect(
                  std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kAbortedByBatch}),
              "fault injection");
        }
      };
      // 命中注入时约一半在派发前失败，整组不会到达存储端。
      if (inject && folly::Random::oneIn(2)) {
        // 仅填入失败结果，跳过真实更新。
        doInject();
      } else {
        // 等待整组条件更新完成，链不可用时沿用调用方的快速失败策略。
        co_await ctx->multiUpdate(updateOps, failFastIfChainUnavailable);
        // 其余注入发生在应答后，不能根据返回错误推断更新未执行。
        if (inject) {
          // 覆盖已返回的结果，保留存储端可能已经产生的副作用。
          doInject();
        }
      }
      // 在对象逻辑消费结果前统一规范化错误并检查版本标签。
      checkUpdateResult(updateOps);
    }
  }

  // 独立更新共用一次批量调度，每个操作保留自己的失败边界。
  CoTask<void> batchUpdate(std::span<UpdateOp> updateOps, bool failFastIfChainUnavailable) {
#ifndef NDEBUG
    if (injectDelay) {
      co_await ctx->wait(folly::coro::sleep(std::chrono::milliseconds(folly::Random::rand32(100, 1000))));
    }
#endif
    // 空批直接结束，避免创建无工作可派发的任务。
    if (updateOps.empty()) co_return;
    // 注入模式拆成单项任务，以便同一批中同时出现成功和失败。
    if (FAULT_INJECTION()) {
      // Per-op dispatch under fault injection: each op is injected with probability 2/n
      // (~2 ops per batch), so one injection hit doesn't fail every op in the batch.
      // 暂存各单项协程，底层操作仍在调用方传入的数组中。
      std::vector<CoTask<void>> tasks;
      // 逐个建立只覆盖当前更新的视图，避免一项注入波及相邻操作。
      for (auto &update : updateOps) {
        // 随机下标小于二时选中该项，批量不超过两项时必选。
        auto injectThis = folly::Random::rand32(static_cast<uint32_t>(updateOps.size())) < 2;
        // 单项沿用关联更新的提交前后注入和结果校验逻辑。
        tasks.push_back(multiUpdateWithInject({&update, 1}, failFastIfChainUnavailable, injectThis));
      }
      // 等全部任务结束后才允许调用方复用更新数组和载荷。
      co_await folly::coro::collectAllRange(std::move(tasks));
    } else {
      // One IOWork for the whole span: the txn client still wraps each op in its own
      // MultiUpdateIO (same per-op failure isolation), but the transaction coroutine
      // suspends/resumes once instead of once per op.
      // 正常路径只挂起一次，事务客户端为每项各建一个独立更新组。
      co_await ctx->batchUpdate(updateOps, failFastIfChainUnavailable);
      // 整批返回后逐项检查，部分失败不会抹掉其他项的结果。
      checkUpdateResult(updateOps);
    }
  }

  // 批量读取彼此独立的块，分片读可依据各自结果决定是否重建。
  CoTask<void> batchRead(std::span<ReadIO> readIOs, bool failFastIfChainUnavailable) {
#ifndef NDEBUG
    if (injectDelay) {
      co_await ctx->wait(folly::coro::sleep(std::chrono::milliseconds(folly::Random::rand32(100, 1000))));
    }
#endif
    // 无待读分片时直接返回，不占用调度队列。
    if (readIOs.empty()) co_return;
    // 采用单项注入以保留部分分片仍可读的情况。
    if (FAULT_INJECTION()) {
      // Per-op dispatch under fault injection: each op is injected with probability 2/n
      // (~2 ops per batch), so one injection hit doesn't fail every op in the batch.
      // 收集借用原读请求的任务，等待结束前不能释放目标缓冲区。
      std::vector<CoTask<void>> tasks;
      // 按读请求逐项决定是否模拟失败。
      for (auto &read : readIOs) {
        // 每项独立抽取批内下标，小批量只有一两项时全部命中。
        auto injectThis = folly::Random::rand32(static_cast<uint32_t>(readIOs.size())) < 2;
        // 仅把当前读交给注入逻辑，其他读仍有机会正常完成。
        tasks.push_back(multiReadWithInject({&read, 1}, failFastIfChainUnavailable, injectThis));
      }
      // 等所有分片结果写回后再交给上层判断可恢复性。
      co_await folly::coro::collectAllRange(std::move(tasks));
    } else {
      // One IOWork for the whole span, dispatched per-IO by the txn client, so the
      // transaction coroutine suspends/resumes once instead of once per op.
      // 正常路径合并调度开销，底层仍按单个读请求派发。
      co_await ctx->batchRead(readIOs, failFastIfChainUnavailable);
      // 这里只要求成功项带标签，分片是否属于预期版本由 readEC 等调用方判断。
      checkReadResult(readIOs);
    }
  }

  // 在上层解释更新结果前区分缺块、版本冲突与成功应答。
  void checkUpdateResult(std::span<UpdateOp> updateOps) {
    // 逐项处理，保留每个操作自己的长度或错误。
    for (auto &update : updateOps) {
      // 按实际物理块前缀选择成功计数和字节量的标签。
      const auto &tagset = chunkTags.of(update.chunkId);
      // 长度字段承载错误时，先校验协议约定再计入失败。
      if (!update.result.lengthInfo) {
        // 仅对对象层需要区分或校验的错误码做特殊处理。
        switch (update.result.lengthInfo.error().code()) {
          // 更新找不到目标块时需要区别于正常读取探测未命中。
          case StorageClientCode::kChunkNotFound:
            // 缺失的块不能同时报告一个现存版本。
            XLOGF_IF(FATAL, !update.result.etag.empty(), "kUpdateChunkNotFound but ETag is not empty");
            // 改为更新专用缺块码，分片清理可据此认定目标已经不存在。
            update.result.lengthInfo = makeError(StorageClientCode::kUpdateChunkNotFound);
            break;
          // 条件更新遇到不同版本时应返回当前块的标签供后续判断。
          case StorageClientCode::kChunkETagMismatch:
            // 仅创建写遇到已有块应报告已存在，不能混为旧标签不匹配。
            XLOGF_IF(FATAL,
                     update.flags & UpdateFlags::FailIfExists,
                     "FailIfExists but get ChunkETagMismatch instead of ChunkAlreadyExists");
            // 缺少实际标签将无法识别冲突版本，按协议错误处理。
            XLOGF_IF(FATAL, update.result.etag.empty(), "ChunkETagMismatch but ETag is empty");
            break;
        }
        // 使用转换后的状态码计数，让更新缺块与读缺块分开。
        num_update_chunk_failed.addSample(1, errorTagSet(requestTagSet, update.statusCode()));
      } else {
        // etag should set
        // 删除后无需保留标签，其他成功变更必须返回版本标识。
        XLOGF_IF(FATAL,
                 update.updateType != UpdateType::REMOVE && update.result.etag.empty(),
                 "ETag is empty, should update storage server, {} {}",
                 magic_enum::enum_name(update.updateType),
                 update.result);
        // 成功删除也算一次块更新。
        num_updated_chunks.addSample(1, tagset);
        // 删除不产生写入载荷，排除在更新字节统计之外。
        if (update.updateType != UpdateType::REMOVE) {
          // 用返回长度计量该类型实际报告的更新字节数。
          num_updated_chunk_bytes.addSample(*update.result.lengthInfo, tagset);
        }
      }
    }
  }

  // 将读取结果按命中、缺块和其他错误分别计量。
  void checkReadResult(std::span<ReadIO> readIOs) {
    // 同一对象的多个物理块可能有不同状态，必须逐项检查。
    for (auto &read : readIOs) {
      // 取物理键前缀对应的标签，区分数据读和元数据探测。
      const auto &tagset = chunkTags.of(read.chunkId);
      // 长度有值即为成功，返回零字节也能证明块存在。
      if (read.result.lengthInfo) {
        // 对象层依赖命中块的标签识别版本，空标签违反协议。
        XLOGF_IF(FATAL, read.result.etag.empty(), "ETag is empty, should update storage server, {}", read.result);
        // 计入成功读取的物理块数。
        num_readed_chunks.addSample(1, tagset);
        // 按应答中的实际长度统计，短读不会按请求长度多计。
        num_readed_chunk_bytes.addSample(*read.result.lengthInfo, tagset);
        // 将成功读取同时计作一次存在性命中。
        num_read_chunk_exists.addSample(1, tagset);
      // 除缺块外的错误按状态码计入读失败。
      } else if (read.statusCode() != StorageClientCode::kChunkNotFound) {
        // 失败标签沿用请求维度，附带底层返回的具体错误码。
        num_read_chunk_failed.addSample(1, errorTagSet(requestTagSet, read.statusCode()));
      } else {
        // 探测不存在的块是对象布局判断的一部分，单独统计未命中。
        num_read_chunk_not_found.addSample(1, tagset);
      }
    }
  }

  // 根据物理键边界创建单链列举请求，让调用方控制扫描数量上限。
  ListChunksOp createListChunksOp(ChainId chainId,
                                  ChunkId chunkIdBegin,
                                  ChunkId chunkIdEnd,
                                  uint32_t maxNumChunkIdsToProcess,
                                  void *userCtx = nullptr) {
    // 原样保留调用方上下文，完成时可由它关联原始范围。
    return client.createListChunksOp(chainId, chunkIdBegin, chunkIdEnd, maxNumChunkIdsToProcess, userCtx);
  }

  // 事务内直接调用底层列举接口，并在等待期间让收集器继续推进。
  CoTask<void> listChunks(std::span<ListChunksOp> ops) {
#ifndef NDEBUG
    if (injectDelay) {
      co_await ctx->wait(folly::coro::sleep(std::chrono::milliseconds(folly::Random::rand32(100, 1000))));
    }
#endif
    // 注入时跳过底层扫描，逐项设置列举错误。
    if (FAULT_INJECTION()) {
      // 遍历所有范围，保证没有遗留未设置结果的操作。
      for (auto &op : ops) {
        // 每项分别模拟超时或服务端失败，后续检查会跳过失败页。
        op.result =
            makeError(hf3fs::RandomUtils::randomSelect(
                          std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kServerError}),
                      "fault injection");
      }
    } else {
      // 沿用当前用户和读选项等待外部列举，避免收集器一直等本事务提交块请求。
      auto result = co_await ctx->wait(client.listChunks(ops, userInfo, options.read()));
      // 常规失败应落在各操作中，批次入口本身失败被视为内部错误。
      XLOGF_IF(FATAL, !result, "BUG");
    }
    // 逐个检查各范围的结果，单项失败不影响其他页的核对。
    for (auto &op : ops) {
      // 对成功页验证游标与倒序约束并记录物理块数。
      checkAndRecordListResult(op, chunkTags);
    }
  }

  // Lists the chunk-id ranges of each MultiListChunksOp atomically: all ranges of one op are served
  // by a single batchQueryChunks snapshot (and re-listed together on retry). Used by removeChunks
  // so the data-chunk and meta-chunk ranges of a blob listing come from the same snapshot.
  // 按操作分组列举，同组数据和元数据范围在同一快照中读取并一起重试。
  CoTask<void> batchMultiListChunks(std::span<MultiListChunksOp> ops) {
#ifndef NDEBUG
    if (injectDelay) {
      co_await ctx->wait(folly::coro::sleep(std::chrono::milliseconds(folly::Random::rand32(100, 1000))));
    }
#endif
    // 注入失败时不访问存储端，保持整组失败的返回形式。
    if (FAULT_INJECTION()) {
      // 每个多范围操作独立得到一次模拟失败。
      for (auto &op : ops) {
        // 在组级设置错误，避免把未执行的子范围解释为空页。
        op.setResult(
            makeError(hf3fs::RandomUtils::randomSelect(
                          std::vector<status_code_t>{StorageClientCode::kTimeout, StorageClientCode::kServerError}),
                      "fault injection"));
      }
    } else {
      // 等底层按组执行多范围查询，等待期间由事务上下文通知收集器。
      auto result = co_await ctx->wait(client.batchMultiListChunks(ops, userInfo, options.read()));
      // 批次返回值只反映调用本身，各组状态还需逐一检查。
      XLOGF_IF(FATAL, !result, "BUG");
    }
    // 各组独立完成，按组决定是否有可校验的子页。
    for (auto &op : ops) {
      // 整组失败时跳过其中的全部子结果。
      if (!op.status()) continue;
      // 成功组内每种物理前缀都有自己的记录和续页标志。
      for (auto &sub : op.ops) {
        // 分别检查每页顺序，不能把不同前缀拼接后再比较。
        checkAndRecordListResult(sub, chunkTags);
      }
    }
  }

  // 转交外部任务的等待权，由本轮执行上下文协调挂起和恢复。
  template <typename T>
  CoTask<T> wait(CoTask<T> task) {
    // plain forwarding, not a coroutine: no extra frame per wait
    // 队列模式在等待前后发出阻塞和恢复事件，单事务直调模式无需发事件。
    return ctx->wait(std::move(task));
  }
};

// A hint about the blob's meta state that a caller already learned, letting
// writeCRImpl skip redundant probes:
//  - metaExists: caller knows a MetaChunk exists -> skip the speculative CR-write
//    batch, whose CheckNotExists(Meta) would abort it anyway (saves one RPC).
//  - blobMeta: caller already holds the meta content -> additionally skip the
//    readCR(META) reload in the restore path (saves another RPC). Implies metaExists.
// Both are pure optimizations: the hint may be stale (concurrent change after the
// caller's read), but every commit re-validates via etag / FailIfExists, so a stale
// hint at worst costs a transaction retry, never correctness.
// 传递前序探测所得的元数据线索，最终提交仍由条件更新防止覆盖并发变更。
struct WriteCRHint {
  // 先前看到元数据时跳过 CR 试写，若重读时元数据已消失则请求事务重试。
  bool metaExists = false;
  // 非空时借用已读内容以省去重读，调用方须保证引用有效。
  const BlobMeta *blobMeta = nullptr;
};

// How the caller of encodeWrite should proceed when the encode did not succeed.
// Reported through encodeWrite's out-param and set only for failures *before* any EC
// fragment is written, i.e. while nothing durable is left on disk. Once fragments are
// in flight the value stays kRetry so the failure follows the interrupt/retry protocol.
// 标明直写编码失败后能否安全切换到 CR 写入。
enum class EncodeFallback {
  // Return the error result to the transaction-level retry; do NOT demote the blob to a
  // CR write. Covers ambiguous/transient encode-start failures (the batch may have
  // landed), data-integrity errors that must surface, and any post-fragment failure.
  // 结果不明、校验失败或已开始写分片时保留错误，由事务层判定是否重试。
  kRetry,
  // Switch to a plain CR write: the attempt conflicted or failed locally but left
  // nothing on disk and the blob has no meta.
  // 分片尚未发出且允许改走普通 CR 写，已建回收记录的回滚只作尽力尝试。
  kWriteCR,
  // Switch to a CR write; encodeStart saw an existing blob meta, so writeCRImpl can skip
  // its otherwise-doomed speculative write.
  // 将启动阶段的等待重试码当作元数据存在的提示，回到 CR 后跳过试写并重读元数据。
  kWriteCRMetaExists,
};

// 对外提供逻辑对象接口，在内部协调复制链上的状态与多条 EC 链上的分片。
class StorageClientBlobImpl final : public StorageClient {
 public:
  // 工厂选用对象实现时传入共享配置和管理客户端，两者需覆盖本实例的使用期。
  StorageClientBlobImpl(const ClientId &clientId, const Config &config, hf3fs::client::ICommonMgmtdClient &mgmtdClient);

  // 工厂启动失败释放实例或正常析构时，统一走停止流程。
  ~StorageClientBlobImpl() { stop(); }

  // 返回基类借用的配置，调用方可据此查看对象读写策略。
  const Config &getConfig() const { return config_; }

  // 借出底层客户端供物理块操作使用，停止后该引用失效。
  StorageClient &getRawClient() { return *txnClient_; }

  // 与事务层共用管理客户端，保证订阅和查询使用同一路由来源。
  hf3fs::client::ICommonMgmtdClient &getMgmtdClient() override { return txnClient_->getMgmtdClient(); }

  // 借用底层后台执行器，返回的裸指针不延长其生命周期。
  folly::Executor *getBgExecutor() override { return txnClient_->getBgExecutor(); }

  // 启动请求通道并订阅链映射变化，路由监听注册失败会返回错误。
  Result<Void> start(folly::Executor::KeepAlive<>) override;
  // 停止前须收回在途操作及其缓冲区，停止后事务客户端会被释放。
  void stop() override;

  // 按配置选择快速读或逐项事务读，失败项可通过原请求指针返回。
  CoTryTask<void> batchRead(std::span<ReadIO> readIOs,
                            const flat::UserInfo &userInfo,
                            const ReadOptions &options = ReadOptions(),
                            std::vector<ReadIO *> *failedIOs = nullptr) override;

  // 批量写入借用调用方数据到协程结束，各项成败以各自的结果为准。
  CoTryTask<void> batchWrite(std::span<WriteIO> writeIOs,
                             const flat::UserInfo &userInfo,
                             const WriteOptions &options = WriteOptions(),
                             std::vector<WriteIO *> *failedIOs = nullptr) override;

  // 单读复用单元素批次，实际长度或错误从传入的读操作取得。
  CoTryTask<void> read(ReadIO &readIO,
                       const flat::UserInfo &userInfo,
                       const ReadOptions &options = ReadOptions()) override;

  // 单写复用批写流程，等待返回后仍需检查写操作本身的状态。
  CoTryTask<void> write(WriteIO &writeIO,
                        const flat::UserInfo &userInfo,
                        const WriteOptions &options = WriteOptions()) override;

  // 取倒序首项的对象键和长度，数量与总字节数只累计本页，有续页时不能当作全范围总量。
  CoTryTask<void> queryLastChunk(std::span<QueryLastChunkOp> ops,
                                 const flat::UserInfo &userInfo,
                                 const ReadOptions &options = ReadOptions(),
                                 std::vector<QueryLastChunkOp *> *failedOps = nullptr) override;

  // 按范围删除对象并报告处理数与剩余标志，旧分片可能留待后台回收。
  CoTryTask<void> removeChunks(std::span<RemoveChunksOp> ops,
                               const flat::UserInfo &userInfo,
                               const WriteOptions &options = WriteOptions(),
                               std::vector<RemoveChunksOp *> *failedOps = nullptr) override;

  // 按操作调整对象长度，已编码对象需先恢复仍要保留的数据。
  CoTryTask<void> truncateChunks(std::span<TruncateChunkOp> ops,
                                 const flat::UserInfo &userInfo,
                                 const WriteOptions &options = WriteOptions(),
                                 std::vector<TruncateChunkOp *> *failedOps = nullptr) override;

  // Logical blob view: lists the data-chunk and meta-chunk ranges and merges CR DataChunks with
  // EC MetaChunks into blob ids, so every blob is returned exactly once regardless of whether it
  // is currently stored as CR or EC. Use this to enumerate blobs.
  // 按键列举合并数据和元数据，按时间只保留数据块，混批时每项都报参数错误而批调用仍返回成功。
  CoTryTask<void> listChunks(std::span<ListChunksOp> ops,
                             const flat::UserInfo &userInfo,
                             const ReadOptions &options = ReadOptions(),
                             std::vector<ListChunksOp *> *failedOps = nullptr) override;

  // Physical chunk view: passes the range straight through with no blob-level merging, so the
  // caller sees individual chunks and must range over a single ChunkType prefix itself (data
  // [0x00, 0x01), meta [0x01, 0x02), gc [0x02, 0x03)). Use this to inspect physical layout, e.g.
  // counting chunks per type; listChunks() above cannot answer that.
  // 按调用方指定的物理前缀扫描，返回结果保留各块原始标识。
  CoTryTask<void> listRawChunks(std::span<ListChunksOp> ops,
                                const flat::UserInfo &userInfo,
                                const ReadOptions &options = ReadOptions(),
                                std::vector<ListChunksOp *> *failedOps = nullptr) {
    // 直接传给事务客户端的块接口，跳过对象范围转换和合并。
    co_return co_await txnClient_->listChunks(ops, userInfo, options, failedOps);
  }

  // 对象客户端尚未实现批量复制，调用方应检查批次级错误。
  CoTryTask<void> batchCopy(std::span<CopyIO> copyIOs,
                            const flat::UserInfo &userInfo,
                            const WriteOptions &options = WriteOptions(),
                            std::vector<CopyIO *> *failedIOs = nullptr) override {
    boost::ignore_unused(copyIOs, userInfo, options, failedIOs);
    // 整批直接返回未实现，不会派发复制或填充失败项列表。
    co_return makeError(StatusCode::kNotImplemented);
  }

  // NOTE: ecChainStart starts with 0, but ChainRef starts with 1 ...
  // 以固定编码参数创建请求，链组起点使用从零开始的表内位置。
  EncodeIO createEncodeIO(ChainId chainId,
                          ChunkId chunkId,
                          uint8_t *data,
                          uint32_t length,
                          IOBuffer *buffer,
                          EncodingArgs encoding,
                          flat::ChainTableId ecTableId,
                          flat::ChainTableVersion ecTableVersion,
                          uint32_t ecChainStart,
                          void *userCtx = nullptr) {
    // 转到回调重载，沿用相同的请求编号和缓冲区绑定流程。
    return createEncodeIO(
        chainId,
        chunkId,
        data,
        length,
        buffer,
        // 按值保存策略参数，读取完成时不依赖创建者的局部变量。
        [encoding](auto &, auto &) { return std::optional(encoding); },
        ecTableId,
        ecTableVersion,
        ecChainStart,
        userCtx);
  }

  // 延迟到读出 CR 数据后再由请求持有的策略决定是否编码。
  EncodeIO createEncodeIO(ChainId chainId,
                          ChunkId chunkId,
                          uint8_t *data,
                          uint32_t length,
                          IOBuffer *buffer,
                          GetEncodingArgs encoding,
                          flat::ChainTableId ecTableId,
                          flat::ChainTableVersion ecTableVersion,
                          uint32_t ecChainStart,
                          void *userCtx = nullptr);

  // 批调用结束后逐项检查 EncodeIO，源数据已不存在或策略跳过均返回零字节成功。
  CoTryTask<void> batchEncode(std::span<EncodeIO> encodeIOs,
                              const flat::UserInfo &userInfo,
                              const txn::TransactionOptions &options = txn::TransactionOptions(),
                              std::vector<EncodeIO *> *failedIOs = nullptr);

  /* Reconstruct EC data framgent of the chunk.
     The `originChainId` specifies the original EC chain that needs to be reconstructed,
     `targetChainId` is a temporary chain ID used to store the reconstructed data.
     Caller needs to provide sufficient memory space for recovery.
     The size of the buffer should be greater than or equal to `fragmentLength * dataFragments`.
  */
  // 工作区至少需要 fragmentLength × (数据片数 + 校验片数) 字节，目标片已存在时按片号偏移回读。
  ReconstructIO createReconstructIO(ChainId chainId,
                                    ChunkId chunkId,
                                    BlobMeta blobMeta,
                                    flat::ChainId originChainId,
                                    flat::ChainId targetChainId,
                                    uint8_t *data,
                                    uint32_t length,
                                    IOBuffer *buffer,
                                    void *userCtx = nullptr);

  // 临时链已有同标签、同校验和且等长的片也算成功，读片缺失且复查元数据已消失则返回零字节成功。
  CoTryTask<void> batchReconstruct(std::span<ReconstructIO> reconstructIOs,
                                   const flat::UserInfo &userInfo,
                                   const txn::TransactionOptions &options = txn::TransactionOptions(),
                                   std::vector<ReconstructIO *> *failedIOs = nullptr);

  // 用对象键边界和单页处理上限描述一段待枚举的 EC 对象。
  ListECBlobs createListECBlobs(ChainId chainId,
                                ChunkId chunkIdBegin,
                                ChunkId chunkIdEnd,
                                uint32_t maxNumChunkIdsToProcess,
                                void *userCtx = nullptr);

  // 逐范围返回从元数据块解析出的对象与续页范围。
  CoTryTask<void> listECBlobs(std::span<ListECBlobs> listOps,
                              const flat::UserInfo &userInfo,
                              const ReadOptions &options = ReadOptions(),
                              std::vector<ListECBlobs *> *failedOps = nullptr);

  // 以逻辑对象区间指定待查回收记录，调用方无需构造回收块键。
  ListGCInfos createListGCInfos(ChainId chainId,
                                ChunkId chunkIdBegin,
                                ChunkId chunkIdEnd,
                                uint32_t maxNumChunkIdsToProcess,
                                void *userCtx = nullptr);

  // 各页返回对象标识与回收信息的配对，供后续逐项回收。
  CoTryTask<void> listGCInfos(std::span<ListGCInfos> listOps,
                              const flat::UserInfo &userInfo,
                              const ReadOptions &options = ReadOptions(),
                              std::vector<ListGCInfos *> *failedOps = nullptr);

  // 用扫描得到的记录构造点回收操作，首次尝试可省去重读。
  GCIO createGCIO(ChainId chainId, ChunkId blobId, GcInfo gcInfo, void *userCtx = nullptr);

  // 分别推进回收状态、清理分片并删除记录，失败项可留待后续扫描。
  CoTryTask<void> batchGC(std::span<GCIO> gcIOs,
                          const flat::UserInfo &userInfo,
                          const txn::TransactionOptions &options = txn::TransactionOptions(),
                          std::vector<GCIO *> *failedIOs = nullptr);

  // 用对象范围限定要中断的编码，单页上限限制扫描的回收块数。
  InterruptEncodeOp createInterruptEncodeOp(ChainId chainId,
                                            ChunkId chunkIdBegin,
                                            ChunkId chunkIdEnd,
                                            uint32_t maxNumChunkIdsToProcess,
                                            void *userCtx = nullptr);

  // 批量改写尚未开始回收的记录，已启动回收的记录直接跳过。
  CoTryTask<void> batchInterruptEncode(std::span<InterruptEncodeOp> interruptOps,
                                       const flat::UserInfo &userInfo,
                                       const txn::TransactionOptions &options = txn::TransactionOptions(),
                                       std::vector<InterruptEncodeOp *> *failedIOs = nullptr);

  // 单链核验只对照该链负责的分片，不能据此判定整组数据校验一致。
  CheckBlobsOp createCheckBlobsOp(ChainId chainId,
                                  ChainId ecChainId,
                                  ChunkId chunkIdBegin,
                                  ChunkId chunkIdEnd,
                                  uint32_t maxNumChunkIdsToProcess,
                                  void *userCtx = nullptr);

  // Group mode: check every blob in range against the CR group's full EC chain set in
  // one scan — fragment presence + etag on each chain, plus a data-fragment CRC combine
  // compared against BlobMeta::checksum (no fragment data is read). ecChainIds must be
  // non-empty and duplicate-free.
  // 传入无重复的完整链组以检查各分片，并组合数据分片校验值。
  CheckBlobsOp createCheckBlobsOp(ChainId chainId,
                                  std::vector<ChainId> ecChainIds,
                                  ChunkId chunkIdBegin,
                                  ChunkId chunkIdEnd,
                                  uint32_t maxNumChunkIdsToProcess,
                                  void *userCtx = nullptr);

  // 逐范围返回核验结果，调用方还须区分损坏、未核实和整项失败。
  CoTryTask<void> batchCheckBlobs(std::span<CheckBlobsOp> checkOps,
                                  const flat::UserInfo &userInfo,
                                  const txn::TransactionOptions &options = txn::TransactionOptions(),
                                  std::vector<CheckBlobsOp *> *failedIOs = nullptr);

  // 按节点获取空间信息，保留存储服务的应答结构。
  CoTryTask<SpaceInfoRsp> querySpaceInfo(NodeId nodeId) override;

  // 指定节点和创建参数，由存储服务处理目标创建。
  CoTryTask<CreateTargetRsp> createTarget(NodeId nodeId, const CreateTargetReq &req) override;

  // 下线请求只针对指定节点上的目标，移除需另行发起。
  CoTryTask<OfflineTargetRsp> offlineTarget(NodeId nodeId, const OfflineTargetReq &req) override;

  // 将目标移除请求路由到所属节点并返回执行状态。
  CoTryTask<RemoveTargetRsp> removeTarget(NodeId nodeId, const RemoveTargetReq &req) override;

  // 在指定节点按请求条件查询存储目标。
  CoTryTask<QueryTargetsRsp> queryTargets(NodeId nodeId, const QueryTargetsReq &req) override;

  // 返回节点的启用应答，接口不等待管理端发布新路由。
  CoTryTask<EnableTargetRsp> enableTarget(NodeId nodeId, const EnableTargetReq &req) override;

  // 链解析失败返回外层错误，各副本的查询错误保留在向量对应位置。
  CoTryTask<std::vector<Result<QueryChunkRsp>>> queryChunk(const QueryChunkReq &req) override;

  // 按链和目标定位副本，页大小为零请求全量，可选输出位置接收续页键。
  CoTryTask<ChunkMetaVector> getAllChunkMetadata(const ChainId &chainId,
                                                 const TargetId &targetId,
                                                 ChunkId begin = {},
                                                 uint32_t batchSize = 0,
                                                 std::optional<ChunkId> *nextBegin = nullptr) override;

  // for admin client
  CoTryTask<CRReadResult> readCR(flat::ChainId chainId,
                                 ChunkId blobId,
                                 uint32_t offset,
                                 uint32_t length,
                                 net::RDMABuf rdmabuf,
                                 const flat::UserInfo &userInfo = {},
                                 const txn::TransactionOptions &txnOptions = {});
  struct AllBlobsList {
    struct BlobInfo {
      SERDE_STRUCT_FIELD(blobId, ChunkId{});
      SERDE_STRUCT_FIELD(data, std::optional<ChunkMeta>{});
      SERDE_STRUCT_FIELD(blobMeta, std::optional<BlobMeta>{});
      SERDE_STRUCT_FIELD(metaChunk, std::optional<ChunkMeta>());
      SERDE_STRUCT_FIELD(gcInfo, std::optional<GcInfo>{});
      SERDE_STRUCT_FIELD(gcChunk, std::optional<ChunkMeta>());
    };

    std::vector<BlobInfo> blobs;
    std::optional<ChunkIdRange> nextRange;
  };
  CoTryTask<AllBlobsList> listBlobs(flat::ChainId chainId,
                                    ChunkId blobIdBegin,
                                    ChunkId blobIdEnd,
                                    uint32_t maxNumChunkIdsToProcess,
                                    const flat::UserInfo &userInfo = {},
                                    const txn::TransactionOptions &txnOptions = {});

  struct VerifyResult {
    SERDE_STRUCT_FIELD(chainId, flat::ChainId());
    SERDE_STRUCT_FIELD(blobId, ChunkId());
    SERDE_STRUCT_FIELD(error, std::vector<Status>());
    SERDE_STRUCT_FIELD(data, std::optional<IOResult>{});
    SERDE_STRUCT_FIELD(blobMeta, std::optional<BlobMeta>{});
    SERDE_STRUCT_FIELD(metaChunk, std::optional<IOResult>());
    SERDE_STRUCT_FIELD(gcInfo, std::optional<GcInfo>{});
    SERDE_STRUCT_FIELD(gcChunk, std::optional<IOResult>());
    SERDE_STRUCT_FIELD(fragments, std::vector<std::optional<IOResult>>());
    SERDE_STRUCT_FIELD(broken, std::vector<std::string>());
  };

  CoTryTask<std::vector<VerifyResult>> verifyBlobs(std::vector<std::pair<flat::ChainId, ChunkId>> blobs);

  // only for test
  bool checkECChainsBeforeEncode = true;
  const DmaPoolAllocator &dmaAllocator() const { return allocator_; }

 private:
  // DMA-pool allocation with collector-aware waiting: a warm-pool allocation
  // completes synchronously in startAlloc (no Blocked/Resumed queue events);
  // only a pending one suspends, under context.wait so the batch collector
  // stops waiting for this transaction's IO.
  // 按各段字节数申请池块，返回的所有者销毁时统一归还。
  CoTryTask<std::unique_ptr<Allocation>> allocateDma(ExecutionContextWrapper &context, std::span<const uint32_t> sizes);

  // 常规事务读从复制链探测开始，根据数据块或元数据块决定后续读取。
  CoTask<IOResult> readImpl(ExecutionContextWrapper &context, const ReadIO &read);

  // Body of readImpl. When metaHint is set the readCR probe is skipped and the hinted
  // BlobMeta is used directly (fast-path fallback with a cached meta). A stale hint is
  // caught by the fragment etag checks in readEC (-> kTxnWaitAndRetry), so callers must
  // pass it on the first transaction attempt only; retries re-read the meta.
  // 首轮可借用快速读的元数据，版本冲突后重试必须重新探测复制链。
  CoTask<IOResult> readImplInner(ExecutionContextWrapper &context, const ReadIO &read, const BlobMeta *metaHint);

  // Read fast path (config read_fast_path): serve a whole batchRead with two batched,
  // transaction-less rounds — batchMultiRead for CR data + blob meta, then batchRead for
  // the EC fragments — and fall back to the transaction path for whatever cannot be
  // completed (reconstruction needed, races, errors).
  // 先批读复制链再批读所需分片，仅未完成的操作转入事务流程。
  CoTryTask<void> batchReadFastPath(std::span<ReadIO> readIOs,
                                    const flat::UserInfo &userInfo,
                                    const ReadOptions &options,
                                    std::vector<ReadIO *> *failedIOs);

  // The two fast-path rounds. Completed IOs get their result set; the rest are appended
  // to fallbackIOs, with the step-1 BlobMeta stashed in metaHints when it is known not
  // to be stale (keys point at the caller's ReadIOs).
  // 就地填好可完成项，其余按原请求地址关联回退列表和可复用元数据。
  CoTask<void> fastReadAttempt(const std::vector<ReadIO *> &readIOs,
                               const flat::UserInfo &userInfo,
                               const ReadOptions &options,
                               const monitor::TagSet &requestTagSet,
                               std::vector<ReadIO *> &fallbackIOs,
                               std::unordered_map<const ReadIO *, BlobMeta> &metaHints);

  // 排他创建必须同时检查数据块和元数据块，只有非排他写从零写满块容量且满足配置门槛才尝试直写 EC。
  CoTask<IOResult> writeImpl(ExecutionContextWrapper &context, const WriteIO &write);

  // 依据链映射和分片条件尝试直接编码，无法直写时可退回复制链。
  CoTask<IOResult> directWriteECImpl(ExecutionContextWrapper &context, const WriteIO &write);

  // 无提示时先试写并检查元数据不存在，转回 CR 时整块替换或从零覆盖全部旧内容可省去读片。
  CoTask<IOResult> writeCRImpl(ExecutionContextWrapper &context, const WriteIO &write, WriteCRHint hint = {});

  // 复制态直接调整长度，编码态恢复保留区间并按需补零后写回复制链。
  CoTask<IOResult> truncateImpl(ExecutionContextWrapper &context, const TruncateChunkOp &truncate);

  // 精确删除用同组读探测两种块，范围删除用同一快照列举两种块，再分窗提交并跨轮累计进度。
  CoTask<RemoveChunksResult> removeChunksImpl(ExecutionContextWrapper &context, const RemoveChunksOp &remove);

  // 同组读取数据和回收记录，读回字节数与块总长不符就报参数错误，避免只编码前缀。
  CoTask<IOResult> encodeImpl(ExecutionContextWrapper &context, const EncodeIO &encode);

  // Orchestrates a full encode: local prepare -> encodeStart (GcChunk on disk) ->
  // prepareFragments (local; GcChunk rolled back on failure) -> EC fragment writes ->
  // commit. The expensive local work runs after encodeStart so a conflicting blob
  // fails on the cheap start RPC before any encoding effort.
  //
  // fallback (optional) reports, via a scope guard covering every failure exit before
  // the EC fragment writes begin, how the caller should recover — see EncodeFallback.
  // kWriteCR / kWriteCRMetaExists mean the attempt left nothing on disk (start
  // conflicts, local prepare failures, parity buffers unavailable with the GcChunk
  // rolled back) so a CR write is the right next step with no CR read and no retry
  // backoff; the MetaExists variant additionally tells writeCRImpl the blob meta is
  // present. The guard is dismissed (leaving kRetry) on transient encode-start failures
  // (the batch outcome is unknown, so the transaction-level retry must re-read and
  // resume instead of demoting the blob to CR) and on data-integrity failures (which
  // surface to the caller instead of being masked by a CR write).
  // 分片写完再同组删数据、建元数据和删回收记录，提交被抢占时后台转换报永久错误，直写请求等待重试。
  CoTask<IOResult> encodeWrite(ExecutionContextWrapper &context,
                               const flat::ChainId chainId,
                               const ChunkId &blobId,
                               CRReadResult &crReadResult,
                               const EncodingArgs &encodingArgs,
                               flat::ChainTableId ecTableId,
                               flat::ChainTableVersion ecTableVersion,
                               uint32_t ecChainStart,
                               net::RDMABuf buffer,
                               uint32_t dataLength,
                               bool retryOnInterrupt,
                               EncodeTest encodeTest,
                               EncodeFallback *fallback);

  // The encode-start step: finishes any leftover GC task (oldGcInfo), then atomically
  // {assert MetaChunk absent, insert GcChunk}. The batch is all-or-nothing, so on
  // failure nothing of the new encode is persisted.
  // 清理旧分片后与元数据缺失检查一起登记新记录，有旧记录时按回收标签替换，否则仅允许新建。
  CoTryTask<void> encodeStart(ExecutionContextWrapper &context,
                              flat::ChainId chainId,
                              const ChunkId &blobId,
                              std::optional<GcInfo> &oldGcInfo,
                              const GcInfo &gcInfo);

  // The local encode phase: acquire parity buffers (slice from `buffer`, or allocate
  // from the DMA pool into `parityAlloc` — the caller must keep it alive while the
  // fragments are in use), EC-encode and verify the fragment checksums. Writes nothing
  // to storage.
  // 本地生成分片及校验值，额外申请的校验缓冲区须保留到分片发送结束。
  CoTryTask<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> prepareFragments(
      ExecutionContextWrapper &context,
      const BlobMeta &blobMeta,
      const ChecksumInfo &checksum,
      net::RDMABuf buffer,
      uint32_t dataLength,
      std::unique_ptr<Allocation> &parityAlloc);

  // 重试时重新读取回收记录，记录已消失即完成，否则清完分片再删记录。
  CoTryTask<void> gcImpl(ExecutionContextWrapper &context, const GCIO &gc);

  // 用旧标签条件改写回收状态，令在途编码无法再按原标签完成提交。
  CoTryTask<InterruptEncodeResult> interruptEncodeImpl(ExecutionContextWrapper &context,
                                                       const InterruptEncodeOp &interrupt);

  // 由原链定位分片序号，重建后写入临时链并检查已存在的目标版本。
  CoTask<IOResult> reconstructImpl(ExecutionContextWrapper &context, const ReconstructIO &reconstruct);

  // 将范围换成元数据前缀并解析内联内容，续页时再换回对象键。
  CoTryTask<BlobList> listECBlobsImpl(ExecutionContextWrapper &context, const ListECBlobs &listECBlobs);

  // 按回收块前缀列举并反序列化，遇到无效记录时返回错误。
  CoTryTask<GcInfoList> listGCInfosImpl(ExecutionContextWrapper &context, const ListGCInfos &listGCInfos);

  // Chunk-id-range listing: lists the data-chunk and meta-chunk ranges of every op via a single
  // atomic batchMultiListChunks RPC, bypassing the transaction framework.
  // 绕过事务调度，在每个操作的一致快照内合并两种物理块的倒序页。
  CoTryTask<void> listChunksBypassTxn(std::span<ListChunksOp> ops,
                                      const flat::UserInfo &userInfo,
                                      const ReadOptions &options,
                                      std::vector<ListChunksOp *> *failedOps);

  // Timestamp-range listing: forwards the ops to the storage client and keeps only DataChunk
  // entries. The two listing kinds must not be mixed in one listChunks call.
  // 时间查询沿用底层列举顺序，只筛出数据块，不能据此枚举全部 EC 对象。
  CoTryTask<void> listChunksByTimestamp(std::span<ListChunksOp> ops,
                                        const flat::UserInfo &userInfo,
                                        const ReadOptions &options,
                                        std::vector<ListChunksOp *> *failedOps);

  // 对照元数据与分片清单，复核可疑对象后再把确认异常的项归为损坏。
  CoTryTask<CheckBlobsResult> checkBlobsImpl(ExecutionContextWrapper &context, const CheckBlobsOp &checkBlobs);

 private:
  // 让事务客户端接收新的路由快照，对象链映射有独立的更新入口。
  void setCurrentRoutingInfo(std::shared_ptr<hf3fs::client::RoutingInfo const> latestRoutingInfo) {
    // 转交共享引用，底层请求可在该快照上解析链与目标。
    txnClient_->setCurrentRoutingInfo(latestRoutingInfo);
  }

  // 取得底层当前路由，供分片定位和链可用性检查使用。
  std::shared_ptr<hf3fs::client::RoutingInfo const> getCurrentRoutingInfo() {
    // 返回共享指针，使调用方在路由切换后仍可继续使用所取快照。
    return txnClient_->getCurrentRoutingInfo();
  }

  // 位掩码可组合选择数据、元数据和回收记录，默认读不探测回收状态。
  enum ReadCRMask { READ_DATA = 1, READ_META = 2, READ_GC = 4 };

  // 按掩码成组读取复制链上的块，缺块保留为空项，其他读错误向上传递。
  CoTryTask<CRReadResult> readCR(ExecutionContextWrapper &context,
                                 flat::ChainId chainId,
                                 const ChunkId &blobId,
                                 uint32_t offset,
                                 uint32_t length,
                                 net::RDMABuf rdmabuf,
                                 int mask = READ_DATA | READ_META);

  // Read EC blob data into rdmabuf. If rdmabuf is empty on entry, DMA-pool
  // buffers are allocated and rdmabuf is set to alias into them; the returned
  // ECReadResult::alloc keeps them alive — caller must hold ECReadResult while
  // using rdmabuf. If rdmabuf is non-empty on entry, data is copied into it and
  // ECReadResult::alloc is always null.
  // 按布局读取或恢复所需分片，覆盖写可跳过将被替换的字节并分别校验两侧。
  CoTryTask<ECReadResult> readEC(ExecutionContextWrapper &context,
                                 flat::ChainId chainId,
                                 const ChunkId &blobId,
                                 const BlobMeta &blobMeta,
                                 uint32_t offset,
                                 uint32_t length,
                                 uint32_t writeOffset,
                                 uint32_t writeLength,
                                 net::RDMABuf &rdmabuf,
                                 bool reconstruct = false);

  // 以旧标签条件写入已启动标志，成功才把新标签写回调用方的回收信息。
  CoTryTask<void> startGC(ExecutionContextWrapper &context, flat::ChainId chainId, ChunkId blobId, GcInfo &gcInfo);

  // 分片清理完成后按当前回收标签删除记录，防止删掉并发创建的新任务。
  CoTryTask<void> removeGC(ExecutionContextWrapper &context, flat::ChainId chainId, ChunkId blobId, GcInfo &gcInfo);

  // 将分片及各自校验值发往对应链，限定仅创建以免覆盖已有分片。
  CoTryTask<void> writeECFragments(ExecutionContextWrapper &context,
                                   flat::ChainId chainId,
                                   ChunkId blobId,
                                   const BlobMeta &blobMeta,
                                   std::vector<std::pair<net::RDMABuf, ChecksumInfo>> fragments);

  // 按回收记录的版本删除分片，已不存在可跳过，标签冲突需另行核实。
  CoTryTask<void> removeECFragments(ExecutionContextWrapper &context,
                                    flat::ChainId chainId,
                                    ChunkId blobId,
                                    const GcInfo &gcInfo);

  // 复查发现元数据就请求重试，冲突片若匹配尚未开始回收的编码标签也不能删除。
  CoTryTask<void> removeECFragmentsIfUnneed(ExecutionContextWrapper &context,
                                            flat::ChainId chainId,
                                            ChunkId blobId,
                                            std::map<uint32_t, std::pair<flat::ChainId, ETag>> fragments);

  // Best-effort, batched-by-chain cleanup of EC fragments + GcChunks for a window of
  // blobs being removed. Leftovers are reclaimed by the GC scanner, so failures are
  // swallowed (a blob whose fragments are not confirmed gone keeps its GcChunk).
  // 按链批量清理同一窗口的分片，未确认清净的对象保留回收记录供重扫。
  CoTask<void> removeECBlobsBatched(ExecutionContextWrapper &context,
                                    flat::ChainId chainId,
                                    std::span<const ChunkId> blobIds,
                                    std::span<GcInfo> gcInfos);

  // `offset'/`extraFlags' support put semantics: the new DataChunk is written at `offset'
  // (the server zero-fills [0, offset) for a fresh insert) with rdmabuf as the payload.
  // 写数据、删元数据和建回收记录同组提交，之后清理分片或删除回收记录失败都不改变写回结果。
  CoTask<IOResult> writeCRAndRemoveEC(ExecutionContextWrapper &context,
                                      flat::ChainId chainId,
                                      ChunkId blobId,
                                      size_t chunkSize,
                                      net::RDMABuf rdmabuf,
                                      ChecksumInfo checksum,
                                      const BlobMeta &blobMeta,
                                      uint32_t offset = 0,
                                      UpdateFlags extraFlags = UpdateFlags{});

  // 由读请求派生事务选项，保留原读配置并为内部写补齐必要设置。
  txn::TransactionOptions createOptions(ReadOptions readOptions) {
    // 从默认事务配置开始，只覆盖读请求能提供的字段。
    auto opts = txn::TransactionOptions{};
    // 整个对象操作重试时沿用调用方给出的读重试策略。
    opts.retry() = readOptions.retry();
    // 原样保留读侧配置，包括调用方选择的校验开关。
    opts.read() = readOptions;
    // 内部写复用读请求的调试设置，便于追踪同一操作。
    opts.write().debug() = readOptions.debug();
    // 内部写失败也按读请求给出的重试参数处理。
    opts.write().retry() = readOptions.retry();
    // 单独强制打开派生写请求的校验。
    opts.write().set_enableChecksum(true);
    // 返回完整选项供本批次各事务共同引用。
    return opts;
  }

  // 由写请求派生事务选项，恢复旧数据和写入新数据都要求校验。
  txn::TransactionOptions createOptions(WriteOptions writeOptions) {
    // 先取得默认值，避免把写选项误用为完整读配置。
    auto opts = txn::TransactionOptions{};
    // 写请求的重试策略同时约束整项事务的重试。
    opts.retry() = writeOptions.retry();
    // 读取旧布局时沿用写入方的调试设置。
    opts.read().debug() = writeOptions.debug();
    // 恢复数据所需的前置读继承本次写入的重试参数。
    opts.read().retry() = writeOptions.retry();
    // 在旧数据参与拼接前启用读校验。
    opts.read().set_enableChecksum(true);
    // 先复制用户写选项，保留其余写入策略。
    opts.write() = writeOptions;
    // 在复制之后强制启用写校验，避免被传入配置覆盖。
    opts.write().set_enableChecksum(true);
    // 将两侧配置交给后续事务创建流程。
    return opts;
  }

  // 已提供完整事务选项时只修改副本的校验开关。
  txn::TransactionOptions createOptions(txn::TransactionOptions opts) {
    // 编码、重建等事务读取分片时也要校验。
    opts.read().set_enableChecksum(true);
    // 写出的数据同样启用校验，其余策略保持原值。
    opts.write().set_enableChecksum(true);
    return opts;
  }

  // 统一单项实现的成员函数签名，由事务回调提供本轮上下文和原操作。
  template <typename Op, typename Result>
  using MemberFunc = CoTask<Result> (StorageClientBlobImpl::*)(ExecutionContextWrapper &, const Op &);

  // 校验器接收原操作指针并返回可执行的子集，便于保留无效项的错误。
  template <typename Op>
  using CheckFunc = std::vector<Op *>(const std::vector<Op *> &);

  // 按整次用户调用汇总输入量、最终处理量、失败分布和实际吞吐。
  template <typename Op>
  void addMetrics(std::span<Op> ops, monitor::TagSet &requestTagSet, monitor::TagSet &userTagSet, auto startTime) {
    // 记录原批次大小，校验未通过的操作也属于用户提交量。
    ops_per_user_call.addSample(ops.size(), requestTagSet);
    // 输入字节与应答字节分开累加，允许短读和部分失败。
    uint64_t bytes = 0;
    // 编码和重建的 dataLen 是工作区容量，可能大于实际编码或写出的字节数。
    for (auto &op : ops) {
      // 将当前操作的输入长度计入整批总量。
      bytes += op.dataLen();
      // 单独记录每项大小，以保留同一批内的请求大小分布。
      bytes_per_operation.addSample(op.dataLen());
    }
    // 按方法记录整批提交的载荷字节数。
    bytes_per_user_call.addSample(bytes, requestTagSet);

    // 累计各操作报告的结果字节，供有效带宽计算使用。
    uint64_t totalResultBytes = 0;
    // 对象数由操作类型决定，一次范围操作可处理多个对象。
    uint64_t totalBlobs = 0;
    // 按最终状态码聚合失败次数，避免同一错误反复构造标签。
    auto errorCodeCount = std::unordered_map<status_code_t, uint32_t>{};
    // 失败总量按操作计数，不随同一事务的尝试次数增加。
    uint32_t failed = 0;
    // 第二遍读取每项的最终结果，包括校验阶段即失败的请求。
    for (auto &op : ops) {
      // 累加结果长度而非请求长度，避免把未返回的字节计入吞吐。
      totalResultBytes += op.resultLen();
      // EncodeIO 按长度结果是否成功计数，零字节跳过也算一项，不能据此推算新编码对象数。
      totalBlobs += op.numProcessedChunks();
      // 只对最终失败的操作分解错误原因。
      if (!op.status()) {
        // 每个失败操作对本批失败量贡献一次。
        failed += 1;
        // 相同状态码的失败归并到同一个计数中。
        errorCodeCount[op.statusCode()]++;
      }
    }
    // 以单调时钟计算从入口校验到重试结束的总耗时。
    Duration elapsedTime(hf3fs::SteadyClock::now() - startTime);
    // 按微秒换算每秒结果字节数，至少取一微秒避免除零。
    double bytesPerSec = totalResultBytes * 1e6 / std::max(elapsedTime.asUs().count(), 1l);

    // 方法和用户两个维度分别报告相同的处理对象总数。
    num_processed_blobs.addSample(totalBlobs, requestTagSet);
    num_processed_blobs_per_user.addSample(totalBlobs, userTagSet);
    // 将整次调用的有效带宽作为一个样本。
    request_bw.addSample(bytesPerSec, requestTagSet);
    // 按请求和用户记录结果字节量，便于对照提交量。
    data_payload_bytes.addSample(totalResultBytes, requestTagSet);
    data_payload_bytes_per_user.addSample(totalResultBytes, userTagSet);
    // 每个出现过的失败码只生成一对汇总样本。
    for (const auto &[error, count] : errorCodeCount) {
      // 在方法标签上附加错误码，记录这类失败的操作数。
      num_error_codes.addSample(count, errorTagSet(requestTagSet, error));
      // 同样按用户细分，以便定位失败集中的调用方。
      num_error_codes_per_user.addSample(count, errorTagSet(userTagSet, error));
    }

    // 同步记录方法和用户维度的失败数，成功批次也会报告零。
    num_failed_ops.addSample(failed, requestTagSet);
    num_failed_ops_per_user.addSample(failed, userTagSet);
    // 完成量包含已返回错误的操作，可与失败量一起计算失败比例。
    num_completed_ops.addSample(ops.size(), requestTagSet);
    num_completed_ops_per_user.addSample(ops.size(), userTagSet);
  }

  // 将单项原始错误转换为事务调度器需要的重试信号，保留原操作结果。
  folly::Unexpected<Status> toTransactionError(const Status status, std::optional<MethodType> methodType) {
    auto msg = std::string();
    // 已知入口方法时给事务错误补上来源，便于定位冲突。
    if (methodType) {
      msg = fmt::format("method: {}, msg: {}", magic_enum::enum_name(*methodType), status.message());
    } else {
      // 未提供方法时只保留底层错误说明。
      msg = status.message();
    }
    // 按冲突类型和入口方法区分等待重试与永久失败。
    switch (status.code()) {
      // 旧标签不匹配说明条件更新所依据的版本可能已改变。
      case StorageClientCode::kChunkETagMismatch:
      // 仅创建操作碰到已有物理块也可能是并发状态转换。
      case StorageClientCode::kChunkAlreadyExists:
        // 物理块冲突交给事务层按预算重试，排他创建返回的 kBlobAlreadyExists 不走此分支。
        return makeError(StorageClientCode::kTxnWaitAndRetry, msg);
      // 链不可用时还要看是否属于可留待下轮扫描的后台任务。
      case StorageClientCode::kChainUnavailable:
        // 仅后台编码和回收把链不可用转成永久错误，直写 EC 的入口仍是 batchWrite。
        if (methodType && (*methodType == MethodType::batchEncode || *methodType == MethodType::batchGC)) {
          // 默认不再调度该事务，合并后的 retry_permanent_error 开启时仍可在预算内重试。
          return makeError(StorageClientCode::kTxnPermanentError, msg);
        }
      // 其他入口的链不可用错误也走默认分支。
      default:
        // 保持原错误码，让通用重试策略决定如何处理。
        return makeError(status.code(), msg);
    }
  }

  // Run one transaction per op and wait for the whole batch. `func` is either a
  // MemberFunc<Op, Result> or any callable (ExecutionContextWrapper &, const Op &)
  // -> CoTask<Result>; it may consult ExecutionContextWrapper::iteration.
  // 每个有效操作独立重试，整批事务结束前保留回调借用的选项和标签。
  template <typename Op, typename Func>
  CoTask<void> runTransactions(StorageClient::MethodType methodType,
                               const std::vector<Op *> &ops,
                               Func func,
                               const flat::UserInfo &userInfo,
                               const txn::TransactionOptions &txnOptions,
                               const monitor::TagSet &requestTagSet,
                               const monitor::TagSet &userTagSet) {
    // Shared by every transaction's context; runTransactions outlives batchTransaction.
    // 先创建批次级标签，确保所有借用它的回调结束后才销毁。
    ChunkTagSets chunkTagSets{requestTagSet};
    // 事务容器持有各项回调及其跨轮状态。
    std::vector<txn::Transaction> transactions;
    // 按有效项数预留空间，构建期间无需反复搬移事务。
    transactions.reserve(ops.size());
    // 每个指针都指向调用方的原操作，结果直接写回原位置。
    for (auto op : ops) {
      // 为当前操作创建事务，重试时再次调用同一个可变闭包。
      transactions.push_back(txnClient_->createTransaction(
          [&,
           // 按值保存当前指针，避免异步执行时引用已经变化的循环变量。
           op,
           // 每项从第零轮独立计数，其他项重试不会改变此值。
           iter = 0,
           // 包装器随回调跨轮存活，保留创建标签、编码版本和删除进度。
           contextWrapper = ExecutionContextWrapper{*txnClient_, userInfo, txnOptions, requestTagSet, chunkTagSets}](
              txn::ExecutionContext &context,
              txn::Transaction &) mutable -> CoTryTask<Void> {
            // 调度器每轮提供新的执行上下文，不能复用上次尝试的指针。
            contextWrapper.ctx = &context;
            // 在递增前记录当前轮次，快速读回退只在第零轮使用缓存提示。
            contextWrapper.iteration = iter;
            // 进入第二次尝试才统计为重试项，更多轮次不重复计数。
            if (iter == 1) {
              // 按方法统计至少重试过一次的操作数。
              num_retried_ops.addSample(1, requestTagSet);
              // 同一操作同时归入当前用户的重试统计。
              num_retried_ops_per_user.addSample(1, userTagSet);
            }
            // 为下一次回调推进计数，本轮包装器内的轮次保持不变。
            iter++;

            // 统一普通成员实现和携带额外提示的可调用对象的调用方式。
            auto invokeFunc = [&]() {
              // 编译期判断是否需要用客户端实例绑定成员函数指针。
              if constexpr (std::is_member_function_pointer_v<Func>) {
                // 常规路径在当前客户端上运行选定的单项实现。
                return (this->*func)(contextWrapper, *op);
              } else {
                // 快速读回退等自定义逻辑可借助闭包查询原请求对应的提示。
                return func(contextWrapper, *op);
              }
            };
            // 等本轮对象操作完整返回，子请求提交本身不代表事务结束。
            auto result = co_await invokeFunc();
            // 先把本轮结果移回原操作，后续重试会用新结果覆盖它。
            setResultOfOp(op, std::move(result));
            // 原操作成功时通知调度器该项已完成。
            if (op->status()) {
              // 事务层只需成功状态，长度和校验信息已保存在原操作。
              co_return Void{};
            } else {
              // 仅转换交给调度器的错误，调用方仍能检查原始失败原因。
              co_return toTransactionError(op->status(), methodType);
            }
          }));
    }
    // 每轮只剩一项且开启 direct_single_transaction 时才直调，其他轮次由收集器合并派发。
    co_await txnClient_->batchTransaction({transactions.begin(), transactions.end()}, userInfo, txnOptions);
  }

  // 统一批次入口的校验、事务执行、指标记录和失败项回传。
  template <typename Op, typename Result, typename Options>
  CoTask<void> startTransactions(StorageClient::MethodType methodType,
                                 std::span<Op> ops,
                                 MemberFunc<Op, Result> func,
                                 const flat::UserInfo &userInfo,
                                 Options options,
                                 CheckFunc<Op> valid,
                                 std::vector<Op *> *failedIOs) {
    // 入口时间覆盖参数检查、底层请求以及可能发生的重试。
    auto startTime = hf3fs::SteadyClock::now();
    // 按入口方法构造批次共享的请求标签。
    auto requestTagSet = monitor::instanceTagSet(std::string{magic_enum::enum_name(methodType)});
    // 在方法维度上加入用户标识，供同一批次的用户统计使用。
    auto userTagSet = requestTagSet.newTagSet(monitor::TagKey::kUid, fmt::to_string(userInfo.uid));
    // 通过作用域对象在函数退出时记录整个调用的时延。
    monitor::ScopedLatencyWriter overallLatency(overall_latency, requestTagSet);
    // 按方法维护并发用户调用计数，跨协程挂起期间仍计为在途。
    monitor::ScopedCounterWriter userCalls(concurrent_user_calls,
                                           atomic_concurrent_user_calls[static_cast<size_t>(methodType)].value,
                                           1,
                                           requestTagSet);
    // 以一次批量调用为单位增加运行计数。
    num_running_ops.addSample(1, requestTagSet);
    // 退出作用域时配对扣减，避免批次结束后继续占用计数。
    SCOPE_EXIT { num_running_ops.addSample(-1, requestTagSet); };

    // 用指针建立可筛选视图，避免复制操作或改变用户数组顺序。
    std::vector<Op *> ioPtrs = createVectorOfPtrsFromOps<Op>(ops);
    // 调用方不接收失败列表时仍需临时容器完成统计。
    std::vector<Op *> failedIOVec;
    // 仅在输出指针为空时改用本地列表，外部列表保留原请求地址。
    if (failedIOs == nullptr) failedIOs = &failedIOVec;

    // 校验器将错误写回无效操作，只有通过校验的指针进入事务列表。
    auto validOps = valid(ioPtrs);
    // 没有有效项时仅记录日志，仍要执行下方整批统计和失败收集。
    XLOGF_IF(ERR,
             validOps.empty(),
             "Empty list of IOs: all the {} {} IOs are invalid",
             ops.size(),
             magic_enum::enum_name(methodType));

    // 按入口选项类型派生事务配置，使它覆盖整个异步执行期。
    auto txnOptions = createOptions(options);
    // 等有效操作全部结束，再读取原数组中的最终结果。
    co_await runTransactions(methodType, validOps, func, userInfo, txnOptions, requestTagSet, userTagSet);

    // 汇总原始批次，避免过滤无效项后低估失败量。
    addMetrics(ops, requestTagSet, userTagSet, startTime);
    // 按原输入顺序追加失败指针，包含未通过校验的项，调用方复用列表时须自行清空旧项。
    collectFailedOps(ioPtrs, *failedIOs, methodType, userInfo);
    // 检查失败列表中的操作是否仍占用通道，失败数量已由 addMetrics 统计。
    reportNumFailedOps(*failedIOs, methodType, userInfo);
  }

  // A real failure takes precedence over a kAbortedByBatch status (which only means
  // a sibling op in the same multiUpdate batch failed), so report it first.
  // 从一组关联更新中优先找出导致整组中止的实际错误。
  template <typename T>
  Result<Void> checkUpdateResults(const std::vector<T> &updates) {
    // 第一遍按提交顺序查找独立于同批中止的失败。
    for (auto &update : updates) {
      // 获取当前子操作的状态，保留底层错误信息。
      auto status = update.status();
      // 成功项和被其他项连带中止的项都不能解释失败根因。
      if (!status && status.code() != StorageClientCode::kAbortedByBatch) {
        // 找到首个具体原因后直接返回，交给外层判断是否重试。
        return makeError(status);
      }
    }
    // 没有更具体的错误时再次检查，不能把仅有中止码的批次当成成功。
    for (auto &update : updates) {
      auto status = update.status();
      // 此时剩余的失败只能是同批中止。
      if (!status) {
        // 保留中止状态，让调用方知道本组没有全部完成。
        return makeError(status);
      }
    }
    // 两遍均未发现失败时才确认整组成功。
    return Void{};
  }

 private:
  // 从基类计数器原子取号，只需分配不同序号，无需借此同步请求内容。
  RequestId nextRequestId() { return RequestId(nextRequestId_.fetch_add(1, std::memory_order_relaxed)); }

  // 返回绑定当前实例的取号函数，调用它时客户端必须仍然存活。
  auto nextRequestIdFunc() { return folly::partial(&StorageClientBlobImpl::nextRequestId, this); }

  // 用作用域对象持有本实例内的对象占用标记，跨等待保留标记而不持有分片互斥锁。
  struct [[nodiscard]] BlobLockGuard : folly::MoveOnly {
    // 借用客户端以便析构时归还占用标记，空指针表示责任已移交。
    StorageClientBlobImpl *client;
    // 保存插入时的分片位置，释放时必须回到同一集合。
    size_t shard;
    // 独立保存对象键，异步操作结束后凭此精确移除占用项。
    ChunkId blobId;

    // 插入成功后由守卫接管对应分片内该键的清理责任。
    BlobLockGuard(StorageClientBlobImpl *client, size_t shard, ChunkId blobId)
        : client(client),
          shard(shard),
          blobId(std::move(blobId)) {}

    // 移动时把释放责任转到新守卫，允许随成功结果返回。
    BlobLockGuard(BlobLockGuard &&o)
        : client(o.client),
          shard(o.shard),
          blobId(std::move(o.blobId)) {
      // 让源守卫析构时跳过删除，避免提前放行同一对象的恢复写。
      o.client = nullptr;
    }

    // 正常返回和错误早退都会在作用域结束时释放对象占用。
    ~BlobLockGuard() {
      // 只有仍持有清理责任的守卫才可访问客户端。
      if (client) {
        // 在原分片锁内删除键，与并发申请同一对象的插入互斥。
        client->blobLock_.withLockAt([&](auto &set) { set.erase(blobId); }, shard);
      }
    }
  };

  // 为从 EC 恢复到 CR 的写尝试占用对象，竞争失败直接交给事务层重试。
  Result<BlobLockGuard> lockBlob(ChunkId blobId) {
    // 必须用统一的逻辑对象键，不能让不同物理前缀绕过互斥。
    XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
    // 占用键不含链号，同一实例中不同链上的同名对象也会竞争同一标记。
    auto shard = blobLock_.position(blobId.data());
    // 在同一把分片锁下检查并插入，锁只覆盖集合操作，不跨后续网络等待。
    auto succ = blobLock_.withLockAt([&blobId](auto &set) -> bool { return set.insert(blobId).second; }, shard);
    // 键已存在说明另一条路径仍持有该对象的守卫。
    if (!succ) {
      // 通知调度器缩短下一轮等待，仍受重试预算限制，当前协程不排队等锁。
      return makeError(StorageClientCode::kTxnFastRetry);
    }
    // 成功结果持有守卫，直到调用方完成恢复或提前退出才允许再次占用。
    return folly::makeExpected<Status>(BlobLockGuard{this, shard, std::move(blobId)});
  }

// 宏在调用者作用域保留守卫，申请失败则计数并把重试错误返回协程。
#define LOCK_BLOB(blobId)                                     \
  auto blobLockGuard = lockBlob(blobId);                      \
  if (!blobLockGuard) {                                       \
    num_lock_blob_failed.addSample(1, context.requestTagSet); \
    CO_RETURN_ERROR(blobLockGuard);                           \
  }

  // 独占派发物理请求及调度重试的事务客户端，停止时主动释放。
  std::unique_ptr<txn::StorageClientTxn> txnClient_;
  // 用 31 个独立加锁的集合记录本实例正在恢复写的对象，跨客户端仍靠标签校验。
  Shards<std::set<ChunkId>, 31> blobLock_;
  // 为分片读写和恢复提供临时注册内存，所有借用块须在池停止前归还。
  DmaPoolAllocator allocator_;

 public:
  // 缓存管理端映射定义及按 CR 链展开的直写 EC 查找表。
  struct CrEcMapping {
    // 描述一条复制链对应的 EC 链组位置、成员和编码参数。
    struct MappingInfo {
      // 标识该组分片使用的目标链表。
      flat::ChainTableId ecTableId;
      // 锁定解析链组时的表版本，避免按其他版本解释同一下标。
      flat::ChainTableVersion ecTableVersion;
      // 保存组首链在表中的零基起点，供编码时重建布局。
      uint32_t ecChainStart;
      // 按未打乱的顺序保存链组，直写前逐链检查可用性。
      std::vector<flat::ChainId> chains;
      // 从映射继承数据和校验分片参数，用于计算分片大小和编码。
      erasure_coding::EncodingArgs encodingArgs;
    };
    // 按映射标识保留原始定义，供下一次路由通知比较。
    std::unordered_map<flat::CrEcMappingId, flat::CrEcMappingInfo> mappings;
    // 以 CR 链标识为键，直写时无需再次遍历链表寻找所属组。
    std::unordered_map<flat::ChainId, MappingInfo> chainsMapping;

    // 只比较路由中的映射定义，其他路由字段变化不会单独触发重建。
    bool needUpdate(const std::shared_ptr<flat::RoutingInfo> routing) {
      // 条目数不同意味着映射集合已有增删，无需继续逐项比较。
      if (routing->crEcMappings.size() != mappings.size()) {
        // 要求调用方基于整份新路由重建索引。
        return true;
      }
      // 逐个检查新定义，覆盖数量相同但标识或内容发生替换的情况。
      for (auto &[id, mapping] : routing->crEcMappings) {
        // 先检查键存在再访问旧值，避免查找缺失项时向共享表插入默认记录。
        if (!mappings.contains(id) || mappings[id] != mapping) {
          // 任一映射新增或变化都可能改变多条复制链的去向。
          return true;
        }
      }
      // 数量和逐项内容均相同，可继续使用已展开的索引。
      return false;
    }

    // 从同一路由快照构建两张表，任何一项校验失败都不返回部分映射。
    static Result<std::shared_ptr<CrEcMapping>> create(std::shared_ptr<const flat::RoutingInfo> routing) {
      // 局部保存按标识索引的定义，成功后与展开结果一起发布。
      std::unordered_map<flat::CrEcMappingId, flat::CrEcMappingInfo> mappings;
      // 单独构造从复制链到目标组的索引，便于识别跨定义的重复映射。
      std::unordered_map<flat::ChainId, MappingInfo> chainsMapping;
      // 逐条处理管理端配置，每条定义可覆盖多组复制链。
      for (auto &[id, mapping] : routing->crEcMappings) {
        // 留下原定义，下一次更新可直接比较而无需反推分组。
        mappings[id] = mapping;
        // 复制链表必须固定版本，零版本不能用于此映射。
        if (mapping.crChainTableVersion == flat::ChainTableVersion(0)) {
          XLOGF(DFATAL, "CR/EC mapping id {}, cr table version == 0", id);
          // 将无效版本作为内部配置错误返回，终止整张表的构建。
          return makeError(StorageClientCode::kFoundBug, "invalid CR/EC mapping");
        }
        // 按定义指定的表号和版本取得有序复制链列表。
        auto table = routing->getChainTable(mapping.crChainTableId, mapping.crChainTableVersion);
        // 缺少该版本时无法确定复制链所在的组号。
        if (!table) {
          XLOGF(DFATAL,
                "CR/EC mapping id {}, cr chain table {}@{} not found",
                id,
                mapping.crChainTableId,
                mapping.crChainTableVersion);
          // 带上映射和链表定位信息返回路由错误，不尝试使用其他版本。
          return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                              "CR/EC mapping id {}, cr chain table {}@{} not found",
                              id,
                              mapping.crChainTableId,
                              mapping.crChainTableVersion);
        }
        // 按表内下标遍历复制链，分组依据是位置而非链标识的数值。
        for (auto [crChainIdx, crChain] : folly::enumerate(table->chains)) {
          // 以每组 CR 链数为除数求组号，这里依赖映射提供非零的 crGroupSize。
          auto groupIdx = crChainIdx / mapping.crGroupSize;
          // 组号乘以总片数得到 EC 表内的零基起点，每个数据片和校验片各占一个链位置。
          auto ecChainStart = mapping.getEcGroupSize() * groupIdx;
          // 从起点循环取满一组链，种子为零时保留表内顺序。
          auto ecChains = getECChains(*routing,
                                      mapping.ecChainTableId,
                                      mapping.ecChainTableVersion,
                                      ecChainStart,
                                      mapping.getEcGroupSize(),
                                      0 /* only get ec chains don't need shuffle */);
          // 目标表缺失、版本无效或链总数不足时无法形成可用链组。
          if (!ecChains) {
            XLOGF(DFATAL,
                  "not valid map, id {}, cr table {} version {}, failed to get ec chains of {}, {}",
                  id,
                  mapping.ecChainTableId,
                  mapping.ecChainTableVersion,
                  crChain,
                  ecChains.error());
            // 将解析错误原样上交，避免发布只覆盖部分链的表。
            RETURN_ERROR(ecChains);
          }
          // 借用本轮解析所得的有序链列表用于比较和填表。
          auto &chains = *ecChains;
          // 同一复制链若已出现，目标链的成员和顺序必须完全一致。
          if (chainsMapping.contains(crChain) && chainsMapping[crChain].chains != chains) {
            XLOGF(DFATAL,
                  "invalid mapping, chain {}, [{}] != {}",
                  crChain,
                  fmt::join(chainsMapping[crChain].chains.begin(), chainsMapping[crChain].chains.end(), ","),
                  fmt::join(chains.begin(), chains.end(), ","));
            // 同一键对应不同链序列时拒绝整份映射，避免遍历顺序决定分片去向。
            return makeError(StorageClientCode::kFoundBug);
          }
          // 写入链组与编码参数，重复键的链序列相同时由本轮定义覆盖其余字段。
          chainsMapping[crChain] = {mapping.ecChainTableId,
                                    mapping.ecChainTableVersion,
                                    (uint32_t)ecChainStart,
                                    chains,
                                    mapping.encodingArgs};
        }
      }
      // 全部定义校验通过后才构造可供多个写协程共同持有的快照。
      return std::make_shared<CrEcMapping>(CrEcMapping{mappings, chainsMapping});
    }
  };

 private:
  // 根据最新路由按需重建映射，失败时撤下旧表以停用直写。
  void updateCrEcMapping(std::shared_ptr<const hf3fs::client::RoutingInfo> routing);

  // 路由回调原子发布新表，读者持有共享引用即可用完取得的版本。
  folly::atomic_shared_ptr<CrEcMapping> crEcMapping_;

#ifndef NDEBUG
  folly::Executor::KeepAlive<> testExec_;
#endif
};

}  // namespace hf3fs::storage::client::blob