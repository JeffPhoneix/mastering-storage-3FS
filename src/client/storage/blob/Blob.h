#pragma once

#include <algorithm>
#include <cstdint>
#include <folly/container/Enumerate.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <variant>

#include "client/storage/blob/ErasureCode.h"
#include "client/storage/blob/RotationShuffle.h"
#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "common/utils/Shuffle.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/ChunkIdPrefix.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 同一对象的各类块共享编号后缀，首字节决定所属键空间。
enum ChunkType : uint8_t {
  // 副本数据块的键同时充当对外使用的对象编号。
  DataChunk = 0x00,
  // 元数据块内联保存编码布局和原始数据校验值。
  MetaChunk = 0x01,
  // 回收块记录待清理的分片布局及启动状态。
  GcChunk = 0x02,
  // 同一对象在不同纠删码链上用相同的分片键寻址。
  ECFragmentChunk = 0x03,
};

// Bound to the central chunk id prefix registry (fbs/storage/ChunkIdPrefix.h).
// 在编译期核对四类前缀，防止客户端扫描范围偏离统一登记值。
static_assert(DataChunk == static_cast<uint8_t>(ChunkIdPrefix::Data));
static_assert(MetaChunk == static_cast<uint8_t>(ChunkIdPrefix::Meta));
static_assert(GcChunk == static_cast<uint8_t>(ChunkIdPrefix::GC));
static_assert(ECFragmentChunk == static_cast<uint8_t>(ChunkIdPrefix::EC));

// 给清点任务提供覆盖所有对象编号的左闭右开区间。
inline std::pair<ChunkId, ChunkId> blobIdRange() {
  // 单字节的下一前缀只作上界，不包含元数据块。
  return {ChunkId(std::string(1, ChunkType::DataChunk)), ChunkId(std::string(1, ChunkType::DataChunk + 1))};
}

// 限定直接扫描纠删码分片时可访问的键空间。
inline std::pair<ChunkId, ChunkId> ecFragmentChunkRange() {
  return {ChunkId(std::string(1, ChunkType::ECFragmentChunk)), ChunkId(std::string(1, ChunkType::ECFragmentChunk + 1))};
}

// 只核对两端是否越出对象空间，顺序和页大小由调用者另查。
inline bool inBlobIdRange(const ChunkIdRange &range) {
  // 允许上界恰好取下一前缀，以便表示全量扫描。
  return range.begin.data() >= std::string(1, ChunkType::DataChunk) &&
         range.end.data() <= std::string(1, ChunkType::DataChunk + 1);
}

// 仅按首字节识别对象编号，不解析后缀布局。
inline bool isBlobId(const ChunkId &chunkId) { return chunkId.data().starts_with(ChunkType::DataChunk); }

// 将任意非空块键还原为归并同一对象所用的数据键。
inline ChunkId getBlobId(const ChunkId &chunkId) {
  // 空键没有可替换的类型字节，属于内部调用错误。
  XLOGF_IF(FATAL, chunkId.data().empty(), "BUG");
  // 先复制键字节，保留列表中原始块的类型。
  auto blobId = chunkId.data();
  // 只覆盖前缀，保持对象后缀的字典序。
  blobId[0] = ChunkType::DataChunk;
  return ChunkId(std::move(blobId));
}

// 从对象编号派生指定类型的存储键。
inline ChunkId getChunkId(const ChunkId &blobId, ChunkType chunkType) {
  // 输入必须已归一为数据键，不能直接传入分片键。
  XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
  auto metaChunk = blobId.data();
  // 保留原始后缀以便跨键空间关联同一对象。
  metaChunk[0] = chunkType;
  return ChunkId(std::move(metaChunk));
}

// 按编码时记录的链表版本、起点和种子复原分片到链的有序映射。
inline Result<std::vector<flat::ChainId>> getECChains(const flat::RoutingInfo &routingInfo,
                                                      flat::ChainTableId tableId,
                                                      flat::ChainTableVersion tableVersion,
                                                      uint32_t start,
                                                      uint32_t cnt,
                                                      uint64_t shuffleSeed) {
  // 零版本无法固定历史布局，拒绝用它推导分片位置。
  if (tableVersion == flat::ChainTableVersion(0)) {
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "Must set chain table version!");
  }
  // 从给定路由快照查找指定版本，避免误用更新后的链表。
  auto chainTable = routingInfo.getChainTable(tableId, tableVersion);
  // 快照缺少该版本时返回路由错误，清点方可据此标为未核实。
  if (!chainTable) {
    return MAKE_ERROR_F(StorageClientCode::kRoutingError, "Chain table {}@{} not found", tableId, tableVersion);
  }
  // 请求片数超过表长会重复使用表中位置，按布局异常返回。
  if (chainTable->chains.size() < cnt) {
    return MAKE_ERROR_F(StorageClientCode::kFoundBug,
                        "chain table {}@{} chains cnts {} < {}",
                        tableId,
                        tableVersion,
                        chainTable->chains.size(),
                        cnt);
  }
  std::vector<flat::ChainId> chains;
  // 预留所有数据片和校验片的位置。
  chains.reserve(cnt);
  // 从起点连续取出指定数量的链，先构造洗牌前的顺序。
  for (uint32_t idx = 0; idx < cnt; idx++) {
    // 到达表尾后绕回表首，起点按表内下标解释。
    auto chainIdx = (idx + start) % chainTable->chains.size();
    // 按选择顺序保留链号，后续按分片下标访问。
    chains.push_back(chainTable->chains[chainIdx]);
  }

  // 种子为零时直接沿用环形选取的顺序。
  if (shuffleSeed != 0) {
    // Rotation-equivalent seeds can rebuild the
    // same order with a plain cyclic shift, skipping the mt19937_64 + shuffle
    // on every read; any other seed keeps the full shuffle.
    // 用链数和种子一起反查偏移，命中零偏移也算成功。
    if (auto offset = shuffleSeedRotationOffset(chains.size(), shuffleSeed)) {
      // 左旋所选链组，直接复现编码时的排列。
      std::rotate(chains.begin(), chains.begin() + *offset, chains.end());
    } else {
      // 表外种子沿用完整洗牌算法，保持历史对象可读。
      hf3fs_shuffle(chains, shuffleSeed);
    }
  }

  // 返回顺序决定哪些链对应数据片，调用者不能自行排序后取片。
  return chains;
}

// 编码选链时按路由公布的服务状态初筛候选链。
inline bool chainAvailable(const flat::RoutingInfo &routingInfo, ChainId chainId) {
  // 在同一份路由中取出该链的目标列表。
  auto chain = routingInfo.getChain(chainId);
  // 链不存在或没有任何服务中目标时均不可选。
  return chain && std::any_of(chain->targets.begin(), chain->targets.end(), [](auto t) {
           // 这里只看公开状态，实际请求仍可能失败。
           return t.publicState == flat::PublicTargetState::SERVING;
         });
}

// 元数据块保存从逻辑对象恢复分片位置和校验原文所需的信息。
struct BlobMeta {
  // 原始对象的字节数，不包含末片补零。
  SERDE_STRUCT_FIELD(length, uint32_t(0));
  // 指定读写双方采用的纠删码算法。
  SERDE_STRUCT_FIELD(encoding, EncodingType());
  // 数据片数决定分片长度和校验片起始下标。
  SERDE_STRUCT_FIELD(dataFragments, uint8_t(0));
  // 校验片也占链位置，但不参与原文校验值的拼接。
  SERDE_STRUCT_FIELD(parityFragments, uint8_t(0));
  // 标识编码时从哪张链表选取分片链。
  SERDE_STRUCT_FIELD(ecTableId, flat::ChainTableId());
  // 固定生成布局时的链表版本，供以后读取和回收。
  SERDE_STRUCT_FIELD(ecTableVersion, flat::ChainTableVersion());
  // 洗牌前第一条链在表中的下标。
  SERDE_STRUCT_FIELD(ecChainStart, uint32_t(0));
  // 保存未补零的对象校验值，与元数据块自身的传输校验分开。
  SERDE_STRUCT_FIELD(checksum, ChecksumInfo{});
  // 非零种子用于复现分片顺序，零值保留原链序。
  SERDE_STRUCT_FIELD(shuffleSeed, uint64_t{0});

 public:
  // 从块响应取得的版本标签，用于和各分片核对同一次编码。
  ETag etag;
  // 读取时保存元数据读结果，编码提交后则用 MetaChunk 写应答提供版本号。
  std::optional<IOResult> ioresult;

  // 校验内联元数据字节并在解析成功后接管读响应。
  Result<Void> deserialize(flat::ChainId chainId, const ChunkId &blobId, IOResult ioresult) {
    // 按响应指定的算法对实际收到的缓冲区重新计算校验值。
    auto checksum = ChecksumInfo::create(ioresult.checksum.type,
                                         (const uint8_t *)ioresult.allocatedBuf.data.data(),
                                         ioresult.allocatedBuf.data.size());
    // 校验不符时停止解析，防止利用损坏的布局发起分片读。
    if (ioresult.checksum != checksum) {
      XLOGF(DFATAL, "Blob {}@{}, result {}, actual checksum {}", blobId, chainId, ioresult, checksum);
      return makeError(StorageClientCode::kDataCorruption, "blob meta checksum mismatch");
    }
    // 从响应字节恢复参与序列化的布局字段。
    auto result = serde::deserialize(*this, ioresult.allocatedBuf);
    // 即使字节校验通过，结构无法解析仍按数据损坏返回。
    if (!result) {
      XLOGF(CRITICAL, "Failed to deserialize meta of blob {}@{}, checksum {}", blobId, chainId, checksum);
      return makeError(StorageClientCode::kDataCorruption, "failed to deserialize blob meta");
    }
    // 标签来自块本身，不从序列化的布局中提取。
    this->etag = ioresult.etag;
    // 移入响应以延长内联缓冲区及版本信息的生命周期。
    this->ioresult = std::move(ioresult);
    return Void{};
  }

  // 把范围查询返回的元数据记录适配到单块解码路径。
  Result<Void> deserialize(flat::ChainId chainId, const ChunkMeta &chunk) {
    // 要求调用方已按元数据前缀筛选记录。
    XLOGF_IF(FATAL, chunk.chunkId.data()[0] != ChunkType::MetaChunk, "BUG");
    // 列表适配时校验类型为 NONE，后续只解析布局，不再校验内联字节。
    auto ioresult = IOResult(chunk.inlineData.size(),
                             chunk.commitVer,
                             chunk.updateVer,
                             {},
                             chunk.chainVer,
                             chunk.etag,
                             chunk.length);
    // 将内联内容复制到独立的响应缓冲区，避免引用临时列表。
    ioresult.allocatedBuf = UInt8Vector((uint8_t *)chunk.inlineData.data(), chunk.inlineData.size());
    // 用原对象编号定位解码错误，并移交构造好的响应。
    return deserialize(chainId, getBlobId(chunk.chunkId), std::move(ioresult));
  }

  // 从持久化布局还原工厂查找编解码器所需的参数。
  EncodingArgs encodingArgs() const {
    return EncodingArgs{
        .encodingType = encoding,
        .dataFragments = dataFragments,
        .parityFragments = parityFragments,
        // 字长固定为八位，元数据没有单独存储该参数。
        .wordSize = 8,
    };
  }

  // 链组宽度包含数据和校验两类分片。
  size_t totalFragments() const { return dataFragments + parityFragments; }

  // 按布局取得共享实例，工厂读锁未命中后会在写锁内复查再创建。
  Result<IErasureCodePtr> ecInstance() const {
    // 统一使用元数据还原的算法与片数。
    auto ec = ErasureCodeFactory::createErasureCode(encodingArgs());
    // 工厂无法提供该组合时将参数错误交回调用方。
    if (!ec) {
      return makeError(StorageClientCode::kInvalidArg,
                       fmt::format("failed to create erasure code, encoding args {}", encodingArgs()));
    }
    return ec;
  }

  // 使用对象自己的布局从客户端路由快照复原分片链序。
  Result<std::vector<flat::ChainId>> ecChains(
      const std::shared_ptr<const hf3fs::client::RoutingInfo> &routingInfo) const {
    // 外层快照或底层路由缺失时都无法查链表。
    if (!routingInfo || !routingInfo->raw()) {
      return makeError(StorageClientCode::kRoutingError, "Routing info not ready");
    }
    // 把总片数和持久化种子交给公共选链逻辑。
    return getECChains(*routingInfo->raw(),
                       ecTableId,
                       ecTableVersion,
                       ecChainStart,
                       dataFragments + parityFragments,
                       shuffleSeed);
  }

  // 将借用的编解码器和本对象的分片尺寸一并返回给读路径。
  struct ErasureCode {
    // Raw pointer to avoid a shared_ptr refcount bump per IO; the instance is
    // owned forever by ErasureCodeFactory's global cache.
    // 实例由工厂缓存持有，使用方无需释放。
    IErasureCode *instance;
    // 编解码器要求的对齐字节数，当前路径仅支持一字节。
    uint32_t alignSize;
    // 单片占用的字节数，包含均分所需的填充。
    uint32_t fragmentLength;
  };

  // 读路径优先查线程本地缓存，命中后无需再获取全局缓存的读锁。
  Result<ErasureCode> getErasureCode() const {
    // 按编码参数复用实例和对齐要求，片长仍需按当前对象长度计算。
    auto cached = ErasureCodeFactory::getCachedInstance(encodingArgs());
    // 缓存无法提供实例时返回参数错误，避免解引用空指针。
    if (!cached) {
      return makeError(StorageClientCode::kInvalidArg,
                       fmt::format("failed to create erasure code, encoding args {}", encodingArgs()));
    }
    // 后面的长度计算没有额外对齐步骤，因此要求字节对齐。
    XLOGF_IF(FATAL, cached->alignSize != 1, "BUG");
    // 先向上补齐为数据片数的倍数，再等分为固定长度。
    auto fragmentLength = ALIGN_UPPER(length, dataFragments) / dataFragments;
    // 返回裸指针时保留工厂的共享所有权。
    return ErasureCode{cached->instance.get(), (uint32_t)cached->alignSize, fragmentLength};
  }

  // 仅凭布局计算清点时各数据片应具有的字节数。
  uint32_t fragmentLength() const {
    // 缺少任一类分片都违反此处对编码布局的要求。
    XLOGF_IF(FATAL, !dataFragments || !parityFragments, "Invalid Args");
    // 只按数据片均分原文，校验片不分摊对象长度。
    return ALIGN_UPPER(length, dataFragments) / dataFragments;
  }

  // 用元数据块的版本和调用方给出的字节数、校验值合成对象级读写结果。
  IOResult createBlobIOResult(size_t readLength, ChecksumInfo checksum) const {
    // 本地构造的布局尚无版本，编码端须先填入提交成功的元数据写应答。
    XLOGF_IF(FATAL, !ioresult, "BUG: createBlobIOResult on a BlobMeta without ioresult");
    // chunkTotalLen carries the full blob length, matching what CR reads report.
    // 首项是本次操作报告的字节数，局部读或零字节写都不会缩短末项的对象全长。
    return IOResult(readLength,
                    ioresult->commitVer,
                    ioresult->updateVer,
                    checksum,
                    ioresult->commitChainVer,
                    etag,
                    length);
  }
};

// 编码前登记拟写的分片布局，删除已编码对象时也用同一结构保留待清理的布局。
struct GcInfo {
  // 首轮按编码标签删片，冲突时 removeECFragmentsIfUnneed 会复查引用后再决定能否按实际标签删除。
  SERDE_STRUCT_FIELD(ecEtag, ETag());
  // 与版本号一起指定这次编码选链所用的链表。
  SERDE_STRUCT_FIELD(ecTableId, flat::ChainTableId());
  // 链表更新后仍按原版本查找，缺失时无法还原回收目标。
  SERDE_STRUCT_FIELD(ecTableVersion, flat::ChainTableVersion());
  // 从该下标开始环形选链，再按种子还原片序。
  SERDE_STRUCT_FIELD(ecChainStart, uint32_t(0));
  // 回收覆盖全部分片，无需再区分数据片和校验片。
  SERDE_STRUCT_FIELD(ecChainCnt, uint32_t(0));
  // 编码登记时为假，中断编码或移除已发布布局时可直接置真，gcImpl 据此跳过 startGC。
  SERDE_STRUCT_FIELD(started, false);
  // scanGc 按记录创建时间判断是否超过普通等待期，已启动的记录还可按另一等待期入选。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});
  // 保留编码时的洗牌参数以复原原始分片下标。
  SERDE_STRUCT_FIELD(shuffleSeed, uint64_t{0});

 public:
  // 回收块自己的条件更新标签，启动回收时可独立于分片标签变化。
  ETag gcEtag;
  // 留存回收块读响应，供上层查询原始版本和长度。
  std::optional<IOResult> ioresult;

  // 从内联读结果恢复回收目标与回收块自身的版本。
  Result<Void> deserialize(flat::ChainId chainId, const ChunkId &blobId, IOResult ioresult) {
    // 用响应声明的算法核对回收记录字节。
    auto checksum = ChecksumInfo::create(ioresult.checksum.type,
                                         (const uint8_t *)ioresult.allocatedBuf.data.data(),
                                         ioresult.allocatedBuf.data.size());
    // 校验失败时不得依据这些字节决定删除哪些链上的分片。
    if (ioresult.checksum != checksum) {
      XLOGF(DFATAL, "GcInfo {}@{}, result {}, actual checksum {}", blobId, chainId, ioresult, checksum);
      return makeError(StorageClientCode::kDataCorruption, "GcInfo checksum mismatch");
    }
    // 解码链组、分片标签和启动标志，记录中没有逐片删除进度。
    auto result = serde::deserialize(*this, ioresult.allocatedBuf);
    // 无法解析的记录作为数据损坏上报，不能视作没有待清理对象。
    if (!result) {
      XLOGF(CRITICAL, "Failed to deserialize GcInfo of blob {}@{}", blobId, chainId);
      return makeError(StorageClientCode::kDataCorruption, "failed to deserialize GcInfo");
    }
    // 后续条件改写必须匹配这次读到的回收块标签。
    this->gcEtag = ioresult.etag;
    // 由回收信息接管响应，保留原始块信息。
    this->ioresult = std::move(ioresult);
    return Void{};
  }

  // 将清点返回的回收块转换为可用于条件更新的记录。
  Result<Void> deserialize(flat::ChainId chainId, const ChunkMeta &chunk) {
    // 误传其他类型的块会触发内部检查。
    XLOGF_IF(FATAL, chunk.chunkId.data()[0] != ChunkType::GcChunk, "BUG");
    // 复制列表版本与标签，默认校验类型不提供额外的内容校验。
    auto ioresult = IOResult(chunk.inlineData.size(),
                             chunk.commitVer,
                             chunk.updateVer,
                             {},
                             chunk.chainVer,
                             chunk.etag,
                             chunk.length);
    // 让响应持有内联内容，避免分页结束后依赖原列表。
    ioresult.allocatedBuf = UInt8Vector((uint8_t *)chunk.inlineData.data(), chunk.inlineData.size());
    // 还原对象编号后复用回收记录解码和错误处理。
    return deserialize(chainId, getBlobId(chunk.chunkId), std::move(ioresult));
  }

  // 列举时先构造空记录，再由反序列化填充目标布局。
  GcInfo() = default;

  // 从对象布局建立回收记录，调用者可指定启动状态和独立的回收块标签。
  GcInfo(const BlobMeta &blobMeta, bool started, std::optional<ETag> etag = std::nullopt)
      // 分片和回收块初始可共用标签，启动回收时只更换后者。
      : ecEtag(blobMeta.etag),
        ecTableId(blobMeta.ecTableId),
        ecTableVersion(blobMeta.ecTableVersion),
        ecChainStart(blobMeta.ecChainStart),
        // 汇总两类片数，确保回收也覆盖校验片。
        ecChainCnt(blobMeta.dataFragments + blobMeta.parityFragments),
        started(started),
        // 创建记录时取当前时间，之后中断编码仅改启动标志和块标签。
        timestamp(UtcClock::now()),
        shuffleSeed(blobMeta.shuffleSeed),
        // 未指定独立标签时初始回收块标签沿用对象标签。
        gcEtag(etag.value_or(blobMeta.etag)) {}

  // 按回收记录保存的旧布局解析待清理的全部链。
  Result<std::vector<flat::ChainId>> ecChains(
      const std::shared_ptr<const hf3fs::client::RoutingInfo> &routingInfo) const {
    // 路由尚未就绪时向回收流程返回错误，不能把缺失当成空链组。
    if (!routingInfo || !routingInfo->raw()) {
      return makeError(StorageClientCode::kRoutingError, "Routing info not ready");
    }
    // 即使原元数据块已被移除，也可用记录中的版本、起点和种子选链。
    return getECChains(*routingInfo->raw(), ecTableId, ecTableVersion, ecChainStart, ecChainCnt, shuffleSeed);
  }
};

}  // namespace hf3fs::storage::client::blob