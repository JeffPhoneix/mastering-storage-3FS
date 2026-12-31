#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstring>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/container/Enumerate.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/ECEncode.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/Metrics.h"
#include "client/storage/blob/RotationShuffle.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Shuffle.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "erasure_coding/IsalErasureCodeHelper.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::storage::client::blob {

#ifndef NDEBUG
bool EncodeTest_suppressChecksumMismatchDFatal = false;
#endif

// 构造后台副本转纠删码的请求，等读到实际块信息后再由回调选择编码参数。
EncodeIO StorageClientBlobImpl::createEncodeIO(ChainId chainId,
                                               ChunkId chunkId,
                                               uint8_t *data,
                                               uint32_t length,
                                               IOBuffer *buffer,
                                               GetEncodingArgs encoding,
                                               flat::ChainTableId ecTableId,
                                               flat::ChainTableVersion ecTableVersion,
                                               uint32_t ecChainStart,
                                               void *userCtx) {
  // 为本次操作分配请求号，构造阶段不发起存储访问。
  return EncodeIO(nextRequestId(),
                  chainId,
                  std::move(chunkId),
                  // 借用从 data 开始的工作区，length 表示容量，原文长度要等副本读回才能确定。
                  data,
                  length,
                  buffer,
                  // 把选择策略移入请求，固定编码参数的重载也会包装成此回调。
                  std::move(encoding),
                  // 保存目标链表、版本及起点，供编码时确定各片去向。
                  ecTableId,
                  ecTableVersion,
                  ecChainStart,
                  // 透传调用方上下文，其生命周期仍由调用方管理。
                  userCtx);
}

// Encodings without ISA-L support go through the liberasurecode instance kept by BlobMeta,
// which encodes into its own buffers: verify the data copy and copy the parity out into
// `parityBufs`. Same layout and contract as encodeFragments().
// 将纠删库自有的编码结果转换为可直接交给分片写入路径的内存视图。
static Result<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> encodeWithLiberasurecode(
    const BlobMeta &blobMeta,
    const BlobMeta::ErasureCode &ec,
    net::RDMABuf &buffer,
    std::vector<net::RDMABuf> parityBufs,
    ChecksumType checksumType) {
  // 前 k 片沿用调用方的数据，后续按此边界区分核对与复制。
  uint32_t k = blobMeta.dataFragments;
  // 另需 m 个输出区存放库生成的校验字节。
  uint32_t m = blobMeta.parityFragments;
  // 使用元数据解析出的统一片长，后续读写也按该长度定位。
  uint32_t fragmentLength = ec.fragmentLength;
  // 以宽整数计算包含末尾填充的数据区字节数。
  uint64_t dataSize = static_cast<uint64_t>(fragmentLength) * k;
  // 数据区必须覆盖原文，否则补齐长度会下溢。
  XLOGF_IF(FATAL, dataSize < blobMeta.length, "BUG");

  // 校验区数量不够时不改动原文尾部。
  if (parityBufs.size() < m) {
    // 由上层处理缓冲区参数错误，避免生成残缺的片数组。
    return makeError(StatusCode::kInvalidArg, "no enough parity buffers");
  }

  // data: buffer[0, k * fragmentLength), zero-padded past the blob length
  // 数据区必须可写且包含最后一个完整片的空间。
  if (!buffer || buffer.size() < dataSize) {
    // 原文即使放得下，缺少填充空间也不能继续。
    return makeError(StatusCode::kInvalidArg, "no enough buffer");
  }
  // 将原文之后的字节清零，使本地数据片能与库的填充结果逐字节比较。
  memset(buffer.ptr() + blobMeta.length, 0, dataSize - blobMeta.length);

  // 按写入顺序保存内存视图，编码完成后再填入各片校验和。
  std::vector<std::pair<net::RDMABuf, ChecksumInfo>> fragments;
  // 为两类片预留全部结果位置。
  fragments.reserve(k + m);
  // 沿原文顺序切出每个等长数据片，避免再复制库中的数据副本。
  for (uint32_t i = 0; i < k; i++) {
    // 第 i 片从第 i 个片长处开始，视图沿用原内存。
    auto fragmentBuf = buffer.subrange(static_cast<uint64_t>(i) * fragmentLength, fragmentLength);
    // 整段容量已核对，空视图意味着切片布局异常。
    XLOGF_IF(FATAL, !fragmentBuf, "BUG");
    // 将数据视图移入返回容器，保留原始字节所在的存储。
    fragments.emplace_back(std::move(fragmentBuf), ChecksumInfo{});
  }
  // 按校验片序号接入输出缓冲区，使其紧接在数据片之后。
  for (uint32_t i = 0; i < m; i++) {
    // 直接借用当前槽位，以便裁剪后移交视图。
    auto &parityBuf = parityBufs[i];
    // 每个校验区都必须有效且至少容纳一个完整片。
    XLOGF_IF(FATAL, !parityBuf || parityBuf.size() < fragmentLength, "BUG");
    // 分配容量大于片长时只公开有效前缀，避免带出池内余量。
    if (parityBuf.size() != fragmentLength) [[unlikely]] {
      // e.g. a DMA pool buffer rounded up: the fragment (and its checksum) is fragmentLength
      // 裁剪只改变可见范围，不搬动底层内存。
      parityBuf = parityBuf.subrange(0, fragmentLength);
    }
    // 将输出视图移入对应片号，稍后从库结果复制内容。
    fragments.emplace_back(std::move(parityBuf), ChecksumInfo{});
  }

  // 只把有效原文交给库，返回对象负责在析构时清理库分配的两组片。
  auto encodeResult = ec.instance->encode({buffer.ptr(), buffer.ptr() + blobMeta.length});
  // 后端失败时没有可供比较或复制的有效输出。
  if (!encodeResult) {
    XLOGF(ERR, "Failed to encode ErasureCode, args {}, error {}", blobMeta.encodingArgs(), encodeResult.error());
    // 保留库的编码错误，由外层决定如何撤销本轮 GC 记录。
    RETURN_ERROR(encodeResult);
  }

  // 逐片对应库结果与待写视图，所有片核对完毕后才返回。
  for (uint32_t fragmentIdx = 0; fragmentIdx < fragments.size(); fragmentIdx++) {
    // 按统一片号取得跳过库私有片头的有效载荷，引用只在结果对象存活时有效。
    auto encodeRef = encodeResult.value()->getRef(fragmentIdx);
    // 库的载荷长度必须和 Blob 布局一致，否则比较或复制可能越界。
    XLOGF_IF(FATAL, encodeRef.data.size() != fragmentLength, "BUG");
    // 同时取出目标视图和校验和槽位，避免片号错配。
    auto &[fragmentBuf, checksum] = fragments[fragmentIdx];
    // 数据片本应与原文切片完全相同，无需复制回来。
    if (fragmentIdx < k) {
      // 连同填充一起比较，防止库编码所用字节与最终写出的数据片不同。
      if (memcmp(fragmentBuf.ptr(), encodeRef.data.data(), fragmentLength) != 0) {
        XLOGF(DFATAL, "BUG, not same data after encode");
        // 内容有差异时拒绝返回这组片，并报告内部不一致。
        return makeError(StorageClientCode::kFoundBug);
      }
    // 校验片的内容仅存在于库分配的临时内存中。
    } else {
      // 在库结果析构前把校验载荷复制到可供异步写入的缓冲区。
      memcpy(fragmentBuf.ptr(), encodeRef.data.data(), fragmentLength);
    }
    // 对最终写出的完整载荷计算校验和，排除库私有片头。
    checksum = ChecksumInfo::create(checksumType, fragmentBuf.ptr(), fragmentLength);
  }
  // 返回的视图均独立于即将释放的库输出。
  return fragments;
}

// ISA-L encodings take the shared zero-copy encode, others the liberasurecode instance.
// Same layout and contract as encodeFragments().
// 根据元数据选定编码后端，向写入方提供一致的片序和校验信息。
static Result<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> encodeBlobFragments(
    const BlobMeta &blobMeta,
    const BlobMeta::ErasureCode &ec,
    net::RDMABuf &buffer,
    std::vector<net::RDMABuf> parityBufs,
    ChecksumType checksumType) {
  // 仅非 ISA-L 类型走库实例，直接编码失败后不会再进此分支。
  if (!erasure_coding::IsalErasureCodeHelper::supports(blobMeta.encoding)) {
    // 移交校验区供库路径复制结果，保留参数校验与编码失败信息。
    return encodeWithLiberasurecode(blobMeta, ec, buffer, std::move(parityBufs), checksumType);
  }
  // 支持直接编码时借用原文并原地填写校验区，省去库输出的中转复制。
  return encodeFragments(blobMeta.encodingArgs(), blobMeta.length, buffer, std::move(parityBufs), checksumType);
}

// Verify that the data read by encode (data fragments) matches the checksum that will
// be stored in BlobMeta.checksum.
//
// Since encoding is systematic, data fragments are just the original buffer split into
// fixed-size blocks. Their CRC32C values, when combined via crc32c_combine in order,
// must equal the CRC32C of the full original data (i.e., BlobMeta.checksum). Parity
// fragments are derived from data fragments by the EC library -- no separate check is
// needed for them.
//
// This detects the case where the application modifies the buffer between the CRC
// computation and the encode call that reads the buffer.
//
// The encoders compute each fragment CRC on the full fragmentLength (including zero padding
// in the last data fragment). So we extend the full data CRC with the padding CRC first,
// then compare against the combined fragment CRCs.
// 把数据片的校验和按顺序合并，核对编码前后看到的原文是否一致。
static Result<Void> verifyFragmentChecksums(const BlobMeta &blobMeta,
                                            const ChecksumInfo &checksum,
                                            const std::vector<std::pair<net::RDMABuf, ChecksumInfo>> &fragments,
                                            uint32_t dataLength,
                                            const net::RDMABuf &buffer,
                                            ChecksumType checksumType) {
  // 在校验和的局部副本上追加填充校验和，元数据仍须保存未补齐原文的校验和。
  auto expectedChecksum = checksum;
  // 完整数据区减去有效字节数就是参与分片校验的填充长度。
  auto paddingZeros = blobMeta.fragmentLength() * blobMeta.dataFragments - dataLength;
  // 整除时两个校验范围已经一致，无需扩展期望值。
  if (paddingZeros > 0) {
    // 从实际写入的尾部取出填充字节，按同一算法计算校验和。
    auto paddingCRC = ChecksumInfo::create(checksumType, buffer.ptr() + dataLength, paddingZeros);
    // 按追加字节数合并，使期望值覆盖全部数据片。
    auto result = expectedChecksum.combine(paddingCRC, paddingZeros);
    // 校验算法不兼容时无法得到可比较的期望值。
    if (!result) {
      XLOGF(DFATAL, "Failed to combine padding CRC, error {}", result.error());
      // 直接传播合并错误，不把计算失败误报为原文被改写。
      RETURN_ERROR(result);
    }
  }

  // 以空字节串的校验和为起点，依次追加各片。
  auto combined = ChecksumInfo::create(checksumType, (uint8_t *)nullptr, 0);
  // 只遍历前 k 个数据片，校验片不属于原文。
  for (uint32_t i = 0; i < blobMeta.dataFragments; i++) {
    // 按片长推进累计校验和，片序和长度都会影响合并结果。
    auto result = combined.combine(fragments[i].second, blobMeta.fragmentLength());
    // 某一片无法合并时，已有前缀不能代表整段数据。
    if (!result) {
      XLOGF(DFATAL, "Failed to combine fragment CRC, error {}", result.error());
      // 保留出错片的合并错误，停止后续比较。
      RETURN_ERROR(result);
    }
  }
  // 两边覆盖相同字节范围，差异表明此次编码的数据不能按原校验和发布。
  if (combined != expectedChecksum) {
#ifndef NDEBUG
    if (!EncodeTest_suppressChecksumMismatchDFatal)
#endif
      XLOGF(DFATAL, "Data fragment CRC mismatch: {} != {}", combined, expectedChecksum);
    // 返回专用错误让写路径禁止用可能已被改写的缓冲区回退写副本。
    return makeError(StorageClientCode::kChecksumMismatch, "buffer modified during encode");
  }
  // 数据片校验通过后才能进入分片写入阶段。
  return Void{};
}

// 清理各分片链上的遗留片并在原链登记本轮 GC 信息，使中断的编码仍可被定位和回收。
CoTryTask<void> StorageClientBlobImpl::encodeStart(ExecutionContextWrapper &context,
                                                   flat::ChainId chainId,
                                                   const ChunkId &blobId,
                                                   std::optional<GcInfo> &oldGcInfo,
                                                   const GcInfo &gcInfo) {
  // if GC exists, should finish GC task before continue
  // 旧记录保留了上轮片的位置和代次，须先处理再替换。
  if (oldGcInfo) {
    XLOGF(INFO, "start GC {} before encode, gcInfo {}", blobId, *oldGcInfo);
    // 尚未标记回收的记录要先通过条件更新切换状态。
    if (!oldGcInfo->started) {
      // startGC 成功后只换回收块的 gcEtag，删除旧片仍用原来的 ecEtag。
      CO_RETURN_ON_ERROR(co_await startGC(context, chainId, blobId, *oldGcInfo));
    }
    // 按旧布局和分片标签清理残片，已启动的回收也要继续完成这一步。
    CO_RETURN_ON_ERROR(co_await removeECFragments(context, chainId, blobId, *oldGcInfo));
  }

  // write GC, should check blob meta not exists
  XLOGF(DBG, "encodeStart writeGC...");
  // 把元数据不存在的前提和登记新 GC 记录放入同一原链更新批次。
  std::vector<UpdateOp> updates;
  // 通过带有存在即失败标志的删除操作检查元数据，阻止与已发布布局冲突。
  updates.push_back(context.createCheckNotExists(chainId, blobId, ChunkType::MetaChunk));
  // 内联写入本轮分片位置及代次，供中断后的清理流程使用。
  updates.push_back(context.createInlineWrite(chainId,
                                              blobId,
                                              ChunkType::GcChunk,
                                              gcInfo,
                                              // 有旧记录时允许条件替换，没有旧记录时禁止覆盖并发登记。
                                              oldGcInfo ? UpdateFlags{} : UpdateFlags::FailIfExists,
                                              // 替换时必须匹配回收后的标签，防止误改其他请求接手的记录。
                                              oldGcInfo ? oldGcInfo->gcEtag : "",
                                              // 新标签将用于本轮回滚和最终提交时的条件删除。
                                              gcInfo.gcEtag));
  // 等待同链批次结束后逐项辨别冲突来源。
  co_await context.multiUpdate({updates.begin(), updates.end()});
  // The batch is all-or-nothing: on any failure below nothing was persisted here.
  // 元数据检查发现已有布局时，优先报告该冲突而非同批写入被中止。
  if (updates[0].statusCode() == StorageClientCode::kChunkAlreadyExists) {
    // blob meta exists, need retry
    // 让后台事务重新读取，直接写路径也可据此跳过试探性副本写。
    co_return makeError(StorageClientCode::kTxnWaitAndRetry);
  }
  // 检查登记结果，区分其他请求已占用记录和结果不明的写失败。
  if (!updates[1].status()) {
    XLOGF(ERR, "Failed to write GC chunk during encode {}@{}, err {}", blobId, chainId, updates[1].status());
    // 原样返回登记状态，便于上层决定回退还是重试。
    co_return makeError(updates[1].status());
  }
  // 登记成功只允许开始准备分片，此时尚未发布新布局。
  co_return Void{};
}

// 确认读写双方能使用同一布局，准备校验区并验证编码后的数据片。
CoTryTask<std::vector<std::pair<net::RDMABuf, ChecksumInfo>>> StorageClientBlobImpl::prepareFragments(
    ExecutionContextWrapper &context,
    const BlobMeta &blobMeta,
    const ChecksumInfo &checksum,
    net::RDMABuf buffer,
    uint32_t dataLength,
    std::unique_ptr<Allocation> &parityAlloc) {
  // Validate through the liberasurecode instance even on the ISA-L path: writeECFragments
  // and every EC read need it, so args it rejects (e.g. k + m > EC_MAX_FRAGMENTS) must fail
  // here, before acquiring parity buffers, while the encode can still roll back and fall back
  // to a CR write.
  // 即使写时直调 ISA-L，也要先确认读路径能取得实例和对齐粒度。
  auto ec = blobMeta.getErasureCode();
  // 实例创建或对齐查询失败时返回参数错误，encodeWrite 会尝试撤销本轮登记。
  CO_RETURN_ON_ERROR(ec);

  // Place parity at the tail of `buffer` when it has room (batchEncode passes an oversized
  // buffer), otherwise allocate it from the DMA pool into `parityAlloc`.
  // 逐片校验与后续合并使用同一配置的算法。
  auto checksumType = config_.chunk_checksum_type();
  // 以单片字节数同时计算尾部容量和池分配大小。
  auto fl = ec->fragmentLength;
  // 保存可写的校验片视图，底层空间可能来自原缓冲区或 DMA 池。
  std::vector<net::RDMABuf> parityBufs;
  // 只有原缓冲区能容纳补齐后的全部片时才复用尾部。
  if (buffer.size() >= static_cast<uint64_t>(fl) * blobMeta.totalFragments()) {
    // 跳过完整数据区，在剩余空间中切出各校验片。
    auto tailParity = tailParityBufs(blobMeta.encodingArgs(), blobMeta.length, buffer);
    // 切片失败直接返回，避免使用不完整的输出列表。
    CO_RETURN_ON_ERROR(tailParity);
    // 接管尾部视图，此路径无需额外持有池分配。
    parityBufs = std::move(*tailParity);
  // 尾部放不下全部校验片时，改为从池中申请整组校验区。
  } else {
    // 一次向池申请 m 个区间，每个区间至少容纳 fl 字节，原缓冲区仍须容纳补齐的数据。
    std::vector<uint32_t> paritySizes(blobMeta.parityFragments, fl);
    // 等待分配完成，期间调用方仍持有原文缓冲区。
    auto allocResult = co_await allocateDma(context, paritySizes);
    // 分配失败时没有可用输出区，不能调用编码器。
    CO_RETURN_ON_ERROR(allocResult);
    // 将归还池空间的责任移交外层协程，避免准备函数返回后过早复用。
    parityAlloc = std::move(*allocResult);
    // 复制视图供编码器接管，分配凭据仍由外层保管。
    parityBufs = parityAlloc->bufs();
  }
  // 让选定后端填充校验片并生成逐片校验和。
  auto fragments = encodeBlobFragments(blobMeta, *ec, buffer, std::move(parityBufs), checksumType);
  // 编码失败时不能向任何目标链提交本轮分片。
  CO_RETURN_ON_ERROR(fragments);
  // 发送前只合并数据片校验和与补齐后的期望值比较，校验片不参与原文核对。
  CO_RETURN_ON_ERROR(verifyFragmentChecksums(blobMeta, checksum, *fragments, dataLength, buffer, checksumType));
  // 移交校验通过的分片视图，池内存仍须保留到写请求结束。
  co_return std::move(*fragments);
}

// 供后台转换和直接写共用，先登记回收信息，再写分片，最后在原链发布布局。
CoTask<IOResult> StorageClientBlobImpl::encodeWrite(ExecutionContextWrapper &context,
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
                                                    EncodeFallback *fallback) {
  // 此处依赖上游已识别 Blob，后续按其标识派生各类块。
  XLOGF_IF(FATAL, !isBlobId(blobId), "{} not blob", blobId);
  // 已有 EC 元数据时应由上层处理现存布局，不能直接再编码。
  XLOGF_IF(FATAL, crReadResult.blobMeta, "{} blob meta already exsits", *crReadResult.blobMeta);
  // 在计算原文校验和前确认工作区至少覆盖全部有效字节。
  XLOGF_IF(FATAL, buffer.size() < dataLength, "bug {} < {}", buffer.size(), dataLength);

#ifndef NDEBUG
  // Captures by value (RDMABuf is a refcounted view) so a detached run started via
  // co_invoke below cannot dangle when this frame is destroyed first.
  auto testAction = [this,
                     encodeTest,
                     chainId,
                     blobId,
                     dataLength,
                     ecTableId,
                     ecTableVersion,
                     ecChainStart,
                     encodingArgs,
                     buffer]() mutable -> CoTask<void> {
    switch (encodeTest) {
      case EncodeTest::TEST_INTERRUPT: {
        XLOGF(ERR, "inject interrupt");
        auto interrupt = createInterruptEncodeOp(chainId, blobId, blobId.incrementedAsBigEndian(), 1);
        co_await batchInterruptEncode({&interrupt, 1}, {});
        XLOGF_IF(ERR, interrupt.failure(), "test interrupt encode failed {}", interrupt.status());
        break;
      }
      case EncodeTest::TEST_CONCURRENT_ENCODE: {
        XLOGF(ERR, "inject concurrent encode");
        auto buf = net::RDMABuf::allocate(dataLength * 2);
        auto iobuf = IOBuffer(buf);
        auto encode = createEncodeIO(chainId,
                                     blobId,
                                     buf.ptr(),
                                     dataLength * 2,
                                     &iobuf,
                                     encodingArgs,
                                     ecTableId,
                                     ecTableVersion,
                                     ecChainStart,
                                     nullptr);
        co_await batchEncode({&encode, 1}, {});
        XLOGF_IF(ERR, encode.failure(), "test concurrent encode failed {}", encode.status());
        break;
      }
      case EncodeTest::TEST_CORRUPT_BUFFER: {
        XLOGF(ERR, "inject buffer corruption");
        for (size_t i = 0; i < std::min<size_t>(16, dataLength); i++) {
          buffer.ptr()[i]++;
        }
        break;
      }
      default:
        break;
    }
    co_return;
  };
  auto curTestPoint = 0u;
  auto maxTestPoint = 5u;
  auto testAt = encodeTest == EncodeTest::TEST_CORRUPT_BUFFER ? 0 : folly::Random::rand32(maxTestPoint);
  auto runTest = [&]() -> CoTask<void> {
    XLOGF_IF(DFATAL, curTestPoint >= maxTestPoint, "BUG {} {}", curTestPoint, maxTestPoint);
    if (curTestPoint == testAt) {
      if (folly::Random::oneIn(2)) {
        co_await testAction();
      } else {
        XLOGF_IF(FATAL, !testExec_, "BUG");
        // co_invoke copies the closure into the coroutine so the detached run
        // does not reference the local `testAction` object.
        folly::coro::co_invoke(testAction).scheduleOn(testExec_).start();
        co_await folly::coro::sleep(std::chrono::microseconds(folly::Random::rand32(5000)));
      }
    }
    curTestPoint++;
    co_return;
  };
#endif

  // 在补零和编码之前固定原文校验和，供分片核对及最终元数据使用。
  auto checksum = ChecksumInfo::create(config_.chunk_checksum_type(), buffer.ptr(), dataLength);
  // 只有从副本读到非空载荷时才核对读回校验和，直接写的零长度探测不提供原文。
  if (crReadResult.dataResult && *crReadResult.dataResult->lengthInfo != 0 &&
      crReadResult.dataResult->checksum != checksum) {
    XLOGF(DFATAL, "{} != {}", crReadResult.dataResult->checksum, checksum);
    // 读回内容已不一致时立即报错，此时尚未安装允许副本回退的守卫。
    co_return makeError(StatusCode::kFoundBug, "checksum mismatch");
  }

  // Until dismissed, every failure exit reports a CR fallback to the caller: the attempt
  // leaves nothing durable on disk (the start batch is all-or-nothing and the GcChunk is
  // rolled back after local failures), so the caller may switch to a CR write
  // immediately. `fallbackReason` defaults to kWriteCR (meta absent) and is upgraded to
  // kWriteCRMetaExists at the encode-start exit that observes an existing blob meta. The
  // guard is dismissed right before the EC fragment writes, and on data-integrity
  // failures that must surface instead of being masked by a CR write.
  // 守卫生效时，直接写默认转入 writeCRImpl，允许它先试写副本。
  auto fallbackReason = EncodeFallback::kWriteCR;
  // 退出作用域时才写回回退建议，后续遇到不可回退的状态可撤销守卫。
  auto reportFallback = folly::makeGuard([fallback, &fallbackReason] {
    // 后台转换没有回退接收者，只将错误交回事务层。
    if (fallback) {
      // 直接写调用方据此决定是否进入副本写以及是否跳过试探写入。
      *fallback = fallbackReason;
    }
  });

#ifndef NDEBUG
  co_await runTest();
#endif

  // 种子为零时按链表中从起点循环选出的顺序放置各片。
  uint64_t shuffleSeed = 0;
  // 打乱链顺序后，读取和回收都要用相同的种子还原片序。
  if (config_.shuffle_ec_chains()) {
    // 排列覆盖数据片与校验片所在的整组链。
    auto total = encodingArgs.dataFragments + encodingArgs.parityFragments;
    // Unsupported group sizes and disabled rotations use a random safe seed.
    // 开启轮转时优先选择读路径可直接还原为循环移位的种子。
    if (config_.shuffle_ec_chains_rotation()) {
      // 只有当前组大小存在预计算表时才能取到轮转种子。
      if (auto rotationSeed = randomRotationShuffleSeed(total)) {
        // 保存所选偏移对应的种子，使同一布局在读写时得到一致片序。
        shuffleSeed = *rotationSeed;
      }
    }
    // 未启用轮转或表中缺少该组大小时仍需生成兼容种子。
    if (shuffleSeed == 0) {
      // 尝试寻找在受支持的洗牌实现下能产生相同排列的随机值。
      auto seed = find_safe_seed(total);
      // 用尽搜索次数仍无匹配值时不能发布可能被不同读端误解的布局。
      if (!seed) {
        // 此时尚未登记 GC，后台可等待重试，直接写仍可回退。
        co_return makeError(StorageClientCode::kTxnWaitAndRetry, "failed to find safe shuffle seed");
      }
      // 保存通过兼容性检查的种子，稍后据此排列分片链。
      shuffleSeed = *seed;
    }
  }

  // 构造待发布的布局，长度仅计原文，读取方据此剔除末尾填充。
  auto blobMeta = BlobMeta{.length = dataLength,
                           // 记录算法，确保解码时选取对应的纠删实例。
                           .encoding = encodingArgs.encodingType,
                           // 数据片数决定读端如何从原文长度推导片长。
                           .dataFragments = (uint8_t)encodingArgs.dataFragments,
                           // 校验片数与数据片数之和决定要解析的链数。
                           .parityFragments = (uint8_t)encodingArgs.parityFragments,
                           // 用链表标识定位存放分片的链集合。
                           .ecTableId = ecTableId,
                           // 固定链表版本，避免后续按新表误读旧片。
                           .ecTableVersion = ecTableVersion,
                           // 从该位置开始按表长取模，选出连续的一组链再重排。
                           .ecChainStart = ecChainStart,
                           // 保存补零前的整段校验和，供完整读取时验证。
                           .checksum = checksum,
                           // 将片序与本轮布局绑定，回收时也要按此种子找回原链。
                           .shuffleSeed = shuffleSeed,
                           // 每次尝试生成独立标签，把分片、回收记录和最终元数据关联到同一代。
                           .etag = Uuid::random().asString(),
                           // 尚无元数据写入应答，提交成功后才能填入版本信息。
                           .ioresult = std::nullopt};
  // 直接写重试时用这组标签比对 MetaChunk 的 etag 和 GcChunk 的 ecEtag，辨认已提交或未完成的尝试。
  context.encodeEtags.insert(blobMeta.etag);

  // 获取本轮布局解析与可用性预检共用的路由快照。
  auto routing = getCurrentRoutingInfo();
  // 用指定版本和起点还原片号到目标链的映射。
  auto ecChains = blobMeta.ecChains(routing);
  // 版本无效、链表缺失或链数不足时在登记 GC 前退出。
  CO_RETURN_ON_ERROR(ecChains);

  // 开启预检时先筛掉已知不可写的布局，实际发送时仍需处理路由变化。
  if (checkECChainsBeforeEncode) {
    // check availability on the chains just computed; resolving the chain table and
    // building the chain vector a second time would be pure waste
    // 每条分片链都必须通过检查，遇到第一条不可用链即停止。
    auto available = std::all_of(ecChains->begin(), ecChains->end(), [&](auto chain) {
      // 当前快照中链存在且至少有一个服务中的目标才算可用。
      return chainAvailable(*routing->raw(), chain);
    });
    // 任一片没有可用目标就不启动本轮分片写入。
    if (!available) {
      // 后台批量编码会将此错误转换为事务永久错误，直接写可依据守卫回退。
      co_return makeError(StorageClientCode::kChainUnavailable, "EC chain not available");
    }
  }

#ifndef NDEBUG
  co_await runTest();
#endif

  // start the encode: finish any leftover GC task, then insert our GcChunk while
  // asserting the blob meta does not exist
  XLOGF(DBG, "encodeWrite start...");
  // 登记时标记为尚未开始回收，初始 GC 标签与分片代次相同。
  auto gcInfo = GcInfo(blobMeta, false);
  // 清理旧任务并在元数据不存在的前提下登记本轮布局，成功后才投入本地编码。
  auto startResult = co_await encodeStart(context, chainId, blobId, crReadResult.gcInfo, gcInfo);
  // 启动失败时根据冲突类型决定是否允许直接写改走副本路径。
  if (!startResult) {
    // Conflicts keep the guard armed: a CR write is the right next step. A pre-existing
    // blob meta (kTxnWaitAndRetry) lets writeCRImpl skip its speculative write; a
    // foreign GcChunk (kChunkAlreadyExists) means the meta is absent, so keep the
    // default kWriteCR. Transient failures have an unknown outcome — the batch may have
    // landed despite the error — so dismiss and let the transaction-level retry re-read
    // and resume the encode instead of demoting the blob to CR.
    // 读取启动阶段的具体错误码，区分已知冲突和提交结果不明的失败。
    auto code = startResult.error().code();
    // 将等待重试视为已有元数据的提示，让副本写跳过试探步骤。
    if (code == StorageClientCode::kTxnWaitAndRetry) {
      // 仅调整退出时传给直接写调用方的提示，原错误仍会返回。
      fallbackReason = EncodeFallback::kWriteCRMetaExists;
    // 遇到记录已存在的冲突时保留默认回退，其他错误不能据此认定登记未生效。
    } else if (code != StorageClientCode::kChunkAlreadyExists) {
      // 登记可能已生效，保留调用方的 kRetry，若事务重试则先探测原链。
      reportFallback.dismiss();
    }
    // 保留启动错误，后台转换和直接写分别按各自策略处理。
    CO_RETURN_ERROR(startResult);
  }

#ifndef NDEBUG
  co_await runTest();
#endif

  // The expensive local work (parity buffer acquisition, EC encode, fragment CRC
  // verification) runs after the start batch on purpose: a conflicting blob fails the
  // cheap start RPC before any encoding effort is spent. `parityAlloc` must stay alive
  // until the fragments are transmitted by writeECFragments below.
  // 由当前协程持有池分配，确保异步分片写结束前空间不会被归还。
  std::unique_ptr<Allocation> parityAlloc;
  // 登记成功后才分配校验区、编码并核对原文，避免冲突请求白做这些工作。
  auto fragments = co_await prepareFragments(context, blobMeta, checksum, buffer, dataLength, parityAlloc);
  // 本地准备失败时还没有发送分片，尝试撤销刚写入的 GC 记录。
  if (!fragments) {
    // Our GcChunk is the only thing this attempt put on disk: roll it back
    // (best-effort) so the abandoned encode leaves no state behind.
    XLOGF(WARN, "Rollback GC chunk of {}@{} after local encode failure: {}", blobId, chainId, fragments.error());
    // 只删除标签仍属于本次尝试的记录，防止误删并发更新后的状态。
    auto remove = context.createRemoveUpdate(chainId, blobId, ChunkType::GcChunk, gcInfo.gcEtag);
    // 等待条件删除完成再返回原始失败，清理本身不会替换编码错误。
    co_await context.multiUpdate({&remove, 1});
    // 回滚失败只告警，残留记录可由后续回收处理，直接写能否回退仍取决于准备阶段的错误。
    XLOGF_IF(WARN, !remove.status(), "Failed to rollback GC chunk of {}@{}, err {}", blobId, chainId, remove.status());
    // 校验和变化说明原文不再可信，不能继续用这块内存写副本。
    if (fragments.error().code() == StorageClientCode::kChecksumMismatch) {
      // the buffer was modified during the encode: surface the error, a CR write would
      // silently persist torn data
      // 撤销退出时的回退通知，让调用方看到完整性错误。
      reportFallback.dismiss();
    }
    // 返回分片准备失败的直接原因，离开协程时自动归还已申请的池空间。
    CO_RETURN_ERROR(fragments);
  }

  // Fragments are about to be written: from here on the attempt has durable state and
  // failures follow the interrupt/retry protocol instead of the CR fallback.
  // 即将跨链写入，之后可能只有部分分片成功，禁止再按本地失败直接回退。
  reportFallback.dismiss();

#ifndef NDEBUG
  co_await runTest();
#endif

  // write EC
  XLOGF(DBG, "encodeImpl writeEC...");
  // 各链独立创建分片，批量返回后按片号检查状态和校验和，遇错不撤销其他链已写的片。
  auto writeFragments = co_await writeECFragments(context, chainId, blobId, blobMeta, *fragments);
  // 任一分片写入或校验失败都阻止发布元数据，已登记的 GC 信息留下供后续清理。
  if (!writeFragments) {
    // 分片位置已被占用时要重新判断当前布局，不能覆盖已存在的片。
    if (writeFragments.error().code() == StorageClientCode::kChunkAlreadyExists) {
      // 交给事务重新读取原链和遗留回收记录。
      co_return makeError(StorageClientCode::kTxnWaitAndRetry);
    }
    // 其他失败保留分片写路径的原始错误。
    CO_RETURN_ERROR(writeFragments);
  }

#ifndef NDEBUG
  co_await runTest();
#endif

  // remove data, write meta, remove GC
  {
    // 将原链上的副本删除、布局发布和回收记录删除组成同一个更新批次。
    std::vector<UpdateOp> updates;
    // 后台转换按读到的标签删除副本，整块直接写未预读或未发现副本时传空标签，不限制副本代次。
    updates.push_back(context.createRemoveUpdate(chainId,
                                                 blobId,
                                                 ChunkType::DataChunk,
                                                 crReadResult.dataResult ? crReadResult.dataResult->etag : ""));
    // 只允许新建元数据块，避免替换并发请求已经发布的布局。
    updates.push_back(context.createInlineWrite(chainId,
                                                blobId,
                                                ChunkType::MetaChunk,
                                                blobMeta,
                                                UpdateFlags::FailIfExists,
                                                "",
                                                blobMeta.etag));
    // 删除 GC 记录也要匹配登记时的标签，回收已接手时不能提交旧布局。
    updates.push_back(context.createRemoveUpdate(chainId, blobId, ChunkType::GcChunk, gcInfo.gcEtag));
    // 等待同链条件更新返回，分片写完本身还不足以确认布局发布。
    co_await context.multiUpdate({updates.begin(), updates.end()});

    // 副本标签变化、元数据已存在或 GC 标签变化，都表示本轮提交前提已被打破。
    if (updates[0].statusCode() == StorageClientCode::kChunkETagMismatch ||
        updates[1].statusCode() == StorageClientCode::kChunkAlreadyExists ||
        updates[2].statusCode() == StorageClientCode::kChunkETagMismatch) {
      // 将三种并发冲突统一计入编码中断次数。
      encode_interrput.addSample(1);
      // 直接写允许等待重试，后台转换则以事务永久错误结束本次尝试。
      auto errcode = retryOnInterrupt ? StorageClientCode::kTxnWaitAndRetry : StorageClientCode::kTxnPermanentError;
      // 报告中断而不使用同批其他操作被取消的状态。
      co_return makeError(errcode, "encode interrupted");
    }
    // 其余失败优先报告实际出错项，再考虑因同批失败而中止的状态。
    CO_RETURN_ON_ERROR(checkUpdateResults(updates));
    // createBlobIOResult reads the chunk versions from ioresult, which is unset on this
    // locally-built meta: fill it from the just-committed MetaChunk write.
    // 取第二项元数据写应答作为 Blob 提交版本和更新版本的来源。
    blobMeta.ioresult = updates[1].result;
    // 对外返回原文字节数及整段校验和，不把分片填充和冗余计入结果。
    co_return blobMeta.createBlobIOResult(blobMeta.length, blobMeta.checksum);
  }
}

// 从原链读取完整副本和遗留回收记录，按调用方策略决定是否执行后台转换。
CoTask<IOResult> StorageClientBlobImpl::encodeImpl(ExecutionContextWrapper &context, const EncodeIO &encode) {
  // 请求必须指向 Blob，才能按块类型分别读取数据和回收记录。
  if (!isBlobId(encode.chunkId)) {
    // 无效标识在访问存储前即被拒绝。
    co_return makeError(StorageClientCode::kInvalidArg, "chunkId is not blobId");
  }
  // 确认请求给出的整个可写区间都属于所持缓冲区。
  if (!encode.buffer || !encode.buffer->contains(encode.data, encode.length)) {
    // 缺少有效工作区时无法接收副本或原地切片。
    co_return makeError(StorageClientCode::kInvalidArg, "no buffer");
  }

  XLOGF(DBG, "encodeImpl readCR...");
  // read CR
  // 从零偏移按工作区容量读取副本，同时查询 GC 记录，此次不请求元数据块。
  auto crReadResult = co_await readCR(context,
                                      encode.chainId(),
                                      encode.chunkId,
                                      0,
                                      encode.length,
                                      encode.rdmabuf(),
                                      READ_DATA | READ_GC);
  // 存储失败或记录解析失败时不能据此断言副本不存在。
  CO_RETURN_ON_ERROR(crReadResult);
  // 原链没有数据块就没有待转换的副本，可能已删除或已完成转换。
  if (!crReadResult->dataResult) {
    // mark as success
    // 即使读到了 GcChunk 也在此返回零字节成功，EcTask 不会区分跳过和新完成的转换。
    co_return IOResult(0, ChunkVer{}, ChunkVer{});
  }
  // 本次读取掩码没有包含元数据，结果中不应出现该字段。
  XLOGF_IF(FATAL, crReadResult->blobMeta, "BUG");
  // 读回字节数必须等于块总长，否则编码只会覆盖副本前缀。
  if (*crReadResult->dataResult->lengthInfo != crReadResult->dataResult->chunkTotalLen) {
    // 工作区不足以接收整块时保留原副本并报告参数错误。
    co_return makeError(StatusCode::kInvalidArg, "no enough memory to encode");
  }

  // 用请求和实际读取结果调用选择策略，允许根据块信息放弃转换。
  auto encodingArgs = encode.encoding(encode, *crReadResult->dataResult);
  // 空选项表示调用方决定跳过当前 Blob。
  if (!encodingArgs) {
    // 策略跳过也以零字节成功结束，不登记本轮 GC。
    co_return IOResult(0, ChunkVer{}, ChunkVer{});
  }

  auto encodeTest = EncodeTest::NOOP;
#ifndef NDEBUG
  encodeTest = encode.testAction;
#endif

  // 后台转换不接收副本回退提示，false 只把最终提交的三类冲突标为永久错误，写片遇到已有块仍可重试。
  co_return co_await encodeWrite(context,
                                 encode.chainId(),
                                 encode.chunkId,
                                 *crReadResult,
                                 *encodingArgs,
                                 encode.ecTableId,
                                 encode.ecTableVersion,
                                 encode.ecChainStart,
                                 encode.rdmabuf(),
                                 *crReadResult->dataResult->lengthInfo,
                                 false,  // retryOnInterrupt
                                 encodeTest,
                                 nullptr);  // fallback
}

// 等待整批后台转换事务结束，具体处理结果保存在各 EncodeIO 中。
CoTryTask<void> StorageClientBlobImpl::batchEncode(std::span<EncodeIO> encodeIOs,
                                                   const flat::UserInfo &userInfo,
                                                   const txn::TransactionOptions &options,
                                                   std::vector<EncodeIO *> *failedIOs) {
  // 任一工作区缺失、越界或重叠都会使整批报参数错误，全部通过后才逐项建立事务。
  co_await startTransactions(MethodType::batchEncode,
                             encodeIOs,
                             &StorageClientBlobImpl::encodeImpl,
                             userInfo,
                             options,
                             validateDataRange,
                             failedIOs);
  // 批次完成后仍需像 EcTask 一样逐项检查失败状态，再通知任务完成。
  co_return Void{};
}

}  // namespace hf3fs::storage::client::blob
