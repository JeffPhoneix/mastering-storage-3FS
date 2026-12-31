#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <folly/container/Enumerate.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/Metrics.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/storage/Common.h"
#include "fmt/format.h"

namespace hf3fs::storage::client::blob {

// 在恢复出的旧前后缀之间填入新数据，分别给出本次载荷和完整写回区的校验值。
static Result<ChecksumInfo> copyDataAndGetCRC(const WriteIO &write,
                                              const BlobMeta &blobMeta,
                                              net::RDMABuf buffer,
                                              const ChecksumInfo checksum1,
                                              const ChecksumInfo checksum2,
                                              ChecksumInfo &writeChecksum) {
  // read part1
  // 从未被覆盖的旧前缀开始累计，写入起点超出旧长度时前缀止于旧末尾。
  auto checksum = checksum1;
#ifndef NDEBUG
  {
    // 调试时直接扫描保留的前缀，与分片读取阶段汇总的校验值对照。
    auto actual =
        ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)buffer.ptr(), std::min(blobMeta.length, write.offset));
    // 两种计算不一致意味着后续不能依赖这段前缀的校验值。
    XLOGF_IF(FATAL, actual != checksum, "{} != {}", actual, checksum);
  }
#endif
  // optional zero
  // 起点越过旧末尾时，中间的空洞也属于写回内容。
  if (write.offset > blobMeta.length) {
    // 只补旧长度到写入起点之间缺少的字节。
    auto zeroBytes = write.offset - blobMeta.length;
    // 从旧内容的第一个未占用字节开始补零。
    auto ptr = buffer.ptr() + blobMeta.length;
    // 显式覆盖内存池中的空洞，避免把残留数据暴露给读者。
    memset(ptr, 0, zeroBytes);
    // 把零段按实际字节数接到旧前缀的 CRC32C 之后。
    auto result = checksum.combine(ChecksumInfo::create(ChecksumType::CRC32C, ptr, zeroBytes), zeroBytes);
    // 拼接失败时累计值还不能代表写入起点前的全部内容。
    if (!result) {
      XLOGF(DFATAL, "Failed to combine checksum, error {}", result.error());
      // 将失败交给写回流程，阻止提交错误校验值。
      RETURN_ERROR(result);
    }
  }
#ifndef NDEBUG
  {
    // 调试时重新计算包含空洞在内的完整前缀。
    auto actual = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)buffer.ptr(), write.offset);
    // 核对补零后累计校验与实际字节是否一致。
    XLOGF_IF(FATAL, actual != checksum, "{} != {}", actual, checksum);
  }
#endif

  // 普通零长度写已在上层返回，此处必须有新数据可拼入。
  XLOGF_IF(FATAL, write.length == 0, "BUG");
  // 按逻辑块内的字节偏移定位新载荷，前缀保持不变。
  auto ptr = buffer.ptr() + write.offset;
  // 将调用方的写入内容复制到恢复缓冲区预留的覆盖范围。
  memcpy(ptr, write.data, write.length);
  // 单独回填本次载荷的校验值，供原写请求使用。
  writeChecksum = ChecksumInfo::create(ChecksumType::CRC32C, ptr, write.length);
  // 累计值此时应覆盖从块首到本次写入末尾的所有字节。
  auto result = checksum.combine(writeChecksum, write.length);
  // 新数据校验无法接到前缀时不能再拼接旧尾部。
  if (!result) {
    XLOGF(DFATAL, "Failed to combine checksum, error {}", result.error());
    // 让调用方放弃本轮已修改的临时缓冲区。
    RETURN_ERROR(result);
  }

#ifndef NDEBUG
  {
    // 调试时扫描至写入末尾，单独验证覆盖段的拼接。
    auto actual = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)buffer.ptr(), write.offset + write.length);
    // 在加入旧尾部前定位前缀或新载荷的校验偏差。
    XLOGF_IF(FATAL, actual != checksum, "{} != {}", actual, checksum);
  }
#endif

  // optional read part2
  // 写入终点严格早于旧末尾时，后面还有未被覆盖的旧内容。
  if (write.length && write.offset + write.length < blobMeta.length) {
    // 只追加保留尾部的校验值，长度从写入终点算到旧末尾。
    auto result = checksum.combine(checksum2, blobMeta.length - (write.offset + write.length));
    // 尾部拼接失败时不能把前半段的校验误作整块校验。
    if (!result) {
      XLOGF(DFATAL, "Failed to combine checksum, error {}", result.error());
      // 将尾部校验错误返回给复制链写回流程。
      RETURN_ERROR(result);
    }
  }

#ifndef NDEBUG
  {
    // 调试时直接扫描最终缓冲区，覆盖前缀、空洞、新数据和可选尾部。
    auto actual = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)buffer.ptr(), buffer.size());
    // 用完整重算结果检验分段合并是否遗漏或重复计算字节。
    XLOGF_IF(FATAL,
             actual != checksum,
             "{} != {}, {}, {}, {}, {}",
             actual,
             checksum,
             write.offset,
             write.length,
             blobMeta.length,
             buffer.size());
  }
#endif

  // 返回完整写回内容的校验值，载荷校验已通过引用单独输出。
  return checksum;
}

// 校验单个逻辑块写请求，再按创建语义、覆盖范围和配置选择复制或直接编码。
CoTask<IOResult> StorageClientBlobImpl::writeImpl(ExecutionContextWrapper &context, const WriteIO &write) {
  // 只有数据键前缀可作为逻辑块号，内部键不能由调用者直接写入。
  if (!isBlobId(write.chunkId)) {
    // 在派生元数据和分片键之前返回参数错误。
    co_return makeError(StorageClientCode::kInvalidArg, "chunkId is not blobId");
  }
  // 写请求必须提供覆盖整个源字节区间的缓冲区。
  if (!write.buffer || !write.buffer->contains(write.data, write.length)) {
    // 缺少缓冲区或源区间越界时不发起传输。
    co_return makeError(StorageClientCode::kInvalidArg, "no buffer");
  }
  // 仅允许整体替换和排他创建两种标志及其组合。
  if ((write.flags & ~(UpdateFlags::PutChunk | UpdateFlags::FailIfExists)) != UpdateFlags{}) {
    // 拒绝无法在两种存储表示间保持一致的其他更新语义。
    co_return makeError(StorageClientCode::kInvalidArg,
                        fmt::format("unsupported update flags for blob write: {}", (int)write.flags));
  }
  // Blob etags are managed internally (e.g. the FailIfExists retry recognition relies on
  // the tag being exclusively ours); reject caller-supplied etags instead of silently
  // ignoring them.
  // 内部标签用于识别重试和约束版本切换，调用方不能指定任一端的标签。
  if (!write.expectedTag.empty() || !write.desiredTag.empty()) {
    // 对自定义标签明确报错，避免调用方误认为条件已生效。
    co_return makeError(StorageClientCode::kInvalidArg, "custom etags are not supported for blob write");
  }

  // FailIfExists must observe the DataChunk: the direct-EC encode path only asserts the
  // MetaChunk is absent and would silently replace existing CR data, so creates always
  // take the CR path whose speculative batch checks both chunk types atomically.
  // 排他创建必须同时检查数据块和元数据块，不能走只检查元数据的直接编码。
  auto isCreate = (write.flags & UpdateFlags::FailIfExists) != UpdateFlags{};
  // 只有从零开始且恰好写满声明容量才算整块覆盖。
  auto fullWrite = write.offset == 0 && write.length == write.chunkSize;
  // 非排他整块写还需开启直接编码并达到配置的字节门槛。
  if (!isCreate && fullWrite && config_.direct_write_ec() && write.length >= config_.direct_wirte_ec_threshould()) {
    // 直接编码路径会继续核对分片布局和链可用性。
    co_return co_await directWriteECImpl(context, write);
  } else {
    // 局部写、排他创建或未达到门槛时先尝试复制链更新。
    co_return co_await writeCRImpl(context, write);
  }
}

// 为整块覆盖选择纠删码布局，并在重试时识别本事务已提交或中断的编码。
CoTask<IOResult> StorageClientBlobImpl::directWriteECImpl(ExecutionContextWrapper &context, const WriteIO &write) {
  // 直接编码不合并旧内容，入口必须保证覆盖整个块。
  XLOGF_IF(FATAL, write.offset != 0 || write.length != write.chunkSize, "BUG");
  // 持有本轮映射快照，使后面跨协程等待引用的布局仍有效。
  auto mapping = crEcMapping_.load();
  // 尚无复制链到纠删码链的映射时不能选定分片位置。
  if (!mapping) {
    // 用原写请求改走复制链，无需等待映射刷新。
    co_return co_await writeCRImpl(context, write);
  }
  // 按请求所属的复制链查找对应编码参数和链表区间。
  auto iter = mapping->chainsMapping.find(write.chainId());
  // 已有映射表也可能未覆盖当前复制链。
  if (iter == mapping->chainsMapping.end()) {
    // 缺少该链的布局时保留正常复制写能力。
    co_return co_await writeCRImpl(context, write);
  }

  // 后续编码使用同一条映射记录中的参数和版本。
  auto &ec = iter->second;
  // 按数据片数向上取整得到每片字节数，校验片不参与分摊。
  auto fragmentLength = ALIGN_UPPER(write.length, ec.encodingArgs.dataFragments) / ec.encodingArgs.dataFragments;
  // 直接路径要求写入长度能被所算片长整除。
  if (write.length % fragmentLength != 0) {
    // 末段不足一片时交给复制链写入。
    co_return co_await writeCRImpl(context, write);
  }

  // 取得当前路由，检查映射列出的目标链能否提供服务。
  auto routing = getCurrentRoutingInfo();
  // 逐链检查，遇到第一条不可用链即停止预检。
  auto ecChainsAvailable = std::all_of(ec.chains.begin(), ec.chains.end(), [&](auto chain) {
    // 链必须存在且至少有一个目标处于 SERVING 状态。
    return chainAvailable(*routing->raw(), chain);
  });
  // 任一目标链不可用都会阻止本轮直接编码。
  if (!ecChainsAvailable) {
    // 在写入任何分片前改走复制链。
    co_return co_await writeCRImpl(context, write);
  }

  // 默认不在编码过程中插入调试动作。
  auto testAction = EncodeTest::NOOP;
#ifndef NDEBUG
  testAction = (EncodeTest)write.testAction;
#endif

  // Optimistic fast path: assume no blob meta / gc info exists and encode directly,
  // skipping the readCR probe. Existing CR data does not need a check: a direct EC
  // write is always a full-chunk write, so the commit batch simply overwrites the blob
  // by removing whatever DataChunk exists. Conflicts surface from the insert-only
  // semantics of the encode-start batch (assert MetaChunk absent + insert GcChunk):
  //  - CR fallback (EncodeFallback::kWriteCR / kWriteCRMetaExists): nothing of this
  //    attempt is left on disk — switch to a CR write immediately, no read and no retry
  //    backoff needed (the MetaExists variant lets writeCRImpl skip its speculative
  //    write; writeCRImpl handles an existing MetaChunk itself);
  //  - kRetry returns to the transaction-level retry, whose next round goes read-first
  //    (encodeEtags non-empty): it cleans up and resumes an attempt interrupted after
  //    the start batch (own GcChunk/fragments on disk) and detects an own blob meta that
  //    committed despite a reported transient error.
  // 只有开启乐观模式且本事务尚无编码标签时才跳过复制链预读。
  if (config_.direct_write_ec_optimistic() && context.encodeEtags.empty()) {
    // 未读 DataChunk 就没有旧标签，encodeWrite 提交整块覆盖时会用空期望标签删除数据块。
    auto emptyCRState = CRReadResult{};
    // 默认让事务层处理失败，只有编码方明确允许时才能立即改写复制链。
    auto fallback = EncodeFallback::kRetry;
    // 借用整块源缓冲区启动编码，要求中断可重试并接收安全回退原因。
    auto result = co_await encodeWrite(context,
                                       write.chainId(),
                                       write.chunkId,
                                       emptyCRState,
                                       ec.encodingArgs,
                                       ec.ecTableId,
                                       ec.ecTableVersion,
                                       ec.ecChainStart,
                                       write.rdmabuf(),
                                       write.length,
                                       true,  // retryOnInterrupt
                                       testAction,
                                       &fallback);
    // 长度结果有效表示编码提交已成功，可以统计本次直接写。
    if (result.lengthInfo) {
      // 成功块数只计入已确认提交的编码。
      direct_write_ec_blobs.addSample(1);
      // 按逻辑写入量计字节，不把冗余校验片计入载荷。
      direct_write_ec_bytes.addSample(write.length);
      // 保留提交元数据时得到的版本和整块校验值。
      co_return result;
    }
    // 编码方确认可以切换路径时，本轮无需等待事务退避。
    if (fallback != EncodeFallback::kRetry) {
      // Nothing of the attempt is left on disk: switch to a CR write right away, hinting
      // whether the blob meta already exists so writeCRImpl can skip its speculative write.
      // 这里也统计本地编码准备失败后的回退，即使撤销 GcChunk 失败也可能走到这里。
      direct_write_ec_conflicts.addSample(1, context.requestTagSet);
      // 仅在明确发现元数据时提示跳过注定失败的复制链试写。
      co_return co_await writeCRImpl(context, write, {.metaExists = fallback == EncodeFallback::kWriteCRMetaExists});
    }
    // 仍需事务层处理时，从长度结果中提取原始失败码。
    auto code = result.lengthInfo.error().code();
    // 只把块已存在和需要等待重试的错误计作此处的编码冲突。
    if (code == StorageClientCode::kChunkAlreadyExists || code == StorageClientCode::kTxnWaitAndRetry) {
      // 按请求标签统计需要交还事务层的冲突。
      direct_write_ec_conflicts.addSample(1, context.requestTagSet);
    }
    // 分片开始写入后不再就地回退，若事务获准重试且仍走直接编码，就凭保留的标签复查原链。
    co_return result;
  }

  // 零长度探测数据块并读取元数据和回收记录，判断上一轮是否已提交。
  auto crReadResult =
      co_await readCR(context, write.chainId(), write.chunkId, 0, 0, net::RDMABuf{}, READ_DATA | READ_META | READ_GC);
  // 探测失败时不能凭空假定没有历史编码。
  CO_RETURN_ON_ERROR(crReadResult);

  // 元数据存在说明当前逻辑内容已通过纠删码布局发布。
  if (crReadResult->blobMeta) {
    // If we wrote this blobMeta in the current transaction context, the previous encodeWrite
    // attempt succeeded on disk despite returning a transient error (e.g., fault-injected timeout).
    // Return success instead of falling back to writeCRImpl which would demote the EC blob to CR.
    // 命中本事务曾使用的标签说明先前编码已提交，只是当时未收到成功结果。
    if (context.encodeEtags.contains(crReadResult->blobMeta->etag)) {
      // 用已发布的长度和校验恢复成功应答，避免重复覆盖。
      co_return crReadResult->blobMeta->createBlobIOResult(crReadResult->blobMeta->length,
                                                           crReadResult->blobMeta->checksum);
    }
    // We already have the meta content: let writeCRImpl skip both the doomed
    // speculative CR write and the readCR(META) reload.
    // 其他版本交给复制写路径处理，借用本次读到的元数据直到调用返回。
    co_return co_await writeCRImpl(context, write, {.blobMeta = &*crReadResult->blobMeta});
  }
  // 不属于本事务的回收记录可能关联其他编码，不能当成本次中断继续处理。
  if (crReadResult->gcInfo && !context.encodeEtags.contains(crReadResult->gcInfo->ecEtag)) {
    // 转向复制链写入，由同链条件更新重新判断当前表示。
    co_return co_await writeCRImpl(context, write);
  }
  // 只有探测到数据块时才有旧长度可供核对。
  if (crReadResult->dataResult) {
    // 旧数据比整块写还长时，按当前容量覆盖会意外丢掉尾部。
    if (crReadResult->dataResult->chunkTotalLen > write.length) {
      XLOGF(DFATAL,
            "chan {}, blob {}, orig cr data {}, write length {}, chunk size {}",
            write.chainId(),
            write.chunkId,
            *crReadResult->dataResult,
            write.length,
            write.chunkSize);
      // 将块容量不一致作为内部错误返回，停止编码。
      co_return makeError(StorageClientCode::kFoundBug, "chunk size changed");
    }
  }

  // 读后编码仍由被调方明确指出能否直接回退。
  auto fallback = EncodeFallback::kRetry;
  // 提交时沿用读到的数据块标签，若还有本事务的回收记录则在登记新布局前先清旧片。
  auto result = co_await encodeWrite(context,
                                     write.chainId(),
                                     write.chunkId,
                                     *crReadResult,
                                     ec.encodingArgs,
                                     ec.ecTableId,
                                     ec.ecTableVersion,
                                     ec.ecChainStart,
                                     write.rdmabuf(),
                                     write.length,
                                     true,  // retryOnInterrupt
                                     testAction,
                                     &fallback);
  // 只对本轮实际成功的编码累计直接写指标。
  if (result.lengthInfo) {
    // 以逻辑块为单位统计读后编码成功次数。
    direct_write_ec_blobs.addSample(1);
    // 记录原始载荷大小，排除重试和分片冗余。
    direct_write_ec_bytes.addSample(write.length);
  // 读后也可能发生竞争，只有明确允许回退时才在本轮继续复制写。
  } else if (fallback != EncodeFallback::kRetry) {
    // Nothing of the attempt is left on disk: switch to a CR write right away, hinting
    // whether the blob meta already exists so writeCRImpl can skip its speculative write.
    // 与乐观路径一样，凡是立即回退的尝试都计入冲突指标。
    direct_write_ec_conflicts.addSample(1, context.requestTagSet);
    // 传递元数据存在提示，避免重复尝试与已知状态冲突的更新。
    co_return co_await writeCRImpl(context, write, {.metaExists = fallback == EncodeFallback::kWriteCRMetaExists});
  }
  // 成功或需要外层处理的错误均保留编码方原始结果。
  co_return result;
}

// 优先在复制链原子写入，若旧内容由分片承载则按写入语义恢复并切换表示。
CoTask<IOResult> StorageClientBlobImpl::writeCRImpl(ExecutionContextWrapper &context,
                                                    const WriteIO &write,
                                                    WriteCRHint hint) {
  // 存在性提示和完整元数据都足以跳过复制链试写，只有后者能省掉重读。
  auto metaKnownExists = hint.metaExists || hint.blobMeta != nullptr;
  // Put semantics: the blob content is fully determined by this write — [0, offset) is
  // zero-filled, old data is neither read nor merged, and the blob may shrink.
  // 整体替换会丢弃旧尾部，偏移之前的字节由服务端补零。
  const auto isPut = (write.flags & UpdateFlags::PutChunk) != UpdateFlags{};
  // Create semantics (FailIfExists): the write succeeds only if the blob does not exist,
  // i.e. neither a DataChunk (CR state) nor a MetaChunk (EC state) is present. Conflicts
  // surface as kBlobAlreadyExists — kChunkAlreadyExists is reserved for internal
  // conflicts and would be remapped to a retryable error by toTransactionError.
  // 排他创建遇到其他版本时返回 kBlobAlreadyExists，事务层默认不重试这个业务错误。
  const auto isCreate = (write.flags & UpdateFlags::FailIfExists) != UpdateFlags{};

  // 已知元数据存在就足以判定排他创建失败。
  if (isCreate && metaKnownExists) {
    // 返回逻辑块已存在，避免被事务层按内部块冲突重试。
    co_return makeError(StorageClientCode::kBlobAlreadyExists,
                        fmt::format("blob {}@{} already exists", write.chunkId, write.chainId()));
  }

  // The DataChunk etag of a create must be stable across transaction retries so a retry
  // can recognize its own earlier write (see ExecutionContextWrapper::createEtag).
  // Caller-supplied etags are rejected in writeImpl, so an etag match on
  // kChunkAlreadyExists can only mean an earlier attempt of this transaction.
  // 本地标签仅在排他创建时从事务上下文取得。
  ETag createTag;
  // 普通覆盖无需识别先前的排他创建尝试。
  if (isCreate) {
    // 仅在本事务首次创建时分配标签，重试必须保留原值。
    if (context.createEtag.empty()) {
      // 将随机标签存入跨轮复用的上下文，便于确认丢失应答的写入。
      context.createEtag = Uuid::random().asString();
    }
    // 本轮提交和冲突核对必须使用同一个创建标签。
    createTag = context.createEtag;
  }

  // Speculative CR write: only worth attempting when we don't already know a MetaChunk
  // exists. When the caller has seen the meta, the CheckNotExists(Meta) below would
  // abort the batch anyway, so skip straight to the restore-from-EC path.
  // 尚未看到元数据时，先尝试一次无需预读的复制链更新。
  if (!metaKnownExists) {
    // 两个固定槽位依次保存数据写入和元数据不存在检查。
    std::vector<UpdateOp> updates{};
    // write CR data
    // 传入原始偏移和载荷，排他创建复用事务标签，普通写则生成新版本。
    updates.push_back(context.createWriteUpdate(write.chainId(),
                                                write.chunkId,
                                                ChunkType::DataChunk,
                                                write.offset,
                                                write.length,
                                                write.chunkSize,
                                                write.data,
                                                write.buffer,
                                                write.flags & (UpdateFlags::PutChunk | UpdateFlags::FailIfExists),
                                                "",
                                                isCreate ? createTag : ETag(Uuid::random().asString()),
                                                std::nullopt));
    // 同批断言元数据不存在，避免在已发布的纠删码内容旁另建数据块。
    updates.push_back(context.createCheckNotExists(write.chainId(), write.chunkId, ChunkType::MetaChunk));

    // 等待同链原子更新，两项中任一条件失败都会中止整批。
    co_await context.multiUpdate({updates.begin(), updates.end()});

    // 只有第二项明确报元数据存在才需要进入分片恢复路径。
    if (updates[1].statusCode() != StorageClientCode::kChunkAlreadyExists) {
      // 排他创建遇到已有数据块时，还需区分自己重试与其他写入者。
      if (isCreate && updates[0].statusCode() == StorageClientCode::kChunkAlreadyExists) {
        // A DataChunk already exists. The server returns its etag with the error: if it
        // carries our create tag, an earlier attempt of this transaction succeeded but
        // the response was lost — report success instead of a spurious conflict.
        // 服务端返回的现有标签与本事务相同，说明之前的创建已经生效。
        if (updates[0].result.etag == createTag) {
          // 重新计算原载荷校验，补齐本轮冲突响应未提供的输入信息。
          write.checksum = ChecksumInfo::create(ChecksumType::CRC32C, write.data, write.length);
          // 沿用现有数据块的返回信息，仅修正本次创建的完成状态。
          auto result = updates[0].result;
          // 只把长度改为请求字节数，其余字段来自本轮冲突响应，未重读原创建应答。
          result.lengthInfo = write.length;
          // 直接报告成功，避免再次修改已创建的数据。
          co_return result;
        }
        // 不同标签代表其他版本，向调用方报告排他创建冲突。
        co_return makeError(StorageClientCode::kBlobAlreadyExists,
                            fmt::format("blob {}@{} already exists", write.chunkId, write.chainId()));
      }
      // 将底层写操作计算的载荷校验回填给原请求。
      write.checksum = updates[0].checksum;
      // 第一项携带实际写入结果，交给事务层记录或处理错误。
      co_return updates[0].result;
    }

    // 排他创建从不发布元数据，因此这里的冲突无法归因于自身重试。
    if (isCreate) {
      // MetaChunk exists — the blob exists in EC state. Our create never writes a
      // MetaChunk, so this cannot be a leftover of an earlier attempt.
      // 拒绝覆盖已编码的逻辑块，保持原分片不变。
      co_return makeError(StorageClientCode::kBlobAlreadyExists,
                          fmt::format("blob {}@{} already exists", write.chunkId, write.chainId()));
    }
  }

  // restore from EC and write CR
  // 本实例只按块号登记恢复写，重复登记返回 kTxnFastRetry，截断和删除不经过此处。
  // 分片锁只保护集合的插入和移除，协程等待期间保留登记，返回时由守卫注销。
  LOCK_BLOB(write.chunkId);
  // 统计进入纠删码内容恢复路径的写入尝试。
  num_write_ec.addSample(1, context.requestTagSet);

  // Reuse the caller's meta when provided, otherwise read it. A hinted meta may be
  // stale (concurrent change after the caller's read); the etag-conditional MetaChunk
  // removal in writeCRAndRemoveEC turns any staleness into a retry, so this is safe.
  // 本协程持有元数据副本，后续异步读片和条件删除使用同一版本。
  std::optional<BlobMeta> blobMetaStorage;
  // 调用方已取得完整元数据时可省去一次复制链读取。
  if (hint.blobMeta) {
    // 复制借来的快照，若期间换代则由提交时的标签检查发现。
    blobMetaStorage = *hint.blobMeta;
  } else {
    // read meta
    // 试写发现元数据或上游只传了存在性提示时，都要读出布局、长度和标签。
    auto crReadResult = co_await readCR(context, write.chainId(), write.chunkId, 0, 0, net::RDMABuf{}, READ_META);
    // 无法读出可信布局时停止恢复，退出时释放本地登记。
    CO_RETURN_ON_ERROR(crReadResult);
    // 试写冲突到重读之间，其他请求可能已经移除了元数据。
    if (!crReadResult->blobMeta) {
      XLOGF(ERR, "Blob meta of {}@{} is removed, need retry", write.chunkId, write.chainId());
      // 返回等待重试，让下一轮重新选择数据表示。
      co_return makeError(StorageClientCode::kTxnWaitAndRetry);
    }
    // 接管读取结果，使元数据在局部分支结束后仍有效。
    blobMetaStorage = std::move(crReadResult->blobMeta);
  }
  // 后续长度计算和条件更新共用同一份旧内容描述。
  const auto &blobMeta = *blobMetaStorage;

  // 普通空写保持旧内容，整体替换即使载荷为空也可能改变长度。
  if (write.length == 0 && !isPut) {
    // Nothing changes: report the unchanged blob content's checksum, per the write-result
    // contract (checksum of the entire content after the write).
    // 返回零个写入字节并保留旧内容的完整校验值和版本。
    co_return blobMeta.createBlobIOResult(0, blobMeta.checksum);
  }

  // 写回视图将借用原载荷或指向分片恢复得到的连续内存。
  auto buffer = net::RDMABuf{};
  // 这里累计的是发送给复制链的缓冲区校验，可能与原载荷校验不同。
  auto checksum = ChecksumInfo{};
  // 整体替换以写入终点为新长度，普通覆盖还须保留更长的旧尾部。
  auto newLength = isPut ? write.offset + write.length : std::max(write.offset + write.length, blobMeta.length);
  // When readEC allocates buffers (rmdabuf was empty), we move the Allocation
  // out of ECReadResult to keep it alive past the else block — `buffer` aliases
  // into it and is used by writeCRAndRemoveEC below.
  // 让恢复缓冲区的所有者跨过分支和异步写回，避免视图提前失效。
  std::unique_ptr<Allocation> readAlloc;
  // For put, the old blob content is irrelevant: skip the EC read entirely and let the
  // server zero-fill [0, offset). `checksum` here only guards the transferred buffer
  // (the server verifies it against the received payload); the checksum reported in the
  // result comes from the server and covers the full chunk content including the prefix.
  // 整体替换或从零覆盖全部旧字节时无需恢复任何分片。
  if (isPut || (write.offset == 0 && write.length >= blobMeta.length)) {
    // skip read
    // 直接借用调用方载荷，非零前缀交由整体替换语义补齐。
    buffer = write.rdmabuf();
    // 校验仅覆盖实际传输的字节，服务端另行返回完整内容校验。
    checksum = ChecksumInfo::create(ChecksumType::CRC32C, write.data, write.length);
    // 此路径传输区就是用户载荷，两者共用校验值。
    write.checksum = checksum;
  } else {
    // 指标按旧对象全长计字节，包含即将覆盖的区间，不能据此推算分片传输量。
    write_ec_read_bytes.addSample(blobMeta.length, context.requestTagSet);
    // rdmabuf is empty, so readEC allocates DMA-pool buffers and sets `buffer`
    // to alias into them. We move ECReadResult::alloc to readAlloc below to
    // keep the backing memory alive past this else block (used by writeCRAndRemoveEC).
    // 指定新载荷将覆盖的区间，让读取端恢复其余字节并预留写入空间。
    auto ecReadResult = co_await readEC(context,
                                        write.chainId(),
                                        write.chunkId,
                                        blobMeta,
                                        0,
                                        blobMeta.length,
                                        write.offset,
                                        write.length,
                                        buffer);
    // 读片或重建失败时不能用不完整的数据替换旧表示。
    CO_RETURN_ON_ERROR(ecReadResult);
    // Take ownership of the allocated read buffers: `buffer` aliases into them,
    // and writeCRAndRemoveEC below uses buffer.first(newLength). readAlloc scoped
    // outside the if/else keeps the backing memory alive until we return.
    // 将内存所有权移出临时读结果，后续拼接和写回继续借用该空间。
    readAlloc = std::move(ecReadResult->alloc);
    // 空视图发起的恢复必须返回对应的分配对象。
    XLOGF_IF(FATAL, !readAlloc, "expected alloc: rdmabuf was empty");

    // 在保留区之间插入载荷，输出整段校验并单独回填用户载荷校验。
    auto crc =
        copyDataAndGetCRC(write, blobMeta, buffer, ecReadResult->checksum1, ecReadResult->checksum2, write.checksum);
    // 校验拼接失败时直接退出，不提交表示转换。
    CO_RETURN_ON_ERROR(crc);
    // 将拼接后的完整内容校验交给复制链验证。
    checksum = *crc;
  }

  // 整体替换只发送载荷并保留偏移，普通恢复从零发送合并后的完整内容。
  auto result = co_await writeCRAndRemoveEC(context,
                                            write.chainId(),
                                            write.chunkId,
                                            write.chunkSize,
                                            buffer.first(isPut ? write.length : newLength),
                                            checksum,
                                            blobMeta,
                                            /*offset=*/isPut ? write.offset : 0,
                                            /*extraFlags=*/isPut ? UpdateFlags::PutChunk : UpdateFlags{});
  // 转换失败时保留原错误，不能用请求长度伪造成功。
  CO_RETURN_ON_ERROR(result.lengthInfo);

  // Report the payload length (the server reports the length of the rewritten chunk),
  // but keep the server-returned checksum: like StorageClientImpl, a write result
  // carries the checksum of the entire chunk content after the write.
  // 上层按本次载荷累计写入量，不能把恢复的旧字节算作新写入。
  result.lengthInfo = write.length;
  // 保留服务端返回的整块校验、总长度和版本信息。
  co_return result;
}

// 为批量写入逐项启动事务，等待各项完成并按需收集失败指针。
CoTryTask<void> StorageClientBlobImpl::batchWrite(std::span<WriteIO> writeIOs,
                                                  const flat::UserInfo &userInfo,
                                                  const WriteOptions &options,
                                                  std::vector<WriteIO *> *failedIOs) {
  // 先校验整批源区间，空指针、越界或相互重叠会使整批请求在调度前失败。
  co_await startTransactions(MethodType::batchWrite,
                             writeIOs,
                             &StorageClientBlobImpl::writeImpl,
                             userInfo,
                             options,
                             validateDataRange,
                             failedIOs);
  // 返回时各项重试已结束，PutSession::writeImpl 若从 lengthInfo 发现失败，会关闭会话并清理本代数据。
  co_return Void{};
}

// 单写复用批量写的校验、重试和结果回填规则。
CoTryTask<void> StorageClientBlobImpl::write(WriteIO &writeIO,
                                             const flat::UserInfo &userInfo,
                                             const WriteOptions &options) {
  // 以单元素视图借用原请求，调用方从该对象读取最终结果。
  return batchWrite({&writeIO, 1}, userInfo, options);
}

}  // namespace hf3fs::storage::client::blob
