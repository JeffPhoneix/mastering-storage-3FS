#include <algorithm>
#include <cstring>
#include <folly/Math.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <span>
#include <vector>

#include "client/blobdir/Internal.h"
#include "client/blobdir/MutationGuard.h"
#include "client/blobdir/PutSession.h"
#include "client/storage/StorageClientImpl.h"
#include "common/monitor/Recorder.h"

// The write side of BlobDirectory: the put path (beginPut / PutSession) and
// its chunk-granular primitives (putDataChunk, extendChunks, putIndexRecord). Committed
// data is never touched. Writers remove their markers after confirmed success;
// data/index deletions live in Remove.cc.

namespace hf3fs::blobdir {
namespace {

// Protocol-health signals of the commit point:
// - cas_conflict: one conflicted index attempt — another
//   writer rebound the name between our CAS arm and the write; same-name churn rate.
// - lost_response: a conflict that turned out to be the echo of our own earlier attempt
//   landing with a lost response — committed idempotently; tracks storage-path retries.
// - uncertain: a commit sealed with unknown outcome (the scene left for the scrub
//   set-diff) — together with cleanup_failed the upper bound on garbage generation.
monitor::CountRecorder commitCasConflict{"blob_dir.commit.cas_conflict"};
monitor::CountRecorder commitLostResponse{"blob_dir.commit.lost_response"};
monitor::CountRecorder commitUncertain{"blob_dir.commit.uncertain"};
monitor::CountRecorder commitSuperseded{"blob_dir.commit.superseded"};

// Committed blob sizes, sampled on Published only.
monitor::DistributionRecorder commitBlobSize{"blob_dir.commit.blob_size"};

}  // namespace

// 创建会话前检查写入条件和布局，解析索引地址时不读取名称当前指向的代。
CoTryTask<BlobDirectory::PutSession> BlobDirectory::beginPut(const flat::UserInfo &userInfo,
                                                             meta::InodeId dirId,
                                                             const meta::Layout &layout,
                                                             std::string_view name,
                                                             PutMode mode,
                                                             std::optional<BlobAttr> existingGeneration,
                                                             bool enableCommitMarker,
                                                             std::optional<meta::Layout> dataLayout) {
  // 带修订号的代不能直接用普通 UUID 标签执行条件替换。
  if (existingGeneration && existingGeneration->versionedETag()) {
    // 指定前代的写入不能丢弃条件后退化为无条件覆盖。
    if (mode == PutMode::kReplaceIfMatchOrCreate) {
      // 当前写协议无法保留修订序号，直接拒绝这种前代。
      co_return makeError(StatusCode::kNotSupported, "cannot replace a blob with a versioned etag");
    }
    // 普通写允许忽略可能过期的提示，提交时再由实际索引判定冲突。
    existingGeneration.reset();  // An unconditional put may have a stale hint. Check the actual index at commit.
  }
  // 固定前代模式要求有效的非零 UUID，例如独占创建空对象后续写时只能匹配该空代或补建缺失名称。
  if (mode == PutMode::kReplaceIfMatchOrCreate &&
      (!existingGeneration || existingGeneration->putUuid == Uuid::zero())) {
    // 缺少有效前代时拒绝打开，避免空标签改变写入语义。
    co_return makeError(StatusCode::kInvalidArg, "conditional replacement requires an existing generation");
  }
  // 通过名称构造索引键并解析目标链，提前发现命名或路由错误。
  auto index = resolveIndex(dirId, layout, name);  // also validates the name and layout
  // 索引无法寻址时不分配新代。
  CO_RETURN_ON_ERROR(index);
  // 两套布局相同就沿用默认寻址方式，省去索引里的重复布局。
  if (dataLayout && *dataLayout == layout) {
    // 空值使后续编码选择不携带数据布局的基础格式。
    dataLayout.reset();  // the index layout is never recorded
  }
  // 只有独立数据布局需要额外检查其分块约束和编码大小。
  if (dataLayout) {
    // 拒绝当前数据寻址逻辑不支持的布局。
    CO_RETURN_ON_ERROR(detail::validateDataLayout(*dataLayout));
    // The record must fit the inline index chunk even at the largest blob length.
    // 按 65536 个数据块计算逻辑长度上限，用最长的变长长度字段和独立布局试算索引字节数。
    const auto recordSize =
        serde::serializeBytes(detail::makeIndex(uint64_t(kMaxDataChunks) * dataLayout->chunkSize, dataLayout)).size();
    // 超过索引块容量的布局无法安全编码到每个新代的索引中。
    if (recordSize > kIndexChunkSize) {
      // 把实际记录大小告知调用方，在数据写出前结束请求。
      co_return makeError(StatusCode::kInvalidArg,
                          fmt::format("blob data layout record of {} bytes is too large", recordSize));
    }
  }
  // commit()'s data phase leases chunk 0's staging from the directory's pool — reject at
  // open instead of failing the eventual commit. Any buffer size works: a chunk 0 larger
  // than one buffer is written through it in pieces (commitDataPhase).
  // 即使随后用 commitWhole 借用注册区或只提交空对象，打开会话时也要求配置暂存池。
  if (!stagingPool_) {
    // 缺少缓冲池时让调用方立即获知配置错误。
    co_return makeError(StatusCode::kInvalidArg, "blob put requires a staging buffer pool");
  }
  // 把名称视图复制为会话自有字符串，连同前代提示和布局一起交给新会话。
  co_return PutSession(*this,
                       userInfo,
                       dirId,
                       layout,
                       std::string(name),
                       mode,
                       std::move(existingGeneration),
                       enableCommitMarker,
                       std::move(dataLayout));
}

// 借用目录服务对象，保存后续异步写入和回收所需的请求上下文。
BlobDirectory::PutSession::PutSession(BlobDirectory &dir,
                                      flat::UserInfo userInfo,
                                      meta::InodeId dirId,
                                      meta::Layout layout,
                                      std::string name,
                                      PutMode mode,
                                      std::optional<BlobAttr> existingGeneration,
                                      bool enableCommitMarker,
                                      std::optional<meta::Layout> dataLayout)
    // 目录本身由外层持有，移动会话不会延长目录的生命周期。
    : dir_(&dir),
      // 保留发起用户，提交和清理无需再次向上层索取凭据。
      userInfo_(std::move(userInfo)),
      // 用同一目录号约束索引、数据和回执的变更范围。
      dirId_(dirId),
      // 将名称的放置布局与可选的数据放置布局分开保存。
      layout_(std::move(layout)),
      dataLayout_(std::move(dataLayout)),
      // 名称跨多次写入和提交重试保持不变。
      name_(std::move(name)),
      // 写入模式决定是否允许在冲突后选择新的前代。
      mode_(mode),
      // 保存前代完整属性，以便条件匹配后按旧布局和长度清理。
      existingGeneration_(std::move(existingGeneration)),
      // 本次会话固定是否使用回执，重试时不能改变确认方式。
      enableCommitMarker_(enableCommitMarker) {}

// 将会话置于终态并立即归还本地首块占用的内存。
void BlobDirectory::PutSession::seal() {
  // 关闭标志同时拦截后续读写和放弃时的重复清理。
  closed_ = true;
  // 换成空向量以释放容量，不必等到 FUSE 释放文件句柄。
  chunk0Buf_ = std::vector<uint8_t>{};  // clear() would retain capacity until RELEASE
}

// 只在确定本代不会通过索引可见时执行尽力清理。
CoTask<void> BlobDirectory::PutSession::closeAndCleanup() {
  // Guard the safety rule mechanically: every terminal state sets closed_
  // (committed, failed, aborted, uncertain commit), so cleaning up a closed session
  // could delete a live generation's data — refuse and report the bug.
  // 已封闭可能意味着发布成功或结果不明，再删数据会破坏可读的对象。
  if (closed_) {
    XLOGF(DFATAL, "BUG: blob {}/{} cleanup requested on a closed put session", dirId_, name_);
    // 拒绝对终态会话发起第二次回收。
    co_return;
  }
  // 在等待远端清理前先终止本地读写并释放首块缓存。
  seal();
  // 长度为零时没有数据块需要扫描。
  if (length_ == 0) {
    // 即使本来要发布空对象，此处也无需处理索引。
    co_return;  // nothing was ever written: no data chunks can exist
  }
  // 长度和布局用于选链，每条链都清扫本代 UUID 对应的整个数据前缀，失败只记日志和计数。
  co_await dir_->cleanupGeneration(userInfo_, dirId_, layout_, dataLayout_, name_, putUuid_, length_);
  co_return;
}

// 为一次流式写统计最终状态并把分段写结果交还调用方。
CoTryTask<void> BlobDirectory::PutSession::write(uint64_t offset,
                                                 uint8_t *data,
                                                 size_t size,
                                                 storage::client::IOBuffer *buffer) {
  // 计时范围包括分段传输和必要的失败清理。
  auto guard = detail::recordOp("put_write");
  // 默认延迟首块，其他分段借用调用方注册内存直至批量写返回。
  auto result = co_await writeImpl(offset, data, size, buffer);
  // 同时记录本地拒绝和存储侧返回的错误码。
  guard.reportWithCode(getStatusCode(result));
  // FUSE 将写错误存入句柄的 poison，收尾者据此中止会话并报告原错误。
  co_return result;
}

// 将逻辑字节区间拆成互不重叠的块内写入，按整批结果更新已写范围。
CoTryTask<void> BlobDirectory::PutSession::writeImpl(uint64_t offset,
                                                     uint8_t *data,
                                                     size_t size,
                                                     storage::client::IOBuffer *buffer,
                                                     bool deferChunk0) {
  // 按本代数据布局切分，独立数据布局的块大小可能与索引布局不同。
  const uint32_t chunkSize = dataLayout().chunkSize;
  // 终态检查优先于空写，避免已关闭的会话接受新请求。
  if (closed_) {
    // 拒绝继续改变已提交或已放弃的代。
    co_return makeError(StatusCode::kInvalidArg, fmt::format("blob {}/{} put session is closed", dirId_, name_));
  }
  // 零字节写不扩大长度，也不需要访问输入缓冲区。
  if (size == 0) {
    // 即使偏移越过当前末尾，空写也不会制造空洞。
    co_return Void{};
  }
  // Bound both operands without adding them: a small offset plus a near-SIZE_MAX
  // size can wrap just as a near-UINT64_MAX offset can. Reject before touching data.
  // 用宽整数计算块号空间可表示的最大逻辑字节数。
  const uint64_t maxLength = uint64_t(kMaxDataChunks) * chunkSize;
  // 先限制起点再用剩余容量检查长度，避免加法回绕绕过上限。
  if (offset > maxLength || size > maxLength - offset) {
    // 越界只拒绝本次写入，底层会话仍开放，先前写出的数据留给调用方决定是否放弃。
    co_return makeError(StatusCode::kInvalidArg,
                        fmt::format("blob {}/{} exceeds {} chunks", dirId_, name_, kMaxDataChunks));
  }
  // 先扩大清理范围以覆盖可能部分成功的批次，低偏移重写不得缩短对象。
  length_ = std::max(length_, offset + size);

  // Split into per-chunk segments: the chunk 0 portion is a local memcpy into the
  // session buffer, every other segment becomes one WriteIO of a single concurrent batch
  // (the segments of one call always target distinct chunks; the storage client groups
  // the IOs by node internally, so they proceed in parallel).
  // 收集本次需要发送的分段，全部寻址和校验通过后才统一提交。
  std::vector<storage::client::WriteIO> ios;
  // 暂存每项直写对应的块号和块内结束位置，成功前不并入可读范围。
  std::vector<std::pair<uint32_t, uint32_t>> segEnds;  // chunk index → written end, one per IO
  // 逻辑游标以对象开头为原点，决定本轮要写的块号。
  uint64_t cur = offset;
  // 源指针从调用方提供的首字节起步，随逻辑游标同步前进。
  uint8_t *src = data;
  // 剩余字节数只包含本次请求尚未分段的部分。
  uint64_t remaining = size;
  // 每轮最多消费到当前块末尾，下一轮从新块的起点继续。
  while (remaining > 0) {
    // 用逻辑偏移确定从零开始的数据块号。
    const uint32_t index = uint32_t(cur / chunkSize);
    // 先拓宽块号再乘块大小，避免大对象的块起点溢出。
    const uint64_t chunkStart = uint64_t(index) * chunkSize;
    // 存储写请求使用相对块起点的偏移。
    const uint32_t chunkOffset = uint32_t(cur - chunkStart);
    // 最后一段受请求余量约束，其余段在块边界截断。
    const uint32_t segLen = uint32_t(std::min<uint64_t>(remaining, chunkStart + chunkSize - cur));
    // Chunk 0 never leaves write(): it coalesces here and commits together with the
    // index — one atomic batch when the client supports it, the blob backend's whole-
    // chunk direct-EC write otherwise (commit()). Either way the deferral is what makes
    // a single-chunk put a single storage round trip. commitWhole opts out when chunk 0
    // cannot join the index anyway.
    // 流式写暂存首块，commitWhole 直接发送首块或提交时分片刷出首块才会关闭此选项。
    if (index == 0 && deferChunk0) {
      // 仅在写过已有末尾时增长，保留乱序写入的后续字节。
      if (chunk0Buf_.size() < cur + segLen) {
        // 新增区间初始化为零，使跳过的前缀和中间空洞可直接读取。
        chunk0Buf_.resize(cur + segLen);  // value-initialized growth: holes commit as zeros
      }
      // 首块起点为零，逻辑偏移可直接用作缓存下标，重写只覆盖本段。
      std::memcpy(chunk0Buf_.data() + cur, src, segLen);
    // 其他块和要求立即刷出的首块都通过数据客户端发送。
    } else {
      // 按本代 UUID 和块号取得数据键及实际链号。
      auto chunk = resolveData(index);
      // 本批还未发送，先前调用却可能已经留下同代数据。
      if (chunk.hasError()) {  // nothing of this batch went out yet, but earlier calls
                               // may have created chunks — the usual definite-failure
                               // cleanup (layer 1: the index was never attempted)
        // 终止会话并尝试清掉此前各次写入产生的块。
        co_await closeAndCleanup();
        // 保留最初的寻址错误供上层报告。
        co_return makeError(chunk.error());
      }
      // 在构造写操作前独立核验数据键格式和目标目录。
      auto valid = detail::validateMutationChunkId(chunk->second, detail::MutationChunkKind::Data, dirId_);
      // 任一键不合规就放弃整批，避免只写入校验通过的部分。
      if (valid.hasError()) {
        // 当前索引尚未发布，可以回收该会话此前写出的数据。
        co_await closeAndCleanup();
        // 将键校验失败传给写入者。
        co_return makeError(valid.error());
      }
      // 让存储请求引用注册区中的当前片段，按块内偏移合并写入。
      ios.push_back(
          dir_->storage_->createWriteIO(chunk->first, chunk->second, chunkOffset, segLen, chunkSize, src, buffer));
      // 记录本段末尾的下一个字节，供整批成功后更新块内范围。
      segEnds.emplace_back(index, chunkOffset + segLen);
    }
    // 逻辑游标移到下一段起点。
    cur += segLen;
    // 源地址也跳过已缓存或已排队的字节。
    src += segLen;
    // 本轮处理的字节不再参与下一次切分。
    remaining -= segLen;
  }
  // 全部字节都已在首块缓存中时无需提交空批。
  if (ios.empty()) {
    // 本次写入已被会话接收，名称仍未发布。
    co_return Void{};
  }

  // 等待数据客户端处理整批分段，返回后还要检查各块的执行结果。
  auto batch = co_await dir_->storage_->batchWrite(std::span(ios.data(), ios.size()), userInfo_);
  // 批调用成功只说明可以继续检查各项，单块仍可能失败。
  if (!batch.hasError()) {
    // 逐项寻找首个会导致整次写入失败的存储错误。
    for (const auto &io : ios) {
      // 块级失败通过长度结果传回，不能把该段记为已写。
      if (io.result.lengthInfo.hasError()) {
        // 把块错误提升为本次写入的返回状态。
        batch = makeError(io.result.lengthInfo.error());
        // 清理按整个代进行，无需逐个累积失败项。
        break;
      }
    }
  }
  // 批级错误和单项失败都可能伴随部分块已经写入。
  if (batch.hasError()) {
    // Cleanup before the commit point is always safe: the index was never attempted, so
    // this generation can never become visible (layer 1). A late-landing write of
    // this batch only recreates garbage that the scrub set-diff reclaims.
    // 索引从未提交，可立即清扫本代，迟到的写入仍可能留下待回收块。
    co_await closeAndCleanup();
    // 清理结果不覆盖导致本次写入失败的原因。
    co_return batch;
  }
  // 仅在所有直写都成功后才把分段末尾合入会话记录。
  for (const auto &[index, end] : segEnds) {
    // 首次写这个块时从零开始记录已写范围。
    auto &recorded = dataEnds_[index];
    // 对较低偏移的重写保留原有末尾，避免提交时误判短块。
    recorded = std::max(recorded, end);
  }
  // 此时会话内读取可以使用更新后的块范围。
  co_return Void{};
}

// 在发布长度前补齐首块以外的缺块和尾部空洞，避免读者按索引取到短块。
CoTryTask<void> BlobDirectory::PutSession::completeDataChunks() {
  // 扩展目标与写入时使用同一数据块大小。
  const uint32_t chunkSize = dataLayout().chunkSize;
  // Chunks >= 1: zero-extend to the exact slice length, materializing hole-only chunks,
  // so every chunk the index promises exists in full before the commit. Chunk 0 is
  // not written here — it commits together with the index (commit()). Data geometry per
  // Chunk i covers blob bytes [i·chunkSize, (i+1)·chunkSize).
  //
  // Batched: a sparse put can owe up to kMaxDataChunks − 1 extensions, and one RPC round
  // trip each would put hours on the commit path — ops go out through extendChunks in
  // groups (the client batches per node and runs them concurrently); the group size only
  // bounds the op vector, not the parallelism.
  // 每组最多收集 4096 个补长操作，这个上限约束请求数组大小，实际并发度由存储客户端决定。
  constexpr size_t kExtendBatch = 4096;
  // 按逻辑长度向上取整，使不足整块的尾段也参与检查。
  const uint64_t numChunks = folly::divCeil(length_, uint64_t(chunkSize));
  // 复用扩展操作数组，等一组完成后再装下一组。
  std::vector<storage::client::TruncateChunkOp> ops;
  // 从块一开始检查所有应存在的切片，首块由提交阶段单独处理。
  for (uint64_t i = 1; i < numChunks; i++) {
    // 中间块必须填满，末块只需延伸到对象的逻辑末尾。
    const auto slice = uint32_t(std::min<uint64_t>(chunkSize, length_ - i * chunkSize));
    // 查询该块已经确认写入的最大结束偏移，缺项表示整块尚未写入。
    auto it = dataEnds_.find(uint32_t(i));
    // 已有写入到达切片末端时无需再扩展。
    if (it != dataEnds_.end() && it->second >= slice) {
      // 跳过完整切片，避免重复改动已经准备好的块。
      continue;
    }
    // 按本代放置规则定位缺块或短块所在的链。
    auto chunk = resolveData(uint32_t(i));
    // 寻址失败交给数据阶段统一关闭并清理本代。
    CO_RETURN_ON_ERROR(chunk);
    // 只允许向后补长，保留已经写入的内容并物化缺失的切片。
    ops.push_back(
        dir_->storage_->createTruncateOp(chunk->first, chunk->second, slice, chunkSize, true /*onlyExtendChunk*/));
    // 累积到组上限时先等待这一组完成再继续扫描。
    if (ops.size() >= kExtendBatch) {
      // 任何扩展失败都阻止后续索引发布，已完成的组随本代一起清理。
      CO_RETURN_ON_ERROR(co_await dir_->extendChunks(userInfo_, dirId_, ops));
      // 等待结束后才能复用被存储调用借用的数组。
      ops.clear();
    }
  }
  // 扫描结束时还可能有不足一组的待扩展块。
  if (!ops.empty()) {
    // 等待尾批全部通过，不能把未物化的空洞交给已提交读路径。
    CO_RETURN_ON_ERROR(co_await dir_->extendChunks(userInfo_, dirId_, ops));
  }
  // 所有非首块均已具备索引将要声明的长度。
  co_return Void{};
}

// 提交流式会话，首块内容来自会话缓存。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::commit(PreIndexCheck preIndexCheck) {
  // 不传外部首块视图，由公共提交路径先暂存首块再执行可选检查。
  co_return co_await recordCommit(commitImpl(std::move(preIndexCheck), std::nullopt));
}

// 从调用方注册区一次提交完整对象，允许首块直接参与索引批次。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::commitWhole(
    uint8_t *data,
    size_t size,
    storage::client::IOBuffer *buffer,
    PreIndexCheck preIndexCheck) {
  // 让整段数据写入与后续条件发布共享一次提交统计。
  co_return co_await recordCommit(commitWholeImpl(data, size, buffer, std::move(preIndexCheck)));
}

// 等待具体提交任务结束，区分成功返回与确实发布本代。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::recordCommit(
    CoTryTask<CommitResult> commit) {
  // 两种提交入口共用同一操作统计口径。
  auto guard = detail::recordOp("commit");
  // 计时覆盖提交路径等待的回执和数据清理，尽力清理失败不会改写提交结果。
  auto result = co_await std::move(commit);
  // 按最终状态记录成功或失败，冲突重试不另算一次提交。
  guard.reportWithCode(getStatusCode(result));
  // 被并发变更取代也会返回成功，但不能计作本代发布的样本。
  if (!result.hasError() && std::holds_alternative<Published>(*result)) {
    // 以对象的逻辑字节数采样，包含稀疏空洞。
    commitBlobSize.addSample(length_);
  }
  // 保留两种成功结果的区别供上层维护名称缓存。
  co_return result;
}

// 在新会话里决定整段直写或留出首块与索引合并，随后进入公共提交流程。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::commitWholeImpl(
    uint8_t *data,
    size_t size,
    storage::client::IOBuffer *buffer,
    PreIndexCheck preIndexCheck) {
  // 已封闭或已有非空写入的会话不能再把输入视为完整的新对象。
  if (closed_ || length_ != 0) {
    // 只拒绝本次整对象提交，已有流式写入的开放会话仍保留原数据。
    co_return makeError(StatusCode::kInvalidArg, fmt::format("blob {}/{} put session is not fresh", dirId_, name_));
  }
  // 只有可以合并提交时才保留调用方首块的注册内存视图。
  std::optional<storage::client::IOBuffer> chunk0View;
  // 空对象无需解析数据链或解引用输入缓冲区，直接进入索引提交。
  if (size > 0) {
    // 使用本代布局判断首块是否写满。
    const uint32_t chunkSize = dataLayout().chunkSize;
    // 首块视图最多覆盖一个数据块，短对象只引用有效字节。
    const auto len0 = uint32_t(std::min<uint64_t>(size, chunkSize));
    // 先解析数据首块，准备同名称索引所在链比较。
    auto data0 = resolveData(0);
    // 此处寻址失败时还未写出数据，直接返回错误，会话仍开放。
    CO_RETURN_ON_ERROR(data0);
    // 独立按目录布局和名称求出条件写的目标链。
    auto index = dir_->resolveIndex(dirId_, layout_, name_);
    // 索引链解析失败时无需清理尚未开始的写入。
    CO_RETURN_ON_ERROR(index);
    // 原子批要求同链，并为满足直接纠删码写入配置的整首块保留独立数据路径。
    if (data0->first == index->first && dir_->combinedCommitEligible(len0, chunkSize)) {
      // Chunk 0 joins the index batch straight from the caller's memory (one round trip
      // for a one-chunk blob); only the rest is written now.
      // 用 data 相对注册区起点的偏移截取首块，避免复制和另借暂存区。
      auto view = buffer->subrange(data - buffer->data(), len0);
      // 无法取得有效子区间时不能把该地址交给传输层。
      if (!view) {
        // 视图无效时尾部也尚未写出，直接报告输入错误。
        co_return makeError(StatusCode::kInvalidArg, "blob chunk 0 lies outside its buffer");
      }
      // 让首块视图跨越尾部批量写和后续条件写重试。
      chunk0View.emplace(std::move(view));
      // 从首块末尾开始只发送余下字节，失败时不再发布索引。
      CO_RETURN_ON_ERROR(co_await writeImpl(len0, data + len0, size - len0, buffer));
      // 单块对象的尾部写入为零字节，仍须显式记下完整长度。
      length_ = size;
    // 无法合并时让首块参加普通数据批，省去单独发送首块的等待。
    } else {
      // Chunk 0 cannot join the index: write it with the other chunks rather than in a
      // round trip of its own.
      // 关闭首块延迟，成功后块零的结束记录会阻止提交阶段再次发送。
      CO_RETURN_ON_ERROR(co_await writeImpl(0, data, size, buffer, false /*deferChunk0*/));
    }
  }
  // 连同可选首块视图传递复核回调，空对象也必须通过发布前检查。
  co_return co_await commitImpl(std::move(preIndexCheck), std::move(chunk0View));
}

// 依次完成数据准备、调用方复核和索引发布，再根据提交结果回收对应代。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::commitImpl(
    PreIndexCheck preIndexCheck,
    std::optional<storage::client::IOBuffer> chunk0View) {
  // 终态会话不能重新进入数据阶段或再次发起条件写。
  if (closed_) {
    // 对已经关闭的会话直接返回错误，不触碰远端数据。
    co_return makeError(StatusCode::kInvalidArg, fmt::format("blob {}/{} put session is closed", dirId_, name_));
  }

  // 等待补洞和独立数据写结束，只留下需要加入索引批的首块。
  auto chunk0 = co_await commitDataPhase(std::move(chunk0View));
  // 数据阶段失败已自行收尾，此处不再尝试发布或重复清理。
  CO_RETURN_ON_ERROR(chunk0);

  // 只有上层提供检查时才在数据准备之后再次确认发布条件。
  if (preIndexCheck) {
    // the caller's commit-point gate, after the (possibly long) data phase and before
    // anything conditional went out: a refusal here is a definite pre-index failure —
    // the generation can never become visible, cleanup is safe (layer 1)
    // FUSE 的 commitPut 已在提交入口检查过时限和目录存活，补洞或等待池槽后在此复查一次。
    if (auto checked = co_await preIndexCheck(); checked.hasError()) {
      // 先释放随索引提交的首块视图或池中租借的缓冲区。
      chunk0->reset();
      // 此时本代不可能被名称引用，清扫先前已写出的数据。
      co_await closeAndCleanup();
      // 原样报告检查失败，便于上层区分目录消失与请求超时。
      co_return makeError(std::move(checked.error()));
    }
  }

  // 把可选首块借给索引重试循环，等待确定发布、被取代或失败。
  auto committed = co_await commitIndex(*chunk0);
  // 索引阶段已经区分明确拒绝与结果不明，外层不能再统一删除数据。
  CO_RETURN_ON_ERROR(committed);
  // 回收旧代可能耗时，在此之前释放索引批使用的暂存资源。
  chunk0->reset();  // the index commit was the lease's last user (fused path);
                    // don't hold the pool slot through the displaced cleanup

  // 发布成功且条件指定了不同的前代时才清理它，即使写入实际走了名称缺失时的创建分支。
  if (auto *published = std::get_if<Published>(&*committed);
      published && published->displaced && published->displaced->putUuid != putUuid_) {
    // 按前代自己的布局、UUID 和字节长度选链清扫，不能套用新代的布局。
    co_await dir_->cleanupGeneration(userInfo_,
                                     dirId_,
                                     layout_,
                                     published->displaced->dataLayout,
                                     name_,
                                     published->displaced->putUuid,
                                     published->displaced->length);
  }
  // 被取代时本代无需再发布，只有非空对象才可能遗留数据块。
  if (!std::holds_alternative<Published>(*committed) && length_ != 0) {
    // commitIndex sealed the session: nothing can publish this generation again.
    // The observed versions belong to their actual replacers/deleters to clean.
    // 清理本会话写出的代，观察到的两代由实际修改它们的请求负责。
    co_await dir_->cleanupGeneration(userInfo_, dirId_, layout_, dataLayout_, name_, putUuid_, length_);
  }
  // 尽力回收结束后仍把原提交结论交给调用方。
  co_return std::move(*committed);
}

// 准备首块及其余切片，返回值标明索引原子批是否还须携带数据。
CoTryTask<std::optional<BlobDirectory::Chunk0Commit>> BlobDirectory::PutSession::commitDataPhase(
    std::optional<storage::client::IOBuffer> chunk0View) {
  // 按数据布局确定首块容量及直接写入的分块参数。
  const uint32_t chunkSize = dataLayout().chunkSize;
  // 先等其他块补齐，再占用首块暂存资源。
  auto dataDone = co_await completeDataChunks();
  // 任一批补洞失败都不能让读者看到声明完整长度的索引。
  if (dataDone.hasError()) {
    // 收回此前已写或已扩展的本代数据。
    co_await closeAndCleanup();  // pre-commit: cleanup is safe
    // 让提交者获知哪个准备步骤失败。
    co_return makeError(dataDone.error());
  }

  // 空对象没有首块，整段直写留下的块零记录则表明首块已发送。
  if (length_ == 0 || dataEnds_.contains(0)) {
    // An empty blob has no data phase — the commit is index-only, and the index record
    // rides the RPC inline: no staging lease at all. commitWhole may have written chunk 0
    // with the other chunks already.
    // 两种情况都只需继续提交索引和可选回执。
    co_return std::nullopt;
  }

  // 即使首块从未被写过，也按逻辑长度为它准备全零内容。
  const auto len0 = uint32_t(std::min<uint64_t>(length_, chunkSize));
  // 优先沿用整段提交传入的注册视图。
  auto staging = std::move(chunk0View);
  // 流式写的普通内存不能直接用作注册传输区，需要从目录池借用缓冲区。
  if (!staging) {
    // One transient staging lease from the directory's pool for chunk 0's RDMA payload —
    // the only registered memory the session touches (the index record rides the RPC
    // inline).
    // FUSE 持锁设置 finalizing 后解锁再等池槽，让已借缓冲区的并发写能取得句柄锁、退出并归还缓冲区。
    auto stagingBuf = co_await dir_->stagingPool_->allocate();
    // 未取得有效注册区时不能继续复制或提交首块。
    if (!stagingBuf.valid()) {
      // 池分配失败发生在索引写之前，仍可清理其他块。
      co_await closeAndCleanup();  // pre-commit and client-local: cleanup is safe
      // 将客户端内存错误与存储写失败区分开。
      co_return makeError(StorageClientCode::kMemoryError, "failed to allocate commit staging from the buffer pool");
    }
    // 保存缓冲区引用，使其在离开本地分配作用域后仍可用于提交。
    staging.emplace(stagingBuf);
    // len0 ≥ chunk0Buf_.size(): the resize zero-fills unwritten holes and the tail.
    // 把首块扩到应有的切片长度，未写的尾部和整块空洞都补零。
    chunk0Buf_.resize(len0);
    // 单次复制量同时受池槽容量和首块有效字节数限制。
    const auto pieceSize = uint32_t(std::min<uint64_t>(stagingBuf.size(), len0));
    // 池槽装不下首块时不能构造完整的合并请求。
    if (pieceSize < len0) {
      // Chunk 0 exceeds one staging buffer: write it out now, piece by piece through the
      // single lease (like the merge writes of chunks >= 1), before any index attempt.
      // The commit batch then carries only the index, and a full chunk 0 forgoes the
      // blob backend's direct-EC write (CR form, converted later by the ec_worker).
      // 每轮复用同一注册区发送下一个首块片段，按块内偏移顺序推进。
      for (uint32_t off = 0; off < len0; off += pieceSize) {
        // 最后一片只复制剩余有效字节。
        const auto len = std::min(pieceSize, len0 - off);
        // 将当前片段移到注册区开头，目标位置由写入偏移指定。
        std::memcpy(staging->data(), chunk0Buf_.data() + off, len);
        // writeImpl closes and cleans this generation on failure (pre-index: safe).
        // 禁用首块缓存并等待本片写完才能覆盖注册区，写失败由分段路径收尾。
        CO_RETURN_ON_ERROR(co_await writeImpl(off, staging->data(), len, &*staging, false /*deferChunk0*/));
      }
      // 分片全部完成后索引批不再携带首块。
      co_return std::nullopt;
    }
    // Stage chunk 0 once (its content is generation-fixed; the index retry loop never
    // restages it).
    // 一次性复制完整首块，条件冲突重试期间可反复使用这份内容。
    std::memcpy(staging->data(), chunk0Buf_.data(), len0);
  }
  // 按本代布局取得首块的实际目标链和数据键。
  auto resolved = resolveData(0);
  // 按名称另算索引链，不能假定独立布局也会让两者同链。
  auto index = dir_->resolveIndex(dirId_, layout_, name_);
  // 缺少任一目标都无法决定或执行安全的提交路径。
  if (resolved.hasError() || index.hasError()) {
    // 此前只有本代数据可能已写出，可以按代回收。
    co_await closeAndCleanup();  // pre-commit and client-local: cleanup is safe
    // 同时失败时优先返回数据首块的定位错误。
    co_return makeError(resolved.hasError() ? resolved.error() : index.error());
  }
  // The atomic batch is single-chain: a recorded data layout places chunk 0 by the uuid.
  // 同链才可合批，若对象后端开启直接 EC 写且满首块达到阈值，则留给数据客户端另行判断能否直写。
  if (resolved->first == index->first && dir_->combinedCommitEligible(len0, chunkSize)) {
    // Keep the staged payload alive until all index attempts have completed.
    // 将块键、容量、有效长度和注册区一起移交，保持载荷有效直到最后一次索引尝试。
    co_return std::optional(Chunk0Commit{std::move(resolved->second), chunkSize, len0, std::move(*staging)});
  }

  // Write chunk 0 exactly once (a direct EC flush or another chain), before any index
  // attempt. Release staging when leaving this phase so a CAS retry cannot rewrite the
  // data through the raw client.
  // 不合并时先单独写完整首块，使后续索引重试无需重复写数据。
  auto flushed = co_await dir_->putDataChunk(userInfo_,
                                             dirId_,
                                             resolved->first,
                                             resolved->second,
                                             chunkSize,
                                             staging->data(),
                                             len0,
                                             &*staging);
  // 首块写失败时名称尚未发布，不能继续尝试索引写。
  if (flushed.hasError()) {
    // 尽力清扫已写出的首块和其余切片。
    co_await closeAndCleanup();  // pre-commit: the index was never attempted
    // 返回独立数据写的错误，避免把它误判为名称冲突。
    co_return makeError(flushed.error());
  }
  // 独立写已结束，离开数据阶段即可释放注册区。
  co_return std::nullopt;
}

// 汇合索引提交的所有出口，以会话是否已经封闭区分能否执行失败清理。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::commitIndex(
    std::optional<Chunk0Commit> &chunk0) {
  // 等待条件写及冲突处理结束，期间首块仍可供下一轮复用。
  auto result = co_await commitIndexWithRetry(chunk0);
  // 错误且尚未封闭表示可确定放弃本代，结果不明的路径已经提前封闭。
  if (result.hasError() && !closed_) {
    // Only definite failures reach cleanup; the retry loop seals uncertain outcomes.
    // 先归还合并写所占的缓冲区，避免清扫占用池槽。
    chunk0.reset();
    // 本代未发布，按实际写入范围尽力回收。
    co_await closeAndCleanup();
  }
  // 成功和失败都禁止再次提交，重复封闭只影响本地状态。
  seal();
  // 把发布、被取代或错误交给外层决定后续回收动作。
  co_return result;
}

// 以索引条件写的返回标签判断发布、冲突和并发取代，不能确认时保留现场。
CoTryTask<BlobDirectory::PutSession::CommitResult> BlobDirectory::PutSession::commitIndexWithRetry(
    std::optional<Chunk0Commit> &chunk0) {
  // 为整个重试循环解析一次名称所在的链和索引键。
  auto index = dir_->resolveIndex(dirId_, layout_, name_);
  // 首次条件写尚未发出，寻址失败可由外层清理本代。
  CO_RETURN_ON_ERROR(index);
  // 固定所有尝试与冲突重读使用的目标，回执也放在这条链上。
  const auto &[indexChainId, indexId] = *index;

  // A caller's hint only seeds the CAS. A generation observed present DURING this
  // commit can additionally witness a concurrent mutation: if it changes, our
  // unconditional put can be ordered immediately before the change and omitted.
  // An absent -> present transition alone cannot witness this (the creator may be
  // O_EXCL). The normal etag-carrying path needs at most two index attempts.
  // 保存本轮期望匹配的前代及其清理参数，空值代表仅尝试创建。
  std::optional<BlobAttr> observedGeneration;  // UUID and length of the physical CAS predecessor
  // 单独记住提交期间冲突证实的已有代，打开时的提示不能证明期间发生了变更。
  std::optional<Uuid> observedDuringCommit;
  // 独占创建始终要求名称不存在，其余模式才可以用前代提示初始化条件。
  if (mode_ != PutMode::kFailIfExists && existingGeneration_) {
    // 复制完整属性，使期望标签、旧长度和布局来自同一代。
    observedGeneration = *existingGeneration_;
  }
  // 本代标签在各轮保持一致，用来识别丢失应答后的重复写。
  const auto ownTag = detail::generationTag(putUuid_);
  // 启用回执时按目录和本代 UUID 生成固定键，重试不能换用新键。
  auto commitMarker = enableCommitMarker_ ? std::optional(commitMarkerChunkId(dirId_, putUuid_)) : std::nullopt;
  // 初始修改时间至少为一微秒，零值保留给没有持久化时间的记录。
  int64_t mtimeUs = std::max<int64_t>(1, UtcClock::now().toMicroseconds());
  // 每轮只发起一次上层条件写，只有允许继续的冲突才会进入下一轮。
  for (uint32_t attempt = 0;; attempt++) {
    // Replays of one CAS arm carry the same timestamp. A definite rejection may
    // reveal a newer predecessor whose mtime the next replacement must advance.
    // 若新发现的前代时间不早于候选时间，替换必须再向前推进。
    if (observedGeneration && observedGeneration->timestamp.toMicroseconds() >= mtimeUs) {
      // 在同一微秒尺度上取出前代时间，避免依赖两台机器的时钟顺序。
      const auto previous = observedGeneration->timestamp.toMicroseconds();
      // 前代已达有符号时间上限，再加一会溢出。
      if (previous == std::numeric_limits<int64_t>::max()) {
        // 无法构造严格递增的时间时放弃本次发布。
        co_return makeError(StatusCode::kInvalidArg, "cannot advance blob mtime beyond the timestamp range");
      }
      // 只推进到比前代晚一微秒，重放相同条件时保持时间不变。
      mtimeUs = previous + 1;
    }
    // 有前代则匹配其 UUID，无前代则以空标签要求名称尚不存在。
    const auto expectedTag = observedGeneration ? detail::generationTag(observedGeneration->putUuid) : storage::ETag{};
    // 把长度、时间和布局随新标签提交，首块和回执存在时参加同一个原子批。
    auto committed = co_await dir_->putIndexRecord(userInfo_,
                                                   dirId_,
                                                   indexChainId,
                                                   indexId,
                                                   putUuid_,
                                                   length_,
                                                   mtimeUs,
                                                   dataLayout_,
                                                   expectedTag,
                                                   chunk0 ? &*chunk0 : nullptr,
                                                   commitMarker);
    // putIndexRecord 返回的所有错误都按结果不明处理，包括在本地校验批内键时直接返回的错误。
    if (committed.hasError()) {
      // Transport/independent data errors and batch-abort echoes cannot prove that
      // an earlier storage attempt did not commit. Seal to prevent outer cleanup.
      // 记录无法确认结果的提交，便于追踪可能遗留的代。
      commitUncertain.addSample(1);
      // 提前封闭，阻止外层错误清理及随后 abort 删除可能正在被引用的数据。
      seal();
      // 保留底层错误供调用方判断，不在本会话继续发布。
      co_return makeError(committed.error());
    }
    // 成功结果中没有冲突标签，表示原子批成功或已由回执证实此前成功。
    if (!committed->has_value()) {
      // A fresh commit and the marker's AlreadyExists have the same success semantics.
      // Only definite index rejections advance observedGeneration between attempts.
      // 先封闭会话，后续回执删除失败也不能撤销发布。
      seal();
      // 确认无需重发首块后立即释放其注册区。
      chunk0.reset();
      // 仅启用回执的提交才需额外删除临时确认键。
      if (commitMarker) {
        // 等待尽力删除结束，失败只记录告警。
        co_await cleanupCommitMarker(indexChainId, *commitMarker);
      }
      // 保存本次写入索引的候选时间供 attr 返回。
      publishedMtime_ = UtcTime::fromMicroseconds(mtimeUs);
      // 返回成功条件所绑定的前代，外层据此定位待回收的数据。
      co_return CommitResult(Published{observedGeneration});
    }

    // 非空返回值代表一次条件冲突，仍需判断是否为自身写入的回声。
    commitCasConflict.addSample(1);
    // 直接使用拒绝响应携带的现有标签来判断竞争结果。
    auto &winnerTag = **committed;
    // An echo of our UUID acknowledges this put, whether exact or extended with a
    // revision sequence appended to our generation after a lost response.
    // 标签以本代 UUID 开头就能确认此前已发布，即使后来又追加了修订序号。
    if (winnerTag.inner.starts_with(ownTag.inner)) {
      // 将这次冲突归为已写成功但应答丢失的重放。
      commitLostResponse.addSample(1);
      // 沿用该次条件写的时间，不取重试时的当前时钟。
      publishedMtime_ = UtcTime::fromMicroseconds(mtimeUs);
      // 按发布成功返回原前代，避免把自己当作新的覆盖目标。
      co_return CommitResult(Published{observedGeneration});
    }
    // 其他代携带修订号时禁止普通覆盖，独占创建仍按名称已存在处理。
    if (winnerTag.size() == detail::kVersionedETagSize && mode_ != PutMode::kFailIfExists) {
      // 向调用方报告当前协议无法覆盖带版本的标签。
      co_return makeError(StatusCode::kNotSupported, "cannot replace a blob with a versioned etag");
    }
    // 只有无条件替换可改选前代，独占创建和固定前代写在此停止。
    if (mode_ != PutMode::kReplace) {
      // 两种不允许重选的冲突统一返回名称已存在，供 FUSE 映射。
      co_return makeError(StorageClientCode::kChunkAlreadyExists, fmt::format("blob {} already exists", indexId));
    }
    // 进入普通覆盖逻辑前要求标签恰好容纳一个 UUID。
    if (winnerTag.size() != sizeof(Uuid::data)) {
      // 记录异常标签长度和索引键，防止错误解码后选错清理对象。
      auto msg = fmt::format("blob {} invalid etag size {}", indexId, winnerTag.size());
      XLOGF(DFATAL, "{}", msg);
      // 无法解释前代标识时以数据损坏结束本轮提交。
      co_return makeError(StatusCode::kDataCorruption, std::move(msg));
    }

    // 从已验证长度的冲突标签中还原当前占用名称的代。
    auto winner = detail::etagUuid(winnerTag);
    // 只有两次条件拒绝分别返回已有代 A 和 B 才能判为被取代，首次创建撞到 A 可能只是独占创建先成功。
    if (observedDuringCommit && winner != *observedDuringCommit) {
      // 单独统计无需再次覆盖竞争者的成功请求。
      commitSuperseded.addSample(1);
      // 交还两次观察到的 UUID，外层只回收本代，不能发布本代缓存。
      co_return CommitResult(Superseded{*observedDuringCommit, winner});
    }
    // 最多调用八次 putIndexRecord，最后一次仍可判为被取代，存储客户端内部重试不占这里的次数。
    if (attempt + 1 >= kMaxCasAttempts) {
      // Keep a defensive bound; exhaustion alone is not evidence of a successful overwrite.
      // 耗尽次数不会自动变成成功，返回未解决错误并由外层清理。
      co_return makeError(StorageClientCode::kBlobCommitNotResolved,
                          fmt::format("blob {} commit unresolved after {} attempts", indexId, kMaxCasAttempts));
    }
    // 记住冲突证明存在的代，下一轮用它判断期间是否发生过替换。
    observedDuringCommit = winner;
    // A rejection identifies the current UUID but carries no blob length. Read the
    // inline index before arming a replacement CAS, so successful cleanup always has
    // the length belonging to that CAS predecessor. A read error follows a definite
    // rejection and may safely abandon our generation.
    // 重读时名称可能已换代，若改选前代，须从同一份属性取得期望标签、清理所需的长度和布局以及前代时间。
    auto current = co_await dir_->readIndexRecord(userInfo_, indexChainId, indexId);
    // 重读发生在明确拒绝后，读取失败可以放弃尚未发布的本代。
    CO_RETURN_ON_ERROR(current);
    // 普通重读只用于选择下轮条件，读到其他代不能证明被取代，读到本代也不能证明发布成功。
    if (*current && (*current)->putUuid == putUuid_) {
      // Reads only supply cleanup geometry, not commit/supersession evidence.
      // Keep the previous CAS arm so an own-etag echo or receipt confirms success;
      // never turn our own UUID into a predecessor and republish it from a read.
      // 保留原条件继续尝试，等待自身标签回声或回执提供确认。
      continue;
    }
    // 冲突与重读之间名称可能已换成带修订号的代，必须再次检查。
    if (*current && (*current)->versionedETag()) {
      // 不将版本标签截短成普通 UUID 进行覆盖。
      co_return makeError(StatusCode::kNotSupported, "cannot replace a blob with a versioned etag");
    }
    // 用完整重读属性绑定下轮条件，若名称已消失则退回纯创建。
    observedGeneration = std::move(*current);
  }
}

// 在确认发布后删除索引链上的本代回执，清理不改变用户可见的提交结论。
CoTask<void> BlobDirectory::PutSession::cleanupCommitMarker(flat::ChainId chainId, const storage::ChunkId &markerId) {
  // 单独核对回执格式和目录号，防止清理误中名称索引。
  if (detail::validateMutationChunkId(markerId, detail::MutationChunkKind::CommitMarker, dirId_).hasError()) {
    // 无效键宁可保留也不能发出删除请求。
    co_return;  // Never delete an invalid id, even during best-effort cleanup.
  }
  // 回执属于索引命名空间，沿用提交时的原始存储客户端。
  auto &client = *dir_->indexStorage_;
  // 在原链构造单键删除，并补上经由原始客户端时需要的来源标志。
  auto remove = client.createRemoveUpdate(chainId, markerId, dir_->rawUpdateFlags());
  // 将删除包装成只包含一个操作的更新请求。
  auto multiIO = client.createMultiUpdateIO(std::span(&remove, 1));
  // 等待存储客户端完成本次回执回收。
  auto removed = co_await client.batchMultiUpdate(std::span(&multiIO, 1), userInfo_);
  // 批调用未报错仍要检查内部更新的结果。
  if (!removed.hasError() && multiIO.failure()) {
    // 把单次删除失败纳入下方统一的告警判断。
    removed = makeError(multiIO.status());
  }
  // 回执已不存在也达到了清理目的，其他错误才需要记录。
  if (removed.hasError() && !isNotFound(removed.error().code())) {
    // Marker cleanup cannot turn an acknowledged commit into a failure.
    XLOGF(WARN, "blob {}/{} commit marker {} cleanup failed: {}", dirId_, name_, markerId, removed.error());
  }
  // 不把清理失败传播给已经成功的提交。
  co_return;
}

// 放弃开放中的写入，依据是否已有远端直写选择本地释放或按代回收。
CoTryTask<void> BlobDirectory::PutSession::abort() {
  // 已封闭时不能再判断本代可删，尤其要保留提交结果不明的现场。
  if (closed_) {
    // 重复放弃按成功返回，不改变先前提交结论。
    co_return Void{};  // committed / failed (already cleaned) / uncertain (must not clean)
  }
  // 没有成功直写记录时，提交前最多只有首块普通内存需要释放。
  if (dataEnds_.empty()) {  // a buffered chunk 0 lives only in local memory before the commit
    // 直接封闭并释放缓存，免去对存储链的扫描。
    seal();
    // 纯本地放弃到此完成。
    co_return Void{};
  }
  // 已经直写的会话需先封闭，再按 UUID 清扫本代数据。
  co_await closeAndCleanup();
  // 放弃只保证结束会话，远端清扫失败由目录另行记录。
  co_return Void{};
}

/* Chunk-granular write primitives */

// 在同一链上原子提交名称索引及可选回执、首块，用空值、冲突标签或错误区分三类结果。
CoTryTask<std::optional<storage::ETag>> BlobDirectory::putIndexRecord(const flat::UserInfo &userInfo,
                                                                      meta::InodeId dirId,
                                                                      flat::ChainId chainId,
                                                                      const storage::ChunkId &indexId,
                                                                      const Uuid &putUuid,
                                                                      uint64_t blobLength,
                                                                      uint64_t mtimeUs,
                                                                      const std::optional<meta::Layout> &dataLayout,
                                                                      const storage::ETag &expectedTag,
                                                                      Chunk0Commit *chunk0,
                                                                      std::optional<storage::ChunkId> commitMarker) {
  // Validate the entire atomic batch before creating any storage operation.
  // 首先核验发布目标是本目录下合法的非空名称索引。
  CO_RETURN_ON_ERROR(detail::validateMutationChunkId(indexId, detail::MutationChunkKind::Index, dirId));
  // 合并首块时还要排除误指普通文件或其他目录的数据键。
  if (chunk0) {
    // 首块须按固定长度的数据键规则验证，不能沿用索引规则。
    CO_RETURN_ON_ERROR(detail::validateMutationChunkId(chunk0->id, detail::MutationChunkKind::Data, dirId));
  }
  // 回执存在时也必须在创建任何更新操作之前通过检查。
  if (commitMarker) {
    // 仅接受本目录索引前缀下带零名称长度的回执键。
    CO_RETURN_ON_ERROR(detail::validateMutationChunkId(*commitMarker, detail::MutationChunkKind::CommitMarker, dirId));
  }
  // 整批通过索引客户端发送，使同链首块与索引共享原子更新。
  auto &client = *indexStorage_;  // beginPut requires this capability

  // The index record travels op-inline (buffer = nullptr → the client copies `tempbuf`
  // into the RPC), so the whole batch needs registered memory only for chunk 0's RDMA payload.
  // 把总字节数、可选数据布局和修改时间编码进索引，代际 UUID 通过标签传递。
  auto record = detail::encodeIndex(detail::makeIndex(blobLength, dataLayout, mtimeUs));
  // 将编码结果保存为更新操作可接管的字节数组。
  std::vector<uint8_t> recordBytes(record.data(), record.data() + record.size());

  // The index is always inline; desiredTag = putUuid.
  // Empty expectedTag → FailIfExists (new name), else CAS +
  // TagMatchOrCreate (replace over the expected generation or create if absent).
  // 索引采用整块内联写，走原始客户端时按后端补充来源标志。
  auto indexFlags = storage::UpdateFlags::PutChunk | storage::UpdateFlags::InlineChunk | rawUpdateFlags();
  // 空期望标签对应纯创建，不允许覆盖已经存在的名称。
  if (expectedTag.empty()) {
    // 让块引擎在名称已存在时拒绝并返回现有标签。
    indexFlags = indexFlags | storage::UpdateFlags::FailIfExists;
  // 持有前代标签时允许匹配后替换，也允许名称已被删除后重新创建。
  } else {
    // 引擎仅在目标缺失时豁免标签比较，已有其他代仍会冲突。
    indexFlags = indexFlags | storage::UpdateFlags::TagMatchOrCreate;
  }

  // [optional receipt, data 0, index] order, protected by the batch atomicity: even a torn
  // observation could only see data without index, never a committed name without data.
  // The data op is a plain whole-chunk put: the id is generation-fresh, so there is
  // nothing to guard against (conflicts are the index op's business).
  // 按回执、首块、索引的相对顺序组装，失败解析也依赖这个顺序。
  std::vector<storage::client::UpdateOp> ops;
  // 为所有可选操作预留空间，索引始终占最后一项。
  ops.reserve(commitMarker ? 3 : 2);
  // 开启回执时把仅允许创建的确认键放在首项。
  if (commitMarker) {
    // Inline chunks cannot be empty; only the marker's existence matters.
    // 用一个占位字节满足非空内联写要求，确认只依赖键是否存在。
    std::vector<uint8_t> markerBytes{0};
    // 在索引链上以独占创建写回执，重放撞到同一键即可识别此前成功。
    ops.push_back(client.createWriteUpdate(chainId,
                                           *commitMarker,
                                           0,
                                           uint32_t(markerBytes.size()),
                                           kIndexChunkSize,
                                           markerBytes.data(),
                                           nullptr,
                                           storage::UpdateFlags::PutChunk | storage::UpdateFlags::InlineChunk |
                                               storage::UpdateFlags::FailIfExists | rawUpdateFlags(),
                                           {},
                                           {}));
    // 将占位字节的所有权移入操作，避免离开分支后发送地址失效。
    ops.back().tempbuf = std::move(markerBytes);
  }
  // 只有数据阶段留下完整首块时才加入数据操作。
  if (chunk0) {
    // 从注册区起始地址整块写入有效字节，名称冲突由同批索引条件判断。
    ops.push_back(client.createWriteUpdate(chainId,
                                           chunk0->id,
                                           0 /*offset*/,
                                           chunk0->length,
                                           chunk0->chunkSize,
                                           chunk0->buffer.data(),
                                           &chunk0->buffer,
                                           storage::UpdateFlags::PutChunk | rawUpdateFlags()));
  }
  // 最后一项内联发送索引，比较期望前代标签并将本代 UUID 设为新标签。
  ops.push_back(client.createWriteUpdate(chainId,
                                         indexId,
                                         0 /*offset*/,
                                         uint32_t(recordBytes.size()),
                                         kIndexChunkSize,
                                         recordBytes.data(),
                                         nullptr /*buffer: op-inline transmission*/,
                                         indexFlags,
                                         expectedTag,
                                         detail::generationTag(putUuid)));
  // 让操作持有记录内存，保证客户端复制内联内容时数据指针仍有效。
  ops.back().tempbuf = std::move(recordBytes);  // keeps the record alive; data ptr stays valid

  // 把同链的各项封装成一个原子更新单元，操作数组保留到结果解析结束。
  auto multiIO = client.createMultiUpdateIO(std::span<storage::client::UpdateOp>(ops));
  // 等待批接口完成其内部重试，随后分别检查更新单元及各项返回值。
  auto batch = co_await client.batchMultiUpdate(std::span(&multiIO, 1), userInfo);
  // 批调用失败无法提供可用的冲突标签，向上返回错误以保留现场。
  CO_RETURN_ON_ERROR(batch);

  // 原子更新整体成功即可确认本代已经发布。
  if (multiIO.success()) {
    // 空可选值通知上层无需执行冲突处理。
    co_return std::nullopt;
  }

  // 识别因同批其他操作失败而连带取消的结果，以免掩盖实际的条件拒绝。
  const auto isAbortedByBatch = [](uint32_t code) {
    // 客户端和存储端各有一套批取消状态码，两者语义相同。
    return code == StorageClientCode::kAbortedByBatch || code == StorageCode::kAbortedByBatch;
  };
  // 批失败时优先检查回执，它可能证实早先一次提交已经生效。
  if (commitMarker) {
    // 回执固定在首项，取其独立结果而非整批摘要。
    const auto &marker = ops.front().result.lengthInfo;
    // 失败的原子批不应含成功回执，出现这种组合会触发一致性检查。
    XLOGF_IF(FATAL, !marker.hasError(), "blob {} commit marker succeeded in failed multi-update", indexId);
    // 本代专属回执已存在时，即使名称已换代也可确认早先提交成功。
    if (isAlreadyExists(marker.error().code())) {
      // This generation already committed, regardless of the other update results.
      // 单独记录通过回执识别的应答丢失。
      commitLostResponse.addSample(1);
      // 与正常发布返回相同的空值，避免再次覆盖当前名称。
      co_return std::nullopt;
    }
    // 回执若独立失败，就不能仅凭索引失败判为可重试的冲突。
    if (!isAbortedByBatch(marker.error().code())) {
      // 将回执自身错误交给上层按结果不明处理。
      co_return makeError(marker.error());
    }
  }

  // A data error must not be hidden by an index condition failure.
  // 合并首块时还需排除独立的数据失败。
  if (chunk0) {
    // 有回执时首块位于第二项，否则它就是首项。
    const auto &result = ops[commitMarker ? 1 : 0].result.lengthInfo;
    // 首块若报错，只有随批取消才继续检查索引，独立错误优先返回。
    if (result.hasError() && !isAbortedByBatch(result.error().code())) {
      // 上层收到此错误后会封闭会话并保留可能生效的数据。
      co_return makeError(result.error());
    }
  }

  // 前面的独立失败已排除，最后一项才是名称条件写的结果。
  auto &index = ops.back().result;
  // 从索引项提取具体失败原因以区分冲突和其他错误。
  if (index.lengthInfo.hasError()) {
    // 保留索引原始状态，避免批错误覆盖可识别的条件拒绝。
    const auto &error = index.lengthInfo.error();
    // 仅名称已存在或标签不匹配提供可用于冲突判定的现有标签。
    if (isAlreadyExists(error.code()) || isETagMismatch(error.code())) {
      // 条件拒绝却缺少现有标签视为致命协议错误，不能把空标签当作名称缺失继续重试。
      XLOGF_IF(FATAL, index.etag.empty(), "blob {} index conflict returned an empty etag", indexId);
      // 把现有标签移交重试循环，由它判断自身回声、拒绝或改选前代。
      co_return std::optional(std::move(index.etag));
    }
    // 其他索引错误不能证明本代从未发布。
    co_return makeError(error);
  }
  // 整批失败但索引项没有具体错误时，保留更新单元的失败状态。
  co_return makeError(multiIO.status());
}

// 无法合并首块时通过数据客户端单独整块写入，并检查调用与块级结果。
CoTryTask<void> BlobDirectory::putDataChunk(const flat::UserInfo &userInfo,
                                            meta::InodeId dirId,
                                            flat::ChainId chainId,
                                            const storage::ChunkId &id,
                                            uint32_t chunkSize,
                                            uint8_t *data,
                                            uint32_t length,
                                            storage::client::IOBuffer *buffer) {
  // 单独发送也必须验证数据键归属，不能依赖索引批的检查。
  CO_RETURN_ON_ERROR(detail::validateMutationChunkId(id, detail::MutationChunkKind::Data, dirId));
  // 选择数据后端，使符合条件的完整首块仍可走直接纠删码写入。
  auto &client = *storage_;
  // 从块内零偏移发送有效长度，容量按数据布局指定，无需名称标签条件。
  auto writeIO =
      client.createWriteIO(chainId, id, 0, length, chunkSize, data, buffer, storage::UpdateFlags::PutChunk, {}, {});
  // 等待单块写调用结束，传输错误直接阻止后续发布。
  CO_RETURN_ON_ERROR(co_await client.write(writeIO, userInfo));
  // 再检查块自身的执行结果，避免把单项失败当作数据已准备完毕。
  CO_RETURN_ON_ERROR(writeIO.result.lengthInfo);
  // 只有这两层均未报告错误，索引阶段才可省略首块。
  co_return Void{};
}

// 按批执行补洞操作，在发送前校验全部目标并在返回后检查所有块。
CoTryTask<void> BlobDirectory::extendChunks(const flat::UserInfo &userInfo,
                                            meta::InodeId dirId,
                                            std::span<storage::client::TruncateChunkOp> ops) {
  // 没有待补长的切片时无需发起存储请求。
  if (ops.empty()) {
    // 空批不会改变任何数据块。
    co_return Void{};
  }
  // 先遍历整批，避免发现错误键之前已部分发出扩展请求。
  for (const auto &op : ops) {
    // 每个扩展目标都必须是当前目录下的数据块。
    CO_RETURN_ON_ERROR(detail::validateMutationChunkId(op.chunkId, detail::MutationChunkKind::Data, dirId));
  }
  // 等待数据客户端按各项的只扩展标志处理缺块和短块。
  CO_RETURN_ON_ERROR(co_await storage_->truncateChunks(ops, userInfo));
  // 批接口成功后仍须确认每个切片都已准备就绪。
  for (const auto &op : ops) {
    // 任一块报告失败就中止发布，由数据阶段回收整代。
    CO_RETURN_ON_ERROR(op.result.lengthInfo);
  }
  // 这一批没有报告扩展错误，调用方可复用操作数组。
  co_return Void{};
}

}  // namespace hf3fs::blobdir
