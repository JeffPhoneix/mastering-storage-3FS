#include <algorithm>
#include <cstring>
#include <folly/experimental/coro/Collect.h>
#include <folly/logging/xlog.h>
#include <span>

#include "client/blobdir/Internal.h"
#include "client/blobdir/PutSession.h"
#include "client/storage/StorageClientImpl.h"
#include "common/monitor/Recorder.h"

// The read side of BlobDirectory: index-record reads, stat, pinned data reads and
// directory enumeration. Everything
// here is IO-read-only — no chunk is ever created, mutated or removed by this file.

namespace hf3fs::blobdir {

using detail::decodeBlobAttr;
using detail::layoutChains;

namespace {

// the read side's size distributions, sampled on success only
// 每次 readBlob 成功都采样实际字节数，即使首读随后改选版本并丢弃试读结果。
monitor::DistributionRecorder readBytes{"blob_dir.read.bytes"};
// 每次完整列举成功后记录交给调用者的条目总数。
monitor::DistributionRecorder listEntries{"blob_dir.list.entries"};

}  // namespace

// 在已解析的链上精确读取一个名称索引，供查属性、提交冲突复查和删除共用。
CoTryTask<std::optional<BlobDirectory::BlobAttr>> BlobDirectory::readIndexRecord(const flat::UserInfo &userInfo,
                                                                                 flat::ChainId chainId,
                                                                                 const storage::ChunkId &indexId) {
  // One exact-id read of the inline index chunk: the engine answers from its meta KV
  // (no data-disk IO) and the CR client serves buffer-less reads by inline transmission.
  // Read up to the inline cap: a newer writer's larger record must come back whole, or
  // it would misread as truncation-corruption below.
  // 从偏移零读取整个内联容量，两个空指针让原始客户端提供响应空间。
  auto io = indexStorage_->createReadIO(chainId, indexId, 0, kIndexChunkSize, nullptr, nullptr);
  // 用调用方身份等待点读完成，之后才能检查响应负载。
  auto read = co_await indexStorage_->read(io, userInfo);
  // 外层调用成功仍可能有单项错误，二者需要统一处理。
  if (!read.hasError() && io.result.lengthInfo.hasError()) {
    // 把该项的失败提升为本次索引读取的错误。
    read = makeError(io.result.lengthInfo.error());
  }
  // 失败时不再访问响应字节。
  if (read.hasError()) {
    // 兼容客户端与服务端两种缺块状态，只有缺索引才表示名字不存在。
    if (isNotFound(read.error().code())) {
      // 用成功的空值区分名称缺失和读取失败。
      co_return std::nullopt;
    }
    // 保留其他错误，删除路径不能据此假定对象已消失。
    co_return makeError(read.error());
  }
  // 以下视图依赖当前读操作持有的结果缓冲。
  const auto &result = io.result;
  // 从头读取的字节数必须覆盖整个索引，不能把截断表当旧格式解释。
  if (*result.lengthInfo != result.chunkTotalLen) {  // the whole (variable-length) record, nothing beyond
    auto msg = fmt::format("blob index chunk {} has unexpected length: total {} read {}",
                           indexId,
                           result.chunkTotalLen,
                           *result.lengthInfo);
    XLOGF(DFATAL, "{}", msg);
    // 长度不一致时报告损坏，避免用部分记录指导数据寻址。
    co_return makeError(StatusCode::kDataCorruption, std::move(msg));
  }
  // 只借用实际返回的字节，不能把未填满的容量传给解码器。
  const std::string_view bytes(reinterpret_cast<const char *>(result.allocatedBuf.data.data()), *result.lengthInfo);
  // 正文、标签和副本时间来自同一次响应，避免并发替换混入另一代属性。
  auto attr = decodeBlobAttr(bytes, result.etag, indexId, result.timestamp);
  // 格式或标签错误保留原状态，不能转成名称不存在。
  CO_RETURN_ON_ERROR(attr);
  // 交还拥有布局和版本的属性，此后无需保留响应缓冲。
  co_return std::move(*attr);
}

// 按目录号、索引布局和名称取得当前已发布的属性。
CoTryTask<std::optional<BlobDirectory::BlobAttr>> BlobDirectory::statBlob(const flat::UserInfo &userInfo,
                                                                          meta::InodeId dirId,
                                                                          const meta::Layout &layout,
                                                                          std::string_view name) {
  // 统计范围包含本地寻址失败和异步点读。
  auto guard = detail::recordOp("stat");
  // 用目录号生成索引键，用名称和布局确定链。
  auto index = resolveIndex(dirId, layout, name);
  // 本地校验或路由查找失败时没有请求可发。
  if (index.hasError()) {
    // 提前结束也要把失败码记在本次属性查询上。
    guard.reportWithCode(getStatusCode(index));
    // 取址失败与成功查到空索引是不同结果。
    CO_RETURN_ERROR(index);
  }
  // 只查内联索引，无需读取任何数据块。
  auto result = co_await readIndexRecord(userInfo, index->first, index->second);
  // 名称不存在是正常的空结果，按外层状态统计。
  guard.reportWithCode(getStatusCode(result));
  // 将有值、无值和错误三种结果交给名称缓存或诊断逻辑。
  co_return result;
}

// 只读句柄在首次非空请求中选择版本，后续读取沿用同一属性快照。
CoTryTask<uint64_t> BlobDirectory::ReadSession::read(BlobDirectory &dir,
                                                     const flat::UserInfo &userInfo,
                                                     meta::InodeId dirId,
                                                     const meta::Layout &layout,
                                                     std::string_view name,
                                                     uint64_t offset,
                                                     uint8_t *data,
                                                     uint64_t length,
                                                     storage::client::IOBuffer *buffer,
                                                     ReadStat stat) {
  // 零长请求不消耗首次选版机会，也不触发属性刷新。
  if (length == 0) co_return 0;
  // 会话锁串行化首次选择，初始化期间的查询和恢复读取也持有此锁。
  auto lock = co_await mutex_.co_scoped_lock();
  // 等锁期间另一请求可能已完成选择，取得锁后再检查。
  if (pinned_) {
    // 复制属性和共享状态，解锁后仍能独立完成本次读取。
    const auto [attr, version] = *pinned_;
    // 已固定版本的请求可并行等待数据，无需占用初始化锁。
    lock.unlock();
    // 不传首读回调，异常时只诊断固定版本，不能切换到新代。
    co_return co_await dir.readBlob(userInfo, dirId, layout, name, attr, offset, data, length, buffer, {}, version);
  }

  // 在取提示前登记选择窗口，直到本次返回都保留期间发布的失效状态。
  auto selection = versions_->select();
  // FUSE 在此按名称取缓存快照，打开时保存的复查策略仍适用于这次选版。
  const auto hint = hint_();
  // 有属性才按完整版本取得共享状态，缺少提示时没有可试读的候选。
  auto candidate = hint.attr ? versions_->get(hint.attr->version()) : nullptr;
  // 保存查询确认的属性，供诊断后决定是否需要重读。
  std::optional<BlobAttr> observed;
  // 区分尚未查询与已经查过但名称不存在。
  bool queried = false;
  // 同一个查询闭包可供强制刷新、并行复查或试读异常诊断使用。
  auto query = [&]() -> CoTryTask<std::optional<BlobAttr>> {
    // 标记已发起查询，避免把诊断得到的失效再次当作未查询的竞争。
    queried = true;
    // FUSE 回调还会尝试把查询结果合入名称缓存，未提供回调时只查索引。
    auto current = stat ? co_await stat() : co_await dir.statBlob(userInfo, dirId, layout, name);
    // 查询失败不提供可用于恢复的观察值。
    CO_RETURN_ON_ERROR(current);
    // 留下当前版本的副本，空值表示名字已消失。
    observed = *current;
    // 同时将查询结果交回调用此闭包的读路径。
    co_return current;
  };
  // 强制查询分支尚未读数据，选定版本后才替换这个初值。
  Result<uint64_t> read = uint64_t{0};
  // 无提示、缓存要求刷新或其他读者已确认失效时，禁止试读提示版本。
  const bool mustQuery = !candidate || hint.needsRefresh || candidate->stale.load(std::memory_order_acquire);
  // 此分支先查索引，避免对已知不可用的候选发起数据读取。
  if (mustQuery) {
    // 等待最新属性以同时确定长度、布局和版本。
    auto current = co_await query();
    // 查询失败时还未固定版本，退出会释放会话锁和选择令牌。
    CO_RETURN_ON_ERROR(current);
    // 打开后名字消失应报告版本失效，不能当作空文件。
    if (!*current) co_return makeError(StorageClientCode::kStaleVersion, "blob name disappeared during read");
  // 提示可用但要求首读复查时，允许数据和索引查询并发。
  } else if (revalidateOnFirstRead_) {
    // 等两条路径都结束再决定是否采用缓冲中的试读数据。
    auto [current, initialRead] = co_await folly::coro::collectAll(
        // 这条查询负责提供选版依据并按需刷新上层缓存。
        query(),
        // 试读传空回调，缺块时独立复查索引，不与并行查询共写闭包状态。
        dir.readBlob(userInfo, dirId, layout, name, *hint.attr, offset, data, length, buffer, {}, candidate));
    // 先检查并行查询，查询失败时即使试读成功也不固定版本。
    CO_RETURN_ON_ERROR(current);
    // 查询确认名称消失时丢弃试读结果。
    if (!*current) co_return makeError(StorageClientCode::kStaleVersion, "blob name disappeared during read");
    // 暂存试读状态，稍后比较版本才决定是否重用。
    read = std::move(initialRead);
  } else {
    // The diagnostic query supplies recovery attributes and publishes stale on
    // the attempted version, even when recovery later succeeds.
    // 默认先按提示读取，仅缺块或切片长度不符时用查询闭包取得恢复依据。
    read = co_await dir
               .readBlob(userInfo, dirId, layout, name, *hint.attr, offset, data, length, buffer, query, candidate);
  }
  // Another reader may publish stale between the hint check and data entry.
  // That is usable version evidence, but still needs one query to select anew.
  // 提示检查后若别的读者先发布失效，数据入口可能未执行诊断就直接拒读。
  if (read.hasError() && read.error().code() == StorageClientCode::kStaleVersion && !queried && candidate &&
      candidate->stale.load(std::memory_order_acquire)) {
    // 为这次竞争补一次查询，尝试找到仍可选定的属性。
    auto current = co_await query();
    // 补查失败时返回查询错误，保留未初始化状态。
    CO_RETURN_ON_ERROR(current);
  }
  // 并行查询即使发现新版本，也只有试读成功或报版本失效时才能继续选版。
  if (read.hasError() && (read.error().code() != StorageClientCode::kStaleVersion || !observed)) {
    // 其他失败直接交回调用者，不将部分试读当成成功。
    CO_RETURN_ERROR(read);
  }

  // 优先采用查询观察值，未触发查询时沿用成功试读的提示。
  const auto attr = observed ? *observed : *hint.attr;
  // 在恢复读取之前固定属性与共享标志，即使恢复失败也不会重新选代。
  pinned_.emplace(attr, versions_->get(attr.version()));
  // 在会话锁内借用已固定的版本，供最后一次读取或失效检查使用。
  const auto &version = pinned_->second;
  // 未试读时直接读所选版本，试读后即使只有序号变化也要重读。
  if (mustQuery || attr.version() != hint.attr->version()) {
    // 从原缓冲起点按所选长度读取，若新对象更短，返回字节数以外可能仍有试读数据。
    read = co_await dir.readBlob(userInfo, dirId, layout, name, attr, offset, data, length, buffer, {}, version);
  // 若沿用试读结果，返回前再检查选择期间是否已收到失效通知。
  } else if (version->stale.load(std::memory_order_acquire)) {
    // 已固定的版本失效后本句柄不再尝试其他版本。
    co_return makeError(StorageClientCode::kStaleVersion, "blob read version is stale");
  }
  // 恢复读失败保留已固定的选择，作用域退出自动解锁。
  CO_RETURN_ON_ERROR(read);
  // 返回本次最终采用的读取字节数。
  co_return *read;
}

// 对一次指定属性的范围读取计时，首读恢复可能再次进入本接口。
CoTryTask<uint64_t> BlobDirectory::readBlob(const flat::UserInfo &userInfo,
                                            meta::InodeId dirId,
                                            const meta::Layout &layout,
                                            std::string_view name,
                                            const BlobAttr &attr,
                                            uint64_t offset,
                                            uint8_t *data,
                                            uint64_t length,
                                            storage::client::IOBuffer *buffer,
                                            ReadStat stat,
                                            std::shared_ptr<ReadVersion> version) {
  // 每次尝试独立记录，包括已知失效导致的快速返回。
  auto guard = detail::recordOp("read");
  // 等待内部切片读取和可能的索引复查完成，期间保留版本强引用。
  auto result = co_await readBlobImpl(userInfo,
                                      dirId,
                                      layout,
                                      name,
                                      attr,
                                      offset,
                                      data,
                                      length,
                                      buffer,
                                      // 交出可选诊断回调，只有数据异常时才需要它。
                                      std::move(stat),
                                      version);
  // 用最终诊断状态记录本次尝试。
  guard.reportWithCode(getStatusCode(result));
  // 仅成功结果才有可交付的字节数。
  if (!result.hasError()) {
    // 采样裁剪后的实际长度，失败时不计已写入缓冲的片段。
    readBytes.addSample(*result);
  }
  // 把完整结果交给会话选版逻辑或直接调用者。
  co_return result;
}

// 读取固定版本的指定字节区间，发生数据异常时只查明原因。
CoTryTask<uint64_t> BlobDirectory::readBlobImpl(const flat::UserInfo &userInfo,
                                                meta::InodeId dirId,
                                                const meta::Layout &layout,
                                                std::string_view name,
                                                const BlobAttr &attr,
                                                uint64_t offset,
                                                uint8_t *data,
                                                uint64_t length,
                                                storage::client::IOBuffer *buffer,
                                                ReadStat stat,
                                                const std::shared_ptr<ReadVersion> &version) {
  // 空请求无需检查版本或访问调用者的缓冲。
  if (length == 0) co_return 0;
  // 从属性同时取得 UUID 与序号，作为后续复查基准。
  const auto id = attr.version();
  // 直接按属性读取可不提供共享状态，句柄读则需验证其身份。
  if (version) {
    // 若标志属于另一版本，继续读取会错误传播失效通知。
    if (version->id != id) {
      auto message = fmt::format("blob read version ({}, {}) does not match attribute version ({}, {})",
                                 version->id.uuid,
                                 version->id.seq,
                                 id.uuid,
                                 id.seq);
      XLOGF(ERR, "{}", message);
      // 身份错配属于调用约定错误，不能通过刷新索引掩盖。
      co_return makeError(StorageClientCode::kFoundBug, std::move(message));
    }
    // 获取其他读者发布的终态，阻止继续访问已知失效的数据。
    if (version->stale.load(std::memory_order_acquire)) {
      // 快速返回时不再查索引，尚未选版的会话可自行补查。
      co_return makeError(StorageClientCode::kStaleVersion, "blob read version is stale");
    }
  }
  // 以该代记录的布局为准，缺省时才用目录索引布局。
  const auto &dataLayout = attr.dataLayoutOr(layout);
  // 先验证条带和块大小，后续切片需要执行除法。
  CO_RETURN_ON_ERROR(layoutChains(dataLayout));  // div-by-zero gate before the geometry math
  // 每块覆盖的字节数可能随写入代使用的布局而异。
  const uint32_t chunkSize = dataLayout.chunkSize;
  // 非零请求即使从文件尾开始，也要先通过可选的版本检查和数据布局校验。
  if (offset >= attr.length) {
    // 文件尾按成功读取零字节返回。
    co_return 0;
  }
  // 先用剩余长度裁剪，避免直接相加导致无符号回绕。
  const uint64_t readLen = std::min(length, attr.length - offset);
  // 排他结束位置不会越过属性中的对象长度。
  const uint64_t end = offset + readLen;
  // 起始偏移所在块是本批第一项。
  const uint64_t firstChunk = offset / chunkSize;
  // 用最后一个实际字节算末块，恰好对齐时不多读下一块。
  const uint64_t lastChunk = (end - 1) / chunkSize;
  // 在窄化块号前检查请求覆盖范围能否用十六位编码。
  if (lastChunk >= kMaxDataChunks) {  // a valid index can never promise more chunks
    auto msg = fmt::format("blob generation {} length {} exceeds the chunk index space",
                           attr.putUuid.toHexString(),
                           attr.length);
    XLOGF(DFATAL, "{}", msg);
    // 索引承诺的范围无法寻址，向调用者报告损坏。
    co_return makeError(StatusCode::kDataCorruption, std::move(msg));
  }

  // straight into the caller's registered buffer, one IO per touched chunk
  // 每个受影响块对应一个操作，结果随操作保留到批量读取结束。
  std::vector<storage::client::ReadIO> ios;
  // 首末块均包含在内，按实际块数预留空间。
  ios.reserve(lastChunk - firstChunk + 1);
  // 按对象偏移递增切片，各项写入目标缓冲中互不重叠的区域。
  for (uint64_t i = firstChunk; i <= lastChunk; i++) {
    // 用固定 UUID 和该代布局重建数据键与链，首块还可能按名称放置。
    auto chunk = resolveData(dirId, layout, attr.dataLayout, name, attr.putUuid, uint32_t(i));
    // 先解析完整批次，任何一块寻址失败都不会提交已组装的请求。
    CO_RETURN_ON_ERROR(chunk);
    // 将块号转成对象内的绝对字节起点。
    const uint64_t chunkStart = i * chunkSize;
    // 首块跳过请求偏移之前的字节。
    const uint64_t sliceBegin = std::max(offset, chunkStart);
    // 末块只读到请求末端，中间块读到各自边界。
    const uint64_t sliceEnd = std::min(end, chunkStart + chunkSize);
    // 用数据后端构造读取，使对象后端有机会选择链复制或纠删码路径。
    ios.push_back(storage_->createReadIO(chunk->first,
                                         chunk->second,
                                         // 存储接口接收块内偏移，需减去本块起点。
                                         uint32_t(sliceBegin - chunkStart),
                                         // 单项长度取请求与本块交集的字节数。
                                         uint32_t(sliceEnd - sliceBegin),
                                         // 目标地址按相对请求起点的距离推进，首块从调用方地址开始。
                                         data + (sliceBegin - offset),
                                         // 每个子区间共用调用方保持有效的注册内存。
                                         buffer));
  }

  // 等待整批完成，批级失败直接返回，成功后仍需逐项检查。
  CO_RETURN_ON_ERROR(co_await storage_->batchRead(ios, userInfo));
  // 累计实际返回字节，仅供同版本数据异常时诊断。
  uint64_t bytes = 0;
  // 暂存最后一个需要复查索引的异常，让其他硬错误仍能优先返回。
  std::optional<Status> dataError;
  // 逐项核对已完成的读结果，不能凭批次成功就交付缓冲。
  for (const auto &io : ios) {
    // 失败项没有可累加的有效长度。
    if (io.result.lengthInfo.hasError()) {
      const auto &error = io.result.lengthInfo.error();
      // Only missing data may indicate a reclaimed generation. Other read errors
      // keep their original status instead of being reclassified by an index read.
      // 除缺块外的错误不靠索引解释，直接保留存储错误。
      if (!isNotFound(error.code())) co_return makeError(error);
      // 缺块可能源于旧代被清理，留到整批检查后统一复查。
      dataError = error;
    } else {
      // 记录实际返回量，即使这一项随后被判定为短读。
      bytes += *io.result.lengthInfo;
      // An append can grow the physical tail beyond the pinned length. Validate the requested slice.
      // 只校验请求切片，物理尾块增长不影响已固定范围。
      if (*io.result.lengthInfo != io.length) {
        // 保存异常块及实际长度，供索引仍指向原版本时定位问题。
        dataError =
            Status(StatusCode::kDataCorruption,
                   fmt::format("blob data chunk {} length {} != {}", io.chunkId, *io.result.lengthInfo, io.length));
      }
    }
  }
  // 切片完整就按快照返回，本层不再查索引或重查失效标志，不能据此断定名称仍指向该版本。
  if (!dataError) co_return readLen;

  // Index and data reads are not atomic. Recheck only after an anomaly, and never
  // switch versions here: the caller must observe a failed read, not mixed data.
  // 用首读闭包或普通点查复核名字，整批异常共用一次查询。
  auto current = stat ? co_await stat() : co_await statBlob(userInfo, dirId, layout, name);
  // 复查失败无法确认版本失效，直接返回查询错误。
  CO_RETURN_ON_ERROR(current);
  // 名称消失或完整标签变化都说明原快照已非当前版本。
  if (!*current || (*current)->version() != id) {
    // 向同版本读者发布失效，未提供共享状态时只返回本次错误。
    if (version) ReadVersions::invalidate(version);
    // 让首读会话决定是否恢复，已固定的句柄则收到失效错误。
    co_return makeError(StorageClientCode::kStaleVersion, "blob version changed or deleted during read");
  }
  // 索引仍指向原版本，记录异常切片和已读总量供排查。
  auto message = fmt::format("blob {} version ({}, {}) is current but data is invalid: {} (read {}, expected {})",
                             name,
                             id.uuid,
                             id.seq,
                             dataError->describe(),
                             bytes,
                             readLen);
  XLOGF(ERR, "{}", message);
  // 同版本缺块或长度异常按内部一致性错误返回，不能当正常短读。
  co_return makeError(StorageClientCode::kFoundBug, std::move(message));
}

// 读写句柄在提交前读取自己的暂存内容，FUSE 调用方持写会话锁进入。
CoTryTask<uint64_t> BlobDirectory::PutSession::read(uint64_t offset,
                                                    uint8_t *data,
                                                    uint64_t length,
                                                    storage::client::IOBuffer *buffer) {
  // 会话关闭后本地写入视图不再可读。
  if (closed_) {
    // 已发布内容应通过已提交属性读取，不能继续使用此入口。
    co_return makeError(StatusCode::kInvalidArg, "blob put session is closed");
  }
  // 尚未写到的文件尾之外或零长请求都不触碰缓冲。
  if (offset >= length_ || length == 0) {
    // 返回零字节，与已提交对象的文件尾语义一致。
    co_return 0;
  }
  // 以写会话当前逻辑长度裁剪读取范围。
  const uint64_t readLen = std::min(length, length_ - offset);
  // 保存排他末端，供本地复制和远端切片共用。
  const uint64_t end = offset + readLen;
  // 使用会话选定的数据布局划分块边界。
  const uint32_t chunkSize = dataLayout().chunkSize;
  // Missing chunks and unwritten tails are holes before commit materializes them.
  // Only read extents that a successful write confirmed: a missing/short written
  // chunk remains an error, never silently turns into a hole.
  // 先把有效输出区填零，未写过的块与尾部空洞无需远程读取。
  std::memset(data, 0, readLen);
  // 只有请求起点落在本地首块缓冲内才有可复制部分。
  if (offset < chunk0Buf_.size()) {
    // 复制到请求末端或暂存末端中较早的位置，其余部分保留零值。
    std::memcpy(data, chunk0Buf_.data() + offset, std::min(end, uint64_t(chunk0Buf_.size())) - offset);
  }
  // 收集非首块中已经确认写入的区间。
  std::vector<storage::client::ReadIO> ios;
  // 从覆盖请求的首个非零块开始查有序写入记录，缺失块自然跳过。
  for (auto it = dataEnds_.lower_bound(std::max<uint64_t>(1, offset / chunkSize));
       // 块起点达到读取末端即可停止，后面记录不会再相交。
       it != dataEnds_.end() && uint64_t(it->first) * chunkSize < end;
       ++it) {
    // 将记录中的块号换算为对象内绝对位置。
    const uint64_t chunkStart = uint64_t(it->first) * chunkSize;
    // 避开当前请求之前的块内字节。
    const uint64_t begin = std::max(offset, chunkStart);
    // 写入记录保存块内最远结束偏移，不能向后读取未写尾部。
    const uint64_t limit = std::min(end, chunkStart + it->second);
    // 请求若仅落在本块未写尾部，则与远端有效区间无交集。
    if (begin >= limit) {
      // 保留预填的零，不为这个块创建空请求。
      continue;
    }
    // 用写会话自己的 UUID 定位数据，无需查尚未发布的索引。
    auto chunk = resolveData(it->first);
    // 无法定位已写块时不能把它当作空洞交付。
    CO_RETURN_ON_ERROR(chunk);
    // 只为交集创建读操作，结果直接覆盖目标缓冲中的相应零值。
    ios.push_back(dir_->storage_->createReadIO(chunk->first,
                                               chunk->second,
                                               // 绝对起点换算为块内偏移。
                                               uint32_t(begin - chunkStart),
                                               // 请求长度止于已确认写入的边界。
                                               uint32_t(limit - begin),
                                               // 保留前面空洞在输出中的位置。
                                               data + (begin - offset),
                                               // 注册缓冲由调用方持有到整批结束。
                                               buffer));
  }
  // 纯空洞或仅命中本地首块时跳过存储调用。
  if (!ios.empty()) {
    // 使用写会话保存的身份等待全部非首块读取。
    CO_RETURN_ON_ERROR(co_await dir_->storage_->batchRead(std::span(ios.data(), ios.size()), userInfo_));
    // 逐个验证已写区间，批次返回成功不足以证明数据完整。
    for (const auto &io : ios) {
      // 已写过的块丢失也要报错，不能按未写空洞处理。
      CO_RETURN_ON_ERROR(io.result.lengthInfo);
      // 已确认写入的范围必须完整读回。
      if (*io.result.lengthInfo != io.length) {
        // 当前代尚未发布，没有可复查的索引，短读直接报告数据损坏。
        co_return makeError(StatusCode::kDataCorruption, "short read of written blob data");
      }
    }
  }
  // 返回包含零填空洞和首块副本在内的逻辑字节数。
  co_return readLen;
}

// 为目录句柄取得一次完整列举结果，后续向内核分页由挂载端负责。
CoTryTask<std::vector<BlobDirectory::BlobEntry>> BlobDirectory::listBlobs(const flat::UserInfo &userInfo,
                                                                          meta::InodeId dirId,
                                                                          const meta::Layout &layout) {
  // 一次列举的统计覆盖全部链和全部页。
  auto guard = detail::recordOp("list");
  // 等每条链扫描结束后才交付条目集合。
  auto result = co_await listBlobsImpl(userInfo, dirId, layout);
  // 将中途任一页的错误作为整次列举状态。
  guard.reportWithCode(getStatusCode(result));
  // 失败时不会把已累积的部分条目计为完整目录。
  if (!result.hasError()) {
    // 记录实际交付条目数，不包含跳过的异常记录。
    listEntries.addSample(result->size());
  }
  // 交给调用方绑定名称和属性，或传播扫描失败。
  co_return result;
}

// 在每条索引链上独立降序翻页，直接从元数据构造目录项。
CoTryTask<std::vector<BlobDirectory::BlobEntry>> BlobDirectory::listBlobsImpl(const flat::UserInfo &userInfo,
                                                                              meta::InodeId dirId,
                                                                              const meta::Layout &layout) {
  // 只需索引布局的去重链集合，无需遍历数据布局。
  auto chains = allChains(layout);
  // 链集合不完整时不能返回看似完整的目录。
  CO_RETURN_ON_ERROR(chains);

  // 以名字长度一为下界，排除提交回执。
  const auto [begin, end] = indexNameRange(dirId);
  // 整个扫描借用原始链复制客户端读取内联索引。
  auto &client = storageFor(begin);  // the whole scan is in the index namespace

  // Per-chain cursor pagination (the list is descending, so the cursor is each page's
  // minimum id, becoming the next round's exclusive end). Every round batches all
  // still-unfinished chains into one listChunks call — the client groups the ops by node
  // internally, so the chains proceed concurrently instead of one after another.
  // 每条链独立记录未扫描部分，避免一条链的进度跳过另一条链的名字。
  struct ChainCursor {
    // 物理链号用于把下一页请求送回同一条链。
    flat::ChainId chainId;
    // 排他上界随降序分页变小，所有链共用固定下界。
    storage::ChunkId end;
  };
  // 本轮只为仍未扫完的链发出请求。
  std::vector<ChainCursor> pending;
  pending.reserve(chains->size());
  // 为每条链建立各自的初始游标。
  for (auto chainId : *chains) {
    // 首轮从目录名称区间的统一上界开始。
    pending.push_back(ChainCursor{chainId, end});
  }

  // 跨轮保存已解码条目，返回顺序不代表全局名称排序。
  std::vector<BlobEntry> entries;
  // 所有链都不再报告后续页时结束。
  while (!pending.empty()) {
    // 操作顺序与游标顺序一致，便于将响应对应到原链。
    std::vector<storage::client::ListChunksOp> ops;
    ops.reserve(pending.size());
    // 每轮重读配置，本轮所有链采用相同的页容量。
    const auto batchSize = listBatchSize_.load(std::memory_order_relaxed);
    // 每个游标只提交一个尚未访问的半开区间。
    for (const auto &cursor : pending) {
      // 使用该链自己的排他上界，避免重复读取前一页最小键。
      ops.push_back(client.createListChunksOp(cursor.chainId, begin, cursor.end, batchSize));
    }
    // 等待本轮批量列举，调用失败直接放弃部分结果。
    CO_RETURN_ON_ERROR(co_await client.listChunks(std::span(ops.data(), ops.size()), userInfo));

    // 只把仍有下一页的链移入下一轮。
    std::vector<ChainCursor> next;
    // 按请求下标取回每条链对应的范围和分页结果。
    for (size_t i = 0; i < ops.size(); i++) {
      auto &listed = ops[i].result;
      // 任一链失败都终止列举，不能将其误判为空页。
      CO_RETURN_ON_ERROR(listed.statusCode);
      // 借用响应中的元数据，页内完成解码并复制所需名称。
      const auto &metas = listed.chunkMetaVec;
      // 每个元数据项同时提供索引键、正文、版本标签和时间。
      for (const auto &meta : metas) {
        // Validate even the final page before decoding or accumulating entries.
        // Every id in [begin, end) also makes the next page's minimum strictly
        // smaller than this page's exclusive end.
        // 逐项验证当前页上下界，越界既可能混入其他目录也可能破坏游标推进。
        if (meta.chunkId < begin || !(meta.chunkId < pending[i].end)) {
          XLOGF(ERR,
                "blob dir {} list on chain {} returned chunk {} outside [{}, {})",
                dirId,
                pending[i].chainId,
                meta.chunkId,
                begin,
                pending[i].end);
          // 不接受越界结果，避免下一轮重复同一页。
          co_return makeError(StorageClientCode::kFoundBug, "listBlobs returned chunk outside requested range");
        }
        // 仅在本页响应存活期间借用键字节。
        const std::string_view id = meta.chunkId.data();
        // The scan already restricts the namespace and directory; only decode the name.
        // 这里只核对非空名称的字节数，不重做点查入口对保留名等内容的校验。
        if (id.size() <= kIndexIdOverhead || uint8_t(id[kIndexIdOverhead - 1]) != id.size() - kIndexIdOverhead) {
          XLOGF(DFATAL, "invalid blob index chunk id {}", meta.chunkId);
          // 键结构损坏时停止列举，无法可靠还原名称。
          co_return makeError(StatusCode::kDataCorruption, "invalid blob index name length");
        }
        // 即使空对象也应携带索引正文，缺失时触发诊断。
        if (meta.inlineData.empty()) {
          // Every index chunk is engine-inline and the list carries its record back
          // in inlineData — an empty record is a broken invariant, not a legal state
          XLOGF(DFATAL, "blob index chunk {} listed without inline data, skipped", meta.chunkId);
          // 若诊断后继续执行则跳过此条，不补发点查。
          continue;
        }
        // 与点读共用属性解码器，避免两条入口对版本和时间解释不同。
        auto attr = decodeBlobAttr(meta.inlineData, meta.etag, meta.chunkId, meta.timestamp);
        // 非空但不可解码的记录使整次列举失败。
        CO_RETURN_ON_ERROR(attr);
        // 复制名称并移入属性，使结果脱离本页响应的生命周期。
        entries.push_back(BlobEntry::fromAttr(std::string(id.substr(kIndexIdOverhead)), std::move(*attr)));
      }
      // 当前链已到末页时无需保留游标。
      if (!listed.moreChunksInRange) {
        // 后续轮次不再扫描这条链。
        continue;
      }
      // 声称还有结果却没有最小键时，无法缩小下一页范围。
      if (metas.empty()) {
        XLOGF(DFATAL,
              "BUG: blob dir {} list on chain {} reports more chunks but returned none",
              dirId,
              pending[i].chainId);
        // 终止无进展的分页，避免反复查询相同区间。
        co_return makeError(StorageClientCode::kFoundBug, "listBlobs made no progress");
      }
      // 取全页最小键做新上界，包括因缺正文而跳过的项。
      auto cursor = std::min_element(metas.begin(), metas.end(), [](const auto &a, const auto &b) {
                      // 比较完整二进制键，不能用解出的名称字典序代替。
                      return a.chunkId < b.chunkId;
                    })->chunkId;
      // 把更小的排他上界与原物理链一起保存。
      next.push_back(ChainCursor{pending[i].chainId, std::move(cursor)});
    }
    // 完整处理本轮后替换待查集合，释放已完成链的游标。
    pending = std::move(next);
  }
  // 将所有页积累的自有条目交回目录调用方。
  co_return entries;
}

// 为元数据服务的非递归删目录操作探测是否仍有名称。
CoTryTask<bool> BlobDirectory::containsAnyBlob(const flat::UserInfo &userInfo,
                                               meta::InodeId dirId,
                                               const meta::Layout &layout) {
  // 判空和完整列举分开统计，判空不需要读取全部页。
  auto guard = detail::recordOp("contains_any");
  // 等待按链限量探测结束，不在这里锁住并发写入。
  auto result = co_await containsAnyBlobImpl(userInfo, dirId, layout);
  // 有对象和空目录都是正常结果，只有探测失败才记录错误。
  guard.reportWithCode(getStatusCode(result));
  // 上层据此决定是否返回目录非空。
  co_return result;
}

// 只检查索引键是否存在，不解码内容或核实数据块。
CoTryTask<bool> BlobDirectory::containsAnyBlobImpl(const flat::UserInfo &userInfo,
                                                   meta::InodeId dirId,
                                                   const meta::Layout &layout) {
  // 必须覆盖所有可能放置名称的物理链。
  auto chains = allChains(layout);
  // 路由不全时不能得出目录为空的结论。
  CO_RETURN_ON_ERROR(chains);
  // 排除遗留提交回执，避免阻止空目录删除。
  const auto [begin, end] = indexNameRange(dirId);
  // 通过索引后端探测，数据残留不影响名称判空。
  auto &client = storageFor(begin);

  // one batched listChunks call: a limit-1 index-namespace probe per chain, concurrently
  // 将各链的限量探测合成一个客户端批次。
  std::vector<storage::client::ListChunksOp> ops;
  ops.reserve(chains->size());
  // 每条去重后的链都可能独自持有最后一个名字。
  for (auto chainId : *chains) {
    // 每链最多取一项，存在性判断无需继续翻页。
    ops.push_back(client.createListChunksOp(chainId, begin, end, 1));
  }
  // 等待批次完成后再逐项判断。
  CO_RETURN_ON_ERROR(co_await client.listChunks(std::span(ops.data(), ops.size()), userInfo));
  // 按结果顺序检查，遇到错误或首个非空响应就返回。
  for (const auto &op : ops) {
    // 在使用这一链的元数据前先传播其错误。
    CO_RETURN_ON_ERROR(op.result.statusCode);
    // 一条链存在索引键就足以证明目录非空。
    if (!op.result.chunkMetaVec.empty()) {
      // 无需再检查余下响应或读取索引正文。
      co_return true;
    }
  }
  // 所有探测均成功且未见名称，结论不排除随后有并发提交。
  co_return false;
}

}  // namespace hf3fs::blobdir
