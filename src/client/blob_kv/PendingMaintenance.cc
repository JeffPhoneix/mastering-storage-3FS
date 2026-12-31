#include "client/blob_kv/PendingMaintenance.h"

#include <algorithm>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/experimental/Bits.h>
#include <folly/logging/xlog.h>
#include <folly/sorted_vector_types.h>

#include "client/blob_kv/BufferRounds.h"
#include "client/blob_kv/Metrics.h"
#include "client/blob_kv/ReadBinPacker.h"

namespace hf3fs::blob_kv::maintenance {

// 为候选维护读取一页待处理任务，返回断点但不直接修改调用者进度。
CoTryTask<PendingScanPage> scanPendingPage(KeyStore &keyStore,
                                           Uuid table,
                                           const PendingScanCursor &cursor,
                                           uint32_t pageSize,
                                           const flat::UserInfo &userInfo,
                                           Deadline deadline) {
  // 先验证表标识，再生成只覆盖本表的任务键范围。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 链数本身是结束哨兵，只有超过链数或页长为零才是非法输入。
  if (pageSize == 0 || cursor.chainIndex > keyStore.chains().size()) {
    // 拒绝无效参数，避免空窗口或越界访问链数组。
    co_return makeError(StatusCode::kInvalidArg, "invalid Pending page size or chain cursor");
  }
  // 即使已到结束哨兵也先响应调用期限。
  if (deadline.expired()) co_return makeError(deadlineExceeded("Pending scan"));
  // 单独构造返回页，后续补读失败不会污染输入游标。
  PendingScanPage page;
  // 从当前链和边界开始推导下一位置。
  page.next = cursor;
  // 到达链数组尾后无需再访问 SSD。
  if (cursor.chainIndex == keyStore.chains().size()) {
    // 标记全表扫描结束，保留原结束位置。
    page.done = true;
    // 返回没有新增记录的终止页。
    co_return page;
  }
  // 取本表 Pending 前缀限定的半开区间。
  auto [rangeBegin, rangeEnd] = pendingChunkRangeForTable(table);
  // 未指定断点时从最高键开始，否则排除上一页末键。
  const auto end = cursor.end.value_or(rangeEnd);
  // 拒绝超出表范围的上界，这里允许上界等于起点。
  if (end < rangeBegin || rangeEnd < end) {
    // 错误断点不能用于读取相邻表的任务。
    co_return makeError(StatusCode::kInvalidArg, "Pending cursor is outside the table range");
  }
  // 只为游标指定的 SSD 链构造一个列举操作。
  KeyStore::ListOp listOp{.chainId = keyStore.chains()[cursor.chainIndex],
                          // 下界在本链各页间保持不变。
                          .chunkIdBegin = rangeBegin,
                          // 降序续扫通过收缩排他上界实现。
                          .chunkIdEnd = end,
                          // 限制的是发现的键数，最终可用记录可能更少。
                          .maxResults = pageSize};
  // 按用户身份等待列表完成，沿用本次维护期限。
  CO_RETURN_ON_ERROR(co_await keyStore.listChunks({&listOp, 1}, userInfo, deadline));
  // 单链失败或页序异常存放在操作状态，不能把失败当作末页。
  if (!listOp.status.isOK()) co_return makeError(std::move(listOp.status));
  // 单独保存原始键，稍后将其移交给需要条件确认的任务。
  std::vector<ChunkId> pendingIds;
  // 保持列表顺序，使键、正文、时间和补读下标始终对应。
  for (const auto &meta : listOp.results) {
    // 复制标识后仍保留列表中的内联正文供解码。
    pendingIds.push_back(meta.chunkId);
  }
  // 还有后页时底层已保证本页非空且键严格降序。
  if (listOp.moreChunksInRange) {
    // 下一页排除本页最小键，即便该项稍后解码失败也会越过它。
    page.next.end = pendingIds.back();
  } else {
    // 本链耗尽后改扫下一条链。
    ++page.next.chainIndex;
    // 新链必须从区间顶端开始，不能复用旧链末键。
    page.next.end.reset();
  }
  // 仅跨过最后一条链才向全量收集器报告结束。
  page.done = page.next.chainIndex == keyStore.chains().size();
  // 将计数和有效记录直接写进当前返回页。
  auto &scan = page.records;
  // 先记下全部发现量，后续跳过的记录仍包含在内。
  scan.numDiscovered = pendingIds.size();
  // 空页仍携带换链或结束信息，无需分配补读数组。
  if (pendingIds.empty()) co_return page;
  // Listing already carries the body and ETag of inline records; read back only the rest (non-inline, or an inline
  // body whose length disagrees with the listed length). readSlot[i] is record i's index in `reads`.
  // 每个列表位置可选地指向补读数组，未设置表示使用内联值。
  std::vector<std::optional<size_t>> readSlot(pendingIds.size());
  // 仅将正文不完整的键加入额外请求。
  std::vector<ChunkId> readIds;
  // 逐个检查当前页列表附带的数据能否直接使用。
  for (size_t i = 0; i < pendingIds.size(); ++i) {
    const auto &meta = listOp.results[i];
    // 没有正文或字节数与元数据不符都需要回源。
    if (meta.inlineData.empty() || meta.inlineData.size() != meta.length) {
      // 先记录追加前的数组长度，它就是本项的补读槽号。
      readSlot[i] = readIds.size();
      // 按登记顺序收集键，便于批读完成后按下标取回。
      readIds.push_back(pendingIds[i]);
    }
  }
  // 持有整批补读结果，保证后面的正文视图不会悬空。
  std::vector<KeyStore::ReadResult> reads;
  // 内联数据全部可用时跳过第二次 SSD 访问。
  if (!readIds.empty()) {
    // 在同一表路由和截止时间下批读不完整项。
    auto read = co_await keyStore.batchRead(table, readIds, userInfo, deadline);
    // 批调用失败则不交付已计算的新断点，调用方可重读原页。
    CO_RETURN_ON_ERROR(read);
    // 接管每项的数据缓冲区和版本标签。
    reads = std::move(*read);
  }
  // 将单项故障与非法记录的告警分别限频到十秒间隔。
  constexpr uint32_t kScanErrorLogIntervalMs = 10'000;
  // 按原列表顺序合并两种正文来源，逐项决定是否交给维护流程。
  for (size_t i = 0; i < pendingIds.size(); ++i) {
    // 默认借用列表内联字节，补读成功时再替换。
    std::string_view body = listOp.results[i].inlineData;
    // 先取列表版本标签，确认时必须使用与最终正文配套的版本。
    ETag etag = std::move(listOp.results[i].etag);
    // 槽号为零也要取补读结果，只有未分配槽的项才沿用列表正文和标签。
    if (readSlot[i]) {
      // 同一批中只有需要回源的项占用读取结果。
      auto &read = reads[*readSlot[i]];
      // 读取未返回正文时区分确认缺失与其他失败。
      if (!read.found) {
        // 列举后被并发移除的任务无需再确认，也不计作故障。
        if (read.status.code() != StorageClientCode::kChunkNotFound) {
          // 其他单项错误累计到本页跳过数，留待以后重新扫描。
          ++scan.numReadFailed;
          // 将失败原因归到本表的 Pending 维护步骤。
          recordMaintenanceIssue(table, "pending", read.status);
          XLOGF_EVERY_MS(WARN,
                         kScanErrorLogIntervalMs,
                         "Pending scan read failed: table={} id={} status={}",
                         table,
                         pendingIds[i],
                         read.status);
        }
        // 两类未命中都不使用原本不完整的列表正文。
        continue;
      }
      // 借用实际读回的完整字节，避免按旧列表长度截取新版本。
      body = std::string_view(reinterpret_cast<const char *>(read.data.data()), read.data.size());
      // 使用补读版本的标签，以免按旧标签确认新正文。
      etag = std::move(read.etag);
    }
    // A record without an ETag cannot be acknowledged, wherever the body came from.
    // 解码维护记录并检查 Pending 自身的字段约束。
    auto record = deserializePendingRecord(body);
    // 从 SSD 键独立解析表和任务标识。
    auto parsed = parsePendingChunkId(pendingIds[i]);
    // 正文或键无效、表不匹配或缺少条件删除标签时都不能交付。
    if (record.hasError() || parsed.hasError() || parsed->first != table || etag.empty()) {
      // 同一记录多处出错也只算一次无效。
      ++scan.numInvalid;
      // 优先报告正文错误，其次为键错误，最后归为表或标签损坏。
      const auto status = record.hasError() ? record.error()
                          : parsed.hasError()
                              ? parsed.error()
                              : Status(StatusCode::kDataCorruption, "Pending table mismatch or empty ETag");
      // 保留实际拒收原因供维护诊断。
      recordMaintenanceIssue(table, "pending", status);
      XLOGF_EVERY_MS(WARN,
                     kScanErrorLogIntervalMs,
                     "Pending scan rejected record: table={} id={} status={}",
                     table,
                     pendingIds[i],
                     status);
      // 跳过坏记录，继续处理同页其余任务。
      continue;
    }
    // 此处只交付可解析的任务，collectPending 还要判龄、解析历史路由并等待关联块处理成功。
    scan.items.push_back(PendingItem{.pendingChunkId = std::move(pendingIds[i]),
                                     // 保存独立的解析结果，页内临时正文随后可释放。
                                     .record = std::move(*record),
                                     // 确认时用此版本作删除条件，避免误删并发更新后的任务。
                                     .etag = std::move(etag),
                                     // 即使发生补读也沿用列表的存储时间，供未闭合分配判断年龄。
                                     .storedAt = listOp.results[i].timestamp});
  }
  // 一页处理结束，返回有效项、失败计数和建议断点。
  co_return page;
}

// 从默认游标开始物化所有链的记录，适用于需要整轮结果的调用方。
CoTryTask<PendingScanResult> scanAllPending(KeyStore &keyStore,
                                            Uuid table,
                                            uint32_t pageSize,
                                            const flat::UserInfo &userInfo,
                                            Deadline deadline) {
  // 逐页累加计数并持有全部有效记录。
  PendingScanResult result;
  // 从首链的区间顶端开始。
  PendingScanCursor cursor;
  // 空页也可能只表示当前链耗尽，循环以全局完成标志为准。
  while (true) {
    // 跨页复用身份和绝对截止时间，避免每翻一页就续期。
    auto page = co_await scanPendingPage(keyStore, table, cursor, pageSize, userInfo, deadline);
    // 任一整页失败都返回错误，调用方拿不到局部集合。
    CO_RETURN_ON_ERROR(page);
    // 发现量包含之后未能交付的键。
    result.numDiscovered += page->records.numDiscovered;
    // 单项读错跨页累计，区别于整批失败。
    result.numReadFailed += page->records.numReadFailed;
    // 数据或标签异常单列，便于区分读错和拒收。
    result.numInvalid += page->records.numInvalid;
    // 按扫描顺序转移记录，释放旧页时保留正文和确认标签。
    for (auto &item : page->records.items) result.items.push_back(std::move(item));
    // 末页也先合并再结束，避免漏掉最后一批。
    if (page->done) break;
    // 采用成功页的续扫位置，必要时切换到下一链。
    cursor = std::move(page->next);
  }
  // 返回本轮全部有效任务及不完整项计数。
  co_return result;
}

// A larger historical footer budget still requires a caller-initiated retry.
// 分阶段定位并读取各块的尾部目录，保持输出与输入块下标一致。
CoTryTask<std::vector<ReadFooterResult>> batchReadFooters(ChunkStore &chunkStore,
                                                          ChunkBufAllocator &bufferAllocator,
                                                          Uuid table,
                                                          std::span<const ChunkId> chunkIds,
                                                          std::span<const flat::ChainId> chainIds,
                                                          std::span<const FooterReadLayout> layouts,
                                                          uint32_t chunkSize,
                                                          uint32_t footerReserved,
                                                          const flat::UserInfo &userInfo,
                                                          Deadline deadline) {
  // 先校验表身份，避免将错误命名空间传给块存储。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 每个块都要有链号，布局允许整批省略或逐块提供。
  if (chunkIds.size() != chainIds.size() || (!layouts.empty() && layouts.size() != chunkIds.size())) {
    // 数组错位属于调用方内部错误，不能按错误链号发读。
    co_return makeError(StatusCode::kFoundBug, "footer chunk IDs, chains and layouts have different sizes");
  }
  // 预算至少要容纳固定尾标并小于块上限，违反约定按内部错误返回。
  CO_RETURN_ON_ERROR_WRAP(ChunkFooter::validateBudget(chunkSize, footerReserved),
                          StatusCode::kFoundBug,
                          "invalid footer read layout");
  // 每个尾读必须能放入单个注册缓冲区，且池中至少有一个缓冲区。
  if (bufferAllocator.bufSize() < footerReserved || bufferAllocator.totalCount() == 0) {
    // 缓冲池容量不足时直接拒绝，避免无效装箱或空等。
    co_return makeError(StatusCode::kInvalidArg, "footer allocator has insufficient buffer capacity");
  }
  // 已过期时不启动长度探测或尾读。
  if (deadline.expired()) co_return makeError(deadlineExceeded("maintenance footer read dispatch"));
  // 每个输入块固定一个结果槽，分轮和重试都写回原位。
  std::vector<ReadFooterResult> results(chunkIds.size());
  // 空批次直接返回，不向池申请资源。
  if (chunkIds.empty()) co_return results;

  // 保存当前采用的块长和目录长度，探测成功时可覆盖旧提示。
  std::vector<FooterReadLayout> resolved(chunkIds.size());
  // 区分依赖外部提示的首读和已经探测过的读取，限制回退次数。
  std::vector<bool> hinted(chunkIds.size(), false);
  // 收集需要先查询实际长度的输入下标。
  std::vector<size_t> unknown;
  // 按块检查提示，允许同批混合精确读取和探测。
  for (size_t i = 0; i < chunkIds.size(); ++i) {
    // 仅当提供了布局且通过表上限和预算检查时才直接采用。
    if (!layouts.empty() && layouts[i].valid(chunkSize, footerReserved)) {
      // 复制布局，后续探测不改动调用者提供的数据。
      resolved[i] = layouts[i];
      // 记下哪些块跳过了探测，只有这些块的单项错误能触发回退。
      hinted[i] = true;
    } else {
      // 缺省或不可信的长度都先向存储查询。
      unknown.push_back(i);
    }
  }
  // Both phases share buffer limits and the caller's deadline. Reserve one byte
  // per zero-length probe so even metadata-only IO has a valid, bounded buffer.
  // 同一批执行器按阶段选择零长度探测或实际尾读，共用调用期限。
  auto readBatch = [&](std::span<const size_t> indices, bool probe) -> CoTryTask<void> {
    // 当前阶段没有目标时直接结束，避免空轮分配。
    if (indices.empty()) co_return Void{};
    // 这里保存装箱需要的字节数，探测时与实际请求长度不同。
    std::vector<uint32_t> readLengths;
    // 为每个待处理下标预留一个长度槽。
    readLengths.reserve(indices.size());
    // 只为本阶段入选的块计算缓冲区需求。
    for (size_t i : indices) {
      // 探测只取存储返回的总长，无需传输正文。
      if (probe) {
        // 仍为探测保留一个有效地址，限制单个缓冲区内的操作数。
        readLengths.push_back(1);
      // 已知精确目录长度时只需覆盖目录本身。
      } else if (resolved[i].footerLength != 0) {
        // 使用通过预算检查的实际目录字节数。
        readLengths.push_back(resolved[i].footerLength);
      } else {
        // 长度未知时按预留预算取尾，短块最多读到块首。
        readLengths.push_back(std::min(resolved[i].blobLength, footerReserved));
      }
    }
    // 依次把读取区间装入固定容量的缓冲区，计划不随每轮可用数量变化。
    auto bins = planReadBins(readLengths, bufferAllocator.bufSize());
    // 每轮先限时等待首个缓冲区，再非阻塞地多取，等待时不占用上一轮资源。
    auto rounds = co_await runBufferedRounds(
        bufferAllocator,
        deadline,
        // 轮次进度按装箱数量推进，一个箱内可能对应多个块。
        bins.size(),
        // 回调接管本轮注册缓冲区，起始下标指向尚未执行的首个箱。
        [&](size_t cursor, uint32_t, std::vector<net::RDMABuf> bufs) -> CoTask<DispatchResult> {
          // 为存储客户端保留本轮可校验地址范围的缓冲区描述。
          std::vector<IOBuffer> ioBuffers;
          // 每个槽对应一项待读操作，返回后按相同顺序消费。
          std::vector<ChunkStore::ReadOpBuf> readOps;
          // 预留全部缓冲区描述后再构造指向其数据的操作。
          ioBuffers.reserve(bufs.size());
          // 将本轮注册内存包装为块存储接受的缓冲区。
          for (auto &buf : bufs) ioBuffers.emplace_back(buf);
          // 每个缓冲区承接一个箱，本轮下标从零重新开始。
          for (size_t b = 0; b < bufs.size(); ++b) {
            // 用轮次起点定位全局计划，遍历该箱的所有读取槽。
            for (const auto &slot : bins[cursor + b].slots) {
              // 从箱内读取序号经阶段下标映射回原始块号。
              const size_t i = indices[slot.readIndex];
              // 探测实际请求零字节，装箱预留的一字节不计入读取。
              const uint32_t length = probe ? 0 : readLengths[slot.readIndex];
              // 为原始块及其解析出的目标链建立读取操作。
              readOps.push_back(ChunkStore::ReadOpBuf{.chunkId = chunkIds[i],
                                                      // 探测从零开始，实际尾读从提交长度减去读取长度处开始。
                                                      .offset = probe ? 0 : resolved[i].blobLength - length,
                                                      .length = length,
                                                      // 每个操作写入所属缓冲区内预先分配的偏移。
                                                      .data = ioBuffers[b].data() + slot.offsetInBuf,
                                                      // 传递本轮缓冲区下标，供底层校验目的地址范围。
                                                      .ioBufIndex = b,
                                                      // 沿用历史路由确定的链，不能按当前版本重新映射。
                                                      .chainId = chainIds[i],
                                                      .result = Status::OK});
            }
          }
          // 等待本轮块读取完毕，底层将实际总长和逐项状态回填到操作中。
          auto dispatched = co_await chunkStore.batchReadBuf(table, readOps, ioBuffers, userInfo, deadline);
          // 确认本轮未派发时停止后续分配，不能把本轮计入完成前缀。
          if (dispatched.isNotDispatched()) co_return DispatchResult::notDispatched(dispatched.error());
          // 读取操作按建请求时的顺序线性排列。
          size_t opIndex = 0;
          // 重放相同的箱序，逐一把返回值放回输入位置。
          for (size_t b = 0; b < bufs.size(); ++b) {
            // 按本箱槽序消费对应操作，不能用全局块号直接索引本轮操作。
            for (const auto &slot : bins[cursor + b].slots) {
              // 恢复原始下标，让重试子集也能覆盖正确的槽。
              const size_t i = indices[slot.readIndex];
              // 同一块探测和尾读共用一个结果位置。
              auto &result = results[i];
              // 每消费一个槽恰好前进一个操作。
              auto &op = readOps[opIndex++];
              // 先清除上次探测或提示读取的状态，避免旧存在标记掩盖本次缺失。
              result = {};
              // 成功读取后仍需校验提交长度及目录内容。
              if (op.result.isOK()) {
                // 成功探测也能证明本次访问看到了块。
                result.exists = true;
                // 保留存储确认的完整长度，后续据此计算数据区边界。
                result.blobLength = op.blobLength;
                // 长度不足以容纳尾标以外内容或超过表上限都不可信。
                if (op.blobLength <= ChunkFooter::TRAILER_SIZE || op.blobLength > chunkSize) {
                  // 标为单块损坏，不用非法长度计算尾部偏移。
                  result.status = Status(StatusCode::kDataCorruption, "invalid committed Blob length");
                  // 继续收集同轮其他块的状态。
                  continue;
                }
                // 探测没有目录字节，只更新下一阶段使用的布局。
                if (probe) {
                  // 采用实测长度并清掉原有精确目录提示，下一次按预算读尾。
                  resolved[i] = {.blobLength = op.blobLength, .footerLength = 0};
                  // 延后到实际尾读完成后才反序列化。
                  continue;
                }
                // 实际块长变化意味着本次读取区间可能已偏离块尾。
                if (op.blobLength != resolved[i].blobLength) {
                  // 保留长度冲突错误，使用提示的项后续可以回退。
                  result.status = Status(StatusCode::kDataCorruption, "Blob length differs from Footer read layout");
                  // 不解析可能位于数据区中的字节。
                  continue;
                }
                // 在缓冲区归还前从末尾校验尾标、版本和正文并还原目录。
                auto footer = ChunkFooter::deserializeFromTail(op.data, op.length);
                // 解析成功仍要核对分配记录提供的精确字节数。
                if (footer.hasValue()) {
                  // 非零提示必须与解码后计算的完整编码大小相等。
                  if (resolved[i].footerLength != 0 && footer->wireSize() != resolved[i].footerLength) {
                    // 将不一致作为布局错误，等待去除提示后重试。
                    result.status = Status(StatusCode::kDataCorruption, "Footer length differs from Allocation");
                  } else {
                    // 结果接管目录对象，下一轮可以复用本轮注册内存。
                    result.footer = std::move(*footer);
                  }
                } else {
                  // 标明尾部格式解析失败，区别于读取或布局错误。
                  result.footerParseFailed = true;
                  // 保留底层错误，包括需要调用方扩大尾读预算的情况。
                  result.status = std::move(footer.error());
                }
              // 明确未找到时保留默认缺失状态，其他故障必须携带错误。
              } else if (op.result.code() != StorageClientCode::kChunkNotFound) {
                // 传出单项读错，防止上游把读取失败当成块已消失。
                result.status = std::move(op.result);
              }
            }
          }
          // 本轮每个槽都有终态才推进完成前缀，单块失败也属于终态。
          co_return DispatchResult::resolved();
        });
    // 本轮明确未派发时返回原始原因，之前完成的部分不作为整批结果交付。
    if (rounds.notDispatchedError) co_return makeError(std::move(*rounds.notDispatchedError));
    // 没有派发错误但计划未跑完，说明未能取得下一轮的首个缓冲区。
    if (rounds.resolvedPrefix < bins.size()) {
      // 将剩余未执行的读取报告为缓冲区等待超时。
      co_return makeError(deadlineExceeded("maintenance footer buffer allocation"));
    }
    // 全部计划已有逐项结果，批次层面完成。
    co_return Void{};
  };
  // 先为无有效布局的块发起零长度读取。
  CO_RETURN_ON_ERROR(co_await readBatch(unknown, true));
  // 汇集能确定尾部位置的原始下标。
  std::vector<size_t> toRead;
  // 按原始顺序合并直接使用提示和成功探测两组块。
  for (size_t i = 0; i < chunkIds.size(); ++i) {
    // 跳过探测已缺失或状态异常的块，保留其原有结果。
    if (hinted[i] || (results[i].exists && results[i].status.isOK())) toRead.push_back(i);
  }
  // 根据当前布局发起第一轮实际目录读取。
  CO_RETURN_ON_ERROR(co_await readBatch(toRead, false));

  // A malformed hint must not become missing/unreferenced evidence. Retry once
  // using storage's length and the normal tail budget, without trusting the hint.
  // 带提示的首读无论是单项 I/O 失败、长度冲突还是解析失败，都可去掉提示重试一次。
  std::vector<size_t> retry;
  // 检查真正进行过尾读的块，避免重复探测先前失败项。
  for (size_t i : toRead) {
    // 明确缺失的状态为成功，不触发提示回退。
    if (hinted[i] && !results[i].status.isOK()) retry.push_back(i);
  }
  // 放弃提示重新查询存储长度，沿用原始期限。
  CO_RETURN_ON_ERROR(co_await readBatch(retry, true));
  // 排除重新探测时已缺失或仍有错误的项。
  std::erase_if(retry, [&](size_t i) { return !results[i].exists || !results[i].status.isOK(); });
  // 用探测出的总长和常规预算再读一次，不循环扩大预算。
  CO_RETURN_ON_ERROR(co_await readBatch(retry, false));
  // 返回每个块最后一次尝试的结果，调用方仍需逐项检查。
  co_return results;
}

// 为候选维护和压实建立可核查的所有者目录，保留对原始键文本的借用。
Result<FooterDirectory> footerDirectory(const ReadFooterResult &read, Uuid table) {
  // 优先传出读取或解析错误，不能用缺失覆盖真实故障。
  if (!read.status.isOK()) return makeError(read.status);
  // 确认块不存在时返回未找到，交由调用者选择缺块处理路径。
  if (read.isMissing()) return makeError(StorageClientCode::kChunkNotFound, "missing owner directory");
  // 目录必须能解析、属于目标表且至少有一个成员。
  if (read.footerParseFailed || read.footer.tablePrefix != table.asStringView() || read.footer.entries.empty()) {
    // 拒绝跨表或空目录，避免由空键集推出无引用。
    return makeError(StatusCode::kDataCorruption, "invalid owner directory");
  }
  // 借用读取结果中的目录，后面返回的键视图依赖其生命周期。
  const auto &footer = read.footer;
  // 先拒绝重复所有者键，防止集合去重掩盖异常成员。
  RETURN_ON_ERROR(footer.validateUniqueKeys());
  // 取实际编码长度以确定正文和目录的分界。
  const uint64_t footerSize = footer.wireSize();
  // 相减前检查目录没有超过整个块，防止无符号下溢。
  if (footerSize > read.blobLength) return makeError(StatusCode::kDataCorruption, "footer exceeds chunk size");
  // 目录起点是成员可用范围的排他上界，之前仍可能有填充。
  const uint64_t dataEnd = read.blobLength - footerSize;
  // 键集合用于补查所有者，边界向量供成员位图定位。
  FooterDirectory directory;
  // 暂存成员的半开字节区间，稍后按物理顺序排布。
  std::vector<std::pair<uint64_t, uint64_t>> ranges;
  // 逐成员核对键、非空数据区间和分片编号。
  for (const auto &entry : footer.entries) {
    // 使用可配置的最大键长，并先验证起点以便安全计算剩余空间。
    if (validateKey(entry.key, kMaxConfigurableKeyLen).hasError() || entry.size == 0 || entry.offset > dataEnd ||
        // 长度不能侵入目录，分片总数须为正且下标从零开始。
        entry.size > dataEnd - entry.offset || entry.partCount == 0 || entry.partIndex >= entry.partCount) {
      // 任一非法成员都会使整份目录无法作为引用核查依据。
      return makeError(StatusCode::kDataCorruption, "invalid footer entry");
    }
    // 借用成员键，后续与调用方提示合并查重。
    directory.keys.insert(entry.key);
    // 保存合法的起止位置，结束位置不含在该成员内。
    ranges.emplace_back(entry.offset, entry.offset + entry.size);
  }
  // 按起点排序，使相邻检查能识别重叠并确定成员位序。
  std::sort(ranges.begin(), ranges.end());
  // 从零开始还能发现首个成员之前的空洞。
  uint64_t end = 0;
  // 只要发现一处间隙，整组边界就不能直接表示各成员。
  bool contiguous = true;
  // 按物理次序将本段起点与上一段终点比较。
  for (auto [begin, next] : ranges) {
    // 起点落在前段内部意味着两成员共享字节。
    if (begin < end) {
      // 重叠直接拒绝，不能用这些偏移计算独立成员用量。
      return makeError(StatusCode::kDataCorruption, "overlapping footer entries");
    }
    // 允许间隙存在，但记住边界已无法连续表示所有成员。
    contiguous &= begin == end;
    // 先依次记录各段起点，连续时下一起点也就是上一终点。
    directory.offsets.push_back(begin);
    // 更新下一轮比较基准，末轮留下数据成员的最终结束位置。
    end = next;
  }
  // 补上最后一个排他终点，末尾填充不计入成员。
  directory.offsets.push_back(end);
  // 有空洞仍可按键核算存活字节，但候选登记和压实都不能用空边界生成退役位图。
  if (!contiguous) directory.offsets.clear();
  // 返回校验后的目录，调用方须在读取结果有效期内消费键视图。
  return directory;
}

namespace {

// 在通用解码之后追加引用核查所需的历史路由和位置约束。
Status validateKeyRecordForInspection(const KeyRecord &record, uint32_t chunkSize) {
  // 外置值有物理位置时必须能指定写入版本，空位置无需解析链表。
  if (!record.locations.empty() && record.chunkChainTableVersion == 0) [[unlikely]] {
    // 缺少版本时无法判断引用实际落在哪条链。
    return Status(StatusCode::kDataCorruption, "invalid owner value or route");
  }
  // 只在当前键内记录见过的块 UUID，防止同一块被重复计量。
  folly::F14FastSet<std::string_view> chunks;
  // 逐个验证该键的全部位置，不能只检查当前目标块。
  for (const auto &loc : record.locations) {
    // 要求固定宽度的块标识、非空片段和不超表上限的起点。
    if (loc.chunkUuid.size() != sizeof(Uuid) || loc.size == 0 || loc.offset > chunkSize ||
        // 用剩余长度检查越界，并拒绝同一键重复指向一个块。
        loc.size > chunkSize - loc.offset || !chunks.insert(loc.chunkUuid).second) {
      // 位置不可靠时禁止给出完整用量，外层仍保留已解码的引用证据。
      return Status(StatusCode::kDataCorruption, "invalid owner locations");
    }
  }
  // 通过基本检查后仍需在目标块上核对实际链和目录边界。
  return Status::OK;
}

// 批量解析历史链并共享键读取，外层传递批次错误，内层逐块保留结论。
CoTryTask<std::vector<Result<ChunkInspection>>> inspectChunks(KeyStore &keyStore,
                                                              ChunkStore &chunkStore,
                                                              ChunkBufAllocator &bufferAllocator,
                                                              Uuid table,
                                                              std::span<const ChunkInspectionRequest> requests,
                                                              const flat::RoutingInfo *routing,
                                                              const TableConfig &config,
                                                              const flat::UserInfo &userInfo,
                                                              Deadline deadline) {
  // 调用预算已耗尽时不再开始路由或读取。
  if (deadline.expired()) co_return makeError(deadlineExceeded("Chunk inspection"));

  // 结果与输入请求一一对应，路由失败也占据原下标。
  std::vector<Result<ChunkInspection>> result;
  // 只有成功定位的项才能进入引用和目录检查。
  std::vector<size_t> routedIndices;
  // 另记允许先查提示键的请求，完整核查模式不走捷径。
  std::vector<size_t> hintIndices;
  // 逐请求核对所属链表和历史版本，个别路由失败不影响其他项。
  for (const auto &request : requests) {
    // 请求必须属于配置指定的 HDD 链表。
    if (request.tableId != config.chunk_chain_table_id()) {
      // 在当前结果槽保存路由错误，避免访问错误的物理链。
      result.push_back(makeError(StorageClientCode::kRoutingError, "Chunk must use the expected chain table"));
      // 跳过该项后续读取，仍为下一请求保留正确下标。
      continue;
    }
    // 从同一份路由中寻找指定历史版本，缺路由、零版本或空链集均不可用。
    const auto *chainTable = ChunkStore::findHistoricalChainTable(routing, request.tableId, request.version);
    // 无历史链表时不能用最新映射猜测旧块位置。
    if (!chainTable) {
      // 为该请求记录缺少历史路由的原因。
      result.push_back(makeError(StorageClientCode::kRoutingError, "Chunk historical route unavailable"));
      // 不将路由失败的请求加入已定位集合。
      continue;
    }
    // 结合业务表 UUID 与块 UUID 构造真实存储键。
    auto id = makeBlobId(table, request.uuid);
    // 用历史版本的链数计算映射下标，扩容后仍按旧布局找块。
    const size_t index = chunkStore.chainMapper()->mapToIndex(table, id, chainTable->chains.size());
    // 保存解析出的链号与键，供后面同当前引用的落点比较。
    result.push_back(ChunkInspection{.chunk = {.id = std::move(id), .chainId = chainTable->chains[index]}});
    // 记录刚写入的槽位，后续所有子集都通过它回填。
    routedIndices.push_back(result.size() - 1);
    // 只对明确允许提示优先的请求先读 SSD 键。
    if (request.checkMode == PendingCheckMode::kHintKeysFirst) hintIndices.push_back(result.size() - 1);
  }
  // 没有可路由请求时直接返回逐项错误，省去所有存储访问。
  if (routedIndices.empty()) co_return result;

  // Views borrow records and footers for this batch. Reuse hint reads during
  // full inspection; ordered traversal keeps error selection deterministic.
  // 为每个块维护独立有序键集，借用提示和稍后读取的目录字符串。
  std::vector<folly::sorted_vector_set<std::string_view>> keysToCheck(result.size());
  // 路由成功后才收集该请求的提示键。
  for (const auto i : routedIndices) {
    // 先排序去重，重复提示只计作一个待核查的键。
    keysToCheck[i] = folly::sorted_vector_set<std::string_view>(requests[i].keys.begin(), requests[i].keys.end());
  }
  // 缓存一次读取的正文与状态，允许同时保留可解析记录和位置校验错误。
  struct KeyRecordRead {
    // 无值可能是确实缺键，也可能是未能读取或解码，需结合状态判断。
    std::optional<KeyRecord> record;
    // 默认成功配合空记录表示明确缺键。
    Status status = Status::OK;
  };
  // 同表同键在整批和两个检查阶段之间共用第一次读取结果。
  folly::F14FastMap<std::string_view, KeyRecordRead> keyRecords;
  // 仅为指定请求集合补读尚未缓存的键，批调用失败立即中止检查。
  auto readKeyRecords = [&](std::span<const size_t> indices) -> CoTryTask<void> {
    // 暂存各块新发现的键，跨块重复项稍后统一合并。
    std::vector<std::string_view> unread;
    // 当前阶段只遍历需要检查的块下标。
    for (const auto i : indices) {
      // 在每个块的提示与成员并集中寻找新增键。
      for (const auto key : keysToCheck[i]) {
        // 已缓存的缺失和错误也不重复读取，避免两阶段使用不同观察。
        if (!keyRecords.contains(key)) unread.push_back(key);
      }
    }
    // 所有键都已命中缓存时直接结束该阶段。
    if (unread.empty()) co_return Void{};
    // 跨块去重并固定次序，便于与按请求下标返回的结果配对。
    const folly::sorted_vector_set<std::string_view> keys(std::move(unread));
    // SSD 请求需要的是带表前缀的 MetaChunk 键。
    std::vector<ChunkId> keyIds;
    // 按有序键集的顺序生成存储标识。
    for (const auto key : keys) keyIds.push_back(makeMetaChunkId(table, key));
    // 在原期限内批读当前键记录，后续按其位置判断引用是否仍有效。
    auto reads = co_await keyStore.batchRead(table, keyIds, userInfo, deadline);
    // 整批失败时缓存不完整，不能继续按键查找。
    CO_RETURN_ON_ERROR(reads);
    // 用与构造请求相同的有序迭代器配对返回项。
    auto key = keys.begin();
    // 每个读取结果都要生成缓存项，即使没有正文。
    for (auto &read : *reads) {
      // 先登记当前键再前进，错误分支也不会错位。
      KeyRecordRead &keyRead = keyRecords[*key++];
      // 无正文时检查是否明确未找到。
      if (!read.found) {
        // 确认不存在保留成功空记录，其余故障使涉及此键的用量未知。
        if (read.status.code() != StorageClientCode::kChunkNotFound) keyRead.status = std::move(read.status);
        // 不对空结果执行解码。
        continue;
      }
      // 从读回字节恢复键记录，并检查墓碑及内联值约束。
      auto value =
          decodeMetaChunkRecord(std::string_view(reinterpret_cast<const char *>(read.data.data()), read.data.size()));
      // 无法还原记录时不再猜测其物理位置。
      if (value.hasError()) {
        // 保存解码错误，稍后传播给每个依赖此键的块。
        keyRead.status = std::move(value.error());
      } else {
        // 再检查历史版本、位置范围和块标识唯一性。
        keyRead.status = validateKeyRecordForInspection(*value, config.chunk_size());
        // 即使位置校验失败也保留正文，防止丢掉指向目标 UUID 的证据。
        keyRead.record = std::move(*value);
      }
    }
    // 所有请求键都有缓存槽后，引用检查才能按键直接查找。
    co_return Void{};
  };
  // 在提示阶段或完整阶段重新计算单块引用，可用的数据终点来自有效目录。
  auto inspectChunkReferences = [&](size_t i, std::optional<uint64_t> dataEnd) {
    // 调用者仅传入已解析路由的结果下标。
    auto &inspection = *result[i];
    // 收集当前键记录指向本块的半开区间，稍后检查重叠。
    std::vector<std::pair<uint64_t, uint64_t>> ranges;
    // 引用统计写回原请求的结果槽。
    auto &references = inspection.references;
    // 完整阶段会重扫提示键，先清零命中数避免重复累加。
    references.numKeysReferencingChunk = 0;
    // 以去重键集计检查量，包含缺失和失败的读取。
    references.numKeysChecked = keysToCheck[i].size();
    // 按键序消费缓存，使多个错误的覆盖顺序固定。
    for (const auto &key : keysToCheck[i]) {
      // readKeyRecords() inserts every requested key, including missing/error results; dispatch failure returns early.
      // 派发成功时缺键也有对应缓存项，无需另发请求。
      const KeyRecordRead &keyRead = keyRecords.at(key);
      // 将单键故障传到块级状态，同时继续寻找其他正向引用。
      if (!keyRead.status.isOK()) inspection.status = keyRead.status;
      // 没有可解析正文就没有位置可比较，已记录的错误仍生效。
      if (!keyRead.record) continue;
      // 按键记录是否命中，避免重复位置增加命中键数。
      bool keyReferences = false;
      // 多段值可能分布在不同块，逐段确认实际目标。
      for (const auto &loc : keyRead.record->locations) {
        // 其他块的范围和路由不计入本块。
        if (loc.chunkUuid != requests[i].uuid.asStringView()) continue;
        // 先保留 UUID 命中，再判断它是否能被可靠定位。
        keyReferences = true;
        // 当前键可能在另一个链表版本下写入，需独立解析版本号。
        const auto referenceVersion =
            flat::ChainTableVersion(static_cast<uint32_t>(keyRead.record->chunkChainTableVersion));
        // 依据键记录自身的链表编号和版本恢复引用落点。
        const auto *referenceTable = ChunkStore::findHistoricalChainTable(
            routing,
            flat::ChainTableId(static_cast<uint32_t>(keyRead.record->chunkChainTableId)),
            referenceVersion);
        // 引用历史不可用时无法证明它指向同一物理链。
        if (!referenceTable) {
          // 记录路由异常，保留前面已经发现的引用。
          inspection.status = Status(StorageClientCode::kRoutingError, "current reference route is unavailable");
        // 按引用版本重新映射同一块键，版本不同但落点相同仍可接受。
        } else if (referenceTable->chains[chunkStore.chainMapper()->mapToIndex(table,
                                                                               inspection.chunk.id,
                                                                               referenceTable->chains.size())] !=
                   inspection.chunk.chainId) {
          // 相同 UUID 指向不同链时，将目录与当前记录的不一致报告为损坏。
          inspection.status = Status(StatusCode::kDataCorruption, "current reference resolves to a different chain");
        // 只有确认引用落在同一条链后，缺块才构成疑似数据丢失。
        } else if (inspection.hddMissing) {
          // 单列缺失数据仍被引用的情况，供调用者区分过期提示。
          inspection.referencedDataMissing = true;
          // 分次观察存在竞态，先报告异常而不据此认定可以回收。
          inspection.status = Status(StatusCode::kDataCorruption, "current reference points to a missing blob");
        }
        // 已知目录起点时再按实际提交长度收紧范围，先检查起点避免下溢。
        if (dataEnd && (loc.offset > *dataEnd || loc.size > *dataEnd - loc.offset)) {
          // 指到目录区域的值不能计入可信存活用量。
          inspection.status = Status(StatusCode::kDataCorruption, "current reference overlaps the footer");
        }
        // 只收集通过键记录基本校验的区间，块级错误稍后阻止发布用量。
        if (keyRead.status.isOK()) {
          // 扩宽后计算排他终点，方便排序和对照物理成员。
          ranges.emplace_back(static_cast<uint64_t>(loc.offset),
                              static_cast<uint64_t>(loc.offset) + static_cast<uint64_t>(loc.size));
        }
      }
      // 同一键有多个匹配位置也只贡献一次正向引用。
      references.numKeysReferencingChunk += keyReferences;
    }
    // 按数据起点排序，供重叠检查及与连续目录顺序比对。
    std::sort(ranges.begin(), ranges.end());
    // 保存前一存活区间的排他终点，相接的区间允许共存。
    uint64_t previousEnd = 0;
    // 按当前键记录的区间长度求和，是否逐段吻合目录成员另在生成退役位图时判断。
    uint64_t liveBytes = 0;
    // 逐段核算当前记录实际覆盖的字节。
    for (const auto &[begin, end] : ranges) {
      // 当前起点小于上个终点会重复使用同一段字节。
      if (begin < previousEnd) {
        // 标记数据损坏，阻止发布可能重复累计的总量。
        inspection.status = Status(StatusCode::kDataCorruption, "overlapping current references");
      }
      // 按半开区间长度累加，只有整体状态成功时才会对外给出。
      liveBytes += end - begin;
      // 留下本段终点供下一个区间比较。
      previousEnd = end;
    }
    // 任一键命中都优先保留有引用结论，即使同时出现检查错误。
    if (references.numKeysReferencingChunk != 0) {
      // 提示优先模式可用此证据提前保护目标块。
      references.state = ReferenceState::kReferenced;
    // 没有命中时必须已取得有效目录并且检查无错，才能排除所有者。
    } else if (inspection.footerOffsets && inspection.status.isOK()) {
      // 完整排查确认没有当前键引用目标块。
      references.state = ReferenceState::kUnreferenced;
    }
    // Without a valid Footer or with any inspection error, leave liveBytes unknown, even if keys were read.
    // 有效目录和无错误状态共同保证已检查全部已知所有者。
    if (inspection.footerOffsets && inspection.status.isOK()) {
      // 发布实际用量，零表示完整检查后没有存活字节。
      references.liveBytes = liveBytes;
      // 取按物理位置排序的成员边界以核对提示位。
      const auto &offsets = *inspection.footerOffsets;
      // 目录有空洞时仍保留用量，但不能按连续成员推导位图。
      if (offsets.empty()) return;
      // 用单调下标依次匹配已排序的存活区间。
      size_t liveIndex = 0;
      // 相邻两个边界定义一个完整成员，最后的排他终点不单独占位。
      for (size_t entry = 0; entry + 1 < offsets.size(); ++entry) {
        // 只有引用的首尾都与当前成员相同才允许消去对应提示。
        if (liveIndex < ranges.size() && ranges[liveIndex].first == uint64_t(offsets[entry]) &&
            ranges[liveIndex].second == uint64_t(offsets[entry + 1])) {
          // 已匹配的存活区间无需再同后续成员比较。
          ++liveIndex;
          // 清掉仍被引用的成员位，保留尚无引用的提示项。
          folly::Bits<uint64_t>::clear(references.unreferencedHintEntries.data(), entry);
        }
      }
      // Legacy hints can only become deletion bits when references match whole Footer entries.
      // 任一区间未匹配整段成员就清空位图，保留字节数，但 inspectUnreferenced 会拒绝这次退役。
      if (liveIndex != ranges.size()) references.unreferencedHintEntries.clear();
    }
  };

  // 先批读允许快速判定的提示键，全量模式留待目录到齐。
  CO_RETURN_ON_ERROR(co_await readKeyRecords(hintIndices));
  // 尚不知道数据终点，此阶段只能确认命中，不能给出完整用量。
  for (const auto i : hintIndices) inspectChunkReferences(i, std::nullopt);

  // HintKeysFirst can protect a Chunk without checking all its members: skip its Footer and leave liveBytes nullopt.
  // AllKeys bypasses this shortcut; unknown/error results still read the Footer.
  // 为仍需要 HDD 核查的请求构建紧凑数组。
  std::vector<ChunkId> ids;
  // 目标链与块键一一对应，沿用历史映射。
  std::vector<flat::ChainId> chains;
  // 保存紧凑数组到原始请求的反向映射。
  std::vector<size_t> footerIndices;
  // 布局提示也必须按相同顺序筛选。
  std::vector<FooterReadLayout> layouts;
  // 遍历成功定位的请求，决定是否可以省去读目录。
  for (const auto i : routedIndices) {
    // 读取提示阶段留下的状态与引用证据。
    const auto &inspection = *result[i];
    // 只有无错的正向命中才能提前结束，未命中或有错误仍需检查目录。
    if (inspection.references.state == ReferenceState::kReferenced && inspection.status.isOK()) continue;
    // 收集尚未完成核查的物理块键。
    ids.push_back(inspection.chunk.id);
    // 使用该键解析出的历史链发起读取。
    chains.push_back(inspection.chunk.chainId);
    // 后面按此下标把目录和缺失标志写回原请求。
    footerIndices.push_back(i);
    // 布局来自同一请求，可能省去一次总长探测。
    layouts.push_back(requests[i].layout);
  }
  // 全部请求都已通过提示命中时无需申请 HDD 缓冲区。
  if (ids.empty()) co_return result;
  // 等待剩余块的目录读取，使用表配置的块上限和尾部预算。
  auto footers = co_await batchReadFooters(chunkStore,
                                           bufferAllocator,
                                           table,
                                           ids,
                                           chains,
                                           layouts,
                                           config.chunk_size(),
                                           config.footer_reserved(),
                                           userInfo,
                                           deadline);
  // 整批未完成时传出错误，不能把未执行槽解释成缺失。
  CO_RETURN_ON_ERROR(footers);
  // 各块独立保存可选的数据区终点，缺块或坏目录时保持未知。
  std::vector<std::optional<uint64_t>> dataEnds(result.size());
  // 按尾读批次次序检查逐块结果。
  for (size_t j = 0; j < footerIndices.size(); ++j) {
    // 从压缩后的批次位置恢复原请求号。
    const auto i = footerIndices[j];
    // 将目录证据合入先前的提示检查结果。
    auto &inspection = *result[i];
    // 保持读取结果存活，后续键集合会借用其中的字符串。
    const auto &read = (*footers)[j];
    // 仅确认未找到才标记物理缺失，普通读取失败另走错误路径。
    inspection.hddMissing = read.isMissing();
    // 核实目录归属和成员区间，再决定能否扩大检查键集。
    auto directory = footerDirectory(read, table);
    // 无有效目录时仍可利用已有提示查找正向引用。
    if (directory.hasError()) {
      // 缺块本身只置 hddMissing，若提示键仍指向同链同块，后续核查才会报数据损坏。
      if (!inspection.hddMissing) inspection.status = std::move(directory.error());
    } else {
      // 用实际目录长度推导负载上界，检查当前引用是否侵入目录。
      dataEnds[i] = read.blobLength - read.footer.wireSize();
      // 保存已验证布局，后续键读取失败也不改变这次物理观察。
      inspection.layout = {read.blobLength, static_cast<uint32_t>(read.footer.wireSize())};
      // 移交目录边界，有值的空数组仍表明目录有效但成员不连续。
      inspection.footerOffsets = std::move(directory->offsets);
      // 通过结果槽中的边界确定每个提示成员的位号。
      const auto &offsets = *inspection.footerOffsets;
      // 仅连续布局支持按相邻边界定位成员。
      if (!offsets.empty()) {
        // 此时先建立提示候选集合，完整核查后再去掉存活成员。
        auto &unreferenced = inspection.references.unreferencedHintEntries;
        // 按成员数向上取整分配位图，初始没有任何退役提示。
        unreferenced.assign(folly::Bits<uint64_t>::blockCount(offsets.size() - 1), 0);
        // keysToCheck still contains only request hints; an unrelated absent owner is not a deletion hint.
        // 在加入全部目录键之前遍历原成员，保留原始提示范围。
        for (const auto &entry : read.footer.entries) {
          // 结算未闭合分配时全选，否则只标记请求明确指出的键。
          if (!requests[i].hintAllFooterKeys && !keysToCheck[i].contains(entry.key)) continue;
          // 通过有序边界查出物理位次，不能假定目录原顺序就是偏移顺序。
          const auto offset = std::lower_bound(offsets.begin(), offsets.end(), entry.offset);
          // 先标记可能已失去引用的成员，后续完整匹配会清除存活位。
          folly::Bits<uint64_t>::set(unreferenced.data(), offset - offsets.begin());
        }
      }
      // 位图初始化完成后再加入全部所有者键，以免把普通成员误当提示。
      keysToCheck[i].insert(directory->keys.begin(), directory->keys.end());
    }
  }
  // 只补读首轮未缓存的键，目录不可用时也检查现有提示。
  CO_RETURN_ON_ERROR(co_await readKeyRecords(footerIndices));
  // 用扩充后的键集合重算证据，按各块实际数据终点验证范围。
  for (const auto i : footerIndices) inspectChunkReferences(i, dataEnds[i]);
  // 返回按请求顺序排列的结果，块内错误不会抹去已观察到的引用。
  co_return result;
}

}  // namespace

// 向候选维护提供单块入口，复用批量检查的路由、读取与判断规则。
CoTryTask<ChunkInspection> inspectChunk(KeyStore &keys,
                                        ChunkStore &chunks,
                                        ChunkBufAllocator &allocator,
                                        Uuid table,
                                        const ChunkInspectionRequest &request,
                                        const TableConfig &config,
                                        const flat::UserInfo &user,
                                        Deadline deadline) {
  // 验证业务表后才把 UUID 编入 Blob 和元数据键。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 在访问存储前检查表的块容量与尾部预算约束。
  CO_RETURN_ON_ERROR(ChunkFooter::validateBudget(config.chunk_size(), config.footer_reserved()));
  // 持有管理客户端的路由对象跨越挂起点，确保内部借用指针在核查期间有效。
  const auto routing = chunks.mgmtdClient().getRoutingInfo();
  // 键存储负责查当前引用，块存储和调用方缓冲池负责读取物理目录。
  auto result = co_await inspectChunks(keys,
                                       chunks,
                                       allocator,
                                       table,
                                       // 借用单个请求形成长度为一的批次，等待完成前请求及提示文本必须有效。
                                       {&request, 1},
                                       // 缺少路由时传空指针，历史链表查询会返回对应请求的路由错误。
                                       routing ? routing->raw().get() : nullptr,
                                       config,
                                       user,
                                       deadline);
  // 先传出批次级失败，避免访问不存在的结果向量。
  CO_RETURN_ON_ERROR(result);
  // 移出唯一结果，保留该项的路由错误或带检查状态的块观察。
  co_return std::move(result->front());
}

}  // namespace hf3fs::blob_kv::maintenance
