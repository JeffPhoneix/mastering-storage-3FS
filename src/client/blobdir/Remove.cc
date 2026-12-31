#include <algorithm>
#include <array>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <span>

#include "client/blobdir/BlobDirectory.h"
#include "client/blobdir/Internal.h"
#include "client/blobdir/MutationGuard.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/monitor/Recorder.h"

// The deletion side of BlobDirectory: single-blob removal, the GC prefix sweeps
// (removeDirChunks) and their chunk-granular primitives, plus the
// best-effort generation cleanup shared by the put path (PutSession in Write.cc) and
// removeBlob.

namespace hf3fs::blobdir {
namespace {

// Every generation-cleanup site is best-effort (the error is logged and swallowed —
// leftovers age into the scrub set-diff): this counter is the only signal
// that cleanups are failing and garbage is accumulating.
// 代际清理失败不会改变上层结果，通过此计数观察残留风险。
monitor::CountRecorder cleanupFailedCount{"blob_dir.cleanup_failed"};

// One guarded-delete round of removeBlob lost to a concurrent rebind of the same name
// (ETagMismatch) and re-ran the read → remove — the delete-side twin of
// blob_dir.commit.cas_conflict.
// 每次标签竞争都计数，包括达到尝试上限的最后一轮。
monitor::CountRecorder removeCasRetry{"blob_dir.remove.cas_retry"};

// Logical objects removed by generation cleanup and whole-directory prefix sweeps.
// 汇总成功清理返回的逻辑块数量，不代表物理空间已释放。
monitor::CountRecorder removedChunks{"blob_dir.removed_chunks"};
// 仅按名删除确认移除索引时增加对象数。
monitor::CountRecorder removedBlobs{"blob_dir.removed_blobs", monitor::instanceTagSet("remove")};
// 按被删除索引的逻辑长度统计，与实际回收的数据块数无关。
monitor::CountRecorder removedBlobBytes{"blob_dir.removed_blob_bytes", monitor::instanceTagSet("remove")};

// Successful whole-directory sweeps only; index and data paging rounds are separate.
// 完整目录清理成功后分别统计两个命名空间的轮数。
monitor::DistributionRecorder removeDirRounds{"blob_dir.remove_dir.rounds"};
// All attempted rounds, including errors; includes listing, updates and client retries.
// 轮次耗时覆盖异步等待和错误退出，单代清理不采样。
monitor::LatencyRecorder removeDirRoundLatency{"blob_dir.remove_dir.round_latency"};
// 索引侧轮次包含名称和提交回执。
const auto indexTag = monitor::instanceTagSet("index");
// 数据侧轮次覆盖历史布局上的逻辑数据。
const auto dataTag = monitor::instanceTagSet("data");

}  // namespace

// 为替换、放弃写入和按名删除执行尽力清理，调用方须先确认该代可回收。
CoTask<void> BlobDirectory::cleanupGeneration(const flat::UserInfo &userInfo,
                                              meta::InodeId dirId,
                                              const meta::Layout &layout,
                                              const std::optional<meta::Layout> &dataLayout,
                                              std::string_view name,
                                              const Uuid &putUuid,
                                              uint64_t length) {
  // 等待指定 UUID 的数据范围清理，名称与长度用于缩小访问链集合。
  auto cleanup = co_await removeGeneration(userInfo,
                                           dirId,
                                           layout,
                                           dataLayout,
                                           name,
                                           putUuid,
                                           length,
                                           // 本次清理只读一次批量上限，后续各轮沿用相同值。
                                           removeBatchSize_.load(std::memory_order_relaxed));
  // 失败时部分链可能已删完，不能据此回滚已完成的索引操作。
  if (cleanup.hasError()) {
    // 计数并记录目录、名称和代际，方便追查残留。
    cleanupFailedCount.addSample(1);
    XLOGF(WARN, "blob {}/{} generation {} cleanup failed: {}", dirId, name, putUuid.toHexString(), cleanup.error());
  }
  // 不把数据清理错误传回已经完成发布或删除的调用者。
  co_return;
}

// 按名删除返回实际移除的代际，挂载端据此决定是否解绑缓存。
CoTryTask<std::optional<Uuid>> BlobDirectory::removeBlob(const flat::UserInfo &userInfo,
                                                         meta::InodeId dirId,
                                                         const meta::Layout &layout,
                                                         std::string_view name) {
  // 将冲突重试和后续数据清理都计入一次删除耗时。
  auto guard = detail::recordOp("remove");
  // 等待条件删除结束，区分删除成功、未删除和操作失败。
  auto result = co_await removeBlobImpl(userInfo, dirId, layout, name);
  // 记录对外结果，内部尽力清理失败另有计数。
  guard.reportWithCode(getStatusCode(result));
  // 空值在普通 unlink 和 USRBIO 删除中映射为未找到，删除会话则按目标已不存在收尾。
  co_return result;
}

// 用索引标签绑定本轮读取和删除，防止误清理其他代的数据。
CoTryTask<std::optional<Uuid>> BlobDirectory::removeBlobImpl(const flat::UserInfo &userInfo,
                                                             meta::InodeId dirId,
                                                             const meta::Layout &layout,
                                                             std::string_view name) {
  // 同名替换沿用相同键和链，只需在循环外解析一次。
  auto index = resolveIndex(dirId, layout, name);
  // 名称或路由错误时尚未修改存储。
  CO_RETURN_ON_ERROR(index);
  // 保留地址对用于每次重新读取及其后的条件更新。
  const auto &[chainId, indexId] = *index;

  // Read → guarded-remove loop: the remove is conditional on the read
  // generation's etag, so whichever generation it deletes is exactly the one whose data
  // chunks we then clean — a concurrent rebind of the name (replace or delete+create)
  // can only make the CAS miss, never make us delete a generation we did not observe and
  // then clean a different one's data.
  // 按名删除只在标签冲突时重读，下一轮可删除刚替换上来的另一代。
  for (uint32_t attempt = 0;; attempt++) {
    // 读取同一条索引中的 UUID、长度与布局，供删除成功后成套使用。
    auto record = co_await readIndexRecord(userInfo, chainId, indexId);
    // 无法确认索引内容时绝不尝试无条件删除。
    CO_RETURN_ON_ERROR(record);
    // 名称原本不存在或上次冲突后已被别人删除。
    if (!record->has_value()) {
      // 空结果表示本调用没有可用于解绑的已删代际。
      co_return std::nullopt;  // the name does not exist (or a concurrent delete won)
    }
    // 下方只用 16 字节 UUID 构造删除条件，无法匹配格式二标签中额外的 8 字节序号。
    if ((*record)->versionedETag()) {
      // 拒绝修改格式二对象，保留其索引和数据。
      co_return makeError(StatusCode::kNotSupported, "cannot remove a blob with a versioned etag");
    }
    // 复制本轮读到的 UUID，后续清理和返回值都以它为准。
    const Uuid generation = (*record)->putUuid;

    // Removing the index is the linearization point: the name disappears here.
    // 用同一 UUID 作为预期标签，存储端成功移除索引时名称才消失。
    auto removed = co_await removeIndexRecord(userInfo, dirId, chainId, indexId, detail::generationTag(generation));
    // 更新失败不能直接推断该代数据已可回收。
    if (removed.hasError()) {
      // 读完索引后另一个删除者可能已经先移除名称。
      if (isNotFound(removed.error().code())) {
        // Another delete won after our read. Its caller owns generation cleanup.
        // 本轮未确认删除，既不清理读到的那一代，也不重查同名新对象。
        co_return std::nullopt;
      }
      // 预期标签不匹配表明原观察值已不能用于删除当前绑定。
      if (isETagMismatch(removed.error().code())) {
        // The name was rebound between our read and our remove: retry against the new
        // generation (each round deletes whatever the name currently points at).
        // 记录一次条件竞争，即使本轮已无重试额度。
        removeCasRetry.addSample(1);
        // 八轮上限包含首次尝试，不计存储客户端在单次批量更新内部的重试。
        if (attempt + 1 >= kMaxCasAttempts) {
          // 持续冲突到达上限后报错，不退化为无条件删除。
          co_return makeError(StorageClientCode::kFoundBug,
                              fmt::format("blob {} delete lost the CAS {} times, giving up", indexId, kMaxCasAttempts));
        }
        // 丢弃旧记录，下一轮重新获得新代的完整清理依据。
        continue;
      }
      // 传输及其他更新错误原样返回，避免在结果不明时删除数据。
      co_return makeError(removed.error());
    }
    // 请求虽成功但没有确认本轮实际移除索引，例如重复删除的应答。
    if (!*removed) {
      // A deduplicated deletion can report no index removed. Leave any remaining
      // generation data to the original deletion or scrub.
      // 不重复统计或清理，也不给上层一个未经确认的 UUID。
      co_return std::nullopt;
    }

    // 仅实际删除索引的一方增加成功删除对象计数。
    removedBlobs.addSample(1);
    // 使用本轮索引长度计量，不能重新按名字查询可能已重建的对象。
    removedBlobBytes.addSample((*record)->length);
    // 空对象只有索引，无需发起数据范围清理。
    if ((*record)->length > 0) {  // best-effort; leftovers go to the scrub set-diff
      // 等待旧代数据清理，期间同一名称可以发布新的 UUID。
      co_await cleanupGeneration(userInfo, dirId, layout, (*record)->dataLayout, name, generation, (*record)->length);
    }
    // 即使清理失败也返回已删 UUID，解绑时还要核对清理期间名称缓存是否已换代。
    co_return generation;
  }
}

// 元数据服务回收已删除目录时，按目录前缀清除全部逻辑对象。
CoTryTask<uint64_t> BlobDirectory::removeDirChunks(const flat::UserInfo &userInfo,
                                                   meta::InodeId dirId,
                                                   const meta::Layout &layout,
                                                   uint32_t removeBatchSize,
                                                   std::span<const meta::Layout> dataLayouts) {
  // 整次回收包含两个范围的预检和所有分页轮次。
  auto guard = detail::recordOp("sweep_dir");
  // 累加两类范围实际移除的逻辑对象数，供目录回收任务消费。
  uint64_t removed = 0;
  // 下标零对应索引，下标一对应数据，两者分别累计尝试轮数。
  std::array<uint64_t, 2> rounds{};  // dirRanges orders index before data.
  // 从目录号构造完整索引和数据范围，索引侧不能漏掉回执。
  const auto ranges = dirRanges(dirId);
  // Index objects live on the index layout only; data may be on any layout the
  // directory ever used for puts.
  // 索引只扫目录布局，数据还要覆盖每个历史独立布局的链。
  std::array chains{allChains(layout), allChains(layout, dataLayouts)};
  // Validate both namespaces before the first sweep can change storage.
  // 写入存储前逐一验证两个范围及对应的链集合。
  for (size_t i = 0; i < ranges.size(); ++i) {
    // 独立核验目录号、前缀形态和精确后继，阻止范围越界。
    auto valid = detail::validateMutationRange(ranges[i], dirId);
    // 范围本身合法后才报告该侧布局或路由的错误。
    if (!valid.hasError() && chains[i].hasError()) valid = makeError(chains[i].error());
    // 任一侧不可用都在第一轮删除之前终止。
    if (valid.hasError()) {
      // 将预检失败记入整次回收。
      guard.reportWithCode(getStatusCode(valid));
      // 保留错误交给上层，不能把未执行回收报告为零个对象。
      CO_RETURN_ERROR(valid);
    }
  }
  // 按固定顺序先清名称和回执，再清目录下所有代的数据。
  for (size_t i = 0; i < ranges.size(); ++i) {
    // 移交本侧链集合，传入调用方的每链上限与对应的轮次计数地址。
    auto swept =
        co_await removeRangeOnChains(userInfo, dirId, std::move(*chains[i]), ranges[i], removeBatchSize, &rounds[i]);
    // 后一侧失败时前面已完成的删除不会撤销。
    if (swept.hasError()) {
      // 记录失败状态，成功轮数分布不接收这次部分结果。
      guard.reportWithCode(getStatusCode(swept));
      // 让上层保留失败信息，后续可重新扫描剩余对象。
      CO_RETURN_ERROR(swept);
    }
    // 只有本侧全部链完成才合入其删除数量。
    removed += *swept;
  }
  // 两侧均已完成，才将整目录清理标记成功。
  guard.reportWithCode(StatusCode::kOK);
  // 索引侧轮数可能受大量遗留回执影响。
  removeDirRounds.addSample(rounds[0], indexTag);
  // 数据侧轮数独立计算，不能与索引轮数互换。
  removeDirRounds.addSample(rounds[1], dataTag);
  // 空扫成功时不增加累计删除计数。
  if (removed > 0) {
    // 汇总两侧实际删除总数，包含回执等非用户数据。
    removedChunks.addSample(removed);
  }
  // GcQueues::blob 在计数非零时重新排队等待，只有成功扫出零项才在交接事务中删除目录 inode。
  co_return removed;
}

// 单代清理只访问指定 UUID 的数据范围，不碰名称索引和提交回执。
CoTryTask<uint64_t> BlobDirectory::removeGeneration(const flat::UserInfo &userInfo,
                                                    meta::InodeId dirId,
                                                    const meta::Layout &layout,
                                                    const std::optional<meta::Layout> &dataLayout,
                                                    std::string_view name,
                                                    const Uuid &putUuid,
                                                    uint64_t length,
                                                    uint32_t removeBatchSize) {
  // 将本次清理与发起它的删除或提交操作分开计量。
  auto guard = detail::recordOp("sweep_generation");
  // 用该代布局和字节长度上界推算候选链，沿用目录布局时还要用对象名定位首块。
  auto chains = generationChains(layout, dataLayout, name, putUuid, length);
  // 取址失败时无法证明扫描范围完整。
  if (chains.hasError()) {
    // 记录清理计划阶段的错误。
    guard.reportWithCode(getStatusCode(chains));
    // 直接返回给显式清理调用者，尽力清理包装层另行决定是否吞掉。
    CO_RETURN_ERROR(chains);
  }
  // 只在候选链上执行范围删除，不传整目录轮次计数器。
  auto result = co_await removeRangeOnChains(userInfo,
                                             dirId,
                                             std::move(*chains),
                                             // 使用目录和 UUID 限定前缀，长度只用于推导链集合。
                                             generationRange(dirId, putUuid),
                                             removeBatchSize);
  // 上报整次单代范围清理结果。
  guard.reportWithCode(getStatusCode(result));
  // 成功且确有移除时才累计，部分失败不报告完整数量。
  if (!result.hasError() && *result > 0) {
    // 按逻辑数据块计数，不包含已先行删除的名称。
    removedChunks.addSample(*result);
  }
  // cleanupGeneration 只在收到错误时记录清理失败，成功删除零块也属正常。
  co_return result;
}

/* Chunk-granular removal primitives */

// 将按名删除转换成原始链复制客户端的一项条件更新。
CoTryTask<bool> BlobDirectory::removeIndexRecord(const flat::UserInfo &userInfo,
                                                 meta::InodeId dirId,
                                                 flat::ChainId chainId,
                                                 const storage::ChunkId &id,
                                                 const storage::ETag &expectedTag) {
  // 发出修改前独立核验索引类型、目录号和名称结构，拒绝误传回执或数据键。
  CO_RETURN_ON_ERROR(detail::validateMutationChunkId(id, detail::MutationChunkKind::Index, dirId));
  // Index chunks use the same raw CR client as commit, never the blob backend's
  // logical remove state machine or the range-remove RPC.
  // 借用与发布索引相同的客户端，使条件针对同一物理键。
  auto &client = *indexStorage_;
  // 预期标签随删除操作传至块引擎，原始路径还需补齐对象客户端来源标志。
  auto op = client.createRemoveUpdate(chainId, id, rawUpdateFlags(), expectedTag);
  // 单项更新也包装为同链批次，借用的操作对象保留到应答检查结束。
  auto multiIO = client.createMultiUpdateIO(std::span(&op, 1));
  // 等待客户端完成批量更新及其内部重试，先传播批次级错误。
  CO_RETURN_ON_ERROR(co_await client.batchMultiUpdate(std::span(&multiIO, 1), userInfo));
  // 再检查实际删除项的状态，标签冲突由外层按名循环处理。
  CO_RETURN_ON_ERROR(op.result.lengthInfo);
  // A deduplicated deletion can return a NONE checksum. A missing index with a
  // nonempty expectedTag instead fails with NotFound, normalized by removeBlob.
  // 无校验和表示未确认本轮实际删除，上层不能据此清理该代。
  co_return op.result.checksum.type != storage::ChecksumType::NONE;
}

// 按链逐轮清空指定半开区间，每轮仅保留仍有剩余对象的链。
CoTryTask<uint64_t> BlobDirectory::removeRangeOnChains(const flat::UserInfo &userInfo,
                                                       meta::InodeId dirId,
                                                       std::vector<flat::ChainId> pending,
                                                       std::pair<storage::ChunkId, storage::ChunkId> range,
                                                       uint32_t batchSize,
                                                       uint64_t *dirRounds) {
  // 在共同修改入口复核上下界，只接受目录或单代的完整前缀范围。
  CO_RETURN_ON_ERROR(detail::validateMutationRange(range, dirId));
  // One batched range operation per round, one op per still-draining chain: the client
  // groups the ops by node internally, so the chains progress concurrently instead of
  // one full range at a time (same shape as FileOperation::removeChunks).
  // 保存跨轮累计数，出错时不将部分完成伪装成成功。
  uint64_t removed = 0;
  // 由下界选择后端，排他上界可能因进位跨过目录号。
  auto &client = storageFor(range.first);  // both endpoints are in one namespace
  // 同时检查类型和子类型以识别对象目录索引。
  const bool isIndex = detail::hasBlobDirPrefix(range.first.data(), storage::ChunkIdPrefix::BlobDirIndex);
  // 整目录调用按命名空间分别采样轮次耗时。
  const auto &roundTag = isIndex ? indexTag : dataTag;
  // Blob data removal already uses transactional multiUpdate internally. Its raw CR
  // index client must also use updates: range removes use a separate, deliberately
  // small concurrency limit when the blob backend gives its channel budget to updates.
  // 接入对象后端时，原始索引采用先列举再批量更新的路径以使用更新并发额度。
  if (blobStorage_ && isIndex) {
    // 每轮从原范围重新列举，已成功删除的键不会占用后续页。
    while (!pending.empty()) {
      // 从列举之前开始计时，覆盖后续批量删除等待。
      const auto roundStart = SteadyClock::now();
      // 保存全轮开始前的总数，稍后检测是否有任何实际删除。
      const auto removedBeforeRound = removed;
      // 正常结束和协程提前返回都执行本轮收尾。
      SCOPE_EXIT {
        // 仅整目录回收提供计数指针。
        if (dirRounds) {
          // 即使这一轮失败也计入尝试轮数。
          ++*dirRounds;
          // 样本包括列举、更新和客户端内部重试耗时。
          removeDirRoundLatency.addSample(SteadyClock::now() - roundStart, roundTag);
        }
      };
      // 本轮为每条待清链保留一个列表响应。
      std::vector<storage::client::ListChunksOp> lists;
      lists.reserve(pending.size());
      // 按待清链顺序创建操作，响应下标随后用于确定删除目标链。
      for (auto chainId : pending) {
        // 每链从相同范围取至少一项的页容量，不用上一页游标。
        lists.push_back(client.createListChunksOp(chainId, range.first, range.second, std::max(1u, batchSize)));
      }
      // 等待所有列举操作完成，批次失败时本轮尚未提交删除。
      CO_RETURN_ON_ERROR(co_await client.listChunks(lists, userInfo));
      // 先按链顺序收集全部删除项，稍后再建立借用视图。
      std::vector<storage::client::UpdateOp> updates;
      // 下一轮只需继续扫描报告仍有对象的链。
      std::vector<flat::ChainId> next;
      // 逐链核实列举结果，在发出任何更新前检查所有页面。
      for (size_t i = 0; i < lists.size(); ++i) {
        const auto &result = lists[i].result;
        // 单链查询错误也会阻止本轮提交。
        CO_RETURN_ON_ERROR(result.statusCode);
        // 对本页每个索引或回执构造一项删除。
        for (const auto &meta : result.chunkMetaVec) {
          // 必须再次检查返回键落在授权半开区间内，避免越界点删。
          if (meta.chunkId < range.first || !(meta.chunkId < range.second)) {
            // 发现异常键即放弃尚未发送的整轮操作。
            co_return makeError(StorageClientCode::kFoundBug, "blob dir removal listed chunk outside requested range");
          }
          // 整目录回收按原链无条件删除，名称和回执都无需按当前标签匹配。
          updates.push_back(indexStorage_->createRemoveUpdate(pending[i], meta.chunkId, rawUpdateFlags()));
        }
        // 只有存储端声明还有后续对象才计划下一轮。
        if (result.moreChunksInRange) {
          // 空页却要求继续时没有可删除的键来推进此链。
          if (result.chunkMetaVec.empty()) {
            // 拒绝无进展响应，避免循环列举同一区间。
            co_return makeError(StorageClientCode::kFoundBug, "blob dir removal listed empty page with more chunks");
          }
          // 记录原链，成功删除当前页后从完整范围再查。
          next.push_back(pending[i]);
        }
      }
      // Match the blob client's removal batch size, keeping each atomic update
      // within one chain. Build borrowing spans only after updates stops growing.
      // 所有页都空时跳过更新调用。
      if (!updates.empty()) {
        // 每个更新批次将借用已经停止扩容的操作数组。
        std::vector<storage::client::MultiUpdateIO> ios;
        ios.reserve(updates.size());
        // 同链原子批次大小采用对象后端删除配置，独立于列举页容量。
        const size_t updateBatchSize = std::max(1u, blobStorage_->getConfig().remove_batch_size());
        // 用全局偏移依次消费按链连续存放的删除项。
        size_t offset = 0;
        // 按先前收集顺序重建每条链的分界。
        for (const auto &list : lists) {
          // 本页条目数正是该链在更新数组中占用的长度。
          const size_t end = offset + list.result.chunkMetaVec.size();
          // 单链页超过更新上限时继续拆分，不能与下一条链混批。
          while (offset < end) {
            // 取配置上限和当前链剩余项数中较小者。
            const size_t count = std::min(updateBatchSize, end - offset);
            // 借用连续的同链子区间，原子性只覆盖这个更新单元。
            ios.push_back(indexStorage_->createMultiUpdateIO(std::span(updates).subspan(offset, count)));
            // 越过已组批项，下一轮切分从紧邻位置开始。
            offset += count;
          }
        }
        // 等待原始客户端处理全部同链批次，期间保留操作和视图容器。
        CO_RETURN_ON_ERROR(co_await indexStorage_->batchMultiUpdate(ios, userInfo));
        // 批级成功后仍逐项判断，多个批次间没有整体回滚。
        for (const auto &update : updates) {
          // 某项失败时其他删除可能已经生效。
          CO_RETURN_ON_ERROR(update.result.lengthInfo);
          // 只有带有效校验和的应答才算实际移除，去重空应答不增加计数。
          removed += update.result.checksum.type != storage::ChecksumType::NONE;
        }
      }
      // 索引点删按整轮判断进展，只要任一链删到键，其他报告有余项的链也可继续。
      if (!next.empty() && removed == removedBeforeRound) {
        // 返回无进展错误，让目录回收任务处理此次失败。
        co_return makeError(StorageClientCode::kFoundBug, "blob dir index removal made no progress with more chunks");
      }
      // 用未完成链替换本轮集合，下一轮重新列举剩余键。
      pending = std::move(next);
    }
    // 索引侧全部链完成后交回实际删除数。
    co_return removed;
  }
  // The blob client's data removal API requires unguarded ops and injects its own flag.
  // 索引使用原始更新标志，逻辑数据交给对象后端自行注入所需标志。
  const auto flags = isIndex ? rawUpdateFlags() : storage::UpdateFlags{};
  // 直接链复制后端或逻辑数据清理使用批量范围删除接口。
  while (!pending.empty()) {
    // 每轮单独计时，覆盖存储端范围处理及可能的客户端重试。
    const auto roundStart = SteadyClock::now();
    // 本轮任一项返回错误也会执行计时收尾。
    SCOPE_EXIT {
      // 单代清理不提供目录计数器，跳过目录专属统计。
      if (dirRounds) {
        // 记录一次批量调用轮次，不按请求中的链数累加。
        ++*dirRounds;
        // 按范围类型记录从组批到结果检查的总耗时。
        removeDirRoundLatency.addSample(SteadyClock::now() - roundStart, roundTag);
      }
    };
    // 让范围操作及其逐项结果存活到异步调用结束。
    std::vector<storage::client::RemoveChunksOp> ops;
    ops.reserve(pending.size());
    // 遍历尚未清空的链，已完成的链不再重复请求。
    for (auto chainId : pending) {
      // 每链使用相同前缀和调用方上限，空标签和零时间表示不加这两项删除条件。
      ops.push_back(client.createRemoveOp(chainId, range.first, range.second, batchSize, flags, {}, 0));
    }
    // 等待后端执行逻辑删除，批次调用失败立即上报。
    CO_RETURN_ON_ERROR(co_await client.removeChunks(ops, userInfo));
    // 收集本轮后仍有剩余对象的链，供下轮复用原范围。
    std::vector<flat::ChainId> next;
    // 按下标关联每条链的完成状态与删除数量。
    for (size_t i = 0; i < ops.size(); i++) {
      const auto &result = ops[i].result;
      // 单链失败不能被其他链的成功计数掩盖。
      CO_RETURN_ON_ERROR(result.statusCode);
      // 对象后端分别限量列举数据键和元数据键，且跨内部重试累计删除数，不能用批量参数代替返回值。
      removed += result.numChunksRemoved;
      // 仅对仍需重扫的链执行进度检查。
      if (result.moreChunksInRange) {
        // 该路径逐链检测零进展，其他链的成功也不能掩盖本链停滞。
        if (result.numChunksRemoved == 0) {
          // more objects reported but none removed: bail out instead of spinning forever
          // 将停滞链号和累计删除量带回错误，避免无限重试。
          co_return makeError(
              StorageClientCode::kFoundBug,
              fmt::format("blob dir remove made no progress on chain {} after removing {}", pending[i], removed));
        }
        // 本链已有进展且仍有剩余，下轮继续清理。
        next.push_back(pending[i]);
      }
    }
    // 丢弃已清空的链，集合清空即完成。
    pending = std::move(next);
  }
  // 返回所有轮次实际删除总数，不承诺物理空间同步回收。
  co_return removed;
}

}  // namespace hf3fs::blobdir
