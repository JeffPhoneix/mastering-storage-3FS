#include <algorithm>
#include <atomic>
#include <fmt/format.h>
#include <folly/experimental/coro/Collect.h>
#include <fstream>
#include <functional>
#include <mutex>

#include "client/blob_kv/BlobKVClient.h"

namespace hf3fs::blob_kv {
namespace {

// 整表清理的各链共用一个进度出口，文件只保留最近一次报告。
class ProgressReporter {
 public:
  // 保存路径和表标识的副本，供后续并发分页回调使用。
  ProgressReporter(std::string path, Uuid table, bool execute)
      : path_(std::move(path)),
        table_(table.toHexString()),
        execute_(execute) {}

  // 链级报告使用该链累计值，开始和结束阶段用空链号表示整表事件。
  void report(std::string_view stage, std::optional<flat::ChainId> chain, uint64_t scanned, uint64_t removed) const {
    // 从格式化到文件刷新都串行执行，防止同一轮的两条链交错截断文件。
    std::lock_guard lock(mutex_);
    // 把执行模式写进每条记录，区分模拟扫描与实际删除。
    auto line = fmt::format("cleanup_progress table={} mode={} stage={} chain={} scanned={} removed={}",
                            table_,
                            execute_ ? "EXECUTE" : "DRY-RUN",
                            stage,
                            chain ? fmt::to_string(chain->toUnderType()) : "-",
                            scanned,
                            removed);
    // 即使没有指定进度文件也向标准输出报告。
    fmt::print(stdout, "{}\n", line);
    // 及时推出当前页进度，长时间扫描无需等进程退出。
    fflush(stdout);
    // 空路径关闭文件输出，保留标准输出。
    if (!path_.empty()) {
      // 每次截断旧内容，因此文件不能用作恢复游标。
      std::ofstream output(path_, std::ios::trunc);
      // 打开失败只丢失本次文件更新，不改变清理结果。
      if (output) {
        output << line << '\n';
        output.flush();
      }
    }
  }

 private:
  // 可选的进度快照文件名。
  std::string path_;
  // 当前表 UUID 的十六进制文本，所有链共用。
  std::string table_;
  // 为真表示实际执行删除，模拟模式只计数。
  bool execute_;
  // 只协调这个报告器的输出，不覆盖链上的存储操作。
  mutable std::mutex mutex_;
};

// 分开统计列举量与实际删除量，重复删除时二者可能不同。
struct SsdRangeResult {
  // 已成功列出的 SSD 记录数，包含模拟扫描看到的记录。
  uint64_t found = 0;
  // 由逐项删除结果确认的数量，记录已不存在时不增加。
  uint64_t removed = 0;
};

// 在全部键链上扫完同一种 SSD 记录，按页向调用者报告各链进度。
CoTryTask<SsdRangeResult> processSsdRange(KeyStore &keyStore,
                                          Uuid table,
                                          const std::pair<ChunkId, ChunkId> &range,
                                          uint32_t pageSize,
                                          uint32_t chainConcurrency,
                                          bool remove,
                                          const flat::UserInfo &userInfo,
                                          Deadline deadline,
                                          const std::function<void(flat::ChainId, const SsdRangeResult &)> &onPage) {
  // 每个协程独占一条链的上界和累计值，其他参数借用到全部任务结束。
  const auto processChain = [&](flat::ChainId chainId) -> CoTryTask<SsdRangeResult> {
    // 每条链从零累计，回调看到的是本链迄今的总量。
    SsdRangeResult result;
    // 降序扫描从表内该类记录的排他上界开始。
    auto end = range.second;
    // 固定下界，直到存储返回没有后续页。
    while (true) {
      // 按链列出半开区间内至多 pageSize 条元数据。
      KeyStore::ListOp op{
          .chainId = chainId,
          .chunkIdBegin = range.first,
          .chunkIdEnd = end,
          .maxResults = pageSize,
      };
      // 沿用整表身份和截止时间，批调用失败时不消费页内容。
      CO_RETURN_ON_ERROR(co_await keyStore.listChunks({&op, 1}, userInfo, deadline));
      // 单链状态还包含 KeyStore 对页内降序和边界的校验结果。
      if (!op.status) co_return makeError(op.status);
      // 列举成功即计入发现数，删除数另按存储回执计算。
      result.found += op.results.size();
      // 仅在非末页保存续扫边界。
      std::optional<ChunkId> nextEnd;
      // 非末页已经过非空校验，可以取最后一项。
      if (op.moreChunksInRange) {
        // 在移动记录标识之前复制最小标识，下页排除这一项。
        nextEnd = op.results.back().chunkId;
      }
      // 模拟模式和空页都不发送删除请求。
      if (remove && !op.results.empty()) {
        // 本页每条记录各自对应一个精确删除操作。
        std::vector<KeyStore::RemoveOp> removeOps;
        // 按本页大小一次留出操作空间。
        removeOps.reserve(op.results.size());
        // 清表要求外部停写，这里不按旧 ETag 限制删除。
        for (auto &meta : op.results) {
          // 将标识转给操作数组，后续翻页只使用已保存的副本。
          removeOps.push_back({.chunkId = std::move(meta.chunkId), .result = Status::OK});
        }
        // KeyStore 按表和记录标识重新映射目标链，批量提交独立删除。
        CO_RETURN_ON_ERROR(co_await keyStore.batchRemove(table, removeOps, userInfo, deadline));
        // 批请求返回后还需逐项核实是否成功。
        for (auto &removeOp : removeOps) {
          // 任一失败都使本链退出，此前已删除的数据不会恢复。
          if (!removeOp.result) {
            co_return makeError(removeOp.result);
          }
          // 已缺失的记录返回零，避免把重试当作新删除。
          result.removed += removeOp.numRemoved;
        }
      }
      // 本页操作都成功后才发布进度，末页也会报告。
      onPage(chainId, result);
      // 没有更多记录时结束本链，不再解引用续扫边界。
      if (!op.moreChunksInRange) {
        break;
      }
      // 收紧上界，即使模拟扫描保留原记录也不会重复列出。
      end = std::move(*nextEnd);
    }
    // 交回该链完整计数供跨链归并。
    co_return result;
  };
  // 协程列表由当前调用持有，统一限制同时工作的链数。
  std::vector<CoTryTask<SsdRangeResult>> tasks;
  tasks.reserve(keyStore.chains().size());
  // 同一表前缀可能分布在每条键链上。
  for (auto chainId : keyStore.chains()) tasks.push_back(processChain(chainId));
  // 等全部链任务结束后再释放回调及范围引用。
  auto results = co_await folly::coro::collectAllWindowed(std::move(tasks), chainConcurrency);
  // 汇总的是当前记录种类在所有链上的足迹。
  SsdRangeResult result;
  // 逐链检查结果，任一错误都会阻止上层进入下一种记录。
  for (auto &chainResult : results) {
    // 出错时不将部分统计作为完整结果返回。
    CO_RETURN_ON_ERROR(chainResult);
    // 各链列举数量相加得到当前种类的发现总量。
    result.found += chainResult->found;
    // 实际删除量单独累加，供整表跨种类汇总。
    result.removed += chainResult->removed;
  }
  co_return result;
}

// 处理一条历史数据链，执行模式按范围删除，模拟模式只分页计数。
CoTryTask<Client::CleanupResult> processHddChain(ChunkStore &chunkStore,
                                                 Uuid table,
                                                 flat::ChainId chainId,
                                                 uint32_t pageSize,
                                                 bool execute,
                                                 const flat::UserInfo &userInfo,
                                                 Deadline deadline,
                                                 const ProgressReporter &progress) {
  // 这里只填写 HDD 计数，SSD 部分由后续阶段负责。
  Client::CleanupResult result;
  // 真正清表时直接调用范围删除，省去预先列举。
  if (execute) {
    // 每次都从同一范围删除一页，已删除的项自然退出下次范围查询。
    while (true) {
      // 限制单次删除数量，所有页共用本轮截止时间。
      auto page = co_await chunkStore.removeTableBlobs(table, chainId, pageSize, userInfo, deadline);
      // 本页失败终止此链，先前页的删除已生效。
      CO_RETURN_ON_ERROR(page);
      // 执行模式以确认删除数作为扫描量，没有独立的列举计数。
      result.hddBlobsScanned += page->numRemoved;
      // 记录服务端实际移除的 Blob 数。
      result.hddBlobsRemoved += page->numRemoved;
      // 每批删除返回后发布本链累计进度。
      progress.report("hdd-remove", chainId, result.hddBlobsScanned, result.hddBlobsRemoved);
      // 末页允许删除零项，空表也能正常结束。
      if (!page->more) break;
      // 非末页却未删掉任何项时重发同一范围可能无限循环。
      if (page->numRemoved == 0) {
        co_return makeError(StatusCode::kUnknown, "HDD remove reported more blobs without removing one");
      }
    }
    // 执行路径到此结束，无需再做模拟计数。
    co_return result;
  }

  // 模拟模式由 ChunkStore 逐页列举到链尾。
  auto count = co_await chunkStore.countTableBlobs(table, chainId, pageSize, userInfo, deadline);
  // 计数中断时不报告这条链已经扫完。
  CO_RETURN_ON_ERROR(count);
  // 只更新扫描数，删除数保持为零。
  result.hddBlobsScanned = *count;
  // 模拟扫描每条链完成后报告一次。
  progress.report("hdd-scan", chainId, result.hddBlobsScanned, result.hddBlobsRemoved);
  co_return result;
}

// 分片清理给每次列举或删除的预算上限为 30 秒，单位为微秒。
constexpr uint64_t kCleanupRpcTimeoutUs = 30'000'000;

// 每次发起新操作前检查停止信号，并从本片剩余时间划出调用预算。
Result<Deadline> nextDeadline(Deadline deadline, const std::atomic<bool> &stopRequested) {
  // 停止位仅用于决定是否继续派发，不携带其他共享状态。
  if (stopRequested.load(std::memory_order_relaxed)) {
    // 将主动停止与存储超时区分开，保留已有游标。
    return makeError(StatusCode::kInterrupted, "Table cleanup stopped");
  }
  // 整片时间耗尽时直接退出，不重置总预算。
  if (deadline.expired()) return makeError(deadlineExceeded("table cleanup"));
  // 无限截止时间没有剩余值，仍受单次调用上限约束。
  const auto remaining = deadline.remaining();
  // 有限预算取剩余微秒数与三十秒中的较小值。
  return Deadline::fromTimeout(remaining
                                   ? std::min(kCleanupRpcTimeoutUs, static_cast<uint64_t>(remaining->asUs().count()))
                                   : kCleanupRpcTimeoutUs);
}

// 将分片中的 SSD 记录类型转换为当前表专属的半开区间。
std::pair<ChunkId, ChunkId> keyBounds(Uuid table, TableCleanup::Kind kind) {
  switch (kind) {
    // 待处理的分配和解除引用提示共用 Pending 范围。
    case TableCleanup::Kind::kPending:
      return pendingChunkRangeForTable(table);
    // 键记录含墓碑，按同一 Meta 前缀清除。
    case TableCleanup::Kind::kMeta:
      return metaChunkRangeForTable(table);
    // 回收候选有独立前缀，不能靠扫描键记录发现。
    case TableCleanup::Kind::kCandidate:
      return maintenance::candidateChunkRangeForTable(table);
    // 数据链应走 Blob 接口，不能套用 SSD 范围。
    case TableCleanup::Kind::kHdd:
      break;
  }
  // 只有调用方传入非 SSD 类型才会落到此处。
  XLOG(FATAL, "Not an SSD cleanup range");
}

}  // namespace

// 在整表操作开始前校验分页参数和跳过 HDD 阶段的显式确认。
Result<Void> Client::CleanupOptions::validate() const {
  // 页容量为零无法推进范围扫描。
  if (pageSize == 0) {
    return makeError(StatusCode::kInvalidArg, "cleanup pageSize must be positive");
  }
  // 并发窗口必须容纳至少一个链任务。
  if (chainConcurrency == 0) {
    return makeError(StatusCode::kInvalidArg, "cleanup chainConcurrency must be positive");
  }
  // 只删 SSD 会丢掉定位旧数据的记录，要求调用者确认 HDD 已清完。
  if (execute && scope == Scope::kSsd && !confirmHddComplete) {
    return makeError(StatusCode::kInvalidArg, "SSD-only cleanup requires confirmHddComplete");
  }
  // 模拟扫描无需确认删除顺序。
  return Void{};
}

// 调用方须让表在整个扫描期间保持静止，此入口默认只计数，不检查目录状态。
CoTryTask<Client::CleanupResult> Client::cleanupTable(Uuid table, const CleanupOptions &options) {
  // 先拒绝无效表标识，避免据此构造删除范围。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 在任何存储副作用之前检查范围选择和并发配置。
  CO_RETURN_ON_ERROR(options.validate());
  // 两层请求沿用同一调用身份。
  const auto userInfo = makeUserInfo();
  // 未指定超时时间则不设总期限，否则所有阶段共享同一截止点。
  const auto deadline = Deadline::fromTimeout(options.timeoutUs);
  // 按介质和记录种类分开保存本次统计。
  CleanupResult result;
  // 报告器活到各链协程全部返回，回调可安全借用。
  ProgressReporter progress(options.progressFile, table, options.execute);
  // 用无链号的零计数标记起点。
  progress.report("start", std::nullopt, 0, 0);

  // 全表或仅 HDD 模式先处理数据，失败时保留后续 SSD 记录。
  if (options.scope != CleanupOptions::Scope::kSsd) {
    // 每个去重后的数据链只安排一个任务。
    std::vector<CoTryTask<CleanupResult>> chainTasks;
    // Refresh HDD routing first so chain table versions added after startup are not missed.
    // 先请求非强制刷新，失败即退出，成功后按客户端可见的版本建任务。
    CO_RETURN_ON_ERROR(co_await chunkStore_->mgmtdClient().refreshRoutingInfo(/*force=*/false, "blob_kv_cleanup"));
    // 使用运行时链表所有保留版本的链并集，覆盖旧布局。
    const auto chains = chunkStore_->allVersionChains(tableConfig_.chunk_chain_table_id());
    // 缺少历史路由或链集合为空时不进入删除阶段。
    CO_RETURN_ON_ERROR(chains);
    chainTasks.reserve(chains->size());
    // 各链独立清扫同一张表，复用报告器与总期限。
    for (auto chainId : *chains) {
      // 把执行开关传给链任务，由其选择删除或计数。
      chainTasks.push_back(processHddChain(*chunkStore_,
                                           table,
                                           chainId,
                                           options.pageSize,
                                           options.execute,
                                           userInfo,
                                           deadline,
                                           progress));
    }

    // 等待受并发上限约束的全部数据链完成，再决定能否动 SSD。
    auto chainResults = co_await folly::coro::collectAllWindowed(std::move(chainTasks), options.chainConcurrency);
    // 逐链核实结果，其他链可能已在某条链失败前完成删除。
    for (auto &chainResult : chainResults) {
      // 任一数据链失败都阻断 SSD 清理。
      CO_RETURN_ON_ERROR(chainResult);
      // 累计所有版本去重后的链扫描量。
      result.hddBlobsScanned += chainResult->hddBlobsScanned;
      // 模拟运行时各链此项均为零。
      result.hddBlobsRemoved += chainResult->hddBlobsRemoved;
    }
  }

  // 仅 HDD 请求在此跳过全部键链操作。
  if (options.scope != CleanupOptions::Scope::kHdd) {
    // 用范围、阶段名和输出字段绑定一种 SSD 记录。
    struct SsdRange {
      // 当前表某一前缀的固定上下界。
      std::pair<ChunkId, ChunkId> bounds;
      // 回调借用字符串常量标识当前种类。
      std::string_view stage;
      // 引用结果对象中对应的发现数量，避免不同种类互相覆盖。
      uint64_t &count;
    };
    // 按待处理提示、键记录、回收候选的顺序逐类扫完。
    const SsdRange ranges[] = {
        {pendingChunkRangeForTable(table),
         options.execute ? "ssd-pending-remove" : "ssd-pending-scan",
         result.ssdPendingChunks},
        {metaChunkRangeForTable(table), options.execute ? "ssd-meta-remove" : "ssd-meta-scan", result.ssdMetaChunks},
        {maintenance::candidateChunkRangeForTable(table), "candidate", result.ssdCandidateChunks}};
    // 一个种类的所有链都结束后才进入下一个种类。
    for (const auto &range : ranges) {
      // 当前范围内允许跨链并行，执行模式才会精确删除列出的记录。
      auto scan = co_await processSsdRange(
          *keyStore_,
          table,
          range.bounds,
          options.pageSize,
          options.chainConcurrency,
          options.execute,
          userInfo,
          deadline,
          // 回调只在本次等待期间访问当前范围，报告的是单链计数。
          [&](auto chainId, const auto &part) { progress.report(range.stage, chainId, part.found, part.removed); });
      // 部分删除失败时提前返回，不发布整表完成事件。
      CO_RETURN_ON_ERROR(scan);
      // 保存该前缀的发现数，即使模拟执行也可用于估算。
      range.count = scan->found;
      // 跨三个前缀累加实际删除的 SSD 记录数。
      result.ssdChunksRemoved += scan->removed;
    }
  }

  // 完成行只携带 HDD 汇总，完整 SSD 明细在返回值中。
  progress.report("complete", std::nullopt, result.hddBlobsScanned, result.hddBlobsRemoved);
  // 此重载完成所选范围即返回，不再另跑验空阶段。
  co_return result;
}

// TablePurger 确认目录状态为 kPurged 后逐片调用，按表范围删除，不逐键核对引用。
CoTryTask<bool> Client::cleanupTable(Uuid table,
                                     const TableConfig &config,
                                     TableScanOptions options,
                                     const std::atomic<bool> &stopRequested,
                                     TableCleanup &progress) {
  // 删除范围只能由有效表标识生成。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 使用待清表自身的布局定位历史数据链。
  CO_RETURN_ON_ERROR(validateTableConfig(config));
  // 校验页大小上限、并发数和本片期限。
  CO_RETURN_ON_ERROR(options.validate());
  // 分片必须限制每个范围的页数，禁止一次无限扫到底。
  if (options.pagesPerChain == 0) {
    co_return makeError(StatusCode::kInvalidArg, "Sliced table cleanup requires positive pagesPerChain");
  }
  // 首次调用将内存游标绑定到当前表。
  if (progress.table.is_nil()) {
    progress.table = table;
  // 拒绝沿用其他表的进度，防止跨表跳过范围。
  } else if (progress.table != table) {
    co_return makeError(StatusCode::kInvalidArg, "Cleanup progress belongs to another table");
  }
  // 以阶段决定本片执行删除还是只读验空。
  using Phase = TableCleanup::Phase;
  // 同一条键链上的不同记录前缀各有独立游标。
  using Kind = TableCleanup::Kind;
  // 已完成的进度可重复查询，残留数仍由调用者判断。
  if (progress.phase == Phase::kDone) {
    co_return true;
  }
  // 每次续扫都获得新的分片期限，已完成页不重置。
  const auto deadline = Deadline::fromTimeout(options.timeoutUs);
  // 本片的列举和删除使用同一用户身份。
  const auto user = makeUserInfo();
  // 建立范围前先检查是否已停止或超时。
  CO_RETURN_ON_ERROR(nextDeadline(deadline, stopRequested));

  // 只在进入新阶段时建范围，重试时保留已有页边界。
  if (progress.ranges.empty()) {
    // 删除数据和最终验空都需要枚举历史数据链。
    if (progress.phase == Phase::kRemoveHdd || progress.phase == Phase::kVerifyEmpty) {
      // Refresh HDD routing before building remove/verify ranges so expanded chain table versions cannot be missed.
      // 验空时重新请求刷新，按此时可见的版本建范围，不沿用删除阶段的链集合。
      CO_RETURN_ON_ERROR(co_await chunkStore_->mgmtdClient().refreshRoutingInfo(/*force=*/false, "blob_kv_cleanup"));
      // 从传入布局指定的链表收集所有版本并去重。
      auto chains = chunkStore_->allVersionChains(config.chunk_chain_table_id());
      // 路由失败时不把空范围误判为完成。
      CO_RETURN_ON_ERROR(chains);
      // 每条数据链独立记录删除或验空进度。
      for (auto chain : *chains) {
        // 新游标默认从整个表的 Blob 范围开始。
        progress.ranges.push_back({.chain = chain, .kind = Kind::kHdd});
      }
    }
    // 键层删除和联合验空都覆盖全部 SSD 记录种类。
    if (progress.phase == Phase::kRemoveSsd || progress.phase == Phase::kVerifyEmpty) {
      // 同一链的三个前缀各有游标，分片可并发处理，无需等一种前缀全部删完。
      for (auto kind : {Kind::kPending, Kind::kMeta, Kind::kCandidate}) {
        // 每种前缀都要检查所有键链。
        for (auto chain : keyStore_->chains()) {
          // 链号与类型共同确定并发任务独占的范围。
          progress.ranges.push_back({.chain = chain, .kind = kind});
        }
      }
    }
    // 开始新一轮验空时清零残留量，跨片续验时保留累计值。
    if (progress.phase == Phase::kVerifyEmpty) {
      // 数据链残留与之前实际删除数彼此独立。
      progress.remainingHddBlobs = 0;
      // 所有 SSD 前缀的残留合并计数。
      progress.remainingSsdChunks = 0;
    }
  }

  // 单页结果同时携带本页统计和下一页排他上界。
  struct SsdPageResult {
    // 本页列出的条数，验空用它判断有无残留。
    uint64_t found = 0;
    // 仅统计本页已确认的精确删除。
    uint64_t removed = 0;
    // 末页留空，调用者据此标记范围完成。
    std::optional<ChunkId> nextEnd{};
  };
  // 并发任务只写自己的一份计数，结束后再串行更新共享进度。
  struct RangeCounts {
    // 本片该数据链成功删除的 Blob 数。
    uint64_t hddRemoved = 0;
    // 本片该前缀成功处理的页中实际删除的记录数。
    uint64_t ssdRemoved = 0;
    // 数据链验空时在首页发现的 Blob 数。
    uint64_t remainingHdd = 0;
    // 验空看到的当前 SSD 范围首页记录数。
    uint64_t remainingSsd = 0;
  };
  // 在给定键链读取一页，删除开关关闭时只返回列举结果。
  const auto scanSsdPage =
      [&](flat::ChainId chain, const ChunkId &begin, const ChunkId &end, bool remove) -> CoTryTask<SsdPageResult> {
    // 每次列举前重新核对停止位和剩余时间。
    auto listDeadline = nextDeadline(deadline, stopRequested);
    // 预算不足则保留调用者原来的页边界。
    CO_RETURN_ON_ERROR(listDeadline);
    // 从给定半开区间降序取页，限制返回元数据条数。
    KeyStore::ListOp op{.chainId = chain, .chunkIdBegin = begin, .chunkIdEnd = end, .maxResults = options.pageSize};
    // 等待批接口完成，随后再检查本链状态。
    CO_RETURN_ON_ERROR(co_await keyStore_->listChunks({&op, 1}, user, *listDeadline));
    // 链级失败不能当作空页，否则会错误完成验空。
    if (!op.status) {
      co_return makeError(std::move(op.status));
    }
    // 再核实结果严格降序且落在范围内，拒绝未结束的空页。
    CO_RETURN_ON_ERROR(validateScanPage(op.results, op.moreChunksInRange, begin, end));
    // 保留列举量，随后移动标识不影响该数字。
    SsdPageResult out{.found = op.results.size()};
    // 仅有后续记录时设置下一页边界。
    if (op.moreChunksInRange) {
      // 先复制页尾标识，避免被删除操作移走。
      out.nextEnd = op.results.back().chunkId;
    }
    // 验空只读，删除模式也无需为零记录发请求。
    if (remove && !op.results.empty()) {
      // 列举期间可能收到停止信号，删除前重新申请时间预算。
      auto removeDeadline = nextDeadline(deadline, stopRequested);
      // 中止时不交回续扫上界，后续可以重读这一页。
      CO_RETURN_ON_ERROR(removeDeadline);
      // 为每个标识构造独立的精确删除操作。
      std::vector<KeyStore::RemoveOp> removeOps;
      removeOps.reserve(op.results.size());
      // 范围删除无法携带 FromBlobClient，改由 KeyStore 为每项构造带此标志的精确删除。
      for (auto &meta : op.results) {
        // 不设置版本条件，按已清退表的标识删除。
        removeOps.push_back({.chunkId = std::move(meta.chunkId), .result = Status::OK});
      }
      // 等键层批量更新结束后才能检查各记录是否移除。
      CO_RETURN_ON_ERROR(co_await keyStore_->batchRemove(table, removeOps, user, *removeDeadline));
      // 同批各项可能部分成功，必须逐项读取状态。
      for (auto &rm : removeOps) {
        // 任一失败都不提交本页进度，已删除项重扫时可能不再出现。
        if (!rm.result) {
          co_return makeError(std::move(rm.result));
        }
        // 只累计存储确认存在并删除的记录。
        out.removed += rm.numRemoved;
      }
    }
    // 返回成功页后才允许外层推进游标。
    co_return out;
  };

  // 每个任务独占一个范围及其计数，本片执行期间共享阶段保持不变。
  const auto processRange = [&](TableCleanup::Range &range, RangeCounts &counts) -> CoTryTask<void> {
    // 第一阶段直接按表的 Blob 范围分批移除。
    if (progress.phase == Phase::kRemoveHdd) {
      // 单链最多处理本片指定页数，到限后留给下一片。
      for (uint32_t pages = 0; pages < options.pagesPerChain; ++pages) {
        // 每一批删除都重新检查停止信号并限制单次时长。
        auto rpcDeadline = nextDeadline(deadline, stopRequested);
        // 未获预算时不派发下一批删除。
        CO_RETURN_ON_ERROR(rpcDeadline);
        // 已删除项不会再出现在范围内，因此不需要记录 HDD 页尾。
        auto page = co_await chunkStore_->removeTableBlobs(table, range.chain, options.pageSize, user, *rpcDeadline);
        // 失败时保留此前成功批次的计数。
        CO_RETURN_ON_ERROR(page);
        // 声称尚有数据却零删除表示范围未推进，交给外层退避。
        if (page->more && page->numRemoved == 0) {
          co_return makeError(StatusCode::kUnknown, "HDD remove reported more blobs without removing one");
        }
        // 只在确认本批有效后更新该任务的累计删除数。
        counts.hddRemoved += page->numRemoved;
        // 逐批上报实际删除量，SSD 分量为零。
        recordPurgeItems(table, page->numRemoved, 0);
        // 空链末页也是一次已完成的维护操作。
        recordMaintenanceProgress(table, kPurgeWork);
        // 服务端确认无后续项才可结束该链。
        if (!page->more) {
          // 标记后其他分片不会重复选择此范围。
          range.cursor.done = true;
          break;
        }
      }
      // 用完页预算也可正常返回，完成状态以游标为准。
      co_return Void{};
    }

    // 第二阶段按前缀列举后逐项删除键层记录。
    if (progress.phase == Phase::kRemoveSsd) {
      // 由范围类型恢复固定下界和首个排他上界。
      const auto [begin, tableEnd] = keyBounds(table, range.kind);
      // 每个链与前缀组合单独消耗页预算。
      for (uint32_t pages = 0; pages < options.pagesPerChain; ++pages) {
        // 续扫前拒绝落在表外或无法再收缩的游标。
        CO_RETURN_ON_ERROR(range.cursor.validateRange(begin, tableEnd));
        // 首次从前缀末端开始，后续排除上次已处理的最小标识。
        auto page = co_await scanSsdPage(range.chain, begin, range.cursor.end.value_or(tableEnd), /*remove=*/true);
        // 失败页不推进，重试使用最近一次成功的边界。
        CO_RETURN_ON_ERROR(page);
        // 将整页确认删除量记入当前任务。
        counts.ssdRemoved += page->removed;
        // 没有下一页上界即表示这一前缀已扫完。
        range.cursor.done = !page->nextEnd;
        // 保留下一片所需的排他上界，末页则清空。
        range.cursor.end = std::move(page->nextEnd);
        // 记录键层删除量，不重复计算列举条数。
        recordPurgeItems(table, 0, page->removed);
        // 页边界更新后通知维护进度。
        recordMaintenanceProgress(table, kPurgeWork);
        // 已到末页就提前释放本片剩余页预算。
        if (range.cursor.done) {
          break;
        }
      }
      // 成功返回后由外层统一判断本阶段是否完成。
      co_return Void{};
    }

    // 验空阶段每个范围只查首页，足以判空但无法统计全部残留。
    if (range.kind == Kind::kHdd) {
      // 为数据链只读探测分配一次调用期限。
      auto rpcDeadline = nextDeadline(deadline, stopRequested);
      CO_RETURN_ON_ERROR(rpcDeadline);
      // 不带删除阶段的游标，从整个 Blob 范围重新列举。
      auto page =
          co_await chunkStore_->listTableBlobs(table, range.chain, std::nullopt, options.pageSize, user, *rpcDeadline);
      // 读取失败不能据此推断范围为空。
      CO_RETURN_ON_ERROR(page);
      // 保存首页看到的 Blob 数，非零即阻止目录删除。
      counts.remainingHdd = page->chunkMetaVec.size();
    } else {
      // 键层同样恢复完整前缀，忽略旧删除边界。
      const auto [begin, tableEnd] = keyBounds(table, range.kind);
      // 关闭删除开关，保留残留记录供下一轮清理。
      auto page = co_await scanSsdPage(range.chain, begin, tableEnd, /*remove=*/false);
      // 验空失败时留待重试，不能将默认零值视作成功。
      CO_RETURN_ON_ERROR(page);
      // 保存当前前缀首页的记录数。
      counts.remainingSsd = page->found;
    }
    // 有残留也结束本范围的探测，TablePurger 等全部范围验完才决定是否重扫。
    range.cursor.done = true;
    // 成功探测后更新维护进度。
    recordMaintenanceProgress(table, kPurgeWork);
    co_return Void{};
  };

  // 为单范围执行统一附加重试时间和链号上下文。
  const auto runRange = [&](TableCleanup::Range &range, RangeCounts &counts) -> CoTryTask<void> {
    // 等待该范围本片操作结束，成功页的游标已经写回。
    auto result = co_await processRange(range, counts);
    // 失败只推迟当前范围，其他范围仍可推进。
    if (!result) {
      // 将原始错误归入表清理工作。
      recordMaintenanceIssue(table, kPurgeWork, result.error());
      // 保留已处理页边界，十秒后才允许重新选中该范围。
      range.cursor.retryLater();
    }
    // 把介质和链号附到错误上，便于追踪失败位置。
    CO_RETURN_ON_ERROR_MSG_WRAP(result, "{} chain {}", range.kind == Kind::kHdd ? "HDD" : "SSD", range.chain);
    co_return Void{};
  };

  // 只选未完成且退避已过的范围，优先安排未退避者并限制任务数。
  const auto selected = selectScanChains(progress.ranges, options, &TableCleanup::Range::cursor);
  // 预先分配独立计数槽，避免并发写同一个累计字段。
  std::vector<RangeCounts> counts(selected.size());
  std::vector<CoTryTask<void>> tasks;
  tasks.reserve(selected.size());
  // 按选择结果的位置对应任务和计数槽。
  for (size_t i = 0; i < selected.size(); ++i) {
    // 借用稳定的范围元素，收齐结果之前不会清空范围数组。
    tasks.push_back(runRange(progress.ranges[selected[i]], counts[i]));
  }
  // 等全部已选范围结束，之后才可归并计数和切换阶段。
  auto parts = co_await folly::coro::collectAllWindowed(std::move(tasks), options.chainConcurrency);
  // 先归并成功页，即使同一任务在后续页失败也保留先前进度。
  for (const auto &partCounts : counts) {
    // 跨片累加已确认的 Blob 删除量。
    progress.hddBlobsRemoved += partCounts.hddRemoved;
    // 汇总各链各前缀已经完成的键层删除量。
    progress.ssdChunksRemoved += partCounts.ssdRemoved;
    // 累加各数据链首页的 Blob 数，非零即表明仍有数据。
    progress.remainingHddBlobs += partCounts.remainingHdd;
    // 任一键层前缀非空都会使残留总量非零。
    progress.remainingSsdChunks += partCounts.remainingSsd;
  }
  // 归并副作用之后再向调用方传播本片错误。
  for (const auto &part : parts) {
    // 失败时保留当前阶段及游标，避免越过未完成范围。
    CO_RETURN_ON_ERROR(part);
  }
  // 在途任务已收齐，若此时要求停止则暂缓阶段切换。
  if (stopRequested.load(std::memory_order_relaxed)) {
    co_return makeError(StatusCode::kInterrupted);
  }
  // 检查整个阶段，包括未选中或正在退避的范围。
  if (std::all_of(progress.ranges.begin(), progress.ranges.end(), [](const auto &r) { return r.cursor.done; })) {
    // 下一片将按新阶段重建范围，不复用删除游标验空。
    progress.ranges.clear();
    // 数据清除后才删键层，随后联合验空，最后进入完成态。
    progress.phase = progress.phase == Phase::kRemoveHdd   ? Phase::kRemoveSsd
                     : progress.phase == Phase::kRemoveSsd ? Phase::kVerifyEmpty
                                                           : Phase::kDone;
  }
  // 返回真后，TablePurger 仅在两项残留量均为零时尝试移除目录项，否则下轮从 HDD 重清。
  co_return progress.phase == Phase::kDone;
}

}  // namespace hf3fs::blob_kv
