#include "BlobScan.h"

#include <algorithm>
#include <folly/ScopeGuard.h>

#include "client/blobdir/Internal.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "fbs/mgmtd/RoutingInfo.h"

namespace hf3fs::client::fs {

// 扫描结果复用目录协议定义的名称和属性类型。
using BlobDirectory = blobdir::BlobDirectory;

namespace {
// 只统计成功交付的条数，结束页贡献一个零样本。
monitor::DistributionRecorder scanEntries{"blob_dir.scan.entries"};
}  // namespace

// 将目录布局一次解析成物理链列表，实际列块推迟到取页时。
Result<BlobScan> BlobScan::create(std::shared_ptr<storage::client::StorageClient> storage,
                                  flat::UserInfo user,
                                  meta::InodeId directory,
                                  const meta::Layout &layout,
                                  Check check) {
  // 没有存储所有者就无法保活索引客户端或取得路由。
  if (!storage) return makeError(StatusCode::kInvalidArg, "blob scan requires storage");
  // Like BlobDirectory, list the index namespace through the raw CR client: a Blob
  // backend cannot address it, and other backends are rejected rather than listed.
  // 事务客户端继承链式复制实现，可直接沿用它的列块接口。
  auto index = storage;
  // Blob 后端须改用内部事务客户端，绕开对象数据的寻址规则。
  if (auto *blob = dynamic_cast<storage::client::blob::StorageClientBlobImpl *>(storage.get())) {
    // 别名指针访问内部客户端，同时继续持有外层对象的控制块。
    index = std::shared_ptr<storage::client::StorageClient>(storage, &blob->getRawClient());
  }
  // 解包后仍非链式复制实现时无法按索引键范围列块。
  if (!dynamic_cast<storage::client::StorageClientImpl *>(index.get())) {
    // 在创建阶段报告后端不支持，避免把不可读的目录误判为空。
    return makeError(StatusCode::kNotSupported, "blob scan requires a CR or blob storage client");
  }
  // Keep layout/chain resolution in sync with BlobDirectory::allChains(). Target
  // changes need no re-resolution: storage routes every request to current targets.
  // 先检查块大小、条带宽度和链索引数量，再遍历布局中的条带。
  auto stripes = blobdir::detail::layoutChains(layout);
  // 布局无效时保留参数错误，不再尝试路由解析。
  RETURN_ON_ERROR(stripes);
  // 从同一份管理端路由快照解析全部条带。
  auto routing = storage->getMgmtdClient().getRoutingInfo();
  // 路由包装或原始表尚未就绪时无法确定应扫描哪些链。
  if (!routing || !routing->raw()) {
    // 返回路由版本错误，调用方可在路由更新后重新创建扫描器。
    return makeError(StorageClientCode::kRoutingVersionMismatch, "no routing info");
  }
  // 先收集每个条带对应的链号，再合并映射到同一链的条带。
  std::vector<flat::ChainId> chains;
  // 以条带数作为去重前链号数量的上限。
  chains.reserve(stripes->size());
  // 逐个解析布局指定的索引，不能忽略某条链而返回不完整的目录。
  for (auto stripe : *stripes) {
    // 保留布局给出的表号和版本，非零表号配零版本时取这份快照中的最新版。
    const flat::ChainRef ref(layout.tableId, layout.tableVersion, stripe);
    // 表号和版本都为零时直接取链号，解析成功并不表示链上已有可用目标。
    auto chain = routing->raw()->getChainId(ref);
    // 任一引用无法解析时，已收集的部分链也不能用于扫描。
    if (!chain) {
      // 把未解析的引用带回，便于定位缺失的链表版本或索引。
      return makeError(StorageClientCode::kRoutingVersionMismatch,
                       fmt::format("chain ref {} not found in routing info", ref));
    }
    // 只保存物理链号，目标节点变化由后续列块请求处理。
    chains.push_back(*chain);
  }
  // 全部解析成功后转交用户、存储所有权和逐页检查。
  return BlobScan(std::move(index), std::move(user), directory, std::move(chains), std::move(check));
}

// 给每条不同的物理链建立相同的初始目录范围。
BlobScan::BlobScan(std::shared_ptr<storage::client::StorageClient> storage,
                   flat::UserInfo user,
                   meta::InodeId directory,
                   std::vector<flat::ChainId> chains,
                   Check check)
    : storage_(std::move(storage)),
      user_(std::move(user)),
      check_(std::move(check)) {
  // 下界从非空名称开始，排除同目录下名称长度为零的提交回执。
  auto [begin, end] = BlobDirectory::indexNameRange(directory);
  // 后续反向翻页只缩小上界，所有链共享这个下界。
  begin_ = std::move(begin);
  // 排序使同一链的多个条带相邻，便于一次去重。
  std::sort(chains.begin(), chains.end());
  // 同一物理链只建一个游标，否则多个槽会重复枚举同一批名称。
  chains.erase(std::unique(chains.begin(), chains.end()), chains.end());
  // 为各链分别复制右端点，后续进度互不影响。
  for (auto chain : chains) pending_.push_back(Cursor{chain, end});
}

// 转移尚未交付的范围和检查回调，新对象的忙标志从空闲开始。
BlobScan::BlobScan(BlobScan &&other) noexcept
    : storage_(std::move(other.storage_)),
      user_(std::move(other.user_)),
      check_(std::move(other.check_)),
      begin_(std::move(other.begin_)),
      pending_(std::move(other.pending_)) {}

// 串行执行本次鉴权和取页，并将实际交付条数计入统计。
CoTryTask<std::vector<BlobDirectory::BlobEntry>> BlobScan::next(size_t limit) {
  // 移动后存储指针已转出，不能将源对象当作已扫完的游标。
  if (!storage_) co_return makeError(StatusCode::kInvalidArg, "moved-from blob scan");
  // 原子抢占覆盖整个挂起期，成功者可见上次释放前的队列修改。
  if (busy_.test_and_set(std::memory_order_acquire)) {
    // 竞争失败者不清标志，避免放行第三个调用干扰在途取页。
    co_return makeError(StatusCode::kInvalidArg, "blob scan next already in progress");
  }
  // 取得独占权后才登记释放，参数错误、鉴权失败和协程退出都能解锁。
  SCOPE_EXIT { busy_.clear(std::memory_order_release); };
  // 禁止零额度，确保空结果只能表示遍历结束。
  if (!limit) co_return makeError(StatusCode::kInvalidArg, "blob scan limit must be positive");
  // 文件系统入口每次取页只复查一次目录，即使队列已空也可能返回鉴权错误。
  if (check_) CO_RETURN_ON_ERROR(co_await check_());
  // 通过入口检查后才开始统计实际扫描操作。
  auto guard = blobdir::detail::recordOp("scan");
  // 等待可交付的一页、所有链耗尽或本轮失败。
  auto result = co_await nextImpl(limit);
  // 区分成功和错误状态，失败不按空页计数。
  guard.reportWithCode(getStatusCode(result));
  // 按调用者拿到的条目数采样，包含正常结束的空页。
  if (!result.hasError()) scanEntries.addSample(result->size());
  // 将整批条目或具体错误交回调用者。
  co_return result;
}

// 在一个返回额度内轮转多条链，整轮校验成功前不改待扫队列。
CoTryTask<std::vector<BlobDirectory::BlobEntry>> BlobScan::nextImpl(size_t limit) {
  // 限制一次返回的条目数，也限制同时构造的列块操作数。
  constexpr size_t kMaxBatchSize = 1024;
  // 取调用者上限和内部上限中较小者作为所有链共享的额度。
  const size_t budget = std::min(limit, kMaxBatchSize);
  // 整轮为空就移除已耗尽的链并继续，后续轮次失败也不会重新加入这些链。
  while (!pending_.empty()) {
    // Share a single batch budget across chains rather than fetching limit items
    // from every chain. Rotate unfinished chains so small limits remain fair.
    // 最多选择额度允许的链数，保证每条入选链至少可取一项。
    const size_t count = std::min(budget, pending_.size());
    // 操作顺序与队首游标一一对应，回包按相同下标取出。
    std::vector<storage::client::ListChunksOp> ops;
    // 为本轮每条入选链预留一个操作位置。
    ops.reserve(count);
    // 仅读取队首这批游标，等待期间由外层忙标志阻止并发修改。
    for (size_t i = 0; i < count; ++i) {
      // 使用该链上次成功交付后留下的排他上界。
      const auto &cursor = pending_[i];
      // 均分额度，余数依次给前面的链各增加一项。
      const auto size = budget / count + (i < budget % count);
      // 在该链查询左闭右开的目录范围，服务端按块号降序返回。
      ops.push_back(storage_->createListChunksOp(cursor.chain, begin_, cursor.end, size));
    }
    // 等待批量列块和存储层重试，批调用成功后仍需检查各操作状态。
    CO_RETURN_ON_ERROR(co_await storage_->listChunks(ops, user_));

    // 暂存解码结果，后续任一链出错都不交付部分页面。
    std::vector<BlobDirectory::BlobEntry> entries;
    // 所有链合计最多产生本页额度内的条目。
    entries.reserve(budget);
    // 另存未完成链的新边界，失败时丢弃即可按原范围重查。
    std::vector<Cursor> next;
    // 每条入选链至多产生一个续扫位置。
    next.reserve(count);
    // 按发起顺序核对每条链，避免将一个回包的上界记到另一条链上。
    for (size_t i = 0; i < count; ++i) {
      // 取出存储层写回该操作的独立结果。
      const auto &listed = ops[i].result;
      // 单链报错时本轮游标都不推进，调用者用相同额度重试会重新查询本轮所有链。
      CO_RETURN_ON_ERROR(listed.statusCode);
      // 列块元数据已包含索引内容，无需再读对象数据块。
      const auto &metas = listed.chunkMetaVec;
      // 用发出请求时的同一分配规则核对单链条目上限。
      if (metas.size() > budget / count + (i < budget % count)) {
        // 拒绝超额响应，避免交付超过调用者约定的条数。
        co_return makeError(StorageClientCode::kFoundBug, "blob scan exceeded its batch limit");
      }
      // 声称有下一页却没有末项时无法缩小上界。
      if (listed.moreChunksInRange && metas.empty()) {
        // 立即报告无进展，防止在同一区间反复请求。
        co_return makeError(StorageClientCode::kFoundBug, "blob scan made no progress");
      }
      // 用局部上界验证首项，也拒绝上一页末项再次出现。
      auto end = pending_[i].end;
      // 逐条验证范围、名称编码和内联属性，任何错误均阻止本轮提交。
      for (const auto &meta : metas) {
        // Storage promises descending ids. Checking every entry also rejects
        // duplicates, repeated pages and ids belonging to another directory.
        // 下界允许相等，上界必须严格递减，借此同时识别乱序和重复。
        if (meta.chunkId < begin_ || !(meta.chunkId < end)) {
          // 越界或乱序意味着无法可靠续扫，不能跳过坏项继续。
          co_return makeError(StorageClientCode::kFoundBug, "blob scan returned an invalid chunk range or order");
        }
        // 当前块号成为下一条记录及下一页必须小于的边界。
        end = meta.chunkId;
        // 借用回包里的键字节，最终条目单独持有名称。
        const std::string_view id = meta.chunkId.data();
        // 键须在固定前缀与长度字节之后至少包含一个名称字节。
        if (id.size() <= BlobDirectory::kIndexIdOverhead ||
            // 长度字节按无符号值解释，必须等于实际剩余字节数。
            uint8_t(id[BlobDirectory::kIndexIdOverhead - 1]) != id.size() - BlobDirectory::kIndexIdOverhead) {
          // 名称损坏时返回数据错误，避免把截断名称交给调用者。
          co_return makeError(StatusCode::kDataCorruption, "invalid blob index name length");
        }
        // 从内联记录和标签恢复长度、数据代、修订号及布局，未记录修改时间时沿用块时间戳。
        auto attr = blobdir::detail::decodeBlobAttr(meta.inlineData, meta.etag, meta.chunkId, meta.timestamp);
        // 缺失或损坏的索引不能静默略过，修复后仍可从原边界读取。
        CO_RETURN_ON_ERROR(attr);
        // 复制去掉索引头的名称并转移属性，使结果脱离本轮回包存活。
        entries.push_back(BlobDirectory::BlobEntry::fromAttr(std::string(id.substr(BlobDirectory::kIndexIdOverhead)),
                                                             std::move(*attr)));
      }
      // 服务端多查到一项才标记续页，用最后已返回的块号排除已读范围。
      if (listed.moreChunksInRange) next.push_back(Cursor{pending_[i].chain, std::move(end)});
    }

    // Commit only after every result has succeeded and decoded. A failed or
    // canceled batch can be retried without losing successful sibling results.
    // 所有回包验证完成后一次移除本轮旧游标，耗尽的链就此退出。
    for (size_t i = 0; i < count; ++i) pending_.pop_front();
    // 尚有数据的链排到未访问链之后，避免小额度一直落在同一条链。
    for (auto &cursor : next) pending_.push_back(std::move(cursor));
    // 有条目即可交付，未用满额度也无需再发请求。
    if (!entries.empty()) co_return entries;
  }
  // 所有物理链均已耗尽，调用者据此结束遍历。
  co_return std::vector<BlobDirectory::BlobEntry>{};
}

}  // namespace hf3fs::client::fs
