#include "FileOperation.h"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <folly/Math.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <type_traits>

#include "common/utils/Result.h"
#include "fbs/meta/Schema.h"
#include "fmt/core.h"

// 用作用域守卫覆盖协程挂起时间和提前返回路径，仅在提供统计器时采样。
#define RECORD_LATENCY(name)                                                                              \
  auto FB_ANONYMOUS_VARIABLE(guard) = folly::makeGuard([this, begin = std::chrono::steady_clock::now()] { \
    if (recorder_.has_value()) {                                                                          \
      recorder_->get().name.addSample(std::chrono::steady_clock::now() - begin);                          \
    }                                                                                                     \
  })

// 调用方未绑定统计器时跳过计数。
#define ADD_SAMPLE(name, count)             \
  if (recorder_.has_value()) {              \
    recorder_->get().name.addSample(count); \
  }

// 按调用点传入的状态码区分存储单项失败和动态条带越界。
#define ADD_FAILED(name, code)                                          \
  if (recorder_.has_value()) {                                          \
    auto tag = folly::to<std::string>(code);                            \
    recorder_->get().name.addSample(1, {{monitor::TagKey::kTag, tag}}); \
  }

// 先排除非文件再访问主布局，空模板或布局校验失败时直接向上返回错误。
#define CHECK_FILE(inode)                                                                                            \
  do {                                                                                                               \
    if (!inode.isFile()) {                                                                                           \
      co_return makeError(MetaCode::kNotFile, "Not file");                                                           \
    }                                                                                                                \
    if (auto valid = inode.asFile().layout.valid(false); valid.hasError()) {                                         \
      XLOGF(CRITICAL, "File {} has a invalid layout {}, error {}!", inode.id, inode.asFile().layout, valid.error()); \
      CO_RETURN_ERROR(valid);                                                                                        \
    }                                                                                                                \
  } while (0)

namespace hf3fs::meta {

// 将各链的末块位置合成文件长度，并独立累加本轮扫描统计。
CoTryTask<FileOperation::QueryResult> FileOperation::queryChunks(bool queryTotalChunk, bool dynStripe) {
  // 全量开关决定每条链扫描多少块，动态开关决定访问哪些链。
  auto chains = co_await queryChunksByChain(queryTotalChunk, dynStripe);
  // 链结果不完整时不能用局部最大值报告文件长度。
  CO_RETURN_ON_ERROR(chains);
  // 若所有链都无数据，保留空文件的零值。
  QueryResult result;
  // 每轮处理一条实际命中的链，链 ID 顺序与文件偏移无关。
  for (auto iter = chains->begin(); iter != chains->end(); iter++) {
    // 保留该链的末块信息及扫描合计，二者的合并规则不同。
    auto cresult = iter->second;
    // 两条链报告相同的非零候选末块号时触发诊断，零值与初始状态重合。
    XLOGF_IF(DFATAL,
             (result.lastChunk == cresult.lastChunk && result.lastChunk != 0),
             "inode {}, {} == {}",
             inode_.id,
             result.lastChunk,
             cresult.lastChunk);
    XLOGF(DBG, "queryChunks for {}, chain {}, length {}", inode_.id, iter->first, iter->second.length);
    // 首条链初始化候选，此后仅在发现更远的逻辑末端时替换。
    if (iter == chains->begin() || result.length < cresult.length) {
      // 同时更新长度、块号和块内长度，避免拼接不同链的观测。
      result.length = cresult.length;
      result.lastChunk = cresult.lastChunk;
      result.lastChunkLen = cresult.lastChunkLen;
    }
    // 每条命中链都贡献扫描统计，FileHelper 只在请求全量统计时用它们判断空洞。
    result.totalChunkLen += cresult.totalChunkLen;
    result.totalNumChunks += cresult.totalNumChunks;
  }

  // 从获选块的文件起点重算末端，检查三项结果是否一致。
  auto length = result.lastChunk * inode_.asFile().layout.chunkSize + result.lastChunkLen;
  // 块号与块大小相乘必须保留大文件所需的位宽。
  static_assert(std::is_same_v<decltype(length), uint64_t>);
  XLOGF_IF(DFATAL, length != result.length, "inode {}, {} != {}", inode_.id, length, result.length);
  // 汇总长度与末块不匹配时拒绝把矛盾结果交给同步流程。
  if (length != result.length) {
    // 把两种长度随内部错误返回，便于定位出错文件。
    co_return makeError(MetaCode::kFoundBug,
                        fmt::format("inode {}, length {} != {}", inode_.id, length, result.length));
  }

  // 上层可直接取逻辑长度，检查空洞时还会对照两项累计值。
  co_return result;
}

// 用 inode 中的长度定位一个块，只向存储端索取其已提交长度。
CoTryTask<std::optional<uint64_t>> FileOperation::queryTailChunkLength() {
  // 先验证主布局，避免以无效块大小换算锚点。
  CHECK_FILE(inode_);
  // 后续定位和校验都使用同一份文件属性。
  const auto &file = inode_.asFile();
  // A layout change can change the chunk size, invalidating the anchor's interpretation.
  // Do not combine a partially copied or stale secondary layout with the primary tail.
  // 迁移中和切换后尚未清理旧布局时都拒绝探测，即使传入的长度为零。
  if (file.secondaryLayoutStatus != SecondaryLayoutStatus::INVALID) {
    // 明确报告不支持，避免将迁移状态解释成尾块缺失。
    co_return makeError(StatusCode::kNotSupported, "tail length probing does not support migration");
  }
  // 空文件没有最后一个字节，无需查询第零块。
  if (file.length == 0) co_return std::nullopt;

  // 保留以字节为单位的块容量，用来检查存储回包。
  const auto chunkSize = file.layout.chunkSize.u64();
  // 按锚点前一个字节定位，整块边界仍落在前一块。
  const auto chunkIndex = file.layout.tailChunk(file.length);
  // 编码前先检查块号能否放入文件键的四字节后缀。
  if (chunkIndex > std::numeric_limits<uint32_t>::max()) {
    // 越界时拒绝探测，防止截短块号后读到文件前部。
    co_return makeError(MetaCode::kFileTooLarge, "tail length anchor exceeds the chunk index limit");
  }
  // 先按布局策略找到末块所在槽位对应的链引用。
  const auto ref = file.layout.getChainOfChunk(inode_, chunkIndex);
  // 用调用方持有的路由快照解析具体链。
  const auto cid = routing_.getChainId(ref);
  // 链表缺失时无法确定目标，不能据此推断文件已变短。
  if (!cid) {
    // 将未解析的引用带回给上层识别路由未就绪。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, fmt::format("Failed to get ChainId by {}", ref));
  }

  // 文件号、布局版本和已检查的块号共同限定唯一的普通文件块。
  const auto chunkId = storage::ChunkId(ChunkId(inode_.id, file.layout.version, static_cast<uint32_t>(chunkIndex)));
  // 从偏移零请求零字节，不提供数据缓冲区，仍可取得块元数据。
  auto read = storage_.createReadIO(storage::ChainId(*cid), chunkId, 0, 0, nullptr, nullptr);
  // 等待读完成后再访问由客户端填入的单项结果。
  auto result = co_await storage_.read(read, userInfo_);
  // 批次失败和单项失败都可能使长度不可用。
  if (result.hasError() || read.result.lengthInfo.hasError()) {
    // 批次错误优先，批次成功后才取单项错误。
    const auto &error = result.hasError() ? result.error() : read.result.lengthInfo.error();
    // 只有明确的缺块错误可以转成成功但无值。
    if (error.code() == StorageClientCode::kChunkNotFound) {
      // MetaClientImpl 将缺块按块内零字节计算，FileHelper 则返回空值让同步流程保留锚点。
      co_return std::nullopt;
    }
    // 其余错误保留原状态，避免将读失败当成零长度。
    co_return makeError(error);
  }
  // lengthInfo is bytes read (zero here); chunkTotalLen is the committed chunk size.
  // 读取块的已提交字节数，与本次传输的字节数分开。
  const auto chunkLength = read.result.chunkTotalLen;
  // 零字节请求不应带回数据，单块长度也不能超过布局容量。
  if (*read.result.lengthInfo != 0 || chunkLength > chunkSize) {
    // 回包违背长度约束时拒绝用它更新文件末端。
    co_return makeError(StatusCode::kDataCorruption, "invalid zero-length tail read result");
  }
  // 空块返回有值的零，FileHelper 还会排除推算末端短于锚点的结果。
  co_return std::optional<uint64_t>(chunkLength);
}

// 在主布局的各个有效槽位查询同一文件版本，按实际链号整理回包。
CoTryTask<std::map<flat::ChainId, FileOperation::QueryResult>> FileOperation::queryChunksByChain(bool queryTotalChunk,
                                                                                                 bool dynStripe) {
  // 空布局没有可遍历的链索引，发起查询前先拒绝。
  CHECK_FILE(inode_);

  XLOGF(DBG, "query length of {}", inode_.id);

  // 构造覆盖当前布局版本全部块号的半开键区间。
  auto chunkRange = ChunkId::range(inode_.id, inode_.asFile().layout.version);
  // 无法生成合法上界时记录并返回错误，不派发部分请求。
  CO_RETURN_AND_LOG_ON_ERROR(chunkRange);
  // 各链共用这对边界，链上只会统计各自命中的块。
  auto [begin, end] = *chunkRange;
  // 操作对象由协程持有，等待结束后原位读取每项结果。
  std::vector<storage::client::QueryLastChunkOp> queries;
  // 默认扫描整个布局，兼容未启用动态条带的文件。
  auto maxStripe = inode_.asFile().layout.stripeSize;
  // 调用方允许缩小范围且文件记录了非零授权宽度时才裁剪。
  if (dynStripe && inode_.asFile().dynStripe) {
    // 宽度最多取布局槽位数，避免越过链索引表。
    maxStripe = std::min(inode_.asFile().dynStripe, maxStripe);
    XLOGF(DBG, "file {}, dynStripe {}", inode_, inode_.asFile().dynStripe);
  }
  // 按本轮实际要访问的槽位数预留请求空间。
  queries.reserve(maxStripe);

  // 取主布局的表号和表版本，与块键中的布局版本分开使用。
  const auto &layout = inode_.asFile().layout;
  // 一次展开布局，后续按槽号读取已经确定顺序的索引。
  auto chainIndexList = layout.getChainIndexList();
  // 每个获准访问的槽位生成一个范围查询。
  for (size_t stripe = 0; stripe < maxStripe; stripe++) {
    // 槽位从零开始，取出的值是从一编号的表内索引，或显式列表中的直接链号。
    auto chainIndex = chainIndexList[stripe];
    // 将索引和它所属的链表版本绑定后再解析。
    auto ref = flat::ChainRef{layout.tableId, layout.tableVersion, chainIndex};
    // 查询时使用固定快照，避免逐槽切换链表。
    auto cid = routing_.getChainId(ref);
    // 任一槽位无法路由时放弃尚未发送的整批操作。
    if (!cid) {
      XLOGF(ERR, "Failed to get ChainId by {}", ref);
      // 返回路由错误，缺少链信息不代表链上没有块。
      co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, fmt::format("Failed to get ChainId by {}", ref));
    }

    // 普通文件键在存储端按降序扫描，限取一项即可命中最大块号，全量统计则用协议上限。
    auto query = storage_.createQueryOp(storage::ChainId(*cid),
                                        storage::ChunkId(begin),
                                        storage::ChunkId(end),
                                        queryTotalChunk ? UINT32_MAX : 1);
    // 移入批次后统一发送，避免逐链串行等待。
    queries.push_back(std::move(query));
  }
  // 动态宽度只能减少查询数，不能超过布局宽度。
  assert(queries.size() <= layout.stripeSize);

  // 从发起前计时，作用域退出时连同回包校验和异常早退一起统计。
  auto guard = folly::makeGuard([this, queryTotalChunk, begin = std::chrono::steady_clock::now()] {
    // 未绑定统计器的调用不写入任何延迟样本。
    if (recorder_.has_value()) {
      // 使用单调时钟计算跨协程挂起的实际耗时。
      auto duration = std::chrono::steady_clock::now() - begin;
      // 全量扫描和仅查尾块的工作量不同，分开记录。
      if (queryTotalChunk) {
        // 全量耗时包含统计各块长度的开销。
        recorder_->get().queryTotalChunkLatency.addSample(duration);
      } else {
        // 单块模式记录各链探测末端的整批耗时。
        recorder_->get().queryLastChunkLatency.addSample(duration);
      }
    }
  });
  // StorageClientImpl 在内部重试并回填各项状态，这里只检查单项结果，不读取批次返回值。
  auto queryResult = co_await storage_.queryLastChunk(queries, userInfo_);

  // 多个槽位可映射到同一条链，后一个有效结果覆盖前一个，避免重复累计同一区间。
  std::map<flat::ChainId, FileOperation::QueryResult> chunks;
  // 按请求逐项检查状态、块键归属和动态授权范围。
  for (auto &query : queries) {
    // 从原操作取出与其路由目标对应的结果。
    auto &result = query.result;
    // 失败项没有可直接用于推导长度的块信息。
    if (UNLIKELY(result.statusCode.hasError())) {
      // 该链找不到块是稀疏分布或空文件允许的结果。
      if (result.statusCode.error().code() == StorageClientCode::kChunkNotFound) {
        // 不为缺块链插入虚构的第零块。
        continue;
      }

      XLOGF(ERR,
            "Failed to quertLastChunk from chain {}, err {}",
            flat::ChainId(query.routingTarget.chainId),
            result.statusCode.error());
      // 为首个不可忽略的查询失败记录具体错误码。
      ADD_FAILED(queryChunksFailed, result.statusCode.error().code());
      // 放弃已汇总的其他链，防止低估文件长度。
      co_return makeError(result.statusCode.error());
    }

    // 查询成功也可能返回空区间，此时没有末块键可解码。
    if (result.totalNumChunks == 0) {
      // 空链不参与最大值选择。
      continue;
    }

    // 把存储端的二进制末块键还原为文件号、布局版本和块号。
    auto chunkId = ChunkId::unpack(result.lastChunkId.data());
    // 键长或命名空间不符合普通文件编码时停止解释。
    if (!chunkId) {
      XLOGF(CRITICAL,
            "Failed to unpack chunkId queried from storage, {} {}.",
            result.lastChunkId.describe(),
            result.lastChunkLen);
      // 将非法存储回包归为数据损坏。
      co_return makeError(StatusCode::kDataCorruption, "Failed to unpack chunkId queried from storage");
    }
    // 显式核对文件号，布局版本由请求的半开区间限定，此处不再比较 track。
    if (chunkId->inode() != inode_.id) {
      XLOGF(CRITICAL,
            "InodeId of chunk {} queried from storage not match, {} != {}",
            result.lastChunkId.describe(),
            chunkId->inode(),
            inode_.id);
      // 跨文件的键不能参与当前文件的长度计算。
      co_return makeError(StatusCode::kDataCorruption, "InodeId of chunk queried from storage not match");
    }
    // 缩窄扫描后若已看到授权范围外的块，未扫描的链也可能已有新数据。
    if (dynStripe && maxStripe < inode_.asFile().layout.stripeSize &&
        chunkId->chunk() >= layout.authorizedChunks(maxStripe)) {
      // chunk >= maxStripe, this means that another process is writing file, let caller retry again
      // 按忙状态统计这次可能与并发扩展重叠的查询。
      ADD_FAILED(queryChunksFailed, MetaCode::kBusy);
      auto msg = fmt::format("inode {}, dynStripe {}, found chunk {}, retry", inode_, maxStripe, chunkId);
      XLOG(WARN, msg);
      // 本轮直接返回忙，是否刷新 inode 后重试由上层决定。
      co_return makeError(MetaCode::kBusy, std::move(msg));
    }
    // 由返回块号反推预期链，复核存储结果的放置位置。
    auto cid = routing_.getChainId(layout.getChainOfChunk(inode_, chunkId->chunk()));
    // 只有成功解析且链号不符时才判为错链。
    if (cid && cid != query.routingTarget.chainId) {
      XLOGF(DFATAL, "inode {} chunk {} expected chain {} != {}", inode_, chunkId, *cid, query.routingTarget.chainId);
      // 错链违反布局映射约束，终止本次汇总。
      co_return makeError(MetaCode::kFoundBug, "chunk on unpected chain");
    }

    // 按实际链号保存逻辑末端和独立的扫描统计。
    chunks[query.routingTarget.chainId] = {
        // 文件偏移按全局块号计算，不能把链内块数当作偏移。
        .length = chunkId->chunk() * inode_.asFile().layout.chunkSize + result.lastChunkLen,
        // 保留原始末块号和长度，供跨链选取后复算。
        .lastChunk = chunkId->chunk(),
        .lastChunkLen = result.lastChunkLen,
        // 原样带回本次扫描的字节数和块数，单块模式下并非全链总量。
        .totalChunkLen = result.totalChunkLen,
        .totalNumChunks = result.totalNumChunks};
  }

  // 所有有效结果校验通过后才交给上层合并。
  co_return chunks;
}

// 从仍存在的文件选择待清理布局，再复用按版本删除的实现。
CoTryTask<std::pair<uint32_t, bool>> FileOperation::removeChunks(size_t targetLength,
                                                                 size_t removeChunksBatchSize,
                                                                 bool dynStripe,
                                                                 storage::client::RetryOptions retry,
                                                                 LayoutType layoutType) {
  // 非文件没有普通文件块键，必须先于访问文件分支返回。
  if (!inode_.isFile()) co_return makeError(MetaCode::kNotFile, "Not file");
  // 主副布局共用文件号，但可能使用不同块大小和版本。
  const auto &file = inode_.asFile();
  // 删除副布局要求状态有效且确实保存了布局对象。
  if (layoutType == LayoutType::SECONDARY &&
      (file.secondaryLayoutStatus == SecondaryLayoutStatus::INVALID || !file.secondaryLayout)) {
    // 请求与 inode 状态不符时报告内部错误，避免误删主布局。
    co_return makeError(
        StatusCode::kFoundBug,
        fmt::format("removeChunks for secondary layout but no secondary found {}", int(file.secondaryLayoutStatus)));
  }
  // 选中的布局同时决定删除键区间和要访问的链。
  const auto &layout = layoutType == LayoutType::PRIMARY ? file.layout : *file.secondaryLayout;
  // 等待本批删除并将计数与继续标志原样交还调用者。
  co_return co_await removeChunks(storage_,
                                  routing_,
                                  userInfo_,
                                  inode_.id,
                                  layout,
                                  // 只允许主布局沿用文件的动态宽度，副布局用零表示扫描全部槽位。
                                  layoutType == LayoutType::PRIMARY && dynStripe ? file.dynStripe : 0,
                                  targetLength,
                                  removeChunksBatchSize,
                                  retry,
                                  recorder_);
}

// 用独立的文件号和布局执行一轮删除，支持 inode 已被移除的 GC 任务。
CoTryTask<std::pair<uint32_t, bool>> FileOperation::removeChunks(
    storage::client::StorageClient &storage,
    const flat::RoutingInfo &routing,
    const flat::UserInfo &userInfo,
    InodeId id,
    const Layout &layout,
    uint32_t dynStripe,
    size_t targetLength,
    size_t removeChunksBatchSize,
    storage::client::RetryOptions retry,
    std::optional<std::reference_wrapper<Recorder>> recorder) {
  // 拒绝空模板和非法宽度，后续要用块大小做除法并按槽位取链。
  CO_RETURN_ON_ERROR(layout.valid(false));
  // 保存本轮每条链的删除请求及异步回填结果。
  std::vector<storage::client::RemoveChunksOp> removeOps;
  // 未指定动态限制时覆盖整个布局。
  auto maxStripe = layout.stripeSize;
  // 非零值表示调用方提供了需要清理的前缀宽度。
  if (dynStripe) {
    // 将扫描前缀限制在实际链表长度内。
    maxStripe = std::min(dynStripe, maxStripe);
    XLOGF(DBG, "file {}, dynStripe {}", id, dynStripe);
  }
  // 为本批操作预留槽位，组装完整后才提交。
  removeOps.reserve(maxStripe);

  // 按块容量向上取整得到保留块数，传给 range 时会缩窄为 32 位，此处未检查越界。
  size_t chunksLeft = folly::divCeil(targetLength, layout.chunkSize.u64());
  // 从首个不保留的块开始，仅删除指定布局版本内的后缀。
  auto chunkRange = ChunkId::range(id, layout.version, chunksLeft);
  // 文件号为 UINT64_MAX 时无法构造范围，尚未向存储发出本批删除。
  CO_RETURN_AND_LOG_ON_ERROR(chunkRange);
  // 每条链都使用相同的起点和排他上界。
  auto [begin, end] = *chunkRange;
  // 按布局原有顺序展开索引，保证动态前缀与写入时一致。
  auto chainIndexList = layout.getChainIndexList();
  // 遍历所有需要清理的槽位，每个槽位独立受批量上限约束。
  for (size_t stripe = 0; stripe < maxStripe; stripe++) {
    // 取出槽位对应的链表索引或直接链号。
    auto chainIndex = chainIndexList[stripe];
    // 用保存的表版本限定索引解释方式。
    auto ref = flat::ChainRef{layout.tableId, layout.tableVersion, chainIndex};
    // 通过本批共用的路由信息定位删除目标。
    auto cid = routing.getChainId(ref);
    // 缺少目标时尚未下发本批，已构造的操作随返回释放。
    if (!cid) {
      XLOGF(ERR, "Failed to get ChainId by {}", ref);
      // 将路由未就绪通知调用者，不能当作已经删空。
      co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, fmt::format("Failed to get ChainId by {}", ref));
    }
    // 上限按槽位对应的请求分别计算，若多个槽位指向同一条链，这里不会合并请求。
    auto removeOp = storage.createRemoveOp(storage::ChainId(*cid),
                                           storage::ChunkId(begin),
                                           storage::ChunkId(end),
                                           removeChunksBatchSize);
    // 所有目标解析成功后再一起交给存储客户端。
    removeOps.push_back(std::move(removeOp));
  }

  // 守卫按值保存可选引用，成功与失败退出都会结束本轮计时。
  auto guard = folly::makeGuard([recorder, begin = std::chrono::steady_clock::now()] {
    // 仅启用采样时记录等待和汇总耗时。
    if (recorder) recorder->get().removeChunksLatency.addSample(std::chrono::steady_clock::now() - begin);
  });

  // 范围删除会改变存储数据，使用写请求选项。
  storage::client::WriteOptions options;
  // 把调用方提供的重试规则交给存储层，跨批继续由上层决定。
  options.retry() = retry;
  // 等待本批完成，批次级失败直接返回，不能据此推断所有链都未删除。
  CO_RETURN_ON_ERROR(co_await storage.removeChunks(removeOps, userInfo, options));

  // 先假定已清空，任一成功项报告剩余块时改为继续。
  bool more = false;
  // 用宽计数器累计多条链实际删掉的块数。
  uint64_t totalRemovedChunks = 0;
  // 先统计成功项，失败的范围也可能已删掉部分块，这些删除不计入本轮样本。
  for (const auto &op : removeOps) {
    // 失败项的计数和剩余标志不参与汇总。
    if (auto &status = op.result.statusCode; !status.hasError()) {
      // 采用存储回包中的实际删除量，最后一批可能小于上限。
      auto removed = op.result.numChunksRemoved;
      // 关联实际链号以便定位本轮删除进度。
      auto chain = flat::ChainId(op.routingTarget.chainId);
      XLOGF(DBG, "Remove {} chunks in range {} - {} at chain {}, more {}", removed, begin, end, chain, more);
      // 累加成功链已完成的工作，后续错误不会撤销这些删除。
      totalRemovedChunks += removed;
      // 存储扫描多看一项来判断是否还有块，任一范围置位就需要再查同一区间。
      more |= op.result.moreChunksInRange;
    }
  }

  // 在传播单项错误之前采样已知成功量。
  if (recorder) {
    // 记录实际删除块数，供多批清理累计。
    recorder->get().removeChunksCount.addSample(totalRemovedChunks);
    // 按整块容量估算字节量，末块可能未写满。
    recorder->get().removeChunksSize.addSample(totalRemovedChunks * layout.chunkSize);
  }
  XLOGF(DBG, "Remove {} chunks in range {}-{}, more {}", totalRemovedChunks, begin, end, more);

  // 第二遍寻找首个错误，避免部分成功被当成全部完成。
  for (const auto &op : removeOps) {
    // 任意失败链都阻止本轮返回正常的继续标志。
    if (auto &status = op.result.statusCode; status.hasError()) {
      // 提取失败目标以便与删除键区间一起排查。
      auto chain = flat::ChainId(op.routingTarget.chainId);
      XLOGF(ERR, "Failed to remove chunk range {}-{} at chain {}, err {}", begin, end, chain, status.error());
      // 可选统计只影响采样，不改变错误传播。
      if (recorder) {
        // 按第一个失败项的状态码计一次删除失败。
        recorder->get().removeChunksFailed.addSample(
            1,
            {{monitor::TagKey::kTag, folly::to<std::string>(status.error().code())}});
      }
      // 调用方收到错误时，其他链上的成功删除仍然生效。
      co_return makeError(status.error());
    }
  }

  // 全部成功才返回结果，接口将合计数收窄为 32 位，继续标志独立于计数。
  co_return std::make_pair(totalRemovedChunks, more);
}

// 整块后缀清理完成后，把最后保留块调整到目标字节位置。
CoTryTask<void> FileOperation::truncateChunk(size_t targetLength) {
  // 先检查文件类型和主布局，避免计算非法块边界。
  CHECK_FILE(inode_);

  // 尾块按主布局定位，沿用其块容量。
  const auto &layout = inode_.asFile().layout;
  // 向上取整使恰好对齐的长度仍指向最后一个完整块。
  size_t chunkCnt = folly::divCeil(targetLength, layout.chunkSize.u64());
  // 截到零时整块删除已覆盖所有数据。
  if (chunkCnt == 0) {
    // 无保留块可调整，直接完成以免零块数减一发生无符号下溢。
    co_return Void{};
  }
  // 将保留块数换成从零起算的末块号。
  auto lastChunkIndex = chunkCnt - 1;
  // 末块号必须可由文件块键的四字节字段表示。
  if (lastChunkIndex > std::numeric_limits<uint32_t>::max()) {
    // 文件过大时拒绝向截短后的错误块号发送请求。
    co_return MAKE_ERROR_F(MetaCode::kFileTooLarge, "length {} chunk id {}", targetLength, lastChunkIndex);
  }

  // 从尾块定位到操作返回都纳入截断耗时。
  RECORD_LATENCY(truncateChunkLatency);
  // 用当前主布局版本构造存储侧目标键。
  auto lastChunkId = ChunkId(inode_.id, inode_.asFile().layout.version, lastChunkIndex);
  // 目标长度减去块起点即块内新长度，对齐时等于整块容量。
  auto lastChunkLen = targetLength - lastChunkIndex * layout.chunkSize;
  // 按写入时的条带策略选中尾块对应的链引用。
  auto lastChunkChainRef = layout.getChainOfChunk(inode_, lastChunkIndex);
  // 用当前快照将链引用解析为存储链号。
  auto lastChunkChainId = routing_.getChainId(lastChunkChainRef);
  // 路由未就绪时无法安全地指定截断目标。
  if (!lastChunkChainId) {
    XLOGF(ERR, "Failed to get ChainId by {}", lastChunkChainRef);
    // 返回错误且不回滚调用方先前已删除的整块。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady,
                        fmt::format("Failed to get ChainId by {}", lastChunkChainRef));
  }
  // 传入目标块长和布局容量，存储端可缩短、扩展已有块，也可创建缺失的尾块。
  auto truncateOp = storage_.createTruncateOp(storage::ChainId(*lastChunkChainId),
                                              storage::ChunkId(lastChunkId),
                                              lastChunkLen,
                                              layout.chunkSize);
  XLOGF(INFO, "User {} truncate inode {} to targetLength {}", userInfo_.uid, inode_.id, targetLength);
  // 用只含尾块的数组视图提交请求，协程保留操作对象直到批次完成并检查批次错误。
  CO_RETURN_ON_ERROR(
      co_await storage_.truncateChunks(std::span<storage::client::TruncateChunkOp>(&truncateOp, 1), userInfo_));
  // 批次成功后只检查单项是否报错，此处不比较返回块长与目标块长。
  if (auto &status = truncateOp.result.lengthInfo; status.hasError()) {
    XLOGF(ERR,
          "Failed to truncate chunk {} to {}, {}, err {}",
          lastChunkId,
          lastChunkLen,
          layout.chunkSize,
          status.error());
    // 单项截断失败按存储错误码采样。
    ADD_FAILED(truncateChunkFailed, status.error().code());
    // 保留原错误，调用方不会继续正常的截断同步。
    co_return makeError(truncateOp.result.lengthInfo.error());
  }

  // 仅代表存储步骤成功，MetaClient 还要发 Sync 请求更新元数据。
  co_return Void{};
}

// 对指定块号区间逐点查询，保留实际存在的块及各自长度。
CoTryTask<std::map<uint32_t, uint32_t>> FileOperation::queryAllChunks(size_t begin, size_t end) {
  // 点查同样要求主布局可寻址。
  CHECK_FILE(inode_);

  // 收集单块范围请求，等待时维持操作对象的生命周期。
  std::vector<storage::client::QueryLastChunkOp> queries;
  // 从起始块逐个枚举到排他上界之前，空区间不生成请求。
  for (size_t chunk = begin; chunk < end; chunk++) {
    // 逐块映射到槽位，渐进条带下相邻块的映射随阶段变化。
    auto ref = inode_.asFile().layout.getChainOfChunk(inode_, chunk);
    // 把布局引用转换为该次点查的链号。
    auto cid = routing_.getChainId(ref);
    // 任何块无法路由时取消本批组装。
    if (!cid) {
      XLOGF(ERR, "Failed to get ChainId by {}", ref);
      // 返回未解析的引用，避免把不可达块报告为空洞。
      co_return makeError(MgmtdClientCode::kRoutingInfoNotReady, fmt::format("Failed to get ChainId by {}", ref));
    }
    // 以当前文件、版本和块号构成包含式下界。
    auto begin = meta::ChunkId(inode_.id, inode_.asFile().layout.version, chunk);
    // 下一块的键作排他上界，调用方需保证相邻块号都能编码。
    auto end = meta::ChunkId(inode_.id, inode_.asFile().layout.version, chunk + 1);
    // 每个区间只取一块，并在用户上下文中携带请求块号。
    auto query = storage_.createQueryOp(storage::ChainId(*cid),
                                        storage::ChunkId(begin),
                                        storage::ChunkId(end),
                                        1,
                                        (void *)chunk);
    // 保存请求边界，回包时据此验证命中键。
    queries.push_back(std::move(query));
  }

  // 按文件块号组织结果，缺块和存在但长度为零的块可区分。
  std::map<uint32_t, uint32_t> chunks;
  // 等待所有点查回填，后续逐项读取状态。
  auto queryResult = co_await storage_.queryLastChunk(queries, userInfo_);
  // 每轮将一个结果与其请求下界配对。
  for (auto &query : queries) {
    // 引用该项回包，检查成功后才读取末块信息。
    auto &result = query.result;
    // 解码原请求下界，作为唯一可接受的块键。
    auto begin = meta::ChunkId::unpack(query.range.begin.data());
    // 单独处理存储层显式返回的缺块和其他错误。
    if (UNLIKELY(result.statusCode.hasError())) {
      // 点查找不到块属于允许的稀疏结果。
      if (result.statusCode.error().code() == StorageClientCode::kChunkNotFound) {
        // 不为缺块构造长度零的条目。
        continue;
      }
      // 其他错误中止整批返回，防止用部分映射误判空洞。
      co_return makeError(result.statusCode.error());
    }

    // 成功但命中数为零也表示该块不存在。
    if (result.totalNumChunks == 0) {
      // 跳过没有合法末块键的空结果。
      continue;
    }

    // 从存储回包解出实际命中的普通文件块键。
    auto chunkId = meta::ChunkId::unpack(result.lastChunkId.data());
    // 编码不合法时不能安全读取其块号。
    if (!chunkId) {
      XLOGF(CRITICAL,
            "Failed to unpack chunkId queried from storage, {} {}.",
            result.lastChunkId.describe(),
            result.lastChunkLen);
      // 将回包解码失败转成数据损坏错误。
      co_return makeError(StatusCode::kDataCorruption, "Failed to unpack chunkId queried from storage");
    }
    // 单块范围只能命中下界本身，比较时也检查文件号和布局版本。
    if (chunkId != begin) {
      XLOGF(CRITICAL, "{} != {}", chunkId, begin);
      // 请求与回包不一致时拒绝写入错误位置的长度。
      co_return makeError(StatusCode::kDataCorruption, fmt::format("ChunkId {} != {}", chunkId, begin));
    }

    // 用实际块号记录块内字节数，保留存在的零长块。
    chunks[chunkId->chunk()] = result.lastChunkLen;
  }

  // 全部点查核对完成后交回按块号排序的映射。
  co_return chunks;
}

}  // namespace hf3fs::meta