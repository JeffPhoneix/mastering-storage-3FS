#include <string_view>

#include "client/kvcache/KvCacheClient.h"

namespace hf3fs::kvcache {

// 从本页配置中扣除已知表的键区间，只返回游标下方最近的一段空隙。
Result<KvCacheClient::UnknownTableScanRange> KvCacheClient::unknownTableScanRange(const TableConfigs &tables,
                                                                                  KvChunkType chunkType,
                                                                                  std::optional<ChunkId> cursor) const {
  // 类型字节本身是该类所有块的公共下界。
  const ChunkId rangeBegin(std::string(1, static_cast<char>(chunkType)));
  // 下一类型的首字节作为排他上界，避免跨入其他块类型。
  const ChunkId rangeEnd(std::string(1, static_cast<char>(chunkType + 1)));
  // 首次从命名空间末端开始，续扫则使用调用方换算后的排他位置。
  const auto requestedEnd = cursor.value_or(rangeEnd);
  // 下界不能再向下扫描，上界本身仍是合法起点。
  if (requestedEnd <= rangeBegin || requestedEnd > rangeEnd) {
    // 拒绝越界游标，避免把另一类块交给本页解码器。
    return makeError(StorageClientCode::kInvalidArg, "cursor outside requested KvCache chunk range");
  }

  // Configured ranges [type+table+':', type+table+';') are disjoint.
  // Seek to the nearest complement gap below the exclusive cursor. Neither
  // configured records nor the rest of the namespace need to be read first.
  // 先假定下方没有已知表，也就无需保存跨区间的续扫位置。
  UnknownTableScanRange range{rangeBegin, requestedEnd, std::nullopt};
  // 逐表收紧两端，只比较表名前缀，无需依赖配置容器的迭代顺序。
  for (const auto &[table, config] : tables) {
    // 非法表名会破坏区间互斥的前提，直接向上传递校验错误。
    RETURN_ON_ERROR(validateTableName(table));
    // 类型字节和表名共同限定要排除的命名空间。
    auto prefix = rangeBegin.data() + table;
    // 冒号把同名前缀的其他表与本表的逻辑键分开。
    ChunkId excludedBegin(prefix + ':');
    // 分号紧邻冒号，覆盖冒号后任意二进制后缀。
    ChunkId excludedEnd(prefix + ';');
    // 游标落在已知表内部或恰在其上界时，下扫会先碰到这张表。
    if (excludedBegin < requestedEnd && requestedEnd <= excludedEnd) {
      // 将本页上界降至该表起点，整段跳过已知键。
      range.end = std::move(excludedBegin);
    // 在游标下方找结束位置最高的已知表，它挡在本段和下一段之间。
    } else if (excludedEnd < requestedEnd && excludedEnd > range.begin) {
      // 本次只读到这张表的排他末端，保留上方的未知键。
      range.begin = std::move(excludedEnd);
      // 下一段从同一张表的起点以下继续，避免再次穿过该表。
      range.nextRangeEnd = std::move(excludedBegin);
    }
  }
  // 即使区间内没有实际记录，也要保留可能存在的下一段。
  return range;
}

// 为未知表的元数据枚举和 GC 扫描共用一套按链分页逻辑。
CoTryTask<KvCacheClient::UnknownTableChunkList> KvCacheClient::listUnknownTableChunks(
    KvChunkType chunkType,
    flat::ChainId chainId,
    std::optional<ListCursor> cursor,
    uint32_t maxResults,
    std::optional<flat::TargetId> targetId,
    std::optional<uint64_t> timeout_us) {
  // 页长至少为一，且要为下一条未读记录留出计数空间。
  if (maxResults == 0 || maxResults == UINT32_MAX) {
    // 在扩大底层请求前拒绝无法表示的页长。
    co_return makeError(StorageClientCode::kInvalidArg, "maxResults must be between 1 and UINT32_MAX - 1");
  }

  // 包含式游标和返回记录都必须是所请求类型的完整物理键。
  const auto validKey = [chunkType](const ChunkId &chunkId) {
    // 借用块标识的原始字节，保留键中的零字节。
    const auto &id = chunkId.data();
    // 排除空标识和类型不符的块后才能跳过首字节。
    if (id.empty() || static_cast<uint8_t>(id.front()) != chunkType) return false;
    // 视图只覆盖表名、分隔符和逻辑键，不复制块标识。
    std::string_view physicalKey(id.data() + 1, id.size() - 1);
    // 只取第一个冒号，逻辑键本身可以含冒号。
    const auto colon = physicalKey.find(':');
    // 表名须占一至十六字节，分隔符之后还须有逻辑键。
    return colon != std::string_view::npos && colon > 0 && colon <= 16 && colon + 1 < physicalKey.size();
  };
  // 跨区间游标已经是排他上界，首次调用则交给范围函数取默认值。
  auto upperBound = cursor ? std::make_optional(cursor->chunkIdEnd) : std::nullopt;
  // 默认无需过滤重放项，只有包含式续扫才可能遇到前缀祖先。
  size_t maxReplayed = 0;
  // 包含式游标保存上次预读但尚未交付的第一条记录。
  if (cursor && cursor->inclusive) {
    // 先确认游标可解释为物理键，再对原始字节做进位。
    if (!validKey(cursor->chunkIdEnd)) {
      // 非法续扫位置属于调用参数错误，与存储返回坏键分开报告。
      co_return makeError(StorageClientCode::kInvalidArg, "invalid inclusive KvCache scan cursor");
    }
    // The legacy RPC skips an exclusive end's entire prefix subtree. Seek from
    // the successor of the next unread ID instead, preserving the carry's NULs.
    // If the ID ends in k FF bytes, this can replay at most k prefix ancestors.
    // 保留原游标供响应过滤使用，查询上界另行计算。
    const auto &id = cursor->chunkIdEnd.data();
    // 每个末尾的全一字节都会在进位时归零，可能多扫一个较短的前缀。
    for (auto it = id.rbegin(); it != id.rend() && static_cast<uint8_t>(*it) == 0xff; ++it) ++maxReplayed;
    // 按原长度大端加一，让排他查询仍能覆盖待交付的键。
    upperBound = cursor->chunkIdEnd.incrementedAsBigEndian();
  }
  // 用宽整数合计本页、可能重放的前缀以及一条预读记录。
  const uint64_t fetchLimit = uint64_t{maxResults} + maxReplayed + 1;
  // 补偿重放后总数仍须能放入底层的三十二位数量字段。
  if (fetchLimit > UINT32_MAX) {
    // 拒绝截断计数，否则可能把缺少预读记录误判为区间结束。
    co_return makeError(StorageClientCode::kInvalidArg, "maxResults leaves no room for scan lookahead");
  }
  // 每页重新取得配置快照，游标只保留键位置，跨页热更新可能改变要排除的表。
  auto snapshot = getEffectiveConfig();
  // 缺少配置时不能把所有表都当作未知表。
  if (!snapshot) co_return makeError(StorageClientCode::kNotInitialized, "effective config not initialized");
  // 按当前快照选一段补集，每次调用只发起该段的查询。
  auto range = unknownTableScanRange(snapshot->tables, chunkType, std::move(upperBound));
  // 区间或表名校验失败时不访问存储。
  CO_RETURN_ON_ERROR(range);
  // 结果对象在协程内存活，下面借用两端边界和跨段游标。
  const auto &[begin, end, nextRangeEnd] = *range;

  // 配置存在时仍须确认用于发起扫描的客户端已创建。
  if (!txnClient_) {
    // 客户端未启动时返回初始化错误。
    co_return makeError(StorageClientCode::kNotInitialized, "KvCacheClient is not started");
  }
  // 使用调用方给出的链和扩大后的数量，未知表无需按键解析链表。
  auto op = txnClient_->createListChunksOp(chainId, begin, end, static_cast<uint32_t>(fetchLimit));
  // 指定目标时路由必须在服务中的副本里找到它，否则操作报路由错误。
  op.preferredTargetId = targetId;
  // 未配置全局用户时保留默认身份。
  flat::UserInfo userInfo;
  // 未知表没有单表身份覆盖，沿用本页快照的全局设置。
  if (snapshot->uid) {
    // 将用户号传给本次存储查询。
    userInfo.uid = *snapshot->uid;
  }
  // 此处直接调用存储列举，正超时按微秒收紧读重试预算，外层没有整页事务重试。
  auto options = buildReadOptions(false, timeout_us);
  // 直接等待批量列举调用完成，调用本身失败时立即返回。
  CO_RETURN_ON_ERROR(co_await txnClient_->listChunks({&op, 1}, userInfo, options));
  // 批次完成后还要检查这一条链查询的独立结果。
  CO_RETURN_ON_ERROR(op.result.statusCode);

  // 直接在操作持有的向量上过滤和截页，最后移交给结果。
  auto &chunks = op.result.chunkMetaVec;
  // 首条记录没有前驱，后续只需保留上一条标识的地址。
  const ChunkId *previous = nullptr;
  // 预读和重放项也要验证范围、顺序和键格式，上层只校验并解码本页保留的内联内容。
  for (const auto &chunk : chunks) {
    // 按原始块标识检查半开区间，防止混入被排除的表。
    if (chunk.chunkId < begin || chunk.chunkId >= end) {
      // 返回范围与请求不符时整页失败，禁止用越界键推进游标。
      co_return MAKE_ERROR_F(StorageClientCode::kFoundBug,
                             "listChunks returned chunk {} outside [{}, {}) on chain {}",
                             chunk.chunkId,
                             begin,
                             end,
                             chainId);
    }
    // 存储对旧式键逐字节取反排序，公共前缀短键在先，要求严格递增。
    if (previous && storage::compareSyncChunkIds(previous->data(), chunk.chunkId.data()) >= 0) {
      // 重复或逆序都破坏续扫位置，按存储顺序异常上报。
      co_return MAKE_ERROR_F(StorageClientCode::kFoundBug,
                             "listChunks returned chunk {} after {} against native storage order on chain {}",
                             chunk.chunkId,
                             *previous,
                             chainId);
    }
    // 检查期间不改动向量，前驱指针可供下一轮比较。
    previous = &chunk.chunkId;
    // 范围正确也可能缺少表名或逻辑键。
    if (!validKey(chunk.chunkId)) {
      // 将存储中的残缺键报告为数据损坏，阻止后续拆分。
      co_return MAKE_ERROR_F(StorageClientCode::kDataCorruption,
                             "invalid KvCache chunk key {} on chain {}",
                             chunk.chunkId,
                             chainId);
    }
  }

  // 只按键位置识别重放，即使页间删除了预读记录，仍可从它之后的第一条继续。
  size_t replayed = 0;
  // 排他跨段游标不需要去重。
  if (cursor && cursor->inclusive) {
    // 用原始未读标识比较，不能拿进位后的查询上界代替。
    const std::string_view nextId = cursor->chunkIdEnd.data();
    // 按存储顺序越过游标之前的记录，遇到相等或更靠后的键就停止。
    while (replayed < chunks.size() && storage::compareSyncChunkIds(chunks[replayed].chunkId.data(), nextId) < 0) {
      // 仅允许进位预算内的真前缀重放，其他记录不能静默丢弃。
      if (replayed >= maxReplayed || !nextId.starts_with(chunks[replayed].chunkId.data())) {
        // 意外重放会破坏分页完整性，拒绝交付这一页。
        co_return MAKE_ERROR_F(StorageClientCode::kFoundBug,
                               "listChunks unexpectedly replayed {} before cursor {} on chain {}",
                               chunks[replayed].chunkId,
                               cursor->chunkIdEnd,
                               chainId);
      }
      // 当前前缀属于已读部分，继续检查紧随其后的键。
      ++replayed;
    }
  }
  // 验证完成后一次性移除重放区，此后下标从未读部分起算。
  chunks.erase(chunks.begin(), chunks.begin() + replayed);

  // 组装本页记录、配置和下一次调用的位置。
  UnknownTableChunkList result;
  // scanAndGCUnknownTables 用本页快照取得全局用户和接管宽限期，避免清理时再查配置。
  result.config = std::move(snapshot);
  // 去重后超过页长才有可用的下一条未读键。
  if (chunks.size() > maxResults) {
    // The unread record is a stable logical position even if it is deleted
    // before the next call. No metadata is cached across pages.
    // 保存首条未交付记录的标识并标为包含式，下次重新读取其内容。
    result.nextCursor = ListCursor{chunks[maxResults].chunkId, true};
    // 只交付页长以内的记录，下一页会从预读键重新取值。
    chunks.resize(maxResults);
  // 没拿到下一条未读键时，本段应已耗尽。
  } else {
    // 服务端若仍提示有后续记录，就缺少安全续扫所需的位置。
    if (op.result.moreChunksInRange) {
      // 返回协议异常，避免直接跳到下一段而漏掉当前段尾部。
      co_return makeError(StorageClientCode::kFoundBug, "listChunks returned no lookahead with more chunks");
    }
    // There may be no records in this gap, but later gaps still need scanning.
    // 空页也能携带跨段排他游标，消费者应以游标是否存在判断结束。
    if (nextRangeEnd) result.nextCursor = ListCursor{*nextRangeEnd};
  }
  // 转移截页后的块元数据，避免复制每条内联内容。
  result.chunks = std::move(chunks);
  // 返回这一段的结果，由调用者决定何时继续扫描。
  co_return result;
}

// 按实际表名返回未配置表的对象，供 GC 按物理表归集。
CoTryTask<KvUnknownTableBlobList> KvCacheClient::listUnknownTableBlobs(flat::ChainId chainId,
                                                                       std::optional<ListCursor> cursor,
                                                                       uint32_t maxResults,
                                                                       std::optional<flat::TargetId> targetId,
                                                                       std::optional<uint64_t> timeout_us) {
  // 限定元数据块类型，透传指定链、目标、页长和本次超时。
  auto page =
      co_await listUnknownTableChunks(KvMetaChunk, chainId, std::move(cursor), maxResults, targetId, timeout_us);
  // 底层扫描失败时不发布部分结果。
  CO_RETURN_ON_ERROR(page);
  // 将原始块页转换为携带表名的对象页。
  KvUnknownTableBlobList result;
  // 每条通过校验的元数据对应一个对象。
  result.blobs.reserve(page->chunks.size());
  // 保留存储顺序，便于消费者识别物理表切换。
  for (const auto &chunk : page->chunks) {
    // 借用本页记录中的标识，构造结果时再复制键。
    const auto &id = chunk.chunkId.data();
    // 类型字节已在扫描阶段验证，可直接跳过。
    std::string_view physicalKey(id.data() + 1, id.size() - 1);
    // 首个冒号的位置和两侧非空条件已由整页校验确认。
    const auto colon = physicalKey.find(':');
    // 每个对象独立接收持久化字段和块头中的版本信息。
    KvCacheBlobMeta meta;
    // 任一内联校验或解码失败都使整页失败，调用者不会收到前半页。
    CO_RETURN_ON_ERROR(meta.deserializeFromChunkMeta(chainId, chunk));
    // 从物理键取逻辑部分，从元数据还原树根和深度。
    KvBlobKey key(std::string(physicalKey.substr(colon + 1)), meta.root, meta.depth);
    // 复制表名并记录发现对象的实际链，后续无需猜测未知表的映射。
    result.blobs.push_back(
        {std::string(physicalKey.substr(0, colon)), KvBlobInfo{std::move(key), std::move(meta), chainId}});
  }

  // 完整保留包含式标志，空页也可能需要继续。
  result.nextCursor = std::move(page->nextCursor);
  // 所有对象转换成功后才交付本页。
  co_return result;
}

}  // namespace hf3fs::kvcache
