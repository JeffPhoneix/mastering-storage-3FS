#include "client/blob_kv/TableEvent.h"

#include <cstring>
#include <deque>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/TableCatalog.h"
#include "common/utils/SysResource.h"

namespace hf3fs::blob_kv {

namespace {
// 所有操作共用目录中的 TableEvent 前缀，建表、归档等操作类型只写在正文里。
constexpr char kTableEventPrefix[] = {static_cast<char>(storage::ChunkIdPrefix::BlobKvCatalog),
                                      static_cast<char>(CatalogKeyKind::TableEvent)};
// 固定键长包含两字节前缀及原始 UUID，解析前先检查长度。
constexpr size_t kTableEventKeyBytes = sizeof(kTableEventPrefix) + sizeof(Uuid);
// 即使主调用没有期限，单次审计写也只分配三秒预算。
constexpr uint64_t kEventMaxWriteTimeoutUs = 3'000'000;
}  // namespace

// 在写入前同时检查事件语义和实际编码后的大小。
Result<std::string> TableEventRecord::encode() const {
  // 沿用建表时的名称约束，避免写入无法按名查询的记录。
  RETURN_ON_ERROR(validateTableName(tableName));
  // 拒绝零时间、非法标识和未知操作，来源及明细也必须能按单行输出。
  if (timestampUs == 0 || !UuidV7::isValid(eventId) || tableId.is_nil() || tableEventKindName(kind) == "unknown" ||
      !TableEventLog::isSingleLineText(actor) || !TableEventLog::isSingleLineText(detail)) {
    // 字段不合规属于写入参数错误，追加方只记告警。
    return makeError(StatusCode::kInvalidArg, "Invalid table event record");
  }
  // 先序列化整个事件，将字段编码开销纳入大小检查。
  auto bytes = serde::serialize(*this);
  // 比较完整编码长度，不能只限制明细文本。
  if (bytes.size() > kInlineValueMaxSize) {
    // 超出内联上限时放弃这次事件写入。
    return makeError(StatusCode::kInvalidArg, "Table event record exceeds inline limit");
  }
  // 调用方持有编码结果直到异步写结束。
  return bytes;
}

// 将持久化正文恢复为事件，读取侧把格式或字段异常统一归为损坏。
Result<TableEventRecord> TableEventRecord::decode(std::string_view bytes) {
  // 在反序列化前拒绝超过事件上限的输入。
  if (bytes.size() > kInlineValueMaxSize) {
    // 超长的已有记录不能按合法事件参与归并。
    return makeError(StatusCode::kDataCorruption, "Table event record exceeds inline limit");
  }
  // 用独立对象接收字段，解码完成后不依赖列表正文。
  TableEventRecord record;
  // 检查二进制格式能否还原，失败时保留底层诊断。
  if (auto decoded = serde::deserialize(record, bytes); !decoded) {
    // 把反序列化失败转换成目录数据损坏。
    return makeError(StatusCode::kDataCorruption, fmt::format("Unreadable table event record: {}", decoded.error()));
  }
  // 复用写入规则检查已还原的字段和编码长度。
  if (auto valid = record.encode(); !valid) {
    // 将写侧参数错误转换为读侧损坏错误。
    return makeError(StatusCode::kDataCorruption, valid.error().message());
  }
  // 返回通过校验的事件，键值一致性由列表流程另行验证。
  return record;
}

// 绑定目录存储，并在第一次追加前固定来源信息。
TableEventLog::TableEventLog(KeyStore &store)
    : store_(store),
      // 缓存主机和进程标识，避免每次写入都重新查询。
      callerHostPid_(detectCallerHostPid()) {}

// 生成可直接放入审计记录的单行来源字符串。
std::string TableEventLog::detectCallerHostPid() {
  // 查询当前进程所在主机，允许系统查询失败。
  auto host = SysResource::hostname();
  // 主机名缺失、为空或含分隔字符时退回固定占位名。
  const std::string_view hostView =
      (host && !host->empty() && isSingleLineText(*host)) ? std::string_view(*host) : std::string_view("unknown");
  // 在主机名所有者离开作用域前复制文本并附上进程号。
  return fmt::format("{}:{}", hostView, SysResource::pid());
}

// 构造可按 UUIDv7 字节顺序比较的二进制目录键。
Result<ChunkId> TableEventLog::makeKey(Uuid eventId) {
  // 先校验版本位和变体位，防止其他 UUID 格式混入事件区间。
  if (!UuidV7::isValid(eventId)) {
    // 无效标识无法作为事件键，交由追加方跳过。
    return makeError(StatusCode::kInvalidArg, "Table event ID must be an RFC 9562 version 7 UUID");
  }
  std::string key;
  // 一次预留前缀与标识所需的全部字节。
  key.reserve(kTableEventKeyBytes);
  // 按显式长度复制无字符串终止符的目录前缀。
  key.append(kTableEventPrefix, sizeof(kTableEventPrefix));
  // 直接追加原始标识字节，保留时间部分的大端顺序。
  key.append(eventId.asStringView());
  // 将键缓冲区交给存储层使用的 ChunkId。
  return ChunkId(std::move(key));
}

// 从列出的键中提取事件标识，不能仅凭区间命中就信任键格式。
Result<Uuid> TableEventLog::parseKey(const ChunkId &key) {
  // 借用键字节完成长度和前缀检查。
  const std::string_view bytes = key.data();
  // 限制总长并核对两字节前缀，防止误读其他目录项。
  if (bytes.size() != kTableEventKeyBytes ||
      !bytes.starts_with(std::string_view(kTableEventPrefix, sizeof(kTableEventPrefix)))) {
    // 不匹配时停止解析，避免越界复制后缀。
    return makeError(StatusCode::kInvalidArg, "Not a table event key");
  }
  Uuid eventId;
  // 跳过目录前缀，把完整后缀复制进独立 UUID 对象。
  std::memcpy(eventId.data, bytes.data() + sizeof(kTableEventPrefix), sizeof(eventId.data));
  // 长度正确仍需校验 UUIDv7 的版本和变体。
  if (!UuidV7::isValid(eventId)) {
    // 非法后缀由列表路径告警并跳过。
    return makeError(StatusCode::kInvalidArg, "Invalid table event UUIDv7");
  }
  // 返回键中标识供正文比对。
  return eventId;
}

// 为所有 SSD 链构造相同的事件扫描区间。
std::pair<ChunkId, ChunkId> TableEventLog::keyRange() {
  // 只有前缀的短键排在所有事件键之前。
  ChunkId begin(std::string(kTableEventPrefix, sizeof(kTableEventPrefix)));
  // 将前缀按大端加一，得到排除下一目录类型的上界。
  return {begin, begin.incrementedAsBigEndian()};
}

// 主目录变更已生效，审计协程只负责尝试追加并报告告警。
CoTask<void> TableEventLog::append(TableEventKind kind,
                                   Uuid tableId,
                                   std::string_view tableName,
                                   const flat::UserInfo &user,
                                   std::string detail,
                                   Deadline deadline) {
  // 先取审计预算上限，主调用有更短期限时再缩减。
  uint64_t budgetUs = kEventMaxWriteTimeoutUs;
  // 主调用已经超时则跳过生成和写入。
  if (deadline.expired()) {
    XLOGF(WARN,
          "Skip {} event for table {} ({}): caller deadline expired",
          tableEventKindName(kind),
          tableName,
          tableId);
    // 仅结束审计，调用方仍可返回目录变更结果。
    co_return;
  }
  // 有限期限需要按此刻剩余时间裁剪。
  if (const auto remaining = deadline.remaining()) {
    // 用微秒与写入预算比较，转换为无符号数前先判断正负。
    const auto remUs = remaining->asUs().count();
    // 两次取时之间可能已到期，剩余不足一微秒也会截为零。
    if (remUs <= 0) {
      XLOGF(WARN,
            "Skip {} event for table {} ({}): caller deadline expired",
            tableEventKindName(kind),
            tableName,
            tableId);
      // 不再派发已无预算的审计请求。
      co_return;
    }
    // 只有调用方剩余时间更短时才收紧上限。
    if (static_cast<uint64_t>(remUs) < budgetUs) {
      // 保存当前剩余微秒数，稍后由此创建写入期限。
      budgetUs = static_cast<uint64_t>(remUs);
    }
  }
  // 用户和组同时为零时取客户端身份，审计字段与写入请求使用同一用户。
  const flat::UserInfo effectiveUser = (user.uid == 0 && user.gid == 0) ? Client::makeUserInfo() : user;
  // 同一次取时同时用于事件时间和生成排序标识。
  const UtcTime now = UtcTime::now();
  // 将非正时间兜底为一微秒，满足编码的非零约束。
  const uint64_t timestampUs = now.toMicroseconds() > 0 ? static_cast<uint64_t>(now.toMicroseconds()) : uint64_t{1};
  // 组装一份独立事件，后续写入无需再读取表记录。
  TableEventRecord event{.timestampUs = timestampUs,
                         // 实例生成器为本次追加分配 UUIDv7，排序不依赖正文时间戳。
                         .eventId = idGen_.next(now),
                         // 保存目录调用方指定的操作类型。
                         .kind = kind,
                         // 绑定发生变更的表实例，区分同名表的不同生命周期。
                         .tableId = tableId,
                         // 复制借用的名称，使事件对象拥有文本。
                         .tableName = std::string(tableName),
                         // 记录经过默认身份处理的用户编号。
                         .uid = effectiveUser.uid,
                         // 使用构造日志对象时缓存的进程信息。
                         .actor = callerHostPid_,
                         // 接管目录操作生成的变更明细。
                         .detail = std::move(detail)};
  // 用刚生成的标识构造只属于此次变更的键。
  auto key = makeKey(event.eventId);
  // 在创建写操作前验证并序列化正文。
  auto bytes = event.encode();
  // 键或正文无效都无法追加，优先报告键错误。
  if (!key || !bytes) {
    XLOGF(WARN,
          "Skip invalid {} event for table {} ({}): {}",
          tableEventKindName(kind),
          tableName,
          tableId,
          !key ? key.error() : bytes.error());
    // 放弃本条审计，不回滚已提交的目录操作。
    co_return;
  }
  // 单条写操作借用编码缓冲区，协程等待完成前保持其存活。
  KeyStore::WriteOp op{.chunkId = std::move(*key),
                       .data = {reinterpret_cast<const uint8_t *>(bytes->data()), bytes->size()},
                       // 若键已存在则拒绝覆盖，保留原审计记录。
                       .failIfExists = true};
  // 此时才按先前取样的微秒预算创建新期限，组装和编码事件的耗时未从预算中扣除。
  auto written =
      co_await store_.batchWrite(kCatalogTableRouting, {&op, 1}, effectiveUser, Deadline::fromTimeout(budgetUs));
  // 批调用出错取外层原因，否则检查单项结果，两者都只告警。
  const auto &status = written ? op.result : written.error();
  XLOGF_IF(WARN,
           !status,
           "Failed to record {} event for table {} ({}): {}",
           tableEventKindName(kind),
           tableName,
           tableId,
           status);
}

// 从各链降序页中逐次挑出全局最大事件键，直到取得所需匹配数。
CoTryTask<std::vector<TableEventRecord>> TableEventLog::list(const TableEventFilter &filter,
                                                             const flat::UserInfo &user,
                                                             Deadline deadline) const {
  // 并发度为零会使补页循环始终无法选中链。
  if (filter.concurrency == 0) {
    // 在访问存储前拒绝无效窗口。
    co_return makeError(StatusCode::kInvalidArg, "Invalid table event concurrency");
  }
  // 省略表名时允许跨表查询。
  if (!filter.tableName.empty()) {
    // 显式表名需符合目录命名约束。
    CO_RETURN_ON_ERROR(validateTableName(filter.tableName));
  }
  // 全零 UUID 不能代替未设置的过滤条件。
  if (filter.tableId && filter.tableId->is_nil()) {
    // 拒绝不可能对应有效表实例的筛选值。
    co_return makeError(StatusCode::kInvalidArg, "Table UUID filter cannot be nil");
  }
  // 取得所有链共用的初始边界，后续各链独立缩小上界。
  const auto [begin, end] = keyRange();
  // 有任一筛选条件时，读到的事件可能不计入返回限额。
  const bool filtered = !filter.tableName.empty() || filter.tableId.has_value();
  // 过滤或无限查询使用最大页，无过滤的小限额可缩短每链首批读取。
  const uint32_t pageSize =
      (filtered || filter.limit == 0 || filter.limit > kMaxCatalogPageSize) ? kMaxCatalogPageSize : filter.limit;

  // 每条链保留独立断点和待归并队列，页间无需重读已缓存事件。
  struct ChainStream {
    // 标识下一次发起列表请求的 SSD 链。
    flat::ChainId chain{};
    // 本链下一页排他上界，初始为事件区间终点。
    ChunkId nextEnd;
    // 初始允许取首页，末页后仍须消费已缓存的事件。
    bool more = true;
    // 保持本链降序，将排序用的原始键和已解码正文一起保存。
    std::deque<std::pair<ChunkId, TableEventRecord>> ready{};
  };
  // 所有链流归本次查询协程持有。
  std::vector<ChainStream> streams;
  // 按固定键链数量预留状态空间。
  streams.reserve(store_.chains().size());
  // 路由键中没有表名或表 UUID，指定单表也要从所有链取事件。
  for (auto chain : store_.chains()) {
    // 每条链都从事件区间顶端向下读。
    streams.push_back({.chain = chain, .nextEnd = end});
  }

  // 归并取出事件后才筛选，避免把不匹配项计入限额。
  const auto matches = [&](const TableEventRecord &event) {
    // 表名与 UUID 条件同时生效，未指定的维度直接放行。
    return (filter.tableName.empty() || event.tableName == filter.tableName) &&
           (!filter.tableId || event.tableId == *filter.tableId);
  };

  // 只收集通过筛选的事件，顺序由归并决定。
  std::vector<TableEventRecord> events;
  // 无限查询不根据未知结果数预分配。
  if (filter.limit != 0) {
    // 初始容量至多一页，避免按过大的外部限额立即分配。
    events.reserve(filter.limit < kMaxCatalogPageSize ? filter.limit : kMaxCatalogPageSize);
  }
  // 每轮消费当前最大的事件键，只有匹配项才占用限额。
  while (filter.limit == 0 || events.size() < filter.limit) {
    // 先让每条未耗尽的链都有可比较的队首，坏记录占满一页时继续补页。
    while (true) {
      // 保存本批需取页的流下标，后续按请求次序映射回原链。
      std::vector<size_t> needPage;
      // 一批最多覆盖指定并发数的链，剩余链留给下一批。
      for (size_t i = 0; i < streams.size() && needPage.size() < filter.concurrency; ++i) {
        // 有缓存先消费，只有队空且可能还有数据才发起读取。
        if (streams[i].ready.empty() && streams[i].more) {
          // 记录本轮缺少队首的链。
          needPage.push_back(i);
        }
      }
      // 没有待补页的链时可以安全比较所有队首。
      if (needPage.empty()) {
        // 退出补页循环，进入全局归并。
        break;
      }
      // 只为入选链创建列表操作。
      std::vector<KeyStore::ListOp> ops;
      ops.reserve(needPage.size());
      // 按选中顺序构造请求，返回结果沿用同一下标。
      for (size_t idx : needPage) {
        // 每项指定独立的链与续扫上界。
        ops.push_back({.chainId = streams[idx].chain,
                       .chunkIdBegin = begin,
                       // 续页排除上次列表末键，哪怕该记录后来被丢弃。
                       .chunkIdEnd = streams[idx].nextEnd,
                       .maxResults = pageSize});
      }
      // 使用调用方身份和总期限等待本批列表完成。
      CO_RETURN_ON_ERROR(co_await store_.listChunks(ops, user, deadline));
      // 只额外读取缺少完整内联正文的事件键。
      std::vector<ChunkId> fallbackIds;
      // 保存批内链序号和页内位置，补读后按原顺序还原。
      std::vector<std::pair<size_t, size_t>> fallbackPositions;
      // 逐链检查操作状态并收集补读需求。
      for (size_t k = 0; k < ops.size(); ++k) {
        // 批量调用成功仍可能有单链失败。
        if (!ops[k].status) {
          // 任何链读取失败都无法保证全局次序，整次查询返回错误。
          co_return makeError(ops[k].status);
        }
        // 按页内顺序登记正文缺口，回填时沿用相同遍历顺序。
        for (size_t entryIdx = 0; entryIdx < ops[k].results.size(); ++entryIdx) {
          const auto &meta = ops[k].results[entryIdx];
          // 空正文或长度不符都不能直接解码。
          if (meta.inlineData.empty() || meta.inlineData.size() != meta.length) {
            // 将需要补读的键汇入同一批次。
            fallbackIds.push_back(meta.chunkId);
            // 同步保存位置，区分不同链上相同的页内下标。
            fallbackPositions.emplace_back(k, entryIdx);
          }
        }
      }
      // 持有补读缓冲区直到所有正文完成解码。
      std::vector<KeyStore::ReadResult> fallbackReads;
      // 正文齐全时省去额外的读取请求。
      if (!fallbackIds.empty()) {
        // 跨链缺失正文按目录路由统一补读。
        auto reads = co_await store_.batchRead(kCatalogTableRouting, fallbackIds, user, deadline);
        // 补读批次失败则无法恢复这批事件，直接传出错误。
        CO_RETURN_ON_ERROR(reads);
        // 接管结果，让后续正文视图在解码期间有效。
        fallbackReads = std::move(*reads);
      }
      // 只在遇到登记过的位置时消耗一个补读槽。
      size_t fallbackCursor = 0;
      // 按收集补读键时的顺序重走各页。
      for (size_t k = 0; k < ops.size(); ++k) {
        // 由批内下标找回原始链流。
        auto &stream = streams[needPage[k]];
        auto &op = ops[k];
        // KeyStore 已将声称有后页的空页判为错误，续扫时一定有末键可用。
        stream.more = op.moreChunksInRange && !op.results.empty();
        // 非空页才有可保存的边界。
        if (!op.results.empty()) {
          // 在移动键进队列前复制末键，跳过坏记录也能继续推进。
          stream.nextEnd = op.results.back().chunkId;
        }
        // 每条记录按列表顺序验证，保持单链队列降序。
        for (size_t entryIdx = 0; entryIdx < op.results.size(); ++entryIdx) {
          auto &meta = op.results[entryIdx];
          // 默认借用列表内联正文。
          std::string_view payload = meta.inlineData;
          // 仅当下一补读位置正好对应当前项时才替换正文。
          if (fallbackCursor < fallbackPositions.size() &&
              fallbackPositions[fallbackCursor] == std::pair{k, entryIdx}) {
            // 取出该项读取结果并推进补读下标。
            const auto &read = fallbackReads[fallbackCursor++];
            // 读取未命中时核实是否确实缺失。
            if (!read.found) {
              // 其他读取故障不能通过丢弃事件掩盖。
              if (read.status.code() != StorageClientCode::kChunkNotFound) {
                // 将单项故障作为整次查询的错误返回。
                co_return makeError(read.status);
              }
              // 已确认不存在的记录不再参与归并。
              continue;
            }
            // 用补读缓冲区的实际长度构造临时正文视图。
            payload = {reinterpret_cast<const char *>(read.data.data()), read.data.size()};
          }
          // 从列表原键独立恢复事件标识。
          auto keyEventId = parseKey(meta.chunkId);
          // 键不符合事件格式时记录告警。
          if (!keyEventId) {
            XLOGF(WARN, "Skipping invalid table event key {}: {}", meta.chunkId, keyEventId.error());
            // 跳过坏键并继续处理本页后续项。
            continue;
          }
          // 按持久化格式校验正文和事件字段。
          auto decoded = TableEventRecord::decode(payload);
          // 无法解码的事件只影响自身。
          if (!decoded) {
            XLOGF(WARN, "Skipping unreadable table event {}: {}", meta.chunkId, decoded.error());
            // 让其他合法事件仍有机会进入结果。
            continue;
          }
          // 键与正文必须指向同一事件，否则排序依据与展示内容不一致。
          if (decoded->eventId != *keyEventId) {
            XLOGF(WARN, "Skipping mismatched table event {}", meta.chunkId);
            // 丢弃标识错配的条目。
            continue;
          }
          // 将合法记录连同排序键移入该链队尾，脱离本批列表缓冲区。
          stream.ready.emplace_back(std::move(meta.chunkId), std::move(*decoded));
        }
      }
    }

    // 用越界下标表示尚未找到任何非空队列。
    size_t newestStream = streams.size();
    // 每条链内部已降序，只需比较各链队首。
    for (size_t i = 0; i < streams.size(); ++i) {
      // 首个非空队列成为候选，此后只在键更大时替换。
      if (!streams[i].ready.empty() && (newestStream == streams.size() ||
                                        streams[i].ready.front().first > streams[newestStream].ready.front().first)) {
        // 保留当前最大事件键所在的流下标。
        newestStream = i;
      }
    }
    // 补页后仍无队首说明全部链已耗尽。
    if (newestStream == streams.size()) {
      // 即使匹配数不足限额也结束查询。
      break;
    }
    // 先移出最大键对应的正文，再销毁其队列节点。
    TableEventRecord popped = std::move(streams[newestStream].ready.front().second);
    // 无论是否匹配都消费该项，队空时下一轮重新补页。
    streams[newestStream].ready.pop_front();
    // 同时满足指定的表名和实例条件才占一个名额。
    if (matches(popped)) {
      // 将正文所有权交给按降序排列的结果集。
      events.push_back(std::move(popped));
    }
  }
  // 返回已匹配事件，全部耗尽时允许结果为空。
  co_return events;
}

}  // namespace hf3fs::blob_kv
