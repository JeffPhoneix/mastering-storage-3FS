#include "client/blob_kv/TableCatalog.h"

#include <algorithm>
#include <array>

#include "client/blob_kv/ChunkFooter.h"
#include "client/blob_kv/Metrics.h"

namespace hf3fs::blob_kv {
namespace {

// 表名键以目录命名空间和种类两个字节开头，构造键和扫描边界共用此前缀。
constexpr char kTableByNamePrefix[] = {static_cast<char>(storage::ChunkIdPrefix::BlobKvCatalog),
                                       static_cast<char>(CatalogKeyKind::TableByName)};

// 为统计或巡检记录构造按表身份隔离的二进制键。
ChunkId tableKey(CatalogKeyKind kind, Uuid table) {
  // 先写目录前缀和记录种类，使同一表的不同辅助记录互不覆盖。
  std::string key{static_cast<char>(storage::ChunkIdPrefix::BlobKvCatalog), static_cast<char>(kind)};
  // 追加 UUID 的原始字节，同名重建的表不会继承旧表的统计或断点。
  key.append(table.asStringView());
  // 将完整键交给 ChunkId 持有，后续异步操作无需引用局部字符串。
  return ChunkId(std::move(key));
}

// 统一统计读写、建表初始化和清理时使用的键格式。
ChunkId tableStatsKey(Uuid table) { return tableKey(CatalogKeyKind::TableStats, table); }

// 将单键读取结果解释成扫描快照及其可选的增量日志。
Result<TableStatsRecord> decodeStats(const KeyStore::ReadResult &read) {
  // 保留未找到或其他读取错误，调用方据此区分可创建和必须中止的情况。
  if (!read.found) return makeError(read.status);
  TableStatsRecord record;
  // 在读取缓冲区有效期间按实际字节数解码，保留内容中的零字节。
  auto decoded =
      serde::deserialize(record, std::string_view(reinterpret_cast<const char *>(read.data.data()), read.data.size()));
  // 已读到内容却无法解释时报告损坏，扫描写回路径可据版本修复。
  if (!decoded)
    // 附带原始解码错误，便于扫描端在替换坏统计前记录原因。
    return makeError(StatusCode::kDataCorruption, fmt::format("Unreadable statistics: {}", decoded.error()));
  // 返回独立的统计对象，后续合并可直接修改其计数。
  return record;
}

// 目录分页只保存一条链的断点，编码后交给调用方跨请求传递。
struct Cursor {
  // 从零开始索引固定的 SSD 链数组，不能按真实链号解释。
  SERDE_STRUCT_FIELD(chainIndex, Varint32{});
  // 非空时保存当前链上一次列举的最后一个完整键。
  SERDE_STRUCT_FIELD(end, std::string{});
};

// 点查和列举共用此检查，防止把错放在另一表名下的记录交给调用方。
Result<TableRecord> decodeRead(const KeyStore::ReadResult &read, std::string_view name) {
  // 批量读取成功仍可能有单键失败，未命中时直接沿用该项状态。
  if (!read.found) return makeError(read.status);
  // 按读取到的有效长度解码主记录并校验其内部约束。
  auto record = decodeTableRecord({reinterpret_cast<const char *>(read.data.data()), read.data.size()});
  // 记录损坏时停止，避免随后把未解码的名称当成有效表名。
  RETURN_ON_ERROR(record);
  // 将内容中的名称与请求名或扫描键解析出的名称交叉核对。
  if (record->name != name) {
    // 键值各自合法但归属不一致也属于目录损坏。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("Catalog key {} holds record for {}", name, record->name));
  }
  // 只有名称吻合的记录才能用于打开或后续条件修改。
  return record;
}

// 生命周期跨进程持久化，统一使用 UTC 微秒时间比较到期时刻。
uint64_t nowUs() { return static_cast<uint64_t>(UtcTime::now().toMicroseconds()); }

}  // namespace

// 在编码前和拆键后执行相同的表名约束。
Result<Void> validateTableName(std::string_view name) {
  // 按字节限制非空名称，并禁止名称内部出现用作终止符的零字节。
  if (name.empty() || name.size() > kMaxTableNameBytes || name.find('\0') != name.npos) {
    // 输入不合规时返回参数错误，避免生成无法反向解析的键。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("Table name must contain 1..{} bytes and no NUL", kMaxTableNameBytes));
  }
  // 合法名字节原样保留，不做字符集转换。
  return Void{};
}

// 将表名编码为 SSD 上唯一的目录主键。
Result<ChunkId> tableCatalogKey(std::string_view name) {
  // 名称校验失败时不构造键，也不会进入后续存储访问。
  RETURN_ON_ERROR(validateTableName(name));
  // Termination makes names prefix-free for the engine's inverted-key ordering.
  // 显式追加终止字节，使短表名的完整键不会成为更长表名键的前缀。
  return ChunkId(std::string(kTableByNamePrefix, sizeof(kTableByNamePrefix)) + std::string(name) + '\0');
}

// 从列举得到的原始键中提取名称，返回的视图依赖输入键存活。
Result<std::string_view> parseTableCatalogKey(const ChunkId &key) {
  // 借用完整二进制键，下面的裁剪只移动视图边界。
  std::string_view bytes = key.data();
  // 同时检查命名空间和种类，避免把统计等辅助键解释成表名。
  if (!bytes.starts_with(std::string_view(kTableByNamePrefix, sizeof(kTableByNamePrefix)))) {
    // 前缀错误交给列举方决定是否通过坏键回调跳过。
    return makeError(StatusCode::kInvalidArg, "Not a table catalog key");
  }
  // 去掉两个固定字节后才检查名称及其终止符。
  bytes.remove_prefix(sizeof(kTableByNamePrefix));
  // 先判空再取末字节，拒绝只有前缀或缺失终止符的键。
  if (bytes.empty() || bytes.back() != '\0') {
    // 缺少终止符时无法确认编码完整，拒绝截取名称。
    return makeError(StatusCode::kInvalidArg, "Unterminated table catalog name");
  }
  // 仅去掉最后一个零字节，让名称内部多余的零仍能被检测。
  bytes.remove_suffix(1);
  // 对剩余部分复用建表校验，排除空名、超长和嵌入零。
  RETURN_ON_ERROR(validateTableName(bytes));
  // 返回不含前缀和终止符的名称供记录比对。
  return bytes;
}

// 用相邻种类前缀界定所有表名键的扫描区间。
std::pair<ChunkId, ChunkId> tableCatalogRange() {
  // 以裸前缀作为包含在内的下界，覆盖该种类的所有名称。
  ChunkId begin(std::string(kTableByNamePrefix, sizeof(kTableByNamePrefix)));
  // 将前缀按大端递增得到排他上界，使统计键落在范围外。
  return {begin, begin.incrementedAsBigEndian()};
}

// 在建表、更新和读回时检查目录字段之间的约束，不访问当前部署。
Result<Void> validateTableRecord(const TableRecord &record) {
  // 先确保记录中的名字也能独立编码为合法目录键。
  RETURN_ON_ERROR(validateTableName(record.name));
  // 身份、两层集群和链表定位信息、映射算法与创建时间缺一不可。
  if (record.id.is_nil() || record.keyCluster.empty() || record.chunkCluster.empty() || record.keyChainTableId == 0 ||
      record.keyChainTableVersion == 0 || record.chunkChainTableId == 0 || record.chunkChainTableVersion == 0 ||
      record.keyChainMapper.empty() || record.chunkChainMapper.empty() || record.createdAtUs == 0) {
    // 缺少这些信息时无法可靠重建表配置，拒绝该记录。
    return makeError(StatusCode::kInvalidArg, "Missing table identity or placement");
  }
  // 确认预留区容得下尾标且小于块大小，后续减法才有正的载荷容量。
  RETURN_ON_ERROR(ChunkFooter::validateBudget(record.chunkSize, record.footerReserved));
  // 值上限至少要覆盖一个完整数据块扣除尾部后的可用空间。
  if (record.maxValueSize < record.chunkSize - record.footerReserved) {
    // 上限与物理布局矛盾时禁止发布该配置。
    return makeError(StatusCode::kInvalidArg, "Invalid table chunk layout");
  }
  // 零只关闭新内联写，仍允许保留读取历史内联值所需的特性。
  if (record.maxInlineMetaChunkSize != 0) {
    // 按无标签、无分片位置的键记录估算编码上界，要求预算在此之外还留有载荷空间。
    if (record.maxInlineMetaChunkSize <= keyRecordMaxSerdeSize({}, /*numLocations=*/0)) {
      // 未超过预估开销时拒绝开启内联。
      return makeError(StatusCode::kInvalidArg, "max_inline_meta_chunk_size is too small to hold any inline value");
    }
    // 能写内联值的表必须声明相应的不兼容特性。
    if (!record.features.has(TableFeatures::kInlineValues)) {
      // 避免旧客户端在不理解内联格式时继续使用该表。
      return makeError(StatusCode::kInvalidArg, "max_inline_meta_chunk_size > 0 requires incompat:inline_values");
    }
  }
  // 非零字段专用于扩展键长，默认长度在记录中编码为零。
  if (record.maxKeyLen != 0) {
    // 显式上限必须严格超过默认值且不突破实现支持的最大长度。
    if (record.maxKeyLen <= kMaxKeyLen || record.maxKeyLen > kMaxConfigurableKeyLen) {
      // 拒绝默认值的重复编码以及超出实现范围的键长。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("max_key_len ({}) must be 0 or in ({}, {}]",
                                   record.maxKeyLen,
                                   kMaxKeyLen,
                                   kMaxConfigurableKeyLen));
    }
    // 长键影响持久化格式，检查能力声明与数值是否同步。
    if (!record.features.has(TableFeatures::kLongKeys)) {
      // 缺少特性位会使不支持长键的读端误判兼容性。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("max_key_len > {} requires incompat:long_keys", kMaxKeyLen));
    }
    // 以固定头、尾标和一个最长键的多分片条目估算下限，空标签块仍占两字节。
    const size_t minFooter = ChunkFooter::bodyFixedWireSize(kTableIdSize) + ChunkFooter::TRAILER_SIZE +
                             ChunkFooter::entryWireSize(record.maxKeyLen, /*tagsWireBytes=*/2, /*multiPart=*/true);
    // 即使只放这一个条目也不能超过建表时划定的尾部空间。
    if (minFooter > record.footerReserved) {
      // 扩大键长不能改变既有物理布局，空间不足就拒绝。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("footer_reserved ({}) cannot hold a max_key_len ({}) footer entry ({})",
                                   record.footerReserved,
                                   record.maxKeyLen,
                                   minFooter));
    }
  // 默认长度与已声明长键相矛盾，不能像关闭内联那样只清零阈值。
  } else if (record.features.has(TableFeatures::kLongKeys)) {
    // 拒绝缺失具体长度的长键记录，避免按默认上限解释已有长键。
    return makeError(StatusCode::kInvalidArg, fmt::format("incompat:long_keys requires max_key_len > {}", kMaxKeyLen));
  }
  // 取同一份生命周期快照，按状态解释两个时间字段。
  const auto &lifecycle = record.lifecycle;
  // 活跃、归档、删除和清理分别有不同的合法时间组合。
  switch (lifecycle.state) {
    // 活跃态也用于恢复后的表，不应残留之前的状态时间。
    case TableState::kActive:
      // 两个时刻均已清零才接受活跃记录。
      if (!lifecycle.sinceUs && !lifecycle.expireAtUs) return Void{};
      // 任一时间残留都说明状态重置不完整。
      return makeError(StatusCode::kInvalidArg, "Active table cannot carry lifecycle timestamps");
    // 归档只记录进入时间，没有自动清理期限。
    case TableState::kArchived:
      // 必须能确定归档时刻且未安排清理。
      if (lifecycle.sinceUs && !lifecycle.expireAtUs) return Void{};
      // 缺少归档时间或带有清理时间均拒绝。
      return makeError(StatusCode::kInvalidArg, "Archived table requires sinceUs and no expireAtUs");
    // 删除态的进入时间是保留期的起点。
    case TableState::kDeleted:
      // 允许到期时间等于删除时间，具体最短保留期由删除入口另行检查。
      if (lifecycle.sinceUs && lifecycle.expireAtUs >= lifecycle.sinceUs) return Void{};
      // 删除时刻缺失或清理早于删除都不符合时间顺序。
      return makeError(StatusCode::kInvalidArg, "Deleted table requires expireAtUs >= sinceUs > 0");
    // 清理态的进入时间已改为不可逆标记的写入请求时刻。
    case TableState::kPurged:
      // 原到期时刻必须存在，且标记时间不能早于它。
      if (lifecycle.expireAtUs && lifecycle.sinceUs >= lifecycle.expireAtUs) return Void{};
      // 拒绝没有到期依据或提前开始清理的记录。
      return makeError(StatusCode::kInvalidArg, "Purged table requires sinceUs >= expireAtUs > 0");
  }
  // 未识别的枚举不能按活跃表放行。
  return makeError(StatusCode::kInvalidArg, "Unknown table lifecycle state");
}

// 将待发布的表记录编码成可由 SSD 内联保存的字节串。
Result<std::string> encodeTableRecord(const TableRecord &record) {
  // 先验证变更后的完整状态，防止只检查了本次修改的单个字段。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 序列化后才能按实际长度计算所有可变字段占用的空间。
  auto bytes = serde::serialize(record);
  // 目录主记录有独立的内联上限，不随用户值的内联策略放宽。
  if (bytes.size() > kInlineValueMaxSize) {
    // 建表或修改后的记录超限都按参数错误返回，不发出本次主键写入。
    return makeError(StatusCode::kInvalidArg, "Table record exceeds inline limit");
  }
  // 调用方持有返回字符串，写操作的数据视图借用其中的字节。
  return bytes;
}

// 对读回的持久化字节执行长度、编码和业务约束三层检查。
Result<TableRecord> decodeTableRecord(std::string_view bytes) {
  // 先按目录主记录的内联上限排除异常长度。
  if (bytes.size() > kInlineValueMaxSize) {
    // 同样的超限发生在读取端时按存储内容损坏报告。
    return makeError(StatusCode::kDataCorruption, "Table record exceeds inline limit");
  }
  // 从默认字段开始解码，旧格式缺失的尾部字段可沿用默认值。
  TableRecord record;
  // 按磁盘字段次序读取，编码错误无法通过字段校验补救。
  if (auto decoded = serde::deserialize(record, bytes); !decoded) {
    // 保留解码原因，让列举回调能报告具体坏记录。
    return makeError(StatusCode::kDataCorruption, fmt::format("Unreadable table record: {}", decoded.error()));
  }
  // 解码成功后再核对布局、特性与生命周期的一致性。
  if (auto result = validateTableRecord(record); result.hasError()) {
    // 将字段校验的参数错误转成读端可识别的数据损坏。
    return makeError(StatusCode::kDataCorruption, result.error().message());
  }
  // 返回自有字段的记录，调用方可释放原始读取缓冲区。
  return record;
}

// 在记录副本上推算扩容后的分片数量和键记录大小，供预检与实际更新共用。
Result<TableRecord> prepareTableMaxValueSizeIncrease(TableRecord record,
                                                     Uuid expectedId,
                                                     uint64_t maxValueSize,
                                                     uint32_t keyRecordBudget) {
  // 先验证原布局，保证后面计算分片时分母非零。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 用预期 UUID 识别同名重建，预检也不能误用新表配置。
  if (record.id != expectedId) {
    // 身份已变时拒绝沿用针对旧表的扩容请求。
    return makeError(StatusCode::kInvalidArg, "Table UUID changed; refusing to update Catalog record");
  }
  // 归档、删除和清理态都不允许扩大写入范围。
  if (!isActive(record)) return makeError(StatusCode::kInvalidArg, "Table is archived or deleted");
  // 只允许维持或提高上限，已有大值仍须能被当前配置表示。
  if (maxValueSize < record.maxValueSize) {
    // 缩小上限直接报错，不改动表的物理布局。
    return makeError(StatusCode::kInvalidArg, "max_value_size cannot be decreased");
  }
  // 每个分片只有扣除尾部预留后的字节可存放用户值。
  const uint64_t capacity = record.chunkSize - record.footerReserved;
  // 对正的值上限向上取整，先减一可避免加上块容量时溢出。
  const uint64_t parts = 1 + (maxValueSize - 1) / capacity;
  // 分片数须能用十六位表示，此处只按空标签估算位置列表，实际写入还要计入用户标签。
  if (parts > UINT16_MAX || keyRecordMaxSerdeSize({}, parts) > keyRecordBudget) {
    // 任一限制被突破都不能让客户端按新上限生成键记录。
    return makeError(StatusCode::kInvalidArg,
                     "max_value_size requires a KeyRecord larger than key_max_meta_chunk_size");
  }
  // 仅替换逻辑值上限，保持块尺寸、预留区及路由不变。
  record.maxValueSize = maxValueSize;
  // 交回候选记录，是否实际提交由外层比较新旧上限决定。
  return record;
}

// 为建表或在线变更推导内联阈值，区分用户值内联与 SSD 元数据外置。
Result<TableRecord> prepareTableMaxInlineMetaChunkSize(TableRecord record,
                                                       Uuid expectedId,
                                                       uint32_t maxInlineMetaChunkSize,
                                                       uint32_t keyRecordBudget,
                                                       bool allowExternalMetaChunk) {
  // 先排除原有布局或特性矛盾，避免借设置阈值掩盖损坏。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 校验请求针对的表实例仍与读到的记录一致。
  if (record.id != expectedId) {
    // 同名表已经更换时不沿用旧实例的内联策略。
    return makeError(StatusCode::kInvalidArg, "Table UUID changed; refusing to update Catalog record");
  }
  // 只有活跃表可以调整后续写入的存放方式。
  if (!isActive(record)) {
    // 即便请求关闭内联，也不能在非活跃态修改阈值。
    return makeError(StatusCode::kInvalidArg, "Table is archived or deleted");
  }
  // 关闭时跳过容量检查并保留历史特性位。
  if (maxInlineMetaChunkSize != 0) {
    // 内联值没有 HDD 分片位置，此处按空标签估算键记录本身的编码上界。
    const size_t minOverhead = keyRecordMaxSerdeSize({}, /*numLocations=*/0);
    // 阈值必须在预估开销之外给实际载荷留下至少一个字节。
    if (maxInlineMetaChunkSize <= minOverhead) {
      // 报告本次阈值和最低开销，便于调用方重新选值。
      return makeError(
          StatusCode::kInvalidArg,
          fmt::format("max_inline_meta_chunk_size ({}) must be 0 or > {}", maxInlineMetaChunkSize, minOverhead));
    }
    // 未显式允许外置时，整个元数据块必须能走 SSD 内联路径。
    if (!allowExternalMetaChunk && maxInlineMetaChunkSize > kInlineValueMaxSize) {
      // 超出内联边界须由操作者明确选择外置存储。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("max_inline_meta_chunk_size ({}) exceeds SSD inline chunk limit {}; pass "
                                   "--allow_external_meta_chunk to allow external MetaChunks up to {}",
                                   maxInlineMetaChunkSize,
                                   kInlineValueMaxSize,
                                   keyRecordBudget));
    }
    // 即使允许外置，也不能超过当前部署单个键元数据块的读写预算。
    if (maxInlineMetaChunkSize > keyRecordBudget) {
      // 拒绝运行时无法完整读写的元数据大小。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("max_inline_meta_chunk_size ({}) exceeds key_max_meta_chunk_size ({})",
                                   maxInlineMetaChunkSize,
                                   keyRecordBudget));
    }
    // 开启时追加格式特性，之后设为零也不移除以兼容旧数据。
    record.features.add(TableFeatures::kInlineValues);
  }
  // 保存总字节阈值，零值会阻止后续新值采用内联布局。
  record.maxInlineMetaChunkSize = maxInlineMetaChunkSize;
  // 对阈值和特性联动后的记录再次执行持久化约束检查。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 返回候选配置，此处尚未写入目录。
  return record;
}

// 以调用者看到的有效字节数校验键长扩容，并生成规范的磁盘字段。
Result<TableRecord> prepareTableMaxKeyLenIncrease(TableRecord record, Uuid expectedId, uint32_t maxKeyLen) {
  // 原记录必须已经满足长键特性与尾部空间约束。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 比对表实例，防止误将旧表的键长计划用于同名新表。
  if (record.id != expectedId) {
    // 身份不符时不生成可提交的候选记录。
    return makeError(StatusCode::kInvalidArg, "Table UUID changed; refusing to update Catalog record");
  }
  // 已归档或进入删除流程的表不能引入更长的新键。
  if (!isActive(record)) {
    // 状态不允许时在修改任何字段前退出。
    return makeError(StatusCode::kInvalidArg, "Table is archived or deleted");
  }
  // 接口接受实际长度，磁盘默认编码零不能直接用作请求值。
  if (maxKeyLen < kMaxKeyLen || maxKeyLen > kMaxConfigurableKeyLen) {
    // 请求必须落在默认长度与可配置最大长度之间，含两端。
    return makeError(
        StatusCode::kInvalidArg,
        fmt::format("max_key_len ({}) must be in [{}, {}]", maxKeyLen, kMaxKeyLen, kMaxConfigurableKeyLen));
  }
  // 先将旧表的零字段展开成默认长度再比较。
  const uint32_t currentLen = effectiveMaxKeyLen(record);
  // 降低上限可能使已写入的长键无法通过运行时检查。
  if (maxKeyLen < currentLen) {
    // 拒绝缩容并返回新旧有效长度。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("max_key_len cannot be decreased ({} -> {})", currentLen, maxKeyLen));
  }
  // 默认表请求 128 字节时保留零编码，只有超过默认长度才写入显式上限。
  if (maxKeyLen > kMaxKeyLen) {
    // 超过默认值后按实际字节数持久化上限。
    record.maxKeyLen = maxKeyLen;
    // 与长度一并声明长键特性，阻止不了解该格式的读端打开表。
    record.features.add(TableFeatures::kLongKeys);
  }
  // 用新键长重算最小尾部开销，原预留区不足则整次变更失败。
  RETURN_ON_ERROR(validateTableRecord(record));
  // 返回检查完成的副本，供建表或版本条件更新使用。
  return record;
}

// 将按名修改统一为读版本、同步变更、条件写和尽力追加审计四步。
template <typename ChangeFn>
CoTryTask<TableRecord> TableCatalog::updateRecord(std::string_view name,
                                                  Uuid expectedId,
                                                  TableEventKind eventKind,
                                                  ChangeFn &&change,
                                                  const flat::UserInfo &user,
                                                  Deadline deadline) {
  // 使用与创建相同的表名键，确定本次读取及回写的对象。
  auto key = tableCatalogKey(name);
  // 名称无效时在发起异步读取前退出。
  CO_RETURN_ON_ERROR(key);
  // 携带调用者身份和截止时间读单键，保留结果中的版本用于稍后比较。
  auto reads = co_await store_.batchRead(kCatalogTableRouting, {&*key, 1}, user, deadline);
  // 批次未能完成时不能访问首项或推断表不存在。
  CO_RETURN_ON_ERROR(reads);
  // 读取单项状态并核对记录归属，防止改写错放的内容。
  auto record = decodeRead(reads->front(), name);
  // 未找到或记录损坏时不执行变更回调。
  CO_RETURN_ON_ERROR(record);
  // 目录更新只拒绝未知的不兼容位，SDK 构造句柄时还会检查只读兼容位以决定写权限。
  CO_RETURN_ON_ERROR(record->features.checkReadable(record->name));
  // 名字可被复用，需另核对管理请求持有的表 UUID。
  if (record->id != expectedId) {
    // 身份不匹配时阻止过期请求作用于新表。
    co_return makeError(StatusCode::kInvalidArg, "Table UUID changed; refusing to update Catalog record");
  }
  // 回调同步修改本地副本，返回是否需要写入以及对应的事件详情。
  auto update = change(*record);
  // 状态转换或容量预检失败时丢弃副本，目录尚未被改动。
  CO_RETURN_ON_ERROR(update);
  // 等值更新或重复标记清理无需竞争新版本。
  if (!update->changed) {
    // 返回这次读到的快照，不再核对 ETag，也不补记此前可能漏写的事件。
    co_return std::move(*record);
  }
  // 使用与本次修改依据相同的读取版本，防止覆盖期间发生的并发变更。
  const auto &etag = reads->front().etag;
  // 空标签会让普通写退化为无条件覆盖，因此拒绝继续。
  if (etag.empty()) {
    // 缺失版本按目录损坏上报，不能用表 UUID 代替记录版本。
    co_return makeError(StatusCode::kDataCorruption, "Catalog record has no ETag for conditional update");
  }
  // 将变更后的记录整体校验并序列化。
  auto bytes = encodeTableRecord(*record);
  // 编码失败时不发布局部变更。
  CO_RETURN_ON_ERROR(bytes);
  // 写入目标沿用原键，局部字节串跨越下面的异步等待保持有效。
  KeyStore::WriteOp op{.chunkId = std::move(*key),
                       .data = {reinterpret_cast<const uint8_t *>(bytes->data()), bytes->size()},
                       // 只有存储端的当前标签仍匹配时才能替换记录。
                       .expectedTag = etag};
  // 等待批次完成，读写共享截止时间，目录层不自动重放变更回调。
  CO_RETURN_ON_ERROR(co_await store_.batchWrite(kCatalogTableRouting, {&op, 1}, user, deadline));
  // KeyStore 已把重发时撞上本次目标 ETag 的冲突认作成功，剩余单项错误直接上报。
  if (!op.result) {
    // 即使写入结果不明，也不在这里补发变更或追加事件。
    co_return makeError(op.result);
  }
  // 主记录写成后等待审计，写事件最多分配三秒预算，调用期限已过则跳过。
  co_await events_.append(eventKind, record->id, record->name, user, std::move(update->eventDetail), deadline);
  // 返回刚提交的本地版本，无需重新读取可能已被再次修改的表。
  co_return std::move(*record);
}

// 先尝试为新 UUID 建立统计基线，再按名称条件发布表记录。
CoTryTask<void> TableCatalog::create(const TableRecord &record, const flat::UserInfo &user, Deadline deadline) {
  // 表名键决定并发创建时哪一项发生冲突。
  auto key = tableCatalogKey(record.name);
  // 无效名称不能触发统计初始化。
  CO_RETURN_ON_ERROR(key);
  // 在任何写入前验证整份建表记录和内联大小。
  auto bytes = encodeTableRecord(record);
  // 编码失败时不会遗留辅助记录。
  CO_RETURN_ON_ERROR(bytes);
  // Start the journal before the table is visible, so no write precedes it. Without it the table's counts come from
  // scans only; a creation failing other than on a taken name leaves an unused record under its fresh UUID.
  // 以建表时间作为初始统计快照和增量合并的共同时间基准。
  const auto createdAtUs = static_cast<int64_t>(record.createdAtUs);
  // 将空计数与已启用的日志状态编码到同一统计记录。
  const auto stats = serde::serialize(
      TableStatsRecord{.startedAtUs = createdAtUs,
                       // 初始快照没有扫描耗时，开始和完成时刻相同。
                       .completedAtUs = createdAtUs,
                       // 新 UUID 尚无已发布的表数据，初始计数全部取零。
                       .stats = {},
                       // 初始化两个日志时间，维护端据日志存在识别增量计数模式。
                       .journal = TableStatsJournal{.startedAtUs = createdAtUs, .lastMergedAtUs = createdAtUs}});
  // 统计使用新表 UUID 作键，尚未抢占表名。
  KeyStore::WriteOp journal{.chunkId = tableStatsKey(record.id),
                            .data = {reinterpret_cast<const uint8_t *>(stats.data()), stats.size()},
                            // 只允许首次创建，避免覆盖相同 UUID 下已有的计数。
                            .failIfExists = true};
  // 若统计写成功，按名打开新表的客户端在首次写数据前就已有日志基线。
  auto started = co_await store_.batchWrite(kCatalogTableRouting, {&journal, 1}, user, deadline);
  // 同时考虑批次失败和单项失败，只有确认成功才允许随后清理这份统计。
  const auto &status = started ? journal.result : started.error();
  // 初始化失败只告警，缺失统计时维护端可通过扫描建立快照。
  XLOGF_IF(WARN, !status, "Table {} starts without a stats journal: {}", record.id, status);
  // 主记录数据借用先前的编码结果，直到本次批写返回。
  KeyStore::WriteOp op{.chunkId = std::move(*key),
                       .data = {reinterpret_cast<const uint8_t *>(bytes->data()), bytes->size()},
                       // 表名已占用时必须失败，不能用新 UUID 覆盖已有表。
                       .failIfExists = true};
  // 批次出错时直接返回，结果可能不确定，保留先前写入的统计。
  CO_RETURN_ON_ERROR(co_await store_.batchWrite(kCatalogTableRouting, {&op, 1}, user, deadline));
  // 仅在单项明确报重名且统计创建成功时尝试回收，其他写入错误可能留下新 UUID 的统计记录。
  if (op.result.code() == StorageClientCode::kChunkAlreadyExists && status) {
    // 清理对象是新 UUID 的统计记录，不能按冲突的名字删除已有表。
    KeyStore::RemoveOp unused{.chunkId = std::move(journal.chunkId),
                              // 限定为本次初始化得到的版本，避免删除已被修改的统计。
                              .expectedTag = std::move(journal.resultEtag),
                              .result = Status::OK};
    // 沿用剩余时间等待清理，清理结果不替代创建冲突。
    auto removed = co_await store_.batchRemove(kCatalogTableRouting, {&unused, 1}, user, deadline);
    // 合并批次和单项状态以报告可能遗留的统计键。
    const auto &removal = removed ? unused.result : removed.error();
    XLOGF_IF(WARN, !removal, "Failed to remove statistics for unused table {}: {}", record.id, removal);
  }
  // 除确认成功外都不记录建表事件，也不自动打开同名表。
  if (!op.result) {
    // 将主记录写入的原始错误交回 SDK。
    co_return makeError(op.result);
  }
  // 审计详情包含建表时的两套路由版本和逻辑值上限。
  auto createDetail = fmt::format("key={}@{} chunk={}@{} max_value_size={}",
                                  record.keyChainTableId,
                                  record.keyChainTableVersion,
                                  record.chunkChainTableId,
                                  record.chunkChainTableVersion,
                                  Size(record.maxValueSize));
  // 仅在建表即启用内联时附上总字节阈值。
  if (record.maxInlineMetaChunkSize > 0) {
    // 记录元数据块的总预算，不能把它当成纯载荷上限。
    createDetail += fmt::format(" max_inline_meta_chunk_size={}", record.maxInlineMetaChunkSize);
  }
  // 非默认键长才需要在创建事件中单独列出。
  if (record.maxKeyLen > 0) {
    // 此处使用已通过长键校验的显式字节数。
    createDetail += fmt::format(" max_key_len={}", record.maxKeyLen);
  }
  // 表名键已写成，其他客户端无需等建表事件写完就能按名查询。
  co_await events_.append(TableEventKind::kCreate, record.id, record.name, user, std::move(createDetail), deadline);
  // SDK 据此用已验证的建表记录构造句柄。
  co_return Void{};
}

// 只按名读取目录快照，状态可见性和运行时布局检查留给调用端。
CoTryTask<TableRecord> TableCatalog::open(std::string_view name, const flat::UserInfo &user, Deadline deadline) {
  // 从调用方提供的名称生成与建表时一致的键。
  auto key = tableCatalogKey(name);
  // 非法名称作为参数错误返回，区别于合法名称未命中。
  CO_RETURN_ON_ERROR(key);
  // 用固定目录路由读取，尚无需用户表的布局信息。
  auto reads = co_await store_.batchRead(kCatalogTableRouting, {&*key, 1}, user, deadline);
  // 批次错误直接传递给打开方。
  CO_RETURN_ON_ERROR(reads);
  // 维护端可读到删除态和清理态，SDK 的 openTable 则把这两种状态都映射为未找到。
  co_return decodeRead(reads->front(), name);
}

// 将值上限扩容接入公共条件写路径，调用方只消费成功或错误。
CoTryTask<void> TableCatalog::increaseMaxValueSize(std::string_view name,
                                                   Uuid expectedId,
                                                   uint64_t maxValueSize,
                                                   const flat::UserInfo &user,
                                                   Deadline deadline) {
  // 从当前键存储取得元数据预算，约束最大值所需的位置列表。
  const uint32_t budget = store_.tableConfig().key_max_meta_chunk_size();
  // 重新读取指定名称和 UUID 的记录，不能沿用管理端预检时的旧版本。
  auto updated = co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kIncreaseMaxValueSize,
      // 回调只操作本次读到的记录，跨存储等待由外层协程负责。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 移交记录前保存旧上限，供幂等判断和审计使用。
        const uint64_t previousSize = record.maxValueSize;
        // 按目标值大小及部署预算重新核算最大分片数。
        auto next = prepareTableMaxValueSizeIncrease(std::move(record), expectedId, maxValueSize, budget);
        // 预检失败则中止条件写，已移动的局部记录不再使用。
        RETURN_ON_ERROR(next);
        // 恢复候选记录，等值路径也需返回完整对象。
        record = std::move(*next);
        // 等值请求也须通过当前部署的元数据预算检查，之后才能省去写入。
        if (previousSize == maxValueSize) {
          // 通知公共路径省略写入和事件。
          return RecordUpdate{.changed = false, .eventDetail = {}};
        }
        // 将变更前后的字节大小交给扩容审计事件。
        return RecordUpdate{.changed = true,
                            .eventDetail = fmt::format("{}->{}", Size(previousSize), Size(maxValueSize))};
      },
      user,
      deadline);
  // 保留读取、校验和条件写产生的错误供管理端判断。
  CO_RETURN_ON_ERROR(updated);
  // 此接口无需把更新后的记录再传给调用方。
  co_return Void{};
}

// 在线设置内联阈值，允许关闭或调整，并保持旧格式可读。
CoTryTask<void> TableCatalog::setMaxInlineMetaChunkSize(std::string_view name,
                                                        Uuid expectedId,
                                                        uint32_t maxInlineMetaChunkSize,
                                                        bool allowExternalMetaChunk,
                                                        const flat::UserInfo &user,
                                                        Deadline deadline) {
  // 读取部署允许的最大元数据块大小，外置时同样受限。
  const uint32_t budget = store_.tableConfig().key_max_meta_chunk_size();
  // 将阈值与特性位作为同一个表记录版本提交。
  auto updated = co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kSetMaxInlineMetaChunkSize,
      // 捕获此次设置的阈值、外置许可和部署预算供同步预检。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 保留原始阈值用于判断是否需要持久化。
        const uint32_t previousSize = record.maxInlineMetaChunkSize;
        // 独立记住旧特性位，不能只凭阈值判断记录是否变化。
        const bool hadInlineFeature = record.features.has(TableFeatures::kInlineValues);
        // 在最新记录上同时检查表身份、载荷开销和外置许可。
        auto next = prepareTableMaxInlineMetaChunkSize(std::move(record),
                                                       expectedId,
                                                       maxInlineMetaChunkSize,
                                                       budget,
                                                       allowExternalMetaChunk);
        // 任一限制不满足就不再尝试写入。
        RETURN_ON_ERROR(next);
        // 用预检产出的完整记录替换已移出的副本。
        record = std::move(*next);
        // 等值判断晚于预检，重复设置超过 4096 字节的阈值仍须显式允许外置。
        if (previousSize == maxInlineMetaChunkSize &&
            hadInlineFeature == record.features.has(TableFeatures::kInlineValues)) {
          // 没有持久化差异时省去版本竞争和审计。
          return RecordUpdate{.changed = false, .eventDetail = {}};
        }
        // 发生变化时在事件中保留设置前后的字节阈值。
        return RecordUpdate{.changed = true,
                            .eventDetail = fmt::format("{}->{}", previousSize, maxInlineMetaChunkSize)};
      },
      user,
      deadline);
  // 将实际条件写的冲突等错误传回操作者。
  CO_RETURN_ON_ERROR(updated);
  // 成功表示设置已满足，不区分等值和新写入。
  co_return Void{};
}

// 将管理端请求的有效键长转换为表记录的条件更新。
CoTryTask<void> TableCatalog::increaseMaxKeyLen(std::string_view name,
                                                Uuid expectedId,
                                                uint32_t maxKeyLen,
                                                const flat::UserInfo &user,
                                                Deadline deadline) {
  // 用表名定位并以预期 UUID 防止同名复用。
  auto updated = co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kIncreaseMaxKeyLen,
      // 在读取的最新表配置上决定本次是否真的扩容。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 展开默认长度，避免把磁盘零值误记为从零扩容。
        const uint32_t previousLen = effectiveMaxKeyLen(record);
        // 检查新键长是否可由现有尾部布局承载。
        auto next = prepareTableMaxKeyLenIncrease(std::move(record), expectedId, maxKeyLen);
        // 旧布局不支持目标长度时禁止写入新特性位。
        RETURN_ON_ERROR(next);
        // 把长度和特性位一起交回公共提交路径。
        record = std::move(*next);
        // 按有效长度比较，默认表请求默认值也属于等值操作。
        if (previousLen == maxKeyLen) {
          // 等值时保留已有版本并跳过审计。
          return RecordUpdate{.changed = false, .eventDetail = {}};
        }
        // 审计使用调用者可见的新旧长度，单位均为字节。
        return RecordUpdate{.changed = true, .eventDetail = fmt::format("{}->{}", previousLen, maxKeyLen)};
      },
      user,
      deadline);
  // 预检后发生的并发冲突仍需由调用者处理。
  CO_RETURN_ON_ERROR(updated);
  // 成功仅确认目录配置，已有句柄不会在这里刷新。
  co_return Void{};
}

// 读取表级统计，维护端据返回记录中的日志字段选择计数模式。
CoTryTask<TableStatsRecord> TableCatalog::readStats(Uuid table, const flat::UserInfo &user, Deadline deadline) {
  // 拒绝全零 UUID，避免访问无表归属的统计键。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 按实例构造统计键，表名复用不影响读取目标。
  const auto key = tableStatsKey(table);
  // 在目录固定路由上按调用方身份读取一项统计。
  auto reads = co_await store_.batchRead(kCatalogTableRouting, {&key, 1}, user, deadline);
  // 批次失败时直接返回错误，不访问单项结果。
  CO_RETURN_ON_ERROR(reads);
  // 单项未找到保留原码，已找到但无法解码则报告损坏。
  co_return decodeStats(reads->front());
}

// 将扫描快照写入统计键，遇到版本竞争时重新判断扫描新旧。
CoTryTask<void> TableCatalog::updateStats(Uuid table,
                                          const TableStatsRecord &record,
                                          const flat::UserInfo &user,
                                          Deadline deadline) {
  // 先验证扫描对应的表身份，后续重试始终使用同一 UUID。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 复用目标键，每轮读取后重新绑定数据和写入条件。
  KeyStore::WriteOp op{.chunkId = tableStatsKey(table), .data = {}};
  // 最多尝试三次，包含首次写入。
  constexpr size_t kMaxAttempts = 3;
  // 每轮重新读取当前统计，不能拿失败那轮的计数或标签直接重写。
  for (size_t attempt = 0;; ++attempt) {
    // 与并发扫描和增量合并共享一个统计键，重读仍沿用原截止时间。
    auto reads = co_await store_.batchRead(kCatalogTableRouting, {&op.chunkId, 1}, user, deadline);
    // 读批次出错没有可比较的版本，直接中止。
    CO_RETURN_ON_ERROR(reads);
    // 保留单项的存在标记和版本，区分缺失与已有坏记录。
    auto &read = reads->front();
    // 尝试取得上次扫描时间和日志状态，失败原因决定能否修复。
    auto previous = decodeStats(read);
    // 每轮从原始扫描快照重新构造候选，避免沿用上轮覆盖的日志。
    auto stored = record;
    // 仅可读的旧快照才能参与新旧比较。
    if (previous) {
      // 旧扫描或同时开始的扫描直接成功返回，StatsScanner 仍会丢弃本进程尚未取走的该表增量。
      if (record.startedAtUs <= previous->startedAtUs) co_return Void{};
      // A scan replaces the counts; an existing journal goes on from them. Only a table without one takes the
      // record's journal.
      // 扫描覆盖计数，只继承已有日志的起点和最近合并时间，不再叠加旧快照里的增量。
      if (previous->journal) stored.journal = previous->journal;
    // 读到了内容但解码失败时允许用本次扫描按旧版本修复。
    } else if (read.found) {
      // Statistics are replaceable observations; preserve CAS when repairing them.
      XLOGF(WARN, "Replacing unreadable statistics for table {}: {}", table, previous.error());
    // 只有明确不存在才允许尝试创建，其他读取错误不能当作空统计。
    } else if (previous.error().code() != StorageClientCode::kChunkNotFound) {
      // 透传读取错误，避免覆盖无法确认状态的记录。
      co_return makeError(std::move(previous.error()));
    }
    // 在选定日志后序列化本轮要发布的整份快照。
    const auto bytes = serde::serialize(stored);
    // 本轮字节串在批写完成前保持存活，下轮会重新绑定视图。
    op.data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()};
    // 已存在的统计按本次读到的版本替换，包括损坏记录。
    op.expectedTag = std::move(read.etag);
    // 缺失时只准创建，避免抢在本次写入前出现的新统计被覆盖。
    op.failIfExists = !read.found;
    // 等待批次完成，批次级错误不进入单项冲突重试。
    CO_RETURN_ON_ERROR(co_await store_.batchWrite(kCatalogTableRouting, {&op, 1}, user, deadline));
    // 单键写入成功后才发布与本次快照相符的指标。
    if (op.result) {
      // 上报最终选用的日志与计数，可能不同于传入快照。
      recordTableStats(table, stored);
      // 本轮成功后结束，避免重复写入相同统计。
      co_return Void{};
    }
    // 仅创建竞争、版本不符或更新目标消失可以重读，第三次失败即返回。
    if (attempt + 1 == kMaxAttempts || !KeyStore::isWriteConflict(op.result)) co_return makeError(std::move(op.result));
  }
}

// 将维护端累计的有符号变化量合入最新统计，目录层不持有维护缓冲区的锁。
CoTryTask<void> TableCatalog::mergeStats(Uuid table,
                                         const TableFeatures &features,
                                         const TableStatsDelta &delta,
                                         const flat::UserInfo &user,
                                         Deadline deadline) {
  // 不接受没有有效表身份的增量。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // Tables with incompat:inline_values track only HDD counts via the journal (inline puts emit no Allocation while
  // HDD->Inline overwrites emit RemoveRef); full-table liveKeys/logicalBytes are calibrated periodically by Stats.
  // 只过滤本地副本，服务的 StatsJournalBuffer 会回填失败批次，单次命令行维护没有回填队列。
  TableStatsDelta effective = delta;
  // 只要存在内联格式特性，即使已关闭新内联写也可能有历史内联值。
  if (features.has(TableFeatures::kInlineValues)) {
    // 内联写不产生完整的分配日志，存活键数交给扫描校准。
    effective.liveKeys = 0;
    // 同样跳过逻辑字节变化，仅保留 HDD 对象数和容量变化。
    effective.logicalBytes = 0;
  }
  // 过滤后没有任何有效变化时无需访问统计键。
  if (effective.empty()) {
    // 不刷新最近合并时间，直接通知维护端本批已处理。
    co_return Void{};
  }
  // Lost changes or a scan racing the merge make counts drift, not overflow: clamp at zero and leave it to scans.
  // A RemoveRef consumed before its value's Allocation is clamped near zero and runs high (README §Table statistics).
  // 对无符号累计值施加有符号增量，越界时截到可表示的边界。
  const auto apply = [](uint64_t &count, int64_t change) {
    // 负数先加一再取反，避免直接对最小有符号整数求负溢出。
    const uint64_t magnitude = change >= 0 ? uint64_t(change) : uint64_t(-(change + 1)) + 1;
    // 增加与减少分别判断可用范围，不混用有符号和无符号加法。
    if (change >= 0)
      // 先比较距最大值的余量，超过时饱和到上限。
      count = count > UINT64_MAX - magnitude ? UINT64_MAX : count + magnitude;
    // 负增量表示释放或退役，可能先于对应的增加到达。
    else
      // 减少量大于已有计数时归零，避免下溢成巨大正数。
      count = count < magnitude ? 0 : count - magnitude;
  };
  // 每轮只替换同一个统计键，载荷根据新读到的基数重建。
  KeyStore::WriteOp op{.chunkId = tableStatsKey(table), .data = {}};
  // 将单次合并的读改写次数限制在三次以内。
  constexpr size_t kMaxAttempts = 3;
  // 冲突后重新取基数并只在该副本上应用一次增量。
  for (size_t attempt = 0;; ++attempt) {
    // 使用同一截止时间读取可能已被扫描或其他维护进程改写的统计。
    auto reads = co_await store_.batchRead(kCatalogTableRouting, {&op.chunkId, 1}, user, deadline);
    // 批次读错直接返回，本层只在单项写冲突后重读。
    CO_RETURN_ON_ERROR(reads);
    // 同时使用该项的读状态、内容和版本，避免跨轮混用。
    auto &read = reads->front();
    // 从未建统计或已经清理时直接跳过，增量不足以独立建立基线。
    if (!read.found && read.status.code() == StorageClientCode::kChunkNotFound) co_return Void{};
    // 已有记录须先解码才能安全地在其计数上累加。
    auto record = decodeStats(read);
    // 损坏记录需扫描修复，不能把缺失的基数假定为零。
    CO_RETURN_ON_ERROR(record);
    // 无日志的表完全由扫描计数，本次变化无需写入。
    if (!record->journal) co_return Void{};  // Scans alone count this table.
    // 合入经过内联策略筛选的存活键数变化。
    apply(record->stats.liveKeys, effective.liveKeys);
    // 按相同口径更新用户值的逻辑字节总量。
    apply(record->stats.logicalBytes, effective.logicalBytes);
    // 即使表支持内联，日志仍要累计实际分配和回收的 HDD 对象数。
    apply(record->stats.hddBlobs, effective.hddBlobs);
    // 单独累计 HDD 容量字节，避免与逻辑值大小混淆。
    apply(record->stats.hddCapacityBytes, effective.hddCapacityBytes);
    // 用本轮条件写前的 UTC 微秒时间更新日志，保留最近扫描的开始与完成时间。
    record->journal->lastMergedAtUs = UtcTime::now().toMicroseconds();
    // 将新计数和合并时间编码在同一版本内。
    const auto bytes = serde::serialize(*record);
    // 数据视图借用本轮序列化缓冲区，直至写入返回。
    op.data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()};
    // 绑定当前基数对应的标签，不能覆盖后来完成的扫描。
    op.expectedTag = std::move(read.etag);
    // 等待存储端完成条件写，批次错误直接向维护端传播。
    CO_RETURN_ON_ERROR(co_await store_.batchWrite(kCatalogTableRouting, {&op, 1}, user, deadline));
    // 按单项结果判断本次合并是否已获确认。
    if (op.result) {
      // 仅上报成功写入的候选计数。
      recordTableStats(table, *record);
      // 通知调用方该批增量已处理，无需放回待合并队列。
      co_return Void{};
    }
    // 只有明确的条件冲突才在本层重算，耗尽次数或结果不明则交还调用方。
    if (attempt + 1 == kMaxAttempts || !KeyStore::isWriteConflict(op.result)) co_return makeError(std::move(op.result));
  }
}

// 提供已由调用者完成数据清理时的目录移除入口。
CoTryTask<void> TableCatalog::remove(std::string_view name,
                                     Uuid expectedId,
                                     const flat::UserInfo &user,
                                     Deadline deadline) {
  // 关闭清理态要求且不附回收量，仍需核对 UUID 并使用读取版本。
  return removeImpl(name, expectedId, false, {}, user, deadline);
}

// 为自动清理的最后一步附上本次维护实例累计的对象移除量。
CoTryTask<void> TableCatalog::removePurged(std::string_view name,
                                           Uuid expectedId,
                                           PurgeSummary summary,
                                           const flat::UserInfo &user,
                                           Deadline deadline) {
  // 将名称释放与辅助记录清理委托给共用路径。
  return removeImpl(
      name,
      expectedId,
      // 要求读回的记录仍处于不可逆清理态。
      true,
      // 将两层实际移除数写入事件详情，进程重启前的计数可能未计入。
      fmt::format("hdd_blobs_removed={} ssd_records_removed={}", summary.hddBlobsRemoved, summary.ssdRecordsRemoved),
      user,
      deadline);
}

// 先按版本移除表名，再尝试追加事件并清理旧 UUID 的辅助记录。
CoTryTask<void> TableCatalog::removeImpl(std::string_view name,
                                         Uuid expectedId,
                                         bool requirePurged,
                                         std::string detail,
                                         const flat::UserInfo &user,
                                         Deadline deadline) {
  // 按传入表名定位需要释放的目录键。
  auto key = tableCatalogKey(name);
  // 名称非法时不能进入删除流程。
  CO_RETURN_ON_ERROR(key);
  // 提交前重读记录，避免仅依据维护发现时的快照删除。
  auto reads = co_await store_.batchRead(kCatalogTableRouting, {&*key, 1}, user, deadline);
  // 读取批次失败时不触碰任何目录键。
  CO_RETURN_ON_ERROR(reads);
  // 检查单键命中及键值归属，保留同次读取的版本。
  auto record = decodeRead(reads->front(), name);
  // 缺键和损坏都在这里返回，TablePurger 将缺键视作完成，此路径不会再清理辅助键。
  CO_RETURN_ON_ERROR(record);
  // 拒绝移除包含本端无法理解的不兼容特性的表。
  CO_RETURN_ON_ERROR(record->features.checkReadable(record->name));
  // 数据清理期间表名可能复用，必须仍指向预期 UUID。
  if (record->id != expectedId) {
    // 身份变化时保留新表及其所有辅助记录。
    co_return makeError(StatusCode::kInvalidArg, "Table UUID changed; refusing to remove Catalog record");
  }
  // 自动清理必须已越过不可恢复边界，普通移除入口跳过此项。
  if (requirePurged && record->lifecycle.state != TableState::kPurged) {
    // 不满足前提时拒绝释放名称，让维护端重新发现状态。
    co_return makeError(StatusCode::kInvalidArg, "Table is not marked purged; refusing to remove Catalog record");
  }
  // 将读到的标签传给精确删除，KeyStore 对空标签采用无条件语义。
  KeyStore::RemoveOp op{.chunkId = std::move(*key), .expectedTag = reads->front().etag, .result = Status::OK};
  // 等待主键删除批次完成，此前不做辅助清理。
  CO_RETURN_ON_ERROR(co_await store_.batchRemove(kCatalogTableRouting, {&op, 1}, user, deadline));
  // 以单项状态判断删除是否成功，目录层不另查 numRemoved。
  if (!op.result) {
    // 版本冲突等失败保留辅助记录，不写移除事件。
    co_return makeError(op.result);
  }
  // 表名键删除成功后先尝试记录旧 UUID 和回收量，事件不反映随后两个辅助键的清理结果。
  co_await events_.append(TableEventKind::kRemove, expectedId, name, user, std::move(detail), deadline);
  // 后续两个辅助键按旧 UUID 定位，与同名新表的记录隔离。
  std::array<KeyStore::RemoveOp, 2> records{
      // 删除旧表的扫描统计及其中的增量日志。
      KeyStore::RemoveOp{.chunkId = tableStatsKey(expectedId), .result = Status::OK},
      // 同时清除旧表的巡检断点，独立事件历史不在此批次中。
      KeyStore::RemoveOp{.chunkId = tableKey(CatalogKeyKind::TableLeakSweep, expectedId), .result = Status::OK}};
  // 两项均未指定版本，调用方需事先排空可能重新写入的任务。
  auto removed = co_await store_.batchRemove(kCatalogTableRouting, records, user, deadline);
  // 分别检查每个辅助键，允许部分清理失败。
  for (const auto &removal : records) {
    // 批次出错时沿用批次错误，否则报告该键的实际结果。
    const auto &status = removed ? removal.result : removed.error();
    XLOGF_IF(WARN, !status, "Failed to remove {} of table {}: {}", removal.chunkId, expectedId, status);
  }
  // 辅助清理失败只告警，主键移除的成功结果保持不变。
  co_return Void{};
}

// 将活跃表转成归档态，后续 SDK 打开时据此限制写入。
CoTryTask<TableRecord> TableCatalog::archive(std::string_view name,
                                             Uuid expectedId,
                                             const flat::UserInfo &user,
                                             Deadline deadline) {
  // 在发起读改写前取一次归档时刻，供回调记录。
  const auto now = nowUs();
  // 通过公共版本检查避免与删除等并发变更相互覆盖。
  co_return co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kArchive,
      // 在本次重读的状态上执行归档判断，预览之后表可能已被删除。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 重复归档和对删除中表的归档均不允许。
        if (!isActive(record)) {
          // 非活跃时保留原状态及时间，不生成事件。
          return makeError(StatusCode::kInvalidArg, "Only an active table can be archived");
        }
        // 整体替换生命周期，记下归档时间且不设置清理期限。
        record.lifecycle = {.state = TableState::kArchived, .sinceUs = now};
        // 请求写入归档态并在成功后追加归档事件。
        return RecordUpdate{.changed = true, .eventDetail = {}};
      },
      user,
      deadline);
}

// 将已归档的表恢复到活跃态。
CoTryTask<TableRecord> TableCatalog::unarchive(std::string_view name,
                                               Uuid expectedId,
                                               const flat::UserInfo &user,
                                               Deadline deadline) {
  // 按指定表实例执行一次条件更新，返回更新后的记录。
  co_return co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kUnarchive,
      // 在条件写前重新确认归档状态，避免撤销其他类型的变更。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 只有归档状态可以通过此入口恢复，删除态另有撤销路径。
        if (record.lifecycle.state != TableState::kArchived) {
          // 当前状态不匹配时不能清空生命周期。
          return makeError(StatusCode::kInvalidArg, "Table is not archived");
        }
        // 默认构造恢复活跃态，同时消除归档时间。
        record.lifecycle = {};
        // 将状态变化提交并记录解归档事件。
        return RecordUpdate{.changed = true, .eventDetail = {}};
      },
      user,
      deadline);
}

// 开始可撤销的删除保留期，暂不删除数据和表名。
CoTryTask<TableRecord> TableCatalog::deleteTable(std::string_view name,
                                                 Uuid expectedId,
                                                 Duration retention,
                                                 const flat::UserInfo &user,
                                                 Deadline deadline) {
  // 保留时长必须达到实例下限，即使下限为零也禁止传零。
  if (retention < minDeleteRetention_ || retention == Duration::zero()) {
    // 时长不合规时在访问目录前返回，表状态不变。
    co_return makeError(StatusCode::kInvalidArg, fmt::format("Retention must be at least {}", minDeleteRetention_));
  }
  // 在读目录前取一次 UTC 时间，后续读改写的耗时也计入保留期。
  const auto now = nowUs();
  // 在核对 UUID 和当前版本后写入删除状态。
  co_return co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kDelete,
      // 让本次检查和到期时间写入针对同一个记录版本。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 允许从活跃或归档进入删除期，重复删除不能重置到期时间。
        if (!isActive(record) && record.lifecycle.state != TableState::kArchived) {
          // 已删除或正在清理时拒绝重新开始保留期。
          return makeError(StatusCode::kInvalidArg, "Table is already deleted");
        }
        // 将保留时长换算为微秒，再加到删除时刻得到最早清理时间。
        const uint64_t expireAtUs = now + static_cast<uint64_t>(retention.asUs().count());
        // 同时写入删除状态、起始时间和到期时间，原归档状态不另存。
        record.lifecycle = {.state = TableState::kDeleted, .sinceUs = now, .expireAtUs = expireAtUs};
        // 事件同时记录请求保留时长和换算出的清理时刻。
        return RecordUpdate{.changed = true,
                            .eventDetail = fmt::format("retention={} purge_after={}",
                                                       retention,
                                                       UtcTime::fromMicroseconds(static_cast<int64_t>(expireAtUs)))};
      },
      user,
      deadline);
}

// 在不可逆标记生效前撤销删除，恢复后统一进入活跃态。
CoTryTask<TableRecord> TableCatalog::undelete(std::string_view name,
                                              Uuid expectedId,
                                              const flat::UserInfo &user,
                                              Deadline deadline) {
  // 与 markPurged 竞争同一删除版本时，先写成的一方改变 ETag，另一方不能再凭旧版本覆盖。
  co_return co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kUndelete,
      // 以实际读取的状态判断可恢复性，不能依赖管理端此前展示的状态。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 仅检查当前是否仍在删除态，到期本身不会禁止撤销。
        if (record.lifecycle.state != TableState::kDeleted) {
          // 对已标记清理的表明确报告不可恢复，其他状态报告未删除。
          return makeError(StatusCode::kInvalidArg,
                           record.lifecycle.state == TableState::kPurged ? "A purged table cannot be undeleted"
                                                                         : "Table is not deleted");
        }
        // 同时清除删除时间与清理期限，原先归档的表也恢复为活跃。
        record.lifecycle = {};
        // 让公共路径持久化恢复结果并追加撤销事件。
        return RecordUpdate{.changed = true, .eventDetail = {}};
      },
      user,
      deadline);
}

// 在物理回收之前写入不可逆标记，允许维护进程重启后继续。
CoTryTask<TableRecord> TableCatalog::markPurged(std::string_view name,
                                                Uuid expectedId,
                                                const flat::UserInfo &user,
                                                Deadline deadline) {
  // 以本次请求取样时刻判断保留期是否结束。
  const auto now = nowUs();
  // 重新核对当前表身份和记录版本，防止与撤销删除交错。
  co_return co_await updateRecord(
      name,
      expectedId,
      TableEventKind::kMarkPurged,
      // 维护发现与执行可能相隔多轮，按新读到的记录决定能否继续。
      [&](TableRecord &record) -> Result<RecordUpdate> {
        // 在同一份生命周期字段上检查状态及到期时间。
        auto &lifecycle = record.lifecycle;
        // 已经标记的表可继续清理，不必重写标记时间。
        if (lifecycle.state == TableState::kPurged) {
          // TablePurger 据此继续清理数据，无须重写标记或补发审计事件。
          return RecordUpdate{.changed = false, .eventDetail = {}};
        }
        // 尚未删除或已被恢复的表都不能直接开始物理回收。
        if (lifecycle.state != TableState::kDeleted) {
          // 拒绝标记后，清理器不会据此次请求删除数据。
          return makeError(StatusCode::kInvalidArg, "Table must be deleted before it can be purged");
        }
        // 严格早于到期时间才阻止清理，恰好到期即可标记。
        if (now < lifecycle.expireAtUs) {
          // 将允许重试的最早时间带回错误信息。
          return makeError(StatusCode::kInvalidArg,
                           fmt::format("Deleted table cannot be purged until {}",
                                       UtcTime::fromMicroseconds(static_cast<int64_t>(lifecycle.expireAtUs))));
        }
        // 保留原到期时间，把状态进入时刻更新为本次标记时间。
        lifecycle = {.state = TableState::kPurged, .sinceUs = now, .expireAtUs = lifecycle.expireAtUs};
        // 成功提交后追加标记事件，此时物理数据仍待清理。
        return RecordUpdate{
            .changed = true,
            .eventDetail =
                fmt::format("purge_after={}", UtcTime::fromMicroseconds(static_cast<int64_t>(lifecycle.expireAtUs)))};
      },
      user,
      deadline);
}

// 为维护端读取巡检进度，并保留下一步写入需要的版本。
CoTryTask<TableCatalog::StoredLeakSweep> TableCatalog::readLeakSweep(Uuid table,
                                                                     const flat::UserInfo &user,
                                                                     Deadline deadline) {
  // 拒绝全零表标识，防止无归属进度共用同一键。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 用表 UUID 与巡检种类定位跨进程保存的进度。
  const auto key = tableKey(CatalogKeyKind::TableLeakSweep, table);
  // 通过固定 SSD 目录路由读取断点，HDD 链号只存在于进度内容中。
  auto reads = co_await store_.batchRead(kCatalogTableRouting, {&key, 1}, user, deadline);
  // 批次失败时不能断定未巡检，直接返回错误。
  CO_RETURN_ON_ERROR(reads);
  // 保留单键结果，解码失败时也可能需要标签。
  auto &read = reads->front();
  // 未读到内容时区分确实缺失与暂时无法读取。
  if (!read.found) {
    // 键不存在时返回空断点和空标签，首次保存只允许创建。
    if (read.status.code() == StorageClientCode::kChunkNotFound) co_return StoredLeakSweep{};
    // 其他单键错误不能触发从头覆盖，交回维护端。
    co_return makeError(std::move(read.status));
  }
  // 用独立记录接收本轮窗口、计数及上次完成信息。
  TableLeakSweepRecord record;
  // 按实际读取长度还原巡检进度，不能把二进制断点当作文本。
  auto decoded =
      serde::deserialize(record, std::string_view(reinterpret_cast<const char *>(read.data.data()), read.data.size()));
  // 内容无法解码时舍弃进度，允许维护端重新开始巡检。
  if (!decoded) {
    // Progress is replaceable: start a new sweep and replace the record by CAS, like unreadable statistics.
    XLOGF(WARN, "Replacing unreadable leak sweep progress of table {}: {}", table, decoded.error());
    // 保留已有键的标签，重建进度时仍须防止覆盖别人的新版本。
    co_return StoredLeakSweep{.etag = std::move(read.etag)};
  }
  // 将有效断点和同次读取的标签一起移交给巡检器缓存。
  co_return StoredLeakSweep{.record = std::move(record), .etag = std::move(read.etag)};
}

// 保存一个巡检步骤的完整结果，返回供下一步连续提交的版本。
CoTryTask<storage::ETag> TableCatalog::writeLeakSweep(Uuid table,
                                                      const TableLeakSweepRecord &record,
                                                      const storage::ETag &etag,
                                                      const flat::UserInfo &user,
                                                      Deadline deadline) {
  // 先验证进度所属的表 UUID，避免写入无效键。
  CO_RETURN_ON_ERROR(validateTableId(table));
  // 将调度时间、链窗口与累计计数编码为一份可整体替换的记录。
  const auto bytes = serde::serialize(record);
  // 读写使用相同的表级进度键，不为每条 HDD 链单独建键。
  KeyStore::WriteOp op{.chunkId = tableKey(CatalogKeyKind::TableLeakSweep, table),
                       // 借用本地编码缓冲区，协程等待期间保持字节有效。
                       .data = {reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size()},
                       // 非空版本来自上次读取或成功写入，限定本次可替换的旧进度。
                       .expectedTag = etag,
                       // 空版本只允许首次创建，避免覆盖并发启动者的断点。
                       .failIfExists = etag.empty()};
  // 等待单键批写结束，批次错误直接交给巡检器。
  CO_RETURN_ON_ERROR(co_await store_.batchWrite(kCatalogTableRouting, {&op, 1}, user, deadline));
  // 批次或单项写失败都会让 LeakSweeper 丢弃缓存，下次先重读断点，再决定是否续扫。
  if (!op.result) co_return makeError(std::move(op.result));
  // 成功后复用新标签继续推进，无需每一步先读一次目录。
  co_return std::move(op.resultEtag);
}

// 按固定链顺序分页列出表名键，再逐键读取记录，两个阶段之间允许并发变更。
CoTryTask<TableCatalogPage> TableCatalog::list(std::string_view cursor,
                                               uint32_t limit,
                                               uint32_t concurrency,
                                               const flat::UserInfo &user,
                                               Deadline deadline,
                                               const CorruptEntryCallback &onCorrupt) {
  // 限制单页数量和游标字节数，并排除无法分配列举任务的零并发。
  if (limit == 0 || limit > kMaxCatalogPageSize || concurrency == 0 || cursor.size() > kInlineValueMaxSize) {
    // 参数越界时不解析游标或访问存储。
    co_return makeError(StatusCode::kInvalidArg, "Invalid catalog page limit or cursor size");
  }
  // 默认从第零条链的完整表名区间开始。
  Cursor position;
  // 非空输入是此前返回的二进制断点，需在使用前校验。
  if (!cursor.empty()) {
    // 解码出链数组下标和当前链的排他上界，格式错误直接返回。
    CO_RETURN_ON_ERROR(serde::deserialize(position, cursor));
    // 游标只能在当前固定路由的链数组内定位。
    if (position.chainIndex >= store_.chains().size()) {
      // 超出链数组的下标不能当成正常扫描结束。
      co_return makeError(StatusCode::kInvalidArg, "Catalog cursor chain index out of range");
    }
  }
  // 所有链共用同一表名区间，排除统计、巡检及审计键。
  const auto [begin, end] = tableCatalogRange();
  // 逐轮累积成功解码的表，跳过的条目不占返回名额。
  TableCatalogPage page;
  // 尚有未扫链且有效记录不足一页时继续取键，空链也会推进位置。
  while (position.chainIndex < store_.chains().size() && page.tables.size() < limit) {
    // 新链使用完整上界，未完成的链从上次末键以下继续降序列举。
    const auto resumeEnd = position.end.empty() ? end : ChunkId(position.end);
    // 续扫上界必须高于下界且不能越过表名种类的末端。
    if (resumeEnd <= begin || resumeEnd > end) {
      // 拒绝会产生空区间或越界扫描的外部断点。
      co_return makeError(StatusCode::kInvalidArg, "Catalog cursor outside table range");
    }
    // 只扣除已经加入返回页的有效记录，允许补足此前跳过的项。
    const auto remaining = limit - page.tables.size();
    // Prefetch across chains only when not continuing an unfinished chain.
    // 已有链内断点时集中处理该链，避免同时维护多个未完成位置。
    const auto count = position.end.empty()
                           // 新一轮预取数同时受并发度、可分配名额及剩余链数限制。
                           ? std::min<size_t>({concurrency, remaining, store_.chains().size() - position.chainIndex})
                           // 续扫时把本轮名额全部留给未完成的第一条链。
                           : 1;
    // 每条选中的链独立接收列举范围和结果。
    std::vector<KeyStore::ListOp> ops;
    ops.reserve(count);
    // 从当前下标开始连续选链，保持处理顺序与游标推进一致。
    for (size_t i = 0; i < count; ++i) {
      // 将相对下标映射成存储端实际使用的链号。
      ops.push_back({.chainId = store_.chains()[position.chainIndex + i],
                     // 各链都从相同的表名种类下界起算。
                     .chunkIdBegin = begin,
                     // 仅首链可以带有断点，后续预取链从完整上界开始。
                     .chunkIdEnd = i == 0 ? resumeEnd : end,
                     // 均分剩余名额，每链至少一项，整数余数留给下一轮。
                     .maxResults = static_cast<uint32_t>(remaining / count)});
    }
    // 等待整批列举，KeyStore 还会校验降序、范围以及未完页非空。
    CO_RETURN_ON_ERROR(co_await store_.listChunks(ops, user, deadline));
    // 在移动任何游标前检查所有预取链，包括可能暂不消费的链。
    for (const auto &op : ops) {
      // 任一链失败就返回错误，不交付只有部分链的分页结果。
      if (!op.status) co_return makeError(op.status);
    }
    // Keep one cursor; finish the first incomplete chain before advancing.
    // 暂存可由单一游标准确表示的连续一段键，随后批量取值。
    std::vector<ChunkId> keys;
    // 依请求顺序消费预取结果，遇到第一条未完成链即停。
    for (auto &op : ops) {
      // 未完页已保证非空，在移动键之前复制最后一键作为下轮排他上界。
      if (op.moreChunksInRange) position.end = op.results.back().chunkId.data();
      // 按链内降序收集每个条目的键，保留与读取结果的下标对应。
      for (auto &entry : op.results) {
        // 转移键的所有权，后续名称视图可借用该数组的存储。
        keys.push_back(std::move(entry.chunkId));
      }
      // 后续预取结果暂不消费，待当前链结束后重新列举，避免跳键。
      if (op.moreChunksInRange) break;
      // 只有完整消费一条链后才递增下标，空链也适用。
      ++position.chainIndex.value;
      // 清除旧链的断点，下一条链须从完整上界开始。
      position.end.clear();
    }
    // 按键重新路由批读，不比对列举时的版本，同名表若已重建，读到的可能是新 UUID。
    auto reads = co_await store_.batchRead(kCatalogTableRouting, keys, user, deadline);
    // 整批读取失败时不返回已在本地推进的游标。
    CO_RETURN_ON_ERROR(reads);
    // 逐项配对读取结果和原始键，不能按完成先后推断归属。
    for (size_t i = 0; i < reads->size(); ++i) {
      // 借用当前结果直到本项解码完成，读取缓冲区由批次结果持有。
      auto &read = (*reads)[i];
      // 列举后可能恰逢表名被移除，明确未找到时跳过该键并继续补页。
      if (!read.found && read.status.code() == StorageClientCode::kChunkNotFound) continue;
      // 除明确缺键外先解析键，再检查单项读错，坏键与读错并存时优先处理坏键。
      auto name = parseTableCatalogKey(keys[i]);
      // 即使键位于扫描区间内，名称或终止字节也可能非法。
      if (!name) {
        // 有回调时允许维护发现过程绕过无法解析的键。
        if (onCorrupt) {
          // 在键和错误对象仍有效时同步通知调用者。
          onCorrupt(keys[i], name.error());
          // 本页成功返回后游标会越过坏键，若整页失败后从原游标重试，回调可能再次收到它。
          continue;
        }
        // 严格模式将解析错误直接返回，不交付残缺页面。
        co_return makeError(std::move(name.error()));
      }
      // 校验单项读取状态、记录格式及名称归属。
      auto record = decodeRead(read, *name);
      // 区分可隔离的记录损坏与需要终止本次列举的其他错误。
      if (!record) {
        // 即使提供回调也只跳过数据损坏，普通读取故障仍须上报。
        if (onCorrupt && record.error().code() == StatusCode::kDataCorruption) {
          // 将出错的完整键和损坏原因交给维护端定位。
          onCorrupt(keys[i], record.error());
          // 略过坏记录，仍可用后续有效表补足本页。
          continue;
        }
        // 没有回调或错误不属于损坏时整页失败。
        co_return makeError(std::move(record.error()));
      }
      // 仅加入验证通过的记录，保留所有生命周期状态供上层筛选。
      page.tables.push_back(std::move(*record));
    }
  }
  // 尚有链未完成时编码下一页起点，否则保留空串作为结束信号。
  if (position.chainIndex < store_.chains().size()) page.next = serde::serialize(position);
  // 返回本页及续扫位置，调用者据游标是否为空决定是否再次请求。
  co_return page;
}

}  // namespace hf3fs::blob_kv
