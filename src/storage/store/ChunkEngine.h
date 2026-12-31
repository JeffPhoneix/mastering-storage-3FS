#pragma once

#include <cstdint>
#include <limits>
#include <optional>
#include <rocksdb/statistics.h>
#include <string_view>

#include "chunk_engine/src/cxx.rs.h"
#include "common/monitor/Recorder.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/UtcTime.h"
#include "fbs/storage/Common.h"
#include "storage/aio/BatchReadJob.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {

// Keep values in sync with chunk_engine::ErrorKind in Rust. This sideband is
// used by legacy bridge calls that otherwise return only formatted text.
// 启动和维护路径按这些跨语言编号区分故障，避免从 Rust 返回的文本猜测错误类别。
enum class ChunkEngineErrorKind : uint8_t {
  // 未归入下列类别的错误保留通用编号。
  Other = 0,
  // 文件读写异常可据此走磁盘故障上报路径。
  Io = 1,
  // 元数据库失败单独上报，便于与块文件读写错误区分。
  RocksDB = 2,
  // 校验不一致可在启动检查时单独报告数据异常。
  ChecksumMismatch = 3,
};

// StorageTarget 据此决定能否把一个范围缩成对起点的单键查询。
enum class PointQueryStrategy {
  // 保留范围扫描，即使边界恰好只覆盖一个块。
  NONE,
  // 仅识别旧编码中终点等于起点按大端数加一的范围。
  CLASSIC,
  // 按块标识自身的编码规则计算单点的排他终点。
  MODERN,
};

// 将存储目标的相对块标识、任务和结果转换为 Rust 引擎使用的键、切片和对象。
struct ChunkEngine {
  // 汇集打开每盘引擎及后续写元数据库时使用的配置。
  class RocksDBConfig : public ConfigBase<RocksDBConfig> {
    // 控制持久化和提交共用的 RocksDB 写批次是否要求同步写入。
    CONFIG_HOT_UPDATED_ITEM(sync_when_write, true);
    // 打开引擎时传给 RocksDB 的线程数必须为正。
    CONFIG_ITEM(rocksdb_threads_num, 8u, ConfigCheckers::checkPositive);
    // The Rust binding has no stats level numbered 1.
    // 热更新统计级别时拒绝 Rust 绑定缺失的枚举值，避免引擎和写停顿采集回调采用无效配置。
    CONFIG_HOT_UPDATED_ITEM(rocksdb_stats_level,
                            rocksdb_internal::StatsLevel::kExceptTimers,
                            [](rocksdb_internal::StatsLevel level) {
                              return level != rocksdb_internal::StatsLevel::kExceptHistogramOrTimers;
                            });
    // 保留旧版键值存储参数名供配置兼容，当前桥接不再逐项传递。
    CONFIG_DEPRECATED(create_if_missing,
                      integrate_leveldb_log,
                      leveldb_block_cache_size,
                      leveldb_iterator_fill_cache,
                      leveldb_shared_block_cache,
                      leveldb_sst_file_size,
                      leveldb_write_buffer_size,
                      rocksdb_avoid_flush_during_recovery,
                      rocksdb_avoid_flush_during_shutdown,
                      rocksdb_avoid_unnecessary_blocking_io,
                      rocksdb_block_cache_size,
                      rocksdb_block_size,
                      rocksdb_bloom_filter_bits_per_key,
                      rocksdb_compression,
                      rocksdb_enable_bloom_filter,
                      rocksdb_enable_pipelined_write,
                      rocksdb_enable_prefix_transform,
                      rocksdb_keep_log_file_num,
                      rocksdb_level0_file_num_compaction_trigger,
                      rocksdb_lowest_used_cache_tier,
                      rocksdb_max_manifest_file_size,
                      rocksdb_num_levels,
                      rocksdb_prepopulate_block_cache,
                      rocksdb_readahead_size,
                      rocksdb_shared_block_cache,
                      rocksdb_stats_dump_period,
                      rocksdb_target_file_size_base,
                      rocksdb_target_file_size_multiplier,
                      rocksdb_unordered_write,
                      rocksdb_wal_recovery_mode,
                      rocksdb_write_buffer_size,
                      type);
  };

  // 每个存储目标通过这组配置选择元数据、文件读写和空间分配策略。
  class Config : public ConfigBase<Config> {
    // 将数据库参数单独分组，提交时从这里读取同步开关。
    CONFIG_OBJ(kv_store, RocksDBConfig);
    // 读任务准备时保存该选择，后续取文件描述符时区分缓冲读和直接读。
    CONFIG_HOT_UPDATED_ITEM(use_buffer_io_for_read, false);
    // 每次更新把缓冲写开关传给引擎以选择普通文件描述符。
    CONFIG_HOT_UPDATED_ITEM(use_buffer_io_for_write, false);
    // 控制单范围查询的点查优化，批量查询由 Rust 自行识别单点。
    CONFIG_HOT_UPDATED_ITEM(point_query_strategy, PointQueryStrategy::NONE);
    // 全局启用精确分配时单个请求无需再携带精确尺寸标志。
    CONFIG_HOT_UPDATED_ITEM(exact_chunk_size, false);
    // 常规布局超出原容量时才检查此开关，开启后仍须满足容量档位等条件才能追加扩容。
    CONFIG_HOT_UPDATED_ITEM(enable_append_optimization, false);
    // 非精确分配时可采用按 64 KiB 分段增长的磁盘布局。
    CONFIG_HOT_UPDATED_ITEM(use_64kib_extents, false);
    // 旧存储层配置名仅用于兼容，实际策略由上述开关和引擎决定。
    CONFIG_DEPRECATED(cow_growth_ratio,
                      sync_on_persist,
                      file_store,
                      meta_store,
                      mutex_num,
                      kv_path,
                      migrate_kv_store,
                      force_persist);
  };

  // Must be destroyed before the engine referenced by the callbacks.
  // 每个引擎注册一组定期采样回调，StorageTargets 须先销毁记录器再释放引擎。
  struct RocksDBRecorders {
    // 以盘号和型号归类，并为本次打开的引擎分配独立采样标识。
    RocksDBRecorders(const chunk_engine::Engine &engine,
                     uint32_t diskIndex,
                     std::string_view diskModel,
                     rocksdb_internal::StatsLevel rocksdbStatsLevel);

    // 点查次数与总耗时增量，耗时以微秒计。
    monitor::CountAndMicrosRecorder dbGet;
    // 迭代器定位次数与总微秒数，和单键点查分开统计。
    monitor::CountAndMicrosRecorder dbSeek;
    // 采样间隔内命中 RocksDB 块缓存的次数。
    monitor::LambdaRecorder blockCacheHit;
    // 块缓存未命中次数，与命中数配合观察缓存效果。
    monitor::LambdaRecorder blockCacheMiss;
    // 数据库写入字节增量，统计范围覆盖该库的各类写入者。
    monitor::LambdaRecorder dbWriteBytes;
    // 整次数据库写调用的次数与总微秒数，包含其中的日志同步。
    monitor::CountAndMicrosRecorder dbWrite;
    // 预写日志文件同步的次数与总微秒数。
    monitor::CountAndMicrosRecorder walSync;
    // 当前不可变内存表数量，降至零也要上报。
    monitor::LambdaRecorder immutableMemtables;
    // 刷表写出字节增量，同时计入按盘汇总的写入估算。
    monitor::LambdaRecorder flush;
    // 当前第零层文件数，用于观察尚待合并的文件积压。
    monitor::LambdaRecorder level0Files;
    // 后台合并写出字节增量，也会累加到磁盘写入估算。
    monitor::LambdaRecorder compaction;
    // 数据库写停顿累计微秒数的增量，关闭统计时解除回调。
    monitor::LambdaRecorder stallMicros;

    // 根据统计级别切换停顿采样，数据库本身的配置另由引擎更新。
    void setRocksdbStatsLevel(rocksdb_internal::StatsLevel rocksdbStatsLevel);

   private:
    // 内部构造复用同一份磁盘标签和实例编号，保持各指标归属一致。
    RocksDBRecorders(const chunk_engine::Engine &engine,
                     const monitor::TagSet &diskTag,
                     uint64_t recorderId,
                     rocksdb_internal::StatsLevel rocksdbStatsLevel);

    // Referenced by the collection lambdas; must outlive this object.
    // 回调借用此引擎读取计数，引用成员不会延长引擎寿命。
    const chunk_engine::Engine &engine_;
  };

  // 对指定类别的分配组执行搬迁，返回扫描成功且实际移动过块的组数。
  static size_t compactGroups(const chunk_engine::Engine &engine,
                              Size maxReservedBytes,
                              bool ultraGroup,
                              uint32_t diskIndex,
                              std::string_view diskModel);

  // 将普通已提交记录投影为存储层元数据，变长字段由持有原始切片的调用方复制。
  static void copyMeta(const chunk_engine::RawMeta &in, uint32_t capacity, ChunkMetadata &out) {
    // 已提交记录以引擎中的块版本作为提交版本。
    out.commitVer = ChunkVer{in.chunk_ver};
    // 此视图没有待提交版本差，更新版本与提交版本相同。
    out.updateVer = ChunkVer{in.chunk_ver};
    // 链版本表示这份记录所属的复制链版本，与块自身版本分开。
    out.chainVer = ChainVer{in.chain_ver};
    // 记录有效数据字节数，分配容量另用于构造文件标识。
    out.size = in.len;
    // 普通查询按已提交状态输出，含在写记录的接口另行判断。
    out.chunkState = ChunkState::COMMIT;
    // 该转换不携带回收流程的中间状态。
    out.recycleState = RecycleState::NORMAL;
    // 存储协议用 CRC32C 解释引擎返回的整块校验值。
    out.checksumType = ChecksumType::CRC32C;
    // 按位取反以还原 C++ 侧的校验表示，写入时执行逆向转换。
    out.checksumValue = ~in.checksum;
    // 兼容字段把容量下限设为 512 KiB、索引固定为 256，不能据此定位实际文件槽位。
    out.innerFileId = ChunkFileId{std::max(capacity, 512u * 1024), 256};
    // innerOffset 保存首个物理位置的编码，内联块为零，文件内字节偏移要由 Position::offset 另算。
    out.innerOffset = in.pos;
    // 将引擎记录的微秒时间转换为存储层 UTC 时间。
    out.timestamp = UtcTime::fromMicroseconds(in.timestamp);
    // 带回最近请求编号，供查询者识别最后一次更新。
    out.lastRequestId = RequestId{in.last_request_id};
    // 按写入时拆分的低、高两段恢复客户端标识。
    out.lastClientUuid = Uuid::from(in.last_client_low, in.last_client_high);
  }

  // 借用字符串的全部二进制字节，内嵌零字节也属于键的一部分。
  static rust::Slice<const uint8_t> toSlice(const std::string &key) {
    // 切片只保存地址和长度，跨语言调用结束前原字符串必须有效。
    return rust::Slice<const uint8_t>{(const uint8_t *)key.data(), key.size()};
  }

  // 借用从指定偏移到当前末尾的字节，调用方须保证偏移没有越过末尾。
  static rust::Slice<const uint8_t> toSlice(const std::string &key, size_t offset) {
    // 形成切片时固定长度，后续拼键须避免底层缓冲区重新分配。
    return rust::Slice<const uint8_t>{(const uint8_t *)key.data() + offset, key.size() - offset};
  }

  // 可变切片允许 Rust 按原下标回填每个读请求的块指针。
  template <class T>
  static rust::Slice<T> toSlice(std::vector<T> &vec) {
    // 长度以元素为单位，向量仍负责管理连续存储。
    return rust::Slice<T>{vec.data(), vec.size()};
  }

  // 只读切片用于传递查询范围和归并来源，Rust 无需修改原数组。
  template <class T>
  static rust::Slice<const T> toConstSlice(std::vector<T> &vec) {
    // 借用向量内存直至同步调用返回，期间不可扩容或销毁。
    return rust::Slice<const T>{vec.data(), vec.size()};
  }

  // 同一目标的任务须全部已有块视图或全部需要查表，返回后逐项检查 preparedResult 再安排读取。
  static void aioPrepareBatchRead(chunk_engine::Engine &engine,
                                  std::span<AioReadJob *> jobs,
                                  PrefixId prefixId,
                                  bool useBufferIO,
                                  bool readUncommitted,
                                  bool updateAccessTsPrimary = false,
                                  bool updateAccessTsSecondary = false);

  // 准备一个待提交写对象，成功值为操作长度或调整后的块长，最终提交另行执行。
  static Result<uint32_t> update(chunk_engine::Engine &engine, UpdateJob &job, PrefixId prefixId, const Config &config);

  // Each job receives a result per operation, including read locks.
  // 将同盘任务合成元数据写批次并填好结果链，由 StorageTarget 在返回后逐个唤醒。
  static void batchPersistAndCommit(chunk_engine::Engine &engine, std::span<UpdateJob *> jobs, bool sync);

  // Each page has a fresh coordinated committed/writing view. Boundaries exclude the engine prefix.
  // 同步页以首个超额的已提交键为排他终点，若没有超额键则覆盖到请求上界，区间内的在写项另行合并。
  static Result<SyncChunkPage> querySyncChunkPage(chunk_engine::Engine &engine,
                                                  PrefixId prefixId,
                                                  const SyncChunkBoundary &begin,
                                                  const SyncChunkBoundary &upperBound,
                                                  uint32_t maxCommitted);

  // 点查已提交块，区分键不存在和引擎读取失败，并在返回前复制所有借用字段。
  static Result<ChunkMetadata> queryChunk(chunk_engine::Engine &engine, const ChunkId &chunkId, PrefixId chainId) {
    // 临时字符串承载目标前缀和块标识组成的完整键。
    std::string key;
    // 按二进制前缀和变长标识的总字节数预留空间。
    key.reserve(sizeof(chainId) + chunkId.data().size());
    // 此处参数虽名为 chainId，调用方传入的是目标的存储前缀。
    key.append((const char *)&chainId, sizeof(chainId));
    // 保留块标识原始编码，不追加字符串终止符。
    key.append(chunkId.data());

    std::string error;
    // 命中时 Rust 交出一份 Arc 强引用，缺失和读取失败均可能返回空地址。
    auto chunk = engine.get_raw_chunk(toSlice(key), error);
    // 优先检查错误文本，以免把数据库故障当成键缺失。
    if (UNLIKELY(!error.empty())) {
      // 保留引擎错误详情，让上层按元数据读取失败处理。
      return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
    }

    // 只有无错误的空指针才表示该键不存在。
    if (chunk == nullptr) {
      // 点查优化路径会把这个错误转换为空范围结果。
      return makeError(StorageCode::kChunkMetadataNotFound);
    }

    // 在 C++ 侧构建独立副本，避免查询结果依赖读引用的寿命。
    ChunkMetadata out;
    // 从块的元数据和容量还原版本、长度、校验及位置信息。
    copyMeta(chunk->raw_meta(), chunk->capacity(), out);
    // 标签切片只在原块存活时有效。
    auto etag = chunk->raw_etag();
    // 复制标签供后续条件更新比较。
    out.etag.assign(etag.begin(), etag.end());
    // 内联块的内容随元数据直接取得。
    auto inlineData = chunk->raw_inline_data();
    // 将内容复制出 Rust 对象，外部块的空切片也可直接处理。
    out.inlineData.assign(inlineData.begin(), inlineData.end());
    // 点查额外取出逐片校验表，供按片检查数据。
    auto fragmentChecksums = chunk->raw_fragment_checksums();
    // 保存完整校验序列，避免释放块后遗留悬空视图。
    out.fragmentChecksums.assign(fragmentChecksums.begin(), fragmentChecksums.end());
    // 访问时间独立于最后一次内容更新时间。
    out.accessTimestamp = chunk->raw_access_timestamp();
    // 一并带回引擎记录的访问次数。
    out.accessCount = chunk->raw_access_count();
    // 所有切片已经复制完毕，归还本次点查取得的强引用。
    engine.release_raw_chunk(chunk);
    // 调用方仅持有值副本，无需再与引擎配对释放。
    return out;
  }

  // 查询单个目标内的左闭右开区间，按引擎扫描顺序返回已提交块。
  static Result<std::vector<std::pair<ChunkId, ChunkMetadata>>> queryChunks(chunk_engine::Engine &engine,
                                                                            const ChunkIdRange &chunkIdRange,
                                                                            PrefixId chainId) {
    // 先验证边界编码，不能用空范围短路掩盖非法的跨编码请求。
    RETURN_ON_ERROR(validateChunkIdRangeEncoding(chunkIdRange));
    // 零额度或起点不小于终点时没有可返回的键。
    if (chunkIdRange.maxNumChunkIdsToProcess == 0 || chunkIdRange.begin >= chunkIdRange.end) {
      // 直接返回成功的空列表，省去数据库迭代器的创建。
      return std::vector<std::pair<ChunkId, ChunkMetadata>>{};
    }

    // 起点按原始块标识编码进入查询。
    const auto &beginChunkId = chunkIdRange.begin;
    std::string beginKey;
    // 为起点的目标前缀和后缀一次预留空间。
    beginKey.reserve(sizeof(chainId) + beginChunkId.data().size());
    // 限定扫描开始的命名空间。
    beginKey.append((const char *)&chainId, sizeof(chainId));
    // 拼入可被结果包含的下界。
    beginKey.append(beginChunkId.data());

    // 终点使用与起点相同的前缀，避免扫描越过目标。
    const auto &endChunkId = chunkIdRange.end;
    std::string endKey;
    // 终点标识可能与起点长度不同，单独计算所需容量。
    endKey.reserve(sizeof(chainId) + endChunkId.data().size());
    // 写入相同的目标前缀以限定结束位置。
    endKey.append((const char *)&chainId, sizeof(chainId));
    // 追加排他上界，等于此键的记录留给后续区间。
    endKey.append(endChunkId.data());

    std::string error;
    // 将两端完整键和条数交给 Rust，访问统计由引擎合入查询结果。
    auto chunks =
        engine.query_raw_chunks(toSlice(beginKey), toSlice(endKey), chunkIdRange.maxNumChunkIdsToProcess, error);
    // 引擎报错时不能将占位结果当成正常的空区间。
    if (UNLIKELY(!error.empty())) {
      // 向存储目标返回元数据读取错误，不交付部分记录。
      return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
    }

    // 使用实际命中数分配空间，避免按请求上限预分配。
    auto len = chunks->len();
    std::vector<std::pair<ChunkId, ChunkMetadata>> out;
    // 只为本次返回的键值对保留容量。
    out.reserve(len);
    // 按同一下标读取一条记录的所有字段，保留底层扫描次序。
    for (size_t i = 0; i < len; ++i) {
      // 从结果容器借用带目标前缀的完整标识。
      auto chunkId = chunks->chunk_id(i);
      // 取得对应的定长元数据，供公共转换逻辑读取。
      auto &in = chunks->chunk_meta(i);
      // 标签与内联内容均依附于 Rust 查询结果。
      auto etag = chunks->chunk_etag(i);
      // 取出本条记录自带的内容，无需另读块文件。
      auto inlineData = chunks->chunk_inline_data(i);
      // 为当前块构造一对独立的标识与元数据。
      out.emplace_back();
      // 去掉目标前缀，只向调用方暴露目标内的块标识。
      out.back().first =
          ChunkId(std::string_view{(const char *)chunkId.data() + sizeof(chainId), chunkId.length() - sizeof(chainId)});
      // 用该条记录的容量补全兼容文件标识。
      copyMeta(in, chunks->chunk_capacity(i), out.back().second);
      // 深复制条件写需要的标签。
      out.back().second.etag.assign(etag.begin(), etag.end());
      // 保留内联内容，使结果能独立于 Rust 容器存活。
      out.back().second.inlineData.assign(inlineData.begin(), inlineData.end());
      // 填入合并访问记录后的时间值。
      out.back().second.accessTimestamp = chunks->chunk_access_timestamp(i);
      // 配套返回该块的访问计数。
      out.back().second.accessCount = chunks->chunk_access_count(i);
    }
    // 返回当前范围的全部命中，未命中时向量为空。
    return out;
  }

  // Query ranges and exact points on one snapshot, including access timestamps and counts.
  // With any positive maxNumChunkIdsToProcess, end == begin.rangeEndForCurrentChunk() selects only begin.
  // A zero limit or missing point returns an empty row.
  // Rows follow input order. IDs beginning with >= 0x80 use ordinary ascending byte order;
  // lower IDs retain the legacy complemented-byte scan order. Each range stays within one encoding region.
  // 同一快照中按输入顺序逐行查询，零额度和未命中的单点都保留空行。
  static Result<std::vector<std::vector<std::pair<ChunkId, ChunkMetadata>>>>
  batchQueryChunks(chunk_engine::Engine &engine, const std::vector<ChunkIdRange> &chunkIdRanges, PrefixId prefixId);

  // 一个来源由引擎和目标前缀共同确定，同盘可有多个来源。
  struct MergeQuerySource {
    // 只借用打开的引擎，调用方须使其在归并期间保持有效。
    const chunk_engine::Engine &engine;
    // 该前缀用于给相对查询边界补上目标命名空间。
    PrefixId prefixId{};
  };

  // 归并输出保留来源，允许不同目标具有相同的块标识。
  struct MergeQueryChunk {
    // 从完整键解出的目标前缀，用于区分同名结果。
    PrefixId prefixId{};
    // 去掉前缀后的块标识，也是跨来源排序的依据。
    ChunkId chunkId{};
    // 当前来源快照中的已提交元数据副本。
    ChunkMetadata metadata{};
  };

  // Merge ordered ranges across engines/namespaces, applying one global count limit.
  // Bounds exclude the namespace prefix. Equal IDs are retained in source order.
  // Each source has its own snapshot; the returned prefix identifies its storage target.
  // 归并有序编码区间并共享总额度，同名记录按来源顺序保留，各库独立取快照。
  static Result<std::vector<MergeQueryChunk>> mergeQueryChunks(std::span<const MergeQuerySource> sources,
                                                               const ChunkIdRange &chunkIdRange);

  // 只为非内联块建立更新时间索引，续页时用上条记录的微秒时间和块标识排除已读项。
  static Result<std::vector<ChunkMeta>> queryChunksByTimestamp(chunk_engine::Engine &engine,
                                                               const TimestampRange &range,
                                                               uint32_t maxNumChunkIdsToProcess,
                                                               PrefixId chainId) {
    // 空字符串表示没有上一条记录，从起始时间开始查找。
    std::string lastChunkIdKey;
    // 仅在调用方给出非空块标识时构造完整续读键。
    if (!range.lastChunkId.data().empty()) {
      // 预留前缀及上次返回的标识所占字节。
      lastChunkIdKey.reserve(sizeof(chainId) + range.lastChunkId.data().size());
      // 恢复 Rust 时间索引接口所需的命名空间。
      lastChunkIdKey.append((const char *)&chainId, sizeof(chainId));
      // 引擎会在起始时间对应的键后缀上追加零字节以跳过上一条。
      lastChunkIdKey.append(range.lastChunkId.data());
    }

    std::string error;
    // 按目标、微秒时间区间和条数扫描，达到结束时间即停止。
    auto chunks = engine.query_raw_chunks_by_timestamp(
        rust::Slice<const uint8_t>{reinterpret_cast<const uint8_t *>(&chainId), sizeof(chainId)},
        range.begin.toMicroseconds(),
        range.end.toMicroseconds(),
        toSlice(lastChunkIdKey),
        maxNumChunkIdsToProcess,
        error);
    // 时间索引读取或反序列化失败时拒绝整个结果。
    if (UNLIKELY(!error.empty())) {
      // 沿用元数据查询错误码并保留 Rust 诊断信息。
      return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
    }

    // 按实际条数构造 RPC 使用的精简块记录。
    auto len = chunks->len();
    std::vector<ChunkMeta> out;
    // 预留实际命中数，避免逐条追加时搬移记录。
    out.reserve(len);
    // 依时间索引遍历顺序复制每个块，便于调用方接续分页。
    for (size_t i = 0; i < len; ++i) {
      // 取出时间索引还原的完整块键。
      auto chunkId = chunks->chunk_id(i);
      // 时间索引保存的是序列化时的元数据。
      auto &in = chunks->chunk_meta(i);
      // 旧索引记录若缺少标签，Rust 会先从整块校验值补出默认标签。
      auto etag = chunks->chunk_etag(i);
      // 沿用通用元数据接口，当前写入时间索引的非内联块在这里返回空切片。
      auto inlineData = chunks->chunk_inline_data(i);
      // 直接在返回向量中构造本条记录。
      out.emplace_back();
      // 下面的字段均写入刚追加的元素。
      auto &meta = out.back();

      // 去掉目标前缀，返回可用作下一页游标的相对标识。
      meta.chunkId =
          ChunkId(std::string_view{(const char *)chunkId.data() + sizeof(chainId), chunkId.length() - sizeof(chainId)});
      // 时间索引给出已提交版本，两个版本字段相同。
      meta.updateVer = meta.commitVer = ChunkVer{in.chunk_ver};
      // 保留此版本写入时的复制链版本。
      meta.chainVer = ChainVer{in.chain_ver};
      // 时间扫描按已提交记录对外呈现。
      meta.chunkState = ChunkState::COMMIT;
      // 传递逻辑长度，单位为字节。
      meta.length = in.len;
      // 将整块校验值转换为协议使用的 CRC32C 表示。
      meta.checksum = ChecksumInfo{ChecksumType::CRC32C, ~in.checksum};
      // 恢复时间索引对应的微秒时间点。
      meta.timestamp = UtcTime::fromMicroseconds(in.timestamp);
      // 保存独立的标签副本供后续条件操作使用。
      meta.etag.assign(etag.begin(), etag.end());
      meta.inlineData.assign(inlineData.begin(), inlineData.end());
      // 此处不合并独立访问索引，时间可能早于普通范围查询的结果。
      meta.accessTimestamp = chunks->chunk_access_timestamp(i);
      // 访问次数同样取自时间索引内的元数据。
      meta.accessCount = chunks->chunk_access_count(i);
    }
    // 返回按索引顺序排列的记录，保留同一时间内的键顺序。
    return out;
  }

  // 枚举写入表中活跃和已中止的键，尚未登记的候选不会单独列出，结果不保证有序。
  static Result<std::vector<ChunkId>> queryUncommittedChunks(chunk_engine::Engine &engine, PrefixId chainId) {
    // 借用目标前缀的字节，仅查看这个命名空间。
    rust::Slice<const uint8_t> prefix{(const uint8_t *)&chainId, sizeof(chainId)};

    std::string error;
    // Rust 在访问写入表期间复制记录，返回后无需由 C++ 持锁。
    auto chunks = engine.query_uncommitted_raw_chunks(prefix, error);
    // 写入表查询失败不能推断目标没有待恢复项。
    if (UNLIKELY(!error.empty())) {
      // 让调用方收到明确错误，避免误判恢复完成。
      return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
    }

    // 只按本次写入表的记录数准备结果。
    auto len = chunks->len();
    std::vector<ChunkId> out;
    // 一次为标识列表分配容量，无需复制整份元数据。
    out.reserve(len);
    // 每个写入表条目贡献一个相对块标识。
    for (size_t i = 0; i < len; ++i) {
      // 读取带命名空间的原始键。
      auto chunkId = chunks->chunk_id(i);
      // 跳过固定宽度前缀，复制剩余字节到返回列表。
      out.push_back(ChunkId(
          std::string_view{(const char *)chunkId.data() + sizeof(chainId), chunkId.length() - sizeof(chainId)}));
    }
    // 返回查询时的列表，后续提交可能已改变写入表。
    return out;
  }

  // The caller must quiesce foreground operations in this namespace until recovery finishes.
  // 目标从 LASTSRV 转回服务、同步或等待状态时，调用方须暂停前台操作，按新链版本恢复整个前缀。
  static Result<Void> resetUncommittedChunks(chunk_engine::Engine &engine, PrefixId chainId, ChainVer chainVer) {
    // 恢复范围限定在当前目标的写入表。
    rust::Slice<const uint8_t> prefix{(const uint8_t *)&chainId, sizeof(chainId)};

    std::string error;
    // Rust 在分片锁内改链版本并保留各项删除意图，解锁后以 sync=false 提交，返回前仍会等待写库结果。
    auto chunks = engine.handle_uncommitted_raw_chunks(prefix, chainVer, error);
    // 提交失败时链版本可能已经改写，不能假定写入表仍是调用前的状态。
    if (UNLIKELY(!error.empty())) {
      XLOGF(CRITICAL, "reset uncommitted chunks failed: {}, chain {}", error, chainId);
      // 按此恢复接口约定将失败返回为元数据获取错误。
      return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
    }

    // 成功返回的是本次送去恢复提交的记录集合。
    auto len = chunks->len();
    // 仅当实际恢复了记录时输出汇总，日志级别不代表本次返回失败。
    XLOGF_IF(CRITICAL, len > 0, "reset uncommitted chunks succ, chain: {}, size: {}", chainId, len);
    // 逐条还原诊断信息，提交动作已在引擎内完成。
    for (size_t i = 0; i < len; ++i) {
      // 从恢复结果取出完整块标识。
      auto chunkId = chunks->chunk_id(i);
      // 去掉前缀，日志中分别显示目标和块标识。
      auto id =
          ChunkId(std::string_view{(const char *)chunkId.data() + sizeof(chainId), chunkId.length() - sizeof(chainId)});
      // 读取本次恢复提交前复制的元数据。
      auto &in = chunks->chunk_meta(i);
      // 标签可帮助核对恢复的是哪个内容版本。
      auto etag = chunks->chunk_etag(i);
      // 取出同条记录的内联数据供日志还原。
      auto inlineData = chunks->chunk_inline_data(i);
      // 为当前诊断记录构建临时副本。
      ChunkMetadata meta{};
      // 用公共格式还原版本、位置和校验字段。
      copyMeta(in, chunks->chunk_capacity(i), meta);
      // 复制标签以补足定长元数据中没有的内容。
      meta.etag.assign(etag.begin(), etag.end());
      // 将内联字节写入本次日志使用的元数据。
      meta.inlineData.assign(inlineData.begin(), inlineData.end());
      // 补充恢复记录自带的访问时间。
      meta.accessTimestamp = chunks->chunk_access_timestamp(i);
      // 附上访问次数，后续不再使用该临时对象。
      meta.accessCount = chunks->chunk_access_count(i);
      XLOGF(CRITICAL, "reset uncommitted chain {} chunk {} meta {}", chainId, id, meta);
    }

    // 即使写入表为空，也视为恢复调用成功。
    return Void{};
  }

  // 移除目标前须停止该前缀的写入与恢复，底层按批删除且可能部分完成。
  static Result<Void> removeAllChunks(chunk_engine::Engine &engine, PrefixId chainId) {
    std::string prefixKey;
    // 删除范围只需要固定宽度的目标前缀。
    prefixKey.reserve(sizeof(chainId));
    // 不拼具体块标识，使该目标下所有键都可被选中。
    prefixKey.append((const char *)&chainId, sizeof(chainId));

    std::string error;
    // 用最大计数请求清空前缀，Rust 会拒绝已持久化且仍活跃的写入。
    engine.raw_batch_remove(toSlice(prefixKey), std::numeric_limits<uint64_t>::max(), error);
    // 后续批次失败时此前完成的删除不会在这里撤销。
    if (UNLIKELY(!error.empty())) {
      // 返回元数据修改失败，调用方不能将目标视作已清空。
      return makeError(StorageCode::kChunkMetadataSetError, std::move(error));
    }
    // 只报告清理是否成功，不向上层传递删除条数。
    return Void{};
  }

  // 向输出向量追加元数据，同键只保留在写版本，限额按合并后的不同键计数。
  static Result<Void> getAllMetadata(chunk_engine::Engine &engine,
                                     PrefixId chainId,
                                     ChunkMetaVector &metadataVec,
                                     const ChunkId *pageBegin = nullptr,
                                     std::optional<uint32_t> maxCount = std::nullopt) {
    // 两种查询共用目标前缀，游标仅在分页分支使用。
    rust::Slice<const uint8_t> prefix{(const uint8_t *)&chainId, sizeof(chainId)};
    std::string error;
    // 通过独立标志区分无效查询参数和底层读取错误。
    bool invalidArg = false;
    // 在相同返回类型下选择全量视图或有上限的单页视图。
    auto chunks = [&] {
      // 省略上限才走全量接口，显式传零返回空页，传 uint32_t 最大值仍受分页结果上限约束。
      if (!maxCount) return engine.query_all_raw_chunks(prefix, error);
      // The storage RPC cursor is target-relative. The engine resumes at a full chunk ID.
      // 从命名空间起点构造完整下界。
      std::string beginKey(reinterpret_cast<const char *>(&chainId), sizeof(chainId));
      // 提供游标时追加相对标识，分页下界包含该键。
      if (pageBegin) beginKey.append(pageBegin->data());
      // Rust 按编码键序归并在写项和已提交项，下一页从首个未消费键重新取视图。
      return engine.query_raw_chunk_metadata_page(prefix, toSlice(beginKey), *maxCount, invalidArg, error);
    }();
    // 查询失败时尚未向调用方的向量追加记录。
    if (UNLIKELY(!error.empty())) {
      // 依据桥接标志保留参数错误，其余失败统一按元数据读取错误返回。
      return makeError(invalidArg ? StatusCode::kInvalidArg : StorageCode::kChunkMetadataGetError, std::move(error));
    }

    // 此次结果数可能小于请求的页长。
    auto len = chunks->len();
    // 预留容量不会清除向量里已有的记录。
    metadataVec.reserve(len);
    // 按原始返回顺序把两种提交状态映射到同步所需字段。
    for (size_t i = 0; i < len; ++i) {
      // 完整键含目标前缀，输出时需要剥离。
      auto chunkId = chunks->chunk_id(i);
      // 借用当前版本的元数据，可能来自在写记录。
      auto &in = chunks->chunk_meta(i);
      // 获取版本对应的标签供同步比对。
      auto etag = chunks->chunk_etag(i);

      // 追加新元素，已有结果不会被本轮循环覆盖。
      metadataVec.emplace_back();
      // 仅在本轮内持有末尾元素引用，避免跨扩容使用。
      auto &out = metadataVec.back();

      // 还原目标内标识，使不同目标间可直接比较块名。
      out.chunkId =
          ChunkId(std::string_view{(const char *)chunkId.data() + sizeof(chainId), chunkId.length() - sizeof(chainId)});
      // 更新版本始终取当前可见记录的版本。
      out.updateVer = ChunkVer{in.chunk_ver};
      // 在写记录覆盖旧值后仍要区分待提交版本和已提交版本。
      if (chunks->chunk_uncommitted(i)) {
        // 用更新版本减一表示待提交状态，同键旧记录已被覆盖，不能据此确认其实际版本。
        out.commitVer = ChunkVer{in.chunk_ver - 1};
        // 将在写项映射为同步协议中的 CLEAN 状态。
        out.chunkState = ChunkState::CLEAN;
      } else {
        // 已提交项没有版本差。
        out.commitVer = ChunkVer{in.chunk_ver};
        // 明确标为 COMMIT，便于同步端区分在写项。
        out.chunkState = ChunkState::COMMIT;
      }
      // 携带当前记录所属的链版本。
      out.chainVer = ChainVer{in.chain_ver};
      // 还原整块校验值用于副本间比对。
      out.checksum = ChecksumInfo{ChecksumType::CRC32C, ~in.checksum};
      // 传递有效字节数，不携带磁盘容量。
      out.length = in.len;
      // 同步列表复制标签，省去内联数据负载。
      out.etag.assign(etag.begin(), etag.end());
      // for sync performance.
      // auto inlineData = chunks->chunk_inline_data(i);
      // out.inlineData.assign(inlineData.begin(), inlineData.end());
      // 保留更新时间，单位从微秒恢复为 UTC 时间。
      out.timestamp = UtcTime::fromMicroseconds(in.timestamp);
      // 访问时间独立于内容的更新时间。
      out.accessTimestamp = chunks->chunk_access_timestamp(i);
      // 带回这份记录中的访问次数。
      out.accessCount = chunks->chunk_access_count(i);
    }
    // 是否重排只看起点指针，分页首键即使为空，只要传入了指针也保留引擎顺序。
    if (!pageBegin) {
      // 无起点时按块标识降序重排整个输出向量，包括已有元素。
      std::sort(metadataVec.begin(), metadataVec.end(), [](auto &a, auto &b) { return a.chunkId > b.chunkId; });
    }
    // 结果已写入引用参数，以空成功值结束。
    return Void{};
  }

  // 按已提交映射占用的物理段容量统计字节数，内联内容和仅暂存的新位置不增加此计数。
  static uint64_t chainUsedSize(chunk_engine::Engine &engine, PrefixId chainId) {
    // 使用目标前缀定位数据库中的空间计数键。
    rust::Slice<const uint8_t> slice{(const uint8_t *)&chainId, sizeof(chainId)};
    std::string error;
    // 读取引擎维护的累计值，无需遍历所有块。
    auto size = engine.query_raw_used_size(slice, error);
    // 返回类型无法携带错误，读取失败仅通过日志区分。
    if (UNLIKELY(!error.empty())) {
      XLOGF(ERR, "query chunk engine chain used size error: chain {} error {}", chainId, error);
    }
    // 原样返回桥接值，零值本身不能证明目标为空。
    return size;
  }
};

}  // namespace hf3fs::storage
