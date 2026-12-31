#include "ChunkEngine.h"

#include <atomic>
#include <cstring>

#include "chunk_engine/src/cxx.rs.h"
#include "fbs/storage/Common.h"
#include "storage/store/StorageTarget.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {
namespace {

// 每次构造引擎记录器都领取新编号，避免同盘重开后沿用旧采样标识。
std::atomic<uint64_t> nextRocksDBRecorderId{1};

// 统计本地写更新的耗时与错误码，范围止于生成待提交对象。
monitor::OperationRecorder storageUpdateRecorder{"storage.engine_update", std::nullopt, /*recordErrorCode=*/true};
// 单列删除准备阶段，便于识别条件删除失败。
monitor::OperationRecorder storageRemoveRecorder{"storage.engine_remove", std::nullopt, /*recordErrorCode=*/true};
// 截短和扩展共用这组长度调整指标。
monitor::OperationRecorder storageTruncateRecorder{"storage.engine_truncate", std::nullopt, /*recordErrorCode=*/true};
// 按请求负载字节数观察普通块写入大小。
monitor::DistributionRecorder storageBatchUpdateSizeDist{"storage.engine_update.dist"};
// 内联负载独立分布，避免与块文件写入混算。
monitor::DistributionRecorder storageBatchUpdateInlineSizeDist{"storage.engine_update.inline_dist"};
// 跟踪一次混合持久化与提交批次的整体耗时及结果。
monitor::OperationRecorder storageBatchCommitRecorder{"storage.engine_batch_commit",
                                                      std::nullopt,
                                                      /*recordErrorCode=*/true};
// 记录同盘队列本轮取出的任务数，一个任务可能含多项操作。
monitor::DistributionRecorder storageBatchCommitSizeDist{"storage.engine_batch_commit.dist"};
// 记录数据库写批次的操作条数，一个块可能改动多个键。
monitor::DistributionRecorder storageBatchCommitWriteBatchSizeDist{"storage.engine_batch_commit.write_batch_size"};
// 计量提交前验证所有权、取得缓存项和组织元数据修改的耗时。
monitor::OperationRecorder storageBatchCommitPrepareRecorder{"storage.engine_batch_commit.commit_prepare"};
// 单独计量向同一写批次追加待提交日志的阶段。
monitor::OperationRecorder storageBatchCommitPersistPrepareRecorder{"storage.engine_batch_commit.persist_prepare"};
// 记录前台元数据写批次交给 RocksDB 执行的耗时。
monitor::OperationRecorder storageBatchCommitRocksDBRecorder{"storage.engine_batch_commit.rocksdb_update"};
// 数据库写完后发布位置和缓存变更的耗时。
monitor::OperationRecorder storageBatchCommitFinishRecorder{"storage.engine_batch_commit.commit_finish"};
// 记录把持久化对象登记到在写表的耗时。
monitor::OperationRecorder storageBatchCommitPersistFinishRecorder{"storage.engine_batch_commit.persist_finish"};
// 按更新请求统计引擎上报的块文件写入累计时延。
monitor::OperationRecorder storageWriteRecord{"storage.pwrite"};
// 出现文件写时按非内联写负载计字节，不含对齐填充。
monitor::CountRecorder storageWriteBytes{"storage.pwrite.bytes"};
// 成功批次按序列化后的数据库写批次大小计量。
monitor::CountRecorder storageWriteBatchBytes{"storage.write_batch.bytes"};
// Approximate disk writes: chunk pwrite (including relocation), serialized RocksDB batches, flushes, and compactions.
// 按盘汇合前台写入、搬迁和数据库后台写入，不能当作设备实测值。
monitor::CountRecorder storageDiskWriteBytes{"storage.disk_write.bytes"};
// Logical user payload accepted by successful WRITE updates, including inline chunks.
// 在本地更新成功时累计用户负载，后续复制和提交仍可能失败。
monitor::CountRecorder storageUserWriteBytes{"storage.user_write.bytes"};
// 常规分配组只有实际完成搬迁时才保留耗时样本。
monitor::OperationRecorder compactGroupsRecorder{"storage.compact_groups"};
// 将超大组搬迁耗时与普通组分开观察。
monitor::OperationRecorder compactUltraGroupsRecorder{"storage.compact_ultra_groups"};
// 累计常规组整理期间发出的块文件写字节。
monitor::CountRecorder compactGroupsWriteBytes{"storage.compact_groups.write_bytes"};
// 单列超大组整理的搬迁写入量。
monitor::CountRecorder compactUltraGroupsWriteBytes{"storage.compact_ultra_groups.write_bytes"};

// for chunk engine.
// 记录更新中触发写时复制的次数。
monitor::CountRecorder copy_on_write_times("storage.chunk_engine.copy_on_write_times");
// 量化为保留旧内容而额外读回的字节数。
monitor::CountRecorder copy_on_write_read_bytes("storage.chunk_engine.copy_on_write_read_bytes");
// 统计直接复用校验结果的情况。
monitor::CountRecorder checksum_reuse("storage.chunk_engine.checksum_reuse");
// 统计从分段校验值合成新校验值的次数。
monitor::CountRecorder checksum_combine("storage.chunk_engine.checksum_combine");
// 记录更新中重新计算校验值的次数。
monitor::CountRecorder checksum_recalculate("storage.chunk_engine.checksum_recalculate");
// 统计无需中间拼接缓冲区的追加。
monitor::CountRecorder safe_write_direct_append("storage.chunk_engine.safe_write_direct_append");
// 统计先在缓冲区拼接再写出的追加。
monitor::CountRecorder safe_write_indirect_append("storage.chunk_engine.safe_write_indirect_append");
// 接收引擎预留的安全写截短计数。
monitor::CountRecorder safe_write_truncate_shorten("storage.chunk_engine.safe_write_truncate_shorten");
// 记录通过填零增长有效长度的情况。
monitor::CountRecorder safe_write_truncate_extend("storage.chunk_engine.safe_write_truncate_extend");
// 统计追加时为保留旧尾部而回读的次数。
monitor::CountRecorder safe_write_read_tail_times("storage.chunk_engine.safe_write_read_tail_times");
// 以字节计量尾部回读的额外开销。
monitor::CountRecorder safe_write_read_tail_bytes("storage.chunk_engine.safe_write_read_tail_bytes");
// 累加引擎随本次更新回传的分配次数。
monitor::CountRecorder allocate_times("storage.chunk_engine.allocate_times");
// 文件写次数可能随跨段写入增加，不能直接当作用户请求数。
monitor::CountRecorder pwrite_times("storage.chunk_engine.pwrite_times");
// 按批统计访问时间更新未能直接进入后台队列的情况。
monitor::CountRecorder get_access_timestamp_stall("storage.chunk_engine.get_access_timestamp_stall");
// 仅在更新实际执行分配时记录分配耗时。
monitor::OperationRecorder allocate_chunk("storage.allocate_chunk");
// 记录取得旧块元数据缓存项所花的时间。
monitor::OperationRecorder meta_lock("storage.engine_update.meta_lock");
// 记录取得缓存项后查找旧版本的时间，可能涉及数据库读取。
monitor::OperationRecorder meta_lookup("storage.engine_update.meta_lookup");
// 计量更新过程中读回已有数据的耗时，区别于客户端读请求。
monitor::OperationRecorder read_chunk("storage.engine_update.read");

// 为前台更新、后台搬迁和数据库采样构造一致的磁盘维度。
monitor::TagSet diskMetricTag(uint32_t diskIndex, std::string_view diskModel) {
  // 盘号写入实例标签，型号截取前十六个字节作为附加标签。
  return monitor::instanceTagSet(std::to_string(diskIndex)).newTagSet(monitor::TagKey::kTag, diskModel.substr(0, 16));
}

}  // namespace

// 将外部盘信息转换为本次引擎实例独有的采样标签。
ChunkEngine::RocksDBRecorders::RocksDBRecorders(const chunk_engine::Engine &engine,
                                                uint32_t diskIndex,
                                                std::string_view diskModel,
                                                rocksdb_internal::StatsLevel rocksdbStatsLevel)
    // 委托内部构造函数统一安装回调。
    : RocksDBRecorders(engine,
                       // 盘级总量只依赖盘号和型号，不随记录器重建而拆分。
                       diskMetricTag(diskIndex, diskModel),
                       // 原子递增只需保证编号不重复，无需借此同步引擎状态。
                       nextRocksDBRecorderId.fetch_add(1, std::memory_order_relaxed),
                       rocksdbStatsLevel) {}

// 注册捕获当前对象的采集函数，引擎须一直存活到记录器移除。
ChunkEngine::RocksDBRecorders::RocksDBRecorders(const chunk_engine::Engine &engine,
                                                const monitor::TagSet &diskTag,
                                                uint64_t recorderId,
                                                rocksdb_internal::StatsLevel rocksdbStatsLevel)
    // 借用线程标签保存记录器编号，区分同盘不同次打开的数据库。
    : dbGet("storage.rocksdb.db.get", diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 定位操作与点查共用实例编号，便于对照两类耗时。
      dbSeek("storage.rocksdb.db.seek", diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 块缓存命中按当前数据库实例分组。
      blockCacheHit("storage.rocksdb.block.cache.hit",
                    diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 未命中使用同一组标签，便于同口径比较。
      blockCacheMiss("storage.rocksdb.block.cache.miss",
                     diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 这里统计数据库自身报告的全部写入字节。
      dbWriteBytes("storage.rocksdb.db.write.bytes",
                   diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 数据库写调用计时覆盖同一库的各类写入者。
      dbWrite("storage.rocksdb.db.write", diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 单列预写日志同步，便于分析写调用中的同步开销。
      walSync("storage.rocksdb.wal.file.sync", diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 不可变内存表是当前积压量，清空后仍需报告零。
      immutableMemtables("storage.rocksdb.memtable.immutable.count",
                         diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId)),
                         /*reportZero=*/true),
      // 刷表字节既单独上报，又在回调中计入盘级总量。
      flush("storage.rocksdb.flush.bytes", diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 第零层文件数是即时值，合并后降为零也应可见。
      level0Files("storage.rocksdb.level0.file.count",
                  diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId)),
                  /*reportZero=*/true),
      // 数据库后台合并与块分配组整理分别统计。
      compaction("storage.rocksdb.compaction.bytes",
                 diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId))),
      // 停顿时间允许上报零，是否采集由统计级别决定。
      stallMicros("storage.rocksdb.stall.micros",
                  diskTag.newTagSet(monitor::TagKey::kThread, std::to_string(recorderId)),
                  /*reportZero=*/true),
      // 保存借用引用，采集时再访问引擎。
      engine_(engine) {
  // Each engine's recorders share one process-wide unique ID, including when engines are reopened.
  // The total uses only the disk index and model, without the recorder ID.
  // 采集器调用时才读取自上次采样以来的点查统计。
  dbGet.setLambda([this] {
    // Rust 在基线锁内计算次数与耗时增量，再以当前读数更新基线。
    auto sample = engine_.take_raw_rocksdb_db_get_count_micros();
    // 同一次采样返回次数和总微秒数，避免两个字段跨采样周期。
    return monitor::CountAndMicrosRecorder::Values{
        .count = static_cast<int64_t>(sample.count),
        .micros = static_cast<int64_t>(sample.total_us),
    };
  });
  // 单独读取迭代器定位统计，顺序移动到下一条不计作定位。
  dbSeek.setLambda([this] {
    // 取回同一时间窗内的定位次数和耗时增量。
    auto sample = engine_.take_raw_rocksdb_db_seek_count_micros();
    // 将引擎无符号读数转换为监控接口的有符号字段。
    return monitor::CountAndMicrosRecorder::Values{
        .count = static_cast<int64_t>(sample.count),
        .micros = static_cast<int64_t>(sample.total_us),
    };
  });
  // 采样命中计数的增量，第一次取值覆盖本次打开以来的命中。
  blockCacheHit.setLambda(
      [this]() -> int64_t { return static_cast<int64_t>(engine_.take_raw_rocksdb_block_cache_hit_count()); });
  // 读取缓存未命中增量，操作系统页缓存仍可能满足读取。
  blockCacheMiss.setLambda(
      [this]() -> int64_t { return static_cast<int64_t>(engine_.take_raw_rocksdb_block_cache_miss_count()); });
  // 读取全库写入增量，不能再将其与前台写批次字节直接相加。
  dbWriteBytes.setLambda(
      [this]() -> int64_t { return static_cast<int64_t>(engine_.take_raw_rocksdb_db_write_bytes()); });
  // 注册数据库写调用耗时的采样入口。
  dbWrite.setLambda([this] {
    // 取出包含日志同步时间的整次写调用统计。
    auto sample = engine_.take_raw_rocksdb_db_write_count_micros();
    // 将写次数及总耗时配对交给监控层。
    return monitor::CountAndMicrosRecorder::Values{
        .count = static_cast<int64_t>(sample.count),
        .micros = static_cast<int64_t>(sample.total_us),
    };
  });
  // 采集日志同步自身的直方图，写调用和同步调用次数可以不同。
  walSync.setLambda([this] {
    // 读取上次采样后的同步次数与总微秒数。
    auto sample = engine_.take_raw_rocksdb_wal_sync_count_micros();
    // 保持日志同步独立的计数和耗时口径。
    return monitor::CountAndMicrosRecorder::Values{
        .count = static_cast<int64_t>(sample.count),
        .micros = static_cast<int64_t>(sample.total_us),
    };
  });
  // 直接读取当前不可变内存表数量，无需对前后两次读数作差。
  immutableMemtables.setLambda(
      [this]() -> int64_t { return static_cast<int64_t>(engine_.raw_rocksdb_immutable_memtable_count()); });
  // 按值保留磁盘标签，使稍后执行的回调无需依赖构造参数的寿命。
  flush.setLambda([this, tag = diskTag]() -> int64_t {
    // 读取本周期刷表写出的字节增量。
    auto bytes = engine_.take_raw_rocksdb_flush_write_bytes();
    // 用不带记录器编号的标签累加到对应磁盘。
    storageDiskWriteBytes.addSample(bytes, tag);
    // 同一增量同时作为本引擎的刷表指标返回。
    return bytes;
  });
  // 直接采集当前第零层文件数，保留合并引起的下降。
  level0Files.setLambda([this]() -> int64_t { return static_cast<int64_t>(engine_.raw_rocksdb_level0_file_count()); });
  // 后台合并另有写入来源，也需要按盘归集。
  compaction.setLambda([this, tag = diskTag]() -> int64_t {
    // 取得本次采样间隔内合并写出的字节数。
    auto bytes = engine_.take_raw_rocksdb_compaction_write_bytes();
    // 将合并重写的成本纳入磁盘写入估算。
    storageDiskWriteBytes.addSample(bytes, tag);
    // 让本实例的合并指标复用刚取出的增量，避免再次消费读数。
    return bytes;
  });
  // 按初始统计级别决定是否安装停顿时间回调。
  setRocksdbStatsLevel(rocksdbStatsLevel);
}

// 打开引擎和热更新时复用同一套停顿采集开关。
void ChunkEngine::RocksDBRecorders::setRocksdbStatsLevel(rocksdb_internal::StatsLevel rocksdbStatsLevel) {
  // 全部统计关闭时不再读取停顿计数。
  if (rocksdbStatsLevel == rocksdb_internal::StatsLevel::kDisableAll) {
    // 移除原有采集函数，避免重新配置后继续回调。
    stallMicros.reset();
  } else {
    // 统计启用时按采样周期提取写停顿微秒数。
    stallMicros.setLambda(
        [this]() -> int64_t { return static_cast<int64_t>(engine_.take_raw_rocksdb_stall_micros()); });
  }
}

// 对分配器选出的组执行搬迁，分开记录成功组数和已经发生的写入。
size_t ChunkEngine::compactGroups(const chunk_engine::Engine &engine,
                                  Size maxReservedBytes,
                                  bool ultraGroup,
                                  uint32_t diskIndex,
                                  std::string_view diskModel) {
  // 将本轮整理归到执行搬迁的磁盘。
  auto tag = diskMetricTag(diskIndex, diskModel);

  // 按组类别选择耗时指标，先开始计时再进入引擎。
  auto guard = (ultraGroup ? compactUltraGroupsRecorder : compactGroupsRecorder).record(tag);
  // 引擎按预留字节阈值和组类别选取任务，逐组扫描并尝试移动仍匹配的块。
  auto result = engine.compact_groups(maxReservedBytes, ultraGroup);
  // 只有扫描成功且至少移动一个块的组才贡献完成数。
  if (result.compacted_groups > 0) {
    // 本轮有实际进展才记录成功耗时。
    guard.succ();
  } else {
    // 没有完成组时撤销计时样本，可能是空轮询或扫描失败。
    guard.dismiss();
  }

  // The engine can issue chunk-file writes before a group scan fails.
  // 即使没有组完整结束，扫描中已经发出的写入仍应计量。
  if (result.write_bytes > 0) {
    // 按普通组或超大组累计本轮搬迁写入。
    (ultraGroup ? compactUltraGroupsWriteBytes : compactGroupsWriteBytes).addSample(result.write_bytes, tag);
    // 同一批搬迁字节再归入盘级写入总量。
    storageDiskWriteBytes.addSample(result.write_bytes, tag);
  }
  // 上层据完成组数判断进度，无法仅从零值区分无任务与失败。
  return result.compacted_groups;
}

// 为副本同步读取一个覆盖区间，在写元数据优先于同名已提交记录。
Result<SyncChunkPage> ChunkEngine::querySyncChunkPage(chunk_engine::Engine &engine,
                                                      PrefixId prefixId,
                                                      const SyncChunkBoundary &begin,
                                                      const SyncChunkBoundary &upperBound,
                                                      uint32_t maxCommitted) {
  // 两端必须有效且顺序合法，允许相等形成空页，但已提交条数上限必须为正。
  if (!begin.valid() || !upperBound.valid() || upperBound < begin || maxCommitted == 0) {
    // 拒绝非法游标，避免把参数问题当成引擎读取失败。
    return makeError(StatusCode::kInvalidArg, "invalid sync chunk page range or limit");
  }

  // 逐端转换边界类型，保留首尾哨兵与真实块键的区别。
  auto toRawBoundary = [](const SyncChunkBoundary &boundary) {
    // 为单个边界创建独立的跨语言载体。
    chunk_engine::RawSyncChunkBoundary raw;
    // 只有具体键边界才需要复制标识字节。
    switch (boundary.kind) {
      // 起始哨兵表示该命名空间的扫描起点。
      case SyncChunkBoundaryKind::Start:
        // 用枚举表达起点，无需伪造最小块键。
        raw.kind = chunk_engine::RawSyncChunkBoundaryKind::Start;
        break;
      // 具体边界保存目标内的相对标识。
      case SyncChunkBoundaryKind::ChunkId:
        // 标明 Rust 应按块标识解释后续字节。
        raw.kind = chunk_engine::RawSyncChunkBoundaryKind::ChunkId;
        // 为变长二进制标识一次预留容量。
        raw.chunk_id.reserve(boundary.chunkId.size());
        // 逐字节复制，保留零字节和决定排序的高位标记。
        for (auto byte : boundary.chunkId) {
          // 转为无符号字节以保持原始位模式。
          raw.chunk_id.push_back(static_cast<uint8_t>(byte));
        }
        break;
      // 终止哨兵覆盖命名空间末端。
      case SyncChunkBoundaryKind::End:
        // 直接传递终点种类，不拼入本地前缀。
        raw.kind = chunk_engine::RawSyncChunkBoundaryKind::End;
        break;
    }
    // 返回拥有边界字节的对象，供本次查询使用。
    return raw;
  };
  // 转换本页包含的下界。
  auto rawBegin = toRawBoundary(begin);
  // 单独转换调用方指定的排他上界。
  auto rawUpperBound = toRawBoundary(upperBound);
  // 前缀单独传递，副本之间可以沿用同一组相对边界。
  rust::Slice<const uint8_t> prefix{reinterpret_cast<const uint8_t *>(&prefixId), sizeof(prefixId)};
  std::string error;
  // Rust 在写入表分片锁内复制区间内的候选并建立迭代器，锁外只合并落在本页覆盖范围内的候选。
  auto rawPage = engine.query_raw_sync_chunk_page(prefix, rawBegin, rawUpperBound, maxCommitted, error);
  // 获取视图或遍历失败时不能依赖返回的占位页。
  if (UNLIKELY(!error.empty())) {
    // 把引擎诊断交给同步层，本次没有可推进的覆盖边界。
    return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
  }

  // 构造脱离引擎迭代器和锁的同步页。
  SyncChunkPage page;
  // 以引擎实际覆盖的排他终点续读，不从最后一条记录推算。
  const auto rawEnd = rawPage->covered_end();
  // 根据返回的边界类别恢复协议游标。
  switch (rawEnd.kind) {
    // 空区间可能停在起始哨兵。
    case chunk_engine::RawSyncChunkBoundaryKind::Start:
      // 保留起点身份以便与请求边界比较。
      page.coveredEnd = SyncChunkBoundary::start();
      break;
    // 具体终点本身尚未包含在本页中。
    case chunk_engine::RawSyncChunkBoundaryKind::ChunkId:
      // 复制相对键的完整字节，下一次可直接用作包含式下界。
      page.coveredEnd = SyncChunkBoundary::fromChunkId(
          std::string_view(reinterpret_cast<const char *>(rawEnd.chunk_id.data()), rawEnd.chunk_id.size()));
      break;
    // 命名空间末端不需要具体块标识。
    case chunk_engine::RawSyncChunkBoundaryKind::End:
      // 还原终止哨兵供同步端判断覆盖范围。
      page.coveredEnd = SyncChunkBoundary::end();
      break;
    // 未识别的枚举不能降级成正常结束，否则可能跳过数据。
    default:
      // 返回元数据错误，阻止上层采用不可信的游标。
      return makeError(StorageCode::kChunkMetadataGetError, "invalid sync chunk page boundary from engine");
  }
  // 是否到达请求上界由引擎明确给出，结果数量无法替代此标志。
  page.reachedUpperBound = rawPage->reached_upper_bound();
  // 在写记录可能增加结果数，按实际页长预留容量。
  page.entries.reserve(rawPage->len());
  // 依照引擎合并后的顺序转换每条同步记录。
  for (size_t i = 0; i < rawPage->len(); ++i) {
    // 同步页已剥离前缀，不能再次截去开头字节。
    const auto chunkId = rawPage->chunk_id(i);
    // 取出与当前标识对应的精简同步元数据。
    const auto meta = rawPage->chunk_meta(i);
    // 在结果页中就地构造本条记录。
    auto &entry = page.entries.emplace_back();
    // 按显式长度复制二进制块名。
    entry.chunkId = ChunkId(std::string_view(reinterpret_cast<const char *>(chunkId.data()), chunkId.size()));
    // 当前记录版本始终作为更新进度。
    entry.updateVer = ChunkVer{meta.chunk_ver};
    // 在写项按协议用更新版本减一填充提交版本，未另查旧块，同步写指定的版本可能不连续。
    entry.commitVer = ChunkVer{meta.uncommitted ? meta.chunk_ver - 1 : meta.chunk_ver};
    // 带回链版本，便于副本判断记录所属的复制链状态。
    entry.chainVer = ChainVer{meta.chain_ver};
    // 以 CLEAN 表示在写项，COMMIT 表示已提交项。
    entry.chunkState = meta.uncommitted ? ChunkState::CLEAN : ChunkState::COMMIT;
    // 将引擎整块校验值取反，供同步端按 CRC32C 比较。
    entry.checksum = ChecksumInfo{ChecksumType::CRC32C, ~meta.checksum};
  }
  // 返回本次覆盖范围和条目，下一页会重新取得视图。
  return page;
}

// 为同一目标的一批读任务取得块视图、填充结果并计算读区间，实际数据传输留给后续阶段。
void ChunkEngine::aioPrepareBatchRead(chunk_engine::Engine &engine,
                                      std::span<AioReadJob *> jobs,
                                      PrefixId prefixId,
                                      bool useBufferIO,
                                      bool readUncommitted,
                                      bool updateAccessTsPrimary,
                                      bool updateAccessTsSecondary) {
  // 1. reserve buf capacity.
  // 每个执行线程复用一块拼键空间，请求切片只借用到本次同步查询结束。
  thread_local std::string buf;
  // 从零累计本批所需的键缓冲字节数。
  auto l = 0;
  // 预先计算所有任务的空间上界，包括稍后可能跳过的借用读。
  for (auto job : jobs) {
    // 每个键多留一个分隔字节，前缀长度按与 PrefixId 同宽的 ChainId 计算。
    l += 1 + sizeof(ChainId) + job->readIO().key.chunkId.data().size();
  }
  // 提前扩容，避免追加后续键时使先前交给请求的地址失效。
  buf.reserve(l);
  // 丢弃上批内容并保留已分配的容量。
  buf.clear();

  // 2. init reqs.
  // 线程内复用跨语言请求数组，每一项都要重新绑定本批键。
  thread_local std::vector<chunk_engine::GetReq> reqs;
  // 清掉上一轮的切片和裸指针，强引用已由各自读任务接管。
  reqs.clear();

  // 按任务顺序为需要查表的块构造请求。
  for (auto job : jobs) {
    // 转发读可能已借到待提交块，重新查表可能取到不同版本。
    if (job->state().chunkHolder.has_chunk()) {
      // 保留原持有器，不为这个任务申请新引用。
      continue;
    }

    // 为尚未绑定块的任务增加一个 Rust 请求槽。
    reqs.emplace_back();
    // 仅在本轮使用尾元素引用，下一次扩容可能改变其地址。
    auto &req = reqs.back();

    // 在键前放入分隔字节，该字节不属于传给引擎的块标识。
    buf.push_back(0);
    // 从分隔字节之后记录当前完整键的起点。
    auto offset = buf.size();

    // 从读请求提取目标内原始块标识。
    const auto &key = job->readIO().key;
    // 先写入本批共享的存储前缀，隔离同盘不同目标。
    buf.append((const char *)&prefixId, sizeof(prefixId));
    // 再写入块标识的全部字节，保留编码标记。
    buf.append(key.chunkId.data());

    // 在追加下一键之前截取当前键，切片长度就此固定。
    req.chunk_id = toSlice(buf, offset);
    // 预置空地址，命中后由 Rust 为这个请求单独交出强引用。
    req.chunk_ptr = nullptr;
    // Per-chunk access timestamp flags: merge ReadIO::flags with the request-level FeatureFlags.
    // 将逐项标志展开为位掩码，便于和整批开关组合。
    auto readFlags = static_cast<uint8_t>(job->readIO().flags);
    // 逐项或整批均可请求更新主时间，Rust 按完整键去重，同键只保留一组选项，访问次数至多加一。
    req.update_primary_ts =
        updateAccessTsPrimary || (readFlags & static_cast<uint8_t>(ReadFlags::UPDATE_ACCESS_TS_PRIMARY));
    // 次时间独立启用，单独更新它不会增加访问次数。
    req.update_secondary_ts =
        updateAccessTsSecondary || (readFlags & static_cast<uint8_t>(ReadFlags::UPDATE_ACCESS_TS_SECONDARY));
  }

  // 3. get chunks.
  // 全部已有视图或批次为空时直接进入结果填充，不发起查询。
  if (reqs.empty()) {
    // already has all chunks.
  // 只有请求数与任务数一致时才可用相同下标回填。
  } else if (jobs.size() == reqs.size()) {
    // need query all chunks.
    std::string error;
    // Rust 先更新已提交块的访问统计，再按开关用在写副本覆盖读结果，最后按原请求逐项交出引用。
    auto stalled = engine.get_raw_chunks(toSlice(reqs), readUncommitted, error);
    // 首次非阻塞入队失败即记为阻滞，后续重送即使失败也不算查块出错，查块错误另看 error。
    if (stalled) {
      // 以批为单位计一次后台队列阻滞，不按命中块数重复累计。
      get_access_timestamp_stall.addSample(1);
    }
    // 引擎在批查失败时尚未交出逐项强引用。
    if (!error.empty()) {
      // 将相同的批级错误写入每个任务，后续无需再尝试读块文件。
      for (auto job : jobs) {
        // 让 AIO 或直接返回路径从准备状态取得错误详情。
        job->state().preparedResult = makeError(StorageCode::kChunkMetadataGetError, error);
      }
      // 避免把失败后留下的空指针重新解释为块缺失。
      return;
    }

    // 逐项接管查询结果，同一键重复命中也各有一份独立的强引用。
    for (auto idx = 0ul; idx < jobs.size(); ++idx) {
      // 根据原请求位置找回对应的读任务。
      auto job = jobs[idx];
      // 读取 Rust 回填的地址，直到转交持有器前由本轮负责接收。
      auto chunk = reqs[idx].chunk_ptr;

      // 批查成功后单个空地址仅表示该块未找到。
      if (chunk == nullptr) {
        // 记录逐项缺失，允许同批的其他块继续读取。
        job->state().preparedResult = makeError(StorageCode::kChunkMetadataNotFound);
        // 没有强引用可接管，继续检查下一项。
        continue;
      }

      // 将块绑定到任务状态，使后续异步读能继续访问同一版本。
      auto &state = job->state();
      // 同时保存引擎地址，任务释放时据此归还 Rust 强引用。
      state.chunkHolder.set(&engine, chunk);
      // 这里只确认查表成功，后续分片校验仍可能改写准备结果。
      job->state().preparedResult = Void{};
    }
  // 普通批读全部查表，转发补读单独传一个任务，混入部分已有视图的任务会破坏下标对应关系。
  } else {
    XLOGF(DFATAL, "invalid aioPrepareBatchRead");
    // 若诊断日志后继续执行，则对整批标记准备失败。
    for (auto job : jobs) {
      // 不能把其他任务查到的块误交给本任务。
      job->state().preparedResult = makeError(StorageCode::kChunkMetadataGetError);
    }
    // 终止当前批次，避免继续访问未绑定的块。
    return;
  }

  // 对查表命中和预先借用的块统一计算读取参数。
  for (auto &job : jobs) {
    // 结果对象保存随读响应返回的版本、长度和访问统计。
    auto &result = job->result();
    // 任务状态另存实际读取和校验所需的中间值。
    auto &state = job->state();
    // 取临时视图，持有器继续维持原有所有权关系。
    auto chunk = state.chunkHolder.chunk();
    // 未命中任务没有元数据可解引用。
    if (chunk == nullptr) {
      // 保留缺失错误供逐项结果消费。
      job->state().preparedResult = makeError(StorageCode::kChunkMetadataNotFound);
      // 跳过长度计算和后续文件读取准备。
      continue;
    }

    // 读取所选版本的定长字段，避免再次查表看到别的版本。
    auto &meta = chunk->raw_meta();
    // 标签借自该块，写入响应时需要复制。
    auto etag = chunk->raw_etag();
    // 仅在允许读取未提交数据且实际选中在写版本时区分两种进度。
    if (readUncommitted && chunk->uncommitted()) {
      // 在写版本可读，提交版本仍按前一版报告。
      result.commitVer = ChunkVer{meta.chunk_ver - 1};
    } else {
      // 转发补读默认也走此分支，借来的候选按自身版本填报，不能据此判断本地已提交。
      result.commitVer = ChunkVer{meta.chunk_ver};
    }
    // 更新版本始终反映这次取到的数据版本。
    result.updateVer = ChunkVer{meta.chunk_ver};
    // 附上所读元数据携带的复制链版本。
    result.commitChainVer = ChainVer{meta.chain_ver};
    // 拷贝标签，响应不必延长底层切片的寿命。
    result.etag.assign(etag.begin(), etag.end());
    // 返回整块逻辑长度，局部读取也能知道块尾位置。
    result.chunkTotalLen = meta.len;
    // 将最后更新时间从引擎微秒数还原为协议时间。
    result.timestamp = UtcTime::fromMicroseconds(meta.timestamp);
    // 返回所选视图中的访问计数。
    result.accessCount = chunk->raw_access_count();
    // 保留主、次访问时间共同组成的编码值。
    result.accessTimestamp = AccessTimestamp{chunk->raw_access_timestamp()};
    // 在任务状态缓存逻辑块尾，用于裁剪请求范围。
    state.chunkLen = meta.len;
    // 将整块校验值转换为读取完成后可比较的 CRC32C。
    state.chunkChecksum = ChecksumInfo{ChecksumType::CRC32C, ~meta.checksum};

    // 空表表示没有分片校验，非空表必须覆盖直到逻辑块尾的所有分片。
    if (!chunk->raw_fragment_checksums().empty() && meta.len > chunk->raw_fragment_checksums().size() * kFragmentSize) {
      // 校验表过短属于元数据异常，不能让后续按片校验越界。
      job->state().preparedResult = makeError(StorageCode::kChunkMetadataGetError, "invalid fragment checksums");
      // 跳过该项的读区间计算，其他块仍可继续准备。
      continue;
    }

    // 返回长度裁到块尾，启用分片核验且有校验表时按 64 KiB 补读，否则按 4 KiB 对齐。
    job->updateReadLength();
    // 保存此次读的描述符选择，后续按段取普通或直接读文件描述符。
    state.useBufferIO = useBufferIO;
  }
}

// 把一次本地更新送入 Rust，返回阶段结果并将待提交对象留在提交上下文中。
Result<uint32_t> ChunkEngine::update(chunk_engine::Engine &engine,
                                     UpdateJob &job,
                                     PrefixId prefixId,
                                     const Config &config) {
  // 1. prepare.
  // 读取任务中的操作类型、块内范围和条件写参数。
  const auto &updateIO = job.updateIO();
  // 此标识仍是目标内后缀，查表前需要拼接前缀。
  const auto &chunkId = updateIO.key.chunkId;
  // 更新选项决定是否使用副本同步语义。
  const auto &options = job.options();
  // 从任务状态借用已准备好的数据缓冲区和诊断字段。
  const auto &state = job.state();
  // 先填充版本等响应字段，长度或错误由 StorageTarget 调用 setResult 后发布。
  auto &result = job.result();

  // 用目标写标签归集本次操作各阶段的指标。
  const auto &tag = job.target()->writeTag();
  // 写入、删除分别计时，截短和扩展归到同一类长度调整。
  auto recordGuard = updateIO.isWrite()    ? storageUpdateRecorder.record(tag)
                     : updateIO.isRemove() ? storageRemoveRecorder.record(tag)
                                           : storageTruncateRecorder.record(tag);

  // 在栈上保存完整键的字符串对象，供同步桥接调用借用。
  std::string key;
  // 一次预留目标前缀和块名的总长度。
  key.reserve(sizeof(prefixId) + chunkId.data().size());
  // 选定同盘引擎内的命名空间。
  key.append((const char *)&prefixId, sizeof(prefixId));
  // 追加原始块名字节以定位待更新记录。
  key.append(chunkId.data());

  // 2. start update.
  // 零初始化请求和输出计数，普通写默认不带特殊操作标志。
  chunk_engine::UpdateReq req{};
  // 截断请求用目标长度调整块尾，没有写入负载。
  if (updateIO.isTruncate()) {
    // 允许引擎按目标位置缩短或补零增长。
    req.is_truncate = true;
  // 删除保留独立标志，最终移除元数据要等提交。
  } else if (updateIO.isRemove()) {
    // 已存在时引擎保留旧内容供提交前使用，缺失时构造占位删除。
    req.is_remove = true;
  // 扩展共用长度调整路径，但不能截掉已有尾部。
  } else if (updateIO.isExtend()) {
    // 先声明这是无负载的长度调整。
    req.is_truncate = true;
    // 再限制为只增长，目标较小时保留已有长度。
    req.is_extend = true;
  }
  // 同步写采用传入版本并要求从零偏移开始，普通写需检查版本连续性。
  req.is_syncing = options.isSyncing;
  // 普通更新传零时递增旧版本，显式版本须连续，删除缺失块且指定非零版本时以该版本减一为基线。
  req.update_ver = updateIO.updateVer;
  // 同步取指定提交链版本，普通更新取请求键的链版本，两者都不能低于已有块的链版本。
  req.chain_ver = job.commitChainVer();
  // 截断和扩展没有待核验的用户负载。
  if (req.is_truncate) {
    // 以零初始化长度调整的输入校验字段。
    req.checksum = 0;
  // 对携带 CRC32C 的写请求使用调用方给定的期望值。
  } else if (updateIO.checksum.type == ChecksumType::CRC32C) {
    // 取反转换到引擎校验表示，输出时再反向转换。
    req.checksum = ~updateIO.checksum.value;
  // 有数据地址但没有可直接使用的 CRC32C 时才设置自动计算标志。
  } else if (state.data) {
    // Rust 对非空负载计算输入校验值。
    req.without_checksum = true;
  }
  // 普通写需要独立传递负载长度和块内起点。
  if (updateIO.isWrite()) {
    // 明确从借用地址读取多少字节。
    req.length = updateIO.length;
    // 以块首为基准定位本次写入区间。
    req.offset = updateIO.offset;
  } else {
    // 非写操作不从数据指针构造有效负载。
    req.length = 0;
    // 复用偏移字段传入长度调整的目标块尾。
    req.offset = updateIO.length;
  }
  // 将缓冲地址编码为整数交给 Rust，任务须保证调用期间数据可读。
  req.data = reinterpret_cast<uint64_t>(state.data);
  // 保存最后一次更新的请求号，供后续核对操作身份。
  req.last_request_id = job.requestCtx().tag.requestId;
  // 借用客户端 UUID 的二进制表示，按两个八字节字段传递。
  auto clientId = job.requestCtx().tag.clientId.uuid.asStringView();
  // 复制起始八字节，与查询时恢复 UUID 的低半部对应。
  req.last_client_low = *(const uint64_t *)clientId.data();
  // 后八字节进入高半部，和请求号共同标识更新来源。
  req.last_client_high = *(const uint64_t *)(clientId.data() + 8);
  // 非同步写携带非空期望标签时须和旧标签匹配，缺失创建另有开关。
  req.expected_tag = toSlice(updateIO.expectedTag);
  // 借用新标签，留空时引擎以校验值的小端字节生成默认标签。
  req.desired_tag = toSlice(updateIO.desiredTag);
  // 普通更新发现已有块时可按此标志拒绝覆盖。
  req.fail_if_exists = uint8_t(updateIO.flags) & uint8_t(UpdateFlags::FailIfExists);
  // 内联写只能从零偏移写入非空内容，普通写要把已有内联块换成外部块还须指定 PutChunk。
  req.inline_chunk = uint8_t(updateIO.flags) & uint8_t(UpdateFlags::InlineChunk);
  // 整块替换无需保留本次负载以外的旧字节。
  req.is_put = uint8_t(updateIO.flags) & uint8_t(UpdateFlags::PutChunk);
  // 仅在块缺失时允许绕过标签不匹配，已有块仍须通过比较。
  req.tag_match_or_create = uint8_t(updateIO.flags) & uint8_t(UpdateFlags::TagMatchOrCreate);
  // 选择更新期间读旧数据和写新数据所用的文件描述符类型。
  req.use_normal_fd = config.use_buffer_io_for_write();
  // 全局或本次请求任一启用精确尺寸，即优先采用精确分配策略。
  req.exact_chunk_size = config.exact_chunk_size() || (uint8_t(updateIO.flags) & uint8_t(UpdateFlags::ExactChunkSize));
  // 常规布局追加超过容量时，关闭优化会触发写时复制，容量内追加仍可能复用原位置。
  req.disable_append_optimization = !config.enable_append_optimization();
  // 选用 64 KiB 分段布局时可复用未改动段，精确分配优先于该开关。
  req.use_64kib_extents = config.use_64kib_extents();
  // 普通更新的非零上限同时约束主次访问时间，任一超限都会拒绝更新。
  req.max_access_timestamp = updateIO.maxAccessTimestamp;
  // 高低 32 位分别是主、次访问时间的纪元秒数，非删除更新在整字段为零时取当前秒，再逐项与旧值取大。
  req.access_timestamp = updateIO.accessTimestamp.raw();

  std::string error{};
  // Rust 取缓存项锁读取旧版本后释放该锁，再校验条件并生成独占写对象，尚未提交。
  auto chunk = engine.update_raw_chunk(toSlice(key), req, error);
  // 在错误早退前保留校验失败的位置，供上层区分输入异常和旧数据损坏。
  switch (req.out_checksum_mismatch_source) {
    // 输入负载校验失败时标明问题来自本次写入。
    case static_cast<uint8_t>(UpdateChecksumMismatchSource::IncomingWrite):
      // 供 StorageTarget 将事件归为写入校验失败。
      job.state().checksumMismatchSource = UpdateChecksumMismatchSource::IncomingWrite;
      break;
    // 写时复制等操作读回旧内容时也可能发现校验不符。
    case static_cast<uint8_t>(UpdateChecksumMismatchSource::StoredDataRead):
      // 记录存量数据来源，供上层选择读校验事件和磁盘处置策略。
      job.state().checksumMismatchSource = UpdateChecksumMismatchSource::StoredDataRead;
      break;
    // 无明确来源时不将错误推断为已有数据损坏。
    default:
      // 保持未知分类，避免误用校验详情。
      job.state().checksumMismatchSource = UpdateChecksumMismatchSource::Unknown;
      break;
  }
  // 只有引擎报告了具体校验来源，期望值和实测值才作为诊断对使用。
  if (job.state().checksumMismatchSource != UpdateChecksumMismatchSource::Unknown) {
    // 将期望值恢复为对外展示的 CRC32C。
    job.state().checksumMismatchExpected = ChecksumInfo{ChecksumType::CRC32C, ~req.out_checksum_mismatch_expected};
    // 用相同变换恢复实测值，便于事件中直接对比。
    job.state().checksumMismatchActual = ChecksumInfo{ChecksumType::CRC32C, ~req.out_checksum_mismatch_actual};
  }
  // 文件读写错误另有来源标志，与数据校验失败独立。
  switch (req.out_io_error_source) {
    // 引擎以写入作为分配和数据修改阶段的默认来源。
    case static_cast<uint8_t>(UpdateIoErrorSource::Write):
      // 保留默认方向，后续还须结合错误码判断是否真的失败。
      job.state().ioErrorSource = UpdateIoErrorSource::Write;
      break;
    // 读取存量数据出错时由底层读路径覆盖默认方向。
    case static_cast<uint8_t>(UpdateIoErrorSource::StoredDataRead):
      // 记住读失败来源，稍后修正通用写失败码。
      job.state().ioErrorSource = UpdateIoErrorSource::StoredDataRead;
      break;
    // 未知来源没有足够依据重分类读写错误。
    default:
      // 遇到无法识别的编号时保留未知状态。
      job.state().ioErrorSource = UpdateIoErrorSource::Unknown;
      break;
  }
  // 成功时输出字段装的是新版本，错误路径可能仍保留旧值或初值。
  result.updateVer = ChunkVer{req.out_commit_ver};
  // 这里直接减一，错误时输出可能仍为零，同步写也可跳版，不能据此还原旧块版本。
  result.commitVer = ChunkVer{req.out_commit_ver - 1};
  // 带回引擎当前输出的链版本，供转发和错误处理使用。
  result.commitChainVer = ChainVer{req.out_chain_ver};
  // 删除缺失块时没有旧内容可提供校验值。
  if (req.is_remove && req.out_non_existent) {
    // 显式标记无校验，避免把占位删除解释成空数据校验。
    result.checksum = ChecksumInfo{ChecksumType::NONE, 0};
  } else {
    // 其余情况将引擎返回的整块校验值取反后填入结果。
    result.checksum = ChecksumInfo{ChecksumType::CRC32C, ~req.out_checksum};
  }

  // 错误文本非空时没有可接管的写对象，先处理错误再解引用。
  if (UNLIKELY(!error.empty())) {
    // handleUpdate 按整批结果判断能否接受已提交的重放，遇到版本缺口则标记整批失败，桥接层不重试。
    auto errorCode = req.out_error_code;
    // 通用 I/O 错误先映射为写失败，只有明确来自旧数据读取才改判。
    if (errorCode == StorageCode::kChunkWriteFailed &&
        job.state().ioErrorSource == UpdateIoErrorSource::StoredDataRead) {
      // 让上层按块读失败处置，保留错误实际发生的方向。
      errorCode = StorageCode::kChunkReadFailed;
    }
    // 条件标签失败需继续区分目标不存在和已有标签不同。
    if (errorCode == StorageCode::kChunkETagMismatch) {
      // 缺失键未获准按创建处理时，对外报告块不存在。
      if (req.out_non_existent) {
        // 监控使用与调用方收到的相同错误码。
        recordGuard.reportWithCode(StorageCode::kChunkMetadataNotFound);
        // 提前返回缺失，不携带不存在的旧标签。
        return makeError(StorageCode::kChunkMetadataNotFound);
      }
    }
    // 其他失败仍复制引擎回传的标签，使条件写调用方可核对旧值。
    result.etag.assign((const char *)req.out_etag.data(), req.out_etag.size());
    // 将重分类后的最终错误记入当前操作指标。
    recordGuard.reportWithCode(errorCode);
    // 连同诊断文本返回，StorageTarget 会写入任务结果并唤醒等待者。
    return makeError(errorCode, std::move(error));
  }

  // 成功路径从新写对象读取最终标签，可能由引擎生成。
  auto etag = chunk->raw_etag();
  // 在移交写对象前复制响应需要的标签。
  result.etag.assign(etag.begin(), etag.end());
  // 使用更新后元数据的时间，避免以返回时刻替代。
  result.timestamp = UtcTime::fromMicroseconds(chunk->raw_meta().timestamp);
  // 保存本次更新后的访问次数。
  result.accessCount = chunk->raw_access_count();
  // 返回新版本携带的主次访问时间。
  result.accessTimestamp = AccessTimestamp{chunk->raw_access_timestamp()};
  // 提交上下文保留候选供暂存和转发重试使用，后继拒绝时是否显式丢弃由 shouldDiscardWrites 决定。
  job.chunkHolder().set(&engine, chunk);

  // report metrics.
  // 只有数据写入参与负载大小分布，长度调整和删除不参与。
  if (updateIO.isWrite()) {
    // 内联写的数据随元数据保存，单列其请求大小。
    if (req.inline_chunk) {
      // 记录本次内联负载的字节数。
      storageBatchUpdateInlineSizeDist.addSample(req.length, tag);
    } else {
      // 普通写按传入长度计量，不包含写时复制的旧内容。
      storageBatchUpdateSizeDist.addSample(req.length, tag);
    }
  }
  // 汇总本次写时复制次数，用于判断更新有无走重写路径。
  copy_on_write_times.addSample(req.copy_on_write_times, tag);
  // 单列为复制旧数据产生的读流量。
  copy_on_write_read_bytes.addSample(req.copy_on_write_read_bytes, tag);
  // 累计无需重新计算即可使用原校验值的情况。
  checksum_reuse.addSample(req.checksum_reuse, tag);
  // 累计由多个区间合成校验值的次数。
  checksum_combine.addSample(req.checksum_combine, tag);
  // 记下需要重新扫描数据计算校验的次数。
  checksum_recalculate.addSample(req.checksum_recalculate, tag);
  // 对齐追加可直接组合数据和零填充并写出。
  safe_write_direct_append.addSample(req.safe_write_direct_append, tag);
  // 未对齐追加等情况需经临时缓冲区拼接。
  safe_write_indirect_append.addSample(req.safe_write_indirect_append, tag);
  // 按引擎回填的缩短计数上报，不从请求类型自行推断。
  safe_write_truncate_shorten.addSample(req.safe_write_truncate_shorten, tag);
  // 汇总补零扩展路径的触发次数。
  safe_write_truncate_extend.addSample(req.safe_write_truncate_extend, tag);
  // 记录追加过程中读取旧尾部的次数。
  safe_write_read_tail_times.addSample(req.safe_write_read_tail_times, tag);
  // 记录为保留未对齐尾部而读取的字节。
  safe_write_read_tail_bytes.addSample(req.safe_write_read_tail_bytes, tag);
  // 以引擎实际回填值区分新分配和复用已有空间。
  allocate_times.addSample(req.allocate_times, tag);
  // 累计块文件写操作数，跨多个物理段可能贡献多次。
  pwrite_times.addSample(req.pwrite_times, tag);

  // 仅在确实获取过元数据缓存项时记录锁等待样本。
  if (req.meta_lock_times != 0) {
    // 使用引擎测得的微秒耗时，不含随后旧版本查询的时间。
    meta_lock.recordLatency(std::chrono::microseconds(req.meta_lock_latency), tag);
  }
  // 没有执行旧块查找时省去该阶段的延迟样本。
  if (req.meta_lookup_times != 0) {
    // 记录缓存项内查找旧版本的累计微秒数。
    meta_lookup.recordLatency(std::chrono::microseconds(req.meta_lookup_latency), tag);
  }
  // 只有更新过程实际读过块数据时才统计回读耗时。
  if (req.pread_times != 0) {
    // 每次更新以回读累计时间记一个样本。
    read_chunk.recordLatency(std::chrono::microseconds(req.pread_latency), tag);
  }
  // 文件写估算仅取非内联写入的请求字节，截断补零等开销不在其中。
  auto length = updateIO.isWrite() && !req.inline_chunk ? req.length : 0;
  // 引擎确实执行过文件写时才发布这组指标。
  if (req.pwrite_times != 0) {
    // 按负载估计文件写入量，不能反推出底层对齐写长度。
    storageWriteBytes.addSample(length, tag);
    // 将多次文件写的总微秒数作为本次更新的耗时样本。
    storageWriteRecord.recordLatency(std::chrono::microseconds(req.pwrite_latency), tag);
    // 同一估算并入磁盘总量，另有后台写入在各自回调中累计。
    storageDiskWriteBytes.addSample(length, tag);
  }
  // 复用原空间且未分配时不产生零时延样本。
  if (req.allocate_times != 0) {
    // 按引擎的分配耗时记录本次操作。
    allocate_chunk.recordLatency(std::chrono::microseconds(req.allocate_latency), tag);
  }

  // 本地更新阶段至此成功，后续持久化和提交另行计时。
  recordGuard.succ();
  // 非空用户写都计入逻辑流量，内联写也在此列。
  if (updateIO.isWrite() && req.length != 0) {
    // 按输入长度计量，不重复计入复制旧数据的字节。
    storageUserWriteBytes.addSample(req.length, tag);
  }
  // 长度调整要向上层报告实际块长，尤其是扩展目标小于现有长度时。
  if (updateIO.isTruncate() || updateIO.isExtend()) {
    // 从已接管的写对象取得调整后的有效长度。
    return chunk->raw_meta().len;
  }
  // 其他操作沿用原请求长度，StorageTarget 随后填入 lengthInfo 并通知等待者。
  return updateIO.length;
}

// 合并同盘队列的持久化和提交任务，先按操作构造结果链，再依据批次结果统一确认。
void ChunkEngine::batchPersistAndCommit(chunk_engine::Engine &engine, std::span<UpdateJob *> jobs, bool sync) {
  // 空批次没有首个目标，提供本地空标签供指标引用。
  const monitor::TagSet emptyTag;
  // UpdateWorker 按盘聚合任务，非空批次使用首个目标的写标签。
  const auto &tag = jobs.empty() ? emptyTag : jobs.front()->target()->writeTag();
  // 从组装请求到处理引擎返回值都计入批次耗时。
  auto recordGuard = storageBatchCommitRecorder.record(tag);
  // 统计队列任务数量，与操作链长度和数据库写条数分开。
  storageBatchCommitSizeDist.addSample(jobs.size(), tag);

  // 持久化数组存放借用地址，所有权仍归各自提交上下文。
  std::vector<chunk_engine::WritingChunk *> persistReqs;
  // 提交数组收集已从上下文取出的写对象，随后统一交给 Rust。
  std::vector<chunk_engine::WritingChunk *> commitReqs;

  // 同一磁盘的一批任务可处于不同元数据阶段，逐个判断归属。
  for (auto job : jobs) {
    // 持久化只写待提交记录，提交则发布新版本或删除旧版本。
    const bool persist = job->metadataOp() == UpdateJob::MetadataOp::Persist;
    // 每个任务单独维护结果链尾，防止不同请求的响应串联。
    IOResult *resultTail = nullptr;
    // 一个任务可含多个操作，读锁项也必须占据对应的响应位置。
    LIST_FOREACH(item, job->commitCtx()) {
      // 每个操作从独立的空结果开始，避免上一项字段残留。
      IOResult result{};
      // 先用零占位，批次失败会替换整条结果链，提交成功后 handleUpdate 逐项补回更新长度和校验值。
      result.lengthInfo = 0;
      // 持久化路径要保留原写对象供可靠转发和后续提交。
      if (persist) {
        // 读锁没有待写入日志的块对象。
        if (!item->isReadLock) {
          // 收集借用指针，Rust 只在本次调用期间以共享引用读取。
          persistReqs.push_back(item->chunk.writing_chunk());
        }
      } else {
        // 同步任务用指定链版本，普通提交共用上下文链首的提交链版本，读锁结果也填此值。
        result.commitChainVer = job->commitChainVer();
        // 仅变更项能交出写对象，不能对读锁执行解引用。
        if (!item->isReadLock) {
          // Persist borrows a writing chunk. Commit transfers ownership to Rust.
          // 先解除持有器的释放责任，之后即使提交报错也不能再次取用。
          auto *chunk = item->chunk.releaseWritingChunk();
          // 将最终链版本写入待提交对象，使存储记录与响应一致。
          chunk->set_chain_ver(result.commitChainVer);
          // 预填成功提交后的版本，此时数据库写批次还没有执行。
          result.updateVer = result.commitVer = ChunkVer{chunk->raw_meta().chunk_ver};
          // 写对象即将移交，先借用其标签。
          auto etag = chunk->raw_etag();
          // 复制标签到结果中，避免 Rust 消费对象后留下悬空切片。
          result.etag.assign(etag.begin(), etag.end());
          // 带回提交对象的整块长度，区别于阶段返回的零字节数。
          result.chunkTotalLen = chunk->raw_meta().len;
          // 复制更新时记录的时间，不以本轮合批时间代替。
          result.timestamp = UtcTime::fromMicroseconds(chunk->raw_meta().timestamp);
          // 预填该版本对应的访问计数。
          result.accessCount = chunk->raw_access_count();
          // 将打包的主次访问时间保存到操作结果。
          result.accessTimestamp = AccessTimestamp{chunk->raw_access_timestamp()};
          // 将写对象加入消费列表，跨语言调用后不再解引用该地址。
          commitReqs.push_back(chunk);
        }
      }
      // 无论有无写对象都按输入顺序追加一项，供上层按位置合并结果。
      list_concat(job->result(), resultTail, std::move(result));
    }
  }

  // 引擎仅回传一份批级错误，无法在这里按块定位失败。
  std::string error;
  // 预置零统计，只有读锁的批次不会调用引擎填充指标。
  hf3fs::chunk_engine::RocksDBMetrics metrics{};
  // 两种数组都为空时跳过数据库写入，保留已构造的读锁结果。
  if (!persistReqs.empty() || !commitReqs.empty()) {
    // Rust 拒绝重复提交键，按键序持有缓存项锁直至写库并发布缓存，再登记持久化项。
    engine.persist_and_commit_raw_chunks(
        // 持久化指针只借用，失败后仍由提交上下文管理。
        rust::Slice<const chunk_engine::WritingChunk *const>{persistReqs.data(), persistReqs.size()},
        // Rust 入口先用 Box 收回全部提交对象，即使随后拒绝重复键，也不能用原指针重试。
        rust::Slice<chunk_engine::WritingChunk *const>{commitReqs.data(), commitReqs.size()},
        // sync 只选择 RocksDB 写批次的同步选项，外部块在更新阶段写文件，内联内容随元数据写入。
        sync,
        metrics,
        error);
  }

  // 若暂存时碰到同键且未中止的在写项，写库和提交组发布已完成，先前登记的暂存项也不会回滚。
  if (UNLIKELY(!error.empty())) {
    // 批级错误覆盖每个任务，包括同批中只有读锁的任务。
    for (auto job : jobs) {
      // 按原操作链重建等长错误链，替换前面预填的成功结果。
      job->result() = list_make_error(job->commitCtx(), makeError(StorageCode::kChunkMetadataSetError, error));
    }
    // 监控与任务使用一致的元数据写入失败码。
    recordGuard.reportWithCode(StorageCode::kChunkMetadataSetError);
  } else {
    // 成功路径记录数据库操作条数，纯读锁批次保持零。
    storageBatchCommitWriteBatchSizeDist.addSample(metrics.write_batch_len, tag);
    // 累加序列化写批次的字节数。
    storageWriteBatchBytes.addSample(metrics.write_batch_bytes, tag);
    // 将这份前台写入估算加入盘级总量。
    storageDiskWriteBytes.addSample(metrics.write_batch_bytes, tag);
    // 记录提交验证、按序取锁与构造元数据写操作的耗时。
    storageBatchCommitPrepareRecorder.recordLatency(std::chrono::microseconds(metrics.commit_prepare_latency), tag);
    // 记录追加持久化日志等准备工作的耗时。
    storageBatchCommitPersistPrepareRecorder.recordLatency(std::chrono::microseconds(metrics.persist_prepare_latency),
                                                           tag);
    // 计量执行数据库写入的微秒数，受同步策略影响。
    storageBatchCommitRocksDBRecorder.recordLatency(std::chrono::microseconds(metrics.update_latency), tag);
    // 计量写库后发布新位置及更新或移除缓存项的耗时。
    storageBatchCommitFinishRecorder.recordLatency(std::chrono::microseconds(metrics.commit_finish_latency), tag);
    // 计量登记在写项的耗时，供后续未提交读和恢复使用。
    storageBatchCommitPersistFinishRecorder.recordLatency(std::chrono::microseconds(metrics.persist_finish_latency),
                                                          tag);
    // 结束批次计时，函数返回后由 StorageTarget 逐个唤醒等待任务。
    recordGuard.succ();
  }
}

// 同一目标的多个区间共用一个快照，每个输入区间对应一行结果。
Result<std::vector<std::vector<std::pair<ChunkId, ChunkMetadata>>>> ChunkEngine::batchQueryChunks(
    chunk_engine::Engine &engine,
    const std::vector<ChunkIdRange> &chunkIdRanges,
    PrefixId prefixId) {
  // 先逐个检查所有区间，避免部分合法请求已执行后才发现非法边界。
  for (const auto &chunkIdRange : chunkIdRanges) {
    // 任一区间违反编码规则就直接返回参数错误。
    RETURN_ON_ERROR(validateChunkIdRangeEncoding(chunkIdRange));
  }

  // 当前线程复用一块连续空间，保存所有范围的两端完整键。
  thread_local std::string buf;
  // 从零累计上下界占用的总空间。
  auto l = 0;
  // 即使区间为空也需要保留本行的两个切片。
  for (auto &chunkIdRange : chunkIdRanges) {
    // 下界包含分隔字节、定长目标前缀及变长起始标识。
    l += 1 + sizeof(ChainId) + chunkIdRange.begin.data().size();
    // 上界按自己的标识长度单独计入，不能假定两端等长。
    l += 1 + sizeof(ChainId) + chunkIdRange.end.data().size();
  }
  // 预留全部键空间，后续追加时已有切片地址须保持有效。
  buf.reserve(l);
  // 保留缓冲容量，从首字节开始构造本批的键。
  buf.clear();

  // 线程内复用请求描述符数组，键内容由上面的字符串承载。
  thread_local std::vector<chunk_engine::BatchQueryRange> reqs;
  // 清除前一批的范围和失效切片。
  reqs.clear();

  // 依次构造查询行，保持返回行和输入位置一一对应。
  for (auto &chunkIdRange : chunkIdRanges) {
    // 每个范围都占一行，不能提前滤掉零额度请求。
    reqs.emplace_back();
    // 当前行在追加下一项之前完成填充。
    auto &req = reqs.back();
    // 各行独立限制数量，零值表示该行没有结果。
    req.max_count = chunkIdRange.maxNumChunkIdsToProcess;

    // 下界前写一个不参与比较的分隔字节。
    buf.push_back(0);
    // 记下本行下界切片的起点。
    auto offset = buf.size();
    // 用同一前缀把相对下界映射到目标命名空间。
    buf.append((const char *)&prefixId, sizeof(prefixId));
    // 拼入可被结果包含的起始标识。
    buf.append(chunkIdRange.begin.data());
    // 在写入上界前固定下界长度，防止混入后续键。
    req.begin = toSlice(buf, offset);

    // 为上界另起一段，分隔字节留在切片外。
    buf.push_back(0);
    // 更新偏移以跳过前一键及分隔字节。
    offset = buf.size();
    // 将排他上界限制在同一目标。
    buf.append((const char *)&prefixId, sizeof(prefixId));
    // 追加决定范围结束或单点匹配的标识。
    buf.append(chunkIdRange.end.data());
    // 截取独立的上界切片，后续范围的字节不会计入。
    req.end = toSlice(buf, offset);
  }

  std::string error;
  // 在一次调用中借用所有范围，Rust 在同一快照中处理单点与扫描。
  auto chunks = engine.batch_query_raw_chunks(toConstSlice(reqs), error);
  // 任一查询失败都不交付部分行。
  if (!error.empty()) {
    // 以元数据读取失败返回底层诊断。
    return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
  }

  // 外层按请求分行，内层保留该范围中的扫描顺序。
  std::vector<std::vector<std::pair<ChunkId, ChunkMetadata>>> results;
  // 行数包括没有命中的请求，不能用命中块数代替。
  auto rows = chunks->range_count();
  // 逐行转换，重复或交叠范围也分别保留自己的结果。
  for (auto r = 0ul; r < rows; ++r) {
    // 每行按实际返回条数分配空间。
    auto len = chunks->range_len(r);
    // 为本行创建独立结果，即使长度为零也会追加。
    std::vector<std::pair<ChunkId, ChunkMetadata>> out;
    // 避免复制元数据时因容量增长反复搬移元素。
    out.reserve(len);
    // 同时使用行号和行内下标定位各个字段。
    for (size_t i = 0; i < len; ++i) {
      // 从当前行读取带前缀的完整键。
      auto chunkId = chunks->chunk_id(r, i);
      // 借用同一条记录的定长元数据。
      auto &in = chunks->chunk_meta(r, i);
      // 取得条件更新需要的标签切片。
      auto etag = chunks->chunk_etag(r, i);
      // 取得随元数据保存的内联负载切片。
      auto inlineData = chunks->chunk_inline_data(r, i);
      // 在行尾为这对块名和元数据预留落点。
      out.emplace_back();
      // 以与目标前缀同宽的 ChainId 跳过命名空间，保留二进制后缀。
      out.back().first =
          ChunkId(std::string_view{(const char *)chunkId.data() + sizeof(ChainId), chunkId.length() - sizeof(ChainId)});
      // 用实际容量和原始字段还原已提交块信息。
      copyMeta(in, chunks->chunk_capacity(r, i), out.back().second);
      // 复制标签，使行结果能在 Rust 容器释放后继续使用。
      out.back().second.etag.assign(etag.begin(), etag.end());
      // 同样复制内联内容，避免留下借用地址。
      out.back().second.inlineData.assign(inlineData.begin(), inlineData.end());
      // 补入该快照合并出的访问时间。
      out.back().second.accessTimestamp = chunks->chunk_access_timestamp(r, i);
      // 带回相同快照下的访问次数。
      out.back().second.accessCount = chunks->chunk_access_count(r, i);
    }
    // 把整行移交外层向量，空行也占原来的请求位置。
    results.push_back(std::move(out));
  }
  // 返回所有行，线程缓冲区可由下一批查询重新使用。
  return results;
}

// 跨目标归并各自快照中的已提交块，保留来源并共享一个数量上限。
Result<std::vector<ChunkEngine::MergeQueryChunk>> ChunkEngine::mergeQueryChunks(
    std::span<const MergeQuerySource> sources,
    const ChunkIdRange &chunkIdRange) {
  // 两端必须是非空有序标识，旧编码区间无法参加这种升序归并。
  RETURN_ON_ERROR(validateMergeQueryChunkRange(chunkIdRange));

  // 桥接数组只保存引擎引用和前缀视图，不接管存储目标。
  std::vector<chunk_engine::MergeQuerySource> rawSources;
  // 每个输入来源对应一项，即使多个目标共享同一引擎。
  rawSources.reserve(sources.size());
  // 保留来源顺序，同名键以此决定先后次序。
  for (const auto &source : sources) {
    // 借用来源对象中的前缀字节，调用结束前来源数组须保持有效。
    rawSources.push_back(
        {source.engine, {reinterpret_cast<const uint8_t *>(&source.prefixId), sizeof(source.prefixId)}});
  }

  std::string error;
  // 传入不带前缀的半开区间，由 Rust 为各来源分别定位并按相对键归并。
  auto chunks = chunk_engine::merge_query_raw_chunks(toConstSlice(rawSources),
                                                     toSlice(chunkIdRange.begin.data()),
                                                     toSlice(chunkIdRange.end.data()),
                                                     // 此上限约束所有来源合计的条数，同名记录也分别占用额度。
                                                     chunkIdRange.maxNumChunkIdsToProcess,
                                                     error);
  // 任一来源读取失败都不能将其他来源的结果当作完整归并页。
  if (!error.empty()) {
    // 返回元数据查询错误并舍弃本轮结果。
    return makeError(StorageCode::kChunkMetadataGetError, std::move(error));
  }

  // 输出中的每一项都携带自己的目标前缀。
  std::vector<MergeQueryChunk> results;
  // 依据实际合并条数预留空间，避免按来源数放大额度。
  results.reserve(chunks->len());
  // 按引擎给出的全局顺序逐项还原来源和元数据。
  for (size_t i = 0; i < chunks->len(); ++i) {
    // 归并结果保留完整键，来源要从键首解出。
    const auto id = chunks->chunk_id(i);
    // 长度不足时既不能读取前缀，也不能安全计算后缀长度。
    if (id.size() < sizeof(PrefixId)) {
      // 拒绝整个异常结果，避免将块错误归到其他目标。
      return makeError(StorageCode::kChunkMetadataGetError, "invalid merged chunk ID from engine");
    }
    // 在结果尾部构造本条记录，保留同名项的相对次序。
    auto &result = results.emplace_back();
    // 按字节复制前缀，避免对可能未对齐的键地址直接解引用。
    std::memcpy(&result.prefixId, id.data(), sizeof(result.prefixId));
    // 剥离来源后复制剩余字节，得到调用方用于比较的块标识。
    result.chunkId = ChunkId(
        std::string_view(reinterpret_cast<const char *>(id.data()) + sizeof(PrefixId), id.size() - sizeof(PrefixId)));
    // 把当前来源返回的容量和元数据转为存储层表示。
    copyMeta(chunks->chunk_meta(i), chunks->chunk_capacity(i), result.metadata);
    // 从同一条归并记录借用标签。
    const auto etag = chunks->chunk_etag(i);
    // 将标签复制到自有结果，不依赖来源快照的寿命。
    result.metadata.etag.assign(etag.begin(), etag.end());
    // 提取内联内容，避免额外发起块读取。
    const auto inlineData = chunks->chunk_inline_data(i);
    // 保存可独立使用的内联数据副本。
    result.metadata.inlineData.assign(inlineData.begin(), inlineData.end());
    // 补入该来源快照中的访问时间。
    result.metadata.accessTimestamp = chunks->chunk_access_timestamp(i);
    // 访问次数与同条元数据一起返回，不要求跨库时刻完全一致。
    result.metadata.accessCount = chunks->chunk_access_count(i);
  }
  // 保持同名项及其来源，若额度截断同名组，仅凭末项块名无法无损续读。
  return results;
}

}  // namespace hf3fs::storage
