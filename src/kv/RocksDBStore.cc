#include "kv/RocksDBStore.h"

#include <folly/logging/xlog.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/slice.h>
#include <rocksdb/slice_transform.h>
#include <rocksdb/status.h>
#include <rocksdb/write_batch.h>
#include <variant>

#include "common/utils/ObjectPool.h"
#include "common/utils/Size.h"

namespace hf3fs::kv {
namespace {

// 将输入的地址和字节长度直接传给引擎，调用期间原缓冲必须有效。
inline rocksdb_internal::Slice slice(std::string_view v) { return rocksdb_internal::Slice{v.data(), v.length()}; }
// 用切片长度构造借用视图，保留键值中的内嵌零字节。
inline std::string_view view(rocksdb_internal::Slice s) { return std::string_view{s.data(), s.size()}; }

// 池化的是批次包装对象的内存，每次领取时重新绑定目标库。
using RocksDBBatchOperationsPool = ObjectPool<RocksDBStore::RocksDBBatchOperations>;
// 复用游标外壳的存储，原生迭代器仍按次创建和释放。
using RocksDBIteratorPool = ObjectPool<RocksDBStore::RocksDBIterator>;

// 为多个数据库的块表提供可共同持有的缓存。
std::shared_ptr<rocksdb_internal::Cache> sharedBlockCache(size_t capacity) {
  // 首次进入时按给定容量创建，之后即使传入不同容量也沿用该实例。
  static std::shared_ptr<rocksdb_internal::Cache> cache{rocksdb_internal::NewLRUCache(capacity)};
  // 返回共享所有权，使各块表可独立保留缓存引用。
  return cache;
}

// 固定提取长度按字节计，打开时的提取器与扫描时的长度检查共用此值。
constexpr size_t rocksdbPrefixLen = 12;

}  // namespace

// get value corresponding to key.
// 精确读取单条记录并区分缺键和数据库故障。
Result<std::string> RocksDBStore::get(std::string_view key) {
  // 点查保留默认读参数，不启用下方的扫描预读设置。
  rocksdb_internal::ReadOptions options;
  // 使用独立字符串接收结果，读取完成后可移交给调用方。
  std::string value;
  // 按完整键向当前数据库查询，状态与值分开接收。
  auto status = db_->Get(options, slice(key), &value);
  // 只有查询成功才能把输出缓冲作为真实值返回。
  if (UNLIKELY(!status.ok())) {
    // 单独识别引擎报告的缺键，避免将其归入普通读取故障。
    if (status.IsNotFound()) {
      // 允许上层通过状态码区分不存在和已写入空值。
      return makeError(StatusCode::kKVStoreNotFound);
    }
    // 将其余失败的引擎描述保存在错误消息中。
    auto msg = fmt::format("RocksDB get error: {}", status.ToString());
    XLOG(ERR, msg);
    // 返回带上下文的读取错误，当前层不重试。
    return makeError(StatusCode::kKVStoreGetError, std::move(msg));
  }
  // 移交值的所有权，调用方不依赖数据库内部的存储。
  return Result<std::string>(std::move(value));
}

// 在引擎定位后按完整前缀逐项回调，达到限额时保留未读位置。
Result<Void> RocksDBStore::iterateKeysWithPrefix(std::string_view prefix,
                                                 uint32_t limit,
                                                 IterateFunc func,
                                                 std::optional<std::string> *nextValidKey /* = nullptr */) {
  // 扫描参数仅影响此次创建的迭代器。
  rocksdb_internal::ReadOptions options;
  // 从热更新配置取得连续读取的预读字节数。
  options.readahead_size = config_.rocksdb_readahead_size();
  // 启用提取器且查询前缀至少有 12 字节时，要求游标只遍历与起点前 12 字节相同的键。
  // 短前缀只会让此标志为假，这里没有另外开启 total_order_seek。
  options.prefix_same_as_start = config_.rocksdb_enable_prefix_transform() && prefix.size() >= rocksdbPrefixLen;
  // 由局部独占指针托管本轮扫描，任何返回路径都会释放迭代器。
  std::unique_ptr<rocksdb_internal::Iterator> iterator{db_->NewIterator(options)};
  // 以调用方的整个前缀作为定位目标，包含与它相等的键。
  iterator->Seek(slice(prefix));
  // 单独记录是否因键已越界而结束，以区别于条数用尽。
  bool prefixBreak = false;
  // 每次回调成功才向后移动，耗尽限额时当前位置尚未经回调。
  for (uint32_t i = 0; iterator->Valid() && i < limit; ++i, iterator->Next()) {
    // 暂借引擎的当前键供前缀判断和回调共用。
    auto key = iterator->key();
    // 固定长度提取不能代替完整匹配，尤其要排除只共享前十二字节的键。
    if (key.starts_with(slice(prefix))) {
      // 回调错误直接返回，跳过续读键赋值和末尾的引擎状态检查。
      RETURN_ON_ERROR(func(view(key), view(iterator->value())));
    } else {
      // 标记已离开匹配区间，禁止向调用方交出其他组的键。
      prefixBreak = true;
      // 匹配范围已经结束，不再请求引擎读取后续记录。
      break;
    }
  }
  // 仅在要求输出且游标仍指向匹配项时更新续读键，未命中时保留原值。
  if (nextValidKey && !prefixBreak && iterator->Valid() && iterator->key().starts_with(slice(prefix))) {
    // 复制首个未回调的键，使其可在本次扫描结束后继续使用。
    *nextValidKey = view(iterator->key());
  }
  // 循环退出可能是引擎读取失败，需用状态区别于自然结束。
  if (UNLIKELY(!iterator->status().ok())) {
    auto msg = fmt::format("RocksDB iterate error: {}", iterator->status().ToString());
    XLOG(ERR, msg);
    // 上报遍历故障，此前回调产生的副作用不会自动回滚。
    return makeError(StatusCode::kKVStoreGetError, std::move(msg));
  }
  // 正常到尾或限额用尽后通过成功结果结束本轮扫描。
  return Void{};
}

// put a key-value pair.
// 将一次覆盖操作直接交给 RocksDB 执行。
Result<Void> RocksDBStore::put(std::string_view key, std::string_view value, bool sync /* = false */) {
  // 单独构造本次写参数，避免强制同步影响后续请求。
  rocksdb_internal::WriteOptions options;
  // 配置开启时始终要求同步，关闭时仍接受单次强制同步。
  options.sync = config_.sync_when_write() || sync;
  // 在输入缓冲存活期间传入键值切片并取得引擎结果。
  auto status = db_->Put(options, slice(key), slice(value));
  // 写入未成功时把引擎报告的原因带回上层。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("RocksDB put error: {}", status.ToString());
    XLOG(ERR, msg);
    // 单键覆盖失败映射为统一写错误，未在此补写。
    return makeError(StatusCode::kKVStoreSetError, std::move(msg));
  }
  // 以引擎按所选同步参数返回成功作为本次调用的完成信号。
  return Void{};
}

// remove a key-value pair.
// 对指定键直接发起删除，不增加一次存在性查询。
Result<Void> RocksDBStore::remove(std::string_view key) {
  // 为删除独立准备写选项。
  rocksdb_internal::WriteOptions options;
  // 删除没有单次强制同步参数，直接读取所属库当前的同步配置。
  options.sync = config_.sync_when_write();
  // 引擎只返回删除请求的状态，接口不统计命中数量。
  auto status = db_->Delete(options, slice(key));
  // 若删除失败，保留底层错误用于诊断。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("RocksDB delete error: {}", status.ToString());
    XLOG(ERR, msg);
    // 将删除故障归入写错误，交由调用方处置。
    return makeError(StatusCode::kKVStoreSetError, std::move(msg));
  }
  // 成功响应不承诺该键在删除前存在。
  return Void{};
}

// batch operations.
// 向批次追加覆盖记录，数据库此时还没有收到 Write。
void RocksDBStore::RocksDBBatchOperations::put(std::string_view key, std::string_view value) {
  // 追加接口未向调用方传回这次原生 Put 的状态。
  writeBatch_.Put(slice(key), slice(value));
}

// 将删除排入同一操作序列，单次追加同样没有对外状态。
void RocksDBStore::RocksDBBatchOperations::remove(std::string_view key) { writeBatch_.Delete(slice(key)); }

// 一次提交累计的原生操作，以 Write 的状态报告整批结果。
Result<Void> RocksDBStore::RocksDBBatchOperations::commit() {
  // 批次内所有变更共用本次写参数。
  rocksdb_internal::WriteOptions options;
  // 提交时再读取所属实例的同步要求，允许追加后配置发生变化。
  options.sync = db_.config_.sync_when_write();
  // 这里不检查操作数，即使刚调用过 clear 也会把批次交给 Write。
  auto status = db_.db_->Write(options, &writeBatch_);
  // 整批写入失败时记录引擎错误，不在此拆分重试。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("RocksDB write error: {}", status.ToString());
    XLOG(ERR, msg);
    // 失败结果保留底层说明，批次仍由原持有者管理。
    return makeError(StatusCode::kKVStoreSetError, std::move(msg));
  }
  // 提交成功不会调用 Clear，重复使用前需处理旧操作。
  return Void{};
}

// 临时池指针负责调用析构函数并将存储归还对象池。
void RocksDBStore::RocksDBBatchOperations::destroy() { RocksDBBatchOperationsPool::Ptr{this}; }

// 为本库创建由调用方独占的批量写入口。
KVStore::BatchOptionsPtr RocksDBStore::createBatchOps() {
  // 先在池内构造批次，再将指针交给能调用虚拟销毁方法的接口类型。
  return BatchOptionsPtr{RocksDBBatchOperationsPool::get(*this).release()};
}

// 将目标键按完整长度转为切片并交由原生游标定位。
void RocksDBStore::RocksDBIterator::seek(std::string_view key) { iterator_->Seek(slice(key)); }
// 请求引擎定位首项，空库需通过有效性检查识别。
void RocksDBStore::RocksDBIterator::seekToFirst() { iterator_->SeekToFirst(); }
// 请求引擎定位末项，使用前仍要确认当前位置有效。
void RocksDBStore::RocksDBIterator::seekToLast() { iterator_->SeekToLast(); }
// 从当前记录前移，之前取出的视图不再保证有效。
void RocksDBStore::RocksDBIterator::next() { iterator_->Next(); }
// 将底层游标状态单独暴露给手动遍历的调用方。
Result<Void> RocksDBStore::RocksDBIterator::status() const {
  // 遍历异常需要带回引擎原因，不能仅依靠位置无效来判断。
  if (UNLIKELY(!iterator_->status().ok())) {
    auto msg = fmt::format("RocksDB iterate error: {}", iterator_->status().ToString());
    XLOG(ERR, msg);
    // 让手动遍历与前缀扫描按相同的读错误处理故障。
    return makeError(StatusCode::kKVStoreGetError, std::move(msg));
  }
  // 没有引擎错误也可能已经遍历完毕。
  return Void{};
}
// 当前位置是否可解引用由原生游标决定。
bool RocksDBStore::RocksDBIterator::valid() const { return iterator_->Valid(); }
// 借用当前记录的键，移动前复制需要保存的内容。
std::string_view RocksDBStore::RocksDBIterator::key() const { return view(iterator_->key()); }
// 借用原生值切片，调用方不得在游标释放后继续访问。
std::string_view RocksDBStore::RocksDBIterator::value() const { return view(iterator_->value()); }
// 通过池删除器先释放原生迭代器再回收包装对象存储。
void RocksDBStore::RocksDBIterator::destroy() { RocksDBIteratorPool::Ptr{this}; }
// 创建交由调用方自行移动的游标，不设置扫描专用的起始前缀限制。
KVStore::IteratorPtr RocksDBStore::createIterator() {
  // 新建独立读参数以固定此次游标的读取策略。
  rocksdb_internal::ReadOptions options;
  // 读取当前预读预算，之后的热更新只影响新游标。
  options.readahead_size = config_.rocksdb_readahead_size();
  // 将底层迭代器先放入局部独占指针以明确所有权。
  std::unique_ptr<rocksdb_internal::Iterator> it(db_->NewIterator(options));
  // 引擎未交出游标时不再分配包装对象。
  if (UNLIKELY(it == nullptr)) {
    // 返回空指针，调用方不能继续执行定位。
    return nullptr;
  }
  // 把原生迭代器移交池内包装对象，后续由接口指针触发回收。
  return IteratorPtr{RocksDBIteratorPool::get(std::move(it)).release()};
}

// initialize rocksdb.
// 在打开目录前分别配置数据库行为和块表布局。
Result<Void> RocksDBStore::init(const Options &optionsIn) {
  // 以引擎默认值为基础设置写入、恢复和分层参数。
  rocksdb_internal::Options options;
  // 块表参数由下方创建的表工厂接收。
  rocksdb_internal::BlockBasedTableOptions table_options;

  // 缺库时是否允许创建由本次打开请求决定。
  options.create_if_missing = optionsIn.createIfMissing;
  // 为记录版本变更的清单设置滚动大小阈值。
  options.max_manifest_file_size = config_.rocksdb_max_manifest_file_size();
  // 引擎按秒接收统计输出周期，转换时舍弃不足一秒的部分。
  options.stats_dump_period_sec =
      std::chrono::duration_cast<std::chrono::seconds>(config_.rocksdb_stats_dump_period()).count();
  // 将写日志与写内存表的流水执行开关传给引擎。
  options.enable_pipelined_write = config_.rocksdb_enable_pipelined_write();
  // 独立传入放宽写入顺序的配置，此处未校验与流水写的组合。
  options.unordered_write = config_.rocksdb_unordered_write();
  // 设置恢复期间是否尽量避免刷出内存表。
  options.avoid_flush_during_recovery = config_.rocksdb_avoid_flush_during_recovery();
  // 设置关闭数据库时是否尽量跳过刷表。
  options.avoid_flush_during_shutdown = config_.rocksdb_avoid_flush_during_shutdown();
  // 由引擎按此开关减少非必要的阻塞式读写。
  options.avoid_unnecessary_blocking_io = config_.rocksdb_avoid_unnecessary_blocking_io();
  // 限定允许使用的最低缓存层级。
  options.lowest_used_cache_tier = config_.rocksdb_lowest_used_cache_tier();
  // 将写缓冲的字节预算应用到内存表。
  options.write_buffer_size = config_.rocksdb_write_buffer_size();
  // 指定生成表文件所用的压缩算法。
  options.compression = config_.rocksdb_compression();
  // 按第零层文件数量设置触发合并的阈值。
  options.level0_file_num_compaction_trigger = config_.rocksdb_level0_file_num_compaction_trigger();
  // 只有请求前缀优化时才安装固定长度提取器。
  if (config_.rocksdb_enable_prefix_transform()) {
    // 由选项接管十二字节提取器，扫描时使用同一长度判断适用性。
    options.prefix_extractor.reset(rocksdb_internal::NewFixedPrefixTransform(rocksdbPrefixLen));
  }
  // 是否为块表构造过滤器与前缀提取开关独立。
  if (config_.rocksdb_enable_bloom_filter()) {
    // 将过滤策略交给块表选项持有。
    table_options.filter_policy.reset(
        // 用每键位数设定布隆过滤器的空间预算。
        rocksdb_internal::NewBloomFilterPolicy(config_.rocksdb_bloom_filter_bits_per_key()));
  }
  // 先确定可用层数，再设置各层目标文件的大小规则。
  options.num_levels = config_.rocksdb_num_levels();
  // 指定目标表文件大小的起始字节数。
  options.target_file_size_base = config_.rocksdb_target_file_size_base();
  // 用逐层乘数决定更深层的目标文件大小。
  options.target_file_size_multiplier = config_.rocksdb_target_file_size_multiplier();
  // 按缓存共享策略选择跨实例复用或单独分配。
  if (config_.rocksdb_shared_block_cache()) {
    // 取得进程内共享缓存的引用，首个使用者决定容量。
    table_options.block_cache = sharedBlockCache(config_.rocksdb_block_cache_size());
  } else {
    // 私有模式下为当前块表配置建立独立的淘汰队列和容量预算。
    table_options.block_cache = rocksdb_internal::NewLRUCache(config_.rocksdb_block_cache_size());
  }
  // 让索引块和过滤块也占用上述块缓存。
  table_options.cache_index_and_filter_blocks = true;
  // 采用两级索引查找数据块。
  table_options.index_type = rocksdb_internal::BlockBasedTableOptions::IndexType::kTwoLevelIndexSearch;
  // 为表文件中的数据块设置目标字节数。
  table_options.block_size = config_.rocksdb_block_size();
  // 将生成表文件时的缓存预填充策略传给块表。
  table_options.prepopulate_block_cache = config_.rocksdb_prepopulate_block_cache();

  // 待块表选项齐备后创建工厂并交给数据库选项管理。
  options.table_factory.reset(rocksdb_internal::NewBlockBasedTableFactory(table_options));
  // 用线程预算调整引擎的后台并行度。
  options.IncreaseParallelism(config_.rocksdb_threads_num());
  // 在打开前指定预写日志回放遇到损坏时的恢复策略。
  options.wal_recovery_mode = config_.rocksdb_wal_recovery_mode();
  // 设置保留的信息日志文件数，独立于预写日志回放。
  options.keep_log_file_num = config_.rocksdb_keep_log_file_num();

  // 先用局部裸指针接收输出，尚未向实例发布句柄。
  rocksdb_internal::DB *db = nullptr;
  // 按目录打开数据库，选项检查与已有数据恢复由引擎执行。
  auto status = rocksdb_internal::DB::Open(options, optionsIn.path.string(), &db);
  // 打开未成功时不能将输出当作可用数据库。
  if (UNLIKELY(!status.ok())) {
    auto msg = fmt::format("RocksDB init error: {}", status.ToString());
    XLOG(ERR, msg);
    // 将底层原因封装成打开错误返回专用工厂。
    return makeError(StatusCode::kKVStoreOpenFailed, std::move(msg));
  }
  // 仅在成功后由实例接管句柄并负责最终关闭。
  db_.reset(db);
  // 此时后续调用才能通过成员句柄读写。
  return Void{};
}

// create a rocksdb chunk meta store object.
// 合并实例分配和打开流程，避免对外交出未就绪的库。
std::unique_ptr<RocksDBStore> RocksDBStore::create(const Config &config, const Options &options) {
  // 先构造借用外部配置的包装对象。
  auto store = std::make_unique<RocksDBStore>(config);
  // 在发布实例前应用本次目录和建库选项。
  auto result = store->init(options);
  // 初始化出错时把打开请求与配置一起记入日志。
  if (UNLIKELY(!result)) {
    XLOGF(ERR, "create rocksdb at {} failed: {}, config: {}", options, result.error(), config.toString());
    // 局部包装对象随返回释放，外部通过空指针识别失败。
    return nullptr;
  }
  // 成功后将实例的独占所有权移交调用方。
  return store;
}

}  // namespace hf3fs::kv
