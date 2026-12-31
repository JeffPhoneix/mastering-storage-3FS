#pragma once

#include <rocksdb/options.h>
#include <rocksdb/table.h>
#include <string>
#include <string_view>

#include "common/serde/Serde.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/Size.h"

namespace hf3fs::kv {

// 统一三种本地键值后端的同步调用，读写结果和游标状态由调用方检查。
class KVStore {
 public:
  // 后端类型决定数据保存在磁盘数据库还是实例内的有序表中。
  enum class Type { LevelDB, RocksDB, MemDB };
  // 本地库借用这份配置，块引擎的 kv_store 字段另用 ChunkEngine::RocksDBConfig。
  class Config : public ConfigBase<Config> {
    // 配置默认选择 LevelDB，调用方需显式把选择传给打开选项。
    CONFIG_ITEM(type, Type::LevelDB);
    // 两个磁盘实现从 Options 读取建库许可，此字段不会自动生效。
    CONFIG_ITEM(create_if_missing, false);
    // 磁盘后端逐次写入时读取同步策略，单次 put 还能强制开启同步。
    CONFIG_HOT_UPDATED_ITEM(sync_when_write, true);

    // for leveldb.
    // 单个有序表文件的目标大小按字节配置，至少为 4 MiB。
    CONFIG_ITEM(leveldb_sst_file_size, 16_MB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 控制内存写缓冲的字节预算，独立于读块缓存。
    CONFIG_ITEM(leveldb_write_buffer_size, 16_MB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 共享时这是首个实例建立缓存的容量，独享时每库各有这份预算。
    CONFIG_ITEM(leveldb_block_cache_size, 8_GB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 默认让多个 LevelDB 实例复用同一个进程内块缓存。
    CONFIG_ITEM(leveldb_shared_block_cache, true);
    // 创建游标时决定扫描读到的块是否填入缓存。
    CONFIG_HOT_UPDATED_ITEM(leveldb_iterator_fill_cache, true);
    // 启用后由 LevelDBLogger 把引擎日志转给项目日志系统。
    CONFIG_ITEM(integrate_leveldb_log, false);

    // for rocksdb
    // 限制记录版本变更的清单文件大小，达到阈值后可滚动到新文件。
    CONFIG_ITEM(rocksdb_max_manifest_file_size, 64_MB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 打开时将统计输出周期换算为整秒传给 RocksDB。
    CONFIG_ITEM(rocksdb_stats_dump_period, 2_min);
    // The chunk engine accepts every level except kExceptHistogramOrTimers: its Rust binding has no level numbered 1.
    // 此处校验统计级别的兼容性，本模块的 RocksDBStore 初始化未读取该项。
    CONFIG_HOT_UPDATED_ITEM(rocksdb_stats_level,
                            rocksdb_internal::StatsLevel::kExceptTimers,
                            [](rocksdb_internal::StatsLevel level) {
                              return level != rocksdb_internal::StatsLevel::kExceptHistogramOrTimers;
                            });
    // 控制是否允许写日志和写内存表两个阶段流水执行。
    CONFIG_ITEM(rocksdb_enable_pipelined_write, false);
    // 控制引擎是否放宽写入顺序约束，默认关闭。
    CONFIG_ITEM(rocksdb_unordered_write, false);
    // 控制恢复时是否尽量保留内存表以减少刷表工作。
    CONFIG_ITEM(rocksdb_avoid_flush_during_recovery, false);
    // 控制关闭时是否尽量跳过刷表，重开时还需考虑日志恢复。
    CONFIG_ITEM(rocksdb_avoid_flush_during_shutdown, false);
    // 将减少非必要阻塞式输入输出的策略交给引擎执行。
    CONFIG_ITEM(rocksdb_avoid_unnecessary_blocking_io, false);
    // 指定引擎可使用的最低缓存层级。
    CONFIG_ITEM(rocksdb_lowest_used_cache_tier, rocksdb_internal::CacheTier::kNonVolatileBlockTier);
    // 设置单个写缓冲区的字节大小，最小为 4 MiB。
    CONFIG_ITEM(rocksdb_write_buffer_size, 16_MB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 指定表文件的数据压缩算法，默认保留未压缩数据。
    CONFIG_ITEM(rocksdb_compression, rocksdb_internal::CompressionType::kNoCompression);
    // 第零层文件数达到该阈值时触发合并，配置至少为两个文件。
    CONFIG_ITEM(rocksdb_level0_file_num_compaction_trigger, 4, ConfigCheckers::checkGE<int, 2>);
    // 打开固定长度前缀提取后，扫描还需核对调用方给出的完整前缀。
    CONFIG_ITEM(rocksdb_enable_prefix_transform, true);
    // 控制块表是否使用布隆过滤器排除确定不存在的候选项。
    CONFIG_ITEM(rocksdb_enable_bloom_filter, true);
    // 启用过滤器时按每个键的位数分配过滤空间。
    CONFIG_ITEM(rocksdb_bloom_filter_bits_per_key, 10);
    // 设置分层存储的层数，校验要求至少三层。
    CONFIG_ITEM(rocksdb_num_levels, 7, ConfigCheckers::checkGE<int, 3>);
    // 作为分层计算目标文件大小的字节基数。
    CONFIG_ITEM(rocksdb_target_file_size_base, 64_MB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 指定目标文件大小逐层放大的倍数，默认各层保持相同目标。
    CONFIG_ITEM(rocksdb_target_file_size_multiplier, 1, ConfigCheckers::checkPositive);
    // 块缓存容量按字节计，共享模式下后开的库沿用首次分配。
    CONFIG_ITEM(rocksdb_block_cache_size, 8_GB, ConfigCheckers::checkGE<size_t, 4_MB>);
    // 开启时让多个 RocksDB 块表工厂持有同一缓存。
    CONFIG_ITEM(rocksdb_shared_block_cache, true);
    // 设置块表中数据块的目标字节数，最小为 4 KiB。
    CONFIG_ITEM(rocksdb_block_size, 4_KB, ConfigCheckers::checkGE<size_t, 4_KB>);
    // 决定生成表文件时是否预先填充块缓存，默认关闭。
    CONFIG_ITEM(rocksdb_prepopulate_block_cache,
                rocksdb_internal::BlockBasedTableOptions::PrepopulateBlockCache::kDisable);
    // 打开时用正数线程预算调整后台并行度。
    CONFIG_ITEM(rocksdb_threads_num, 8u, ConfigCheckers::checkPositive);
    // 设置预写日志恢复策略，默认容忍尾部记录损坏。
    CONFIG_ITEM(rocksdb_wal_recovery_mode, rocksdb_internal::WALRecoveryMode::kTolerateCorruptedTailRecords);
    // 限制保留的信息日志文件数量，与预写日志恢复策略分开配置。
    CONFIG_ITEM(rocksdb_keep_log_file_num, 10u);
    // 每次创建扫描游标时读取预读字节数，已创建的游标沿用原值。
    CONFIG_HOT_UPDATED_ITEM(rocksdb_readahead_size, 2_MB);
  };

  // 这组可序列化选项描述单次打开请求，独立于实例借用的配置。
  struct Options {
    // 工厂直接使用此字段，未指定时走 RocksDB 分支。
    SERDE_STRUCT_FIELD(type, Type::RocksDB);
    // 两个磁盘后端把该路径转换为引擎打开的数据库目录。
    SERDE_STRUCT_FIELD(path, Path{});
    // 默认禁止在缺库时新建，内存后端不检查此标志。
    SERDE_STRUCT_FIELD(createIfMissing, false);
  };

  // 允许工厂返回的基类指针销毁具体后端及其持有的资源。
  virtual ~KVStore() = default;

  // get value corresponding to key.
  // 精确命中时返回独立字符串，缺键以 kKVStoreNotFound 区别于空值。
  virtual Result<std::string> get(std::string_view key) = 0;

  // get the first key which is greater than input key.
  // 回调依次借用当前键和值，返回错误会立即中断扫描。
  using IterateFunc = std::function<Result<Void>(std::string_view, std::string_view)>;
  // 从前缀下界起最多回调 limit 次，限额为零时也可取到首个匹配键。
  // nextValidKey 只接收首个尚未回调的匹配键，无匹配时保留原值，复用前应先重置。
  // 续读时可用游标定位到返回的键并核对原前缀，改用更长的键作前缀会漏掉同组其他键。
  virtual Result<Void> iterateKeysWithPrefix(std::string_view prefix,
                                             uint32_t limit,
                                             IterateFunc func,
                                             std::optional<std::string> *nextValidKey = nullptr) = 0;

  // put a key-value pair.
  // 写入或替换整个值，磁盘后端的 sync 只能加强配置要求。
  virtual Result<Void> put(std::string_view key, std::string_view value, bool sync = false) = 0;

  // remove a key-value pair.
  // 按键发出删除请求，返回值不报告此前是否存在该键。
  virtual Result<Void> remove(std::string_view key) = 0;

  // batch operations.
  // 批次按追加顺序保存变更，调用方需让所属库存活到提交结束。
  class BatchOperations {
   public:
    // 派生批次析构时负责释放缓存的操作内容。
    virtual ~BatchOperations() = default;
    // put a key-value pair.
    // 暂存键和值，调用方无需保留输入视图到提交时。
    virtual void put(std::string_view key, std::string_view value) = 0;
    // remove a key.
    // 在当前位置追加删除，保留它与同键写入的先后关系。
    virtual void remove(std::string_view key) = 0;
    // clear a batch operations.
    // 放弃当前操作列表，不撤销已经提交到库中的变更。
    virtual void clear() = 0;
    // commit a batch of operations.
    // 提交后仍保留列表，直接重提会重放旧操作，可能覆盖两次提交之间的同键写入。
    virtual Result<Void> commit() = 0;
    // destroy self.
    // 让具体后端选择归还池内存或直接释放堆对象。
    virtual void destroy() = 0;
    // deleter for std::unique_ptr.
    // 将独占指针的释放动作转发到后端自己的回收路径。
    struct Deleter {
      // 对存活批次调用虚函数，避免对池内对象直接执行普通删除。
      void operator()(BatchOperations *b) { b->destroy(); }
    };
  };
  // 调用方独占批次，离开作用域只回收资源，不触发提交。
  using BatchOptionsPtr = std::unique_ptr<BatchOperations, BatchOperations::Deleter>;
  // 创建绑定本库的空操作列表，追加期间不修改数据库。
  virtual BatchOptionsPtr createBatchOps() = 0;

  // iterator.
  // 游标需先定位再读，越过末尾时还应查询状态排除引擎错误。
  class Iterator {
   public:
    // 允许具体游标在析构时释放底层迭代器或持有的锁。
    virtual ~Iterator() = default;
    // 以目标键为下界定位，启用 RocksDB 前缀提取时不能假定可跨前缀找到后继。
    virtual void seek(std::string_view key) = 0;
    // 定位最小键，空库需通过有效性检查识别。
    virtual void seekToFirst() = 0;
    // 定位最大键，内存实现要求表非空才能对尾后位置递减。
    virtual void seekToLast() = 0;
    // 从有效记录向后推进，原位置的视图不应再使用。
    virtual void next() = 0;
    // 查询遍历错误，成功状态本身不表示当前位置有记录。
    virtual Result<Void> status() const = 0;
    // 只有当前位置有效时才能读取键值或继续推进。
    virtual bool valid() const = 0;
    // 借用当前键的字节，需要跨步使用时先复制。
    virtual std::string_view key() const = 0;
    // 值与键一样借自当前位置，移动或销毁游标前应复制要保留的内容。
    virtual std::string_view value() const = 0;
    // 由具体游标完成与其分配方式匹配的销毁。
    virtual void destroy() = 0;
    // 统一封装池化游标和堆分配游标的释放入口。
    struct Deleter {
      // 指针重置时把最后一次资源清理交给实际后端。
      void operator()(Iterator *it) { it->destroy(); }
    };
  };
  // 游标独占其遍历资源，所依赖的数据库需比它活得更久。
  using IteratorPtr = std::unique_ptr<Iterator, Iterator::Deleter>;
  // 创建尚未定位的游标，磁盘后端可能返回空指针。
  virtual IteratorPtr createIterator() = 0;

  // create a KVStore instance.
  // 按选项选择后端，调用方应保留配置并在首次使用前检查返回指针。
  static std::unique_ptr<KVStore> create(const Config &config, const Options &options);
};

}  // namespace hf3fs::kv
