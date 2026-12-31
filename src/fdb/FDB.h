#pragma once

#include <atomic>
#include <folly/Utility.h>
#include <folly/experimental/coro/Task.h>
#include <folly/synchronization/CallOnce.h>
#include <memory>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/String.h"
#include "foundationdb/fdb_c_options.g.h"
#include "foundationdb/fdb_c_types.h"

// 头文件按 7.1 接口声明 C API，网络初始化也使用同一版本号。
#define FDB_API_VERSION 710
#include <foundationdb/fdb_c.h>

namespace hf3fs::kv {

// 数据库包装允许引擎访问内部只读标记。
class FDBKVEngine;

namespace fdb {

// 原生异步操作由协程任务交付结果，错误码随结果对象返回。
using folly::coro::Task;

// 保存无附加值的事务标志，供新建、重置和错误恢复时逐项应用。
using TransactionOptions = std::vector<FDBTransactionOption>;
// 直接构造通用事务接口拥有的键值对，范围结果可移交给上层。
using KeyValue = IReadOnlyTransaction::KeyValue;

// Structs for returned values.
// 返回的区间自己持有两个边界，原生结果释放后仍可读取。
struct KeyRange {
  // 区间包含的下界，按完整键字节保存。
  String beginKey;
  // 区间不包含的上界，同样从原生结果复制。
  String endKey;
};

// Structs for parameters.
// 输入区间只借用调用者的键缓冲区，使用前需保持其有效。
struct KeyRangeView {
  // 从这个键开始登记冲突或读取区间。
  std::string_view beginKey;
  // 到这个键之前结束，清除区间时也保留上界键。
  std::string_view endKey;
};

// 用参照键、相等规则和相对位移表示有序键空间中的位置。
struct KeySelector {
  // 参照键仅借用字节，允许指向当前并不存在的键。
  std::string_view key;  // Find the last item less than key
  // 为真时选取基准位置允许命中参照键本身。
  bool orEqual = true;   // (or equal to key, if this is true)
  // 从基准位置移动的键数，负数向前驱方向移动。
  int offset = 0;        // and then move forward this many items (or backward if negative)

  // 默认定位到不大于空参照键的最后一项。
  KeySelector() = default;
  // 上层范围查询用位移一配合两端不同的相等规则表达开闭边界。
  KeySelector(std::string_view key, bool orEqual, int offset)
      : key(std::move(key)),
        orEqual(orEqual),
        offset(offset) {}
};

// 行数和目标字节数可分别省略，一次范围读取可能只返回一批。
struct GetRangeLimits {
  // 通用事务的 limit 在这里成为行数限制。
  std::optional<uint32_t> rows;
  // 字节目标独立于行数，FDBTransaction 的普通扫描和快照扫描都留空此项。
  std::optional<uint32_t> bytes;

  // 按行数、字节数的顺序接收限制，单参数构造只指定行数。
  explicit GetRangeLimits(std::optional<uint32_t> r = {}, std::optional<uint32_t> b = {})
      : rows(r),
        bytes(b) {}
};

// 每种派生结果用自己的提取函数，把已完成的原生请求转换成可持有的值。
template <class T, class V>
class Result {
 public:
  // 零表示未报告错误，读取载荷前还需按具体类型判断键是否存在。
  fdb_error_t error() const { return error_; };
  // 允许事务适配层移走字符串或整批键值，避免再次复制。
  V &value() { return value_; }
  // 只读访问不会延长所引用结果对象的寿命。
  const V &value() const { return value_; }

 protected:
  // 数据库级异步接口可接管原生请求并构造对应结果。
  friend class DB;
  // 事务还可直接构造缓存命中或本地拒绝提交的结果。
  friend class Transaction;

  // 注册成功后即使请求取消也要等回调发出信号，避免协程帧先销毁回调借用的 Baton。
  static Task<T> toTask(FDBFuture *f);
  // 只在请求成功后按具体类型提取，提取自身仍可能返回错误码。
  void extractValue();

 protected:
  // 为原生异步句柄配对 C API 的销毁操作。
  struct FDBFutureDeleter {
    // 无需额外上下文，空结果也能默认构造删除器。
    constexpr FDBFutureDeleter() noexcept = default;
    // 释放当前持有的请求引用，空句柄无需调用客户端。
    void operator()(FDBFuture *future) const { future ? fdb_future_destroy(future) : void(); }
  };
  // 经 toTask 返回的结果持有请求引用，读版本副本和本地拒绝提交的结果则不持有。
  std::unique_ptr<FDBFuture, FDBFutureDeleter> future_;
  // 保存回调注册、请求执行或取值阶段遇到的错误。
  fdb_error_t error_ = 0;
  // 默认载荷不能说明请求成功，缺失键也会保留空的可选值。
  V value_{};
};

// 承载读版本或字节数等原生 64 位结果。
class Int64Result : public Result<Int64Result, int64_t> {};
// 用有长度的字符串保存键或版本戳，允许内嵌零字节。
class KeyResult : public Result<KeyResult, String> {};
// 空可选值表示成功读取时键不存在，与存在但值为空区分。
class ValueResult : public Result<ValueResult, std::optional<String>> {};
// 保存范围切分点，每个键都独立持有其字节。
class KeyArrayResult : public Result<KeyArrayResult, std::vector<String>> {};
// 保存查询键位置得到的地址字符串列表。
class StringArrayResult : public Result<StringArrayResult, std::vector<String>> {};
// 第一项为本批记录，第二项传给范围结果的 hasMore。
class KeyValueArrayResult : public Result<KeyValueArrayResult, std::pair<std::vector<KeyValue>, bool>> {};
// 每个元素保存一个由客户端返回的分片键区间。
class KeyRangeArrayResult : public Result<KeyRangeArrayResult, std::vector<KeyRange>> {};
// 没有业务载荷的操作用此类型满足通用结果的值字段。
struct EmptyValue {};
// 提交和错误恢复等操作只需查看完成错误码。
class EmptyResult : public Result<EmptyResult, EmptyValue> {};

// 统一封装进程级网络操作以及单个数据库句柄的所有权。
class DB {
 public:
  // 由上下文在首次配置网络前选择客户端接口版本。
  static fdb_error_t selectAPIVersion(int version);
  // 返回原生错误描述的借用视图，供日志和状态转换使用。
  static std::string_view errorMsg(fdb_error_t code);
  // 由实际链接的客户端判定错误码是否符合指定错误类别。
  static bool evaluatePredicate(int predicate_test, fdb_error_t code);

  // network
  // 按选项要求传入文本或整数的字节视图，无参数标志可省略值。
  static fdb_error_t setNetworkOption(FDBNetworkOption option, std::string_view value = {});
  // 为后续事件循环准备全进程共享的网络资源。
  static fdb_error_t setupNetwork();
  // 在专用线程中运行到网络循环退出。
  static fdb_error_t runNetwork();
  // 请求网络循环停止，调用者仍需等待线程返回。
  static fdb_error_t stopNetwork();

 public:
  // 默认对象未打开数据库，错误码初值使有效性检查失败。
  DB() = default;
  // 按集群文件创建数据库，将只读限制留到事务提交时执行。
  explicit DB(const String &clusterFilePath, bool readonly)
      // 后续原生事务构造时会复制这个开关。
      : readonly_(readonly) {
    // 路径为空时向客户端传空指针，交由其选择默认集群文件。
    auto path = clusterFilePath.empty() ? nullptr : clusterFilePath.c_str();
    // 输出指针只有在建库成功后才可接管。
    FDBDatabase *db;
    // 保存原生建库错误，供上下文在设置选项前检查。
    error_ = fdb_create_database(path, &db);
    // 失败时保留空句柄，避免销毁无效的输出地址。
    if (error_ == 0) {
      // 从此由包装对象负责释放数据库。
      db_.reset(db);
    }
  }

  // 只报告创建状态，后续单项配置错误由 setOption 单独返回。
  fdb_error_t error() const { return error_; }
  // 仅检查创建码，移动会转走句柄却保留源对象的错误码，不能据此复用移出后的 DB。
  explicit operator bool() const { return error() == 0; }
  // 暴露借用的原生地址，传给建事务接口或采样回调时不转移所有权。
  operator FDBDatabase *() const { return db_.get(); }

  // 只修改当前库的默认行为，返回值由建库方立即检查。
  fdb_error_t setOption(FDBDatabaseOption option, std::string_view value = {});

  Task<Int64Result> rebootWorker(std::string_view address, bool check = false, int duration = 0);
  Task<EmptyResult> forceRecoveryWithDataLoss(std::string_view dcid);
  Task<EmptyResult> createSnapshot(std::string_view uid, std::string_view snapCommand);
  Task<KeyResult> purgeBlobGranules(const KeyRangeView &range, int64_t purgeVersion, fdb_bool_t force);
  Task<EmptyResult> waitPurgeGranulesComplete(std::string_view purgeKey);

  // 原生事务从这里继承提交限制，与调用者持有的接口类型分开。
  bool readonly() const { return readonly_; }
  // Defaults for options without an FDB database equivalent. Set before creating transactions.
  // 在首个事务创建前安装只能逐事务应用的默认标志。
  void setTransactionOptions(TransactionOptions options) {
    // 将整张表冻结并共享，事务即使经历重试也能重新读取。
    transactionOptions_ = std::make_shared<const TransactionOptions>(std::move(options));
  }
  // 构造事务时复制共享指针，未设置标志时可为空。
  const auto &transactionOptions() const { return transactionOptions_; }

 private:
  // 引擎可访问库内的只读开关，普通调用者只能查询。
  friend class hf3fs::kv::FDBKVEngine;

  // 数据库包装销毁时通过专用删除器释放 C 句柄。
  struct FDBDatabaseDeleter {
    // 删除器不持有网络守卫，停网顺序由主函数保证。
    constexpr FDBDatabaseDeleter() noexcept = default;
    // 仅对成功接管的数据库执行原生销毁操作。
    void operator()(FDBDatabase *db) const { db ? fdb_database_destroy(db) : void(); }
  };
  // 数据库地址只有一个所有者，移动 DB 会一并转移释放责任。
  std::unique_ptr<FDBDatabase, FDBDatabaseDeleter> db_;
  // 没有事务专用标志时留空，避免为普通库分配选项表。
  std::shared_ptr<const TransactionOptions> transactionOptions_;
  // 默认允许提交，按配置建库时覆盖该值。
  bool readonly_ = false;
  // 非零初值使尚未建库的对象不会被当成成功结果。
  fdb_error_t error_ = 1;
};

// 包装单个原生事务，并把共享读版本的范围限制在同一次尝试内。
class Transaction final {
 public:
  // 由延迟初始化入口或建库探测直接从既定数据库创建事务。
  Transaction(DB &db)
      // 保留默认标志的共享引用，以便原生重置后重放。
      : transactionOptions_(db.transactionOptions()),
        // 固定本事务的提交权限，后续提交无需再访问数据库对象。
        readonly_(db.readonly()) {
    // 由原生接口填充事务地址，失败时不读取它。
    FDBTransaction *tr;
    // 用业务池或控制入口选定的库创建原生事务。
    error_ = fdb_database_create_transaction(db, &tr);
    // 创建失败时直接保留错误，跳过所有依赖有效句柄的操作。
    if (error_ == 0) {
      // 先接管事务，随后设置选项失败也能正确回收。
      tr_.reset(tr);
      // 首个默认选项错误也算构造失败，由上层 prepare 检查。
      error_ = applyDefaultOptions();
    }
  }

  // Moving, resetting and retrying require that no operation is in flight.
  // 在无在途操作时转移原生事务、当前快照和取消状态。
  Transaction(Transaction &&other) noexcept;

  // 构造状态同时覆盖原生创建和默认标志设置。
  fdb_error_t error() const { return error_; }
  // 除错误码外还检查句柄所有权，移出后的对象不会通过检查。
  explicit operator bool() const { return error_ == 0 && tr_; }

  // 可按事务覆盖数据库默认值，例如设置最大重试延迟。
  fdb_error_t setOption(FDBTransactionOption option, std::string_view value = {});

  // Read transaction
  // 为原生事务指定快照版本，此调用不会清除已发布的版本结果。
  void setReadVersion(int64_t version);
  // Lets the first data read of each attempt also start the read-version
  // request, so a later getReadVersion() finds it already resolved. Only for
  // callers that read the version after their reads; otherwise it only adds
  // FDB network-thread work. Must not race an operation.
  // 跟踪事务预计缓存读取或提交屏障需要版本时开启，让首次数据读顺带发起版本请求。
  void setPrefetchReadVersionOnRead(bool enabled) { prefetchOnRead_ = enabled; }
  // Returns this attempt's cached snapshot-version result.
  // A cached version does not check for a subsequent native transaction timeout.
  // 同一次尝试共享版本或错误，控制库的 SKIP_GRV_CACHE 也不会关闭这层共享。
  Task<Int64Result> getReadVersion();

  // 快照读跳过普通读的自动读冲突登记，缺失键以空可选值返回。
  Task<ValueResult> get(std::string_view key, fdb_bool_t snapshot = false);
  // 将相对选择器解析到具体键，快照标志沿用点读语义。
  Task<KeyResult> getKey(const KeySelector &selector, fdb_bool_t snapshot = false);
  // 等待键观察请求完成，调用方还需安排所属事务的提交。
  Task<EmptyResult> watch(std::string_view key);

  // 查询负责该键的地址，结果不包含键对应的数据。
  Task<StringArrayResult> getAddressesForKey(std::string_view key);
  // 在两端选择器确定的范围内按限制取一批，返回记录和后续批次标志。
  Task<KeyValueArrayResult> getRange(const KeySelector &begin,
                                     const KeySelector &end,
                                     GetRangeLimits limits = GetRangeLimits(),
                                     int iteration = 0,
                                     bool snapshot = false,
                                     bool reverse = false,
                                     FDBStreamingMode streamingMode = FDB_STREAMING_MODE_SERIAL);

  // 返回键区间数据量的字节估计值。
  Task<Int64Result> getEstimatedRangeSizeBytes(const KeyRangeView &range);
  // 给定目标分块字节数，取得可供分段扫描的边界键。
  Task<KeyArrayResult> getRangeSplitPoints(const KeyRangeView &range, int64_t chunkSize);

  // 查询与给定键区间对应的 Blob 分片范围。
  Task<KeyRangeArrayResult> getBlobGranuleRanges(const KeyRangeView &range);

  // 等待客户端处理原生错误并恢复默认标志，成功后上层才可重做业务。
  Task<EmptyResult> onError(fdb_error_t err);

  // 标记本次尝试已取消，并通知原生事务终止操作。
  void cancel();
  // 丢弃本次快照和未提交变更，重放默认标志失败会触发致命日志。
  void reset();

  // Write transaction
  // 类型参数区分读写冲突区间，登记错误同步返回。
  fdb_error_t addConflictRange(const KeyRangeView &range, FDBConflictRangeType type);

  // 按操作类型解释参数字节，可用于提交时填入版本戳。
  void atomicOp(std::string_view key, std::string_view param, FDBMutationType operationType);
  // 暂存键值写入，提交结果由另一次异步调用报告。
  void set(std::string_view key, std::string_view value);
  // 将单键删除加入当前事务的变更集。
  void clear(std::string_view key);
  // 清除左闭右开区间，调用时只借用两个边界。
  void clearRange(const KeyRangeView &range);

  // 只读配置在本地拒绝提交，否则等待原生提交结果。
  Task<EmptyResult> commit();
  // 通过输出指针读取提交版本，调用者须检查返回码。
  fdb_error_t getCommittedVersion(int64_t *outVersion);
  // 查询当前事务估算大小，供判断变更规模使用。
  Task<Int64Result> getApproximateSize();
  // 异步取得本事务提交生成的版本戳字节。
  Task<KeyResult> getVersionstamp();

 private:
  // 把原生事务的销毁责任绑定到其唯一所有者。
  struct FDBTransactionDeleter {
    // 删除器本身不持有数据库或回调状态。
    constexpr FDBTransactionDeleter() noexcept = default;
    // 未成功建事务或已移交所有权时无需销毁句柄。
    void operator()(FDBTransaction *tr) const { tr ? fdb_transaction_destroy(tr) : void(); }
  };
  // 单次读版本请求的结果和等待者由独立共享对象承载。
  struct ReadVersionState;
  // 按保存顺序设置各默认标志，首个错误中断后续设置。
  fdb_error_t applyDefaultOptions();
  // 每次尝试至多发起一次原生读版本请求。
  void prefetchReadVersion();
  // 丢弃请求引用和缓存，并允许下一次尝试重新发起请求。
  void clearReadVersion();
  // 保留创建时的不可变标志表，避免重试时丢失控制读约束。
  std::shared_ptr<const TransactionOptions> transactionOptions_;
  // 原生事务由当前对象独占，重试通常复用此句柄。
  std::unique_ptr<FDBTransaction, FDBTransactionDeleter> tr_;
  // 并发首读共用一次初始化，重置或错误恢复时重新开放。
  folly::once_flag readVersionStarted_;
  // 持有本次读版本请求的原生引用，清理时先释放它。
  std::unique_ptr<FDBFuture, Int64Result::FDBFutureDeleter> readVersionFuture_;
  // 回调也持有此状态，旧回调不需要访问已重置的事务。
  std::shared_ptr<ReadVersionState> readVersion_;
  // 取消后阻止新调用直接返回先前缓存的成功版本。
  std::atomic_bool cancelled_{false};
  // 默认只在显式取版本时请求，启用后数据读也会触发。
  bool prefetchOnRead_ = false;
  // 只读库创建的事务在提交前检查此副本。
  bool readonly_ = false;
  // 保存创建阶段的首个错误，具体读写错误随各自结果返回。
  fdb_error_t error_ = 1;
};
}  // namespace fdb
}  // namespace hf3fs::kv
