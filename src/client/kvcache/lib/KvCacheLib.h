#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

// Relative includes, so the headers also work side by side in the release's flat include/.
#include "KvCacheExport.h"
#include "SmallBytesKey.h"

namespace hf3fs::kvcache::lib {

/// Initialize the program once.
// 宿主进程调用一次以初始化 Folly，信号处理和命令行参数仍由宿主管理。
HF3FS_KVCACHE_API void init();

// ---- Blob Key ----
// 用对象键、树根键和层级描述一次定位，表名由表句柄另行提供。
struct BlobKey {
  /// For kvcache, this is a variable-length key (16B inline, heap for larger).
  // 对象标识按字节长度复制，允许内含零字节，真实客户端拒绝空键。
  SmallBytesKey key;
  /// 1. For block, it should have the parent, and if it's the root block, just leave
  ///    it empty.
  /// 2. For state, we don't keep any parent state.
  ///
  /// If exists, it would generally a 16B hashing.
  // 真实路径按 KvBlobKey::validate 要求树根键非空，根节点须填自身键，直接父键另见 WriteRequest。
  SmallBytesKey root;
  /// This depth is computed and set by engine.
  ///
  /// Currently, depth is necessary both for read and write.
  /// (root, depth) would be used to decide the chain of the key.
  // 调用方给出从根开始的层级，零表示根，读写须使用一致的选链信息。
  uint32_t depth = 0;
};

// ---- Blob Meta ----
// 查询和读取共用这份元数据，数据本体通过读请求的缓冲区交付。
struct BlobMeta {
  // 真实客户端将内部创建时间转为微秒，默认构造时尚未填入时间。
  uint64_t createTime = 0;
  // 真实客户端直接把父键字符串装入可选值，无父节点时得到空串，不能只看 has_value()。
  std::optional<std::string> parentKey;
  /// User-defined attributes as a flat list of (key, value) pairs with UNIQUE keys (guaranteed by
  /// the writer — kvcache stores them as-is, it never deduplicates). Kept as a plain vector so the
  /// caller can scan a blob's tags directly and so it can be moved out of the response without any
  /// copying. Callers that need map-like lookup over a few known keys should do a single linear
  /// scan; the tag set is small by design.
  // 接收反序列化后的属性数组，保持原顺序，键的唯一性由写方负责。
  std::vector<std::pair<std::string, std::string>> userAttrs;

  // 需要保留创建时间和父子关系时可省去属性数组的复制。
  BlobMeta copyWithoutAttrs() const {
    return BlobMeta{
        .createTime = createTime,
        .parentKey = parentKey,
    };
  }
};

/// RDMA buffer, opaque to SDK users: obtain it from KvCacheLibClient::register_io_buf() and slice
/// it with sub_slice(). In-tree code may include IoBufHandle.h for the definition.
// 公开头只暴露句柄名，注册区及所属 NUMA 节点由库内部解释。
struct IoBufHandle;

// ---- NUMA Configuration ----
// 工厂通过可选配置区分关闭 NUMA 调度和显式指定各节点。
struct NumaConfig {
  /// Per-NUMA-node CPU core lists, indexed by physical NUMA node ID.
  /// e.g. numa_cpu_cores[0] = {0,1,...,23}, numa_cpu_cores[1] = {24,...,47}.
  /// When `bind_cpu_cores` is true (default false, cold config) and at least one node lists explicit CPU cores,
  /// non-empty slots pin KvNuma executor threads to those cores, while empty slots act as inactive placeholders
  /// (no threads spawned, skipped by round-robin ops, rejected if targeted by a buffered request), preserving
  /// physical NUMA node indexing (e.g. [node0_cores, {}, node2_cores, {}]).
  /// When `bind_cpu_cores` is false or all entries are empty, all nodes fall back to numa_run_on_node(i).
  // 外层下标就是物理节点号，启用显式绑核且至少一处指定核心时，空槽不建线程。
  std::vector<std::vector<int>> numa_cpu_cores;
};

// ---- Runtime config from mgmtd ----
/// Type of the runtime config that createFromMgmtd() takes from mgmtd, and of its client session. Each application
/// has its own type, so configs, versions and sessions (`list-clients`) are kept apart.
// 取配置和建立会话共用同一应用类型，使续期沿用启动时的配置来源。
enum class RuntimeConfigType : uint8_t {
  // 选择管理端的 KVCACHE 配置及对应会话。
  KVCACHE,
  // 使用独立的 VECACHE 版本序列，复用同一套表接口。
  VECACHE,
};

// ---- Read Mode & Options ----
/// Cache access-tracking mode for read().
// 访问更新标志也参与选择元数据读取路径，关闭更新后不会为刷新时间戳而读所有副本。
enum class ReadMode : uint8_t {
  /// Normal online cache read: updates blob access timestamp and access count.
  // 正常读在元数据读取时请求更新主访问时间。
  NORMAL = 0,
  /// Read data without updating blob access timestamp or access count (e.g. offline data generation).
  // 离线读取省去访问更新标志，避免把批量扫描计入正常访问。
  WITHOUT_TOUCH = 1,
};

// 一次 read 调用中的各项共享超时和访问记录策略。
struct ReadOptions {
  /// Timeout in microseconds. 0 means no timeout (use default).
  // 正值以微秒限制底层重试时间，零沿用配置，调用线程仍会等到整批返回。
  uint64_t timeout_us = 0;
  /// Cache access-tracking mode for this read batch.
  // 省略模式时按在线访问处理。
  ReadMode mode = ReadMode::NORMAL;

  // 仅设置时间预算时显式保留正常访问语义。
  static constexpr ReadOptions withTimeout(uint64_t timeout_us) {
    return ReadOptions{.timeout_us = timeout_us, .mode = ReadMode::NORMAL};
  }
  // 为无需更新访问记录的批次同时指定时间预算。
  static constexpr ReadOptions withoutTouch(uint64_t timeout_us) {
    // 即使超时为零，也保留跳过访问更新的选择。
    return ReadOptions{.timeout_us = timeout_us, .mode = ReadMode::WITHOUT_TOUCH};
  }
};

// ---- Read Request / Response ----
// 每项指定一个读取目标及接收数据的内存区域。
struct ReadRequest {
  // 用表内键定位对象，树根与深度随键一并传入。
  BlobKey key;
  /// Data buffer. May be nullptr when reading a zero-length blob (which has no data to read into);
  /// required otherwise (a null buf for a non-empty blob gets kInvalidArg).
  /// NUMA mode: a request without a buffer carries no NUMA affinity — it is exempt from the batch
  /// NUMA validation, and a batch consisting only of such requests runs on a round-robin executor.
  // 非空句柄参与整批节点校验，空句柄能否完成读取取决于实际数据长度。
  std::shared_ptr<IoBufHandle> buf;
  /// Data length in bytes. The RDMA implementation ignores it (the actual length comes from the
  /// blob's MetaChunk); the in-memory implementation uses it as the copy upper bound, so callers
  /// should still set it to the number of bytes they expect to read.
  /// For EC blobs with RS(k,m), buf size must be at least dataLength * (k+m) / k
  /// to hold both data and parity fragments.
  // RDMA 读忽略此字段，按元数据中的原文字节数 L 为 EC 读取预留至少 ceil(L / k) × (k + m) 字节。
  uint64_t dataLength = 0;
};

// 命中后返回对象信息，未命中由外层 Result 携带错误码。
struct ReadResponse {
  // 保留创建时间、可选父键以及用户属性，供调用方检查。
  BlobMeta meta;
  // check 和 read 均返回元数据中的原文字节数，不含 EC 补齐字节和校验片。
  uint64_t dataLength = 0;
};

// ---- Write Request ----
// 一项写入同时指定数据来源、树中位置和随元数据保存的属性。
struct WriteRequest {
  // 目标键决定表内对象，不能用父键代替自身的树根信息。
  BlobKey key;
  /// Data buffer. May be nullptr when dataLength == 0 — a zero-length blob is stored as MetaChunk
  /// only (no data chunk); required otherwise (a null buf with dataLength > 0 gets kInvalidArg).
  /// NUMA mode: a request without a buffer carries no NUMA affinity — it is exempt from the batch
  /// NUMA validation, and a batch consisting only of such requests runs on a round-robin executor.
  // EC 编码会在原文之后补零并写入校验片，注册区须可写且至少有 ceil(dataLength / k) × (k + m) 字节。
  std::shared_ptr<IoBufHandle> buf;
  /// Actual data length in bytes. 0 writes a zero-length blob (metadata only, no data chunk).
  /// For EC blobs with RS(k,m), buf size must be at least dataLength * (k+m) / k
  /// to hold both data and parity fragments.
  // 只计原文字节，即使 EC 阈值设为零，空对象也走 CR，只存元数据。
  uint64_t dataLength = 0;
  // 提供父键时真实客户端要求同根且父深度小一，根节点不得指定父键。
  std::optional<BlobKey> parentKey;
  /// User-defined attributes as a flat list of (key, value) pairs with UNIQUE keys. The caller
  /// guarantees uniqueness — the list is stored and copied as-is, never validated or deduplicated.
  /// write() only COPIES this list into the internal request (it does not take ownership or move it
  /// out), so the same WriteRequest — including its tags — can be reused or retried after a failed
  /// write().
  // 转换时复制属性，失败后调用者仍可复用原列表，库不检查重复键。
  std::vector<std::pair<std::string, std::string>> userAttrs;
};

// 写删按项直接返回状态，带值接口则把失败状态放入 Result。
struct Status {
  // 默认状态的错误码为零，供成功完成且无返回值的操作使用。
  static Status ok() { return Status{}; }
  // 仅依据数值码判定成功，消息是否为空不参与判断。
  bool isOK() const { return code_ == 0; }
  // 非零码表示该项失败，可继续检查具体原因。
  bool hasError() const { return code_ != 0; }
  // 返回转换后保留的错误码，便于区分未命中和请求失败。
  int32_t code() const { return code_; }
  // 复制本次操作的说明文字，与按错误码查询通用名称相互独立。
  std::string describe() const { return message; }

  /// For uniform use with ASSERT_OK / ASSERT_ERROR macros (same interface as Result<T>).
  // 条件判断为真表示成功，与带值结果的用法一致。
  explicit operator bool() const { return isOK(); }
  // 状态本身已包含错误信息，统一接口无需另建错误对象。
  const Status &error() const { return *this; }

  // 默认零值对应成功，失败时保存内部状态码或接口生成的错误码。
  int32_t code_ = 0;
  // 持有独立的诊断文本，内部响应释放后仍可读取。
  std::string message;
};

// 只有数值码时可查询其通用名称，具体请求的上下文见 Status::describe。
HF3FS_KVCACHE_API std::string describeErrorCode(int32_t code);

// ---- Result<T> ----
// A lightweight Result type for the public API, avoiding dependency on internal Result.h.
// For void-returning operations (write/remove), Status is used directly.
// 用可选值区分成功和失败，使公共头无需引入内部结果类型。
template <typename T>
class Result {
 public:
  // 返回成功值时把对象移入结果，调用方可继续取得其所有权。
  /* implicit */ Result(T value)
      : value_(std::move(value)) {}
  // 传入状态时只保存诊断信息，值槽保持为空。
  /* implicit */ Result(Status error)
      : error_(std::move(error)) {}

  // 值槽存在才表示成功，即便所存的值本身是空指针。
  bool hasValue() const { return value_.has_value(); }
  // 错误分支看值槽是否缺失，不再检查状态码。
  bool hasError() const { return !value_.has_value(); }

  // 确认成功后取得可修改的值引用，可从中移出表句柄或响应。
  T &value() { return *value_; }
  // 只读访问同样要求值已存在，解引用前没有额外校验。
  const T &value() const { return *value_; }

  // 失败时可修改结果内保存的状态，操作不会填充值槽。
  Status &error() { return error_; }
  // 只读调用方可借用错误状态，引用的有效期受结果对象限制。
  const Status &error() const { return error_; }

  // 用于先判断结果再访问值，成功时条件为真。
  explicit operator bool() const { return hasValue(); }

  // 成功后直接解引用可取得值本身，不产生副本。
  T &operator*() { return *value_; }
  // 常量结果只允许通过解引用读取值。
  const T &operator*() const { return *value_; }
  // 通过箭头访问成功对象的成员，指针指向内部存储。
  T *operator->() { return &*value_; }
  // 常量结果返回只读指针，值缺失时不能使用。
  const T *operator->() const { return &*value_; }

 private:
  // 可选槽持有成功对象，也承担区分两条返回路径的职责。
  std::optional<T> value_;
  // 失败时保存错误码与消息，成功时此成员仍是默认状态。
  Status error_;
};

// 客户端以共享指针返回表，声明工厂接口时无需展开表实现。
class KvCacheLibTable;

// ---- Main Client (abstract interface) ----
// 将资源初始化与表操作分开，同一客户端可为多张表提供执行资源。
class HF3FS_KVCACHE_API KvCacheLibClient {
 public:
  // 通过基类释放最后一个引用时执行具体实现的清理逻辑。
  virtual ~KvCacheLibClient() = default;

  // ---- Buffer management methods, should be called after create ----

  /// Registering user's buffer to a rdma buffer
  ///
  /// Note: this requires the IBManager to be initialized before this function is called.
  /// NOTE: Takes raw pointer + size instead of std::span for ABI stability (see IO operations note).
  /// @param numa_node  NUMA node the buffer is allocated on (-1 if unspecified).
  // 注册 data 起始的 size 字节，失败返回空指针，调用方须在所有视图和切片释放后才能释放原内存。
  std::shared_ptr<IoBufHandle> register_io_buf(uint8_t *data, size_t size, int numa_node) const;
  // 按字节切片并继承父视图的节点号，须先检查范围，越界时非空句柄也可能只包装了空视图。
  std::shared_ptr<IoBufHandle> sub_slice(const IoBufHandle &handle, uint64_t offset, uint64_t length) const;

  // ---- Factory methods ----

  /// Create a real client whose runtime config is managed by mgmtd (blocking).
  ///
  /// The local launcher file (see KvCacheLauncherConfig) holds what is needed to reach mgmtd and is read once.
  /// The `configType` config published in mgmtd (see KvCacheRuntimeConfig) is fetched by bootstrap clients built
  /// from the launcher file and applied before the long-lived clients are created from it; later versions arrive
  /// through client session renewals and are applied as hot updates, including its [client] and [mgmtd].
  /// Fails if no valid config is published.
  ///
  /// Internally initializes the full infrastructure stack in order:
  ///   1. Load the launcher config, init logging
  ///   2. Start IBManager (RDMA device setup)
  ///   3. Start Monitor (optional, non-fatal if fails)
  ///   4. Bootstrap net::Client and MgmtdClient from the launcher config: fetch universal tags and the runtime
  ///      config, then stop them
  ///   5. Start net::Client and MgmtdClient from the runtime config (routing info, client session)
  ///   6. Start KvCacheClient (creates StorageClientTxn, registers routing listener)
  ///   7. Create NUMA executors if requested
  ///
  /// All components are owned by the returned client (and kept alive by its tables), and torn down in reverse
  /// order on shutdown().
  ///
  /// @param launcherPath  Path to the launcher TOML file.
  /// @param configType    Runtime config to use, also the type of the client session.
  /// @param numaConfig    Per-NUMA executors; when `bind_cpu_cores` is true (default false, cold config) and at least
  ///                      one node lists CPU cores, non-empty slots bind to those cores and empty slots are inactive
  ///                      placeholders; otherwise all nodes fall back to numa_run_on_node(). std::nullopt for none.
  // 阻塞读取启动文件并按应用类型拉取有效配置，可选的节点执行组在客户端启动后创建。
  static Result<std::shared_ptr<KvCacheLibClient>> createFromMgmtd(const std::string &launcherPath,
                                                                   RuntimeConfigType configType,
                                                                   const std::optional<NumaConfig> &numaConfig);

  /// Create a real client from one local TOML config file (blocking).
  ///
  /// Deprecated, for debugging only: use createFromMgmtd(). The file is polled for hot updates, and the client
  /// session is a CLIENT one, so mgmtd neither delivers its config nor shows this instance's config version.
  /// @param configPath  Path to TOML config file (see KvCacheLibConfig.h for schema).
  /// @param numaConfig  See createFromMgmtd().
  // 本地调试入口只轮询指定文件，管理端会话不负责下发运行配置。
  [[deprecated("For debugging only, use createFromMgmtd()")]] static Result<std::shared_ptr<KvCacheLibClient>> create(
      const std::string &configPath,
      const std::optional<NumaConfig> &numaConfig);

  /// Create an in-memory client for testing. No IB/net/mgmtd needed; tables of any name can be opened.
  /// @param numaNodeCount  Number of NUMA nodes to simulate.
  // 测试入口按给定节点数模拟内存客户端，无需连接管理端。
  static std::shared_ptr<KvCacheLibClient> createInMemory(int numaNodeCount);

  // ---- Tables and config ----

  /// Open a table for IO; a client may have any number of tables. Fails if the table is not in the current table
  /// configs (kvcache.table_configs).
  // 真实客户端按当前表快照检查名称，成功句柄仍会在每批操作时重新解析表。
  virtual Result<std::shared_ptr<KvCacheLibTable>> open_table(const std::string &name) = 0;

  /// The top-level [app] table of the runtime config in effect, as TOML with its keys at the top level
  /// (`[app.server]` becomes `[server]`); any structure is allowed. KvCacheLib does not interpret it: the
  /// application parses and validates it. A published version is applied as a whole, so [app] changes only
  /// together with the rest of the config and cannot be updated on its own; callers poll it and compare parsed values
  /// (the text is re-serialized, so it carries no formatting or comments). [app] follows the config the version's
  /// validation accepted; KvCacheClient may still keep its previous table snapshot (see README), so a table named in
  /// [app] may not open yet. Empty if the config has no [app], and for clients from create() or createInMemory().
  /// Thread-safe.
  // 返回最近接受的应用配置副本，调用方自行解析，表快照是否可用要另查。
  virtual std::string app_config() const = 0;

  /// Shutdown and release all resources (also called by destructor). Must not run concurrently with IO of its
  /// tables; IO started afterwards fails with kNotInitialized.
  /// Tears down in reverse order: KvCacheClient -> MgmtdClient -> net::Client -> IBManager -> Monitor.
  // 关闭前须停止开表并等在途操作结束，关闭时先停管理端回调，再由缓存客户端注销路由监听器。
  virtual void shutdown() = 0;
};

// ---- Table (abstract interface) ----
/// IO on one table, from KvCacheLibClient::open_table(). Holds only the client and the name, so it follows hot
/// updates of the table configs. Thread-safe.
// 每个句柄固定一张表的名称，真实实现通过共享客户端跟随配置更新。
class HF3FS_KVCACHE_API KvCacheLibTable {
 public:
  // 释放表时归还客户端引用，其他表仍可继续持有同一客户端。
  virtual ~KvCacheLibTable() = default;

  // 返回句柄内部的名称引用，使用期间须保持表存活。
  virtual const std::string &name() const = 0;

  // ---- IO operations ----
  // Virtual methods take (pointer, count) instead of std::span for shared-library ABI stability.

  /// Check blob metadata without reading data (blocking).
  /// @param timeout_us  Timeout in microseconds. 0 means no timeout (use default).
  ///
  /// Note: not found will return ChunkNotFound status.
  // 仅读元数据也会请求更新辅助访问时间，未命中按输入位置返回 kChunkNotFound。
  virtual std::vector<Result<ReadResponse>> check(const BlobKey *keys, size_t count, uint64_t timeout_us) = 0;

  /// Batch read (blocking). ReadRequest::buf must be set unless the blob is zero-length;
  /// ReadRequest::dataLength is ignored by the RDMA implementation and used as the copy upper
  /// bound by the in-memory one (see ReadRequest).
  /// @param options  Per-call execution options (timeout and ReadMode).
  ///
  /// Note: not found will return ChunkNotFound status.
  // 返回后只取成功项缓冲区的前 ReadResponse::dataLength 个字节，失败项也可能已写入探读数据。
  virtual std::vector<Result<ReadResponse>> read(ReadRequest *reqs, size_t count, const ReadOptions &options) = 0;

  /// Batch write (blocking).
  /// @param timeout_us  Timeout in microseconds. 0 means no timeout (use default).
  // 调用期间须保持请求和原文有效，返回后逐项检查状态，同批写入不保证一起成功或回滚。
  virtual std::vector<Status> write(WriteRequest *reqs, size_t count, uint64_t timeout_us) = 0;

  /// Batch remove (blocking).
  /// @param timeout_us  Timeout in microseconds. 0 means no timeout (use default).
  // 按键强删仍受访问时间保护，成功表示删掉了可见版本，残留的 EC 分片可能还需后续回收。
  virtual std::vector<Status> remove(const BlobKey *keys, size_t count, uint64_t timeout_us) = 0;

  // 让连续键区间复用同一查询入口，保持区间顺序。
  std::vector<Result<ReadResponse>> check(std::span<const BlobKey> keys, uint64_t timeout_us) {
    // 传递首地址和元素个数，查询预算仍以微秒计。
    return check(keys.data(), keys.size(), timeout_us);
  }
  // 接受可写请求区间，读模式对整个区间生效。
  std::vector<Result<ReadResponse>> read(std::span<ReadRequest> reqs, const ReadOptions &options) {
    // 将原区间及选项转交虚函数，数据仍写入各项指定的缓冲区。
    return read(reqs.data(), reqs.size(), options);
  }
  // 让连续写请求共用一次阻塞调用，调用方保留请求所有权。
  std::vector<Status> write(std::span<WriteRequest> reqs, uint64_t timeout_us) {
    // 以请求个数传递区间大小，数据字节数由每项单独指定。
    return write(reqs.data(), reqs.size(), timeout_us);
  }
  // 从只读键区间发起按键删除，调用方无需构造内部键数组。
  std::vector<Status> remove(std::span<const BlobKey> keys, uint64_t timeout_us) {
    // 将区间边界和时间预算传给实现，原样返回逐键状态。
    return remove(keys.data(), keys.size(), timeout_us);
  }
};

}  // namespace hf3fs::kvcache::lib
