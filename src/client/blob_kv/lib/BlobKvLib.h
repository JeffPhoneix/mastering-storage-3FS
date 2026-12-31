#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "BlobKvLibTypes.h"

namespace hf3fs::blob_kv::internal {
// 允许仓内适配层通过表句柄使用内部读计划，独立于公开 SDK 接口。
struct TableAccess;
}  // namespace hf3fs::blob_kv::internal

namespace hf3fs::blob_kv::lib {

// 固定表身份和配置的共享句柄。
class Table;
// 建表与开表共用的状态及可选句柄。
struct TableResult;
// 在查键和取值之间移交读计划。
class PreparedBatchGet;
// 保存单键快照与顺序读取位置。
class BlobReader;
// 区分打开失败、键不存在和取得读句柄。
struct OpenBlobResult;
// 把顺序读状态与实际读取字节数一起返回。
struct BlobReadResult;
// 按声明总长度分次接收一个键的值。
class BlobWriter;
// 携带打开写入的状态及可选写句柄。
struct OpenWriteResult;

/// Synchronous C++ facade and owner for the BlobKV client runtime.
///
/// Owns process-facing client resources (net, mgmtd sessions, executor binding)
/// and the async blob_kv::Client. Frontends only translate their request types
/// and call these blocking methods.
// 同步客户端共享一套运行资源，阻塞等待内部协程产生结果。
class HF3FS_BLOB_KV_API BlobKvLibClient {
 public:
  // 从服务配置路径加载集群配置并初始化客户端，初始化失败可能抛出异常。
  explicit BlobKvLibClient(const std::string &configPath);
  // 释放自身引用，仍有表或读写句柄时运行时可继续存活。
  ~BlobKvLibClient();

  // 禁止复制管理运行时的客户端，表句柄另行共享其实现。
  BlobKvLibClient(const BlobKvLibClient &) = delete;
  // 禁止用另一客户端覆盖当前的资源管理入口。
  BlobKvLibClient &operator=(const BlobKvLibClient &) = delete;

  /// Create in the configured placement. Existing names are rejected.
  /// A failed create may have committed; callers can explicitly open the name.
  // 用默认选项创建新表，超时参数以微秒计，省略或传零使用配置默认值并受上限约束。
  TableResult createTable(std::string_view name, std::optional<uint64_t> timeoutUs);
  /// [Experimental] Overload accepting `CreateTableOptions` (subject to incompatible changes).
  // 指定内联与键长选项，同名冲突会失败，结果不确定时可按名打开核实身份。
  TableResult createTable(std::string_view name, const CreateTableOptions &options, std::optional<uint64_t> timeoutUs);
  /// A missing or deleted table fails with kChunkNotFound. An archived table opens read-only: its puts and deletes fail
  /// with kReadOnlyMode. Operators archive and delete tables; an open Table keeps the state it was opened with.
  // 打开时检查目录状态与可读特性，已删除的表不可见，归档表仅供读取。
  TableResult openTable(std::string_view name, std::optional<uint64_t> timeoutUs);

  /// Stop this client's resources. The last SDK client also stops IB if the SDK
  /// started it; a host-provided IB runtime remains the host's responsibility.
  /// Invalidates all Table handles. Call before process exit, with no requests
  /// in flight through either Client or Table. Idempotent.
  // 调用方须先结束所有在途操作，显式关闭会让共享运行时的句柄失效，可重复关闭。
  void close();

 private:
  // 表实现持有客户端实现，表操作可继续使用同一执行器。
  friend class Table;
  // 读句柄需要保留内部读者所借用的客户端。
  friend class BlobReader;
  // 写句柄要在跨次追加和提交之间保留客户端。
  friend class BlobWriter;
  // 把网络、管理会话和协程执行细节隔离在实现文件内。
  struct Impl;
  // 所有句柄释放后析构运行时，显式关闭仍可提前停止服务。
  std::shared_ptr<Impl> impl_;
};

/// Fixed table identity sharing the client's runtime. Releasing a handle never
/// deletes the table; the last owner releases the runtime unless explicitly closed.
// 复制表句柄共享同一份打开时的配置与权限判断，释放句柄不会删除表。
class HF3FS_BLOB_KV_API Table {
 public:
  // 借用表实现保存的信息，最后一个持有者释放后引用失效。
  const TableInfo &info() const;
  // Export raw (pointer, count) methods across the .so boundary rather than std::span by value
  // because GCC 10 (Ubuntu 20.04) and GCC 11+ (Ubuntu 22.04/24.04) use reversed std::span layouts.
  /// overwrite=false rejects live values but may replace older tombstones.
  /// overwrite=true uses timestamp LWW; losing to a live value succeeds without writing.
  // 同步提交 count 项，覆盖策略对整批有效，返回顺序与请求一致。
  std::vector<PutResult> batchPut(const PutRequest *reqs,
                                  size_t count,
                                  bool overwrite,
                                  std::optional<uint64_t> timeoutUs);
  // 按下标取回各键结果，metaOnly 为真时只返回元数据和逻辑大小。
  std::vector<GetResult> batchGet(const GetRequest *reqs,
                                  size_t count,
                                  bool metaOnly,
                                  std::optional<uint64_t> timeoutUs);
  /// Two-phase `batchGet` for reading full values directly into caller-allocated output buffers.
  /// Phase 1 looks up key metadata on SSD and plans value sizes; attach destination buffers via
  /// `PreparedBatchGet::setOutputBuffer`, then pass the object to `finishBatchGet` on the same `Table`.
  // 先查键并确定各项长度，传入的超时预算也用于后续取值。
  PreparedBatchGet prepareBatchGet(const GetRequest *reqs, size_t count, std::optional<uint64_t> timeoutUs);
  /// Phase 2 of two-phase `batchGet`: reads values into attached buffers (or `GetResult::data` for
  /// unattached slots and missing-Blob re-read replacements).
  /// For each item with `res.status.ok() && res.found`:
  /// - `res.size == 0`: empty value.
  /// - `res.size > 0 && res.data.empty()`: `res.size` bytes were written directly into the attached buffer.
  /// - `res.size > 0 && !res.data.empty()`: payload (`res.data.size() == res.size`) is returned in `res.data`
  ///   (either no buffer was attached, or a missing-Blob re-read replaced the value; a re-read `res.size` may
  ///   differ from Phase-1 `valueSize(index)`, or yield `!res.found` if the key was deleted).
  // 消费同一表实现生成的计划，重读可能改变长度或命中状态，应以最终结果选择数据来源。
  std::vector<GetResult> finishBatchGet(PreparedBatchGet prepared);
  // 按键写入墓碑，逐项报告是否替换活值，归档表拒绝删除。
  std::vector<DeleteResult> batchDelete(const DeleteRequest *reqs, size_t count, std::optional<uint64_t> timeoutUs);

  /// [Experimental] Open a key for sequential or positional range reading (subject to incompatible changes).
  // 按键打开读快照，成功但没有读句柄表示未命中。
  OpenBlobResult openBlob(std::string_view key, std::optional<uint64_t> timeoutUs);

  /// [Experimental] Open a key of known `totalSize` for sequential chunked writing (subject to incompatible changes).
  // 以总字节数和写选项规划单键上传，取得句柄后仍须显式提交。
  OpenWriteResult openWrite(std::string_view key,
                            uint64_t totalSize,
                            const BlobWriteOptions &options,
                            std::optional<uint64_t> timeoutUs);

 private:
  // 客户端在目录记录校验通过后才能封装表句柄。
  friend class BlobKvLibClient;
  // 两阶段读需要持有表实现以保持配置引用有效。
  friend class PreparedBatchGet;
  // 仓内接口直接使用表标识和配置，调用方须自行维持表的生命周期。
  friend struct internal::TableAccess;  // In-tree entry points that are not part of the SDK.
  // 隐藏目录快照、只读原因及客户端所有权。
  struct Impl;
  // 只允许内部入口从已建立的共享实现构造表。
  HF3FS_BLOB_KV_NO_EXPORT explicit Table(std::shared_ptr<Impl> impl);
  // 同一实现的副本可互相完成两阶段读，重新开表会得到另一实现。
  std::shared_ptr<Impl> impl_;
};

// 创建和打开均通过此结果交付可用表。
struct TableResult {
  // 失败时说明目录操作或配置校验的错误。
  Status status;
  // 仅成功时持有句柄，调用方检查状态后再取表。
  std::optional<Table> table;  // Present on success.
};

/// Non-thread-safe, move-only state between `Table::prepareBatchGet` and `Table::finishBatchGet`.
/// Retains the table handle's immutable config until `finishBatchGet` completes; invalidated by
/// `BlobKvLibClient::close()`. Moved-from instances are empty (`size() == 0`, `valueSize(...) == 0`).
// 单个读计划只可移动，绑定输出与完成读取须串行执行。
class HF3FS_BLOB_KV_API PreparedBatchGet {
 public:
  // 放弃计划会释放内部结果，不会代为执行第二阶段。
  ~PreparedBatchGet();
  // 禁止复制带有外部目标地址的计划。
  PreparedBatchGet(const PreparedBatchGet &) = delete;
  // 禁止让两份计划共享同一批待填充的槽位。
  PreparedBatchGet &operator=(const PreparedBatchGet &) = delete;
  // 转移计划后，源对象按空批次查询。
  PreparedBatchGet(PreparedBatchGet &&) noexcept;
  // 接管新计划时释放目标对象原先持有的计划。
  PreparedBatchGet &operator=(PreparedBatchGet &&) noexcept;

  /// Number of requests in the prepared batch (matches `count` passed to `prepareBatchGet`).
  // 返回请求项数，整批参数无效时仍保留原始数量。
  [[nodiscard]] size_t size() const noexcept;
  /// Logical size of the value `finishBatchGet` plans to read for `index`; 0 when nothing will be read
  /// (missing key, empty value, per-item/batch error, or out-of-range `index`).
  // 查询下标对应的计划长度，零也可能表示失败或越界，最终状态由完成阶段提供。
  [[nodiscard]] uint64_t valueSize(size_t index) const noexcept;
  /// Attach a caller-owned destination buffer for `index`. `dst` must hold `size == valueSize(index)` bytes
  /// and remain valid until `Table::finishBatchGet` returns; a size mismatch fails the item with `kInvalidArg`.
  /// No-op when `valueSize(index) == 0`. Both HDD and SSD-inline values write directly into `dst`; a rare
  /// missing-Blob re-read falls back to returning the replacement payload in `GetResult::data`.
  // 借用恰好匹配计划长度的缓冲区直到完成返回，长度不符仅使该项失败。
  void setOutputBuffer(size_t index, uint8_t *dst, size_t size);

 private:
  // 表负责创建计划并在完成前核对归属。
  friend class Table;
  // 实现同时保存表引用和读计划，也可保存整批参数错误。
  struct Impl;
  // 由准备阶段交付唯一所有权，外部无需构造内部读状态。
  HF3FS_BLOB_KV_NO_EXPORT explicit PreparedBatchGet(std::unique_ptr<Impl> impl);
  // 移动后指针为空，不能再次消费原计划。
  std::unique_ptr<Impl> impl_;
};

/// [Experimental] Result of `BlobReader::readNext` (subject to incompatible changes).
// 一次顺序读取的完成结果。
struct BlobReadResult {
  // 读取或校验失败时应忽略目标缓冲区内容。
  Status status;
  // 仅成功时表示有效字节数，非空目标读到零字节才表示到达末尾。
  uint64_t bytesRead = 0;  // 0 with status.ok() indicates EOF (when dst is non-empty).
};

/// [Experimental] Non-thread-safe, move-only sequential and stateless positional multi-range reader for one BlobKV key
/// (subject to incompatible changes). At most one read (`readNext` or `readRanges`) may be in flight at a time.
/// Invalidated by `BlobKvLibClient::close()`; moved-from instances are unusable.
// 读句柄独占一个键的快照，同一时刻只允许一次顺序读或区间读。
class HF3FS_BLOB_KV_API BlobReader {
 public:
  // 释放快照及其对客户端运行时的引用。
  ~BlobReader();
  // 禁止复制同一顺序游标和校验进度。
  BlobReader(const BlobReader &) = delete;
  // 禁止通过赋值共享可变读状态。
  BlobReader &operator=(const BlobReader &) = delete;
  // 移交当前进度后不可再用源对象发起读取。
  BlobReader(BlobReader &&) noexcept;
  // 替换原快照并接收另一读者的当前位置。
  BlobReader &operator=(BlobReader &&) noexcept;

  /// Logical value size in bytes.
  // 返回快照所代表的完整值长度，单位为字节。
  [[nodiscard]] uint64_t size() const noexcept;
  /// Unread bytes remaining for sequential `readNext` until EOF (unaffected by `readRanges`).
  // 仅顺序读推进位置，区间读不消耗剩余字节。
  [[nodiscard]] uint64_t remaining() const noexcept;
  /// Expected whole-value CRC32C from key metadata.
  // 取得键记录保存的整值预期校验码。
  [[nodiscard]] uint32_t crc32c() const noexcept;
  /// User tags attached to the key.
  // 借用读快照里的标签，引用依赖该实现继续存活。
  [[nodiscard]] const std::map<std::string, std::string> &tags() const noexcept;
  /// Read up to `size` bytes sequentially into `dst`; verifies `crc32c()` at EOF when enabled.
  /// Prefer large reads (e.g., 64 MiB) to amortize HDD RPC overhead.
  // 最多填充 size 字节，失败不推进游标，目标内存须保持有效直到返回。
  BlobReadResult readNext(uint8_t *dst, size_t size, std::optional<uint64_t> timeoutUs);
  /// Read each `(offset, dst, size)` range (`pread`-style) into its caller buffer without mutating sequential cursor or
  /// CRC state. Non-empty source `[offset, offset + size)` ranges may appear in any order and may touch end-to-end, but
  /// must not overlap (`size == 0` ranges are ignored for overlap checks). Fails upfront with `kInvalidArg` (0 RPCs) if
  /// `count != 0 && ranges == nullptr`, if any `dst == nullptr && size != 0`, if any range exceeds `BlobReader::size()`
  /// (`offset > BlobReader::size() || size > BlobReader::size() - offset`), or if non-empty source ranges or output
  /// buffers overlap. On `OK`, every buffer is completely filled; on error, contents are unspecified. HDD reads verify
  /// per-ReadIO physical CRC32C; whole-value `crc32c()` is checked only by sequential `readNext` at EOF.
  // 按给定偏移完整读取各段，源区间和目标区间各自不得重叠，失败时不能依赖部分输出。
  Status readRanges(const BlobReadRange *ranges, size_t count, std::optional<uint64_t> timeoutUs);

 private:
  // 表在命中键后封装内部读快照。
  friend class Table;
  // 保留内部读者与它依赖的运行时。
  struct Impl;
  // 只接收已经打开的读者，避免暴露无快照的构造方式。
  HF3FS_BLOB_KV_NO_EXPORT explicit BlobReader(std::unique_ptr<Impl> impl);
  // 唯一持有顺序游标和累计校验状态，移动后置空。
  std::unique_ptr<Impl> impl_;
};

/// [Experimental] Result of `Table::openBlob` (subject to incompatible changes).
// 打开读者时，操作状态与是否存在活值分别表达。
struct OpenBlobResult {
  // 查键或解析失败通过状态返回。
  Status status;
  // 成功且有活值才携带读者，空值也可以打开。
  std::optional<BlobReader> reader;  // Present when status.ok() and the key exists.
};

/// [Experimental] Non-thread-safe, move-only sequential writer for one BlobKV key (subject to incompatible changes).
/// Streams data to HDD chunks on `write()` and publishes SSD metadata atomically on `commit()`.
/// Invalidated by `BlobKvLibClient::close()`; moved-from instances are unusable.
// 单键写句柄串行接收字节，提交才尝试发布键记录。
class HF3FS_BLOB_KV_API BlobWriter {
 public:
  // 析构不会自动提交或主动中止，未收尾的分配记录可能留待后台处理。
  ~BlobWriter();
  // 禁止复制一份上传的暂存数据与分配状态。
  BlobWriter(const BlobWriter &) = delete;
  // 禁止复制赋值产生第二个提交入口。
  BlobWriter &operator=(const BlobWriter &) = delete;
  // 移交上传进度，源对象此后不可继续写入。
  BlobWriter(BlobWriter &&) noexcept;
  // 接管另一上传前会释放原实现，原上传需要主动收尾时应先中止。
  BlobWriter &operator=(BlobWriter &&) noexcept;

  /// Expected total logical size declared at `openWrite()`.
  // 返回打开时声明的总字节数，提交要求累计输入与之相等。
  [[nodiscard]] uint64_t size() const noexcept;
  /// Total logical bytes accepted by `write()` so far.
  // 累计已接收的字节包括尚在内存中暂存的部分。
  [[nodiscard]] uint64_t writtenBytes() const noexcept;
  /// Whether `commit()` succeeded or `abort()` has completed cleanup.
  // 仅提交或中止成功才算结束，失败状态也返回假。
  [[nodiscard]] bool isFinished() const noexcept;

  /// Append bytes sequentially; prefer large writes (e.g., 64 MiB) to amortize HDD RPC overhead.
  /// Any failure other than byte-count overflow leaves the writer unusable (not retryable); call `abort()` to
  /// promptly close any open Allocation.
  // 按顺序追加 size 字节，超过剩余额度会被拒绝，追加成功不代表键已可见。
  Status write(const uint8_t *data, size_t size, std::optional<uint64_t> timeoutUs);
  /// Flush remaining buffered bytes and publish key metadata atomically.
  /// The whole upload must finish within 10 minutes of the first HDD flush; once it elapses, the next flushing
  /// `write()` or `commit()` fails with `kTimeout`.
  /// Any failure other than byte-count mismatch leaves the writer unusable (not retryable); call `abort()` to
  /// promptly close any open Allocation.
  // 字节不足时可补齐再提交，分片上传的期限从首次刷写开始计算。
  Status commit(std::optional<uint64_t> timeoutUs);
  /// Close any open Allocation as wholly unpublished so maintenance reclaims written HDD chunks after
  /// `pending_timeout_s`; idempotent once cleanup succeeds.
  // 丢弃暂存字节并尝试关闭仍持有的分配记录，不能撤销已提交的写入。
  Status abort(std::optional<uint64_t> timeoutUs);

 private:
  // 表在检查写权限并完成规划后交付写句柄。
  friend class Table;
  // 隐藏分片计划、暂存区及分配记录的状态。
  struct Impl;
  // 仅从内部已打开的写者构造公开句柄。
  HF3FS_BLOB_KV_NO_EXPORT explicit BlobWriter(std::unique_ptr<Impl> impl);
  // 独占上传进度，移动后源对象不再持有实现。
  std::unique_ptr<Impl> impl_;
};

/// [Experimental] Result of `Table::openWrite` (subject to incompatible changes).
// 打开写入只交付上传入口，最终状态由后续提交或中止给出。
struct OpenWriteResult {
  // 只读、规划失败或禁止覆盖时发现活键均通过此状态返回。
  Status status;
  // 打开成功才有写者，调用方随后负责追加与收尾。
  std::optional<BlobWriter> writer;  // Present when status.ok().
};

}  // namespace hf3fs::blob_kv::lib
