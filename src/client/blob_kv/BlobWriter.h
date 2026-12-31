#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>

#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::blob_kv {

// 写入器借用打开它的客户端，后续分配缓冲和提交都依赖该实例。
class Client;

// 暂存上限为四块的数据容量，恰好装满可等下次追加或提交再刷出。
/// Number of full chunks (~64 MiB at 16 MiB chunk_size) buffered before flushing a concurrent HDD batch.
inline constexpr uint32_t kBlobWriterFlushChunks = 4;

// 首次准备刷出分片后共用十分钟窗口，后续调用不能重新起算。
/// Maximum elapsed time from the first HDD flush through `commit()` (10 min fits comfortably within
/// maintenance defaults `pending.settle_unclosed_after = 30 min` and `leak_sweep.min_age = 1 day`).
inline constexpr auto kBlobWriterMaxUploadWindow = std::chrono::minutes(10);

// 打开时复制选项，后续追加不能逐段改变标签或覆盖策略。
/// [Experimental] Options for `Client::openWrite` (subject to incompatible changes).
struct BlobWriteOptions {
  // 标签随键记录发布，走 HDD 时还写入各分片的尾记录。
  std::map<std::string, std::string> tags;
  // 允许覆盖时按时间戳仲裁，关闭覆盖时先查活键并在发布时再次检查。
  bool overwrite = true;
};

// 一个句柄只顺序写一个已知总长的键，客户端停止前应完成提交或放弃。
/// [Experimental] Non-thread-safe, move-only sequential writer for one BlobKV key of known total size
/// (subject to incompatible changes).
/// Buffers up to `kBlobWriterFlushChunks` chunks (~64 MiB), writes one SSD Allocation before the first HDD flush,
/// streams chunks to HDD within `kBlobWriterMaxUploadWindow` (10 min, shared end-to-end deadline with `commit()`),
/// and publishes the SSD `KeyRecord` on `commit()`.
/// Must not outlive the `Client` that opened it (or `Client::stop()`); moved-from instances are unusable.
class BlobWriter {
 public:
  // 析构只释放本地状态，不会发起异步关闭。
  ~BlobWriter();
  // 禁止两个副本分别推进同一组分片。
  BlobWriter(const BlobWriter &) = delete;
  // 禁止复制赋值共享同一份分配记录。
  BlobWriter &operator=(const BlobWriter &) = delete;
  // 移动后仅接收方能继续操作，原句柄不再持有实现。
  BlobWriter(BlobWriter &&) noexcept;
  // 移动赋值会析构接收方原有实现，应先处理原上传。
  BlobWriter &operator=(BlobWriter &&) noexcept;

  // 返回声明的逻辑字节数，提交时必须精确匹配。
  /// Expected total logical size declared at `openWrite()`.
  [[nodiscard]] uint64_t size() const noexcept;
  // 包含仍在暂存区的字节，不能据此判断 HDD 写入进度。
  /// Total logical bytes accepted by `write()` so far.
  [[nodiscard]] uint64_t writtenBytes() const noexcept;
  // 仅提交成功或放弃完成返回真，失败后仍可调用 abort。
  /// Whether `commit()` succeeded or `abort()` has completed cleanup.
  [[nodiscard]] bool isFinished() const noexcept;

  // 借用输入直到协程返回，超出剩余长度会整次拒绝并保留原进度。
  /// Append bytes sequentially; buffers up to `kBlobWriterFlushChunks` chunks before flushing to HDD.
  /// Any failure other than byte-count overflow leaves the writer unusable (not retryable); call `abort()` to
  /// promptly close any open Allocation.
  CoTryTask<void> write(std::span<const uint8_t> data, std::optional<uint64_t> timeoutUs);

  // 补齐声明长度后用本次微秒预算提交，分片路径还受上传窗口限制。
  /// Flush remaining buffered bytes, publish KeyRecord (LWW), and close the Allocation.
  /// Must be called after writing exactly `size()` bytes and within `kBlobWriterMaxUploadWindow` of the first HDD
  /// flush. Any failure other than byte-count mismatch leaves the writer unusable (not retryable); call `abort()` to
  /// promptly close any open Allocation.
  CoTryTask<void> commit(std::optional<uint64_t> timeoutUs);

  // 丢弃暂存数据，用独立超时尝试关闭仍持有版本的分配记录，失败可再试。
  /// Close any open Allocation as wholly unpublished so maintenance reclaims written HDD chunks after
  /// `pending_timeout_s`; idempotent once cleanup succeeds.
  CoTryTask<void> abort(std::optional<uint64_t> timeoutUs);

  void TEST_setClock(std::function<SteadyClock::time_point()> clock);

 private:
  // 客户端用预检后的表配置和分片计划构造句柄。
  friend class Client;
  // 隐藏异步写入所需的状态、缓冲和分配版本。
  struct Impl;
  // 接管打开操作构造的唯一实现。
  explicit BlobWriter(std::unique_ptr<Impl> impl);
  // 在途协程引用此实现，操作返回前不得销毁它。
  std::unique_ptr<Impl> impl_;
};

}  // namespace hf3fs::blob_kv
