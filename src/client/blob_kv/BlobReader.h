#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>

#include "client/blob_kv/BlobKVTypes.h"
#include "client/blob_kv/lib/BlobKvLibTypes.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::blob_kv {

// 读器借用打开它的客户端来复查元数据和派发外置读。
class Client;

// 从上次确认版本的查询起点算满五分钟，尚可续期的读器在下次非空外置读前探测版本。
inline constexpr auto kDefaultBlobReaderRefreshInterval = std::chrono::minutes(5);
// 从最近一次确认的探测起点算起，旧位置的读取窗口短于候选块回收宽限期。
inline constexpr auto kDefaultBlobReaderReadGrace = std::chrono::minutes(9) + std::chrono::seconds(30);

// 与库接口共用对象偏移、目标地址和字节数的范围描述。
using lib::BlobReadRange;

// 顺序读与定位读共用单键快照，须串行使用并在打开它的客户端停止前销毁读器。
/// [Experimental] Non-thread-safe, move-only sequential and stateless positional multi-range reader for one BlobKV key
/// (subject to incompatible changes). At most one read (readNext or readRanges) may be in flight at a time.
/// Must not outlive the `Client` that opened it (or `Client::stop()`); moved-from instances are unusable.
class BlobReader {
 public:
  // 销毁时释放快照，调用方须先等在途读取结束。
  ~BlobReader();
  // 禁止复制读器，以免复制同一顺序读取状态。
  BlobReader(const BlobReader &) = delete;
  // 禁止用复制赋值替换现有快照和进度。
  BlobReader &operator=(const BlobReader &) = delete;
  // 移动构造保留已有游标及累计校验状态，源对象不再可读。
  BlobReader(BlobReader &&) noexcept;
  // 移动赋值接管完整实现，目标原有状态随之释放。
  BlobReader &operator=(BlobReader &&) noexcept;

  // 返回打开时确定的对象逻辑字节数，包含尚未读取的部分。
  [[nodiscard]] uint64_t size() const noexcept;
  // 返回顺序游标到对象末尾的距离，定位读不会扣减它。
  [[nodiscard]] uint64_t remaining() const noexcept;
  // 返回记录声明的整值校验值，无需先把对象读完。
  [[nodiscard]] uint32_t crc32c() const noexcept;
  // 借用快照中按标签名索引的字符串值，引用依赖实现对象存活。
  [[nodiscard]] const std::map<std::string, std::string> &tags() const noexcept;

  // 空目标或已到末尾都返回零，失败时游标和累计校验值不变，目标可能已被改写。
  /// Read up to `dst.size()` bytes sequentially into `dst`; returns `0` at EOF.
  /// Verifies whole-value CRC32C at EOF when `verify_read_crc` is enabled.
  CoTryTask<uint64_t> readNext(std::span<uint8_t> dst, std::optional<uint64_t> timeoutUs);

  // 按对象绝对偏移填充各目标，范围描述和目标内存须保持有效直到协程完成。
  /// Read each `(offset, dst, size)` range (`pread`-style) into its caller buffer without mutating sequential cursor or
  /// CRC state. Non-empty source `[offset, offset + size)` ranges may appear in any order and may touch end-to-end, but
  /// must not overlap (`size == 0` ranges are ignored for overlap checks). Fails upfront with `kInvalidArg` (0 RPCs) if
  /// any `dst == nullptr && size != 0`, if any range exceeds `size()` (`offset > size() || size > size() - offset`), or
  /// if non-empty source ranges or output buffers overlap. On `OK`, every buffer is completely filled; on error,
  /// contents are unspecified. HDD reads verify per-ReadIO physical CRC32C; whole-value `crc32c()` is checked only by
  /// sequential `readNext` at EOF.
  CoTryTask<Void> readRanges(std::span<const BlobReadRange> ranges, std::optional<uint64_t> timeoutUs);

  void TEST_setClock(std::function<SteadyClock::time_point()> clock);

 private:
  // 由客户端在确认键存在并取得快照后构造有效读器。
  friend class Client;
  // 将快照、顺序进度和在途标记封装到同一个实现对象中。
  struct Impl;
  // 只能接管已初始化的实现，避免创建未绑定键的读器。
  explicit BlobReader(std::unique_ptr<Impl> impl);
  // 独占实现对象，内部借用的客户端仍由外部管理。
  std::unique_ptr<Impl> impl_;
};

}  // namespace hf3fs::blob_kv
