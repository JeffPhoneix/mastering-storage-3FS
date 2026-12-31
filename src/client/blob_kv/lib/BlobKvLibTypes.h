#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace hf3fs::blob_kv::lib {

// The library is built with hidden visibility, so only HF3FS_BLOB_KV_API declarations are exported. A class nested in
// an exported class inherits its visibility; HF3FS_BLOB_KV_NO_EXPORT keeps such private implementation classes hidden.
// 共享库默认隐藏符号，公开入口用此宏显式请求导出。
#ifndef HF3FS_BLOB_KV_API
#if defined(__GNUC__) || defined(__clang__)
#define HF3FS_BLOB_KV_API __attribute__((visibility("default")))
#else
#define HF3FS_BLOB_KV_API
#endif
#endif

// 嵌套实现类会继承外层可见性，用此宏把实现细节留在库内。
#ifndef HF3FS_BLOB_KV_NO_EXPORT
#if defined(__GNUC__) || defined(__clang__)
#define HF3FS_BLOB_KV_NO_EXPORT __attribute__((visibility("hidden")))
#else
#define HF3FS_BLOB_KV_NO_EXPORT
#endif
#endif

/// Stable, standard-library-only status exposed by the released C++ facade.
/// Internal hf3fs::Status and Result<T> types do not cross the SDK boundary.
// SDK 用数值和自有字符串传递操作结果，调用方无需持有内部错误对象。
struct Status {
  // 默认构造表示成功，失败时保留内部状态码供程序判断。
  int32_t code = 0;
  // 保存错误说明，调用方应按代码判断结果，不依赖文案格式。
  std::string message;

  // 零码只说明操作成功，读键是否命中还要检查 found。
  [[nodiscard]] bool ok() const noexcept { return code == 0; }
};

/// Whether a Status code is transient: calling again with a new timeout may succeed. The SDK has
/// already retried such errors within the request deadline; non-retryable errors (invalid
/// arguments, corruption, no space, ChunkAlreadyExists, StaleVersion, a missing table, writes to an archived table, bad
/// configuration and unknown codes) need a fixed request or an operator.
///
/// Retryable does not mean safe to repeat: a timed-out write may already have taken effect, and an
/// overwrite=false retry can then report ChunkAlreadyExists. Retry only the failed items of a batch.
// 批量重试只选失败项，超时写可能已生效，禁止覆盖时重发可能得到 kChunkAlreadyExists。
[[nodiscard]] HF3FS_BLOB_KV_API bool isRetryable(int32_t code) noexcept;

// 一项写入提供表内键、借用的值字节和随键保存的标签。
struct PutRequest {
  // 与表 UUID 一起定位键记录，长度按该表的字节上限校验。
  std::string key;
  /// The buffer [data, data + size) must remain valid and unmodified until the
  /// synchronous batchPut call returns. data may be null only when size is 0.
  // 只传递首地址，调用方须保持内容不变直到同步批写返回。
  const uint8_t *data = nullptr;
  // 值的逻辑字节数，零表示写入空值，此时允许空指针。
  uint64_t size = 0;
  // 标签随键记录保存，也占用内联值所在的元数据空间。
  std::map<std::string, std::string> tags{};
};

// 批写按输入下标返回状态，同键的多项可共享一次发布裁决。
struct PutResult {
  // 允许覆盖时，已有活值的时间戳相同或更新就保留旧值并返回成功。
  Status status;
};

// 单个读请求只选键，是否取值由整批的 metaOnly 参数决定。
struct GetRequest {
  // 在当前表内查找此键，墓碑按未命中返回。
  std::string key;
};

// 一项读取先区分失败与未命中，再按读取方式确定值的存放位置。
struct GetResult {
  // 失败时先处理错误，默认的 found 不能作为键不存在的证据。
  Status status;
  // 成功且命中时为真，零字节的活值也算命中。
  bool found = false;
  /// Value bytes; empty for empty values, meta-only reads, and values written directly into a
  /// caller-attached `PreparedBatchGet` output buffer.
  // 缺块后重读得到的非空新值存放在这里，即使调用方已为原值绑定等长缓冲区。
  std::vector<uint8_t> data;
  // 键记录中的整值 CRC32C，不能用来直接校验某个局部切片。
  uint32_t crc32 = 0;
  // 命中时从键记录转移的用户标签，只查元数据也能取得。
  std::map<std::string, std::string> tags;
  /// Logical value size in bytes, including meta-only reads; valid when status.ok() && found.
  // 成功命中后的逻辑字节数，不能用 data 的长度代替。
  uint64_t size = 0;
};

// 每项删除按键参与时间戳裁决，不需要调用方提供旧值。
struct DeleteRequest {
  // 内层用表标识和此键构造写入墓碑的元数据块标识。
  std::string key;
};

// 删除结果区分请求失败、成功但未替换活值及成功删除活值。
struct DeleteResult {
  // 先检查状态再统计删除数，避免把失败计为未命中。
  Status status;
  /// True when the LWW delete replaced a live value with a tombstone.
  // 仅当本次墓碑覆盖活值时为真，不表示底层数据块已回收。
  bool found = false;
};

// 供调用方查看建表或开表时取得的目录信息。
struct TableInfo {
  // 表 UUID 的十六进制表示，可区分同名重建的表。
  std::string id;  // UUID in canonical hexadecimal form.
  // 创建或打开时目录记录中的表名。
  std::string name;
  // 建表时记录的 UTC 微秒时间戳，打开时沿用原值。
  uint64_t createdAtUs = 0;
};

/// [Experimental] Options for `BlobKvLibClient::createTable` (subject to incompatible changes).
// 建表选项在写目录前应用，涉及存储格式的能力也写入表记录。
struct CreateTableOptions {
  /// Enable SSD inline small values (4 KiB MetaChunk threshold) and set `incompat:inline_values` on the new table.
  // 启用后，非空值加上含标签的键记录编码大小上界须在 4 KiB 内才能内联，空值始终无需 HDD。
  bool enableInlineValues = false;
  /// Optional per-table max user key length in bytes (std::nullopt uses default 128; supported range [128, 1024]).
  /// Values > 128 set `incompat:long_keys` on the new table.
  // 省略时默认允许 128 字节，放宽至更长的键会要求客户端支持长键特性。
  std::optional<uint32_t> maxKeyLen = std::nullopt;
};

/// [Experimental] Options for `Table::openWrite` (subject to incompatible changes).
// 顺序写在打开时确定标签与冲突策略，后续分段共用。
struct BlobWriteOptions {
  // 最终随整值发布的标签，参与打开阶段的容量规划。
  std::map<std::string, std::string> tags{};
  // 设为假时打开会预查活键，若其他写者在预查后抢先创建，提交仍可返回 kChunkAlreadyExists。
  bool overwrite = true;
};

/// [Experimental] Target logical range `[offset, offset + size)` for `BlobReader::readRanges`
/// (subject to incompatible changes). `[dst, dst + size)` must remain valid until `readRanges` completes;
/// `dst` may be null only when `size == 0`.
// 每项描述从值内一个连续区间到调用方缓冲区的复制。
struct BlobReadRange {
  // 从值首字节起算，零长度请求也不能从值末尾之后开始。
  uint64_t offset = 0;
  // 调用方保有目标内存直到读取返回，各非空目标区间不能重叠。
  uint8_t *dst = nullptr;
  // 需完整读取的字节数，零长度项不参与区间重叠检查。
  size_t size = 0;
};

}  // namespace hf3fs::blob_kv::lib
