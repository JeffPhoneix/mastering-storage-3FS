#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#include "KvCacheExport.h"

namespace hf3fs::kvcache::lib {

// BlobKey 用它分别持有对象键和根键，构造后不再借用调用方的字节区。
class HF3FS_KVCACHE_API SmallBytesKey {
  // 长度恰好为 16 字节的键也放在对象内，超过此界限才单独分配。
  static constexpr size_t kInlineSize = 16;

  // 只记录有效字节数，默认构造和移出后的长度都为零。
  uint32_t size_ = 0;
  // 短键只使用数组前 size_ 个字节，尾部没有字符串终止符约定。
  uint8_t inline_[kInlineSize];
  // Only not null when size_ > kInlineSize.
  // 长键独占这块数组，空指针让 data() 改取对象内的存储。
  uint8_t *heap_ = nullptr;

 public:
  // 默认空值便于分步组装 BlobKey，提交时 KvBlobKey::validate 要求对象键和根键都非空。
  SmallBytesKey() = default;
  // 复制从 src 开始的 len 个字节，长度须能用 uint32_t 表示，零长度允许空指针。
  SmallBytesKey(const uint8_t *src, size_t len);
  // 按视图的完整字节范围复制，视图指向的内存只需在构造期间有效。
  explicit SmallBytesKey(std::span<const uint8_t> s)
      : SmallBytesKey(s.data(), s.size()) {}
  // 销毁时释放本对象仍持有的长键数组。
  ~SmallBytesKey();

  // 复制请求时为长键另存一份，两个对象可独立销毁。
  SmallBytesKey(const SmallBytesKey &o);
  // 用源键内容替换原键，赋值后双方不共享可释放的存储。
  SmallBytesKey &operator=(const SmallBytesKey &o);
  // 移动构造接收长键的所有权，源键变为空键。
  SmallBytesKey(SmallBytesKey &&o) noexcept;
  // 移动赋值先处置旧内容，自身移动时保留原值。
  SmallBytesKey &operator=(SmallBytesKey &&o) noexcept;

  // 按 size() 借读键字节，移动后长键的地址归目标持有，短键的旧地址仍指向源对象。
  const uint8_t *data() const { return heap_ ? heap_ : inline_; }
  // 转换为内部字符串时用此字节数保留键中的零字节。
  size_t size() const { return size_; }
  // 空键按长度判定，短键和空键的堆指针都为空。
  bool empty() const { return size_ == 0; }
  // 相等要求长度和每个有效字节都相同。
  bool operator==(const SmallBytesKey &o) const;
};

}  // namespace hf3fs::kvcache::lib
