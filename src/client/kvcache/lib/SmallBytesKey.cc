#include "client/kvcache/lib/SmallBytesKey.h"

#include <algorithm>
#include <new>

namespace hf3fs::kvcache::lib {

// 从调用方的连续字节构造独立的键，按原始长度选择存储位置。
SmallBytesKey::SmallBytesKey(const uint8_t *src, size_t len)
    // 长度直接收窄为 32 位，超出表示范围时这里没有拒绝或报错。
    : size_(static_cast<uint32_t>(len)) {
  // 空输入无需访问 src，此时成员默认值已表示空键。
  if (len == 0) {
    // Defensive: allow (nullptr, 0); memcpy from nullptr is UB even with n == 0.
    // 在进入任一复制路径前返回，允许以空指针表示零字节输入。
    return;
  }
  // 能放入对象的键直接使用内联数组，省去单独分配。
  if (len <= kInlineSize) {
    // 只写入有效前缀，后续比较也只读这段。
    std::memcpy(inline_, src, len);
  } else {
    // 长键按实际字节数分配，不为结尾的零字符额外留位。
    heap_ = new uint8_t[len];
    // 复制完成后，调用方可复用原始输入区。
    std::memcpy(heap_, src, len);
  }
}

// 只有长键需要回收数组，短键和已移出的对象可直接删除空指针。
SmallBytesKey::~SmallBytesKey() { delete[] heap_; }

// 拷贝构造沿用源键的存储方式，同时隔离两份键的寿命。
SmallBytesKey::SmallBytesKey(const SmallBytesKey &o)
    // 先取得有效长度，供分配和复制共同使用。
    : size_(o.size_) {
  // 源键持有堆数组时不能直接复制指针，否则两个析构函数会释放同一块内存。
  if (o.heap_) {
    // 为副本分配同样大小的独立数组。
    heap_ = new uint8_t[size_];
    // 按记录的长度复制二进制内容，遇到零字节也继续。
    std::memcpy(heap_, o.heap_, size_);
  } else {
    // 源键位于对象内时只复制有效字节，目标的堆指针保持为空。
    std::memcpy(inline_, o.inline_, size_);
  }
}

// 拷贝赋值允许在长键和短键之间切换存储。
SmallBytesKey &SmallBytesKey::operator=(const SmallBytesKey &o) {
  // 先排除自赋值，否则释放目标数组也会使复制来源失效。
  if (this == &o) return *this;
  // It's safe to delete nullptr
  // 替换旧值前先回收目标原有的长键存储。
  delete[] heap_;
  // 清除旧地址，让接下来赋入的短键能通过 data() 访问内联数组。
  heap_ = nullptr;
  // Note: alloc failed is regarded as fatal, so don't assign
  // sizing after assign.
  // 新长度在分配前就已写入，此路径不保留分配失败时可恢复的旧值。
  size_ = o.size_;
  // 源键的堆指针决定新内容应落在哪一处。
  if (o.heap_) {
    // 按新长度重新分配，避免沿用容量不足的旧数组。
    heap_ = new uint8_t[size_];
    // 源对象仍拥有原数组，目标保存独立副本。
    std::memcpy(heap_, o.heap_, size_);
  } else {
    // 从长键换为短键时，旧堆空间已释放，只需填入新前缀。
    std::memcpy(inline_, o.inline_, size_);
  }
  // 返回更新后的目标对象供连续赋值使用。
  return *this;
}

// 移动构造直接接管长键数组，只有对象内的字节必须搬到新地址。
SmallBytesKey::SmallBytesKey(SmallBytesKey &&o) noexcept
    // 在清空源键前保留原长度。
    : size_(o.size_),
      // 接收源数组地址，短键对应的空指针也一并保留。
      heap_(o.heap_) {
  // 没有堆数组可接管时，数据仍在源对象内部。
  if (!o.heap_) {
    // 复制短键的有效范围，使目标不依赖源对象继续存活。
    std::memcpy(inline_, o.inline_, size_);
  }
  // 解除源对象的释放责任，避免析构时回收已转交的数组。
  o.heap_ = nullptr;
  // 旧内联字节即使仍在，也不再算作源键内容。
  o.size_ = 0;
}

// 移动赋值在已有目标上转移所有权，全程无需重新分配。
SmallBytesKey &SmallBytesKey::operator=(SmallBytesKey &&o) noexcept {
  // 自移动直接返回，避免释放后又接管同一个地址。
  if (this == &o) return *this;
  // 接管源指针前释放目标原有数组，防止丢失旧地址。
  delete[] heap_;
  // 保留移入键的逻辑长度，短键复制也以它为界。
  size_ = o.size_;
  // 接管长键地址或以空指针切回内联存储。
  heap_ = o.heap_;
  // 内联数组属于各自对象，无法通过指针转移。
  if (!o.heap_) {
    // 将源对象内的短键复制到目标自身的数组。
    std::memcpy(inline_, o.inline_, size_);
  }
  // 清空源指针后只有目标负责释放移入的数组。
  o.heap_ = nullptr;
  // 让移出后的 size() 和 empty() 都反映空键状态。
  o.size_ = 0;
  // 返回接收内容的对象，源对象仍可重新赋值。
  return *this;
}

// 按字节值比较键，忽略存储地址和未使用的内联空间。
bool SmallBytesKey::operator==(const SmallBytesKey &o) const {
  // 长度不等时短路，长度相同才比较整个有效区，避免把相同前缀当成相等。
  return size_ == o.size_ && std::memcmp(data(), o.data(), size_) == 0;
}

}  // namespace hf3fs::kvcache::lib
