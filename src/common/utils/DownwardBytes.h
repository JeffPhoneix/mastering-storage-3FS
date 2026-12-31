#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <folly/Likely.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace hf3fs {

// 由 Allocator 管理整块内存，有效字节紧靠末端，便于先写正文再在前面补长度和消息头。
template <class Allocator>
class DownwardBytes {
 public:
  // 默认分配一块初始空间，起始偏移等于容量，尚无有效内容。
  DownwardBytes() = default;
  // 拷贝构造保留源缓冲区的前部空余量，但两份数据独立释放。
  DownwardBytes(const DownwardBytes &o)
      // 沿用源首字节的位置。
      : offset_(o.offset_),
        // 配合相同偏移还原源的有效长度。
        capacity_(o.capacity_),
        // 按整块容量申请独立存储，不能与源共用释放责任。
        data_(Allocator::allocate(capacity_)) {
    // 仅复制末尾的有效区，前部预留空间无需初始化。
    std::memcpy(this->data(), o.data(), o.size());
  }
  // serializeBytes 返回缓冲区时可直接转移所有权，避免复制序列化结果。
  DownwardBytes(DownwardBytes &&o)
      // 取走有效区起点，并把源的偏移清零。
      : offset_(std::exchange(o.offset_, 0)),
        // 同时清空源容量，使源的 size() 回到零。
        capacity_(std::exchange(o.capacity_, 0)),
        // 取走分配基址，源析构时不再回收这块内存。
        data_(std::exchange(o.data_, nullptr)) {}
  // 只回收仍由本对象持有的分配，release 后由接手方负责。
  ~DownwardBytes() { reset(); }

  // 拷贝赋值可复用目标已有空间，不要求两块内存容量相同。
  DownwardBytes &operator=(const DownwardBytes &o) {
    // 自赋值时跳过重定位和重叠复制。
    if (std::addressof(o) != this) {
      // 目标只需容纳源的有效字节，不必复制源的预留量。
      reserve(o.size());
      // 按目标实际容量把新内容定位到末尾，原内容不再计入长度。
      offset_ = capacity_ - o.size();
      // 从源的有效起点复制，跳过其前部空闲区。
      std::memcpy(this->data(), o.data(), o.size());
    }
    // 返回已更新的目标，供连续赋值使用。
    return *this;
  }
  // 移动赋值直接覆盖目标状态，若目标仍持有旧分配，此处不会先释放它。
  DownwardBytes &operator=(DownwardBytes &&o) {
    // 避免自移动时把正在接管的状态清空。
    if (std::addressof(o) != this) {
      // 接收源中已经写好的数据起点。
      offset_ = std::exchange(o.offset_, 0);
      // 取走总容量，源的两项长度信息都归零。
      capacity_ = std::exchange(o.capacity_, 0);
      // 将源指针置空，后续只有目标会释放转入的内存。
      data_ = std::exchange(o.data_, nullptr);
    }
    // 返回接管源数据的对象。
    return *this;
  }

  // 总容量减去前部空闲字节数就是当前序列化长度。
  auto size() const { return capacity_ - offset_; }
  // 分配器回收时需要整块大小，包含尚未写入的头部空间。
  auto capacity() const { return capacity_; }
  // 跳过空闲前缀，定位到最近一次前插的内容。
  auto data() { return data_ + offset_; }
  // const 只限制缓冲对象本身，返回的 uint8_t 指针仍可写入有效区。
  auto data() const { return data_ + offset_; }
  // 下标从有效区首字节算起，调用方负责保证 idx 小于 size()。
  auto &operator[](size_t idx) { return data()[idx]; }
  // 常量重载沿用同一相对下标，未额外检查边界。
  auto &operator[](size_t idx) const { return data()[idx]; }
  // 借用有效区形成二进制视图，扩容或释放原存储后不能继续使用。
  operator std::string_view() const { return std::string_view{reinterpret_cast<const char *>(data()), size()}; }

  // 将外部连续字节整体放在已有内容之前，块内字节次序保持不变。
  void append(auto *data, size_t size) {
    // 为新旧两段的总长度留空间，扩容可能使指向旧分配的输入指针失效。
    reserve(this->size() + size);
    // 从空闲前缀划出 size 字节，新起点恰好位于旧内容之前。
    offset_ -= size;
    // 按字节数复制，调用方须保证源范围有效且与目标不重叠。
    std::memcpy(this->data(), data, size);
  }

  // 前插单个字节，无需构造临时字节数组。
  void append(uint8_t value) {
    // 只在前部已无空位时触发扩容。
    reserve(this->size() + 1);
    // 向低地址移动一字节，保留原有后缀。
    offset_ -= 1;
    // reserve 已把原有后缀安置在块尾，这里只写新首字节。
    *data() = value;
  }

  // 放弃当前内容并归还存储，后续写入可通过 reserve 重新申请。
  void reset() {
    // 移动或交出所有权后没有可回收的指针。
    if (data_) {
      // 取出基址和整块容量交给分配器，net::Allocator 据此选择对象池或数组释放路径。
      Allocator::deallocate(std::exchange(data_, nullptr), std::exchange(capacity_, 0));
    }
    // 与清零后的容量保持一致，避免空对象计算长度时下溢。
    offset_ = 0;
  }

  // size 是所需总字节数，SerdeBuffer::create 在大对象模式下把管理区、帧头和正文一起预留。
  void reserve(size_t size) {
    // 总空间足够时保留原分配和有效起点。
    if (UNLIKELY(size > capacity_)) {
      // 至少满足本次请求，小幅增长时按两倍容量减少反复搬移。
      auto newCap = std::max(size, capacity_ * 2);
      // 先取得新块，旧块须保留到有效区复制完成。
      auto newBuf = Allocator::allocate(newCap);
      // 有内容时记录旧长度，后续偏移改动不能影响复制范围。
      if (auto length = this->size()) {
        // 新块仍从末端向前排布，多出的空间全部留在前面。
        auto newOffset = newCap - length;
        // 旧偏移仍有效时从原首字节复制到新起点。
        std::memcpy(newBuf + newOffset, this->data(), length);
        // 复制完才切换偏移，避免用新偏移读取旧块。
        offset_ = newOffset;
      // 空缓冲区扩容时没有后缀需要搬移。
      } else {
        // 把起点放在新块末端，保持长度为零。
        offset_ = newCap;
      }
      // 用旧容量回收旧基址，之后外部借用的旧地址失效。
      Allocator::deallocate(data_, capacity_);
      // 更新容量，使其与新偏移之差仍为原长度。
      capacity_ = newCap;
      // 让后续 data() 从新分配的基址取址。
      data_ = newBuf;
    }
  }

  // SerdeBuffer::create 前插帧头后接管整块内存，用 offset 定位帧头，用 capacity 选择回收路径。
  uint8_t *release(size_t &offset, size_t &capacity) {
    // 输出有效区距基址的字节数，接手方可在前部放置管理信息。
    offset = std::exchange(offset_, 0);
    // 输出整块容量而非消息长度，同时清空本对象的容量。
    capacity = std::exchange(capacity_, 0);
    // 返回分配基址而非 data()，置空后析构不会再次回收。
    return std::exchange(data_, nullptr);
  }

  // 复制有效区生成独立字符串，原缓冲区销毁后结果仍有效。
  std::string toString() const { return std::string{*this}; }

 private:
  // 有效区起点相对基址的字节偏移，也等于还能前插的字节数。
  size_t offset_ = Allocator::kDefaultSize;
  // 记录交给分配器的总字节数，初始整块都可写。
  size_t capacity_ = Allocator::kDefaultSize;
  // 持有分配基址，前插只改偏移，扩容才更换内存。
  std::uint8_t *data_ = Allocator::allocate(Allocator::kDefaultSize);
};

// serializeLength 只计字节数，既可用于预留动态缓冲区，也可确定外部缓冲区的精确长度。
template <>
class DownwardBytes<void> {
 public:
  // 返回目前累计长度，表结束时也用它计算表体占用。
  auto size() const { return length_; }
  // 所有下标都映射到占位值，计长时无需保存真实字节。
  auto &operator[](size_t) { return dummy_; }
  // 忽略输入指针，按实际编码器提交的字节数累加。
  void append(auto *, size_t size) { length_ += size; }

 private:
  // 从零开始统计，包含编码器后补的各级长度前缀。
  size_t length_ = 0;
  // 为下标操作提供可写引用，不对应任何输出位置。
  uint32_t dummy_ = 0;
};

// 用标记类型选择借用调用方内存的实现，标记本身不分配空间。
struct UserBufferAllocator {};

// serializeToUserBuffer 不返回起始偏移，要从基址读取结果，传入的容量就必须恰好等于编码长度。
template <>
class DownwardBytes<UserBufferAllocator> {
 public:
  // 默认没有可写空间，序列化前需先绑定目标。
  DownwardBytes() = default;

  // 绑定从 data 开始的 capacity 字节，重新绑定会丢弃之前的写入进度。
  void setBuffer(std::uint8_t *data, size_t capacity) {
    // 只保存外部基址，不接管释放责任。
    data_ = data;
    // 让整个目标区成为空闲前缀，第一次写入紧贴末尾。
    offset_ = capacity_ = capacity;
  }

  // 返回本轮已写字节数，容量过大时前面仍有空隙。
  auto size() const { return capacity_ - offset_; }
  // 返回调用方提供的边界，写入期间不会扩展。
  auto capacity() const { return capacity_; }
  // 由外部基址加剩余空间定位首字节，恰好写满时才等于基址。
  auto data() { return data_ + offset_; }
  // 即使包装对象为 const，返回的指针仍可改写调用方的内存。
  auto data() const { return data_ + offset_; }
  // 以已写区域为下标原点，不允许借此访问预留前缀。
  auto &operator[](size_t idx) { return data()[idx]; }
  // 调用方需自行限制下标，返回引用依赖外部缓冲区存活。
  auto &operator[](size_t idx) const { return data()[idx]; }
  // 只暴露已经写入的后缀，视图不会延长外部内存的寿命。
  operator std::string_view() const { return std::string_view{reinterpret_cast<const char *>(data()), size()}; }

  // 按首遍计长结果绑定空间后，第二遍若写得更短，基址与正文之间就会留下未写入的前缀。
  void append(auto *data, size_t size) {
    // 可用空间是当前偏移，若不足则不能再向低地址移动。
    if (offset_ < size) {
      // 容量不足触发致命日志，调用方没有扩容重试或部分成功的返回值。
      XLOGF(FATAL, "insufficient capacity! cap {} offset {} size {}", capacity_, offset_, size);
    }
    // 先扣除整段长度，确定这次复制的起点。
    offset_ -= size;
    // 保持输入段内部顺序，已写后缀不动。
    std::memcpy(this->data(), data, size);
  }

  // 在外部缓冲区的已写内容前再放一个字节。
  void append(uint8_t value) {
    // 偏移为零意味着已经写满，再递减会发生无符号下溢。
    if (offset_ < 1) {
      // 单字节写满后继续前插同样会终止进程。
      XLOGF(FATAL, "insufficient capacity! cap {} offset {} size {}", capacity_, offset_, 1);
    }
    // 取紧邻旧起点的前一个位置。
    offset_ -= 1;
    // 将该字节写入调用方的存储。
    *data() = value;
  }

  // 需要脱离外部缓冲区保存时，复制已写的有效后缀。
  std::string toString() const { return std::string{*this}; }

 private:
  // 剩余可写的前缀字节数，未绑定时为零。
  size_t offset_{};
  // 绑定时给定的总字节数，用于计算已写长度。
  size_t capacity_{};
  // 借用的目标基址，销毁包装对象不会释放它。
  std::uint8_t *data_{};
};

}  // namespace hf3fs
