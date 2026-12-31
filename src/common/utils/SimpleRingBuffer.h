#pragma once

#include <cstddef>
#include <vector>

namespace hf3fs {

// 固定容量的环按逻辑序号保存元素，调用者负责同步访问和逐项销毁仍存活的对象。
template <typename T>
class SimpleRingBuffer {
 public:
  // 容量以元素计，两个游标从零起步表示尚无历史记录。
  explicit SimpleRingBuffer(size_t capacity)
      : cap_(capacity),
        head_(0),
        tail_(0) {
    // 一次分配所有槽位的字节空间，此时尚未构造其中的 T。
    buffer_.resize(capacity * sizeof(T));
  }

  // 接收与元素类型匹配的值，写满后由调用者选择是否先淘汰旧项。
  template <typename U>
    // 去掉引用和顶层限定后必须恰好是 T，其他构造方式可用 emplace。
    requires(std::same_as<T, std::decay_t<U>>)
  bool push(U &&v) {
    // 满环直接拒绝写入，不会隐式覆盖最旧记录或移动参数。
    if (full()) return false;
    // 在下一写位置原址构造，即使传入非 const 左值也会尝试移动它。
    new (addr(head_)) T(std::move(v));
    // 构造完成才把新元素纳入可遍历区间。
    ++head_;
    // 返回成功表示本轮新增了一项。
    return true;
  }

  // 把构造参数直接转发到空槽，避免先构造临时元素。
  template <typename... Args>
  bool emplace(Args &&...args) {
    // 没有空位时不执行构造，也不改变两个序号。
    if (full()) return false;
    // 按写序号定位物理槽，在预留字节上开始对象生命周期。
    new (addr(head_)) T(std::forward<Args>(args)...);
    // 下一次写入使用后继逻辑位置，回绕留给地址换算。
    ++head_;
    // 通知调用方原址构造已完成。
    return true;
  }

  // 丢弃最旧项，管理节点记录状态变化前用它为满环腾出一格。
  bool pop() {
    // 空环没有可析构的对象，读取位置保持不变。
    if (empty()) return false;
    // 尾序号指向当前最早写入且尚未移除的对象。
    auto *tail = addr(tail_);
    // 显式调用析构函数，字节数组本身不会代为析构 T。
    tail->~T();
    // 析构后再把空出的槽纳入可复用空间。
    ++tail_;
    // 返回成功表示已经丢弃一条记录。
    return true;
  }

  // 将最旧项移交给外部对象 v，再回收原槽位。
  bool pop(T &v) {
    // 没有元素时返回失败并保持 v 原值。
    if (empty()) return false;
    // 取得当前读位置的对象地址，尚未推进游标。
    auto *tail = addr(tail_);
    // 先转移内容，防止析构时释放调用方需要的资源。
    v = std::move(*tail);
    // 移动后的原对象仍须在槽位复用前结束生命周期。
    tail->~T();
    // 跳过已经消费的记录，使下次读取指向后继。
    ++tail_;
    // 调用者可使用已写入 v 的结果。
    return true;
  }

  // 两个逻辑序号重合表示可读区间为空。
  bool empty() const { return head_ == tail_; }

  // 写位置领先读位置恰好一整圈时已满，物理位置重合也能与空环区分。
  bool full() const { return head_ == tail_ + cap_; }

  // TODO: should be std::random_access_iterator_tag
  // 可写和只读遍历共用逻辑序号，只有解引用时才折回物理数组。
  template <bool Const>
  class iterator_base {
   public:
    // 根据 Const 决定是否只允许通过常量环访问数据。
    using BufT = std::conditional_t<Const, const SimpleRingBuffer<T>, SimpleRingBuffer<T>>;
    // 把环的只读属性传递给解引用所得的元素。
    using ValueT = std::conditional_t<Const, const T, T>;
    // 用有符号类型表达迭代器距离，供标准算法识别。
    using difference_type = std::ptrdiff_t;
    // 对外声明遍历所得元素及其常量限定。
    using value_type = ValueT;
    // 箭头访问返回与可写性一致的元素指针。
    using pointer = ValueT *;
    // 解引用借用槽内对象，弹出后原引用失效。
    using reference = ValueT &;
    // 当前只声明输入迭代能力，调用者按前进方向读取。
    using iterator_category = std::input_iterator_tag;
    // 记录所属环和未取模的位置，末尾哨兵也使用同一构造入口。
    iterator_base(BufT *rb, size_t pos)
        : rb_(rb),
          pos_(pos) {}

    // pos_ is monotonic like head_/tail_; addr() applies the modulo.
    // Wrapping pos_ here would make it never compare equal to end().
    // 前置递增保留圈数，使跨越数组末端后仍能抵达逻辑终点。
    iterator_base &operator++() {
      // 每次跳过一个已遍历的逻辑位置。
      ++pos_;
      // 返回推进后的迭代器自身，支持连续递增。
      return *this;
    }

    // 后置递增向调用者保留本次移动前的位置。
    iterator_base operator++(int) {
      // 只复制环指针和序号，不复制槽内对象。
      auto old = *this;
      // 复用前置递增以保持相同的跨圈行为。
      ++*this;
      // 返回旧位置，当前迭代器已经指向下一项。
      return old;
    }

    // 经所属环换算地址，允许直接访问当前对象的成员。
    ValueT *operator->() const { return rb_->addr(pos_); }
    // 返回槽内对象引用，调用方必须确保当前位置尚未被弹出且不是终点。
    ValueT &operator*() const { return *rb_->addr(pos_); }

    // 所属环和完整序号都相同才相等，避免把相隔一圈的首尾视为同一点。
    bool operator==(const iterator_base &other) const { return rb_ == other.rb_ && pos_ == other.pos_; }

    // 以相等判断的反值控制遍历，保留对所属环的检查。
    bool operator!=(const iterator_base &other) const { return !(*this == other); }

   private:
    // 借用原环，迭代器不会延长环或其中记录的生命周期。
    BufT *rb_;
    // 尚未折回物理数组的序号，允许保存尾后位置。
    size_t pos_;
  };

  // 普通迭代器允许就地修改仍在环内的记录。
  using iterator = iterator_base<false>;
  // 只读迭代器限制通过该位置写入槽内对象。
  using const_iterator = iterator_base<true>;

  // 从最旧记录开始，NodeInfoWrapper 据此按写入顺序复制历史。
  iterator begin() { return iterator(this, tail_); }
  // 下一写位置是遍历终点，不属于可读区间。
  iterator end() { return iterator(this, head_); }

  // 常量环从同一读序号生成只读起点。
  const_iterator begin() const { return const_iterator(this, tail_); }
  // 常量环也以完整写序号限定遍历范围。
  const_iterator end() const { return const_iterator(this, head_); }

  // 显式请求只读起点时沿用常量版本的 begin。
  const_iterator cbegin() const { return begin(); }
  // 显式请求只读终点时沿用常量版本的 end。
  const_iterator cend() const { return end(); }

 private:
  // 将非空容量下的逻辑位置转换为可写槽地址，供构造、取出和迭代使用。
  T *addr(size_t pos) {
    // 只在定位存储时取余，复用上一圈已经腾出的物理槽。
    pos %= cap_;
    // 按元素大小换算字节偏移并取得类型化指针，访问活对象还取决于对齐和生命周期。
    return std::launder(reinterpret_cast<T *>(buffer_.data() + pos * sizeof(T)));
  }

  // 只读访问沿用相同的槽布局，返回指针不能用于修改记录。
  const T *addr(size_t pos) const {
    // 用容量把跨圈的读位置折回有效的数组下标。
    pos %= cap_;
    // 按字节偏移定位当前对象，保留底层缓冲区的常量限定。
    return std::launder(reinterpret_cast<const T *>(buffer_.data() + pos * sizeof(T)));
  }

  // 固定槽数，零容量时既空又满，不能执行地址取模。
  const size_t cap_;
  // 下一次构造的逻辑序号，也是已构造区间的右开边界。
  size_t head_;
  // 下一次弹出的逻辑序号，也是最旧记录的位置。
  size_t tail_;
  // 仅管理字节空间，销毁容器时不会逐个调用剩余元素的析构函数。
  std::vector<std::byte> buffer_;
};

}  // namespace hf3fs
