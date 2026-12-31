#pragma once

#include <atomic>

namespace hf3fs {

// Wrapper of atomic value, support copy.
// config::StoreType 为不超过 8 字节且可平凡复制的配置值选择此包装，复制后各自独立更新。
template <class T>
class AtomicValue {
 public:
  // 默认构造沿用底层原子对象的初始化规则。
  AtomicValue() = default;
  // 用传入的初值直接构造原子成员，避免先默认构造再赋值。
  explicit AtomicValue(T value)
      : value_(value) {}
  // 只读取源对象一次，后续热更新不会联动已构造的副本。
  AtomicValue(const AtomicValue &o)
      : value_(o.value()) {}

  // 配置读取接口按指定内存序取值，未指定时使用顺序一致性。
  T value(std::memory_order order = std::memory_order_seq_cst) const { return value_.load(order); }
  // 配置更新接口整值写入，调用者传入的内存序直接作用于这次存储。
  void setValue(T value, std::memory_order order = std::memory_order_seq_cst) { value_.store(value, order); }

  // 保留与原子类型一致的读取入口，返回值不引用内部存储。
  T load(std::memory_order order = std::memory_order_seq_cst) const { return value_.load(order); }
  // 按调用者选择的写入顺序替换旧值，不做比较或合并。
  void store(T value, std::memory_order order = std::memory_order_seq_cst) { value_.store(value, order); }

  // 在需要普通 T 的表达式中按默认内存序读取一次。
  operator T() const { return value(); }
  // 允许直接用基础类型赋值，并返回当前包装对象以支持连续赋值。
  AtomicValue &operator=(T value) {
    // 复用配置写入路径，采用默认的顺序一致性。
    setValue(value);
    return *this;
  }
  // 包装对象间赋值分为源读取和目标写入，两者不构成跨对象的原子操作。
  AtomicValue &operator=(const AtomicValue &o) {
    // 自赋值也会先读一次再写一次，期间其他线程写入的新值可能被先前读到的值覆盖。
    setValue(o.value());
    return *this;
  }

 private:
  // 原子性仅覆盖这一个值，不提供多个配置项的一致快照。
  std::atomic<T> value_;
};

}  // namespace hf3fs
