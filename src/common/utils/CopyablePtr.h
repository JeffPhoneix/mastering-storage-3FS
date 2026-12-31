#include <memory>

namespace hf3fs {

// 让 UpdateIO 和 IOResult 的 next 独占后继，复制节点时按 T 的复制语义另建后继。
template <class T>
class CopyablePtr : public std::unique_ptr<T> {
 public:
  // 默认空指针可直接表示请求链或结果链的末尾。
  constexpr CopyablePtr() = default;
  // 允许反序列化器用 nullptr 表示线上缺失的后继。
  constexpr CopyablePtr(std::nullptr_t)
      : CopyablePtr() {}
  // ReliableUpdate 把 IOResult 复制到通道记录时，缓存和本次返回值各自持有完整的后继链。
  CopyablePtr(const CopyablePtr &other)
      : std::unique_ptr<T>(clone(other)) {}
  // 移动构造沿用基类的所有权转移，无需复制整条链。
  CopyablePtr(CopyablePtr &&) = default;
  // 从只读 unique_ptr 构造时不能取走对象，按值复制其内容。
  CopyablePtr(const std::unique_ptr<T> &other)
      : std::unique_ptr<T>(clone(other)) {}
  // 接收 make_unique 的临时结果时直接接管分配好的对象。
  CopyablePtr(std::unique_ptr<T> &&other)
      : std::unique_ptr<T>(std::move(other)) {}

  // 复制赋值先准备副本再替换，原对象在克隆完成前保持不变。
  CopyablePtr &operator=(const CopyablePtr &other) {
    // 自赋值跳过克隆，避免无谓地重建后继链。
    if (this != std::addressof(other)) {
      // 源为空时也生成空的临时指针，以便清除目标的旧值。
      auto copy = clone(other);
      // 交换后临时指针持有旧对象，离开分支时自动释放。
      this->swap(copy);
    }
    return *this;
  }

  // 客户端先把 result->next 移给 remainingResults，再将已断开后继的当前结果交给对应写操作。
  CopyablePtr &operator=(CopyablePtr &&other) {
    // 自移动时保留原指针，避免先把自己的所有权移走。
    if (this != std::addressof(other)) {
      // 临时基类指针取走源对象，源指针随即变空。
      std::unique_ptr<T> copy = std::move(other);
      // 目标接管新对象，原目标随临时指针析构。
      this->swap(copy);
    }
    return *this;
  }

 private:
  // 只负责复制当前对象，成员是否共享资源由 T 的复制构造决定。
  static std::unique_ptr<T> clone(const std::unique_ptr<T> &from) {
    // IOResult 的复制会沿 next 递归到链尾，遇到空指针便停止分配。
    return from == nullptr ? nullptr : std::make_unique<T>(*from);
  }
};

}  // namespace hf3fs
