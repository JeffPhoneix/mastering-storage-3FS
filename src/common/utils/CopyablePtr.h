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
  // 复制包装指针时保留源节点，副本从新分配的节点开始。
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
    // 返回目标本身以支持连续赋值。
    return *this;
  }

  // 批量写拆解结果链时通过移动赋值把游标推进到下一节点。
  CopyablePtr &operator=(CopyablePtr &&other) {
    // 自移动时保留原指针，避免先把自己的所有权移走。
    if (this != std::addressof(other)) {
      // 临时基类指针取走源对象，源指针随即变空。
      std::unique_ptr<T> copy = std::move(other);
      // 目标接管新对象，原目标随临时指针析构。
      this->swap(copy);
    }
    // 调用方拿到更新后的包装指针引用。
    return *this;
  }

 private:
  // 集中实现两种指针来源共用的复制规则。
  static std::unique_ptr<T> clone(const std::unique_ptr<T> &from) {
    // 空源不分配对象，非空源用 T 的复制构造函数复制，链节点会继续复制其 next。
    return from == nullptr ? nullptr : std::make_unique<T>(*from);
  }
};

}  // namespace hf3fs
