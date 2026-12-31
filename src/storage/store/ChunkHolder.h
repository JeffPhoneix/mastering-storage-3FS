#pragma once
#include <optional>

#include "chunk_engine/src/cxx.rs.h"

namespace hf3fs::storage {

// 在读任务和提交上下文中区分自有读引用、借用视图和独占写对象，按来源配对释放。
class ChunkHolder {
 public:
  // 空持有器可表示尚未查到块的读任务或只有读锁的提交项。
  ChunkHolder() = default;
  // 复制裸指针不会增加 Rust 引用计数，也不能复制写对象的释放权。
  ChunkHolder(const ChunkHolder &) = delete;
  // 移动时连同引擎地址一起清空来源，使原上下文析构时不再归还资源。
  ChunkHolder(ChunkHolder &&other)
      : engine_(std::exchange(other.engine_, nullptr)),
        chunk_(std::exchange(other.chunk_, nullptr)),
        writing_chunk_(std::exchange(other.writing_chunk_, nullptr)) {}

  // 用另一任务移交的读写状态替换当前绑定。
  ChunkHolder &operator=(ChunkHolder &&other) {
    // 自移动时跳过清理，否则会先释放自己正要接管的块。
    if (this != std::addressof(other)) {
      // 用旧引擎归还旧对象，再改写释放入口。
      reset();
      // 接收引擎地址，空地址保留借用语义。
      engine_ = std::exchange(other.engine_, nullptr);
      // 转移读指针本身，不额外克隆强引用。
      chunk_ = std::exchange(other.chunk_, nullptr);
      // 写对象的唯一释放权也随原指针转移。
      writing_chunk_ = std::exchange(other.writing_chunk_, nullptr);
    }
    return *this;
  }

  // 接收一次查询交出的强引用，转发读则以空引擎标识仅借用提交上下文中的块。
  void set(chunk_engine::Engine *engine, const chunk_engine::Chunk *chunk) {
    // 先解除上一次绑定，避免读指针与写对象同时有效。
    reset();
    // 引擎只提供归还入口，其寿命由外层存储对象维护。
    engine_ = engine;
    // 保存读视图，借用时须由原持有者保证读取期间对象仍在。
    chunk_ = chunk;
  }

  // 接管 update_raw_chunk 返回的独占写对象，等待提交、丢弃或析构。
  void set(chunk_engine::Engine *engine, chunk_engine::WritingChunk *chunk) {
    // 覆盖前先归还旧引用，防止遗留另一个待释放的块。
    reset();
    // 记住可将裸指针还原为 Rust 写对象的引擎。
    engine_ = engine;
    // 保留完整写对象，后续提交还需要其中的块标识和写入状态。
    writing_chunk_ = chunk;
  }

  // 统一提供只读视图，调用方不能据此推断自己拥有强引用。
  auto chunk() const {
    // 写对象中的块随外层对象存活，只能临时借用。
    if (writing_chunk_) {
      // 取出内嵌块供转发读取，不能交给 release_raw_chunk。
      return writing_chunk_->raw_chunk();
    } else {
      // 普通读直接返回查询或借用所得地址，空持有器返回空指针。
      return chunk_;
    }
  }
  // 批读准备用此判断能否跳过查表，借来的块同样算已就绪。
  bool has_chunk() const { return chunk_ != nullptr || writing_chunk_ != nullptr; }

  // Only pointers returned by get_raw_chunk(s) own a Rust Arc. Forwarded reads
  // borrow their pointer, and WritingChunk stores its Chunk outside an Arc.
  // 仅允许带归还入口的独立读指针参与 Rust 强引用计数和降级。
  const chunk_engine::Chunk *ownedReadChunk() const { return engine_ && !writing_chunk_ ? chunk_ : nullptr; }

  // 热块缓存用弱引用比对当前读对象的地址，同键换了对象就不能复用旧数据，也无需长期占用磁盘槽位。
  std::optional<rust::Box<chunk_engine::WeakChunk>> downgrade() const {
    // Rust 从现有强引用建立弱引用，原强引用仍由本对象释放。
    if (auto *chunk = ownedReadChunk()) return engine_->downgrade_raw_chunk(chunk);
    // 转发借用和写对象没有可降级的读引用，调用方跳过该缓存路径。
    return std::nullopt;
  }

  // 暂存只借用写指针，成功后提交上下文继续持有原对象，在写表另存块副本。
  auto writing_chunk() { return writing_chunk_; }

  // 提交和显式丢弃都会把写对象交回 Rust，即使写库失败也不能用这个句柄重试。
  chunk_engine::WritingChunk *releaseWritingChunk() {
    // 只有确实移走写对象时才解除引擎绑定，不能切断普通读引用的释放路径。
    if (writing_chunk_) {
      // 取消本对象的归还责任，避免批次消费后再次释放。
      engine_ = nullptr;
    }
    // 取走指针并清空槽位，重复取出只能得到空指针。
    return std::exchange(writing_chunk_, nullptr);
  }

  // 归还自有资源并清除借用视图，允许重复调用。
  void reset() {
    // 无引擎的转发读只清空本地地址，由提交上下文管理原对象。
    if (engine_) {
      // 查询取得的读指针对应一次 Arc::into_raw。
      if (chunk_) {
        // 让 Rust 恢复并丢弃这一份强引用，其他读者仍可继续使用。
        engine_->release_raw_chunk(chunk_);
      // 尚未移交的写对象需要走独占所有权的销毁路径。
      } else if (writing_chunk_) {
        // Rust 回收写句柄时只把已有的同键表项标为中止，表项仍持有位置引用，这里不会删除暂存日志。
        engine_->release_writing_chunk(writing_chunk_);
      }
    }
    // 清除归还入口，使空对象析构时不再触碰引擎。
    engine_ = nullptr;
    // 借用指针也必须失效，避免下次准备误以为已取得块。
    chunk_ = nullptr;
    // 清除已销毁的写地址，后续提交无法再取走它。
    writing_chunk_ = nullptr;
  }

  // 任务提前退出时同样归还尚未移交的对象。
  ~ChunkHolder() { reset(); }

 private:
  // 非拥有的引擎地址，非空时承担配对释放职责。
  chunk_engine::Engine *engine_{};
  // 普通查询交出的强引用地址或转发读借来的视图，与写指针互斥。
  const chunk_engine::Chunk *chunk_{};
  // 指向由 Rust Box 转出的写对象，提交或丢弃接管后置空。
  chunk_engine::WritingChunk *writing_chunk_{};
};

}  // namespace hf3fs::storage
