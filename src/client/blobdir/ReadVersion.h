#pragma once

#include <atomic>
#include <cstdint>
#include <folly/hash/Hash.h>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "common/utils/Uuid.h"

namespace hf3fs::blobdir {

// The complete index etag identity. A generation's data chunks share its UUID; seq
// identifies a published revision within it: 0 for a UUID-only etag (formats 0/1),
// >= 1 for a versioned etag.
// 同名对象的读者按完整标签共享失效状态，同一批数据也可能有多个修订。
struct BlobVersion {
  // 数据块键只编码这一代的 UUID，单靠它无法辨认后续修订。
  Uuid uuid = Uuid::zero();
  // 零表示标签中没有序号，解码器只检查显式序号非零，不校验修订是否连续。
  uint64_t seq = 0;
  // 默认比较同时检查两项，避免把同一 UUID 的新修订当成旧版本。
  bool operator==(const BlobVersion &) const = default;

  // 版本登记表用这个散列器定位弱引用。
  struct Hash {
    // 将两个参与相等比较的字段一起散列，区分同代修订。
    size_t operator()(const BlobVersion &version) const { return folly::hash::hash_combine(version.uuid, version.seq); }
  };
};

// Shared by readers of the same logical name and version. Stale is terminal; publish it
// through ReadVersions::invalidate so an in-flight selection cannot miss it.
// 已选定版本的句柄持有此对象，共享的是失效通知而非存储端保留权。
struct ReadVersion {
  // 私有读者可直接构造，共享读者由 get 补上登记表。
  explicit ReadVersion(BlobVersion id)
      : id(id) {}
  // 建立后身份不可变，读数据前会与属性快照核对。
  const BlobVersion id;
  // 数据异常后复查确认版本已变或消失才置位，已通过检查的在途读不会被取消。
  std::atomic<bool> stale{false};

 private:
  // 由版本管理器统一协调登记和失效发布。
  friend class ReadVersions;
  // 每个正在选版本的读者暂存期间失效的对象，防止最后一个旧句柄退出后丢失通知。
  using Pins = std::vector<std::shared_ptr<ReadVersion>>;
  // 同一名称的多个读会话通过此表交接版本状态。
  struct Registry {
    // 同一把短锁串行化登记、查找和发布，持锁期间不等待存储请求。
    std::mutex mutex;
    // 表只保留弱引用，名称缓存、句柄和选版期间的临时引用都可能延长读状态的寿命。
    std::unordered_map<BlobVersion, std::weak_ptr<ReadVersion>, BlobVersion::Hash> versions;
    // 每个弱引用对应一次尚可能在等待查询的首读，锁定失败表示选择已结束。
    std::vector<std::weak_ptr<Pins>> selecting;
  };
  // 让仍在使用的版本能找到原表，表中反向的弱引用避免循环持有。
  std::shared_ptr<Registry> registry_;
};

// FUSE 名称项为各只读句柄提供同一个管理器，独立会话也可自建。
class ReadVersions {
 public:
  // Opaque lifetime token: invalidations published during this selection are
  // retained until it registers its chosen version or abandons initialization.
  // ReadSession 在取提示前登记，直到本次调用退出才释放令牌，期间可能已固定版本并在重读。
  std::shared_ptr<void> select() {
    // 新建本次选择独享的强引用列表，初始没有待交接的失效版本。
    auto pins = std::make_shared<ReadVersion::Pins>();
    // 与 invalidate 互斥，使后续发布者能看到本次登记。
    std::lock_guard lock(registry_->mutex);
    // 清除已结束的窗口，不影响仍跨协程等待的读者。
    std::erase_if(registry_->selecting, [](const auto &pending) { return pending.expired(); });
    // 登记弱引用，让调用方决定何时关闭窗口。
    registry_->selecting.push_back(pins);
    // 隐去列表类型，调用方只需保留令牌。
    return pins;
  }

  // 为给定版本复用尚存的读状态，包括选择窗口暂时保留的失效对象。
  std::shared_ptr<ReadVersion> get(const BlobVersion &id) {
    // 查表和新建在同一临界区，避免同一版本出现两个独立标志。
    std::lock_guard lock(registry_->mutex);
    // 只回收已无强引用的项，仍被窗口保留的旧版本继续可查。
    std::erase_if(registry_->versions, [](const auto &entry) { return entry.second.expired(); });
    // 已登记的版本沿用原槽，查不到时才插入空弱引用。
    auto &entry = registry_->versions[id];
    // 提升为强引用后，即使其他句柄关闭也能继续使用。
    auto version = entry.lock();
    // 仅在没有存活状态时创建，不能覆盖已经发布的失效标志。
    if (!version) {
      // 新对象默认可读，身份取自本次属性快照。
      version = std::make_shared<ReadVersion>(id);
      // 保存发布所需的表，即便管理器先销毁也能加锁。
      version->registry_ = registry_;
      // 后来的同版本读者将从这个槽取得同一对象。
      entry = version;
    }
    // 名称缓存和句柄各自持有返回值，缓存换代不会重置旧句柄的失效标志。
    return version;
  }

  // Called only after a data read's index diagnosis confirms replacement or deletion
  // of this exact version. Registration and publication share the same mutex.
  // 将确诊失效的版本交给所有正在选版本的读者。
  static void invalidate(const std::shared_ptr<ReadVersion> &version) {
    // 通过管理器创建的版本有登记表，写句柄的私有版本可没有。
    if (const auto &registry = version->registry_) {
      // 与 select 和 get 共用表锁，防止保留对象和发布标志之间插入登记。
      std::lock_guard lock(registry->mutex);
      // 已经发布过就退出，避免并发诊断重复向各窗口追加引用。
      if (version->stale.load(std::memory_order_acquire)) return;
      // 遍历所有选择窗口，此时还不知道各自最终会选哪个版本。
      std::erase_if(registry->selecting, [&](const auto &pending) {
        // 临时持有列表，防止读者中途退出使列表销毁。
        auto pins = pending.lock();
        // 令牌已释放的槽可从登记表删除。
        if (!pins) return true;
        // 保留失效对象，使尚未调用 get 的读者仍能取得原状态。
        pins->push_back(version);
        // 活跃窗口继续接收其他版本的失效通知。
        return false;
      });
      // 完成引用交接后发布终态，读路径以获取语义检查它。
      version->stale.store(true, std::memory_order_release);
    } else {
      // 私有读者只需设置自身标志，无需通知其他会话。
      version->stale.store(true, std::memory_order_release);
    }
  }

 private:
  // 同一管理器的所有选择窗口和版本共用这一张表。
  const std::shared_ptr<ReadVersion::Registry> registry_ = std::make_shared<ReadVersion::Registry>();
};

}  // namespace hf3fs::blobdir
