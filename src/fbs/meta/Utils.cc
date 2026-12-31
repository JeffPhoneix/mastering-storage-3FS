#include "fbs/meta/Utils.h"

#include <deque>
#include <folly/container/F14Map.h>
#include <mutex>

namespace hf3fs::meta {

// Process-wide intern table of the series. Leaked, so that it outlives every
// guard and collection, including those during static destruction.
// 客户端和服务端记录器共享操作与结果的编号表，便于采集时从整数键还原标签。
class OperationRecorder::Registry {
 public:
  // 为请求线程和采集线程提供同一个注册表。
  static Registry &instance() {
    // 只初始化一次且不安排析构，线程退出期间仍能解析已登记的编号。
    static auto &registry = *new Registry;
    // 返回长寿命引用，调用方无需接管所有权。
    return registry;
  }

  // 查找或登记操作名和结果组合，返回地址稳定的序列。
  const Series &intern(std::string_view op, std::string_view outcome) {
    // 与采集端读取标签共用互斥锁，避免编号可见时对应序列尚未追加。
    auto lock = std::unique_lock(mutex_);
    // 复制两个视图作为持久键，仅首次出现时采用当前队尾下标。
    auto [it, inserted] = ids_.try_emplace({std::string(op), std::string(outcome)}, uint32_t(series_.size()));
    // 已存在的组合复用原有编号和标签。
    if (inserted) {
      // 用实例维度保存操作名，供在途和完成计数共用。
      monitor::TagSet tags{{monitor::TagKey::kInstance, std::string(op)}};
      // 只有明确结果才增加结果标签，无结果时保持基础维度。
      if (!outcome.empty()) tags.addTag(monitor::TagKey::kTag, outcome);
      // 按刚分配的编号追加序列，已有序列的地址保持不变。
      series_.push_back(Series{it->second, std::string(op), std::move(tags)});
    }
    // 在锁内按编号取引用，解锁后只读已构造的对象。
    return series_[it->second];
  }

  // instance=op, uid[, tag=outcome]
  // 采集完成总数时将组合键还原为操作标签和用户。
  static monitor::TagSet seriesUserTags(monitor::KeyedCountRecorder::Key key) {
    // 高三十二位是完整序列编号，复制标签后再补充用户。
    auto tags = instance().tags(uint32_t(key >> 32));
    // 从低半部还原用户，避免把用户信息写进共享序列。
    tags.addTag(monitor::TagKey::kUid, uidTag(key));
    // 交给采集器继续补充主机等公共标签。
    return tags;
  }

  // instance=op, uid, statusCode[, tag=outcome]
  // 失败计数还要从同一整数键拆出具体状态码。
  static monitor::TagSet failedUserTags(monitor::KeyedCountRecorder::Key key) {
    // 去掉低半部用户编号，留下序列和状态码。
    auto high = uint32_t(key >> 32);
    // 高半部的前十六位索引操作及结果标签。
    auto tags = instance().tags(high >> 16);
    // 用原始键低位恢复本次失败所属用户。
    tags.addTag(monitor::TagKey::kUid, uidTag(key));
    // 截取高半部的低十六位并转成可读状态名称。
    tags.addTag(monitor::TagKey::kStatusCode, StatusCode::toString(status_code_t(high)));
    // 每个失败键生成一份独立标签。
    return tags;
  }

  // tag=code, uid
  // 状态分布跨操作汇总，键中没有序列编号。
  static monitor::TagSet codeUserTags(monitor::KeyedCountRecorder::Key key) {
    // 将高半部状态码按数字写入通用标签。
    return {{monitor::TagKey::kTag, folly::to<std::string>(status_code_t(key >> 32))},
            // 低半部仍按相同方式表示用户。
            {monitor::TagKey::kUid, uidTag(key)}};
  }

  // Per-thread pointers into the registry, freed when the thread exits.
  // Bounded like the registry; they hold no per-user state.
  // 热路径仅在线程内保存全局序列指针，避免每次记录都争用注册表锁。
  struct ThreadCache {
    // 在线程退出时先标记缓存已销毁，后续守卫析构可绕过它。
    ~ThreadCache() { destroyed = true; }
    // 第一层按操作名查找，第二层区分空结果和不同完成结果。
    folly::F14FastMap<std::string, folly::F14FastMap<std::string, const Series *>> byOp;
    // Trivially destructible: still readable once the cache is gone.
    // 该标志独立于缓存对象，退出清理期间仍可读取。
    static inline thread_local bool destroyed = false;
  };

 private:
  // 按采集键里的编号复制公共标签。
  monitor::TagSet tags(uint32_t id) {
    // 与登记序列的追加操作互斥，保护按下标访问队列的过程。
    auto lock = std::unique_lock(mutex_);
    // 锁内完成拷贝，调用者解锁后可独立添加维度。
    return series_[id].tags;
  }

  // 从三类组合键中提取相同的用户字段。
  static std::string uidTag(monitor::KeyedCountRecorder::Key key) {
    // 先截到低三十二位，再按有符号表示生成用户文本。
    return folly::to<std::string>(int32_t(uint32_t(key)));
  }

  // 键拥有操作名和结果字符串，不依赖请求视图的寿命。
  using Key = std::pair<std::string, std::string>;
  // 同时保护编号映射和队列结构，保证两者对应。
  std::mutex mutex_;
  // 从字符串对反查稳定编号，避免重复登记。
  folly::F14FastMap<Key, uint32_t, folly::hasher<Key>> ids_;
  // 以双端队列存放实际序列，末尾追加不会使线程缓存的指针失效。
  std::deque<Series> series_;  // indexed by id; stable addresses
};

// 根据记录器模式及线程退出状态选择共享查找或本地复用。
const OperationRecorder::Series &OperationRecorder::series(std::string_view op, std::string_view outcome) const {
  // 引入注册表内部的线程缓存类型以检查其生命周期。
  using ThreadCache = Registry::ThreadCache;
  // 所有路径最终引用同一份进程级序列。
  auto &registry = Registry::instance();
  // Also for a guard ending during thread exit, after the cache is gone.
  // 客户端未启用线程缓存，或当前线程已析构缓存时，直接走加锁登记。
  if (!perThread_ || ThreadCache::destroyed) return registry.intern(op, outcome);
  // 仅使用线程缓存的路径才创建本线程的两级表。
  thread_local ThreadCache cache;
  // 用借用的操作名查找，命中无需构造新字符串。
  auto byOp = cache.byOp.find(op);
  // 首次遇到操作时复制名称并创建空的结果表。
  if (byOp == cache.byOp.end()) byOp = cache.byOp.try_emplace(std::string(op)).first;
  // 同一操作的不同完成结果分别缓存。
  auto it = byOp->second.find(outcome);
  // 本线程尚未见过该组合才需要访问共享表。
  if (it == byOp->second.end())
    // 保存由注册表长期持有的地址，线程退出只销毁本地索引。
    it = byOp->second.try_emplace(std::string(outcome), &registry.intern(op, outcome)).first;
  // 返回实际序列，守卫跨线程结束时也可读取。
  return *it->second;
}

// 前缀区分客户端与服务端，布尔选项控制序列复用和按用户计数方式。
OperationRecorder::OperationRecorder(std::string_view prefix, bool perThread)
    // 保存模式供后续序列查找使用。
    : perThread_(perThread),
      // 完成总数在采集时按序列和用户恢复标签。
      total_(fmt::format("{}_total", prefix), &Registry::seriesUserTags, perThread),
      // 失败计数选用额外解码状态码的回调。
      failed_(fmt::format("{}_failed", prefix), &Registry::failedUserTags, perThread),
      // 在途量靠开始和结束相互抵消，采集时不能清零。
      running_(fmt::format("{}_running", prefix), false),
      // 状态码计数只按码值和用户聚合。
      code_(fmt::format("{}_code", prefix), &Registry::codeUserTags, perThread),
      // 延迟样本在守卫结束时按完成标签写入。
      latency_(fmt::format("{}_latency", prefix)),
      // 每次操作提交一次累计尝试次数。
      retry_(fmt::format("{}_retry", prefix)),
      // 单独统计进入幂等检查的次数。
      idempotent_(fmt::format("{}_idempotent", prefix)),
      // 重复请求只在守卫结束确认后累计。
      duplicate_(fmt::format("{}_duplicate", prefix)) {}

}  // namespace hf3fs::meta
