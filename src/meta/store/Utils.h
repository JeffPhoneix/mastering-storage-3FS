#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <fcntl.h>
#include <folly/Likely.h>
#include <folly/Overload.h>
#include <folly/Random.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/MurmurHash3.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {

// 路径解析的中间结果有多种表示，统一取出当前对象编号供下一步查找。
template <typename T>
inline InodeId getInodeId(T &&val) {
  // 按实际持有的类型分派，避免为了读取编号额外加载节点。
  return folly::variant_match(
      std::forward<T>(val),
      // 完整节点直接提供自己的编号。
      [](const Inode &inode) { return inode.id; },
      // 目录项取所指对象的编号，不能误用存放该项的父目录编号。
      [](const DirEntry &entry) { return entry.id; },
      // 尚未加载的父目录可直接以编号参与查找。
      [](const InodeId &id) { return id; },
      // 权限缓存命中时，二元组首项保留对应目录编号。
      [](const std::pair<InodeId, Acl> &cachedAcl) { return cachedAcl.first; });
}

// 取出目录权限供路径遍历检查，解析器会在缓存权限拒绝访问时绕过缓存复查。
template <typename T>
inline Acl getDirectoryAcl(T &&val) {
  // 分别读取节点、目录项或权限缓存携带的权限信息。
  return folly::variant_match(
      std::forward<T>(val),
      // 已取得完整节点时使用节点自身的权限字段。
      [](const Inode &inode) {
        // 调用方应先排除非目录节点，调试构建在此检查前提。
        assert(inode.isDirectory());
        // 按值返回，调用者无需维持原变体中的节点引用。
        return inode.acl;
      },
      // 目录项冗余保存目录权限，可省去一次节点查询。
      [](const DirEntry &entry) {
        // 只有目录且携带权限副本时才允许解引用可选字段。
        assert(entry.isDirectory() && entry.dirAcl.has_value());
        // 取出权限副本供当前路径分量的访问检查使用。
        return *entry.dirAcl;
      },
      // 缓存命中时直接使用编号旁的权限值。
      [](const std::pair<InodeId, Acl> &cachedAcl) { return cachedAcl.second; });
}

// 检查路径中间对象的类型，支持无需加载完整节点的目录判断。
template <typename T>
inline InodeType getInodeType(T &&val) {
  // 跟随变体当前分支取类型，供父目录检查拒绝非目录对象。
  return folly::variant_match(
      std::forward<T>(val),
      // 完整节点依据其实际数据类型判定。
      [](const Inode &inode) { return inode.getType(); },
      // 目录项已保存目标类型，可以直接判断能否继续向下解析。
      [](const DirEntry &entry) { return entry.type; },
      // 父目录权限缓存只写入目录，因此命中的二元组可以直接判为目录。
      [](const std::pair<InodeId, Acl> &) { return InodeType::Directory; });
}

// 路径解析和布局迁移等操作要求节点存在，用此回调把缺键转成业务错误。
template <typename T>
inline Result<T> checkMetaFound(std::optional<T> val) {
  // 作为结果链的成功回调时，空值只表示缺键，底层读错误会绕过此处。
  if (!val.has_value()) {
    // 向上返回未找到，调用方可据此区分缺失与事务故障。
    return makeError(MetaCode::kNotFound);
  }
  // 将已有对象移交结果容器，避免复制完整节点。
  return std::move(val.value());
}

// Lock-free top-k statistics based on a count-min sketch (CMS).
// 用多行散列计数估算热点编号，另存候选键以便周期性枚举排名。
class TopK {
 public:
  // 保存统计类别名，用于区分节点访问与目录项访问日志。
  explicit TopK(std::string name)
      : name_(std::move(name)) {}

  // 后台任务周期性读取这些热更新参数，收集时切换下一轮统计配置。
  struct Config : ConfigBase<Config> {
    // 每轮最多返回的热点数量必须小于一千，零表示暂停采集。
    CONFIG_HOT_UPDATED_ITEM(k, 10u, [](auto v) { return v < 1000; });
    // 采样概率作用于整次增量调用，默认四分之一。
    CONFIG_HOT_UPDATED_ITEM(sample, 0.25);
    // 日志筛选使用还原后的估算次数，候选入表时会折算为采样次数。
    CONFIG_HOT_UPDATED_ITEM(threshold, 10000u);
    // 服务后台按此间隔汇总并重置两类热点统计。
    CONFIG_HOT_UPDATED_ITEM(interval, 5_s);
  };

  // 对一个节点编号累加本次访问权重，目录分页时权重可以是整页条数。
  void add(InodeId inodeId, uint32_t cnts) {
    // 零增量或排名数为零时跳过散列与采样开销。
    if (cnts == 0 || !k_.load(std::memory_order_relaxed)) {
      // 未启用统计时不会主动分配计数表。
      return;
    }
    // 以获取语义读取表指针，与后台首次发布指针时的释放语义配对。
    auto *table = table_.load(std::memory_order_acquire);
    // 首次收集尚未建表时无法累计计数。
    if (table == nullptr) {
      // 放弃本次访问，不在请求线程等待后台初始化。
      return;
    }
    // 将热更新的概率限制在零到一之间。
    auto sample = std::clamp(sample_.load(std::memory_order_relaxed), 0.0, 1.0);
    // 零概率直接跳过，满概率直接计入，其余情况只为整批增量抽样一次。
    if (sample <= 0.0 || (sample < 1.0 && !folly::Random::randBool(sample))) {
      // 未被抽中的增量不进入任何一行，也不参与候选筛选。
      return;
    }

    // 用完整的六十四位节点编号作为各行的共同散列输入。
    const uint64_t rawKey = inodeId.u64();
    // 行宽为二的幂，可通过低位掩码将散列值映射到列号。
    const uint32_t mask = kCmsWidth - 1;
    // 以最大计数起步，随后取各行更新后的最小值。
    uint32_t est = std::numeric_limits<uint32_t>::max();
    // 每行使用不同种子，同一编号在所有行都累加相同权重。
    for (uint32_t d = 0; d < kCmsDepth; ++d) {
      // 把当前行号作为种子，降低两个编号在各行同时碰撞的机会。
      auto idx = hash(rawKey, d) & mask;
      // 按行优先定位原子计数器，并发累加返回本次更新之前的桶值。
      auto prev = table[size_t(d) * kCmsWidth + idx].fetch_add(cnts, std::memory_order_relaxed);
      // 将本次权重计入估算，取小值减轻其他编号碰撞造成的高估。
      est = std::min(est, prev + cnts);
    }
    // 以采样后的原始次数比较门槛，只让可能进入日志的编号竞争候选位置。
    if (UNLIKELY(est >= candidateRawThreshold_.load(std::memory_order_relaxed))) {
      // 尝试登记编号，已有候选仍从计数表读取最新估值。
      maybeAddCandidate(rawKey);
    }
  }

  // 返回当前采样窗口的访问量估计，不要求该编号已经进入候选集合。
  size_t count(InodeId inodeId) const {
    // 统计停用时即使仍保留表内存也不返回历史估值。
    if (!k_.load(std::memory_order_relaxed)) {
      // 用零表示当前没有可用的计数。
      return 0;
    }
    // 获取已完成初始化的表，所有权仍由统计实例持有。
    auto *table = table_.load(std::memory_order_acquire);
    // 尚未首次启用时表指针为空。
    if (table == nullptr) {
      // 缺少计数表时按零次访问返回。
      return 0;
    }
    // 用与采样路径相同的范围约束得到还原系数的分母。
    auto sample = std::clamp(sample_.load(std::memory_order_relaxed), 0.0, 1.0);
    // 采样关闭时无法按比例推算访问总量。
    if (sample <= 0.0) {
      // 直接返回零，避免以零作为除数。
      return 0;
    }
    // 将最小桶计数除以采样概率并截去小数，结果只用于近似统计。
    return size_t(rawEstimate(table, inodeId.u64()) / sample);
  }

  // 后台先用上一轮参数估算排名，再原地清表并发布下一轮参数。
  std::vector<std::pair<InodeId, size_t>> collectAndReset(const Config &cfg) {
    // 每个结果项保存原始节点编号及按采样率还原的次数。
    std::vector<std::pair<InodeId, size_t>> top;
    // 当前轮截取数量取自上次发布值，避免新配置追溯改变旧排名。
    const auto previousK = k_.load(std::memory_order_relaxed);
    // 还原旧计数必须沿用采集这些计数时使用的概率。
    const auto previousSample = std::clamp(sample_.load(std::memory_order_relaxed), 0.0, 1.0);
    // 读取当前计数表，首次收集时可能尚未分配。
    auto *table = table_.load(std::memory_order_acquire);

    // 只有上一轮实际启用了排名、采样和计数表才计算热点。
    if (table != nullptr && previousK > 0 && previousSample > 0.0) {
      // 预先求采样概率的倒数，供所有候选复用。
      const double scale = 1.0 / previousSample;
      // 遍历并发候选表中的编号，散列桶本身无法反推出原始键。
      for (auto it = candidates_.cbegin(); it != candidates_.cend(); ++it) {
        // 按候选键重新读取各行计数，纳入成为候选之后的访问。
        auto raw = rawEstimate(table, it->first);
        // 排除当前估值为零的候选，避免产生无访问量的排名项。
        if (raw > 0) {
          // 将原始编号还原为节点类型，并保存放大后的整数估值。
          top.emplace_back(InodeId(it->first), size_t(raw * scale));
        }
      }
      // 按估算访问量降序排列，便于截取最热的一段。
      std::sort(top.begin(), top.end(), [](const auto &a, const auto &b) { return a.second > b.second; });
      // 候选数不足时保留现有结果，不补虚构的零值项。
      if (top.size() > previousK) {
        // 只保留上一轮指定的前若干名。
        top.resize(previousK);
      }
    }

    // 已分配的表即使下轮停用也原地复用，避免释放并发访问者持有的指针。
    if (table != nullptr) {
      // 逐桶遍历所有行和列，窗口切换并非全表原子快照。
      for (size_t i = 0, n = size_t(kCmsWidth) * kCmsDepth; i < n; ++i) {
        // 排名读取后、桶清零前的增量可能被直接抹去，同一次访问在四行中也可能跨越两轮。
        table[i].store(0, std::memory_order_relaxed);
      }
      // 清掉旧候选，新窗口需重新达到入选门槛。
      candidates_.clear();
    }

    // 读取下一轮排名上限，决定是否首次分配计数表。
    const auto nextK = cfg.k();
    // 只有从未建表且本轮要启用统计时才分配内存。
    if (nextK > 0 && table == nullptr) {
      // 由实例独占连续的原子计数数组，按行宽乘行数确定总桶数。
      tableOwned_ = std::make_unique<std::atomic<uint32_t>[]>(size_t(kCmsWidth) * kCmsDepth);
      // 初始化完成后发布裸指针，请求侧通过获取加载观察已构造的数组。
      table_.store(tableOwned_.get(), std::memory_order_release);
    }
    // 更新后续抽样概率，实际使用处会将其限制到合法范围。
    sample_.store(cfg.sample(), std::memory_order_relaxed);
    // 将日志门槛换算成原始采样计数，减少请求热路径的计算。
    candidateRawThreshold_.store(candidateThreshold(cfg), std::memory_order_relaxed);
    // 最后发布下一轮排名上限，各个配置原子量不组成一致快照。
    k_.store(nextK, std::memory_order_release);
    // 返回清零前收集的排名，新一轮计数留在复用的表内。
    return top;
  }

  // 服务定时任务调用此入口，完成一次窗口轮换并输出达到条件的热点。
  void log(const Config &cfg) {
    // 输出按当前门槛筛选，刚结束的窗口仍按上轮发布的采样率和名额计算排名。
    const auto threshold = cfg.threshold();
    // 即使没有候选值得输出，也要推进窗口并应用下一轮配置。
    auto top = collectAndReset(cfg);
    // 只为通过筛选的编号构造日志文本。
    std::vector<std::string> filtered;
    // 按估值从大到小检查已截取的排名项。
    for (const auto &[inodeId, cnts] : top) {
      // 已选不足十项时超过固定下限即可入选，超过配置门槛则不限这十个名额。
      if ((filtered.size() < 10 && cnts > kMinLogCount) || cnts > threshold) {
        // 将节点编号与估算次数配对，保持排名顺序。
        filtered.push_back(fmt::format("{}: {}", inodeId, cnts));
      }
    }
    // 无符合条件的热点时跳过本轮日志输出。
    if (!filtered.empty()) {
      // 合并为当前统计类别的一条日志，避免逐编号打印。
      auto msg = fmt::join(filtered.begin(), filtered.end(), ", ");
      XLOGF(INFO, "topk {}: {}", name_, msg);
    }
  }

  // 节点加载路径按被读取的节点编号统计尝试次数。
  static TopK &inodes() {
    // 进程内所有请求共用这一组节点计数，缺键和失败读取也会被采样。
    static TopK inodes("inodes");
    // 返回常驻实例，后台收集与请求累加作用于同一张表。
    return inodes;
  }

  // 按父目录统计，点查在名称校验前计一次，分页按实际取得的条目数加权。
  static TopK &entries() {
    // 单独建表，避免同一编号的节点读取与子项访问互相累加。
    static TopK entries("entries");
    // MetaCache 返回的目录页也计入这里，因此估值不能当作数据库读请求数。
    return entries;
  }

 private:
  // 每行有六万五千五百三十六个桶，列号取散列结果低十六位。
  static constexpr uint32_t kCmsWidth = 1u << 16;
  // 每个编号同时映射到四行，估算时选择最小桶值。
  static constexpr uint32_t kCmsDepth = 4u;
  // 前十个输出名额可用的固定次数门槛，判断采用严格大于。
  static constexpr size_t kMinLogCount = 5000;
  // 候选表的目标容量，检查与插入分离使并发写入可能略超此值。
  static constexpr size_t kMaxCandidates = 1024;

  // 将行号作为种子，为同一个编号生成该行的列定位值。
  static uint32_t hash(uint64_t key, uint32_t seed) {
    // 预留三十二位输出空间供散列函数写入。
    uint32_t h = 0;
    // 对整个编号的字节表示计算带种子的散列值。
    MurmurHash3_x86_32(&key, sizeof(key), seed, &h);
    // 调用方再按表宽截取有效列号。
    return h;
  }

  // 在不修改计数的情况下估算一个键的原始采样次数。
  static uint32_t rawEstimate(const std::atomic<uint32_t> *table, uint64_t key) {
    // 取与累加路径一致的列掩码，确保读写落在同一组桶。
    const uint32_t mask = kCmsWidth - 1;
    // 从最大值开始归约，避免初始值压低真实的桶计数。
    uint32_t est = std::numeric_limits<uint32_t>::max();
    // 逐行重算位置，读到的是各桶各自的瞬时值。
    for (uint32_t d = 0; d < kCmsDepth; ++d) {
      // 行号和键必须与写入时一致，否则会读到无关编号的计数。
      auto idx = hash(key, d) & mask;
      // 原子读取当前桶并保留最小值，读取各行期间其他线程仍可累加。
      est = std::min(est, table[size_t(d) * kCmsWidth + idx].load(std::memory_order_relaxed));
    }
    // 返回未按采样率放大的估值，便于查询和汇总分别换算。
    return est;
  }

  // 将两条日志准入条件中较宽松的一条换算成候选筛选门槛。
  static uint32_t candidateThreshold(const Config &cfg) {
    // 按实际抽样时使用的概率范围换算。
    double sample = std::clamp(cfg.sample(), 0.0, 1.0);
    // 两种输出条件满足任一即可，提前筛选不能只看较高门槛。
    double minLogged = std::min<double>(kMinLogCount, cfg.threshold());
    // 按概率缩小门槛并截断，至少需要一次采样计数才可入选。
    return std::max<uint32_t>(1, uint32_t(minLogged * sample));
  }

  // 仅维护可枚举的热点编号，具体访问量始终由计数表维护。
  void maybeAddCandidate(uint64_t rawKey) {
    // 热点可能在每次累加时达标，已登记的键无需重复插入。
    if (candidates_.find(rawKey) != candidates_.cend()) {
      // 直接保留原候选位置，不更新占位值。
      return;
    }
    // 先检查候选数量再插入，两个步骤之间其他线程也可能加入新键。
    if (candidates_.size() >= kMaxCandidates) {
      // 达到目标容量后跳过新编号，它在散列表里的计数仍会增长。
      return;
    }
    // 以固定值占位，并发插入相同编号只需保留一个键。
    candidates_.insert(rawKey, 1);
  }

  // 日志中的类别名称，区分两组独立计数。
  std::string name_;
  // 当前窗口的排名上限，首次后台轮换前为零以关闭采集。
  std::atomic<size_t> k_{0};
  // 请求抽样与估值还原共用的概率，初始不采样。
  std::atomic<double> sample_{0.0};
  // 当前窗口的原始计数门槛，在首次读取配置前取最大值。
  std::atomic<uint32_t> candidateRawThreshold_{std::numeric_limits<uint32_t>::max()};
  // 独占底层数组，停用统计时也保留分配，直至实例销毁。
  std::unique_ptr<std::atomic<uint32_t>[]> tableOwned_;
  // 原子发布供并发请求借用的数组首地址，空指针表示从未建表。
  std::atomic<std::atomic<uint32_t> *> table_{nullptr};
  // 用并发映射保存可枚举的候选编号，值仅作占位。
  folly::ConcurrentHashMap<uint64_t, uint8_t> candidates_;
};

// 按本地路由视图选出承担幂等记录和失活会话清理的节点，不提供分布式互斥。
inline bool isFirstMeta(hf3fs::client::ICommonMgmtdClient &mgmtd, flat::NodeId nodeId) {
  // 从管理客户端取得本次比较使用的路由快照。
  auto routing = mgmtd.getRoutingInfo();
  // 缺少路由时无法确认本节点应承担清理任务。
  if (!routing) {
    // 返回否，让调用方跳过本次清理。
    return false;
  }
  // 按路由快照中的节点类型和心跳状态筛选，本次选择不会再向节点探活。
  auto nodes = routing->getNodeBy(flat::selectNodeByType(flat::NodeType::META) && flat::selectActiveNode());
  // 以节点编号最小者为首，各节点在相同视图下可独立得到同一选择。
  auto first =
      std::min_element(nodes.begin(), nodes.end(), [](auto &a, auto &b) { return a.app.nodeId < b.app.nodeId; });
  // 空集合没有负责人，非空时只有本机编号与最小值相同才返回真。
  return first != nodes.end() && first->app.nodeId == nodeId;
}

}  // namespace hf3fs::meta::server
