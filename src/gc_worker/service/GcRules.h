#pragma once

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "GcWorkerConfig.h"
#include "GcWorkerTypes.h"
#include "client/kvcache/KvCacheKey.h"

namespace hf3fs::gc_worker::server {

// ---------------------------------------------------------------------------
// Eviction rule abstraction
// ---------------------------------------------------------------------------

/// Interface for an eviction rule.  Rules are evaluated in unison:
/// a blob is retained only if ALL rules accept it, evicted if ANY rule rejects it.
// 链处理器先逐条询问适用规则，全部放行才扣预算，任一拒绝只会标记删除候选。
class IGcRule {
 public:
  // 规则由本轮淘汰流程的基类智能指针持有，退出时连同派生类状态一起释放。
  virtual ~IGcRule() = default;
  /// Returns false if a matching rule rejects the blob (e.g. expired or over budget).
  /// Returns true if the blob satisfies the rule OR the rule does not apply to it.
  // 只试算当前对象能否保留，避免后续规则拒绝时还需回滚先前的扣款。
  virtual bool canRetain(const BlobEntry &entry) const = 0;
  /// Deduct the blob's size from this rule's budget (if applicable).
  // 调用方确认所有规则放行后再逐条记账，未匹配的规则必须保持余额不变。
  virtual void applyRetain(const BlobEntry &entry) = 0;
  /// Human-readable label for logging (e.g. "table:[t1,t2]" or "root:abc").
  // 给预算使用日志提供可辨认的表集合或根键。
  virtual std::string label() const = 0;
  // 返回本轮初始字节额度，用于与余额相减得到已保留大小。
  virtual uint64_t budget() const = 0;
  // 返回尚可分配给后续对象的字节数，不代表实际删除进度。
  virtual uint64_t remaining() const = 0;
};

/// Capacity budget and optional STATE idle-time limit scoped to table/user types.
// 隐式水位和显式表规则各有一份独立预算，同一对象可同时占用多份预算。
class TableRule : public IGcRule {
 public:
  // 用本轮链容量折算出的字节预算、表与用户范围以及扫描时间构造一条规则。
  TableRule(robin_hood::unordered_set<std::string> tables,
            uint64_t budget,
            UserType filterUserType,
            Duration stateMaxIdleTime,
            UtcTime now,
            Duration secondaryTsValidDuration,
            bool matchUndefinedTables = false)
      // 接管映射表名集合，同一规则内所有命中表共享额度。
      : tables_(std::move(tables)),
        // 保存按链容量与配置比例算出的初始字节数。
        budget_(budget),
        // 本轮开始尚未分配保留空间，余额等于全部预算。
        remaining_(budget),
        // 用户类型限制同时用于试算和实际扣减。
        filterUserType_(filterUserType),
        // 默认只按表名匹配，显式开启后还可覆盖未配置的物理表。
        matchUndefinedTables_(matchUndefinedTables),
        // 用扫描时刻减去最大空闲期得到固定截止点，零时长关闭过期判断。
        stateAccessCutoff_(stateMaxIdleTime > 0_s ? std::optional(now - stateMaxIdleTime) : std::nullopt),
        // 将扫描起点留给所有对象共用，避免遍历耗时改变有效期判断。
        now_(now),
        // 保留检查操作的有效时长，以便筛掉过期的次时间戳。
        secondaryTsValidDuration_(secondaryTsValidDuration) {}

  // 先限定规则适用范围，再分别检查 STATE 空闲期限和可用字节数。
  bool canRetain(const BlobEntry &entry) const override {
    // 表不在范围内时本规则无否决权，即使余额已用尽也放行。
    if (!matchesTable(entry)) return true;
    // 用户类型不匹配时跳过本规则的时限和容量检查。
    if (!userTypeMatchs(entry.userType)) return true;
    // Include valid secondary accesses using the same logic as GC ordering,
    // without applying eviction age boosts. Expiry is independent of capacity.
    // 仅为启用了空闲限制的 STATE 检查时间，普通块直接进入容量判断。
    if (stateAccessCutoff_ && entry.blobType == BlobType::STATE &&
        // 有效访问严格早于截止点才过期，恰好到期仍可参与容量比较。
        latestAccessTime(entry.accessTimestamp, now_, secondaryTsValidDuration_) < *stateAccessCutoff_) {
      // 即使预算充足也拒绝过期对象，调用方将其列为条件删除候选。
      return false;
    }
    // 比较完整对象的字节数，恰好用尽余额也允许保留。
    return remaining_ >= entry.size;
  }

  // 在同一轮串行评估中兑现已通过的保留决定，期间没有其他对象插入扣减。
  void applyRetain(const BlobEntry &entry) override {
    // 调用方会通知所有适用规则，需再次区分真正匹配与范围之外的放行。
    if (matchesTable(entry) && userTypeMatchs(entry.userType)) {
      // 按对象完整长度扣减共享额度，前面的试算已确认余额足够。
      remaining_ -= entry.size;
    }
  }

  // 区分只按表名生效与额外覆盖未配置物理表的规则。
  std::string label() const override {
    // 追加标记表示还匹配未配置表，空名称集合也可能有此范围。
    return fmt::format("table:[{}]{}", fmt::join(tables_, ","), matchUndefinedTables_ ? "+undefined" : "");
  }
  // 向日志暴露固定上限，后续保留操作不会修改它。
  uint64_t budget() const override { return budget_; }
  // 当前余额随已保留对象递减，供调用方统计本规则已用字节数。
  uint64_t remaining() const override { return remaining_; }

 protected:
  // Explicit names match effective tables; undefined status comes from the physical table.
  // 表名匹配和未配置状态是两条独立的命中路径。
  bool matchesTable(const BlobEntry &entry) const {
    // 显式名称比较映射表，额外开关检查物理表是否缺席于配置快照。
    return tables_.count(entry.table) > 0 || (matchUndefinedTables_ && entry.isUndefinedTable);
  }

  // Check if the user type matches the filter of this rule.
  // 按规则的过滤类型判断条目归属，未知的条目类型不会命中指定的 WEB 或 API。
  bool userTypeMatchs(UserType userType) const {
    // 分支依据是配置值，传入的用户类型只在具体类别下比较。
    switch (filterUserType_) {
      // 通配配置覆盖所有条目，包括未识别出用户类型的对象。
      case UserType::ANY:
      // 配置本身为 UNKNOWN 时同样不限制用户类别。
      case UserType::UNKNOWN:
        // 通过用户筛选后仍需服从该规则的过期与容量限制。
        return true;
      // 网页用户专属额度只对明确识别的 WEB 条目生效。
      case UserType::WEB:
        // 其他类别不会占用这份网页用户预算。
        return userType == UserType::WEB;
      // 接口用户规则与网页用户规则分别核算。
      case UserType::API:
        // 只有明确标记为 API 的对象才受这项限制。
        return userType == UserType::API;
      // 未列举的过滤枚举沿用不限定用户的分支。
      default:
        // 未知配置值不会让所有对象都绕过这条表规则。
        return true;
    }
  }

 private:
  // 保存显式命中的有效表名，包含虚拟映射后的名称。
  robin_hood::unordered_set<std::string> tables_;
  // 这组表在当前链上合计可保留的初始字节数。
  uint64_t budget_;
  // 按排序顺序分配给已保留对象后剩余的字节数。
  uint64_t remaining_;
  // 限定哪类用户参与这份预算以及 STATE 过期检查。
  UserType filterUserType_;
  // 允许物理表未配置的对象绕过名称筛选，用户筛选仍然生效。
  bool matchUndefinedTables_;
  // 有值时表示 STATE 最早可接受的访问时刻，空值表示不设时限。
  std::optional<UtcTime> stateAccessCutoff_;
  // 链扫描开始时刻，供次时间戳有效性判断使用。
  UtcTime now_;
  // 检查操作可延长对象有效访问时间的窗口长度。
  Duration secondaryTsValidDuration_;
};

/// Capacity-budget rule scoped to a single root key.
// 热点阈值为正且已配置表中该根的入选成员总字节数超过阈值时，链处理器为该根单独设限。
class RootRule : public IGcRule {
 public:
  // 以原始根键和热点阈值字节数建立本轮共享额度。
  RootRule(std::string root, uint64_t budget)
      // 保存根键原始字节，比较时不依赖可打印表示。
      : root_(std::move(root)),
        // 阈值本身就是该根的总保留上限，并非超出阈值的部分。
        budget_(budget),
        // 初始额度全部可用，随后按保留顺序分配给同根对象。
        remaining_(budget) {}

  // 调用方已排除未配置表，此处只按根键限制，未入选热点的同根对象也受约束。
  bool canRetain(const BlobEntry &entry) const override {
    // 其他根无需消耗这里的额度，因此本规则不会否决它们。
    if (entry.blobKey.root != root_) return true;
    // 同根对象必须完整放入剩余空间，不能只保留部分字节。
    return remaining_ >= entry.size;
  }

  // 所有表规则和根规则都同意后，才把本对象计入所属根。
  void applyRetain(const BlobEntry &entry) override {
    // 不同表中的相同根共用一份额度，其他根的放行不应扣款。
    if (entry.blobKey.root == root_) {
      // 扣除本次保留的字节数，后续同根对象只能使用余额。
      remaining_ -= entry.size;
    }
  }

  // 日志中将含不可打印字节的根键转为十六进制表示，避免原始二进制混入文本。
  std::string label() const override { return fmt::format("root:{}", kvcache::displayKey(root_)); }
  // 提供根的原始字节阈值，供计算本轮已用额度。
  uint64_t budget() const override { return budget_; }
  // 提供该根尚未被保留对象占用的字节数。
  uint64_t remaining() const override { return remaining_; }

 private:
  // 匹配 Blob 键中的根字段，不包含物理表名或映射表名。
  std::string root_;
  // 当前链为该根设置的固定字节上限。
  uint64_t budget_;
  // 仅随通过全部检查的同根对象递减的可用字节数。
  uint64_t remaining_;
};

// 在分配保留预算之前调整对象排序，命中复用条件本身不会直接触发删除。
class PriorityCalculator {
 public:
  // 接收参与排序调整的表名集合和按配置顺序排列的复用条件。
  PriorityCalculator(robin_hood::unordered_set<std::string> tables, std::vector<ReuseRuleConfig> configs)
      // 接管表名集合，逐对象计算时先按映射表快速排除无关对象。
      : tables_(std::move(tables)) {
    // 按原顺序提取配置值，使本轮每个对象都按同一组条件匹配。
    for (auto &config : configs) {
      // 每项配置形成一组必须同时满足的条件，各组之间任一命中即可。
      rules_.push_back(ReuseRule{
          // 保存用户过滤条件，ANY 允许任意用户类型。
          .user_type = config.user_type(),
          // 保存对象类别限制，区分 STATE 与 BLOCK。
          .blob_type = config.blob_type(),
          // 预先转成整秒，与条目的淘汰年龄使用相同单位。
          .evict_age_lower_bound = config.evict_age_lower_bound().asSec().count(),
          // 条目的元数据深度恰好等于配置下限时也算命中深度条件。
          .depth_lower_bound = config.depth_lower_bound(),
          // 保存要求精确相等的访问次数，零表示筛选未访问对象。
          .access_count = config.access_count(),
      });
    }
  }

  // 一组复用筛选条件，用于逐项比较已合并的对象元数据。
  struct ReuseRule {
    // 用户类型已知时用于限定参与匹配的人群。
    UserType user_type;
    // 对象类型已知时用于限定适用的缓存种类。
    BlobType blob_type;
    // 距有效访问的最少秒数，比较时尚未应用大对象年龄调整。
    int64_t evict_age_lower_bound;
    // 条目元数据中的最小深度，与排序平局时使用的键深度来源不同。
    uint64_t depth_lower_bound;
    // 要求命中的跨副本最大访问次数，不是次数上限。
    uint64_t access_count;
  };

  // 返回保留排序使用的优先级，数值较大的对象先尝试占用预算。
  uint32_t calculate(const BlobEntry &entry) const {
    // 未列入优先级配置的映射表无需扫描复用条件。
    if (!tables_.count(entry.table)) {
      // 保持默认最高排序值，仍需接受后续容量和过期检查。
      return UINT32_MAX;
    }
    // 按配置顺序查找首个完整命中的条件组，失败时只跳过当前组。
    for (auto &rule : rules_) {
      // 条目用户未知或规则为 ANY 时免做用户类别限制。
      if (entry.userType != UserType::UNKNOWN && rule.user_type != UserType::ANY &&
          !(rule.user_type == entry.userType)) {
        // 已知用户与指定类别不符，后面的条件组仍可能命中。
        continue;
      }
      // 对象类型未知时也允许继续匹配，已知类型则要求通配或一致。
      if (entry.blobType != BlobType::UNKNOWN && rule.blob_type != BlobType::ANY &&
          !(rule.blob_type == entry.blobType)) {
        // 类别冲突时无需继续检查这一组的次数和年龄。
        continue;
      }
      // 访问次数必须精确相等，空闲秒数和元数据深度都须达到下界。
      if (!(entry.accessCount == rule.access_count && entry.evictAge >= rule.evict_age_lower_bound &&
            entry.depth >= rule.depth_lower_bound)) {
        // 任一数值条件不满足都不能据此降低保留顺序。
        continue;
      }
      // 首个命中组直接以访问次数作为优先级，次数越少越晚分配预算。
      return entry.accessCount;  // evicted first
    }
    // 条件组为空或全部未命中时，与未参与调整的表保持相同优先级。
    return UINT32_MAX;
  }

  // 标签列出参与复用筛选的表范围，不表示这些表内的所有对象都命中。
  std::string label() const { return fmt::format("filter_never_reuse:[{}]", fmt::join(tables_, ",")); }

 private:
  // 优先级筛选按有效表名限定范围，不使用表预算规则的未配置表开关。
  robin_hood::unordered_set<std::string> tables_;
  // 保存本轮已换算为整秒的条件组，供链内所有对象重复使用。
  std::vector<ReuseRule> rules_;
};

}  // namespace hf3fs::gc_worker::server
