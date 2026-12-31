#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <folly/String.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/hash/Hash.h>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Size.h"
#include "common/utils/SysResource.h"
#include "common/utils/TokenBucketRateLimiter.h"

namespace hf3fs::storage {

// Classifies users and enforces per-disk bandwidth and IOPS budgets.
//
// Disk QoS targets IOPS/bandwidth-bound disks (HDD):
//
// Three priority classes (high > medium > low) share each disk's *total* budgets via
// cascaded token buckets. Each disk owns, per {read, write} x {bytes, IOs} dimension, one
// bucket per queueing class (medium and low), all filled at the disk's total budget rate:
//
//              medium bucket       low bucket
//   high    :  forceCharge         forceCharge      (never delayed nor rejected by disk budgets)
//   medium  :  reserveWithin  -->  forceCharge      (charge low only when admitted)
//   low     :                      reserveWithin
//
// Every class unconditionally charges the buckets of all lower classes, so each queueing
// class sees only the capacity left over by the classes above it: medium yields to high
// exactly as low yields to high + medium. forceCharge debt is clamped (maxDebtSeconds), so
// a lower class recovers within a bounded time after a higher-class burst ends.
//
// Queueing classes go through reserveWithin(): admitted after a bounded wait, or rejected
// without charging when the wait would exceed the class's max wait (the caller returns
// kBandwidthThrottled and the client backs off and retries).
//
// Guaranteed floors (medium/low_guaranteed_*) default to 0 for bytes and 10 for IOPS.
// A value of 0 disables that floor. Each dimension budgeted by the disk rule tries
// its cascaded bucket first, then the class's private floor bucket if configured.
// A dimension with no floor still needs admission from its cascaded bucket.
// Floors give queueing classes capacity under sustained higher-class saturation.
// The shared budget remains fully borrowable, so a lone class can reach the shared
// budget plus its own floor. Floor-admitted traffic still cascades into lower-class
// buckets. For each dimension, worst-case disk load is the shared budget plus the
// sum of the floors.
//
// An omitted rule budget disables that dimension. An operation with no configured rate
// skips disk admission and fair dispatch. Client writes check their per-UID rate cap before
// acquiring the write semaphore, chunk locks or RDMA buffers. With fair dispatch enabled,
// low-priority writes reserve the shared rate at local dispatch.
//
// max_user_bandwidth_ratio (default 0 = off) caps each medium- or low-priority uid's
// bandwidth and IOPS on each disk. High-priority users bypass these caps. Per-uid
// buckets are independent by disk and operation, or shared across operations when
// share_read_write_bucket is on.
//
// share_read_write_bucket (default off): when enabled, reads and writes charge the same
// buckets instead of independent ones. Each op still uses its own configured rate, and
// bucket debt is tracked in time units, so the combined constraint per class becomes
//   read_bytes / read_rate + write_bytes / write_rate <= 1   (per second)
// i.e. "the disk can do read_rate of reads OR write_rate of writes, or any linear mix" --
// which is how a single HDD spindle actually behaves (reads and writes compete for the
// same head). With independent buckets (default) the disk may be asked for read_rate +
// write_rate simultaneously. Toggling the flag at runtime is safe: the now-unused write
// buckets simply drain within the burst/debt bounds and stop being charged.
// 为存储服务按用户分级、按物理盘核算速率，返回等待时长供调用协程执行。
class UserQosLimiter {
  // 前置声明只读策略快照的内部布局，外部通过共享指针传递。
  struct DiskRates;

 public:
  // 读写枚举值直接用作速率数组下标，共享桶时仍按原操作选速率。
  enum class Op { kRead, kWrite };
  // 高优先级只记账，中优先级还要给低优先级记账，低优先级可另走公平队列。
  enum class Priority : uint8_t { kHigh = 0, kMedium = 1, kLow = 2 };
  // 复用系统探测的介质分类，盘信息不足时以未知类型参与匹配。
  using DiskMediaType = SysResource::DiskMediaType;

  // 一条规则同时描述磁盘选择条件和命中后整套读写策略。
  class DiskRuleConfig : public ConfigBase<DiskRuleConfig> {
    // 校验可选速率，区分未配置与显式填写非法值。
    static bool validRate(std::optional<uint64_t> rate) {
      // Omission disables the limit. The signed bound rejects negative TOML integers.
      // 缺省表示关闭，显式速率必须为正且不超过有符号六十四位上限。
      return !rate || (*rate > 0 && *rate <= uint64_t{std::numeric_limits<int64_t>::max()});
    }

    // 精确型号去掉首尾空白后与探测值逐字匹配。
    CONFIG_ITEM(model, std::optional<std::string>{});
    // 型号前缀适合覆盖同系列磁盘，不能同时指定精确型号。
    CONFIG_ITEM(model_prefix, std::optional<std::string>{});
    // 指定介质时还需满足介质条件，省略时不限制类型。
    CONFIG_ITEM(media_type, std::optional<DiskMediaType>{});
    // 每块盘每秒可读字节数，缺省时不检查读带宽。
    CONFIG_ITEM(read_bytes_per_disk, std::optional<Size>{}, validRate);
    // 每盘读 IOPS 按准备出的读段数计费，同盘多个目标合并，缓存命中和内联数据不计。
    CONFIG_ITEM(read_iops_per_disk, std::optional<uint64_t>{}, validRate);
    // 每块盘每秒可写字节数，写请求按写负载长度累加。
    CONFIG_ITEM(write_bytes_per_disk, std::optional<Size>{}, validRate);
    // 每块盘每秒可写操作数，批次中每个写负载计一次。
    CONFIG_ITEM(write_iops_per_disk, std::optional<uint64_t>{}, validRate);
    // 启用后写请求按写速率换算时间，再与读请求共用桶。
    CONFIG_ITEM(share_read_write_bucket, false);
  };

  // 汇集用户分级、调度深度、磁盘规则和各级等待策略。
  class Config : public ConfigBase<Config> {
    // 单用户比例允许从零到一，零关闭限制，一使用整盘速率作为上限。
    static bool validRatio(double value) { return value >= 0.0 && value <= 1.0; }

    // 在发布配置前排除有歧义或只有空白的型号条件。
    static bool validDiskRules(const std::vector<DiskRuleConfig> &rules) {
      // 按配置顺序检查所有规则，任何一项非法都拒绝整组。
      for (const auto &rule : rules) {
        // 区分缺省型号与显式空字符串，后者不能充当通配条件。
        const auto &model = rule.model();
        // 前缀同样保留是否显式设置的信息。
        const auto &prefix = rule.model_prefix();
        // 两种型号选择器互斥，指定任一种都必须包含非空白字符。
        if ((model && prefix) || (model && trimModel(model).empty()) || (prefix && trimModel(prefix).empty())) {
          // 避免无效选择器在后续匹配时退化成匹配所有磁盘。
          return false;
        }
      }
      // 允许没有型号条件的规则按介质匹配或作为全盘默认值。
      return true;
    }

    // Priority classification: high beats medium when a uid appears in both sets; all
    // other uids are low priority.
    // 高优先级名单先查，命中者不受单用户速率上限约束。
    CONFIG_HOT_UPDATED_ITEM(high_priority_uids, std::set<uint32_t>{});
    // 只有未命中高优先级名单的用户才按此名单进入中优先级。
    CONFIG_HOT_UPDATED_ITEM(medium_priority_uids, std::set<uint32_t>{});
    // Per-disk dispatch depth for low-priority UIDs, estimated as one slot per physical read
    // segment or write payload. 0 disables fair queueing. An oversized batch runs alone.
    // 低优先级客户端请求只为启用对应速率的盘申请槽位，深度为零时只做速率准入。
    CONFIG_ITEM(low_fair_queue_depth, uint32_t{0});
    // Maximum requests a single UID may leave waiting on a disk. 0 allows immediate grants only.
    // 逐盘限制同一用户等待的请求数，零仍允许即时授权。
    CONFIG_ITEM(low_fair_queue_max_pending_per_uid, uint32_t{64});
    // 将旧版平铺配置名登记为废弃项，当前逐盘速率从规则列表读取。
    CONFIG_DEPRECATED(excluded_disk_indices,
                      read_bytes_per_disk,
                      read_iops_per_disk,
                      write_bytes_per_disk,
                      write_iops_per_disk,
                      share_read_write_bucket,
                      max_user_coroutine_ratio,
                      max_low_priority_coroutine_ratio,
                      high_max_concurrent_writes,
                      medium_max_concurrent_writes,
                      low_max_concurrent_writes);
    // The last matching rule supplies the whole disk policy. An empty list disables disk QoS.
    // 热更新时重新匹配全部盘，后面的命中规则完整覆盖前面的策略。
    CONFIG_HOT_UPDATED_ITEM(disk_rules, std::vector<DiskRuleConfig>{}, validDiskRules);
    // Maximum fraction of each disk's byte/IOPS budgets available to one medium- or
    // low-priority uid. 0 disables the per-UID disk ratio.
    // 同一比例分别乘以带宽和操作速率，计算中低优先级用户的独立上限。
    CONFIG_HOT_UPDATED_ITEM(max_user_bandwidth_ratio, 0.0, validRatio);
    // Bucket capacity = rate x burst_seconds. Smaller -> smoother; larger -> burstier.
    // 突发容忍时间按秒配置，底层至少容纳当前一笔操作的成本。
    CONFIG_HOT_UPDATED_ITEM(burst_seconds, 0.5);
    // Debt cap for charging by higher classes: after a higher-class burst ends, a
    // queueing class recovers within this many seconds.
    // 强制记账只追加到当前时刻之后指定秒数，普通预留已超出此界时保留原债务。
    CONFIG_HOT_UPDATED_ITEM(max_debt_seconds, 3.0);
    // Per-class queueing bounds: a request whose expected wait exceeds its class's bound
    // is rejected with kBandwidthThrottled instead of piling up on the server. For a
    // request carrying a timeout, the effective bound is additionally capped at 80% of
    // its remaining time.
    // 中优先级预留所能接受的等待时间，仍受请求剩余时间约束。
    CONFIG_HOT_UPDATED_ITEM(medium_max_wait_time, 500_ms);
    // 分阶段时依次扣除用户预留和公平调度耗时，准备缓冲后还会按请求剩余时间收紧上限。
    CONFIG_HOT_UPDATED_ITEM(low_max_wait_time, 500_ms);
    // Guaranteed per-disk floors (0 = off): each enabled dimension falls back to its
    // own private floor bucket when the cascaded (leftover) bucket cannot admit it.
    // Floors are never borrowable by other classes. The rate applies to reads and writes
    // independently (or to the combined stream when share_read_write_bucket is on).
    // Worst-case disk load = budget + sum of floors.
    // 中优先级每盘私有保底带宽，零表示共享桶拒绝后无带宽兜底。
    CONFIG_HOT_UPDATED_ITEM(medium_guaranteed_bytes_per_disk, 0_GB);
    // 中优先级操作数保底仅在磁盘启用该维度时生效。
    CONFIG_HOT_UPDATED_ITEM(medium_guaranteed_iops_per_disk, uint64_t{10});
    // 低优先级共享带宽不足时可尝试此独立字节桶。
    CONFIG_HOT_UPDATED_ITEM(low_guaranteed_bytes_per_disk, 0_GB);
    // 低优先级每盘保底操作速率不与中优先级共享。
    CONFIG_HOT_UPDATED_ITEM(low_guaranteed_iops_per_disk, uint64_t{10});
  };

  // Per-call budget snapshot, read from hot-updatable config by the caller.
  // 单次准入先保存通用参数，再按操作和盘号派生具体预算。
  struct Budget {
    // 当前操作的每秒字节数，零跳过这一维。
    uint64_t bytesPerSec{};       // 0 = bytes dimension disabled.
    // 当前操作的每秒操作数，零也会关闭对应保底。
    uint64_t iops{};              // 0 = IOPS dimension disabled.
    // 普通预留与保底预留使用同一突发秒数。
    double burstSeconds{};        // bucket capacity = rate x burstSeconds.
    // 上级强制扣费时限制下级新增的时间债务。
    double maxDebtSeconds{};      // debt cap for charging by higher classes.
    // 允许预留的最长延迟，公平调度前后会扣减已耗时间。
    Duration maxWait{};           // queueing bound (unused for Priority::kHigh).
    // 为真时读写都选读桶组，预算数值仍来自各自操作。
    bool shareReadWrite{false};   // route both ops to the shared (read) bucket set.
    // 所属等级独享的每秒保底字节数，高优先级不使用。
    uint64_t floorBytesPerSec{};  // guaranteed floor, 0 = off (unused for kHigh).
    // 共享操作数桶拒绝后可尝试的每秒保底次数。
    uint64_t floorIops{};         // guaranteed floor, 0 = off (unused for kHigh).
    // 单用户每秒字节上限向下取整，结果为零则跳过。
    uint64_t userBytesPerSec{};   // hard per-uid bandwidth cap, 0 = off.
    // 单用户操作速率保留小数，可表达数秒才允许一次操作。
    double userIops{};            // hard per-uid IOPS cap, may be fractional, 0 = off.
    // 保存派生单盘用户上限所需的比例，通用预算尚无具体盘速率。
    double userBandwidthRatio{};
  };

  // 共享不可变策略，使延后调度的请求仍能使用准入时的磁盘规则。
  using DiskRatesSnapshot = std::shared_ptr<const DiskRates>;

  // Initialize per-disk state. Safe to call once before any admit().
  // 首次准入前按盘数一次建立桶数组，重新初始化会替换已有盘级计费状态。
  void init(uint32_t numberOfDisks) { disks_ = std::vector<DiskBuckets>(numberOfDisks); }

  // 存储算子启动时提供盘型号与介质列表，并注册策略热更新回调。
  void init(const Config &config, std::vector<std::string> diskModels, std::vector<DiskMediaType> diskMediaTypes = {}) {
    // 以型号列表长度确定物理盘索引的有效范围。
    init(diskModels.size());
    // 逐盘清理探测字符串，避免设备型号填充的空格干扰匹配。
    for (auto &model : diskModels) {
      // 将裁剪结果复制回自有字符串，后续刷新可反复使用。
      model = folly::trimWhitespace(model).str();
    }
    // 接管与盘号一一对应的型号列表。
    diskModels_ = std::move(diskModels);
    // 介质条目不足时补未知类型，过长时截到相同盘数。
    diskMediaTypes.resize(diskModels_.size(), DiskMediaType::UNKNOWN);
    // 保存介质信息，热更新时无需再次探测设备。
    diskMediaTypes_ = std::move(diskMediaTypes);
    // 先注册捕获当前实例和配置引用的回调，守卫销毁时注销。
    onDiskRatesUpdated_ = config.addCallbackGuard([this, &config] { refreshDiskRates(config); });
    // 主动发布初始策略，无须等待第一次配置变更。
    refreshDiskRates(config);
  }

  // 获取与发布端配对的只读快照，空指针表示当前没有匹配策略。
  DiskRatesSnapshot diskRatesSnapshot() const { return diskRates_.load(std::memory_order_acquire); }

  // 供批读入口快速判断是否有任一盘需要检查该方向的速率。
  static bool rateEnabled(Op op, const DiskRatesSnapshot &rates) {
    // 快照为空或所有盘都关闭该操作时跳过逐盘准入准备。
    return rates && rates->enabled[static_cast<size_t>(op)];
  }

  // 判断指定盘和操作是否至少启用一个限流维度。
  static bool rateEnabled(Op op, uint32_t diskIndex, const DiskRatesSnapshot &rates) {
    // 先排除空快照和越界盘号，避免访问不存在的策略。
    return rates && diskIndex < rates->disks.size() &&
           // 只检查本方向，读写共桶也不会替另一方向开启限流。
           rates->disks[diskIndex].limits[static_cast<size_t>(op)].enabled();
  }

  // 为磁盘空间信息提供命中规则在原配置中的从零开始的序号。
  static std::optional<uint32_t> matchedRuleIndex(uint32_t diskIndex, const DiskRatesSnapshot &rates) {
    // 没有快照或盘号无效时无法报告匹配来源。
    if (!rates || diskIndex >= rates->disks.size()) {
      return std::nullopt;
    }
    // 区分未命中规则与命中但未设置任何速率的规则。
    return rates->disks[diskIndex].ruleIndex;
  }

  // Relative service cost in nanoseconds. A disabled rate uses a nominal HDD rate
  // for ordering only. Neither estimate enables a rate limit.
  // 按整批用量估算本盘服务时间，单位为纳秒，授权时即使按深度截断槽位数也按完整成本记账。
  static uint64_t fairCost(uint64_t bytes, uint64_t ios, const Budget &budget) {
    // 将字节数或操作次数统一折算为可跨读写比较的时间。
    auto serviceNanos = [](uint64_t units, uint64_t perSecond) -> uint64_t {
      // 先扩展到一百二十八位再乘十亿并向上取整，避免中间乘积溢出。
      auto nanos = (static_cast<__uint128_t>(units) * 1'000'000'000 + perSecond - 1) / perSecond;
      // 超出返回类型时饱和到最大成本，避免回绕成低成本。
      return std::min<__uint128_t>(nanos, std::numeric_limits<uint64_t>::max());
    };
    // 取带宽和操作数两种估时的较大值，缺带宽时按每秒一百 MiB 估算。
    return std::max(serviceNanos(bytes, budget.bytesPerSec ? budget.bytesPerSec : uint64_t{100_MB}),
                    // 缺操作速率时用每秒一百次估算，替代值只参与排序。
                    serviceNanos(ios, budget.iops ? budget.iops : 100));
  }

  // Classify a uid into a priority class. High wins when a uid appears in both sets.
  // 对本次请求按用户编号选择唯一优先级。
  static Priority classify(const Config &config, uint32_t uid) {
    // 名单重叠时优先命中高优先级，直接绕过后续分类。
    if (config.high_priority_uids().contains(uid)) {
      return Priority::kHigh;
    }
    // 其余用户若命中中优先级名单则使用中级预算。
    if (config.medium_priority_uids().contains(uid)) {
      return Priority::kMedium;
    }
    // 两张名单都未命中时按低优先级处理。
    return Priority::kLow;
  }

  // Snapshot the common QoS settings for the given class. Apply disk limits separately.
  // 提取本次请求共用的等待、突发及保底参数，逐盘速率稍后补齐。
  static Budget makeBudget(const Config &config,
                           Priority priority,
                           std::optional<Duration> remainingTime = std::nullopt) {
    // 中优先级使用独立等待上限，高优先级虽取低级值但不等待。
    auto maxWait = priority == Priority::kMedium ? config.medium_max_wait_time() : config.low_max_wait_time();
    // 仅在调用上下文提供剩余时长时收紧等待上限。
    if (remainingTime) {
      // 最多使用剩余时间的八成，给后续实际处理留出时间。
      maxWait = std::min(maxWait, *remainingTime * 0.8);
    }
    // 保存通用配置，供同批多个磁盘分别派生预算。
    Budget budget{
        // 预留时据此把允许突发量换算为时间窗口。
        .burstSeconds = config.burst_seconds(),
        // 强制记账使用独立的债务上限。
        .maxDebtSeconds = config.max_debt_seconds(),
        // 各盘沿用同一请求计算出的等待边界。
        .maxWait = maxWait,
        // 暂存比例，待确定盘速率后再计算用户上限。
        .userBandwidthRatio = config.max_user_bandwidth_ratio(),
    };
    // 仅中优先级读取自己的两个私有保底速率。
    if (priority == Priority::kMedium) {
      // 字节保底与操作数保底独立启用。
      budget.floorBytesPerSec = config.medium_guaranteed_bytes_per_disk();
      // 即使没有带宽保底也可使用操作次数保底。
      budget.floorIops = config.medium_guaranteed_iops_per_disk();
    // 低优先级选用另一组保底，高优先级保留默认零值。
    } else if (priority == Priority::kLow) {
      // 记录低优先级可额外使用的每秒字节数。
      budget.floorBytesPerSec = config.low_guaranteed_bytes_per_disk();
      // 记录低优先级共享操作额度不足时的备用速率。
      budget.floorIops = config.low_guaranteed_iops_per_disk();
    }
    // 返回尚未绑定具体物理盘的预算副本。
    return budget;
  }

  // 从请求快照派生单盘单方向预算，保留调用方已经扣减的等待时间。
  static Budget budgetForDisk(const Budget &base, Op op, uint32_t diskIndex, const DiskRatesSnapshot &rates) {
    // 快照缺失或盘号越界时沿用基础预算，不读取盘策略。
    if (!rates || diskIndex >= rates->disks.size()) {
      return base;
    }
    // 以物理盘索引定位命中的整条策略。
    const auto &disk = rates->disks[diskIndex];
    // 用原操作选速率，读写是否共桶只影响后续选桶。
    const auto &limits = disk.limits[static_cast<size_t>(op)];
    // 复制基础值，防止一块盘的设置污染同批其他盘。
    auto budget = base;
    // 采用该方向每秒字节额度。
    budget.bytesPerSec = limits.bytesPerSec;
    // 另取操作次数额度，两维可独立关闭。
    budget.iops = limits.iops;
    // 带回本盘是否让读写竞争同一份服务时间。
    budget.shareReadWrite = disk.shareReadWrite;
    // 磁盘未限制字节时也不能单靠保底开启该维度。
    budget.floorBytesPerSec = limits.bytesPerSec != 0 ? base.floorBytesPerSec : 0;
    // 只为启用了操作数限制的盘保留操作数保底。
    budget.floorIops = limits.iops != 0 ? base.floorIops : 0;
    // 字节速率按比例缩放后截去小数，小于一时该上限变为零。
    budget.userBytesPerSec =
        static_cast<uint64_t>(static_cast<long double>(budget.bytesPerSec) * budget.userBandwidthRatio);
    // 操作速率使用浮点结果，避免低比例直接截成无限制。
    budget.userIops = budget.iops * budget.userBandwidthRatio;
    // 将具体预算交给速率预留或公平成本估算。
    return budget;
  }

  // Admit `bytes` + `ios` of the given class on the given disk. Returns the wait required
  // before proceeding (always zero for kHigh), or std::nullopt when a queueing class would
  // wait longer than budget.maxWait for an enabled dimension on the cascaded path and
  // its configured floor, if any (nothing is charged to lower buckets in that case).
  //
  // Within one class the {bytes, IOs} dimensions are charged independently and the max of
  // the two waits is returned; if one dimension admits and the other rejects, the admitted
  // one is NOT rolled back: the slight over-charge is accepted for lock-free simplicity
  // and self-corrects as the bucket refills before the client retries.
  // 未走公平队列时在同一阶段检查用户和等级额度，复制补读与重同步副本写也走此路径。
  std::optional<Duration> admit(Op op,
                                Priority priority,
                                uint32_t diskIndex,
                                uint64_t bytes,
                                uint64_t ios,
                                const Budget &budget,
                                uint32_t uid = 0) {
    // 高优先级绕过用户桶，其余用户先预留自己的单盘额度。
    const auto userWait = priority == Priority::kHigh ? std::optional{Duration::zero()}
                                                      : admitUser(op, uid, diskIndex, bytes, ios, budget);
    // 用户上限拒绝时不再占用共享或保底额度。
    if (!userWait) {
      return std::nullopt;
    }
    // 用户预留成功后按优先级选择共享桶并向下记账。
    auto classWait = admitClass(op, priority, diskIndex, bytes, ios, budget);
    // 等级预留失败不会撤销已经成功的用户预留。
    if (!classWait) {
      return std::nullopt;
    }
    // QosWait 按各盘最长延迟至多休眠一次，后续盘拒绝或请求过期都不撤销本盘预留。
    return std::max(*userWait, *classWait);
  }

  // Fair admission waits for the UID's own hard cap before acquiring disk slots.
  // Only work selected for dispatch may reserve the shared class budget.
  // 分阶段准入先检查用户上限，链头写在取写信号量和查通道去重记录之前就可能消耗用户额度。
  std::optional<Duration> admitUser(Op op,
                                    uint32_t uid,
                                    uint32_t diskIndex,
                                    uint64_t bytes,
                                    uint64_t ios,
                                    const Budget &budget) {
    // 未初始化的盘号直接放行，不创建用户桶。
    if (diskIndex >= disks_.size()) {
      return Duration::zero();
    }
    // 共享模式将写操作导向读桶，仍使用按写速率算出的用户预算。
    return reserveUser(budget.shareReadWrite ? Op::kRead : op, uid, diskIndex, bytes, ios, budget);
  }

  // Account for ordinary replication in both shared disk budgets without blocking it.
  // 未传入快照时用调用当下的规则为普通副本转发写记账。
  void accountForwardedWrite(const Config &config, uint32_t diskIndex, uint64_t bytes, uint64_t ios) {
    // 固定一次快照供启用检查和预算计算共同使用。
    accountForwardedWrite(config, diskIndex, bytes, ios, diskRatesSnapshot());
  }

  // handleUpdate 在本地更新前为未旁路磁盘的普通副本写记账，重同步副本写已在块锁前另做准入。
  void accountForwardedWrite(const Config &config,
                             uint32_t diskIndex,
                             uint64_t bytes,
                             uint64_t ios,
                             const DiskRatesSnapshot &rates) {
    // 本盘没有写速率时无需向任何等级计费。
    if (!rateEnabled(Op::kWrite, diskIndex, rates)) {
      return;
    }
    // 按高优先级构造本盘写预算，保留强制记账的债务上限。
    const auto budget = budgetForDisk(makeBudget(config, Priority::kHigh), Op::kWrite, diskIndex, rates);
    // 直接扣减中低两级可用额度，高优先级结果无需等待。
    admitClass(Op::kWrite, Priority::kHigh, diskIndex, bytes, ios, budget);
  }

  // 公平调度获准后占着槽位等待等级额度，预留失败时 dispatchUserQos 归还槽位，已扣用户额度不退。
  std::optional<Duration> admitClass(Op op,
                                     Priority priority,
                                     uint32_t diskIndex,
                                     uint64_t bytes,
                                     uint64_t ios,
                                     const Budget &budget) {
    // 越界盘按零等待放行，避免访问未分配的桶。
    if (diskIndex >= disks_.size()) {
      return Duration::zero();  // fail open.
    }
    // In shared mode both ops charge the read bucket set, each at its own rate: bucket
    // debt is in time units, so mixed traffic satisfies the normalized-sum constraint.
    // 共桶时统一选择读桶，读写成本仍各按自己的速率折算为时间。
    const auto effectiveOp = budget.shareReadWrite ? Op::kRead : op;
    // 取得初始化时分配的盘级桶组，热更新策略不会重建它。
    auto &disk = disks_[diskIndex];
    // 用空值表示拒绝，有值的零时长表示立即通过。
    std::optional<Duration> classWait;
    // 根据等级决定是强制记账还是有等待上限的预留。
    switch (priority) {
      // 高优先级无需从自己的桶预留。
      case Priority::kHigh:
        // 先让中优先级看到高优先级已经消耗的服务时间。
        chargeOn(bucketsOf(disk, effectiveOp, kMediumBucket), bytes, ios, budget);
        // 低优先级也必须扣除同一笔高优先级消耗。
        chargeOn(bucketsOf(disk, effectiveOp, kLowBucket), bytes, ios, budget);
        // 本级始终立即通过，债务只影响后续较低等级。
        classWait = Duration::zero();
        break;
      // 中优先级需要在高优先级留下的额度或自己的保底内获准。
      case Priority::kMedium: {
        // 同时满足中级字节和操作数限制才算预留成功。
        classWait = reserveQueueing(disk, effectiveOp, kMediumBucket, bytes, ios, budget);
        // 即使等待为零也算获准，只有空值才跳过向下计费。
        if (classWait) {
          // charge the lower class only when actually admitted: a rejected request never
          // runs, so it must not squeeze low-priority traffic.
          // 本盘两维通过就向低优先级记账，即使用了保底或同批后续盘拒绝也不例外。
          chargeOn(bucketsOf(disk, effectiveOp, kLowBucket), bytes, ios, budget);
        }
        break;
      }
      // 最低等级没有需要继续扣费的下级。
      case Priority::kLow:
        // 低优先级只能尝试剩余共享额度和本级私有保底。
        classWait = reserveQueueing(disk, effectiveOp, kLowBucket, bytes, ios, budget);
        break;
    }
    // 返回等级预留结果，由上层统一处理拒绝或延迟。
    return classWait;
  }

 private:
  // 表示一块盘在一个操作方向上的两个独立速率。
  struct RateLimits {
    // 每秒字节数为零表示规则省略带宽约束。
    uint64_t bytesPerSec{};
    // 每秒操作数为零表示规则省略次数约束。
    uint64_t iops{};

    // 任一维有预算就需要为该方向准备计费信息。
    bool enabled() const { return bytesPerSec != 0 || iops != 0; }
  };

  // 保存一块物理盘最终选中的完整策略及其来源。
  struct DiskPolicy {
    // 下标零为读、一为写，未命中时两组速率均为零。
    std::array<RateLimits, 2> limits{};
    // 两个方向是否在同一组桶上累计服务时间。
    bool shareReadWrite{};
    // 空值表示没有匹配，零是有效的第一条规则序号。
    std::optional<uint32_t> ruleIndex{};
  };

  // 刷新期间临时使用的匹配条件与策略，字符串视图借用配置内容。
  struct DiskRule {
    // 非空时要求设备型号完全一致。
    std::string_view model{};
    // 非空时只比较型号开头的字符。
    std::string_view modelPrefix{};
    // 未指定介质时允许包括未知类型在内的所有设备。
    std::optional<DiskMediaType> mediaType{};
    // 命中后整份复制，省略的维度不会继承早先规则的值。
    DiskPolicy policy{};

    // 用设备探测信息检查所有已指定的选择条件。
    bool matches(std::string_view diskModel, DiskMediaType diskMedia) const {
      // 介质和精确型号分别允许缺省，设置后必须同时匹配。
      return (!mediaType || *mediaType == diskMedia) && (model.empty() || diskModel == model) &&
             // 配置了前缀时还要求型号从该前缀开始。
             (modelPrefix.empty() || diskModel.starts_with(modelPrefix));
    }
  };

  // 一次刷新产生整套只读结果，读路径只需按下标查表。
  struct DiskRates {
    // 盘号直接对应策略位置，未命中的位置保留默认策略。
    std::vector<DiskPolicy> disks;
    // 分别汇总是否有盘启用读或写限制，供批量入口快速判断。
    std::array<bool, 2> enabled{};
  };

  // 去除配置型号两端的空白，返回视图依赖原配置字符串存活。
  static std::string_view trimModel(const std::optional<std::string> &model) {
    // 缺省返回空视图，显式空白字符串在配置校验阶段被拒绝。
    return model ? std::string_view{folly::trimWhitespace(*model)} : std::string_view{};
  }

  // 根据固定的设备信息重新匹配规则并一次发布结果，不重置已累计的桶债务。
  void refreshDiskRates(const Config &config) {
    // Serialize initial publication with config callbacks that may run during startup.
    // 串行化启动刷新和配置回调，避免较早读取的规则在较新结果之后发布。
    std::lock_guard lock(diskRatesUpdateMutex_);
    // 锁内取得当前规则列表，临时型号视图只在本次匹配期间使用。
    const auto &configuredRules = config.disk_rules();
    // 空列表显式关闭所有盘的速率限制。
    if (configuredRules.empty()) {
      // 发布空快照，已持有旧快照的请求仍可完成原来的准入。
      diskRates_.store(nullptr, std::memory_order_release);
      return;
    }

    // 临时保存整理后的条件，避免每查一块盘都重复裁剪型号。
    std::vector<DiskRule> rules;
    // 按配置项数预留空间，保持原有规则顺序。
    rules.reserve(configuredRules.size());
    // 逐条转换规则，保留位置以便稍后反查配置序号。
    for (const auto &rule : configuredRules) {
      // 把匹配条件和完整读写预算放入同一条临时记录。
      rules.push_back(
          // 精确匹配使用去掉首尾空白的型号视图。
          {.model = trimModel(rule.model()),
           // 前缀采用同样的裁剪规则，缺省不限制开头字符。
           .modelPrefix = trimModel(rule.model_prefix()),
           // 保留介质的可选状态，未指定与显式未知类型含义不同。
           .mediaType = rule.media_type(),
           // 按操作枚举顺序构造读写两组速率。
           .policy = {.limits = {{
                          // 读方向缺失的维度填零，关闭对应检查。
                          {rule.read_bytes_per_disk().value_or(Size{}), rule.read_iops_per_disk().value_or(0)},
                          // 写方向独立取值，不从读方向补齐。
                          {rule.write_bytes_per_disk().value_or(Size{}), rule.write_iops_per_disk().value_or(0)},
                      }},
                      // 是否共桶也由最终命中的同一条规则决定。
                      .shareReadWrite = rule.share_read_write_bucket()}});
    }

    // 在私有对象中组装所有盘的结果，发布前读者看不到中间状态。
    auto rates = std::make_shared<DiskRates>();
    // 为每个设备保留固定下标，包括未匹配设备。
    rates->disks.resize(diskModels_.size());
    // 单独记录是否命中，避免把命中全零策略误当成没有规则。
    bool anyMatch = false;
    // 每块盘只选择一条完整规则，不跨规则合并维度。
    for (size_t i = 0; i < diskModels_.size(); ++i) {
      // 从末尾查找第一个命中项，使后置规则优先。
      const auto rule = std::find_if(rules.rbegin(), rules.rend(), [&](const DiskRule &rule) {
        // 同一索引的型号和介质共同描述本次待匹配的盘。
        return rule.matches(diskModels_[i], diskMediaTypes_[i]);
      });
      // 没有匹配时保留关闭状态，继续检查下一块盘。
      if (rule == rules.rend()) {
        continue;
      }
      // 即使速率都为零也保留该规则的来源信息。
      anyMatch = true;
      // 整体复制规则策略，快照不再依赖配置中的字符串视图。
      rates->disks[i] = rule->policy;
      // 把逆向迭代位置还原为原始列表中从零开始的序号。
      rates->disks[i].ruleIndex = static_cast<uint32_t>(rules.rend() - rule - 1);
      // 分别更新读、写两个方向的全局启用标志。
      for (size_t op = 0; op < rule->policy.limits.size(); ++op) {
        // 任一盘已启用的方向不能被后续禁用盘覆盖。
        rates->enabled[op] |= rule->policy.limits[op].enabled();
      }
    }
    // 所有设备都未命中时可省去整张空策略表。
    if (!anyMatch) {
      // 用空指针表达无匹配，使后续请求直接跳过速率检查。
      rates.reset();
    }
    // 以释放语义发布完整策略，读取方通过共享引用延长所见版本的生命周期。
    diskRates_.store(std::move(rates), std::memory_order_release);
  }

  // One bucket per dimension.
  // 一组令牌桶分别跟踪带宽和操作次数的虚拟到达时间。
  struct OpBuckets {
    // 按字节成本推进时间，独立于操作次数。
    TokenBucketRateLimiter bytes;
    // 按操作次数推进时间，可使用小数速率。
    TokenBucketRateLimiter ios;

    // 两个虚拟到达时间都不晚于检查时刻才可丢弃本组记录。
    bool idleAt(RelativeTime now) const { return bytes.idleAt(now) && ios.idleAt(now); }
  };

  // Queueing-class bucket indexes: the medium bucket sees {high} consumption, the low
  // bucket sees {high, medium} consumption.
  // 中级共享桶承担高优先级强制计费和中级自身预留。
  static constexpr size_t kMediumBucket = 0;
  // 低级共享桶承担上两级计费和低级自身预留。
  static constexpr size_t kLowBucket = 1;
  // 仅中低两级需要排队，高优先级没有独立桶位。
  static constexpr size_t kNumQueueingClasses = 2;

  // 每块盘分别保存各等级的共享桶和私有保底桶。
  struct DiskBuckets {
    // 读共享额度按等级索引，共桶模式下也接收写入成本。
    OpBuckets read[kNumQueueingClasses];
    // 读写分离时写操作使用这组独立额度。
    OpBuckets write[kNumQueueingClasses];
    // Private guaranteed-floor buckets, one per queueing class (see the class comment).
    // 读保底只供对应等级使用，上级强制扣费不会触及。
    OpBuckets readFloor[kNumQueueingClasses];
    // 分离模式下写保底不消耗读保底。
    OpBuckets writeFloor[kNumQueueingClasses];
  };

  // 一条用户记录对应一个盘号和用户编号组合。
  struct UserBuckets {
    // 读写共桶时用户的两类操作都记在这里。
    OpBuckets read;
    // 独立写桶即使暂时停用也要等旧债消退后才能回收。
    OpBuckets write;
  };

  // 将用户记录分片，让映射的增删和桶引用使用在同一锁内完成。
  struct UserShard {
    // 保护本片映射及访问计数，清理不能与同片预留交错。
    std::mutex mutex;
    // 键的高三十二位为盘号，低三十二位为用户编号。
    std::unordered_map<uint64_t, UserBuckets> entries;
    // 本片实际进入用户限速的访问次数，用于摊薄扫描开销。
    uint64_t accesses{};
  };

  // 按已经折算好的操作方向和等级取得共享桶组。
  static OpBuckets &bucketsOf(DiskBuckets &disk, Op op, size_t klass) {
    // 共桶写请求已被映射为读方向，因此也会选中读数组。
    return op == Op::kRead ? disk.read[klass] : disk.write[klass];
  }

  // 为同一有效方向和等级选择私有保底桶。
  static OpBuckets &floorOf(DiskBuckets &disk, Op op, size_t klass) {
    // 共桶模式下保底同样由读写共享，等级之间仍隔离。
    return op == Op::kRead ? disk.readFloor[klass] : disk.writeFloor[klass];
  }

  // Try the cascaded bucket and then the private floor separately for bytes and IOPS.
  // 分别预留字节和操作次数，允许两维从不同来源获得额度。
  std::optional<Duration> reserveQueueing(DiskBuckets &disk,
                                          Op effectiveOp,
                                          size_t klass,
                                          uint64_t bytes,
                                          uint64_t ios,
                                          const Budget &budget) {
    // 先定位已扣除更高等级消耗的共享额度。
    auto &shared = bucketsOf(disk, effectiveOp, klass);
    // 本级私有额度只在对应共享维度拒绝时使用。
    auto &floor = floorOf(disk, effectiveOp, klass);
    // 单维预留只能整笔使用共享桶或保底桶，不拼接两份余额。
    const auto reserveDimension = [&](TokenBucketRateLimiter &sharedBucket,
                                      TokenBucketRateLimiter &floorBucket,
                                      uint64_t units,
                                      uint64_t rate,
                                      uint64_t floorRate) -> std::optional<Duration> {
      // 规则未启用该维度或本次没有消耗时立即通过。
      if (rate == 0 || units == 0) {
        return Duration::zero();
      }
      // 预计等待恰好等于上限仍可扣费，超过上限或虚拟时间溢出才拒绝本桶预留。
      auto wait = sharedBucket.reserveWithin(units, rate, budget.burstSeconds, budget.maxWait);
      // 共享预留成功即采用其等待值，未设保底时直接传回拒绝。
      if (wait || floorRate == 0) {
        return wait;
      }
      // 共享桶失败后按本级保底速率重新尝试整笔预留。
      return floorBucket.reserveWithin(units, floorRate, budget.burstSeconds, budget.maxWait);
    };
    // 先检查字节成本，失败时不再占用操作额度。
    auto bytesWait = reserveDimension(shared.bytes, floor.bytes, bytes, budget.bytesPerSec, budget.floorBytesPerSec);
    // 该维度没有可接受的预留方案就拒绝整笔请求。
    if (!bytesWait) {
      return std::nullopt;
    }
    // 操作次数另行预留，不要求与字节维度选中同类桶。
    auto iopsWait = reserveDimension(shared.ios, floor.ios, ios, budget.iops, budget.floorIops);
    // 次数预留失败不回滚已扣的字节，随时间补充额度。
    if (!iopsWait) {
      return std::nullopt;
    }
    // 两个额度都已预留，等待较慢的一维即可同时满足。
    return std::max(*bytesWait, *iopsWait);
  }

  // 把上级流量强制计入下级共享桶，调用者无需为此排队。
  static void chargeOn(OpBuckets &buckets, uint64_t bytes, uint64_t ios, const Budget &budget) {
    // 按带宽折算字节债务，零速率或零用量由底层跳过。
    buckets.bytes.forceCharge(bytes, budget.bytesPerSec, budget.maxDebtSeconds);
    // 操作次数单独累计，新增债务同样受秒数上限约束。
    buckets.ios.forceCharge(ios, budget.iops, budget.maxDebtSeconds);
  }

  // 在用户专属桶上检查两个硬上限，不能借等级保底绕过。
  static std::optional<Duration> reserveOn(OpBuckets &buckets,
                                           uint64_t bytes,
                                           uint64_t ios,
                                           uint64_t bytesPerSec,
                                           auto iops,
                                           const Budget &budget) {
    // 若两维都没有有效消耗则无需等待。
    auto wait = Duration::zero();
    // 只有字节上限和实际字节数都非零时才预留带宽。
    if (bytesPerSec != 0 && bytes != 0) {
      // 用用户带宽而非整盘带宽计算本次允许时间。
      auto w = buckets.bytes.reserveWithin(bytes, bytesPerSec, budget.burstSeconds, budget.maxWait);
      // 带宽预留超限或时间计算溢出时直接拒绝。
      if (!w) {
        return std::nullopt;
      }
      // 保存已经成功预留的带宽等待时长。
      wait = std::max(wait, *w);
    }
    // 操作速率即使不足每秒一次也需要检查。
    if (iops != 0 && ios != 0) {
      // 按用户操作速率折算本批次数对应的时间。
      auto w = buckets.ios.reserveWithin(ios, iops, budget.burstSeconds, budget.maxWait);
      // 此处拒绝时先前的用户带宽预留仍保留。
      if (!w) {
        return std::nullopt;
      }
      // 两维同时恢复，取更长的等待时间而不相加。
      wait = std::max(wait, *w);
    }
    // 将允许延迟交给上层，分片锁内不会休眠。
    return wait;
  }

  // 按盘号与用户编号隔离硬上限，并在访问时顺带回收空闲桶。
  std::optional<Duration> reserveUser(Op effectiveOp,
                                      uint32_t uid,
                                      uint32_t diskIndex,
                                      uint64_t bytes,
                                      uint64_t ios,
                                      const Budget &budget) {
    // 两维均未设限或没有相应消耗时跳过查表和加锁。
    if ((budget.userBytesPerSec == 0 || bytes == 0) && (budget.userIops == 0 || ios == 0)) {
      return Duration::zero();
    }

    // 拼接两个三十二位编号，同一用户访问不同盘时独立计费。
    const uint64_t key = (static_cast<uint64_t>(diskIndex) << 32) | uid;
    // 混合完整键再选分片，避免只用用户编号低位决定锁竞争。
    auto &shard = userShards_[folly::hash::twang_mix64(key) % userShards_.size()];
    // 从清理、查找到预留完成都持有本片锁，防止桶引用被并发删除。
    std::lock_guard lock(shard.mutex);
    // A single IO at a fractional rate can leave debt well beyond the burst and
    // queueing windows. Reclaim a uid's buckets only once both operations have refilled.
    // 每片累计一千零二十四次访问才扫描一次，避免每次请求遍历映射。
    if (++shard.accesses % 1024 == 0) {
      // 为整次扫描固定同一相对时刻，统一判断债务是否已消退。
      const auto now = RelativeTime::now();
      // 在锁内删除满足条件的用户记录，仍有债务的继续保留。
      std::erase_if(shard.entries, [now](const auto &entry) {
        // 低于每秒一次的配额可能让一次操作欠费数秒，读写四个桶都补满后才能删掉该用户记录。
        return entry.second.read.idleAt(now) && entry.second.write.idleAt(now);
      });
    }
    // 首次访问按需建桶，已有记录继续承担之前的预留。
    auto &buckets = shard.entries[key];
    // 共桶模式的写请求已转换为读方向，复用同一用户的读桶。
    auto &opBuckets = effectiveOp == Op::kRead ? buckets.read : buckets.write;
    // 在引用有效期间完成用户预留，返回时释放分片锁再由上层等待。
    return reserveOn(opBuckets, bytes, ios, budget.userBytesPerSec, budget.userIops, budget);
  }

  // 初始化后按物理盘号直接访问，策略刷新只改变传入的速率。
  std::vector<DiskBuckets> disks_;
  // 固定六十四个分片，分散用户映射的互斥访问。
  static constexpr size_t kUserShardCount = 64;
  // 每片独立管理用户桶及其回收节奏。
  std::array<UserShard, kUserShardCount> userShards_;
  // 持有按盘号排列的型号字符串，供后续回调重新匹配。
  std::vector<std::string> diskModels_;
  // 与型号列表按位置对齐，缺失值在启动时补为未知。
  std::vector<DiskMediaType> diskMediaTypes_;
  // 只串行化策略构建和发布，准入读者无须获取此锁。
  std::mutex diskRatesUpdateMutex_;
  // 原子替换整份不可变策略，旧版本随最后一个持有者释放。
  folly::atomic_shared_ptr<const DiskRates> diskRates_;
  // 守卫最后声明因而最先析构，在其余成员销毁前从配置注销回调。
  std::unique_ptr<ConfigCallbackGuard> onDiskRatesUpdated_;
};

}  // namespace hf3fs::storage
