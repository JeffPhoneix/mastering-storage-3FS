#pragma once

#include <boost/mpl/vector/vector10.hpp>
#include <cstdlib>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/dynamic.h>
#include <folly/logging/xlog.h>
#include <fstream>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "client/storage/StorageClient.h"
#include "common/app/NodeId.h"
#include "common/serde/Serde.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Shuffle.h"
#include "common/utils/UtcTime.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fmt/core.h"
#include "meta/components/ChainAllocator.h"

namespace hf3fs::meta::server {

// 后台按存储空间构建分桶状态，前台为新布局选链，状态不适用时交给轮转分配器。
class BalancedChainAllocator : public IChainAllocator {
 public:
  // 这些比例配置只在此限制上界，等于一也可通过。
  static constexpr auto LessThanOne = [](auto v) { return v <= 1.0; };

  // 附加表可以独立指定分桶方式和参与空间判断的链类型。
  struct ExtraTableConfig : ConfigBase<ExtraTableConfig> {
    // 非空名称区分附加项的日志和指标，空名留给默认项。
    CONFIG_ITEM(name, std::string(""));  // required, entries with empty name are skipped
    // 指定需要按空间选链的表，零值会使该项被跳过。
    CONFIG_ITEM(chain_table, flat::ChainTableId{});
    // 每桶覆盖的连续链位置数，必须整除链表长度。
    CONFIG_ITEM(bucket_size, uint32_t{0});
    // 一次分配使用的链数，必须能把桶划成完整条带。
    CONFIG_ITEM(stripe_size, uint32_t{0});
    // 决定统计副本链、纠删码链还是两者，默认只看副本链。
    CONFIG_ITEM(space_mode, std::string("cr_only"));
  };

  // 顶层配置同时提供默认表参数和各表共享的查询、分级及选桶策略。
  struct Config : ConfigBase<Config> {
    // 热开关控制请求是否使用均衡状态，后台刷新另看是否有有效配置项。
    CONFIG_HOT_UPDATED_ITEM(enable, false);
    // 默认项匹配的链表号，零值不建立默认项。
    CONFIG_ITEM(chain_table, flat::ChainTableId{});
    // 默认表按此链数分桶，零值使默认项缺少分桶条件。
    CONFIG_ITEM(bucket_size, uint32_t{0});
    // 默认项只服务相同条带宽度的布局，零值不参与建表。
    CONFIG_ITEM(stripe_size, uint32_t{0});
    // "cr_only": only consider CR chain targets
    // "ec_only": only consider EC chain targets (fallback to CR if no EC mapping)
    // "both": consider both, take max usage
    // 统计模式改变桶的空间依据，发给布局的索引仍取自原表。
    CONFIG_ITEM(space_mode, std::string("cr_only"));
    // 预留 32 个槽位，默认启用零项，只有有效长度内的配置才参与去重。
    CONFIG_OBJ_ARRAY(extra_tables, ExtraTableConfig, 32, [](auto &) { return 0; });
    // 期望单盘容量为零时跳过容量筛选，否则允许上下各偏差百分之十五。
    CONFIG_HOT_UPDATED_ITEM(expected_disk_capacity, 0_GB);
    // Filtering is active only when both bounds are set and min < max.
    // Operators keep valid ranges aligned with the EC worker's [min, max) range.
    // 备份目标过滤区间包含这个下界，缺少任一端时关闭过滤。
    CONFIG_HOT_UPDATED_ITEM(min_resync_target_id, std::optional<uint64_t>());
    // 上界须严格大于下界，编号等于上界的目标不受此过滤影响。
    CONFIG_HOT_UPDATED_ITEM(max_resync_target_id, std::optional<uint64_t>());

    // Disk space state thresholds
    // Space usage states: HEALTHY, LOW, EMERGENCY
    // 桶使用率严格超过此值且未进入紧急状态时归入低空间组。
    CONFIG_HOT_UPDATED_ITEM(low_threshold, 0.90, LessThanOne);
    // 紧急阈值优先判断，超过后仅在没有普通候选时参与分配。
    CONFIG_HOT_UPDATED_ITEM(emergency_threshold, 0.95, LessThanOne);
    // 对上次所处的低空间或紧急等级下调退出阈值，减少边界反复切换。
    CONFIG_HOT_UPDATED_ITEM(recovery_margin, 0.005);

    // Timer configuration
    // 每轮结束后从本轮起点计算剩余等待时间，间隔为零时退出刷新循环。
    CONFIG_HOT_UPDATED_ITEM(query_disk_interval, 5_s);
    // 采样缓存可以更频繁地更新，正常分桶重建受此间隔限制。
    CONFIG_HOT_UPDATED_ITEM(update_state_interval, 30_s);
    // 仅在重建时按目标检查样本年龄，过期不会立即改变前台已发布的桶等级。
    CONFIG_HOT_UPDATED_ITEM(ignore_chain_after, 15_min);

    // Bucket selection strategy configuration
    // HEALTHY and LOW buckets are preferred. EMERGENCY buckets are only selected
    // when all buckets are in EMERGENCY state, using P2C among them.
    // 只有精确匹配 p2c 才使用双随机候选，其余值走加权策略。
    CONFIG_HOT_UPDATED_ITEM(selection_strategy, std::string("weighted"));

    // Weighted strategy configuration
    // LOW buckets receive lower weight. Weight is increased when HEALTHY bucket
    // count falls below threshold.
    // 健康桶单桶权重为一，这个系数给出低空间桶的相对权重。
    CONFIG_HOT_UPDATED_ITEM(weighted_low_bucket_multiplier, 0.2, LessThanOne);
    // 健康桶在非紧急桶中的占比低于此值时切换权重。
    CONFIG_HOT_UPDATED_ITEM(weighted_min_healthy_ratio, 0.2, LessThanOne);
    // 健康桶占比偏低时用此值替代常规低空间权重。
    CONFIG_HOT_UPDATED_ITEM(weighted_low_bucket_boost_multiplier, 0.5, LessThanOne);

    // P2C (Power of Two Random Choices) strategy configuration
    // Select two buckets, pick randomly if both are healthy,
    // otherwise prefer bucket with higher free space.
    // Both strategies also use these when every bucket is EMERGENCY; the usage
    // difference threshold is then capped at 5% of the emptier bucket's free space.
    // 两候选使用率差足够小时等概率挑选，紧急组还会收紧容差。
    CONFIG_HOT_UPDATED_ITEM(p2c_usage_diff_threshold, 0.005, LessThanOne);
    // 需要按使用率区分候选时，以此概率选择使用率较低的桶。
    CONFIG_HOT_UPDATED_ITEM(p2c_preference_fraction, 0.75, LessThanOne);

   public:
    // 将两端热配置合成可选的左闭右开过滤范围。
    std::optional<std::pair<uint64_t, uint64_t>> backupTargetIdRange() const {
      // 读取允许被排除的最小目标编号。
      const auto min = min_resync_target_id();
      // 保存首个不属于该范围的目标编号。
      const auto max = max_resync_target_id();
      // 两端齐备且顺序正确才允许从新旧样本中删除目标。
      if (min && max && *min < *max) return std::make_pair(*min, *max);
      // 无效区间与未配置一样，不排除任何目标。
      return std::nullopt;
    }

    // 请求选桶时用策略名决定是否走双候选路径。
    bool p2c() const { return selection_strategy() == "p2c"; }
    // 判断顶层模式是否包含纠删码链，实际建桶按各项的 EntrySpec 判断。
    bool useEc() const { return space_mode() == "ec_only" || space_mode() == "both"; }
    // 顶层模式是否默认计入副本链，纯纠删码模式下的缺映射补计另由建桶逻辑处理。
    bool useCr() const { return space_mode() != "ec_only"; }
  };

  // One (table, bucket, stripe, space_mode) allocation config. The top-level config
  // fields form the implicit default entry (empty name), extra_tables add more.
  // 将默认项和附加项统一成重建一份状态所需的参数。
  struct EntrySpec {
    // 空字符串专指默认项，用于保留旧指标标签。
    std::string name;
    // 与请求布局中的表号匹配，重建时查此表的最新版本。
    flat::ChainTableId tableId;
    // 按链位置计量桶宽，改变后不能继承旧桶的状态。
    uint32_t bucketSize;
    // 同一链表可为不同条带宽度维护独立状态。
    uint32_t stripeSize;
    // 该项实际生效的空间模式，附加项可与默认项不同。
    std::string spaceMode;

    // 需要纠删码空间时才按固定版本的映射展开关联链。
    bool useEc() const { return spaceMode == "ec_only" || spaceMode == "both"; }
    // 纯纠删码模式仍可对没有映射的链补计副本空间。
    bool useCr() const { return spaceMode != "ec_only"; }
    // 日志为匿名默认项补上可读名称，内部键不随显示名改变。
    std::string display() const { return name.empty() ? "default" : name; }
  };

  // 筛掉缺少必要参数的项，再按名称及表号与条带宽度组成的键分别去重。
  static std::vector<EntrySpec> buildEntries(const Config &config);

  // 借用服务配置，共享存储客户端，并让回退路径使用相同的管理客户端。
  BalancedChainAllocator(std::shared_ptr<ICommonMgmtdClient> mgmtdClient,
                         std::shared_ptr<storage::client::StorageClient> storageClient,
                         const Config &config)
      : IChainAllocator(mgmtdClient),
        config_(config),
        storageClient_(storageClient),
        rrAllocator_(mgmtdClient) {}

  // 在执行器组中选择一个执行器串行刷新空间和分桶状态。
  void start(CPUExecutorGroup &exec);
  // 请求停止并等后台任务退出，随后才能释放其捕获的对象。
  void stopAndJoin();

  // 对空布局优先使用匹配的均衡状态，否则尝试普通轮转。
  CoTryTask<void> allocateChainsForLayout(Layout &layout) final;

  // 每轮收集空间样本，符合重建条件时发布状态，可选输出桶统计。
  CoTask<void> update(bool print = false);

 private:
  template <typename>
  FRIEND_TEST(TestBalancedChainAllocator, basic);
  template <typename>
  FRIEND_TEST(TestBalancedChainAllocator, ecSpaceMode);
  template <typename>
  FRIEND_TEST(TestBalancedChainAllocator, backupTargetFiltering);
  template <typename>
  FRIEND_TEST(TestBalancedChainAllocator, ecMappingPinnedVersion);
  template <typename>
  FRIEND_TEST(TestBalancedChainAllocator, ecPartialMapping);
  template <typename>
  FRIEND_TEST(TestBalancedChainAllocator, multiTables);

  friend class BalancedChainAllocatorSelection;

  // 将存储节点按路径报告的空间数据展开成每个目标一份的样本。
  struct TargetSpace {
    // 目标编号是跨轮缓存和路由归链的共同键。
    SERDE_STRUCT_FIELD(target, flat::TargetId{});
    // 保存返回该样本的存储节点编号。
    SERDE_STRUCT_FIELD(node, flat::NodeId{});
    // 记录采样节点主机名，便于定位限制桶空间的磁盘。
    SERDE_STRUCT_FIELD(hostname, std::string{});
    // 保留节点上报的容器实例名以区分部署实例。
    SERDE_STRUCT_FIELD(pod, std::string{});
    // 同一路径下的多个目标共享这份文件系统空间统计。
    SERDE_STRUCT_FIELD(path, std::string{});
    // 文件系统总容量以字节计，作为空闲率分母。
    SERDE_STRUCT_FIELD(capacity, uint64_t{});
    // 服务端返回的空闲字节包含块引擎报告的预留量。
    SERDE_STRUCT_FIELD(free, uint64_t{});
    // 文件系统可用字节随样本保留，选桶计算使用的是空闲字节。
    SERDE_STRUCT_FIELD(available, uint64_t{});
    // 本地接收处理时的墙钟时间随样本序列化。
    SERDE_STRUCT_FIELD(utctime, UtcTime{});

   public:
    // 用单调时钟判断缓存年龄，避免墙钟调整影响过期判断。
    SteadyTime timestamp{};
    // 总容量为零按没有空闲空间计算，避免除零。
    double freePercent() const { return capacity ? (double)free / capacity : 0; }
    // 使用率为零到一的比例，容量未知时按满盘处理。
    double usedPercent() const { return 1 - freePercent(); }
  };

  // 汇集同一链仍有效的目标样本，保存空闲率两个端点。
  struct ChainSpace {
    // 路由中的实际链号，可跨不同表版本按号查找。
    flat::ChainId chainId;
    // 空闲比例最低的目标决定链的瓶颈使用率。
    TargetSpace minFreeTarget;
    // 空闲比例最高的目标用于计算桶内空间差指标。
    TargetSpace maxFreeTarget;
    // 按目标号保留本轮归入该链的具体磁盘样本。
    std::map<flat::TargetId, TargetSpace> targets;

    // 首个样本同时初始化两个端点，单目标链无需特殊分支。
    ChainSpace(flat::ChainId chainId, TargetSpace firstTarget)
        : chainId(chainId),
          minFreeTarget(firstTarget),
          maxFreeTarget(firstTarget) {
      // 端点之外也保留首个目标，保证明细完整。
      targets[firstTarget.target] = firstTarget;
    }

   public:
    // 每加入一个目标便更新链内空闲比例的极值。
    void add(flat::TargetId targetId, const TargetSpace &target) {
      // 将样本按值保留在本次聚合中，脱离跨轮缓存的生命周期。
      targets[targetId] = target;
      // 新目标更满时才替换瓶颈，相等时保留原目标。
      if (minFreeTarget.freePercent() > target.freePercent()) {
        // 后续分桶会用该目标的使用率代表整条链。
        minFreeTarget = target;
      }
      // 独立比较较空的一端，按比例而非绝对字节排序。
      if (maxFreeTarget.freePercent() < target.freePercent()) {
        // 保留更空目标的完整样本供差值计算。
        maxFreeTarget = target;
      }
    }
  };

  // 桶的空间等级同时决定候选分组和下一轮恢复阈值。
  enum class BucketStatus {
    // 健康桶在加权策略中按单位权重参与。
    Healthy,
    // 低空间桶仍可参与常规分配，权重由健康桶占比决定。
    Low,
    // 紧急桶包括无有效样本的桶，普通组无法选取时才使用。
    Emergency,
  };

  // 用一份打乱的索引序列轮转，可表示组内桶号或桶内条带号。
  struct RoundRobin {
    // 保存真实索引，组内位置与桶在总表中的下标可能不同。
    std::vector<size_t> items;
    // 下次取值的位置，按序列长度取模后访问。
    size_t counter;

    // 为桶内连续编号的条带生成随机轮转次序。
    RoundRobin(size_t nitems) {
      // 每个完整条带占据一个候选位置。
      items.resize(nitems);
      // 填入从零起算的条带号，稍后乘宽度换算成链偏移。
      std::iota(items.begin(), items.end(), 0);
      // 一次打乱后循环复用排列，避免每次分配重新洗牌。
      hf3fs_shuffle(items, folly::Random::rand64());
      // 随机确定从排列中的哪个位置开始轮转。
      counter = folly::Random::rand64(items.size());
    }

    // 接收同一空间等级的桶号列表，保留其在总表中的索引。
    RoundRobin(std::vector<size_t> items)
        : items(std::move(items)) {
      // 各等级独立打乱，组内顺序不改变桶本身的位置。
      hf3fs_shuffle(this->items, folly::Random::rand64());
      // 初始化组内游标，空组由选桶逻辑跳过。
      counter = folly::Random::rand64(this->items.size());
    }

    // 取出当前候选并推进游标，调用方负责互斥访问。
    size_t next() {
      // 对空组取值属于内部错误，不能继续按长度取模。
      XLOGF_IF(FATAL, items.empty(), "BUG");
      // 走完整个排列后从头继续，返回真实候选编号。
      return items[(counter++) % items.size()];
    }
  };

  // 每个桶独占一段连续链位置及其条带轮转进度。
  struct Bucket : folly::MoveOnly {
    // 从零开始的桶号，同时是状态中桶向量的下标。
    size_t id;
    // 记录这段链位置所属的表。
    flat::ChainTableId tableId;
    // 桶内位置按重建时的表版本解释，参与统计的目标样本可以来自更早的轮次。
    flat::ChainTableVersion tableVersion;
    // 桶内首条链在表中的一基位置。
    size_t chainStart;  // base-1
    // 桶覆盖的链位置总数，用于计算完整条带数。
    size_t chainCnts;
    // 每次选取的连续位置数，也是相邻条带起点的间距。
    size_t stripeSize;
    // 参与统计的最满目标使用率，无样本时初始化为一。
    double usedPercent;
    // 当前空间等级决定该桶进入哪个候选组。
    BucketStatus status;
    // 每个桶单独轮转条带，切换候选组也可继承此进度。
    RoundRobin rr;

    // 保存桶的表坐标和空间判断，并按完整条带个数初始化轮转序列。
    Bucket(size_t id,
           flat::ChainTableId tableId,
           flat::ChainTableVersion tableVersion,
           size_t chainStart,
           size_t chainCnts,
           size_t stripeSize,
           double usedPercent,
           BucketStatus status)
        : id(id),
          tableId(tableId),
          tableVersion(tableVersion),
          chainStart(chainStart),
          chainCnts(chainCnts),
          stripeSize(stripeSize),
          usedPercent(usedPercent),
          status(status),
          rr(chainCnts / stripeSize) {
      // 链数必须可被条带宽度整除，否则尾部位置无法组成完整条带。
      XLOGF_IF(FATAL, chainCnts % stripeSize != 0, "BUG");
    }

    // 将零基条带号换算成可直接写入链范围的一基起点。
    size_t allocate() { return rr.next() * stripeSize + chainStart; }
  };

  // 组级轮转保存桶号，桶内轮转则保存条带号。
  using Buckets = RoundRobin;

  // 同一表号和条带宽度共用一份可变分配状态。
  struct State {
    // 给本状态产生的分配指标附加配置项名称。
    std::string name;
    // 标识本状态覆盖的链表。
    flat::ChainTableId tableId;
    // 请求可以不指定版本，显式指定时必须与此版本相同。
    flat::ChainTableVersion tableVersion;
    // 用桶宽判断重建前后同号桶是否仍覆盖相同位置。
    uint32_t bucketSize;
    // 作为状态键的一部分，决定每次选链的跨度。
    uint32_t stripeSize;
    // 按桶号顺序存放所有桶，分组只引用这些下标。
    std::vector<Bucket> buckets;
    // 常规选择中的健康候选及其轮转进度。
    Buckets healthy;
    // 常规选择中的低空间候选及其独立进度。
    Buckets low;
    // 两种策略共用的紧急候选列表。
    Buckets emergency;

    // 成功时同时给出监控使用的桶号和布局使用的链起点。
    bool allocate(size_t &bucketIdx, size_t &chainStart, const Config &config);

    // 按配置在非紧急组中选桶，两个组均为空时报告失败。
    bool allocateBucket(size_t &bucketIdx, const Config &config);

    // 先按组总权重抽组，再在所选组内轮转。
    bool allocateBucketWeighted(size_t &bucketIdx, double lowBucketWeight);

    // 从健康和低空间桶的并集中有放回抽取两个候选。
    bool allocateBucketP2C(size_t &bucketIdx, const Config &config);

    // P2C between two distinct EMERGENCY buckets, used by both strategies when no HEALTHY or LOW bucket exists.
    // 健康组和低空间组都为空时才从紧急组抽两个不同的桶，只有一个桶时直接使用。
    bool allocateEmergencyP2C(size_t &bucketIdx, const Config &config);
  };

  // 请求按表号与条带宽度定位状态，版本另行核对。
  using StateKey = std::pair<flat::ChainTableId, uint32_t /* stripeSize */>;
  // 状态表独占各项，整表替换时未继承的旧状态随之释放。
  using StateMap = std::map<StateKey, std::unique_ptr<State>>;

  // 并发查询活跃存储节点，仅返回本轮成功取得的有效目标样本。
  CoTask<std::unordered_map<flat::TargetId, TargetSpace>> querySpace(hf3fs::client::RoutingInfo &routingInfo);

  // 从传入样本中移除偏离期望磁盘容量过大的目标。
  void filterByDiskCapacity(std::unordered_map<flat::TargetId, TargetSpace> &targetSpaceMap, uint64_t expectedCapacity);

  // 用当前路由将未过期目标按实际链号聚合。
  std::map<flat::ChainId, ChainSpace> groupByChain(std::unordered_map<flat::TargetId, TargetSpace> &targetSpaceMap,
                                                   flat::RoutingInfo &routingInfo,
                                                   const Config &config);

  // 为单个配置项生成分桶和候选组，缺表或划分不合法时返回空指针。
  std::unique_ptr<State> createState(const EntrySpec &entry,
                                     const std::map<flat::ChainId, ChainSpace> &chainSpaceMap,
                                     const Config &config,
                                     flat::RoutingInfo &routingInfo,
                                     bool print);

  // 引用由服务持有的配置，刷新和分配分别克隆当时的值。
  const Config &config_;
  // 共享存储客户端用于按节点查询空间，生命周期覆盖后台请求。
  std::shared_ptr<storage::client::StorageClient> storageClient_;
  // fallback to round robin allocator
  // 回退分配器的游标独立于各桶，重建不会重置它。
  RoundRobinChainAllocator rrAllocator_;

  // 独占刷新任务的调度器，停止时等待其释放捕获资源。
  std::unique_ptr<BackgroundRunner> bgRunner_;
  // 串行更新循环维护跨轮目标样本，节点漏报时可沿用未过期数据。
  std::unordered_map<flat::TargetId, TargetSpace> targetSpaceMap_;
  // 记录最近一次开始重建的单调时间，限制重建频率。
  SteadyTime lastUpdate_;
  // 比较相邻采样轮次的备份区间，变化时立即触发重建。
  std::optional<std::pair<uint64_t, uint64_t>> lastBackupTargetIdRange_;
  // keys attempted in the last rebuild, only accessed by the serialized update loop;
  // keys that failed to build retry at update_state_interval instead of every query
  // 记住最近尝试过的键，包括未能生成状态的配置项。
  std::set<StateKey> attemptedKeys_;
  // 同一互斥锁保护整表发布及前台选桶、推进条带游标的全过程。
  folly::Synchronized<StateMap, std::mutex> state_;
};

}  // namespace hf3fs::meta::server