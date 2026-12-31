#pragma once

#include <atomic>
#include <boost/container/deque.hpp>
#include <functional>
#include <limits>
#include <memory>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "common/utils/UtcTime.h"
#include "fbs/gc_worker/SerdeService.h"
#include "fbs/storage/Common.h"
#include "gc_worker/protocol/EventLog.h"

namespace hf3fs::gc_worker::server {

// 按对象元数据中的用户类别筛选表预算和复用规则。
enum class UserType : uint8_t {
  // 属性缺失或未识别时保留未知类别。
  UNKNOWN = 0,
  // 对应用户类型属性中明确标记的接口访问。
  API = 1,
  // 对应用户类型属性中明确标记的网页访问。
  WEB = 2,
  // 规则使用此值时不限定对象的用户类别。
  ANY = 3,
};

// 区分受空闲期限约束的状态对象和普通数据块。
enum class BlobType : uint8_t {
  // 类型未知时优先级计算跳过类型限制。
  UNKNOWN = 0,
  // 状态对象还要通过表规则的空闲时长检查。
  STATE = 1,
  // 普通块只参与适用的容量和优先级判断。
  BLOCK = 2,
  // 复用规则使用此值时允许任意对象类型。
  ANY = 3,
};

/// Listing never populates KvBlobKey::etag; conditional removal uses the
/// metadata etag instead. Do not carry an empty optional<string> per blob.
// 保留列举结果中重建删除请求和根热点统计必需的逻辑键信息。
struct GcBlobKey {
  // 逻辑键与物理表名一起定位副本条目和删除对象。
  std::string key;
  // 用根键跨对象聚合热点大小及根级预算。
  std::string root;
  // 键中携带的深度用于优先级和年龄相同时的保留排序。
  uint32_t depth = 0;

  // 支持先构造空条目，再从列举结果填充键。
  GcBlobKey() = default;
  // 接收可移动的完整键，只留下扫描期间会使用的字段。
  GcBlobKey(kvcache::KvBlobKey value)
      // 转移逻辑键字符串，减少大批量列举时的复制。
      : key(std::move(value.key)),
        // 保留与其他同根对象关联的标识。
        root(std::move(value.root)),
        // 保留键的层级，版本条件另取自对象元数据。
        depth(value.depth) {}

  // 条件删除组装请求时还原客户端键，版本标记不从此键取得。
  operator kvcache::KvBlobKey() const { return {key, root, depth}; }
};

/**
 * @brief Represents a blob with lightweight metadata used during GC evaluation.
 *
 * Populated from KvCacheClient::listBlobs() during Phase 1.
 * Only the fields needed for GC decision-making and conditional removal are
 * kept in memory — etag and storageType for the CAS remove, accessTimestamp
 * for LRU ordering and cross-replica merge.  The full KvCacheBlobMeta is NOT
 * retained, saving memory when millions of blobs are scanned.
 *
 * Lifecycle of timestamp fields:
 * - Phase 1 (list):  accessTimestamp is populated from the head target.
 * - Phase 2 (merge): accessTimestamp primary/secondary and accessCount are
 *                     updated to the max across all serving replicas.
 * - Phase 3 (stats/evict): access statistics use the merged metadata. evictAge
 *                     is computed from the merged accessTimestamp, with any
 *                     configured age adjustments applied only for LRU sorting.
 */
// 单链扫描的内存条目贯穿首副本列举、访问合并、保留排序和删除回填。
struct BlobEntry {
  // 以最大下标表示不在热点集合中，零仍代表首个热点。
  static constexpr size_t kNoHotspot = std::numeric_limits<size_t>::max();

  // 规则匹配与统计使用映射后的表名。
  std::string table;                                // effective table name for GC rules and stats
  // 按原始物理表分组发删除请求，避免把虚拟表名写入物理键。
  std::string physicalTable;                        // physical KvCache table used for RPC operations
  // 保存首副本列举返回的键，合并其他副本时据此查找。
  GcBlobKey blobKey;                                // logical key (from listBlobs result)
  // 条件删除用该元数据版本拒绝扫描后已改写的对象。
  storage::ETag etag;                               // etag for CAS conditional remove
  // 删除时带回显式分片组，以便残留清理记录指向实际分片。
  std::vector<kvcache::KvCacheEcGroup> ecGroups{};  // per-blob EC groups; needed so the remove GcChunk
                                                    // records the correct removingGroups (empty = implicit)
  // 未配置表的条件删除必须带非零链号和非空元数据标签，只有已配置表能在缺链号时重新选链。
  std::optional<flat::ChainId> chainId{};           // chainId for this blob (from listBlobs result)
  // 创建时间落在两轮起点之间时可记作新增对象。
  UtcTime createTime{};
  // 收集合并后的访问时间供统计和排序，删除请求另用扫描起点作访问上限。
  storage::AccessTimestamp accessTimestamp;  // raw access timestamp (merged across replicas)
  // 对象逻辑字节数用于扣减保留预算和累计删除量。
  uint64_t size = 0;                         // blob data length in bytes
  // 以秒计的排序年龄可因大对象加成变为负值。
  int64_t evictAge = 0;                      // effective age in seconds (set in Phase 3 only)
  // 元数据深度用于复用规则和类型推断，与键中排序深度分开保存。
  uint64_t depth = 0;                        // block depth
  // 指向有效表内暂存的热点项，未入选时不参与热点大小估算。
  size_t hotspotIndex = kNoHotspot;          // index in this effective table's staged hotspots, set in Phase 1
  // 各副本访问计数取最大值，避免把副本数当作访问次数。
  uint32_t accessCount = 0;                  // max access count across replicas
  // 默认最高保留优先级，命中复用规则后改用访问次数。
  uint32_t priority = UINT32_MAX;            // gc priority (low=evicted first)
  // Group narrow fields to avoid per-entry alignment gaps.
  // 决定条件删除是同时删除数据块，还是为纠删码分片建立清理记录。
  kvcache::StorageType storageType = kvcache::StorageType::CR;  // CR vs EC (determines remove path)
  // 由用户类型属性解析，无法识别时由具体规则决定是否匹配。
  UserType userType = UserType::UNKNOWN;                        // user type (from userAttrs["usertype"])
  // type 存在时仅 block 算普通块，缺失时仅深度为零且长度超过 3_MB 的对象算状态对象。
  BlobType blobType = BlobType::BLOCK;                          // type of blob (block or state)
  // 未定义物理表只适用显式表规则，跳过全局水位和根级规则。
  bool isUndefinedTable = false;  // physical table absent from KvCache config; independent of virtual-table mapping
  // 规则拒绝保留时置位，预算或停机仍可能阻止实际派发。
  bool deleteCandidate = false;   // set after rule evaluation; avoids a chain-sized pointer vector
  // 逐项删除返回成功后才置位，重算留存统计时排除这些对象。
  bool removed = false;           // set only after successful conditional removal

  // 把另一个服务副本的访问数据并入当前条目，重复合并不会累加次数。
  void mergeAccessStats(storage::AccessTimestamp otherTimestamp, uint32_t otherAccessCount) {
    // 分别取读和检查时间的最大值，避免直接比较打包值遗漏较新的检查。
    accessTimestamp =
        // 高三十二位写入较新的主访问秒数。
        storage::AccessTimestamp((uint64_t{std::max(accessTimestamp.primaryTs(), otherTimestamp.primaryTs())} << 32) |
                                 // 低三十二位独立保留较新的辅助访问秒数。
                                 uint64_t{std::max(accessTimestamp.secondaryTs(), otherTimestamp.secondaryTs())});
    // 访问次数取各副本报告值中的最大值供优先级计算。
    accessCount = std::max(accessCount, otherAccessCount);
  }

  /// Sort by evictAge ascending (youngest first); ties broken by depth ascending
  /// (shallower / root-ward blobs are retained first).
  // 定义从优先保留到较晚保留的顺序，规则按此顺序消耗预算。
  bool operator<(const BlobEntry &rhs) const {
    // 优先级不同就无需考虑访问时间。
    if (priority != rhs.priority) {
      // entry with lower priority is evicted first
      // 较大的优先级排在前面，先获得保留机会。
      return priority > rhs.priority;
    }
    // 同优先级时比较经过加成的年龄。
    if (evictAge != rhs.evictAge) {
      // 年龄越小越靠前，使近期访问的对象先占用预算。
      return evictAge < rhs.evictAge;
    }
    // 两项相同则优先保留逻辑键深度较小的对象。
    return blobKey.depth < rhs.blobKey.depth;
  }
};

/// Large fixed-size blocks avoid vector's spare capacity and full-array
/// reallocations. Limit bytes rather than element count to fit allocator size
/// classes without rounding a slightly oversized block up to the next class.
/// Random access is retained for in-place eviction sorting.
// 双端队列按 1 MiB 的块组织条目，既能逐页追加也能原地排序。
using BlobEntries = boost::container::
    deque<BlobEntry, void, boost::container::deque_options<boost::container::block_bytes<1 << 20>>::type>;

/**
 * @brief Result of the eviction phase (Phase 3).
 *
 * Field names match GcChainSummary (evictedBlobs/evictedSize/skippedBlobs)
 * so that copying the result into the summary is a direct assignment.
 */
// 汇总各批条件删除的逐项结果，供处理器完成时写入链摘要。
struct EvictResult {
  // 仅累计返回成功的对象数，纠删码残片仍可能需要后续清理。
  uint64_t evictedBlobs = 0;
  // 累加成功对象的逻辑字节数，作为本轮停止派发的判断依据。
  uint64_t evictedSize = 0;
  // 按 remove 返回的失败项计数，包含客户端校验失败，不含未派发的候选。
  uint64_t skippedBlobs = 0;

  /// Copy eviction results into a GcChainSummary.
  // 用本轮汇总覆盖处理器继承的上一轮驱逐结果。
  void applyTo(gc_worker::GcChainSummary &summary) const {
    // 先改处理器的本地摘要，随后由 reportStatus 在单链写锁内发布。
    summary.evictedBlobs = evictedBlobs;
    // 记录成功对象总字节数，不代表磁盘即时释放量。
    summary.evictedSize = evictedSize;
    // 单独报告失败项数，便于区分成功和跳过。
    summary.skippedBlobs = skippedBlobs;
  }
};

/**
 * @brief The log of blob changes (new blob, evicted blob)
 */
// 变更日志在规则评估时生成，驱逐记录表达候选决定，不能证明删除成功。
struct BlobChangeLog {
  // 记录对象逻辑键，供同表内关联新增和驱逐事件。
  SERDE_STRUCT_FIELD(blobKey, std::string{});
  // 保存规则使用的有效表名，可能是虚拟表名。
  SERDE_STRUCT_FIELD(table, std::string{});
  // 新增使用对象创建时间，驱逐候选使用链扫描时间。
  SERDE_STRUCT_FIELD(eventTime, UtcTime{});
  // 保存对象逻辑长度，单位为字节。
  SERDE_STRUCT_FIELD(size, uint64_t{});
  // 记录本轮规则计算后的保留优先级。
  SERDE_STRUCT_FIELD(priority, uint64_t{});
  // 使用合并后的最大访问次数解释优先级。
  SERDE_STRUCT_FIELD(accessCount, uint64_t{});
  // 记录状态对象或普通数据块的分类结果。
  SERDE_STRUCT_FIELD(blobType, BlobType{});
  // 真表示拒绝保留的候选，假表示创建时间落入记录窗口。
  SERDE_STRUCT_FIELD(isEviction, bool{});
};

/// Per-chain live status, shared between the GcChainProcessor (writer) and
/// getDiskStatus (reader).  Each chain has its own Synchronized instance,
/// eliminating global lock contention.
// 共享指针跨越任务与请求寿命，内部读写锁只保护单条链的摘要。
using ChainStatusPtr = std::shared_ptr<folly::Synchronized<gc_worker::GcChainSummary>>;

/**
 * @brief Bundles shared state passed into GcChainProcessor,
 * keeping the constructor signature small.
 */
// 扫描器为每个链任务组装一份上下文，传递跨轮共享状态和当轮时间边界。
struct GcContext {
  // 回收节点编号写入成功删除事件，区别于磁盘所属存储节点。
  flat::NodeId nodeId;
  // 处理器通过回调把每个成功删除事件交回管理对象。
  std::function<void(const GcWorkerEventTrace &)> traceLogCb;
  /// Live status for this chain. The processor writes to it at each phase
  /// boundary; getDiskStatus reads from it without any global lock.
  // 处理器在阶段边界整份写入，状态查询按链读锁取副本。
  ChainStatusPtr chainStatus;
  /// Shared flag owned by GcWorkerOperator. When set to true the chain
  /// processor should abort as soon as possible (after the current RPC
  /// completes) so that shutdown is not blocked indefinitely.
  // 处理器只读共享停止标志，拥有者可在等待后台任务前将其置位。
  std::shared_ptr<const std::atomic<bool>> stopping;
  // 记录创建时间不早于此值的对象，首轮下界是管理对象的构造时间。
  UtcTime lastWorkerGcTime;
  // 各链共用的新增记录上界不含端点，条件删除另用每条链开始处理时的整秒值。
  UtcTime currentWorkerGcTime;
  /// blobChangeLog updated by GcChainProcessor
  // 启用日志时由扫描器分配每链向量，空指针表示无需保留变更副本。
  std::shared_ptr<std::vector<BlobChangeLog>> blobChangeLog;

  // 未传停止标志时继续工作，宽松读取仅用于判断是否应提前退出。
  bool isStopping() const noexcept { return stopping && stopping->load(std::memory_order_relaxed); }
};

/**
 * @brief Returns the effective access time from the encoded accessTimestamp.
 *
 * The primary timestamp represents actual read access.  The secondary
 * timestamp comes from "check" operations that temporarily extend the
 * blob's lifetime.  If the secondary timestamp is recent (within
 * @p secondaryValidDuration of @p now), the result is max(primary, secondary).
 * Otherwise only the primary timestamp is used, preventing stale check
 * timestamps from keeping blobs alive indefinitely.
 */
// 统计、状态过期和排序共用此时间选择逻辑，大对象加成另在排序前应用。
inline UtcTime latestAccessTime(storage::AccessTimestamp accessTimestamp,
                                UtcTime now,
                                Duration secondaryValidDuration) {
  // 读取真实访问的秒级时间，作为始终可用的基准。
  auto primary = accessTimestamp.primaryTs();
  // 取检查操作写入的辅助秒数，零表示没有该时间。
  auto secondary = accessTimestamp.secondaryTs();
  // 转为统一时间类型以便与当前时刻和有效时长比较。
  auto secondaryTime = UtcTime::fromSeconds(secondary);
  // Use secondary only if it is within the valid duration from now.
  // 辅助时间非零且未超过有效期才参与选择，截止时刻仍有效。
  if (secondary > 0 && now <= secondaryTime + secondaryValidDuration) {
    // 取较晚的时间，检查操作不会把最近一次真实访问向前回拨。
    return UtcTime::fromSeconds(std::max(primary, secondary));
  }
  // 辅助时间失效后仅使用主时间，防止过期检查延长保留。
  return UtcTime::fromSeconds(primary);
}

}  // namespace hf3fs::gc_worker::server
