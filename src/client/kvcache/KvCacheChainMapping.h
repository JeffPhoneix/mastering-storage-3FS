#pragma once

#include <cstdint>
#include <fmt/format.h>
#include <folly/hash/SpookyHashV2.h>
#include <limits>
#include <string>
#include <vector>

#include "client/kvcache/KvCacheKey.h"
#include "common/utils/Result.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::kvcache {

// ============================================================================
// Per-blob EC group selection
// ============================================================================

/// Two independent hash seeds keep the root-level and key-level gates statistically
/// independent of each other and of CR-chain placement (which uses seeds 0/1).
// 节点采样使用独立种子，根节点即使键值相同也不复用整树采样值。
inline constexpr uint64_t kPerBlobEcKeySeed = 0x6b7663616365ec01ull;
// 同一根键在整树筛选时共用这一种子。
inline constexpr uint64_t kPerBlobEcRootSeed = 0x6b7663616365ec02ull;
// 分区扩散单独散列物理键，不沿用决定是否启用显式组的采样值。
inline constexpr uint64_t kPerBlobEcSpreadSeed = 0x6b7663616365ec03ull;

/// Select within a fixed pool of adjacent partitions, preserving the group offset.
/// The caller validates the routing-dependent partition count before using this layout.
/// Keep the hash/seed stable: overwrites and CLI inspection must agree on the target.
// 按 CR 链在表中的下标选组，allocatePerBlobEcGroup 另查 EC 表，组号越界时返回路由错误。
inline Result<uint32_t> selectPerBlobEcGroup(const std::string &table,
                                             const std::string &key,
                                             uint32_t crChainIdx,
                                             uint32_t chainsPerTree,
                                             uint32_t crGroupSize,
                                             uint32_t spreadFactor) {
  // 每组链数和扩散倍数都要用作除数，不能为零。
  if (crGroupSize == 0 || spreadFactor == 0) {
    // 配置无效时拒绝分配，避免生成无法复现的组号。
    return makeError(StorageClientCode::kInvalidArg, "cr_group_size and ec_spread_factor must be > 0");
  }
  // 不扩散时直接按全表链下标分组，无需再拆分树分区。
  if (spreadFactor == 1) return crChainIdx / crGroupSize;
  // 扩散要求每个树分区含整数个完整的 CR 组。
  if (chainsPerTree == 0 || chainsPerTree % crGroupSize != 0) {
    // 拒绝空分区和跨越分区边界的残组。
    return makeError(StorageClientCode::kInvalidArg, "chains_per_tree must be a positive multiple of cr_group_size");
  }
  // 用链下标除以每树链数，得到原链所在的零基分区号。
  auto partition = crChainIdx / chainsPerTree;
  // 保留分区内的组序号，扩散只改变目标分区。
  auto localGroup = (crChainIdx % chainsPerTree) / crGroupSize;
  // 对齐到这批相邻分区的起点，rebuildResolvedTableConfigs 已要求分区总数是扩散倍数的整数倍。
  auto poolBegin = partition / spreadFactor * spreadFactor;
  // 将表名与逻辑键共同纳入扩散选择。
  auto physicalKey = makePhysicalKey(table, key);
  // 同一批分区内按物理键选择目标，因此同一条 CR 链上的不同键也可能落到不同 EC 组。
  auto hash = folly::hash::SpookyHashV2::Hash64(physicalKey.data(), physicalKey.size(), kPerBlobEcSpreadSeed);
  // 先选池内分区，再乘每分区组数并加回局部组号，使用宽整数计算。
  uint64_t group = (uint64_t(poolBegin) + hash % spreadFactor) * (chainsPerTree / crGroupSize) + localGroup;
  // 返回类型只能表示三十二位组号。
  if (group > std::numeric_limits<uint32_t>::max()) {
    // 拒绝溢出，防止截断后指向前面的组。
    return makeError(StorageClientCode::kInvalidArg, "EC spread group index overflow");
  }
  // 组号可表示后交给分配器检查实际路由容量。
  return static_cast<uint32_t>(group);
}

/// Deterministically map a string to a fraction in [0, 1) under the given seed.
// 将指定种子下的键散列缩放为可与配置比例比较的采样值。
inline double perBlobEcFraction(const std::string &s, uint64_t seed) {
  // 使用显式字节长度，二进制键中的零不会提前结束采样。
  auto h = folly::hash::SpookyHashV2::Hash64(s.data(), s.size(), seed);
  // 以二的六十四次方为尺度，后续阈值判断使用双精度结果。
  return static_cast<double>(h) / (static_cast<double>(std::numeric_limits<uint64_t>::max()) + 1.0);
}

/// Two-level deterministic gate for whether a write uses a per-blob EC group:
///   root level — whole tree gated together; passes iff rootRatio >= 1.0 OR hash(root) < rootRatio.
///   key  level — passes iff hash(key) < keyRatio.
/// A write uses a per-blob group iff BOTH levels pass. Deterministic on (root, key), so the choice
/// is stable across retries and overwrites of the same blob. The caller is responsible for first
/// checking that a per-blob allocator is configured.
// 配有分配器时，写入和迁移按逻辑根键和节点键筛选显式组，读已有对象则以元数据为准。
inline bool shouldUsePerBlobEc(const std::string &key, const std::string &root, double rootRatio, double keyRatio) {
  // 根比例达到一时跳过整树筛选，否则同根节点一起通过或被排除。
  if (rootRatio < 1.0 && perBlobEcFraction(root, kPerBlobEcRootSeed) >= rootRatio) {
    // 树未入选时无需再计算单键采样值。
    return false;
  }
  // 单键采样始终严格比较，表名不参与两级采样，跨表同根同键在相同比例下结果相同。
  return perBlobEcFraction(key, kPerBlobEcKeySeed) < keyRatio;
}

// ============================================================================
// KvChainMapper — pluggable Key → CR Chain mapping interface
// Note: No blob client equivalent — blob client receives chain from caller.
//       KvCache computes key→CR chain internally via configurable mapper.
// ============================================================================

/// Result of mapping a key to a CR chain: the chain's index within the chain table
/// plus the resolved ChainId (chains[index]). The index is needed by the per-blob EC
/// group allocator (groupIdx = index / cr_group_size).
// 一次映射同时返回位置和链标识，避免用链号代替数组下标。
struct CrChainSelection {
  // 零基下标供显式 EC 分配器按连续 CR 链分组。
  uint32_t index;
  // 实际链号用于访问元数据和回收块，也是 buildImplicitEcGroup 查询全局映射的键。
  flat::ChainId chainId;
};

/// Abstract interface for mapping a blob key to a CR chain.
/// Different tables may use different mapping strategies (hash, consistent hash, range, etc.).
///
/// IMPORTANT: Once a mapper is deployed with data written through it, its mapping
/// behavior MUST NOT be changed — doing so would make existing blobs unreachable.
/// If you need a different mapping strategy, create a new mapper class (e.g.
/// HashV2ChainMapper) and keep the old one for backward compatibility.
// 表配置持有具体映射器，读写和检查必须对同一布局使用一致算法。
class KvChainMapper {
 public:
  // 允许通过公共接口释放配置所持有的具体映射器。
  virtual ~KvChainMapper() = default;

  /// Map a blob key to a CR chain within the given chain table.
  /// @param table          Table name
  /// @param key            Blob key (contains root, depth)
  /// @param chains         All chains in the chain table (ordered)
  /// @param chainsPerTree  Number of chains used per tree
  /// @return Target CR chain index + ChainId
  // 在给定顺序的链表内解析对象位置，返回下标与对应链号或参数错误。
  virtual Result<CrChainSelection> getCRChain(const std::string &table,
                                              const KvBlobKey &key,
                                              const std::vector<flat::ChainId> &chains,
                                              uint32_t chainsPerTree) = 0;
};

/// Default mapper: two-level SpookyHashV2 hash with modular distribution.
///
/// Formula: cr_chain(key) = (hash64(physicalRoot) % tableSize + hash64(physicalKey) % chainsPerTree) % tableSize
///
/// WARNING: Do NOT modify the hash function or formula — this would silently
/// break existing data. Pin test: TestKvCacheChainMapping.cc / HashV1ChainMapperPinTest.
// 第一版哈希以根为起点形成可跨表尾回绕的链窗口。
class HashV1ChainMapper : public KvChainMapper {
 public:
  // 按物理根键确定窗口起点，再按节点物理键选取窗口内偏移。
  Result<CrChainSelection> getCRChain(const std::string &table,
                                      const KvBlobKey &key,
                                      const std::vector<flat::ChainId> &chains,
                                      uint32_t chainsPerTree) override {
    // 空链表既无法取模也没有可返回的链号。
    if (chains.empty()) {
      // 将缺少候选链报告给发起按键操作的客户端。
      return makeError(StorageClientCode::kInvalidArg, "chain table is empty");
    }
    // 零宽窗口无法容纳任何节点。
    if (chainsPerTree == 0) {
      // 在计算节点偏移前拒绝无效窗口。
      return makeError(StorageClientCode::kInvalidArg, "chainsPerTree must be > 0");
    }
    // 根键带上表名，同表同树共享起点。
    auto physicalRoot = makePhysicalKey(table, key.root);
    // 当前节点另取物理键，深度不参与这一版散列。
    auto physicalKey = makePhysicalKey(table, key.key);
    // 全表长度限定窗口起点和最终回绕位置。
    auto tableSize = static_cast<uint32_t>(chains.size());
    // 根散列对整个链表取模，起点无需按窗口宽度对齐。
    auto treeBase = folly::hash::SpookyHashV2::Hash64(physicalRoot.data(), physicalRoot.size(), 0) % tableSize;
    // 节点也使用种子零，但偏移仅对每树链数取模。
    auto blobOffset = folly::hash::SpookyHashV2::Hash64(physicalKey.data(), physicalKey.size(), 0) % chainsPerTree;
    // 越过表尾时回到表头，窗口可以跨越对齐分区。
    auto chainIdx = static_cast<uint32_t>((treeBase + blobOffset) % tableSize);
    // 保留最终下标给 EC 选组，链号则直接用于 CR 操作。
    return CrChainSelection{chainIdx, chains[chainIdx]};
  }
};

/// File-layout mapper: partitions the chain table into N = tableSize / chainsPerTree
/// equal-sized partitions. Each tree is assigned to a random partition (by root hash),
/// and within that partition the root gets a random offset; deeper nodes advance
/// sequentially from the root position (wrapping within the partition).
///
/// Constraint: tableSize must be a multiple of chainsPerTree.
///
/// Formula:
///   N             = tableSize / chainsPerTree
///   partitionIdx  = hash64(physicalRoot, seed=0) % N
///   rootOffset    = hash64(physicalRoot, seed=1) % chainsPerTree
///   offset        = (rootOffset + depth) % chainsPerTree
///   chainIdx      = partitionIdx * chainsPerTree + offset
///
/// This gives spatial locality: nodes of the same tree cluster within one partition,
/// and within that partition they are laid out in depth order — similar to how 3fs
/// lays out file data across chains.
///
/// WARNING: Do NOT modify the hash function or formula — this would silently
/// break existing data. Pin test: TestKvCacheChainMapping.cc / FileLayoutV1ChainMapperPinTest.
// 文件布局把树限制在固定分区内，同树同深度的节点会落在同一条链。
class FileLayoutV1ChainMapper : public KvChainMapper {
 public:
  // 只用物理根键和深度定位，节点键本身不参与偏移计算。
  Result<CrChainSelection> getCRChain(const std::string &table,
                                      const KvBlobKey &key,
                                      const std::vector<flat::ChainId> &chains,
                                      uint32_t chainsPerTree) override {
    // 至少要有一条链才能划出非空分区。
    if (chains.empty()) {
      // 空链表无法定位根节点，直接返回参数错误。
      return makeError(StorageClientCode::kInvalidArg, "chain table is empty");
    }
    // 每树链数同时决定分区宽度和深度回绕周期。
    if (chainsPerTree == 0) {
      // 拒绝零周期，避免后续取模无定义。
      return makeError(StorageClientCode::kInvalidArg, "chainsPerTree must be > 0");
    }
    // 获取有序链表的实际长度用于检查分区完整性。
    auto tableSize = static_cast<uint32_t>(chains.size());
    // 分区数按整数除法计算，若允许余数，表尾的链就永远不会被选中。
    if (tableSize % chainsPerTree != 0) {
      // 同时报告总链数和分区宽度，便于核对布局配置。
      return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                          "tableSize ({}) must be a multiple of chainsPerTree ({})",
                          tableSize,
                          chainsPerTree);
    }
    // 完整分区数量决定根散列的选择范围。
    auto numPartitions = tableSize / chainsPerTree;
    // 将表名编码进根键，同树所有层都复用这份输入。
    auto physicalRoot = makePhysicalKey(table, key.root);
    // Use seed=0 for partition selection, seed=1 for root offset within partition.
    // 种子零选择整棵树所在分区。
    auto partitionIdx = static_cast<uint32_t>(
        folly::hash::SpookyHashV2::Hash64(physicalRoot.data(), physicalRoot.size(), 0) % numPartitions);
    // 种子一另选根在分区中的起点，避免直接复用分区散列值。
    auto rootOffset = static_cast<uint32_t>(
        folly::hash::SpookyHashV2::Hash64(physicalRoot.data(), physicalRoot.size(), 1) % chainsPerTree);
    // 根偏移与深度先按三十二位无符号数相加，和溢出时先回绕再对分区宽度取模。
    auto offset = (rootOffset + key.depth) % chainsPerTree;
    // 分区首链下标加上层级偏移，得到全表位置。
    auto chainIdx = partitionIdx * chainsPerTree + offset;
    // 返回位置及其链号，供对象寻址和后续分组分别使用。
    return CrChainSelection{chainIdx, chains[chainIdx]};
  }
};

/// HashV2 mapper: like HashV1 but confines each tree to an aligned partition.
///
/// Partitions the chain table into N = tableSize / chainsPerTree equal-sized,
/// aligned partitions. Each tree is assigned to one partition (by root hash),
/// and within that partition blobs are distributed by key hash.
///
/// Constraint: tableSize must be a multiple of chainsPerTree.
///
/// Formula:
///   N             = tableSize / chainsPerTree
///   partitionIdx  = hash64(physicalRoot, seed=0) % N
///   blobOffset    = hash64(physicalKey,  seed=0) % chainsPerTree
///   chainIdx      = partitionIdx * chainsPerTree + blobOffset
///
/// Example (chainsPerTree=75, tableSize=750):
///   tree A → partition 2 → chains [150, 225)
///   tree B → partition 0 → chains [0, 75)
///
/// WARNING: Do NOT modify the hash function or formula — this would silently
/// break existing data. Pin test: TestKvCacheChainMapping.cc / HashV2ChainMapperPinTest.
// 第二版哈希把树固定在对齐分区内，节点在分区内按键分散。
class HashV2ChainMapper : public KvChainMapper {
 public:
  // 复现第二版的双零种子布局，使既有键仍可定位。
  Result<CrChainSelection> getCRChain(const std::string &table,
                                      const KvBlobKey &key,
                                      const std::vector<flat::ChainId> &chains,
                                      uint32_t chainsPerTree) override {
    // 空表没有可供整棵树使用的分区。
    if (chains.empty()) {
      // 直接报告链表为空，避免对零分区数取模。
      return makeError(StorageClientCode::kInvalidArg, "chain table is empty");
    }
    // 每树链数为零时无法计算分区数量。
    if (chainsPerTree == 0) {
      // 拒绝无效的分区宽度。
      return makeError(StorageClientCode::kInvalidArg, "chainsPerTree must be > 0");
    }
    // 用本次路由提供的有序链数划分整表。
    auto tableSize = static_cast<uint32_t>(chains.size());
    // 只允许等宽分区，不能忽略尾部剩余链。
    if (tableSize % chainsPerTree != 0) {
      // 不可整除时返回两个实际尺寸，停止寻址。
      return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                          "tableSize ({}) must be a multiple of chainsPerTree ({})",
                          tableSize,
                          chainsPerTree);
    }
    // 将表长转换为根键可选择的分区总数。
    auto numPartitions = tableSize / chainsPerTree;
    // 表名和根键决定一棵树的公共分区。
    auto physicalRoot = makePhysicalKey(table, key.root);
    // 节点偏移另以带表名的当前键计算。
    auto physicalKey = makePhysicalKey(table, key.key);
    // 根散列对分区总数取模，结果是分区号而非链下标。
    auto partitionIdx = static_cast<uint32_t>(
        folly::hash::SpookyHashV2::Hash64(physicalRoot.data(), physicalRoot.size(), 0) % numPartitions);
    // 根节点两次散列相同，例如分区数和分区宽度都是四时，分区号为二的根只能取区内偏移二。
    auto blobOffset = static_cast<uint32_t>(
        folly::hash::SpookyHashV2::Hash64(physicalKey.data(), physicalKey.size(), 0) % chainsPerTree);
    // 把局部偏移加到对齐的分区首链位置。
    auto chainIdx = partitionIdx * chainsPerTree + blobOffset;
    // 按同一份链表取出实际链号，保留位置用于 EC 分组。
    return CrChainSelection{chainIdx, chains[chainIdx]};
  }
};

/// HashV3 mapper: like HashV2 but uses different seeds for partition selection
/// and blob offset, fixing a distribution skew in HashV2.
///
/// Problem with HashV2: both partitionIdx and blobOffset use seed=0. When
/// key == root (depth-0 root nodes), physicalRoot == physicalKey so hash values
/// are identical. If numPartitions and chainsPerTree share a common factor g,
/// then hash % numPartitions determines hash % g, which constrains hash %
/// chainsPerTree to only chainsPerTree/g possible residues instead of the full
/// chainsPerTree — root nodes cluster on a subset of chains within their partition.
///
/// Fix: blobOffset uses seed=1, making the two hash values independent.
///
/// Formula:
///   N             = tableSize / chainsPerTree
///   partitionIdx  = hash64(physicalRoot, seed=0) % N
///   blobOffset    = hash64(physicalKey,  seed=1) % chainsPerTree
///   chainIdx      = partitionIdx * chainsPerTree + blobOffset
///
/// WARNING: Do NOT modify the hash function or formula — this would silently
/// break existing data. Pin test: TestKvCacheChainMapping.cc / HashV3ChainMapperPinTest.
// 第三版保留第二版的分区规则，改变节点散列种子以减轻根节点集中。
class HashV3ChainMapper : public KvChainMapper {
 public:
  // 按第三版布局解析链位置，已有第二版数据不能直接切换算法查找。
  Result<CrChainSelection> getCRChain(const std::string &table,
                                      const KvBlobKey &key,
                                      const std::vector<flat::ChainId> &chains,
                                      uint32_t chainsPerTree) override {
    // 空链表没有可用于根散列的分区。
    if (chains.empty()) {
      // 在读取链号前返回缺少候选链的错误。
      return makeError(StorageClientCode::kInvalidArg, "chain table is empty");
    }
    // 分区宽度必须能作为节点偏移的模数。
    if (chainsPerTree == 0) {
      // 零宽配置不能生成链下标。
      return makeError(StorageClientCode::kInvalidArg, "chainsPerTree must be > 0");
    }
    // 分区边界取决于当前有序链表的长度。
    auto tableSize = static_cast<uint32_t>(chains.size());
    // 保持与第二版相同的完整分区约束。
    if (tableSize % chainsPerTree != 0) {
      // 长度不匹配时拒绝映射，避免节点落入不完整的末尾分区。
      return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                          "tableSize ({}) must be a multiple of chainsPerTree ({})",
                          tableSize,
                          chainsPerTree);
    }
    // 计算整棵树可以落入的分区数。
    auto numPartitions = tableSize / chainsPerTree;
    // 根输入与第二版一致，表名仍参与定位。
    auto physicalRoot = makePhysicalKey(table, key.root);
    // 节点输入包含逻辑键的全部字节，不依赖深度或版本。
    auto physicalKey = makePhysicalKey(table, key.key);
    // 仍用种子零选分区，因此相同布局下整树分区保持不变。
    auto partitionIdx = static_cast<uint32_t>(
        folly::hash::SpookyHashV2::Hash64(physicalRoot.data(), physicalRoot.size(), 0) % numPartitions);
    // 改用种子一选偏移，即使根键等于当前键也不再对同一散列值取两次模。
    auto blobOffset = static_cast<uint32_t>(
        folly::hash::SpookyHashV2::Hash64(physicalKey.data(), physicalKey.size(), 1) % chainsPerTree);
    // 从所选分区的起始下标推进到节点位置。
    auto chainIdx = partitionIdx * chainsPerTree + blobOffset;
    // 将下标和对应链号一并交回，后续无需反查链表。
    return CrChainSelection{chainIdx, chains[chainIdx]};
  }
};

}  // namespace hf3fs::kvcache
