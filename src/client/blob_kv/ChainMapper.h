#pragma once

#include <array>
#include <cassert>
#include <cstring>
#include <folly/hash/SpookyHashV2.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <span>
#include <string>

#include "client/blob_kv/BlobKVTypes.h"
#include "common/utils/Result.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::blob_kv {

// ============================================================================
// ChainMapper — abstract hash strategy for mapping (table, ChunkId) → chain index.
//
// Similar to kvcache's KvChainMapper:
// - KvChainMapper: getCRChain(table, key, chains, chainsPerTree)
// - BlobKV ChainMapper: mapToIndex(table, chunkId, numChains)
//
// hash_v1 hashes chunkId using Hash64(table UUID bytes) as its seed.
// Catalog uses a fixed UUID; the catalog key contains the table name.
//
// IMPORTANT: Once deployed with data, a mapper's behavior MUST NOT change.
// Create new mapper classes for new strategies; keep old ones for backward
// compatibility (same as kvcache's policy).
// ============================================================================

// 调用方传入目标版本的链数，映射器返回下标，调用方再按该版本的链顺序查出链 ID。
class ChainMapper {
 public:
  // 工厂返回基类共享指针，允许按实际映射策略销毁对象。
  virtual ~ChainMapper() = default;

  /// Map raw chunkId bytes for `table` to an index in [0, numChains).
  // 接收完整二进制标识，候选落点评估可直接传入栈上编码的字节视图。
  virtual size_t mapBytesToIndex(const Uuid &table, std::string_view chunkIdBytes, size_t numChains) const = 0;

  /// Map a (table, chunkId) pair to an index in [0, numChains).
  /// @param table Table UUID, or the Catalog's fixed UUID.
  /// @param chunkId   The chunk identifier (already encodes table prefix in its bytes).
  /// @param numChains Number of chains in the chain table.
  // 已持有 ChunkId 的元数据操作和维护读取共用此入口。
  size_t mapToIndex(const Uuid &table, const ChunkId &chunkId, size_t numChains) const {
    // 保留标识中的类型和表前缀，按与候选计算相同的字节序列选链。
    return mapBytesToIndex(table, chunkId.data(), numChains);
  }

  /// Batch version: map multiple chunkIds to indices in one call (avoids per-element virtual dispatch).
  /// Default implementation loops over mapToIndex; subclasses may override for tighter loops.
  // 批内所有块共享表 UUID 和链数，输出槽位由调用方按输入顺序准备。
  virtual void mapToIndices(const Uuid &table,
                            std::span<const ChunkId> chunkIds,
                            size_t numChains,
                            std::span<size_t> outIndices) const {
    // 输入与输出必须一一对应，否则按输入下标写回可能越界。
    assert(chunkIds.size() == outIndices.size());
    // 默认实现逐块调用单块策略，不要求派生类另写批处理。
    for (size_t i = 0; i < chunkIds.size(); i++) {
      // 输出仍按组内顺序排列，跨组还原分片位置由调用方负责。
      outIndices[i] = mapToIndex(table, chunkIds[i], numChains);
    }
  }
};

// ============================================================================
// HashV1ChainMapper — Hash64(chunkId, seed=Hash64(table)) mod numChains.
//
// Default strategy. Uses table hash as the seed for chunkId hashing, which is
// equivalent to selecting a different hash function per table (universal hashing
// family). This is the most efficient way to incorporate table into the mapping:
// zero-allocation (vs. concatenating table+chunkId into a temporary buffer),
// and SpookyHash guarantees independent outputs across different seeds.
//
// Note: For KeyStore, ChunkId bytes encode the table prefix (via makeMetaChunkId).
//
// For ChunkStore, blobId also carries the table UUID before the chunk UUID.
// hash_v1 deliberately keeps the table-derived seed as well: this layout change
// adds a persistent namespace but does not also change the routing algorithm.
//
// Naming follows kvcache convention (hash_v1, hash_v2, ...).
// ============================================================================

// 已写入块的寻址依赖这套固定算法，读写两端需使用相同的策略和链表顺序。
class HashV1ChainMapper : public ChainMapper {
 public:
  // 对一个原始块标识计算下标，表 UUID 参与种子计算。
  size_t mapBytesToIndex(const Uuid &table, std::string_view chunkIdBytes, size_t numChains) const override {
    // 取模要求链表非空，ChunkStore 启动时会拒绝空链表。
    assert(numChains > 0);
    // 直接取 UUID 的原始字节，避免引入文本格式差异。
    auto bytes = table.asStringView();
    // 用零种子生成表级散列，批量实现也按此规则计算。
    auto seed = folly::hash::SpookyHashV2::Hash64(bytes.data(), bytes.size(), 0);
    // 即使块标识已含表前缀，仍按既有算法用表级种子散列完整标识。
    auto hash = folly::hash::SpookyHashV2::Hash64(chunkIdBytes.data(), chunkIdBytes.size(), seed);
    // 结果仅在当前链数下有效，链表扩容后读取旧块仍要用原版本。
    return hash % numChains;
  }

  // Client::batchResolveChainIds 按链表编号和版本分组，每组用自己的链数和同一张业务表的种子。
  void mapToIndices(const Uuid &table,
                    std::span<const ChunkId> chunkIds,
                    size_t numChains,
                    std::span<size_t> outIndices) const override {
    // 调用方需为组内每个块预留一个下标。
    assert(chunkIds.size() == outIndices.size());
    auto bytes = table.asStringView();
    // 每组只计算一次种子，保证与单块路径的初值一致。
    auto seed = folly::hash::SpookyHashV2::Hash64(bytes.data(), bytes.size(), 0);
    // 按分组内的原顺序计算，允许多个块落在同一条链上。
    for (size_t i = 0; i < chunkIds.size(); i++) {
      // 借用当前块的二进制标识，视图只在本轮散列时使用。
      auto &data = chunkIds[i].data();
      // 显式传入长度，使标识内部的零字节也参与散列。
      auto hash = folly::hash::SpookyHashV2::Hash64(data.data(), data.size(), seed);
      // 调用方须提供非零链数，再用此下标查本组链表。
      outIndices[i] = hash % numChains;
    }
  }
};

// ============================================================================
// Factory — creates a ChainMapper from a config string.
//
// Supported values:
//   "hash_v1"  — SpookyHashV2::Hash64(chunkId, seed=Hash64(table)), default
//
// Add new strategies here following kvcache's naming: hash_v2, hash_v3, etc.
// ============================================================================

// KeyStore 和 ChunkStore 启动时分别按配置名称选择寻址算法。
inline Result<std::shared_ptr<ChainMapper>> createChainMapper(const std::string &name) {
  // 名称必须精确匹配已有策略，不能随意改变历史数据的落点。
  if (name == "hash_v1") {
    // 返回可由块存储与落点选择器共享的无状态映射器。
    return std::make_shared<HashV1ChainMapper>();
  }
  // 未知名称直接使启动方收到参数错误，避免静默改用其他映射。
  return makeError(StatusCode::kInvalidArg, fmt::format("unknown chain_mapper: {}", name));
}

}  // namespace hf3fs::blob_kv
