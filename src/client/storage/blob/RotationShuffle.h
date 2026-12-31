#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <folly/Random.h>
#include <optional>
#include <span>

namespace hf3fs::storage::client::blob {

// A table is keyed by its size (data + parity fragments). Entry i is a
// persisted shuffle seed that rotates the chain order left by i positions
// under std::shuffle and both supported libstdc++ compatibility modes.
// Choosing i uniformly balances each fragment across chains, but parity
// fragments stay adjacent in the cyclic order. Keep old seeds readable.

// For lengths 3–9 and 12, scan positive seeds in order and keep the first
// match per offset shared by libstdc++ 10.5 and 11.5. Lengths 10 and 11
// retain the original mappings.
// 三条链的三个种子分别对应左移零、一、两位。
inline constexpr std::array<uint64_t, 3> kRotationSeeds3 = {2, 12, 1};
// 四条链按偏移选种子，表项值写入元数据而非偏移本身。
inline constexpr std::array<uint64_t, 4> kRotationSeeds4 = {7, 12, 15, 101};
// 种子 101 在五片表中表示左移四位，在四片表中则表示左移三位。
inline constexpr std::array<uint64_t, 5> kRotationSeeds5 = {32, 28, 23, 195, 101};
// 例如四个数据片加两个校验片时，种子 134 对应原序，1047 让首个数据片落在第二条链上。
inline constexpr std::array<uint64_t, 6> kRotationSeeds6 = {134, 1047, 309, 45, 2202, 1457};
// 七条链共用一个旋转量，数据片和校验片一起移动。
inline constexpr std::array<uint64_t, 7> kRotationSeeds7 = {1489, 6701, 1947, 3684, 1021, 911, 2950};
// 八条链的每个偏移恰有一个候选种子，便于均匀抽取。
inline constexpr std::array<uint64_t, 8> kRotationSeeds8 = {3366, 43879, 21079, 23608, 144944, 39680, 7189, 13373};
// 九片布局按分片总数选表，与其中校验片的个数无关。
inline constexpr std::array<uint64_t, 9> kRotationSeeds9 =
    {178051, 380529, 506478, 169031, 177820, 170911, 381335, 421430, 27401};

// 8+2
// 保留十片布局原来的种子与偏移对应关系，兼容已写入的对象。
inline constexpr std::array<uint64_t, 10> kRotationSeeds10 =
    {5315677, 1771218, 2577020, 3134456, 2041318, 1625750, 2062998, 2513054, 18223395, 416423};
// 8+3
// 十一片布局也沿用旧表，读端按持久化种子反查位置。
inline constexpr std::array<uint64_t, 11> kRotationSeeds11 =
    {31816032, 16815352, 8306029, 7862989, 23304668, 25974172, 9592721, 13018794, 39949672, 238749005, 71206871};

// 8+4, 10+2
// 两种十二片布局共用这组排列，数据片边界由各自的元数据指定。
inline constexpr std::array<uint64_t, 12> kRotationSeeds12 = {261387771,
                                                              426593610,
                                                              456000031,
                                                              391925499,
                                                              53541249,
                                                              86657304,
                                                              70203452,
                                                              326580193,
                                                              85763981,
                                                              48811035,
                                                              113103319,
                                                              723466768};

// Index by total chain count, then by left rotation offset.
// 各视图借用上方静态数组，链数不足三时对应空表。
inline constexpr std::array<std::span<const uint64_t>, 13> kRotationSeedTables = {{
    {},
    {},
    {},
    kRotationSeeds3,
    kRotationSeeds4,
    kRotationSeeds5,
    kRotationSeeds6,
    kRotationSeeds7,
    kRotationSeeds8,
    kRotationSeeds9,
    kRotationSeeds10,
    kRotationSeeds11,
    kRotationSeeds12,
}};

// 编译期检查表的长度和保留值，旋转效果仍依赖预选的种子。
static_assert([] {
  // 逐一覆盖支持的链数，跳过前三个占位项。
  for (size_t n = 3; n < kRotationSeedTables.size(); ++n) {
    const auto seeds = kRotationSeedTables[n];
    // 每个偏移都要有种子，零值留给关闭洗牌的路径。
    if (seeds.size() != n || std::find(seeds.begin(), seeds.end(), 0) != seeds.end()) return false;
  }
  return true;
}());

// 以选出的分片链数查表，外层链表可能包含更多链。
inline constexpr std::span<const uint64_t> rotationSeedsFor(size_t chainCount) {
  // 超过最大链数时交由调用方走通用洗牌路径。
  if (chainCount >= kRotationSeedTables.size()) return {};
  return kRotationSeedTables[chainCount];
}

// 把已存种子反查为可直接传给左旋操作的偏移。
inline std::optional<size_t> shuffleSeedRotationOffset(size_t chainCount, uint64_t seed) {
  // 零种子表示沿用原始链序，无需参与反查。
  if (seed == 0) return std::nullopt;
  // 同一数值在不同长度上的洗牌结果可能不同。
  const auto seeds = rotationSeedsFor(chainCount);
  // 在本组的小表中按值查找，无需再运行伪随机数引擎。
  const auto it = std::find(seeds.begin(), seeds.end(), seed);
  // 表外种子仍可由通用洗牌算法复现。
  if (it == seeds.end()) return std::nullopt;
  // 首项返回有值的零偏移，与查找失败区分。
  return it - seeds.begin();
}

// 编码端从可复现的旋转排列中抽取一个持久化种子。
inline std::optional<uint64_t> randomRotationShuffleSeed(size_t chainCount) {
  const auto seeds = rotationSeedsFor(chainCount);
  // 无表时编码端改用 find_safe_seed，搜索失败则在登记回收块前返回等待重试。
  if (seeds.empty()) return std::nullopt;
  // 等概率选择偏移后返回表值，避免总由同一条链承载首片。
  return seeds[folly::Random::rand32(seeds.size())];
}

}  // namespace hf3fs::storage::client::blob
