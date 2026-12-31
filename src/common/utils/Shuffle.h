#pragma once

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <folly/Random.h>
#include <folly/logging/xlog.h>
#include <glog/logging.h>
#include <limits>
#include <numeric>
#include <optional>
#include <random>
#include <vector>

#include "common/utils/Int128.h"

namespace hf3fs {

// 两种兼容算法依赖固定宽度整数，乘法取高位还需要完整的 128 位积。
#if defined __UINT64_TYPE__ && defined __UINT32_TYPE__ && __SIZEOF_INT128__
#else
// 缺少所需整数类型时阻止编译，避免截断后重建出不同链序。
static_assert(false);
#endif

// 每个构建只能选一种布局重放方式，多个开关同时生效会使选择含糊。
#if (defined(USE_STD_SHUFFLE) + defined(USE_GCC10_SHUFFLE) + defined(USE_GCC11_SHUFFLE)) > 1
#error "multiple shuffle method defined"
#endif

// 将选中的方式保留为可从二进制中识别的字符串。
#if defined(USE_STD_SHUFFLE)
// 标记由当前标准库决定随机数到下标的映射。
__attribute__((used)) inline constexpr char HF3FS_SHUFFLE_METHOD[] = "HF3FS_SHUFFLE_METHOD=STD_SHUFFLE";
#elif defined(USE_GCC10_SHUFFLE)
// 标记按 GCC 10 的等宽分桶规则重放。
__attribute__((used)) inline constexpr char HF3FS_SHUFFLE_METHOD[] = "HF3FS_SHUFFLE_METHOD=GCC10_SHUFFLE";
#elif defined(USE_GCC11_SHUFFLE)
// 标记按 GCC 11 的乘法取高位规则重放。
__attribute__((used)) inline constexpr char HF3FS_SHUFFLE_METHOD[] = "HF3FS_SHUFFLE_METHOD=GCC11_SHUFFLE";
#else
// 未指定实现时拒绝生成无法确定布局算法的版本。
#error "shuffle method not defined"
#endif

// 3FS persists a seed in metadata and reconstructs chain placement on read.
// Given the same input and seed, each mode must reproduce the exact permutation
// of std::shuffle with std::mt19937_64(seed) in the corresponding libstdc++
// release (GCC 10 or GCC 11). C++ does not guarantee this across releases.
// Both the mapping of random bits to indices and the order in which we consume
// them, including retries, are part of the on-disk layout contract.
// 将兼容算法的采样和交换细节限制在内部命名空间。
namespace shuffle_detail {

// 版本决定每次取下标时如何消耗随机数，不能只对齐初始种子。
enum class Version { GCC10, GCC11 };

// 一次排列使用一个采样器，各步及被拒绝的抽样共享引擎进度。
template <Version V>
class Sampler {
 public:
  // 以布局记录的种子初始化本次排列的起点。
  explicit Sampler(uint64_t seed)
      : engine_(seed) {}

  // Draw from [0, bound). Every shuffle step has at least two choices.
  // 生成小于 bound 的下标或两次交换共用的编号。
  uint64_t below(uint64_t bound) {
    // 单步至少包含当前位置和前一个位置，首元素无需抽样。
    assert(bound >= 2);
    // GCC 10 只接受前 bound 个等宽桶，落在其后的样本一律重抽。
    if constexpr (V == Version::GCC10) {
      // GCC 10 partitions the accepted prefix into equal buckets. Its width
      // calculation uses 2^64 - 1 even when bound divides 2^64 exactly.
      // 桶宽按 (2^64 - 1) / bound 取整，例如 bound 为 2 时仍会舍弃最大的两个样本。
      const auto width = std::numeric_limits<uint64_t>::max() / bound;
      // 有效范围的右端点不属于任何桶。
      const auto limit = width * bound;
      // 丢弃尾部样本后继续推进同一引擎，后续交换依赖这次消耗。
      for (;;) {
        // 每次取完整的 64 位输出，避免缩窄改变分桶。
        const auto bits = engine_();
        // 命中有效前缀时以整除得到桶号，否则本轮不产生下标。
        if (bits < limit) return bits / width;
      }
    } else {
      // GCC 11 uses Lemire's multiply-high method (https://arxiv.org/abs/1805.10941).
      // Reject low halves below 2^64 mod bound. This remainder is always
      // smaller than bound, so most draws need no division.
      // 新版仅当乘积低半部落入偏差区间时重新抽样。
      for (;;) {
        // 乘前先扩宽，使高半部的候选下标和低半部的余数信息都保留下来。
        const uint128_t scaled = uint128_t{engine_()} * bound;
        // 截取低 64 位判断这次映射是否需要拒绝。
        const auto fraction = static_cast<uint64_t>(scaled);
        // 低位至少为上界时直接接受，否则用无符号回绕算出拒绝阈值。
        if (fraction >= bound || fraction >= (uint64_t{0} - bound) % bound) {
          // 接受后取乘积高半部，结果严格小于上界。
          return static_cast<uint64_t>(scaled >> 64);
        }
      }
    }
  }

 private:
  // 引擎属于本次调用，不与其他并发重建的链列表共享状态。
  std::mt19937_64 engine_;
};

// Both releases pair forward Fisher-Yates steps only when length squared
// fits in 64 bits. Returning length means all steps are sampled separately.
// 计算第一对交换的起点，以序列长度表示全程单步抽样。
constexpr uint64_t firstPairedIndex(uint64_t length) {
  // 不足两项无需交换，超过 32 位的长度则避开两步范围相乘的溢出风险。
  if (length < 2 || length > std::numeric_limits<uint32_t>::max()) return length;
  // Pairs end at the last element, leaving step 1 alone for even lengths.
  // 交换从下标一开始，偶数长度先单独处理一步才能把余下步骤配齐。
  return length % 2 == 0 ? 2 : 1;
}

// 依指定版本就地重排，重建相同链序还要求初始元素顺序一致。
template <Version V, typename T>
void permute(std::vector<T> &values, uint64_t seed) {
  // 交换不会增删元素，初始长度决定整轮的取样范围。
  const uint64_t length = values.size();
  // 空列表和单元素列表只有一种排列，无需初始化引擎。
  if (length < 2) return;

  // 从头播种一次，单步与成对阶段连续取数。
  Sampler<V> sampler(seed);
  // 两个阶段都在同一向量上交换，后一步能看到前一步的结果。
  auto exchange = [&](uint64_t index, uint64_t target) {
    // 目标允许等于当前下标，此时该元素留在原位。
    std::iter_swap(values.begin() + index, values.begin() + target);
  };

  // 先划定单步区间，防止后面的成对循环只剩一个位置。
  const auto paired = firstPairedIndex(length);
  // 从第二个元素开始逐个扩展已排列前缀，直到可以成对处理。
  for (uint64_t index = 1; index < paired; ++index) {
    // 在包含当前元素的前缀中等概率选一个交换位置。
    exchange(index, sampler.below(index + 1));
  }

  // For steps k and k+1, decode one draw in radix k+2. The quotient selects
  // the first partner and the remainder selects the second, in that order.
  // 每轮处理相邻两个下标，末轮的第二步恰好落在向量末尾。
  for (uint64_t k = paired; k < length; k += 2) {
    // 第二步可选择从零到 k 加一的全部位置。
    const auto radix = k + 2;
    // 一次抽取两步选择的组合编号，分别抽两次会改变后续引擎进度。
    const auto draw = sampler.below((k + 1) * radix);
    // 商落在零到 k 之间，先完成较短前缀的交换。
    exchange(k, draw / radix);
    // 余数用于扩展后的位置，必须在上一步修改过的向量上执行。
    exchange(k + 1, draw % radix);
  }
}

}  // namespace shuffle_detail

// 为兼容性检查和布局重放提供固定的 GCC 11 入口。
template <typename T>
void gcc11_shuffle(std::vector<T> &vec, uint64_t mt19937_64_seed) {
  // 用乘法采样重排调用方持有的向量。
  shuffle_detail::permute<shuffle_detail::Version::GCC11>(vec, mt19937_64_seed);
}

// 为旧布局保留独立于本机标准库的 GCC 10 入口。
template <typename T>
void gcc10_shuffle(std::vector<T> &vec, uint64_t mt19937_64_seed) {
  // 将同一个种子交给等宽分桶版本，避免混用新版取样规则。
  shuffle_detail::permute<shuffle_detail::Version::GCC10>(vec, mt19937_64_seed);
}

// 以本机构建使用的标准库生成排列，供兼容性比对或直接重放。
template <typename T>
void std_shuffle(std::vector<T> &vec, uint64_t mt19937_64_seed) {
  // 从给定种子新建引擎，使比较结果不受之前调用影响。
  std::mt19937_64 gen(mt19937_64_seed);
  // 交由标准库决定取样和交换的具体顺序。
  std::shuffle(vec.begin(), vec.end(), gen);
}

// 编译选项决定重排算法，调用方负责按原顺序准备完整的条带索引或分片链列表。
template <typename T>
void hf3fs_shuffle(std::vector<T> &vec, uint64_t mt19937_64_seed) {
#if defined(USE_STD_SHUFFLE)
  // 直接采用当前标准库的排列结果。
  std_shuffle(vec, mt19937_64_seed);
#elif defined(USE_GCC10_SHUFFLE)
  // 按旧版取样序列恢复链位置。
  gcc10_shuffle(vec, mt19937_64_seed);
#elif defined(USE_GCC11_SHUFFLE)
  // 按新版取样序列恢复链位置。
  gcc11_shuffle(vec, mt19937_64_seed);
#else
// 没有重放规则时阻止编译，不能静默保留原顺序。
#error "shuffle method not defined"
#endif
}

// 只验证给定长度和种子的组合，长度变化后须重新判断。
inline bool safe_shuffle_seed(uint32_t vec_len, uint64_t mt19937_64_seed) {
  // 用位置编号代替真实链标识，比较不依赖具体链表内容。
  std::vector<uint32_t> vec1(vec_len);
  // 连续且互异的编号能暴露任意两个位置的交换差异。
  std::iota(vec1.begin(), vec1.end(), 0);
  // 为新版模拟保留独立的原始顺序。
  std::vector<uint32_t> vec2 = vec1;
  // 旧版模拟也必须从未打乱的输入开始。
  std::vector<uint32_t> vec3 = vec1;
  // 在原地重排之前核对三份输入完全一致。
  assert(vec1 == vec2 && vec1 == vec3);

  // 先得到当前标准库在该种子下的参考结果。
  std_shuffle(vec1, mt19937_64_seed);
  // 独立重放新版算法，避免沿用参考排列的引擎进度。
  gcc11_shuffle(vec2, mt19937_64_seed);
  // 再用旧版生成同一组位置的排列。
  gcc10_shuffle(vec3, mt19937_64_seed);

// 按编译时的 libstdc++ 版本核对对应模拟实现。
#if defined(__GLIBCXX__) && defined(_GLIBCXX_RELEASE)
#if (_GLIBCXX_RELEASE >= 11)
  // 对 11 及以上版本，标准库与新版模拟不符时触发诊断。
  XLOGF_IF(DFATAL, vec1 != vec2, "vector length {}, shuffle seed {}", vec_len, mt19937_64_seed);
#elif (_GLIBCXX_RELEASE >= 10)
  // 对版本 10，标准库与旧版模拟不符时触发诊断。
  XLOGF_IF(DFATAL, vec1 != vec3, "vector length {}, shuffle seed {}", vec_len, mt19937_64_seed);
#else
// 更早版本没有对应的兼容性检查分支。
#error "g++ version < 10"
#endif
#else
// 无法识别所需的标准库版本宏时拒绝编译。
#error "not libcxx"
#endif

  // 只比较本机标准库和两种模拟实现的最终排列，不要求中间抽样过程相同。
  return vec1 == vec2 && vec1 == vec3;
}

// 文件布局传入完整条带宽度，纠删码布局传入数据片数与校验片数之和。
inline std::optional<uint64_t> find_safe_seed(uint32_t vec_len) {
  // 将尝试次数限制在一千次，避免分配请求无限寻找候选。
  for (size_t i = 0; i < 1000; i++) {
    // 每轮独立抽取 64 位候选，不排除零，也不对已试过的值去重。
    auto seed = folly::Random::rand64();
    // 只接受该长度下完整位置序列一致的候选。
    if (safe_shuffle_seed(vec_len, seed)) {
      // 返回首个匹配值，由调用方写入链范围或分片元数据。
      return seed;
    }
  }
  // probability should be very low
  // 耗尽候选时记录诊断，便于按出问题的长度排查。
  XLOGF(DFATAL, "can't find safe shuffle seed for vec size {}", vec_len);
  // 若诊断后继续执行，轮转分配器将空值转为 kBusy，均衡分配器选桶成功后遇此错误直接返回 kInvalidArg。
  // 纠删码编码在此失败则返回 kTxnWaitAndRetry，是否重试由上层决定。
  return std::nullopt;
}

}  // namespace hf3fs
