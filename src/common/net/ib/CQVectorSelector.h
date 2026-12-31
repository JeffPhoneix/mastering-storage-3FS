#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

namespace hf3fs::net {

// 套接字可固定选零、轮询、固定用设备打开时的随机选择，或继承设备策略。
enum class CQVectorStrategy { ZERO, ROUND_ROBIN, PROCESS_RANDOM, INHERIT };

// One selector per process-wide IBDevice, shared by all ports and client/server
// pools. The caller supplies a random starting vector once when opening the device.
// ROUND_ROBIN and PROCESS_RANDOM choose among the candidate vectors; ZERO always
// selects vector 0.
// 同一设备各端口创建收发共用的完成队列时，共享候选表和轮询进度。
class CQVectorSelector {
 public:
  // Candidate vectors for ROUND_ROBIN and PROCESS_RANDOM, sorted and deduplicated.
  // A non-empty `configured` list takes precedence over skipZero; otherwise all vectors,
  // or 1..n-1 with skipZero (vector 0 when the device has only one). Returns empty when numVectors is
  // invalid or `configured` names a vector the device does not have.
  // 设备打开时按硬件向量总数和配置生成候选表，有可用端口却得到空表会使初始化失败。
  static std::vector<int> candidates(int numVectors, bool skipZero, const std::vector<uint32_t> &configured = {}) {
    // 先保留空表作为无可用向量的返回值。
    std::vector<int> result;
    // 硬件未提供正数个向量时，连编号零也不可用。
    if (numVectors <= 0) {
      // 不进入后续无符号比较，以免负数被当成很大的上界。
      return result;
    }
    // 只要显式列出编号就以列表为准，允许在跳零配置下指定零。
    if (!configured.empty()) {
      // 逐个检查配置编号是否落在当前设备的范围内。
      for (auto vector : configured) {
        // 编号从零起算，等于硬件向量数也已越界。
        if (vector >= static_cast<uint32_t>(numVectors)) {
          // 任一项非法就舍弃整表，避免悄悄只使用合法子集。
          return {};
        }
        // 范围校验后再转为创建完成队列所需的有符号编号。
        result.push_back(static_cast<int>(vector));
      }
      // 排序让相同编号相邻，并确定轮询的遍历顺序。
      std::sort(result.begin(), result.end());
      // 删除重复编号，避免重复配置使某个向量获得更多轮次。
      result.erase(std::unique(result.begin(), result.end()), result.end());
      // 显式配置通过校验后无需再按硬件范围补充编号。
      return result;
    }
    // 自动枚举时仅在还有其他向量可选的情况下跳过零。
    for (int vector = skipZero && numVectors > 1 ? 1 : 0; vector < numVectors; ++vector) {
      // 每个可用编号占一个候选位置。
      result.push_back(vector);
    }
    // 返回按硬件编号递增的默认候选表。
    return result;
  }

  // 接管调用方已校验的向量表，同一个随机数同时确定固定选择和轮询起点。
  CQVectorSelector(int numVectors, std::vector<int> candidates, uint32_t randomStart)
      // 保留设备报告的总数，固定选零时也要检查设备是否提供向量。
      : numVectors_(numVectors),
        // 将候选表移入选择器，供设备生命周期内的后续建连复用。
        candidates_(std::move(candidates)),
        // 随机数映射到表内下标，空表用零占位以免对零取余。
        randomIndex_(candidates_.empty() ? 0 : randomStart % candidates_.size()),
        // 首次轮询从随机位置取号，后续新队列继续推进。
        next_(randomIndex_) {}

  // 未指定列表时可只传设备容量、随机数和是否跳过零。
  CQVectorSelector(int numVectors, uint32_t randomStart, bool skipZero = false)
      // 复用默认枚举规则，让单向量设备仍可选中零。
      : CQVectorSelector(numVectors, candidates(numVectors, skipZero), randomStart) {}

  // Device/config validation normally rejects these inputs before CQ creation.
  // Keep failures explicit so no invalid vector is ever passed to libibverbs.
  // qpCreate 传入套接字策略，设备提供继承值，空结果会在创建完成队列前终止建连。
  std::optional<int> select(CQVectorStrategy strategy,
                            CQVectorStrategy globalStrategy = CQVectorStrategy::ROUND_ROBIN) const {
    // 仅套接字未指定具体策略时才读取设备策略。
    if (strategy == CQVectorStrategy::INHERIT) {
      // 只替换一次，设备策略若仍为继承则交给下方分支拒绝。
      strategy = globalStrategy;
    }
    // 先检查硬件容量，所有策略都依赖至少一个向量。
    if (numVectors_ <= 0) {
      // 用空值表示选择失败，保留零作为合法编号。
      return std::nullopt;
    }
    // 按最终策略决定是否访问候选表及推进共享计数。
    switch (strategy) {
      // 固定零策略独立于跳零配置和显式候选范围。
      case CQVectorStrategy::ZERO:
        // 直接使用硬件的首个向量，不消耗轮询次数。
        return 0;
      // 每次创建队列都从设备共享的轮询序列取一个位置。
      case CQVectorStrategy::ROUND_ROBIN:
        // 空表无法计算轮询下标。
        if (candidates_.empty()) {
          // 取号前退出，失败不会推进计数。
          return std::nullopt;
        }
        // 原子递增返回旧序号，取余后查不可变表，无需借计数器同步其他数据。
        return candidates_[next_.fetch_add(1, std::memory_order_relaxed) % candidates_.size()];
      // 同一选择器的所有此类请求复用打开设备时选定的位置。
      case CQVectorStrategy::PROCESS_RANDOM:
        // 空表时构造阶段留下的零下标不可解引用。
        if (candidates_.empty()) {
          // 没有随机候选就报告失败，不能擅自改选零。
          return std::nullopt;
        }
        // 按固定下标取真实向量号，不受轮询进度影响。
        return candidates_[randomIndex_];
      // 继承后仍无具体策略，无法决定向量。
      case CQVectorStrategy::INHERIT:
        // 将无效的继承配置交给建连方处理。
        return std::nullopt;
    }
    // 未识别的枚举值同样不传给底层建队列接口。
    return std::nullopt;
  }

  // The vector PROCESS_RANDOM selects; also where ROUND_ROBIN starts. -1 without candidates.
  // 设备初始化日志读取固定向量号，空表用负数标识以区别合法的零。
  int processRandomVector() const { return candidates_.empty() ? -1 : candidates_[randomIndex_]; }

  // 只读借出实际候选列表，供设备记录配置生效后的编号。
  const std::vector<int> &candidateVectors() const { return candidates_; }

 private:
  // 硬件向量总数可能大于筛选后候选表的长度。
  const int numVectors_;
  // 下标表示轮询位置，表项才是传给 ibv_create_cq 的向量编号。
  const std::vector<int> candidates_;
  // 固定随机下标在设备打开后不再变化。
  const size_t randomIndex_;
  // 各端口并发创建队列时只共享这一可变序号，取号无需给整张表加锁。
  mutable std::atomic<uint64_t> next_;
};

}  // namespace hf3fs::net
