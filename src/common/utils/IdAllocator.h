#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fmt/core.h>
#include <folly/Likely.h>
#include <folly/Random.h>
#include <folly/Utility.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <random>
#include <string_view>
#include <utility>
#include <vector>

#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/String.h"

namespace hf3fs {

/**
 * Generate 64bits unique id range from 1 to uint64_t::max.
 *
 * The uniqueness of generated ids is guaranteed by transaction. IdAllocator can use multiple keys in FoundationDB to
 * avoid transaction conflict, strictly monotonically increasing isn't guaranteed when numShard > 1.
 */
// 同一组分片键须沿用相同分片数，事务策略决定读写失败后能否重新取号。
template <typename RetryStrategy>
class IdAllocator : folly::MoveOnly {
 public:
  // 借用调用方的引擎，用前缀隔离不同用途的计数器，分片数决定编号步长。
  IdAllocator(kv::IKVEngine &kvEngine, RetryStrategy strategy, String keyPrefix, uint8_t numShard)
      // 引擎需要活到所有使用它的分配和查询协程结束。
      : kvEngine_(kvEngine),
        // 保留策略副本，后续每次调用再交给独立的事务执行器。
        strategy_(strategy),
        // 接管前缀字符串，跨协程挂起点拼键时仍有有效存储。
        keyPrefix_(std::move(keyPrefix)),
        // 每个分片对应一个余数类，改变步长会改变已有计数到编号的映射。
        numShard_(numShard),
        // 第一次取号从打乱后的首个位置开始。
        shardIdx_(0),
        // 构造时填好轮询表，取号期间只读这份排列。
        shardList_() {
    // 零分片无法取模选键，构造时直接触发致命日志。
    XLOGF_IF(FATAL, numShard_ == 0, "Shared shouldn't be zero!!!");
    // 预留全部分片索引的位置，填表时无需逐次扩容。
    shardList_.reserve(numShard_);
    // 枚举从零到分片数减一的所有合法余数。
    for (uint8_t i = 0; i < numShard_; i++) {
      // 每个分片只放一次，一轮内依次访问不同的键。
      shardList_.push_back(i);
    }
    // 各实例独立打乱轮询顺序，降低多个服务同时从同一个键开始取号的概率。
    std::shuffle(shardList_.begin(), shardList_.end(), std::mt19937_64(folly::Random::rand64()));
  }

  // 提交确认后返回批号，InodeIdAllocator 校验其不超过 44 位后左移 12 位，逐个入队 4096 个 inode 号。
  CoTryTask<uint64_t> allocate() {
    // 本协程持有独立读写事务，取号提交与后续目录更新分开完成。
    auto txn = kvEngine_.createReadWriteTransaction();
    // 策略初始化失败直接返回，只有回调或提交失败才交给 onError 判断能否重试。
    auto result = co_await kv::WithTransaction<RetryStrategy>(strategy_).run(
        *txn,
        // 每次重试都重新选片，若上次提交实际已生效但确认丢失，那个批号就会跳过。
        [&](kv::IReadWriteTransaction &txn) -> CoTryTask<uint64_t> { co_return co_await allocateTxn(txn); });

    XLOGF_IF(ERR, result.hasError(), "Failed to allocate ID, error {}", result.error());
    // 本轮最终失败时，InodeIdAllocator::allocateFromDB 会另排补号任务，等候出队的请求仍受自身超时限制。
    co_return result;
  }

  // 下标是分片号，值是快照中的下一局部序号，查询期间其他事务仍可取号。
  CoTryTask<std::vector<uint64_t>> status() {
    // 同一轮查询的各分片共用一个只读事务。
    auto txn = kvEngine_.createReadonlyTransaction();
    // 只读执行器成功时直接返回，允许重试时重新读取整个向量。
    auto result = co_await kv::WithTransaction<RetryStrategy>(strategy_).run(
        *txn,
        // 每轮回调都从空向量开始，避免混入上次失败前的部分读数。
        [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::vector<uint64_t>> { co_return co_await statusTxn(txn); });

    XLOGF_IF(ERR, result.hasError(), "Failed to query status, error {}", result.error());
    // 将完整计数表或最终错误返回等待方。
    co_return result;
  }

 private:
  // 分配和状态查询共用同一种键编码，以便读取同一个计数器。
  std::string getShardKey(uint8_t shard) {
    // 致命检查仅拦截大于分片数的值，等于上界的情况由调用处的循环或取模排除。
    XLOGF_IF(FATAL, shard > numShard_, "{} > {}", shard, numShard_);
    // 前缀后拼接连字符和十进制分片号，轮询顺序不影响持久化键名。
    return fmt::format("{}-{}", keyPrefix_, shard);
  }

  // 把缺失的键解释为尚未分配，已存在的键则必须符合计数器编码。
  Result<uint64_t> unpackShardValue(uint8_t shard, std::optional<String> value) {
    // 零号分片从一开始以跳过编号零，其他分片仅靠余数就能产生非零编号。
    uint64_t minVal = shard == 0 ? 1 : 0;
    // 首次取号直接使用起点，查询未建键的分片也返回同一起点。
    uint64_t val = minVal;
    // 只有读到值才解码，空字符串与键不存在有不同含义。
    if (value.has_value()) {
      // 固定读取八字节，长度异常时不尝试截断或补零。
      if (UNLIKELY(value->size() != sizeof(uint64_t))) {
        XLOGF(CRITICAL,
              "Value of shard {} key {} has a unexpected length {} != 8.",
              shard,
              getShardKey(shard),
              value->size());
        // 将损坏上报，避免用初始计数覆盖旧值而重复发号。
        return makeError(StatusCode::kDataCorruption);
      }
      // KV 字符串无对齐保证，先按非对齐地址加载，再把小端计数转回主机序。
      val = folly::Endian::little64(folly::loadUnaligned<uint64_t>(value->data()));
      // 零号分片读到零会生成保留编号，其他分片允许从零开始。
      if (UNLIKELY(val < minVal)) {
        XLOGF(CRITICAL, "Value of shard {} key {} has a val {} < minVal {}.", shard, getShardKey(shard), val, minVal);
        // 拒绝继续使用低于起点的计数，事务回调将提前退出。
        return makeError(StatusCode::kDataCorruption);
      }
    }

    // 返回当前可分配的局部序号，递增由写事务单独完成。
    return val;
  }

  // 一次尝试只更新一个分片，返回值在外层提交成功前仍是候选编号。
  CoTryTask<uint64_t> allocateTxn(kv::IReadWriteTransaction &txn) {
    // 原子后增为并发尝试分配轮询位置，即使事务失败也不回退游标。
    auto shardIdx = shardIdx_++;
    // 对排列长度取模实现循环选片，实际分片号取自打乱后的表。
    auto shard = shardList_[shardIdx % shardList_.size()];
    // 在挂起前保存所选键，后续读和写必须针对同一个计数器。
    auto shardKey = getShardKey(shard);

    // load old value
    // 使用普通事务读，让并发修改同一计数器的冲突能在提交时被检测。
    auto getResult = co_await txn.get(shardKey);
    // 读失败与键缺失必须区分，前者交给事务策略处理。
    CO_RETURN_ON_ERROR(getResult);
    // 将可选值连同分片号交给解码器，以应用该片的起始计数。
    auto unpackResult = unpackShardValue(shard, getResult.value());
    // 解码失败立即退出，本轮不会写回任何新计数。
    CO_RETURN_ON_ERROR(unpackResult);
    // 保留递增前的值用于本次编号，写回的是下一次可取值。
    uint64_t val = unpackResult.value();

    // set new value
    // 按小端将后继序号编码成八字节，本层未检查无符号加法溢出。
    auto bytes = folly::bit_cast<std::array<char, 8>>(folly::Endian::little64(val + 1));
    // 字节数组在等待写入期间保持有效，写入事务后还需外层提交。
    auto setResult = co_await txn.set(shardKey, std::string_view(bytes.begin(), bytes.size()));
    // 写失败时不交付候选编号，执行器根据错误决定是否重跑。
    CO_RETURN_ON_ERROR(setResult);

    XLOGF(DBG, "IdAllocator allocate from shard {}, val {}, id {}\n", shard, val, val * numShard_ + shard);

    // 未溢出时商是局部计数、余数是分片号，跨片发号无需按数值排序。
    co_return (val * numShard_) + shard;
  }

  // 在一次只读尝试内收集所有分片的计数，不预占编号。
  CoTryTask<std::vector<uint64_t>> statusTxn(kv::IReadOnlyTransaction &txn) {
    // 局部向量只保留本轮成功解码的结果。
    std::vector<uint64_t> vec;
    // 按自然编号遍历而非打乱的取号顺序，使下标对应实际分片。
    for (uint8_t shard = 0; shard < numShard_; shard++) {
      // 用分配时的前缀规则定位该片的持久化计数。
      auto shardKey = getShardKey(shard);
      // 快照读只观察计数，不为该键添加普通读冲突范围。
      auto getResult = co_await txn.snapshotGet(shardKey);
      // 任一读取失败即放弃已收集的部分结果。
      CO_RETURN_ON_ERROR(getResult);
      // 复用取号时的缺键起点和数据损坏检查。
      auto unpackResult = unpackShardValue(shard, getResult.value());
      // 损坏的值不能冒充尚未使用的分片。
      CO_RETURN_ON_ERROR(unpackResult);
      // 向量存放局部序号，调用者不能把它直接当作全局编号。
      vec.push_back(unpackResult.value());
    }

    // 全部分片读完才把向量交给只读执行器。
    co_return vec;
  }

  // 引擎引用不延长对象寿命，InodeIdAllocator 另持有引擎的共享指针。
  kv::IKVEngine &kvEngine_;
  // 每次创建 WithTransaction 时复制此策略，重试状态随各自调用维护。
  RetryStrategy strategy_;
  // 同一前缀下的所有分片共同组成一个编号空间。
  String keyPrefix_;
  // 分片数同时用于建表和编码，元数据的 inode 批号分配器传入 32。
  uint8_t numShard_;
  // 原子游标只协调实例内的选片次序，跨实例的计数冲突由事务处理。
  std::atomic<size_t> shardIdx_;
  // 保存构造时随机确定的分片顺序，查询状态不依赖它。
  std::vector<uint8_t> shardList_;
};

}  // namespace hf3fs
