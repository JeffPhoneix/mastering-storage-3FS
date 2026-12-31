#pragma once

#include <algorithm>
#include <atomic>
#include <concepts>
#include <cstdint>
#include <limits>
#include <optional>

#include "common/utils/Duration.h"

namespace hf3fs {

// A lock-free, continuously-refilling token-bucket rate limiter (GCRA / virtual-time form).
//
// Unlike a fixed per-second window, tokens are replenished continuously at `rate`
// bytes/sec, so admitted traffic converges to a smooth constant rate instead of a sawtooth
// that spikes at every window boundary. A `burstSeconds` parameter controls how much
// instantaneous burst is tolerated: the effective bucket capacity is `rate * burstSeconds`
// bytes. Smaller burstSeconds -> smoother output; larger -> burstier but more forgiving.
//
// Implementation: a single atomic holds the "theoretical arrival time" (TAT) in nanoseconds
// on the steady clock. Admitting `cost = bytes` advances the TAT by `cost / rate` seconds.
// A request is within budget as long as the resulting TAT does not run ahead of now by more
// than the burst tolerance. State fits in one 64-bit atomic and is updated with a CAS, so
// the limiter is lock-free and shared across the disk-/NIC-/RDMA-level limiters.
// 用一个原子时间点表示已预支的额度，网卡按字节计费，磁盘也可按操作次数计费。
class TokenBucketRateLimiter {
 public:
  // 即时准入只报告本次能否扣费，不为被拒请求排队。
  enum class Outcome {
    // 扣费已生效，调用者可以立即继续。
    kAdmitted,   // cost charged within the burst tolerance
    // 本次申请未改变桶状态，是否重试由上层决定。
    kExhausted,  // cost would exceed the burst tolerance (nothing charged)
  };

  // Reject policy: charge `bytes` against `rate` (bytes/sec) with `burstSeconds` of burst
  // tolerance. Returns kAdmitted (and advances the bucket) if the request fits now, else
  // kExhausted without charging. rate == 0 / bytes == 0 should be handled by the caller.
  // 按每秒字节数和允许突发的秒数检查当前请求，网卡读限流用它决定是否拒绝整批传输。
  Outcome tryConsume(uint64_t bytes, uint64_t rate, double burstSeconds) {
    // 整次申请沿用同一时刻，即使原子更新发生竞争也不延后判断基准。
    uint64_t now = nowNanos();
    // 将传输字节数折算为按指定速率发送所占的纳秒数。
    uint64_t cost = costNanos(bytes, rate);
    // 突发窗口至少能容纳这一笔，避免大请求在空桶上仍被拒绝。
    uint64_t burst = burstNanos(burstSeconds, cost);
    // 条件写入失败后重新读取其他申请已经占用的额度。
    while (true) {
      // 只需原子地读写虚拟时间，不借它发布其他请求的数据。
      uint64_t tat = tat_.load(std::memory_order_relaxed);
      // 先前的欠额若已消退就从现在算起，空闲时间不会无限累积成额度。
      uint64_t base = std::max(tat, now);
      // 在已有预留之后追加本次成本，暂不修改共享状态。
      uint64_t newTat = base + cost;
      // Within tolerance iff the new TAT does not run ahead of now by more than burst.
      // 只有超过窗口才拒绝，恰好到达边界仍可尝试扣费。
      if (newTat > now + burst) {
        // 在原子写入前退出，失败的尝试不会给下次请求增加欠额。
        return Outcome::kExhausted;
      }
      // 仅当读到的时间仍有效时才提交，竞争失败或弱比较交换伪失败都回到循环。
      if (tat_.compare_exchange_weak(tat, newTat, std::memory_order_relaxed)) {
        // 此时扣费已对同桶的后续申请生效，调用方无需等待。
        return Outcome::kAdmitted;
      }
    }
  }

  // Block policy: unconditionally reserve `bytes` on the bucket and return how long the
  // caller must sleep before the reservation is honored (0 if immediately admissible). The
  // reservation is always made, so after sleeping the caller may proceed without retrying.
  // A single request larger than the bucket is still admitted after a bounded wait, so it
  // can never deadlock.
  // 无条件排入虚拟时间序列，调用方按返回时长休眠后即可通行。
  Duration reserve(uint64_t bytes, uint64_t rate, double burstSeconds) {
    // 以预留开始时的时钟读数计算本次等待。
    uint64_t now = nowNanos();
    // 按传输速率把字节数换成需要追加的时间。
    uint64_t cost = costNanos(bytes, rate);
    // 即使请求超过常规桶容量，也至少允许一次完整请求的突发。
    uint64_t burst = burstNanos(burstSeconds, cost);
    // 并发预留可能改变排队位置，只有成功写入者才能确定自己的等待值。
    while (true) {
      // 读取当前队尾，前面已成功预留的请求可能尚未结束休眠。
      uint64_t tat = tat_.load(std::memory_order_relaxed);
      // 队尾已过期时从当前时刻算起，否则接在已有欠额之后。
      uint64_t base = std::max(tat, now);
      // 把本次成本加入候选队尾，暂不判断是否需要等待。
      uint64_t newTat = base + cost;
      // 先原子确定顺序再计算等待，其他申请会立即看到这笔尚未放行的预留。
      if (tat_.compare_exchange_weak(tat, newTat, std::memory_order_relaxed)) {
        // Allowed at time (newTat - burst); wait until then.
        // 从新队尾减去可提前使用的突发窗口，下限取零以免无符号减法下溢。
        uint64_t allowAt = newTat > burst ? newTat - burst : 0;
        // 最早放行时刻尚未到达时返回差值，否则返回已获准的零等待。
        return allowAt > now ? Duration{std::chrono::nanoseconds(allowAt - now)} : Duration::zero();
      }
    }
  }

  // Bounded-wait policy: admit and charge iff the required wait does not exceed `maxWait`.
  // Returns the wait duration on admission (zero = immediately admissible), or std::nullopt
  // on rejection, in which case nothing is charged -- so rejected retries do not degrade
  // the bucket state. As with reserve(), burst tolerance is at least `cost`, so a single
  // request larger than the bucket is still admissible after a bounded wait.
  // UserQosLimiter::reserveOn 分别按字节数和操作次数预留，两桶都成功时只等较长的一段。
  std::optional<Duration> reserveWithin(uint64_t units, auto rate, double burstSeconds, Duration maxWait) {
    // 复用静态算法，实例只提供自身时钟读数、桶快照和更新方式。
    return reserveWithin(units,
                         rate,
                         burstSeconds,
                         maxWait,
                         // 传入单调时钟纳秒值作为整轮竞争的等待基准。
                         nowNanos(),
                         // 以本桶当前虚拟时间作为第一次条件更新的期望值。
                         tat_.load(std::memory_order_relaxed),
                         // 期望值按引用传递，比较失败时由原子操作回填实际队尾。
                         [&](uint64_t &tat, uint64_t newTat) {
                           // 只提交当前桶的计费结果，无需为其他内存访问建立同步顺序。
                           return tat_.compare_exchange_weak(tat, newTat, std::memory_order_relaxed);
                         });
  }

  // Also used with an aligned Linux interprocess CAS and a shared monotonic clock.
  // now 和 tat 须取自同一时钟域，节点共享 RDMA 桶用主机单调时钟和端口共享内存中的队尾。
  static std::optional<Duration> reserveWithin(uint64_t units,
                                               auto rate,
                                               double burstSeconds,
                                               Duration maxWait,
                                               uint64_t now,
                                               uint64_t tat,
                                               auto compareExchange) {
    // 按速率类型选择整数或浮点换算，允许低于每秒一次的操作配额。
    uint64_t cost = costNanos(units, rate);
    // 将突发秒数换成可抵扣的纳秒数，最低抵扣量为本次成本。
    uint64_t burst = burstNanos(burstSeconds, cost);
    // 非正等待上限只允许立即放行，正值按 Duration 的纳秒计数比较。
    uint64_t maxWaitNanos = maxWait > Duration::zero() ? static_cast<uint64_t>(maxWait.count()) : 0;
    // 竞争失败只更新队尾，不重新采样 now，因此返回的等待时长不会扣除循环本身的耗时。
    while (true) {
      // 取当前时刻与队尾的较大值，消除已经随时间偿清的欠额。
      uint64_t base = std::max(tat, now);
      // 加法前检查剩余表示范围，防止时间回绕使巨额申请看似可立即放行。
      if (cost > std::numeric_limits<uint64_t>::max() - base) {
        // 无法表示新队尾时拒绝，尚未调用写入回调。
        return std::nullopt;
      }
      // 得到包含本次成本的候选队尾，仍需通过等待上限检查。
      uint64_t newTat = base + cost;
      // Allowed at time (newTat - burst); reject without charging if that exceeds maxWait.
      // 只等待超出突发窗口的部分，先比较再相减以避免负值回绕。
      uint64_t wait = newTat - now > burst ? newTat - now - burst : 0;
      // 恰好等于允许等待时长仍可预留，超过才拒绝。
      if (wait > maxWaitNanos) {
        // 拒绝只保证本桶本次未扣费，不会撤销调用者在其他维度已取得的预留。
        return std::nullopt;
      }
      // 比较交换成功才占有该位置，失败时回调须把最新队尾写回 tat。
      if (compareExchange(tat, newTat)) {
        // 返回有值的等待时长，零也表示已经成功计费。
        return Duration{std::chrono::nanoseconds(wait)};
      }
    }
  }

  // Charge policy: unconditionally charge `bytes` against the bucket without ever waiting
  // or rejecting. Used for high-priority traffic that shares a budget with lower classes:
  // charging makes the lower classes see only the leftover capacity. The accumulated debt
  // (how far TAT may run ahead of now) is clamped to `maxDebtSeconds`, so once the
  // high-priority burst quiets down, lower classes recover within that bound instead of
  // paying back an unbounded backlog.
  // 给无需排队的高优先级流量记账，使共用该桶的后续请求看到已占用的额度。
  void forceCharge(uint64_t bytes, uint64_t rate, double maxDebtSeconds) {
    // 没有配置速率或本次没有用量时无须产生欠额。
    if (rate == 0 || bytes == 0) {
      // 保持原有队尾，避免空申请干预计费。
      return;
    }
    // 以本次采样时刻确定允许欠到的最晚时间。
    uint64_t now = nowNanos();
    // 磁盘限流也用此路径按操作次数和每秒操作数计算成本。
    uint64_t cost = costNanos(bytes, rate);
    // 将允许积欠的秒数换为纳秒，负值按零处理。
    uint64_t maxDebt = static_cast<uint64_t>(std::max(0.0, maxDebtSeconds) * kNanosPerSec);
    // 与普通预留竞争同一队尾，冲突后重新计算还能追加多少欠额。
    while (true) {
      // 读取已有欠额，普通预留可能已让队尾超过本路径的上限。
      uint64_t tat = tat_.load(std::memory_order_relaxed);
      // 追加成本后按最大欠额截断，限制高优先级流量给后续请求带来的等待。
      uint64_t newTat = std::min(std::max(tat, now) + cost, now + maxDebt);
      // 若截断后的时间未前移，保留原队尾以免抹掉其他请求的预留。
      if (newTat <= tat) {
        // 达到上限后不再追加欠额，高优先级调用方仍可直接继续。
        return;  // already at the debt cap; nothing more to charge.
      }
      // 仅在快照仍有效时提交，防止覆盖并发申请已计入的成本。
      if (tat_.compare_exchange_weak(tat, newTat, std::memory_order_relaxed)) {
        // 记账完成即可返回，无需等到虚拟时间追平。
        return;
      }
    }
  }

  // 供磁盘限流清理空闲项时检查指定时刻是否仍有欠额。
  bool idleAt(RelativeTime now) const {
    // 队尾不晚于采样时刻即已补满，仅读取快照，不保证之后没有新申请。
    return tat_.load(std::memory_order_relaxed) <= static_cast<uint64_t>(now.count());
  }

 private:
  // 使用单调时钟的纳秒计数，让队尾与等待时长采用同一单位。
  static uint64_t nowNanos() { return static_cast<uint64_t>(RelativeTime::now().count()); }

  // Time (ns) that `bytes` occupy on the wire at `rate` bytes/sec.
  // 整数速率按用量除以每秒速率折算时间，结果舍去不足一纳秒的部分。
  static uint64_t costNanos(uint64_t bytes, uint64_t rate) {
    // 先扩宽到一百二十八位再乘纳秒换算系数，零速率直接按零成本计算。
    const auto cost = rate == 0 ? 0 : (static_cast<__uint128_t>(bytes) * kNanosPerSec) / rate;
    // 将商限制在虚拟时间的表示范围内再缩窄，避免高位被直接截掉。
    return static_cast<uint64_t>(std::min<__uint128_t>(cost, std::numeric_limits<uint64_t>::max()));
  }

  // Fractional rates such as 0.5 IO/s still charge in nanoseconds. A cost beyond the
  // virtual clock's range saturates so reserveWithin rejects it before adding it to TAT.
  // 浮点速率保留每秒不足一次的配额，避免先转整数导致成本归零。
  static uint64_t costNanos(uint64_t units, std::floating_point auto rate) {
    // 以扩展精度计算用量对应的纳秒数，非正速率按零成本处理。
    const long double cost = rate > 0 ? static_cast<long double>(units) * kNanosPerSec / rate : 0;
    // 取队尾使用的无符号整数上界作为饱和值。
    constexpr auto max = std::numeric_limits<uint64_t>::max();
    // 超出范围先饱和，范围内再舍去小数纳秒。
    return cost >= max ? max : static_cast<uint64_t>(cost);
  }

  // Burst tolerance (ns). At least `cost` so a single request is never rejected forever.
  // 将突发容忍度统一换算为允许队尾领先当前时刻的纳秒数。
  static uint64_t burstNanos(double burstSeconds, uint64_t cost) {
    // 负的突发秒数按零处理，转换后只保留整纳秒。
    auto burst = static_cast<uint64_t>(std::max(0.0, burstSeconds) * kNanosPerSec);
    // 即使配置窗口为零，空闲桶仍允许一笔请求立即通过，后续申请会看到其成本。
    return std::max(burst, cost);
  }

  // 每秒对应的纳秒数同时用于换算请求成本、突发窗口和欠额上限。
  static constexpr uint64_t kNanosPerSec = 1'000'000'000ull;

  // Theoretical arrival time (ns, steady clock). 0 means "idle / fully replenished".
  // 唯一共享计费状态，初始为零表示无欠额，经过时间自然抵消预留，无需定时补充。
  std::atomic<uint64_t> tat_{0};
};

}  // namespace hf3fs
