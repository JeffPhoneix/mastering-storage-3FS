#pragma once

#include <algorithm>
#include <cstdint>
#include <folly/experimental/coro/Sleep.h>
#include <optional>
#include <vector>

#include "common/utils/Coroutine.h"
#include "common/utils/TokenBucketRateLimiter.h"

namespace hf3fs {

// Per-NIC (RDMA device) bandwidth limiter built on a continuously-refilling token bucket.
//
// Each NIC owns an independent TokenBucketRateLimiter plus its cached physical line rate
// (bytes/sec). The caller passes a fraction (ratio) of the line rate as the fill rate, so a
// single config value adapts to NICs of different speeds (25/200/400Gbps). Tokens refill
// continuously, so throttled traffic converges to a smooth rate instead of a per-second
// sawtooth; `burstSeconds` controls the tolerated instantaneous burst (bucket capacity =
// rate * burstSeconds).
//
// Two enforcement policies are provided on top of the same per-NIC bucket:
//   - tryAcquire(): reject policy. Returns false when the request does not fit within the
//     burst tolerance; the caller is expected to refuse the request (e.g. kRequestRefused).
//   - acquire():    block policy. Sleeps just long enough for the bucket to admit the
//     request, then returns. Used to apply backpressure when rejecting is not an option.
//
// A ratio <= 0 means "unlimited" and both calls admit immediately. NICs are indexed
// directly by their IB device id into a flat vector. Device ids may be sparse, so init()
// sizes the vector to (max device id + 1); any id outside that range or with an unknown
// line rate is treated as fail-open (not throttled).
// 在单个限流器实例内按网卡独立记账，存储读响应与 RDMA 传输控制各自初始化自己的实例。
class NicBandwidthLimiter {
 public:
  // 初始化时传入设备编号和已换算的物理带宽，后续请求只需携带编号。
  struct DeviceRate {
    // 使用 IB 设备的原始编号作为下标，编号零也是有效槽位。
    uint8_t deviceId{};
    // 调用方将链路速率换算为每秒字节数，无法探测时填零以跳过限流。
    uint64_t lineRateBytesPerSec{};  // 0 if unknown -> that NIC is not throttled.
  };

  // Register per-NIC state and cache each NIC's line rate. Safe to call once before any
  // tryAcquire()/acquire().
  // 在并发请求开始前一次性建立设备表，重新初始化会替换已有桶及其预留记录。
  void init(const std::vector<DeviceRate> &devices) {
    // 空设备列表保持零槽位，所有编号都走越界放行路径。
    uint32_t numSlots = 0;
    // 第一遍遍历只确定容纳最大设备编号需要的空间。
    for (const auto &d : devices) {
      // 先扩宽编号再加一，使最大八位编号也能得到正确的槽位数。
      numSlots = std::max<uint32_t>(numSlots, static_cast<uint32_t>(d.deviceId) + 1);
    }
    // 为每个可能的下标创建独立空桶，编号空洞的速率保持为零。
    devices_ = std::vector<Nic>(numSlots);
    // 第二遍只填写实际发现的设备，设备枚举顺序不影响下标。
    for (const auto &d : devices) {
      // 缓存物理线速，限流比例留到每次申请时再计算。
      devices_[d.deviceId].lineRateBytesPerSec = d.lineRateBytesPerSec;
    }
  }

  // Reject policy: try to charge `bytes` against (ratio x line rate) with `burstSeconds` of
  // burst tolerance. Returns true if admitted (or throttling is disabled / device unknown /
  // line rate unknown), false if it would exceed the burst tolerance. `ratio` is read on
  // every call so it can be hot-updated.
  // 批量读在磁盘提交前按准备成功的 RDMA 拉取和写回项汇总 dataLength，内联响应不计入。
  bool tryAcquire(uint8_t deviceId, uint64_t bytes, double ratio, double burstSeconds) {
    // 根据本次传入的线速比例求每秒可用字节数，突发秒数另交给桶判断。
    auto rate = rateFor(deviceId, bytes, ratio);
    // 没有适用的速率时跳过桶操作，避免访问无效设备下标。
    if (!rate) {
      // 直接允许调用方继续处理，未消耗任何网卡额度。
      return true;  // fail open
    }
    // 超出突发窗口时本次不扣费，StorageOperator::batchRead 以 kBandwidthThrottled 拒绝整批。
    return devices_[deviceId].bucket.tryConsume(bytes, *rate, burstSeconds) ==
           TokenBucketRateLimiter::Outcome::kAdmitted;
  }

  // Block policy: reserve `bytes` against (ratio x line rate) and sleep just long enough for
  // the bucket to admit it. A request larger than the bucket is admitted after a bounded
  // wait, so it can never deadlock.
  // RDMA 反向申请走本地限流时没有显式期限，先等设备带宽，再等并发信号量。
  CoTask<void> acquire(uint8_t deviceId, uint64_t bytes, double ratio, double burstSeconds) {
    // 使用这次申请的比例计算速率，等待期间不会按新配置重新计费。
    auto rate = rateFor(deviceId, bytes, ratio);
    // 未启用限流或无法确定设备线速时无需预留。
    if (!rate) {
      // 直接结束协程，让调用方进入下一道准入检查。
      co_return;  // fail open
    }
    // 一次性推进桶的虚拟时间，返回值只表示这笔预留还需等待多久。
    auto wait = devices_[deviceId].bucket.reserve(bytes, *rate, burstSeconds);
    // 突发额度足够时等待为零，省去定时器挂起。
    if (wait > Duration::zero()) {
      // 休眠恢复后即可使用已预留额度，期间发生取消时这里没有退款步骤。
      co_await folly::coro::sleep(wait);
    }
  }

  // Bounded block policy. Returns false without charging when the required bandwidth wait
  // exceeds maxWait.
  // RDMA 主动读走本地限流时用剩余期限限制预计等待，实际恢复时可能已经超时。
  CoTask<bool> acquireFor(uint8_t deviceId, uint64_t bytes, double ratio, double burstSeconds, Duration maxWait) {
    // 以当前设备线速和本次比例核算字节速率。
    auto rate = rateFor(deviceId, bytes, ratio);
    // 不需要限流时也按成功处理，调用方仍需自行检查并发额度。
    if (!rate) {
      // 无需等待或扣费，保留时间预算给后续步骤。
      co_return true;  // fail open
    }
    // 由桶在提交预留前比较预计等待与上限，超限时不推进该桶。
    auto wait = devices_[deviceId].bucket.reserveWithin(bytes, *rate, burstSeconds, maxWait);
    // 空结果代表没有取得预留，与成功取得零等待的预留不同。
    if (!wait) {
      // RDMA 传输控制据此返回请求过期错误，不再等待并发信号量。
      co_return false;
    }
    // 仅已获预留且需延迟放行的请求才挂起。
    if (*wait > Duration::zero()) {
      // 按预留值等待，定时器恢复的实际耗时由调用方从剩余超时中扣除。
      co_await folly::coro::sleep(*wait);
    }
    // 调用方用剩余时间等并发名额，即使这一步超时也不撤销已取得的带宽预留。
    co_return true;
  }

 private:
  // 每个设备槽把共享的计费状态和初始化时探测的物理线速放在一起。
  struct Nic {
    // 同一实例中相同设备的各次申请都竞争此桶的虚拟时间。
    TokenBucketRateLimiter bucket;
    // 单位为字节每秒，零同时表示设备空洞或线速未知。
    uint64_t lineRateBytesPerSec{};
  };

  // Returns the per-second fill rate for this request, or std::nullopt if throttling does
  // not apply (disabled ratio, zero bytes, out-of-range id, or unknown line rate).
  // 将请求参数转换为桶使用的整数速率，空结果指示上层绕过限流。
  std::optional<uint64_t> rateFor(uint8_t deviceId, uint64_t bytes, double ratio) const {
    // 非正比例关闭限流，空传输无需计费，越界编号不能访问设备表。
    if (ratio <= 0.0 || bytes == 0 || deviceId >= devices_.size()) {
      // 三种情形都返回空值，三种准入接口均据此直接放行。
      return std::nullopt;
    }
    // 下标合法后读取缓存值，仍需检查稀疏编号留下的空槽。
    auto lineRate = devices_[deviceId].lineRateBytesPerSec;
    // 线速为零时无法按比例计算可用带宽。
    if (lineRate == 0) {
      // 未知带宽不阻断传输，也不修改桶状态。
      return std::nullopt;
    }
    // 乘积不足一字节每秒时仍返回有值的零速率，桶按零成本计算，但仍会检查已有欠额。
    return static_cast<uint64_t>(static_cast<double>(lineRate) * ratio);
  }

  // 设备表在初始化后按编号直接访问，计费时只更新对应桶内的原子状态。
  std::vector<Nic> devices_;
};

}  // namespace hf3fs
