#pragma once

#include <algorithm>
#include <folly/Random.h>

#include "common/utils/Duration.h"

namespace hf3fs::client::detail {

// 冷却只限制自动刷新何时再问从节点，期间仍可向主节点刷新，整轮失败的调度退避另行计算。
// How long a failed follower attempt keeps auto refreshes away from followers (see
// MgmtdClient::Impl::refreshViaFollower). The point is that a failure costs little time and no
// longer: a fixed long cooldown moves every client that met a short disturbance (a failover, a
// primary refusing a round under load) back to the primary for that long, right when the primary is
// loaded. The value is therefore derived from what the failure cost, with a cap a failure that is
// not a broken world cannot exceed (MgmtdClientCooldown below), and jittered so that clients that
// failed together do not come back together.

// C_cap, the longest cooldown one failed attempt can start when the world is not broken (the
// fallback to the primary worked): the timeout of one attempt, but at least an auto refresh
// interval and at most 5 minutes. With the planned values (10s interval, 22s relay timeout) it
// is 22s, i.e. one attempt, instead of the 5 minutes a fixed cooldown moved a client away.
// 用自动刷新间隔和单次从节点请求超时计算按耗时退避时的基准上限。
inline Duration relayCooldownCap(Duration shortBase, Duration legTimeout) {
  // 先把超时限制到五分钟，再取与刷新间隔的较大值，因此间隔超过五分钟时以间隔为准。
  return std::max(shortBase, std::min(5_min, legTimeout));
}

// +-ratio, uniformly: the cooldown values of the clients that failed together are spread out.
// 在已选定的基准时长两侧随机浮动，分散同一轮从节点故障后的重试时间。
inline Duration relayJitter(Duration value, double ratio) {
  // 时长或抖动比例非正时原样返回，不消耗随机数。
  if (value <= Duration::zero() || ratio <= 0.0) return value;
  // 把均匀随机数映射为以一为中心的倍率，默认比例 0.2 使时长上下浮动约两成。
  return value * (1.0 - ratio + 2.0 * ratio * folly::Random::randDouble01());
}

// The world is broken (the fallback to the primary failed too) or the attempt was cheap (a quick
// refusal costs about nothing): wait one auto refresh interval, then try a follower again.
// 从节点尝试失败且回退主节点也失败时，调用方用短冷却替换先前估算的代价。
inline Duration relayShortCooldown(Duration shortBase, double jitterRatio) {
  // 只对一个自动刷新间隔加抖动，截止时间由调用方从从节点尝试结束时算起。
  return relayJitter(shortBase, jitterRatio);
}

// The attempt was slow but the primary answered: wait 30 times what the attempt took, at least one
// auto refresh interval and at most relayCooldownCap(). Below the cap a slow refusal therefore costs
// about 3% of the time (took / (took + 30 * took)). At the cap it costs more: an attempt that runs
// into the relay timeout waits only that timeout again, so a follower that keeps timing out takes
// about half of the time, which is the price of coming back to followers within one timeout instead
// of minutes. Evaluated as max(shortBase, min(30 * took, cap)) so that the order is defined even
// when a test sets cap below shortBase.
// 从节点请求出错或超时时预估冷却，回退主节点成功且主节点代次未变时才沿用该值。
inline Duration relayCostCooldown(Duration took, Duration shortBase, Duration cap, double jitterRatio) {
  // 只将从节点耗时放大三十倍，先限上界再保底一个刷新间隔，最后的抖动可越过这两个界限。
  return relayJitter(std::max(shortBase, std::min(took * 30, cap)), jitterRatio);
}

// A follower answering a snapshot that is not newer (or nothing) is a bug in that follower, not a
// cost: leave followers alone for the longest time there is, like the fixed cooldown did.
// 从节点返回非空且版本不高于本地的快照时预设固定五分钟冷却，空响应表示无变化，属于成功。
inline Duration relayNotNewerCooldown() { return 5_min; }

}  // namespace hf3fs::client::detail
