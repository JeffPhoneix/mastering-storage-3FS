#pragma once

#include <algorithm>
#include <folly/Random.h>

#include "common/utils/Duration.h"

namespace hf3fs::client::detail {

// 同一客户端的所有从节点共用一个冷却截止时刻，期间自动刷新直接请求主节点，整轮失败的调度退避另算。
// 记下与上次不同的非零主节点编号会清除旧冷却，暂时找不到主节点或重新找到原主节点都不会清除。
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
  // 默认比例 0.2 使时长在基准的八成到十二成之间均匀浮动，乘积截到整纳秒。
  return value * (1.0 - ratio + 2.0 * ratio * folly::Random::randDouble01());
}

// The world is broken (the fallback to the primary failed too) or the attempt was cheap (a quick
// refusal costs about nothing): wait one auto refresh interval, then try a follower again.
// 从节点失败后，若主节点路径最终也失败，即使期间主节点代次有变或原定冷却为五分钟，也改用短冷却。
inline Duration relayShortCooldown(Duration shortBase, double jitterRatio) {
  // 冷却起点是从节点请求结束的时刻，回退耗时可能已用完这段加过抖动的刷新间隔。
  return relayJitter(shortBase, jitterRatio);
}

// The attempt was slow but the primary answered: wait 30 times what the attempt took, at least one
// auto refresh interval and at most relayCooldownCap(). Below the cap a slow refusal therefore costs
// about 3% of the time (took / (took + 30 * took)). At the cap it costs more: an attempt that runs
// into the relay timeout waits only that timeout again, so a follower that keeps timing out takes
// about half of the time, which is the price of coming back to followers within one timeout instead
// of minutes. Evaluated as max(shortBase, min(30 * took, cap)) so that the order is defined even
// when a test sets cap below shortBase.
// 从节点请求出错或超时时预估冷却，回退成功且主节点代次未变才沿用，回退成功但代次改变则冷却为零。
inline Duration relayCostCooldown(Duration took, Duration shortBase, Duration cap, double jitterRatio) {
  // 只将从节点耗时放大三十倍，先限上界再保底一个刷新间隔，最后的抖动可越过这两个界限。
  return relayJitter(std::max(shortBase, std::min(took * 30, cap)), jitterRatio);
}

// A follower answering a snapshot that is not newer (or nothing) is a bug in that follower, not a
// cost: leave followers alone for the longest time there is, like the fixed cooldown did.
// 仅非空快照版本不高于本地时预设五分钟冷却，不加抖动，成功应答中快照为空则直接接受，无需回退。
inline Duration relayNotNewerCooldown() { return 5_min; }

}  // namespace hf3fs::client::detail
