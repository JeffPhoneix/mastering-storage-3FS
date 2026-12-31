#pragma once
#include <atomic>
#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "meta_cache_directory/client/ControlView.h"
#include "meta_cache_directory/client/Directory.h"

namespace hf3fs::meta_cache_directory::client {

// Meta Server side failure detection and retirement helper. Observes the
// control records through the ControlView refresh snapshot (no extra FDB
// reads per round); only control transitions open their own transactions.
// Only continuous periodic RPC probe failures can initiate retirement; business
// errors do not influence this decision. Once a shard is
// observed in BYPASS the permits are refreshed at once; writers then see the
// BYPASS permit on their next attempt.
// 元数据服务按分片探测目录实例，持续失败后协助完成退役。
class DirectoryController final {
 public:
  // 轮询、探测、连续失败判定和控制事务退避各有独立时间尺度。
  struct Config : ConfigBase<Config> {
    // Control round period (jittered by up to 25%).
    // 控制循环按此基础周期加随机延迟，变更在后续取间隔时生效。
    CONFIG_HOT_UPDATED_ITEM(poll_interval, 100_ms, [](Duration v) { return v > 0_ns; });
    // Liveness probe period per shard.
    // 同一分片从安排本次探测起计算下次可探测时间。
    CONFIG_HOT_UPDATED_ITEM(probe_interval, 500_ms, [](Duration v) { return v > 0_ns; });
    // Retire after probes have failed continuously for this long, measured
    // from the first failed response. Success resets the timer. This starts
    // DRAIN; the safety wait before BYPASS is separate from this timeout.
    // 从归并首次探测失败起计时，后续探测仍失败且达到阈值才请求退役。
    CONFIG_HOT_UPDATED_ITEM(retire_after_probe_failure, 10_s, [](Duration v) { return v > 0_ns; });
    // Backoff (plus up to 100% jitter) after a failed control transition.
    // 控制操作失败的基础退避，随机增量按该值另算。
    CONFIG_HOT_UPDATED_ITEM(retry_backoff, 100_ms, [](Duration v) { return v > 0_ns; });
  };
  // 未传配置时借用进程内的默认配置对象。
  static const Config kDefaultConfig;

  // `config` must outlive this object.
  // 控制视图必须来自同一控制库，所有引用参数须覆盖后台任务寿命。
  DirectoryController(ControlStore &store,
                      Directory &directory,
                      ControlView &view,
                      const Config &config = kDefaultConfig);
  // 析构等待周期任务退出，通常由 CacheClient 提前停止。
  ~DirectoryController();
  // 将轮询交给执行器，重复启动返回失败。
  bool start(CPUExecutorGroup &executor);
  // 取消并等待后台轮询，调用方随后才可销毁依赖。
  CoTask<void> stop();
  // 执行一轮探测和控制变更，已有轮次运行时拒绝重入。
  CoTryTask<void> pollOnce();

 private:
  // 每个逻辑分片只保留当前描述符对应的探测和退役进度。
  struct State {
    // 描述符变化会清除旧实例的失败历史和未决操作。
    ShardDescriptor descriptor;
    // 本地首次记下失败的时刻，探测成功即清空，传输错误也算失败。
    std::optional<BootTime> failedSince;
    // 前者限制探测频率，后者在控制操作失败后暂停该分片的推进。
    BootTime nextProbe{}, retryAt{};
    // 已决定请求排空，即使响应丢失也要继续核对。
    bool submitted = false;
    // 观察到排空时即创建，只有控制库复核通过后才有安全等待截止点。
    std::optional<ControlStore::Deactivation> deactivation;
  };
  // One shard whose probe is due in the serialized pollOnce round.
  // 探测期间保留发出请求时的分片身份，回包时据此核对。
  struct DueProbe {
    // 用逻辑分片号找回状态表中的计时器。
    uint32_t shard = 0;
    // 同时提供请求地址和服务端要检查的实例标识。
    ShardDescriptor descriptor;
  };
  // One per-shard control I/O step. `deactivate` confirms an observed DRAIN
  // or completes its elapsed safety wait; otherwise submit a DRAIN.
  // 每个分片一轮至多安排一个控制操作。
  struct Transition {
    // 汇总并发任务结果时按此键退避或移除状态。
    uint32_t shard = 0;
    // 排空请求携带当时观察的实例，防止误退役接替者。
    ShardDescriptor descriptor;
    // 真值推进排空确认或最终旁路，假值提交或核对排空请求。
    bool deactivate = false;
  };
  // A round advances every shard to its next I/O point (prepare), batches all
  // due probes into one RPC per server (applyProbes), then runs the rare
  // per-shard control transactions. A successful probe RPC is the liveness
  // signal; the RDMA path is not probed.
  // 只按本地观察和计时器分派工作，安全等待未到期的分片留到后续轮次。
  void prepare(uint32_t shard, std::vector<DueProbe> &probes, std::vector<Transition> &transitions);
  // 按原顺序归并探测结果，将连续失败已达阈值的分片追加到变更列表。
  void applyProbes(const std::vector<DueProbe> &probes,
                   const Result<std::vector<Result<Void>>> &rpc,
                   std::vector<Transition> &transitions);
  // 返回真表示已确认旁路，假表示本轮成功但退役尚未完成。
  CoTryTask<bool> runTransition(const Transition &transition);
  // 仅推迟失败分片的下一次操作，保留已取得的退役进度。
  void backoff(uint32_t shard);
  // 在独立事务内复核实例并写入控制记录。
  ControlStore &store_;
  // 仅通过目录的探测接口取得存活信号。
  Directory &directory_;
  // 读取最近观察，并在确认旁路后主动刷新许可。
  ControlView &view_;
  // 每次计算间隔和阈值时读取当前配置。
  const Config &config_;
  // Structural changes are serialized by pollOnce; parallel I/O steps only
  // advance their own shard's continuation and return results to the round.
  // 轮询串行增删分片，异步变更只推进各自分片的等待状态。
  std::map<uint32_t, State> states_;
  // A shard reached BYPASS this round: refresh permits before the round ends so
  // blocked writers re-route without waiting for the periodic refresh.
  // 多个分片共用一次刷新，失败时保留到下一轮。
  bool refreshPending_ = false;
  // 原子占用标记覆盖整轮挂起时间，避免两个轮次同时修改状态表。
  std::atomic_flag polling_ = ATOMIC_FLAG_INIT;
  // 持有执行器上的周期任务，停止完成后释放。
  std::unique_ptr<BackgroundRunner> runner_;
};

}  // namespace hf3fs::meta_cache_directory::client
