#pragma once

#include <folly/Executor.h>
#include <folly/futures/Future.h>
#include <map>

#include "common/net/TransportPool.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"

namespace hf3fs::net {

// Owned and started only by net::Client. Probes existing outgoing RDMA connections;
// ServiceGroup's incoming connection checks and expiration policy are independent.
// 客户端用回显请求逐条检查已有的出站 RDMA 连接，入站连接由服务组另行检查。
class ConnectionProbe {
 public:
  // 后台循环和单次探测分别读取热配置，修改参数无需重建客户端。
  struct Config : public ConfigBase<Config> {
    // 循环读到关闭时清空失败表，此后每次最多睡一百毫秒就复查开关。
    CONFIG_HOT_UPDATED_ITEM(enabled, true);
    // 两轮起点之间的基准间隔至少为一毫秒，实际调度还会叠加随机偏移。
    CONFIG_HOT_UPDATED_ITEM(interval, 5_s, [](Duration value) { return value >= 1_ms; });
    // 每条回显独立设置响应期限，超时后须确认探测仍启用且原连接仍在池中才计数。
    CONFIG_HOT_UPDATED_ITEM(timeout, 3_s, [](Duration value) { return value >= 1_ms; });
    // 限制同一轮同时运行的探测任务数，避免连接数直接决定并发量。
    CONFIG_HOT_UPDATED_ITEM(max_concurrency, 16u, ConfigCheckers::checkPositive);
    // 同一连接连续超时或发送失败达到此次数才触发失效。
    CONFIG_HOT_UPDATED_ITEM(failure_threshold, 5u, ConfigCheckers::checkPositive);
  };

  // 借用客户端的连接管理入口和配置，构造期间尚未向执行器投递任务。
  ConnectionProbe(IOWorker &ioWorker, const Config &config)
      : ioWorker_(ioWorker),
        config_(config) {}
  // 析构前等后台协程退出，避免它继续通过成员引用访问客户端。
  ~ConnectionProbe() { stopAndJoin(); }

  // 在指定执行器上启动一次循环，取消后不能用同一实例重新启动。
  void start(folly::Executor &executor);
  // Call before stopping the processor, I/O worker, or its executors. In-flight
  // echo calls finish via their response/timeout; cancellation stops new sends.
  // 请求取消并等整个循环退出，已通过取消检查的回显仍依赖收发线程完成。
  void stopAndJoin();

 private:
  // 以弱引用的所有权标识区分连接，同一地址重连后从零开始计数。
  using FailureMap = std::map<std::weak_ptr<Transport>, uint32_t, std::owner_less<std::weak_ptr<Transport>>>;

  // 管理启停切换、轮次间隔和跨轮失败记录。
  CoTask<Void> run();
  // 按本轮快照并发检查连接，全部返回后由本协程统一改写失败表。
  CoTask<void> probeRound(FailureMap &failures);
  // 按值接收连接标识和此前连续失败数，返回零表示下一轮无需继承记录。
  CoTask<uint32_t> probeOne(ConnectionManager::OutcomeTransportRef ref, uint32_t failures);

  // 通过原客户端的连接池核实快照中的连接是否仍可使用。
  IOWorker &ioWorker_;
  // 保留配置引用，使排队中的任务也能看到探测开关变化。
  const Config &config_;
  // 取消信号传给调度循环和待执行任务，已发送的回显会单独屏蔽取消。
  CancellationSource cancel_;
  // 空句柄表示尚未启动，有效句柄供停机方等待整个循环结束。
  folly::SemiFuture<Void> future_ = folly::SemiFuture<Void>::makeEmpty();
};

}  // namespace hf3fs::net
