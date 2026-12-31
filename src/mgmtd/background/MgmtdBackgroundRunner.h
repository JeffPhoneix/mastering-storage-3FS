#pragma once

#include "common/utils/Coroutine.h"
#include "stubs/common/RealStubFactory.h"

namespace hf3fs {
// 通用调度器负责在执行器上运行周期协程并汇合退出信号。
class BackgroundRunner;
namespace mgmtd {
// 向租约指定的其他管理节点报告本机状态。
class MgmtdHeartbeater;
// 独立推进租约并在接任时装载管理数据。
class MgmtdLeaseExtender;
// 由管理操作入口持有，供请求和后台任务共享。
struct MgmtdState;
// 根据目标变化重算受影响的链。
class MgmtdChainsUpdater;
// 按分片回收长期未续期的客户端会话。
class MgmtdClientSessionsChecker;
// 检查节点与存储目标各自的心跳时限。
class MgmtdHeartbeatChecker;
// 在新链引导期结束时刷新成员目标时间。
class MgmtdNewBornChainsChecker;
// 合并尚未反映到版本号的路由变化。
class MgmtdRoutingInfoVersionUpdater;
class MgmtdMetricsUpdater;
// 将目标位置的变化写回存储。
class MgmtdTargetInfoPersister;
// 在新任期补读目标已有的位置信息。
class MgmtdTargetInfoLoader;
namespace testing {
class MgmtdTestHelper;
}

// 集中管理同一个 MgmtdOperator 下各周期任务的启动顺序和停止等待。
class MgmtdBackgroundRunner {
 public:
  // 接收主节点的地址列表，为出站心跳构造 RPC 上下文。
  using SerdeCtxCreator = stubs::ClientContextCreator;
  // 借用操作入口的状态，可传入心跳发送所需的上下文工厂。
  MgmtdBackgroundRunner(MgmtdState &state, SerdeCtxCreator ctxCreator = {});
  // 任务回调捕获本对象，持有者需先等待 stop 完成再析构。
  ~MgmtdBackgroundRunner();

  // 优先启动租约任务，首轮结束或等待超时后才调度其余任务。
  void start();
  // 等待已调度循环释放回调，停止后的调度器不再接受新任务。
  CoTask<void> stop();

 private:
  // 引用由外层操作入口持有的配置、租约及路由快照。
  MgmtdState &state_;
  // 执行环境未提供后台执行器时为空，启动与停止均跳过调度。
  std::unique_ptr<BackgroundRunner> backgroundRunner_;
  // 跨发送轮次保留主节点连接上下文和下一次心跳版本。
  std::unique_ptr<MgmtdHeartbeater> heartbeater_;
  // 串行写入本地租约槽，并向启动线程报告首轮结束。
  std::unique_ptr<MgmtdLeaseExtender> leaseExtender_;
  // 消费目标时间戳变化并提交链更新。
  std::unique_ptr<MgmtdChainsUpdater> chainsUpdater_;
  // 与客户端续期操作共用分片会话表。
  std::unique_ptr<MgmtdClientSessionsChecker> clientSessionsChecker_;
  // 把心跳超时反映到节点状态与目标本地状态。
  std::unique_ptr<MgmtdHeartbeatChecker> heartbeatChecker_;
  // 维护尚处于引导期的新链集合。
  std::unique_ptr<MgmtdNewBornChainsChecker> newBornChainsChecker_;
  // 在主节点上把待发布变化合并为一次路由版本递增。
  std::unique_ptr<MgmtdRoutingInfoVersionUpdater> routingInfoVersionUpdater_;
  std::unique_ptr<MgmtdMetricsUpdater> metricsUpdater_;
  // 负责提交目标位置并在成功后更新已持久化记录。
  std::unique_ptr<MgmtdTargetInfoPersister> targetInfoPersister_;
  // 以本机重建快照的单调时间识别已完成加载的任期。
  std::unique_ptr<MgmtdTargetInfoLoader> targetInfoLoader_;

  friend class testing::MgmtdTestHelper;
};
}  // namespace mgmtd
}  // namespace hf3fs
