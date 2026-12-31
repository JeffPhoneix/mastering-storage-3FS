#pragma once

#include <atomic>
#include <folly/Function.h>

#include "client/storage/StorageMessenger.h"
#include "common/net/Client.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/ConfigBase.h"
#include "fbs/storage/Common.h"
#include "storage/update/UpdateJob.h"

namespace hf3fs::storage {

// 转发器借用服务组件提供的路由表、缓冲池、读工作线程和网络客户端。
struct Components;
// 每次尝试读取目标快照中的本地存储实例和后继信息。
struct Target;

// 在本地更新准备好后沿复制链转发，向提交阶段交回后继确认的版本。
class ReliableForwarding {
 public:
  // 普通转发与后台重同步共享退避配置，后台另有限制等待时长的上限。
  struct Config : ConfigBase<Config> {
    // 首次退避默认一百毫秒，也用作普通转发等待期间复查路由的间隔。
    CONFIG_HOT_UPDATED_ITEM(retry_first_wait, 100_ms);
    // 限制指数增长的单次等待时间，默认一秒。
    CONFIG_HOT_UPDATED_ITEM(retry_max_wait, 1000_ms);
    // 一轮重试的时间预算默认六十秒，退避器会把预算下限提高到最大单次等待。
    CONFIG_HOT_UPDATED_ITEM(retry_total_time, 60_s);
    // 声明内联转发的字节阈值，当前 doForward 未按此项选择传输方式。
    CONFIG_HOT_UPDATED_ITEM(max_inline_forward_bytes, Size{});
    // Confirm each forwarded RPC is pending before successor updates, including inline writes and removes.
    // For RDMA writes, the check also validates the completed buffer copy. Inherited flags stay enabled.
    // 开启后为每跳追加请求在途检查，关闭时也保留上游已经设置的检查标志。
    CONFIG_HOT_UPDATED_ITEM(enable_write_rdma_buffer_check, false);
  };

  // 借用外层持有的配置及组件，所有转发协程都依赖它们继续存活。
  ReliableForwarding(const Config &config, Components &components)
      : config_(config),
        components_(components) {}

  // 供组件启动流程调用，转发器本身无需启动工作线程。
  Result<Void> init();

  // 让普通转发和后台重同步在下一次检查时停止尝试。
  void beforeStop() { stopped_ = true; }

  // 此接口不负责等待在途 RPC，具体请求随调用协程收尾。
  Result<Void> stopAndJoin();

  // 供转发重试和执行层共用，决定哪些后继拒绝需要丢弃本地准备的写。
  static bool shouldDiscardWrites(uint32_t code) {
    // 访问时间戳不符或后继空间不足时交回原错误，由执行层安排丢弃。
    return code == StorageCode::kChunkAccessTimestampMismatch || code == StorageClientCode::kNoSpace;
  }

  // 按路由重试并更新目标快照与提交上下文，后台任务可要求链版本严格相等。
  CoTask<IOResult> forwardWithRetry(ServiceRequestContext &requestCtx,
                                    const UpdateReq &req,
                                    TargetPtr &target,
                                    CommitContext &commitCtx,
                                    bool allowOutdatedChainVer = true);

  // 接管可重复调用的单块任务，仅对暂时背压退避，等待期间也检查工作线程的停止标志。
  CoTryTask<void> retryResyncChunk(const Target &target,
                                   const std::atomic<bool> &workerStopping,
                                   folly::Function<CoTryTask<void>()> attempt);

  // 尝试一跳并逐项回填提交版本，无后继时返回链尾标记供调用方识别。
  CoTask<IOResult> forward(const UpdateReq &req,
                           uint32_t retryCount,
                           TargetPtr &target,
                           CommitContext &commitCtx,
                           std::chrono::milliseconds timeout);

  // 针对固定目标快照组装副本请求，必要时读出整块并等待后继应答。
  CoTask<IOResult> doForward(const UpdateReq &req,
                             uint32_t retryCount,
                             const Target &target,
                             CommitContext &commitCtx,
                             std::chrono::milliseconds timeout);

 private:
  // 记录转发组件生存期，区别于每次转发的操作计时。
  ConstructLog<"storage::ReliableForwarding"> constructLog_;
  // 重试开始时读取退避配置，组装请求时再检查协议开关。
  const Config &config_;
  // 通过组件引用共享路由和网络资源，转发器不单独拥有这些资源。
  Components &components_;
  // 停服线程置位后阻止后续轮次，不直接取消已发送的请求。
  std::atomic<bool> stopped_ = false;
};

}  // namespace hf3fs::storage
