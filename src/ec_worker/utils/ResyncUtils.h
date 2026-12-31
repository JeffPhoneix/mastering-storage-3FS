#pragma once

#include <algorithm>
#include <cmath>
#include <exception>
#include <fmt/core.h>
#include <folly/CancellationToken.h>
#include <folly/Function.h>
#include <folly/MPMCQueue.h>
#include <folly/concurrency/UnboundedQueue.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/BoundedQueue.h>
#include <folly/futures/Future.h>
#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "ec_worker/protocol/Constants.h"
#include "ec_worker/service/EcWorkerData.h"
#include "fbs/storage/Common.h"
#include "fdb/FDBRetryStrategy.h"

namespace hf3fs::ec_worker::server {
// 为重同步协调器和管理命令读取共享 KV 中的链状态，状态及活跃索引由 persistTargetData 在同一事务中维护。
class ResyncUtils {
 public:
  // 查询端可独立连接 FDB，也可沿用工作进程的引擎和事务重试配置。
  struct Options {
    // list-ec-resync 传入的集群文件路径，注入已有引擎时可以留空。
    std::string fdbClusterFile;
    // 每次只读事务复制这份策略，分别计算重试次数和退避时间。
    kv::FDBRetryStrategy retryStrategy;
  };

  // 优先复用传入的引擎，未传引擎时若缺少集群文件路径或 FDB 网络设置失败，构造函数会抛出异常。
  ResyncUtils(Options options, std::shared_ptr<kv::IKVEngine> kvEngine = {});
  // 仅独立连接模式负责停止并等待网络线程，调用方应让查询协程在析构前结束。
  ~ResyncUtils();

  // 列出所有已保存的链及其状态，包括 NORMAL，跨批结果不保证来自同一读版本。
  CoTryTask<std::vector<std::pair<flat::ChainId, ResyncChainStatus>>> listResync();
  // List chain ids currently in a non-NORMAL (resyncing) state via the small active index
  // prefix, avoiding a full scan of the status prefix.
  // 只返回索引中可见的链号，协调器按原目标所在盘去重计数，核算备用盘预留时还须逐链查状态。
  CoTryTask<std::vector<flat::ChainId>> listActiveResync();
  // 按原 EC 链号独立读取状态，缺键返回成功的空值，已保存的 NORMAL 仍返回完整记录，读取或解码失败则返回错误。
  CoTryTask<std::optional<ResyncChainStatus>> getResync(flat::ChainId chainId);

 private:
  // 已有引擎时直接复用，否则为独立查询建立只读 FDB 连接。
  void createKVEngine();

  // 保留构造时的配置副本，后续查询无需引用调用方的临时选项。
  Options options_;
  // 仅自建网络时持有线程，析构时据此区分网络的停止责任。
  std::optional<std::jthread> fdbNetwork_;
  // 共享持有查询所用的引擎，协调器注入的引擎还会被工作进程的其他事务使用。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
};
}  // namespace hf3fs::ec_worker::server