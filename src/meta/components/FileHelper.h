#pragma once

#include <chrono>
#include <fmt/core.h>
#include <folly/SharedMutex.h>
#include <folly/Synchronized.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/experimental/coro/SharedMutex.h>
#include <map>
#include <memory>
#include <optional>
#include <utility>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/Semaphore.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "meta/base/Config.h"
#include "meta/store/Inode.h"

namespace hf3fs::blobdir {
// 只在实现中引入完整目录类型，头文件通过共享指针持有它。
class BlobDirectory;
}  // namespace hf3fs::blobdir

namespace hf3fs::meta::server {

// 文件系统容量缓存直接保存可交给元数据请求的响应结构。
using FsStatus = StatFsRsp;

// 为元数据操作提供存储侧长度查询、目录判空、块回收和容量采样。
class FileHelper {
 public:
  // GC 将自身的重试配置透传给存储客户端。
  using RetryOptions = storage::client::RetryOptions;

  // 借用服务配置，共享管理路由来源和默认存储客户端。
  FileHelper(const Config &config,
             std::shared_ptr<hf3fs::client::ICommonMgmtdClient> mgmtdClient,
             std::shared_ptr<storage::client::StorageClient> storageClient);

  // 析构前等待仍借用本对象的容量刷新任务退出。
  ~FileHelper() { stopAndJoin(); }

  // Construct the blob-directory facade over `client` when it can serve blob directory
  // operations — a CR-protocol client (StorageClientImpl) or the blob backend, mirroring
  // BlobDirectory's constructor contract. Returns nullptr for anything else (e.g. the
  // in-memory client in unit tests), where constructing BlobDirectory would abort the
  // process; callers keep the null and fail blob operations with a clean error instead.
  // 仅为能提供底层链复制客户端的后端构造目录接口，否则留空。
  static std::shared_ptr<blobdir::BlobDirectory> createBlobDirectory(
      std::shared_ptr<storage::client::StorageClient> client);

  // 在执行器上启动容量缓存的周期检查。
  void start(CPUExecutorGroup &exec);
  // 停止并等待后台采样，重复调用时可跳过已释放的任务。
  void stopAndJoin();

  // 返回主布局所查各链中最大的逻辑末端（字节），仅在成功且提供输出指针时回填空洞标志。
  CoTryTask<uint64_t> queryLength(const UserInfo &userInfo, const Inode &inode, bool *hasHole = nullptr);

  // EOF of a file whose data ends in the chunk containing offset anchor-1, from a
  // single point read of that chunk. A missing, empty or short (< anchor) tail
  // returns nullopt: that chunk holds nothing at or above the anchor. `timeout`
  // bounds the read below the default operation timeout.
  // 调用方须能把待确认的末端限定在锚点前一字节所在块，成功无值时仍沿用锚点字节数。
  CoTryTask<std::optional<uint64_t>> queryTailLength(const UserInfo &userInfo,
                                                     const Inode &inode,
                                                     uint64_t anchor,
                                                     std::optional<Duration> timeout = std::nullopt);

  // The caller validates unlink/immutable state before handing off the deleted inode's layout.
  // 按回收记录分批清理主副布局，成功返回本次累计删除块数，失败时可能已有部分块被删除。
  CoTryTask<size_t> remove(storage::client::StorageClient &storageClient,
                           const GcFile &file,
                           RetryOptions retry,
                           uint32_t removeChunksBatchSize);

  // Storage-side emptiness check for non-recursive blob-directory removal.
  // 非递归删除前探测 Blob 名称索引，返回空目录结论后仍可能有并发写入。
  CoTryTask<bool> containsAnyBlob(const UserInfo &userInfo, const Inode &inode);

  // 各用户共享容量汇总，过期只看服务配置，忽略 StatFsOp 传入的三十秒。
  CoTryTask<FsStatus> statFs(const UserInfo &userInfo, std::chrono::milliseconds cacheDuration);

  // 在读锁内复制可选响应，直接读取不检查缓存年龄。
  std::optional<FsStatus> cachedFsStatus() const { return cachedFsStatus_.rlock()->status_; }

  // 向回收延迟策略提供磁盘压力极值以及样本覆盖情况。
  struct GcSpaceStatus {
    // 排除专用备份盘后的最低空闲比例，无阶梯策略将其乘以一百再与百分比阈值比较。
    std::optional<double> minFreeRatio;
    // 单盘最高已用比例，供分档延迟按包含边界的阈值选择。
    std::optional<double> maxUsedRatio;
    // 所有活跃存储节点均有可用样本且存在参与计算的磁盘时才完整。
    bool complete = false;
    // 按节点统计非活跃或本轮未刷新的有效样本，只有备份盘的节点也计数。
    size_t historyNodes = 0;
  };
  // 按当前路由和样本有效期重新计算回收策略所需的空间状态。
  GcSpaceStatus gcSpaceStatus();

 private:
  friend class TestFileHelperStatFs;

  // 并发采集活跃存储节点，分别更新回收样本和本轮容量汇总。
  CoTryTask<void> updateStatFs();

  // 借用外部配置，异步任务和热更新回调均需在其有效期内运行。
  const Config &config_;
  // 每次跨链长度查询占一个名额，与该文件涉及的链数无关。
  Semaphore queryLengthSemaphore_;
  // 尾块点查独享额度，避免跨链查询占满所有名额。
  Semaphore queryTailSemaphore_;
  // 共享管理客户端，提供布局到链的映射和存储节点名单。
  std::shared_ptr<hf3fs::client::ICommonMgmtdClient> mgmtdClient_;
  // 默认客户端供查询和采样使用，回收接口另接收调用方选择的客户端。
  std::shared_ptr<storage::client::StorageClient> storageClient_;
  // Constructed once at startup over storageClient_ and reused by every rmdir emptiness
  // probe; null when the client cannot serve blob directories (createBlobDirectory).
  // 复用目录探测接口，空指针表示当前后端不支持该操作。
  std::shared_ptr<blobdir::BlobDirectory> blobDir_;

  // 将容量汇总和发布时间放在同一个锁保护的对象中。
  struct CachedFsStatus {
    // 最近一次发布汇总的相对时刻，用于刷新和过期判断。
    RelativeTime update_;
    // 首次发布前为空，成功发布后即使总容量为零也有值。
    std::optional<FsStatus> status_;
  };

  // 保存单个节点最近一次非空有效回复，供回收策略按期限复用。
  struct SpaceSample {
    // 记录该节点回复完成的时刻，避免慢节点延长其他样本寿命。
    RelativeTime update;
    // 保留过滤并归一化后的整盘数据，是否为备份盘按使用时配置判断。
    std::vector<storage::SpaceInfo> disks;  // Invalid disks are removed before caching.
    // 本轮有有效回复才置真，禁止复用历史时据此排除旧值。
    bool fresh = false;  // Updated in the latest statfs round; needed when history reuse is disabled.
  };
  // 按节点编号保存样本，后台批量替换与回收侧清理共用写锁。
  folly::Synchronized<std::map<flat::NodeId, SpaceSample>> spaceSamples_;

  // 独占周期采样任务的调度器，停止后清空指针。
  std::unique_ptr<BackgroundRunner> bgRunner_;
  // 汇总读写独立于单节点历史，前台只在锁内复制一份快照。
  folly::Synchronized<CachedFsStatus> cachedFsStatus_;
  // Unregister the callback before destroying the semaphore.
  // 最先析构以注销捕获当前对象的并发配置回调。
  std::unique_ptr<ConfigCallbackGuard> configGuard_;
};

}  // namespace hf3fs::meta::server
