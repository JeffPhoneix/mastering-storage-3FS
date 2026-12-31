#include "meta/components/FileHelper.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <fmt/core.h>
#include <folly/Likely.h>
#include <folly/Math.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include <linux/fs.h>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "client/blobdir/BlobDirectory.h"
#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/app/NodeId.h"
#include "common/monitor/Recorder.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Duration.h"
#include "common/utils/RequestInfo.h"
#include "common/utils/Result.h"
#include "common/utils/SemaphoreGuard.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/FileOperation.h"
#include "fbs/meta/Schema.h"

// 取本次操作的路由快照并保留其持有者，路由或原始视图缺失时直接返回未就绪。
#define GET_RAW_ROUTING_INFO()                                  \
  auto routingInfo = mgmtdClient_->getRoutingInfo();            \
  if (!routingInfo || !routingInfo->raw()) {                    \
    XLOGF(ERR, "RoutingInfo not ready");                        \
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady); \
  }                                                             \
  auto rawRoutingInfo = routingInfo->raw()

namespace hf3fs::meta::server {

namespace {

// 为元数据服务发出的存储查询派生调用身份。
flat::UserInfo metaStorageUserInfo(const flat::UserInfo &userInfo) {
  // 复制原始信息，避免修改上游请求携带的用户身份。
  auto storageUserInfo = userInfo;
  // 仅将用户编号换成存储层约定的元数据服务编号。
  storageUserInfo.uid = storage::kMetaUid;
  // 副本由调用协程保存，覆盖下游异步访问期间。
  return storageUserInfo;
}

// Only server-side FileHelper queries install this deadline; shared FileOperation
// and client-side storage calls retain their existing cancellation policy.
// 为服务端存储查询附加可被下游检查的截止时间，同时保留上游取消信号。
class RequestInfo final : public hf3fs::RequestInfo {
 public:
  // 在安装新上下文前保存父上下文，供后续沿调用链检查取消。
  explicit RequestInfo(SteadyTime deadline)
      : deadline_(deadline),
        parent_(folly::RequestContext::saveContext()) {}

  // 按超时配置创建作用域守卫，退出时恢复原请求上下文。
  static auto set(Duration timeout) {
    // 用可选守卫表达无需增加本地截止时间的情况。
    using Guard = std::optional<folly::ShallowCopyRequestContextScopeGuard>;
    // 零时长不安装新上下文，仍沿用原有取消策略。
    if (timeout == 0_s) return Guard{};
    // 在浅拷贝的上下文中替换请求信息，按单调时钟计算绝对截止点。
    return Guard(std::in_place, token(), std::make_unique<RequestInfo>(SteadyClock::now() + timeout));
  }

  // 为存储客户端检测到取消时提供请求来源描述。
  std::string describe() const override { return "Meta FileHelper query"; }
  // 下游轮询时同时考虑本次查询时限与父请求状态。
  bool canceled() const override {
    // 到达本地截止点即报告取消，无需再访问父上下文。
    if (SteadyClock::now() >= deadline_) return true;
    // 从保存的父上下文按同一标识取回被覆盖的请求信息。
    auto parentInfo = parent_ ? dynamic_cast<hf3fs::RequestInfo *>(parent_->getContextData(token())) : nullptr;
    // 只有存在可识别的父请求时才继续向上查询取消状态。
    return parentInfo && parentInfo->canceled();
  }

 private:
  // 记录固定截止时刻，重复检查不会重新开始计时。
  const SteadyTime deadline_;
  // 共享持有父上下文，使跨协程等待后仍能读取上游状态。
  const std::shared_ptr<folly::RequestContext> parent_;
};

}  // namespace

// 为跨链查询和尾块点查分别配置额度，并安装热更新回调。
FileHelper::FileHelper(const Config &config,
                       std::shared_ptr<hf3fs::client::ICommonMgmtdClient> mgmtdClient,
                       std::shared_ptr<storage::client::StorageClient> storageClient)
    : config_(config),
      // 跨链查询按配置开放初始名额，最大值受元数据并发上限约束。
      queryLengthSemaphore_(config.query_length_concurrency(), kMaxMetaConcurrency),
      // 跨链查询即使耗尽自身名额，尾块点查仍可从这里申请。
      queryTailSemaphore_(config.query_tail_concurrency(), kMaxMetaConcurrency),
      // 接管管理客户端的共享引用，后续查询从中取得路由。
      mgmtdClient_(std::move(mgmtdClient)),
      // 保留默认存储客户端，供查询和后台采样复用。
      storageClient_(std::move(storageClient)),
      // 基于已保存的客户端尝试构造一次目录探测接口。
      blobDir_(createBlobDirectory(storageClient_)),
      // 配置通知捕获当前对象，注册守卫须先于两个信号量销毁。
      configGuard_(config_.addCallbackGuard([this] {
        // 读取跨链查询的新并发上限。
        auto target = config_.query_length_concurrency();
        // 仅配置额度变化时才调整，不能把当前空闲数当作总额度。
        if (target != queryLengthSemaphore_.getUsableTokens()) {
          // 缩容时先收回空闲名额，剩余差额由在途请求归还时抵扣。
          queryLengthSemaphore_.changeUsableTokens(target);
        }
        // 同一次通知还需独立读取点查上限。
        target = config_.query_tail_concurrency();
        // 点查额度未变时跳过调整，不受跨链额度变化影响。
        if (target != queryTailSemaphore_.getUsableTokens()) {
          // 热调点查容量，保留已在等待或执行的协程使用的信号量。
          queryTailSemaphore_.changeUsableTokens(target);
        }
      })) {}

// 构造目录接口前核对底层客户端能否访问索引命名空间。
std::shared_ptr<blobdir::BlobDirectory> FileHelper::createBlobDirectory(
    std::shared_ptr<storage::client::StorageClient> client) {
  // The same wiring test BlobDirectory's constructor applies: the index namespace needs
  // a raw CR client (StorageClientImpl), either the wired client itself or the blob
  // backend's underlying one. The constructor aborts on anything else, so gate it here.
  // 识别是否为封装了原始客户端的对象存储后端。
  auto *blobImpl = dynamic_cast<storage::client::blob::StorageClientBlobImpl *>(client.get());
  // 包装后端取出内部客户端检查，其他后端直接检查自身。
  auto *rawClient = blobImpl != nullptr ? &blobImpl->getRawClient() : client.get();
  // 目录索引要求链复制实现，类型不符时避开构造函数的致命检查。
  if (dynamic_cast<storage::client::StorageClientImpl *>(rawClient) == nullptr) {
    XLOGF(WARN, "storage client is not a CR or blob client, blob directory operations are unavailable");
    // 保留其他文件操作能力，让实际目录探测报告配置错误。
    return nullptr;
  }
  // 将原始传入的共享客户端交给目录对象，保留后端自身的分流能力。
  return std::make_shared<blobdir::BlobDirectory>(std::move(client));
}

// 为非递归删除检查目录索引中是否至少存在一个对象。
CoTryTask<bool> FileHelper::containsAnyBlob(const UserInfo &userInfo, const Inode &inode) {
  // 当前后端未能构造目录接口时无法证明目录为空。
  if (UNLIKELY(blobDir_ == nullptr)) {
    // fail the rmdir (the directory is preserved) instead of guessing emptiness
    // 将配置错误交给删除操作，阻止其继续移除目录。
    co_return makeError(StatusCode::kInvalidConfig, "meta storage client cannot serve blob directories");
  }
  // a newer directory format may keep blobs outside the ranges this probe scans: fail the
  // rmdir rather than report a non-empty directory as empty
  // 先确认目录格式可由当前索引范围完整覆盖。
  CO_RETURN_ON_ERROR(blobdir::BlobDirectory::checkDirFormat(inode));
  // 在本次探测作用域内叠加元数据操作的取消期限。
  auto requestGuard = RequestInfo::set(config_.operation_timeout());
  // Inherit the same storage-client RPC timeout/retry settings as queryLength
  // (sync). Do not use GC's longer retry_remove_chunks override for this probe.
  // 保留请求其他身份字段，以元数据服务编号访问存储。
  auto storageUserInfo = metaStorageUserInfo(userInfo);
  // 每条链最多查一个名称，命中即让 RemoveOp 返回 kNotEmpty，全部查空后仍须检查元数据目录项。
  // RemoveOp 只在同一目录编号的事务重试中复用判空结论，同名目录重建后要重新探测。
  co_return co_await blobDir_->containsAnyBlob(storageUserInfo, inode.id, inode.asDirectory().layout);
}

namespace {

// 给共享文件操作的查询和删除指标加上元数据服务来源。
FileOperation::Recorder recorder("meta_server");
// 两类长度查询共用排队超时计数，执行额度则彼此独立。
monitor::CountRecorder queryLengthQueueTimeouts("meta_server.query_length_queue_timeout");
// 单独记录延迟确定文件末端时的点查耗时与状态。
monitor::OperationRecorder tailLengthResolve("meta_server.lazy_eof.resolve", std::nullopt, true);

// 将支持大小比较的值转换为三态顺序结果。
template <typename T>
constexpr folly::ordering compare(const T &a, const T &b) {
  // 先判断小于，再判断大于，两者均不成立时归为相等。
  return a < b ? folly::ordering::lt : a > b ? folly::ordering::gt : folly::ordering::eq;
}

// 在非空容量映射中按空闲字节数选出两端，保留对应节点或路径。
auto findMinMax(auto &&map) {
  // 用首项初始化最小值，调用点已排除空映射。
  auto min = map.begin();
  // 最大值也从首项开始，单项映射的两个极值相同。
  auto max = map.begin();
  // 从第二项遍历到末尾，一次扫描同时维护两个极值。
  for (auto iter = std::next(map.begin()); iter != map.end(); iter++) {
    // 仅在空闲量严格更小时替换，平局保留较早的键。
    if (min->second > iter->second) {
      min = iter;
    }
    // 独立比较最大值，避免把最小值的变化当成最大值变化。
    if (max->second < iter->second) {
      max = iter;
    }
  }
  // 返回指向原映射的迭代器，供调用方同时读取标识和容量。
  return std::make_pair(min, max);
}

}  // namespace

// 启动周期检查，前台容量请求只消费已发布的缓存。
void FileHelper::start(CPUExecutorGroup &exec) {
  // 从执行器组轮选一个执行器承载刷新任务。
  bgRunner_ = std::make_unique<BackgroundRunner>(&exec.pickNext());
  // 注册借用本对象的周期协程，在停止阶段统一等待。
  bgRunner_->start(
      "statFs",
      [&]() -> CoTask<void> {
        // 持读锁复制发布时间和响应，后续判断及网络等待均在锁外。
        auto cached = *cachedFsStatus_.rlock();
        // 仅在缓存存在且同时未到刷新间隔和缓存期限时复用。
        if (cached.status_.has_value() && RelativeTime::now() - cached.update_ < config_.statfs_update_interval() &&
            RelativeTime::now() - cached.update_ < config_.statfs_cache_time()) {
          // don't need update statFs
          // 本轮无需查询存储节点，等待下一次周期检查。
          co_return;
        }
        // 等本轮采样结束，失败不会在此更新缓存时间或终止调度。
        co_await updateStatFs();
      },
      // 每二百毫秒检查一次是否需要刷新，实际采样受缓存年龄控制。
      []() { return 200_ms; });
}

// 停止可能仍在等待存储回复的后台采样。
void FileHelper::stopAndJoin() {
  // 未启动或已回收时无需再次等待。
  if (bgRunner_) {
    // 同步等后台回调退出，避免它继续访问即将销毁的缓存。
    folly::coro::blockingWait(bgRunner_->stopAll());
    // 释放已停止的调度器并标明当前未运行。
    bgRunner_.reset();
  }
}

// 跨链查询文件逻辑长度，按需附带空洞检测。
CoTryTask<uint64_t> FileHelper::queryLength(const UserInfo &userInfo, const Inode &inode, bool *hasHole) {
  // 守卫覆盖排队后的整个查询，成功和早退都会归还已获取的名额。
  SemaphoreGuard permit(queryLengthSemaphore_);
  // 立即获取失败后只等待配置的排队时限。
  if (!co_await permit.coTryWaitFor(config_.query_length_queue_timeout())) {
    // 单独统计尚未进入存储查询的超时。
    queryLengthQueueTimeouts.addSample(1);
    // 返回操作超时，此时尚未发出存储请求。
    co_return makeError(MetaCode::kOperationTimeout, "timed out waiting for meta query length concurrency permit");
  }
  // 拿到名额后才开始计算本地查询期限，排队时间另计。
  auto requestGuard = RequestInfo::set(config_.operation_timeout());
  // 获取并持有原始路由视图，未就绪则终止本次查询。
  GET_RAW_ROUTING_INFO();
  // 构造本次存储请求使用的元数据服务身份。
  auto storageUserInfo = metaStorageUserInfo(userInfo);
  // 文件操作借用路由、用户副本及文件信息，均需保持到查询结束。
  FileOperation fop(*storageClient_, *rawRoutingInfo, storageUserInfo, inode, recorder);
  // BatchedOp 未传空洞标志，每链只查末块，传入标志才要求汇总各链的块数和字节数。
  auto queryResult = co_await fop.queryChunks(hasHole != nullptr, config_.dynamic_stripe());
  // 动态条带缩小查询范围后若发现越过授权范围的块，下游返回 kBusy，不能采用局部长度。
  CO_RETURN_ON_ERROR(queryResult);

// 将逻辑长度、预期块数和实测汇总放在同一条空洞诊断中。
#define QUERY_DETAIL                                                                                            \
  "file {}, length {}, chunk num {}, total chunk length {}, total chunk num {}", inode.id, queryResult->length, \
      chunkNum, queryResult->totalChunkLen, queryResult->totalNumChunks

  // 只有调用方提供输出位置时才使用完整块统计。
  if (hasHole != nullptr) {
    // 按块大小向上取整，未填满的尾块也占一个逻辑位置。
    auto chunkNum = folly::divCeil(queryResult->length, inode.asFile().layout.chunkSize.u64());
    // 实际块字节总量或块数任一不符都标记为空洞。
    *hasHole = queryResult->length != queryResult->totalChunkLen || chunkNum != queryResult->totalNumChunks;
    // 发现空洞只提高日志级别，不把成功的长度查询改成失败。
    if (*hasHole) {
      XLOGF(ERR, "FileHelper found hole in " QUERY_DETAIL);
    } else {
      // 两项统计都吻合时仅记录调试信息。
      XLOGF(DBG, "FileHelper check hole for " QUERY_DETAIL);
    }
  }
  XLOGF(DBG, "FileHelper query length for {}, {}.", inode.id, queryResult->length);
#undef QUERY_DETAIL

  // 返回各链末块推算出的最大逻辑长度，空洞不从中扣除。
  co_return queryResult->length;
}

// 用一次尾块点查尝试解析延迟记录的文件末端。
CoTryTask<std::optional<uint64_t>> FileHelper::queryTailLength(const UserInfo &userInfo,
                                                               const Inode &inode,
                                                               uint64_t anchor,
                                                               std::optional<Duration> timeout) {
  // 从参数校验前开始记录，使排队和早退也计入本次探测。
  auto record = tailLengthResolve.record();
  // 仅普通文件有可用于计算末块的文件布局。
  if (!inode.isFile()) {
    // 将类型错误计入点查状态，避免误记为成功。
    record.reportWithCode(MetaCode::kNotFile);
    // 在占用查询名额前拒绝非文件对象。
    co_return makeError(MetaCode::kNotFile);
  }
  // 领取独立点查名额，离开作用域时自动归还。
  SemaphoreGuard permit(queryTailSemaphore_);
  // 虽然额度独立，排队时限仍与跨链查询一致。
  if (!co_await permit.coTryWaitFor(config_.query_length_queue_timeout())) {
    // 将点查排队失败计入共享超时计数。
    queryLengthQueueTimeouts.addSample(1);
    // 同时在本次点查记录上标明超时。
    record.reportWithCode(MetaCode::kOperationTimeout);
    // 未能入场属于错误，不能当作尾块不存在。
    co_return makeError(MetaCode::kOperationTimeout, "timed out waiting for meta query tail concurrency permit");
  }
  // 取得名额后才设置取消期限，最后写者关闭时可传入一半操作时限，到期不会中断在途 RPC。
  auto requestGuard = RequestInfo::set(timeout.value_or(config_.operation_timeout()));
  // 持有本次路由快照以便等待存储返回时仍能访问布局映射。
  auto routing = mgmtdClient_->getRoutingInfo();
  // 路由对象或其原始视图为空都无法定位尾块所在链。
  if (!routing || !routing->raw()) {
    // 将路由缺失与存储侧点查错误分开统计。
    record.reportWithCode(MgmtdClientCode::kRoutingInfoNotReady);
    // 告知上游路由未就绪，不能据此推断文件长度。
    co_return makeError(MgmtdClientCode::kRoutingInfoNotReady);
  }
  // 取出已经校验的链映射视图。
  auto rawRoutingInfo = routing->raw();
  // 复制文件元数据以免为探测改写调用方正在处理的文件长度。
  auto probe = inode;
  // 让下游根据锚点前一字节选择尾块，锚点为零时无块可查。
  probe.asFile().length = anchor;
  // 以元数据服务身份发出零字节读取。
  auto storageUserInfo = metaStorageUserInfo(userInfo);
  // 将临时文件副本和当前路由绑定到这次点查。
  FileOperation fop(*storageClient_, *rawRoutingInfo, storageUserInfo, probe, recorder);
  // 副布局状态必须为 INVALID，非零锚点才触发零字节读，已提交块长取自响应的 chunkTotalLen。
  auto tail = co_await fop.queryTailChunkLength();
  // 空值仍是成功完成的探测，只有实际错误才报告失败码。
  record.reportWithCode(tail ? StatusCode::kOK : tail.error().code());
  // 必需探测出错会中止本轮，若仅在最后写者关闭时尝试发布长度，syncAndClose 仍可清会话并保留延迟标志。
  CO_RETURN_ON_ERROR(tail);
  // 缺块或空块都无法证明锚点以上还有已写数据。
  if (!tail->has_value() || **tail == 0) co_return std::nullopt;
  // queryTailChunkLength validated the layout/chunk size before returning a tail.
  // 使用刚刚通过下游检查的同一份布局解释块长。
  const auto &layout = probe.asFile().layout;
  // 尾块下标乘块大小得到起始字节偏移，再加块内已提交字节数。
  const auto length = layout.tailChunk(anchor) * layout.chunkSize.u64() + **tail;
  // 末端短于锚点时不给出缩短结论，上游可保留锚点等待截断同步。
  if (length < anchor) co_return std::nullopt;
  // 返回达到或超过锚点的逻辑字节长度。
  co_return std::optional<uint64_t>(length);
}

// GcQueues::files 清块时 inode 已删除，按回收记录确定块键范围，再借助路由解析目标链。
CoTryTask<size_t> FileHelper::remove(storage::client::StorageClient &storageClient,
                                     const GcFile &file,
                                     RetryOptions retry,
                                     uint32_t removeChunksBatchSize) {
  // 本次各布局和各批次共用同一路由视图，缺失时交由回收队列重试。
  GET_RAW_ROUTING_INFO();
  // 回收不依赖原用户会话，以元数据服务编号和零组号发起删除。
  auto storageUserInfo = UserInfo(storage::kMetaUid, Gid(0));
  // 从零累计本次调用在两个布局上实际删除的块数。
  size_t total = 0;
  // 先清理主布局，再按任务是否保存了副布局决定是否继续。
  for (const auto *layout : {&file.layout, file.secondaryLayout ? &*file.secondaryLayout : nullptr}) {
    // 副布局缺失即结束遍历，不能再解引用占位指针。
    if (!layout) break;
    // 只要有链报告范围内仍有块，就按同一布局从头再发一批。
    while (true) {
      // 使用回收管理器选出的存储客户端，将当前布局拆成逐链删除操作。
      auto result =
          co_await FileOperation::removeChunks(storageClient,
                                               *rawRoutingInfo,
                                               storageUserInfo,
                                               file.id,
                                               *layout,
                                               // 仅主布局且启用动态条带时限制扫描宽度，零表示使用布局的完整条带宽度。
                                               layout == &file.layout && config_.dynamic_stripe() ? file.dynStripe : 0,
                                               // 目标保留长度为零，从文件的首块开始清理。
                                               0,
                                               // 每条链的删除请求使用调用方给出的批次上限。
                                               removeChunksBatchSize,
                                               // 透传回收专用重试参数，不沿用前台查询的排队预算。
                                               retry,
                                               recorder);
      // 链失败时此前删除的块不会回滚，上游可按文件重新执行清理。
      CO_RETURN_ON_ERROR(result);
      // 下游汇总成功删除数，并对各链是否仍有剩余取逻辑或。
      auto [removed, more] = *result;
      // 只累计本次调用收到的成功回报，重新执行文件任务时从零开始。
      total += removed;
      // 本批所查的链都未报告剩余块时才切换布局。
      if (!more) break;
      XLOGF(DBG, "File {} has more chunks to remove after removed {} chunks", file.id, removed);
    }
  }

  // GcQueues::files 只按结果成败筛选重试文件，返回零块也算成功。
  co_return total;
}

// 前台只读取全局汇总，实际有效期取服务配置，不使用传入的用户或时长。
CoTryTask<FsStatus> FileHelper::statFs(const UserInfo &userInfo, std::chrono::milliseconds cacheDuration) {
  // 读锁内复制完整快照，防止响应和时间来自不同轮次。
  auto cached = *cachedFsStatus_.rlock();
  // 恰好到期时后台已可刷新，前台仍可返回旧值，超过时限才拒绝。
  if (!cached.status_.has_value() || RelativeTime::now() - cached.update_ > config_.statfs_cache_time()) {
    // 缓存不可用且没有后台任务时，等待重试也没有刷新来源。
    if (UNLIKELY(!bgRunner_)) {
      XLOGF(DFATAL, "FileHelper not started");
      // 将未启动归为服务内部错误。
      co_return makeError(MetaCode::kFoundBug, "FileHelper not started!");
    }
    // 后台仍在运行时返回资源忙，让请求稍后再读。
    co_return makeError(StorageClientCode::kResourceBusy, "cached statfs outdate, try again");
  }
  // 直接交还有效快照，不在前台追加存储查询。
  co_return *cached.status_;
}

namespace {
// 可选编号区间用于识别整盘是否专供备份。
using BackupTargetRange = std::optional<std::pair<uint64_t, uint64_t>>;

// 只有能够确定所有目标都属于备份范围时才排除整盘。
bool isBackupDisk(const storage::SpaceInfo &disk, const BackupTargetRange &range) {
  // 未配置范围或无目标编号时保留该盘，混合用途盘也参与统计。
  return range && !disk.targetIds.empty() && std::all_of(disk.targetIds.begin(), disk.targetIds.end(), [&](auto id) {
           // 逐个检查目标编号是否落在左闭右开的配置区间内。
           return id >= range->first && id < range->second;
         });
}

}  // namespace

// 从最近可用的节点样本计算回收延迟所需的单盘压力。
FileHelper::GcSpaceStatus FileHelper::gcSpaceStatus() {
  // 用当前管理路由重新判断哪些历史节点仍可参与计算。
  auto routing = mgmtdClient_->getRoutingInfo();
  // 无法核实节点集合时返回默认的不完整状态。
  if (!routing || !routing->raw()) return {};
  // 读取回收策略允许沿用历史样本的时长。
  const auto ttl = config_.gc().space_sample_ttl();
  // 禁用历史复用时，本轮有效回复仍受容量缓存时限约束。
  const auto maxAge = ttl > 0_s ? ttl : config_.statfs_cache_time();
  // 按当前备份目标范围重新筛选缓存中的整盘数据。
  const auto backupRange = config_.balanced_chain_allocator().backupTargetIdRange();
  // 清理和聚合期间独占样本表，避免后台同时替换向量或修改新鲜标志。
  auto samples = spaceSamples_.wlock();
  // 对全部节点采用相同的样本年龄基准。
  const auto now = RelativeTime::now();
  // 借用当前路由中的节点表做清理及覆盖检查。
  const auto &nodes = routing->raw()->nodes;
  // 遍历缓存删除不再属于可统计节点集合的历史记录。
  std::erase_if(*samples, [&](const auto &entry) {
    // 用样本所属节点编号查找当前路由项。
    const auto node = nodes.find(entry.first);
    // 节点消失、类型改变或被禁用时清除样本，仅心跳断开仍可保留。
    return node == nodes.end() || node->second.type != flat::NodeType::STORAGE ||
           node->second.status == flat::NodeStatus::DISABLED;
  });

  // 从无极值、无历史计数开始汇总。
  GcSpaceStatus space;
  // 先假设覆盖完整，遇到活跃节点缺样或无可统计磁盘时再撤销。
  space.complete = true;
  // 遍历路由而非仅遍历缓存，才能发现从未返回样本的活跃节点。
  for (const auto &[id, node] : nodes) {
    // 非存储节点和禁用节点不参与压力及完整性判断。
    if (node.type != flat::NodeType::STORAGE || node.status == flat::NodeStatus::DISABLED) continue;
    // 心跳已连接的节点必须提供符合时限的样本。
    const bool active = node.status == flat::NodeStatus::HEARTBEAT_CONNECTED;
    // 按节点查找最近一次有效磁盘列表。
    const auto it = samples->find(id);
    // 缺样或过期就跳过，禁用历史时还要求节点活跃且本轮取得有效回复。
    if (it == samples->end() || now - it->second.update > maxAge || (ttl == 0_s && (!active || !it->second.fresh))) {
      // 只有活跃节点缺少可用样本才会在此破坏完整性。
      if (active) space.complete = false;
      // 不让无效样本影响后续极值或历史计数。
      continue;
    }
    // 锁内借用通过时效检查的样本，避免复制磁盘向量。
    const auto &sample = it->second;
    // 节点已离线或沿用旧轮回复均计为历史，每个节点最多计一次。
    space.historyNodes += !active || !sample.fresh;
    // 按单盘计算压力，避免节点总量掩盖局部空间不足。
    for (const auto &disk : sample.disks) {
      // 排除整盘专供备份的样本，混合盘照常计入。
      if (isBackupDisk(disk, backupRange)) continue;
      // 用一作为最小值初始上界，记录所有参与磁盘中最低空闲比例。
      space.minFreeRatio = std::min(space.minFreeRatio.value_or(1), static_cast<double>(disk.free) / disk.capacity);
      // Compute used bytes directly to preserve inclusive step boundaries.
      // 先用整数相减再除以容量，避免从浮点空闲率反推时偏离分档边界。
      space.maxUsedRatio =
          std::max(space.maxUsedRatio.value_or(0), static_cast<double>(disk.capacity - disk.free) / disk.capacity);
    }
  }
  // 即使没有发现缺样节点，也必须有至少一块参与计算的磁盘才算完整。
  space.complete = space.complete && space.minFreeRatio.has_value();
  // GcManager 在样本不全时用默认延迟限制阶梯结果的上限，已有样本仍可触发更短延迟。
  return space;
}

// 并发采集活跃存储节点，分别发布本轮容量和可供回收复用的样本。
CoTryTask<void> FileHelper::updateStatFs() {
  // 仅在日志展示时把字节折算为二进制太字节。
  static constexpr double kTiB = 1ULL << 40;
  // 从配置副本取得本轮统一使用的备份目标范围。
  const auto backupRange = config_.balanced_chain_allocator().clone().backupTargetIdRange();

  // 将每个节点的完成时刻与成功或失败结果一起保留。
  using TimedReply = std::pair<RelativeTime, Result<storage::SpaceInfoRsp>>;
  // 节点编号按值传入协程，异步执行时不再依赖循环变量。
  auto query = [this](storage::NodeId id) -> CoTask<TimedReply> {
    // 向指定存储节点请求其各磁盘的容量和空闲字节数。
    auto result = co_await storageClient_->querySpaceInfo(id);
    // 在单个请求完成时计时，避免等待最慢节点后才统一给样本计时。
    co_return TimedReply{RelativeTime::now(), std::move(result)};
  };
  // 按节点顺序收集待并发执行的协程任务。
  std::vector<CoTask<TimedReply>> reqs;
  // 保留本轮管理路由供筛选存储节点。
  auto routing = mgmtdClient_->getRoutingInfo();
  // 路由未就绪就返回错误，既不发布空汇总也不刷新旧缓存年龄。
  if (!routing || !routing->raw()) co_return makeError(MgmtdClientCode::kRoutingInfoNotReady);
  // 按存储类型和活跃状态联合筛选本轮查询对象。
  auto nodes = routing->getNodeBy(flat::selectNodeByType(flat::NodeType::STORAGE) && flat::selectActiveNode());
  // 每个入选节点对应一个查询任务和同下标的结果。
  for (const auto &node : nodes) {
    // 将管理节点编号转换成存储客户端使用的编号类型。
    reqs.push_back(query(storage::NodeId(node.app.nodeId)));
  }

  // 总容量只累加本轮成功回复中符合条件的磁盘字节数。
  uint64_t cap = 0;
  // 空闲总量独立累加，最后用差值计算已用量。
  uint64_t free = 0;
  // 等待整批查询完成，结果按输入顺序排列，网络等待期间不持缓存锁。
  auto results = co_await folly::coro::collectAllRange(std::move(reqs));
  // 按节点累加空闲字节，供比较节点间的空间差异。
  std::map<flat::NodeId, size_t> nodesFree;
  // 以节点和路径为联合键，区分不同主机上的同名挂载路径。
  std::map<std::pair<flat::NodeId, std::string>, size_t> pathFree;
  // 按下标将每份回复与最初请求的节点配对。
  for (size_t i = 0; i < nodes.size(); i++) {
    // 取回当前回复所属的节点身份。
    const auto &node = nodes.at(i);
    // 引用结果中的磁盘数据，原地过滤后还要移交给回收样本表。
    auto &result = results.at(i).second;
    // 单节点查询失败不阻断其他节点的容量汇总。
    if (result.hasError()) {
      XLOGF(ERR, "FileHelper statFs: failed to querySpaceInfo of {}, error {}", node, result.error());
      // 跳过失败节点，本轮汇总不以旧回复补齐。
      continue;
    }

    // 直接在回复的磁盘向量上做清理，使两个消费者看到相同的有效数据。
    auto &disks = result->spaceInfos;
    // 先移除不能作为空间比例分母的磁盘。
    std::erase_if(disks, [&](const auto &disk) {
      // 容量为零时计算使用率没有意义。
      const bool invalid = disk.capacity == 0;
      XLOGF_IF(DFATAL,
               invalid,
               "FileHelper statFs: invalid disk space, node {}, path {}, capacity {}, free {}",
               node.app.nodeId,
               disk.path,
               disk.capacity,
               disk.free);
      // 从结果中剔除已标为无效的磁盘记录。
      return invalid;
    });
    // 逐盘修正空闲值，再决定是否参与本轮容量统计。
    for (auto &space : disks) {
      // Storage samples filesystem free and reusable/preallocated bytes separately.
      // Normalize their sum before either statfs or GC consumes it, including backup disks.
      // 存储分别采样的空闲和可复用字节合计可能超过容量，先记录异常。
      XLOGF_IF(WARN,
               space.free > space.capacity,
               "FileHelper statFs: clamp logical free space, node {}, path {}, capacity {}, free {}",
               node.app.nodeId,
               space.path,
               space.capacity,
               space.free);
      // 将空闲量限制在容量内，防止后续无符号减法下溢。
      space.free = std::min(space.free, space.capacity);
      // SpaceInfo describes an entire disk. Mixed disks and disks without target
      // IDs cannot be classified as dedicated backup disks from this response.
      // 只有整块磁盘的目标都属于备份范围时才跳过汇总。
      if (isBackupDisk(space, backupRange)) {
        XLOGF(DBG, "FileHelper statFs: skip backup disk, node {}, path {}", node.app.nodeId, space.path);
        // 继续保留该盘样本，回收侧会按使用时的配置重新筛选。
        continue;
      }
      XLOGF(DBG,
            "FileHelper statFs: node {}, path {}, cap {:.1f}TiB, free {:.1f}TiB",
            node.app.nodeId,
            space.path,
            space.capacity / kTiB,
            space.free / kTiB);
      // 将本盘字节容量计入本轮总量。
      cap += space.capacity;
      // 使用修正后的空闲量计算全局剩余空间。
      free += space.free;
      // 同节点多盘的空闲量合并后用于节点级比较。
      nodesFree[node.app.nodeId] += space.free;
      // 同时保留单盘值以定位具体空间不足的路径。
      pathFree[std::make_pair(node.app.nodeId, space.path)] = space.free;
    }
  }

  {
    // 取得样本表写锁，一次发布本轮新鲜标志和节点数据。
    auto samples = spaceSamples_.wlock();
    // 先把旧样本全部标为历史，失败或未查询的节点保留旧时刻。
    for (auto &[id, sample] : *samples) sample.fresh = false;
    // 再按任务顺序用本次有效回复覆盖对应节点。
    for (size_t i = 0; i < nodes.size(); ++i) {
      // 取出该节点自己的完成时刻和清理后的回复。
      auto &[sampleTime, result] = results[i];
      // 仅成功且仍含有效磁盘的回复能替换旧记录。
      if (result && !result->spaceInfos.empty()) {
        // 将磁盘向量移入样本表并标记本轮有效，避免额外复制。
        samples->insert_or_assign(nodes[i].app.nodeId, SpaceSample{sampleTime, std::move(result->spaceInfos), true});
      }
    }
  }
  // log space info (only current successful replies; GC history never inflates statfs totals).
  // 至少有一条参与汇总的路径才计算极值和平均容量。
  if (!pathFree.empty()) {
    // 在发布新值前复制上一轮汇总，仅用于比较变化。
    auto status = cachedFsStatus_.rlock()->status_;
    // 有历史汇总时按有符号差值展示空闲量的增减。
    if (status) {
      XLOGF(INFO,
            "FileHelper statFs: cap {:.1f}TiB, free {:.1f}TiB, prev free {:.1f}TiB, free diff {:.1f}TiB",
            cap / kTiB,
            free / kTiB,
            status->free / kTiB,
            ((int64_t)free - (int64_t)status->free) / kTiB);
    } else {
      // 首次发布没有可比较的旧值，只报告当前容量。
      XLOGF(INFO, "FileHelper statFs: cap {:.1f}TiB, free {:.1f}TiB", cap / kTiB, free / kTiB);
    }

    // 节点和单盘的不均衡程度共用同一个百分比告警阈值。
    auto threshold = config_.statfs_space_imblance_threshold();
    // 按节点空闲总量找出最少和最多的节点。
    auto [minNode, maxNode] = findMinMax(nodesFree);
    // 仅用实际参与统计的节点数计算平均容量。
    auto avgNodeCap = cap / nodesFree.size();
    // 将空闲字节极差除以平均节点容量并换算成百分比。
    auto nodeDiff = (double)(maxNode->second - minNode->second) / avgNodeCap * 100.0;
    auto nodeMsg = fmt::format("{} {:.1f}TiB free, {} {:.1f}TiB free, avgNodeCap {:.1f}TiB, diff {:.3f}%",
                               minNode->first,
                               minNode->second / kTiB,
                               maxNode->first,
                               maxNode->second / kTiB,
                               avgNodeCap / kTiB,
                               nodeDiff);
    // 严格超过阈值才告警，等于阈值时按普通信息记录。
    if (nodeDiff > threshold) {
      XLOGF(WARN, "FileHelper statFs: node space utilization imblance, {}", nodeMsg);
    } else {
      XLOGF(INFO, "FileHelper statFs: {}", nodeMsg);
    }

    // 进一步在节点与路径组合中找出空闲量的两端。
    auto [minPath, maxPath] = findMinMax(pathFree);
    // 按参与统计的独立路径数计算平均单盘容量。
    auto avgPathCap = cap / pathFree.size();
    // 用平均单盘容量归一化路径间的空闲量差值。
    auto pathDiff = (double)(maxPath->second - minPath->second) / avgPathCap * 100.0;
    auto pathMsg = fmt::format("{}:{} {:.1f}TiB free, {}:{} {:.1f}TiB free, avgPathCap {:.1f}TiB, diff {:.3f}%",
                               minPath->first.first,
                               minPath->first.second,
                               minPath->second / kTiB,
                               maxPath->first.first,
                               maxPath->first.second,
                               maxPath->second / kTiB,
                               avgPathCap / kTiB,
                               pathDiff);
    // 磁盘级超限单独告警，不影响容量结果的发布。
    if (pathDiff > threshold) {
      XLOGF(WARN, "FileHelper statFs: disk space utilization imblance, {}", pathMsg);
    } else {
      XLOGF(INFO, "FileHelper statFs: {}", pathMsg);
    }
  }

  // 两份缓存分开发布，回收侧已能看到新样本时，statFs 仍可能读到上一轮汇总。
  auto guard = cachedFsStatus_.wlock();
  // 发布时间取本轮汇总完成时刻，区别于单节点回复时刻。
  guard->update_ = RelativeTime::now();
  // 按总量、已用、空闲构造响应，即使本轮无可计入磁盘也会发布零值。
  guard->status_ = FsStatus(cap, cap - free, free);

  // 单节点失败不单独改变本轮返回值，汇总可能只覆盖部分节点。
  co_return Void{};
}
}  // namespace hf3fs::meta::server
