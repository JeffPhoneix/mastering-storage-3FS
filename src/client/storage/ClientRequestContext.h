#pragma once

#include <atomic>
#include <fmt/core.h>
#include <folly/Conv.h>
#include <folly/Random.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <string>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientMetrics.h"
#include "common/monitor/ScopedMetricsWriter.h"
#include "common/utils/Duration.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

// 失败记录和冷却判断同时区分目标、所属链及链版本，避免沿用旧拓扑的失败状态。
using TargetOnChain = std::tuple<TargetId, ChainId, ChainVer>;

// 一次客户端调用跨批次和重试共享此上下文，逐项结果仍由各操作对象保存。
class ClientRequestContext {
  // 将用户编号写入监控系统约定的 uid 维度。
  static constexpr auto kMetricUserTag = monitor::TagKey::kUid;

 public:
  // The tag sets are deterministic functions of (methodType, uid). Building them from scratch on
  // every request context (5 tag sets, ~12 string pairs) showed up hot in profiles, so cache them
  // in a global map. Entries are never erased: the cardinality is bounded by
  // #method types x #distinct uids, same as the per-tag recorder maps in monitor::Recorder.
  // 同一方法和用户复用五套标签，避免在每次构造上下文时拼接字符串。
  struct RequestTagSets {
    // 只按方法汇总调用字节数和带宽。
    monitor::TagSet request;
    // 在方法基础上区分用户，供并发和耗时采样。
    monitor::TagSet user;
    // 请求按 RDMAXMIT_ONLY 归类，通用批完成统计还会把非 IOBase 操作计入此组。
    monitor::TagSet rdmaTx;
    // 记录随消息内联传输的统计量。
    monitor::TagSet inlineTx;
    // 为未限定单一传输方式的请求单独分组。
    monitor::TagSet mixedTx;
  };

  // 返回进程内按方法和用户缓存的只读标签组。
  static const RequestTagSets &getCachedTagSets(StorageClient::MethodType methodType, flat::Uid uid) {
    // 并发映射拥有堆上对象，条目不淘汰，空间随出现过的键数增长。
    static folly::ConcurrentHashMap<uint64_t, std::unique_ptr<RequestTagSets>> cache;
    // 方法号放在高半部，低位保留用户编号。
    uint64_t key = (static_cast<uint64_t>(methodType) << 32) | uid.toUnderType();
    // 命中时直接借用现有对象，跳过全部标签构造。
    auto iter = cache.find(key);
    // 只有首次遇到该组合或并发插入尚未可见时才走慢路径。
    if (UNLIKELY(iter == cache.end())) {
      // 先在本线程构造完整对象，发布前其他线程不会看到半成品。
      auto tagSets = std::make_unique<RequestTagSets>();
      // 将方法枚举名作为实例标签，各用户共享相同的统计口径。
      tagSets->request = monitor::instanceTagSet(std::string{magic_enum::enum_name(methodType)});
      // 从方法标签派生用户标签，保留方法维度。
      tagSets->user = tagSets->request.newTagSet(kMetricUserTag, fmt::to_string(uid));
      // 为用户标签附加 RDMA 分类，原标签仍可独立使用。
      tagSets->rdmaTx = tagSets->user.newTagSet(monitor::TagKey::kTag, "rdmaTx");
      // 内联分类同样从用户标签派生，避免继承上一种传输分类。
      tagSets->inlineTx = tagSets->user.newTagSet(monitor::TagKey::kTag, "inlineTx");
      // 混合分类用于请求级等待时间和在途统计。
      tagSets->mixedTx = tagSets->user.newTagSet(monitor::TagKey::kTag, "mixedTx");
      // insert() returns the existing entry if another thread won the race.
      // 并发插入时采用映射返回的胜出条目，临时副本不再被引用。
      iter = std::move(cache.insert(key, std::move(tagSets)).first);
    }
    // Values are heap-allocated and never erased, so the reference remains valid after the
    // iterator (hazard pointer) is released.
    // 返回堆对象引用，迭代器释放后仍由缓存维持其生命周期。
    return *iter->second;
  }

  // 绑定本次调用的身份、传输配置和计量对象，重试时复用这些起始状态。
  ClientRequestContext(const StorageClient::MethodType &methodType,
                       const flat::UserInfo &userInfo,
                       const DebugOptions *debugOptions,
                       const StorageClient::Config &clientConfig,
                       size_t numOps = 1,
                       uint32_t retryCount = 0,
                       Duration requestTimeout = Duration::zero(),
                       ClientRequestContext *parentRequest = nullptr)
      // 方法决定并发计数器的数组下标。
      : methodType(methodType),
        // 保存用户信息副本，后续标签和请求可使用同一身份。
        userInfo(userInfo),
        // 先取得整组标签，再把下面五个引用绑定到其成员。
        tagSets_(getCachedTagSets(methodType, userInfo.uid)),
        requestTagSet(tagSets_.request),
        userTagSet(tagSets_.user),
        rdmaTxTagSet(tagSets_.rdmaTx),
        inlineTxTagSet(tagSets_.inlineTx),
        mixedTxTagSet(tagSets_.mixedTx),
        // 仅借用调试选项，后续重试还会读取它。
        debugOptions_(debugOptions),
        // 保留配置引用，发送后仍可查询是否交给后台线程计算校验和。
        clientConfig(clientConfig),
        // 固定本次调用是否允许批读拉取，实际启用还取决于读缓冲区。
        enableBatchReadRDMAPull(clientConfig.enable_batch_read_rdma_pull()),
        // 固定写请求是否要求服务端在更新前向发送方核验原请求。
        enableWriteRDMABufferCheck(clientConfig.enable_write_rdma_buffer_check()),
        // 为整个调用分配编号，后续批次无需逐次取号。
        userCallId(nextUserCallId()),
        // 这里只设初值，进入 sendOpsWithRetry 后轮次从零重新计数。
        retryCount(retryCount),
        // 未提供调试选项时使用默认标志，避免解引用空指针。
        debugFlags(debugOptions ? debugOptions->toDebugFlags() : DebugFlags{}),
        // 初始超时可为零，重试循环会在投递前按本轮退避设置覆盖它。
        requestTimeout(requestTimeout),
        // 按方法给共享计数器加一，并用本次用户标签采样当前值。
        userCalls(concurrent_user_calls,
                  atomic_concurrent_user_calls[static_cast<size_t>(methodType)].value,
                  1,
                  userTagSet),
        // 一次计入传入的操作总数，直到上下文销毁才整批扣除。
        pendingOps(num_pending_ops, atomic_num_pending_ops[static_cast<size_t>(methodType)].value, numOps, userTagSet),
        // 从这里开始按单调时钟统计本次调用耗时。
        overallLatency(overall_latency, userTagSet),
        // 只保存父调用地址，父上下文的生命周期由外层调用维护。
        parentRequest(parentRequest) {}

  // 在计时器和计数器析构之前汇总各批次上报的字节量。
  ~ClientRequestContext() {
    // 读取并发批次累加的字节数，作为本次统计的统一取值。
    auto totalBytes = userCallBytes.load();
    // 没有归到本上下文的字节就跳过采样，合入其他读批的调用也可能走到这里。
    if (totalBytes > 0) bytes_per_user_call.addSample(totalBytes, requestTagSet);
    // 分母包含上下文创建后的排队和重试时间，不含此前等待用户调用配额的时间。
    auto bytesPerSec = computeBandwidth(totalBytes, getElapsedTime());
    // 仅记录有数据且耗时可按微秒计量的带宽。
    if (bytesPerSec > 0.0) user_call_bw.addSample(bytesPerSec, requestTagSet);
  }

  // 从上下文计时器起点取累计时长，重试不会重新起算。
  Duration getElapsedTime() { return Duration(overallLatency.getElapsedTime()); }

  // 每次进入消息调用都采样上下文累计耗时，后续批次的样本也包含此前的通信时间。
  void logWaitingTime(const monitor::TagSet &tagSet) { waiting_time.addSample(getElapsedTime(), tagSet); }

  // 比较上下文累计耗时与当前超时值，重试循环另以退避器返回零为停止条件。
  bool isTimeout() { return getElapsedTime() > requestTimeout; }

  // 首轮和后续各轮发送前都从原选项恢复调试标志。
  void reinitDebugFlags() {
    // 没有原始选项时保留当前标志。
    if (debugOptions_) {
      // 重新转换整组标志，覆盖上一轮对调试状态的修改。
      debugFlags = debugOptions_->toDebugFlags();
    }
  }

  // 将一批或一次调用的有效字节数换算为每秒字节数。
  double computeBandwidth(size_t nbytes, const Duration &duration) {
    // 取整数微秒，亚微秒时长在这里会变成零。
    size_t microseconds = duration.asUs().count();
    // 无数据或分母为零时返回零，供采样点跳过。
    if (nbytes == 0 || microseconds == 0) return 0.0;
    // 先转浮点再按每秒百万微秒换算，保留小数部分。
    return (double)nbytes * 1000000 / (double)(microseconds);
  }

  // 为客户端调用分配进程内序号，独立于线上消息标识。
  static uint64_t nextUserCallId() {
    // 所有上下文共用从零开始的原子计数器。
    static std::atomic_uint64_t counter = {0};
    // 取递增前的值即可区分并发调用，无需借此同步其他请求数据。
    return counter.fetch_add(1, std::memory_order_relaxed);
  }

  // 将本次调用及可选的直接父调用编号拼成可读标识。
  std::string userCall() const {
    // 只有提供父上下文时才读取它的调用编号。
    if (parentRequest) {
      // 父编号在前，便于把子调用关联回来源。
      return fmt::format("{}/{}", parentRequest->userCallId, userCallId);
    } else {
      // 顶层调用直接使用自己的十进制编号。
      return folly::to<std::string>(userCallId);
    }
  }

 public:
  // 方法类别在本次调用的各轮重试中保持不变。
  const StorageClient::MethodType methodType;
  // 请求身份按值保存，独立于调用者传入的引用。
  const flat::UserInfo userInfo;

 private:
  // 其余标签引用都从这里取得，声明顺序决定初始化顺序。
  const RequestTagSets &tagSets_;  // must be declared before the tag set references below

 public:
  // 方法级汇总使用此引用，不按用户拆分。
  const monitor::TagSet &requestTagSet;
  // 用户级并发、操作量和总耗时共用此标签。
  const monitor::TagSet &userTagSet;
  // 发送路径遇到仅 RDMA 标志时选择这组标签。
  const monitor::TagSet &rdmaTxTagSet;
  // 仅内联或没有传输标志字段的请求用这组标签计时。
  const monitor::TagSet &inlineTxTagSet;
  // 有传输标志字段但未指定单一方式时归入这一组。
  const monitor::TagSet &mixedTxTagSet;
  // 可空的借用指针，非空时须在重建调试标志前保持有效。
  const DebugOptions *debugOptions_;
  // 客户端持有配置，上下文本身不复制整份配置。
  const StorageClient::Config &clientConfig;
  // 合批参数包含此开关，拉取策略不同的读请求不能合入同一批。
  const bool enableBatchReadRDMAPull;
  // 写请求构造时据此设置 CHECK_RDMA_BUFFER 协议标志。
  const bool enableWriteRDMABufferCheck;

  // 本地日志用它关联同一次用户调用拆出的多个批次和重试。
  uint64_t userCallId;
  // 发送前由重试循环更新，读合批也要求轮次一致。
  uint32_t retryCount;
  // 允许经只读上下文使用可变调试状态，重试前再从选项恢复。
  mutable DebugFlags debugFlags;
  // 当前投递使用的超时时长，由发送路径复制进网络选项。
  Duration requestTimeout;
  // 并发批次原子累加字节数，合并读在校验数据前把整批成功项的长度记到发送者名下。
  std::atomic_size_t userCallBytes = 0;

  // 作用域结束时归还本次调用占用的一个并发计数。
  monitor::ScopedCounterWriter<monitor::DistributionRecorder> userCalls;
  // 记录上下文存续期间占用的操作数，单项先完成不会提前扣减。
  monitor::ScopedCounterWriter<monitor::DistributionRecorder> pendingOps;
  // 析构时自动上报从构造到结束的累计延迟。
  monitor::ScopedLatencyWriter overallLatency;

  // 顶层调用可为空，非空时仅借用父上下文来格式化调用标识。
  ClientRequestContext *parentRequest;
};

}  // namespace hf3fs::storage::client
