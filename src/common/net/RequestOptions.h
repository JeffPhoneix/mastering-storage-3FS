#pragma once

#include <utility>

#include "common/serde/Serde.h"
#include "common/utils/Duration.h"
#include "common/utils/Size.h"

namespace hf3fs::net {

// 异步调用默认给获取连接和发送后等待应答各一秒，两阶段分别计时。
constexpr Duration kClientRequestDefaultTimeout = 1000_ms;
// 零时长关闭慢请求日志，不影响单独启用的延迟统计。
constexpr Duration kClientRequestLogLongRunningThreshold = 0_ms;
// 发送队列提取可重试请求时默认允许在首次发送后再试一次。
constexpr uint32_t kDefaultMaxRetryTimes = 1;

// 同一组选项描述压缩级别、触发大小和响应压缩范围。
struct CompressionOptions {
  // 客户端按级别是否非零设置请求包的压缩协商标志。
  operator bool() const noexcept { return level; }
  // 整包压缩比较 SerdeBuffer 的分配容量，单独压缩响应载荷则比较序列化后的载荷字节数。
  bool enable(size_t size) const noexcept { return level && size >= threshold; }
  // 零级别关闭压缩，即使大小超过阈值也不压缩。
  SERDE_STRUCT_FIELD(level, 0u);
  // 默认零字节门槛让启用压缩的消息无需再满足最小长度。
  SERDE_STRUCT_FIELD(threshold, 0_B);
  // Compress only the message payload (the serialized request/response object) instead of the whole
  // MessagePacket. On the client this asks the server to send payload-compressed responses (see
  // serde::EssentialFlags::CompressPayload), which lets the server cache the compressed payload bytes
  // instead of compressing each per-request packet. Old servers ignore the flag and fall back to
  // whole-packet compression, so enabling this is always safe.
  // 异步客户端在级别非零时用此位请求只压缩响应载荷，请求本身仍按整包决定是否压缩。
  SERDE_STRUCT_FIELD(payloadOnly, false);
};

// 单次调用只填写要覆盖的选项，缺省项沿用客户端快照。
struct UserRequestOptions {
  // 覆盖本次等待预算，携带时间戳时还会按微秒写入请求。
  SERDE_STRUCT_FIELD(timeout, std::optional<Duration>{});
  // 指定本次发送失败后的重试上限，显式给零可禁用重发。
  SERDE_STRUCT_FIELD(sendRetryTimes, std::optional<uint32_t>{});
  // 按整组覆盖压缩策略，可用零级别取消默认压缩。
  SERDE_STRUCT_FIELD(compression, std::optional<CompressionOptions>{});
  // 调整本次调用记录慢请求所需的最短耗时。
  SERDE_STRUCT_FIELD(logLongRunningThreshold, std::optional<Duration>{});
  // 控制本次是否采集并报告请求时间指标。
  SERDE_STRUCT_FIELD(reportMetrics, std::optional<bool>{});
  // 大对象可选择先计算序列化长度再分配缓冲。
  SERDE_STRUCT_FIELD(largeObjectSerialization, std::optional<bool>{});
  // 指定此次等待超时后是否关闭关联连接。
  SERDE_STRUCT_FIELD(closeTransportOnTimeout, std::optional<bool>{});

 public:
  // Local-only observation for asynchronous ClientContext::call(). False means
  // the request was never handed to a transport; true is deliberately
  // conservative, including send failures and lost replies. The pointed-to
  // value must outlive the call. It is not serialized or retained by WriteItem.
  // 异步调用开始时清零，在调用 Transport::send 前置真，即使发送立即失败也不会改回。
  bool *mayHaveBeenSent = nullptr;
};

// 客户端复制默认选项再合并调用参数，消息构造和超时处理共用这份副本。
struct CoreRequestOptions {
  // 逐项检查是否提供了覆盖值，布尔值为假和数值为零都算显式设置。
  void merge(const UserRequestOptions &o) {
    // 调用方提供预算时才替换客户端默认时长。
    if (o.timeout) {
      timeout = o.timeout.value();
    }
    // 区分没有设置重试次数和明确禁止重试。
    if (o.sendRetryTimes) {
      sendRetryTimes = o.sendRetryTimes.value();
    }
    // 指定压缩选项后同时替换级别、门槛与载荷模式。
    if (o.compression) {
      compression = o.compression.value();
    }
    // 允许调用方用零阈值单独关闭本次慢请求日志。
    if (o.logLongRunningThreshold) {
      logLongRunningThreshold = o.logLongRunningThreshold.value();
    }
    // 显式关闭上报时仍需覆盖原先启用的设置。
    if (o.reportMetrics) {
      reportMetrics = o.reportMetrics.value();
    }
    // 只有指定序列化策略的调用才改变预分配行为。
    if (o.largeObjectSerialization) {
      largeObjectSerialization = o.largeObjectSerialization.value();
    }
    // 保留调用方为本次缓冲复用约束选择的超时策略。
    if (o.closeTransportOnTimeout) {
      closeTransportOnTimeout = o.closeTransportOnTimeout.value();
    }
  }

  // 支持提取用户信息的请求只要预算为正就会携带时间戳，服务端仅对换算后仍为正的微秒值判过期。
  SERDE_STRUCT_FIELD(timeout, kClientRequestDefaultTimeout);
  // 只限制写队列从失败连接提取请求的次数，首次取到连接后 send 立即退回写链时，异步调用直接报发送失败。
  SERDE_STRUCT_FIELD(sendRetryTimes, kDefaultMaxRetryTimes);
  // 默认级别为零，客户端不主动请求压缩响应。
  SERDE_STRUCT_FIELD(compression, CompressionOptions{});
  // 启用后在请求包中设置 ControlRDMA 标志，单次合并不改动此项。
  SERDE_STRUCT_FIELD(enableRDMAControl, false);
  // 非零阈值让客户端保留时间戳以比较端到端耗时。
  SERDE_STRUCT_FIELD(logLongRunningThreshold, kClientRequestLogLongRunningThreshold);
  // 启用后即使没有传入时间戳，调用也会准备计时信息。
  SERDE_STRUCT_FIELD(reportMetrics, false);
  // When enabled, the serialization buffer is pre-allocated with the exact size required so that
  // serializing a large object avoids reallocation and the extra memory copies it incurs.
  // 开启时先测量大小，减少大消息序列化过程中扩容和复制的开销。
  SERDE_STRUCT_FIELD(largeObjectSerialization, false);
  // Whether a request timeout closes the underlying transport (IB QP). Legacy one-sided
  // RDMA needs this fence before client buffers can be reused. It can be disabled for
  // two-sided RPCs, or protocols with their own buffer protection (RDMA pull and storage
  // write/update with CHECK_RDMA_BUFFER). Late responses are dropped by the waiter, avoiding
  // reconnect storms. StorageMessenger derives and overrides this option per request,
  // including pure-message/inline exemptions; see its timeout policy and rollback switch.
  // Keeping the transport also skips timeout-driven address failure marking, but
  // checkConnections() still verifies liveness on every timeout.
  // 经 IOWorker 等待应答超时且仍绑定连接时，默认等待 closeIB 并标记地址失败，closeIB 对非 RDMA 连接直接返回。
  SERDE_STRUCT_FIELD(closeTransportOnTimeout, true);
};

}  // namespace hf3fs::net
