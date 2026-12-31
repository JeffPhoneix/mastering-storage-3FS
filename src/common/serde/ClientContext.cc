#include "common/serde/ClientContext.h"

#include "common/net/RequestOptions.h"
#include "common/utils/ZSTD.h"

namespace hf3fs::serde {
namespace {

// 从构包前计到等待协程恢复，超过一次超时预算至少 100 毫秒才记录差值。
monitor::LatencyRecorder clientStuckLatency("NetClient.client_stuck_latency");

// 客户端用响应带回的两个服务端时间点统计服务端耗时。
monitor::LatencyRecorder &getServerLatencyRecorder() {
  static monitor::LatencyRecorder recorder("NetClient.server_latency");
  return recorder;
}

// 汇总客户端构包起点至响应解码完成的总时长。
monitor::LatencyRecorder &getTotalLatencyRecorder() {
  static monitor::LatencyRecorder recorder("NetClient.total_latency");
  return recorder;
}

// 收集扣除服务端耗时后的在途时间，包含连接等候等开销。
monitor::LatencyRecorder &getNetworkLatencyRecorder() {
  static monitor::LatencyRecorder recorder("NetClient.network_latency");
  return recorder;
}

// 汇总请求在服务端进入方法执行前的调度耗时。
monitor::LatencyRecorder &getQueueLatencyRecorder() {
  static monitor::LatencyRecorder recorder("NetClient.queue_latency");
  return recorder;
}

// 请求按 SerdeBuffer 的帧长计数，包含固定帧头和实际发送的正文。
monitor::CountRecorder &getRequestThroughputRecorder() {
  static monitor::CountRecorder recorder("NetClient.request_throughput");
  return recorder;
}

// 响应按 Processor 交给等待项的正文长度计数，整包压缩已解开，单独压缩的载荷仍按压缩长度计。
monitor::CountRecorder &getResponseThroughputRecorder() {
  static monitor::CountRecorder recorder("NetClient.response_throughput");
  return recorder;
}

// 统计从客户端开始构包到请求编码完成的时间。
monitor::LatencyRecorder &getClientPreSendLatencyRecorder() {
  static monitor::LatencyRecorder recorder("NetClient.client_pre_send_latency");
  return recorder;
}

// 统计收包后恢复调用协程并解码结果所用的时间。
monitor::LatencyRecorder &getClientPostRecvLatencyRecorder() {
  static monitor::LatencyRecorder recorder("NetClient.client_post_recv_latency");
  return recorder;
}

// 直接绑定连接时借用进程级默认配置，避免引用临时选项。
const folly::atomic_shared_ptr<const net::CoreRequestOptions> kDefaultOptions{
    std::make_shared<net::CoreRequestOptions>()};

}  // namespace

// 供反向控制调用和连接探测复用指定传输，调用方需持有强引用。
ClientContext::ClientContext(const net::TransportPtr &tr, net::AddressList destAddrs)
    // 仅保存裸地址，不增加传输的引用计数。
    : connectionSource_(tr.get()),
      // 可选地址列表标识对端，实际发送仍使用绑定的传输。
      destAddrs_(std::move(destAddrs)),
      // 单次调用可以在默认快照上覆盖超时等参数。
      options_(kDefaultOptions) {}

// 将仅压缩载荷的响应解到调用者提供的字符串，供后续解码借用。
Result<Void> ClientContext::decompressPayload(std::string_view payload, std::string &out) {
  // 先根据输入帧估算解压空间，避免把压缩长度当作原文长度。
  auto bound = ZSTD_decompressBound(payload.data(), payload.size());
  // 上界计算本身可能返回错误编码，须在分配前检查。
  if (UNLIKELY(ZSTD_isError(bound))) {
    // 把无法取得解压上界的响应归为校验失败并保留 ZSTD 诊断。
    return MAKE_ERROR_F(RPCCode::kVerifyResponseFailed,
                        "get decompress bound of rsp payload failed: {}",
                        ZSTD_getErrorName(bound));
  }
  // 扩展可写区到估算上界，成功后再缩到实际长度。
  out.resize(bound);
  // 从接收视图读取压缩数据，将原文写进独立缓冲。
  auto ret = ZSTD_decompress(out.data(), bound, payload.data(), payload.size());
  // 检查解压器返回的是有效字节数还是错误。
  if (UNLIKELY(ZSTD_isError(ret))) {
    // 损坏的压缩内容不能交给 Result 反序列化器。
    return MAKE_ERROR_F(RPCCode::kVerifyResponseFailed, "decompress rsp payload failed: {}", ZSTD_getErrorName(ret));
  }
  // 去除上界中未使用的空间，使解码器只看到有效原文。
  out.resize(ret);
  // 通知调用方可以将载荷视图切换到输出字符串。
  return Void{};
}

// 按调用方法标签汇总分段耗时和本次请求、响应的缓冲字节数。
void ClientContext::reportMetrics(const monitor::TagSet &tags,
                                  Timestamp *ts,
                                  uint64_t requestSize,
                                  uint64_t responseSize) {
  // 缺少阶段记录时跳过耗时计算，仍可统计数据量。
  if (ts) {
    // 用客户端两端采样值计算整个调用耗时。
    getTotalLatencyRecorder().addSample(ts->totalLatency(), tags);
    // 服务端区间包含等待工作协程和响应构包时间。
    getServerLatencyRecorder().addSample(ts->serverLatency(), tags);
    // 从客户端在途区间中扣除服务端内部跨度。
    getNetworkLatencyRecorder().addSample(ts->networkLatency(), tags);
    // 单独观察服务端收包后到进入分发之间的排队成本。
    getQueueLatencyRecorder().addSample(ts->queueLatency(), tags);
    // 用客户端编码结束时间减去调用起点，按微秒转换。
    getClientPreSendLatencyRecorder().addSample(
        Duration(std::chrono::microseconds(ts->clientSerialized - ts->clientCalled)),
        tags);
    // 以收包时间为起点，统计调用协程恢复和响应解码的合计耗时。
    getClientPostRecvLatencyRecorder().addSample(
        Duration(std::chrono::microseconds(ts->clientWaked - ts->clientReceived)),
        tags);
  }

  // 发送缓冲已移交传输层，使用调用方预先保存的长度。
  getRequestThroughputRecorder().addSample(requestSize, tags);
  // 响应大小采用接收缓冲长度，单独解压的临时字符串不计入。
  getResponseThroughputRecorder().addSample(responseSize, tags);
}

// 按方法归集超过预算的时长，帮助定位客户端迟迟未恢复的调用。
void ClientContext::reportClientStuck(const monitor::TagSet &tags, Duration duration) {
  // 这里的 duration 已扣除一次配置超时，不能当作总延迟。
  clientStuckLatency.addSample(duration, tags);
}

}  // namespace hf3fs::serde
