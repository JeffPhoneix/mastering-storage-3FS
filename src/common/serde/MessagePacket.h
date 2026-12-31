#pragma once

#include <type_traits>

#include "common/serde/Serde.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"

namespace hf3fs::serde {

// 二进制请求和响应共用这组位标记，收包方先判方向再解释压缩位。
enum EssentialFlags : uint16_t {
  // 置位时 Processor 分发给服务，清零时按关联号交给 Waiter。
  IsReq = (1 << 0),
  // 客户端请求启用响应压缩，实际级别与阈值由服务端配置决定。
  UseCompress = (1 << 1),
  // 允许存储端在批量回写前通过原连接反向申请传输额度。
  ControlRDMA = (1 << 2),
  // In a request: the client asks the server to compress only the response *payload* (the serialized
  // response object inside the payload table) instead of the whole MessagePacket, and declares that
  // it is able to decompress such responses. Clients set it together with UseCompress so that servers
  // unaware of this flag transparently fall back to whole-packet compression.
  // In a response: the payload table content is ZSTD-compressed; the receiver must decompress
  // `packet.payload` before deserializing the response object. Payload-only compression allows the
  // server to cache compressed payload bytes (see RoutingInfoSerdeCache) so it does not have to
  // re-compress the (per-request unique) packet for every response.
  // 请求声明支持单独解压载荷，响应置位才表示载荷确已压缩。
  CompressPayload = (1 << 3),
};

// 报文内的版本记录由响应沿用，分发时仍按服务号和方法号查表。
struct Version {
  // 主版本占一个字节，默认随空版本初始化为零。
  SERDE_STRUCT_FIELD(major, uint8_t{});
  // 次版本与主版本分字段编码。
  SERDE_STRUCT_FIELD(minor, uint8_t{});
  // 补丁号保留版本的第三个分量。
  SERDE_STRUCT_FIELD(patch, uint8_t{});
  // 附带的三十二位哈希随版本回传，此处不参与载荷校验。
  SERDE_STRUCT_FIELD(hash, uint32_t{});
};

// 发送时借用业务对象，直到序列化器把对象写入报文。
template <class T>
struct PointerWrapper {
 public:
  // 默认构造尚未绑定对象，不能直接交给解引用的编码入口。
  PointerWrapper() = default;
  // 从只读引用取得地址，不接管对象所有权。
  explicit PointerWrapper(const T &t)
      : t(&t) {}
  // 指针只在本地使用，线上写入的是所指对象的内容。
  const T *t = nullptr;
};

// A payload that has already been serialized into binary bytes. The held bytes are exactly the
// content that `PointerWrapper<T>::serialize` would emit between `tableBegin`/`tableEnd`, i.e. the
// result of `serde::serialize(*t)` (optionally ZSTD-compressed when the packet carries the
// CompressPayload flag). This allows a pre-serialized (and cached) response payload to be spliced
// into a MessagePacket without re-serializing the underlying object. The per-request packet header
// fields (uuid/timestamp/...) are still serialized fresh.
// 让已编码的路由缓存与普通响应共用外层报文格式。
struct RawPayload {
  // 默认视图为空，构造时无需分配字节缓冲。
  RawPayload() = default;
  // 借用调用方提供的连续字节，压缩状态由外层标记表达。
  explicit RawPayload(std::string_view bytes)
      : bytes(bytes) {}
  // 只包含载荷表内部数据，表长度由发送端另行写入。
  std::string_view bytes;
};

// 接收时先保留原始视图，发送时按类型选择预编码字节或业务对象指针。
template <class T>
using Payload = std::conditional_t<std::is_same_v<T, Void>,
                                   std::string_view,
                                   std::conditional_t<std::is_same_v<T, RawPayload>, RawPayload, PointerWrapper<T>>>;

// 跨端携带各阶段的微秒时间点，分段耗时只对同一端的时钟做差。
struct Timestamp {
  // 服务端耗时从拆包后算到响应序列化，包含排队和业务执行。
  auto serverLatency() const { return Duration(std::chrono::microseconds{serverSerialized - serverReceived}); }
  // 客户端请求序列化后到响应收包间的跨度还包含取连接等等待。
  auto inflightLatency() const { return Duration(std::chrono::microseconds{clientReceived - clientSerialized}); }
  // 扣除服务端耗时后得到剩余往返开销，其中仍可能包含本地等待。
  auto networkLatency() const { return inflightLatency() - serverLatency(); }
  // 排队耗时包含预解码，不含普通路径的解码，进入 call 前就被拒绝的请求没有采样 serverWaked。
  auto queueLatency() const { return Duration(std::chrono::microseconds{serverWaked - serverReceived}); }
  // 从客户端构造请求时间戳算到响应解码后补记唤醒时间。
  auto totalLatency() const { return Duration(std::chrono::microseconds{clientWaked - clientCalled}); }

  // ClientContext 开始构包时记录客户端起点。
  SERDE_STRUCT_FIELD(clientCalled, int64_t{});
  // SerdeBuffer 在请求编码完成后直接回填到发送缓冲。
  SERDE_STRUCT_FIELD(clientSerialized, int64_t{});
  // Processor 在识别出请求时记录本机接收时间。
  SERDE_STRUCT_FIELD(serverReceived, int64_t{});
  // CallContext 进入具体方法的调用模板时记录，早于普通路径解码。
  SERDE_STRUCT_FIELD(serverWaked, int64_t{});
  // 业务协程返回 Result 后才更新，方法内直发的缓存响应已在此前封包。
  SERDE_STRUCT_FIELD(serverProcessed, int64_t{});
  // 响应编码后由 SerdeBuffer 回填，早于可选的整包压缩。
  SERDE_STRUCT_FIELD(serverSerialized, int64_t{});
  // 异步客户端解完外层包后、通知 Waiter 前采样，同步调用不补这个时间点。
  SERDE_STRUCT_FIELD(clientReceived, int64_t{});
  // 调用方解码结果后在本地补齐最后一个时间点。
  SERDE_STRUCT_FIELD(clientWaked, int64_t{});
  // 客户端声明的微秒预算，服务端仅对正值从本地收包时刻计时。
  SERDE_STRUCT_FIELD(timeout, int64_t{});
};

// 用同一套字段封装请求与响应，默认模板供接收方延迟解码载荷。
template <class T = Void>
struct MessagePacket {
  // 仅接收形态允许空构造，随后由反序列化填充字段。
  MessagePacket()
    requires(std::is_same_v<T, Void>)
  = default;
  // 发送形态在构包时就绑定本次请求、响应或原始字节。
  explicit MessagePacket(const T &req)
      : payload(req) {}

  // 收包分流和序列化时间戳回填都依赖此方向位。
  bool isRequest() const { return flags & EssentialFlags::IsReq; }
  // 服务端据此决定是否装入响应压缩配置。
  bool useCompress() const { return flags & EssentialFlags::UseCompress; }
  // StorageOperator 结合申请超时配置判断是否先发送控制 RPC。
  bool controlRDMA() const { return flags & EssentialFlags::ControlRDMA; }
  // 在客户端解码响应时决定是否先解压内层字节。
  bool compressPayload() const { return flags & EssentialFlags::CompressPayload; }

  // 异步调用绑定的等待项编号，响应原样带回以匹配本地协程。
  SERDE_STRUCT_FIELD(uuid, uint64_t{});
  // 在当前传输类型对应的服务表中定位实现对象。
  SERDE_STRUCT_FIELD(serviceId, uint16_t{});
  // 在选定服务内部查找方法，编号允许存在空洞。
  SERDE_STRUCT_FIELD(methodId, uint16_t{});
  // 位集合独立于网络帧头中的整包压缩信息。
  SERDE_STRUCT_FIELD(flags, uint16_t{});
  // 应答沿用请求版本，未赋值时使用各分量的零值。
  SERDE_STRUCT_FIELD(version, Version{});
  // 收包后的视图依赖接收缓冲，Processor 或 Waiter 必须同时保留它。
  SERDE_STRUCT_FIELD(payload, Payload<T>{});
  // SerdeBuffer 从正文末尾回退 sizeof(Timestamp) 原位写时间，依赖此字段位于包尾。
  SERDE_STRUCT_FIELD(timestamp, std::optional<Timestamp>{});
};

}  // namespace hf3fs::serde

// 普通发送对象的专用编码规则，接收形态另用字符串视图。
template <class T>
  requires(!std::is_same_v<T, hf3fs::Void>)
struct hf3fs::serde::SerdeMethod<hf3fs::serde::PointerWrapper<T>> {
  // 二进制输出给业务对象加一层可按长度跳过的载荷表。
  static void serialize(const hf3fs::serde::PointerWrapper<T> &payload, auto &out) {
    // 记录表起点，等对象编码完成后才能确定实际长度。
    auto size = out.tableBegin(false);
    // 按对象自身的协议递归写入，调用方须保证绑定对象仍存活。
    serde::serialize(*payload.t, out);
    // 封闭表并写回长度，使接收方能直接取得内部视图。
    out.tableEnd(size);
  }

  // 可读输出直接展示业务对象，省去二进制表的边界信息。
  static void serializeReadable(const hf3fs::serde::PointerWrapper<T> &payload, auto &out) {
    // 将所指内容交给当前可读格式的序列化器。
    serde::serialize(*payload.t, out);
  }

  // 借用的只读指针没有接收对象的存储空间。
  static Result<Void> deserialize(hf3fs::serde::PointerWrapper<T> &, auto &) {
    // 拒绝向发送包装器解码，接收方应使用默认报文形态。
    return makeError(StatusCode::kSerdeNotContainer);
  }
};

// 预编码载荷复用普通对象的表边界，避免再次编码缓存内容。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::serde::RawPayload> {
  // Only binary serialization is supported. The held bytes are the already-serialized content of the
  // payload object; here we just wrap them in a table (length-prefixed), exactly mirroring the binary
  // output of `PointerWrapper<T>::serialize`.
  // 写入已经完成序列化或压缩的字节序列。
  static void serialize(const hf3fs::serde::RawPayload &payload, auto &out) {
    // 编译期限制输出器必须支持二进制写入。
    static_assert(
        requires { typename std::decay_t<decltype(out)>::is_binary_out; },
        "RawPayload only supports binary serialization");
    // 记录追加前的输出大小，结束时用大小差编码表长度。
    auto size = out.tableBegin(false);
    // 原样追加指定字节数，避免再套字符串长度前缀。
    out.append(payload.bytes.data(), payload.bytes.size());
    // 用实际追加长度闭合载荷表，压缩时对应压缩后的大小。
    out.tableEnd(size);
  }

  // 原始字节包装仅服务于发送，接收由外层报文提供视图。
  static Result<Void> deserialize(hf3fs::serde::RawPayload &, auto &) {
    // 对误用的解码调用明确返回不支持的容器错误。
    return makeError(StatusCode::kSerdeNotContainer);
  }
};
