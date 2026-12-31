#pragma once

#include <algorithm>
#include <fmt/format.h>
#include <memory>
#include <optional>
#include <utility>

#include "common/net/AccessControlList.h"
#include "common/net/Transport.h"
#include "common/net/ib/IBSocket.h"
#include "common/serde/MessagePacket.h"
#include "common/serde/RequestUserInfo.h"
#include "common/serde/Service.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Size.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Tracing.h"
#include "common/utils/VersionInfo.h"
#include "common/utils/ZSTD.h"

namespace hf3fs::serde {

// 承接服务端一次调用，串联权限复查、方法执行和二进制响应发送。
class CallContext {
 public:
  // 统一分发入口以当前上下文为接收者，方法类型由绑定阶段固化。
  using MethodType = CoTask<void> (CallContext::*)();
  // 框架错误先经此成员函数转换，再编码到响应的错误分支。
  using OnErrorType = Status (CallContext::*)(Status);
  // 排队任务将已解码对象与调度键一起保留到执行或丢弃。
  struct PreparedRequest {
    // 有值才走按用户分组的队列，零也是有效用户编号。
    std::optional<uint32_t> uid;
    // 擦除请求类型时保留对应删除函数，任务释放时仍能正确析构。
    std::unique_ptr<void, void (*)(void *)> request;
  };
  // 准备阶段返回空值表示已走错误路径，Processor 应停止入队。
  using RequestPreparer = std::optional<PreparedRequest> (*)(CallContext &);
  // 一个方法表项同时描述最终执行入口与可选的提前解码步骤。
  struct Method {
    // 未绑定编号默认走无效方法处理，避免解引用空函数指针。
    MethodType handler = &CallContext::invalidId;
    // 未提供准备函数时，由实际执行的协程自行解码。
    RequestPreparer prepare = nullptr;
  };
  // 这是按服务号选出的运行时记录，将擦除类型的实例和调用规则放在一起。
  struct ServiceWrapper {
    // 通过十六位方法号取得常驻的分发表项。
    using MethodGetter = const Method &(*)(uint16_t);
    // 入口鉴权只需方法号，尚不必解析请求体。
    using AccessChecker = MethodAccess (*)(uint16_t);
    // 请求级判断额外接收实例和对应方法的已解码对象地址。
    using DynamicChecker = MethodAccess (*)(void *, uint16_t, const void *);
    // 未注册的服务也能查到安全的默认表项。
    MethodGetter getter = &CallContext::invalidServiceId;
    // false = the service opted out with `kAccessControl = false` and bypasses the
    // peer-IP whitelist entirely, even for kDenied peers (e.g. IBConnect: connection
    // setup must always succeed; the RPCs running over the established connection are
    // still checked, with the GID IP available on RDMA transports). Defaults to true
    // so unknown service ids stay subject to the whitelist.
    // 保持默认检查时，未知服务号也要先经过对端白名单。
    bool accessControl = true;
    // Method-level classification table; nullptr only for unknown service ids (treated
    // as Read; the kDenied check above still applies).
    // 未知服务在二进制入口按读检查，显式退出白名单的服务跳过该检查，但经 HTTP 仍需管理权限。
    AccessChecker access = nullptr;
    // Request-level checker for dynamic methods (optional, only used for Dynamic
    // methods called by non-admin peers): returns the access level the deserialized
    // request requires.
    // 仅在需要依参数判权时调用，注册器优先绑定实现类的检查逻辑。
    DynamicChecker dynamicAccess = nullptr;
    // 未安装服务自定义钩子时原样保留框架状态。
    OnErrorType onError = &CallContext::serviceOnError;
    // 从注册表借用的实现地址，只有绑定成功的方法才会还原它。
    void *object = nullptr;
    // 与实现实例共享控制块，指针值本身可以为空。
    std::shared_ptr<void *> alive = nullptr;
  };

  // `receivedAt` is the steady-clock time at which the request was received by the server
  // (defaults to now for contexts created right at receive time, e.g. refusals and HTTP).
  // A steady clock is used for expiry decisions so they are immune to both client/server
  // clock skew and realtime (UtcClock) jumps.
  // 由 Processor 传入包、传输、注册项和收包时刻，排队场景沿用最初的时间。
  CallContext(MessagePacket<> &packet,
              net::TransportPtr tr,
              ServiceWrapper &service,
              RelativeTime receivedAt = RelativeTime::now())
      // 借用调用方的报文，以便分发期间直接补写各阶段时间点。
      : packet_(packet),
        // 持有传输引用，业务协程挂起后仍能沿原连接应答。
        tr_(std::move(tr)),
        // 引用已按服务号和传输类型选定的注册项。
        service_(service),
        // 保存单调时钟起点，重新构造执行上下文不会重置排队预算。
        receivedAt_(receivedAt) {}

  // 提供只读包头和载荷视图，供控制 RPC 等读取原请求编号。
  const auto &packet() { return packet_; }
  // 暴露当前传输的共享指针引用，便于业务访问同一条连接。
  auto &transport() const { return tr_; }
  // 允许 Processor 设置协商后的压缩参数，业务层还可选择大对象预分配。
  auto &responseOptions() { return responseOptions_; }
  // 只借用解码对象，PreparedJob 同时保留对象和其字段可能引用的收包缓冲，直至 handle 返回。
  void setPreparedRequest(const PreparedRequest &request) { preparedRequest_ = request.request.get(); }
  // 诊断和业务对端信息使用连接 IP，缺少传输时提供占位文本。
  std::string peer() { return LIKELY(tr_ != nullptr) ? tr_->peerIP().str() : std::string{"null"}; }

  // Whether this call is served over HTTP. On the HTTP path the response is produced by the caller
  // (the returned Result<Rsp> is serialized to JSON), NOT by writing to the transport. Methods that
  // would otherwise write the response themselves (e.g. via writeSerializedResponse) must not do so
  // for HTTP requests.
  // 管理服务据此跳过路由缓存的二进制直发路径。
  bool isHttp() const { return isHttp_; }
  // HTTP 分发在调用实现前置位，由外层负责写回 JSON。
  void setHttp(bool v) { isHttp_ = v; }

  // Steady-clock time elapsed since the server received this request.
  // 二进制入口从 Processor 解完外层报文时开始计时，预解码和排队都消耗同一份预算。
  Duration elapsedSinceReceived() const { return RelativeTime::now() - receivedAt_; }

  // Whether the client-side timeout budget of this request already elapsed on the server.
  // Business methods may poll this to abandon work whose result nobody is waiting for anymore.
  // Always false when the request carries no Timestamp (the client declared no timeout budget).
  // 允许业务在等待资源后自行复查，是否自动拒绝则另由配置控制。
  bool isExpired() const {
    // 只对携带正微秒预算的包启用过期判断。
    return packet_.timestamp && packet_.timestamp->timeout > 0 &&
           // 达到预算边界即过期，无需比较两台机器的绝对时间。
           elapsedSinceReceived().asUs().count() >= packet_.timestamp->timeout;
  }

  // 返回可供下游鉴权或传输继续使用的预算，区分无限制与已用尽。
  std::optional<Duration> remainingTime() const {
    // 无时间戳或非正超时均没有可扣减的服务端预算。
    if (!packet_.timestamp || packet_.timestamp->timeout <= 0) {
      // 调用方可在没有声明预算时自行选用本地上限。
      return std::nullopt;
    }
    // 将线上微秒数转换到本地时长类型。
    auto timeout = Duration(std::chrono::microseconds(packet_.timestamp->timeout));
    // 超出预算后统一返回零，避免下游把负时长当成其他策略。
    return std::max(Duration::zero(), timeout - elapsedSinceReceived());
  }

  // When set, call<F>() refuses an already-expired request with RPCCode::kRequestExpired right
  // before invoking the service method (as late as possible, so the decision uses the freshest
  // clock reading). Set by net::Processor from its `reject_expired_requests` config.
  // 按 Processor 配置决定进入业务方法前是否拒绝已过期的请求。
  void setRejectExpired(bool v) { rejectExpired_ = v; }

  // Access level of the current connection's peer IP (set by Processor at the
  // request entry, used for access control).
  // 保存入口计算的有效权限，HTTP 路径还会叠加自身的权限上限。
  void setPeerAccessLevel(net::AccessLevel level) { peerAccessLevel_ = level; }
  // 供需要了解本次入口判定的服务读取权限快照。
  net::AccessLevel peerAccessLevel() const { return peerAccessLevel_; }

  // Request-level access control shared by the serde and HTTP paths: for a Dynamic
  // method called by a non-admin peer, ask the service's dynamicAccess checker (after
  // deserialization) which access level this particular request requires, and match
  // it against the peer's level. Returns Void{} when the request is allowed, or the
  // denial error.
  // 用与方法号匹配的请求对象完成静态分类无法决定的权限检查。
  Result<Void> checkDynamicRequest(uint16_t methodId, const void *req) const {
    // 管理员无需再细分请求，没有动态检查器时也跳过此阶段。
    if (peerAccessLevel_ == net::AccessLevel::kAdmin || service_.dynamicAccess == nullptr ||
        // 没有权限分类器或方法已静态分类时沿用入口结论。
        service_.access == nullptr || service_.access(methodId) != MethodAccess::Dynamic) {
      // 返回成功表示这一步没有额外拒绝条件。
      return Void{};
    }
    // 将实现实例、协议编号和已解码参数一起交给注册的检查器。
    switch (service_.dynamicAccess(service_.object, methodId, req)) {
      // 入口已经拦截被禁止的对端，剩余调用者均可读。
      case MethodAccess::Read:
        // 本次参数只要求读取，无需再检查连接是否可写。
        return Void{};
      // 对需要写权限的具体参数再次核对连接级别。
      case MethodAccess::Write:
        // 管理员已提前放行，正常入口到这里时只有只读对端需要拒绝。
        if (peerAccessLevel_ != net::AccessLevel::kRO) {
          // 允许通过入口的可写对端继续执行。
          return Void{};
        }
        // 将只读限制单独编码，便于客户端与普通拒绝区分。
        return makeError(
            StatusCode::kReadOnlyMode,
            fmt::format("Access control: read-only peer denied write request {}.{}", packet_.serviceId, methodId));
      // 具体请求要求管理员时，当前非管理员调用者不能继续。
      case MethodAccess::Admin:
      // 未预期的分类也按权限不足拒绝，避免遗漏分支放行。
      default:
        // Admin — or anything unexpected (fail closed): only the admin whitelist may
        // issue this request, and the peer is not admin here.
        // 错误详情带服务号和方法号，供二进制和 HTTP 两条路径复用。
        return makeError(
            StatusCode::kAccessDenied,
            fmt::format("Access control: non-admin peer denied admin request {}.{}", packet_.serviceId, methodId));
    }
  }

  // Processor 完成入口检查后等待所选方法的整个分发流程。
  CoTask<void> handle() {
    // 在已选定的服务内用报文方法号查表，未命中也有默认处理器。
    auto method = service_.getter(packet_.methodId).handler;
    // 以当前上下文执行成员协程，等待期间调用方仍须保留包和接收缓冲。
    co_await (this->*method)();
  }

  // 未登记的服务、方法空槽和越界编号共用这一入口。
  CoTask<void> invalidId() {
    XLOGF(INFO, "method {}:{} not found!", packet_.serviceId, packet_.methodId);
    // 通过统一错误路径回送无效方法号，不尝试解析未知请求。
    onError(makeError(RPCCode::kInvalidMethodID));
    // 已经交给错误应答路径，无需再查找其他服务或方法。
    co_return;
  }

  // 在编译期把反射条目转换成运行时可直接调用的表项。
  template <class F>
  static constexpr Method bindMethod() {
    // 将实际请求类型、实现类和成员指针固化在 call 的模板实例中。
    Method method{.handler = &CallContext::call<F>};
    // 这里只登记能力，Processor 选中启用按用户排队的专用池时才调用准备函数。
    if constexpr (RequestUserInfo<typename F::ReqType>::kSupported) {
      // 准备函数与最终调用使用相同的 F，保证擦除后的对象类型一致。
      method.prepare = &CallContext::prepareRequest<F>;
    }
    // 普通方法保留空准备入口，仍可直接执行。
    return method;
  }

  // 处理一次二进制方法调用，业务返回的 Result 决定正常回包内容。
  template <class F>
  CoTask<void> call() {
    // 没有时间记录的请求无需补写调度时间。
    if (packet_.timestamp) {
      // 在解码或复用请求前标记进入执行阶段，供客户端计算排队耗时。
      packet_.timestamp->serverWaked = UtcClock::now().time_since_epoch().count();
    }
    // 普通路径用协程内的可选对象承载请求，预解码路径无需再构造一份。
    std::optional<typename F::ReqType> decoded;
    // 按注册时的同一方法描述恢复任务借出的请求指针。
    auto *request = static_cast<typename F::ReqType *>(preparedRequest_);
    // 没有经过准备阶段时才从包内字节解码。
    if (request == nullptr) {
      // 就地构造具体请求，使其跨越后面的业务等待。
      decoded.emplace();
      // 按当前方法的请求类型解释接收缓冲中的载荷。
      auto deserializeResult = serde::deserialize(*decoded, packet_.payload);
      // 解析失败时不能把部分填充的对象交给服务。
      if (UNLIKELY(!deserializeResult)) {
        // 清除错误载荷视图并尝试回复校验错误。
        onDeserializeFailed();
        // 错误路径已经负责回包，立即终止分发。
        co_return;
      }
      // 让两条路径共用下方的权限检查和业务调用。
      request = &*decoded;
    }
    // 借用确定有效的请求，所有者仍是本协程或外层任务。
    auto &req = *request;

    // Request-level access control: for Dynamic methods called by non-admin peers,
    // decide the required access level after deserialization.
    // 预解码路径出队后先由 Processor 复查入口权限，再在这里用请求参数复查动态权限。
    if (auto res = checkDynamicRequest(F::id, &req); UNLIKELY(!res)) {
      // 由服务错误钩子决定最终回包状态，默认保留具体拒绝原因。
      onError(makeError(std::move(res.error())));
      // 拒绝后不调用业务成员，避免产生受限操作的副作用。
      co_return;
    }

    // Refuse an already-expired request at the last possible moment (right before invoking the
    // method): the client has given up on it, so processing it would be wasted work.
    // 仅在启用自动拒绝时执行最后一次预算检查，覆盖解码和鉴权耗时。
    if (UNLIKELY(rejectExpired_ && isExpired())) {
      // 走服务端过期应答，向调用者说明方法尚未执行。
      onExpired();
      // 预算用尽后不再进入可能修改状态的业务代码。
      co_return;
    }

    // call method.
    // 用反射记录的实现类型还原注册表中的对象地址。
    auto obj = reinterpret_cast<typename F::Object *>(service_.object);
    // 等待实际成员协程，外层 Try 区分抛出的异常与业务返回的错误值。
    auto result = co_await folly::coro::co_awaitTry((obj->*F::method)(*this, req));
    // 异常走致命日志路径，普通 Result 错误仍可正常编码回包。
    if (UNLIKELY(result.hasException())) {
      XLOGF(FATAL,
            "Processor has exception: {}, request {}:{} {}",
            result.exception().what(),
            packet_.serviceId,
            packet_.methodId,
            serde::toJsonString(req));
      // 此分支没有可取的业务结果，不进入通用响应流程。
      co_return;
    }
    // 有时间记录时才补写方法结束时间。
    if (packet_.timestamp) {
      // 在业务返回后采样，若方法已直发响应，此更新不会进入已生成的包。
      packet_.timestamp->serverProcessed = UtcClock::now().time_since_epoch().count();
    }
    // The method may have already written the response itself (e.g. via writeSerializedResponse for a
    // cached/pre-serialized payload). In that case skip the normal response path.
    // 只有业务尚未自行发送时才由框架构造响应。
    if (!responded_) {
      // 取出完整 Result，成功值和业务错误都按相同的包协议发送。
      makeResponse(result.value());
    }
    // 此处结束的是分发协程，传输层仍可能正在写出应答。
    co_return;
  }

  // 将解码、权限和排队等框架错误汇入统一的响应入口。
  void onError(folly::Unexpected<Status> &&status) {
    // 先按服务约定转换状态，再用不含成功载荷的 Result 编码错误分支。
    makeResponse(Result<Void>(makeError((this->*service_.onError)(std::move(status.error())))));
  }

  // 默认钩子不改写状态码和诊断信息。
  Status serviceOnError(Status status) { return status; }

  // 为注册了 onError 的服务生成匹配统一签名的成员适配器。
  template <class Object, auto Method>
  Status customOnError(Status status) {
    // 用绑定时的实现类型取回服务实例。
    auto obj = reinterpret_cast<Object *>(service_.object);
    // 转移状态给实际钩子，由它决定最终发给客户端的错误。
    return (obj->*Method)(std::move(status));
  }

  // 解码失败时清空无效视图并回复请求校验错误。
  void onDeserializeFailed();

  // Reply with RPCCode::kRequestExpired (deliberately distinct from the client-generated
  // kTimeout) without invoking the service method.
  // 在可确认预算已耗尽时调用，生成错误信息需要包中的时间戳。
  void onExpired();

  // 返回本次调用独有的追踪点集合，允许业务追加阶段记录。
  tracing::Points &tracingPoints() { return tracingPoints_; }

  // 将一批单边读或写操作绑定到当前请求的 IB 连接。
  class RDMATransmission {
   public:
    // 调用方需提供带 IB 套接字的上下文，并为整批指定传输方向。
    RDMATransmission(CallContext &ctx, ibv_wr_opcode opcode)
        // 借用上下文以便额度申请能找回原请求和原连接。
        : ctx_(ctx),
          // 创建批次时固定套接字与操作码，追加缓冲时尚未提交。
          batch_(ctx_.tr_->ibSocket(), opcode) {}

    // 描述一段远端区域与一个本地缓冲的对应关系。
    Result<Void> add(const net::RDMARemoteBuf &remoteBuf, net::RDMABuf localBuf) {
      // 将地址与长度校验交给批次，失败状态由调用者处理。
      return batch_.add(remoteBuf, localBuf);
    }

    // 批次按 max_sge 分组并持有本地缓冲句柄，后续组校验失败不会撤销已加入的组。
    Result<Void> add(net::RDMARemoteBuf remoteBuf, std::span<net::RDMABuf> localBufs) {
      // 传递远端描述副本，让批次按分段推进远端位置。
      return batch_.add(std::move(remoteBuf), localBufs);
    }

    // 在真正提交前反向请求额度，申请失败只记录而不向上返回错误。
    CoTask<void> applyTransmission(Duration timeout);

    // See net::IBSocket::RDMAReqBatch::post for the timeout semantics.
    // 零超时不设截止时间，超时扫描尝试将队列对置为错误后仍须等待已提交操作的完成通知。
    CoTryTask<void> post(Duration timeout = Duration::zero()) { return batch_.post(timeout); }

    // 以累积的本地缓冲字节数为额度申请提供依据。
    size_t totalBytes() const { return batch_.totalBytes(); }

   private:
    // 传输对象不能比发起它的调用上下文活得更久。
    CallContext &ctx_;
    // 保存本批操作与缓冲描述，提交等待结束前不得销毁或复用。
    net::IBSocket::RDMAReqBatch batch_;
  };

  // 以本机为发起方，从对端内存读取到本地。
  RDMATransmission readTransmission() { return RDMATransmission{*this, IBV_WR_RDMA_READ}; }
  // 以本机为发起方，将本地数据写回对端，例如批量读返回数据。
  RDMATransmission writeTransmission() { return RDMATransmission{*this, IBV_WR_RDMA_WRITE}; }

  // Write a response whose payload has already been serialized into binary bytes. `payloadBytes` must
  // be exactly the binary serialization of the response object (e.g. serde::serialize(Result<Rsp>)),
  // i.e. the content the normal payload table holds. The per-request packet header (uuid/timestamp/
  // version/...) is still built fresh here, and the whole packet is compressed as usual on the wire
  // (unless the client asked for payload-only compression, in which case the packet is sent as is).
  //
  // After this call the framework will NOT additionally send a response for this request. Intended for
  // cached/pre-serialized payloads (see RoutingInfoSerdeCache).
  // 接受已编码的完整结果字节，路由缓存命中时可省去对象编码。
  void writeSerializedResponse(std::string_view payloadBytes) {
    // 以未压缩载荷构造本次响应，整包是否压缩仍由响应选项决定。
    sendResponse(RawPayload{payloadBytes}, /*payloadCompressed=*/false);
    // 标记已接管应答，即使发送准备失败也不再让框架重复发送。
    responded_ = true;
  }

  // Write a response whose payload bytes are the ZSTD-compressed binary serialization of the response
  // object. Only valid when the client asked for payload-only compression (it sent the
  // EssentialFlags::CompressPayload flag, i.e. responseOptions().compression.payloadOnly is set): the
  // response carries the CompressPayload flag so the client decompresses the payload before
  // deserializing it. Intended for cached pre-compressed payloads (see RoutingInfoSerdeCache), which
  // removes the per-request compression cost entirely.
  //
  // After this call the framework will NOT additionally send a response for this request.
  // 供已协商载荷压缩的调用直接复用缓存中的压缩结果。
  void writeCompressedPayloadResponse(std::string_view compressedPayloadBytes) {
    // 声明内部字节已压缩，接收方据此先解压再解码。
    sendResponse(RawPayload{compressedPayloadBytes}, /*payloadCompressed=*/true);
    // 阻止业务返回后再次按普通对象路径应答。
    responded_ = true;
  }

 private:
  // 未注册服务忽略方法号，所有编号均指向默认错误处理。
  static const Method &invalidServiceId(uint16_t) {
    // 静态表项保证返回引用长期有效，准备入口保持为空。
    static constexpr Method invalid;
    // 分发方取得同一无效方法入口，无需访问空实现。
    return invalid;
  }

  // 依据本次协商结果选择普通编码或独立压缩载荷。
  void makeResponse(const auto &payload) {
    // 只读取本次调用的响应选项，允许业务在回包前调整。
    const auto &compression = responseOptions_.compression;
    // 单独压缩模式还要求压缩级别非零。
    if (compression.payloadOnly && compression) {
      // 先生成内层对象字节，再按字节数判断是否值得压缩。
      makePayloadCompressedResponse(payload);
    } else {
      // 未协商仅压载荷时，SerdeBuffer 按分配容量判断是否整包压缩。
      sendResponse(payload, /*payloadCompressed=*/false);
    }
  }

  // Payload-only compression path: serialize the response object (exactly the content that
  // PointerWrapper<T> would emit inside the payload table), compress it when it reaches the
  // configured threshold, and splice the bytes into the packet as a RawPayload. The packet itself is
  // never compressed in this mode (see sendResponse).
  // 为未命中预压缩缓存的结果生成可单独解压的响应载荷。
  void makePayloadCompressedResponse(const auto &payload) {
    // 原始字节一直保留到压缩成功或回退发送完毕。
    std::string bytes;
    // 大对象先计算精确长度，减少序列化时扩容复制。
    if (responseOptions_.largeObjectSerialization) {
      // Pre-size the buffer to serialize large objects without reallocation.
      // 仅测量业务结果的编码大小，包头稍后单独添加。
      auto length = serde::serializeLength(payload);
      // 将目标字符串调整到可直接写入的长度。
      bytes.resize(length);
      // 把结果编码到预分配区域，后续用实际载荷长度判断阈值。
      serde::serializeToUserBuffer(payload, reinterpret_cast<uint8_t *>(bytes.data()), length);
    } else {
      // 普通对象直接取得序列化字节串。
      bytes = serde::serialize(payload);
    }
    // 按内层 Result 编码后的字节数判断阈值，外层包头和预留容量都不计入。
    if (responseOptions_.compression.enable(bytes.size())) {
      // 按输入长度计算输出上界，避免压缩过程中扩容。
      auto bound = ZSTD_compressBound(bytes.size());
      // 独立保存压缩输出，以便失败时仍能发送原始字节。
      std::string compressed;
      // 为压缩器提供完整上界对应的可写空间。
      compressed.resize(bound);
      // 使用本次响应协商的级别压缩内层字节。
      auto ret =
          ZSTD_compress(compressed.data(), bound, bytes.data(), bytes.size(), responseOptions_.compression.level);
      // 先排除错误编码，成功返回值才是压缩后的有效长度。
      if (LIKELY(!ZSTD_isError(ret))) {
        // 截去未使用的尾部，避免把预留空间计入载荷。
        compressed.resize(ret);
        // 把压缩字节和解压标记一起写入响应。
        sendResponse(RawPayload{compressed}, /*payloadCompressed=*/true);
        // 压缩结果已交付发送路径，跳过原文回退。
        return;
      }
      XLOGF(WARNING, "compress response payload failed: {}", ZSTD_getErrorName(ret));
    }
    // 未达阈值或压缩失败时发送原始载荷，清除解压标记。
    sendResponse(RawPayload{bytes}, /*payloadCompressed=*/false);
  }

  // 每次应答重新建立包头，将序列化失败作为可处理的结果返回。
  Result<net::WriteItemPtr> makeResponseItem(const auto &payload, bool payloadCompressed) {
    // 发送包装只在生成写项期间借用传入的业务结果或原始字节。
    MessagePacket send(payload);
    // 复制请求关联号，让对端 Waiter 找到唯一等待项。
    send.uuid = packet_.uuid;
    // 保留请求的服务编号，即使发送的是框架错误。
    send.serviceId = packet_.serviceId;
    // 回填原方法编号，使应答与请求的协议标识一致。
    send.methodId = packet_.methodId;
    // 响应不继承请求方向和控制位，只标记实际压缩过的载荷。
    send.flags = payloadCompressed ? EssentialFlags::CompressPayload : 0;
    // 沿用请求的版本记录，无需从缓存对象推导。
    send.version = packet_.version;
    // 带回当前已采样的时间点，编码器随后补写服务端序列化时间。
    send.timestamp = packet_.timestamp;
    // 在局部副本上改变压缩策略，保留原配置供错误回包复用。
    auto options = responseOptions_;
    // 已压缩或约定只压载荷时，即使本次回退原文也禁止整包压缩。
    if (payloadCompressed || options.compression.payloadOnly) {
      // In payload-only mode the payload is either already compressed or was judged not worth
      // compressing; never compress the whole packet again.
      // 清空传给网络编码器的压缩级别和阈值配置。
      options.compression = {};
    }
    // 同步生成拥有发送缓冲的写项，返回后不再依赖外部载荷视图。
    return net::WriteItem::createMessage(send, options);
  }

  // 准备写项失败时尝试一次较小的错误响应，避免递归构包。
  void sendResponse(const auto &payload, bool payloadCompressed) {
    // 先按实际载荷压缩状态编码目标结果。
    auto item = makeResponseItem(payload, payloadCompressed);
    // 包过大等编码失败时还没有向传输层交付原结果。
    if (UNLIKELY(!item)) {
      // 将首次构包错误改作应答内容，省去原来的业务载荷。
      Result<Void> error = makeError(std::move(item.error()));
      // 错误对象未经预压缩，重新构造时关闭载荷压缩标记。
      item = makeResponseItem(error, false);
      // 连错误包也无法生成时已没有可发送的写项。
      if (UNLIKELY(!item)) {
        XLOGF(ERR, "Failed to serialize RPC error response: {}", item.error());
        // 使当前连接失效，交由传输清理路径处理在途请求。
        tr_->invalidate();
        // 停止尝试，避免对失败结果继续取值。
        return;
      }
    }
    // 把写项所有权交给原传输，此处不等待对端接收或检查失败列表。
    tr_->send(net::WriteList(std::move(*item)));
  }

 private:
  // 为按用户调度提前完成解码与请求级鉴权，失败时由此处应答。
  template <class F>
  static std::optional<PreparedRequest> prepareRequest(CallContext &ctx) {
    // 选择与出队后 call 使用的同一请求类型。
    using Request = typename F::ReqType;
    // 独立分配对象，使其能够越过准备上下文的寿命随任务排队。
    auto request = std::make_unique<Request>();
    // 在提取用户字段前先验证整个请求是否能按协议还原。
    if (auto result = serde::deserialize(*request, ctx.packet().payload); UNLIKELY(!result)) {
      // 共用普通调用的解码失败处理，避免两条路径返回不同错误。
      ctx.onDeserializeFailed();
      // 空结果使 Processor 停止入队，局部智能指针释放请求。
      return std::nullopt;
    }
    // 在占用用户队列前排除当前无权执行的动态请求。
    if (auto result = ctx.checkDynamicRequest(F::id, request.get()); UNLIKELY(!result)) {
      // 将动态检查的具体拒绝状态返回给请求方。
      ctx.onError(makeError(std::move(result.error())));
      // 拒绝的请求不会进入队列，也不再由工作协程应答。
      return std::nullopt;
    }
    // 提取可选调度键，特化可以覆盖业务用户或返回无键结果。
    auto uid = requestUserUid(*request);
    // 将所有权交给任务并携带类型匹配的删除器，出队和丢弃都可正确释放。
    return PreparedRequest{uid, {request.release(), [](void *value) { delete static_cast<Request *>(value); }}};
  }

  // 报文及其载荷缓冲由外层处理协程或 PreparedJob 保持有效。
  MessagePacket<> &packet_;
  // 持有原连接，供响应写回和反向控制请求共同使用。
  net::TransportPtr tr_;
  // 借用服务注册表中的稳定槽位，包含实例及其调用规则。
  ServiceWrapper &service_;

  // 默认不限制权限，正常入口按当前连接和协议覆盖此值。
  net::AccessLevel peerAccessLevel_ = net::AccessLevel::kAdmin;  // unrestricted by default
  // 每次调用独立保存压缩与大对象编码策略。
  net::CoreRequestOptions responseOptions_;
  // 为当前调用保存业务追加的追踪信息。
  tracing::Points tracingPoints_;
  // 服务端单调时钟起点，独立于报文中的跨端统计时间。
  RelativeTime receivedAt_;
  // 可空的非拥有指针，为空时执行阶段自行解码。
  void *preparedRequest_ = nullptr;
  // 默认不在框架调用前拒绝过期，业务仍可主动查询预算。
  bool rejectExpired_ = false;
  // 置位只阻止框架再次应答，不能据此判断写项是否生成或对端是否收到。
  bool responded_ = false;
  // 默认走二进制协议，HTTP 入口会在调用实现前切换。
  bool isHttp_ = false;
};

}  // namespace hf3fs::serde
