#pragma once

#include "common/net/IOWorker.h"
#include "common/net/Transport.h"
#include "common/net/Waiter.h"
#include "common/net/WriteItem.h"
#include "common/net/sync/ConnectionPool.h"
#include "common/serde/ClientContext.h"
#include "common/serde/MessagePacket.h"
#include "common/serde/RequestUserInfo.h"
#include "common/serde/Serde.h"
#include "common/serde/Service.h"
#include "common/utils/Duration.h"

namespace hf3fs::serde {

// 为生成的 RPC 发送接口保存连接来源、同一端点的候选地址和可更新的选项。
class ClientContext {
 public:
  // destAddrs may contain multiple equivalent addresses that all point to the same
  // server; the net layer picks a healthy one and fails over between them.
  // 异步客户端从 IOWorker 获取连接，允许在同一服务端的候选地址间选择。
  ClientContext(net::IOWorker &ioWorker,
                net::AddressList destAddrs,
                const folly::atomic_shared_ptr<const net::CoreRequestOptions> &options)
      // 借用工作器，调用完成前由外层客户端维持其寿命。
      : connectionSource_(&ioWorker),
        // 接管本端点的地址列表，供获取连接和超时探测使用。
        destAddrs_(std::move(destAddrs)),
        // 引用共享配置槽，每次调用开始时重新读取快照。
        options_(options) {}

  // 同步客户端独占借出的套接字，完整收发后再还给连接池。
  ClientContext(net::sync::ConnectionPool &connectionPool,
                net::AddressList destAddrs,
                const folly::atomic_shared_ptr<const net::CoreRequestOptions> &options)
      // 记录同步池来源，使异步入口可以识别误用。
      : connectionSource_(&connectionPool),
        // 保存规范顺序的候选地址，同步入口使用首项。
        destAddrs_(std::move(destAddrs)),
        // 同步调用也在开始时读取最新的默认选项。
        options_(options) {}

  // Bind calls to an existing transport. Optional addresses identify the peer for
  // connection negotiation without acquiring another transport for each RPC.
  // 将探测或反向请求固定到已有传输，调用者应持有连接直到调用结束。
  ClientContext(const net::TransportPtr &tr, net::AddressList destAddrs = {});

  // 协议模板固定方法标识和收发类型，调用者可逐次覆盖选项并接收时间记录。
  template <NameWrapper kServiceName,
            NameWrapper kMethodName,
            class Req,
            class Rsp,
            uint16_t ServiceID,
            uint16_t MethodID>
  CoTryTask<Rsp> call(const Req &req,
                      const net::UserRequestOptions *customOptions = nullptr,
                      Timestamp *timestamp = nullptr) {
    // 可选输出指针由调用方持有，用于区分未交付和可能已发出的操作。
    auto *mayHaveBeenSent = customOptions ? customOptions->mayHaveBeenSent : nullptr;
    // 构包与获取连接前先清零，早期失败可确认没有交给传输层。
    if (mayHaveBeenSent) *mayHaveBeenSent = false;
    // 以获取语义读出共享配置并复制，避免单次覆盖影响其他并发调用。
    auto options = *options_.load(std::memory_order_acquire);
    // 未传单次选项时完全沿用本次快照。
    if (customOptions != nullptr) {
      // 只合并调用方明确设置的可选字段。
      options.merge(*customOptions);
    }

    // 等待项随协程帧存活，保存响应缓冲、状态和唤醒信号。
    net::Waiter::Item item;
    // 在发送前按分片加锁登记等待项引用，确保快速响应也能找到它。
    uint64_t uuid = net::Waiter::instance().bind(item);

    // 未提供外部输出时可用本地对象承接时间统计。
    Timestamp ts;
    // A UID-scheduled RPC needs its timeout on the wire even when timing metrics are disabled.
    // 只按请求类型和正超时决定是否强制带时间戳，无需知道服务端是否启用了按用户排队。
    const bool includeTimeout = RequestUserInfo<Req>::kSupported && options.timeout > 0_ns;
    // 调度、慢调用日志或指标任一需要时间字段时补齐缺省输出。
    if ((includeTimeout || options.logLongRunningThreshold != 0_ms || options.reportMetrics) && timestamp == nullptr) {
      // 指向协程内对象，等待网络期间仍然有效。
      timestamp = &ts;
    }

    // 单调计时覆盖编码、获取连接和等待响应，供超预算诊断。
    auto startTime = RelativeTime::now();

    // 借用请求对象构造发送形态，写项生成时才编码字段。
    MessagePacket packet(req);
    // 让服务端响应带回刚登记的等待项编号。
    packet.uuid = uuid;
    // 用协议服务号选中远端传输类型对应的服务槽。
    packet.serviceId = ServiceID;
    // 由服务内方法号决定接收方解码请求时使用的类型。
    packet.methodId = MethodID;
    // 标记为请求，使对端 Processor 进入分发路径。
    packet.flags = EssentialFlags::IsReq;
    // 压缩级别非零时才向服务端声明压缩需求。
    if (options.compression) {
      // 请求服务端按自身配置选择响应压缩级别和阈值。
      packet.flags |= EssentialFlags::UseCompress;
      // 只有开启载荷模式时才声明可独立解压内部结果。
      if (options.compression.payloadOnly) {
        // Ask the server to compress only the response payload (and declare that we can decompress
        // it). Servers unaware of this flag fall back to whole-packet compression (UseCompress).
        // 此位只协商响应格式，请求本身仍可由 SerdeBuffer 整包压缩。
        packet.flags |= EssentialFlags::CompressPayload;
      }
    }
    // 根据客户端配置允许存储端回写前申请传输额度。
    if (options.enableRDMAControl) {
      // 设置控制位，实际是否申请还取决于服务端配置。
      packet.flags |= EssentialFlags::ControlRDMA;
    }
    // 有调用方输出或内部统计需求时才把时间字段写进包。
    if (timestamp != nullptr) {
      // 以客户端当前 UTC 微秒数初始化调用起点。
      packet.timestamp = Timestamp{UtcClock::now().time_since_epoch().count()};
      // 把本次完整超时时长换成线上微秒数，供对端按本地收包时刻计算。
      packet.timestamp->timeout = options.timeout.asUs().count();
    }

    // 将请求序列化成独立写项，之后传输层无需再引用请求对象。
    auto writeItemResult = net::WriteItem::createMessage(packet, options);
    // 超大消息等构包错误发生在发送前，此时等待项已登记。
    if (UNLIKELY(!writeItemResult)) {
      // 通过失败通知摘除等待项，避免表中残留即将销毁的引用。
      net::Waiter::instance().sendFail(uuid);
      // 将具体编码错误交还调用者，保留未发送标记。
      co_return makeError(std::move(writeItemResult.error()));
    }
    // 接管写项，后续将其移入传输的写列表。
    auto writeItem = std::move(*writeItemResult);
    // 写项也保存关联号，供传输绑定连接或报告某笔发送失败。
    writeItem->uuid = uuid;
    // 在转移缓冲所有权前记录请求长度，供完成后统计。
    auto requestLength = writeItem->buf->length();
    // 常规异步客户端先用工作器取得可用连接。
    if (LIKELY(std::holds_alternative<net::IOWorker *>(connectionSource_))) {
      // Prevent sending to invalid address (0.0.0.0:0)
      // 空候选列表无法选址，后续超时分支也需要安全访问首地址。
      if (UNLIKELY(destAddrs_.empty())) {
        // 撤销前面登记的等待项，不启动响应计时。
        net::Waiter::instance().sendFail(uuid);
        // 以发送失败告知上层没有可用的目标地址。
        co_return MAKE_ERROR_F(RPCCode::kSendFailed, "Try to send to addr 0");
      }

      // Two-phase send: first acquire a ready transport, then send on it.
      // The acquire and response phases intentionally each use the full timeout.
      // 从连接来源中取出已确认类型的工作器。
      auto *ioWorker = std::get<net::IOWorker *>(connectionSource_);
      // 用完整预算等待可用传输，等待响应时还会重新计时。
      auto acquireResult = co_await ioWorker->acquireTransport(destAddrs_, options.timeout);
      // 取连接失败时请求仍未交付，允许调用者据此判断重试。
      if (UNLIKELY(acquireResult.hasError())) {
        // 从等待表移除尚未绑定传输的请求。
        net::Waiter::instance().sendFail(uuid);
        // 透传获取连接的具体错误，不把它改成响应超时。
        co_return makeError(std::move(acquireResult.error()));
      }
      // 持有可用连接直到本次交付结束。
      auto transport = std::move(acquireResult.value());
      // Once handed off, concurrent writers may already have taken the request
      // even if send() returns a failure list. Never downgrade this observation.
      // 交付前保守置位，即使随后返回失败也无法据此断言对端未执行。
      if (mayHaveBeenSent) *mayHaveBeenSent = true;
      // send 先入队再检查失效位，返回的列表只含当时还能取出的可重试项，可能为空。
      auto failList = transport->send(net::WriteList(std::move(writeItem)));
      // 获取成功后连接仍可能失效，必须检查发送返回值。
      if (UNLIKELY(failList.has_value())) {
        // Transport was invalidated right after acquire — send failed.
        // 让失败路径与并发响应竞争摘取等待项，已摘除时不会重复通知。
        net::Waiter::instance().sendFail(uuid);
        // 此处不把失败列表交给 retryAsync，返回 kSendFailed 时仍保留可能已发送的标记。
        co_return makeError(Status(RPCCode::kSendFailed, "transport invalidated after acquire"));
      }
    // 绑定已有传输的调用必须沿指定连接发出，不能另选地址。
    } else if (std::holds_alternative<net::Transport *>(connectionSource_)) {
      // 直接发送同样在移交前更新可能已发送标记。
      if (mayHaveBeenSent) *mayHaveBeenSent = true;
      // 返回的写列表析构时会为残留请求通知发送失败，此处统一等候等待项完成。
      std::get<net::Transport *>(connectionSource_)->send(net::WriteList(std::move(writeItem)));
    } else {
      // 同步连接池不能执行该异步协议，先清理已登记的引用。
      net::Waiter::instance().sendFail(uuid);
      // 将错误入口选择报告为内部使用错误，并带上服务与方法号。
      co_return MAKE_ERROR_F(StatusCode::kFoundBug,
                             "Sync client call async method: service id {}, method id {}",
                             ServiceID,
                             MethodID);
    }

    // 从登记时另计响应期限，Waiter 将时长截到整毫秒，先到的响应可使到期查表落空。
    net::Waiter::instance().schedule(uuid, options.timeout);
    // 响应、超时或发送失败取得等待项后写入结果并唤醒，迟到响应按编号丢弃。
    co_await item.baton;

    // 恢复时计算自构包前开始的总等待跨度，包含取连接耗时。
    auto elapsed = RelativeTime::now() - startTime;
    // 达到配置预算再加一百毫秒时额外记录超出部分。
    if (options.timeout + 100_ms <= elapsed) {
      // 每种方法实例只构造一次可读的服务与方法组合名。
      static const auto methodName = fmt::format("{}::{}",
                                                 static_cast<std::string_view>(kServiceName),
                                                 static_cast<std::string_view>(kMethodName));
      // 用固定方法标签复用同一组延迟统计。
      static const auto tags = monitor::TagSet::create(monitor::TagKey::kInstance, methodName);
      // 仅报告减去一次超时预算后的差值，不改变调用结果。
      reportClientStuck(tags, elapsed - options.timeout);
    }

    // 等待失败时没有可供解析的正常响应，先处理连接再返回。
    if (UNLIKELY(!item.status)) {
      // 仅工作器管理的超时进入连接处置，传输故障清理也可能产生此状态。
      if (item.status.code() == RPCCode::kTimeout && std::holds_alternative<net::IOWorker *>(connectionSource_)) {
        // Since we acquire a ready connection before sending, a timeout here
        // means the server is genuinely unresponsive. Close the transport and
        // check connections to clean up any broken state.
        // 定时到期和断链清理都能产生 kTimeout，单凭状态码无法断定服务端没有执行。
        auto *ioWorker = std::get<net::IOWorker *>(connectionSource_);
        // 优先使用实际发送地址，没有传输记录时退回候选首地址。
        auto checkAddr = item.transport ? item.transport->serverAddr() : destAddrs_.front();
        // 尚无绑定的传输就无法关闭具体连接，后面仍可按地址检查。
        if (!item.transport) {
          XLOGF(INFO, "req timeout but no transport");
        // 是否关闭由本次选项决定，依赖单边访问隔离的调用需等待关闭。
        } else if (options.closeTransportOnTimeout) {
          XLOGF(INFO, "req timeout and close transport {}", fmt::ptr(item.transport.get()));
          // closeIB() invalidates the transport with reason kError, so tryToCleanUp
          // also marks the RDMA path (remote NIC) as failed and reconnects prefer
          // another NIC; no explicit path marking is needed here.
          // RDMA 路径等连接读写收尾及 IB 套接字关闭，TCP 路径的 closeIB 直接返回。
          co_await item.transport->closeIB();
          // Deprioritize this address so that subsequent acquires of a multi-address
          // endpoint prefer a sibling address of the same server.
          // 降低该地址在后续多地址连接选择中的优先级。
          ioWorker->markAddressFailure(checkAddr);
        } else {
          // Two-sided message RPC: keep the transport to avoid reconnect storms against a
          // busy server. A dead QP is still detected by the liveness probe below.
          XLOGF(INFO, "req timeout and keep transport {}", fmt::ptr(item.transport.get()));
        }
        // 有完整端点身份时按端点检查，保留连接的策略也会走到这里。
        if (item.transport && !item.transport->endpoint().empty()) {
          // 零时长禁用空闲淘汰，仍检查该组 RDMA 连接的状态。
          ioWorker->checkConnections(item.transport->endpoint(), Duration::zero());
        } else {
          // Without an outgoing endpoint identity, retain address-based checking.
          // 缺少端点信息时按先前选定的单个地址发起检查。
          ioWorker->checkConnections(checkAddr, Duration::zero());
        }
      }
      // 处置完连接后返回等待状态，此层不会自动重放业务请求。
      co_return makeError(std::move(item.status));
    }

    // The payload may be compressed on its own (payload-only compression, see
    // EssentialFlags::CompressPayload). Decompress it into a local buffer before deserialization;
    // the buffer must outlive the deserialized response for the same reason `item.buf` does.
    // 默认直接借用等待项持有的接收缓冲，避免复制普通载荷。
    std::string_view payload = item.packet.payload;
    // 单独持有解压结果，保证下方解码时视图仍然有效。
    std::string decompressedPayload;
    // 以响应实际标记为准，请求开启压缩也可能收到未压缩结果。
    if (UNLIKELY(item.packet.compressPayload())) {
      // 只解压载荷内的结果字节，外层报文已由 Processor 解析。
      auto decompressResult = decompressPayload(payload, decompressedPayload);
      // 压缩数据损坏时不能继续按业务结果解释。
      if (UNLIKELY(!decompressResult)) {
        XLOGF(ERR, "decompress rsp payload error: {}", decompressResult.error());
        // 等待项有关联传输时才有可隔离的连接。
        if (item.transport) {
          // 标记该连接失效，防止后续调用继续复用异常传输。
          item.transport->invalidate();
        }
        // 透传响应校验错误，跳过结果解码和成功路径统计。
        co_return makeError(std::move(decompressResult.error()));
      }
      // 将后续输入切换到解压后的原始编码字节。
      payload = decompressedPayload;
    }

    // 先建立占位错误，解码成功后才能得到对端实际返回的分支。
    Result<Rsp> rsp = makeError(StatusCode::kUnknown);
    // 按方法响应类型解码完整 Result，业务失败也可正常解码。
    auto deserializeResult = serde::deserialize(rsp, payload);
    // 协议解码错误与成功解出的业务错误走不同路径。
    if (UNLIKELY(!deserializeResult)) {
      XLOGF(ERR, "deserialize rsp error: {}", deserializeResult.error());
      // 只有保存了发送连接才能针对该传输执行失效处理。
      if (item.transport) {
        // 响应格式异常时将原连接移出可复用状态。
        item.transport->invalidate();
      }
      // 向调用者返回解析错误，避免把占位状态误作服务端结论。
      co_return makeError(std::move(deserializeResult.error()));
    }
    // 本地有接收位置且对端回传了记录时才补全时间线。
    if (timestamp != nullptr && item.packet.timestamp.has_value()) {
      // 取回服务端各阶段和客户端收包时写入的时间点。
      *timestamp = *item.packet.timestamp;
      // 响应解码完成后记录本地结束点，包含唤醒后的处理开销。
      timestamp->clientWaked = UtcClock::now().time_since_epoch().count();
    }
    // 慢调用阈值为零表示关闭，启用后总耗时达到阈值即记录分段信息。
    if (options.logLongRunningThreshold != 0_ms && timestamp->totalLatency() >= options.logLongRunningThreshold) {
      XLOGF(WARNING,
            "req takes too long, total {}, server {}, network {}, queue {}\ndetails {}",
            timestamp->totalLatency(),
            timestamp->serverLatency(),
            timestamp->networkLatency(),
            timestamp->queueLatency(),
            serde::toJsonString(*timestamp));
    }
    // 仅在配置要求且存在时间记录对象时汇总本次 RPC。
    if (timestamp && options.reportMetrics) {
      // 用协议名区分不同服务下的同名方法。
      static const auto methodName = fmt::format("{}::{}",
                                                 static_cast<std::string_view>(kServiceName),
                                                 static_cast<std::string_view>(kMethodName));
      // 缓存指标标签，避免每次完成调用都重建标签集合。
      static const auto tags = monitor::TagSet::create(monitor::TagKey::kInstance, methodName);
      // 联合时间线、发送前保存的长度和接收缓冲长度上报。
      reportMetrics(tags, timestamp, requestLength, item.buf->length());
    }
    // 直接交付对端的成功值或业务错误，由上层决定是否重试。
    co_return rsp;
  }

  // 同步入口在一条独占连接上连续收发，依靠读写顺序对应响应。
  template <NameWrapper kServiceName,
            NameWrapper kMethodName,
            class Req,
            class Rsp,
            uint16_t ServiceID,
            uint16_t MethodID>
  Result<Rsp> callSync(const Req &req,
                       const net::UserRequestOptions *customOptions = nullptr,
                       Timestamp *timestamp = nullptr) {
    // 复制当前客户端选项，后续阻塞期间保持本次策略不变。
    auto options = *options_.load(std::memory_order_acquire);
    // 有调用级配置时才覆盖默认字段。
    if (customOptions != nullptr) {
      // 合并超时和编码等参数，此路径不写异步发送观察指针。
      options.merge(*customOptions);
    }

    // 为未传时间戳指针但需要携带预算的同步调用保留栈上空间。
    Timestamp ts;
    // 与异步入口一致，按用户调度且有正预算时需要时间字段。
    const bool includeTimeout = RequestUserInfo<Req>::kSupported && options.timeout > 0_ns;
    // 统计配置也可触发携带时间记录，显式传入的输出位置优先。
    if ((includeTimeout || options.logLongRunningThreshold != 0_ms || options.reportMetrics) && timestamp == nullptr) {
      // 使用本地临时对象接收回传时间。
      timestamp = &ts;
    }

    // 建连另有 tcp_connect_timeout，后续收发若需等待，都从构包前的同一起点扣减预算。
    auto startTime = RelativeTime::now();

    // 将请求对象借给同步编码器，无需注册异步等待项。
    MessagePacket packet(req);
    // 写入服务表索引，供远端选择实现。
    packet.serviceId = ServiceID;
    // 用方法号确定远端的请求解析器。
    packet.methodId = MethodID;
    // 这里只设置请求方向，不额外声明响应压缩或 RDMA 控制。
    packet.flags = EssentialFlags::IsReq;
    // 需要时间记录时才初始化包尾的可选字段。
    if (timestamp != nullptr) {
      // 记录同步请求开始构包的客户端时间。
      packet.timestamp = Timestamp{UtcClock::now().time_since_epoch().count()};
      // 将预算换算为微秒，供排队端检查过期。
      packet.timestamp->timeout = options.timeout.asUs().count();
    }
    // 使用系统分配器生成带帧头的连续发送缓冲。
    auto buff = net::SerdeBuffer::create<MessagePacket<Req>, net::SystemAllocator<>>(packet, options);
    // 编码失败就返回，此时尚未占用池中连接。
    RETURN_ON_ERROR(buff);

    // acquire connection.
    // 同步收发要求连接池，不能直接使用异步工作器或借用的传输。
    if (UNLIKELY(!std::holds_alternative<net::sync::ConnectionPool *>(connectionSource_))) {
      // 来源不匹配时以连接失败结束。
      return makeError(RPCCode::kConnectFailed);
    }
    // The sync client always uses the first address in canonical order.
    // 取出同步池，后续借出和归还使用相同地址键。
    auto connectionPool = std::get<net::sync::ConnectionPool *>(connectionSource_);
    // 调用方需保证地址列表非空，同步路径只向首地址借连接。
    auto acquireConnectionResult = connectionPool->acquire(destAddrs_.front());
    // 池中无可复用连接且新建失败时无法继续收发。
    if (UNLIKELY(!acquireConnectionResult)) {
      // 将底层获取失败统一映射为连接失败。
      return makeError(RPCCode::kConnectFailed);
    }

    // 独占套接字直到归还，后续早退会随局部所有者销毁而关闭。
    auto conn = std::move(acquireConnectionResult.value());
    // 按共同起点发送整帧，写失败时不把连接放回池中。
    RETURN_AND_LOG_ON_ERROR(conn->sendSync((*buff)->buff(), (*buff)->length(), startTime, options.timeout));

    // 先接收固定长度帧头，从中取得后续需要读取的字节数。
    net::MessageHeader header;
    // 等待完整帧头，超时或读错立即返回。
    RETURN_AND_LOG_ON_ERROR(
        conn->recvSync(folly::MutableByteRange{reinterpret_cast<uint8_t *>(&header), net::kMessageHeaderSize},
                       startTime,
                       options.timeout));
    // 按帧头声明的正文长度分配一段连续接收区。
    auto rspBuff = net::IOBuf::createCombined(header.size);
    // 把这段空间计入缓冲有效长度，随后由同步读取填充。
    rspBuff->append(header.size);
    // 使用同一超时起点读满正文，半帧失败时丢弃连接。
    RETURN_AND_LOG_ON_ERROR(
        conn->recvSync(folly::MutableByteRange{rspBuff->writableData(), header.size}, startTime, options.timeout));

    // 接收形态只解析通用字段，载荷视图继续借用 rspBuff。
    MessagePacket recv;
    // 同步路径直接解码正文，未经过异步 Processor 的帧校验和整包解压。
    RETURN_AND_LOG_ON_ERROR(
        serde::deserialize(recv, std::string_view(reinterpret_cast<const char *>(rspBuff->buffer()), header.size)));

    // 默认把报文中指向接收区的视图作为解码输入。
    std::string_view payload = recv.payload;
    // 为可能单独压缩的载荷提供覆盖后续解码过程的存储。
    std::string decompressedPayload;
    // 根据响应位判断内部字节是否需要解压。
    if (UNLIKELY(recv.compressPayload())) {
      // 解压错误直接返回，此时连接尚未归还。
      RETURN_AND_LOG_ON_ERROR(decompressPayload(payload, decompressedPayload));
      // 后续业务解码只读取已还原的结果字节。
      payload = decompressedPayload;
    }

    // 用初始错误占位，等待解码器恢复具体响应分支。
    Result<Rsp> rsp = makeError(StatusCode::kUnknown);
    // 解码失败会提前丢弃连接，成功解出的业务错误仍允许连接复用。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(rsp, payload));
    // 时间戳输出和对端字段都存在时才写入结果。
    if (timestamp != nullptr && recv.timestamp.has_value()) {
      // 复制响应带回的请求和服务端时间点。
      *timestamp = *recv.timestamp;
      // 同步路径只补解码结束时间，没有经过 Processor 采样的 clientReceived。
      timestamp->clientWaked = UtcClock::now().time_since_epoch().count();
    }
    // 完整解析后按原地址把套接字交回池中，供下一笔调用借用。
    connectionPool->restore(destAddrs_.front(), std::move(conn));
    // 将协议中的业务结果交给同步调用者。
    return rsp;
  }

  // Return the first address of the endpoint in canonical order.
  // 返回规范顺序的首地址，要求端点非空，不代表异步实际选中的地址。
  net::Address addr() const { return destAddrs_.front(); }

  // Return all equivalent addresses of the endpoint.
  // 借用本上下文保存的候选列表，调用者需遵守上下文寿命。
  const net::AddressList &addrs() const { return destAddrs_; }

 private:
  // Decompress a payload-only-compressed response payload (see EssentialFlags::CompressPayload) into
  // `out`. Returns an error if the compressed bytes are corrupted.
  // 两种收发路径共用载荷解压接口，成功后 out 持有可解码的原文。
  static Result<Void> decompressPayload(std::string_view payload, std::string &out);

  // 按方法标签和可选时间线汇总耗时，两个长度参数均以字节计。
  static void reportMetrics(const monitor::TagSet &tags, Timestamp *ts, uint64_t requestSize, uint64_t responseSize);

  // 记录超过一次配置预算的差值，由异步恢复路径调用。
  static void reportClientStuck(const monitor::TagSet &tags, Duration duration);

  // 三种连接来源互斥且均为借用，外层所有者须覆盖调用等待期。
  std::variant<net::IOWorker *, net::sync::ConnectionPool *, net::Transport *> connectionSource_;
  // 保存同一端点的等价地址，直接绑定传输时允许为空。
  net::AddressList destAddrs_{};
  // 借用可原子替换的配置槽，每次调用只读取一次共享快照。
  const folly::atomic_shared_ptr<const net::CoreRequestOptions> &options_;
};

}  // namespace hf3fs::serde
