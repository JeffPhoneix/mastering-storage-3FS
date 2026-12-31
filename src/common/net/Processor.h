#pragma once

#include <algorithm>
#include <atomic>
#include <fmt/format.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/ViaIfAsync.h>
#include <folly/lang/Align.h>
#include <functional>
#include <limits>
#include <mutex>
#include <thread>
#include <unordered_map>

#include "common/net/AccessControlList.h"
#include "common/net/MessageHeader.h"
#include "common/net/Network.h"
#include "common/net/Transport.h"
#include "common/net/Waiter.h"
#include "common/net/http/HttpParser.h"
#include "common/serde/CallContext.h"
#include "common/serde/MessagePacket.h"
#include "common/serde/Serde.h"
#include "common/serde/Services.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Uuid.h"
#include "common/utils/ZSTD.h"

namespace hf3fs::net {

// 网络工作器接收传输层交出的完整消息，再调用本组处理器。
class IOWorker;

// 在服务端分发二进制和 HTTP 请求，也将同一连接收到的响应交还本地等待者。
class Processor {
 public:
  // 每个处理器使用所属组的调度、压缩、鉴权和过期策略。
  struct Config : public ConfigBase<Config> {
    // TODO: directly use CoroutinesPool::Config
    // Admission limit for requests without a dedicated pool, compared against
    // all in-flight requests (pooled ones bypass the check but still count).
    // Must exceed the total capacity (coroutines + queue) of all dedicated
    // pools, or saturated pools alone can starve non-pooled admission.
    // 无专用池时用全部在途数作准入判断，专用池请求也占这个计数。
    CONFIG_HOT_UPDATED_ITEM(max_processing_requests_num, 4096ul);
    // 分发入口未使用此值限制并发，专用池的执行容量取自池自身的协程数配置。
    CONFIG_ITEM(max_coroutines_num, 256ul);
    // 当前请求是否进池取决于选池回调的返回值，分发入口不直接读取此开关。
    CONFIG_HOT_UPDATED_ITEM(enable_coroutines_pool, true);
    // 客户端允许压缩响应时采用的服务端压缩级别，零表示关闭。
    CONFIG_HOT_UPDATED_ITEM(response_compression_level, 1u);
    // 默认门槛为 128 KiB，整包比较分配容量，仅压缩载荷时比较编码后的载荷长度。
    CONFIG_HOT_UPDATED_ITEM(response_compression_threshold, 128_KB);
    // HTTP authentication token.  Every HTTP request must carry an
    // "Authorization: Bearer <token>" header that matches this value.
    // A non-empty default is provided so that HTTP API is never exposed
    // without authentication, even if the deployer forgets to configure it.
    // 非空时逐条校验 HTTP 请求头，显式配置为空会跳过令牌检查。
    CONFIG_HOT_UPDATED_ITEM(http_auth_token, std::string{"hf3fs-default-http-token"});
    // HTTP permission ceiling, intersected with the peer-IP ACL: ro / rw / admin.
    // 限制 HTTP 调用能取得的最高权限，默认只读。
    CONFIG_HOT_UPDATED_ITEM(http_access_level, std::string{"ro"}, [](const std::string &level) {
      // 配置校验只接受三个可映射到访问级别的字符串。
      return level == "ro" || level == "rw" || level == "admin";
    });
    // Refuse requests whose client-side timeout budget already elapsed on the server (e.g.
    // after a long queue wait): the client has given up on them, so processing them would be
    // wasted work.  The check runs as late as possible — right before the service method is
    // invoked (see serde::CallContext::call) — using a steady-clock receive time, and replies
    // with RPCCode::kRequestExpired (never kTimeout, so that it is distinguishable from a
    // client-generated timeout).
    // 启用后在业务调用前按服务端已耗时间拒绝超出预算的二进制请求。
    CONFIG_HOT_UPDATED_ITEM(reject_expired_requests, true);
    // Whether to unpack the message synchronously in the current thread instead
    // of dispatching unpackMsg to a thread pool via executor_.pickNext().add.
    // Defaults to false; setting it to true trades throughput for lower latency
    // and avoids queueing on the IO thread.  When false, the processor thread that
    // unpacks a batch also runs its last request instead of dispatching it again.
    // 决定整批解包留在接收线程还是交给处理线程，影响末条请求能否原地启动。
    CONFIG_HOT_UPDATED_ITEM(unpack_msg_in_current_thread, false);
    // Per-peer-IP whitelist access control (admin / ro / rw). Off by default, so
    // existing deployments are unaffected.
    // 白名单随处理器实例独立维护，服务组负责定期触发重载。
    CONFIG_OBJ(access_control, AccessControlList::Config);
  };

  // 将一次二进制调用的原始存储、包元数据和回包连接一起交给异步任务。
  struct Job {
    // 持有载荷视图指向的字节，直至请求不再使用这些数据。
    IOBufPtr buf;
    // 保存服务号、方法号和请求标识，载荷本身仍借用缓冲区。
    serde::MessagePacket<> packet;
    // 持有原连接供后续复查状态、鉴权和发送响应。
    TransportPtr tr;
  };

  // 借用服务表、执行器组和配置，并为本处理器构造独立的白名单。
  explicit Processor(serde::Services &serdeServices, CPUExecutorGroup &executor, const Config &config)
      : serdeServices_(serdeServices),
        executor_(executor),
        config_(config),
        accessControl_(config.access_control()) {}

  // 接收 Transport 已分离出残帧的完整消息批次，由解包阶段区分请求和响应。
  void processMsg(MessageWrapper wrapper, TransportPtr tr) {
    // The processing count is not read here: it is written by every request on the processor threads, and reading
    // it on the IO thread for each message is costly.  Over-limit requests are refused (and logged) in
    // tryToProcessSerdeRequest.
    // 按当前配置决定是否让接收线程承担校验和反序列化。
    if (config_.unpack_msg_in_current_thread()) {
      // 空执行器表明当前不在处理线程，末条普通请求也要另行调度。
      unpackMsg(wrapper, tr, nullptr);
    } else {
      // The processor thread that unpacks the batch also runs its last request, saving a second handoff.
      // 为整批消息选定一个处理执行器，末条普通请求可继续沿用它。
      auto &executor = executor_.pickNext();
      // 移交批次和连接的所有权，使接收线程返回后任务仍可安全访问二者。
      executor.add([this, &executor, wrapper = std::move(wrapper), tr = std::move(tr)]() mutable {
        // 将实际执行器传给解包逻辑，供后续判断是否需要再次投递。
        unpackMsg(wrapper, tr, &executor);
      });
    }
  }

  // Dispatch an HTTP request to a thread pool for processing.
  // 对已解析的 HTTP 请求先占用处理名额，再投递鉴权和路由协程。
  void processHttpMsg(http::HttpRequest request, TransportPtr tr) {
    // 一次读取停机位和在途数，作为首次尝试准入的依据。
    auto flags = flags_.load(std::memory_order_acquire);
    // 竞争失败时按更新后的快照重查停机状态和全局限额。
    while (!needRefuse(flags)) {
      // 只有快照仍匹配时才原子增加计数，避免并发请求同时取走最后一个名额。
      if (flags_.compare_exchange_weak(flags, flags + kCountInc)) {
        // 仅为成功占位的 HTTP 请求记录在途增量。
        addProcessingSample(1);
        // 请求和连接随协程移交处理线程，协程退出时负责归还名额。
        processHttpRequest(std::move(request), std::move(tr)).scheduleOn(&executor_.pickNext()).start();
        // 投递成功后由协程统一回包，不能再走下面的拒绝路径。
        return;
      }
    }
    // 未取得名额时按停止位区分停机和过载。
    auto reason = isStopped(flags) ? "server stopped" : "server overloaded";
    XLOGF_EVERY_MS(WARN,
                   1000,
                   "HTTP request rejected: peer {}, path {}, status 503, reason {}, processing {}",
                   tr->describe(),
                   httpLogPath(request.path),
                   reason,
                   processingRequestsNum(flags));
    // 未启动协程的请求直接发送 503，并要求写完后关闭连接。
    sendHttpError(tr, 503, "Service Unavailable", serde::toJsonString(http::HttpErrorBody{std::string(reason)}));
  }

  // Route requests to dedicated coroutine pools. Pooled requests bypass the
  // max_processing_requests_num check and use the pool's own admission limits.
  // 由业务服务器在接收请求前安装选池函数，返回空指针时走通用执行器。
  void setCoroutinesPoolGetter(auto &&g) { coroutinesPoolGetter_ = std::forward<decltype(g)>(g); }

  // Why a request was refused; reported in the refusal log/metrics.
  // 区分停止、全局上限和专用池拒收，顺序与实现中的名称数组一致。
  enum class RefuseReason { Stopped, Limit, PoolFull };

  // 在组开放监听前预热白名单，传入的组名在此处未参与规则选择。
  Result<Void> start(std::string_view = {}) {
    // Load the whitelist eagerly: without this, the first requests after startup would
    // race with the first load and be rejected by the fail-closed null snapshot. A
    // failed load is not fatal (allowed() keeps failing closed until a later reload
    // succeeds); periodic reloads are driven by a ServiceGroup background coroutine.
    // 仅在启用访问控制时进行首次文件加载。
    if (accessControl_.enabled()) {
      // 首次加载失败且没有可用快照时拒绝受控访问，后续重载可恢复。
      auto result = accessControl_.reload();
      XLOGF_IF(ERR, result.hasError(), "AccessControlList initial load failed: {}", result.error());
    }
    // 加载错误不阻断服务器启动，后台任务仍有机会重试。
    return Void{};
  }

  // 让服务组从同一个白名单实例触发重载并读取生效规则。
  const AccessControlList &accessControl() const { return accessControl_; }

  // 阻止新请求进入并撤回本处理器的按用户排队任务，等待在途计数归零。
  void stopAndJoin();

  // 按传输类型切换冻结状态，已进入处理的请求不会被这里取消。
  void setFrozen(bool frozen, bool isRDMA) {
    // 选择一个协议位，使同组的 RDMA 流量和普通连接可分别控制。
    auto flags = (isRDMA ? kFrozenRDMA : kFrozenTCP);
    // 冻结时保留其他协议状态和在途计数。
    if (frozen) {
      // 通过停机和容量检查后才按冻结位静默丢弃，已触发准入拒绝的请求仍走错误响应路径。
      flags_ |= flags;
    } else {
      // 解冻只清除选定位，不会撤销停机标记。
      flags_ &= ~flags;
    }
  }

 protected:
  // `currentExecutor` is the processor executor running this call, or nullptr when called from an IO/event
  // thread; when set, the last request of the batch runs on it inline.
  // 从批次头部逐帧消费，借用当前执行器信息决定后续调度方式。
  void unpackMsg(MessageWrapper &wrapper, TransportPtr &tr, folly::Executor *currentExecutor) {
    // 每轮检查尚未消费的首帧，直到批次耗尽或遇到无法识别的边界。
    while (wrapper.length()) {
      // 1. check the message is complete.
      // 先确认头部齐全才读声明长度，残帧本应已由传输层留到下轮接收。
      if (UNLIKELY(!wrapper.headerComplete() || !wrapper.messageComplete())) {
        XLOGF(ERR,
              "Message is not complete! {} < {}, peer: {}",
              wrapper.length(),
              wrapper.headerComplete() ? wrapper.header().size : 0,
              tr->describe());
        // 完整批次中出现截断说明边界异常，将连接标记为失效。
        tr->invalidate();
        // 不再尝试从残缺数据中寻找下一帧。
        return;
      }

      // 仅将校验字段含 Serde 标记的帧交给二进制解码器。
      if (LIKELY(wrapper.isSerdeMessage())) {
        // 当前帧含头长度正好用尽剩余字节时，后面已无其他帧待解包。
        bool last = wrapper.messageLength() == wrapper.length();
        // 克隆共享底层存储的帧体视图，单独传入头部校验值和末帧标记。
        unpackSerdeMsg(wrapper.cloneMessage(), wrapper.header().checksum, tr, currentExecutor, last);
        // 按含头长度前移批次游标，已移交的帧体视图仍然有效。
        wrapper.next();
        // 即使单帧校验失败并标记连接失效，外层仍按已知帧长继续检查本批剩余帧。
        continue;
      }

      XLOGF(ERR, "Message is invalid", tr->describe());
      // 未识别帧格式时使连接失效，避免把未知协议交给服务方法。
      tr->invalidate();
      // 终止整个批次的解析。
      return;
    }
  }

  // 成功时用解压后的缓冲替换输入，失败时标记连接失效并返回校验错误。
  Result<Void> decompressSerdeMsg(IOBufPtr &buf, TransportPtr &tr);

  // 对单帧先验传输字节再解析包头，最后分别交给服务方法或本地等待者。
  void unpackSerdeMsg(IOBufPtr buf, uint32_t checksumIn, TransportPtr tr, folly::Executor *currentExecutor, bool last) {
    // 1. check checksum. (without timestamp part)
    // 从校验字段最低位读取整包压缩标志。
    bool isCompressed = MessageHeader::isCompressed(checksumIn);
    // 传入整个线上帧体计算 CRC32C，保留高 24 位，低字节写入协议标记和压缩位。
    auto checksum = Checksum::calcSerde(buf->data(), buf->length(), isCompressed);
    // 按线上字节校验，避免先解压或解析已损坏的内容。
    if (UNLIKELY(checksumIn != checksum)) {
      XLOGF(ERR, "checksum is not matched! {:X} != {:X}, peer: {}", checksumIn, checksum, tr->describe());
      // 校验不符时让原连接失效，不信任包内的请求标识。
      tr->invalidate();
      // 结束当前帧处理，不向业务层或等待表交付。
      return;
    }
    // message is verified by checksum and serde deserialize.

    // 只有整包压缩才在解析 MessagePacket 前解压。
    if (isCompressed) {
      // 成功后 buf 改为持有解压结果，下面的载荷视图依赖它。
      auto result = decompressSerdeMsg(buf, tr);
      // 解压函数已处理连接失效，调用方无需再发错误应答。
      if (UNLIKELY(!result)) {
        // 丢弃无法还原的帧体。
        return;
      }
    }

    // 用当前缓冲的实际数据长度构造只读视图，避免复制消息内容。
    auto view = std::string_view{reinterpret_cast<const char *>(buf->data()), buf->length()};
    // 先解析通用包，具体请求类型要等服务号和方法号确定后才能选择。
    serde::MessagePacket<> packet;
    // 解析出路由信息及指向缓冲区内部的载荷。
    auto deserializeResult = serde::deserialize(packet, view);
    // 包结构解析失败时尚不能可靠地关联请求和响应。
    if (UNLIKELY(!deserializeResult)) {
      XLOGF(ERR, "Message buffer deserialize failed {}!, peer: {}", deserializeResult.error(), tr->describe());
      // 将通用包损坏视为连接错误，与具体方法的参数解码失败分开处理。
      tr->invalidate();
      // 不用未完整解析的包继续分发。
      return;
    }

    // 2. check this message is request or response.
    // The steady-clock receive time backs expiry decisions (CallContext::isExpired): unlike the
    // UtcClock timestamps below (kept for metrics), it never jumps with realtime clock adjustments.
    // 服务端从通用包解码完成时起算，之前等待解包、校验和解压的时间不扣减包内预算。
    auto receivedAt = RelativeTime::now();
    // 只有对端携带时间戳时才补充用于统计的墙钟时间。
    if (packet.timestamp) {
      // 按消息方向选择服务端或客户端的接收时间字段。
      if (packet.isRequest()) {
        // 请求的接收时间会随响应返回，供调用方计算服务端耗时。
        packet.timestamp->serverReceived = UtcClock::now().time_since_epoch().count();
      } else {
        // 响应到达时记录客户端时间，随后交给等待该请求的协程。
        packet.timestamp->clientReceived = UtcClock::now().time_since_epoch().count();
      }
    }
    // 请求进入准入流程，响应无需占用服务端处理名额。
    if (packet.flags & serde::EssentialFlags::IsReq) {
      // is request.
      XLOGF(DBG, "receive request {}:{}", packet.serviceId, packet.methodId);
      // 移交缓冲和连接，同时传入预算起点和批内位置供调度决策使用。
      tryToProcessSerdeRequest(std::move(buf), packet, std::move(tr), receivedAt, currentExecutor, last);
    } else {
      // is response.
      XLOGF(DBG, "receive response {}:{}", packet.serviceId, packet.methodId);
      // Waiter 按 UUID 摘除等待项，保存缓冲和包后才发出 baton 信号，迟到或重复的响应找不到等待项。
      Waiter::instance().post(packet, std::move(buf));
    }
  }

  // Access level of the transport's peer, cached per connection: the peer IPs are
  // fixed for a transport's lifetime, so the whitelist decision is computed once and
  // stored in the transport's cache slot packed with AccessControlList::cacheKey().
  // A whitelist reload or an ip_mode change alters the key, so the entry misses and
  // the level is recomputed; the steady-state cost is one relaxed atomic load.
  // 从连接缓存取得对端权限，缓存失效时再查询当前白名单。
  net::AccessLevel peerAccessLevel(net::Transport &tr) {
    // 关闭白名单时无需读连接缓存。
    if (!accessControl_.enabled()) {
      // 返回不受 IP 限制的级别，HTTP 仍有独立的权限上限。
      return net::AccessLevel::kAdmin;
    }
    // 比较键时屏蔽低八位，那里存放上次匹配的权限级别。
    constexpr uint64_t kKeyMask = ~uint64_t{0xff};
    // 规则快照版本和地址匹配模式共同决定本次缓存键。
    auto key = accessControl_.cacheKey();
    // 缓存槽属于连接，避免在不同对端之间复用匹配结果。
    auto &slot = tr.aclCacheSlot();
    // 键和权限打包在同一个原子值中，一次读取即可取得配对结果。
    auto cached = slot.load(std::memory_order_relaxed);
    // 只有版本和模式均匹配时才沿用缓存。
    if (LIKELY((cached & kKeyMask) == key)) {
      // 取出低八位权限，省去再次遍历白名单规则。
      return net::AccessLevel(cached & 0xff);
    }
    // 按当前模式匹配连接地址与可选的 GID 地址。
    auto level = accessControl_.allowed(tr.peerIP(), tr.peerIPFromGID());
    // 将权限和查询前读到的键一起写回，规则更新后旧键会失配。
    slot.store(key | uint64_t(level), std::memory_order_relaxed);
    // 当前请求直接使用本次查到的级别。
    return level;
  }

  // 普通请求协程持有缓冲和连接直至调用结束，并在退出时归还在途名额。
  CoTask<void> processSerdeRequest(IOBufPtr buf,
                                   serde::MessagePacket<> packet,
                                   TransportPtr tr,
                                   RelativeTime receivedAt);

  // 按包选池并完成准入，借用的包在异步交接前复制到任务中。
  void tryToProcessSerdeRequest(IOBufPtr buf,
                                serde::MessagePacket<> &packet,
                                TransportPtr tr,
                                RelativeTime receivedAt,
                                folly::Executor *currentExecutor,
                                bool last);

  // Nothing waits for the result of a request: start it with this callback rather than with start(), which
  // allocates a folly::Promise/SemiFuture pair only to discard the result.
  // 二进制请求结果经连接回送，启动回调无需再保存协程返回值。
  static constexpr auto kIgnoreResult = [](auto &&) {};

  // 将普通拒绝原因和计数快照转换为带原请求标识的错误响应。
  void refuseSerdeRequest(serde::MessagePacket<> &packet, TransportPtr tr, size_t flags, RefuseReason reason);

  // 先登记一次二进制处理尝试，返回增加前的状态供准入判断。
  size_t addProcessing() {
    // 原子加八保留低三位控制标志，并取回此前的在途数。
    auto flags = flags_.fetch_add(kCountInc);
    // 拒绝和冻结路径也会通过作用域守卫抵消这次增量。
    addProcessingSample(1);
    // 使用旧值判断原有请求是否已占满限额。
    return flags;
  }

  // 请求处理结束或提前退出时归还一个名额。
  void subProcessing() {
    // 原子扣减在途数，停机线程轮询这个值判断是否排空。
    flags_ -= kCountInc;
    // 同步冲销对应的在途指标。
    addProcessingSample(-1);
  }

  // 通过有符号增量让 HTTP 与二进制路径共用同一个计数器。
  static void addProcessingSample(int64_t delta);  // defined in Processor.cc

  // Process a single HTTP request: route lookup, JSON deserialization, method call, JSON response.
  // 对已占位的 HTTP 请求执行鉴权、路由和业务调用，所有返回路径共用一个收尾动作。
  CoTask<void> processHttpRequest(http::HttpRequest request, TransportPtr tr) {
    // 暂存完整响应字节，空串表示尚未准备可发送的响应。
    std::string response;
    // 默认写完即关闭连接，正常响应才沿用请求的复用意愿。
    bool keepAlive = false;
    // 将提前拒绝与正常结束的计数释放和回包顺序统一起来。
    auto guard = folly::makeGuard([&] {
      // Release admission before sending: an inline write can drain the response
      // and admit the next pipelined request before this coroutine returns.
      // 先归还名额，避免同步写完触发下一条流水线请求时仍占用旧名额。
      subProcessing();
      // 尚未生成响应时仅释放名额，不排入空写任务。
      if (!response.empty()) {
        // 把响应交给传输层写队列，实际写完后才恢复读取或关闭连接。
        tr->sendHttpResponse(std::move(response), keepAlive);
      }
    });
    // 用状态码、状态文本和响应体准备本次回包，默认不复用错误连接。
    auto respond = [&](int code, std::string_view status, std::string_view body, bool reuse = false) {
      // 在局部响应体或临时字符串失效前生成完整 HTTP 字节串。
      response = http::HttpResponse::make(code, status, body, reuse);
      // 保存和响应头一致的复用决策，交给传输层控制写后动作。
      keepAlive = reuse;
    };

    // 请求可能在执行器中排队，开始处理时重新取得停机状态。
    auto flags = flags_.load(std::memory_order_acquire);
    // 若排队期间服务器已停止，跳过鉴权与业务调用。
    if (UNLIKELY(isStopped(flags))) {
      XLOGF_EVERY_MS(WARN,
                     1000,
                     "HTTP request rejected: peer {}, path {}, status 503, reason server stopped",
                     tr->describe(),
                     httpLogPath(request.path));
      // 用 503 告知调用方当前无法处理该请求。
      respond(503, "Service Unavailable", serde::toJsonString(http::HttpErrorBody{"server stopped"}));
      // 退出守卫先归还名额，再发送已准备的响应。
      co_return;
    }

    // Validate HTTP auth token if configured.
    {
      // 为本次校验读取当前令牌，避免一次比较跨越多个配置版本。
      auto expectedToken = config_.http_auth_token();
      // 仅非空配置要求客户端提交凭据。
      if (!expectedToken.empty()) {
        // Expect "Authorization: Bearer <token>"
        // 借用解析后的认证头内容，视图有效期由协程中的请求对象保证。
        std::string_view auth = request.authorization;
        // 前缀包含分隔空格，后面的字节才是令牌。
        constexpr std::string_view kBearerPrefix = "Bearer ";
        // 缺失、格式不符或值不匹配都保持未认证状态。
        bool authorized = false;
        // 先验证前缀和非空后缀，再取出令牌部分。
        if (auth.size() > kBearerPrefix.size() && auth.substr(0, kBearerPrefix.size()) == kBearerPrefix) {
          // 去掉认证方案前缀，保留剩余完整内容用于比较。
          auto providedToken = auth.substr(kBearerPrefix.size());
          // 只有提交值与本次读取的配置完全一致才通过。
          authorized = (providedToken == expectedToken);
        }
        // 未通过认证时不继续查找路径或调用服务。
        if (!authorized) {
          XLOGF_EVERY_MS(WARN,
                         1000,
                         "HTTP request rejected: peer {}, path {}, status 401, reason invalid or missing auth token",
                         tr->describe(),
                         httpLogPath(request.path));
          // 统一返回 401，响应中不暴露配置令牌。
          respond(401, "Unauthorized", serde::toJsonString(http::HttpErrorBody{"invalid or missing auth token"}));
          // 交给退出守卫回包，本次连接不再复用。
          co_return;
        }
      }
    }

    // The parser preserves all methods; only POST is supported by HTTP RPC.
    // 解析器接受多种方法，但此处只把 POST 交给 RPC 路由。
    if (request.method != "POST") {
      XLOGF_EVERY_MS(WARN,
                     1000,
                     "HTTP request rejected: peer {}, method {}, path {}, status 405, reason only POST is supported",
                     tr->describe(),
                     httpLogPath(request.method),
                     httpLogPath(request.path));
      // 对不支持的请求方法返回 405。
      respond(405, "Method Not Allowed", serde::toJsonString(http::HttpErrorBody{"only POST is supported"}));
      // 在查找服务前结束请求。
      co_return;
    }

    // Look up route.
    // 用完整路径匹配服务注册时建立的方法路由。
    auto *route = serdeServices_.findHttpRoute(request.path);
    // 未命中时没有可调用的服务对象和方法信息。
    if (!route) {
      XLOGF_EVERY_MS(WARN,
                     1000,
                     "HTTP request rejected: peer {}, path {}, status 404, reason unknown route",
                     tr->describe(),
                     httpLogPath(request.path));
      // 将未知路径放入 JSON 错误体并返回 404。
      respond(404, "Not Found", serde::toJsonString(http::HttpErrorBody{"unknown route: " + request.path}));
      // 不为未知路由构造调用上下文。
      co_return;
    }

    // Construct a minimal CallContext for the service method.
    // HTTP 请求没有二进制包头，按路由补齐共享上下文需要的字段。
    serde::MessagePacket<> packet;
    // 服务编号用于取得该服务的权限检查表。
    packet.serviceId = route->serviceId;
    // 方法编号用于静态分类和解码后的动态鉴权。
    packet.methodId = route->methodId;
    // 标为请求，使业务上下文能识别消息方向。
    packet.flags = serde::EssentialFlags::IsReq;
    // HTTP 路由从普通连接的服务表读取方法权限信息。
    auto &service = serdeServices_.getServiceById(packet.serviceId, false);
    // Snapshot the hot-updated HTTP ceiling for this request. AccessLevel is ordered
    // from most to least privileged, so max intersects it with the peer-IP ACL.
    // 读取单次请求的权限上限，避免配置变化影响本次后续检查。
    auto httpAccessLevel = config_.http_access_level();
    // 将配置映射为管理员、读写或只读，最后一个分支采用只读权限。
    auto accessLevel = httpAccessLevel == "admin" ? net::AccessLevel::kAdmin
                       : httpAccessLevel == "rw"  ? net::AccessLevel::kRW
                                                  : net::AccessLevel::kRO;
    // 只有参与对端白名单检查的服务才叠加连接权限。
    if (service.accessControl) {
      // 权限枚举越大限制越严，取两者中更受限的级别。
      accessLevel = std::max(accessLevel, peerAccessLevel(*tr));
    }
    // Unclassified services require admin over HTTP, even if they bypass peer-IP
    // ACLs. Dynamic methods are checked after deserialization using the same ceiling.
    // 未声明分类表的 HTTP 方法默认需要管理员权限，动态方法留待解析请求后判断。
    auto methodAccess = service.access != nullptr ? service.access(packet.methodId) : serde::MethodAccess::Admin;
    // 对端被拒绝、非管理员访问管理方法或只读用户写入都在解码前拦截。
    if (accessLevel == net::AccessLevel::kDenied ||
        (methodAccess == serde::MethodAccess::Admin && accessLevel != net::AccessLevel::kAdmin) ||
        (accessLevel == net::AccessLevel::kRO && methodAccess == serde::MethodAccess::Write)) {
      // 只读写入单独报告只读错误，其他静态拒绝统一报告访问被拒。
      auto code = (accessLevel != net::AccessLevel::kDenied && methodAccess == serde::MethodAccess::Write)
                      ? StatusCode::kReadOnlyMode
                      : StatusCode::kAccessDenied;
      // 按对端拒绝、管理权限不足或只读限制给出具体原因。
      std::string_view reason = accessLevel == net::AccessLevel::kDenied ? "access denied by access control list"
                                : methodAccess == serde::MethodAccess::Admin
                                    ? "admin method denied for non-admin HTTP access"
                                    : "write method denied for read-only HTTP access";
      XLOGF_EVERY_MS(WARN,
                     1000,
                     "HTTP request rejected: peer {}, path {}, status 403, reason {}, error {}({})",
                     tr->describe(),
                     httpLogPath(request.path),
                     reason,
                     StatusCode::toString(code),
                     code);
      // 静态鉴权失败以 403 返回，同时在正文中保留业务错误名。
      respond(403,
              "Forbidden",
              serde::toJsonString(http::HttpErrorBody{fmt::format("{}: {}", StatusCode::toString(code), reason)}));
      // 权限不足时不会进入路由处理函数。
      co_return;
    }
    // 将合成的包、当前连接和服务描述绑定到本次调用。
    serde::CallContext ctx(packet, tr, service);
    // 标记调用来自 HTTP，供区分二进制协议的业务方法判断。
    ctx.setHttp(true);
    // 把已收紧的权限交给解码后的动态检查，避免只检查方法类别。
    ctx.setPeerAccessLevel(accessLevel);

    // Call the type-erased HTTP handler.
    // The handler returns the serialized Result<RspType> (either {"value":{...}} or
    // {"error":{...}}) plus a flag for dynamic-method access-control denials.
    // 等待路由函数解析 JSON、检查动态权限并调用业务方法，异常由外层单独处理。
    auto result = co_await folly::coro::co_awaitTry(route->handler(route->serviceObj, ctx, request.body));

    // 协程抛出的异常与已序列化的业务错误走不同响应路径。
    if (result.hasException()) {
      // Unexpected exception — framework-level error, use HTTP 500.
      XLOGF_EVERY_MS(ERR,
                     1000,
                     "HTTP handler exception: peer {}, path {}, status 500, exception {}",
                     tr->describe(),
                     httpLogPath(request.path),
                     result.exception().class_name());
      // 将框架异常转成 500，结束后不再复用连接。
      respond(500,
              "Internal Server Error",
              serde::toJsonString(http::HttpErrorBody{std::string(result.exception().what())}));
    // 根据请求内容才能判定的权限拒绝由路由函数显式标记。
    } else if (UNLIKELY(result->value().accessDenied)) {
      // Dynamic-method denial, decided inside the handler after deserialization: same
      // uniform HTTP 403 as the static checks above. The body stays the serialized
      // error Result carrying kAccessDenied / kReadOnlyMode.
      XLOGF_EVERY_MS(WARN,
                     1000,
                     "HTTP request rejected: peer {}, path {}, status 403, reason dynamic request access denied",
                     tr->describe(),
                     httpLogPath(request.path));
      // 保留动态检查生成的错误结果正文，同时以 403 表达拒绝。
      respond(403, "Forbidden", result->value().body);
    } else {
      // The handler always succeeds with a JSON string (Result<T> is serialized inside the handler).
      // JSON 解码失败和业务返回错误也用 200，客户端须检查正文中的 Result，连接复用沿用请求设置。
      respond(200, "OK", result->value().body, request.keepAlive);
    }
  }

  // 将请求路径或方法转换为适于记录的有界字符串。
  static std::string httpLogPath(std::string_view path) {
    // Bound and escape untrusted request fields so they cannot flood or forge log lines.
    // 最多取前 256 字节再做 JSON 转义，避免控制字符破坏日志边界。
    return serde::toJsonString(path.substr(0, 256));
  }

  // 为未进入处理协程的请求直接构造并提交 HTTP 响应。
  void sendHttpResponse(TransportPtr &tr, int code, std::string_view status, std::string_view body, bool keepAlive) {
    // 按指定的连接策略生成状态行、响应头和正文。
    auto httpResp = http::HttpResponse::make(code, status, body, keepAlive);
    // 写队列接管完整字节串，传输层依据复用标志处理写完成事件。
    tr->sendHttpResponse(std::move(httpResp), keepAlive);
  }

  // 让准入失败的请求也能通过原连接收到错误。
  void sendHttpError(TransportPtr &tr, int code, std::string_view status, std::string_view body) {
    // 禁止错误响应复用连接，传输层写完后执行关闭流程。
    sendHttpResponse(tr, code, status, body, false);
  }

  // 基于同一份状态决定是否拒绝，专用池只可跳过数量限制。
  inline bool needRefuse(size_t flags, bool bypassLimit = false) const {
    // 停机优先于所有容量策略，专用池也不能例外。
    if (isStopped(flags)) return true;
    // HTTP 和未选池的二进制请求在原有在途数达到上限时被拒。
    return !bypassLimit && processingRequestsNum(flags) >= config_.max_processing_requests_num();
  }
  // 对通用准入失败按检查时的快照归因，避免事后读到不同状态。
  inline RefuseReason refuseReason(size_t flags) const {
    // 停机和满载同时出现时优先报告停机。
    return isStopped(flags) ? RefuseReason::Stopped : RefuseReason::Limit;
  }
  // 仅检查最低位，不把冻结或非零在途数误当作停止。
  inline bool isStopped(size_t flags) const { return flags & kStopFlag; }
  // 按连接实际类型选择冻结位，另一类型的冻结状态不影响本次判断。
  inline bool isFrozen(size_t flags, bool isRDMA) const { return flags & (isRDMA ? kFrozenRDMA : kFrozenTCP); }
  // 去掉低三位控制信息，得到正在计数的请求数。
  inline size_t processingRequestsNum(size_t flags) const { return flags / kCountInc; }

 private:
  // 跨准备、排队、丢弃和执行阶段共享的请求对象在实现文件中定义。
  struct PreparedJob;
  // 本处理器按池登记准备任务，同一外部池可被多个处理器分别登记。
  struct KeyedPoolAdmission {
    // 统计已登记且尚未析构的任务，包含尚未进入队列的准备任务。
    size_t outstanding = 0;
    // 停机时只撤回属于当前处理器的待调度任务。
    folly::Function<void()> stop;
  };
  // 区分用户限额、池容量、准备拥塞、过期、停机与用户禁用以选择错误码。
  enum class KeyedRefuseReason { kUidFull, kPoolFull, kPreparationFull, kRequestExpired, kStopped, kUidDisabled };

  // 执行二进制静态权限检查，失败时已通过上下文提交错误响应。
  bool authorizeSerdeCall(serde::CallContext &ctx, const serde::CallContext::ServiceWrapper &service);
  // 在调用方法前为上下文设置过期检查和客户端支持的响应压缩策略。
  void configureSerdeCall(serde::CallContext &ctx);
  // 在停机移走池表前登记任务，失败时调用方负责拒绝该请求。
  bool registerPreparedRequest(PreparedJob &job);
  // 由任务最后一个持有者释放登记，计数清零后移除对应池项。
  void unregisterPreparedRequest(DynamicCoroutinesPool *pool);
  // 根据所在线程决定直接准备还是限量转交处理执行器。
  void dispatchRequestPreparation(std::shared_ptr<PreparedJob> job,
                                  serde::CallContext::RequestPreparer prepare,
                                  bool onProcessorThread);
  // 调用方法专属的解码函数取得请求对象，再依据可选用户编号选择入队方式。
  void preparePooledRequest(std::shared_ptr<PreparedJob> job, serde::CallContext::RequestPreparer prepare);
  // 工作协程取得任务后复核连接、期限和权限，再借用已解码的对象。
  CoTask<void> runPreparedRequest(std::shared_ptr<PreparedJob> job);
  // 统一处理入队失败与入队后丢弃，失效连接仅记录原因。
  void refuseKeyedRequest(PreparedJob &job, KeyedRefuseReason reason);

  // 借用所属服务组或客户端的注册表，按连接类型和服务编号取实现。
  serde::Services &serdeServices_;
  // 负责批次解包、预处理和未指定专用池的请求调度。
  CPUExecutorGroup &executor_;
  // 借用持续有效的处理配置，在各处理阶段读取相应热更新项。
  const Config &config_;
  // 本实例维护规则快照，单个对端的权限缓存保存在连接上。
  AccessControlList accessControl_;
  // 选池回调只读包元数据，返回业务层持有的池或空指针。
  using CoroutinesPoolGetter = std::function<DynamicCoroutinesPool *(const serde::MessagePacket<> &)>;
  // 缺省没有回调，二进制请求由通用执行器调度。
  CoroutinesPoolGetter coroutinesPoolGetter_{};
  // 按处理器统计从接收线程转交且尚未完成的准备任务，多个目标池共用这个计数。
  std::atomic<size_t> keyedPreparationPending_{0};
  // 同时充当停机信号和共享池中识别本处理器的地址标识。
  std::atomic<bool> keyedAdmissionStopped_{false};
  // 保护池登记、计数变动和停机换表，调用池回调前必须释放。
  std::mutex keyedPoolsMutex_;
  // 以外部池地址为键保存本处理器仍持有任务的池，供停机逐个撤回。
  std::unordered_map<DynamicCoroutinesPool *, KeyedPoolAdmission> keyedPools_;

  // 最低位阻止后续准入，归还名额不会清除此位。
  constexpr static size_t kStopFlag = 1;
  // 第二位控制非 RDMA 二进制请求的静默丢弃。
  constexpr static size_t kFrozenTCP = 2;
  // 第三位独立控制 RDMA 请求冻结。
  constexpr static size_t kFrozenRDMA = 4;
  // 每次以八为单位增减，给停止和两种冻结状态保留低三位。
  constexpr static size_t kCountInc = 8;
  // Modified by every request: keep it off the cache lines of the members read on every request.
  // 让高频修改的状态字独占对齐位置，降低对相邻只读成员的缓存干扰。
  alignas(folly::hardware_destructive_interference_size) std::atomic<size_t> flags_{0};
};

}  // namespace hf3fs::net
