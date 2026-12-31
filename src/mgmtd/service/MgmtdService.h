#pragma once

#include <type_traits>

#include "RoutingInfoSerdeCache.h"
#include "common/serde/CallContext.h"
#include "fbs/mgmtd/MgmtdServiceBase.h"
#include "fbs/mgmtd/Rpc.h"

namespace hf3fs::mgmtd {
// 服务只保存操作层引用，具体 RPC 转发在实现文件中展开。
class MgmtdOperator;
// 包装器从协议基类取得服务号和访问权限表，把管理 RPC 分派到本类的对应方法。
class MgmtdService : public serde::ServiceWrapper<MgmtdService, MgmtdServiceBase> {
 public:
  // MgmtdServer 注册服务时传入已构造的操作层，所有方法共用该实例。
  MgmtdService(MgmtdOperator &opr)
      // 服务器等在途请求结束后才在 afterStop 中释放操作层。
      : operator_(opr) {}

// 各入口借用本次调用上下文和只读请求，协程返回业务响应或供框架编码的错误。
#define DEFINE_SERDE_SERVICE_METHOD_FULL(svc, name, Name, id, reqtype, rsptype) \
  CoTryTask<rsptype> name(serde::CallContext &ctx, const reqtype &req);

// 按协议声明与分派表同名的方法，使服务实现与客户端使用相同的请求和响应类型。
#include "fbs/mgmtd/MgmtdServiceDef.h"

 private:
  // For getRoutingInfo and getRoutingInfoForRelay serve the response from a serialized +
  // single-flight cache keyed by the routing info shared_ptr identity, writing the cached serialized
  // payload straight into the call context. The helper is a template so the cache-specific code is only
  // instantiated for the matching response type and discarded (uninstantiated) for every other method.
  // 仅为两种路由查询尝试直接写回二进制载荷，返回 true 表示上下文已接管应答。
  template <uint16_t id, class Rsp>
  CoTask<bool> maybeServeRoutingInfoFromCache(serde::CallContext &ctx, const Result<Rsp> &result) {
    // 同时核对方法号和响应类型，其他方法在编译期跳过下方缓存调用。
    if constexpr ((id == MgmtdServiceBase<>::getRoutingInfoMethodId ||
                   id == MgmtdServiceBase<>::getRoutingInfoForRelayMethodId) &&
                  std::is_same_v<Rsp, GetRoutingInfoRsp>) {
      // The routing info response is typically large; pre-size the send buffer to avoid reallocation
      // and extra copies while serializing it (applies to both the cached and the normal send path).
      // 在判断能否复用载荷前就打开长度预估，让常规二进制应答也能按需预分配缓冲区。
      ctx.responseOptions().largeObjectSerialization = true;
      // 错误交给框架编码，HTTP 需走自己的响应路径，两者都不能直接写成功结果的二进制载荷。
      if (result.hasValue() && !ctx.isHttp()) {
        // Clients that asked for payload-only compression (serde::EssentialFlags::CompressPayload)
        // can be served the cached ZSTD-compressed payload bytes directly, skipping the per-request
        // compression of the whole packet.
        // 压缩模式取自本次调用，级别和阈值不参与缓存键匹配。
        const auto &compression = ctx.responseOptions().compression;
        // 仅在对端要求只压缩载荷且压缩级别非零时尝试复用 ZSTD 字节。
        if (compression.payloadOnly && compression) {
          // 首个登记压缩任务的请求按原始载荷字节数判断，达到阈值才用本次级别压缩。
          // 压缩任务抛出异常时通知等待者，只清除仍指向该任务的缓存记录。
          // 异常会传到 CallContext 的致命错误分支，此处只对空指针回退。
          auto compressed =
              co_await routingInfoSerdeCache_.getCompressed(result.value(), compression.level, compression.threshold);
          // 没有快照时直接回退，低于阈值或 ZSTD 报错产生的空结果则由同一条目的后续压缩请求复用。
          if (compressed != nullptr) {
            // 用本次请求的标识重建包头并标记载荷已压缩，发送层会跳过整包压缩。
            ctx.writeCompressedPayloadResponse(*compressed);
            // 上下文已标记应答，停止回退，传输是否送达仍由网络层决定。
            co_return true;
          }
        }
        // Fallback / legacy path: serve the cached uncompressed serialization; the send path still
        // compresses the whole packet per request when the client asked for compression.
        // 命中同一快照的请求在表锁外等待共享编码，压缩回退也可复用此前生成的原始字节。
        // 同版应答的 info 为空，直接编码且不占缓存条目。
        auto bytes = co_await routingInfoSerdeCache_.getSerialized(result.value());
        // 写入普通载荷后，整包模式仍可按请求压缩，只压缩载荷的模式则原样发送。
        // 两种写法封包失败时都只再构造一次错误包，仍失败就使连接失效。
        ctx.writeSerializedResponse(*bytes);
        // 即使封包失败，上下文也已置位 responded_，框架不会再按原结果重发。
        co_return true;
      }
    }
    // 未写入上下文时保留默认应答路径，由框架消费服务方法返回的 Result。
    co_return false;
  }

  // 业务操作先决定本次请求可见的路由版本，缓存只复用选定快照的编码。
  MgmtdOperator &operator_;
  // 强制刷新重建的同版对象可能带有不同的心跳时间和用量，因此按快照地址共享载荷。
  // 缓存项持有快照，防止条目存续期间新对象复用该地址。
  RoutingInfoSerdeCache routingInfoSerdeCache_;
};
}  // namespace hf3fs::mgmtd
