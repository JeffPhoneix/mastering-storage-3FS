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
      // 借用关系要求服务器在服务调用期间保持操作层存活。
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
  // 根据方法号和实际响应类型在编译期筛选可复用路由载荷的调用。
  template <uint16_t id, class Rsp>
  // 返回值表示是否已接管应答，调用方在等待期间需保留上下文和操作结果。
  CoTask<bool> maybeServeRoutingInfoFromCache(serde::CallContext &ctx, const Result<Rsp> &result) {
    // 客户端查路由和副本向主节点确认路由共用编码，其他方法不实例化下方缓存调用。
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
        // 从当前调用读取双方使用的压缩模式及服务端压缩参数，缓存中不保存请求头。
        const auto &compression = ctx.responseOptions().compression;
        // 仅在对端要求只压缩载荷且压缩级别非零时尝试复用 ZSTD 字节。
        if (compression.payloadOnly && compression) {
          // 同一快照首次压缩采用当次级别和字节阈值，后续请求共享这次计算的结果。
          // 构建中抛出的异常会通知等待者并清除失败的共享任务，再向上传播，只有空结果才在此回退。
          auto compressed =
              co_await routingInfoSerdeCache_.getCompressed(result.value(), compression.level, compression.threshold);
          // 空快照、长度低于阈值或 ZSTD 报错都会返回空指针，继续走下方未压缩路径。
          if (compressed != nullptr) {
            // 用本次请求的标识重建包头并标记载荷已压缩，发送层会跳过整包压缩。
            ctx.writeCompressedPayloadResponse(*compressed);
            // 上下文已标记应答，停止回退，传输是否送达仍由网络层决定。
            co_return true;
          }
        }
        // Fallback / legacy path: serve the cached uncompressed serialization; the send path still
        // compresses the whole packet per request when the client asked for compression.
        // 同一快照的并发请求在缓存锁外等待共享的序列化结果，版本未变的空指针响应直接编码。
        auto bytes = co_await routingInfoSerdeCache_.getSerialized(result.value());
        // 写入普通载荷后，整包模式仍可按请求压缩，只压缩载荷的模式则原样发送。
        // 两种写响应接口都由上下文处理封包失败，改发错误包也失败时会使连接失效。
        ctx.writeSerializedResponse(*bytes);
        // 即使没有可缓存的快照，直接编码的小响应也已由上下文接管。
        co_return true;
      }
    }
    // 未写入上下文时保留默认应答路径，由框架消费服务方法返回的 Result。
    co_return false;
  }

  // 业务操作先决定本次请求可见的路由版本，缓存只复用选定快照的编码。
  MgmtdOperator &operator_;
  // 服务实例内按快照对象地址共享普通和压缩载荷，缓存项持有快照以防地址被新对象复用。
  RoutingInfoSerdeCache routingInfoSerdeCache_;
};
}  // namespace hf3fs::mgmtd
