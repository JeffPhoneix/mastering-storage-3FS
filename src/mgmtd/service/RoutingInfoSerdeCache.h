#pragma once

#include <folly/Synchronized.h>
#include <folly/container/EvictingCacheMap.h>
#include <folly/experimental/coro/SharedPromise.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <string>

#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/ZSTD.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/mgmtd/Rpc.h"

namespace hf3fs::mgmtd {

// Caches the serialized payload bytes of a GetRoutingInfo response, keyed by the identity of the
// underlying std::shared_ptr<flat::RoutingInfo>.
//
// The cached bytes are exactly `serde::serialize(Result<GetRoutingInfoRsp>)`, i.e. the *content* of
// the MessagePacket payload table (what serde::PointerWrapper<Result<...>> emits between
// tableBegin/tableEnd). They do NOT include any per-request packet header (uuid/timestamp/version):
// the caller splices these cached bytes into a fresh packet (via serde::RawPayload) so the expensive
// serialization of the (potentially huge) RoutingInfo is reused across requests while each response
// still carries the correct per-request uuid/timestamp.
//
// Two flavors are cached per routing info snapshot:
//   - getSerialized: the plain serialized bytes. For clients using whole-packet compression (or no
//     compression at all) the normal send path still compresses the whole packet per request.
//   - getCompressed: the ZSTD-compressed serialized bytes, for clients that asked for payload-only
//     compression (serde::EssentialFlags::CompressPayload). Serving these removes the per-request
//     compression cost entirely; only the tiny packet header is built per request.
//
// Single-flight: if several requests share the same shared_ptr while serialization (or compression)
// is in flight, only the first performs the work; the rest co_await the same SharedPromise. Waiting
// is fully coroutine based (folly::coro::SharedPromise) and never blocks the CPU thread pool.
// 客户端查询和转发确认共用成功响应的二进制载荷，HTTP 和错误响应由服务层另行编码。
class RoutingInfoSerdeCache {
 public:
  // 调用方共享只读字节串，缓存淘汰后在途应答仍可持有其内容。
  using Bytes = std::shared_ptr<const std::string>;

  // 最多缓存五个快照对象，每项可同时保存原始和压缩载荷，淘汰不取消在途任务。
  static constexpr size_t kCapacity = 5;

  // Returns the serialized payload bytes for `rsp`, building (and caching) them on first use. When the
  // same routing info shared_ptr is requested concurrently, the in-flight serialization is shared.
  //
  // NOTE: this is a coroutine that takes `rsp` by const reference. The referenced object MUST outlive
  // the awaited task (i.e. keep it in a local that lives across the co_await). Do not pass a temporary.
  // 为成功的二进制路由响应取得原始载荷，调用方需保持 rsp 存活直到等待结束。
  CoTask<Bytes> getSerialized(const GetRoutingInfoRsp &rsp) {
    // Only the cached fast path applies when the response actually carries a routing info pointer.
    // Otherwise just serialize directly (cheap: null pointer).
    // 以路由对象地址区分快照，同版本强制刷新也可能得到不同的热字段。
    const flat::RoutingInfo *key = nullptr;
    // 保存强引用，避免查表期间对象释放后地址被其他快照复用。
    std::shared_ptr<flat::RoutingInfo> keepAlive;
    // 只有携带完整快照的响应才适合按对象身份共享。
    if (rsp.info) {
      // 先取得对象所有权，再提取只用于比较身份的裸指针。
      keepAlive = rsp.info;
      // 指向同一快照的不同响应将命中同一个键。
      key = keepAlive.get();
    }
    // 版本未变的空响应没有可区分的快照地址。
    if (key == nullptr) {
      // 直接编码这个小响应，不占用缓存条目。
      co_return std::make_shared<const std::string>(serializeRsp(rsp));
    }

    // 已加入的请求持有同一个 SharedPromise，条目被淘汰后新请求可能另起一次编码。
    std::shared_ptr<folly::coro::SharedPromise<Bytes>> promise;
    // 只有本次在表内安装新承诺的请求负责执行编码。
    bool isLeader = false;
    {
      // 查找和登记在同一把锁内完成，同一条目的原始载荷只由一个请求生成。
      auto map = map_.lock();
      // 按对象地址定位缓存，条目可能仅登记了压缩请求。
      auto it = map->find(key);
      // 已有原始载荷承诺时，无论就绪还是在途都复用它。
      if (it != map->end() && it->second.serialized != nullptr) {
        // 复制共享所有权，离开锁后无需继续使用表内迭代器。
        promise = it->second.serialized;
      } else {
        // 创建本次编码的完成通知，后续请求可在编码结束前加入等待。
        promise = std::make_shared<folly::coro::SharedPromise<Bytes>>();
        // 压缩路径可能已先为同一快照建立条目。
        if (it != map->end()) {
          // 仅填充原始载荷槽，不能覆盖正在等待原始字节的压缩任务。
          it->second.serialized = promise;
        } else {
          // 首次登记时把快照强引用交给缓存，暂不创建压缩承诺。
          map->set(key, Entry{std::move(keepAlive), promise, nullptr});
        }
        // 当前请求负责在解锁后生成字节并通知等待者。
        isLeader = true;
      }
    }

    // 表锁已释放，大快照的两遍编码不会阻塞其他键的查找。
    if (isLeader) {
      // Serialize outside the lock; this is the heavy part for a large RoutingInfo.
      // 保存最终共享给生产者和等待者的只读字节。
      Bytes bytes;
      try {
        // 编码完整的成功结果，供调用上下文直接嵌入响应包。
        bytes = std::make_shared<const std::string>(serializeRsp(rsp));
      // 编码或分配异常时也要完成承诺，以免并发请求一直等待。
      } catch (...) {
        // 将同一异常传递给已经取得此承诺的所有请求。
        promise->setException(folly::exception_wrapper(std::current_exception()));
        // Drop the failed promise so a later request can retry.
        // 仅撤销失败的原始载荷槽，让后续请求能够重新编码。
        resetPromiseOnError(key, &Entry::serialized, promise);
        // 当前负责编码的请求继续向上层传播该异常。
        throw;
      }
      // 发布字节并唤醒等待者，已完成的承诺同时保存后续命中的结果。
      promise->setValue(bytes);
      // 生产者直接返回同一份字节，无需再等待自己的通知。
      co_return bytes;
    }

    // Coroutine-friendly wait for the leader's serialization to complete.
    // 已完成时直接取得结果，仍在编码时才需在锁外等待字节或异常。
    co_return co_await promise->getFuture();
  }

  // Returns the ZSTD-compressed serialized payload bytes for `rsp` (built and cached on first use,
  // in-flight work shared like getSerialized), or nullptr when compression does not apply: the
  // response carries no routing info, the serialized size is below `threshold`, or compression
  // failed. On nullptr the caller should fall back to getSerialized.
  //
  // The bytes are compressed with the `level`/`threshold` of the first request for this snapshot;
  // later requests reuse the cached bytes even if the (hot-updatable) settings changed. Routing info
  // snapshots turn over frequently, so any change takes effect on the next snapshot.
  //
  // NOTE: like getSerialized, `rsp` MUST outlive the awaited task. Do not pass a temporary.
  // 为只压缩载荷的请求取得压缩字节，空指针提示服务层改走原始载荷路径。
  CoTask<Bytes> getCompressed(const GetRoutingInfoRsp &rsp, uint32_t level, size_t threshold) {
    // 无快照或压缩等级为零时直接跳过，即使已有缓存也不使用压缩结果。
    if (!rsp.info || level == 0) {
      // 由服务层调用 getSerialized 继续生成普通应答。
      co_return nullptr;  // no routing info payload: tiny response, not worth compressing.
    }
    // 在查表和异步等待期间维持快照身份有效。
    auto keepAlive = rsp.info;
    // 只按快照地址查表，命中压缩槽时即使非零等级或阈值已变，也沿用该槽的结果。
    const flat::RoutingInfo *key = keepAlive.get();

    // 在表外持有压缩任务的完成通知，与原始编码的通知相互独立。
    std::shared_ptr<folly::coro::SharedPromise<Bytes>> promise;
    // 默认复用已有压缩工作，只有安装新承诺时才负责压缩。
    bool isLeader = false;
    {
      // 用同一把表锁协调两个载荷槽，避免各自建项覆盖对方。
      auto map = map_.lock();
      // 查找本次响应所引用的快照。
      auto it = map->find(key);
      // 压缩承诺存在即可复用，包括已完成且结果为空的情况。
      if (it != map->end() && it->second.compressed != nullptr) {
        // 取出承诺的强引用，解锁后再获取等待结果。
        promise = it->second.compressed;
      } else {
        // 先登记压缩任务，使其他相同请求不必重复等待原始字节后再各自压缩。
        promise = std::make_shared<folly::coro::SharedPromise<Bytes>>();
        // 若已缓存原始编码，应继续沿用该条目。
        if (it != map->end()) {
          // 补上压缩槽，保留原始载荷及其在途状态。
          it->second.compressed = promise;
        } else {
          // 压缩请求首次建项时先留空原始槽，稍后由 getSerialized 填充。
          map->set(key, Entry{std::move(keepAlive), nullptr, promise});
        }
        // 本请求承担阈值判断、压缩和结果发布。
        isLeader = true;
      }
    }

    // 只有生产者在解锁后调用 getSerialized，避免递归获取同一把表锁。
    if (isLeader) {
      // 初值为空，未达到阈值或压缩失败都以此通知调用者回退。
      Bytes bytes;
      try {
        // Reuses (or populates) the serialized-bytes cache, sharing any in-flight serialization.
        // 等待同一快照的原始载荷，已有普通请求在编码时可直接共享。
        auto serialized = co_await getSerialized(rsp);
        // 按编码后的字节数判断，恰好等于阈值也会压缩。
        if (serialized->size() >= threshold) {
          // 用本次生产者的等级压缩，普通 ZSTD 错误转换为空指针。
          bytes = compress(*serialized, level);  // nullptr on ZSTD failure.
        }
      // 若等待编码或分配压缩缓冲时出现异常，则走可重试的异常路径。
      } catch (...) {
        // 通知等待压缩结果的请求，避免它们在底层编码异常后悬挂。
        promise->setException(folly::exception_wrapper(std::current_exception()));
        // Drop the failed promise so a later request can retry.
        // 仅清除本次失败的压缩承诺，保留可复用的原始载荷。
        resetPromiseOnError(key, &Entry::compressed, promise);
        // 将异常继续交给当前请求的调用方。
        throw;
      }
      // 未达阈值和 ZSTD 返回错误都会缓存空结果，命中时直接回退到原始载荷，只有异常才清槽重试。
      promise->setValue(bytes);
      // 非空结果由服务层通过 writeCompressedPayloadResponse 写入本次响应。
      co_return bytes;
    }

    // 其他请求在锁外等待同一次压缩完成，共享字节、回退信号或异常。
    co_return co_await promise->getFuture();
  }

 private:
  // 表项和在途协程共同持有承诺，移除表项不会直接取消已领取的工作。
  using Promise = std::shared_ptr<folly::coro::SharedPromise<Bytes>>;

  // 一个快照对应两个独立完成状态，允许先请求任一载荷形式。
  struct Entry {
    // Keep the routing info alive so the raw pointer key stays valid (and is never reused by a
    // different object) while it lives in the cache.
    // 只要条目仍在表内就保持地址键所指的路由对象存活。
    std::shared_ptr<flat::RoutingInfo> routingInfo;
    // 原始序列化任务的通知，压缩路径先建项时可暂为空。
    Promise serialized;  // plain serialized bytes; may be null if only getCompressed was called.
    // 压缩任务按需登记，槽为空和任务完成但返回空值含义不同。
    Promise compressed;  // ZSTD-compressed serialized bytes; created lazily by getCompressed.
  };

  // 生成与普通 RPC 成功响应相同的结果载荷，排除逐请求变化的包头。
  static std::string serializeRsp(const GetRoutingInfoRsp &rsp) {
    // 将响应包装成协议要求的 Result，保留成功分支的编码信息。
    Result<GetRoutingInfoRsp> result = rsp;
    // The routing info is typically large; the default serde::serialize grows its DownwardBytes
    // buffer via repeated reserve()/new/memcpy. Instead, measure the exact length first, allocate the
    // string once, then serialize straight into it (no reallocations, no extra copy).
    //
    // This relies on the serialized object being immutable between the two passes: `rsp` holds a
    // shared_ptr to an already-built, read-only RoutingInfo snapshot, so both passes produce the same
    // length. (If it could change concurrently, serializeToUserBuffer would FATAL on overflow.)
    // 第一遍测量完整结果字节数，要求两遍之间快照内容保持不变。
    auto length = serde::serializeLength(result);
    // 用最终返回的字符串直接承载编码输出。
    std::string out;
    // 按测得长度一次调整可写范围，避免编码期间反复扩容。
    out.resize(length);
    // 第二遍直接写入字符串缓冲，长度参数限定可写范围。
    serde::serializeToUserBuffer(result, reinterpret_cast<uint8_t *>(out.data()), length);
    // 返回可独立装入各请求响应包的原始载荷。
    return out;
  }

  // 将已编码的结果压成一个 ZSTD 数据帧，失败时允许发送原始载荷。
  static Bytes compress(const std::string &bytes, uint32_t level) {
    // 根据输入字节数取得最坏情况下需要的输出空间。
    auto bound = ZSTD_compressBound(bytes.size());
    // 构造可写共享字符串，完成后作为只读字节交付。
    auto out = std::make_shared<std::string>();
    // 先把整个容量上界设为可写范围。
    out->resize(bound);
    // 按指定等级一次压缩全部载荷，返回值可能是实际长度或错误码。
    auto ret = ZSTD_compress(out->data(), bound, bytes.data(), bytes.size(), level);
    // 必须先排除错误码，才能把返回值当作输出字节数。
    if (UNLIKELY(ZSTD_isError(ret))) {
      XLOGF(WARNING, "compress routing info payload failed: {}", ZSTD_getErrorName(ret));
      // 丢弃不可用输出，调用者将此结果缓存为回退信号。
      return nullptr;
    }
    // 截去上界中未写入的尾部，只发送实际生成的压缩帧。
    out->resize(ret);
    // 请求释放多余容量，减少长期缓存大块空闲空间的开销。
    out->shrink_to_fit();
    // 交付共享的压缩字节，调用者无需复制整个字符串。
    return out;
  }

  // Reset `entry.*member` to null iff it still holds the failed promise, so a later request retries.
  // 以地址、槽位和承诺身份共同判断能否清理，防止迟到的失败误删新任务。
  void resetPromiseOnError(const flat::RoutingInfo *key, Promise Entry::*member, const Promise &promise) {
    // 重获表锁，编码期间该键可能已被淘汰后重新插入。
    auto map = map_.lock();
    // 编码或压缩期间未持锁，原迭代器可能失效，须按快照地址重新定位。
    auto it = map->find(key);
    // 条目仍在且指定槽仍属于本次失败任务时才允许修改。
    if (it != map->end() && it->second.*member == promise) {
      // 留空该槽供下一次请求重新登记，另一种载荷不受影响。
      it->second.*member = nullptr;
    }
  }

  // 互斥锁只保护快照索引和承诺槽的访问，编码、压缩和协程等待均在锁外完成。
  folly::Synchronized<folly::EvictingCacheMap<const flat::RoutingInfo *, Entry>, std::mutex> map_{
      folly::EvictingCacheMap<const flat::RoutingInfo *, Entry>(kCapacity)};
};

}  // namespace hf3fs::mgmtd
