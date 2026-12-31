#pragma once

#include "erasure_coding/ErasureCodeFactory.h"
#include "erasure_coding/IErasureCode.h"

namespace hf3fs::storage::client::blob {

// Blob 元数据中的编码类型沿用纠删库的算法枚举。
using EncodingType = erasure_coding::EncodingType;
// 算法、数据片数、校验片数和字长共同决定实例缓存键。
using EncodingArgs = erasure_coding::EncodingArgs;
// Blob 通过此接口查询对齐要求、选择可用片并执行编解码。
using IErasureCode = erasure_coding::IErasureCode;
// 全局表持有实例，BlobMeta 取出的裸指针在协程换线程后仍可使用。
using IErasureCodePtr = std::shared_ptr<IErasureCode>;

// 为 Blob 读写按编码参数复用实例，并缓存分片布局所需的对齐信息。
class ErasureCodeFactory {
 public:
  // 返回可跨请求共享的实例，底层工厂创建失败时返回空指针。
  static IErasureCodePtr createErasureCode(const EncodingArgs &args) {
    // 进程内按完整参数保存成功创建的实例，表中引用让请求结束后实例仍然有效。
    static folly::Synchronized<std::unordered_map<EncodingArgs, IErasureCodePtr>> map;
    {
      // 共享锁允许多个线程同时查表，阻止写线程在查找期间修改容器。
      auto rlock = map.rlock();
      // 同一算法的不同片数不能共用编码实例。
      auto iter = rlock->find(args);
      // 命中时无需参与独占创建，离开作用域即释放读锁。
      if (iter != rlock->end()) {
        // 在锁内复制共享指针，调用者无需持锁执行编解码。
        return iter->second;
      }
    }

    // Create under the write lock so concurrent callers never construct duplicate
    // instances: a losing duplicate would be destroyed right after use, and
    // liberasurecode's instance registry is not safe against concurrent
    // create/destroy while other threads look up descriptors.
    // 先退出读锁作用域再独占全表，把复查、实例创建和发布连在一起。
    auto wlock = map.wlock();
    // 换锁期间其他线程可能已完成相同参数的初始化。
    auto iter = wlock->find(args);
    // 复查命中就复用已有实例，避免重复注册后又销毁临时实例。
    if (iter != wlock->end()) {
      // 返回时释放写锁，让等待中的其他参数查询继续。
      return iter->second;
    }
    // 写锁覆盖底层注册，避免同一组参数重复注册后又并发销毁多余实例。
    auto ec = erasure_coding::ErasureCodeFactory::createErasureCode(args);
    // 失败不占缓存项，后续请求仍可重新尝试创建。
    if (ec) {
      // 全局表保留一份引用，线程缓存销毁不会使其他请求的实例失效。
      wlock->try_emplace(args, ec);
    }
    // 将成功实例或空指针交回调用方，退出时自动释放独占锁。
    return ec;
  }

  // 将实例和该实例查询出的对齐粒度作为一项保存在当前线程。
  struct CachedInstance {
    // 保存共享引用，供 BlobMeta 获取同一实例的借用指针。
    IErasureCodePtr instance;
    // 以字节计的对齐粒度，BlobMeta 取出后要求其为一字节。
    int alignSize;
  };

  // Thread-local front cache: avoids the shared-lock rlock on every call and the
  // liberasurecode registry lookup in getAlignSize, both of which contend badly
  // when many threads read concurrently. Instances are immutable once created.
  // BlobMeta 在当前线程取出实例指针和对齐值，随对象长度变化的片长由它另算。
  static const CachedInstance *getCachedInstance(const EncodingArgs &args) {
    // 各线程独立保存参数到缓存项的映射，命中时不争用全局读锁。
    thread_local std::unordered_map<EncodingArgs, CachedInstance> tlCache;
    // 热路径直接复用已经查过对齐要求的实例。
    if (auto iter = tlCache.find(args); iter != tlCache.end()) {
      // 地址属于当前线程的表，调用方只需取出实例和对齐值。
      return &iter->second;
    }
    // 首次在本线程使用这组参数时先从全局表取得共享实例。
    auto ec = createErasureCode(args);
    // 创建失败就无法查询对齐要求，交给 BlobMeta 报告参数无效。
    if (!ec) {
      return nullptr;
    }
    // 只在填充线程缓存时查询底层库的对齐粒度。
    auto alignSize = ec->getAlignSize();
    // 对齐查询失败只留下全局实例，下次在本线程查找时会重试查询。
    if (!alignSize) {
      return nullptr;
    }
    // 同时存入实例引用和成功取得的粒度，返回表内元素而非局部对象。
    return &tlCache.emplace(args, CachedInstance{std::move(ec), *alignSize}).first->second;
  }
};

}  // namespace hf3fs::storage::client::blob