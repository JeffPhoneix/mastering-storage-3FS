#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

#include "fbs/meta/Schema.h"
#include "fbs/meta/ValueCache.h"

namespace hf3fs::meta::client {

// Client-side copies for conditional stat requests: inodes exactly as a Meta
// server returned them, and single-name lookups, each with the version that
// labeled the reply. Copies never answer a call by themselves; every stat
// still asks a server, which answers "not modified" for a copy that is still
// current. Correctness therefore never depends on invalidating this cache, and
// it may be shared by all users of a client: the server checks the caller.
//
// Copies are kept serialized in the ValueCache Meta also uses: one contiguous
// value per copy, decoded only when the server confirms it. Inodes are stored
// raw, before any client-side adjustment (such as lazy EOF resolution),
// because "not modified" refers to the server's value; their ids are the keys.
// 不同用户可共用副本，stat 和 batchStat 仍须以本次调用者的身份向 Meta 验证。
class StatVersionCache {
 public:
  // 0 bytes disables the cache; shards is rounded up to a power of two.
  // 按字节预算和期望分片数创建缓存，默认按最近最少使用顺序淘汰。
  StatVersionCache(size_t capacityBytes, size_t shards, ValueCache::Eviction eviction = ValueCache::Eviction::LRU);
  // 客户端初始化和配置更新时传入 S3FIFO 参数，采用 LRU 的实例会忽略这些调整。
  void setS3Fifo(const ValueCache::S3FifoOptions &options) { values_.setS3Fifo(options); }

  // 只检查构造时的总字节数是否大于零，调用方另查运行时开关，条目能否驻留取决于分片预算。
  bool enabled() const { return enabled_; }

  // The copy of an inode; decode it only once the server says it is current.
  // 按目标编号取得可跨 RPC 持有的只读句柄，未命中时请求不携带该 inode 的版本。
  ValueCache::Handle inode(InodeId id);
  // 调用方核对未修改应答和版本后，传入发包时的编号与副本，解码失败会使整次查询失败。
  static Result<Inode> decode(InodeId id, const ValueCache::Entry &copy);
  // Keeps the newer of two copies of one inode. An unlabeled reply (version
  // 0: an older Meta, or one not validating copies) drops the copy instead,
  // which the reply has superseded.
  // 在解析延迟文件长度前保存 Meta 返回的原始属性，版本只覆盖这份原始值。
  void putInode(const Inode &inode, uint64_t version);
  // Drops a copy whose inode is gone; it could never be current again.
  // 按编号移除索引中的当前副本，已发出查询持有的句柄仍有效。
  void eraseInode(InodeId id);

  // 单个名字只缓存目标编号和目录项版本，目标属性另按编号查找。
  struct Entry {
    // 用缓存的目标编号查属性副本，命中后才把它填入 cachedInodeId。
    InodeId id;
    // 只标识名字到编号的绑定，putEntry 遇到零版本会删除映射。
    uint64_t version = 0;
  };
  // 按父目录和单个名字查找映射，缺失或字节长度异常都按未命中返回。
  std::optional<Entry> entry(InodeId parent, std::string_view name);
  // As putInode(), for a single-name lookup.
  // 用目标编号和目录项自己的版本更新映射，零版本会撤销该名字的副本。
  void putEntry(InodeId parent, std::string_view name, InodeId id, uint64_t version);
  // 只删除指定目录下的名字，其他硬链接仍可使用按编号保存的属性。
  void eraseEntry(InodeId parent, std::string_view name);

  // Drops up to maxCopies copies in eviction order; returns how many.
  // 运行时停用后，releaseStatCopies 每轮最多移除 1024 条，返回零或重新启用时停止。
  size_t release(size_t maxCopies) { return values_.evict(maxCopies); }

 private:
  // 容量开关在实例存活期间固定，运行时停用仍允许后台回收旧条目。
  const bool enabled_;
  // 两种键共用分片预算和淘汰策略，每次查找或更新由 ValueCache 在对应分片内加锁。
  ValueCache values_;
};

}  // namespace hf3fs::meta::client
