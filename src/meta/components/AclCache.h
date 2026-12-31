#pragma once

#include <array>
#include <folly/Random.h>
#include <folly/Synchronized.h>
#include <folly/container/EvictingCacheMap.h>
#include <optional>

#include "common/monitor/Recorder.h"
#include "common/utils/Duration.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
namespace hf3fs::meta::server {

// MetaStore 在本进程内复用父目录权限，路径解析仍按当前用户检查执行权限。
class AclCache {
 public:
  // 按预期总条数分摊容量，各分片独立淘汰。
  AclCache(size_t cacheSize) {
    // 预先建齐分片，后续按目录编号直接取下标。
    for (size_t i = 0; i < kNumShards; i++) {
      // 每片至少容纳 1024 条，淘汰批量设为 128 条。
      shardedMaps_.emplace_back(
          folly::EvictingCacheMap<InodeId, CacheEntry>(std::max(cacheSize / kNumShards, 1ul << 10), 128));
    }
  }

  // 未命中时，路径解析从事务快照读父节点，启用父权限检查的 CachedStatOp 则先查 MetaCache。
  std::optional<Acl> get(InodeId inode, Duration ttl) {
    // 只统计找到且通过本次时效检查的权限副本。
    static monitor::CountRecorder hit("meta_server.aclcache_hit");
    // 查无记录和记录超时共用未命中计数。
    static monitor::CountRecorder miss("meta_server.aclcache_miss");

    // 零时长直接绕过缓存，连命中率统计也跳过。
    if (ttl.count() == 0) {
      return std::nullopt;
    }
    // 保存完整副本，解锁后仍能检查对应的写入时间。
    std::optional<CacheEntry> cached;
    {
      // 与写入和失效路径按同一目录编号选片。
      auto &shard = getShard(inode);
      // 在片锁内完成查找和复制，防止并发淘汰使迭代器失效。
      auto guard = shard.lock();
      // 查找也会调整最近使用顺序，因此需要独占分片。
      auto iter = guard->find(inode);
      // 仅命中时拷贝时间和权限，未找到时保留空值。
      if (iter != guard->end()) {
        cached = iter->second;
      }
    }

    // 分片中没有该目录时由上层决定是否读取 inode。
    if (!cached.has_value()) {
      miss.addSample(1);
      return std::nullopt;
    }
    // 每次查询重新在给定时长的八成到全长之间抽取有效期，分散集中回源。
    auto deadline = cached->timestamp + ttl * folly::Random::randDouble(0.8, 1.0);
    // 超过本次截止点不删记录，下次抽到更长的有效期时同一副本仍可能命中。
    if (deadline < SteadyClock::now()) {
      miss.addSample(1);
      return std::nullopt;
    }
    // 通过时效检查才计入命中，权限是否允许由调用方判断。
    hit.addSample(1);
    // pathComponent 仅在缓存拒绝搜索时绕过缓存复查一次，缓存允许时直接继续解析。
    return cached->acl;
  }

  // 路径解析从目录项或目录 inode 取得权限后按目录编号回填。
  void set(InodeId inode, Acl acl) {
    // 相同目录的不同访问者共用一份权限数据。
    auto &shard = getShard(inode);
    // 持片锁用本机单调时钟和新权限一起替换旧记录。
    shard.lock()->set(inode, {SteadyClock::now(), acl});
  }

  // SetAttr 成功且请求指定了属主、组、权限或标志时删除本机记录，无法撤回读者已复制的 ACL。
  void invalid(InodeId inode) { getShard(inode).lock()->erase(inode); }

 private:
  // 固定分成 32 片，限制单次查找和淘汰的锁范围。
  static constexpr auto kNumShards = 32u;

  // 时间戳与权限放在同一条记录中，读者能一次复制两者。
  struct CacheEntry {
    // 记录本机写入时刻，命中不会续期。
    SteadyTime timestamp;
    // 保存目录的权限信息，不缓存某个用户的鉴权结论。
    Acl acl;
  };
  // 每片由独立互斥锁保护目录编号到权限记录的淘汰表。
  using CacheMap = folly::Synchronized<folly::EvictingCacheMap<InodeId, CacheEntry>, std::mutex>;

  // 返回分片引用，具体操作持锁期间才访问表内容。
  CacheMap &getShard(InodeId inode) {
    // 将目录编号对固定片数取余，读写和删除始终落到同一片。
    auto shardId = inode.u64() % kNumShards;
    return shardedMaps_[shardId];
  }

  // 缓存实例持有全部分片，构造结束后不再改变向量长度。
  std::vector<CacheMap> shardedMaps_;
};

}  // namespace hf3fs::meta::server
