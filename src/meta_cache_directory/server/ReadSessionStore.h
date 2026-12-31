#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "meta_cache_directory/common/SerdeService.h"
#include "meta_cache_directory/server/ReadSessionTable.h"

namespace hf3fs::meta_cache_directory::server {

// Read sessions of the logical shards hosted by this process. A shard's table is
// allocated on its first request (report or query) and survives instance changes: entries carry
// their own receipt times, so older evidence only extends protection.
//
// Meta forwards reports to the instance named by the shard's control record.
// An instance therefore holds every report of the last TTL only after it has
// been named for a full TTL; until then queries return kReadSessionNotReady.
// The window opens when this process first sees a request for the instance,
// which is no earlier than the record naming it: never too early, possibly late.
//
// Callers check that the instance is the one this process serves.
// 目录服务与后台清扫任务共享这份进程内读会话记录，进程重启后需重新收集。
class ReadSessionStore {
 public:
  // 按本机承载的逻辑分片建索引，所有分片共用向上取整到秒的保护时长。
  ReadSessionStore(std::vector<uint32_t> shards, Duration ttl);

  // 服务层核对实例后传入单个分片的 inode 列表和本批接收时间，成功表示整项已在内存中处理完。
  Result<Void> report(uint32_t shard, const Uuid &instance, std::span<const uint64_t> inodes, BootTime now);
  // 当前实例收集满一个保护周期后才按输入顺序返回状态，否则整项返回未就绪。
  Result<ReadSessionReply> query(uint32_t shard, const Uuid &instance, std::span<const uint64_t> inodes, BootTime now);
  // 后台任务用同一个时间点清理已建表的分片，返回各表清理后的用量之和。
  ReadSessionTable::Usage sweep(BootTime now);

 private:
  // 每个逻辑分片独立追踪实例收集窗口，窗口切换时仍沿用原有会话表。
  struct Shard {
    // 上报和查询在锁内更新窗口并取得表指针，清扫也用这把锁观察首次建表。
    std::mutex mutex;  // guards instance, since and table creation
    // 零值表示尚未观察到非零实例，后续与服务层传来的实例标识比较。
    Uuid instance = Uuid::zero();
    // 记录本次窗口首个请求的启动时钟时间，同实例续报不会推迟查询就绪。
    BootTime since{};
    // 首次上报或查询才分配桶和锁，表的所有权一直保留到分片销毁。
    std::unique_ptr<ReadSessionTable> table;
  };

  // 仅借出本机分片的指针，未承载的分片向调用方返回拒绝请求。
  Result<Shard *> find(uint32_t shard);
  // 在修改窗口或表之前检查整项的编号范围和分片归属。
  static Result<Void> validate(uint32_t shard, std::span<const uint64_t> inodes);
  // Opens a new collection window when the instance changes.
  // 调用者持有分片锁，确保实例标识、起点和首次建表对其他请求一起可见。
  void observe(Shard &shard, const Uuid &instance, BootTime now);
  // Whether a report received at `stamp` still protects its inode at `now`.
  // 按接收秒和保护时长判定是否仍需推迟回收，恰好到期即解除保护。
  bool held(uint32_t stamp, BootTime now) const;

  // 同一秒数用于窗口预热、记录过期和应答中的 TTL 校验。
  const uint32_t ttlSeconds_;
  // 以逻辑分片号索引独占的分片状态，构造后不再增删索引项。
  std::map<uint32_t, std::unique_ptr<Shard>> shards_;
};

}  // namespace hf3fs::meta_cache_directory::server
