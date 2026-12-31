#include "meta_cache_directory/server/ReadSessionStore.h"

#include <chrono>

#include "common/monitor/Recorder.h"

namespace hf3fs::meta_cache_directory::server {
namespace {
monitor::CountRecorder reportedInodes("meta_cache_directory.server.read_session_reported");
monitor::CountRecorder queriedInodes("meta_cache_directory.server.read_session_queried");
monitor::CountRecorder notReady("meta_cache_directory.server.read_session_not_ready");
monitor::ValueRecorder entries("meta_cache_directory.server.read_session_entries", std::nullopt, false, true);
monitor::ValueRecorder allocatedBytes("meta_cache_directory.server.read_session_allocated_bytes",
                                      std::nullopt,
                                      false,
                                      true);

// 接收时刻存在不足一秒的尾数时进到下一秒，避免截断读保护时间。
int64_t ceilSeconds(BootTime time) { return std::chrono::ceil<std::chrono::seconds>(time.time_since_epoch()).count(); }
// 截止时间都是整秒，清扫向下取整后用小于等于判断，与查询的失效边界一致。
int64_t floorSeconds(BootTime time) {
  // 以启动时钟原点为基准，与表中接收秒使用同一时间轴。
  return std::chrono::floor<std::chrono::seconds>(time.time_since_epoch()).count();
}
// Whole BootClock seconds, rounded up so protection never ends early.
// 将服务端接收时间压成桶内的 32 位秒值，客户端采样时间只参与上游新鲜度检查。
uint32_t receiptStamp(BootTime now) { return static_cast<uint32_t>(ceilSeconds(now)); }
}  // namespace

// 服务器启动时传入本机负责的分片列表和配置的读会话保护时长。
ReadSessionStore::ReadSessionStore(std::vector<uint32_t> shards, Duration ttl)
    // TTL 含小数秒时进到下一个整秒，与 Meta 的 ReadSessionManager::ttlSeconds 取整方式一致。
    : ttlSeconds_(static_cast<uint32_t>(std::chrono::ceil<std::chrono::seconds>(ttl).count())) {
  // 先为每个分片建立独立的窗口状态，避免启动时为未访问的分片分配整张表。
  for (auto shard : shards) shards_.emplace(shard, std::make_unique<Shard>());
}

// 按请求中的逻辑分片号查找本进程持有的会话状态。
Result<ReadSessionStore::Shard *> ReadSessionStore::find(uint32_t shard) {
  // 构造后索引保持不变，查找无需获取保护窗口的分片锁。
  auto it = shards_.find(shard);
  // 本机不承载该分片时拒绝请求，不能用空表代替目标节点的记录。
  if (it == shards_.end()) return makeError(RPCCode::kRequestRefused, "read-session shard is not hosted on this node");
  // 分片由索引独占，调用期间可借用指针访问其锁和表。
  return it->second.get();
}

// 在分片内逐项核对编号，避免错误路由或截断高位后混淆不同 inode。
Result<Void> ReadSessionStore::validate(uint32_t shard, std::span<const uint64_t> inodes) {
  // 同一请求项的所有 inode 必须能放入同一张分片表。
  for (auto inode : inodes) {
    // 先排除超出 57 位的编号，再按客户端相同的布局计算所属分片。
    if (inode > ReadSessionLayout::kMaxId || ReadSessionLayout::shardOf(inode) != shard)
      // 任一编号不合法就拒绝整个分片项，前面的编号也不会写入。
      return makeError(StatusCode::kInvalidArg, "read-session inode does not belong to the shard");
  }
  // 全部通过后才允许打开收集窗口，空列表在此也能通过。
  return Void{};
}

// 上报与查询在分片锁内共用此入口，以首次观察到实例的时间开始收集。
void ReadSessionStore::observe(Shard &shard, const Uuid &instance, BootTime now) {
  // 服务层核对实例时用的目录锁已释放，这里按取得分片锁的顺序比较实例，不能假定请求按换代顺序到达。
  if (shard.instance != instance) {
    // 只要标识不同就切换窗口，即使是先通过校验、后拿到锁的旧实例请求。
    shard.instance = instance;
    // 用本批采样时间重设起点，同一实例连续上报或查询都不会推迟就绪。
    shard.since = now;
  }
  // 只有首次访问分片才建表，切换实例后旧记录仍按各自的接收秒自然到期。
  if (!shard.table) shard.table = std::make_unique<ReadSessionTable>(ttlSeconds_);
}

// 同步接收一个分片的上报，即使窗口尚未就绪也要积累读保护记录。
Result<Void> ReadSessionStore::report(uint32_t shardId,
                                      const Uuid &instance,
                                      std::span<const uint64_t> inodes,
                                      BootTime now) {
  // 先按上报项的分片号定位本机状态。
  auto shard = find(shardId);
  // 查找失败直接把拒绝原因交给服务层填入该项结果。
  RETURN_ON_ERROR(shard);
  // 先校验整组编号，防止无效上报重开窗口或仅更新部分记录。
  RETURN_ON_ERROR(validate(shardId, inodes));
  // 仅在分片锁内获取表指针，后续写入由表内的锁协调。
  ReadSessionTable *table = nullptr;
  {
    // 串行化同分片的首次建表和窗口切换，避免并发请求各自分配一张表。
    std::lock_guard lock((*shard)->mutex);
    // 用服务层为整批 RPC 采集的时间观察实例，排队等锁不会推迟该时间戳。
    observe(**shard, instance, now);
    // 表创建后不会因实例变更而替换，可以解锁后再逐桶更新。
    table = (*shard)->table.get();
  }
  // The table lives as long as this store; its stripes serialize the updates.
  // 整项共用一个向上取整的接收秒，表内只允许较新的上报推进已有时间戳。
  table->record(inodes, receiptStamp(now));
  // 按输入的 inode 个数统计成功上报，重复续期也计入。
  reportedInodes.addSample(inodes.size());
  // 所有逐键更新完成后才返回该项成功，服务层继续汇集同批其他项。
  return Void{};
}

// 查询直接比较保护截止点，即使后台尚未清掉过期记录也能判为空闲。
bool ReadSessionStore::held(uint32_t stamp, BootTime now) const {
  // 先用宽整数计算截止秒，再与未取整的查询时间严格比较，到期瞬间即失效。
  return now < BootTime(std::chrono::seconds(int64_t(stamp) + ttlSeconds_));
}

// 仅在当前实例的收集窗口完整时才回答该分片的读保护状态。
Result<ReadSessionReply> ReadSessionStore::query(uint32_t shardId,
                                                 const Uuid &instance,
                                                 std::span<const uint64_t> inodes,
                                                 BootTime now) {
  // 从本机索引取得目标分片，不能跨分片借用其他表的收集窗口。
  auto shard = find(shardId);
  // 未承载时将拒绝错误返回给本项，不生成空闲状态。
  RETURN_ON_ERROR(shard);
  // 整组通过布局校验后才能查询，避免错误的桶内键命中其他 inode。
  RETURN_ON_ERROR(validate(shardId, inodes));
  // 表指针只在通过窗口检查后才会带出临界区。
  ReadSessionTable *table = nullptr;
  {
    // 把实例观察与就绪判断放在同一把分片锁下，防止中途被另一请求重置起点。
    std::lock_guard lock((*shard)->mutex);
    // 即使一直没有上报，首个查询也会建表并启动收集窗口。
    observe(**shard, instance, now);
    // 未满一个 TTL 时旧实例仍可能持有有效报告，当前表缺项不足以证明空闲。
    if (now < (*shard)->since + std::chrono::seconds(ttlSeconds_)) {
      // 一次未就绪按分片请求项计数，与该项包含的 inode 数无关。
      notReady.addSample(1);
      // 保留窗口供后续请求复查，ReadSessionClient 会让本项所有位置保持无答复。
      return makeError(MetaCode::kReadSessionNotReady, "read-session collection window is incomplete");
    }
    // 窗口已满后借出表指针，逐键查找期间无需占用分片锁。
    table = (*shard)->table.get();
  }
  // 为本分片项单独组织应答，服务层按请求项顺序收集结果。
  ReadSessionReply reply;
  // 返回配置的保护时长供 Meta 校验，不能据此推算某个 inode 还剩几秒。
  reply.ttlSeconds = ttlSeconds_;
  // 每个输入位置都需要一个答案，包括重复出现的编号。
  reply.states.reserve(inodes.size());
  // 保持分组内顺序，客户端才能按保存的位置还原到原始请求。
  for (auto inode : inodes) {
    // 每次查找独立加锁，即使同一编号出现两次，中间插入的续报也可能让两次答案不同。
    auto stamp = table->find(inode);
    // 命中且未到期才返回持有，空闲只表示通过读会话检查，GC 仍要检查写会话等条件。
    reply.states.push_back(stamp && held(*stamp, now) ? ReadSessionState::kHeld : ReadSessionState::kIdle);
  }
  // 仅将通过窗口检查并生成答案的 inode 计入查询量。
  queriedInodes.addSample(inodes.size());
  // 将完整的有序状态列表交回服务层，不暴露桶内时间戳。
  return reply;
}

// 后台周期任务逐分片回收过期读记录并汇总内存占用。
ReadSessionTable::Usage ReadSessionStore::sweep(BootTime now) {
  // 整轮采用同一个向下取整的截止秒，扫描耗时不会改变后续分片的判断基准。
  const auto stamp = static_cast<uint32_t>(floorSeconds(now));
  // 从零开始累计，未创建会话表的分片不贡献桶和锁的开销。
  ReadSessionTable::Usage total;
  // 逐个检查启动时登记的本机分片，各分片可以独立接收请求。
  for (auto &[id, shard] : shards_) {
    // 每轮重新取表指针，未访问的分片可能仍无表可扫。
    ReadSessionTable *table = nullptr;
    {
      // 与首次建表使用同一把锁，避免读到尚未发布的表指针。
      std::lock_guard lock(shard->mutex);
      // 只在锁内读取所有权对象，耗时的全表扫描留到解锁后。
      table = shard->table.get();
    }
    // 跳过未建表的分片，清扫本身不会启动收集窗口。
    if (!table) continue;
    // 由表逐个锁分区删除过期记录，返回修整容量后的用量。
    auto usage = table->sweep(stamp);
    // 累加各表清扫时留下的键数，续报次数不增加同一键的占用。
    total.entries += usage.entries;
    // 按表累加固定开销及保留容量，空桶仍有桶头开销。
    total.bytes += usage.bytes;
  }
  // Shards and stripes are swept one at a time; this is not a simultaneous snapshot.
  // 发布本轮遍历得到的条目总数，期间其他分区仍可发生写入。
  entries.set(total.entries);
  // 将同一轮统计的表空间字节数单独上报。
  allocatedBytes.set(total.bytes);
  // 周期任务忽略返回值，本轮用量已通过上面的两个指标发布。
  return total;
}

}  // namespace hf3fs::meta_cache_directory::server
