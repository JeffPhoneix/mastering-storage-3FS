#pragma once

#include <algorithm>
#include <set>
#include <vector>

#include "client/mgmtd/MgmtdClientForServer.h"
#include "common/net/Client.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "fdb/FDBConfig.h"
#include "meta_cache_directory/common/Protocol.h"

namespace hf3fs::meta_cache_directory::server {

// 服务器启动时确定分片和物理表，运行期间由生命周期及扫描任务读取可热更新的限制。
class MetaCacheDirectoryConfig : public ConfigBase<MetaCacheDirectoryConfig> {
 public:
  // Node IDs hosting directory shards, in round-robin order. Every cache node
  // must use the same list: node list[i] hosts shard s for every s % size == i.
  // 列表位置决定归属，空列表由服务器启动检查拒绝。
  CONFIG_ITEM(cache_nodes, std::vector<uint32_t>{}, [](auto &nodes) {
    // 每个节点只能占一个轮转位置，否则按首次出现位置枚举会漏掉分片。
    return std::set<uint32_t>(nodes.begin(), nodes.end()).size() == nodes.size();
  });
  // Logical shards sharing one table and state machine. 1 keeps one table per
  // shard (production); larger values are a test facility that trades shard
  // isolation for memory: served shards alias the same words and share the
  // registration and client-identity budgets.
  // 每组至多容纳指定数量的本机分片，默认每片独占物理表。
  CONFIG_ITEM(shards_per_table, uint64_t{1}, ConfigCheckers::checkPositive);
  // 限制每张表上所有客户端的活动登记总数，缩容保留已有登记。
  CONFIG_HOT_UPDATED_ITEM(max_registrations, uint64_t{1000000}, ConfigCheckers::checkPositive);
  // 客户端即使只剩关闭记录也占名额，达到上限时仅拒绝新身份。
  CONFIG_HOT_UPDATED_ITEM(max_clients, uint64_t{65536}, ConfigCheckers::checkPositive);
  // 为访问管理服务的出站连接提供网络配置。
  CONFIG_OBJ(background_client, net::Client::Config);
  // 控制服务器向管理节点发送心跳和刷新路由的行为。
  CONFIG_OBJ(mgmtd_client, hf3fs::client::MgmtdClientForServer::Config);
  // 控制记录和恢复屏障需要可写集群，实际事务使用安全控制引擎。
  CONFIG_OBJ(fdb, kv::fdb::FDBConfig);
  // Back off failed control transitions while the same loop keeps checking health.
  // 迁移失败从失败时刻起退避，期间仍可进行周期性健康读取。
  CONFIG_HOT_UPDATED_ITEM(control_retry_interval, 1_s, [](Duration value) { return value > 0_s; });
  // One lifecycle loop checks health and drives installation, retirement and
  // reactivation. Configuration changes wake its current wait.
  // 从每轮开始计时，探测端也把该间隔计入健康窗口。
  CONFIG_HOT_UPDATED_ITEM(control_check_interval, 1_s, [](Duration value) { return value > 0_s; });
  // Allowed delay beyond the check cadence without a successful health observation.
  // 从启动或上次成功观测起，经过此超时加新旧检查周期中的较大值，探测即拒绝匹配的实例。
  CONFIG_HOT_UPDATED_ITEM(health_timeout, 30_s, [](Duration value) { return value > 0_s; });
  // Wait after retirement before reinstalling; initial startup does not wait.
  // Changes apply to elapsed standby time without restarting the timer or
  // revoking an issued install.
  // 从开始退役时计时，设为零仍需先确认退役且可占用控制记录。
  CONFIG_HOT_UPDATED_ITEM(reactivation_delay, 5_min, [](Duration value) { return value >= 0_s; });
  // 执行器从本轮开始计时，扣除扫描耗时后再等下一轮，间隔截为零微秒会结束周期任务。
  CONFIG_HOT_UPDATED_ITEM(scan_interval, 1_s, [](Duration value) { return value > 0_s; });
  // Clients checked per state-lock hold; cleanup releases the lock and yields
  // between batches without delaying registration recovery to another round.
  // 限制一次持锁检查的客户端数，活跃且无需清理的客户端也计入。
  CONFIG_HOT_UPDATED_ITEM(client_cleanup_batch, uint64_t{512}, ConfigCheckers::checkPositive);
  // Each logical shard scans independently. Bound parallel fence transactions
  // within one shard; ready batches have no inter-batch sleep.
  // 限制单个逻辑分片同时运行的恢复协程数，实际还受批次数约束。
  CONFIG_HOT_UPDATED_ITEM(scan_concurrency, uint64_t{4}, ConfigCheckers::checkPositive);
  // Bounds expired candidates per FDB batch and registrations per local lock
  // hold, including requeue. Only Token entries issue a barrier.
  // 控制每次检查和回填的登记数，送入屏障的令牌数不会超过该值。
  CONFIG_HOT_UPDATED_ITEM(scan_batch, uint64_t{1024}, ConfigCheckers::checkPositive);
  // 以首次登记时间判定是否进入恢复，超龄本身不能证明事务未提交。
  CONFIG_HOT_UPDATED_ITEM(scan_stale_for, 10_s, [](Duration value) { return value > 0_s; });
  // Minimum interval between tombstone generation rotations. Each tombstone
  // survives at least one full interval; keep it above the clients' directory
  // RPC timeout plus queueing.
  // 控制每个客户端两代关闭集合的最短轮换间隔，保护迟到的登记请求。
  CONFIG_HOT_UPDATED_ITEM(closed_retention, 10_s, [](Duration value) { return value > 0_s; });
  // How long a read-session report protects an inode. Meta's read_sessions.ttl must
  // match: GC refuses answers with a different TTL. A new instance answers queries
  // only after collecting for one TTL.
  // 向上取整到秒，收集期从会话存储首次观测到该实例的上报或查询起算。
  CONFIG_ITEM(read_session_ttl, 6_min, [](Duration value) { return value >= 6_min && value < 1_s * (1ull << 31); });
  // Sweeps only reclaim memory; queries judge expiry themselves.
  // 按此间隔回收过期条目的空间，查询仍按接收时间自行判断。
  CONFIG_HOT_UPDATED_ITEM(read_session_sweep_interval, 1_min, [](Duration value) { return value > 0_s; });
  // Read-session reports and queries run in this pool, not on the RPC processor
  // threads, so their per-inode table work never delays begin/finish. A full queue
  // refuses them; reporters retry and GC treats the inodes as unanswered. Pooled
  // requests skip the processor's admission check but still count toward its
  // in-flight total, so queue_size + coroutines_num must stay below the
  // processor's max_processing_requests_num (4096 by default; the queue takes about
  // half, leaving the rest to begin/finish/probe). Threads form groups of 8 fixed at
  // startup; a hot update must keep threads_num at least the group count.
  // 独立配置上报和查询共用的协程池，启动时按线程数划分执行组。
  CONFIG_OBJ(read_session_pool, DynamicCoroutinesPool::Config, [](DynamicCoroutinesPool::Config &config) {
    // 默认十六个线程按服务器的分组公式形成两组。
    config.set_threads_num(16);
    // 协程数量限制同时取出执行的会话任务规模。
    config.set_coroutines_num(32);
    // 队列额满时新请求可能被拒绝，调用端需处理缺失结果。
    config.set_queue_size(2048);
  });

 public:
  // Round-robin shard ownership: the node at position i of `cache_nodes` hosts
  // shards i, i + N, ... Empty when the node is not in the list.
  // 按节点编号计算本机应服务的全部逻辑分片。
  std::vector<uint32_t> ownedShards(uint32_t nodeId) const {
    // 直接使用配置顺序，排序会改变节点与分片的对应关系。
    const auto &nodes = cache_nodes();
    // 找到节点在轮转序列中的起始下标。
    auto it = std::find(nodes.begin(), nodes.end(), nodeId);
    // 空列表或未列入的节点都没有分片，避免以零步长遍历。
    if (it == nodes.end()) return {};
    std::vector<uint32_t> shards;
    // 每跨过一轮节点就回到本机，到协议规定的分片总数为止。
    for (auto shard = static_cast<size_t>(it - nodes.begin()); shard < Layout::shardCount(); shard += nodes.size()) {
      // 保存全局逻辑编号，供请求路由和控制键寻址。
      shards.push_back(static_cast<uint32_t>(shard));
    }
    // 返回按分片号递增的本机清单。
    return shards;
  }

  // Physical tables for this node: owned shards are grouped in order, at most
  // shards_per_table logical shards per table. Every group is served by one
  // DirectoryShard and therefore one 512 MiB table.
  // 将本机清单切成物理表分组，组内逻辑编号无需连续。
  std::vector<std::vector<uint32_t>> ownedShardTables(uint32_t nodeId) const {
    // 先按全局轮转规则筛出本机分片，避免跨节点共用一张表。
    auto owned = ownedShards(nodeId);
    // 分组步长至少为一，保证每轮都能推进。
    const auto perTable = static_cast<size_t>(std::max<uint64_t>(shards_per_table(), 1));
    std::vector<std::vector<uint32_t>> tables;
    // 从尚未分组的首个位置开始，每次生成一张表的成员列表。
    for (size_t first = 0; first < owned.size(); first += perTable) {
      // 最后一组不足额时把右开边界截到清单末端。
      const auto last = std::min(first + perTable, owned.size());
      // 拷贝本组编号，服务器随后为这一组分配一次注册内存。
      tables.emplace_back(owned.begin() + first, owned.begin() + last);
    }
    // 返回的组数决定启动时的表内存预算。
    return tables;
  }
};

}  // namespace hf3fs::meta_cache_directory::server
