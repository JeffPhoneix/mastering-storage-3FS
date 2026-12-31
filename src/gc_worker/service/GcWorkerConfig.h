#pragma once

#include <optional>
#include <string_view>

#include "analytics/StructuredTraceLog.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/mgmtd/MgmtdClientForServer.h"
#include "client/storage/StorageClient.h"
#include "common/net/Client.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/Size.h"
#include "gc_worker/protocol/EventLog.h"
#include "gc_worker/service/GcWorkerTypes.h"

namespace hf3fs::gc_worker::server {

/// Parse a "HH:MM" wall-clock time into minutes since midnight.  Returns
/// std::nullopt when the text is not of that form or out of range.  With
/// @param allowEndOfDay, "24:00" is accepted as 1440 minutes so an exclusive
/// window end can point at midnight.
// 把删除窗口的本地钟点解析为当日分钟数，失败以空值交给配置校验器。
inline std::optional<uint32_t> parseClockMinute(std::string_view text, bool allowEndOfDay = false) {
  // 仅接受十进制数字字符，后续可直接按字符差值计算。
  auto isDigit = [](char c) { return c >= '0' && c <= '9'; };
  // 先检查长度再读固定位置，要求两位小时、冒号和两位分钟。
  if (text.size() != 5 || text[2] != ':' || !isDigit(text[0]) || !isDigit(text[1]) || !isDigit(text[3]) ||
      !isDigit(text[4])) {
    // 格式不符时拒绝该端点，避免将非法文本当成午夜。
    return std::nullopt;
  }
  // 按十进制组合小时的十位和个位。
  auto hour = static_cast<uint32_t>((text[0] - '0') * 10 + (text[1] - '0'));
  // 独立解析分钟，稍后检查是否越界。
  auto minute = static_cast<uint32_t>((text[3] - '0') * 10 + (text[4] - '0'));
  // 分钟达到六十不能自动进位到下一小时。
  if (minute >= 60) {
    // 将越界分钟反馈为无效配置。
    return std::nullopt;
  }
  // 二十四点单独判断，只能作为允许日末的端点。
  if (hour == 24) {
    // 仅允许结束时间用 24:00 表示距当天零点 1440 分钟的边界。
    return allowEndOfDay && minute == 0 ? std::optional<uint32_t>{24 * 60} : std::nullopt;
  }
  // 排除超过日末的其他小时值。
  if (hour >= 24) {
    // 不对超范围小时取模，防止无意改变窗口。
    return std::nullopt;
  }
  // 返回从零点算起的分钟偏移，供跨午夜区间比较。
  return hour * 60 + minute;
}

/// Time-of-day rule that enlarges the delete batch size.  While the configured
/// window is active in the host's local time zone, gc_delete_batch_size is multiplied
/// so one conditional-remove call carries more blobs.  This changes neither the
/// per-round eviction budget nor the boost trigger; boost mode scales the enlarged
/// batch size.
// 按主机本地时间放大删除批量，同时影响残留清理的处理批次。
class GcDeleteBatchWindowConfig : public ConfigBase<GcDeleteBatchWindowConfig> {
 public:
  // Enable the rule.  When disabled, gc_delete_batch_size is used as-is.
  // 关闭时窗口计划不生效，基础批量仍可参与积压加速。
  CONFIG_HOT_UPDATED_ITEM(enable, true);

  // Window start time of day in the host's local time zone, inclusive, "HH:MM".
  // 起点包含在窗口内，校验时不允许用二十四点作起点。
  CONFIG_HOT_UPDATED_ITEM(start_time, String{"00:00"}, [](const String &v) { return parseClockMinute(v).has_value(); });

  // Window end time of day in the host's local time zone, exclusive, "HH:MM";
  // "24:00" means end of day.  A start later than the end wraps over midnight, and equal
  // start/end values make an empty window that is never active.
  // 终点不包含在窗口内，早于起点则跨午夜，相等则窗口为空。
  CONFIG_HOT_UPDATED_ITEM(end_time, String{"07:00"}, [](const String &v) {
    // 仅此端点开启日末解析，允许窗口覆盖到当天结束。
    return parseClockMinute(v, /*allowEndOfDay=*/true).has_value();
  });

  // Factor applied to gc_delete_batch_size while the window is active.  Must be
  // positive; the resulting batch size saturates at the uint32 maximum.
  // 倍数必须为正，计算时按无符号三十二位上限饱和。
  CONFIG_HOT_UPDATED_ITEM(multiplier, 2u, [](uint32_t v) { return v > 0; });
};

/// A GC rule combining a capacity budget with an optional STATE idle-time limit.
/// The specified tables and any matched undefined tables share
/// capacity_ratio * chain_capacity_limit bytes;
/// the global watermark rule is evaluated separately.
// 对命中的对象共用一份链级保留预算，可另设状态对象空闲截止时间。
class GcRuleConfig : public ConfigBase<GcRuleConfig> {
 public:
  // Table names this rule applies to.
  // 按有效表名匹配，多个表一起消耗本规则预算。
  CONFIG_ITEM(tables, std::vector<String>{});
  // Also match blobs whose physical table is absent from the KvCacheClient effective table snapshot.
  // Virtual tables backed by a configured physical table are still defined.
  // 额外匹配生效配置之外的物理表，即使名称未列入规则也可命中。
  CONFIG_ITEM(match_undefined_tables, false);
  // Maximum fraction of chain capacity limit these tables may occupy.
  // 链容量上限乘以此比例后取整，零预算无法保留正长度对象。
  CONFIG_ITEM(capacity_ratio, double{1.0}, [](double v) { return v >= 0.0 && v <= 1.0; });
  // Maximum time a matching STATE blob may remain unused, based on its merged
  // effective access time (including a still-valid secondary timestamp).
  // Expired STATE blobs are evicted even if capacity is available. 0s disables.
  // 正值时仅当状态对象的有效访问时间严格早于链扫描起点减去此时长才算过期，零禁用。
  CONFIG_ITEM(state_max_idle_time, 0_s, [](Duration v) { return v >= 0_s; });
  // Optional user type this rule applies to.  When specified, the rule is only applied to chains whose most recent
  // access (read or write) was by a user of this type.  This allows different GC policies for different user types,
  // e.g. more aggressive eviction for API users and more lenient retention for web users.  When set to ANY (the
  // default), the rule applies to all chains regardless of user type.
  // 实现按每个对象的用户类型过滤，表规则把任意和未知都视为不限类型。
  CONFIG_HOT_UPDATED_ITEM(user_type, UserType::ANY);
};

// 复用规则同时约束类别、访问次数、深度和年龄，命中后以访问次数作为优先级。
class ReuseRuleConfig : public ConfigBase<ReuseRuleConfig> {
 public:
  // blob_type of the entry
  // 指定对象类型，任意类型或条目类型未知时不以此条件排除。
  CONFIG_ITEM(blob_type, BlobType::ANY);
  // user_type of the entry
  // 按对象用户类别匹配，未知用户条目会跳过此类别检查。
  CONFIG_ITEM(user_type, UserType::ANY);
  // access_count of the entry
  // 要求合并后的访问次数精确相等，默认零只匹配零次访问。
  CONFIG_ITEM(access_count, uint64_t{0});
  // the lower bound of the block depth of the entry
  // 元数据深度达到下界即可匹配，零不排除根对象。
  CONFIG_ITEM(depth_lower_bound, uint64_t{0});
  // the lower bound of the evict age (current_time - last_access_time) of the entry
  // 与大对象加成前的秒级年龄比较，达到下界才满足该条件。
  CONFIG_ITEM(evict_age_lower_bound, 0_s);
};

// Used to calculate priority of each entry
// entries with low priority are evicted first
// 将复用判定限定在一组有效表内，未命中的条目保留默认最高优先级。
class GcPriorityCalcRuleConfig : public ConfigBase<GcPriorityCalcRuleConfig> {
 public:
  // Table names this rule applies to.
  // 表名列表为空时处理器不创建优先级计算器。
  CONFIG_HOT_UPDATED_ITEM(tables, std::vector<String>{});
  // reuse rules
  // 按配置顺序查找首个匹配项，规则为空则所有对象保留默认优先级。
  CONFIG_HOT_UPDATED_ITEM(reuse_rules, std::vector<ReuseRuleConfig>{});

 public:
  // 比较两份优先级配置是否具有相同的表和规则序列。
  bool operator==(const GcPriorityCalcRuleConfig &o) const {
    // 两个向量都按顺序比较，任一变化都会使配置不相等。
    return tables() == o.tables() && reuse_rules() == o.reuse_rules();
  }

  // 复用相等判断，使差异检测覆盖相同字段。
  bool operator!=(const GcPriorityCalcRuleConfig &o) const { return !(*this == o); }
};

/// Boost-mode deletion for chains with an eviction backlog larger than
/// gc_evict_size_limit_per_chain.  While active, Phase 3 scales the delete batch
/// size with the backlog ratio (capped at 2x) and keeps several conditional-remove
/// batches in flight so the chain reaches its per-round eviction budget faster.
// 当候选字节数严格超过非零单链预算时，可放大批量、并发度和预算。
class GcDeleteBoostConfig : public ConfigBase<GcDeleteBoostConfig> {
 public:
  // Enable boost mode.  When disabled, Phase 3 always deletes serially with
  // gc_delete_batch_size, regardless of how much the chain has to delete.
  // 默认关闭积压加速，时间窗口调整仍然独立生效。
  CONFIG_HOT_UPDATED_ITEM(enable, false);

  // Cap on how much the backlog ratio may enlarge the base delete batch size
  // while boosted.  Must be >= 1.0; 1.0 keeps the base batch size.
  // 限制候选量与预算之比对批量的放大幅度，一表示保持原批量。
  CONFIG_HOT_UPDATED_ITEM(max_batch_ratio, 2.0, [](double v) { return v >= 1.0; });

  // Maximum number of conditional-remove batches kept in flight for one chain.
  // 1 keeps deletion serial.  Must be positive.
  // 控制一条链同一波并行处理的批数，一表示串行。
  CONFIG_HOT_UPDATED_ITEM(max_concurrency, 4u, [](uint32_t v) { return v > 0; });

  // Multiplier applied to gc_evict_size_limit_per_chain while boost mode is
  // active, so a boosted chain may delete this many times its normal per-round
  // budget.  1.0 keeps the base budget.  Must be >= 1.
  // 放大本轮成功删除字节门槛，计算超出整数范围时取最大值。
  CONFIG_HOT_UPDATED_ITEM(evict_size_limit_multiplier, 2.0, [](double v) { return v >= 1.0; });
};

// 按对象用户属性将已配置的物理表细分为统计和规则使用的虚拟表。
class VirtualTableMappingConfig : public ConfigBase<VirtualTableMappingConfig> {
 public:
  // the table mapped from
  // 仅对列表内的已定义物理表收集该映射。
  CONFIG_ITEM(source_table_names, std::vector<String>{});

  // the name of virtual table
  // 多条映射同时命中时，后面的名称覆盖前面的结果，删除仍用物理表。
  CONFIG_ITEM(virtual_table_name, String{});

  // only username matching one of these prefixes are mapped
  // 非空列表要求用户名称命中至少一个非空前缀。
  CONFIG_ITEM(user_id_prefixes, std::vector<String>{});

  // Optional userAttrs["uid"] hash bucket range [begin, end).  A blob matches when
  // int(md5(uid).hexdigest(), 16) % 8192 is in this range.  The range
  // is disabled when begin == end.
  // 原始用户标识散列到 8192 个桶，起点包含在匹配区间内。
  CONFIG_ITEM(raw_user_id_bucket_begin, uint32_t{0}, [](uint32_t v) { return v <= 8192; });
  // 终点不含在区间内，起点大于或等于终点时不启用桶条件。
  CONFIG_ITEM(raw_user_id_bucket_end, uint32_t{0}, [](uint32_t v) { return v <= 8192; });

  // 与原始属性 utype 精确匹配，区别于表规则使用的 usertype。
  CONFIG_ITEM(user_type, String{});
};

// 汇总回收进程的出站连接、扫描节奏、保留策略和并发资源设置。
class GcWorkerConfig : public ConfigBase<GcWorkerConfig> {
 public:
  // 后台网络客户端为访问管理端的真实桩创建请求上下文。
  CONFIG_OBJ(background_client, net::Client::Config);
  // 运行期管理客户端用此配置维护心跳和路由缓存。
  CONFIG_OBJ(mgmtd_client, ::hf3fs::client::MgmtdClientForServer::Config);

  // Storage client for lightweight operations (spaceInfo queries for capacity computation).
  // 空间查询客户端与对象客户端共用这份存储访问配置。
  CONFIG_OBJ(storage_client, storage::client::StorageClient::Config, [](storage::client::StorageClient::Config &c) {
    // 默认选择事务存储客户端，条件删除可组合多个块更新。
    c.set_implementation_type(storage::client::StorageClient::ImplementationType::Txn);
    // 将存储网络客户端默认压缩级别设为一级。
    c.net_client().set_default_compression_level(1u);
  });

  // KvCache client for blob listing and removal.
  // Storage requests carry the fixed GC worker UID by default.
  // 对象客户端提供生效表快照、分页列举和条件删除接口。
  CONFIG_OBJ(kvcache_client, kvcache::KvCacheClientConfig, [](kvcache::KvCacheClientConfig &c) {
    // 存储请求默认携带回收进程专用的用户编号。
    c.set_uid(storage::kGcWorkerUid);
  });

  // Known table names and layouts come from KvCacheClient's accepted table snapshot.
  // Undefined tables are discovered on every locally owned CR chain.

  // Interval between GC scan cycles.
  // 运行器按轮次起点计算间隔，默认五分钟，零会在当轮结束后停止循环。
  CONFIG_HOT_UPDATED_ITEM(gc_scan_interval, 300_s);

  // Implicit global rule: maximum fraction of chain capacity that configured
  // and virtual tables may jointly occupy. Always active regardless of gc_rules.
  // Default 0.9 means blobs are evicted when total usage exceeds 90% of capacity.
  // 隐式首条规则按此比例分配保留预算，未定义表跳过该规则。
  CONFIG_HOT_UPDATED_ITEM(gc_watermark_ratio, 0.9, [](double v) { return v >= 0.0 && v <= 1.0; });

  // Maximum number of blobs to delete per batch in a single conditional remove call.
  // 删除基础批量按对象数计，窗口调整后的结果至少为一。
  CONFIG_HOT_UPDATED_ITEM(gc_delete_batch_size, 128u);

  // Maximum bytes to evict per chain per scan cycle.  Once the cumulative
  // evicted size reaches this limit the chain stops deleting and yields so
  // other chains can make progress.  0 means unlimited.
  // 每链每轮按成功删除的逻辑字节计量，零表示不限，同波追加整批前还要计入在途和待发字节。
  // 每波首批和收尾的不足一批都可能使实际删除量超过限额。
  CONFIG_HOT_UPDATED_ITEM(gc_evict_size_limit_per_chain, 100_GB);

  // Boost mode: a chain whose delete candidates exceed gc_evict_size_limit_per_chain
  // deletes faster by growing the batch size and using concurrent removes.
  // All parameters are hot-updated and apply from the next chain scan round.
  // 基于积压量生成本轮删除计划，零预算不会触发加速。
  CONFIG_OBJ(gc_delete_boost, GcDeleteBoostConfig);

  // Time-of-day batch size rule: inside the configured local-time window each
  // delete batch is multiplier times gc_delete_batch_size.  Hot-updated and
  // evaluated anew for every chain round.
  // 按本地时间调整基础批量，之后才计算积压加速倍率。
  CONFIG_OBJ(gc_delete_batch_window, GcDeleteBatchWindowConfig);

  // Maximum number of blobs to list per page in a single listBlobs call.
  // 首副本列举与其他副本访问合并共用每页对象数上限。
  CONFIG_HOT_UPDATED_ITEM(gc_list_batch_size, 524288u);

  // Maximum number of GcChunks to inspect per scanAndGC call.
  // 每页检查的残留清理记录数与实际执行清理的批量分开控制。
  CONFIG_HOT_UPDATED_ITEM(gc_scan_batch_size, 524288u);

  // Whether to abort the GC process for a chain when the merge phase (Phase 2)
  // fails to retrieve access time information from non-head serving targets.
  // When enabled, if any listBlobs call to a non-head target fails, the chain's
  // GC is aborted and waits for the next GC cycle.
  // 合并返回失败时默认结束本链本轮处理，关闭则可用已获取的访问数据继续。
  CONFIG_HOT_UPDATED_ITEM(abort_on_merge_failure, true);

  // When enabled, skip listBlob operations (both Phase 1 and Phase 2) for
  // targets that reside on disks hosting chains in SYNCING state.  Syncing
  // targets generate heavy disk I/O that can slow down listBlob queries on
  // the same disk, so deferring GC scanning reduces latency impact.  The
  // chain will be retried in the next scan cycle.  Default is disabled.
  // 首个服务目标命中时本链在残留清理前返回，合并阶段跳过同盘副本本身不算合并失败。
  CONFIG_HOT_UPDATED_ITEM(skip_list_on_syncing_disk, false);

  // Number of top hotspot root keys to report per table in GcTableStats.hotspots.
  // Hotspots are ranked by totalSize (descending).  0 disables hotspot computation.
  // 每表选取热点根的数量也影响超大根估算，零会关闭热点选取。
  CONFIG_HOT_UPDATED_ITEM(hotspot_topk, uint32_t{10});

  // Maximum allowed bytes per root key on a chain.  When a root's total
  // size across all tables exceeds this threshold, an oversized-root rule
  // is created: youngest blobs are retained up to this budget, oldest blobs
  // beyond it are evicted (same logic as table-level gc_rules).
  // 0 disables this rule.
  // 只汇总已定义表中入选热点的成员，估算值严格超过非零门槛才创建根预算。
  CONFIG_HOT_UPDATED_ITEM(hotspot_evict_threshold, 0_B);

  // Whether to enable GC scanning.
  // 周期入口读取此开关，关闭后保留已有状态且不启动新一轮。
  CONFIG_HOT_UPDATED_ITEM(enable_gc, true);

  // Whether to actually evict (delete) blobs. When false, the GC worker
  // still scans and reports status but does not remove any chunks.
  // 列举成功后先尝试清理残留记录，合并后才检查此开关，关闭时跳过规则评估和新增对象记账。
  CONFIG_HOT_UPDATED_ITEM(enable_evict, false);

  // How long the secondary timestamp (from check operations) extends a blob's
  // effective access time.  If the secondary timestamp is within this duration
  // of the current time, accessTime = max(primary, secondary); otherwise only
  // the primary timestamp (real read access) is used.
  // 检查时间在此期限内才与主访问时间取较晚值，默认有效十分钟。
  CONFIG_HOT_UPDATED_ITEM(secondary_ts_valid_duration, 600_s);

  // Blobs with length >= this threshold (bytes) are considered "large" and
  // receive an age boost (their sort time is shifted forward) so they are
  // less likely to be evicted.  0 disables the large-blob boost.
  // 按逻辑字节数判断是否达到大对象门槛，零禁用年龄调整。
  CONFIG_HOT_UPDATED_ITEM(large_blob_threshold, uint64_t{0});

  // How much to boost the sort time for large blobs.  A large blob's
  // eviction sort time = accessTime + large_blob_age_boost, making it
  // appear more recently accessed and thus retained longer.
  // 从排序年龄减去该时长的秒数，不改变状态空闲期限的判断。
  CONFIG_HOT_UPDATED_ITEM(large_blob_age_boost, 600_s);

  // Optional fixed disk capacity used across all disks when computing per-target
  // capacity limits.  0 uses each disk's physical capacity reported by storage
  // nodes.  An override exceeding the physical capacity logs DFATAL and uses the
  // physical capacity in release builds.
  // 非零且不超过物理容量时替代预算基数，查询仍展示上报总容量。
  CONFIG_HOT_UPDATED_ITEM(disk_capacity_override, 0_B);

  // Per-chain-table disk capacity ratio.  Maps ChainTableId (as string, e.g. "1")
  // to the fraction of disk capacity that chains in that table may use (0.0–1.0).
  // Chain tables NOT listed here share the remaining disk capacity equally.
  // For example, {"1": 0.6, "2": 0.2} means table 1 gets 60%, table 2 gets 20%,
  // and all other tables share the remaining 20%.
  // The sum of all ratios must not exceed 1.0.
  // 即使本盘没有某链表的目标也预留其比例，未列出的目标均分剩余容量，比例和超一时余量为零。
  CONFIG_HOT_UPDATED_ITEM(chain_table_capacity_ratio, (std::map<std::string, double>{}));

  // Per-table rules. Each rule specifies a shared capacity budget and an
  // optional STATE idle-time limit. A blob is retained only if all matching
  // rules permit it, regardless of their order.
  // The implicit watermark rule (using gc_watermark_ratio, covering all
  // configured/virtual tables) is always active as the first rule. Undefined
  // tables are scanned but evicted only through explicit rules. When gc_rules is empty,
  // only this watermark rule applies.
  // 显式规则共同约束保留，未定义表只检查这些规则，未匹配时不会被驱逐。
  CONFIG_HOT_UPDATED_ITEM(gc_rules, std::vector<GcRuleConfig>{});

  // Per-table priority calculator. Each rule contains a set of conditions (access_count, evict_age, etc.)
  // to calculate priorities of each blob entry.
  // 在调整大对象年龄之前按复用条件计算保留优先级。
  CONFIG_OBJ(priority_calc_rules, GcPriorityCalcRuleConfig);

  // Rules to map some of users from tables to virtual tables.
  // 映射至少要启用一个条件，启用的前缀、桶和用户类型条件须同时满足。
  CONFIG_HOT_UPDATED_ITEM(virtual_table_mappings, std::vector<VirtualTableMappingConfig>{});

  // Directory path of blob changes log (new blobs, evicted blobs)
  // 非空时为每条派发链分配日志向量，只有进入驱逐规则评估才会填入新增和候选记录。
  CONFIG_HOT_UPDATED_ITEM(blob_change_log_dir_path, String{});

  // number of blob change log in buffer
  // 缓冲记录总数达到门槛即整批移出，计数单位是对象变更条目。
  CONFIG_HOT_UPDATED_ITEM(blob_change_log_buffer_capacity, uint64_t{10000000});

  // time interval lower bound for dumping blob change log
  // 仅在扫描交回日志时检查，距上次取批严格超过此间隔也可触发写出。
  CONFIG_HOT_UPDATED_ITEM(blob_change_log_time_interval, 1_d);

  // Coroutine pool for concurrent per-chain GC processing.
  // 链任务共用有界协程池，扫描器在队列满时等待可用位置。
  CONFIG_OBJ(gc_pool, DynamicCoroutinesPool::Config, [](DynamicCoroutinesPool::Config &c) {
    // 默认设置 256 个队列位置，限制排队规模。
    c.set_queue_size(256u);
    // 默认由十六个线程承载链处理协程。
    c.set_threads_num(16ul);
    // 默认配置六十四个协程，运行期可按池配置调整。
    c.set_coroutines_num(64u);
  });

  // 成功删除事件使用独立的结构化跟踪日志，与变更批次分开输出。
  CONFIG_OBJ(event_trace_log, analytics::StructuredTraceLog<GcWorkerEventTrace>::Config);
};

}  // namespace hf3fs::gc_worker::server
