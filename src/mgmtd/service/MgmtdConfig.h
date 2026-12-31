#pragma once

#include "common/kv/TransactionRetry.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "core/user/UserCache.h"

namespace hf3fs::mgmtd {
// 管理服务与后台任务共用此配置，热更新项由相应操作在执行时读取。
struct MgmtdConfig : ConfigBase<MgmtdConfig> {
  // 申请或延长租约时以当前 UTC 时间加此时长计算候选截止时间。
  CONFIG_HOT_UPDATED_ITEM(lease_length, 60_s);
  // 后台启动最多等两个续租间隔，首轮结束只表示尝试已返回，失败或等待超时也会继续调度其他任务。
  CONFIG_HOT_UPDATED_ITEM(extend_lease_interval, 10_s);
  // If true, this node will not acquire or extend the lease and only acts as a follower.
  // Hot-updatable: setting to true at runtime causes the node to release its lease within one cycle.
  // 开启后续租任务清空本机租约并跳过争主，该分支不直接删除持久租约。
  CONFIG_HOT_UPDATED_ITEM(standby_mode, false);
  // 剩余租期不超过这个余量时，当前租约不再用于主节点准入。
  CONFIG_HOT_UPDATED_ITEM(suspicious_lease_interval, 20_s);
  // 心跳时间戳相对管理端允许前后偏差的窗口，零关闭偏差检查。
  CONFIG_HOT_UPDATED_ITEM(heartbeat_timestamp_valid_window, 30_s);
  // 开启后允许通过心跳创建未知节点，已禁用的节点仍会被拒绝。
  CONFIG_HOT_UPDATED_ITEM(allow_heartbeat_from_unregistered, false);
  // 心跳失联、会话过期和新链保护期检查共用这个调度间隔。
  CONFIG_HOT_UPDATED_ITEM(check_status_interval, 10_s);
  // 距单调时间记录超过此值时，检查器可判定节点失联或目标离线。
  CONFIG_HOT_UPDATED_ITEM(heartbeat_fail_interval, 60_s);
  // 新建或重载的链在此期间跳过自动调整，期满由检查器解除保护。
  CONFIG_HOT_UPDATED_ITEM(new_chain_bootstrap_interval, 2_min);
  // 控制从节点向主节点发送心跳，关闭时丢弃已有发送上下文。
  CONFIG_HOT_UPDATED_ITEM(send_heartbeat, true);
  // 决定后台发送任务多久检查一次主节点并尝试上报。
  CONFIG_HOT_UPDATED_ITEM(send_heartbeat_interval, 10_s);
  // 限制一次管理节点间心跳调用的等待时长。
  CONFIG_HOT_UPDATED_ITEM(send_heartbeat_timeout, 10_s);
  // Whether a timeout on an mgmtd-to-mgmtd RPC (follower heartbeat to the primary) closes the
  // underlying transport (IB QP). These are pure two-sided message RPCs, so the default (false)
  // is safe and avoids IBConnect reconnect storms against a busy primary; dead QPs are still
  // detected via checkConnections() on every timeout. Mirrors
  // MgmtdClient::Config::close_transport_on_timeout on the client side.
  // 心跳发送和从节点路由确认都将此开关传入网络层。
  CONFIG_HOT_UPDATED_ITEM(close_transport_on_timeout, false);
  // 会话最后一次本地计时超过该时长后，清理任务在分片写锁内复查再删除。
  CONFIG_HOT_UPDATED_ITEM(client_session_timeout, 20_min);
  // 从重载时刻起计算路由和会话响应的启动期，复用路由缓存时沿用构建时的判断。
  CONFIG_HOT_UPDATED_ITEM(bootstrapping_length, 2_min);
  // 控制根据目标变动重新计算链状态的频率。
  CONFIG_HOT_UPDATED_ITEM(update_chains_interval, 1_s);
  // 需要本机为主的事务开启此项后，每次尝试都在事务内核对持久租约。
  CONFIG_HOT_UPDATED_ITEM(validate_lease_on_write, true);
  // 后台按该周期合并尚未递增路由版本的内存变化。
  CONFIG_HOT_UPDATED_ITEM(bump_routing_info_version_interval, 5_s);
  // deprecated
  // 旧配置项已弃用，当前路由更新将未知目标登记到孤立目标表。
  CONFIG_HOT_UPDATED_ITEM(heartbeat_ignore_unknown_targets, false);
  // 开启后，已知目标上报非零链版本且链缺失或上报版本落后时跳过路由字段，心跳仍会刷新用量和计时。
  CONFIG_HOT_UPDATED_ITEM(heartbeat_ignore_stale_targets, true);
  // 控制读写事务用尽内部重试后可再新建多少次事务，仅适用于可重试错误。
  CONFIG_HOT_UPDATED_ITEM(retry_times_on_txn_errors, -1);  // -1 means infitely retry, 0 means no retry
  // 后台采集集群状态指标的周期与心跳检查周期独立。
  CONFIG_HOT_UPDATED_ITEM(update_metrics_interval, 1_s);
  // 控制后台筛选位置或禁用状态有变化的目标并写回存储的频率。
  CONFIG_HOT_UPDATED_ITEM(target_info_persist_interval, 1_s);
  // 每加入一个候选才检查批量上限，非正值也会选入首个候选，事务内按链是否存在及版本是否相同复核。
  CONFIG_HOT_UPDATED_ITEM(target_info_persist_batch, 1000);
  // 定期尝试回填持久化的目标信息，同一任期完整装载后跳过后续轮次。
  CONFIG_HOT_UPDATED_ITEM(target_info_load_interval, 1_s);
  // 开启后首次扫描也检查时间戳未变的目标，只有重算后所有成员都在服务的链才尝试按首选顺序调整。
  CONFIG_HOT_UPDATED_ITEM(try_adjust_target_order_as_preferred, false);
  // 开启时若本机发布版本低于持久租约中的版本，续租逻辑沿用原租约。
  CONFIG_HOT_UPDATED_ITEM(extend_lease_check_release_version, true);
  // 控制普通管理操作的令牌校验，存储管理员验证接口另行查验令牌。
  CONFIG_HOT_UPDATED_ITEM(authenticate, false);
  // Upper bound for one storage administrator validation, including transaction retries. Each
  // retry resets the read-only transaction so the user record is always read at a fresh version.
  // The bound must stay below the caller's per-attempt response budget (storage's default 5s
  // budget is split into ~2.5s), so mgmtd returns its own error before the caller gives up and a
  // stuck read or retry loop cannot keep the request slot past that point.
  // 为管理员数据读取及重试设置总时限，调用方预算更短时采用较短值。
  CONFIG_HOT_UPDATED_ITEM(storage_admin_validation_timeout, 2_s, [](Duration value) {
    // 拒绝非正时限，避免验证一开始就耗尽预算。
    return value > Duration::zero();
  });
  // 为管理事务和用户查询提供退避上限与重试次数。
  CONFIG_OBJ(retry_transaction, kv::TransactionRetry);
  // 配置按用户编号查询管理员属性时使用的缓存。
  CONFIG_OBJ(user_cache, core::UserCache::Config);
  // 控制主节点是否复用及回填已组装的路由响应。
  CONFIG_HOT_UPDATED_ITEM(enable_routinginfo_cache, true);
  // Max age of a cached routing info that may be served to a force-refresh request
  // (routingInfoVersion == 0). The cache always holds the latest routing info, so serving a recent
  // cached copy to force refresh avoids rebuilding/re-serializing the routing info on every
  // cold-start / reconnect / leader-switch burst, while bounding staleness of the baked-in hot
  // fields (heartbeat ts / usedSize). Set to 0s to disable (always rebuild for force refresh).
  // 仅版本零请求额外检查缓存年龄，非正值使这类请求重新构建响应。
  CONFIG_HOT_UPDATED_ITEM(force_refresh_routinginfo_cache_max_age, 10_s);
  // 开启后拒绝无法解析成十六进制 UUID 的客户端编号，空编号始终拒绝。
  CONFIG_HOT_UPDATED_ITEM(only_accept_client_uuid, false);

  // 限制链更新每笔事务写入的链数，执行时至少取一条。
  CONFIG_HOT_UPDATED_ITEM(update_chains_batch, 16384u);
  // 控制保存链表时是否尝试压缩序列化内容。
  CONFIG_HOT_UPDATED_ITEM(compress_chain_table, false);
  // 原始序列化字节数小于阈值时跳过压缩，原文仍须通过单值大小检查。
  CONFIG_HOT_UPDATED_ITEM(compress_chain_table_min_size, 1000000u);
  // 服务端将心跳请求单独调度到此协程池，避免与路由查询争用队列。
  CONFIG_OBJ(coroutines_pool_heartbeat, DynamicCoroutinesPool::Config);
  // Dedicated pool for GetRoutingInfo.  It is the most expensive RPC (deep
  // copy / serialization of the whole routing info), and after a mass
  // reconnect a thundering herd of them can otherwise occupy the entire
  // processor budget and starve all other requests.  The bounded pool caps
  // their concurrency; the excess is refused quickly.
  // 仅普通路由查询进入此池，从节点向主节点发起的确认请求走全局限制。
  CONFIG_OBJ(coroutines_pool_routing_info, DynamicCoroutinesPool::Config);
  // 0s (default): a follower answers GetRoutingInfo with kNotPrimary. > 0: a follower answers the
  // requests that allow it (GetRoutingInfoReq::allowFollower) after the primary has confirmed the
  // version the follower holds; the value is the timeout of that confirmation RPC, which fetches
  // the whole routing info from the primary when the version has changed. See RoutingInfoRelay.
  // 零关闭从节点应答，正值限制向主节点确认的等待时间，负值无法通过校验。
  CONFIG_HOT_UPDATED_ITEM(routing_info_relay_upstream_timeout, 0_s, [](Duration value) { return value >= 0_s; });
  // 兼容旧的从节点路由配置名，当前是否启用由上游确认超时决定。
  CONFIG_DEPRECATED(enable_follower_routing_info_serving,
                    follower_routing_info_sync_interval,
                    follower_routing_info_max_staleness);
};
}  // namespace hf3fs::mgmtd
