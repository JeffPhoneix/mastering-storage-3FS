#pragma once

#include "analytics/StructuredTraceLog.h"
#include "client/mgmtd/MgmtdClientForServer.h"
#include "client/storage/StorageClient.h"
#include "common/kv/TransactionRetry.h"
#include "common/logging/LogConfig.h"
#include "common/net/Client.h"
#include "common/net/Server.h"
#include "common/utils/ConfigBase.h"
#include "ec_worker/protocol/EventLog.h"
#include "erasure_coding/IErasureCode.h"
#include "fdb/HybridKvEngineConfig.h"

namespace hf3fs::ec_worker::server {
// 操作器启动时据此生成管理请求身份，存储请求另复制一份并改用纠删服务专用 UID。
class UserConfig : public ConfigBase<UserConfig> {
  // 设为 -1 时取进程有效用户编号，否则使用指定编号。
  CONFIG_ITEM(uid, int64_t{-1});
  // 设为 -1 时取进程有效组编号，作为请求身份的主组。
  CONFIG_ITEM(gid, int64_t{-1});
  // 空列表触发 getgroups 查询进程附加组，非空则逐项使用配置值。
  CONFIG_ITEM(gids, std::vector<uint32_t>{});
  // 构造 UserInfo 时原样带入的令牌，默认传空串。
  CONFIG_ITEM(token, "");
};

// 用存储节点和节点内盘序号唯一定位一个候选恢复盘。
class BackupDiskConfig : public ConfigBase<BackupDiskConfig> {
  // 跳过原 EC 目标所在节点，其余节点的目标和空间查询结果在本次选盘中按节点复用。
  CONFIG_ITEM(node_id, flat::NodeId());
  // 以此下标核对同盘目标的故障标记并读取空间列表，有盘错误或下标越界就跳过该盘。
  CONFIG_ITEM(disk_index, uint32_t{});
};

// 转换执行器启动时分配资源，周期扫描再读取可热更新的筛选条件和配额。
class EcConvertConfig : public hf3fs::ConfigBase<EcConvertConfig> {
 public:
  // 转换用 RDMA 缓冲区数量，任务表达到该值的 32 倍就拒收，已完成但尚未被 join 取走的任务也占名额。
  CONFIG_ITEM(convert_buffer_num, uint32_t{64});
  // 转换缓冲池中每个缓冲区的字节容量。
  CONFIG_ITEM(convert_buffer_size, 16_MB);
  // 启动编码执行器时创建的 CPU 工作线程数。
  CONFIG_ITEM(num_exec_threads, uint32_t{32});
  // 调度转换扫描的间隔，每轮还在此范围内随机延迟再查路由。
  CONFIG_HOT_UPDATED_ITEM(chunk_scan_interval, 300_s);
  // 当前时间减去此时长得到 CR 块扫描截止时间，成功游标已到截止点则跳过该链。
  CONFIG_HOT_UPDATED_ITEM(convert_older_than, 1_d);
  // 普通回收记录的保护期，时间戳早于截止时间才进入回收候选。
  CONFIG_HOT_UPDATED_ITEM(gc_older_than, 3_h);
  // Age threshold for GC of entries whose GC is already started (interrupted/failed GC leftovers).
  // 已标记开始的记录只要早于两个截止时间中的任一个就可入选，仍按记录时间戳判断。
  CONFIG_HOT_UPDATED_ITEM(gc_started_older_than, 10_min);
  // 本轮各链共享的候选任务数预算，提交失败的候选也计入本轮用量。
  CONFIG_HOT_UPDATED_ITEM(queue_batch_size, 1000);
  // 按时间戳列举 CR 块的单页上限，实际请求量还受该链剩余配额限制。
  CONFIG_HOT_UPDATED_ITEM(list_cr_chunks_batch_size, 1000);
  // 调度垃圾回收的间隔，同时限定每轮扫描前的随机等待范围。
  CONFIG_HOT_UPDATED_ITEM(gc_scan_interval, 300_s);
  // 单链候选任务上限，流控估算成功时只能在该上限内缩减配额。
  CONFIG_HOT_UPDATED_ITEM(max_queue_per_chain, 50);
  // 块长度至少达到此字节数才创建编码任务，较小的块直接跳过。
  CONFIG_HOT_UPDATED_ITEM(min_convert_size, 8_MB);
  // 开启后按链采样估算转换量，采样失败时沿用单链上限。
  CONFIG_HOT_UPDATED_ITEM(flow_control, false);
  // 每条链从成功游标向后采样的块数上限，统计范围也包含尚未达到转换年龄的块。
  CONFIG_HOT_UPDATED_ITEM(flow_control_scan, 10000);
  // 积压块数乘此系数形成配额初值，再扣除新增块的加权数量。
  CONFIG_HOT_UPDATED_ITEM(flow_control_remain_coeff, 3.0f);
  // 每个新增样本按此权重扣减配额，getStats 未写回 lastTimestamp_[chainId]，时间戳大于零的样本都会计为新增。
  CONFIG_HOT_UPDATED_ITEM(flow_control_new_coeff, 2.0f);
  // The EC scan progress is kept in memory only; this option has been removed.
  // 旧配置项已废弃，扫描按内存中每条链的成功时间继续。
  CONFIG_DEPRECATED(start_from_head);
  // 关闭时转换扫描直接返回，独立调度的回收、重同步和校验不受此开关控制。
  CONFIG_HOT_UPDATED_ITEM(enable_scan, true);
  // Whitelist of CR-EC mapping ids allowed to be converted to EC. Empty means no mapping is converted.
  // 只为列出的 CR 到 EC 映射生成编码任务，默认空列表会跳过所有映射。
  CONFIG_HOT_UPDATED_ITEM(convert_mapping_ids, std::vector<uint32_t>{});
};

// 协调器按这些参数发现本节点负责的链、选择恢复盘并分批重建。
class EcResyncConfig : public hf3fs::ConfigBase<EcResyncConfig> {
 public:
  // 每轮先移除已退出的协调器，只为恰有一个原 EC 目标且该目标归属本机对应存储节点的链补建协调器。
  CONFIG_HOT_UPDATED_ITEM(resync_target_scan_interval, 10_min);
  // 随机生成临时恢复链编号时可取的最小值。
  CONFIG_HOT_UPDATED_ITEM(min_resync_chain_id, uint32_t(1));
  // 临时链编号随机区间的右端点，取值不含该端点。
  CONFIG_HOT_UPDATED_ITEM(max_resync_chain_id, uint32_t(1000000000));
  // 备用目标编号区间的起点，扫描原 EC 目标时排除此区间内的编号。
  CONFIG_HOT_UPDATED_ITEM(min_resync_target_id, uint64_t(10000000000000ull));
  // 备用目标编号的排他上界，等于上界的编号已按原 EC 目标处理。
  CONFIG_HOT_UPDATED_ITEM(max_resync_target_id, uint64_t(20000000000000ull));
  // 初始化读失败按原时长等待，后续步骤报错或返回 NEED_SLEEP 时再加小于该时长的随机毫秒数。
  CONFIG_HOT_UPDATED_ITEM(resync_progress_wait_time, 30_s);
  // 距上次记录超过此间隔才持久化例行健康检查的时间和链版本。
  CONFIG_HOT_UPDATED_ITEM(resync_health_record_time, 600_s);
  // 将本次故障盘与活跃恢复涉及的故障盘去重计数，超过上限则暂缓新恢复。
  CONFIG_HOT_UPDATED_ITEM(max_resync_disks, 3);
  // space reserved on the selected backup disk until the recovery target's data lands.
  // 每条能定位备用盘的 TARGET_CREATED 活跃链扣减一份预留，扣后可用空间须严格大于原目标已用字节数的两倍。
  CONFIG_HOT_UPDATED_ITEM(resync_disk_reservation_size, 1_TB);
  // 链无可服务成员、节点心跳未失败且该节点在映射表内超过四分之三的原目标可服务时，才检查离线时长。
  // 上次记录时间非零且离线严格超过此时长才算超时，否则还可凭匹配当前链版本的手动标记申请恢复。
  CONFIG_HOT_UPDATED_ITEM(resync_offline_time, 1_d);
  // 每批最多重建的 Blob 数，也决定每块 RDMA 大缓冲区包含多少个槽位。
  CONFIG_ITEM(reconstruct_batch_size, 16u);
  // 按单个 Blob 计的缓冲槽总数，除以每批数量取整得到池中大缓冲区个数。
  CONFIG_ITEM(reconstruct_buffer_num, uint32_t{64});
  // 每个 Blob 的字节容量，也是同批相邻读缓冲区的地址步长。
  CONFIG_ITEM(reconstruct_buffer_size, 16_MB);
  // 列举重建对象的页大小向下对齐到批量的整数倍，至少取一批。
  CONFIG_HOT_UPDATED_ITEM(reconstruct_list_batch_size, 512u);
  // Total reconstruct bandwidth of this ec_worker, shared by all resync coordinators and
  // charged by blob length (the data fragments read from surviving chains). 0 = unlimited.
  // 本进程各链共享每秒字节额度，每批按 Blob 逻辑长度之和计费，零值跳过限速等待。
  CONFIG_HOT_UPDATED_ITEM(reconstruct_bytes_per_sec, 0_B);
  // Burst tolerance of the reconstruct limiter: bucket capacity = rate x burst seconds.
  // A batch larger than the bucket is still admitted after waiting for its own cost.
  // 令牌桶按速率乘此秒数确定突发容量，超大批次可等待补足本次费用后继续。
  CONFIG_HOT_UPDATED_ITEM(reconstruct_burst_seconds, 1.0);
};

// 为独立的 Blob 校验任务配置调度周期。
class EcValidateConfig : public hf3fs::ConfigBase<EcValidateConfig> {
 public:
  // 按此间隔遍历映射中的链组，分页向存储客户端请求批量校验。
  CONFIG_HOT_UPDATED_ITEM(validate_interval, 24_h);
};

// 服务器的 service 配置子树，供启动钩子组装客户端并传给后台操作器。
struct EcWorkerConfig : public ConfigBase<EcWorkerConfig> {
  // 为管理服务桩提供出站 RPC 上下文的网络客户端配置。
  CONFIG_OBJ(background_client, net::Client::Config);
  // 运行期管理客户端据此连接集群并调度心跳和路由刷新。
  CONFIG_OBJ(mgmtd_client, ::hf3fs::client::MgmtdClientForServer::Config);
  // 存储客户端工厂按实现类型创建实例，后台扫描直接使用 Blob 专有接口。
  CONFIG_OBJ(storage_client, storage::client::StorageClient::Config, [](storage::client::StorageClient::Config &c) {
    // 默认选择 Blob 实现，与扫描、回收和校验中的客户端类型转换匹配。
    c.set_implementation_type(storage::client::StorageClient::ImplementationType::Blob);
  });

  // 混合 KV 引擎据此打开恢复状态和活跃索引所用的存储。
  CONFIG_OBJ(kv_engine, kv::HybridKvEngineConfig);
  // 为恢复事务提供最大退避和重试次数，操作器另行开启提交结果不明时的重试。
  CONFIG_OBJ(kv_transaction_retry, kv::TransactionRetry);

  // 限制各链协调器提交的恢复步骤并发，步骤完成后才唤醒等待的协调器。
  CONFIG_OBJ(resync_coordinator_pool, DynamicCoroutinesPool::Config);
  // 操作器构造时读取一次，用于派生管理和存储两种请求身份。
  CONFIG_OBJ(user_info, UserConfig);
  // 从合格盘中选扣除预留后空间最大的一块，列表为空或无盘合格时返回 kNoSpace，由协调器等待后重试。
  CONFIG_HOT_UPDATED_ITEM(backup_disks, std::vector<BackupDiskConfig>{});
  // 编码执行器和转换、回收两个扫描任务共用这组配置。
  CONFIG_OBJ(ec_convert, EcConvertConfig);
  // 重同步扫描、协调器及重建缓冲池共用这组参数。
  CONFIG_OBJ(ec_resync, EcResyncConfig);
  // 为 ValidateBlob 后台任务提供间隔读取器。
  CONFIG_OBJ(ec_validate, EcValidateConfig);
  // 配置编码、回收和重建路径追加事件时使用的结构化日志。
  CONFIG_OBJ(event_trace_log, analytics::StructuredTraceLog<EcWorkerEventTrace>::Config);
};
}  // namespace hf3fs::ec_worker::server