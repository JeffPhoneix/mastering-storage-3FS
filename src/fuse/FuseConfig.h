#pragma once

#include "client/meta/MetaClientImpl.h"
#include "client/mgmtd/MgmtdClientForClient.h"
#include "client/storage/StorageClient.h"
#include "common/app/ApplicationBase.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Duration.h"

namespace hf3fs::fuse {
// 挂载实例持有这份配置，启动时据此分配资源，运行中由请求路径或更新回调读取可热更项。
struct FuseConfig : public ConfigBase<FuseConfig> {
// 应用框架入口把启动参数拆到 FuseLauncherConfig，独立入口则从本对象读取。
#ifdef ENABLE_FUSE_APPLICATION
  // 统一入口用公共配置初始化日志、内存等组件，并为后续更新注册回调。
  CONFIG_OBJ(common, ApplicationBase::Config);
#else
  // 独立入口将集群号写入 AppInfo，也用它构造挂载的文件系统名称。
  CONFIG_ITEM(cluster_id, "");
  // 未设置环境令牌时，FuseClients 传递 loadFile 返回的错误，但文件流打开失败也可能只读到空串。
  CONFIG_ITEM(token_file, "");
  // 既用于初始化共享内存注册表的挂载路径，也作为 libfuse 的挂载目标。
  CONFIG_ITEM(mountpoint, "");
  // 允许其他用户访问时主循环还会加入 default_permissions，交由内核检查权限。
  CONFIG_ITEM(allow_other, true);
  // 独立入口在建立客户端前据此启动 IB 设备管理器，退出时停止。
  CONFIG_OBJ(ib_devices, net::IBDevice::Config);
  // 独立入口据此生成守护进程的日志配置。
  CONFIG_OBJ(log, logging::LogConfig);
  // 独立入口在初始化挂载客户端前用此配置启动监控组件。
  CONFIG_OBJ(monitor, monitor::Monitor::Config);
  // 每个字符串作为一组额外的 -o 参数追加到挂载命令行。
  CONFIG_ITEM(extra_args, std::vector<String>());
#endif
  // Minimum dirty page share of the mount's BDI, written to sysfs once after mounting (see FuseBdi.h).
  // 0 keeps the kernel default.
  // 挂载后尝试为回写设备保留的脏页字节数，能读到上限时最多取其一半，零跳过调整。
  CONFIG_ITEM(bdi_min_dirty_bytes, 16_MB);
  // Mount-wide FUSE_POLL dispatch; changing this requires a remount.
  // 关闭时在创建会话前移除 poll 回调，现有挂载不会动态更换操作表。
  CONFIG_ITEM(enable_fuse_poll, false);
  // Accept usrbio registrations that name memfd memory and a doorbell pipe by
  // file descriptor instead of /dev/shm paths. Startup-only: a config update
  // cannot change it, so the daemon keeps the protocol it started with.
  // Libraries read the switch from 3fs-virt/iovs/features once per process and
  // mount, and use /dev/shm paths while it is off.
  // 决定是否接受以文件描述符登记共享内存和通知管道，用户库从虚拟特性文件取得启动值。
  CONFIG_ITEM(iov_fd_register, false);
  // A usrbio ring names the file and the buffer of an IO by id, so the kernel checks neither.
  // The daemon fails the IOs on a file the ring's user does not hold open in a mode that
  // allows them, or on a buffer another user registered; with this clear it only counts and
  // logs them.
  // 按环所属用户检查文件打开模式与缓冲区归属，关闭时只统计并记录违规操作。
  CONFIG_HOT_UPDATED_ITEM(usrbio_enforce_access, true);
  // Check whether the kernel interrupted a request when polling for cancellation.
  // 控制请求轮询取消时是否额外查询内核中断标志，开启后仍须执行到检查点才会发现中断。
  CONFIG_HOT_UPDATED_ITEM(enable_interrupt, false);
  // 普通属性应答的内核缓存秒数，虚拟节点可在应答中单独覆盖。
  CONFIG_HOT_UPDATED_ITEM(attr_timeout, (double)30);
  // 普通正向查找中名称到 inode 映射的缓存秒数，与属性有效期分开设置。
  CONFIG_HOT_UPDATED_ITEM(entry_timeout, (double)30);
  // 允许负缓存的查找返回 kNotFound 时，用此秒数应答零 inode 目录项，设零则直接回复错误号。
  CONFIG_HOT_UPDATED_ITEM(negative_timeout, (double)5);
  // 符号链接查找同时用这个秒数设置属性和目录项有效期。
  CONFIG_HOT_UPDATED_ITEM(symlink_timeout, (double)5);
  // 挂载级只读优先于用户覆盖，可读写构建也会据此拒绝写请求。
  CONFIG_HOT_UPDATED_ITEM(readonly, false);
  // 启用后读请求拿到共享池缓冲区时先清零请求范围，热更新通过原子标志传给读路径。
  CONFIG_HOT_UPDATED_ITEM(memset_before_read, false);
  // 普通打开带 O_DIRECT 时总设 direct_io，否则仅在关闭读缓存且未带 O_NONBLOCK 时设置。
  CONFIG_HOT_UPDATED_ITEM(enable_read_cache, true);
  // Read holes as zeros instead of a short read the kernel takes as EOF: page cache fills are
  // replied in full, direct reads up to the length this mount can prove. The state they consult is maintained
  // regardless of this switch, so it is safe to toggle at runtime in both directions.
  // 页缓存短读补零到请求末尾，直接读只补到可确认的文件长度，用户态环还可单独禁止读空洞。
  CONFIG_HOT_UPDATED_ITEM(read_hole_zerofill, false);
  // Reuse local committed-write length hints for fsync, flush and release.
  // HF3FS_IOC_FSYNC never uses these hints, regardless of this switch.
  // 常规同步和关闭可复用本地已提交写入的长度提示，强制同步 ioctl 另走查询路径。
  CONFIG_HOT_UPDATED_ITEM(fsync_length_hint, true);
  // HF3FS_IOC_FSYNC stats the file and queries its length from storage itself, sending it as the hint instead of Meta's
  // full query (a lazy-EOF inode still costs Meta a tail-chunk read); false, or any failure or shorter result, leaves
  // the query to Meta.
  // 强制同步时由客户端查询存储长度，查询失败或长度偏短则让元数据服务自行确认。
  CONFIG_HOT_UPDATED_ITEM(force_fsync_client_length_hint, true);
  // false preserves legacy flush-only fdatasync; true confirms length with Meta DataSync,
  // allowing times to remain pending when no metadata write is otherwise needed.
  // 关闭时 fdatasync 只刷数据，开启后进入 DataSync，已确认当前写入代次时可省去元数据请求。
  CONFIG_HOT_UPDATED_ITEM(fdatasync_update_length, false);
  // Let a file's DataSyncs allow lazy EOF, as HF3FS_IOC_ENABLE_LAZY_EOF does, after this many
  // fdatasyncs in a row confirmed appends that stay in the EOF's chunk. Only DataSyncs carry
  // the permission, so fdatasync_update_length must be on, and Meta's `lazy_eof` decides.
  // 启用长度同步后，DataSync 可按已有追加计数请求延迟更新文件末尾，手动授权不受此开关限制。
  CONFIG_HOT_UPDATED_ITEM(auto_lazy_eof, true);
  // 同一截断版本下按 DataSync 回包累计尾块内增长次数，等长或跨块增长不足一块时保留原计数。
  CONFIG_HOT_UPDATED_ITEM(auto_lazy_eof_min_appends, 3u, ConfigCheckers::checkPositive);
  // 打开时把该值交给内核的 keep_cache 标志，决定是否保留已有文件页缓存。
  CONFIG_HOT_UPDATED_ITEM(file_keep_cache, false);
  // 元数据请求观察器在挂载初始化时创建，按分片和桶限制跟踪规模。
  CONFIG_SECT(metadata_observer, {
    // 关闭时清空观察器，后续请求无需维护这份观测状态。
    CONFIG_ITEM(enable, true);
    // 每个分片桶独立限制可记录的键数，零不能作为容量。
    CONFIG_ITEM(max_keys_per_shard_bucket, 16384u, ConfigCheckers::checkPositive);
  });
  // libfuse session threads read requests from /dev/fuse and hand them to async_fuse_worker; each keeps a receive
  // buffer of max_write (io_bufs.max_buf_size), so 32 threads hold at most 512 MiB on 16 MiB mounts. At most half of
  // them wait for a write pool buffer at once. max_threads is also capped at half the logical cores.
  // max_idle_threads = -1 never retires an idle thread; any other value retires threads past it as each request
  // finishes, and every new thread clones a /dev/fuse fd and allocates a fresh receive buffer. 0 churns a thread on
  // nearly every request. Startup-only.
  // 会话空闲线程超过此数时可被回收，负一保留空闲线程以复用接收缓冲区。
  CONFIG_ITEM(max_idle_threads, -1);
  // 限制读取内核请求的线程数，已知逻辑核数时还取其一半向上取整作为上界。
  CONFIG_ITEM(max_threads, 32);
  // Each libfuse worker thread reads /dev/fuse through its own cloned fd. With a shared fd, every request read and
  // every reply contend on that fd's request queue lock. Startup-only.
  // 让接收线程各自克隆设备描述符，减少读请求和写应答竞争同一队列锁。
  CONFIG_ITEM(clone_fd, true);
  // 开启且内核支持时追加回写请求，关闭时保留库原有设置，Blob 目录按 capable 与 want 的交集判断。
  CONFIG_ITEM(enable_writeback_cache, false);
  // 在连接初始化时与内核能力共同决定是否请求并行目录操作。
  CONFIG_ITEM(enable_parallel_dirops, false);
  // Request FUSE_CAP_SPLICE_READ, _MOVE and _WRITE at FUSE_INIT. The daemon handles writes with write rather than
  // write_buf, so libfuse copies every spliced request back out of the pipe, while the kernel allocates an array sized
  // by the pipe (grown to max_write) for each request: splicing only adds cost. Splice write only serves
  // fuse_reply_data, which the daemon does not use. Startup-only.
  // 统一控制三种 splice 请求位，当前只注册 write，libfuse 仍须先从管道复制写载荷再调用它。
  CONFIG_ITEM(enable_splice, false);
  // Whether to enable FUSE_CAP_ATOMIC_O_TRUNC (kernel passes O_TRUNC to userspace in
  // FUSE_OPEN/FUSE_CREATE, daemon truncates inside the request). Tri-state:
  //   nullopt / unset  -> keep the libfuse default (enabled)
  //   true             -> force enable
  //   false            -> force disable (kernel strips O_TRUNC from FUSE_OPEN and, after the
  //                       open returns, truncates via FUSE_SETATTR(size=0) carrying the fh)
  // 未设置时沿用库的请求位，显式开启仍需内核支持，结果影响 Blob 替换能否从打开标志识别截断。
  CONFIG_ITEM(enable_atomic_o_trunc, std::optional<bool>(std::nullopt));
  // Directory listings: on, a real directory is materialized a page at a time as
  // readdir advances; off, the whole listing is pulled on the first call before
  // the reply, which is what stalled a getdents on a huge directory. Hot
  // updated so both behaviours can be compared against the same cluster.
  // Only affects listings started after the change; a handle already paging a
  // listing keeps its behaviour for the rest of that listing.
  // 新一轮真实目录遍历选择逐页加载或首次全量读取，正在翻页的句柄沿用原选择。
  CONFIG_HOT_UPDATED_ITEM(enable_incremental_listdir, true);
  // 运行期网络客户端提供后台执行器，用户态环的工作协程也调度到该线程池。
  CONFIG_OBJ(client, net::Client::Config);
  // 挂载期间的管理客户端使用这份配置维护集群信息，启动时拉模板的连接另行管理。
  CONFIG_OBJ(mgmtd, client::MgmtdClientForClient::Config);
  // 存储客户端据此配置网络与重试等行为，部分网络参数可经系统虚拟键修改。
  CONFIG_OBJ(storage, storage::client::StorageClient::Config);
  // 元数据客户端默认启用动态条带，创建实例时还会接收按用户判断只读的回调。
  CONFIG_OBJ(meta, meta::client::MetaClientImpl::Config, [&](auto &cfg) { cfg.set_dynamic_stripe(true); });
  // 设置后规范化该前缀并优先用作共享内存登记的挂载名，否则使用实际挂载点。
  CONFIG_ITEM(remount_prefix, (std::optional<std::string>)std::nullopt);
  // 分别作为共享缓冲区表和环表的槽位数传入，限制描述符数量而非缓冲区字节数。
  CONFIG_ITEM(iov_limit, 1_MB);
  // 限定所有用户态环共用的待执行任务队列容量。
  CONFIG_ITEM(io_jobq_size, 1024);
  // 启动时按此数量创建消费队列的协程，并轮流分配到客户端后台执行器。
  CONFIG_ITEM(batch_io_coros, 128);
  // Shared pool buffers when io_bufs.shared_pool_size is unset (see sharedPoolSize()).
  // 未显式指定共享池容量时使用这个旧配置，单位为已注册缓冲区个数。
  CONFIG_ITEM(rdma_buf_pool_size, 1024);
  // Rounding of uncommitted write times in stat replies; committed times keep the meta precision. The
  // kernel's timestamp granularity is 1us.
  // 合成本地尚未提交的写时间时按此粒度取整，已提交时间保留元数据精度。
  CONFIG_ITEM(time_granularity, 1_s);
  // 读到缺块且布局快照超过此时长才重新查询 inode，布局变化才重读，未设置则跳过检查。
  CONFIG_HOT_UPDATED_ITEM(migration_layout_timeout, std::optional<Duration>());
  // 开启后递归删除虚拟入口检查调用进程的命令行，防止 ln 参数被意外拆分。
  CONFIG_HOT_UPDATED_ITEM(check_rmrf, true);
  // Expire-only dentry invalidation (FUSE_EXPIRE_ONLY, protocol >= 7.38): marks the dentry
  // for re-lookup on next access instead of recursively invalidating the whole subtree.
  // Hot-updatable rollback switch - set to false at runtime to force the old invalidate
  // interface. Requires kernel support, see FuseClients::supportExpireEntry.
  // 内核支持时优先只标记目录项过期，关闭后回退到可能影响整个子树的失效通知。
  CONFIG_HOT_UPDATED_ITEM(notify_entry_expire, true);
  // 挂载时启动这些通知线程，把缓存失效通知交给独立执行路径。
  CONFIG_ITEM(notify_inval_threads, 32);

  // 允许建立用户配置的最大 UID，建表时额外计入编号零，越界用户仍可读取全局值。
  CONFIG_ITEM(max_uid, 1_M);

  // 限制 PioV 在一个布局块内拆出的单次读写长度，零沿用布局块大小，不改变块映射。
  CONFIG_HOT_UPDATED_ITEM(chunk_size_limit, 0_KB);
  // HF3FS_IOC_PUNCH_HOLE removes chunks in sequential rounds of at most this many chunks, bounding
  // how much of the storage client's write concurrency one punch can occupy. 0 removes all chunks of
  // one punch in a single round.
  // 限制一次打洞每轮删除的块数，各轮顺序执行，零表示整次删除只发一轮。
  CONFIG_HOT_UPDATED_ITEM(punch_hole_batch_chunks, 1024u);

  // usrbio ring priorities are gone: all rings share one job queue drained by batch_io_coros workers.
  // max_readahead is io_bufs.max_readahead; the top-level key was never applied to the kernel.
  // 加载配置时忽略已废弃的优先级、队列和顶层预读键，预读改由 io_bufs 段控制。
  CONFIG_DEPRECATED(enable_priority, io_jobq_sizes, io_worker_coros, io_job_deq_timeout, max_readahead);

  // 为 PioV 发起的批量读写提供操作选项，客户端会结合自身配置确定重试策略。
  CONFIG_OBJ(storage_io, storage::client::IoOptions);

  // 观察线程等待提交信号量时用此时长计算超时点，超时后可再次扫描环。
  CONFIG_HOT_UPDATED_ITEM(submit_wait_jitter, 1_ms);
  // 限制监听线程每轮从单环领取的任务数，领到任务后还会再扫，工作协程完成后另可接领一个。
  CONFIG_HOT_UPDATED_ITEM(max_jobs_per_ioring, 32);
  // when a worker picks up a job from a ring with io_depth 0, also fold in sqes that
  // arrived in the same ring since the job was claimed, up to this many ios per job;
  // amortizes per-job overhead under load without delaying ios. 0 disables.
  // 非严格批次的零深度环仅允许最后领取的任务出队时追加到此条数，零关闭追加，原批次不拆分。
  CONFIG_HOT_UPDATED_ITEM(io_job_extend_cap, 0);
  // if > 0, also stop extending a job once it covers this many bytes
  // 从原批次累计字节数，遇到首个会超限的提交就停止追加，零表示不按字节设限。
  CONFIG_HOT_UPDATED_ITEM(io_job_extend_max_bytes, 0_B);
  // if > 0, watchers claim at most this many outstanding (claimed but unfinished) jobs
  // per io_depth-0 ring; further sqes accumulate in the ring and are drained in bulk by
  // the worker completion path, or folded into a job at dequeue by io_job_extend_cap
  // 监听线程按非严格零深度环的未完成任务数限制领取，零不限，工作协程完成后接领时跳过此限制。
  CONFIG_HOT_UPDATED_ITEM(io_ring_max_outstanding_jobs, 0);
  // if > 0, while a ring already has outstanding jobs, watchers only claim once at least
  // this many sqes accumulated; idle rings are always claimed immediately, so lightly
  // loaded rings keep baseline latency while loaded rings form decent batches
  // 仅监听线程扫描已有在途任务的非严格零深度环时，才要求待领条数达到此门槛。
  CONFIG_HOT_UPDATED_ITEM(io_ring_min_claim_ios, 0);
  // if > 0, while at least this many jobs are waiting for io workers, sqes of an io_depth-0 ring
  // that already has a waiting job are not claimed separately but folded into that job when a
  // worker starts it (up to io_job_extend_cap). Idle workers never build such a backlog, so this
  // only merges jobs when they are saturated and never limits the concurrency of a ring.
  // 队列积压达到正门槛且非严格零深度环已有排队任务时暂缓领取，能否并入原任务还取决于扩批限制。
  CONFIG_HOT_UPDATED_ITEM(io_job_merge_min_backlog, 0);
  // if > 0, io watchers busy-poll the rings for this many microseconds after the
  // last time they found jobs, instead of blocking on the submit semaphore
  // 观察线程发现任务后继续忙轮询的微秒数，零表示无需为新提交额外自旋。
  CONFIG_HOT_UPDATED_ITEM(io_watch_spin_us, 0);

  // 把内核请求大小、文件写缓冲和两个注册内存池的配置集中到同一段。
  CONFIG_SECT(io_bufs, {
    // 决定两个池的单个缓冲区大小，并作为握手时单次读写的长度上限。
    CONFIG_ITEM(max_buf_size, 1_MB);
    // The kernel's readahead (FUSE max_readahead), capped at max_buf_size. Negotiated at FUSE_INIT: startup-only.
    // 与最大缓冲区大小取较小值交给内核，预读请求也必须能装入一个缓冲区。
    CONFIG_ITEM(max_readahead, 1_MB);
    // Startup-only: reads and writes skip the buffer mutex when this is zero.
    // 控制文件写缓冲大小，零关闭缓冲，使相关读写路径可以跳过缓冲区锁。
    CONFIG_ITEM(write_buf_size, 1_MB);
    // Number of registered max_buf_size buffers in the shared pool, which reads, direct and virtual-file writes below
    // write_pool_threshold, and blob put staging draw from; large write payloads use the dedicated write pool.
    // Overrides rdma_buf_pool_size when set. Startup-only.
    // 显式设置时覆盖旧的共享池个数，读取、部分写入和 Blob 提交共用这些缓冲区。
    CONFIG_ITEM(shared_pool_size, std::optional<uint32_t>(std::nullopt), [](const std::optional<uint32_t> &size) {
      // 允许缺省以兼容旧配置，显式容量必须至少能提供一个缓冲区。
      return !size || *size > 0;
    });
    // Number of registered max_buf_size buffers in the write pool, which large write payloads are copied into; a large
    // write waits for one when all are in use, unless write_pool_wait_when_full is off. Startup-only.
    // 专用大写入池的缓冲区个数，正数校验确保存在可供等待的池容量。
    CONFIG_ITEM(write_pool_size, 64u, ConfigCheckers::checkPositive);
    // Writes of at least this size copy their payload into a write pool buffer; smaller ones are heap copies. Smaller
    // writes need more of them in flight than the pool has buffers to keep the network busy, and their heap copies
    // stay cheap; from 2 MiB, the default 64 buffers suffice. Above max_buf_size (as on 1 MiB mounts), no write uses
    // the pool. Must exceed 128 KiB: a pooled write holds a whole max_buf_size buffer, so a tiny threshold wastes the
    // pool and caps small writes at write_pool_size in flight.
    // 达到此字节数的写载荷优先进入专用池，门槛须大于 128 KiB，超过请求上限则不会命中。
    CONFIG_HOT_UPDATED_ITEM(write_pool_threshold, 2_MB, [](Size v) { return v > 128_KB; });
    // When every write pool buffer is in use, a large write waits on the libfuse thread for one, unless half of the
    // libfuse threads are already waiting: those it leaves to reads and metadata requests. When off, or past that
    // limit, it copies the payload to the heap instead, as it also does if a new buffer cannot be registered; the
    // direct and virtual write paths then copy it again into a shared pool buffer. Multi-MiB heap copies each touch
    // fresh pages, which with many concurrent writers costs far more than waiting for a buffer.
    // 等待名额取收包线程上限的一半（向下取整），关闭等待或未获名额时改用堆，阻塞分配失败则回复 ENOMEM。
    CONFIG_HOT_UPDATED_ITEM(write_pool_wait_when_full, true);
  });

  // 属性查询进入刷写路径时决定是否先刷文件写缓冲，显式同步另有强制刷写条件。
  CONFIG_HOT_UPDATED_ITEM(flush_on_stat, true);
  // 决定查找和获取属性时是否尝试同步本地脏状态，开启后才可选用本地合并。
  CONFIG_HOT_UPDATED_ITEM(sync_on_stat, true);
  // only effective with sync_on_stat: serve getattr/lookup by merging locally tracked dirty
  // attributes (write hint length, mtime) into the stat result instead of issuing a meta sync
  // (an FDB write); atime stays server-authoritative and is updated through the read collector. Falls back to a real
  // meta sync when the local state can't prove the file length (e.g. an uncertain write/truncate, or a stale hint
  // beyond the server length).
  // 能确认长度时将本地写入长度和时间合入属性应答，证据不足就回退到元数据同步。
  CONFIG_HOT_UPDATED_ITEM(merge_on_stat, true);
  // 开启后普通读可直接回复缓冲区，写也可提前应答，返回成功不代表访问过存储。
  CONFIG_HOT_UPDATED_ITEM(dryrun_bench_mode, false);
  // 允许带交换或禁止覆盖标志的重命名，关闭时非零标志返回 EINVAL，普通重命名不受影响。
  CONFIG_HOT_UPDATED_ITEM(enable_renameat2, false);
  // Allow mknod(2) of FIFOs and Unix domain sockets (including bind() to a path). Each client
  // host's kernel serves them locally, so they only connect processes of one host and mount.
  // Only takes effect on default_permissions mounts (allow_other adds it), since the kernel
  // opens them without the daemon's permission check; other mounts never expose them.
  // Enable only after every meta server supports the mknod RPC. Meta hides these inodes from
  // older clients, so only those names fail for them.
  // 仅内核检查权限的挂载可开放 FIFO 和本地域套接字，它们的通信范围限于本机本挂载。
  CONFIG_HOT_UPDATED_ITEM(enable_special_files, false);

  // 集中配置脏 inode 扫描及后台同步协程，待提交的关闭请求另有重试入口。
  struct PeriodSync : public ConfigBase<PeriodSync> {
    // 关闭或挂载只读时仍投递关闭失败的待提交项，工作协程复查写入者为只读时放弃补交。
    CONFIG_HOT_UPDATED_ITEM(enable, true);
    // 每轮扫描前按此间隔的七成到一点三倍随机等待，分散不同挂载的同步时刻。
    CONFIG_HOT_UPDATED_ITEM(interval, 30_s);
    // 每轮从脏集合抽取的 inode 数量上限，之后合入的待提交项不占该额度。
    CONFIG_HOT_UPDATED_ITEM(limit, 1000u);
    // 允许后台同步尝试取得写缓冲锁并刷出数据，锁忙时不阻塞等待这把锁。
    CONFIG_HOT_UPDATED_ITEM(flush_write_buf, true);
    // 为按 inode 消费同步任务的协程池设置默认四个协程。
    CONFIG_OBJ(worker, CoroutinesPoolBase::Config, [](auto &cfg) { cfg.set_coroutines_num(4); });
  };
  // 启动时用此段创建工作池，后续扫描按热更新后的开关和限额运行。
  CONFIG_OBJ(periodic_sync, PeriodSync);

  // 跟踪普通打开句柄并向服务端报告仍在使用的文件，供删除后的回收判断使用。
  CONFIG_SECT(read_sessions, {
    // Track new ordinary opens, read or write, while enabled; enabling does not backfill existing handles.
    // Disabling stops reports, while existing pins remain until their handles close.
    // 只给启用期间新打开的句柄登记引用，关闭上报不会提前释放已有句柄的引用。
    CONFIG_HOT_UPDATED_ITEM(enable, false);
    // Each round waits 0.7-1.3x this interval, at most 2min, so mounts started together spread out.
    // 上报周期加随机抖动后最多等待两分钟，减少同时启动的挂载集中上报。
    CONFIG_HOT_UPDATED_ITEM(report_interval, 1_min, [](Duration interval) {
      // 拒绝非正周期和超过两分钟的基础周期。
      return interval > 0_s && interval <= 2_min;
    });
    // Files closed within this age of opening are never reported. Ordinary GC first
    // checks a deleted file after normal_gc_min_delay, which exceeds the read-session
    // TTL, so a reader is still reported well before that: within this age plus one
    // jittered interval and its retries.
    // 按 inode 从首次登记到最后一个引用释放计算连续打开时长，重叠打开不重置计时，零表示立即具备上报资格。
    CONFIG_HOT_UPDATED_ITEM(min_open_age, 30_s, [](Duration age) { return age >= 0_s && age <= 1_min; });
  });

  // Some workloads write millions of small files in known formats. Creating and removing a Meta
  // write session per file accounts for much of their metadata cost. Use suffixes to select formats
  // for which the workload guarantees that two clients never write the same file concurrently.
  // Writable opens of a regular file whose name ends with one of `suffixes` skip the Meta
  // write session (Meta's allow_sessionless_write_open must be on). The name is the one last
  // seen by LOOKUP, CREATE, MKNOD, LINK, RENAME or READDIRPLUS while enabled. Such a writer is
  // invisible to GC, unless read_sessions reports it, to session pruning after a crash and to
  // the writer credential.
  // 按文件名后缀选择可省略元数据写会话的文件，依赖业务保证没有多客户端并发写。
  CONFIG_SECT(sessionless_write, {
    // 总开关生效且名称匹配时才尝试省略写会话，服务端还需允许这种打开方式。
    CONFIG_HOT_UPDATED_ITEM(enable, false);
    // 更新后重建后缀索引，按查找、创建或重命名等操作观察到的文件名标记 inode。
    CONFIG_HOT_UPDATED_ITEM(suffixes, (std::vector<std::string>{".json", ".jsonl", ".pkl", ".pickle"}));
    // Send the zero UUID on truncate to claim sole writing for a selected file.
    // 匹配文件截断时若没有普通令牌，可用全零标识声明独占写入以使用长度信息。
    CONFIG_HOT_UPDATED_ITEM(trust_length, true);
  });

  // Shared read sampling interval is min(threshold, 10min); reporting also requires the collector to be enabled.
  // 控制访问时间更新判定，读采样间隔最多十分钟，独立上报还要求元数据收集器开启。
  CONFIG_HOT_UPDATED_ITEM(relatime_threshold, 86400_s);

  // blob directory support. Commits stage
  // the head chunk through one lease from the shared buffer pool; a head chunk
  // larger than io_bufs.max_buf_size is written in buffer-sized pieces, so the
  // buffer size does not limit the blob dir chunkSize.
  // 配置 Blob 目录的内容分派、提交与读取策略，头块可分段复用共享池缓冲区。
  struct BlobDir : public ConfigBase<BlobDir> {
    // fuse-side gate over content dispatch and the CREATE_BLOB_DIR ioctl (the
    // meta side has its own enable_blob_dir; deploy order: every meta server
    // upgraded first). Off = blob dirs browse as empty normal directories.
    // 开启后还需协商出原子截断且未启用回写缓存，挂载端才会激活 Blob 目录内容分派。
    CONFIG_HOT_UPDATED_ITEM(enable, false);
    // Snapshot at open/create. One durable receipt per physically published put,
    // retained until directory GC, fences retries after lost commit responses.
    // 打开或创建时记录是否为发布保留持久凭据，以便提交应答丢失后识别重试。
    CONFIG_HOT_UPDATED_ITEM(enable_commit_marker, false);
    // Snapshotted by each read open. Off first tries the cached generation and
    // refreshes/retries once on ESTALE; on validates before pinning the first read.
    // 读打开时记录首读是否先验证版本，关闭时先试缓存版本，遇过期再刷新重试一次。
    CONFIG_HOT_UPDATED_ITEM(revalidate_on_first_read, false);
    // Compatibility at the FUSE read reply boundary; internal recovery still uses
    // StaleVersion. Hot updates also affect reads on already-open handles.
    // 只在向内核回复读取错误时将过期版本映射为文件不存在，已打开句柄也会看到变更。
    CONFIG_HOT_UPDATED_ITEM(estale_as_enoent, false);
    // put session age cap, counted on CLOCK_BOOTTIME from the first
    // write: a correctness parameter tied to the scrub set-diff's stale-uuid
    // TTL - do not raise casually
    // 从首次写入起按含休眠时间的启动时钟限制上传时长，需与过期标识的清理周期协调。
    CONFIG_HOT_UPDATED_ITEM(max_put_duration, 3_h);
    // directory liveness: the freshness cap of a directory's confirmation
    // window. No background scan exists - open/create/commit(-point) re-stat
    // the directory synchronously when its last confirmation is older than
    // this, and the kernel's own lookup/getattr traffic keeps the window warm
    // for free (FuseClients::ensureBlobDirAlive / BlobDirTable::confirmDir).
    // A correctness parameter - meta's blob_dir_gc_delay must stay >= ~5x.
    // 目录存活确认超过该时长后由打开、创建或提交同步复查，需给元数据回收留足时间。
    CONFIG_HOT_UPDATED_ITEM(revalidate_interval, 1_min);
    // true: utimes/chmod/chown on blob entries succeed silently WITHOUT
    // persisting anything (the next lookup still shows synthesized attrs) -
    // what cp -p / tar -x need; false: EPERM
    // 对时间、权限和属主修改可只返回成功而不持久化，关闭兼容行为则拒绝修改。
    CONFIG_HOT_UPDATED_ITEM(noop_setattr, true);
    // Per-chain removal cap for single-blob cleanup.
    // 清理单个 Blob 时每条链一次最多删除的块数，必须为正以便分批推进。
    CONFIG_HOT_UPDATED_ITEM(remove_chunks_batch_size, 4u, ConfigCheckers::checkPositive);
    // Per-chain listing page size.
    // 按链列举时每页的条目上限，正数校验避免空容量分页。
    CONFIG_HOT_UPDATED_ITEM(list_batch_size, 1024u, ConfigCheckers::checkPositive);
    // reply timeouts of committed entries (nullopt = the global attr_timeout/
    // entry_timeout): the cross-mount delete/replace visibility bound; create
    // replies and provisional getattrs pin 0 regardless. There is no
    // negative_timeout - blob content lookups never seed negative dentries.
    // 已提交名称的缓存秒数，缺省沿用普通目录项超时，创建应答固定为零以便下次访问重新查找。
    CONFIG_HOT_UPDATED_ITEM(entry_timeout, std::optional<double>(std::nullopt));
    // 已提交属性的缓存秒数，缺省沿用普通属性超时，临时或待刷新状态可强制为零。
    CONFIG_HOT_UPDATED_ITEM(attr_timeout, std::optional<double>(std::nullopt));
  };
  // 供虚拟目录节点和客户端共用同一套 Blob 行为配置。
  CONFIG_OBJ(blob_dir, BlobDir);

  // Shard both async workers and the client BG pool used by USRBIO; preserve each pool's total threads.
  // Requires restart. Older clients only shard async workers.
  // 异步 FUSE 工作池与客户端后台池共用此正数分片数，各自在线程总量内拆分。
  CONFIG_ITEM(async_fuse_executor_shards, 1u, ConfigCheckers::checkPositive);
  // 异步请求交给动态协程池执行，接收内核请求的会话线程由上面的独立参数控制。
  CONFIG_OBJ(async_fuse_worker, DynamicCoroutinesPool::Config, [](auto &cfg) {
    // 默认给异步工作池分配三十二个执行线程，分片时按总数分配。
    cfg.set_threads_num(32);
    // 默认设置二百五十六个工作协程，使等待异步操作的请求可让出线程。
    cfg.set_coroutines_num(256);
  });

 public:
  // The shared pool's buffer count: io_bufs.shared_pool_size, else the older rdma_buf_pool_size.
  // 创建共享注册内存池时优先取新字段，只有缺省才回退到旧的池容量。
  size_t sharedPoolSize() const { return io_bufs().shared_pool_size().value_or(rdma_buf_pool_size()); }

  // 在配置应用阶段检查同一分片数能否同时用于异步工作池和客户端后台池。
  Result<Void> overallValidate() const override {
    // 异步工作线程少于分片数时无法给每个分片分配线程。
    if (async_fuse_executor_shards() > async_fuse_worker().threads_num()) {
      // 直接报告工作池容量不够，阻止这组参数通过整体校验。
      return makeError(StatusCode::kConfigValidateFailed,
                       "async_fuse_worker.threads_num must be at least async_fuse_executor_shards");
    }
    // 再取客户端线程池配置，后台池的线程分组规则由执行策略决定。
    const auto &tp = client().thread_pool();
    // 按策略检查总线程数能否组成完整线程组，多分片时还须每片至少有一组。
    auto valid = CPUExecutorGroup::validateShardCount(tp.num_bg_threads(),
                                                      tp.bg_thread_pool_stratetry(),
                                                      async_fuse_executor_shards());
    // 后台线程数量或分组方式不兼容时，把底层原因转成配置错误。
    if (!valid) {
      // 保留执行器给出的分组约束和数值，便于定位冲突的后台池参数。
      return makeError(
          StatusCode::kConfigValidateFailed,
          fmt::format("async_fuse_executor_shards is incompatible with client.thread_pool: {}", valid.error()));
    }
    // 两个线程池都满足约束后才允许该分片配置通过。
    return Void{};
  }
};
}  // namespace hf3fs::fuse
