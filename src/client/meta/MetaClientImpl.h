#pragma once

#include <atomic>
#include <fmt/core.h>
#include <folly/Function.h>
#include <folly/Synchronized.h>
#include <folly/TimeoutQueue.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <folly/container/F14Set.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/experimental/coro/Sleep.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "MetaClient.h"
#include "StatCoalescer.h"
#include "client/meta/ServerSelectionStrategy.h"
#include "client/meta/StatVersionCache.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/net/Client.h"
#include "common/serde/MessagePacket.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Duration.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "common/utils/Semaphore.h"
#include "common/utils/Shards.h"
#include "stubs/MetaService/IMetaServiceStub.h"
#include "stubs/MetaService/MetaServiceStub.h"
#include "stubs/MetaService/MockMetaServiceStub.h"
#include "stubs/common/StubFactory.h"

namespace hf3fs::meta::client {

// 选点和文件布局查询共用管理客户端提供的路由快照。
using ICommonMgmtdClient = hf3fs::client::ICommonMgmtdClient;
// 客户端路由包装还持有协议层的原始链表信息。
using RoutingInfo = hf3fs::client::RoutingInfo;

// 将文件系统操作转换为 Meta 请求，并负责会话、条件读和需要访问存储的后续工作。
class MetaClientImpl final : public MetaClient {
 public:
  // 工厂用候选节点地址生成 Meta 服务的序列化调用上下文。
  using StubFactory = stubs::SerdeStubFactory<MetaServiceStub, true>;
  // 每次选点保留可调用的代理，重选前可用它重发同一请求。
  using Stub = StubFactory::Stub;
  // 回调按请求用户判断本地只读限制，返回真时拒绝受限操作。
  using ReadonlyChecker = std::function<bool(const UserInfo &)>;

  // 一次前台请求用同一份参数控制选点、单次调用和失败退避。
  class RetryConfig : public ConfigBase<RetryConfig> {
    // 一次 RPC 的等待时限，后台探测和清理也取默认配置中的此值。
    CONFIG_HOT_UPDATED_ITEM(rpc_timeout, 2_s);
    // 节点探测写入网络层的发送重试次数，普通 retryImpl 只显式设置超时。
    CONFIG_HOT_UPDATED_ITEM(retry_send, 1u, ConfigCheckers::checkPositive);
    // 拒绝、发送失败或繁忙时与初始等待取较小值。
    CONFIG_HOT_UPDATED_ITEM(retry_fast, 1_s);
    // 选点失败和普通 RPC 失败共用的首轮退避间隔。
    CONFIG_HOT_UPDATED_ITEM(retry_init_wait, 500_ms);
    // 限制指数增长的相邻两次尝试间隔。
    CONFIG_HOT_UPDATED_ITEM(retry_max_wait, 5_s);
    // 控制重试时间预算，成功应答后的路由等待另取其一半。
    CONFIG_HOT_UPDATED_ITEM(retry_total_time, 1_min);
    // 当前请求在同一节点累计到此次数的服务端错误才触发切换。
    CONFIG_HOT_UPDATED_ITEM(max_failures_before_failover, 1u, ConfigCheckers::checkPositive);
  };

  // Missing fields inherit the current retry_default value when a request starts.
  // Optional values distinguish omission from an explicit zero or default-valued override.
  // 让同步和读会话上报只覆盖各自需要调整的重试项。
  class RetryOverrides : public ConfigBase<RetryOverrides> {
    // 空值沿用默认单次超时，显式零时长仍参与覆盖。
    CONFIG_HOT_UPDATED_ITEM(rpc_timeout, std::optional<Duration>());
    // 指定发送重试次数时要求为正数。
    CONFIG_HOT_UPDATED_ITEM(retry_send, std::optional<uint32_t>(), [](auto v) { return !v || *v > 0; });
    // 可单独缩短繁忙等错误的快速等待。
    CONFIG_HOT_UPDATED_ITEM(retry_fast, std::optional<Duration>());
    // 覆盖普通退避的起点，同时影响快速等待的上限。
    CONFIG_HOT_UPDATED_ITEM(retry_init_wait, std::optional<Duration>());
    // 为当前操作单独限制退避增长。
    CONFIG_HOT_UPDATED_ITEM(retry_max_wait, std::optional<Duration>());
    // 允许上报使用比普通请求更短的重试预算。
    CONFIG_HOT_UPDATED_ITEM(retry_total_time, std::optional<Duration>());
    // 切换阈值可省略，指定时至少要经历一次节点错误。
    CONFIG_HOT_UPDATED_ITEM(max_failures_before_failover, std::optional<uint32_t>(), [](auto v) {
      return !v || *v > 0;
    });

   public:
    // 在发起请求时合并两份配置，避免后续重试逐项重读热配置。
    RetryConfig resolve(const RetryConfig &defaults) const {
      // 先固定本操作显式指定的项目。
      auto overrides = clone();
      // 以当时的默认值为底稿，修改副本不会影响其他请求。
      auto result = defaults.clone();
      // 显式设置超时时才替换单次调用期限。
      if (auto v = overrides.rpc_timeout()) result.set_rpc_timeout(*v);
      // 保留未覆盖的默认发送次数。
      if (auto v = overrides.retry_send()) result.set_retry_send(*v);
      // 快速等待可独立于常规退避调整。
      if (auto v = overrides.retry_fast()) result.set_retry_fast(*v);
      // 从覆盖后的起始间隔开始倍增。
      if (auto v = overrides.retry_init_wait()) result.set_retry_init_wait(*v);
      // 应用该操作的最长退避间隔。
      if (auto v = overrides.retry_max_wait()) result.set_retry_max_wait(*v);
      // 覆盖总预算也会改变路由检查的等待时间。
      if (auto v = overrides.retry_total_time()) result.set_retry_total_time(*v);
      // 单独决定连续使用当前节点的失败阈值。
      if (auto v = overrides.max_failures_before_failover()) result.set_max_failures_before_failover(*v);
      // 返回完整配置供本轮请求按值持有。
      return result;
    }
  };

  // 后台关闭与不确定会话清理共用扫描器和执行池。
  class CloserConfig : public ConfigBase<CloserConfig> {
    // 定期检查未封口的清理批次和已到期任务。
    CONFIG_HOT_UPDATED_ITEM(task_scan, 50_ms);
    // 从首个会话入批起计算不足满批时的封口期限。
    CONFIG_HOT_UPDATED_ITEM(prune_session_batch_interval, 10_s);
    // 积累到此数量时由提交者直接取走整批。
    CONFIG_HOT_UPDATED_ITEM(prune_session_batch_count, 128);
    // Minimum wait after a prune batch is sealed, including batches that fill immediately.
    // 封口后先延迟发送清理标记，满批同样要等。
    CONFIG_HOT_UPDATED_ITEM(prune_session_delay, 10_s, [](Duration v) { return v > 0_s; });
    // 前台关闭转后台时的首次等待，也是后续倍增的基数。
    CONFIG_HOT_UPDATED_ITEM(retry_first_wait, 100_ms);
    // 限制后台重排任务的最长等待时间。
    CONFIG_HOT_UPDATED_ITEM(retry_max_wait, 10_s);
    // 关闭和清理共用有界队列，扫描器入队时可能挂起。
    CONFIG_OBJ(coroutine_pool, CoroutinesPoolBase::Config, [](CoroutinesPoolBase::Config &c) {
      // 默认由八个协程消费到期任务。
      c.set_coroutines_num(8);
      // 配置协程池队列容量，限制待消费的工作量。
      c.set_queue_size(128);
    });
  };

  // 汇总传输、路由、条件读及后台任务的客户端配置。
  struct Config : public ConfigBase<Config> {
    // 仅自建网络客户端时使用这组传输参数。
    CONFIG_OBJ(net_client, net::Client::Config, [](auto &c) {
      // 让事件线程直接执行 RDMA 读写。
      c.io_worker().set_read_write_rdma_in_event_thread(true);
      // 默认使用一个网络事件循环。
      c.io_worker().set_num_event_loop(1);
      // 收到消息后在当前线程解包。
      c.processor().set_unpack_msg_in_current_thread(true);
      // 默认让网络客户端上报请求指标。
      c.set_default_report_metrics(true);
    });
    // 无法直达预测归属节点时按此策略选择 Meta。
    CONFIG_HOT_UPDATED_ITEM(selection_mode, ServerSelectionMode::RandomFollow);
    // Log expected RPC errors at INFO instead of DBG.
    // 打开后将预期业务错误提升到信息级别，返回码保持原样。
    CONFIG_HOT_UPDATED_ITEM(log_expected_errors, false);
    // Best-effort inode routing; the server remains authoritative and may forward.
    // 总开关关闭时选点不再传入索引节点号。
    CONFIG_HOT_UPDATED_ITEM(inode_routing, true);
    // Also route stat and list, keeping each server-cache entry on its owner;
    // turn off if one hot directory overloads its owner with lookups.
    // 仅控制 stat 和 list 的归属预测，写请求仍受总开关控制。
    CONFIG_HOT_UPDATED_ITEM(inode_routing_reads, true);
    // Keep the writer credential of a writable open and echo it on every sync,
    // truncate and close, not only the O_TRUNC completion. Two conditions make this a switch:
    // older Meta nodes reject a credential outside a zero truncation, so enable it only
    // after all of them are upgraded; and Meta then trusts any truncate target of the
    // holder, so the caller must serialize its truncates with its writes to the inode.
    // Turning it on applies to later opens; turning it off stops the echo immediately.
    // 允许记住写打开授予的独占凭据，自动补入后续请求前也会复查。
    CONFIG_HOT_UPDATED_ITEM(enable_exclusive_token, false);
    // 选点时只使用指定传输类型的服务地址。
    CONFIG_HOT_UPDATED_ITEM(network_type, net::Address::Type::RDMA);
    // 定期探测失败集合中的节点以恢复候选资格。
    CONFIG_HOT_UPDATED_ITEM(check_server_interval, 5_s);
    // 限制前台同时持有许可的请求数，等待路由时也占用许可。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_requests, 128u, ConfigCheckers::checkPositive);
    // 截断每轮向存储链提交的删除批量参数。
    CONFIG_HOT_UPDATED_ITEM(remove_chunks_batch_size, uint32_t(32), ConfigCheckers::checkPositive);
    // Reserved for the currently disabled chunk-removal limit; not enforced.
    // 当前删除循环未启用这个轮数上限。
    CONFIG_HOT_UPDATED_ITEM(remove_chunks_max_iters, uint32_t(1024), ConfigCheckers::checkPositive);

    // Seal batches before issuing their RPC. Two concurrent reads save no RPC;
    // the second waits through the first read (including retries) before starting.
    // 同用户、路径和标志的后续查询可共用尚未发出的下一批读取。
    CONFIG_HOT_UPDATED_ITEM(coalesce_stat, true);
    // Bytes of inode and single-name lookup copies kept for conditional
    // stat/batchStat: each request still reaches Meta, which answers "not
    // modified" without reading FDB when the copy is current. 0 disables.
    // Size and shard count (rounded up to a power of two) are read once when
    // the client is created: declared hot only so that a hot update changing
    // them is not rejected with the other items.
    // 构造时确定版本副本的字节预算，零容量禁用缓存。
    CONFIG_HOT_UPDATED_ITEM(stat_version_cache_size, 64_MB);
    // 构造时划分缓存分片，后续热更新不重建缓存。
    CONFIG_HOT_UPDATED_ITEM(stat_version_cache_shards, 16u, ConfigCheckers::checkPositive);
    // Off: as with a 0 size, no copy is sent, used or added; a background
    // task frees the copies held, in small batches.
    // 关闭时跳过副本读写，后台逐批释放存量。
    CONFIG_HOT_UPDATED_ITEM(stat_version_cache_enable, true);
    // Whether stat (getattr, single-name lookup) and batchStat replies add new
    // copies; batchStat is off by default so that bulk scans do not evict the
    // working set. Either way, a reply still replaces or drops the copy its
    // request sent. Create, open, sync, close and setattr replies always add
    // copies while enabled.
    // 控制单次查询能否增加此前未持有的副本。
    CONFIG_HOT_UPDATED_ITEM(stat_version_cache_fill_stat, true);
    // 批量扫描默认只维护已持有的副本，减少对常用条目的挤占。
    CONFIG_HOT_UPDATED_ITEM(stat_version_cache_fill_batch_stat, false);
    // Eviction of the copies (see ValueCache::EvictionConfig): LRU by
    // default, S3FIFO opt-in.
    // 构造时选淘汰策略，配置回调还能更新 S3FIFO 参数。
    CONFIG_OBJ(stat_version_cache_eviction, ValueCache::EvictionConfig);
    // 只有调用方也支持动态条带时才按缩小后的范围操作。
    CONFIG_HOT_UPDATED_ITEM(dynamic_stripe, false);

    // 前台通用重试及后台单次超时的默认来源。
    CONFIG_OBJ(retry_default, RetryConfig);
    // 普通同步和截断后的同步共用这组覆盖。
    CONFIG_OBJ(retry_sync, RetryOverrides);
    // 读会话分批上报时按批合并重试配置。
    CONFIG_OBJ(retry_read_sessions, RetryOverrides, [](auto &c) {
      // 上报默认每次等待两秒。
      c.set_rpc_timeout(2_s);
      // 限制单批重试时间，后续批次还要重新采样。
      c.set_retry_total_time(10_s);
    });
    // Deprecated compatibility option for the retired meta truncate RPC; not used by client-side truncate.
    // 保留旧截断接口配置，当前存储截断后的提交使用 retry_sync。
    CONFIG_OBJ(retry_truncate, RetryConfig, [](auto &c) {
      c.set_rpc_timeout(15_s);
      c.set_retry_init_wait(2_s);
      c.set_retry_max_wait(5_s);
      c.set_retry_total_time(1_min);
      c.set_max_failures_before_failover(1);
    });
    // 周期刷新和停机刷新都按这个数量拆分访问时间请求。
    CONFIG_HOT_UPDATED_ITEM(max_atime_batch_size, 512u, ConfigCheckers::checkPositive);
    // 每次采样前截取的最大编号数，限制单批内存和请求规模。
    CONFIG_HOT_UPDATED_ITEM(read_session_report_batch_size, 32768u, [](uint32_t size) {
      // 正数保证分批游标前进，最大允许二的二十次方项。
      return size > 0 && size <= (1u << 20);
    });

    // 控制访问时间在本地暂存、去重和发送的时机。
    struct AtimeCollector : public ConfigBase<AtimeCollector> {
      // 关闭时 reportAtime 拒收，调用方可撤回本次上报标记。
      CONFIG_HOT_UPDATED_ITEM(enable, false);
      // 扫描周期以此为基数随机浮动，错开各客户端的提交。
      CONFIG_HOT_UPDATED_ITEM(check_interval, 100_ms);
      // 待发编号达到下限时无需再等刷新期限。
      CONFIG_HOT_UPDATED_ITEM(flush_min_count, 512u);
      // 缓冲非空时从上次刷新结束算起的等待阈值。
      CONFIG_HOT_UPDATED_ITEM(flush_max_delay, 30_s);
      // 按整数秒划分时间桶，当前桶与前一桶共同去重。
      CONFIG_HOT_UPDATED_ITEM(dedup_interval, 15_min);
      // 总额度整除分片数，各分片独立拒绝超额的新编号。
      CONFIG_HOT_UPDATED_ITEM(max_buffer_entries, 100000ll, ConfigCheckers::checkPositive);
      // 每个去重桶的记录上限，超限后仍可发送未记住的编号。
      CONFIG_HOT_UPDATED_ITEM(max_dedup_entries, (10ll << 20));
    };
    // 读取和定时刷新共用这组热配置。
    CONFIG_OBJ(atime_collector, AtimeCollector);

    // 控制关闭任务的积批、延迟和后台并发度。
    CONFIG_OBJ(background_closer, CloserConfig);

    // 兼容旧配置名，后台是否保留长度由关闭路径决定。
    CONFIG_DEPRECATED(close_skip_update_length_on_failure);
  };

  // Creates and starts a client with its own transport and background executors.
  // The config must outlive the client. Stop callers before stop()/destruction;
  // mgmtd and storage must remain usable until metadata shutdown completes.
  // Owned clients are single-use: create a new instance after stop().
  // stop() and destruction must run outside the client's own executor threads.
  // 自建并启动传输和后台任务，配置须一直有效，停机前先停止外部调用。
  static Result<std::shared_ptr<MetaClientImpl>> create(ClientId clientId,
                                                        const Config &config,
                                                        std::shared_ptr<ICommonMgmtdClient> mgmtd,
                                                        std::shared_ptr<storage::client::StorageClient> storage,
                                                        bool dynStripe,
                                                        ReadonlyChecker readonlyChecker = nullptr);

  // Injected transport path for mocks and callers managing shared networking.
  // 接管外部提供的代理工厂，由调用方再传执行器启动后台任务。
  MetaClientImpl(ClientId clientId,
                 const Config &config,
                 std::unique_ptr<StubFactory> factory,
                 std::shared_ptr<ICommonMgmtdClient> mgmtd,
                 std::shared_ptr<storage::client::StorageClient> storage,
                 bool dynStripe,
                 ReadonlyChecker readonlyChecker = nullptr);

  // 析构同步停机，调用线程不能是正在等待退出的自有工作线程。
  ~MetaClientImpl() override;

  // Starts background tasks for injected transports only; owned clients reject this call.
  // 仅注入传输的客户端需要外部提供后台执行器。
  void start(CPUExecutorGroup &exec) final;
  // 先停止周期任务并尝试刷新访问时间，再停关闭池和自有网络。
  void stop() final;

  // 将用户凭据交给 Meta 验证，成功时返回服务端给出的用户信息。
  CoTryTask<UserInfo> authenticate(const UserInfo &userInfo) final;

  // 路径为空时直接查编号，末级链接是否解引用由调用者指定。
  CoTryTask<Inode> stat(const UserInfo &userInfo,
                        InodeId inodeId,
                        const std::optional<Path> &path,
                        bool followLastSymlink) final;

  // 按输入顺序返回可空属性，无法确认的延迟文件长度会使整批失败。
  CoTryTask<std::vector<std::optional<Inode>>> batchStat(const UserInfo &userInfo, std::vector<InodeId> inodeIds) final;

  // 多路径查询保留每项状态，可单独表示某个文件尾块读取失败。
  CoTryTask<std::vector<Result<Inode>>> batchStatByPath(const UserInfo &userInfo,
                                                        std::vector<PathAt> paths,
                                                        bool followLastSymlink) final;

  // 透传扩展负载和只读声明，可按编号选点并限制响应字节数。
  CoTryTask<JsonRsp> jsonRequest(const UserInfo &user,
                                 std::string payload,
                                 bool readonly,
                                 uint64_t maxResponseSize,
                                 std::optional<InodeId> inode = std::nullopt) final;

  // 返回 Meta 提供的文件系统统计应答。
  CoTryTask<StatFsRsp> statFs(const UserInfo &userInfo) final;

  // 从给定起点解析路径，absolute 指定是否请求绝对路径。
  CoTryTask<Path> getRealPath(const UserInfo &userInfo,
                              InodeId parent,
                              const std::optional<Path> &path,
                              bool absolute) final;

  // 普通打开会完成服务端要求的清零，失败时可指出数据是否可能已变。
  CoTryTask<Inode> open(const UserInfo &userInfo,
                        InodeId inodeId,
                        const std::optional<Path> &path,
                        std::optional<SessionId> sessionId,
                        int flags,
                        bool *dataMayHaveChanged = nullptr) final;

  // 写打开返回须交给 closeV2 的租约，清零由调用者协调执行。
  CoTryTask<OpenResult> openV2(const UserInfo &userInfo, InodeId inodeId, int flags, bool sessionless = false) final;
  // 按名称创建或打开，是否生成会话取决于访问模式和无会话选项。
  CoTryTask<OpenResult> createV2(const UserInfo &userInfo,
                                 InodeId parent,
                                 const Path &path,
                                 Permission perm,
                                 int flags,
                                 std::optional<UtcTime> clientTime = std::nullopt,
                                 bool sessionless = false) final;
  // 使用已有属性定位块，允许把打开时取得的凭据交给清零操作。
  CoTryTask<Inode> truncate(const UserInfo &userInfo,
                            const Inode &inode,
                            uint64_t length,
                            std::optional<Uuid> exclusiveWriteToken = std::nullopt,
                            bool *dataMayHaveChanged = nullptr,
                            std::optional<UtcTime> mtime = std::nullopt) final;
  // 消费一次本地写租约，仅最后一个共享引用负责关闭远端会话。
  CoTryTask<Inode> closeV2(const UserInfo &userInfo,
                           std::unique_ptr<WriteLease> lease,
                           bool updateLength,
                           std::optional<UtcTime> atime,
                           std::optional<UtcTime> mtime,
                           std::optional<VersionedLength> hint = std::nullopt,
                           bool timeNeutral = false) final;

  // 将读写事实转换为当前访问和修改时间，写过时同时更新长度。
  CoTryTask<Inode> close(const UserInfo &userInfo,
                         InodeId inodeId,
                         std::optional<SessionId> sessionId,
                         bool read,
                         bool written) final;
  // 按显式时间和版本化长度提示关闭，返回元数据确认。
  CoTryTask<Inode> close(const UserInfo &userInfo,
                         InodeId inodeId,
                         std::optional<SessionId> sessionId,
                         bool updateLength,
                         const std::optional<UtcTime> atime,
                         const std::optional<UtcTime> mtime,
                         std::optional<VersionedLength> hint = std::nullopt,
                         bool timeNeutral = false) final;

  // 可选择修改属主、属组、权限和标志，并指定是否跟随末级链接。
  CoTryTask<Inode> setPermission(const UserInfo &userInfo,
                                 InodeId parent,
                                 const std::optional<Path> &path,
                                 bool followLastSymlink,
                                 std::optional<Uid> uid,
                                 std::optional<Gid> gid,
                                 std::optional<Permission> perm,
                                 std::optional<IFlags> iflags = std::nullopt) final;

  // 按编号单独设置索引节点标志。
  CoTryTask<Inode> setIFlags(const UserInfo &userInfo, InodeId inode, IFlags iflags) final;

  // 提交可选访问和修改时间，并可附带客户端取时基准。
  CoTryTask<Inode> utimes(const UserInfo &userInfo,
                          InodeId inodeId,
                          const std::optional<Path> &path,
                          bool followLastSymlink,
                          std::optional<UtcTime> atime,
                          std::optional<UtcTime> mtime,
                          std::optional<UtcTime> clientTime = std::nullopt) final;

  // 使用指定会话和可选布局创建文件，清零失败可回报受影响编号。
  CoTryTask<Inode> create(const UserInfo &userInfo,
                          InodeId parent,
                          const Path &path,
                          std::optional<SessionId> sessionId,
                          Permission perm,
                          int flags,
                          std::optional<Layout> layout = std::nullopt,
                          std::optional<InodeId> *possiblyModifiedInode = nullptr) final;

  // 创建目录，可请求递归补齐父目录并指定布局和 blob 目录属性。
  CoTryTask<Inode> mkdirs(const UserInfo &userInfo,
                          InodeId parent,
                          const Path &path,
                          Permission perm,
                          bool recursive,
                          std::optional<Layout> layout = std::nullopt,
                          bool blobDir = false) final;

  // 在父目录下建立符号链接，保留目标路径文本。
  CoTryTask<Inode> symlink(const UserInfo &userInfo, InodeId parent, const Path &path, const Path &target) final;

  // 按指定权限和特殊节点类型创建目录项。
  CoTryTask<Inode> mknod(const UserInfo &userInfo,
                         InodeId parent,
                         const Path &path,
                         Permission perm,
                         Special::Kind kind) final;

  // remove without check inode type
  // 删除时不限制目标类型，递归操作先确认目标编号。
  CoTryTask<void> remove(const UserInfo &userInfo,
                         InodeId parent,
                         const std::optional<Path> &path,
                         bool recursive) final;

  // only remove directory
  // 要求目标是目录，是否允许递归由调用者决定。
  CoTryTask<void> rmdir(const UserInfo &userInfo,
                        InodeId parent,
                        const std::optional<Path> &path,
                        bool recursive) final;

  // unlink file
  // 解除非目录项的链接，禁止递归。
  CoTryTask<void> unlink(const UserInfo &userInfo, InodeId parent, const Path &path) final;

  // 移动目录项，可携带重命名标志，移入回收站前先核对源编号。
  CoTryTask<Inode> rename(const UserInfo &userInfo,
                          InodeId srcParent,
                          const Path &src,
                          InodeId dstParent,
                          const Path &dst,
                          bool moveToTrash = false,
                          uint8_t flags = 0) final;

  // 从上一页游标继续列目录，由调用者决定是否附带属性。
  CoTryTask<ListRsp> list(const UserInfo &userInfo,
                          InodeId inodeId,
                          const std::optional<Path> &path,
                          std::string_view prev,
                          int32_t limit,
                          bool needStatus) final;

  // 将给定布局作为属性变更发送给 Meta。
  CoTryTask<Inode> setLayout(const UserInfo &userInfo,
                             InodeId inodeId,
                             const std::optional<Path> &path,
                             Layout layout) final;

  // 仅有编号时先取属性，再按目标字节长度执行存储截断。
  CoTryTask<Inode> truncate(const UserInfo &userInfo,
                            InodeId inodeId,
                            uint64_t length,
                            bool *dataMayHaveChanged = nullptr,
                            std::optional<UtcTime> mtime = std::nullopt,
                            std::optional<Uuid> exclusiveWriteToken = std::nullopt) final;

  // 根据读写事实生成时间样本并提交可选长度提示。
  CoTryTask<Inode> sync(const UserInfo &userInfo,
                        InodeId inode,
                        bool read,
                        bool written,
                        std::optional<VersionedLength> hint) final;
  // 允许在更新长度时保留已由显式改时操作确定的修改时间。
  CoTryTask<Inode> sync(const UserInfo &userInfo,
                        InodeId inode,
                        bool updateLength,
                        const std::optional<UtcTime> atime,
                        const std::optional<UtcTime> mtime,
                        std::optional<VersionedLength> hint,
                        bool timeNeutral = false) final;

  // 按标志选择完整属性同步或数据确认，保留完整协议应答。
  CoTryTask<SyncRsp> sync(const UserInfo &userInfo,
                          InodeId inode,
                          SyncFlags flags,
                          std::optional<UtcTime> atime = std::nullopt,
                          std::optional<UtcTime> mtime = std::nullopt,
                          std::optional<VersionedLength> hint = std::nullopt) final;

  // 从已有编号或路径建立新硬链接，跟随选项作用于源端。
  CoTryTask<Inode> hardLink(const UserInfo &userInfo,
                            InodeId oldParent,
                            const std::optional<Path> &oldPath,
                            InodeId newParent,
                            const Path &newPath,
                            bool followLastSymlink) final;

  // 向 Meta 提交目录锁状态变更，作用域是指定目录。
  CoTryTask<void> lockDirectory(const UserInfo &userInfo, InodeId inode, LockDirectoryReq::LockAction action) final;

  // 请求扩大动态条带覆盖范围并返回更新后的属性。
  CoTryTask<Inode> extendStripe(const UserInfo &userInfo, InodeId inodeId, uint32_t stripe) final;

  // 由存储链的尾块信息计算逻辑字节长度。
  CoTryTask<uint64_t> queryLength(const UserInfo &userInfo, const Inode &inode) final;

  // 登记迁移目标布局，供迁移工作线程随后复制数据。
  CoTryTask<void> startMigration(const UserInfo &userInfo, InodeId inode, Layout layout) final;

  // 复制完成后请求切换主布局。
  CoTryTask<void> completeMigration(const UserInfo &userInfo, InodeId inode) final;

  // 清理阶段移除次布局记录。
  CoTryTask<void> removeSecondLayout(const UserInfo &userInfo, InodeId inode) final;

  // 设置物理大小属性，空值表示清除此属性。
  CoTryTask<void> setPhysicalSize(const UserInfo &userInfo, InodeId inode, std::optional<uint64_t> physicalSize) final;

  CoTryTask<Void> testRpc() final;

  // 分批尽力更新访问时间，单批 RPC 失败只记日志。
  CoTryTask<Void> batchUpdateAtime(const UserInfo &userInfo, std::vector<InodeId> inodes) final;
  // 以同一观察时间报告所有分批中的读会话。
  CoTryTask<void> reportReadSessions(std::vector<InodeId> inodes, UtcTime observedAt) final;
  // 允许每批发送前过滤已关闭文件并重新采样时间。
  CoTryTask<void> reportReadSessions(std::vector<InodeId> inodes, ReadSessionSampler sampler) final;

  // 返回真表示已接收或近期已去重，不能据此推断 Meta 已更新。
  bool reportAtime(InodeId id) final;

 private:
  // 在指定执行器组上启动清理池和各周期任务。
  void startBackgroundTasks(CPUExecutorGroup &exec);

  // 统一两种创建入口，通过可选输出传递延后清零和会话清理责任。
  CoTryTask<Inode> createImpl(const UserInfo &userInfo,
                              InodeId parent,
                              const Path &path,
                              std::optional<SessionId> sessionId,
                              Permission perm,
                              int flags,
                              std::optional<Layout> layout,
                              std::optional<InodeId> *possiblyModifiedInode,
                              OpenResult *deferredOpen = nullptr,
                              bool *sessionNeedsPrune = nullptr,
                              std::optional<UtcTime> clientTime = std::nullopt);
  // 达到数量或时间阈值后取走缓冲并分批发送。
  CoTask<void> flushAtime();
  // 停机时不再等待阈值，按当前开关丢弃或尽力发送剩余记录。
  CoTask<void> finalFlushAtime();

  // 待发集合和每个去重桶都按编号散列到三十一个分片。
  static constexpr size_t kAtimeShards = 31;
  // 一个时间段内已取出准备上报的编号集合。
  struct AtimeDedupBucket {
    // 桶号由纪元秒数分段得到，负一表示尚未分配。
    std::atomic<int64_t> bucketId{-1};
    // 同一编号的查找和插入由对应分片互斥锁保护。
    Shards<folly::F14FastSet<InodeId>, kAtimeShards> shards;
    // 跨分片累计不同编号的数量，用于容量判断和统计。
    std::atomic<size_t> count{0};

    // 轮换复用前逐片清空，再撤销旧桶号。
    void clear() {
      // 每次只锁一个集合，其他分片的查询仍可继续。
      shards.iterate([](auto &set) { set.clear(); });
      // 集合已清空，新时间段从零项起计。
      count.store(0, std::memory_order_relaxed);
      // 以释放语义发布未分配状态。
      bucketId.store(-1, std::memory_order_release);
    }
    // 在编号所属分片内判断近期是否已有记录。
    bool contains(InodeId id) {
      // 持锁读取集合，避免与插入或轮换清空同时访问其容器。
      return shards.withLock([&](folly::F14FastSet<InodeId> &set) { return set.count(id) > 0; }, id);
    }
    // 尝试登记一个编号，满桶或重复均返回假。
    bool insert(InodeId id, size_t maxEntries) {
      // 跨分片计数在加锁前检查，不构成并发下的严格额度预留。
      if (count.load(std::memory_order_relaxed) >= maxEntries) return false;
      // 初始按重复项处理，只有首次插入才改为成功。
      bool inserted = false;
      // 以编号选锁，将同一分片的查重和插入串行化。
      shards.withLock(
          [&](folly::F14FastSet<InodeId> &set) {
            // 利用集合的插入结果区分新旧编号。
            auto [_, ins] = set.insert(id);
            // 重复上报无需再占用桶计数。
            if (ins) {
              // 仅累加容量统计，集合内容由分片锁保护。
              count.fetch_add(1, std::memory_order_relaxed);
              // 将首次登记的结果带出回调。
              inserted = true;
            }
          },
          id);
      // 返回本次是否新增记录，刷新不会因此撤销发送。
      return inserted;
    }
  };
  // 将当前 UTC 时间换算为去重窗口编号。
  int64_t atimeGetBucketId() const;
  // 返回当前桶，缺失时保留前一桶并复用另一桶。
  AtimeDedupBucket &atimeGetCurrentBucket(int64_t curBucketId);
  // 检查编号是否已在近期时间桶内登记。
  bool atimeIsDedupRecent(InodeId id);
  // 将本轮取出的整批编号记入当前去重桶。
  void atimeMarkDeduped(const std::vector<InodeId> &ids);

  // 读线程写入、刷新协程逐片取走的待发编号集合。
  Shards<folly::F14FastSet<InodeId>, kAtimeShards> atimeBuffer_;
  // 上次刷新结束的 UTC 微秒数，初值零使首批可按延迟条件触发。
  std::atomic<int64_t> atimeLastFlushTimeUs_{0};
  // 两个槽轮换保留相邻时间段，槽下标不固定对应新旧。
  std::array<AtimeDedupBucket, 2> atimeDedupBuckets_{};
  // 只串行化选槽和重置，普通查重另走分片锁。
  std::mutex atimeDedupRotateMtx_;

  // 共用打开和创建的重试、凭据保存、长度解析及截断交接流程。
  CoTryTask<Inode> openCreate(auto func,
                              auto req,
                              bool *dataMayHaveChanged = nullptr,
                              std::optional<InodeId> *possiblyModifiedInode = nullptr,
                              bool ownsSession = true,
                              OpenResult *deferredOpen = nullptr,
                              bool *sessionNeedsPrune = nullptr,
                              bool resolveEof = true);
  // 构造独立租约供无会话写关闭时识别。
  std::unique_ptr<WriteLease> sessionlessLease(InodeId inode);
  // 限制调用方显式传入的非零凭据只能用于截到零。
  static Result<Void> checkExplicitToken(const std::optional<Uuid> &token, uint64_t length);
  // 按编号取得共享组并登记一次操作，覆盖等待组锁的时间。
  std::shared_ptr<SharedWriteLeaseState> sharedLeaseState(InodeId inode);
  // 持组锁归还操作计数，最后一个操作可移除空组。
  void releaseSharedLeaseState(const std::shared_ptr<SharedWriteLeaseState> &state);
  // 放弃一个句柄或打开预留，只有最后一份引用返回待关闭的会话号。
  CoTask<std::optional<SessionId>> releaseSharedLeaseReference(const std::shared_ptr<SharedWriteLeaseState> &state);

  // 保护共享表和组的操作计数，等待协程锁前释放。
  std::mutex sharedLeasesMutex_;
  // 每个编号至多登记一个可复用组，独立创建的租约仍可持有表外组。
  std::map<InodeId, std::shared_ptr<SharedWriteLeaseState>> sharedLeases_;

  // The sole-writer credential granted to this client's write session per inode,
  // learned from the inode returned by writable open/create. Meta revokes it on another writable
  // open or session close; it validates every echo, so a revoked one only fails.
  // 记录同一文件上授予本客户端写会话的独占凭据。
  struct ExclusiveWriteState {
    // 关闭或清理时用会话号定位应撤销的记录。
    SessionId session;
    // 自动附加到请求的凭据仍须由 Meta 核验。
    Uuid token;
  };
  // 以可写打开返回的文件属性替换或删除旧凭据。
  void rememberWriteOpen(const Inode &inode, SessionId session);
  // Echo the credential on a sync, truncate or close of `inode` that has none.
  // 仅在开关允许且调用方未提供凭据时补入缓存值。
  void attachExclusiveWrite(InodeId inode, std::optional<Uuid> &token);
  // Closing or pruning a session revokes its credential on Meta.
  // 按会话清除凭据，避免旧关闭误删新会话的授权。
  void forgetExclusiveWrite(SessionId session);
  // 串行化写打开登记、请求取值、会话撤销及停机清空。
  std::mutex exclusiveWritesMutex_;
  // 按文件编号查找最近登记的会话与凭据。
  std::map<InodeId, ExclusiveWriteState> exclusiveWrites_;

  // Resolve persistent lazy-EOF anchors only in returned client snapshots; never write them back.
  // Callers test lazyEofPending() first, so ordinary inodes cost no coroutine or storage read.
  // 只有带延迟标记且锚点非零的文件需要查询尾块。
  static bool lazyEofPending(const Inode &inode) { return inode.hasLazyEof() && inode.asFile().length != 0; }
  // 仅改写返回给调用者的文件长度，不回写持久化锚点。
  CoTryTask<void> resolveLazyEof(const UserInfo &user, Inode &inode);
  // Probe several lazy inodes with bounded concurrency. Results align with `inodes`.
  // 按输入指针顺序返回每次探测的状态，调用方须保持对象有效。
  CoTask<std::vector<Result<Void>>> resolveLazyEof(const UserInfo &user, const std::vector<Inode *> &inodes);

  // 递归删除先绑定目标编号，再提交删除请求。
  CoTryTask<void> removeImpl(RemoveReq &req);

  // 到期后由关闭池消费的一次关闭或批量清理任务。
  struct CloseTask {
    // 按值保留重发所需的请求，前台协程可先退出。
    std::variant<CloseReq, PruneSessionReq> req;
    // 本轮退避基数，清理批次的首次延迟可另行指定。
    Duration backoff;

    // 为排队和执行日志同时展示具体请求与当前退避。
    std::string describe() const {
      return fmt::format("{{{}, backoff {}}}",
                         std::visit([](const auto &req) -> std::string { return fmt::format("{}", req); }, req),
                         backoff);
    }
  };

  // 合并可能遗留的会话号，由入批或周期扫描触发封口。
  class PrunSessionBatch {
    // 从本批第一项入队开始计时，后续追加不延长期限。
    SteadyTime lastTime;
    // 尚未移交给定时队列的一批会话号。
    std::vector<SessionId> sessions;

   public:
    // 扫描器取走已满或等待足够久的批次。
    std::vector<SessionId> take(size_t batchSize, Duration batchDur) {
      // 未满批次若为空或尚未超时就继续积累，空批不读取起始时间。
      if (sessions.size() < batchSize && (sessions.empty() || SteadyClock::now() - lastTime < batchDur)) {
        // 返回空集合让扫描器跳过建任务。
        return {};
      }
      // 一次取走所有会话并为下一批腾空容器。
      return std::exchange(sessions, {});
    }

    // 前台追加待清理会话，满批时直接交出所有编号。
    std::vector<SessionId> push(SessionId session, size_t batchSize) {
      // 只有第一项建立这一批的计时起点。
      if (sessions.empty()) {
        // 使用单调时钟判断积批持续时间。
        lastTime = SteadyClock::now();
        // 按封口数量预留空间，减少持锁扩容。
        sessions.reserve(batchSize);
      }
      // 先纳入本次会话，再检查是否已满。
      sessions.push_back(session);

      // 达到上限无需等下一轮扫描封口。
      if (sessions.size() >= batchSize) {
        // 清空当前批，避免扫描器再次取走同一批。
        return std::exchange(sessions, {});
      }
      // 未满时仍由本对象保管会话号。
      return {};
    }
  };

  // callerRecommits: the caller keeps its dirty state and commits length and times with a later sync,
  // so a close handed to the background closer only ends the session.
  // 执行前台关闭，按调用方是否重新提交脏属性决定后台请求内容。
  CoTryTask<Inode> closeImpl(const UserInfo &userInfo,
                             InodeId inodeId,
                             std::optional<SessionId> sessionId,
                             bool updateLength,
                             std::optional<UtcTime> atime,
                             std::optional<UtcTime> mtime,
                             std::optional<VersionedLength> hint,
                             bool timeNeutral,
                             bool callerRecommits,
                             bool sessionlessWrite = false);
  // 后台只尝试一次关闭，由输出标志通知执行池是否重排。
  CoTryTask<Inode> tryClose(CloseReq req, bool &needRetry);
  // 对非空会话批次发一次清理请求，RPC 失败时要求重排。
  CoTryTask<void> tryPrune(const PruneSessionReq &req, bool &needRetry);
  // 为指定了表号但缺版本的链列表补入路由版本。
  CoTryTask<void> updateLayout(Layout &layout);

  // 注销本地凭据并将可能已提交的会话加入延迟清理批次。
  CoTask<void> pruneSession(SessionId session);
  // 按首次延迟或当前退避值计算任务的最早执行时间。
  void enqueueCloseTask(CloseTask task, std::optional<Duration> initialDelay = std::nullopt);
  // 封口超时批次并将已到期任务交给协程池。
  CoTask<void> scanCloseTask();
  // 根据请求类型执行，失败且允许重试时增加等待时间重新入队。
  CoTask<void> runCloseTask(CloseTask task);

  // 同一把锁保护前台追加和扫描取批，出锁后才排定发送。
  folly::Synchronized<PrunSessionBatch, std::mutex> batchPrune_;
  // 统一持有定时扫描、节点探测、访问时间刷新和副本回收任务。
  std::unique_ptr<BackgroundRunner> bgRunner_;
  // 消费已到期任务的协程池，停止扫描后再关闭。
  std::unique_ptr<CoroutinesPool<CloseTask>> bgCloser_;
  // 在锁内按单调时间排序，允许多个任务具有相同到期时间。
  folly::Synchronized<std::multimap<SteadyTime, CloseTask>, std::mutex> bgCloseTasks_;

  // 执行一次实际条件查询，供合并批次的发起者或直通路径使用。
  CoTryTask<Inode> statUncoalesced(StatReq request);

  // 从指定属性快照定位存储块，完成数据变更后用同步请求提交目标。
  CoTryTask<Inode> truncateImpl(const UserInfo &userInfo,
                                const Inode &inode,
                                size_t targetLength,
                                bool *dataMayHaveChanged,
                                std::optional<Uuid> exclusiveWriteToken = std::nullopt,
                                std::optional<UtcTime> mtime = std::nullopt);

 private:
  // 绑定一次选点的地址、调用代理及该请求在此节点的失败记录。
  struct ServerNode {
    // 记录节点号、候选地址及主机名，供建代理和隔离故障使用。
    ServerSelectionStrategy::NodeInfo node;
    // 在同一节点重试时复用已创建的代理。
    StubFactory::Stub stub;
    // 仅累计被判为节点故障的错误，重选后重新计数。
    size_t failure;

    // 接管选点结果和代理，新节点从零次失败开始。
    ServerNode(ServerSelectionStrategy::NodeInfo node, StubFactory::Stub stub)
        : node(std::move(node)),
          stub(std::move(stub)),
          failure(0) {}
  };
  // 请求写入失败节点，选点读取快照，探测或成功应答负责移除。
  folly::Synchronized<std::set<flat::NodeId>> errNodes_;
  // 仅声明取得代理的接口，当前请求路径使用带节点信息的 getServerNode。
  CoTryTask<Stub> getStub();
  // 合并请求级避让和客户端故障集合，再按可选编号预测归属。
  CoTryTask<ServerNode> getServerNode(std::optional<InodeId> inode = std::nullopt,
                                      std::set<flat::NodeId> skipNodes = {});
  // 并发探测故障节点，全部探测结束后才结束本轮。
  CoTask<void> checkServers();
  // 热关闭缓存后分批让出执行器并释放已有副本。
  CoTask<void> releaseStatCopies();
  // Labeled create/open/sync/close/setattr replies are copies of the inode
  // and, for a single-name `path`, of its entry. An unlabeled reply says
  // nothing about the copy held, left for the next stat to judge.
  // 保存有版本的属性，可额外保存父目录下单个名字到编号的映射。
  void keepLabeledCopies(const Inode &inode, uint64_t version, const PathAt *path = nullptr, uint64_t entryVersion = 0);

  // 普通请求沿用默认重试配置，返回类型由代理方法决定。
  template <typename Func, typename Req>
  auto retry(Func &&func, Req &&req)
      -> std::invoke_result_t<Func, Stub::IStub, Req &&, const net::UserRequestOptions &, serde::Timestamp *> {
    // 将默认参数交给按值接收配置的重载。
    co_return co_await retry(func, req, config_.retry_default());
  }
  // 允许调用者覆盖重试策略并跟踪每次非预期调用错误。
  template <typename Func, typename Req>
  auto retry(Func &&func, Req &&req, RetryConfig retryConfig, std::function<void(const Status &)> onError = {})
      -> std::invoke_result_t<Func, Stub::IStub, Req &&, const net::UserRequestOptions &, serde::Timestamp *>;

  // 在同一请求对象上执行验证、选点、限流、重发与路由检查。
  template <typename Func, typename Req>
  auto retryImpl(Func &func, Req &req, RetryConfig &retryConfig, std::function<void(const Status &)> &onError)
      -> std::invoke_result_t<Func, Stub::IStub, Req &&, const net::UserRequestOptions &, serde::Timestamp *>;

  // 等待本地路由具备应答中文件所引用的链表版本。
  template <typename Rsp>
  CoTryTask<Void> waitRoutingInfo(const Rsp &rsp, const RetryConfig &retryConfig);

 private:
  // 请求和文件会话使用同一客户端身份，构造时补充主机名。
  [[maybe_unused]] ClientId clientId_;
  // 借用外部配置供后台任务和热更新回调读取。
  const Config &config_;
  // 调用方能否使用动态条带，仍须配合运行时开关。
  const bool dynStripe_;  // only fuse client support dynamic stripe.
  // 可空的用户级只读判断，在受限请求发出前调用。
  ReadonlyChecker readonlyChecker_;
  // 自建传输的所有权在此，声明次序使代理工厂先于传输析构。
  std::unique_ptr<net::Client> netClient_;  // only populated by create(); outlives the stub factory
  // 按选定节点生成代理，注入模式下由外部提供。
  std::unique_ptr<StubFactory> factory_;
  // 持有管理客户端以跟踪节点及存储链表版本。
  std::shared_ptr<ICommonMgmtdClient> mgmtd_;
  // 纯元数据场景可缺省，尾块探测和客户端截断依赖它。
  std::shared_ptr<storage::client::StorageClient> storage_;

 private:
  // 原子替换选点策略，已取到旧策略的调用仍持有其引用。
  folly::atomic_shared_ptr<ServerSelectionStrategy> serverSelection_;
  // 用守卫管理捕获本对象的配置回调注册。
  std::unique_ptr<ConfigCallbackGuard> onConfigUpdated_;
  // 前台每次尝试占一个许可，失败退避期间归还。
  Semaphore concurrentReqSemaphore_;
  // 按用户、路径和访问标志组织正在执行和待发的查询批次。
  StatCoalescer statCoalescer_;
  // 持有版本化属性与目录项副本，经过服务端确认才能复用。
  StatVersionCache statVersionCache_;
};
}  // namespace hf3fs::meta::client
