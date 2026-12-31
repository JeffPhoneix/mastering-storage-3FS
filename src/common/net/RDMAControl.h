#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "common/net/ib/IBDevice.h"
#include "common/serde/CallContext.h"
#include "common/serde/Service.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/NicBandwidthLimiter.h"
#include "common/utils/Semaphore.h"

namespace hf3fs::net {

// 存储端准备向客户端写数据时，沿原连接反向申请入站传输名额。
struct RDMATransmissionReq {
  // 原业务请求在客户端等待表中的编号，用于把许可交给对应等待者。
  SERDE_STRUCT_FIELD(uuid, size_t{});
  // Number of bytes the remote peer is about to RDMA-write to us. Used by the client-side
  // rate limiter. Defaults to 0 for backward compatibility with older peers (no rate
  // limiting applied in that case).
  // 本批准备写入的字节数，旧端未填时只参与并发控制。
  SERDE_STRUCT_FIELD(bytes, size_t{});
};

// 反向调用仅需确认，原业务响应仍由等待表单独接收。
struct RDMATransmissionRsp {
  // 空载荷不传回许可，许可留在接收端管理。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 注册编号为十的反向准入服务，由网络客户端提供。
SERDE_SERVICE(RDMAControl, 10) {
  // Access control off (full bypass): apply() only paces RDMA transmissions, is part
  // of the connection plumbing, and must never block a peer that already holds an
  // established connection.
  // 连接内的节流请求跳过服务访问控制。
  static constexpr bool kAccessControl = false;
  // 方法一接收原请求编号和字节数，回复本身不表示数据已写完。
  SERDE_SERVICE_METHOD(apply, 1, RDMATransmissionReq, RDMATransmissionRsp);
};

// 本地和节点共享两条准入路径读取同一组限额配置。
class RDMAControlConfig : public ConfigBase<RDMAControlConfig> {
  // Participants using the same host-local directory share inbound bandwidth per port and
  // apply their own concurrency threshold to the combined number of in-flight transfers.
  // 动态决定新传输是否与同目录其他客户端合计占用。
  CONFIG_HOT_UPDATED_ITEM(enable_node_shared, false);
  // 绝对路径确定共享范围，启动后不随热更新迁移文件。
  CONFIG_ITEM(node_shared_directory, Path{"/dev/shm"}, [](const Path &path) { return path.is_absolute(); });
  // 两条路径的上限都截到 4096，零暂停新申请，共享路径按本客户端的阈值检查跨端口总占用。
  CONFIG_HOT_UPDATED_ITEM(max_concurrent_transmission, 64u);
  // Cap aggregate inbound RDMA traffic (peer writes and locally initiated reads), expressed
  // as a fraction (0..1) of the local NIC's physical line rate. 0 disables the limit.
  // Peer writes require peers new enough to report transmission bytes; older peers
  // (bytes==0) are not bandwidth-limited.
  // 本地按设备最快活动端口估算，共享按各端口分别计算，比例为零的策略不限带宽。
  CONFIG_HOT_UPDATED_ITEM(max_rdma_write_bandwidth_ratio, 0.0);
  // Burst tolerance (seconds) for the inbound RDMA bandwidth limiter: bucket capacity =
  // (line_rate x ratio) x burst_seconds. Smaller values produce smoother traffic.
  // 允许虚拟到达时间领先的秒数，令牌桶至少容纳单次请求。
  CONFIG_HOT_UPDATED_ITEM(max_rdma_write_bandwidth_burst_seconds, 0.1);
};

// 许可需要回调发放它的限流器，具体实现放在许可定义之后。
class RDMATransmissionLimiter;
// 协程和已发出的许可共同延长限流器寿命。
using RDMATransmissionLimiterPtr = std::shared_ptr<RDMATransmissionLimiter>;

// A transfer releases the same concurrency slot it acquired, even if sharing is toggled in flight.
// 一份有效许可对应一个已占用名额，移动后由新持有者负责归还。
class RDMATransmissionPermit {
 public:
  // 默认构造用于尚未收到反向申请的等待项。
  RDMATransmissionPermit() = default;
  // 未显式归还时由析构兜底，包括读失败和提前退出。
  ~RDMATransmissionPermit() { release(); }

  // 禁止复制构造以免两个对象归还同一名额。
  RDMATransmissionPermit(const RDMATransmissionPermit &) = delete;
  // 禁止用拷贝覆盖已有许可。
  RDMATransmissionPermit &operator=(const RDMATransmissionPermit &) = delete;
  // 移走限流器引用后源对象析构不会重复归还。
  RDMATransmissionPermit(RDMATransmissionPermit &&) noexcept = default;
  // 等待项接收新许可前先结清自己持有的旧名额。
  RDMATransmissionPermit &operator=(RDMATransmissionPermit &&other) noexcept {
    // 自移动时保留原有归还责任。
    if (this != &other) {
      // 覆盖前向旧限流器归还一次。
      release();
      // 接管发放者引用，同时令源许可失效。
      limiter_ = std::move(other.limiter_);
      // 跟随原申请路径，避免热切换后还到另一套计数。
      nodeShared_ = other.nodeShared_;
      // 一并转交本地读的计时起点。
      admittedAt_ = other.admittedAt_;
    }
    return *this;
  }

  // 限流器引用存在才代表仍欠一个名额。
  explicit operator bool() const { return bool(limiter_); }
  // 返回申请时选定的路径，供反向调用决定是否核验连接。
  bool nodeShared() const { return nodeShared_; }
  // 读许可自动计时，未记起点时只归还名额。
  void release();
  // 等待表已算出传输耗时时使用显式样本。
  void release(Duration latency);

 private:
  // 仅限流器负责在成功准入后创建有效许可。
  friend class RDMATransmissionLimiter;
  // 准入服务可在读获准后写入开始时间。
  friend class RDMAControlImpl;
  // 同时保存发放者与本次选定的计数方式。
  RDMATransmissionPermit(RDMATransmissionLimiterPtr limiter, bool nodeShared)
      : limiter_(std::move(limiter)),
        nodeShared_(nodeShared) {}

  // 归还后清空，兼作防止重复释放的标记。
  RDMATransmissionLimiterPtr limiter_;
  // 真表示应归还节点共享名额，假表示归还本地信号量。
  bool nodeShared_ = false;
  // Stamped only by acquireRead() for RAII timing; left unset on apply(), where Waiter supplies latency.
  // 只有主动读记录获准时间，反向写由等待项提供耗时。
  std::optional<RelativeTime> admittedAt_;
};

// 将带宽预留和并发占位组合成一个随传输持有的许可。
class RDMATransmissionLimiter : public std::enable_shared_from_this<RDMATransmissionLimiter> {
 public:
  // 借用配置并按现有设备建立本地带宽桶。
  explicit RDMATransmissionLimiter(const RDMAControlConfig &config);
  // 在实现文件中销毁含端口映射的内部状态。
  ~RDMATransmissionLimiter();

  // 由网络客户端启动时初始化共享资源并缓存结果。
  Result<Void> start();
  // 表示共享资源初始化成功，可用于判断是否支持热启用。
  bool nodeSharedReady() const;
  // 表示新申请当前是否应走共享路径。
  bool nodeSharedEnabled() const;
  // 配置回调同时调整本地容量和各端口参与状态。
  void updateConfig();
  // 按设备、端口和字节数申请许可，可传等待预算和原请求存活检查。
  CoTryTask<RDMATransmissionPermit> acquire(uint8_t deviceId,
                                            uint8_t portNum,
                                            uint64_t bytes,
                                            std::optional<Duration> timeout,
                                            std::function<bool()> pending = {}) {
    // 取得自身强引用并固定本次模式，使协程挂起期间仍能归还到原处。
    return acquire(weak_from_this().lock(), nodeSharedEnabled(), deviceId, portNum, bytes, timeout, std::move(pending));
  }

 private:
  // 服务可直接传入已有强引用和选定的路径。
  friend class RDMAControlImpl;
  // 允许许可在归还时调用内部计数接口。
  friend class RDMATransmissionPermit;
  // Reuses the caller's shared_ptr to avoid weak_from_this().lock() CAS on the hot path.
  // 所有者跨越异步等待，超时预算由带宽与并发两阶段共用。
  CoTryTask<RDMATransmissionPermit> acquire(RDMATransmissionLimiterPtr owner,
                                            bool nodeShared,
                                            uint8_t deviceId,
                                            uint8_t portNum,
                                            uint64_t bytes,
                                            std::optional<Duration> timeout,
                                            std::function<bool()> pending);
  // 按申请时的模式归还一次，有耗时样本时再记录。
  void signal(bool nodeShared, std::optional<Duration> latency);

  // 隔离端口映射、成员身份和节点共享计数。
  struct NodeState;
  // 配置由外部持有，排队期间可重新读取并发阈值。
  const RDMAControlConfig &config_;
  // 本地模式各网卡共用一个并发信号量。
  Semaphore semaphore_;
  // 仅统计此限流器发出且尚未归还的许可，不参与准入判断。
  std::atomic<uint32_t> current_{};
  // 本地带宽按设备编号分桶，独立于共享端口文件。
  NicBandwidthLimiter bandwidthLimiter_;
  // 切回本地模式后保留共享状态，供旧许可归还。
  std::unique_ptr<NodeState> shared_;
};

// 自动归还时仅为带时间戳的主动读计算持有时长。
inline void RDMATransmissionPermit::release() {
  // 空许可、已移动或已释放的许可无需再次操作。
  if (limiter_) {
    // 按原模式还位，缺少读起点时不生成耗时样本。
    limiter_->signal(nodeShared_, admittedAt_ ? std::optional(RelativeTime::now() - *admittedAt_) : std::nullopt);
    // 清除发放者引用，使后续析构成为空操作。
    limiter_.reset();
  }
}

// 用等待表提供的耗时归还反向写名额。
inline void RDMATransmissionPermit::release(Duration latency) {
  // 仅仍持有名额时接收这次完成通知。
  if (limiter_) {
    // 显式耗时包括未能绑定等待项时传入的零值。
    limiter_->signal(nodeShared_, latency);
    // 消费许可后断开发放者引用。
    limiter_.reset();
  }
}

// 同一客户端的反向写申请和主动拉取读共享此准入服务。
class RDMAControlImpl : public serde::ServiceWrapper<RDMAControlImpl, RDMAControl> {
 public:
  // 主动读在批次完成前用局部守卫持有名额。
  using ReadGuard = RDMATransmissionPermit;
  // 供客户端配置树引用服务的配置类型。
  using Config = RDMAControlConfig;
  // 先建立限流器，再登记热更新回调。
  explicit RDMAControlImpl(const Config &config)
      // 与发出的许可共享限流器所有权。
      : limiter_(std::make_shared<RDMATransmissionLimiter>(config)),
        // 回调守卫随服务销毁而注销，避免继续访问已释放的限流器。
        guard_(config.addCallbackGuard([this] { limiter_->updateConfig(); })) {}

  // 把初始化错误传回客户端启动流程。
  Result<Void> start() { return limiter_->start(); }
  // 客户端据此决定共享配置能否自动开启反向控制。
  bool nodeSharedReady() const { return limiter_->nodeSharedReady(); }

  // 成功绑定后由原请求的等待项归还许可，申请过期或绑定失败也会返回空应答。
  CoTryTask<RDMATransmissionRsp> apply(serde::CallContext &, const RDMATransmissionReq &req);

  // 主动读用同一等待预算申请带宽和并发位，取得守卫后仍须复查反向请求是否过期。
  CoTryTask<ReadGuard> acquireRead(uint8_t deviceId, uint8_t portNum, uint64_t bytes, Duration timeout);

 private:
  // 两种数据入站方式共用的限流器实例。
  RDMATransmissionLimiterPtr limiter_;
  // 声明在限流器之后，析构时先撤销配置回调。
  std::unique_ptr<ConfigCallbackGuard> guard_;
};

}  // namespace hf3fs::net
