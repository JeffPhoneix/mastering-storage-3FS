#pragma once

#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "meta_cache_directory/client/ReadBufferPool.h"
#include "meta_cache_directory/common/Protocol.h"
#include "meta_cache_directory/common/SerdeService.h"

namespace hf3fs::net {
class Client;
}  // namespace hf3fs::net

namespace hf3fs::meta_cache_directory::client {

// One registration on a logical shard. Results align with individual items;
// several items may refer to the same shard and complete independently.
// 写事务提交前按分片登记变更，服务端据此锁住涉及的发布字。
struct Registration {
  // 固定本次许可指定的实例与地址，完成时仍找同一目标。
  ShardDescriptor descriptor;
  // 写方为本次尝试分配的身份，服务端与分片号一起用于匹配完成请求。
  AttemptId attempt;
  // 该分片受影响的全局桶号，服务端登记时去重。
  std::vector<uint64_t> buckets;
  // 提交结果不明时，服务端可凭令牌屏障或预设版本上界恢复。
  CommitFence commitFence;
};
// A failed begin still needs conservative completion unless the transport can
// prove the request was never handed off. Default to unknown for test doubles
// and implementations that cannot make that guarantee.
// 将登记结果与是否可能已交给传输层分开，供写方筛选清理项。
struct BeginResult {
  // 逐项返回服务端状态或整组传输错误。
  Result<Void> status = Void{};
  // 只有确定未交给传输层才置假，Writer 会为其余项保留完成通知，即使登记返回错误。
  bool mayHaveRegistered = true;
};
// upperBound: definite commit version or a bound obtained from commitFence;
// empty when the attempt definitely did not commit.
// 通知原目录实例结束一次写登记，提交未知时写方留给服务端恢复。
struct Completion {
  // 使用登记时保存的目标，避免向新实例清理旧登记。
  ShardDescriptor descriptor;
  // 与开始请求共用尝试标识，定位待解除的桶集合。
  AttemptId attempt;
  // 已提交时携带版本上界，确定未提交时留空。
  std::optional<uint64_t> upperBound;
};

// One published word to read. `bucket` must belong to `descriptor->shard`. The
// descriptor is borrowed: the caller keeps it alive until the read call
// completes (the Validator pins its control snapshot for that long).
// 校验器借用控制快照中的目标，读取一个桶的原始发布值。
struct WordRead {
  // 调用前必须填入有效指针，读完成前由调用者维持其寿命。
  const ShardDescriptor *descriptor = nullptr;
  // 全局桶号须归属目标分片，定位远端地址时再换算局部下标。
  uint64_t bucket = 0;
};

// The read sessions of one shard, for the instance named by `descriptor`.
// 读会话客户端将同一分片的上报或查询合为一项。
struct ReadSessionBatch {
  // 标识接收这批索引节点号的服务实例。
  ShardDescriptor descriptor;
  // 保留分组内输入顺序，查询状态按相同位置回填。
  std::vector<uint64_t> inodes;
};

// The directory as seen by the client library. Every method is a batch whose
// results are aligned with its requests; the production implementation groups
// items by server address and issues one transfer per group. RPC mutations are
// idempotent by (instance, attempt, shard); reads only observe the published
// table.
// 将写登记、缓存校验、存活探测和读会话访问统一为按位置返回的批接口。
class Directory {
 public:
  // 允许调用方经接口指针释放具体目录实现。
  virtual ~Directory() = default;
  // Results preserve each group's status and send observation. An outer error
  // from another implementation leaves all registration outcomes unknown.
  // 写方逐项检查登记结果，外层失败时仍须保守清理全部可能登记。
  virtual CoTryTask<std::vector<BeginResult>> beginBatch(std::vector<Registration> requests) = 0;
  // Finish preserves successful groups and reports transport/protocol errors
  // on the affected items, so callers can account for server-side recovery.
  // An outer error from an implementation still leaves all outcomes unknown.
  // Writer 只发一次完成通知，未确认项若仍在服务端登记则留待恢复，不改变业务提交结果。
  virtual CoTryTask<std::vector<Result<Void>>> finishBatch(std::vector<Completion> requests) = 0;
  // Reads the published word of every `reads[i]` into `words[i]` (the spans
  // have equal sizes, and both must outlive the call). Every slot is assigned:
  // a raw word (a version or LOCKED; callers decode it) or that read's error.
  // Local kConnectRetryable/kRDMANoBuf mean busy: bypass without a remote
  // failure report. Reads have no side effect, so every failure is reported per
  // word (a bucket outside the shard, a failed transfer of its server group):
  // one bad shard or NIC does not discard the others. Positions are neither
  // sorted nor deduplicated, and there is no cross-bucket snapshot: a large
  // request is split into waves that observe different instants.
  // 等长输入输出需跨等待存活，目录逐项回填，Validator::observeMany 遇读错误再放弃同分片的实际读取结果。
  virtual CoTask<void> readWords(std::span<const WordRead> reads, std::span<Result<uint64_t>> words) = 0;
  // Liveness probe over the RPC path: each shard must be hosted by the node its
  // descriptor names, with a matching instance. Probes are readonly, so failures
  // are reported per item. A successful probe is the only health signal the
  // controller uses; the RDMA path is exercised by real reads.
  // 控制器用逐分片探测结果更新失败计时，业务读写失败不参与。
  virtual CoTryTask<std::vector<Result<Void>>> probeBatch(std::vector<ShardDescriptor> descriptors) = 0;
  // Read sessions; results align with the batches. Reports are idempotent, so a
  // failed item can simply be sent again. Directories without read sessions
  // report kNotImplemented.
  // 上报按分片返回状态，失败后发送方可重报。
  virtual CoTryTask<std::vector<Result<Void>>> reportReadSessions(std::vector<ReadSessionBatch> batches) {
    // 默认实现逐批返回不支持，保持调用方的下标对应关系。
    co_return std::vector<Result<Void>>(batches.size(), makeError(StatusCode::kNotImplemented));
  }
  // ReadSessionClient 按分片核对有效期秒数、状态数量和枚举值，任一不符则该片所有答案留空。
  virtual CoTryTask<std::vector<Result<ReadSessionReply>>> queryReadSessions(std::vector<ReadSessionBatch> batches) {
    // 不支持查询时不能将未知状态误判为空闲。
    co_return std::vector<Result<ReadSessionReply>>(batches.size(), makeError(StatusCode::kNotImplemented));
  }
};

// Writes use the RPC client; reads use the same client's RDMA connection pool
// (one non-waiting pool lookup per server group, all WRs of a wave in one post).
// A single-word read takes a dedicated path without grouping bookkeeping.
// 变更与探测走序列化调用，桶校验直接读取实例发布的远端内存。
class RpcDirectory final : public Directory {
 public:
  // 目录 RPC 与单边读分别计时，读缓冲池在构造时按配置分配。
  struct Config : ConfigBase<Config> {
    // Shared begin/finish/probe budget for each phase: connection acquisition
    // and response wait. All three RPCs are sent once, without transport retries.
    // 获取连接和等待应答各自使用该时长，目录调用关闭发送重试。
    CONFIG_HOT_UPDATED_ITEM(timeout, 1_s, [](Duration v) { return v > 0_ns; });
    // Per RDMA batch, including WR admission wait. Expiration forces QP error,
    // then awaits terminal completions before releasing buffers. Acquiring the
    // connection and read-buffer slots never waits.
    // 每波的超时预算包含等待工作请求额度的时间，到期后仍须等已提交的请求收尾。
    CONFIG_HOT_UPDATED_ITEM(rdma_read_timeout, 2_s, [](Duration v) { return v > 0_ns; });
    // 构造时用于分配并注册本地读缓冲区。
    CONFIG_OBJ(read_buffer, ReadBufferPool::Config);
  };
  // 默认配置供未指定参数的目录实例长期引用。
  static const Config kDefaultConfig;

  // `config` must outlive this object.
  // 借用网络客户端与配置，同时建立供并发校验共享的缓冲池。
  explicit RpcDirectory(net::Client &rpc, const Config &config = kDefaultConfig);
  // 按节点发送登记并保留每组是否可能发出的信息。
  CoTryTask<std::vector<BeginResult>> beginBatch(std::vector<Registration> requests) override;
  // 向原节点提交完成项，其他组成功结果不受单组失败影响。
  CoTryTask<std::vector<Result<Void>>> finishBatch(std::vector<Completion> requests) override;
  // 单桶直接读取，多桶按节点和容量拆波后按原位置输出。
  CoTask<void> readWords(std::span<const WordRead> reads, std::span<Result<uint64_t>> words) override;
  // 按地址聚合探测，服务端逐项检查分片和实例身份。
  CoTryTask<std::vector<Result<Void>>> probeBatch(std::vector<ShardDescriptor> descriptors) override;
  // 向各目录实例上报所在分片的读会话。
  CoTryTask<std::vector<Result<Void>>> reportReadSessions(std::vector<ReadSessionBatch> batches) override;
  // 各分片独立返回查询结果，失败项仍占据原位置。
  CoTryTask<std::vector<Result<ReadSessionReply>>> queryReadSessions(std::vector<ReadSessionBatch> batches) override;

 private:
  // 单桶只租一个槽，结果直接写回调用者提供的引用。
  CoTask<void> readOne(const WordRead &read, Result<uint64_t> &word);
  // 多桶用下标重排，跨节点和波次复用暂存槽。
  CoTask<void> readMany(std::span<const WordRead> reads, std::span<Result<uint64_t>> words);

  // 共享网络客户端提供序列化上下文和就绪连接。
  net::Client &rpc_;
  // 调用时读取热更新的超时配置，配置对象由外部保活。
  const Config &config_;
  // Bound per-post bookkeeping while keeping many small slots in one batch.
  // 每个地址组按此上限分波，底层可将一波拆成多条工作请求链。
  static constexpr size_t kBatchWords = 1024;
  // 池持有预注册内存，须覆盖所有租约和在途读取的寿命。
  ReadBufferPool buffers_;
};

}  // namespace hf3fs::meta_cache_directory::client
