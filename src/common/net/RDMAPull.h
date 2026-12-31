#pragma once

#include <cstdint>
#include <folly/experimental/coro/Baton.h>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/net/RDMAControl.h"
#include "common/net/RequestOptions.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/CallContext.h"
#include "common/serde/Service.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/Size.h"
#include "common/utils/Uuid.h"

namespace hf3fs::net {

// 接收方随原业务请求发出拉取约定，发送方据此回调分段服务。
struct RDMAPullRequest {
  // 由接收方登记的传输编号，零值表示没有有效请求。
  SERDE_STRUCT_FIELD(transferId, Uuid{});
  // 接收端单次反向调用允许的最大源字节数。
  SERDE_STRUCT_FIELD(maxSegmentBytes, uint32_t{});
  // 本票据可接收的总字节上限，实际长度由发送端声明。
  SERDE_STRUCT_FIELD(maxTotalBytes, uint64_t{});
  // 真表示按目标编号和区间写入，否则按逻辑偏移顺序拼接。
  SERDE_STRUCT_FIELD(explicitDestinationLayout, false);

 public:
  // 编号及两级上限均非零才可发起传输，实际载荷允许为空。
  bool valid() const { return transferId != Uuid::zero() && maxSegmentBytes != 0 && maxTotalBytes != 0; }
};
// 确认拉取约定可作为业务请求字段编解码。
static_assert(serde::Serializable<RDMAPullRequest>);

// 发送端在原业务响应中汇总传输，接收方凭它完成最终核对。
struct RDMAPullResult {
  // 必须与票据编号一致，防止误收其他传输的汇总。
  SERDE_STRUCT_FIELD(transferId, Uuid{});
  // 实际传输的字节数，压缩元数据按压缩后的长度计算。
  SERDE_STRUCT_FIELD(totalBytes, uint64_t{});
  // 已确认的反向分段调用数，空载荷无需发段。
  SERDE_STRUCT_FIELD(segmentCount, uint64_t{});
  // 顺序模式使用整体校验值，显式布局发送路径置零。
  SERDE_STRUCT_FIELD(checksum, uint32_t{});

 public:
  // 有编号的空结果也有效，具体长度和段数由票据核验。
  bool valid() const { return transferId != Uuid::zero(); }
};
// 确认汇总可随批量读或同步响应返回。
static_assert(serde::Serializable<RDMAPullResult>);

// 描述一个目标缓冲区内的连续写入区间，与源缓冲区边界无须一致。
struct RDMAPullDestinationSpan {
  // 批量读使用原请求项下标，允许跳过内联或无数据的项。
  SERDE_STRUCT_FIELD(destinationId, uint32_t{});
  // 从对应目标缓冲区起点算起的字节偏移。
  SERDE_STRUCT_FIELD(offset, uint64_t{});
  // 此区间应接收的字节数，实际提交的区间不能为空。
  SERDE_STRUCT_FIELD(length, uint32_t{});

 public:
  // 批量读完成时按顺序逐项比较编号、偏移和长度。
  bool operator==(const RDMAPullDestinationSpan &) const = default;
};
// 反向请求中的目标区间需要独立序列化。
static_assert(serde::Serializable<RDMAPullDestinationSpan>);

// 发送方沿原连接提供远端可读区域，接收方主动发起读操作。
struct RDMAPullSegmentReq {
  // 接收端用此编号查找预先登记的状态。
  SERDE_STRUCT_FIELD(transferId, Uuid{});
  // 从零连续递增，重复段和越序段都会被拒绝。
  SERDE_STRUCT_FIELD(sequence, uint64_t{});
  // 本段在整条逻辑字节流中的起点，与目标内偏移分开计算。
  SERDE_STRUCT_FIELD(offset, uint64_t{});
  // 所有分段必须声明相同的完整载荷长度。
  SERDE_STRUCT_FIELD(totalBytes, uint64_t{});
  // 按传输顺序描述远端源地址、长度和访问所需的远端键。
  SERDE_STRUCT_FIELD(sources, std::vector<RDMARemoteBuf>{});
  // 仅显式布局填写，按顺序承接源列表拼成的字节流。
  SERDE_STRUCT_FIELD(destinations, std::vector<RDMAPullDestinationSpan>{});
};

// 单段成功应答允许发送方继续下一段或生成最终汇总。
struct RDMAPullSegmentRsp {
  // 数据已由接收方主动读取，反向响应不再携带载荷。
  SERDE_STRUCT_FIELD(dummy, Void{});
};
// 检查分段请求可由反向服务解码。
static_assert(serde::Serializable<RDMAPullSegmentReq>);
// 检查空确认也满足服务响应的序列化约束。
static_assert(serde::Serializable<RDMAPullSegmentRsp>);

// Service IDs are global within a serde service registry. 10 and 11 are used by
// RDMAControl and IBConnect respectively.
// 客户端注册编号十二的反向拉取服务，与准入和建连服务分开。
SERDE_SERVICE(RDMAPull, 12) {
  // Access control off (full bypass): pull() only drives RDMA segment transfers keyed
  // by an unguessable transferId, is part of the connection plumbing, and must never
  // block a peer that already holds an established connection.
  // 跳过服务访问控制，接收实现仍要核对已登记编号和段边界。
  static constexpr bool kAccessControl = false;
  // 方法一只确认当前段，整笔业务仍须等待原请求响应。
  SERDE_SERVICE_METHOD(pull, 1, RDMAPullSegmentReq, RDMAPullSegmentRsp);
};

// 两端分别配置缓冲池、分段上限和各阶段等待时间。
class RDMAPullConfig : public ConfigBase<RDMAPullConfig> {
  // 单个池缓冲区的固定容量，限制需要中转的段大小。
  CONFIG_ITEM(buffer_size, 4_MB, [](Size value) { return value > 0_B; });
  // 顺序发送和普通接收协商段长时采用的本端上限。
  CONFIG_HOT_UPDATED_ITEM(segment_size, 4_MB, [](Size value) { return value > 0_B; });
  // 控制池中缓冲区数量，发送端热更新只允许扩容。
  CONFIG_HOT_UPDATED_ITEM(buffer_count, 64u, ConfigCheckers::checkPositive);
  // 暂存分配、读准入和读投递分别取此时长，准入还受反向请求剩余时间限制。
  CONFIG_HOT_UPDATED_ITEM(post_timeout, 30_s, [](Duration value) { return value > 0_s; });
  // 批量读取消后给投递阶段的宽限期，到期仍未收尾才尝试中止连接并继续等待。
  CONFIG_HOT_UPDATED_ITEM(reclaim_timeout, 100_ms, [](Duration value) { return value > 0_ms; });
  // 默认接收上限及发送端整笔限制，显式接收另按实际目标容量登记。
  CONFIG_HOT_UPDATED_ITEM(max_transfer_size, 2_GB, [](Size value) { return value > 0_B; });
  // 发送端等待反向确认的上限，还要受原请求剩余时间约束。
  CONFIG_HOT_UPDATED_ITEM(reverse_rpc_timeout, 30_s, [](Duration value) { return value > 0_s; });
};

// 把注册内存视图和可选的外部存储所有者一起移动，约束释放顺序。
class OwnedRDMABuffer {
 public:
  // 默认空对象尚无有效注册区，准备目标时会检查。
  OwnedRDMABuffer() = default;
  // 接管缓冲区，外部存储需额外保活时由调用者提供所有者。
  explicit OwnedRDMABuffer(RDMABuf buffer, std::shared_ptr<void> owner = {})
      // 先保存支持这块内存的租约或分配对象。
      : owner_(std::move(owner)),
        // 再保存注册区视图，析构时按相反顺序释放。
        buffer_(std::move(buffer)) {}

  // 禁止复制整份目标所有权。
  OwnedRDMABuffer(const OwnedRDMABuffer &) = delete;
  // 禁止通过拷贝赋值产生第二个可交回的目标。
  OwnedRDMABuffer &operator=(const OwnedRDMABuffer &) = delete;
  // 移动构造把存储和注册区交给同一接收者。
  OwnedRDMABuffer(OwnedRDMABuffer &&other) noexcept
      // 先接住底层存储，避免转移注册区时失去支撑。
      : owner_(std::move(other.owner_)),
        // 接管与该存储关联的缓冲区视图。
        buffer_(std::move(other.buffer_)) {}
  // 移动赋值显式维护旧注册区先于旧存储释放的顺序。
  OwnedRDMABuffer &operator=(OwnedRDMABuffer &&other) noexcept {
    // 自移动不能清空正在使用的缓冲区。
    if (this != &other) {
      // 先放弃旧注册区引用。
      buffer_ = {};
      // 再归还旧存储租约。
      owner_.reset();
      // 在接收新视图之前接住其外部存储。
      owner_ = std::move(other.owner_);
      // 最后切换到新注册区。
      buffer_ = std::move(other.buffer_);
    }
    return *this;
  }

  // 校验容量或计算校验值时只借用只读视图。
  const RDMABuf &buffer() const { return buffer_; }
  // 构造读目标切片时允许访问可变缓冲区。
  RDMABuf &buffer() { return buffer_; }

 private:
  // Keeps an allocator lease or external backing allocation alive. RDMABuf only
  // owns its MR and does not necessarily own those resources.
  // 可为空，存在时把外部内存或分配器租约保留到注册区引用释放之后。
  std::shared_ptr<void> owner_;
  // Declared after owner_ so the MR is released before external backing storage.
  // 保存注册内存引用，切片可共享同一注册区。
  RDMABuf buffer_;
};

// 将批量读的业务编号和接收缓冲区一起交给票据。
struct OwnedRDMADestination {
  // 在本次传输内必须唯一，不要求连续。
  uint32_t id{};
  // 整个目标由接收状态持有至完成或取消回收。
  OwnedRDMABuffer buffer;
};

// 完成核对后移交给调用者的数据及实际目的布局。
struct RDMAPullData {
  // 暂存模式按段拼接的内容，副本同步据此解压或反序列化。
  std::string bytes;
  // 直接读取模式交还原目标集合，容量可能大于有效数据量。
  std::vector<OwnedRDMABuffer> buffers;
  // 成功写入的显式区间列表，供批量读对照各项实际返回长度。
  std::vector<RDMAPullDestinationSpan> destinations;
  // 通过汇总校验的有效总字节数。
  uint64_t size{};

  // 依据是否携带目标集合选择数据来源，不依赖实际读取长度。
  bool usesOwnedBuffers() const { return !buffers.empty(); }
};

// 客户端持有反向服务，票据和正在处理的分段共享单次传输状态。
class RDMAPullReceiver : public serde::ServiceWrapper<RDMAPullReceiver, RDMAPull>,
                         public std::enable_shared_from_this<RDMAPullReceiver> {
 public:
  // 票据把业务请求、反向分段和最终回收关联到同一状态。
  class Ticket;

  // 借用配置并共享客户端准入服务，单独建立接收暂存池。
  RDMAPullReceiver(const RDMAPullConfig &config, std::shared_ptr<RDMAControlImpl> rdmaControl);

  // 整表同步按配置上限登记，收到有效拉取汇总才取出字符串解码。
  Result<Ticket> prepare();
  // 调用者可显式给定非零接收上限，仍按普通段长暂存。
  Result<Ticket> prepare(uint64_t maxTotalBytes);
  // 按传入顺序把多个注册区视为一条连续目的字节流。
  Result<Ticket> prepareOwned(std::vector<OwnedRDMABuffer> buffers);
  // 批量读按编号登记目标，允许各项只写实际返回的部分。
  Result<Ticket> prepareOwnedExplicit(std::vector<OwnedRDMADestination> destinations);

  // 处理一段反向请求，完成读并提交进度后才能返回成功。
  CoTryTask<RDMAPullSegmentRsp> pull(serde::CallContext &ctx, const RDMAPullSegmentReq &req);

  // 普通接收段必须同时适配池容量、配置段长和协议字段宽度。
  size_t segmentBytes() const;

 private:
  // 每笔传输单独保护进度、取消标记和缓冲区所有权。
  struct State;

  // 为已准备好的状态分配唯一编号并返回业务侧票据。
  Result<Ticket> prepare(std::shared_ptr<State> state);
  // 按编号与状态身份注销，阻止新分段并通知在途路径停止交付。
  void cancel(const Uuid &id, const std::shared_ptr<State> &state);
  // 消费登记并检查汇总与接收进度，成功后转移数据所有权。
  Result<RDMAPullData> finish(const Uuid &id, const std::shared_ptr<State> &state, const RDMAPullResult &result);

  // 保留外部配置引用，按阶段读取超时和容量参数。
  const RDMAPullConfig &config_;
  // 主动读与同客户端接收的远端写共用准入预算。
  std::shared_ptr<RDMAControlImpl> rdmaControl_;
  // 只有未提供直接目标时才借用接收池。
  std::shared_ptr<RDMABufPool> pool_;
  // 在池销毁前注销调整缓冲区数量的回调。
  std::unique_ptr<ConfigCallbackGuard> configGuard_;
  // 仅串行化编号表的插入、查找与移除，不跨异步读持有。
  std::mutex mutex_;
  // 按传输编号持有活跃状态，注销后在途协程仍可凭独立引用收尾。
  std::unordered_map<Uuid, std::shared_ptr<State>> states_;
};

// 业务侧独占完成或取消的权利，未完成即析构时自动注销。
class RDMAPullReceiver::Ticket {
 public:
  // 默认票据无状态，允许同步逻辑按开关选择是否准备。
  Ticket() = default;
  // 析构执行非等待式取消，直接目标需等待回收时应显式调用回收接口。
  ~Ticket();

  // 禁止两个票据分别完成同一传输。
  Ticket(const Ticket &) = delete;
  // 禁止以复制方式覆盖现有传输。
  Ticket &operator=(const Ticket &) = delete;
  // 移动时由新票据接管原请求的收尾责任。
  Ticket(Ticket &&other) noexcept;
  // 移动赋值先取消本票据原先关联的传输。
  Ticket &operator=(Ticket &&other) noexcept;

  // 返回可嵌入业务请求的约定，票据失效后内容清零。
  const RDMAPullRequest &request() const { return request_; }
  // 匹配登记后先摘表再核验，成功清空票据，核验失败保留状态供取消回收。
  Result<RDMAPullData> finish(const RDMAPullResult &result);
  // 取消后等待整个在途分段退出，再交回所有目标。
  CoTask<std::vector<OwnedRDMABuffer>> cancelAndTakeOwned();
  // 有宽限期的回收只等待已越过投递前检查的读，宽限期不限制最终等待时长。
  CoTask<std::vector<OwnedRDMABuffer>> cancelAndTakeOwned(Duration reclaimTimeout);
  // 仅注销并放弃票据，不等待在途读也不向调用者交回目标。
  void cancel();

 private:
  // 接收服务登记成功后才可构造绑定状态的票据。
  friend class RDMAPullReceiver;
  // 把服务定位信息、接收状态和线上约定绑定在一起。
  Ticket(std::shared_ptr<RDMAPullReceiver> receiver, std::shared_ptr<State> state, RDMAPullRequest request)
      // 弱引用允许客户端先于票据销毁。
      : receiver_(std::move(receiver)),
        // 强引用使注销后仍能等待收尾和取回目标。
        state_(std::move(state)),
        // 保存发送给对端的编号及两级容量限制。
        request_(std::move(request)) {}

  // 完成或取消时临时锁定服务，票据自身不延长服务寿命。
  std::weak_ptr<RDMAPullReceiver> receiver_;
  // 登记被移除后继续持有数据，直到移交或放弃。
  std::shared_ptr<State> state_;
  // 移走、成功交付或取消后复位，批读据此判断退出前是否还需回收。
  RDMAPullRequest request_;
};

// 存储端发布源区描述并逐次等待接收端主动读完。
class RDMAPullSender {
 public:
  // 创建字符串发送用的注册池并登记只扩容的配置回调。
  explicit RDMAPullSender(const RDMAPullConfig &config);

  // 将普通字节串分段复制到注册区，返回完整字节串的校验汇总。
  CoTryTask<RDMAPullResult> send(serde::CallContext &ctx, const RDMAPullRequest &request, std::string_view bytes);
  // The caller keeps the source allocation alive until this returns. On timeout
  // the memory may be reused immediately, but its MR must remain registered.
  // 借用已有注册区顺序发送，调用者在等待期间保持源分配有效。
  CoTryTask<RDMAPullResult> sendBorrowed(serde::CallContext &ctx,
                                         const RDMAPullRequest &request,
                                         std::span<const RDMABuf> buffers);
  // 非空批读只发一次反向请求，源区可合并，目标仍按原请求下标和实际读长列出。
  CoTryTask<RDMAPullResult> sendBorrowedExplicit(serde::CallContext &ctx,
                                                 const RDMAPullRequest &request,
                                                 std::span<const RDMABuf> buffers,
                                                 std::span<const RDMAPullDestinationSpan> destinations);

 private:
  // 在原连接反向发送源、目标及逻辑进度，等待单段确认。
  CoTryTask<void> sendSegment(serde::CallContext &ctx,
                              const RDMAPullRequest &request,
                              std::vector<RDMARemoteBuf> sources,
                              std::vector<RDMAPullDestinationSpan> destinations,
                              uint64_t sequence,
                              uint64_t offset,
                              uint64_t totalBytes);

  // 每次发送按本端配置限制总量和反向调用等待时间。
  const RDMAPullConfig &config_;
  // 普通字符串需先复制到此池，借用路径直接使用调用方注册区。
  std::shared_ptr<RDMABufPool> pool_;
  // 在源池销毁前撤销扩容回调。
  std::unique_ptr<ConfigCallbackGuard> configGuard_;
};

}  // namespace hf3fs::net
