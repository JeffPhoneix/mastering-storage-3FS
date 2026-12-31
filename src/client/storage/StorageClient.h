#pragma once

#include <atomic>
#include <boost/core/ignore_unused.hpp>
#include <cstdint>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "TargetSelection.h"
#include "UpdateChannelAllocator.h"
#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/blob/DmaPoolAllocator.h"
#include "common/net/Client.h"
#include "common/utils/Address.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/Semaphore.h"
#include "common/utils/StatusCode.h"
#include "common/utils/StatusCodeConversion.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

/* Dynamic routing info for accessing a storage target */

// 每个操作自带路由状态，重试可换目标并保留尚未释放的更新通道。
class RoutingTarget {
 public:
  // 默认构造用于尚未指定链的场景，发送前仍需补齐路由。
  RoutingTarget() = default;

  // 创建操作时先固定逻辑链，具体副本由发送阶段选择。
  RoutingTarget(ChainId chainId)
      : chainId(chainId) {}

  // 销毁时检查更新通道是否已归还，析构函数本身不回收通道。
  ~RoutingTarget() {
    // 非零通道号说明仍占用分配器的资源，输出路由和调用栈追查遗漏的释放路径。
    XLOGF_IF(DFATAL,
             channel.id != ChannelId{0},
             "Leaked update channel, routing target: {}, stack trace: {}",
             *this,
             folly::symbolizer::getStackTraceStr());
  }

  // 请求键同时带上链号和链版本，供服务端按该链的版本查找目标。
  const hf3fs::storage::VersionedChainId getVersionedChainId() const { return {chainId, chainVer}; };

 public:
  // 上层按文件布局确定的逻辑链号。
  ChainId chainId;
  // 选中目标时记录的链版本，链成员变化后重试可重新取得。
  ChainVer chainVer;
  // 记录选路快照的全局版本，普通写排队后复查的是批内各链的 chainVer。
  flat::RoutingInfoVersion routingInfoVer;
  // 保存选中的目标及所在节点，后续据此组织发往同一节点的请求。
  SlimTargetInfo targetInfo;
  // 更新消息携带通道号和序号供去重，通道号为零表示未占用。
  UpdateChannel channel;
};

/* Helper functions for status code */

// 判断操作是否默认退出重试集合，显式重试永久错误时仍单独排除取消请求。
inline bool isPermanentError(status_code_t statusCode) {
  // 按客户端转换后的状态码分类，未列出的错误交给其他重试条件判断。
  switch (statusCode) {
    // 本地内存或注册失败不会通过重新选路直接修复。
    case StorageClientCode::kMemoryError:
    // 参数错误需由调用方修正请求。
    case StorageClientCode::kInvalidArg:
    // 缺块交给上层解释，例如文件读取可按空洞处理。
    case StorageClientCode::kChunkNotFound:
    // 配置错误需要调整客户端设置。
    case StorageClientCode::kBadConfig:
    // 协议不兼容时重复发送同一格式无益。
    case StorageClientCode::kProtocolMismatch:
    // 已取消的请求即使开启永久错误重试也会退出。
    case StorageClientCode::kRequestCanceled:
    // 只读服务端拒绝当前更新。
    case StorageClientCode::kReadOnlyServer:
    // 访问被拒绝时原请求的身份和权限保持不变。
    case StorageClientCode::kAccessDenied:
    // 内部一致性检查失败时保留错误供排查。
    case StorageClientCode::kFoundBug:
    // 源块版本变化后需要调用方重新确认复制依据。
    case StorageClientCode::kChunkVersionChanged:
    // 校验失败不能将本次返回的数据视为有效。
    case StorageClientCode::kChecksumMismatch:
    // 当前标签与条件不符，交给上层决定是否更新预期值。
    case StorageClientCode::kChunkETagMismatch:
    // 数据比较条件未满足，本次更新不能按原条件继续。
    case StorageClientCode::kChunkDataMismatch:
    // 块访问时间超过条件上限，保留条件失败供调用方处理。
    case StorageClientCode::kChunkAccessTimestampMismatch:
    // 要求新建的块已经存在。
    case StorageClientCode::kChunkAlreadyExists:
    // 事务层明确标记为不可重试的失败也沿用此分类。
    case StorageClientCode::kTxnPermanentError:
    // 携带的版本已过期，原有版本条件不再适用。
    case StorageClientCode::kStaleVersion:
    // 新建 Blob 遇到已有对象，交给上层处理冲突。
    case StorageClientCode::kBlobAlreadyExists:
    // 纠删码数据无法恢复时结束默认重试。
    case StorageClientCode::kECBlobUnrecoverable:
    // 写冲突需要上层决定如何重新组织更新。
    case StorageClientCode::kWriteConflict:
      // 命中任一项即归为默认不重试的错误。
      return true;
  }

  // 未命中仅表示不属于此表，操作自身仍可要求快速失败。
  return false;
}

// RPC 重试按目标、链号和链版本汇总这些错误，同轮多项命中同一组合只记一次失败。
inline bool isTemporarilyUnavailable(status_code_t statusCode) {
  // 只将通信、远端读写及目标离线等失败归因于目标可用性。
  switch (statusCode) {
    // 通信失败可能使本次请求无法取得应答。
    case StorageClientCode::kCommError:
    // 请求超时后客户端未能在期限内拿到结果。
    case StorageClientCode::kTimeout:
    // 远端读写错误也会影响后续对该目标的选择。
    case StorageClientCode::kRemoteIOError:
    // 建连超时还可触发本次调用的超时倍率调整。
    case StorageClientCode::kConnectTimeout:
    // 目标离线时重试循环还会标记路由可能过期。
    case StorageClientCode::kTargetOffline:
      return true;
  }

  // 其他错误不通过此判定增加目标失败记录。
  return false;
}

// 任一项命中就把整组重试前的等待限制在初始额度的一半以内，下一轮仍须有剩余预算。
inline bool isFastRetryError(status_code_t statusCode) {
  // 这些错误可能在路由更新、块提交或事务推进后消失。
  switch (statusCode) {
    // 仍有待重试项时异步请求刷新路由，下一轮取快照时可能仍看到旧版本。
    case StorageClientCode::kRoutingVersionMismatch:
    // 块尚未提交时允许稍后再读。
    case StorageClientCode::kChunkNotCommit:
    // 事务实现也可显式请求快速重试。
    case StorageClientCode::kTxnFastRetry:
      return true;
  }

  // 未命中时不通过此分类缩短等待。
  return false;
}

/* Storage operation shared interface */

// 所有操作共用请求身份、路由和重试接口，具体结果类型由模板参数决定。
template <typename ResultType>
class OpBase {
 public:
  // 泛型批处理通过此别名核对操作与结果类型的对应关系。
  using typeOfResult = ResultType;

 public:
  // 构造时绑定请求号、逻辑链和上层上下文，结果仍处于初始状态。
  OpBase(const RequestId &requestId, const ChainId &chainId, void *const userCtx)
      : requestId(requestId),
        routingTarget(chainId),
        userCtx(userCtx),
        callerInfo() {}
  // 允许经基类析构派生操作，用户上下文不由基类释放。
  virtual ~OpBase() = default;

  // 提取完整状态供错误传播和日志使用，成功时统一返回正常状态。
  virtual Status status() const {
    // 范围查询等复合响应将成败保存在独立的状态字段中。
    if constexpr (requires { result.statusCode; }) {
      // 成功时忽略统计字段，失败时保留错误详情。
      return result.statusCode ? Status(StatusCode::kOK) : result.statusCode.error();
    // 读写和截断通过长度结果同时表达成功字节数与失败原因。
    } else if constexpr (requires { result.lengthInfo; }) {
      // 长度为零仍可成功，判断依据是结果是否持有值。
      return result.lengthInfo ? Status(StatusCode::kOK) : result.lengthInfo.error();
    } else {
      // 直接使用结果包装类型的操作从最外层提取错误。
      return result ? Status(StatusCode::kOK) : result.error();
    }
  };

  // 热路径只查询数值错误码，避免为每次分类复制错误消息。
  virtual status_code_t statusCode() const {
    // 有独立状态字段时优先读取它。
    if constexpr (requires { result.statusCode; }) {
      // 范围操作的计数即使非零也不代表整体成功。
      return hf3fs::getStatusCode(result.statusCode);
    // 长度型响应依据长度字段的成功或错误分支取码。
    } else if constexpr (requires { result.lengthInfo; }) {
      // 只取状态码，不把返回的字节数当成错误码。
      return hf3fs::getStatusCode(result.lengthInfo);
    } else {
      // 其余操作直接查询结果本身的状态码。
      return hf3fs::getStatusCode(result);
    }
  };

  // Use statusCode() instead of status(): status() deep-copies the error Status (heap-allocated
  // rep + message) which is hot when checked per-op on error-heavy paths (e.g. cache misses).
  // 只有正常状态才计入本轮成功集合。
  virtual bool success() const { return statusCode() == StatusCode::kOK; }
  // 未初始化的结果同样不算成功。
  virtual bool failure() const { return statusCode() != StatusCode::kOK; }

  // 不返回字节数的操作默认不贡献结果长度。
  virtual uint32_t resultLen() const { return 0; }
  // 不带数据负载的操作默认不占用批次的数据字节额度。
  virtual size_t dataLen() const { return 0; }
  // 无连续数据区的操作默认不提供用于重叠检查的末尾地址。
  virtual uint8_t *dataEnd() const { return nullptr; }

  // 统一从当前路由取逻辑链号，便于批处理按链选路。
  virtual ChainId chainId() const { return routingTarget.chainId; }
  // 派生类给出操作范围及最多处理的块数，更新通道据此预留序号。
  virtual ChunkIdRange chunkRange() const = 0;
  // 由具体操作解释实际处理块数，范围删除失败时也可能有进度。
  virtual uint32_t numProcessedChunks() const = 0;
  // 返回描述操作所需的块号，范围操作只提供端点。
  virtual std::vector<ChunkId> chunkIds() const = 0;
  // 组批前累计块号数量，用于判断拆批和估算均衡批量。
  virtual size_t numChunkIds() const = 0;

  /// Returns context string for log output. Default: routing target + chunk range.
  /// Override in subclasses where those fields are meaningless (e.g. Transaction).
  // 默认把本轮目标和块范围联结到同一条错误记录中。
  virtual std::string logContext() const {
    return fmt::format("routing target: {}, chunk range: {}", routingTarget, chunkRange());
  }

  // RPC 进入重试循环前只重置一次，后续轮次未发出的项可能仍保留上轮错误。
  virtual void resetResult() { result = initialResult(); };

  // 接收一次操作结果并统一错误码，使后续分类不依赖底层错误域。
  virtual void setResult(ResultType res) {
    // 先接管完整响应，转换状态时保留长度以外的元数据和部分进度。
    result = std::move(res);

    // 对有独立状态字段的响应只转换该字段。
    if constexpr (requires { result.statusCode; }) {
      // 即使删除中途失败，已删除数量也不会被状态转换清掉。
      result.statusCode = StatusCodeConversion::convertToStorageClientCode(std::move(result.statusCode));
    // 对读写结果只处理承载长度或错误的字段。
    } else if constexpr (requires { result.lengthInfo; }) {
      // 成功时保留实际字节数，失败时映射为存储客户端错误。
      result.lengthInfo = StatusCodeConversion::convertToStorageClientCode(std::move(result.lengthInfo));
    } else {
      // 直接包装成功值或错误的结果按整体转换。
      result = StatusCodeConversion::convertToStorageClientCode(std::move(result));
    }

    // 日志筛选使用转换后的错误码，与重试分类保持一致。
    const auto code = statusCode();
    // 跳过成功、缺块、对象已存在和快速重试错误，避免重复输出常见状态。
    XLOGF_IF(DBG3,
             code != StatusCode::kOK && code != StorageClientCode::kChunkNotFound &&
                 code != StorageClientCode::kBlobAlreadyExists && !hasFastRetryError(),
             "Operation {} with id {}, {}, status: {}{}",
             fmt::ptr(this),
             requestId,
             logContext(),
             status(),
             callerInfo.empty() ? std::string() : fmt::format(", caller: {}", callerInfo));
  }

  // 将本地校验或选路失败写入与远端响应相同的结果槽。
  virtual void setErrorCode(Status status) {
    // 编译期检查具体结果是否能直接从状态构造。
    if constexpr (requires { ResultType(status); }) {
      // 支持状态构造的响应自行填充其余默认字段。
      setResult(ResultType(status));
    } else {
      // 其他结果通过错误包装进入统一的状态转换流程。
      setResult(makeError(status));
    }
  }

  // 将固定错误分类和本操作的两项快速失败策略合并。
  virtual bool hasPermanentError() const {
    // 链不可用仅在调用方开启对应开关时额外算作永久错误。
    return isPermanentError(statusCode()) || (failFastIfChainUnavailable && chainUnavailable()) ||
           // 带宽受限也可独立选择直接交还上层。
           (failFastIfBandwidthThrottled && bandwidthThrottled());
  }
  // 供重试循环判断是否缩短本轮等待。
  virtual bool hasFastRetryError() const { return isFastRetryError(statusCode()); }
  // 决定是否把本次失败计入所选目标的冷却判断。
  virtual bool targetTempUnavailable() const { return isTemporarilyUnavailable(statusCode()); }
  // 区分整条链不可用与某个副本暂时不可达。
  virtual bool chainUnavailable() const { return statusCode() == StorageClientCode::kChainUnavailable; }
  // 识别带宽限流拒绝，供快速失败策略使用。
  virtual bool bandwidthThrottled() const { return statusCode() == StorageClientCode::kBandwidthThrottled; }
  // 同批其他操作导致的中止会将下一轮等待置零。
  virtual bool abortedByBatch() const { return statusCode() == StorageClientCode::kAbortedByBatch; }
  // 建连超时可触发一次退避参数放大。
  virtual bool connectTimeout() const { return statusCode() == StorageClientCode::kConnectTimeout; }

  // 选路成功后记录来自同一次选择的链版本、路由版本和目标。
  virtual void setRoutingTarget(const ChainVer &chainVer,
                                const flat::RoutingInfoVersion &routingInfoVer,
                                const SlimTargetInfo &targetInfo) {
    // 将本次链版本用于构造发往服务端的版本化键。
    routingTarget.chainVer = chainVer;
    // 保留选路快照版本供路由跟踪。
    routingTarget.routingInfoVer = routingInfoVer;
    // 复制目标信息，后续组批无需借用候选列表中的元素。
    routingTarget.targetInfo = targetInfo;
  }

  // 将通道申请交给批量分配器，新通道要等批次提交成功后才能使用。
  virtual void allocateChannel(UpdateChannelAllocator::Batch &chanBatch, bool reallocate) {
    // 已有通道默认连同序号一起复用，要求重分配时保留编号并立即换序号。
    if (reallocate || routingTarget.channel.id == ChannelId{0}) {
      // 按最多处理的块数预留连续序号，首次申请会暂存通道地址直至提交。
      chanBatch.allocate(routingTarget.channel, chunkRange().maxNumChunkIdsToProcess);
    }
  }

  // 将占用的通道交给批次归还，提交时才在池锁内放回可用编号。
  virtual void releaseChannel(UpdateChannelAllocator::Batch &chanBatch) {
    // 零号表示没有待还资源，避免重复归还同一编号。
    if (routingTarget.channel.id != ChannelId{0}) {
      XLOGF(DBG7, "Released {} of operation {} with {}", routingTarget.channel, fmt::ptr(this), requestId);
      // 批次保存待还编号并清空当前通道，提交时可先归还再分配。
      chanBatch.release(routingTarget.channel);
      routingTarget.channel.id = ChannelId{0};
    }
  }

  // 已暂存但尚未提交的新申请仍没有有效编号。
  virtual bool allocatedChannel() const { return routingTarget.channel.id != ChannelId{0}; }

  // 为不同结果包装方式提供统一的重置入口。
  static ResultType initialResult() {
    // 优先使用响应类型自己的默认状态。
    if constexpr (requires { ResultType{}; }) {
      // 读写和范围响应的默认字段会标明尚未初始化。
      return ResultType{};
    } else {
      // 无默认构造时显式写入未初始化错误，避免误报成功。
      return makeError(StorageClientCode::kNotInitialized);
    }
  }

 public:
  // 更新操作通常在构造时取号，RPC 批读则在组包时填入批次请求号。
  RequestId requestId;
  // 随操作保留本轮目标和更新通道，重试时可重新选路。
  RoutingTarget routingTarget;
  // PioV 把原请求下标编码在这里，合并片段时转回整数，空指针也可表示第零项。
  void *const userCtx;
  // 每项操作独立保存结果，批调用返回后仍需逐项检查。
  ResultType result = initialResult();
  // 只借用调用来源字符串，提供方需保证日志读取时内容仍有效。
  std::string_view callerInfo;  // upper-layer caller tag for debug logging
  // 默认允许链不可用时重试，开启后按永久错误分类。
  bool failFastIfChainUnavailable = false;
  // 默认允许带宽限流后重试，开启后交由永久错误策略决定。
  bool failFastIfBandwidthThrottled = false;

  /// When set, selectRoutingTargetForOps will route this op to the specified target
  /// instead of using the TargetSelectionStrategy. The target must be in servingTargets.
  // RPC 候选为空时报链不可用，有候选却找不到指定目标时报路由错误，均不改选其他副本。
  std::optional<TargetId> preferredTargetId;
};

// 范围操作以两个端点描述一段块号，查询、枚举和删除共用此表示。
template <typename ResultType>
class RangeOpBase : public OpBase<ResultType> {
 public:
  // 复制范围参数，构造结束后无需保持调用方的范围对象存活。
  RangeOpBase(const RequestId &requestId, const ChainId &chainId, const ChunkIdRange &range, void *const userCtx)
      : OpBase<ResultType>(requestId, chainId, userCtx),
        range(range) {}

  // 返回包含处理上限的范围副本，用于组包和预留更新序号。
  ChunkIdRange chunkRange() const override { return range; };

  // 需要检测批内块号冲突时只列出两个端点，不展开整个范围。
  std::vector<ChunkId> chunkIds() const override { return {range.begin, range.end}; }
  // 组批按两个端点计量，与服务端最终扫描到的块数无关。
  size_t numChunkIds() const override { return 2; }

 public:
  // 当前页的范围固定，续查时由调用方构造新的操作。
  const ChunkIdRange range;
};

// 单点操作只定位一块，读、写和截断共享相同的块号表示。
template <typename ResultType>
class PointOpBase : public OpBase<ResultType> {
 public:
  // 绑定目标块号和所在链，后续换副本不会更换逻辑块。
  PointOpBase(const RequestId &requestId, const ChainId &chainId, const ChunkId &chunkId, void *const userCtx)
      : OpBase<ResultType>(requestId, chainId, userCtx),
        chunkId(chunkId) {}

  // 相同端点和上限一用于描述单点操作，不按范围扫描的半开区间解释。
  ChunkIdRange chunkRange() const override { return {chunkId, chunkId, 1}; }

  // 批内冲突检测只需比较这一个块号。
  std::vector<ChunkId> chunkIds() const override { return {chunkId}; }
  // 单点操作占用一个块号额度。
  size_t numChunkIds() const override { return 1; }

 public:
  // 保存块号副本，生命周期不依赖上层拆分文件请求时使用的临时变量。
  const ChunkId chunkId;
};

// 约束通用发送和重试模板，只接受继承对应结果基类的操作。
template <typename T, typename R = typename T::typeOfResult>
concept OpType = std::is_base_of_v<OpBase<R>, T>;

/* Read/write IOs */

// 只能移动的注册缓冲区封装，本地子视图仍可共享同一份注册。
class IOBuffer : public folly::MoveOnly {
 public:
  // 返回可写起始地址，调用方按块片段选择实际读写位置。
  uint8_t *data() const { return const_cast<uint8_t *>(rdmabuf.ptr()); }

  // 给出当前视图的字节长度，供调用方划分数据区。
  size_t size() const { return rdmabuf.size(); }

  // contains 按当前起点加底层 capacity 检查末端，子视图的 size 可能更小。
  bool contains(const uint8_t *data, uint32_t len) const { return rdmabuf.contains(data, len); }

  // 从当前视图起点按字节截取共享注册的子视图，偏移与长度之和超过 size 时返回无效句柄。
  net::RDMABuf subrange(size_t offset, size_t length) const { return rdmabuf.subrange(offset, length); }

  // Convert a subrange to a remote buffer without creating an intermediate RDMABuf.
  // 直接生成远端访问描述，发送方仍需保持本地注册和用户内存有效。
  net::RDMARemoteBuf toRemoteBuf(size_t offset, size_t length) const { return rdmabuf.toRemoteBuf(offset, length); }

  // 保存传入句柄的共享引用，无需再次向设备注册。
  IOBuffer(hf3fs::net::RDMABuf rdmabuf)
      : rdmabuf(rdmabuf) {}

 private:
  // 底层句柄维持注册对象的引用计数，用户提供的原始内存仍归用户。
  const hf3fs::net::RDMABuf rdmabuf;

  // IOBase 借用此对象计算数据地址相对视图起点的偏移，提交期间不能移动或销毁该对象。
  friend class IOBase;
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;
  friend class EncodeIO;
  friend class ReconstructIO;
};

// 单块数据操作共用字节范围和结果，操作本身不接管用户指针。
class IOBase : public PointOpBase<IOResult>, folly::MoveOnly {
 protected:
  // 记录块内区间、容量及本地内存位置，具体读写类型再补充各自的限制。
  IOBase(RequestId requestId,
         ChainId chainId,
         const ChunkId &chunkId,
         uint32_t offset,
         uint32_t length,
         uint32_t chunkSize,
         uint8_t *data,
         IOBuffer *buffer,
         void *userCtx)
      // 将块身份和调用方上下文交给单点操作基类保存。
      : PointOpBase(requestId, chainId, chunkId, userCtx),
        offset(offset),
        length(length),
        chunkSize(chunkSize),
        data(data),
        buffer(buffer),
        // 初始尚未选择内联传输，RPC 组包时可按整批大小重新决定。
        inlineXmit(false) {}

 public:
  // 错误时按零字节统计，区分失败和成功的空读还需检查状态。
  uint32_t resultLen() const override { return result.lengthInfo ? *result.lengthInfo : 0; }
  // 组批使用请求长度估算负载，此时尚不知道实际返回多少字节。
  size_t dataLen() const override { return length; }
  // 返回用户数据区的尾后地址，供批内按地址排序后检查重叠。
  uint8_t *dataEnd() const override { return data + length; }
  // 长度结果有值即算处理了一块，即使实际字节数为零。
  uint32_t numProcessedChunks() const override { return bool(result.lengthInfo); }

  // 从用户数据起点截取本地注册视图，允许只取请求的前一部分。
  net::RDMABuf rdmabuf(std::optional<uint32_t> length = {}) const {
    // 未指定长度时覆盖整个请求区间，显式传零则保留零长度。
    auto len = length.value_or(this->length);
    // 缺少注册、超过请求长度或起点早于注册基址时返回无效视图。
    if (!buffer || len > this->length || data < buffer->rdmabuf.ptr()) return net::RDMABuf{};
    // 用地址差换算缓冲区内偏移，末端越界由底层子区间检查拒绝。
    return buffer->rdmabuf.subrange(data - buffer->rdmabuf.ptr(), len);
  }

  // 分别检查远端块内范围和本地注册内存范围。
  virtual bool validateDataRange() const {
    // 容量为零时跳过块边界检查，否则用 32 位无符号加法计算末端，调用方须避免回绕。
    if (this->chunkSize > 0 && this->offset + this->length > this->chunkSize) {
      XLOGF(ERR,
            "IO range is out of the chunk boundary: offset {}, length {}, chunk size {}",
            this->offset,
            this->length,
            this->chunkSize);
      // 越过块末尾时向批量校验返回失败。
      return {};
    }

    // 仅在注册句柄与数据地址同时存在时检查包含关系，空指针规则由派生类补充。
    if (this->buffer != nullptr && this->data != nullptr) {
      // 起点落在缓冲区内仍不够，完整请求长度都必须可访问。
      if (!this->buffer->contains(this->data, this->length)) {
        XLOGF(ERR,
              "User data does not fall in the range of IO buffer {} (address {}, size {}): data address {}, "
              "length {}",
              fmt::ptr(this->buffer),
              fmt::ptr(this->buffer->data()),
              this->buffer->size(),
              fmt::ptr(this->data),
              this->length);
        // 拒绝将注册范围之外的地址交给远端访问。
        return false;
      }
    }

    // 通过单项检查后，批处理仍可能因数据区重叠等原因拒绝请求。
    return true;
  }

 public:
  // 操作相对块首的字节偏移，与数据在注册内存中的地址偏移无关。
  const uint32_t offset;
  // 请求读写的字节数，短读时实际值见结果中的长度字段。
  const uint32_t length;
  // 块容量以字节计，普通读传零表示此处不掌握容量。
  const uint32_t chunkSize;
  // 借用的读目的地址或写源地址，异步操作完成前应保持有效。
  uint8_t *const data;
  // for batch read, if the user does not provide rdmabuf, the payload arrives inline
  // (result.allocatedBuf) and is copied into `data`; the blob client does the same,
  // staging EC-form reads through its DMA pool (see StorageClientBlobImpl::readImpl).
  // 可选的注册句柄指针，未提供时 RPC 批读通过应答携带数据。
  IOBuffer *const buffer;
  // 本次发送实际选择的内联模式，已注册的小批量数据也可能走内联。
  bool inlineXmit;

  // RPC 组批先把无注册句柄的项分到独立一组，有句柄的读写仍可按大小改走内联。
  bool inlineOnly() const { return buffer == nullptr; }

  // 这些友元可访问单块操作的受保护成员，读写和复制共用同一套区间表示。
  friend class ReadIO;
  friend class WriteIO;
  friend class CopyIO;
  friend class EncodeIO;
  friend class ReconstructIO;
  friend class GCIO;
};

// 约束需要数据长度和缓冲区接口的批处理模板。
template <typename T>
concept IOType = std::is_base_of_v<IOBase, T>;

/// Shared by a group of sibling reads of which the caller needs only `required` usable
/// successes (e.g. EC reads that decode from any k of the k+m fragments). Once satisfied,
/// the retry loop abandons the group's remaining failed reads (each keeps the error of
/// its last attempt) instead of retrying them. When expectedEtag is non-empty, only reads
/// returning that etag count as usable. Not owned by the IOs — must outlive the batchRead call.
// 同组读取共享可用成功数，达标只停止重试剩余失败项，不撤销已发出的读取。
struct ReadQuorum {
  // KV 缓存补读时以首轮已匹配的片数初始化计数，只对未决分片发起新读。
  ReadQuorum(uint32_t required, ETag expectedEtag = {}, uint32_t alreadySatisfied = 0)
      : required(required),
        // 保存期望标签副本，避免不同版本的成功读取混入同一计数。
        expectedEtag(std::move(expectedEtag)),
        // 初始计数可非零，本批只需补足缺少的成功数。
        satisfied(alreadySatisfied) {}

  // 重试循环先汇总本轮所有成功项，再决定哪些失败项仍需重发。
  void recordSuccess(const ETag &etag) {
    // 标签不符的成功读既不计数也不改成失败，调用方仍须按标签筛选解码输入。
    if (expectedEtag.empty() || etag == expectedEtag) satisfied.fetch_add(1, std::memory_order_relaxed);
  }

  // 达到或超过门槛即可停重试，多出的成功项不会使条件失效。
  bool isSatisfied() const { return satisfied.load(std::memory_order_relaxed) >= required; }

  // 调用方完成本组读取所需的最少可用结果数。
  const uint32_t required;
  // 空标签接受任意版本，非空标签只接受完全匹配的结果。
  const ETag expectedEtag;
  // 累计初始成功数与后续各轮新增的可用成功数。
  std::atomic<uint32_t> satisfied;
};

// 保存一次单块读取的目的区、读标志和可选的分组重试条件。
class ReadIO : public IOBase {
 private:
  // 读操作创建时无需更新请求号，也不要求调用方提供块容量。
  ReadIO(ChainId chainId,
         const ChunkId &chunkId,
         uint32_t offset,
         uint32_t length,
         uint8_t *data,
         IOBuffer *buffer,
         void *userCtx)
      // 以零占位，RPC 批读组包时会把同一消息的请求号写回各项。
      : IOBase(RequestId{0}, chainId, chunkId, offset, length, 0 /*chunkSize*/, data, buffer, userCtx) {}

 public:
  // 将内联应答复制到用户目的区，返回实际复制的字节数。
  uint32_t setData(const uint8_t *const buffer, uint32_t len) {
    // 载荷长度必须与应答报告的读取长度一致，避免把不完整数据交给上层。
    if (len != resultLen()) {
      XLOGF(DFATAL, "[BUG] Buffer size {} not equal to result size {}", len, resultLen());
      // 用内部错误覆盖原先的长度结果。
      setErrorCode(Status(StorageClientCode::kFoundBug));
      // 不一致时不写入任何用户数据。
      return 0;
    }

    // 没有目的地址时无法执行复制，正常内联路径会在调用前跳过此情形。
    if (this->data == nullptr) {
      XLOGF(DFATAL, "[BUG] Data buffer of {} is null", fmt::ptr(this));
      // 将误调用标为操作失败，防止上层仍按成功长度消费数据。
      setErrorCode(Status(StorageClientCode::kFoundBug));
      // 目的地址为空时立即结束，避免解引用空指针。
      return 0;
    }

    // 即使应答声称返回更多数据，复制也不超过原请求的字节数。
    uint32_t copyLen = std::min(len, this->length);
    // 从应答持有的临时载荷复制到调用方保留的目的区。
    std::memcpy(this->data, buffer, copyLen);
    // 返回复制量，原结果长度与复制上限分别保留各自语义。
    return copyLen;
  }

  // 对已经到达用户内存的读数据复算校验值。
  bool verifyChecksum(bool injectError = false) {
    // 仅对有目的地址且成功读到非空数据的项复算，短读不覆盖未填充的尾部。
    if (this->data && this->result.lengthInfo && *this->result.lengthInfo > 0) {
      // 沿用服务端应答指定的算法和实际返回长度。
      auto checksum = ChecksumInfo::create(this->result.checksum.type, this->data, *this->result.lengthInfo);
      // 校验不符或注入点强制失败时进入同一错误路径。
      if (FAULT_INJECTION_POINT(injectError, true, checksum != this->result.checksum)) {
        // 真实不一致才触发严重诊断，注入失败仍会写入错误结果。
        XLOGF_IF(DFATAL,
                 !injectError,
                 "Local checksum {} not equal to checksum {} generated by server, routing target: {}",
                 checksum,
                 this->result.checksum,
                 this->routingTarget);
        // 将已收到数据的操作改记为校验失败，调用方不能只凭缓冲区内容判断成功。
        this->setErrorCode(Status(StorageClientCode::kChecksumMismatch));
        // 通知检查方本次数据未通过校验。
        return false;
      }
    }
    // 数据一致或无需复算时返回真，原始读错误仍须从操作状态读取。
    return true;
  }

  // 在通用范围检查之前确定注册读是否有明确的写入位置。
  bool validateDataRange() const override {
    // 提供注册缓冲区却未指定数据起点时无法生成远端目的地址。
    if (this->buffer != nullptr && this->data == nullptr) {
      XLOGF(ERR, "IO buffer is {} but user data of the read {} is null", fmt::ptr(this->buffer), fmt::ptr(this->data));
      // 拒绝不完整的注册读描述。
      return false;
    }

    // RPC 读可同时省略两个指针，此时载荷留在 result.allocatedBuf，verifyChecksum 也会跳过复算。
    return IOBase::validateDataRange();
  }

  // 由客户端工厂调用私有构造函数创建读操作。
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;

 public:
  // 预留由父操作持有的子读容器，普通 RPC 批读直接处理传入的操作。
  std::vector<ReadIO> splittedIOs;
  // 单块访问时间等标志随读请求发送，拉取标志由传输层另行决定。
  ReadFlags readFlags{};
  // 借用的计数对象须活到批读结束，空指针表示本项独立决定重试。
  ReadQuorum *quorum = nullptr;  // optional sibling-read quorum, see ReadQuorum
};

// 单块写操作保存更新条件和发送前计算的本地校验值。
class WriteIO : public IOBase {
 private:
  // 普通写沿用默认更新标志与空标签，只绑定数据区和块容量。
  WriteIO(RequestId requestId,
          ChainId chainId,
          const ChunkId &chunkId,
          uint32_t offset,
          uint32_t length,
          uint32_t chunkSize,
          uint8_t *data,
          IOBuffer *buffer,
          void *userCtx)
      : IOBase(requestId, chainId, chunkId, offset, length, chunkSize, data, buffer, userCtx) {}

  // 条件写把旧标签约束和成功后希望设置的标签分别保存。
  WriteIO(RequestId requestId,
          ChainId chainId,
          const ChunkId &chunkId,
          uint32_t offset,
          uint32_t length,
          uint32_t chunkSize,
          uint8_t *data,
          IOBuffer *buffer,
          UpdateFlags flags,
          const ETag &expectedTag,
          const ETag &desiredTag,
          void *userCtx)
      : IOBase(requestId, chainId, chunkId, offset, length, chunkSize, data, buffer, userCtx),
        // 保存调用方选择的更新语义，供组装写请求时使用。
        flags(flags),
        // 复制比较依据，重试时仍按原条件检查。
        expectedTag(expectedTag),
        // 保存期望的新标签，构造操作不会立即修改远端状态。
        desiredTag(desiredTag) {}

 public:
  // 借用操作内部的校验值，调用方应在计算完成后读取。
  const ChecksumInfo &localChecksum() const { return checksum; }

  // 按客户端选定的算法计算本次写入区间的校验值。
  void computeChecksum(ChecksumType checksumType, bool injectError = false) {
    // 正常使用完整写入长度，注入路径改用至少一字节的半长区间。
    checksum = FAULT_INJECTION_POINT(injectError,
                                     ChecksumInfo::create(checksumType, data, std::max(length / 2, 1U)),
                                     ChecksumInfo::create(checksumType, data, length));
  }

  // 写数据必须有来源地址，即使最终使用内联传输也不能省略。
  bool validateDataRange() const override {
    // 空源地址无法提供请求载荷。
    if (this->data == nullptr) {
      XLOGF(ERR, "User data of the write is null");
      // 在计算校验或复制写数据之前拒绝该操作。
      return false;
    }

    // 继续检查块容量及可选注册区是否容纳完整写入。
    return IOBase::validateDataRange();
  }

#ifndef NDEBUG
  int testAction = 0;
#endif

 private:
  // 工厂负责为私有写构造函数提供请求号。
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;

 public:
  // 默认不附加更新标志，条件写可在构造时指定。
  const UpdateFlags flags{};
  // 非空时要求旧标签匹配，否则返回标签不匹配错误。
  const ETag expectedTag;
  // 非空时请求在写成功后设置该标签。
  const ETag desiredTag;
  // 缓存本次写入区间的校验值，与应答中的整块校验值区分。
  mutable ChecksumInfo checksum;
};

// 迁移复制把多个源片段按顺序拼接为一次目标块更新。
class CopyIO : public IOBase {
 private:
  // 计算目标数据长度，按请求的源片段长度计入可能需要补零的区域。
  static uint32_t getTotalLength(const std::vector<SourceChunk> sourceChunks) {
    // 空源列表对应零字节的累计长度。
    uint32_t totalLength = 0;
    // 每个源片段都贡献自身声明的长度，不根据源块实际大小缩短。
    for (auto &c : sourceChunks) {
      // 以字节累加，源块内偏移不计入目标长度。
      totalLength += c.length;
    }
    // RPC 批复制逐项拒绝总长为零或超过目标容量的请求，其余项仍可发送。
    return totalLength;
  }

  // 目标从块首开始写入，客户端只传源描述，无需提供本地数据缓冲区。
  CopyIO(RequestId requestId,
         ChainId chainId,
         const ChunkId &chunkId,
         uint32_t chunkSize,
         std::vector<SourceChunk> sourceChunks,
         void *userCtx)
      : IOBase(requestId,
               chainId,
               chunkId,
               0,
               // 在移走源列表之前计算拼接后的目标字节数。
               getTotalLength(sourceChunks),
               chunkSize,
               nullptr /* data */,
               nullptr /* buffer */,
               userCtx),
        // 接管源列表，使后续异步复制仍可读取每段的版本和区间。
        sourceChunks(std::move(sourceChunks)) {}

  // 客户端工厂为复制请求分配更新编号。
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;

 public:
  // 源片段顺序决定拼接顺序，版本约束用于发现枚举后发生的变化。
  std::vector<SourceChunk> sourceChunks;
};

/* Read/write options */

// 将调用级调试设置与随请求传递的故障注入参数分开管理。
class DebugOptions : public hf3fs::ConfigBase<DebugOptions> {
  // 请求服务端绕过磁盘读写，此时不能按真实数据核对校验值。
  CONFIG_HOT_UPDATED_ITEM(bypass_disk_io, false);
  // 请求跳过 RDMA 数据传输，校验开关也会随之关闭。
  CONFIG_HOT_UPDATED_ITEM(bypass_rdma_xmit, false);
  // 允许在服务端注入随机失败，只有调试构建会填入下方标志。
  CONFIG_HOT_UPDATED_ITEM(inject_random_server_error, false);
  // 控制客户端注入点是否模拟失败，例如读校验不一致。
  CONFIG_HOT_UPDATED_ITEM(inject_random_client_error, false);
  // 限定随机选取的故障触发点序号上界。
  CONFIG_HOT_UPDATED_ITEM(max_num_of_injection_points, 100);

 public:
  // 为请求生成一份注入设置，磁盘和传输旁路由其他特性位传递。
  DebugFlags toDebugFlags() const {
#ifndef NDEBUG
    // 调试构建将两端的注入开关和本次随机位置放入同一结构。
    return DebugFlags{
        // 服务端根据此位决定是否启用其注入路径。
        .injectRandomServerError = inject_random_server_error(),
        // 客户端在本地处理请求和响应时检查此位。
        .injectRandomClientError = inject_random_client_error(),
        // 随机区间右端不含上界，加一后可选中配置的最大序号。
        .numOfInjectPtsBeforeFail = (uint16_t)folly::Random::rand32(1, max_num_of_injection_points() + 1)};
#else
    // 发布构建返回默认标志，不从配置启用随机注入。
    return DebugFlags{};
#endif
  }
};

// 调用级数值为零时继承客户端设置，RPC 的失败阈值和冷却时长仍直接取客户端配置。
class RetryOptions : public hf3fs::ConfigBase<RetryOptions> {
  // 初始等待决定首轮请求超时，也作为快速重试的时间基准。
  CONFIG_HOT_UPDATED_ITEM(init_wait_time, Duration::zero());  // if set to zero, use the value from client config
  // 单轮额度逐轮翻倍，上限至少为初始额度，重试前只从扣除本轮耗时的余量中取等待时间。
  CONFIG_HOT_UPDATED_ITEM(max_wait_time, Duration::zero());   // if set to zero, use the value from client config
  // 总预算至少为单轮上限，余量不超过初始额度一半时停止，保留已有错误，仅给未初始化项补超时。
  CONFIG_HOT_UPDATED_ITEM(max_retry_time, Duration::zero());  // if set to zero, use the value from client config
  // 允许将永久错误重新排队，已取消请求仍会退出。
  CONFIG_HOT_UPDATED_ITEM(retry_permanent_error, false);
  // 同一目标在同一链版本下的连续失败计数达到阈值时开始冷却并清零计数。
  CONFIG_HOT_UPDATED_ITEM(max_failures_before_failover,
                          0U);  // max number of failed retries before switching to alternative targets;
                                // if set to zero, use the value from client config
  // 冷却时长以秒计，只有允许任选副本的策略才按此避让，固定链头写不据此换副本。
  CONFIG_HOT_UPDATED_ITEM(cooldown_secs_after_failure,
                          0U);  // duration in seconds to skip a target after it crosses the failure threshold;
                                // if set to zero, use the value from client config
  // 首次建连超时且倍率大于一时放大后续额度和总预算，已耗时间仍从原起点计算。
  CONFIG_HOT_UPDATED_ITEM(connect_timeout_multiplier,
                          0U);  // scale retry timeouts by this factor on connect timeout;
                                // if set to zero, use the value from client config

 public:
  /// Return a copy of `override` with zero fields filled from `*this`.
  // 在传入的选项副本上填充缺省项，保留客户端配置和原调用参数。
  RetryOptions mergeWith(RetryOptions override) const {
    // 初始等待未指定时沿用当前配置的首轮超时。
    if (override.init_wait_time() == Duration::zero()) override.set_init_wait_time(this->init_wait_time());
    // 未指定单轮上限时继承退避封顶值。
    if (override.max_wait_time() == Duration::zero()) override.set_max_wait_time(this->max_wait_time());
    // 总预算为零表示继承，不表示禁止重试。
    if (override.max_retry_time() == Duration::zero()) override.set_max_retry_time(this->max_retry_time());
    // 任一层允许重试永久错误就开启，调用级假值无法关闭全局真值。
    override.set_retry_permanent_error(this->retry_permanent_error() || override.retry_permanent_error());
    // 未指定切换阈值时继承客户端允许的失败次数。
    if (override.max_failures_before_failover() == 0)
      override.set_max_failures_before_failover(this->max_failures_before_failover());
    // 未指定冷却秒数时保留客户端的避让时长。
    if (override.cooldown_secs_after_failure() == 0)
      override.set_cooldown_secs_after_failure(this->cooldown_secs_after_failure());
    // 建连倍率为零时继承，显式设为一可避免放大。
    if (override.connect_timeout_multiplier() == 0)
      override.set_connect_timeout_multiplier(this->connect_timeout_multiplier());
    // 返回本次调用可直接交给重试循环的选项副本。
    return override;
  }
};

// 读请求可按调用选择副本、校验方式和访问时间更新策略。
class ReadOptions : public hf3fs::ConfigBase<ReadOptions> {
  // 控制读路径的磁盘与传输旁路及故障注入。
  CONFIG_OBJ(debug, DebugOptions);
  // 读失败后用此处的覆盖值与客户端退避配置合并。
  CONFIG_OBJ(retry, RetryOptions);
  // 普通批读默认负载均衡，查询类请求可使用不同的默认选路策略。
  CONFIG_OBJ(targetSelection, TargetSelectionOptions);
  // 发布构建默认不要求对读回的数据复算校验值。
  CONFIG_HOT_UPDATED_ITEM(enableChecksum, false);
  // 请求设置允许读未提交数据的特性位，具体可见性由服务端决定。
  CONFIG_HOT_UPDATED_ITEM(allowReadUncommitted, false);
  // 请求更新主访问时间，块引擎还会合并单块读标志。
  CONFIG_HOT_UPDATED_ITEM(updateAccessTsPrimary, false);
  // 独立请求更新次访问时间，不要求同时更新主时间。
  CONFIG_HOT_UPDATED_ITEM(updateAccessTsSecondary, false);

 public:
  // 决定读请求是否启用校验，实际算法由客户端配置选择。
  bool verifyChecksum() const {
#ifndef NDEBUG
    // 调试构建默认执行读校验，仍受下方旁路条件限制。
    bool enabled = true;
#else
    // 发布构建遵循本次读调用的校验选项。
    bool enabled = enableChecksum();
#endif

    // 磁盘或传输任一环节被跳过时，不再校验读回内容。
    return enabled && !debug().bypass_disk_io() && !debug().bypass_rdma_xmit();
  }
};

// 写选项控制更新的重试、校验和服务端去重语义。
class WriteOptions : public hf3fs::ConfigBase<WriteOptions> {
  // 写请求从这里取得旁路特性及调试注入参数。
  CONFIG_OBJ(debug, DebugOptions);
  // 更新操作按合并后的退避配置决定是否继续发送。
  CONFIG_OBJ(retry, RetryOptions);
  CONFIG_OBJ(targetSelection, TargetSelectionOptions);  // for test only
  // 发布构建默认对写入区间计算校验值。
  CONFIG_HOT_UPDATED_ITEM(enableChecksum, true);
  // A retry may execute the entire update request again when this is enabled.
  // 开启后服务端可跳过去重，重试可能再次执行整个更新。
  CONFIG_HOT_UPDATED_ITEM(skipDeduplication, false);

 public:
  // 决定组装写请求前是否计算源数据的校验值。
  bool verifyChecksum() const {
#ifndef NDEBUG
    // 调试构建默认启用写校验，便于发现传输前后的数据差异。
    bool enabled = true;
#else
    // 发布构建允许调用方关闭写校验。
    bool enabled = enableChecksum();
#endif

    // 只有磁盘和传输路径都参与时才保留校验要求。
    return enabled && !debug().bypass_disk_io() && !debug().bypass_rdma_xmit();
  }
};

// 将两类调用选项放入同一配置，供文件系统按读写方向选择。
class IoOptions : public ConfigBase<IoOptions> {
  // 批读使用独立的选路策略和校验开关。
  CONFIG_OBJ(read, ReadOptions);
  // 批写和截断等更新使用写侧的重试和去重设置。
  CONFIG_OBJ(write, WriteOptions);
};

/* queryLastChunk */

// 查询单链范围内的末块及统计信息，文件操作据此推算长度。
class QueryLastChunkOp : public RangeOpBase<QueryLastChunkResult>, folly::MoveOnly {
 private:
  // 查询不申请更新编号，范围上限决定本次最多统计多少块。
  QueryLastChunkOp(ChainId chainId, ChunkIdRange range, void *userCtx)
      : RangeOpBase(RequestId{}, chainId, range, userCtx) {}

 public:
  // 成功时按响应中的总块数统计，失败时不使用其余统计字段。
  uint32_t numProcessedChunks() const override { return result.statusCode ? result.totalNumChunks : 0; }

 public:
  // 工厂负责组装链号和查询范围。
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;
};

/* listChunks */
// 枚举操作支持按块号或按修改时间分页，结果保留本页块元数据。
class ListChunksOp : public RangeOpBase<ListChunksResult>, folly::MoveOnly {
 private:
  // 只传块号范围时不设置时间游标。
  ListChunksOp(ChainId chainId, ChunkIdRange range, void *userCtx)
      : RangeOpBase(RequestId{}, chainId, range, userCtx) {}

  // 按时间扫描时块号端点留空，仍借用范围字段传递页大小。
  ListChunksOp(ChainId chainId, TimestampRange range, uint32_t maxNumChunkIdsToProcess, void *userCtx)
      : RangeOpBase(RequestId{}, chainId, ChunkIdRange{{}, {}, maxNumChunkIdsToProcess}, userCtx),
        // 保存起止时间和同一时间戳下的续读块号。
        timestampRange(range) {}

  // 同时保留块号范围与时间条件，供需要两组参数的内部构造使用。
  ListChunksOp(ChainId chainId, ChunkIdRange chunkRange, TimestampRange timeRange, void *userCtx)
      : RangeOpBase(RequestId{}, chainId, chunkRange, userCtx),
        timestampRange(timeRange) {}

 public:
  // 只统计成功页实际返回的元数据条数。
  uint32_t numProcessedChunks() const override { return result.statusCode ? result.chunkMetaVec.size() : 0; }
  // 成功时借出本操作的结果容器，失败返回空指针以区别于成功的空页。
  const ChunkMetaVector *chunkMetaVec() { return result.statusCode ? &result.chunkMetaVec : nullptr; }

 public:
  // 有值时按修改时间扫描，RPC 校验会跳过普通块号端点检查。
  const std::optional<TimestampRange> timestampRange;
  // RPC 仅在时间页成功且 moreChunksInRange 为真时写入，复用操作前须注意 resetResult 不清除此游标。
  mutable std::optional<TimestampRange> nextTimestampRange;

 public:
  // 工厂可选择块号或时间两种分页入口。
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;
};

/* removeChunks */

// 范围删除逐块生效，遇到条件失败时此前已删除的块不会恢复。
class RemoveChunksOp : public RangeOpBase<RemoveChunksResult>, folly::MoveOnly {
 private:
  // 普通删除保留默认标志、空标签和零时间上限。
  RemoveChunksOp(RequestId requestId, ChainId chainId, ChunkIdRange range, void *userCtx)
      : RangeOpBase(requestId, chainId, range, userCtx) {}

  // 条件删除将同一组约束随范围一起交给后端。
  RemoveChunksOp(RequestId requestId,
                 ChainId chainId,
                 ChunkIdRange range,
                 UpdateFlags flags,
                 ETag expectedEtag,
                 uint64_t maxAccessTimestamp,
                 void *userCtx)
      : RangeOpBase(requestId, chainId, range, userCtx),
        // 保存更新标志，后端可据自身能力拒绝不支持的组合。
        flags(flags),
        // 接管期望标签，后续执行无需引用构造参数。
        expectedEtag(std::move(expectedEtag)),
        // 保存编码后的访问时间上限，交给块引擎逐分量比较。
        maxAccessTimestamp(maxAccessTimestamp) {}

 public:
  // A range remove is not atomic. Preserve the number removed before an error so callers can
  // observe partial progress.
  // 直接返回本次结果已删除的数量，即使状态为失败也保留部分进度。
  uint32_t numProcessedChunks() const override { return result.numChunksRemoved; }

  // The blob client rejects ops that set conditional guards or flags (kInvalidArg).
  // 默认无附加标志，Blob 后端拒绝携带更新标志的范围删除。
  UpdateFlags flags{};
  // 非空时要求待删块满足旧标签条件。
  ETag expectedEtag;
  // 高低各 32 位分别是主、次访问时间的 Unix 秒数上限，普通删除传全零关闭检查，否则任一超限即拒绝。
  uint64_t maxAccessTimestamp = 0;

 public:
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;
};

/* truncateChunks */

// 修改一个块的逻辑长度，结果通过长度字段报告实际值或错误。
class TruncateChunkOp : public PointOpBase<IOResult>, folly::MoveOnly {
 private:
  // 同时接收目标逻辑长度与块容量，避免将扩展目标误作分配规格。
  TruncateChunkOp(RequestId requestId,
                  ChainId chainId,
                  const ChunkId &chunkId,
                  uint32_t chunkLen,
                  uint32_t chunkSize,
                  bool onlyExtendChunk,
                  void *userCtx)
      : PointOpBase(requestId, chainId, chunkId, userCtx),
        // 记录截断或扩展后希望达到的字节数。
        chunkLen(chunkLen),
        // 创建缺失块或校验已有块规格时使用此容量。
        chunkSize(chunkSize),
        // 保留只扩展约束，防止缩短并发写入后已变长的块。
        onlyExtendChunk(onlyExtendChunk) {}

 public:
  // 成功返回长度就计为一块，包括无需扩展的情况。
  uint32_t numProcessedChunks() const override { return bool(result.lengthInfo); }

 public:
  // 目标逻辑长度以字节计，可以小于分配容量。
  const uint32_t chunkLen;
  // 已存在的块要求容量与创建时一致。
  const uint32_t chunkSize;
  // 为真时已有长度达到目标即保持原状，调用方应核对返回长度。
  bool onlyExtendChunk;
  // IOResult result; result.lengthInfo == chunkLen if the op succeeds

  // 工厂在构造截断操作前分配更新请求号。
  friend class StorageClient;
  friend class StorageClientImpl;
  friend class StorageClientBlobImpl;
  friend class StorageClientInMem;
};

/* Storage client */

// 统一后端选择、操作构造和异步提交，调用方持有操作并在等待结束后读取结果。
class StorageClient : public folly::MoveOnly {
 public:
  // 工厂按此类型选择具体实现，后端支持的扩展能力各有差异。
  enum class ImplementationType {
    // 通过管理路由和存储 RPC 访问远端目标。
    RPC,
    // 使用进程内存保存块数据。
    InMem,
    // 通过事务客户端组织链式副本与纠删码分片。
    Blob,
    // 在 RPC 实现上增加事务执行接口。
    Txn,
  };

  // 选择同一发送组内如何按块号数和数据字节数划分批次。
  enum class BatchPackingMode {
    // 尽量装满当前批，加入下一项会越限时再拆分。
    FillToLimit,
    // 根据剩余块号数和字节数估算平均批量，可在达到硬上限前拆分。
    Balanced,
  };

  // 请求上下文用方法标识区分统计维度，枚举值也用作指标数组下标。
  enum class MethodType {
    // 批读多个目的区，从零开始为各方法编号。
    batchRead = 0,
    // 一次调用提交多个块写入。
    batchWrite,
    // RPC 单读复用 batchRead，请求上下文也按批读计数。
    read,
    // RPC 单写复用 batchWrite，请求上下文也按批写计数。
    write,
    // 按链查询范围末块及长度统计。
    queryLastChunk,
    // 逐块删除指定范围中的数据。
    removeChunks,
    // 修改指定块的逻辑长度。
    truncateChunks,
    // 按存储节点查询空间信息。
    querySpaceInfo,
    // 向指定节点请求创建存储目标。
    createTarget,
    // 请求节点将目标置于离线状态。
    offlineTarget,
    // 请求节点移除已指定的存储目标。
    removeTarget,
    // 查询节点上存储目标的信息。
    queryTargets,
    // 分别向链上各目标查询同一块。
    queryChunk,
    // 读取指定副本上的块元数据。
    getAllChunkMetadata,
    // 按范围分页枚举块。
    listChunks,
    // 标识一次目标块复制。
    copy,
    // 批量提交迁移用的复制操作。
    batchCopy,
    // 批处理各自包含多项读取的操作。
    batchMultiRead,
    // 批处理各自包含多项更新的操作。
    batchMultiUpdate,
    // 批处理包含多个块号范围的枚举操作。
    batchMultiListChunks,
    // 标记一批事务的执行。
    batchTransaction,
    /** for blob client */
    // 对一批 Blob 发起纠删码编码。
    batchEncode,
    // 从可用分片重建目标分片。
    batchReconstruct,
    // 按回收信息批量清理数据。
    batchGC,
    // 请求中断正在进行的编码。
    batchInterruptEncode,
    // 枚举采用纠删码布局的对象。
    listECBlobs,
    // 枚举待处理的回收信息。
    listGCInfos,
    // 批量检查 Blob 状态。
    batchCheckBlobs,
    // 请求节点启用指定目标。
    enableTarget,
    // 将多条链上有序的块查询结果合并。
    mergeQueryChunks,
    /* enum sentinel */
    // 指标数组以此值作为方法总数，不能将它当成实际请求下标。
    METHOD_COUNT,
  };

  // 为客户端级重试提供非零默认值，调用级配置再按字段覆盖。
  class RetryConfig : public RetryOptions {
   public:
    // 初始化指数退避、目标冷却及首次建连超时的放大策略。
    RetryConfig() {
      // 首次请求默认使用十秒超时。
      set_init_wait_time(10_s);
      // 逐轮翻倍的等待时间默认封顶于三十秒。
      set_max_wait_time(30_s);
      // 从开始重试计时起默认总预算为六十秒。
      set_max_retry_time(60_s);
      // 同一链版本下目标连续失败达到三次时进入冷却。
      set_max_failures_before_failover(3);
      // 默认在十秒冷却窗口内优先避开失败目标。
      set_cooldown_secs_after_failure(10);
      // 默认倍率为一，建连超时不额外延长预算。
      set_connect_timeout_multiplier(1);
    }
  };

  // 将固定的组批和并发上限与可动态切换的调度选项放在一起。
  class OperationConcurrency : public hf3fs::ConfigBase<OperationConcurrency> {
    // 按操作报告的块号数量限制每批规模。
    CONFIG_ITEM(max_batch_size, 128U);
    // 按请求数据量限制批次大小，单位为字节。
    CONFIG_ITEM(max_batch_bytes, 64_MB);
    // 限制该类请求同时占用的全局许可数。
    CONFIG_ITEM(max_concurrent_requests, 32U);
    // 对发往同一服务节点的请求另设并发上限。
    CONFIG_ITEM(max_concurrent_requests_per_server, 8U);
    // 允许打乱请求调度顺序。
    CONFIG_HOT_UPDATED_ITEM(random_shuffle_requests, true);
    // 保留旧配置中的批次并行开关。
    CONFIG_HOT_UPDATED_ITEM(process_batches_in_parallel, true);  // legacy, kept for config compatibility
  };

  // 供流量控制按操作类型动态调整批次划分、并发许可和调度粒度。
  class HotLoadOperationConcurrency : public hf3fs::ConfigBase<HotLoadOperationConcurrency> {
    // FillToLimit fills to the caps; Balanced balances batches using total operation sizes.
    // 默认兼顾块号数量与字节负载，减少最后一批过小的情况。
    CONFIG_HOT_UPDATED_ITEM(batch_packing_mode, BatchPackingMode::Balanced);
    // 组批按块号计量，范围操作的两个端点也占额度。
    CONFIG_HOT_UPDATED_ITEM(max_batch_size, 128U);
    // 读写校验以此检查单项长度，组批还会累计各项字节数。
    CONFIG_HOT_UPDATED_ITEM(max_batch_bytes, 64_MB);
    // 该操作类型跨节点共享的在途请求许可上限。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_requests, 32U);
    // 同一服务节点另受此限制，避免全部许可集中在一台机器。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_requests_per_server, 8U);
    // 限制单次调用并发执行的批数，零表示不额外限制，普通写在每批内仍逐项发送，遇首错即停。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_batches_per_call, 0U);
    // 限制同时进入该类操作的用户调用数，零映射为不限额的许可数。
    CONFIG_HOT_UPDATED_ITEM(max_concurrent_user_calls, 0U);
    // RPC 只打乱分好的批次，保留批内顺序，结果仍写回原操作。
    CONFIG_HOT_UPDATED_ITEM(random_shuffle_requests, true);
    // 旧配置关闭并行时，下方计算会强制每次只执行一批。
    CONFIG_HOT_UPDATED_ITEM(process_batches_in_parallel, true);  // legacy, kept for config compatibility
    // Batches of one call start inline, one after another: each runs until its RPC is in flight
    // before the next starts. A call with more batches than this is split into slices of at most
    // this size; the caller starts the first slice and each other slice costs two executor
    // handoffs (start and rejoin). 0 = no limit (no slicing). Ignored when
    // max_concurrent_batches_per_call limits the call.
    // 不受调用内并发上限约束时按此大小分片派发，零表示不切片。
    CONFIG_HOT_UPDATED_ITEM(max_dispatch_slice_size, 0U);

   public:
    // Returns effective batch concurrency: respects legacy process_batches_in_parallel flag.
    // 将旧的串行开关与新的批次并发数合并为调度器使用的上限。
    size_t effectiveBatchConcurrency() const {
      // 允许并行时保留配置值及零的语义，否则固定为一。
      return process_batches_in_parallel() ? max_concurrent_batches_per_call() : 1;
    }
  };

  // 为不同请求类别分别配置并发预算，并检查更新通道编号是否够用。
  class TrafficControlConfig : public hf3fs::ConfigBase<TrafficControlConfig> {
    // 普通读和多项读使用读侧组批与并发设置。
    CONFIG_OBJ(read, HotLoadOperationConcurrency);
    // 数据写入和多项更新采用写侧限制。
    CONFIG_OBJ(write, HotLoadOperationConcurrency);
    // 末块查询、块枚举和跨链归并共用查询侧配置。
    CONFIG_OBJ(query, HotLoadOperationConcurrency);
    // 范围删除独立控制请求并发和每批规模。
    CONFIG_OBJ(remove, HotLoadOperationConcurrency);
    // 单块长度调整使用截断专用的组批额度。
    CONFIG_OBJ(truncate, HotLoadOperationConcurrency);
    // 迁移复制按拼接后的目标长度计入复制批次。
    CONFIG_OBJ(copy, HotLoadOperationConcurrency);
    // Merge compatible read and multiread batches while waiting for concurrency permits.
    // 普通读和组合读各自排队合并，纯内联批跳过节点与全局读许可，也不参与合并。
    CONFIG_HOT_UPDATED_ITEM(merge_pending_read_batches, false);
    // 开启后普通写每轮发送结束即归还剩余通道，关闭时可重试的失败项可沿用原通道和序号。
    CONFIG_HOT_UPDATED_ITEM(reallocate_channel, false);

   public:
    // 分别估算四类更新单独达到配置上限时所需的通道数。
    size_t maxConcurrentUpdates() const {
      // 取各类请求并发数与批大小乘积中的最大值，此处不累加不同类别。
      return std::max({write().max_concurrent_requests() * write().max_batch_size(),
                       remove().max_concurrent_requests() * remove().max_batch_size(),
                       truncate().max_concurrent_requests() * truncate().max_batch_size(),
                       copy().max_concurrent_requests() * copy().max_batch_size()});
    }

    // 在配置生效前检查单类更新的最大需求是否超出可分配的通道编号范围。
    Result<Void> overallValidate() const override {
      // 根据当前各项并发设置重新计算需求峰值。
      const auto maxConcurrentUpdates = this->maxConcurrentUpdates();
      // 需求等于通道总数仍允许通过。
      const bool validConfig = maxConcurrentUpdates <= UpdateChannelAllocator::kMaxNumChannels;

      // 任一类更新的估算需求越界时拒绝这组配置。
      if (!validConfig) {
        XLOGF(DFATAL,
              "Bad config: traffic_control.maxConcurrentUpdates {} > UpdateChannelAllocator::kMaxNumChannels {}",
              maxConcurrentUpdates,
              UpdateChannelAllocator::kMaxNumChannels);
        // 将通道容量不足报告为配置错误。
        return makeError(StorageClientCode::kBadConfig);
      }

      // 校验通过只说明配置未越界，实际申请仍可能因通道被占用而失败。
      return Void{};
    }
  };

  // 客户端持有此配置的引用，网络、重试、传输和 Blob 路径共用其设置。
  class Config : public hf3fs::ConfigBase<Config> {
   public:
    // 默认存储消息通道的连接与线程池配置。
    CONFIG_OBJ(net_client, hf3fs::net::Client::Config);
    // 单独启用更新通道时，更新消息使用这份网络配置。
    CONFIG_OBJ(net_client_for_updates, hf3fs::net::Client::Config);
    // 作为调用级零值的回填来源，也提供目标失败和冷却参数。
    CONFIG_OBJ(retry, RetryConfig);
    // 各操作从这里选择组批和并发控制策略。
    CONFIG_OBJ(traffic_control, TrafficControlConfig);
    // 未显式指定时工厂创建 RPC 客户端。
    CONFIG_ITEM(implementation_type, ImplementationType::RPC);
    // 校验启用后默认采用 CRC32C 计算数据校验值。
    CONFIG_ITEM(chunk_checksum_type, ChecksumType::CRC32C);
    // Keep the transport on timeout for RPCs without one-sided RDMA data access.
    // Disabling this does not affect CHECK_RDMA_BUFFER or RDMA pull exemptions.
    // 允许无单边 RDMA 数据访问的请求超时后保留连接，缓冲区安全检查另行判断。
    CONFIG_HOT_UPDATED_ITEM(keep_transport_on_non_rdma_timeout, true);
    // 开启时启动额外的网络客户端承载更新流量。
    CONFIG_ITEM(create_net_client_for_updates, false);
    // 首次取得路由后可通过空间查询预热存储节点连接。
    CONFIG_ITEM(warmup_connections_on_startup, false);
    // 允许将写前计算和读后复核调度到后台线程池。
    CONFIG_HOT_UPDATED_ITEM(offload_checksum_computation, false);
    // 默认检查批内读目的区是否重叠，避免多个响应写入同一内存。
    CONFIG_HOT_UPDATED_ITEM(check_overlapping_read_buffers, true);
    // RPC 默认允许写源区重叠，Blob 写另行检查重叠，不受此开关控制。
    CONFIG_HOT_UPDATED_ITEM(check_overlapping_write_buffers, false);
    // 整批请求字节数不超过非零阈值时，即使有注册区也可内联返回。
    CONFIG_HOT_UPDATED_ITEM(max_inline_read_bytes, Size{0});
    // 普通 RPC 写逐项比较字节数，组合更新按本次发送的总字节数比较，零不影响无注册区的内联写。
    CONFIG_HOT_UPDATED_ITEM(max_inline_write_bytes, Size{0});
    // 允许为非内联批读准备拉取票据，未完成的票据在返回前取消回收。
    CONFIG_HOT_UPDATED_ITEM(enable_batch_read_rdma_pull, false);
    // Confirm the sender RPC is pending before chunk updates, including inline writes and removes.
    // For RDMA writes, the check also validates the completed buffer copy. Requires upgraded servers.
    // 请求服务端更新前确认发送方仍在等待，RDMA 写还要确认缓冲区复制完成。
    CONFIG_HOT_UPDATED_ITEM(enable_write_rdma_buffer_check, false);
    // 旧版单项读取大小配置已废弃，当前批读校验使用流控中的批字节上限。
    CONFIG_HOT_UPDATED_ITEM(max_read_io_bytes, Size{0});  // deprecated
    // Run single-transaction batches on DirectExecutionContext: IOs dispatch inline instead
    // of going through the IO queue / collector coroutine. Hot-updatable kill switch.
    // 单事务批次可直接派发内部操作，省去进入队列再由收集协程取出的步骤。
    CONFIG_HOT_UPDATED_ITEM(direct_single_transaction, true);

    // blob client config
    // 标记旧缓冲区分配配置已废弃，当前 Blob 路径使用下方内存池。
    CONFIG_DEPRECATED(buffer_allocator);
    // 为 Blob 编解码和分片传输设置注册内存池的默认参数。
    CONFIG_OBJ(dma_pool, blob::DmaPoolAllocatorConfig, [](auto &config) {
      // 默认容量为 4 GiB，池的有效上限至少容纳一个注册块。
      config.set_cap_bytes(4_GB);
      // 默认注册块为 128 MiB，单次申请的各段总长不能超过一块。
      config.set_chunk_bytes(128_MB);
      // 空块数超过常驻量时，后台才会淘汰已空闲至少三十秒的最老一块。
      config.set_decay_time(30_s);
    });
    // 仅限制申请在 DMA 池中排队等候的时间，不含取得额度后的内存注册耗时。
    CONFIG_HOT_UPDATED_ITEM(dma_pool_alloc_timeout, 30_min);
    // 无法直接写入输出区的辅助读段默认可内联至 128 KiB，超过阈值才另找注册空间。
    CONFIG_HOT_UPDATED_ITEM(ec_inline_read_size, 128u << 10);
    CONFIG_HOT_UPDATED_ITEM(fault_injection_ec_read, false);  // only for debug
    // Verify reconstructed data against BlobMeta.checksum before writing the target
    // fragment (see verifyBlobChecksumForReconstruct). Hot-updatable kill switch.
    // 重建写回前按 Blob 元数据中的校验值复核恢复出的内容。
    CONFIG_HOT_UPDATED_ITEM(verify_blob_checksum_on_reconstruct, true);
    // 允许从块首写满容量的非排他写尝试直接编码，FailIfExists 必须先检查副本数据。
    CONFIG_HOT_UPDATED_ITEM(direct_write_ec, false);
    // 默认至少写入 8 MiB 才尝试直接编码，找不到链映射时仍回退到副本写。
    CONFIG_HOT_UPDATED_ITEM(direct_wirte_ec_threshould, 8ul << 20);
    // Skip the readCR probe before a direct EC write: optimistically assume no blob
    // meta / gc info exists (existing CR data is simply overwritten by the full-chunk
    // write) and let insert-only update semantics surface conflicts, then fall back to
    // a CR write (start-batch conflict) or the read-based transaction retry rounds.
    // Hot-updatable kill switch.
    // 乐观路径跳过预读，发生插入冲突时回退到链式副本写或事务重试。
    CONFIG_HOT_UPDATED_ITEM(direct_write_ec_optimistic, true);
    // New EC blobs persist the placement seed. Readers always honor the stored seed.
    // 新对象可打乱分片所在链并保存种子，已有对象按记录的种子读取。
    CONFIG_HOT_UPDATED_ITEM(shuffle_ec_chains, true);
    // When shuffle_ec_chains is on and the EC ratio has pre-searched rotation-equivalent
    // seeds (kRotationSeedTables, 3 to 12 chains), write one of those seeds so the
    // read side can rebuild the chain order with std::rotate instead of an mt19937_64.
    // The permutation is one of the cyclic shifts: per-chain marginal placement stays
    // uniform (each chain carries parity with the same probability as a full shuffle),
    // while the joint distribution is restricted to rotations. Disable to fall back to a
    // random safe seed. Hot-updatable kill switch.
    // 有对应种子表时可用循环移位还原链顺序，关闭后改用随机安全种子。
    CONFIG_HOT_UPDATED_ITEM(shuffle_ec_chains_rotation, true);
    // Number of blobs whose remove ops are coalesced into a single multiUpdate RPC by
    // removeChunks.  1 keeps the legacy one-blob-per-RPC behavior; larger values trade a
    // small risk of whole-batch retry for far fewer round trips when deleting files.
    // 每次合并删除的对象数至少为一，增大后一次失败可能需要整批重试。
    CONFIG_HOT_UPDATED_ITEM(remove_batch_size, 1u, [](auto v) { return v >= 1; });
    // Read fast path: serve batchRead without the transaction framework (one batchMultiRead
    // for CR data + blob meta, then one batchRead for EC fragments of blobs that need no
    // reconstruction). IOs the fast path cannot complete fall back to the transaction path.
    // Hot-updatable kill switch.
    // 优先批量读取副本和元数据，快速路径无法完成的项再交给事务执行。
    CONFIG_HOT_UPDATED_ITEM(read_fast_path, true);
    // Cap on the retry time of the fast-path batch calls so failures fall back to the
    // transaction path (which owns the full retry semantics) quickly. Zero keeps the
    // retry time from the client / caller options.
    // 限制快速路径批调用的重试时间，零表示沿用合并后的原有预算。
    CONFIG_HOT_UPDATED_ITEM(read_fast_path_max_retry_time, 30_s);
  };

 public:
  // 复制客户端身份并借用配置，调用方须让配置活到客户端停止使用它为止。
  StorageClient(const ClientId &clientId, const Config &config)
      : clientId_(clientId),
        config_(config) {}

  // 默认构造使用随机客户端标识和静态配置，实际启动仍由具体后端负责。
  StorageClient()
      : StorageClient(ClientId::random(), kDefaultConfig) {}

  // 支持经基类指针销毁，消息通道与路由监听由派生实现收尾。
  virtual ~StorageClient() = default;

  // 工厂返回已启动的共享实例或空指针，配置和管理客户端仍由外部持有。
  static std::shared_ptr<StorageClient> create(ClientId clientId,
                                               const Config &config,
                                               hf3fs::client::ICommonMgmtdClient &mgmtdClient,
                                               folly::Executor::KeepAlive<> executor);

  // Optionally offload a CPU-heavy function to a background executor.
  // If offload is true and getBgExecutor() returns a non-null executor,
  // the function is scheduled on that executor; otherwise it runs inline.
  // 可选地把计算移到后台，等待任务完成后才允许调用方继续使用计算结果。
  template <typename Func>
  CoTask<void> maybeOffloadToBgPool(bool offload, Func &&func) {
    // 未要求卸载时不查询执行器，后端也可返回空指针表示没有后台池。
    folly::Executor *exec = offload ? getBgExecutor() : nullptr;
    // 只有取得可用执行器时才切换执行位置。
    if (exec) {
      // 子协程按引用借用可调用对象，外层等待它执行完毕。
      co_await folly::coro::co_invoke([&func]() -> folly::coro::Task<void> {
        // 在所选后台线程上执行计算，捕获的数据须保持有效。
        func();
        co_return;
      // 将任务调度到前面取得的执行器并等待完成。
      }).scheduleOn(exec);
    } else {
      // 未启用或没有后台池时直接在当前执行上下文完成计算。
      func();
    }
  }

  // 借出与当前后端关联的管理客户端，供上层查询路由。
  virtual hf3fs::client::ICommonMgmtdClient &getMgmtdClient() = 0;

  // 无需启动资源的后端默认成功，RPC 实现还要启动消息服务并注册路由监听。
  virtual Result<Void> start(folly::Executor::KeepAlive<>) { return Void{}; }

  // If the user does not call `stop()', the client is stopped in destructor.
  // 基类没有待停资源，已启动的 RPC 实现会移除监听并等待消息服务停止。
  virtual void stop() {}

  /* Read `length' bytes from `offset' of the chunk.
     The memory pointed by `data' should be large enough to store the data, fall in the range of
     the registered `buffer' and does not overlap with other IOs in the same batch (can be disable by
     setting `check_overlapping_read_buffers').
   */
  // RPC 读可同时省略目的地址和注册句柄，Blob 读只有在长度为零、仅探测元数据时才可省略目的地址。
  virtual ReadIO createReadIO(ChainId chainId,
                              const ChunkId &chunkId,
                              uint32_t offset,
                              uint32_t length,
                              uint8_t *data,
                              IOBuffer *buffer,
                              void *userCtx = nullptr);

  /* Write `length' bytes of data at `offset' of the chunk.
     The memory pointed by `data' should be large enough to store the data, fall in the range of
     the registered `buffer' and does not overlap with other IOs in the same batch (can be disable by
     setting `check_overlapping_write_buffers').
     If option `chunk_checksum_type' is not none, a checksum will be calculated for the write buffer.
   */
  // 写项只借用源区，直到批写返回都应保持源字节不变，RPC 可内联未注册的数据，Blob 写要求注册。
  virtual WriteIO createWriteIO(ChainId chainId,
                                const ChunkId &chunkId,
                                uint32_t offset,
                                uint32_t length,
                                uint32_t chunkSize,
                                uint8_t *data,
                                IOBuffer *buffer,
                                void *userCtx = nullptr);

  /* If `expectedTag' is not empty and the etag of chunk being updated is different from `expectedTag', the write
   * fails and returns StorageClientCode::kChunkETagMismatch error.
   * If `desiredTag' is not empty and the the write succeeds, the etag of chunk being updated is set to `desiredTag'.
   */
  // RPC 条件写用 expectedTag 比较旧值、用 desiredTag 指定新值，Blob 写拒绝任一非空标签。
  virtual WriteIO createWriteIO(ChainId chainId,
                                const ChunkId &chunkId,
                                uint32_t offset,
                                uint32_t length,
                                uint32_t chunkSize,
                                uint8_t *data,
                                IOBuffer *buffer,
                                UpdateFlags flags,
                                const ETag &expectedTag,
                                const ETag &desiredTag,
                                void *userCtx = nullptr);

  /* Query the chunk with largest lexicographical id in range [chunkIdBegin, chunkIdEnd).
     `totalChunkLen' and `totalNumChunks' of chunks in the range are calculated and included in
     `QueryLastChunkResult'.
     If `moreChunksInRange' in `QueryLastChunkResult' is true, there exist more than
     `maxNumChunkIdsToProcess' chunks in range [chunkIdBegin, chunkIdEnd).
     For ordered IDs (first byte >= 0x80), only an empty range or the exact-point range
     [id, id.rangeEndForCurrentChunk()) is supported; other ranges return kInvalidArg.
  */
  // FileOperation 查文件末端时每链只取一块，统计总量时传 UINT32_MAX，RPC 逐项拒绝零上限。
  virtual QueryLastChunkOp createQueryOp(ChainId chainId,
                                         ChunkId chunkIdBegin,
                                         ChunkId chunkIdEnd,
                                         uint32_t maxNumChunkIdsToProcess = 1,
                                         void *userCtx = nullptr);

  /* Remove chunks in the range [chunkIdBegin, chunkIdEnd).
     Removal is performed one chunk at a time and is not atomic. If a guard fails for a chunk,
     processing stops and chunks already removed by this attempt are not restored. The failed
     result's `numChunksRemoved' and `numProcessedChunks()' report that partial progress.
     Note that the `numChunksRemoved' in `RemoveChunksResult' might be less or equal to
     the number of chunks actually removed by storage service if the request fails and is
     automatically retried until it succeeds.
     If `moreChunksInRange' in `RemoveChunksResult' is true, there exist more than
     `maxNumChunkIdsToProcess' chunks in range [chunkIdBegin, chunkIdEnd).
   */
  // 创建逐块删除请求，默认最多处理一块，重试后的返回计数可能小于实际删除量。
  virtual RemoveChunksOp createRemoveOp(ChainId chainId,
                                        ChunkId chunkIdBegin,
                                        ChunkId chunkIdEnd,
                                        uint32_t maxNumChunkIdsToProcess = 1,
                                        void *userCtx = nullptr);

  // 同时按旧标签和访问时间限制删除，空标签与零时间分别关闭对应检查。
  virtual RemoveChunksOp createRemoveOp(ChainId chainId,
                                        ChunkId chunkIdBegin,
                                        ChunkId chunkIdEnd,
                                        uint32_t maxNumChunkIdsToProcess,
                                        const ETag &expectedEtag,
                                        uint64_t maxAccessTimestamp,
                                        void *userCtx = nullptr);

  // 显式传递更新标志和删除条件，Blob 后端会拒绝非默认标志或条件。
  virtual RemoveChunksOp createRemoveOp(ChainId chainId,
                                        ChunkId chunkIdBegin,
                                        ChunkId chunkIdEnd,
                                        uint32_t maxNumChunkIdsToProcess,
                                        UpdateFlags flags,
                                        const ETag &expectedEtag,
                                        uint64_t maxAccessTimestamp,
                                        void *userCtx = nullptr);

  /* Truncate the chunk to `chunkLen' and create the chunk if it does not exist.
     `chunkSize' must equal to the size when the chunk was created if it already exists.
     A chunk of size `chunkSize' is created if does not exist.
     If `onlyExtendChunk' = true, extend the chunk if its length is less than `chunkLen';
     noop if its length is already greater or equal to `chunkLen'.
     The truncated/extended chunk size is returned as `lengthInfo' in the IO result;
     the user should check if the chunk size is expected.
  */
  // 第五参控制是否只扩展，第六参才是结果关联用的 userCtx，只扩展时返回长度可能大于 chunkLen。
  virtual TruncateChunkOp createTruncateOp(ChainId chainId,
                                           const ChunkId &chunkId,
                                           uint32_t chunkLen,
                                           uint32_t chunkSize,
                                           bool onlyExtendChunk = false,
                                           void *userCtx = nullptr);

  /* List chunks in the range [chunkIdBegin, chunkIdEnd), within one encoding region.
     IDs whose first byte is >= 0x80 use ascending unsigned-byte lexicographic order on the chunk engine.
     Lower IDs retain the legacy complemented-byte scan order (descending for IDs with no mutual prefixes).
     A range crossing the 0x80 boundary is invalid; a legacy range may end at the single-byte ID 0x80.
     If `moreChunksInRange' is true, advance the range with ChunkIdRange::advancePast(lastReturnedId):
     ordered scans set begin to lastReturnedId + '\0', and legacy scans set end to lastReturnedId.
     Legacy continuation requires IDs with no mutual prefixes.
   */
  // 在同一编码区间内列块，续页按末项调用范围推进方法以适配两种扫描方向。
  virtual ListChunksOp createListChunksOp(ChainId chainId,
                                          ChunkId chunkIdBegin,
                                          ChunkId chunkIdEnd,
                                          uint32_t maxNumChunkIdsToProcess,
                                          void *userCtx = nullptr);

  /* List CR chunks whose modification time is in the range [range.timestampBegin, range.timestampEnd).
    If lastChunkId is not empty, list chunks will start from
  results **greater than** (timestampRange.begin, lastChunkId).
     The order of list chunks is from oldest to newest. If `moreChunksInRange' in `ListChunksResult' is true, there
     exist more than `maxNumChunkIdsToProcess' chunks whose modification time is in the range [timestampBegin,
     timestampEnd). Caller need to update range to op->nextTimestampRange and list again.
   */
  // 按修改时间从旧到新枚举链式副本块，续页使用返回的时间与块号组合游标。
  virtual ListChunksOp createListCRChunksByTimestampOp(ChainId chainId,
                                                       TimestampRange range,
                                                       uint32_t maxNumChunkIdsToProcess,
                                                       void *userCtx = nullptr);

  /*
    Read data from source chunks and write to target chunk, used by file migration service.
    Caller needs to specify chunk version to be read. The chunk version should be the version obtained
    from listChunks. For chunks that are expected not to exist, chunk version should be set to 0. If the chunk
    version read does not match the expected version, return a ChunkVersionChanged error.
    Data from source chunks will be concatenated. If a chunk doesn't exist or is shorter than requested, fill
    corresponding area with zeros.
   */
  // 按源片段顺序拼接并补零，源版本与枚举值不符时报告版本变化。
  virtual CopyIO createCopyIO(ChainId chainId,
                              ChunkId chunkId,
                              uint32_t chunkSize,
                              std::vector<SourceChunk> sourceChunks,
                              void *userCtx = nullptr);

  // delete the returned IOBuffer object to deregister the buffer
  // 注册已有用户内存，传输与本地注册视图使用完毕前调用方须保留原内存。
  virtual Result<IOBuffer> registerIOBuffer(uint8_t *buf, size_t len);

  // RPC 批读返回成功仍须逐项检查结果，可选的 failedIOs 追加失败项指针，使用期间须保持原数组地址有效。
  virtual CoTryTask<void> batchRead(std::span<ReadIO> readIOs,
                                    const flat::UserInfo &userInfo,
                                    const ReadOptions &options = ReadOptions(),
                                    std::vector<ReadIO *> *failedIOs = nullptr) = 0;

  // RPC 批写即使因一项范围非法而整批未发送也可返回成功，此时每项的 lengthInfo 都是 kInvalidArg。
  virtual CoTryTask<void> batchWrite(std::span<WriteIO> writeIOs,
                                     const flat::UserInfo &userInfo,
                                     const WriteOptions &options = WriteOptions(),
                                     std::vector<WriteIO *> *failedIOs = nullptr) = 0;

  // 单项读复用批读路径，等待结束后从传入操作读取长度和数据。
  virtual CoTryTask<void> read(ReadIO &readIO,
                               const flat::UserInfo &userInfo,
                               const ReadOptions &options = ReadOptions()) = 0;

  // RPC 单写以单元素视图调用 batchWrite，调用方仍须检查 writeIO.result.lengthInfo。
  virtual CoTryTask<void> write(WriteIO &writeIO,
                                const flat::UserInfo &userInfo,
                                const WriteOptions &options = WriteOptions()) = 0;

  // the following interfaces are assumed to be used at server-side (e.g. in meta service)

  // RPC 只重试通过范围校验的项，FileOperation 汇总时跳过缺块链，其他逐项错误会中止汇总。
  virtual CoTryTask<void> queryLastChunk(std::span<QueryLastChunkOp> ops,
                                         const flat::UserInfo &userInfo,
                                         const ReadOptions &options = ReadOptions(),
                                         std::vector<QueryLastChunkOp *> *failedOps = nullptr) = 0;

  // 逐范围执行删除，即使某项失败也应查看已删除数量，成功时再判断是否还有剩余块。
  virtual CoTryTask<void> removeChunks(std::span<RemoveChunksOp> ops,
                                       const flat::UserInfo &userInfo,
                                       const WriteOptions &options = WriteOptions(),
                                       std::vector<RemoveChunksOp *> *failedOps = nullptr) = 0;

  // 批量调整块长，文件截断路径还会检查末块操作自身的长度结果。
  virtual CoTryTask<void> truncateChunks(std::span<TruncateChunkOp> ops,
                                         const flat::UserInfo &userInfo,
                                         const WriteOptions &options = WriteOptions(),
                                         std::vector<TruncateChunkOp *> *failedOps = nullptr) = 0;

  // 每项返回一页块元数据，是否继续扫描由该项的剩余标志决定。
  virtual CoTryTask<void> listChunks(std::span<ListChunksOp> ops,
                                     const flat::UserInfo &userInfo,
                                     const ReadOptions &options = ReadOptions(),
                                     std::vector<ListChunksOp *> *failedOps = nullptr) = 0;

  // Merge ordered [begin, end) ranges over distinct chains with one global limit.
  // Equal IDs are retained in input-chain order. There is no cross-chain snapshot or
  // pagination cursor: resuming at lastId + '\0' requires globally unique chunk IDs.
  // RPC 要求链号互异且两端均为有序块号，重试后仍有失败则返回首个失败状态，否则按全局条数上限归并。
  virtual CoTryTask<MergeQueryChunksRsp> mergeQueryChunks(std::span<const ChainId> chainIds,
                                                          const ChunkIdRange &range,
                                                          const flat::UserInfo &userInfo,
                                                          const ReadOptions &options = ReadOptions());

  // RPC 把源版本变化记在对应复制项上，CopyTask 等批调用返回后重新列举目标块，核对块数和累计校验值。
  virtual CoTryTask<void> batchCopy(std::span<CopyIO> copyIOs,
                                    const flat::UserInfo &userInfo,
                                    const WriteOptions &options = WriteOptions(),
                                    std::vector<CopyIO *> *failedIOs = nullptr) = 0;

  // 按节点查询容量信息，RPC 启动预热也使用这个入口建立连接。
  virtual CoTryTask<SpaceInfoRsp> querySpaceInfo(NodeId nodeId) = 0;

  // 将创建目标请求发往指定存储节点，节点路由失败会提前返回错误。
  virtual CoTryTask<CreateTargetRsp> createTarget(NodeId nodeId, const CreateTargetReq &req) = 0;

  // 请求指定节点将目标离线，后续移除使用独立接口。
  virtual CoTryTask<OfflineTargetRsp> offlineTarget(NodeId nodeId, const OfflineTargetReq &req) = 0;

  // 将移除目标请求提交给所属节点，区别于按块号范围删除数据。
  virtual CoTryTask<RemoveTargetRsp> removeTarget(NodeId nodeId, const RemoveTargetReq &req) = 0;

  // 向指定节点查询目标信息，响应范围由查询请求限定。
  virtual CoTryTask<QueryTargetsRsp> queryTargets(NodeId nodeId, const QueryTargetsReq &req) = 0;

  // 向目标所在节点发送启用请求，实际状态变更由节点执行。
  virtual CoTryTask<EnableTargetRsp> enableTarget(NodeId nodeId, const EnableTargetReq &req) = 0;

  // RPC 实现按链成员顺序返回各副本的独立结果，整条链无法解析时外层直接失败。
  virtual CoTryTask<std::vector<Result<QueryChunkRsp>>> queryChunk(const QueryChunkReq &req) = 0;

  // A zero batch size requests the full target and ignores begin. For pagination, start with an empty ID.
  // On success, nextBegin receives the first unreturned ID or nullopt at EOF. Pass it back to the same target.
  // An older server may return the entire target in the first response, exceeding the requested batch size.
  // 固定目标读取元数据，页大小为零取全量，分页成功后用首个未返回块号续读，空游标表示结束。
  virtual CoTryTask<ChunkMetaVector> getAllChunkMetadata(const ChainId &chainId,
                                                         const TargetId &targetId,
                                                         ChunkId begin = {},
                                                         uint32_t batchSize = 0,
                                                         std::optional<ChunkId> *nextBegin = nullptr) = 0;

 protected:
  // Override to provide a background executor for offloading CPU-heavy work (e.g. checksum).
  // Default returns nullptr — always runs inline.
  // 基类返回空指针使计算留在当前线程，RPC 后端从消息线程池借用后台执行器。
  virtual folly::Executor *getBgExecutor() { return nullptr; }

  // 供默认构造使用的静态配置，生命周期覆盖引用它的实例。
  static const Config kDefaultConfig;
  // 客户端身份同时用于消息标签和 RPC 路由监听名称。
  const ClientId clientId_;
  // 借用外部配置以读取动态更新，客户端不负责延长配置对象的生命周期。
  const Config &config_;
  // 实例内并发取号从一开始，零可用作读操作尚未组包的占位值。
  std::atomic_uint64_t nextRequestId_ = 1;
};

}  // namespace hf3fs::storage::client

FMT_BEGIN_NAMESPACE

// 为操作错误和通道泄漏诊断提供统一的路由格式。
template <>
struct formatter<hf3fs::storage::client::RoutingTarget> : formatter<std::string_view> {
  // 将路由快照和更新通道信息写入调用方提供的格式化上下文。
  template <typename FormatContext>
  auto format(const hf3fs::storage::client::RoutingTarget &routingTarget, FormatContext &ctx) const {
    // 依次输出链及版本、路由版本、目标及节点和通道号及序号，便于关联同一次尝试。
    return fmt::format_to(ctx.out(),
                          "{}@{}@{}:{}@{}:{}#{}",
                          routingTarget.chainId,
                          routingTarget.chainVer,
                          routingTarget.routingInfoVer,
                          routingTarget.targetInfo.targetId,
                          routingTarget.targetInfo.nodeId,
                          routingTarget.channel.id,
                          routingTarget.channel.seqnum);
  }
};

FMT_END_NAMESPACE
