#pragma once

#include <algorithm>
#include <atomic>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/hash/Hash.h>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "ClientRequestContext.h"
#include "PendingReadQueue.h"
#include "StorageClient.h"
#include "StorageMessenger.h"
#include "UpdateChannelAllocator.h"
#include "common/logging/LogHelper.h"
#include "common/net/Allocator.h"
#include "common/net/Client.h"
#include "common/utils/Address.h"
#include "common/utils/Coroutine.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCodeConversion.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client {

// 请求上下文跟随一次用户调用，跨轮保存重试次数、超时和调试选项。
class ClientRequestContext;

// 把同链的多项读或更新当作一个选路和重试单元，子项仍分别保存结果。
template <IOType IO>
class MultiIO : public OpBase<IOResult> {
 public:
  // 构造时直接读取首项，调用方须提供非空且在整个异步调用期间有效的数组。
  MultiIO(const RequestId &requestId, std::span<IO> ios, bool failFastIfChainUnavailable, void *const userCtx)
      // 父项用自己的请求号和用户上下文，链号沿用第一项。
      : OpBase(requestId, ios.front().routingTarget.chainId, userCtx),
        // 只复制视图，后续写回直接落到调用方的操作对象。
        ios(ios) {
    // 整组遇到链不可用时是否快速失败由创建者指定。
    this->failFastIfChainUnavailable = failFastIfChainUnavailable;
    // 任一子项要求限流时快速失败，父项就把带宽限流纳入永久错误判定。
    this->failFastIfBandwidthThrottled =
        std::any_of(ios.begin(), ios.end(), [](const auto &io) { return io.failFastIfBandwidthThrottled; });
#ifndef NDEBUG
    // 调试构建逐项核对链号，混链会让共用的路由指向错误副本。
    for (const auto &io : ios) {
      // 发现与首项不同的链立即报告致命错误，发布构建依赖调用方保证同链。
      XLOGF_IF(FATAL,
               io.chainId() != ios.front().chainId(),
               "Current chain id {} not equal to first chain id {}, stack trace: {}",
               io.chainId(),
               ios[0].chainId(),
               folly::symbolizer::getStackTraceStr());
    }
#endif
  }

  // 用首尾块号描述本组，既不排序也不计算所有块号的最小值和最大值。
  ChunkIdRange chunkRange() const override {
    return ChunkIdRange{.begin = ios.front().chunkId,
                        .end = ios.back().chunkId,
                        // 处理数量按子项数填写，首尾之间可能有未请求的块。
                        .maxNumChunkIdsToProcess = static_cast<uint32_t>(ios.size())};
  };

  // 组合更新分批时用这些块号检查组间冲突，不能只比较首尾块号。
  std::vector<ChunkId> chunkIds() const override {
    std::vector<ChunkId> chunkIds;
    // 按输入顺序追加每个块号，保留重复项。
    for (const auto &io : ios) chunkIds.push_back(io.chunkId);
    return chunkIds;
  }
  // 直接按视图长度计数，避免为统计构造块号数组。
  size_t numChunkIds() const override { return ios.size(); }

  // 汇总子项当前可用的结果字节数，即使父项失败也由各项结果决定。
  uint32_t resultLen() const override {
    // 从零累计，未取得有效长度的子项贡献零。
    uint32_t len = 0;
    // 逐项取实际完成长度，短读按返回字节数计算。
    for (const auto &io : ios) len += io.resultLen();
    return len;
  }

  // 计算组批要计入的请求字节数，读锁比较数据也由子项自行计量。
  size_t dataLen() const override {
    size_t len = 0;
    // 逐项调用各自的数据长度规则，避免把请求量与完成量混用。
    for (const auto &io : ios) len += io.dataLen();
    return len;
  }

  // 各子项缓冲区可以分散，整组没有统一的末尾地址。
  uint8_t *dataEnd() const override { return nullptr; }

  // 所有子项都没有关联的 IOBuffer 时，整组只能内联传输。
  bool inlineOnly() const {
    // 遇到第一个带缓冲区的子项即可否定这一条件。
    return std::all_of(ios.begin(), ios.end(), [](const IO &io) { return io.inlineOnly(); });
  }

  // 即使部分子项失败也返回组内项数，不能据此判断成功块数。
  uint32_t numProcessedChunks() const override { return ios.size(); };

  // 整组收到统一结果时，同时覆盖子项和父项，适用于尚无逐项响应的失败。
  void setResult(IOResult res) override {
    // 为每个子项复制结果，由各自的设置函数转换状态码。
    for (auto &io : ios) io.setResult(res);
    // 最后移交剩余结果给父项，避免提前移动使子项拿到空内容。
    OpBase::setResult(std::move(res));
  }

  // 将子项结果归并为供重试循环判断的父项状态，allowPartialSuccess 只影响日志级别。
  void updateStatus(bool allowPartialSuccess) {
    // 暂存失败项的地址，稍后从中选择能代表整组的错误。
    std::vector<const IO *> failedIOs;
    // 仅在全部成功时把累计长度作为父项结果。
    uint32_t totalLen = 0;

    // 扫描完整组以区分纯缺块、其他失败和全部成功。
    for (const auto &io : ios) {
      // 失败项参与错误选择，不能把它的请求长度计入成功字节。
      if (io.failure()) {
        // 保存原对象地址以便读取块号和具体错误。
        failedIOs.push_back(&io);
      } else {
        // 成功项按返回长度累加，允许实际读到的字节少于请求量。
        totalLen += io.resultLen();
      }
    }

    // 没有失败时直接用总字节数标记整组成功。
    if (failedIOs.empty()) {
      // 只改父项长度，保留每个子项自己的长度和校验信息。
      result.lengthInfo = totalLen;
      // 全部成功无需再选错误或改写子项。
      return;
    }

    // Default to the first failed IO; prefer one with a permanent error.
    // 没有优先级更高的错误时，按输入顺序采用首个失败。
    const IO *failed = failedIOs.front();
    // 从前向后寻找应当终止常规重试的代表错误。
    for (const auto *io : failedIOs) {
      // 除子项自身的永久错误外，还要考虑父项要求链不可用时快速失败。
      if (io->hasPermanentError() || (failFastIfChainUnavailable && io->chainUnavailable())) {
        // 用命中的子项提供父项错误码和块号。
        failed = io;
        // 后续失败不再替换代表错误，外层还会按父项的快速失败标志和重试选项判断是否重发。
        break;
      }
    }

    // 借用失败项的状态，后续仅改写原先成功的子项。
    const auto &errorStatus = failed->status();
    // 显式调用基类以免广播覆盖各失败项的原始原因。
    OpBase::setResult(makeError(Status(
        errorStatus.code(),
        fmt::format("Found a failed IO {} in the multi IO, error: '{}'", failed->chunkId, errorStatus.message()))));

    // 检查所有失败是否都属于缺块，仅看代表错误可能漏掉其他故障。
    bool onlyChunkNotFoundError = std::all_of(failedIOs.begin(), failedIOs.end(), [](const IO *io) {
      // 任一失败码不同就不能保留部分成功结果。
      return io->statusCode() == StorageClientCode::kChunkNotFound;
    });

    // 若失败项全是缺块，父项仍报缺块，其他子项保留成功结果，后续若重试则整组重发。
    if (onlyChunkNotFoundError) {
      return;
    }

    // 混有其他错误时再次遍历整组，让成功项也体现本组失败。
    for (auto &io : ios) {
      // 已失败的子项保留各自的错误，避免丢失具体原因。
      if (io.success()) {
        // 把代表错误写到原成功项并注明牵连它的块，这一步不会撤销服务端修改。
        io.setErrorCode(Status(errorStatus.code(),
                               fmt::format("This IO {} succeeded but another IO {} failed, error: '{}'",
                                           io.chunkId,
                                           failed->chunkId,
                                           errorStatus.message())));
        // 多读允许部分成功时记警告，多更新不允许时按调试致命级别报告。
        WARNLOGF_IF(DFATAL,
                    allowPartialSuccess,
                    "{} is not atomic, succeeded IO: {}, failed IO: {}, routing target: {}",
                    nameof::nameof_short_type<IO>(),
                    io.chunkId,
                    failed->chunkId,
                    routingTarget);
      }
    }
  }

  // 一次选路同时确定整组及所有载荷的链版本、路由版本和目标。
  void setRoutingTarget(const ChainVer &chainVer,
                        const flat::RoutingInfoVersion &routingInfoVer,
                        const SlimTargetInfo &targetInfo) override {
    // 先更新父项，后续按它的节点分批并核对路由是否过期。
    OpBase::setRoutingTarget(chainVer, routingInfoVer, targetInfo);
    // 遍历借入的子项，把同一次选路结果写到实际发送对象。
    for (auto &io : ios) {
      // 覆盖上一轮的目标和版本，避免重试沿用旧副本。
      io.setRoutingTarget(chainVer, routingInfoVer, targetInfo);
    }
  }

  // 将各子项的更新通道申请登记在同一个批次中，提交时才分配编号。
  void allocateChannel(UpdateChannelAllocator::Batch &chanBatch, bool reallocate) override {
    // 逐项传递重分配策略，未要求重分配时已有通道可复用。
    for (auto &io : ios) io.allocateChannel(chanBatch, reallocate);
  }

  // 汇集组内仍占用的通道，交给分配器批量回收。
  void releaseChannel(UpdateChannelAllocator::Batch &chanBatch) override {
    // 子项立即清空通道号，编号在批次提交或析构时回到共享池。
    for (auto &io : ios) io.releaseChannel(chanBatch);
  }

  // 判断本组是否还有任一子项占用更新通道。
  bool allocatedChannel() const override {
    // 逐个检查子项，父项的通道号无法代表整组。
    for (auto &io : ios)
      // 零号表示未分配，遇到非零号即可提前返回。
      if (io.routingTarget.channel.id != ChannelId{0}) return true;
    // 遍历结束仍未命中，说明整组没有待归还的通道。
    return false;
  }

  // 客户端可直接访问聚合对象，分批发送时展开其借用的子项。
  friend class StorageClientImpl;

 public:
  // 视图借用连续的操作对象，等待和重试期间底层数组不得销毁或搬迁。
  std::span<IO> ios;
};

// 用同一种操作对象承载写入、删除、调整长度和读锁，便于一起构造更新请求。
class UpdateOp : public IOBase {
 protected:
  // 由派生操作或客户端工厂组合更新类型、条件和可选数据。
  UpdateOp(RequestId requestId,
           ChainId chainId,
           const ChunkId &chunkId,
           uint32_t offset,
           uint32_t length,
           uint32_t chunkSize,
           uint8_t *data,
           IOBuffer *buffer,
           UpdateType updateType,
           UpdateFlags flags,
           const ETag &expectedTag,
           const ETag &desiredTag,
           const std::optional<ChecksumInfo> checksum,
           uint64_t maxAccessTimestamp,
           const AccessTimestamp &accessTimestamp,
           void *userCtx)
      // 基类保存块内字节范围及借用的数据指针，普通写入须保持数据有效。
      : IOBase(requestId, chainId, chunkId, offset, length, chunkSize, data, buffer, userCtx),
        updateType(updateType),
        flags(flags),
        expectedTag(expectedTag),
        desiredTag(desiredTag),
        // 未提供校验信息时使用默认值，发送前可按配置为写入计算校验。
        checksum(checksum.value_or(ChecksumInfo{})),
        maxAccessTimestamp(maxAccessTimestamp),
        accessTimestamp(accessTimestamp) {}

 public:
  // 组批按此值计字节，截断和扩展也计入目标块长，实际不传输这段数据。
  size_t dataLen() const override {
    // 读锁的长度字段为零，比较字节单独计量，其余操作沿用基类长度。
    return updateType == UpdateType::READ_LOCK ? expectedInlineData_.size() : IOBase::dataLen();
  }

  // 读锁没有用户数据区，不能拿比较字节参与用户缓冲区的地址检查。
  uint8_t *dataEnd() const override { return updateType == UpdateType::READ_LOCK ? nullptr : IOBase::dataEnd(); }

  // 返回只读视图，使用者须在操作持有的比较数据失效前完成读取。
  std::span<const uint8_t> expectedInlineData() const { return expectedInlineData_; }

  // 检查更新类型与数据指针的组合是否合法，再检查实际写入区间。
  bool validateDataRange() const override {
    // 只有写入从外部数据区取值，读锁的比较内容由对象内部保存。
    if (updateType != UpdateType::WRITE) {
      // 非写操作只要携带任一外部指针就拒绝。
      if (this->data != nullptr || this->buffer != nullptr) {
        XLOGF(ERR, "Operation {} should have null data/buffer pointer", magic_enum::enum_name(updateType));
        // 外层会把一起校验的所有更新标为参数错误。
        return false;
      }
      // 两个指针都为空时无需验证用户缓冲区范围。
      return true;
    }

    // 写入必须给出数据地址，即使选择内联传输也要从该地址取数。
    if (this->data == nullptr) {  // updateType == UpdateType::WRITE
      XLOGF(ERR, "User data of the write is null");
      // 缺少写入源时阻止后续校验和计算与发送。
      return false;
    }

    // 核对已知块容量，并在提供缓冲区时检查其是否完整包含写入区间。
    return IOBase::validateDataRange();
  }

  // 为写入生成请求校验信息，正常覆盖全部字节，注错分支取半长且至少一字节。
  void computeChecksum(ChecksumType checksumType, bool injectError = false) {
    // 将选定路径的结果存回操作，供构造写载荷时使用。
    checksum = FAULT_INJECTION_POINT(injectError,
                                     ChecksumInfo::create(checksumType, data, std::max(length / 2, 1U)),
                                     ChecksumInfo::create(checksumType, data, length));
  }

 public:
  // 允许客户端创建读锁并填充私有的比较字节数组。
  friend class StorageClientImpl;

  // 对象客户端把序列化后的字节移入此数组，使写入源地址在异步发送期间保持有效。
  std::vector<uint8_t> tempbuf;  // used by blob client to simplify buffer management

  // 更新种类决定载荷字段的解释以及是否允许外部数据。
  const UpdateType updateType;
  // 固定本次更新的行为标志，读锁仅允许来自对象客户端的标志。
  const UpdateFlags flags;
  // 携带更新前要比较的标签，读锁传空标签时跳过标签条件。
  const ETag expectedTag;
  // 携带更新后希望设置的标签，删除操作不指定新标签。
  const ETag desiredTag;
  // 保存调用者提供或发送前补算的校验类型和值。
  ChecksumInfo checksum;
  // When non-zero, both components of the chunk's access_timestamp must be <= the corresponding
  // components of this value (primary_ts and secondary_ts). Returns ChunkETagMismatch if violated.
  // 高、低各 32 位分别存主、次访问时间上限，单位为纪元秒，整个字段为零时跳过检查。
  // 非同步更新中任一分量超过对应上限时，客户端收到 kChunkAccessTimestampMismatch。
  const uint64_t maxAccessTimestamp;
  // When non-zero, override the chunk's access_timestamp with this value instead
  // of using the current wall-clock time. Used during sync or migration to preserve the original access time.
  // 同步或迁移可传入非零时间以保留原访问记录，默认值沿用服务端计时规则。
  const AccessTimestamp accessTimestamp;

 private:
  // READ_LOCK owns its comparison bytes independently of the caller's buffer.
  // 读锁工厂复制待比较的完整内联内容，调用方返回后即可释放原字节。
  std::vector<uint8_t> expectedInlineData_;
};

// 同链多读以组为单位重试，发送时展开成普通读载荷。
class MultiReadIO : public MultiIO<ReadIO> {
  // 复用借用读数组的构造方式，保留每个读操作的目标缓冲区。
  using MultiIO<ReadIO>::MultiIO;
};

// 同链多更新共用一次选路，客户端在发送前检查组内块号是否重复。
class MultiUpdateIO : public MultiIO<UpdateOp> {
  // 直接引用更新数组，逐项响应写回原更新对象。
  using MultiIO<UpdateOp>::MultiIO;
};

// Generic aggregate for several sub-ops of the same kind on the SAME chain, sent together in one
// RPC. Unlike MultiIO (which is bound to IOBase / IOResult and read/write specifics such as data
// buffers, channels and checksums), MultiOp only touches the generic OpBase interface, so it works
// for query-style ops with arbitrary result types. Currently used only by MultiListChunksOp.
//
// After the call, per-sub-op results live in each sub-op's `.result`; call updateStatus() to fold
// them into the aggregate `status()` (failure if any sub-op failed). setResult() broadcasts a
// whole-batch error to every sub-op. The result type is expected to expose a `.statusCode` field.
// 将同链查询聚合成一个重试单元，结果类型跟随子查询，无需读写缓冲区。
template <OpType Op>
class MultiOp : public OpBase<typename Op::typeOfResult> {
 public:
  // 采用子查询自己的结果结构，便于按同一规则表示整组错误。
  using ResultT = typename Op::typeOfResult;
  // 通过基类别名单独修改父项，避免触发结果广播。
  using Base = OpBase<ResultT>;

  // 借用查询数组，空组暂用默认链号，多范围列举在发送前会拒绝空组。
  MultiOp(const RequestId &requestId, std::span<Op> ops, void *const userCtx)
      // 非空组取首项链号，空组不解引用首项。
      : Base(requestId, ops.empty() ? ChainId{} : ChainId(ops.front().routingTarget.chainId), userCtx),
        ops(ops) {
#ifndef NDEBUG
    // 调试时逐项核对同链前提，空组不会进入循环。
    for (const auto &op : ops) {
      // 链号不一致时报告致命错误，防止把多个链的范围交给同一目标。
      XLOGF_IF(FATAL,
               op.chainId() != ops.front().chainId(),
               "MultiOp mixes chains: {} vs {}",
               op.chainId(),
               ops.front().chainId());
    }
#endif
  }

  // 空组返回默认范围，非空时仅用首项代表整组，实际发送仍逐项展开。
  ChunkIdRange chunkRange() const override { return ops.empty() ? ChunkIdRange{} : ops.front().chunkRange(); }

  // 列举操作只提供各范围的起止块号，这里不展开范围内的块。
  std::vector<ChunkId> chunkIds() const override {
    std::vector<ChunkId> ids;
    // 按子查询顺序展开，保留各自的块号顺序。
    for (const auto &op : ops) {
      // 由子查询决定哪些块号可显式列出。
      auto sub = op.chunkIds();
      // 将本项完整序列追加到已收集的块号之后。
      ids.insert(ids.end(), sub.begin(), sub.end());
    }
    return ids;
  }
  // 每个列举范围按两个端点计数，即使起止块号相同也算两个。
  size_t numChunkIds() const override {
    size_t n = 0;
    // 逐项累计声明数量，范围交叠时不去重。
    for (const auto &op : ops) n += op.numChunkIds();
    return n;
  }

  // 统计子查询已处理的块数，供完成阶段计量。
  uint32_t numProcessedChunks() const override {
    uint32_t n = 0;
    // 列举时只累加成功页返回的元数据条数，失败页贡献零。
    for (const auto &op : ops) n += op.numProcessedChunks();
    return n;
  }

  // 把同一版本和副本应用到多范围查询的每个载荷。
  void setRoutingTarget(const ChainVer &chainVer,
                        const flat::RoutingInfoVersion &routingInfoVer,
                        const SlimTargetInfo &targetInfo) override {
    // 父项保存选路结果，作为节点分批依据。
    Base::setRoutingTarget(chainVer, routingInfoVer, targetInfo);
    // 所有子查询同步更新目标，展开后仍指向同一条链的同一副本。
    for (auto &op : ops) op.setRoutingTarget(chainVer, routingInfoVer, targetInfo);
  }

  // Only invoked via setErrorCode on whole-batch failures (routing mismatch, node down), before
  // per-sub-op results are set: propagate the error to sub-ops so the user sees it on each.
  // 无法取得逐项结果时把统一失败传到每个查询。
  void setResult(ResultT res) override {
    // 先逐项复制，保证调用方直接查看各范围时也能看到失败。
    for (auto &op : ops) op.setResult(res);
    // 再把结果移动给父项供重试循环判断。
    Base::setResult(std::move(res));
  }

  // Fold sub-op statuses into the aggregate after a successful RPC. Bypasses the propagating
  // setResult override so per-sub-op results are preserved.
  // 从子查询中选取父项状态，保留各范围已返回的元数据。
  void updateStatus() {
    // 空指针表示尚未发现失败。
    const Op *failed = nullptr;
    // 扫描至末尾，让后续永久错误覆盖早先候选。
    for (const auto &op : ops) {
      // 先记首个失败，以后仅永久错误可替换它，因此多个永久错误取最后一个。
      if (op.failure() && (failed == nullptr || op.hasPermanentError())) failed = &op;
    }
    // 所有子项都未失败时走父项成功路径。
    if (failed == nullptr) {
      // 仅当结果提供状态字段时写入成功值，查询内容仍分散在子项中。
      if constexpr (requires { this->result.statusCode; }) this->result.statusCode = Result<Void>{Void{}};
      // 无代表错误可提取，直接结束归并。
      return;
    }
    // 通过基类只设置父项错误，避免覆盖成功范围的结果。
    Base::setResult(makeError(failed->status()));
  }

  // 客户端在发送前展开查询组并在响应后归并组状态。
  friend class StorageClientImpl;

 public:
  // 借用调用方的连续查询数组，须保持有效直至组内重试和结果归并结束。
  std::span<Op> ops;
};

// Aggregates several ListChunksOp on the SAME chain so that all of their chunk id ranges are
// listed in a single RPC. The storage server groups payloads by chain and serves them from one
// batchQueryChunks call, i.e. a single snapshot, so the ranges of one MultiListChunksOp are listed
// atomically with respect to each other. Ranges of DIFFERENT MultiListChunksOp are not mutually
// atomic. Only chunk id ranges are supported (timestampRange is rejected). Client-only.
// 同组块号范围在服务端一次批查询中共享快照，跨组不保证同一快照。
class MultiListChunksOp : public MultiOp<ListChunksOp> {
  // 继承同链查询的构造方式，时间戳范围由批量列举入口拒绝。
  using MultiOp<ListChunksOp>::MultiOp;
};

// 将有数据的块内写入封装为能与其他更新组合的操作。
class WriteUpdate : public UpdateOp {
 private:
  // 保留写入区间、缓冲区和条件标签，由客户端工厂分配请求号。
  WriteUpdate(RequestId requestId,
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
              std::optional<ChecksumInfo> checksum,
              uint64_t maxAccessTimestamp,
              const AccessTimestamp &accessTimestamp,
              void *userCtx = nullptr)
      : UpdateOp(requestId,
                 chainId,
                 chunkId,
                 offset,
                 length,
                 chunkSize,
                 data,
                 buffer,
                 // 固定为写入，使数据范围校验要求非空源地址。
                 UpdateType::WRITE,
                 flags,
                 expectedTag,
                 desiredTag,
                 checksum,
                 maxAccessTimestamp,
                 accessTimestamp,
                 userCtx) {}

  // 允许客户端工厂调用私有构造函数并按公共更新类型返回。
  friend class StorageClientImpl;
};

// 按块号删除单块，不需要通过块号范围扫描定位。
class RemoveUpdate : public UpdateOp {
 private:
  // 仅携带删除条件和标志，字节范围置零且不借用数据缓冲区。
  RemoveUpdate(RequestId requestId,
               ChainId chainId,
               const ChunkId &chunkId,
               UpdateFlags flags,
               const ETag &expectedTag,
               uint64_t maxAccessTimestamp,
               void *userCtx = nullptr)
      : UpdateOp(requestId,
                 chainId,
                 chunkId,
                 0 /*offset*/,
                 0 /*length*/,
                 0 /*chunkSize*/,
                 nullptr /*data*/,
                 nullptr /*buffer*/,
                 // 删除不写入新内容，因此不指定目标标签和数据校验。
                 UpdateType::REMOVE,
                 flags,
                 expectedTag,
                 "" /*desiredTag*/,
                 std::nullopt /* checksum */,
                 maxAccessTimestamp,
                 AccessTimestamp{},
                 userCtx) {}

  // 由客户端工厂统一构造带请求号的删除操作。
  friend class StorageClientImpl;
};

// 把修改块长度表示为无数据载荷的更新。
class TruncateUpdate : public UpdateOp {
  // 从块首描述目标长度，保留容量、条件标签和可选访问时间。
  TruncateUpdate(RequestId requestId,
                 ChainId chainId,
                 const ChunkId &chunkId,
                 uint32_t chunkLen,
                 uint32_t chunkSize,
                 bool onlyExtendChunk,
                 UpdateFlags flags,
                 const ETag &expectedTag,
                 const ETag &desiredTag,
                 uint64_t maxAccessTimestamp,
                 const AccessTimestamp &accessTimestamp = AccessTimestamp{},
                 void *userCtx = nullptr)
      : UpdateOp(requestId,
                 chainId,
                 chunkId,
                 0 /*offset*/,
                 // 此处长度表示修改后的块长，单位为字节。
                 chunkLen,
                 chunkSize,
                 nullptr /*data*/,
                 nullptr /*buffer*/,
                 // 只允许增长时选择扩展，否则按目标长度截断或扩展。
                 onlyExtendChunk ? UpdateType::EXTEND : UpdateType::TRUNCATE,
                 flags,
                 expectedTag,
                 desiredTag,
                 std::nullopt /* checksum */,
                 maxAccessTimestamp,
                 accessTimestamp,
                 userCtx) {}

  // 由客户端工厂将长度调整加入与写入相同的更新序列。
  friend class StorageClientImpl;
};

// 连接管理端路由和存储节点通信，负责分批、并发限制、逐项重试及结果回填。
class StorageClientImpl : public StorageClient {
 public:
  // 借用配置和管理客户端，初始化两套通信器、通道池和各类并发限制。
  StorageClientImpl(const ClientId &clientId, const Config &config, hf3fs::client::ICommonMgmtdClient &mgmtdClient);

  // 析构时调用停止流程，外部须先结束借用客户端状态的异步操作。
  ~StorageClientImpl() override;

  // 启动通信器并取得初始路由，监听注册成功且可选预热结束后才标记已启动。
  Result<Void> start(folly::Executor::KeepAlive<>) override;

  // 已启动时先注销路由监听，再停止并等待已启用的通信器退出。
  void stop() override;

  // 从主通信器的后台线程池组选取执行器，返回指针不转移所有权。
  folly::Executor *getBgExecutor() override { return &messenger_.getThreadPoolGroup().bgThreadPool().pickNext(); }

  // 共享构造时传入的管理客户端，返回引用不延长其寿命。
  hf3fs::client::ICommonMgmtdClient &getMgmtdClient() override { return mgmtdClient_; }

  // 委托基类创建普通写操作，块内偏移和长度按字节指定，数据仍由调用方持有。
  WriteIO createWriteIO(ChainId chainId,
                        const ChunkId &chunkId,
                        uint32_t offset,
                        uint32_t length,
                        uint32_t chunkSize,
                        uint8_t *data,
                        IOBuffer *buffer,
                        void *userCtx = nullptr) override;

  // Re-export the base-class createWriteIO overloads (notably the flags/etag
  // variant now defined on StorageClient) that would otherwise be hidden by
  // the override above (C++ name hiding).
  // 保留带标志和标签的基类重载，避免派生类同名方法遮蔽它们。
  using StorageClient::createWriteIO;

  // 为组合写分配请求号，可同时传入标签条件、预计算校验和访问时间约束。
  UpdateOp createWriteUpdate(ChainId chainId,
                             const ChunkId &chunkId,
                             uint32_t offset,
                             uint32_t length,
                             uint32_t chunkSize,
                             uint8_t *data,
                             IOBuffer *buffer,
                             UpdateFlags flags = UpdateFlags{},
                             const ETag &expectedTag = "",
                             const ETag &desiredTag = "",
                             std::optional<ChecksumInfo> checksum = std::nullopt,
                             uint64_t maxAccessTimestamp = 0,
                             const AccessTimestamp &accessTimestamp = AccessTimestamp{},
                             void *userCtx = nullptr);

  // 构造以字节为单位的目标块长更新，默认允许缩短已有块。
  UpdateOp createTruncateUpdate(ChainId chainId,
                                const ChunkId &chunkId,
                                uint32_t chunkLen,
                                uint32_t chunkSize,
                                bool onlyExtendChunk = false,
                                UpdateFlags flags = UpdateFlags{},
                                const ETag &expectedTag = "",
                                const ETag &desiredTag = "",
                                uint64_t maxAccessTimestamp = 0,
                                const AccessTimestamp &accessTimestamp = AccessTimestamp{},
                                void *userCtx = nullptr);

  // 构造无数据的单块删除，可要求原标签匹配并限制最近访问时间。
  UpdateOp createRemoveUpdate(ChainId chainId,
                              const ChunkId &chunkId,
                              UpdateFlags flags = {},
                              const ETag &expectedTag = "",
                              uint64_t maxAccessTimestamp = 0,
                              void *userCtx = nullptr);

  // Create a shared chunk lock for createMultiUpdateIO()/batchMultiUpdate() or transaction
  // multiUpdate(). The lock lasts until the entire update batch finishes and writes no data.
  // Every replica in the target chain must support UpdateType::READ_LOCK.
  // Non-empty expectedTag must match. Non-empty expectedInlineData requires an inline chunk
  // whose entire contents match in length and bytes; both conditions apply when provided.
  // Empty conditions only lock, including absent chunks. Comparison data is copied into the
  // returned operation, so the caller's buffer need not outlive this call. No RDMA buffer is
  // required; offset, length, chunkSize and checksum remain at their defaults.
  // flags may contain only FromBlobClient; other flags are rejected by Storage.
  // 创建更新批内的共享读锁并复制比较字节，空条件也可锁住尚不存在的块。
  UpdateOp createReadLockUpdate(ChainId chainId,
                                const ChunkId &chunkId,
                                const ETag &expectedTag = "",
                                std::span<const uint8_t> expectedInlineData = {},
                                UpdateFlags flags = {},
                                void *userCtx = nullptr);

  // 取得读调用许可后逐项写回原数组，若提供失败列表则追加失败项指针，原数组须在使用指针期间保持有效。
  CoTryTask<void> batchRead(std::span<ReadIO> readIOs,
                            const flat::UserInfo &userInfo,
                            const ReadOptions &options = ReadOptions(),
                            std::vector<ReadIO *> *failedIOs = nullptr) override;

  // 写调用许可跨轮持有，批调用返回成功后仍须逐项检查 lengthInfo 及实际写入字节数。
  CoTryTask<void> batchWrite(std::span<WriteIO> writeIOs,
                             const flat::UserInfo &userInfo,
                             const WriteOptions &options = WriteOptions(),
                             std::vector<WriteIO *> *failedIOs = nullptr) override;

  // 将单项读包装成长度为一的批次，数据和状态从原读对象取得。
  CoTryTask<void> read(ReadIO &readIO,
                       const flat::UserInfo &userInfo,
                       const ReadOptions &options = ReadOptions()) override;

  // 单项写沿用批写的配额和重试路径，最终状态留在传入的写对象中。
  CoTryTask<void> write(WriteIO &writeIO,
                        const flat::UserInfo &userInfo,
                        const WriteOptions &options = WriteOptions()) override;

  // 校验请求范围后按链查询末块，失败列表引用原查询对象。
  CoTryTask<void> queryLastChunk(std::span<QueryLastChunkOp> ops,
                                 const flat::UserInfo &userInfo,
                                 const ReadOptions &options = ReadOptions(),
                                 std::vector<QueryLastChunkOp *> *failedOps = nullptr) override;

  // 将精确单块删除与范围删除分流，完成后统一从原操作收集失败项。
  CoTryTask<void> removeChunks(std::span<RemoveChunksOp> ops,
                               const flat::UserInfo &userInfo,
                               const WriteOptions &options = WriteOptions(),
                               std::vector<RemoveChunksOp *> *failedOps = nullptr) override;

  // 对有效的块长度调整执行批量重试，调用方按原操作读取结果。
  CoTryTask<void> truncateChunks(std::span<TruncateChunkOp> ops,
                                 const flat::UserInfo &userInfo,
                                 const WriteOptions &options = WriteOptions(),
                                 std::vector<TruncateChunkOp *> *failedOps = nullptr) override;

  // 按范围列举块，时间戳查询还有后续页时用末项时间和块号构造续查条件。
  CoTryTask<void> listChunks(std::span<ListChunksOp> ops,
                             const flat::UserInfo &userInfo,
                             const ReadOptions &options = ReadOptions(),
                             std::vector<ListChunksOp *> *failedOps = nullptr) override;

  // 对互异链查询同一范围，任一链失败即返回错误，成功时合并并限制返回数量。
  CoTryTask<MergeQueryChunksRsp> mergeQueryChunks(std::span<const ChainId> chainIds,
                                                  const ChunkIdRange &range,
                                                  const flat::UserInfo &userInfo,
                                                  const ReadOptions &options = ReadOptions()) override;

  // 复制请求共用写调用配额，源块列表和目标长度由逐项校验筛选。
  CoTryTask<void> batchCopy(std::span<CopyIO> copyIOs,
                            const flat::UserInfo &userInfo,
                            const WriteOptions &options = WriteOptions(),
                            std::vector<CopyIO *> *failedIOs = nullptr) override;

  // 从当前路由解析指定节点并查询空间，无法定位节点时返回路由错误。
  CoTryTask<SpaceInfoRsp> querySpaceInfo(NodeId nodeId) override;

  // 将创建目标请求发往指定存储节点，由节点响应说明创建结果。
  CoTryTask<CreateTargetRsp> createTarget(NodeId nodeId, const CreateTargetReq &req) override;

  // 向目标所在节点请求下线，客户端路由仍通过管理端通知更新。
  CoTryTask<OfflineTargetRsp> offlineTarget(NodeId nodeId, const OfflineTargetReq &req) override;

  // 向指定节点提交目标移除请求，节点查找失败时不发送。
  CoTryTask<RemoveTargetRsp> removeTarget(NodeId nodeId, const RemoveTargetReq &req) override;

  // 查询指定节点管理的存储目标，返回节点级响应。
  CoTryTask<QueryTargetsRsp> queryTargets(NodeId nodeId, const QueryTargetsReq &req) override;

  // 请求指定节点启用目标，直接返回该次远程调用的结果。
  CoTryTask<EnableTargetRsp> enableTarget(NodeId nodeId, const EnableTargetReq &req) override;

  // 按链中目标顺序逐个查询块，链查找失败向外返回，单个副本故障保留在对应位置。
  CoTryTask<std::vector<Result<QueryChunkRsp>>> queryChunk(const QueryChunkReq &req) override;

  // 校验目标属于指定链后读取元数据，页大小为零请求全量，非空输出指针接收续查位置。
  CoTryTask<ChunkMetaVector> getAllChunkMetadata(const ChainId &chainId,
                                                 const TargetId &targetId,
                                                 ChunkId begin = {},
                                                 uint32_t batchSize = 0,
                                                 std::optional<ChunkId> *nextBegin = nullptr) override;

  // 为非空同链读数组创建借用视图，整组共用链不可用时的快速失败策略。
  virtual MultiReadIO createMultiReadIO(std::span<ReadIO> readIOs,
                                        bool failFastIfChainUnavailable = false,
                                        void *const userCtx = nullptr);

  // 聚合同链更新为一个重试单元，调用方须保持子项和写入源有效。
  virtual MultiUpdateIO createMultiUpdateIO(std::span<UpdateOp> updateOps,
                                            bool failFastIfChainUnavailable = false,
                                            void *const userCtx = nullptr);

  // 对多个读组执行批读，失败列表以组为单位，具体长度仍从子项读取。
  virtual CoTryTask<void> batchMultiRead(std::span<MultiReadIO> multiReads,
                                         const flat::UserInfo &userInfo,
                                         const ReadOptions &options = ReadOptions(),
                                         std::vector<MultiReadIO *> *failedMultiReads = nullptr);

  // 按组校验并重试更新，组内重复块号会使整组被拒绝。
  virtual CoTryTask<void> batchMultiUpdate(std::span<MultiUpdateIO> multiUpdates,
                                           const flat::UserInfo &userInfo,
                                           const WriteOptions &options = WriteOptions(),
                                           std::vector<MultiUpdateIO *> *failedMultiUpdates = nullptr);

  // Wrap several ListChunksOp on the same chain so their ranges are listed atomically in one RPC.
  // 把同链的多个块号范围包装为一个不可拆分的查询组。
  virtual MultiListChunksOp createMultiListChunksOp(std::span<ListChunksOp> ops, void *const userCtx = nullptr);

  // 同组范围通过校验后一起发送，结果按范围写回子查询，失败按组收集。
  virtual CoTryTask<void> batchMultiListChunks(std::span<MultiListChunksOp> multiListChunks,
                                               const flat::UserInfo &userInfo,
                                               const ReadOptions &options = ReadOptions(),
                                               std::vector<MultiListChunksOp *> *failedMultiListChunks = nullptr);

 protected:
  // 发送前检查读区间和可选的缓冲区重叠，退出时收集最终失败指针。
  CoTryTask<void> batchReadWithRetry(ClientRequestContext &requestCtx,
                                     const std::vector<ReadIO *> &readIOs,
                                     const flat::UserInfo &userInfo,
                                     const ReadOptions &options,
                                     std::vector<ReadIO *> &failedIOs);

  // 每轮重新取得路由快照，只对选到目标的读操作分批发送。
  CoTryTask<void> batchReadWithoutRetry(ClientRequestContext &requestCtx,
                                        const std::vector<ReadIO *> &readIOs,
                                        const flat::UserInfo &userInfo,
                                        const ReadOptions &options);

  // 任一写入范围无效、单项超出批字节上限或未通过可选的重叠检查，整批报参数错误且不重试。
  CoTryTask<void> batchWriteWithRetry(ClientRequestContext &requestCtx,
                                      const std::vector<WriteIO *> &writeIOs,
                                      const flat::UserInfo &userInfo,
                                      const WriteOptions &options,
                                      std::vector<WriteIO *> &failedIOs);

  // 按链头所在节点分批，取得节点和全局配额后若查不到某条链或链版本已变，该批报路由版本不匹配。
  CoTryTask<void> batchWriteWithoutRetry(ClientRequestContext &requestCtx,
                                         const std::vector<WriteIO *> &writeIOs,
                                         const flat::UserInfo &userInfo,
                                         const WriteOptions &options);

  // 为单项写准备传输数据与校验信息，通过更新通信器发送并回填状态。
  CoTryTask<void> sendWriteRequest(ClientRequestContext &requestCtx,
                                   WriteIO *writeIO,
                                   const hf3fs::flat::NodeInfo &nodeInfo,
                                   const flat::UserInfo &userInfo,
                                   const WriteOptions &options);

  // 节点批内每项单发一次 RPC，成功即归还通道，首个错误使尚未发送的项保留原状态。
  CoTryTask<void> sendWriteRequestsSequentially(ClientRequestContext &requestCtx,
                                                const std::vector<WriteIO *> &writeIOs,
                                                std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo,
                                                NodeId nodeId,
                                                const flat::UserInfo &userInfo,
                                                const WriteOptions &options);

  // 对已通过范围校验的末块查询选路并逐批填回本轮结果。
  CoTryTask<void> queryLastChunkWithoutRetry(ClientRequestContext &requestCtx,
                                             const std::vector<QueryLastChunkOp *> &ops,
                                             const flat::UserInfo &userInfo,
                                             const ReadOptions &options);

  // 为范围删除申请更新通道并发送，本轮结束后归还批内通道。
  CoTryTask<void> removeChunksWithoutRetry(ClientRequestContext &requestCtx,
                                           const std::vector<RemoveChunksOp *> &ops,
                                           const flat::UserInfo &userInfo,
                                           const WriteOptions &options);

  // 每个点删除独立构成一个更新组，块原本不存在时折算为成功删除零块。
  CoTryTask<void> removePointChunks(const std::vector<RemoveChunksOp *> &ops,
                                    const flat::UserInfo &userInfo,
                                    const WriteOptions &options);

  // 按目标组织本轮长度调整，路由已变化的批次交回外层重试。
  CoTryTask<void> truncateChunksWithoutRetry(ClientRequestContext &requestCtx,
                                             const std::vector<TruncateChunkOp *> &ops,
                                             const flat::UserInfo &userInfo,
                                             const WriteOptions &options);

  // 在查询配额内发送本轮列举请求，按响应位置还原每个范围的结果。
  CoTryTask<void> listChunksWithoutRetry(ClientRequestContext &requestCtx,
                                         const std::vector<ListChunksOp *> &ops,
                                         const flat::UserInfo &userInfo,
                                         const ReadOptions &options);

  // 剔除无源块、零长度或超出块容量的复制项，只对有效项重试。
  CoTryTask<void> batchCopyWithRetry(ClientRequestContext &requestCtx,
                                     const std::vector<CopyIO *> &copyIOs,
                                     const flat::UserInfo &userInfo,
                                     const WriteOptions &options,
                                     std::vector<CopyIO *> &failedIOs);

  // 用复制配置分批并共享写并发配额，把复制结果写回各目标操作。
  CoTryTask<void> batchCopyWithoutRetry(ClientRequestContext &requestCtx,
                                        const std::vector<CopyIO *> &copyIOs,
                                        const flat::UserInfo &userInfo,
                                        const WriteOptions &options);

  // 展开全部子读统一校验，失败时直接按父项收集结果，跳过发送和子项状态归并。
  CoTryTask<void> batchMultiReadWithRetry(ClientRequestContext &requestCtx,
                                          const std::vector<MultiReadIO *> &multiReads,
                                          const flat::UserInfo &userInfo,
                                          const ReadOptions &options,
                                          std::vector<MultiReadIO *> &failedMultiReads);

  // 本轮按父组选路并发送，等待子读完成后归并各组状态。
  CoTryTask<void> batchMultiReadWithoutRetry(ClientRequestContext &requestCtx,
                                             const std::vector<MultiReadIO *> &multiReads,
                                             const flat::UserInfo &userInfo,
                                             const ReadOptions &options);

  // 先排除组内块号重复的更新，再统一检查其余组的数据区间。
  CoTryTask<void> batchMultiUpdateWithRetry(ClientRequestContext &requestCtx,
                                            const std::vector<MultiUpdateIO *> &multiUpdates,
                                            const flat::UserInfo &userInfo,
                                            const WriteOptions &options,
                                            std::vector<MultiUpdateIO *> &failedMultiUpdates);

  // 关闭通道重分配时每批只放一个更新组，开启时可合并同链且块号互异的组，仅为首组申请通道。
  CoTryTask<void> batchMultiUpdateWithoutRetry(ClientRequestContext &requestCtx,
                                               const std::vector<MultiUpdateIO *> &multiUpdates,
                                               const flat::UserInfo &userInfo,
                                               const WriteOptions &options);

  // 空组、时间戳查询或任一无效块号范围都会使整个查询组失效。
  CoTryTask<void> batchMultiListChunksWithRetry(ClientRequestContext &requestCtx,
                                                const std::vector<MultiListChunksOp *> &multiListChunks,
                                                const flat::UserInfo &userInfo,
                                                const ReadOptions &options,
                                                std::vector<MultiListChunksOp *> &failedMultiListChunks);

  // 按父组分批后展开范围发送，逐项填回响应再归并父组状态。
  CoTryTask<void> batchMultiListChunksWithoutRetry(ClientRequestContext &requestCtx,
                                                   const std::vector<MultiListChunksOp *> &multiListChunks,
                                                   const flat::UserInfo &userInfo,
                                                   const ReadOptions &options);

 protected:
  // 让调用者只看到完整快照中的路由成员，同时保留整个快照的所有权。
  static inline std::shared_ptr<hf3fs::client::RoutingInfo const> convertRoutingInfo(
      std::shared_ptr<const CompleteRoutingInfo> ptr) {
    // 尚未发布快照时没有可供引用的路由成员。
    if (UNLIKELY(ptr == nullptr)) {
      // 将缺失状态交给选路或节点查找路径处理。
      return nullptr;
    }
    // 在移动共享指针之前取得成员地址。
    auto routingInfo = &ptr->routingInfo;
    // 使用别名构造共享控制块，旧快照被替换后在途请求仍可访问该成员。
    return std::shared_ptr<hf3fs::client::RoutingInfo const>(std::move(ptr), routingInfo);
  }

  // 从每条链连续提供服务的前缀构造精简路由，发布后清理失效链版本的故障记录。
  void updateCurrentRoutingInfo(std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo);

 public:
  // 启动和监听回调共用此入口，空路由触发 DFATAL，路由表版本与当前快照不同时重建快照。
  void setCurrentRoutingInfo(std::shared_ptr<hf3fs::client::RoutingInfo const> latestRoutingInfo);

  // 获取当前路由的共享视图，允许调用方跨协程等待保留本轮版本。
  std::shared_ptr<hf3fs::client::RoutingInfo const> getCurrentRoutingInfo() {
    // 以获取语义读取与发布端配对的完整快照，再提取路由成员。
    return convertRoutingInfo(currentRoutingInfo_.load(std::memory_order_acquire));
  }

 protected:
  // 保存合并等待读请求必须一致的条件，避免一份请求头混用不同调用的参数。
  struct ReadBatchParams {
    // 持有本轮路由快照，等待期间即使更新路由也不会失效。
    std::shared_ptr<const hf3fs::client::RoutingInfo> routingInfo;
    // 按值保存请求身份及只读属性，合批后共用这一份用户信息。
    flat::UserInfo user;
    // 零表示首次发送，不同轮次的读可在同一队列等待，但不能合批。
    uint32_t retryCount;
    // 固定本轮请求超时，防止合批后由其他调用的预算替代。
    Duration timeout;
    // 需要校验时取客户端配置的算法，关闭时使用无校验类型。
    ChecksumType checksum;
    // 汇集未提交读、访问时间更新及调试等请求级标志。
    uint32_t featureFlags;
    // 标记是否启用由客户端拉取非内联读数据的传输路径。
    bool rdmaPull;
    // 记录内联读取字节阈值，零值不触发按总大小绕过信号量的条件。
    size_t inlineReadBytes;

    // 此处只比较共用的请求参数，入队时另查两批的容量上限是否一致、剩余空间能否容纳全部子读。
    bool operator==(const ReadBatchParams &other) const {
      // 比较快照指针和用户身份，并显式核对只读位。
      return routingInfo == other.routingInfo && user == other.user && user.readonly == other.user.readonly &&
             // 重试轮次、超时和校验算法都要一致才能共用一次发送。
             retryCount == other.retryCount && timeout == other.timeout && checksum == other.checksum &&
             // 请求标志与拉取方式不同会改变协议行为，不能混批。
             featureFlags == other.featureFlags && rdmaPull == other.rdmaPull &&
             // 固定相同内联阈值，避免等待期间配置变化导致传输选择不一致。
             inlineReadBytes == other.inlineReadBytes;
    }
  };

  // 每个队列条目借用一段读指针数组，提交者等待完成通知期间必须保留该数组。
  using ReadQueue = PendingReadQueue<ReadBatchParams, std::span<ReadIO *const>>;

  // 按节点、操作数和字节上限划分读批次，再按调用并发窗口调度。
  template <OpType Op>
  CoTask<void> processReadBatches(ClientRequestContext &requestCtx,
                                  std::shared_ptr<const hf3fs::client::RoutingInfo> routingInfo,
                                  const std::vector<Op *> &ops,
                                  const flat::UserInfo &userInfo,
                                  const ReadOptions &options);

  // 全部子读的 buffer 为空，或总字节数不超过非零内联阈值时，单独发送并跳过两级请求配额。
  template <OpType Op>
  CoTask<bool> submitReadBatch(ClientRequestContext &requestCtx,
                               std::shared_ptr<const hf3fs::client::RoutingInfo> routingInfo,
                               NodeId node,
                               const std::vector<Op *> &ops,
                               const flat::UserInfo &userInfo,
                               const ReadOptions &options,
                               size_t maxOps,
                               size_t maxBytes);

  // 队列中的批次在等待节点和全局配额期间仍可合并，发送者封批后将发送结果或异常存入 result，再用 done 通知提交者。
  CoTask<void> sendPendingReadBatch(ClientRequestContext &requestCtx,
                                    hf3fs::Semaphore &perServerSemaphore,
                                    ReadQueue *queue,
                                    std::shared_ptr<ReadQueue::Batch> batch);

  // 按需拉取远程数据后回填结果，再复制内联数据并校验，返回 true 时单项仍可能校验失败。
  virtual CoTask<bool> sendReadBatch(ClientRequestContext &requestCtx,
                                     NodeId nodeId,
                                     const std::vector<ReadIO *> &reads,
                                     const ReadBatchParams &params);

  // 为更新路径选择通信器，调用方借用客户端持有的实例。
  StorageMessenger &getStorageMessengerForUpdates() {
    // 仅在配置启用独立更新网络客户端时分流，否则复用主通信器。
    return config_.create_net_client_for_updates() ? messengerForUpdates_ : messenger_;
  }

  // 检查请求取消状态并解析节点地址，再调用指定通信方法，由通信器负责超时隔离。
  template <typename Req, typename Rsp, auto Method>
  CoTryTask<Rsp> callMessengerMethod(StorageMessenger &messenger,
                                     ClientRequestContext &requestCtx,
                                     const hf3fs::flat::NodeInfo &nodeInfo,
                                     const Req &request);

  // 通用批请求核对结果数量并等待可选提交前回调，回调失败时将整批标记为失败并跳过正常回填。
  template <OpType Op, typename BatchReq, typename BatchRsp, auto Method>
  CoTryTask<BatchRsp> sendBatchRequest(StorageMessenger &messenger,
                                       ClientRequestContext &requestCtx,
                                       std::shared_ptr<hf3fs::client::RoutingInfo const> routingInfo,
                                       const NodeId &nodeId,
                                       const BatchReq &batchReq,
                                       const std::vector<Op *> &ops,
                                       std::function<CoTryTask<void>(BatchRsp &)> beforeCommit = {});

  // 批处理回调接收批序号、节点和原操作指针，异步返回本批处理结果。
  template <OpType Op>
  using BatchProcessFunc = std::function<CoTask<bool>(size_t, const NodeId &, const std::vector<Op *> &)>;

  // 跳过空批次，按调用级窗口或切片调度任务并等待完成，逐项状态由回调写回。
  template <OpType Op>
  CoTask<void> processBatches(ClientRequestContext &requestCtx,
                              const std::vector<std::vector<Op *>> &batches,
                              BatchProcessFunc<Op> processFunc,
                              const HotLoadOperationConcurrency &config);

  // 单轮回调须把失败写回操作对象，重试循环不读取回调正常返回的 Result 错误码。
  template <OpType Op>
  using SendOpsFunc = std::function<CoTryTask<void>(const std::vector<Op *> &)>;

  // 统一驱动读写、查询和事务的重试，直至没有待重试项或退避预算用尽。
  template <OpType Op>
  CoTask<void> sendOpsWithRetry(ClientRequestContext &requestCtx,
                                const std::vector<Op *> &ops,
                                SendOpsFunc<Op> sendOps,
                                const RetryOptions &options);

  // 在同一份完整快照内筛选可用副本，选路失败写入原操作，仅返回可发送项。
  template <OpType Op>
  std::vector<Op *> selectRoutingTargetForOps(ClientRequestContext &requestCtx,
                                              const CompleteRoutingInfo *completeRoutingInfo,
                                              const TargetSelectionSnapshot &options,
                                              const std::vector<Op *> &ops);

  // 启动时按配置提前连接路由中的存储节点，减少首次请求的建连等待。
  void warmupConnections(const std::shared_ptr<hf3fs::client::RoutingInfo const> &routingInfo);

  // Returns the client-level user info (initialized from getuid()/getgid() in start()) if the
  // caller does not specify one, i.e. both uid and gid in reqUserInfo are zero.
  // 返回借用的用户信息引用，调用方不可让引用超过所选对象的寿命。
  const flat::UserInfo &effectiveUserInfo(const flat::UserInfo &reqUserInfo) const {
    // 仅当用户号和组号同时为零才使用启动时的进程身份，单独为零仍保留请求身份。
    return reqUserInfo.uid == 0 && reqUserInfo.gid == 0 ? userInfo_ : reqUserInfo;
  }

 public:
  // 将一次用户调用、该类操作的在途请求和单节点请求分开限流。
  class OperationConcurrencyLimit {
   public:
    // 用户调用配置为不限时实际使用此固定容量，最多同时持有四千零九十六份许可。
    static constexpr size_t kUnlimitedUserCalls = 4096;

    // 每个存储节点独占一个状态，同节点不同链的请求共享配额。
    struct PerServerState {
      // 以创建节点状态时的有效限额初始化信号量。
      explicit PerServerState(size_t tokens)
          : semaphore(tokens) {}

      // 通过基类指针释放时一并销毁读路径附带的队列。
      virtual ~PerServerState() = default;

      // 限制发往这个节点的并发批次，等待和归还不需要持有节点表的创建锁。
      hf3fs::Semaphore semaphore;
    };

    // 读路径在同一节点配额下分别维护普通读和组合读的待发队列。
    struct PerServerStateWithRQ final : PerServerState {
      // 两种队列都记录目标节点，合批时只在各自队列内找候选。
      PerServerStateWithRQ(NodeId node, size_t tokens)
          : PerServerState(tokens),
            reads(node.toUnderType()),
            multiReads(node.toUnderType()) {}

      // 保存可合并的普通读批次，发送者封批后不再接纳新读。
      ReadQueue reads;
      // 单独保存展开的组合读，避免与普通读共用待发批次。
      ReadQueue multiReads;
    };

    // 分别设置全局请求、单节点请求和用户调用的初始配额。
    OperationConcurrencyLimit(size_t maxConcurrentRequests,
                              size_t maxConcurrentRequestsPerServer,
                              size_t maxConcurrentUserCalls = kUnlimitedUserCalls)
        : maxConcurrentRequests_(maxConcurrentRequests),
          maxConcurrentRequestsPerServer_(maxConcurrentRequestsPerServer),
          // 全局信号量在构造时建立，节点信号量要等首次访问才创建。
          concurrencySemaphore_(maxConcurrentRequests_),
          // 用户调用信号量另设固定最大容量，后续可在此范围内调节。
          userCallSemaphore_(maxConcurrentUserCalls, kUnlimitedUserCalls) {}

    // 从普通并发配置读取两级请求上限，用户调用沿用默认容量。
    OperationConcurrencyLimit(const OperationConcurrency &config)
        : OperationConcurrencyLimit(config.max_concurrent_requests(), config.max_concurrent_requests_per_server()) {}

    // 经基类析构时也要释放派生类持有的配置回调。
    virtual ~OperationConcurrencyLimit() = default;

    // 返回此类操作跨节点共享的请求配额，常规发送在节点配额之后获取。
    hf3fs::Semaphore &getConcurrencySemaphore() { return concurrencySemaphore_; }
    // 返回用户调用配额，入口的守卫在各轮重试之间仍持有许可。
    hf3fs::Semaphore &getUserCallSemaphore() { return userCallSemaphore_; }

    // 只需要限流的路径按节点取信号量，无需了解派生状态中的读队列。
    virtual hf3fs::Semaphore &getPerServerSemaphore(const NodeId &nodeId) {
      // 通过共用查找入口取得稳定引用，首次访问也会调用实际类型的工厂。
      return getPerServerState(nodeId).semaphore;
    }

    // 查找或延迟创建节点状态，已发布对象在限制器存活期间不移除。
    PerServerState &getPerServerState(const NodeId &nodeId) {
      {
        // 先从并发表直接查找，常用节点无需争用创建锁。
        auto iter = perServer_.find(nodeId);
        // 命中说明状态已完整发布，可直接复用。
        if (iter != perServer_.end()) {
          // 引用指向独立分配的状态对象，离开迭代器作用域后仍有效。
          return *iter->second;
        }
      }

      // 锁住首次发布和热更新遍历，防止新节点漏掉一次配额调整。
      std::lock_guard lock(perServerUpdateMutex_);

      // 等锁期间其他线程可能已创建同一节点，取得锁后重新查表。
      auto iter = perServer_.find(nodeId);
      // 若已有创建者完成发布，必须复用原信号量和等待队列。
      if (iter != perServer_.end()) {
        // 返回已有状态并由作用域守卫释放创建锁。
        return *iter->second;
      }

      // Read the current limit under the creation lock so a racing hot update
      // either initializes this entry or updates it after publication.
      // 在创建锁内读取当前限额并调用虚工厂，热更新要么已生效要么会遍历到新项。
      auto state = makePerServerState(nodeId, perServerInitialTokens());
      // 把唯一所有权移入并发表，让后续查询共享同一份节点状态。
      auto inserted = perServer_.insert(nodeId, std::move(state));
      // 返回表中实际发布的对象，退出后释放互斥锁再由调用者等待许可。
      return *inserted.first->second;
    }

   protected:
    // 默认工厂仅创建节点配额，读路径重写它以附加队列。
    virtual std::unique_ptr<PerServerState> makePerServerState(NodeId, size_t tokens) {
      // 为节点单独分配状态，表中仅保存拥有该对象的指针。
      return std::make_unique<PerServerState>(tokens);
    }

    // 固定配置直接复用构造时的节点上限，热更新实现改读当前值。
    virtual size_t perServerInitialTokens() const { return maxConcurrentRequestsPerServer_; }

    // 把用户调用配置换算为信号量可用许可数。
    static size_t userCallTokens(uint32_t maxUserCalls) {
      // 零表示使用全部容量，正数也不能超过固定上限。
      return maxUserCalls == 0 ? kUnlimitedUserCalls : std::min<size_t>(maxUserCalls, kUnlimitedUserCalls);
    }

   protected:
    // 保存构造时的全局请求上限，运行中的可用数由信号量维护。
    const size_t maxConcurrentRequests_;
    // 固定配置下延迟创建节点时使用的初始许可数。
    const size_t maxConcurrentRequestsPerServer_;
    // 此操作类型的所有节点共用，控制已获准并行发送的请求量。
    hf3fs::Semaphore concurrencySemaphore_;
    // 限制同时进入批处理流程的用户调用数，一次调用可再拆成多个请求。
    hf3fs::Semaphore userCallSemaphore_;
    // Serialize first publication with hot updates; existing-node lookups do
    // not take this lock.
    // 仅在发布节点和批量调整配额时持锁，等待网络响应时不持锁。
    std::mutex perServerUpdateMutex_;
    // Entries are never erased. References remain valid across coroutine waits;
    // all operations must finish before the limiter is destroyed.
    // 节点号映射到独占状态，销毁限制器前必须让所有借用引用的协程结束。
    folly::ConcurrentHashMap<NodeId, std::unique_ptr<PerServerState>> perServer_;
  };

  // 在原有信号量上调整有效容量，保留已排队的协程和在途许可。
  class HotLoadOperationConcurrencyLimit : public OperationConcurrencyLimit {
   public:
    // 先按当前配置建立各层配额，再注册后续变更通知。
    HotLoadOperationConcurrencyLimit(const HotLoadOperationConcurrency &config)
        : OperationConcurrencyLimit(config.max_concurrent_requests(),
                                    config.max_concurrent_requests_per_server(),
                                    // 用户调用上限为零时使用全部容量，超出容量时取上限。
                                    userCallTokens(config.max_concurrent_user_calls())),
          // 借用配置源，后续创建节点和回调都会重新读取它。
          config_(config),
          // 回调捕获当前对象，守卫负责在对象销毁时注销回调。
          onConfigUpdated_(config_.addCallbackGuard([this]() { updateUsableTokens(); })) {}

   private:
    // 新节点取最新配置，避免沿用基类构造时已经过期的限额。
    size_t perServerInitialTokens() const override { return config_.max_concurrent_requests_per_server(); }

    // 配置变化时分别调整三层容量，缩容不足的部分由后续归还的许可抵扣。
    void updateUsableTokens() {
      // 先更新跨节点的请求总额，无需遍历节点表。
      concurrencySemaphore_.changeUsableTokens(config_.max_concurrent_requests());
      // 按与初始化相同的零值规则更新调用入口配额。
      userCallSemaphore_.changeUsableTokens(userCallTokens(config_.max_concurrent_user_calls()));

      // 与首次创建共用一把锁，避免遍历期间插入使用旧配额的节点。
      std::lock_guard lock(perServerUpdateMutex_);
      // 逐一调整已发布节点，尚未出现的节点由工厂读取新值。
      for (const auto &[_, state] : perServer_) {
        // 就地改变可用许可，无需替换等待者仍在引用的信号量。
        state->semaphore.changeUsableTokens(config_.max_concurrent_requests_per_server());
      }
    }

   private:
    // 配置由外部持有，必须覆盖限制器读取及回调注销的全过程。
    const HotLoadOperationConcurrency &config_;
    // 独占回调守卫，析构时在基类信号量销毁前解除注册。
    std::unique_ptr<ConfigCallbackGuard> onConfigUpdated_;
  };

  // 读专用限制器保证任何入口创建的节点状态都含有两条读队列。
  class ReadOperationConcurrencyLimit final : public HotLoadOperationConcurrencyLimit {
   public:
    // 继承热更新初始化流程，读队列只在首次访问节点时建立。
    using HotLoadOperationConcurrencyLimit::HotLoadOperationConcurrencyLimit;

    // 返回带队列的节点状态，供提交读批次时同时取得队列和配额。
    PerServerStateWithRQ &getPerServerState(const NodeId &nodeId) {
      // This final class creates only PerServerStateWithRQ, including lookups
      // through the base semaphore accessor.
      // 基类查找也通过下方虚工厂创建对象，因而这里可以安全转回读状态。
      return static_cast<PerServerStateWithRQ &>(OperationConcurrencyLimit::getPerServerState(nodeId));
    }

   private:
    // 所有读节点都由此工厂建立，封闭派生层次以维持类型约束。
    std::unique_ptr<PerServerState> makePerServerState(NodeId node, size_t tokens) override {
      // 用同一节点号初始化两条队列，并用当前限额初始化共享信号量。
      return std::make_unique<PerServerStateWithRQ>(node, tokens);
    }
  };

 protected:
  // 启动全部完成后置位，用于跳过重复启动以及未启动时的停止流程。
  bool clientStarted_;
  // 缓存启动时的进程用户号和组号，作为调用未指定身份时的默认值。
  flat::UserInfo userInfo_;  // initialized in start() from getuid()/getgid()
  // 借用管理客户端以注册路由监听、触发刷新并在停止时注销监听。
  hf3fs::client::ICommonMgmtdClient &mgmtdClient_;
  // 主通信器承担读取、查询和默认更新，也提供后台执行器。
  StorageMessenger messenger_;
  // 可选的独立更新通信器，仅在启用更新专用网络客户端时启动。
  StorageMessenger messengerForUpdates_;
  // 管理服务端更新去重所用的通道号与序列号，重试可沿用已分配标识。
  UpdateChannelAllocator chanAllocator_;
  // 原子发布完整路由及同版本的精简选路表，在途请求靠共享所有权保留旧快照。
  folly::atomic_shared_ptr<const CompleteRoutingInfo> currentRoutingInfo_;

  // All per-target failure/cooldown state. A target enters cooldown after crossing the
  // consecutive-failure threshold; further failures re-arm the fixed cooldown window, and the
  // whole state is cleared by a successful op sent after the last failure.
  // 每个目标按所属链和链版本独立累计故障，避免新版本继承旧版本的冷却。
  struct TargetFailureState {
    // 统计自上次清除或触发冷却以来的失败轮数，同轮同目标只累计一次。
    uint32_t consecutiveFailures;  // failures since last success/cooldown trip; arms cooldown at threshold
    // 记录最近失败的纪元毫秒数，防止较早发出的成功请求清除较新故障。
    uint64_t lastFailTimeMs;       // most recent failure; guards stale-success clearing
    // 允许任选副本时才按此纪元毫秒起点判断冷却，窗口过期后字段仍可非零。
    uint64_t cooldownStartTimeMs;  // when the current cooldown window started (0 = not in cooldown)
  };

  // Reads are lock-free on the IO hot path. Read-modify-write updates in the failure path are
  // serialized by targetFailureMutex_; the success path erases lock-free via the atomic
  // erase_key_if, and the routing-refresh cleanup erases lock-free by immutable key (a racing
  // failure-path re-insert may override such an erase, which is benign: concurrent ops admit
  // either serialization, and stale-keyed entries are inert until the next refresh cleanup).
  // 选路按目标、链号和链版本查表，成功按时间条件删除，路由更新另行清理旧键。
  folly::ConcurrentHashMap<TargetOnChain, TargetFailureState> targetFailureState_;
  // 仅串行化并发失败的读改写，成功条件删除和路由清理不取这把锁。
  std::mutex targetFailureMutex_;  // serializes read-modify-write updates to targetFailureState_

  // 普通读与组合读共享读配额，节点内各自排队合批。
  ReadOperationConcurrencyLimit readConcurrencyLimit_;
  // 普通写、组合更新和复制共用写侧并发预算。
  HotLoadOperationConcurrencyLimit writeConcurrencyLimit_;
  // 末块查询、范围列举和跨链合并查询共用查询预算。
  HotLoadOperationConcurrencyLimit queryConcurrencyLimit_;
  // 删除入口和范围删除使用此配额，点删除转入组合更新后还受写配额限制。
  HotLoadOperationConcurrencyLimit removeConcurrencyLimit_;
  // 独立限制批量截断调用和各节点的截断请求。
  HotLoadOperationConcurrencyLimit truncateConcurrencyLimit_;
};

// 按轮发送仍需处理的操作，逐项决定退出或重试，并维护后续选路使用的目标故障记录。
template <OpType Op>
CoTask<void> StorageClientImpl::sendOpsWithRetry(ClientRequestContext &requestCtx,
                                                 const std::vector<Op *> &ops,
                                                 SendOpsFunc<Op> sendOps,
                                                 const RetryOptions &options) {
  // 以毫秒初始化指数退避，单轮等待上限和总重试时长共同限制每轮预算。
  ExponentialBackoffRetry backoffRetry(options.init_wait_time().asMs(),
                                       options.max_wait_time().asMs(),
                                       options.max_retry_time().asMs());
  // 每轮预算同时用作请求超时和计算下一次发送间隔的基准。
  std::chrono::milliseconds requestTimeout;
  // 首轮编号为零，仅在确定还要重试时递增。
  uint32_t retryCount = 0;
  // 一次调用最多因连接超时放宽一次预算，避免连续超时反复放大。
  bool requestTimeoutScaled = false;

  // 空调用没有待重置的结果或待发送的请求。
  if (ops.empty()) co_return;

  // 复制操作指针以便逐轮缩减集合，结果始终写回原对象。
  std::vector<Op *> pendingOps(begin(ops), end(ops));
  // 只在进入循环前重置顶层结果，顺序写中途停止时，未轮到的项可能仍是未初始化或上轮错误。
  for (auto &op : pendingOps) op->resetResult();

  // 每轮只发送上轮留下的操作，成功和终止失败都不再加入下一轮。
  while (!pendingOps.empty()) {
    // 取得受剩余总时长限制的本轮预算，同时推进下一轮的指数退避。
    requestTimeout = backoffRetry.getWaitTime();

    // 返回零表示不再发起尝试，包括剩余预算已不超过初始等待一半的情形。
    if (requestTimeout.count() == 0) {
      XLOGF(ERR,
            "Give up retrying {} {}/{} ops {} after #{} retries, "
            "elapsed time: {}, max retry time: {}, user: {}/{}, usercall: #{}{}",
            nameof::nameof_short_type<Op>(),
            pendingOps.size(),
            ops.size(),
            fmt::ptr(&ops),
            retryCount,
            backoffRetry.getElapsedTime(),
            backoffRetry.getMaxRetryTime(),
            requestCtx.userInfo.uid,
            requestCtx.userInfo.gid,
            requestCtx.userCallId,
            pendingOps.front()->callerInfo.empty() ? std::string()
                                                   : fmt::format(", caller: {}", pendingOps.front()->callerInfo));

      {
        // 将退出时仍持有的通道集中归还，离开此作用域时批次析构提交。
        auto chanBatch = chanAllocator_.batch();
        // 只清理仍在等待重试的操作，已退出的操作保留最终结果。
        for (const auto &op : pendingOps) {
          // 释放保留给重试的更新通道，组合操作会向各子项传递释放请求。
          op->releaseChannel(chanBatch);
          // 仅未取得任何具体结果时才补超时，已有错误更能说明上次失败原因。
          if (op->statusCode() == StorageClientCode::kNotInitialized) {
            // 把未初始化状态改为调用方可识别的请求超时。
            op->setErrorCode(Status(StorageClientCode::kTimeout, "Request timeout during retry"));
          }
        }
      }

      // 通道批次已经析构，返回外层收集每项最终状态。
      co_return;
    }

    XLOGF_IF(INFO,
             retryCount > 0,
             "Sending {} request with {}/{} ops {}, #{} retry, "
             "timeout {}, elapsed time: {}, max retry time: {}, user: {}/{}, usercall: #{}{}",
             nameof::nameof_short_type<Op>(),
             pendingOps.size(),
             ops.size(),
             fmt::ptr(&ops),
             retryCount,
             requestTimeout,
             backoffRetry.getElapsedTime(),
             backoffRetry.getMaxRetryTime(),
             requestCtx.userInfo.uid,
             requestCtx.userInfo.gid,
             requestCtx.userCallId,
             pendingOps.front()->callerInfo.empty() ? std::string()
                                                    : fmt::format(", caller: {}", pendingOps.front()->callerInfo));

    // 把轮次写入共享请求上下文，选路会据此区分首次探测与重试。
    requestCtx.retryCount = retryCount;
    // 每次 RPC 都使用本轮超时值，排队耗时计入退避计算，不从 RPC 超时中扣除。
    requestCtx.requestTimeout = Duration(requestTimeout);
    // 有调试选项时重新生成本轮标志，避免直接沿用上一轮状态。
    requestCtx.reinitDebugFlags();

    // 用单调时钟度量整个发送回调的耗时，避免系统时间调整影响退避。
    auto requestStartTime = SteadyClock::now();
    // 另取本轮开始的纪元毫秒数，与目标最近失败时间比较以识别迟到成功。
    auto sendTimeMs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(UtcClock::now().time_since_epoch()).count());
    // 等待选路、分批和结果回填，将协程异常暂存以便单独识别取消。
    auto sendResult = co_await folly::coro::co_awaitTry(sendOps(pendingOps));
    // 从本轮开始计入排队与通信耗时，换算成与预算一致的毫秒数。
    auto requestLatency = std::chrono::duration_cast<std::chrono::milliseconds>(SteadyClock::now() - requestStartTime);
    // 仅补足尚未消耗的间隔，本轮已经超时则不再额外等待。
    auto waitTime = std::max(std::chrono::milliseconds(0), requestTimeout - requestLatency);

    // 区分发送协程抛出的取消与正常返回的逐项错误。
    const bool requestCanceled = sendResult.template hasException<OperationCancelled>();
    // 非取消路径检查协程是否正常产出返回值。
    if (!requestCanceled) {
      // 其他协程异常继续向上传播，业务失败则由后面的逐项状态判断。
      sendResult.throwUnlessValue();
    } else {
      // 仅保留已成功的顶层操作，失败的组合操作会把取消码广播给子项。
      for (auto *op : pendingOps) {
        // 仅对未成功项写入取消码，使它们不受永久错误重试开关影响。
        if (!op->success()) op->setErrorCode(Status(StorageClientCode::kRequestCanceled));
      }
    }

    XLOGF_IF(INFO,
             retryCount > 0,
             "Completed request with {} {}/{} ops {}, #{} retry, timeout {}, latency {}, elapsed time: {}, user: "
             "{}/{}, usercall: #{}{}",
             nameof::nameof_short_type<Op>(),
             pendingOps.size(),
             ops.size(),
             fmt::ptr(&ops),
             retryCount,
             requestTimeout,
             requestLatency,
             backoffRetry.getElapsedTime(),
             requestCtx.userInfo.uid,
             requestCtx.userInfo.gid,
             requestCtx.userCallId,
             pendingOps.front()->callerInfo.empty() ? std::string()
                                                    : fmt::format(", caller: {}", pendingOps.front()->callerInfo));

    // 保存下一轮要发送的原操作指针。
    std::vector<Op *> remainingOps;
    // 同一目标在同一链版本上即使多项失败，本轮也只累计一次。
    std::unordered_set<TargetOnChain> failedTargets;
    // 成功目标单独去重，先尝试清除旧故障再登记本轮失败。
    std::unordered_set<TargetOnChain> succeededTargets;
    // 任一项提示路由过期时，为后续重试请求异步刷新。
    bool staleRoutingInfo = false;
    // 汇集本轮连接超时信号，轮末统一决定是否调整预算。
    bool hasConnectTimeout = false;

    {
      // 集中回收终止失败项的通道，离开此作用域后才更新目标故障表。
      auto chanBatch = chanAllocator_.batch();

      // Read quorum: count this round's usable successes before classifying failures, so
      // a success anywhere in the batch can release sibling failures from further retries.
      // 只有普通读直接携带共享的成功数量要求，其他操作跳过预统计。
      if constexpr (std::is_same_v<Op, ReadIO>) {
        // 先扫完本轮所有读，避免排在前面的失败看不到后面的成功。
        for (auto op : pendingOps) {
          // 只登记加入同组计数的成功读，计数器还会按预期标签过滤结果。
          if (op->quorum && op->success()) op->quorum->recordSuccess(op->result.etag);
        }
      }

      // 按本轮原顺序分类每个操作，下一轮保留可重试项的相对顺序。
      for (size_t opIndex = 0; opIndex < pendingOps.size(); opIndex++) {
        // 取回原对象，后续释放通道和写状态都会作用于调用方持有的操作。
        auto op = pendingOps[opIndex];
        XLOGF_IF(
            DBG5,
            op->failure(),
            "#{}/{} Failed {} operation {} with id {}, routing target: {}, fast retry/permanent err: {}/{}, status: {}",
            opIndex + 1,
            pendingOps.size(),
            nameof::nameof_short_type<Op>(),
            fmt::ptr(op),
            op->requestId,
            op->routingTarget,
            op->hasFastRetryError(),
            op->hasPermanentError(),
            op->status());

        // 失败项既要判断能否重试，也可能影响目标健康记录和整轮等待时间。
        if (op->failure()) {
          // Read quorum satisfied: the caller no longer needs this read — drop it from
          // the retry set like a permanent error, keeping the error of its last attempt.
          // 达标只影响是否再发，此项仍参与下方的故障统计和退避计算。
          bool abortedByQuorum = false;
          // 仅普通读检查同组成功数，组合读按自身聚合状态处理。
          if constexpr (std::is_same_v<Op, ReadIO>) {
            // 共享计数已达要求时无需补读此项，仍保留它最后一次失败的状态。
            abortedByQuorum = op->quorum && op->quorum->isSatisfied();
          }

          // 同组已满足、请求已取消或策略排除永久错误时，本项退出重试。
          if (abortedByQuorum || op->statusCode() == StorageClientCode::kRequestCanceled ||
              (!options.retry_permanent_error() && op->hasPermanentError())) {
            // 登记归还仍由该项占用的通道，不再为后续尝试保留编号。
            op->releaseChannel(chanBatch);
          } else {
            // 其余失败项进入下一轮，已有通道能否复用由具体发送路径决定。
            remainingOps.push_back(op);
          }

          // 只有通信、超时、远端读写或目标离线等暂不可用错误才计入目标故障。
          if (op->targetTempUnavailable())
            // 按目标号、链号和链版本去重，路由表换版但链版本不变时仍共用记录。
            failedTargets.emplace(op->routingTarget.targetInfo.targetId,
                                  op->routingTarget.chainId,
                                  op->routingTarget.chainVer);

          // 目标离线或路由版本不符都会置位，后续其他错误不会清除刷新需求。
          staleRoutingInfo |= (op->statusCode() == StorageClientCode::kTargetOffline ||
                               op->statusCode() == StorageClientCode::kRoutingVersionMismatch);
          // 快速重试错误把全轮剩余等待压到初始间隔的一半以内。
          if (op->hasFastRetryError()) waitTime = std::min(waitTime, options.init_wait_time().asMs() / 2);
          // 被同批其他操作连带中止时取消额外等待，让剩余项尽快重新分批。
          if (op->abortedByBatch()) waitTime = 0_ms;
          // 只要一项连接超时就记录信号，多项超时不会叠加倍数。
          if (op->connectTimeout()) hasConnectTimeout = true;
        // 成功项不再发送，但可作为目标已经恢复的证据。
        } else if (op->success()) {
          // 记录实际成功的目标和链版本，稍后按发送时间判断能否清除故障。
          succeededTargets.emplace(op->routingTarget.targetInfo.targetId,
                                   op->routingTarget.chainId,
                                   op->routingTarget.chainVer);
        }
      }
    }

    // 仅在首次检测到连接超时的轮次检查放宽策略。
    if (hasConnectTimeout && !requestTimeoutScaled) {
      // 读取本次调用合并后的连接超时放大倍数。
      auto multiplier = options.connect_timeout_multiplier();
      // 只有大于一的倍数才扩大预算，避免意外缩短重试时间。
      if (multiplier > 1) {
        // 同步放大初始、最大、总计和下一轮等待时间，不重置起点或重算本轮等待。
        backoffRetry.scaleTimeouts(multiplier);
        XLOGF(INFO,
              "Connect timeout detected, scaling retry timeouts by {}x for {} ops {}, user: {}/{}, usercall: #{}",
              multiplier,
              nameof::nameof_short_type<Op>(),
              fmt::ptr(&ops),
              requestCtx.userInfo.uid,
              requestCtx.userInfo.gid,
              requestCtx.userCallId);
      }
      // 即使倍数未启用也标记已检查，后续连接超时不再进入此分支。
      requestTimeoutScaled = true;
    }

    // Clear failure/cooldown state for targets that served an op successfully. Only clear if the
    // op was sent after the most recent failure: a stale success from an op dispatched before the
    // latest failure must not prove the target has recovered.
    // 遍历去重后的成功目标，尝试清除本轮开始前已经发生的故障。
    for (const auto &target : succeededTargets) {
      // Lock-free pre-check: the common all-healthy path must not take the segment lock
      // that erase_key_if acquires even for absent keys.
      // 无历史故障时直接跳过，避免健康目标也为条件删除取得分段锁。
      if (targetFailureState_.find(target) == targetFailureState_.end()) continue;

      // 在并发表的条件删除操作内重新检查当前值，防止预查后发生的新故障被误删。
      targetFailureState_.erase_key_if(target, [&](const TargetFailureState &state) {
        // 记录此前是否启动过冷却，用于区分普通计数清除和冷却解除日志。
        bool wasInCooldown = state.cooldownStartTimeMs != 0;
        // 只有最近失败严格早于本轮开始才认可恢复，同毫秒无法判定先后时保留故障。
        bool targetOk = state.lastFailTimeMs < sendTimeMs;
        const auto &[targetId, chainId, chainVer] = target;
        XLOGF_IF(INFO,
                 targetOk && wasInCooldown,
                 "Cleared cooldown state of storage target {} on {}@{} after success",
                 targetId,
                 chainId,
                 chainVer);
        // 谓词为真才删除整条记录，同时清零失败计数和冷却历史。
        return targetOk;
      });
    }

    // 从客户端重试配置读取触发目标冷却所需的连续失败次数。
    auto maxFailures = requestCtx.clientConfig.retry().max_failures_before_failover();
    // 暂存本轮新进入或重新进入冷却的键，解锁后再逐个记录。
    std::vector<TargetOnChain> cooldownTargets;

    // 没有暂不可用的目标时跳过取时和失败更新锁。
    if (!failedTargets.empty()) {
      // 为本轮去重后的失败目标统一取纪元毫秒时间，便于与成功轮次比较。
      auto nowMs = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::milliseconds>(UtcClock::now().time_since_epoch()).count());
      // 串行化各轮失败计数的读取、递增和写回，防止两个发送协程覆盖彼此的增量。
      std::lock_guard lock(targetFailureMutex_);
      // 每个目标和链版本组合只更新一次，成功清理已在本轮失败登记前完成。
      for (const auto &target : failedTargets) {
        // 取当前累计值，成功条件删除可能已移除旧记录。
        auto stateIter = targetFailureState_.find(target);
        // 首次失败从全零状态起步，已有记录则复制后统一更新。
        TargetFailureState state = stateIter == targetFailureState_.end() ? TargetFailureState{} : stateIter->second;
        // 增加一次连续失败，尚未达到阈值时也保留这一进度。
        state.consecutiveFailures++;
        // 取较晚时间，避免先取时却后拿锁的协程把最近失败时间倒退。
        state.lastFailTimeMs = std::max(state.lastFailTimeMs, nowMs);
        // 达到阈值且时间晚于上次窗口起点才启动或重启冷却。
        if (state.consecutiveFailures >= maxFailures && state.cooldownStartTimeMs < nowMs) {
          // Start a (re-)cooldown: as long as the target keeps crossing the failure
          // threshold, it re-enters the fixed cooldown window.
          // 触发一次后重新计数，后续失败需再次达到阈值才能重启窗口。
          state.consecutiveFailures = 0;
          // 将本轮时间设为固定冷却窗口的起点，供下次选路判断是否避开。
          state.cooldownStartTimeMs = nowMs;
          // 保留本次发生窗口变化的目标，避免在失败更新锁内输出日志。
          cooldownTargets.push_back(target);
        }
        // 无论是否触发冷却都发布最新计数和时间，供并发选路读取。
        targetFailureState_.insert_or_assign(target, state);
      }
    }

    // 释放失败更新锁后逐个记录本轮触发冷却的目标。
    for (const auto &cooldownTarget : cooldownTargets) {
      const auto &[targetId, chainId, chainVer] = cooldownTarget;
      XLOGF(INFO,
            "Cannot access storage target {} on {}@{} during processing of {} {}/{} ops {}, "
            "user: {}/{}, usercall: #{}",
            targetId,
            chainId,
            chainVer,
            nameof::nameof_short_type<Op>(),
            pendingOps.size(),
            ops.size(),
            fmt::ptr(&ops),
            requestCtx.userInfo.uid,
            requestCtx.userInfo.gid,
            requestCtx.userCallId);
    }

    // 无需再发送时结束，即便部分操作因永久错误或取消退出也会走此分支。
    if (remainingOps.empty()) {
      XLOGF_IF(INFO,
               retryCount > 0,
               "All {} {}/{} pending ops {} processed after #{} retries, elapsed time: {}, user: {}/{}, usercall: #{}",
               nameof::nameof_short_type<Op>(),
               pendingOps.size(),
               ops.size(),
               fmt::ptr(&ops),
               retryCount,
               backoffRetry.getElapsedTime(),
               requestCtx.userInfo.uid,
               requestCtx.userInfo.gid,
               requestCtx.userCallId);
      // 返回外层按原操作结果收集失败，重试循环结束不代表全部成功。
      co_return;
    }

    // 此处统计待重试项，休眠后预算用尽时它们不会真正发出。
    reportNumRetriedOps(remainingOps, requestCtx);
    // 用本轮筛出的指针替换待发集合，原数组及其中结果保持原位。
    pendingOps.swap(remainingOps);

    // 从扣除耗时并按错误类型缩短后的间隔开始计算实际休眠。
    auto sleepTime = waitTime;
    // 零或一毫秒保持原值，更长的间隔才加入随机抖动。
    if (sleepTime.count() > 1)
      // 从向下取整的一半到完整间隔之间随机取整毫秒，分散同时失败的请求。
      sleepTime = std::chrono::milliseconds(folly::Random::rand64(sleepTime.count() / 2, sleepTime.count() + 1));
    // 预先递增下一轮编号，下一次发送时同步给请求上下文。
    retryCount++;
    XLOGF(INFO,
          "Waiting {} before #{} retrying {} {}/{} remaining ops {}, elapsed time: {}, user: {}/{}, usercall: #{}",
          sleepTime,
          retryCount,
          nameof::nameof_short_type<Op>(),
          pendingOps.size(),
          ops.size(),
          fmt::ptr(&ops),
          backoffRetry.getElapsedTime(),
          requestCtx.userInfo.uid,
          requestCtx.userInfo.gid,
          requestCtx.userCallId);

    // 仅还有待重试项且观察到路由过期迹象时请求刷新。
    if (staleRoutingInfo)
      // 非强制异步触发可与已有刷新合并，这里不等待新版路由发布。
      co_await mgmtdClient_.refreshRoutingInfo(/*force=*/false, "storage_client_retry", /*async=*/true);
    // 退避休眠在发送回调的异常捕获范围外，此处取消会向调用方传播。
    if (sleepTime.count() > 0) co_await folly::coro::sleep(sleepTime);
  }
}

}  // namespace hf3fs::storage::client
