#pragma once

#include <cstdint>
#include <folly/experimental/coro/Baton.h>

#include "chunk_engine/src/cxx.rs.h"
#include "fbs/storage/Common.h"
#include "storage/service/BufferPool.h"
#include "storage/store/ChunkHolder.h"

namespace hf3fs::storage {

// 块引擎通过这些数值标明哪份数据校验失败，存储服务据此区分来包问题和本盘读错。
enum class UpdateChecksumMismatchSource : uint8_t {
  // 来源不明时按写校验事件分类，单凭这次校验不符不会下线磁盘。
  Unknown = 0,
  // 传入数据与请求校验值不符时也返回 kChecksumMismatch，需靠来源与旧块校验失败区分。
  IncomingWrite = 1,
  // 写时复制读出的旧数据校验失败，非故障注入路径会据此下线同盘目标。
  StoredDataRead = 2,
};

// 同一次更新可能先读旧块再写新数据，保留出错方向供错误码转换。
enum class UpdateIoErrorSource : uint8_t {
  // 没有可识别的来源时沿用引擎给出的错误码。
  Unknown = 0,
  // 写数据出错时无需把 kChunkWriteFailed 改判为读失败。
  Write = 1,
  // 更新过程中读取原数据失败，块写失败码会被改为块读失败码。
  StoredDataRead = 2,
};

// 任务通过共享指针持有目标，具体引擎调用由目标实现。
class StorageTarget;

// handleUpdate 为每项预留上下文，收齐并发更新结果后按请求顺序串联，供整批暂存、转发和提交。
struct CommitContext {
  // commitVer 先取本地更新版本，有后继且转发成功时改填后继提交版本，再与本地结果核对。
  CommitIO commitIO{};
  // 暂存只借用写块，提交或丢弃会移交所有权，提前返回时由 ChunkHolder 归还尚未移交的写块。
  ChunkHolder chunk{};
  // 记录本地写缓冲区供后继拉取的远端描述符，缓冲区寿命仍由上游保证。
  net::RDMARemoteBuf remoteBuf{};
  // Read locks retain their result position without owning a chunk to persist or commit.
  // 读锁在 doUpdate 中直接返回零，批写时仍为它构造结果，避免后续写项与转发结果错位。
  bool isReadLock = false;
  // 单项更新期间为空，拼接后由链首依次持有后续节点。
  std::shared_ptr<CommitContext> next;
};

// 调用协程持有任务并等待完成，工作线程借用任务指针回填当前阶段的结果。
class UpdateJob {
 public:
  // None 执行单块更新，Persist 暂存整批候选，转发结果通过检查后走 Commit，特定拒绝走 Discard。
  enum class MetadataOp : uint8_t { None, Persist, Commit, Discard };

  // 为单个更新节点建任务，批内各节点可并发执行并分别填充自己的提交上下文。
  UpdateJob(ServiceRequestContext &requestCtx,
            const UpdateIO &updateIO,
            CommitContext &commitCtx,
            const UpdateOptions &options,
            std::shared_ptr<StorageTarget> target)
      // 借用这次请求的标识和调试开关，供引擎记录请求来源和目标判断是否上报异常。
      : requestCtx_(requestCtx),
        // 保留原操作类型，使普通更新能从自己的块键取得链版本。
        type_(updateIO.updateType),
        // 接管传入的共享引用，排队期间仍能访问选定的目标。
        target_(std::move(target)),
        // 直接关联上游为此节点预留的写块位置，完成后由上游串成链表。
        commitctx_(commitCtx),
        // 按值保存本次更新的同步标志和指定链版本。
        options_(options) {
    // 只复制当前节点的字段，避免每个并发任务都携带余下的请求链。
    copyExceptNext(updateIO_, updateIO);
  }

  // 复用整条提交上下文链创建后续阶段任务，调用方省略操作时执行最终提交。
  UpdateJob(ServiceRequestContext &requestCtx,
            CommitContext &commitCtx,
            const UpdateOptions &options,
            std::shared_ptr<StorageTarget> target,
            MetadataOp op = MetadataOp::Commit)
      : requestCtx_(requestCtx),
        // 后续阶段统一使用提交类型，取链版本时无需访问普通更新载荷。
        type_(UpdateType::COMMIT),
        // 另存具体阶段，便于队列将丢弃操作与两种批量写库操作分开。
        metadataOp_(op),
        // 保留本阶段使用的目标，按它的磁盘下标选择引擎队列。
        target_(std::move(target)),
        // 借用链首以便逐项访问原写块，持久化完成后上游还要用它转发。
        commitctx_(commitCtx),
        // 复制选项以便同步任务在最终提交时仍使用指定的链版本。
        options_(options) {}

  // 引擎从原请求取得客户端和请求标识，错误上报也使用其中的故障注入标志。
  auto &requestCtx() { return requestCtx_; }
  // 提供阶段对应的操作类型，供链版本选择逻辑区分更新与提交。
  auto type() const { return type_; }
  // 工作线程按该值决定执行更新、批量写库还是丢弃。
  auto metadataOp() const { return metadataOp_; }
  // 借用任务持有的目标引用，供队列定位磁盘和工作线程调用存储接口。
  auto &target() const { return target_; }
  // 从源块取数后，doUpdate 将校验值同时写回转发用的原请求和本地引擎读取的副本。
  auto &updateIO() { return updateIO_; }
  // 批量写库和丢弃都从该引用开始遍历本请求的上下文。
  auto &commitCtx() const { return commitctx_; }
  // 取链首的提交参数，普通提交用其中的链版本标记本任务的写块。
  auto &commitIO() const { return commitctx_.commitIO; }
  // 让引擎把更新成功后返回的写块交给上游上下文保管。
  auto &chunkHolder() { return commitctx_.chunk; }
  // 提供本阶段的选项副本，用于构造引擎请求及识别同步写。
  auto &options() { return options_; }
  // 引擎写成功返回请求字节数，截断和扩展返回调整后的块长，失败原因也由 lengthInfo 携带。
  auto &result() { return result_; }
  // 入队前借此传入数据地址，执行后借此读取引擎报告的错误来源。
  auto &state() { return state_; }
  // 为引擎更新请求或最终提交的写块选择链版本，区别于块自身的更新版本。
  ChainVer commitChainVer() const {
    // 同步复制即使指定零也直接取选项值，不在这里回退到当前路由版本。
    if (options_.isSyncing) {
      // 本地更新和最终提交都走这一分支。
      return options_.commitChainVer;
    // 普通提交发生在转发之后，此时上下文已记录后继返回或链尾选定的版本。
    } else if (type() == UpdateType::COMMIT) {
      // 即使首项是读锁，同一任务的所有写块也取链首记录的链版本。
      return commitIO().commitChainVer;
    } else {
      // 普通更新尚未转发，使用请求定位该块时携带的链版本。
      return updateIO_.key.vChainId.chainVer;
    }
  }

  // 只等待本阶段的结果就绪，唤醒后还要检查 lengthInfo 才知道是否成功。
  CoTask<void> complete() const { co_await baton_; }
  // 单项更新和丢弃用此入口发布长度或错误，绕过磁盘时也可由调用方直接完成。
  void setResult(Result<uint32_t> result) {
    // 只替换首项的长度或错误，保留引擎已填的版本、校验值和后续结果。
    result_.lengthInfo = std::move(result);
    // 结果写完才通知等待者，唤醒后调用方即可取走结果并销毁任务。
    baton_.post();
  }

  // commitChunks 在整批结果链都填好后逐个通知，批写失败也要唤醒每个等待者。
  void wakeUp() { baton_.post(); }

 protected:
  // 请求上下文归外层调用所有，必须覆盖工作线程使用任务的整个时段。
  ServiceRequestContext &requestCtx_;
  // 普通任务保存原更新类型，后续阶段统一标记为 COMMIT。
  UpdateType type_;
  // 默认走普通更新路径，只有显式的后续阶段才需要处理写块链。
  MetadataOp metadataOp_ = MetadataOp::None;
  // 此共享引用延长目标对象寿命，目标内部引用的磁盘引擎由 StorageTargets 管理。
  std::shared_ptr<StorageTarget> target_;
  // 单个更新的参数副本，后续元数据阶段改用提交上下文。
  UpdateIO updateIO_;
  // 普通更新引用单个节点，后续任务引用已按请求顺序拼好的链首。
  CommitContext &commitctx_;
  // 保留调用时的选项快照，避免工作线程依赖外部选项对象的寿命。
  UpdateOptions options_;
  // 暂存和提交按上下文顺序构造结果链，提交成功项的零占位由 handleUpdate 换回本地更新长度。
  IOResult result_;
  // 每个任务独用一次完成通知，入队释放的队列信号量不能替代它。
  folly::coro::Baton baton_;
  // 跨越入队和完成通知传递本地数据指针与诊断信息，这些字段不随结果链转发。
  struct State {
    // 借用内联字节或本地 RDMA 缓冲区首地址，无写入载荷时可为空。
    const uint8_t *data = nullptr;
    // 从引擎输出解码，供目标上报校验事件和上游判断是否下线磁盘。
    UpdateChecksumMismatchSource checksumMismatchSource = UpdateChecksumMismatchSource::Unknown;
    // 来源明确时保存转换回服务端表示的预期 CRC32C，供失败事件对照。
    ChecksumInfo checksumMismatchExpected{};
    // 记录同一次校验实际算出的 CRC32C，便于定位来包或旧数据损坏。
    ChecksumInfo checksumMismatchActual{};
    // 引擎返回错误后用于识别更新中发生的旧数据读取失败。
    UpdateIoErrorSource ioErrorSource = UpdateIoErrorSource::Unknown;
  } state_;
};

}  // namespace hf3fs::storage
