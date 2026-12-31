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
  // 引擎未标明来源时，不能仅凭校验不符将磁盘下线。
  Unknown = 0,
  // 写入的数据与请求携带的校验值不符，按写入校验失败上报。
  IncomingWrite = 1,
  // 写时复制读出的旧数据校验失败，非故障注入路径会据此下线同盘目标。
  StoredDataRead = 2,
};

// 同一次更新可能先读旧块再写新数据，保留出错方向供错误码转换。
enum class UpdateIoErrorSource : uint8_t {
  // 没有可识别的来源时沿用引擎给出的错误码。
  Unknown = 0,
  // 实际写入失败，保留块写失败的分类。
  Write = 1,
  // 更新过程中读取原数据失败，块写失败码会被改为块读失败码。
  StoredDataRead = 2,
};

// 任务通过共享指针持有目标，具体引擎调用由目标实现。
class StorageTarget;

// 每个批内操作保留一个上下文，把本地更新得到的写块带过转发阶段直至提交或丢弃。
struct CommitContext {
  // 先记下块键、删除标记和本地版本，转发后再据后继结果核对提交版本。
  CommitIO commitIO{};
  // 持有引擎返回的待提交写块，尚未移交的指针由持有者析构时归还引擎。
  ChunkHolder chunk{};
  // 记录本地写缓冲区供后继拉取的远端描述符，缓冲区寿命仍由上游保证。
  net::RDMARemoteBuf remoteBuf{};
  // Read locks retain their result position without owning a chunk to persist or commit.
  // 读锁项只占用批内结果位置，持久化和提交都要跳过它的空写块。
  bool isReadLock = false;
  // 按请求顺序持有后续上下文，使转发结果和提交结果能逐项配对。
  std::shared_ptr<CommitContext> next;
};

// 调用协程持有任务并等待完成，工作线程借用任务指针回填当前阶段的结果。
class UpdateJob {
 public:
  // 普通更新用 None，转发前用 Persist 记录待提交写入，成功后用 Commit 提交，特定拒绝走 Discard。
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
  // 允许远端块读取完成后把实际校验值补入单节点更新副本。
  auto &updateIO() { return updateIO_; }
  // 批量写库和丢弃都从该引用开始遍历本请求的上下文。
  auto &commitCtx() const { return commitctx_; }
  // 取链首的提交参数，普通提交用其中的链版本标记本任务的写块。
  auto &commitIO() const { return commitctx_.commitIO; }
  // 让引擎把更新成功后返回的写块交给上游上下文保管。
  auto &chunkHolder() { return commitctx_.chunk; }
  // 提供本阶段的选项副本，用于构造引擎请求及识别同步写。
  auto &options() { return options_; }
  // 执行方填入结果，等待方在完成通知后读取长度、版本或错误。
  auto &result() { return result_; }
  // 入队前借此传入数据地址，执行后借此读取引擎报告的错误来源。
  auto &state() { return state_; }
  // 为引擎更新请求或最终提交的写块选择链版本，区别于块自身的更新版本。
  ChainVer commitChainVer() const {
    // 同步复制需保留指定的提交链版本，优先级高于本次路由和转发结果。
    if (options_.isSyncing) {
      // 直接沿用同步选项中的版本，更新和提交走同一规则。
      return options_.commitChainVer;
    // 普通提交发生在转发之后，此时上下文已记录后继返回或链尾选定的版本。
    } else if (type() == UpdateType::COMMIT) {
      // 同一任务内的提交项共用链首记录的链版本。
      return commitIO().commitChainVer;
    } else {
      // 普通更新尚未转发，使用请求定位该块时携带的链版本。
      return updateIO_.key.vChainId.chainVer;
    }
  }

  // 入队后等待本阶段发出完成信号，等待期间协程帧仍持有任务。
  CoTask<void> complete() const { co_await baton_; }
  // 单项更新和丢弃用此入口发布长度或错误，绕过磁盘时也可由调用方直接完成。
  void setResult(Result<uint32_t> result) {
    // 只替换首项的长度或错误，保留引擎已填的版本、校验值和后续结果。
    result_.lengthInfo = std::move(result);
    // 结果写完才通知等待者，唤醒后调用方即可取走结果并销毁任务。
    baton_.post();
  }

  // 批量写库已逐项填好结果链，只需通知等待者，不能再改写首项状态。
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
  // 普通更新返回单项结果，批量写库按上下文顺序在此构造结果链。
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
