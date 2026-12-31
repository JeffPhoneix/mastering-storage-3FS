#pragma once

#include <folly/logging/xlog.h>
#include <utility>

#include "common/utils/Status.h"

namespace hf3fs::blob_kv {

/// Strong dispatch boundary for batched operations.
///
/// resolved() means every covered item has a terminal per-item result, whether
/// successful or failed. notDispatched(error) proves that no covered item was
/// submitted. Outcome-unknown execution is intentionally not representable;
/// add an explicit state before using this type with a lower layer that cannot
/// make one of these two guarantees.
// 记录本轮覆盖的操作是否已有逐项结论，供缓冲区轮次决定能否推进。
class DispatchResult {
 public:
  // 两种状态都要求调用方能确定本轮的提交情况，无法表达执行结果未知。
  enum class State {
    // 所有项已有终态，具体读写错误保留在各自的结果槽中。
    kResolved,
    // 本轮没有任何项提交，已完成的前几轮仍然有效。
    kNotDispatched,
  };

  // 空批次或逐项回填完毕后返回，批级成功不保证每项成功。
  static DispatchResult resolved() { return DispatchResult(State::kResolved, Status::OK); }

  // 只有确认整轮都未提交时才能把共同失败原因交给上层。
  static DispatchResult notDispatched(Status error) {
    // 传入成功状态会丢失停止派发的原因，按契约违例终止进程。
    XLOGF_IF(FATAL, error.isOK(), "DispatchResult::notDispatched requires an error");
    // 将错误移入结果对象，使其在派发协程返回后仍然有效。
    return DispatchResult(State::kNotDispatched, std::move(error));
  }

  // 返回真时可以消费每一项的结果，包括短读等失败。
  bool isResolved() const { return state_ == State::kResolved; }
  // 返回真时分轮执行器保留已完成前缀并停止领取下一轮。
  bool isNotDispatched() const { return state_ == State::kNotDispatched; }

  // 借用未提交原因，跨越本对象生命周期保存时需复制。
  const Status &error() const {
    // 已决批次没有统一错误，误取会触发致命检查。
    XLOGF_IF(FATAL, !isNotDispatched(), "resolved dispatch has no batch error");
    // 返回对象内部持有的状态，避免再次复制错误消息。
    return status_;
  }

 private:
  // 通过私有构造限制状态与错误码的组合，由两个工厂负责配对。
  DispatchResult(State state, Status status)
      : state_(state),
        status_(std::move(status)) {}

  // 此标记决定上层应查看逐项结果还是批级错误。
  State state_;
  // 仅未提交状态携带失败原因，已决状态固定保存成功码。
  Status status_;
};

}  // namespace hf3fs::blob_kv
