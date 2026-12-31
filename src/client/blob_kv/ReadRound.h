#pragma once

#include <span>
#include <vector>

#include "client/blob_kv/ChunkStore.h"
#include "client/blob_kv/ReadBinPacker.h"
#include "client/blob_kv/ReadPlanner.h"
#include "common/utils/Result.h"

namespace hf3fs::blob_kv {

// 一轮读持有临时注册内存和指向其中的操作，跨轮结果留在外部请求中。
/// One buffer round of physical reads.
///
/// This is the ownership boundary between the two read buffer lifetimes:
/// - scratchBuffers_ owns the registered buffers only until HDD dispatch and
///   commit finish;
/// - ReadRequestRuntime owns logical outputs across all rounds.
///
/// partIndices_[i] maps ops_[i] back to the outer ReadPartPlan whose bytes are
/// committed into the logical output after a successful physical read.
class ReadRound {
 public:
  // 本轮只取连续几个箱，仍须传入完整片段表，构造失败时执行方会改写整批结果。
  static Result<ReadRound> create(std::span<const ReadPartPlan> parts,
                                  std::span<const ReadBinPlan> bins,
                                  std::vector<net::RDMABuf> scratchBuffers,
                                  std::vector<ReadRequestRuntime> &requests,
                                  GetResults &results);

  // 供批量读原位回填每项状态和校验值，视图只在本轮存活时有效。
  std::span<ChunkStore::ReadOpBuf> ops() { return ops_; }
  // 供 ChunkStore 在派发前按本轮缓冲区下标检查每个接收区间。
  std::span<storage::client::IOBuffer> scratchBuffers() { return scratchBuffers_; }
  // 所有槽位都因先前错误被跳过时，调用方无需发起存储读。
  bool empty() const { return ops_.empty(); }

  // 整轮未派发时保留每个请求的首错，返回受影响的物理操作数。
  /// Resolve a top-level not-dispatched error into per-request failures.
  /// Returns the number of physical operations affected for metrics.
  size_t failAll(std::span<const ReadPartPlan> parts, const Status &status, GetResults &results) const;

  // 仅在批量读已给出逐项结果时调用，按操作数组顺序保留每个请求的首错。
  /// Commit successful scratch ranges into cross-round logical outputs and
  /// record per-request failures. Returns one status code per failed physical
  /// operation for the caller's metrics.
  std::vector<status_code_t> commit(std::span<const ReadPartPlan> parts,
                                    std::vector<ReadRequestRuntime> &requests,
                                    GetResults &results);

 private:
  // 每个元素接管一块注册内存，提交结束后随本轮析构释放。
  std::vector<storage::client::IOBuffer> scratchBuffers_;
  // 操作里的目标指针借用本轮缓冲区，由批量读写入数据和状态。
  std::vector<ChunkStore::ReadOpBuf> ops_;
  // 与操作数组等长，保存跳过失败请求后仍能定位原片段的下标。
  std::vector<size_t> partIndices_;
};

}  // namespace hf3fs::blob_kv
