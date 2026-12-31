#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "client/blob_kv/BlobKVClient.h"
#include "client/blob_kv/lib/BlobKvLib.h"

namespace hf3fs::blob_kv::internal {

// 借助表的友元权限把内部两阶段读取暴露给仓内代码，沿用表所属的运行时。
/// In-tree entry points on a `lib::Table` that are not part of the SDK; never installed.
struct TableAccess {
  // 每个请求位置同时返回公开结果和值实际写入的位置。
  struct GetResult {
    // 状态、命中标志和元数据沿用公开接口的语义，未附加缓冲区时可从这里取值。
    lib::GetResult result;
    // The value was read into the buffer attached by `PreparedBatchGet::setOutputBuffer`; `result.data` is empty.
    // 仅最终命中且确实写入外部缓冲区时为真，缺块重读可能改用结果自带的数据。
    bool readIntoOutputBuffer = false;
  };

  // 先查键记录并保留逐项结果，调用方可按各项逻辑长度分配缓冲区。
  /// `Table::batchGet` in two steps, for callers that allocate value buffers on their own
  /// thread between the SSD lookup and the HDD read. See `Client::prepareBatchGet`.
  static PreparedBatchGet prepareBatchGet(const lib::Table &table,
                                          // 请求下标贯穿查键、绑定缓冲区和最终结果，非法键也保留对应的错误位置。
                                          std::span<const lib::GetRequest> reqs,
                                          // 为真时只取元数据，不为值安排后续磁盘读取。
                                          bool metaOnly,
                                          // 超时按微秒计，省略或零采用默认值并受上限约束，两阶段共用截止时间。
                                          std::optional<uint64_t> timeoutUs);
  // 保持原表及所附缓冲区有效直到返回，无待取数据块时本地收尾，否则等待读块和必要的重读。
  static std::vector<GetResult> finishBatchGet(const lib::Table &table, PreparedBatchGet prepared);
};

}  // namespace hf3fs::blob_kv::internal
