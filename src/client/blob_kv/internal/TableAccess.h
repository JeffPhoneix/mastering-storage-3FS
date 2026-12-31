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
    // 先检查状态和命中标志，整值读取命中后再按下方标志选择数据来源。
    lib::GetResult result;
    // The value was read into the buffer attached by `PreparedBatchGet::setOutputBuffer`; `result.data` is empty.
    // 仅为真时才能使用外部缓冲区，缺块后若读到替代值，标志为假且值在 result.data 中。
    bool readIntoOutputBuffer = false;
  };

  // 查键后可按 valueSize 返回的非零字节数绑定可写缓冲区，长度不符只让该项报 kInvalidArg。
  /// `Table::batchGet` in two steps, for callers that allocate value buffers on their own
  /// thread between the SSD lookup and the HDD read. See `Client::prepareBatchGet`.
  static PreparedBatchGet prepareBatchGet(const lib::Table &table,
                                          // 请求下标贯穿查键、绑定缓冲区和最终结果，非法键也保留对应的错误位置。
                                          std::span<const lib::GetRequest> reqs,
                                          // 为真时只取元数据，不为值安排后续磁盘读取。
                                          bool metaOnly,
                                          // 缺省或零取默认微秒数，再按上限裁剪，两阶段之间分配缓冲区也消耗预算。
                                          std::optional<uint64_t> timeoutUs);
  // 用原表完成计划并保持所附缓冲区有效直到返回，计划可能借用表配置，入口不核对归属。
  // 无 HDD 读计划时在调用线程收尾，否则等待读块，仅对外置值的 kChunkNotFound 复查一次键记录。
  static std::vector<GetResult> finishBatchGet(const lib::Table &table, PreparedBatchGet prepared);
};

}  // namespace hf3fs::blob_kv::internal
