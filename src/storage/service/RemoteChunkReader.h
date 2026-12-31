#pragma once

#include <folly/Utility.h>
#include <vector>

#include "common/net/ib/RDMABuf.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage {

// 远端存储客户端及其配置由服务组件统一持有。
struct Components;

// 为复制写把多个源区间按序读到目标缓冲区，并校验源版本。
class RemoteChunkReader {
 public:
  // 借用所在服务的组件集合，无需为每次复制创建客户端。
  RemoteChunkReader(Components &components)
      : components_(components) {}

  // 客户端由外层管理，读取器本身没有独立的启动任务。
  Result<Void> init() { return Void{}; }

  // 置位后新读直接被拒，已进入批读的请求由客户端在发包前查询取消状态。
  void beforeStop() { stopped_ = true; }

  // 请求上下文通过此查询把服务停止状态传给远端客户端。
  bool isStopped() const { return stopped_; }

  // 此处不等待网络请求，外层负责客户端和在途协程的收尾。
  Result<Void> stopAndJoin() { return Void{}; }

  // 源区间总字节数须等于目标视图长度，成功返回按序合并的校验信息，失败时缓冲区可能已部分改写。
  CoTryTask<ChecksumInfo> read(const net::RDMABuf &buf,
                               std::span<const SourceChunk> chunks,
                               ServiceRequestContext &requestCtx);

 private:
  // 追踪读取器对象的生存期，便于对照服务启停。
  ConstructLog<"storage::RemoteChunkReader"> constructLog_;
  // 读取时借用共享客户端和补零所用的校验算法配置。
  Components &components_;
  // 停服入口与客户端的取消检查跨线程共享此标志。
  std::atomic<bool> stopped_ = false;
};

}  // namespace hf3fs::storage