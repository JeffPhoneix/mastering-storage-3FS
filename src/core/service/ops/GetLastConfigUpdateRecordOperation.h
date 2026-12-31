#pragma once

#include "common/app/ApplicationBase.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 查询配置管理器最近记下的一次更新结果，直接热更新只重算配置状态，不改写这条记录。
struct GetLastConfigUpdateRecordOperation
    : ServiceOperationWithMetric<"CoreService", "GetLastConfigUpdateRecord", "op"> {
  // 协议只带占位字段，查询范围固定为当前进程，不能按版本筛选。
  GetLastConfigUpdateRecordReq req;

  // 按 CoreService 的统一调用方式接收请求副本，读取记录时无需解析参数。
  explicit GetLastConfigUpdateRecordOperation(GetLastConfigUpdateRecordReq r)
      : req(std::move(r)) {}

  // 日志用查询操作名标识本次读取，记录中的描述属于此前的更新。
  String toStringImpl() const final { return "GetLastConfigUpdateRecord"; }

  // 查询成功时也可能没有记录，已有记录的 result 则可能表示更新失败。
  CoTryTask<GetLastConfigUpdateRecordRsp> handle() {
    // 与写记录的更新路径共用 appMutex，在锁内一起复制更新时间、状态和描述。
    auto res = ApplicationBase::getLastConfigUpdateRecord();
    // 保留 record 的可选语义，客户端可将缺失值显示为 N/A。
    co_return GetLastConfigUpdateRecordRsp::create(std::move(res));
  }
};

}  // namespace hf3fs::core
