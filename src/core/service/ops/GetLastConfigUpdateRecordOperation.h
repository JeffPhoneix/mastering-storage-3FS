#pragma once

#include "common/app/ApplicationBase.h"
#include "core/utils/ServiceOperation.h"
#include "fbs/core/service/Rpc.h"

namespace hf3fs::core {

// 查询最近一次配置推送的处理结果，拒收也会覆盖旧记录，直接调用 HotUpdateConfig 则保留原记录。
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
    // 与推送路径共用 appMutex，一起复制本进程记录结果时的 UTC 时间、状态和来源描述。
    auto res = ApplicationBase::getLastConfigUpdateRecord();
    // 直接读取进程内的配置管理器，无需当前应用提供配置，尚无推送记录时返回空的 record。
    co_return GetLastConfigUpdateRecordRsp::create(std::move(res));
  }
};

}  // namespace hf3fs::core
