#include "StatusCodeConversion.h"

namespace hf3fs {

// 将单次操作的失败转换为存储客户端可判定的编号，换码由 Status 保留原始诊断。
Status StatusCodeConversion::convertToStorageClientCode(Status status) {
  // 优先识别具有明确处置方式的公共、通信和存储错误。
  switch (status.code()) {
    // 参数错误归为永久失败，原样重发不会改变输入。
    case StatusCode::kInvalidArg:
      return status.convert(StorageClientCode::kInvalidArg);
    // 服务端只读时终止本次写重试，文件系统仍可识别只读限制。
    case StatusCode::kReadOnlyMode:
      return status.convert(StorageClientCode::kReadOnlyServer);
    // 客户端等待请求超时属于暂时不可用，不能由此断定远端是否已执行。
    case RPCCode::kTimeout:
      return status.convert(StorageClientCode::kTimeout);
    // 单列建连超时，便于和发出请求后的等待超时区分。
    case RPCCode::kConnectTimeout:
      return status.convert(StorageClientCode::kConnectTimeout);
    // 发送失败归入通信故障，保留原码供定位失败阶段。
    case RPCCode::kSendFailed:
    // 建连失败与发送失败共用暂时不可用策略。
    case RPCCode::kConnectFailed:
    // 连接层可换套接字重试的错误在操作层统一按通信故障处理。
    case RPCCode::kConnectRetryable:
    // 服务端拒收请求也进入通信错误分支。
    case RPCCode::kRequestRefused:
    // 排队时已过期的请求被服务端拒绝执行，区别于客户端本地计时到期。
    case RPCCode::kRequestExpired:
      return status.convert(StorageClientCode::kCommError);
    // 请求校验失败归为协议不匹配，存储客户端将其视为永久错误。
    case RPCCode::kVerifyRequestFailed:
    // 响应校验失败同样无法向调用方交付可信结果。
    case RPCCode::kVerifyResponseFailed:
      return status.convert(StorageClientCode::kProtocolMismatch);
    // 块元数据缺失映射为块不存在，读取方可据此单独处理缺块。
    case StorageCode::kChunkMetadataNotFound:
      return status.convert(StorageClientCode::kChunkNotFound);
    // 打开块失败与实际读写失败统一报告远端输入输出错误。
    case StorageCode::kChunkOpenFailed:
    // 远端读取失败不能当成块不存在。
    case StorageCode::kChunkReadFailed:
    // 远端写入失败也进入暂时不可用分类。
    case StorageCode::kChunkWriteFailed:
      return status.convert(StorageClientCode::kRemoteIOError);
    // 校验不一致属于永久错误，不能把收到的数据作为成功结果。
    case StorageCode::kChecksumMismatch:
      return status.convert(StorageClientCode::kChecksumMismatch);
    // 复制链版本不符转换为路由版本错误，供客户端快速重试。
    case StorageCode::kChainVersionMismatch:
      return status.convert(StorageClientCode::kRoutingVersionMismatch);
    // 块尚未提交时可以快速重试，区别于元数据缺失。
    case StorageCode::kChunkNotCommit:
      return status.convert(StorageClientCode::kChunkNotCommit);
    // 更新通道锁未取得时报告资源忙，由操作层决定后续调度。
    case StorageCode::kChannelIsLocked:
      return status.convert(StorageClientCode::kResourceBusy);
    // 对象标记不满足条件，保留独立编号以终止原条件下的重试。
    case StorageCode::kChunkETagMismatch:
      return status.convert(StorageClientCode::kChunkETagMismatch);
    // 块内容比对失败与传输校验和错误分开报告。
    case StorageCode::kChunkDataMismatch:
      return status.convert(StorageClientCode::kChunkDataMismatch);
    // 访问时间条件已变化，原条件操作按永久失败处理。
    case StorageCode::kChunkAccessTimestampMismatch:
      return status.convert(StorageClientCode::kChunkAccessTimestampMismatch);
    // 批内其他项失败导致本项中止，不能将此标志当成首个根因。
    case StorageCode::kAbortedByBatch:
      return status.convert(StorageClientCode::kAbortedByBatch);
    // 已存在的块使条件创建失败，客户端无需重复同一创建。
    case StorageCode::kChunkAlreadyExists:
      return status.convert(StorageClientCode::kChunkAlreadyExists);
    // 目标离线属于暂时不可用，保留目标级故障信息。
    case StorageCode::kTargetOffline:
      return status.convert(StorageClientCode::kTargetOffline);
    // 访问控制拒绝必须保留永久失败语义，避免落入普通服务端错误。
    case StatusCode::kAccessDenied:
      return status.convert(StorageClientCode::kAccessDenied);
  }

  // 已经是客户端编号时不要再换码或重复追加原码说明。
  if (StatusCode::typeOf(status.code()) == StatusCodeType::StorageClient) {
    // 直接交回状态，保留已有消息和载荷。
    return status;
  } else {
    // 其余编号统一归为服务端错误，裸状态误传成功码也会落到这里。
    return status.convert(StorageClientCode::kServerError);
  }
}

}  // namespace hf3fs
