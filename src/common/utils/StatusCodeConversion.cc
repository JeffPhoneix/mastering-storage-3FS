#include "StatusCodeConversion.h"

namespace hf3fs {

// 此处只决定单次操作的错误码，sendOpsWithRetry 再按取消状态、永久错误重试开关和剩余预算筛选待发项。
Status StatusCodeConversion::convertToStorageClientCode(Status status) {
  // 优先识别具有明确处置方式的公共、通信和存储错误。
  switch (status.code()) {
    // 参数错误归为永久失败，原样重发不会改变输入。
    case StatusCode::kInvalidArg:
      return status.convert(StorageClientCode::kInvalidArg);
    // 只读拒绝默认退出写重试，换码后仍映射为 EROFS。
    case StatusCode::kReadOnlyMode:
      return status.convert(StorageClientCode::kReadOnlyServer);
    // 客户端等待请求超时属于暂时不可用，不能由此断定远端是否已执行。
    case RPCCode::kTimeout:
      return status.convert(StorageClientCode::kTimeout);
    // 单列建连超时，重试循环首次遇到它时可按配置放大后续超时预算。
    case RPCCode::kConnectTimeout:
      return status.convert(StorageClientCode::kConnectTimeout);
    // 发送失败归入通信故障，保留原码供定位失败阶段。
    case RPCCode::kSendFailed:
    // 建连失败与发送失败共用暂时不可用策略。
    case RPCCode::kConnectFailed:
    // 连接层可换套接字重试的错误在操作层统一按通信故障处理。
    case RPCCode::kConnectRetryable:
    // 处理池已满和写信号量获取失败都可返回此码，换码后计入目标暂时不可用判断。
    case RPCCode::kRequestRefused:
    // 排队超期或 RDMA 拉取被取消也归入通信错误，不能据此断定请求从未开始处理。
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
    // 链版本不符会缩短本轮等待，仍有待重试项时再异步请求刷新路由。
    case StorageCode::kChainVersionMismatch:
      return status.convert(StorageClientCode::kRoutingVersionMismatch);
    // 块尚未提交时可以快速重试，区别于元数据缺失。
    case StorageCode::kChunkNotCommit:
      return status.convert(StorageClientCode::kChunkNotCommit);
    // 更新通道锁未取得时报告资源忙，由操作层决定后续调度。
    case StorageCode::kChannelIsLocked:
      return status.convert(StorageClientCode::kResourceBusy);
    // 保留 ETag 冲突供上层重新判断写入条件，存储操作默认不重发。
    case StorageCode::kChunkETagMismatch:
      return status.convert(StorageClientCode::kChunkETagMismatch);
    // 块内容比对失败与传输校验和错误分开报告。
    case StorageCode::kChunkDataMismatch:
      return status.convert(StorageClientCode::kChunkDataMismatch);
    // 任一访问时间超过对应上限即为条件冲突，即使读取后没有新访问也可能发生。
    case StorageCode::kChunkAccessTimestampMismatch:
      return status.convert(StorageClientCode::kChunkAccessTimestampMismatch);
    // 同批其他项失败使本项中止，重试循环将整轮额外等待置零，仍需检查剩余预算。
    case StorageCode::kAbortedByBatch:
      return status.convert(StorageClientCode::kAbortedByBatch);
    // 条件创建遇到已有块，交给上层区分并发创建与先前尝试已写入的块。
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
