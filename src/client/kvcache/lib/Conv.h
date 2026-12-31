#pragma once

#include <cstring>
#include <utility>

#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/lib/IoBufHandle.h"

namespace hf3fs::kvcache::lib {

// ---- helper: SmallBytesKey → std::string ----

// 把公开接口的二进制键复制为内部请求独立持有的字符串。
inline std::string toStdString(const SmallBytesKey &b) {
  // 显式传入字节数，键中间的零字节不会截断后续内容。
  return std::string(reinterpret_cast<const char *>(b.data()), b.size());
}

// ---- internal hf3fs::Status → lib::Status ----

// 把启动失败或单项操作失败转换为库调用方可读取的状态。
inline Status toLibStatus(const hf3fs::Status &s) {
  // 保留数值错误码并复制消息，使返回值不依赖内部状态对象的寿命。
  return Status{.code_ = static_cast<int32_t>(s.code()), .message = std::string(s.message())};
}

// ---- lib → internal (toInnerType) ----

// 检查、读写和删除共用同一种树键转换，保留定位对象所需的根和深度。
inline hf3fs::kvcache::KvBlobKey toInnerType(const BlobKey &k) {
  // 分别复制对象键和根键并原样传递深度，未提供条件访问用的 ETag。
  return hf3fs::kvcache::KvBlobKey(toStdString(k.key), toStdString(k.root), k.depth);
}

// For check (metadata-only), no buffer needed.
// 为 check 构造只含键的请求，调用方还会在整批 read 上设置 metaOnly。
inline hf3fs::kvcache::KvBlobReadReq toCheckReq(const BlobKey &k) {
  // 默认构造让数据缓冲区保持为空，检查只需读取元数据。
  hf3fs::kvcache::KvBlobReadReq req;
  // 沿用完整的树键，使检查和实际读取使用一致的定位参数。
  req.key = toInnerType(k);
  // 调用方按输入顺序收集这些请求，等待整批检查结束后逐项转换结果。
  return req;
}

// 把读请求的目标视图交给内部客户端，RDMA 路径忽略请求中的 dataLength。
inline hf3fs::kvcache::KvBlobReadReq toInnerType(ReadRequest &req) {
  // Note: the underlying gets the length from CR, so the request doesn't carry it.
  // buf may be absent — a zero-length blob has no data to read into.
  // 有句柄时共享注册区，否则传空视图，由读取路径按元数据和存储方式检查容量。
  return hf3fs::kvcache::KvBlobReadReq(toInnerType(req.key), req.buf ? req.buf->rdmaBuf : net::RDMABuf{});
}

// 在提交写事务前组装对象键、数据视图和随元数据保存的属性。
inline hf3fs::kvcache::KvBlobUpdate toInnerType(WriteRequest &req) {
  // 默认不指定父节点，避免用一个空键冒充父键。
  std::optional<hf3fs::kvcache::KvBlobKey> parentKey;
  // 仅在调用方提供父键时才构造完整的父节点定位信息。
  if (req.parentKey) {
    // 保留父键的根和深度，供写入校验同根且父节点浅一层。
    parentKey = toInnerType(*req.parentKey);
  }
  // buf may be absent — a zero-length blob is stored as MetaChunk only and needs no data buffer.
  // 写入目标与父键分别转换，后续由 KvBlobUpdate 校验树关系。
  return hf3fs::kvcache::KvBlobUpdate(toInnerType(req.key),
                                      // 复制视图以共享注册信息，非零长度写入缺少缓冲区会在校验时失败。
                                      req.buf ? req.buf->rdmaBuf : net::RDMABuf{},
                                      // 从视图起点计入实际数据字节数，预留的纠删码空间不计入对象长度。
                                      req.dataLength,
                                      // 将可选父键移入本次更新，原请求中的父键仍归调用方。
                                      std::move(parentKey),
                                      // 从左值复制属性列表，TagsMap 不去重，属性名须由写入方保证唯一。
                                      hf3fs::TagsMap(req.userAttrs));
}

// ---- internal → lib (toLibType) ----

// 消费内部元数据，提取公开接口返回的时间、父键和用户属性。
inline BlobMeta toLibType(hf3fs::kvcache::KvCacheBlobMeta &&m) {
  return BlobMeta{
      // 将创建时间换算成微秒后填入无符号整数字段。
      .createTime = static_cast<uint64_t>(m.createTime.toMicroseconds()),
      // 直接用父键字符串初始化可选值，无父节点时空串也会成为有值的可选项。
      .parentKey = std::move(m.parentKey),
      // Steal the flat backing vector of the deserialized tags — no copy.
      // 直接转交反序列化得到的键值对数组，调用方可在内部响应销毁后继续遍历。
      .userAttrs = std::move(m.userAttrs.items),
  };
}

// 统一转换 check 和 read 的命中结果，数据本身留在调用方提供的缓冲区。
inline ReadResponse toLibType(hf3fs::kvcache::KvBlobReadRsp &&rsp) {
  // 先保存对象长度，单查元数据时内部 dataLength 为零也能返回真实大小。
  auto dataLength = rsp.meta.length;
  return ReadResponse{
      // 移交元数据中的可变长内容，之后不再读取原元数据。
      .meta = toLibType(std::move(rsp.meta)),
      // 向调用方报告对象字节数，便于检查后为实际读取准备空间。
      .dataLength = dataLength,
  };
}

}  // namespace hf3fs::kvcache::lib
