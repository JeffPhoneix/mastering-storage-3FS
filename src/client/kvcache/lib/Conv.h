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
  // 此处不补根键或 ETag，后续 KvBlobKey::validate 要求两键非空且深度为零时两键相同。
  return hf3fs::kvcache::KvBlobKey(toStdString(k.key), toStdString(k.root), k.depth);
}

// For check (metadata-only), no buffer needed.
// 为 check 构造只含键的请求，调用方还会在整批 read 上设置 metaOnly。
inline hf3fs::kvcache::KvBlobReadReq toCheckReq(const BlobKey &k) {
  // 快速检查和普通读的 metaOnly 分支都不向用户区写正文，可保留默认空视图。
  hf3fs::kvcache::KvBlobReadReq req;
  // 沿用完整的树键，使检查和实际读取使用一致的定位参数。
  req.key = toInnerType(k);
  // 整批返回后，check 将未命中转为 kChunkNotFound，只有命中项才交给 toLibType。
  return req;
}

// 把读请求的目标视图交给内部客户端，RDMA 路径忽略请求中的 dataLength。
inline hf3fs::kvcache::KvBlobReadReq toInnerType(ReadRequest &req) {
  // Note: the underlying gets the length from CR, so the request doesn't carry it.
  // buf may be absent — a zero-length blob has no data to read into.
  // 无句柄时传空视图，readImpl 可直接返回零长度 CR 对象，非空 CR 则要求视图能容纳整个对象。
  return hf3fs::kvcache::KvBlobReadReq(toInnerType(req.key), req.buf ? req.buf->rdmaBuf : net::RDMABuf{});
}

// 在提交写事务前组装对象键、数据视图和随元数据保存的属性。
inline hf3fs::kvcache::KvBlobUpdate toInnerType(WriteRequest &req) {
  // 即使深度大于零也允许省略父键，不能从根键推断直接父节点。
  std::optional<hf3fs::kvcache::KvBlobKey> parentKey;
  // 显式提供父键时，KvBlobUpdate::validate 会拒绝给深度为零的根节点指定父节点。
  if (req.parentKey) {
    // 校验要求父节点同根且浅一层，元数据的 parentKey 只保存父节点的 key 字节。
    parentKey = toInnerType(*req.parentKey);
  }
  // buf may be absent — a zero-length blob is stored as MetaChunk only and needs no data buffer.
  // 内部更新持有键和属性副本，写事务重试时仍与调用方共用同一块数据区。
  return hf3fs::kvcache::KvBlobUpdate(toInnerType(req.key),
                                      // 非空写先检查视图能否容纳原文，writeEC 在登记在途写入后才检查校验片空间。
                                      req.buf ? req.buf->rdmaBuf : net::RDMABuf{},
                                      // 只计视图开头的原文字节，EC 编码还会在其后补零并写入校验片。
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
      // 此长度只计原文，readEC 要求视图至少容纳 ceil(dataLength / k) × (k + m) 字节。
      .dataLength = dataLength,
  };
}

}  // namespace hf3fs::kvcache::lib
