#include <boost/core/ignore_unused.hpp>
#include <concepts>
#include <cstring>
#include <folly/Overload.h>
#include <folly/container/Enumerate.h>
#include <optional>
#include <variant>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"

namespace hf3fs::storage::client::blob {

// 普通事务每次执行都从副本链探测当前存储形态。
CoTask<IOResult> StorageClientBlobImpl::readImpl(ExecutionContextWrapper &context, const ReadIO &read) {
  // plain forwarding, not a coroutine: no extra frame per read
  // 直接交还内层任务，空指针表示没有可借用的快速读元数据。
  return readImplInner(context, read, nullptr);
}

// 完成一次逻辑读，由事务框架把返回值写回原始请求并决定是否重试。
CoTask<IOResult> StorageClientBlobImpl::readImplInner(ExecutionContextWrapper &context,
                                                      const ReadIO &read,
                                                      const BlobMeta *metaHint) {
  // 只允许从逻辑对象编号派生内部块号，避免把分片当成新对象读取。
  if (!isBlobId(read.chunkId)) {
    // 参数错误在提交任何子读前返回。
    co_return makeError(StorageClientCode::kInvalidArg, "chunkId is not blobId");
  }
  // Two buffer modes, matching the CR client: with an IOBuffer the payload lands in the
  // caller's registered memory; without one this is an inline read — the payload arrives
  // in allocatedBuf (CR form) or internal DMA staging (EC form) and is copied into `data`.
  // 空视图表示尚无注册内存，后续由副本响应或纠删读提供暂存空间。
  net::RDMABuf rdmabuf;
  // Zero-length reads only probe CR/EC metadata, including when reached through
  // fast-read fallback. Do not inspect or construct a destination buffer for them.
  // 零字节探测仍要区分对象存在和缺块，两个缓冲区参数都不传给子读。
  if (read.length != 0) {
    // 有注册缓冲区时，目标地址可以指向其中一段。
    if (read.buffer != nullptr) {
      // 必须校验整个请求区间，不能只检查起始地址。
      if (!read.buffer->contains(read.data, read.length)) {
        // 越界时禁止向底层传递该目标地址。
        co_return makeError(StorageClientCode::kInvalidArg, "data is not in buffer");
      }
      // 以注册区首地址为基准截取本次可写的字节范围。
      rdmabuf = read.buffer->subrange(read.data - read.buffer->data(), read.length);
    // 内联读可以省略注册信息，但非空载荷最终仍要有复制目的地。
    } else if (read.data == nullptr) {
      // 缺少接收地址时无法交付数据。
      co_return makeError(StorageClientCode::kInvalidArg, "no buffer");
    }
  }

  // 局部结果持有探测所得的元数据，跨后续分片读取保持有效。
  CRReadResult crReadResult;
  // 只有快速读回退的首轮事务可能跳过这次探测。
  if (!metaHint) {
    // 默认在同一条链上成组读取数据块和元数据块，不查回收记录。
    auto readResult = co_await readCR(context, read.chainId(), read.chunkId, read.offset, read.length, rdmabuf);
    // 探测失败时不能把缺少结果解释为对象不存在。
    CO_RETURN_ON_ERROR(readResult);
    // 接管返回的可选数据结果和元数据，供下方分流。
    crReadResult = std::move(*readResult);
    // 没有纠删元数据时，副本读的结果就是本次逻辑读结果。
    if (!crReadResult.blobMeta) {
      // 两种块都缺失才返回对象未找到，成功的零字节读仍保留版本。
      auto result = crReadResult.dataResult.value_or(IOResult(StorageClientCode::kChunkNotFound));
      // 只有未提供注册区且实际读到正长度数据时才需要回填。
      if (!rdmabuf && result.lengthInfo && *result.lengthInfo > 0) {
        // inline read of a CR-form blob: readCR left the payload in allocatedBuf
        // 借用结果自带的内联载荷，复制完成前保持结果存活。
        const auto &payload = result.allocatedBuf.data;
        // 载荷必须恰好匹配实际读取长度，短于请求本身则可能只是到达末尾。
        if (payload.size() != *result.lengthInfo) {
          XLOGF(DFATAL,
                "blob {} inline read returned {} bytes, length info {}",
                read.chunkId,
                payload.size(),
                *result.lengthInfo);
          // 响应内部长度矛盾时停止复制并报告实现错误。
          co_return makeError(StorageClientCode::kFoundBug, "inline read payload size mismatch");
        }
        // 按实际返回字节数复制，保留目标区其余内容。
        std::memcpy(read.data, payload.data(), payload.size());
      }
      // 将副本块的版本、校验值或缺块状态交给事务框架。
      co_return result;
    }
  }

  // With a hint the caller already read the blob meta (fast-path step 1), so the readCR
  // probe is skipped and the hint is used in place (no copy; metaHints outlives the
  // transactions). If the hint is stale, the fragment etag checks in readEC catch it and
  // the retry round runs without a hint (ExecutionContextWrapper::iteration != 0).
  // 回退首轮可借用批次的提示，重试时改用本轮 readCR 取得的元数据。
  const auto &blobMeta = metaHint ? *metaHint : *crReadResult.blobMeta;
  // 从对象末尾或更远处开始读时先返回，避免后面无符号减法下溢。
  if (read.offset >= blobMeta.length) {
    // 空载荷使用空串的校验值，不能沿用整对象校验值。
    auto checksum = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
    // 即使没读到数据也从元数据带回对象全长和版本。
    co_return blobMeta.createBlobIOResult(0, checksum);
  // 起点在对象内的零长度探测同样无需访问分片链。
  } else if (read.length == 0) {
    // 为探测结果构造与普通读相同类型的空校验值。
    auto checksum = ChecksumInfo::create(ChecksumType::CRC32C, (uint8_t *)nullptr, 0);
    // 返回成功的零长度结果，区别于对象缺失。
    co_return blobMeta.createBlobIOResult(0, checksum);
  }

  // need read EC
  // 将跨越对象末尾的请求裁到实际可读字节数。
  auto newLength = std::min(blobMeta.length - read.offset, read.length);
  // 覆盖偏移和长度都传零，readEC 将裁剪后整个区间的 CRC32C 放在 checksum1。
  auto ecReadResult =
      co_await readEC(context, read.chainId(), read.chunkId, blobMeta, read.offset, newLength, 0, 0, rdmabuf);
  // 读片或校验出错时不发布成功长度，即使目标区已被部分写入。
  CO_RETURN_ON_ERROR(ecReadResult);
  // 有注册区时最终数据应已就位，不需要调用者保管临时分配。
  if (read.buffer != nullptr) {
    // caller provided rdmabuf: readEC copied data directly into the user buffer
    // 此分支若仍交出分配对象，说明缓冲区所有权约定被破坏。
    XLOGF_IF(FATAL, ecReadResult->alloc, "unexpected alloc: rdmabuf was provided");
  } else {
    // inline read: rdmabuf now aliases readEC's DMA staging, kept alive by ecReadResult->alloc
    // 内联路径必须得到能容纳裁剪后全部数据的暂存视图。
    XLOGF_IF(FATAL,
             !rdmabuf || rdmabuf.size() < newLength,
             "blob {} inline EC read staging too small: {} < {}",
             read.chunkId,
             rdmabuf.size(),
             newLength);
    // 趁返回结果还持有池内存，将完整有效区复制给调用者。
    std::memcpy(read.data, rdmabuf.ptr(), newLength);
  }
  // 提交版本取自元数据块，chunkTotalLen 是对象全长，lengthInfo 只计本次交付的字节。
  co_return blobMeta.createBlobIOResult(newLength, ecReadResult->checksum1);
}

// 批量读共用原始请求数组，每项状态写回对应的结果字段。
CoTryTask<void> StorageClientBlobImpl::batchRead(std::span<ReadIO> readIOs,
                                                 const flat::UserInfo &userInfo,
                                                 const ReadOptions &options,
                                                 std::vector<ReadIO *> *failedIOs) {
  // 按客户端配置决定是否先对整批请求尝试两轮快速读。
  if (config_.read_fast_path()) {
    // 快速入口自行处理回退和失败汇总，外层无需再次发起事务。
    co_return co_await batchReadFastPath(readIOs, userInfo, options, failedIOs);
  }
  // 任一非空目标缺地址、越出注册区或与另一项重叠，validateDataRange 都会拒绝整批。
  co_await startTransactions(MethodType::batchRead,
                             readIOs,
                             &StorageClientBlobImpl::readImpl,
                             userInfo,
                             options,
                             validateDataRange,
                             failedIOs);
  // 批次流程已结束，单项错误仍需查看各自结果或失败列表。
  co_return Void{};
}

// 单次读取沿用批处理的校验、重试和结果回填规则。
CoTryTask<void> StorageClientBlobImpl::read(ReadIO &readIO,
                                            const flat::UserInfo &userInfo,
                                            const ReadOptions &options) {
  // 单元素视图借用原请求，等待结束后仍须从 readIO.result.lengthInfo 取得读长或错误。
  return batchRead({&readIO, 1}, userInfo, options);
}

}  // namespace hf3fs::storage::client::blob
