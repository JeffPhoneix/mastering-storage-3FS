#include <folly/container/Enumerate.h>
#include <folly/logging/xlog.h>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/ECReadInternal.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/Metrics.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage::client::blob {

// 按掩码成组探测同一对象的副本数据、纠删元数据和回收记录。
CoTryTask<CRReadResult> StorageClientBlobImpl::readCR(ExecutionContextWrapper &context,
                                                      flat::ChainId chainId,
                                                      const ChunkId &blobId,
                                                      uint32_t offset,
                                                      uint32_t length,
                                                      net::RDMABuf rdmabuf,
                                                      int mask) {
  // 内部块号只能从合法的逻辑对象编号派生。
  if (!isBlobId(blobId)) {
    // 拒绝已经带有其他块类型的编号。
    co_return makeError(StorageClientCode::kInvalidArg, "not valid blob id");
  }
  // 传入注册视图时必须能接收整个数据请求，空视图允许内联返回。
  if (rdmabuf && rdmabuf.size() < length) {
    // 容量不足时在组装子请求前退出。
    co_return makeError(StorageClientCode::kInvalidArg, "no enough memory");
  }
  // 按一次逻辑探测计数，实际块数由掩码决定。
  num_read_cr.addSample(1, context.requestTagSet);
  // 子请求及各自的响应由当前协程保存到解析结束。
  std::vector<ReadIO> reads;
  // 三个掩码位各自最多产生一个子读。
  reads.reserve(3);

  // 将注册视图包装成子读借用的缓冲区，跨等待保持地址有效。
  auto buffer = IOBuffer(rdmabuf);
  // 仅数据块使用对象内的字节偏移和请求长度，长度为零仍可探测块是否存在。
  if (mask & READ_DATA) {
    // 数据块排在首位，无注册地址时传空缓冲区让结果持有载荷。
    reads.push_back(context.createReadIO(chainId,
                                         blobId,
                                         ChunkType::DataChunk,
                                         offset,
                                         length,
                                         buffer.data(),
                                         buffer.data() ? &buffer : nullptr));
  }
  // 普通读靠 MetaChunk 识别纠删布局，显式修复遇到缺片时也会单独复查它。
  if (mask & READ_META) {
    // 从块首内联读取最多四千零九十六字节，避免占用用户数据区。
    reads.push_back(context.createReadIO(chainId, blobId, ChunkType::MetaChunk, 0, 4096, nullptr, nullptr));
  }
  // encodeImpl 只选数据块和回收块，允许读到原副本的同时发现上次转换遗留的记录。
  if (mask & READ_GC) {
    // 回收记录独立内联返回，位置排在所有已选子读之后。
    reads.push_back(context.createReadIO(chainId, blobId, ChunkType::GcChunk, 0, 4096, nullptr, nullptr));
  }
  // 空掩码无需向事务调度器提交工作。
  if (!reads.empty()) {
    // 同链子读成组派发和重试，避免分两次读到转换前的数据和转换后的元数据。
    co_await context.multiRead({reads.begin(), reads.end()});
  }

  // 先排查整组错误，避免把某个读失败误解成另一种存储形态。
  for (auto &read : reads) {
    // 从该子读的长度结果取得成功或错误状态。
    auto status = read.status();
    // 这里仅放行客户端缺块码，其他错误都使本轮探测失败。
    if (!status && status.code() != StorageClientCode::kChunkNotFound) {
      // 保留首个异常状态，交给外层事务判断是否重试。
      co_return makeError(status);
    }
  }

  // 未请求或不存在的块默认保留为空，成功时再填入。
  auto crResult = CRReadResult();
  // 游标只在对应掩码位开启时前进，与上方追加顺序一致。
  size_t idx = 0;
  // 若未读取数据，元数据或回收记录可能直接占据首位。
  if (mask & READ_DATA) {
    // 引用本次数据子读，随后将其结果所有权移出数组。
    auto &dataResult = reads[idx++].result;
    // 长度字段带错才表示缺失，数值为零仍算读到该块。
    if (!dataResult.lengthInfo) {
      // 前面的状态筛选应已排除缺块之外的失败。
      XLOGF_IF(FATAL, !isChunkNotFound(dataResult.lengthInfo), "BUG");
    } else {
      // 分别记录命中次数和实际副本字节数，零长度探测也算命中。
      num_data_exists.addSample(1, context.requestTagSet);
      read_cr_bytes.addSample(*dataResult.lengthInfo, context.requestTagSet);
      // 转移结果以保留内联载荷，子请求数组销毁后仍能复制。
      crResult.dataResult = std::move(dataResult);
    }
  }

  // 只有探测了元数据才检查数据块与元数据块是否同时存在。
  if (mask & READ_META) {
    // 游标跳过已选的数据子读，定位元数据响应。
    auto &metaResult = reads[idx++].result;
    // 缺少元数据时不尝试解析空载荷。
    if (!metaResult.lengthInfo) {
      // 非缺块错误本应已在整组检查时返回。
      XLOGF_IF(FATAL, !isChunkNotFound(metaResult.lengthInfo), "BUG");
      // 显式保留空值，普通读将据此采用副本结果。
      crResult.blobMeta = std::nullopt;
    } else {
      // 这里统计块存在，后续仍可能发现内容损坏。
      num_meta_exists.addSample(1, context.requestTagSet);
      // deserialize 从内联字节解析布局，从块响应取得供后续逐片比对的 ETag。
      CO_RETURN_ON_ERROR(crResult.blobMeta.emplace().deserialize(chainId, blobId, std::move(metaResult)));

      // 用元数据中的编码参数查找编码器并计算分片长度。
      auto ec = crResult.blobMeta->getErasureCode();
      // 无法取得编码器时不能按这份布局定位分片。
      if (!ec) {
        XLOGF(DFATAL,
              "Failed to get ErasureCode of blob {}, meta {}, error {}",
              blobId,
              *crResult.blobMeta,
              ec.error());
        // 已存元数据无法解释时按内部错误上报。
        co_return makeError(StorageClientCode::kFoundBug, "failed to get ErasureCode");
      }

      // 同组读到两种形态违反互斥约定，即使数据块只返回零字节也算冲突。
      if (crResult.dataResult) {
        XLOGF(DFATAL,
              "Blob {} meta chunk found and data chunk found, meta {}, data {}",
              blobId,
              *crResult.blobMeta,
              *crResult.dataResult);
        // 拒绝在互斥的两份结果中自行选取一份。
        co_return makeError(StorageClientCode::kFoundBug, "both meta and data chunk exist");
      }
    }
  }

  // 回收探测单独启用时，游标仍从零开始。
  if (mask & READ_GC) {
    // 取出最后一个被选中的回收记录响应。
    auto &gcResult = reads[idx++].result;
    // 未找到回收块表示此次没有读到待回收信息。
    if (!gcResult.lengthInfo) {
      // 调试断言复核缺失原因与先前的状态筛选一致。
      assert(isChunkNotFound(gcResult.lengthInfo));
      // 让回收调用者通过空值区分没有记录和成功解析。
      crResult.gcInfo = std::nullopt;
    } else {
      // 记录回收块命中，解析失败另由错误返回体现。
      num_gc_exists.addSample(1, context.requestTagSet);
      // CR<->EC transitions flip meta/gc in a single multiUpdate batch, which the server
      // applies atomically w.r.t. readers, so meta and gc can never be observed together.
      // 同组命中 MetaChunk 和 GcChunk 会触发致命检查，不能按普通缺块或解析失败处理。
      XLOGF_IF(FATAL, crResult.blobMeta, "blob meta and gc exist");
      // 从回收块自身的内联结果恢复清理信息，解析错误向上传递。
      CO_RETURN_ON_ERROR(crResult.gcInfo.emplace().deserialize(chainId, blobId, std::move(gcResult)));
    }
  }

  // 将各项可选结果一并交出，由调用者按本次掩码解释空值。
  co_return std::move(crResult);
}

}  // namespace hf3fs::storage::client::blob