#include <boost/core/ignore_unused.hpp>
#include <concepts>
#include <cstdint>
#include <folly/Overload.h>
#include <folly/container/Enumerate.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <ranges>
#include <variant>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/StorageClientImpl.h"
#include "client/storage/StorageClientTxn.h"
#include "client/storage/blob/Blob.h"
#include "client/storage/blob/Helper.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/monitor/Sample.h"
#include "common/utils/Coroutine.h"
#include "common/utils/LogCommands.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StatusCode.h"
#include "fbs/core/user/User.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"
#include "fmt/format.h"

namespace hf3fs::storage::client::blob {

// 在一个事务中查询副本链上的数据、编码布局和回收状态。
CoTryTask<CRReadResult> StorageClientBlobImpl::readCR(flat::ChainId chainId,
                                                      ChunkId blobId,
                                                      uint32_t offset,
                                                      uint32_t length,
                                                      net::RDMABuf rdmabuf,
                                                      const flat::UserInfo &userInfo,
                                                      const txn::TransactionOptions &txnOptions) {
  // 仅接受数据前缀的对象编号，其他块键不能作为派生起点。
  if (!isBlobId(blobId)) {
    co_return makeError(StatusCode::kInvalidArg);
  }

  // 回调尚未执行时保留未初始化状态，后续尝试覆盖同一结果槽。
  Result<CRReadResult> result = makeError(StorageClientCode::kNotInitialized);
  monitor::TagSet tagset;
  // 各类块的统计标签由外层协程持有，覆盖整段事务等待期。
  ChunkTagSets chunkTagSets{tagset};
  // 创建可重试的读取回调，外层参数和结果按引用借用到批次结束。
  auto txn = txnClient_->createTransaction(
      // 包装器随回调保存，重试时仍需重新绑定本轮执行上下文。
      [&, contextWrapper = ExecutionContextWrapper{*txnClient_, userInfo, txnOptions, tagset, chunkTagSets}](
          txn::ExecutionContext &context,
          txn::Transaction &) mutable -> CoTryTask<Void> {
        // 每次尝试都使用事务层本轮传入的上下文提交读操作。
        contextWrapper.ctx = &context;
        // 对数据块应用用户偏移和长度，另外两类块按内联记录读取。
        result =
            co_await readCR(contextWrapper, chainId, blobId, offset, length, rdmabuf, READ_DATA | READ_META | READ_GC);
        // 允许某类块缺失，具体存在性由返回值中的可选字段表示。
        if (result) {
          co_return Void{};
        } else {
          // 将可重试的冲突转换为事务状态，原始读取错误仍保留在结果槽中。
          co_return toTransactionError(result.error(), std::nullopt);
        }
      });
  // 等待事务及其重试结束，期间按值传入的缓冲区视图保持有效。
  co_await txnClient_->batchTransaction({&txn, 1}, userInfo, txnOptions);

  // 返回最后一次读取的实际结果，批次完成本身不代表读取成功。
  co_return result;
}

// 分别列举三种副本链记录，按对象编号合成可安全续扫的一页。
CoTryTask<StorageClientBlobImpl::AllBlobsList> StorageClientBlobImpl::listBlobs(
    flat::ChainId chainId,
    ChunkId blobIdBegin,
    ChunkId blobIdEnd,
    uint32_t maxNumChunkIdsToProcess,
    const flat::UserInfo &userInfo,
    const txn::TransactionOptions &txnOptions) {
  // 检查对象空间边界后才能把区间平移到其他类型前缀。
  if (!inBlobIdRange({blobIdBegin, blobIdEnd, maxNumChunkIdsToProcess})) {
    co_return makeError(StorageClientCode::kInvalidArg);
  }
  // 此入口额外拒绝空区间，保证续扫方向从大到小。
  if (blobIdBegin >= blobIdEnd) {
    co_return makeError(StatusCode::kInvalidArg);
  }

  // 只有完整归并成功才替换此占位结果，回调早退不会自动复制错误到这里。
  Result<AllBlobsList> result = makeError(StorageClientCode::kNotInitialized);
  monitor::TagSet tagset;
  ChunkTagSets chunkTagSets{tagset};
  // 每次事务尝试都重新构造三份列表，避免混用两轮的分页边界。
  auto txn = txnClient_->createTransaction(
      [&, contextWrapper = ExecutionContextWrapper{*txnClient_, userInfo, txnOptions, tagset, chunkTagSets}](
          txn::ExecutionContext &context,
          txn::Transaction &) mutable -> CoTryTask<Void> {
        // 绑定当前尝试的执行上下文，供列表等待期间交回事务调度权。
        contextWrapper.ctx = &context;
        // 数据块直接使用传入范围和单类记录上限。
        auto range = ChunkIdRange{blobIdBegin, blobIdEnd, maxNumChunkIdsToProcess};
        // 元数据区间覆盖相同的对象后缀。
        auto metaRange = getChunkIdRange(range, ChunkType::MetaChunk);
        // 回收记录也需独立列举，以覆盖仅剩回收块的对象。
        auto gcRange = getChunkIdRange(range, ChunkType::GcChunk);
        // 操作排列与后面的类型分派一一对应。
        std::vector<ListChunksOp> lists;
        // 第零项查副本数据，保留块长度和版本等原始信息。
        lists.push_back(txnClient_->createListChunksOp(chainId, range.begin, range.end, range.maxNumChunkIdsToProcess));
        // 第一项查已编码对象的内联布局。
        lists.push_back(
            txnClient_->createListChunksOp(chainId, metaRange.begin, metaRange.end, metaRange.maxNumChunkIdsToProcess));
        // 第二项查待清理分片的回收记录。
        lists.push_back(
            txnClient_->createListChunksOp(chainId, gcRange.begin, gcRange.end, gcRange.maxNumChunkIdsToProcess));
        // 等待三项列表返回，跨列表的归并依据各自实际覆盖的键范围。
        co_await contextWrapper.listChunks({lists.begin(), lists.end()});
        // 逐项确认页可用，避免把查询失败解释为该类块不存在。
        for (auto &list : lists) {
          // 任一列表失败便终止本轮，尚未对外发布部分结果。
          if (!list.status()) {
            co_return makeError(list.status());
          }
        }

        // 以统一的数据键合并同一对象的不同类型记录。
        std::map<ChunkId, AllBlobsList::BlobInfo> chunks;
        // 任一列表仍有更小的键时，整个对象列表就可能需要续扫。
        bool moreChunksInRange =
            lists[0].result.moreChunksInRange || lists[1].result.moreChunksInRange || lists[2].result.moreChunksInRange;

        // 判断另一列表是否已扫过候选键，避免输出尚未收齐的对象。
        auto noMoreBlobAfter = [&](auto &list, auto blobId) -> bool {
          // 参与比较的候选键必须已经还原成对象编号。
          XLOGF_IF(FATAL, !isBlobId(blobId), "BUG");
          // 已扫完则覆盖全部范围，否则只覆盖降序页尾及以上的键。
          return !list.result.moreChunksInRange ||
                 getBlobId(blobId) >= getBlobId(list.result.chunkMetaVec.back().chunkId);
        };

        // 依次把三类列表当作候选来源，保留来源下标用于分派。
        for (size_t idx = 0; idx < lists.size(); idx++) {
          auto &list = lists[idx];
          // 逐块判断对应对象是否落在三份列表共同扫过的范围。
          for (auto &chunk : list.result.chunkMetaVec) {
            // 统一类型前缀后才可比较同一对象在各页的位置。
            auto blobId = getBlobId(chunk.chunkId);
            // 先假设可以归并，任一未覆盖的列表都能否决该候选。
            bool add = true;
            // 检查其他类型是否还有可能在下一页返回该对象。
            for (size_t otherIdx = 0; otherIdx < lists.size(); otherIdx++) {
              // 当前列表已提供这条记录，无需与自身比较。
              if (idx == otherIdx) continue;
              // 若另一页尚未扫到该键，此时输出可能遗漏同对象的其他记录。
              if (!noMoreBlobAfter(lists[otherIdx], blobId)) {
                // 推迟整个对象，不能只输出先到达的一种块。
                add = false;
              }
            }
            // 只有覆盖范围已足够时才将当前块并入结果。
            if (add) {
              // 同一对象再次出现时复用原条目，未出现的类型保持空值。
              auto &info = chunks[blobId];
              // 保存对外使用的对象编号，避免泄露内部类型前缀。
              info.blobId = blobId;
              // 按构造列表时的固定顺序解释记录。
              switch (idx) {
                case 0:
                  // 数据块只保留清点信息，不发起正文读取。
                  info.data = chunk;
                  break;
                case 1:
                  // 元数据解码失败立即退出本轮，避免交付无法还原的布局。
                  CO_RETURN_ON_ERROR(info.blobMeta.emplace().deserialize(chainId, chunk));
                  // 同时保留原始元数据块，供查询其版本等字段。
                  info.metaChunk = chunk;
                  break;
                case 2:
                  // 解码回收目标和启动状态，解析错误交给事务层。
                  CO_RETURN_ON_ERROR(info.gcInfo.emplace().deserialize(chainId, chunk));
                  // 保存原始回收块以便与分片标签分开查看。
                  info.gcChunk = chunk;
                  break;
                default:
                  // 列表来源超出三种约定类型说明构造和分派已经失配。
                  XLOGF(FATAL, "BUG");
              }
            } else {
              // 被推迟的候选留待下一页重新查询。
              moreChunksInRange = true;
            }
          }
        }

        // 先在回调内构造完整页，再交给外层结果槽。
        AllBlobsList list;
        // 反向遍历有序映射，恢复服务端从大到小的扫描顺序。
        for (auto iter = chunks.rbegin(); iter != chunks.rend(); iter++) {
          // 校验归并键与条目内部编号一致，避免后续使用错误游标。
          XLOGF_IF(FATAL, !isBlobId(iter->first) || iter->first != iter->second.blobId, "BUG");
          // 每个对象只输出一项，包含本次扫到的所有类型。
          list.blobs.push_back(iter->second);
        }
        // 需要续扫时依赖本页至少有一个已归并对象。
        if (moreChunksInRange) {
          // 延续原始下界和每类块的查询上限。
          list.nextRange = range;
          // 将最小已交付对象设为排他上界，使推迟的较小键仍在下页范围内。
          list.nextRange->end = list.blobs.back().blobId;
        }
        // 发布完整页后才向事务层返回成功。
        result = list;
        co_return Void{};
      });
  // 等待所有尝试退出后才销毁被回调借用的局部对象。
  co_await txnClient_->batchTransaction({&txn, 1}, userInfo, txnOptions);

  // 若各次尝试都在归并完成前失败，此处仍返回未初始化状态。
  co_return result;
}

// 按输入位置并发核验各对象的副本记录和分片版本。
CoTryTask<std::vector<StorageClientBlobImpl::VerifyResult>> StorageClientBlobImpl::verifyBlobs(
    std::vector<std::pair<flat::ChainId, ChunkId>> blobs) {
  // 每个对象复用自己的事务包装器，记住曾触发重试的元数据标签。
  auto verify =
      [&](ExecutionContextWrapper &context, flat::ChainId chainId, ChunkId blobId) -> CoTryTask<VerifyResult> {
    // 非对象前缀不参与派生分片键，直接返回参数错误。
    if (!isBlobId(blobId)) {
      co_return makeError(StatusCode::kInvalidArg, "invalid args");
    }
    // 零长度跳过数据正文，仍读出元数据和回收块的内联内容。
    auto crResult = co_await readCR(context, chainId, blobId, 0, 0, {}, READ_DATA | READ_META | READ_GC);
    // 副本链读取或解码失败时没有可靠布局可供继续核验。
    CO_RETURN_ON_ERROR(crResult);

    // 本次尝试重新组装结果，先前尝试的局部记录不直接复用。
    auto result = VerifyResult{};
    // 链号与对象编号一起标识核验目标。
    result.chainId = chainId;
    result.blobId = blobId;
    // 只有副本数据块存在时才填充其响应。
    if (crResult->dataResult) {
      result.data = crResult->dataResult;
    }
    // 已编码对象同时返回解析后的布局和原始读结果。
    if (crResult->blobMeta) {
      result.blobMeta = crResult->blobMeta;
      // 原始元数据响应保留提交版本，供结果消费者核对。
      result.metaChunk = crResult->blobMeta->ioresult;
    }
    // 有回收记录时独立保留它的进度与读响应。
    if (crResult->gcInfo) {
      result.gcInfo = crResult->gcInfo;
      result.gcChunk = crResult->gcInfo->ioresult;
    }

    // 没有当前编码布局就无法推导分片链，到副本链查询为止。
    if (!crResult->blobMeta) {
      co_return result;
    }

    // 用元数据标签作为本次核验所有分片的共同版本。
    auto etag = crResult->blobMeta->etag;
    // 再次读到曾触发重试的标签时立即记录异常，即使后续分片读取成功。
    if (context.unexpectedEtags.contains(etag)) {
      result.broken.push_back(fmt::format("blob etag is still {} after retry", etag));
    }

    // 取本轮路由快照，以便解析元数据指向的历史链表。
    auto routing = getCurrentRoutingInfo();
    // 按持久化种子恢复分片顺序，原顺序还用于下标回填。
    auto ecChains = crResult->blobMeta->ecChains(routing);
    // 布局无法解析时返回读取错误，不凭空判断缺片。
    CO_RETURN_ON_ERROR(ecChains);

    // crEcMapping_ may be null (never built or dropped after a routing update failure).
    // 原子加载当前映射并持有快照，使本次比较不受后续替换影响。
    auto crEcMapping = crEcMapping_.load();
    // 映射不可用时略过预期链组比较，仍检查实际分片。
    if (crEcMapping) {
      // 用副本链号查找期望关联的分片链组。
      auto mapping = crEcMapping->chainsMapping.find(chainId);
      // 没有该副本链的映射时不据此报告布局不符。
      if (mapping != crEcMapping->chainsMapping.end()) {
        // Compare as sets: shuffle only reorders chains within the same group.
        // 复制实际和预期链序，保留原分片下标用于后续读取。
        auto sortedEcChains = *ecChains;
        auto sortedExpected = mapping->second.chains;
        // 两份副本排序后再比较，使洗牌造成的次序变化不影响判断。
        std::sort(sortedEcChains.begin(), sortedEcChains.end());
        std::sort(sortedExpected.begin(), sortedExpected.end());
        // 链成员不一致记入异常列表，继续按元数据实际指向的链核验。
        if (sortedExpected != sortedEcChains) {
          auto msg = fmt::format("blob EC chains [{}] != expected [{}]",
                                 fmt::join(ecChains->begin(), ecChains->end(), ","),
                                 fmt::join(mapping->second.chains.begin(), mapping->second.chains.end(), ","));
          // 保留差异说明，供上层与请求执行错误分开统计。
          result.broken.push_back(msg);
        }
      }
    }

    // 每条分片链对应一个读操作，向量顺序与布局一致。
    std::vector<ReadIO> readFragments;
    // 按分片编号依次构造探测请求。
    for (auto ecChain : *ecChains) {
      // 各链共享分片键，零长度只取版本等块信息。
      readFragments.push_back(
          createReadIO(ecChain, getChunkId(blobId, ChunkType::ECFragmentChunk), 0, 0, nullptr, nullptr));
    }

    // 批量等待分片读，链不可用时允许快速失败。
    co_await context.batchRead(readFragments, true);

    // 预留每个分片的可选结果槽，缺失项不挤占其他片的下标。
    result.fragments.resize(readFragments.size());
    // 按原始位置处理响应，完成顺序不会改变片号。
    for (auto [idx, read] : folly::enumerate(readFragments)) {
      auto status = read.status();

      // 分开处理分片不存在和无法完成读取两种情况。
      if (!status) {
        // 首次缺片可能遇到并发改写，需要重读副本链布局。
        if (status.code() == StorageClientCode::kChunkNotFound) {
          // 同一标签已经重试过时保留空槽，避免反复请求重试。
          if (context.unexpectedEtags.contains(etag)) {
            continue;
          }
          // 将异常版本留在包装器，下一次尝试能识别相同标签。
          context.unexpectedEtags.insert(etag);
          // 结束本次尝试，由事务重试策略决定是否重新执行。
          co_return makeError(StorageClientCode::kTxnWaitAndRetry);
        }
        // 链不可用时先在局部结果记录片号和链号。
        if (status.code() == StorageClientCode::kChainUnavailable) {
          result.error.push_back(
              Status(status.code(), fmt::format("fragment {} chain {} unavailable", idx, read.chainId())));
        }
        // 这里直接返回失败状态，外层只接收错误，不会取得局部结果。
        co_return makeError(status);
      } else {
        // 成功读到的响应先按片号保存，即使随后发现标签不符。
        result.fragments[idx] = read.result;
        // 分片与元数据必须来自同一编码版本。
        if (read.result.etag != etag) {
          // 已对该版本发起过重试时保留实际响应并继续查其他片。
          if (context.unexpectedEtags.contains(etag)) {
            continue;
          }
          // 记住产生冲突的元数据版本，重读时可区分布局是否更新。
          context.unexpectedEtags.insert(etag);
          // 请求从副本链重新开始核验，避免沿用可能已经过期的布局。
          co_return makeError(StorageClientCode::kTxnWaitAndRetry);
        }
      }
    }

    // 返回本轮观测结果，异常说明与执行失败由不同字段表达。
    co_return result;
  };

  // 本入口用默认用户与事务选项构造每个对象的包装器。
  flat::UserInfo userInfo;
  txn::TransactionOptions txnOptions;
  monitor::TagSet tagset;
  // 所有包装器借用同一组块统计标签，直到批量等待结束。
  ChunkTagSets chunkTagSets{tagset};

  // 为尚未执行的对象提供显式错误占位。
  auto errorResult = VerifyResult{};
  errorResult.error.push_back(Status(StorageClientCode::kNotInitialized));

  std::vector<txn::Transaction> txns;
  // 预先固定结果槽数，使不同事务始终写入各自的输入位置。
  std::vector<VerifyResult> results{blobs.size(), errorResult};
  // 每个输入独立创建事务，单个对象重试不改变返回顺序。
  for (size_t idx = 0; idx < blobs.size(); idx++) {
    auto chainId = blobs[idx].first;
    auto blobId = blobs[idx].second;
    // 按值捕获下标和对象身份，避免回调引用已经离开作用域的循环变量。
    txns.push_back(txnClient_->createTransaction(
        [&,
         // 每个回调独享包装器，异常标签不会在对象之间串用。
         contextWrapper = ExecutionContextWrapper{*txnClient_, userInfo, txnOptions, tagset, chunkTagSets},
         idx,
         chainId,
         blobId](txn::ExecutionContext &context, txn::Transaction &) mutable -> CoTryTask<void> {
          // 每轮绑定新的执行上下文，同时保留包装器中原有的异常标签。
          contextWrapper.ctx = &context;
          // 先写入对象身份，使核验失败时也能定位对应请求。
          results[idx].chainId = chainId;
          results[idx].blobId = blobId;
          // 等待副本链查询、布局比较和分片探测完成。
          auto result = co_await verify(contextWrapper, chainId, blobId);
          // 失败时写回错误并通知事务层，允许后续尝试覆盖该槽。
          if (!result) {
            // 用本次失败替换初始占位或上次尝试的错误。
            results[idx].error = {result.error()};
            // 保留原状态码供事务层决定是否重试。
            CO_RETURN_ERROR(result);
          }
          // 成功结果整体覆盖旧槽，清除占位错误并保留异常说明。
          results[idx] = *result;
          co_return Void{};
        }));
  }

  // 按读选项运行整批事务，等待完成前回调引用的结果数组一直有效。
  co_await txnClient_->batchTransaction(txns, {}, createOptions(ReadOptions()));

  // 按输入顺序交付，调用者分别检查执行错误与已发现的异常。
  co_return results;
}

}  // namespace hf3fs::storage::client::blob