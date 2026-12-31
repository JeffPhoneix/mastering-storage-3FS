#include "RemoteChunkReader.h"

#include <cassert>
#include <cstring>
#include <fmt/format.h>
#include <folly/Likely.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/io/async/Request.h>
#include <folly/logging/xlog.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client/storage/StorageClient.h"
#include "client/storage/TargetSelection.h"
#include "common/utils/Coroutine.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "common/utils/RequestInfo.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "fbs/storage/Common.h"
#include "fmt/core.h"
#include "storage/service/Components.h"

// 将诊断信息同时写入日志和协程的错误结果，调用处会直接结束本次读取。
#define LOG_AND_RETURN_ERROR(code, ...)    \
  do {                                     \
    auto msg = fmt::format(__VA_ARGS__);   \
    XLOG(ERR, msg);                        \
    co_return hf3fs::makeError(code, msg); \
  } while (0)

namespace hf3fs::storage {
namespace {
// let storage client stop retry if server is exiting.
// 把读取器的停服状态接入存储客户端发送前的取消检查。
class RequestInfo : public hf3fs::RequestInfo, folly::NonCopyableNonMovable {
 public:
  // 上下文只借用读取器，由服务保持读取器存活。
  RequestInfo(RemoteChunkReader &remoteReader)
      : remoteReader_(remoteReader) {}

  // 为本次复制创建浅拷贝上下文，守卫析构后恢复调用者的上下文。
  static auto set(RemoteChunkReader &remoteReader) {
    // 使用公共请求标识注册对象，使 StorageClientImpl 能通过 RequestInfo::get 找到它。
    return folly::ShallowCopyRequestContextScopeGuard(hf3fs::RequestInfo::token(),
                                                      std::make_unique<RequestInfo>(remoteReader));
  }

  // 客户端记录取消原因时可据此区分远程复制读。
  std::string describe() const override { return "RemoteChunkRead"; }
  // 每次查询都读取最新停服状态，已发出的网络操作不会被此函数主动撤回。
  bool canceled() const override { return remoteReader_.isStopped(); }

 private:
  // 保留服务对象引用，避免把创建上下文时的停止状态固化成快照。
  RemoteChunkReader &remoteReader_;
};
}  // namespace

// handleUpdate 持有目标块锁期间由 doUpdate 调用，逐段核对源提交版本，不提供跨块快照。
CoTryTask<ChecksumInfo> RemoteChunkReader::read(const net::RDMABuf &buf,
                                                std::span<const SourceChunk> chunks,
                                                ServiceRequestContext &requestCtx) {
  // 让取消检查覆盖批读及其内部重试，所有返回路径都会销毁守卫。
  auto guard = RequestInfo::set(*this);
  // 已开始停服时无需再划分缓冲区或发出读请求。
  if (stopped_) {
    XLOGF(WARN, "Refuse read remote chunks request because server is stopping!");
    // 向复制入口报告服务拒绝，区别于源块本身读取失败。
    co_return makeError(RPCCode::kRequestRefused, "server is stopping");
  }

  // 没有目标空间时无法承接任何复制数据。
  if (UNLIKELY(buf.empty())) {
    // 在创建客户端读操作前把空缓冲区报告为参数错误。
    LOG_AND_RETURN_ERROR(StorageClientCode::kInvalidArg, "empty buffer");
  }
  // 每个源区间对应一个持有 RDMA 子区间的客户端缓冲对象。
  std::vector<client::IOBuffer> buffers;
  // 按源区间数预留位置，全部构造完毕后再让读请求借用元素地址。
  buffers.reserve(chunks.size());
  // 目标偏移从零开始，与各源块内的读取偏移独立。
  size_t offset = 0;
  // 按调用者给定的顺序铺排目标区间，源块之间无需物理连续。
  for (const auto &chunk : chunks) {
    // 子区间共享原缓冲区的存储，远端数据可直接写到最终位置。
    buffers.emplace_back(buf.subrange(offset, chunk.length));
    // 按请求字节数推进，即使后续发生短读也为补零留足空间。
    offset += chunk.length;
  }
  // subrange 越界会返回空视图，累计长度不符时在构造读请求前拒绝整批。
  if (UNLIKELY(offset != buf.size())) {
    // 报告累计源长度和目标容量，尚未发出任何远程读。
    LOG_AND_RETURN_ERROR(StorageClientCode::kInvalidArg, "source chunks length {}, buf size {}", offset, buf.size());
  }

  // 保存逐项请求和完成结果，返回后仍需逐个检查状态。
  std::vector<client::ReadIO> reads;
  // 一个源区间创建一项读操作，保持结果与切片的下标对应。
  reads.reserve(chunks.size());
  // 同一下标关联源描述、目标缓冲区和稍后回填的读结果。
  for (size_t i = 0; i < chunks.size(); i++) {
    // 源描述给出链号、块号、块内偏移和预期提交版本。
    auto &chunk = chunks[i];
    // 借用已构造好的切片对象，直到批读完成都不再调整缓冲数组。
    auto &subbuf = buffers[i];
    // 从源块指定偏移读取，数据指针指定落点，缓冲对象提供注册内存信息。
    auto readIO = components_.remoteClient
                      ->createReadIO(chunk.chainId, chunk.chunkId, chunk.offset, chunk.length, subbuf.data(), &subbuf);
    // A copy holds its destination chunk lock during this read. Propagate source
    // throttling so the copy client can back off after the destination releases its lock.
    // 客户端不再重试受限的读项，同批其他读项仍可继续，目标块锁要等外层更新退出才释放。
    readIO.failFastIfBandwidthThrottled = true;
    // 移入数组后由批读统一调度，完成状态也写回数组元素。
    reads.push_back(std::move(readIO));
  }

  // 本次复制使用独立读选项，避免改变共享客户端的默认行为。
  auto options = client::ReadOptions();
  // 转交调用方的服务端故障注入开关。
  options.debug().set_inject_random_server_error(requestCtx.debugFlags.injectServerError());
  // 同步传递客户端故障注入开关，覆盖内部读请求。
  options.debug().set_inject_random_client_error(requestCtx.debugFlags.injectClientError());
  // 沿用外层指定的注入点数量限制。
  options.debug().set_max_num_of_injection_points(requestCtx.debugFlags.numOfInjectPtsBeforeFail);
  // 显式请求校验和，后续非空读段依赖它合并整段结果。
  options.set_enableChecksum(true);
  // 传入复制用户身份，StorageClientImpl 在重试结束后把各项成败留在 reads 中。
  auto res = co_await components_.remoteClient->batchRead(reads, requestCtx.userInfo, options);
  // 这里仅处理批接口自身的失败，常规 batchReadWithRetry 即使有失败项也返回 Void。
  if (!res) {
    // 保留带宽限流错误，让外层复制请求按限流策略退避。
    if (res.error().code() == StorageClientCode::kBandwidthThrottled) {
      CO_RETURN_ERROR(res);
    }
    // 其余批调用错误统一映射为服务端错误并附上源区间信息。
    LOG_AND_RETURN_ERROR(StorageClientCode::kServerError,
                         "read remote chunks failed, chunks [{}], result {}",
                         fmt::join(chunks.begin(), chunks.end(), ", "),
                         res.error());
  }

  // 从空校验信息开始，首段可以是源块数据，也可以是缺块时本地填入的零。
  auto checksum = ChecksumInfo{};
  // 补零段没有远端返回的校验值，需按远端客户端的块校验配置本地计算。
  auto checksumType = components_.config.remote_storage_client().chunk_checksum_type();
  // 依照目标布局顺序合并各段，不能按网络完成顺序拼接校验和。
  for (size_t i = 0; i < chunks.size(); i++) {
    // 从原读操作取回实际长度、提交版本和数据校验值。
    const auto &read = reads[i];
    // 用对应源描述约束允许的版本和最大字节数。
    const auto &chunk = chunks[i];
    // 按源列表顺序遇错即返，缺块例外，须先用版本零与调用方的预期比对。
    if (read.statusCode() != StatusCode::kOK && read.statusCode() != StorageClientCode::kChunkNotFound) {
      // 单项限流也要穿透此层，否则复制客户端无法识别退避信号。
      if (read.statusCode() == StorageClientCode::kBandwidthThrottled) {
        // 保留原错误的状态码和说明。
        co_return makeError(read.result.lengthInfo.error());
      }
      // 客户端在发送前观察到取消时，将内部取消转换为服务拒绝。
      if (read.result.lengthInfo.error().code() == StorageClientCode::kRequestCanceled) {
        // 此处安装的取消回调只应在读取器停服时返回真。
        assert(stopped_);
        // 与入口已停止时返回同一错误，阻止继续拼装数据。
        co_return makeError(RPCCode::kRequestRefused, "server is stopping");
      }
      // 其他单项错误携带具体源块返回，前面已写入的切片不可提交。
      LOG_AND_RETURN_ERROR(StorageClientCode::kServerError,
                           "read remote chunk failed, chunk {}, result {}",
                           chunk,
                           read.status());
    }

    // 成功读使用已提交版本，缺块按版本零参与比对。
    auto readVer = read.status().isOK() ? read.result.commitVer : ChunkVer{0};
    // 预期版本零也要精确匹配，不能用后来新建的非零版本替代原来的空洞。
    if (readVer != chunk.chunkVer) {
      // 单独报告版本变化，让上层区分源数据改变和传输故障。
      LOG_AND_RETURN_ERROR(StorageClientCode::kChunkVersionChanged,
                           "remote chunk {} version changed, {} != {}",
                           chunk,
                           readVer,
                           chunk.chunkVer);
    }
    // 缺块通过版本检查后按零字节处理，整个区间交给补零分支。
    auto rsize = read.result.lengthInfo.value_or(0);
    // 返回长度超过预留区间违反读接口约定，不能继续计算剩余长度。
    if (rsize > chunk.length) {
      XLOGF(DFATAL, "Read chunk get more data than expected, {}, {}", chunk, read.result);
      // 把越界长度视作内部错误，防止无符号减法下溢。
      co_return makeError(StorageClientCode::kFoundBug);
    }
    // 只有实际读到数据才要求远端提供该段校验和。
    if (rsize) {
      // 已开启校验却缺少非空数据的校验类型，无法证明整段内容一致。
      if (read.result.checksum.type == ChecksumType::NONE) {
        XLOGF(DFATAL, "Checksum not set");
        // 禁止将缺失的校验值当作空段跳过。
        co_return makeError(StorageClientCode::kFoundBug);
      }
      // 用实际读取字节数合并有效前缀，短读留下的尾部随后单独计入。
      auto result = checksum.combine(read.result.checksum, rsize);
      // 已有累积值和新段算法不一致时合并失败。
      if (!result) {
        // 将校验合并失败报告给写入层，不返回部分校验和。
        LOG_AND_RETURN_ERROR(StorageClientCode::kServerError, "Failed to combine checksum, error: {}", result.error());
      }
    }
    // 短读只填尾部，版本为零的缺块则从切片起点填满。
    if (rsize < chunk.length) {
      // 越过已读前缀，避免覆盖从源端取得的数据。
      auto ptr = buffers[i].data() + rsize;
      // 只补足本段约定长度，不影响下一个源区间。
      auto length = chunk.length - rsize;
      // 清除复用缓冲区中的旧内容，让空洞在目标块中表现为零。
      memset(ptr, 0, length);
      // 紧接有效前缀合并这段零值的校验信息，下一源段排在补齐后的切片之后。
      auto result = checksum.combine(ChecksumInfo::create(checksumType, ptr, length), length);
      // 补零算法也必须能与已读前缀的算法合并。
      if (!result) {
        // 即使缓冲区已填满，校验合并失败仍须中止复制。
        LOG_AND_RETURN_ERROR(StorageClientCode::kServerError, "Failed to combine checksum, error: {}", result.error());
      }
    }
  }

  // 所有源段验证完成后，调用方把该值写入更新请求和本地写任务。
  co_return checksum;
}

}  // namespace hf3fs::storage
