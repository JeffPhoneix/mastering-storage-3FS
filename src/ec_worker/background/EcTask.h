#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "client/meta/MetaClient.h"
#include "client/mgmtd/IMgmtdClientForAdmin.h"
#include "client/storage/StorageClient.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/net/ib/RDMABuf.h"
#include "erasure_coding/IErasureCode.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/migration/SerdeService.h"
#include "fbs/storage/Common.h"

namespace hf3fs::ec_worker::server {

// 任务通过服务实现借用存储客户端并记录本节点的编码事件。
struct EcWorkerOperatorImpl;

// 扫描器为每个满足大小门槛的源块建立一条记录，按链保留提交顺序以便推进扫描进度。
struct JobInfo {
  // 同一源链上的同一块共用一个登记键，目标链表版本不参与去重。
  using JobId = std::pair<flat::ChainId, storage::ChunkId>;

  // 列出该块的源 CR 链也是编码时读取原数据和更新元数据的链。
  flat::ChainId chainId;
  // 取自扫描结果的块编号，存储客户端会检查它是否为合法的 Blob 编号。
  storage::ChunkId chunkId;
  // 映射指定的目标 EC 链表用于查找存放分片的链。
  flat::ChainTableId ecTableId;
  // 与链表编号一起指定扫描时选中的版本，供客户端解析目标链组。
  flat::ChainTableVersion ecTableVersion;
  // 目标组在 EC 链表中的起始下标等于源组序号乘以每组 EC 链数。
  uint32_t ecChainStart;
  // 保存源块元数据中的时间戳，扫描器用它更新该链的内存进度。
  hf3fs::UtcTime timestamp;
  // 沿用 CR 到 EC 映射中的编码算法、数据分片数和校验分片数。
  erasure_coding::EncodingArgs encodingArgs;
  // 拒绝提交或编码失败均保留假值，扫描器等本批结束后只越过连续成功的记录。
  bool success{false};

  // 按源位置生成执行器的查重键，扫描时间不同也能识别重复提交。
  JobId getId() { return std::make_pair(chainId, chunkId); }
};

// 每个任务只转换一个源块，执行器须持有任务对象直到其成员协程结束。
class EcTask : public folly::MoveOnly {
 public:
  // 服务实现和缓冲池由外部持有，身份、作业和编码参数均按值传入。
  EcTask(EcWorkerOperatorImpl *impl,
         net::RDMABufPool *rdmabufPool,
         flat::UserInfo userInfo,
         JobInfo job,
         erasure_coding::EncodingArgs args);
  // 等待缓冲区后发起单块编码，退出时通过已安装的回调报告结果。
  CoTryTask<Void> run();
  // 在指定执行器上启动受停止令牌控制的协程，返回时编码可能仍在进行。
  Result<Void> start(folly::Executor &executor, CancellationToken stopToken);
  // 已启动时阻塞等待协程结束，返回值不转交协程内部的编码错误。
  Result<Void> join();
  // 启动前安装结果接收函数，参数表示存储客户端是否将本次操作判为成功。
  void setCompletionCallback(std::function<void(bool)> cb);

 protected:
  // 借用创建执行器的服务实现，服务停机时先等编码任务结束再销毁它。
  EcWorkerOperatorImpl *impl_;
  // 指向执行器持有的共享池，等待缓冲区期间也依赖该池存活。
  net::RDMABufPool *rdmabufPool_;
  // 传给批量编码接口的存储身份随任务保存，跨协程挂起仍可使用。
  flat::UserInfo userInfo_;
  // 启动后保存协程的完成信号，未启动时为空，等待方只检查是否就绪。
  folly::SemiFuture<Result<Void>> future_;
  // 提交时复制的源块和目标链组信息，扫描器读取的成功标志位于另一份共享记录中。
  JobInfo job_;
  // 执行器安装的回调持有原始作业记录，使扫描提前退出后仍能写回结果。
  std::function<void(bool)> completionCallback_;
  // 单独保存传给编码接口的参数，客户端读取源块后按此配置生成分片。
  erasure_coding::EncodingArgs args_;
};

}  // namespace hf3fs::ec_worker::server