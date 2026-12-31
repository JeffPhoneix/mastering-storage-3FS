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

// 扫描器在剩余配额内为达到最小字节数的源块建立记录，按链保留提交顺序。
struct JobInfo {
  // 同一源链上的同一块共用一个登记键，目标链表版本不参与去重。
  using JobId = std::pair<flat::ChainId, storage::ChunkId>;

  // 客户端从这条 CR 链读取完整副本，分片写完后仍在这条链上发布布局。
  flat::ChainId chainId;
  // 取自扫描结果的块编号，存储客户端会检查它是否为合法的 Blob 编号。
  storage::ChunkId chunkId;
  // CR 到 EC 的映射指定目标链表，客户端按表内位置选出分片链。
  flat::ChainTableId ecTableId;
  // 与链表编号一起指定扫描时选中的版本，供客户端解析目标链组。
  flat::ChainTableVersion ecTableVersion;
  // 目标组在 EC 链表中的起始下标等于组号乘以数据片与校验片的总数。
  uint32_t ecChainStart;
  // 源块的 UTC 修改时间精确到微秒，扫描器用连续成功记录的时间更新下轮列举下界。
  hf3fs::UtcTime timestamp;
  // 沿用 CR 到 EC 映射中的编码算法、数据分片数和校验分片数。
  erasure_coding::EncodingArgs encodingArgs;
  // 提交被拒时保持 false，已调度的任务在退出时回写，扫描器等 join 返回后才读取。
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