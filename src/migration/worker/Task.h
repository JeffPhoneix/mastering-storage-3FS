#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

#include "client/meta/MetaClient.h"
#include "client/mgmtd/IMgmtdClientForAdmin.h"
#include "client/storage/StorageClient.h"
#include "fbs/migration/SerdeService.h"
#include "migration/store/FileStore.h"
#include "migration/store/JobStore.h"

namespace hf3fs::migration {

// 按打包后的块标识排序，跨链汇总后仍可按块号合并校验值。
using ChunkMetaMap = std::map<storage::ChunkId, storage::ChunkMeta>;

// 复制和清理共用任务调度、取消及按布局枚举块的实现。
class Task : public folly::MoveOnly {
 public:
  // 由执行器在任务表中原位构造，传入的客户端、状态库和作业须活到协程结束。
  Task(meta::client::MetaClient &metaClient,
       storage::client::StorageClient &storageClient,
       const std::shared_ptr<flat::RoutingInfo> &routingInfo,
       const flat::UserInfo &userInfo,
       JobStore &jobStore,
       FileStore &fileStore,
       JobInfo &job);

  // 析构不主动等待，持有方应在任务结束后再销毁对象。
  virtual ~Task() = default;

  // 派生类实现各自的文件批处理循环，结果由启动时保存的 Future 承接。
  virtual CoTryTask<Void> run() = 0;

  // 把任务交给指定执行器，调用成功只表示已调度。
  virtual Result<Void> start(folly::Executor &executor);

  // 等待有效的 Future 就绪，调用者拿不到协程内部的业务错误。
  virtual Result<Void> join();

  // 请求协作式取消并等待退出，未响应取消的操作仍可能阻塞调用者。
  virtual Result<Void> terminate();

  // 调度循环据此决定能否擦除任务，成功和失败都会就绪。
  bool isReady() const { return future_.isReady(); }

  // 回收日志借用所属作业，引用仍指向执行器的运行记录。
  const JobInfo &job() { return job_; }

  // 默认枚举主布局，指定副布局时调用者须先确认该布局存在。
  CoTryTask<ChunkMetaMap> listChunks(const meta::Inode &inode, meta::LayoutType layoutType = meta::LayoutType::PRIMARY);

  // 按块标识顺序折合元数据校验值，供切换和清理前分别比对。
  storage::ChecksumInfo computeChecksum(const ChunkMetaMap &chunks);

 protected:
  // 借用元数据客户端查询 inode 并提交布局状态变更。
  meta::client::MetaClient &metaClient_;
  // 借用存储客户端列块和发起服务端复制。
  storage::client::StorageClient &storageClient_;
  // 共享启动时取得的路由，解析两套布局中的链引用。
  std::shared_ptr<flat::RoutingInfo> routingInfo_;
  // 请求使用当前执行器的身份，即使作业是从先前运行留下的记录中恢复的。
  const flat::UserInfo userInfo_;
  // 两个任务都替换整份作业状态，作业库不校验旧版本，较晚写入的快照可能覆盖另一方的进度。
  JobStore &jobStore_;
  // 文件库保存逐文件状态及更新时间，连接复制和清理两个阶段。
  FileStore &fileStore_;
  // 同一作业的两个协程直接读写这份记录，此类没有为计数和快照加锁。
  JobInfo &job_;
  // 每个任务独立发出取消请求，令牌在启动时绑定到运行协程。
  CancellationSource cancel_;
  // 初始为空，启动后供轮询回收、正常等待和取消等待共用。
  folly::SemiFuture<Result<Void>> future_;
};

}  // namespace hf3fs::migration
