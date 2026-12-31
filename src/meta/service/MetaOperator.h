#pragma once

#include <arrow/util/macros.h>
#include <atomic>
#include <folly/Likely.h>
#include <folly/Utility.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/functional/Invoke.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/mgmtd/IMgmtdClientForServer.h"
#include "client/storage/StorageClient.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Coroutine.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Result.h"
#include "core/user/UserStoreEx.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "fdb/FDBRetryStrategy.h"
#include "meta/base/Config.h"
#include "meta/components/AtimeTracker.h"
#include "meta/components/BalancedChainAllocator.h"
#include "meta/components/ChainAllocator.h"
#include "meta/components/Distributor.h"
#include "meta/components/FileHelper.h"
#include "meta/components/Forward.h"
#include "meta/components/GcManager.h"
#include "meta/components/ReadSessionManager.h"
#include "meta/components/SessionManager.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/ops/BatchOperation.h"

namespace hf3fs::meta::server {

// 批操作在同一 inode 上汇集多种请求，具体等待项由各自协程持有。
class BatchedOp;

// MetaServer 持有这一固定地址的分派器，服务包装器和后台回调都借用它。
class MetaOperator : public folly::NonCopyableNonMovable {
 public:
  // 接收共享的存储依赖并接管转发器，可选缓存和读会话目录由服务端按配置接入。
  MetaOperator(const Config &cfg,
               flat::NodeId nodeId,
               std::shared_ptr<kv::IKVEngine> kvEngine,
               std::shared_ptr<client::ICommonMgmtdClient> mgmtdClient,
               std::shared_ptr<storage::client::StorageClient> storageClient,
               std::vector<std::shared_ptr<storage::client::StorageClient>> gcStorageClients,
               std::unique_ptr<Forward> forward,
               std::shared_ptr<MetaCache> cache = nullptr,
               meta_cache_directory::client::ReadSessionClient *readSessions = nullptr);

  // 让服务包装器和 JSON 分派读取同一份实时策略。
  const Config &config() const { return config_; }

  // MetaServer 仅为内存库传入根布局，其他后端直接准备事件日志和回收组件。
  CoTryTask<void> init(std::optional<Layout> rootLayout);

  // 由服务端提供后台执行器组，在初始化成功后启动各组件。
  void start(CPUExecutorGroup &exec);
  // 在服务停止前通知扫描循环退出并尝试更新节点分布。
  void beforeStop();
  // 等待后台工作结束后关闭各组件共用的事件日志。
  void afterStop();

  // 接收不透明的 JSON 请求，返回正文及需要刷新属性的目标。
  CoTryTask<JsonRsp> jsonRequest(JsonReq req);

  // 返回按当前认证策略处理后的调用者身份。
  CoTryTask<AuthRsp> authenticate(AuthReq req);

  // 读取后台刷新的容量快照，过期时让调用方稍后重试。
  CoTryTask<StatFsRsp> statFs(StatFsReq req);

  // 按路径或 inode 查询属性，条件查询可用版本确认客户端已有副本。
  CoTryTask<StatRsp> stat(StatReq req);

  // 有路径时跟随链接解析，仅给 inode 时只支持回溯目录的绝对路径。
  CoTryTask<GetRealPathRsp> getRealPath(GetRealPathReq req);

  // 打开已存在的目标，具体访问检查和会话处理交给存储层操作。
  CoTryTask<OpenRsp> open(OpenReq req);

  // 按文件编号归并关闭请求，允许会话管理器复用同一入口。
  CoTryTask<CloseRsp> close(CloseReq req);

  // 多级路径先尝试打开，需创建时按最终父目录归并请求。
  CoTryTask<CreateRsp> create(CreateReq req);

  // 在同一元数据操作中处理目录路径及缺失层级。
  CoTryTask<MkdirsRsp> mkdirs(MkdirsReq req);

  // 创建保存目标路径的符号链接。
  CoTryTask<SymlinkRsp> symlink(SymlinkReq req);

  // 在父目录下创建特殊文件，例如命名管道或套接字。
  CoTryTask<MknodRsp> mknod(MknodReq req);

  // 删除请求由入口节点执行，递归策略由请求和服务端检查共同决定。
  CoTryTask<RemoveRsp> remove(RemoveReq req);

  // 在入口节点处理源、目标路径以及移入回收站的语义。
  CoTryTask<RenameRsp> rename(RenameReq req);

  // 按目录和分页条件返回一段目录项。
  CoTryTask<ListRsp> list(ListReq req);

  // 保留旧协议方法号，旧客户端调用只会收到未实现错误。
  CoTryTask<TruncateRsp> truncate(TruncateReq req);

  // 按 inode 同步长度和时间，截断请求还需通过写入身份检查。
  CoTryTask<SyncRsp> sync(SyncReq req);

  // 为已有 inode 添加新的目录项。
  CoTryTask<HardLinkRsp> hardLink(HardLinkReq req);

  // 有路径时单独解析目标，仅有 inode 时与同一目标的其他请求合批。
  CoTryTask<SetAttrRsp> setAttr(SetAttrReq req);

  // 成功只确认清理记录已写入，会话管理器扫描后才删除匹配会话并按配置安排补充关闭。
  CoTryTask<PruneSessionRsp> pruneSession(PruneSessionReq req);

  CoTryTask<DropUserCacheRsp> dropUserCache(DropUserCacheReq req);

  // 按客户端身份修改目录上的持久锁状态。
  CoTryTask<LockDirectoryRsp> lockDirectory(LockDirectoryReq req);

  CoTryTask<TestRpcRsp> testRpc(TestRpcReq req);

  // 按编号批查属性，空项只有回显同一位置的非零请求版本才表示客户端副本仍有效。
  CoTryTask<BatchStatRsp> batchStat(BatchStatReq req);

  // 按路径批量查询，每个位置可独立携带 inode 或失败状态。
  CoTryTask<BatchStatByPathRsp> batchStatByPath(BatchStatByPathReq req);

  // 为迁移登记目标布局，文件暂时保留原主布局。
  CoTryTask<StartMigrationRsp> startMigration(StartMigrationReq req);

  // 将迁移目标切为主布局，旧布局转为待移除状态。
  CoTryTask<CompleteMigrationRsp> completeMigration(CompleteMigrationReq req);

  // 仅清除已标记过期的副布局元数据。
  CoTryTask<RemoveSecondLayoutRsp> removeSecondLayout(RemoveSecondLayoutReq req);

  // 接收访问时间上报，成功应答不保证对应时间已写入事务。
  CoTryTask<BatchUpdateAtimeRsp> batchUpdateAtime(BatchUpdateAtimeReq req);
  // 向目录服务上报挂载端仍在读取的 inode。
  CoTryTask<ReportReadSessionsRsp> reportReadSessions(ReportReadSessionsReq req);
  // 按输入顺序返回保护期上界，持有时用向上取整的完整秒数，空闲时为零。
  CoTryTask<QueryReadSessionsRsp> queryReadSessions(QueryReadSessionsReq req);

 private:
  friend class MockMeta;

  FRIEND_TEST(TestSyncCloseReplay, QueuedRetries);
  FRIEND_TEST(TestSyncCloseReplay, MixedBatch);

  template <typename>
  FRIEND_TEST(TestBatchOp, batch);

  template <typename>
  FRIEND_TEST(TestCreate, batch);

  // 本节点每个调度键只有一个执行批次，映射项只保存仍可追加请求的下一批。
  class Batch {
   public:
    // 在分片锁内同时登记下一批及其首个请求的唤醒信号。
    void setNext(BatchedOp *op, folly::coro::Baton *baton) {
      // 批次所有权留在首个请求的协程中，这里只保存借用地址。
      next = op;
      // 前一批结束时通过这个信号让下一批首个请求开始执行。
      nextBaton = baton;
    }

    // 由前一批在分片锁内交接执行权，返回值决定是否保留映射项。
    bool wakeupNext() {
      // 没有后继批次时无需发送通知。
      if (!next) {
        // 通知调用方可删除占位，让下次请求直接启动。
        return false;
      }
      // 只通知后继批次的执行者，分片锁阻止新请求在通知和清空指针之间追加。
      nextBaton->post();
      // 清除已交接的批次地址，后续到达的请求必须另组一批。
      next = nullptr;
      // 同步解除对首个等待项的借用，防止重复通知。
      nextBaton = nullptr;
      // 保留该 inode 的占位，避免新请求与刚唤醒的批次并行执行。
      return true;
    }

    // 调用方在持有分片锁时查看仍可追加请求的批次。
    BatchedOp *getNext() const { return next; }

   private:
    // 空指针表示尚无排队批次，当前执行的批次不存放在这里。
    BatchedOp *next = nullptr;
    // 信号位于后继批次首个请求的等待项内，与批次指针成对使用。
    folly::coro::Baton *nextBaton = nullptr;
  };

  // 为一次事务执行读取退避上限、重试次数及提交结果不明时的默认策略。
  kv::FDBRetryStrategy::Config createRetryConfig() const;
  // 用当前配置构造独立策略，runOp 和 runBatch 则把配置交给驱动按操作调整。
  kv::FDBRetryStrategy createRetryStrategy() const { return kv::FDBRetryStrategy(createRetryConfig()); }

  // 用 MetaStore 的成员函数创建具体操作，由返回类型推导对应响应。
  template <typename Func, typename Arg>
  auto runOp(Func &&func,
             Arg &&arg) -> CoTryTask<typename std::invoke_result_t<Func, MetaStore, Arg &&>::element_type::RspT>;

  // 注册等待项，只有负责执行整批的请求才拿到批次所有权。
  template <typename Req, typename Rsp>
  std::unique_ptr<BatchedOp> addBatchReq(InodeId inodeId, BatchedOp::Waiter<Req, Rsp> &waiter) {
    // 将查表、选定执行者和追加请求放在同一分片临界区。
    auto func = [&](auto &map) {
      // 按 inode 尝试占位，插入结果区分空闲和已有批次两种状态。
      auto [iter, inserted] = map.try_emplace(inodeId);
      // 后继批次信息只在本次持锁回调内访问。
      auto &batch = iter->second;
      // 新建映射项的请求无需等待前一批交接。
      if (inserted) {
        // 新占位不应携带其他协程的批次地址。
        assert(!batch.getNext());
        // 首个请求独占新批次，执行中的批次不会开放给后来者追加。
        auto op = std::make_unique<BatchedOp>(*metaStore_, inodeId);
        // 批次按引用登记等待项，实际请求仍保存在调用协程中。
        op->add(waiter);
        // 提前发出启动信号，使首个请求离开分片锁后即可继续。
        waiter.baton.post();
        // 将执行责任交给当前协程，映射中只留下占位。
        return op;
      // 当前批次尚在执行且没有后继时，由本请求创建下一批。
      } else if (!batch.getNext()) {
        // 后继批次单独持有请求集合，避免修改正在执行的集合。
        auto op = std::make_unique<BatchedOp>(*metaStore_, inodeId);
        // 本请求既是后继批次的第一项，也是将来的执行者。
        op->add(waiter);
        // 留下批次地址供追加，并让前一批负责发出启动信号。
        batch.setNext(op.get(), &waiter.baton);
        // 等待交接期间由返回的独占指针维持后继批次存活。
        return op;
      // 已有后继时，本请求只需等待自己的结果。
      } else {
        // 在锁内借用尚未开始执行的后继批次。
        auto next = batch.getNext();
        // 计数包含后继批次的首个请求，不含当前执行批次。
        auto num_reqs = next->numReqs();
        // 上限为零表示不限量，否则已有请求数达到上限就拒绝追加。
        if (UNLIKELY(config_.max_batch_operations() != 0 && num_reqs >= config_.max_batch_operations())) {
          auto msg = fmt::format("too many batch operations on {}", inodeId);
          XLOG(WARN, msg);
          // 将繁忙错误写入本请求，已排队的请求不受影响。
          waiter.result = makeError(MetaCode::kBusy, std::move(msg));
          // 被拒请求不会收到整批完成通知，必须在此自行唤醒。
          waiter.baton.post();
        // 未达上限时继续合并到同一个后继批次。
        } else {
          // 在追加前按已有请求数每满一千零二十四项提示一次积压。
          if (num_reqs && num_reqs % 1024 == 0) {
            XLOGF(WARN, "{} batch operations on {}", num_reqs, inodeId);
          }
          // 跟随者的等待项留在自身协程中，直到整批收尾时收到单项结果。
          next->add(waiter);
        }
        // 追加和拒绝都不转交执行权，调用方只读取等待项。
        return std::unique_ptr<BatchedOp>();
      }
    };
    // 按编号选择互斥锁，与完成时的交接互斥，返回后才等待信号或执行事务。
    return batches_.withLock(func, inodeId);
  }

  // 接管批次并在成功或失败后交接同一 inode 的执行权。
  CoTryTask<Inode> runBatch(InodeId inodeId,
                            std::unique_ptr<BatchedOp> op,
                            std::optional<SteadyTime> deadline = std::nullopt);

  // 每个调用协程持有自己的请求和结果，执行者额外负责运行整批。
  template <typename Req, typename Rsp>
  CoTryTask<Rsp> runInBatch(InodeId inodeId, Req req);

  // 按令牌核实调用者并就地更新身份信息，失败计入对应用户的指标。
  CoTryTask<void> authenticate(UserInfo &userInfo);
  // The user store entry of `uid`, empty if not registered.
  // 将未注册用户表示为空值，保留其他查询错误。
  CoTryTask<std::optional<flat::UserAttr>> findUser(Uid uid);
  // For an authenticated request that may be a chown-transfer (SetAttr::chownTransfer): fills the caller's
  // capabilities if authenticate_allow_any_uid skipped them, and SetAttrReq::transferTarget when the target is a
  // registered user other than uid 0 and without root, admin or chown-transfer.
  // 为可能的属主转让补齐可信身份，最终权限仍由目标 inode 的检查决定。
  CoTryTask<void> prepareTransfer(SetAttrReq &req);

  // 借用服务端配置，后台任务和请求路径都可能读取热更新值。
  const Config &config_;
  // 本节点编号用于分布选择及判断是否负责清理幂等记录。
  flat::NodeId nodeId_;
  // 会话、回收和元数据操作共享此日志，关闭顺序晚于后台任务。
  analytics::StructuredTraceLog<MetaEventTrace> metaEventTraceLog_;
  // 持有事务工厂，供普通操作、批次及后台清理创建独立事务。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 共享管理客户端，提供节点视图和存储路由信息。
  std::shared_ptr<client::ICommonMgmtdClient> mgmtd_;
  // 按活动节点视图选择 inode 归属，供本地执行和远端转发分流。
  std::shared_ptr<Distributor> distributor_;
  // 共享用户查询缓存和令牌认证入口，转让资格也从这里核实。
  std::shared_ptr<core::UserStoreEx> userStore_;
  // 为创建操作及回收组件提供 inode 编号分配能力。
  std::shared_ptr<InodeIdAllocator> inodeIdAlloc_;
  // 根据管理和存储信息为文件布局选择存储链。
  std::shared_ptr<BalancedChainAllocator> chainAlloc_;
  // 封装空间统计及文件长度探测，供前台操作和回收任务共用。
  std::shared_ptr<FileHelper> fileHelper_;
  // 管理文件会话扫描和关闭任务，通过回调重新进入 close。
  std::shared_ptr<SessionManager> sessionManager_;
  // 负责回收队列和工作协程，删除前可回查读会话状态。
  std::shared_ptr<GcManager> gcManager_;
  // 独占跨节点转发器，其并发额度由各类转发共享。
  std::unique_ptr<Forward> forward_;
  // 持有读会话管理器，目录客户端由外部提供且可能为空。
  std::unique_ptr<ReadSessionManager> readSessions_;

  // 拥有构造具体操作的 MetaStore 及其中的同步和关闭结果缓存。
  std::unique_ptr<MetaStore> metaStore_;

  // 创建按父目录编号、其余批请求按目标编号分到 63 片，片锁只保护排队和交接，不覆盖事务执行。
  Shards<std::map<InodeId, Batch>, 63> batches_;

  // 停止阶段置位，幂等记录扫描在下一页开始前观察该标志。
  std::atomic_bool stop_{false};
  // 托管周期清理任务，停止时等待引用本对象的回调退出。
  std::unique_ptr<BackgroundRunner> bgRunner_;

  // 持有访问时间缓冲和刷新任务，即使初始禁用也支持运行时开启。
  std::unique_ptr<AtimeTracker> atimeTracker_;
};
}  // namespace hf3fs::meta::server
