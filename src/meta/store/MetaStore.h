#pragma once

#include <boost/core/ignore_unused.hpp>
#include <fcntl.h>
#include <folly/Likely.h>
#include <folly/lang/Bits.h>
#include <gtest/gtest_prod.h>
#include <memory>
#include <optional>
#include <queue>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "client/mgmtd/ICommonMgmtdClient.h"
#include "client/storage/StorageClient.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Service.h"
#include "meta/base/Config.h"
#include "meta/components/AclCache.h"
#include "meta/components/ChainAllocator.h"
#include "meta/components/FileHelper.h"
#include "meta/components/GcManager.h"
#include "meta/components/InodeIdAllocator.h"
#include "meta/components/MetaCache.h"
#include "meta/components/ResultCache.h"
#include "meta/components/SessionManager.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/PathResolve.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {
// 路径查询等只读逻辑仅依赖事务的读取接口。
using hf3fs::kv::IReadOnlyTransaction;
// 驱动统一接收读写事务，写操作通过它登记修改并提交。
using hf3fs::kv::IReadWriteTransaction;

// 按响应类型约束一次元数据操作的执行、重试通知和最终收尾。
template <typename Rsp>
class IOperation {
 public:
  // 服务层从工厂返回的指针类型推导协程应答类型。
  using RspT = Rsp;

  // 允许持有接口指针的调用方释放具体操作及其暂存状态。
  virtual ~IOperation() = default;

  // 驱动据此执行只读准入检查，并决定是否进入提交路径。
  virtual bool isReadOnly() = 0;
  // 默认允许策略重试提交结果未知的事务，即使本操作未启用下方的幂等记录。
  virtual bool retryMaybeCommitted() { return true; }

  // 删除和重命名按请求决定是否查重，返回真时须填入两个非零 UUID。
  virtual bool needIdempotent(Uuid &clientId, Uuid &requestId) const {
    // 默认实现不读写这两个输出参数。
    boost::ignore_unused(clientId, requestId);
    // 未显式启用时跳过持久化去重，由操作自身界定重复执行的语义。
    return false;
  }

  // 在执行前提供稳定的操作名，未覆盖的实现共用默认监控分类。
  virtual std::string_view name() const { return "other"; }
  // Outcome known only after the operation ran (for example a cache hit),
  // reported as `tag` on the completion samples; empty means none. name() is
  // fixed by the request and also labels the in-flight gauge.
  // 完成时可额外报告缓存命中等结果，空值表示无需细分样本。
  virtual std::string_view outcome() const { return {}; }
  // 未关联用户的操作以哨兵值上报，普通请求可从用户信息取实际编号。
  virtual flat::Uid user() const { return flat::Uid(-1); }

  // 借用当前事务执行一次尝试，返回成功值仍可能遇到后续提交错误。
  virtual CoTryTask<Rsp> run(IReadWriteTransaction &) = 0;

  // 驱动在询问重试策略前通知操作清理尝试状态，收到通知不代表一定会再执行。
  virtual void retry(const Status &) = 0;
  // 驱动把最终成功或失败交给操作收尾，批量实现还要通知各自的等待者。
  virtual void finish(const Result<Rsp> &) = 0;

  // 让事务包装器以可调用对象的形式复用虚函数入口。
  CoTryTask<Rsp> operator()(IReadWriteTransaction &txn) { return run(txn); }
};

// 集中持有元数据操作依赖，工厂按请求构造对象，执行与提交由服务层驱动。
class MetaStore {
 public:
  // 配置和追踪日志按引用借用，其余传入组件通过共享指针维持生命周期。
  MetaStore(const Config &config,
            analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog,
            std::shared_ptr<Distributor> distributor,
            std::shared_ptr<InodeIdAllocator> inodeAlloc,
            std::shared_ptr<IChainAllocator> chainAlloc,
            std::shared_ptr<FileHelper> fileHelper,
            std::shared_ptr<SessionManager> sessionManager,
            std::shared_ptr<GcManager> gcManager,
            std::shared_ptr<MetaCache> cache = nullptr)
      : config_(config),
        metaEventTraceLog_(metaEventTraceLog),
        distributor_(distributor),
        inodeAlloc_(inodeAlloc),
        chainAlloc_(chainAlloc),
        fileHelper_(fileHelper),
        sessionManager_(sessionManager),
        gcManager_(gcManager),
        // 为目录权限缓存设置约两百万项的容量参数。
        aclCache_(2 << 20 /* 2m acl */),
        // 同步和关闭结果缓存按构造时的容量与有效期初始化。
        resultCache_(config.sync_close_result_cache_max_entries(), config.sync_close_result_cache_ttl()),
        // 接管可选的元数据缓存引用，未提供时仍可通过事务直接读取。
        cache_(std::move(cache)) {}

  // 供完成回调或直接记日志的操作追加结构化事件。
  auto &getEventTraceLog() { return metaEventTraceLog_; }
  // 符合缓存条件的同步和关闭请求在排队前查一次，轮到本批执行时再查前一批刚发布的结果。
  auto &getResultCache() { return resultCache_; }
  // The cache to read through, or null: no FDB-backed cache client in this
  // process, cached reads switched off, or waiting for the re-enable GRV.
  // 只在当前允许缓存读时借出指针，调用者应保留存储实例的生命周期。
  MetaCache *readCache() const {
    // 依次检查读开关、缓存实例和版本就绪状态，任一不满足便退回普通读取。
    return config_.meta_cache().enable_read() && cache_ && cache_->readReady() ? cache_.get() : nullptr;
  }
  // The version labeling `inode` in a reply for conditional stats, or 0: only
  // while this process validates copies, and never for an inode whose
  // visibility a not-modified reply could not check: an unlinked one
  // (allow_stat_deleted_inodes).
  // 为属性应答选择可供后续条件查询验证的版本，零表示不提供标签。
  uint64_t labelOf(const meta::Inode &inode, uint64_t version) const {
    // 生成应答时重新检查读资格，缓存可能在操作期间被停用。
    const auto *cache = readCache();
    // 必须能验证缓存副本且节点仍有链接，否则客户端需要重新查询可见性。
    return cache && !cache->skipsValidation() && inode.nlink ? version : 0;
  }

  // 用响应类型指定操作接口，驱动只借用该接口。
  template <typename Rsp>
  using Op = IOperation<Rsp>;

  // 工厂把操作的独占所有权交给调用方，使同一对象能跨事务重试保留状态。
  template <typename Rsp>
  using OpPtr = std::unique_ptr<IOperation<Rsp>>;

  // 由外部提供链分配器构造建根操作，供服务实例之外的初始化流程使用。
  static OpPtr<Void> initFileSystem(IChainAllocator &chainAlloc, Layout rootLayout);

  // MetaOperator::init 收到布局才走此入口，布局参数不带请求期限，仍受服务只读限制。
  OpPtr<Void> initFs(Layout rootLayout) { return MetaStore::initFileSystem(*chainAlloc_, rootLayout); }

  // 通过文件辅助组件查询文件系统容量等统计信息。
  OpPtr<StatFsRsp> statFs(const StatFsReq &req);

  // 查询单个节点属性，在允许缓存验证时可携带条件查询版本。
  OpPtr<StatRsp> stat(const StatReq &req);

  // 按节点编号批量查询属性，响应按请求位置对应各项结果。
  OpPtr<BatchStatRsp> batchStat(const BatchStatReq &req);

  // 批量解析路径并查询属性，路径中的父目录参与寻址。
  OpPtr<BatchStatByPathRsp> batchStatByPath(const BatchStatByPathReq &req);

  // 跟随符号链接解析实际路径，绝对路径还需向上追溯祖先。
  OpPtr<GetRealPathRsp> getRealPath(const GetRealPathReq &req);

  // 仅无会话、按只读方式打开且未指定 O_TRUNC 或 O_CREAT 时，驱动才跳过提交。
  OpPtr<OpenRsp> open(OpenReq &req);

  // 创建前先尝试打开已有目标，末项缺失时可将请求改写为父编号和文件名供批处理。
  OpPtr<CreateRsp> tryOpen(CreateReq &req);

  // 按路径补建缺失的目录层级，复用已有的父目录。
  OpPtr<MkdirsRsp> mkdirs(const MkdirsReq &req);

  // 新建符号链接节点及目录项，节点保存目标路径。
  OpPtr<SymlinkRsp> symlink(const SymlinkReq &req);
  // 为命名管道或本地域套接字创建特殊节点。
  OpPtr<MknodRsp> mknod(const MknodReq &req);

  // 删除目录项，按节点类型和目录内容选择直接移除或交给回收管理器。
  OpPtr<RemoveRsp> remove(const RemoveReq &req);

  // 交换和移入回收站必须带有效 UUID 并查重，其他重命名还取决于 idempotent_rename。
  OpPtr<RenameRsp> rename(const RenameReq &req);

  // 分页列出目录项，按请求决定是否随页返回节点属性。
  OpPtr<ListRsp> list(const ListReq &req);

  // 此处保留同步操作声明，服务层实际按节点分发同步请求并交给批处理。
  OpPtr<SyncRsp> sync(const SyncReq &req);

  // 新增指向已有节点的目录项并维护其硬链接计数。
  OpPtr<HardLinkRsp> hardLink(const HardLinkReq &req);

  // 校验权限后按请求修改节点属性，具体可改字段受节点状态限制。
  OpPtr<SetAttrRsp> setAttr(const SetAttrReq &req);

  // 为请求列出的会话写入清理标记，实际清理与标记写入分开。
  OpPtr<PruneSessionRsp> pruneSession(const PruneSessionReq &req);

  OpPtr<TestRpcRsp> testRpc(const TestRpcReq &req);

  // 在目录元数据中记录或解除客户端持有的锁，按客户端标识核验归属。
  OpPtr<LockDirectoryRsp> lockDirectory(const LockDirectoryReq &req);

  // 校验文件和写会话状态后登记迁移中的次布局。
  OpPtr<StartMigrationRsp> startMigration(const StartMigrationReq &req);

  // 将迁移完成的次布局切为主布局，并把原布局标为过期。
  OpPtr<CompleteMigrationRsp> completeMigration(const CompleteMigrationReq &req);

  // 仅清除已标为过期的次布局信息，不能用来中断进行中的迁移。
  OpPtr<RemoveSecondLayoutRsp> removeSecondLayout(const RemoveSecondLayoutReq &req);

 private:
  template <typename>
  FRIEND_TEST(TestRemove, GC);

  // 允许各响应类型的操作基类封装对私有组件的访问。
  template <typename Rsp>
  friend class Operation;

  // 借用服务配置，操作执行时可读取当前开关和限制。
  const Config &config_;
  // 外部持有的结构化日志接收操作产生的元数据追踪记录。
  analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog_;
  // 批量操作借助分发器核实当前节点是否负责目标编号。
  std::shared_ptr<Distributor> distributor_;
  // 多个创建操作共享编号分配器，取号与提交节点记录是两个步骤。
  std::shared_ptr<InodeIdAllocator> inodeAlloc_;
  // 共享布局校验和链分配能力，供初始化、创建和迁移使用。
  std::shared_ptr<IChainAllocator> chainAlloc_;
  // 封装容量、文件长度及对象目录内容等需要向存储侧查询的信息。
  std::shared_ptr<FileHelper> fileHelper_;
  // 共享会话管理组件，生命周期跨越单个打开或关闭请求。
  std::shared_ptr<SessionManager> sessionManager_;
  // 删除和覆盖目标时由回收管理器协调目录项移除及后续回收。
  std::shared_ptr<GcManager> gcManager_;
  // 实例内复用按目录编号查询的访问权限，路径解析时受缓存时效限制。
  AclCache aclCache_;
  // 进程内短期重放同步与关闭结果，生命周期独立于事务中的幂等记录。
  ResultCache resultCache_;
  // 可选共享指针持有元数据缓存，存在实例也须先通过读就绪检查。
  std::shared_ptr<MetaCache> cache_;  // null without an FDB-backed cache client
};

}  // namespace hf3fs::meta::server
