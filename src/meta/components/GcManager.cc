#include "meta/components/GcManager.h"

#include <algorithm>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <linux/fs.h>
#include <string_view>

#include "client/blobdir/BlobDirectory.h"
#include "common/utils/Path.h"
#include "common/utils/RequestInfo.h"
#include "common/utils/StatusCode.h"
#include "meta/components/FileHelper.h"
#include "meta/components/GcLegacyQueues.h"
#include "meta/components/GcQueues.h"
#include "meta/store/Inode.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

// 文件空间策略的基础延迟按毫秒记录，便于和实际准入窗口对照。
monitor::ValueRecorder GcManager::gcFileDelayMs_("meta_server.gc_file_delay_ms", std::nullopt, false, true);
// 目录使用独立的基础延迟指标，避免与文件阈值混淆。
monitor::ValueRecorder GcManager::gcDirectoryDelayMs_("meta_server.gc_directory_delay_ms", std::nullopt, false, true);

namespace {
// 按工作闭包的成功返回计数，文件合批只计一次，墓碑重新入队也可能计成功。
monitor::CountRecorder gcSuccCount("meta_server.gc_success");
// 文件批次即使只有部分文件失败，整体错误也计入该分类。
monitor::CountRecorder gcFailCount("meta_server.gc_fail");
// 成功任务从工作协程开始执行到闭包返回计时，排队等待另计。
monitor::LatencyRecorder gcLatency("meta_server.gc_latency");
// 普通文件按成功文件采样，Blob 目录按成功清扫轮次采样。
monitor::DistributionRecorder chunksDist("meta_server.gc_chunks");
// 文件有效等待时间还受会话限制，负一表示缺少必需的扫描结果。
monitor::ValueRecorder gcEffectiveFileDelayMs("meta_server.gc_effective_file_delay_ms", std::nullopt, false, true);
// 目录有效等待时间包含分布式执行所需的固定安全窗口。
monitor::ValueRecorder gcEffectiveDirectoryDelayMs("meta_server.gc_effective_directory_delay_ms",
                                                   std::nullopt,
                                                   false,
                                                   true);
// 内存模式下报告当前扫描结果能否使用，独立于文件检查开关。
monitor::ValueRecorder gcSessionReady("meta_server.gc_session_ready", std::nullopt, false, true);

// 用请求上下文把管理器的停止信号传给任务派生的存储调用。
class RequestInfo : public hf3fs::RequestInfo, folly::NonCopyableNonMovable {
 public:
  // 借用停止标志，使已经开始的任务也能观察到稍后的停机请求。
  RequestInfo(const std::atomic_bool &stopping)
      : stopping_(stopping) {}

  // 为当前协程临时安装回收请求信息，作用域结束后恢复原上下文。
  static auto set(const std::atomic_bool &stopping) {
    // 浅拷贝保留其他上下文数据，只替换请求信息对应的槽位。
    return folly::ShallowCopyRequestContextScopeGuard(hf3fs::RequestInfo::token(),
                                                      std::make_unique<RequestInfo>(stopping));
  }

  // 让下游诊断信息把本次后台请求标识为回收任务。
  std::string describe() const override { return "GC"; }
  // 下游查询取消状态时读取最新停止位，停机不会在此强制中断协程。
  bool canceled() const override { return stopping_.load(std::memory_order::relaxed); }

 private:
  // 管理器等待工作池退出，因此该引用在任务执行期间有效。
  const std::atomic_bool &stopping_;
};

}  // namespace

// 按原删除者的身份恢复递归遍历所需权限，避免把后台执行身份当成发起者。
CoTryTask<flat::UserAttr> GcManager::getGcUser(flat::Uid uid) {
  // 用户记录提供主组和附加组，供后续目录权限检查使用。
  auto res = co_await userStore_->getUser(uid);
  // 命中用户不存在的缓存记录或查库无此用户时都返回认证失败，其他错误仍交给目录任务。
  if (res.hasError() && res.error().code() == StatusCode::kAuthenticationFail) {
    // user not found, maybe running in unittest, or user has been removed
    // 保留原用户编号并以同号组作为主组，不补授额外组权限。
    co_return flat::UserAttr{.gid = flat::Gid(uid.toUnderType()), .uid = uid};
  }
  co_return res;
}

// 根据是否需要深入目录决定权限检查范围。
bool GcManager::directoryAclAllowsGc(const Acl &acl, const flat::UserAttr &user, bool checkRecursive) {
  // 处理非目录项时不要求递归访问权限，但仍禁止直接删除不可变对象。
  if (!checkRecursive) return !(acl.iflags & FS_IMMUTABLE_FL);
  // 关闭统一的属主要求，粘滞目录仍要求非根用户是属主，另查不可变标志和读写执行权限。
  return acl.checkRecursiveRmPerm(flat::UserInfo(user.uid, user.gid, user.groups), false).hasValue();
}

// 在遍历事务中把不能直接清理的条目移到受保护目录，保留其数据和链接数。
CoTryTask<bool> GcManager::moveToOrphanIfNeeded(IReadWriteTransaction &txn,
                                                const DirEntry &entry,
                                                Inode &inode,
                                                const flat::UserAttr &user,
                                                const GcInfo &parentInfo) {
  // 目录需要检查递归访问能力，普通文件等叶子只需检查不可变标志。
  const bool checkRecursive = inode.isDirectory();
  // 权限允许时返回未迁移，让调用方继续遍历或摘链。
  if (directoryAclAllowsGc(inode.acl, user, checkRecursive)) co_return false;
  // 只有可变的普通目录能用目录项判空，Blob 对象无法从元数据子项列表判断。
  if (!(inode.acl.iflags & FS_IMMUTABLE_FL) && !inode.isBlobDir()) {
    // 在同一事务中确认是否还有子项需要递归访问。
    auto empty = co_await DirEntryList::checkEmpty(txn, inode.id);
    // 判空失败时中止本次尝试，避免误删尚未查清的目录。
    CO_RETURN_ON_ERROR(empty);
    // 空目录无需深入，即使递归检查未通过也可交回遍历器处理。
    if (*empty) co_return false;
  }
  // 迁移前强制核对名字所指编号，错配会把目录项和另一节点的反向引用拼在一起。
  XLOGF_IF(FATAL, entry.id != inode.id, "entry {}, inode {}", entry, inode);

  // 拒绝迁移固定路径本身，防止孤儿目录失去入口或成为自己的子项。
  if (isProtectedDirectory(inode.id)) {
    // 把受保护路径出现在待迁移集合中作为元数据不一致上报。
    co_return makeError(MetaCode::kInconsistent, "GC cannot move its protected directories");
  }

  // 复制源条目以保留节点编号和类型，同时保留旧键供后续删除。
  auto orphan = entry;
  // 目标父级使用初始化已提交的孤儿目录编号。
  orphan.parent = orphanDir_;
  // 编号加随机后缀允许同一节点的多个名字分别迁入。
  orphan.name = fmt::format("{}-{}", inode.id, Uuid::random());
  // 先在当前事务写入目标条目，失败则不继续删除源名字。
  CO_RETURN_ON_ERROR(co_await orphan.store(txn));
  // 目录节点自身保存父级和名称，移动后必须同步修改反向路径。
  if (inode.isDirectory()) {
    // 让从目录节点向上查找时指向新的父级。
    inode.asDirectory().parent = orphan.parent;
    // 反向名称必须匹配本次生成的目标键。
    inode.asDirectory().name = orphan.name;
    // 把反向路径与目标条目一起提交，任一写入失败都交给外层放弃本次事务。
    CO_RETURN_ON_ERROR(co_await inode.store(txn));
  }
  // 删除源键完成事务内更名，仍有目标名字引用该节点。
  CO_RETURN_ON_ERROR(co_await entry.remove(txn));
  // Record the observed source before commit: a MaybeCommitted retry may no longer see it.
  // This is a move attempt; retries can repeat it and the destination must be checked in metadata.
  // 用任务携带的路径和源名还原删除时的位置，原父目录可能已经摘链。
  const auto origPath = parentInfo.origPath / entry.name;
  // 提交前记录迁移尝试，提交结果不确定时重试可能重复发出事件。
  Event(Event::Type::GCOrphan)
      .addField("phase", "attempt")
      .addField("inode", inode.id)
      .addField("owner", inode.acl.uid)
      .addField("user", user.uid)
      .addField("srcParent", entry.parent)
      .addField("srcName", entry.name)
      .addField("dstParent", orphan.parent)
      .addField("dstName", orphan.name)
      .addField("origPath", origPath.string())
      .log();
  // 结构化日志同时保留源和目标，实际落点仍需查询已提交的元数据。
  metaEventTraceLog_.append(MetaEventTrace{.eventType = Event::Type::GCOrphan,
                                           .inodeId = inode.id,
                                           .parentId = entry.parent,
                                           .entryName = entry.name,
                                           .dstParentId = orphan.parent,
                                           .dstEntryName = orphan.name,
                                           .ownerId = inode.acl.uid,
                                           .userId = user.uid,
                                           .inodeType = inode.getType(),
                                           .origPath = origPath,
                                           .extraInfo = "attempt"});
  // 通知遍历器跳过该项的删除，最终可见性取决于外层事务提交。
  co_return true;
}

// 保存服务依赖并预建可用的 Blob 协议对象，启动阶段再创建工作协程。
GcManager::GcManager(const Config &config,
                     flat::NodeId nodeId,
                     analytics::StructuredTraceLog<MetaEventTrace> &metaEventTraceLog,
                     std::shared_ptr<kv::IKVEngine> kvEngine,
                     std::shared_ptr<ICommonMgmtdClient> mgmtd,
                     std::shared_ptr<InodeIdAllocator> idAlloc,
                     std::shared_ptr<FileHelper> fileHelper,
                     std::shared_ptr<SessionManager> sessionManager,
                     std::shared_ptr<core::UserStoreEx> userStore,
                     std::vector<std::shared_ptr<storage::client::StorageClient>> storageClients)
    // 配置由服务持有，后续热更新仍从同一个对象读取。
    : config_(config),
      // 本节点编号决定本地队列和历史目录的归属。
      nodeId_(nodeId),
      // 复用服务已配置的事件通道，不单独创建日志线程。
      metaEventTraceLog_(metaEventTraceLog),
      // 持有引擎以供后台任务跨轮创建事务。
      kvEngine_(kvEngine),
      // 共享路由客户端，分布式入队时据此刷新候选节点。
      mgmtd_(mgmtd),
      // 仅在固定路径缺少某一级时申请新编号。
      idAlloc_(idAlloc),
      // 文件助手同时承担读取空间状态和按布局删块的职责。
      fileHelper_(fileHelper),
      // 接管写会话管理器的共享引用，扫描结果由任务另行持有。
      sessionManager_(std::move(sessionManager)),
      // 目录任务恢复删除者身份时仍需访问用户存储。
      userStore_(userStore),
      // 移入整组存储客户端，普通文件与墓碑各自轮转使用。
      storageClients_(std::move(storageClients)),
      // 先按构造时的目录并发数设置预算，启动时会再读取最新配置。
      directoryPermits_(config.gc().gc_directory_concurrent()) {
  // 无效节点无法标识本地队列，按致命配置错误处理。
  XLOGF_IF(FATAL, !nodeId_, "invalid node id {}", nodeId_);
  // 普通文件轮转直接按客户端数取模，空集合无法启动。
  XLOGF_IF(FATAL, storageClients_.empty(), "GcManager needs at least one storage client");
  // 逐个检查客户端是否能访问 Blob 索引所依赖的原始存储接口。
  for (const auto &client : storageClients_) {
    // 只接受可直接或经 Blob 后端取得底层复制客户端的实例。
    if (auto blobDir = FileHelper::createBlobDirectory(client)) {
      // 保存成功创建的协议对象，跳过不支持的客户端仍可处理普通文件。
      blobDirs_.push_back(std::move(blobDir));
    }
  }
}

// 服务显式执行停机流程，默认析构在这里能看到队列类型的完整定义。
GcManager::~GcManager() = default;

// 在服务接收请求前准备固定路径和队列，初始化本身不启动扫描。
CoTryTask<void> GcManager::init() {
  XLOGF(INFO, "GcManager::init");
  // 固定目录未能提交时立即返回，避免队列使用尚未公布的目录编号。
  CO_RETURN_ON_ERROR(co_await initOrphanDirectories());
  // 当前队列借用管理器以访问事务、策略和工作池。
  queues_ = std::make_unique<GcQueues>(*this);
  // 建立本节点各类型分片，并从路由刷新可写节点集合。
  queues_->init();
  // 旧目录迁移依赖已初始化的当前队列来接收历史任务。
  legacy_ = std::make_unique<GcLegacyQueues>(*this, *queues_);
  XLOGF(INFO, "GcManager::init success.");
  // 到此允许前台事务追加任务，后台消费由启动阶段开启。
  co_return Void{};
}

// 确认文件系统根和回收树根存在，再逐级创建或修复孤儿路径。
CoTryTask<void> GcManager::initOrphanDirectories() {
  // 把两级路径放在同一可重试事务中，并发初始化冲突时从根重新解析。
  auto directories = co_await runReadWrite([&](IReadWriteTransaction &txn) -> CoTryTask<std::pair<InodeId, InodeId>> {
    // 保存下一层可继承的默认布局，首先从文件系统根取得。
    Layout parentLayout;
    // 两个根都必须存在，固定路径只建在文件系统根下。
    for (auto id : {InodeId::root(), InodeId::gcRoot()}) {
      // 在本次事务视图中读取根节点，区分读取错误和记录缺失。
      auto root = co_await Inode::load(txn, id);
      // 读取失败交给事务包装器判断是否可重试。
      CO_RETURN_ON_ERROR(root);
      // 根缺失或类型错误时不能自动把该文件系统视作可用。
      if (!root->has_value() || !(*root)->isDirectory()) {
        // 返回文件系统结构错误，阻止在错误的树上创建回收路径。
        co_return makeError(MetaCode::kBadFileSystem, fmt::format("Missing directory root {}", id));
      }
      // 只用用户可见根的布局，回收树根在这里仅校验存在性。
      if (id == InodeId::root()) parentLayout = (*root)->asDirectory().layout;
    }

    // 首次查找从文件系统根开始，第二次改用刚确认的上层目录。
    auto parent = InodeId::root();
    // 暂存上层编号，遍历结束时还需与最深一级分别返回。
    auto trash = parent;
    // 依次解析固定的两级名字，外层目录的修复结果供内层继承。
    for (std::string_view name : {"trash", "gc-orphans"}) {
      // 按父编号和名称读目录项，事务重试时可复用其他节点已创建的路径。
      auto existing = co_await DirEntry::load(txn, parent, name);
      // 读取错误不能当作名字未占用，否则会覆盖已有条目。
      CO_RETURN_ON_ERROR(existing);
      // 统一保存复用或新建的目录节点，稍后按同一规则修复属性。
      Inode directory;
      // 保留对应的正向目录项，以便单独修正其中缓存的权限。
      DirEntry entry;
      // 已有同名项必须验证其指向，不能直接覆盖或另建目录。
      if (existing->has_value()) {
        // 取出原条目，保留其节点编号和原有权限副本。
        entry = std::move(**existing);
        // 依据目录项加载实际节点，后续用其类型和反向路径验证一致性。
        auto loaded = co_await entry.loadInode(txn);
        // 悬空目录项或底层读取失败都不能进入新建分支。
        CO_RETURN_ON_ERROR(loaded);
        // 复用已存在的节点，在事务局部副本上准备修复。
        directory = std::move(*loaded);
        // 只接受单链接、父级一致的普通目录，允许旧节点缺名但拒绝非空错名。
        if (!directory.isDirectory() || directory.isBlobDir() || directory.nlink != 1 ||
            directory.asDirectory().parent != parent ||
            (!directory.asDirectory().name.empty() && directory.asDirectory().name != name)) {
          // 发现冲突路径即终止初始化，避免接管不属于回收器的对象。
          co_return makeError(MetaCode::kBadFileSystem,
                              fmt::format("GC path {}/{} is not a live ordinary directory", parent, name));
        }
      } else {
        // 仅当名字确实缺失才分配新编号，事务重试可能再次申请。
        auto id = co_await idAlloc_->allocate();
        // 编号分配失败时不能构造目录项。
        CO_RETURN_ON_ERROR(id);
        // 在写新节点前检查分配到的编号是否已被占用。
        auto old = co_await Inode::load(txn, *id);
        // 查重失败时保留原错误，不能假定编号可用。
        CO_RETURN_ON_ERROR(old);
        // 编号重复违反分配器唯一性约束，直接触发致命错误。
        XLOGF_IF(FATAL, old->has_value(), "Found duplicated InodeId {}", *id);
        // 新目录先以根用户和根组、可遍历权限及不可变标志创建，内层随后收紧权限。
        auto acl = Acl(flat::Uid(0), flat::Gid(0), flat::Permission(0755), IFlags(FS_IMMUTABLE_FL));
        // 用当前父级、继承布局和按配置粒度取样的时间构造目录节点。
        directory = Inode::newDirectory(*id,
                                        parent,
                                        std::string(name),
                                        acl,
                                        parentLayout,
                                        UtcTime::now().castGranularity(config_.time_granularity()));
        // 正向目录项与节点共用编号和初始权限，后续再同步最终权限。
        entry = DirEntry::newDirectory(parent, std::string(name), *id, acl);
      }
      // 以实际节点权限为基础修复，保留无需改动的已有标志。
      auto acl = directory.acl;
      // 把固定路径的属主统一为根用户。
      acl.uid = flat::Uid(0);
      // 组归属也统一为根组，避免沿用旧路径的组身份。
      acl.gid = flat::Gid(0);
      // 只把孤儿目录收紧到仅属主可访问，上层已有访问位保持原值。
      if (name == "gc-orphans") acl.perm = flat::Permission(0700);
      // 叠加不可变标志，保留其余文件系统标志。
      acl.iflags = IFlags(acl.iflags | FS_IMMUTABLE_FL);
      // Older orphan directories used an unset layout. Preserve configured layouts; otherwise
      // inherit the parent's default, as ordinary mkdir does.
      // 用默认构造值识别尚未设置布局的旧目录。
      const bool inheritLayout = directory.asDirectory().layout == Layout();
      // 新建、权限变化、缺名或缺布局才需写节点，正常重启避免刷新无变化的属性。
      if (!existing->has_value() || directory.acl != acl || directory.asDirectory().name.empty() || inheritLayout) {
        // 只补缺失的布局，已有定制布局继续生效。
        if (inheritLayout) directory.asDirectory().layout = parentLayout;
        // 将修复后的权限写回节点副本，后面还会比对目录项缓存。
        directory.acl = acl;
        // 补齐旧节点反向名称，使其与查找路径一致。
        directory.asDirectory().name = std::string(name);
        // 时间样本未超过旧值时仍将 ctime 推进一微秒，达到微秒计数上限后保持上限。
        SetAttr::advanceAuto(directory.ctime, UtcTime::now().castGranularity(config_.time_granularity()));
        // 节点写入失败则整条路径的修改都不能提交。
        CO_RETURN_ON_ERROR(co_await directory.store(txn));
      }
      // 目录项权限可能独立过期，即使节点不用改也要检查这份缓存。
      if (!existing->has_value() || entry.dirAcl != acl) {
        // 路径遍历读取的权限副本必须与节点最终权限一致。
        entry.dirAcl = acl;
        // 将目录项和节点变更纳入同一事务，避免只修好一侧。
        CO_RETURN_ON_ERROR(co_await entry.store(txn));
      }
      // 单独记住上层编号，后续保护检查也要覆盖它。
      if (name == "trash") trash = directory.id;
      // 下一轮从本层继续向下，末轮结束时这里保存孤儿目录编号。
      parent = directory.id;
      // 传给子级的是本层修复后的实际布局。
      parentLayout = directory.asDirectory().layout;
    }
    // 将两个候选编号交给事务包装器，提交成功前不改管理器共享状态。
    co_return std::make_pair(trash, parent);
  });
  // 最终失败时保留未发布状态，将错误返回服务初始化流程。
  CO_RETURN_ON_ERROR(directories);
  // Publish only committed ids. Concurrent initializers resolve the same fixed paths on retry.
  // 提交成功后固定上层保护对象，避免公开冲突重试时放弃的编号。
  trashDir_ = directories->first;
  // 同时保存迁移目标，后续工作协程只读这两个编号。
  orphanDir_ = directories->second;
  // 固定路径准备完成，调用方可以继续初始化队列。
  co_return Void{};
}

// sync gc_*_concurrent hot-updates to the pools. set_coroutines_num on a standalone config copy
// does not fire its callbacks (only ConfigBase::update() does), so resize each pool directly;
// the copies are just kept in sync for the change detection here. 0 is rejected by the config
// checkers, so it can never reach the pools.
// 将服务热配置同步到两个独立协程池及目录任务共享的许可预算。
void GcManager::syncConcurrency() {
  // 启动补读与配置回调都在锁内读取并应用目标值，避免交错更新留下不同的池大小和配置副本。
  std::lock_guard lock(concurrencyMutex_);
  // 文件批次和墓碑共用这一并发目标。
  auto fileConcurrent = config_.gc().gc_file_concurrent();
  // 与上次应用的值相同就跳过，避免无关配置更新触发调池。
  if (fileConcurrent != gcFileWorkerConfig_.coroutines_num()) {
    XLOGF(INFO, "GcManager set gc file concurrent to {}", fileConcurrent);
    // 先记住新目标，独立副本的设置操作不会自动触发池回调。
    gcFileWorkerConfig_.set_coroutines_num(fileConcurrent);
    // 直接调整协程数并重算各通道保留名额，缩容靠退出请求逐步生效。
    gcWorkers_->setCoroutinesNum(fileConcurrent);
  }
  // 将目录配置转换为池接口使用的并发数类型。
  const auto dirConcurrent = static_cast<uint32_t>(config_.gc().gc_directory_concurrent());
  // 目录预算和工作池仅在目标变化时一起调整。
  if (dirConcurrent != gcDirWorkerConfig_.coroutines_num()) {
    XLOGF(INFO, "GcManager set gc directory concurrent to {}", dirConcurrent);
    // 记录本次目录并发目标，供下一次热更新比较。
    gcDirWorkerConfig_.set_coroutines_num(dirConcurrent);
    // 先调整共享许可，扩容可唤醒等待者，缩容时已借出的名额随归还逐步收回。
    directoryPermits_.resize(dirConcurrent);
    // 再调整目录工作协程数，已有任务不会因缩容被强行中断。
    gcDirWorkers_->setCoroutinesNum(dirConcurrent);
  }
}

// 先启动消费者并发布延迟，再允许队列扫描器派发任务。
void GcManager::start() {
  // 缺少队列说明初始化尚未完成，不能启动依赖其状态的后台任务。
  XLOGF_IF(FATAL, !queues_, "GcManager::init not called");

  // GC runs on its own dedicated thread pool instead of sharing the server's bgThreadPool.
  // 为回收独立创建执行线程组，让扫描和删块协程共用这组线程。
  executor_ = std::make_unique<CPUExecutorGroup>("Gc", config_.gc().executor());
  // 后续运行器和两个池都借用该线程组，因此停机时最后回收它。
  auto &exec = *executor_;

  // start GC workers, each pool's concurrency is driven by the corresponding gc_*_concurrent config
  // 在池读取配置前写入文件并发目标，决定首批工作协程数量。
  gcFileWorkerConfig_.set_coroutines_num(config_.gc().gc_file_concurrent());
  // 文件池使用带保留名额的队列，同时接收 Blob 清扫任务。
  gcWorkers_ = std::make_unique<FileWorkerPool>(gcFileWorkerConfig_);
  // 绑定管理器实例作为任务处理者，工作协程启动后等待入队信号。
  gcWorkers_->start(folly::partial(&GcManager::runGcJob, this), exec);

  // 重新读取目录并发数，覆盖构造后到启动前的配置变化。
  const auto dirConcurrent = static_cast<uint32_t>(config_.gc().gc_directory_concurrent());
  // 初始化目录池读取的独立配置副本。
  gcDirWorkerConfig_.set_coroutines_num(dirConcurrent);
  // 让基础任务与并行子批次的许可总数从同一目标开始。
  directoryPermits_.resize(dirConcurrent);
  // 普通目录只用一个优先级，不与文件批次竞争队列位置。
  gcDirWorkers_ = std::make_unique<PriorityCoroutinePool<GcJob>>(gcDirWorkerConfig_, 1 /* numPriorities */);
  // 两个池共用执行入口，将取消上下文和结果统计放在同一层。
  gcDirWorkers_->start(folly::partial(&GcManager::runGcJob, this), exec);

  // Sync after registering too: an update between the reads above and the registration has no callback.
  // 两个池都存在后才注册捕获管理器的回调，避免热更新访问未创建的池。
  guard_ = config_.gc().addCallbackGuard([this]() { syncConcurrency(); });
  // 注册后再同步一次，补上初次读取与回调注册之间可能错过的更新。
  syncConcurrency();

  // Publish entry-queue delays before starting scanners. Refresh independently of space RPCs
  // and queue discovery, so a slow request cannot stall sample expiry handling.
  // 首次扫描前同步发布等待时间，避免把原子字段的初始零值当作可立即回收。
  refreshGcDelays();
  // 给周期刷新选择执行器，刷新任务独立于空间查询和各分片扫描。
  gcRunner_ = std::make_unique<BackgroundRunner>(&exec.pickNext());
  // 注册单个刷新任务，后续由它维护上次发布的策略状态。
  gcRunner_->start(
      "RefreshGcDelays",
      [this]() -> CoTask<void> {
        // 禁用回收时暂停周期重算，保留上次发布值。
        if (config_.gc().enable()) refreshGcDelays();
        co_return;
      },
      // 每秒调度刷新，使空间样本过期后能重新计算策略。
      []() { return 1_s; });
  // 启动当前队列的节点发现和分片扫描，消费者此时已就绪。
  queues_->start(exec);
  // 最后启动旧目录迁移，迁入记录可由当前队列接手。
  legacy_->start(exec);
  XLOGF(INFO, "GcManager started!");
}

// 停机先切断派发来源，再等待工作协程并释放它们借用的线程组。
void GcManager::stopAndJoin() {
  XLOGF(INFO, "GcManager stop.");
  // 原子置位让下游观察到停机，只有首次调用者负责回收资源。
  if (stop_.exchange(true)) {
    // 已有调用者开始停机时直接返回，此分支不等待对方完成。
    return;
  }
  // 禁止新借用并唤醒尚未拿到基础许可的目录任务，避免等待工作池时卡住。
  directoryPermits_.close();
  // 若已创建迁移器，先等待它停止向当前队列转交旧任务。
  if (legacy_) legacy_->stopAndJoin();
  // 停止分片扫描并等待扫描协程结束，防止销毁工作池时还有新投递。
  if (queues_) queues_->stopAndJoin();
  // 兼容只完成初始化、尚未启动周期刷新的关闭路径。
  if (gcRunner_) {
    // 阻塞等待刷新任务退出，确保它不再读配置或更新延迟。
    folly::coro::blockingWait(gcRunner_->stopAll());
    // 释放运行器，此时它借用的执行线程仍存活。
    gcRunner_.reset();
  }
  // 仅在启动阶段已经注册热更新时才需要注销。
  if (guard_) {
    // 先撤销回调并等正在进行的配置回调退出，防止调池与销毁交错。
    guard_->dismiss();
    // 撤销后释放注册凭据，不再保留捕获管理器的回调。
    guard_.reset();
  }
  // 已启动的目录池要在许可关闭后等待退出。
  if (gcDirWorkers_) {
    // 等待在途目录任务及其子批次收尾，未执行的内存闭包由池丢弃。
    gcDirWorkers_->stopAndJoin();
    // 销毁目录池时共享许可对象仍在管理器内存活。
    gcDirWorkers_.reset();
  }
  // 文件池可能尚未建立，关闭路径按实际持有的资源执行。
  if (gcWorkers_) {
    // 等本轮存储请求返回后退出，尚未交接的持久记录保留给后续扫描。
    gcWorkers_->stopAndJoin();
    // 释放文件池和自定义队列，存储客户端仍由管理器持有。
    gcWorkers_.reset();
  }
  // 只有成功创建过专用线程组才需要等待其退出。
  if (executor_) {
    // 所有借用者停止后再等待线程结束，避免提前撤走协程恢复所需的执行器。
    executor_->join();
    // 释放线程组，完成后台资源回收。
    executor_.reset();
  }
  XLOGF(INFO, "GcManager stopped!");
}

// 删除或重命名覆盖目标时，在调用方的事务内摘链并安排必要的延迟回收。
CoTryTask<void> GcManager::removeEntry(IReadWriteTransaction &txn,
                                       const DirEntry &entry,
                                       Inode &inode,
                                       GcInfo gcInfo,
                                       std::optional<UtcTime> now) {
  XLOGF(DBG, "GcManager remove entry {}", entry);
  // 仍有目录项却已无链接说明元数据矛盾，继续递减还会造成计数下溢。
  if (inode.nlink == 0) {
    auto msg = fmt::format("DirEntry {} exists, but inode {}'s nlink is 0, shouldn't happen!!!", entry, inode);
    XLOG(DFATAL, msg);
    // 返回不一致错误，让外层放弃本次删除。
    co_return makeError(MetaCode::kInconsistent, msg);
  }
  // 不可变节点即使只剩最后一个名字也不能在这里摘链。
  if (inode.acl.iflags & FS_IMMUTABLE_FL) {
    auto msg = fmt::format("can't remove inode {} with FS_IMMUTABLE_FL", inode.id);
    XLOG(CRITICAL, msg);
    // 明确返回权限错误，不修改链接计数或追加任务。
    co_return makeError(MetaCode::kNoPermission, msg);
  }

  // 先扣除当前名字对应的一条链接，后续按剩余数量决定是否回收。
  inode.nlink--;
  // 优先沿用调用方样本，未传时采用本地时间，摘掉最后一个名字也会更新保留节点的 ctime。
  SetAttr::advanceAuto(inode.ctime, now.value_or(UtcClock::now().castGranularity(config_.time_granularity())));

  // add into read conflict set
  // 显式追踪节点键的读冲突，避免并发链接数变更被本次写回覆盖。
  CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
  // 同时保护源名字，防止并发重命名或替换后误删新条目。
  CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));

  // 符号链接和特殊节点没有文件块或子树需要交给后台回收。
  if (entry.isSymlink() || entry.isSpecial()) {
    // remove symlink or special inode: no data to reclaim
    // 先在当前事务移除这个名字，其他硬链接仍指向原节点。
    CO_RETURN_ON_ERROR(co_await entry.remove(txn));
    // 剩余名字决定是更新节点还是直接清掉节点记录。
    if (inode.nlink != 0) {
      // 保存减少后的链接数与状态变更时间，供其他名字访问。
      CO_RETURN_ON_ERROR(co_await inode.store(txn));
    } else {
      // 最后一条链接已消失，节点记录可随目录项在本次提交中删除。
      CO_RETURN_ON_ERROR(co_await inode.remove(txn));
    }
  } else {
    // remove directory or file
    // 文件或目录即使链接归零也先保存节点，后台还要读取布局或遍历子树。
    CO_RETURN_ON_ERROR(co_await inode.store(txn));
    // 同事务删除前台可见的名字，实际删块可以晚于本次提交。
    CO_RETURN_ON_ERROR(co_await entry.remove(txn));

    // 目录还要验证单链接约束和反向父级，失败时外层不能提交前面的写入。
    if (inode.isDirectory()) {
      // 目录摘除唯一名字后必须归零，否则无法安全决定子树是否仍可达。
      if (inode.nlink != 0) {
        XLOGF(DFATAL, "Directory {} nlink != 0", inode);
        // 把目录链接数异常返回为内部错误，阻止继续入队。
        co_return makeError(MetaCode::kFoundBug);
      }
      // 节点记录的父级必须与被删除名字的父级一致。
      if (inode.asDirectory().parent != entry.parent) {
        XLOGF(DFATAL, "Directory inode {}, entry {}, parent not match", inode.asDirectory(), entry);
        // 父级错配时拒绝从错误路径派发目录回收。
        co_return makeError(MetaCode::kFoundBug);
      }
    }

    // 仍有硬链接的文件继续保留数据，本次只提交摘链变更。
    if (inode.nlink != 0) {
      // this is not last reference, can't remove
      XLOGF(DBG, "Inode {} has {} links after remove {}", inode.id, inode.nlink, entry);
    } else {
      // 按类型登记入口任务，入队失败时调用方须放弃整个事务，已递减的内存副本不会自动复原。
      CO_RETURN_ON_ERROR(co_await queues_->add(txn, inode, std::move(gcInfo)));
    }
  }
  // 此处只完成事务内修改，最终提交和对请求方应答由外层负责。
  co_return Void{};
}

// 为一次准入判断取得检查开关、检查方式和可用的写会话快照。
GcSessionView GcManager::sessionView() const {
  // 内存模式即使关闭写占用检查也要取快照，ExecDir 派发时仍要求快照可用。
  GcSessionView view{.check = config_.gc().check_session(), .memory = config_.gc().session_check_mode() == "memory"};
  // FDB 模式下，未用满条带的小中型文件在启用跳查且 mtime 足够旧时可免查会话键。
  if (!view.memory) return view;
  // 取得最近一次完整扫描的共享引用，后续发布新扫描不会替换本次持有的对象。
  auto snapshot = sessionManager_->snapshot();
  // 先区分从未成功发布与已有快照但时间校验失败两种情况。
  if (snapshot) {
    // 从扫描开始计入扫描本身的耗时，用单调时钟衡量年龄。
    const auto age = SteadyClock::now() - snapshot->steadyStartedAt;
    // 年龄允许恰好等于上限，同时拒绝墙钟看来尚未开始的扫描，防止放宽准入截止点。
    if (age <= std::chrono::nanoseconds(config_.gc().session_snapshot_max_age()) &&
        snapshot->startedAt <= UtcTime::now()) {
      // 只有通过两项时间检查才将快照所有权转入视图。
      view.snapshot = std::move(snapshot);
    }
    // 已有扫描却未被接纳时限频报告，区分过期和时钟超前。
    if (!view.snapshot) {
      XLOGF_EVERY_MS(
          WARN,
          60000,
          "GC session snapshot unavailable: reason={}, age_ms={}, max_age_ms={}, scan_started_at={}, now={}; "
          "check full scan duration, failures and clock synchronization",
          age > std::chrono::nanoseconds(config_.gc().session_snapshot_max_age()) ? "expired" : "future timestamp",
          std::chrono::duration_cast<std::chrono::milliseconds>(age).count(),
          config_.gc().session_snapshot_max_age().asMs().count(),
          snapshot->startedAt,
          UtcTime::now());
    }
  } else {
    // 没有完整成功扫描时保留空快照，依赖它的任务等待后续扫描。
    XLOGF_EVERY_MS(WARN, 60000, "GC session snapshot unavailable: no complete successful scan has been published");
  }
  // 把本次决定交给调用者，文件和目录分别按自身条件决定能否继续。
  return view;
}

// 把空间压力对应的基础延迟与不同对象的安全等待窗口合并后发布。
void GcManager::refreshGcDelays() {
  // 克隆本轮回收配置，文件和目录计算期间共用这份阈值与阶梯表。
  const auto config = config_.gc().clone();
  // 从缓存汇总有效磁盘样本，不在刷新协程里等待新的空间查询。
  const auto space = fileHelper_->gcSpaceStatus();
  // 同一份空间状态分别套用文件和普通目录的策略。
  const auto baseDelay = [&](bool directory) {
    // 按对象类型选择按使用率递增排列的延迟阶梯。
    const auto &steps = directory ? config.gc_directory_delay_steps() : config.gc_file_delay_steps();
    // 默认值兼作未配置阶梯时的等待时间和样本不全时的阶梯上限。
    const auto defaultDelay = directory ? config.gc_directory_delay() : config.gc_file_delay();
    // 无阶梯且没有足够的空间压力证据时沿用默认延迟。
    auto base = defaultDelay;
    // 仅阶梯模式在空间信息不完整时启用额外上限。
    const bool fallback = !steps.empty() && !space.complete;
    // 空阶梯使用最低剩余空间百分比触发紧急回收。
    if (steps.empty()) {
      // Already bounded by defaultDelay; incomplete samples need no additional cap.
      // 即使部分节点缺样，只要有盘的空闲百分比严格低于阈值就清零基础延迟。
      if (space.minFreeRatio && *space.minFreeRatio * 100 < config.gc_delay_free_space_threshold()) base = 0_s;
    } else {
      // 即使没有可用的使用率，也先以首档作为阶梯候选值。
      base = steps.front().delay();
      // 取单盘最高使用率与各档比例直接比较，这里无需换算成百分数。
      if (space.maxUsedRatio) {
        // 依次检查各档，把最后一个已达到的阈值对应的延迟留下。
        for (const auto &step : steps) {
          // 首个高于观测值的阈值结束查找，恰好相等时仍命中本档。
          if (*space.maxUsedRatio < step.used_ratio()) break;
          // 更新候选延迟，让压力更高的已命中档覆盖较低档。
          base = step.delay();
        }
      }
      // Unknown active-node space caps retention; inactive nodes without a valid
      // sample are excluded. Valid pressure can still select a shorter delay.
      // 样本不全时最多等待默认时长，已有压力选出的更短延迟仍然有效。
      if (fallback) base = std::min(base, defaultDelay);
    }
    // 两类策略分别追踪变化，避免文件的上次状态影响目录告警。
    auto &previous = directory ? directoryDelayState_ : fileDelayState_;
    // 记录是否用过历史样本，历史节点数量变化本身不构成策略切换。
    const GcDelayState current{base, fallback, space.historyNodes != 0};
    // 只在首次计算或延迟、回退状态、样本来源变化时评估告警。
    if (!previous || *previous != current) {
      // 后续变化均告警，首次仅在回退、使用历史样本或缩短等待时告警。
      XLOGF_IF(WARN,
               previous || fallback || space.historyNodes != 0 || base < defaultDelay,
               "GC {} delay policy: previous_ms={}, current_ms={}, min_free_ratio={}, complete={}, fallback={}, "
               "history_nodes={}",
               directory ? "directory" : "file",
               previous ? previous->delay.asMs().count() : -1,
               base.asMs().count(),
               space.minFreeRatio.value_or(-1),
               space.complete,
               fallback,
               space.historyNodes);
      // 即使首次没有告警也保存结果，供下一轮比较。
      previous = current;
    }
    // 每轮按毫秒报告基础值，避免把会话保护造成的额外等待归因于空间压力。
    (directory ? gcDirectoryDelayMs_ : gcFileDelayMs_).set(base.asMs().count());
    // 返回基础值供各类入口分别叠加安全限制。
    return base;
  };
  // 文件与 Blob 目录共用文件空间策略的结果。
  const auto file = baseDelay(false);
  // 启用读保护时至少等待正常回收下限，让尚未上报的读者有时间登记。
  const auto fileEntry = config_.read_sessions().enable() ? std::max(file, config.normal_gc_min_delay()) : file;
  // 普通目录独立计算空间压力下的保留时间。
  const auto directoryBase = baseDelay(true);
  // Once admitted, any node's fresh complete scan must cover the write-open grace window.
  // Apply this in both modes: a distributed task may execute on a memory-mode node.
  // Disabling checks must not let re-enabling bypass the entry safety window either.
  // Execution, continuations and moves only require a fresh scan.
  // 目录可能转交给使用内存检查的节点，任何模式下都要覆盖快照最大年龄和打开写会话的宽限期。
  const auto directory = std::max(directoryBase, config.session_snapshot_max_age() + config.session_check_grace());
  // 文件入口按纳秒发布，启用内存检查时转队截止时间还不能晚于扫描开始时间减去宽限期。
  gcFileDelayNs_.store(fileEntry.count(), std::memory_order_relaxed);
  // 发布普通目录的固定安全下限与基础值中较长的等待时间。
  gcDirectoryDelayNs_.store(directory.count(), std::memory_order_relaxed);
  // 墓碑从文件基础值另加缓存布局的保护期，不叠加普通文件读保护下限。
  gcBlobDelayNs_.store((file + config.blob_dir_gc_delay()).count(), std::memory_order_relaxed);
  // File admission follows scan progress; directory admission uses the fixed safety floor.
  // Keep both effective delays separate from the space-policy gauges/logs.
  // 重新取当前会话视图供监控估算，实际准入由扫描事务单独判断。
  const auto sessions = sessionView();
  // 非内存模式无需快照，内存模式即使关闭检查也如实报告快照可用性。
  gcSessionReady.set(!sessions.memory || sessions.snapshot != nullptr);
  // 目录指标只计入口等待毫秒数，转入执行队列后等合格快照的时间不计在内。
  gcEffectiveDirectoryDelayMs.set(directory.asMs().count());
  // 文件需要内存检查却没有合格扫描时，无法给出可执行的等待时长。
  if (!sessions.ready()) {
    // 用负一表示当前不能准入，避免与可立即处理的零延迟混淆。
    gcEffectiveFileDelayMs.set(-1);
  } else {
    // 需要内存检查时把扫描开始至今的时长加上宽限期，其他模式不增加等待。
    const auto sessionDelay =
        sessions.usesMemory() ? Duration(UtcTime::now() - sessions.snapshot->startedAt) + config.session_check_grace()
                              : 0_s;
    // 文件必须同时满足入口延迟和写会话扫描边界，指标取两者较大值。
    gcEffectiveFileDelayMs.set(std::max(fileEntry, sessionDelay).asMs().count());
  }
}

// GcQueues::blob 已提交 sweepStarted 标记，若清扫中断后重读到该标记，先重新计时再扫。
CoTryTask<size_t> GcManager::scavengeBlobDirChunks(const Inode &inode) {
  // 从仍然保留的目录节点取得索引布局和历史数据布局。
  const auto &dir = inode.asDirectory();
  // 缺少 Blob 标志或索引布局时无法确定完整清扫范围。
  if (UNLIKELY(!dir.isBlobDir() || dir.layout.empty())) {
    // a blob dir gets a non-empty layout at mkdir and both are immutable afterwards
    XLOGF(DFATAL, "blob dir tombstone {} has no blobDir flag or an empty layout", inode);
    // 返回内部错误，避免把无法定位对象误报为清扫结果为空。
    co_return makeError(MetaCode::kFoundBug, fmt::format("invalid blob dir tombstone {}", inode.id));
  }
  // The sweep ranges follow the directory format; a newer format may place objects outside
  // them. Keep the tombstone queued (the task fails and is rescanned, like a missing client)
  // until a meta server that understands the format sweeps it — never drop it half-swept.
  // 先确认本节点理解目录格式，避免遗漏新格式下超出现有范围的对象。
  if (auto format = blobdir::BlobDirectory::checkDirFormat(inode); format.hasError()) {
    XLOGF_EVERY_MS(ERR,
                   60000,
                   "blob dir tombstone {} cannot be swept by this meta server: {}",
                   inode.id,
                   format.error());
    // 透传格式校验错误，队列保留任务供后续重试。
    CO_RETURN_ERROR(format);
  }
  // removeDirChunks covers both namespaces (index on the index layout, data on it and every data
  // layout the directory ever listed) and runs the backend's logical deletion state machine per
  // object; the addressing needs nothing beyond the inode id and
  // the layouts, fixed or append-only since mkdir
  // 为整轮索引和数据清扫选定同一个协议对象。
  auto blobDir = pickBlobDir();
  // 客户端不具备访问索引的能力时不能开始清扫。
  if (UNLIKELY(blobDir == nullptr)) {
    // keep the tombstone queued (the task fails and is rescanned) instead of sweeping
    // nothing and dropping the inode, which would silently leak every chunk
    // 返回配置错误使队列走失败交接，防止零计数导致墓碑被误删。
    co_return makeError(StatusCode::kInvalidConfig, "meta storage client cannot serve blob directories");
  }
  // 以元数据服务身份按配置批量删除，索引只查索引布局，数据还要覆盖所有追加过的布局。
  auto removed = co_await blobDir->removeDirChunks(UserInfo(storage::kMetaUid, Gid(0)),
                                                   inode.id,
                                                   dir.layout,
                                                   config_.gc().remove_chunks_batch_size(),
                                                   dir.blobDir->dataLayouts);
  // 任一范围失败都返回错误，即使先前的范围已删除部分对象也不能据此确认清空。
  CO_RETURN_ON_ERROR(removed);
  // 按成功轮次记录索引和数据合计删除的块数，零表示本轮没有删到块。
  chunksDist.addSample(*removed, {{monitor::TagKey::kInstance, instanceOf(GcLane::BLOB_DIRECTORY)}});
  // 源任务仍在时，finish 在本轮删过块的情况下重新登记清扫任务，未删到块才一并删除墓碑和源键。
  co_return *removed;
}

// 目录批次提交后用保留下来的节点副本记录已删除的目录。
void GcManager::logDirectoryGc(const Inode &inode) {
  // 从节点反向路径恢复原父级和名字，无需重新查找已删除的目录项。
  Event(Event::Type::GC)
      .addField("inode", inode.id)
      .addField("owner", inode.acl.uid)
      .addField("parent", inode.asDirectory().parent)
      .addField("name", inode.asDirectory().name)
      .log();
  // 结构化事件保留目录身份和归属，供按节点追踪回收结果。
  metaEventTraceLog_.append(MetaEventTrace{.eventType = Event::Type::GC,
                                           .inodeId = inode.id,
                                           .parentId = inode.asDirectory().parent,
                                           .entryName = inode.asDirectory().name,
                                           .ownerId = inode.acl.uid});
}

// 文件批次交接成功后逐个记录成功项，即使同批其他文件还要重试。
void GcManager::logFileGc(const GcFile &file, size_t chunks, GcLane lane) {
  // 按文件所属大小档采样本轮各布局累计删除的块数。
  chunksDist.addSample(chunks, {{monitor::TagKey::kInstance, instanceOf(lane)}});
  // 使用执行记录中的原文件信息，此时文件节点已在准入事务中移除。
  Event(Event::Type::GC)
      .addField("inode", file.id)
      .addField("owner", file.owner)
      .addField("length", file.length)
      .addField("chunks", chunks)
      .log();
  // length 是文件字节数，removedChunks 只计本次成功调用，先前失败尝试已删的块不在其中。
  metaEventTraceLog_.append(MetaEventTrace{
      .eventType = Event::Type::GC,
      .inodeId = file.id,
      .ownerId = file.owner,
      .length = file.length,
      .removedChunks = chunks,
  });
}

// 从队列保存的优先级字节还原文件大小档，兼容档位之间的取值。
GcManager::GcLane GcManager::fileLaneOf(uint8_t priority) {
  // 从第二档开始检查上界，使比首档起点更小的字节也落入首档。
  for (size_t i = 1; i < kFileLanes.size(); ++i) {
    // 严格小于下一档起点才归前一档，等于起点则继续向后查找。
    if (priority < kFileLanes[i].priority) return kFileLanes[i - 1].lane;
  }
  // 没有更高的区间边界时归入末档小文件。
  return kFileLanes.back().lane;
}

// 先按持久化优先级分档，再映射到文件工作池使用的紧凑下标。
GcWorkerPriority::Lane GcManager::workerPriorityOf(uint8_t priority) {
  // 只转换文件的四个大小档，墓碑由派发器直接指定独立通道。
  switch (fileLaneOf(priority)) {
    // 超大文件获得剩余容量的第一选择权。
    case GcLane::FILE_XLARGE:
      return GcWorkerPriority::kXLarge;
    // 大文件排在超大文件之后，可独立获得保留名额。
    case GcLane::FILE_LARGE:
      return GcWorkerPriority::kLarge;
    // 中等文件与墓碑共享剩余机会的优先级，保留名额仍分开计算。
    case GcLane::FILE_MEDIUM:
      return GcWorkerPriority::kMedium;
    // 小文件在剩余容量竞争中排最后，仍有保留的调度机会。
    case GcLane::FILE_SMALL:
      return GcWorkerPriority::kSmall;
    // 文件分档不应产生目录类型，遇到非法分类按致命错误处理。
    default:
      XLOGF(FATAL, "invalid file GC lane for priority {}", priority);
  }
}

// 两个工作池在这里执行任务闭包，持久化重排由闭包内部完成。
CoTask<void> GcManager::runGcJob(GcJob job) {
  // Every storage call observes shutdown through the same request context.
  // 让请求上下文覆盖整个异步执行期，存储客户端检查取消时能读到管理器停止位。
  auto ctxGuard = RequestInfo::set(stop_);
  // 记下任务开始时是否应计入回收指标，该值不用于跳过持久记录交接。
  const bool enabled = config_.gc().enable() && !stop_;
  // 从实际执行开始计时，排队时长不计入这里的任务耗时。
  auto begin = SteadyClock::now();
  // Disabled jobs still hand off their durable entry. Shutdown waits for the current request
  // to return, then explicit stop_ checks leave unfinished tasks in place for restart.
  // execute 会复查开关，停机时保留源键，仅禁用时将文件和目录执行项排回原队列、墓碑转入重试。
  auto result = co_await job.job();
  // 开始时未启用或结束时正在停机都跳过统计，避免把停机早退计成成功。
  if (!enabled || stop_) co_return;
  // 按派发时确定的分类标记本次结果，不受执行期间阈值变化影响。
  monitor::TagSet tag{{monitor::TagKey::kInstance, instanceOf(job.lane)}};
  // 队列返回错误时记录任务身份，工作池不在此重复发起重试。
  if (result.hasError()) {
    XLOGF(ERR, "GC task {} failed, error {}", job.name, result.error());
    // files 交接失败子集并记录成功文件后才返回首个文件错误，整个批次只计一次失败。
    gcFailCount.addSample(1, tag);
  } else {
    // 以闭包成功返回为统计单位，不能由此推断墓碑已被最终移除。
    gcSuccCount.addSample(1, tag);
    // 只有成功任务才写入耗时分布，包含闭包等待存储和事务交接的时间。
    gcLatency.addSample(SteadyClock::now() - begin, tag);
  }
}

}  // namespace hf3fs::meta::server
