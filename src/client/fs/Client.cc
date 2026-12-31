#include "Client.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <folly/ScopeGuard.h>
#include <folly/container/EvictingCacheMap.h>
#include <folly/hash/Hash.h>
#include <limits>
#include <mutex>
#include <sys/stat.h>

#include "BlobScan.h"
#include "client/blobdir/PutSession.h"
#include "client/meta/MetaClientImpl.h"
#include "client/mgmtd/MgmtdClientForAdmin.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/serde/Serde.h"
#include "common/utils/LogCommands.h"
#include "common/utils/Result.h"
#include "common/utils/SysResource.h"
#include "core/user_token/UserToken.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::client::fs {

namespace {

// Meta's ".." resolver can pair the parent's inode id with the child's ACL.
// Reject literal parent components in native open. Symlink targets and other
// namespace methods still use meta resolution; this is not a subtree boundary.
// 原生打开入口只检查输入路径中的父目录分量，不展开链接目标。
bool hasParentReference(const Path &path) {
  // 逐段精确匹配双点，文件名内部出现连续点号不受影响。
  return std::any_of(path.begin(), path.end(), [](const Path &component) { return component.native() == ".."; });
}

// FUSE's attribute/entry TTLs live in the kernel. Native callers keep a bounded
// cache here instead, without sharing authorization results between identities.
// 缓存本客户端从根查询成功的节点，用失效代数隔离并发返回的旧结果。
class StatCache {
 public:
  // 从运行环境配置固定有效期和最多保留的查询键数。
  StatCache(Duration ttl, size_t capacity)
      : ttl_(ttl),
        entries_(capacity) {}

  // 按请求身份、原始路径和末级链接策略查询属性，未命中时异步访问元数据端。
  CoTryTask<meta::Inode> stat(meta::client::MetaClient &meta,
                              const flat::UserInfo &user,
                              const Path &path,
                              bool follow) {
    // 有效期为零时直接从根查询，省去缓存锁和回填。
    if (ttl_ == 0_s) co_return co_await meta.stat(user, meta::InodeId::root(), path, follow);

    // 将用户和路径复制进键，防止不同权限或链接语义复用同一结果。
    Key key{user, path, follow};
    // Like FUSE, entries age from query issue, not reply.
    // 以查询开始时间判断命中并标记新条目，网络等待也消耗有效期。
    const auto issued = RelativeTime::now();
    // 跨异步等待保存本次未命中时的失效代数。
    uint64_t generation;
    {
      // 查表会更新淘汰顺序，须与其他查询、回填和清空互斥。
      std::lock_guard lock(mutex_);
      // 查找完全匹配的键，过期条目即使存在也不能返回。
      auto it = entries_.find(key);
      // 严格小于有效期才在锁内复制节点，达到边界即重新查询。
      if (it != entries_.end() && issued - it->second.issued < ttl_) co_return it->second.inode;
      // 在同一临界区记下代数，离开作用域释放锁后再等待网络。
      generation = generation_;
    }

    // 缓存未命中期间允许其他请求完成本地修改并使旧查询失效。
    auto result = co_await meta.stat(user, meta::InodeId::root(), path, follow);
    // 只缓存成功结果，路径不存在或权限失败可在下次查询时重试。
    if (result) {
      // 重新持锁，把代数复查与写入合在一起，防止清空插在两者之间。
      std::lock_guard lock(mutex_);
      // A reply issued before a local mutation must not repopulate the cache.
      // 失效前发出的查询不能回填，同一代内对同一键的并发查询仍以后回填的结果为准。
      if (generation == generation_) entries_.set(key, Entry{*result, issued});
    }
    // 即使代数变化也将本次查询的实际回复交给原调用者。
    co_return result;
  }

  // 本地命名空间或文件属性可能变化时同时作废已有条目与在途回填。
  void invalidate() {
    // 与查询和回填共用一把锁，外部看不到代数已变但旧条目仍在的中间状态。
    std::lock_guard lock(mutex_);
    // 先使所有已离锁查询保存的旧代数失效。
    ++generation_;
    // Clearing all keys handles aliases, hardlinks and renamed/deleted subtrees.
    // 全量清除可同时覆盖硬链接别名和改名子树下的路径。
    entries_.clear();
  }

 private:
  // 组合能影响这次路径查询结果的身份和解析条件。
  struct Key {
    // 用户相等判断包含用户号、主组、附加组及令牌。
    flat::UserInfo user;
    // 保留原始路径拼写，避免规范化改变链接附近的解析语义。
    Path path;
    // 区分查询末级链接本身与查询其目标。
    bool follow;
    // 同一散列桶内仍须检查完整请求键。
    bool operator==(const Key &other) const {
      // 原始路径字节、用户和跟随策略全部相同才能共享节点。
      return user == other.user && path.native() == other.path.native() && follow == other.follow;
    }
  };
  // 只用部分身份字段选桶，完整身份由相等运算判定。
  struct Hash {
    // 计算查表与回填共用的散列值。
    size_t operator()(const Key &key) const {
      // 合并用户号、主组、路径字节和跟随标志，附加组或令牌不同仍可能同桶。
      return folly::hash::hash_combine(key.user.uid.toUnderType(),
                                       key.user.gid.toUnderType(),
                                       std::string_view(key.path.native()),
                                       key.follow);
    }
  };
  // 每项保存一份成功快照和它的有效期起点。
  struct Entry {
    // 按值保存节点，淘汰缓存不影响已返回的副本。
    meta::Inode inode;
    // 用相对时钟记录请求发起时刻，命中不会续期。
    RelativeTime issued;
  };

  // 本运行环境共享的有效期，零表示完全绕过缓存。
  const Duration ttl_;
  // 保护代数、条目内容与淘汰顺序，不跨元数据请求持有。
  std::mutex mutex_;
  // 只跟踪本客户端主动失效，外部修改仍可能等到过期才可见。
  uint64_t generation_ = 0;
  // 容量受限的映射按查询键保留近期使用的成功结果。
  folly::EvictingCacheMap<Key, Entry, Hash> entries_;
};

// Calls makeIO(chainId, chunkId, chunkOffset, length, buffer) for the next batch of [offset, end)
// and advances offset. IOs stay within one chunk, the RDMA buffer and the storage per-IO byte limit.
// 读写共用分批算法，由调用者提供回调把各段转成具体存储操作。
template <typename MakeIO>
Result<Void> planBatch(const meta::Inode &inode,
                       const flat::RoutingInfo &routing,
                       net::RDMABuf &buffer,
                       uint64_t maxIoBytes,
                       uint64_t &offset,
                       uint64_t end,
                       MakeIO &&makeIO) {
  // 存储层也用批字节上限校验单项，零上限会让下面的循环无法前进。
  if (!maxIoBytes) return makeError(StorageClientCode::kInvalidArg, "max_batch_bytes = 0");
  // 整个批次依据句柄快照中的文件布局定位数据。
  const auto &file = inode.asFile();
  // 块大小以字节计，决定当前块内还可以连续访问多少数据。
  const uint64_t chunkSize = file.layout.chunkSize;
  // 每批从缓冲区起点排布，文件区间耗尽或缓冲区用满就交回调用者。
  for (uint64_t bufferOffset = 0; offset < end && bufferOffset < buffer.size();) {
    // 先由文件偏移计算条带引用，再通过本次路由快照取得物理链号。
    auto chainId = file.getChainId(inode, offset, routing);
    // 块长或条带宽度为零、链引用无法解析时放弃本批，已规划的片段尚未发送。
    RETURN_ON_ERROR(chainId);
    // 由节点号、布局版本和块序号构造存储键。
    auto chunkId = file.getChunkId(inode.id, offset);
    // 块序号超过可表示范围时把错误传回读写入口。
    RETURN_ON_ERROR(chunkId);
    // 从绝对字节偏移换算出本次操作在块内的起点。
    const uint64_t chunkOffset = offset % chunkSize;
    // 先看块尾、请求终点和缓冲余量，单项字节上限还可能把同一块内的区间再切成多片。
    const uint64_t length = std::min({chunkSize - chunkOffset, end - offset, buffer.size() - bufferOffset, maxIoBytes});
    // 将连续缓冲区切片交给回调创建操作，此处尚未提交数据。
    makeIO(*chainId, storage::ChunkId(*chunkId), chunkOffset, length, buffer.ptr() + bufferOffset);
    // 推进调用者的文件偏移，指向下一段尚未规划的字节。
    offset += length;
    // 同步推进批内位置，使文件顺序和内存顺序一致。
    bufferOffset += length;
  }
  // 规划成功只表示可以提交，实际完成长度仍须检查逐项响应。
  return Void{};
}

}  // namespace

// 默认身份取进程真实用户号，显式用户请求可以覆盖它。
flat::Uid Client::defaultUid = flat::Uid{getuid()};
// 主组与附加组一起用于后续访问权限判断。
flat::Gid Client::defaultGid = flat::Gid{getgid()};
// 初始化默认配置时一次读取进程的附加组。
std::vector<flat::Gid> Client::defaultGids = [] {
  // 直接把系统组号写入包装类型数组前先核对元素大小。
  static_assert(sizeof(gid_t) == sizeof(flat::Gid));
  // 先查询组数，按实际数量分配连续空间。
  std::vector<flat::Gid> out(getgroups(0, nullptr));
  // 再让系统将附加组号写入刚分配的数组。
  getgroups(out.size(), reinterpret_cast<gid_t *>(out.data()));
  // 把列表留给后续创建的用户配置作为默认值。
  return out;
}();

// 聚合一次启动产生的连接、缓存和会话，供文件及对象操作共同持有。
struct Inner {
  // 接收配置所有权，使异步操作不依赖调用方配置的寿命。
  explicit Inner(std::shared_ptr<const Client::Config> config)
      : config(std::move(config)),
        // 用已保存的配置建立本次运行独有的属性缓存。
        statCache(this->config->metadata_cache_ttl(), this->config->metadata_cache_capacity()) {}
  // 启动中途失败或最后一个持有者释放时也会走停机流程。
  ~Inner() { stop(); }

  // 保留子客户端所引用的配置及对象操作的时限。
  std::shared_ptr<const Client::Config> config;
  // 本次启动生成的客户端标识，将管理会话与文件会话关联起来。
  ClientId clientId;
  // 管理端续期和管理操作采用的默认用户。
  flat::UserInfo userInfo;
  // 提供请求上下文和后台执行线程，最后停止。
  std::shared_ptr<net::Client> client;
  // 向元数据和存储层提供路由，同时暴露管理接口。
  std::shared_ptr<MgmtdClientForAdmin> mgmtd;
  // 处理路径解析、文件会话及长度和时间发布。
  std::shared_ptr<meta::client::MetaClient> meta;
  // 负责按链读写和列块，具体后端由配置选择。
  std::shared_ptr<storage::client::StorageClient> storage;
  // 文件批量传输和对象上传暂存共用的缓冲池。
  std::shared_ptr<net::RDMABufPool> rdmabufPool;
  // 仅可访问原始索引的后端建立此对象，上传会话会借用它。
  std::unique_ptr<blobdir::BlobDirectory> blobs;
  // 本次启动下各身份共用容量，按完整查询键分隔结果。
  StatCache statCache;
  // 标记停机已经开始，用于阻止重复清理和新的对象目录检查。
  std::atomic<bool> stopped{false};

  // 按依赖顺序停止已创建的组件，兼容启动途中只完成部分初始化的情况。
  void stop() {
    // 仅首次交换到真值的调用执行清理，此标志不等待其他在途请求结束。
    if (stopped.exchange(true)) return;
    // 先停止依赖存储和管理路由的元数据客户端。
    if (meta) meta->stop();
    // 在管理端和执行器仍可用时停止存储客户端。
    if (storage) storage->stop();
    // 阻塞等待后台路由与会话维护退出后，才能回收其执行线程。
    if (mgmtd) folly::coro::blockingWait(mgmtd->stop());
    // 最后停止网络并等待线程退出，因此不能在这些线程上调用。
    if (client) client->stopAndJoin();
  }

  // 根据是否允许跟随末级链接，选择路径打开或先查名称再按节点打开。
  CoTryTask<meta::Inode> open(const flat::UserInfo &user,
                              meta::InodeId parent,
                              const Path &path,
                              int flags,
                              meta::Permission perm,
                              std::optional<meta::client::SessionId> sessionId) {
    // 普通路径交由元数据服务解析，允许按其规则跟随符号链接。
    if (!(flags & O_NOFOLLOW)) {
      // 带创建标志时把权限、排他和截断语义一并交给创建请求。
      if (flags & O_CREAT) co_return co_await meta->create(user, parent, path, sessionId, perm, flags);
      // 未请求创建就只打开已有文件，缺失时返回元数据错误。
      co_return co_await meta->open(user, parent, path, sessionId, flags);
    }
    // Meta's path-based open follows symlinks regardless of O_NOFOLLOW. Pin an
    // existing regular file by inode instead. Single-name exclusive create goes
    // directly to the parent's batch operation, which never follows a symlink.
    // 不跟随末级链接直接查名称，获取链接本身或可固定的节点号。
    auto existing = co_await meta->stat(user, parent, path, false);
    // 只有明确查无此项且允许创建才尝试补建，其他查询错误不能视作缺失。
    if (!existing && existing.error().code() == MetaCode::kNotFound && (flags & O_CREAT)) {
      // 临时强制排他创建，防止竞争者新建链接后被普通创建路径跟随。
      auto created = co_await meta->create(user, parent, path, sessionId, perm, flags | O_EXCL);
      // 创建成功、非重名错误或调用者本就要求排他时直接交还该结果。
      if (created || created.error().code() != MetaCode::kExists || (flags & O_EXCL)) co_return created;
      // Another creator won; open its file without following the final component.
      // 非排他创建输掉竞争后重新查一次获胜者，仍禁止跟随链接。
      existing = co_await meta->stat(user, parent, path, false);
    }
    // 初查或重查失败都没有可安全打开的节点。
    CO_RETURN_ON_ERROR(existing);
    // 已有名称不满足排他要求，先于链接类型检查返回重名。
    if (flags & O_EXCL) co_return makeError(MetaCode::kExists);
    // 将末级符号链接明确报告为链接错误，避免按其目标打开。
    if (existing->isSymlink()) co_return makeError(MetaCode::kTooManySymlinks);
    // Meta rejects writable path opens under a deleted directory, but not inode opens.
    // 可写的按节点打开绕过路径检查，需另外确认父目录仍有链接。
    if ((flags & O_ACCMODE) != O_RDONLY) {
      // 按父节点号直接取当前属性，不使用可能过期的路径缓存。
      auto directory = co_await meta->stat(user, parent, std::nullopt, false);
      // 父目录查询失败时不能确认写入条件，直接返回。
      CO_RETURN_ON_ERROR(directory);
      // 链接数归零表示父目录已删除，拒绝继续写打开。
      if (!directory->nlink) co_return makeError(MetaCode::kNotFound, "parent directory was deleted");
    }
    // 固定已检查的节点号并去掉创建和禁跟随标志，避免再次解析可能已被替换的名称。
    co_return co_await meta->open(user, existing->id, std::nullopt, sessionId, flags & ~(O_CREAT | O_NOFOLLOW));
  }
};

namespace {

// 直接按目录节点查验存活、格式、布局和权限，按值持有跨等待所需的上下文。
CoTryTask<meta::Inode> checkBlobDirectory(std::shared_ptr<Inner> inner,
                                          flat::UserInfo user,
                                          meta::InodeId inode,
                                          meta::AccessType access,
                                          std::optional<meta::Layout> expectedLayout,
                                          bool removing = false) {
  // 工厂调用时尚未绑定运行环境，不能借用后来启动的客户端。
  if (!inner) co_return makeError(StatusCode::kIOError, "filesystem client not started");
  // 即使共享指针仍保活对象，已开始停机的环境也不能再发请求。
  if (inner->stopped.load()) co_return makeError(StatusCode::kIOError, "filesystem client stopped");
  // 启动时未创建目录协议客户端说明存储后端缺少索引访问能力。
  if (!inner->blobs)
    // 在请求元数据之前明确报告后端不支持。
    co_return makeError(StatusCode::kNotSupported, "storage backend does not support blob directories");
  // 删除总要同时具备目录写和搜索权限，调用方传入的其他权限也保留。
  if (removing) access = meta::AccessType(access | meta::AccessType::WRITE | meta::AccessType::EXEC);
  // 可能修改索引的操作要额外检查只读身份。
  if (access & meta::AccessType::WRITE) {
    // readonly is server-local and is not serialized back by stat().
    // 从原请求令牌读取只读限制，不能指望目录属性响应带回用户状态。
    const auto token = core::decodeUserToken(user.token);
    // 本地身份或已解出的令牌任一标明只读就拒绝写入。
    if (user.readonly || (token && token->readonly)) {
      // 读写限制独立于目录权限，即使目录允许写也不能绕过。
      co_return makeError(StatusCode::kReadOnlyMode, "read-only blob identity");
    }
  }
  // 从发出属性请求之前计时，等待期间的主机挂起也计入耗时。
  const auto requestedAt = BootClock::now();
  // 直接查询节点以复核存活状态，绕开文件系统路径缓存。
  auto current = co_await inner->meta->stat(user, inode, std::nullopt, false);
  // 元数据端拒绝访问或节点不存在时不再使用旧布局。
  CO_RETURN_ON_ERROR(current);
  // 即使还能按编号查到属性，零链接目录也不能继续访问。
  if (!current->nlink) co_return makeError(MetaCode::kNotFound, "blob directory was deleted");
  // 普通目录没有对象索引语义，不能按对象目录读取。
  if (!current->isBlobDir()) co_return makeError(MetaCode::kNotDirectory, "not a blob directory");
  // 拒绝高于当前客户端支持版本的目录格式。
  CO_RETURN_ON_ERROR(blobdir::BlobDirectory::checkDirFormat(*current));
  // 首次扫描可不指定布局，之后每页和每次上传复查都与原索引布局比较。
  if (expectedLayout && current->asDirectory().layout != *expectedLayout) {
    // 布局变化后旧链上的结果不再可靠，要求调用者重新取得目录信息。
    co_return makeError(MetaCode::kInvalidFileLayout, "blob directory layout changed");
  }
  // 从发起查询算到格式和布局检查结束，恰好达到上限的回复仍可用于权限判断。
  if (BootClock::now() - requestedAt > inner->config->blob_dir_stat_max_age()) {
    // 超龄回复按超时处理，即使其中的权限仍允许访问。
    co_return makeError(MetaCode::kOperationTimeout, "blob directory stat exceeded blob_dir_stat_max_age");
  }
  // 删除粘滞目录内的对象时只放行根用户或该目录所有者。
  if (removing && (current->acl.perm & S_ISVTX) && !user.isRoot() && user.uid != current->acl.uid) {
    // 其他用户即使具有普通目录写权限也不能执行这次删除。
    co_return makeError(MetaCode::kNoPermission, "sticky blob directory owned by another user");
  }
  // 最后按实际请求的权限组合核对目录访问控制表。
  CO_RETURN_ON_ERROR(current->acl.checkPermission(user, access));
  // 返回已核验节点，供扫描固定索引布局或上传选择数据布局。
  co_return std::move(*current);
}

// Returns the checked directory inode.
// 以同一个上传起点约束目录复查前后的总耗时。
CoTryTask<meta::Inode> checkBlobPut(std::shared_ptr<Inner> inner,
                                    flat::UserInfo user,
                                    meta::InodeId inode,
                                    meta::Layout layout,
                                    BootTime openedAt) {
  // 延迟执行的上传任务若捕获空环境，不能在执行时补绑新环境。
  if (!inner) co_return makeError(StatusCode::kIOError, "filesystem client not started");
  // 对已停止的客户端立即失败，不再进入目录授权流程。
  if (inner->stopped.load()) co_return makeError(StatusCode::kIOError, "filesystem client stopped");
  // 将整次上传的期限检查复用于元数据等待的两侧。
  auto checkAge = [&]() -> Result<Void> {
    // 每次都相对工厂调用时刻计算，重复写入不会获得新期限。
    if (BootClock::now() - openedAt > inner->config->blob_put_max_duration()) {
      // 超时后禁止继续向索引发布可能已进入回收范围的数据。
      return makeError(MetaCode::kOperationTimeout, "blob put exceeded blob_put_max_duration");
    }
    // 未超过期限才允许进入下一阶段。
    return Void{};
  };
  // 先拦截排队或先前写入期间已经超时的上传。
  CO_RETURN_ON_ERROR(checkAge());
  // 按原目录号和索引布局重新验证当前用户的写入资格。
  auto directory = co_await checkBlobDirectory(inner,
                                               user,
                                               inode,
                                               // 写对象需要同时能修改目录和搜索其中的名称。
                                               meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC),
                                               layout);
  // 优先返回本次目录验证的具体错误。
  CO_RETURN_ON_ERROR(directory);
  // 即使单次属性请求足够快，也可能刚好耗尽整次上传期限。
  CO_RETURN_ON_ERROR(checkAge());
  // 将复查所得的当前目录交给会话创建方选择数据布局。
  co_return std::move(*directory);
}

// 将返回节点的上传复查适配成原生提交前只关心成败的回调。
CoTryTask<void> checkBlobPreIndex(std::shared_ptr<Inner> inner,
                                  flat::UserInfo user,
                                  meta::InodeId inode,
                                  meta::Layout layout,
                                  BootTime openedAt) {
  // 任务自己持有参数，回调副本销毁后仍能按原起点完成检查。
  CO_RETURN_ON_ERROR(co_await checkBlobPut(std::move(inner), std::move(user), inode, std::move(layout), openedAt));
  // 仅表明可以进入索引阶段，对象是否可见仍取决于提交结果。
  co_return Void{};
}

// 为已建立的扫描逐页验证原用户和原布局是否仍能用于列举。
CoTryTask<void> checkBlobScan(std::shared_ptr<Inner> inner,
                              flat::UserInfo user,
                              meta::InodeId inode,
                              meta::Layout layout) {
  // 删除、撤权或布局变化都在列块之前返回，不消耗游标。
  CO_RETURN_ON_ERROR(
      // 取页只要求读权限，布局必须与创建游标时一致。
      co_await checkBlobDirectory(std::move(inner), std::move(user), inode, meta::AccessType::READ, std::move(layout)));
  // 检查成功后扫描器才可尝试读取本页。
  co_return Void{};
}

// 先取得一次有效的目录视图，再把后续复查和索引客户端交给游标。
CoTryTask<BlobScan> scanBlobs(std::shared_ptr<Inner> inner, flat::UserInfo user, meta::InodeId inode) {
  // 首次只凭节点号和用户请求读权限，尚无可比较的旧布局。
  auto directory = co_await checkBlobDirectory(inner, user, inode, meta::AccessType::READ, std::nullopt);
  // 初次验证失败就不解析链，也不交付半初始化游标。
  CO_RETURN_ON_ERROR(directory);
  // 保留首次查到的索引布局供逐页比较，链上目标仍由存储层按当轮路由选择。
  auto layout = directory->asDirectory().layout;
  // 闭包按值保留原环境和检查条件，之后各页使用相同身份。
  BlobScan::Check check = [inner, user, inode, layout] {
    // The task owns its arguments even if the scan and this callback are moved.
    // 每次调用都产生拥有独立参数的检查任务。
    return checkBlobScan(inner, user, inode, layout);
  };
  // 别名指针指向存储客户端但共享整个环境的寿命，保留其管理端依赖。
  co_return BlobScan::create(std::shared_ptr<storage::client::StorageClient>(inner, inner->storage.get()),
                             std::move(user),
                             inode,
                             layout,
                             std::move(check));
}

}  // namespace

// 借出原生目录协议入口，只检查运行状态，具体目录访问须另行授权。
Result<std::shared_ptr<blobdir::BlobDirectory>> Client::blob_client() const {
  // 未成功启动时没有可借出的协议对象。
  if (!inner_) return makeError(StatusCode::kIOError, "filesystem client not started");
  // 显式停机不会清空共享指针，仍需查看停机标志。
  if (inner_->stopped.load()) return makeError(StatusCode::kIOError, "filesystem client stopped");
  // 后端不支持原始索引时返回能力错误。
  if (!inner_->blobs) return makeError(StatusCode::kNotSupported, "storage backend does not support blob directories");
  // 交给调用者的是共享环境的别名指针，目录对象仍由环境独占管理。
  return std::shared_ptr<blobdir::BlobDirectory>(inner_, inner_->blobs.get());
}

// 把公开接口的借用身份复制进检查任务，并传递布局约束和删除意图。
CoTryTask<meta::Inode> Client::check_blob_directory(const flat::UserInfo &user,
                                                    meta::InodeId inode,
                                                    meta::AccessType access,
                                                    std::optional<meta::Layout> expectedLayout,
                                                    bool removing) const {
  // 立即绑定当前环境，后续等待不依赖此客户端对象或调用者的身份引用。
  return checkBlobDirectory(inner_, user, inode, access, std::move(expectedLayout), removing);
}

// 在返回惰性任务之前确定上传所属环境和计时起点。
CoTryTask<BlobPut> Client::begin_blob_put(flat::UserInfo user,
                                          meta::InodeId inode,
                                          meta::Layout layout,
                                          std::string name,
                                          blobdir::BlobDirectory::PutMode mode,
                                          std::optional<blobdir::BlobDirectory::BlobAttr> existingGeneration,
                                          bool enableCommitMarker) const {
  // Capture the runtime and deadline now; the returned task need not be awaited
  // immediately, and must not refer to this Client or the caller's arguments.
  // 将身份、索引布局、名称和覆盖条件转入任务，调用方无需为它们保留空间。
  return BlobPut::begin(inner_,
                        std::move(user),
                        inode,
                        std::move(layout),
                        std::move(name),
                        mode,
                        // 旧代属性供底层判断条件覆盖或清理被替换的数据。
                        std::move(existingGeneration),
                        // 是否启用提交标记由本次上传的调用者决定。
                        enableCommitMarker,
                        // 延迟等待任务的时间也算入上传期限。
                        BootClock::now());
}

// 完成首次授权和数据块大小检查后才创建原生上传会话。
CoTryTask<BlobPut> BlobPut::begin(std::shared_ptr<Inner> inner,
                                  flat::UserInfo user,
                                  meta::InodeId inode,
                                  meta::Layout layout,
                                  std::string name,
                                  blobdir::BlobDirectory::PutMode mode,
                                  std::optional<blobdir::BlobDirectory::BlobAttr> existingGeneration,
                                  bool enableCommitMarker,
                                  BootTime openedAt) {
  // 捕获不可重置的上传起点和原索引布局，供写前与提交前重复复查。
  Session::PreIndexCheck check = [inner, user, inode, layout, openedAt] {
    // The task owns its arguments even if this callback is a temporary copy.
    // 每次复查都复制所需状态到任务，避免任务悬挂在临时闭包上。
    return checkBlobPreIndex(inner, user, inode, layout, openedAt);
  };
  // 在会话可以接收数据之前先确认目录仍可写且上传未过期。
  auto directory = co_await checkBlobPut(inner, user, inode, layout, openedAt);
  // 首次授权失败时没有需要放弃的原生上传会话。
  CO_RETURN_ON_ERROR(directory);
  // New data goes to the directory's current data layout, fixed for the session.
  // 选取目录最后一个数据布局，未配置时由索引布局兼任。
  auto dataLayout = blobdir::BlobDirectory::putDataLayout(directory->asDirectory());
  // 以实际承载数据的布局计算块字节数，避免误用索引条带参数。
  const uint64_t chunkSize = (dataLayout ? *dataLayout : layout).chunkSize.u64();
  // 使用写侧流控上限判断本次数据布局是否可用。
  const auto maxIo = inner->config->storage().traffic_control().write().max_batch_bytes();
  // 数据块大于允许的写批字节数时，在接收上传数据前拒绝。
  if (chunkSize > maxIo) {
    // 报告实际块大小和配置上限，便于定位不兼容的布局。
    co_return makeError(
        StatusCode::kInvalidArg,
        fmt::format("blob directory chunk size {} exceeds storage write max_batch_bytes {}", chunkSize, maxIo));
  }
  // 将索引定位与新数据的放置规则一并交给目录协议。
  auto session =
      co_await inner->blobs
          // 原生入口检查名称、覆盖条件和暂存池，建立会话时尚未发布索引。
          ->beginPut(user, inode, layout, name, mode, existingGeneration, enableCommitMarker, std::move(dataLayout));
  // 建立失败直接传回协议错误，不交付单独的检查回调。
  CO_RETURN_ON_ERROR(session);
  // 让会话和绑定原身份的回调一起返回，回调保活会话借用的目录。
  co_return BlobPut(std::move(*session), std::move(check));
}

// 为每次遍历生成独立任务，即使稍后才等待也沿用此时的环境。
CoTryTask<BlobScan> Client::scan_blobs(flat::UserInfo user, meta::InodeId inode) const {
  // Like begin_blob_put, bind the runtime now: the lazy task must not refer to
  // this Client, which may be destroyed or restarted before it is awaited.
  // 直接返回内部协程，使它在此处就按值接收用户与环境，无需日后再访问外层对象。
  return scanBlobs(inner_, std::move(user), inode);
}

// 析构仅为仍登记的写会话兜底，调用者需显式关闭才能取得失败状态。
File::~File() {
  // A stopped runtime can no longer close the session; don't block on it.
  // 移动后的源对象、停机环境、只读句柄和已关闭会话均跳过阻塞等待。
  if (inner_ && !inner_->stopped.load() && !readonly_ && sessionId_.has_value()) {
    // 同步等待元数据关闭完成，调用线程不能是关闭任务依赖的执行线程。
    auto result = folly::coro::blockingWait(close());
    // 析构无法返回错误，只记录不含用户凭据的句柄信息和失败原因。
    XLOGF_IF(ERR, !result, "close file {} error {}", serde::toJsonString(*this), result.error().describe());
  }
}

// 在本地长度范围内分批读取，按文件顺序向调用者交付连续字节。
CoTryTask<uint64_t> File::read(std::string &data, uint64_t offset, bool fillZero /* = false */) const {
  // 只写方式没有读取能力，先于空请求检查权限。
  if (!readable_) {
    // 拒绝访问时不会触碰缓冲区或更新时间。
    co_return makeError(MetaCode::kNoPermission, "the file is opened as write-only");
  }
  // 空缓冲或起点已达本地文件尾时直接返回零，不发送存储请求。
  if (data.empty() || offset >= localLength_) co_return uint64_t(0);
  // 先按剩余文件长度截断请求再加偏移，避免终点溢出。
  const uint64_t endOffset = offset + std::min<uint64_t>(data.size(), localLength_ - offset);
  // 本次所有批次使用同一份路由表解释布局中的链引用。
  const auto routing = inner_->mgmtd->getRoutingInfo()->raw();
  // 读取读侧流控字节上限，单个块内也可能需要再拆分。
  const uint64_t maxIoBytes = inner_->config->storage().traffic_control().read().max_batch_bytes();
  // 等待池中一块缓冲，逐批复制完数据后在本次调用内重复使用。
  auto rdmabuf = co_await inner_->rdmabufPool->allocate();
  // 分配失败时尚未发出读操作，直接报告存储内存错误。
  if (!rdmabuf) co_return makeError(StorageClientCode::kMemoryError, "failed to allocate read buffer");
  // 用存储层缓冲描述符关联各个切片和它们共用的注册内存。
  auto readBuffer = storage::client::IOBuffer{rdmabuf};
  // 为本次调用建立独立的读选项。
  storage::client::ReadOptions readOptions{};
  // 要求存储客户端对读回的数据执行校验。
  readOptions.set_enableChecksum(true);
  // 只有调用者明确要求补零时才能把特定存储错误当作空洞。
  auto isHole = [fillZero](const storage::client::ReadIO &io) {
    // 成功但不足请求长度的结果在后面的短读分支处理。
    return fillZero && !io.result.lengthInfo &&
           // 仅缺块错误可解释为空洞，超时或校验失败仍须报错。
           io.result.lengthInfo.error().code() == StorageClientCode::kChunkNotFound;
  };

  // 分开累计已交付字节数，规划偏移可能已经越过实际短读位置。
  uint64_t readLength = 0;
  // 每轮覆盖从当前偏移开始的一段连续文件区间。
  while (offset < endOffset) {
    // 批次完成后丢弃操作描述，下一轮复用同一块内存。
    std::vector<storage::client::ReadIO> batch;
    // 按布局、读上限和缓冲余量切分请求，同时前移文件偏移。
    auto planned = planBatch(
        inode_,
        *routing,
        rdmabuf,
        maxIoBytes,
        offset,
        endOffset,
        // 回调取得单块内的范围和本段在池缓冲中的起始地址。
        [&](auto chainId, auto chunkId, uint32_t chunkOffset, uint32_t length, uint8_t *buffer) {
          // 创建读描述并关联共同的缓冲对象，保持文件顺序便于处理短读。
          batch.push_back(inner_->storage->createReadIO(chainId, chunkId, chunkOffset, length, buffer, &readBuffer));
        });
    // 规划失败时不发送残缺批次，先前批次可能已写入目标字符串。
    CO_RETURN_AND_LOG_ON_ERROR(planned);
    // 等待存储层批读和重试完成，批级成功后还要查看各片段长度。
    CO_RETURN_AND_LOG_ON_ERROR(co_await inner_->storage->batchRead(batch, user_, readOptions));
    // 补零模式下只要本批有缺块就复查一次布局，单纯短读不会触发查询。
    if (std::any_of(batch.begin(), batch.end(), isHole)) {
      // Migration removes the chunks of an old layout; they must not read as holes.
      // 直接按节点号查元数据，避免缓存旧布局把迁移后的缺块误判为空洞。
      auto current = co_await inner_->meta->stat(user_, inode_.id, std::nullopt, false);
      // 无法确认布局时停止读取，不能凭旧位置补零。
      CO_RETURN_ON_ERROR(current);
      // 比较布局本身，此处不使用返回长度更新本地文件尾。
      if (current->asFile().layout != file().layout) {
        // 提示调用者同步或重开后再按新布局定位。
        co_return makeError(MetaCode::kInvalidFileLayout, "file layout changed; sync or reopen before reading");
      }
    }
    // 本轮只复制已经逐项验证的连续前缀。
    uint64_t copied = 0;
    // 记录未补齐的短读，以便复制有效前缀后终止外层循环。
    bool shortRead = false;
    // 按文件偏移顺序检查响应，遇到未补齐的短读就不再消费后续片段。
    for (auto &io : batch) {
      // 除允许填零的缺块外，任一已检查片段失败都使本次调用返回错误。
      if (!isHole(io)) CO_RETURN_AND_LOG_ON_ERROR(io.result.lengthInfo);
      // 可补零的缺块视为没有有效字节，正常响应使用实际长度。
      uint32_t length = io.result.lengthInfo ? *io.result.lengthInfo : 0;
      // 返回长度不能超出该操作分配的缓冲切片。
      if (length > io.length) {
        // 超长结果破坏批内边界，拒绝复制本批数据。
        co_return makeError(StatusCode::kInvalidFormat, "read returned more than the requested length");
      }
      // 对短读只填尾部，对缺块则从片段起点全部填零。
      if (length < io.length && fillZero) {
        // Pooled buffers keep old contents.
        // 清除池中上次使用留下的内容，防止未写字节泄露给本次读取。
        std::memset(io.data + length, 0, io.length - length);
        // 补齐后整段均可交付，后续片段仍与前缀连续。
        length = io.length;
      }
      // 把当前片段的有效字节计入本轮连续长度。
      copied += length;
      // 未启用补零时，首个不完整片段就是本次读取的终点。
      if (length < io.length) {
        // 通知外层不要从已经前移的规划偏移继续读。
        shortRead = true;
        // 丢弃本批短读位置之后的结果，避免跨过空缺拼接数据。
        break;
      }
    }
    // 将本轮有效前缀接到先前批次之后，不调整调用者字符串大小。
    std::memcpy(data.data() + readLength, rdmabuf.ptr(), copied);
    // 记录真实复制量，供下一轮计算目标地址和最终返回值。
    readLength += copied;
    // 先完成前缀复制再结束短读，保留最后一段实际读到的字节。
    if (shortRead) break;
  }
  // 正常读完或短读后暂存访问时间，只读句柄须显式同步或关闭才会上报。
  readTime_ = UtcClock::now();
  // 返回有效字节数，调用者不应使用缓冲区中其余旧内容。
  co_return readLength;
}

// 按显式字节偏移批量写入，全部片段确认后才扩展该批的本地长度。
CoTryTask<Void> File::write(std::string_view data,
                            size_t offset,
                            const storage::client::WriteOptions &options /* = {} */) const {
  // 按打开时的访问模式检查，不能靠传入写选项获得写权限。
  if (readonly_) {
    // 只读句柄直接返回权限错误，不分配写缓冲。
    co_return makeError(MetaCode::kNoPermission, "the file is opened as read-only");
  }
  // 在计算排他终点之前检查剩余可表示空间。
  if (data.size() > std::numeric_limits<uint64_t>::max() - offset) {
    // 越界时整次请求都不提交，避免回绕后写到错误位置。
    co_return makeError(StatusCode::kInvalidArg, "write range overflows the file offset");
  }
  // 保存初始文件偏移，用于将各批起点换算成输入视图下标。
  const uint64_t beginOffset = offset;
  // 固定本次写入的排他终点，后续循环只移动当前偏移。
  const uint64_t endOffset = offset + data.size();
  // 跨批保留同一份链表快照，具体目标选择仍交给存储层。
  const auto routing = inner_->mgmtd->getRoutingInfo()->raw();
  // 取写侧字节上限，读配置不参与本次拆分。
  const uint64_t maxIoBytes = inner_->config->storage().traffic_control().write().max_batch_bytes();
  // 空写也会先申请缓冲，非空写在批次之间复用它。
  auto rdmabuf = co_await inner_->rdmabufPool->allocate();
  // 没有可用内存时返回分配错误，本次尚未标记写入。
  if (!rdmabuf) co_return makeError(StorageClientCode::kMemoryError, "failed to allocate write buffer");
  // 同批所有写操作都引用这个缓冲描述符，跨存储等待保持有效。
  auto writeBuffer = storage::client::IOBuffer{rdmabuf};

  // 未写完时继续规划下一批，空输入不会进入提交阶段。
  while (offset < endOffset) {
    // 每轮独立收集操作和响应，避免重复发送已确认的片段。
    std::vector<storage::client::WriteIO> batch;
    // 规划会推进偏移，先保存起点才能确定本轮应复制的输入范围。
    const uint64_t batchOffset = offset;
    // 沿文件布局将本批拆成落在各自块内的连续写片段。
    auto planned = planBatch(inode_,
                             *routing,
                             rdmabuf,
                             maxIoBytes,
                             offset,
                             endOffset,
                             // 回调将块内偏移和长度与本批的缓冲切片对应起来。
                             [&](auto chainId, auto chunkId, uint32_t chunkOffset, uint32_t length, uint8_t *buffer) {
                               // 每段创建一个写操作，共用批次缓冲并携带完整块容量。
                               batch.push_back(inner_->storage->createWriteIO(chainId,
                                                                              chunkId,
                                                                              chunkOffset,
                                                                              length,
                                                                              // 块容量取自文件布局，可能大于这次实际写入的片段长度。
                                                                              file().layout.chunkSize,
                                                                              buffer,
                                                                              &writeBuffer));
                             });
    // 规划中途失败则不提交本批，已完成的前批不会回滚。
    CO_RETURN_AND_LOG_ON_ERROR(planned);
    // 按文件相对起点取出输入子串，一次填满本批各操作引用的连续区间。
    std::memcpy(rdmabuf.ptr(), data.data() + (batchOffset - beginOffset), offset - batchOffset);
    // Like FUSE, a failed or canceled write may still have changed storage.
    // Mark it before awaiting: retry backoff can throw OperationCancelled.
    // 在可能取消的等待之前留下写时间，使后续发布能校准部分生效的写入。
    writeTime_ = UtcClock::now();
    // 链式复制客户端可按目标再组批并重试失败项，整个等待期间都要保留本批源数据。
    auto result = co_await inner_->storage->batchWrite(batch, user_, options);
    // 批级失败保留写时间，不能据此推断存储完全未变。
    CO_RETURN_AND_LOG_ON_ERROR(result);
    // 批调用成功后仍需检查每个片段独立的存储结果。
    for (auto &io : batch) {
      // 逐项传回存储错误，即使同批其他操作可能已成功。
      CO_RETURN_AND_LOG_ON_ERROR(io.result.lengthInfo);
      // 短写或超长回包都无法证明整个请求区间已写完。
      if (*io.result.lengthInfo != io.length) {
        // 将异常长度作为格式错误返回，本批不推进本地长度。
        co_return makeError(StatusCode::kInvalidFormat, "write returned a different length than requested");
      }
    }
    // 只有整批确认才扩展本地可读范围，覆盖旧内容不会缩短文件。
    localLength_ = std::max(localLength_, offset);
  }
  // 所有批次完成后返回，长度和时间仍需通过元数据发布。
  co_return Void{};
}

// 同步只发布待更新属性，继续保留文件会话。
CoTryTask<Void> File::sync() { return publish(false); }

// 关闭在发布属性的同时请求元数据端撤销文件会话。
CoTryTask<Void> File::close() { return publish(true); }

// 统一提交读写时间和长度更新意图，按成功回复替换本地快照。
CoTryTask<Void> File::publish(bool close) {
  // Without local writes, refresh metadata without publishing another writer's length.
  // Only published writes change cached stats; read-only handles merely update atime.
  // 以是否尝试过写入决定是否请求更新长度，涵盖部分失败的批次。
  const bool written = writeTime_.has_value();
  // 提前登记失效动作，使发布出错或取消后也不会沿用可能过期的缓存。
  SCOPE_EXIT {
    // 捕获的是发布前的写入状态，成功清空写时间后仍可正确失效。
    if (written) inner_->statCache.invalidate();
  };
  // A failed batch may have extended storage beyond localLength_. Omit the
  // length hint so meta queries storage, including after cancellation.
  // 带会话的关闭若经前台重试仍返回可重试错误，元数据客户端会将原请求排入后台队列。
  auto result = co_await (close ? inner_->meta->close(user_, inode_.id, sessionId_, written, readTime_, writeTime_)
                                // 同步不传本地长度提示，写过时由元数据端核实长度，避免漏掉部分写入。
                                : inner_->meta->sync(user_, inode_.id, written, readTime_, writeTime_, std::nullopt));
  // 前台失败保留时间和会话号，后台关闭即使随后成功也不会回写此句柄。
  CO_RETURN_AND_LOG_ON_ERROR(result);
  // 发布成功后整体替换节点，使后续分块采用返回的布局。
  inode_ = std::move(*result);
  // 直接采用回复长度，普通同步会补查延迟确定的文件尾，关闭路径不做这一步。
  localLength_ = inode_.asFile().length;
  // 清除本次已提交的访问时间，避免下次重复发布。
  readTime_.reset();
  // 后续只有新的写入尝试才会再次请求更新长度。
  writeTime_.reset();
  // 仅关闭成功时取消析构兜底，同步成功仍持有写会话。
  if (close) sessionId_.reset();
  // 此时调用者可观察到更新后的节点和长度。
  co_return Void{};
}

// 在临时环境中按依赖顺序启动各层，全部成功后再交给公开接口。
Result<Void> Client::start() {
  // 用局部共享指针托管初始化进度，早退时由环境析构停止已启动的组件。
  auto inner = std::make_shared<Inner>(config_);
  // 后续组件统一引用本次运行环境保留的配置快照。
  const auto &config = *inner->config;
  // 先按设备配置启动通信管理器，失败就不再准备远程内存传输。
  RETURN_AND_LOG_ON_ERROR(net::IBManager::start(config.ib_devices()));
  // 将默认身份复制给管理会话和后续管理请求。
  inner->userInfo = userInfo_;
  // 缓冲池初始可同时借出 64 块，每块 64 MiB，借用时按需分配和注册。
  inner->rdmabufPool = net::RDMABufPool::create(64_MB, 64);

  // 查询物理主机名，用于生成客户端标识并标注会话所属主机。
  auto hostname = SysResource::hostname(/*physicalMachineName=*/true);
  // 无法取得主机标识时中止启动，不登记信息不全的会话。
  RETURN_ON_ERROR(hostname);
  // 另取当前运行环境的主机名，用于区分同机部署的进程。
  auto podname = SysResource::hostname(/*physicalMachineName=*/false);
  // 缺少会话描述所需的主机名时直接返回查询错误。
  RETURN_ON_ERROR(podname);
  // 为本次启动生成新标识，供管理、存储和元数据请求共同使用。
  inner->clientId = ClientId::random(*hostname);
  // 创建承载管理请求和后台执行器的网络客户端。
  inner->client = std::make_shared<net::Client>(config.client());
  // 网络启动失败时尚未创建管理端任务。
  RETURN_AND_LOG_ON_ERROR(inner->client->start());

  // 捕获网络客户端，由桩工厂按管理节点地址建立请求上下文。
  auto ctxCreator = [client = inner->client](net::AddressList addr) { return client->serdeCtx(std::move(addr)); };
  // 用集群标识和真实服务桩构造管理客户端。
  auto mgmtd =
      std::make_shared<MgmtdClient>(config.cluster_id(),
                                    // 桩工厂通过上面的上下文创建器复用网络连接资源。
                                    std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(ctxCreator),
                                    config.mgmtd());
  // 在后台续期启动前填好客户端会话上报内容。
  mgmtd->setClientSessionPayload(
      // 以本次启动的唯一标识关联后续续期请求。
      {.clientId = inner->clientId.uuid.toHexString(),
       // 登记为客户端节点，区别于提供服务的集群节点。
       .nodeType = flat::NodeType::CLIENT,
       // 物理机标识与运行环境描述分开上报。
       .data = {.universalId = *hostname,
                // 组合运行环境名和进程号，便于在会话列表中定位实例。
                .description = fmt::format("fs-client: {} pid={}", *podname, SysResource::pid()),
                // 原生客户端不在这里声明服务组。
                .serviceGroups = {},
                // 随会话上报当前构建的发布版本。
                .releaseVersion = flat::ReleaseVersion::fromVersionInfo()},
       // 后台会话使用配置身份，逐次打开文件时指定的用户不会替换它。
       .userInfo = inner->userInfo});
  // 包装同一个管理客户端，供普通路由查询和管理操作共用。
  inner->mgmtd = std::make_shared<MgmtdClientForAdmin>(mgmtd);
  // 在网络后台线程启动管理任务，当前线程等待启动步骤完成。
  folly::coro::blockingWait(mgmtd->start(&inner->client->tpg().bgThreadPool().pickNext()));
  // 请求首次非强制路由刷新，失败时不启动依赖路由的存储层。
  RETURN_ON_ERROR(folly::coro::blockingWait(mgmtd->refreshRoutingInfo(false, "fs_client_startup")));
  // 刷新返回成功后仍要检查是否确有可解引用的原始路由。
  if (auto ri = mgmtd->getRoutingInfo(); !ri || !ri->raw()) {
    // 未取得可用快照时向启动方报告路由尚未就绪。
    return makeError(MgmtdClientCode::kRoutingInfoNotReady);
  }
  // Establish the client session before any file session; mgmtd renews it in the background.
  // 等待首次会话续期成功，避免文件会话先于所属客户端登记。
  RETURN_ON_ERROR(folly::coro::blockingWait(mgmtd->extendClientSession()));

  // 工厂按配置选择并启动存储后端，复用已取得路由的管理客户端。
  inner->storage = storage::client::StorageClient::create(inner->clientId,
                                                          config.storage(),
                                                          *inner->mgmtd,
                                                          // 为存储后台工作选取现有网络线程池中的执行器。
                                                          &inner->client->tpg().bgThreadPool().randomPick());
  // 工厂无法选择实现或启动后端失败时会返回空指针。
  if (!inner->storage) {
    // 向启动方返回错误，由局部环境负责停止此前建立的管理连接。
    return makeError(StatusCode::kIOError, "failed to start filesystem storage client");
  }
  // 链式复制客户端及其事务子类可直接列索引，Blob 后端则通过内部事务客户端访问索引。
  if (dynamic_cast<storage::client::StorageClientImpl *>(inner->storage.get()) ||
      dynamic_cast<storage::client::blob::StorageClientBlobImpl *>(inner->storage.get())) {
    // 目录协议复用存储客户端和暂存池，供上传会话与直接目录操作使用。
    inner->blobs = std::make_unique<blobdir::BlobDirectory>(inner->storage, inner->rdmabufPool);
  }
  // 最后启动元数据客户端，使其可以借助已就绪的路由和存储查询文件信息。
  auto metaResult = meta::client::MetaClientImpl::create(
      inner->clientId,
      config.meta(),
      inner->mgmtd,
      inner->storage,
      // 关闭动态条带支持，使写打开在数据操作前处理尚未完整展开的布局。
      false /* dynStripe: writable opens disable partial dynamic striping before IO */);
  // 元数据启动失败时不替换客户端当前持有的运行环境。
  RETURN_ON_ERROR(metaResult);
  // 将成功创建的元数据客户端纳入统一停机顺序。
  inner->meta = std::move(*metaResult);
  // 直到所有必需组件就绪，公开请求才可取得这一代环境。
  inner_ = std::move(inner);
  // 启动成功表示本地客户端依赖已就绪。
  return Void{};
}

// 停机标志供析构和对象目录检查使用，普通文件读写不检查它，调用者须先结束请求并关闭文件。
void Client::stop() {
  // 未启动时无需清理，重复停止由环境内部的原子标志过滤。
  if (inner_) inner_->stop();
}

// 使用默认用户创建目录，保留权限、递归选择和可选布局。
CoTryTask<meta::Inode> Client::mkdir(const Path &path,
                                     meta::Permission perm,
                                     bool recursive,
                                     std::optional<meta::Layout> layout) {
  // 转给显式身份入口以共用缓存失效规则。
  return mkdir(userInfo_, path, perm, recursive, layout);
}

// 以请求用户从根目录发起建目录操作。
CoTryTask<meta::Inode> Client::mkdir(const flat::UserInfo &user,
                                     const Path &path,
                                     meta::Permission perm,
                                     bool recursive,
                                     std::optional<meta::Layout> layout) {
  // 不论响应是否成功都清除旧属性，覆盖服务端已修改但回复失败的情况。
  SCOPE_EXIT { inner_->statCache.invalidate(); };
  // 元数据客户端按需补全布局引用，再按递归标志请求创建并返回目录节点。
  co_return co_await inner_->meta->mkdirs(user, meta::InodeId::root(), path, perm, recursive, layout);
}

// 为只提供路径的调用者选择根节点作为解析起点。
CoTryTask<File> Client::open(const Path &path, int flags, meta::Permission perm) {
  // 将打开模式和创建权限交给相对打开入口统一验证。
  return open_at(meta::InodeId::root(), path, flags, perm);
}

// 保留调用者指定的父节点，使用配置中的默认身份。
CoTryTask<File> Client::open_at(meta::InodeId parent, const Path &path, int flags, meta::Permission perm) {
  // 转给显式用户重载，确保返回句柄也沿用此身份。
  return open_at(userInfo_, parent, path, flags, perm);
}

// 校验原生接口可兑现的打开语义，再为可写文件分配会话并构造句柄。
CoTryTask<File> Client::open_at(const flat::UserInfo &user,
                                meta::InodeId parent,
                                const Path &path,
                                int flags,
                                meta::Permission perm) {
  // IO uses explicit offsets and publishes via File::sync(), so e.g. O_APPEND or O_SYNC can't be honored.
  // 仅接受显式偏移读写能支持的访问、创建、排他、截断及链接标志。
  constexpr int supportedFlags = O_ACCMODE | O_CREAT | O_EXCL | O_TRUNC | O_NOFOLLOW;
  // 访问模式两位同时置位或出现白名单外的标志都不能按约执行。
  if ((flags & O_ACCMODE) == O_ACCMODE || (flags & ~supportedFlags)) {
    // 参数错误在提交元数据操作前返回，不产生会话。
    co_return makeError(StatusCode::kInvalidArg, "unsupported filesystem open flags");
  }
  // 解析前逐段排除字面父目录引用，此检查不约束符号链接目标。
  if (hasParentReference(path)) {
    // 拒绝可能混用父节点号和子节点权限的路径。
    co_return makeError(StatusCode::kInvalidArg, "paths containing '..' are not supported");
  }
  // 只比较访问模式位，创建等附加标志不赋予写权限。
  const bool readonly = (flags & O_ACCMODE) == O_RDONLY;
  // O_TRUNC requires a writable access mode, even when the caller owns the file.
  // Meta's CreateReq validation does not enforce this for existing files, unlike OpenReq.
  // 即使创建路径最终命中已有文件，截断也必须以可写方式打开。
  if (readonly && (flags & O_TRUNC)) {
    // 在进入创建或打开分支前统一拒绝只读截断。
    co_return makeError(StatusCode::kInvalidArg, "O_TRUNC requires write access");
  }
  // 不跟随链接的实现只查父目录下一项，空名、多段路径和当前目录均不符合条件。
  if ((flags & O_NOFOLLOW) && (path.empty() || path.has_parent_path() || path == ".")) {
    // 要求调用者分开提供父节点和单个文件名。
    co_return makeError(StatusCode::kInvalidArg, "O_NOFOLLOW requires a single basename");
  }
  // 局部参数检查通过后才登记退出清理，覆盖之后的异步失败。
  SCOPE_EXIT {
    // Writable opens may change the layout even without create/truncate flags.
    // 创建可能新增名称，可写打开也可能改变布局，两者都使旧属性失效。
    if (!readonly || (flags & O_CREAT)) inner_->statCache.invalidate();
  };
  // Meta registers file sessions only for writable opens.
  // 默认无会话，避免只读打开产生需要交还的写会话。
  std::optional<meta::client::SessionId> sessionId;
  // 为本次可写打开分配一个会话号，竞争重查仍沿用同一个值。
  if (!readonly) sessionId = meta::client::SessionId::random();
  // 等待路径或按节点打开完成，结果节点将决定后续数据定位。
  auto result = co_await inner_->open(user, parent, path, flags, perm, sessionId);
  // 打开失败直接传回元数据错误，不构造本地文件句柄。
  CO_RETURN_ON_ERROR(result);
  // 在使用文件专属属性之前验证节点类型。
  if (!result->isFile()) {
    // 非文件节点无法提供分块布局，返回类型错误。
    co_return makeError(MetaCode::kNotFile);
  }

  // 只写和读写都可登记写会话，但前者不得从句柄读取。
  bool readable = (flags & O_ACCMODE) != O_WRONLY;
  // 就地构造不可复制的句柄，保存本次用户、快照、权限和会话。
  co_return Result<File>{std::in_place, inner_, user, *result, readonly, sessionId, readable};
}

// 以默认用户查询路径属性，允许调用者选择是否跟随末级链接。
CoTryTask<meta::Inode> Client::stat(const Path &path, bool followLastSymlink) {
  // 将链接策略保留到实际查询和缓存匹配阶段。
  return stat(userInfo_, path, followLastSymlink);
}

// 显式用户的属性查询也使用当前环境的有界缓存。
CoTryTask<meta::Inode> Client::stat(const flat::UserInfo &user, const Path &path, bool followLastSymlink) {
  // 只有此路径查询入口复用成功快照，打开及目录复查另走元数据请求。
  return inner_->statCache.stat(*inner_->meta, user, path, followLastSymlink);
}

// 默认身份的分页列举保留上一页名称和属性需求。
CoTryTask<meta::ListRsp> Client::list(const Path &path, std::string prev, int32_t limit, bool needStatus) {
  // 转移续页名称到异步任务，使上一页结果可以先释放。
  return list(userInfo_, path, std::move(prev), limit, needStatus);
}

// 从根解析目录并获取一页名称和可选属性。
CoTryTask<meta::ListRsp> Client::list(const flat::UserInfo &user,
                                      const Path &path,
                                      std::string prev,
                                      int32_t limit,
                                      bool needStatus) {
  // 直接等待元数据列表响应，由调用方根据是否还有条目和末项名称续页。
  co_return co_await inner_->meta->list(user, meta::InodeId::root(), path, prev, limit, needStatus);
}

// 默认用户的删除操作沿用调用者指定的递归范围。
CoTryTask<Void> Client::remove(const Path &path, bool recursive) { return remove(userInfo_, path, recursive); }

// 将指定用户的删除意图交给元数据客户端。
CoTryTask<Void> Client::remove(const flat::UserInfo &user, const Path &path, bool recursive) {
  // 即使删除回复丢失也不能继续复用可能已经移除的路径快照。
  SCOPE_EXIT { inner_->statCache.invalidate(); };
  // 递归删除由元数据客户端先查明目标节点，再携带节点号发出请求。
  co_return co_await inner_->meta->remove(user, meta::InodeId::root(), path, recursive);
}

// 默认身份改名时保留源路径、目标路径及改名标志。
CoTryTask<meta::Inode> Client::rename(const Path &src, const Path &dst, uint8_t flags) {
  // 复用显式用户入口对源和目标路径执行统一失效。
  return rename(userInfo_, src, dst, flags);
}

// 在同一文件系统根下提交改名并取得结果节点。
CoTryTask<meta::Inode> Client::rename(const flat::UserInfo &user, const Path &src, const Path &dst, uint8_t flags) {
  // 同时清除源、目标及其子树的旧缓存，避免只清理一个路径。
  SCOPE_EXIT { inner_->statCache.invalidate(); };
  // 两侧均从根解析且不走回收站，旧服务未返回节点时另查目标，期间同名项可能已被替换。
  co_return co_await inner_->meta->rename(user, meta::InodeId::root(), src, meta::InodeId::root(), dst, false, flags);
}

// 复用本次启动的管理连接和身份，不额外创建客户端会话。
ClientForAdmin Client::client_for_admin() const { return {inner_}; }

// Sub-clients share the runtime's lifetime, like file handles.
std::shared_ptr<MgmtdClientForAdmin> Client::mgmtd_client() const { return {inner_, inner_->mgmtd.get()}; }

std::shared_ptr<meta::client::MetaClient> Client::meta_client() const { return {inner_, inner_->meta.get()}; }

std::shared_ptr<storage::client::StorageClient> Client::storage_client() const {
  return {inner_, inner_->storage.get()};
}

std::shared_ptr<storage::client::StorageClientImpl> Client::storage_client_impl() const {
  return std::dynamic_pointer_cast<storage::client::StorageClientImpl>(storage_client());
}

std::shared_ptr<storage::client::txn::StorageClientTxn> Client::storage_client_txn() const {
  return std::dynamic_pointer_cast<storage::client::txn::StorageClientTxn>(storage_client());
}

// 阻塞等待路由刷新尝试后返回管理客户端当前持有的快照。
std::shared_ptr<flat::RoutingInfo> ClientForAdmin::routing_info(bool force) const {
  // 将是否强制刷新传给管理端，这里没有向调用者传递刷新错误。
  folly::coro::blockingWait(inner_->mgmtd->refreshRoutingInfo(force));
  // 直接取当前原始路由，因此返回值本身不能证明本次刷新成功。
  return inner_->mgmtd->getRoutingInfo()->raw();
}

// 通过存储客户端把目标创建请求发往指定节点。
CoTryTask<Void> ClientForAdmin::create_target(flat::NodeId node_id, storage::CreateTargetReq req) {
  // 覆盖请求副本中的用户，使目标管理使用启动配置身份。
  req.userInfo = inner_->userInfo;
  // 存储层根据节点号查询地址并等待目标创建回复，路由或创建错误向上传递。
  CO_RETURN_AND_LOG_ON_ERROR(co_await inner_->storage->createTarget(node_id, req));
  // 只确认本次目标创建成功，后续链配置另行提交。
  co_return Void{};
}

// 以配置身份批量提交链与目标的对应关系。
CoTryTask<Void> ClientForAdmin::set_chains(const std::vector<flat::ChainSetting> &chains) {
  // 等待管理端校验并持久化链信息，失败则记录并返回错误。
  CO_RETURN_AND_LOG_ON_ERROR(co_await inner_->mgmtd->setChains(inner_->userInfo, chains));
  // 管理请求成功后本地仍需通过路由刷新取得更新。
  co_return Void{};
}

// 将按位置排列的链号列表和描述提交到指定链表。
CoTryTask<Void> ClientForAdmin::set_chain_table(flat::ChainTableId tableId,
                                                const std::vector<flat::ChainId> &chains,
                                                std::string_view desc /* = {} */) {
  // 管理端按内容决定复用当前版本还是保存新版本，出错时透传状态。
  CO_RETURN_AND_LOG_ON_ERROR(
      // 将借用的描述复制成字符串，并保持链号顺序以供条带索引查表。
      co_await inner_->mgmtd->setChainTable(inner_->userInfo, tableId, chains, std::string{desc}));
  // 此接口丢弃响应中的链表版本号，具体版本可从刷新后的路由读取。
  co_return Void{};
}

// 组合复制链表与纠删码链表的分组及编码参数，提交一条管理映射。
CoTryTask<Void> ClientForAdmin::add_cr_ec_mapping(flat::CrEcMappingId id,
                                                  flat::ChainTableId crChainTableId,
                                                  flat::ChainTableId ecChainTableId,
                                                  uint32_t crGroupSize,
                                                  uint32_t dataFragments,
                                                  uint32_t parityFragments) {
  // 在协程内构造完整的映射记录，供管理端检查表版本和分组数量。
  flat::CrEcMappingInfo info;
  // 映射号作为管理路由中的键，重复登记会被拒绝。
  info.crEcMappingId = id;
  // 指定提供复制链分组的源表。
  info.crChainTableId = crChainTableId;
  // 明确引用源表第一版，不随该表最新版本自动变化。
  info.crChainTableVersion = flat::ChainTableVersion(1);
  // 指定承载纠删码分片的目标表。
  info.ecChainTableId = ecChainTableId;
  // 目标表同样固定为第一版，管理端会检查该版本是否存在。
  info.ecChainTableVersion = flat::ChainTableVersion(1);
  // 每组复制链数用于核对源表和目标表能否划分成相同组数。
  info.crGroupSize = crGroupSize;
  // 固定采用基于柯西矩阵的里德所罗门编码实现。
  info.encodingArgs.encodingType = erasure_coding::EncodingType::ISA_L_RS_CAUCHY;
  // 编码字长设为八位，与分片数量分开记录。
  info.encodingArgs.wordSize = 8;
  // 数据分片数决定每个编码组承载原始数据的份数。
  info.encodingArgs.dataFragments = dataFragments;
  // 校验分片数与数据分片数共同确定目标组宽度。
  info.encodingArgs.parityFragments = parityFragments;
  // 等待管理端校验映射冲突及表结构，持久化后更新其内存路由。
  CO_RETURN_AND_LOG_ON_ERROR(co_await inner_->mgmtd->addCrEcMapping(inner_->userInfo, info));
  // 成功仅表示映射已登记，此调用不搬迁现有数据。
  co_return Void{};
}

}  // namespace hf3fs::client::fs
