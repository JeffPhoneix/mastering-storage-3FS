#include "fuse/virt/BlobDirNode.h"

#include <fcntl.h>
#include <folly/logging/xlog.h>

#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"
#include "fuse/BlobDir.h"
#include "fuse/virt/BlobDeleteNode.h"
#include "fuse/virt/BlobPutDirNode.h"
#include "fuse/virt/BlobUsrbioNode.h"
#include "fuse/virt/VirtTree.h"

namespace hf3fs::fuse {
namespace {
// 目录分派和文件操作共享挂载端的节点表与对象客户端。
FuseClients &d = AsyncFuse::getFuseClientsInstance();
}  // namespace

// the directory's materialized snapshot - the addressing input (dirId + the
// immutable layout) and the permission input (the real Acl, same source the
// meta service judges by). Content dispatch just proved the inode is a
// materialized blob dir, so a miss here is the narrow forget race or
// an internal bug; both answer kNotFound and the kernel re-lookups.
// 从真实目录号取得可独立使用的快照，同时给控制文件保留可选的节点引用。
CoTryTask<meta::Inode> blobDirInode(meta::InodeId dirId, bool routed, std::shared_ptr<RcInode> *rcinode) {
  // 用共享指针把节点的寿命延长到查表锁之外。
  std::shared_ptr<RcInode> pi;
  {
    // 共享锁保护编号到节点的映射，阻止遗忘路径在复制引用时移除表项。
    auto lock = co_await d.inodesMutex.co_scoped_lock_shared();
    // 用真实目录号查找已载入的节点，不在这里发起元数据查询。
    auto it = d.inodes.find(dirId);
    // 只在命中时取得引用，未命中留给锁外统一处理。
    if (it != d.inodes.end()) {
      // 复制所有权后即可释放表锁，后续检查无需阻塞其他节点更新。
      pi = it->second;
    }
  }
  // 遗忘与内容分派可能交错，缓存未命中时让调用者重新查找。
  if (!pi) {
    co_return makeError(MetaCode::kNotFound, "blob dir not materialized");
  }
  // 从节点的一次加载中复制布局和权限，避免拼接不同时间的字段。
  auto snapshot = pi->inode.load()->inode;
  // 外部队列可提交普通目录号，必须先确认目录类型再按对象布局寻址。
  if (!snapshot.isBlobDir()) {
    // 内容分派和控制文件路径预期命中对象目录，队列提供的编号类型不符时只返回错误。
    XLOGF_IF(DFATAL, routed, "inode {} routed to the blob dir node but is not a blob dir", dirId);
    // 未通过类型检查的编号不能用于对象索引操作。
    co_return makeError(MetaCode::kNotFound, "not a blob dir");
  }
  // a newer directory format fails every content operation (EOPNOTSUPP) instead of being
  // addressed under the wrong rules
  // 校验磁盘格式版本，避免用旧规则解释新目录的索引。
  if (auto format = blobdir::BlobDirectory::checkDirFormat(snapshot); format.hasError()) {
    XLOGF_EVERY_MS(WARN, 60000, "{}", format.error());
    // 保留格式不支持的错误，让上层能与目录缺失区分。
    CO_RETURN_ERROR(format);
  }
  // 仅需要访问用户打开表的调用者才取回节点本身。
  if (rcinode) {
    // 所有校验通过后才交出引用，失败时不会留下半初始化的输出。
    *rcinode = std::move(pi);
  }
  // 返回值拥有自己的目录副本，不依赖节点表继续持锁。
  co_return snapshot;
}

namespace {
// a committed entry's reply attrs: synthesis from the generation state plus
// the blob_dir timeout overrides (nullopt falls back to the global config)
// 为查找和列表统一合成已提交对象的属性及内核缓存期限。
VirtAttrs committedEntryAttrs(const BlobInode &inode, const BlobAttrs &cached) {
  // 使用绑定的虚拟编号和本次选定的代际属性构造文件信息。
  auto attrs = blobEntryAttrs(inode, *cached.attr);
  // 查找应答可按秒覆盖用户的名称缓存期限，带属性的目录页则由上层强制置零。
  attrs.entryTimeout = d.config->blob_dir().entry_timeout();
  // 观察结果有冲突时将属性有效期置零，促使内核下次重新查询。
  attrs.attrTimeout = cached.needsRefresh ? std::optional<double>(0) : d.config->blob_dir().attr_timeout();
  return attrs;
}
}  // namespace

// 将保留入口和真实对象名分别解析为可供后续请求分派的编号。
CoTryTask<VirtAttrs> BlobDirNode::lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) {
  // 优先匹配三个保留名，避免它们进入普通对象名校验和索引查询。
  if (name == BlobPutDirNode::kName || name == BlobDeleteNode::kName || name == BlobUsrbioNode::kName) {
    // 操作入口的身份和权限都来自真实父目录。
    auto dir = co_await blobDirInode(parent);
    // 目录失效时不向内核暴露任何操作入口。
    CO_RETURN_ON_ERROR(dir);
    // 即使已知保留名也必须有搜索父目录的权限。
    CO_RETURN_ON_ERROR(d.checkBlobAcl(dir->acl, ui, meta::AccessType::EXEC));
    // 用户态队列入口是可打开的控制文件，无需绑定操作目录。
    if (name == BlobUsrbioNode::kName) {
      // 把父目录号编码在控制文件编号中，供注册后反查。
      co_return BlobUsrbioNode::attrs(*dir);
    }
    // 删除入口有独立的操作标签和会话表。
    if (name == BlobDeleteNode::kName) {
      // 取得删除目录的查找引用，后续创建只记录删除意图。
      co_return static_cast<BlobDeleteNode *>(virtTree().blobDelete.get())->bind(*dir);
    }
    // 剩下的保留名对应原子写目录，绑定后由其接管创建。
    co_return static_cast<BlobPutDirNode *>(virtTree().blobAtomicPut.get())->bind(*dir);
  }
  // 非法名称不可能对应有效索引，直接按查无此项应答。
  if (blobdir::BlobDirectory::validateName(name).hasError()) {
    // never-valid names cannot exist
    co_return makeError(MetaCode::kNotFound, "not a valid blob name");
  }
  // 普通查找需要从父目录快照取得索引布局和访问权限。
  auto dirInode = co_await blobDirInode(parent);
  // 缓存缺失或格式不兼容时终止寻址。
  CO_RETURN_ON_ERROR(dirInode);
  // the last hop of the path walk, aligned with meta's PathResolve
  // 路径最后一跳检查搜索权限，按名查询无需列目录权限。
  CO_RETURN_ON_ERROR(d.checkBlobAcl(dirInode->acl, ui, meta::AccessType::EXEC));

  // 用目录索引布局定位名称，数据块可以采用另一份布局。
  const auto &layout = dirInode->asDirectory().layout;
  // 发起异步查询前记录修订号，返回时可识别期间发生的名称更新。
  const auto before = d.blobTable.observation();
  // 按真实目录和名称读取索引，结果区分存储失败、缺失和命中。
  auto attr = co_await d.blobDir->statBlob(ui, dirInode->id, layout, name);
  // 查询失败不应被记成一次名称缺失。
  CO_RETURN_ON_ERROR(attr);
  // 成功读取却没有索引记录时，更新已有名称的缺失状态。
  if (!attr->has_value()) {
    // 旧查询与新绑定冲突时只标记待刷新，避免覆盖并发提交。
    d.blobTable.observe(dirInode->id, name, {}, before);
    // kNotFound and nothing else: the handler never seeds a negative dentry
    // for blob content, commit-vs-lookup races stay closed
    // 返回未找到，内容分派不会为这次缺失建立负目录项缓存。
    co_return makeError(MetaCode::kNotFound, "blob not found");
  }
  // the bind carries the entry reply's kernel reference itself
  // 在表锁内合并观察结果并取得普通编号的一份查找引用，绑定同时保存后续替换所需的布局。
  auto [bound, cached] = d.blobTable.bindObserved(dirInode->id,
                                                  layout,
                                                  name,
                                                  **attr,
                                                  dirInode->acl,
                                                  before,
                                                  blobdir::BlobDirectory::putDataLayout(dirInode->asDirectory()));
  // 若并发删除使共享属性为空，绑定可借本次查到的属性应答，但将属性有效期置零。
  co_return committedEntryAttrs(*bound, cached);
}

// 一次列出已提交对象，为目录句柄构造跨页复用的名称快照。
CoTryTask<VirtEntries> BlobDirNode::list(meta::InodeId ino, const meta::UserInfo &ui) {
  // 从真实目录读取本次扫描的布局和授权依据。
  auto dirInode = co_await blobDirInode(ino);
  // 无法确认目录类型或格式时不能开始扫描。
  CO_RETURN_ON_ERROR(dirInode);
  // 枚举名称需要目录读权限，与按名查找的搜索权限分开检查。
  CO_RETURN_ON_ERROR(d.checkBlobAcl(dirInode->acl, ui, meta::AccessType::READ));

  // 列表扫描使用存放名称索引的布局。
  const auto &layout = dirInode->asDirectory().layout;
  // 同一次扫描共用起始修订号，以识别扫描期间发生的提交或删除。
  const auto before = d.blobTable.observation();
  // 对象客户端枚举索引记录，虚拟操作入口不会加入结果。
  auto blobs = co_await d.blobDir->listBlobs(ui, dirInode->id, layout);
  // 扫描失败直接上报，避免把不完整列表交给分页读取。
  CO_RETURN_ON_ERROR(blobs);

  // the snapshot holds one reference per entry (carried by the bind itself),
  // returned by its deleter when the dir handle lets go - the
  // bindings stay pinned while paged
  // 构造期间独占条目数组，完成后再交给共享快照管理。
  auto entries = std::make_unique<std::vector<VirtEntry>>();
  // 按返回对象数预留位置，每个名称对应一个分页条目。
  entries->reserve(blobs->size());
  // 提前取出新写入使用的数据布局，供列表中的对象后续打开替换。
  const auto putDataLayout = blobdir::BlobDirectory::putDataLayout(dirInode->asDirectory());
  // 逐个绑定扫描到的名称，保持返回次序与分页偏移一致。
  for (const auto &blob : *blobs) {
    // 每次绑定为快照保留一份引用，与内核稍后取得的查找引用分开。
    auto [bound, cached] =
        d.blobTable.bindObserved(dirInode->id, layout, blob.name, blob.attr(), dirInode->acl, before, putDataLayout);
    // 一并保存名称和合成属性，使普通目录读取无需逐项查询索引。
    entries->push_back(VirtEntry{blob.name, committedEntryAttrs(*bound, cached)});
  }
  // 最后一个快照持有者退出时触发自定义释放，跨页期间编号一直有效。
  co_return VirtEntries(entries.release(), [](std::vector<VirtEntry> *v) {
    // 按建立快照时的每个条目逐一归还引用。
    for (const auto &ent : *v) {
      // 只扣除快照持有的一份，已交给内核的引用等待遗忘请求归还。
      d.blobTable.release(ent.attrs.id, 1);
    }
    // 释放绑定后再销毁存放名称和属性的数组。
    delete v;
  });
}

// 为带属性的目录页按原位置补取当前绑定，允许个别名称已经消失。
CoTryTask<VirtAttrBatch> BlobDirNode::getChildrenAttrs(std::span<const meta::InodeId> inos,
                                                       const meta::UserInfo &,
                                                       bool retain) {
  // 表内一次取齐快照，要求保留时为有效项加引用，未交付的引用由批次析构归还。
  auto batch = d.blobTable.getChildrenAttrs(inos, retain);
  // 同一批应答使用相同的对象属性缓存配置。
  const auto attrTimeout = d.config->blob_dir().attr_timeout();
  // 逐项补充缓存期限，保持与输入编号一一对应。
  for (auto &attrs : batch.attrs) {
    // 空槽也保留名称在页内的位置，上层沿用快照的编号和类型，将应答的 nodeid 留为零。
    if (attrs) {
      // 仅填充未指定的期限，保留因状态冲突而显式设置的零值。
      if (!attrs->attrTimeout) attrs->attrTimeout = attrTimeout;
    }
  }
  // 移交批次及其回滚责任，只有成功发送应答才把引用交给内核。
  co_return std::move(batch);
}

// 真实对象目录上的创建请求沿用普通创建的提交策略。
CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> BlobDirNode::create(meta::InodeId parent,
                                                                                     const std::string &name,
                                                                                     mode_t mode,
                                                                                     int flags,
                                                                                     const meta::UserInfo &ui) {
  // the mode parameter is deliberately ignored: the authorization
  // boundary is the directory Acl, entry modes are synthesized
  // 对象权限由目录决定，不持久化调用者传入的文件模式。
  (void)mode;
  // 以真实父目录的缓存快照作为创建依据。
  auto dir = co_await blobDirInode(parent);
  // 在分配写会话前传播目录查找或格式错误。
  CO_RETURN_ON_ERROR(dir);
  // 普通创建默认由关闭刷新提交，仍可在写前切换为手动模式。
  co_return co_await createPut(*dir, name, flags, ui, BlobPutContext::Origin::Create);
}

// 根据创建来源和打开标志分配写会话及私有编号，暂不发布名称。
CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> BlobDirNode::createPut(const meta::Inode &dir,
                                                                                        const std::string &name,
                                                                                        int flags,
                                                                                        const meta::UserInfo &ui,
                                                                                        BlobPutContext::Origin origin) {
#ifdef FUSE_READ_ONLY
  // 只读构建没有可用的对象创建路径。
  co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
  // 即使构建支持写入，也要遵循该用户的挂载只读策略。
  if (d.userConfig.readonly(ui)) {
    co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
  }
  // 功能关闭时拒绝旧入口发来的创建请求。
  if (!d.blobDirActive()) {
    co_return makeError(MetaCode::kNotFound, "blob directory support is disabled");
  }
  // 分离访问方向，后面的截断和独占标志另行解释。
  const auto accmode = flags & O_ACCMODE;
  // 必须可写且不能追加，读写模式允许从本会话读回数据。
  if ((accmode != O_WRONLY && accmode != O_RDWR) || (flags & O_APPEND)) {
    co_return makeError(MetaCode::kNoPermission, "blob create requires write access, no append");
  }
  // 在分配代际和绑定前验证目标名可作为对象索引键。
  if (blobdir::BlobDirectory::validateName(name).hasError()) {
    // 长度按字节计，超过 255 字节报名称过长，保留前缀等其他非法名称报无权限。
    co_return name.size() > blobdir::BlobDirectory::kMaxNameLength
        ? makeError(MetaCode::kNameTooLong, "blob name too long")
        : makeError(MetaCode::kNoPermission, "invalid blob name");
  }
  // the session semantics are declared in the open flags: O_EXCL is a
  // conditional create (the index's conditional write arbitrates at commit -
  // first committer wins, the loser gets EEXIST at commit); "wb" (O_TRUNC)
  // and non-exclusive atomic puts are unconditional replacements.
  // 将打开意图保存为提交时使用的索引写入条件。
  blobdir::BlobDirectory::PutMode putMode;
  // 独占标志优先于截断和入口默认策略。
  if (flags & O_EXCL) {
    // 到提交索引时才裁决名称是否已存在，并发失败者在同步时得知冲突。
    putMode = blobdir::BlobDirectory::PutMode::kFailIfExists;
  // 普通截断和非独占原子写都声明整对象替换。
  } else if ((flags & O_TRUNC) || origin == BlobPutContext::Origin::AtomicPut) {
    // 替换允许新建或覆盖，提交时仍要按索引标签做条件写。
    putMode = blobdir::BlobDirectory::PutMode::kReplace;
  } else {
    // 普通创建未声明独占或截断时，不能推断是否允许覆盖。
    co_return makeError(MetaCode::kNoPermission, "blob create must declare O_EXCL or O_TRUNC");
  }

  // 写入前要求真实目录同时授予修改和搜索权限。
  CO_RETURN_ON_ERROR(d.checkBlobAcl(dir.acl, ui, meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC)));
  // on-demand directory liveness: a put session only starts within a
  // fresh confirmation window - the cached snapshot above proves nothing
  // about deletion, so an expired window re-stats here, front-loading a
  // deleted directory to open() instead of a minutes-later commit failure
  // 缓存快照不能证明目录仍在，确认窗口过期时先向元数据服务查询。
  CO_RETURN_ON_ERROR(co_await d.ensureBlobDirAlive(dir.id, ui));

  // 索引始终按真实目录布局定位，独立于本次数据块的放置方式。
  const auto &layout = dir.asDirectory().layout;
  // 固定打开时的提交标记配置，后续空对象续写也沿用它。
  const bool enableCommitMarker = d.config->blob_dir().enable_commit_marker();
  // 新写入选目录数据布局列表的最后一项，列表为空时沿用索引布局。
  auto putDataLayout = blobdir::BlobDirectory::putDataLayout(dir.asDirectory());
  // 创建路径不提供旧代际提示，客户端检查布局与暂存池后生成写会话。
  auto session =
      co_await d.blobDir->beginPut(ui, dir.id, layout, name, putMode, std::nullopt, enableCommitMarker, putDataLayout);
  // 会话初始化失败时尚未建立内核引用，无需回收编号。
  CO_RETURN_ON_ERROR(session);
  // 转移会话所有权，原子写来源会强制启用手动提交。
  auto ctx = std::make_unique<BlobPutContext>(std::move(*session), origin, enableCommitMarker);

  // The provisional binding is private to this session and never enters the
  // real name slot before commit. The atomic portal stays ENOENT afterwards
  // too; an existing real target remains readable throughout staging.
  // The bind carries the CREATE reply's kernel reference itself.
  // 为本次写入分配长度为零的私有编号，已有普通名称仍指向先前的对象。
  auto bound = d.blobTable.bindProvisional(dir.id, layout, name, ctx->session.putUuid(), dir.acl, putDataLayout);
  // 独立增加打开计数，即使查找引用先归还也保留句柄绑定。
  d.blobTable.openHandle(bound->vino);
  // 将新会话计入活跃数，在最终封存或放弃时扣回。
  countBlobSessions(1);

  // 用私有代际的初始属性应答，避免泄露同名旧对象的大小。
  auto attrs = blobEntryAttrs(*bound, *d.blobTable.attrs(*bound).attr);
  // 禁止内核把私有创建结果当作可重复查找的名称。
  attrs.entryTimeout = 0.0;
  // 初始零长度也立即过期，后续查询可看到发布状态变化。
  attrs.attrTimeout = 0.0;
  // 句柄接管写上下文并保留创建者身份和绑定。
  auto handle = std::make_unique<BlobVirtFileHandle>(bound, std::move(ctx), ui);
  // 返回属性与句柄，上层若发送失败会分别释放打开和查找引用。
  co_return std::make_pair(std::move(attrs), std::move(handle));
#endif
}

// 直接删除真实名称，和删除入口不同，目标缺失时向调用者报告失败。
CoTryTask<void> BlobDirNode::unlink(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) {
  // the unified content dispatch runs before the handler's readonly checks
  // (iovs unlink must stay available on readonly mounts), so blob unlink
  // enforces readonly itself
#ifdef FUSE_READ_ONLY
  (void)parent;
  (void)name;
  (void)ui;
  // 内容分派先于普通只读检查，故只读构建在节点内拒绝删除。
  co_return makeError(StatusCode::kReadOnlyMode, "read-only fuse build");
#else
  // 可写构建也必须检查调用者当前的挂载策略。
  if (d.userConfig.readonly(ui)) {
    co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
  }
  // 非法对象名按不存在返回，保留入口也不会作为对象被删除。
  if (blobdir::BlobDirectory::validateName(name).hasError()) {
    co_return makeError(MetaCode::kNotFound, "not a valid blob name");
  }
  // 取得真实父目录的索引布局和权限。
  auto dirInode = co_await blobDirInode(parent);
  // 不在父目录未知或格式不支持时尝试删除。
  CO_RETURN_ON_ERROR(dirInode);
  // 删除名称要求同时拥有父目录的写入和搜索权限。
  CO_RETURN_ON_ERROR(
      d.checkBlobAcl(dirInode->acl, ui, meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC)));

  // provisional names are unreachable by path, so this only ever
  // targets committed blobs; no notify_inval_entry either - the kernel drops
  // the dentry itself on a successful unlink reply
  // 记录删除前的缓存修订号，以便识别并发重建。
  const auto before = d.blobTable.observation();
  // 按读到的代际条件删除，标签冲突才重新读索引，最多八轮，耗尽后原样返回客户端错误。
  auto removed = co_await d.blobDir->removeBlob(ui, dirInode->id, dirInode->asDirectory().layout, name);
  // 索引操作失败时不将本地名称标记为已删除。
  CO_RETURN_ON_ERROR(removed);
  // 未返回被删代际时按目标缺失处理。
  if (!*removed) {
    // 向已有缓存报告缺失，保留与更新观察冲突时的刷新要求。
    d.blobTable.observe(dirInode->id, name, {}, before);
    // 普通删除必须报告名称缺失，不能像删除会话那样视为成功。
    co_return makeError(MetaCode::kNotFound, "blob not found");
  }
  // 仅清除与删除结果相容的缓存，成功应答后由内核移除路径目录项。
  d.blobTable.unbindName(dirInode->id, name, **removed, before);
  co_return Void{};
#endif
}

}  // namespace hf3fs::fuse
