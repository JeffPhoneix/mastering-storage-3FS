#include "fuse/BlobDir.h"

#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/utils/StatusCode.h"
#include "lib/api/fuse.h"

namespace hf3fs::fuse {

// 用删除会话创建时的目录快照合成属性，查询属性不会触发实际删除。
VirtAttrs BlobDeleteEntry::attrs() const {
  // 从虚拟属性默认值开始，删除会话没有对象数据可供读取。
  VirtAttrs attrs;
  // 返回本次删除会话的私有编号，避免同名操作共用身份。
  attrs.id = vino;
  // 文件属主和属组沿用创建时的目录身份。
  attrs.uid = dir.acl.uid.toUnderType();
  attrs.gid = dir.acl.gid.toUnderType();
  // 取目录原始权限位，分别计算属主、属组和其他用户的写权限。
  auto perm = dir.acl.perm.toUnderType();
  // Private session permissions mirror directory WRITE | EXEC at CREATE.
  // 将执行位左移到写位后取交集，仅同时可写且可搜索的类别得到写位。
  attrs.mode = S_IFREG | (perm & (perm << 1) & 0222);
  // 目录项立即过期，后续按名操作不能复用这个私有会话。
  attrs.entryTimeout = 0.0;
  // 把属性副本交给创建或查询回复，快照仍由会话持有。
  return attrs;
}

// 创建删除目标的独立快照，此时不读取也不删除对象索引。
std::shared_ptr<const BlobDeleteEntry> BlobDeleteSessionTable::bind(const meta::Inode &dir, std::string_view name) {
  // 在同一临界区分配序号并登记会话，防止并发创建复用编号。
  auto locked = state_.lock();
  // 编码删除会话标志，让遗忘请求能与删除入口目录分流。
  auto vino = meta::InodeId::blobDeleteEntry(locked->next++);
  // 复制目录与名称，原请求和父入口释放后仍能定位删除目标。
  auto entry = std::make_shared<const BlobDeleteEntry>(BlobDeleteEntry{vino, dir, std::string(name)});
  // 新绑定自带查找与打开两份引用，创建回滚可同时归还。
  locked->entries.emplace(vino, Binding{entry});
  // 让打开句柄直接共享不可变目标，无需在同步时再次查表。
  return entry;
}

// 按私有编号取得查询属性所需的快照，不改变逻辑引用数。
std::shared_ptr<const BlobDeleteEntry> BlobDeleteSessionTable::get(meta::InodeId ino) {
  // 与释放路径互斥，确保复制共享指针之前表项不会被移除。
  auto locked = state_.lock();
  // 只查本次会话的编号，不按名称匹配其他删除请求。
  auto it = locked->entries.find(ino);
  // 即使内核已遗忘目录项，打开引用仍能保留会话，两份引用都归还后才查不到。
  return it == locked->entries.end() ? nullptr : it->second.entry;
}

// 合并处理删除会话的遗忘、文件关闭及创建回滚。
void BlobDeleteSessionTable::release(meta::InodeId ino, uint64_t n) {
  // 扣减和移除共用表锁，避免关闭与遗忘同时判断自己是最后一份引用。
  auto locked = state_.lock();
  // 按内核归还的私有编号找到对应计数。
  auto it = locked->entries.find(ino);
  // 已经移除的会话无需再次扣减。
  if (it != locked->entries.end()) {
    // 直接修改绑定中的计数，与共享指针的引用数分开。
    auto &refs = it->second.refs;
    // 归还量超过余额表示引用配对异常，记录诊断并避免无符号回绕。
    if (refs < n) {
      XLOGF(DFATAL, "blob delete session release({}, {}) underflows refs {}", ino, n, refs);
      // 若诊断后继续执行，将异常余额归零以进入回收路径。
      refs = 0;
    } else {
      // 正常扣除本次归还的查找或打开引用。
      refs -= n;
    }
    // 两类引用全部归还后才停止按编号查询。
    if (refs == 0) {
      // 移除表的所有权，已取得快照的请求仍能完成。
      locked->entries.erase(it);
    }
  }
}

// 重复查找只给已有入口增加引用，传入的目录即使权限有变也须经 updateAcl 才能替换快照。
std::shared_ptr<const meta::Inode> BlobPortalTable::bind(const meta::Inode &dir) {
  // 表锁覆盖首次创建和引用递增，避免与最后一次释放交错。
  auto locked = dirs_.lock();
  // 按本入口标签和真实目录号定位或插入空表项。
  auto &entry = (*locked)[vino(dir.id)];
  // 仅首次绑定采纳传入副本，防止旧查找覆盖元数据服务已更新的权限。
  if (!entry.inode) {
    // 独立持有真实目录，使普通 inode 缓存回收后入口仍有寻址信息。
    entry.inode = std::make_shared<const meta::Inode>(dir);
  }
  // 每次成功查找都增加一份待遗忘的引用。
  ++entry.refs;
  // 回复使用表中实际保留的权限快照。
  return entry.inode;
}

// 按虚拟目录号取快照，打开目录时还可延长表项寿命。
std::shared_ptr<const meta::Inode> BlobPortalTable::get(meta::InodeId ino, bool retain) {
  // 在同一把锁下完成存在性检查和可选的引用递增。
  auto locked = dirs_.lock();
  // 直接按入口编号查询，不从已经失效的编号重建目录。
  auto it = locked->find(ino);
  // 最后一份引用可能已在目录存活检查期间归还。
  if (it == locked->end()) {
    // 让入口节点将缺失的绑定报告为目录已遗忘。
    return nullptr;
  }
  // 仅打开目录的路径需要跨请求保留额外引用。
  if (retain) {
    // 增加将由关闭目录操作归还的计数。
    ++it->second.refs;
  }
  // 普通查询只复制共享指针，权限替换不会改动这份旧快照。
  return it->second.inode;
}

// 归还虚拟入口的查找或目录打开引用。
void BlobPortalTable::release(meta::InodeId ino, uint64_t n) {
  // 锁住入口表，使并发打开不能在归零和移除之间插入引用。
  auto locked = dirs_.lock();
  // 使用原虚拟编号匹配入口及真实目录。
  auto it = locked->find(ino);
  // 已经回收的入口不再参与计数。
  if (it != locked->end()) {
    // 查找与目录打开共同维持这一个余额。
    auto &refs = it->second.refs;
    // 归还过多时报告配对异常，防止计数下溢后入口长期驻留。
    if (refs < n) {
      XLOGF(DFATAL, "blob portal release({}, {}) underflows refs {}", ino, n, refs);
      // 若诊断后仍继续执行，将余额限制为零。
      refs = 0;
    } else {
      // 按本次遗忘数量或单次关闭扣减引用。
      refs -= n;
    }
    // 查找和打开均不再持有入口时才回收。
    if (refs == 0) {
      // 表外仍在使用的共享快照不受移除影响。
      locked->erase(it);
    }
  }
}

// 在元数据回复到达时按请求起点更新入口权限，并告诉调用方是否需要通知内核。
bool BlobPortalTable::updateAcl(const meta::Inode &dir, SteadyTime requestedAt) {
  // 比较时间和替换快照必须与其他回复及入口释放互斥。
  auto locked = dirs_.lock();
  // 用真实目录号重建本表的入口编号，避免更新其他类型的入口。
  auto it = locked->find(vino(dir.id));
  // 忽略已回收的入口和比已接受请求更早发起的迟到回复。
  if (it == locked->end() || it->second.aclUpdatedAt > requestedAt) {
    // 未替换快照时无需使内核入口属性失效。
    return false;
  }
  // 即使权限相同也推进时间，阻止更旧的不同权限随后覆盖。
  it->second.aclUpdatedAt = requestedAt;
  // 权限相同就保留整个旧副本，单独变化的数据布局也不会在这里刷新。
  if (it->second.inode->acl == dir.acl) {
    // 只更新时间的回复不触发入口属性失效。
    return false;
  }
  // 换入完整目录副本，已持有旧指针的请求继续读取原快照。
  it->second.inode = std::make_shared<const meta::Inode>(dir);
  // 由调用者在表锁释放后通知内核刷新对应入口。
  return true;
}

// 处理写句柄的提交模式控制命令，限定可更改的会话阶段。
CoTryTask<void> BlobPutContext::setCommitMode(uint32_t mode) {
  // 使用公开控制接口定义的模式值解释调用方传入的整数。
  using lib::fuse::BlobCommitMode;
  // 仅自动和手动两种编码有效，无效值在等待会话锁前拒绝。
  if (mode != static_cast<uint32_t>(BlobCommitMode::Auto) && mode != static_cast<uint32_t>(BlobCommitMode::Manual)) {
    // 将未知模式报告为参数错误，不改动已有提交策略。
    co_return makeError(StatusCode::kInvalidArg, "invalid blob commit mode");
  }
  // 与首写认领和同步收尾互斥，避免检查通过后会话已开始写入。
  auto lock = co_await mtx.co_scoped_lock();
  // 原子写入口只能显式提交，不能让普通关闭发布对象。
  if (origin == Origin::AtomicPut && mode == static_cast<uint32_t>(BlobCommitMode::Auto)) {
    // 拒绝降低原子写的提交要求，调用者仍可显式同步。
    co_return makeError(MetaCode::kNoPermission, "atomic put requires explicit fsync/fdatasync");
  }
  // 已有写者、正在收尾或已有终态时冻结策略，仅空代发布尚可续写。
  if (owner.has_value() || finalizing || sealed()) {
    // 返回权限错误，保留首写或收尾时已经选定的策略。
    co_return makeError(MetaCode::kNoPermission, "blob commit mode must be selected before writing or syncing");
  }
  // 手动模式让所有者的关闭放弃已写数据，自动模式允许关闭提交。
  manualCommit = mode == static_cast<uint32_t>(BlobCommitMode::Manual);
  // 模式选择成功只更新本地状态，不发起对象写入。
  co_return Void{};
}

// 下文用同一属性类型比较索引版本、长度和修改时间。
using BlobAttr = blobdir::BlobDirectory::BlobAttr;

namespace {
// Legacy indexes report replica-local times. Pin their first nonzero observation for the
// complete version, including racing replies. A time stored in the index always wins.
// 为同一完整版本选择稳定的修改时间，减少旧索引从不同副本读出时的时间跳变。
void resolveMtime(BlobNameEntry::AttrCache &cache, BlobAttr &attr) {
  // 版本包含写入标识与序号，同一代的不同修订不能共用回退时间。
  const auto version = attr.version();
  // 来值没有持久化时间且同版本缓存已有非零时间时，优先沿用缓存。
  if (!attr.hasPersistedMtime && cache.attr && cache.attr->version() == version && cache.attr->timestamp != UtcTime{}) {
    // 将稳定时间复制到本次回复，避免直接暴露另一副本的时间。
    attr.timestamp = cache.attr->timestamp;
    // 连同来源一起复制，保留缓存中已持久化时间的身份。
    attr.hasPersistedMtime = cache.attr->hasPersistedMtime;
    // 已取得可用时间，无需用这次回退值改写观测记录。
    return;
  }
  // 索引自带时间、版本变化或此前尚无有效时间时重新记录观测。
  if (attr.hasPersistedMtime || cache.observedVersion != version || cache.observedTimestamp == UtcTime{}) {
    // 将时间的适用范围限定到此次完整版本。
    cache.observedVersion = version;
    // 记住当前时间，零值仍允许下一次同版本观测补全。
    cache.observedTimestamp = attr.timestamp;
    // 同步记录时间是否由索引明确给出。
    cache.observedPersistedMtime = attr.hasPersistedMtime;
  }
  // 用选定的时间覆盖本次副本，即使它只用于冲突回复。
  attr.timestamp = cache.observedTimestamp;
  // 返回与选定时间一致的来源标记。
  attr.hasPersistedMtime = cache.observedPersistedMtime;
}

// bindings alive, sampled at every bind/unbind (callers hold the table lock);
// resetWhenCollect=false: gauges hold their value between mutations
// 每次绑定数量变化时记录当前虚拟编号总数，重复引用不单独计数。
void recordBindings(size_t n) {
  // 采集后保留上次值，使没有增删的周期仍显示当前规模。
  static monitor::ValueRecorder blobBindings("fuse.blob.bindings", std::nullopt, /*resetWhenCollect=*/false);
  // 调用方在表锁内传入变更后的编号表大小。
  blobBindings.set(n);
}

}  // namespace

// 统一换算为自开机以来的时长，供跨休眠的过期比较使用。
std::chrono::nanoseconds boottimeNow() { return BootClock::now().time_since_epoch(); }

// 按写句柄的创建与封口事件维护未结束会话数。
void countBlobSessions(int64_t delta) {
  // 采集不清零，使跨采集周期的会话继续计入。
  static monitor::CountRecorder sessions("fuse.blob.sessions", std::nullopt, /*resetWhenCollect=*/false);
  // 累加正负变化量，统计口径独立于虚拟编号是否仍在表中。
  sessions.addSample(delta);
}

// 短暂取得表锁读取当前修订号，外部查询期间允许其他线程更新缓存。
uint64_t BlobDirTable::observation() { return state_.lock()->revision; }

// 持表锁复用同名条目，同时刷新下次权限检查和新写入所需的目录信息。
std::shared_ptr<BlobNameEntry> BlobDirTable::nameLocked(State &s,
                                                        meta::InodeId dir,
                                                        const meta::Layout &layout,
                                                        std::string_view name,
                                                        const meta::Acl &acl,
                                                        const std::optional<meta::Layout> &putDataLayout) {
  // 用真实目录号和名称字节定位共享条目，不按写入代次分表。
  auto &entry = s.names[Key{dir, std::string(name)}];
  // 首次出现时固定索引布局，后续绑定沿用已有版本登记表。
  if (!entry) entry = std::make_shared<BlobNameEntry>(dir, layout, std::string(name), acl);
  // 在表锁内短暂取得权限锁，供锁外合成属性的读者取得完整副本。
  *entry->dirAcl.lock() = acl;
  // 再单独更新新写布局，已经发布的对象仍依其自身索引寻址。
  *entry->putDataLayout.lock() = putDataLayout;
  // 返回共享所有权，普通和私有绑定可同时引用这一名称。
  return entry;
}

// 持锁提取回复所需的值，避免锁外再读取可变发布状态。
BlobAttrs BlobDirTable::attrsLocked(const BlobInode &inode) {
  // 普通编号反映当前名称，允许返回缺失或待刷新状态。
  if (inode.publication_ == Publication::Normal) {
    // 从共享名称条目读取同一时刻的缓存。
    const auto &cache = inode.entry->cache;
    // 属性与刷新标志一并复制，供调用者决定内核缓存期限。
    return {cache.attr, inode.publication_, cache.needsRefresh};
  }
  // A private fd describes only its own write session, including after unlink.
  // 私有编号被撤销后不再提供属性，其他状态只返回会话自己的快照。
  return {inode.publication_ == Publication::Revoked ? std::nullopt : std::make_optional(inode.privateAttr_),
          inode.publication_,
          false};
}

// 将需要刷新的虚拟编号交给挂载实例的内核失效回调。
void BlobDirTable::notify(std::optional<meta::InodeId> ino) const {
  // Keep notifications during LOOKUP/GETATTR too: Linux can accept an older
  // reply first and then discard a newer reply, including its timeout=0.
  // Invalidation prevents that older reply from leaving a valid cached attr.
  // 仅当安装了回调且存在目标编号时发出通知，调用方已释放表锁。
  if (notify_ && ino) notify_(*ino);
}

// 持表锁合并异步返回的索引观测，冲突时保留较新的本地状态并要求复查。
std::optional<meta::InodeId> BlobDirTable::observeLocked(State &s,
                                                         BlobNameEntry &entry,
                                                         const std::optional<BlobAttr> &attr,
                                                         uint64_t observedAt) {
  // 所有同名普通读者共用这份属性和修订号。
  auto &cache = entry.cache;
  // 两边都有属性时比较完整版本，否则只有两边都缺失才算相同。
  const bool same =
      attr && cache.attr ? cache.attr->version() == attr->version() : attr.has_value() == cache.attr.has_value();
  // 本名称在请求发出后发生过更新，不能直接采用迟到的存在性或版本。
  if (cache.revision > observedAt) {
    // 同版本允许补入持久化时间或填补零时间，不借此确认缓存已刷新。
    if (same && attr && (attr->hasPersistedMtime || cache.attr->timestamp == UtcTime{})) {
      // 在副本上选择时间，避免覆盖本地已保留的其他字段。
      auto observed = *attr;
      // 按同版本时间优先级消解不同副本的观测差异。
      resolveMtime(cache, observed);
      // 记录对外可见时间是否改变，单独改变来源标记无需通知。
      const bool timeChanged = cache.attr->timestamp != observed.timestamp;
      // 只更新共享属性的时间及其来源，保留版本和刷新状态。
      cache.attr->timestamp = observed.timestamp;
      cache.attr->hasPersistedMtime = observed.hasPersistedMtime;
      // 时间改变时请求刷新已有普通编号的内核属性。
      if (timeChanged) return entry.normalVino;
    }
    // 相同结果不能解除较新的失效标志，也无需再通知一次。
    if (same) return {};  // an old query cannot acknowledge a newer invalidation
    // 迟到的版本或存在性与缓存冲突，下一次使用前需要重新确认。
    cache.needsRefresh = true;
    // 递增表修订号并标记本名称，防止更早的查询清除此失效状态。
    cache.revision = ++s.revision;
    // 如果已有普通编号，通知内核丢弃可能过时的属性。
    return entry.normalVino;
  }
  // 无更新冲突时复制本次观测，空值代表确认名称缺失。
  auto updated = attr;
  // 只有存在的对象才需要统一修改时间。
  if (updated) resolveMtime(cache, *updated);
  // 版本或时间改变以及结束待刷新状态都可能改变内核可缓存的回复。
  const bool changed = !same || cache.needsRefresh || (updated && cache.attr->timestamp != updated->timestamp);
  // 用已消解时间的观测替换共享属性，缺失时清空旧值。
  cache.attr = std::move(updated);
  // 绑定当前版本的共享失效状态，名称缺失时放下旧版本引用。
  cache.version = attr ? entry.versions->get(attr->version()) : nullptr;
  // 本次无冲突的观测已经满足刷新要求。
  cache.needsRefresh = false;
  // 即使属性相同也登记新修订，使更早发起的请求可识别这次确认。
  cache.revision = ++s.revision;
  // 仅在需要刷新内核时交出普通编号，私有编号有独立属性。
  return changed ? entry.normalVino : std::nullopt;
}

// 为查找或列目录的成功结果取得普通编号，并在同一锁内生成回复快照。
std::pair<std::shared_ptr<BlobInode>, BlobAttrs> BlobDirTable::bindObserved(
    meta::InodeId dir,
    const meta::Layout &layout,
    std::string_view name,
    const BlobAttr &attr,
    const meta::Acl &dirAcl,
    uint64_t observedAt,
    const std::optional<meta::Layout> &putDataLayout) {
  // 暂存需要通知的既有普通编号，新绑定尚无旧内核属性。
  std::optional<meta::InodeId> changed;
  // 先构造退出守卫，利用逆序析构确保回调运行时表锁已释放。
  auto notification = folly::makeGuard([&] { notify(changed); });  // lock is released first
  // 合并观测、登记引用和生成回复共用临界区，避免中途解绑。
  auto locked = state_.lock();
  // 复用名称条目并带入本次目录权限与新写布局。
  auto entry = nameLocked(*locked, dir, layout, name, dirAcl, putDataLayout);
  // 按外部查询前记录的修订号判断能否更新共享属性。
  changed = observeLocked(*locked, *entry, attr, observedAt);
  // 准备把已有或新分配的绑定交给本次回复。
  std::shared_ptr<BlobInode> inode;
  // 同名普通编号仍存活时即使对象换代也沿用其内核身份。
  if (entry->normalVino) {
    // 在表锁内沿名称反向索引取得对应绑定。
    inode = locked->byVino.at(*entry->normalVino);
    // 为这次成功绑定再登记一份待归还的查找引用。
    ++inode->refs_;
  } else {
    // 首次普通绑定分配新编号，构造时已含一份查找引用。
    inode = std::make_shared<BlobInode>(mintVino(), entry);
    // 建立从名称到普通编号的反向关联，供后续查找和失效通知复用。
    entry->normalVino = inode->vino;
    // 仅新增编号才增加绑定数，重复查找只增加引用。
    ++entry->bindingCount;
    // 将绑定登记到按编号访问的索引，供后续打开和遗忘定位。
    locked->byVino.emplace(inode->vino, inode);
    // 记录新增普通编号后的表规模。
    recordBindings(locked->byVino.size());
  }
  // 在本次引用仍受表锁保护时复制属性和刷新标志。
  auto attrs = attrsLocked(*inode);
  // A conflicting negative observation must not hide this successful lookup/list.
  // Preserve the shared cache; needsRefresh makes the reply expire immediately.
  // 冲突时优先用缓存中仍有的属性，只有缓存记为缺失时才借本次成功观测回答查找。
  if (!attrs.attr && attrs.needsRefresh) {
    // 仅给回复副本补回本次查到的属性，保持共享缓存的冲突状态。
    attrs.attr = attr;
    // 即时过期的回复也要遵守同版本时间选择规则。
    resolveMtime(entry->cache, *attrs.attr);
  }
  // 一起返回绑定与属性，退出时先解锁再执行失效通知。
  return {std::move(inode), std::move(attrs)};
}

// 对已绑定名称合并独立查询的结果，不因一次查询额外分配内核编号。
void BlobDirTable::observe(meta::InodeId dir,
                           std::string_view name,
                           const std::optional<BlobAttr> &attr,
                           uint64_t observedAt) {
  // 保存合并后可能需要刷新的普通编号。
  std::optional<meta::InodeId> changed;
  // 把通知延后到表锁析构之后，避免在更新临界区内调用外部代码。
  auto notification = folly::makeGuard([&] { notify(changed); });
  // 锁内查找并合并，防止名称在两步之间被最后一个绑定移除。
  auto locked = state_.lock();
  // 按目录和名称定位此次查询对应的共享缓存。
  auto it = locked->names.find(Key{dir, std::string(name)});
  // 只更新仍有持有者的名称，缺失观测也要参与修订冲突判断。
  if (it != locked->names.end()) changed = observeLocked(*locked, *it->second, attr, observedAt);
}

// 为创建中的写会话分配私有编号，在提交前隔离普通名称的可见属性。
std::shared_ptr<BlobInode> BlobDirTable::bindProvisional(meta::InodeId dir,
                                                         const meta::Layout &layout,
                                                         std::string_view name,
                                                         const Uuid &putUuid,
                                                         const meta::Acl &dirAcl,
                                                         const std::optional<meta::Layout> &putDataLayout) {
  // 持表锁同时登记名称引用与私有编号。
  auto locked = state_.lock();
  // 与普通绑定共享寻址和权限信息，不改写其索引观测。
  auto entry = nameLocked(*locked, dir, layout, name, dirAcl, putDataLayout);
  // 用本次写入标识和零长度初始化待发布快照，不占用普通编号。
  auto inode = std::make_shared<BlobInode>(mintVino(), entry, Publication::Pending, BlobAttr{0, putUuid, {}, {}});
  // 私有编号也延长共享名称条目的寿命。
  ++entry->bindingCount;
  // 仅登记按编号的索引，普通查找不能借此发现未发布对象。
  locked->byVino.emplace(inode->vino, inode);
  // 绑定总数包含仍在写入的私有编号。
  recordBindings(locked->byVino.size());
  // 把新绑定交给创建路径，由句柄继续持有。
  return inode;
}

// 根据内核传回的虚拟编号借用绑定，不新增查找计数。
std::shared_ptr<BlobInode> BlobDirTable::get(meta::InodeId vino) {
  // 锁住编号表，避免最后一次释放与共享指针复制交错。
  auto locked = state_.lock();
  // 在普通和私有绑定共用的编号索引中定位目标。
  auto it = locked->byVino.find(vino);
  // 未绑定返回空指针，命中时共享所有权可跨越锁的释放。
  return it == locked->byVino.end() ? nullptr : it->second;
}

// 为单个属性请求取快照，必要时用刚完成的查询回答冲突。
BlobAttrs BlobDirTable::attrs(const BlobInode &inode, const std::optional<BlobAttr> &observed) {
  // 读取发布状态和选择回退时间都在表锁内完成。
  auto locked = state_.lock();
  // 先按普通或私有身份选择默认属性。
  auto attrs = attrsLocked(inode);
  // 单项属性查询遇到冲突时，即使普通缓存仍有旧值，也优先用调用方刚查到的属性回复。
  if (attrs.publication == Publication::Normal && attrs.needsRefresh && observed) {
    // 替换回复副本，不把冲突观测直接写进共享属性。
    attrs.attr = observed;
    // 为这次临时属性选择稳定时间，继续保留待刷新标志。
    resolveMtime(inode.entry->cache, *attrs.attr);
  }
  // 调用者拿到值副本后可在表锁外组装内核回复。
  return attrs;
}

// 为读会话提供首次选版提示，是否需要重新查索引由读路径判断。
blobdir::BlobDirectory::ReadHint BlobDirTable::readHint(const BlobNameEntry &entry) {
  // 用表锁避免读到不同修订的属性和刷新标志。
  auto locked = state_.lock();
  // 返回属性副本与可信程度，不在这里固定读会话的版本。
  return {entry.cache.attr, entry.cache.needsRefresh};
}

// 批量取得目录子项属性，按输入下标保留空位及可移交的查找引用。
VirtAttrBatch BlobDirTable::getChildrenAttrs(std::span<const meta::InodeId> vinos, bool retain) {
  // 批对象保存回滚函数，移交内核时会解除该函数，否则析构时归还引用。
  VirtAttrBatch batch(vinos.size(), [this, retain](auto attrs) {
    // 未请求保留引用的批次不需要回滚。
    if (!retain) return;
    // 按回复槽逐项归还，即使编号重复也与逐项增加的引用配对。
    for (const auto &attr : attrs)
      // 跳过空槽，每个有效槽只归还一份查找引用。
      if (attr) release(attr->id, 1);
  });
  // 预留与输入等长的快照数组，在锁外仍持有对应绑定。
  std::vector<std::pair<std::shared_ptr<BlobInode>, BlobAttrs>> snapshots(vinos.size());
  {
    // 一次取得表锁，批内选取属性和增加引用期间不会被并发解绑。
    auto locked = state_.lock();
    // 逐个输入编号收集快照，未命中的下标保留为空。
    for (size_t i = 0; i < vinos.size(); ++i) {
      // 从编号表读取当前仍有效的绑定。
      auto it = locked->byVino.find(vinos[i]);
      // 已被回收的编号不再产生属性或引用。
      if (it == locked->byVino.end()) continue;
      // 复制共享指针，锁外组装属性时仍可访问名称条目。
      auto inode = it->second;
      // 只接收普通编号且缓存有值的项，待刷新项也可占槽，稍后将其属性有效期置零。
      if (inode->publication_ != Publication::Normal || !inode->entry->cache.attr) continue;
      // 先登记可供回滚定位的编号，再增加对应引用。
      batch.attrs[i].emplace().id = vinos[i];
      // 需要把引用交给内核时才为此槽增加一份计数。
      if (retain) ++inode->refs_;
      // 同时保存绑定和属性副本，离开表锁后不再读取可变缓存。
      snapshots[i] = {inode, attrsLocked(*inode)};
    }
  }
  // 逐槽在表锁外合成虚拟属性，缩短批量查询占用表锁的时间。
  for (size_t i = 0; i < snapshots.size(); ++i) {
    // 取出同一位置保存的绑定和内容快照。
    const auto &[inode, attrs] = snapshots[i];
    // 空槽保持缺失，避免对已过滤的编号合成属性。
    if (!inode) continue;
    // 结合目录权限和版本属性生成内核文件信息。
    batch.attrs[i] = blobEntryAttrs(*inode, *attrs.attr);
    // 冲突属性可用于本次回复，但将缓存期限设为零以便立即复查。
    if (attrs.needsRefresh) batch.attrs[i]->attrTimeout = 0;
  }
  // 连同尚未移交的引用回滚责任一起返回批对象。
  return batch;
}

// 归还内核查找引用或回滚未发出的回复，打开计数另行维护。
void BlobDirTable::release(meta::InodeId vino, uint64_t n) {
  // 在同一临界区扣减引用并判断是否可解绑。
  auto locked = state_.lock();
  // 按归还的虚拟编号查找实际计数所在的绑定。
  auto it = locked->byVino.find(vino);
  // 找不到绑定说明引用归还与登记不匹配。
  if (it == locked->byVino.end()) {
    XLOGF(DFATAL, "blob release({}, {}) on an unbound vino", vino, n);
    // 记录异常后停止，不能凭一次归还请求重建绑定。
    return;
  }
  // 直接更新编号表中的计数，供并发关闭路径在同一锁下检查。
  auto &binding = *it->second;
  // 归还量超出余额时报告异常，避免无符号下溢。
  if (binding.refs_ < n) {
    XLOGF(DFATAL, "blob release({}, {}) underflows refs {}", vino, n, binding.refs_);
    // 若继续执行则将剩余查找引用置零，仍保留打开计数。
    binding.refs_ = 0;
  } else {
    // 正常按本次遗忘或回滚数量扣除引用。
    binding.refs_ -= n;
  }
  // 两类计数同时为零才移除绑定，允许内核先遗忘仍被打开的文件。
  if (!binding.refs_ && !binding.openHandles_) unbindLocked(*locked, it);
}

// 为已绑定的对象登记一次文件打开，使其不依赖查找引用存活。
void BlobDirTable::openHandle(meta::InodeId vino) {
  // 让打开计数递增与遗忘路径的最后一次解绑互斥。
  auto locked = state_.lock();
  // 通过虚拟编号定位需要延长寿命的绑定。
  auto it = locked->byVino.find(vino);
  // 打开必须依赖已有绑定，编号缺失时报告调用次序异常。
  if (it == locked->byVino.end()) {
    XLOGF(DFATAL, "blob openHandle({}) on an unbound vino", vino);
    // 没有绑定可供计数，退出且不创建替代编号。
    return;
  }
  // 每个新打开的句柄单独记账，不改变内核查找计数。
  ++it->second->openHandles_;
}

// 文件释放时归还打开计数，并检查早先的遗忘是否已清空查找引用。
void BlobDirTable::closeHandle(meta::InodeId vino) {
  // 与打开和遗忘共用表锁，最后一个离开的路径负责解绑。
  auto locked = state_.lock();
  // 查找关闭操作所属的虚拟绑定。
  auto it = locked->byVino.find(vino);
  // 已解绑时没有可继续归还的打开计数。
  if (it == locked->byVino.end()) return;
  // 取得原绑定以同时检查打开和查找余额。
  auto &binding = *it->second;
  // 打开计数已为零说明关闭没有配对的打开。
  if (!binding.openHandles_) {
    XLOGF(DFATAL, "blob closeHandle({}) underflows", vino);
    // 异常时不再递减，防止计数回绕。
    return;
  }
  // 先归还本次打开，再在没有其余句柄和查找引用时拆除绑定。
  if (!--binding.openHandles_ && !binding.refs_) unbindLocked(*locked, it);
}

// 写入放弃时撤销尚未发布的私有属性，保留已经发布的空代。
void BlobDirTable::revokePrivate(const BlobInode &inode) {
  // 在表锁内判断当前发布状态，避免覆盖已完成的发布。
  auto locked = state_.lock();
  // 按会话自身的编号定位绑定，避免影响同名的其他写者。
  auto it = locked->byVino.find(inode.vino);
  // 只有仍在表中的待发布绑定允许撤销。
  if (it != locked->byVino.end() && it->second->publication_ == Publication::Pending)
    // 此后私有属性查询返回缺失，引用仍按正常关闭和遗忘回收。
    it->second->publication_ = Publication::Revoked;
}

// 将条件删除成功的结果应用到名称缓存，不直接释放仍被持有的编号。
void BlobDirTable::unbindName(meta::InodeId dir,
                              std::string_view name,
                              const Uuid &removedGeneration,
                              uint64_t observedAt) {
  // 记录删除影响的普通编号，供锁外失效通知使用。
  std::optional<meta::InodeId> changed;
  // 即使提前返回也在解锁后检查是否需要通知。
  auto notification = folly::makeGuard([&] { notify(changed); });
  // 在同一表锁内比较已删代次并写入缺失观测。
  auto locked = state_.lock();
  // 通过真实目录和名称查找删除请求对应的本地状态。
  auto it = locked->names.find(Key{dir, std::string(name)});
  // 没有绑定时无需为已删名称创建负缓存。
  if (it == locked->names.end()) return;
  // 读取该名称最新的本地修订和版本。
  auto &entry = *it->second;
  // 删除只返回 UUID，按序号零比较，删除期间缓存若已记下同一 UUID 的带序号修订也要保留。
  if (entry.cache.revision > observedAt && entry.cache.attr &&
      entry.cache.attr->version() != blobdir::BlobVersion{removedGeneration}) {
    // 保留并发更新的属性，不为这次迟到的删除发通知。
    return;
  }
  // 用当前表修订号合并缺失，让并发读回的被删版本直接清空，避免被当作冲突而只标记待刷新。
  changed = observeLocked(*locked, entry, {}, locked->revision);
}

// 将已发布代次合并到普通名称，并单独更新私有写句柄的可见属性。
void BlobDirTable::commitPublished(const BlobInode &inode, BlobAttr attr, uint64_t startedAt) {
  // 普通编号与私有写者可能同时需要刷新，分别保存通知目标。
  std::optional<meta::InodeId> changed, writer;
  // 退出时先释放后构造的表锁，再依次调用内核失效回调。
  auto notification = folly::makeGuard([&] {
    // 请求刷新受共享名称变化影响的普通编号。
    notify(changed);
    // 私有写者的属性独立变化，即使普通缓存有冲突也要通知。
    notify(writer);
  });
  // 共享缓存和写者状态在同一临界区完成更新。
  auto locked = state_.lock();
  // 以提交句柄的虚拟编号定位其名称条目。
  auto it = locked->byVino.find(inode.vino);
  // 绑定已回收时跳过本地更新，不重建已释放的句柄身份。
  if (it == locked->byVino.end()) return;
  // 直接修改当前绑定，普通与私有写者共用后续名称合并步骤。
  auto &binding = *it->second;
  // 提交未给出时间时用当前 UTC 时间补足回复所需的修改时间。
  if (attr.timestamp == UtcTime{}) attr.timestamp = UtcClock::now();
  // 先统一该版本的时间，使私有属性与共享缓存使用相同选择规则。
  resolveMtime(binding.entry->cache, attr);
  // 用提交前的修订识别并发变更，避免覆盖后来观测到的版本。
  changed = observeLocked(*locked, *binding.entry, attr, startedAt);
  // 普通替换只更新共享缓存，私有编号还要记录自身提交结果。
  if (binding.publication_ != Publication::Normal) {
    // 让待发布或曾发布空代的私有编号进入已发布状态。
    binding.publication_ = Publication::Published;
    // 保存本次提交的属性，即使名称后来被删除也能描述此次写入。
    binding.privateAttr_ = attr;
    // 把私有编号加入锁外刷新目标，清除内核先前的零长度等属性。
    writer = inode.vino;
  }
}

// 并发写入取代本次提交时，只撤销待发布身份并标记可能过时的旧缓存。
void BlobDirTable::commitSuperseded(const BlobInode &inode, const Uuid &observedBefore) {
  // 仅在缓存仍指向竞争前的版本时才需要通知普通编号。
  std::optional<meta::InodeId> changed;
  // 将失效回调推迟到表锁释放后，包括命中提前返回的路径。
  auto notification = folly::makeGuard([&] { notify(changed); });
  // 串行检查写者发布状态和共享名称当前所指的版本。
  auto locked = state_.lock();
  // 从写者编号找到本次竞争涉及的共享缓存。
  auto it = locked->byVino.find(inode.vino);
  // 绑定已消失时无需再调整本地状态。
  if (it == locked->byVino.end()) return;
  // 私有发布状态和普通缓存分开处理，不能用竞争结果推算新属性。
  auto &binding = *it->second;
  // 尚未发布的私有编号失去可见属性，先前已发布的空代不撤销。
  if (binding.publication_ == Publication::Pending) binding.publication_ = Publication::Revoked;
  // 仅检查该名称本地仍保留的索引属性。
  auto &cache = binding.entry->cache;
  // 只有缓存仍等于首次冲突所见的 UUID 且序号为零时才标记待刷新。
  if (!cache.attr || cache.attr->version() != blobdir::BlobVersion{observedBefore}) return;
  // 旧版本已不足以代表当前名称，下次使用需重新查询。
  cache.needsRefresh = true;
  // 推进修订号，防止早先发出的查询把本次失效清掉。
  cache.revision = ++locked->revision;
  // 只让共享名称对应的普通编号失效。
  changed = binding.entry->normalVino;
}

// 调用方持表锁并确认两类计数归零后，一起拆除编号和名称索引。
void BlobDirTable::unbindLocked(State &s, std::unordered_map<meta::InodeId, std::shared_ptr<BlobInode>>::iterator it) {
  // 先保留名称条目的共享引用，删除编号后仍需访问其键和计数。
  auto entry = it->second->entry;
  // 仅移除普通编号时清空反向关联，私有解绑不影响普通查找。
  if (entry->normalVino == it->first) entry->normalVino.reset();
  // 先从按编号查询的表中移除本次绑定。
  s.byVino.erase(it);
  // 最后一个普通或私有编号离开时才释放名称表对缓存的持有。
  if (--entry->bindingCount == 0) s.names.erase(Key{entry->dirId, entry->name});
  // 记录解绑后的实际编号数量。
  recordBindings(s.byVino.size());
}

// 供写入提交等路径判断是否可以复用近期目录存活确认。
bool BlobDirTable::dirFresh(meta::InodeId dir, std::chrono::nanoseconds maxAge) {
  // 非正有效期禁用缓存复用，调用方每次都要重新查询。
  if (maxAge <= std::chrono::nanoseconds::zero()) {
    // 返回未命中并不表示目录已被删除。
    return false;
  }
  // 单独锁住有界存活缓存，查询和淘汰不占用名称表锁。
  auto locked = liveDirs_.lock();
  // 按真实目录号查找最近接受的请求起点。
  auto it = locked->find(dir);
  // 未确认或已被容量淘汰的目录都要重新验证。
  if (it == locked->end()) {
    // 让上层在释放缓存锁后发起元数据查询。
    return false;
  }
  // 从请求发起时计入查询耗时与休眠时长，刚好等于上限仍可复用。
  if (boottimeNow() - it->second > maxAge) {
    // 移除超期记录，避免后续查找继续命中旧时间。
    locked->erase(it);
    // 过期只要求重新确认，不直接判定目录死亡。
    return false;
  }
  // 有效窗口内可跳过本次按编号查询，权限仍由调用路径检查。
  return true;
}

// 根据元数据回复确认目录类型和链接状态，用请求起点计算可复用窗口。
bool BlobDirTable::confirmDir(const meta::Inode &inode, std::chrono::nanoseconds requestedAt) {
  // Meta stat-by-id may successfully return an already deleted inode.
  // 类型已变或链接数归零时，即使按编号查询成功也不能继续发布。
  if (!inode.isBlobDir() || inode.nlink == 0) {
    // 清除此前的有效记录，使后续请求不能沿用旧确认。
    invalidateDir(inode.id);
    // 调用方据此报告目录已删除或已不再是对象目录。
    return false;
  }
  // 比较和更新请求时间在同一缓存锁内完成。
  auto locked = liveDirs_.lock();
  // 查找同一真实目录是否已经由其他请求确认。
  auto it = locked->find(inode.id);
  // 首次确认或被淘汰后重建记录，容量由缓存自身限制。
  if (it == locked->end()) {
    // 存入请求发起时间，避免把网络等待额外加到有效期上。
    locked->set(inode.id, requestedAt);
  } else {
    // Concurrent stat replies may arrive in reverse order.
    // 乱序成功回复只保留较晚的请求起点，不让旧回复缩短已确认窗口。
    it->second = std::max(it->second, requestedAt);
  }
  // 普通查找可顺带登记这次确认，ensureBlobDirAlive 在有效期为正时还会检查本次查询耗时。
  return true;
}

// 删除或查询确认缺失时只清除存活记录，不拆除在途对象绑定。
void BlobDirTable::invalidateDir(meta::InodeId dir) { liveDirs_.lock()->erase(dir); }

// 将目录权限与指定代次的数据属性拼成内核可见的普通文件。
VirtAttrs blobEntryAttrs(const BlobInode &inode, const blobdir::BlobDirectory::BlobAttr &attr) {
  // 在权限锁内复制完整快照，随后释放锁再组装各字段。
  auto acl = *inode.entry->dirAcl.lock();
  // 从默认虚拟属性开始，缓存期限由具体回复路径补充。
  VirtAttrs attrs;
  // 用绑定编号保持内核身份，内容换代时无需更换普通编号。
  attrs.id = inode.vino;
  // 0444 plus the directory's write bits: replace/delete authority is the
  // directory Acl, enforced against this same snapshot - by the kernel on
  // default_permissions mounts, by checkBlobAcl otherwise; the
  // put-only "no in-place writes" rule is the open path's business, not the
  // mode's
  // 赋予各类用户读位并继承目录写位，是否允许替换仍由打开路径判断。
  attrs.mode = S_IFREG | 0444 | (acl.perm.toUnderType() & 0222);
  // 继承目录属主，使内核按相同身份解释属主权限。
  attrs.uid = acl.uid.toUnderType();
  // 沿用目录属组，组读位固定开启，组写位取自上面的目录权限快照。
  attrs.gid = acl.gid.toUnderType();
  // 使用本次版本的逻辑字节数，不包含索引和分块开销。
  attrs.length = attr.length;
  // 优先使用本代记录的数据块大小，未记录独立布局时回退到目录索引布局。
  attrs.chunkSize = attr.dataLayoutOr(inode.entry->layout).chunkSize.u32();
  // 修改时间取自选定的属性快照，避免每次查询都重新取当前时间。
  attrs.mtime = attr.timestamp;
  // 返回值不持有目录锁或绑定引用，可直接用于组装回复。
  return attrs;
}

}  // namespace hf3fs::fuse
