#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <folly/Hash.h>
#include <folly/Synchronized.h>
#include <folly/container/EvictingCacheMap.h>
#include <folly/experimental/coro/Baton.h>
#include <folly/experimental/coro/Mutex.h>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "client/blobdir/BlobDirectory.h"
#include "client/blobdir/PutSession.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Schema.h"
#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// CLOCK_BOOTTIME as a duration since boot: the clock for every blob liveness
// judgement (put age cap, directory freshness window) - it keeps
// running across suspend, which CLOCK_MONOTONIC / steady_clock do not
// 返回自开机起经过的纳秒数，休眠时间也计入目录有效期和写会话年龄。
std::chrono::nanoseconds boottimeNow();

// Unsealed put sessions, counted independently of the directory cache.
// 统计路径写句柄尚未结束的会话，自动提交空代后仍计入，直通写不计入。
void countBlobSessions(int64_t delta);

// Own the real addressing/ACL snapshot independently of the normal inode
// cache. Lookup and opendir each hold one credit; forget/releasedir return it.
// Requests take a shared snapshot so reclamation cannot invalidate in-flight IO.
// 为写入或删除入口保留真实目录快照，使虚拟目录句柄可独立于普通 inode 缓存使用。
class BlobPortalTable {
 public:
  // 每张表固定一种入口标签，区分同一真实目录下的不同操作。
  explicit BlobPortalTable(meta::InodeId::VirtTag tag)
      : tag_(tag) {}
  // 从真实目录编号构造可重复计算的入口编号。
  meta::InodeId vino(meta::InodeId dir) const {
    // 禁止把已经编码的虚拟编号再次装进载荷。
    meta::InodeId::virtCheck(!dir.isVirt(), "blob portal needs a real directory id");
    // 将入口种类与目录号组合，后续查询以完整虚拟编号为键。
    return meta::InodeId::makeVirt(tag_, dir.u64());
  }
  // 路径查找取得一份引用，已有入口沿用表中的权限快照。
  std::shared_ptr<const meta::Inode> bind(const meta::Inode &dir);
  // 普通请求只借用快照，打开目录时传入真值另记一份引用。
  std::shared_ptr<const meta::Inode> get(meta::InodeId ino, bool retain = false);
  // 忘记或关闭目录时归还指定数量的引用，最后一份释放后移除入口。
  void release(meta::InodeId ino, uint64_t n);
  // Only real meta observations update ACLs; bind must not replay an old snapshot.
  // 按元数据请求发起时间过滤迟到回复，仅在替换权限快照时返回真。
  bool updateAcl(const meta::Inode &dir, SteadyTime requestedAt);

 private:
  // 编号中的类型位由所属虚拟目录节点选择。
  const meta::InodeId::VirtTag tag_;
  // 同一入口的内核引用和权限更新顺序一起维护。
  struct Entry {
    // 不可变目录副本提供索引布局和权限，替换后在途请求仍可使用旧副本。
    std::shared_ptr<const meta::Inode> inode;
    // 合计尚未归还的查找和目录打开引用，不包括临时共享指针。
    uint64_t refs = 0;
    // 记录最近接受的元数据请求起点，即使权限未变也向前推进。
    SteadyTime aclUpdatedAt{};
  };
  // 同一互斥锁保护入口查找、计数和快照替换，返回的共享指针可带出锁外。
  folly::Synchronized<std::unordered_map<meta::InodeId, Entry>, std::mutex> dirs_;
};

// A private delete session addresses a real {directory, name}, independent of
// the portal's lifetime. Its attributes describe the CREATE-time snapshot.
// 每次创建删除会话都复制目标地址，父入口被忘记后仍能按名提交。
struct BlobDeleteEntry {
  // 私有虚拟编号区分针对同名对象的多次删除请求。
  meta::InodeId vino;
  // 保存创建时的真实目录、布局和权限，提交时另查目录是否存活。
  meta::Inode dir;
  // 自有名称字符串指定提交时要删除的索引项，不预先锁定对象代次。
  std::string name;

  // 根据创建快照合成只暴露写权限的普通文件属性。
  VirtAttrs attrs() const;
};

// 按私有编号保存删除会话，分别接收内核遗忘与文件关闭通知。
class BlobDeleteSessionTable {
 public:
  // CREATE owns one lookup and one open credit; no parent credit is needed.
  // 创建时同时登记查找和打开两份引用，失败回滚可一次归还两份。
  std::shared_ptr<const BlobDeleteEntry> bind(const meta::Inode &dir, std::string_view name);
  // 查询只取得共享快照，已回收的会话返回空指针。
  std::shared_ptr<const BlobDeleteEntry> get(meta::InodeId ino);
  // 按归还数量扣减同一会话的引用，计数归零后停止按编号提供查询。
  void release(meta::InodeId ino, uint64_t n);

 private:
  // 将会话对象的内存寿命与内核持有的逻辑引用分开记录。
  struct Binding {
    // 表与打开句柄共享同一个不可变删除目标。
    std::shared_ptr<const BlobDeleteEntry> entry;
    // 初值分别对应创建回复中的目录项和已打开文件。
    uint64_t refs = 2;
  };
  // 编号分配和入表在一个临界区内完成。
  struct State {
    // 从一开始分配删除会话序号，编号编码另加会话标志。
    uint64_t next = 1;
    // 用私有编号定位会话，允许同名删除分别记录完成结果。
    std::unordered_map<meta::InodeId, Binding> entries;
  };
  // 互斥锁只保护本地会话表，执行远端删除时使用句柄自己的锁。
  folly::Synchronized<State, std::mutex> state_;
};

// 同一次打开共享一次删除结果，只有显式同步才触发提交。
struct BlobDeleteFileHandle : VirtFileHandle {
  // 句柄直接持有目标，表中查找引用释放后仍能访问目录和名称。
  std::shared_ptr<const BlobDeleteEntry> entry;
  // 保留创建者身份，提交时据此检查只读策略并访问存储。
  flat::UserInfo ui;
  // Serializes commits, including their completion notification. No data buffers
  // are acquired, so holding this mutex across deletion cannot block put staging.
  // 同一打开的显式同步共用此锁，删除成功或名称已缺失时还要等失效通知回调返回才解锁。
  folly::coro::Mutex mtx;
  // 锁内只读预检失败仍可再试，一旦进入 commit，后续显式同步连失败结果也会重放。
  std::optional<Result<Void>> result;
};

// One put session owned by a write-open handle; dup/fork reuse that
// handle. Commit authority follows the session owner model: the lock_owner of
// the first write owns the session. Any fsync commits; the owner's flush commits
// in AUTO mode and aborts in MANUAL. AUTO zero-write flush publishes an empty
// generation without sealing the handle; the first write starts a replacement.
// Release never commits.
// 同一写句柄的读写、同步与释放共享一套提交策略和终态。
struct BlobPutContext {
  // 区分新建、普通编号上的替换和专用原子写入口，决定初始策略与读版本归属。
  enum class Origin { Create, ReplaceOpen, AtomicPut };
  // 接管已创建的写会话并固定打开时的来源及提交标记配置。
  explicit BlobPutContext(blobdir::BlobDirectory::PutSession session,
                          Origin origin = Origin::Create,
                          bool enableCommitMarker = false)
      : session(std::move(session)),
        origin(origin),
        enableCommitMarker(enableCommitMarker),
        // 原子写入口默认要求显式同步，其余来源默认允许关闭时自动提交。
        manualCommit(origin == Origin::AtomicPut) {}

  // Serializes read/write/flush/fsync/release and guards the fields below. Not
  // held across data commit/abort: the runner flips `finalizing` under the lock and
  // finishes with the lock released. This is load-bearing for
  // deadlock freedom, not just latency — readers/writers take this lock while holding
  // a leased buffer of the fuse RDMA pool, and the commit waits on that same
  // pool for its staging; a commit waiting for the pool while holding the lock
  // closes a buffer → mtx → buffer cycle (BlobFileNode.cc). The zero-write AUTO
  // commit holds this lock instead: it never leases a staging buffer, so writes
  // can safely wait and continue after the empty generation is published.
  // The lock-free reads this permits are safe by the latch, not by luck: every
  // write to poison/owner/firstWriteBoottime happens under the lock and only
  // while `finalizing` is false (reads/writes reject finalizing first), so
  // once the runner has flipped `finalizing` those fields are frozen and
  // commitPut/abortAndSeal may read them and call `session` without the lock.
  // 读写可能持有池中缓冲区等这把锁，收尾者须解锁后再借缓冲区，自动空提交无需借用，可持锁完成。
  folly::coro::Mutex mtx;
  // 当前代的写入状态由句柄独占，空代发布后的首写会换入新的会话。
  blobdir::BlobDirectory::PutSession session;

  // Empty while writing. Engaged = sealed (committed, failed or abandoned),
  // holding the outcome: flushes replay it; fsync also rejects a successful
  // abort (close success must never masquerade as a successful publication).
  // Further writes get EPERM (a seal is final, cf. F_SEAL_WRITE).
  // 有值即已封口，后续同步复用这一结果而不会再提交。
  std::optional<Result<Void>> finalResult;
  // 来源在空代续写时也不变，用于判断是否与普通读者共享失效状态。
  const Origin origin;
  // Open-time snapshot, also used by the replacement after an empty publication.
  // 创建替换会话时沿用打开时选定的提交标记开关。
  const bool enableCommitMarker;
  // 手动模式下已有写入的所有者关闭会放弃本次写入，显式同步才提交。
  bool manualCommit = false;
  // An AUTO zero-write flush successfully completed its empty commit. With no
  // owner, session still holds that closed empty put; the first write replaces
  // it with a fresh replacement session. Published E survives a failed continuation.
  // 自动空提交成功后，首写前的 flush 不再提交，显式同步可直接封口，若先写入则另开替换会话。
  bool emptyPublished = false;
  // 区分主动放弃与正常提交，避免向同步调用者误报发布成功。
  bool aborted = false;
  // The finalization handoff: one flush/fsync becomes the runner, sets `finalizing`
  // and seals the session's fate with the lock released — writes observe it
  // and are rejected (they can only lose the race to the commit point), later
  // syncs wait on `finalDone` (posted once, at the seal) and replay the result.
  // Exactly one of {open, finalizing, sealed} holds; only the runner touches
  // `session` while finalizing. Release can also become an abort runner.
  // 收尾者在解锁前置位，之后读写被拒绝，其他同步者等待同一结果。
  bool finalizing = false;
  // sealPut 写定结果并解锁后唤醒等待者，release 直接放弃未收尾的自动写时不走此通知。
  folly::coro::Baton finalDone;
  // the session owner: the lock_owner of the first write; nullopt = no write
  // yet. Non-owner writes are rejected, non-owner flushes are no-ops
  // 首写认领后，收尾前拒绝其他 lock_owner 的写并忽略其 flush，显式同步无需匹配所有者。
  std::optional<uint64_t> owner;
  // CLOCK_BOOTTIME at the first write: the session age cap must keep
  // counting across suspend, which CLOCK_MONOTONIC does not
  // 首写时记下开机时钟纳秒值，初始零值表示还没有首写计时起点。
  std::chrono::nanoseconds firstWriteBoottime{0};
  // a failed write poisons the session: further writes are rejected with the
  // recorded error and the commit points seal failed with it
  // 保存续写建会话、超时或数据写入失败的状态，阻止残缺数据被提交。
  std::optional<Status> poison;

  // 仅检查是否已有终态，正在提交与已经封口分开判断。
  bool sealed() const { return finalResult.has_value(); }

  // Locks the session; mode is immutable after the first write or finalization.
  // Publishing E alone does not freeze the policy for the later replacement W.
  // 由写句柄的控制命令调用，首写或进入收尾后不能更改策略。
  CoTryTask<void> setCommitMode(uint32_t mode);

  // Only call under mtx after sealed(), or after awaiting finalDone (immutable).
  // 持锁确认封口或等到完成通知后，按同步类型重放最终结果。
  Result<Void> syncResult(bool isFsync) const {
    // 主动放弃可以成功关闭，但显式同步必须知道对象未按请求提交。
    if (isFsync && aborted && !finalResult->hasError()) {
      // 仅把成功放弃转换成权限错误，已有的实际失败原因优先保留。
      return makeError(MetaCode::kNoPermission, "blob put aborted at close");
    }
    // 普通关闭和已完成的提交直接返回保存的状态。
    return *finalResult;
  }
};

// One logical name. Mutable metadata is protected by BlobDirTable's mutex;
// readers of the normal inode share the version registry; private writes do not.
// 一个真实目录中的同名对象共享此条目，普通编号和各私有编号分别持有它。
struct BlobNameEntry {
  // 真实父目录号参与名称键和存储块寻址。
  const meta::InodeId dirId;
  // 固定索引布局也为未单独记录数据布局的旧代提供回退值。
  const meta::Layout layout;  // the index layout
  // 自有名称跨越查找请求的生命周期，供后续读写和删除定位。
  const std::string name;
  // 绑定时刷新目录权限，属性合成和打开检查可以单独加锁取副本。
  folly::Synchronized<meta::Acl, std::mutex> dirAcl;
  // The directory's data layout for new puts (BlobDirectory::putDataLayout), refreshed
  // with dirAcl on every bind. A stale value is safe: data layouts are append-only.
  // 新写入可选的数据布局随绑定更新，空值表示沿用索引布局。
  folly::Synchronized<std::optional<meta::Layout>, std::mutex> putDataLayout;
  // 按完整版本登记读者，使同名同版本的普通读者能共享失效标志。
  const std::shared_ptr<blobdir::ReadVersions> versions = std::make_shared<blobdir::ReadVersions>();
  // 表锁保护该名称的索引观测、时间选择及冲突标记。
  struct AttrCache {
    // 空属性配合刷新标志区分已确认不存在与尚未得到可靠结果。
    std::optional<blobdir::BlobDirectory::BlobAttr> attr;  // null = absent
    // Remember the first nonzero fallback mtime for (putUuid, seq), even for a reply
    // racing cache invalidation. A new version replaces this observation, and a
    // persisted mtime takes precedence over a fallback for the same version.
    // 以写入标识和序号共同限定可复用的时间，避免跨版本借用。
    blobdir::BlobVersion observedVersion;
    // 缓存该版本选定的修改时间，零值允许后续非零观测补全。
    UtcTime observedTimestamp{};
    // 标明记住的时间是否来自索引持久化字段，随时间一起回填。
    bool observedPersistedMtime = false;
    // 强引用保留缓存版本的失效状态，名称缺失时释放。
    std::shared_ptr<blobdir::ReadVersion> version;
    // 本名称最后一次更新或失效对应的表内修订号，用于判断请求是否过时。
    uint64_t revision = 0;
    // 初始需要查询，冲突时也置位，让内核属性立即过期。
    bool needsRefresh = true;
  // 每个逻辑名称只有一份共享属性缓存，私有写入另存自身快照。
  } cache;
  // 普通虚拟编号可暂缺，此时名称仍可能由私有写入持有。
  std::optional<meta::InodeId> normalVino;
  // 统计关联的不同虚拟编号数量，最后一个解绑时才移除名称键。
  size_t bindingCount = 0;

  // 首次绑定固定寻址信息并初始化权限，后续绑定复用同一条目。
  BlobNameEntry(meta::InodeId dir, meta::Layout layout, std::string name, meta::Acl acl)
      : dirId(dir),
        layout(std::move(layout)),
        name(std::move(name)),
        dirAcl(acl) {}
};

// Stable kernel identity, also held directly by open handles. Publication is the
// sole representation of private-write lifecycle; it never describes read stale.
// 内核按虚拟编号识别对象，句柄持有该绑定以跨越名称删除或换代。
struct BlobInode {
  // 普通绑定跟随名称，私有绑定从待发布转为已发布或撤销。
  enum class Publication { Normal, Pending, Published, Revoked };
  // 绑定存续期间编号不变，供内核引用和失效通知使用。
  const meta::InodeId vino;
  // 持有共享名称条目，避免其他编号先释放时丢失寻址信息。
  const std::shared_ptr<BlobNameEntry> entry;
  // 普通绑定默认读取共享缓存，私有绑定创建时另传初始代次和属性。
  BlobInode(meta::InodeId vino,
            std::shared_ptr<BlobNameEntry> entry,
            Publication publication = Publication::Normal,
            blobdir::BlobDirectory::BlobAttr attr = {0, Uuid::zero(), {}, {}})
      : vino(vino),
        entry(std::move(entry)),
        publication_(publication),
        privateAttr_(attr) {}

 private:
  // 仅允许目录表在持锁更新绑定时直接访问以下状态。
  friend class BlobDirTable;
  // 记录私有发布进度，读版本是否失效由读版本对象另行判断。
  Publication publication_;
  // 保存私有句柄自身的长度、代次和时间，不跟随同名对象的后续变化。
  blobdir::BlobDirectory::BlobAttr privateAttr_;
  // 新绑定自带一份查找引用，后续重复绑定或批量保留时累加。
  uint64_t refs_ = 1;
  // 打开句柄独立计数，查找引用先归零也不能提前解绑。
  uint32_t openHandles_ = 0;
};

// A small value copy for attribute replies. No heap allocation or inode ownership.
// 将一次锁内读取的属性和可用性一起交给锁外回复逻辑。
struct BlobAttrs {
  // 普通名称不存在或私有绑定已撤销时可以为空。
  std::optional<blobdir::BlobDirectory::BlobAttr> attr;
  // 调用者据此区分共享名称和私有会话的属性来源。
  BlobInode::Publication publication;
  // 为真时本次属性不可作为后续请求的有效缓存。
  bool needsRefresh;
};

// 打开句柄把虚拟绑定、访问身份和对应的读写会话保存在一起。
struct BlobVirtFileHandle : VirtFileHandle {
  // 直接持有绑定，读写无需每次重新按编号查表。
  const std::shared_ptr<BlobInode> inode;
  // 写打开独占提交上下文，只读打开时为空。
  const std::unique_ptr<BlobPutContext> put;
  // 保存打开时的身份，后续存储请求使用同一用户信息。
  const flat::UserInfo ui;
  // 普通只读句柄通过读会话选择并固定版本，写句柄另走会话读取路径。
  const std::unique_ptr<blobdir::BlobDirectory::ReadSession> reader;
  // 普通替换在提交前登记共享版本，私有写在封口后首次读取时独立创建。
  std::shared_ptr<blobdir::ReadVersion> putReadVersion;

  // 接管会话并设置内核打开标志，使读写交由对象协议处理。
  BlobVirtFileHandle(std::shared_ptr<BlobInode> inode,
                     std::unique_ptr<BlobPutContext> put,
                     flat::UserInfo ui,
                     std::unique_ptr<blobdir::BlobDirectory::ReadSession> reader = {})
      : inode(std::move(inode)),
        put(std::move(put)),
        ui(std::move(ui)),
        reader(std::move(reader)) {
    // 启用直接读写，避免通过页缓存绕过会话的版本选择。
    directIo = true;
    // 打开时不要求内核保留旧代的缓存页。
    keepCache = false;
    // 不启用并行直接写标志，写会话内部还会串行检查所有者。
    parallelDirectWrites = false;
  }
};

// Kernel credits and open handles own bindings. Normal bindings survive name
// deletion and version changes, and are reclaimed only when both counts are zero.
// 维护名称和虚拟编号之间的绑定，另用独立缓存记录真实目录的存活确认。
class BlobDirTable {
 public:
  // 复用对象客户端的索引属性类型，保留代次、布局和时间信息。
  using BlobAttr = blobdir::BlobDirectory::BlobAttr;
  // 接收属性失效回调并限制存活缓存容量，传零也至少保留一个位置。
  explicit BlobDirTable(size_t liveDirCapacity = 64 * 1024, std::function<void(meta::InodeId)> notify = {})
      : notify_(std::move(notify)),
        liveDirs_(
            folly::EvictingCacheMap<meta::InodeId, std::chrono::nanoseconds>(std::max(liveDirCapacity, size_t{1}))) {}

  // Capture before lookup/list/commit IO, even when a name has no local binding.
  // 在发起外部查询或提交前取表修订号，供回复时识别并发更新。
  uint64_t observation();
  // The inode and reply attributes are captured under the same lock.
  // 将成功查到的对象绑定为普通编号，返回同一临界区内取得的回复属性。
  std::pair<std::shared_ptr<BlobInode>, BlobAttrs> bindObserved(meta::InodeId dir,
                                                                const meta::Layout &layout,
                                                                std::string_view name,
                                                                const BlobAttr &attr,
                                                                const meta::Acl &dirAcl,
                                                                uint64_t observedAt,
                                                                const std::optional<meta::Layout> &putDataLayout = {});
  // 为未发布的创建分配独立编号，暂不改变名称对普通读者可见的属性。
  std::shared_ptr<BlobInode> bindProvisional(meta::InodeId dir,
                                             const meta::Layout &layout,
                                             std::string_view name,
                                             const Uuid &putUuid,
                                             const meta::Acl &dirAcl,
                                             const std::optional<meta::Layout> &putDataLayout = {});
  // 按编号借用绑定，不额外取得内核查找引用。
  std::shared_ptr<BlobInode> get(meta::InodeId vino);
  // A successful query can answer a conflicted normal inode without publishing
  // its observation into the shared cache. Such replies have needsRefresh=true.
  // 返回绑定属性，普通缓存冲突时允许使用本次查询结果单独回复。
  BlobAttrs attrs(const BlobInode &inode, const std::optional<BlobAttr> &observed = std::nullopt);
  // 同时读取名称属性和刷新要求，供读会话选择首次读取的候选版本。
  blobdir::BlobDirectory::ReadHint readHint(const BlobNameEntry &entry);
  // 合并存在或缺失的查询结果，不为无人持有的名称新建绑定。
  void observe(meta::InodeId dir, std::string_view name, const std::optional<BlobAttr> &attr, uint64_t observedAt);

  // 按输入位置返回子项属性，可为有效项预留交给内核的查找引用。
  VirtAttrBatch getChildrenAttrs(std::span<const meta::InodeId> vinos, bool retain);
  // 归还指定数量的查找引用，仍有打开句柄时继续保留绑定。
  void release(meta::InodeId vino, uint64_t n);
  // 为已绑定编号增加独立的打开计数。
  void openHandle(meta::InodeId vino);
  // 关闭时归还一个打开计数，最后一份引用消失时回收编号。
  void closeHandle(meta::InodeId vino);
  // 只撤销尚未发布的私有绑定，已发布的空代可继续保留。
  void revokePrivate(const BlobInode &inode);
  // 删除索引后按已删代次更新名称，保护并发观测到的新版本。
  void unbindName(meta::InodeId dir, std::string_view name, const Uuid &removedGeneration, uint64_t observedAt);
  // 合并发布结果并更新私有写者的独立属性，锁外通知相应编号。
  void commitPublished(const BlobInode &inode, BlobAttr attr, uint64_t startedAt);
  // 写入被取代时使仍指向竞争前版本的缓存失效，不猜测胜出者属性。
  void commitSuperseded(const BlobInode &inode, const Uuid &observedBefore);

  // 检查自目录确认请求发起以来是否仍在允许复用的时长内。
  bool dirFresh(meta::InodeId dir, std::chrono::nanoseconds maxAge);
  // 仅接受仍有链接的对象目录，返回真只确认类型和链接，调用者另判本次查询是否超时。
  bool confirmDir(const meta::Inode &inode, std::chrono::nanoseconds requestedAt);
  // 清除目录存活凭据，使下次检查重新请求元数据。
  void invalidateDir(meta::InodeId dir);

 private:
  // 名称作用域由真实目录号和原始名称字节共同决定。
  struct Key {
    // 父目录号隔离不同目录中的同名对象。
    meta::InodeId dir;
    // 映射键拥有名称副本，查找请求结束后仍可比较。
    std::string name;
    // 目录和名称同时相等才共享缓存及普通编号。
    bool operator==(const Key &o) const { return dir == o.dir && name == o.name; }
  };
  // 为复合名称键提供与相等判断一致的散列。
  struct KeyHash {
    // 混合目录编号和字符串散列，碰撞仍由完整键比较区分。
    size_t operator()(const Key &k) const { return folly::hash::hash_combine(k.dir, std::hash<std::string>{}(k.name)); }
  };
  // 表内沿用绑定定义的发布状态，避免与读版本失效混淆。
  using Publication = BlobInode::Publication;
  // 两张索引和修订号共用表锁，绑定或解绑时一起更新。
  struct State {
    // 全表递增的本地观测序号，与存储索引的版本序号无关。
    uint64_t revision = 0;
    // 从内核虚拟编号找到普通或私有绑定。
    std::unordered_map<meta::InodeId, std::shared_ptr<BlobInode>> byVino;
    // 从真实目录和名称找到所有关联编号共享的缓存。
    std::unordered_map<Key, std::shared_ptr<BlobNameEntry>, KeyHash> names;
  };
  // 调用者持表锁取得或创建名称条目，再刷新权限和新写布局。
  std::shared_ptr<BlobNameEntry> nameLocked(State &s,
                                            meta::InodeId dir,
                                            const meta::Layout &layout,
                                            std::string_view name,
                                            const meta::Acl &acl,
                                            const std::optional<meta::Layout> &putDataLayout);
  // 在表锁内按绑定状态选择共享属性或私有快照。
  static BlobAttrs attrsLocked(const BlobInode &inode);
  // 在表锁内按请求修订号合并观测，返回需要失效的普通编号。
  static std::optional<meta::InodeId> observeLocked(State &s,
                                                    BlobNameEntry &entry,
                                                    const std::optional<BlobAttr> &attr,
                                                    uint64_t observedAt);
  // 仅在查找和打开计数均已归零时持锁拆除绑定关系。
  static void unbindLocked(State &s, std::unordered_map<meta::InodeId, std::shared_ptr<BlobInode>>::iterator it);
  // 原子递增只负责分配序号，绑定内容的可见性由表锁提供。
  meta::InodeId mintVino() { return meta::InodeId::blobEntry(nextSeq_.fetch_add(1, std::memory_order_relaxed)); }
  // 有目标且配置了回调才请求内核失效，调用点须先释放表锁。
  void notify(std::optional<meta::InodeId> ino) const;
  // 挂载实例传入的 inode 失效通知函数，空函数允许省略通知。
  const std::function<void(meta::InodeId)> notify_;
  // 此表的虚拟对象编号从一开始分配，独立于缓存修订号。
  std::atomic<uint64_t> nextSeq_{1};
  // 同一互斥锁保护名称、编号、引用计数以及对应缓存的状态转换。
  folly::Synchronized<State, std::mutex> state_;
  // 有界映射单独加锁，按目录号保存开机时钟上的请求起点，不跨元数据查询持锁。
  folly::Synchronized<folly::EvictingCacheMap<meta::InodeId, std::chrono::nanoseconds>, std::mutex> liveDirs_;
};

// Synthesize permissions from the parent ACL and content attributes from the caller's snapshot.
// 将目录权限与指定对象版本的内容属性组合成内核可用的文件属性。
VirtAttrs blobEntryAttrs(const BlobInode &inode, const blobdir::BlobDirectory::BlobAttr &attr);

}  // namespace hf3fs::fuse
