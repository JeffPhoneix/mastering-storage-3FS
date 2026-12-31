#include "fuse/virt/BlobFileNode.h"

#include <cstring>
#include <fcntl.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"
#include "fuse/BlobDir.h"
#include "lib/api/fuse.h"

namespace hf3fs::fuse {
namespace {
// 文件节点通过挂载端共享名称状态、存储客户端和运行配置。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

// FUSE-only put rejections and abort/release events. Write and commit results,
// including supersession, are recorded by the blob directory client.
// 单独统计发生在文件系统层的拒绝和收尾事件，避免重复计算客户端提交结果。
void countPutEvent(std::string_view event) {
  // 各类本地失败共用计数器，按事件标签区分原因。
  static monitor::CountRecorder commitFailed{"fuse.blob.commit_failed"};
  // 每次调用只记录当前分支的一次事件。
  commitFailed.addSample(1, {{monitor::TagKey::kTag, std::string(event)}});
}
}  // namespace

// 读取虚拟编号对应的可见属性，暂存写入的进度不影响文件大小。
CoTryTask<VirtAttrs> BlobFileNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 取出共享引用，使绑定对象在异步查询期间仍可访问。
  auto inode = d.blobTable.get(ino);
  // 编号已回收时不能靠名称推测原来的会话。
  if (!inode) co_return makeError(MetaCode::kNotFound, "blob inode not bound");
  // 普通编号强制重查索引，私有编号读取自己的状态并拒绝已撤销的会话。
  auto cached = co_await d.getBlobAttrs(*inode, ui, /*revalidate=*/true);
  // 传播索引查询失败或名称消失，避免用旧属性应答。
  CO_RETURN_ON_ERROR(cached);
  // 结合目录权限和代际长度、块大小及修改时间生成文件属性。
  auto attrs = blobEntryAttrs(*inode, *cached->attr);
  // 待发布或缓存冲突时令属性立即过期，其余情况采用对象目录的缓存策略。
  attrs.attrTimeout = cached->publication == BlobInode::Publication::Pending || cached->needsRefresh
                          ? std::optional<double>(0)
                          : d.config->blob_dir().attr_timeout();
  co_return attrs;
}

// 处理内核合并归还的对象查找引用。
CoTask<void> BlobFileNode::forget(meta::InodeId ino, uint64_t n) {
  // 仅当查找和打开计数都归零时表内才解除绑定。
  d.blobTable.release(ino, n);
  co_return;
}

// 打开普通条目时按标志选择首次读取定版或整对象替换。
CoTryTask<std::unique_ptr<VirtFileHandle>> BlobFileNode::open(meta::InodeId ino, int flags, const meta::UserInfo &ui) {
  // 先持有绑定，后续会话和回调均依赖其名称及布局。
  auto inode = d.blobTable.get(ino);
  // 已遗忘的编号不能建立新的读写会话。
  if (!inode) co_return makeError(MetaCode::kNotFound, "blob inode not bound");
  // 在表锁内一次取出发布状态和可能用作替换提示的代际。
  auto cached = d.blobTable.attrs(*inode);
  // 即使私有写入已发布，后续打开也必须经真实名称取得普通编号。
  if (cached.publication != BlobInode::Publication::Normal)
    co_return makeError(MetaCode::kNotFound, "private blob session cannot be reopened");
  // 普通编号的各次打开共享目录权限、布局和读版本失效信息。
  const auto &entry = *inode->entry;

  // A write open declares whole-blob replacement; O_RDWR also reads its own put.
  // 只取访问方向，截断和追加另作语义检查。
  auto accmode = flags & O_ACCMODE;
  // 只读打开建立独立读会话，不占用写会话计数。
  if (accmode == O_RDONLY) {
    // 只读与截断意图冲突，不能无声地忽略数据修改请求。
    if (flags & O_TRUNC) {
      // ambiguous, refused rather than silently ignored
      co_return makeError(MetaCode::kNoPermission, "O_RDONLY|O_TRUNC on a blob entry");
    }
    // 按目录搜索权限判定读资格，未映射身份可沿用内核已完成的权限检查。
    CO_RETURN_ON_ERROR(d.checkBlobAcl(*entry.dirAcl.lock(), ui, meta::AccessType::EXEC));
    // 允许复用有效的正向提示，缺失或待刷新时重新查索引确认名称。
    CO_RETURN_ON_ERROR(co_await d.getBlobAttrs(*inode, ui));
    // 延迟到首次非空读取再选择版本，使打开后的名称变化有机会被观察到。
    auto reader = std::make_unique<blobdir::BlobDirectory::ReadSession>(
        // 按值捕获共享名称记录，读取时才从表中取得最新提示。
        [entry = inode->entry] { return d.blobTable.readHint(*entry); },
        // 同一名称的读者共用版本失效信息，避免反复尝试已知失效的代际。
        inode->entry->versions,
        // 配置决定首次读能否在使用有效提示时并行复查索引。
        d.config->blob_dir().revalidate_on_first_read());
    // 句柄接管读会话和打开者身份，空写上下文使后续写请求被拒绝。
    auto handle = std::make_unique<BlobVirtFileHandle>(inode, nullptr, ui, std::move(reader));
    // 为读句柄单独记账，避免查找引用归零时提前解绑。
    d.blobTable.openHandle(ino);
    // 上层接管句柄，若打开应答未送达会主动调用释放路径。
    co_return handle;
  }
  // 只有可写且明确截断并且不追加时，才在打开阶段启动完整替换。
  if ((accmode == O_WRONLY || accmode == O_RDWR) && (flags & O_TRUNC) && !(flags & O_APPEND)) {
    // whole-blob replacement: the session activates on the open flags alone
    // (ATOMIC_O_TRUNC required); replace authority = directory write
    // authority, same footing as the mode synthesis
    // 在权限锁内复制快照，后续异步存活检查不持有这把锁。
    auto acl = *entry.dirAcl.lock();
    // 替换会改变目录中名称的指向，需要目录写入和搜索权限。
    CO_RETURN_ON_ERROR(d.checkBlobAcl(acl, ui, meta::AccessType(meta::AccessType::WRITE | meta::AccessType::EXEC)));
    // on-demand directory liveness: a put session only starts within a
    // fresh confirmation window - front-loads a deleted directory to open()
    // instead of a minutes-later commit failure
    // 开始传输数据前确认目录仍有效，提交时还会复核。
    CO_RETURN_ON_ERROR(co_await d.ensureBlobDirAlive(entry.dirId, ui));
    // the open-pinned generation seeds the commit's first CAS attempt (a stale pin —
    // the blob rebound since lookup — costs one conflicted round trip at commit)
    // 将提交标记开关固定到本次打开，避免续写时策略变化。
    const bool enableCommitMarker = d.config->blob_dir().enable_commit_marker();
    // 缓存代际仅供首次条件写参考，客户端会丢弃带修订序号的提示，提交时再判断能否替换。
    auto session = co_await d.blobDir->beginPut(ui,
                                                entry.dirId,
                                                entry.layout,
                                                entry.name,
                                                blobdir::BlobDirectory::PutMode::kReplace,
                                                cached.attr,
                                                enableCommitMarker,
                                                *entry.putDataLayout.lock());
    // 初始化失败时还没有增加打开计数或活跃写会话数。
    CO_RETURN_ON_ERROR(session);
    // 标记为普通编号上的替换，提交时需与同名读者共享版本失效状态。
    auto ctx =
        std::make_unique<BlobPutContext>(std::move(*session), BlobPutContext::Origin::ReplaceOpen, enableCommitMarker);
    // 在会话交给句柄前记入活跃数，最终收尾时只扣减一次。
    countBlobSessions(1);
    // 替换沿用已有普通编号，句柄独占新代的写入进度。
    auto handle = std::make_unique<BlobVirtFileHandle>(inode, std::move(ctx), ui);
    // 保留打开计数，让替换期间的遗忘请求无法移除绑定。
    d.blobTable.openHandle(ino);
    // 把写句柄交给上层，真正修改名称发生在提交阶段。
    co_return handle;
  }
  // No append or in-place rewrite: a write open must declare replacement.
  // 拒绝追加和未声明截断的写打开，避免将局部写误作原地更新。
  co_return makeError(MetaCode::kNoPermission, "blobs are put-only whole objects");
}

// 根据句柄状态选择暂存数据、已提交的写入代际或普通读会话。
CoTryTask<uint64_t> BlobFileNode::read(VirtFileHandle &fh,
                                       uint64_t off,
                                       uint8_t *data,
                                       uint64_t len,
                                       storage::client::IOBuffer *buffer) {
  // 虚拟标签已将请求导向对象文件，句柄由创建或打开路径分配。
  auto &h = static_cast<BlobVirtFileHandle &>(fh);
  // 取出贯穿本次读取的名称和索引布局。
  const auto &entry = *h.inode->entry;
  // 预留跨越会话锁作用域的属性副本，封存后读回时才填入。
  blobdir::BlobDirectory::BlobAttr attr{0, Uuid::zero(), {}, {}};
  // 读写句柄优先读取本次写入，不能切到同名对象的其他版本。
  if (h.put) {
    // 读回与写入共享同一会话的暂存块和错误状态。
    auto &ctx = *h.put;
    // 持锁检查收尾状态，并在读取未提交范围时排除并发写入。
    auto lock = co_await ctx.mtx.co_scoped_lock();
    // 提交可能还需从同一池借缓冲区，读请求已占有缓冲区时不能等待它。
    if (ctx.finalizing) {
      // Like write(), never wait for commit while holding a pool buffer: commit
      // may need that same pool for staging. The caller can retry after fsync.
      // 立即返回拒绝，让上层释放缓冲区，调用者可在同步结束后重读。
      co_return makeError(MetaCode::kNoPermission, "blob put session finalizing");
    }
    // 写入已失败时禁止把部分暂存数据当作有效对象返回。
    if (ctx.poison) {
      // 复用最初记录的错误，保留写失败原因。
      co_return makeError(*ctx.poison);
    }
    // 已封存的会话不能再从可变暂存区读取。
    if (ctx.sealed()) {
      // 按显式同步语义检查终态，提交失败和成功中止都会阻止读回。
      CO_RETURN_ON_ERROR(ctx.syncResult(true));
      // 即使同步因本代被取代而返回成功，读回仍按本代寻址，数据可能已被清理。
      attr = ctx.session.attr();
      // A private reader needs only its own stale flag, created on its first read.
      // 普通替换可已有共享版本，私有句柄首次读回才创建独立失效标记。
      if (!h.putReadVersion) h.putReadVersion = std::make_shared<blobdir::ReadVersion>(attr.version());
    // 自动刷新已发布空对象且尚无续写时，原会话已关闭。
    } else if (ctx.emptyPublished && !ctx.owner) {
      // 直接返回文件尾，避免再调用关闭的写会话。
      co_return 0;
    } else {
      // 在锁内按字节范围拼接本地首块和已写数据块，未写空洞读作零。
      co_return co_await ctx.session.read(off, data, len, buffer);
    }
  }
  // 为普通首读提供按需查索引的回调，查询结果也会更新共享名称缓存。
  auto stat = [&]() { return d.statBlobAttrs(h.ui, entry); };
  // 写句柄解锁后按自己的代际读取，借用上层提供的注册缓冲区直到异步读取返回。
  auto res = h.put ? co_await d.blobDir->readBlob(h.ui,
                                                  entry.dirId,
                                                  entry.layout,
                                                  entry.name,
                                                  attr,
                                                  off,
                                                  data,
                                                  len,
                                                  buffer,
                                                  {},
                                                  h.putReadVersion)
                   // 首读在选版前失败仍可重选，一旦固定版本，即使随后重读失败也不再换代。
                   : co_await h.reader
                         ->read(*d.blobDir, h.ui, entry.dirId, entry.layout, entry.name, off, data, len, buffer, stat);
  // Map only the final error: ReadSession must see StaleVersion to recover a
  // stale first read, regardless of the application's errno compatibility mode.
  // 等首读完成选版和恢复后，再区分对象缺失与按配置兼容的版本失效错误。
  if (res.hasError() &&
      (blobdir::BlobDirectory::isNotFound(res.error().code()) ||
       (res.error().code() == StorageClientCode::kStaleVersion && d.config->blob_dir().estale_as_enoent()))) {
    // 将最终缺失或允许转换的失效状态统一映射为找不到对象。
    co_return makeError(MetaCode::kNotFound, "pinned blob generation gone");
  }
  // 保留实际读取字节数、文件尾零值及其他未转换错误。
  co_return res;
}

// 串行接收同一所有者的字节范围写入，并把不可恢复的写错误保留到同步阶段。
CoTryTask<uint64_t> BlobFileNode::write(VirtFileHandle &fh,
                                        uint64_t off,
                                        const uint8_t *data,
                                        uint64_t len,
                                        storage::client::IOBuffer *buffer,
                                        uint64_t lockOwner) {
  // 从打开句柄取得跨请求延续的写入状态。
  auto &h = static_cast<BlobVirtFileHandle &>(fh);
  // 只读句柄没有写上下文，不能靠一次写请求临时启动替换。
  if (!h.put) {
    co_return makeError(MetaCode::kNoPermission, "blob fd is read-only");
  }
  // 本次写入沿用创建或截断打开时选定的会话策略。
  auto &ctx = *h.put;
  // 在同一把锁内确定所有者并执行写入，防止同步在写入完成前取走会话。
  auto lock = co_await ctx.mtx.co_scoped_lock();
  // 已有终态或已有提交者时都不能再修改数据，持有缓冲区的请求也不等待提交。
  if (ctx.sealed() || ctx.finalizing) {
    // a seal is final (cf. F_SEAL_WRITE): committed, failed or abandoned. A
    // running commit rejects too: the write raced the owner's flush past the
    // commit point — same outcome as queueing behind the seal, just sooner.
    co_return makeError(MetaCode::kNoPermission, "blob put session sealed");
  }
  // 先前的失败已使整次写入无法提交，后续写直接重放错误。
  if (ctx.poison.has_value()) {
    co_return makeError(*ctx.poison);
  }
  // session ownership: the first write's lock_owner owns the session -
  // fork changes it, exec keeps it, threads share it. Writes from anyone else
  // are rejected so a forked child cannot stir into the owner's data stream.
  // 首次写请求到达时才确定所有者，打开者未必是真正写入的进程。
  if (!ctx.owner.has_value()) {
    // 保存内核提供的锁所有者标识，后续写入和关闭刷新都用它判定归属。
    ctx.owner = lockOwner;
    // 在检查写入长度前记录首写时距系统启动的纳秒数，系统挂起时间也计入时限。
    ctx.firstWriteBoottime = boottimeNow();
    // 先前的自动刷新可能已提交空对象，继续写入需要另起一个代际。
    if (ctx.emptyPublished) {
      // The empty generation is immutable. Continue this open with a new UUID
      // and let an exclusive creator replace only E or recreate an absent name.
      // 独占创建只可替换自己发布的空代或补建缺失名称，普通替换仍允许覆盖。
      const auto mode = ctx.session.mode() == blobdir::BlobDirectory::PutMode::kFailIfExists
                            ? blobdir::BlobDirectory::PutMode::kReplaceIfMatchOrCreate
                            : blobdir::BlobDirectory::PutMode::kReplace;
      // The published empty generation is the predecessor; keep its data layout.
      // 保存已发布的空代属性，作为新一轮条件写的前驱。
      auto empty = ctx.session.attr();
      // 在移动属性前取出数据布局，保证同一次打开的续写沿用原布局。
      auto dataLayout = empty.dataLayout;
      // 用原身份、前驱和提交标记策略建立新会话，为续写分配新的代际编号。
      auto session = co_await d.blobDir->beginPut(h.ui,
                                                  h.inode->entry->dirId,
                                                  h.inode->entry->layout,
                                                  h.inode->entry->name,
                                                  mode,
                                                  std::move(empty),
                                                  ctx.enableCommitMarker,
                                                  std::move(dataLayout));
      // 续写初始化失败不能撤销此前已发布的空对象。
      if (session.hasError()) {
        // 固定初始化错误，防止下一次写复用已关闭的空会话。
        ctx.poison = session.error();
        // 此时还未进入客户端提交阶段，由文件节点记录失败。
        countPutEvent("failed");
        // 将同一错误立即告知首次续写者。
        co_return makeError(*ctx.poison);
      }
      // 成功后替换已关闭的会话，保留该句柄的所有者和起始时间。
      ctx.session = std::move(*session);
    }
  // 已有所有者时拒绝其他进程混写，但不破坏原所有者的会话。
  } else if (*ctx.owner != lockOwner) {
    co_return makeError(MetaCode::kNoPermission, "not the blob put session owner");
  }
  // 每轮写入都按首次写的时间检查总时限，持续写入不会延长窗口。
  if (boottimeNow() - ctx.firstWriteBoottime > d.config->blob_dir().max_put_duration()) {
    // over the age cap: poison so the commit point seals failed too
    // 记录超时，使后续同步也不能发布先前成功写入的部分。
    ctx.poison = Status(MetaCode::kOperationTimeout, "blob put exceeded max_put_duration");
    // 将写入阶段的超时与一般存储失败分开统计。
    countPutEvent("overage");
    // 本次写立即返回超时，真正的中止在收尾路径执行。
    co_return makeError(*ctx.poison);
  }
  // 借用请求缓冲区按块写入，首块暂存在会话中，其余块由存储客户端批量写入。
  auto res = co_await ctx.session.write(off, const_cast<uint8_t *>(data), len, buffer);
  // 任一分块写失败都使整次会话失败，不向上层报告部分成功。
  if (res.hasError()) {
    // any failed write poisons the session: nothing gets committed after a
    // transport error, the close reports it
    // 保存底层错误，让后续读写和提交看到同一失败。
    ctx.poison = res.error();
    // 将当前错误交回请求处理器，由它向内核应答并归还缓冲区。
    co_return makeError(res.error());
  }
  // 返回本次接收的字节数，新代尚未写入索引，先前发布的空代可能仍可见。
  co_return len;
}

namespace {
// 客户端提交结果区分本代发布和提交期间被其他写入取代。
using CommitResult = blobdir::BlobDirectory::PutSession::CommitResult;
// 空对象刷新需要识别明确发布的结果，以判断是否允许继续写入。
using Published = blobdir::BlobDirectory::PutSession::Published;

// Exactly one runner owns the session until this seal. No caller may publish a
// success for an aborting fsync: syncResult() distinguishes it from close success.
// 由唯一收尾者固定结果并唤醒等待中的同步请求。
CoTryTask<void> sealPut(BlobPutContext &ctx, Result<Void> result, bool aborted = false) {
  {
    // 重新取得会话锁，让并发检查者只能看到完整的终态。
    auto lock = co_await ctx.mtx.co_scoped_lock();
    // 保存成功或失败供后续同步重放，结果存在即表示会话已封存。
    ctx.finalResult = result;
    // 另记是否中止，使关闭成功不会被显式同步误读为发布成功。
    ctx.aborted = aborted;
    // 写好终态再清除收尾标志，不给新写请求留下可进入的间隙。
    ctx.finalizing = false;
  }
  // post() may resume waiters inline; the result is immutable before waking them.
  // 锁外唤醒所有等待者，避免就地恢复的协程与当前持锁者相互等待。
  ctx.finalDone.post();
  // 只有执行封存的协程扣减活跃数，等待者不重复记账。
  countBlobSessions(-1);
  // 把原始结果返回给发起收尾的调用者。
  co_return result;
}

// 手动模式下关闭未提交的写入，清理后保留中止语义。
CoTryTask<void> abortAndSeal(BlobVirtFileHandle &h) {
  // 调用者已取得收尾权，可在会话锁外操作底层写会话。
  auto &ctx = *h.put;
  // 未提交的暂存首块可直接丢弃，已写出的数据由客户端尽力清理。
  auto result = co_await ctx.session.abort();
  // 如果先前写入失败，清理成功也不能掩盖该错误。
  if (ctx.poison) {
    // 让关闭和后续同步都看到原始失败。
    result = makeError(*ctx.poison);
  }
  // Only an unpublished private binding is revoked; published E survives an aborted W.
  // 仅撤销仍待发布的私有绑定，保留普通名称和先前发布的空代。
  d.blobTable.revokePrivate(*h.inode);
  // 只有无写入错误且中止成功时才计作正常手动中止。
  if (!result.hasError()) {
    // 单独记录主动放弃，便于和遗漏刷新区分。
    countPutEvent("manual_abort");
  }
  // 封存时标明中止，后来的显式同步即使看到成功清理也会失败。
  co_return co_await sealPut(ctx, result, true);
}

// The commit point: liveness-check, storage commit, cache publication.
// Data commits run with the session mutex RELEASED, exclusive by ctx.finalizing
// (set by the one runner in sync()): writes and other syncs stay out of the session,
// so the fields read here (poison, firstWriteBoottime) are frozen — and
// a commit stalled on storage or on the staging pool never holds the lock the
// fd's write path needs (the pool/mutex deadlock, BlobDir.h). AUTO zero-write
// commits instead hold the mutex: no staging is needed, and writes must wait
// rather than lose the race to a seal. The caller decides whether to seal.
// 在数据准备前和索引写入前复核提交条件，再按客户端结果更新本地缓存。
CoTryTask<CommitResult> commitPut(BlobVirtFileHandle &h) {
  // 只有无写者的自动关闭刷新持锁提交，显式同步即使提交空对象也靠收尾标志独占会话。
  auto &ctx = *h.put;
  // 从绑定取得真实目录和共享版本集合，供存活检查和读者失效处理使用。
  const auto &entry = *h.inode->entry;

  // The liveness/deadline gate, run twice: once here to fail fast before the
  // session's data phase, and once by the session itself right before the
  // first index write (PreIndexCheck) — hole materialization and the
  // staging-pool wait can outlast the freshness window checked at entry, and
  // an index must never land in a directory namespace that was rmdir'd and
  // GC'd meanwhile.
  // 数据准备前先检查一次，客户端在数据准备后、首次写索引前再查一次，条件写重试不重复检查。
  auto gate = [&]() -> CoTryTask<void> {
    // 起始时间为零表示尚未写入，空提交不受首次写入时限约束。
    if (ctx.firstWriteBoottime.count() != 0 &&
        boottimeNow() - ctx.firstWriteBoottime > d.config->blob_dir().max_put_duration()) {
      // 超过总时限即拒绝进入索引写入阶段。
      co_return makeError(MetaCode::kOperationTimeout, "blob put exceeded max_put_duration");
    }
    // the directory liveness window: puts bypass meta, so a commit
    // only proceeds within a fresh confirmation; expired -> re-stat
    // synchronously under the opener's credential (any error refuses the
    // commit - never race a concurrent rmdir)
    // 用打开者身份确认真实目录存活，窗口过期会重新查询元数据服务。
    co_return co_await d.ensureBlobDirAlive(entry.dirId, h.ui);
  };
  // 已记录写入错误时不再尝试发布任何数据。
  if (ctx.poison.has_value()) {
    // 请求客户端中止，已关闭的会话不会重复清理。
    co_await ctx.session.abort();
    // 优先向同步者报告导致会话不可用的原始错误。
    co_return makeError(*ctx.poison);
  }
  // 第一次检查失败时尚未启动客户端提交，可安全中止本代。
  if (auto alive = co_await gate(); alive.hasError()) {
    // This rejection happens before the client commit recorder starts. The
    // client's PreIndexCheck invocation of the same gate records its own errors.
    // 先保留拒绝原因，区分目录消失、会话超时与其他故障。
    const auto &error = alive.error();
    // 未命中特殊类别时按普通提交失败统计。
    std::string_view event = "failed";
    // 目录已不存在时单独记录，便于定位写入与删除目录的竞争。
    if (error.code() == MetaCode::kNotFound) {
      event = "dir_gone";
    // 存活查询也可能超时，只有此时距首写已超限才计入写入超时。
    } else if (error.code() == MetaCode::kOperationTimeout && ctx.firstWriteBoottime.count() != 0 &&
               boottimeNow() - ctx.firstWriteBoottime > d.config->blob_dir().max_put_duration()) {
      event = "overage";
    }
    // 这次拒绝发生在客户端计数之前，由本层补记一次。
    countPutEvent(event);
    // 放弃暂存首块和已写出的本代数据，名称索引尚未改动。
    co_await ctx.session.abort();
    // 保留存活或期限检查的具体错误供封存路径重放。
    co_return makeError(std::move(alive.error()));
  }

  // Register normal-inode writers before publication to share read invalidation.
  // Private writers neither register here nor receive another vino's stale state.
  // 只有普通编号上的替换需要与同名读者共享失效标记。
  if (ctx.origin == BlobPutContext::Origin::ReplaceOpen)
    // 发布前按本次写入的唯一编号登记读版本，避免错过并发失效。
    h.putReadVersion = entry.versions->get(blobdir::BlobVersion{ctx.session.putUuid()});
  // 记录提交前的修订号，提交返回后才能辨别缓存有无并发更新。
  const auto startedAt = d.blobTable.observation();
  // 客户端补齐空洞并准备首块，复查通过才条件写索引，提交期间可能等待暂存池。
  auto res = co_await ctx.session.commit(gate);
  // 失败清理由客户端按结果是否确定决定，本层不能盲目删除可能已经发布的数据。
  if (res.hasError()) {
    // the session handled its own scene (definite failures cleaned up,
    // uncertain outcomes preserved for the scrub set-diff). O_EXCL losing
    // the conditional index write surfaces as EEXIST on close; a
    // gate refusal at the commit point keeps its dir_gone/overage face.
    // 条件创建遇到其他代际时，将底层已存在错误转换为文件系统语义。
    if (blobdir::BlobDirectory::isAlreadyExists(res.error().code())) {
      // 竞争失败者在提交时收到名称已存在，先前创建成功不代表独占成功。
      co_return makeError(MetaCode::kExists, "blob already exists");
    }
    // 其余错误保留客户端给出的原因，包括提交结果无法确定的情况。
    co_return makeError(res.error());
  }

  // 普通替换的两次条件冲突若返回不同的竞争代际，客户端按已被取代收尾，不再覆盖后来者。
  if (auto *superseded = std::get_if<blobdir::BlobDirectory::PutSession::Superseded>(&*res)) {
    // 撤销待发布的私有绑定，仅在缓存仍指向先前观察代际时要求刷新。
    d.blobTable.commitSuperseded(*h.inode, superseded->observedBefore);
    // 保留被取代这一结果，让上层决定空对象会话能否继续。
    co_return std::move(*res);
  }

  // 按请求起始修订号合并发布结果，私有编号同时保存自己的已发布属性。
  d.blobTable.commitPublished(*h.inode, ctx.session.attr(), startedAt);
  // 返回发布信息，封存与否由本次同步的语义决定。
  co_return std::move(*res);
}

// 将客户端的提交结果转换成同一文件句柄可重放的同步状态。
CoTryTask<void> sealCommit(BlobVirtFileHandle &h, Result<CommitResult> result) {
  auto &ctx = *h.put;
  // 失败必须保留具体错误，后续同步不会重新执行索引写入。
  if (result.hasError()) {
    // 通过统一封存路径发布失败并唤醒竞争者。
    co_return co_await sealPut(ctx, makeError(result.error()));
  }
  // 已发布和被取代都按同步成功收尾，二者的缓存处理已在提交阶段完成。
  co_return co_await sealPut(ctx, Void{});
}
}  // namespace

// 按刷新来源、写入归属和提交模式决定等待、发布或中止。
CoTryTask<void> BlobFileNode::sync(VirtFileHandle &fh, bool isFsync, uint64_t lockOwner) {
  // 同一打开文件的多个描述符共享这里的写入上下文。
  auto &h = static_cast<BlobVirtFileHandle &>(fh);
  // 只读句柄没有待提交状态，关闭刷新和显式同步都可直接成功。
  if (!h.put) {
    // the kernel flushes every close, read fds included: no-op success
    co_return Void{};
  }
  // 取得该句柄唯一的提交状态，供多个同步请求共同判定。
  auto &ctx = *h.put;
  // 在锁内检查终态并选出收尾者，防止两个请求同时提交。
  auto lock = co_await ctx.mtx.co_scoped_lock();
  // 已封存时只重放结果，无需再次检查目录或访问存储。
  if (ctx.sealed()) {
    // 显式同步还要拒绝已成功中止的会话。
    co_return ctx.syncResult(isFsync);
  }
  // 另一协程已经取得收尾权，当前同步只能等待它发布终态。
  if (ctx.finalizing) {
    // Another flush/fsync owns commit or abort with the lock released. Wait
    // for its terminal result; an fsync losing to abort must fail.
    // 先解锁让收尾者能重新加锁保存结果。
    lock.unlock();
    // 完成信号在终态写入后发出，即使先发出也不会丢失唤醒。
    co_await ctx.finalDone;
    // 唤醒后终态不再改变，按本请求是否显式同步解释中止结果。
    co_return ctx.syncResult(isFsync);
  }
  // 只有关闭刷新需要区分首次写入和所有者，显式同步不受此限制。
  if (!isFsync) {
    // 尚无所有者说明还没有写请求，关闭可能来自共享描述符之一。
    if (!ctx.owner.has_value()) {
      // 手动模式不靠关闭发布空对象，已完成空提交也不应重复写索引。
      if (ctx.manualCommit || ctx.emptyPublished) {
        // 保持会话可用，其他描述符仍可能发起首次写入。
        co_return Void{};
      }
      // 自动空提交也会改变名称，只读时不提交且不封存。
      if (d.userConfig.readonly(h.ui)) {
        co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
      }
      // Keep the mutex while publishing the empty generation. This path uses
      // no staging buffer; concurrent writes wait and may continue afterwards.
      // 空提交无需借暂存缓冲区，持锁等待使并发首写能在完成后继续。
      auto result = co_await commitPut(h);
      // 替换即使已被取代也允许续写，独占创建则必须确认空代已发布。
      if (!result.hasError() && (ctx.session.mode() == blobdir::BlobDirectory::PutMode::kReplace ||
                                 std::holds_alternative<Published>(*result))) {
        // 该标志只说明空提交无需重做，首写会另起一代，不能据此推断名称仍指向空代。
        ctx.emptyPublished = true;
        // 仅结束这次刷新，保留会话直到续写、显式同步或最后关闭。
        co_return Void{};
      }
      // Any failed empty commit seals the handle and replays its error on later syncs.
      // 不满足继续条件时先阻止并发读写，再交给封存路径。
      ctx.finalizing = true;
      // 封存函数会重新取锁，调用前必须解除当前持有。
      lock.unlock();
      // 保存空提交的终态，使后续同步不会重复尝试失败的提交。
      co_return co_await sealCommit(h, std::move(result));
    }
    // Once writing has started, only the owner's close may end the session.
    // 已发生写入时，其他所有者关闭共享描述符不应提前结束写入。
    if (*ctx.owner != lockOwner) {
      // 非所有者的刷新直接成功，所有者仍能继续写。
      co_return Void{};
    }
  }
  // 即将收尾时复查挂载策略，拒绝时尚未取得独占收尾权。
  if (d.userConfig.readonly(h.ui)) {
    co_return makeError(StatusCode::kReadOnlyMode, "fuse mounted read-only");
  }
  // 只有手动模式的关闭刷新选择中止，显式同步始终请求提交。
  const bool abort = !isFsync && ctx.manualCommit;
  // Owner flush, or any fsync: fsync is an explicit persistence request and
  // needs no ownership - a zero-write fsync commits an empty blob (or seals
  // its earlier publication). Become the runner and
  // release the lock: from here to the seal, `finalizing` alone fences the
  // session (writes reject, syncs wait, release cannot arrive before our
  // reply), and the mutex is free for the whole commit — its storage RPCs and
  // staging-pool wait must not block the fd's write path (BlobDir.h).
  // 在锁内标明唯一收尾者，后续读写拒绝进入，其他同步等待完成信号。
  ctx.finalizing = true;
  // 释放互斥锁再等待存储和暂存池，让已借缓冲区的读写请求有机会退出。
  lock.unlock();
  // 显式同步若只遇到先前完成的空提交，无需再次发布同一代。
  if (ctx.emptyPublished && !ctx.owner.has_value()) {
    // 直接固定成功状态，从此不能再用该句柄续写。
    co_return co_await sealPut(ctx, Void{});
  }
  // 手动模式已有写入却未显式同步，由所有者关闭触发中止。
  if (abort) {
    // 清理未发布数据并记录中止，避免等待中的显式同步误报成功。
    co_return co_await abortAndSeal(h);
  }
  // 执行提交并封存其结果，提交失败同样会结束会话。
  co_return co_await sealCommit(h, co_await commitPut(h));
}

// 解析对象写句柄的提交模式控制请求。
CoTryTask<void> BlobFileNode::ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input) {
  // 使用当前打开文件的上下文，模式变更不会影响其他独立打开。
  auto &h = static_cast<BlobVirtFileHandle &>(fh);
  // 仅写会话支持设置提交模式，其他命令或读句柄返回不支持。
  if (cmd != lib::fuse::HF3FS_IOC_BLOB_SET_COMMIT_MODE || !h.put) {
    co_return makeError(StatusCode::kNotSupported, "ioctl requires a blob put handle");
  }
  // 要求输入恰好容纳一个无符号三十二位值，避免截断或忽略多余字节。
  if (input.size() != sizeof(uint32_t)) {
    co_return makeError(StatusCode::kInvalidArg, "blob commit mode requires uint32_t");
  }
  uint32_t mode;
  // 从字节序列复制到对齐的本地变量，无需假定输入地址的对齐方式。
  std::memcpy(&mode, input.data(), sizeof(mode));
  // 下层校验枚举并在锁内检查写入及收尾状态，原子写入口禁止改为自动模式。
  co_return co_await h.put->setCommitMode(mode);
}

// 在最后释放句柄时处理遗漏的收尾动作，随后归还打开计数。
CoTask<void> BlobFileNode::release(meta::InodeId ino, VirtFileHandle &fh) {
  // 上层在协程返回后销毁句柄，等待期间上下文仍由句柄持有。
  auto &h = static_cast<BlobVirtFileHandle &>(fh);
  // 读句柄只需归还打开引用，写句柄另有会话清理责任。
  if (h.put) {
    auto &ctx = *h.put;
    // 将放弃事件带到锁外统计，避免与正常封存重复扣减。
    bool abandon = false;
    // 区分从未写入和已有写请求的放弃，决定告警及计数类别。
    bool zeroWrite = false;
    {
      // 与写入和同步共用会话锁，检查是否仍有其他协程负责收尾。
      auto lock = co_await ctx.mtx.co_scoped_lock();
      // 正常释放应晚于同步应答，异常交错时也不能中止正在提交的会话。
      if (ctx.finalizing) {
        // cannot happen: the kernel orders RELEASE after every flush/fsync reply
        // on the open file, and the runner replies only after the seal. If it
        // does, wait the commit out — the handle must outlive the runner, and a
        // running commit is never aborted.
        XLOGF(DFATAL, "BUG: blob put release with finalization in flight");
        // 释放会话锁，允许正在运行的收尾者写入终态。
        lock.unlock();
        // 等待收尾者完成后再让上层销毁句柄。
        co_await ctx.finalDone;
      // 已封存的会话已完成记账，仅未封存者需要补做收尾。
      } else if (!ctx.sealed()) {
        // 自动空提交已返回成功且没有续写，即使空代已被取代也无需再提交。
        if (ctx.emptyPublished && !ctx.owner.has_value()) {
          // 标记本次释放负责封存，防止其他请求接手。
          ctx.finalizing = true;
          // 放锁后调用内部会自行加锁的封存函数。
          lock.unlock();
          // 只封存成功结果并结束活跃计数，不再写入索引。
          co_await sealPut(ctx, Void{});
        // 手动模式直到最后释放仍未提交时，即使没有写入也要中止。
        } else if (ctx.manualCommit) {
          // 在锁内取得中止权，阻止后续请求使用待清理的会话。
          ctx.finalizing = true;
          // 锁外等待客户端清理可能已写出的数据块。
          lock.unlock();
          // 撤销尚未发布的私有编号并封存中止结果。
          co_await abortAndSeal(h);
        } else {
          // A normal AUTO flush publishes an empty blob or seals the owner's
          // data. If FLUSH was skipped, unreferenced
          // data remains for scrub and is surfaced by the abandoned counter.
          // 自动模式未能收尾时只记录放弃，既不补交索引，也不在此清扫已写出的数据块。
          ctx.finalResult = makeError(MetaCode::kNotFound, "blob put abandoned at close");
          // 是否有所有者表示是否发生过写请求，不按对象长度推断。
          zeroWrite = !ctx.owner.has_value();
          // 标记这条路径尚未经过统一封存，需要在锁外单独记账。
          abandon = true;
        }
      }
    }
    // 仅自动模式放弃路径需要自行补齐会话计数。
    if (abandon) {
      // 有过写请求却未刷新时额外告警，空会话仅计数。
      XLOGF_IF(CRITICAL, !zeroWrite, "blob put session with data abandoned at release (flush never came)");
      // 该路径没有调用封存函数，在此归还唯一一次活跃计数。
      countBlobSessions(-1);
      // 分开统计从未写入与写后放弃，便于定位遗漏刷新。
      countPutEvent(zeroWrite ? "abandoned_empty" : "abandoned");
    }
  }
  // 归还读写句柄共有的打开计数，最后一份查找引用也已释放时才解除绑定。
  d.blobTable.closeHandle(ino);
  co_return;
}

// 依据属性变更掩码拒绝截断，兼容模式下返回未修改的对象属性。
CoTryTask<VirtAttrs> BlobFileNode::setattr(meta::InodeId ino,
                                           const struct stat &attr,
                                           int toSet,
                                           const meta::UserInfo &ui) {
  // 不采用调用者提交的属性值，是否允许空操作由变更种类决定。
  (void)attr;
  (void)ui;
  // 先确认编号仍有绑定，使无效请求优先得到不存在错误。
  auto inode = d.blobTable.get(ino);
  // 绑定消失后既不能修改属性，也不能伪造兼容应答。
  if (!inode) {
    co_return makeError(MetaCode::kNotFound, "blob entry not bound");
  }
  // 只要请求包含大小变更就拒绝，即使同时启用了忽略属性设置的选项。
  if (toSet & FUSE_SET_ATTR_SIZE) {
    // truncate/ftruncate never drive blob sessions: O_TRUNC in the open flags
    // is the only activation protocol - supporting ftruncate would
    // reintroduce the lazily-armed session state this design removed
    // 截断替换只能由打开标志启动，单独修改大小不会建立写会话。
    co_return makeError(MetaCode::kNoPermission, "no truncate on blob entries");
  }
  // 未启用兼容选项时，其他属性修改也一律拒绝。
  if (!d.config->blob_dir().noop_setattr()) {
    co_return makeError(MetaCode::kNoPermission, "setattr disabled on blob entries");
  }
  // Keep the same existence, revalidation and private-attribute rules as getattr.
  // 复用属性查询重新检查名称和私有状态，返回真实属性而不写入请求值。
  co_return co_await getattr(ino, ui);
}

}  // namespace hf3fs::fuse
