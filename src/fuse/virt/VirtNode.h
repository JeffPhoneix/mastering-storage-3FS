#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::storage::client {
// 虚拟文件读写借用存储客户端的注册缓冲区描述，不在此处管理内存。
class IOBuffer;
}  // namespace hf3fs::storage::client

namespace hf3fs::fuse {
// 目录打开和释放钩子共用同一份 FUSE 目录句柄。
struct DirHandle;

// The process behind a request, as the kernel reports it in the daemon's pid
// and user namespaces, before any root user mapping.
// 保留内核报告的调用者身份，访问进程描述符时不能用映射后的业务用户替代。
struct VirtCaller {
  // proc_tgid 从请求线程查进程号，查不到 Tgid 时沿用线程号，零表示调用者不可见。
  pid_t tgid = 0;  // 0 when the caller is not visible in the daemon's pid namespace
  // 请求线程编号用于选择它自己的描述符表。
  pid_t tid = 0;
  // 映射前的用户编号用于核对共享内存和管道属主。
  uid_t uid = 0;
};

// A virtual inode, stated exactly as the kernel will be told - nothing more.
// Virtual entries never fabricate a meta::Inode, so no invented fields
// (layouts, link counts, parent ids) exist to leak into code paths that
// treat them as real inodes.
// 只描述要交给内核的虚拟属性，避免让虚拟条目进入真实 inode 缓存。
struct VirtAttrs {
  // 编号的标签选择节点，载荷由对应节点解析。
  meta::InodeId id;
  // 类型位决定 stat 的填写方式，低位权限随应答一起返回。
  mode_t mode = 0;  // type bits + permissions (S_IFDIR / S_IFLNK / S_IFREG | perm)
  // 作为 st_uid 报告的属主编号，默认是零。
  uid_t uid = 0;
  // 作为 st_gid 报告的组编号，可由请求身份覆盖。
  gid_t gid = 0;
  // 链接目标同时供 readlink 和链接长度计算使用。
  std::string target;   // symlink target, empty otherwise; also a symlink's st_size
  // 普通文件的逻辑字节数，按每块 512 字节向上取整得到 st_blocks。
  uint64_t length = 0;  // S_IFREG only: st_size
  // S_IFREG only: reported as st_blksize - a blob entry states its directory
  // layout's chunkSize. 0 = unstated: st_blksize stays 0. st_blocks is always
  // the length in 512-byte units, like a regular file without physicalSize.
  // 普通文件报告的块大小，零表示节点未提供布局信息。
  uint32_t chunkSize = 0;
  // reported as atime/mtime/ctime alike; zero = "no timestamp", shown as the
  // fixed time the virtual tree has always shown
  // 非零时同时填写三种文件时间，零值由适配层替换为固定时间。
  UtcTime mtime{};
  // per-reply timeout overrides for entry replies; nullopt = the global
  // config (the pre-existing behavior of every node)
  // 按秒覆盖这次名称到编号的缓存期限，零要求下次重新查名。
  std::optional<double> entryTimeout{};
  // 按秒覆盖这次属性缓存期限，留空沿用入口初始化值。
  std::optional<double> attrTimeout{};

  // 只取类型位判断是否可作为目录。
  bool isDirectory() const { return S_ISDIR(mode); }
  // 识别链接以便上层选择链接缓存期限并读取目标。
  bool isSymlink() const { return S_ISLNK(mode); }
  // 普通文件按逻辑长度填写大小和块数。
  bool isFile() const { return S_ISREG(mode); }
};

// 用给定编号和权限构造虚拟目录，调用方无需自行拼接类型位。
VirtAttrs makeVirtDir(meta::InodeId id, uint32_t perm);
// 用目标文本和可选属主构造链接属性，返回值自行持有目标。
VirtAttrs makeVirtSymlink(meta::InodeId id, std::string target, uint32_t perm, uint32_t uid = 0, uint32_t gid = 0);

// Both readdir flavors take names, ids and types from this snapshot.
// READDIRPLUS obtains current attributes separately through getChildrenAttrs().
// 目录快照中的一项把列举名称与当时的编号和类型绑定。
struct VirtEntry {
  // 分页时按此名称计算目录记录长度并打包。
  std::string name;
  // 普通枚举直接使用快照属性，增强枚举另取当前属性。
  VirtAttrs attrs;
};
// a listing snapshot. a node may hand out a snapshot that owns per-entry
// state (e.g. lookup references, see the accounting contract below) via a
// custom deleter; consumers just hold the pointer for as long as they page it
// 目录句柄共享整份列表，自定义删除器可在最后一次释放时归还引用。
using VirtEntries = std::shared_ptr<std::vector<VirtEntry>>;

// A batch of current attributes, in request order. A missing inode has no
// attributes and owns no credit. With retain=true, each successful item owns
// one lookup credit (including repeated ids), acquired with its state lookup.
// With retain=false the batch owns no lookup references.
// Until a successful reply transfers all credits to the kernel, destruction
// returns them: batch errors, packing failures and failed replies cannot leak.
// 批次在应答交付前代管本页查询引用，失败退出时自动归还。
class VirtAttrBatch {
 public:
  // 每个输入编号对应一个可空属性，缺项不改变后续位置。
  using Items = std::vector<std::optional<VirtAttrs>>;
  // 回收函数借用整批属性，按非空项逐个结算引用。
  using Releaser = std::function<void(std::span<const std::optional<VirtAttrs>>)>;

  // 按请求数量预留空位，无引用状态的节点可省略回收函数。
  explicit VirtAttrBatch(size_t count, Releaser releaser = {})
      : attrs(count),
        releaser_(std::move(releaser)) {}
  // 禁止复制构造，避免两份批次重复归还同一批引用。
  VirtAttrBatch(const VirtAttrBatch &) = delete;
  // 禁止复制覆盖，防止丢失原有回收责任。
  VirtAttrBatch &operator=(const VirtAttrBatch &) = delete;
  // 移动构造同时接管结果和回收责任。
  VirtAttrBatch(VirtAttrBatch &&other) noexcept
      : attrs(std::move(other.attrs)),
        // 清空来源回调，使移出对象析构时不再结算。
        releaser_(std::exchange(other.releaser_, {})) {}
  // 移动赋值需先结清当前批次，再接收另一页的引用。
  VirtAttrBatch &operator=(VirtAttrBatch &&other) noexcept {
    // 自移动时保留原批次，避免提前归还仍在使用的引用。
    if (this != &other) {
      // 覆盖属性前按旧列表调用原回收函数。
      release();
      // 保持新批次的请求位置与属性一一对应。
      attrs = std::move(other.attrs);
      // 取走并清空来源回调，确保只有接收方负责释放。
      releaser_ = std::exchange(other.releaser_, {});
    }
    return *this;
  }
  // 未成功交付的批次离开作用域时统一回收。
  ~VirtAttrBatch() { release(); }

  // handleReaddirplus 仅在 fuse_reply_buf 返回零时清除回调，随后由 forget 结算。
  void transferToKernel() { releaser_ = {}; }

  // 打包方按页内下标访问，空项仅保留快照中的编号和类型信息。
  Items attrs;

 private:
  // 析构或移动覆盖时按当前批次的归属决定是否结算。
  void release() {
    // 无状态批次、已移出或已交付的批次都没有待执行回调。
    if (releaser_) {
      // 属性数组仍有效时同步交给节点，供它定位要归还的引用。
      releaser_(attrs);
    }
  }
  // 非空表示本对象仍负有批次回收责任。
  Releaser releaser_;
};

// Per-open state of a virtual file, minted by open/create and owned by the
// fuse FileHandle. What lives behind it is the serving node's business; the
// fuse handlers only carry it between the node's data-plane hooks and copy
// the open flags below into the kernel reply.
// 一次打开对应一个多态句柄，由外层 FileHandle 独占保存。
struct VirtFileHandle {
  // 通过基类指针销毁时也要执行具体会话的配额或订阅清理。
  virtual ~VirtFileHandle() = default;
  // 默认直通读写，让每次访问进入节点自己的处理逻辑。
  bool directIo = true;
  // 默认不要求内核在打开后保留既有页缓存。
  bool keepCache = false;
  // 默认不开启并行直接写，具体节点可按自身并发约束调整。
  bool parallelDirectWrites = false;
};

// The operation interface of virtual inodes.
//
// A VirtNode serves a *category* of inodes and is the sole authority for
// them. There are two dispatch layers, each with its own id addressing:
//  - tag dispatch: a virtual inode id encodes its serving node in its tag
//    nibble (the layout lives in fbs/meta/Common.h, the dispatch in
//    virtNodeOf in fuse/virt/VirtTree.cc), and every question about such an
//    id - including the dirs the node is exposed as (payload 0 of its tag) -
//    is answered by the node's own getattr;
//  - content dispatch: a *real* meta
//    inode may be claimed by content (virtNodeOfInode), in which case the
//    claiming node serves the directory's content operations (lookup / list /
//    create / unlink) addressed by the real parent id, while
//    the directory's own identity operations stay on the normal meta path.
// A node may serve several directories (content dispatch does), so the
// directory-content operations all carry the parent id.
//
// What a node stores to answer is its own business: an authority table
// (IovTable, UserConfig, RmRfNode's one-shots), a constant (the version
// symlink), or nothing but code. Ids may appear in the directory tree at
// several places or nowhere at all (rm-rf's one-shot reply symlinks). Parent
// directories keep only dentries - (name, id) pairs (see StaticVirtDir) -
// and ask the serving node for attributes. Nothing about virtual inodes
// lives outside the nodes - in particular not in FuseClients::inodes, which
// holds real meta inodes only.
//
// LOOKUP REFERENCE ACCOUNTING (nodes keeping per-entry state only; a no-op
// for stateless nodes). The credit side is built into the hook semantics, in
// line with the add_entry pre-credit convention of the real-inode path:
//  - lookup / create: success = the kernel will hold one lookup reference of
//    the returned id (fuse_reply_entry / fuse_reply_create each count one);
//    the node pre-credits it before returning. Failed LOOKUP/CREATE delivery
//    returns the credit via the child's forget hook; CREATE also releases its
//    undelivered handle. Other entry-reply paths retain their existing accounting.
//  - list: the snapshot itself holds one reference per entry, returned by
//    the snapshot's destructor (custom deleter). The snapshot lives on the
//    DirHandle, so the references pin every listed binding until the handle
//    is released - including snapshots discarded by losing the
//    ensureVirtEntries compare-exchange race.
//  - getChildrenAttrs / readdirplus: after selecting a page that fits, the handler
//    calls the listing node's getChildrenAttrs(retain=true). Each success owns
//    one extra credit in a VirtAttrBatch; missing/invalid entries own none
//    and are emitted with nodeid 0. A successful reply transfers the credits
//    to the kernel, otherwise batch destruction returns them. Nonzero ids
//    retain attribute caching but use entry_timeout 0, so names must be
//    revalidated. No separate handler-side retain is needed.
//  - forget(ino, n) settles n credits. A binding whose credits hit zero (and
//    with no open file handle) may be dropped; forgets and snapshot
//    destructions arrive in any order without underflow (a delivered entry
//    holds >= 2 credits, each side returns its own).
//
// Every operation is a coroutine returning a Result, so implementations are
// free to do RPCs - but nodes never see the fuse request or send replies,
// the fuse handlers own all of that. The one fuse-adjacent thing a node may
// do is invalidate kernel caches (notify_inval_*) for dentries it knows
// went stale. Everything not overridden keeps the default "not supported"
// behavior.
// 按编号或真实目录内容选中的服务接口，只返回操作结果，由 AsyncFuse 发送应答。
class VirtNode {
 public:
  // 允许目录或虚拟树通过基类智能指针释放具体节点。
  virtual ~VirtNode() = default;

  // defaults: kNotFound (-> ENOENT)
  // 按父编号和名称查子项，有状态节点成功时需预记一次内核查询引用。
  virtual CoTryTask<VirtAttrs> lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui);
  // the attributes of `ino`, regenerated per request or from the node's own
  // state; symlink targets ride along in VirtAttrs::target, so there is no
  // separate readlink. defaults: kNotFound
  // 按编号取当前属性，链接还需在目标字段中提供 readlink 内容。
  virtual CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui);
  // Current attributes for ids from this node's list(), in input order.
  // Child-node routing belongs to the listing node, not the fuse handler.
  // retain is explicit: false leaves
  // reference counts unchanged; true owns one credit per success (above).
  // The default calls getattr per id, for nodes serving their own listed
  // children without per-entry reference state. Other directories override;
  // stateful listings acquire attributes and credits under the same lock.
  // kNotFound is a missing item; other failures fail the batch. Never bind
  // an unknown id or rediscover a missing inode from an old list snapshot.
  // 按输入次序返回可空属性，要求保留引用时由批次管理交付前的回收。
  virtual CoTryTask<VirtAttrBatch> getChildrenAttrs(std::span<const meta::InodeId> inos,
                                                    const meta::UserInfo &ui,
                                                    bool retain);
  // List the directory `ino` served by this node. Must not return "." or
  // ".."; the fuse handlers consume every listed entry without special cases.
  // Defaults: empty listing.
  // 返回不含点和双点的共享快照，供同一目录句柄跨页使用。
  virtual CoTryTask<VirtEntries> list(meta::InodeId ino, const meta::UserInfo &ui);

  // create an entry via symlink, returning the attrs the entry reply should
  // carry. defaults: kNoPermission (-> EPERM)
  // 以目标文本和名称执行链接命令，同时提供业务用户与内核原始身份。
  virtual CoTryTask<VirtAttrs> symlink(meta::InodeId parent,
                                       const std::string &link,
                                       const std::string &name,
                                       const meta::UserInfo &ui,
                                       const VirtCaller &caller);
  // defaults: kNoPermission (-> EPERM)
  // 由父节点解释要移除的名字，失败由 FUSE 层转换为系统错误。
  virtual CoTryTask<void> unlink(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui);
  // 目标节点接收源父编号和新旧名称，可将移入动作解释为控制命令。
  virtual CoTryTask<void> renameInto(meta::InodeId srcParent,
                                     const std::string &srcName,
                                     const std::string &dstName,
                                     const meta::UserInfo &ui);

  // partial setattr support (content-dispatched files may accept some
  // classes, see the blob node). defaults: kNoPermission
  // 只处理 toSet 指明的属性变更，成功需返回可应答的新属性。
  virtual CoTryTask<VirtAttrs> setattr(meta::InodeId ino, const struct stat &attr, int toSet, const meta::UserInfo &ui);

  /* the data plane. open/create capture everything a later read/write/sync
     needs (including the caller's UserInfo) inside the returned handle;
     read/write follow the storage client convention that `data` points into
     `buffer`'s registered memory, the handlers own the buffer lease. */

  // open the virtual file `ino`. defaults: kNoPermission
  // 按打开标志和用户建立独占句柄，后续数据操作沿用该句柄状态。
  virtual CoTryTask<std::unique_ptr<VirtFileHandle>> open(meta::InodeId ino, int flags, const meta::UserInfo &ui);
  // create + open `name` under the claimed directory `parent` (content
  // dispatch). pre-credits one lookup reference of the returned id (see the
  // accounting contract above). defaults: kNoPermission
  // 一次返回新条目属性和已打开句柄，创建应答失败时上层分别撤销引用和打开状态。
  virtual CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> create(meta::InodeId parent,
                                                                                  const std::string &name,
                                                                                  mode_t mode,
                                                                                  int flags,
                                                                                  const meta::UserInfo &ui);
  // read/write [off, off+len) through the open handle; return bytes done.
  // `lockOwner` is the kernel's per-open-file-table identity riding the WRITE
  // request (FUSE_WRITE_LOCKOWNER). defaults: kNoPermission
  // 从字节偏移处读入上层借出的注册内存，返回实际可应答字节数。
  virtual CoTryTask<uint64_t> read(VirtFileHandle &fh,
                                   uint64_t off,
                                   uint8_t *data,
                                   uint64_t len,
                                   storage::client::IOBuffer *buffer);
  // 从借用缓冲区消费指定范围，写请求的锁属主可用于区分共享句柄的写入者。
  virtual CoTryTask<uint64_t> write(VirtFileHandle &fh,
                                    uint64_t off,
                                    const uint8_t *data,
                                    uint64_t len,
                                    storage::client::IOBuffer *buffer,
                                    uint64_t lockOwner);
  // flush (isFsync = false, lockOwner from the FLUSH request) and fsync
  // (isFsync = true; FUSE_FSYNC carries no lock owner, callers pass 0)
  // share this hook. The shared status-code mapping converts kNotImplemented to
  // EOPNOTSUPP, avoiding connection-wide fsync disabling. Default: kNoPermission.
  // 区分带锁属主的 flush 与不携带属主的 fsync，由节点决定提交语义。
  virtual CoTryTask<void> sync(VirtFileHandle &fh, bool isFsync, uint64_t lockOwner);
  // Input-only handle controls. The handler owns FUSE replies; nodes validate
  // their command/payload and keep all per-open policy here. Default: ENOTSUP.
  // 处理仅带输入的控制命令，输入视图由当前请求提供。
  virtual CoTryTask<void> ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input);
  // The callback owns a kernel poll subscription; retain it until notification or release.
  // 返回当前就绪掩码，需要后续唤醒时由节点保存传入的订阅回调。
  virtual CoTryTask<unsigned> poll(VirtFileHandle &fh, std::function<int()> notify);
  // last close of the open handle; never an error. defaults: no-op
  // 最后关闭时清理节点状态，外层仍负责销毁句柄对象。
  virtual CoTask<void> release(meta::InodeId ino, VirtFileHandle &fh);

  // the kernel returned `n` lookup references of `ino` and won't use the id
  // again until it is looked up anew; only nodes keeping per-entry state need
  // to care (rm-rf's one-shot symlinks, the blob binding table). defaults: no-op
  // 按内核归还的次数结算查询引用，独立于文件句柄的关闭。
  virtual CoTask<void> forget(meta::InodeId ino, uint64_t n);

  // the rm-rf dir: its entries are one-shot command results rather than real
  // dentries, so after replying the handler tells the kernel to drop the
  // entry again
  // 删除命令成功后，上层先调用应答函数再排队失效目标名，不检查应答是否送达。
  virtual bool isRmRf() const { return false; }

  // dir handle hooks, defaults: no-op (iovs uses them for owner bookkeeping)
  // 在目录打开时允许节点向句柄记录资源归属。
  virtual CoTask<void> opendir(DirHandle &dh);
  // 正常释放和打开应答失败都要撤销登记，后者由 handleOpendir 直接调用。
  virtual CoTask<void> releasedir(DirHandle &dh);
};
}  // namespace hf3fs::fuse
