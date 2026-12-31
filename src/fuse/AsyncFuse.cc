#include "AsyncFuse.h"

#include <algorithm>
#include <array>
#include <asm-generic/errno-base.h>
#include <asm-generic/errno.h>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <folly/Range.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/Utility.h>
#include <folly/json.h>
#include <folly/logging/xlog.h>
#include <fstream>
#include <iostream>
#include <linux/fs.h>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <poll.h>
#include <set>
#include <sstream>
#include <string>
#include <sys/types.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FuseCapabilities.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/OptionalUtils.h"
#include "common/utils/Path.h"
#include "common/utils/RequestInfo.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "common/utils/VersionInfo.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "fmt/core.h"
#include "fmt/format.h"
#include "fuse/FuseNotify.h"
#include "fuse/FusePoll.h"
#include "fuse/FuseRequestObservation.h"
#include "fuse/FuseTimes.h"
#include "fuse/IoRing.h"
#include "fuse/MetaJsonIoctl.h"
#include "fuse/ProcInfo.h"
#include "fuse/RemovalMetrics.h"
#include "fuse/virt/MetaJsonNode.h"
#include "fuse/virt/RmRfNode.h"
#include "fuse/virt/VirtTree.h"
#include "fuse_lowlevel.h"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wc99-extensions"
#pragma clang diagnostic ignored "-Wflexible-array-extensions"
#include "fuse_kernel.h"
#pragma clang diagnostic pop
#include "lib/api/fuse.h"
#include "lib/api/hf3fs.h"

namespace hf3fs::fuse {
// 文件内的辅助协程与成员函数共用单例持有的挂载状态。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

// 在读取请求身份时应用根用户映射，后续按映射后的用户选策略。
fuse_ctx getRequestContext(fuse_req_t req) { return d.rootUserMapping.map(*fuse_req_ctx(req)); }

// 按挂载配置建立承接低层回调的协程池。
void AsyncFuse::init(const FuseConfig &config) {
  // 工作协程配置与执行器分片数分别传入池。
  pool_ = std::make_unique<DynamicCoroutinesPool>(config.async_fuse_worker(),
                                                  "async_fuse_worker",
                                                  config.async_fuse_executor_shards(),
                                                  true);
  // 启动消费端后才能交给 FuseOps 投递任务。
  pool_->start();
}

// 所有操作共用计数器，以操作名和用户区分样本。
monitor::CountRecorder fuseOp{"fuse.op"};
// 按调用点传入的操作名和用户累计次数，计数本身不区分成败。
void record(std::string_view op, uid_t uid) {
  fuseOp.addSample(
      1,
      {{monitor::TagKey::kInstance, std::string(op)}, {monitor::TagKey::kUid, folly::to<std::string>(uid)}});
}

// 把借用的内核请求接入下游可查询的取消上下文。
class RequestInfo : public hf3fs::RequestInfo, folly::NonCopyableNonMovable {
 public:
  // 只保存请求指针，回复后不能再通过它读取调用者。
  RequestInfo(fuse_req_t req)
      : req_(req) {}

  // 在浅拷贝的上下文中安装本次请求，作用域结束时恢复原上下文。
  static auto set(fuse_req_t req) {
    return folly::ShallowCopyRequestContextScopeGuard(hf3fs::RequestInfo::token(), std::make_unique<RequestInfo>(req));
  }

  // 用发起进程号标识来自挂载端的请求。
  std::string describe() const override { return fmt::format("{}@fuse", fuse_req_ctx(req_)->pid); }
  // 在下游检查取消时才查询内核的中断状态。
  bool canceled() const override {
    // 关闭中断支持时即使请求被打断也继续执行。
    if (!d.config->enable_interrupt()) {
      return false;
    }
    // 此处只报告中断，不撤销已经提交的存储操作。
    return fuse_req_interrupted(req_);
  }

 private:
  // 请求由低层接口管理，此对象不负责应答或释放。
  fuse_req_t req_;
};

// 将请求上下文的有效期限定为等待指定异步操作的期间。
template <typename Awaitable>
auto withRequestInfo(fuse_req_t req,
                     Awaitable &&awaitable) -> folly::coro::Task<typename folly::coro::semi_await_result_t<Awaitable>> {
  // 守卫跨越挂起点，让被等待的操作能查询当前请求。
  auto guard = RequestInfo::set(req);
  // 原样返回下游结果，错误仍由调用方选择应答方式。
  co_return co_await std::forward<Awaitable>(awaitable);
}

namespace {
// File type bits of a directory entry for readdir; 0 (DT_UNKNOWN) when the entry cannot tell.
// 从轻量目录项推导类型，普通目录枚举无需逐项读取完整属性。
mode_t entryTypeMode(const DirEntry &ent) {
  // 普通文件只需提供文件类型位。
  if (ent.isFile()) return S_IFREG;
  // 目录类型让调用者能识别可继续遍历的项。
  if (ent.isDirectory()) return S_IFDIR;
  // 符号链接保留自身类型，不解析目标。
  if (ent.isSymlink()) return S_IFLNK;
  // 特殊项还需子类型才能区分套接字和命名管道。
  if (ent.isSpecial() && ent.specialKind) return *ent.specialKind == meta::Special::Kind::Socket ? S_IFSOCK : S_IFIFO;
  // 缺少类型信息时留给内核按未知类型处理。
  return 0;
}

// 将元数据快照转换为内核属性，调用方负责先合入本地修改。
void fillLinuxStat(struct ::stat &statbuf, const Inode &inode) {
  // 这些节点不提供设备号。
  statbuf.st_dev = statbuf.st_rdev = 0;
  // 使用挂载端的编号映射，保持目录项和属性里的编号一致。
  statbuf.st_ino = linux_ino(inode.id);

  // 文件和目录取各自布局的块大小，其他类型不声明建议块大小。
  statbuf.st_blksize = inode.isFile()        ? inode.asFile().layout.chunkSize.u32()
                       : inode.isDirectory() ? inode.asDirectory().layout.chunkSize.u32()
                                             : 0;

  // 从节点变体确定类型位，特殊节点再按种类区分。
  auto type = inode.isFile()        ? S_IFREG
              : inode.isDirectory() ? S_IFDIR
              : inode.isSymlink()   ? S_IFLNK
              : inode.isSpecial()   ? (inode.asSpecial().kind == meta::Special::Kind::Socket ? S_IFSOCK : S_IFIFO)
                                    : 0;
  // 未知变体无法构造有效模式，此处会触发致命日志。
  XLOGF_IF(FATAL, !type, "Invalid inode type, {}", inode);

  // 只保留权限相关位，再拼入由节点类型决定的高位。
  statbuf.st_mode = (inode.acl.perm.toUnderType() & ALLPERMS) | type;
  // 链接数来自元数据，与本地查找引用计数无关。
  statbuf.st_nlink = inode.nlink;
  // 所有者和所属组取自访问控制信息。
  statbuf.st_uid = inode.acl.uid.toUnderType();
  statbuf.st_gid = inode.acl.gid.toUnderType();
  // 文件报告逻辑字节数，链接报告目标路径长度，其余为零。
  statbuf.st_size = inode.isFile()      ? inode.asFile().length
                    : inode.isSymlink() ? inode.asSymlink().target.native().size()
                                        : 0;
  // 仅普通文件计算占用块数。
  if (inode.isFile()) {
    // 优先用物理大小，缺失时按逻辑大小向上取整到每块 512 字节。
    statbuf.st_blocks = folly::divCeil(inode.asFile().physicalSize.value_or(statbuf.st_size), 512);
  } else {
    // 非文件即便有链接目标长度也不计数据块。
    statbuf.st_blocks = 0;
  }
  // 分别转换访问、内容修改和属性变更时间。
  setTime(statbuf.st_atim, inode.atime);
  setTime(statbuf.st_mtim, inode.mtime);
  setTime(statbuf.st_ctim, inode.ctime);
}

// virtual inodes: report exactly what VirtAttrs states. every remaining stat
// field is an explicit choice rather than a fabricated meta default: nlink is
// a plain 1, blksize stays 0 unless the attrs state a chunkSize - blob
// entries do, everything else keeps the historical 0 (the old fabricated
// meta::Inodes yielded 0 too - their default-constructed layouts had
// chunkSize 0 - and the kernel substitutes its per-sb block size for a 0
// blksize, so userspace sees 4 KiB either way), and times report
// VirtAttrs::mtime when stated, else pin to the 2023-06-01 constant the
// virtual tree has always shown (the serde default of meta timestamps)
// 虚拟节点直接采用服务节点给出的属性，无需构造元数据对象。
void fillLinuxStat(struct ::stat &statbuf, const VirtAttrs &attrs) {
  // 先清零未声明字段，避免复用前一项的块数或时间。
  memset(&statbuf, 0, sizeof(statbuf));
  // 编号仍走统一映射，模式已含节点类型。
  statbuf.st_ino = linux_ino(attrs.id);
  statbuf.st_mode = attrs.mode;
  // 虚拟项固定报告一个链接。
  statbuf.st_nlink = 1;
  // 使用虚拟节点指定的属主和组。
  statbuf.st_uid = attrs.uid;
  statbuf.st_gid = attrs.gid;
  // 文件取声明长度，其他节点取目标串长度。
  statbuf.st_size = attrs.isFile() ? (off_t)attrs.length : (off_t)attrs.target.size();
  // 只有虚拟文件填充块大小和占用量。
  if (attrs.isFile()) {
    // same accounting as regular files without physicalSize: the logical
    // length in 512-byte units. storage allocates by written length, not by
    // the layout chunkSize, so chunk rounding would overstate small blobs
    // 布局给出的块大小只影响建议读写粒度。
    statbuf.st_blksize = attrs.chunkSize;
    // 占用按实际逻辑长度折算，避免小对象被算成整块。
    statbuf.st_blocks = folly::divCeil(attrs.length, uint64_t(512));
  }
  // 修改时间换算为微秒后非零才用于三种时间戳，零值走固定时间分支。
  if (attrs.mtime.toMicroseconds() != 0) {
    setTime(statbuf.st_atim, attrs.mtime);
    setTime(statbuf.st_mtim, attrs.mtime);
    setTime(statbuf.st_ctim, attrs.mtime);
  } else {
    // 未提供时间的节点使用固定秒值，使重复查询结果稳定。
    static constexpr time_t kVirtTime = 1685548800;
    statbuf.st_atim.tv_sec = statbuf.st_mtim.tv_sec = statbuf.st_ctim.tv_sec = kVirtTime;
  }
}

// 填充虚拟查找结果，并允许节点分别覆盖两项缓存期限。
void fillVirtEntry(struct fuse_entry_param *e, const VirtAttrs &attrs) {
  // 先生成属性，再从属性拷出内核可见编号。
  fillLinuxStat(e->attr, attrs);
  e->ino = e->attr.st_ino;
  // per-reply timeout overrides (nullopt keeps whatever init_entry chose)
  // 显式给出零也会覆盖目录项缓存期限。
  if (attrs.entryTimeout.has_value()) {
    e->entry_timeout = *attrs.entryTimeout;
  }
  // 未指定属性期限时保留调用者初始化的值。
  if (attrs.attrTimeout.has_value()) {
    e->attr_timeout = *attrs.attrTimeout;
  }
}

// 清空应答结构并分别设置属性和名称映射的缓存秒数。
void init_entry(struct fuse_entry_param *e, double attr_timeout, double entry_timeout) {
  memset(e, 0, sizeof(*e));
  e->attr_timeout = attr_timeout;
  e->entry_timeout = entry_timeout;
}

// 持读锁匹配当前后缀集合，避免与规则替换交错读取。
bool isSessionlessName(std::string_view name) { return d.sessionlessSuffixes.rlock()->matches(name); }

// Writable opens of this inode skip the Meta write session.
// 打开时同时检查全局开关和此节点最近记录的名称匹配结果。
bool sessionlessWrite(const RcInode &inode) {
  return d.config->sessionless_write().enable() && inode.sessionlessName.load(std::memory_order_relaxed);
}

// An absent tag preserves the last name seen. A nonmatching name clears the tag.
// 把名称转换成可选标记，以区分未参与匹配和明确不匹配。
std::optional<bool> sessionlessNameTag(std::string_view name) {
  // 功能关闭时不覆盖此前留下的标记。
  if (!d.config->sessionless_write().enable()) return std::nullopt;
  // 返回假也会清除旧名称带来的免会话资格。
  return isSessionlessName(name);
}

// 为将交给内核的目录项登记一次查找引用并刷新本地节点。
CoTask<void> add_entry(const Inode &inode,
                       struct fuse_entry_param *e,
                       SteadyTime timestamp,
                       std::optional<bool> nameTag = std::nullopt) {
  // 允许只登记引用而不再填充应答。
  if (e) {
    // 先按传入快照生成属性，已缓存文件稍后还会合并动态值。
    fillLinuxStat(e->attr, inode);
    e->ino = e->attr.st_ino;
  }

  // the only virtual inode that still reaches here is /3fs-virt riding the
  // fs root listing (seeded into every root ReaddirState, see
  // ensureReaddirState). virtual inodes are never materialized: their serving
  // node owns all their state, and their forgets route to VirtNode::forget
  // 虚拟编号的生命周期由虚拟节点接管，不加入真实节点表。
  if (inode.id.isVirt()) {
    co_return;
  }

  // Adding a cached inode's lookup reference only needs the shared lock: references are removed,
  // and entries erased, only under the exclusive one. A miss rechecks under the exclusive lock,
  // which an insert keeps.
  // 共享表锁阻止遗忘路径删除命中项，同时允许其他查找增加引用。
  auto shared = co_await d.inodesMutex.co_scoped_lock_shared();
  // 为未命中时的独占插入保留锁对象。
  std::unique_lock<folly::coro::SharedMutexFair> lock;
  auto it = d.inodes.find(inode.id);
  // 未命中才切换到写锁，避免常见查找互相串行。
  if (it == d.inodes.end()) {
    // 先释放读锁，等待写锁时其他协程可能已经插入同一节点。
    shared.unlock();
    lock = co_await d.inodesMutex.co_scoped_lock();
    // 在写锁下重新定位，不能沿用解锁前的迭代器。
    it = d.inodes.find(inode.id);
  }
  // 两次查找任一次命中都复用同一份写缓冲和动态属性。
  if (it != d.inodes.end()) {
    // 持有共享指针，使后续更新不依赖表项持续存在。
    auto rcinode = it->second;
    // Reserve this reply's lookup reference before releasing the table lock.
    // Per-inode attribute updates must not block unrelated cached inodes.
    // 在遗忘操作可进入前先计入本次应答。
    rcinode->refcount++;
    // 按实际持有的锁模式解锁，避免等待单节点属性时占住整张表。
    if (lock) {
      lock.unlock();
    } else {
      shared.unlock();
    }
    // 只有带名称信息的调用才覆盖原标记，包括显式不匹配。
    if (nameTag) rcinode->sessionlessName.store(*nameTag, std::memory_order_relaxed);
    // 文件应答必须同时反映本地尚未同步的长度和时间。
    if (e && inode.isFile()) {
      // 在副本上合并，避免把展示值写回原始快照。
      auto shown = inode;
      // 按配置的时间粒度合入本地事件。
      co_await rcinode->updateForReply(shown, d.config->time_granularity());
      // 用合并后的值覆盖初次生成的属性。
      fillLinuxStat(e->attr, shown);
    } else {
      // 无需展示文件属性时只更新节点状态。
      co_await rcinode->update(inode);
    }
    // 文件、目录和特殊节点还保存带采样时间的快照。
    if (inode.isFile() || inode.isDirectory() || inode.isSpecial()) {
      rcinode->storeInodeSnapshot(inode, timestamp);
    }
  } else {
    // 新节点的初始引用正好对应此次交付。
    auto ptr = std::make_shared<RcInode>(inode, 1, timestamp);
    // 首次登记时记录可用的文件名匹配结果。
    if (nameTag) ptr->sessionlessName.store(*nameTag, std::memory_order_relaxed);
    // 在发布表项前从快照初始化动态属性。
    co_await ptr->updateDynamicAttr();
    // 仍持有表写锁，其他查找只能看到初始化完毕的节点。
    d.inodes.insert({inode.id, ptr});
  }
  // 将本次快照也提供给对象目录的权限缓存。
  d.updateBlobDirAcl(inode, timestamp);
}

// 只有具名普通文件才从后缀推导免会话标记。
CoTask<void> add_named_entry(const Inode &inode,
                             struct fuse_entry_param *e,
                             SteadyTime timestamp,
                             std::string_view name) {
  return add_entry(inode, e, timestamp, inode.isFile() ? sessionlessNameTag(name) : std::nullopt);
}

// 在遗忘或应答回滚时扣减内核查找引用。
CoTask<void> remove_entry(InodeId ino, int n) {
  // 独占节点表，把引用扣减和最后一次删除放在同一临界区。
  auto lock = co_await d.inodesMutex.co_scoped_lock();
  auto it = d.inodes.find(ino);
  // 表项缺失时只记录异常，无法再扣减。
  if (it == d.inodes.end()) {
    XLOGF(ERR, "remove_entry(ino={}): inode not found in list.", ino);
  } else {
    auto &rcinode = it->second;
    // 先查剩余数量，避免超额遗忘导致计数下溢。
    if (rcinode->refcount >= n) {
      rcinode->refcount -= n;
      // 先锁节点表再查待提交集合，零引用节点仍可能需要周期重试。
      if (rcinode->refcount == 0 && !(co_await d.pendingCommits.coLock())->contains(ino)) {
        // 只移除表持有的指针，打开句柄仍可独立持有对象。
        d.inodes.erase(it);
      }
    } else {
      // 引用不足时保留原计数以暴露不一致。
      XLOGF(ERR, "remove_entry(ino={}): inode refcount less than {}.", ino, n);
    }
  }
}

// 将失败结果转换成一次内核应答，并传递可选的元数据观测票据。
template <typename T>
void handle_error(fuse_req_t req,
                  const hf3fs::Result<T> &ret,
                  bool entry = false,
                  MetadataRequestObserver::Ticket *observation = nullptr) {
  // 成功值由业务路径应答，本函数只消费错误。
  if (ret.hasError()) {
    // 名称不存在是常见查找结果，其他失败额外记录调用进程。
    if (ret.error().code() != MetaCode::kNotFound) {
      XLOGF(INFO,
            "  handle_error({}, {}, pid={}, cmdline={})",
            ret.error().code(),
            ret.error().message(),
            fuse_req_ctx(req)->pid,
            proc_cmdline(fuse_req_ctx(req)->pid));
    } else {
      XLOGF(OP_LOG_LEVEL,
            "  handle_error({}, {}, pid={})",
            ret.error().code(),
            ret.error().message(),
            fuse_req_ctx(req)->pid);
    }
    // 将内部状态码映射为内核接口使用的错误号。
    int err = StatusCode::toErrno(ret.error().code());
    // 负缓存期限按发起用户选择。
    auto userInfo = d.requestUserInfo(req);
    // 仅对允许负目录项且启用负缓存的未找到结果构造空项。
    if (entry && ret.error().code() == MetaCode::kNotFound &&
        d.userConfig.getConfig(userInfo).negative_timeout() != 0) {
      fuse_entry_param e;
      // 清零使节点号为零，内核据此识别名称不存在。
      memset(&e, 0, sizeof(e));
      // 限定此名称缺失结论可以被复用多久。
      e.entry_timeout = d.userConfig.getConfig(userInfo).negative_timeout();
      // 通过目录项应答携带负缓存时间。
      observedReplyEntry(req, &e, observation);
    } else {
      // 其他失败直接返回错误号，并结束对应观测。
      observedReplyError(req, err, observation);
    }
  }
}

// 按编号取得可跨挂起点持有的节点引用。
CoTask<std::shared_ptr<RcInode>> inodeOf(InodeId ino) {
  // 共享锁只保护表查找和指针复制。
  auto lock = co_await d.inodesMutex.co_scoped_lock_shared();
  auto it = d.inodes.find(ino);
  // 未命中返回空指针，由各操作决定是否回源。
  co_return it != d.inodes.end() ? it->second : std::shared_ptr<RcInode>();
}

// 优先从打开句柄恢复节点，兼容没有绑定节点的调用。
CoTask<std::shared_ptr<RcInode>> inodeOf(struct fuse_file_info &fi, InodeId ino) {
  // 有效句柄已持有节点时无需再次竞争全局表锁。
  if (fi.fh && ((FileHandle *)fi.fh)->rcinode) {
    co_return ((FileHandle *)fi.fh)->rcinode;
  }
  // 缺少句柄或节点引用时按请求编号回查。
  co_return co_await inodeOf(ino);
}

// 将打开期间需要保留的资源交给文件句柄，最终由释放路径回收。
void prepareFileOpen(const UserInfo &user,
                     std::shared_ptr<RcInode> inode,
                     struct fuse_file_info &fi,
                     std::unique_ptr<meta::client::WriteLease> lease = nullptr) {
  // 缓存选择来自打开用户的配置。
  const auto &config = d.userConfig.getConfig(user);
  // O_DIRECT 总是绕过页缓存，否则仅在禁用读缓存且未指定 O_NONBLOCK 时绕过。
  fi.direct_io = (fi.flags & O_DIRECT) || (!config.enable_read_cache() && !(fi.flags & O_NONBLOCK));
  XLOGF(DBG, "{}opened in o direct mode", fi.flags & O_DIRECT ? "" : "not ");
  // 启用读会话时按节点固定一份引用，其余情况保留空凭据。
  auto readSession = d.config->read_sessions().enable() ? d.readSessions.pin(inode->inode.load()->inode.id)
                                                        : ReadSessionRegistry::Pin{};
  // 按用户和打开标志登记本次使用，凭据随句柄销毁。
  auto userOpen = inode->userOpens.open(user.uid, fi.flags);
  // 把节点、写租约和两种登记凭据移入堆对象，内核只保存其地址。
  fi.fh = (uintptr_t)(new FileHandle{std::move(inode),
                                     // 保留用户显式指定的直接读写位，与最终内核模式分开。
                                     (bool)(fi.flags & O_DIRECT),
                                     std::move(lease),
                                     nullptr,
                                     std::move(readSession),
                                     (bool)fi.direct_io,
                                     std::move(userOpen)});
  // 允许内核并行下发直接写，缓冲互斥仍由节点负责。
  fi.parallel_direct_writes = true;
  // 按用户策略决定打开时是否保留已有页缓存。
  fi.keep_cache = config.file_keep_cache();
}

// The one dispatch entry of directory *content* operations - lookup/
// readdir(plus)/create/unlink/symlink/rename-into and the mknod/mkdir/link
// bans - over both dispatch layers:
//   {node, *}      the serving node: a tag-dispatched virtual dir or a
//                  content-claimed real dir (one materialized-snapshot
//                  lookup + the pure virtNodeOfInode predicate, no RPC;
//                  during the narrow forget race a claimed dir may
//                  come back unclaimed - the meta path bottoms that out)
//   {null, true}   an unassigned virtual id: never leak it to the meta
//                  service (ENOENT/EPERM per operation)
//   {null, false}  a plain real dir: the normal meta path
// Identity operations of the dir itself (getattr/setattr/rename/statfs)
// must NOT use this: a content-claimed dir is a real inode whose identity
// stays on the meta path - those handlers dispatch on ino.isVirt() alone.
// 目录内容的分派结果同时保留服务节点和编号所属空间。
struct DirContentNode {
  // 空指针可能是普通目录，也可能是无人接管的虚拟编号。
  VirtNode *node = nullptr;
  // 真实目录即使内容被接管，此位也保持假。
  bool virtId = false;
};

// 按父目录选择内容服务，目录自身属性仍按其编号处理。
CoTask<DirContentNode> dirContentNodeOf(InodeId parent) {
  // 虚拟编号直接按标签分派，找不到节点也不能发往元数据服务。
  if (parent.isVirt()) {
    co_return DirContentNode{virtNodeOf(parent), true};
  }
  // blob dirs are the only content-claiming nodes so far, so with the gate
  // off no real inode can be claimed - skip the inode-table lock on this
  // hot path (every lookup runs through here). Revisit when another node
  // claims inodes by content.
  // 未启用对象目录时真实目录无需查表。
  if (!d.blobDirActive()) {
    co_return DirContentNode{};
  }
  // 仅查看已驻留的父节点，不为分派额外发起远端查询。
  auto pi = co_await inodeOf(parent);
  // 快照缺失时暂按普通目录处理，由后续元数据操作判定。
  co_return DirContentNode{pi ? virtNodeOfInode(pi->inode.load()->inode) : nullptr, false};
}

// 把一段注册内存写到文件区间，并按实际进度结算写票据。
CoTryTask<ssize_t> flushBuf(const flat::UserInfo &user,
                            const std::shared_ptr<RcInode> &pi,
                            const off_t off,
                            storage::client::IOBuffer &memh,
                            const size_t len,
                            bool flushAll,
                            BufferFlush *buffer = nullptr) {
  static auto mountName = d.fuseRemountPref.value_or(d.fuseMountpoint).native();

  static monitor::LatencyRecorder overallLatency("fuse.piov.overall.write",
                                                 monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::LatencyRecorder prepareLatency("fuse.piov.prepare.write",
                                                 monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::LatencyRecorder submitLatency("fuse.piov.submit.write",
                                                monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::LatencyRecorder completeLatency("fuse.piov.complete.write",
                                                  monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::DistributionRecorder ioSizeDist("fuse.piov.io_size.write",
                                                  monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::CountRecorder bwCount("fuse.piov.bw", monitor::TagSet{{monitor::TagKey::kMountName, mountName}});

  // 本次只有一个逻辑区间，拆出的所有块结果都归到槽零。
  std::vector<ssize_t> res(1);
  auto uids = std::to_string(user.uid);

  // 先确定截断版本和可能需要的扩展保护，再构造块写。
  auto begin = co_await pi->beginWrite(user, *d.metaClient, off, len);
  // 准入失败时尚未执行本批存储写。
  if (begin.hasError()) {
    // 若调用者要求丢弃缓冲，之前已应答的写仍需结清。
    if (buffer && buffer->dropOnFailure) {
      // 用空票据和零进度通知失败，避免遗留缓冲完成计数。
      co_await pi->finishWrite(user, WriteTicket(), off, 0, buffer, false);
    }
    // 原样上送准入错误，保留模式由调用者继续持有缓冲。
    CO_RETURN_ERROR(begin);
  }
  // 接管票据，使直接读能感知跨越各次短写的在途状态。
  auto ticket = std::move(*begin);
  // 缓冲调用需要把采用的截断版本带回复制循环。
  if (buffer) {
    buffer->truncateVer = ticket.truncateVer();
  }
  // 以已完成字节数同时推进文件位置和内存位置。
  size_t done = 0;
  // 各轮按同一份节点布局拆块。
  auto inode = pi->inode.load()->inode;
  // 直写只组一批，刷节点缓冲时才会为短写剩余的字节重新组批。
  do {
    auto start = SteadyClock::now(), overallStart = start;

    ioSizeDist.addSample(len - done, monitor::TagSet{{monitor::TagKey::kUid, uids}});

    // 每批重新累计，历史进度保存在独立计数中。
    res[0] = 0;
    // 按用户的单块传输上限建立本批操作集合。
    PioV ioExec(*d.storageClient, d.userConfig.getConfig(user).chunk_size_limit(), res);
    // 文件偏移和内存指针跳过相同前缀，此时只规划块请求。
    auto retAdd = ioExec.addWrite(0, inode, off + done, len - done, memh.data() + done, memh);
    // 拆块失败意味着本轮还未交给存储客户端。
    if (retAdd.hasError()) {
      // This batch has not reached storage. A call that wrote nothing and keeps its buffer had no effect, keeping the
      // hint. Otherwise this is a failed write even after earlier batches landed: a full buffer of a copy loop ends
      // with part of a write not acknowledged yet.
      // 前批已写入或必须丢弃缓冲时，即使本轮未提交也要执行失败收尾。
      if (done || (buffer && buffer->dropOnFailure)) {
        // 按已知前缀结算失败，不能把未写后缀计入成功长度。
        co_await pi->finishWrite(user, std::move(ticket), off, done, buffer, false);
      }

      // 返回规划错误时若票据尚未移交，其析构会自动结清在途计数。
      CO_RETURN_ERROR(retAdd);
    }

    auto now = SteadyClock::now();
    prepareLatency.addSample(now - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});
    start = now;

    // 本轮只调用过 addWrite，没有前置截断，批写返回后仍需检查各片结果。
    auto retExec = co_await ioExec.executeWrite(user, d.config->storage_io().write());
    now = SteadyClock::now();
    submitLatency.addSample(now - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});
    // 批执行失败时无法用已规划长度推算实际修改范围。
    if (retExec.hasError()) {
      // 用负进度标记写入结果不确定，再转交批错误。
      co_await pi->finishWrite(user, std::move(ticket), off, -1, buffer, false);
      CO_RETURN_ERROR(retExec);
    }

    // 末片短写可返回已写长度，若短写后还有片段写入数据，合并时就报 kHoleInIoOutcome。
    ioExec.finishIo(true);

    now = SteadyClock::now();
    completeLatency.addSample(now - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});
    overallLatency.addSample(now - overallStart, monitor::TagSet{{monitor::TagKey::kUid, uids}});

    // 批调用成功后仍可能在单块结果中发现错误。
    if (res[0] < 0) {
      XLOGF(ERR, "  hf3fs_write error, ino {}, size {}, off {}, err {}", inode.id, len, off, res[0]);
      // 按不确定进度结束票据，避免把部分成功当作整段完成。
      co_await pi->finishWrite(user, std::move(ticket), off, -1, buffer, false);
      // 将结果槽中的负值还原成内部错误码。
      co_return makeError(-res[0], "hf3fs_write error");
    } else {
      XLOGF(DBG, "flushed {} bytes", res[0]);
      // 只推进本轮确认的字节数。
      done += res[0];
    }

    bwCount.addSample(res[0], monitor::TagSet{{monitor::TagKey::kUid, uids}});
  // 整段刷写只看累计字节数，若本轮成功返回零字节，下轮仍从同一偏移开始。
  } while (flushAll && done < len);

  // success
  // 各轮共用一张票据，直写按累计字节数发布末端，刷缓冲只发布其中已应答的范围。
  co_await pi->finishWrite(user, std::move(ticket), off, done, buffer, true);

  // 返回确认写入的总字节数供上层应答。
  co_return done;
}

// Write out the buffer; the caller holds the IO gate and wbMtx. ackedEnd: the end of its acknowledged data
// (BufferFlush). Afterwards the buffer is empty, unless the flush failed and keepOnFailure. Returns the truncate
// version the data were written at.
// 在调用方持有节点缓冲锁时刷完整段，失败策略决定是否保留原内容。
CoTryTask<uint64_t> flushWriteBuffer(const flat::UserInfo &user,
                                     const std::shared_ptr<RcInode> &pi,
                                     InodeWriteBuf &wb,
                                     uint64_t ackedEnd,
                                     bool keepOnFailure) {
  // 保存先前已应答的末端和待结算次数，当前复制的数据可能尚未应答。
  BufferFlush flush{.ackedEnd = ackedEnd, .dropOnFailure = !keepOnFailure, .pendingFinish = wb.pendingFinish};
  // 强制补齐短写，直到整段完成或返回错误。
  auto res = co_await flushBuf(user, pi, wb.off, *wb.memh, wb.len, true, &flush);
  // 保留模式下失败直接退出，让下一次刷写仍能找到原区间和计数。
  if (res.hasError() && keepOnFailure) {
    CO_RETURN_ERROR(res);
  }
  // 成功或要求丢弃时清空有效字节和挂起计数，注册内存仍可复用。
  wb.len = 0;
  wb.pendingFinish = 0;
  // 清理后再传播丢弃模式的失败。
  CO_RETURN_ON_ERROR(res);
  // 复制循环据此跟踪本次写入使用的截断代次。
  co_return flush.truncateVer;
}

// As above, dropping the buffer on failure and replying the error.
// 面向内核请求的刷缓冲入口，失败时负责回复并以空值通知调用者。
CoTask<std::optional<uint64_t>> flushWriteBuffer(fuse_req_t req,
                                                 const std::shared_ptr<RcInode> &pi,
                                                 InodeWriteBuf &wb,
                                                 uint64_t ackedEnd,
                                                 MetadataRequestObserver::Ticket *observation = nullptr) {
  // 取本次请求身份作为刷写用户。
  auto userInfo = d.requestUserInfo(req);
  // 绑定取消上下文，并选择失败时不保留缓冲。
  auto result = co_await withRequestInfo(req, flushWriteBuffer(userInfo, pi, wb, ackedEnd, false));
  // 失败后调用方不能再次使用同一请求应答。
  if (result.hasError()) {
    // 将观测票据随错误应答一起结束。
    handle_error(req, result, false, observation);
    co_return std::nullopt;
  }
  // 即使截断版本为零也是有效成功结果。
  co_return *result;
}

// 将直接写的内部结果转换成字节数或已应答的负值。
CoTask<ssize_t> flushBuf(fuse_req_t req,
                         const std::shared_ptr<RcInode> &pi,
                         const off_t off,
                         storage::client::IOBuffer &memh,
                         const size_t len,
                         bool flushAll,
                         MetadataRequestObserver::Ticket *observation = nullptr) {
  // 存储写使用当前请求映射后的身份。
  auto userInfo = d.requestUserInfo(req);
  // 把短写策略传给实际刷写协程，并在等待期间保留中断信息。
  auto result = co_await withRequestInfo(req, flushBuf(userInfo, pi, off, memh, len, flushAll));
  // 下游错误在此转换为内核应答。
  if (result.hasError()) {
    handle_error(req, result, false, observation);
    // 负值仅告知外层停止，具体错误已经发送。
    co_return -1;
  } else {
    // 成功时保留实际字节数，允许调用者报告短写。
    co_return *result;
  }
}

// 同步来源决定检查哪一代确认进度以及能否采用长度提示。
enum class SyncType {
  // 名称查找需要可展示的文件长度。
  Lookup,
  // 属性查询可复用普通同步进度。
  GetAttr,
  // 后台同步负责推进脏节点的元数据。
  PeriodSync,
  // 关闭描述符触发的刷新按显式同步判断。
  Flush,
  // 仅要求确认数据长度，时间可留待后续提交。
  DataSync,
  // 完整同步要求显式确认本轮写入。
  Fsync,
  // 强制同步跳过干净检查并重新确定长度。
  ForceFsync,
};

// 给不同同步入口分配稳定的统计名称。
std::string_view syncTypeName(SyncType type) {
  // 区分触发来源，即使多个入口共用相同确认代次。
  switch (type) {
    case SyncType::Lookup:
      return "lookup";
    case SyncType::GetAttr:
      return "getattr";
    case SyncType::PeriodSync:
      return "periodic_sync";
    case SyncType::Flush:
      return "flush";
    case SyncType::DataSync:
      return "fdatasync";
    case SyncType::Fsync:
      return "fsync";
    case SyncType::ForceFsync:
      return "force_fsync";
  }
  // 未识别的枚举归入未知来源。
  return "unknown";
}

// The result of sync() and close(). With needExclusive nothing was sent: the length has no hint, and the caller must
// retry holding the IO gate exclusively. Meta then takes the length from storage, which would count blocks of this
// mount's writes still in flight before they are acknowledged; every local write holds the gate shared until its
// acknowledged end is recorded.
// 同步返回值区分无需提交、已提交和需要换锁重试。
struct SyncOutcome {
  // 空值表示本轮没有可供展示的提交快照。
  std::optional<Inode> inode;  // the committed inode; none if clean
  // 属性回复采用合并后的字节长度，可能包含并发写进度。
  uint64_t replyLength = 0;    // its length for an attribute reply
  // 为真时调用者必须退出当前锁作用域，再独占节点重新判断。
  bool needExclusive = false;
};

// The length hint of HF3FS_IOC_FSYNC, which must cover the writes of every client, not only those this mount's write
// hint records. The caller holds the IO gate exclusively, so storage holds no unacknowledged write of this mount.
// The fresh stat supplies the dynStripe that bounds the chains to query and the truncate version of the result. Without
// a hint Meta queries storage itself: on any failure, and when storage holds less than the stat length, since only
// Meta's own query may shorten the length.
// 强制同步可先在客户端探测文件长度，探测不可靠时交由服务端决定。
CoTask<std::optional<meta::VersionedLength>> forceFsyncLengthHint(const flat::UserInfo &userInfo, InodeId inodeId) {
  // tag=hinted, or why Meta was left to query.
  static monitor::CountRecorder outcome("fuse.force_fsync_length_hint");
  // 统一记录放弃提示的原因，探测失败本身不终止同步。
  auto fallback = [&](std::string_view reason, const auto &detail) -> std::optional<meta::VersionedLength> {
    XLOGF(WARN, "force fsync of {} leaves the length query to meta, {}: {}", inodeId, reason, detail);
    outcome.addSample(1, {{monitor::TagKey::kTag, std::string(reason)}});
    return std::nullopt;
  };

  // 先获取提供布局和截断版本的文件快照。
  auto stat = co_await d.metaClient->stat(userInfo, inodeId, std::nullopt, false);
  // 无快照时无法赋予探测长度正确的代次。
  if (stat.hasError()) co_return fallback("stat_failed", stat.error());
  // 按该布局查询数据端可见的文件末端。
  auto length = co_await d.metaClient->queryLength(userInfo, *stat);
  // 数据端查询失败时回退到无提示同步。
  if (length.hasError()) co_return fallback("query_failed", length.error());
  // 将探测值与同一快照内的已知长度比较。
  const auto current = stat->asFile().getVersionedLength();
  // 更短的结果不能作为本次强制同步的增长提示。
  if (*length < current.length) co_return fallback("shorter", fmt::format("{} < {}", *length, current));
  outcome.addSample(1, {{monitor::TagKey::kTag, "hinted"}});
  // 用快照的截断版本约束提示，避免跨截断沿用旧长度。
  co_return meta::VersionedLength{*length, current.truncateVer};
}

// exclusive: the caller holds the IO gate exclusively.
// 串行提交节点长度和时间，只确认取样时已经完成的写入。
CoTryTask<SyncOutcome> sync(flat::UserInfo userInfo,
                            RcInode &inode,
                            SyncType type,
                            bool exclusive,
                            bool skipIfClean = true) {
  // Counts meta sync RPCs actually issued, by reason; calls short-cut
  // by the syncver >= writever check below are not counted.
  static monitor::CountRecorder metaSyncCount("fuse.meta_sync");
  // DataSyncs that let Meta defer the EOF, by what selected the policy (tag=manual|auto).
  static monitor::CountRecorder lazyEofDataSync("fuse.meta_sync.lazy_eof");

  // A concurrent FLUSH, periodic sync or stat fallback waits here and then finds this write time
  // committed instead of sending it again.
  // 从采集写时间到应用回复一直持锁，避免关闭或改时间重复提交同一事件。
  auto syncLock = co_await inode.syncMtx.co_scoped_lock();
  std::optional<UtcTime> mtime;
  uint64_t syncver, writever, smallAppends;
  // 仅数据同步允许时间确认晚于长度确认。
  const bool dataSync = type == SyncType::DataSync;
  bool fsync, timeNeutral;
  std::optional<meta::VersionedLength> hint;
  auto inodeId = inode.inode.load()->inode.id;
  {
    // 在同一读锁内采集进度、时间和长度提示，请求远端前释放属性锁。
    auto guard = co_await inode.dynamicAttr.coSharedLock();
    // 强制模式即使没有新写也重新同步。
    auto force = type == SyncType::ForceFsync;
    // 显式刷新和数据同步都采用更严格的确认条件。
    fsync = force || type == SyncType::Fsync || type == SyncType::Flush || dataSync;
    // 依次按数据、完整显式、普通同步选择对应的已确认代次。
    syncver = dataSync ? guard->dataSynced : fsync ? guard->fsynced : guard->synced;
    // 保存发请求前的写代次，不能用返回时的新代次代替。
    writever = guard->written;
    // 取尚待提交的本地写时间。
    mtime = guard->mtime;
    // 检查本代是否应保持远端时间不变。
    timeNeutral = guard->timeNeutral();
    // 采样连续小追加次数供自动延迟更新文件末端策略使用。
    smallAppends = guard->smallAppends.streak;
    // 允许跳过且所需确认已覆盖写代次时不发请求。
    if (!force && skipIfClean && syncver >= writever) {
      XLOGF_IF(FATAL, syncver > writever, "{}, {} > {}", inodeId, syncver, writever);
      co_return SyncOutcome{};
    }
    // 强制模式放弃旧提示，其他显式同步还受长度提示开关限制。
    hint = (fsync && (force || !d.config->fsync_length_hint())) ? std::optional<meta::VersionedLength>()
                                                                : guard->hintLength;
    // 无可靠长度时需排除并发写，当前未独占则先退回调用者。
    if (!hint && !exclusive) {
      co_return SyncOutcome{.inode = std::nullopt, .replyLength = 0, .needExclusive = true};
    }
  }
  // 仅在独占的强制模式下尝试重新构造客户端提示。
  if (type == SyncType::ForceFsync && d.config->force_fsync_client_length_hint()) {
    // 探测失败得到空值，仍会发起实际同步。
    hint = co_await forceFsyncLengthHint(userInfo, inodeId);
  }

  metaSyncCount.addSample(1,
                          {{monitor::TagKey::kInstance, std::string(syncTypeName(type))},
                           {monitor::TagKey::kUid, folly::to<std::string>(userInfo.uid.toUnderType())}});

  // 本路径始终请求更新长度。
  auto flags = meta::client::SyncFlags::kUpdateLength;
  // 已被其他时间操作吸收的写事件不能再次改动时间。
  if (timeNeutral) flags |= meta::client::SyncFlags::kTimeNeutral;
  // 仅数据同步允许服务端选择延后时间处理。
  if (dataSync) {
    flags |= meta::client::SyncFlags::kDataOnly;
    // The ioctl and the detected write pattern select the same policy; Meta decides.
    // 手动许可保存在节点上，独立于用户的自动策略。
    const bool manual = inode.allowLazyEof.load(std::memory_order_relaxed);
    const auto &config = d.userConfig.getConfig(userInfo);
    // 手动开启或连续小追加达到用户阈值时才允许推迟更新文件末端。
    if (manual || (config.auto_lazy_eof() && smallAppends >= config.auto_lazy_eof_min_appends())) {
      // 这里只授权服务端选择，实际时间提交情况以返回值为准。
      flags |= meta::client::SyncFlags::kAllowLazyEof;
      lazyEofDataSync.addSample(1, {{monitor::TagKey::kTag, manual ? "manual" : "auto"}});
    }
  }
  // 以发出时刻标记快照，避免迟到的旧回复被视作刚采样。
  auto issuedAt = SteadyClock::now();
  // 一并提交最近读时间、本地写时间和带版本的长度提示。
  auto res = co_await d.metaClient->sync(userInfo, inodeId, flags, inode.readAtime.latestRead(), mtime, hint);
  // 除查找和取属性外，发过同步请求就尝试让内核属性过期，即使同步返回错误。
  if (type != SyncType::GetAttr && type != SyncType::Lookup) {
    // NOTE: shouldn't call inval inode during get_attr or lookup, otherwise fuse may think the result of get_attr or
    // lookup is invalid.
    notify_inval_inode(inode.inode.load()->inode.id);
  }
  // 失败不能推进确认代次。
  if (res.hasError()) {
    // Metadata failure does not invalidate already acknowledged storage writes.
    // Keep the hint and dirty counters so a retry (or release) can reuse them.
    // 取消、暂时资源不足等可恢复失败留给后台重试。
    if (shouldRetrySyncInBackground(res.error())) {
      // 在脏集合锁下重新登记，补回前台同步取走的节点。
      (co_await d.dirtyInodes.coLock())->insert(inodeId);
    }
    // 后台有重试机会也要把这次失败交还调用者。
    CO_RETURN_ERROR(res);
  } else {
    // sync success
    XLOGF_IF(FATAL, !res->stat.isFile(), "not file but sync success, {}", res->stat);
    uint64_t replyLength;
    // 数据同步分别处理长度确认与时间确认。
    if (dataSync) {
      // 数据确认总是推进到采样代次，只有时间也已提交才同时推进 synced 和 fsynced。
      replyLength = co_await inode.updateDataSync(res->stat, writever, res->timesCommitted, mtime);
      // 尚有时间未提交时仍需后续完整同步。
      if (!res->timesCommitted) {
        // Length-only success still owes a full metadata commit, even if no further writes occur.
        // 保留后台工作，不能仅凭长度已确认就清除脏标记。
        (co_await d.dirtyInodes.coLock())->insert(inodeId);
      }
    } else {
      // 普通或完整同步按本次快照代次更新动态属性。
      replyLength = co_await inode.update(res->stat, writever, fsync, mtime);
    }
    // A local write hint can lag a length already observed from another writer.
    // Publish the acknowledged length at the newest confirmed truncate version,
    // rather than replacing the cached inode with a smaller same-version reply.
    // 写入缓存前再合入已经确认的较新状态。
    co_await inode.mergeConfirmedStat(res->stat);
    // 缓存时间取发送时刻，与展示用的本地长度分开。
    inode.storeInodeSnapshot(res->stat, issuedAt);
    // 一并交付提交快照和应答长度，供属性路径选择使用。
    co_return SyncOutcome{.inode = std::move(res->stat), .replyLength = replyLength};
  }
}

// The lease is consumed unless the outcome needs the gate held exclusively.
// 归还写租约时按需携带长度与时间，换锁重试前仍由调用者持有租约。
CoTryTask<SyncOutcome> close(flat::UserInfo userInfo,
                             RcInode &inode,
                             std::unique_ptr<meta::client::WriteLease> &lease,
                             bool exclusive) {
  // 与普通同步和显式改时间共用同一把锁，直到关闭结果应用完毕。
  auto syncLock = co_await inode.syncMtx.co_scoped_lock();
  std::optional<UtcTime> mtime;
  std::optional<meta::VersionedLength> hint;
  uint64_t syncver, writever;
  bool timeNeutral = false;
  // 关闭时重新检查用户当前是否只读。
  const bool readonly = d.userConfig.readonly(userInfo);
  {
    // 共同采样显式确认代次与本地写代次。
    auto guard = co_await inode.dynamicAttr.coSharedLock();
    syncver = guard->fsynced;
    writever = guard->written;
    // 只读用户不提交本地写时间。
    if (!readonly) {
      mtime = guard->mtime;
      timeNeutral = guard->timeNeutral();
    }
    // 仅可写且启用提示时才携带本地长度。
    if (!readonly && d.config->fsync_length_hint()) {
      hint = guard->hintLength;
    }
  }
  // 存在尚未显式确认的写入且当前可写才要求更新长度。
  auto updateLength = !readonly && writever > syncver;
  // 缺少提示时先请求独占重试，此时尚未移交租约。
  if (updateLength && !hint && !exclusive) {
    co_return SyncOutcome{.inode = std::nullopt, .replyLength = 0, .needExclusive = true};
  }

  // 记录关闭请求的快照时间。
  auto issuedAt = SteadyClock::now();
  // closeV2 消费本句柄的租约，共享组还有其他引用时保留会话，按需同步写入。
  auto res = co_await d.metaClient->closeV2(userInfo,
                                            std::move(lease),
                                            updateLength,
                                            inode.readAtime.latestRead(),
                                            mtime,
                                            hint,
                                            // 只有本次提交长度时才附带保持时间不变的标志。
                                            updateLength && timeNeutral);
  // 尝试更新长度后通知内核丢弃过期属性。
  if (updateLength) {
    notify_inval_inode(inode.inode.load()->inode.id);
  }
  // 关闭失败时租约已经移走，不能再次用它提交长度。
  if (res.hasError()) {
    // Closing only changes metadata; a failed close leaves the write hint usable. The background
    // closer only ends the session, so this mount commits the length and write time: pendingCommits
    // keeps the RcInode past FORGET and is synced even with periodic sync disabled.
    // 本次要求更新长度且错误允许重试时，由挂载端补交长度和写时间，后台关闭只负责结束会话。
    if (updateLength && shouldOwnFailedClose(res.error())) {
      auto id = inode.inode.load()->inode.id;
      // 待提交集合阻止最后一次遗忘删除节点。
      (co_await d.pendingCommits.coLock())->insert(id);
      // 同时登记脏节点供后台选取。
      (co_await d.dirtyInodes.coLock())->insert(id);
    }
    // 向调用者保留原始关闭错误。
    CO_RETURN_ERROR(res);
  } else {
    // 成功提交长度才可确认取样时的写代次。
    if (updateLength) {
      co_await inode.update(*res, writever, true, mtime);
    } else {
      // 单纯归还会话时刷新属性，不越过未同步的写入。
      co_await inode.update(*res, 0, false, mtime);
    }
    // 合入较新确认结果再发布关闭快照。
    co_await inode.mergeConfirmedStat(*res);
    inode.storeInodeSnapshot(*res, issuedAt);
    // 清脏需要先拿缓冲锁，先释放同步锁以遵循锁顺序。
    syncLock.unlock();
    // 重新检查缓冲和代次，期间的新写会阻止清除。
    co_await inode.clearDirtyIfClean(d.dirtyInodes);
  }

  // 返回已关闭的节点快照，无需再换锁。
  co_return SyncOutcome{.inode = std::move(*res)};
}

// close() on a path that holds no IO gate, taking it exclusively when the length has no hint.
// 未持有读写门锁的释放路径先尝试用长度提示关闭。
CoTryTask<void> closeUngated(flat::UserInfo userInfo, RcInode &inode, std::unique_ptr<meta::client::WriteLease> lease) {
  // 首轮按引用传入租约，允许在尚未消费时切换锁模式。
  auto res = co_await close(userInfo, inode, lease, false);
  // 只有明确要求独占才重试，真实关闭错误不重复使用租约。
  if (!res.hasError() && res->needExclusive) {
    // 等待并发写退出后重新取样并提交。
    auto ioLock = co_await inode.ioGate.mutex.co_scoped_lock();
    res = co_await close(userInfo, inode, lease, true);
  }
  // 将最终关闭错误传回释放路径。
  CO_RETURN_ON_ERROR(res);
  co_return Void{};
}

#ifndef FUSE_READ_ONLY
// The caller holds the IO gate. A failed flush keeps the buffer, so the writer's FLUSH still reports it.
// 对要求保留失败数据的操作，在缓冲锁内刷出全部已应答数据。
CoTryTask<void> flushWriteBuf(flat::UserInfo userInfo, const std::shared_ptr<RcInode> &owner) {
  // 串行访问有效区间，避免刷出期间其他写改变内容。
  auto lock = co_await owner->wbMtx.co_scoped_lock();
  // 无缓冲或有效长度为零时无需发起存储写。
  if (auto wb = owner->writeBuf; wb && wb->len) {
    // 末端覆盖全部有效字节，失败仍保留原缓冲供重试。
    CO_RETURN_ON_ERROR(co_await flushWriteBuffer(userInfo, owner, *wb, wb->off + wb->len, true));
  }
  co_return Void{};
}
#endif

// Own the IO gate through buffer flushing, storage mutation, and cache publication.
// Callers must not hold the IO gate; flushBuf does not acquire it recursively.
// 独占节点完成截断，将先前写入与新长度分隔开。
CoTryTask<Inode> truncate(flat::UserInfo userInfo,
                          const std::shared_ptr<RcInode> &owner,
                          size_t length,
                          const meta::client::OpenResult *opened = nullptr) {
  auto &inode = *owner;
  // 独占门锁排除同一挂载上的写入和其他截断。
  InodeIoGate::TruncateLock truncateLock = co_await inode.ioGate.mutex.co_scoped_lock();
  {
    // 按门锁、缓冲锁的顺序检查截断前尚未下发的数据。
    auto lock = co_await inode.wbMtx.co_scoped_lock();
    // 非空缓冲必须先写出，避免旧数据在截断后重新扩展文件。
    if (auto wb = inode.writeBuf; wb && wb->len) {
      // 此处选择失败丢弃并上报，不能在新长度下回放。
      auto flushed = co_await flushWriteBuffer(userInfo, owner, *wb, wb->off + wb->len, false);
      // 刷写失败即停止，尚未发起截断。
      if (flushed.hasError()) co_return makeError(flushed.error());
    }
  }
  auto inodeId = inode.inode.load()->inode.id;
  uint64_t writever;
  std::optional<Inode> truncateInode;
  // A truncate is a time event of its own, also at the same length, sampled from the client's local clock.
  // 释放缓冲锁后串行截断与其他元数据提交。
  auto syncLock = co_await inode.syncMtx.co_scoped_lock();
  // 固定本次截断时间，失败且数据可能改变时也沿用它。
  auto mtime = UtcClock::now();
  {
    // 在属性读锁下保存截断可确认的写代次。
    auto attr = co_await inode.dynamicAttr.coSharedLock();
    writever = attr->written;
    // 打开时截断可复用打开结果中的节点布局。
    if (opened) {
      truncateInode = opened->inode;
      // Flushing buffered writes may have extended the stripe after open returned.
      // Include that locally confirmed extent without issuing another stat; zero
      // means the full layout rather than an empty stripe.
      // 同时考虑打开快照和本地并发扩展过的动态条带范围。
      auto &stripe = truncateInode->asFile().dynStripe;
      // 两者都有界时取较大范围，任一无界则保留零值。
      stripe = stripe && attr->dynStripe ? std::max(stripe, attr->dynStripe) : 0;
    }
  }
  // Direct reads overlapping the storage changes below read again holding the gate shared.
  // 标记截断在途，使直接读不能沿用截断前的补零边界。
  TruncateGuard truncating(inode.directRead);
  auto issuedAt = SteadyClock::now();
  // 由下游标记失败前数据是否可能已被改动。
  bool dataMayHaveChanged = false;
  // 优先使用打开操作取得的独占写令牌。
  auto token = opened ? opened->exclusiveWriteToken : std::nullopt;
  // 未取得令牌且免会话策略允许信任长度时走特殊约定。
  if (!token && d.config->sessionless_write().trust_length() && sessionlessWrite(inode)) {
    // This mount claims to be the file's only writer; Meta trusts it at a matching truncate version.
    // 零标识显式传递信任约定，与缺少令牌不同。
    token = Uuid::zero();
  }
  // 有打开快照时传入节点，否则由元数据客户端按编号定位。
  auto res =
      co_await (opened ? d.metaClient->truncate(userInfo, *truncateInode, length, token, &dataMayHaveChanged, mtime)
                       : d.metaClient->truncate(userInfo, inodeId, length, &dataMayHaveChanged, mtime, token));
  // 请求失败并不意味着块内容保持原状。
  if (res.hasError()) {
    // 根据可能产生的副作用修正本地提示和待同步状态。
    co_await inode.finishTruncateFailure(userInfo, dataMayHaveChanged, mtime);
    // 失败状态发布后才能解除直接读的截断标记。
    truncating.end();
  } else {
    // As sync and close do: a close racing this truncate (ftruncate on another thread, or open(O_TRUNC),
    // which holds no inode lock) finds the writes committed and returns without invalidating.
    // The kernel must also drop GETATTR replies sampled before the truncate: page cache reads are not
    // replied short, so they would not shrink an i_size such a reply restored.
    // 成功后通知内核使旧属性失效。
    notify_inval_inode(inodeId);
    // 将截断回复作为显式确认，推进到截断前记录的代次。
    co_await inode.update(*res, writever, true);
    // 保留截断请求发出时刻对应的快照。
    inode.storeInodeSnapshot(*res, issuedAt);
    // 先发布新边界再允许直接读复用它。
    truncating.end();
    // 清脏前解除同步锁，避免反向获取缓冲锁。
    syncLock.unlock();
    // 仅在缓冲为空且代次一致时撤销后台工作。
    co_await inode.clearDirtyIfClean(d.dirtyInodes);
  }
  // 把截断结果交还打开或属性修改路径。
  co_return res;
}

// 统一前台刷缓冲和元数据同步，返回假表示内核请求已经应答。
CoTask<bool> flushAndSync(fuse_req_t req,
                          fuse_ino_t fino,
                          int flushOnly,
                          SyncType syncType,
                          struct fuse_file_info *fi,
                          struct fuse_entry_param *e = nullptr,
                          MetadataRequestObserver::Ticket *observation = nullptr) {
  // 先从内核编号还原服务端节点编号。
  auto ino = real_ino(fino);

  struct fuse_file_info fi2 {};
  // 没有打开信息时用空句柄触发按编号查表。
  if (!fi) {
    fi = &fi2;
  }

  // 优先复用句柄持有的节点。
  auto pi = co_await inodeOf(*fi, ino);
  // 无驻留节点或非文件没有本地文件写缓冲需要同步。
  if (!pi || !pi->inode.load()->inode.isFile()) {
    co_return true;
  }

  auto userInfo = d.requestUserInfo(req);
  // 只有查找和取属性受 flush_on_stat 控制，其余入口都检查写缓冲。
  auto issync = syncType != SyncType::Lookup && syncType != SyncType::GetAttr;
  // These commits take the length from storage (see SyncOutcome); others find out in sync() whether they do.
  // 仅刷数据时先取共享锁，否则强制同步或禁用长度提示的显式同步从独占锁开始。
  auto exclusive =
      !flushOnly && (syncType == SyncType::ForceFsync ||
                     ((syncType == SyncType::Fsync || syncType == SyncType::Flush || syncType == SyncType::DataSync) &&
                      !d.config->fsync_length_hint()));
  // 每轮重新检查缓冲，换锁间隙可能已有新写进入。
  while (true) {
    InodeIoGate::WriteLock sharedLock;
    InodeIoGate::TruncateLock exclusiveLock;
    // 独占模式覆盖刷数据和无提示的长度同步。
    if (exclusive) {
      exclusiveLock = co_await pi->ioGate.mutex.co_scoped_lock();
    } else {
      // 共享模式允许其他写进入，仍与截断互斥。
      sharedLock = co_await pi->ioGate.mutex.co_scoped_lock_shared();
    }
    // 只读用户不能替已有脏缓冲发起写入。
    if (d.userConfig.readonly(userInfo)) {
      // 在缓冲锁下判断是否确有数据需要下发。
      auto lock = co_await pi->wbMtx.co_scoped_lock();
      // 发现有效字节就返回只读错误，保留缓冲内容。
      if (pi->writeBuf && pi->writeBuf->len) {
        fuse_reply_err(req, EROFS);
        co_return false;
      }
    }
    // 显式同步总检查缓冲，查询类请求按策略选择。
    if (issync || d.userConfig.getConfig(userInfo).flush_on_stat()) {
      // 持锁至刷写结束，防止区间被并发追加或重置。
      auto lock = co_await pi->wbMtx.co_scoped_lock();
      auto wb = pi->writeBuf;
      // 将整个缓冲视为已应答范围，空返回值表示错误已回复。
      if (wb && wb->len && !co_await flushWriteBuffer(req, pi, *wb, wb->off + wb->len, observation)) {
        XLOGF(DBG, "flush buf failed");
        co_return false;
      }
    }

    // 仅刷数据时跳过服务端长度重算。
    if (flushOnly) {  // no need to recalc file size on meta side
      XLOGF(DBG, "flush only, no need to sync");
      co_return true;
    }

    // 数据同步可能遗留写时间，不能预先清除其脏标记。
    if (syncType != SyncType::DataSync) {
      // 先移除旧工作，让并发新写可以重新登记。
      (co_await d.dirtyInodes.coLock())->erase(ino);
    }
    // 在当前门锁模式下同步，保留内核请求的取消能力。
    auto res = co_await withRequestInfo(req, sync(userInfo, *pi, syncType, exclusive));
    // 同步错误由本层统一应答并阻止外层再次回复。
    if (res.hasError()) {
      handle_error(req, res, false, observation);
      co_return false;
    }
    // 提示可能已失效，需要释放本轮共享锁并独占重试。
    if (res->needExclusive) {
      // 下一轮从刷缓冲开始重新检查。
      exclusive = true;
      continue;
    }
    // 数据同步完成后再判断是否仍欠时间提交。
    if (syncType == SyncType::DataSync) {
      co_await pi->clearDirtyIfClean(d.dirtyInodes);
    }
    // 只有实际提交且调用者需要目录项属性时才重填结果。
    if (res->inode && e) {
      // 合入这次提交期间新增的本地时间事件。
      co_await pi->mergeLocalTimes(*res->inode, d.config->time_granularity());
      // 展示长度采用同步时在属性锁下计算的值。
      res->inode->asFile().length = res->replyLength;
      // 将更新后的文件状态转成内核应答。
      fillLinuxStat(e->attr, *res->inode);
    }
    // 成功仅表示调用方可继续完成自己的回复。
    co_return true;
  }
}

// merge_on_stat mode: serve getattr/lookup by merging locally tracked dirty attributes into the
// freshly stat-ed inode instead of issuing a meta sync (an FDB write). Falls back to a real meta
// sync when the local state can't prove the file length (see RcInode::mergeStat). The fallback
// must issue one logical sync even if a background sync has just made the inode clean: the original
// stat result may be stale. Merge only confirmed metadata into its reply, without retrying for
// writes completed after the captured write generation. Locally merged dirty writes remain queued
// for periodic sync. Returns false if an error reply has already been sent.
// replyLength: the attribute reply length from the update with the stat result; replaced by that of the fallback.
// 优先合并查询快照与本地属性，无法确定长度时强制取得同步结果。
CoTask<bool> statMergeOrSync(fuse_req_t req,
                             SyncType syncType,
                             RcInode &pi,
                             Inode &statResult,
                             uint64_t &replyLength,
                             MetadataRequestObserver::Ticket *observation = nullptr) {
  static monitor::CountRecorder statMergeCount("fuse.stat_merge");

  // 合并成功时保留调用方预先算好的应答长度，其中可包含尚未刷出的缓冲写。
  if (co_await pi.mergeStat(statResult, d.config->time_granularity())) {
    statMergeCount.addSample(1, {{monitor::TagKey::kInstance, "merged"}});
    co_return true;
  }
  statMergeCount.addSample(1, {{monitor::TagKey::kInstance, "sync_fallback"}});

  auto userInfo = d.requestUserInfo(req);
  // 接手本次同步工作，失败是否重新入队由同步函数决定。
  (co_await d.dirtyInodes.coLock())->erase(statResult.id);
  // Without a hint the sync takes the length from storage and needs the IO gate held exclusively (see SyncOutcome);
  // otherwise it holds no gate.
  // 先采样提示决定是否独占，实际提交时还会复查。
  auto exclusive = !(co_await pi.dynamicAttr.coSharedLock())->hintLength.has_value();
  Result<SyncOutcome> res = makeError(StatusCode::kUnknown);
  // 循环只为提示消失时切换到独占模式。
  while (true) {
    InodeIoGate::TruncateLock exclusiveLock;
    // 没有提示时必须在长度重算期间排除本地写。
    if (exclusive) {
      exclusiveLock = co_await pi.ioGate.mutex.co_scoped_lock();
    }
    // Only disable the clean-inode shortcut; this is not ForceFsync and still
    // permits the normal length hint to avoid a storage scan.
    // 禁止因代次干净跳过，否则无法替换可能过期的查询结果。
    res = co_await withRequestInfo(req, sync(userInfo, pi, syncType, exclusive, false /* skipIfClean */));
    // 报错或拿到有效同步结果都结束循环。
    if (res.hasError() || !res->needExclusive) {
      break;
    }
    // 若采样后提示失效，下轮取得独占门锁。
    exclusive = true;
  }
  // 同步失败已无法可靠展示长度，向内核回复错误。
  if (res.hasError()) {
    handle_error(req, res, false, observation);
    co_return false;
  }
  XLOGF_IF(FATAL, !res->inode, "stat fallback sync returned no inode for {}", statResult.id);
  // 用同步返回的节点整体替换原查询快照。
  statResult = std::move(*res->inode);
  // 单独交付用于属性响应的文件长度。
  replyLength = res->replyLength;
  // 再合入可能已完成的较新同步或截断。
  co_await pi.mergeConfirmedStat(statResult);
  // 展示时间还需考虑尚未提交的本地事件。
  co_await pi.mergeLocalTimes(statResult, d.config->time_granularity());
  co_return true;
}

// how many entries one meta list RPC returns; the streaming listing below
// materializes this many at a time instead of walking the whole directory
// 每次元数据列目录最多请求的条目数，与内核应答字节上限分开。
static constexpr int32_t kMetaListPageSize = 256;

// Whether a new listing walks the directory a page at a time (true) or pulls all
// of it before the first reply (false, the old behaviour). Read per listing, so
// a hot update applies to the next readdir without restarting the daemon.
// 缺少配置时默认按需分页，已有句柄沿用首次选定的模式。
bool incrementalListdirEnabled() { return !d.config || d.config->enable_incremental_listdir(); }

// materialize more of a real directory listing into its streaming state.
// resumes from state.nextCursor, appends in meta listing order, and advances the
// cursor; sets exhausted when the meta service reports no further pages.
//
// With incremental listings the caller materializes one page and comes back for
// more only when an offset walks past what is there. Otherwise the whole
// directory is pulled here, before the reply, exactly as the old snapshot did.
// Which one applies is fixed on the state when the listing is created, so a hot
// update never changes the behaviour of a listing in progress.
//
// replies the error and returns false on failure.
// 在目录状态锁内追加一页，关闭增量模式时连续拉取至末尾。
CoTask<bool> appendMetaDirPage(fuse_req_t req, InodeId ino, const UserInfo &userInfo, ReaddirState &state) {
  // A page that is not the last must carry entries, or resuming from it could
  // never advance the cursor and we would replay the same RPC forever. The meta
  // service guarantees this (List.cc keeps more false for an empty page); treat
  // a violation as the end of the listing rather than spinning on it.
  // 每轮从上次已保存的名称之后取下一批。
  for (bool more = true; more;) {
    // 页时间记录发请求的时刻，供后续带属性枚举判断新旧。
    auto issuedAt = SteadyClock::now();
    // 传递内核中断上下文，按当前游标向元数据服务列目录。
    auto ret = co_await withRequestInfo(
        req,
        d.metaClient->list(userInfo, ino, std::nullopt, state.nextCursor, kMetaListPageSize, false));
    // 列举失败时由本层发送唯一错误应答。
    if (ret.hasError()) {
      handle_error(req, ret);
      // 全量模式不能把中途失败留下的前缀当作完整快照。
      if (!state.incremental) {
        // An eager listing promises one whole snapshot before its first reply,
        // and a failed pull leaves no reply behind, so drop the prefix and let
        // the retry list from the beginning - the same all-or-nothing snapshot
        // the old listMetaDir took. An incremental listing must keep its
        // prefix: offsets already handed to the kernel are pinned to it.
        // 根目录保留预置的虚拟入口，其他目录从空列表重试。
        const size_t keep = ino == InodeId::root() ? 1 : 0;  // the seeded virtDir
        // 一并重置分页位置，避免从旧游标跳过条目。
        state.reset(keep);
      }
      // 增量模式保留先前成功的页，当前请求到此结束。
      co_return false;
    }

    // 即使服务端声称还有数据，空页也必须停止以避免游标原地循环。
    more = ret->more && !ret->entries.empty();
    // 将本页条目和请求时间一同纳入句柄状态。
    state.appendPage(std::move(ret->entries), issuedAt);
    // 增量模式每次只拉一页，由外层决定是否继续。
    if (state.incremental) {
      // stop after one page; the next call resumes from the cursor
      // 记住是否到末尾，后续偏移查询可避免重复请求。
      state.exhausted = !more;
      break;
    }
    // 全量模式到达末页才停止。
    if (!more) {
      state.exhausted = true;
      break;
    }
    // 以本轮最后一个名称继续，不能用内核数字偏移直接请求远端。
    state.nextCursor = state.entries.back().name;
  }

  // 枚举完成后不再保留续查名称。
  if (state.exhausted) {
    state.nextCursor.clear();
  } else {
    // the cursor is the name of the last entry returned, which is where the
    // next page resumes
    // 增量模式留下末项名称供下一轮继续。
    state.nextCursor = state.entries.back().name;
  }

  // 成功包括已到末尾且没有新增条目的情况。
  co_return true;
}

// grow a handle's listing until the entry at `target` exists or the meta
// service runs out of pages, then hand back the state. callers pass target ==
// the offset they are about to serve, so paging stays tied to how far the
// caller walked and a huge directory is never listed in one go. `target` is a
// hint, not a guarantee: the listing can end early.
//
// the map lock only guards the lookup/insert; the per-state mutex taken
// afterwards serializes page materialization, so concurrent getdents64 on one
// handle extend the listing exactly once while other handles proceed
// independently. the state is returned by shared_ptr, so a concurrent
// releasedir dropping it from the map cannot pull it out from under a caller
// still paging through it. replies the error on failure and returns nullptr.
// 找到句柄专属目录状态，并按目标下标补齐所需页面。
CoTask<std::shared_ptr<ReaddirState>> ensureReaddirState(fuse_req_t req,
                                                         uint64_t did,
                                                         InodeId ino,
                                                         const UserInfo &userInfo,
                                                         size_t target) {
  std::shared_ptr<ReaddirState> state;
  {
    // 目录表锁串行首次创建和关闭删除，不跨远端列举。
    auto lock = co_await d.readdirResultsMutex.co_scoped_lock();
    auto it = d.readdirResults.find(did);
    // 同一句柄首次读取时才分配状态。
    if (it == d.readdirResults.end()) {
      auto fresh = std::make_shared<ReaddirState>();
      // the mode is fixed for the life of the listing: a hot update applies to
      // the next readdir, not to this one half-way through
      // 固定增量策略，避免配置变化混用两种游标语义。
      fresh->incremental = incrementalListdirEnabled();
      // 根目录在真实条目之前额外提供虚拟目录入口。
      if (ino == InodeId::root()) {
        // the virtual entry is fixed, not paged: seed it so the first reply
        // already reports it and nothing has to inject it later
        // 预置项占用下标零，后续分页必须计入它。
        fresh->entries.push_back(
            DirEntry(ino, virtDir, {virtDirInode.id, virtDirInode.data().getType(), virtDirInode.data().acl}));
      }
      // 在表锁下发布，保证并发读取拿到同一游标。
      it = d.readdirResults.emplace(did, std::move(fresh)).first;
    }
    // 复制共享指针，关闭目录移除表项后本次读取仍可继续。
    state = it->second;  // owning copy: releasedir may drop the map entry
  }

  // An eager listing must be complete before its first reply, so page until the
  // state says exhausted; a failed pull resets it (see appendMetaDirPage), so
  // this also drives the retry into a fresh full listing rather than handing out
  // the prefix that happened to arrive. An incremental listing only needs the
  // entry at `target`, and a failed page keeps its cursor for the retry.
  //
  // A listing holding nothing but the seeded root entry has not fetched a page
  // yet: page once so the first reply carries real entries too, even though
  // index 0 already exists. After that, entries[target] exists iff
  // entries.size() > target, for root and non-root alike.
  // 区分只有预置项和已经取得真实页面两种状态。
  const size_t seeded = ino == InodeId::root() ? 1 : 0;
  // 按句柄串行推进游标，其他目录可并行拉取。
  auto stateLock = co_await state->mutex.co_scoped_lock();
  // 未到末尾且尚未覆盖目标、只有预置项或要求全量时继续补页。
  while (!state->exhausted &&
         (!state->incremental || state->entries.size() <= target || state->entries.size() == seeded)) {
    // 拉取失败已经应答，空指针让枚举方直接退出。
    if (!co_await appendMetaDirPage(req, ino, userInfo, *state)) {
      co_return nullptr;
    }
  }
  // 交付共享状态，访问可增长的条目数组仍需持锁。
  co_return state;
}

// take (once) the listing snapshot of a virtual dir onto its dir handle and
// hand back an owning reference for the caller to page. `node` is the dir's
// serving node - tag-dispatched for virtual ids, content-dispatched for real
// dirs a node claims (null lists empty rather than leak an unassigned id to
// the meta service). concurrent first calls may race to list, but only the
// first snapshot lands (compare-exchange), so every offset continuation on
// the handle pages the same listing and no reader ever sees the snapshot
// swapped out from under it; a losing snapshot dies right here, returning
// whatever per-entry state it held (the VirtEntries deleter contract, see
// VirtNode.h). replies the error and returns nullptr on failure
// 为虚拟目录句柄固定一份普通枚举与带属性枚举共用的快照。
CoTask<VirtEntries> ensureVirtEntries(fuse_req_t req,
                                      DirHandle &dh,
                                      InodeId ino,
                                      VirtNode *node,
                                      const UserInfo &userInfo) {
  // 首次发布后直接复用，确保续读偏移指向同一批名称。
  if (auto snapshot = dh.virtEntries.load()) {
    co_return snapshot;
  }
  VirtEntries listed;
  // 有服务节点时由它根据用户身份列出内容。
  if (node) {
    auto res = co_await node->list(ino, userInfo);
    // 列举失败立即应答，不发布失败快照。
    if (res.hasError()) {
      handle_error(req, res);
      co_return nullptr;
    }
    // 接管本轮成功取回的条目集合。
    listed = std::move(*res);
  } else {
    // 无服务节点时发布有效空列表，区别于出错返回空指针。
    listed = std::make_shared<std::vector<VirtEntry>>();
  }
  VirtEntries expected;
  // 仅当仍未发布时安装本轮结果，并发首读只选一份。
  if (dh.virtEntries.compare_exchange_strong(expected, listed)) {
    co_return listed;
  }
  // 竞争失败时使用胜者写回的快照，丢弃本轮副本。
  co_return expected;  // a concurrent first call beat us; page its snapshot
}

// 从固定大小的控制参数读取字符串，最多扫描字段长度。
std::string getCString(const char *cstr, size_t maxlen) {
  // 未遇终止符时也不会读出输入范围。
  auto len = strnlen(cstr, maxlen);
  return std::string(cstr, len);
}

}  // namespace

// 确认写入末端的条带范围，在当前截断代次登记在途写。
CoTryTask<WriteTicket> RcInode::beginWrite(flat::UserInfo userInfo,
                                           meta::client::MetaClient &meta,
                                           uint64_t offset,
                                           uint64_t length) {
  // 读取布局快照，用文件末端计算所需条带。
  auto pinode = inode.load()->inode;
  auto stripe = pinode.asFile().layout.stripeForEndOffset(offset + length);
  {
    // 在属性读锁内同时判断范围并取截断版本。
    auto guard = co_await dynamicAttr.coSharedLock();
    // 零表示没有动态上限，已有范围足够时也无需扩展。
    if (!guard->dynStripe || guard->dynStripe >= stripe) {
      // don't need update dynamic stripe
      // 在释放属性锁前通知直接读已有写入开始。
      co_return WriteTicket::start(directRead, guard->confirmedLength.truncateVer);
    }
  }

  // only allow 1 task extend stripe
  // 每个节点同时只允许一个扩展请求，等待时不持有属性锁。
  co_await extendStripeLock.co_lock();
  // 无论复查命中还是远端失败，离开函数都会释放扩展锁。
  SCOPE_EXIT { extendStripeLock.unlock(); };
  {
    // check stripe again
    // 等待期间其他写可能已扩展，重新读取最新范围。
    auto guard = co_await dynamicAttr.coSharedLock();
    // 前一请求已经满足本次需求时跳过重复扩展。
    if (!guard->dynStripe || guard->dynStripe >= stripe) {
      // don't need update dynamic stripe
      // 票据绑定复查时的截断版本。
      co_return WriteTicket::start(directRead, guard->confirmedLength.truncateVer);
    }
  }

  // 请求元数据服务把动态范围扩展到本次末端。
  auto res = co_await meta.extendStripe(userInfo, pinode.id, stripe);
  // 扩展失败不创建写票据，调用方不能开始块写。
  CO_RETURN_ON_ERROR(res);

  // 独占动态属性以应用远端回复并同步发布边界。
  auto guard = co_await dynamicAttr.coLock();
  guard->update(*res);
  // 让直接读看到更新后的可补零范围。
  publishBound(*guard);
  // 返回的非零范围仍不足意味着扩展契约未满足。
  if (guard->dynStripe && guard->dynStripe < stripe) {
    XLOGF(DFATAL, "after extend stripe, {} < {}", guard->dynStripe, stripe);
    // 把范围异常上送，避免写入布局尚未覆盖的区间。
    co_return makeError(MetaCode::kFoundBug, fmt::format("{} < {} after extend", guard->dynStripe, stripe));
  }
  // 票据交给写路径，扩展互斥锁则在此函数退出时释放。
  co_return WriteTicket::start(directRead, guard->confirmedLength.truncateVer);
}

// 按直接写或缓冲刷出的实际结果发布长度边界并结清在途计数。
CoTask<void> RcInode::finishWrite(flat::UserInfo userInfo,
                                  WriteTicket ticket,
                                  uint64_t offset,
                                  ssize_t ret,
                                  const BufferFlush *buffer,
                                  bool flushed) {
  // 持有属性写锁直到边界发布和脏标记登记完成。
  auto guard = co_await dynamicAttr.coLock();
  auto pinode = inode.load()->inode;
  // Without a ticket, no local truncate can have run since: the caller holds the IO gate.
  // 准入失败丢弃缓冲时没有票据，改用当前确认的截断版本。
  auto version = ticket ? ticket.truncateVer() : guard->confirmedLength.truncateVer;
  // 分开记录成功写证明的末端和失败丢弃前已应答的末端。
  std::optional<meta::VersionedLength> end, dropped;
  // 默认没有跨缓冲区的尾段需要结束。
  uint64_t finishedTails = 0;
  // 缓冲里可能混有尚未向内核应答的当前写入。
  if (buffer) {
    // A full buffer in a write's copy loop ends with part of that write, not acknowledged yet.
    // 满缓冲可能含当前请求的部分数据，先只发布早先请求已应答的末端。
    if (flushed) {
      end = meta::VersionedLength{buffer->ackedEnd, version};
    // 失败丢弃也要保留已经对外承诺过的范围。
    } else if (buffer->dropOnFailure) {
      // The kernel's i_size covers the dropped data, so the hole they leave must not read as EOF.
      dropped = meta::VersionedLength{buffer->ackedEnd, version};
    }
    // 仅在缓冲不再等待重试时结清其中挂起的尾段。
    if (flushed || buffer->dropOnFailure) {
      finishedTails = buffer->pendingFinish;
    }
  // 非缓冲写按实际非负进度计算，负值表示末端不确定。
  } else if (ret >= 0) {
    // 零字节写不能用起始偏移把文件扩长。
    end = meta::VersionedLength{ret ? offset + ret : 0, version};
  }
  // Under the lock, so the write time kept for this inode is its latest. A failed write may have
  // changed data; a zero-byte write did not.
  // 零进度不记写时间，负值表示数据可能已变，也要记时并在发布边界后结清计数。
  finishWriteLocked(*guard,
                    userInfo,
                    std::move(ticket),
                    end,
                    dropped,
                    finishedTails,
                    ret != 0 ? std::optional(UtcClock::now()) : std::nullopt);
  // 将需要同步元数据的节点交给后台集合。
  (co_await d.dirtyInodes.coLock())->insert(pinode.id);
}

// 截断失败后按数据是否可能改变决定是否补交状态。
CoTask<void> RcInode::finishTruncateFailure(flat::UserInfo userInfo, bool dataMayHaveChanged, UtcTime truncateTime) {
  // 与写完成串行修正长度提示和修改时间。
  auto guard = co_await dynamicAttr.coLock();
  // 只有属性状态要求补交时才登记后台工作。
  if (guard->finishTruncateFailure(userInfo, dataMayHaveChanged, truncateTime)) {
    (co_await d.dirtyInodes.coLock())->insert(inode.load()->inode.id);
    // Attributes the kernel cached before this write time must not answer later stats.
    // 即使请求失败也通知内核重新获取属性。
    notify_inval_inode(inode.load()->inode.id);
  }
}

// A pending inode leaves pendingCommits once its writes are committed, or when they cannot be: the
// error rejects every retry (the inode is gone, or the writer lost access). A forgotten RcInode then
// leaves the inode table. syncMtx orders this after a failed close that marked it pending.
// 解除失败关闭留下的保留责任，必要时回收零引用节点。
static CoTask<void> dropPending(const std::shared_ptr<RcInode> &pi, bool giveUp) {
  auto id = pi->inode.load()->inode.id;
  {
    // 与新关闭请求串行，避免抹掉刚登记的补交责任。
    auto syncLock = co_await pi->syncMtx.co_scoped_lock();
    // 在属性共享锁内判断是否仍有未提交的写。
    auto attrs = co_await pi->dynamicAttr.coSharedLock();
    // 正常收尾遇到较新写入时继续保留节点。
    if (!giveUp && attrs->written != attrs->synced) {
      co_return;
    }
    // 已经追平或明确放弃时移除待提交记录。
    (co_await d.pendingCommits.coLock())->erase(id);
  }
  // 释放同步和属性锁后再独占节点表，遵循表锁先于集合锁的顺序。
  auto lock = co_await d.inodesMutex.co_scoped_lock();
  auto it = d.inodes.find(id);
  // 复查对象身份、引用和新登记的补交任务，避免误删替换后的节点。
  if (it != d.inodes.end() && it->second == pi && pi->refcount == 0 &&
      !(co_await d.pendingCommits.coLock())->contains(id)) {
    // 仅撤销表中的最后保留，当前协程仍持有共享指针。
    d.inodes.erase(it);
  }
}

// 后台按节点补交写入状态，兼顾关闭失败后遗留的任务。
CoTask<void> FuseClients::periodicSync(InodeId inodeId) {
  // 先区分普通脏节点与挂载端接手的关闭失败。
  auto pending = (co_await pendingCommits.coLock())->contains(inodeId);
  // 关闭周期同步只跳过普通工作，待提交责任仍要履行。
  if (!pending && !config->periodic_sync().enable()) {
    co_return;
  }

  // 从表中取得跨越本次异步同步的节点引用。
  auto pi = co_await inodeOf(inodeId);
  // 找不到节点时已没有本地快照可用于补交。
  if (!pi) {
    XLOGF(INFO, "Inode {} not found", inodeId);
    // 清除失去对应节点的待提交编号。
    if (pending) {
      (co_await pendingCommits.coLock())->erase(inodeId);
    }
    co_return;
  }
  auto piInodeId = pi->inode.load()->inode.id;

  XLOGF_IF(FATAL, inodeId != piInodeId, "want {}, found {}", inodeId, piInodeId);
  XLOGF(DBG, "PeriodSync {}", piInodeId);

  // 后台没有内核请求，从最近写入者恢复身份。
  fuse_ctx ctx{};
  {
    // 在同一读锁下取得写入者的用户和组。
    auto writer = co_await pi->dynamicAttr.coSharedLock();
    ctx.uid = writer->writer.toUnderType();
    ctx.gid = writer->writerGid.toUnderType();
  }
  // 对后台身份执行与前台相同的根用户映射。
  ctx = rootUserMapping.map(ctx);
  // 用挂载令牌构造远端调用凭据。
  auto userInfo = UserInfo(Uid(ctx.uid), Gid(ctx.gid), fuseToken);
  // 写入者已变为只读时不再代其提交。
  if (d.userConfig.readonly(userInfo)) {
    // 只读限制下明确放弃此前接手的任务。
    if (pending) {
      XLOGF(ERR, "drop pending commit of {}: writer {} is read-only", inodeId, ctx.uid);
      co_await dropPending(pi, true);
    }
    co_return;
  }

  // 首轮允许与本地写并行。
  auto exclusive = false;
  Result<SyncOutcome> res = makeError(StatusCode::kUnknown);
  // 仅当同步要求排除并发写时换锁重试。
  while (true) {
    InodeIoGate::WriteLock sharedLock;
    InodeIoGate::TruncateLock exclusiveLock;
    // 缺少长度提示的重试独占节点门锁。
    if (exclusive) {
      exclusiveLock = co_await pi->ioGate.mutex.co_scoped_lock();
    } else {
      // 首轮共享门锁仍会阻止截断。
      sharedLock = co_await pi->ioGate.mutex.co_scoped_lock_shared();
    }
    // try flush buf first
    // 配置允许且缓冲锁立即可得时才刷出，忙时跳过缓冲阶段。
    if (config->periodic_sync().flush_write_buf() && pi->wbMtx.try_lock()) {
      // 保证刷出失败早退也归还缓冲锁。
      SCOPE_EXIT { pi->wbMtx.unlock(); };

      auto wb = pi->writeBuf;
      // 只提交有效区间，空缓冲无需访问存储。
      if (wb && wb->len) {
        // 周期刷写失败保留数据及待结算尾段。
        auto result = co_await flushWriteBuffer(userInfo, pi, *wb, wb->off + wb->len, true);
        // 失败就跳过本轮同步，若在 beginWrite 阶段失败，保留缓冲的路径不会调用 finishWrite 重新登记脏项。
        if (result.hasError()) {
          XLOGF(WARN, "{} flush buf failed", inodeId);
          co_return;
        }
      }
    }

    // 以普通后台确认代次决定是否发起元数据请求。
    res = co_await sync(userInfo, *pi, SyncType::PeriodSync, exclusive);
    // 实际失败或无需换锁时结束本轮尝试。
    if (res.hasError() || !res->needExclusive) {
      break;
    }
    // 下一轮释放共享锁后再独占复查。
    exclusive = true;
  }
  // 同步失败不会被当作正常确认。
  if (res.hasError()) {
    XLOGF(ERR, "period sync {} failed, error {}", inodeId, res.error());
    // 仅当错误已不允许接管时放弃关闭补交责任。
    if (pending && !shouldOwnFailedClose(res.error())) {
      XLOGF(ERR, "drop pending commit of {}: error {} is not retryable", inodeId, res.error());
      co_await dropPending(pi, true);
    }
    co_return;
  }
  // 实际取得提交快照时才统计一次后台同步。
  if (res->inode) {
    record("periodic_sync", userInfo.uid.toUnderType());
  }
  // 即使本轮已干净而跳过请求，也要复查能否释放保留节点。
  if (pending) {
    // 不强制放弃，允许并发新写继续保留任务。
    co_await dropPending(pi, false);
  }

  co_return;
}

// 连接建立时协商内核能力，并发布后续打开和缓存路径使用的实际结果。
void AsyncFuse::handleInit(void *userdata, struct fuse_conn_info *conn) {
  (void)userdata;

  XLOGF(INFO, "hf3fs_init()");
  // 结合挂载选择和内核能力决定能否并行处理目录操作。
  bool parallelDiropsEnabled = configureParallelDirops(*conn, d.enableParallelDirops);
  XLOGF(INFO,
        "FUSE parallel dirops: {} (configured={}, capable={})",
        parallelDiropsEnabled ? "ON" : "OFF",
        d.enableParallelDirops,
        (conn->capable & FUSE_CAP_PARALLEL_DIROPS) != 0);
  // 保存是否支持只使目录项过期的通知方式。
  d.supportExpireEntry = (conn->capable & FUSE_CAP_EXPIRE_ONLY) != 0;
  XLOGF(INFO,
        "FUSE notify_expire_entry support (FUSE_EXPIRE_ONLY, kernel protocol >= 7.38): {}",
        d.supportExpireEntry.load());
  // 仅在挂载请求写回且内核支持时主动设置写回位。
  if (d.enableWritebackCache && (conn->capable & FUSE_CAP_WRITEBACK_CACHE)) {
    conn->want |= FUSE_CAP_WRITEBACK_CACHE;
    XLOGF(INFO, "FUSE writeback cache: ON");
  }
  // Not inside XLOGF: it skips its arguments when the level is disabled.
  // 按配置和连接能力协商管道传输方向。
  const auto splice = configureSplice(*conn, d.config->enable_splice());
  XLOGF(INFO,
        "FUSE splice read: {}, move: {}, write: {}",
        splice & FUSE_CAP_SPLICE_READ ? "ON" : "OFF",
        splice & FUSE_CAP_SPLICE_MOVE ? "ON" : "OFF",
        splice & FUSE_CAP_SPLICE_WRITE ? "ON" : "OFF");
  // 内核支持时请求携带完整属性的目录枚举。
  if (conn->capable & FUSE_CAP_READDIRPLUS) {
    conn->want |= FUSE_CAP_READDIRPLUS;
    // 自适应切换还需要额外能力位。
    if (conn->capable & FUSE_CAP_READDIRPLUS_AUTO) {
      conn->want |= FUSE_CAP_READDIRPLUS_AUTO;
      XLOGF(INFO, "FUSE readdirplus auto: ON");
    } else {
      XLOGF(INFO, "FUSE readdirplus: ON (auto not supported)");
    }
  }

  // atomic_o_trunc tri-state: nullopt keeps libfuse's default (enabled); an explicit
  // true/false forces the capability either way. Only meaningful when the kernel
  // advertises FUSE_CAP_ATOMIC_O_TRUNC in the INIT handshake.
  // 未显式配置时保留库原有的打开截断设置。
  if (d.enableAtomicOTrunc.has_value()) {
    // 显式开启仍需内核支持同一次打开携带截断。
    if (*d.enableAtomicOTrunc) {
      // 只在可用能力内设置请求位。
      if (conn->capable & FUSE_CAP_ATOMIC_O_TRUNC) {
        conn->want |= FUSE_CAP_ATOMIC_O_TRUNC;
        XLOGF(INFO, "FUSE atomic_o_trunc: ON (forced)");
      } else {
        XLOGF(WARN, "FUSE atomic_o_trunc forced ON but not supported by kernel");
      }
    } else {
      // 显式关闭时清除库可能预设的原子截断位。
      conn->want &= ~FUSE_CAP_ATOMIC_O_TRUNC;
      XLOGF(INFO, "FUSE atomic_o_trunc: OFF (forced)");
    }
  } else {
    XLOGF(INFO, "FUSE atomic_o_trunc: libfuse default ({})", (conn->want & FUSE_CAP_ATOMIC_O_TRUNC) ? "ON" : "OFF");
  }
  // the negotiated outcome gates blob dir support: its replace
  // activation protocol only reads open flags, which requires the kernel to
  // deliver O_TRUNC in FUSE_OPEN
  // 对象目录靠打开标志识别替换，只有内核支持且挂载请求了原子截断才可启用。
  d.atomicOTruncEnabled = (conn->capable & FUSE_CAP_ATOMIC_O_TRUNC) != 0 && (conn->want & FUSE_CAP_ATOMIC_O_TRUNC) != 0;
  // 写回模式也取协商结果，不能只看配置值。
  d.writebackCacheEnabled =
      (conn->capable & FUSE_CAP_WRITEBACK_CACHE) != 0 && (conn->want & FUSE_CAP_WRITEBACK_CACHE) != 0;
  // 以释放语义发布完成标记，使读取方能看到之前写入的能力状态。
  d.fuseCapabilitiesNegotiated.store(true, std::memory_order_release);
  // 根据最终能力检查对象目录是否可用。
  d.warnIfBlobDirInactive();

  // Readahead requests are reads too, so they cannot exceed max_buf_size.
  // 预读上限不能超过单个读写缓冲容量。
  conn->max_readahead = std::min(d.config->io_bufs().max_readahead(), d.config->io_bufs().max_buf_size());
  // 单次读写请求均以配置的最大缓冲字节数为界。
  conn->max_read = d.config->io_bufs().max_buf_size();
  conn->max_write = d.config->io_bufs().max_buf_size();
  // 1us, the precision meta keeps client times in, so that an explicit time copied from a file (cp -p,
  // touch -r) equals its source.
  // 内核时间粒度以纳秒表示，此处声明微秒精度。
  conn->time_gran = 1000;
}

// 连接销毁与显式停机共用同一清理入口。
void AsyncFuse::handleDestroy(void *userdata) {
  (void)userdata;
  stop();
}

// 停止消费请求后再停止挂载通知。
void AsyncFuse::stop() {
  // 多个停机来源只执行一次清理。
  std::call_once(stopped_, [&] {
    // Handlers may await notification tasks, so keep the notifier running.
    // 已建池时先请求停机并等待，若 stopAndJoin 返回错误仍继续关闭通知。
    if (pool_) pool_->stopAndJoin();
    // 未创建工作池也要关闭挂载通知。
    d.stopFuseNotifications();
  });
}

// 消费内核批量归还的查找引用，不产生普通响应载荷。
CoTask<void> AsyncFuse::handleForget(fuse_req_t req, fuse_ino_t fino, uint64_t nlookup) {
  // 将挂载编号还原为节点表和虚拟树识别的编号。
  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_forget(ino={}, nlookup={}, pid={})", ino, nlookup, fuse_req_ctx(req)->pid);
  record("forget", getRequestContext(req).uid);

  // 虚拟节点由各自的服务对象维护查找状态。
  if (ino.isVirt()) {
    // a virtual inode's state (if any) lives in its serving node; ids no
    // node serves, or entries a node never recorded (e.g. the throwaway mv
    // reply symlink), are silently dropped
    // 仅当编号仍有归属时才调用遗忘钩子。
    if (auto *node = virtNodeOf(ino)) {
      // 一次归还内核指定的引用数量。
      co_await node->forget(ino, nlookup);
    }
  } else {
    // 真实节点按计数扣减，待补交节点即使归零也可保留。
    co_await remove_entry(ino, nlookup);
  }
  // 遗忘请求按无回复协议结束，不能再发送错误码。
  fuse_reply_none(req);
  co_return;
}

// 按父目录和名称解析子项，向内核交付编号、属性与缓存期限。
CoTask<void> AsyncFuse::handleLookup(fuse_req_t req,
                                     fuse_ino_t fparent,
                                     const std::string name,
                                     std::optional<MetadataRequestObserver::Ticket> ticket) {
  // 票据保存在协程帧内，辅助应答函数只借用它。
  auto *observation = ticket ? &*ticket : nullptr;
  // 分派依据是父目录的真实编号。
  auto parent = real_ino(fparent);

  XLOGF(OP_LOG_LEVEL, "hf3fs_lookup(parent={}, name={}, pid={})", parent, name, fuse_req_ctx(req)->pid);
  record("lookup", getRequestContext(req).uid);

  // 使用发起者凭据选择查询权限和缓存策略。
  auto userInfo = d.requestUserInfo(req);

  struct fuse_entry_param e;
  // 先填用户默认期限，链接和虚拟项可单独覆盖。
  init_entry(&e, d.userConfig.getConfig(userInfo).attr_timeout(), d.userConfig.getConfig(userInfo).entry_timeout());
  // 根下保留名称直接映射到虚拟树入口。
  if (parent == InodeId::root() && name == virtDir) {  // the mount point of the virtual tree
    // 向虚拟根取属性，无需向真实根目录查找同名项。
    auto res = co_await virtTree().root.getattr(InodeId::virt(), userInfo);
    // 入口属性失败直接走观测错误应答。
    if (res.hasError()) {
      handle_error(req, res, false, observation);
    } else {
      // 以虚拟根提供的编号和属性构造结果。
      fillVirtEntry(&e, *res);
      // 发送目录项并记录应答阶段。
      observedReplyEntry(req, &e, observation);
    }
    co_return;
  }
  // 其余名称按父目录的内容归属选择查找方式。
  auto disp = co_await dirContentNodeOf(parent);
  // 虚拟目录和内容被接管的真实目录都优先交给服务节点。
  if (disp.node) {
    // one dispatch for both layers. content-dispatched hooks pre-credit the
    // kernel's reference (VirtNode.h accounting contract), no add_entry.
    // NOTE the error path deliberately never replies entry-shaped: content
    // lookups must not seed negative dentries.
    // 在当前请求上下文内查找，服务节点可为结果保留引用。
    auto res = co_await withRequestInfo(req, disp.node->lookup(parent, name, userInfo));
    // 虚拟查找失败走普通错误应答，不启用真实名称负缓存。
    if (res.hasError()) {
      handle_error(req, res, false, observation);
    } else {
      // 采用服务节点返回的属性和可选缓存覆盖值。
      fillVirtEntry(&e, *res);
      // 应答未送达时内核不会持有本次新引用。
      if (observedReplyEntry(req, &e, observation) < 0) {
        // No lookup credit reached the kernel; return the node's pre-credit.
        // 按返回子项的编号寻找实际负责回收的节点。
        if (auto *node = virtNodeOf(res->id)) {
          // 只撤回本次新增的一次查找。
          co_await node->forget(res->id, 1);
        }
      }
    }
    co_return;
  }
  // 无归属虚拟编号必须在本地结束，不能发往元数据服务。
  if (disp.virtId) {
    // an unassigned virtual id; never leak it to the meta service
    observedReplyError(req, ENOENT, observation);
    co_return;
  }

  // 记录普通快照的采样起点。
  auto timestamp = SteadyClock::now();
  // 对象目录确认另用启动时钟判断时效。
  auto blobRequestedAt = boottimeNow();
  // 以父编号和名称查询目录项自身，保留符号链接身份。
  auto res = co_await withRequestInfo(req, d.metaClient->stat(userInfo, parent, name, false));
  // 真实名称不存在时允许按用户配置回复可缓存的负项。
  if (res.hasError()) {
    handle_error(req, res, true, observation);
  } else {
    // 命中对象目录需要更新其本地身份记录。
    if (res->isBlobDir()) {
      // a stat of a live (nlink > 0) blob dir is a liveness proof - keep its
      // confirmation window warm for free (on-demand liveness), so
      // open/create/commit inside the window skip their own re-stat
      // 用请求开始时间确认目录，避免迟到回复延长有效期。
      d.blobTable.confirmDir(*res, blobRequestedAt);
    }
    // 未启用内核权限检查时拒绝暴露特殊文件。
    if (res->isSpecial() && !d.kernelChecksPermission) {
      // The kernel opens a FIFO or socket without a FUSE open, so only default_permissions
      // enforces its mode: never hand one to a mount without it.
      observedReplyError(req, EOPNOTSUPP, observation);
      co_return;
    }
    // 链接的名称和属性采用同一套专用缓存期限。
    if (res->isSymlink()) {
      e.attr_timeout = d.userConfig.getConfig(userInfo).symlink_timeout();
      e.entry_timeout = d.userConfig.getConfig(userInfo).symlink_timeout();
    }
    // 在后续同步之前登记查找引用，并按名称更新免会话标记。
    co_await add_named_entry(res.value(), &e, timestamp, name);
    // 只对要求查询时同步的用户检查本地待写状态。
    if (d.userConfig.getConfig(userInfo).sync_on_stat()) {
      // 合并模式先处理缓冲，再尝试在本地修正查询结果。
      if (d.userConfig.getConfig(userInfo).merge_on_stat()) {
        // flush the write buffer as usual (gated by flush_on_stat inside), but skip the meta sync
        // and merge locally tracked dirty attributes into the stat result instead
        // 仅要求按策略刷数据，失败已由辅助函数应答。
        if (!(co_await flushAndSync(req,
                                    linux_ino(res.value().id),
                                    true /* flushOnly */,
                                    SyncType::Lookup,
                                    nullptr,
                                    nullptr,
                                    observation))) {
          co_return;
        }
        // 取得驻留节点才能合并动态属性。
        if (auto pi = co_await inodeOf(res.value().id); pi) {
          // add_entry filled in the reply length
          // 初始展示长度沿用登记目录项时算出的值。
          uint64_t replyLength = e.attr.st_size;
          // 长度无法安全合并时回退到实际同步，失败则停止回复。
          if (!(co_await statMergeOrSync(req, SyncType::Lookup, *pi, res.value(), replyLength, observation))) {
            co_return;
          }
          // 仅普通文件有可替换的文件长度字段。
          if (res->isFile()) {
            res->asFile().length = replyLength;
          }
          // 将合并后的属性重新填入目录项。
          fillLinuxStat(e.attr, res.value());
        }
      // 未启用合并时允许直接同步元数据并更新目录项。
      } else if (!(co_await flushAndSync(req,
                                         linux_ino(res.value().id),
                                         false /* flushOnly */,
                                         SyncType::Lookup,
                                         nullptr,
                                         &e,
                                         observation))) {
        co_return;
      }
    }
    // 真实项在同步前已登记引用，此处忽略发送结果，发送失败也不扣回该引用。
    observedReplyEntry(req, &e, observation);
  }
}

// 按编号查询属性，兼作修改属性后需要重新取值的回复入口。
CoTask<void> AsyncFuse::handleGetattr(fuse_req_t req,
                                      fuse_ino_t fino,
                                      std::optional<struct fuse_file_info> fi,
                                      std::optional<MetadataRequestObserver::Ticket> ticket,
                                      std::optional<double> attrTimeout) {
  // 可选观测票据随协程存活直到发送属性或错误。
  auto *observation = ticket ? &*ticket : nullptr;
  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_getattr(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("getattr", getRequestContext(req).uid);

  struct ::stat buf;

  auto userInfo = d.requestUserInfo(req);

  // 查询节点自身时仅按虚拟编号分派，真实对象目录仍查元数据。
  if (ino.isVirt()) {
    // 解析编号所属节点，未分配的编号直接返回不存在。
    if (auto *node = virtNodeOf(ino)) {
      // 虚拟属性由当前用户可见的服务节点生成。
      auto res = co_await node->getattr(ino, userInfo);
      // 查询失败不再读取真实节点表。
      if (res.hasError()) {
        handle_error(req, res, false, observation);
      } else {
        // 按虚拟属性规则转换时间、长度和权限。
        fillLinuxStat(buf, *res);
        // 虚拟节点自定期限优先，否则采用用户默认值。
        observedReplyAttr(req,
                          &buf,
                          res->attrTimeout.value_or(d.userConfig.getConfig(userInfo).attr_timeout()),
                          observation);
      }
    } else {
      // an unassigned virtual id; never leak it to the meta service
      observedReplyError(req, ENOENT, observation);
    }
    co_return;
  }

  // in merge mode the write buffer is still flushed (gated by flush_on_stat inside flushAndSync),
  // but the meta sync is skipped: local dirty attributes are merged into the stat result below
  // 合并开关决定查询前只刷缓冲还是连同元数据一起同步。
  auto mergeOnStat = d.userConfig.getConfig(userInfo).merge_on_stat();
  // 启用查询同步时先处理本地写，失败已回复则终止。
  if (d.userConfig.getConfig(userInfo).sync_on_stat() && !(co_await flushAndSync(req,
                                                                                 fino,
                                                                                 mergeOnStat /* flushOnly */,
                                                                                 SyncType::GetAttr,
                                                                                 fi.has_value() ? &fi.value() : nullptr,
                                                                                 nullptr,
                                                                                 observation))) {
    co_return;
  }

  // 分别采集真实节点快照和对象目录确认所需的时钟。
  auto issuedAt = SteadyClock::now();
  auto blobRequestedAt = boottimeNow();
  // 按编号查询当前属性，无需重新解析父目录中的名称。
  auto res = co_await withRequestInfo(req, d.metaClient->stat(userInfo, ino, std::nullopt, false));
  // 查询失败时检查是否仍能回答已被删除的特殊文件。
  if (res.hasError()) {
    // 只有明确不存在才撤销对象目录确认。
    if (res.error().code() == MetaCode::kNotFound) {
      // Invalidate the positive cache; each session checks liveness at commit.
      // 防止后续继续信任该目录的旧身份。
      d.blobTable.invalidateDir(ino);
      // Meta drops a FIFO or socket with its last link, but a process may still hold it open:
      // the kernel serves its data, not its getattr. Answer from the cached attributes with no
      // links, as a local filesystem does for an open, unlinked file.
      // 特殊文件仍驻留时允许从本地快照回答已解除链接的节点。
      if (auto pi = co_await inodeOf(ino); pi && pi->inode.load()->inode.isSpecial()) {
        // 复制快照后修改展示值，不覆盖缓存中的原对象。
        auto unlinked = pi->inode.load()->inode;
        // 零链接数表示名称已消失。
        unlinked.nlink = 0;
        fillLinuxStat(buf, unlinked);
        // 沿用调用方指定的属性期限，包括修改后要求的零秒。
        observedReplyAttr(req,
                          &buf,
                          attrTimeout.value_or(d.userConfig.getConfig(userInfo).attr_timeout()),
                          observation);
        co_return;
      }
    }
    // 其他失败无法以旧快照替代，直接返回错误。
    handle_error(req, res, false, observation);
  } else {
    // 成功查询的对象目录刷新本地确认。
    if (res->isBlobDir()) {
      // a stat of a live (nlink > 0) blob dir is a liveness proof - keep its
      // confirmation window warm for free (on-demand liveness)
      // 用请求起点限制确认的新鲜度。
      d.blobTable.confirmDir(*res, blobRequestedAt);
    }
    // 属性查询只借用已有节点，不增加查找引用。
    auto pi = co_await inodeOf(ino);
    // Update the local state *before* replying: direct reads must already be bounded by the length the kernel
    // takes from this reply, and the reply carries that bound. The cache keeps the raw stat result.
    uint64_t replyLength = 0;
    // 仅驻留节点需要协调本地动态状态。
    if (pi) {
      // 更新确认属性时一并取得可展示长度。
      replyLength = co_await pi->update(*res);
      // 这些节点保留带时间的属性快照供后续快速访问。
      if (res->isFile() || res->isDirectory() || res->isSpecial()) {
        pi->storeInodeSnapshot(*res, issuedAt);
      }
    }
    // 让对象目录权限检查也看到本次查询结果。
    d.updateBlobDirAcl(*res, issuedAt);
    // 只有启用查询同步和本地合并且节点存在时才尝试合并。
    if (d.userConfig.getConfig(userInfo).sync_on_stat() && mergeOnStat && pi) {
      // merges the local write time as well
      // 无可靠提示时实际同步，失败已回复则停止。
      if (!(co_await statMergeOrSync(req, SyncType::GetAttr, *pi, res.value(), replyLength, observation))) {
        co_return;
      }
    // 其他驻留节点仍需反映本地尚未提交的时间。
    } else if (pi) {
      co_await pi->mergeLocalTimes(res.value(), d.config->time_granularity());
    }
    // 文件展示长度用动态属性结果，缺少驻留节点则保留远端值。
    if (pi && res->isFile()) {
      res->asFile().length = replyLength;
    }
    // 将最终快照转为内核结构。
    fillLinuxStat(buf, res.value());
    // 调用者指定的缓存期限优先，特别是修改属性后的零秒。
    observedReplyAttr(req, &buf, attrTimeout.value_or(d.userConfig.getConfig(userInfo).attr_timeout()), observation);
  }
}

#ifndef FUSE_READ_ONLY
// 按掩码依次修改权限、长度和时间，后一步失败不会撤销前面成功的修改。
CoTask<void> AsyncFuse::handleSetattr(fuse_req_t req,
                                      fuse_ino_t fino,
                                      struct stat attr,
                                      int to_set,
                                      std::optional<struct fuse_file_info> fi) {
  (void)fi;

  auto userInfo = d.requestUserInfo(req);
  // 用户只读时在任何属性修改前拒绝请求。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_setattr(ino={}, to_set={}, pid={})", ino, to_set, fuse_req_ctx(req)->pid);
  record("setattr", getRequestContext(req).uid);

  // virtual inodes route to the serving node's setattr hook (partial support
  // is the node's business, default EPERM), before any inode-table lookup -
  // their FileHandle::rcinode is null and inodeOf would come up empty anyway
  // 虚拟编号不参与真实文件的同步和截断流程。
  if (ino.isVirt()) {
    // 有对应服务节点才允许交由其判断支持的属性。
    if (auto *node = virtNodeOf(ino)) {
      // 原样传递字段掩码，让节点解释哪些值有效。
      auto res = co_await withRequestInfo(req, node->setattr(ino, attr, to_set, userInfo));
      // 虚拟修改失败直接返回节点错误。
      if (res.hasError()) {
        handle_error(req, res);
      } else {
        struct ::stat buf;
        // 将修改后返回的虚拟属性转为内核格式。
        fillLinuxStat(buf, *res);
        // 此处使用虚拟节点指定的期限或用户默认期限。
        fuse_reply_attr(req, &buf, res->attrTimeout.value_or(d.userConfig.getConfig(userInfo).attr_timeout()));
      }
    } else {
      // 无节点接管的虚拟编号不允许修改。
      fuse_reply_err(req, EPERM);
    }
    co_return;
  }

  struct fuse_file_info fi2 {};
  // 缺少打开信息时构造空句柄，后续按编号查找。
  if (!fi) {
    fi = fi2;
  }
  // 优先取得句柄绑定的节点以共享写缓冲与同步锁。
  auto pi = co_await inodeOf(*fi, ino);
  // 节点已不在本地时无法协调截断和时间修改。
  if (!pi) {
    // not materialized (should not happen for a real ino the kernel holds);
    // the SET_ATTR_SIZE path below dereferences pi unconditionally
    fuse_reply_err(req, ENOENT);
    co_return;
  }

  // The kernel installs a SETATTR reply's size unconditionally: a reply from a meta RPC first goes through
  // updateForReply, so direct reads are bounded by at least that size and it covers this mount's acknowledged writes.
  // A truncate's own result is already both.
  // 保存最后一次实际修改的结果，无修改时留空。
  std::optional<Result<Inode>> res;
  // 跟踪最后一份结果是否已经合入本地属性。
  bool replyUpdated = false;
  // 将同一次请求中的所有权和权限修改合并提交。
  if (to_set & (FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID)) {
    // 未被掩码选中的字段保留空值，避免覆盖原权限。
    std::optional<Permission> perm = std::nullopt;
    std::optional<Uid> uid = std::nullopt;
    std::optional<Gid> gid = std::nullopt;
    // 仅提取内核明确指定的新用户编号。
    if (to_set & FUSE_SET_ATTR_UID) {
      uid = Uid(attr.st_uid);
    }
    // 组编号独立于属主字段更新。
    if (to_set & FUSE_SET_ATTR_GID) {
      gid = Gid(attr.st_gid);
    }
    // 修改权限时去掉文件类型位。
    if (to_set & FUSE_SET_ATTR_MODE) {
      perm = Permission(attr.st_mode & ALLPERMS);
    }
    // 用发出时间标记权限回复的快照。
    auto issuedAt = SteadyClock::now();
    // 只提交有值的权限字段，按编号定位当前节点。
    res =
        co_await withRequestInfo(req, d.metaClient->setPermission(userInfo, ino, std::nullopt, false, uid, gid, perm));
    // 权限修改失败后不再尝试截断或改时间。
    if (res->hasError()) {
      handle_error(req, res.value());
      co_return;
    }
    // 对象目录的权限更新采用操作完成后的时间。
    if (res->value().isBlobDir()) {
      // A successful mutation fences all reads issued before its completion,
      // including GETATTRs that started while setPermission was in flight.
      issuedAt = SteadyClock::now();
    }
    // 将新权限保存在驻留节点，后续本地检查可见。
    if (pi) {
      pi->storeInodeSnapshot(res->value(), issuedAt);
    }
    // 同步更新对象目录访问控制缓存。
    d.updateBlobDirAcl(res->value(), issuedAt);
    // 生成应答前合并动态长度和时间。
    co_await pi->updateForReply(res->value(), d.config->time_granularity());
    // 标记当前结果无需再次合并。
    replyUpdated = true;
  }
  // 长度修改独立执行，可与权限修改同时出现在掩码里。
  if (to_set & FUSE_SET_ATTR_SIZE) {
    // 经节点独占截断路径先处置旧缓冲，再设置字节长度。
    res = co_await withRequestInfo(req, truncate(userInfo, pi, attr.st_size));
    // 截断失败返回错误，不回滚先前权限变更。
    if (res->hasError()) {
      handle_error(req, res.value());
      co_return;
    }
    // 截断结果替代权限回复，仍需合入本地时间。
    replyUpdated = false;
  }
  // 有访问或修改时间字段时再发时间请求。
  if (to_set & (FUSE_SET_ATTR_ATIME | FUSE_SET_ATTR_MTIME)) {
    std::optional<UtcTime> atime, mtime;
    // 显式设访问时间要废弃旧读事件。
    if (to_set & FUSE_SET_ATTR_ATIME) {
      // 避免后续同步重新带上修改前记录的访问时间。
      pi->readAtime.resetRead();
      // 区分取当前时间的哨兵与调用者提供的时间值。
      atime = (to_set & FUSE_SET_ATTR_ATIME_NOW) ? SETATTR_TIME_NOW : explicitTime(attr.st_atim);
    }
    // 只有选中修改时间才需要考虑吸收旧写事件。
    if (to_set & FUSE_SET_ATTR_MTIME) {
      // 保留立即设时与精确指定时间两种语义。
      mtime = (to_set & FUSE_SET_ATTR_MTIME_NOW) ? SETATTR_TIME_NOW : explicitTime(attr.st_mtim);
    }
    // A utimens that sets mtime stands for the writes this mount completed before it: flush the
    // buffered ones, keep commits out until utimes returns, and on success commit them without another mtime event.
    InodeIoGate::WriteLock ioLock;
    std::unique_lock<folly::coro::Mutex> syncLock;
    // 记录本次修改时间所覆盖的写代次上界。
    uint64_t absorbedUpTo = 0;
    // 仅普通文件的修改时间与本地待提交写时间冲突。
    auto absorb = mtime.has_value() && pi->inode.load()->inode.isFile();
    // 先把早先接受的缓冲写纳入时间排序。
    if (absorb) {
      // 共享门锁阻止截断跨越这次改时间操作。
      ioLock = co_await pi->ioGate.mutex.co_scoped_lock_shared();
      // 刷出失败时保留缓冲，不继续覆盖修改时间。
      auto flushed = co_await withRequestInfo(req, flushWriteBuf(userInfo, pi));
      // 数据未刷出就把失败回给内核。
      if (flushed.hasError()) {
        handle_error(req, flushed);
        co_return;
      }
      // 与同步和关闭串行，防止旧写时间在远端调用期间被提交。
      syncLock = co_await pi->syncMtx.co_scoped_lock();
      // 在属性读锁内取样，之后的新写不应被本次改时间吞掉。
      auto attrs = co_await pi->dynamicAttr.coSharedLock();
      // 只吸收到当前已登记的写代次。
      absorbedUpTo = attrs->written;
    }
    // Sample this event independently of explicit atime/mtime targets. UTIME_NOW stays the sentinel;
    // meta decides whether to use the client's local clock for this event.
    // 采集客户端当前时间供服务端解释时间请求。
    auto clientTime = UtcClock::now();
    // 用单调时钟标记这次属性快照。
    auto issuedAt = SteadyClock::now();
    // 一次提交选中的访问时间和修改时间。
    res = co_await withRequestInfo(req,
                                   d.metaClient->utimes(userInfo, ino, std::nullopt, false, atime, mtime, clientTime));
    // 远端失败时不消费本地旧写时间。
    if (res->hasError()) {
      handle_error(req, res.value());
      co_return;
    }
    // 成功后发布远端时间快照。
    if (pi) {
      pi->storeInodeSnapshot(res->value(), issuedAt);
    }
    // 将新快照也提供给对象目录权限缓存。
    d.updateBlobDirAcl(res->value(), issuedAt);
    // Still holding the IO gate and syncMtx of an absorbing utimens.
    // 仅在成功设置文件修改时间后按采样代次吸收旧事件。
    co_await pi->updateForReply(res->value(),
                                d.config->time_granularity(),
                                absorb ? std::optional(absorbedUpTo) : std::nullopt);
    // 最终结果已按本地状态修正。
    replyUpdated = true;
  }

  // The kernel installs a SETATTR reply without checking attr_version, possibly after a commit that
  // this reply predates invalidated the cache, so it must expire at once.
  // 至少有一次实际修改时直接复用最后一份回复。
  if (res) {
    struct ::stat buf;
    // 截断等未准备展示时间的路径在这里补齐。
    if (!replyUpdated) {
      co_await pi->mergeLocalTimes(res->value(), d.config->time_granularity());
    }
    // 转换最后一次修改后的属性。
    fillLinuxStat(buf, res->value());
    // 属性修改回复指定零缓存期，要求后续查询重新校验。
    fuse_reply_attr(req, &buf, 0);
  } else {
    // 掩码未触发实际调用时仍需返回当前属性，并覆盖缓存期为零。
    co_await handleGetattr(req, linux_ino(ino), fi, std::nullopt, 0);
  }
}
#endif

// 读取链接保存的目标文本，不继续解析目标节点。
CoTask<void> AsyncFuse::handleReadlink(fuse_req_t req, fuse_ino_t fino) {
  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_readlink(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("readlink", getRequestContext(req).uid);

  auto userInfo = d.requestUserInfo(req);

  // 虚拟链接目标随虚拟属性返回。
  if (ino.isVirt()) {
    // 先找到负责此编号的服务节点。
    if (auto *node = virtNodeOf(ino)) {
      // 按用户身份读取包含目标串的属性。
      auto res = co_await node->getattr(ino, userInfo);  // the target rides in VirtAttrs
      // 读取失败透传服务节点错误。
      if (res.hasError()) {
        handle_error(req, res);
      // 仅链接类型可以把目标串作为读链接应答。
      } else if (res->isSymlink()) {
        fuse_reply_readlink(req, res->target.c_str());
      } else {
        // 已存在但类型错误时返回参数无效。
        fuse_reply_err(req, EINVAL);
      }
    } else {
      // an unassigned virtual id; never leak it to the meta service
      // 无对应虚拟节点时报告不存在。
      fuse_reply_err(req, ENOENT);
    }
    co_return;
  }
  fuse_file_info fi{};
  // 真实链接直接使用查找时保留的节点。
  auto ptr = co_await inodeOf(fi, ino);
  // 本地快照缺失时不额外访问元数据服务。
  if (!ptr) {
    XLOGF(ERR, "Inode {} not found", ino);
    fuse_reply_err(req, ENOENT);
    co_return;
  }
  // 持有快照副本直至返回目标串。
  auto inode = ptr->inode.load()->inode;
  // 核实缓存节点确实是链接后才访问链接变体。
  if (inode.isSymlink()) {
    fuse_reply_readlink(req, inode.asSymlink().target.c_str());
  } else {
    // 普通文件和目录不接受读链接请求。
    fuse_reply_err(req, EINVAL);
  }
}

#ifndef FUSE_READ_ONLY
// 按类型创建普通文件、命名管道或套接字，不使用设备号。
CoTask<void> AsyncFuse::handleMknod(fuse_req_t req,
                                    fuse_ino_t fparent,
                                    const std::string name,
                                    mode_t mode,
                                    dev_t rdev) {
  (void)rdev;

  auto userInfo = d.requestUserInfo(req);
  // 只读用户无权增加目录项。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  auto parent = real_ino(fparent);

  XLOGF(OP_LOG_LEVEL, "hf3fs_mknod(parent={}, name={}, mode={}, pid={})", parent, name, mode, fuse_req_ctx(req)->pid);
  record("mknod", getRequestContext(req).uid);

  // 3FS holds no device inodes, and FIFOs and sockets only with enable_special_files on a
  // default_permissions mount: the kernel opens them without asking the daemon, so only its
  // own permission check enforces their mode. mknod(2) reports a node type the filesystem
  // cannot hold as EPERM, and callers such as overlay whiteouts fall back on exactly that;
  // ENOSYS would claim the call itself is missing.
  // 默认按普通文件处理，特殊类型需明确识别。
  auto special = std::optional<meta::Special::Kind>();
  // 把命名管道模式映射为元数据特殊节点种类。
  if (S_ISFIFO(mode)) {
    special = meta::Special::Kind::Fifo;
  // 套接字使用独立的特殊类型标记。
  } else if (S_ISSOCK(mode)) {
    special = meta::Special::Kind::Socket;
  }
  // 非普通文件仅允许已识别、功能已开且由内核检查权限的类型。
  if (!S_ISREG(mode) && !(special && d.config->enable_special_files() && d.kernelChecksPermission)) {
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // 先判断父目录内容是否由虚拟节点管理。
  auto disp = co_await dirContentNodeOf(parent);
  // 禁止在接管目录或未分配虚拟编号下直接建节点。
  if (disp.node || disp.virtId) {  // no mknod under virtual or content-claimed dirs
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // 缓存快照以创建请求开始时刻为准。
  auto timestamp = SteadyClock::now();
  // 特殊文件不需要普通文件的数据布局或打开会话。
  if (special) {
    // 只把权限位和已识别的特殊种类交给元数据服务。
    auto res = co_await withRequestInfo(
        req,
        d.metaClient->mknod(userInfo, parent, Path(name), meta::Permission(mode & ALLPERMS), *special));
    // 创建失败不登记查找引用。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      struct fuse_entry_param e;
      // 特殊项沿用用户默认的两种缓存期限。
      init_entry(&e, d.userConfig.getConfig(userInfo).attr_timeout(), d.userConfig.getConfig(userInfo).entry_timeout());
      // 在内核可见前登记新节点的查找引用。
      co_await add_entry(*res, &e, timestamp);
      // 返回特殊节点的编号和属性。
      fuse_reply_entry(req, &e);
    }
    co_return;
  }

  // 普通文件按只读打开标志创建，此操作只返回目录项。
  auto res = co_await withRequestInfo(
      req,
      d.metaClient->createV2(userInfo, parent, name, meta::Permission(mode & ALLPERMS), O_RDONLY, UtcClock::now()));
  // 普通文件创建失败直接应答错误。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    // Without O_EXCL the reply may be an existing inode, installed by the kernel unchecked.
    struct fuse_entry_param e;
    // 新文件属性立即过期，名称映射仍可按配置缓存。
    init_entry(&e, 0, d.userConfig.getConfig(userInfo).entry_timeout());
    // 记录文件名匹配标记供后续可写打开使用。
    co_await add_named_entry(res->inode, &e, timestamp, name);
    // 此处不交付文件句柄，打开需走独立请求。
    fuse_reply_entry(req, &e);
  }
}

// 在真实父目录下创建单个子目录并登记查找引用。
CoTask<void> AsyncFuse::handleMkdir(fuse_req_t req, fuse_ino_t fparent, const std::string name, mode_t mode) {
  auto userInfo = d.requestUserInfo(req);
  // 只读用户在发起目录变更前被拒绝。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  auto parent = real_ino(fparent);

  XLOGF(OP_LOG_LEVEL, "hf3fs_mkdir(parent={}, name={}, mode={}, pid={})", parent, name, mode, fuse_req_ctx(req)->pid);
  record("mkdir", getRequestContext(req).uid);

  // 按父目录内容归属检查创建权限。
  auto disp = co_await dirContentNodeOf(parent);
  // 虚拟或已接管目录不支持此建目录路径。
  if (disp.node || disp.virtId) {  // no mkdir under virtual or content-claimed dirs
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // 用远端创建前的时间标记新目录快照。
  auto timestamp = SteadyClock::now();
  // 去掉类型位后提交目录名和权限，不递归创建父级。
  auto res =
      co_await withRequestInfo(req,
                               d.metaClient->mkdirs(userInfo, parent, name, meta::Permission(mode & ALLPERMS), false));
  // 失败只回复错误，不发布新目录。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    struct fuse_entry_param e;
    // 分别设置新目录属性与名称的缓存期限。
    init_entry(&e, d.userConfig.getConfig(userInfo).attr_timeout(), d.userConfig.getConfig(userInfo).entry_timeout());
    // 保存目录节点供后续打开、枚举和遗忘复用。
    co_await add_entry(res.value(), &e, timestamp);
    // 向内核交付本次新增的目录引用。
    fuse_reply_entry(req, &e);
  }
}
#endif

// 按父目录归属删除名称，虚拟控制操作先于真实文件只读限制分派。
CoTask<void> AsyncFuse::handleUnlink(fuse_req_t req, fuse_ino_t fparent, const std::string name) {
  auto userInfo = d.requestUserInfo(req);

  auto parent = real_ino(fparent);

  XLOGF(OP_LOG_LEVEL, "hf3fs_unlink(parent={}, name={}, pid={})", parent, name, fuse_req_ctx(req)->pid);
  record("unlink", getRequestContext(req).uid);

  // one dispatch for both layers, ahead of the readonly checks below: node
  // unlink semantics are the node's business (iovs unlink stays available on
  // readonly mounts as before; the blob node enforces readonly itself)
  // 查询父目录内容的实际管理者。
  auto disp = co_await dirContentNodeOf(parent);
  // 接管目录自行决定是否支持删除及如何校验用户。
  if (disp.node) {
    // 在请求上下文内执行节点定义的删除动作。
    auto res = co_await withRequestInfo(req, disp.node->unlink(parent, name, userInfo));
    // 节点拒绝后不会回退删除同名真实项。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 虚拟删除成功只需返回零错误号。
      fuse_reply_err(req, 0);
    }
    co_return;
  }
  // 不允许将未知虚拟编号传给真实删除接口。
  if (disp.virtId) {
    // an unassigned virtual id; never leak it to the meta service
    fuse_reply_err(req, EPERM);
    co_return;
  }

#ifdef FUSE_READ_ONLY
  // In read-only build, only iovs virtual directory unlink is allowed.
  // 只读构建在完成虚拟分派后拒绝普通删除。
  fuse_reply_err(req, EROFS);
  co_return;
#else
  // 可写构建仍需检查发起用户的只读策略。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  // 仅删除指定父目录中的名称，打开句柄由释放路径另行回收。
  auto res = co_await withRequestInfo(req, d.metaClient->unlink(userInfo, parent, name));
  // 真实删除失败保留服务端错误语义。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    // 成功后等待内核另行归还查找引用。
    fuse_reply_err(req, 0);
  }
#endif
}

#ifndef FUSE_READ_ONLY
// 请求元数据服务非递归地删除子目录。
CoTask<void> AsyncFuse::handleRmdir(fuse_req_t req, fuse_ino_t fparent, const std::string name) {
  auto userInfo = d.requestUserInfo(req);
  // 只读用户不能移除目录。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  auto parent = real_ino(fparent);

  XLOGF(OP_LOG_LEVEL, "hf3fs_rmdir(parent={}, name={}, pid={})", parent, name, fuse_req_ctx(req)->pid);
  record("rmdir", getRequestContext(req).uid);

  // 直接拒绝虚拟父目录，真实父目录仍走元数据判断。
  if (parent.isVirt()) {  // no rmdir under virtual dirs
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // Meta checks blob emptiness after resolving the inode. No child stat or
  // storage precheck here: ordinary rmdir keeps its single metadata request.
  // 关闭递归选项，非空目录由服务端拒绝。
  auto res = co_await withRequestInfo(req, d.metaClient->rmdir(userInfo, parent, name, false));
  // 删除未成功时向内核返回对应错误。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    // 删除成功只返回状态，不产生新引用。
    fuse_reply_err(req, 0);
  }
}
#endif

// 按父目录和目标串区分虚拟操作、移动约定与普通链接创建。
CoTask<void> AsyncFuse::handleSymlink(fuse_req_t req,
                                      const std::string link,
                                      fuse_ino_t fparent,
                                      const std::string name) {
  auto userInfo = d.requestUserInfo(req);

  auto parent = real_ino(fparent);
  // 将请求线程号转换为进程号，虚拟节点还会收到原线程身份。
  auto pid = proc_tgid(fuse_req_ctx(req)->pid);

  XLOGF(OP_LOG_LEVEL, "hf3fs_symlink(link={}, parent={}, name={}, pid={})", link, parent, name, pid);
  record("symlink", getRequestContext(req).uid);

  // 保存词法规范化的挂载路径及可选重挂载前缀。
  static const auto mountPoint = d.fuseMountpoint.lexically_normal();
  static const auto remountPref =
      d.fuseRemountPref ? std::make_optional(d.fuseRemountPref->lexically_normal()) : std::nullopt;

  struct fuse_entry_param e;
  // 链接的名称与属性均使用用户设置的链接缓存期。
  init_entry(&e,
             d.userConfig.getConfig(userInfo).symlink_timeout(),
             d.userConfig.getConfig(userInfo).symlink_timeout());

  // one dispatch for both layers, ahead of the readonly checks below: node
  // symlink semantics are the node's business (iovs/set-conf stay available
  // on readonly mounts as before; content-claimed dirs take no symlinks -
  // their nodes keep the default kNoPermission)
  // 先检查内容归属，使虚拟控制入口有机会解释目标串。
  auto disp = co_await dirContentNodeOf(parent);
  // 被接管的目录由服务节点决定链接语义。
  if (disp.node) {
    // 将原始用户、线程和进程身份与映射后的凭据分开传递。
    VirtCaller caller{.tgid = pid, .tid = fuse_req_ctx(req)->pid, .uid = fuse_req_ctx(req)->uid};
    // 等待虚拟节点处理目标文本和新名称。
    auto res = co_await withRequestInfo(req, disp.node->symlink(parent, link, name, userInfo, caller));
    // 节点返回错误后不能再尝试普通建链接。
    if (res.hasError()) {
      handle_error(req, res);
      co_return;
    }
    // 以节点返回的虚拟属性覆盖默认目录项。
    fillVirtEntry(&e, *res);
    // 先完成原请求，再调度可能涉及同名项的失效通知。
    fuse_reply_entry(req, &e);
    // 递归删除入口产生的临时名称不能长期留在内核缓存。
    if (disp.node->isRmRf()) {
      // one-shot command entry: tell the kernel to drop the dentry it just
      // created, asynchronously so it can't race the reply above
      // 按值捕获父目录和名称，通知任务可晚于当前协程执行。
      d.notifier.add([parent, name = std::string(name)]() { notify_inval_entry(parent, name); });
    }
    co_return;
  }
  // 无节点接管的虚拟目录禁止回退到真实创建。
  if (disp.virtId) {
    // an unassigned virtual id; never leak it to the meta service
    fuse_reply_err(req, EPERM);
    co_return;
  }

#ifdef FUSE_READ_ONLY
  // In read-only build, only virtual directory operations (iovs, set-conf)
  // are allowed through symlink. Real symlink/mv/rm operations are blocked.
  // 只读构建在虚拟入口之外拒绝建链接。
  fuse_reply_err(req, EROFS);
  co_return;
#else
  // 普通路径还要执行按用户设置的只读检查。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  // 约定此前缀把链接目标解释为待移动的源路径。
  static const std::string mvPref = "mv:";
  // 仅在目标串开头匹配时进入移动分支。
  if (!strncmp(link.c_str(), mvPref.c_str(), mvPref.size())) {
    // 跳过命令前缀，保留实际源路径文本。
    auto rlink = link.c_str() + mvPref.size();
    // 解析出源父目录节点和源名称，供后续重命名使用。
    auto res = co_await withRequestInfo(req, extractServerDirPath(rlink, userInfo));
    // 源路径无法解析时没有移动副作用。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 在内层协程中借用解析结果，外层等待它完成。
      auto res2 = co_await withRequestInfo(req, [this, &userInfo, &res, parent, name]() -> CoTryTask<Inode> {
        // 以新链接位置为目标执行真实的元数据重命名。
        co_return co_await d.metaClient->rename(userInfo, res->inode.id, res->name, parent, name);
      }());

      // 移动失败时不构造临时链接应答。
      if (res2.hasError()) {
        handle_error(req, res2);
      } else {
        // 成功后用源目录编号衍生临时虚拟编号。
        auto viid = InodeId::rmRfTemporary(res->inode.id);
        // 临时链接只用于满足当前建链接请求的返回格式。
        fillVirtEntry(&e, makeVirtSymlink(viid, rlink, 0777));

        // 把唯一应答责任交给通知任务，按值保存名称和目录项。
        d.notifier.add([res, viid, parent, name = std::string(name), req, e]() {
          // 跨目录时可在应答目标请求前失效源名称。
          if (res->inode.id != parent) {
            notify_inval_entry(res->inode.id, res->name);
            // 源目录失效后再交付临时目标项。
            fuse_reply_entry(req, &e);
          } else {
            // 同目录时先回复，避免通知与当前目录操作互相等待。
            fuse_reply_entry(req, &e);
            // 应答后才撤销同目录中的旧名称。
            notify_inval_entry(res->inode.id, res->name);
          }
          // 两种顺序最终都失效临时目标名称和节点。
          notify_inval_entry(parent, name);
          notify_inval_inode(viid);
        });
      }
    }

    // 移动分支已应答或已移交应答责任，不再创建链接。
    co_return;
  }

  // 普通链接快照以请求起点计时。
  auto timestamp = SteadyClock::now();
  // 直接保存目标文本，不要求目标已经存在。
  auto res = co_await withRequestInfo(req, d.metaClient->symlink(userInfo, parent, name, link));
  // 创建失败时不登记新引用。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    // 为新链接登记查找引用并填充属性。
    co_await add_entry(res.value(), &e, timestamp);
    // 返回使用链接专用缓存期限的目录项。
    fuse_reply_entry(req, &e);
  }
#endif
}

#ifndef FUSE_READ_ONLY
// 校验重命名标志和源、目标目录归属，再选择实际移动方式。
CoTask<void> AsyncFuse::handleRename(fuse_req_t req,
                                     fuse_ino_t fparent,
                                     const std::string name,
                                     fuse_ino_t fnewparent,
                                     const std::string newname,
                                     unsigned int flags) {
  auto userInfo = d.requestUserInfo(req);
  // 用户只读时禁止改变命名空间。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  // 源和目标父目录分别转换，允许跨目录移动。
  auto parent = real_ino(fparent);
  auto newparent = real_ino(fnewparent);

  XLOGF(OP_LOG_LEVEL,
        "hf3fs_rename(parent={}, name={}, newparent={}, newname={}, flags={}, pid={})",
        parent,
        name,
        newparent,
        newname,
        flags,
        fuse_req_ctx(req)->pid);
  record("rename", getRequestContext(req).uid);

  // ENOSYS makes Linux permanently disable FUSE_RENAME2 on this connection.
  // Reject only this request, so unsupported flags and hot configuration changes
  // do not disable subsequent supported operations.
  // 仅允许无标志、交换或禁止覆盖，非零值还需开启扩展接口。
  if ((flags != 0 && flags != RENAME_EXCHANGE && flags != RENAME_NOREPLACE) ||
      (flags != 0 && !d.config->enable_renameat2())) {
    fuse_reply_err(req, EINVAL);
    co_return;
  }

  // 首先判定源目录是否允许移出。
  auto src = co_await dirContentNodeOf(parent);
  // 接管目录禁止移出，带扩展标志时报告参数无效。
  if (src.node || src.virtId) {  // no renaming out of virtual or content-claimed dirs
    fuse_reply_err(req, flags ? EINVAL : EPERM);
    co_return;
  }

  // 目标目录可单独定义移入语义。
  auto dst = co_await dirContentNodeOf(newparent);
  // 交给目标服务节点时不直接调用普通重命名。
  if (dst.node) {
    // Virtual command nodes cannot implement atomic exchange/no-replace.
    // In particular, never interpret a flagged rename as recursive removal.
    // 自定义移入接口不支持交换或禁止覆盖标志。
    if (flags != 0) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // rename-into semantics are the node's business (rm-rf's command entry;
    // content-claimed dirs keep the default kNoPermission)
    // 传入真实源位置和目标名称，让节点执行移入。
    auto res = co_await withRequestInfo(req, dst.node->renameInto(parent, name, newname, userInfo));
    // 自定义移动失败不能再尝试普通移动。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 先回复成功，使后续同名失效通知脱离当前操作。
      fuse_reply_err(req, 0);  // ENOENT);
      // 递归删除目标不应留下可缓存的临时名称。
      if (dst.node->isRmRf()) {
        // the entry the kernel thinks was just renamed in is not real; after
        // the reply its d_move leaves the dentry (newparent, newname), so
        // that's the name to drop
        // 通知任务持有目标名称副本，异步失效目标目录项。
        d.notifier.add([newparent, newname = std::string(newname)]() { notify_inval_entry(newparent, newname); });
      }
    }
    co_return;
  }
  // 无人接管的虚拟目标不能作为真实重命名目的地。
  if (dst.virtId) {
    // an unassigned virtual id; never leak it to the meta service
    fuse_reply_err(req, flags ? EINVAL : EPERM);
    co_return;
  }

  // 将双方目录、名称和标志交给元数据服务，关闭移入回收站选项。
  auto res = co_await withRequestInfo(
      req,
      d.metaClient->rename(userInfo, parent, name, newparent, newname, false /* moveToTrash */, flags));
  // 失败时保留旧名称对应的本地策略。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    // The renamed inode now carries newname. With RENAME_EXCHANGE the other inode keeps
    // its previous selection until its next lookup.
    // 成功移动普通文件后按新名称重新判断免会话资格。
    if (res->isFile() && d.config->sessionless_write().enable()) {
      // 只更新仍驻留的节点，不为重命名额外增加引用。
      if (auto renamed = co_await inodeOf(res->id)) {
        // 新后缀不匹配时也要清除旧标记，影响下次可写打开。
        renamed->sessionlessName.store(isSessionlessName(newname), std::memory_order_relaxed);
      }
    }
    // 重命名只向内核回报操作状态。
    fuse_reply_err(req, 0);
  }
}

// 在真实目录中为已有节点增加另一个名称。
CoTask<void> AsyncFuse::handleLink(fuse_req_t req, fuse_ino_t fino, fuse_ino_t fnewparent, const std::string newname) {
  auto userInfo = d.requestUserInfo(req);
  // 只读用户不能增加硬链接。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  // 源参数是节点编号，目标参数是父目录编号。
  auto ino = real_ino(fino);
  auto newparent = real_ino(fnewparent);

  XLOGF(OP_LOG_LEVEL,
        "hf3fs_link(ino={}, newparent={}, newname={}, pid={})",
        ino,
        newparent,
        newname,
        fuse_req_ctx(req)->pid);
  record("link", getRequestContext(req).uid);

  // 虚拟节点不能作为硬链接源，需进一步区分目录错误。
  if (ino.isVirt()) {
    // hardlinking a virtual dir reports EISDIR like a real dir; anything
    // else virtual (iov/conf symlinks) is simply not linkable
    bool isDir = false;
    // 能找到服务节点时才尝试判定源类型。
    if (auto *node = virtNodeOf(ino)) {
      // 获取虚拟属性仅用于选择拒绝原因。
      auto res = co_await node->getattr(ino, userInfo);
      // 仅属性查询成功且确为目录时返回目录专用错误。
      isDir = !res.hasError() && res->isDirectory();
    }
    // 其余虚拟源统一拒绝。
    fuse_reply_err(req, isDir ? EISDIR : EPERM);
    co_return;
  }

  // 按目标目录内容的实际管理者检查可用性。
  auto dst = co_await dirContentNodeOf(newparent);
  // 虚拟及被接管目录均不接收普通硬链接。
  if (dst.node || dst.virtId) {  // no linking into virtual or content-claimed dirs
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // 保存新增名称的快照采样时刻。
  auto timestamp = SteadyClock::now();
  // 按已有节点编号创建目标名称，不再按源路径查找。
  auto res =
      co_await withRequestInfo(req,
                               d.metaClient->hardLink(userInfo, ino, std::nullopt, newparent, Path(newname), false));
  // 服务端拒绝时不调整本地查找计数。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    // An existing inode, installed by the kernel without checking attr_version.
    struct fuse_entry_param e;
    // 链接数已经改变，回复不缓存属性但可缓存名称。
    init_entry(&e, 0, d.userConfig.getConfig(userInfo).entry_timeout());
    // 给同一节点增加查找引用，并按新名称刷新后缀标记。
    co_await add_named_entry(res.value(), &e, timestamp, newname);
    // 交付新增名称对应的目录项。
    fuse_reply_entry(req, &e);
  }
}
#endif

// 在低层回调线程尝试完成无需远端操作的只读打开。
bool AsyncFuse::tryHandleOpen(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info &fi) {
  const auto ino = real_ino(fino);
  // 虚拟项、已有句柄或可能改变文件的标志都转交协程。
  if (ino.isVirt() || fi.fh || (fi.flags & (O_ACCMODE | O_CREAT | O_EXCL | O_TRUNC | O_APPEND))) {
    return false;
  }
  std::shared_ptr<RcInode> inode;
  {
    // 只尝试获取共享表锁，不能阻塞分派线程。
    std::shared_lock lock(d.inodesMutex, std::try_to_lock);
    // 表锁繁忙时让上层排队等待。
    if (!lock.owns_lock()) return false;
    auto it = d.inodes.find(ino);
    // 未命中也交由完整打开路径判断错误。
    if (it == d.inodes.end() || !it->second) return false;
    // 解锁前复制节点引用，使句柄构造不依赖表项继续驻留。
    inode = it->second;
  }

  XLOGF(OP_LOG_LEVEL, "hf3fs_open(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("open", getRequestContext(req).uid);
  // 只读路径不传写租约，仍登记读会话和用户打开状态。
  prepareFileOpen(d.requestUserInfo(req), std::move(inode), fi);
  // 应答发送失败时内核不会再为新句柄调用释放。
  if (fuse_reply_open(req, &fi) < 0) {
    // 立即销毁句柄并归还其中的登记凭据。
    delete reinterpret_cast<FileHandle *>(fi.fh);
  }
  // 即使应答失败也已消费请求，禁止上层再次投递。
  return true;
}

// 对需要等待通知的虚拟文件查询就绪事件，并按需注册唤醒回调。
CoTask<void> AsyncFuse::handlePoll(fuse_req_t req,
                                   fuse_ino_t fino,
                                   std::optional<struct fuse_file_info> fi,
                                   std::shared_ptr<fuse_pollhandle> ph) {
  auto ino = real_ino(fino);
  // 可直接给出默认事件的节点不再安装订阅。
  if (replyDefaultPoll(req, ino)) co_return;
  XLOGF(OP_LOG_LEVEL, "hf3fs_poll(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  // 同时定位服务节点与本次打开保存的私有状态。
  auto *node = virtNodeOf(ino);
  auto *fh = fi && fi->fh ? reinterpret_cast<FileHandle *>(fi->fh) : nullptr;
  // 无有效虚拟打开状态时无法建立等待关系。
  if (!node || !fh || !fh->virt) {
    fuse_reply_err(req, EBADF);
    co_return;
  }
  // 空回调表示只查询当前事件。
  std::function<int()> notify;
  // 内核提供等待句柄时才需要后续唤醒。
  if (ph) {
    // 缺少挂载轮询会话时无法安全发出异步通知。
    if (!d.pollSession) {
      fuse_reply_err(req, EIO);
      co_return;
    }
    // 将等待句柄移入订阅，最后一个持有者释放时执行上游销毁函数。
    notify = d.pollSession->subscribe([ph = std::move(ph)] {
      // 就绪变化后通知内核重新查询，不复用原请求指针。
      auto result = fuse_lowlevel_notify_poll(ph.get());
      // 通知失败只限频记录，不能再次回复先前的轮询请求。
      if (result < 0) XLOGF_EVERY_MS(ERR, 1000, "failed to notify IOR poll waiter: {}", result);
      // 将底层通知结果返回给订阅方。
      return result;
    });
  }
  // 把可选通知函数移交节点，同时取得当前事件掩码。
  auto res = co_await node->poll(*fh->virt, std::move(notify));
  // 查询错误由当前协程应答。
  if (res.hasError())
    handle_error(req, res);
  else
    // 当前就绪事件独立于将来的唤醒通知。
    fuse_reply_poll(req, *res);
}

// 处理需要协程等待的打开，包括虚拟状态、写租约和打开时截断。
CoTask<void> AsyncFuse::handleOpen(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi) {
  auto userInfo = d.requestUserInfo(req);
  auto ino = real_ino(fino);

  // 具有写入、创建、独占、截断或追加意图时检查只读限制。
  if ((fi->flags & O_WRONLY) || (fi->flags & O_RDWR) || (fi->flags & O_CREAT) || (fi->flags & O_EXCL) ||
      (fi->flags & O_TRUNC) || (fi->flags & O_APPEND)) {
    // 元数据控制节点例外，其余只读用户收到只读文件系统错误。
    if (ino != InodeId::metaJson() && d.userConfig.readonly(userInfo)) {
      fuse_reply_err(req, EROFS);
      co_return;
    }
  }

  XLOGF(OP_LOG_LEVEL, "hf3fs_open(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("open", getRequestContext(req).uid);

  // virtual files route to the serving node's open hook; the node
  // decides the fi flags, the handler just carries them and the handle
  // 虚拟文件只建立对应节点定义的打开状态。
  if (ino.isVirt()) {
    auto *node = virtNodeOf(ino);
    // 未分配虚拟编号没有可打开对象。
    if (!node) {
      fuse_reply_err(req, ENOENT);
      co_return;
    }
    // 交给服务节点检查打开标志并创建私有句柄。
    auto res = co_await withRequestInfo(req, node->open(ino, fi->flags, userInfo));
    // 打开失败时尚未向内核交付句柄。
    if (res.hasError()) {
      handle_error(req, res);
      co_return;
    }
    // 接管节点返回的独占对象。
    auto handle = std::move(*res);
    // 按节点选择直接读写、缓存保留及并行写策略。
    fi->direct_io = handle->directIo;
    fi->keep_cache = handle->keepCache;
    fi->parallel_direct_writes = handle->parallelDirectWrites;
    // 虚拟句柄只持私有状态，不绑定真实节点或写租约。
    fi->fh = (uintptr_t)(new FileHandle{nullptr, (bool)(fi->flags & O_DIRECT), nullptr, std::move(handle)});
    // 交付失败时必须自行执行原本由释放请求触发的清理。
    if (fuse_reply_open(req, &fi.value()) < 0) {
      // No kernel RELEASE follows an undelivered open reply.
      auto *fh = (FileHandle *)fi->fh;
      // 先让节点撤销打开副作用，再释放承载对象。
      co_await node->release(ino, *fh->virt);
      delete fh;
    }
    co_return;
  }

  // 真实文件依赖查找时登记的本地节点。
  auto ptr = co_await inodeOf(*fi, ino);

  // 缺少节点时无法建立共享写状态，返回不存在。
  if (!ptr) {
    XLOGF(ERR, "hf3fs_open(ino={}): inode not found in list.", ino);
    fuse_reply_err(req, ENOENT);
    co_return;
  }

  // 只读打开不取写租约，免会话写仍由 openV2 签发独立租约供关闭时识别。
  std::unique_ptr<meta::client::WriteLease> lease;
  // 只有写入或读写访问模式才调用远端打开。
  if ((fi->flags & O_ACCMODE) == O_WRONLY || (fi->flags & O_ACCMODE) == O_RDWR) {
    // 打开只带节点号，后缀判断沿用该节点最近登记的名称，硬链接间共用此标记。
    auto res = co_await withRequestInfo(req, d.metaClient->openV2(userInfo, ino, fi->flags, sessionlessWrite(*ptr)));
    // 远端打开失败不再尝试截断。
    if (res.hasError()) {
      handle_error(req, res);
      co_return;
    }
    // 暂时持有租约，待截断成功后才交给新句柄。
    lease = std::move(res->lease);
    // 以打开结果为准决定是否还需清空文件。
    if (res->needTruncate) {
      // 复用打开快照及令牌，在独占门锁下截断到零。
      auto truncated = co_await withRequestInfo(req, truncate(userInfo, ptr, 0, &*res));
      // 截断失败时打开尚未交付，必须主动关闭。
      if (truncated.hasError()) {
        // 先交回租约，向内核仍报告原始截断错误。
        co_await closeUngated(userInfo, *ptr, std::move(lease));
        handle_error(req, truncated);
        co_return;
      }
    }
  }

  // 将成功打开取得的资源移入句柄。
  prepareFileOpen(userInfo, ptr, *fi, std::move(lease));
  // 应答失败后内核不会负责释放这个句柄。
  if (fuse_reply_open(req, &fi.value()) < 0) {
    auto *fh = (FileHandle *)fi->fh;
    // 若已取得写租约，先完成关闭尝试再销毁句柄。
    if (fh->writeLease) co_await closeUngated(userInfo, *ptr, std::move(fh->writeLease));
    // 释放节点引用、用户登记和读会话凭据。
    delete fh;
  }
}

// 按文件偏移读数据，区分虚拟节点、页缓存读与直接读的返回边界。
CoTask<void> AsyncFuse::handleRead(fuse_req_t req,
                                   fuse_ino_t fino,
                                   size_t size,
                                   off_t off,
                                   std::optional<struct fuse_file_info> fi) {
  auto ino = real_ino(fino);
  static auto mountName = d.fuseRemountPref.value_or(d.fuseMountpoint).native();
  static monitor::CountRecorder zerofillBytes("fuse.read.hole_zerofill_bytes",
                                              monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::LatencyRecorder readLatency("fuse.read.latency",
                                              monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::DistributionRecorder readDist("fuse.read.size",
                                                monitor::TagSet{{monitor::TagKey::kMountName, mountName}});

  auto uids = std::to_string(getRequestContext(req).uid);
  auto start = SteadyClock::now();

  XLOGF(OP_LOG_LEVEL, "hf3fs_read(ino={}, size={}, off={}, pid={})", ino, size, off, fuse_req_ctx(req)->pid);
  record("read", getRequestContext(req).uid);

  // virtual files: route to the serving node's read hook through the open
  // handle. the data lands straight in a leased registered buffer, replied
  // and returned
  // 虚拟文件由打开时选定的节点解释偏移和长度。
  if (ino.isVirt()) {
    // 从可选打开信息恢复虚拟句柄。
    auto *fh = fi && fi->fh ? (FileHandle *)fi->fh : nullptr;
    auto *node = virtNodeOf(ino);
    // 缺少服务节点或私有状态时按无效句柄拒绝。
    if (!node || !fh || !fh->virt) {
      fuse_reply_err(req, EBADF);
      co_return;
    }
    // 从挂载缓冲池借出可供节点执行远端传输的内存。
    auto rdmabuf = co_await d.bufPool->allocate();
    // 无可用缓冲时回复内存不足，不调用节点。
    if (!rdmabuf) {
      XLOGF(CRITICAL, "Failed to allocate RDMA buffer");
      handle_error(req, Result<Void>(makeError(StatusCode::kNotEnoughMemory)));
      co_return;
    }
    // 用注册内存句柄保持数据区有效直到回复结束。
    auto memh = IOBuffer(rdmabuf);
    // 同时交付目标地址和注册信息，等待节点给出实际字节数。
    auto res = co_await withRequestInfo(req, node->read(*fh->virt, off, (uint8_t *)memh.data(), size, &memh));
    // 虚拟读失败时不能把缓冲内容作为成功结果返回。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 仅回复节点确认的有效前缀。
      fuse_reply_buf(req, (char *)memh.data(), *res);
    }
    co_return;
  }

  // 普通读按当前用户选择块上限和空洞策略。
  auto userInfo = d.requestUserInfo(req);
  readDist.addSample(size, monitor::TagSet{{monitor::TagKey::kUid, uids}});

  // 使用打开句柄关联的节点，读取与写入共用缓冲状态。
  auto pi = co_await inodeOf(*fi, ino);

  // 默认无需为了读取而获取写入门锁。
  bool needsFlush = false;
  // 只在启用写缓冲时探测尚未下发的数据。
  if (d.config->io_bufs().write_buf_size()) {
    // 首次只持缓冲锁做快照，随后释放它再按规定顺序取锁。
    auto lock = co_await pi->wbMtx.co_scoped_lock();
    needsFlush = pi->writeBuf && pi->writeBuf->len;
  }
  // 首次检查发现待写数据才进入刷写路径，门锁和缓冲锁都不会持有到后面的存储读。
  if (needsFlush) {
    // 只读身份不能替其他写入者下发缓冲。
    if (d.userConfig.readonly(userInfo)) {
      fuse_reply_err(req, EROFS);
      co_return;
    }
    // Flushing writes needs the gate; storage reads do not. Recheck the buffer
    // after acquiring locks in gate -> buffer order, since another task may flush it.
    // 先持共享门锁排除截断，再重新取得缓冲锁。
    auto ioLock = co_await pi->ioGate.mutex.co_scoped_lock_shared();
    auto lock = co_await pi->wbMtx.co_scoped_lock();
    auto wb = pi->writeBuf;
    // 等待锁期间缓冲可能已由其他请求刷空，必须复查。
    if (wb && wb->len) {
      XLOGF(DBG, "flushing for read");
      // 读前刷出全段，失败已回复时不能继续读旧数据。
      if (!co_await flushWriteBuffer(req, pi, *wb, wb->off + wb->len)) {
        co_return;
      }
    }
  }

  // 允许慢路径先归还缓冲，拿到门锁后重新分配。
  std::optional<IOBuffer> memh;
  // Replies the error and returns false if no buffer could be allocated.
  // 封装首次读取和截断重试共用的缓冲申请。
  auto allocateBuffer = [&]() -> CoTask<bool> {
    // 等待挂载池提供注册内存。
    auto rdmabuf = co_await d.bufPool->allocate();
    // 分配失败由本层回复，外层只需停止。
    if (!rdmabuf) {
      XLOGF(CRITICAL, "Failed to allocate RDMA buffer");
      handle_error(req, Result<Void>(makeError(StatusCode::kNotEnoughMemory)));
      co_return false;
    }
    // 保存缓冲所有权，跨越后续存储调用。
    memh.emplace(rdmabuf);
    // 按挂载策略预清零本次请求范围。
    if (d.memsetBeforeRead) {
      memset(memh->data(), 0, size);
    }
    co_return true;
  };
  // 首次缓冲未取得时不构建读请求。
  if (!co_await allocateBuffer()) co_return;

  auto &config = d.userConfig.getConfig(userInfo);
  if (config.dryrun_bench_mode()) {
    fuse_reply_buf(req, (char *)memh->data(), size);
    co_return;
  }

  // 单个文件区间占一个结果槽，后续重读仍复用该槽。
  std::vector<ssize_t> res(1);
  // Read [off, off + size) from storage into memh, holes inside the data zero-filled, following layout changes.
  // Replies the error and returns false if the read cannot be issued; storage errors are left in res.
  // 对同一区间执行块读，仅在缺块且布局已经变化时重建请求。
  auto readStorage = [&]() -> CoTask<bool> {
    // 每轮都从节点最新快照重新计算块映射。
    while (true) {
      // 本轮单独记录是否遇到缺块，不能沿用上轮的标记。
      std::vector<bool> hasChunkNotFound(1);
      // 持有快照使布局引用在远端调用挂起期间保持有效。
      auto inodeT = pi->inode.load();
      auto &inode = inodeT->inode;
      // 用同一快照的更新时间判断布局是否过旧。
      auto inodeTime = inodeT->inodeUpdateTime;
      // 按用户传输上限拆分，缺块标记用于区分迁移和普通短读。
      PioV ioExec(*d.storageClient, config.chunk_size_limit(), res, &hasChunkNotFound);
      // 每轮重新累计实际读取量。
      res[0] = 0;
      // 把文件区间映射到块和缓冲偏移，此时尚未发出读请求。
      auto retAdd = ioExec.addRead(0, inode, off, size, memh->data(), *memh);
      // 规划失败时没有可用的块结果。
      if (retAdd.hasError()) {
        handle_error(req, retAdd);
        co_return false;
      }

      // 等待 StorageClientImpl 按目标组织批读并重试，期间注册缓冲不能归还。
      auto retExec = co_await withRequestInfo(req, ioExec.executeRead(userInfo, d.config->storage_io().read()));
      // 整批失败直接应答，不执行空洞补零。
      if (retExec.hasError()) {
        handle_error(req, retExec);
        co_return false;
      }

      // 按逻辑顺序汇总块结果，允许区间内部出现空洞。
      ioExec.finishIo(true);

      // 是否重新验证旧布局由迁移超时配置决定。
      auto layoutTimeout = d.config->migration_layout_timeout();
      // 只有缺块且快照超过已配置期限时才额外查询元数据。
      if (hasChunkNotFound[0] && layoutTimeout && SteadyClock::now() - inodeTime > *layoutTimeout) {
        // 以此次查询开始时间标记新布局。
        auto timestamp = SteadyClock::now();
        // 按节点编号重取布局，核实缺块是否来自迁移。
        auto rr = co_await withRequestInfo(req, d.metaClient->stat(userInfo, inode.id, std::nullopt, false));
        // 刷新失败由此处应答并终止读取。
        if (rr.hasError()) {
          handle_error(req, rr, true);
          co_return false;
        } else {
          // 先尝试发布新快照，下一轮会重新加载当前布局。
          pi->storeInodeSnapshot(rr.value(), timestamp);
          // 布局未变则沿用原读结果，变化时回到循环重新拆块。
          if (rr.value().asFile().layout == inode.asFile().layout) {
            co_return true;
          }
        }
      } else {
        // 无需刷新时把结果槽交给后续错误与补零判断。
        co_return true;
      }
    }
  };
  // 将实际读到的前缀调整到允许返回的文件末端。
  auto zeroFill = [&](uint64_t end) {
    // 把结果字节数换算成文件中的排他末端。
    auto dataEnd = (uint64_t)off + (uint64_t)res[0];
    // 仅在读取前缀短于允许末端时清零缺失后缀。
    if (dataEnd < end) {
      // 从有效数据之后开始补零，保留已经读到的内容。
      memset((char *)memh->data() + res[0], 0, end - dataEnd);
      zerofillBytes.addSample(end - dataEnd, monitor::TagSet{{monitor::TagKey::kUid, uids}});
    }
    // 即使无需补零也按指定末端裁剪返回长度。
    res[0] = end - off;
  };

  // A short read cannot tell EOF from a hole: missing chunks, or unwritten tails of chunks.
  // FUSE_READ carries the file's current flags, which F_SETFL may change after open.
  // 查看打开时记录的内核直接读写模式。
  auto *fh = (FileHandle *)fi->fh;
  // 显式直接读、缺少句柄或内核绕过页缓存时自行约束文件末端。
  auto direct = (fi->flags & O_DIRECT) || !fh || fh->fopenDirectIo;
  // 关闭末尾补零时直接采用汇总长度，finishIo 仍会填补后续有数据的内部空洞。
  if (!config.read_hole_zerofill()) {
    // 若读协程已发送错误应答则立即退出。
    if (!co_await readStorage()) co_return;
  // 页缓存读由内核负责按文件大小裁剪。
  } else if (!direct) {
    // A page cache fill: reply all of it, holes and tail zeroed. The kernel never shows the user bytes beyond its
    // i_size, while a short reply would shrink i_size (spurious EOF and SIGBUS) even below a hole.
    // 先完成存储读，再处理请求范围内的空洞。
    if (!co_await readStorage()) co_return;
    // 负结果表示块读错误，不能用零覆盖。
    if (res[0] >= 0) {
      // 页缓存路径可补足到整个请求的末端。
      zeroFill(off + size);
    }
  } else {
    // A direct read is replied up to the length sampled before storage (DirectReadState). Holes below it read as
    // zeros, while data beyond it is only replied when no local write may have put it there.
    // 直接读首轮不取门锁，若发现截断正在进行或跨过读操作，再持共享门锁读取。
    for (auto slow = false;; slow = true) {
      // Overlapped this mount's truncate: read again with the truncate kept out.
      InodeIoGate::WriteLock ioLock;
      // 慢路径需要重新安排门锁和缓冲的获取顺序。
      if (slow) {
        // Writes allocate their buffers holding the gate, so a buffer must not be held while waiting for it.
        // 等锁前归还缓冲，避免阻塞持门锁且需要缓冲的写入。
        memh.reset();
        // 共享门锁阻止截断改变存储范围和补零边界。
        ioLock = co_await pi->ioGate.mutex.co_scoped_lock_shared();
        // 锁内重取缓冲，申请失败已回复。
        if (!co_await allocateBuffer()) co_return;
      }
      // 读取前采集截断序号、在途写计数与可补零上界。
      auto before = pi->directRead.sample();
      // 奇数序号表示截断正在进行，直接切换到慢路径。
      if (!slow && (before.truncateSeq & 1)) {
        continue;
      }
      // 从存储读取该次采样对应的区间。
      if (!co_await readStorage()) co_return;
      // 读后再取启动计数，识别读取期间是否有本地写开始。
      auto startedAfter = pi->directRead.writesStarted.load(std::memory_order_acquire);
      // 无锁读取期间截断序号变化时丢弃这一轮结果。
      if (!slow && pi->directRead.truncateSeq.load(std::memory_order_acquire) != before.truncateSeq) {
        continue;
      }
      // 块读成功才可计算直接读的安全返回长度。
      if (res[0] >= 0) {
        // 并发写时限制在采样边界内，写入静止时也承认实际读到的更远末端。
        zeroFill(directReadEnd(off, size, off + res[0], before, startedAfter));
      }
      // 结果已稳定或已取得块错误，结束重读循环。
      break;
    }
  }

  readLatency.addSample(SteadyClock::now() - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});

  // 汇总槽仍可能携带单块失败的负状态码。
  if (res[0] < 0) {
    XLOGF(ERR, "  hf3fs_read error, ino {}, size {}, off {}, err {}", ino, size, off, res[0]);
    // 恢复内部错误码后映射到内核错误号。
    fuse_reply_err(req, StatusCode::toErrno(-res[0]));
  } else {
    // 只有实际返回正字节数时才记录读访问。
    if (res[0] > 0) {
      // 满足采样条件并取得报告资格的读才尝试上报访问时间。
      if (auto claim = pi->recordReadAndTryReportAtime(res[0], *d.config, UtcClock::now())) {
        // 入队失败就归还本次报告资格，让后续读有机会重试。
        if (!d.metaClient->reportAtime(ino)) pi->readAtime.cancelReport(*claim);
      }
    }
    XLOGF(OP_LOG_LEVEL, "  read bytes, {}", res[0]);
    // 发送最终有效前缀，返回后本地缓冲才可归还。
    fuse_reply_buf(req, (char *)memh->data(), res[0]);
  }
}

// A registered buffer holding the payload at its start: a large payload's own, else a shared pool buffer it is copied
// into.
// 为需要注册内存的写入准备可跨越异步传输的缓冲句柄。
static CoTask<Result<IOBuffer>> registeredPayload(const WritePayload &payload) {
  // 上游已把载荷复制到注册池时可直接共享其内存。
  if (const auto *registered = payload.registered()) {
    co_return IOBuffer(*registered);
  }
  // 堆上载荷另从挂载缓冲池申请注册区。
  auto rdmabuf = co_await d.bufPool->allocate();
  // 申请失败返回内部错误，由具体写入口应答。
  if (!rdmabuf) {
    co_return makeError(StatusCode::kNotEnoughMemory, "cannot allocate a registered buffer for the write payload");
  }
  // 先用句柄持有注册区，再复制有效字节。
  IOBuffer memh(rdmabuf);
  // 只复制本次请求长度，不传输缓冲剩余空间。
  memcpy(memh.data(), payload.data(), payload.size());
  // 把注册区的使用权交给等待写完成的调用者。
  co_return memh;
}

// 消费上游移入的写载荷，按打开方式直接下发或并入节点写缓冲。
CoTask<void> AsyncFuse::handleWrite(fuse_req_t req,
                                    fuse_ino_t fino,
                                    WritePayload buffer,
                                    off_t off,
                                    std::optional<struct fuse_file_info> fi) {
  // 载荷由协程帧持有，低层回调返回后这些字节仍然有效。
  const char *buf = buffer.data();
  // 使用实际载荷长度计算应答和缓冲复制范围。
  size_t size = buffer.size();
  static auto mountName = d.fuseRemountPref.value_or(d.fuseMountpoint).native();
  static monitor::LatencyRecorder writeLatency("fuse.write.latency",
                                               monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  static monitor::DistributionRecorder writeDist("fuse.write.size",
                                                 monitor::TagSet{{monitor::TagKey::kMountName, mountName}});

  auto uid = getRequestContext(req).uid;
  auto uids = std::to_string(uid);

  auto start = SteadyClock::now();

  // 获取本次写入的用户身份，后续后台刷写也可能沿用它。
  auto userInfo = d.requestUserInfo(req);
  auto ino = real_ino(fino);
  // 元数据控制节点有独立语义，其余写请求受用户只读策略限制。
  if (ino != InodeId::metaJson() && d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }
  if (ino != InodeId::metaJson() && d.userConfig.getConfig(userInfo).dryrun_bench_mode()) {
    fuse_reply_write(req, size);
    co_return;
  }

  writeDist.addSample(size, monitor::TagSet{{monitor::TagKey::kUid, uids}});

  XLOGF(OP_LOG_LEVEL,
        "hf3fs_write(ino={}, buf={}, size={}, off={}, pid={})",
        ino,
        (uintptr_t)buf,
        size,
        off,
        fuse_req_ctx(req)->pid);
  record("write", getRequestContext(req).uid);

  // virtual files: copy the kernel's data into a leased registered buffer and
  // hand it to the serving node's write hook, along with the request's
  // lock_owner (the provenance the blob commit protocol keys on)
  // 虚拟写交给服务节点，不使用普通文件写缓冲。
  if (ino.isVirt()) {
    // 取出打开期间创建的私有句柄。
    auto *fh = fi && fi->fh ? (FileHandle *)fi->fh : nullptr;
    auto *node = virtNodeOf(ino);
    // 服务节点或虚拟状态缺失时返回句柄无效。
    if (!node || !fh || !fh->virt) {
      fuse_reply_err(req, EBADF);
      co_return;
    }
    // 将两种载荷来源统一成节点可以直接传输的注册内存。
    auto memh = co_await registeredPayload(buffer);
    // 内存准备失败时尚未调用虚拟写。
    if (!memh) {
      XLOGF(CRITICAL, "Failed to allocate RDMA buffer: {}", memh.error());
      handle_error(req, memh);
      co_return;
    }
    // 在请求上下文内传递偏移、注册句柄和锁所有者标识。
    auto res = co_await withRequestInfo(
        req,
        node->write(*fh->virt, off, (const uint8_t *)memh->data(), size, &*memh, fi->lock_owner));
    // 虚拟写失败按节点给出的状态应答。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      writeLatency.addSample(SteadyClock::now() - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});
      // 应答字节数由虚拟节点决定，可能短于原请求。
      fuse_reply_write(req, *res);
    }
    co_return;
  }

  // 这里看打开时的 O_DIRECT，仅因禁用读缓存而设置的 direct_io 不会绕过节点写缓冲。
  auto odir = ((FileHandle *)fi->fh)->oDirect;
  // 获取同一文件各打开句柄共用的节点。
  auto pi = co_await inodeOf(*fi, ino);

  // 写全程持共享门锁，避免截断在复制或块传输中途改变代次。
  auto ioLock = co_await pi->ioGate.mutex.co_scoped_lock_shared();
  // 以配置的字节容量决定是否使用节点缓冲。
  const auto writeBufSize = d.config->io_bufs().write_buf_size();
  std::unique_lock<folly::coro::Mutex> lock;
  std::shared_ptr<InodeWriteBuf> wb;
  // 仅启用缓冲时才需要与其他追加或刷写互斥。
  if (writeBufSize) {
    // 在门锁之后锁定缓冲，保护指针、有效区间及待结算次数。
    lock = co_await pi->wbMtx.co_scoped_lock();
    // 复制共享引用，让本次使用期间缓冲对象保持存活。
    wb = pi->writeBuf;
  }
  // 等锁期间用户策略可能变化，进入真实写前再次检查。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }
  // 显式直接写或未启用缓冲时，当前载荷只组一批，批内仍可跨块拆片并由存储客户端重试。
  if (odir || !writeBufSize) {
    // 没有既有缓冲就无需为下发当前数据持续持有缓冲锁。
    if (!wb) {
      // 仅在此前确实取锁时解锁。
      if (lock.owns_lock()) {
        lock.unlock();
      }
    } else {
      // 既有缓冲含数据时必须先刷出，避免旧字节随后覆盖直接写。
      if (wb->len) {
        XLOGF(DBG, "to flush for o_direct fd  prev off {} len {}", off, wb->off, wb->len);
        // 将旧区间全部视为已应答，失败后不再下发当前写。
        if (!co_await flushWriteBuffer(req, pi, *wb, wb->off + wb->len)) {
          co_return;
        }
      }
    }

    // 复用上游注册载荷或为堆副本分配传输内存。
    auto memh = co_await registeredPayload(buffer);
    // 准备失败时只回报当前写的错误，已刷出的旧数据不会回滚。
    if (!memh) {
      XLOGF(CRITICAL, "Failed to allocate RDMA buffer: {}", memh.error());
      handle_error(req, memh);
      co_return;
    }
    // 不强制补齐短写，实际进度由底层块结果决定。
    auto ret = co_await flushBuf(req, pi, off, *memh, size, false);

    writeLatency.addSample(SteadyClock::now() - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});

    // 负值表示辅助函数已应答错误，只有非负值需要发送写应答。
    if (ret >= 0) {
      // 按实际完成字节数返回，允许短写。
      fuse_reply_write(req, ret);
    }
    co_return;
  }

  // 首次缓冲写在节点互斥锁内创建可重复使用的注册区。
  if (!wb) {
    // 暂存新对象，注册成功前不向同节点其他调用发布。
    auto wb2 = std::make_shared<InodeWriteBuf>();
    // 先确定底层数组容量，注册后复制过程不再改变地址。
    wb2->buf.resize(writeBufSize);
    // 将整个数组注册给存储客户端，后续刷出仅指定有效区间。
    auto ret = d.storageClient->registerIOBuffer(wb2->buf.data(), wb2->buf.size());
    // 注册失败不发布半初始化的缓冲。
    if (!ret) {
      handle_error(req, ret);
      co_return;
    }
    // 把注册句柄与实际字节数组放在同一对象中管理。
    wb2->memh.reset(new storage::client::IOBuffer(std::move(*ret)));
    // 由节点持有缓冲，当前请求结束后未刷字节仍可访问。
    pi->writeBuf = wb2;
    // 当前局部指针尚为空时绑定刚创建的缓冲。
    if (!wb) {
      wb = wb2;
    }
  }

  {
    // 缓冲只能描述连续区间，跳写和覆盖都要先结束旧区间。
    if (wb->len && wb->off + (ssize_t)wb->len != off) {
      XLOGF(DBG, "to flush due to inconsecutive off {} prev off {} len {}", off, wb->off, wb->len);
      // 旧区间刷出失败就停止，不能把新数据拼在错误位置。
      if (!co_await flushWriteBuffer(req, pi, *wb, wb->off + wb->len)) {
        co_return;
      }
    }

    // 空缓冲可从当前请求偏移重新开始。
    if (!wb->len) {
      // 记录有效区间在文件中的起始字节。
      wb->off = off;
    }

    // From its first full-buffer flush until all of it is in storage, this write is in flight for direct reads;
    // until then its end is not published, since storage may hold only its head.
    // 另设整笔写的在途票据，覆盖多个满缓冲刷写之间的间隔。
    WriteTicket inFlight;
    // 保存最近一次成功刷出的截断代次，完整写出后用于发布末端。
    uint64_t flushedVer = 0;
    // 此处进度表示已复制的字节，不等于存储已写入的长度。
    size_t done = 0;
    // 每轮尽量填满剩余空间，满后刷出并从下一段继续。
    do {
      // 复制量同时受请求剩余字节和缓冲可用空间约束。
      auto cplen = std::min(size - done, wb->buf.size() - wb->len);
      // 从载荷未消费处追加到有效区间末尾。
      memcpy(wb->buf.data() + wb->len, buf + done, cplen);
      // 增加缓冲有效长度，并独立推进本次请求的复制游标。
      wb->len += cplen;
      done += cplen;
      // 只有填满才立即下发，未满尾段留在节点内。
      if (wb->len == wb->buf.size()) {
        XLOGF(DBG, "flush full buf {}", wb->len);
        // 首次满缓冲才登记整笔请求，后续批次复用同一票据。
        if (!inFlight) {
          // 此票据只维持在途计数，实际截断版本由各批刷写取得。
          inFlight = WriteTicket::start(pi->directRead, 0);
        }
        // 仅首批混有旧写时才确认到本次起点，整批都来自本次写时用零表示没有旧前缀。
        auto flushed =
            co_await withRequestInfo(req, flushWriteBuffer(userInfo, pi, *wb, fullFlushAckedEnd(wb->off, off), false));
        // 刷出失败已丢弃缓冲，本次写也必须以错误结束。
        if (flushed.hasError()) {
          // The buffer is dropped and this write fails: no longer in flight once the error is replied.
          // 结束跨批票据，先前成功发出的批次不会被撤销。
          inFlight.finish();
          // 将本次满缓冲刷出错误直接回复内核。
          handle_error(req, flushed);
          co_return;
        }
        // 保存最后成功批次的版本以便发布完整写入。
        flushedVer = *flushed;
        // 当前批已清空，下批从剩余载荷的文件偏移开始。
        wb->off = off + done;
      }
    // 直到本次载荷全部复制完才允许应答。
    } while (done < size);

    // 发生过刷写且没有尾段，才可立即发布整笔写的存储末端。
    auto published = inFlight && !wb->len;
    // 已下发部分或仍有缓冲时必须更新节点的动态状态。
    if (inFlight || wb->len) {
      // 持属性写锁把应答范围、写入者和直接读计数协调起来。
      auto attr = co_await pi->dynamicAttr.coLock();
      // 全部数据已刷出时立即结清整笔写。
      if (published) {
        // The flushes recorded the write time.
        // 发布带版本的完整末端，时间已由各批刷写记录。
        pi->finishWriteLocked(*attr,
                              userInfo,
                              std::move(inFlight),
                              meta::VersionedLength{off + size, flushedVer},
                              std::nullopt,
                              0,
                              std::nullopt);
      // 已刷出头部但还留有尾段时，完成责任延后到尾段处理。
      } else if (inFlight) {
        // The flush that writes out or drops the tail finishes this write.
        // 给缓冲增加一次将来需要结清的写计数。
        ++wb->pendingFinish;
        // 解除票据析构时的自动结束，避免尾段尚在缓冲就被算作完成。
        inFlight.detach();
      }
      // 空写不能把偏移当成新的文件末端。
      if (size) {
        // 属性回复要覆盖同代已接受的缓冲写，避免后续追加覆盖尾段，直接读补零不采用这个末端。
        attr->bufferedAckedEnd =
            joinVersionedLength(attr->bufferedAckedEnd,
                                meta::VersionedLength{off + size, attr->confirmedLength.truncateVer});
      }
      // 留有数据时后台任务需要知道代谁执行写入。
      if (wb->len) {
        // notify background task to flush buf and sync
        // 一并保存用户和组，供周期刷写还原身份。
        attr->writer = userInfo.uid;
        attr->writerGid = userInfo.gid;
      }
    }
    // 尚有缓冲或刚发布整笔写时都需要后续同步。
    if (wb->len || published) {
      // 在脏集合中按节点去重，交由后台检查进度。
      (co_await d.dirtyInodes.coLock())->insert(ino);
    }
  }

  writeLatency.addSample(SteadyClock::now() - start, monitor::TagSet{{monitor::TagKey::kUid, uids}});
  // 全长应答表示载荷已被接受，未满的尾段可能仍只在内存中。
  fuse_reply_write(req, size);
}

// 按数据同步标志决定真实文件需要确认的范围。
CoTask<void> AsyncFuse::handleFsync(fuse_req_t req,
                                    fuse_ino_t fino,
                                    int datasync,
                                    std::optional<struct fuse_file_info> fi) {
  XLOGF(DBG, "fsync called");
  XLOGF(OP_LOG_LEVEL, "hf3fs_sync(ino={}, datasync={}, pid={})", fino, datasync, fuse_req_ctx(req)->pid);
  // 分开统计仅数据同步与完整同步。
  if (datasync) {
    record("fdatasync", getRequestContext(req).uid);
  } else {
    record("fsync", getRequestContext(req).uid);
  }

  // virtual files: the serving node's sync hook. FUSE_FSYNC carries no
  // lock_owner - fsync is an explicit persistence request, not a close side
  // effect, so it needs no ownership
  auto ino = real_ino(fino);
  // 虚拟文件统一调用节点的显式同步接口。
  if (ino.isVirt()) {
    // 从打开信息恢复待同步的私有状态。
    auto *fh = fi && fi->fh ? (FileHandle *)fi->fh : nullptr;
    auto *node = virtNodeOf(ino);
    // 节点或虚拟句柄无效时无法执行同步。
    if (!node || !fh || !fh->virt) {
      fuse_reply_err(req, EBADF);
      co_return;
    }
    // 显式同步传入真值，不使用关闭时的锁所有者。
    auto res = co_await withRequestInfo(req, node->sync(*fh->virt, true /*isFsync*/, 0));
    // 服务节点失败由本层回复对应错误。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 虚拟同步已完成，只需确认成功。
      fuse_reply_err(req, 0);
    }
    co_return;
  }

  // 真实文件先刷数据，仅数据同步还可按配置跳过长度更新。
  if (co_await flushAndSync(req,
                            fino,
                            datasync && !d.config->fdatasync_update_length(),
                            datasync ? SyncType::DataSync : SyncType::Fsync,
                            fi.has_value() ? &fi.value() : nullptr)) {
    // 辅助函数返回真时尚未应答，由此处确认成功。
    fuse_reply_err(req, 0);
  }
}

// 关闭描述符时刷新状态，句柄本身仍留给最终释放请求。
CoTask<void> AsyncFuse::handleFlush(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi) {
  record("flush", getRequestContext(req).uid);
  // virtual files: the serving node's sync hook, flush-flavored, carrying the
  // FLUSH request's lock_owner (the close(2) caller's identity)
  auto ino = real_ino(fino);
  // 虚拟刷新需要区分关闭触发与显式同步。
  if (ino.isVirt()) {
    // 找到原打开状态以便节点识别本次关闭。
    auto *fh = fi && fi->fh ? (FileHandle *)fi->fh : nullptr;
    auto *node = virtNodeOf(ino);
    // 无有效虚拟句柄时无法按锁所有者刷新。
    if (!node || !fh || !fh->virt) {
      fuse_reply_err(req, EBADF);
      co_return;
    }
    // 传入非显式同步标志及本次关闭的锁所有者。
    auto res = co_await withRequestInfo(req, node->sync(*fh->virt, false /*isFsync*/, fi->lock_owner));
    // 节点拒绝刷新时将错误反馈给关闭方。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 刷新成功暂不销毁句柄。
      fuse_reply_err(req, 0);
    }
    co_return;
  }

  // 普通文件按显式确认代次刷写和同步，错误由辅助函数回复。
  if (co_await flushAndSync(req, fino, false, SyncType::Flush, fi ? &*fi : nullptr)) {
    fuse_reply_err(req, 0);
  }
}

// handleFlush() of a file with nothing to commit, answered on the dispatching thread. Each step below is one that
// handleFlush(), flushAndSync(fino, false, SyncType::Flush) and sync() take, in their order, with the same locks
// taken without waiting. Wherever they would do more than reply 0, or a lock is contended, it returns false without
// replying, for the asynchronous path.
// 尝试在回调线程直接确认无需等待、无需提交的刷新。
bool AsyncFuse::tryHandleFlush(fuse_req_t req, fuse_ino_t fino, const struct fuse_file_info &fi) {
  // Scope only: mounts with write buffering (configured at startup) keep the asynchronous path.
  // 配置了写缓冲时统一让协程检查和刷出。
  if (d.config->io_bufs().write_buf_size()) {
    return false;
  }
  // handleFlush(): a virtual file goes to its serving node.
  auto ino = real_ino(fino);
  // 虚拟节点必须执行自己的刷新钩子。
  if (ino.isVirt()) {
    return false;
  }

  // flushAndSync(): inodeOf() returns the handle's inode; looking up the inode table would need its lock.
  // 只借用打开句柄中的节点，回复后不可再解引用。
  auto *pi = fi.fh ? ((FileHandle *)fi.fh)->rcinode.get() : nullptr;
  // 句柄缺失或不是普通文件时交给完整路径。
  if (!pi || !pi->inode.load()->inode.isFile()) {
    return false;
  }

  {
    // As flushAndSync() computes it for a FLUSH.
    // 保持与完整刷新相同的门锁模式，禁用提示时独占。
    auto exclusive = !d.config->fsync_length_hint();
    InodeIoGate::WriteLock sharedLock;
    InodeIoGate::TruncateLock exclusiveLock;
    // 按配置尝试独占或共享获取，回调线程不等待。
    if (exclusive) {
      exclusiveLock = InodeIoGate::TruncateLock(pi->ioGate.mutex, std::try_to_lock);
    } else {
      sharedLock = InodeIoGate::WriteLock(pi->ioGate.mutex, std::try_to_lock);
    }
    // 无法立即获得门锁时保留请求给协程。
    if (!exclusiveLock && !sharedLock) {
      return false;
    }
    {
      // A buffer with data is flushed, or fails with EROFS for a read-only user.
      // 在门锁内尝试检查缓冲，避免与写入修改区间交错。
      std::unique_lock lock(pi->wbMtx, std::try_to_lock);
      // 锁忙或存在残留数据时不能直接确认成功。
      if (!lock || (pi->writeBuf && pi->writeBuf->len)) {
        return false;
      }
    }

    // flushAndSync() then erases the inode from the dirty set; skipped here. sync() only returns without a commit
    // when fsynced >= written, and fsynced <= synced <= written, so any dirty membership left is stale: a periodic
    // sync would find the inode clean and send nothing.

    {
      // sync(): nothing written since the last explicit commit; a FLUSH sends nothing.
      // 尝试与正在提交的同步、关闭和改时间互斥。
      std::unique_lock syncLock(pi->syncMtx, std::try_to_lock);
      // 无法稳定读取提交进度就回退到异步路径。
      if (!syncLock) {
        return false;
      }
      // 持属性共享锁对比同一时刻的写入和显式确认代次。
      auto guard = pi->dynamicAttr.trySharedLock();
      // 读锁失败或仍有未显式确认的写时需要完整同步路径。
      if (!guard || (*guard)->fsynced < (*guard)->written) {
        return false;
      }
    }
  }

  // Every lock above is released before the reply, as flushAndSync() returns before handleFlush() replies: once
  // replied, a RELEASE and FORGET on other threads may free the inode that pi borrows from the handle.
  // 回复前已释放所有借用节点上的锁，后续释放请求可立即回收对象。
  record("flush", getRequestContext(req).uid);
  // 直接确认干净状态，未向远端发送请求。
  fuse_reply_err(req, 0);
  // 告知分派层请求已消费。
  return true;
}

// 对无需异步清理的只读打开直接回收句柄。
bool AsyncFuse::tryHandleRelease(fuse_req_t req, fuse_ino_t fino, const struct fuse_file_info &fi) {
  const auto ino = real_ino(fino);
  // 虚拟、可写、无句柄或启用写缓冲时仍需完整释放路径。
  if (ino.isVirt() || (fi.flags & O_ACCMODE) != O_RDONLY || !fi.fh || d.config->io_bufs().write_buf_size()) {
    return false;
  }
  // 先借用指针检查资源，再决定是否接管销毁。
  auto *handle = reinterpret_cast<FileHandle *>(fi.fh);
  // 存在租约或节点私有状态就不能只靠本地析构。
  if (!handle->rcinode || handle->writeLease || handle->virt) {
    return false;
  }

  // With buffering disabled at startup, a read handle has no IO to finish.
  // Keep the inode alive until the release reply, as in the asynchronous path.
  // 将堆句柄交给局部独占指针，退出时释放所有登记凭据。
  std::unique_ptr<FileHandle> owner(handle);
  XLOGF(OP_LOG_LEVEL, "hf3fs_release(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("release", getRequestContext(req).uid);
  // 本次回复后上游不再排队释放同一对象。
  fuse_reply_err(req, 0);
  return true;
}

// 最终释放打开状态，可写句柄还需向元数据客户端关闭。
CoTask<void> AsyncFuse::handleRelease(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi) {
  auto ino = real_ino(fino);

  // virtual files: the serving node's release hook - never an error, never a
  // commit
  // 虚拟节点没有普通写租约，走独立收尾路径。
  if (ino.isVirt()) {
    record("release", getRequestContext(req).uid);
    auto *fh = fi && fi->fh ? (FileHandle *)fi->fh : nullptr;
    // 让句柄在节点异步清理结束后随作用域销毁。
    SCOPE_EXIT { delete fh; };
    // 仅有效私有状态需要调用释放钩子。
    if (fh && fh->virt) {
      // 服务节点仍可解析时由它收回打开资源。
      if (auto *node = virtNodeOf(ino)) {
        // 等待节点完成，期间私有对象仍由句柄持有。
        co_await node->release(ino, *fh->virt);
      }
    }
    // 即使没有可调用的节点也结束本次释放。
    fuse_reply_err(req, 0);
    co_return;
  }

  // Successful close removes dirty membership only if no buffered or unsynced writes remain.
  XLOGF(OP_LOG_LEVEL, "hf3fs_release(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("release", getRequestContext(req).uid);

  // 真实句柄在所有退出路径上都会销毁，包括关闭失败。
  SCOPE_EXIT { delete (FileHandle *)fi->fh; };

  // 按引用保留租约，换锁期间不能提前移走。
  auto &lease = ((FileHandle *)fi->fh)->writeLease;
  // 在删除句柄之前取得可跨等待点持有的节点。
  auto ptr = co_await inodeOf(*fi, ino);
  // 无节点时只能报告不存在并由作用域回收句柄。
  if (!ptr) {
    XLOGF(ERR, "hf3fs_release(ino={}): inode not found in list.", ino);
    fuse_reply_err(req, ENOENT);
    co_return;
  }

  auto userInfo = d.requestUserInfo(req);
  // 按实际访问模式判断是否需要关闭写状态。
  auto writable = (fi->flags & O_ACCMODE) == O_WRONLY || (fi->flags & O_ACCMODE) == O_RDWR;
  // Without length hints, the close takes the length from storage (see SyncOutcome).
  // 可写且不使用长度提示时直接选择独占门锁。
  auto exclusive = writable && !d.config->fsync_length_hint();
  // 每次换锁重新检查缓冲和待提交代次。
  while (true) {
    InodeIoGate::WriteLock sharedLock;
    InodeIoGate::TruncateLock exclusiveLock;
    // 无提示更新长度必须排除同时写入。
    if (exclusive) {
      exclusiveLock = co_await ptr->ioGate.mutex.co_scoped_lock();
    } else {
      // 其余释放先共享门锁，与截断保持互斥。
      sharedLock = co_await ptr->ioGate.mutex.co_scoped_lock_shared();
    }
    {
      // 在缓冲锁内决定能否释放节点拥有的注册内存。
      auto lock = co_await ptr->wbMtx.co_scoped_lock();
      auto wb = ptr->writeBuf;
      // 只回收空缓冲，尚有数据的缓冲留给刷写路径。
      if (wb && !wb->len) {
        // 移除节点引用，局部共享指针退出后才可能真正回收。
        ptr->writeBuf.reset();
      }
    }

    // 只读句柄无需关闭写状态，可写句柄即使免建会话也要交回租约。
    if (writable) {
      // 在当前锁模式下提交关闭，必要时附带长度与时间。
      auto res = co_await withRequestInfo(req, close(userInfo, *ptr, lease, exclusive));
      // 真实关闭错误直接应答，不能重复消费租约。
      if (res.hasError()) {
        handle_error(req, res);
        co_return;
      }
      // 仅在租约仍未移交且要求独占时重试。
      if (res->needExclusive) {
        // 下一轮释放共享门锁后重新取得独占锁。
        exclusive = true;
        continue;
      }
    }
    // 只读清理或可写关闭完成即退出。
    break;
  }

  // 结束内核释放请求，作用域守卫随后销毁句柄。
  fuse_reply_err(req, 0);
}

// 为一次目录打开分配独立编号，列举状态留到首次读取再创建。
CoTask<void> AsyncFuse::handleOpendir(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi) {
  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_opendir(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("opendir", getRequestContext(req).uid);

  // 原子分配目录句柄编号，并保存调用线程身份供虚拟目录使用。
  fi->fh = (uintptr_t) new DirHandle{d.dirHandle.fetch_add(1), fuse_req_ctx(req)->pid, false};
  // 保存目录编号，便于有状态的节点在释放时定位资源。
  ((DirHandle *)fi->fh)->ino = ino;

  // 只有虚拟编号需要专门的打开钩子。
  if (ino.isVirt()) {
    // 节点可用时允许它补充进程和目录私有信息。
    if (auto *node = virtNodeOf(ino)) {
      // 在句柄交给内核前完成目录登记。
      co_await node->opendir(*(DirHandle *)fi->fh);
    }
  }

  // 打开应答未交付时内核不会再触发目录释放。
  if (fuse_reply_open(req, &fi.value()) < 0) {
    // An interrupted open receives no RELEASEDIR from the kernel.
    auto *dh = (DirHandle *)fi->fh;
    // 对虚拟目录还需撤销之前的打开登记。
    if (ino.isVirt()) {
      // 由编号对应的服务节点执行对称清理。
      if (auto *node = virtNodeOf(ino)) {
        // 先完成释放钩子再销毁它依赖的句柄。
        co_await node->releasedir(*dh);
      }
    }
    // 回收没有移交成功的堆对象。
    delete dh;
  }
  co_return;
}

// 撤下目录分页状态并释放此次打开关联的资源。
CoTask<void> AsyncFuse::handleReleasedir(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi) {
  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_releasedir(ino={}, fh={}, pid={})", ino, fi->fh, fuse_req_ctx(req)->pid);
  record("releasedir", getRequestContext(req).uid);

  // 从内核携带的句柄地址取回目录编号和快照。
  auto dh = (DirHandle *)fi->fh;

  {
    // drop the streaming listing; any coroutine still paging through it holds
    // its own shared_ptr and finishes against that copy
    // 以目录表锁与首次列举的插入操作串行。
    auto lock = co_await d.readdirResultsMutex.co_scoped_lock();
    auto it = d.readdirResults.find(dh->dirId);
    // 从未枚举的句柄可能没有对应表项。
    if (it != d.readdirResults.end()) {
      // 删除表引用，在途读取持有的共享状态仍然有效。
      d.readdirResults.erase(it);
    }
  }

  // 离开表锁后再等待虚拟目录清理。
  if (ino.isVirt()) {
    // 有归属的虚拟节点负责撤销打开登记。
    if (auto *node = virtNodeOf(ino)) {
      // 钩子可在销毁前读取句柄保存的进程信息。
      co_await node->releasedir(*dh);
    }
  }

  // 释放句柄以及它持有的虚拟列举快照。
  delete dh;

  // 目录资源清理结束后确认释放。
  fuse_reply_err(req, 0);
}

// 查询文件系统容量并转换成内核使用的块计数。
CoTask<void> AsyncFuse::handleStatfs(fuse_req_t req, fuse_ino_t fino) {
  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_statfs(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("statfs", getRequestContext(req).uid);

  auto userInfo = d.requestUserInfo(req);
  // 以当前用户向元数据服务查询整个文件系统。
  auto res = co_await withRequestInfo(req, d.metaClient->statFs(userInfo));
  // 查询失败时不使用本地估算值。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    struct ::statvfs buf;
    // 未提供的文件系统统计字段保持零值。
    memset(&buf, 0, sizeof(buf));
    // to see if we enlarge the block size and reads/writes will be merged to bigger blocks
    // 容量和剩余空间均按 2 MiB 一块换算，不使用单个文件的布局块长。
    buf.f_bsize = buf.f_frsize = 2 << 20;  // 512 << 10;
    // 以整块数分别报告总容量和剩余容量。
    buf.f_blocks = res.value().capacity / buf.f_bsize;
    buf.f_bfree = res.value().free / buf.f_bsize;
    // 可用块暂与空闲块相同，未单独扣除配额。
    buf.f_bavail = buf.f_bfree;  // TODO: quota
    // 声明单个名称的长度上限。
    buf.f_namemax = NAME_MAX;
    // 将换算后的统计结构返回内核。
    fuse_reply_statfs(req, &buf);
  }
}

#ifndef FUSE_READ_ONLY
// 一次创建同时交付查找引用和打开句柄，失败时分别回收。
CoTask<void> AsyncFuse::handleCreate(fuse_req_t req,
                                     fuse_ino_t fparent,
                                     const std::string name,
                                     mode_t mode,
                                     std::optional<struct fuse_file_info> fi) {
  auto userInfo = d.requestUserInfo(req);
  // 只读用户在创建任何目录项之前被拒绝。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }

  auto parent = real_ino(fparent);

  XLOGF(OP_LOG_LEVEL, "hf3fs_create(ino={}, name={}, mode={}, pid={})", parent, name, mode, fuse_req_ctx(req)->pid);
  record("create", getRequestContext(req).uid);

  // Linux only sends FUSE_CREATE for regular files, and ENOSYS would make it
  // permanently disable FUSE_CREATE on this connection.
  // 此接口只接收普通文件，特殊节点需经其他入口。
  if (!S_ISREG(mode)) {
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // one dispatch for both layers: create semantics are the node's business
  // (the existing virtual dirs keep the default kNoPermission -> EPERM, the
  // blob node mints the entry and its open handle in one shot; like lookup,
  // the hook pre-credits the kernel's reference and there is no add_entry)
  // 按父目录的内容归属选择创建实现。
  auto disp = co_await dirContentNodeOf(parent);
  // 已接管目录在一次调用中返回虚拟属性和打开状态。
  if (disp.node) {
    // 将原始模式与打开标志一同交给服务节点。
    auto res = co_await withRequestInfo(req, disp.node->create(parent, name, mode, fi->flags, userInfo));
    // 创建失败时不构造内核句柄。
    if (res.hasError()) {
      handle_error(req, res);
      co_return;
    }
    // 借用返回的属性，并准备移交私有打开对象。
    auto &[attrs, handle] = *res;
    struct fuse_entry_param e;
    // 用户默认缓存期先写入目录项。
    init_entry(&e, d.userConfig.getConfig(userInfo).attr_timeout(), d.userConfig.getConfig(userInfo).entry_timeout());
    // 再按服务节点提供的虚拟属性覆盖。
    fillVirtEntry(&e, attrs);
    // 直接读写和缓存策略由创建所得的私有句柄指定。
    fi->direct_io = handle->directIo;
    fi->keep_cache = handle->keepCache;
    fi->parallel_direct_writes = handle->parallelDirectWrites;
    // 将虚拟状态移入堆句柄，真实节点和租约为空。
    fi->fh = (uintptr_t)(new FileHandle{nullptr, (bool)(fi->flags & O_DIRECT), nullptr, std::move(handle)});
    // 联合应答失败时打开和查找两份责任都未交给内核。
    if (fuse_reply_create(req, &e, &fi.value()) < 0) {
      // Failed delivery transfers neither the handle nor its lookup credit.
      auto *fh = (FileHandle *)fi->fh;
      // 按新子项编号寻找负责清理的服务节点。
      if (auto *node = virtNodeOf(attrs.id)) {
        // 先撤销打开状态，再归还查找引用。
        co_await node->release(attrs.id, *fh->virt);
        // 此次创建只对应一次新增查找。
        co_await node->forget(attrs.id, 1);
      }
      // 释放私有状态所在的句柄对象。
      delete fh;
    }
    co_return;
  }
  // 未分配虚拟目录禁止向元数据服务创建。
  if (disp.virtId) {
    // an unassigned virtual id; never leak it to the meta service
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // 记录创建请求起点供节点快照排序。
  auto timestamp = SteadyClock::now();
  // 在请求前判定文件名，保持远端打开和本地标记一致。
  auto nameTag = sessionlessNameTag(name);
  // 携带权限、打开标志、客户端时间和免会话选择请求创建。
  auto res = co_await withRequestInfo(req,
                                      d.metaClient->createV2(userInfo,
                                                             parent,
                                                             name,
                                                             meta::Permission(mode & ALLPERMS),
                                                             fi->flags,
                                                             UtcClock::now(),
                                                             nameTag.value_or(false)));
  // 创建失败时既无查找引用也无句柄需要交付。
  if (res.hasError()) {
    handle_error(req, res);
  } else {
    struct fuse_entry_param e;
    // 独占创建成功或可写打开要求截断却无需清零时才认定为新文件，其他回复的属性立即过期。
    init_entry(&e,
               createdByRequest(fi->flags, res->needTruncate) ? d.userConfig.getConfig(userInfo).attr_timeout() : 0,
               d.userConfig.getConfig(userInfo).entry_timeout());
    // 为结果登记一次引用，普通文件同时记住名称匹配状态。
    co_await add_entry(res->inode, &e, timestamp, res->inode.isFile() ? nameTag : std::nullopt);

    // 取出刚登记的共享节点，供可能的截断和句柄复用。
    auto ptr = co_await inodeOf(*fi, res->inode.id);
    // 打开已有文件可能仍需执行截断。
    if (res->needTruncate) {
      // 使用创建结果里的布局和令牌把长度清零。
      auto truncated = co_await withRequestInfo(req, truncate(userInfo, ptr, 0, &*res));
      // 截断失败时尚未交付任何引用，需本地撤销。
      if (truncated.hasError()) {
        // 若已建立写会话则先交回租约。
        if (res->lease) co_await closeUngated(userInfo, *ptr, std::move(res->lease));
        // 扣回刚为创建应答预留的引用。
        co_await remove_entry(res->inode.id, 1);
        // 保留截断失败作为本次创建请求的错误。
        handle_error(req, truncated);
        co_return;
      }
      // 后续应答应以截断后的节点替换创建时的快照。
      res->inode = *truncated;
      // 合入本地时间，避免遗漏截断后发生的事件。
      co_await ptr->mergeLocalTimes(res->inode, d.config->time_granularity());
      // 重新生成内核属性以反映新长度。
      fillLinuxStat(e.attr, res->inode);
    }

    // 创建时禁用读缓存就绕过页缓存，这里没有普通打开对 O_NONBLOCK 的例外。
    fi->direct_io = (!d.userConfig.getConfig(userInfo).enable_read_cache() || fi->flags & O_DIRECT) ? 1 : 0;
    // 允许并行直接写，节点内缓冲仍由互斥锁保护。
    fi->parallel_direct_writes = true;
    // 按创建用户策略决定是否保留页缓存。
    fi->keep_cache = d.userConfig.getConfig(userInfo).file_keep_cache();
    // 有读会话时固定新节点，随句柄释放。
    auto readSession =
        d.config->read_sessions().enable() ? d.readSessions.pin(res->inode.id) : ReadSessionRegistry::Pin{};
    // 把节点、写租约、读会话和用户打开登记一并绑定到文件句柄。
    fi->fh = (uintptr_t)(new FileHandle{ptr,
                                        (bool)(fi->flags & O_DIRECT),
                                        std::move(res->lease),
                                        nullptr,
                                        std::move(readSession),
                                        (bool)fi->direct_io,
                                        ptr->userOpens.open(userInfo.uid, fi->flags)});
    XLOGF(DBG, "{}created in o direct mode", fi->flags & O_DIRECT ? "" : "not ");
    // 联合应答无法交付时内核不会再代为释放或遗忘。
    if (fuse_reply_create(req, &e, &fi.value()) < 0) {
      auto *fh = (FileHandle *)fi->fh;
      // 先归还已取得的写租约。
      if (fh->writeLease) co_await closeUngated(userInfo, *ptr, std::move(fh->writeLease));
      // 销毁句柄以解除读会话和用户打开登记。
      delete fh;
      // 最后撤销预留的查找引用，不删除已创建的远端文件。
      co_await remove_entry(res->inode.id, 1);
    }
  }
}
#endif

// 按控制命令选择句柄私有操作、挂载查询、元数据变更或块删除。
CoTask<void> AsyncFuse::handleIoctl(fuse_req_t req,
                                    fuse_ino_t fino,
                                    unsigned int cmd,
                                    void *arg,
                                    std::optional<struct fuse_file_info> fi,
                                    unsigned flags,
                                    std::vector<char> in_buf_vec,
                                    size_t out_bufsz) {
  // 输入副本由协程帧持有，后续解析只借用其连续字节。
  const void *in_buf = in_buf_vec.data();
  // 实际输入长度与内核预留的输出容量分别校验。
  size_t in_bufsz = in_buf_vec.size();

  auto ino = real_ino(fino);

  XLOGF(OP_LOG_LEVEL, "hf3fs_ioctl(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("ioctl", getRequestContext(req).uid);

  // 轮询控制命令优先交给专用虚拟入口。
  if (cmd == lib::fuse::HF3FS_IOC_IOR_POLL) {
    // 其他文件不能接受针对轮询状态的命令。
    if (ino != InodeId::iorPoll()) {
      fuse_reply_err(req, ENOTSUP);
      co_return;
    }
    // 从本次打开恢复句柄，避免把其他打开实例的状态混入。
    auto *fh = fi && fi->fh ? reinterpret_cast<FileHandle *>(fi->fh) : nullptr;
    auto *node = virtNodeOf(ino);
    // 此命令要求服务节点和私有状态有效，且没有输出载荷。
    if (!node || !fh || !fh->virt || out_bufsz != 0) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // 交给虚拟节点解释输入并更新该句柄的轮询状态。
    auto res = co_await node->ioctl(*fh->virt, cmd, in_buf_vec);
    // 失败返回节点给出的具体错误。
    if (res.hasError())
      handle_error(req, res);
    else
      // 成功仅返回控制调用状态。
      fuse_reply_ioctl(req, 0, nullptr, 0);
    co_return;
  }

  // 元数据控制命令按编码识别，容量由命令自身携带。
  if (hf3fs::lib::fuse::isHf3fsIocMetaJson(cmd)) {
    // 取出命令中声明的双向缓冲字节数。
    auto capacity = _IOC_SIZE(cmd);
    // 输入和输出必须都与声明容量一致。
    if (in_bufsz != capacity || out_bufsz != capacity) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // 无打开句柄就缺少命令所绑定的对象。
    if (!fi || !fi->fh) {
      fuse_reply_err(req, EBADF);
      co_return;
    }
    // 专用虚拟控制文件支持句柄操作与内联请求两种形式。
    if (ino == InodeId::metaJson()) {
      // Only this regular virtual file carries a MetaJsonNode session. Directory
      // handles have a different type and must never be cast to FileHandle.
      // 只有确认编号后才把句柄解释为文件句柄。
      auto *fh = reinterpret_cast<FileHandle *>(fi->fh);
      auto *node = virtNodeOf(ino);
      // 缺少虚拟状态或服务节点时按坏句柄拒绝。
      if (!fh->virt || !node) {
        fuse_reply_err(req, EBADF);
        co_return;
      }
      // 零容量表示不在本次调用中传输内联正文。
      if (capacity == 0) {
        // 由虚拟节点执行基于句柄状态的命令。
        auto result = co_await withRequestInfo(req, node->ioctl(*fh->virt, cmd, in_buf_vec));
        // 失败直接返回，不能改走内联通道。
        if (result.hasError()) {
          handle_error(req, result);
        } else {
          // 成功只需确认，不附加输出字节。
          fuse_reply_ioctl(req, 0, nullptr, 0);
        }
        co_return;
      }
      // 从固定容量的数据帧提取实际请求正文。
      auto payload = MetaJsonIoctl::request(in_buf_vec, capacity);
      // 输入封装无效时不进入元数据服务。
      if (payload.hasError()) {
        handle_error(req, payload);
        co_return;
      }
      // 此编号已确定属于元数据控制节点。
      auto *metaJson = static_cast<MetaJsonNode *>(node);
      // 先检查句柄能否进入内联模式，避免与其他传输状态混用。
      if (auto enter = metaJson->enterInline(*fh->virt); enter.hasError()) {
        handle_error(req, enter);
        co_return;
      }
      // 以当前请求身份决定允许的元数据操作。
      auto user = d.requestUserInfo(req);
      // 用户策略决定运行时只读限制。
      bool readonly = d.userConfig.readonly(user);
#ifdef FUSE_READ_ONLY
      // 只读构建强制禁止修改，即便用户策略允许写入。
      readonly = true;
#endif
      // 移交请求正文，为响应末尾的终止字节预留一个位置。
      auto result =
          co_await withRequestInfo(req, d.metaClient->jsonRequest(user, std::move(*payload), readonly, capacity - 1));
      // 远端请求失败时不再构造成功响应。
      if (result.hasError()) {
        handle_error(req, result);
        co_return;
      }
      // 遍历服务端明确列出的受影响节点。
      for (auto target : result->invalidatedInodes) {
        // 排除虚拟编号，仅通知真实节点属性失效。
        if (!target.isVirt()) notify_inval_inode(target);
      }
      // 按约定容量封装返回正文。
      auto output = MetaJsonIoctl::response(result->payload, capacity);
      // 输出封装失败仍需报错，此时远端操作可能已经完成。
      if (output.hasError()) {
        handle_error(req, output);
      } else {
        // 将格式化后的实际响应交给内核。
        fuse_reply_ioctl(req, 0, output->data(), output->size());
      }
      co_return;
    }
    // Bound inline requests use the kernel inode, never a JSON target field.
    // 其他虚拟文件不能充当绑定真实节点的控制入口。
    if (ino.isVirt()) {
      fuse_reply_err(req, ENOTSUP);
      co_return;
    }
    // 从普通文件或目录上的控制调用中提取请求。
    auto payload = MetaJsonIoctl::request(in_buf_vec, capacity);
    // 输入不合法时尚未发起任何远端操作。
    if (payload.hasError()) {
      handle_error(req, payload);
      co_return;
    }
    // 绑定对象来自内核编号，授权身份来自当前请求。
    auto user = d.requestUserInfo(req);
    // 先取用户只读策略，再应用构建限制。
    bool readonly = d.userConfig.readonly(user);
#ifdef FUSE_READ_ONLY
    // 只读版本禁止通过绑定对象的命令绕开限制。
    readonly = true;
#endif
    // 显式传入当前节点编号，正文不能替代该对象身份。
    auto result =
        co_await withRequestInfo(req,
                                 d.metaClient->jsonRequest(user, std::move(*payload), readonly, capacity - 1, ino));
    // 绑定请求失败时也可能已产生部分副作用。
    if (result.hasError()) {
      // An operation such as chown may have changed the bound inode before the reply failed.
      // 返回错误前保守失效当前节点。
      notify_inval_inode(ino);
      handle_error(req, result);
      co_return;
    }
    // 成功却未提供受影响列表时仍刷新绑定对象。
    if (result->invalidatedInodes.empty()) {
      // Old Meta servers do not populate invalidatedInodes: fall back to invalidating the bound inode.
      notify_inval_inode(ino);
    } else {
      // 有明确列表时逐一处理实际受影响的编号。
      for (auto target : result->invalidatedInodes) {
        // 只向内核发送真实节点的失效通知。
        if (!target.isVirt()) notify_inval_inode(target);
      }
    }
    // 将远端结果装入调用者声明的输出容量。
    auto output = MetaJsonIoctl::response(result->payload, capacity);
    // 封装失败不撤销之前的元数据变更。
    if (output.hasError()) {
      handle_error(req, output);
    } else {
      // 应答内容由封装后的缓冲及其长度决定。
      fuse_reply_ioctl(req, 0, output->data(), output->size());
    }
    co_return;
  }

  // This handle-only command has a fixed uint32_t payload, also for compat callers.
  // Dispatch before the virtual-inode guard; it must never reach the meta path.
  // 对象提交模式只影响当前打开，优先于通用虚拟编号过滤。
  if (cmd == hf3fs::lib::fuse::HF3FS_IOC_BLOB_SET_COMMIT_MODE) {
    // Check the serving tag before reading fh: virtual directories carry a
    // DirHandle, not a FileHandle, and cannot accept this per-blob command.
    // 先核实对象条目标签，防止将目录句柄误读为文件句柄。
    if (!ino.isBlobEntry()) {
      fuse_reply_err(req, ENOTSUP);
      co_return;
    }
    // 取出持有对象私有状态的打开实例。
    auto *fh = fi && fi->fh ? (FileHandle *)fi->fh : nullptr;
    auto *node = virtNodeOf(ino);
    // 对象节点和打开状态必须同时存在。
    if (!node || !fh || !fh->virt) {
      fuse_reply_err(req, EBADF);
      co_return;
    }
    // 提交策略由对象节点校验并应用，不进入普通元数据命令。
    auto res = co_await withRequestInfo(req, node->ioctl(*fh->virt, cmd, in_buf_vec));
    // 策略变更失败直接返回节点错误。
    if (res.hasError()) {
      handle_error(req, res);
    } else {
      // 成功不返回额外数据。
      fuse_reply_ioctl(req, 0, nullptr, 0);
    }
    co_return;
  }

  // The no-payload enable command has an identical native/compat ABI.
  // 后续命令中只有无载荷的延迟末端开关兼容不同位宽的调用者。
  if ((flags & FUSE_IOCTL_COMPAT) && cmd != hf3fs::lib::fuse::HF3FS_IOC_ENABLE_LAZY_EOF) {
    fuse_reply_err(req, ENOSYS);
    co_return;
  }

  // 其余命令按请求用户授权和访问远端。
  auto userInfo = d.requestUserInfo(req);

  // ino-dependent commands on virtual inodes would leak a virtual id to the
  // meta service (`cp -a` issues FS_IOC_GETFLAGS on every file); only the
  // mount-scoped informational commands stay available on any inode
  // 先隔离仅依赖挂载信息的查询，避免把虚拟编号送到元数据服务。
  switch (cmd) {
    // 挂载名称、路径偏移、文件系统标识和接口版本均可在虚拟项上查询。
    case hf3fs::lib::fuse::HF3FS_IOC_GET_MOUNT_NAME:
    case hf3fs::lib::fuse::HF3FS_IOC_GET_PATH_OFFSET:
    case hf3fs::lib::fuse::HF3FS_IOC_GET_MAGIC_NUM:
    case hf3fs::lib::fuse::HF3FS_IOC_GET_IOCTL_VERSION:
      break;
    default:
      // 其余依赖真实节点的命令对虚拟编号返回不支持。
      if (ino.isVirt()) {
        fuse_reply_err(req, ENOTSUP);
        co_return;
      }
  }

  // HF3FS_IOC_CREATE_BLOB_DIR carries a variable-length JSON payload, so its ioctl
  // size field is the byte length and the command cannot be a switch case: match
  // it with the size bits masked off (lib/api/fuse.h).
  // 创建对象目录的正文可变长，匹配时忽略命令中的长度位。
  if (hf3fs::lib::fuse::isHf3fsIocCreateBlobDir(cmd)) {
    // 只读用户不能创建对象目录。
    if (d.userConfig.readonly(userInfo)) {
      fuse_reply_err(req, EROFS);
      co_return;
    }
    // the fuse-side gate: off = not a single request reaches meta
    // 挂载未启用对象目录服务时禁止创建无法接管的目录。
    if (!d.blobDirActive()) {
      fuse_reply_err(req, ENOTSUP);
      co_return;
    }

    // parse + validate the JSON document (all keys optional except "name")
    // 先将输入解析到临时对象，所有字段验证完成后再发请求。
    folly::dynamic doc;
    try {
      // 按输入的实际字节长度解析，不依赖尾部终止符。
      doc = folly::parseJson(std::string(in_buf_vec.data(), in_buf_vec.size()));
    // 把解析库抛出的异常转换为内核参数错误。
    } catch (const std::exception &) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // 顶层必须是能按键读取字段的对象。
    if (!doc.isObject()) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }

    // 目录名称为必填字段。
    const auto *namePtr = doc.get_ptr("name");
    // 缺失或类型错误时不能继续按字符串读取。
    if (namePtr == nullptr || !namePtr->isString()) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    const auto &nameStr = namePtr->asString();
    // 要求名称非空、不超长且不含路径分隔符或内嵌终止符。
    if (nameStr.empty() || nameStr.size() > NAME_MAX || nameStr.find('/') != std::string::npos ||
        nameStr.find('\0') != std::string::npos) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // 验证后再将名称转换为路径对象。
    auto name = Path(nameStr);

    // perm is optional and defaults to 0755 (there is no umask on the ioctl path)
    // 调用者省略权限时使用八进制目录默认权限。
    uint32_t perm = 0755;
    // 仅显式提供权限时覆盖默认值。
    if (const auto *permPtr = doc.get_ptr("perm"); permPtr != nullptr) {
      // 权限必须为非负整数。
      if (!permPtr->isInt() || permPtr->asInt() < 0) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 仅保留允许的权限位，去掉无关高位。
      perm = (uint32_t)permPtr->asInt() & ALLPERMS;
    }

    // the layout keys are a unit: all absent/zero inherits the parent directory's
    // layout, all three non-zero specifies one explicitly; anything partial has no
    // sane default (this mirrors the old fixed-struct arg)
    // 在压缩成布局字段之前限定为无符号三十二位范围。
    constexpr uint64_t kUint32Max = (uint64_t{1} << 32) - 1;
    // 三个布局参数初值均为零，表示未指定。
    uint64_t chunkSize = 0, stripeSize = 0, chainTableId = 0;
    // 统一读取可选布局整数，避免窄化转换截掉高位。
    auto readLayoutKey = [&doc](const char *key, uint64_t &out) -> bool {
      const auto *v = doc.get_ptr(key);
      // 键缺失视作保留初值，完整性稍后统一检查。
      if (v == nullptr) {
        return true;  // absent key is treated as 0
      }
      // 拒绝非整数、负数和超出布局字段范围的值。
      if (!v->isInt() || v->asInt() < 0 || (uint64_t)v->asInt() > kUint32Max) {
        return false;
      }
      // 仅在校验成功后写入输出参数。
      out = (uint64_t)v->asInt();
      return true;
    };
    // 任一布局字段格式错误都终止创建。
    if (!readLayoutKey("chunkSize", chunkSize) || !readLayoutKey("stripeSize", stripeSize) ||
        !readLayoutKey("chainTableId", chainTableId)) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // 至少一个非零参数表示调用者要指定布局。
    auto explicitLayout = chunkSize || stripeSize || chainTableId;
    // 显式布局要求块长（字节）、条带槽位数和链表编号全部非零。
    if (explicitLayout && !(chunkSize && stripeSize && chainTableId)) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }

    // 保持空值时由下游选择目录布局。
    std::optional<meta::Layout> layout;
    // 三项齐备才构造显式布局。
    if (explicitLayout) {
      // 将已验证的数值转换为布局接口要求的类型。
      layout =
          meta::Layout::newEmpty(flat::ChainTableId((uint32_t)chainTableId), (uint32_t)chunkSize, (uint32_t)stripeSize);
    }

    // 在当前父目录下非递归创建子目录，并显式标记为对象目录。
    auto res = co_await withRequestInfo(req,
                                        d.metaClient->mkdirs(userInfo,
                                                             ino,
                                                             name,
                                                             meta::Permission(perm),
                                                             false /*recursive*/,
                                                             std::move(layout),
                                                             true /*blobDir*/));
    // 创建失败由当前协程直接应答，不安排成功通知。
    if (res.hasError()) {
      handle_error(req, res);
      co_return;
    }
    // Drop any cached negative dentry before replying so the next lookup sees the new dir.
    // Always invalidate: the dcache is shared by all users of the mount, and negative_timeout
    // is per-user and hot-updated, so the requester's current value cannot tell whether a
    // negative dentry seeded by another user, or before a config change, is still cached.
    // 把父编号、名称和请求交给通知任务，原协程不再回复。
    d.notifier.add([parent = ino, name, req]() {
      // 先尝试让同名负目录项过期，通知失败不会撤销创建或改变下方应答。
      notify_inval_entry(parent, name.string());
      // 通知调用返回后才确认目录创建成功。
      fuse_reply_ioctl(req, 0, nullptr, 0);
    });
    co_return;
  }

  // 按固定命令号处理其余操作，每个分支负责应答或移交应答。
  switch (cmd) {
    // 读取节点权限结构中保存的文件标志。
    case FS_IOC_GETFLAGS: {
      // 输出区不足一个整数时向内核请求补齐空间。
      if (out_bufsz < sizeof(int)) {
        // 用调用者地址描述输出区，不在挂载进程直接写该地址。
        struct iovec iov = {arg, sizeof(int)};
        // 本次只发送重试要求，等内核重新带缓冲调用。
        fuse_reply_ioctl_retry(req, nullptr, 0, &iov, 1);
      } else {
        // 空间足够后再查询远端当前属性。
        auto res = co_await withRequestInfo(req, d.metaClient->stat(userInfo, ino, {}, false));
        // 属性读取失败时无法返回可信标志。
        if (res.hasError()) {
          handle_error(req, res);
        } else {
          // 只截取接口所需的整数标志字段。
          int iflags = res->acl.iflags;
          // 按原生整数大小返回标志位。
          fuse_reply_ioctl(req, 0, &iflags, sizeof(iflags));
        }
      }
      break;
    }
    // 修改真实节点的文件标志。
    case FS_IOC_SETFLAGS: {
      // 只读用户在解析标志之前被拒绝。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      // 输入区至少要包含一个完整整数。
      if (in_bufsz < sizeof(int)) {
        fuse_reply_err(req, EINVAL);
      } else {
        // 取得调用者指定的标志位集合。
        int iflags = *(int *)in_buf;
        // 转为元数据标志类型并等待远端应用。
        auto res = co_await withRequestInfo(req, d.metaClient->setIFlags(userInfo, ino, meta::IFlags(iflags)));
        // 更新失败将服务端状态映射回内核。
        if (res.hasError()) {
          handle_error(req, res);
        } else {
          // 更新成功只确认执行结果。
          fuse_reply_ioctl(req, 0, nullptr, 0);
        }
      }
      break;
    }
    // 将文件标志转换为扩展文件系统属性结构。
    case FS_IOC_FSGETXATTR: {
      // 输出区不能容纳完整结构时先请求扩大。
      if (out_bufsz < sizeof(fsxattr)) {
        struct iovec iov = {arg, sizeof(fsxattr)};
        // 指定所需输出区后结束本次调用。
        fuse_reply_ioctl_retry(req, nullptr, 0, &iov, 1);
      } else {
        // 读取真实节点属性以获得不可变标记。
        auto res = co_await withRequestInfo(req, d.metaClient->stat(userInfo, ino, {}, false));
        // 未取得属性时不返回默认全零结构。
        if (res.hasError()) {
          handle_error(req, res);
        } else {
          // 未支持的扩展字段保持为零。
          fsxattr xattr{};
          // 仅把当前具备的不可变位转换成扩展标志。
          if (res->acl.iflags & FS_IMMUTABLE_FL) {
            xattr.fsx_xflags |= FS_XFLAG_IMMUTABLE;
          }
          // 按完整结构大小返回扩展属性。
          fuse_reply_ioctl(req, 0, &xattr, sizeof(xattr));
        }
      }
      break;
    }
    // 读取当前挂载使用的名称。
    case hf3fs::lib::fuse::HF3FS_IOC_GET_MOUNT_NAME: {
      // 没有输出区时先声明名称结构占用的字节数。
      if (!out_bufsz) {
        struct iovec iov = {arg, sizeof(hf3fs::lib::fuse::Hf3fsIoctlGetMountNameArg)};
        // 要求内核按指定地址准备输出后重试。
        fuse_reply_ioctl_retry(req, nullptr, 0, &iov, 1);
      } else {
        hf3fs::lib::fuse::Hf3fsIoctlGetMountNameArg ret;
        // 将挂载名称填入接口约定的字符数组。
        strcpy(ret.str, d.fuseMount.c_str());
        // 返回固定大小的名称结构。
        fuse_reply_ioctl(req, 0, &ret, sizeof(ret));
      }
      break;
    }
    // 报告挂载路径前缀占用的长度。
    case hf3fs::lib::fuse::HF3FS_IOC_GET_PATH_OFFSET: {
      // 首次未提供输出区时要求一个三十二位整数。
      if (!out_bufsz) {
        struct iovec iov = {arg, sizeof(uint32_t)};
        // 由内核重新准备返回偏移所需的缓冲。
        fuse_reply_ioctl_retry(req, nullptr, 0, &iov, 1);
      } else {
        // 使用挂载点本身的长度作为路径偏移。
        uint32_t offset = d.fuseMountpoint.size();
        // 返回供调用方截取相对路径的偏移值。
        fuse_reply_ioctl(req, 0, &offset, sizeof(offset));
      }
      break;
    }
    // 通过文件系统魔数识别当前挂载。
    case hf3fs::lib::fuse::HF3FS_IOC_GET_MAGIC_NUM: {
      // 缺少输出区时先请求容纳固定宽度标识的空间。
      if (!out_bufsz) {
        struct iovec iov = {arg, sizeof(uint32_t)};
        XLOGF(INFO, "HF3FS_IOC_GET_MAGIC_NUM !out_bufsz");
        // 发送重试描述，当前调用不再返回魔数。
        fuse_reply_ioctl_retry(req, nullptr, 0, &iov, 1);
      } else {
        // 返回项目定义的超级块标识。
        uint32_t magic = HF3FS_SUPER_MAGIC;
        fuse_reply_ioctl(req, 0, &magic, sizeof(magic));
      }
      break;
    }
    // 报告挂载端支持的控制接口版本。
    case hf3fs::lib::fuse::HF3FS_IOC_GET_IOCTL_VERSION: {
      // add a get version ioctl, application can check ioctl cmd is supported or not
      // 首轮未提供输出区时请求版本字段空间。
      if (!out_bufsz) {
        struct iovec iov = {arg, sizeof(uint32_t)};
        // 让内核按三十二位字段准备下一次调用。
        fuse_reply_ioctl_retry(req, nullptr, 0, &iov, 1);
      } else {
        // 此实现固定报告第一版接口。
        uint32_t version = 1;
        fuse_reply_ioctl(req, 0, &version, sizeof(version));
      }
      break;
    }
    // 从当前节点反查路径并递归删除。
    case hf3fs::lib::fuse::HF3FS_IOC_RECURSIVE_RM: {
      // 只读用户禁止进入递归删除路径。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      // 统计范围覆盖路径解析和实际删除两个步骤。
      auto guard = recordRemoval("ioctl_recursive_rm", userInfo.uid.toUnderType());
      // 用同一个请求上下文串联两次元数据操作。
      auto res = co_await withRequestInfo(req, [this, &userInfo, ino]() -> CoTryTask<void> {
        // 先把目标编号解析成服务端可识别的真实路径。
        auto res = co_await d.metaClient->getRealPath(userInfo, ino, std::nullopt, true);
        // 解析失败时不能构造删除目标。
        if (res.hasError()) {
          co_return makeError(res.error());
        }
        // 从文件系统根开始按解析路径递归删除。
        co_return co_await d.metaClient->remove(userInfo, InodeId::root(), *res, true);
      }());
      // 任一步失败均以实际错误结束本次统计和应答。
      if (res.hasError()) {
        guard.reportWithCode(res.error().code());
        handle_error(req, res);
      } else {
        // 元数据删除完成后返回成功状态。
        fuse_reply_ioctl(req, 0, nullptr, 0);
        guard.succ();
      }
      break;
    }
    // 为驻留文件允许后续数据同步采用延迟末端策略。
    case hf3fs::lib::fuse::HF3FS_IOC_ENABLE_LAZY_EOF: {
      // 该开关不接受任何输入或输出载荷。
      if (in_bufsz != 0 || out_bufsz != 0) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 只读用户不能改变文件的同步策略。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        co_return;
      }
      // Directory ioctls carry DirHandle, not FileHandle.
      // 排除目录句柄以及没有打开实例的请求。
      if ((flags & FUSE_IOCTL_DIR) || !fi || !fi->fh) {
        fuse_reply_err(req, EBADF);
        co_return;
      }
      // 只有确认是文件后才解释打开指针。
      auto *handle = reinterpret_cast<FileHandle *>(fi->fh);
      // 要求真实普通文件且当前打开持有写租约。
      if (!handle->rcinode || !handle->writeLease || !handle->rcinode->inode.load()->inode.isFile()) {
        fuse_reply_err(req, EBADF);
        co_return;
      }
      // This only selects a per-file client policy. Later DataSyncs carry it to
      // Meta, which owns the persistent state and may decline it.
      // 同一驻留节点的其他句柄也能使用此许可，服务端仍可在数据同步时拒绝延迟更新。
      handle->rcinode->allowLazyEof.store(true, std::memory_order_relaxed);
      // 只确认许可已设置。
      fuse_reply_ioctl(req, 0, nullptr, 0);
      co_return;
    }
    // 强制重新同步文件长度，不沿用普通干净检查。
    case hf3fs::lib::fuse::HF3FS_IOC_FSYNC: {
      // 只读用户不能触发此强制提交。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      auto userInfo = d.requestUserInfo(req);
      // 在同步期间保留查找到的节点引用。
      auto pi = co_await inodeOf(ino);
      // 仅驻留普通文件会强制同步，缺少节点或类型不符时也允许下方回复成功。
      auto res = co_await flushAndSync(req, linux_ino(ino), false, SyncType::ForceFsync, nullptr);
      // 即使同步失败也通知内核重新获取属性。
      notify_inval_inode(ino);
      // 只有辅助函数尚未回复错误时才发送成功应答。
      if (res) {
        fuse_reply_ioctl(req, 0, nullptr, 0);
      }
      break;
    }
    // 从控制参数指定的父目录和名称创建硬链接。
    case hf3fs::lib::fuse::HF3FS_IOC_HARDLINK: {
      // 创建新名称需要可写权限。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      // 参数中的编号是新父目录，当前请求编号是源节点。
      auto newParent = InodeId(((hf3fs::lib::fuse::Hf3fsIoctlHardlinkArg *)in_buf)->ino);
      // 名称指针借用协程持有的输入数组。
      const char *name = ((hf3fs::lib::fuse::Hf3fsIoctlHardlinkArg *)in_buf)->str;
      // str is not guaranteed to be NUL terminated within the struct
      // 扫描范围限制在固定名称字段内。
      auto nameLen = strnlen(name, sizeof(hf3fs::lib::fuse::Hf3fsIoctlHardlinkArg::str));
      // 按有效名称长度构造路径并提交硬链接。
      auto res = co_await withRequestInfo(
          req,
          d.metaClient->hardLink(userInfo, ino, std::nullopt, newParent, Path(std::string(name, nameLen)), false));
      // 创建失败直接转交错误。
      if (res.hasError()) {
        handle_error(req, res);
      } else {
        // 控制调用只返回状态，不向内核新增查找引用。
        fuse_reply_ioctl(req, 0, nullptr, 0);
      }
      break;
    }
    // 将打洞区间转换成按块删除请求，已有成功批次不回滚。
    case hf3fs::lib::fuse::HF3FS_IOC_PUNCH_HOLE: {
      // 只读身份不能删除数据块。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      // 输入结构内含区间数以及对应的起止偏移数组。
      auto arg = (hf3fs::lib::fuse::Hf3fsIoctlPunchHoleArg *)in_buf;
      // 先限制区间数，避免越过固定数组。
      if (arg->n < 0 || arg->n > HF3FS_IOCTL_PUNCH_HOLE_MAX) {
        fuse_reply_err(req, EINVAL);
        break;
      }
      // 取得当前节点的文件布局快照。
      auto pi = co_await inodeOf(ino);
      auto inode = pi->inode.load()->inode;
      auto file = inode.asFile();
      // 以文件布局块大小同时作为对齐要求和遍历步长。
      auto chunkSize = file.layout.chunkSize;
      // Reject unaligned ranges before removing anything.
      // 发送任何删除前先遍历全部区间校验边界。
      for (int i = 0; i < arg->n; i++) {
        // 起止任一不对齐都拒绝，避免误删相邻有效数据。
        if (arg->start[i] % chunkSize != 0 || arg->end[i] % chunkSize != 0) {
          fuse_reply_err(req, EINVAL);
          co_return;
        }
      }
      // Exact single-chunk removes go through the storage client's update path, which shares the
      // write concurrency limits with regular writes. Send them in sequential rounds of at most
      // punch_hole_batch_chunks to bound each round's outstanding removes; 0 sends them all in one
      // round. A failed round stops the punch with earlier rounds already removed; punching is
      // idempotent, so callers can retry.
      // 每批块数为零表示汇总所有区间后一次提交。
      const size_t batchChunks = d.config->punch_hole_batch_chunks();
      // 暂存尚未发送的单块删除操作。
      std::vector<storage::client::RemoveChunksOp> removeOps;
      // 配置批次上限时提前预留相应槽位。
      if (batchChunks != 0) {
        removeOps.reserve(batchChunks);
      }
      // Replies to req and returns false on failure.
      // 每批完成后同时检查调用结果和每个删除操作的状态。
      auto removeBatch = [&]() -> CoTask<bool> {
        // 等待存储客户端完成本批删除。
        auto res = co_await withRequestInfo(req, d.storageClient->removeChunks(removeOps, userInfo));
        // 整批失败由该协程应答，外层不得重复回复。
        if (res.hasError()) {
          handle_error(req, res);
          co_return false;
        }
        // 批调用成功仍需逐块核对，部分块可能已删除。
        for (auto &op : removeOps) {
          // 任一块失败就终止后续批次并报告输入输出错误。
          if (!op.status().isOK()) {
            XLOGF(ERR,
                  "punch hole of {} failed to remove {} on {}: {}",
                  ino,
                  op.range.begin,
                  op.chainId(),
                  op.status());
            fuse_reply_err(req, EIO);
            co_return false;
          }
        }
        // 全批成功后清空操作数组，复用容量构造下一批。
        removeOps.clear();
        co_return true;
      };
      // 以同一份管理服务路由快照计算本次各块所在链。
      auto routingInfo = d.mgmtdClient->getRoutingInfo();
      // 按输入次序展开各个已对齐区间。
      for (int i = 0; i < arg->n; i++) {
        // 从起点逐块推进到不含末端的边界，空区间不会生成操作。
        for (size_t off = arg->start[i]; off < arg->end[i]; off += chunkSize) {
          // 按文件布局和当前偏移查找负责的复制链。
          auto chainId = file.getChainId(inode, off, *routingInfo->raw());
          // 链映射失败无法继续，先前已提交批次仍然有效。
          if (chainId.hasError()) {
            handle_error(req, chainId);
            co_return;
          }
          // 将文件编号和块偏移转换为存储块编号。
          auto chunkId = file.getChunkId(ino, off);
          // 块编号生成失败立即回复，未提交批次随作用域释放。
          if (chunkId.hasError()) {
            handle_error(req, chunkId);
            co_return;
          }
          // 构造恰好覆盖当前块的删除范围。
          storage::ChunkId begin(*chunkId);
          auto end = begin.rangeEndForCurrentChunk();
          // 将链编号及范围交给客户端构造删除操作。
          removeOps.push_back(d.storageClient->createRemoveOp(*chainId, std::move(begin), std::move(end)));
          // 达到非零上限就等待本批完成再继续，失败立即停止。
          if (batchChunks != 0 && removeOps.size() == batchChunks && !co_await removeBatch()) {
            co_return;
          }
        }
      }
      // 最后处理不足一批的剩余块，零上限模式也在这里提交。
      if (!removeOps.empty() && !co_await removeBatch()) {
        co_return;
      }
      // 全部生成的删除操作成功后才确认打洞完成。
      fuse_reply_ioctl(req, 0, nullptr, 0);
      break;
    }
    // 按控制结构指定的双方父目录及名称移动条目。
    case hf3fs::lib::fuse::HF3FS_IOC_MOVE: {
      // 移动或移入回收站都要求可写用户。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      // 仅接受布局大小完全一致的移动参数。
      if (in_bufsz != sizeof(hf3fs::lib::fuse::Hf3fsIoctlMove)) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 输入缓冲在协程内保持有效，下面分别提取双方位置。
      auto move = (const hf3fs::lib::fuse::Hf3fsIoctlMove *)(in_buf);
      // 将源父目录编号还原，并在固定长度内读取源名称。
      auto srcParent = real_ino(move->srcParent);
      auto srcName = Path(getCString(move->srcName, NAME_MAX));
      // 对目标父目录和目标名称执行同样的转换。
      auto dstParent = real_ino(move->dstParent);
      auto dstName = Path(getCString(move->dstName, NAME_MAX));
      // 保留调用方指定的移入回收站选项。
      auto moveToTrash = move->moveToTrash;
      // 要求命令绑定目录与参数声称的源父目录一致。
      if (srcParent != ino) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 双方名称均不能再包含父路径。
      if (srcName.has_parent_path() || dstName.has_parent_path()) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 按普通移动和移入回收站区分操作统计。
      auto guard = recordRemoval(moveToTrash ? "ioctl_move_trash" : "ioctl_move", userInfo.uid.toUnderType());
      // 将两个目录位置及回收站选择一并提交元数据服务。
      auto res =
          co_await withRequestInfo(req,
                                   d.metaClient->rename(userInfo, srcParent, srcName, dstParent, dstName, moveToTrash));
      // 移动失败由当前协程记录状态并立即回复。
      if (res.hasError()) {
        guard.reportWithCode(res.error().code());
        handle_error(req, res);
        co_return;
      }
      // 成功后把应答责任和统计守卫一起移入通知任务。
      d.notifier.add([srcParent, dstParent, srcName, dstName, req, guard = std::move(guard)]() mutable {
        // 先失效旧名称，再清除目标位置可能缓存的旧映射。
        notify_inval_entry(srcParent, srcName.string());
        notify_inval_entry(dstParent, dstName.string());
        // 两个通知调用结束后才回复控制请求。
        fuse_reply_ioctl(req, 0, nullptr, 0);
        // 异步任务负责结束本次移动的成功统计。
        guard.succ();
      });
      break;
    }
    // 按绑定目录下的单个名称执行普通或递归删除。
    case hf3fs::lib::fuse::HF3FS_IOC_REMOVE: {
      // 只读用户不能发起删除命令。
      if (d.userConfig.readonly(userInfo)) {
        fuse_reply_err(req, EROFS);
        break;
      }
      // 结构大小不符时不能解释后续字段。
      if (in_bufsz != sizeof(hf3fs::lib::fuse::Hf3fsIoctlRemove)) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 输入布局已核对，可读取父编号、名称和递归选项。
      auto remove = (const hf3fs::lib::fuse::Hf3fsIoctlRemove *)(in_buf);
      // 还原父编号并按字段上限提取名称。
      auto parent = real_ino(remove->parent);
      auto name = Path(getCString(remove->name, NAME_MAX));
      // 是否递归由调用方显式指定。
      auto recursive = remove->recursive;
      // 禁止借当前目录的命令操作另一个父目录。
      if (parent != ino) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 名称必须是本级条目，不能携带额外父路径。
      if (name.has_parent_path()) {
        fuse_reply_err(req, EINVAL);
        co_return;
      }
      // 按递归选项选择对应的删除统计。
      auto guard = recordRemoval(recursive ? "ioctl_remove_recursive" : "ioctl_remove", userInfo.uid.toUnderType());
      // 等待元数据服务按指定范围删除名称。
      auto res = co_await withRequestInfo(req, d.metaClient->remove(userInfo, parent, name, recursive));
      // 删除失败由本协程回复，不安排后续成功通知。
      if (res.hasError()) {
        guard.reportWithCode(res.error().code());
        handle_error(req, res);
        co_return;
      }
      // 按值保存名称并把统计守卫与请求移交通知任务。
      d.notifier.add([parent, name, req, guard = std::move(guard)]() mutable {
        // 先通知内核撤销已删除的目录项。
        notify_inval_entry(parent, name.string());
        // 通知调用返回后才应答成功。
        fuse_reply_ioctl(req, 0, nullptr, 0);
        // 在同一任务中结束成功统计。
        guard.succ();
      });
      break;
    }
    // 未被任何分派分支识别的命令返回参数错误。
    default:
      fuse_reply_err(req, EINVAL);
  }
}

// 按句柄快照返回名称和类型，普通枚举不增加内核查找引用。
CoTask<void> AsyncFuse::handleReaddir(fuse_req_t req,
                                      fuse_ino_t fino,
                                      size_t size,
                                      off_t off,
                                      std::optional<struct fuse_file_info> fi) {
  // 续读位置在条目下标之外额外保留两个偏移值。
  static constexpr off_t kOffsetBegin = 2;
  // 仅对超过保留值的续读偏移做逆转换。
  if (off > kOffsetBegin) {
    off -= kOffsetBegin;
  }
  auto ino = real_ino(fino);

  // 以打开实例编号区分同一目录的独立游标。
  auto did = ((DirHandle *)fi->fh)->dirId;

  XLOGF(OP_LOG_LEVEL,
        "hf3fs_readdir(ino={}, size={}, off={}, fh={}, pid={})",
        ino,
        size,
        off,
        did,
        fuse_req_ctx(req)->pid);
  record("readdir", getRequestContext(req).uid);

  // 依据当前请求身份列举允许访问的内容。
  auto userInfo = d.requestUserInfo(req);

  // a virtual dir (tag-dispatched) or a real dir claimed by content:
  // its listing snapshot lives on the dir handle itself, taken on the first
  // call and paged through by offset continuations of either readdir flavor
  // 按目录内容归属选择虚拟快照或真实分页状态。
  auto disp = co_await dirContentNodeOf(ino);
  // 未分配的虚拟目录也不能把编号交给元数据服务。
  if (disp.node || disp.virtId) {
    // 句柄保存普通枚举与带属性枚举共享的虚拟快照。
    auto *dh = (DirHandle *)fi->fh;
    // 首次读取才生成快照，后续偏移在同一列表中解释。
    auto snapshot = co_await ensureVirtEntries(req, *dh, ino, disp.node, userInfo);
    // 空指针表示获取失败且已应答，有效空目录则持有空数组。
    if (!snapshot) {
      co_return;  // error already replied
    }

    // 持有快照期间可以稳定地按下标访问名称和属性。
    const auto &entries = *snapshot;
    // 剩余容量按字节计算，与条目数量无关。
    auto rem = size;
    // 应答空间不超过内核指定的总长度。
    auto buf = std::make_unique<char[]>(size);
    auto p = buf.get();
    // 从恢复的下标开始逐项编码，末尾自然返回空缓冲。
    for (auto i = off; (size_t)i < entries.size(); i++) {
      const auto &ent = entries[i];
      struct stat st;
      // 清空未用字段，仅向普通目录项提供编号和模式。
      memset(&st, 0, sizeof(st));
      // 虚拟节点编号也要转换为挂载端编号。
      st.st_ino = linux_ino(ent.attrs.id);
      st.st_mode = ent.attrs.mode;
      // 将下一项下标加上保留偏移，作为当前记录的续读位置。
      auto entsize = fuse_add_direntry(req, p, rem, ent.name.c_str(), &st, i + 1 + kOffsetBegin);
      // 记录放不下就停止，不能把半条记录计入本次应答。
      if (entsize > rem) {
        break;
      }
      // 仅对完整条目推进输出指针并扣减容量。
      p += entsize;
      rem -= entsize;
    }
    // 按已编码字节数回复，缓冲随协程退出回收。
    fuse_reply_buf(req, buf.get(), size - rem);
    co_return;
  }

  // a real dir: entries are materialized from the meta service a page at a
  // time, only as far as this offset reaches, and kept on the dir handle so an
  // offset continuation pages through the same listing
  // 为当前偏移按需拉取真实目录页，沿用句柄此前的游标。
  auto state = co_await ensureReaddirState(req, did, ino, userInfo, off);
  // 分页请求失败已应答，禁止再返回空目录。
  if (!state) {
    co_return;  // error already replied
  }

  // hold the handle's lock for the whole reply: a concurrent request on the same
  // handle must not append to entries while this one indexes them
  // 重新持有句柄状态锁，防止并发补页使条目引用失效。
  auto replyLock = co_await state->mutex.co_scoped_lock();

  // 初始化当前应答可用的字节预算。
  auto rem = size;
  auto buf = std::make_unique<char[]>(size);
  auto p = buf.get();

  // 在状态锁内借用可能随补页而增长的数组。
  const auto &entries = state->entries;

  // 只遍历当前已物化的条目，后续页面由下次续读触发。
  for (auto i = off; (size_t)i < entries.size(); i++) {
    const auto &ent = entries[i];

    struct stat st;
    // 只提供目录枚举需要的节点号和类型。
    memset(&st, 0, sizeof(st));
    st.st_ino = linux_ino(ent.id);
    // 轻量目录项缺少子类型时允许报告未知类型。
    st.st_mode = entryTypeMode(ent);

    // 按名称实际长度编码，并留下与虚拟目录一致的续读偏移。
    auto entsize = fuse_add_direntry(req, p, rem, ent.name.data(), &st, i + 1 + kOffsetBegin);
    // 放不下的当前项由下一次读取从原下标继续。
    if (entsize > rem) {
      break;
    }
    // 推进指针并从剩余预算扣除含对齐的记录大小。
    p += entsize;
    rem -= entsize;
  }

  // 仅返回完整记录占用的字节，不交付未填充的空间。
  fuse_reply_buf(req, buf.get(), size - rem);
}

// 带属性枚举为有效应答登记查找引用，未交付的引用必须撤销。
CoTask<void> AsyncFuse::handleReaddirplus(fuse_req_t req,
                                          fuse_ino_t fino,
                                          size_t size,
                                          off_t off,
                                          std::optional<struct fuse_file_info> fi) {
  // 与普通枚举共用偏移编码，便于同一句柄切换读取方式。
  static constexpr off_t kOffsetBegin = 2;
  // 超过保留值时还原下一条记录的数组下标。
  if (off > kOffsetBegin) {
    off -= kOffsetBegin;
  }
  auto ino = real_ino(fino);

  // 读取本次打开的唯一编号以复用已取目录页。
  auto did = ((DirHandle *)fi->fh)->dirId;

  XLOGF(OP_LOG_LEVEL,
        "hf3fs_readdirplus(ino={}, size={}, off={}, fh={}, pid={})",
        ino,
        size,
        off,
        did,
        fuse_req_ctx(req)->pid);
  record("readdirplus", getRequestContext(req).uid);

  // 当前用户决定可见属性及缓存有效期。
  auto userInfo = d.requestUserInfo(req);

  // a virtual dir (tag-dispatched) or a real dir claimed by content:
  // Keep the directory's name/id snapshot, but fetch current attributes for
  // this page. getChildrenAttrs owns the delivery credits until a successful reply
  // transfers them to the kernel (VirtNode.h accounting contract). Replies
  // cache attributes while entry_timeout 0 forces names to be revalidated.
  // 按内容归属分派，真实对象目录也可能由虚拟节点提供条目。
  auto disp = co_await dirContentNodeOf(ino);
  // 虚拟编号即使无节点接管也走本地快照逻辑。
  if (disp.node || disp.virtId) {
    // 从打开句柄找回首次列举保存的名称集合。
    auto *dh = (DirHandle *)fi->fh;
    // 与普通枚举共享同一虚拟快照，避免续读时名称重排。
    auto snapshot = co_await ensureVirtEntries(req, *dh, ino, disp.node, userInfo);
    // 获取快照失败已回复，当前协程不再打包。
    if (!snapshot) {
      co_return;  // error already replied
    }

    // 冻结本次索引使用的条目序列。
    const auto &entries = *snapshot;
    // 按内核给出的字节容量分配应答缓冲。
    auto rem = size;
    auto buf = std::make_unique<char[]>(size);
    auto p = buf.get();

    // Select the entire page before acquiring credits. Directory entry size
    // depends only on the name, so fresh attributes cannot change what fits.
    // 以首个尚未选中的下标表示本页右边界。
    size_t last = off;
    // 独立累计预估编码字节数，此时尚未申请子项引用。
    size_t pageSize = 0;
    // 先找出能完整放入应答的条目范围。
    while (last < entries.size()) {
      // 用空输出区询问底层编码器此名称的实际记录大小。
      auto entsize = fuse_add_direntry_plus(req, nullptr, 0, entries[last].name.c_str(), nullptr, 0);
      // 超过剩余空间就停止，不为放不下的项申请引用。
      if (entsize > size - pageSize) {
        break;
      }
      // 计入当前记录后再推进排他末端。
      pageSize += entsize;
      ++last;
    }

    // 没有任何完整条目时直接回空，也避免对空目录调用服务节点。
    if (last == (size_t)off) {
      fuse_reply_buf(req, nullptr, 0);
      co_return;
    }
    // 按快照次序收集本页子节点编号。
    std::vector<InodeId> ids;
    // 预留恰好对应本页条目数的空间。
    ids.reserve(last - off);
    // 只请求本次能够返回的区间。
    for (size_t i = off; i < last; ++i) {
      ids.push_back(entries[i].attrs.id);
    }
    // 批量取属性并为成功项暂持查找引用，等待应答结果决定归属。
    auto batch = co_await withRequestInfo(req, disp.node->getChildrenAttrs(ids, userInfo, /*retain=*/true));
    // 批量查询失败时不发目录数据。
    if (batch.hasError()) {
      handle_error(req, batch);
      co_return;
    }
    // 返回槽数不符会导致名称与属性错配，整批按输入输出错误结束。
    if (batch->attrs.size() != ids.size()) {
      XLOGF(DFATAL, "virtual getChildrenAttrs returned {} results for {} ids", batch->attrs.size(), ids.size());
      fuse_reply_err(req, EIO);
      co_return;
    }

    // 按快照顺序编码，批结果下标从本页起点重新计数。
    for (size_t i = off; i < last; ++i) {
      const auto &ent = entries[i];
      // 初始节点号为零，缺少属性时保持无查找引用语义。
      struct fuse_entry_param e {};
      // 仅有有效属性的槽才生成完整目录项。
      if (const auto &attrs = batch->attrs[i - off]) {
        // 链接采用专用属性期限，其他类型使用用户默认期限。
        init_entry(&e,
                   attrs->isSymlink() ? d.userConfig.getConfig(userInfo).symlink_timeout()
                                      : d.userConfig.getConfig(userInfo).attr_timeout(),
                   0);
        // 填入服务节点给出的具体属性和可选期限。
        fillVirtEntry(&e, *attrs);
        // 虚拟名称始终要求重新校验，强制覆盖节点自带的名称期限。
        e.entry_timeout = 0;  // override any node-specific entry timeout
      } else {
        // The inode vanished or its old binding is no longer published.
        // Preserve d_ino/d_type, but nodeid 0 publishes no attrs or credit.
        // 属性缺失仍可返回快照中的编号和类型，但不设置查找节点号。
        e.attr.st_ino = linux_ino(ent.attrs.id);
        e.attr.st_mode = ent.attrs.mode;
      }
      // 将本条属性和下次续读位置写入输出区。
      auto entsize = fuse_add_direntry_plus(req, p, rem, ent.name.c_str(), &e, i + 1 + kOffsetBegin);
      // 实际编码超出预估时整批失败，不交付部分引用。
      if (entsize > rem) {
        XLOGF(DFATAL, "pre-sized virtual readdirplus page does not fit");
        // 批对象退出时会自动回收所有尚未移交的引用。
        fuse_reply_err(req, EIO);
        co_return;  // no reply was delivered; return every batch credit
      }
      // 每编码一条完整记录才推进指针和剩余容量。
      p += entsize;
      rem -= entsize;
    }
    // -ENOENT is normal when a request is interrupted or the connection
    // aborts. libfuse frees req even on failure; do not access it again.
    // 以底层应答返回值判定内核是否实际接收本批引用。
    const auto replyResult = fuse_reply_buf(req, buf.get(), size - rem);
    // 只有发送成功才能把后续遗忘责任交给内核。
    if (replyResult == 0) {
      // 解除批对象的自动归还动作，等待内核日后发出遗忘。
      batch->transferToKernel();
    // 请求消失时静默回收，其他发送错误还会记录日志。
    } else if (replyResult != -ENOENT) {
      XLOGF(ERR, "virtual readdirplus reply failed: ino {}, offset {}, error {}", ino, off, -replyResult);
    }
    co_return;
  }

  // a real dir: entries are materialized from the meta service a page at a
  // time; each offset continuation extends the same listing on the dir handle
  // rather than taking a whole-directory snapshot on the first call
  // 增量模式只补到当前下标可读，关闭增量模式则先拉到目录末尾。
  auto state = co_await ensureReaddirState(req, did, ino, userInfo, off);
  // 拉页失败已发送错误，不再构造目录结果。
  if (!state) {
    co_return;  // error already replied
  }

  // hold the handle's lock for the whole reply: a concurrent request on the same
  // handle must not append to entries while this one sizes and indexes them
  // 持句柄状态锁跨越属性查询与编码，防止并发追加改变索引。
  auto replyLock = co_await state->mutex.co_scoped_lock();

  // 以本次内核请求容量初始化输出区。
  auto rem = size;
  auto buf = std::make_unique<char[]>(size);
  auto p = buf.get();

  // 所有预估和实际打包都使用同一条目序列。
  const auto &entries = state->entries;

  // how many readdirplus entries from `from` fit a reply of `size` bytes
  // 根据名称长度和协议对齐计算本次可容纳的排他末端。
  auto fit = [&](size_t from) {
    // 从请求指定下标开始，不重新扫描已返回的前缀。
    size_t end = from;
    int64_t cursize = 0;
    // 在当前已经拉取的页范围内尝试增加条目。
    while (end < entries.size()) {
      // 记录长度包含带属性目录项固定头、名称和对齐填充。
      auto entsize = FUSE_DIRENT_ALIGN(FUSE_NAME_OFFSET_DIRENTPLUS + entries[end].name.size());
      // 此处采用严格小于限制，恰好填满时也不纳入当前项。
      if (cursize + entsize >= size) break;
      // 仅在通过容量检查后累计并推进。
      cursize += entsize;
      end++;
    }
    return end;
  };

  // the lock held above makes the slice stable: nothing appends while we size
  // and index it
  // 以可容纳的范围限制后续批量属性请求规模。
  size_t last = fit(off);

  // 一次取得用于本批回复的用户缓存参数。
  const auto &config = d.userConfig.getConfig(userInfo);
  // 普通属性和名称分别计算有效期，符号链接另有专用期限。
  const auto attrTimeout = config.attr_timeout();
  const auto entryTimeout = config.entry_timeout();
  const auto symlinkTimeout = config.symlink_timeout();
  // 名称有效期从原目录页请求时算起，按编号取属性不会续期。
  auto remainingTimeout = [&](size_t index, SteadyTime now) {
    return state->remainingEntryTimeout(index, entries[index].isSymlink() ? symlinkTimeout : entryTimeout, now);
  };

  // 每个拟返回项保留一个可空槽，缺少属性仍可提供名称。
  std::vector<std::optional<Inode>> realInodes(last - off);
  // 单独收集需要向远端取属性的真实编号。
  std::vector<InodeId> queryIds;
  // 保存查询槽到应答槽的对应关系，跳过项不能打乱结果顺序。
  std::vector<size_t> queryIndexes;
  queryIds.reserve(realInodes.size());
  queryIndexes.reserve(realInodes.size());
  // 以同一时刻判断本批哪些名称仍然有效。
  auto timestamp = SteadyClock::now();
  // 遍历已选区间，按虚拟入口和名称剩余寿命筛选。
  for (size_t i = off; i < last; i++) {
    // 根下预置的虚拟目录使用本地节点，不发送给元数据服务。
    if (entries[i].id.isVirt()) {
      realInodes[i - off] = virtDirInode;
    // 名称已过期时即使能查到旧编号也不能证明名称仍指向它。
    } else if (remainingTimeout(i, timestamp) > 0) {
      // Fetching the old inode cannot revalidate an expired name from this handle.
      // 把仍需查询的编号与本页相对下标成对保存。
      queryIds.push_back(entries[i].id);
      queryIndexes.push_back(i - off);
    }
  }
  // 没有可查询名称时省去批量请求。
  if (!queryIds.empty()) {
    // 只按筛选后的真实编号批量取属性。
    auto queryRet = co_await withRequestInfo(req, d.metaClient->batchStat(userInfo, std::move(queryIds)));
    // 整批失败时还没有为应答登记本地引用。
    if (queryRet.hasError()) {
      handle_error(req, queryRet);
      co_return;
    }
    // 数量不一致时无法安全匹配名称，返回输入输出错误。
    if (queryRet->size() != queryIndexes.size()) {
      XLOGF(DFATAL, "batchStat returned {} results for {} ids", queryRet->size(), queryIndexes.size());
      fuse_reply_err(req, EIO);
      co_return;
    }
    // 按保存的相对下标逐项还原原有顺序。
    for (size_t i = 0; i < queryIndexes.size(); ++i) {
      // 移入对应槽，保留服务端返回的空属性状态。
      realInodes[queryIndexes[i]] = std::move((*queryRet)[i]);
    }
  }

  // 为所有拟交付条目准备独立的应答结构。
  std::vector<fuse_entry_param> replies(realInodes.size());
  // 单独跟踪已增加引用的槽，即使稍后应答编号被清零也可回滚。
  std::vector<bool> credited(realInodes.size(), false);
  // 先完成全部可能挂起的节点登记，再统一计算发送时的剩余期限。
  for (size_t i = off; i < last; i++) {
    // 用页内相对下标访问结果与引用标记。
    auto idx = i - off;
    auto &e = replies[idx];
    const auto &ent = entries[i];
    // 只有属性可用且特殊文件满足内核权限检查要求才提供完整结果。
    if (realInodes[idx] && (!realInodes[idx]->isSpecial() || d.kernelChecksPermission)) {
      // 先设属性期限，名称期限留到真正发送前再算。
      init_entry(&e, realInodes[idx]->isSymlink() ? symlinkTimeout : attrTimeout, 0);
      // 预先登记查找引用并按名称刷新文件的免会话标记。
      co_await add_named_entry(*realInodes[idx], &e, timestamp, ent.name);
      // 只记录实际加入真实节点表的引用，虚拟入口无需扣回。
      credited[idx] = e.ino && !ent.id.isVirt();
    } else {
      // Expired names, missing inodes and special files a mount can't guard (see handleLookup)
      // publish neither attributes nor lookup credit.
      // 无完整属性时只返回目录项编号和类型，保持查找编号为零。
      e.attr.st_ino = linux_ino(ent.id);
      e.attr.st_mode = entryTypeMode(ent);
    }
  }

  // Entry registration can suspend. Age every name only after it finishes, then
  // encode and reply without another suspension. Return expired credits afterwards.
  // 所有异步登记完成后重新采样，等待时间也要从名称期限扣除。
  auto replyTime = SteadyClock::now();
  // 默认全部记录能装下，实际编码时再次校验。
  bool fits = true;
  // 逐项施加最终期限并写入连续应答缓冲。
  for (size_t i = off; i < last; i++) {
    auto &e = replies[i - off];
    const auto &ent = entries[i];
    // 名称在等待中到期时清零查找编号，稍后归还预留引用。
    state->applyEntryTimeout(i, ent.isSymlink() ? symlinkTimeout : entryTimeout, replyTime, e);
    // 编码最终属性及下一条记录的续读偏移。
    auto entsize = fuse_add_direntry_plus(req, p, rem, ent.name.c_str(), &e, i + 1 + kOffsetBegin);
    // 实际记录超出剩余容量则整批不能交付。
    if (entsize > rem) {
      // 标记整批失败，统一走后续引用回滚。
      fits = false;
      break;
    }
    // 成功写入后推进缓冲位置并扣除字节数。
    p += entsize;
    rem -= entsize;
  }

  // 默认为发送失败，编码不完整时所有预留引用都要撤回。
  int replyResult = -EIO;
  // 只有全部装下才发送数据缓冲。
  if (fits) {
    // 记录实际交付结果，决定哪些引用由内核接管。
    replyResult = fuse_reply_buf(req, buf.get(), size - rem);
  } else {
    XLOGF(DFATAL, "pre-sized real readdirplus page does not fit");
    // 编码与预估不符时只回复一次错误。
    fuse_reply_err(req, EIO);
  }
  // A nonzero nodeid transfers its reserved lookup credit only on successful delivery.
  // req has been freed by libfuse; cleanup only accesses the retained page and inode table.
  // 无论应答是否成功，都逐项检查预留引用是否真正交付。
  for (size_t i = off; i < last; i++) {
    auto idx = i - off;
    // 整批发送失败或该项超期降为普通项时都需要扣回引用。
    if (credited[idx] && (replyResult != 0 || replies[idx].ino == 0)) {
      // 每个未交付的真实项只撤销本次增加的一次查找。
      co_await remove_entry(entries[i].id, 1);
    }
  }
}

#ifndef FUSE_READ_ONLY
// 将支持的扩展属性写入转换为目录锁操作或文件物理大小设置。
CoTask<void> AsyncFuse::handleSetxattr(fuse_req_t req,
                                       fuse_ino_t fino,
                                       const std::string cname,
                                       std::vector<char> cvalue,
                                       int /* flags */) {
  auto ino = real_ino(fino);
  // 名称视图借用协程保存的字符串。
  auto name = folly::StringPiece(cname);
  // 值按显式长度读取，不依赖调用者添加终止符。
  auto value = folly::StringPiece(cvalue.data(), cvalue.size());

  XLOGF(OP_LOG_LEVEL, "hf3fs_setxattr(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("setxattr", getRequestContext(req).uid);

  // only support hf3fs.xxx
  // 仅识别项目专用的扩展属性命名空间。
  if (!name.startsWith("hf3fs.")) {
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }

  // 虚拟节点不接受此类真实元数据修改。
  if (ino.isVirt()) {  // not supported on virtual inodes
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
  // 从驻留节点判断属性能否用于当前文件类型。
  auto pi = co_await inodeOf(ino);
  // 未找到本地节点时返回不支持。
  if (!pi) {
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
  // 固定类型快照供后续分派使用。
  auto inode = pi->inode.load()->inode;

  // 对象目录标记由创建流程决定，不能通过写属性切换。
  if (name == "hf3fs.blob_dir") {
    // Directory type is fixed at creation; the marker cannot be assigned or removed.
    fuse_reply_err(req, EPERM);
    co_return;
  }

  auto userInfo = d.requestUserInfo(req);
  // 只读用户不能修改锁或物理大小。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }
  // 目录锁属性把文本值解释为操作命令。
  if (name == "hf3fs.lock" && inode.isDirectory()) {
    // 将尝试加锁、抢占、解锁和清除分别映射到服务端动作。
    static std::map<std::string, meta::LockDirectoryReq::LockAction, std::less<>> map{
        {"try_lock", meta::LockDirectoryReq::LockAction::TryLock},
        {"preempt_lock", meta::LockDirectoryReq::LockAction::PreemptLock},
        {"unlock", meta::LockDirectoryReq::LockAction::UnLock},
        {"clear", meta::LockDirectoryReq::LockAction::Clear}};
    // 按完整值匹配命令，不按前缀执行。
    auto vstr = value.str();
    // 只有预定义动作才可访问映射并发起请求。
    if (map.contains(std::string(vstr))) {
      // 在元数据服务执行目录锁操作，与本进程协程互斥锁无关。
      auto result = co_await withRequestInfo(req, d.metaClient->lockDirectory(userInfo, ino, map[vstr]));
      // 远端锁操作失败保留实际拒绝原因。
      if (!result) {
        handle_error(req, result);
        co_return;
      } else {
        // 操作完成只返回成功状态。
        fuse_reply_err(req, 0);
        co_return;
      }
    } else {
      XLOGF(ERR, "invalid value {} for hf3fs.lock, support: try_lock, preempt_lock, unlock, clear!", value);
      // 已识别锁属性但命令值未知时报告参数无效。
      fuse_reply_err(req, EINVAL);
      co_return;
    }
  // 物理大小设置仅适用于普通文件。
  } else if (name == "hf3fs.physical_size" && inode.isFile()) {
    auto vstr = value.str();
    // 用无符号整数接收待登记的物理字节数。
    auto physicalSize = uint64_t(0);
    // 将文本解析为整数，后续接口不直接接收字符串。
    auto r = scn::scan(vstr, "{:i}", physicalSize);
    // 解析失败不能把初值零当作用户指定值。
    if (!r) {
      fuse_reply_err(req, EINVAL);
      co_return;
    }
    // 更新元数据中的物理大小，文件逻辑长度不在此处截断。
    auto result = co_await withRequestInfo(req, d.metaClient->setPhysicalSize(userInfo, ino, physicalSize));
    // 远端拒绝设置时传回对应错误。
    if (!result) {
      handle_error(req, result);
      co_return;
    } else {
      // 物理大小修改成功没有额外返回数据。
      fuse_reply_err(req, 0);
      co_return;
    }
  } else {
    // 其他属性或类型组合均不支持。
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
}
#endif

// 读取受支持的扩展属性，区分探测长度与获取实际值。
CoTask<void> AsyncFuse::handleGetxattr(fuse_req_t req, fuse_ino_t fino, const std::string cname, size_t size) {
  auto ino = real_ino(fino);
  auto name = folly::StringPiece(cname);

  XLOGF(OP_LOG_LEVEL, "hf3fs_getxattr(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("getxattr", getRequestContext(req).uid);

  // 虚拟节点不经真实元数据扩展属性接口。
  if (ino.isVirt()) {  // not supported on virtual inodes
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
  // 先从节点表获取本地类型信息。
  auto pi = co_await inodeOf(ino);
  // 缺少驻留节点无法判断属性适用范围。
  if (!pi) {
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
  // 固定当前快照判断链接、目录和文件类型。
  auto inode = pi->inode.load()->inode;
  // 不跟随符号链接读取目标属性。
  if (inode.isSymlink()) {
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }

  auto userInfo = d.requestUserInfo(req);
  // 空值表示尚未找到适用属性，区别于存在但内容为空。
  auto value = std::optional<std::string>();
  // 对象目录标记可直接从本地类型快照回答。
  if (name == "hf3fs.blob_dir" && inode.isBlobDir()) {
    // This immutable metadata property is visible even when blob content is disabled.
    // 以单字节文本表示该目录已标记。
    value = "1";
  // 目录锁随远端操作变化，不能只返回旧快照。
  } else if (name == "hf3fs.lock" && inode.isDirectory()) {
    // 按编号重新读取当前目录状态。
    auto stat = co_await withRequestInfo(req, d.metaClient->stat(userInfo, ino, std::nullopt, false));
    // 查询失败不能误报成未设置锁。
    if (!stat) {
      handle_error(req, stat);
      co_return;
    }
    // 返回对象不再是目录或当前无锁时报告无此属性。
    if (!stat->isDirectory() || !stat->asDirectory().lock) {
      fuse_reply_err(req, ENODATA);
      co_return;
    }
    // 把实际锁记录序列化成文本供调用者读取。
    value = serde::toJsonString(*stat->asDirectory().lock);
  // 普通文件可查询明确记录的物理大小。
  } else if (name == "hf3fs.physical_size" && inode.isFile()) {
    // 回源读取最新可选大小，不沿用属性展示时的逻辑大小回退。
    auto stat = co_await withRequestInfo(req, d.metaClient->stat(userInfo, ino, std::nullopt, false));
    // 查询失败返回元数据错误。
    if (!stat) {
      handle_error(req, stat);
      co_return;
    }
    // 非文件或未设置物理大小时报告无数据，显式零仍有效。
    if (!stat->isFile() || !stat->asFile().physicalSize) {
      fuse_reply_err(req, ENODATA);
      co_return;
    }
    // 将物理字节数格式化为十进制文本。
    value = fmt::format("{}", *stat->asFile().physicalSize);
  }

  // 其余名称或不匹配的节点类型没有可返回属性。
  if (!value) {
    fuse_reply_err(req, ENODATA);
    co_return;
  }

  // 零容量调用只探测所需字节数。
  if (!size) {
    fuse_reply_xattr(req, value->size());
  // 缓冲不足返回范围错误，不截短属性值。
  } else if (size < value->size()) {
    fuse_reply_err(req, ERANGE);
  } else {
    // 返回有效字节，不附加字符串结尾的零字节。
    fuse_reply_buf(req, value->c_str(), value->size());
  }
}

// 列出当前可枚举的目录扩展属性，按零字节分隔名称。
CoTask<void> AsyncFuse::handleListxattr(fuse_req_t req, fuse_ino_t fino, size_t size) {
  auto ino = real_ino(fino);
  XLOGF(OP_LOG_LEVEL, "hf3fs_listxattr(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("listxattr", getRequestContext(req).uid);

  // 虚拟编号不提供扩展属性列表。
  if (ino.isVirt()) {  // not supported on virtual inodes
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
  // 读取驻留节点以决定是否需要查询目录状态。
  auto pi = co_await inodeOf(ino);
  // 缺少本地类型信息时返回不支持。
  if (!pi) {
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }
  // 持有快照副本，避免后续类型判断跨越不同快照。
  auto inode = pi->inode.load()->inode;
  // 链接不参与属性枚举。
  if (inode.isSymlink()) {
    fuse_reply_err(req, ENOTSUP);
    co_return;
  }

  auto userInfo = d.requestUserInfo(req);
  // 用有序集合去重并固定返回名称顺序。
  std::set<std::string> set;
  // 此处仅枚举目录属性，普通文件不会列出物理大小键。
  if (inode.isDirectory()) {
    // 重新获取目录属性以判定当前存在的键。
    auto stat = co_await withRequestInfo(req, d.metaClient->stat(userInfo, ino, std::nullopt, false));
    // 查询失败时不能用空列表代替。
    if (!stat) {
      handle_error(req, stat);
      co_return;
    }
    // 仅标记为对象目录时加入对应只读键。
    if (stat->isBlobDir()) {
      set.insert("hf3fs.blob_dir");
    }
    // 目录当前有锁才公开锁属性名。
    if (stat->asDirectory().lock) {
      set.insert("hf3fs.lock");
    }
  }

  // 汇总每个名称长度及其末尾的一个零字节。
  auto bytes = std::accumulate(set.begin(), set.end(), 0ull, [](auto val, auto &key) { return val + key.size() + 1; });
  // 容量为零时仅报告完整名称列表所需空间。
  if (!size) {
    fuse_reply_xattr(req, bytes);
    co_return;
  // 容量不够则返回范围错误，不拆分键名。
  } else if (size < bytes) {
    fuse_reply_err(req, ERANGE);
    co_return;
  }

  std::vector<char> buffer;
  // 按已算出的总长度预留连续缓冲。
  buffer.reserve(bytes);
  // 按集合顺序拼接每个名称。
  for (const auto &key : set) {
    buffer.insert(buffer.end(), key.begin(), key.end());
    // 每个键都独立终止，包括最后一个键。
    buffer.push_back('\0');
  }
  XLOGF_IF(FATAL, buffer.size() != bytes, "{} != {}", buffer.size(), bytes);
  // 返回完整列表，未收集到键时长度为零。
  fuse_reply_buf(req, buffer.data(), buffer.size());
}

#ifndef FUSE_READ_ONLY
// 移除扩展属性时执行对应清除操作，保留不可修改的目录标识。
CoTask<void> AsyncFuse::handleRemovexattr(fuse_req_t req, fuse_ino_t fino, const std::string cname) {
  auto ino = real_ino(fino);
  auto name = folly::StringPiece(cname);
  XLOGF(OP_LOG_LEVEL, "hf3fs_removexattr(ino={}, pid={})", ino, fuse_req_ctx(req)->pid);
  record("removexattr", getRequestContext(req).uid);

  // 虚拟编号不允许通过普通元数据接口移除属性。
  if (ino.isVirt()) {
    // ENOTSUP for blob entries (`cp -a` silently skips ENOTSUP but reports
    // EPERM), EPERM for the rest of the virtual tree (unchanged behavior)
    // 对象条目报告不支持，其他虚拟节点报告操作被禁止。
    fuse_reply_err(req, ino.isBlobEntry() ? ENOTSUP : EPERM);
    co_return;
  }
  // 获取驻留节点，检查属性所属类型。
  auto pi = co_await inodeOf(ino);
  // 找不到本地节点时拒绝移除。
  if (!pi) {
    fuse_reply_err(req, EPERM);
    co_return;
  }
  // 按快照类型判断能否继续执行。
  auto inode = pi->inode.load()->inode;
  // 符号链接不提供属性移除操作。
  if (inode.isSymlink()) {
    fuse_reply_err(req, EPERM);
    co_return;
  }

  // 禁止借移除属性取消对象目录身份。
  if (name == "hf3fs.blob_dir") {
    fuse_reply_err(req, EPERM);
    co_return;
  }

  auto userInfo = d.requestUserInfo(req);
  // 用户只读时不能清除锁或物理大小记录。
  if (d.userConfig.readonly(userInfo)) {
    fuse_reply_err(req, EROFS);
    co_return;
  }
  // 删除锁属性对应显式清除目录锁。
  if (name == "hf3fs.lock") {
    // 目标不是目录时返回目录类型错误。
    if (!inode.isDirectory()) {
      fuse_reply_err(req, ENOTDIR);
      co_return;
    }
    // 使用服务端清除动作，区别于持锁者主动解锁。
    auto result =
        co_await withRequestInfo(req,
                                 d.metaClient->lockDirectory(userInfo, ino, meta::LockDirectoryReq::LockAction::Clear));
    // 清除被拒绝时透传服务端错误。
    if (!result) {
      handle_error(req, result);
      co_return;
    } else {
      // 目录锁清除成功后结束请求。
      fuse_reply_err(req, 0);
      co_return;
    }
  }
  // 物理大小属性有独立的取消设置语义。
  if (name == "hf3fs.physical_size") {
    // 传空值移除记录，与显式设置为零区分开。
    auto result = co_await withRequestInfo(req, d.metaClient->setPhysicalSize(userInfo, ino, std::nullopt));
    // 若服务端拒绝移除则返回实际错误。
    if (!result) {
      handle_error(req, result);
      co_return;
    } else {
      // 物理大小记录已清除，回复成功。
      fuse_reply_err(req, 0);
      co_return;
    }
  } else {
    // 其余名称不允许通过此接口移除。
    fuse_reply_err(req, EPERM);
    co_return;
  }
}
#endif

}  // namespace hf3fs::fuse
