#include "FuseOps.h"

#include <algorithm>
#include <asm-generic/errno-base.h>
#include <asm-generic/errno.h>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <folly/Conv.h>
#include <folly/Range.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/Utility.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <fstream>
#include <iostream>
#include <linux/fs.h>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "FuseOpenFlags.h"
#include "FuseRequestObservation.h"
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
#include "fuse/IoRing.h"
#include "fuse_lowlevel.h"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wc99-extensions"
#pragma clang diagnostic ignored "-Wflexible-array-extensions"
#include "fuse_kernel.h"
#pragma clang diagnostic pop
#include "lib/api/fuse.h"
#include "lib/api/hf3fs.h"

namespace hf3fs::fuse {
namespace {

// 把回调借来的名称或链接目标复制到自有字符串，空指针按空串传递。
inline std::string copyStr(const char *str) { return str ? std::string(str) : std::string(); }

// 按值保存文件信息供协程使用，复制句柄数值不会复制其指向的对象。
inline std::optional<struct fuse_file_info> copyFileInfo(struct fuse_file_info *fi) {
  // 内核未提供打开信息时保留缺省状态，不能伪造一个全零句柄。
  if (!fi) return std::nullopt;
  // 在回调返回前复制标志、句柄和锁所有者等字段。
  return *fi;
}

// 按明确的字节数复制二进制输入，保留属性值和 ioctl 参数中的零字节。
inline std::vector<char> createBuf(const char *data, size_t size) { return std::vector<char>(data, data + size); }

// 只读构建仍需支持部分查询和虚拟节点控制命令。
#ifdef FUSE_READ_ONLY
// 在复制 ioctl 输入和调度协程前筛选只读构建允许的命令。
bool isReadOnlyIoctl(unsigned int cmd) {
  // Keep the read-only build fail-closed: a newly added ioctl stays blocked
  // unless it is explicitly classified here as observation/control-plane safe.
  // JSON 命令的容量编码在命令字中，按命令族识别，后续请求另带只读限制。
  if (hf3fs::lib::fuse::isHf3fsIocMetaJson(cmd)) return true;
  // 其余命令按完整编码匹配，未列出的命令一律拒绝。
  switch (cmd) {
    // 允许读取文件标志和文件系统扩展属性。
    case FS_IOC_GETFLAGS:
    case FS_IOC_FSGETXATTR:
    // 开放挂载名、路径偏移、魔数和接口版本查询。
    case hf3fs::lib::fuse::HF3FS_IOC_GET_MOUNT_NAME:
    case hf3fs::lib::fuse::HF3FS_IOC_GET_PATH_OFFSET:
    case hf3fs::lib::fuse::HF3FS_IOC_GET_MAGIC_NUM:
    case hf3fs::lib::fuse::HF3FS_IOC_GET_IOCTL_VERSION:
    // 允许为 IOR 轮询句柄关联队列，下游还会核对节点和句柄。
    case hf3fs::lib::fuse::HF3FS_IOC_IOR_POLL:
      // 命中允许项只代表可继续分发，参数仍由具体处理器校验。
      return true;
    // 未知命令没有隐式的只读许可。
    default:
      // 由 hf3fs_ioctl 在回调线程回复 EROFS。
      return false;
  }
}
#endif

// 按挂载、操作和有效用户统计回调起点到处理结束的耗时。
void recordLatency(std::string_view op, uid_t uid, SteadyTime start) {
  // 从当前挂载的客户端状态读取指标所用的路径。
  auto &d = AsyncFuse::getFuseClientsInstance();
  // 首次采样优先选重挂载前缀，未提供时固定使用实际挂载点。
  static const auto mountName = d.fuseRemountPref.value_or(d.fuseMountpoint).native();
  // 复用带挂载名标签的延迟记录器，避免每次回调重复注册。
  static monitor::LatencyRecorder opLatency("fuse.op.latency",
                                            monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // LatencyRecorder 按纳秒采样，按操作名和映射后的用户编号分组。
  opLatency.addSample(SteadyClock::now() - start,
                      monitor::TagSet{{monitor::TagKey::kInstance, std::string(op)},
                                      {monitor::TagKey::kUid, folly::to<std::string>(uid)}});
}

// 沿用回调传入的起点，队满时 enqueue 等待空位和入队后等待调度的时间都计入延迟。
CoTask<void> timed(std::string_view op, uid_t uid, SteadyTime start, CoTask<void> task) {
  // 退出作用域时记录一次，即使下层处理器因业务错误提前返回也会计时。
  SCOPE_EXIT { recordLatency(op, uid, start); };
  // 接管并等待处理任务，若任务把应答转交通知线程，计时在处理任务返回时截止。
  co_await std::move(task);
}

// 同步协商连接能力和读写上限，让后续目录项通知能查询仅过期能力。
void hf3fs_init(void *userdata, struct fuse_conn_info *conn) { AsyncFuse::getInstance().handleInit(userdata, conn); }

// 销毁时先等请求池停止，再停周期同步与通知器，避免等通知的协程失去唤醒来源。
void hf3fs_destroy(void *userdata) { AsyncFuse::getInstance().handleDestroy(userdata); }

// 接收按父目录和名称查找节点的请求，先观测到达再交给协程。
void hf3fs_lookup(fuse_req_t req, fuse_ino_t fparent, const char *name) {
  // 以回调开始时间同时作为判重分桶和延迟测量的起点。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 关闭观测时保持空值，回复路径仍能复用同一处理器。
  std::optional<MetadataRequestObserver::Ticket> ticket;
  // 只有挂载初始化时创建了观察器才计算键并访问分片。
  if (auto &observer = AsyncFuse::getFuseClientsInstance().metadataRequestObserver; observer) {
    // 趁名称指针有效登记查找，后续调度顺序不改变到达时间桶。
    ticket.emplace(observeLookup(*observer, req, fparent, name, start));
  }
  // 名称副本和凭据随协程保存，普通查找未命中时即使回复负目录项也按 ENOENT 结算。
  auto task = fs.handleLookup(req, fparent, copyStr(name), std::move(ticket));
  // 在交出请求前取得有效用户，入队后由处理器负责回复。
  fs.enqueue(timed("lookup", getRequestContext(req).uid, start, std::move(task)));
}

// 接收内核归还的查找引用数，允许一次归还多个引用。
void hf3fs_forget(fuse_req_t req, fuse_ino_t fino, uint64_t nlookup) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 按节点类型交给虚拟节点或本地引用表扣减，最终以 fuse_reply_none 收尾。
  auto task = fs.handleForget(req, fino, nlookup);
  // 异步执行引用回收，计时结束不要求向内核发送结果数据。
  fs.enqueue(timed("forget", getRequestContext(req).uid, start, std::move(task)));
}

// 分发属性查询，观测键只取节点和身份，打开信息另供处理器使用。
void hf3fs_getattr(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info *fi) {
  // 在访问观察器前捕获到达时刻，避免锁等待把请求推入下一桶。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 可选凭据随取属性协程存活，未启用观测时无须登记。
  std::optional<MetadataRequestObserver::Ticket> ticket;
  // 按挂载是否创建观察器决定是否执行同桶判重。
  if (auto &observer = AsyncFuse::getFuseClientsInstance().metadataRequestObserver; observer) {
    // 记录内核节点号和映射身份，不把文件句柄差异算成不同的键。
    ticket.emplace(observeGetattr(*observer, req, fino, start));
  }
  // 保存可能缺省的文件信息，把唯一的观测凭据交给属性回复路径。
  auto task = fs.handleGetattr(req, fino, copyFileInfo(fi), std::move(ticket));
  // 提交带计时的查询任务，属性回复与错误回复都由下游完成。
  fs.enqueue(timed("getattr", getRequestContext(req).uid, start, std::move(task)));
}

// 只读构建不编译修改属性的入口。
#ifndef FUSE_READ_ONLY
// 把内核指定的部分属性更新交给异步处理器。
void hf3fs_setattr(fuse_req_t req, fuse_ino_t fino, struct stat *attr, int to_set, struct fuse_file_info *fi) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 复制属性结构并保留字段掩码，只有掩码选中的属性参与更新。
  auto task = fs.handleSetattr(req, fino, *attr, to_set, copyFileInfo(fi));
  // 将修改和后续属性回复计入同一次 setattr，不另建取属性凭据。
  fs.enqueue(timed("setattr", getRequestContext(req).uid, start, std::move(task)));
}
#endif

// 读取符号链接存储的目标文本，无须调用方提供打开句柄。
void hf3fs_readlink(fuse_req_t req, fuse_ino_t fino) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 传递链接自身的节点号，处理器从虚拟节点属性或本地 inode 快照读取目标。
  auto task = fs.handleReadlink(req, fino);
  // 节点不存在时回复 ENOENT，找到节点但类型不是符号链接时回复 EINVAL。
  fs.enqueue(timed("readlink", getRequestContext(req).uid, start, std::move(task)));
}

// 节点和目录创建入口仅存在于可写构建。
#ifndef FUSE_READ_ONLY
// 接收节点创建请求，由处理器按文件类型和挂载能力判断是否允许。
void hf3fs_mknod(fuse_req_t req, fuse_ino_t fparent, const char *name, mode_t mode, dev_t rdev) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 下游忽略 rdev，除普通文件外只在启用特殊文件且由内核检查权限时放行 FIFO 和套接字类型。
  auto task = fs.handleMknod(req, fparent, copyStr(name), mode, rdev);
  // 把创建任务移交协程池，回调返回时尚不能判定创建成功。
  fs.enqueue(timed("mknod", getRequestContext(req).uid, start, std::move(task)));
}

// 接收在指定父目录下创建子目录的请求。
void hf3fs_mkdir(fuse_req_t req, fuse_ino_t fparent, const char *name, mode_t mode) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 保留父节点、独立名称副本和目录权限模式供下游创建。
  auto task = fs.handleMkdir(req, fparent, copyStr(name), mode);
  // 交由异步处理器回复新目录项或相应错误。
  fs.enqueue(timed("mkdir", getRequestContext(req).uid, start, std::move(task)));
}
#endif

// unlink is always registered: in read-only mode it is needed for removing
// IOV/IoRing entries under the "iovs" virtual directory.
// handleUnlink itself blocks non-iovs operations when FUSE_READ_ONLY.
// 保留虚拟目录注销入口，由处理器按父目录分流并限制只读构建的普通删除。
void hf3fs_unlink(fuse_req_t req, fuse_ino_t fparent, const char *name) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 复制待移除的名称，后续可按父目录找到负责注销的虚拟节点。
  auto task = fs.handleUnlink(req, fparent, copyStr(name));
  fs.enqueue(timed("unlink", getRequestContext(req).uid, start, std::move(task)));
}

// 只读构建没有普通目录删除回调。
#ifndef FUSE_READ_ONLY
// 以父节点和名称定位待删除的子目录。
void hf3fs_rmdir(fuse_req_t req, fuse_ino_t fparent, const char *name) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 保留子目录名供异步检查与删除，避免回调返回后引用原字符串。
  auto task = fs.handleRmdir(req, fparent, copyStr(name));
  // 投递目录删除请求，错误码由处理器直接回复给内核。
  fs.enqueue(timed("rmdir", getRequestContext(req).uid, start, std::move(task)));
}
#endif

// symlink is always registered: in read-only mode it is needed for virtual
// directory operations (IoRing creation via "iovs" and config via "set-conf").
// handleSymlink itself blocks non-virtual-dir operations when FUSE_READ_ONLY.
// 接收符号链接请求，虚拟目录也用它传入注册或配置参数。
void hf3fs_symlink(fuse_req_t req, const char *link, fuse_ino_t fparent, const char *name) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 分别复制链接内容与目录项名称，虚拟节点可按两者解释命令。
  auto task = fs.handleSymlink(req, copyStr(link), fparent, copyStr(name));
  // 可写构建中 mv: 移动成功后由通知线程代为回复，计时协程不等待该回复。
  fs.enqueue(timed("symlink", getRequestContext(req).uid, start, std::move(task)));
}

// 改名和新增硬链接会更改命名空间，仅可写构建提供。
#ifndef FUSE_READ_ONLY
// 接收可能跨目录的改名请求，保留源和目标各自的定位信息。
void hf3fs_rename(fuse_req_t req,
                  fuse_ino_t fparent,
                  const char *name,
                  fuse_ino_t fnewparent,
                  const char *newname,
                  unsigned int flags) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 分别复制旧名和新名并透传标志，避免混用两个父目录的相对名称。
  auto task = fs.handleRename(req, fparent, copyStr(name), fnewparent, copyStr(newname), flags);
  // 交由处理协程判断改名是否允许并负责最终应答。
  fs.enqueue(timed("rename", getRequestContext(req).uid, start, std::move(task)));
}

// 用已有节点号在目标父目录下建立新的硬链接。
void hf3fs_link(fuse_req_t req, fuse_ino_t fino, fuse_ino_t fnewparent, const char *newname) {
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 源对象由节点号指定，只需为目标名称保留独立副本。
  auto task = fs.handleLink(req, fino, fnewparent, copyStr(newname));
  // 异步完成链接操作并按有效用户归集耗时。
  fs.enqueue(timed("link", getRequestContext(req).uid, start, std::move(task)));
}
#endif

// 打开文件前检查只读限制，并优先尝试无需等待的本地打开路径。
void hf3fs_open(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info *fi) {
// 只读构建在回调线程拦截普通文件的写入意图。
#ifdef FUSE_READ_ONLY
  // 除 JSON 命令节点外，有打开信息且请求写、创建、截断或追加时拒绝。
  if (meta::InodeId(fino) != meta::InodeId::metaJson() && fi &&
      (fi->flags & (O_WRONLY | O_RDWR | O_CREAT | O_TRUNC | O_APPEND))) {
    // 直接回复只读文件系统错误，不分配文件句柄。
    fuse_reply_err(req, EROFS);
    // 请求已经结束，不再启动打开计时或排队。
    return;
  }
#endif
  // 只有收到文件信息才能向内核设置关闭行为。
  if (fi) {
    // 纯只读且不带创建、排他、截断或追加标志时请求省去关闭时的 FLUSH。
    fi->noflush = shouldDisableFlushOnClose(fi->flags);
  }
  // 以通过入口检查后的时刻统一衡量两条打开路径。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 快速路径可能立即回复并消费请求，须提前复制用户编号。
  const auto uid = getRequestContext(req).uid;
  // 非虚拟节点须尚无句柄、满足纯只读条件且能立即取得表读锁并找到 inode，才就地打开。
  if (fi && fs.tryHandleOpen(req, fino, *fi)) {
    // 快速路径已处理发送失败时的句柄回收，这里只补记同步耗时。
    recordLatency("open", uid, start);
    // 即使发送失败也不能再用同一请求启动异步打开。
    return;
  }
  // 快速路径未消费请求时复制文件信息，handleOpen 读取 flags 依赖 OPEN 携带有效的 fi。
  auto task = fs.handleOpen(req, fino, copyFileInfo(fi));
  // 沿用同一起点，异步延迟包含尝试快速打开花费的时间。
  fs.enqueue(timed("open", uid, start, std::move(task)));
}

// 把可直接报告就绪的节点与需要查询完成队列的 IOR 节点分开。
void hf3fs_poll(fuse_req_t req, fuse_ino_t ino, struct fuse_file_info *fi, struct fuse_pollhandle *ph) {
  // 在判断节点类型前开始计时，两条路径共用该起点。
  auto start = SteadyClock::now();
  // 提前保存有效用户，默认回复后不再解引用请求。
  const auto uid = getRequestContext(req).uid;
  // 先还原特殊节点号，除 IOR 轮询节点外均在当前线程尝试回复。
  if (replyDefaultPoll(req, real_ino(ino))) {
    // 默认路径不会登记后续唤醒，有轮询句柄就立即释放。
    if (ph) fuse_pollhandle_destroy(ph);
    // 直接回包没有经过计时协程，在此补记耗时。
    recordLatency("poll", uid, start);
    // 阻止已经回复的请求再次进入 IOR 处理器。
    return;
  }
  auto &fs = AsyncFuse::getInstance();
  // 用 libfuse 销毁函数托管句柄，订阅回调可持有它直到最后一个引用释放。
  auto handle = std::shared_ptr<fuse_pollhandle>(ph, fuse_pollhandle_destroy);
  // handlePoll 回复当前就绪掩码，后续唤醒失败由 IoRingPollSession 退避重试，不重发本次应答。
  fs.enqueue(timed("poll", uid, start, fs.handlePoll(req, ino, copyFileInfo(fi), std::move(handle))));
}

// 提交指定文件字节区间的读取，实际回复长度由下游读结果决定。
void hf3fs_read(fuse_req_t req, fuse_ino_t fino, size_t size, off_t off, struct fuse_file_info *fi) {
  // fuse.op.latency 从此处起算，handleRead 内的 fuse.read.latency 从协程开始执行后才起算。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // off 和 size 均以字节为单位，虚拟节点交给自身的 read，普通文件按布局拆成 PioV 子操作。
  auto task = fs.handleRead(req, fino, size, off, copyFileInfo(fi));
  // 普通文件归并结果为负时转成 errno，否则按配置处理尾部空洞，再用最终字节数回复。
  fs.enqueue(timed("read", getRequestContext(req).uid, start, std::move(task)));
}

// 在 libfuse 复用接收区前取得写数据副本，再把写入交给协程。
void hf3fs_write(fuse_req_t req, fuse_ino_t fino, const char *buf, size_t size, off_t off, struct fuse_file_info *fi) {
  // 成功进入异步路径的样本也包含复制数据与等待注册缓冲区的时间。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
// 只读构建仅为虚拟 JSON 命令传输保留写回调。
#ifdef FUSE_READ_ONLY
  // 普通文件和其他虚拟节点在申请缓冲区前就被拒绝。
  if (meta::InodeId(fino) != meta::InodeId::metaJson()) {
    // 将写禁令作为只读文件系统错误直接回复。
    fuse_reply_err(req, EROFS);
    // 不复制载荷，也不投递后续写任务。
    return;
  }
#endif
  // libfuse reuses buf once this returns. A large payload may wait here for a registered buffer
  // (io_bufs.write_pool_wait_when_full), but only while fewer than half of the libfuse threads are waiting.
  // 从挂载实例取得共享写池和限制同步等待线程数的信号量。
  auto &clients = AsyncFuse::getFuseClientsInstance();
  // 读取当前大小阈值和池满时的等待策略。
  const auto &bufs = clients.config->io_bufs();
  // 小于阈值直接复制到堆，达到阈值则优先用注册缓冲区，池满又不能等待时退回堆。
  auto payload = WritePayload::copy(*clients.writeBufPool,
                                    bufs.write_pool_threshold().toInt(),
                                    buf,
                                    size,
                                    bufs.write_pool_wait_when_full(),
                                    clients.writePoolWaitLimit.get());
  // 没有可移交的载荷时必须在回调线程结束请求。
  if (payload.hasError()) {
    // 超过池缓冲区大小属于参数错误，与等待后分配注册内存失败区分。
    const bool oversized = payload.error().code() == StatusCode::kInvalidArg;
    XLOGF(CRITICAL, "Failed to copy a write payload: {}", payload.error());
    // 超长请求回复 EINVAL，注册缓冲区分配失败回复 ENOMEM。
    fuse_reply_err(req, oversized ? EINVAL : ENOMEM);
    // 尚未创建 timed 协程，复制失败不产生本次写的 fuse.op.latency 样本。
    return;
  }
  // 把载荷所有权移入写协程，注册缓冲区随持有它的对象销毁归池。
  auto task = fs.handleWrite(req, fino, std::move(*payload), off, copyFileInfo(fi));
  // 计时到写处理器结束，缓冲写可能已应答但仍有数据等待刷出。
  fs.enqueue(timed("write", getRequestContext(req).uid, start, std::move(task)));
}

// 处理关闭描述符触发的刷新，优先尝试确认没有待提交的数据。
void hf3fs_flush(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info *fi) {
  // 同步检查与失败后排队共用一个刷新起点。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 保存应答前的用户身份，供任一路径记录延迟。
  const auto uid = getRequestContext(req).uid;
  // 禁用写缓冲时，普通文件还须能立即取锁、没有待刷数据且 fsynced 不落后于 written 才能就地回复。
  if (fi && fs.tryHandleFlush(req, fino, *fi)) {
    // 快速路径已在释放各锁后回复成功，只需记录耗时。
    recordLatency("flush", uid, start);
    // 已完成刷新应答，不能再访问可能被并发释放的句柄。
    return;
  }
  // 存在待提交写入、虚拟节点或无法立即检查时由完整刷新路径接手。
  auto task = fs.handleFlush(req, fino, copyFileInfo(fi));
  // 异步等待刷写与同步处理，不在分发线程阻塞取锁。
  fs.enqueue(timed("flush", uid, start, std::move(task)));
}

// 处理内核对打开句柄的最终释放，区分可直接销毁和需异步收尾的句柄。
void hf3fs_release(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info *fi) {
  // 在尝试接管句柄所有权前开始计时。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 先获取用户编号，避免直接释放完成后再访问请求。
  const auto uid = getRequestContext(req).uid;
  // 未启用写缓冲且普通只读句柄不带写租约时可由快速路径接管并释放。
  if (fi && fs.tryHandleRelease(req, fino, *fi)) {
    // 此时句柄已由快速路径收回，记录延迟不再读取句柄。
    recordLatency("release", uid, start);
    // 防止同一文件句柄又交给异步路径销毁。
    return;
  }
  // 将剩余句柄信息交给协程，按虚拟节点、缓冲和写租约状态完成清理。
  auto task = fs.handleRelease(req, fino, copyFileInfo(fi));
  // 按原入口时间统计等待异步释放的总耗时。
  fs.enqueue(timed("release", uid, start, std::move(task)));
}

// 接收显式同步请求，保留只同步数据与完整同步的区别。
void hf3fs_fsync(fuse_req_t req, fuse_ino_t fino, int datasync, struct fuse_file_info *fi) {
  // 将等待当前写入和后续同步所需的时间计入本次请求。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 透传 datasync，让处理器结合长度更新配置选择同步方式。
  auto task = fs.handleFsync(req, fino, datasync, copyFileInfo(fi));
  // 非零标志单列为 fdatasync，零值按完整 fsync 记录。
  fs.enqueue(timed(datasync ? "fdatasync" : "fsync", getRequestContext(req).uid, start, std::move(task)));
}

// 打开目录并让处理器为后续枚举建立独立的目录句柄。
void hf3fs_opendir(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info *fi) {
  // 从目录句柄分配前开始计时。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 传入文件信息副本，处理器设置目录句柄并在打开回复失败时撤销登记。
  auto task = fs.handleOpendir(req, fino, copyFileInfo(fi));
  // 异步等待虚拟目录的打开钩子和目录应答处理。
  fs.enqueue(timed("opendir", getRequestContext(req).uid, start, std::move(task)));
}

// 结束目录枚举，回收打开时分配的目录句柄及关联状态。
void hf3fs_releasedir(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info *fi) {
  // 记录清理目录缓存和虚拟目录登记所用的总时间。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 保留句柄值，处理器据此移除枚举结果并在虚拟目录释放钩子后销毁句柄。
  auto task = fs.handleReleasedir(req, fino, copyFileInfo(fi));
  // 清理任务交给协程池，回调线程不提前释放目录对象。
  fs.enqueue(timed("releasedir", getRequestContext(req).uid, start, std::move(task)));
}

// 接收文件系统容量查询，结果由元数据服务提供。
void hf3fs_statfs(fuse_req_t req, fuse_ino_t fino) {
  // 开始记录本次挂载容量查询延迟。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // statFs 按请求用户查询容量，handleStatfs 将总量和空闲字节数分别整除 2 MiB 得到块数。
  auto task = fs.handleStatfs(req, fino);
  // 异步返回文件系统统计结构或元数据错误。
  fs.enqueue(timed("statfs", getRequestContext(req).uid, start, std::move(task)));
}

// 只读构建不提供写扩展属性的回调。
#ifndef FUSE_READ_ONLY
// 接收扩展属性设置请求，属性值按字节范围传递。
void hf3fs_setxattr(fuse_req_t req, fuse_ino_t fino, const char *cname, const char *cvalue, size_t size, int flags) {
  // 在复制属性名和属性值前记录起点。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 名称按字符串复制，值按给定长度复制，处理器按支持的属性名分流。
  auto task = fs.handleSetxattr(req, fino, copyStr(cname), createBuf(cvalue, size), flags);
  // 把设置操作交给协程，目录锁或物理大小变更的结果由处理器回复。
  fs.enqueue(timed("setxattr", getRequestContext(req).uid, start, std::move(task)));
}
#endif

// 按名称查询扩展属性，支持先询问值的长度。
void hf3fs_getxattr(fuse_req_t req, fuse_ino_t fino, const char *cname, size_t size) {
  // 从回调开始统计属性查询时间。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 复制名称并传入输出容量，零容量只问长度，非零但不足会收到 ERANGE。
  auto task = fs.handleGetxattr(req, fino, copyStr(cname), size);
  // 交给异步路径按节点和属性类型选择查询及回复方式。
  fs.enqueue(timed("getxattr", getRequestContext(req).uid, start, std::move(task)));
}

// 列出节点支持的扩展属性名称，允许只查询所需字节数。
void hf3fs_listxattr(fuse_req_t req, fuse_ino_t fino, size_t size) {
  // 记录构造属性名列表前的入口时刻。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 保留调用方容量，处理器按带终止符的名称总长决定回长度、数据或错误。
  auto task = fs.handleListxattr(req, fino, size);
  // 由协程获取节点状态并回复列表，不在分发线程查元数据。
  fs.enqueue(timed("listxattr", getRequestContext(req).uid, start, std::move(task)));
}

// 移除扩展属性与创建文件仅在可写构建中提供。
#ifndef FUSE_READ_ONLY
// 请求移除指定名称的扩展属性，是否允许取决于节点和属性类型。
void hf3fs_removexattr(fuse_req_t req, fuse_ino_t fino, const char *cname) {
  // 从保存属性名称之前开始统计移除耗时。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 把名称复制到处理协程，后续校验不依赖回调参数的生命周期。
  auto task = fs.handleRemovexattr(req, fino, copyStr(cname));
  // 由处理器检查只读用户及不可删除的属性并完成回复。
  fs.enqueue(timed("removexattr", getRequestContext(req).uid, start, std::move(task)));
}

// 把新建文件和打开文件作为同一内核请求分发。
void hf3fs_create(fuse_req_t req, fuse_ino_t fparent, const char *name, mode_t mode, struct fuse_file_info *fi) {
  // 创建和打开共用一个延迟样本。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 同时保存父目录、名称、权限模式和打开信息，供创建后构造句柄。
  auto task = fs.handleCreate(req, fparent, copyStr(name), mode, copyFileInfo(fi));
  // 统一等待创建处理器回包，不再单独调度 open 回调。
  fs.enqueue(timed("create", getRequestContext(req).uid, start, std::move(task)));
}
#endif

// 桥接控制命令，区分命令参数、实际输入字节和可返回的最大长度。
void hf3fs_ioctl(fuse_req_t req,
                 fuse_ino_t fino,
                 unsigned int cmd,
                 void *arg,
                 struct fuse_file_info *fi,
                 unsigned flags,
                 const void *in_buf,
                 size_t in_bufsz,
                 size_t out_bufsz) {
// 只读构建在进入异步处理前检查命令许可。
#ifdef FUSE_READ_ONLY
  // 未归入只读允许集合的命令不能进入下游分发。
  if (!isReadOnlyIoctl(cmd)) {
    // 用只读文件系统错误拒绝该命令。
    fuse_reply_err(req, EROFS);
    // 拒绝路径无需复制输入，也不产生异步计时样本。
    return;
  }
#endif
  // 从通过许可检查后计时，包含复制控制请求数据的成本。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 保留命令和参数值，另将输入缓冲区按字节复制，传递输出上限供下游校验。
  auto task = fs.handleIoctl(req,
                             fino,
                             cmd,
                             arg,
                             copyFileInfo(fi),
                             flags,
                             createBuf((const char *)in_buf, in_bufsz),
                             out_bufsz);
  // 交由处理器区分 IOR、元数据 JSON 和其他命令并负责应答。
  fs.enqueue(timed("ioctl", getRequestContext(req).uid, start, std::move(task)));
}

// 按目录句柄和续读位置请求一批普通目录项。
void hf3fs_readdir(fuse_req_t req, fuse_ino_t fino, size_t size, off_t off, struct fuse_file_info *fi) {
  // 把获取目录内容和编码回复计入同一延迟样本。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // size 限制回包字节数，off 是续读位置，处理器将大于 2 的值减 2 还原为条目下标。
  auto task = fs.handleReaddir(req, fino, size, off, copyFileInfo(fi));
  // 调度普通枚举任务，结果由处理器按实际填充长度回复。
  fs.enqueue(timed("readdir", getRequestContext(req).uid, start, std::move(task)));
}

// 请求同时携带属性的目录项，处理器还需维护查找引用。
void hf3fs_readdirplus(fuse_req_t req, fuse_ino_t fino, size_t size, off_t off, struct fuse_file_info *fi) {
  // 从入口开始统计带属性枚举的独立耗时。
  auto start = SteadyClock::now();
  auto &fs = AsyncFuse::getInstance();
  // 普通目录会预记查找引用，发送失败或条目在回复前过期降为零节点号时须扣回对应引用。
  auto task = fs.handleReaddirplus(req, fino, size, off, copyFileInfo(fi));
  // 按 readdirplus 单独归集耗时，避免与普通目录枚举混合。
  fs.enqueue(timed("readdirplus", getRequestContext(req).uid, start, std::move(task)));
}

}  // namespace

// 供主循环构造低层会话前取得回调表，挂载配置还可在副本上关闭轮询。
const fuse_lowlevel_ops &getFuseOps() {
  // 静态表先全部置空，未注册的槽位不会指向本模块处理器。
  static struct fuse_lowlevel_ops ops = {};
  // init 先于其他槽赋值，判空只供串行复用，不能用来判断并发填表是否完成。
  if (ops.init == nullptr) {
    // 连接建立时协商能力，并在销毁时按依赖顺序停下工作线程。
    ops.init = hf3fs_init;
    ops.destroy = hf3fs_destroy;
    // 把查找、归还引用和属性查询绑定到各自入口，只有查找和取属性登记判重。
    ops.lookup = hf3fs_lookup;
    ops.forget = hf3fs_forget;
    ops.getattr = hf3fs_getattr;
    // 读取链接文本与打开文件使用不同的内核请求。
    ops.readlink = hf3fs_readlink;
    ops.open = hf3fs_open;
    // 注册轮询分流入口，主循环可按挂载开关将副本中的这一槽清空。
    ops.poll = hf3fs_poll;
    // 按文件偏移读取，由处理器选择普通或虚拟节点路径。
    ops.read = hf3fs_read;
    // Read-only builds accept writes only to the JSON command transport.
    // 保留带只读检查的写入口，以允许 JSON 命令文件接收载荷。
    ops.write = hf3fs_write;
    // 分别绑定描述符刷新、最终句柄释放和显式同步，三者的收尾职责不同。
    ops.flush = hf3fs_flush;
    ops.release = hf3fs_release;
    ops.fsync = hf3fs_fsync;
    // 成对注册目录句柄分配与回收入口。
    ops.opendir = hf3fs_opendir;
    ops.releasedir = hf3fs_releasedir;
    // 为容量查询提供文件系统级的统计回复。
    ops.statfs = hf3fs_statfs;
    // 两个构建都可查询单个属性和列举属性名。
    ops.getxattr = hf3fs_getxattr;
    ops.listxattr = hf3fs_listxattr;
    // 控制命令统一进入带只读筛选的分发函数。
    ops.ioctl = hf3fs_ioctl;
    // 同时提供普通和带属性的目录枚举，供内核按协商结果选择。
    ops.readdir = hf3fs_readdir;
    ops.readdirplus = hf3fs_readdirplus;
    // symlink and unlink are always registered: needed for virtual directory
    // operations (IoRing creation/removal via "iovs", config via "set-conf")
    // even in read-only builds.
    // 虚拟目录通过创建链接接收命令，通过删除目录项撤销登记。
    ops.symlink = hf3fs_symlink;
    ops.unlink = hf3fs_unlink;
// 以下修改操作在只读构建中保持空槽，不会进入对应处理器。
#ifndef FUSE_READ_ONLY
    // Mutation operations: only registered in read-write builds.
    // When FUSE_READ_ONLY is defined, these remain nullptr and the kernel
    // FUSE layer returns ENOSYS without entering userspace.
    // 绑定已有节点的属性修改入口，包括按掩码请求的长度变更。
    ops.setattr = hf3fs_setattr;
    // 按节点创建、目录创建和目录移除分别分发命名空间操作。
    ops.mknod = hf3fs_mknod;
    ops.mkdir = hf3fs_mkdir;
    ops.rmdir = hf3fs_rmdir;
    // 改名涉及两端目录项，硬链接则通过已有节点号增加名称。
    ops.rename = hf3fs_rename;
    ops.link = hf3fs_link;
    // 写入和删除扩展属性分别校验允许修改的属性。
    ops.setxattr = hf3fs_setxattr;
    ops.removexattr = hf3fs_removexattr;
    // 为创建并打开的组合请求提供独立回复路径。
    ops.create = hf3fs_create;
#endif
  }
  // 返回长期有效的表引用，主循环复制后可独立调整挂载选项。
  return ops;
}

}  // namespace hf3fs::fuse
