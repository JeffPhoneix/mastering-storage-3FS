#include "fuse/virt/IovsNode.h"

#include <fcntl.h>
#include <folly/logging/xlog.h>
#include <unistd.h>

#include "common/monitor/Recorder.h"
#include "common/utils/Path.h"
#include "common/utils/StatusCode.h"
#include "fuse/AsyncFuse.h"
#include "fuse/IovFdRegister.h"
#include "fuse/ProcInfo.h"
#include "lib/api/fuse.h"

namespace hf3fs::fuse {
namespace {
// 注册表、环表和目录打开计数都取自同一挂载实例。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

// 每次打开 poll-ior 都有独立绑定状态，复制文件描述符则共享该状态。
struct PollHandle : VirtFileHandle {
  // 记住打开者的业务用户编号，后续绑定以此核对环归属。
  explicit PollHandle(meta::Uid uid)
      : uid(uid) {}
  // 随外层文件句柄销毁而解除轮询绑定。
  ~PollHandle() override {
    // 仅已绑定的句柄需要撤销订阅，使尚未关闭的环可再次绑定。
    if (ring) ring->poll.detach();
  }
  // 固定使用打开时的用户身份，不随 ioctl 调用者变化。
  meta::Uid uid;
  // 串行化本句柄的绑定和轮询，避免两个 ioctl 同时通过未绑定检查。
  std::mutex mutex;
  // 绑定前为空，绑定后即使环从表中移除也持有对象以便读取关闭状态。
  std::shared_ptr<IoRing> ring;
};

// 为轮询入口合成可打开的普通文件属性。
VirtAttrs pollAttrs() {
  VirtAttrs attrs;
  // 用保留编号区分轮询文件和动态共享内存链接。
  attrs.id = meta::InodeId::iorPoll();
  // 报告只读普通文件，实际操作经 ioctl 和 poll 完成。
  attrs.mode = S_IFREG | 0444;
  return attrs;
}

// read at every lookup and readlink: the switch is startup-only
// 每次查询能力链接时按挂载启动配置生成目标文本。
VirtAttrs featuresAttrs() {
  // 将协议支持情况放入固定编号的链接，客户端通过 readlink 探测。
  return makeVirtSymlink(meta::InodeId::iovFeatures(),
                         // 启用时返回描述符注册能力名，关闭时明确返回 none。
                         d.config->iov_fd_register() ? std::string(kIovFdRegFeature) : std::string("none"),
                         0444);
}

// registrations by protocol: instance "fd", "path", or "fd_rejected" (the
// library then retries with a /dev/shm path)
// 分别统计两种协议的成功次数，另计打开或校验描述符、接入门铃时的拒绝次数。
void countRegistration(std::string_view how) {
  // 首次使用时固定挂载标签，后续注册共用计数器。
  static monitor::CountRecorder registrations("fuse.iov.register",
                                              monitor::TagSet{{monitor::TagKey::kMountName, d.iovs.mountName}});
  // 每次只增加一个样本，用实例标签区分路径、描述符和拒绝分支。
  registrations.addSample(1, monitor::TagSet{{monitor::TagKey::kInstance, std::string(how)}});
}

// what an fd registration hands over: the memory, and an io ring's doorbell
// 暂存守护进程重新打开的描述符，任一步失败时由文件对象自动关闭。
struct FdRegistration {
  // 读写打开的共享内存文件，映射建立后可立即关闭。
  folly::File mem;
  // 环可用的非阻塞管道读端，成功接入后由门铃对象管理。
  folly::File doorbell;
  // 用设备号和 inode 号识别同一匿名管道，供多个环共享监听。
  std::pair<dev_t, ino_t> doorbellPipe{};
};

// 按内核报告的调用线程定位文件，先校验资源再交给注册表。
Result<FdRegistration> openFdRegistration(const IovFdTarget &target, const VirtCaller &caller) {
  // 配置未启用时直接返回不支持，避免尝试访问调用方描述符。
  if (!d.config->iov_fd_register()) {
    return makeError(StatusCode::kNotSupported, "fd registration is disabled");
  }
  // 用局部对象接管已打开的文件，后续校验失败自动回收。
  FdRegistration reg;
  // 从该线程的 proc 描述符表重新以读写方式打开内存文件。
  auto mem = openCallerFd(caller.tgid, caller.tid, target.memFd, O_RDWR);
  // 进程不可见或打开失败时保留原错误返回。
  RETURN_ON_ERROR(mem);
  // 核对原始 UID 和普通文件类型，并限制在 tmpfs 或 hugetlbfs 上。
  RETURN_ON_ERROR(checkIovMemory(mem->fd(), caller.uid));
  // 校验通过后转移内存描述符所有权。
  reg.mem = std::move(*mem);
  // 负值表示未提供门铃，是否必须提供要等注册名解析出环类型。
  if (target.doorbellFd >= 0) {
    // 以非阻塞只读方式取得通知管道，后续监听线程可排空信号。
    auto doorbell = openCallerFd(caller.tgid, caller.tid, target.doorbellFd, O_RDONLY | O_NONBLOCK);
    // 门铃打开失败时局部注册对象也会释放先前取得的内存文件。
    RETURN_ON_ERROR(doorbell);
    // 只接受原始用户拥有的匿名管道，并取得用于复用的管道标识。
    auto pipe = checkIovDoorbell(doorbell->fd(), caller.uid);
    // 校验不通过时不把读端交给监听器。
    RETURN_ON_ERROR(pipe);
    // 把已验证的读端交给待注册对象。
    reg.doorbell = std::move(*doorbell);
    // 保留与该读端对应的设备号和 inode 号。
    reg.doorbellPipe = *pipe;
  }
  // 将已验证文件移交调用方，尚未创建映射或安装环。
  return reg;
}

// 统一记录打开描述符或接入门铃失败的请求，保留错误供客户端判断。
folly::Unexpected<Status> rejectFdRegistration(const std::string &name, const VirtCaller &caller, Status error) {
  XLOGF(WARN,
        "fd registration of iov {} by pid {} uid {} rejected: {}",
        name,
        caller.tgid,
        caller.uid,
        error.describe());
  // 单独计入描述符拒绝次数，不算作成功注册。
  countRegistration("fd_rejected");
  // 原样交回错误，hf3fs_iovcreate_general 仅在描述符创建返回 -EOPNOTSUPP 时改走路径。
  return makeError(std::move(error));
}
}  // namespace

// 按名称分派固定控制项、信号量别名和动态注册项。
CoTryTask<VirtAttrs> IovsNode::lookup(meta::InodeId, const std::string &name, const meta::UserInfo &ui) {
  // 轮询入口始终可被查到，启用开关在打开时另行检查。
  if (name == "poll-ior") co_return pollAttrs();
  // 能力探测名称直接返回协议链接，不查询用户注册表。
  if (name == kIovFeaturesName) co_return featuresAttrs();
  // 逐个检查兼容旧客户端的提交信号量名称。
  for (int alias = 0; alias < meta::InodeId::kIovSemCount; ++alias) {
    // 命中任一别名都返回指向同一信号量的链接。
    if (d.iors.semName(alias) == name) {
      // 别名各有独立虚拟编号，链接目标共享同一条路径。
      co_return d.iors.lookupSem(alias);
    }
  }
  // 其余名称先查描述符，再按当前用户检查槽位和属主。
  co_return d.iovs.lookupIov(name.c_str(), ui);
}

// 按内核保存的编号重新生成属性，不依赖此前查名的快照。
CoTryTask<VirtAttrs> IovsNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 轮询文件返回固定只读属性。
  if (ino == meta::InodeId::iorPoll()) co_return pollAttrs();
  // 能力链接重新读取启动开关生成目标。
  if (ino == meta::InodeId::iovFeatures()) co_return featuresAttrs();
  // 目录本身有独立保留编号，不能当作共享内存描述符解码。
  if (ino == meta::InodeId::iovDir()) {  // the dir this node is exposed as
    // 开放目录创建和删除权限，具体注册项仍受用户归属检查。
    co_return makeVirtDir(ino, 0777);
  }
  // 只要编号能被动态规则识别，就保留查询成功或失败的完整结果。
  if (auto dyn = dynEntry(ino, ui)) {
    // 直接传递权限错误，避免统一改写成未找到。
    co_return std::move(*dyn);
  }
  // 其余编号由基类返回未找到。
  co_return co_await VirtNode::getattr(ino, ui);  // not a live entry: kNotFound
}

// 合并注册表快照和固定控制项，供同一目录句柄分页读取。
CoTryTask<VirtEntries> IovsNode::list(meta::InodeId, const meta::UserInfo &ui) {
  // 先列出所有提交信号量别名，再收集当前 UID 可见的共享内存。
  auto entries = d.iovs.listIovs(ui);
  // 追加轮询文件，使枚举与固定名称查找一致。
  entries->push_back(VirtEntry{"poll-ior", pollAttrs()});
  // 追加能力链接，让客户端可发现描述符注册支持情况。
  entries->push_back(VirtEntry{std::string(kIovFeaturesName), featuresAttrs()});
  // 快照只复制名称和属性，不占住 IOV 槽位，READDIRPLUS 按编号重查时槽位可能已复用。
  co_return entries;
}

// 把 symlink 请求分成共享内存登记和可选的环登记两步。
CoTryTask<VirtAttrs> IovsNode::symlink(meta::InodeId,
                                       const std::string &link,
                                       const std::string &name,
                                       const meta::UserInfo &userInfo,
                                       const VirtCaller &caller) {
  // "fd:<n>[,<doorbell>]" registers by fd, anything else is a path to open
  // 目标没有 fd 前缀时走路径协议，有前缀则返回解析结果或格式错误。
  auto fdTarget = parseIovFdTarget(link);
  // 先区分进入描述符协议和普通路径，再检查协议内的解析状态。
  if (fdTarget) {
    // 格式错误直接返回，不能把损坏的描述符串当作路径打开。
    CO_RETURN_ON_ERROR(*fdTarget);
  }
  // 暂存经验证的文件，路径协议下两个文件都保持未打开。
  FdRegistration fdReg;
  // 只有描述符协议需要从调用者的线程表重新打开文件。
  if (fdTarget) {
    // 按原始进程和用户身份取得共享内存及可选门铃。
    auto opened = openFdRegistration(**fdTarget, caller);
    // 任一描述符不可用时尚未向 IOV 表发布条目。
    if (!opened) {
      // 记录协议拒绝并保留具体错误，交给客户端决定是否回退。
      co_return rejectFdRegistration(name, caller, std::move(opened.error()));
    }
    // 接管打开的文件，使它们至少活到映射或监听建立。
    fdReg = std::move(*opened);
  }

  // addIov 先映射共享内存并登记名称和 UUID，环要等下方 addIoRing 才能被扫描。
  auto res = d.iovs.addIov(name.c_str(),
                           // 路径协议按此目标打开文件，描述符协议保留原目标作为链接文本。
                           Path(link),
                           // 用负值指示按路径打开，否则借用刚校验过的内存描述符。
                           fdTarget ? fdReg.mem.fd() : -1,
                           // 登记线程组编号，便于按进程清扫遗留映射。
                           caller.tgid,
                           // 同时保存进程启动时间，避免把重用同一 PID 的进程混为一谈。
                           proc_starttime(caller.tgid),
                           // 以映射后的业务用户作为注册表属主。
                           userInfo,
                           // 普通数据区由后台任务逐块注册，链接创建成功时仍可能有块未就绪。
                           &d.client->tpg().bgThreadPool().randomPick(),
                           // 环内存只承载队列，普通数据内存才需要存储客户端注册。
                           *d.storageClient);
  // 无论登记成功与否都结束内存文件借用，成功的映射由共享对象维持。
  fdReg.mem.close();  // the mapping keeps the memory
  // 映射或登记失败则不再安装环。
  CO_RETURN_ON_ERROR(res);

  // 注册结果同时带应答属性和可空的环缓冲区，普通 IOV 的后者为空。
  auto &[attrs, ior] = *res;
  // rings registered by fd must name a doorbell, and only they may
  // 描述符协议要求环恰好带一个门铃，普通数据区则不能带门铃。
  if (fdTarget && (bool)ior != (bool)fdReg.doorbell) {
    // 此时 IOV 已发布，按名称尝试撤销，撤销结果不覆盖原始参数错误。
    d.iovs.rmIov(name.c_str(), userInfo);
    // 根据是否为环区分缺少门铃和多传门铃。
    co_return makeError(StatusCode::kInvalidArg,
                        ior ? "an io ring registered by fd needs a doorbell" : "only io rings take a doorbell");
  }
  // 只有队列映射需要再装入环表，普通缓冲区已完成登记。
  if (ior) {
    // 暂持门铃共享引用，随后转交环对象维持监听寿命。
    std::shared_ptr<void> doorbell;
    // 接入函数回填是否复用了已有管道监听，供注册日志区分。
    bool sharedDoorbell = false;
    // 按路径注册的环不通过这里附加描述符门铃。
    if (fdTarget) {
      // 移交管道读端，在门铃表锁内按设备号和 inode 号复用或新建监听。
      auto attached = d.doorbells.attach(std::move(fdReg.doorbell),
                                         fdReg.doorbellPipe.first,
                                         fdReg.doorbellPipe.second,
                                         sharedDoorbell);
      // 门铃接入失败时尚未分配环槽，只需尝试撤销 IOV 登记。
      if (!attached) {
        // 尝试撤销先前写入的 IOV 名称、UUID 索引和槽位。
        d.iovs.rmIov(name.c_str(), userInfo);
        // 向调用者报告门铃接入错误并计入拒绝次数。
        co_return rejectFdRegistration(name, caller, std::move(attached.error()));
      }
      // 保留接入成功的监听对象，避免安装环前最后一个引用消失。
      doorbell = std::move(*attached);
    }
    // 优先使用重挂载前缀作为挂载名，分配环槽并发布持有映射的 IoRing。
    auto res2 = d.iors.addIoRing(d.fuseRemountPref.value_or(d.fuseMountpoint),
                                 res->second,
                                 name,
                                 userInfo,
                                 // 沿用注册名解析出的读写方向。
                                 ior->forRead,
                                 // 队列直接建立在已映射的共享内存起点上。
                                 ior->bufStart,
                                 // 用映射字节数确定环可容纳的条目数。
                                 ior->size,
                                 // 非严格模式下负值的绝对值是批长上限，严格模式按提交标记划分批次。
                                 ior->ioDepth,
                                 // 注册名中的等待毫秒数已转换为 Duration，和执行标志一起交给环。
                                 *ior->iora,
                                 // 转移门铃引用，最后一个使用该管道的环释放后才可撤销监听。
                                 std::move(doorbell));
    // 环槽不足等错误发生在 IOV 登记之后，需要补偿清理。
    if (!res2) {
      // 按用户撤回映射注册，局部共享引用释放前映射仍可存活。
      d.iovs.rmIov(name.c_str(), userInfo);
      // 返回环表安装错误，不向内核发布成功属性。
      CO_RETURN_ERROR(res2);
    }
    // record the ior index for later removal
    // 此时扫描线程已能看到环，按 UUID 绑定的 ioctl 在下标写回前仍会读到 -1。
    res->second->iorIndex = *res2;
    // one line per ring: tells which protocol each usrbio process uses
    XLOGF(INFO,
          "io ring {} registered by pid {} uid {} through {}",
          name,
          caller.tgid,
          caller.uid,
          fdTarget ? fmt::format("fd, {} doorbell", sharedDoorbell ? "shared" : "new")
                   : fmt::format("shm path {}", link));
  } else {
    XLOGF(DBG, "iov {} registered by pid {} uid {} through {}", name, caller.tgid, caller.uid, link);
  }
  // 普通数据区登记成功或环已写回下标就计数，此时 AsyncFuse 还未发送链接应答。
  countRegistration(fdTarget ? "fd" : "path");
  // 应答使用 IOV 虚拟链接的属性，环表下标仅供守护进程内部使用。
  co_return attrs;
}

// 按名称撤销注册，环类型还需关闭其轮询并移出环表。
CoTryTask<void> IovsNode::unlink(meta::InodeId, const std::string &name, const meta::UserInfo &userInfo) {
  // 逐个检查所有受保护的提交信号量别名。
  for (int alias = 0; alias < meta::InodeId::kIovSemCount; ++alias) {
    // 任一别名匹配都不能当成用户注册项删除。
    if (d.iors.semName(alias) == name) {
      // 返回权限错误，保留挂载共享的提交信号量。
      co_return makeError(MetaCode::kNoPermission, "cannot unlink a submit-ios semaphore");
    }
  }

  // 核对属主后移除名称和 UUID 索引并取回原映射的共享引用。
  auto res = d.iovs.rmIov(name.c_str(), userInfo);
  // 查无此名或用户不匹配时停止，不触碰环表。
  CO_RETURN_ON_ERROR(res);
  // 只有取回有效环映射才需要执行第二阶段清理。
  if (*res && (*res)->isIoRing) {
    // rmIoRing 忽略尚未回填的 -1，合法下标则先关闭轮询再移除环槽。
    d.iors.rmIoRing((*res)->iorIndex);
  }
  // 最后一个共享引用释放时，删除器先调用 deregisterForIO 清理块句柄，再解除映射。
  co_return Void{};
}

// 为 poll-ior 创建尚未绑定具体环的只读句柄。
CoTryTask<std::unique_ptr<VirtFileHandle>> IovsNode::open(meta::InodeId ino, int flags, const meta::UserInfo &ui) {
  // 排除其他编号、非只读访问及会创建、截断或追加的打开方式。
  if (ino != meta::InodeId::iorPoll() || (flags & O_ACCMODE) != O_RDONLY || (flags & (O_CREAT | O_TRUNC | O_APPEND))) {
    co_return makeError(MetaCode::kNoPermission, "poll-ior is read-only");
  }
  // 挂载未启用 FUSE 轮询时返回不支持，区分于打开权限不足。
  if (!d.config->enable_fuse_poll()) co_return makeError(StatusCode::kNotSupported, "FUSE polling is disabled");
  // 在句柄中固定打开者 UID，等待后续 ioctl 选择环。
  co_return std::make_unique<PollHandle>(ui.uid);
}

// 用调用者传入的环 UUID 绑定轮询句柄，逐层确认索引仍指向原对象。
CoTryTask<void> IovsNode::ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input) {
  // 先检查多态句柄类型，避免对其他虚拟文件状态执行绑定。
  auto *handle = dynamic_cast<PollHandle *>(&fh);
  // 句柄、命令号和参数字节数必须同时匹配，才能按固定布局读取 UUID。
  if (!handle || cmd != lib::fuse::HF3FS_IOC_IOR_POLL || input.size() != sizeof(lib::fuse::Hf3fsIoctlIorPollArg)) {
    co_return makeError(StatusCode::kInvalidArg, "invalid poll-ior binding");
  }
  // 从检查旧绑定到发布新绑定一直持有句柄锁，串行化同句柄的 ioctl 和 poll。
  std::lock_guard handleLock(handle->mutex);
  // 每个打开实例只绑定一次，不能用第二次命令替换原环。
  if (handle->ring) co_return makeError(StatusCode::kInvalidArg, "poll-ior is already bound");
  // 为二进制 UUID 准备本地存储，不依赖输入缓冲区的对齐。
  Uuid id;
  // 复制参数中的标识字节，查表期间无需继续引用输入。
  memcpy(id.data, input.data(), sizeof(id.data));
  // 用共享指针把本次查到的映射保留到索引校验结束。
  std::shared_ptr<lib::ShmBuf> shm;
  {
    // 在句柄锁内再取 UUID 表读锁，阻止增删索引与本次查询交错。
    std::shared_lock lock(d.iovs.shmLock);
    // 按 UUID 找到 IOV 槽位，尚未取得环表下标。
    auto it = d.iovs.shmsById.find(id);
    // 命中才原子加载槽中对象，离开读锁后由本地引用维持其寿命。
    if (it != d.iovs.shmsById.end()) shm = d.iovs.iovs->table[it->second].load();
  }
  // 拒绝空槽、已复用为其他 UUID 的槽和普通数据缓冲区。
  if (!shm || shm->id != id || !shm->isIoRing) {
    co_return makeError(MetaCode::kNotFound, "IOR not found");
  }
  // 按打开句柄时保存的业务 UID 检查归属，禁止跨用户轮询。
  if (shm->user != handle->uid) co_return makeError(MetaCode::kNoPermission, "IOR belongs to another user");
  // 原子读取环登记后回填的下标，初值负一表示尚未就绪。
  int index = shm->iorIndex.load();
  // 下标未发布或越过环表边界时不能访问对应槽位。
  if (index < 0 || index >= (int)d.iors.ioRings->table.size()) {
    co_return makeError(MetaCode::kNotFound, "IOR not registered");
  }
  // 取环对象的共享引用，删除线程仍可能同时从表中摘除它。
  auto ring = d.iors.ioRings->table[index].load();
  // 再次按映射对象身份核对，防止下标复用后误绑另一只环。
  if (!ring || !ring->usesShm(shm)) co_return makeError(MetaCode::kNotFound, "IOR was removed");
  // 在环自身的锁内争取唯一轮询绑定，已关闭或已有绑定时失败。
  if (!ring->poll.attach()) co_return makeError(StatusCode::kInvalidArg, "IOR is closed or already has a poll fd");
  // 绑定成功后才发布给句柄，析构时由它负责解除订阅。
  handle->ring = std::move(ring);
  // 向上层确认绑定完成，就绪状态由后续 poll 查询。
  co_return Void{};
}

// 返回当前完成队列的就绪掩码，并按需登记后续唤醒。
CoTryTask<unsigned> IovsNode::poll(VirtFileHandle &fh, std::function<int()> notify) {
  // 把通用虚拟句柄还原为本节点创建的轮询状态。
  auto *handle = dynamic_cast<PollHandle *>(&fh);
  // 句柄类型不符时通过就绪掩码报告错误。
  if (!handle) co_return POLLERR;
  // 与 ioctl 共用句柄锁，避免看到尚未完成的绑定。
  std::lock_guard lock(handle->mutex);
  // 尚未指定环时没有可等待的完成队列。
  if (!handle->ring) co_return POLLERR;
  // IoRingPoll 在同一把锁下先安装非空回调再检查完成数，环关闭后返回 POLLERR | POLLHUP。
  // 发布方在锁外通知内核，若订阅代次未变，通知成功就清除回调，失败则保留到下次发布。
  // 可读只表示检查时有完成项，hf3fs_wait_for_ios 仍需从共享队列领取结果。
  co_return handle->ring->poll.poll(std::move(notify), [&] { return handle->ring->cqeCount() > 0; });
}

// 把目录句柄与打开进程关联，供最后关闭时识别遗留注册。
CoTask<void> IovsNode::opendir(DirHandle &dh) {
  // 标明这是 IOV 目录句柄，使归属判定区别于其他目录。
  dh.iovDir = true;
  // 从请求线程号查线程组号，读不到 Tgid 时 proc_tgid 沿用线程号。
  dh.pid = proc_tgid(dh.pid);
  // 保存 /proc 中自开机起的启动滴答数，迟到的释放请求仍按打开时的身份查表。
  dh.pidStartTime = proc_starttime(dh.pid);
  // if the owner can't be identified (pid from an unmappable pid ns, or gone from /proc
  // already), leave the handle unowned so its release never sweeps iovs of other processes
  // 只有线程组号为正且启动时间非零才登记，身份不明时不参与清扫。
  if (dh.knownIovOwner()) {
    // 与释放路径共用计数表互斥锁，避免同时增减丢失一次打开。
    std::lock_guard lock(d.iovDirOpensMutex);
    // 每个独立目录句柄贡献一次计数，临时列举不会提前清理长期开着的注册。
    ++d.iovDirOpens[{dh.pid, dh.pidStartTime}];
  }
  co_return;
}

// 正常释放和打开应答失败都在这里撤销计数，是否清扫取决于该进程剩余的目录句柄数。
CoTask<void> IovsNode::releasedir(DirHandle &dh) {
  // 无法可靠识别打开者时跳过全部清扫，避免按无效 PID 删除他人资源。
  if (dh.knownIovOwner()) {
    // the usrbio lib holds an fd of the iovs dir from the first iov registration until the whole
    // fork family exits, so its RELEASEDIR means the owner is gone. but the owner may legitimately
    // opendir()+closedir() the dir while alive (e.g. listing its iovs), and each opendir() is a
    // separate fuse dir handle with its own RELEASEDIR; sweep only when the last handle of the
    // process is released. releases may also arrive late and out of order, after the pid has been
    // reused by a new process, so iovs are matched by (pid, start time), not by pid alone
    // 默认仍有其他句柄，只有锁内检查确认后才允许扫描。
    bool lastOpen = false;
    {
      // 把计数查找、递减与删除放在同一临界区，与 opendir 互斥。
      std::lock_guard lock(d.iovDirOpensMutex);
      // 使用打开时的线程组号和启动时间查表，不重新查询当前 PID 对应的进程。
      auto it = d.iovDirOpens.find({dh.pid, dh.pidStartTime});
      // 无记录时也按最后一次关闭处理，有记录则先减一再判断是否归零。
      if (it == d.iovDirOpens.end() || --it->second <= 0) {
        // 仅擦除确实存在的计数项，避免使用尾后迭代器。
        if (it != d.iovDirOpens.end()) {
          // 移除已结清的进程记录，后续新打开会重新计数。
          d.iovDirOpens.erase(it);
        }
        // 记录本次清扫决定，释放计数锁后再访问映射表。
        lastOpen = true;
      }
    }
    // 遍历期间不持有目录计数锁，新的打开和注册仍可并发发生。
    auto &iovs = *d.iovs.iovs;
    // 最后关闭才读取槽位扫描上界，其他关闭把上界置零。
    auto n = lastOpen ? iovs.slots.nextAvail.load() : 0;
    // 按本轮取得的上界逐槽检查，不追逐扫描期间新增的尾部。
    for (int i = 0; i < n; ++i) {
      // 原子取出共享引用，使检查和按名撤销期间映射对象仍然有效。
      auto iov = iovs.table[i].load();
      // 跳过空槽，只有进程号和启动时间都匹配才清理该项。
      if (iov && iov->pid == dh.pid && iov->pidStartTime == dh.pidStartTime) {
        XLOGF(INFO, "unlinking iov {} symlink from dead pid {}", iov->key, dh.pid);
        // rmIov 按名称和属主重新查表，若同一用户并发替换同名项，取回的可能已是另一份映射。
        auto res = d.iovs.rmIov(iov->key.c_str(), meta::UserInfo{iov->user, meta::Gid{iov->user.toUnderType()}});
        // 撤销失败或未取回映射时跳过此项，继续清扫其余槽位。
        if (!res || !*res) {
          continue;
        }
        // 以实际移除的映射类型决定是否还要清理环表。
        if ((*res)->isIoRing) {
          // 关停轮询并摘除对应环，最后一个持有者释放后才能销毁环对象。
          d.iors.rmIoRing((*res)->iorIndex);
        // 仅对非共享且按路径注册的普通缓冲区尝试删除遗留文件，失败不打断扫描。
        } else if (!(*res)->isShared && !(*res)->fdRegistered && ::unlink((*res)->path.c_str()) == 0) {
          XLOGF(INFO, "unlinked shm file {} left by dead pid {}", (*res)->path, dh.pid);
        }
      }
    }
  }
  co_return;
}

// 区分无法解码的编号与可解码但查表失败的编号。
std::optional<Result<VirtAttrs>> IovsNode::dynEntry(meta::InodeId ino, const meta::UserInfo &ui) {
  // 依次比较保留的信号量编号，避免把别名当成普通描述符。
  for (int alias = 0; alias < meta::InodeId::kIovSemCount; ++alias) {
    // 匹配到具体别名时按其自身编号重建链接。
    if (ino == meta::InodeId::iovSem(alias)) {
      // 直接生成指向共享提交信号量的属性，无需访问用户映射表。
      return Result<VirtAttrs>(d.iors.lookupSem(alias));
    }
  }
  // 标签和载荷可解出整数描述符时再查实际槽位。
  if (auto iovd = d.iovs.iovDesc(ino)) {
    // 保留越界、空槽和属主不匹配等查询结果供上层区分。
    return d.iovs.statIov(*iovd, ui);
  }
  // 无法识别该编号时交回空值，由 getattr 走默认未找到路径。
  return std::nullopt;
}

}  // namespace hf3fs::fuse
