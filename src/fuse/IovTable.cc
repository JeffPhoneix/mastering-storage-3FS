#include "IovTable.h"

#include <folly/experimental/coro/BlockingWait.h>
#include <iostream>
#include <sys/mman.h>

#include "IoRing.h"
#include "fbs/meta/Common.h"

namespace hf3fs::fuse {

// 沿用共享内存对象保存的环参数类型，建环时直接传递超时和执行标志。
using hf3fs::lib::IorAttrs;

// 用共享内存名称打开的对象在虚拟链接中以此目录为前缀展示。
const Path linkPref = "/dev/shm";

// 挂载初始化时建立固定容量的注册表，供目录操作和环工作线程共用。
void IovTable::init(const Path &mount, int cap) {
  // 保留实际选用的挂载路径，后续注册和释放指标据此区分挂载点。
  mountName = mount.native();
  // 按配置的注册上限一次分配原子槽位，普通缓冲区与环共用这份额度。
  iovs = std::make_unique<AtomicSharedPtrTable<lib::ShmBuf>>(cap);
  // std::vector<folly::atomic_shared_ptr<lib::ShmBuf>> iovs(cap);
  // std::swap(iovs, iovs);
}

// 把链接名中的标识、内存分块和环调度参数汇集起来，供映射前校验。
struct IovAttrs {
  // 注册名首段是映射的 UUID，数据区对应请求的 bufId，环对应轮询绑定时传入的标识。
  Uuid id;
  // 以字节指定每个内存注册块的大小，零让共享缓冲区把整个映射当作一块。
  size_t blockSize = 0;
  // 默认按数据缓冲区注册，出现读环或写环后缀才改为队列内存。
  bool isIoRing = false;
  // 读环从存储取数据，写环把用户数据送往存储，普通缓冲区不靠这个字段定方向。
  bool forRead = true;
  // 非严格模式下正数指定每批请求数，负数的绝对值为上限，零自动分批，严格模式按提交标记划界。
  int ioDepth = 0;
  // 只有 t、f 或 p 后缀才构造环参数，IovsNode::symlink 建环时直接解引用，FuseIo 创建环时会写入 t。
  std::optional<IorAttrs> iora;
  // this registration came from hf3fs_iovshare(): the key carries a '.s'
  // suffix, and removing the registration must not unlink the owner's shm
  // 标记借用其他注册者文件的映射，进程退出清理时须保留原文件。
  bool shared = false;
};

// 按客户端生成的点分链接名解析注册属性，并拒绝相互冲突的参数。
static Result<IovAttrs> parseKey(const char *key) {
  // 先使用普通缓冲区的默认属性，再按后缀出现的顺序更新。
  IovAttrs iova;

  // 保留各段原文，数字和标记分别按所在字段的规则解释。
  std::vector<std::string> fnParts;
  // 以点切开首段标识和后续可选参数，链接目标的文件路径不参与解析。
  folly::split('.', key, fnParts);

  // 把第一段十六进制文本还原成请求端使用的二进制 UUID。
  auto idRes = Uuid::fromHexString(fnParts[0]);
  // 标识解析失败时直接返回，避免把无效键发布到请求索引。
  RETURN_ON_ERROR(idRes);
  // 保存解析出的标识供映射构造和后续按标识撤销注册。
  iova.id = *idRes;

  // 从第二段起逐个应用后缀，重复设置的数值以最后一次赋值为准。
  for (size_t i = 1; i < fnParts.size(); ++i) {
    auto dec = fnParts[i];
    // 首字符决定参数种类，没有匹配分支的首字符会被忽略。
    switch (dec[0]) {
      // 数据区按此字节数分块注册，ShmBufForIO::memh 要求单次非空请求的首尾字节落在同一块。
      case 'b': {  // block size
        // 跳过标记读取十进制字节数，此处没有检查数字后的剩余字符。
        auto i = atoll(dec.c_str() + 1);
        // 显式块大小必须为正，只有省略该段才能使用整段映射的默认值。
        if (i <= 0) {
          return makeError(StatusCode::kInvalidArg, "invalid block size set in shm key");
        }
        // 先保存正值，取得文件实际长度后再检查是否超出映射。
        iova.blockSize = (size_t)i;
        break;
      }

      // 共享注册只借用原文件，清退时需要与文件所有者的注册区分。
      case 's': {  // share registration created by hf3fs_iovshare()
        // 共享标记必须独占一段，不能带数值或其他尾缀。
        if (dec == "s") {
          // 把借用关系传给后续的进程退出清理流程。
          iova.shared = true;
        } else {
          // 以共享标记开头却未精确匹配的字段按未知后缀拒绝。
          return makeError(StatusCode::kInvalidArg, "unknown suffix '{}' in shm key", dec);
        }
        break;
      }

      // 读写环共用批量解析逻辑，方向由各自的首字符决定。
      case 'r':
      case 'w': {  // is io ring
        // atoll 未读到数字时得到零，非严格环按自动分批处理。
        auto i = atoll(dec.c_str() + 1);
        // if (i < 0) {
        //   return makeError(StatusCode::kInvalidArg, "invalid io depth set in shm key");
        // }
        // 选用环内存布局，后续按队列容量校验并跳过数据内存注册。
        iova.isIoRing = true;
        // 读标记让环走批量读取，写标记让环走批量写入。
        iova.forRead = dec[0] == 'r';
        // 把带符号的批量值交给环调度器决定每次领取多少条提交项。
        iova.ioDepth = i;
        break;
      }

      // 非严格环深度为负且超时非零时，jobsToProc 首次发现短批才开始计时，后续扫描再判断是否到期。
      case 't': {
        // 仅在尚无环参数时初始化，避免覆盖前面读到的执行标志。
        if (!iova.iora) {
          // 缺省超时和执行标志均为零，再单独填写本段的超时。
          iova.iora = IorAttrs{};
        }
        // 客户端把等待时长以十进制毫秒数写在标记后。
        auto i = atoi(dec.c_str() + 1);
        // 负等待时间无效，零表示不足一批也无需为凑批而等待。
        if (i < 0) {
          // 把非法超时连同原字段返回给注册方，停止解析剩余参数。
          return makeError(StatusCode::kInvalidArg, "invalid io job check timeout {}", dec.c_str() + 1);
        }
        // 每毫秒换算为一百万纳秒，先扩宽再乘以免在整型乘法中溢出。
        iova.iora->timeout = Duration(std::chrono::nanoseconds((uint64_t)i * 1000000));
        break;
      }

      // 客户端把环的多个执行选项编码成一个二进制字段。
      case 'f': {
        // 标志可能先于超时出现，已有参数对象时沿用其中的超时。
        if (!iova.iora) {
          // 为仅带执行选项的环准备默认值为零的参数对象。
          iova.iora = IorAttrs{};
        }
        // 记录转换停止的位置，用于发现未消费的尾部字符。
        char *ep;
        // 按二进制还原位掩码，保持各个环选项的位序。
        auto i = strtoull(dec.c_str() + 1, &ep, 2);
        // 只检查转换后是否还有字符，单独的 f 会得到零，无符号比较也不能排除负号。
        if (*ep != 0 || i < 0) {
          // 报告标志字段格式错误，不使用只解析了一部分的掩码。
          return makeError(StatusCode::kInvalidArg, "invalid io exec flags {}", dec.c_str() + 1);
        }
        // 保存掩码供环调度和读写选项判断使用。
        iova.iora->flags = i;
        break;
      }

      // 兼容旧客户端的优先级字段，新环不再据此区分调度优先级。
      case 'p':  // should be io ring, priority: no longer honored, accepted for released clients
        // 旧字段也算环参数，使普通缓冲区无法借此绕过后面的类型检查。
        if (!iova.iora) {
          // 只建立默认参数对象，不为旧优先级保存调度权重。
          iova.iora = IorAttrs{};
        }
        // 只核对标记后的首字符，允许低、高、普通三种旧值或省略值。
        switch (dec.c_str()[1]) {
          case 'l':
          case 'h':
          case 'n':
          case '\0':
            // 识别到兼容取值后继续解析下一段，不改变此前的环选项。
            break;
          default:
            // 其他首字符无法解释为已支持的旧优先级，返回参数错误。
            return makeError(StatusCode::kInvalidArg, "invalid priority set in shm key");
        }
        break;
    }
  }

  // 在全部后缀读完后再核对类型，允许环参数出现在方向标记之前。
  if (!iova.isIoRing && iova.iora) {
    // 没有读写环标记时拒绝仅适用于队列的选项。
    return makeError(StatusCode::kInvalidArg, "ioring attrs set for non-ioring");
  }
  // 共享文件注册不能兼作环，避免把借用的数据区解释为队列。
  if (iova.isIoRing && iova.shared) {
    // 发现两种用途并存就终止注册，尚未分配槽位或建立映射。
    return makeError(StatusCode::kInvalidArg, "share registration cannot be an ioring");
  }

  // 返回完整属性，文件长度和可容纳的队列项数仍由建表流程检查。
  return iova;
}

// 把动态链接的虚拟节点编号反解成槽号，不访问共享内存表。
std::optional<int> IovTable::iovDesc(meta::InodeId iid) {
  // 先排除其他虚拟节点类型以及占用低位编号的目录和提交信号量。
  if (iid.virtTag() != meta::InodeId::VirtTag::kIov || iid.virtPayload() < meta::InodeId::kIovEntryBase) {
    // 没有动态槽号时让目录节点继续按非注册项处理。
    return std::nullopt;  // the iovs dir itself, a submit-ios sem, or a foreign id
  }
  // 减去动态条目的起始值，恢复创建虚拟链接时编码的零基下标。
  auto desc = iid.virtPayload() - meta::InodeId::kIovEntryBase;
  // 高位保留给轮询和能力入口等固定节点，超出整数范围时不能截断为槽号。
  if (desc > (uint64_t)std::numeric_limits<int>::max()) {
    // 返回空值，避免高位编号截断后误指向低位缓冲区。
    return std::nullopt;
  }
  // 转换只保证整数可表示，实际容量、空槽和属主由属性查询检查。
  return (int)desc;
}

// 把一次虚拟链接注册转换为共享映射、槽位和两个查询索引，并向上层返回链接属性。
Result<std::pair<VirtAttrs, std::shared_ptr<lib::ShmBuf>>> IovTable::addIov(const char *key,
                                                                            const Path &shmPath,
                                                                            int memFd,
                                                                            pid_t pid,
                                                                            uint64_t pidStartTime,
                                                                            const meta::UserInfo &ui,
                                                                            folly::Executor::KeepAlive<> exec,
                                                                            storage::client::StorageClient &sc) {
  // 按分配和释放阶段记录映射次数，静态记录器首次初始化时绑定挂载名。
  static monitor::DistributionRecorder mapTimesCount("fuse.iov.times",
                                                     monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 统计每次映射或释放的完整字节数，与分块注册的指标分开。
  static monitor::DistributionRecorder mapBytesDist("fuse.iov.bytes",
                                                    monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 分配时增加映射总字节数，最后一个共享引用释放时才扣减。
  static monitor::CountRecorder shmSizeCount("fuse.iov.total_bytes",
                                             monitor::TagSet{{monitor::TagKey::kMountName, mountName}},
                                             false);
  // 分别计量建立和解除映射的耗时，便于与内存注册耗时区分。
  static monitor::LatencyRecorder allocLatency("fuse.iov.latency.map",
                                               monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 每个成功注册的内存块按配置块长采样，尾块实际长度可能较短。
  static monitor::DistributionRecorder ibRegBytesDist("fuse.iov.bytes.ib_reg",
                                                      monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录从启动注册到各块成功的耗时以及释放时注销所用的时间。
  static monitor::LatencyRecorder ibRegLatency("fuse.iov.latency.ib_reg",
                                               monitor::TagSet{{monitor::TagKey::kMountName, mountName}});

  // 先解析链接名确定缓冲区用途，再按用途校验链接目标。
  auto iovaRes = parseKey(key);
  // 名称或后缀不合法时原样返回解析错误，不消耗槽位。
  RETURN_ON_ERROR(iovaRes);

  // 保存本次映射使用的文件类型和字节长度。
  struct stat st;
  // 描述符注册直接查询已核验的文件，路径注册则按链接目标查询。
  auto statRes = memFd >= 0 ? fstat(memFd, &st) : stat(shmPath.c_str(), &st);
  // 查询失败时短路跳过模式检查，查询成功也只接受普通文件。
  if (statRes == -1 || !S_ISREG(st.st_mode)) {
    // 无法确定可映射的普通文件时以参数错误结束注册。
    return makeError(StatusCode::kInvalidArg, "failed to stat shm path or it's not a regular file");
  }

  // 零长度文件无法提供可用映射，也无法作为默认注册块。
  if (!st.st_size) {
    // 在申请槽号前拒绝没有数据空间的文件。
    return makeError(StatusCode::kInvalidArg, "empty shm file");
  // 指定的单块字节数不能超过整个文件，省略时的零值可通过。
  } else if (iovaRes->blockSize > (size_t)st.st_size) {
    // 块长越界时直接拒绝，避免进入共享缓冲区构造流程。
    return makeError(StatusCode::kInvalidArg, "invalid block size set in shm key");
  // 环扣除队列游标、信号量、保留区和判满空位后至少要容纳一条请求。
  } else if (iovaRes->isIoRing && IoRing::ioRingEntries((size_t)st.st_size) <= 0) {
    // 容量不足时无法建立可用的提交队列和完成队列。
    return makeError(StatusCode::kInvalidArg, "shm too small for an io ring");
  // 固定批量必须能整批放入环中，此比较没有对负批量取绝对值。
  } else if (iovaRes->isIoRing && iovaRes->ioDepth > IoRing::ioRingEntries((size_t)st.st_size)) {
    // 拒绝永远无法凑齐的正批量，避免队列一直等待。
    return makeError(StatusCode::kInvalidArg, "invalid io batch size set in shm key");
  }

  // 每次创建链接只尝试分配一次槽号，分配或映射失败都直接返回。
  while (true) {
    // 槽位分配器在内部加锁，优先复用回收的下标，再尝试扩展已分配范围。
    auto iovdRes = iovs->alloc();
    // 既无空闲下标又达到挂载上限时，本次注册没有可用位置。
    if (!iovdRes) {
      // 注册槽耗尽映射为 EMFILE，客户端不会因此改用另一种注册方式。
      return makeError(ClientAgentCode::kTooManyOpenFiles, "too many iovs allocated");
    }
    // 保留本次独占分配的下标，后续发布和失败回收都使用同一编号。
    auto iovd = *iovdRes;
    // 在最终属性查询成功前，默认由退出清理分支归还槽号。
    bool dealloc = true;
    // 把提前返回的槽号回收集中在作用域出口，覆盖两种映射方式的失败路径。
    SCOPE_EXIT {
      // 只有尚未移交给正常删除流程的槽号才由这里归还。
      if (dealloc) {
        // 这里只归还分配器中的编号，不会清空已写入的原子指针或撤销索引。
        iovs->dealloc(iovd);
      }
    };

    XLOGF(DBG, "iov desc allocated {}", iovd);

    // 从准备映射开始计时，后面的分块内存注册另计耗时。
    auto start = SteadyClock::now();
    // 复制用户编号文本供异步注册回调和延迟释放时标记指标。
    auto uids = std::to_string(ui.uid.toUnderType());

    // 两种映射方式先构造同一类型的对象，随后统一交由共享指针管理。
    lib::ShmBuf *buf = nullptr;
    // 非负描述符来自上层已经打开并核验的文件，零号同样有效。
    if (memFd >= 0) {
      // 从文件起点建立全长可读写共享映射，使守护进程与用户进程看到同一片内存。
      auto *mapped = mmap(nullptr, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, memFd, 0);
      // 映射失败时尚未构造缓冲区对象，退出保护会归还槽号。
      if (mapped == MAP_FAILED) {
        // 系统错误保留在消息中，kIovShmFail 对应 EACCES，不触发客户端的路径回退。
        return makeError(ClientAgentCode::kIovShmFail, fmt::format("failed to map iov memory: {}", strerror(errno)));
      }
      // 让缓冲区接管映射地址，不把上层临时打开的文件描述符交给它关闭。
      buf = new lib::ShmBuf((uint8_t *)mapped, st.st_size, iovaRes->blockSize, iovaRes->id);
      // 保留原始描述符目标文本供读取虚拟链接时返回。
      buf->path = shmPath;
      // 标明此目标没有可由进程退出清理逻辑删除的路径文件。
      buf->fdRegistered = true;
    } else {
      // 路径构造器内部会打开并映射文件，此处把构造失败转换为注册结果。
      try {
        // 从偏移零映射整个现有文件，末位假值指定按普通路径打开。
        buf = new lib::ShmBuf(shmPath, 0, st.st_size, iovaRes->blockSize, iovaRes->id, false);
      } catch (const std::exception &e) {
        // 将打开或映射失败归为共享内存错误，退出时回收预留的编号。
        return makeError(ClientAgentCode::kIovShmFail, std::string("failed to open/map shm for iov ") + e.what());
      }
    }

    // 表、环和在途请求共享同一映射，最后一个引用释放时才执行自定义删除器。
    std::shared_ptr<lib::ShmBuf> shm(
        buf,
        // 删除器复制用户编号并引用静态记录器，停机时须在记录器销毁前清空环表和缓冲区表。
        [uids,
         &shmSizeCount = shmSizeCount,
         &mapTimesCount = mapTimesCount,
         &mapBytesDist = mapBytesDist,
         &allocLatency = allocLatency,
         &ibRegLatency = ibRegLatency](auto p) {
          // 从最后一个引用消失时开始计算注销耗时。
          auto start = SteadyClock::now();
          // 已启动注册且末块句柄仍为空时才等整轮通知，末块已有句柄时可直接清空各块引用。
          folly::coro::blockingWait(p->deregisterForIO());
          // 以注销返回作为两个清理阶段的计时分界。
          auto now = SteadyClock::now();
          // 把可能等待注册收尾的时间记入注销阶段。
          ibRegLatency.addSample(now - start,
                                 monitor::TagSet{{monitor::TagKey::kInstance, "dereg"}, {monitor::TagKey::kUid, uids}});

          // 单独计算解除映射的开销，排除先前等待内存注册的时间。
          start = now;
          // 释放守护进程的虚拟地址区间，非所有者映射不会在此删除原文件。
          p->unmapBuf();
          // 按释放阶段和注册用户记录解除映射耗时。
          allocLatency.addSample(SteadyClock::now() - start,
                                 monitor::TagSet{{monitor::TagKey::kInstance, "free"}, {monitor::TagKey::kUid, uids}});

          // 每个缓冲区只在最后一次释放时计一次，撤下名称本身不计数。
          mapTimesCount.addSample(1,
                                  monitor::TagSet{{monitor::TagKey::kInstance, "free"}, {monitor::TagKey::kUid, uids}});
          // 解除映射后对象仍保留长度，按原始大小记录释放字节数。
          mapBytesDist.addSample(p->size,
                                 monitor::TagSet{{monitor::TagKey::kInstance, "free"}, {monitor::TagKey::kUid, uids}});
          // 从总量中扣除整个映射的大小，此处没有附加分配时的用户标签。
          shmSizeCount.addSample(-p->size);

          // 销毁已清理的对象，析构再次检查时注册状态已清除且映射地址已置空。
          delete p;
        });

    // 记录构造映射和建立共享管理所用时间，尚未启动后台分块注册。
    allocLatency.addSample(SteadyClock::now() - start,
                           monitor::TagSet{{monitor::TagKey::kInstance, "alloc"}, {monitor::TagKey::kUid, uids}});
    // 映射创建成功即计一次分配，不等待虚拟链接应答。
    mapTimesCount.addSample(1, monitor::TagSet{{monitor::TagKey::kInstance, "alloc"}, {monitor::TagKey::kUid, uids}});
    // 按整个文件长度记录本次分配，分块大小不影响映射字节数。
    mapBytesDist.addSample(shm->size,
                           monitor::TagSet{{monitor::TagKey::kInstance, "alloc"}, {monitor::TagKey::kUid, uids}});
    // 按注册用户增加当前映射字节数，引用存续期间保留这笔计量。
    shmSizeCount.addSample(shm->size, monitor::TagSet{{monitor::TagKey::kUid, uids}});

    // 保留完整链接名，列目录和进程退出清扫时都需要复用它。
    shm->key = key;
    // 属性查询和列目录使用映射后的业务 UID，描述符属主检查用的是调用者的原始 UID。
    shm->user = ui.uid;
    // 把借用标记交给退出清扫逻辑，避免删除其他注册者的共享文件。
    shm->isShared = iovaRes->shared;
    // 用发起注册的线程组编号与目录句柄所属进程匹配。
    shm->pid = pid;
    // 保存 /proc 中的启动滴答数，releasedir 按进程号和启动值匹配，零值无法匹配已确认的目录属主。
    shm->pidStartTime = pidStartTime;
    // 删除时上层据此区分需要拆除的环和普通数据缓冲区。
    shm->isIoRing = iovaRes->isIoRing;
    // 建环时据此选择从存储读取还是向存储写入。
    shm->forRead = iovaRes->forRead;
    // 保留批量的符号和大小，供环领取提交项时判断是否等待。
    shm->ioDepth = iovaRes->ioDepth;
    // 复制可选参数供上层建环时读取超时与执行标志。
    shm->iora = iovaRes->iora;

    // std::shared_ptr<lib::ShmBuf> empty;
    // if (!iov.compare_exchange_strong(empty, shm)) {
    //   continue;
    // }

    // the idx should be reserved by us
    // 先向预留槽原子发布共享引用，此时扫描槽位的读者已可能看到它，两个索引尚未更新。
    iovs->table[iovd].store(shm);

    // 在启动注册前重新取时，后续每块的样本都从这一时刻累计。
    start = SteadyClock::now();
    // 按值捕获块长、起点和用户，后台逐块成功时无需访问本次调用的栈变量。
    auto recordMetrics = [blockSize = shm->blockSize, start, uids]() mutable {
      // 回调只收到成功通知，按统一块长采样而非最后一块实际剩余的字节数。
      ibRegBytesDist.addSample(blockSize,
                               monitor::TagSet{{monitor::TagKey::kInstance, "reg"}, {monitor::TagKey::kUid, uids}});
      // 各块共用起点，因此样本包含排队及之前各块的注册时间。
      ibRegLatency.addSample(SteadyClock::now() - start,
                             monitor::TagSet{{monitor::TagKey::kInstance, "reg"}, {monitor::TagKey::kUid, uids}});
    };

    // 环只承载提交与完成队列，只有普通数据区需要供存储客户端执行远程内存访问。
    if (!iovaRes->isIoRing) {  // io ring bufs don't need to be registered for ib io
      // IovsNode 传入后台执行器，blockingWait 只等任务投递，IoRing::process 仍可能在 memh 中等目标块。
      // 单块失败只记日志，不重试也不通知该块，整轮结束的通知不能唤醒该块的等待者。
      folly::coro::blockingWait(shm->registerForIO(exec, sc, recordMetrics));
    }

    {
      // 独占名称索引以排斥同名查找和删除，释放后才获取标识索引锁。
      std::unique_lock lock(iovdLock_);
      // 完整名称直接指向本次槽号，已有同名映射会被覆盖。
      iovds_[key] = iovd;
    }

    {
      // 独占标识索引，与按批查找缓冲区的共享锁互斥，两份索引分阶段可见。
      std::unique_lock lock(shmLock);
      // 让提交项可以按 UUID 找到槽位，后缀不同但标识相同也会覆盖原值。
      shmsById[iovaRes->id] = iovd;
    }

    XLOGF(DBG, "iov {} with id {} set to desc {} uid {} shm uid {}", key, shm->id, iovd, ui.uid, shm->user);

    // 按实际槽位重新读取并检查属主，用与后续属性查询相同的规则生成链接应答。
    auto statRes = statIov(iovd, ui);
    // 此时两个索引都已写入，查询失败会触发槽号归还但没有显式撤销索引。
    RETURN_ON_ERROR(statRes);

    // 注册成功后取消退出回收，槽号留给正常移除流程释放。
    dealloc = false;
    // 环要等 addIoRing 成功才回填 iorIndex，门铃失配、接入失败或建环失败时上层按名称尝试撤销登记。
    return std::make_pair(*statRes, iovaRes->isIoRing ? shm : std::shared_ptr<lib::ShmBuf>());
  }
}

// 先按用户核验注册名，再依次移除两个查询入口和槽位并返回映射引用。
Result<std::shared_ptr<lib::ShmBuf>> IovTable::rmIov(const char *key, const meta::UserInfo &ui) {
  XLOGF(DBG, "to rm iov {}", key);

  // 复用名称查找和属主校验，取得编码原槽号的虚拟节点属性。
  auto res = lookupIov(key, ui);
  // 名称不存在、槽位失效或用户不符时不修改任何索引。
  RETURN_ON_ERROR(res);

  {
    // 查找时的共享锁已经释放，重新独占名称索引以执行删除。
    std::unique_lock lock(iovdLock_);
    // 这里只检查名称是否还在，若其间同名登记被替换，不会复核它是否仍指向首次查到的槽号。
    if (!iovds_.erase(key)) {
      // 名称已消失时停止清理，避免重复归还同一个槽号。
      return makeError(MetaCode::kNotFound, std::string("iov key not found ") + key);
    }
  }

  {
    // 从已通过注册解析的名称重新取出 UUID，局部结果只在此作用域使用。
    auto res = parseKey(key);

    // 等待持共享锁的批量查找完成，写锁期间不允许新请求通过该索引取引用。
    std::unique_lock lock(shmLock);
    // 仅按 UUID 擦除入口，不比较它当前指向的槽号。
    shmsById.erase(res->id);
  }

  // 离开内部作用域后使用首次查到的虚拟节点编号反解下标。
  auto iovd = iovDesc(res->id);
  // 先取引用供上层检查环编号和文件清理标记，若槽位已经清空则取到空指针。
  auto shm = iovs->table[*iovd].load();
  // remove 另做一次原子交换，换出非空指针才退号，已取得引用的请求仍可使用旧映射。
  iovs->remove(*iovd);

  // 把取出的引用交给删除或清扫调用方，最后一次释放才负责注销和解映射。
  return shm;
}

// 按槽号生成当前用户能访问的虚拟链接属性，不重新打开底层文件。
Result<VirtAttrs> IovTable::statIov(int iovd, const meta::UserInfo &ui) {
  // 先排除负值和超出固定容量的编号，再把它作为数组下标。
  if (iovd < 0 || iovd >= (int)iovs->table.size()) {
    // 无法定位的编号按目录项不存在返回。
    return makeError(MetaCode::kNotFound, "invalid iov desc");
  }

  // 原子取得本次查询的共享引用，即使随后移除槽位也能读取对象字段。
  auto shm = iovs->table[iovd].load();
  // 编号在容量内仍可能尚未发布映射，或已经被并发删除。
  if (!shm) {
    // 空槽按不存在返回，附带当时的分配边界便于区分空洞和未使用区域。
    return makeError(MetaCode::kNotFound,
                     fmt::format("iov desc {} not found, next avail {}", iovd, iovs->slots.nextAvail.load()));
  }

  // 用映射保存的用户编号核对请求身份，防止按猜测的槽号读取其他用户的链接。
  if (shm->user != ui.uid) {
    XLOGF(ERR, "statting user {} iov belongs to {}", ui.uid, shm->user);
    // 槽位存在但归属不同，明确返回权限错误。
    return makeError(MetaCode::kNoPermission, "iov not for user");
  }

  XLOGF(DBG, "iovd stat ok {}", iovd);

  // addIov 的两条构造路径都将 useShmOpen 设为假，readlink 因而保留原路径或 fd: 目标。
  auto path = shm->useShmOpen ? (linkPref / shm->path) : shm->path;
  // 把槽号编码到虚拟节点中，用请求用户和组构造仅属主可读的链接属性。
  return makeVirtSymlink(meta::InodeId::iov(iovd), path.native(), 0400, ui.uid.toUnderType(), ui.gid.toUnderType());
}

// 将目录中的完整注册名解析为槽号，再按请求身份查询槽内属性。
Result<VirtAttrs> IovTable::lookupIov(const char *key, const meta::UserInfo &ui) {
  XLOGF(DBG, "looking up iov {}", key);

  // 只把整数下标带出锁区，避免在解锁后继续使用哈希表迭代器。
  int iovd = -1;
  {
    // 共享持锁允许并发查名，同时阻止注册覆盖或删除当前名称。
    std::shared_lock lock(iovdLock_);
    // 使用含所有后缀的原始文件名精确匹配，不能只给缓冲区标识。
    auto it = iovds_.find(key);
    // 没有名称记录时无法从该目录入口定位映射。
    if (it == iovds_.end()) {
      // 返回名称不存在，跳过后续的槽位和权限检查。
      return makeError(MetaCode::kNotFound, std::string("iov key not found ") + key);
    } else {
      iovd = it->second;
    }
  }

  // 解锁后槽号可能已被复用，statIov 核对当前属主，但不再比较原注册名。
  return statIov(iovd, ui);
}

// std::string IovTable::nextAvail(const meta::UserInfo &) const {
//   std::string res;
//   {
//     std::shared_lock lock(lock_);
//     if (nextAvail_ == (int)iovs.size()) {
//       if (free_.empty()) {
//         res = "N/A";
//       } else {
//         res = std::to_string(free_.back());
//       }
//     } else {
//       res = std::to_string(nextAvail_);
//     }
//   }

//   auto crs = lookupNextAvail().data().asFile().length - res.size() - 1;
//   for (size_t i = 0; i < crs; ++i) {
//     res += '\r';
//   }

//   return res + '\n';
// }

// 按槽位枚举当前用户可见的注册项，并在其前面放入提交信号量别名。
VirtEntries IovTable::listIovs(const meta::UserInfo &ui) {
  // 读取一次下次分配的位置作为扫描上界，其中可能包含已回收的空槽。
  auto n = iovs->slots.nextAvail.load();
  // 把目录项保存在共享容器中，调用方还会追加轮询和能力链接。
  auto entries = std::make_shared<std::vector<VirtEntry>>();
  // 按扫描上界和三个固定别名预留空间，实际条目数取决于空槽和用户过滤。
  entries->reserve(n + 3);

  // 逐个列出旧优先级对应的别名，它们指向同一个提交信号量。
  for (int alias = 0; alias < meta::InodeId::kIovSemCount; ++alias) {
    // 用同一别名编号生成名称和虚拟属性，使枚举结果与按名查找一致。
    entries->push_back(VirtEntry{IoRingTable::semName(alias), IoRingTable::lookupSem(alias)});
  }

  // 只遍历开始时取得的下标范围，各槽独立读取，不保证整个目录处于同一时刻。
  for (int i = 0; i < n; ++i) {
    // 持有当前槽的共享引用直到本轮结束，允许其他线程同时撤下表项。
    auto iov = iovs->table[i].load();
    // 跳过尚未填入或已经移除的槽位，也不暴露其他用户的注册名。
    if (!iov || iov->user != ui.uid) {
      // 继续检查后面的槽位，空洞并不表示扫描已到末尾。
      continue;
    }

    // 按与单项属性查询相同的规则还原链接目标，保留描述符注册文本。
    auto path = iov->useShmOpen ? (linkPref / iov->path) : iov->path;
    // 把完整注册名和按当前槽号生成的链接属性一次加入目录结果。
    entries->push_back(VirtEntry{
        iov->key,
        makeVirtSymlink(meta::InodeId::iov(i), path.native(), 0400, ui.uid.toUnderType(), ui.gid.toUnderType())});
  }

  // 返回已过滤的目录项，固定的轮询和能力链接留给虚拟目录节点补齐。
  return entries;
}
}  // namespace hf3fs::fuse
