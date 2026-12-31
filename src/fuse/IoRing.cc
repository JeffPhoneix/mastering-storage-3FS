#include "IoRing.h"

#include <algorithm>
#include <folly/experimental/coro/Collect.h>
#include <optional>
#include <type_traits>
#include <utility>

#include "PioV.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Schema.h"
#include "fuse/BlobUsrbio.h"
#include "fuse/FuseClients.h"
#include "fuse/FuseOps.h"
#include "lib/api/hf3fs_fuse_io.h"

namespace hf3fs::fuse {
// 工作协程处理一个已领取的任务，把普通文件和对象控制文件的结果合并后发布。
CoTask<void> IoRing::process(
    const IoRingJob &job,
    IoRingProcessState &state,
    storage::client::StorageClient &storageClient,
    const storage::client::IoOptions &storageIo,
    UserConfig &userConfig,
    std::function<CoTask<void>(std::vector<std::shared_ptr<RcInode>> &, const IoArgs *, const IoSqe *, int)>
        &&lookupFiles,
    std::function<void(std::vector<Result<lib::ShmBufForIO>> &, const IoArgs *, const IoSqe *, int)> &&lookupBufs) {
  // 统计从工作协程进入处理函数到完成通知后的总耗时，不含任务排队。
  static monitor::LatencyRecorder overallLatency("fuse_io.piov.overall",
                                                 monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录每轮提交前的准备耗时，重试也会另记一轮。
  static monitor::LatencyRecorder prepareLatency("fuse_io.piov.prepare",
                                                 monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 统计等待向量读写执行返回的时长。
  static monitor::LatencyRecorder submitLatency("fuse_io.piov.submit",
                                                monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录最后一次执行返回后到通知完成的收尾耗时。
  static monitor::LatencyRecorder completeLatency("fuse_io.piov.complete",
                                                  monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 按单条请求采集剥离批尾标记后的字节数。
  static monitor::DistributionRecorder ioSizeDist("fuse_io.piov.io_size",
                                                  monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录原任务的请求数，区别于拆分后的块操作数。
  static monitor::DistributionRecorder ioDepthDist("fuse_io.piov.io_depth",
                                                   monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 统计整批请求的字节总量，包含准备阶段失败的项。
  static monitor::DistributionRecorder totalBytesDist("fuse_io.piov.total_bytes",
                                                      monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录本批涉及的不同文件节点数。
  static monitor::DistributionRecorder distinctFilesDist("fuse_io.piov.distinct_files",
                                                         monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录本批涉及的不同共享缓冲区数。
  static monitor::DistributionRecorder distinctBufsDist("fuse_io.piov.distinct_bufs",
                                                        monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 累加最终返回的正字节数，包含成功补零的数据。
  static monitor::CountRecorder bwCount("fuse_io.piov.bw", monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
  // 记录文件打开权限或缓冲区归属不符的项，观察模式也计数。
  static monitor::CountRecorder unauthorizedCount("fuse_io.piov.unauthorized",
                                                  monitor::TagSet{{monitor::TagKey::kMountName, mountName}});

  // 分阶段计时会更新起点，另留一份固定起点计算总耗时。
  auto start = SteadyClock::now(), overallStart = start;
  // 环的读写方向决定整批使用的操作标签。
  std::string ioType = forRead_ ? "read" : "write";
  // 按注册环的用户归集指标，工作协程本身可服务多个用户。
  auto uids = std::to_string(userInfo_.uid.toUnderType());
  // 将方向和用户标签复用于本批各阶段的采样。
  const monitor::TagSet ioTags{{monitor::TagKey::kIo, ioType}, {monitor::TagKey::kUid, uids}};

  // 根据环注册者取得读空洞、权限检查和布局刷新配置。
  auto &config = userConfig.getConfig(userInfo_);

  // 作用域退出时清理协程临时状态，先释放写凭据再放下节点引用。
  auto clearState = state.clearOnExit();
  // 使用任务领取时复制的描述符，共享提交槽可能已被新请求复用。
  const auto &sqes = job.sqes;
  // 后续向量按扩批后的任务长度对齐。
  auto toProc = job.size();
  // 保留原提交尾标用于日志还原位置，不用它重新读取提交项。
  auto spt = job.sqeProcTail;
  // 结果下标始终对应任务内位置，过滤和重试都不重新编号。
  auto &res = state.res;
#ifdef FUSE_READ_ONLY
  // 只读构建直接拒绝整批写请求，不进入文件或缓冲区查找。
  if (!forRead_) {
    // 为每项写入只读状态，仍走函数末尾统一完成路径。
    res.assign(toProc, static_cast<ssize_t>(-StatusCode::kReadOnlyMode));
  } else
#endif
      // 普通构建也要按注册用户检查写限制，读取不受此分支影响。
      if (!forRead_ && userConfig.readonly(userInfo_)) {
    // Poll-backed rings still publish these error completions below.
    // 只读错误也占用原先预留的完成槽，文件和对象写都跳过准备阶段。
    res.assign(toProc, static_cast<ssize_t>(-StatusCode::kReadOnlyMode));
  } else {
    // 先用零填满结果向量，后续按项覆盖错误或累计块操作长度。
    res.assign(toProc, 0);

    XLOGF(DBG, "got io job {}", (void *)this);

    // 分别统计请求条数和请求字节数，均在逐项校验前累加。
    size_t iod = 0, totalBytes = 0;

    // 保存文件表查询得到的强引用，允许回调离开后释放文件表锁。
    auto &inodes = state.inodes;
    // 按原始请求数预留位置，查询回调按顺序追加结果。
    inodes.reserve(toProc);
    // 回调在节点表共享锁内按参数槽取文件号，未命中也追加空占位。
    co_await lookupFiles(inodes, ringSection, sqes.data(), toProc);

    // 缓冲区查找错误与成功的映射一起按原顺序保存。
    auto &bufs = state.bufs;
    // 给每个提交项预留一份映射查询结果。
    bufs.reserve(toProc);
    // 回调在共享区表读锁内查找映射，命中上次缓存的标识时复用映射并套用本项偏移。
    lookupBufs(bufs, ringSection, sqes.data(), toProc);

    // 锁集合跨越存储等待和本地写收尾，直到文件分支主动释放。
    InodeIoGate::WriteLocks writeLocks;
    // 普通写先取得节点共享锁，阻止本挂载的独占截断穿插其中。
    if (!forRead_) {
      // 收集节点号与锁的对应关系，供后续统一排序。
      InodeIoGate::Gates gates;
      // 逐项查找本批涉及的节点，同一文件可能出现多次。
      for (size_t i = 0; i < inodes.size(); ++i) {
        // 无本地节点时没有可取得的锁，留给后面的分流和错误检查。
        if (!inodes[i]) continue;
        // 用任务内下标关联已查到的节点和提交副本。
        const auto &sqe = sqes[i];
        // 从共享参数中取节点号作为去重和排序键。
        auto id = InodeId(ringSection[sqe.index].fileIid);
        // 同一节点只取一次共享锁，避免重复取锁排在等待中的独占者之后。
        if (std::none_of(gates.begin(), gates.end(), [&](const auto &entry) { return entry.first == id; })) {
          // 锁指针借自上面保留的节点强引用。
          gates.emplace_back(id, &inodes[i]->ioGate);
        }
      }
      // 按节点号排序后依次取共享锁，避免多文件批次以相反顺序等待。
      writeLocks = co_await InodeIoGate::lockWrites(std::move(gates));
    }
    // A missing ticket means preparation failed before any write could be
    // submitted. Such failures must not discard the inode's existing length hint.
    // 写凭据按原请求位置保存，标识哪些写需要完成记账。
    auto &writeTickets = state.writeTickets;
    // 读任务不启动写计数，也无需分配写凭据。
    if (!forRead_) {
      // 先为所有写保留空凭据，只有准备成功才填入有效值。
      writeTickets.resize(toProc);
    }
    // Direct reads are replied up to the length sampled before storage (DirectReadState).
    // HF3FS_IOR_FORBID_READ_HOLES callers get the raw storage result instead.
    // 此开关控制读尾补零和裁剪，块间空洞另由 finishIo 按环标志处理。
    const auto zerofill = forRead_ && config.read_hole_zerofill() && !(flags & HF3FS_IOR_FORBID_READ_HOLES);
    // 采样记录读前截断序号、写计数和可补零的长度上界。
    auto &readSamples = state.readSamples;
    // 暂存需要排除本挂载截断后再读的请求。
    auto &slowReads = state.slowReads;
    // 只有按采样边界回复的读取才需要逐项保存状态。
    if (zerofill) {
      // 保留原下标，即使部分请求随后校验失败也不会错位。
      readSamples.resize(toProc);
    }

    // 节点引用和其中的布局快照分开保存，允许后续比较刷新前后的布局。
    auto &inodeWithTimes = state.inodeWithTimes;
    // 与节点查询结果等长，未找到节点的位置保持为空。
    inodeWithTimes.resize(inodes.size());
    // 逐项固定本轮拆块使用的节点版本。
    for (auto i = 0u; i < inodes.size(); i++) {
      // 只对已找到的节点读取快照，控制文件可走独立路径。
      if (inodes[i]) {
        // 原子取得带时间的快照，其他协程替换缓存不改变已保留的版本。
        inodeWithTimes[i] = inodes[i]->inode.load();
      }
    }

    // 普通文件请求经筛选后进入向量读写列表。
    auto &piovArgsVec = state.piovArgsVec;
    // 按全部请求均能执行的情况预留容量。
    piovArgsVec.reserve(toProc);
    // 对象控制文件有独立记录格式，单独收集后按记录执行。
    std::vector<BlobUsrbioIo> blobIos;  // SQEs on blob control files, served by processBlobUsrbio
    // 保存对象记录到任务原下标的映射，供最后合并结果。
    std::vector<size_t> blobIdx;
    // 按任务顺序核验每项并分流，单项准备失败不阻止后续项。
    for (int i = 0; i < toProc; ++i) {
      // 从原尾标还原物理位置，仅用于追踪日志。
      auto idx = (spt + i) % entries;
      // 从任务副本取出参数索引及用户标记。
      auto sqe = sqes[i];

      XLOGF(DBG, "to proc idx {} proc tail {} sqe {}", idx, spt, sqe.index);

      // 通过参数索引读取仍由客户端保留的共享请求内容。
      const auto &args = ringSection[sqe.index];

      XLOGF(DBG, "args {} buf off {}", (void *)&args, args.bufOff);

      // 即使随后权限或映射校验失败也计入提交深度。
      ++iod;
      // 只累加数据长度，排除严格批次的最高位标志。
      totalBytes += args.getIoLen();
      // 将共享区中的原始标识转换为去重集合使用的类型。
      Uuid id;
      // 按固定字节数复制，标识不以字符串结束符分隔。
      memcpy(id.data, args.bufId, sizeof(id.data));
      // 统计文件和缓冲区的不同标识，连续重复项可跳过查表。
      state.addDistinctIds(args.fileIid, id);

      // 逐项记录请求长度，区别于完成后统计的实际字节数。
      ioSizeDist.addSample(args.getIoLen(), ioTags);

      // 先识别特殊控制文件，避免按普通节点缺失提前拒绝。
      const auto isBlob = isBlobUsrbio(args.fileIid);
      // 普通文件必须能在当前挂载的节点表中找到。
      if (!isBlob && !inodes[i]) {
        // 缺失节点时在原位置记录非文件错误。
        res[i] = -static_cast<ssize_t>(MetaCode::kNotFile);
        // 本项不再访问节点或尝试拆块。
        continue;
      }

      // 检查该项的共享区查找结果，失败时不能构造数据地址。
      if (!bufs[i]) {
        // 保留回调返回的具体状态，统一发布时再转系统错误号。
        res[i] = -static_cast<ssize_t>(bufs[i].error().code());
        // 跳过本项的权限和内存注册检查。
        continue;
      }

      // The ring names the file and the buffer by id, the kernel has checked neither: the ring's
      // user must hold the file open for this IO and have registered the buffer itself.
      // A blob control file stands for its directory: processBlobUsrbio checks the user's
      // opens of it and the directory ACL per record.
      // 普通文件按用户和读写方向核对打开记录，控制文件交给对象路径逐条核验。
      auto opened = isBlob || inodes[i]->userOpens.allows(userInfo_.uid, forRead_);
      // 文件打开权限和缓冲区注册用户任一不符都触发审计。
      if (!opened || bufs[i]->user() != userInfo_.uid) {
        // 即使配置仅告警也保留此次不匹配的计数。
        unauthorizedCount.addSample(1, ioTags);
        XLOGF_EVERY_MS(
            WARN,
            1000,
            "usrbio ring {} of uid {}: unauthorized {} of inode {}, file open for it: {}, buffer of uid {}{}",
            name,
            userInfo_.uid,
            ioType,
            InodeId(args.fileIid),
            opened,
            bufs[i]->user(),
            config.usrbio_enforce_access() ? "" : " (not enforced)");
        // 此处可配置为只告警，对象分支仍会独立检查控制文件打开记录和目录权限。
        if (config.usrbio_enforce_access()) {
          // 将权限不足写到本项结果，其他请求仍可执行。
          res[i] = -static_cast<ssize_t>(MetaCode::kNoPermission);
          // 在取得内存句柄和启动写计数前结束本项。
          continue;
        }
      }

      // 已启动注册但尚无句柄时等待该块的通知，注册失败未发通知可能阻塞整批。
      auto memh = co_await bufs[i]->memh(args.getIoLen());
      // 首尾字节分属不同注册块时，memh 在等待前就返回参数错误。
      if (!memh) {
        // 跨块的 kInvalidArg 留给完成路径转换，本层不拆成多个注册区间重试。
        res[i] = -static_cast<ssize_t>(memh.error().code());
        // 未取得句柄时不能将缓冲区交给存储客户端。
        continue;
      // 即使查询返回成功，数据指针与句柄本身也必须都有效。
      } else if (!bufs[i]->ptr() || !*memh) {
        XLOGF(ERR, "{} is null when doing fuse io", *memh ? "buf ptr" : "memh");
        // 缺少任一地址都标记为共享缓冲区故障。
        res[i] = -static_cast<ssize_t>(ClientAgentCode::kIovShmFail);
        // 阻止后续对象或文件路径解引用空指针。
        continue;
      }

      // 控制文件请求无需普通文件的写凭据和布局拆分。
      if (isBlob) {
        // 记录控制文件号、文件偏移、数据地址、长度及借用的内存句柄。
        blobIos.push_back(BlobUsrbioIo{args.fileIid, args.fileOff, bufs[i]->ptr(), args.getIoLen(), *memh});
        // 把紧凑对象列表的当前位置对应回原任务下标。
        blobIdx.push_back(i);
        // 留待对象分支处理，不加入文件读写列表。
        continue;
      }

      // 普通写在生成任何块操作前登记本地写入。
      if (!forRead_) {
        // 按写入末端检查并按需扩展动态条带，成功后取得带截断版本的写凭据。
        auto beginWrite = co_await inodes[i]->beginWrite(userInfo_,
                                                         *AsyncFuse::getFuseClientsInstance().metaClient,
                                                         args.fileOff,
                                                         args.getIoLen());
        // 动态条带准备失败时本项尚未交给存储层。
        if (beginWrite.hasError()) {
          // 记录准备错误并保持对应凭据为空。
          res[i] = -static_cast<ssize_t>(beginWrite.error().code());
          // 后续收尾会跳过此项，保留节点已有长度提示。
          continue;
        }
        // 转移凭据所有权，由文件分支在结果确定后结束写计数。
        writeTickets[i] = std::move(*beginWrite);
      }

      // 保存能跨布局刷新和截断重读复用的普通请求参数。
      IoRingProcessState::PiovArgs piovArgs;
      // 以任务下标作为块操作的用户上下文，合并时找回原结果。
      piovArgs.idx = i;
      // 使用文件内偏移计算块号，缓冲区偏移已包含在映射视图中。
      piovArgs.off = args.fileOff;
      // 传给拆分器的长度不含严格提交标志。
      piovArgs.len = args.getIoLen();
      // 借用注册句柄，本批缓冲区引用会保留到异步处理结束。
      piovArgs.memh = *memh;
      // 需要按文件长度补零时，在请求进入存储之前采样。
      if (zerofill) {
        // 先取截断序号再记录写计数和边界，读后复核是否仍可采用。
        readSamples[i] = inodes[i]->directRead.sample();
        // 奇数表示本挂载正在截断，当前采样不能作为回复依据。
        if (readSamples[i].truncateSeq & 1) {
          // This mount's truncate is in progress: read under the IO gate below.
          // 把本项留到取得共享锁后首次执行。
          slowReads.push_back(piovArgs);
          // 跳过无锁首轮读取，避免使用截断中的长度。
          continue;
        }
      }
      // 其余准备成功的普通请求进入本轮执行集合。
      piovArgsVec.push_back(piovArgs);
    }

    // 在布局重试前固定原任务的文件数和缓冲区数。
    auto [distinctFileCount, distinctBufCount] = state.distinctCounts();
    // Run the IOs of piovArgsVec, again for those whose layout changed.
    // 每轮重新建立块操作，只有需要跟随新布局的请求进入下一轮。
    auto runIos = [&]() -> CoTask<void> {
      // 列表为空时无需访问存储，重试集合耗尽后也从这里结束。
      while (!piovArgsVec.empty()) {
        // indexed by the original io index (piovArgs.idx / userCtx), which ranges over [0, toProc),
        // so it must be sized by res.size() rather than piovArgsVec.size() (the latter can be
        // smaller when some ios failed early or on layout-refresh retries).
        // 缺块标记按块操作携带的原始请求下标寻址。
        auto &hasChunkNotFound = state.hasChunkNotFound;
        // 每轮清除上次缺块结果，数组长度覆盖所有原始下标。
        hasChunkNotFound.assign(res.size(), false);
        // 向量执行器按布局和分片限制拆块，结果直接写回本批数组。
        lib::agent::PioV ioExec(storageClient, config.chunk_size_limit(), res, &hasChunkNotFound);
        // 遍历当前执行子集，其他项保留上一阶段的结果。
        for (auto &piovArgs : piovArgsVec) {
          // 重读前清零原结果，避免把两轮返回的字节数累加。
          res[piovArgs.idx] = 0;
          // 按环方向拆成读或写操作，沿用节点快照、数据起址和注册句柄。
          auto addRes = forRead_ ? ioExec.addRead(piovArgs.idx,
                                                  inodeWithTimes[piovArgs.idx]->inode,
                                                  piovArgs.off,
                                                  piovArgs.len,
                                                  bufs[piovArgs.idx]->ptr(),
                                                  *piovArgs.memh)
                                 : ioExec.addWrite(piovArgs.idx,
                                                   inodeWithTimes[piovArgs.idx]->inode,
                                                   piovArgs.off,
                                                   piovArgs.len,
                                                   bufs[piovArgs.idx]->ptr(),
                                                   *piovArgs.memh);
          // 拆块过程中查找链或块号失败时，前面的块可能已经入列。
          if (!addRes) {
            // 保留该项拆分错误，仍执行列表里已经生成的块操作。
            res[piovArgs.idx] = -static_cast<ssize_t>(addRes.error().code());
          }
        }

        // 在存储提交前分隔准备阶段和执行阶段。
        auto now = SteadyClock::now();
        // 统计自上一阶段切换以来的准备时间。
        prepareLatency.addSample(now - start, ioTags);
        // 将计时起点移到本轮存储调用前。
        start = now;

        // 每次执行都记录原任务规模，布局重试不会缩小这些统计值。
        ioDepthDist.addSample(iod, ioTags);
        // 请求字节总量包含所有提交项，区别于实际下发的块大小。
        totalBytesDist.addSample(totalBytes, ioTags);
        // 文件分散程度按原任务去重数量采样。
        distinctFilesDist.addSample(distinctFileCount, ioTags);
        // 同一注册区的多个偏移只贡献一个缓冲区。
        distinctBufsDist.addSample(distinctBufCount, ioTags);

        XLOGF(DBG, "to exec ios for job {}", (void *)this);

        // 等待存储客户端批量操作返回，批调用成功后还要合并各块结果。
        auto execRes =
            // 读路径将本环用户身份传给批量读取。
            co_await (forRead_ ? ioExec.executeRead(userInfo_,
                                                    // 在协程私有选项副本上应用允许读取未提交数据的环标志。
                                                    state.prepareReadOptions(storageIo.read(),
                                                                             flags & HF3FS_IOR_ALLOW_READ_UNCOMMITTED))
                               // 写路径沿用挂载的写选项执行已拆出的块操作。
                               : ioExec.executeWrite(userInfo_, storageIo.write()));

        XLOGF(DBG, "io executed for job {}", (void *)this);

        // 等待结束后重新取时，包含存储客户端内部重试耗时。
        now = SteadyClock::now();
        // 记录本轮等待批量执行的时间。
        submitLatency.addSample(now - start, ioTags);
        // 从此处开始累计结果合并、刷新或最终收尾的耗时。
        start = now;

        // 批调用本身失败时没有可按正常路径汇总的完整块结果。
        if (!execRes) {
          // 遍历整个任务的结果数组，范围可能大于本轮重试子集。
          for (auto &r : res) {
            // 已有负错误优先保留，零和此前成功的正值都会被覆盖。
            if (r >= 0) {
              // 将批调用失败状态写回这些位置，对象项稍后单独回填。
              r = -static_cast<ssize_t>(execRes.error().code());
            }
          }
        } else {
          // 同一读请求短读或缺块后又读到数据，若此前无错误就按环标志补零或记 kHoleInIoOutcome。
          ioExec.finishIo(!(flags & HF3FS_IOR_FORBID_READ_HOLES));
        }

        // 用另一份列表收集本轮确定需要重读的请求。
        auto &piovArgsRetry = state.piovArgsRetry;
        // 清掉上次交换留下的旧执行项，避免重复重试。
        piovArgsRetry.clear();
        // 只对读取遇到的缺块检查布局迁移。
        if (forRead_) {
          // 分别判断当前子集每项所用快照是否可能已经过时。
          for (auto &piovArgs : piovArgsVec) {
            // 未配置布局过期时间时不触发此处的元数据查询。
            auto layoutTimeout = config.migration_layout_timeout();
            // 必须同时满足本轮缺块、启用过期检查且快照年龄超过阈值。
            if (hasChunkNotFound[piovArgs.idx] && layoutTimeout &&
                SteadyClock::now() - inodeWithTimes[piovArgs.idx]->inodeUpdateTime > *layoutTimeout) {
              // 用发起查询的时刻标记快照，防止较晚返回的旧查询覆盖新缓存。
              auto timestamp = SteadyClock::now();
              // 查询当前布局与拆块快照比较，缺块本身不足以触发重读。
              auto statRes =
                  co_await AsyncFuse::getFuseClientsInstance().metaClient->stat(userInfo_,
                                                                                inodeWithTimes[piovArgs.idx]->inode.id,
                                                                                std::nullopt,
                                                                                false);
              // 刷新失败时不能确定新布局，直接报告查询错误。
              if (statRes.hasError()) {
                // 覆盖本次读取结果，该项不进入布局重试列表。
                res[piovArgs.idx] = -static_cast<ssize_t>(statRes.error().code());
              } else {
                // 尝试按查询发起时间更新共享节点快照。
                inodes[piovArgs.idx]->storeInodeSnapshot(statRes.value(), timestamp);
                // 只有返回布局不同于本轮拆块所用布局时才重建块操作。
                if (statRes.value().asFile().layout != inodeWithTimes[piovArgs.idx]->inode.asFile().layout) {
                  // reload instead of caching our own snapshot: storeInodeSnapshot may have lost to a
                  // concurrent fresher store, and the retry should follow the freshest cached layout.
                  // 重新加载缓存中胜出的快照，可能比本次查询返回的还新。
                  inodeWithTimes[piovArgs.idx] = inodes[piovArgs.idx]->inode.load();
                  // 保留原下标和缓冲区，仅将这一项加入下一轮。
                  piovArgsRetry.push_back(piovArgs);
                }
              }
            }
          }
        }
        // 下一轮只重读布局变化的项，列表为空即结束，这里没有固定重试次数上限。
        piovArgsVec.swap(piovArgsRetry);
      }
    };

    // 普通文件分支负责存储执行、直接读可见长度及读写属性收尾。
    auto fileIos = [&]() -> CoTask<void> {
      // 写入和无需按长度补零的读取直接采用向量执行结果。
      if (!zerofill) {
        // 执行普通请求及可能的布局重试。
        co_await runIos();
      } else {
        // 单独统计存储返回末端之后实际填入的零字节。
        static monitor::CountRecorder zerofillBytes("fuse_io.piov.hole_zerofill_bytes",
                                                    monitor::TagSet{{monitor::TagKey::kMountName, mountName}});
        // 根据读前采样和读后写计数确定这次能返回的文件范围。
        auto reply = [&](const IoRingProcessState::PiovArgs &piovArgs, uint64_t writesStartedAfter) {
          // 通过原下标同时访问结果、采样和共享缓冲区。
          auto i = piovArgs.idx;
          // 失败项保留错误，不能把错误码当作长度或改成补零成功。
          if (res[i] < 0) return;
          // 将请求起点转换为与文件长度相同的无符号坐标。
          auto off = (uint64_t)piovArgs.off;
          // 将已合并的返回字节数换算为存储数据结束位置。
          auto dataEnd = off + res[i];
          // 读前写启动数等于完成数且读后启动数未变，才保留超出采样边界的实读数据。
          auto end = directReadEnd(off, piovArgs.len, dataEnd, readSamples[i], writesStartedAfter);
          // 只有可见范围延伸到存储数据之后时才需要补尾部空洞。
          if (dataEnd < end) {
            // 从已返回数据之后开始清零，长度只覆盖可见的缺口。
            memset(bufs[i]->ptr() + res[i], 0, end - dataEnd);
            // 按注册用户累计本次尾部补零量。
            zerofillBytes.addSample(end - dataEnd, monitor::TagSet{{monitor::TagKey::kUid, uids}});
          }
          // 把文件坐标转回回复字节数，越过可见边界的数据不计入。
          res[i] = end - off;
        };
        // 保存所有首轮读取的参数，以便执行后逐项复核。
        auto &readArgs = state.readArgs;
        // 执行函数会交换并清空工作列表，因此提前复制首轮集合。
        readArgs = piovArgsVec;
        // 先无锁读取未观察到正在截断的请求。
        co_await runIos();
        // 对每个首轮请求核验存储等待期间是否发生本地截断。
        for (const auto &piovArgs : readArgs) {
          // 读后检查必须使用与读前采样相同的节点状态。
          auto &directRead = inodes[piovArgs.idx]->directRead;
          // 获取读后的累计写启动数，判断读期间是否出现了新写。
          auto writesStartedAfter = directRead.writesStarted.load(std::memory_order_acquire);
          // 截断序号变化说明首轮数据和长度可能属于不同版本。
          if (directRead.truncateSeq.load(std::memory_order_acquire) != readSamples[piovArgs.idx].truncateSeq) {
            // Overlapped this mount's truncate: read again with the truncate kept out.
            // 放弃用首轮结果直接回复，将本项转入受锁保护的重读。
            slowReads.push_back(piovArgs);
          } else {
            // 截断序号稳定时按采样边界和写计数生成回复。
            reply(piovArgs, writesStartedAfter);
          }
        }
        // 只有首轮前或首轮期间遇到截断才需要取锁。
        if (!slowReads.empty()) {
          // 为受影响的文件单独建立锁集合。
          InodeIoGate::Gates gates;
          // 延迟首读和重读共用这组锁，未受截断影响的文件无需参与。
          for (const auto &piovArgs : slowReads) {
            // 由原任务下标找到参数槽，再取得用于排序的节点号。
            auto id = InodeId(ringSection[sqes[piovArgs.idx].index].fileIid);
            // 多条读取指向同一节点时只获取一次共享锁。
            if (std::none_of(gates.begin(), gates.end(), [&](const auto &entry) { return entry.first == id; })) {
              // 保留对应节点的锁地址，供排序后统一获取。
              gates.emplace_back(id, &inodes[piovArgs.idx]->ioGate);
            }
          }
          // 按节点号取共享锁直到回复长度确定，排除独占截断但允许普通写并行。
          auto readLocks = co_await InodeIoGate::lockWrites(std::move(gates));
          // 所有相关截断都已被挡在锁外，逐项替换旧采样。
          for (const auto &piovArgs : slowReads) {
            // 重新获取当前长度与写计数，不沿用截断前的边界。
            readSamples[piovArgs.idx] = inodes[piovArgs.idx]->directRead.sample();
          }
          // 执行集合只包含延迟首读和需要重读的项。
          piovArgsVec = slowReads;
          // 持共享锁等待读取及布局刷新完成。
          co_await runIos();
          // 在释放锁之前逐项计算最终可见范围。
          for (const auto &piovArgs : slowReads) {
            // 普通写仍可并发，必须再次读取写启动数再决定是否裁剪。
            reply(piovArgs, inodes[piovArgs.idx]->directRead.writesStarted.load(std::memory_order_acquire));
          }
        }
      }

      // 读路径在最终返回长度确定后才处理访问时间。
      if (forRead_) {
        // 取得本挂载的访问时间策略及元数据上报接口。
        auto &clients = AsyncFuse::getFuseClientsInstance();
        // 同批各项使用一致的访问时刻。
        const auto accessedAt = UtcClock::now();
        // 按原始结果逐项统计，重复文件通过节点内的节流状态合并上报。
        for (int i = 0; i < toProc; ++i) {
          // Include successful hole zero-fill, but not errors, EOF or zero-length IO.
          // Sharing the throttle across rings also coalesces repeated SQEs in this batch.
          // 只有存在节点且实际返回正字节时才记访问，补零字节也算成功。
          if (inodes[i] && res[i] > 0) {
            // 记录读量并尝试取得本节点本轮上报资格。
            if (auto claim = inodes[i]->recordReadAndTryReportAtime(res[i], *clients.config, accessedAt)) {
              // 元数据客户端未接收上报时不能一直占用节流名额。
              if (!clients.metaClient->reportAtime(inodeWithTimes[i]->inode.id))
                // 撤销对应的上报申请，让后续读取有机会再报。
                inodes[i]->readAtime.cancelReport(*claim);
            }
          }
        }
      }

      // 写路径逐项结束准备阶段取得的写凭据。
      if (!forRead_) {
        // 遍历全部原请求，包含拆块或执行失败的写入。
        for (int i = 0; i < toProc; ++i) {
          // 取出持有写计数和动态属性的本地节点。
          auto &inode = inodes[i];
          // 无节点或未取得凭据说明还没进入普通文件写执行阶段。
          if (!inode || !writeTickets[i]) {
            // 跳过未启动的写，避免无故丢弃已有长度提示。
            continue;
          }
          // 由任务副本定位原始写参数。
          auto sqe = sqes[i];
          // 将文件起点与实际写入长度配合使用，确定已确认的末端。
          auto off = ringSection[sqe.index].fileOff;
          // 负结果也要传入收尾，因为部分块可能已经改变。
          auto r = res[i];
          // addWrite may enqueue a partial batch before failing, so once preparation
          // reaches it a failure still requires a storage length query.
          // 在动态属性锁内更新长度提示并发布边界，再结束写计数并登记脏节点。
          co_await inode->finishWrite(userInfo_, std::move(writeTickets[i]), off, r);
        }
      }
      // 本地写入收尾后释放共享锁，不必等待并行对象操作完成。
      writeLocks.clear();
    };
    // 没有对象记录时直接等待文件分支即可。
    if (blobIos.empty()) {
      // 即使全部准备失败也运行收尾以释放文件锁。
      co_await fileIos();
    } else {
      // Blob records take no IO gate: they run beside the file IO, which releases the gates
      // when it is done. One await for both, so neither outlives this frame (cancellation).
      // 并发执行文件和对象请求，等待两者结束后才能释放它们借用的任务数据。
      co_await folly::coro::collectAll(fileIos(), processBlobUsrbio(userInfo_, forRead_, blobIos));
      // Last: a failed file IO batch overwrites every nonnegative result.
      // 在文件分支可能覆盖整批结果之后，再逐条恢复对象操作的真实结果。
      for (size_t k = 0; k < blobIos.size(); ++k) {
        // 按保存的映射放回原槽，保持混合请求的提交顺序。
        res[blobIdx[k]] = blobIos[k].result;
      }
    }
  }

  // 统一发布成功和失败结果，归还在途配额后唤醒信号量等待者。
  completeSqes(sqes, res);
  // 结果发布后再提示内核复查，其他消费者此时可能已取空完成队列。
  poll.publish();

  XLOGF(DBG, "io job {} notified caller", (void *)this);

  // 发布后只用本地结果统计，客户端可能已经复用共享参数槽。
  size_t doneBytes = 0;
  // 汇总任务内每条请求最终回传的字节数。
  for (auto r : res) {
    // 排除失败、文件末尾和零长度结果。
    if (r > 0) {
      // 成功补零的字节与实际存储数据一起计入返回量。
      doneBytes += r;
    }
  }
  // 按用户和方向记录本批实际返回总量。
  bwCount.addSample(doneBytes, ioTags);

  // 以通知和字节统计结束时刻作为本批计时终点。
  auto now = SteadyClock::now();
  // 从最近一次阶段切换起统计收尾耗时，未执行存储时沿用入口时间。
  completeLatency.addSample(now - start, ioTags);
  // 整体耗时覆盖准备、所有重试和通知，退出时守卫再清理临时状态。
  overallLatency.addSample(now - overallStart, ioTags);
}
}  // namespace hf3fs::fuse
