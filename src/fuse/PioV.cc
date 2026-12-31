#include "PioV.h"

#include "IoResult.h"
#include "common/monitor/Recorder.h"
#include "common/utils/UtcTime.h"

namespace hf3fs::lib::agent {
namespace {
// time spent inside the storage client call, as opposed to fuse_io.piov.submit which also
// includes the coroutine/executor hops between IoRing::process and the storage client
// 统计进入存储客户端到协程返回的耗时，调用方在执行器间调度的时间另计。
monitor::LatencyRecorder storageExecLatency("fuse_io.piov.storage_exec");
// 用读标签区分批读和批写共用的延迟指标。
const monitor::TagSet kReadTag{{monitor::TagKey::kIo, "read"}};
// 写标签的样本还可能包含批写前调整块长度的耗时。
const monitor::TagSet kWriteTag{{monitor::TagKey::kIo, "write"}};
}  // namespace
// 绑定调用方的结果容器，并为本批拆分固定一份路由表。
PioV::PioV(storage::client::StorageClient &storageClient,
           int chunkSizeLim,
           std::vector<ssize_t> &res,
           std::vector<bool> *hasChunkNotFound)
    : storageClient_(storageClient),
      chunkSizeLim_(chunkSizeLim),
      res_(res),
      hasChunkNotFound_(hasChunkNotFound) {
  // 从实际执行读写的客户端取得它关联的管理客户端。
  auto &mgmtdClient = storageClient_.getMgmtdClient();
  // 读取当前路由快照，后续逐块查链无需重新取表。
  auto routingInfo = mgmtdClient.getRoutingInfo();
  // 构造时要求快照和底层表都有效，DFATAL 检查后若继续执行，取表和查链仍会分别解引用。
  XLOGF_IF(DFATAL, !routingInfo || !routingInfo->raw(), "RoutingInfo not found");
  // 持有底层表的共享引用，管理客户端替换快照后本批仍可使用原表。
  routingInfo_ = routingInfo->raw();
}

// 把一个读区间追加为若干读描述符，此时还没有向存储发送请求。
hf3fs::Result<Void> PioV::addRead(size_t idx,
                                  const meta::Inode &inode,
                                  off_t off,
                                  size_t len,
                                  void *buf,
                                  storage::client::IOBuffer &memh) {
  // 已有写片段时拒绝混入读，避免执行和回收时选错操作数组。
  if (!wios_.empty()) {
    // 混用方向属于组批错误，直接返回给准备请求的调用方。
    return makeError(StatusCode::kInvalidArg, "adding read to write operations");
  // 非文件没有可用于拆分的文件布局。
  } else if (!inode.isFile()) {
    // 将类型错误记入该请求的结果槽，其他下标仍可继续组批。
    res_[idx] = -static_cast<ssize_t>(MetaCode::kNotFile);
    // 返回准备流程成功，调用方须从结果槽识别这一项的失败。
    return Void{};
  }

  // 首次加入读片段时按原请求数估算容量。
  if (rios_.empty()) {
    // 跨块请求可追加多个描述符，预留数并非片段上限。
    rios_.reserve(res_.size());
  }

  //  offs_[idx] = off;

  // 从目的缓冲区起点累计已分配的字节数，与文件内偏移分开计算。
  size_t bufOff = 0;
  // 拆分失败时已追加的片段仍在，handleRead 放弃本轮，IoRing 则记下该项错误后继续执行批读。
  RETURN_ON_ERROR(chunkIo(inode,
                          off,
                          len,
                          // 回调只在拆分期间引用局部游标，读描述符另存调用方的缓冲区句柄地址。
                          [this, &memh, &bufOff, idx, buf](storage::ChainId chain,
                                                           storage::ChunkId chunk,
                                                           uint32_t,
                                                           uint32_t chunkOff,
                                                           uint32_t chunkLen) {
                            XLOGF(DBG, "chunked read into buf {} buff off {}", buf, bufOff);
                            // 每片从对应块内位置读取，数据写入当前游标指向的目的区。
                            rios_.emplace_back(storageClient_.createReadIO(chain,
                                                                           chunk,
                                                                           chunkOff,
                                                                           chunkLen,
                                                                           (uint8_t *)buf + bufOff,
                                                                           // 保留注册句柄指针供网络传输使用，描述符不接管句柄生命周期。
                                                                           &memh,
                                                                           // 将原请求下标编码到上下文，零下标也可由空指针值还原。
                                                                           reinterpret_cast<void *>(idx)));
                            // 按请求长度预留整片空间，短读时后续片段仍落在原来的位置。
                            bufOff += chunkLen;
                          }));

  // 片段已备好，实际返回字节数要等执行和合并后才能确定。
  return Void{};
}

// 检查写起点前是否存在间隔，必要时准备逐块调整长度的操作。
CoTryTask<bool> PioV::checkWriteOff(size_t idx,
                                    meta::client::MetaClient *metaClient,
                                    const UserInfo *userInfo,
                                    const meta::Inode &inode,
                                    size_t off) {
  // 这一路径会加入写前操作，要求当前没有待读片段。
  assert(rios_.empty());

  // 对非文件不能读取文件长度，也不准备块操作。
  if (!inode.isFile()) {
    // 以负状态码标记原请求失败。
    res_[idx] = -static_cast<ssize_t>(MetaCode::kNotFile);
    // 返回假只表示没有排入操作，是否因类型错误跳过要看结果槽。
    co_return false;
  }

  // 查找同一文件在本批先前写片段留下的长度估计。
  auto it = potentialLens_.find(inode.id);
  // 有估计值时直接采用它，首次检查才取传入快照中的文件长度。
  auto len = it == potentialLens_.end() ? inode.asFile().length : it->second;
  // 只有起点超出估计值且提供了元数据客户端才远端复核，避免按过期短长度调整块。
  if (len < off && metaClient) {
    // 远端查询要求调用方同时提供用户身份。
    assert(userInfo);
    // 按 inode 号发起查询，末参为跟随末级符号链接的开关。
    auto res = co_await metaClient->stat(*userInfo, inode.id, std::nullopt, true);
    // 查询失败时直接传播错误，不能据旧长度继续生成操作。
    CO_RETURN_ON_ERROR(res);
    // 借用查询结果中的新快照，仅用它复核类型和长度。
    auto &newInode = *res;
    // 远端结果也必须是文件才能访问长度字段。
    if (!newInode.isFile()) {
      // 这里直接写入状态码，和上方本地类型检查的取负写法不同。
      res_[idx] = MetaCode::kNotFile;
      // 类型复核失败时不追加任何块长度操作。
      co_return false;
    }
    // 用远端长度重新判断间隔，后续拆分仍使用传入的 inode 布局。
    len = newInode.asFile().length;
  }
  // 写起点位于已知范围内或恰好接在末尾时无需填补间隔。
  if (len >= off) {
    // 保持已有操作不变，告知调用方本次未新增调整。
    co_return false;
  }

  // 第一次需要调整时才为这组操作预留空间。
  if (trops_.empty()) {
    // 以请求数作为初始容量，长间隔可能跨越多个块。
    trops_.reserve(res_.size());
  }
  // 只拆分从已知末尾到写起点之前的区间，定位失败会中止后续追加。
  CO_RETURN_ON_ERROR(chunkIo(
      inode,
      (off_t)len,
      (size_t)off - len,
      [this,
       idx](storage::ChainId chain, storage::ChunkId chunk, uint32_t chunkSize, uint32_t chunkOff, uint32_t chunkLen) {
        // 每片以块内结束位置作为目标长度，同一块拆成多片时会生成多个操作。
        trops_.emplace_back(storageClient_.createTruncateOp(chain,
                                                            chunk,
                                                            chunkOff + chunkLen,
                                                            chunkSize,
                                                            // 此处第五实参转为 onlyExtendChunk，非零下标为真，第六参 userCtx 仍默认为空。
                                                            reinterpret_cast<void *>(idx)));
      }));

  // 返回真表示已生成操作，尚未执行 truncateChunks。
  co_return true;
}

// 按文件布局和片长上限构造写描述符，并更新本批的文件长度估计。
hf3fs::Result<Void> PioV::addWrite(size_t idx,
                                   const meta::Inode &inode,
                                   off_t off,
                                   size_t len,
                                   const void *buf,
                                   storage::client::IOBuffer &memh) {
  // 已有读片段时不能再使用同一批次发送写请求。
  if (!rios_.empty()) {
    // 返回组批错误，保留此前收集的读片段。
    return makeError(StatusCode::kInvalidArg, "adding write to read operations");
  // 非文件无法提供写入所需的块容量和链位置。
  } else if (!inode.isFile()) {
    // 只标记这个下标的类型错误，避免影响批内其他文件。
    res_[idx] = -static_cast<ssize_t>(MetaCode::kNotFile);
    // 不生成写片段，调用方通过结果槽获知该项失败。
    return Void{};
  }

  //  XLOGF(DBG, "adding writee");

  // 首次追加写片段时才预留描述符存储空间。
  if (wios_.empty()) {
    // 以结果槽数估算初始容量，不限制单个写请求跨块。
    wios_.reserve(res_.size());
  }

  //  offs_[idx] = off;

  // 源缓冲区游标从零开始，文件起点 off 只参与文件定位和长度估算。
  size_t bufOff = 0;
  // 后续块定位失败时 flushBuf 放弃本批，IoRing 仍会提交已追加的写片段并以负结果收尾。
  RETURN_ON_ERROR(chunkIo(inode,
                          off,
                          len,
                          // 同步回调借用 inode 和游标，用原请求下标串起各片。
                          [this, &inode, &memh, &bufOff, idx, buf, off](storage::ChainId chain,
                                                                        storage::ChunkId chunk,
                                                                        uint32_t chunkSize,
                                                                        uint32_t chunkOff,
                                                                        uint32_t chunkLen) {
                            // 创建带独立请求号的写操作，同时传递本片长度和整块容量。
                            wios_.emplace_back(storageClient_.createWriteIO(chain,
                                                                            chunk,
                                                                            chunkOff,
                                                                            chunkLen,
                                                                            chunkSize,
                                                                            // 仅借用当前片的源地址，提交完成前调用方须保持数据有效。
                                                                            (uint8_t *)buf + bufOff,
                                                                            &memh,
                                                                            // 保存原请求下标，供写前失败筛选和最终长度合并共用。
                                                                            reinterpret_cast<void *>(idx)));
                            // 游标前移后已包含本片长度，下一片从紧邻位置取数据。
                            bufOff += chunkLen;
                            // 游标已含本片，这里又加一次片长，后续 checkWriteOff 可能据此把写起点误判为未越过文件末尾。
                            potentialLens_[inode.id] = std::max(potentialLens_[inode.id], off + bufOff + chunkLen);
                          }));

  // 返回时只完成组批，写入结果仍由 executeWrite 和 finishIo 给出。
  return Void{};
}

// 先按布局切到块边界，再按单片上限切分块内区间，读写和长度调整共用此顺序。
Result<Void> PioV::chunkIo(
    const meta::Inode &inode,
    off_t off,
    size_t len,
    std::function<void(storage::ChainId, storage::ChunkId, uint32_t, uint32_t, uint32_t)> &&consumeChunk) {
  //  XLOGF(DBG, "chunking io");

  // 调用方已验证文件类型，这里借用其布局解析逻辑偏移。
  const auto &f = inode.asFile();
  // 整块容量决定文件偏移到块号的映射，单片上限不会改变布局。
  auto chunkSize = f.layout.chunkSize;
  // 取余得到首块内的起点，这一步要求布局中的块大小已非零。
  auto chunkOff = off % chunkSize;

  // 限制为零时允许一次处理整块，否则取配置上限与块容量中较小者。
  auto rcs = chunkSizeLim_ ? std::min((size_t)chunkSizeLim_, chunkSize.u64()) : chunkSize.u64();

  // lastL 和 l 是相对请求起点的左右边界，首轮只取首块剩余空间以内的部分。
  for (size_t lastL = 0, l = std::min((size_t)(chunkSize - chunkOff), len);  // l is within a chunk
       // 允许候选右端越过请求末尾不足一块，以便最后一轮处理尾片。
       l < len + chunkSize;                                                  // for the last chunk
       // 保存刚处理的右端作为下一轮起点，再向后试探一个整块。
       lastL = l, l += chunkSize) {
    // 把候选右端裁到请求末尾，避免尾片越界。
    l = std::min(l, len);  // l is always growing longer
    // 将本轮起点换回绝对文件偏移，供布局选链和计算块号使用。
    auto opOff = off + lastL;

    // 用主布局和本批路由快照确定链号，链上的目标由存储客户端在每轮发送时另选。
    auto chain = f.getChainId(inode, opOff, *routingInfo_);
    // 布局无效或路由尚未就绪时停止拆分，不为该块创建操作。
    RETURN_ON_ERROR(chain);
    // 以 inode 号、布局版本和文件内块序号组成元数据块标识。
    auto fchunk = f.getChunkId(inode.id, opOff);
    // 块序号超出可表示范围时将文件过大等定位错误交还上层。
    RETURN_ON_ERROR(fchunk);
    // 转为存储客户端接受的块标识，供本块所有片段共用。
    auto chunk = storage::ChunkId(*fchunk);
    // 两端相减得到请求在当前块内覆盖的字节数。
    auto chunkLen = l - lastL;
    XLOGF(DBG,
          "off {} len {} chunk io chain id {} chunk id {} chunk off {} len {} file size {} l {} lastL {}",
          off,
          len,
          chain->toUnderType(),
          *fchunk,
          chunkOff,
          chunkLen,
          f.length,
          l,
          lastL);

    // 零长度请求也会走到上面的链号和块号检查，但这里不会为它创建描述符。
    for (size_t co = 0; co < chunkLen; co += rcs) {
      // 同步交付块内偏移和剩余范围内的片长，末片可以短于上限。
      consumeChunk(*chain, chunk, chunkSize, chunkOff + co, std::min(rcs, chunkLen - co));
    }

    // 首块之后均从新块起点开始，不能沿用首块的偏移。
    chunkOff = 0;  // chunks other than first always starts from 0
  }
  // 所有回调已在返回前执行完，局部游标可安全退出作用域。
  return Void{};
}

// 以本批读描述符等待存储客户端完成选路、读取及其重试流程。
CoTryTask<void> PioV::executeRead(const UserInfo &userInfo, const storage::client::ReadOptions &options) {
  // 批读不执行写入或写前长度调整，进入时两组操作都应为空。
  assert(wios_.empty() && trops_.empty());

  // 没有可读片段时跳过存储调用和计时。
  if (rios_.empty()) {
    // 空批返回成功，准备阶段写入的逐项错误仍留在结果槽中。
    co_return Void{};
  }

  // 从调用客户端之前开始用单调时钟计时。
  auto start = SteadyClock::now();
  // 客户端按目标组批并回填原描述符，网络完成顺序不改变 finishIo 遍历的文件区间顺序。
  auto res = co_await storageClient_.batchRead(rios_, userInfo, options);
  // 协程恢复后记录整批耗时，包含客户端内部限流等待和重试。
  storageExecLatency.addSample(SteadyClock::now() - start, kReadTag);
  // 只转交批次状态，单片错误需要继续检查 lengthInfo。
  co_return res;
}

// 仅当 checkWriteOff 排入了操作才先调整块长度，普通写直接进入 batchWrite。
CoTryTask<void> PioV::executeWrite(const UserInfo &userInfo, const storage::client::WriteOptions &options) {
  // 写批不能携带待读片段。
  assert(rios_.empty());

  // 没有数据写入时直接结束，即使存在单独排入的长度操作也不会提交。
  if (wios_.empty()) {
    // 空批不会覆盖准备阶段留下的结果。
    co_return Void{};
  }

  // 从调整长度之前开始计时，涵盖后面的筛选和批写。
  auto start = SteadyClock::now();
  // 只有准备阶段追加过块长度操作才执行前置批次。
  if (!trops_.empty()) {
    // 客户端把失败操作的地址写入此数组，对象本身仍由 trops_ 持有。
    std::vector<storage::client::TruncateChunkOp *> failed;
    // 按写片段下标去重，同一请求可能对应多个失败的调整操作。
    std::set<size_t> badWios;
    // 等待客户端重试并收集最终失败项，随后才能判断哪些写片段可提交。
    auto r = co_await storageClient_.truncateChunks(trops_, userInfo, options, &failed);
    // 整批调用失败直接退出，不再发起数据写入，也不撤销已生效的调整。
    CO_RETURN_ON_ERROR(r);
    // 仅在存在逐项失败时重建写数组，全部成功则沿用原描述符。
    if (!failed.empty()) {
      // checkWriteOff 未传第六参，失败操作的 userCtx 均为空，无法据此找回非零请求下标。
      for (auto op : failed) {
        // 空上下文会落到零号槽，同槽多次失败时后写入的状态码覆盖前值。
        res_[reinterpret_cast<size_t>(op->userCtx)] = -static_cast<ssize_t>(op->result.lengthInfo.error().code());
        // 扫描全部写片段，同一原请求可能横跨多个块和链。
        for (size_t i = 0; i < wios_.size(); ++i) {
          // 按上下文相等筛选，因此这里剔除的是零号请求的所有写片段。
          if (wios_[i].userCtx == op->userCtx) {
            // 记录待剔除的位置，避免遍历时擦除造成下标变化。
            badWios.insert(i);
          }
        }
      }
      // 新数组只保留未被前置错误排除的片段。
      std::vector<storage::client::WriteIO> wios2;
      // 按去重后的排除数预留准确容量。
      wios2.reserve(wios_.size() - badWios.size());
      // 按原顺序筛选，使同一请求的片段在合并时仍连续。
      for (size_t i = 0; i < wios_.size(); ++i) {
        // 仅重建不在失败集合内的写操作。
        if (badWios.find(i) == badWios.end()) {
          // 借用原描述符读取路由、范围和缓冲区信息。
          auto &wio = wios_[i];
          // 重新创建写操作会分配新的请求号，源数据、注册句柄和结果下标仍沿用原值。
          wios2.emplace_back(storageClient_.createWriteIO(wio.routingTarget.chainId,
                                                          wio.chunkId,
                                                          wio.offset,
                                                          wio.length,
                                                          wio.chunkSize,
                                                          wio.data,
                                                          wio.buffer,
                                                          wio.userCtx));
        }
      }
      // 替换后旧描述符随局部数组销毁，后续只提交筛选结果。
      std::swap(wios_, wios2);
    }
  }

  // 即使筛选后为空也会调用批写，客户端重试时复用写描述符，最终逐片回填 lengthInfo。
  auto res = co_await storageClient_.batchWrite(wios_, userInfo, options);
  // 记录到批写返回为止的总耗时，前置批次直接报错的路径不经过这里。
  storageExecLatency.addSample(SteadyClock::now() - start, kWriteTag);
  // 将批次状态交给调用者，逐项成功长度仍待合并。
  co_return res;
}

// 根据剩余写数组选择合并路径，结果直接累加到调用方预置的槽中。
void PioV::finishIo(bool allowHoles) {
  // 读批和写片段全被剔除的批次都进入此分支，后者没有读片段可累计。
  if (wios_.empty()) {
    // 读时按调用方策略处理内部空洞，并可单独记录缺块供布局复核。
    detail::concatIoRes(true, res_, rios_, allowHoles, hasChunkNotFound_);
  } else {
    // 写入不能靠补零掩盖中间缺口，强制关闭允许空洞的选项。
    detail::concatIoRes(false, res_, wios_, false, hasChunkNotFound_);
  }
  // for (size_t i = 0; i < res_.size(); ++i) {
  //   offs_[i] += std::max(res_[i], (ssize_t)0);
  // }
}
}  // namespace hf3fs::lib::agent
