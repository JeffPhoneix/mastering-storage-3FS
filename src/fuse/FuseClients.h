#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <folly/MPMCQueue.h>
#include <folly/Math.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/experimental/coro/Mutex.h>
#include <folly/experimental/coro/SharedMutex.h>
#include <folly/fibers/Semaphore.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <sys/types.h>
#include <thread>
#include <utility>

#include "common/utils/BackgroundRunner.h"
#include "common/utils/CoroSynchronized.h"
#include "common/utils/CoroutinesPool.h"
#include "common/utils/Result.h"
#include "common/utils/Semaphore.h"
#include "common/utils/UtcTime.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#define FUSE_USE_VERSION 312
#define OP_LOG_LEVEL DBG

#include <folly/concurrency/AtomicSharedPtr.h>

#include "AtimeReportThrottle.h"
#include "BlobDir.h"
#include "DirectRead.h"
#include "FuseConfig.h"
#include "FuseNotifier.h"
#include "FuseRequestContext.h"
#include "InodeIoGate.h"
#include "IoRing.h"
#include "IoRingDoorbell.h"
#include "IovTable.h"
#include "MetadataRequestObserver.h"
#include "PioV.h"
#include "ReadSessionRegistry.h"
#include "SessionlessSuffixes.h"
#include "UserConfig.h"
#include "UserOpens.h"
#include "client/meta/MetaClientImpl.h"
#include "client/mgmtd/MgmtdClientForClient.h"
#include "client/storage/StorageClient.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Utils.h"
#include "fuse/virt/VirtNode.h"
#include "fuse_lowlevel.h"

namespace hf3fs::fuse {
using flat::Gid;
using flat::Uid;
using flat::UserInfo;
using lib::agent::PioV;
using meta::Acl;
using meta::Directory;
using meta::DirEntry;
using meta::Inode;
using meta::InodeData;
using meta::InodeId;
using meta::Permission;
using storage::client::IOBuffer;

// Expected rejections and permanent errors cannot recover by resubmitting the
// same sync. Cancellation/interruption can recover under a fresh request context.
// 判断同步失败后是否要把文件重新放回挂载点的脏集合。
inline bool shouldRetrySyncInBackground(const Status &error) {
  // 按错误码区分换个请求上下文可恢复的失败和重发也无效的请求。
  switch (error.code()) {
    // 原元数据请求已取消，后台同步可使用独立上下文。
    case MetaCode::kRequestCanceled:
    // 中断只结束当前尝试，不撤销已经完成的存储写。
    case StatusCode::kInterrupted:
    // 内存压力消退后可重新准备同步请求。
    case StatusCode::kNotEnoughMemory:
    // 队列腾出位置后仍有机会提交。
    case StatusCode::kQueueFull:
      // sync 将节点重新标脏并返回原错误，是否再扫描普通脏项取决于挂载配置。
      return true;
    // 存储参数错误需要修正请求。
    case StorageClientCode::kInvalidArg:
    // 配置错误不能靠反复提交同一同步修复。
    case StorageClientCode::kBadConfig:
    // 存储协议不匹配时停止后台重发。
    case StorageClientCode::kProtocolMismatch:
    // 无效地址无法用原目标建立调用。
    case RPCCode::kInvalidAddr:
    // 消息类型不合法时原报文不可复用。
    case RPCCode::kInvalidMessageType:
    // 空请求缺少服务执行所需内容。
    case RPCCode::kRequestIsEmpty:
    // 校验拒绝的请求不进入周期重试。
    case RPCCode::kVerifyRequestFailed:
    // 服务编号无效时不能按原编号派发。
    case RPCCode::kInvalidServiceID:
    // 服务名无效同样无法路由到处理方。
    case RPCCode::kInvalidServiceName:
      // 上述错误均不因本次同步失败而重新登记普通脏项。
      return false;
    // 其余状态沿用元数据客户端的错误分类。
    default:
      // 先排除按成功处理的状态，再接受可重试错误。
      return !meta::ErrorHandling::success(error) && meta::ErrorHandling::retryable(error);
  }
}

// closeV2 hands every retryable failure to the background closer, which then only ends the session.
// The mount owns the length and write time from then on, also for errors the sync rule rejects.
// 关闭请求需要更新长度时，用此规则决定失败后是否由挂载点补交长度和写时间。
inline bool shouldOwnFailedClose(const Status &error) {
  // 元数据客户端即使安排了后台关会话，也不会替挂载点重发这次属性更新。
  return shouldRetrySyncInBackground(error) || meta::ErrorHandling::retryable(error);
}

// 同一文件的连续缓冲写共用这段内存，调用方持有该文件的写缓冲锁。
struct InodeWriteBuf {
  // 字节数组按写缓冲配置分配，实际待刷范围只占前 len 字节。
  std::vector<uint8_t> buf;
  // 独占数组对应的存储注册句柄，成员逆序析构使句柄先于数组释放。
  std::unique_ptr<storage::client::IOBuffer> memh;
  // 首个待刷字节在文件中的偏移，空缓冲接收新写时重设。
  off_t off{0};
  // 当前待刷字节数，为零时无需向存储发写请求。
  size_t len{0};
  // Writes whose head went out with a full buffer and whose tail is still here. They stay in flight for direct
  // reads until the buffer is written out or dropped.
  // 统计头部已刷而尾部仍在此处的写请求，刷完或丢弃尾部时才结清在途计数。
  uint64_t pendingFinish{0};
};

// A flush of the write buffer. Its data are acknowledged up to ackedEnd: the end of the buffer, except in a write's
// copy loop, where a full buffer ends with part of the write being copied (fullFlushAckedEnd).
// 把一次刷写的应答范围和失败处置传给写完成路径。
struct BufferFlush {
  // 本批中已应答写的排他末端（字节），不含复制循环中尚未应答的当前写。
  uint64_t ackedEnd;
  // The caller drops the buffer if the flush fails, rather than keeping it for a retry.
  // 为真时失败也移除缓冲内容，否则保留数据供以后重刷。
  bool dropOnFailure;
  // InodeWriteBuf::pendingFinish, finished once the buffer is written out or dropped.
  // 随这次刷写一起收尾的跨缓冲写请求数，保留缓冲重试时暂不结清。
  uint64_t pendingFinish = 0;
  // Set by flushBuf: the truncate version the data were written at.
  // beginWrite 成功后从票据取截断版本，整笔写恰好刷空缓冲时用最后一批的版本发布末端。
  uint64_t truncateVer = 0;
};

// The acknowledged end of a full buffer flushed in the copy loop of the write starting at writeOff: the earlier writes
// it holds end where this one starts. 0 when the buffer starts with this write, so nothing is recorded.
// 计算复制过程中刷满一批时已有应答覆盖到哪里。
inline uint64_t fullFlushAckedEnd(off_t bufferOff, off_t writeOff) {
  // 缓冲含前序写时只认到本次起点，否则用零表示没有可发布的前缀。
  return bufferOff < writeOff ? (uint64_t)writeOff : 0;
}

// 把元数据快照和请求发起时间作为一个对象原子替换。
struct InodeWithTime {
  // 保存文件布局等元数据，持有旧快照的读写可以继续使用原布局。
  Inode inode;
  // 用单调时钟比较请求先后，也供读缺块时判断布局是否过期。
  hf3fs::SteadyTime inodeUpdateTime;

  // 复制返回的节点和对应时间，避免引用调用者的临时响应。
  InodeWithTime(const Inode &inode, const hf3fs::SteadyTime &time)
      : inode(inode),
        inodeUpdateTime(time) {}
};

// Counts the write pattern lazy EOF pays for: appends confirmed by fdatasync that leave the
// EOF in its chunk. Meta commits nothing for such a DataSync of a lazy file; any other one
// writes the inode as usual, and readers pay a tail probe for as long as a file is lazy.
// 观察数据同步确认的追加模式，为自动请求延迟更新文件长度提供依据。
struct SmallAppendDetector {
  // `acked` is the length a DataSync reply acknowledged. An unchanged length and a small
  // append that happens to cross a chunk boundary say nothing about the pattern.
  // 每次用本次确认长度与上次样本比较，忽略尚未同步的本地写入。
  void observe(const meta::Layout &layout, meta::VersionedLength acked) {
    // 取布局中单块的字节数，用于识别整块增长。
    const auto chunkSize = layout.chunkSize.u64();
    // 无块布局没有可比较的尾块，连基准样本也不替换。
    if (chunkSize == 0) return;  // Meta keeps no anchor without chunks
    // 先保存本次样本，后续即使清零计数也从它开始比较。
    const auto prev = std::exchange(last, acked);
    // 首次确认只能建立基准，不能推断是追加。
    if (!prev) return;
    // 截断版本变化、长度回退或一次增长至少一块都会打断累计。
    if (prev->truncateVer != acked.truncateVer || acked.length < prev->length ||
        acked.length - prev->length >= chunkSize) {
      // 重新积累符合条件的小追加次数。
      streak = 0;
    // 仅同一尾块内的正增长计数，等长和跨块的小增长均保留原计数。
    } else if (acked.length > prev->length && layout.tailChunk(acked.length) == layout.tailChunk(prev->length)) {
      // 每次符合条件的数据同步只增加一次，与合并了多少次写无关。
      ++streak;
    }
  }

  // 空值表示尚无可比较的数据同步回包。
  std::optional<meta::VersionedLength> last;  // acknowledged by the previous DataSync
  // 达到用户配置阈值后可向元数据服务请求延迟更新文件长度。
  uint64_t streak = 0;                        // such appends in a row, see auto_lazy_eof_min_appends
};

// 同一挂载点内共享的节点状态，把内核查找引用、打开授权和读写进度关联起来。
struct RcInode {
  // 在节点属性锁下维护本地写入与元数据确认之间的差距。
  struct DynamicAttr {
    // 每次调用动态属性的 finishWrite 都推进一代，含失败和零字节写，单纯追加到缓冲时不推进。
    uint64_t written = 0;
    // 完整元数据确认到的代数，周期同步也能推进它。
    uint64_t synced = 0;      // complete metadata acknowledgement, including periodic sync
    // 显式数据同步已确认长度的代数，时间字段可能仍待提交。
    uint64_t dataSynced = 0;  // explicit length confirmation; times may still be pending
    // 完整显式同步等操作确认的代数，用于判断后续显式请求能否跳过。
    uint64_t fsynced = 0;     // complete explicit sync/flush/close/truncate acknowledgement
    // 后台同步以记录的写入用户重建身份，初始用户编号为零。
    flat::Uid writer = flat::Uid(0);
    // 与写入用户一起保存主组，供后台权限判断使用。
    flat::Gid writerGid = flat::Gid(0);

    // 当前动态条带范围，零表示开始写时无需请求扩展。
    uint32_t dynStripe = 1;  // dynamic stripe

    // Metadata-confirmed length at the newest observed truncate version. Keep
    // this pair even when RPC issue-time ordering rejects the full inode snapshot.
    // 独立于整份快照保存最新截断版本及该版本已确认的最大字节长度。
    meta::VersionedLength confirmedLength{0, 0};
    // 给同步请求的本地长度提示，未知时需要重新核实存储长度。
    std::optional<meta::VersionedLength> hintLength;  // local hint length
    // End of the writes acknowledged by this mount, including buffered data dropped after a failed flush. Unlike the
    // hint, a failed write keeps it: the kernel's i_size already covers it.
    // 供直接读补洞的已应答末端，刷写失败丢弃的数据也必须维持内核已见长度。
    meta::VersionedLength ackedEnd{0, 0};
    // End of the acknowledged writes copied into the write buffer.
    // 保留最新截断版本内缓冲写的最大应答末端，刷空后不清零。
    meta::VersionedLength bufferedAckedEnd{0, 0};
    // 仍待提交的本地写时间，成功设置修改时间可吸收取样前的写事件。
    std::optional<UtcTime> mtime;  // local write time
    // 记录产生该时间的写代数，以区分时间值相同的先后两次写。
    uint64_t mtimeWritten = 0;     // generation that produced mtime; unchanged by zero-byte writes
    // Writes up to this generation completed before a successful utimens that set mtime: that utimens
    // stands for their mtime; later length changes advance ctime only.
    // 显式设置修改时间已覆盖到的写代数，后续补交长度时据此避免改回旧时间。
    uint64_t neutralUpTo = 0;
    // 在属性锁内累计同一尾块的小追加，供数据同步选择策略。
    SmallAppendDetector smallAppends;

    // writeTime is the write's time event: a zero-byte write has none, a failed one may have
    // changed data and has one.
    // 把按字节报告的写结果转换成带截断版本的末端。
    void finishWrite(const flat::UserInfo &user,
                     uint64_t version,
                     uint64_t offset,
                     ssize_t ret,
                     std::optional<UtcTime> writeTime = std::nullopt) {
      // 先按失败处理，未证明写入范围时不构造长度提示。
      std::optional<meta::VersionedLength> end;
      // 非负返回值代表实际写入字节数，短写只认成功部分。
      if (ret >= 0) {
        // 零字节写不把起始偏移当成文件增长。
        end = meta::VersionedLength{ret ? offset + ret : 0, version};
      }
      // 将长度证据和独立的写时间事件一起登记。
      finishWrite(user, end, writeTime);
    }

    // end: the acknowledged end the write proves, or nullopt if it failed.
    // 合并一次写完成的身份、代数、长度证据和时间。
    void finishWrite(const flat::UserInfo &user,
                     std::optional<meta::VersionedLength> end,
                     std::optional<UtcTime> writeTime) {
      // 用户和组都为零时沿用已有写入身份。
      if (user.uid || user.gid) {
        // 保存后台同步要使用的用户编号。
        writer = user.uid;
        // 同时替换主组，避免与上次写入者混用。
        writerGid = user.gid;
      }
      // 即使长度未知也推进代数，使同步能发现尚未确认的写。
      ++written;
      // 任一提示未知则合并后仍未知，否则优先保留较长末端，等长再比较版本。
      hintLength = meta::VersionedLength::mergeHint(hintLength, end);
      // 只有可证明的末端才能更新直接读边界，失败不会抹掉旧应答。
      if (end) {
        // 先取较新的截断版本，同版本再取更长的应答范围。
        ackedEnd = joinVersionedLength(ackedEnd, *end);
      }
      // 有时间事件才覆盖待提交时间，零字节写可保留前一次事件。
      if (writeTime) {
        // 保存此次写入的时间样本。
        mtime = writeTime;
        // 绑定当前写代数，迟到的同步回包只能清理自己覆盖的事件。
        mtimeWritten = written;
      }
    }

    // 直接读只以元数据确认长度和同版本已应答末端决定补零上界。
    uint64_t zeroFillBound() const { return fuse::zeroFillBound(confirmedLength, ackedEnd); }

    // The file length in attribute replies. The kernel's i_size already covers this mount's acknowledged writes,
    // buffered ones included; a reply with the metadata length alone would shrink it, and O_APPEND would then
    // overwrite them.
    // 计算属性应答的文件长度，避免内核后续追加写覆盖已缓冲数据。
    uint64_t attrReplyLength() const {
      // 先采用直接读可使用的已确认范围。
      auto length = zeroFillBound();
      // 截断后不能用旧版本的缓冲末端重新撑大文件。
      if (bufferedAckedEnd.truncateVer == confirmedLength.truncateVer) {
        // 尚未刷出的字节也计入属性长度，但不扩大直接读的补零范围。
        length = std::max(length, bufferedAckedEnd.length);
      }
      // 返回给内核的长度可以大于存储当前可读范围。
      return length;
    }

    // A failed truncate that may have changed data keeps the write time it sent.
    // 判断截断失败是否仍需像失败写一样追踪可能发生的数据变化。
    bool finishTruncateFailure(const flat::UserInfo &user, bool dataMayHaveChanged, UtcTime truncateTime) {
      // 已知数据未变时无需标脏或使内核属性失效。
      if (!dataMayHaveChanged) return false;
      // 以未知末端登记失败并保留原截断时间，后续同步需重新核实长度。
      finishWrite(user, 0, 0, -1, truncateTime);
      // 通知外层将节点加入脏集合并请求属性失效。
      return true;
    }

    // A successful utimens absorbs only time events completed before its captured generation.
    // 显式设置修改时间成功后，只吸收请求取样时已经完成的写。
    void absorbWrites(uint64_t absorbedUpTo) {
      // 若期间发生了更新的写时间事件，保留它等待下一次提交。
      if (mtimeWritten <= absorbedUpTo) mtime.reset();
      // 仅记录还未完整同步的覆盖范围，乱序结果不能缩小它。
      if (absorbedUpTo > synced) neutralUpTo = std::max(neutralUpTo, absorbedUpTo);
    }

    // A commit without a write time whose absorbed writes are not in meta yet.
    // 没有新写时间且尚欠被覆盖的写时，同步要保留显式设置的修改时间。
    bool timeNeutral() const { return !mtime && synced < neutralUpTo; }

    // Normally project the two timestamps independently, keeping meta's ctime out of write mtime.
    // Match meta's recovery predicate using the unrounded sample; display rounding must not turn
    // an equal/newer sample into an apparent rollback. Projection itself adds no tick and is idempotent.
    // 把本地待提交时间投影到属性副本，不消耗写时间事件。
    void mergeTimes(Inode &out, Duration timeGranularity) const {
      // 没有本地事件就原样保留服务端时间精度。
      if (mtime.has_value()) {
        // 按挂载时间粒度向下取整，仅用于构造可见属性。
        auto t = mtime->castGranularity(timeGranularity);
        // Short-circuiting on mtime > ctime also makes ctime + 1us safe from overflow.
        // 用未取整样本判断提交后是否仍早于超前的修改时间，短路条件也避免加一溢出。
        if (out.mtime > out.ctime && std::max(out.ctime + 1_us, *mtime) < out.mtime) {
          // The real commit advances ctime by 1us; a provisional view may still equal old ctime.
          // 恢复分支以旧状态变更时间为下界，预览时不额外推进一微秒。
          out.data().mtime = std::max(out.ctime, t);
        // 正常情况下独立合并修改时间，避免受更晚的状态变更时间影响。
        } else {
          // 保留服务端修改时间和本地显示值中较晚者。
          out.data().mtime = std::max(out.mtime, t);
        }
        // 状态变更时间也不能因较早的本地样本回退。
        out.data().ctime = std::max(out.ctime, t);
      }
    }

    // Confirmed metadata lengths are ordered by version, then by length.
    // Unlike write hints, a newer version may safely discard an older length.
    // 合并两份元数据确认的长度，允许新截断版本使文件变短。
    meta::VersionedLength mergeConfirmedLength(meta::VersionedLength length) const {
      // 回包比已确认的截断版本旧时忽略其长度。
      if (confirmedLength.truncateVer > length.truncateVer) {
        // 直接复用当前版本和长度这一对值。
        return confirmedLength;
      }
      // 只有版本相等才允许比较字节长度。
      if (confirmedLength.truncateVer == length.truncateVer) {
        // 保留较大长度，避免迟到回包覆盖同版本的增长。
        length.length = std::max(length.length, confirmedLength.length);
      }
      // 新版本直接取回包值，同版本返回合并结果。
      return length;
    }

    // committed indicates a write-time event was sent; syncver identifies its captured generation.
    // 应用元数据回包，并按请求捕获的写代数推进对应确认位置。
    void update(const Inode &inode,
                uint64_t syncver = 0,
                bool fsync = false,
                std::optional<UtcTime> committed = std::nullopt) {
      // 非文件没有条带和文件长度状态。
      if (!inode.isFile()) {
        // 跳过全部写入进度更新。
        return;
      }

      // 只推进已完整提交的代数，普通属性刷新传零不会倒退。
      synced = std::max(synced, syncver);
      // 即使整份快照未被采用，仍保留更可信的版本化长度。
      confirmedLength = mergeConfirmedLength(inode.asFile().getVersionedLength());
      // 已完成的写全部得到确认时可重建干净基准。
      if (written == synced) {
        // 此时没有需要下次同步携带的本地修改时间。
        mtime.reset();
        // All completed writes are reflected in meta. Keep an empty hint at the
        // current version so later writes and fsync/close can reuse it after truncate.
        // 用当前版本的零末端表示已知没有待合并写，区别于长度未知。
        hintLength = meta::VersionedLength{0, confirmedLength.truncateVer};
      // 仍有后续写时，仅清除本次确实提交且代数已覆盖的时间。
      } else if (committed && mtimeWritten <= syncver) {
        // The reply committed this time event. Later zero-byte writes do not keep it pending;
        // a newer data write does, even if it happened to receive the same timestamp.
        // 后续零字节写不产生新时间，无需重复提交旧事件。
        mtime.reset();
      }
      // 完整显式确认同时满足数据同步要求。
      if (fsync) {
        // 推进显式完整同步进度，周期同步不能替代它。
        fsynced = std::max(fsynced, syncver);
        // 后续数据同步也可跳过这部分已确认写。
        dataSynced = std::max(dataSynced, syncver);
      }
      // 保存回包中的动态条带范围，供下次开始写时判断是否扩展。
      dynStripe = inode.asFile().dynStripe;
    }

    // 单独处理数据同步允许只确认长度的回包。
    void updateDataSync(const Inode &inode, uint64_t syncver, bool timesCommitted, std::optional<UtcTime> committed) {
      // A length-only reply must not consume the pending time event or mark full sync clean.
      // 未提交时间时只刷新元数据，不能把该代写标为完整同步。
      update(inode, timesCommitted ? syncver : 0, timesCommitted, timesCommitted ? committed : std::nullopt);
      // 无论时间是否提交，长度确认都足以推进数据同步进度。
      dataSynced = std::max(dataSynced, syncver);
      // 从文件回包的真实布局和确认长度采样，不使用本地缓冲末端。
      if (inode.isFile()) smallAppends.observe(inode.asFile().layout, inode.asFile().getVersionedLength());
    }
  };

  // Local policy set by HF3FS_IOC_ENABLE_LAZY_EOF, not the persistent File::Flags::kLazyEof
  // state. Full sync may clear the remote state without revoking this file's next DataSync
  // preference. `auto_lazy_eof` selects the same policy from DynamicAttr::smallAppends.
  // 记录本地显式开启的延迟长度策略，服务端是否实际采用由同步回包决定。
  std::atomic<bool> allowLazyEof{false};
  // The name last seen for this inode matches `sessionless_write.suffixes`.
  // 缓存上次按名称判定的免会话资格，写打开时检查总开关并读取此标记，不重新匹配后缀。
  std::atomic<bool> sessionlessName{false};
  // 原子发布包含时间的共享快照，使布局读取者在换版后仍持有完整旧值。
  folly::atomic_shared_ptr<InodeWithTime> inode;
  // Lookup references. Incremented under the shared inodes lock; decremented and tested for
  // removal only under the exclusive one.
  // 内核查找引用数，在节点表共享锁下可并发增加，扣减和移除须持独占锁。
  std::atomic<int> refcount;
  // 预留的打开计数，当前环形队列按 userOpens 中的授权检查访问。
  std::atomic<int> opened;
  // The opens that authorize usrbio rings to do IO on this file, one per FileHandle.
  // 逐句柄登记用户及读写权限，供按节点号提交的环形队列请求核验。
  UserOpens userOpens;
  // 普通读与环形队列读共享访问时间采样和上报限流状态。
  AtimeReportThrottle readAtime;

  // 写入持共享锁，截断持独占锁，需要稳定长度的同步可重试获取独占锁。
  InodeIoGate ioGate;
  // 串行化同一文件的缓冲追加、刷写和清空，避免复制期间改变待刷范围。
  folly::coro::Mutex wbMtx;
  // Held from reading the local write time until its sync/close/truncate/utimes reply is applied, so
  // a write time is committed once and nothing commits while utimes is in flight. Lock order: ioGate,
  // wbMtx, syncMtx, dynamicAttr.
  // 同时持锁时排在读写门控锁和缓冲锁之后、属性锁之前，跨元数据调用串行化时间提交。
  folly::coro::Mutex syncMtx;
  // 按需创建的连续写缓冲，刷写方可持有共享引用直到异步操作结束。
  std::shared_ptr<InodeWriteBuf> writeBuf;
  //  folly::atomic_shared_ptr<InodeWriteBuf> writeBuf;

  // 共享读取同步进度，独占合并写结果并发布补零边界。
  CoroSynchronized<DynamicAttr> dynamicAttr;
  // 同一节点只允许一个扩条带请求，等待者取得锁后重新核实范围。
  folly::coro::Mutex extendStripeLock;
  // 直接读比较读前后写计数和截断序号，决定是否补零或重读。
  DirectReadState directRead;

  // 用初始查找引用数和请求时间建立节点，动态长度另由属性更新路径填充。
  RcInode(Inode inode, int refcount, SteadyTime timestamp)
      : inode(std::make_shared<InodeWithTime>(inode, timestamp)),
        refcount(refcount),
        extendStripeLock() {}

  // Both read paths sample at most once per interval, even without a collector,
  // for sync/close piggybacking. Only the sampling CAS winner loads the inode
  // snapshot and attempts report admission; hot reads do not write shared state.
  // 从一次读结果采样访问时间，返回值交给调用方尝试上报并在拒收时撤销预留。
  std::optional<AtimeReportThrottle::ReportClaim> recordReadAndTryReportAtime(ssize_t bytes,
                                                                              const FuseConfig &config,
                                                                              UtcTime accessedAt) {
    // 读取失败或遇到文件末尾没有返回字节时不记访问。
    if (bytes <= 0) {
      // 不向收集器申请上报名额。
      return std::nullopt;
    }
    // 读取本次相对访问时间策略使用的间隔。
    const auto threshold = config.relatime_threshold();
    // 采样间隔最多十分钟，过密、乱序或并发竞争失败的样本在此退出。
    if (!readAtime.recordRead(accessedAt, std::min(threshold, 10_min))) {
      // 未赢得采样的热读无需再加载节点快照。
      return std::nullopt;
    }
    // 收集器关闭时仍保留刚才的样本供同步或关闭时捎带。
    if (!config.meta().atime_collector().enable()) {
      // 仅跳过独立上报。
      return std::nullopt;
    }
    // Together these checks compare against max(atime, mtime, ctime, last report).
    // 比较快照中的访问、修改和状态变更时间，筛掉未达到阈值的读。
    if (!inode.load()->inode.needsAtimeUpdate(accessedAt, threshold)) {
      // 元数据已足够新，无需占用本地上报窗口。
      return std::nullopt;
    }
    // 再按上次上报时间竞争预留，成功者持有可撤销的凭据。
    return readAtime.tryReport(accessedAt, threshold);
  }

  // 用当前缓存节点刷新动态属性，不确认任何额外写代数。
  CoTask<void> updateDynamicAttr() {
    // 持有快照引用直到异步更新完成，避免并发替换使参数失效。
    auto snapshot = inode.load();
    // 复用普通回包路径更新长度和直接读边界。
    co_await update(snapshot->inode);
  }

  // 在属性共享锁内取已确认的截断版本，避免与长度更新交错。
  CoTask<uint64_t> getTruncateVer() { co_return (co_await dynamicAttr.coSharedLock())->confirmedLength.truncateVer; }

  // Store a meta-returned inode snapshot into the local cache, keeping the cache monotonic by RPC
  // issue time. `issuedAt` must be captured *before* the meta RPC is issued, so that a reply from
  // an earlier-issued RPC never overwrites the reply of a later-issued one (their completion order
  // is not guaranteed). DynamicAttr separately retains versioned confirmed lengths so a rejected
  // snapshot cannot discard the length needed by the read-path hole clamp.
  // 按请求发起时间发布快照，避免较早请求因返回较晚覆盖新布局。
  void storeInodeSnapshot(const Inode &snapshot, SteadyTime issuedAt) {
    // 先构造不可分割的节点与时间组合，重试时复用。
    auto next = std::make_shared<InodeWithTime>(snapshot, issuedAt);
    // 持有当前对象，作为原子比较交换的期望值。
    auto cur = inode.load();
    // 仅在当前快照不比本次更新晚时重试，失败后按返回的当前值复查。
    while (cur->inodeUpdateTime <= issuedAt) {
      // 只有其他线程未替换期望对象时才发布，弱比较交换也允许虚假失败。
      if (inode.compare_exchange_weak(cur, next)) {
        // 发布成功即结束，旧对象由仍在使用它的读者保活。
        return;
      }
    }
  }

  // The file length this client can locally prove to exist: cached and confirmed metadata lengths
  // merged with the local write hint, all guarded by truncate version. Returns 0 for non-files.
  // 估算本地能证明的文件长度，不向元数据服务发起查询。
  CoTask<uint64_t> knownLength() {
    // 先固定一份节点快照，后续按截断版本处理与属性更新的时间差。
    auto snapshot = inode.load();
    // 非文件没有可用于数据读取的文件长度。
    if (!snapshot->inode.isFile()) {
      // 用零表示没有可证明的文件字节范围。
      co_return 0;
    }
    // 从同一文件快照读取长度与截断版本。
    auto vl = snapshot->inode.asFile().getVersionedLength();
    // 在同一把共享锁下比较确认值和写提示，避免混用两次完成状态。
    auto guard = co_await dynamicAttr.coSharedLock();
    // 先按版本合并缓存快照和独立记录的元数据确认值。
    auto length = guard->mergeConfirmedLength(vl);
    // 只有已知且同一截断版本的提示才能扩展可证明范围。
    if (guard->hintLength.has_value() && guard->hintLength->truncateVer == length.truncateVer) {
      // 本地写不能缩小元数据已经确认的长度。
      length.length = std::max(length.length, guard->hintLength->length);
    }
    // 仅返回字节数，调用者不据此改变同步进度。
    co_return length.length;
  }

  // Merge locally tracked dirty attributes (mtime and the write hint length) into a freshly
  // stat-ed inode, as a local alternative to a meta sync (merge_on_stat mode). atime is left to
  // the server stat result, reflecting the collector/server relatime policy. The hint length is only recorded after
  // the covering storage writes are acked (finishWrite), so like knownLength() it is a provable
  // length, guarded by truncate version. Confirmed metadata is merged even without dirty writes:
  // the stat reply may predate an already completed sync/truncate. Unsynced writes still require
  // a known hint, either at the current version or covered by the confirmed length; otherwise
  // the caller must fall back to a real meta sync.
  // 尝试就地合并属性，返回假要求调用者改走真实同步。
  CoTask<bool> mergeStat(Inode &out, Duration timeGranularity) {
    // 非文件无需核实未提交写。
    if (!out.isFile()) {
      // 直接接受本次属性查询结果。
      co_return true;
    }
    // 锁住同一份脏状态，避免检查写代数后提示又被并发写改变。
    auto guard = co_await dynamicAttr.coSharedLock();
    // 先投影本地时间，若长度无法确认则调用方还需替换这份结果。
    guard->mergeTimes(out, timeGranularity);
    // 即使没有脏写，也要防止旧查询覆盖已经确认的截断或增长。
    auto length = guard->mergeConfirmedLength(out.asFile().getVersionedLength());
    // 仅在完整同步落后于已完成写时检查本地长度证据。
    if (guard->synced < guard->written) {
      // 缺少提示意味着可能存在结果不明的存储写。
      if (!guard->hintLength.has_value()) {
        // 不能仅凭本次查询回答长度，要求重新同步。
        co_return false;
      }
      // 借用锁内的提示，在释放共享锁前完成版本判断。
      const auto &hint = *guard->hintLength;
      // 同版本提示可直接与已确认长度合并。
      if (hint.truncateVer == length.truncateVer) {
        // 把本地已完成写超出元数据的部分反映给查询者。
        length.length = std::max(length.length, hint.length);
      // 更新版本的提示需要新元数据，旧版本提示若超出已有长度也不能忽略。
      } else if (hint.truncateVer > length.truncateVer || hint.length > length.length) {
        // An older-version write may have landed after truncate. Only known
        // metadata covering it can avoid a query; a future-version hint also
        // requires fresh metadata before its length can be trusted.
        // 交给同步路径核实，已被确认长度覆盖的旧提示则可继续。
        co_return false;
      }
    }
    // 同时更新应答中的长度和截断版本，避免两者来自不同结果。
    out.asFile().setVersionedLength(length);
    // 本地证据足够，此次属性查询可省去同步请求。
    co_return true;
  }

  // Finish a stat fallback from a real sync reply. A later successful sync or
  // truncate may already have confirmed newer metadata, but newer dirty writes
  // must not force this stat to chase another generation or clear their hints.
  // 在回退同步后仅补入已确认长度，避免追赶同步期间发生的新写。
  CoTask<void> mergeConfirmedStat(Inode &out) {
    // 非文件不携带版本化文件长度。
    if (!out.isFile()) {
      // 保留调用方传入的原始属性。
      co_return;
    }
    // 在共享锁下查看同步返回后是否又完成了截断或其他同步。
    auto guard = co_await dynamicAttr.coSharedLock();
    // 仅修正应答副本，不清理后续写入的提示。
    out.asFile().setVersionedLength(guard->mergeConfirmedLength(out.asFile().getVersionedLength()));
  }

  // Every attribute reply of a file publishes the uncommitted write time too, floored to the FUSE
  // time_granularity; committed times keep the meta precision.
  // 给已有属性应答补上尚未提交的本地写时间。
  CoTask<void> mergeLocalTimes(Inode &out, Duration timeGranularity) {
    // 目录等非文件不参与本地写时间合并。
    if (!out.isFile()) {
      // 直接沿用服务端时间。
      co_return;
    }
    // 共享锁保护时间样本，取整只作用于输出节点。
    (co_await dynamicAttr.coSharedLock())->mergeTimes(out, timeGranularity);
  }

  // The caller holds the dynamicAttr exclusive lock, after changing the confirmed length or the acknowledged end.
  // 在属性独占锁内发布直接读补零上界，使其与写完成计数按顺序可见。
  void publishBound(const DynamicAttr &attr) { directRead.publish(attr.zeroFillBound()); }

  // The caller holds the dynamicAttr exclusive lock. Records a finished write: a successful one proves end, a failed
  // one (no end) keeps the acknowledged end. dropped: the acknowledged end of buffered data dropped after a failed
  // flush. The write counts as finished only once the bound covers it, together with finishedTails, the writes whose
  // tails the written-out or dropped buffer held.
  // 在调用者持有属性独占锁时统一结算存储写和缓冲尾部。
  void finishWriteLocked(DynamicAttr &attr,
                         const flat::UserInfo &user,
                         WriteTicket ticket,
                         std::optional<meta::VersionedLength> end,
                         std::optional<meta::VersionedLength> dropped,
                         uint64_t finishedTails,
                         std::optional<UtcTime> writeTime) {
    // 先登记本次写的结果，失败时使长度提示变为未知。
    attr.finishWrite(user, end, writeTime);
    // 刷写失败且放弃缓冲时，内核此前仍可能已确认其中的写。
    if (dropped) {
      // 保留被丢弃范围的应答末端，直接读可将其中的洞补零。
      attr.ackedEnd = joinVersionedLength(attr.ackedEnd, *dropped);
    }
    // 先让读者看见新边界，再允许其观察到写已全部结束。
    publishBound(attr);
    // 有效的写入凭据将完成计数加一，空凭据不会重复计数。
    ticket.finish();
    // 一并结束此前只剩缓冲尾部的写请求。
    directRead.finishWrites(finishedTails);
  }

  // Returns the file length for an attribute reply of the inode, from the same exclusive section.
  // 在同一临界区更新元数据确认状态并取出内核应答长度。
  CoTask<uint64_t> update(const Inode &inode,
                          uint64_t syncver = 0,
                          bool fsync = false,
                          std::optional<UtcTime> committed = std::nullopt) {
    // 非文件不访问文件布局。
    if (!inode.isFile()) {
      // 返回零占位，不发布直接读边界。
      co_return 0;
    } else {
      // 独占属性状态，阻止写完成在合并与计算应答之间插入。
      auto guard = co_await dynamicAttr.coLock();
      // 按本次同步范围和实际提交的时间更新进度。
      guard->update(inode, syncver, fsync, committed);
      // 把新的截断版本对应的补零上界交给直接读。
      publishBound(*guard);
      // 额外计入已应答的缓冲范围供内核使用。
      co_return guard->attrReplyLength();
    }
  }

  // Like update(), for a DataSync reply.
  // 应用数据同步结果，区分只确认长度和同时提交时间两种情况。
  CoTask<uint64_t> updateDataSync(const Inode &inode,
                                  uint64_t syncver,
                                  bool timesCommitted,
                                  std::optional<UtcTime> committed) {
    // 非文件无需记录追加模式和同步进度。
    if (!inode.isFile()) {
      // 返回零且不改变节点状态。
      co_return 0;
    }
    // 将长度确认、追加采样和应答计算放在一次独占更新内。
    auto guard = co_await dynamicAttr.coLock();
    // 根据服务端时间提交标记选择推进哪些写代数。
    guard->updateDataSync(inode, syncver, timesCommitted, committed);
    // 即使时间仍待提交，已确认长度也可供直接读使用。
    publishBound(*guard);
    // 返回包含同版本缓冲写的属性长度。
    co_return guard->attrReplyLength();
  }

  // Turn a meta reply into an attribute reply: update() with it, then give it the reply length and the local write
  // time, in one exclusive section. A successful utimens that set mtime first absorbs the writes up to absorbedUpTo.
  // 在一次属性更新中把服务端结果转换成内核应看到的本地视图。
  CoTask<void> updateForReply(Inode &out,
                              Duration timeGranularity,
                              std::optional<uint64_t> absorbedUpTo = std::nullopt) {
    // 仅普通文件需要叠加本地写入状态。
    if (!out.isFile()) {
      // 其他节点沿用原始回包。
      co_return;
    }
    // 独占锁防止新写插入时间吸收与属性投影之间。
    auto guard = co_await dynamicAttr.coLock();
    // 只有显式设置修改时间成功并提供了代数时才吸收旧写。
    if (absorbedUpTo) {
      // 保留取样之后产生的写时间。
      guard->absorbWrites(*absorbedUpTo);
    }
    // 刷新确认长度和条带，不把这次属性请求当成完整同步。
    guard->update(out);
    // 用确认值更新直接读边界，避免把仅在缓冲中的数据提前发布。
    publishBound(*guard);
    // 为内核单独补上已应答但未刷出的文件末端。
    out.asFile().length = guard->attrReplyLength();
    // 最后叠加仍待提交的本地时间事件。
    guard->mergeTimes(out, timeGranularity);
  }

  // 此接口仅接纳已截断的打开结果，生产路径 handleOpen 在需要截断时直接调用 truncate。
  CoTask<void> updateOnOpen(const Inode &snapshot, SteadyTime issuedAt, uint64_t writever, bool truncated) {
    // A later-issued ordinary open may observe metadata before an in-flight
    // sync commits. Publishing that snapshot would block the sync's confirmed
    // length after it clears the write hint. Only O_TRUNC publishes open results.
    // 只有执行了截断才发布打开结果，普通打开不会占用较新的快照时间。
    if (truncated) {
      // 把截断前捕获的写代数作为已完整确认的范围。
      co_await update(snapshot, writever, true);
      // 按打开请求发起时间竞争更新节点快照。
      storeInodeSnapshot(snapshot, issuedAt);
    }
  }

  // 只有缓冲已空且所有写均已完整同步时才撤销脏标记。
  CoTask<bool> clearDirtyIfClean(CoroSynchronized<std::set<InodeId>> &dirty) {
    // Serialize with both buffered appends and completion-time dirty insertion.
    // 先阻止缓冲追加，直到检查和删除脏项全部完成。
    auto bufferLock = co_await wbMtx.co_scoped_lock();
    // 尚有待刷字节时必须保留后台处理机会。
    if (writeBuf && writeBuf->len) co_return false;
    // 再持属性共享锁，挡住写完成路径更新代数并重新标脏。
    auto attrs = co_await dynamicAttr.coSharedLock();
    // 已写与已同步代数有差距时仍欠元数据提交。
    if (attrs->written != attrs->synced) co_return false;
    // 在两项条件仍成立时独占脏集合，删除当前节点编号。
    (co_await dirty.coLock())->erase(inode.load()->inode.id);
    // 表示已满足清理条件，即使集合原本没有该项也成立。
    co_return true;
  }

  // The ticket carries the truncate version and is counted as a started write until finishWrite.
  // 按 offset + length 的字节末端检查动态条带，必要时加锁复查并扩展，成功才登记在途写。
  CoTryTask<WriteTicket> beginWrite(flat::UserInfo userInfo,
                                    meta::client::MetaClient &meta,
                                    uint64_t offset,
                                    uint64_t length);

  // ret: bytes written, or negative if the write failed. A buffer flush passes its BufferFlush and whether all of the
  // buffer reached storage; a failed one passes the bytes written before the failure. An empty ticket stands for a
  // buffer flush that failed before beginWrite returned.
  // 按实际字节数或刷写结果结束写入，将待确认节点登记到脏集合。
  CoTask<void> finishWrite(flat::UserInfo userInfo,
                           WriteTicket ticket,
                           uint64_t offset,
                           ssize_t ret,
                           const BufferFlush *buffer = nullptr,
                           bool flushed = true);
  // 截断失败且可能改动数据时登记原时间并通知内核刷新属性。
  CoTask<void> finishTruncateFailure(flat::UserInfo userInfo, bool dataMayHaveChanged, UtcTime truncateTime);
};

// 每次打开独有的文件句柄，关联普通文件的共享状态或虚拟节点的私有状态。
struct FileHandle {
  // 普通文件由共享引用保活，虚拟文件打开时此处为空。
  std::shared_ptr<RcInode> rcinode;
  // 保存打开标志中的直接写选择，供写路径判断是否绕开本地缓冲。
  bool oDirect;
  // 可选的写租约由 closeV2 消费，共享会话要等最后一份租约交回，免会话写则无会话可关。
  std::unique_ptr<meta::client::WriteLease> writeLease{};
  // engaged iff this open is on a virtual file (rcinode is null then): the
  // per-open state minted by the serving node's open/create hook
  // 虚拟文件的打开钩子创建私有句柄，后续操作按该状态分派。
  std::unique_ptr<VirtFileHandle> virt;
  // 打开或创建时启用读会话才登记，最后一份登记释放后该节点退出候选集合。
  ReadSessionRegistry::Pin readSession{};
  // Opened with FOPEN_DIRECT_IO: reads skip the page cache even without O_DIRECT, and the kernel does not trim them
  // to i_size.
  // 记录内核实际按直接读处理的打开方式，即使应用未指定直接读也要自行裁剪读结果。
  bool fopenDirectIo = false;
  // This open in rcinode->userOpens.
  // 持有本次普通文件打开的授权凭据，释放后对应权限计数随之撤销。
  std::shared_ptr<void> userOpen{};
};

// 每次打开目录独立保存列举位置所依赖的标识和虚拟目录状态。
struct DirHandle {
  // 用挂载点内分配的句柄号查找真实目录的分页状态。
  size_t dirId;
  // 记录打开目录的进程，释放时不能用关闭请求的进程替代。
  pid_t pid;
  // 标识是否打开共享缓冲注册目录，决定是否参与进程级清理。
  bool iovDir;
  // start time of the opening process, to tell apart reused pids; 0 if unknown
  // 用进程启动时间区分复用的进程号，零表示无法确认所有者。
  uint64_t pidStartTime = 0;

  // Address for stateful virtual directory open/release hooks.
  // 保存虚拟目录编号，供有状态的打开与释放钩子定位节点。
  meta::InodeId ino{};

  // virtual dirs only: the listing snapshot taken on the first
  // readdir/readdirplus, paged through by offset continuations of either op;
  // dies with the handle. real dirs use the maps in FuseClients instead.
  // atomic because the kernel may issue concurrent getdents64 on one fd (the
  // FUSE thread pool runs them in parallel): set once via compare-exchange in
  // ensureVirtEntries, readers page an owning copy of the pointer
  // 首次列举用原子比较交换发布快照，并发续读按偏移访问同一份条目。
  folly::atomic_shared_ptr<std::vector<VirtEntry>> virtEntries;

  // 只有注册目录、正进程号和已知启动时间同时具备时才按进程计数。
  bool knownIovOwner() const { return iovDir && pid > 0 && pidStartTime != 0; }
};

// Streaming listing state of a real directory, grown page by page on demand.
//
// The kernel pages a single getdents64 through offset continuations and may
// issue several concurrently on one fd, replaying an offset it already asked
// for. entries is therefore append-only and never rewritten: entry i is pinned
// by "the i-th entry the meta service returned", so replaying an offset always
// yields the same sequence. nextCursor resumes the meta listing after the last
// entry materialized into entries; exhausted marks that the meta service has no
// more pages. A handle only materializes another page once a caller asks for an
// offset past what is already there.
//
// The root's virtDir entry is not paged: it is fixed, so it is seeded at index 0
// when the state is created and reported by the first reply.
// 每个真实目录句柄按返回顺序保存条目，重复偏移能重放同一段结果。
struct ReaddirState {
  // 记录一页在累计条目中的结束位置和原始名称查询时间。
  struct Page {
    // 页尾的排他下标，等于追加该页后的条目总数。
    size_t end;  // exclusive entry index
    // 发起这一页列举的单调时间，名称缓存有效期从此扣减。
    SteadyTime issuedAt;
  };

  // materialized entries, in listing order; index 0 is the root's seeded
  // virtDir entry, the rest follow the meta listing order
  // 只在尾部追加元数据条目，根目录还在首位预置虚拟入口。
  std::vector<DirEntry> entries;
  // 按页尾递增保存索引，供目录增强应答反查名称年龄。
  std::vector<Page> pages;
  // cursor to resume from; empty means "start from the beginning"
  // 下一次列举的续传游标，空串从头开始。
  std::string nextCursor;
  // meta service has no more pages to hand out
  // 服务端已无后续页时置真，避免越过末尾继续请求。
  bool exhausted = false;
  // whether this listing pages (true) or was pulled whole before its first
  // reply (false, the old behaviour). Sampled when the state is created, so a
  // hot update cannot change the behaviour of a listing half-way through it.
  // 创建状态时固定按需分页或首次全量拉取，热更新只影响新列举。
  bool incremental = true;
  // serializes page materialization *and* reply construction: a concurrent
  // extension must not append to entries while another request indexes them
  // (different handles stay independent)
  // 同一句柄的翻页和组装应答串行执行，防止扩容使另一请求的引用失效。
  folly::coro::Mutex mutex;

  // 按服务端顺序接收一页条目并为整页记录同一查询时间。
  void appendPage(std::vector<DirEntry> page, SteadyTime issuedAt) {
    // 空页没有可索引的条目，不能留下重复页尾。
    if (page.empty()) return;
    // 逐项转移所有权，保留先前已向内核公布的下标。
    for (auto &entry : page) {
      // 将当前条目移动到累计数组的末尾。
      entries.push_back(std::move(entry));
    }
    // 用追加后的总数标出这一页的排他上界。
    pages.push_back({entries.size(), issuedAt});
  }

  // 全量拉取中途失败时回退，根目录可保留预置的虚拟入口。
  void reset(size_t keep) {
    // 最多保留现有前缀，避免重置时凭空生成条目。
    entries.resize(std::min(keep, entries.size()));
    // 丢弃已失败列举的分页时间记录。
    pages.clear();
    // 清空游标让下一次查询从头开始。
    nextCursor.clear();
    // 允许调用者重新向元数据服务取页。
    exhausted = false;
  }

  // 按名称所在页的请求时间计算还可交给内核缓存的秒数。
  double remainingEntryTimeout(size_t index, double timeout, SteadyTime now) const {
    // 越界或虚拟入口都没有可复用的真实名称确认时间。
    if (index >= entries.size() || entries[index].id.isVirt()) return 0;
    // 二分查找首个页尾严格大于该下标的页面。
    auto page = std::upper_bound(pages.begin(), pages.end(), index, [](size_t index, const Page &page) {
      // 排他上界本身属于下一页。
      return index < page.end;
    });
    // 找不到对应页面时保守地不给名称缓存时间。
    if (page == pages.end()) return 0;
    // A later batchStat by inode does not validate the original name binding.
    // 从列举发起时计算经过秒数，后续按编号查属性不能延长名称有效期。
    auto age = std::max(0.0, std::chrono::duration<double>(now - page->issuedAt).count());
    // 剩余时间最低为零，不向内核传负值。
    return std::max(0.0, timeout - age);
  }

  // 在目录增强应答发出前按最新时间重新核算名称有效期。
  void applyEntryTimeout(size_t index, double timeout, SteadyTime now, fuse_entry_param &entry) const {
    // 调用方提供有效下标，未绑定节点或虚拟条目保留原应答策略。
    if (!entry.ino || entries[index].id.isVirt()) return;
    // 用扣除列举和后续查询耗时的秒数替换原缓存期限。
    entry.entry_timeout = remainingEntryTimeout(index, timeout, now);
    // 名称已过期时不能让内核据此建立新的查找引用。
    if (entry.entry_timeout == 0) {
      // 清零节点号以仅返回目录项信息。
      entry.ino = 0;
      // 同时取消该项附带属性的缓存时间。
      entry.attr_timeout = 0;
    }
  }
};

// 挂载点共享的客户端和运行状态，由应用启动并供各个异步请求复用。
struct FuseClients {
  // 构造名称绑定表并接入内核属性失效通知。
  FuseClients();
  // 析构时再次执行停机路径，兼顾部分初始化的对象。
  ~FuseClients();

  // 在进入挂载循环前建立会话、装配数据与元数据客户端并启动后台任务。
  Result<Void> init(const flat::AppInfo &appInfo,
                    const String &mountPoint,
                    const String &tokenFile,
                    FuseConfig &fuseConfig);
  // 先停止后台生产者和消费者，再按依赖关系释放客户端。
  void stop();
  // 供异步请求池退出后单独停止可能访问内核会话的通知任务。
  void stopFuseNotifications();

  // 将内核请求上下文转换为后端调用身份。
  UserInfo requestUserInfo(fuse_req_t req) const {
    // 在提取用户和组之前应用挂载点的根用户映射规则。
    auto ctx = rootUserMapping.map(*fuse_req_ctx(req));
    // 使用映射后的主身份和挂载令牌构造请求凭据。
    return UserInfo(Uid(ctx.uid), Gid(ctx.gid), fuseToken);
  }

  // 按工作协程编号消费已认领的环形队列任务，完成后尝试接续同一环。
  CoTask<void> ioRingWorker(int i);
  // 监听提交信号量，近期有任务时可短暂轮询。
  void watch(std::stop_token stop);
  // waits on the doorbells of rings registered by fd
  // 监听文件描述符注册的提交管道，停机时主动唤醒等待。
  void watchDoorbells(std::stop_token stop);
  // claims and enqueues the submitted IOs of every ring; true if it found any
  // 扫描所有环直到一轮未取到新任务，返回整个扫描期间是否有任务入队。
  bool scanIoRings();
  // 判断积压时是否允许已有排队任务吸收同一环的新提交。
  bool shouldMergeJobs() const {
    // 每次认领读取当前合并阈值，热更新可影响下一轮。
    auto backlog = config->io_job_merge_min_backlog();
    // 达到正阈值才请求自适应环为排队作业暂缓认领，出队时能否扩批另由 startJob 判断。
    return backlog > 0 && iojq->size() >= (size_t)backlog;
  }

  // 淘汰过期的元数据请求观测记录并更新占用量。
  CoTask<void> expireMetadataObservation();
  // 分批提取普通脏节点并合入关闭失败后仍待提交的节点。
  CoTask<void> periodicSyncScan();
  // 由同步协程按编号重查节点和写入者，必要时刷缓冲并补交元数据。
  CoTask<void> periodicSync(InodeId inodeId);
  // 按连续打开时长筛选读会话，在每批发送前再次核实存活状态。
  CoTask<void> reportReadSessions();

  // directory liveness for open/create/commit: a fresh timestamp
  // skips stat, otherwise query by inode id without rechecking the open-time
  // ACL. ENOENT/tombstone invalidates the positive cache; any error fails only
  // this operation. No session registry or broadcast. Kernel lookup/getattr
  // also populates the cache, always using the stat request's start time.
  // 在打开、创建或提交前核实对象目录仍存活，失败仅返回给当前操作。
  CoTryTask<void> ensureBlobDirAlive(meta::InodeId dir, const flat::UserInfo &ui);
  // Shared first-read/getattr query: conditionally publish attributes/existence,
  // preserving newer local events, and notify affected inodes outside the lock.
  // 查询对象属性并按查询前的观察序号更新名称缓存，空结果代表名称不存在。
  CoTryTask<std::optional<blobdir::BlobDirectory::BlobAttr>> statBlobAttrs(const flat::UserInfo &ui,
                                                                           const BlobNameEntry &entry);
  // Kernel GETATTR revalidates normal inodes; open checks absent/invalid hints.
  // 打开可复用有效的正缓存，内核查询可要求重新核实普通对象。
  CoTryTask<BlobAttrs> getBlobAttrs(const BlobInode &inode, const flat::UserInfo &ui, bool revalidate = false);

  // Refresh retained virtual directories; command attrs pick up their parent
  // ACL lazily. No dependency on the real inode remaining materialized.
  // 刷新已保留的虚拟入口权限，按查询发起时间排除迟到的旧权限。
  void updateBlobDirAcl(const meta::Inode &dir, SteadyTime requestedAt);

  // the effective blob dir gate: the
  // config switch AND the negotiated ATOMIC_O_TRUNC capability - the replace
  // activation protocol only reads open flags, so without atomic O_TRUNC the
  // feature must stay off entirely (a stripped O_TRUNC would silently turn
  // replacements into rejected plain writes)
  // 判断当前挂载是否能安全提供对象目录的替换和提交语义。
  bool blobDirActive() const {
    // 配置须启用且协商保留原子截断，打开钩子才能识别替换请求。
    return config && config->blob_dir().enable() && atomicOTruncEnabled.load(std::memory_order_relaxed) &&
           // 排除内核写回缓存，避免提交依赖的刷新和属性语义发生变化。
           !writebackCacheEnabled.load(std::memory_order_relaxed);
  }

  // Report incompatible enable requests at mount negotiation and config updates.
  // The effective gate above still checks the negotiated capabilities on every use.
  // 能力协商完成后提示配置与实际能力的冲突，不改变协商结果。
  void warnIfBlobDirInactive() const;

  // Normally trust default_permissions, including the caller's supplementary groups.
  // The kernel sees the original credentials, so check the mapped identity here
  // using UID and primary GID (supplementary groups are unavailable in the daemon).
  // 根据内核权限检查和身份映射情况决定是否在守护进程内复核访问。
  Result<Void> checkBlobAcl(const meta::Acl &acl, const flat::UserInfo &user, meta::AccessType type) const {
    // 内核已按原身份检查且请求未命中映射身份时可直接信任检查结果。
    if (kernelChecksPermission && !rootUserMapping.isMappedIdentity(user.uid.toUnderType(), user.gid.toUnderType())) {
      // 避免用守护进程缺少附加组的身份重复拒绝已授权请求。
      return Void{};
    }
    // 其余情况按后端用户、主组和请求的访问类型检查目录权限。
    return acl.checkPermission(user, type);
  }

  // 挂载点独占网络客户端，远端调用和后台执行器依赖它存活。
  std::unique_ptr<net::Client> client;
  // 共享管理客户端负责会话续期、路由信息和配置更新。
  std::shared_ptr<client::MgmtdClientForClient> mgmtdClient;
  // 普通文件批量读写和对象目录共用同一存储客户端。
  std::shared_ptr<storage::client::StorageClient> storageClient;
  // 元数据客户端执行节点查询、同步、租约关闭和读会话上报。
  std::shared_ptr<meta::client::MetaClient> metaClient;

  // 挂载启动时取得的令牌，与每次请求的用户和组组合使用。
  std::string fuseToken;
  // 保存根用户映射规则，前台请求和周期同步均据此转换身份。
  RootUserMapping rootUserMapping;
  // 以集群标识作为挂载名，供查询挂载信息的控制请求返回。
  std::string fuseMount;
  // 规范化后的实际挂载路径，无重挂载前缀时也用于标识共享缓冲。
  Path fuseMountpoint;
  // 可选的重挂载路径前缀，存在时优先用作对外路径标识。
  std::optional<Path> fuseRemountPref;
  // 热更新的读前清零开关，读取路径按次加载。
  std::atomic<bool> memsetBeforeRead = false;
  // 传给多线程会话循环的最大空闲线程数。
  int maxIdleThreads = 0;
  // 结合配置和逻辑处理器数量确定的会话线程上限。
  int maxThreads = 0;
  // 控制多线程循环是否为工作线程克隆设备描述符。
  bool cloneFd = false;
  // 挂载时请求启用内核写回缓存的配置值。
  bool enableWritebackCache = false;
  // 控制初始化时是否请求并发目录操作能力。
  bool enableParallelDirops = false;
  // Tri-state atomic_o_trunc knob: nullopt = keep libfuse default; true/false = force.
  // 未指定时沿用库默认值，显式真假分别要求开启或关闭原子截断。
  std::optional<bool> enableAtomicOTrunc = std::nullopt;
  // the ATOMIC_O_TRUNC capability actually negotiated at mount time
  // (handleInit): kernel support AND not forced off - a blobDirActive() input
  // 初始化协商后实际启用的原子截断能力，供对象目录入口检查。
  std::atomic<bool> atomicOTruncEnabled = false;
  // Per-fd direct_io does not disable inode metadata writeback. Blob commits
  // require FLUSH and authoritative daemon attributes, so exclude this capability
  // even when blob_dir.enable is turned on after mount initialization.
  // 实际启用的写回缓存能力，即使运行中才开启对象目录也要检查。
  std::atomic<bool> writebackCacheEnabled = false;
  // Config updates may arrive before FUSE_INIT; diagnose capabilities only after
  // negotiation has published both flags above.
  // 发布前两项能力均已确定的信号，防止过早的配置回调误报。
  std::atomic<bool> fuseCapabilitiesNegotiated = false;
  // Whether the kernel supports expire-only dentry invalidation (FUSE_EXPIRE_ONLY,
  // protocol >= 7.38). Probed once in handleInit() at mount time, read by the
  // notifier threads.
  // 是否支持只让目录项过期的通知，供后台通知线程选择操作。
  std::atomic<bool> supportExpireEntry = false;
  // whether the mount carries default_permissions, i.e. the kernel enforces
  // permission checks itself; set once in fuseMainLoop() before the mount,
  // read by checkBlobAcl()
  // 主循环记录是否启用内核默认权限检查，供对象访问校验使用。
  bool kernelChecksPermission = false;

  // 文件名匹配方加读锁，配置回调加写锁替换整份免会话后缀索引。
  folly::Synchronized<SessionlessSuffixes> sessionlessSuffixes;
  // 持有挂载配置回调的注册凭据，停机时先注销再释放回调访问的对象。
  std::unique_ptr<ConfigCallbackGuard> onFuseConfigUpdated;

  // 按真实节点号共享本地状态，表项移除后在途请求仍可持有各自的引用。
  std::unordered_map<InodeId, std::shared_ptr<RcInode>> inodes = {
      // 为根节点预置两个查找引用和一份初始空快照。
      {InodeId::root(), std::make_shared<RcInode>(Inode{}, 2, SteadyClock::now())}};
  // 共享锁允许并发查表和增加引用，新增表项、扣减引用及移除改用独占锁。
  folly::coro::SharedMutexFair inodesMutex;
  // 按节点聚合已登记的普通文件句柄，连续打开时长从引用数由零变一时算起。
  ReadSessionRegistry readSessions;

  // incremental listing state of open real directories, keyed by dir handle id
  // and dropped in releasedir. Entries are materialized a page at a time as
  // readdir/readdirplus advance, instead of listing the whole directory up
  // front, so opening a huge directory no longer waits for every meta page.
  //
  // held by shared_ptr because ReaddirState owns a coroutine mutex and so is
  // neither movable nor copyable, and because a coroutine may keep advancing a
  // listing after releasedir dropped it from the map; the shared_ptr keeps the
  // object alive until that coroutine is done with it.
  // 按目录句柄号保存真实目录的列举状态，释放句柄后在途协程仍可持有它。
  std::unordered_map<uint64_t, std::shared_ptr<ReaddirState>> readdirResults;
  // 保护句柄到列举状态的映射，单个目录翻页另由状态内的锁保护。
  folly::coro::Mutex readdirResultsMutex;

  // 以原子递增方式为每次打开目录分配独立编号，从零开始。
  std::atomic_uint64_t dirHandle{0};

  // open handles of the iovs virtual dir per process, keyed by (tgid, process start time).
  // iovs owned by a process are swept only when its last handle is released, so extra
  // opendir()+closedir() of the dir doesn't destroy the iovs of a live owner
  // 串行化同一进程打开计数的增减和最后一次关闭的判定。
  std::mutex iovDirOpensMutex;
  // 以进程号和启动时间联合计数，最后一个目录句柄关闭时才清理匹配的缓冲。
  std::map<std::pair<pid_t, uint64_t>, int> iovDirOpens;

  // 普通读、堆载荷转注册内存及对象提交共享此池，已在写池中的载荷可直接复用。
  std::shared_ptr<net::RDMABufPool> bufPool;
  // Large write payloads, apart from bufPool: payload buffers are held while their writes are queued.
  // 单独保留大块写入的载荷，排队期间不会占住共享池的全部空间。
  std::shared_ptr<net::RDMABufPool> writeBufPool;
  // At most half of the libfuse threads wait for a writeBufPool buffer, leaving the rest for reads and metadata.
  // 写池满且允许等待时，拿不到名额的线程改用堆副本，避免所有会话线程都阻塞在写池上。
  std::unique_ptr<folly::fibers::Semaphore> writePoolWaitLimit;

  // blob directory support: the
  // storage-protocol facade (over the normal IO path's storage client) and
  // the name-slot binding table shared by the two blob virt nodes
  // 在现有存储客户端之上执行对象读写、列举和删除。
  std::shared_ptr<blobdir::BlobDirectory> blobDir;
  // 保存对象名称绑定、虚拟节点和目录存活确认，供多个虚拟入口共享。
  BlobDirTable blobTable;

  // 借用主循环创建的内核会话，销毁后由主循环置空。
  fuse_session *se = nullptr;
  // 管理环形队列的轮询订阅，主循环销毁会话前先关闭订阅。
  std::shared_ptr<IoRingPollSession> pollSession;

  // 信号量等待的相对时长，以纳秒存储，配置回调可原子替换。
  std::atomic<std::chrono::nanoseconds> jitter;

  // 按缓冲标识和槽位定位进程注册的共享内存。
  IovTable iovs;
  // 保存已注册的提交环及供监听线程等待的共用信号量。
  IoRingTable iors;
  // 汇集按描述符注册的管道通知，并提供停机唤醒通道。
  IoRingDoorbells doorbells;
  // 有界任务队列在监听线程和处理协程之间传递已认领的提交项。
  std::unique_ptr<BoundedQueue<IoRingJob>> iojq;  // job queue
  // 持有信号量和管道两条监听线程，停机时先请求停止再逐一等待。
  std::vector<std::jthread> ioWatches;
  // 保存每个工作协程的完成凭据，供释放共享内存前等待退出。
  std::vector<folly::SemiFuture<Void>> ioWorkerFutures;
  // 统一发出取消请求，各工作协程通过独立的取消状态接收。
  folly::CancellationSource cancelIos;

  // 按用户解析只读限制和读写策略，供元数据回调及批量请求使用。
  UserConfig userConfig;

  // 按节点号去重的待同步集合，扫描取走后新写或可重试失败可再次加入。
  CoroSynchronized<std::set<InodeId>> dirtyInodes;
  // Inodes whose failed close left the length and write time to this mount. remove_entry keeps their
  // RcInode, and periodic sync retries them, also when disabled, until their writes are committed or
  // an error rules out every retry. Lock order: inodesMutex before pendingCommits.
  // 关闭失败后需补交属性的节点，即使查找引用归零也暂留在表中，普通周期同步关闭时仍单独扫描。
  CoroSynchronized<std::set<InodeId>> pendingCommits;
  // 记录限量扫描上次取出的编号，下轮在集合中按该编号精确查找。
  std::atomic<InodeId> lastSynced;
  // stop() joins the runner before either observation member is destroyed.
  // 可选的元数据请求观测器，仅启用时安排后台过期清理。
  std::optional<MetadataRequestObserver> metadataRequestObserver;
  // 记录过期清理返回的观测器内存字节数。
  monitor::ValueRecorder metadataObserverMemoryBytes{"fuse.metadata_observer.memory_bytes", std::nullopt, false};
  // 承载同步扫描、读会话上报和可选过期清理的定时任务。
  std::unique_ptr<BackgroundRunner> periodicSyncRunner;
  // 消费节点编号并执行实际同步，独立于负责选取候选的定时任务。
  std::unique_ptr<CoroutinesPool<InodeId>> periodicSyncWorker;

  // 异步向内核发送缓存失效通知，会话拆除前需等待通知线程结束。
  FuseNotifier notifier;
  // 借用应用持有的挂载配置，后台扫描和请求处理期间必须保持有效。
  const FuseConfig *config;
};
}  // namespace hf3fs::fuse
