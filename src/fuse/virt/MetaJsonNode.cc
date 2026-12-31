#include "MetaJsonNode.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <fcntl.h>
#include <folly/ScopeGuard.h>
#include <folly/experimental/coro/Mutex.h>

#include "fbs/meta/Service.h"
#include "lib/api/fuse.h"

namespace hf3fs::fuse {
namespace {
// 读写句柄初始未选通道，内联调用与会话操作通过原子切换争用首次选择权。
enum class HandleMode : uint8_t { kNone = 0, kInline = 1, kSession = 2 };
}  // namespace

// 同一控制节点上的会话共享执行器与资源上限，内联请求由 AsyncFuse 自行执行。
struct MetaJsonNode::State {
  // 保存建树时注入的元数据请求回调。
  Execute execute;
  // 限制已取得槽位且尚未释放的大请求会话数。
  size_t maxSessions;
  // 限制所有会话记账的正文总字节数，不统计字符串容量或传输副本。
  size_t maxTotalBytes;
  // 原子记录占用槽位数，初始没有会话写入。
  std::atomic<size_t> sessions{0};
  // 原子汇总请求或响应当前占用的字节额度。
  std::atomic<size_t> totalBytes{0};
  // 将执行器和配额保存在同一对象，供多个打开句柄共享。
  State(Execute fn, size_t maxSessions, size_t maxTotalBytes)
      : execute(std::move(fn)),
        maxSessions(maxSessions),
        maxTotalBytes(maxTotalBytes) {}

  // 首次写入尝试占用一个槽位，满额立即失败。
  bool tryAcquireSlot() {
    // 取得尝试递增的初始计数，竞争失败时由原子操作更新。
    auto count = sessions.load();
    // 每轮按最新计数重新核对上限再尝试占位。
    do {
      // 达到上限时不递增，调用者尚未持有槽位。
      if (count >= maxSessions) return false;
    // 仅当计数未变时加一，弱比较交换失败则重试。
    } while (!sessions.compare_exchange_weak(count, count + 1));
    // 成功后由写入方负责登记或撤销本次占位。
    return true;
  }

  // 按新增字节预留共享额度，写入正文与扩容响应都使用这里。
  bool tryReserveBytes(size_t delta) {
    // 没有增长时无需争用全局计数器。
    if (delta == 0) return true;
    // 用当前已记账量作为第一次比较的期望值。
    auto used = totalBytes.load();
    // 其他会话增减额度后必须重新计算可用空间。
    do {
      // 先排除单次超限，再用减法比较剩余额度，避免无符号加减溢出。
      if (delta > maxTotalBytes || used > maxTotalBytes - delta) return false;
    // 把核对过的旧值原子替换为新值，失败就用更新后的旧值再试。
    } while (!totalBytes.compare_exchange_weak(used, used + delta));
    // 返回成功后调用方必须把增量记入本会话。
    return true;
  }

  // 缩小响应或清理会话时从共享计数中扣回相应额度。
  void releaseBytes(size_t delta) {
    // 只扣减已记账的非零字节，避免空操作修改共享计数。
    if (delta) totalBytes.fetch_sub(delta);
  }
};

// 一份打开状态随文件句柄共享，复制描述符不会建立另一份提交状态。
struct MetaJsonNode::Session : VirtFileHandle {
  // 持有共享配额对象，保证关闭时能归还资源。
  std::shared_ptr<State> state;
  // 大请求提交使用打开者的用户信息，内联请求另取当前请求身份。
  meta::UserInfo user;
  // 只读句柄只能走内联通道，不能写入或提交会话。
  bool readOnly = false;
  // 内联路径不取会话锁，靠原子模式与首次写入或提交互斥。
  std::atomic<HandleMode> mode{HandleMode::kNone};
  // 串行化同一会话的读写和提交，提交期间跨 RPC 持有。
  folly::coro::Mutex mutex;
  // 标记当前句柄是否需要在失败或析构时归还一个槽位。
  bool hasSlot = false;
  // 当前占用的字节额度，正文移入执行器后仍保留这笔账。
  size_t accountedBytes = 0;
  // 提交前积累请求，成功后改为可按偏移读取的响应。
  std::string bytes;
  // 封存后禁止追加，后续提交只查看已有结果。
  bool sealed = false;
  // 保存失败状态或执行期间的未知结果，成功安装响应后清空。
  std::optional<Status> error;

  // 复制打开者身份并持有共享状态，打开阶段不占大请求配额。
  Session(std::shared_ptr<State> state, const meta::UserInfo &user, bool readOnly)
      : state(std::move(state)),
        user(user),
        readOnly(readOnly),
        // 只读打开直接选定内联模式，读写打开保留首次选择权。
        mode(readOnly ? HandleMode::kInline : HandleMode::kNone) {}
  // 最后销毁句柄时清理未提交请求或仍供读取的响应。
  ~Session() override {
    // 先释放正文内存并退还字节额度。
    releaseBuffer();
    // 再按实际占用情况归还会话槽。
    releaseSlot();
  }

  // 统一回收请求和响应共用的缓冲区与记账额度。
  void releaseBuffer() {
    // 用空串交换，使原有存储随临时对象析构。
    std::string().swap(bytes);
    // 按账面数归还，即使请求正文已被移走也能准确扣减。
    state->releaseBytes(accountedBytes);
    // 清零后再次析构不会重复归还。
    accountedBytes = 0;
  }

  // 只归还成功取得且尚未释放的会话槽。
  void releaseSlot() {
    // 未写入或已在失败路径归还的句柄无需扣减。
    if (hasSlot) {
      // 让其他句柄可以立即竞争这个槽位。
      --state->sessions;
      // 清除本地持有标志，防止析构重复扣减。
      hasSlot = false;
    }
  }

  // 把会话置为不可重提的失败状态，保留错误但释放配额。
  void fail(Status status) {
    // 禁止后续写入拼接到失败请求上。
    sealed = true;
    // 保留具体原因供再次提交和读取时返回。
    error = std::move(status);
    // 丢弃部分请求或无法交付的响应。
    releaseBuffer();
    // 失败结果无需继续占用并发会话名额。
    releaseSlot();
  }
};

// 每个节点创建一份共享计数状态，所有打开的会话从中取得额度。
MetaJsonNode::MetaJsonNode(Execute execute, size_t maxSessions, size_t maxTotalBytes)
    : state_(std::make_shared<State>(std::move(execute), maxSessions, maxTotalBytes)) {}

// 内联请求解析成功后由 AsyncFuse 调用，节点仅负责判定通道。
Result<Void> MetaJsonNode::enterInline(VirtFileHandle &fh) const {
  // 调用方已按 meta-json 编号确认这是本节点创建的句柄。
  auto &session = static_cast<Session &>(fh);
  // 只有尚未选择通道的句柄允许发生状态切换。
  auto expected = HandleMode::kNone;
  // 首次抢占成功或其他内联调用已选定同一模式都可以继续。
  if (session.mode.compare_exchange_strong(expected, HandleMode::kInline) || expected == HandleMode::kInline) {
    return Void{};
  }
  // 已进入分段会话时拒绝内联，避免同一描述符混用两种协议。
  return makeError(StatusCode::kInvalidArg, "meta-json handle is already a write/read session");
}

// 为所有打开实例提供同一份控制文件身份。
CoTryTask<VirtAttrs> MetaJsonNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 拒绝同标签下的其他编号，按基类规则返回未找到。
  if (ino != meta::InodeId::metaJson()) co_return co_await VirtNode::getattr(ino, ui);
  VirtAttrs attrs;
  // 保留固定编号以便后续 ioctl 识别句柄类型。
  attrs.id = ino;
  // 文件允许读写，长度保持默认零，具体操作受打开模式限制。
  attrs.mode = S_IFREG | 0666;
  // Responses are per open, so inode stat never exposes a session's size.
  co_return attrs;
}

// 校验控制文件的打开方式并建立独立会话。
CoTryTask<std::unique_ptr<VirtFileHandle>> MetaJsonNode::open(meta::InodeId ino, int flags, const meta::UserInfo &ui) {
  // 仅固定命令文件可创建这种句柄。
  if (ino != meta::InodeId::metaJson()) co_return makeError(MetaCode::kNotFound);
  // 单独提取访问模式，避免其他标志影响只读和读写判定。
  const int accMode = flags & O_ACCMODE;
  // 排除只写以及截断、追加、创建、独占和同步写标志。
  if ((accMode != O_RDWR && accMode != O_RDONLY) ||
      (flags & (O_TRUNC | O_APPEND | O_CREAT | O_EXCL | O_SYNC | O_DSYNC))) {
    co_return makeError(StatusCode::kInvalidArg, "meta-json requires O_RDONLY or O_RDWR without extra open flags");
  }
  // 保存当前用户与只读限制，返回的基类指针由外层文件句柄接管。
  std::unique_ptr<VirtFileHandle> session = std::make_unique<Session>(state_, ui, accMode == O_RDONLY);
  // VirtFileHandle defaults force direct_io, no cache and serialized writes.
  // 沿用直通和串行写默认值，让分段请求直接进入本节点。
  co_return session;
}

// 把本次写入追加到句柄内的请求串，此时尚未发起元数据操作。
CoTryTask<uint64_t> MetaJsonNode::write(VirtFileHandle &fh,
                                        uint64_t off,
                                        const uint8_t *data,
                                        uint64_t len,
                                        storage::client::IOBuffer *,
                                        uint64_t) {
  // 取回打开时创建的会话，写入不依赖内核锁属主。
  auto &session = static_cast<Session &>(fh);
  // 持锁核对偏移、预留配额并追加，防止另一次写入或提交穿插。
  auto lock = co_await session.mutex.co_scoped_lock();
  // 只读打开即使尚未发过内联请求也不能写入。
  if (session.readOnly) co_return makeError(MetaCode::kNoPermission, "meta-json handle is read-only");
  // 读写句柄若已用于内联请求，也不能再切换为分段请求。
  if (session.mode.load() == HandleMode::kInline) {
    co_return makeError(StatusCode::kInvalidArg, "meta-json handle is inline-only");
  }
  // 提交过或已失败的请求都不可继续修改。
  if (session.sealed) co_return makeError(MetaCode::kNoPermission, "meta-json session is sealed");
  // 仅首次写入申请会话槽，后续片段共用同一个槽。
  if (!session.hasSlot) {
    // 满额时本次写不封存句柄，若期间未切到内联模式，槽位释放后可在原句柄重试。
    if (!session.state->tryAcquireSlot()) {
      co_return makeError(ClientAgentCode::kTooManyOpenFiles, "too many meta-json sessions");
    }
    // 占位之后仍需与不取此锁的内联调用竞争模式。
    auto expected = HandleMode::kNone;
    // 只接受未选通道或已是会话的状态，内联抢先则撤销占位。
    if (!session.mode.compare_exchange_strong(expected, HandleMode::kSession) && expected != HandleMode::kSession) {
      // 此时 hasSlot 仍为假，必须直接退还刚增加的全局计数。
      --session.state->sessions;
      co_return makeError(StatusCode::kInvalidArg, "meta-json handle is inline-only");
    }
    // 从这里开始失败处理和析构都能按标志回收槽位。
    session.hasSlot = true;
  }
  // 写偏移必须恰好接在请求末尾，禁止空洞和覆盖。
  if (off != session.bytes.size()) {
    // 偏移错误使整条命令失效，防止残留前缀被提交。
    session.fail(Status(StatusCode::kInvalidArg, "meta-json writes must be contiguous"));
    // 把已保存的错误同步返回本次写请求。
    co_return makeError(*session.error);
  }
  // 按单请求上限减去已写字节，判断新片段是否装得下。
  if (len > meta::JsonReq::kMaxRequestSize - session.bytes.size()) {
    // A partial oversized command must never be submitted by a later submit ioctl.
    // 超限即封存失败并释放先前片段占用的资源。
    session.fail(Status(MetaCode::kFileTooLarge, "meta-json request exceeds 16 MiB"));
    co_return makeError(*session.error);
  }
  // 零长度写仍经历模式和偏移校验，但不占字节额度。
  if (len) {
    // 拷贝前预留整个片段，避免部分接收后超出共享限制。
    if (!session.state->tryReserveBytes(len)) {
      // 配额不足时终止整个会话，已有正文也被丢弃。
      session.fail(Status(StatusCode::kNotEnoughMemory, "meta-json memory budget exceeded"));
      co_return makeError(*session.error);
    }
    // 先登记本次预留量，供后续提交调整或清理归还。
    session.accountedBytes += len;
    // 复制请求数据，写返回后不再依赖上层借出的注册缓冲区。
    session.bytes.append(reinterpret_cast<const char *>(data), len);
  }
  // AsyncFuse 用本段长度回复写请求，下一段偏移则按已缓存的总字节数校验。
  co_return len;
}

// 把文件同步与命令提交分开，避免关闭或同步时意外重发。
CoTryTask<void> MetaJsonNode::sync(VirtFileHandle &, bool isFsync, uint64_t) {
  // Never expose an RPC error through FUSE_FSYNC: ENOSYS would disable fsync
  // for the whole connection. FLUSH/close also never submits or replays errors.
  // 显式同步返回不支持，提示使用专门的提交命令。
  if (isFsync) co_return makeError(StatusCode::kNotSupported, "submit meta-json with its zero-capacity ioctl");
  // 普通 flush 直接成功，既不执行命令也不重报会话错误。
  co_return Void{};
}

// 执行大请求的显式提交，在同一打开状态上最多调用一次执行器。
CoTryTask<void> MetaJsonNode::ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input) {
  // 先识别命令族，其他控制命令返回不支持。
  if (!lib::fuse::isHf3fsIocMetaJson(cmd)) co_return makeError(StatusCode::kNotSupported);
  // 命令编码的容量和实际输入都必须为空，内联数据由外层处理。
  if (_IOC_SIZE(cmd) != 0 || !input.empty()) {
    co_return makeError(StatusCode::kInvalidArg, "command-file submission takes no inline buffer");
  }
  // 提交与此前的分段写入共享同一份会话。
  auto &session = static_cast<Session &>(fh);
  // 持有协程锁直至执行和结果安装完成，其他提交和读取只能等待终态。
  auto lock = co_await session.mutex.co_scoped_lock();
  // 允许尚未写入的读写句柄先选会话模式，再检查正文。
  auto expected = HandleMode::kNone;
  // 只读句柄或已选择内联的句柄不能提交分段会话。
  if (session.readOnly ||
      (!session.mode.compare_exchange_strong(expected, HandleMode::kSession) && expected != HandleMode::kSession)) {
    co_return makeError(StatusCode::kInvalidArg, "meta-json handle is inline-only; cannot submit session");
  }
  // 只有首次提交进入执行路径，重复调用直接复用下方保存的结果。
  if (!session.sealed) {
    // 没有正文时拒绝发送，包含只进行过零长度写的情况。
    if (session.bytes.empty()) {
      // 空提交也会封存句柄，不能再补写后重试。
      session.fail(Status(StatusCode::kInvalidArg, "empty meta-json request"));
      co_return makeError(*session.error);
    }
    // 发起异步调用前先封存，防止结果不明时再次执行同一命令。
    session.sealed = true;
    // Keep an uncertain failure even if dispatch throws or is cancelled. No
    // later submit ioctl may send this command again (dup/fork share this handle).
    // 先记下结果未知的错误，只有拿到明确结果后才替换或清除。
    session.error = Status(StatusCode::kIOError, "meta-json dispatch interrupted; outcome unknown");
    try {
      // 把正文所有权交给回调并等待返回，原请求字节额度暂不归还。
      // 封存限制的是本句柄调用执行器的次数，MetaClientImpl::jsonRequest 内部仍走 retry。
      auto result = co_await session.state->execute(session.user, std::move(session.bytes));
      // 执行器返回业务或传输错误时保存原始状态。
      if (result.hasError()) {
        // 终止会话并退还槽位和请求额度。
        session.fail(result.error());
      // 即使回调成功，超出单响应上限也不能交给读取方。
      } else if (result->size() > meta::JsonReq::kMaxResponseSize) {
        // 响应过大只使交付失败，不能据此认定服务端操作未执行。
        session.fail(Status(MetaCode::kFileTooLarge, "meta-json response exceeds 16 MiB"));
      } else {
        // 响应比原请求长时仅补足超出的部分。
        if (result->size() > session.accountedBytes) {
          // 以仍保留的请求额度抵扣响应长度。
          const size_t extra = result->size() - session.accountedBytes;
          // 其他会话可能已占满剩余额度，扩容必须重新竞争。
          if (!session.state->tryReserveBytes(extra)) {
            // 执行器已返回成功，扩容失败会丢弃响应并归还配额，重复提交仍返回该错误。
            session.fail(Status(StatusCode::kNotEnoughMemory, "meta-json memory budget exceeded"));
          } else {
            // 把增量计入本句柄，关闭时按完整响应长度归还。
            session.accountedBytes += extra;
            // 移入响应供读取方使用，不再保留原请求。
            session.bytes = std::move(*result);
            // 正文已就绪，撤销预设的结果未知错误。
            session.error.reset();
          }
        } else {
          // 响应未增长时立即退还请求与响应之间的差额。
          session.state->releaseBytes(session.accountedBytes - result->size());
          // 保留响应实际字节数，直至会话销毁。
          session.accountedBytes = result->size();
          // 将较短或等长的响应接入原会话缓冲区。
          session.bytes = std::move(*result);
          // 清空占位错误后，后续读取和重复提交都可看到成功状态。
          session.error.reset();
        }
      }
    // 捕获执行过程中抛出的标准异常，沿用预先记录的未知结果。
    } catch (const std::exception &) {
      // 释放资源并保持封存，避免把异常解释成可重新派发。
      session.fail(*session.error);
    }
  }
  // 首次失败和重复提交都返回已记录的同一状态。
  if (session.error) co_return makeError(*session.error);
  // 提交应答只表示响应已备好，正文由后续 read 取得。
  co_return Void{};
}

// 按调用者提供的字节区间复制会话响应，读取不消费缓冲区。
CoTryTask<uint64_t> MetaJsonNode::read(VirtFileHandle &fh,
                                       uint64_t off,
                                       uint8_t *data,
                                       uint64_t len,
                                       storage::client::IOBuffer *) {
  // 通过打开句柄定位响应，不能按共享的 inode 编号查找。
  auto &session = static_cast<Session &>(fh);
  // 等待同句柄的写入或提交结束，复制期间保持响应稳定。
  auto lock = co_await session.mutex.co_scoped_lock();
  // 内联通道由 ioctl 直接交付响应，没有可读的会话正文。
  if (session.readOnly || session.mode.load() == HandleMode::kInline) {
    co_return makeError(StatusCode::kInvalidArg, "meta-json handle is inline-only; cannot read session");
  }
  // 尚未提交时拒绝读取，避免把积累中的请求当成响应。
  if (!session.sealed)
    co_return makeError(StatusCode::kInvalidArg, "submit meta-json with ioctl before reading the response");
  // 封存失败时重报具体错误，不把空缓冲区误报为文件结束。
  if (session.error) co_return makeError(*session.error);
  // 偏移到达或超过末尾时返回零，否则按剩余字节和请求长度取小值。
  auto count = off >= session.bytes.size() ? 0 : std::min<uint64_t>(len, session.bytes.size() - off);
  // 只在确有数据时复制到上层借出的缓冲区。
  if (count) std::memcpy(data, session.bytes.data() + off, count);
  // 上层按实际复制长度回复，本次读取不会释放会话配额。
  co_return count;
}
}  // namespace hf3fs::fuse
