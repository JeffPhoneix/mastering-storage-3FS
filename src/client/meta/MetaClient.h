#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "common/app/ClientId.h"
#include "common/app/NodeId.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Path.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"

namespace hf3fs::meta::client {

// 写会话以 UUID 标识，与客户端编号一起构成发往元数据服务的会话信息。
using SessionId = hf3fs::Uuid;

// Client API options. Keep the wire request's existing fields for peer compatibility.
// 同步调用按位组合要求，客户端拆成 SyncReq 中各自独立的兼容字段。
enum class SyncFlags : uint32_t {
  // 不主动要求更新长度，仍可通过可选时间参数上报访问或修改时间。
  kNone = 0,
  // 请求确认文件长度，版本化提示供服务端判断能否采用本地写入结果。
  kUpdateLength = 1u << 0,
  // 必须同时指定 kUpdateLength，若响应中 timesCommitted 为假，FUSE 仍将该文件留在脏集合中。
  kDataOnly = 1u << 1,
  // 随长度更新保留修改时间，不能再携带 mtime 样本或截断标记。
  kTimeNeutral = 1u << 2,
  // 仅用于数据同步，允许服务端在条件满足时把精确文件末尾留在存储尾块。
  kAllowLazyEof = 1u << 3,
  // 客户端用该掩码拒绝未知位，已知位的组合仍须通过请求校验。
  kAll = 0x0f,
};
// 允许调用方组合标志，并让实现逐位检测所要求的同步行为。
BOOST_BITMASK(SyncFlags)

// 租约通过客户端指针标识签发方，关闭时会核对归属。
class MetaClient;
// 共享会话的引用数还包括已预留引用、正在等待复用打开结果的请求。
struct SharedWriteLeaseState;

// One successful write open. Must be consumed by closeV2 before destroying the client.
// The remote session is shared; the unique_ptr owning this token represents one local open.
// 每次成功写打开都得到独立凭据，同一远端会话可被多个本地打开引用。
class WriteLease {
 public:
  // 禁止复制构造，以免一次打开产生两个可交给 closeV2 的凭据。
  WriteLease(const WriteLease &) = delete;
  // 禁止用另一份凭据覆盖尚未交回的打开记录。
  WriteLease &operator=(const WriteLease &) = delete;

 private:
  // 由实现创建凭据，并在关闭时取走内部状态。
  friend class MetaClientImpl;
  // 将签发方与本次打开占用的状态绑定，所有权通过外层唯一指针转移。
  WriteLease(MetaClient *owner, std::shared_ptr<SharedWriteLeaseState> state)
      // 仅记录客户端身份，租约不会延长客户端寿命。
      : owner_(owner),
        // 共享持有状态，使其他句柄先关闭时本次打开仍能访问会话。
        state_(std::move(state)) {}
  // closeV2 拒绝将凭据交给另一个客户端。
  MetaClient *owner_;
  // 普通写打开可共享会话状态，无会话写打开独占自己的状态。
  std::shared_ptr<SharedWriteLeaseState> state_;
};

// 将打开结果和后续截断、关闭所需的信息一起交给 FUSE。
struct OpenResult {
  // 保存本次返回的属性，按 inode 打开时延迟文件长度可能仍是锚点。
  Inode inode;
  // 写打开即使免建会话也有租约，截断失败或内核拒收句柄时由 FUSE 主动交回。
  std::unique_ptr<WriteLease> lease{};
  // 为真时调用方须先完成已有文件的清零，再向内核报告打开成功。
  bool needTruncate = false;
  // 可选独占写凭证随本次清零请求回传，区别于负责关闭的本地租约。
  std::optional<Uuid> exclusiveWriteToken;
};

// 元数据客户端以用户身份发起协程请求，调用方等待结果后再发布属性或更新本地状态。
class MetaClient {
 public:
  // 允许通过接口释放实现，具体客户端析构时还会停止后台任务。
  virtual ~MetaClient() = default;

  // Server-registered operations (capabilities, chown); the client does not interpret them.
  // No automatic replay: an extension may have non-idempotent side effects.
  // 透传 JSON 和只读限制，可选 inode 将操作绑定到真实文件，响应超过字节上限时写操作可能已生效。
  virtual CoTryTask<JsonRsp> jsonRequest(const UserInfo &,
                                         std::string,
                                         bool,
                                         uint64_t,
                                         std::optional<InodeId> = std::nullopt) {
    // 未覆盖扩展接口的客户端直接报告不支持，不会向服务端提交载荷。
    co_return makeError(StatusCode::kNotSupported);
  }

  // 使用外部执行器启动后台关闭、节点探测和访问时间刷新，自管网络的实现自行启动。
  virtual void start(CPUExecutorGroup &exec) = 0;
  // 等待后台任务停止并尝试最后一次刷新访问时间，写租约应在销毁客户端前交回。
  virtual void stop() = 0;

  // 返回服务端认证后的用户信息，调用方据此取得经核验的身份。
  virtual CoTryTask<UserInfo> authenticate(const UserInfo &userInfo) = 0;

  // 无路径时直接查编号，有路径时从给定起点解析，末段符号链接由布尔参数控制。
  virtual CoTryTask<Inode> stat(const UserInfo &userInfo,
                                InodeId inodeId,
                                const std::optional<Path> &path,
                                bool followLastSymlink) = 0;

  // 按输入编号顺序返回属性，缺失或不可见的项留空，任一尾块补查失败则整批报错。
  virtual CoTryTask<std::vector<std::optional<Inode>>> batchStat(const UserInfo &userInfo,
                                                                 std::vector<InodeId> inodeIds) = 0;

  // 各路径共用末段跟随规则，批量 RPC 成功后，尾块补查错误只写回对应位置。
  virtual CoTryTask<std::vector<Result<Inode>>> batchStatByPath(const UserInfo &userInfo,
                                                                std::vector<PathAt> paths,
                                                                bool followLastSymlink) = 0;

  // 返回以字节计的总容量、已用空间和可用空间，挂载端再按块大小换算。
  virtual CoTryTask<StatFsRsp> statFs(const UserInfo &userInfo) = 0;

  // 有路径时可返回简化的解析轨迹，要求绝对路径时向根回溯，仅给编号时须为目录。
  virtual CoTryTask<Path> getRealPath(const UserInfo &userInfo,
                                      InodeId parent,
                                      const std::optional<Path> &path,
                                      bool absolute) = 0;

  // Optional output for client-side O_TRUNC: false until storage mutation starts;
  // true includes uncertain outcomes and partial writes. Open RPC failures leave it false.
  // 按编号或路径打开，只读时忽略会话，已有文件要求清零时由客户端完成截断。
  virtual CoTryTask<Inode> open(const UserInfo &userInfo,
                                InodeId inodeId,
                                const std::optional<Path> &path,
                                std::optional<SessionId> sessionId,
                                int flags,
                                // 可选输出在首次尝试改动存储前置真，失败时据此判断本地长度提示是否仍可信。
                                bool *dataMayHaveChanged = nullptr) = 0;

  // FUSE-facing opens never truncate storage. openV2 accepts writable inode opens only.
  // Creates inherit the parent layout and seed inode reuse if absent; otherwise their session is independent.
  // The caller must finish needTruncate under its inode IO lock before exposing open success.
  // openV2 returns the inode as stored: the length of a lazy-EOF file is its anchor.
  // sessionless: open for writing without a Meta write session (Meta must allow it, see
  // allow_sessionless_write_open). The lease then belongs to this open alone and its close
  // publishes pending changes through CloseReq; GC, session pruning and the writer credential do not see it.
  // 只接受 O_WRONLY 或 O_RDWR，末参为真时跳过共享会话表，关闭时仍用独立租约提交变更。
  virtual CoTryTask<OpenResult> openV2(const UserInfo &, InodeId, int, bool = false) {
    // 默认实现无法签发写租约，调用方不能据此建立文件句柄。
    co_return makeError(StatusCode::kNotImplemented);
  }
  // clientTime: the caller's clock for the times of a new file, ignored if the name exists.
  // sessionless: as for openV2, for a writable create.
  // 只读创建不签发租约，带会话的写创建仅在共享表尚无该 inode 时登记会话供后续打开复用。
  virtual CoTryTask<OpenResult> createV2(const UserInfo &,
                                         InodeId,
                                         const Path &,
                                         Permission,
                                         int,
                                         // 仅新建文件使用可选的客户端时钟，命中已有名称时忽略。
                                         std::optional<UtcTime> = std::nullopt,
                                         // 请求无会话写入时使用独立租约，只读创建本来就没有写会话。
                                         bool = false) {
    // 未实现此接口时不会退回到自行截断的旧创建流程。
    co_return makeError(StatusCode::kNotImplemented);
  }
  // Caller holds its inode IO lock exclusively through this call and local cache publication.
  // Use the inode/token from the current open/create result; no additional stat is issued.
  // A real token only completes the open's zero-length truncate. The zero UUID, for any
  // length, claims that the caller is the only writer (Meta's trust_zero_write_token).
  // mtime is the caller's write time for this truncate; without it meta stamps its own clock.
  // 持有 inode 独占 IO 锁时复用打开结果和目标字节长度，省去再次查询属性。
  virtual CoTryTask<Inode> truncate(const UserInfo &,
                                    const Inode &,
                                    uint64_t,
                                    // 显式非零凭证只允许清零，零凭证表示调用方声明自己是唯一写者。
                                    std::optional<Uuid> = std::nullopt,
                                    // 可选输出标识存储数据可能已变，即使后续元数据同步失败也保持为真。
                                    bool * = nullptr,
                                    // 可提供本次截断的写时间，缺省时由元数据服务计时。
                                    std::optional<UtcTime> = std::nullopt) {
    // 默认实现不执行存储操作，也不按编号重新查询。
    co_return makeError(StatusCode::kNotImplemented);
  }

  // timeNeutral: preserve mtime; update ctime only if the committed length changes (see SyncReq).
  // A close that fails with an ErrorHandling::retryable error is handed to the background closer
  // without the length update, write time, hint and timeNeutral: it only ends the session, and the
  // caller must commit the length and write time itself. Best-effort atime is retained.
  // 交回租约后即使关闭失败也不能复用，只有带会话的关闭请求遇到可重试错误才交给后台。
  // 共享引用未归零时保留会话，需更新长度或提交 mtime 时走 sync，否则用无会话关闭请求传递 atime。
  virtual CoTryTask<Inode> closeV2(const UserInfo &,
                                   // 传入空凭据或其他客户端签发的凭据会被具体实现拒绝。
                                   std::unique_ptr<WriteLease>,
                                   // 指示是否随本次关闭确认文件长度。
                                   bool,
                                   // 可选访问时间可随会话清理请求保留到后台重试。
                                   std::optional<UtcTime>,
                                   // 后台清理会话不补交修改时间，FUSE 在长度更新失败且符合补交条件时另行登记。
                                   std::optional<UtcTime>,
                                   // 长度提示携带截断版本，供服务端识别过时的写入观察。
                                   std::optional<VersionedLength> = std::nullopt,
                                   // 已另行设置写时间时可要求本次长度提交保留原修改时间。
                                   bool = false) {
    // 基类没有会话释放实现，签发租约的客户端须配套实现关闭。
    co_return makeError(StatusCode::kNotImplemented);
  }

  // 简化关闭按读写标记采样当前访问和修改时间，写过文件才请求更新长度。
  virtual CoTryTask<Inode> close(const UserInfo &userInfo,
                                 InodeId inodeId,
                                 std::optional<SessionId> sessionId,
                                 bool read,
                                 bool written) = 0;
  // 按编号关闭可选会话，显式携带长度更新要求、读写时间、版本提示和时间保留策略。
  virtual CoTryTask<Inode> close(const UserInfo &userInfo,
                                 InodeId inodeId,
                                 std::optional<SessionId> sessionId,
                                 bool updateLength,
                                 const std::optional<UtcTime> atime,
                                 const std::optional<UtcTime> mtime,
                                 std::optional<VersionedLength> hint = std::nullopt,
                                 bool timeNeutral = false) = 0;

  // 从指定起点定位目标，按末段跟随规则提交可选的属主、属组、权限和 inode 标志。
  virtual CoTryTask<Inode> setPermission(const UserInfo &userInfo,
                                         InodeId parent,
                                         const std::optional<Path> &path,
                                         bool followLastSymlink,
                                         std::optional<Uid> uid,
                                         std::optional<Gid> gid,
                                         std::optional<Permission> perm,
                                         std::optional<IFlags> iflags = std::nullopt) = 0;

  // 直接按 inode 设置标志位，无需构造路径或同时提交权限字段。
  virtual CoTryTask<Inode> setIFlags(const UserInfo &userInfo, InodeId inode, IFlags iflags) = 0;

  // clientTime: the operation clock for NOW fields and ctime; meta takes it only from the owner
  // or root of a regular file, independently of explicit atime/mtime values.
  // 根据末段跟随选项选择链接或目标，分别提交访问和修改时间，缺省字段保持不变。
  virtual CoTryTask<Inode> utimes(const UserInfo &userInfo,
                                  InodeId inodeId,
                                  const std::optional<Path> &path,
                                  bool followLastSymlink,
                                  std::optional<UtcTime> atime,
                                  std::optional<UtcTime> mtime,
                                  std::optional<UtcTime> clientTime = std::nullopt) = 0;

  // On failure, identifies the inode whose client-side O_TRUNC may have changed
  // data. Cleared on success and failures before data modification; no path lookup
  // is needed to invalidate that inode's local hint, even if its name has changed.
  // 在父目录下按权限和标志创建或打开文件，可携带写会话并指定布局。
  virtual CoTryTask<Inode> create(const UserInfo &userInfo,
                                  InodeId parent,
                                  const Path &path,
                                  std::optional<SessionId> sessionId,
                                  Permission perm,
                                  int flags,
                                  // 显式布局指定了链列表和表编号却缺少版本时，从管理路由补齐链表版本。
                                  std::optional<Layout> layout = std::nullopt,
                                  // 若清零失败且数据可能已变，输出实际受影响的编号，以便按编号丢弃旧提示。
                                  std::optional<InodeId> *possiblyModifiedInode = nullptr) = 0;

  // blobDir creates the leaf directory as a blob directory. NOTE: old meta servers
  // silently ignore the field (see MkdirsReq). Upgrade all meta servers before
  // enabling blob directory creation on clients.
  // 按权限和可选布局建目录，递归模式可补建中间层，blobDir 只作用于末级。
  virtual CoTryTask<Inode> mkdirs(const UserInfo &userInfo,
                                  InodeId parent,
                                  const Path &path,
                                  Permission perm,
                                  bool recursive,
                                  std::optional<Layout> layout = std::nullopt,
                                  bool blobDir = false) = 0;

  // 在 parent 下以 path 命名新链接，将 target 作为链接内容传给服务端。
  virtual CoTryTask<Inode> symlink(const UserInfo &userInfo, InodeId parent, const Path &path, const Path &target) = 0;

  // Create a FIFO or Unix domain socket. Meta servers older than this RPC reject it.
  // 按指定权限创建特殊节点，kind 区分命名管道与本地域套接字。
  virtual CoTryTask<Inode> mknod(const UserInfo &userInfo,
                                 InodeId parent,
                                 const Path &path,
                                 Permission perm,
                                 Special::Kind kind) = 0;

  // remove without check inode type
  // 通用删除不限制目标类型，递归时先查末段自身的编号并随请求提交。
  virtual CoTryTask<void> remove(const UserInfo &userInfo,
                                 InodeId parent,
                                 const std::optional<Path> &path,
                                 bool recursive) = 0;

  // only remove directory
  // 以目录类型约束发起删除，递归时也先绑定目标编号。
  virtual CoTryTask<void> rmdir(const UserInfo &userInfo,
                                InodeId parent,
                                const std::optional<Path> &path,
                                bool recursive) = 0;

  // unlink file
  // 仅移除指定的非目录项，禁止递归删除。
  virtual CoTryTask<void> unlink(const UserInfo &userInfo, InodeId parent, const Path &path) = 0;

  // 从源父目录移到目标父目录，附带重命名标志，移入回收站前先查源编号。
  virtual CoTryTask<Inode> rename(const UserInfo &userInfo,
                                  InodeId srcParent,
                                  const Path &src,
                                  InodeId dstParent,
                                  const Path &dst,
                                  // 移入回收站时将源项编号随请求发送，符号链接使用链接自身的编号。
                                  bool moveToTrash = false,
                                  // 非零标志写入请求，旧服务端未返回属性时客户端另查目标路径。
                                  uint8_t flags = 0) = 0;

  // limit is a page-size hint, capped at 4096 before cache-block alignment;
  // the actual count may be larger or smaller than the hint. Resume with the
  // last returned name while more is true.
  // 按路径列举时跟随末段符号链接，目标须为可读目录，请求属性时目录项与 inode 按下标对应。
  virtual CoTryTask<ListRsp> list(const UserInfo &userInfo,
                                  InodeId inodeId,
                                  const std::optional<Path> &path,
                                  // 空名称从头开始，续页时传上一页最后一个名称，服务端排除该名称。
                                  std::string_view prev,
                                  // 非正值采用服务端默认页长，缓存块对齐可能使实际条数超过提示。
                                  int32_t limit,
                                  // 请求属性时客户端还会补查延迟 EOF 文件的尾块，补查失败则整页报错，不重发列举请求。
                                  bool needStatus) = 0;

  // 设置目录供后续创建继承的布局，服务端拒绝更改已固定寻址方式的 blob 目录。
  virtual CoTryTask<Inode> setLayout(const UserInfo &userInfo,
                                     InodeId inodeId,
                                     const std::optional<Path> &path,
                                     Layout layout) = 0;

  // dataMayHaveChanged has the same conservative semantics as open(O_TRUNC).
  // exclusiveWriteToken: as for the inode-valued overload, after this call's own stat.
  // 只有编号时先查属性，再按目标字节长度处理存储块并向元数据服务同步截断结果。
  virtual CoTryTask<Inode> truncate(const UserInfo &userInfo,
                                    InodeId inodeId,
                                    uint64_t length,
                                    // 存储变更可能部分成功，调用方可用此输出决定是否丢弃缓存提示。
                                    bool *dataMayHaveChanged = nullptr,
                                    std::optional<UtcTime> mtime = std::nullopt,
                                    // 显式凭证仍受目标长度限制，非法组合在查询 inode 前被拒绝。
                                    std::optional<Uuid> exclusiveWriteToken = std::nullopt) = 0;

  // 用读写标记生成当前时间样本，写过时连同版本化长度提示请求更新长度。
  virtual CoTryTask<Inode> sync(const UserInfo &userInfo,
                                InodeId inode,
                                bool read,
                                bool written,
                                std::optional<VersionedLength> hint) = 0;
  // 将显式长度和时间策略转换为同步标志，成功后只取回响应中的 inode。
  virtual CoTryTask<Inode> sync(const UserInfo &userInfo,
                                InodeId inode,
                                bool updateLength,
                                const std::optional<UtcTime> atime,
                                const std::optional<UtcTime> mtime,
                                std::optional<VersionedLength> hint,
                                bool timeNeutral = false) = 0;

  // Unified sync API; the bool overloads are adapters. DataOnly confirms the length
  // and may leave the supplied times pending, see SyncRsp::timesCommitted.
  // 返回完整同步响应，数据同步调用方据此决定是否还须补交时间。
  virtual CoTryTask<SyncRsp> sync(const UserInfo &userInfo,
                                  InodeId inode,
                                  // 未知位直接报参数错误，数据同步与保留修改时间均要求同时更新长度。
                                  SyncFlags flags,
                                  std::optional<UtcTime> atime = std::nullopt,
                                  std::optional<UtcTime> mtime = std::nullopt,
                                  // 提示描述特定截断版本下观察到的长度，不能单独替代长度更新标志。
                                  std::optional<VersionedLength> hint = std::nullopt) = 0;

  // 给旧对象增加新名称，末段跟随选项只影响源对象的解析。
  virtual CoTryTask<Inode> hardLink(const UserInfo &userInfo,
                                    InodeId oldParent,
                                    const std::optional<Path> &oldPath,
                                    InodeId newParent,
                                    const Path &newPath,
                                    bool followLastSymlink) = 0;

  // 按目录编号请求尝试加锁、抢占、解锁或清除，结果由服务端返回。
  virtual CoTryTask<void> lockDirectory(const UserInfo &userInfo,
                                        InodeId inode,
                                        LockDirectoryReq::LockAction action) = 0;

  // 请求将文件的动态条带范围扩展到所需宽度，服务端按布局增长规则取整。
  virtual CoTryTask<Inode> extendStripe(const UserInfo &userInfo, InodeId inodeId, uint32_t stripe) = 0;

  // The file length found on storage by this client, a lower bound of the written data. `inode` must be fresh: chains
  // past a stale dynStripe are not queried.
  // 返回各链查得的最大逻辑字节长度，仅客户端启用动态条带时才按传入的 dynStripe 缩小查询范围。
  virtual CoTryTask<uint64_t> queryLength(const UserInfo &userInfo, const Inode &inode) = 0;

  // 将目标布局登记为迁移中的副布局，仍有写会话时服务端拒绝启动。
  virtual CoTryTask<void> startMigration(const UserInfo &userInfo, InodeId inode, Layout layout) = 0;

  // 复制完成后请求交换主副布局，旧主布局留下并标记为过期。
  virtual CoTryTask<void> completeMigration(const UserInfo &userInfo, InodeId inode) = 0;

  // 仅清除已标记过期的副布局记录，迁移中的布局不能在此移除。
  virtual CoTryTask<void> removeSecondLayout(const UserInfo &userInfo, InodeId inode) = 0;

  // 为文件记录物理大小，传空值清除记录，区别于将大小设置为零。
  virtual CoTryTask<void> setPhysicalSize(const UserInfo &userInfo,
                                          InodeId inode,
                                          std::optional<uint64_t> physicalSize) = 0;

  // 通过客户端请求路径探测元数据 RPC，调用方只接收成功或错误状态。
  virtual CoTryTask<Void> testRpc() = 0;

  // 按配置拆批上报访问时间，具体实现记录单批失败后仍继续，返回成功不保证全部写入。
  virtual CoTryTask<Void> batchUpdateAtime(const UserInfo &userInfo, std::vector<InodeId> inodes) = 0;

  // Splits and retries a snapshot of open files; all attempts retain its observation time.
  // 将一次观察到的打开文件列表分批上报，重试沿用原观察时间。
  virtual CoTryTask<void> reportReadSessions(std::vector<InodeId>, UtcTime) {
    // 默认实现不接收固定时间的读会话快照。
    co_return makeError(StatusCode::kNotImplemented);
  }

  // Reobserve each batch before sending it. The sampler keeps only still-open
  // candidates and returns their collection time; retries do not resample.
  // 采样器可原地剔除已关闭的编号，并返回剩余项的实际观察时间。
  using ReadSessionSampler = std::function<UtcTime(std::vector<InodeId> &)>;
  // 每批发送前采样一次，跳过空批，单批 RPC 失败后继续发送，正常遍历完各批才返回首个错误。
  virtual CoTryTask<void> reportReadSessions(std::vector<InodeId>, ReadSessionSampler) {
    // 默认实现不会调用采样器，也不会发送读会话报告。
    co_return makeError(StatusCode::kNotImplemented);
  }

  // True means queued or coalesced by the collector, not persisted by the server.
  // False means disabled or rejected for capacity; callers may retry later.
  // 访问时间已入队或已去重时返回真，收集关闭或分片容量不足时可稍后重试。
  virtual bool reportAtime(InodeId id) = 0;
};
}  // namespace hf3fs::meta::client
