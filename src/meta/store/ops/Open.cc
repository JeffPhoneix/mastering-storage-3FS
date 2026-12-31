#include <cassert>
#include <fcntl.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <utility>

#include "common/kv/ITransaction.h"
#include "common/utils/Result.h"
#include "fbs/meta/Common.h"
#include "meta/components/SessionManager.h"
#include "meta/store/DirEntry.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/PathResolve.h"
#include "meta/store/Utils.h"
#include "meta/store/ops/CreateReplay.h"
#include "meta/store/ops/SetAttr.h"

// 进入写分支前复查操作分类，若驱动选了只读路径则报内部错误，否则取得当前事务的读写引用。
#define BEGIN_WRITE()                                                                              \
  if (this->isReadOnly()) {                                                                        \
    auto msg = fmt::format("Op {}{} shouldn't be readonly!", MetaSerde<>::getRpcName(req_), req_); \
    XLOG(DFATAL, msg);                                                                             \
    co_return makeError(MetaCode::kFoundBug, std::move(msg));                                      \
  }                                                                                                \
  auto &rwTxn = dynamic_cast<IReadWriteTransaction &>(txn);

namespace hf3fs::meta::server {
// 统计写打开走到会话登记或无会话检查之后的次数，事务重试可能再次计数。
monitor::CountRecorder openWrite("meta_server.open_write");

/** MetaStore::open */
// 普通打开与多段路径创建共用已有目标的处理流程，真正的新建由父目录批处理完成。
template <typename Req, typename Rsp>
class OpenOp : public Operation<Rsp> {
 public:
  // 借用调用方持有的请求，使创建探测能把解析出的父目录传回调度层。
  OpenOp(MetaStore &meta, Req &req)
      : Operation<Rsp>(meta),
        req_(req) {}

  // 按实际请求类型和用户编号区分打开与创建的操作指标。
  OPERATION_TAGS(req_);

  // 驱动只对无需会话、截断或创建的纯读打开跳过提交阶段。
  bool isReadOnly() final {
    return !req_.session.has_value() && req_.flags.accessType() == AccessType::READ && !req_.flags.contains(O_TRUNC) &&
           !req_.flags.contains(O_CREAT);
  }

  // 每次事务尝试重新定位目标，返回的响应仍须交由外层驱动处理提交结果。
  CoTryTask<Rsp> run(IReadWriteTransaction &txn) final {
    XLOGF(DBG, "OpenOp: {}", req_);

    // 在解引用路径或使用打开标志前拒绝无效请求。
    CHECK_REQUEST(req_);
    // 上一次尝试的写入可能未提交，本轮能否标注读版本须重新判断。
    inodeWritten_ = false;

    // 未给路径时，PathAt 的父编号字段直接表示目标 inode。
    if (!req_.path.path.has_value()) {
      // open by inodeId
      // 按编号直接读快照，不遍历目录或展开链接，链接数为零时返回 kNotFound。
      auto inode =
          co_await this->resolve(txn, req_.user)
              .inode(req_.path, AtFlags(AT_SYMLINK_FOLLOW) /* open/create follow symlink*/, true /* checkRefCnt */);
      // 找不到目标或读取失败时不再登记写会话。
      CO_RETURN_ON_ERROR(inode);
      // 没有目录项可供核对父目录或创建标识，只对目标执行已有对象检查。
      auto rsp = co_await openExists(txn, std::nullopt, std::move(*inode), this->config().check_file_hole());
      // 打开失败时保留原错误，不生成缓存标签。
      CO_RETURN_ON_ERROR(rsp);
      // 按编号打开只能给 inode 标版本，不能证明任何名称仍指向它。
      co_await label(txn, *rsp, false);
      co_return rsp;
    } else {
      // Open by path; truncation is performed by the client on the existing inode.
      // 解析各级目录并跟随末尾符号链接，末项缺失与解析途中出错分开返回。
      auto resolveResult = co_await this->resolve(txn, req_.user).path(req_.path, AtFlags(AT_SYMLINK_FOLLOW));
      // 中间路径不可达时保留原请求，调用方不能据此进入单名创建。
      CO_RETURN_ON_ERROR(resolveResult);
      // 目录项由解析结果持有，后续连同目标 inode 一起移交打开逻辑。
      auto &entry = resolveResult->dirEntry;
      // 只有成功解析到父目录却缺少末项时，才有可供创建使用的位置。
      if (!entry.has_value()) {
        // 普通打开只报告缺失，创建探测还需改写调用方持有的请求。
        if constexpr (std::is_same_v<Req, CreateReq>) {
          // 保留原路径的文件名并填入父编号，供 MetaOperator 按父目录分发批量创建。
          req_.path = PathAt(resolveResult->getParentId(), req_.path.path->filename());
        }
        // MetaOperator::create 仅在路径已缩为单名且重新校验通过时继续分发，单凭 kNotFound 不会创建。
        co_return makeError(MetaCode::kNotFound);
      }
      // 末尾链接已被跟随，后面的类型分派不接受符号链接。
      assert(!entry->isSymlink());
      // 从同一事务快照加载目录项指向的对象，若稍后写回再补读冲突。
      auto inode = co_await entry->snapshotLoadInode(txn);
      // 目标加载失败时路径未改写，创建探测也会把错误直接交回调用方。
      CO_RETURN_ON_ERROR(inode);
      // Only the request's own entry labels it; a followed symlink led elsewhere.
      // 只有父编号和完整输入名都吻合，才能给请求所指的目录项复用读版本。
      const bool ownEntry = entry->parent == req_.path.parent && entry->name == req_.path.path->native();
      // 将目录项与目标一并交给类型分派，以便检查父目录和识别创建重放。
      auto rsp = co_await openExists(txn, std::move(*entry), std::move(*inode), this->config().check_file_hole());
      // 权限或会话处理失败时不向客户端发布该副本。
      CO_RETURN_ON_ERROR(rsp);
      // 根据原名匹配结果决定是否同时返回目录项标签。
      co_await label(txn, *rsp, ownEntry);
      co_return rsp;
    }
  }

  // Conditional-stat labels of an inode (and its entry) this attempt read but
  // did not write: the value at the attempt's read version. A written inode is
  // left unlabeled; its commit version is known only after the reply is built.
  // 为条件查询标记本轮只读到的对象，取不到可靠版本时仍可正常打开。
  CoTask<void> label(IReadWriteTransaction &txn, Rsp &rsp, bool ownEntry) {
    // Only fetch the version here when the reply can carry a cache label.
    // 写过的对象尚无提交版本，读缓存不可用时也无需额外取版本。
    if (inodeWritten_ || !this->meta_.readCache()) co_return;
    // 使用读取目标的事务版本，不能用稍后取得的其他快照替代。
    auto version = co_await txn.getReadVersion();  // already known after the reads
    // 取版本失败或值非正只放弃标签，不撤销打开结果。
    if (!version || *version <= 0) co_return;
    // 缓存跳过校验或链接数为零时，labelOf 返回零以禁止条件复用。
    rsp.version = this->meta_.labelOf(rsp.stat, *version);
    // 名称绑定也经过本轮核实时，目录项与目标共享同一快照标签。
    if (ownEntry) rsp.entryVersion = rsp.version;
  }

  // 按值接管已解析的对象，先排除重放和权限问题，再按类型构造响应。
  CoTryTask<Rsp> openExists(IReadWriteTransaction &txn, std::optional<DirEntry> entry, Inode inode, bool checkHole) {
    XLOGF(DBG, "inode {}", inode);
    // 路径打开时核对目录项与加载对象的编号，按编号打开允许目录项为空。
    assert(!entry.has_value() || inode.id == entry->id);
    // 普通打开即使复用同一写会话，也要重新执行本次打开检查。
    bool replay = false;
    // 仅创建请求携带用于识别同一逻辑创建的 UUID。
    if constexpr (std::is_same_v<Req, CreateReq>) {
      // A detached parent hides its children before target-specific errors,
      // including O_EXCL, just as the parent-inode batch path does.
      // 在返回目标已存在之前检查父目录，避免暴露已移除目录下的子项。
      if (needsParentCheck(entry)) CO_RETURN_ON_ERROR(co_await checkParent(txn, *entry));
      // 仅普通文件目录项的非零 UUID 与请求相等时认作重放。
      replay = entry && isCreateReplay(*entry, req_);
    }
    // 先核对客户端能否处理目标特性，重放也不能跳过兼容性检查。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(inode));
    // 排他创建碰到其他请求创建的对象时报已存在，同一创建重试可以继续。
    if (req_.flags.contains(O_EXCL) && !replay) {
      co_return makeError(MetaCode::kExists);
    }

    // 目录仅做访问检查，普通文件还涉及写会话和截断协商。
    switch (inode.getType()) {
      case InodeType::Directory:
        // 目录打开无需在事务中登记文件会话。
        co_return openExistsDirectory(inode);
      case InodeType::File:
        // 将空洞检查开关和重放结论传入文件分支，避免重放重复截断。
        co_return co_await openExistsFile(txn, entry, inode, checkHole, replay);
      case InodeType::Special:
        // the kernel serves FIFOs and sockets itself, nothing to open on 3FS
        // 特殊文件由内核服务，元数据端拒绝按普通文件打开。
        co_return makeError(MetaCode::kNotFile, fmt::format("inode {} is a special file", inode.id));
      default:
        // 未消解的链接或未知类型违反前面路径解析的约定。
        XLOGF(FATAL, "inode {} invalide type {}", inode, (int)inode.getType());
    }
  }

  // 目录只接受普通只读打开，响应不会要求客户端截断。
  Result<Rsp> openExistsDirectory(Inode &inode) {
    XLOGF_IF(FATAL, !inode.isDirectory(), "Inode {} is not directory", inode);
    // 即使访问模式为读，带截断标志或来自创建接口也返回目录类型错误。
    if (req_.flags.accessType() != AccessType::READ || req_.flags.contains(O_TRUNC) || std::is_same_v<Req, CreateReq>) {
      return makeError(MetaCode::kIsDirectory);
    }
    // 类型符合后仍须通过目录自身的读权限检查。
    RETURN_ON_ERROR(inode.acl.checkPermission(req_.user, req_.flags.accessType()));
    // 移交目录属性，第二个参数表示无需截断。
    return Rsp(std::move(inode), false);
  }

  // 仅有非根父目录的路径请求才可能需要额外确认父目录仍存在。
  bool needsParentCheck(const std::optional<DirEntry> &entry) const {
    // 创建、写访问和截断都需检查，普通只读访问保留原有可见性。
    return entry && entry->parent != InodeId::root() &&
           (std::is_same_v<Req, CreateReq> || req_.flags.accessType() != AccessType::READ ||
            req_.flags.contains(O_TRUNC));
  }

  // 以事务快照检查父目录是否脱链，不在此处对父目录加写锁。
  CoTryTask<void> checkParent(IReadOnlyTransaction &txn, const DirEntry &entry) {
    // 读取目录项记录的实际父编号，不能用多段路径的起点代替。
    auto parent = co_await Inode::snapshotLoad(txn, entry.parent);
    // 读取错误交给事务驱动判断是否重试。
    CO_RETURN_ON_ERROR(parent);
    // 父记录消失或链接数已清零时，即使子项尚存也按路径不存在返回。
    if (!parent->has_value() || !(*parent)->nlink) {
      co_return makeError(MetaCode::kNotFound, fmt::format("{}, parent directory {} is removed", entry, entry.parent));
    }
    co_return Void{};
  }

  // 在已有文件上检查访问限制，合并权限位、写凭证及条带状态的变化。
  CoTryTask<Rsp> openExistsFile(IReadWriteTransaction &txn,
                                std::optional<DirEntry> &entry,
                                Inode &inode,
                                bool checkHole,
                                bool replay) {
    XLOGF_IF(FATAL, !inode.isFile(), "Inode {} is not file", inode);

    // 这里只跟踪 inode 是否需写回，会话键可以单独发生写入。
    bool dirty = false;

    // check permission
    // 调用者要求目录时，普通文件必须返回非目录错误。
    if (req_.flags.contains(O_DIRECTORY)) {
      co_return makeError(MetaCode::kNotDirectory);
    }
    // 不可变文件拒绝写访问，创建重放也须遵守此限制。
    if (req_.flags.accessType() != AccessType::READ && (inode.acl.iflags & FS_IMMUTABLE_FL)) {
      co_return makeError(MetaCode::kNoPermission, fmt::format("FS_IMMUTABLE_FL set on inode {}", inode.id));
    }
    // 副布局迁移期间禁止写打开，避免迁移中的数据继续被修改。
    if (req_.flags.accessType() != AccessType::READ &&
        inode.asFile().secondaryLayoutStatus == SecondaryLayoutStatus::MIGRATING) {
      co_return makeError(MetaCode::kNoPermission, fmt::format("{} is migrating", inode.id));
    }
    // 同一创建的重试沿用创建时的访问资格，避免被新文件的限制性模式拒绝。
    if (!replay) {
      // 非重放按本次打开的实际读写模式检查文件权限。
      CO_RETURN_ON_ERROR(inode.acl.checkPermission(req_.user, req_.flags.accessType()));
    }

    // Create checked its parent before inspecting the target. Ordinary opens
    // retain their existing checks and read-only detached-directory semantics.
    // 创建已先检查父目录，普通打开则在文件权限检查之后判断。
    if constexpr (!std::is_same_v<Req, CreateReq>) {
      // 按编号打开没有父目录项，路径写打开或截断才可能在此失败。
      if (needsParentCheck(entry)) CO_RETURN_ON_ERROR(co_await checkParent(txn, *entry));
    }

    // check hole
    // 只读与否由访问模式决定，截断标志另行处理。
    auto rdonly = req_.flags.accessType() == AccessType::READ;
    // 启用检查时只读打开依据 inode 的空洞标志拒绝访问，这里不扫描数据块。
    if (rdonly && inode.asFile().hasHole() && checkHole) {
      XLOGF(WARN, "Inode {} contains hole, don't allow O_RDONLY", inode.id);
      // 客户端将 kFileHasHole 归为不可重试错误，不会反复发起同一只读打开。
      co_return makeError(MetaCode::kFileHasHole);
    }

    // 只有创建探测能恢复先前已提交但响应丢失的创建。
    if constexpr (std::is_same_v<Req, CreateReq>) {
      // 命中重放时不重复登记会话，也不再执行普通写打开的副作用。
      if (replay) {
        // 写重放仅在原会话仍是唯一写者时保留现有凭证，无会话写重放会撤销凭证。
        auto changed = co_await prepareCreateReplay(txn, inode, req_);
        // 读冲突登记或会话查询失败才走错误出口，查到零个或多个写者会撤销现有凭证。
        CO_RETURN_ON_ERROR(changed);
        // 仅当重放实际撤销凭证时才需要保存 inode。
        if (*changed) {
          // 禁止把撤销后的状态标成旧快照中的值。
          inodeWritten_ = true;
          // prepareCreateReplay 已为 inode 登记读冲突，撤销结果随本轮事务提交。
          CO_RETURN_ON_ERROR(co_await inode.store(txn));
        }
        // 即使原请求带截断标志，恢复创建结果也不再要求客户端清空文件。
        co_return Rsp(std::move(inode), false /* needTruncate */);
      }
    }

    // handle otrunc
    // 记录客户端后续是否需要截断，此处不修改长度或删除数据块。
    bool otrunc = req_.flags.contains(O_TRUNC);
    XLOGF(DBG, "inode {}, otrunc {}", inode, otrunc);
    // 数据写绕过元数据服务，非特权写打开在此清除 S_ISUID 和带组执行权限的 S_ISGID。
    if (!rdonly) dirty |= SetAttr::killPrivileges(inode, req_.user, this->now());

    // 只读打开不登记写者，也不改变动态条带状态。
    if (!rdonly) {
      // 有会话时将写者登记与可能的凭证更新放在同一事务中。
      if (req_.session.has_value()) {
        // 确认操作未被归为只读，实际提交要等本轮打开成功。
        BEGIN_WRITE();
        // 登记成功时会话键已暂存，返回 false 只表示 inode 上的凭证未变。
        auto session = co_await createSession(rwTxn, inode, req_.flags);
        // 会话写入失败时停止构造成功响应。
        CO_RETURN_ON_ERROR(session);
        // 合并凭证变化，保留此前权限位被清除的写回需求。
        dirty |= *session;
      } else {
        // Revoke the credential visible in this snapshot. The read conflict protects transactions
        // that write. An otherwise read-only open can be ordered before a concurrent grant.
        // 配置禁止无会话写时返回不支持，不继续撤销其他写者的凭证。
        CO_RETURN_ON_ERROR(checkSessionlessWrite(this->config()));
        // 补上 inode 读冲突以检测并发授权，若整笔事务无写入则本次打开可排在授权之前。
        CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
        // 清空独占凭证，只有原来存在凭证时才因此要求写回。
        dirty |= std::exchange(inode.asFile().exclusiveWriteToken, std::nullopt).has_value();
        // 无会话写也计入写打开次数。
        openWrite.addSample(1);
        // 在条带兼容处理前保留本次打开时的文件状态供审计。
        addOpenWriteEvent(inode, req_.flags);
      }

      // 客户端不支持动态条带且当前宽度尚未达到布局上限时，切回完整布局。
      if (!req_.dynStripe && inode.asFile().dynStripe && inode.asFile().dynStripe < inode.asFile().layout.stripeSize) {
        // 零表示停用动态宽度，后续使用布局的条带宽度。
        inode.asFile().dynStripe = 0;
        // 即使权限和凭证均未变化也要持久化这次切换。
        dirty = true;
      }
    }

    // 仅会话键变化时无需重写整个 inode。
    if (dirty) {
      // 在写回前确认本次操作会经过提交路径。
      BEGIN_WRITE();
      // 响应包含本轮修改后的值，不能再使用事务读版本作标签。
      inodeWritten_ = true;
      // 防止用旧快照覆盖并发事务对同一 inode 的修改。
      CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(rwTxn));
      // 将合并后的属性写入事务，最终提交和冲突重试由驱动负责。
      CO_RETURN_ON_ERROR(co_await inode.store(rwTxn));
    }

    XLOGF(DBG, "inode {}, otrunc {}", inode, otrunc);

    // 仅截断时把 inode 上的可选凭证另填入响应，供客户端清零后随同步请求回传。
    auto token = otrunc ? inode.asFile().exclusiveWriteToken : std::nullopt;
    // openCreate 可直接执行截断，也可将 needTruncate 和凭证交给 openV2 的调用方。
    co_return Rsp(std::move(inode), otrunc, token);
  }

  // 登记写会话并返回凭证变化标志，调用方负责保存变更后的 inode。
  CoTryTask<bool> createSession(IReadWriteTransaction &txn, Inode &inode, OpenFlags oflags) {
    // 非普通文件到达这里违反分派约定，保留非文件错误出口。
    if (!inode.isFile()) {
      assert(false);
      co_return makeError(MetaCode::kNotFile);
    }
    // 缺少会话时不写会话键，也不报告凭证变化。
    if (!req_.session.has_value()) {
      co_return false;
    }

    // 用文件编号和请求携带的会话信息构造登记记录。
    auto session = FileSession::create(inode.id, req_.session.value());
    // Only an O_TRUNC open is granted the writer credential for now.
    // 只有启用完成提示的截断打开才尝试申请独占凭证。
    const bool grant = oflags.contains(O_TRUNC) && this->config().otrunc_completion_hint();
    // 申请凭证时用非快照读查首条写会话，连同一会话的重开也会使凭证失效。
    auto updated = co_await session.storeForOpen(txn, inode, grant);
    // 登记失败时不计写打开次数，也不追加审计事件。
    CO_RETURN_ON_ERROR(updated);
    // 此计数发生在外层提交之前，不能据此判断事务已提交。
    openWrite.addSample(1);
    // 将写打开事件挂到当前操作，交由完成阶段处理。
    addOpenWriteEvent(inode, oflags);
    // 返回凭证是否变化，让上层与其他属性修改一起写回。
    co_return *updated;
  }

  // 保存写打开时的审计字段与结构化追踪，区分文件所有者和实际操作者。
  void addOpenWriteEvent(const Inode &inode, OpenFlags oflags) {
    // 事件包含客户端来源、打开时的长度、截断版本、条带宽度和截断意图。
    this->addEvent(Event::Type::OpenWrite)
        .addField("inode", inode.id)
        .addField("owner", inode.acl.uid)
        .addField("user", req_.user.uid)
        .addField("host", req_.client.hostname)
        .addRequestIps(req_)
        .addField("length", inode.asFile().length)
        .addField("truncateVer", inode.asFile().truncateVer)
        .addField("dynStripe", inode.asFile().dynStripe)
        .addField("otrunc", oflags.contains(O_TRUNC));
    // 追踪保留完整打开标志，基类重试时只清事件队列，成功时会输出累积的追踪。
    this->addTrace(
        MetaEventTrace{
            .eventType = Event::Type::OpenWrite,
            .inodeId = inode.id,
            .ownerId = inode.acl.uid,
            .userId = req_.user.uid,
            .client = req_.client,
            .length = inode.asFile().length,
            .truncateVer = inode.asFile().truncateVer,
            .dynStripe = inode.asFile().dynStripe,
            .oflags = oflags,
        },
        req_);
  }

 private:
  // 请求由调度协程持有，创建探测需要通过该引用修改路径。
  Req &req_;
  // 每轮尝试独立记录是否改写 inode，单独写会话键不置位。
  bool inodeWritten_ = false;  // in this attempt
};

// 为普通打开创建独占持有的操作对象，交给事务驱动运行。
MetaStore::OpPtr<OpenRsp> MetaStore::open(OpenReq &req) {
  return std::make_unique<OpenOp<OpenReq, OpenRsp>>(*this, req);
}

// 多段路径创建先探测已有对象，缺末项时由调用方改走批量创建。
MetaStore::OpPtr<CreateRsp> MetaStore::tryOpen(CreateReq &req) {
  return std::make_unique<OpenOp<CreateReq, CreateRsp>>(*this, req);
}

}  // namespace hf3fs::meta::server
