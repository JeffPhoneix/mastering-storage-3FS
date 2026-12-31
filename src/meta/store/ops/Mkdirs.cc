#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <memory>
#include <optional>
#include <sys/stat.h>

#include "common/utils/FaultInjection.h"
#include "common/utils/Result.h"
#include "common/utils/Uuid.h"
#include "fbs/meta/Common.h"
#include "meta/store/DirEntry.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/ops/SetAttr.h"

namespace hf3fs::meta::server {

/** MetaStore::mkdirs */
// 从最长已存在的路径前缀开始，在一次事务内补齐目录并返回末级属性。
class MkdirsOp : public Operation<MkdirsRsp> {
 public:
  // 借用服务和请求，重试时重新解析路径并复用原请求标识。
  MkdirsOp(MetaStore &meta, const MkdirsReq &req)
      : Operation<MkdirsRsp>(meta),
        req_(req) {}

  // 让驱动按建目录的 RPC 名和请求用户记录操作。
  OPERATION_TAGS(req_);

  // 一次尝试共用同一读写事务，任一级失败都不会单独提交前面的新目录。
  CoTryTask<MkdirsRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "MkdirsOp: {}", req_);

    // 先检查路径非空及可选布局是否合法，各缺失分量的名称在循环内检查。
    CHECK_REQUEST(req_);

    // 按用户的搜索权限遍历已有目录，返回第一个缺失分量的父目录和剩余路径。
    auto resolveResult = co_await resolve(txn, req_.user).pathRange(req_.path);
    // 中间符号链接悬空时直接返回 kNotFound，递归选项也不会补建链接目标。
    CO_RETURN_ON_ERROR(resolveResult);
    // 迭代器指向解析结果持有的缺失后缀，从最靠近已有目录的一层开始。
    auto curr = resolveResult->missing.begin();
    const auto end = resolveResult->missing.end();

    // 后缀为空表示末项也已存在，递归模式同样要区分重放与重名。
    if (curr == end) {
      // pathRange 保留末项本身，已有文件或符号链接也会进入这里。
      assert(resolveResult->dirEntry.has_value());
      // 只有末项带有相同的非零创建标识，才把这次请求视为已完成。
      if (resolveResult->dirEntry->uuid != Uuid::zero() && resolveResult->dirEntry->uuid == req_.uuid) {
        // this may happens when FDB returns commit_unknown_result, or we failed to send response to client
        XLOGF(CRITICAL, "Mkdirs already finished, dst {}, req {}, uuid {}", *resolveResult->dirEntry, req_, req_.uuid);
        // 按现有目录项快照读取末级 inode，不再分配编号或链。
        auto inode = co_await resolveResult->dirEntry->snapshotLoadInode(txn);
        // 已有记录与 inode 不一致时不能据创建标识直接报成功。
        CO_RETURN_ON_ERROR(inode);
        // 返回本次快照中的末级属性，不重建首次响应时的权限或布局。
        co_return MkdirsRsp(std::move(*inode));
      }
      // 其他请求已占用末项，即使允许递归创建也返回已存在。
      co_return makeError(MetaCode::kExists);
    }

    // 未启用递归时只能缺少最后一级，缺少中间目录则返回未找到。
    if (std::distance(curr, end) != 1 && !req_.recursive) {
      // some middle path components are missing and not recursive mkdirs
      co_return makeError(MetaCode::kNotFound);
    }

    // 获取第一个缺失分量所依附的已有父目录，后续新建层级无需重新读取它。
    auto parent = co_await resolveResult->getParentInode(txn);
    // 无法取得完整父目录时停止，避免用不完整的布局和锁信息创建。
    CO_RETURN_ON_ERROR(parent);
    // 沿路径搜索成功后，还需单独检查在已有父目录下新增名称的写权限。
    CO_RETURN_ON_ERROR(parent->acl.checkPermission(req_.user, AccessType::WRITE));
    // 若目录锁登记了其他客户端的 UUID 则拒绝创建，本操作不改变锁的归属。
    CO_RETURN_ON_ERROR(parent->asDirectory().checkLock(req_.client));
    // 父目录即使还在库中，链接数归零后也不允许再挂子目录。
    if (!parent->nlink) {
      co_return makeError(MetaCode::kNotFound,
                          fmt::format("{}, Directory {} is removed", req_.path, resolveResult->getParentId()));
    }
    // 已有 Blob 目录不能作为新子目录的容器。
    if (parent->asDirectory().isBlobDir()) {
      co_return makeError(StatusCode::kNotSupported, "blob dir doesn't support subdirectory");
    }
    // 请求创建 Blob 叶子时先核对服务开关，避免先写入中间目录。
    if (req_.blobDir && !config().enable_blob_dir()) {
      co_return makeError(StatusCode::kNotSupported, "blob dir is disabled");
    }

    // 优先把显式布局作为全部新建层级的模板。
    auto layout = req_.layout;
    // 请求未提供模板时才沿用已有父目录的布局。
    if (!layout.has_value()) {
      // user doesn't specific layout, inherit parent directory's layout.
      // 复制父布局，后续对叶子条带策略的调整不会写回父目录。
      layout = parent->asDirectory().layout;
    }

    // 仅拒绝给 Blob 目录显式指定渐进条带，继承来的策略在构造叶子时清除。
    if (req_.blobDir && req_.layout && layout->progressiveStripe()) {
      co_return makeError(StatusCode::kNotSupported, "blob directories cannot explicitly request progressive stripe");
    }
    // Directory templates do not require mapping support, including inherited policies.
    // 第一轮从已有父编号起步，之后逐层换成刚分配的目录编号。
    InodeId parentId = resolveResult->getParentId();
    // NOTE: add parent inode and dirEntry into read conflict set.
    // add parent inode into read conflict set to prevent parent is removed concurrently
    // 补入已有父 inode 的读冲突，提交时检测并发删除或目录锁变更。
    CO_RETURN_ON_ERROR(co_await Inode(parentId).addIntoReadConflict(txn));
    // add directory entry into read conflict set to prevent concurrent create
    // 对已有父目录下第一个缺失名称检测争用，后续名称都位于本次新分配的父编号下。
    CO_RETURN_ON_ERROR(co_await DirEntry(parentId, curr->native()).addIntoReadConflict(txn));
    // 各级新目录的初始时间与已有父目录的更新时间共用一次采样。
    auto ts = now();
    // 间隔折算为正微秒数且父目录 mtime、ctime 中较早者距今已满该间隔时，才写回父目录。
    CO_RETURN_ON_ERROR(co_await SetAttr::touchParent(txn, *parent, ts, config().dir_time_granularity()));

    // 各层共用创建者身份、请求权限位和父目录可继承的文件标志，循环内不再对新建目录逐级鉴权。
    auto acl = Acl(req_.user.uid,
                   req_.user.gid,
                   Permission(req_.perm & ALLPERMS),
                   IFlags(parent->acl.iflags & FS_FL_INHERITABLE));
    // 父目录带有置组标志时，新目录既要继承组也要传递该标志。
    if (parent->acl.perm & S_ISGID) {
      // The set-group-ID bit (S_ISGID) has several special uses.
      // For a directory, it indicates that BSD semantics are to be used for that directory:
      // files created there inherit their group ID from the  directory, not from the effective group ID of the creating
      // process, and directories created there will also get the S_ISGID bit set
      // 用已有父目录的属组替换创建者的主组。
      acl.gid = parent->acl.gid;
      // 保留请求的其他权限位，让以后在新目录下创建的子项继续继承属组。
      acl.perm = Permission(acl.perm | S_ISGID);
    }

    // create all path components
    // 启用故障注入时以待建层数设置当前作用域的因子，退出时由守卫恢复上下文。
    FAULT_INJECTION_SET_FACTOR(std::distance(curr, end));
    // 每轮创建一个缺失分量，写完叶子即返回，中途出错由驱动处理整次尝试。
    while (true) {
      // 逐层排除无文件名、当前目录和上级目录，不能把导航分量写成真实名称。
      if (!curr->has_filename() || curr->filename_is_dot() || curr->filename_is_dot_dot()) {
        co_return makeError(StatusCode::kInvalidArg, "filename is '.' or '..'");
      }

      // 为本层申请独立编号，开启唯一性检查时还会在事务中查重。
      auto inodeId = co_await allocateInodeId(txn);
      // 分配或查重失败时终止整条路径的创建。
      CO_RETURN_ON_ERROR(inodeId);

      // with recursive mkdirs only the leaf becomes a blob dir, intermediates are regular
      // 只有下一步就到末尾的分量才能成为 Blob 目录，所有中间层仍是普通目录。
      auto blobDir = req_.blobDir && std::next(curr) == end;
      // 每轮复制模板，使本层分配链或清除策略时不影响其他层。
      auto dirLayout = *layout;
      // Blob data uses its own mapping. Inherit placement/chunk configuration,
      // but never the parent's progressive policy (including force-disable).
      // 同时清零条带配额和增长因子，去掉继承的渐进条带配置及强制禁用标记。
      if (blobDir) dirLayout.stripeQuotaChunks = dirLayout.stripeGrowthFactor = 0;
      // Blob 叶子尚无链映射时必须在创建阶段确定寻址所用的链。
      if (blobDir && dirLayout.empty()) {
        // blob chunk ids are addressed through the directory layout, so chains must be assigned
        // here and fixed forever (setLayout is rejected on blob dirs)
        // 将分配结果填入本层布局，失败则不生成缺少映射的 Blob 目录。
        CO_RETURN_ON_ERROR(co_await chainAlloc().allocateChainsForLayout(dirLayout));
      } else {
        // 普通目录可只存模板，已有映射则要求每条链都能查到且目标列表非空，不检查副本是否在线。
        CO_RETURN_ON_ERROR(co_await chainAlloc().checkLayoutValid(dirLayout));
      }

      // 把父编号、名称和本层布局写入新目录对象，初始链接数为一。
      Inode inode = Inode::newDirectory(*inodeId, parentId, curr->filename().native(), acl, std::move(dirLayout), ts);
      // 仅给选定的叶子初始化 Blob 专用元数据。
      if (blobDir) {
        // 以存在的空信息标识 Blob 目录，普通目录保留未设置状态。
        inode.asDirectory().blobDir = BlobDirInfo{};
      }
      // 目录项保存子编号和同一份访问控制信息，便于路径遍历检查搜索权限。
      DirEntry entry = DirEntry::newDirectory(parentId, curr->native(), *inodeId, acl);
      // 每一级都记录同一创建标识，完整重试时用末项识别已提交的请求。
      entry.uuid = req_.uuid;

      // create inode and dirEntry
      // 首次缺失之后的分量未经点查，写入时仍逐个检查名称字节数，超过 NAME_MAX 返回 kNameTooLong。
      CO_RETURN_ON_ERROR(co_await entry.store(txn));
      // 在同一事务内写入对应目录实体，避免只提交指向空编号的名称。
      CO_RETURN_ON_ERROR(co_await inode.store(txn));

      // 按层收集建目录事件，记录本层实际采用的链表编号和请求来源。
      addEvent(Event::Type::Mkdir)
          .addField("parent", entry.parent)
          .addField("name", entry.name)
          .addField("inode", inode.id)
          .addField("user", inode.acl.uid)
          .addField("host", req_.client.hostname)
          .addRequestIps(req_)
          .addField("chain_table", inode.asDirectory().layout.tableId);
      // 每层另存一条跟踪记录，Operation::retry 只清普通事件，最终成功时可能一并追加此前尝试的记录。
      addTrace(
          MetaEventTrace{
              .eventType = Event::Type::Mkdir,
              .inodeId = inode.id,
              .parentId = entry.parent,
              .entryName = entry.name,
              .userId = inode.acl.uid,
              .client = req_.client,
              .tableId = inode.asDirectory().layout.tableId,
          },
          req_);

      // 完成本层两项写入后才前进到下一个名称。
      curr++;
      // 让下一层的目录项和反向父指针都引用刚创建的目录。
      parentId = *inodeId;
      // 已消费完所有缺失分量时，当前对象就是调用方需要的叶子。
      if (curr == end) {
        // 只移动末级 inode 到响应，所有层级一起由驱动提交。
        co_return MkdirsRsp(std::move(inode));
      }
    }
  }

 private:
  // 请求的所有权留在服务协程，递归选项和布局在事务重试间保持不变。
  const MkdirsReq &req_;
};

// 向服务层交付独占的建目录操作对象，执行和提交由操作驱动负责。
MetaStore::OpPtr<MkdirsRsp> MetaStore::mkdirs(const MkdirsReq &req) { return std::make_unique<MkdirsOp>(*this, req); }

}  // namespace hf3fs::meta::server
