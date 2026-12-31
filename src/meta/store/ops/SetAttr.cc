#include "SetAttr.h"

#include <fcntl.h>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <sys/stat.h>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "meta/components/GcManager.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/PathResolve.h"

namespace hf3fs::meta::server {

// 路径属性修改在单个事务中维护 inode 和目录项中的权限副本，按编号请求通常由批处理接管。
class SetAttrOp : public Operation<SetAttrRsp> {
 public:
  // 借用已由服务层认证并补齐转让信息的请求。
  SetAttrOp(MetaStore &meta, const SetAttrReq &req_)
      : Operation<SetAttrRsp>(meta),
        req_(req_) {}

  // 以属性修改的 RPC 名称和请求用户标记操作。
  OPERATION_TAGS(req_);

  // 每次事务重试都重新读取目标，再按该快照的所有者和权限判断能否修改。
  CoTryTask<SetAttrRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "SetAttrOp: {}", req_);

    // 本地持有可修改的 inode，成功后移入响应。
    Inode inode;
    // 路径解析得到的目录项可用于同步目录权限，按编号读取时可能缺失。
    std::optional<DirEntry> entry;
    // 有路径时先保留末项目录项，避免修改目录权限时重复查找。
    if (req_.path.path.has_value()) {
      // 默认跟随末尾链接，显式设置不跟随标志时由 AtFlags 优先保留链接本身。
      auto dirEntryResult = co_await resolve(txn, req_.user)
                                .dirEntry(req_.path, req_.flags | AT_SYMLINK_FOLLOW /* folly symlink by default*/);
      // 路径或目录访问检查失败时不修改目标。
      CO_RETURN_ON_ERROR(dirEntryResult);
      // 将解析出的目录项移出临时结果，供后续跨协程等待使用。
      entry = std::move(*dirEntryResult);
      // 从事务快照加载目标，确定要写回时再补充读冲突。
      auto inodeResult = co_await entry->snapshotLoadInode(txn);
      // 目标读取错误不能当作空对象继续应用属性。
      CO_RETURN_ON_ERROR(inodeResult);
      // 接管目标副本，之后的校验和更新使用同一个对象。
      inode = std::move(*inodeResult);
    } else {
      // 无路径时直接按编号解析，并要求目标仍有链接。
      auto statResult =
          co_await resolve(txn, req_.user).inode(req_.path, req_.flags | AT_SYMLINK_FOLLOW, true /* checkRefCnt */);
      // 已脱链或不存在时终止属性修改。
      CO_RETURN_ON_ERROR(statResult);
      // 与路径分支汇合，后续不依赖临时查询结果的生命周期。
      inode = std::move(*statResult);
    }

    // 合并各字段是否需要写回的判断，避免无变化时重复写 inode。
    auto dirty = false;
    // 保留旧权限，以判断目录项内冗余的 ACL 是否也需更新。
    auto oldAcl = inode.acl;

    // 在改动任何字段前统一检查请求、目标特性、权限和垃圾回收系统目录限制。
    CO_RETURN_ON_ERROR(SetAttr::check(inode, req_, config(), gcManager().isProtectedDirectory(inode.id)));
    // 用配置的时间精度、条带增长率、时钟超前上限和组信息可信度计算新属性。
    dirty |= SetAttr::apply(inode,
                            req_,
                            config().time_granularity(),
                            config().dynamic_stripe_growth(),
                            config().client_time_max_ahead(),
                            config().userGroupsTrusted());

    // 非根目录的权限改变后必须同步其目录项，路径遍历会使用其中的权限副本。
    if (inode.isDirectory() && inode.acl != oldAcl && inode.id != InodeId::root()) {
      // 权限已改却未标记写回会使目录项与 inode 不一致。
      XLOGF_IF(FATAL, !dirty, "acl changed but dirty not set, {} != {}", inode.acl, oldAcl);

      // 按编号读取或遇到点目录时，没有可直接写回的真实名称。
      if (!entry.has_value() || entry->name == "." || entry->name == "..") {
        // 有名称时按父目录和名称反查，旧记录缺名时分页扫描父目录并匹配编号。
        auto result = co_await inode.snapshotLoadDirEntry(txn);
        // 反查失败则中止事务，避免只更新一份权限。
        CO_RETURN_ON_ERROR(result);
        // 用真实目录项替换缺失或指向点目录的临时项。
        entry = std::move(*result);
        // 旧目录记录缺名时，利用反查结果补齐。
        if (inode.asDirectory().name.empty()) {
          // 将查到的实际名称保存在目录属性中。
          inode.asDirectory().name = entry->name;
          // 确保补全的名称随 inode 一起写回。
          dirty = true;
        }
      }
      // 核对反查名称和目录自身名称，避免忽略两者不一致的异常。
      XLOGF_IF(DFATAL, entry->name != inode.asDirectory().name, "{} != {}", entry->name, inode.asDirectory().name);
      // 将最终 ACL 复制到目录项，供后续路径权限检查使用。
      entry->dirAcl = inode.acl;
      // 把目录项键加入读冲突集，以检测并发改名或替换。
      CO_RETURN_ON_ERROR(co_await entry->addIntoReadConflict(txn));
      // 将更新暂存到同一事务，后续 inode 写入失败时不能单独提交。
      CO_RETURN_ON_ERROR(co_await entry->store(txn));
    }

    // 没有属性变化且不要求刷新时间时跳过写回。
    if (dirty) {
      // NOTE: add inode into read conlict set
      // 让并发修改同一 inode 的事务与本次快照更新发生冲突。
      CO_RETURN_ON_ERROR(co_await inode.addIntoReadConflict(txn));
      // 暂存目标的完整新值，外层驱动负责提交及可重试错误的重跑。
      CO_RETURN_ON_ERROR(co_await inode.store(txn));
    }

    // 响应携带本轮计算的属性，提交结果由操作驱动统一收尾。
    co_return SetAttrRsp(std::move(inode));
  }

  // 驱动确定最终结果后再做本地权限缓存失效和事件处理。
  void finish(const Result<SetAttrRsp> &result) override {
    // 基类此时只输出此前已排队的事件和追踪。
    Operation<SetAttrRsp>::finish(result);
    // 操作失败时保留现有缓存，不生成成功修改的事件。
    if (!result.hasError()) {
      // 只要请求涉及权限字段就按目标编号失效，即使最终字段值相同。
      if (req_.uid || req_.gid || req_.perm || req_.iflags) aclCache().invalid(result->stat.id);
      // 此调用在基类输出之后才追加权限事件，当前函数没有再次输出队列。
      SetAttr::addEvent(*this, req_, result->stat);
    }
  }

 private:
  // 请求由调用方持有，完成阶段仍需读取用户和指定过的字段。
  const SetAttrReq &req_;
};

// 为单次属性修改创建操作实例，交由事务驱动持有。
MetaStore::OpPtr<SetAttrRsp> MetaStore::setAttr(const SetAttrReq &req_) {
  return std::make_unique<SetAttrOp>(*this, req_);
}

}  // namespace hf3fs::meta::server