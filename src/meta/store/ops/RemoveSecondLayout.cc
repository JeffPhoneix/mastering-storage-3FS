#include <folly/logging/xlog.h>
#include <memory>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

// CleanupTask 比对新旧布局的块校验和后请求清除旧映射，此操作不向存储端发删块请求。
class RemoveSecondLayoutOp : public Operation<RemoveSecondLayoutRsp> {
 public:
  // 绑定元数据存储和清理请求，旧布局由服务端按文件号查找。
  RemoveSecondLayoutOp(MetaStore &meta, const RemoveSecondLayoutReq &req)
      : Operation<RemoveSecondLayoutRsp>(meta),
        req_(req) {}

  // 在 txn 中核实切换已完成，再一起清空副布局状态和映射。
  CoTryTask<RemoveSecondLayoutRsp> run(IReadWriteTransaction &txn) override {
    // 当前 valid 固定返回成功，请求没有携带旧布局版本供比对。
    CO_RETURN_ON_ERROR(req_.valid());

    // 对 inode 键做非快照读，避免用清理任务此前 stat 的旧副本覆盖并发更新。
    auto inode = (co_await Inode::load(txn, req_.inode)).then(checkMetaFound<Inode>);
    // 文件已消失时返回 kNotFound，其他读取或反序列化错误也终止清理。
    CO_RETURN_ON_ERROR(inode);
    // 即使即将丢弃旧映射，也先检查客户端对主布局和现存副布局的支持。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(*inode));
    // 过渡期结束后用户权限可能已变，按清理时的 ACL 再次检查写权限。
    CO_RETURN_ON_ERROR(inode->acl.checkPermission(req_.user, AccessType::WRITE));

    // 只有文件的副布局字段能记录迁移前的源映射。
    if (!inode->isFile()) {
      // 将类型错误返回给清理方，避免继续访问文件字段。
      co_return makeError(MetaCode::kNotFile, fmt::format("{} is not file", inode->id));
    }

    // 仅 STALE 允许移除，MIGRATING 仍需目标映射，INVALID 则没有待清理的布局。
    if (inode->asFile().secondaryLayoutStatus != SecondaryLayoutStatus::STALE) {
      // 已清理后重复执行也会返回迁移失败，调用方可从错误中看到当前状态。
      co_return makeError(
          MetaCode::kMigrationFailed,
          fmt::format("{} is not migrated, status {}", inode->id, int(inode->asFile().secondaryLayoutStatus)));
    }

    // 恢复启动迁移所要求的空闲状态，后续构造 GcFile 时也将跳过副布局。
    inode->asFile().secondaryLayoutStatus = SecondaryLayoutStatus::INVALID;
    // 直接重置可选值，无需解引用旧映射，保留切换后的主布局和版本。
    inode->asFile().secondaryLayout = std::nullopt;
    // 将两处变更写到同一个 inode 键，失败时交由驱动判断是否重试。
    CO_RETURN_ON_ERROR(co_await inode->store(txn));
    // 提交成功后 CleanupTask 据空响应记录 Cleaned，该结果只确认元数据清理。
    co_return RemoveSecondLayoutRsp();
  }

 private:
  // 清理请求由等待 runOp 返回的服务协程持有，重试期间引用仍有效。
  const RemoveSecondLayoutReq &req_;
};

// MetaOperator 认证清理请求后，通过此入口取得删除旧映射的写操作。
MetaStore::OpPtr<RemoveSecondLayoutRsp> MetaStore::removeSecondLayout(const RemoveSecondLayoutReq &req) {
  // runOp 独占此操作，驱动每次尝试都重新读取要清理的 inode。
  return std::make_unique<RemoveSecondLayoutOp>(*this, req);
}
}  // namespace hf3fs::meta::server