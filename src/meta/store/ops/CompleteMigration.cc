#include <algorithm>
#include <folly/Math.h>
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

// CopyTask 核对目标块数量和两端校验和后请求切换布局，此操作只更新元数据。
class CompleteMigrationOp : public Operation<CompleteMigrationRsp> {
 public:
  // 用 meta 初始化写操作，完成请求只指定文件号，待提升的布局从该文件读取。
  CompleteMigrationOp(MetaStore &meta, const CompleteMigrationReq &req)
      : Operation<CompleteMigrationRsp>(meta),
        req_(req) {}

  // 通过 txn 将复制目标提升为主布局，并把源布局保留到清理阶段。
  CoTryTask<CompleteMigrationRsp> run(IReadWriteTransaction &txn) override {
    // 当前 valid 固定返回成功，请求中没有供服务端复核的复制结果或校验和。
    CO_RETURN_ON_ERROR(req_.valid());

    // 非快照读取待切换的 inode，使并发写入能与本次交换产生事务冲突。
    auto inode = (co_await Inode::load(txn, req_.inode)).then(checkMetaFound<Inode>);
    // 缺键返回 kNotFound，读取或解码失败则沿用底层错误。
    CO_RETURN_ON_ERROR(inode);
    // 请求方必须支持现有主副布局的特性，才能将两套映射互换。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(*inode));
    // 重新按当前 ACL 检查用户写权限，启动时的授权不会沿用到切换事务。
    CO_RETURN_ON_ERROR(inode->acl.checkPermission(req_.user, AccessType::WRITE));

    // 文件以外的 inode 没有可交换的两套数据布局。
    if (!inode->isFile()) {
      // 类型不符时先返回 kNotFile，避免按文件解释其他类型的数据。
      co_return makeError(MetaCode::kNotFile, fmt::format("{} is not file", inode->id));
    }

    // 只有 MIGRATING 表示副布局是复制目标，切换后重放请求会看到 STALE。
    if (inode->asFile().secondaryLayoutStatus != SecondaryLayoutStatus::MIGRATING) {
      // 返回迁移失败及实际状态，防止再次交换把旧源恢复为主布局。
      co_return makeError(
          MetaCode::kMigrationFailed,
          fmt::format("{} is not migrating, status {}", inode->id, int(inode->asFile().secondaryLayoutStatus)));
    }

    // 启动操作应同时写入状态和目标映射，只有状态时无法取出新主布局。
    if (!inode->asFile().secondaryLayout.has_value()) {
      XLOGF(DFATAL, "{} is migrating, but no secondary layout found", *inode);
      // 将元数据内部矛盾与普通的迁移阶段不匹配区分开。
      co_return makeError(MetaCode::kFoundBug,
                          fmt::format("{} is migrating, but no secondary layout found", inode->id));
    }
    // 零值表示未启用动态条带，切换时只调整已启用文件的查询范围。
    if (inode->asFile().dynStripe) {
      // Migration writes the secondary layout without a separate authorization watermark.
      // Keep the full range queryable, including sparse data and the stale old layout.
      // 在交换前取目标的完整条带宽度，避免新主布局沿用源文件较小的查询上限。
      inode->asFile().dynStripe = inode->asFile().secondaryLayout->stripeSize;
    }

    // 提交后副布局进入待清理状态，打开路径也不再因 MIGRATING 拒绝写打开。
    inode->asFile().secondaryLayoutStatus = SecondaryLayoutStatus::STALE;
    // 连同版本和链映射一起交换，默认寻址转向目标，CleanupTask 仍可按副布局找到源块。
    std::swap(inode->asFile().secondaryLayout.value(), inode->asFile().layout);
    // 一次写回条带范围、状态和两套布局，校验或写入失败时不返回切换成功。
    CO_RETURN_ON_ERROR(co_await inode->store(txn));
    // 驱动提交后客户端才收到成功，CopyTask 据此将文件记为已复制。
    co_return CompleteMigrationRsp();
  }

 private:
  // 借用 MetaOperator 协程中的完成请求，事务重试仍按同一文件号重新检查状态。
  const CompleteMigrationReq &req_;
};

// 认证后的 completeMigration 由 runOp 通过此工厂创建布局切换操作。
MetaStore::OpPtr<CompleteMigrationRsp> MetaStore::completeMigration(const CompleteMigrationReq &req) {
  // 返回独占操作对象，供驱动在提交或重试结束前调用。
  return std::make_unique<CompleteMigrationOp>(*this, req);
}
}  // namespace hf3fs::meta::server