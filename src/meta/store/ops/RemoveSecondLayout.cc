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

    // 非快照读保护本次读取的 inode，CleanupTask 此前比对两套布局的校验和不在事务内。
    auto inode = (co_await Inode::load(txn, req_.inode)).then(checkMetaFound<Inode>);
    // inode 键缺失返回 kNotFound，读取或解码出错也不会继续清理。
    CO_RETURN_ON_ERROR(inode);
    // 即使即将丢弃旧映射，也先检查客户端对主布局和现存副布局的支持。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(*inode));
    // 过渡时间由 CleanupTask 筛选文件时检查，服务端在此按当前 ACL 复查写权限。
    CO_RETURN_ON_ERROR(inode->acl.checkPermission(req_.user, AccessType::WRITE));

    // 先确认是普通文件，清理时不要求链接数仍大于零。
    if (!inode->isFile()) {
      // 将类型错误返回给清理方，避免继续访问文件字段。
      co_return makeError(MetaCode::kNotFile, fmt::format("{} is not file", inode->id));
    }

    // CleanupTask 要求 STALE 且副布局存在，服务端这里只判断状态，不解引用旧映射。
    if (inode->asFile().secondaryLayoutStatus != SecondaryLayoutStatus::STALE) {
      // 若清理已提交，重试读到 INVALID 会返回 kMigrationFailed，驱动没有保存上次的成功响应。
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
    // 客户端收到成功后，CleanupTask 在汇总批次时另记 Cleaned，物理块是否释放不在响应中。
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