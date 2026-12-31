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

// 为 CopyTask 登记复制目标，复制期间仍由原主布局定位源块。
class StartMigrationOp : public Operation<StartMigrationRsp> {
 public:
  // 通过 meta 取得链分配器，保留请求中的用户、文件号和目标布局供每次尝试使用。
  StartMigrationOp(MetaStore &meta, const StartMigrationReq &req)
      : Operation<StartMigrationRsp>(meta),
        req_(req) {}

  // 在同一读写事务内检查迁移条件并写入副布局，冲突重试时重新读取文件和会话。
  CoTryTask<StartMigrationRsp> run(IReadWriteTransaction &txn) override {
    // 当前协议的 valid 固定返回成功，目标布局仍需单独检查。
    CO_RETURN_ON_ERROR(req_.valid());
    // 请求启用渐进式条带时，客户端必须声明能按该策略定位目标块。
    CO_RETURN_ON_ERROR(req_.checkLayoutFeatures(req_.layout));

    // 按请求的 inode 号做非快照读，让并发修改参与事务冲突检测，缺键转为 kNotFound。
    auto inode = (co_await Inode::load(txn, req_.inode)).then(checkMetaFound<Inode>);
    // 读取、反序列化或查找失败时无法判断当前布局，直接传回错误。
    CO_RETURN_ON_ERROR(inode);
    // 复制还要读取源布局，并可能遇到上次迁移留下的副布局，二者都要检查客户端能力。
    CO_RETURN_ON_ERROR(req_.checkInodeFeatures(*inode));
    // 登记副布局会修改文件元数据，按请求用户检查该 inode 的写权限。
    CO_RETURN_ON_ERROR(inode->acl.checkPermission(req_.user, AccessType::WRITE));

    // 最后一个硬链接消失后，存储中仍可能保留待回收的 inode。
    if (inode->nlink == 0) {
      // 对迁移发起方视为文件已消失，避免再给它分配目标链。
      co_return makeError(MetaCode::kNotFound, fmt::format("{} not found", inode->id));
    }

    // 只有普通文件提供下方要修改的主副数据布局。
    if (!inode->isFile()) {
      // 在访问文件专属字段前向调用方报告类型不符。
      co_return makeError(MetaCode::kNotFile, fmt::format("{} is not file", inode->id));
    }

    // 即使具备写权限，采用延迟 EOF 的文件也不支持这条迁移路径。
    if (inode->hasLazyEof()) {
      // 明确返回能力限制，保留原文件的长度语义和布局。
      co_return makeError(StatusCode::kNotSupported, "layout migration is not supported for lazy EOF files");
    }

    // MIGRATING 的副布局是复制目标，STALE 的副布局是待清理的源，两者都不能覆盖。
    if (inode->asFile().secondaryLayoutStatus != SecondaryLayoutStatus::INVALID) {
      // 将当前状态带回错误，CopyTask 即使启动失败也会重新 stat 判断能否续拷或跳过。
      co_return makeError(
          MetaCode::kMigrationFailed,
          fmt::format("{} is migrating, status {}", inode->id, int(inode->asFile().secondaryLayoutStatus)));
    }

    // 按 inode 查询写会话，查空时登记该前缀的读冲突范围，以捕获先提交的并发会话创建。
    auto exists = co_await FileSession::checkExists(txn, inode->id);
    // 查询或登记冲突范围失败都不能当作没有写会话。
    CO_RETURN_ON_ERROR(exists);

    // 返回的可选值只要含有一条会话，就已有写方可能继续改动源数据。
    if (*exists) {
      // 本次直接拒绝启动，不在事务内等待写方关闭文件。
      co_return makeError(MetaCode::kMigrationFailed, fmt::format("{} still has write session", inode->id));
    }

    // 布局版本参与 ChunkId 编码，按主版本加一再对 32767 取模，为目标块选取新版本。
    auto nextLayoutVersion = ((uint32_t)inode->asFile().layout.version + 1) % std::numeric_limits<int16_t>::max();
    // 提交后普通和批量打开路径看到 MIGRATING 都会拒绝非只读打开。
    inode->asFile().secondaryLayoutStatus = SecondaryLayoutStatus::MIGRATING;
    // 在 inode 的副本上补全目标布局，保留原请求供事务重试使用。
    inode->asFile().secondaryLayout = req_.layout;
    // Persisting a progressive secondary layout also crosses the irreversible format
    // upgrade boundary; downgrades are unsupported before copy/completion as well.
    // 将显式禁用渐进式条带的两个 255 标记还原为文件数据布局使用的零值。
    inode->asFile().secondaryLayout->resolveProgressiveStripeDisable();
    // 覆盖请求携带的版本，使复制端重新 stat 后按服务端选定的版本构造目标块号。
    inode->asFile().secondaryLayout->version = LayoutVersion(nextLayoutVersion);
    // empty 区分待选链的布局模板和已经指定链映射的布局，与文件长度无关。
    if (!inode->asFile().secondaryLayout->empty()) {
      // 保留指定映射，校验布局并逐链确认路由中存在对应链且链上有目标。
      CO_RETURN_ON_ERROR(co_await chainAlloc().checkLayoutValid(inode->asFile().secondaryLayout.value()));
    } else {
      // CopyTask 传入空布局时由分配器按目标链表和条带宽度填充映射，失败则不写 inode。
      CO_RETURN_ON_ERROR(co_await chainAlloc().allocateChainsForLayout(inode->asFile().secondaryLayout.value()));
    }
    // 把迁移状态和补全的副布局序列化到同一 inode 键，写入失败交由事务驱动处理。
    CO_RETURN_ON_ERROR(co_await inode->store(txn));
    // 驱动提交成功后才向客户端返回空响应，CopyTask 另行 stat 取得实际链映射。
    co_return StartMigrationRsp();
  }

 private:
  // 请求由等待 runOp 的 MetaOperator 协程持有，操作只借用到驱动结束。
  const StartMigrationReq &req_;
};

// MetaOperator 完成认证后通过此工厂创建启动操作。
MetaStore::OpPtr<StartMigrationRsp> MetaStore::startMigration(const StartMigrationReq &req) {
  // 将操作所有权交给 runOp，由它在驱动执行和重试期间保持对象存活。
  return std::make_unique<StartMigrationOp>(*this, req);
}
}  // namespace hf3fs::meta::server