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
// 锁随目录 inode 保存，创建和删除等操作会检查父目录的锁，列目录不检查锁归属。
class LockDirectoryOp : public Operation<LockDirectoryRsp> {
 public:
  // 把一次锁动作绑定到元数据操作，锁的存续期独立于这个操作对象。
  LockDirectoryOp(MetaStore &meta, const LockDirectoryReq &req)
      : Operation<LockDirectoryRsp>(meta),
        req_(req) {}

  // 在同一读写事务内检查权限和锁归属，成功后的提交由操作驱动负责。
  CoTryTask<LockDirectoryRsp> run(IReadWriteTransaction &txn) override {
    // 当前 valid 直接放行，未知动作仍需由下方分派兜底。
    CO_RETURN_ON_ERROR(req_.valid());

    // 两个客户端同时读到空锁并写回时，普通读让后提交者检测到冲突，重试时重新判断归属。
    auto inode = (co_await Inode::load(txn, req_.inode)).then(checkMetaFound<Inode>);
    // 缺少目标键会返回未找到，读取或反序列化失败也在此退出。
    CO_RETURN_ON_ERROR(inode);
    // 所有动作都先检查请求用户的写权限，包括抢占和强制清除。
    CO_RETURN_ON_ERROR(inode->acl.checkPermission(req_.user, AccessType::WRITE));

    // 只有目录拥有锁字段，必须在访问目录载荷前确认类型。
    if (!inode->isDirectory()) {
      // 已通过权限检查的非目录目标返回类型错误。
      co_return makeError(MetaCode::kNotDirectory, fmt::format("{} is not directory", inode->id));
    }
    // Blob 目录下不由元数据服务创建普通目录项，所以拒绝全部锁动作。
    if (inode->asDirectory().isBlobDir()) {
      // meta never creates entries under a blob dir, locking it is meaningless
      co_return makeError(StatusCode::kNotSupported, "blob dir doesn't support directory lock");
    }

    // 尝试加锁和普通解锁先检查归属，再分别落入抢占和清除的共用写入路径。
    switch (req_.action) {
      // 尝试加锁允许空闲目录和同一客户端再次申请。
      case LockDirectoryReq::LockAction::TryLock:
        // 已有锁且客户端 UUID 不同时立即拒绝，这里没有等待队列。
        if (inode->asDirectory().lock && inode->asDirectory().lock->client.uuid != req_.client.uuid) {
          // kNoLock 在这里表示锁被占用，错误消息中带有当前持有者。
          co_return makeError(MetaCode::kNoLock, fmt::format("lock hold by {}", *inode->asDirectory().lock));
        }
      // 直接抢占跳过持有者检查，普通申请通过检查后也从这里写入。
      case LockDirectoryReq::LockAction::PreemptLock:
        // 锁比较沿用 ClientId 的 UUID 相等规则，仅主机名不同不会重写目录 inode。
        if (auto lock = Directory::Lock{req_.client}; inode->asDirectory().lock != lock) {
          // 以请求客户端替换持有者，重复申请不会累加持锁次数。
          inode->asDirectory().lock = lock;
          // 把修改后的目录写入当前事务，写入失败时交回驱动处理。
          CO_RETURN_ON_ERROR(co_await inode->store(txn));
        }
        // 新锁已写入事务或原记录已匹配，驱动提交成功后才向客户端报告成功。
        co_return LockDirectoryRsp();
      // 普通解锁要求目录当前确实由请求客户端持有。
      case LockDirectoryReq::LockAction::UnLock:
        // 空闲目录没有可供本次请求释放的锁。
        if (!inode->asDirectory().lock) {
          // 普通解锁不保存去重结果，若上次提交实际成功但结果未知，重试时也可能在这里返回 kNoLock。
          co_return makeError(MetaCode::kNoLock, "locked not owned");
        }
        // 按客户端 UUID 校验归属，防止旧持有者释放已被抢占的锁。
        if (inode->asDirectory().lock->client.uuid != req_.client.uuid) {
          // 归属不符时返回现持有者，跳过清除逻辑。
          co_return makeError(MetaCode::kNoLock, fmt::format("lock hold by {}", *inode->asDirectory().lock));
        }
      // 强制清除无需匹配持有者，普通解锁通过两项检查后也走此分支。
      case LockDirectoryReq::LockAction::Clear:
        // Clear 对空锁也成功，重试时若已有新持有者，也会清掉重读到的新锁。
        if (inode->asDirectory().lock) {
          // 移除可选锁记录，提交后再读到该状态的 checkLock 将放行其他客户端。
          inode->asDirectory().lock = std::nullopt;
          // 把清锁与此前的目录读取放在同一事务中，存储错误直接上报。
          CO_RETURN_ON_ERROR(co_await inode->store(txn));
        }
        // 返回空响应，客户端只消费最终成功或错误状态。
        co_return LockDirectoryRsp();
      // 未识别的枚举值不能进入任何一种改锁路径。
      default:
        XLOGF(DFATAL, "invalid action {}", (int)req_.action);
        // 将无法分派的动作作为内部错误返回。
        co_return makeError(MetaCode::kFoundBug);
    }
  }

 private:
  // 借用上层请求中的用户、客户端身份、目录编号和动作，重试时仍使用同一请求。
  const LockDirectoryReq &req_;
};

// 将锁操作的独占所有权交给 runOp，由其驱动事务执行。
MetaStore::OpPtr<LockDirectoryRsp> MetaStore::lockDirectory(const LockDirectoryReq &req) {
  return std::make_unique<LockDirectoryOp>(*this, req);
}
}  // namespace hf3fs::meta::server