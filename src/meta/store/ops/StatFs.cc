#include <chrono>
#include <folly/logging/xlog.h>
#include <memory>

#include "common/kv/ITransaction.h"
#include "common/utils/Result.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"

namespace hf3fs::meta::server {

/** MetaStore::statFs */
// FileHelper::updateStatFs 只汇总本轮成功回复中符合条件的磁盘，失败节点不沿用上轮容量。
class StatFsOp : public ReadOnlyOperation<StatFsRsp> {
 public:
  // 绑定元数据服务并借用本次容量查询请求。
  StatFsOp(MetaStore &meta, const StatFsReq &req)
      : ReadOnlyOperation<StatFsRsp>(meta),
        req_(req) {}

  // 用容量查询的 RPC 名和用户编号记录操作指标。
  OPERATION_TAGS(req_);

  // 直接返回总容量、已用和空闲字节数，异步 FUSE 再将总量和空闲量折算为 2 MiB 的整块数。
  CoTryTask<StatFsRsp> run(IReadOnlyTransaction &) override {
    XLOGF(DBG, "StatFsOp::run {}", req_);
    // 读锁内一并复制汇总值和发布时间，快照年龄严格超过 statfs_cache_time 才过期，传入的 30 秒未参与判断。
    co_return co_await fileHelper().statFs(req_.user, std::chrono::seconds(30));
  }

 private:
  // 保留调用者身份供查询和指标使用，当前容量快照由用户共享。
  const StatFsReq &req_;
};

// 快照缺失或过期时不现场刷新，有后台任务则返回可重试的 kResourceBusy，否则返回 kFoundBug。
MetaStore::OpPtr<StatFsRsp> MetaStore::statFs(const StatFsReq &req) { return std::make_unique<StatFsOp>(*this, req); }

}  // namespace hf3fs::meta::server
