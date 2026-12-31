#include <chrono>
#include <folly/logging/xlog.h>
#include <memory>

#include "common/kv/ITransaction.h"
#include "common/utils/Result.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"

namespace hf3fs::meta::server {

/** MetaStore::statFs */
// 文件系统容量查询复用只读操作框架，数据来自后台汇总的存储空间快照。
class StatFsOp : public ReadOnlyOperation<StatFsRsp> {
 public:
  // 绑定元数据服务并借用本次容量查询请求。
  StatFsOp(MetaStore &meta, const StatFsReq &req)
      : ReadOnlyOperation<StatFsRsp>(meta),
        req_(req) {}

  // 用容量查询的 RPC 名和用户编号记录操作指标。
  OPERATION_TAGS(req_);

  // 无需读取元数据事务，直接返回文件助手提供的容量、已用和空闲字节数。
  CoTryTask<StatFsRsp> run(IReadOnlyTransaction &) override {
    XLOGF(DBG, "StatFsOp::run {}", req_);
    // 下层在读锁内复制后台写锁发布的快照，实际按配置判过期，传入的三十秒未参与判断。
    co_return co_await fileHelper().statFs(req_.user, std::chrono::seconds(30));
  }

 private:
  // 保留调用者身份供查询和指标使用，当前容量快照由用户共享。
  const StatFsReq &req_;
};

// 创建只读查询操作，快照缺失或过期时由下层返回忙错误，后台未启动时报告内部错误。
MetaStore::OpPtr<StatFsRsp> MetaStore::statFs(const StatFsReq &req) { return std::make_unique<StatFsOp>(*this, req); }

}  // namespace hf3fs::meta::server
