#include <algorithm>
#include <folly/Likely.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "client/meta/MetaClient.h"
#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "meta/components/FileHelper.h"
#include "meta/components/SessionManager.h"
#include "meta/store/FileSession.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"

namespace hf3fs::meta::server {

/** MetaStore::pruneSession */
// 客户端无法确定打开失败后是否留下写会话时，可批量登记会话编号，交给 SessionManager 复扫。
class PruneSessionOp : public Operation<PruneSessionRsp> {
 public:
  // 绑定本批请求，构造操作时无需查找会话所属文件。
  PruneSessionOp(MetaStore &meta, const PruneSessionReq &req)
      : Operation<PruneSessionRsp>(meta),
        req_(req) {}

  // 统计沿用请求头的用户编号，后台匹配只看会话 UUID，不要求客户端已超时。
  OPERATION_TAGS(req_);

  // 同一批标记共用一个读写事务，操作驱动在本轮成功后统一提交。
  CoTryTask<PruneSessionRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "PruneSessionOp::run, req {}", req_);
    // 当前请求校验不限制批量大小，空列表会直接走到成功响应。
    CHECK_REQUEST(req_);

    // 逐个登记会话，清理后是否排队同步由服务端 sync_on_prune_session 决定，忽略请求中的 needSync。
    for (auto &sessionId : req_.sessions) {
      // 标记键用 InodeId(-1) 代替真实文件编号，客户端身份只写入值，不参与区分同一 UUID。
      auto session = FileSession::createPrune(req_.client, sessionId);
      // 同一 UUID 重写同一标记键，任一写入失败都会结束本轮且不提交此前的部分标记。
      CO_RETURN_ON_ERROR(co_await session.store(txn));
    }

    // 驱动提交后客户端即可结束本批任务，后台逐条提交会话删除，扫完所有分片才分批清除本轮标记。
    co_return PruneSessionRsp();
  }

 private:
  // 借用上层协程保留的整批请求，驱动重试时可从首个 UUID 重新登记。
  const PruneSessionReq &req_;
};

// 为后台清理请求创建写操作并把所有权交给 MetaOperator。
MetaStore::OpPtr<PruneSessionRsp> MetaStore::pruneSession(const PruneSessionReq &req) {
  return std::make_unique<PruneSessionOp>(*this, req);
}
}  // namespace hf3fs::meta::server
