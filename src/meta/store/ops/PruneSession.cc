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
// 接收客户端批量上报的待清理会话，先登记标记，实际会话由 SessionManager 扫描删除。
class PruneSessionOp : public Operation<PruneSessionRsp> {
 public:
  // 绑定本批请求，构造操作时无需查找会话所属文件。
  PruneSessionOp(MetaStore &meta, const PruneSessionReq &req)
      : Operation<PruneSessionRsp>(meta),
        req_(req) {}

  // 按请求类型和用户编号记录操作统计，清理匹配另用会话编号。
  OPERATION_TAGS(req_);

  // 同一批标记共用一个读写事务，操作驱动在本轮成功后统一提交。
  CoTryTask<PruneSessionRsp> run(IReadWriteTransaction &txn) override {
    XLOGF(DBG, "PruneSessionOp::run, req {}", req_);
    // 当前请求校验不限制批量大小，空列表会直接走到成功响应。
    CHECK_REQUEST(req_);

    // 按客户端提交的会话 UUID 逐个登记，已废弃的 needSync 字段不参与处理。
    for (auto &sessionId : req_.sessions) {
      // 用特殊 inode 编号 -1 和会话 UUID 定位标记，客户端信息保存在记录值中。
      auto session = FileSession::createPrune(req_.client, sessionId);
      // 同一 UUID 重写同一标记键，任一写入失败都会结束本轮且不提交此前的部分标记。
      CO_RETURN_ON_ERROR(co_await session.store(txn));
    }

    // 空响应只确认登记流程，后台按 UUID 匹配真实会话并在扫描成功后分批删除标记。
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
