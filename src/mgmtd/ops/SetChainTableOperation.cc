#include "SetChainTableOperation.h"

#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
namespace {
// 按目标表的 CR/EC 映射检查链序列，错误归到本次上传操作。
Result<Void> checkChains(core::ServiceOperation &ctx,
                         const RoutingInfo &ri,
                         const std::vector<flat::ChainId> &chains,
                         flat::ChainTableId chainTableId) {
  // 链表必须提供至少一个可供索引的链号。
  if (chains.empty()) {
    // 空序列返回无效链表错误，不能用来清空旧版本。
    RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kInvalidChainTable, "Empty chains");
  }

  // 默认要求各链目标数一致，只有映射中的 EC 侧表可以例外。
  bool checkTargetNum = true;
  // 遍历现有映射的值，以 EC 表号判断本次上传是否命中。
  for (const auto &[_, mapping] : ri.crEcMappings) {
    // 只比较 EC 侧，出现在 CR 侧本身不会放宽检查。
    if (mapping.ecChainTableId == chainTableId) {
      // 放宽成员数量限制，链号存在性仍须逐个验证。
      checkTargetNum = false;
      // 找到一条匹配映射即可停止搜索。
      break;
    }
  }

  // 零同时表示尚未取得非零基准，因此开头的空链不会固定比较值。
  size_t expectedTargets = 0;
  // 按配置次序验证各位置，不排序或去重链号。
  for (auto cid : chains) {
    // 从当前路由查找链记录，上传链表不会顺带创建链。
    auto *p = ri.chains().find(cid);
    // 缺少任意一条引用都会使整张表无效。
    if (!p) {
      // 用 kChainNotFound 指明需先登记的链号。
      RETURN_AND_LOG_OP_ERR(ctx, MgmtdCode::kChainNotFound, "{} not found", cid);
    }
    // 借用已找到的链读取目标总数，不按在线状态过滤。
    const auto &ci = *p;
    // 基准仍为零时继续尝试从当前链取值。
    if (expectedTargets == 0) {
      // 首个非空链的成员数将用于后续比较。
      expectedTargets = ci.targets.size();
    // 已有非零基准时，非豁免表的后续链必须与之等长。
    } else if (checkTargetNum && ci.targets.size() != expectedTargets) {
      // 同时报告异常链的实际数量与比较基准。
      RETURN_AND_LOG_OP_ERR(
          ctx,
          MgmtdCode::kInvalidChainTable,
          "Target count mismatch with first chain. chain id: {}. targets: {}. targets of first chain: {}.",
          cid.toUnderType(),
          ci.targets.size(),
          expectedTargets);
    }
  }
  // 所有引用均通过后才可分配或复用版本。
  return Void{};
}
}  // namespace

// 上传链表时保留历史版本，根据有序链号和描述决定是否追加。
CoTryTask<SetChainTableRsp> SetChainTableOperation::handle(MgmtdState &state) {
  // 先比对请求与服务端的集群号，尚不检查表号是否存在。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用鉴权时拒绝只读令牌和非管理员，避免未经授权更改布局。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 保存表号供映射校验和版本索引共同使用。
  auto tableId = req.chainTableId;
  // 没有历史记录的新表从版本 1 开始。
  auto tableVersion = flat::ChainTableVersion(1);
  // 接管链序列和描述，后续比较与事务重试均使用这份候选表。
  auto newChainTable = flat::ChainTable::create(tableId, tableVersion, std::move(req.chains), std::move(req.desc));

  // 等主节点检查通过后再读取可能并发变化的版本集合。
  auto handler = [&]() -> CoTryTask<SetChainTableRsp> {
    // 用全局写锁串行化校验、版本分配和发布，避免两次上传沿用同一旧版。
    auto writerLock = co_await state.coScopedLock<"SetChainTable">();

    {
      // 锁内加载共享快照，使链引用与表历史来自同一时点。
      auto dataPtr = state.loadData();

      // 即便请求内容与最新版一致，也先检查所有链是否仍存在。
      CO_RETURN_ON_ERROR(checkChains(*this, dataPtr->routingInfo, newChainTable.chains, tableId));

      // 按表号查找历史版本，新表可直接使用初始版本。
      auto ctit = dataPtr->routingInfo.chainTables.find(tableId);
      // 仅已有表需要比较内容和继承描述。
      if (ctit != dataPtr->routingInfo.chainTables.end()) {
        // 版本映射按版本号有序，引用在本次快照内有效。
        const auto &m = ctit->second;
        // 表号已登记却无版本属于内部不一致，无法选取最新版。
        XLOGF_IF(FATAL, m.empty(), "{} has no versions", tableId);
        // 从反向起点取版本号最大的记录作为比较对象。
        const auto &current = m.rbegin()->second;
        // 空描述表示沿用原描述，不能通过空串清除它。
        if (newChainTable.desc.empty()) {
          // 在比较前补齐描述，防止省略描述造成额外版本。
          newChainTable.desc = current.desc;
        }
        // 链号顺序变化或仅描述变化都会产生新版。
        if (newChainTable.chains != current.chains || newChainTable.desc != current.desc) {
          // 在最大版本号上加一，旧表仍供引用历史版本的布局使用。
          newChainTable.chainTableVersion = nextVersion(current.chainTableVersion);
        } else {
          // same as the latest version, do not add new version
          // 重复上传直接返回已有版本，跳过存储和路由版本更新。
          co_return SetChainTableRsp::create(current.chainTableVersion);
        }
      }
    }

    // 等待表记录与新的全局路由版本一起提交。
    auto commitRes =
        // 重试沿用已选定的表版本，启用写租约检查时核对同一租期。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 存储层按表号和版本组成键，写入前检查最终编码大小。
          co_return co_await state.store_.storeChainTable(txn,
                                                          // 使用已确定描述和版本的候选表。
                                                          newChainTable,
                                                          // 配置关闭压缩时直接保存序列化结果。
                                                          state.config_.compress_chain_table(),
                                                          // 开启压缩后，原始字节数达到阈值才走压缩路径。
                                                          state.config_.compress_chain_table_min_size());
        });
    // 编码、大小检查或事务最终失败时不发布候选表。
    CO_RETURN_ON_ERROR(commitRes);

    // 在路由副本中推进内存版本，回调结束后原子替换快照。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      XLOG_OP_INFO(*this,
                   "set ChainTable {} succeeded. new version: {}. new count: {}. desc: {}",
                   tableId.toUnderType(),
                   newChainTable.chainTableVersion.toUnderType(),
                   newChainTable.chains.size(),
                   newChainTable.desc);

      // 只写入新版本对应的槽位，保留同表的历史映射。
      ri.chainTables[tableId][newChainTable.chainTableVersion] = newChainTable;
    });
    // 客户端拿到的是链表版本，路由快照需另行刷新。
    co_return SetChainTableRsp::create(newChainTable.chainTableVersion);
  };
  // 主租约不可信或属于其他节点时返回 kNotPrimary，避免分配表版本。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd
