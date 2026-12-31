#include "AddCrEcMappingOperation.h"

#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在主节点核对两张表能否按组配对，再把映射随路由版本一同提交。
CoTryTask<AddCrEcMappingRsp> AddCrEcMappingOperation::handle(MgmtdState &state) {
  // 先比对服务端集群标识，避免把其他集群的表编号解释为本地编号。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用认证时异步查验令牌，用户查询失败、非管理员或只读令牌都会中止新增。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 复制待登记的完整映射，后续事务重试和内存发布沿用同一份内容。
  auto mappingInfo = req.crEcMapping;
  // 外层等待此协程结束，使捕获的映射副本在异步写入期间保持有效。
  auto handler = [&]() -> CoTryTask<AddCrEcMappingRsp> {
    // 与建表和其他映射变更共用写锁，从冲突检查到发布期间不允许其他写者插入。
    auto writerLock = co_await state.coScopedLock<"AddCrEcMapping">();
    {
      // 获锁后再取快照，才能看见排队期间已完成的映射变更。
      auto dataPtr = state.loadData();
      // 从同一版路由解析映射、链表版本和链的目标列表。
      const auto &ri = dataPtr->routingInfo;
      // 映射编号也是持久化键，已有记录不能被新增请求覆盖。
      if (ri.crEcMappings.contains(mappingInfo.crEcMappingId)) {
        // 即使重发内容相同也返回参数错误，退出时释放写锁。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Mapping id existed");
      }
      // 逐条比对已有映射的两端表编号，跨版本也视为同一张表。
      for (const auto &[_, existedMapping] : ri.crEcMappings) {
        // 候选的任一端都不能复用其他映射的 CR 表或 EC 表。
        if (mappingInfo.crChainTableId == existedMapping.crChainTableId ||
            mappingInfo.crChainTableId == existedMapping.ecChainTableId ||
            mappingInfo.ecChainTableId == existedMapping.crChainTableId ||
            mappingInfo.ecChainTableId == existedMapping.ecChainTableId) {
          // 发现首个表冲突便报链表无效，不再展开各版本的链列表。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "CR/EC chain table already existed in cr ec mappings");
        }
      }
      // 先用 CR 表编号找到它的所有版本，作为分组来源。
      auto crit = ri.chainTables.find(mappingInfo.crChainTableId);
      // 连表编号都不存在时无法定位来源链。
      if (crit == ri.chainTables.end()) {
        // 返回无效链表并标明缺失的 CR 表编号。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "cr chain table: {}",
                                 mappingInfo.crChainTableId.toUnderType());
      }
      // 精确查找请求指定的 CR 版本，避免最新表改变链的位置。
      auto crvit = crit->second.find(mappingInfo.crChainTableVersion);
      // 已有表也可能没有请求引用的版本。
      if (crvit == crit->second.end()) {
        // 将缺失版本与缺失表区分开，便于调用者核对版本参数。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTableVersion,
                                 "cr chain table: {}, version: {}",
                                 mappingInfo.crChainTableId.toUnderType(),
                                 mappingInfo.crChainTableVersion.toUnderType());
      }
      // 独立查找承载编码分片的 EC 表，不能沿用 CR 表的版本索引。
      auto ecit = ri.chainTables.find(mappingInfo.ecChainTableId);
      // 找不到 EC 表就没有对应的分片链集合。
      if (ecit == ri.chainTables.end()) {
        // 用无效链表错误指出缺失的是 EC 端。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "ec chain table: {}",
                                 mappingInfo.ecChainTableId.toUnderType());
      }
      // 锁定 EC 目标版本，后续按此版本的链顺序划分分片组。
      auto ecvit = ecit->second.find(mappingInfo.ecChainTableVersion);
      // 指定版本缺失时不回退到其他可用版本。
      if (ecvit == ecit->second.end()) {
        // 报错携带 EC 表编号及其请求版本。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTableVersion,
                                 "ec chain table: {}, version: {}",
                                 mappingInfo.ecChainTableId.toUnderType(),
                                 mappingInfo.ecChainTableVersion.toUnderType());
      }
      // 逐条检查选定 EC 表中的链，每个分片位置都要求单目标链。
      for (const auto &chain : ecvit->second.chains) {
        // 按链编号读取实际拓扑，getChain 将表引用不存在的链视为致命错误。
        const auto &ci = ri.getChain(chain);
        // 空链和多目标链均不满足新增映射的条件。
        if (ci.targets.size() != 1) {
          // 此处返回版本无效，诊断中的链来自 EC 表，但表编号实参取自 CR 表。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTableVersion,
                                   "ec chain {} on table {} has {} targets",
                                   ci.chainId,
                                   mappingInfo.crChainTableId,
                                   ci.targets.size());
        }
      }
      // CR 链数决定能排出多少个来源组。
      auto crSize = crvit->second.chains.size();
      // EC 链数按分片总数折算为对应的目标组数。
      auto ecSize = ecvit->second.chains.size();
      // 这里检查的是两张表的链数，后面的取模另以组宽非零为前提。
      if (crSize == 0 || ecSize == 0) {
        // 任一表为空即返回参数错误，即使两端都为空也不接受。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "group size is 0");
      }
      // 每组 EC 链数等于数据片数加校验片数。
      auto ecGroupSize = mappingInfo.getEcGroupSize();
      // 两端都须整分且组数相等，客户端才能用 CR 链下标算出同组 EC 链的起点。
      if (crSize % mappingInfo.crGroupSize != 0 || ecSize % ecGroupSize != 0 ||
          crSize / mappingInfo.crGroupSize != ecSize / ecGroupSize) {
        // 有残组或组数不等时返回无效链表，并列出两端链数和组宽。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "cr {} ({}/{}) / ec {} ({}/{}) chain table group not equal",
                                 mappingInfo.crChainTableId.toUnderType(),
                                 crSize,
                                 mappingInfo.crGroupSize,
                                 mappingInfo.ecChainTableId.toUnderType(),
                                 ecSize,
                                 ecGroupSize);
      }

      // 不同表也可能引用同一条链，另按链编号汇总已有占用。
      robin_hood::unordered_set<flat::ChainId> alreadyMappedChains;
      // 只收集各映射实际绑定版本的链，未绑定的历史版本不占用编号。
      for (const auto &[_, existedMapping] : ri.crEcMappings) {
        // 通过已有映射定位来源表，此处依赖已登记的表引用仍然有效。
        auto existedCrit = ri.chainTables.find(existedMapping.crChainTableId);
        // 取映射固定的 CR 版本，后续直接解引用查找结果。
        auto existedCrvit = existedCrit->second.find(existedMapping.crChainTableVersion);
        // 展开该版本全部来源组，不只检查各组首链。
        for (auto chainId : existedCrvit->second.chains) {
          // 记下来源链，后面候选的两端都要避开它。
          alreadyMappedChains.insert(chainId);
        }

        // 同样按已有映射的 EC 表编号定位分片表。
        auto existedEcit = ri.chainTables.find(existedMapping.ecChainTableId);
        // 只展开该映射选中的分片表版本。
        auto existedEcvit = existedEcit->second.find(existedMapping.ecChainTableVersion);
        // 遍历所有分片位置，包括数据片和校验片。
        for (auto chainId : existedEcvit->second.chains) {
          // 将分片链加入同一集合，使跨角色复用也能被识别。
          alreadyMappedChains.insert(chainId);
        }
      }

      // 逐一检查新 CR 表的来源链是否已被其他映射占用。
      for (auto chainId : crvit->second.chains) {
        // 即使表编号不同，命中旧链也会造成链归属冲突。
        if (alreadyMappedChains.contains(chainId)) {
          // 报出首个冲突的 CR 链编号并停止新增。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "Cr chain {} already in other mappings",
                                   chainId.toUnderType());
        }
      }

      // 再检查候选 EC 链，集合始终只含已有映射，不比较本次两表间的交集。
      for (auto chainId : ecvit->second.chains) {
        // 分片链命中旧映射任一侧都不允许登记。
        if (alreadyMappedChains.contains(chainId)) {
          // 以无效链表错误返回冲突的 EC 链编号。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "Ec chain {} already in other mappings",
                                   chainId.toUnderType());
        }
      }
    }

    // 校验快照已离开作用域，写锁仍覆盖接下来的事务及本地发布。
    auto persistRes =
        // 将下一路由版本和映射写入同一事务，开启写租约校验时每次重试都检查原租约。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 以映射编号生成键并写入完整记录，提交由外层事务负责。
          co_return co_await state.store_.storeCrEcMappingInfo(txn, mappingInfo);
        });
    // 重试后仍报错就向调用方传播，跳过本次内存发布。
    CO_RETURN_ON_ERROR(persistRes);

    // 提交成功后在路由副本中推进内存版本，再执行插入并原子发布。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 用持久化时的相同编号索引映射，供后续路由响应携带。
      ri.crEcMappings[mappingInfo.crEcMappingId] = mappingInfo;
    });

    // 返回空成功响应，Blob 客户端收到新版路由后才会重建按链查询的映射。
    co_return AddCrEcMappingRsp::create();
  };
  // 先查主租约，无法确认本机为主时返回 kNotPrimary，处理协程不会取写锁。
  co_return co_await doAsPrimary(state, std::move(handler));
}

}  // namespace hf3fs::mgmtd
