#include "UpdateCrEcMappingOperation.h"

#include "fbs/mgmtd/CrEcMappingInfo.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/helpers.h"

namespace hf3fs::mgmtd {
// 在主节点核对两端链表是否只向尾部扩展，再一起切换映射引用的版本。
CoTryTask<UpdateCrEcMappingRsp> UpdateCrEcMappingOperation::handle(MgmtdState &state) {
  // 集群标识不匹配就退出，避免在错误的路由空间查找映射。
  CO_RETURN_ON_ERROR(state.validateClusterId(*this, req.clusterId));
  // 启用认证时须查到管理员且令牌可写，鉴权失败不进入扩容流程。
  CO_RETURN_ON_ERROR(co_await state.validateAdmin(*this, req.user));

  // 将依赖当前映射的判断留到主节点检查通过后执行。
  auto handler = [&]() -> CoTryTask<UpdateCrEcMappingRsp> {
    // 与增删映射及建表操作串行，写锁覆盖读取旧版本、事务重试和发布。
    auto writerLock = co_await state.coScopedLock<"UpdateCrEcMapping">();
    // 用独立对象保存待提交记录，使其在校验快照释放后仍可供事务使用。
    flat::CrEcMappingInfo newMappingInfo;
    {
      // 等到写锁后再加载数据，避免沿用等锁前的旧映射。
      auto dataPtr = state.loadData();
      // 新旧链表都从同一份路由快照解析，便于按位置比较。
      const auto &ri = dataPtr->routingInfo;
      // 更新必须引用现存映射，无法仅凭两个版本号推断表和分组参数。
      if (!ri.crEcMappings.contains(req.mappingId)) {
        // 编号不存在时返回参数错误，退出处理协程即释放写锁。
        CO_RETURN_AND_LOG_OP_ERR(*this, StatusCode::kInvalidArg, "Mapping id not exist");
      }
      // 以当前映射为基准，固定两端表编号、CR 组宽和 EC 编码参数。
      const auto &mappingInfo = ri.crEcMappings.at(req.mappingId);

      // 从旧映射取得 CR 表编号，请求只能在这张表的版本之间切换。
      auto crit = ri.chainTables.find(mappingInfo.crChainTableId);
      // 缺少整张 CR 表时，新旧来源链都无法解析。
      if (crit == ri.chainTables.end()) {
        // 返回无效链表并指出映射引用的 CR 表编号。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "cr chain table: {}",
                                 mappingInfo.crChainTableId.toUnderType());
      }
      // 查出当前 CR 版本，后面以它的链序列作为必须保留的前缀。
      auto oldCrvit = crit->second.find(mappingInfo.crChainTableVersion);
      // 如果旧版本丢失，就无法证明原来的 CR 分组仍然有效。
      if (oldCrvit == crit->second.end()) {
        // 版本错误指向原映射中的 CR 版本，便于区分已有引用与请求参数。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTableVersion,
                                 "cr chain table: {}, version: {}",
                                 mappingInfo.crChainTableId.toUnderType(),
                                 mappingInfo.crChainTableVersion.toUnderType());
      }
      // 在同一张 CR 表中精确查找请求版本，扩容不会在这里创建新表。
      auto newCrvit = crit->second.find(req.crChainTableVersion);
      // 目标版本尚不存在时不能切换来源链集合。
      if (newCrvit == crit->second.end()) {
        // 报出请求指定的 CR 版本，不自动改用最新版。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTableVersion,
                                 "cr chain table: {}, version: {}",
                                 mappingInfo.crChainTableId.toUnderType(),
                                 req.crChainTableVersion.toUnderType());
      }

      // 沿原映射定位 EC 表，确保扩容继续使用同一张分片表。
      auto ecit = ri.chainTables.find(mappingInfo.ecChainTableId);
      // 表编号缺失时无法确定旧分片位置。
      if (ecit == ri.chainTables.end()) {
        // 返回无效链表并标明缺失的 EC 表。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "ec chain table: {}",
                                 mappingInfo.ecChainTableId.toUnderType());
      }
      // 读取旧 EC 版本以确定每个既有分片的链编号和位置。
      auto oldEcvit = ecit->second.find(mappingInfo.ecChainTableVersion);
      // 即使新表存在，旧版本缺失也无法核对分片布局。
      if (oldEcvit == ecit->second.end()) {
        // 将原映射引用的 EC 版本作为无效版本返回。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTableVersion,
                                 "ec chain table: {}, version: {}",
                                 mappingInfo.ecChainTableId.toUnderType(),
                                 mappingInfo.ecChainTableVersion.toUnderType());
      }
      // 在原 EC 表的版本集合中查找请求指定的扩容结果。
      auto newEcvit = ecit->second.find(req.ecChainTableVersion);
      // 请求版本不存在就中止两端切换，已查到的 CR 版本也不会生效。
      if (newEcvit == ecit->second.end()) {
        // 返回目标 EC 版本错误供调用方核对。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTableVersion,
                                 "ec chain table: {}, version: {}",
                                 mappingInfo.ecChainTableId.toUnderType(),
                                 req.ecChainTableVersion.toUnderType());
      }

      // 旧 CR 链数划分保留区和追加区，新链数用于计算扩容后的组数。
      auto newCrSize = newCrvit->second.chains.size(), oldCrSize = oldCrvit->second.chains.size();
      // EC 侧按自己的旧链数划界，两端组宽可以不同。
      auto newEcSize = newEcvit->second.chains.size(), oldEcSize = oldEcvit->second.chains.size();
      // 沿用原编码参数，以数据片数加校验片数作为 EC 组宽。
      auto ecGroupSize = mappingInfo.getEcGroupSize();
      // 两张新表必须都没有残组且总组数相同，才能按组号配对。
      if (newCrSize % mappingInfo.crGroupSize != 0 || newEcSize % ecGroupSize != 0 ||
          newCrSize / mappingInfo.crGroupSize != newEcSize / ecGroupSize) {
        // 无法整组对应时报告两侧链数和组宽，不写入任一版本。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "cr {} ({}/{}) / ec {} ({}/{}) chain table group not equal",
                                 mappingInfo.crChainTableId.toUnderType(),
                                 newCrSize,
                                 mappingInfo.crGroupSize,
                                 mappingInfo.ecChainTableId.toUnderType(),
                                 newEcSize,
                                 ecGroupSize);
      }

      // 按链数严格增长判断扩容，不按版本号大小判断。
      if (newCrSize <= oldCrSize) {
        // CR 缩短或等长都报错，重复提交已经生效的版本也会被拒绝。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "CR chain table is not expanding {} -> {}",
                                 newCrSize,
                                 oldCrSize);
      }
      // EC 侧也必须增加链，不能只扩展来源表。
      if (newEcSize <= oldEcSize) {
        // 分片链数量没有增长就终止，保留原映射。
        CO_RETURN_AND_LOG_OP_ERR(*this,
                                 MgmtdCode::kInvalidChainTable,
                                 "EC chain table is not expanding {} -> {}",
                                 newEcSize,
                                 oldEcSize);
      }

      // 按原下标遍历旧 CR 区间，前面的长度检查保证新表能覆盖整个区间。
      for (size_t i = 0; i < oldCrSize; i++) {
        // 同一位置换链会破坏旧表前缀，即使只是交换两条链也不允许。
        if (newCrvit->second.chains[i] != oldCrvit->second.chains[i]) {
          // 遇到首个差异就返回下标及新旧链编号。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "CR chain table not match (id: {}) chain {} != {}",
                                   i,
                                   oldCrvit->second.chains[i],
                                   newCrvit->second.chains[i]);
        }
      }

      // 逐位置核对旧 EC 区间，保留原分组中数据片与校验片的链顺序。
      for (size_t i = 0; i < oldEcSize; i++) {
        // 同一分片位置必须仍指向原链，只保留链集合还不够。
        if (newEcvit->second.chains[i] != oldEcvit->second.chains[i]) {
          // 报出首个错位的 EC 下标和链编号，阻止旧组被重新解释。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "EC chain table not match (id: {}) chain {} != {}",
                                   i,
                                   oldEcvit->second.chains[i],
                                   newEcvit->second.chains[i]);
        }
      }

      // 汇总更新前占用的链编号，用于检查追加部分是否复用旧链。
      robin_hood::unordered_set<flat::ChainId> alreadyMappedChains;
      // 遍历所有现有映射，包括本次扩容的映射自身。
      for (const auto &[_, existedMapping] : ri.crEcMappings) {
        // 从已登记的 CR 表定位版本索引，此处假定引用的表仍存在。
        auto existedCrit = ri.chainTables.find(existedMapping.crChainTableId);
        // 按已绑定的版本取链列表，不将尚未绑定的版本算作占用。
        auto existedCrvit = existedCrit->second.find(existedMapping.crChainTableVersion);
        // 展开当前映射条目的每一条来源链。
        for (auto chainId : existedCrvit->second.chains) {
          // 将旧 CR 链纳入两端追加区共同使用的排除集合。
          alreadyMappedChains.insert(chainId);
        }

        // 再从该条目引用的 EC 表查找分片布局。
        auto existedEcit = ri.chainTables.find(existedMapping.ecChainTableId);
        // 取已生效的 EC 版本，此处直接使用查找结果。
        auto existedEcvit = existedEcit->second.find(existedMapping.ecChainTableVersion);
        // 各组的数据链和校验链都属于已占用范围。
        for (auto chainId : existedEcvit->second.chains) {
          // 合并到同一集合，避免扩容把原分片链用作新来源链。
          alreadyMappedChains.insert(chainId);
        }
      }

      // 从旧 CR 长度开始检查，已验证的前缀本就属于占用集合。
      for (size_t i = oldCrSize; i < newCrvit->second.chains.size(); i++) {
        // 按新表下标取得追加的来源链编号。
        auto chainId = newCrvit->second.chains[i];
        // 命中其他映射或本映射自己的旧链都会拒绝扩容。
        if (alreadyMappedChains.contains(chainId)) {
          // 返回冲突的 CR 链编号，尚未改动旧记录。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "Cr chain {} already in other mappings",
                                   chainId.toUnderType());
        }
      }

      // 仅扫描 EC 追加区，此处没有重复执行新增映射时的单目标检查。
      for (size_t i = oldEcSize; i < newEcvit->second.chains.size(); i++) {
        // 取新增分片位置所引用的链，按链编号而非表内位置判重。
        auto chainId = newEcvit->second.chains[i];
        // 集合只含更新前的链，此判断不检查两个追加区之间的重复。
        if (alreadyMappedChains.contains(chainId)) {
          // 发现已占用的 EC 链就报链表无效，整次更新退出。
          CO_RETURN_AND_LOG_OP_ERR(*this,
                                   MgmtdCode::kInvalidChainTable,
                                   "Ec chain {} already in other mappings",
                                   chainId.toUnderType());
        }
      }

      // 复制已验证的旧记录，保留映射编号、表编号、分组和编码方式。
      newMappingInfo = mappingInfo;
      // 让来源端引用保留旧前缀的 CR 版本。
      newMappingInfo.crChainTableVersion = req.crChainTableVersion;
      // 同步切换分片端，避免发布只有一侧扩容的映射。
      newMappingInfo.ecChainTableVersion = req.ecChainTableVersion;
    }

    // 离开校验作用域后仍持有写锁，等待存储事务给出最终结果。
    auto persistRes =
        // 两端版本与下一路由版本在同一事务中提交，启用租约校验时重试也须匹配原租约。
        co_await logAndUpdateStoredRoutingInfo(state, *this, [&](kv::IReadWriteTransaction &txn) -> CoTryTask<void> {
          // 按原映射编号覆盖整条记录，重试沿用已校验的版本组合。
          co_return co_await state.store_.storeCrEcMappingInfo(txn, newMappingInfo);
        });
    // 事务最终返回错误时不发布候选映射，错误沿 RPC 返回。
    CO_RETURN_ON_ERROR(persistRes);

    // 提交成功后在路由副本上递增版本，回调完成才向读者发布副本。
    co_await updateMemoryRoutingInfo(state, *this, [&](RoutingInfo &ri) {
      // 一次替换两端版本，持有旧快照的读者仍能使用已保留的前缀。
      ri.crEcMappings[req.mappingId] = newMappingInfo;
    });

    // 空响应表示主节点已完成切换，客户端收到新版路由后再更新链映射。
    co_return UpdateCrEcMappingRsp::create();
  };
  // 租约不可信或本机不是主节点时返回 kNotPrimary，客户端可换节点探测。
  co_return co_await doAsPrimary(state, std::move(handler));
}
}  // namespace hf3fs::mgmtd