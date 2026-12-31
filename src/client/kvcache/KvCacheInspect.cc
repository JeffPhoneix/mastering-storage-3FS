#include <algorithm>
#include <folly/logging/xlog.h>
#include <vector>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/KvCacheKey.h"
#include "client/kvcache/Metrics.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// ============================================================================
// inspect — read all chunk-level status for diagnostics
// ============================================================================

// 管理端按键巡检时读取 CR 链上的三类块，可选探测一个 EC 组的全部分片。
CoTryTask<KvBlobInspectResult> KvCacheClient::inspect(const std::string &table,
                                                      const KvBlobKey &key,
                                                      bool includeECFragments,
                                                      std::optional<uint64_t> timeout_us) {
  // 先固定表配置，后续选链和探测缓冲区大小都取自该表。
  auto configResult = validateAndGetConfig(table);
  // 表名无效、配置快照尚未就绪或找不到表时不启动巡检事务。
  CO_RETURN_ON_ERROR(configResult);
  // 校验键、根键及深度关系，避免用不一致的树信息选链。
  CO_RETURN_ON_ERROR(key.validate());
  // 保留配置持有者直到单项事务及其重试结束。
  auto &config = **configResult;

  // 将单键巡检参数包装成事务框架可按下标访问的请求。
  struct InspectReq {
    // 持有键的副本，重试时沿用同一逻辑键和根键。
    KvBlobKey key;
    // 仅控制是否追加 EC 探测，CR 侧的三类块始终读取。
    bool includeECFragments;
  };
  // 请求对象留在协程帧中，供下方单元素视图借用。
  InspectReq req{key, includeECFragments};

  // 按巡检策略解析 CR 链表，用 timeout_us 限制事务重试时间。
  auto results = co_await startTransactions<InspectReq, KvBlobInspectResult>(
      // 只提交一项，因此完成后从下标零取结果。
      std::span<InspectReq>{&req, 1},
      [this, &table](KvExecutionContextWrapper &context, InspectReq &r) -> CoTask<Result<KvBlobInspectResult>> {
        // 每次事务执行都重新读 CR 状态，再据此决定是否访问分片。
        co_return co_await inspectImpl(context, table, r.key, r.includeECFragments);
      },
      // 将键写入事务描述，失败时可定位被巡检对象。
      [](const InspectReq &r) { return fmt::format("inspect {}", r.key); },
      config,
      KvApiType::kInspect,
      timeout_us);

  // 选链、同链读取或解析 EC 组失败时返回事务错误，单片读失败则留在分片状态中。
  CO_RETURN_ON_ERROR(results[0]);
  // 转移巡检结果，保留各类块独立的缺失状态。
  co_return std::move(*results[0]);
}

// 巡检按实际读到的元数据查看布局，不套用普通读在回滚期间隐藏显式 EC 组的规则。
CoTryTask<KvBlobInspectResult> KvCacheClient::inspectImpl(KvExecutionContextWrapper &context,
                                                          const std::string &table,
                                                          const KvBlobKey &key,
                                                          bool includeECFragments) {
  // 使用本次事务绑定的配置，避免重试过程中切换选链规则。
  const auto &config = context.config;
  // 表名隔离相同逻辑键，物理键随后用于构造各类块号。
  auto physicalKey = makePhysicalKey(table, key.key);
  // 由表的映射器结合键和事务持有的链表选出 CR 链。
  auto crChainResult = getCRChain(table, key, config, *context.crChains);
  // 无法定位 CR 链时不能据此推断对象缺失。
  CO_RETURN_ON_ERROR(crChainResult);
  // 保存实际探测链号，元数据不存在时仍可向调用者报告位置。
  auto crChainId = crChainResult->chainId;
  // 先生成统一的对象标识，读块时再替换类型前缀。
  auto blobId = blobKeyToChunkId(physicalKey);

  // Read all CR-layer chunks: Meta + Data + GC.
  // direct_write_ec_threshold can be configured to 0, which would make allocate(0) fail and break
  // inspection of every blob; use a sane floor for the DataChunk probe buffer (the value is just a
  // fallback — any reasonable non-zero size works, a CR DataChunk larger than the buffer is not
  // expected when the threshold is 0). A zero-length blob simply reports dataResult == nullopt
  // (no DataChunk), which is the correct diagnostic.
  // 数据探测至少申请 4096 字节，兼容直接写 EC 阈值为零的表。
  constexpr uint64_t kInspectMinDataProbeSize = 4096;
  // 阈值更大时按阈值申请，缓冲区要跨越同链读取的等待点。
  auto dataBuf = net::RDMABuf::allocate(std::max<uint64_t>(config.direct_write_ec_threshold, kInspectMinDataProbeSize));
  // 同一次 multiRead 请求元数据、数据和回收记录，便于发现残留块。
  auto crResult = co_await readCR(context, crChainId, blobId, key, kReadMeta | kReadData | kReadGc, dataBuf);
  // readCR 允许缺块，但 EC 元数据与 CR 数据块共存或 CR 两块版本不符都会使本次巡检失败。
  CO_RETURN_ON_ERROR(crResult);

  // 先填充 CR 观察结果，未要求分片详情时即可直接返回。
  KvBlobInspectResult result;
  // 即便三个块都缺失也保留本次查询的链号。
  result.crChainId = crChainId;
  // 元数据决定对象是否可见及应采用哪种存储布局。
  result.meta = std::move(crResult->meta);
  // 单独保留数据读结果，零长度对象允许没有数据块。
  result.dataResult = std::move(crResult->dataResult);
  // 即便元数据已删除，仍可看到尚未回收的分片记录。
  result.gcInfo = std::move(crResult->gcInfo);

  // If blob exists, is EC, and caller wants fragment detail — probe each EC chain
  // 只有可见的 EC 对象且调用方要求详情时才增加跨链读取。
  if (result.meta && result.meta->storageType == StorageType::EC && includeECFragments) {
    // 隐式组从映射合成，多个显式组中随机选一个，缺省组版本沿用元数据版本。
    auto ecGroupResult = resolveReadEcGroup(crChainId, *result.meta);
    // 组布局无法解析时终止巡检，避免把路由错误误报为分片全缺。
    CO_RETURN_ON_ERROR(ecGroupResult);
    // 解析结果同时持有组描述和按分片顺序访问的链视图。
    auto &ecGroup = *ecGroupResult;

    // 对象字节数除以数据片数后向上取整，数据片和校验片都按这个字节数请求。
    auto fragmentLen = result.meta->fragmentLength(ecGroup.group.ecDataFragments);

    // Read all EC fragments in parallel (no data buffer needed, just check existence)
    // 各链读操作独立保存状态，批读完成后仍需逐项检查。
    std::vector<ReadIO> reads;
    // 为数据片与校验片一次留足位置。
    reads.reserve(ecGroup.size());
    // 按组内顺序构造请求，使下标能直接对应返回的分片状态。
    for (size_t i = 0; i < ecGroup.size(); i++) {
      // Read with length=0 just to probe existence and get etag — use small inline read
      // 此处实际把 fragmentLen 传给底层读请求，两个空指针表示未提供外部缓冲区。
      reads.push_back(context.createGet(ecGroup[i], blobId, KvECFragmentChunk, fragmentLen, nullptr, nullptr));
    }

    // 等待整批分片读返回，链不可用时允许快速失败并在下方逐片归类。
    co_await context.batchRead({reads.begin(), reads.end()}, true, context.ioTagCache.inspectEC);

    // 为每个探测位置保留一个结果，包括缺片和读取失败的位置。
    result.ecFragments.reserve(ecGroup.size());
    // 逐片汇总本组选定链的读结果，单片失败不会触发换组、重建或整笔巡检重试。
    for (size_t i = 0; i < ecGroup.size(); i++) {
      // 每片独立初始化，失败时不会沿用前一片的版本。
      KvBlobInspectResult::ECFragmentStatus status;
      // 记录组映射出的物理链，供管理端定位异常分片。
      status.chainId = ecGroup[i];
      // 以该读操作的状态判断是否取得可比较的版本。
      auto readStatus = reads[i].status();
      // 读成功只说明分片存在，仍需单独核对版本。
      if (readStatus) {
        // 即使版本过期也要向调用方显示分片存在。
        status.exists = true;
        // 保存实际版本，便于与当前组的期望值对照。
        status.etag = reads[i].result.etag;
        // Compare against the resolved group's etag (per-blob groups carry their own etag, falling
        // back to meta.etag when empty — see resolveReadEcGroup), not meta.etag directly.
        // 显式组可能拥有独立版本，直接比较对象版本会误报不一致。
        status.etagMatches = (reads[i].result.etag == ecGroup.group.etag);
      // 存储明确返回缺块时按缺片展示。
      } else if (readStatus.code() == StorageClientCode::kChunkNotFound) {
        // 未读到分片就没有可供比较的实际版本。
        status.exists = false;
      } else {
        // IO error — mark as not exists but log
        XLOGF(WARN, "inspect: failed to read EC fragment key={} chain={}: {}", key, ecGroup[i], readStatus);
        // 其他读错误也映射为不存在，调用方仅凭该字段无法区分故障与缺片。
        status.exists = false;
      }
      // 连同链号追加到结果，保持组内位置对应关系。
      result.ecFragments.push_back(std::move(status));
    }
  }

  // 将 CR 状态和可选的分片详情一并交给巡检事务。
  co_return std::move(result);
}

// ============================================================================
// getAllCRChainIds — get all CR chain IDs for a table
// ============================================================================

// 为管理端列举表和定位链提供配置所指版本的完整 CR 链列表。
Result<std::vector<flat::ChainId>> KvCacheClient::getAllCRChainIds(const std::string &table) {
  // 先查表配置以取得链表编号及版本。
  auto configResult = validateAndGetConfig(table);
  // 配置错误直接返回，避免被当成空链表。
  RETURN_ON_ERROR(configResult);
  // 在取路由期间持有已解析的表配置。
  auto &config = **configResult;

  // 持有当前路由快照，使下方借用的链表在复制完成前有效。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 版本为零时取当前快照中该编号的最新链表，非零版本缺失时不回退。
  auto chainTable = routing->raw()->getChainTable(config.cr_chain_table_id, config.cr_chain_table_version);
  // 当前路由未包含指定版本时无法枚举该表的链。
  if (!chainTable) {
    // 错误带上缺失的编号与版本，便于核对配置和路由。
    return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                        "CR chain table not found, tableId={} version={}",
                        config.cr_chain_table_id,
                        config.cr_chain_table_version);
  }

  // 复制链号向量，调用者无需继续持有路由快照。
  return chainTable->chains;
}

// ============================================================================
// getConfiguredTableNames — list all configured table names
// ============================================================================

// 从客户端已生效的配置枚举表名，存储上残留的未知表不会出现在这里。
std::vector<std::string> KvCacheClient::getConfiguredTableNames() const {
  // 原子加载生效配置的共享指针，配置切换后本次枚举仍持有原表集合。
  auto configs = getEffectiveConfig();
  // 默认返回空列表，也覆盖尚无生效配置的情况。
  std::vector<std::string> names;
  // 快照存在时才能访问表映射。
  if (configs) {
    // 按配置表数预留空间，避免逐个追加时扩容。
    names.reserve(configs->tables.size());
    // 只取映射的键，不解析各表的 CR 链。
    for (auto &[name, _] : configs->tables) {
      // 复制表名，使结果独立于配置快照的生命周期。
      names.push_back(name);
    }
  }
  // 保留映射的遍历顺序，未另行排序。
  return names;
}

}  // namespace hf3fs::kvcache
