#include "client/kvcache/KvCacheClient.h"

#include <algorithm>
#include <fmt/format.h>
#include <folly/Random.h>
#include <folly/container/Enumerate.h>
#include <folly/logging/xlog.h>
#include <limits>

#include "client/kvcache/KvCacheBlobMeta.h"
#include "client/storage/blob/Blob.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "erasure_coding/IsalErasureCodeHelper.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/Common.h"

namespace hf3fs::kvcache {

// ============================================================================
// startTransactions machinery — non-templated helpers kept out of the template body
// ============================================================================

// 为批量事务选择重试配置，并指明入口是否需要按键定位 CR 链。
KvCacheClient::ApiTxnPolicy KvCacheClient::txnPolicyForApi(KvApiType apiType) const {
  // 默认不覆盖重试参数，也不要求调用方加载 CR 链表。
  ApiTxnPolicy policy;
  // 同一批操作共用一种接口策略，具体的表配置由 startTransactions 另行传入。
  switch (apiType) {
    // 仅经过事务框架的元数据检查走这里，快速检查自行构造读选项。
    case KvApiType::kCheck:
      // metaOnly read: gentler check-specific read/txn retries.
      // 借用检查专用的读重试配置，供单次存储读取失败时使用。
      policy.readRetryOverride = std::cref(kvConfig_.check_read_retry());
      // 整笔检查事务重跑另用一组等待和时限参数。
      policy.txnRetryOverride = std::cref(kvConfig_.check_txn_retry());
      // 继续采用普通读的附带写策略和按键选链规则。
      [[fallthrough]];
    // 完整读取沿用常规读和事务预算，只调整读过程中触发的写入。
    case KvApiType::kRead:
      // Read-path side-effect writes (reconstruct-on-read, access-ts, cleanup) use a gentler retry.
      // 修复分片等附带写入有独立的重试配置，避免直接套用普通写请求的预算。
      policy.writeRetryOverride = std::cref(kvConfig_.read_side_effect_write_retry());
      // 读元数据前需要从表布局和键算出所在的 CR 链。
      policy.resolveCrChains = true;
      break;
    // 写入用链号定位元数据，还会将链表下标传给显式组分配器。
    case KvApiType::kWrite:
    // 强制删除按键读取当前元数据，先检查是否允许删除。
    case KvApiType::kRemoveForce:
    // 已注册表的条件删除整批加载链表，只有未指定链的目标才按键选链。
    case KvApiType::kRemoveCond:
    // 迁移先按键找到旧元数据，再据此解析原分片组。
    case KvApiType::kMigrate:
    // 布局检查从 CR 链探查元数据和数据块，再决定是否检查分片。
    case KvApiType::kInspect:
      // 入口还会检查调用方的选链开关，未知表的显式链条件删除会跳过查表。
      policy.resolveCrChains = true;  // key→chain paths; default retry profiles
      break;
    // 列举、回收等操作直接携带链号，保留默认策略即可。
    default:
      break;  // chain-explicit paths (list/GC/inject): no CR-chain resolution, default retries
  }
  // 返回的覆盖项引用客户端配置，供本批次立即合并。
  return policy;
}

// 将接口策略、读校验开关和可选的微秒时限合成批内各事务共用的选项。
txn::TransactionOptions KvCacheClient::buildTxnOptions(const ApiTxnPolicy &policy,
                                                       bool enableChecksumOnRead,
                                                       std::optional<uint64_t> timeout_us) const {
  // 每层只从 KVCache 的重试配置复制三项时长，永久错误重试等开关由存储层合并。
  txn::TransactionOptions txnOptions;

  // Merge each retry profile's override (if any) over the KvCacheClientConfig default.
  // 有专用策略时用常规事务参数补齐其中为零的时长，否则直接取常规配置。
  auto txnRetry =
      policy.txnRetryOverride ? kvConfig_.txn_retry().mergeWith(policy.txnRetryOverride->get()) : kvConfig_.txn_retry();
  // 首轮从这个间隔起步，重试前只等待扣除本轮执行耗时后剩下的部分。
  txnOptions.retry().set_init_wait_time(txnRetry.init_wait_time());
  // 限制单次退避的长度，防止后续等待持续增长。
  txnOptions.retry().set_max_wait_time(txnRetry.max_wait_time());
  // batchTransaction 为整批事务共用一个重试窗口，每轮只重跑仍可重试的失败项。
  txnOptions.retry().set_max_retry_time(txnRetry.max_retry_time());
  // 检查请求可覆盖底层读重试，普通读取直接继承客户端的读配置。
  auto readRetry = policy.readRetryOverride ? kvConfig_.read_retry().mergeWith(policy.readRetryOverride->get())
                                            : kvConfig_.read_retry();
  // 为读操作单独设置初始等待，读失败可以先在本层重试。
  txnOptions.read().retry().set_init_wait_time(readRetry.init_wait_time());
  // 读操作每轮退避受读配置的上限约束。
  txnOptions.read().retry().set_max_wait_time(readRetry.max_wait_time());
  // 限制底层读的累计重试时间，外层事务另有预算。
  txnOptions.read().retry().set_max_retry_time(readRetry.max_retry_time());
  // 读路径有附带写策略时按字段合并，其余写入使用常规写配置。
  auto writeRetry = policy.writeRetryOverride ? kvConfig_.write_retry().mergeWith(policy.writeRetryOverride->get())
                                              : kvConfig_.write_retry();
  // 写操作从合并后的初始间隔开始退避。
  txnOptions.write().retry().set_init_wait_time(writeRetry.init_wait_time());
  // 单次写重试的等待上限独立于读操作。
  txnOptions.write().retry().set_max_wait_time(writeRetry.max_wait_time());
  // 这里设置单次写调用的重试预算，外层事务重跑时会重新计时。
  txnOptions.write().retry().set_max_retry_time(writeRetry.max_retry_time());

  // Per-call timeout_us is a hard cap on all max_retry_time values.
  // 正值分别限制三处 max_retry_time，不设统一取消时间，传零或省略则保留配置值。
  if (timeout_us.has_value() && *timeout_us > 0) {
    // 入参以微秒计，存储层按毫秒构造退避器，若总预算小于单轮上限则上调到该上限。
    auto cap = Duration(std::chrono::microseconds(*timeout_us));
    // 事务预算为零时先取存储默认值，再与本次上限取小。
    txnOptions.retry().set_max_retry_time(capRetryDuration(txnOptions.retry().max_retry_time(), cap));
    // 底层读也单独取较短的预算，避免单次读取沿用更长的默认时限。
    txnOptions.read().retry().set_max_retry_time(capRetryDuration(txnOptions.read().retry().max_retry_time(), cap));
    // 读中触发的写入和普通写入都应用同一调用上限。
    txnOptions.write().retry().set_max_retry_time(capRetryDuration(txnOptions.write().retry().max_retry_time(), cap));
  }

  // 读和检查由表配置决定是否校验，其他事务的入口传入真值。
  txnOptions.read().set_enableChecksum(enableChecksumOnRead);
  // 即使关闭读校验，写操作仍启用校验。
  txnOptions.write().set_enableChecksum(true);
  // 这些选项随后同时传给各操作上下文和批量事务调度器。
  return txnOptions;
}

// ============================================================================
// createChainMapper — factory for KvChainMapper by name
// ============================================================================

// 按表中记录的算法名构造选链器，读写必须使用一致的键到链映射。
Result<std::shared_ptr<KvChainMapper>> KvCacheClient::createChainMapper(const std::string &name) {
  // 第一版在整张链表中选树起点，再加键偏移并按表长回绕。
  if (name == "hash_v1") {
    // 此算法允许树覆盖的链跨过链表末尾。
    return std::make_shared<HashV1ChainMapper>();
  }
  // 第二版先将链表等分，根键决定分区，数据键决定区内偏移。
  if (name == "hash_v2") {
    // 两次哈希都使用种子零，链数必须能整分为固定宽度的分区。
    return std::make_shared<HashV2ChainMapper>();
  }
  // 第三版保持根键的分区算法，改用种子一计算数据键偏移。
  if (name == "hash_v3") {
    // 跨分区分散 EC 组的表在配置校验时要求使用这一版。
    return std::make_shared<HashV3ChainMapper>();
  }
  // 文件布局按根键选分区和起始位置，再用深度推进区内位置。
  if (name == "file_layout_v1") {
    // 同一根下相邻深度沿分区中的链轮转。
    return std::make_shared<FileLayoutV1ChainMapper>();
  }
  // 未知算法无法复现已有数据的位置，交给配置重建方拒绝整份候选配置。
  return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "unknown chain_mapper: {}", name);
}

// ============================================================================
// Constructor / Destructor
// ============================================================================

// 构造时只绑定外部依赖，调用方须让管理客户端和两份配置覆盖本对象的使用期。
KvCacheClient::KvCacheClient(const KvCacheClientConfig &config,
                             const StorageClient::Config &storageConfig,
                             hf3fs::client::ICommonMgmtdClient &mgmtdClient)
    // 后续通过同一个管理客户端获取路由并注册、撤销监听。
    : mgmtdClient_(mgmtdClient),
      // 随机标识同时用于底层存储客户端和本实例的监听名称。
      clientId_(ClientId::random()),
      // 保留配置引用以接收热更新，实际供请求查表的快照在启动时生成。
      kvConfig_(config),
      // 事务客户端和重试时长回退都要读取这份存储配置。
      storageConfig_(storageConfig) {}

// 默认析构没有调用 stop，持有者需提前注销捕获本对象的路由回调。
KvCacheClient::~KvCacheClient() = default;

// 在管理客户端已有首份路由后启动事务层，建立初始映射和表快照并订阅后续变化。
Result<Void> KvCacheClient::start(folly::Executor::KeepAlive<> executor) {
  // 本实例独占事务客户端，各表共用它访问存储。
  txnClient_ = std::make_unique<txn::StorageClientTxn>(clientId_, storageConfig_, mgmtdClient_);
  // 底层启动失败立即返回并保留 txnClient_，此时尚未注册缓存层的两个回调。
  RETURN_ON_ERROR(txnClient_->start(executor));

  // 底层启动已检查首份路由并安装自己的刷新监听，可从这里取得当前版本。
  auto routingInfo = txnClient_->getCurrentRoutingInfo();
  // 先展开隐式选组索引，映射创建返回错误时这里只清空索引并继续启动。
  updateCrEcMapping(routingInfo);

  // 表配置中的跨分区布局需要查询已启动的事务客户端所持路由。
  auto configResult = rebuildResolvedTableConfigs();
  // 首次重建报错时只拆除已启动的事务层，上一步发布的映射仍留在本对象中。
  if (!configResult) {
    // 先注销存储层监听并等待其消息收发线程退出。
    txnClient_->stop();
    // 释放已停止的事务客户端，后续 stop 会跳过这一层。
    txnClient_.reset();
    // 把具体的表配置或路由错误交还给启动方。
    return makeError(configResult.error());
  }

  // 管理客户端按名称顺序通知，存储层先检查路由版本，带后缀的回调再检查映射，两者分开发布。
  auto listenerName = fmt::to_string(clientId_) + "kvCacheUpdateCrEcMapping";
  // 注册只插入回调，不回放当前路由，初次取路由到注册之间已分发的变化要等下次通知才能补上。
  bool ok = mgmtdClient_.addRoutingInfoListener(listenerName, [this](auto &&ri) {
    // 管理客户端持监听表读锁分发新路由，直接用通知携带的版本重建索引。
    updateCrEcMapping(std::forward<decltype(ri)>(ri));
  });
  // 名称冲突会触发致命日志，启动函数没有为此提供可恢复的错误返回。
  XLOGF_IF(FATAL, !ok, "Failed to add routing info listener {}", listenerName);

  // 配置节持锁同步调用此回调，守卫负责注销，回调没有向配置更新方返回错误的通道。
  onConfigUpdated_ = kvConfig_.addCallbackGuard([this]() {
    // 每次从当前配置重建全部表，路由通知本身只负责更新映射。
    auto result = rebuildResolvedTableConfigs();
    // 重建失败保留旧表快照，不回滚已写入的原始配置，路由恢复也不会自动重试本次配置更新。
    if (!result) {
      XLOGF(DFATAL,
            "Rejected KvCache config update; keeping the previous effective table snapshot. "
            "Fix the invalid configuration before retrying: {}",
            result.error());
    }
  });

  // 到这里初始表已发布且两个回调已注册，隐式映射是否可用仍由选组时检查。
  return Void{};
}

// 此处不等待业务请求退出，调用方须先结束在途读写，并保留管理客户端供两层监听注销。
void KvCacheClient::stop() {
  // 销毁守卫时用配置更新所用的同一把锁移除回调，避免清空快照后又被它发布。
  onConfigUpdated_.reset();
  // 后续查表将返回未初始化，已取得的共享表对象仍由使用者持有。
  effectiveConfig_.store(nullptr);
  // 尚未创建或已经释放事务客户端时无需再次拆除监听和存储资源。
  if (txnClient_) {
    // 管理客户端用写锁删除同名监听，须等持读锁的路由分发结束。
    mgmtdClient_.removeRoutingInfoListener(fmt::to_string(clientId_) + "kvCacheUpdateCrEcMapping");
    // 先停止底层客户端自己的路由监听和消息收发，再释放其对象。
    txnClient_->stop();
    // 清空所有权，使重复调用 stop 时跳过已关闭的事务层。
    txnClient_.reset();
  }
}

// ============================================================================
// Chain mapping helpers
// Ref: blob CrEcMapping in blob/StorageClientBlobImpl.h
// ============================================================================

// 将键交给表选定的算法，返回链表下标和实际链号供不同阶段使用。
Result<CrChainSelection> KvCacheClient::getCRChain(const std::string &table,
                                                   const KvBlobKey &key,
                                                   const ResolvedTableConfig &config,
                                                   const std::vector<flat::ChainId> &crChains) {
  // 调用方持有链数组所属路由，显式分配用表内下标，访问元数据和查隐式映射用链号。
  return config.chain_mapper->getCRChain(table, key, crChains, config.chains_per_tree);
}

// 将组描述解析为持有路由的链视图，读写可按分片序号直接索引。
Result<KvCacheClient::ECChainsView> KvCacheClient::resolveEcGroupChains(const KvCacheEcGroup &g) {
  // 先拓宽再相加，数据片和校验片各占一条链。
  auto total = static_cast<uint32_t>(g.ecDataFragments) + g.ecParityFragments;
  // 空组没有可访问的链，视图按片号轮转时也无法用零作除数。
  if (total == 0) {
    // 已形成的组描述违反布局约束，按内部错误返回。
    return makeError(StorageClientCode::kFoundBug, "EC group has zero fragments");
  }
  // 写入和迁移重试复用已选组号和版本，每轮重新取路由解析该版本的链。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 没有路由就无法把组号换成物理链号。
  if (!routing) {
    // 将路由未就绪与组描述本身有误区分开。
    return makeError(StorageClientCode::kRoutingError, "routing info not ready");
  }
  // ecChainStart = (k+m) * ecGroupId; no shuffle for kvcache. The k+m chains are the
  // contiguous slice [ecChainStart, ecChainStart+total) of the EC chain table.
  // Use 64-bit to guard against overflow of the uint32_t product.
  // 组号从零开始，先用宽整数计算组首位置以便检测乘积越界。
  auto ecChainStart = static_cast<uint64_t>(total) * g.ecGroupId.value;
  // 后续布局要求首下标能用无符号三十二位整数表示。
  if (ecChainStart > std::numeric_limits<uint32_t>::max()) {
    // 拒绝溢出的组号，避免截断后指向表内其他分片。
    return makeError(StorageClientCode::kFoundBug, "EC group ecChainStart overflow");
  }
  // 取出拥有链数组的原始路由，稍后将其所有权交给视图。
  auto raw = routing->raw();
  // 按组内的表号和版本查找，版本零由路由层解释为最新版本。
  auto *chainTable =
      raw->getChainTable(flat::ChainTableId(g.ecChainTable.value), flat::ChainTableVersion(g.ecChainTableVer.value));
  // 当前路由缺少目标版本时不能改用其他版本的链。
  if (!chainTable) {
    // 让调用方看到缺失的表号和版本，停止本次链解析。
    return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                        "EC chain table {}@{} not found",
                        g.ecChainTable.value,
                        g.ecChainTableVer.value);
  }
  // 组末尾允许恰好落在表尾，超出则连一个完整的分片集合也取不到。
  if (ecChainStart + total > chainTable->chains.size()) {
    // 报告越界的半开区间，禁止用残缺的组构造视图。
    return MAKE_ERROR_F(StorageClientCode::kFoundBug,
                        "EC group slice [{},{}) out of chain table {}@{} size {}",
                        ecChainStart,
                        ecChainStart + total,
                        g.ecChainTable.value,
                        g.ecChainTableVer.value,
                        chainTable->chains.size());
  }
  // Pre-rotate by ecOffset via the view's operator[] (no copy). GC path (etag-based CAS) is
  // unaffected by order; read/write rely on this.
  // 视图持有路由的共享引用，路由刷新后旧切片仍可跨协程挂起点使用。
  return ECChainsView{std::move(raw),
                      // 只借用这一组连续的链号，避免逐次复制整段链表。
                      std::span<const flat::ChainId>(chainTable->chains.data() + ecChainStart, total),
                      // 索引时将分片序号加上写入偏移再按组宽回绕。
                      g.ecOffset};
}

// 把实际链视图与原组的编码参数、版本标签一起交给读写方。
Result<KvCacheClient::ResolvedEcGroup> KvCacheClient::resolveEcGroup(KvCacheEcGroup group) {
  // 先在组描述仍完整时查表并验证切片。
  auto chains = resolveEcGroupChains(group);
  // 解析失败直接传播，避免调用方拿到缺少物理链的组。
  RETURN_ON_ERROR(chains);
  // 同时移交路由引用和组描述，后续解码可从同一组取得分片参数。
  return ResolvedEcGroup{std::move(*chains), std::move(group)};
}

// 根据路由提供的位置和调用方指定的编码布局补出未显式记录的组。
Result<KvCacheEcGroup> KvCacheClient::synthesizeImplicitEcGroup(const CrEcMapping::MappingInfo &info,
                                                                uint8_t dataFragments,
                                                                EncodingType encoding,
                                                                uint8_t ecOffset) {
  // 隐式组占用的链总数由映射决定，读取时数据片数可以取自旧元数据。
  auto groupSize = info.encodingArgs.dataFragments + info.encodingArgs.parityFragments;
  // 零宽映射无法承载隐式分片。
  if (groupSize == 0) {
    // 将无可用链的映射作为路由错误交回选组方。
    return makeError(StorageClientCode::kRoutingError, "implicit EC mapping has zero chains");
  }
  // 数据片不能多于可用链，否则计算校验片数会得到负值。
  if (dataFragments > groupSize) {
    // 保留请求的数据片数和映射宽度，便于定位二者不兼容的原因。
    return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                        "dataFragments({}) > mapping groupSize({})",
                        dataFragments,
                        groupSize);
  }
  // 构造临时组描述，读路径稍后再从元数据补齐版本标签。
  KvCacheEcGroup g;
  // 从 CR 链对应的映射取得存放分片的 EC 链表编号。
  g.ecChainTable = Varint32{info.ecTableId.toUnderType()};
  // 同时携带映射引用的表版本，供实际解析链号时查询。
  g.ecChainTableVer = Varint32{info.ecTableVersion.toUnderType()};
  // 用调用方选定的数据片数决定恢复数据所需的分片数量。
  g.ecDataFragments = dataFragments;
  // 剩余链全部用于校验片，使组宽与映射保持一致。
  g.ecParityFragments = static_cast<uint8_t>(groupSize - dataFragments);
  // 组号来自 CR 链在映射表中的分组位置。
  g.ecGroupId = Varint32{info.ecGroupId};
  // 保存分片零在组内的起始位置，使读写的轮转顺序一致。
  g.ecOffset = ecOffset;
  // 解码时需要与写入时相同的编码算法。
  g.ecEncoding = encoding;
  // 返回布局描述，实际链表是否存在留给解析阶段检查。
  return g;
}

// 为本次读取选一个 EC 组并补齐校验分片版本所需的标签。
Result<KvCacheClient::ResolvedEcGroup> KvCacheClient::resolveReadEcGroup(flat::ChainId crChainId,
                                                                         const KvCacheBlobMeta &meta) {
  // Pick one EC group for read (load balancing). No cross-group fallback — a failed group falls
  // through to the existing full-scan / reconstruct path. An empty ec_groups means an implicit group,
  // synthesized from the global CrEcMapping; explicit ec_groups are indexed in place (no vector copy).
  // 在局部副本上补标签，避免修改读取到的元数据。
  KvCacheEcGroup g;
  // 没有显式组列表时，只有 EC 对象才需要按 CR 链反查分片位置。
  if (meta.ec_groups.empty()) {
    // 普通 CR 数据没有可供解码的隐式组。
    if (meta.storageType != StorageType::EC) {
      // 拒绝把非 EC 对象误送入隐式分片读取流程。
      return makeError(StorageClientCode::kInvalidArg, "blob is not EC, no EC groups to resolve");
    }
    // 从映射取组位置，从已提交的元数据恢复原始分片布局。
    auto synthesized = buildImplicitEcGroup(crChainId, &meta);
    // 缺失映射或布局不兼容时终止本次解析。
    RETURN_ON_ERROR(synthesized);
    // 后续对合成组和显式组共用相同的标签补齐与查表流程。
    g = std::move(*synthesized);
  } else {
    // 多组时在已记录的组中随机选一组，单组固定取首项。
    auto groupIdx = meta.ec_groups.size() > 1 ? folly::Random::rand32((uint32_t)meta.ec_groups.size()) : 0;
    // 只拷贝选中项，本次解析失败不会遍历其他组重试。
    g = meta.ec_groups[groupIdx];
  }
  // The synthesized implicit group has no etag of its own, and older committed groups may not carry
  // one; fall back to the blob's meta.etag so the read path always has the etag to verify fragments.
  // 优先沿用组自己的标签，缺失时以对象标签验证分片归属。
  if (g.etag.empty()) g.etag = meta.etag;
  // 解析失败时 readEC 尚未发出分片读，只有定位成功后才可能在同组追加扫描。
  return resolveEcGroup(std::move(g));
}

// 为选中逐对象布局的写入或迁移确定组号与轮转偏移，供后续写入元数据。
Result<KvCacheEcGroup> KvCacheClient::allocatePerBlobEcGroup(const ResolvedTableConfig &config,
                                                             const std::string &key,
                                                             uint32_t crChainIdx,
                                                             uint32_t ecOffsetSeed) {
  // 禁用、降级或回滚后表快照中都可能没有分配器。
  if (!config.per_blob_ec_group) {
    // 调用方已选择显式分配，此处不能擅自改写为隐式组。
    return makeError(StorageClientCode::kInvalidArg, "per_blob_ec_group allocator not configured");
  }
  // 本次选择只使用请求持有的表配置，避免中途混入热更新参数。
  const auto &pb = *config.per_blob_ec_group;
  // 显式分片的目标表独立于保存元数据的 CR 表。
  auto chainTableId = pb.chain_table_id;
  // 记录选组所依据的版本，后续读取无需依赖届时的分配配置。
  auto chainTableVersion = pb.chain_table_version;
  // 数据片数决定需要编码的数据分段数。
  auto k = pb.data_fragments;
  // 校验片也要占用独立的分片链。
  auto m = pb.parity_fragments;
  // 用组宽计算可容纳的完整组数及组内偏移。
  auto total = static_cast<uint32_t>(k) + m;
  // 先排除零宽布局，保护下方的除法和取模。
  if (total == 0) {
    // 这里的组宽来自分配配置，按无效参数退回。
    return makeError(StorageClientCode::kInvalidArg, "data_fragments + parity_fragments == 0");
  }

  // 从当前路由核实配置所指的 EC 表容量。
  auto routing = txnClient_->getCurrentRoutingInfo();
  // 路由未就绪时没有可靠的组数可供选择。
  if (!routing) {
    // 将路由错误交给写入或迁移方，当前尚未分配组号。
    return makeError(StorageClientCode::kRoutingError, "routing info not ready");
  }
  // 以分配器指定的表号和版本查找实际链数组。
  auto *chainTable = routing->raw()->getChainTable(chainTableId, chainTableVersion);
  // 目标版本缺失时无法保证记录的布局可以再次解析。
  if (!chainTable) {
    // 返回缺失的表标识，禁止在其他表中临时选组。
    return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                        "EC chain table not found, tableId={} version={}",
                        chainTableId,
                        chainTableVersion);
  }
  // 整除只计入完整的组，表尾不足一组的链不参与分配。
  auto numGroups = static_cast<uint32_t>(chainTable->chains.size() / total);
  // 一个完整组也放不下时随机和确定性分配都无法工作。
  if (numGroups == 0) {
    // 报告实有链数和所需组宽，交由调用方处理容量不足。
    return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                        "EC chain table has {} chains, need at least {} for k={} m={}",
                        chainTable->chains.size(),
                        total,
                        k,
                        m);
  }

  // F=1 keeps the existing CR-group mapping. F>1 hashes the key within a fixed pool of
  // adjacent partitions, preserving the local group offset. Random selection is testing-only.
  // 两种分配方式最终都记录从零开始的物理组号。
  uint32_t ecGroupId;
  // 随机模式跳过按 CR 下标分组的计算。
  if (pb.random_group_id) {
    // 仅在完整组中抽取，写路径将选出的组缓存到写上下文供重试复用。
    ecGroupId = folly::Random::rand32(numGroups);
  } else {
    // 确定性模式按每组包含的 CR 链数把链表下标换成组号。
    auto crGroupSize = pb.cr_group_size;  // validated > 0 at config time for deterministic mode
    // 防止绕过配置校验的调用传入零除数。
    if (crGroupSize == 0) {
      // 组宽无效时拒绝选组，避免不同请求采用不一致的布局。
      return makeError(StorageClientCode::kInvalidArg, "per_blob_ec_group cr_group_size must be > 0");
    }
    // 分散因子为一时直接按下标分组，否则在相邻分区中保持分区内组号不变。
    auto group = selectPerBlobEcGroup(config.table_name,
                                      // 跨分区时用表名和逻辑键组成物理键再哈希。
                                      key,
                                      // 传入 CR 链在表内的位置，链号本身不表示排列顺序。
                                      crChainIdx,
                                      // 每棵树的链数决定分区宽度。
                                      config.chains_per_tree,
                                      // 每组的 CR 链数决定一个分区可划分多少组。
                                      crGroupSize,
                                      // 分散因子限定每次哈希可选择的相邻分区数。
                                      pb.ec_spread_factor);
    // 传播分区无法整分或组号溢出等错误。
    RETURN_ON_ERROR(group);
    // 计算出的逻辑位置还需与实际 EC 表容量核对。
    auto groupIdx = *group;
    // 组号达到完整组数就已越界，不能靠取模把请求挪到其他组。
    if (groupIdx >= numGroups) {
      // 将位置和容量不匹配报告为路由错误。
      return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                          "EC group index {} (crChainIdx={}, cr_group_size={}) >= per-blob EC table groups {} "
                          "(EC table too small for k={} m={})",
                          groupIdx,
                          crChainIdx,
                          crGroupSize,
                          numGroups,
                          k,
                          m);
    }
    // 只有通过容量校验的组号才能写入布局描述。
    ecGroupId = groupIdx;
  }

  // 返回可记录在对象元数据中的显式布局，此时尚未向分片链发起写入。
  return KvCacheEcGroup{
      // 将强类型表号转换为组描述使用的变长整数。
      .ecChainTable = Varint32{chainTableId.toUnderType()},
      // 固定选组时使用的版本，后续更新分配器不会改动这份描述。
      .ecChainTableVer = Varint32{chainTableVersion.toUnderType()},
      // 读方用数据片数计算每片长度。
      .ecDataFragments = k,
      // 保存校验片数以便读方还原整组宽度。
      .ecParityFragments = m,
      // 将分配结果留给后续查表和垃圾回收使用。
      .ecGroupId = Varint32{ecGroupId},
      // 用写上下文的种子在组内轮转，重试复用相同的分片顺序。
      .ecOffset = static_cast<uint8_t>(ecOffsetSeed % total),
      // 记录本次使用的编码算法，供读方选择解码器。
      .ecEncoding = pb.encoding_type,
  };
}

// 按实际 CR 链号反查隐式组，是否传入元数据决定采用历史布局还是当前编码参数。
Result<KvCacheEcGroup> KvCacheClient::buildImplicitEcGroup(flat::ChainId crChainId,
                                                           const KvCacheBlobMeta *meta,
                                                           uint32_t ecOffsetSeed) {
  // 原子取得共享快照，路由回调换掉索引后本次查找的迭代器仍然有效。
  auto mapping = crEcMapping_.load();
  // 映射尚未建立或上次重建失败时没有可用索引。
  if (!mapping) {
    // 此处只返回路由错误，事务重试可重新查索引，但不会因这个错误主动刷新路由。
    return makeError(StorageClientCode::kRoutingError, "crEcMapping not initialized");
  }
  // 索引按链号组织，调用方无需再次持有 CR 表下标。
  auto it = mapping->chainsMapping.find(crChainId);
  // 快照存在也可能没有覆盖这条 CR 链。
  if (it == mapping->chainsMapping.end()) {
    // 返回缺失的链号，避免把未知链默认分配到第零组。
    return MAKE_ERROR_F(StorageClientCode::kRoutingError, "no EC mapping for CR chain {}", crChainId);
  }
  // 读取已提交数据时必须复现原写入的分片参数，忽略新传入的种子。
  if (meta) {
    // Read: reproduce the exact layout the blob was written with (persisted in meta.implicit*).
    // 映射只提供当前位置和总宽度，具体解码布局取自元数据。
    return synthesizeImplicitEcGroup(it->second,
                                     // 以写入时的数据片数还原校验片数。
                                     meta->implicitDataFragments,
                                     // 保留原编码算法，避免按当前配置误解码旧分片。
                                     meta->implicitEncoding,
                                     // 恢复分片序号到物理链的原始轮转顺序。
                                     meta->implicitEcOffset);
  }
  // Write/GC: derive k/encoding from the live mapping; ecOffset from the seed.
  // 新写入和隐式回收没有传入元数据，直接采用映射的编码参数。
  const auto &ea = it->second.encodingArgs;
  // 轮转范围覆盖数据片和校验片所在的全部链。
  auto totalFrags = static_cast<uint32_t>(ea.dataFragments) + ea.parityFragments;
  // 零宽时先避开取模并交给合成函数报错，回收默认种子为零且遍历整组。
  auto ecOffset = static_cast<uint8_t>(totalFrags > 0 ? ecOffsetSeed % totalFrags : 0);
  // 将当前编码参数和组内偏移组合成与读路径相同的组描述。
  return synthesizeImplicitEcGroup(it->second, ea.dataFragments, ea.encodingType, ecOffset);
}

// 为写入接管检查和分片条件更新解析隐式组实际覆盖的链。
Result<KvCacheClient::ResolvedEcGroup> KvCacheClient::resolveImplicitWriteEcGroup(flat::ChainId crChainId,
                                                                                  uint32_t ecOffsetSeed) {
  // 明确传空元数据，使用当前映射和本次写入的轮转种子。
  auto g = buildImplicitEcGroup(crChainId, /*meta=*/nullptr, ecOffsetSeed);
  // 合成失败时，接管检查按未能覆盖旧链处理，推算分片标签时则跳过这条线索。
  RETURN_ON_ERROR(g);
  // 解析出的链集合供覆盖判断和逐链匹配预期标签使用。
  return resolveEcGroup(std::move(*g));
}

// 启动和路由通知共用此入口，按需替换供隐式选组使用的索引。
void KvCacheClient::updateCrEcMapping(std::shared_ptr<const hf3fs::client::RoutingInfo> routing) {
  // 先持有已发布映射的共享引用，比较期间请求仍可读取它。
  auto mapping = crEcMapping_.load();
  // 只比较映射记录，复用索引依赖同一版本的 CR 链数组顺序不变。
  if (!mapping || mapping->needUpdate(routing->raw())) {
    // 用同一份原始路由展开全部映射，避免混用不同版本的链表。
    auto newMapping = CrEcMapping::create(routing->raw());
    // 只有整份索引创建成功才预热编码器并发布。
    if (newMapping) {
      // Pre-create IsalErasureCodeHelper instances for all encoding args in the mapping.
      // This avoids first-use latency on the encode/reconstruct hot path.
      // 每条 CR 链都带有编码参数，多条链可以命中同一缓存项。
      for (auto &[chainId, info] : (*newMapping)->chainsMapping) {
        // 编码器按算法和数据片、校验片数量缓存，首次未命中时创建。
        auto helper = erasure_coding::IsalErasureCodeHelper::getOrCreate(info.encodingArgs);
        // 预热失败只告警，实际读写仍会按需获取编码器并检查结果。
        if (!helper) {
          XLOGF(WARN, "failed to pre-create ISA-L helper for chain {}: {}", chainId, helper.error());
        }
      }
      // 原子替换完整索引，已持有旧快照的请求可继续完成查找。
      crEcMapping_.store(std::move(*newMapping));
    // 重建失败时不保留可能指向过期位置的旧索引。
    } else {
      XLOGF(CRITICAL, "failed to create kvcache cr ec mapping: {}", newMapping.error());
      // 新的隐式查找返回路由错误，下次收到新路由即重建，管理端回复路由未变时不会通知。
      crEcMapping_.store({});
    }
  }
}

// ============================================================================
// rebuildResolvedTableConfigs — rebuild cached table configs from kvConfig_
// ============================================================================

// 在独立候选快照中解析所有表，全部成功后再一次性切换请求可见的配置。
Result<Void> KvCacheClient::rebuildResolvedTableConfigs() {
  // 尚未发布的对象只由本次重建持有，任何早退都会丢弃本轮已解析的表。
  auto candidate = std::make_shared<EffectiveConfig>();
  // 记录全局写入宽限期，供未覆盖该值的表和按链回收共用。
  candidate->gc_mark_started_after = kvConfig_.gc_mark_started_after();
  // 保存可选的全局用户编号，未配置时不覆盖默认用户编号。
  candidate->uid = kvConfig_.uid();
  // 给元数据块和回收记录保留统一的大小上限。
  candidate->max_meta_chunk_size = kvConfig_.max_meta_chunk_size();
  // 全局读校验开关同时作为表配置和维护配置的默认值。
  candidate->enable_checksum_on_read = kvConfig_.enable_checksum_on_read();
  // 取出本轮需要完整解析的注册表集合。
  const auto &tables = kvConfig_.table_configs();

  // 逐表构造选链器、分片布局和操作参数，任何硬错误都会中断整轮发布。
  for (const auto &tc : tables) {
    // 名称既是请求查表的键，也是构造物理键时使用的前缀。
    const auto &tableName = tc.name();
    // 用独立对象收集本表的最终值，避免继承上一张表的覆盖项。
    ResolvedTableConfig resolved;

    // Chain mapper
    // 在加载时确定选链算法，后续每个键直接调用同一映射器。
    auto mapper = createChainMapper(tc.chain_mapper());
    // 无法识别的选链器会让该表的元数据定位失去依据。
    if (!mapper) {
      // 在算法错误外补上表名，便于定位阻止快照发布的配置。
      return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "table '{}': {}", tableName, mapper.error());
    }
    // 把选链器交给表对象，使用旧快照的请求也能继续调用原算法。
    resolved.chain_mapper = std::move(*mapper);
    // 显式组选取跨分区位置时用表名隔离不同表的同名键。
    resolved.table_name = tableName;
    // 保留与选链器对应的配置名称，查表方可同时取得算法名和实现。
    resolved.chain_mapper_name = tc.chain_mapper();

    // Use the per-table layout validated by ConfigBase.
    // 每棵树使用的链数限定键偏移范围，也是分区算法的分区宽度。
    resolved.chains_per_tree = tc.chains_per_tree();
    // 批量事务按这个表号取得保存元数据的 CR 链数组。
    resolved.cr_chain_table_id = tc.cr_chain_table_id();
    // 保存配置要求的版本，路由查表时版本零表示使用最新版本。
    resolved.cr_chain_table_version = tc.cr_chain_table_version();
    // Per-blob EC group allocator — populated only when the per-table allocator is enabled.
    // Disabled → nullopt → all writes implicit (decision short-circuits on has_value()).
    // 此处只读取本表的逐对象分配参数，尚未决定某个键是否命中。
    const auto &pb = tc.per_blob_ec_group();
    // 跨分区校验先于回滚开关，即使稍后要禁用分配器，这里的布局错误仍会阻止整份快照发布。
    if (pb.enabled() && pb.ec_spread_factor() > 1) {
      // 为本表的容量计算与前缀比较固定同一份路由。
      auto routing = txnClient_->getCurrentRoutingInfo();
      // 缺少路由无法证明分散布局可用，拒绝发布本轮配置。
      if (!routing) return makeError(StorageClientCode::kRoutingError, "EC spread: routing info not ready");
      // 后续两张表和映射记录都从同一原始快照读取。
      auto raw = routing->raw();
      // 按表配置固定的 CR 版本确定键可落入的分区范围。
      auto crTable = raw->getChainTable(tc.cr_chain_table_id(), tc.cr_chain_table_version());
      // 按分配器固定的 EC 版本核对分片链容量。
      auto ecTable = raw->getChainTable(pb.chain_table_id(), pb.chain_table_version());
      // 两端任一版本缺失都无法验证分区与分片组的对应关系。
      if (!crTable || !ecTable) {
        // 跨分区布局缺表属于硬错误，不走下方的隐式降级。
        return MAKE_ERROR_F(StorageClientCode::kRoutingError, "table '{}': EC spread chain table not found", tableName);
      }
      // CR 链总数同时决定分区总数和所需的 EC 组数。
      auto count = crTable->chains.size();
      // 每个分区覆盖一棵树允许使用的链数。
      auto stripe = tc.chains_per_tree();
      // 分区宽度和每组链数都是后续除数，必须先排除零值。
      if (stripe == 0 || pb.cr_group_size() == 0) {
        // 拒绝无法计算分区或组号的配置。
        return makeError(StorageClientCode::kInvalidArg, "EC spread requires non-zero stripe and CR group sizes");
      }
      // CR 表必须非空、可用三十二位下标表示且能划成完整分区。
      if (count == 0 || count > std::numeric_limits<uint32_t>::max() || count % stripe != 0 ||
          // 分区还须能按分散因子整分，防止最后一批键选到表外分区。
          (count / stripe) % pb.ec_spread_factor() != 0) {
        // 返回表名、链数和分散参数，指出无法整分的布局。
        return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                            "table '{}': CR chain count {} must be divisible by chains_per_tree {}, "
                            "and partition count must be divisible by ec_spread_factor {}",
                            tableName,
                            count,
                            stripe,
                            pb.ec_spread_factor());
      }
      // 每个 CR 组在目标表中需要一整组数据链和校验链。
      auto totalFragments = uint32_t(pb.data_fragments()) + pb.parity_fragments();
      // 要求 EC 表容量恰好等于 CR 组数乘以分片总数。
      if (ecTable->chains.size() != count / pb.cr_group_size() * totalFragments) {
        // 实有链数与布局推导值不符时拒绝本轮配置。
        return MAKE_ERROR_F(
            StorageClientCode::kInvalidArg,
            "table '{}': EC spread chain count {} != expected {} (CR count={}, stripe={}, R={}, k+m={})",
            tableName,
            ecTable->chains.size(),
            count / pb.cr_group_size() * totalFragments,
            count,
            stripe,
            pb.cr_group_size(),
            totalFragments);
      }
      // 容量相同仍可能链序不同，必须找到实际兼容的管理端映射。
      bool mappingMatches = false;
      // 遍历路由中的候选映射，任一条完整匹配即可接受本表。
      for (const auto &[id, mapping] : raw->crEcMappings) {
        // 先比对两端表号，版本差异留到下方按链前缀判断。
        if (mapping.crChainTableId != tc.cr_chain_table_id() || mapping.ecChainTableId != pb.chain_table_id() ||
            // 每组 CR 链数和数据片数必须与选组规则一致。
            mapping.crGroupSize != pb.cr_group_size() || mapping.encodingArgs.dataFragments != pb.data_fragments() ||
            // 校验片数不同会改变后续各组在表中的起点。
            mapping.encodingArgs.parityFragments != pb.parity_fragments() ||
            // 即使分片数相同也要求编码算法一致。
            mapping.encodingArgs.encodingType != pb.encoding_type())
          // 跳过参数不匹配的记录，继续查找其他映射。
          continue;
        // UpdateCrEcMapping expands tables without changing their existing prefixes.
        // A client pinned to the old versions remains valid after such an expansion.
        // 读取管理端映射实际引用的 CR 版本，它可能已在客户端固定版本上扩容。
        auto mappedCr = raw->getChainTable(mapping.crChainTableId, mapping.crChainTableVersion);
        // 同时取出映射引用的 EC 表，以核对已有分片的位置。
        auto mappedEc = raw->getChainTable(mapping.ecChainTableId, mapping.ecChainTableVersion);
        // 先确认两张表都存在且映射的 CR 表足够长，才能安全比较前缀。
        mappingMatches = mappedCr && mappedEc && mappedCr->chains.size() >= crTable->chains.size() &&
                         // 映射的 EC 表也必须容纳客户端固定版本的全部链。
                         mappedEc->chains.size() >= ecTable->chains.size() &&
                         // 逐位核对 CR 链号，保证旧下标仍指向原元数据链。
                         std::equal(crTable->chains.begin(), crTable->chains.end(), mappedCr->chains.begin()) &&
                         // 逐位核对 EC 链号，保证旧组号和偏移仍落在原分片链。
                         std::equal(ecTable->chains.begin(), ecTable->chains.end(), mappedEc->chains.begin());
        // 已找到同时保持两端前缀的映射，无需继续遍历。
        if (mappingMatches) break;
      }
      // 扫完整份路由仍无匹配时，不能仅凭容量正确就启用分散选组。
      if (!mappingMatches) {
        // 拒绝不兼容的表布局，热更新时旧表快照不受此次早退影响。
        return MAKE_ERROR_F(StorageClientCode::kInvalidArg,
                            "table '{}': EC spread must use the existing CR/EC mapping",
                            tableName);
      }
    }
    // Enabled but malformed → degrade to nullopt (implicit), don't silently allocate
    // into an invalid chain table or with a degenerate (k,m). chain_table_id/version
    // must be non-zero and k,m must each be > 1. Deterministic selection additionally
    // requires cr_group_size > 0 (random_group_id=true skips that requirement).
    // 启用分配器还要求明确的非零表号，避免写入无法定位的显式组。
    bool pbValid = pb.enabled() && pb.chain_table_id() != flat::ChainTableId(0) &&
                   // 版本必须固定，数据片数至少为二。
                   pb.chain_table_version() != flat::ChainTableVersion(0) && pb.data_fragments() > 1 &&
                   // 校验片数也至少为二，只有随机选组可以不提供 CR 组宽。
                   pb.parity_fragments() > 1 && (pb.random_group_id() || pb.cr_group_size() > 0);
    // 已启用但未通过基础检查时告警，前面已拒绝的跨分区错误不会走到这里。
    if (pb.enabled() && !pbValid) {
      XLOGF(WARN,
            "table '{}': per_blob_ec_group enabled but invalid "
            "(chain_table_id={}, chain_table_version={}, k={}, m={}, random_group_id={}, cr_group_size={}); "
            "falling back to implicit",
            tableName,
            pb.chain_table_id().toUnderType(),
            pb.chain_table_version().toUnderType(),
            pb.data_fragments(),
            pb.parity_fragments(),
            pb.random_group_id(),
            pb.cr_group_size());
    }
    // 仅把可用于分配的布局装入表快照。
    if (pbValid) {
      // 把分配所需参数一起固定，避免同一次选组混用不同配置。
      resolved.per_blob_ec_group = ResolvedPerBlobEcGroup{
          // 指定逐对象写入时承载分片的目标链表。
          .chain_table_id = pb.chain_table_id(),
          // 固定版本让读方能按写入时的表序解析组号。
          .chain_table_version = pb.chain_table_version(),
          // 数据片数决定分片长度及恢复所需的最少分片数。
          .data_fragments = pb.data_fragments(),
          // 校验片与数据片一起决定每组占用的链数。
          .parity_fragments = pb.parity_fragments(),
          // 所选算法会随显式组写入元数据。
          .encoding_type = pb.encoding_type(),
          // 第一层按根键哈希筛选整棵树，比例为一时全部通过。
          .root_ratio = pb.root_ratio(),
          // 第二层再按键筛选，比例为零时确定性选择不会命中显式布局。
          .key_ratio = pb.key_ratio(),
          // 这个开关只控制显式组号是否随机选取。
          .random_group_id = pb.random_group_id(),
          // 确定性选组用它将 CR 链下标折算成组号。
          .cr_group_size = pb.cr_group_size(),
          // 此开关随机决定是否采用显式布局，与随机选组号相互独立。
          .random_mode_select = pb.random_mode_select(),
          // 因子为一时沿用原组号，更大时允许在相邻分区间分散。
          .ec_spread_factor = pb.ec_spread_factor(),
      };
    } else {
      // 未启用或基础参数无效时让写入决策跳过显式分配。
      resolved.per_blob_ec_group = std::nullopt;
    }

    // During rollback, clearing the allocator forces decideEcWrite and migration to use implicit placement.
    // Read, check and write paths consult per_blob_ec_rollback when handling existing per-blob data.
    // 保存全局回滚状态，读和检查会把已有的逐对象 EC 数据视为未命中。
    resolved.per_blob_ec_rollback = kvConfig_.per_blob_ec_rollback();
    // 即便布局本身有效，紧急回滚也优先于逐对象分配策略。
    if (resolved.per_blob_ec_rollback) {
      // 清除分配器使后续 EC 写入及迁移选择隐式位置。
      resolved.per_blob_ec_group = std::nullopt;
    }

    // Hot-reloadable table settings inherit global defaults unless overridden.
    // 按正文字节数分流，非空对象达到阈值即写 EC，阈值为零时空对象仍走 CR。
    resolved.direct_write_ec_threshold = tc.direct_write_ec_threshold().value_or(kvConfig_.direct_write_ec_threshold());
    // 写前检查不可用链数和写后统计分片失败数都使用这一上限。
    resolved.max_tolerated_failures = tc.max_tolerated_failures().value_or(kvConfig_.max_tolerated_failures());
    // 按创建时间保护已提交版本，零值仅关闭这项检查，回滚时显式 EC 版本也跳过它。
    resolved.overwrite_existing_after = tc.overwrite_existing_after().value_or(kvConfig_.overwrite_existing_after());
    // 新 EC 写入能覆盖旧写入的全部分片链时使用这段接管等待期。
    resolved.overwrite_in_progress_after =
        tc.overwrite_in_progress_after().value_or(kvConfig_.overwrite_in_progress_after());
    // 无法完全覆盖旧分片或执行强制删除时，使用更保守的抢占时限。
    resolved.preempt_inprogress_write_after =
        tc.preempt_inprogress_write_after().value_or(kvConfig_.preempt_inprogress_write_after());
    // 回收遇到疑似活跃写入时，未过宽限期先跳过，超时后再尝试条件更新。
    resolved.gc_mark_started_after = tc.gc_mark_started_after().value_or(candidate->gc_mark_started_after);
    // 读后修复先按此概率抽样，即使概率为一也可能因写带宽或剩余时间不足而跳过。
    resolved.enable_reconstruct_on_read =
        tc.enable_reconstruct_on_read().value_or(kvConfig_.enable_reconstruct_on_read());
    // 按概率优先读取数据片，凑齐原始数据片即可省去解码。
    resolved.ec_read_prefer_data_fragments =
        tc.ec_read_prefer_data_fragments().value_or(kvConfig_.ec_read_prefer_data_fragments());
    // 首轮在所需数据片数之外多读若干片，减少个别失败引起的全组扫描。
    resolved.ec_read_extra_fragments = tc.ec_read_extra_fragments().value_or(kvConfig_.ec_read_extra_fragments());
    // 全组扫描遇到不可用链是否立即失败只取全局设置。
    resolved.ec_read_full_scan_fail_fast_if_chain_unavailable =
        kvConfig_.ec_read_full_scan_fail_fast_if_chain_unavailable();
    // 正文探读上限取配置字节数与用户缓冲区容量的较小值，零值、仅检查或首尾双读均跳过探读。
    resolved.read_cr_buffer_size = tc.read_cr_buffer_size().value_or(kvConfig_.read_cr_buffer_size());
    // 为本表的元数据块和回收记录确定大小限制。
    resolved.max_meta_chunk_size = tc.max_meta_chunk_size().value_or(candidate->max_meta_chunk_size);
    // uid: per-table > global config > nullopt (caller will fall back to userInfo_.uid)
    // 表级用户编号优先，均未指定时事务入口不覆盖默认用户编号。
    resolved.uid = tc.uid().has_value() ? tc.uid() : candidate->uid;
    // 该开关作用于读和检查，写请求仍启用校验。
    resolved.enable_checksum_on_read = tc.enable_checksum_on_read().value_or(candidate->enable_checksum_on_read);
    // 仅查元数据时可绕过批量事务框架，直接走快速检查。
    resolved.enable_check_fast_path = tc.enable_check_fast_path().value_or(kvConfig_.enable_check_fast_path());
    // 检查允许更新次访问时间时，开启此项会并发发出偏向链首和链尾的两次元数据读。
    resolved.check_update_all_replicas_access_ts =
        tc.check_update_all_replicas_access_ts().value_or(kvConfig_.check_update_all_replicas_access_ts());
    // 正文读允许更新主访问时间时，开启此项也走首尾双读，正文留到确认布局后再取。
    resolved.read_update_all_replicas_access_ts =
        tc.read_update_all_replicas_access_ts().value_or(kvConfig_.read_update_all_replicas_access_ts());
    // 有读截止时间且剩余时间低于非零阈值时，可跳过修复写回等附带操作。
    resolved.read_side_effect_skip_threshold =
        tc.read_side_effect_skip_threshold().value_or(kvConfig_.read_side_effect_skip_threshold());
    // 强制删除用此值保护近期访问的对象，零值关闭访问时间保护。
    resolved.force_remove_min_access_age =
        tc.force_remove_min_access_age().value_or(kvConfig_.force_remove_min_access_age());

    // Pre-build IOTagCache for each API type — one-time cost at config load.
    // 按接口枚举下标填满表内缓存，末尾的计数哨兵不对应实际操作。
    for (size_t api = 0; api < static_cast<size_t>(KvApiType::kCount); api++) {
      // 用接口名区分操作，在该指标的用户维度记录表名。
      auto opTagSet =
          monitor::instanceTagSet(std::string(kApiInstanceNames[api])).newTagSet(monitor::TagKey::kUid, tableName);
      // 事务上下文按同一下标复用标签，避免逐键重建。
      resolved.ioTagCaches[api] = IOTagCache::create(opTagSet);
    }

    // 按表名保存共享对象，整轮通过前外部请求还看不到这一项。
    candidate->tables[tableName] = std::make_shared<ResolvedTableConfig>(std::move(resolved));
  }

  // 一次原子替换发布全局默认值和全部表，旧请求持有的表引用仍有效。
  effectiveConfig_.store(std::move(candidate));
  // 首次启动或热更新回调至此才得到快照已发布的成功结果。
  return Void{};
}

// ============================================================================
// Table configuration — resolved registered tables and explicit-chain maintenance
// ============================================================================

// 未注册表的按链回收和条件删除从同一生效快照取维护参数，目标链由扫描方或删除方提供。
ResolvedTableConfig KvCacheClient::maintenanceConfig(const EffectiveConfig &snapshot,
                                                     const std::string &table,
                                                     KvApiType apiType) const {
  // Explicit Duration initializers are required because its zero-argument
  // constructor is explicit. Every omitted member is value-initialized; no
  // logical layout or unrelated read/write behavior is enabled for maintenance.
  // 维护调用只取同一快照的全局默认值，不为未注册的表虚构选链器。
  ResolvedTableConfig config{
      // 维护路径不根据已提交对象年龄决定覆盖。
      .overwrite_existing_after = Duration::zero(),
      // 这里不会发起原地覆盖，无需等待覆盖窗口。
      .overwrite_in_progress_after = Duration::zero(),
      // 维护配置不用于抢占写入，回收另有独立的宽限期。
      .preempt_inprogress_write_after = Duration::zero(),
      // 按链扫描使用该页固定的全局宽限期，避免同页各表采用不同更新版本。
      .gc_mark_started_after = snapshot.gc_mark_started_after,
      // 维护流程没有普通读请求的附带写入预算。
      .read_side_effect_skip_threshold = Duration::zero(),
      // 条件删除依靠目标元数据约束，不套用强制删除的访问保护期。
      .force_remove_min_access_age = Duration::zero(),
  };
  // 保留从物理键解析或由调用方指定的表名，供维护操作区分归属。
  config.table_name = table;
  // 使用快照的全局用户编号，不依赖该表是否仍有注册配置。
  config.uid = snapshot.uid;
  // 为按链处理的内联记录设置全局大小限制。
  config.max_meta_chunk_size = snapshot.max_meta_chunk_size;
  // 虽然保留全局默认值，startTransactions 对回收和条件删除的内部读始终开启校验。
  config.enable_checksum_on_read = snapshot.enable_checksum_on_read;
  // 临时配置只服务当前维护接口，调用方必须传入有效枚举值。
  const auto api = static_cast<size_t>(apiType);
  // 按维护接口名和目标表名区分本次操作。
  auto tags = monitor::instanceTagSet(std::string(kApiInstanceNames[api])).newTagSet(monitor::TagKey::kUid, table);
  // 只填充 startTransactions 将要访问的那个缓存槽位。
  config.ioTagCaches[api] = IOTagCache::create(tags);
  // 按值交给维护方持有，不向注册表中插入临时条目。
  return config;
}

// 按表名查询已发布快照，成功时返回可独立跨越热更新的表引用。
Result<std::shared_ptr<ResolvedTableConfig>> KvCacheClient::getTableConfig(const std::string &table) const {
  // 原子加载一次，查找和判断是否存在都基于同一份表集合。
  auto configs = getEffectiveConfig();
  // 首次发布前或停机清空后没有有效快照。
  if (!configs) {
    // 将未初始化与客户端已启动但没有注册此表区分开。
    return makeError(StorageClientCode::kNotInitialized, "effective config not initialized");
  }
  // 按传入的完整表名精确查找，不创建默认条目。
  auto it = configs->tables.find(table);
  // 普通按键请求必须有已注册的布局才能定位元数据。
  if (it == configs->tables.end()) {
    // 未知表返回参数错误，显式链维护由专门入口处理。
    return MAKE_ERROR_F(StorageClientCode::kInvalidArg, "unknown table: {}", table);
  }
  // 复制共享指针，局部快照释放后调用方仍可持有表配置。
  return it->second;
}

// 给按表访问的业务入口统一检查表名格式和注册状态。
Result<std::shared_ptr<ResolvedTableConfig>> KvCacheClient::validateAndGetConfig(const std::string &table) const {
  // 表名须为一至十六字节且不含冒号，以免与物理键分隔符混淆。
  RETURN_ON_ERROR(validateTableName(table));
  // 格式合法后继续查表，向批量请求入口原样返回配置或错误。
  return getTableConfig(table);
}

// ============================================================================
// CrEcMapping
// Ref: blob CrEcMapping in blob/StorageClientBlobImpl.h
// ============================================================================

// 比较路由携带的映射记录，判断是否需要重新展开按链索引。
bool KvCacheClient::CrEcMapping::needUpdate(const std::shared_ptr<flat::RoutingInfo> routing) {
  // 记录数量不同说明至少有一条映射被增删。
  if (routing->crEcMappings.size() != mappings.size()) {
    // 无需继续逐项比较，通知更新入口重建整份索引。
    return true;
  }
  // 数量相同仍可能替换了映射编号或修改了表版本。
  for (auto &[id, mapping] : routing->crEcMappings) {
    // 先判编号存在再按下标读取，短路可避免给已发布的映射表插入缺省项。
    if (!mappings.contains(id) || mappings[id] != mapping) {
      // 任意一条记录不同都可能改变某条链的分组或编码参数。
      return true;
    }
  }
  // 映射记录全部相同就复用索引，不因无关的路由更新重复预热。
  return false;
}

// 从一份路由同时建立按映射编号比对和按 CR 链号查组的两套索引。
Result<std::shared_ptr<KvCacheClient::CrEcMapping>> KvCacheClient::CrEcMapping::create(
    std::shared_ptr<const flat::RoutingInfo> routing) {
  // 保留管理端的原始记录，下一次路由通知据此判断是否需要重建。
  std::unordered_map<flat::CrEcMappingId, flat::CrEcMappingInfo> newMappings;
  // 为隐式读写和回收预先展开链号到 EC 组的对应关系。
  std::unordered_map<flat::ChainId, MappingInfo> newChainsMapping;

  // 每轮处理一对 CR 与 EC 表，任何冲突都会使整份候选索引失效。
  for (auto &[id, mapping] : routing->crEcMappings) {
    // 先在局部副本中记录映射及其版本，尚未对请求发布。
    newMappings[id] = mapping;
    // 版本零在路由查表时代表最新版本，隐式映射要求固定 CR 表顺序。
    if (mapping.crChainTableVersion == flat::ChainTableVersion(0)) {
      XLOGF(DFATAL, "KvCache CR/EC mapping id {}, cr table version == 0", id);
      // 缺少固定版本违反映射约束，记录诊断后按内部错误返回。
      return makeError(StorageClientCode::kFoundBug, "invalid CR/EC mapping");
    }
    // 按映射指定的版本读取 CR 链数组，分组依赖数组中的原始顺序。
    auto table = routing->getChainTable(mapping.crChainTableId, mapping.crChainTableVersion);
    // 缺表或缺版本时无法为这条映射展开链号索引。
    if (!table) {
      XLOGF(DFATAL,
            "KvCache CR/EC mapping id {}, CR chain table not found, tableId={} version={}",
            id,
            mapping.crChainTableId,
            mapping.crChainTableVersion);
      // 返回路由错误并丢弃已展开的部分结果，避免发布缺链的映射。
      return MAKE_ERROR_F(StorageClientCode::kRoutingError,
                          "CR chain table not found, tableId={} version={}",
                          mapping.crChainTableId,
                          mapping.crChainTableVersion);
    }
    // 同时枚举链表下标和链号，前者用于分组，后者用于请求查找。
    for (auto [crChainIdx, crChain] : folly::enumerate(table->chains)) {
      // 依赖路由提供非零组宽，每连续若干条 CR 链共享一个 EC 组。
      auto groupIdx = static_cast<uint32_t>(crChainIdx / mapping.crGroupSize);
      // 只记录目标表、版本、组号和编码参数，实际 EC 切片留到使用时检查。
      MappingInfo info{mapping.ecChainTableId, mapping.ecChainTableVersion, groupIdx, mapping.encodingArgs};
      // 同一链号可能已在本轮出现，需要核对是否指向相同位置。
      auto existing = newChainsMapping.find(crChain);
      // 只对重复出现的链号检查冲突，首次出现可直接登记。
      if (existing != newChainsMapping.end() &&
          // 目标表号或版本不同就不能唯一确定应访问哪份链表。
          (existing->second.ecTableId != info.ecTableId || existing->second.ecTableVersion != info.ecTableVersion ||
           // 即使表和版本相同，组号不同也会定位到另一段分片链。
           existing->second.ecGroupId != info.ecGroupId)) {
        XLOGF(DFATAL,
              "KvCache: invalid mapping, chain {}, ({},{},{}) != ({},{},{})",
              crChain,
              existing->second.ecTableId,
              existing->second.ecTableVersion,
              existing->second.ecGroupId,
              info.ecTableId,
              info.ecTableVersion,
              info.ecGroupId);
        // 拒绝歧义映射，避免由遍历顺序决定同一条链的实际去向。
        return makeError(StorageClientCode::kFoundBug);
      }
      // 相同位置允许覆盖，编码参数不参与上述冲突判断，以本轮写入值为准。
      newChainsMapping[crChain] = info;
    }
  }
  // 两套索引全部构建成功后一起交给更新入口预热并发布。
  return std::make_shared<CrEcMapping>(CrEcMapping{newMappings, newChainsMapping});
}

}  // namespace hf3fs::kvcache
