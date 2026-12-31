#include "MgmtdStore.h"

#include <folly/experimental/coro/Collect.h>
#include <folly/lang/Bits.h>

#include "common/kv/KeyPrefix.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/SerDeser.h"
#include "common/utils/StringUtils.h"
#include "common/utils/Transform.h"
#include "common/utils/ZSTD.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/NodeConversion.h"
#include "mgmtd/service/updateChain.h"

namespace hf3fs::mgmtd {
namespace {
// 竞选、续租和写前校验都访问同一个租约键。
std::string_view getMgmtdLeaseKey() {
  // 单值前缀下用固定名称区分租约与路由版本。
  static const std::string key = fmt::format("{}MgmtdLease", kv::toStr(kv::KeyPrefix::Single));
  // 静态字符串在调用结束后仍为返回的视图提供存储。
  return key;
}

// 接管和持久化路由变更共用此键，内存中的版本也可单独推进。
std::string_view getRoutingInfoVersionKey() {
  // 将版本记录放在单值区，避免落入节点或链的前缀扫描。
  static const std::string key = fmt::format("{}RoutingInfoVersion", kv::toStr(kv::KeyPrefix::Single));
  // 返回静态键的视图，事务读取期间无需重新拼接。
  return key;
}

// 节点键只取编号，节点标签或主机名变化时仍覆盖原记录。
String getNodeKey(flat::NodeId id) {
  String buf;
  // 序列化器把各字段的原始字节依次追加到同一缓冲区。
  Serializer s(buf);
  // 前缀与加载全部节点时使用的扫描范围一致。
  s.put(kv::KeyPrefix::NodeTable);
  // 写入底层整数，读取键时按同一宽度恢复节点编号。
  s.put(id.toUnderType());
  return buf;
}

// 同一链表的多个版本依靠复合键并存。
String getChainTableKey(flat::ChainTableId id, flat::ChainTableVersion ver) {
  String buf;
  Serializer s(buf);
  // 链表版本记录与单条链的成员记录分区存放。
  s.put(kv::KeyPrefix::ChainTable);
  // 先写表号，让同表的版本共享键前缀。
  s.put(id.toUnderType());
  // 再写版本号，新增版本不会替换旧版本的链序列。
  s.put(ver.toUnderType());
  return buf;
}

// 链的版本随值保存，键只定位这条链的当前状态。
String getChainInfoKey(flat::ChainId id) {
  String buf;
  Serializer s(buf);
  // 使用链记录前缀，供接管和批量停服扫描。
  s.put(kv::KeyPrefix::ChainInfo);
  // 同一编号的成员调整会写回同一个键。
  s.put(id.toUnderType());
  return buf;
}

// 目标加载器按编号递增续读，键的字典序必须与编号顺序一致。
String getTargetInfoKey(flat::TargetId id) {
  // 将无符号目标编号转成高位字节在前的形式再写入。
  auto reversedId = folly::Endian::big64(id.toUnderType());
  String buf;
  Serializer s(buf);
  // 限定目标记录所在的键空间。
  s.put(kv::KeyPrefix::TargetInfo);
  // 直接追加八字节大端编号，跨字节进位时排序仍正确。
  s.put(reversedId);
  return buf;
}

// 以映射自身编号定位记录，两侧链表的版本保存在值里。
String getCrEcMappingInfoKey(flat::CrEcMappingId id) {
  String buf;
  Serializer s(buf);
  // 使用独立前缀以便一次扫描全部复制与纠删码映射。
  s.put(kv::KeyPrefix::CrEcMappingInfo);
  // 同一映射的参数更新沿用原键。
  s.put(id.toUnderType());
  return buf;
}

// 接管时扫描的前缀必须与映射点写使用的枚举字节一致。
std::string_view getCrEcMappingInfoKeyPrefix() { return kv::toStr(kv::KeyPrefix::CrEcMappingInfo); }

// 用标识原文作为通用标签键的后缀。
String getKeyForUniversalTags(std::string_view id) {
  // 不写长度字段，批量读取只需剥掉固定前缀就能取回标识。
  return fmt::format("{}{}", kv::toStr(kv::KeyPrefix::UniversalTags), id);
}

// 返回所有通用标签记录共用的扫描起点。
std::string_view getKeyPrefixForUniversalTags() { return kv::toStr(kv::KeyPrefix::UniversalTags); }

// 不带表号和版本，以便接管时加载所有历史链表。
auto getChainTableKeyPrefix() { return kv::toStr(kv::KeyPrefix::ChainTable); }

// 只扫描链记录，目标独立保存的状态另由后台加载。
auto getChainInfoKeyPrefix() { return kv::toStr(kv::KeyPrefix::ChainInfo); }

// 压缩路径对差分后的整张链表使用 Zstd 级别 3。
constexpr int kChainTableCompressionLevel = 3;

// 本层对最终写入的单个链表值设置一百万字节上限。
constexpr uint64_t kChainTableMaxValueSize = 1000000;

// 对实际选用的编码做大小检查，错误中附带表号与版本便于定位。
Result<Void> checkChainTableValueSize(const flat::ChainTable &chainTable, size_t valueSize) {
  // 恰好等于上限仍可继续写入。
  if (valueSize > kChainTableMaxValueSize) {
    // 超限属于参数错误，重试同一份编码无法缩小值。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("ChainTable {}@{} value size {} exceeds FDB value size limit {}. "
                                 "enable compress_chain_table or reduce chain count",
                                 chainTable.chainTableId,
                                 chainTable.chainTableVersion,
                                 valueSize,
                                 kChainTableMaxValueSize));
  }
  // 大小检查通过后，调用方才会向事务设置该值。
  return Void{};
}

// 只对链编号序列做差分，让相邻编号的重复差值便于压缩。
flat::ChainTable deltaEncodeChains(const flat::ChainTable &chainTable) {
  // 复制整张表，避免把差值写回随后要发布的内存路由。
  auto copy = chainTable;
  // 第一项以零为基准，因此首个差值就是原编号。
  uint32_t prev = 0;
  // 保留原有排列，按位置将每个编号替换为与前项的差。
  for (auto &c : copy.chains) {
    // 覆盖当前位置之前保留原编号供下一轮使用。
    auto cur = c.toUnderType();
    // 无符号差值允许编号下降，解码时按相同位宽累加还原。
    c = flat::ChainId(cur - prev);
    // 下一项的基准是当前原编号，不能使用刚写入的差值。
    prev = cur;
  }
  // 表号、版本和描述随副本原样进入序列化。
  return copy;
}

// 解压后的链表仍保存差值，需要原地恢复真实编号。
void deltaDecodeChains(flat::ChainTable &chainTable) {
  // 与编码端使用相同的零起点和三十二位累加器。
  uint32_t prev = 0;
  // 按编码顺序逐项恢复，后一项依赖前一项的累计结果。
  for (auto &c : chainTable.chains) {
    // 累加差值时的无符号回绕与编码端的减法对应。
    prev += c.toUnderType();
    // 用累计编号替换差值，供后续按链编号查询。
    c = flat::ChainId(prev);
  }
}

// 把差分后的完整链表编码成一个可由读端识别的压缩帧。
Result<String> compressChainTableValue(const flat::ChainTable &chainTable) {
  // 先差分再序列化，使解压后仍能按链表结构解析。
  auto raw = serde::serialize(deltaEncodeChains(chainTable));
  String buf;
  // 按该输入长度的压缩上界预留输出空间。
  buf.resize(ZSTD_compressBound(raw.size()));
  // 将序列化字节一次压入缓冲区，返回值兼作长度或错误码。
  auto ret = ZSTD_compress(buf.data(), buf.size(), raw.data(), raw.size(), kChainTableCompressionLevel);
  // 必须先判错，避免把错误码当成有效字节数。
  if (ZSTD_isError(ret)) {
    // 报出表号、版本及压缩库原因，终止本次写入。
    return makeError(StatusCode::kUnknown,
                     fmt::format("Compress ChainTable {}@{} failed: {}",
                                 chainTable.chainTableId,
                                 chainTable.chainTableVersion,
                                 ZSTD_getErrorName(ret)));
  }
  // 去掉预留空间中未写入的尾部，大小限制按实际帧长计算。
  buf.resize(ret);
  // 交给写入方的是完整压缩帧，无需另存格式标记。
  return buf;
}

// 从持久值中的压缩帧恢复序列化字节，链编号稍后再还原。
Result<String> decompressChainTableValue(std::string_view frame) {
  // 根据帧内容求解压输出上界，供分配目标缓冲区。
  auto bound = ZSTD_decompressBound(frame.data(), frame.size());
  // 上界计算失败时不能据此分配内存。
  if (ZSTD_isError(bound)) {
    // 将无法解析的帧作为持久数据损坏报告。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("Get decompress bound of ChainTable failed: {}", ZSTD_getErrorName(bound)));
  }
  String buf;
  // 预留足以容纳解压结果的字节数。
  buf.resize(bound);
  // 将整个帧解到独立缓冲区，输入视图仍由扫描结果持有。
  auto ret = ZSTD_decompress(buf.data(), buf.size(), frame.data(), frame.size());
  // 能计算上界的帧也可能在解压时失败。
  if (ZSTD_isError(ret)) {
    // 返回数据损坏错误，阻止接管方使用不完整的表。
    return makeError(StatusCode::kDataCorruption,
                     fmt::format("Decompress ChainTable failed: {}", ZSTD_getErrorName(ret)));
  }
  // 仅保留实际解出的字节，避免把空余空间交给反序列化器。
  buf.resize(ret);
  // 返回拥有字节存储的字符串，供下一步解包。
  return buf;
}

// 逐条识别格式，允许同一次扫描遇到不同写入策略的历史版本。
Result<flat::ChainTable> decodeChainTableValue(std::string_view value) {
  // 依据值本身的帧特征判断，无需读取当前压缩开关。
  if (ZSTD_isFrame(value.data(), value.size())) {
    // 先取出差分表的序列化内容。
    auto bufRes = decompressChainTableValue(value);
    // 已识别为帧却解压失败时直接报错，不按普通表重试。
    RETURN_ON_ERROR(bufRes);
    // 在解压缓冲区存活期间按链表结构解包。
    auto tableRes = flat::ChainTable::unpackFrom(std::string_view(*bufRes));
    // 结构解析成功后才可访问链编号数组。
    RETURN_ON_ERROR(tableRes);
    // 累加差值，恢复写入前各位置对应的链。
    deltaDecodeChains(*tableRes);
    // 向接管方返回已还原的表及版本信息。
    return tableRes;
  }
  // 普通格式保存的是原编号，直接解包即可。
  return flat::ChainTable::unpackFrom(value);
}

// 全表加载时从键独立恢复节点编号，供后续与值交叉校验。
Result<flat::NodeId> extractNodeIdFromKey(std::string_view key) {
  // 从键首开始按写入顺序消费字节。
  Deserializer deser(key);
  // 先取固定宽度的表前缀，再解释后续编号。
  auto prefixRes = deser.get<kv::KeyPrefix>();
  // 前缀字节不足时直接传播解析错误。
  RETURN_ON_ERROR(prefixRes);
  // 即使剩余长度正确，也不能把其他表的键当节点键。
  if (*prefixRes != kv::KeyPrefix::NodeTable) {
    // 将前缀不符报告为持久数据损坏。
    return makeError(StatusCode::kDataCorruption, fmt::format("Invalid prefix of node: key == {}", key));
  }
  // 按写入端的底层整数宽度读取节点编号。
  auto idRes = deser.get<flat::NodeId::UnderlyingType>();
  // 截断的编号不能参与节点索引构建。
  RETURN_ON_ERROR(idRes);
  // 节点键只含前缀和编号，额外后缀也属于格式错误。
  if (!deser.reachEnd()) {
    // 拒绝把更长的键误认成同一节点。
    return makeError(StatusCode::kDataCorruption, fmt::format("Invalid prefix of node: key == {}", key));
  }
  // 将验证过的整数包装成节点编号，避免与其他编号混用。
  return flat::NodeId{*idRes};
}

// 配置键按节点类型分组，组内以版本从新到旧排列。
String getConfigKey(flat::NodeType nodeType, flat::ConfigVersion version) {
  String buf;
  Serializer s(buf);
  // 先写公共配置前缀，支持接管时跨类型扫描。
  s.put(kv::KeyPrefix::Config);
  // 用单字节长度和类型名限定分组，防止相近名称相互匹配。
  s.putShortString(toStringView(nodeType));

  // let the latest version be the first
  // 用最大值减版本号反转顺序，再转为大端以便按字节比较。
  auto reversedBigVer = folly::Endian::big64(std::numeric_limits<uint64_t>::max() - version.toUnderType());
  // 写入定长后缀，按类型正向取第一条即可得到最大版本。
  s.put(reversedBigVer);
  return buf;
}

// 从配置键还原类型和版本，字段读取失败时由结果协程直接传错。
Result<std::tuple<flat::NodeType, flat::ConfigVersion>> decodeConfigKey(std::string_view s) {
  // 原键视图保留到解析结束，出错时可打印其十六进制内容。
  Deserializer des(s);
  // 读取与写入端相同的枚举前缀。
  auto keyPrefix = co_await des.get<kv::KeyPrefix>();
  // 校验键空间后才能把后续字节解释为类型名。
  if (keyPrefix != kv::KeyPrefix::Config) {
    // 前缀不匹配说明扫描得到的键不符合配置布局。
    co_return makeError(StatusCode::kDataCorruption,
                        fmt::format("Decode config key faild: prefix mismatch. key: {}. expected prefix: {}.",
                                    toHexString(s),
                                    kv::toStr(kv::KeyPrefix::Config)));
  }
  // 根据首字节长度取出节点类型名称。
  auto typeStr = co_await des.getShortString();
  // 按枚举名称恢复类型，供配置索引按类型分组。
  auto type = magic_enum::enum_cast<flat::NodeType>(typeStr);
  // 未知名称不能归入任何已识别节点类型。
  if (!type) {
    // 报告损坏的键及无法识别的名称，停止本次加载。
    co_return makeError(
        StatusCode::kDataCorruption,
        fmt::format("Decode config key failed: unknown type. key: {}. type: {}", toHexString(s), typeStr));
  }
  // 读取紧跟类型名的八字节倒序版本。
  auto reversedBigVer = co_await des.get<uint64_t>();
  // 将大端字节还原成本机可计算的倒序整数。
  auto reversedLittleVer = folly::Endian::big64(reversedBigVer);
  // 再做一次最大值减法，恢复原配置版本。
  auto ver = std::numeric_limits<uint64_t>::max() - reversedLittleVer;
  // 这里只解析到版本字段，未检查键尾是否还有多余字节。
  co_return std::make_tuple(*type, flat::ConfigVersion(ver));
}

// 接管时使用最短前缀，以包含所有类型及历史版本。
std::string_view getConfigKeyPrefix() { return kv::toStr(kv::KeyPrefix::Config); }

// 启动时按指定节点类型查最新配置，省略版本后缀。
String getConfigKeyPrefix(flat::NodeType nodeType) {
  String buf;
  Serializer s(buf);
  // 与完整配置键共用表前缀。
  s.put(kv::KeyPrefix::Config);
  // 类型名和长度的编码必须与点写逐字节一致。
  s.putShortString(toStringView(nodeType));
  return buf;
}

// 将扫描到的一对键值还原为按类型归类且版本一致的配置。
CoTryTask<std::pair<flat::NodeType, flat::ConfigInfo>> unpackConfigInfo(const kv::IReadOnlyTransaction::KeyValue &kv,
                                                                        std::optional<flat::NodeType> expectedType) {
  // 键负责标识类型与版本，值携带版本和配置内容。
  const auto &[k, v] = kv.pair();
  // 先解键取得排序和分组所依据的字段。
  auto keyDecodeRes = decodeConfigKey(k);
  // 坏键不能通过值中的版本补救。
  CO_RETURN_ON_ERROR(keyDecodeRes);
  // 将类型用于筛选，将版本用于核对值。
  auto [t, version] = *keyDecodeRes;
  // 指定类型查询须匹配请求，全量扫描传空则接受所有已识别类型。
  if (expectedType && t != expectedType) {
    // 类型越界时拒绝向启动流程提供其他服务的配置。
    co_return makeError(
        StatusCode::kDataCorruption,
        fmt::format("Expect {} in config key but get {}. key: {}", toStringView(*expectedType), toStringView(t), k));
  }
  // 按配置结构解出版本、内容和描述。
  auto valueDecodeRes = flat::ConfigInfo::unpackFrom(v);
  // 值解包失败时不能把该记录当作缺失。
  CO_RETURN_ON_ERROR(valueDecodeRes);
  // 键决定最新版排序，必须与实际下发内容的版本一致。
  if (version != valueDecodeRes->configVersion) {
    // 同时报告两处版本，避免用错误版本建立缓存索引。
    co_return makeError(
        StatusCode::kDataCorruption,
        fmt::format("Version mismatch between key and value. version in key: {}. version in value: {}. key: {}",
                    version.toUnderType(),
                    valueDecodeRes->configVersion.toUnderType(),
                    toHexString(k)));
  }
  // 保留键里的节点类型并移动配置内容，供调用方组装版本表。
  co_return std::make_pair(t, std::move(*valueDecodeRes));
}
}  // namespace

// 后台任务在同一事务中先检查本机禁用标签，再竞争租约，期间不持有路由写锁。
CoTryTask<flat::MgmtdLeaseInfo> MgmtdStore::extendLease(kv::IReadWriteTransaction &txn,
                                                        const flat::PersistentNodeInfo &nodeInfo,
                                                        std::chrono::microseconds leaseLength,
                                                        UtcTime now,
                                                        flat::ReleaseVersion rv,
                                                        bool checkReleaseVersion) {
  // 普通读共享租约键，让并发改写能在事务提交时触发冲突检查。
  auto fetchResult = co_await loadMgmtdLeaseInfo(txn);
  // 读取失败不能按无主处理，否则可能覆盖有效租约。
  CO_RETURN_ON_ERROR(fetchResult);
  // 未改写时返回本次事务读到的记录，持有者和期限都沿用旧值。
  std::optional<flat::MgmtdLeaseInfo> storedLeaseInfo = std::move(*fetchResult);

  // 用候选节点、当前时刻、微秒租期和程序版本构造新任期。
  flat::MgmtdLeaseInfo newLeaseInfo(nodeInfo, now, now + leaseLength, rv);

  // 已有记录时先检查版本和期限，再决定是否写回。
  if (storedLeaseInfo.has_value()) {
    // 启用版本检查时，较旧程序即使遇到过期租约也不能接管。
    if (checkReleaseVersion && newLeaseInfo.releaseVersion < storedLeaseInfo->releaseVersion) {
      // releaseVersion should not rollback
      // 即使记录指向本机也不续期，返回成功只表示读到了旧租约。
      co_return *storedLeaseInfo;
    }
    // 后续期限判断都以本次事务读到的截止时间为准。
    auto leaseEnd = storedLeaseInfo->leaseEnd;
    // 旧期限已覆盖本次申请时无需改写，也不会缩短租期。
    if (leaseEnd >= now + leaseLength) {
      // lease is long enough, do nothing
      // 返回已有期限，避免无效写入引发其他事务冲突。
      co_return *storedLeaseInfo;
    }
    // 只有严格早于当前时刻才算过期，恰好相等仍按有效租约处理。
    if (leaseEnd < now) {
      // lease already retired, try to start a new lease
      // 过期后即使同一节点再次取得租约，也以本次时间开始新任期。
      co_return co_await storeMgmtdLeaseInfo(txn, newLeaseInfo);
    }
    // 有效租约仅允许原持有节点延长。
    if (storedLeaseInfo->primary.nodeId == nodeInfo.nodeId) {
      // 保留任期起点，单纯延长截止时间不会让 changedReason 判为换届。
      newLeaseInfo.leaseStart = storedLeaseInfo->leaseStart;
      // extend lease
      // 将延长后的期限和本次节点信息写入事务，等待外层提交。
      co_return co_await storeMgmtdLeaseInfo(txn, newLeaseInfo);
    }
    // 其他节点仍持有有效租约，本轮只返回观察到的记录。
    co_return *storedLeaseInfo;
  } else {
    // 首次竞选没有旧记录，直接写入候选租约。
    co_return co_await storeMgmtdLeaseInfo(txn, newLeaseInfo);
  }
}

// withReadWriteTxn 要求本机为主且开启写前校验时，每次执行写回调前都用固定的任期起点复查。
CoTryTask<void> MgmtdStore::ensureLeaseValid(kv::IReadOnlyTransaction &txn,
                                             flat::NodeId nodeId,
                                             UtcTime now,
                                             std::optional<UtcTime> leaseStart) {
  // 在承载业务写入的事务里普通读取租约，以检测校验后的并发换主。
  auto fetchResult = co_await loadMgmtdLeaseInfo(txn);
  // 底层读错与主节点身份失效分开上报，供外层判断是否重试。
  CO_RETURN_ON_ERROR(fetchResult);
  // 取出可选记录，区分无租约与已有持有者。
  std::optional<flat::MgmtdLeaseInfo> storedLeaseInfo = std::move(*fetchResult);
  // 只有找到租约才有可核对的身份和期限。
  if (storedLeaseInfo.has_value()) {
    // 存储中的持有者必须是发起写入的节点。
    if (storedLeaseInfo->primary.nodeId != nodeId) {
      // 返回非主错误并附带读到的主节点编号。
      co_return makeError(MgmtdCode::kNotPrimary, fmt::format("{}", storedLeaseInfo->primary.nodeId));
    }
    // 此处允许截止时间等于 now，MgmtdState::currentLease 则要求截止时间严格晚于当前时刻加安全余量。
    if (storedLeaseInfo->leaseEnd < now) co_return makeError(MgmtdCode::kNotPrimary);
    // 同一节点重新接管时编号不变，只有比对开始时间才能识别旧任期的请求。
    if (leaseStart && storedLeaseInfo->leaseStart != *leaseStart) {
      // 以微秒报告两个起点，kNotPrimary 不属于外层可重试的事务错误。
      co_return makeError(MgmtdCode::kNotPrimary,
                          fmt::format("lease changed: expected leaseStart {}, stored {}",
                                      leaseStart->toMicroseconds(),
                                      storedLeaseInfo->leaseStart.toMicroseconds()));
    }
    // 本次检查通过，最终能否提交仍取决于事务冲突检查。
    co_return Void{};
  } else {
    // 缺少租约时没有主节点写入依据，按非主返回。
    co_return makeError(MgmtdCode::kNotPrimary);
  }
}

// 注册、心跳持久字段变化和标签修改共用节点写入路径。
CoTryTask<void> MgmtdStore::storeNodeInfo(kv::IReadWriteTransaction &txn, const flat::PersistentNodeInfo &info) {
  // 由记录自身的节点编号生成键，供全表加载时核对。
  auto nodeKey = getNodeKey(info.nodeId);
  // 序列化持久节点信息并等待事务接收写入，由外层决定是否提交。
  co_return co_await info.store(txn, nodeKey);
}

// 注销操作按编号移除节点，避免下次接管重新载入它。
CoTryTask<void> MgmtdStore::clearNodeInfo(kv::IReadWriteTransaction &txn, flat::NodeId nodeId) {
  // 使用与注册时相同的节点键，删除无需先解包旧值。
  auto nodeKey = getNodeKey(nodeId);
  // 把单键删除的结果交给注销事务，失败时阻止后续发布。
  co_return co_await txn.clear(nodeKey);
}

// 启动时读取本机标签，续租时也据此检查本机是否已被禁用。
CoTryTask<std::optional<flat::PersistentNodeInfo>> MgmtdStore::loadNodeInfo(kv::IReadOnlyTransaction &txn,
                                                                            flat::NodeId nodeId,
                                                                            bool snapshotLoad) {
  // 只定位请求的节点，未注册时由解包助手返回空值。
  auto nodeKey = getNodeKey(nodeId);
  // 读法决定该节点的并发修改是否参与提交冲突检查。
  if (snapshotLoad)
    // 显式选择快照时仅读取当前事务视图中的节点。
    co_return co_await flat::PersistentNodeInfo::snapshotLoad(txn, nodeKey);
  else
    // 续租默认走普通读，使并发写入禁用标签能与本次续租冲突。
    co_return co_await flat::PersistentNodeInfo::load(txn, nodeKey);
}

// 主节点查询回退到 KV 时直接取记录中的主节点，写前校验另行检查期限和任期。
CoTryTask<std::optional<flat::MgmtdLeaseInfo>> MgmtdStore::loadMgmtdLeaseInfo(kv::IReadOnlyTransaction &txn) {
  // 普通读后解包，分别保留缺键、数据损坏和事务错误。
  co_return co_await flat::MgmtdLeaseInfo::load(txn, getMgmtdLeaseKey());
}

// 将竞选或续租选定的记录写回共享租约键。
CoTryTask<flat::MgmtdLeaseInfo> MgmtdStore::storeMgmtdLeaseInfo(kv::IReadWriteTransaction &txn,
                                                                const flat::MgmtdLeaseInfo &leaseInfo) {
  // 由序列化助手将主节点、租期和程序版本一起写入事务。
  auto res = co_await leaseInfo.store(txn, getMgmtdLeaseKey());
  // 写入失败时不能向续租任务回报候选租约。
  CO_RETURN_ON_ERROR(res);
  // 提交成功后续租任务才发布租约，本机接任时还要等 onNewLease 成功才解除引导状态。
  co_return leaseInfo;
}

// 接管和批量停服都从持久化的全局版本计算下一版本。
CoTryTask<flat::RoutingInfoVersion> MgmtdStore::loadRoutingInfoVersion(kv::IReadOnlyTransaction &txn) {
  // 普通读取单值键，使基于旧版本的写事务能检测并发推进。
  auto res = co_await txn.get(getRoutingInfoVersionKey());
  // 读错时不得用初始版本覆盖已存在的版本。
  CO_RETURN_ON_ERROR(res);
  // 只有存在记录时才解析底层整数。
  if (res->has_value()) {
    // 版本值使用裸整数布局，与结构化路由记录分开解码。
    Deserializer deser(res->value());
    // 按路由版本的底层宽度消费字节。
    auto deserRes = deser.get<flat::RoutingInfoVersion::UnderlyingType>();
    // 字节不足时透传解析错误，阻止继续递增。
    CO_RETURN_ON_ERROR(deserRes);
    // 一个版本值必须正好容纳一个整数。
    if (!deser.reachEnd()) {
      // 尾随数据意味着版本布局异常，按损坏返回。
      co_return makeError(StatusCode::kDataCorruption, "Parse RoutingInfoVersion failed");
    }
    // 还原强类型版本供调用方计算后继值。
    co_return flat::RoutingInfoVersion{*deserRes};
  }
  // 尚未初始化路由时从零开始，首次递增得到一。
  co_return flat::RoutingInfoVersion{0};
}

// 将上层选定的版本与本轮路由变更放在同一事务。
CoTryTask<void> MgmtdStore::storeRoutingInfoVersion(kv::IReadWriteTransaction &txn, flat::RoutingInfoVersion version) {
  String buf;
  // 让序列化器直接向版本值缓冲区追加字节。
  Serializer ser(buf);
  // 只写底层整数，与读取端的长度检查对应。
  ser.put(version.toUnderType());

  // updateStoredRoutingInfo 在事务外按内存版本算好后继值，重试时仍写同一版本。
  co_return co_await txn.set(getRoutingInfoVersionKey(), buf);
}

// 新主节点接管和存储管理校验都需要完整的持久节点列表。
CoTryTask<std::vector<flat::PersistentNodeInfo>> MgmtdStore::loadAllNodes(kv::IReadOnlyTransaction &txn) {
  // 使用节点键的首字段限定扫描范围。
  auto prefix = kv::toStr(kv::KeyPrefix::NodeTable);
  // 默认按快照分页读取，助手会从上页末键之后继续。
  auto listRes = co_await kv::TransactionHelper::listByPrefix(txn, prefix, {});
  // 任一页读取失败都不交付部分节点。
  CO_RETURN_ON_ERROR(listRes);
  // 仅收集已通过键值一致性检查的节点。
  std::vector<flat::PersistentNodeInfo> res;
  // 逐条校验节点表中的键和值，遇到坏记录即退出。
  for (const auto &kv : *listRes) {
    // 同时保留键和值，不能只信值内声明的编号。
    const auto &[key, value] = kv.pair();
    // 按节点键布局核对前缀、编号宽度和结尾。
    auto keyRes = extractNodeIdFromKey(key);
    // 键解析失败时停止构建节点列表。
    CO_RETURN_ON_ERROR(keyRes);
    // 还原节点类型、服务组、标签和主机名等持久字段。
    auto valueRes = flat::PersistentNodeInfo::unpackFrom(value);
    // 值不完整时向调用方传播解包错误。
    CO_RETURN_ON_ERROR(valueRes);
    // 键定位的节点与值声明的节点必须相同。
    if (*keyRes != valueRes->nodeId) {
      // 拒绝把记录挂到错误的节点编号下，并报告两处编号。
      co_return makeError(StatusCode::kDataCorruption,
                          fmt::format("NodeId mismatch when load NodeInfo. id in key: {}. id in value: {}.",
                                      *keyRes,
                                      valueRes->nodeId));
    }
    // 将已校验记录移入结果，避免复制服务组和标签。
    res.push_back(std::move(*valueRes));
  }
  // 全部通过后，接管方再转换为运行时节点并建立索引。
  co_return res;
}

// 配置更新操作选定新版本后调用此处写入历史记录。
CoTryTask<void> MgmtdStore::storeConfig(kv::IReadWriteTransaction &txn,
                                        flat::NodeType nodeType,
                                        const flat::ConfigInfo &info) {
  // 类型来自请求，版本取自待存的配置，保证排序后缀对应值内版本。
  auto key = getConfigKey(nodeType, info.configVersion);
  // 写入配置内容和描述，提交成功后上层才更新内存版本表。
  co_return co_await info.store(txn, key);
}

// 接管时加载全部配置，保留同类型的多个历史版本。
CoTryTask<std::vector<std::pair<flat::NodeType, flat::ConfigInfo>>> MgmtdStore::loadAllConfigs(
    kv::IReadOnlyTransaction &txn) {
  // 不附加类型名，使扫描覆盖所有节点类型。
  auto prefix = getConfigKeyPrefix();
  // 用当前事务的快照跨页收集配置记录。
  auto listRes = co_await kv::TransactionHelper::listByPrefix(txn, prefix, {});
  // 读取失败时不发布缺页的配置索引。
  CO_RETURN_ON_ERROR(listRes);
  // 结果保留节点类型，供上层再按版本分组。
  std::vector<std::pair<flat::NodeType, flat::ConfigInfo>> res;
  // 依次检查每条配置的键布局和值内版本。
  for (const auto &kv : *listRes) {
    // 不限定单个类型，仍需验证键中类型名可识别。
    auto unpackRes = co_await unpackConfigInfo(kv, std::nullopt);
    // 任一配置损坏都会中止整次加载。
    CO_RETURN_ON_ERROR(unpackRes);
    // 移交类型和配置，保留历史版本而不去重。
    res.push_back(std::move(*unpackRes));
  }
  // 接管方将记录填入按节点类型和版本索引的配置表。
  co_return res;
}

// 管理服务启动时按 MGMTD 类型读取最新配置模板。
CoTryTask<std::optional<flat::ConfigInfo>> MgmtdStore::loadLatestConfig(kv::IReadOnlyTransaction &txn,
                                                                        flat::NodeType type) {
  // 前缀包含完整类型名及其长度，排除其他类型的配置。
  auto prefix = getConfigKeyPrefix(type);
  // 版本后缀已倒序编码，正向快照扫描只需取首条。
  auto listRes =
      co_await kv::TransactionHelper::listByPrefix(txn,
                                                   prefix,
                                                   kv::TransactionHelper::ListByPrefixOptions().withLimit(1));
  // 扫描失败要上报，不能让启动方误用默认配置。
  CO_RETURN_ON_ERROR(listRes);
  // 该节点类型可能尚未发布过配置。
  if (listRes->empty()) {
    // 返回空值，由配置获取器创建默认模板。
    co_return std::nullopt;
  }
  // 排除空结果后，限取一条的扫描必须恰好返回一项。
  if (listRes->size() != 1) {
    // 返回多条意味着扫描结果违反限制，拒绝任意挑选。
    co_return makeError(StatusCode::kDataCorruption,
                        fmt::format("List by limit = 1 but get {} items. prefix: {}", listRes->size(), prefix));
  }
  // 核对首条的类型以及键值版本，避免加载错配的最新配置。
  auto unpackRes = co_await unpackConfigInfo(listRes->front(), type);
  // 最新记录损坏时直接报错，不会自动回退到旧版本。
  CO_RETURN_ON_ERROR(unpackRes);
  // 调用方已指定类型，只需交还配置本身。
  co_return std::move(unpackRes->second);
}

// 精确版本查询直接访问复合键，无需扫描其他历史版本。
CoTryTask<std::optional<flat::ConfigInfo>> MgmtdStore::loadConfig(kv::IReadOnlyTransaction &txn,
                                                                  flat::NodeType type,
                                                                  flat::ConfigVersion version) {
  // 使用请求类型和版本生成与写入时相同的倒序键。
  auto key = getConfigKey(type, version);
  // 普通点读只解包值，缺键返回空值，此路径不再比对值内版本与请求版本。
  co_return co_await flat::ConfigInfo::load(txn, key);
}

// 更新方持有路由写锁，在同一事务中保存新表版本和全局路由版本。
CoTryTask<void> MgmtdStore::storeChainTable(kv::IReadWriteTransaction &txn,
                                            const flat::ChainTable &chainTable,
                                            bool compress,
                                            uint64_t compressMinSize) {
  // 以表号和版本定位记录，编码方式变化不影响键布局。
  auto key = getChainTableKey(chainTable.chainTableId, chainTable.chainTableVersion);
  // 先序列化原表，以实际字节数判断是否达到压缩阈值。
  auto raw = serde::serialize(chainTable);
  // 关闭压缩或小于阈值时使用普通格式，等于阈值则受开关控制。
  if (!compress || raw.size() < compressMinSize) {
    // 普通格式直接按原始长度检查，超限时不再尝试压缩。
    CO_RETURN_ON_ERROR(checkChainTableValueSize(chainTable, raw.size()));
    // 将原编号序列写入事务，等待上层统一提交版本和链表。
    co_return co_await txn.set(key, raw);
  }
  // 达到阈值后对链编号做差分并压缩整张表，即使压缩帧更大也不改选原值。
  auto valueRes = compressChainTableValue(chainTable);
  // 压缩失败时中止本轮事务，不回退到普通格式。
  CO_RETURN_ON_ERROR(valueRes);
  // 压缩路径按帧的实际长度检查，原表超限仍有可能写入。
  CO_RETURN_ON_ERROR(checkChainTableValueSize(chainTable, valueRes->size()));
  // 返回帧写入结果，提交成功后调用方发布的仍是原始链表。
  co_return co_await txn.set(key, *valueRes);
}

// 新主节点一次恢复所有表号下的各个版本。
CoTryTask<std::vector<flat::ChainTable>> MgmtdStore::loadAllChainTables(kv::IReadOnlyTransaction &txn) {
  // 用链表前缀排除独立存储的链成员记录。
  auto prefix = getChainTableKeyPrefix();
  // 在接管事务的同一快照中读齐各页。
  auto listRes = co_await kv::TransactionHelper::listByPrefix(txn, prefix, {});
  // 扫描失败时停止恢复，避免丢失历史版本。
  CO_RETURN_ON_ERROR(listRes);
  // 收集已恢复真实链编号的表对象。
  std::vector<flat::ChainTable> res;
  // 各版本可能采用不同编码，逐条判断。
  for (const auto &kv : *listRes) {
    // 从值识别压缩帧并在需要时还原差分序列。
    auto unpackRes = decodeChainTableValue(kv.value);
    // 任一版本无法还原时整批报错。
    CO_RETURN_ON_ERROR(unpackRes);
    // 移入已解码的链序列和描述，避免复制大表。
    res.push_back(std::move(*unpackRes));
  }
  // 接管方按值内表号和版本建立两级索引，此处未与键中的表号和版本交叉核对。
  co_return res;
}

// 成员调整和后台状态变更都通过此处覆盖单链当前记录。
CoTryTask<void> MgmtdStore::storeChainInfo(kv::IReadWriteTransaction &txn, const flat::ChainInfo &chainInfo) {
  // 以链编号定位，版本变化不会产生第二条链记录。
  auto key = getChainInfoKey(chainInfo.chainId);
  // 将链版本和成员列表一起写回，供后台持久化时复核。
  co_return co_await chainInfo.store(txn, key);
}

// 移除链时只删除这条链自身的持久记录。
CoTryTask<void> MgmtdStore::clearChainInfo(kv::IReadWriteTransaction &txn, flat::ChainId chainId) {
  // 根据被移除的链编号定位当前记录。
  auto key = getChainInfoKey(chainId);
  // 让外层移除操作统一提交删除和路由版本变更。
  co_return co_await txn.clear(key);
}

// 接管方用全量链记录初始化路由，停服操作也据此遍历成员。
CoTryTask<std::vector<flat::ChainInfo>> MgmtdStore::loadAllChains(kv::IReadOnlyTransaction &txn) {
  // 仅选择记录当前成员状态的链键空间。
  auto prefix = getChainInfoKeyPrefix();
  // 默认快照扫描不会为整个链范围增加读冲突检查。
  auto listRes = co_await kv::TransactionHelper::listByPrefix(txn, prefix, {});
  // 分页失败时不能将部分链当成完整拓扑。
  CO_RETURN_ON_ERROR(listRes);
  // 保存每条链的版本和有序成员列表。
  std::vector<flat::ChainInfo> res;
  // 对扫描出的每条链独立解包。
  for (const auto &kv : *listRes) {
    // 链编号取自值，批量路径不再解析键后缀。
    auto unpackRes = flat::ChainInfo::unpackFrom(kv.value);
    // 遇到损坏的成员记录时停止加载。
    CO_RETURN_ON_ERROR(unpackRes);
    // 接管时先按链成员建立目标索引，独立目标记录稍后只向已有条目合并信息。
    res.push_back(std::move(*unpackRes));
  }
  // 全部解码后才交回链集合。
  co_return res;
}

CoTryTask<void> MgmtdStore::storeRoutingInfo(kv::IReadWriteTransaction &txn, const flat::RoutingInfo &routingInfo) {
  CO_RETURN_ON_ERROR(co_await storeRoutingInfoVersion(txn, routingInfo.routingInfoVersion));
  for ([[maybe_unused]] const auto &[id, node] : routingInfo.nodes) {
    CO_RETURN_ON_ERROR(co_await storeNodeInfo(txn, toPersistentNode(node)));
  }
  for ([[maybe_unused]] const auto &[_, vm] : routingInfo.chainTables) {
    for ([[maybe_unused]] const auto &[_, table] : vm) {
      CO_RETURN_ON_ERROR(co_await storeChainTable(txn, table));
    }
  }
  for ([[maybe_unused]] const auto &[_, chain] : routingInfo.chains) {
    CO_RETURN_ON_ERROR(co_await storeChainInfo(txn, chain));
  }
  co_return Void{};
}

// 标签修改操作先在上层合并变更，再把整组标签写回。
CoTryTask<void> MgmtdStore::storeUniversalTags(kv::IReadWriteTransaction &txn,
                                               std::string_view id,
                                               const std::vector<flat::TagPair> &tags) {
  // 标识不能为空，否则生成的键只有公共前缀。
  if (id.empty()) {
    // 在发起事务写入前将空标识报告为参数错误。
    co_return makeError(StatusCode::kInvalidArg, "empty id");
  }
  // 将通用标识原文拼到标签前缀之后。
  auto key = getKeyForUniversalTags(id);
  // 序列化完整列表，空列表也有对应的值。
  auto value = serde::serialize(tags);
  // 提交后调用方更新内存标签表，通用标签变更不推进客户端路由版本。
  co_return co_await txn.set(key, value);
}

// 查询单个标识时只读取标签列表的快照。
CoTryTask<std::vector<flat::TagPair>> MgmtdStore::loadUniversalTags(kv::IReadOnlyTransaction &txn,
                                                                    std::string_view id) {
  // 空标识没有合法的业务记录可查。
  if (id.empty()) {
    // 参数有误时不返回表示无标签的空列表。
    co_return makeError(StatusCode::kInvalidArg, "empty id");
  }
  // 按写入时的拼接规则定位整组标签。
  auto key = getKeyForUniversalTags(id);
  // 快照点读不为该标签键增加读冲突范围。
  auto loadRes = co_await txn.snapshotGet(key);
  // 事务读取失败与标签不存在需要分开处理。
  CO_RETURN_ON_ERROR(loadRes);

  // 预置空列表作为缺键时的返回值。
  std::vector<flat::TagPair> tags;
  // 只有找到记录时才需要解码。
  if (loadRes->has_value()) {
    // 按标签对数组还原，损坏时向上返回错误。
    CO_RETURN_ON_ERROR(serde::deserialize(tags, loadRes->value()));
  }
  // 缺键与显式存入空数组在该接口下结果相同。
  co_return tags;
}

// 接管时从所有标签键的后缀重建标识到列表的对应关系。
CoTryTask<std::vector<std::pair<String, std::vector<flat::TagPair>>>> MgmtdStore::loadAllUniversalTags(
    kv::IReadOnlyTransaction &txn) {
  // 获取不带具体标识的公共前缀。
  auto prefix = getKeyPrefixForUniversalTags();
  // 按前缀在当前快照中读齐所有标签记录。
  auto loadRes = co_await kv::TransactionHelper::listByPrefix(txn, prefix, {});
  // 扫描失败时不交付部分标签集合。
  CO_RETURN_ON_ERROR(loadRes);

  // 结果同时拥有标识和标签列表，扫描缓冲区释放后仍可使用。
  std::vector<std::pair<String, std::vector<flat::TagPair>>> vec;
  // 每个键对应一个标识的完整列表。
  for (const auto &kv : *loadRes) {
    // 键提供标识，值提供序列化的标签对。
    const auto &[k, v] = kv;
    // 前缀之后必须至少有一个字节，才能还原非空标识。
    if (k.size() <= prefix.size()) {
      // 持久记录缺少标识属于数据损坏，终止整批恢复。
      co_return makeError(
          StatusCode::kDataCorruption,
          fmt::format("Key of UniversalTags should be longer than prefix. key: {}. prefix: {}", k, prefix));
    }
    // 去掉固定前缀，保留完整的原始标识。
    auto id = k.substr(prefix.size());
    // 每个标识使用独立的列表接收解码结果。
    std::vector<flat::TagPair> tags;
    // 值解析失败时拒绝将错误列表写入索引。
    CO_RETURN_ON_ERROR(serde::deserialize(tags, v));
    // 成对移入标识和标签，保持两者的归属关系。
    vec.emplace_back(std::move(id), std::move(tags));
  }
  // 接管方按返回的标识填充通用标签表。
  co_return vec;
}

// 直接删除标签键，与保存空标签列表的持久表示不同。
CoTryTask<void> MgmtdStore::clearUniversalTags(kv::IReadWriteTransaction &txn, std::string_view id) {
  // 检查标识以免把公共前缀当作业务键。
  if (id.empty()) {
    // 拒绝空标识，不向事务发出删除请求。
    co_return makeError(StatusCode::kInvalidArg, "empty id");
  }
  // 用与点查相同的标识原文构造待删除键。
  auto key = getKeyForUniversalTags(id);
  // 仅清除指定键，其余标识下的标签保持不变。
  co_return co_await txn.clear(key);
}

// 批量停服命令直接在调用方事务中调整路由，不经过服务内存写锁。
CoTryTask<void> MgmtdStore::shutdownAllChains(kv::IReadWriteTransaction &txn) {
  // 先普通读取全局版本，检测同时推进版本的路由写入。
  auto rivRes = co_await loadRoutingInfoVersion(txn);
  // 无法确定基准版本时不进行任何停服写入。
  CO_RETURN_ON_ERROR(rivRes);

  // 即使没有链需要改动，本次操作也会推进全局路由版本。
  ++rivRes->toUnderType();
  // 先在事务中写新版本，后续加载或改链失败时外层不会提交本轮修改。
  CO_RETURN_ON_ERROR(co_await storeRoutingInfoVersion(txn, *rivRes));

  // 在同一事务中快照加载所有链及其成员状态。
  auto chainsRes = co_await loadAllChains(txn);
  // 读取或解包失败时直接退回事务执行器。
  CO_RETURN_ON_ERROR(chainsRes);

  // 逐链计算停服结果，各条链独立决定是否需要升版。
  for (auto &ci : *chainsRes) {
    // 将服务中成员转为 LASTSRV，等待和同步中的成员转为 OFFLINE。
    auto newTargets = shutdownChain(ci.targets);
    // 已处于停服结果的链保留原版本并跳过写入。
    if (ci.targets != newTargets) {
      // 成员状态实际改变才递增该链自己的版本。
      ++ci.chainVersion.toUnderType();
      // 用停服后的有序列表替换本地副本中的旧成员状态。
      ci.targets = std::move(newTargets);
      // 将新链版本与成员一并写回，任一失败都中止本轮事务。
      CO_RETURN_ON_ERROR(co_await storeChainInfo(txn, ci));
    }
  }

  // 所有修改已加入事务，命令仍要等提交成功才报告停服成功。
  co_return Void{};
}

// 后台持久化任务验证租约和链版本后，按目标保存候选状态。
CoTryTask<void> MgmtdStore::storeTargetInfo(kv::IReadWriteTransaction &txn, const flat::TargetInfo &ti) {
  // 键只包含目标编号，链归属随目标值保存。
  auto key = getTargetInfoKey(ti.targetId);
  // 提交后后台任务再持写锁复查任期、目标归属和链版本，按已提交的副本回填位置和禁用时间基准。
  co_return co_await ti.store(txn, key);
}

// UpdateChain 仅在 REMOVE 分支清除独立目标记录，FORCE_REMOVE 保留该键。
CoTryTask<void> MgmtdStore::clearTargetInfo(kv::IReadWriteTransaction &txn, flat::TargetId tid) {
  // 以被移除的目标编号生成与后台写入相同的键。
  auto key = getTargetInfoKey(tid);
  // 删除与链升版一起提交，后台写入若因改链冲突而重试，会跳过链版本不符的候选。
  co_return co_await txn.clear(key);
}

// 按目标编号点查，调用方选择是否检测并发删除或改写。
CoTryTask<std::optional<flat::TargetInfo>> MgmtdStore::loadTargetInfo(kv::IReadOnlyTransaction &txn,
                                                                      flat::TargetId tid,
                                                                      bool snapshot) {
  // 复用范围扫描使用的大端目标键。
  auto key = getTargetInfoKey(tid);
  // 默认只需要快照中的状态，不依赖该键做写入校验。
  if (snapshot) {
    // 快照读取后解包，目标不存在时返回空值。
    co_return co_await flat::TargetInfo::snapshotLoad(txn, key);
  }
  // 关闭快照后使用普通读，在读写事务中为该目标建立读冲突范围。
  co_return co_await flat::TargetInfo::load(txn, key);
}

// 后台写目标时可借此核对候选采集以来链版本是否已变化。
CoTryTask<std::optional<flat::ChainInfo>> MgmtdStore::loadChainInfo(kv::IReadOnlyTransaction &txn,
                                                                    flat::ChainId cid,
                                                                    bool snapshot) {
  // 根据候选所属的链编号定位当前链记录。
  auto key = getChainInfoKey(cid);
  // 只观察链状态时可使用默认快照模式。
  if (snapshot) {
    // 读取事务快照中的链，缺失时交回空值。
    co_return co_await flat::ChainInfo::snapshotLoad(txn, key);
  }
  // 持久化任务每次执行事务回调都重建链缓存，同链候选共用这次普通读的结果。
  co_return co_await flat::ChainInfo::load(txn, key);
}

// 接管后的目标加载器分批读取独立记录，跨批次由调用方维护起点。
CoTryTask<std::vector<flat::TargetInfo>> MgmtdStore::loadTargetsFrom(kv::IReadOnlyTransaction &txn,
                                                                     flat::TargetId tid) {
  // 大端键使范围扫描按目标编号递增。
  auto beginKey = getTargetInfoKey(tid);
  // 包含给定起点，首批从零开始，后续传上批末编号加一。
  auto beginSel = kv::IReadOnlyTransaction::KeySelector(beginKey, true);
  // 将负一转换为无符号目标编号的最大值，限定扫描上界。
  auto endKey = getTargetInfoKey(flat::TargetId(-1));
  // 终点也包含在范围内，避免遗漏上界对应的键。
  auto endSel = kv::IReadOnlyTransaction::KeySelector(endKey, true);

  // 零表示不指定条数上限，每次只取一页，加载器另开只读事务续读，跨页不共享快照。
  auto res = co_await txn.snapshotGetRange(beginSel, endSel, 0);
  // 读取失败时调用方不会据此推进下一批起点。
  CO_RETURN_ON_ERROR(res);
  // 加载器用末条值内的目标编号推进游标，依赖编号与键一致，这里不解码键来核对。
  std::vector<flat::TargetInfo> targets;
  // 遍历本批值，以记录内部的目标编号作为身份。
  for (const auto &[_, v] : res->kvs) {
    // 解包目标归属、位置和禁用状态等字段。
    auto unpack = flat::TargetInfo::unpackFrom(v);
    // 单条解码失败时整批报错，避免跨过尚未恢复的目标。
    CO_RETURN_ON_ERROR(unpack);
    // 用库中的禁用时间重设持久化基准，若心跳已带来更新的时间，合并后仍能识别待写变化。
    unpack->disabledPersistTimestamp = unpack->disabledTimestamp;
    // 移入已校准时间戳的目标，保留扫描次序。
    targets.push_back(std::move(*unpack));
  }
  // 此处不返回 hasMore，加载器读到空页后仍须复查任期并补齐初始化标记，才记录本轮完成。
  co_return targets;
}

// 新增和更新映射都写入同一个按映射编号定位的记录。
CoTryTask<void> MgmtdStore::storeCrEcMappingInfo(kv::IReadWriteTransaction &txn, const flat::CrEcMappingInfo &mi) {
  // 用映射自身编号构造键，允许更新所引用的链表版本。
  auto key = getCrEcMappingInfoKey(mi.crEcMappingId);
  // 将两侧链表引用、分组大小和编码参数一起序列化写入。
  co_return co_await mi.store(txn, key);
}

// 移除映射操作只清理对应关系本身。
CoTryTask<void> MgmtdStore::clearCrEcMappingInfo(kv::IReadWriteTransaction &txn, flat::CrEcMappingId mid) {
  // 根据请求的映射编号定位待删除的键。
  auto key = getCrEcMappingInfoKey(mid);
  // 返回单键删除结果，由外层随全局路由版本一起提交。
  co_return co_await txn.clear(key);
}

// 按映射编号读取当前事务快照中的可选映射。
CoTryTask<std::optional<flat::CrEcMappingInfo>> MgmtdStore::loadCrEcMappingInfo(kv::IReadOnlyTransaction &txn,
                                                                                flat::CrEcMappingId mid) {
  // 构造与新增和更新操作一致的映射键。
  auto key = getCrEcMappingInfoKey(mid);
  // 快照读取不添加读冲突范围，缺键与反序列化失败分别返回。
  co_return co_await flat::CrEcMappingInfo::snapshotLoad(txn, key);
}

// 主节点接管时加载全部复制链表与纠删码链表的映射。
CoTryTask<std::vector<flat::CrEcMappingInfo>> MgmtdStore::loadAllCrEcMappingInfo(kv::IReadOnlyTransaction &txn) {
  // 将扫描限制在映射键空间，排除被引用的链表记录。
  auto prefix = getCrEcMappingInfoKeyPrefix();
  // 通过默认快照扫描收齐全部映射页。
  auto loadRes = co_await kv::TransactionHelper::listByPrefix(txn, prefix, {});
  // 任一页查询失败都中止接管所需的映射恢复。
  CO_RETURN_ON_ERROR(loadRes);

  // 结果仅保存映射对象，其内部已携带编号。
  std::vector<flat::CrEcMappingInfo> vec;
  // 逐条检查键是否有后缀并还原对应的映射值。
  for (const auto &kv : *loadRes) {
    // 分开取出用于检查长度的键和用于恢复对象的值。
    const auto &[k, v] = kv;
    // 至少需要一个后缀字节，此处没有校验完整编号宽度。
    if (k.size() <= prefix.size()) {
      // 缺少映射后缀时报告持久数据损坏。
      co_return makeError(
          StatusCode::kDataCorruption,
          fmt::format("Key of CrEcMapping should be longer than prefix. key: {}. prefix: {}", k, prefix));
    }
    // 取出的后缀未与值内编号比较，接管方实际按值中的编号建索引。
    auto id = k.substr(prefix.size());
    // 为当前记录单独构造映射对象，避免沿用上一条的字段。
    flat::CrEcMappingInfo info;
    // 解码两侧链表及编码参数，失败时不返回部分映射。
    CO_RETURN_ON_ERROR(serde::deserialize(info, v));
    // 将完整对象移入结果，保留值中声明的映射编号。
    vec.emplace_back(std::move(info));
  }
  // 接管方收到全部记录后再填充路由映射表。
  co_return vec;
}
}  // namespace hf3fs::mgmtd
