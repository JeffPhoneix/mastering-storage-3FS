#include "AppInfo.h"

#include "common/net/ib/IBDevice.h"

namespace hf3fs::flat {
// 服务启动收集监听信息时，把一组服务与其共同使用的端点绑定。
ServiceGroupInfo::ServiceGroupInfo(const std::set<String> &ss, std::vector<net::Address> es)
    // 按迭代范围复制名称，使目标集合可用透明比较器查询。
    : services(ss.begin(), ss.end()),
      // 接管按值传入的地址序列，保留服务端公布的顺序。
      endpoints(std::move(es)) {}

// 通过反射比较服务名集合和端点向量，端点换序也会改变结果。
bool ServiceGroupInfo::operator==(const ServiceGroupInfo &other) const { return serde::equals(*this, other); }

// 仅传键时沿用空字符串作为值，适合仅判断是否存在的标签。
TagPair::TagPair(String k)
    : key(std::move(k)) {}

// 将调用方给出的键和值移入标签，后续不再依赖原字符串。
TagPair::TagPair(String k, String v)
    : key(std::move(k)),
      value(std::move(v)) {}

// 同名标签的值发生变化时也要让上层应用信息比较发现差异。
bool TagPair::operator==(const TagPair &other) const { return serde::equals(*this, other); }

// 保留布局号 1，复用旧字段编码发布标记、标签日期和补丁序号。
ReleaseVersion::ReleaseVersion(bool isReleaseVersion,
                               uint32_t tagDate,
                               uint16_t patchVersion,
                               uint32_t pipelineId,
                               uint32_t commitHashShort) {
  // 先标明构建是否来自发布分支，供同日版本排序使用。
  HelperV1::setIsReleaseVersion(*this, isReleaseVersion);
  // 将日期写到组合字段的高半部，初始低位来自默认值。
  HelperV1::setTagDate(*this, tagDate);
  // 补入低位序号，同时保留上一步写入的日期。
  HelperV1::setPatchVersion(*this, patchVersion);
  // 单独保存构建流水线，便于从展示文本追溯构建任务。
  HelperV1::setPipelineId(*this, pipelineId);
  // 保存提交短哈希，不影响布局一的排序。
  HelperV1::setCommitHashShort(*this, commitHashShort);
}

// 将已有的旧式版本分量装回原字段，不进行日期与序号打包。
ReleaseVersion ReleaseVersion::fromV0(uint8_t majorv,
                                      uint8_t minorv,
                                      uint8_t patchv,
                                      uint32_t shortH,
                                      uint64_t buildTimeInSec,
                                      uint32_t buildPipelineId) {
  // 默认对象采用新版布局，下面必须用传入的主版本覆盖。
  ReleaseVersion rv;
  // 此值同时控制解码方式，传零才进入旧版比较分支。
  rv.majorVersion = majorv;
  // 旧格式中该字节表示次版本号。
  rv.minorVersion = minorv;
  // 旧版补丁号直接放入独立的单字节字段。
  rv.patchVersion = patchv;
  // 若其他版本和构建信息都相同，旧版最终用短哈希区分。
  rv.commitHashShort = shortH;
  // 保存以秒为单位的构建时间，供旧版排序和日期显示。
  rv.buildTimeInSeconds = buildTimeInSec;
  // 流水线编号在旧版排序中优先于构建时间。
  rv.buildPipelineId = buildPipelineId;
  return rv;
}

// 用本次构建提供的旧式版本信息生成兼容记录。
ReleaseVersion ReleaseVersion::fromVersionInfoV0() {
  ReleaseVersion rv;
  // 以编译时主版本替换默认布局号。
  rv.majorVersion = VersionInfo::versionMajor();
  // 读取传统次版本号，保留旧版三段式编号。
  rv.minorVersion = VersionInfo::versionMinor();
  // 将编译时补丁号放在旧版独立字段。
  rv.patchVersion = VersionInfo::versionPatch();
  // 记录构建对应的提交，供旧版判等使用。
  rv.commitHashShort = VersionInfo::commitHashShort();
  // 这里写入实际构建秒数，不采用新版组合编码。
  rv.buildTimeInSeconds = VersionInfo::buildTimeInSeconds();
  // 取同一次构建的流水线编号补全旧版比较字段。
  rv.buildPipelineId = VersionInfo::buildPipelineId();
  return rv;
}

// 为启动信息和租约生成当前二进制的新版标识。
ReleaseVersion ReleaseVersion::fromVersionInfo() {
  // 发布分支标记决定同一标签日期下发布版与开发版的先后。
  return ReleaseVersion(VersionInfo::isReleaseBranch(),
                        // 构建标签提供新版排序的首要日期分量。
                        VersionInfo::gitTag(),
                        // gitTagSeqNum 返回 32 位无符号数，传入构造函数时只保留低 16 位。
                        VersionInfo::gitTagSeqNum(),
                        // 流水线编号和短哈希保留在显示文本中，均不参与新版比较。
                        VersionInfo::buildPipelineId(),
                        VersionInfo::commitHashShort());
}

// 模板的 releaseVersionCompare 和管理端续租的版本检查共用这套顺序。
std::strong_ordering ReleaseVersion::operator<=>(const ReleaseVersion &other) const {
  // 不同布局下相同字段含义不同，先单独比较布局号。
  if (majorVersion != other.majorVersion) {
    // 布局零排在布局一之前，跨布局无需读取组合字段。
    return majorVersion <=> other.majorVersion;
  }
  // 同布局才按对应的字段优先级逐项比较。
  switch (majorVersion) {
    // 旧版按下列顺序比较原始字段，首个非相等结果直接返回。
    case 0: {
#define CMP(method)                                               \
  do {                                                            \
    if (auto cmp = method <=> other.method; cmp != 0) return cmp; \
  } while (false)

      // 先比较传统的主、次、补丁三段版本号。
      CMP(majorVersion);
      CMP(minorVersion);
      CMP(patchVersion);
      // 版本号相同后优先比较流水线，再比较精确到秒的构建时间。
      CMP(buildPipelineId);
      CMP(buildTimeInSeconds);
      // 以提交短哈希作为旧版最后一个区分条件。
      CMP(commitHashShort);
      // 全部旧字段都相同才视为同一版本。
      return std::strong_ordering::equal;
#undef CMP
    }
    // 新版比较逻辑分量，跳过流水线和提交短哈希。
    case 1: {
#define CMP(method)                                                           \
  do {                                                                        \
    if (auto cmp = (method(*this)) <=> (method(other)); cmp != 0) return cmp; \
  } while (false)

      // 先按标签日期排序，日期不同时直接得出结果。
      CMP(HelperV1::getTagDate);
      // 同日 rel 小于 dev，开启版本检查时，即使 rel 补丁号更大也不能接管已有的 dev 租约。
      CMP(!HelperV1::getIsReleaseVersion);
      // 日期和分支类别都相同时才比较补丁序号。
      CMP(HelperV1::getPatchVersion);
      // 三项均相同即等价，即使由不同流水线构建。
      return std::strong_ordering::equal;
#undef CMP
    }
  }
  // 相同但不受支持的布局无法比较，进入致命日志路径。
  XLOGF(FATAL, "Shouldn't reach here: {}", majorVersion);
  return std::strong_ordering::equal;
}

// 判等沿用排序涉及的字段，避免构建信息在新版中额外造成不等。
bool ReleaseVersion::operator==(const ReleaseVersion &other) const {
  // 布局号不同直接判为不等，无需按任一布局解释另一方。
  if (majorVersion != other.majorVersion) return false;
  // 根据双方共有的布局选择判等字段。
  switch (majorVersion) {
    // 旧版需要核对全部六个存储字段。
    case 0: {
#define EQ(method) method == other.method
      // 提交或版本号任一不同就会短路，余下再核对构建秒数和流水线。
      return EQ(commitHashShort) && EQ(majorVersion) && EQ(minorVersion) && EQ(patchVersion) &&
             EQ(buildTimeInSeconds) && EQ(buildPipelineId);
#undef EQ
    }
    // 新版仅比较标签日期、发布标记与补丁序号。
    case 1: {
#define EQ(method) (method(*this)) == (method(other))
      // 通过访问器解包，忽略已不表示新版补丁号的旧字节。
      return EQ(HelperV1::getTagDate) && EQ(HelperV1::getIsReleaseVersion) && EQ(HelperV1::getPatchVersion);
#undef EQ
    }
  }
  // 双方布局相同但未知时无法安全判等，按致命错误处理。
  XLOGF(FATAL, "Shouldn't reach here: {}", majorVersion);
  return true;
}

// 将版本连同可追溯构建的信息转换成日志使用的文本。
String ReleaseVersion::toString() const {
  // 按布局决定构建时间字段应当作为秒数还是组合值解释。
  switch (majorVersion) {
    // 旧版以三段版本号开头，附加流水线、构建日期和提交标识。
    case 0:
      return fmt::format("{}.{}.{}-{}-{:%Y%m%d}-{:08x}",
                         majorVersion,
                         minorVersion,
                         patchVersion,
                         buildPipelineId,
                         // 用秒数还原 UTC 时间，展示时仅输出年月日。
                         hf3fs::UtcTime::from(std::chrono::seconds(buildTimeInSeconds)),
                         commitHashShort);
    // 新版用标签日期和分支类别代替旧版三段号的开头。
    case 1:
      return fmt::format("{}-{}-{}-{}-{:08x}",
                         getTagDate(),
                         // 发布标记映射为 rel 或 dev，便于识别同日不同构建类别。
                         getIsReleaseVersion() ? "rel" : "dev",
                         getPatchVersion(),
                         // 额外显示流水线与短哈希，便于区分排序等价的构建。
                         getPipelineId(),
                         getCommitHashShort());
  }
  // 未知布局触发致命日志，不能依赖后面的占位文本正常返回。
  XLOGF(FATAL, "Shouldn't reach here: {}", majorVersion);
  return "UNKNOWN";
}

// 将两种布局统一解释成是否为发布版的布尔值。
bool ReleaseVersion::HelperV1::getIsReleaseVersion(const ReleaseVersion &rv) {
  switch (rv.majorVersion) {
    // 旧记录未编码分支类别，兼容读取时一律视为发布版。
    case 0:
      return true;
    // 新布局将次版本字节的非零值解释为真。
    case 1:
      return rv.minorVersion;
  }
  // 未知布局没有可用的发布标记解释规则。
  XLOGF(FATAL, "Shouldn't reach here: {}", rv.majorVersion);
  return true;
}

// 把布尔标记编码为零或一，复用新版不再需要的次版本字节。
void ReleaseVersion::HelperV1::setIsReleaseVersion(ReleaseVersion &rv, bool isReleaseVersion) {
  rv.minorVersion = static_cast<uint8_t>(isReleaseVersion);
}

// 提供统一的标签日期读取入口，旧记录使用兼容常量。
uint32_t ReleaseVersion::HelperV1::getTagDate(const ReleaseVersion &rv) {
  switch (rv.majorVersion) {
    // 旧版固定返回 230626，不能从构建时间反推出标签日期。
    case 0:
      return 230626;
    // 右移丢弃低位补丁号，留下高 32 位日期。
    case 1:
      return static_cast<uint32_t>(rv.buildTimeInSeconds >> 32);
  }
  // 未知布局无法判断时间字段的含义，触发致命日志。
  XLOGF(FATAL, "Shouldn't reach here: {}", rv.majorVersion);
  return 0;
}

// 重写组合字段的高半部，低半部仍表示原补丁号。
void ReleaseVersion::HelperV1::setTagDate(ReleaseVersion &rv, uint32_t tagDate) {
  // 在覆盖整个字段前先取出要保留的低位。
  auto pv = getPatchVersion(rv);
  // 先扩展到 64 位再左移，为低位序号留出完整的 32 位。
  rv.buildTimeInSeconds = (static_cast<uint64_t>(tagDate) << 32) + pv;
}

// 读取补丁序号时依据布局选取独立字节或组合字段。
uint32_t ReleaseVersion::HelperV1::getPatchVersion(const ReleaseVersion &rv) {
  switch (rv.majorVersion) {
    // 旧版直接扩展单字节补丁号。
    case 0:
      return rv.patchVersion;
    // 用低 32 位掩码排除高位标签日期。
    case 1:
      return static_cast<uint32_t>(rv.buildTimeInSeconds & 0xFFFFFFFFu);
  }
  // 不支持的布局不能确定补丁位置，触发致命日志。
  XLOGF(FATAL, "Shouldn't reach here: {}", rv.majorVersion);
  return 0;
}

// 重写组合字段的低半部，保留现有标签日期。
void ReleaseVersion::HelperV1::setPatchVersion(ReleaseVersion &rv, uint32_t patchVersion) {
  // 必须先读出高位日期，避免设置补丁号时将其清零。
  auto td = getTagDate(rv);
  rv.buildTimeInSeconds = (static_cast<uint64_t>(td) << 32) + patchVersion;
}

// 流水线编号在两种布局中的存放位置相同，可直接读取。
uint32_t ReleaseVersion::HelperV1::getPipelineId(const ReleaseVersion &rv) { return rv.buildPipelineId; }

// 写流水线编号无需改动日期和补丁号所在的组合字段。
void ReleaseVersion::HelperV1::setPipelineId(ReleaseVersion &rv, uint32_t pipelineId) {
  rv.buildPipelineId = pipelineId;
}

// 直接读取共用的短哈希字段，供版本文本以十六进制输出。
uint32_t ReleaseVersion::HelperV1::getCommitHashShort(const ReleaseVersion &rv) { return rv.commitHashShort; }

// 保存用于区分源码提交的短哈希，保留原序列化布局。
void ReleaseVersion::HelperV1::setCommitHashShort(ReleaseVersion &rv, uint32_t commitHashShort) {
  rv.commitHashShort = commitHashShort;
}

// 心跳逐字段比较应用信息，布局 1 的版本若只换了流水线或提交哈希，仍视为同一版本。
bool FbsAppInfo::operator==(const FbsAppInfo &other) const { return serde::equals(*this, other); }

// 本地应用信息还需检查未列入公共心跳结构的集群和标签。
bool AppInfo::operator==(const AppInfo &other) const {
  // 标签向量按顺序比较，应用实例指针不参与身份判断。
  return FbsAppInfo::operator==(other) && clusterId == other.clusterId && tags == other.tags;
}

namespace {
// Filter addresses by IBConfig::remote_address_filter subnets.
// Only applies when IBManager is initialized and remote_address_filter is non-empty.
// Returns the original addresses unmodified if filtering is disabled or no subnet matches.
// 就地筛选调用方汇集的候选，context 用于标识未命中的服务或组。
void applySubnetFilter(std::vector<net::Address> &addresses, std::string_view context) {
  // IB 管理器尚未初始化时不能读取单例配置。
  if (!net::IBManager::initialized()) {
    // 保留现有候选，调用方仍可使用已按类型筛出的地址。
    return;
  }
  // 子网取自本进程的 IB 配置，匹配时不再区分候选地址的传输类型。
  const auto &filterSubnets = net::IBManager::instance().config().remote_address_filter();
  // 未设置子网限制或候选为空时，不需要进行地址匹配。
  if (filterSubnets.empty() || addresses.empty()) {
    // 直接返回也避免将上游未找到服务误报为子网不匹配。
    return;
  }
  // 用独立容器收集命中项，遍历期间保留原列表以便失败时记录。
  std::vector<net::Address> filtered;
  // 依次检查每个端点，保留命中地址在原列表中的相对顺序。
  for (const auto &addr : addresses) {
    // 将端点保存的 IPv4 数值转换为支持子网判断的地址对象。
    auto ip = folly::IPAddressV4::fromLong(addr.ip);
    // 同一地址只需命中任意一个配置子网。
    for (const auto &subnet : filterSubnets) {
      // 按子网的网络地址和掩码判断候选是否在允许范围内。
      if (ip.inSubnet(subnet.ip(), subnet.mask())) {
        // 保存完整端点，使原端口和传输类型随地址一起保留。
        filtered.push_back(addr);
        // 只结束当前地址的子网遍历，避免重叠子网重复添加同一项。
        break;
      }
    }
  }
  // 原候选非空却没有任何命中时，先记录上下文和全部原地址。
  if (filtered.empty()) {
    XLOGF(ERR, "No address matches configured subnets for {}, candidates: [{}]", context, fmt::join(addresses, ", "));
    // 全部未命中时返回空列表，不回退到过滤前的候选地址。
    addresses.clear();
  } else {
    // 用命中列表替换原候选，未匹配的端点不再交给调用方。
    addresses = std::move(filtered);
  }
}
}  // namespace

// 汇总指定服务在各组公布的地址，供管理客户端和元数据客户端选址。
std::vector<net::Address> extractAddresses(const std::vector<ServiceGroupInfo> &serviceGroups,
                                           std::string_view serviceName,
                                           std::optional<net::Address::Type> addressType,
                                           bool applyRemoteFilter) {
  // 将筛选结果存入独立向量，不修改路由表中的原始服务组。
  std::vector<net::Address> addresses;
  // 同一服务可能出现在多个组，命中后仍继续扫描后续组。
  for (const auto &group : serviceGroups) {
    // 只采集明确声明提供目标服务的组。
    if (group.services.contains(serviceName)) {
      // 按组内顺序追加匹配端点，跨组相同地址不会在这里去重。
      std::copy_if(group.endpoints.begin(),
                   group.endpoints.end(),
                   std::back_inserter(addresses),
                   // 未指定传输类型时全选，否则只接受类型完全一致的地址。
                   [&](const auto &addr) { return !addressType.has_value() || addr.type == *addressType; });
    }
  }
  // 默认限制远端子网，收集本机服务地址等调用可显式关闭。
  if (applyRemoteFilter) {
    // 汇总后统一过滤，零命中日志会给出目标服务名。
    applySubnetFilter(addresses, fmt::format("service '{}'", serviceName));
  }
  // Meta 客户端遇到空列表时仍保留该节点参与归属预测，只跳过连接候选和地址表的登记。
  return addresses;
}

// 按服务组位置取地址，存储 TargetMap 用下标零检查节点端点。
std::vector<net::Address> extractAddressesByIndex(const std::vector<ServiceGroupInfo> &serviceGroups,
                                                  size_t groupIndex,
                                                  std::optional<net::Address::Type> addressType,
                                                  bool applyRemoteFilter) {
  // 预置空结果，使不存在的组和没有匹配地址的组采用相同返回形式。
  std::vector<net::Address> addresses;
  // 在访问向量前检查零基下标，空向量也会进入此分支。
  if (groupIndex >= serviceGroups.size()) {
    // 越界直接返回，不尝试改选其他组。
    return addresses;
  }
  // 只读取指定组，不再检查该组声明的服务名称。
  const auto &group = serviceGroups[groupIndex];
  // 从组内逐个复制符合传输约束的端点。
  std::copy_if(group.endpoints.begin(), group.endpoints.end(), std::back_inserter(addresses), [&](const auto &addr) {
    // 类型为空时短路通过，避免解引用空的可选值。
    return !addressType.has_value() || addr.type == *addressType;
  });
  // 关闭远端过滤时保留该组所有通过类型筛选的地址。
  if (applyRemoteFilter) {
    // 启用过滤时用组下标标识本次子网检查。
    applySubnetFilter(addresses, fmt::format("service group {}", groupIndex));
  }
  // 返回独立的地址列表，原服务组仍由调用方持有。
  return addresses;
}

// 存储消息发送端用此入口跨服务组收集节点的 RDMA 地址。
std::vector<net::Address> extractAllAddresses(const std::vector<ServiceGroupInfo> &serviceGroups,
                                              std::optional<net::Address::Type> addressType,
                                              bool applyRemoteFilter) {
  // 结果独立于节点信息，后续子网筛选只改变本地副本。
  std::vector<net::Address> addresses;
  // 无需服务名匹配，所有组都向同一候选列表贡献端点。
  for (const auto &group : serviceGroups) {
    // 按组的原始顺序追加，保留跨组出现的重复项。
    std::copy_if(group.endpoints.begin(), group.endpoints.end(), std::back_inserter(addresses), [&](const auto &addr) {
      // 指定 RDMA 等类型时会剔除其他类型，未指定时全部保留。
      return !addressType.has_value() || addr.type == *addressType;
    });
  }
  // 远端过滤开关作用于合并后的整份列表。
  if (applyRemoteFilter) {
    // 仅当全部候选都未命中时才会报告跨组匹配失败。
    applySubnetFilter(addresses, "all service groups");
  }
  // 返回筛选结果，存储调用方再将其构造成 AddressList。
  return addresses;
}

// 按键定位标签，节点禁用检查只关心该键是否存在。
int findTag(const std::vector<TagPair> &tags, std::string_view tag) {
  // 从向量起点依次查找，使重复键始终返回首个位置。
  for (int i = 0; i < static_cast<int>(tags.size()); ++i) {
    // 命中即返回零基下标，无需比较标签值。
    if (tags[i].key == tag) return i;
  }
  // 负一表示不存在，与首项下标零区分。
  return -1;
}

// 启用节点时通过此入口移除禁用标记。
bool removeTag(std::vector<TagPair> &tags, std::string_view tag) {
  // 迭代器直接指向待删元素，省去按下标再次定位。
  for (auto it = tags.begin(); it != tags.end(); ++it) {
    // 按键删除，无论该标签是否携带值。
    if (it->key == tag) {
      // 擦除后当前位置及其后的迭代器失效。
      tags.erase(it);
      // 立即结束遍历，只移除首个命中项。
      return true;
    }
  }
  // 未找到时保持向量不变，并向调用方报告没有删除。
  return false;
}
}  // namespace hf3fs::flat
