#pragma once

#include <compare>
#include <scn/tuple_return.h>

#include "common/app/NodeId.h"
#include "common/serde/SerdeComparisons.h"
#include "common/serde/SerdeHelper.h"
#include "common/utils/Address.h"
#include "common/utils/UtcTime.h"
#include "common/utils/VersionInfo.h"

namespace hf3fs {

// 应用信息仅保存指向运行实例的指针，不要求在这里引入完整定义。
class ApplicationBase;

}

namespace hf3fs::flat {

// 将共享一组监听端点的服务名一起上报，供路由消费者按服务选址。
struct ServiceGroupInfo : public serde::SerdeHelper<ServiceGroupInfo> {
  // 默认空组尚未声明服务，也没有可选端点。
  ServiceGroupInfo() = default;
  // 从服务端提供的名称集合和地址列表构建可独立保存的组信息。
  ServiceGroupInfo(const std::set<String> &ss, std::vector<net::Address> es);

  // 服务集合或端点序列发生变化都会影响组的相等判断。
  bool operator==(const ServiceGroupInfo &other) const;

  // 透明比较器允许直接用服务名视图查询，无需构造临时字符串。
  SERDE_STRUCT_FIELD(services, (std::set<String, std::less<>>{}));
  // 保存该组公布的地址及其顺序，筛选时可以按传输类型取子集。
  SERDE_STRUCT_FIELD(endpoints, std::vector<net::Address>{});
};

// 以字符串键值对表示节点标签，空值可用于仅靠键存在就生效的标记。
struct TagPair : public serde::SerdeHelper<TagPair> {
  // 默认构造留下空键和空值，供后续填充。
  TagPair() = default;
  // 仅给出键时构造无值标记，例如禁用节点的标签。
  explicit TagPair(String k);
  // 同时提供键和值时可表达节点所在的流量区域。
  TagPair(String k, String v);

  // 标签相等要求值也一致，与仅按键查找的 findTag 区分。
  bool operator==(const TagPair &other) const;

  // 管理端按键查找或移除标签，模板渲染也以此键建立映射。
  SERDE_STRUCT_FIELD(key, String{});
  // 流量区域选择会将此值与允许的区域列表匹配。
  SERDE_STRUCT_FIELD(value, String{});
};

// 在同一套序列化字段中兼容两种版本布局，管理端续租可用其排序阻止版本回退。
struct ReleaseVersion : public serde::SerdeHelper<ReleaseVersion> {
  // 默认采用布局一，未填充的发布标记为假，日期和补丁序号为零。
  ReleaseVersion() = default;

  // 新版先比标签日期，同日先排发布版再排开发版，分支类别相同才比补丁序号。
  ReleaseVersion(bool isReleaseVersion,
                 uint32_t tagDate,
                 uint16_t patchVersion,
                 uint32_t pipelineId,
                 uint32_t commitHashShort);

  // 直接填充旧版字段，调用方传入的主版本也决定后续解码分支。
  static ReleaseVersion fromV0(uint8_t majorv,
                               uint8_t minorv,
                               uint8_t patchv,
                               uint32_t shortH,
                               uint64_t buildTimeInSec,
                               uint32_t buildPipelineId);

  // 从当前二进制的传统版本号和构建时间生成旧式记录。
  static ReleaseVersion fromVersionInfoV0();
  // 启动时用构建标签和分支信息构造随应用上报的版本。
  static ReleaseVersion fromVersionInfo();

  // 先比较布局号，布局相同时再按对应版本规则排序。
  std::strong_ordering operator<=>(const ReleaseVersion &other) const;
  // 与排序采用相同的判等依据，新版允许不同构建对应同一版本。
  bool operator==(const ReleaseVersion &other) const;

  // 旧布局没有独立标签日期，读取时使用固定兼容值。
  uint32_t getTagDate() const { return HelperV1::getTagDate(*this); }

  // 读取逻辑补丁序号，屏蔽两种布局存放位置和位宽的差异。
  uint32_t getPatchVersion() const { return HelperV1::getPatchVersion(*this); }

  // 旧版统一按发布版解释，新版读取保存的分支标记。
  bool getIsReleaseVersion() const { return HelperV1::getIsReleaseVersion(*this); }

  // 返回用于追溯构建任务的流水线编号。
  uint32_t getPipelineId() const { return HelperV1::getPipelineId(*this); }

  // 取得短提交哈希，便于定位产生该版本的源码。
  uint32_t getCommitHashShort() const { return HelperV1::getCommitHashShort(*this); }

  // 输出包含构建信息，因此两个相等的新版对象仍可能显示为不同字符串。
  String toString() const;

 private:
  // 通过静态方法读写外层版本对象，下面的示意成员不参与实际编码。
  struct HelperV1 {
    // 解码时兼容没有发布标记的旧记录。
    static bool getIsReleaseVersion(const ReleaseVersion &rv);
    // 在新版记录中复用原次版本字节存储发布标记。
    static void setIsReleaseVersion(ReleaseVersion &rv, bool isReleaseVersion);
    // 按布局选择兼容日期或组合字段的高半部。
    static uint32_t getTagDate(const ReleaseVersion &rv);
    // 写标签日期时保留已有的低位补丁号。
    static void setTagDate(ReleaseVersion &rv, uint32_t tagDate);
    // 旧版取独立字节，新版取组合字段低 32 位。
    static uint32_t getPatchVersion(const ReleaseVersion &rv);
    // 写入补丁序号时保留高位标签日期。
    static void setPatchVersion(ReleaseVersion &rv, uint32_t patchVersion);
    // 两种布局共用原流水线字段，无需解包。
    static uint32_t getPipelineId(const ReleaseVersion &rv);
    // 保存构建任务编号，供版本文本展示。
    static void setPipelineId(ReleaseVersion &rv, uint32_t pipelineId);
    // 从共用字段读取提交标识，旧版排序也会用到它。
    static uint32_t getCommitHashShort(const ReleaseVersion &rv);
    // 将短哈希写入版本记录中独立的 32 位字段。
    static void setCommitHashShort(ReleaseVersion &rv, uint32_t commitHashShort);

   private:
    // just for demonstration
    // structVersion_ <=> rv.majorVersion
    // isReleaseVersion_ <=> rv.minorVersion
    // <tagDate_, patchVersion_> <=> rv.buildTimeInSeconds
    // pipelineId_ <=> rv.pipelineId
    // commitHashShort_ <=> rv.commitHashShort
    const uint8_t structVersion_ = 1;
    bool isReleaseVersion_ = false;
    uint32_t patchVersion_ = 0;
    uint32_t tagDate_ = 0;
    uint32_t pipelineId_ = 0;
    uint32_t commitHashShort_ = 0;
  };

  // NOTE: other fields are just for storage when majorVersion != 0
  // 布局选择值为零时解释为旧版，为一时按新规则解码。
  SERDE_STRUCT_FIELD(majorVersion, uint8_t(1));
  // 旧版的次版本号在新版中改存发布标记。
  SERDE_STRUCT_FIELD(minorVersion, uint8_t(0));
  // 仅旧版从此字节读取补丁号，新版补丁号另存于组合字段。
  SERDE_STRUCT_FIELD(patchVersion, uint8_t(0));
  // 两种布局都保留短提交哈希，只有旧版将其计入判等。
  SERDE_STRUCT_FIELD(commitHashShort, uint32_t(0));
  // 旧版保存构建时间秒数，新版高 32 位为标签日期、低 32 位为补丁号。
  SERDE_STRUCT_FIELD(buildTimeInSeconds, uint64_t(0));
  // 构建流水线编号沿用原字段，新版仅将它用于追溯构建。
  SERDE_STRUCT_FIELD(buildPipelineId, uint32_t(0));
};

// 心跳携带的应用信息，管理端比较这些字段以识别节点信息变化。
struct FbsAppInfo : public serde::SerdeHelper<FbsAppInfo> {
  // 逐字段采用各自的相等规则，包括版本自身的判等语义。
  bool operator==(const FbsAppInfo &other) const;

  // 路由表按节点编号定位记录，零值不能通过服务端心跳检查。
  SERDE_STRUCT_FIELD(nodeId, NodeId(0));
  // 记录应用所在主机，渲染模板时可用 app.hostname 读取。
  SERDE_STRUCT_FIELD(hostname, String{});
  // 配合主机名区分同机进程，渲染时也可按进程号取值。
  SERDE_STRUCT_FIELD(pid, uint32_t(0));
  // 客户端从节点公布的服务组中按服务名或组下标提取地址。
  SERDE_STRUCT_FIELD(serviceGroups, std::vector<ServiceGroupInfo>{});
  // 携带当前二进制的发布信息，与动态配置版本分开维护。
  SERDE_STRUCT_FIELD(releaseVersion, ReleaseVersion{});
  // 在主机名之外保留应用上报的容器组名称。
  SERDE_STRUCT_FIELD(podname, String{});
};

// 在心跳公共字段上补充本地渲染上下文和运行实例入口。
struct AppInfo : FbsAppInfo {
  // 在公共字段之外还比较集群和有序标签列表，忽略 app 指针。
  bool operator==(const AppInfo &other) const;

  // 标识应用所属集群，管理客户端初始化和模板渲染都会读取。
  String clusterId;
  // 模板按键展开标签，同名键后写的值覆盖先写的值。
  std::vector<TagPair> tags;
  // 借用应用实例，MetaServer 依此选择实例级 Core 服务或全局应用入口。
  ApplicationBase *app = nullptr;
};

// Extract addresses from service groups matching the given service name.
// - addressType: if set, only return addresses of this type (TCP/RDMA/etc.)
// - applyRemoteFilter: if true (default), filter addresses by IBConfig::remote_address_filter subnets.
//   When remote_address_filter is not configured (empty), no filtering is applied regardless of this flag.
// 跨组汇集指定服务的端点，实际执行子网过滤却无一命中时返回空列表。
std::vector<net::Address> extractAddresses(const std::vector<ServiceGroupInfo> &serviceGroups,
                                           std::string_view serviceName,
                                           std::optional<net::Address::Type> addressType = std::nullopt,
                                           bool applyRemoteFilter = true);

// Extract addresses from a specific service group by index.
// - groupIndex: index into serviceGroups vector. Returns empty if out of range.
// - addressType: if set, only return addresses of this type (TCP/RDMA/etc.)
// - applyRemoteFilter: if true (default), filter addresses by IBConfig::remote_address_filter subnets.
//   When remote_address_filter is not configured (empty), no filtering is applied regardless of this flag.
// 仅查询指定下标的组，越界与筛选后无候选均返回空列表。
std::vector<net::Address> extractAddressesByIndex(const std::vector<ServiceGroupInfo> &serviceGroups,
                                                  size_t groupIndex,
                                                  std::optional<net::Address::Type> addressType = std::nullopt,
                                                  bool applyRemoteFilter = true);

// Extract addresses from ALL service groups (no service name filtering).
// - addressType: if set, only return addresses of this type (TCP/RDMA/etc.)
// - applyRemoteFilter: if true (default), filter addresses by IBConfig::remote_address_filter subnets.
//   When remote_address_filter is not configured (empty), no filtering is applied regardless of this flag.
// 跨组汇总地址，存储客户端用它提取节点的全部 RDMA 端点。
std::vector<net::Address> extractAllAddresses(const std::vector<ServiceGroupInfo> &serviceGroups,
                                              std::optional<net::Address::Type> addressType = std::nullopt,
                                              bool applyRemoteFilter = true);

// 管理端按此键是否存在判定禁用标记，无需解析标签值。
inline constexpr auto kDisabledTagKey = "Disable";
// 流量区域选择只检查此键对应的区域名称。
inline constexpr auto kTrafficZoneTagKey = "TrafficZone";

// 返回首个同名键的零基下标，未找到时返回负一。
int findTag(const std::vector<TagPair> &tags, std::string_view tag);
// 只删除首个同名标签，返回值说明是否实际移除了元素。
bool removeTag(std::vector<TagPair> &tags, std::string_view tag);
}  // namespace hf3fs::flat

FMT_BEGIN_NAMESPACE

// 让日志使用版本自身的布局规则输出可读文本。
template <>
struct formatter<hf3fs::flat::ReleaseVersion> : formatter<std::string_view> {
  // 将当前版本的展示字符串写入调用方提供的输出位置。
  template <typename FormatContext>
  auto format(const hf3fs::flat::ReleaseVersion val, FormatContext &ctx) const -> decltype(ctx.out()) {
    // 复用版本编码对应的文本格式，避免另行解读组合字段。
    return fmt::format_to(ctx.out(), "{}", val.toString());
  }
};

// 为有值标签和仅作标记的标签提供两种输出形式。
template <>
struct formatter<hf3fs::flat::TagPair> : formatter<std::string_view> {
  // 根据值是否为空选择标签在日志中的表示。
  template <typename FormatContext>
  auto format(const hf3fs::flat::TagPair val, FormatContext &ctx) const -> decltype(ctx.out()) {
    // 空值标记直接显示键名，省略等号。
    if (val.value.empty()) {
      return fmt::format_to(ctx.out(), "{}", val.key);
    }
    // 有值时保留键值对应关系，便于辨认流量区域等信息。
    return fmt::format_to(ctx.out(), "{}={}", val.key, val.value);
  }
};

FMT_END_NAMESPACE
