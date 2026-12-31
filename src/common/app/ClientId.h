#pragma once

#include "common/serde/Serde.h"
#include "common/utils/String.h"
#include "common/utils/SysResource.h"
#include "common/utils/Uuid.h"

namespace hf3fs {

// 客户端身份随元数据请求传递，主机名用于定位来源，身份比较只认 UUID。
struct ClientId {
  // 序列化时保留实例标识，文件会话有效性检查会排除全零 UUID。
  SERDE_STRUCT_TYPED_FIELD(Uuid, uuid, hf3fs::Uuid{});
  // 随请求携带主机名，显式构造时由传入值或本机查询结果覆盖字段默认值。
  SERDE_STRUCT_TYPED_FIELD(String, hostname, "<unknown host>");

 public:
  // 默认创建新身份，避免普通构造与请求中的零值占位混淆。
  ClientId()
      : ClientId(Uuid::random()) {}

  // 允许复用已有 UUID，并将调用方提供的主机名视图复制到自身。
  explicit ClientId(const Uuid &uuid, std::string_view hostname = "")
      : uuid(uuid),
        hostname(hostname) {
    // 只有未指定主机名时才查询本机，避免替换显式给出的来源。
    if (hostname.empty()) {
      // 依次查 NODE_NAME 和 HOSTNAME，已设置的空串也算命中，两者都未设置才调用 gethostname。
      auto hostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
      // 查询失败时仍保留给定 UUID，主机名保持传入的空字符串。
      if (hostnameRes) {
        // 将查询结果复制进成员，脱离局部结果对象的生命周期。
        this->hostname = *hostnameRes;
      }
    }
  }

  // 以最大 UUID 构造排序上界，主机名不影响其顺序。
  static ClientId max() { return ClientId{hf3fs::Uuid::max()}; }

  // 全零 UUID 表示未指定客户端，构造时仍走本机名称查询。
  static ClientId zero() { return ClientId{hf3fs::Uuid::zero()}; }

  // zero() built once per process. Copying it skips the host name lookup
  // (environment reads and gethostname(2)) that every construction performs.
  // 元数据请求的 ReqBase 用此引用初始化默认客户端，避免每次构造都查询主机名。
  static const ClientId &localZero() {
    // 首次查询失败也会缓存带空主机名的零标识，后续请求不会在这里重试。
    static const ClientId id = zero();
    // 返回只读引用，调用者复制后可独立填入真实身份。
    return id;
  }

  // 为新实例分配随机 UUID，允许调用方复用已知的主机名。
  static ClientId random(std::string_view hostname = "") { return ClientId{Uuid::random(), hostname}; }

  // SessionInfo::valid 据此排除全零 UUID，主机名不同也不能让零标识通过校验。
  bool operator==(const ClientId &other) const { return this->uuid == other.uuid; }

  // 有序容器按 UUID 排列，使键的等价关系与相等判断一致。
  bool operator<(const ClientId &other) const { return this->uuid < other.uuid; }
};
// 在编译期检查该身份能否作为请求字段进行序列化。
static_assert(serde::Serializable<ClientId>);

}  // namespace hf3fs

// 为以客户端身份为键的哈希容器提供与相等判断一致的散列规则。
template <>
struct std::hash<hf3fs::ClientId> {
  // 只对 UUID 求哈希，避免主机名变化把相等的键分到不同桶。
  size_t operator()(const hf3fs::ClientId &clientId) const { return std::hash<hf3fs::Uuid>()(clientId.uuid); }
};

FMT_BEGIN_NAMESPACE

// 日志同时展示实例标识与来源主机，便于定位同机的多个客户端。
template <>
struct formatter<hf3fs::ClientId> : formatter<std::string_view> {
  // 将身份写入调用方的格式化上下文。
  template <typename FormatContext>
  auto format(const hf3fs::ClientId &clientId, FormatContext &ctx) const {
    // 用十六进制呈现 UUID，并在其后附上主机名。
    return fmt::format_to(ctx.out(), "ClientId({})@{}", clientId.uuid.toHexString(), clientId.hostname);
  }
};

FMT_END_NAMESPACE
