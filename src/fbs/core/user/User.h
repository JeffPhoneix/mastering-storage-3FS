#pragma once

#include "common/serde/Serde.h"
#include "common/utils/Duration.h"
#include "common/utils/StrongType.h"
#include "common/utils/Transform.h"
#include "common/utils/UtcTimeSerde.h"

namespace hf3fs::flat {
// 用户编号用于定位用户记录，也用于和 inode 属主比较，零值代表文件权限检查中的超级用户。
STRONG_TYPEDEF(uint32_t, Uid);
// 主组和附加组共用组编号类型，避免把用户编号直接当成组编号参与匹配。
STRONG_TYPEDEF(uint32_t, Gid);
// todo: add a format func for permission
// 保存 inode 的权限位，Acl 按属主、所属组或其他用户选择对应的位段。
STRONG_TYPEDEF(uint32_t, Permission);

// 令牌拥有自己的字符串存储，单独定义类型以便可读序列化时隐藏凭据。
struct Token : public std::string {
  // 沿用字符串构造方式，反序列化时可直接从输入视图复制令牌。
  using std::string::string;
  // 允许把令牌生成结果或轮换时传入的字符串视图赋给已有字段。
  using std::string::operator=;
  // 默认构造得到空串，创建用户时由 UserStore 决定是否生成新凭据。
  Token() = default;
  // 从仍由调用方持有的字符串复制内容，使令牌不依赖原字符串的生命周期。
  Token(const std::string &o)
      : std::string(o) {}
  // 接收临时字符串时移交其存储，供请求对象持有。
  Token(std::string &&o)
      : std::string(std::move(o)) {}
};

// Abilities granted to a user beyond its inode permissions, as a bit set. Persisted in UserAttr; unknown bits of
// newer versions are kept. Readable form: comma-separated names, unknown bits in hex, "none" when empty.
// 用户额外能力随账户保存，元数据服务在认证后按本次操作身份取用。
class UserCapabilities {
 public:
  // 每项能力占独立位，管理命令可用同一掩码批量授予或撤销。
  enum Capability : uint64_t {
    // "chown-transfer": transfer an inode the user owns to another ordinary user, see SetAttr::chownTransfer.
    // 非零 UID 的属主可申请转让，接收者须已登记、UID 非零且没有 root、admin 或此能力。
    kChownTransfer = 1ull << 0,
  };

  // 默认不授予能力，从已有掩码构造时保留当前版本尚未命名的位。
  constexpr UserCapabilities(uint64_t bits = 0)
      : bits_(bits) {}
  // 允许二进制序列化按对象内容复制位集，名称仅用于可读表示。
  using is_serde_copyable = void;

  // 检查指定掩码是否有任一位命中，SetAttr 用它判断转移资格。
  bool has(Capability capability) const { return bits_ & capability; }
  // 未知位也计入集合，只有全部为零才表示没有能力。
  bool empty() const { return bits_ == 0; }
  // 向 UserStore 暴露完整掩码，便于增删指定能力时保留其余位。
  uint64_t toUnderType() const { return bits_; }
  // 比较整个掩码，只有未知位发生变化时也能识别账户更新。
  bool operator==(const UserCapabilities &) const = default;

  // Names separated by commas; empty or "none" for no capability.
  // 管理命令可传入能力名和十六进制掩码，任一项非法就返回参数错误。
  static Result<UserCapabilities> parse(std::string_view names);
  // 按名称表顺序输出已知能力，剩余位合并为可再次解析的十六进制值。
  std::string toString() const;

  // 可读序列化与管理命令展示使用相同的能力名称。
  std::string serdeToReadable() const { return toString(); }
  // 读取可读形式时向上层传递解析错误，避免静默丢弃不识别的项。
  static Result<UserCapabilities> serdeFromReadable(std::string_view str) { return parse(str); }

 private:
  // 保留全部 64 位，增量修改时无需先把每一位翻译成名称。
  uint64_t bits_;
};

// 请求携带操作身份和凭据，服务端认证后还会在此对象中填写本次请求的权限信息。
struct UserInfo {
  // 实际要以此用户身份访问文件，特权令牌的持有人可以与该用户不同。
  SERDE_STRUCT_FIELD(uid, Uid());
  // 普通令牌须匹配登记主组，持有者有 root 标志时沿用请求的主组。
  SERDE_STRUCT_FIELD(gid, Gid());
  // 认证通过后通常改用操作账户的附加组，只有允许任意身份且令牌持有者有 root 标志时才沿用请求列表。
  SERDE_STRUCT_FIELD(groups, std::vector<Gid>());
  // 提交给服务端验证的凭据，二进制请求中保留原文。
  SERDE_STRUCT_FIELD(token, Token{});

 public:
  // 仅提供用户、主组和令牌时，附加组从空列表开始。
  UserInfo(Uid uid, Gid gid, std::string token);
  // 可显式携带附加组，省略身份参数时编号为零且凭据为空，构造本身不做认证。
  UserInfo(Uid uid = {}, Gid gid = {}, std::vector<Gid> groups = {}, std::string token = {});

  // 按请求的用户编号判断文件操作身份，不查询令牌持有人的特权标志。
  bool isRoot() const;
  // 目标组既可以是主组，也可以出现在附加组中。
  bool inGroup(Gid group) const;
  // 比较传输的四个字段，附加组顺序也影响相等结果。
  bool operator==(const UserInfo &o) const;
  // 只比较用户、主组和凭据，允许两份身份的附加组不同。
  static bool compareUserAndToken(const UserInfo &a, const UserInfo &b);

  // Per-request, NOT serialized: set by the server after authentication when the
  // presented token is a read-only token. Servers reject write operations when true.
  // Deliberately excluded from the SERDE fields and from operator== / compareUserAndToken.
  // 只读限制跟随出示的令牌，即使代行其他用户身份也保留，元数据写请求据此被拒绝。
  bool readonly = false;
  // Per-request, NOT serialized: set by the server after authentication from UserAttr::capabilities of the acting
  // user. Excluded from the SERDE fields and comparisons like `readonly`.
  // MetaOperator::setAttr 在认证前清空能力，启用认证且允许任意身份时，prepareTransfer 会按转让者的 UID 补查。
  UserCapabilities capabilities;
};

// 记录一枚令牌及其截止时间，供轮换后验证仍处于宽限期的旧凭据。
struct TokenAttr {
  // 保留原读写令牌，验证对应的只读凭据时由上层重新派生。
  SERDE_STRUCT_FIELD(token, Token{});
  // 截止时间使用 UTC，零值表示无限期，非零时到达该时刻即失效。
  SERDE_STRUCT_FIELD(endTime, UtcTime());  // 0 means endless
 public:
  // 用调用方给定的同一时刻判断该条目能否通过校验或继续保留。
  bool active(UtcTime now) const;
  // 只检查是否设置期限，不判断有限期限是否已过。
  bool isEndless() const;

  // 令牌文本和截止时间都相同才视为同一条记录。
  bool operator==(const TokenAttr &other) const;
};

// UserStore 按用户编号将整份账户属性序列化到键值存储，认证也可读取其缓存副本。
struct UserAttr {
  // 管理命令展示的账户名，按编号查找用户时无需用它作键。
  SERDE_STRUCT_FIELD(name, std::string());
  // 当前长期读写令牌直接参与匹配，轮换时可转入有期限的列表。
  SERDE_STRUCT_FIELD(token, Token{});  // the only one endless token
  // 创建账户时主组编号取自用户编号，普通请求需同时匹配这两个编号。
  SERDE_STRUCT_FIELD(gid, Gid());
  // 保存账户的附加组，常规认证成功后提供给请求做组权限判断。
  SERDE_STRUCT_FIELD(groups, std::vector<Gid>());
  // 标记令牌持有人能否代行其他身份，与请求本身的用户编号是否为零分开判断。
  SERDE_STRUCT_FIELD(root, false);
  // 历史条目可能已过期，验证时从末尾回查，只有保留旧主令牌的轮换才会清理过期项。
  SERDE_STRUCT_FIELD(tokens, std::vector<TokenAttr>());  // tokens with ttl
  // 旧记录可能缺少此字段，UserStore 读取后用查询键中的编号补齐。
  SERDE_STRUCT_FIELD(uid, Uid());
  // 管理服务据此检查管理员资格，该标志本身不授予代行身份的权限。
  SERDE_STRUCT_FIELD(admin, false);
  // 持久化额外授权，管理命令可整体替换或按位增删。
  SERDE_STRUCT_FIELD(capabilities, UserCapabilities());

 public:
  // 仅比对本记录中的读写令牌及期限，格式解码和只读令牌校验由 validateUserToken 负责。
  Result<Void> validateToken(std::string_view token, UtcTime now) const;

  // 调用方须先确认新令牌属于该账户且可读写，超限返回时副本中的部分历史令牌可能已被移走。
  Result<Void> addNewToken(std::string_view token,
                           UtcTime now,
                           // 为真时仅替换主令牌，保留历史列表并跳过数量检查，user-set-token 默认传假。
                           bool invalidateExisted = true,
                           // 保留旧令牌时，新长期令牌与历史条目合计必须严格小于此值。
                           size_t maxTokens = 5,
                           // 仅为刚被替换的长期令牌设置宽限期，默认从本次轮换起算七天。
                           Duration tokenLifetimeExtendLength = Duration(std::chrono::days(7)));

  // 逐字段判断账户是否变化，供 UserStore 决定是否写回整条记录。
  bool operator==(const UserAttr &other) const;
};

}  // namespace hf3fs::flat

FMT_BEGIN_NAMESPACE

// 为请求身份提供日志格式，只展示用户和组编号，避免把令牌写入权限错误消息。
template <>
struct formatter<hf3fs::flat::UserInfo> : formatter<std::string_view> {
  template <typename FormatContext>
  // 将身份写到调用方提供的格式化上下文，并返回写入后的迭代器。
  auto format(const hf3fs::flat::UserInfo &user, FormatContext &ctx) const {
    // 按原顺序提取附加组的数值编号，供下方拼成逗号分隔的列表。
    auto groups = transformTo<std::vector>(std::span{user.groups.begin(), user.groups.size()},
                                           [](hf3fs::flat::Gid gid) { return gid.toUnderType(); });
    // 主组单独展示，附加组为空时仍保留列表括号。
    return fmt::format_to(ctx.out(),
                          "(uid {}, gid {}, groups ({}))",
                          user.uid.toUnderType(),
                          user.gid.toUnderType(),
                          fmt::join(groups.begin(), groups.end(), ","));
  }
};

FMT_END_NAMESPACE

// 令牌在二进制传输和人可读输出中采用不同表示。
template <>
struct ::hf3fs::serde::SerdeMethod<::hf3fs::flat::Token> {
  // 返回借用原字符串的视图，序列化读取期间必须保持令牌存活。
  static auto serdeTo(const ::hf3fs::flat::Token &o) { return std::string_view{o}; }
  // 复制输入字节，使解码后的令牌可以独立于接收缓冲区存活。
  static Result<::hf3fs::flat::Token> serdeFrom(std::string_view in) { return ::hf3fs::flat::Token{in}; }
  // 可读输出固定为占位文本，无法据此还原真实凭据。
  static constexpr std::string_view serdeToReadable(const ::hf3fs::flat::Token &) { return "SECRET TOKEN"; };
};

// 请求身份的可读输出统一使用上面的日志格式。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::flat::UserInfo> {
  // 只输出身份编号和组列表，跳过令牌及服务端临时授权字段。
  static std::string serdeToReadable(hf3fs::flat::UserInfo user) { return fmt::format("{}", user); }
};
