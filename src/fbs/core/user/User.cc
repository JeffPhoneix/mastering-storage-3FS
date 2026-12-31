#include "User.h"

#include <algorithm>
#include <charconv>
#include <fmt/ranges.h>
#include <utility>
#include <vector>

#include "common/serde/SerdeComparisons.h"

namespace hf3fs::flat {
namespace {
// 解析和展示共用这张表，表中顺序决定多项已知能力的输出顺序。
constexpr std::pair<std::string_view, UserCapabilities::Capability> kCapabilityNames[] = {
    // 管理命令中的 chown-transfer 对应改属主时检查的能力位。
    {"chown-transfer", UserCapabilities::kChownTransfer},
};

// 解析已去掉前缀的十六进制位集，调用方只在成功时使用输出参数 value。
bool parseHex(std::string_view str, uint64_t &value) {
  // 按视图给出的字节范围读取无符号数，保留停止位置以识别尾随字符。
  auto [end, ec] = std::from_chars(str.data(), str.data() + str.size(), value, 16);
  // 必须至少有一位数字、数值未溢出且输入全部耗尽，避免只接受合法前缀。
  return !str.empty() && ec == std::errc() && end == str.data() + str.size();
}
}  // namespace

// 将管理命令或可读序列化传入的整串能力合并成一个掩码。
Result<UserCapabilities> UserCapabilities::parse(std::string_view names) {
  // 从空集合开始累加，所有项都合法后才把结果交给调用方。
  uint64_t bits = 0;
  // 空串和单独的 none 都表示无能力，列表中的 none 不享受这一特例。
  if (names.empty() || names == "none") return UserCapabilities(bits);
  // 每轮消费一个逗号分隔项，处理完最后一项或遇错即返回。
  while (true) {
    // 只查找剩余文本中的首个分隔符，未找到时当前项延伸到末尾。
    auto pos = names.find(',');
    // 保留原始拼写和空白，后续按完整名称精确匹配。
    auto name = names.substr(0, pos);
    // 逐项查找本版本能直接解释的名称，未命中时再尝试数值形式。
    auto it = std::find_if(std::begin(kCapabilityNames), std::end(kCapabilityNames), [&](const auto &entry) {
      // 大小写和长度都要一致，名称前缀不能单独授予能力。
      return entry.first == name;
    });
    // 名称和数值可以混用，例如 chown-transfer,0x2 合并后得到 0x3。
    if (it != std::end(kCapabilityNames)) {
      // 合并命中的能力位，重复列出同一名称不会抵消授权。
      bits |= it->second;
    // 仅接受小写 0x 前缀，去掉前缀后必须能完整解析为 64 位掩码。
    } else if (uint64_t unknown = 0; name.starts_with("0x") && parseHex(name.substr(2), unknown)) {
      // 保留数值中的全部位，即使其中部分位已有名称。
      bits |= unknown;  // bits of newer versions, as written by toString()
    } else {
      // 空项、未知名称或非法数值使整次解析失败，错误中指出具体项。
      return makeError(StatusCode::kInvalidArg, fmt::format("unknown user capability '{}'", name));
    }
    // 没有下一个逗号时，当前项已并入结果，可返回完整位集。
    if (pos == std::string_view::npos) return UserCapabilities(bits);
    // 跳过本项及逗号，末尾逗号会让下一轮读到非法空项。
    names.remove_prefix(pos + 1);
  }
}

// 将位集转成可再次解析的文本，让当前版本无法命名的能力也能往返保留。
std::string UserCapabilities::toString() const {
  // 依次收集已开启的能力名，最后再附上剩余位的数值。
  std::vector<std::string> names;
  // 只在副本中清除已解释的位，展示操作不改变账户授权。
  auto unknown = bits_;
  // 按表的固定顺序检查每个已知位，输出顺序与输入顺序无关。
  for (const auto &[name, capability] : kCapabilityNames) {
    // 仅为实际授予的能力添加名称。
    if (has(capability)) names.emplace_back(name);
    // 从剩余掩码剔除已知位，避免同一能力同时以名称和数字出现。
    unknown &= ~uint64_t(capability);
  }
  // 把未命名的非零位合成一个带前缀的十六进制项。
  if (unknown) names.push_back(fmt::format("0x{:x}", unknown));
  // 空集合明确显示为 none，其余项用解析器识别的逗号连接。
  return names.empty() ? "none" : fmt::format("{}", fmt::join(names, ","));
}

// FuseClients::requestUserInfo 传入映射后的用户号、主组和挂载令牌，附加组初始为空。
UserInfo::UserInfo(Uid uid, Gid gid, std::string token)
    : UserInfo(uid, gid, {}, std::move(token)) {}

// 保存调用方提供的身份和凭据，服务端认证前不据此授予额外能力。
UserInfo::UserInfo(Uid uid, Gid gid, std::vector<Gid> groups, std::string token)
    // 用户编号决定后续与 inode 属主比较的身份。
    : uid(uid),
      // 主组独立保存，检查组成员资格时优先匹配。
      gid(gid),
      // 接管附加组列表，保留原顺序供相等比较和日志展示。
      groups(std::move(groups)),
      // 请求自行持有令牌，构造结束后无需保留传入字符串。
      token(std::move(token)) {}

// 只看操作身份是否为零，特权令牌代行普通用户时仍按普通用户判断。
bool UserInfo::isRoot() const { return uid == 0; }

// Acl 据此选择属组权限，SetAttr 在转让时还允许改到接收者所属的组。
bool UserInfo::inGroup(Gid group) const {
  // 主组命中即可返回，否则在附加组中查找到首个匹配项或遍历结束。
  return gid == group || std::find(groups.begin(), groups.end(), group) != groups.end();
}

// 只比较身份和令牌，存储客户端的 ReadBatchParams 在合并读请求前还会单独比较 readonly。
bool UserInfo::operator==(const UserInfo &o) const {
  // 附加组按向量逐项比较，即使成员相同但顺序不同也不相等。
  return uid == o.uid && gid == o.gid && groups == o.groups && token == o.token;
}

// 提供忽略附加组列表的比较方式，不校验令牌是否仍有效。
bool UserInfo::compareUserAndToken(const UserInfo &a, const UserInfo &b) {
  // 用户编号、主组和令牌必须全部相同，任一不同就返回假。
  return a.uid == b.uid && a.gid == b.gid && a.token == b.token;
}

// 读写令牌及其只读派生值命中这条历史记录时，都要求截止时间为零或严格晚于 now。
bool TokenAttr::active(UtcTime now) const { return isEndless() || endTime > now; }
// 零时间是无限期标记，不能把它当成早已过去的截止时间。
bool TokenAttr::isEndless() const { return endTime.isZero(); }
// 按序列化字段比较令牌及期限，同一令牌改了期限也算变化。
bool TokenAttr::operator==(const TokenAttr &other) const { return serde::equals(*this, other); }

// 在调用方取得的账户快照上核对读写令牌，即使 UserStoreEx 命中缓存也要按本次时间检查期限。
Result<Void> UserAttr::validateToken(std::string_view token, UtcTime now) const {
  // 优先比较当前长期令牌，命中时无需检查历史记录的期限。
  if (this->token == token) {
    // 即使历史列表中也有同值的过期条目，仍以当前令牌为准。
    return Void{};
  }
  // 从最近追加的旧令牌开始回查，多个同值条目以逆序首次命中为准。
  for (auto it = tokens.rbegin(); it != tokens.rend(); ++it) {
    // 借用当前历史条目，校验期间不移除过期记录。
    const auto &ta = *it;
    // 先匹配凭据，其他令牌过期不影响本次认证。
    if (ta.token == token) {
      // 使用调用方传入的统一时刻检查匹配项是否还在有效期内。
      if (ta.active(now)) {
        // 宽限期内仍接受旧令牌，校验成功不会延长其期限。
        return Void{};
      }
      // 命中但已过期就立即报告失效，不再向前寻找同值条目。
      return makeError(StatusCode::kTokenStale);
    }
  }
  // 当前记录中已找不到该令牌，UserStoreEx 将未匹配和已过期统一映射为认证失败。
  return makeError(StatusCode::kTokenMismatch);
}

// 在 UserStore 准备的账户副本中轮换令牌，由外层事务决定是否持久化。
Result<Void> UserAttr::addNewToken(std::string_view token,
                                   UtcTime now,
                                   bool invalidateExisted,
                                   size_t maxTokens,
                                   Duration tokenLifetimeExtendLength) {
  // 新值与长期令牌相同时跳过轮换，即使要求旧令牌失效也不整理列表。
  if (this->token == token) {
    // 副本保持原样，外层比较相等后会跳过写回。
    return Void{};
  }

  // 仅在 invalidateExisted 为假时重建列表，为真时保留已有历史条目。
  if (!invalidateExisted) {
    // 先汇集需要延续的历史条目，再把旧长期令牌计入容量检查。
    std::vector<TokenAttr> newTokens;
    // 按原顺序遍历已有记录，保留各自原有的到期时间。
    for (auto &sa : tokens) {
      // 剔除已失效的条目和即将升为长期令牌的同值条目。
      if (sa.active(now) && sa.token != token) {
        // 将有效条目移入候选列表，后续超限时不会把内容移回原列表。
        newTokens.push_back(std::move(sa));
      }
    }
    // 宽限时长按微秒加到轮换时刻，即使时长为零，旧主令牌也会入列并占用本次名额。
    newTokens.push_back(TokenAttr{this->token, now + tokenLifetimeExtendLength.asUs()});

    // 连同新主令牌必须严格少于上限，例如上限为 5 时最多保留 3 枚历史令牌。
    if (newTokens.size() + 1 >= maxTokens) {
      // 超限时 UserStore 传播错误并丢弃已部分移动的副本，不把它写入事务。
      return makeError(StatusCode::kTooManyTokens,
                       // 错误消息中的数量只统计候选历史列表，比判断时的总数少一枚。
                       fmt::format("count of tokens by now: {}. max: {}", newTokens.size(), maxTokens));
    }
    // 容量检查通过才用候选列表替换原列表，保留逆序验证所依赖的顺序。
    this->tokens = std::move(newTokens);
  }

  // 复制新令牌作为长期凭据，跳过延期分支时旧长期令牌不会被追加。
  this->token = token;
  // UserStore::setUserToken 按需写回副本，事务提交由外层负责，此处不会刷新认证缓存。
  return Void{};
}

// 比较全部序列化字段，UserStore 据此跳过没有实际变化的账户写入。
bool UserAttr::operator==(const UserAttr &other) const { return serde::equals(*this, other); }

}  // namespace hf3fs::flat
