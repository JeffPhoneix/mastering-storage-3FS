#include "common/net/AccessControlList.h"

#include <algorithm>
#include <exception>
#include <fmt/ranges.h>
#include <folly/IPAddress.h>
#include <folly/logging/xlog.h>

#include "common/monitor/Recorder.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "common/utils/Toml.hpp"

namespace hf3fs::net {

namespace {
// 保留最近一次上报的规则数量，采集后不自动归零。
monitor::ValueRecorder aclRules("common.net.acl.rules", std::nullopt, false /* resetWhenCollect */);
}  // namespace

// 对一个地址按管理、读写、只读的顺序查找首个匹配网段。
AccessLevel AccessControlList::match(const Snapshot &snap, const folly::IPAddressV4 &ip, std::string *rule) {
  // 复用同一套前缀检查，组名只用于在需要时说明命中依据。
  auto check = [&](const auto &subnets, const char *key) {
    // 按文件数组顺序遍历本组，多个网段重叠时记录最先匹配的一项。
    for (size_t i = 0; i < subnets.size(); ++i) {
      // 取出已解析的 IPv4 网络地址与前缀位数。
      const auto &[addr, mask] = subnets[i];
      // 只比较前缀覆盖的地址位，单主机规则按完整地址匹配。
      if (ip.inSubnet(addr, mask)) {
        // 普通鉴权不传输出指针，省去规则字符串的构造。
        if (rule) {
          // 将内部下标换成从一开始的序号，便于对照原规则数组。
          *rule = fmt::format("{}[{}]={}/{}", key, i + 1, addr.str(), mask);
        }
        // 本组已确定命中，无需继续查找更长的前缀。
        return true;
      }
    }
    // 本组全部未命中，允许调用方继续检查下一权限组。
    return false;
  };
  // 管理网段优先，即使地址也出现在其他组中仍保留管理权限。
  if (check(snap.admin, "admin")) return AccessLevel::kAdmin;
  // 读写组命中后无需再检查限制更严的只读组。
  if (check(snap.rw, "rw")) return AccessLevel::kRW;
  // 对标为写的二进制方法，处理器将只读权限转为 kReadOnlyMode，未获授权则返回 kAccessDenied。
  if (check(snap.ro, "ro")) return AccessLevel::kRO;
  // 没有任何白名单规则覆盖该地址，受控方法默认拒绝。
  return AccessLevel::kDenied;
}

// 为诊断请求解释当前生效规则，分别保留每个地址的判断依据。
AccessControlList::Explanation AccessControlList::explain(const folly::IPAddressV4 &tcpIP,
                                                          const std::optional<folly::IPAddressV4> &gidIP) const {
  // 先保留默认拒绝和未加载状态，再按实际配置和快照补全。
  Explanation result;
  // 本次解释只读取一次地址策略，返回的模式与下方合并分支一致。
  result.mode = config_.ip_mode();
  // 记录配置开关和路径共同决定的启用状态。
  result.enabled = enabled();
  // 在读锁内取得快照强引用，后续两次匹配不会跨越不同规则版本。
  auto snap = *snap_.rlock();
  // 单独标记是否有可用快照，区分未加载与成功加载了空规则表。
  result.loaded = bool(snap);
  // 只有已发布的快照才能说明当前规则实际来自哪个文件。
  if (snap) {
    // 取已加载路径，避免将尚未通过校验的新路径误报为生效文件。
    result.file = snap->file;
    // 版本跟随本次持有的快照，避免并发重载后读到另一版的编号。
    result.version = snap->version;
  }
  // 用同一启用状态和同一快照解释任一候选地址。
  auto describe = [&](const auto &ip) {
    // 每个地址独立保存命中依据，初始权限为拒绝。
    MatchInfo info;
    // 未启用时即便还留有旧快照也不按旧规则限制请求。
    if (!result.enabled) {
      // 与处理器跳过白名单时采用的管理权限保持一致。
      info.level = AccessLevel::kAdmin;
      // 明确标注放行源自配置关闭，避免被理解为命中管理网段。
      info.rule = "ACL disabled (enable=false or empty file)";
    // 已启用却没有成功发布过快照，保留初始拒绝权限。
    } else if (!snap) {
      // 区分无法取得有效策略和策略有效但未列入该地址两种情况。
      info.rule = "no valid snapshot (fail closed)";
    } else {
      // 传入规则输出位置，在计算权限的同时记录首个命中项。
      info.level = match(*snap, ip, &info.rule);
      // 有效快照内未找到匹配项时补充默认拒绝原因。
      if (info.rule.empty()) info.rule = "no matching rule (default deny)";
    }
    // 返回该地址独立的权限和说明，供下方按模式合并。
    return info;
  };
  // 无论最终采信哪个地址，都先给出控制连接的判断依据。
  result.tcp = describe(tcpIP);
  // 以控制连接权限为基准，缺少 GID 时所有模式都保留此值。
  result.level = result.tcp.level;
  // 仅在协商信息中有可用数据面地址时生成第二份结果。
  if (gidIP) {
    // 即使模式只采信控制连接，也保留 GID 匹配结果供比较。
    result.gid = describe(*gidIP);
    // 在已记录的策略下合并两个地址的权限。
    switch (result.mode) {
      // 仅采信控制连接时不覆盖基准结果。
      case AclIpMode::TCP:
        break;
      // 已有数据面地址时由它独立决定最终权限。
      case AclIpMode::GID:
        result.level = result.gid->level;
        break;
      // 任一地址可以授权时，取枚举值较小的较高权限。
      case AclIpMode::ANY:
        result.level = std::min(result.level, result.gid->level);
        break;
      // 要求共同授权时取较低权限，未知策略也走这个分支。
      case AclIpMode::ALL:
      default:
        result.level = std::max(result.level, result.gid->level);
        break;
    }
  }
  // 将合并结果及所依据的快照信息一并交给诊断调用方。
  return result;
}

// 单地址鉴权只访问内存快照，不在请求路径读取白名单文件。
AccessLevel AccessControlList::allowed(const folly::IPAddressV4 &ip) const {
  // 配置未开启或未指定路径时跳过所有规则检查。
  if (!enabled()) {
    // 返回最高权限，后续不会因对端白名单限制此请求。
    return AccessLevel::kAdmin;  // not configured = allow all, existing deployments unaffected
  }
  // 读锁随指针复制结束而释放，强引用保证匹配过程中旧快照仍然存活。
  auto snap = *snap_.rlock();
  // 已要求鉴权但没有可用规则，不能把加载失败当成关闭检查。
  if (!snap) {
    // fail-closed: enabled but never successfully loaded (file missing / parse error)
    // 首次成功发布前拒绝受控调用，后续重载成功后可重新判断。
    return AccessLevel::kDenied;
  }
  // 只取权限等级，连接缓存无需保存规则描述。
  return match(*snap, ip);
}

// 对处理器提供的控制连接地址和可选数据面地址计算统一权限。
AccessLevel AccessControlList::allowed(const folly::IPAddressV4 &tcpIP,
                                       const std::optional<folly::IPAddressV4> &gidIP) const {
  // 固定此次判断使用的模式，避免分支间重复读取热配置。
  auto mode = config_.ip_mode();
  // 缺少可用的 GID 地址或配置只查 TCP 时无需执行双地址合并。
  if (!gidIP.has_value() || mode == AclIpMode::TCP) {
    // 复用单地址路径的开关检查与无快照拒绝行为。
    return allowed(tcpIP);
  }
  // 双地址路径同样允许通过关闭开关或清空路径解除限制。
  if (!enabled()) {
    // 关闭检查时不要求任一地址出现在白名单里。
    return AccessLevel::kAdmin;
  }
  // Both IPs MUST be matched against the same snapshot. Two independent allowed()
  // calls racing a reload could each read a different whitelist, combining e.g. an
  // old list that only grants the TCP IP with a new one that only grants the GID IP
  // into an ALL-mode grant that neither complete list would give.
  // 只复制一次共享指针，避免把两版规则各自允许的地址拼成一次共同授权。
  auto snap = *snap_.rlock();
  // 没有成功发布的快照时，任一地址都无法提供授权依据。
  if (!snap) {
    // 保持拒绝直到后续重载发布有效规则。
    return AccessLevel::kDenied;
  }
  // 只有已取得数据面地址的请求才需要在这里选择合并方式。
  switch (mode) {
    // 选择 GID 模式后控制连接地址不参与授权。
    case AclIpMode::GID:
      // 直接按协商所得的 IPv4 地址查询当前快照。
      return match(*snap, *gidIP);
    // 任一地址命中更高权限时即可放行相应的方法。
    case AclIpMode::ANY:
      // AccessLevel is ordered from most to least privileged (kAdmin < ... < kDenied),
      // so min = higher access level, max = lower access level.
      // 枚举从管理到拒绝依次递增，取较小值保留较高权限。
      return std::min(match(*snap, tcpIP), match(*snap, *gidIP));
    // 两个地址均须满足权限要求，未识别的模式也采用此限制。
    case AclIpMode::ALL:
    default:
      // 取较大枚举值使权限受较弱一方限制，任一方拒绝即拒绝。
      return std::max(match(*snap, tcpIP), match(*snap, *gidIP));
  }
}

// 将一次完整校验得到的白名单作为整体发布，失败时保留已有状态。
Result<Void> AccessControlList::reload() const {
  // Serialize background reloads and config callbacks. Read the path under the
  // lock so a late reload cannot publish an older configured path.
  // 启动、后台任务和配置回调共用这把锁，从取路径到发布都串行，所有返回路径自动释放。
  std::lock_guard lock(reloadMutex_);
  // 在取得重载锁后复查开关，等待期间配置可能已经关闭。
  if (!enabled()) {
    // 停用时保留旧快照，重新启用后若加载失败，仍按上次成功发布的规则鉴权。
    return Void{};
  }
  // 在串行区内复制本轮路径，后续文件读取和错误信息都使用这个值。
  const auto file = config_.file();
  // 短持读锁保留旧快照供比较，磁盘读取期间请求仍可取得当前规则。
  const auto previous = *snap_.rlock();
  // 先为候选快照分配下一版本，解析失败或内容相同都不推进公开版本。
  const auto nextVersion = version_.load(std::memory_order_acquire) + 1;
  // Always read and validate the file: timestamps can be unchanged across writes.
  // 每轮重新解析完整文件，避免时间戳未变化时漏掉规则更新。
  auto loaded = load(file, nextVersion);
  // 读取、语法或任一规则校验失败都不能进入发布流程。
  if (loaded.hasError()) {
    // Keep the last good snapshot, or keep denying if none has ever been loaded.
    // 加载错误不推进快照版本，若同时更改了地址模式，连接缓存键仍会变化。
    return makeError(std::move(loaded.error()));
  }
  // 在候选指针仍由加载结果持有时比较两版内容。
  const auto &next = *loaded;
  // 仅当路径和三组有序网段逐一相等才复用旧版本，数组次序变化也会触发发布。
  if (previous && previous->file == next->file && previous->ro == next->ro && previous->rw == next->rw &&
      previous->admin == next->admin) {
    // 仅改文件注释或空白时，已有连接可继续复用同一地址模式下的缓存。
    return Void{};
  }
  // 短持写锁换入完整候选快照，此前复制了旧指针的请求仍能读完旧版。
  *snap_.wlock() = next;
  // Bump AFTER publication so transports observing the new key see the new rules.
  // 先换快照再发布版本，处理器看到新版本后若需重新匹配，取到的规则不会早于这一版。
  version_.store(nextVersion, std::memory_order_release);

  // 仅在实际发布后格式化规则，供变更日志对照两版内容。
  auto describe = [](const std::vector<folly::CIDRNetworkV4> &subnets) {
    // 每组独立保留条目文本，按原顺序拼接。
    std::vector<std::string> rules;
    // 已知网段数，按每条规则一个字符串预留空间。
    rules.reserve(subnets.size());
    // 逐条还原网络地址和前缀长度，保留重复项及其相对位置。
    for (const auto &[ip, mask] : subnets) {
      // 使用解析后的地址表示，日志反映实际参与匹配的网段。
      rules.push_back(fmt::format("{}/{}", ip.str(), mask));
    }
    // 把同组网段合成一个便于比较的列表，空组也有明确表示。
    return fmt::format("[{}]", fmt::join(rules, ", "));
  };
  // 首次发布时用空快照提供零版本和三组空规则作为比较基准。
  const Snapshot empty;
  // 有历史快照时沿用其来源和规则，便于追溯本次替换。
  const auto &old = previous ? *previous : empty;
  XLOGF(INFO,
        "AccessControlList changed version={} previous_version={} file={} previous_file={} "
        "ro: {} -> {}; rw: {} -> {}; admin: {} -> {}",
        next->version,
        old.version,
        next->file,
        previous ? old.file : "<none>",
        describe(old.ro),
        describe(next->ro),
        describe(old.rw),
        describe(next->rw),
        describe(old.admin),
        describe(next->admin));
  // 返回成功时快照和供连接缓存使用的版本都已经发布。
  return Void{};
}

// 从指定路径构造候选快照，只有全部字段通过校验才交给重载方。
Result<std::shared_ptr<const AccessControlList::Snapshot>> AccessControlList::load(const std::string &file,
                                                                                   uint64_t version) const {
  // 在独立对象中积累解析结果，任一早退都不会修改正在使用的规则。
  auto snap = std::make_shared<Snapshot>();
  // 记录候选文件来源，使相同内容切换路径也能被识别。
  snap->file = file;
  // 候选版本由持有重载锁的调用方提供，当前阶段尚未对连接可见。
  snap->version = version;

  // Strict parsing: any semantic error (key is not an array, non-string entry,
  // unparsable / non-IPv4 CIDR) fails the WHOLE load, same as a TOML syntax error.
  // Lenient skip-and-continue would silently shrink the whitelist on a typo (e.g.
  // rw = ["203.0.113.0/800"] is valid TOML) and could cut off server-internal traffic.
  // 按组解析到对应输出数组，组名和文件路径用于定位首个错误。
  auto parseSubnets =
      [&file](const toml::table &tbl, std::string_view key, std::vector<folly::CIDRNetworkV4> &out) -> Result<Void> {
    // 三个权限组均可省略，缺少某组表示该组没有授权网段。
    if (!tbl.contains(key)) {
      // 保留新快照中该组的空数组，不继承旧文件条目。
      return Void{};  // missing key = empty list
    }
    // 先确认该键的值能按数组访问，再逐条解析网段。
    const auto *arr = tbl.at(key).as_array();
    // 已声明却不是数组属于配置错误，不能按缺省空组处理。
    if (arr == nullptr) {
      // 返回带组名的配置错误，终止整份候选文件的加载。
      return makeError(StatusCode::kInvalidConfig,
                       fmt::format("AccessControlList: key '{}' in {} is not an array", key, file));
    }
    // 按输入顺序检查每一项，让匹配时的规则序号能对应文件位置。
    for (const auto &item : *arr) {
      // 只接受字符串形式的地址或网段，不隐式转换其他 TOML 类型。
      auto str = item.value<std::string>();
      // 数组中混入非字符串会使此前已解析的条目一起作废。
      if (!str.has_value()) {
        // 将类型错误连同文件和权限组交给重载方报告。
        return makeError(StatusCode::kInvalidConfig,
                         fmt::format("AccessControlList: key '{}' in {} has a non-string entry", key, file));
      }
      try {
        // 由地址库解析网络前缀，未写前缀的 IPv4 地址按单主机处理。
        auto [ip, mask] = folly::IPAddress::createNetwork(*str);
        // 对端匹配接口只接受 IPv4，合法的 IPv6 网段也不能加入。
        if (!ip.isV4()) {
          // 返回不支持的网段原文，避免无声遗漏一条授权。
          return makeError(StatusCode::kInvalidConfig,
                           fmt::format("AccessControlList: non-IPv4 subnet '{}' in key '{}' of {}", *str, key, file));
        }
        // 验证地址族后才把地址和前缀位数追加到本组候选规则。
        out.emplace_back(ip.asV4(), mask);
      // 在第三方地址解析边界接住非法地址或掩码引发的异常。
      } catch (const std::exception &e) {
        // 转成配置错误并保留解析器原因，调用方可继续使用上一份规则。
        return makeError(
            StatusCode::kInvalidConfig,
            fmt::format("AccessControlList: invalid subnet '{}' in key '{}' of {}: {}", *str, key, file, e.what()));
      }
    }
    // 整组条目均通过校验后才允许解析下一组。
    return Void{};
  };

  try {
    // 读取本轮选定的本地文件，读取和语法异常在外层统一转换。
    auto table = toml::parse_file(file);
    // Reject unknown top-level keys: a typo like "admn" would otherwise be silently
    // ignored and publish a snapshot with an EMPTY admin list, instantly cutting off
    // server-internal admin RPC — the exact failure strict parsing is meant to prevent.
    // 先检查全部顶层键，再填充各组规则，避免拼错的组名被当成缺省。
    for (const auto &[key, value] : table) {
      // 取键名与允许的三个权限组逐一比较。
      auto k = key.str();
      // 任何额外键都使整份白名单无效，包括误拼的管理组名。
      if (k != "ro" && k != "rw" && k != "admin") {
        // 报告未知键和合法选项，阻止缺失授权的候选快照上线。
        return makeError(StatusCode::kInvalidConfig,
                         fmt::format("AccessControlList: unknown key '{}' in {} (expected ro / rw / admin)", k, file));
      }
    }
    // 先校验只读组，解析顺序不决定运行时的权限优先级。
    RETURN_ON_ERROR(parseSubnets(table, "ro", snap->ro));
    // 读写组有错时一并丢弃已经通过的只读组。
    RETURN_ON_ERROR(parseSubnets(table, "rw", snap->rw));
    // 管理组也必须完整通过，才允许返回候选快照。
    RETURN_ON_ERROR(parseSubnets(table, "admin", snap->admin));
  // 捕获文件读取或 TOML 解析边界抛出的异常。
  } catch (const std::exception &e) {
    // 文件路径和底层原因随配置错误返回，重载方不会推进版本。
    return makeError(StatusCode::kInvalidConfig, fmt::format("AccessControlList: parse {} failed: {}", file, e.what()));
  }
  // 交出只读共享指针，是否替换当前规则仍由重载方比较决定。
  return snap;
}

// 按服务组实例上报当前三类规则数，服务停止时显式清零。
void AccessControlList::reportMetrics(const std::string &instance, bool active) const {
  // Take one snapshot so all three counts describe the same published policy.
  // 只在服务活跃且启用白名单时取一次快照，避免三组计数来自不同版本。
  auto snap = active && enabled() ? *snap_.rlock() : nullptr;
  // 按只读条目数更新实例值，没有生效快照时覆盖为零。
  aclRules.set(snap ? snap->ro.size() : 0, monitor::instanceTagSet(instance, "ro"));
  // 读写条目独立统计，与其他组重叠的网段仍计入本组。
  aclRules.set(snap ? snap->rw.size() : 0, monitor::instanceTagSet(instance, "rw"));
  // 管理组同样按条目计数，停用后不继续显示旧快照数量。
  aclRules.set(snap ? snap->admin.size() : 0, monitor::instanceTagSet(instance, "admin"));
}

// 查询最近发布的只读规则数量，独立于当前开关状态。
size_t AccessControlList::roCount() const {
  // 在读锁内复制快照引用，释放锁后仍能安全读取该版数组。
  auto snap = *snap_.rlock();
  // 无快照和已加载空组都返回零，不能据此判断加载是否成功。
  return snap ? snap->ro.size() : 0;
}

// 读取快照中的读写网段数量，不触发文件重载。
size_t AccessControlList::rwCount() const {
  // 固定本次读取使用的版本，其他计数接口可独立观察到后续版本。
  auto snap = *snap_.rlock();
  // 直接按数组大小计数，未发布过快照时返回零。
  return snap ? snap->rw.size() : 0;
}

// 查询管理网段条目数，包含可能互相覆盖的前缀。
size_t AccessControlList::adminCount() const {
  // 保留当前快照的共享所有权，避免并发替换使管理组失效。
  auto snap = *snap_.rlock();
  // 没有已发布规则时以零表示无可统计的管理条目。
  return snap ? snap->admin.size() : 0;
}

}  // namespace hf3fs::net
