#pragma once

#include <atomic>
#include <cstdint>
#include <folly/IPAddressV4.h>
#include <folly/Synchronized.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// 权限从高到低排列，双地址合并和 HTTP 权限上限都依赖这个数值顺序。
enum class AccessLevel : uint8_t { kAdmin, kRW, kRO, kDenied };

// Which peer IP(s) an RDMA connection is checked against the whitelist with. A peer
// has up to two IPs: the TCP control-plane IP that set up the connection, and the
// data-plane IP extracted from its RoCE GID (absent on plain TCP transports, IB link
// layers, and non-IPv4-mapped GIDs; when absent every mode falls back to TCP-only).
// 指定如何从控制连接地址和可选的 RoCE 数据面地址得出连接权限。
enum class AclIpMode : uint8_t {
  // 只采信建立控制连接时取得的对端地址。
  TCP,  // only the TCP control-plane peer IP (default)
  // 有可用的 GID 地址时只查该地址，否则仍按控制连接地址判断。
  GID,  // only the GID-derived data-plane IP (TCP IP when the GID IP is absent)
  // 任一地址命中即可采用较高权限，需信任对端协商时提供的 GID。
  ANY,  // check both, grant the higher of the two access levels
  // 两个地址都可用时只保留双方共同具备的权限。
  ALL,  // check both, grant the lower of the two access levels (strictest)
};

// Per-peer-IP whitelist access control. The whitelist is a node-local TOML file
// (admin / ro / rw subnet lists) distributed to nodes by the administrator. It is loaded
// eagerly at startup (Processor::start) and re-read and validated every
// reload_interval by a ServiceGroup background coroutine; the request path only
// reads the current snapshot and never touches the filesystem.
//
// Whitelist file format (TOML, # comments allowed):
//
//   # /etc/hf3fs/access_control.toml
//   admin = ["192.0.2.0/24"]    # 3fs servers + admin hosts (full access, incl. admin methods)
//   ro    = ["198.51.100.0/24"] # read-only clients
//   rw    = ["203.0.113.0/24"]  # read-write clients
//
// Each entry is a CIDR subnet "a.b.c.d/mask"; a bare "a.b.c.d" matches exactly
// /32. Only the three keys above are accepted — any other top-level key fails the
// load (a typo like "admn" would otherwise silently publish an empty admin list).
// All 3fs server nodes must be listed in admin: server-internal traffic
// includes admin methods (e.g. storage-to-storage offlineTarget on fatal sync
// events), so a server left in rw only would get its node-to-node RPC blocked.
// Match order: admin (hit = full access) -> rw (hit = read-write) -> ro (hit =
// read-only) -> default deny. A UNIX domain socket peer has no IP and is matched
// as 0.0.0.0 (see TcpSocket), so local UDS clients need an explicit 0.0.0.0/32
// entry in the appropriate list to pass an enabled whitelist.
//
// An RDMA peer can present two IPs: the TCP control-plane IP that set up the
// connection, and the data-plane IP carried in its RoCE GID (a multi-NIC client may
// connect from a NIC different from the one doing RDMA). The ip_mode config picks
// which one(s) to match — see AclIpMode; the default TCP uses the socket peer IP.
// The GID is reported by the peer during negotiation, not an authenticated identity;
// GID/ANY can grant privileges based on that claim and require a trusted network.
// Connection setup itself (IBConnect, running over the TCP control plane where no GID is
// available yet) bypasses the whitelist (`kAccessControl = false`, see serde
// Service.h), so a peer whitelisted only by its GID IP can still establish the RDMA
// connection; every RPC on the established connection is then checked as above.
//
// When not configured (enable=false or file empty) everything is kAdmin, so existing
// deployments are unaffected. When enable=true but the file is missing / fails to
// parse, it fails closed (returns kDenied) so "whitelist configured but not
// protecting" cannot silently happen. Deployment flow: distribute the file first,
// then flip enable=true. enable and file are hot-updatable, so a running service can
// be brought under (or released from) access control without a restart: a config hot
// update triggers an immediate reload via the config callback, and the background
// task keeps re-checking every reload_interval. The instant between "enable becomes
// visible" and "the triggered reload publishes the first snapshot" fails closed —
// negligible in practice, and it can never fail open.
//
// The per-peer decision is cached on each Transport (packed with cacheKey(), see
// Processor::peerAccessLevel), so steady-state requests cost one atomic load; any
// snapshot change or ip_mode change alters the key and invalidates every cached
// entry by mismatch.
//
// Updating the whitelist: once a snapshot is loaded, a later broken update keeps the
// last good snapshot, so running traffic is not disturbed. "Broken" covers read
// failure (file deleted), TOML syntax errors, AND semantic errors — an unknown
// top-level key, a key that is not an array, a non-string entry, or an entry that is
// not a valid IPv4 CIDR fails the whole load (strict parsing; a lenient skip would
// silently shrink the whitelist on a typo and could cut off server-internal traffic).
// Unchanged parsed rules and file path retain the snapshot and cache key. Every
// published snapshot logs its version, path and before/after rules at INFO level;
// whitespace and comments alone do not cause a new version or a change log.
// Still update the file atomically (write to a temp file, then rename) — a
// half-written file whose prefix happens to be fully valid would be applied as-is.
// 处理器从本地白名单取得对端权限，再按受控方法的读、写或管理要求决定是否放行。
class AccessControlList {
 public:
  // 配置变更可触发即时重载，服务组另按配置间隔检查文件内容变化。
  class Config : public ConfigBase<Config> {
    // 关闭时处理器直接授予管理权限，跳过连接缓存和规则匹配。
    CONFIG_HOT_UPDATED_ITEM(enable, false);            // master switch, off by default
    // 空路径视为未启用，非空路径读取失败则按有无旧快照决定可用权限。
    CONFIG_HOT_UPDATED_ITEM(file, std::string{});      // whitelist TOML path, empty = disabled
    // 地址选择模式参与缓存键，即使规则没变也会影响下一次鉴权。
    CONFIG_HOT_UPDATED_ITEM(ip_mode, AclIpMode::TCP);  // which peer IP(s) to match, see AclIpMode
    // Background read and validation period. Do NOT hot-update to 0: BackgroundRunner
    // treats a zero interval as "run once and exit", permanently stopping the reload.
    // 服务组每轮重载后读取间隔，换算为微秒后为零就退出，之后调大间隔也不会重启该任务。
    CONFIG_HOT_UPDATED_ITEM(reload_interval, 5_s);
  };

  // 绑定外部配置并注册变更回调，启动时的首次加载由处理器发起。
  explicit AccessControlList(const Config &config)
      // 保存配置引用以便请求读取当前开关和地址策略。
      : config_(config),
        // Reload immediately on a config hot update, so flipping enable / changing the
        // whitelist path takes effect without waiting for the next background round.
        // 守卫存续期间，切换开关或路径会触发重载，无需等待服务组的下一轮检查。
        guard_(config.addCallbackGuard([this] {
          // 与定时重载共用同一发布路径，错误只记录在回调中，已发布规则保持不变。
          auto result = reload();
          XLOGF_IF(ERR, result.hasError(), "AccessControlList reload on config update failed: {}", result.error());
        })) {}

  // 开关和非空路径缺一即绕过白名单，此处不判断文件是否可读。
  bool enabled() const { return config_.enable() && !config_.file().empty(); }

  // Query the access level of a peer IP. Not configured -> kAdmin (allow all);
  // when enabled, match admin -> rw -> ro -> kDenied.
  // 返回单个地址的最高匹配权限，启用但无有效快照时拒绝。
  AccessLevel allowed(const folly::IPAddressV4 &ip) const;

  // Query the access level of a peer with both its TCP control-plane IP and its
  // (optional) RoCE-GID-derived data-plane IP, combined according to ip_mode.
  // When gidIP is absent, every mode degenerates to allowed(tcpIP).
  // 供处理器在连接缓存未命中时查询，缺少数据面地址时统一退回单地址检查。
  AccessLevel allowed(const folly::IPAddressV4 &tcpIP, const std::optional<folly::IPAddressV4> &gidIP) const;

  // Read and validate the whitelist regardless of timestamps; publish only if the
  // parsed rules or configured path changed. Called
  // eagerly by Processor::start so requests arriving right after startup never race
  // with a first load (a null snapshot fails closed), periodically by a ServiceGroup
  // background task, and immediately on a config hot update (see the constructor).
  // Thread-safe against concurrent allowed() readers; concurrent reload() calls are
  // serialized so a slow reload of the old path can never overwrite a snapshot of a
  // newer path published meanwhile.
  // 串行校验整份文件，仅路径或规则变化才发布，错误由启动方或重载任务记录。
  Result<Void> reload() const;

  // Key for per-transport caching of the access decision: (snapshot version << 16) |
  // (ip_mode << 8); the low 8 bits are left for the cached AccessLevel. Every
  // successful snapshot swap bumps the version and every ip_mode change alters the
  // key, so stale cached entries never match. The version starts at 1, so a packed
  // (key | level) value is never 0 — 0 always means "empty cache slot".
  // 为连接上的权限缓存构造比较键，处理器另用低八位保存权限等级。
  uint64_t cacheKey() const {
    // 以获取语义读取发布版本，再编码当前地址策略，使两种变化都能令旧缓存失效。
    return (version_.load(std::memory_order_acquire) << 16) | (uint64_t(config_.ip_mode()) << 8);
  }

  // 保存单个地址命中的权限和依据，供解释双地址决策时分别列出。
  struct MatchInfo {
    // 未加载或没有匹配条目时保留拒绝权限。
    AccessLevel level = AccessLevel::kDenied;
    // 命中时记录规则组和从一开始的下标，未命中时由解释路径填入原因。
    std::string rule;  // e.g. rw[1]=203.0.113.0/24, using a 1-based array index
  };
  // 汇总同一份规则下两个地址的匹配结果及最终采用的权限。
  struct Explanation {
    // 最终权限由地址策略合并，可能与单独查询控制连接的结果不同。
    AccessLevel level = AccessLevel::kDenied;
    // 即使只采信 GID，也保留控制连接的匹配依据供核对。
    MatchInfo tcp;
    // 空值表示没有可查询的数据面地址，与查过但未命中不同。
    std::optional<MatchInfo> gid;
    // 记录此次合并实际使用的地址策略。
    AclIpMode mode = AclIpMode::TCP;
    // 表示配置是否要求执行检查，与是否已有快照分别记录。
    bool enabled = false;
    // 表示仍持有已发布快照，关闭白名单时也可能为真。
    bool loaded = false;
    // 取自生效快照，换路径后加载失败时仍指向原文件。
    std::string file;
    // 记录所查快照自身的版本，无快照时保持零。
    uint64_t version = 0;
  };
  // Diagnostic only: all matches use the same active snapshot, including when a
  // malformed file update has left the last good snapshot in use.
  // 解释两个地址各自命中的规则和合并结果，省略第二个地址时只解释控制连接。
  Explanation explain(const folly::IPAddressV4 &tcpIP,
                      const std::optional<folly::IPAddressV4> &gidIP = std::nullopt) const;

  // Report active CIDR rule counts, tagged by service group and rule type.
  // active=false clears the values when the service group stops.
  // 服务组按实例记录生效规则数，停止时传入假值将三组计数清零。
  void reportMetrics(const std::string &instance, bool active = true) const;

  // 读取已发布快照的只读条目数，未加载时返回零。
  size_t roCount() const;
  // 返回快照中读写网段的条目数，关闭开关不清除快照。
  size_t rwCount() const;
  // 返回快照中管理网段的条目数，重复条目分别计数。
  size_t adminCount() const;

 private:
  // 一次发布的规则、来源和版本共同组成只读快照，旧读者可继续持有上一版。
  struct Snapshot {
    // 只在管理和读写两组都未命中后查询只读网段。
    std::vector<folly::CIDRNetworkV4> ro;     // read-only subnets
    // 读写网段优先于只读网段，重叠时取读写权限。
    std::vector<folly::CIDRNetworkV4> rw;     // read-write subnets
    // 管理网段最先匹配，允许调用要求管理权限的方法。
    std::vector<folly::CIDRNetworkV4> admin;  // full-access subnets (servers + ops)
    // 保留加载时的路径，便于识别规则内容相同的文件切换。
    std::string file;                         // whitelist path at load time
    // 与规则一起发布的版本号，解释路径无需再读可能已变化的缓存版本。
    uint64_t version = 0;                     // process-local published snapshot version
  };
  // 按候选版本解析指定文件，任一字段非法都返回错误且不触碰当前快照。
  Result<std::shared_ptr<const Snapshot>> load(const std::string &file, uint64_t version) const;  // parse TOML
  // Match one IP against one snapshot. Both IPs of a dual-IP peer must be matched
  // against the SAME snapshot (see allowed(tcpIP, gidIP)).
  // 在指定快照内按权限优先级匹配，只有传入输出指针时才生成规则文本。
  static AccessLevel match(const Snapshot &snap, const folly::IPAddressV4 &ip, std::string *rule = nullptr);

  // 配置由外部持有，重载和请求判断均通过该引用读取热更新项。
  const Config &config_;
  // 守卫持有捕获当前对象的回调，守卫析构时向配置注销。
  std::unique_ptr<ConfigCallbackGuard> guard_;  // reload-on-config-update callback
  // 互斥范围覆盖取路径、读文件和发布，普通鉴权无需等待文件解析。
  mutable std::mutex reloadMutex_;              // serializes reload(), see its comment
  // 读锁只用于复制共享指针，写锁只用于替换指针，遍历旧规则时无需持锁。
  mutable folly::Synchronized<std::shared_ptr<const Snapshot>> snap_;
  // 初值 1 让未加载时的拒绝结果也能与空缓存区分，首次发布快照后版本变为 2。
  mutable std::atomic<uint64_t> version_{1};  // bumped on every snapshot swap
};

}  // namespace hf3fs::net
