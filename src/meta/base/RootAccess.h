#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <folly/IPAddress.h>
#include <folly/Synchronized.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "common/utils/ConfigBase.h"
#include "common/utils/Duration.h"
#include "common/utils/Toml.hpp"

namespace hf3fs::meta::server {

// 接入节点按请求中的 UID 0 筛选删除和移入回收站操作，来源检查先于 MetaOperator 的用户认证。
struct RootAccessConfig : ConfigBase<RootAccessConfig> {
  // 默认只限制递归删除和移入回收站，清空操作列表会跳过地址匹配，连接权限要求仍由 RPC 层判断。
  CONFIG_HOT_UPDATED_ITEM(enable, std::vector<std::string>{"recursive_rm"}, [](const auto &operations) {
    // 任意一个操作名不合法就拒绝整组配置，避免拼写错误悄悄缩小保护范围。
    return std::all_of(operations.begin(), operations.end(), [](const auto &op) {
      // 普通删除开关覆盖全部删除，递归开关只覆盖递归类请求。
      return op == "rm" || op == "recursive_rm";
    });
  });
  // 内联白名单可同时列出单个 IPv4 和网段，空列表仍可由文件或服务地址补充。
  CONFIG_HOT_UPDATED_ITEM(allow_ips, std::vector<std::string>{}, validIps);
  // Union loopback and the Meta servers' own service addresses into the
  // whitelist. Refreshed with reload_interval; no manual IP list needed.
  // 自动名单包含 127.0.0.0/8、本机公布的 MetaSerde 地址和路由中活跃 Meta 的同名服务地址。
  CONFIG_HOT_UPDATED_ITEM(allow_meta_ips, true);
  // Optional TOML file holding an `allow_ips` array, unioned with allow_ips. The
  // path and reload period are fixed at startup; only the file contents reload.
  // 空路径跳过文件来源，非空路径在服务注册前必须成功读取。
  CONFIG_ITEM(allow_ips_file, std::string{});
  // 等待周期在构造策略时固定，至少一毫秒以免后台线程连续空转。
  CONFIG_ITEM(reload_interval, 30_s, [](Duration value) { return value >= 1_ms; });

 public:
  // 内联配置和外部文件共用整组地址校验，允许显式提交空名单。
  static bool validIps(const std::vector<std::string> &ips) {
    try {
      // 逐条试解析地址和前缀，遇到首个不支持的条目立即结束。
      for (const auto &ip : ips) {
        // 与构建快照使用同一解析器，确保校验接受的写法可转成网络和掩码。
        auto network = folly::IPAddress::createNetwork(ip);
        // 即使解析成功也拒绝 IPv6，保持与入口对端地址的匹配范围一致。
        if (!network.first.isV4()) return false;
      }
      return true;
    // 将地址解析异常收敛为校验失败，交由配置项或文件加载器报告。
    } catch (const std::exception &) {
      return false;
    }
  }

  // Register before initialization, then invoke under the same lock as updates.
  // This prevents initialization from overwriting a newer callback snapshot.
  // 注册更新回调并同步生成首份快照，调用方持有返回的守卫来维持订阅。
  std::unique_ptr<ConfigCallbackGuard> addCallbackAndInvoke(auto &&callback) const {
    // 先把守卫登记到配置对象，避免读取初值后才订阅而漏过一次更新。
    auto guard = addCallbackGuard(std::forward<decltype(callback)>(callback));
    // 注册时的锁已释放，在此重新取得配置锁以串行化首次调用和更新通知。
    auto lock = std::unique_lock(mutex_);
    // 即使注册后已经发生更新，也在锁内按当前值重新发布。
    guard->callCallback();
    // 把注销责任移给策略对象，退出函数时释放配置锁。
    return guard;
  }
};

// 每个元数据 RPC 服务持有一份策略，配置回调和刷新线程共同维护请求读取的快照。
class RootAccessPolicy {
 public:
  // 将受限操作和地址集合封装为同一版本，单次请求可跨热更新继续使用旧版本。
  struct Snapshot {
    // 内联项和文件已校验，自动来源直接使用提供者返回的网段，构造后不再借用这些字符串。
    Snapshot(const std::vector<std::string> &operations,
             const std::vector<std::string> &inlineIps,
             const std::vector<std::string> &fileIps,
             const std::vector<std::string> &metaIps) {
      // 累加操作开关，允许配置顺序任意且重复项不改变结果。
      for (const auto &operation : operations) {
        // rm 连同递归删除和移入回收站一起限制。
        remove |= operation == "rm";
        // 单独记住递归限制，供未启用普通删除限制时判断。
        recursiveRemove |= operation == "recursive_rm";
      }
      // 三种来源按同一种方式追加，匹配时任一来源命中即可。
      auto add = [this](const std::vector<std::string> &ips) {
        // 逐项保留网络前缀，重复或重叠网段不会改变准入结果。
        for (const auto &entry : ips) {
          networks.push_back(folly::IPAddress::createNetwork(entry));
        }
      };
      // 先纳入热更新回调复制的内联名单。
      add(inlineIps);
      // 追加最近一次成功加载的文件内容。
      add(fileIps);
      // 最后纳入按当前开关筛选过的 Meta 地址。
      add(metaIps);
    }

    // rm includes recursive removal and move-to-trash.
    // 返回真表示还要核对来源地址，移入回收站由调用方按递归操作传入。
    bool enabled(bool recursive) const { return remove || (recursive && recursiveRemove); }

    // 入口用连接对端覆盖请求中的地址，无传输连接时传空串，不能用客户端自报地址准入。
    bool allows(std::string_view peer) const {
      try {
        // 将本次连接的地址文本转成可按前缀比较的地址对象。
        folly::IPAddress ip{std::string(peer)};
        // 拒绝非 IPv4 和全零地址，即使名单包含覆盖全部地址的网段也不放行。
        if (!ip.isV4() || ip.isZero()) return false;
        // 逐个比较三种来源合并后的网段，空名单会直接落到拒绝分支。
        for (const auto &[network, mask] : networks) {
          // 任一前缀匹配就结束查找，无需同时命中多个来源。
          if (ip.inSubnet(network, mask)) return true;
        }
      // 缺失或畸形的地址无法证明来源，解析异常也走拒绝路径。
      } catch (const std::exception &) {
        // Missing / malformed peer addresses fail closed.
      }
      // 受限请求未命中时，invokeRemoval 直接返回 kNoPermission，不进入删除或改名事务。
      return false;
    }

   private:
    // 标记所有删除是否都需要匹配白名单。
    bool remove = false;
    // 标记递归删除及移入回收站是否单独受限。
    bool recursiveRemove = false;
    // 每项保存网络地址和前缀位数，供只读快照的所有持有者共享。
    std::vector<std::pair<folly::IPAddress, uint8_t>> networks;
  };

  // 地址提供者按次返回独立列表，生产服务从本机配置和管理端路由收集地址。
  using MetaIpsProvider = std::function<std::vector<std::string>()>;

  // 构造时订阅配置并同步发布仅含内联地址的快照，启动时再加载文件和 Meta 地址。
  explicit RootAccessPolicy(const RootAccessConfig &config, MetaIpsProvider metaIps = {})
      // 复制启动时的路径，后台读取无需再进入配置对象。
      : file_(config.allow_ips_file()),
        // 固定每次刷新结束后到下一次定时唤醒的等待时长。
        reloadInterval_(config.reload_interval()),
        // 接管提供者及其捕获的服务信息，让后台线程能在构造结束后继续查询。
        metaIpsProvider_(std::move(metaIps)),
        // 回调借用配置和策略，配置须存活到策略注销订阅为止。
        guard_(config.addCallbackAndInvoke([this, &config] {
          // Runs under the config tree lock: only copy inline values and publish.
          // 先持配置锁再取策略锁，重载线程在策略锁内只读这些副本，避免反向取锁。
          std::lock_guard lock(mutex_);
          // 整组替换操作名，使移除某个限制也能反映到下一份快照。
          operations_ = config.enable();
          // 复制内联名单，保留刷新线程维护的文件和路由来源。
          inlineIps_ = config.allow_ips();
          // 读取本次更新的开关，与上一次发布时的取值比较。
          const bool allowMetaIps = config.allow_meta_ips();
          // 关闭自动来源时立即撤掉已缓存的 Meta 地址，不必等下一轮刷新。
          if (!allowMetaIps) {
            // 只清理自动来源，同一地址若也在文件或内联名单中仍可命中。
            metaIps_.clear();  // Disabling takes effect immediately.
          // 仅从关闭切回开启时要求提前刷新，持续开启时沿用周期调度。
          } else if (!allowMetaIps_) {
            // 先记录待刷新状态，即使线程正在锁外读文件也不会漏掉通知。
            reloadNow_ = true;  // Re-enabling refreshes without waiting a full interval.
            // 唤醒等待中的线程，路由查询留到配置回调之外执行。
            wakeup_.notify_all();
          }
          // 保存新开关，供正在锁外采集地址的刷新线程回来后复查。
          allowMetaIps_ = allowMetaIps;
          // 用最新内联项和现有外部名单发布，重新开启的自动地址待采集后再加入。
          publish();
        })) {}

  // 析构先停止并等待后台线程，随后由守卫注销捕获本对象的回调。
  ~RootAccessPolicy() {
    {
      // 与等待谓词共用策略锁，避免线程检查完退出标志后错过停机。
      std::lock_guard lock(mutex_);
      // 设置持久退出标志，正在执行的重载会在下轮等待时看到它。
      stopping_ = true;
    }
    // 解锁后通知线程提前结束等待，避免析构阻塞整个刷新周期。
    wakeup_.notify_all();
    // 仅等待已启动的线程，确保其不再访问策略成员后才开始销毁成员。
    if (worker_.joinable()) worker_.join();
  }

  // 回调和线程绑定原对象地址，禁止复制出另一个策略所有者。
  RootAccessPolicy(const RootAccessPolicy &) = delete;
  // 禁止赋值替换仍有回调或刷新线程引用的状态。
  RootAccessPolicy &operator=(const RootAccessPolicy &) = delete;

  // Called once before exposing the RPC service. A configured file must load
  // successfully, even if the policy is currently disabled.
  // 在注册 RPC 服务前同步检查外部来源，成功后才交给后台定期刷新。
  Result<Void> start() {
    // 已有关联线程意味着重载循环已启动，不能再覆盖线程句柄。
    if (worker_.joinable()) {
      // 返回参数错误并保留正在运行的线程。
      return makeError(StatusCode::kInvalidArg, "Root access whitelist reload already started");
    }
    // 没有文件和地址提供者时只靠配置回调更新，无需创建线程。
    if (file_.empty() && !metaIpsProvider_) return Void{};
    // 首次加载错误直接传给服务初始化流程，即使操作限制为空也不能跳过。
    RETURN_ON_ERROR(reload());
    // 后台线程借用策略对象，生命周期由析构中的等待约束。
    worker_ = std::thread([this] {
      // 持策略锁检查唤醒条件，条件变量阻塞期间会释放该锁。
      std::unique_lock lock(mutex_);
      // 每轮在上次重载结束后重新计时，直到收到停止请求。
      while (true) {
        // 到期、停止或重新启用自动来源都能结束等待，谓词过滤无关唤醒。
        wakeup_.wait_for(lock, reloadInterval_, [this] { return stopping_ || reloadNow_; });
        // 停机优先于提前刷新，两者同时到达时不再发起读取。
        if (stopping_) break;
        // 先消费本轮刷新请求，锁外采集期间的新请求会保留到下一轮。
        reloadNow_ = false;
        // 释放策略锁再访问文件和路由，允许配置回调同时更新内联项。
        lock.unlock();
        // 重载内部自行加锁合并结果，调用时不能继续持有同一把锁。
        auto result = reload();
        // 运行中失败只限频记录，下轮仍会尝试读取同一路径。
        if (!result) {
          XLOGF_EVERY_MS(ERR,
                         60000,
                         "Root access whitelist reload failed, keeping the last loaded list: {}",
                         result.error());
        }
        // 重新持锁后再检查停止和刷新标志，接住采集期间到达的通知。
        lock.lock();
      }
    });
    // 返回时首轮加载已成功，后续刷新由策略持有的线程负责。
    return Void{};
  }

  // Reads allow_ips_file and refreshes the Meta IPs, publishing if either
  // changed. A file failure keeps the last loaded file list but still refreshes
  // the Meta IPs. The path is fixed at startup, so the file IO needs no lock.
  // Called by start() and then only by the reload thread.
  // 独立采集两种外部来源，在策略锁内合并变化并把文件读取状态返回调用方。
  Result<Void> reload() {
    // 使用本轮临时容器，解析中途失败不会污染上次发布的文件名单。
    std::vector<std::string> fileIps;
    // 没有文件视为成功的空来源，否则记录加载结果供合并和报错分别使用。
    auto fileResult = file_.empty() ? Result<Void>(Void{}) : loadFile(file_, fileIps);
    // 若有提供者，即使文件加载失败或自动名单已关闭也会调用，取锁后再决定是否采用结果。
    auto metaIps = metaIpsProvider_ ? metaIpsProvider_() : std::vector<std::string>{};
    // 锁外采集完成后才串行更新来源，发布时使用回调最近写入的内联值。
    std::lock_guard lock(mutex_);
    // 用一个标志合并两处变化，避免同时变动时发布中间版本。
    bool changed = false;
    // 只接受完整且有变化的文件结果，成功读取空数组可以清除旧名单。
    if (fileResult && fileIps != fileIps_) {
      // 将已验证的整组地址移入长期状态，供后续配置回调复用。
      fileIps_ = std::move(fileIps);
      // 文件变化足以触发重新构建快照。
      changed = true;
    }
    // 按当前开关丢弃锁外获得的地址，防止采集期间关闭的来源重新生效。
    if (!allowMetaIps_) metaIps.clear();
    // 比较筛选后的地址列表，路由变化可独立触发发布。
    if (metaIps != metaIps_) {
      // 整组替换自动名单，若本轮没有路由快照，生产提供者只返回回环网段和本机地址。
      metaIps_ = std::move(metaIps);
      // 即使文件没有更新也要让请求看到新的服务地址。
      changed = true;
    }
    // 两个外部来源都未变时复用现有快照，省去重新解析网段。
    if (changed) {
      // 一次发布合并后的完整策略，读者不会看到只更新一半的地址集合。
      publish();
      XLOGF(INFO, "Root access whitelist reloaded: file {} entries, meta {} entries", fileIps_.size(), metaIps_.size());
    }
    // 即便已发布路由变化，也要向启动方或后台循环报告文件错误。
    return fileResult;
  }

  // 读锁只覆盖共享指针的复制，请求释放锁后仍持有同一份不可变策略。
  std::shared_ptr<const Snapshot> snapshot() const { return *snapshot_.rlock(); }

 private:
  // 将白名单文件解析到调用方的临时数组，只有成功返回后才能采用其内容。
  static Result<Void> loadFile(const std::string &file, std::vector<std::string> &ips) {
    try {
      // 读取并解析完整 TOML 表，文件访问或语法异常在下方统一转换。
      auto table = toml::parse_file(file);
      // The file only carries the whitelist; reject typos such as `allow_ip`.
      // 遍历全部顶层键，防止合法名单旁混入被忽略的错误配置。
      for (const auto &entry : table) {
        // 文件只允许一个约定的键名，其他字段一律视为配置错误。
        if (entry.first.str() != "allow_ips") {
          // 报出未知键及所在文件，整份候选名单作废。
          return makeError(StatusCode::kInvalidConfig,
                           fmt::format("Root access whitelist: unknown key '{}' in {}", entry.first.str(), file));
        }
      }
      // 按数组读取唯一允许的字段，区分缺失字段和显式空数组。
      auto *array = table["allow_ips"].as_array();
      // 缺少名单或类型错误都不能解释成清空现有名单。
      if (!array) {
        // 向重载流程返回配置错误，保留上次成功加载的内容。
        return makeError(StatusCode::kInvalidConfig, "Root access whitelist: allow_ips must be an array in " + file);
      }
      // 按文件顺序逐个提取地址文本，空数组允许直接进入整体校验。
      for (const auto &entry : *array) {
        // 先检查元素类型，再由统一的地址解析器检查字符串内容。
        auto value = entry.value<std::string>();
        // 任意非字符串元素都会使本轮已读的其他条目一起失效。
        if (!value) {
          return makeError(StatusCode::kInvalidConfig,
                           "Root access whitelist: allow_ips entries must be strings in " + file);
        }
        // 复制到临时列表，解析表销毁后地址仍由调用方持有。
        ips.push_back(*value);
      }
      // 所有字符串还须通过与内联名单相同的 IPv4 和网段校验。
      if (!RootAccessConfig::validIps(ips)) {
        // 拒绝含非法地址的整份文件，不能只发布其中合法的条目。
        return makeError(StatusCode::kInvalidConfig, "Root access whitelist: invalid IPv4/CIDR in " + file);
      }
      // 至此整个数组可参与本轮替换，包括有意清空名单的情况。
      return Void{};
    // 捕获文件解析边界抛出的异常，避免异常直接逃出刷新线程。
    } catch (const std::exception &e) {
      // 将路径和解析原因随配置错误交还给启动或重载流程。
      return makeError(StatusCode::kInvalidConfig,
                       fmt::format("Root access whitelist: parse {} failed: {}", file, e.what()));
    }
  }

  // 调用方持策略锁构造完整快照，再用快照写锁替换共享指针，旧读者可继续使用原版本。
  void publish() { *snapshot_.wlock() = std::make_shared<const Snapshot>(operations_, inlineIps_, fileIps_, metaIps_); }

  // 启动时复制的白名单路径，空字符串表示没有文件来源。
  const std::string file_;
  // 后台线程每轮等待使用的固定时长。
  const Duration reloadInterval_;
  // 保存可选的地址采集回调，调用时不持策略锁。
  const MetaIpsProvider metaIpsProvider_;
  // 串行化配置回调与重载对名单、开关和等待条件的修改，读请求只取快照锁。
  std::mutex mutex_;
  // 在周期到期前传递停机或重新启用自动来源的通知。
  std::condition_variable wakeup_;
  // 析构置位后不再清除，保证后台循环最终退出等待。
  bool stopping_ = false;
  // 记录最新配置是否允许自动地址加入快照，锁外查询结束后还要复查。
  bool allowMetaIps_ = true;
  // 合并尚未消费的立即刷新请求，避免仅靠通知而丢失唤醒。
  bool reloadNow_ = false;
  // 每个策略最多持有一个重载线程，无外部来源时保持未启动。
  std::thread worker_;
  // 缓存当前受限操作名，重载合并时无需反向获取配置锁。
  std::vector<std::string> operations_;
  // 保存配置回调提供的地址，外部来源更新不会清空这部分。
  std::vector<std::string> inlineIps_;
  // 保存最近一次完整通过校验的文件名单，读取失败时继续使用。
  std::vector<std::string> fileIps_;
  // 保存开关允许的最近一批自动地址，关闭时立即清空。
  std::vector<std::string> metaIps_;
  // 只在复制或替换指针时锁定，快照本身由各请求共享持有。
  folly::Synchronized<std::shared_ptr<const Snapshot>> snapshot_;
  // Declared last: destroyed first, unregistering the callback before the state above.
  // 最后声明使其最先析构，先注销回调再销毁回调访问的成员。
  std::unique_ptr<ConfigCallbackGuard> guard_;
};

}  // namespace hf3fs::meta::server
