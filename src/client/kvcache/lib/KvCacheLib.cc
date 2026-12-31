#include "client/kvcache/lib/KvCacheLib.h"

#include <algorithm>
#include <folly/ScopeGuard.h>
#include <folly/executors/GlobalExecutor.h>
#include <folly/executors/thread_factory/InitThreadFactory.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/init/Init.h>
#include <folly/logging/xlog.h>
#include <numa.h>

#include "client/kvcache/KvCacheClient.h"
#include "client/kvcache/lib/Conv.h"
#include "client/kvcache/lib/IoBufHandle.h"
#include "client/kvcache/lib/KvCacheLibConfig.h"
#include "client/mgmtd/MgmtdClientForClient.h"
#include "common/app/AppInfo.h"
#include "common/app/ClientId.h"
#include "common/logging/LogInit.h"
#include "common/monitor/Monitor.h"
#include "common/net/Client.h"
#include "common/net/ib/IBDevice.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FileUtils.h"
#include "common/utils/RenderConfig.h"
#include "common/utils/StringUtils.h"
#include "common/utils/SysResource.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/Rpc.h"
#include "stubs/common/RealStubFactory.h"
#include "stubs/mgmtd/MgmtdServiceStub.h"

namespace hf3fs::kvcache::lib {

namespace {

/// Convert microseconds timeout to optional<uint64_t> microseconds for KvCacheClient.
/// 0 means no timeout (returns std::nullopt).
// 将公开接口的微秒参数转换成底层可选预算，四种批操作共用此约定。
std::optional<uint64_t> toTimeoutUs(uint64_t timeout_us) {
  // 零值不覆盖表操作默认的重试时限，避免被解释为立即超时。
  if (timeout_us == 0) return std::nullopt;
  // 事务路径和快速检查分别用它限制重试时间，外层 get() 没有单独的等待期限。
  return timeout_us;
}

/// Resolve symlinks in a path, returning the canonical (real) path.
/// If resolution fails (e.g. path doesn't exist yet), returns the original path unchanged.
// 本地轮询在创建时解析一次路径，后续各轮复用同一结果。
Path findRealPath(const Path &path) {
  // 用错误码接收解析失败，使后续仍能尝试按原路径读取。
  boost::system::error_code ec;
  // 规范化路径并展开符号链接，得到本次客户端使用的文件位置。
  auto real = boost::filesystem::canonical(path, ec);
  // 解析失败只警告，配置能否加载由实际读文件的步骤决定。
  if (ec) {
    XLOGF(WARN, "KvCacheLib: failed to resolve real path for {}: {}", path, ec.message());
    // 将未解析的路径交回加载器，保留原始查找方式。
    return path;
  }
  // 仅当路径发生变化时记录两者，方便定位轮询目标。
  if (real != path) {
    XLOGF(INFO, "KvCacheLib: config path contains symlinks: {} -> {}", path, real);
  }
  // 成功后缓存这个目标，轮询时不再重新解析原链接。
  return real;
}

/// Loads a config file into `config` with cold semantics. Returns the raw (unrendered) content.
// 启动文件与本地完整配置共用首次加载流程，成功时交回未渲染的文本。
template <typename Config>
hf3fs::Result<std::string> loadConfigFile(const std::string &path, const flat::AppInfo &appInfo, Config &config) {
  // 把分阶段的早退收束到外层，统一记录失败文件及原因。
  auto result = [&]() -> hf3fs::Result<std::string> {
    // loadFile() reads a missing file as empty, which would start with all defaults.
    // 先检查文件是否存在，避免缺失文件被读取为空串而启用全部默认值。
    if (!boost::filesystem::exists(path)) {
      // 缺少指定配置属于启动参数错误，停止后续初始化。
      return makeError(StatusCode::kInvalidArg, fmt::format("config file {} not found", path));
    }
    // 读取原始文本，同时保留用于后续比较的模板内容。
    auto content = loadFile(Path(path));
    // 读取出错时不再尝试渲染或修改配置。
    RETURN_ON_ERROR(content);
    // 用当前主机和进程上下文展开模板，生成待解析的配置文本。
    auto rendered = renderConfig(*content, &appInfo);
    // 模板展开失败时将原因交回工厂，不能拿原文代替渲染结果。
    RETURN_ON_ERROR(rendered);
    // 首次按冷启动语义原子更新，允许在创建组件前设置冷配置项。
    RETURN_ON_ERROR(config.atomicallyUpdate(std::string_view(*rendered), /*isHotUpdate=*/false));
    // 交回原文供文件轮询比较，避免每轮都重新渲染。
    return std::move(*content);
  }();
  // 任一阶段失败都在此补充文件路径，保留原错误码。
  if (!result) {
    XLOGF(ERR, "KvCacheLib: failed to load config file {}: {}", path, result.error());
  }
  // 调用方得到首次生效的原文或导致启动中止的错误。
  return result;
}

/// create(): KvCacheLibConfig loaded from a local file, and reloaded as a hot update when the file changes.
// 本地模式持有配置和两份比较基准，由一个后台任务串行检查变化。
class FileConfigReloader {
 public:
  // 构造时固定轮询目标，借用客户端持有的应用信息供各轮渲染。
  FileConfigReloader(const std::string &path, const flat::AppInfo &appInfo)
      // 保存调用者指定的名称，便于日志对照实际文件。
      : path_(path),
        // 只在此处展开路径，首次读取和后续轮询使用同一目标。
        realPath_(findRealPath(Path(path)).string()),
        // 引用同一个上下文，后续渲染可见启动阶段补入的集群标识。
        appInfo_(appInfo) {}

  // 返回长期存活的配置对象，已启动的组件可继续引用其中各节。
  const KvCacheLibConfig &config() const { return config_; }
  // 向启动日志提供用户传入的路径。
  const std::string &path() const { return path_; }
  // 暴露实际读取路径，便于核对符号链接解析结果。
  const std::string &realPath() const { return realPath_; }

  // Initial load, applied with cold semantics.
  // 在创建任何依赖配置的客户端前完成首次加载。
  hf3fs::Result<hf3fs::Void> load() {
    // 以解析后的路径读取文件，冷更新当前加载器拥有的配置。
    auto content = loadConfigFile(realPath_, appInfo_, config_);
    // 首次失败直接中断启动，此时没有可继续使用的旧配置。
    RETURN_ON_ERROR(content);
    // 保存成功原文，作为后台首次检查的比较基准。
    lastContent_ = std::move(*content);
    // 首次配置与比较基准均已就绪。
    return hf3fs::Void{};
  }

  // Periodic reload, applied with hot semantics. Unchanged content and content that already failed are skipped.
  // 每轮只尝试尚未生效且与上次失败内容不同的原文。
  void reload() {
    // 直接读取固定目标，轮询不重复首次加载时的存在性检查。
    auto contentRes = loadFile(Path(realPath_));
    // 读文件出错时不修改成功或失败记录。
    if (!contentRes) {
      XLOGF(WARN, "KvCacheLib: read config file {} (real: {}) failed: {}", path_, realPath_, contentRes.error());
      // 留待下一轮重新读文件，当前配置继续服务。
      return;
    }
    // 接管原文以便后续移入成功或失败缓存。
    std::string content = std::move(*contentRes);
    // 原文与生效或失败记录相同就跳过，失败记录初始为空串，因此此时也会跳过空文件。
    if (content == lastContent_ || content == lastFailedContent_) {
      // 跳过本轮渲染和回调，重复的坏配置也不会反复告警。
      return;
    }
    // 对变化后的文本重新展开模板，使用客户端当前的应用信息。
    auto renderRes = renderConfig(content, &appInfo_);
    // 渲染失败时尚未触碰生效配置。
    if (!renderRes) {
      XLOGF(WARN, "KvCacheLib: render config failed: {}", renderRes.error());
      // 记住失败原文，使相同输入在下一轮直接跳过。
      lastFailedContent_ = std::move(content);
      // 本轮结束，等待文件内容改变。
      return;
    }
    // 对已有组件应用热更新，交由配置框架检查可变项并触发回调。
    auto updateRes = config_.atomicallyUpdate(std::string_view(*renderRes), /*isHotUpdate=*/true);
    // 更新失败时仍保留上一次成功的原文作为基准。
    if (!updateRes) {
      XLOGF(WARN, "KvCacheLib: hot update config failed: {}", updateRes.error());
      // 缓存导致热更新失败的文本，抑制重复尝试。
      lastFailedContent_ = std::move(content);
      // 不进入成功分支，后续仍可接受不同内容。
      return;
    }
    XLOGF(INFO, "KvCacheLib: config hot-reloaded successfully");
    // 以刚生效的原文替换变化检测基准。
    lastContent_ = std::move(content);
    // 清除旧失败记录，之后再遇到那份内容可重新尝试。
    lastFailedContent_.clear();
  }

 private:
  // 保留用户提供的路径，加载失败时与实际路径一起报告。
  std::string path_;      // Original path from user (may contain symlinks).
  // 首次解析出的文件名同时用于首次加载和周期读取。
  std::string realPath_;  // Resolved path with symlinks expanded (used for loading).
  // 借用所属客户端的渲染上下文，生命周期覆盖后台轮询。
  const flat::AppInfo &appInfo_;
  // 最近一次成功应用的文件原文，未展开模板变量。
  std::string lastContent_;        // Raw content (before rendering) of the applied config, for change detection.
  // 上次渲染或热更新失败的原文，下一次成功后清空。
  std::string lastFailedContent_;  // Last raw content that failed hot update, to suppress repeated logs.
  // 原地更新这份配置，避免客户端引用临时解析对象。
  KvCacheLibConfig config_;
};

// 在同步工厂内等待首次会话续期，失败时按有界退避再次尝试。
hf3fs::Result<hf3fs::Void> establishClientSession(client::IMgmtdClientForClient &mgmtdClient) {
  // 阻塞调用线程直到协程交回最终结果，管理端操作仍通过协程等待。
  return folly::coro::blockingWait([&]() -> CoTryTask<void> {
    // 第一次失败后从十毫秒开始等待。
    auto retryInterval = std::chrono::milliseconds(10);
    // 单次退避最多一秒，限制连续失败时的等待间隔。
    constexpr auto maxRetryInterval = std::chrono::milliseconds(1000);
    // 保存最近一次续期结果，耗尽次数时把最后的错误交给工厂。
    hf3fs::Result<hf3fs::Void> res = hf3fs::Void{};
    // 最多调用四十次续期接口，每次调用内部还可能重试 RPC。
    for (int i = 0; i < 40; ++i) {
      // 使用先前设置的会话载荷向管理端登记或续期。
      res = co_await mgmtdClient.extendClientSession();
      // 续期成功即退出，即使随响应下发的新配置未获监听器接受。
      if (res) break;
      XLOGF(CRITICAL, "KvCacheLib: establish client session failed: {}\nretryCount: {}", res.error(), i);
      // 每次失败后挂起协程，最后一次失败也会经过这段等待。
      co_await folly::coro::sleep(retryInterval);
      // 下一次等待翻倍，到一秒后保持不变。
      retryInterval = std::min(2 * retryInterval, maxRetryInterval);
    }
    // 返回成功或最后一次失败，由启动路径决定是否继续。
    co_return res;
  }());
}

/// A started net::Client and an MgmtdClient on it, constructed but not started. Both keep references to their
/// configs. Members are destroyed in reverse order, so MgmtdClient stops before its net::Client.
// 将相互依赖的网络客户端和管理客户端一起交给启动方。
struct MgmtdClients {
  // 独占网络实例，管理端存根借用它，因此声明在前以便最后析构。
  std::unique_ptr<net::Client> netClient;
  // 管理客户端构造后尚未启动，调用方按引导或常驻用途选择启动步骤。
  std::shared_ptr<client::MgmtdClientForClient> mgmtdClient;
};

// 用指定集群和两节配置创建客户端组合，这一步只启动网络层。
hf3fs::Result<MgmtdClients> startMgmtdClients(const String &clusterId,
                                              const net::Client::Config &clientConfig,
                                              const client::MgmtdClientForClient::Config &mgmtdConfig) {
  // 网络实例引用传入配置，引导期和常驻期分别使用各自的配置源。
  auto netClient = std::make_unique<net::Client>(clientConfig);
  // 必须先启动网络线程池，后续管理客户端才有可用的执行器。
  if (auto res = netClient->start(); !res) {
    XLOGF(ERR, "KvCacheLib: net::Client start failed: {}", res.error());
    // 网络启动失败时直接传播错误，不再创建依赖它的存根。
    return makeError(res.error());
  }
  // 工厂捕获网络对象的裸指针，转移独占指针不会改变该对象地址。
  auto ctxCreator = [netClient = netClient.get()](net::AddressList addr) {
    // 将目标地址列表交给网络层，为管理端 RPC 创建序列化上下文。
    return netClient->serdeCtx(std::move(addr));
  };
  // 把集群标识、真实服务存根工厂和管理端配置组合成待启动客户端。
  auto mgmtdClient = std::make_shared<client::MgmtdClientForClient>(
      clusterId,
      // 按管理端地址创建实际 RPC 存根，复用刚启动的网络实例。
      std::make_unique<stubs::RealStubFactory<mgmtd::MgmtdServiceStub>>(std::move(ctxCreator)),
      mgmtdConfig);
  // 一并移交两个对象，以便调用方按依赖顺序释放。
  return MgmtdClients{std::move(netClient), std::move(mgmtdClient)};
}

/// Helper to construct an InvalidArg Status.
// 将本层发现的节点或核心配置错误表示为公开参数错误。
inline Status makeInvalidArgStatus(std::string msg) {
  // 说明文字随状态转移，调用方可在临时格式化字符串销毁后读取。
  return Status{.code_ = static_cast<int32_t>(StatusCode::kInvalidArg), .message = std::move(msg)};
}

/// Status of IO after the client is shut down.
// 已关闭的表操作与开表请求共用未初始化状态。
inline Status shutDownStatus() {
  // 沿用存储客户端的错误码，消息明确指出客户端已经关闭。
  return Status{.code_ = static_cast<int32_t>(StorageClientCode::kNotInitialized),
                .message = "KvCacheLib client is shut down"};
}

/// Fill a vector of size `count` with the same InvalidArg error.
// 在批次提交前发现参数错误时，为每个输入位置构造同一失败结果。
template <typename T>
std::vector<T> makeErrorVec(size_t count, std::string msg) {
  // 读结果通过状态构造无值项，写结果直接保存状态，均保留原项数。
  return std::vector<T>(count, makeInvalidArgStatus(std::move(msg)));
}

/// Validate that all items in a batch that carry a buffer share the same active NUMA node.
/// Requests without a buffer (zero-length blobs) have no data to move, hence no NUMA
/// affinity: `getNumaNode(i)` returns std::nullopt for them and they are exempt from validation.
/// A request WITH a buffer must still carry an active node — numa_node == -1 or an inactive
/// placeholder slot fails with kInvalidArg, so a real buffer can never silently lose its NUMA affinity.
/// Returns the validated numa_node (>= 0) on success; -1 if non-NUMA mode, count == 0, or no
/// request in the batch carries a buffer (caller falls back to the round-robin executor).
/// On failure, fills *errOut and returns -1.
// 读写共用节点校验，取节点的回调区分没有缓冲区和有缓冲区却未指定节点。
template <typename T, typename GetNumaNode>
int validateNumaBatch(const char *op,
                      size_t count,
                      const std::vector<std::unique_ptr<CPUExecutorGroup>> &numaExecutors,
                      GetNumaNode &&getNumaNode,
                      std::vector<T> *errOut) {
  // 槽数包含停用节点，先用它判断物理编号范围。
  int numaNodeCount = static_cast<int>(numaExecutors.size());
  // 未配置执行组或批次为空时无需读取请求数组。
  if (numaNodeCount <= 0 || count == 0) {
    // 不填错误向量，调用方可走通用调度路径。
    return -1;
  }
  // 单独记录是否见过缓冲区，避免把真实句柄的负节点号当作无缓冲。
  bool seen = false;
  // 首个带缓冲区的请求将确定整批目标节点。
  int batchNuma = -1;
  // 保留首个带缓冲区的位置，冲突时可报告两项下标。
  size_t batchNumaIdx = 0;
  // 按输入顺序检查所有句柄，遇到首个节点冲突即拒绝整批。
  for (size_t i = 0; i < count; ++i) {
    // 从当前请求提取可选节点，保留显式负值供后续检查。
    std::optional<int> n = getNumaNode(i);
    // 无缓冲区的项不约束调度节点，数据长度是否合法留给底层判断。
    if (!n.has_value()) {
      // 跳过该项，后面的真实句柄仍可决定批次归属。
      continue;  // no buffer → no NUMA affinity
    }
    // 第一项带缓冲区的请求建立后续比较基准。
    if (!seen) {
      // 标记已有基准，之后即便节点为负也不再改选。
      seen = true;
      // 记录该句柄声明的物理节点号。
      batchNuma = *n;
      // 记录实际下标，前面可能有多个无缓冲请求。
      batchNumaIdx = i;
      // 首项无需与自身比较，继续寻找冲突。
      continue;
    }
    // 同批只选一个执行组，节点不同不能按各自亲和性提交。
    if (*n != batchNuma) {
      XLOGF(WARN,
            "KvCacheLib: {} batch has mixed NUMA nodes: req[{}]={}, req[{}]={}",
            op,
            batchNumaIdx,
            batchNuma,
            i,
            *n);
      // 用操作名标明失败的读写批次，所有位置均返回参数错误。
      *errOut = makeErrorVec<T>(count, fmt::format("mixed NUMA nodes in {} batch", op));
      // 停止扫描，调用者先检查错误向量再解释负返回值。
      return -1;
    }
  }
  // 全部请求均无缓冲区时没有指定执行节点。
  if (!seen) {
    // 保持错误向量为空，允许调用方轮询活动节点。
    return -1;
  }
  // 拒绝未指定的负编号及超过物理槽位范围的编号，避免越界访问。
  if (batchNuma < 0 || batchNuma >= numaNodeCount) {
    XLOGF(WARN, "KvCacheLib: {} batch has invalid NUMA node {}, expected [0, {})", op, batchNuma, numaNodeCount);
    // 把实际编号和允许范围写入每一项，便于调用方修正注册参数。
    *errOut = makeErrorVec<T>(count, fmt::format("invalid NUMA node {}, expected [0, {})", batchNuma, numaNodeCount));
    // 有真实句柄时禁止静默退回通用执行器。
    return -1;
  }
  // 编号在范围内仍可能指向显式绑核模式留下的空槽。
  if (numaExecutors[batchNuma] == nullptr) {
    XLOGF(WARN, "KvCacheLib: {} batch targets inactive NUMA node {}", op, batchNuma);
    // 停用节点没有线程可接收任务，整批返回参数错误。
    *errOut = makeErrorVec<T>(count, fmt::format("inactive NUMA node {} in {} batch", batchNuma, op));
    // 让调用方在访问空执行组之前返回。
    return -1;
  }
  // 所有真实缓冲区均指向同一活动节点，可直接按物理编号选组。
  return batchNuma;
}

}  // namespace

// 把调用者持有的内存注册为可供读写共享的区域，并记录其 NUMA 归属。
std::shared_ptr<IoBufHandle> KvCacheLibClient::register_io_buf(uint8_t *data, size_t size, int numa_node) const {
  // 按起始地址和字节数注册内存，节点号用于后续调度而非搬迁数据。
  auto res = registerIoBuf(data, size, numa_node);
  // 注册失败时只在日志保留详细原因，公开接口用空指针指示失败。
  if (!res) {
    XLOGF(ERR, "KvCacheLib: failed register io buf: {}", res.error().describe());
    // 不向调用方暴露未注册的句柄。
    return nullptr;
  }
  // 交回共享句柄，用户内存本身仍须由调用方维持有效。
  return res.value();
}

// 按相对字节偏移和长度派生子句柄，共用原注册区和节点号。
std::shared_ptr<IoBufHandle> KvCacheLibClient::sub_slice(const IoBufHandle &handle,
                                                         uint64_t offset,
                                                         uint64_t length) const {
  // subrange 判定越界时内部区域为空，外层仍可有句柄，调用方应先检查范围。
  return sliceIoBuf(handle, offset, length);
}

// ============================================================================
// KvCacheLibImplClient — real implementation backed by KvCacheClient
// ============================================================================

// 真实客户端集中持有配置、通信组件和执行组，开表时把自身共享引用交给表。
class KvCacheLibImplClient final : public KvCacheLibClient, public std::enable_shared_from_this<KvCacheLibImplClient> {
 public:
  // 最后一个引用释放或工厂中途失败时，统一清理已启动的部分。
  ~KvCacheLibImplClient() override { shutdown(); }

  // 先验证当前表配置，再创建只保存名称和客户端的句柄。
  Result<std::shared_ptr<KvCacheLibTable>> open_table(const std::string &name) override;

  // 管理端模式在读锁内复制应用配置，本地模式没有更新器，返回空串。
  std::string app_config() const override { return runtimeUpdater_ ? runtimeUpdater_->appConfig() : std::string(); }

  // 关闭入口可重复调用，调用方负责先结束所有在途表操作。
  void shutdown() override;

  // IO of the tables.
  // 对指定表的键数组仅读取元数据，按位置返回命中或错误。
  std::vector<Result<ReadResponse>> check(const std::string &table,
                                          const BlobKey *keys,
                                          size_t count,
                                          uint64_t timeout_us);
  // 按批次选项读取指定表，数据进入请求中的注册区。
  std::vector<Result<ReadResponse>> read(const std::string &table,
                                         ReadRequest *reqs,
                                         size_t count,
                                         const ReadOptions &options);
  // 将指定表的写请求交给事务客户端，逐项返回状态。
  std::vector<Status> write(const std::string &table, WriteRequest *reqs, size_t count, uint64_t timeout_us);
  // 按键强删，依据返回的旧元数据判断本次是否删到了可见版本。
  std::vector<Status> remove(const std::string &table, const BlobKey *keys, size_t count, uint64_t timeout_us);

  // Internal state.
  // 本地模板与管理端配置共用主机上下文，需比借用它的更新器活得更久。
  flat::AppInfo appInfo;  // Template rendering context (hostname, clusterId, tags, ...).

  // Set by shutdown(); later IO of the tables fails instead of using torn-down components.
  // 原子标志阻止重复清理和关闭后的新操作，不能等待已通过检查的请求。
  std::atomic<bool> stopped_{false};

  // Config. Only the members of the factory that created this client are set. They are declared before the
  // clients below, which keep references to them, so they are destroyed after those clients.
  // 本地工厂独占文件加载器，其配置被常驻组件引用。
  std::unique_ptr<FileConfigReloader> fileReloader_;       // create()
  // 管理端工厂保留启动配置，提供引导地址和进程级设置。
  std::unique_ptr<KvCacheLauncherConfig> launcherConfig_;  // createFromMgmtd(): read once at startup
  // 更新器拥有常驻组件引用的运行配置，续期监听器只借用它。
  std::unique_ptr<RuntimeConfigUpdater> runtimeUpdater_;   // createFromMgmtd(): updated through mgmtd
  // Points into the config above; set by startKvCache().
  // 指向当前配置中的执行组参数，启动缓存客户端后才能解引用。
  const CPUExecutorGroup::Config *numaExecutorConfig_ = nullptr;
  // 缓存启动时的绑核开关，结合调用方的核心列表决定空槽是否停用。
  bool bindCpuCores_ = false;

  // 常驻管理连接及后台线程池归此网络实例所有，最后才可停止。
  std::unique_ptr<net::Client> client;
  // 为缓存客户端提供路由和会话，移除路由监听器前须保留对象。
  std::shared_ptr<client::MgmtdClientForClient> mgmtdClient;
  // 负责按表解析请求并驱动底层存储事务，所有真实表共享它。
  std::unique_ptr<hf3fs::kvcache::KvCacheClient> kvClient;
  // 仅本地模式用此任务管理器轮询配置，关闭时先等待任务退出。
  std::unique_ptr<BackgroundRunner> backgroundRunner;
  // 仅在本次 IB 启动成功后置位，供部分初始化失败时判断是否停止。
  bool ibStarted = false;
  // 可选监控启动失败时保持假值，清理时跳过对应停止调用。
  bool monitorStarted = false;

  // NUMA-aware executor groups (empty in non-NUMA mode).
  // Indexed by physical NUMA node ID; inactive placeholder slots are nullptr.
  // 物理槽位总数包含空槽，零表示未启用节点执行组。
  int numaNodeCount_ = 0;
  // 下标与注册句柄的节点号对齐，停用位置保留空指针。
  std::vector<std::unique_ptr<CPUExecutorGroup>> numaExecutors_;
  // 只收录已建组的物理编号，供无亲和性批次轮询。
  std::vector<int> activeNumaNodes_;
  // 多个并发调用原子领取轮询序号，计数器不负责保护执行组的生存期。
  mutable std::atomic<size_t> numaRR_{0};

  // TODO: Implement proper user info retrieval (for example, via configuration).
  // 当前会话使用默认用户信息，未从应用配置提取身份。
  flat::UserInfo getUserInfo() const { return flat::UserInfo{}; }

  // 未启用节点调度时从常驻网络客户端的处理线程池选择执行器。
  auto &executor() { return client->tpg().procThreadPool().randomPick(); }

  /// Pick an executor: round-robin across active NUMA executors if in NUMA mode, else proc pool.
  ///
  /// This would be used in remove and check to avoid syncing among numa nodes.
  // 为查询、删除及没有缓冲区约束的读写批次选择执行器。
  folly::CPUThreadPoolExecutor &pickExec() {
    // 有活动节点才可按列表长度取模，跳过所有占位槽。
    if (!activeNumaNodes_.empty()) {
      // 只需原子分配序号，节点列表在客户端对外提供服务前已建好。
      auto idx = numaRR_.fetch_add(1, std::memory_order_relaxed) % activeNumaNodes_.size();
      // 先还原物理编号，再在该组内探测队列较短的执行器。
      return numaExecutors_[activeNumaNodes_[idx]]->pickNextFree();
    }
    // 无活动组时复用网络处理线程池。
    return executor();
  }

  /// Pick the executor for a specific NUMA node (validated active by validateNumaBatch).
  ///
  /// This would be used in set and get to avoid memory computing among numa nodes.
  // 按校验过的节点号调度，调用前必须已排除越界和停用槽。
  folly::CPUThreadPoolExecutor &pickExecForNuma(int numaNode) {
    // 已建立节点组时才按物理编号访问执行器数组。
    if (numaNodeCount_ > 0) {
      // 在指定组内选队列，避免把有亲和性的批次轮询到别处。
      return numaExecutors_[numaNode]->pickNextFree();
    }
    // 未启用节点组时仍可交给通用处理池。
    return executor();
  }

  // ---- Startup, run once by the factories; each step logs its own error ----

  // create(): everything from one local file, polled for hot updates.
  // 本地文件路径同时提供全局和业务配置，成功后启动文件轮询。
  hf3fs::Result<hf3fs::Void> initFromFile(const std::string &configPath);

  // createFromMgmtd(): launcher file read once, runtime config from mgmtd.
  // 按启动文件连接管理端，用选定的应用类型拉取配置并注册会话。
  hf3fs::Result<hf3fs::Void> initFromMgmtd(const std::string &launcherPath, RuntimeConfigType configType);

  // 在读取模板前准备主机、进程和版本信息。
  hf3fs::Result<hf3fs::Void> initAppInfo();

  // Logging, IBManager and Monitor, process-wide and started once.
  // Config is KvCacheLibConfig or KvCacheLauncherConfig, which share these sections.
  // 两种文件配置共用日志、设备和可选监控的启动入口。
  template <typename Config>
  hf3fs::Result<hf3fs::Void> startGlobals(const Config &config);

  // The long-lived net::Client and MgmtdClient, see startMgmtdClients().
  // 从选定的网络与管理配置建立常驻组件并接管所有权。
  hf3fs::Result<hf3fs::Void> startClients(const net::Client::Config &clientConfig,
                                          const client::MgmtdClientForClient::Config &mgmtdConfig);

  // Sets the session payload and starts MgmtdClient without its background tasks (periodic routing refresh
  // and session renewal); each factory calls mgmtdClient->startBackgroundTasks() at its own point.
  // 设置对应类型的会话载荷，后台续期由各启动路径另行开启。
  void startMgmtd(flat::NodeType sessionType);

  // 等待首次路由刷新结果，失败则不进入缓存客户端启动阶段。
  hf3fs::Result<hf3fs::Void> refreshRoutingInfo();

  // createFromMgmtd() phase one: temporary clients built from the launcher config load the universal tags and apply
  // the latest runtime config, then stop. They neither open a client session nor fetch routing info.
  // 临时连接只用于获取主机标签和指定应用配置，返回时释放。
  hf3fs::Result<hf3fs::Void> bootstrap(flat::NodeType nodeType);

  // Fills the host's universal tags, available to config templates like in FUSE.
  // 以物理主机名查询模板展开所需的通用标签。
  hf3fs::Result<hf3fs::Void> loadUniversalTags(client::MgmtdClientForClient &mgmtd);

  // Applies the latest runtime config published in mgmtd, cold as the first one.
  // 以版本零请求最新发布内容，缺失时检查是否已有有效配置。
  hf3fs::Result<hf3fs::Void> fetchRuntimeConfig(client::MgmtdClientForClient &mgmtd, flat::NodeType nodeType);

  // 在工厂返回前等待会话续期成功或尝试次数耗尽。
  hf3fs::Result<hf3fs::Void> establishSession();

  // KvCacheClient. Config is KvCacheLibConfig or KvCacheRuntimeConfig, which share these sections.
  // 从已选配置启动存储事务和表配置监听，并保存节点调度参数。
  template <typename Config>
  hf3fs::Result<hf3fs::Void> startKvCache(const Config &config);

  // Per-NUMA executor groups, created last.
  // 根据调用方给出的物理槽位创建执行组，错误由工厂转交给调用方。
  Status addNumaExecutors(const NumaConfig &numaConfig);
};

/// Table handle: the client plus a table name.
// 每个真实表只保存客户端和表名，避免长期持有开表时的配置快照。
class KvCacheLibImplTable final : public KvCacheLibTable {
 public:
  // 接管共享引用和表名副本，调用方释放原始参数后句柄仍可用。
  KvCacheLibImplTable(std::shared_ptr<KvCacheLibImplClient> client, std::string name)
      // 显式关闭只拆除客户端资源，表仍持有客户端，后续调用可据此检查关闭标志。
      : client_(std::move(client)),
        // 保存独立名称，后续调用无需重新传入表名。
        name_(std::move(name)) {}

  // 借出句柄持有的稳定名称，避免每次查询复制字符串。
  const std::string &name() const override { return name_; }

  // 将当前表绑定到这批只读键，结果顺序由客户端保留。
  std::vector<Result<ReadResponse>> check(const BlobKey *keys, size_t count, uint64_t timeout_us) override {
    // 连同微秒预算转交元数据查询，不创建数据缓冲区。
    return client_->check(name_, keys, count, timeout_us);
  }
  // 表句柄只补入名称，节点选择与读模式转换由客户端完成。
  std::vector<Result<ReadResponse>> read(ReadRequest *reqs, size_t count, const ReadOptions &options) override {
    // 透传原请求数组，使注册区直接接收读取结果。
    return client_->read(name_, reqs, count, options);
  }
  // 同一表的写入复用客户端执行组和事务配置。
  std::vector<Status> write(WriteRequest *reqs, size_t count, uint64_t timeout_us) override {
    // 转交整批请求和超时，调用方按原下标消费状态。
    return client_->write(name_, reqs, count, timeout_us);
  }
  // 删除操作只需要表名和键，无需持有数据区。
  std::vector<Status> remove(const BlobKey *keys, size_t count, uint64_t timeout_us) override {
    return client_->remove(name_, keys, count, timeout_us);
  }

 private:
  // 共享引用使表可在外部客户端指针释放后继续调用。
  std::shared_ptr<KvCacheLibImplClient> client_;
  // 仅固定逻辑表名，每次操作重新查找有效配置。
  std::string name_;
};

// ============================================================================
// Startup steps
// ============================================================================

// 在首次模板渲染前收集运行环境，集群标识待解析文件后再补。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::initAppInfo() {
  // Template rendering context. clusterId is set by startGlobals() once the config is parsed.
  // 获取物理主机名作为通用标签查询和会话标识的依据。
  auto hostnameRes = SysResource::hostname(/*physicalMachineName=*/true);
  // 物理机名不可用时无法建立一致的主机上下文。
  if (!hostnameRes) {
    XLOGF(ERR, "KvCacheLib: failed to get hostname: {}", hostnameRes.error());
    // 将系统查询错误交给工厂，不继续解析配置。
    return makeError(hostnameRes.error());
  }
  // 保存物理机名，后续获取容器名称不会覆盖它。
  appInfo.hostname = std::move(*hostnameRes);
  // In k8s, HOSTNAME is the pod name. Reported to mgmtd in the session description.
  // 单独获取进程所在环境的主机名，用于会话描述。
  auto podnameRes = SysResource::hostname(/*physicalMachineName=*/false);
  // 即使已取得物理机名，第二次查询失败也会终止初始化。
  if (!podnameRes) {
    XLOGF(ERR, "KvCacheLib: failed to get podname: {}", podnameRes.error());
    // 原样返回环境名称查询错误。
    return makeError(podnameRes.error());
  }
  // 将容器名与物理主机名分开保留。
  appInfo.podname = std::move(*podnameRes);
  // 填入本进程编号供模板引用。
  appInfo.pid = SysResource::pid();
  // 将当前构建版本写入应用上下文。
  appInfo.releaseVersion = flat::ReleaseVersion::fromVersionInfo();
  // 主机信息已备齐，可以开始读取本地文件。
  return hf3fs::Void{};
}

// 两个工厂均从本地文件启动进程级组件，运行配置不会重建这些资源。
template <typename Config>
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::startGlobals(const Config &config) {
  // 解析文件后补入集群标识，引导和常驻连接都使用它。
  appInfo.clusterId = config.cluster_id();

  // 日志初始化走 Folly 的 initLoggingOrDie，工厂没有将这一步的失败转换为 Status。
  logging::initOrDie(logging::generateLogConfig(config.log(), "kvcache_lib"));

  // 按设备配置启动 IB 管理器，为后续注册用户内存准备设备。
  auto ibResult = net::IBManager::start(config.ib_devices());
  // 设备启动失败会阻止真实客户端继续初始化。
  if (!ibResult) {
    XLOGF(ERR, "KvCacheLib: IBManager start failed: {}", ibResult.error());
    // 把设备错误传回工厂，此时尚未标记 IB 已启动。
    return makeError(ibResult.error());
  }
  // 记录已取得的设备资源，后续任何阶段失败均可按标志清理。
  ibStarted = true;

  // Monitor is optional, ignore errors.
  // 在设备就绪后尝试启动监控，监控缺失不阻断数据操作。
  auto monitorResult = monitor::Monitor::start(config.monitor());
  // 只有启动成功才需要在关闭时停止监控。
  if (monitorResult) {
    // 置位清理标志，避免对未启动的监控执行停止操作。
    monitorStarted = true;
  // 监控失败只告警，保留已启动的设备继续初始化。
  } else {
    XLOGF(WARN, "KvCacheLib: monitor start failed: {}, continuing without monitor", monitorResult.error());
  }
  // 必需的全局组件已就绪，允许创建网络连接。
  return hf3fs::Void{};
}

// 将所选配置创建的客户端组合转为常驻成员。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::startClients(const net::Client::Config &clientConfig,
                                                              const client::MgmtdClientForClient::Config &mgmtdConfig) {
  // 使用已确定的集群标识和两节配置构造相互依赖的客户端。
  auto clients = startMgmtdClients(appInfo.clusterId, clientConfig, mgmtdConfig);
  // 启动网络失败时不接管任何半成品。
  RETURN_ON_ERROR(clients);
  // 先保留存根工厂借用的网络对象，移动指针不改变地址。
  client = std::move(clients->netClient);
  // 接管管理客户端，稍后再配置会话并启动。
  mgmtdClient = std::move(clients->mgmtdClient);
  // 两个成员均已可用，启动方可以设置会话载荷。
  return hf3fs::Void{};
}

// 启动常驻管理客户端，但把周期任务的开启时点交给具体工厂。
void KvCacheLibImplClient::startMgmtd(flat::NodeType sessionType) {
  // 基于主机名生成本次客户端标识，后续续期沿用同一个标识。
  auto clientId = ClientId::random(appInfo.hostname);
  // 将十六进制标识和会话数据存入管理客户端，首次续期据此组装请求。
  mgmtdClient->setClientSessionPayload({clientId.uuid.toHexString(),
                                        // 会话类型决定续期携带哪一类应用配置的版本。
                                        sessionType,
                                        // 组织管理端展示和比对的主机、实例说明、服务组及版本。
                                        flat::ClientSessionData::create(
                                            // 物理主机名同时用作管理端查询通用标签的标识。
                                            /*universalId=*/appInfo.hostname,
                                            // 用容器名称区分同一主机上的应用实例。
                                            /*description=*/fmt::format("kvcache-lib: {}", appInfo.podname),
                                            // 把应用上下文中的服务组随会话上报。
                                            /*serviceGroups=*/appInfo.serviceGroups,
                                            // 上报运行库对应的发布版本。
                                            flat::ReleaseVersion::fromVersionInfo()),
                                        // 附上当前实现提供的默认用户信息。
                                        getUserInfo()});

  // 借用网络后台线程池启动管理客户端，暂不发起周期刷新和续期。
  folly::coro::blockingWait(mgmtdClient->start(&client->tpg().bgThreadPool().randomPick(), /*startBackground=*/false));
}

// 在建立存储事务客户端前同步检查初始路由刷新结果。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::refreshRoutingInfo() {
  // 以启动原因请求非强制刷新，阻塞等待管理客户端返回。
  auto refreshResult =
      folly::coro::blockingWait(mgmtdClient->refreshRoutingInfo(/*force=*/false, "kvcache_lib_startup"));
  // 首次刷新失败时不让后续组件在路由未就绪的状态下启动。
  if (!refreshResult) {
    XLOGF(ERR, "KvCacheLib: initial refreshRoutingInfo failed: {}", refreshResult.error());
    // 将底层错误传给当前工厂，由客户端析构回收已启动资源。
    return makeError(refreshResult.error());
  }
  // 刷新请求已成功，后续可继续建立会话。
  return hf3fs::Void{};
}

// 在常驻客户端创建前借助启动配置取得首份有效运行配置。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::bootstrap(flat::NodeType nodeType) {
  // Destroyed on return, which stops them.
  // 从启动文件的连接参数建立局部客户端，函数退出时按成员逆序释放。
  auto clients = startMgmtdClients(appInfo.clusterId, launcherConfig_->client(), launcherConfig_->mgmtd());
  // 临时网络不可用时无法查询管理端，直接终止引导。
  RETURN_ON_ERROR(clients);
  // 借用局部组合中的管理客户端完成两次同步查询。
  auto &mgmtd = *clients->mgmtdClient;
  // 用临时网络的后台池启动管理端访问，不启动路由刷新或周期续期。
  folly::coro::blockingWait(
      mgmtd.start(&clients->netClient->tpg().bgThreadPool().randomPick(), /*startBackground=*/false));
  // 先查询主机标签，确保首份运行配置渲染时能引用它们。
  RETURN_ON_ERROR(loadUniversalTags(mgmtd));
  // 按应用类型获取并应用配置，返回前局部连接随作用域结束释放。
  return fetchRuntimeConfig(mgmtd, nodeType);
}

// 将管理端按物理主机保存的通用标签装入模板上下文。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::loadUniversalTags(client::MgmtdClientForClient &mgmtd) {
  // 等待标签查询完成，使用与后续会话相同的主机标识。
  auto tags = folly::coro::blockingWait(mgmtd.getUniversalTags(appInfo.hostname));
  // 查询失败与成功返回空标签不同，前者阻止继续引导。
  if (!tags) {
    XLOGF(ERR, "KvCacheLib: get universal tags of {} failed: {}", appInfo.hostname, tags.error());
    // 保留查询错误，不用空标签掩盖失败。
    return makeError(tags.error());
  }
  // 接管标签集合，更新器借用的应用上下文可立即看到它。
  appInfo.tags = std::move(*tags);
  // 标签准备完毕，允许获取运行配置。
  return hf3fs::Void{};
}

// 区分获取失败、没有发布内容和应用失败三种启动结果。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::fetchRuntimeConfig(client::MgmtdClientForClient &mgmtd,
                                                                    flat::NodeType nodeType) {
  // 从版本零按应用类型查询更新，默认请求比该版本新的最新配置。
  auto config = folly::coro::blockingWait(mgmtd.getConfig(nodeType, flat::ConfigVersion(0)));
  // 外层结果失败表示获取操作出错，尚不能判断是否存在已发布内容。
  if (!config) {
    XLOGF(ERR, "KvCacheLib: get {} config failed: {}", toStringView(nodeType), config.error());
    // 直接传播管理端错误，不使用启动文件替代运行配置。
    return makeError(config.error());
  }
  // 有内容就连同版本说明交给更新器，首次成功采用冷配置语义。
  auto applied = *config ? runtimeUpdater_->apply((*config)->content, (*config)->genUpdateDesc())
                         // 空响应须确认已有成功应用记录，只有启动文件中的默认值无法通过检查。
                         : runtimeUpdater_->checkApplied();
  // 无有效版本时记录应用类型和具体失败原因。
  if (!applied) {
    XLOGF(ERR, "KvCacheLib: no valid {} config from mgmtd: {}", toStringView(nodeType), applied.error());
  }
  // 返回更新器的判定，失败时常驻客户端尚未创建。
  return applied;
}

// 为两条启动路径统一等待会话建立并记录最终失败。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::establishSession() {
  // 同步执行带退避的首次续期，复用已设置的会话标识。
  auto sessionResult = establishClientSession(*mgmtdClient);
  // 尝试耗尽后记录最终错误，交由调用方中断启动。
  if (!sessionResult) {
    XLOGF(ERR, "KvCacheLib: establish client session failed: {}", sessionResult.error());
  }
  // 续期结果决定能否继续启动，配置版本确认另由管理客户端处理。
  return sessionResult;
}

// 使用已生效的业务配置连接事务层，并为最后的节点初始化保存参数。
template <typename Config>
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::startKvCache(const Config &config) {
  // 只借用常驻配置内的执行组设置，所属配置对象在客户端之后释放。
  numaExecutorConfig_ = &config.numa_executor();
  // 读取冷配置开关，决定后续是否使用调用方提供的核心列表。
  bindCpuCores_ = config.bind_cpu_cores();
  // 将表配置、存储配置和常驻管理客户端交给缓存层，供选链和发起事务使用。
  kvClient = std::make_unique<hf3fs::kvcache::KvCacheClient>(config.kvcache(), config.storage(), *mgmtdClient);
  // 借用后台执行器启动事务客户端，构建表快照并注册路由及配置回调。
  auto kvStartResult = kvClient->start(&client->tpg().bgThreadPool().randomPick());
  // 启动失败时保留成员供统一清理，不向调用方发布客户端。
  if (!kvStartResult) {
    XLOGF(ERR, "KvCacheLib: KvCacheClient start failed: {}", kvStartResult.error());
  }
  // 交回缓存层的原始结果，工厂在成功后才创建节点组。
  return kvStartResult;
}

// ============================================================================
// KvCacheLibClient::create — config from a local file, polled for hot updates
// ============================================================================

// 本地模式从同一文件启动所有组件，再安排周期热更新。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::initFromFile(const std::string &configPath) {
  // 先准备文件模板依赖的运行环境，失败时还没有启动网络。
  RETURN_ON_ERROR(initAppInfo());
  // 加载器绑定用户路径和长期有效的应用上下文。
  fileReloader_ = std::make_unique<FileConfigReloader>(configPath, appInfo);
  // 首次冷加载失败就退出，避免用不完整配置启动全局组件。
  RETURN_ON_ERROR(fileReloader_->load());
  // 后续步骤共用加载器内部配置，不复制各节。
  const auto &config = fileReloader_->config();

  // 启动日志和设备，监控失败仍可继续。
  RETURN_ON_ERROR(startGlobals(config));
  // 从本地文件的两个连接配置节创建常驻客户端，无需临时引导连接。
  RETURN_ON_ERROR(startClients(config.client(), config.mgmtd()));
  // No config listener is set, so configs that mgmtd returns to the CLIENT session are ignored, and MgmtdClient
  // background tasks can start right away.
  // 使用普通客户端会话，未设置监听器时管理端下发的配置会被丢弃。
  startMgmtd(flat::NodeType::CLIENT);
  // 配置只来自文件，可在首次显式刷新前开启管理端周期任务。
  folly::coro::blockingWait(mgmtdClient->startBackgroundTasks());
  // 等待初始路由刷新，失败时工厂通过析构停止已开启的后台任务。
  RETURN_ON_ERROR(refreshRoutingInfo());
  // 通过首次显式续期检查会话能否建立。
  RETURN_ON_ERROR(establishSession());
  // 表配置和事务客户端启动成功后才允许文件轮询触发更新。
  RETURN_ON_ERROR(startKvCache(config));

  // 借用常驻网络的后台池，停止网络前需先取消此任务。
  backgroundRunner = std::make_unique<BackgroundRunner>(client->tpg().bgThreadPool());
  // 注册一个周期任务，执行一轮后才按配置间隔决定是否继续。
  backgroundRunner->start(
      "ReloadConfig",
      // 回调只借用加载器指针，关闭路径会在其析构前等待任务退出。
      [reloader = fileReloader_.get()]() -> CoTask<void> {
        // 同步完成这一轮原文比较及可能的热更新。
        reloader->reload();
        // 本轮结束后把调度权交还给后台任务管理器。
        co_return;
      },
      // 每轮重新读取检查间隔，间隔为零时不再安排下一轮。
      config.check_config_interval_getter());
  // 初始化路径已完成，无需等待下一次文件变化。
  return hf3fs::Void{};
}

// 从本地完整配置创建真实客户端，保留给调试调用方。
Result<std::shared_ptr<KvCacheLibClient>> KvCacheLibClient::create(const std::string &configPath,
                                                                   const std::optional<NumaConfig> &numaConfig) {
  XLOGF(WARN, "KvCacheLib: create() from a local config file is deprecated and meant for debugging only");
  // 先让共享指针管理实现对象，任一步早退都会触发析构清理。
  auto self = std::make_shared<KvCacheLibImplClient>();
  // 文件加载或组件启动失败时把内部错误码和消息转为公开状态。
  if (auto res = self->initFromFile(configPath); !res) return toLibStatus(res.error());
  // 缺少可选参数时沿用普通处理池，传入空节点表则进入校验。
  if (numaConfig) {
    // 节点初始化失败直接返回状态，先前启动的客户端随局部引用释放。
    if (auto status = self->addNumaExecutors(*numaConfig); !status.isOK()) return status;
  }
  XLOGF(INFO,
        "KvCacheLib: initialized successfully, config {} (real {})",
        self->fileReloader_->path(),
        self->fileReloader_->realPath());
  // 以基类共享指针交付已就绪实例，表可从实现取得同一所有权。
  return std::shared_ptr<KvCacheLibClient>(std::move(self));
}

// ============================================================================
// KvCacheLibClient::createFromMgmtd — local launcher file + runtime config from mgmtd
// ============================================================================

namespace {

// 把公开应用枚举映射为取配置和续期共用的协议节点类型。
flat::NodeType toNodeType(RuntimeConfigType type) {
  // 两类应用分别向管理端报告各自的配置版本。
  switch (type) {
    // 选择键值缓存应用的发布序列。
    case RuntimeConfigType::KVCACHE:
      // 返回对应协议值，避免依赖两种枚举的数值排列。
      return flat::NodeType::KVCACHE;
    // 向量缓存使用独立的配置和会话类型。
    case RuntimeConfigType::VECACHE:
      // 后续查询和注册均传递 VECACHE。
      return flat::NodeType::VECACHE;
  }
  // 此处假定输入只含已声明的枚举值，没有未知类型的回退分支。
  __builtin_unreachable();
}

}  // namespace

// 管理端模式先用临时连接加载配置，再基于生效配置建立正式会话。
hf3fs::Result<hf3fs::Void> KvCacheLibImplClient::initFromMgmtd(const std::string &launcherPath,
                                                               RuntimeConfigType configType) {
  // 准备启动模板变量，物理机名稍后还用于获取标签。
  RETURN_ON_ERROR(initAppInfo());
  // 独立保存只读一次的启动参数，与后续热配置分开。
  launcherConfig_ = std::make_unique<KvCacheLauncherConfig>();
  // 冷加载启动文件，解析失败不会尝试联系管理端。
  RETURN_ON_ERROR(loadConfigFile(launcherPath, appInfo, *launcherConfig_));
  // 日志、设备及监控使用启动配置，运行期下发不替换它们。
  RETURN_ON_ERROR(startGlobals(*launcherConfig_));
  // 固定本次应用类型，确保引导查询和会话续期指向同一配置。
  auto nodeType = toNodeType(configType);
  // 以启动文件的连接配置作为初值，更新器借用稍后会补入标签的上下文。
  runtimeUpdater_ = std::make_unique<RuntimeConfigUpdater>(appInfo, *launcherConfig_);
  // 临时连接完成标签查询和首次冷更新，没有有效发布内容就停止。
  RETURN_ON_ERROR(bootstrap(nodeType));

  // Phase two: the long-lived clients use [client] and [mgmtd] of the runtime config, so later versions update them
  // like the other sections. MgmtdClient background tasks start only at the end, see below.
  // 取更新器长期持有的运行配置，后续热更新作用在同一对象上。
  const auto &config = runtimeUpdater_->config();
  // 用发布配置中的连接参数重新创建常驻组件，临时连接已退出。
  RETURN_ON_ERROR(startClients(config.client(), config.mgmtd()));
  // 创建指定类型的会话载荷并启动请求队列，周期任务仍关闭。
  startMgmtd(nodeType);
  // 等待常驻连接刷新路由，临时连接没有提供此状态。
  RETURN_ON_ERROR(refreshRoutingInfo());
  // 在首次续期前安装监听器，管理客户端串行调用它，更新器在管理客户端之后销毁。
  mgmtdClient->setConfigListener([updater = runtimeUpdater_.get()](const String &content, const String &desc) {
    // 应用失败只阻止确认配置版本，若再次收到同一份失败原文，更新器直接返回缓存的错误。
    return updater->apply(content, desc);
  });
  // The first renewal reports config version 0, so mgmtd returns its latest config: the fetched one is acknowledged
  // without being applied again, and a newer one is applied hot.
  // 常驻会话从版本零续期，若新配置被拒绝但续期成功，仍按引导阶段已接受的配置启动。
  RETURN_ON_ERROR(establishSession());

  // 在后台续期开始前用当前配置建立事务层并装好配置回调。
  RETURN_ON_ERROR(startKvCache(config));
  // Background renewals start only now. Until here the config listener ran only within establishSession(),
  // which this thread waited for, so the updater was read without synchronization.
  // 等待周期任务启动，此后更新器的写入由管理客户端串行驱动。
  folly::coro::blockingWait(mgmtdClient->startBackgroundTasks());
  // 常驻会话和缓存层已可用，工厂接下来可选配节点组。
  return hf3fs::Void{};
}

// 同步创建由管理端维护配置的客户端，只在所有必需步骤完成后交付。
Result<std::shared_ptr<KvCacheLibClient>> KvCacheLibClient::createFromMgmtd(
    const std::string &launcherPath,
    RuntimeConfigType configType,
    const std::optional<NumaConfig> &numaConfig) {
  // 共享指针托管初始化中的实现对象，早退时析构负责逐项回收。
  auto self = std::make_shared<KvCacheLibImplClient>();
  // 将引导、会话或缓存层启动错误转换成公开失败结果。
  if (auto res = self->initFromMgmtd(launcherPath, configType); !res) return toLibStatus(res.error());
  // 未提供节点配置时保留通用调度，避免依赖系统 NUMA 能力。
  if (numaConfig) {
    // 节点组最后创建，若中途失败，已创建的组也由关闭流程回收。
    if (auto status = self->addNumaExecutors(*numaConfig); !status.isOK()) return status;
  }
  XLOGF(INFO, "KvCacheLib: initialized successfully from mgmtd, launcher config {}", launcherPath);
  // 将共享所有权转给公共接口，后续表句柄可独立持有它。
  return std::shared_ptr<KvCacheLibClient>(std::move(self));
}

// ============================================================================
// NUMA-aware factories — create per-NUMA executor groups
// ============================================================================

// 按物理节点顺序建立执行组，同时维护只含活动节点的轮询列表。
Status KvCacheLibImplClient::addNumaExecutors(const NumaConfig &numaConfig) {
  // 外层数组长度决定可表示的物理槽位数，包括空列表。
  int numaCount = static_cast<int>(numaConfig.numa_cpu_cores.size());
  // 显式启用 NUMA 却没有任何槽位时无法建立调度映射。
  if (numaCount == 0) {
    XLOGF(ERR, "KvCacheLib: NumaConfig has 0 NUMA nodes");
    // 返回参数错误，关闭节点调度应当省略整个可选配置。
    return makeInvalidArgStatus("NumaConfig has 0 NUMA nodes");
  }

  // 系统不支持 NUMA 时无法按节点设置执行线程的亲和性。
  if (numa_available() < 0) {
    XLOGF(ERR, "KvCacheLib: NUMA is not available on this system");
    // 拒绝这次显式请求，避免调用方误以为节点隔离已生效。
    return makeInvalidArgStatus("NUMA is not available on this system");
  }

  // 检查是否至少有一个节点指定核心，用于解释其他空槽的含义。
  bool hasAnyExplicitCores = std::any_of(numaConfig.numa_cpu_cores.begin(),
                                         numaConfig.numa_cpu_cores.end(),
                                         // 任一非空核心列表即可使这项判断成立。
                                         [](const auto &cores) { return !cores.empty(); });
  // 仅当启用绑核且存在显式列表时，空列表才代表停用节点。
  bool skipEmptyNodes = bindCpuCores_ && hasAnyExplicitCores;
  // 已启用绑核却完全没列核心时，所有槽位都退回按节点调度。
  if (bindCpuCores_ && !hasAnyExplicitCores) {
    XLOGF(WARN,
          "KvCacheLib: bind_cpu_cores is enabled but all {} NUMA nodes have empty cpuCores; falling back to "
          "numa_run_on_node",
          numaCount);
  }

  // 使用缓存客户端启动时留下的配置引用，两条工厂路径均先完成该步骤。
  const auto &numaExecConfig = *numaExecutorConfig_;
  // 取得配置的每组线程数供启动摘要记录。
  auto threadsPerNode = numaExecConfig.threadCount();
  // 预留完整物理编号空间，随后逐槽追加执行组或空指针。
  numaExecutors_.reserve(numaCount);
  // 活动列表最多与物理槽位一样长，实际只加入已建组的节点。
  activeNumaNodes_.reserve(numaCount);
  // 按物理编号递增遍历，确保执行组下标与用户句柄的节点号一致。
  for (int i = 0; i < numaCount; ++i) {
    // 借用本节点的核心列表，仅用于本轮构造线程亲和性掩码。
    const auto &cpuCores = numaConfig.numa_cpu_cores[i];
    // 在部分节点显式绑核的模式下为未指定核心的节点留空。
    if (skipEmptyNodes && cpuCores.empty()) {
      // 插入占位指针以免后续节点的物理编号前移。
      numaExecutors_.push_back(nullptr);
      // 跳过线程创建和活动列表登记，轮询不会选到此槽。
      continue;
    }

    // 掩码由线程初始化回调共享持有，空指针表示直接采用按节点调度。
    std::shared_ptr<bitmask> cpuMask;
    // 只有开关和本节点核心列表同时有效才构造精确的 CPU 掩码。
    if (bindCpuCores_ && !cpuCores.empty()) {
      // 用配套释放函数托管掩码，参数检查早退或工厂销毁时均能回收。
      cpuMask = std::shared_ptr<bitmask>(numa_allocate_cpumask(), numa_bitmask_free);
      // 每个节点最多报告一次核心归属不一致，后续核心仍会检查范围。
      bool warnedCrossNuma = false;
      // 遍历指定的逻辑 CPU 编号，逐个加入本组共同使用的掩码。
      for (int cpu : cpuCores) {
        // 先排除负值和超出掩码位数的编号，避免向无效位置写位。
        if (cpu < 0 || static_cast<unsigned long>(cpu) >= cpuMask->size) {
          // 错误说明包含核心号、目标节点和掩码上界，便于修正输入。
          auto msg = fmt::format("Invalid CPU core {} for NUMA node {} (mask size: {})", cpu, i, cpuMask->size);
          XLOGF(ERR, "KvCacheLib: {}", msg);
          // 中止整次创建，已插入的执行组由客户端析构时等待退出。
          return makeInvalidArgStatus(std::move(msg));
        }
        // 合法编号写入掩码，即便随后发现归属不一致也保留选择。
        numa_bitmask_setbit(cpuMask.get(), static_cast<unsigned int>(cpu));
        // 查询该核心实际所属的物理节点，与调用方提供的槽位核对。
        int cpuNode = numa_node_of_cpu(cpu);
        // 第一次发现归属不同就告警，仍按用户指定的掩码尝试绑核。
        if (!warnedCrossNuma && cpuNode != i) {
          // 只抑制本节点后续同类告警，不影响继续填充掩码。
          warnedCrossNuma = true;
          XLOGF(WARN,
                "KvCacheLib: CPU core {} in NumaConfig for NUMA node {} has numa_node_of_cpu={}",
                cpu,
                i,
                cpuNode);
        }
      }
    }
    // 给线程名称附上节点编号，方便辨认各执行组。
    auto baseFactory = std::make_shared<folly::NamedThreadFactory>(fmt::format("KvNuma{}", i));
    // 把节点号和掩码移入线程启动回调，设置作用于每条新线程。
    auto initFactory =
        std::make_shared<folly::InitThreadFactory>(std::move(baseFactory), [i, cpuMask = std::move(cpuMask)]() {
          // 无掩码时直接按节点调度，有掩码时先尝试为当前线程精确绑核。
          if (cpuMask == nullptr || numa_sched_setaffinity(/*pid=*/0, cpuMask.get()) != 0) {
            // 仅显式绑核调用失败才报告系统错误，未指定核心属于正常回退。
            if (cpuMask != nullptr) {
              XLOGF(WARN,
                    "KvCacheLib: failed to bind CPUs for NUMA node {}: {}, falling back to numa_run_on_node",
                    i,
                    strerror(errno));
            }
            // 退回节点级 CPU 亲和性，失败只警告，仍继续设置内存策略。
            if (numa_run_on_node(i) != 0) {
              XLOGF(WARN, "KvCacheLib: failed to set CPU affinity to NUMA node {}: {}", i, strerror(errno));
            }
          }
          // 为当前工作线程单独分配内存节点掩码，独立于 CPU 亲和性。
          struct bitmask *nodemask = numa_allocate_nodemask();
          // 只选择本组的物理节点作为内存分配目标。
          numa_bitmask_setbit(nodemask, i);
          // 请求将线程后续内存分配绑定到该节点，不迁移调用者已注册的缓冲区。
          numa_set_membind(nodemask);
          // 策略设置调用结束后释放临时节点掩码。
          numa_free_nodemask(nodemask);
        });
    // 将带线程初始化回调的执行组放入当前物理槽位。
    numaExecutors_.push_back(
        std::make_unique<CPUExecutorGroup>(fmt::format("KvNuma{}_", i), numaExecConfig, std::move(initFactory)));
    // 组创建完成后才把物理编号加入可轮询列表。
    activeNumaNodes_.push_back(i);
  }
  // 所有槽位构造完成后记录总数，包含被跳过的停用槽。
  numaNodeCount_ = numaCount;

  XLOGF(INFO,
        "KvCacheLib: created {}/{} active NUMA executor groups, {} threads each (bind_cpu_cores={} + membind)",
        activeNumaNodes_.size(),
        numaCount,
        threadsPerNode,
        bindCpuCores_);
  // 返回执行组创建成功，线程亲和性设置的警告不转成工厂错误。
  return Status::ok();
}

// ============================================================================
// Tables
// ============================================================================

// 开表只检查当前配置是否可见，后续操作仍需重新解析表名。
Result<std::shared_ptr<KvCacheLibTable>> KvCacheLibImplClient::open_table(const std::string &name) {
  // 关闭后优先返回未初始化错误，避免访问已释放的缓存客户端。
  if (stopped_.load()) return shutDownStatus();
  // 缺少有效快照返回 kNotInitialized，快照中查不到该表则返回 kInvalidArg。
  if (auto tableConfig = kvClient->getTableConfig(name); !tableConfig) {
    XLOGF(ERR, "KvCacheLib: cannot open table '{}': {}", name, tableConfig.error());
    // 保留具体错误码，不创建指向无效表的句柄。
    return toLibStatus(tableConfig.error());
  }
  // 让新表共享客户端并复制名称，临时查到的配置不会随表句柄固定。
  return std::shared_ptr<KvCacheLibTable>(std::make_shared<KvCacheLibImplTable>(shared_from_this(), name));
}

// ============================================================================
// check
// ============================================================================

// 将按键查询转换成仅取元数据的批量读，阻塞到每项结果可供检查。
std::vector<Result<ReadResponse>> KvCacheLibImplClient::check(const std::string &table,
                                                              const BlobKey *keys,
                                                              size_t count,
                                                              uint64_t timeout_us) {
  // 已关闭时为所有键返回相同失败，不再访问键数组或执行器。
  if (stopped_.load()) return std::vector<Result<ReadResponse>>(count, shutDownStatus());

  // 准备由本次调用持有的内部请求，协程执行期间保持数组有效。
  std::vector<hf3fs::kvcache::KvBlobReadReq> kvReqs;
  // 按输入键数预留空间，避免逐项转换时反复迁移已构造请求。
  kvReqs.reserve(count);
  // 依次转换所有键，保留重复项及原始下标。
  for (size_t i = 0; i < count; ++i) {
    // 只填键，元数据查询无需用户数据缓冲区。
    kvReqs.push_back(toCheckReq(keys[i]));
  }

  // 查询不受用户内存节点约束，可在活动组间轮询。
  auto &exec = pickExec();
  // 仅查元数据时按表配置选择快速查询或事务路径，默认请求更新辅助访问时间戳。
  auto results = kvClient->read(table, {kvReqs.data(), kvReqs.size()}, /*metaOnly=*/true, toTimeoutUs(timeout_us))
                     // 将查询协程绑定到选定的执行器。
                     .scheduleOn(&exec)
                     // 启动异步任务，此时尚未取得逐键结果。
                     .start()
                     // 等待整批查询完成再访问返回向量，局部请求数组在等待期间仍存活。
                     .get();

  // 公开结果将内部可选命中值展开成响应或错误。
  std::vector<Result<ReadResponse>> out;
  // 依据实际返回项数为公开结果预留位置。
  out.reserve(results.size());
  // 逐一处理内部错误、成功但未命中以及有元数据三种结果。
  for (auto &r : results) {
    // 先检查外层执行状态，失败时不可解引用内部可选值。
    if (!r) {
      // 复制错误码和消息，保留查询失败与对象缺失的区别。
      out.push_back(toLibStatus(r.error()));
    // 快速检查和事务检查都会把回滚期间隐藏的显式 EC 组报告为未命中。
    } else if (!r->has_value()) {
      // 将空命中转换成调用方能按状态码识别的 kChunkNotFound。
      out.push_back(
          Status{.code_ = static_cast<int32_t>(StorageClientCode::kChunkNotFound), .message = "blob not found"});
    // 命中后才可取出内部响应。
    } else {
      // 从元数据提取逻辑长度并移走属性，即使本次没有读取数据也可获知大小。
      out.push_back(toLibType(std::move(**r)));
    }
  }
  // 返回与键数组位置对应的结果，单项失败不会截断后续响应。
  return out;
}

// ============================================================================
// read
// ============================================================================

// 将整批读选项和注册区转换为内部读请求，同步交回每项元数据或错误。
std::vector<Result<ReadResponse>> KvCacheLibImplClient::read(const std::string &table,
                                                             ReadRequest *reqs,
                                                             size_t count,
                                                             const ReadOptions &options) {
  // 关闭标志仅用于拒绝后来的请求，调用方仍须避免关闭与在途读并发。
  if (stopped_.load()) {
    // 用未初始化状态填满结果，调用方可继续按请求下标检查。
    return std::vector<Result<ReadResponse>>(count, shutDownStatus());
  }

  // 默认允许访问更新，底层参数采用是否跳过的反向语义。
  bool skipUpdateAccessTs = false;
  // 将公开读模式转换为整批共用的访问标志。
  switch (options.mode) {
    // 正常读参与在线访问统计。
    case ReadMode::NORMAL:
      // 允许底层为元数据读取附加主访问时间更新标志。
      skipUpdateAccessTs = false;
      break;
    // 离线读需要数据但不希望改变访问记录。
    case ReadMode::WITHOUT_TOUCH:
      // 让底层省去元数据的访问更新标志。
      skipUpdateAccessTs = true;
      break;
  }

  // 单独保存整批校验错误，以区分返回负节点号的两类情形。
  std::vector<Result<ReadResponse>> errOut;
  // 先校验整批目标节点，防止同一次调度跨越多个缓冲区所属节点。
  int batchNuma = validateNumaBatch<Result<ReadResponse>>(
      "read",
      count,
      numaExecutors_,
      // No buffer (zero-length blob) → nullopt, exempt from NUMA validation. A real buffer's
      // numa_node (including -1) is still validated.
      // 校验器按请求下标取节点，回调仅在当前同步扫描期间借用数组。
      [&](size_t i) -> std::optional<int> {
        // 空句柄不限制节点，有句柄时连未指定的负编号也必须交给校验器。
        return reqs[i].buf ? std::optional<int>(reqs[i].buf->numa_node) : std::nullopt;
      },
      &errOut);
  // 只有错误向量非空才拒绝批次，无缓冲区也可能返回负节点号。
  if (!errOut.empty()) {
    // 直接返回整批参数错误，不提交任何数据读取。
    return errOut;
  }

  // 为底层协程准备连续请求数组，持有键和注册区引用。
  std::vector<hf3fs::kvcache::KvBlobReadReq> kvReqs;
  // 先按请求数分配容量，构造完成后再借出连续区间。
  kvReqs.reserve(count);
  // 按原顺序转换每项，使下游结果可对应到调用方的目标缓冲区。
  for (size_t i = 0; i < count; ++i) {
    // 复制键和注册区视图，真实读取长度由元数据决定，不转发请求的 dataLength。
    kvReqs.push_back(toInnerType(reqs[i]));
  }

  // 有有效节点时固定在该组执行，否则轮询活动组或使用通用池。
  auto &exec = (batchNuma >= 0) ? pickExecForNuma(batchNuma) : pickExec();
  // 由缓存层重新解析表配置并按键发起读取，调用线程在末尾等待结果。
  auto results = kvClient
                     ->read(table,
                            // 传入局部数组的连续视图，等待结束前不再修改数组。
                            {kvReqs.data(), kvReqs.size()},
                            // 关闭仅元数据模式，非空对象还要读取并校验数据。
                            /*metaOnly=*/false,
                            // 将批次微秒预算转换为可选时限，零值沿用底层策略。
                            toTimeoutUs(options.timeout_us),
                            // 传递跳过更新标志，避免将 WITHOUT_TOUCH 反向解释。
                            skipUpdateAccessTs)
                     // 把数据读取调度到刚选定的执行器。
                     .scheduleOn(&exec)
                     // 启动协程后仍须等到底层给出每项终态。
                     .start()
                     // 等整批返回后逐项检查，元数据判定未命中前可能已经探读了数据块前缀。
                     .get();

  // 数据留在请求缓冲区，另建向量交付元数据、长度和错误。
  std::vector<Result<ReadResponse>> out;
  // 为每个内部结果保留一个输出位置。
  out.reserve(results.size());
  // 逐项拆开执行结果和可选命中值，允许同批返回不同状态。
  for (auto &r : results) {
    // 外层失败可能来自路由、缓冲区校验或实际读取。
    if (!r) {
      // 保留底层错误，不把读取失败误报为未命中。
      out.push_back(toLibStatus(r.error()));
    // 成功返回空值表示对象不可见，和命中零长度对象含义不同。
    } else if (!r->has_value()) {
      // 统一报告未命中，调用方无需再解一层可选值。
      out.push_back(
          Status{.code_ = static_cast<int32_t>(StorageClientCode::kChunkNotFound), .message = "blob not found"});
    // 有响应时即使数据长度为零也属于命中。
    } else {
      // 移交属性与父键并提取元数据长度，避免再次复制数据区。
      out.push_back(toLibType(std::move(**r)));
    }
  }
  // 返回逐项读结果，调用方可按同一下标取用成功项的数据。
  return out;
}

// ============================================================================
// write
// ============================================================================

// 以同一执行器提交整批写入，将底层写响应压缩为逐项状态。
std::vector<Status> KvCacheLibImplClient::write(const std::string &table,
                                                WriteRequest *reqs,
                                                size_t count,
                                                uint64_t timeout_us) {
  // 已关闭时整批写入直接失败，不再接触源缓冲区。
  if (stopped_.load()) return std::vector<Status>(count, shutDownStatus());

  // 用独立状态数组表示提交前的节点错误。
  std::vector<Status> errOut;
  // 按批次检查源区域亲和性，冲突时不会先写入已扫描的前几项。
  int batchNuma = validateNumaBatch<Status>(
      "write",
      count,
      numaExecutors_,
      // No buffer (zero-length blob) → nullopt, exempt from NUMA validation. A real buffer's
      // numa_node (including -1) is still validated.
      // 扫描期间借用写请求数组，逐项提取源区域所在节点。
      [&](size_t i) -> std::optional<int> {
        // 无句柄仅免除节点检查，非零长度却没有数据仍会在底层校验失败。
        return reqs[i].buf ? std::optional<int>(reqs[i].buf->numa_node) : std::nullopt;
      },
      &errOut);
  // 判断错误向量而非节点号，允许没有任何源区域的元数据写入。
  if (!errOut.empty()) {
    // 节点不合法时整批返回，尚未构造事务。
    return errOut;
  }

  // Convert WriteRequest → KvBlobUpdate.
  // 内部更新对象持有键、属性副本及源区域视图，供事务重试使用。
  std::vector<hf3fs::kvcache::KvBlobUpdate> kvUpdates;
  // 按写入项数预留空间，保持一次批次转换的分配规模可预期。
  kvUpdates.reserve(count);
  // 按原请求顺序生成更新，后续写状态沿用相同下标。
  for (size_t i = 0; i < count; ++i) {
    // 转换可选父键并复制属性，保留原请求供调用方再次使用。
    kvUpdates.push_back(toInnerType(reqs[i]));
  }

  // 优先选择源区域所在节点，无节点约束时复用通用选择逻辑。
  auto &exec = (batchNuma >= 0) ? pickExecForNuma(batchNuma) : pickExec();
  // 底层按下标分配 ETag，同一次调用内的事务重试复用它，调用方重新提交会生成新 ETag。
  auto innerResults = kvClient->write(table, {kvUpdates.data(), kvUpdates.size()}, toTimeoutUs(timeout_us))
                          // 写协程在选定执行器上运行，局部更新数组由调用线程持有。
                          .scheduleOn(&exec)
                          // 启动任务只表示开始执行，尚不能释放源区。
                          .start()
                          // 等待底层完成整批事务及其重试，再读取每项最终结果。
                          .get();

  // 公开写接口只返回状态，不交付新旧元数据。
  std::vector<Status> out;
  // 按返回的更新项数预留状态槽位。
  out.reserve(innerResults.size());
  // 按下标转换各事务的最终结果，保留同批中已经成功的写入。
  for (auto &r : innerResults) {
    // EC 编码失败前可能已登记在途写并撤下旧元数据，错误状态不保证旧版本仍可读。
    if (r.hasError()) {
      // 将内部错误码和文本复制到当前位置。
      out.push_back(toLibStatus(r.error()));
    // 成功响应中的元数据不再向外传递。
    } else {
      // 用零码状态标记该项写入成功。
      out.push_back(Status::ok());
    }
  }
  // 交回整个状态序列，由调用方决定哪些项需要再次提交。
  return out;
}

// ============================================================================
// remove
// ============================================================================

// 按键强删，分别报告操作失败、未删到可见版本和已删除三种结果。
std::vector<Status> KvCacheLibImplClient::remove(const std::string &table,
                                                 const BlobKey *keys,
                                                 size_t count,
                                                 uint64_t timeout_us) {
  // 关闭后的删除直接返回未初始化状态，不把它当作对象缺失。
  if (stopped_.load()) return std::vector<Status>(count, shutDownStatus());

  // Convert BlobKey → KvBlobKey.
  // 准备内部键数组，保存事务选链所需的树根和深度。
  std::vector<hf3fs::kvcache::KvBlobKey> kvKeys;
  // 预留与输入相同的元素容量，转换期间不借出数组地址。
  kvKeys.reserve(count);
  // 逐键保留原始顺序，不在接口层合并相同键。
  for (size_t i = 0; i < count; ++i) {
    // 按字节复制键和树根，未附带条件删除所需的对象版本。
    kvKeys.push_back(toInnerType(keys[i]));
  }

  // 删除没有用户数据缓冲区，可跨活动节点轮询。
  auto &exec = pickExec();
  // 删除协程借用内部键数组，调用线程需保持数组有效直到整批返回。
  auto innerResults =
      // 将微秒预算传给强制删除重载，在选定执行器上启动并同步取回结果。
      kvClient->remove(table, {kvKeys.data(), kvKeys.size()}, toTimeoutUs(timeout_us)).scheduleOn(&exec).start().get();

  // 公开接口只保留删除状态，不暴露内部回收信息。
  std::vector<Status> out;
  // 按底层返回项数准备输出空间。
  out.reserve(innerResults.size());
  // 按键检查删除结果，先排除事务失败再判断是否删到对象。
  for (auto &r : innerResults) {
    // 删除失败时没有可供判断的旧元数据。
    if (r.hasError()) {
      // 即使是强删，访问时间超过保护上限也会返回 kChunkAccessTimestampMismatch。
      out.push_back(toLibStatus(r.error()));
      // 跳过旧元数据检查，继续下一项。
      continue;
    }
    // removedMeta is std::nullopt when the blob didn't exist (force remove is idempotent).
    // Report kChunkNotFound so callers can distinguish "removed" from "was already absent".
    // 即使初读时对象存在，并发删除抢先移除元数据也会让本次强删返回空的 removedMeta。
    if (!r->removedMeta.has_value()) {
      // 未删到可见版本统一报 kChunkNotFound，此前仍可能已协助清理残留的 GcChunk。
      out.push_back(
          Status{.code_ = static_cast<int32_t>(StorageClientCode::kChunkNotFound), .message = "blob not found"});
      // 该项已有未命中状态，不能再追加成功项。
      continue;
    }
    // 返回旧元数据表示逻辑删除成功，尽力清理 EC 分片失败也不会改写此状态。
    out.push_back(Status::ok());
  }
  return out;
}

// ============================================================================
// shutdown
// ============================================================================

// 显式关闭和析构共用清理路径，按实际已启动的组件逐层退出。
void KvCacheLibImplClient::shutdown() {
  // Shutdown order matters — tear down in reverse order of initialization:
  //
  // 1. BackgroundRunner: stop periodic config reload first so it doesn't call
  //    into kvClient or mgmtdClient while they are being torn down.
  //
  // 2. MgmtdClient: stop background renewals and drain in-flight config and
  //    routing callbacks before destroying their consumers. The object is kept
  //    until kvClient has removed its routing listener.
  //
  // 3. KvCacheClient: kvClient->stop() removes the routingInfo listener from
  //    mgmtdClient, then stops the internal txnClient.
  //
  // 4. net::Client / IBManager / Monitor: infrastructure layers, torn down last.
  //
  // Like before tables existed, the caller must not shut down while IO is in flight; IO started later fails.
  // 置位只表示开始关闭，重复调用不会等待首次清理结束，也不会等已通过入口检查的请求。
  if (stopped_.exchange(true)) return;

  // 只有本地模式启动了文件轮询，初始化中途失败时该成员也可能为空。
  if (backgroundRunner) {
    // 请求取消并等待任务计数归零，确保不再借用加载器或触发配置回调。
    folly::coro::blockingWait(backgroundRunner->stopAll());
    // 释放任务管理器，此时承载它的后台线程池仍然存活。
    backgroundRunner.reset();
  }
  // 遍历实际建成的执行组，即便节点初始化中途失败也能逐一收尾。
  for (auto &exec : numaExecutors_) {
    // 显式绑核留下的停用槽没有工作线程。
    if (exec != nullptr) {
      // 等待该组执行器退出，避免销毁仍在使用的线程资源。
      exec->join();
    }
  }
  // 释放已等待完毕的执行组及其线程工厂。
  numaExecutors_.clear();
  // 清除指向旧槽位的轮询编号。
  activeNumaNodes_.clear();
  // 将物理槽位计数恢复到未建组状态。
  numaNodeCount_ = 0;
  // 常驻管理客户端可能尚未构造，按成员是否存在决定是否停止。
  if (mgmtdClient) {
    // 等待管理客户端队列与周期任务退出，暂留对象供缓存层注销路由监听器。
    folly::coro::blockingWait(mgmtdClient->stop());
  }
  // 缓存层可能只完成了部分启动，也需交给自身停止逻辑判断。
  if (kvClient) {
    // 解除配置回调并清空表快照，有事务客户端时再移除路由监听并停止事务层。
    kvClient->stop();
    // 在管理客户端仍有效时销毁借用它的缓存客户端。
    kvClient.reset();
  }
  // 路由消费者退出后释放管理客户端，底层网络此时仍可用。
  mgmtdClient.reset();
  // 网络启动成功并由当前实例接管后才需要等待其退出。
  if (client) {
    // 停止网络服务并等待线程结束，避免继续使用后续要释放的设备。
    client->stopAndJoin();
    // 销毁常驻网络实例，所属配置对象仍由客户端持有。
    client.reset();
  }
  // 只对成功启动过的 IB 管理器执行停止操作。
  if (ibStarted) {
    // 在网络线程退出后停止进程级设备管理。
    net::IBManager::stop();
    // 清除设备启动记录，反映当前资源状态。
    ibStarted = false;
  }
  // 可选监控若启动失败，此处无需调用停止接口。
  if (monitorStarted) {
    // 最后停止监控，让前面各组件清理时仍可使用它。
    monitor::Monitor::stop();
    // 清除监控启动记录，结束本次资源回收。
    monitorStarted = false;
  }
}

// 将内部状态码名称复制为公开字符串，不依赖某次请求的诊断消息。
std::string describeErrorCode(int32_t code) { return std::string(StatusCode::toString(code)); }

// 供宿主在使用客户端前初始化 Folly，保留进程原有的参数与信号管理方式。
void init() {
  // Signal handlers are process-wide and belong to the host; like BlobKV and the fuse KV API, do
  // not install folly's fatal signal handlers.
  // 禁用 GFlags 处理和致命信号接管，避免库初始化改变宿主对这些资源的控制。
  folly::init(nullptr, nullptr, folly::InitOptions().removeFlags(false).useGFlags(false).fatalSignals(0));
}

}  // namespace hf3fs::kvcache::lib
