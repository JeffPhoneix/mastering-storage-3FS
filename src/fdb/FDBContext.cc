#include "FDBContext.h"

#include <boost/core/ignore_unused.hpp>
#include <fmt/core.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <mutex>
#include <utility>

#include "common/utils/String.h"
#include "foundationdb/fdb_c_options.g.h"

DECLARE_bool(in_unittest_env);

namespace hf3fs::kv::fdb {

// 守卫状态或配置前提不成立时直接终止初始化，调用者不会得到可重试状态。
#define CHECK_FDB_COND(condition, ...) XLOGF_IF(FATAL, !(condition), "FoundationDB error. " __VA_ARGS__)

// 将非零原生错误翻译成可读消息并触发致命日志。
#define CHECK_FDB_ERR(err, msg, ...) \
  XLOGF_IF(FATAL, (err) != 0, "FoundationDB error: {}. " msg, DB::errorMsg(err), #__VA_ARGS__)

// 先把带副作用的 FDB 调用结果保存下来，检查和报错都使用同一个错误码。
#define CHECK_FDB_OP(cmd, ...)        \
  do {                                \
    auto err = (cmd);                 \
    CHECK_FDB_ERR(err, #__VA_ARGS__); \
  } while (false)

// Guarded 只表示允许创建上下文，网络可能尚未启动，Stopped 则永久禁止再建上下文。
enum class NetworkState { Unguarded, Guarded, Stopped };

// 所有上下文只在首次初始化时选择一次客户端 API 版本。
static std::once_flag gSelectVersionOnce;
// 与版本选择分开记住网络是否已启动，让首次配置先于网络启动。
static std::once_flag gStartNetworkOnce;
// 创建、析构和停网共用此锁，避免停网检查漏掉正在初始化的上下文。
static std::mutex gNetworkMutex;  // Protects everything below.
// 初始状态不允许创建上下文，主函数构造守卫后才开放。
static NetworkState gNetworkState = NetworkState::Unguarded;
// 只统计存活的上下文对象，不随共享引用或数据库句柄数量变化。
static int64_t gNumContexts = 0;
// 线程对象跨上下文存活，由守卫在停网请求之后等待退出。
static std::thread gNetworkThread;

// 在设置任何网络选项之前固定本进程使用的 FDB 接口版本。
static void selectAPIVersion() {
  XLOGF(CRITICAL, "Using API version: {}", FDB_API_VERSION);
  // 使用包含 C 头文件时声明的版本，客户端不支持时无法继续建库。
  CHECK_FDB_OP(DB::selectAPIVersion(FDB_API_VERSION), "Failed to set API Version = {}.", FDB_API_VERSION);
}

// 完成原生网络准备后，再让专用线程进入事件循环。
static void setupNetwork() {
  // 准备失败时还没有创建线程，致命检查阻止继续启动。
  CHECK_FDB_OP(DB::setupNetwork(), "Failed to setup network thread.");
  XLOGF(CRITICAL, "Starting fdb network thread");
  // 保留可等待的线程对象，构造上下文的线程无需阻塞在事件循环中。
  gNetworkThread = std::thread([] {
    // 给进程内的本地网络线程命名，便于和外部客户端线程区分。
    pthread_setname_np(pthread_self(), "fdb_net");
    // 此线程持续驱动异步请求，循环返回时线程结束，返回码未向创建方传递。
    DB::runNetwork();
  });
}

// 主函数先登记守卫，未使用 FDB 的进程无需为此启动线程。
FDBNetworkGuard::FDBNetworkGuard() {
  // 与创建上下文和停网串行化，检查和登记之间不能插入另一个守卫。
  std::lock_guard lock(gNetworkMutex);
  // 已有守卫或已经停网都不允许再次登记。
  CHECK_FDB_COND(gNetworkState == NetworkState::Unguarded, "A process declares only one FDBNetworkGuard.");
  // 后续上下文取得同一把锁后才会看到允许初始化的状态。
  gNetworkState = NetworkState::Guarded;
}

// 永久关闭上下文创建入口，并在已启动时回收网络线程。
void FDBNetworkGuard::stop() {
  // 持锁直到线程退出，其他创建或停网调用只能在收尾完成后检查状态。
  std::lock_guard lock(gNetworkMutex);
  // 先写入终态，若此前已经关闭则直接返回并释放锁。
  if (std::exchange(gNetworkState, NetworkState::Stopped) == NetworkState::Stopped) return;
  // 仍有上下文就报致命错误，计数归零也无法判断是否还有事务单独持有 DB。
  CHECK_FDB_COND(gNumContexts == 0, "Cannot stop the network with {} live FDBContext", gNumContexts);
  // 从未创建上下文时没有可等待的线程，跳过原生停网。
  if (gNetworkThread.joinable()) {
    XLOGF(INFO, "Stopping fdb network thread");
    // 先通知事件循环退出，调用失败时触发致命检查。
    CHECK_FDB_OP(DB::stopNetwork(), "Failed to stop network thread.");
    // 等到运行网络循环的线程真正返回，才允许继续销毁进程资源。
    gNetworkThread.join();
  }
}

// 统一通过共享指针交付已完成网络登记的上下文。
std::shared_ptr<FDBContext> FDBContext::create(const FDBConfig &config) {
  // 在类内调用私有构造，最后一个引用释放时才会扣减实例数。
  auto context = std::shared_ptr<FDBContext>(new FDBContext(config));
  return context;
}

// 用配置副本初始化共享网络，并在成功后登记一个存活实例。
FDBContext::FDBContext(const FDBConfig &config)
    // 保留建库参数，避免后续按需建库依赖调用者的配置寿命。
    : config_(config) {
  // 从检查守卫到计数递增全程持锁，停网无法在初始化中途越过检查。
  std::lock_guard lock(gNetworkMutex);
  // 守卫尚未构造或已停止时都不能再访问进程网络。
  CHECK_FDB_COND(gNetworkState == NetworkState::Guarded,
                 "FDBContext needs a live FDBNetworkGuard, declare one first in main.");
  // 版本只选一次，后建的上下文仍会尝试设置进程级选项，客户端拒绝时同样触发致命检查。
  std::call_once(gSelectVersionOnce, selectAPIVersion);

  // 多客户端模式需要指定外部库来源并设置每版本线程数。
  if (config_.enableMultipleClient()) {
    XLOGF(INFO, "FoundationDB: enable externalClientDir");
    // 目录作为没有显式库文件时的备选来源。
    const String &externalDir = config_.externalClientDir();
    // 单个库文件路径优先于目录。
    const String &externalPath = config_.externalClientPath();
    // 两种来源都为空时无法配置外部客户端，立即报致命错误。
    CHECK_FDB_COND((!externalDir.empty() || !externalPath.empty()),
                   "'externalClientDir' or 'externalClientPath' should not be empty when 'enableMultipleClient'.");

    // CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_DISABLE_LOCAL_CLIENT), "Failed to disable local client.");
    // 文件路径非空时只注册该库，避免同时扫描目录。
    if (!externalPath.empty()) {
      // 将选中的库文件路径交给进程级网络配置。
      CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_EXTERNAL_CLIENT_LIBRARY, externalPath),
                   "Failed to set FDB_NET_OPTION_EXTERNAL_CLIENT_LIBRARY = {}.",
                   externalPath);
    } else {
      // 文件路径为空时使用前面已确认非空的目录。
      CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_EXTERNAL_CLIENT_DIRECTORY, externalDir),
                   "Failed to set FDB_NET_OPTION_EXTERNAL_CLIENT_DIRECTORY = {}.",
                   externalDir);
    }

    // 线程数也决定混合引擎稍后连续打开多少个业务库。
    auto threadCnt = config_.multipleClientThreadNum();
    // 按整数原始字节传参，视图只在局部变量存活时使用。
    auto threadCntOption = std::string_view{reinterpret_cast<const char *>(&threadCnt), sizeof(threadCnt)};
    // 为每个客户端版本配置线程数量，失败时不继续启动。
    CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_CLIENT_THREADS_PER_VERSION, threadCntOption),
                 "Failed to set FDB_NET_OPTION_CLIENT_THREADS_PER_VERSION = {}.",
                 threadCnt);

    // 允许回调在外部客户端线程执行，等待方不能假定回调运行在业务线程。
    CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_CALLBACKS_ON_EXTERNAL_THREADS),
                 "Failed to set FDB_NET_OPTION_CALLBACKS_ON_EXTERNAL_THREADS.");
  }

  // 跟踪路径留空时连同格式选项一起跳过。
  if (!config_.trace_file().empty()) {
    // 先按配置路径开启进程级客户端跟踪。
    CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_TRACE_ENABLE, config_.trace_file()),
                 "Failed to set FDB_NET_OPTION_TRACE_ENABLE to {}",
                 config_.trace_file());
    // 再指定跟踪格式，客户端拒绝该格式时终止初始化。
    CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_TRACE_FORMAT, config_.trace_format()),
                 "Failed to set FDB_NET_OPTION_TRACE_FORMAT to {}",
                 config_.trace_format());
  }

  // 新字段即使显式为零也优先，只有缺省时才考虑旧的非零整数。
  if (!config_.default_backoff_seconds() && config_.default_backoff()) {
    // 按客户端的名称和值拼出旧版默认退避参数。
    CHECK_FDB_OP(
        DB::setNetworkOption(FDB_NET_OPTION_KNOB, fmt::format("default_backoff={}", config_.default_backoff())),
        "Failed to set DEFAULT_BACKOFF to {}",
        config_.default_backoff());
  }

  // 零表示本次不设置单值上限，不会撤销其他上下文已下发的进程级参数。
  if (config_.value_size_limit()) {
    // 非零限制通过网络参数传递，作用范围超出单个数据库。
    CHECK_FDB_OP(
        DB::setNetworkOption(FDB_NET_OPTION_KNOB, fmt::format("value_size_limit={}", config_.value_size_limit())),
        "Failed to set VALUE_SIZE_LIMIT to {}",
        config_.value_size_limit());
  }

  // Network knobs must be configured before starting the FDB network.
  // 将不同类型的可选数值统一转成 FDB 接收的文本参数。
  auto setKnob = [](std::string_view name, auto value) {
    // 设置失败时指出被拒绝的参数名，阻止带着部分配置继续启动。
    CHECK_FDB_OP(DB::setNetworkOption(FDB_NET_OPTION_KNOB, fmt::format("{}={}", name, value)),
                 "Failed to set FDB knob {}",
                 name);
  };
  // 检查可选值是否存在，因此显式零也会覆盖旧的退避配置。
  if (config_.default_backoff_seconds()) setKnob("default_backoff", *config_.default_backoff_seconds());
  // 仅指定阈值时才调整网络线程忙等时间。
  if (config_.busy_wait_threshold()) setKnob("busy_wait_threshold", *config_.busy_wait_threshold());
  // 以秒传入读版本请求的批处理超时。
  if (config_.grv_batch_timeout()) setKnob("grv_batch_timeout", *config_.grv_batch_timeout());
  // 第二次请求的预算增长量可以独立于上限设置。
  if (config_.second_request_budget_growth())
    setKnob("second_request_budget_growth", *config_.second_request_budget_growth());
  // 单独限制第二次请求预算的最大值。
  if (config_.second_request_max_budget()) setKnob("second_request_max_budget", *config_.second_request_max_budget());
  // 传入第二次请求的基础等待秒数。
  if (config_.base_second_request_time()) setKnob("base_second_request_time", *config_.base_second_request_time());
  // 已通过正数校验的回复字节限制才会在这里下发。
  if (config_.reply_byte_limit()) setKnob("reply_byte_limit", *config_.reply_byte_limit());

  // 首个上下文完成上述配置后启动网络，后续实例复用同一线程。
  std::call_once(gStartNetworkOnce, setupNetwork);
  // 在释放网络锁前登记本实例，使停网方能检查到它。
  gNumContexts++;
}

// 最后一个共享引用释放时撤销本实例的存活登记。
FDBContext::~FDBContext() {
  // 与停网读取计数使用同一把锁，避免检查与递减交错。
  std::lock_guard lock(gNetworkMutex);
  // 计数归零仍保留线程，下一次创建上下文无需重启网络。
  auto numContexts = --gNumContexts;
  // 负数表示注销次数超过登记次数，按生命周期错误终止。
  XLOGF_IF(FATAL, numContexts < 0, "Num of FDBContext is negative: {}", numContexts);
}

// 普通建库入口允许应用配置中的风险读开关。
DB FDBContext::getDB() const { return getDBImpl(false); }

// 控制入口强制采用跳过读版本缓存的事务默认值。
DB FDBContext::getControlDB() const { return getDBImpl(true); }

// 用共同的数据库参数建库，再按控制标志区分读一致性选项。
DB FDBContext::getDBImpl(bool control) const {
  // 集群路径决定连接目标，只读标志留给事务提交入口检查。
  DB db(config_.clusterFile(), config_.readonly());
  // 原生句柄创建失败时立即终止，后续设置依赖有效句柄。
  CHECK_FDB_ERR(db.error(), "Failed to get fdb::DB instance.");
  // 即使业务配置允许风险读，控制库也不继承该标志。
  if (!control && config_.casual_read_risky()) {
    // 在库级设置风险读，使从业务句柄派生的事务默认使用它。
    CHECK_FDB_ERR(db.setOption(FDB_DB_OPTION_TRANSACTION_CAUSAL_READ_RISKY),
                  "Failed to set FDB_DB_OPTION_TRANSACTION_CAUSAL_READ_RISKY");
  }
  // 库级数值选项统一用 64 位整数传入，区别于网络层的文本参数。
  auto setIntOption = [&](FDBDatabaseOption option, int64_t value) {
    // 在同步设置期间借用当前参数的字节，检查客户端是否接受该值。
    CHECK_FDB_ERR(db.setOption(option, {reinterpret_cast<const char *>(&value), sizeof(value)}),
                  "Failed to set FDB database option {}",
                  static_cast<int>(option));
  };
  // 无论是否显式配置，都写入位置缓存容量。
  setIntOption(FDB_DB_OPTION_LOCATION_CACHE_SIZE, config_.location_cache_size());
  // 观察请求上限可显式设零，只有缺省才跳过。
  if (config_.max_watches()) setIntOption(FDB_DB_OPTION_MAX_WATCHES, *config_.max_watches());
  // 仅当配置给出事务大小限制时覆盖库默认值。
  if (config_.transaction_size_limit())
    // 将字节上限应用到此库创建的事务。
    setIntOption(FDB_DB_OPTION_TRANSACTION_SIZE_LIMIT, *config_.transaction_size_limit());
  // 这里只设置库级默认值，FDBRetryStrategy::init 会为单个 FDB 事务指定自己的上限。
  if (config_.transaction_max_retry_delay_ms())
    setIntOption(FDB_DB_OPTION_TRANSACTION_MAX_RETRY_DELAY, *config_.transaction_max_retry_delay_ms());
  // 数据中心标识按是否提供来判断，未配置时不写空值。
  if (config_.datacenter_id())
    // 把客户端所在数据中心传给这个数据库句柄。
    CHECK_FDB_ERR(db.setOption(FDB_DB_OPTION_DATACENTER_ID, *config_.datacenter_id()), "Failed to set datacenter ID");
  // 机器标识与数据中心标识互不依赖。
  if (config_.machine_id())
    // 机器标识按字符串字节传入，无需转成整数。
    CHECK_FDB_ERR(db.setOption(FDB_DB_OPTION_MACHINE_ID, *config_.machine_id()), "Failed to set machine ID");

  // FDB exposes no database-level defaults for these transaction options.
  // 收集只能逐事务设置的无参数标志，供创建和恢复时重放。
  TransactionOptions options;
  // 只有显式启用才添加风险写，控制库也沿用此写选项。
  if (config_.causal_write_risky().value_or(false)) options.push_back(FDB_TR_OPTION_CAUSAL_WRITE_RISKY);
  // 批处理优先级对应独立标志，默认优先级无需设置。
  if (config_.transaction_priority() == "batch") options.push_back(FDB_TR_OPTION_PRIORITY_BATCH);
  // 系统即时优先级与批处理互斥，配置校验已限定可选字符串。
  if (config_.transaction_priority() == "system_immediate") options.push_back(FDB_TR_OPTION_PRIORITY_SYSTEM_IMMEDIATE);
  // Control permits must not be renewed from a cached read version. Keeping
  // this on the control handle also preserves it across reset and onError.
  // 控制读绕过 FDB 客户端的读版本缓存，同一次尝试内的 getReadVersion 仍共享结果。
  if (control) options.push_back(FDB_TR_OPTION_SKIP_GRV_CACHE);
  // 没有额外标志时省去共享表分配和探测事务。
  if (!options.empty()) {
    // 先把选项移交给数据库，确保探测和实际事务走同一套初始化。
    db.setTransactionOptions(std::move(options));
    // 临时创建原生事务以检查标志支持情况，离开分支即销毁且不提交。
    Transaction probe(db);
    // 探测失败直接终止初始化，探测成功只说明能建事务并设置标志，尚未读写集群。
    CHECK_FDB_ERR(probe.error(), "Configured transaction options are not supported by this FDB client");
  }
  // 返回持有原生句柄和事务默认选项的数据库包装对象。
  return db;
}

#undef CHECK_FDB_OP
#undef CHECK_FDB_COND
}  // namespace hf3fs::kv::fdb
