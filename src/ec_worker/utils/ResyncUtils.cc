#include "ResyncUtils.h"

#include <algorithm>
#include <chrono>
#include <fmt/format.h>
#include <folly/Likely.h>
#include <folly/Synchronized.h>
#include <folly/experimental/coro/AsyncGenerator.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/experimental/coro/Invoke.h>
#include <folly/futures/Future.h>
#include <folly/init/Init.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/kv/WithTransaction.h"
#include "common/logging/LogInit.h"
#include "common/utils/Coroutine.h"
#include "common/utils/ExponentialBackoffRetry.h"
#include "common/utils/Result.h"
#include "ec_worker/protocol/Constants.h"
#include "fbs/storage/Common.h"
#include "fdb/FDB.h"
#include "fdb/FDBKVEngine.h"
#include "fdb/FDBRetryStrategy.h"

namespace hf3fs::ec_worker::server {
namespace {
// 状态键与活跃索引键都以十进制链号结尾，由调用方传入本次扫描使用的前缀。
flat::ChainId getChainIdFromKey(const hf3fs::String &key, std::string_view prefix) {
  // 按前缀长度截取链号，若后缀无法转换或超出 stoull 范围，异常会直接传出。
  return flat::ChainId(std::stoull(key.substr(prefix.size())));
}
}  // namespace

// 协调器传入工作进程的 KV 引擎，独立管理命令只提供连接选项。
ResyncUtils::ResyncUtils(Options options, std::shared_ptr<kv::IKVEngine> kvEngine)
    // 复制集群文件路径和重试策略，供初始化和各次事务使用。
    : options_(options),
      // 保留共享引用，避免查询期间依赖调用方持有的那份指针。
      kvEngine_(kvEngine) {
  // 只有未注入引擎且没有集群文件时，两种连接途径才都不可用。
  if (!kvEngine && options_.fdbClusterFile.empty()) {
    // 在启动网络前以异常终止构造，调用方拿不到可查询的对象。
    throw std::runtime_error("Should set kvEngine or fdb cluster file");
  }

  // 统一在构造期决定是否需要启动独立的 FDB 网络线程。
  createKVEngine();
}

// 释放查询工具时按网络线程的归属决定是否关闭 FDB 网络。
ResyncUtils::~ResyncUtils() {
  // 注入引擎时没有自建线程，跳过停止操作以免打断工作进程的其他事务。
  if (fdbNetwork_) {
    // 先请求 FDB 退出网络循环，否则下一步可能一直等在 runNetwork 中。
    kv::fdb::DB::stopNetwork();
    // 等待网络线程真正退出后再结束析构函数体。
    fdbNetwork_->join();
  }
}

// 仅在缺少共享引擎时初始化 FDB 客户端并构造只读引擎。
void ResyncUtils::createKVEngine() {
  // 协调器已提供引擎时，网络生命周期由外部管理。
  if (kvEngine_) {
    // 直接沿用该引擎，避免再次初始化进程级 FDB 网络。
    return;
  }

  // 在设置网络前选择编译时指定的 FDB API 版本，此处未检查选择结果。
  kv::fdb::DB::selectAPIVersion(FDB_API_VERSION);
  // 设置 FDB 网络环境，返回的错误码决定能否启动网络循环。
  auto error = kv::fdb::DB::setupNetwork();
  // 非零错误码表示初始化失败，尚未创建需要回收的线程。
  if (error) {
    // 将 FDB 错误描述带出构造过程，停止后续连接步骤。
    throw std::runtime_error(fmt::format("Failed to setup fdb network, error {}", kv::fdb::DB::errorMsg(error)));
  }
  // 让独立线程运行阻塞的网络循环，保存线程句柄供析构时等待。
  fdbNetwork_ = std::jthread([&]() { kv::fdb::DB::runNetwork(); });
  // 用指定集群文件创建只读数据库并交给引擎，此处未检查数据库句柄是否创建成功。
  kvEngine_ = std::make_shared<kv::FDBKVEngine>(kv::fdb::DB(options_.fdbClusterFile, true /* readonly */));
}

// 为 list-ec-resync 收集链号和完整状态，供命令生成状态、最近服务时间及备用目标等列。
CoTryTask<std::vector<std::pair<flat::ChainId, ResyncChainStatus>>> ResyncUtils::listResync() {
  // The full status prefix can be large (one key per chain), so split the scan across
  // multiple transactions to avoid hitting the FDB transaction time limit.
  // 默认每批最多读 8192 条，失败按批重试，下一批从上一批末键之后开始且可能读到更新的版本。
  auto result = co_await kv::listByPrefixMultiTxn(*kvEngine_, kResyncStatusPrefix, {}, options_.retryStrategy);
  // 任一批最终失败就向命令返回错误，避免将先前批次当作完整清单。
  CO_RETURN_ON_ERROR(result);
  // 取出各批汇总的原始键值，后续解码在事务重试范围之外进行。
  auto vec = result.value();

  // 用链号与状态配对，保留状态值本身未携带的所属链号。
  std::vector<std::pair<flat::ChainId, ResyncChainStatus>> res;
  // 按返回的键序逐条解码，包含没有活跃索引项的 NORMAL 记录。
  for (auto &kv : vec) {
    // 从状态键去掉固定前缀，恢复写入时使用的链号。
    auto chainId = getChainIdFromKey(kv.key, kResyncStatusPrefix);
    // 按 persistTargetData 写入的序列化格式读出重同步阶段和恢复所需字段。
    auto status = ResyncChainStatus::unpackFrom(kv.value);
    // 任一状态损坏就停止组装，已解码的行也不会作为成功结果返回。
    CO_RETURN_ON_ERROR(status);
    // 将键中的链号和对应值放在同一行，供命令按状态选择展示字段。
    res.push_back(std::make_pair(chainId, status.value()));
  }

  // 全部解码后才交付清单，前缀下没有记录时成功返回空列表。
  co_return res;
}

// 通过活跃索引找出需要纳入故障盘统计或备用盘预留核算的链。
CoTryTask<std::vector<flat::ChainId>> ResyncUtils::listActiveResync() {
  // 每次列举创建一个只读事务，索引较小时无需像全量状态那样分批开事务。
  auto txn = kvEngine_->createReadonlyTransaction();

  // 等待整次索引扫描完成后再解析链号，失败尝试中的部分键不会保留。
  auto result =
      // 重试策略会检查事务错误是否可重试以及次数是否已达上限。
      co_await kv::WithTransaction(options_.retryStrategy)
          // 将事务所有权交给 run，使事务在异步读取与退避期间保持存活。
          .run(std::move(txn),
               // 每次重试都重新执行整个前缀查询，回调借用本次尝试的只读事务。
               [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::vector<kv::IReadOnlyTransaction::KeyValue>> {
                 // 默认不限制总条数，若还有下一页就在同一事务内从末键之后续读。
                 co_return co_await kv::TransactionHelper::listByPrefix(txn, kResyncActivePrefix, {});
               });
  // 查询失败时让协调器中止本次判断，不能把失败当成没有链在重同步。
  CO_RETURN_ON_ERROR(result);

  // 协调器先按链号查路由或再查状态，无需保留原始键值。
  std::vector<flat::ChainId> res;
  // 遍历每个活跃键，写端在链恢复 NORMAL 时会清除对应键。
  for (auto &kv : result.value()) {
    // 索引值为空，链号只能从活跃前缀后的十进制后缀取得。
    res.push_back(getChainIdFromKey(kv.key, kResyncActivePrefix));
  }

  // 返回这次读取可见的链号，后续逐链查询使用独立事务，状态可能已变化。
  co_return res;
}

// 读取指定链的恢复进度，供协调器初始化内存状态或检查备用目标是否仍需预留空间。
CoTryTask<std::optional<ResyncChainStatus>> ResyncUtils::getResync(flat::ChainId chainId) {
  // 为本次点查单独创建只读事务，不复用先前列举活跃链时的读版本。
  auto txn = kvEngine_->createReadonlyTransaction();

  // 只对事务读取应用重试策略，后续状态解码失败不会触发这里的重读。
  auto result = co_await kv::WithTransaction(options_.retryStrategy)
                    // 由 run 持有事务，每次尝试都返回可区分缺键和读取错误的结果。
                    .run(std::move(txn), [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<std::optional<String>> {
                      // 用链号构造状态键读取完整记录，活跃索引的空值无法恢复重同步阶段。
                      co_return co_await txn.get(getResyncStatusKey(chainId));
                    });
  // 将最终读取错误传给协调器，初始化循环会在等待后重新尝试。
  CO_RETURN_ON_ERROR(result);
  // 保留可选的原始字节串，使缺键与已保存的 NORMAL 状态保持可区分。
  auto ret = result.value();

  // 可选值解码仅在记录存在时反序列化，缺键仍得到成功的空值。
  auto status = ResyncChainStatus::unpackFrom(ret);
  // 损坏的记录不能当作新链处理，将解码错误传回调用方。
  CO_RETURN_ON_ERROR(status);
  // 没有持久化记录时，协调器无需回填索引或恢复内存字段。
  if (!status.value()) {
    // 显式返回空值，预留空间统计也会跳过这条链。
    co_return std::nullopt;
  }
  // 交付已解码的状态，初始化方随后获取写锁并尝试校正活跃索引。
  co_return status.value().value();
}
}  // namespace hf3fs::ec_worker::server