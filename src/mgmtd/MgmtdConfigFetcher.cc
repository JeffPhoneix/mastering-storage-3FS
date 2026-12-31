#include "MgmtdConfigFetcher.h"

#include <folly/experimental/coro/BlockingWait.h>

#include "MgmtdServer.h"
#include "common/app/ApplicationBase.h"
#include "common/kv/WithTransaction.h"
#include "fdb/FDBRetryStrategy.h"
#include "fdb/HybridKvEngine.h"
#include "mgmtd/store/MgmtdStore.h"

namespace hf3fs::mgmtd {
namespace {
// 每个只读事务最多重试十次，退避上限参数为一秒，可能已提交的错误不在事务内重试。
kv::FDBRetryStrategy getRetryStrategy() { return kv::FDBRetryStrategy({1_s, 10, false}); }
}  // namespace

// 启动器创建读取器时先选定后端，后续读节点和读模板都从同一引擎创建事务。
void MgmtdConfigFetcher::init(const kv::HybridKvEngineConfig &config,
                              bool useMemKV,
                              const kv::fdb::FDBConfig &fdbConfig) {
  // 嵌套配置启用内存库或指定集群文件时整组生效，否则用顶层参数，名称 mgmtd 用于标记 FDB 网络忙碌度。
  kvEngine_ = kv::HybridKvEngine::from(config, useMemKV, fdbConfig, "mgmtd");
}

// 未指定本地配置文件且未要求使用本地默认值时，启动器从这里取回待渲染的模板。
Result<flat::ConfigInfo> MgmtdConfigFetcher::loadConfigTemplate(flat::NodeType nodeType) {
  // 下方查询固定使用管理节点前缀，调用方传入其他类型时立即终止，避免误用管理配置。
  XLOGF_IF(FATAL, nodeType != flat::NodeType::MGMTD, "Unexpected NodeType: {}", static_cast<int>(nodeType));
  // 与 SetConfig 写入时共用配置键编码和记录格式。
  MgmtdStore store;
  // 事务策略允许重试时，框架用重置后的同一事务重新执行查询。
  auto handler = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<flat::ConfigInfo> {
    // 配置键按版本倒序排列，按管理节点前缀只取首条即可得到最新版本。
    auto res = co_await store.loadLatestConfig(txn, flat::NodeType::MGMTD);
    // 最新记录的类型或版本校验失败也按错误返回，不回退到旧版本。
    CO_RETURN_ON_ERROR(res);
    // 只有查到记录时才有已发布的模板可供渲染。
    if (res->has_value()) {
      // 移出整条记录，启动器取正文交给渲染器，并用版本号和描述生成加载日志。
      co_return std::move(res->value());
    }
    // 空结果返回版本零和空正文，外层按读取成功处理，不会为缺少记录而重试。
    co_return flat::ConfigInfo::create();
  };
  // 同步等待读取结果，外层最多调用启动器二十次，取得正文后的渲染和配置解析失败不再重读。
  return folly::coro::blockingWait(
      // 把新建的只读事务交给框架，处理函数成功即返回，无需再提交事务。
      kv::WithTransaction(getRetryStrategy()).run(kvEngine_->createReadonlyTransaction(), std::move(handler)));
}

// 启动器选取服务配置来源前就会补齐节点标签，指定本地配置也要查库。
Result<Void> MgmtdConfigFetcher::completeAppInfo(flat::AppInfo &appInfo) {
  // 通过管理存储层按节点键读取，沿用节点登记时的记录格式。
  MgmtdStore store;
  // 闭包借用调用方的 appInfo，事务失败时可在本次同步调用内重新执行。
  auto handler = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<void> {
    // 只按当前节点编号查找持久化记录，等待查询和反序列化完成。
    auto res = co_await store.loadNodeInfo(txn, appInfo.nodeId);
    // 读取失败时不改标签，若错误传到外层，启动器下次会重新构造 AppInfo。
    CO_RETURN_ON_ERROR(res);
    // 只有找到节点记录才覆盖标签，新节点没有记录时保留原值。
    if (res->has_value()) {
      // 只复制持久化标签供配置模板使用，启动器采集的其他本机信息保持不变。
      appInfo.tags = res->value().tags;
    }
    // 查询成功即完成补全，无需为未登记的节点写入占位记录。
    co_return Void{};
  };
  // 同步返回查询结果，loadAppInfo 失败后从十毫秒开始倍增等待，间隔封顶一秒，二十次均失败则终止启动。
  return folly::coro::blockingWait(
      // 节点查询单独创建只读事务，与后续模板查询之间没有跨事务的一致性保证。
      kv::WithTransaction(getRetryStrategy()).run(kvEngine_->createReadonlyTransaction(), std::move(handler)));
}

// 应用已完成服务器 setup，此处通过启动器的专用入口把数据库交给服务阶段。
Result<Void> MgmtdConfigFetcher::startServer(MgmtdServer &server, const flat::AppInfo &appInfo) {
  // 调用时就移出引擎引用，启动失败由两阶段应用按致命错误处理，不再走配置读取的重试循环。
  return server.start(appInfo, std::move(kvEngine_));
}
}  // namespace hf3fs::mgmtd
