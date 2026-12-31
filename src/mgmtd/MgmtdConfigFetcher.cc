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
// 每次只读操作独立计数，退避上限参数为一秒，最多重试十次，排除可能已提交的错误。
kv::FDBRetryStrategy getRetryStrategy() { return kv::FDBRetryStrategy({1_s, 10, false}); }
}  // namespace

// 启动器创建读取器时先选定后端，后续读节点和读模板都从同一引擎创建事务。
void MgmtdConfigFetcher::init(const kv::HybridKvEngineConfig &config,
                              bool useMemKV,
                              const kv::fdb::FDBConfig &fdbConfig) {
  // config 启用内存库或给出集群文件时整组生效，否则采用 useMemKV 和 fdbConfig，mgmtd 用于区分引擎统计。
  kvEngine_ = kv::HybridKvEngine::from(config, useMemKV, fdbConfig, "mgmtd");
}

// 未指定本地配置文件且未要求使用本地默认值时，启动器从这里取回待渲染的模板。
Result<flat::ConfigInfo> MgmtdConfigFetcher::loadConfigTemplate(flat::NodeType nodeType) {
  // 下方查询固定使用管理节点前缀，调用方传入其他类型时立即终止，避免误用管理配置。
  XLOGF_IF(FATAL, nodeType != flat::NodeType::MGMTD, "Unexpected NodeType: {}", static_cast<int>(nodeType));
  // 用管理存储层与写入配置时相同的键编码定位版本记录。
  MgmtdStore store;
  // 每次重试都用事务框架传入的只读事务重新查询，闭包引用的存储对象留在当前栈帧中。
  auto handler = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<flat::ConfigInfo> {
    // 配置键按版本倒序排列，按管理节点前缀只取首条即可得到最新版本。
    auto res = co_await store.loadLatestConfig(txn, flat::NodeType::MGMTD);
    // 读取或解码失败交回事务框架判断能否重试，不能当成没有模板。
    CO_RETURN_ON_ERROR(res);
    // 查询成功后再区分存在记录和该类型尚无配置两种情况。
    if (res->has_value()) {
      // 移出整条记录，启动器取正文交给渲染器，并用版本号和描述生成加载日志。
      co_return std::move(res->value());
    }
    // 空结果返回版本零和空正文，外层按读取成功处理，不会为缺少记录而重试。
    co_return flat::ConfigInfo::create();
  };
  // 启动线程等到协程结束才离开作用域，最终错误由外层模板加载逻辑在最多二十轮尝试内处理。
  return folly::coro::blockingWait(
      // 把新建的只读事务交给框架，处理函数成功即返回，无需再提交事务。
      kv::WithTransaction(getRetryStrategy()).run(kvEngine_->createReadonlyTransaction(), std::move(handler)));
}

// 启动器已填好节点编号和集群标识，这里在渲染配置前补充该节点的持久化信息。
Result<Void> MgmtdConfigFetcher::completeAppInfo(flat::AppInfo &appInfo) {
  // 通过管理存储层按节点键读取，沿用节点登记时的记录格式。
  MgmtdStore store;
  // 闭包借用调用方的 appInfo，事务失败时可在本次同步调用内重新执行。
  auto handler = [&](kv::IReadOnlyTransaction &txn) -> CoTryTask<void> {
    // 只按当前节点编号查找持久化记录，等待查询和反序列化完成。
    auto res = co_await store.loadNodeInfo(txn, appInfo.nodeId);
    // 出错时先退出本轮查询，保留调用方原有标签供外层重试。
    CO_RETURN_ON_ERROR(res);
    // 只有找到节点记录才覆盖标签，新节点没有记录时保留原值。
    if (res->has_value()) {
      // 只复制持久化标签供配置模板使用，启动器采集的其他本机信息保持不变。
      appInfo.tags = res->value().tags;
    }
    // 查询成功即完成补全，无需为未登记的节点写入占位记录。
    co_return Void{};
  };
  // 阻塞等待标签处理结束，最终失败传回 loadAppInfo，外层最多尝试二十轮后终止启动。
  return folly::coro::blockingWait(
      // 节点查询单独创建只读事务，与后续模板查询之间没有跨事务的一致性保证。
      kv::WithTransaction(getRetryStrategy()).run(kvEngine_->createReadonlyTransaction(), std::move(handler)));
}

// 应用已完成服务器 setup，此处通过启动器的专用入口把数据库交给服务阶段。
Result<Void> MgmtdConfigFetcher::startServer(MgmtdServer &server, const flat::AppInfo &appInfo) {
  // 即使启动返回错误，引擎引用也已移出，错误沿启动器返回两阶段应用。
  return server.start(appInfo, std::move(kvEngine_));
}
}  // namespace hf3fs::mgmtd
