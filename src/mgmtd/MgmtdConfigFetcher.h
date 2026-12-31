#pragma once

#include "common/app/AppInfo.h"
#include "common/kv/IKVEngine.h"
#include "fbs/mgmtd/ConfigInfo.h"
#include "fdb/HybridKvEngineConfig.h"

namespace hf3fs::mgmtd {
// 读取器只在移交引擎时需要调用管理服务器，头文件用前置声明避免相互包含。
class MgmtdServer;
// 管理节点直接从自身的 KV 后端读取启动数据，在管理 RPC 尚未可用时也能取得配置。
struct MgmtdConfigFetcher {
  // ServerLauncher 初始化 IB 设备后，用本地启动参数创建读取器。
  template <typename ConfigT>
  explicit MgmtdConfigFetcher(const ConfigT &cfg) {
    // 同时传入嵌套配置和顶层兼容参数，由引擎工厂统一选择来源。
    init(cfg.kv_engine(), cfg.use_memkv(), cfg.fdb());
  }

  // 只接受 MGMTD，未发布过模板时返回版本零、正文和描述均为空的记录。
  Result<flat::ConfigInfo> loadConfigTemplate(flat::NodeType nodeType);
  // 按调用方给出的节点编号补齐持久化标签，节点尚未登记也算成功。
  Result<Void> completeAppInfo(flat::AppInfo &appInfo);

  // 把已准备的节点信息和读取器持有的引擎交给服务器，调用后不可再通过此读取器发起事务。
  Result<Void> startServer(MgmtdServer &server, const flat::AppInfo &appInfo);

 private:
  // 为节点查询和按需执行的模板查询选定同一后端。
  void init(const kv::HybridKvEngineConfig &config, bool useMemKV, const kv::fdb::FDBConfig &fdbConfig);

  // 服务器接管此引用后，应用即可销毁启动器和读取器，后台任务仍能访问同一后端。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
};
}  // namespace hf3fs::mgmtd
