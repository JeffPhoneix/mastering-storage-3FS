#include "HybridKvEngine.h"

#include <cmath>
#include <folly/Random.h>
#include <folly/logging/xlog.h>
#include <set>
#include <string>

#include "FDBContext.h"
#include "FDBKVEngine.h"
#include "HybridKvEngineConfig.h"
#include "common/kv/mem/MemKVEngine.h"
#include "common/monitor/Recorder.h"

namespace hf3fs::kv {
namespace {
std::mutex gBusynessNamesMutex;
std::set<std::string, std::less<>> gBusynessNames;  // Names of live reporters.
}  // namespace

class HybridKvEngine::BusynessReporter {
 public:
  static std::unique_ptr<BusynessReporter> create(std::string_view name, const std::vector<FDBDatabase *> &dbs) {
    if (name.empty()) return nullptr;
    {
      std::lock_guard lock(gBusynessNamesMutex);
      if (!gBusynessNames.emplace(name).second) {
        XLOGF(WARN, "FDB network busyness of engine {} is not reported: the name is already in use", name);
        return nullptr;
      }
    }
    return std::unique_ptr<BusynessReporter>(new BusynessReporter(name, dbs));
  }

  ~BusynessReporter() {
    recorders_.clear();
    std::lock_guard lock(gBusynessNamesMutex);
    gBusynessNames.erase(name_);
  }

 private:
  BusynessReporter(std::string_view name, const std::vector<FDBDatabase *> &dbs)
      : name_(name) {
    recorders_.reserve(dbs.size());
    for (size_t i = 0; i < dbs.size(); ++i) {
      auto tag = monitor::TagSet::create(monitor::TagKey::kTag, name_);
      tag.addTag(monitor::TagKey::kInstance, std::to_string(i));
      auto &recorder = recorders_.emplace_back(
          std::make_unique<monitor::LambdaRecorder>("fdb.network_busyness", std::move(tag), /*reportZero=*/true));
      recorder->setLambda(
          [db = dbs[i]]() -> int64_t { return std::llround(fdb_database_get_main_thread_busyness(db) * 1000); });
    }
  }

  std::string name_;
  std::vector<std::unique_ptr<monitor::LambdaRecorder>> recorders_;
};

// 构造时业务池仍为空，由对应工厂选择并装入后端。
HybridKvEngine::HybridKvEngine() = default;
// 在采样器类型完整处析构，先注销借用数据库指针的回调。
HybridKvEngine::~HybridKvEngine() = default;

// 内存模式只创建一份键值空间，控制路径也复用它。
std::shared_ptr<HybridKvEngine> HybridKvEngine::fromMem() {
  // 先取得混合引擎的共享所有权，保留空的 FDB 上下文。
  std::shared_ptr<HybridKvEngine> p(new HybridKvEngine);
  // 所有内存事务都从这个实例取得同一个 MemKV。
  p->kvEngines_.push_back(std::make_unique<kv::MemKVEngine>());
  // 业务池已有唯一候选，调用方可开始创建事务。
  return p;
}

// 用同一套集群配置连续打开业务库，控制句柄留到首次使用时创建。
std::shared_ptr<HybridKvEngine> HybridKvEngine::fromFdb(const kv::fdb::FDBConfig &config, std::string_view name) {
  // 由新实例统一持有上下文和随后装入池中的各个库。
  std::shared_ptr<HybridKvEngine> p(new HybridKvEngine);
  // 先完成进程网络初始化，再通过上下文打开数据库。
  p->fdbContext_ = kv::fdb::FDBContext::create(config);
  // 按单客户端或多客户端模式预留业务槽位，控制库另存。
  p->kvEngines_.reserve(p->fdbContext_->maxDbCount());
  // 这里仅收集供采样借用的原生地址，所有权随 DB 移动。
  std::vector<FDBDatabase *> dbs;
  // 指针数组与业务池按同一容量和顺序填充。
  dbs.reserve(p->fdbContext_->maxDbCount());
  // 每轮打开独立句柄，让 FDB 按创建顺序分配客户端线程。
  for (auto i = 0; i < p->fdbContext_->maxDbCount(); ++i) {
    // 业务句柄可按配置启用风险读，与控制句柄的读选项不同。
    auto db = p->fdbContext_->getDB();
    // 在移动包装对象前取出原生指针，数组下标对应本轮业务槽位。
    dbs.push_back(db);
    // 把数据库所有权交给该槽位，之后创建的事务可共享它。
    p->kvEngines_.push_back(std::make_unique<kv::FDBKVEngine>(std::move(db)));
  }
  // 池建完才注册采样，未提供名称或名称已占用时仍可正常建事务。
  p->busynessReporter_ = BusynessReporter::create(name, dbs);
  // 把持有全部业务句柄的引擎交给服务。
  return p;
}

// 直接依据已选开关分流，连接 FDB 失败不会触发内存降级。
std::shared_ptr<HybridKvEngine> HybridKvEngine::from(bool useMemKV,
                                                     const kv::fdb::FDBConfig &config,
                                                     std::string_view name) {
  // 启用内存时提前返回，不读取集群文件也不启动网络。
  if (useMemKV) return fromMem();
  // 否则按选定的 FDB 参数建池并传递采样名称。
  return fromFdb(config, name);
}

// 只有 kv_engine 配置的调用方无需做新旧来源判定。
std::shared_ptr<HybridKvEngine> HybridKvEngine::from(const HybridKvEngineConfig &config, std::string_view name) {
  // 开关和集群参数都取自同一配置对象。
  return from(config.use_memkv(), config.fdb(), name);
}

// 在创建网络或数据库前判定使用哪一组配置。
HybridKvEngine::SelectedConfig HybridKvEngine::selectConfig(const HybridKvEngineConfig &config,
                                                            bool useMemKV,
                                                            const kv::fdb::FDBConfig &fdbConfig) {
  // 新段明确选用内存或给出集群文件时才覆盖顶层设置。
  if (config.use_memkv() || !config.fdb().clusterFile().empty()) {
    // 即使顶层指定了其他选项，也完整采用新段并标记来源。
    return {config.use_memkv(), config.fdb(), true};
  }
  // 单独填写新段的其他 FDB 选项不会覆盖旧段中的对应项。
  return {useMemKV, fdbConfig, false};
}

// MetaServer 和 MgmtdConfigFetcher 通过这个入口兼容顶层旧配置。
std::shared_ptr<HybridKvEngine> HybridKvEngine::from(const HybridKvEngineConfig &config,
                                                     bool useMemKV,
                                                     const kv::fdb::FDBConfig &fdbConfig,
                                                     std::string_view name) {
  // 先选出一组相互匹配的开关和参数，日志与实际建库共用该结果。
  const auto selected = selectConfig(config, useMemKV, fdbConfig);
  XLOGF(INFO,
        "KV configuration source={}, backend={}, clusterFile source={}; FDB settings are not merged",
        selected.fromKvEngine ? "kv_engine" : "top-level",
        selected.useMemKV ? "MemKV" : "FDB",
        selected.useMemKV ? "unused" : (selected.fromKvEngine ? "kv_engine.fdb.clusterFile" : "fdb.clusterFile"));
  // 在输入配置仍有效时将借用的参数交给工厂。
  return from(selected.useMemKV, selected.fdb, name);
}

// 管理员校验等控制读需要避开业务库可能启用的风险读。
kv::IKVEngine &HybridKvEngine::controlEngine() {
  // 内存库没有独立集群可供重连，新建实例会读到另一份数据。
  if (!fdbContext_) return *kvEngines_.front();
  // 同一引擎的并发调用等待首次初始化完成后再读取指针。
  std::call_once(controlInit_,
                 // 复用上下文创建带跳过读版本缓存选项的专用库，保持业务池不变。
                 [this] { controlEngine_ = std::make_unique<kv::FDBKVEngine>(fdbContext_->getControlDB()); });
  // 引擎继续持有该对象，后续控制事务共享同一入口。
  return *controlEngine_;
}

// 选择粒度是一次事务创建，事务内的操作不会重新抽取句柄。
kv::IKVEngine &HybridKvEngine::pick() const {
  // 工厂必须至少装入一个后端，下面的取模依赖这一前提。
  assert(!kvEngines_.empty());
  // 随机数按业务池大小取模，单库模式总是落在零号槽位。
  auto idx = folly::Random::rand32() % kvEngines_.size();
  // 返回池内对象的引用，所有权仍归当前混合引擎。
  return *kvEngines_[idx];
}

// 只读业务请求与读写请求共享同一组候选库。
std::unique_ptr<kv::IReadOnlyTransaction> HybridKvEngine::createReadonlyTransaction() {
  // 仅向调用者暴露只读事务接口，控制读须另走 controlEngine。
  return pick().createReadonlyTransaction();
}

// 为一次读写尝试及其后续原地重试选定数据库。
std::unique_ptr<kv::IReadWriteTransaction> HybridKvEngine::createReadWriteTransaction() {
  // 由后端创建事务对象，原生 FDB 事务可延迟到首次操作才创建。
  return pick().createReadWriteTransaction();
}
}  // namespace hf3fs::kv
