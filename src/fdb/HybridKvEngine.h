#pragma once

#include <mutex>
#include <string_view>

#include "common/kv/IKVEngine.h"

namespace hf3fs::kv::fdb {
// 这里只借用 FDB 参数，创建上下文时才复制配置。
struct FDBConfig;
// 由引擎持有上下文，供业务库和后建的控制库共用。
class FDBContext;
}  // namespace hf3fs::kv::fdb

namespace hf3fs::kv {
// 新配置把内存开关和集群参数放在一起供工厂选择。
struct HybridKvEngineConfig;
// A non-empty `name` reports the FDB network thread busyness behind each business DB as
// `fdb.network_busyness` (per mille, from fdb_database_get_main_thread_busyness), tagged
// tag=<name> and instance=<DB index>. The N business DBs are created consecutively and FDB
// binds databases to client threads round-robin, so the N series cover every client thread
// of the process. Each value is the larger of that client thread and the local `fdb_net`
// thread, and only the local thread before the DB connects. All engines share these threads,
// so one named engine per process is enough. Callers keep names unique among live engines; a
// name already in use logs a warning and that engine does not report. Unnamed and MemKV
// engines never report.
// 工厂在构造时选定后端，随后每个事务只绑定一个业务引擎。
class HybridKvEngine : public kv::IKVEngine {
 public:
  // 控制和业务事务共用同一份多版本表，各自按事务快照读取。
  static std::shared_ptr<HybridKvEngine> fromMem();
  // 按客户端线程数创建业务库，名称只用于标识采样来源。
  static std::shared_ptr<HybridKvEngine> fromFdb(const kv::fdb::FDBConfig &config, std::string_view name = {});
  // 调用方已决定后端时直接使用开关，真值跳过 FDB 初始化。
  static std::shared_ptr<HybridKvEngine> from(bool useMemKV,
                                              const kv::fdb::FDBConfig &config,
                                              std::string_view name = {});
  // 只有嵌套配置的服务从这一组参数直接创建引擎。
  static std::shared_ptr<HybridKvEngine> from(const HybridKvEngineConfig &config, std::string_view name = {});

  // 将后端、配套参数及其出处一起返回，供建库和服务启动检查复用。
  struct SelectedConfig {
    // 真值让工厂忽略随结果携带的 FDB 参数。
    bool useMemKV;
    // 引用指向被选中的整组配置，使用期间原配置必须存活。
    const kv::fdb::FDBConfig &fdb;
    // 真值表示选中 kv_engine，假值表示沿用顶层配置。
    bool fromKvEngine;
  };

  // The returned FDB reference borrows from one of the input configurations.
  // MetaServer 还用返回的 useMemKV 决定是否向 MetaOperator::init 传入初始根布局。
  static SelectedConfig selectConfig(const HybridKvEngineConfig &config,
                                     bool useMemKV,
                                     const kv::fdb::FDBConfig &fdbConfig);

  // Use `config` when it enables MemKV or specifies an FDB cluster file.
  // Otherwise fall back to `useMemKV` and `fdbConfig`; FDB settings are not merged.
  // 同时接受新旧配置的服务在这里选择整组参数并创建对应后端。
  static std::shared_ptr<HybridKvEngine> from(const HybridKvEngineConfig &config,
                                              bool useMemKV,
                                              const kv::fdb::FDBConfig &fdbConfig,
                                              std::string_view name = {});

  // config contains:
  // 1. use_memkv (fallback mode)
  // 2. fdb (fallback mode)
  // 3. kv_engine (new)
  // 为同时提供三种访问器的服务配置复用同一套优先级。
  static std::shared_ptr<HybridKvEngine> fromSuperConfig(const auto &cfg, std::string_view name = {}) {
    // 显式传入两套来源，避免把旧的内存开关套到新集群上。
    return from(cfg.kv_engine(), cfg.use_memkv(), cfg.fdb(), name);
  }

  // 按成员声明的逆序先撤销采样，再释放控制库、业务池和上下文。
  ~HybridKvEngine();

  // Lazily adds one safe FDB handle after the business handles, sharing their
  // context but never entering the random business pool. MemKV returns its
  // existing engine so control and business transactions see the same data.
  // The returned reference remains valid for this HybridKvEngine's lifetime.
  // 返回借用的控制引擎，调用方需在混合引擎析构前结束访问。
  kv::IKVEngine &controlEngine();

  // 每次创建只读事务都重新从业务池选择句柄。
  std::unique_ptr<kv::IReadOnlyTransaction> createReadonlyTransaction() override;
  // 读写事务的读、写和提交沿用本次选中的库。
  std::unique_ptr<kv::IReadWriteTransaction> createReadWriteTransaction() override;

 private:
  // 由工厂填好业务池后再交给服务使用，避免对空池取模。
  HybridKvEngine();

  // 只从业务池取引用，FDB 模式下额外创建的控制库不参与抽取。
  kv::IKVEngine &pick() const;

  // 空指针标识内存模式，非空时保留创建控制库所需的配置。
  std::shared_ptr<kv::fdb::FDBContext> fdbContext_;
  // 工厂建好后只读，内存模式只有一个元素，FDB 模式每个元素各持一个库。
  std::vector<std::unique_ptr<kv::IKVEngine>> kvEngines_;
  // 并发首次请求控制库时由一个调用者构造，其余等待构造完成。
  std::once_flag controlInit_;
  // 仅 FDB 模式按需持有额外句柄，不计入业务池大小。
  std::unique_ptr<kv::IKVEngine> controlEngine_;
  // Declared last so its recorders stop reading the DBs before the engines are destroyed.
  // 采样器借用业务库的原生指针，生命周期受引擎约束。
  class BusynessReporter;
  // 未命名或名称冲突时这里为空，不影响分配事务。
  std::unique_ptr<BusynessReporter> busynessReporter_;
};

}  // namespace hf3fs::kv
