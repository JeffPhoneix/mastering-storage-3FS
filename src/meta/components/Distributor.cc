#include "Distributor.h"

#include <algorithm>
#include <array>
#include <climits>
#include <cstdint>
#include <cstring>
#include <folly/Random.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/functional/Partial.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/app/NodeId.h"
#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/kv/WithTransaction.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Coroutine.h"
#include "common/utils/MurmurHash3.h"
#include "common/utils/Result.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Utils.h"
#include "fdb/FDBRetryStrategy.h"
#include "fdb/FDBTransaction.h"
#include "fmt/core.h"
#include "fmt/format.h"

// 将二进制版本戳逐字节展开，便于比较事务和缓存的版本。
#define FMT_KEY(key) fmt::join((const uint8_t *)(key).data(), (const uint8_t *)(key).data() + (key).size(), ",")

namespace hf3fs::meta::server {

namespace {
// 统计尝试改表次数，事务重试可能重复计数。
monitor::CountRecorder setMapCounter("meta_server.dist_set_map");
}  // namespace

// 为本机每轮心跳构造稳定的数据库键。
std::string Distributor::PerServerKey::pack(flat::NodeId nodeId) {
  // 节点编号按十进制编码，不足八位时左侧补零。
  return fmt::format("{}-{:08d}", kPrefix, nodeId.toUnderType());
}

// 从扫描出的心跳键恢复节点身份。
flat::NodeId Distributor::PerServerKey::unpack(std::string_view key) {
  uint32_t nodeId;
  // 先拼出固定前缀和连字符，保留占位符供扫描器读取十进制节点号。
  auto fmt = fmt::format("{}-{{}}", kPrefix);
  auto ret = scn::scan(key, fmt, nodeId);
  if (!ret) {
    // 返回无效节点零，让扫描循环忽略该键。
    return flat::NodeId(0);
  } else {
    return flat::NodeId(nodeId);
  }
}

// 服务启动时先尝试加入名单，再建立周期任务。
void Distributor::start(CPUExecutorGroup &exec) {
  // 等待首次更新及必要的回读完成后再继续启动。
  auto result = folly::coro::blockingWait(update(false));
  // 首轮失败只记录错误，仍保留周期恢复机会。
  XLOGF_IF(ERR, result.hasError(), "failed to update server map on start, error {}", result.error());

  // 随机选择一个执行器承载心跳任务。
  bgRunner_ = std::make_unique<BackgroundRunner>(&exec.randomPick());
  // 回调借用当前对象，销毁前需要等调度器停止。
  bgRunner_->start(
      fmt::format("distributor_update@{}", nodeId_),
      [this]() -> CoTask<void> {
        // 每轮按正常运行模式刷新心跳并检查成员变化。
        auto result = co_await update(false);
        // 本轮失败不会关闭调度器，下一轮仍可更新。
        XLOGF_IF(CRITICAL, result.hasError(), "Distributor update failed, {}", result.error());
      },
      // 每次取当前间隔并在八成到一点二倍之间错开唤醒。
      [&]() { return config_.update_interval() * folly::Random::randDouble(0.8, 1.2); });
}

// 先停止周期更新，再决定是否主动离开名单。
void Distributor::stopAndJoin(bool updateMap) {
  XLOGF(INFO, "{} stop, update map {}", nodeId_, updateMap);
  // 未启动或已停止时跳过任务回收。
  if (bgRunner_) {
    // 等待在途更新结束，避免退场后旧回调又将本机加入。
    folly::coro::blockingWait(bgRunner_->stopAll());
    // 释放调度器，后续停止调用不会重复等待它。
    bgRunner_.reset();
  }
  // 退场写入独立于调度器是否存在，跳过时可由对端超时剔除。
  if (updateMap) {
    XLOGF(INFO, "{} update map on stop", nodeId_);
    // 同步等退出事务尝试从名单中删去本机。
    auto result = folly::coro::blockingWait(update(true));
    // 退出失败只记错，停止接口不向调用者传播状态。
    XLOGF_IF(ERR, result.hasError(), "failed to update server map on stop, error {}", result.error());
  }
  XLOGF(INFO, "{} stopped", nodeId_);
}

// 为请求入口提供不访问数据库的本地选路。
flat::NodeId Distributor::getServer(InodeId inodeId) {
  // 整个权重比较期间持读锁，防止候选向量被替换。
  auto guard = latest_.rlock();
  // 以节点和文件编号计算权重，空名单得到零号节点。
  return Weight::select(guard->active, inodeId);
}

// 批处理默认核验当前节点是否仍负责该文件。
CoTryTask<std::pair<bool, kv::Versionstamp>> Distributor::checkOnServer(kv::IReadWriteTransaction &txn,
                                                                        InodeId inodeId) {
  // 沿用调用方事务，把本机编号传给通用检查。
  co_return co_await checkOnServer(txn, inodeId, nodeId_);
}

// 将缓存与事务版本对齐后再判断指定节点的归属。
CoTryTask<std::pair<bool, kv::Versionstamp>> Distributor::checkOnServer(kv::IReadWriteTransaction &txn,
                                                                        InodeId inodeId,
                                                                        flat::NodeId nodeId) {
  // 先快照读版本键，缓存命中可省去整张名单的读取。
  auto versionstamp = co_await loadVersion(txn, true);
  // 版本未知时不能用本地选路代替事务核验。
  CO_RETURN_ON_ERROR(versionstamp);

  // 加读锁同时观察版本和对应名单。
  auto rlock = latest_.rlock();
  // 事务看到了更新的成员变更，必须加载新名单。
  if (*versionstamp > rlock->versionstamp) {
    // 等待数据库前释放读锁，加载路径可能申请同一把写锁。
    rlock.unlock();
    // 在原事务中快照加载名单，失败直接交还批处理。
    CO_RETURN_ON_ERROR(co_await loadServerMap(txn, false, true));
    // 重新加锁观察实际发布的版本，等待期间其他任务也可能刷新缓存。
    rlock = latest_.rlock();
  }

  // 加载成功后缓存至少应追上事务版本，仍落后视为内部错误。
  XLOGF_IF(FATAL, *versionstamp > rlock->versionstamp, "{} > {}", FMT_KEY(*versionstamp), FMT_KEY(rlock->versionstamp));
  // 缓存领先时已没有与旧事务匹配的历史名单。
  if (*versionstamp < rlock->versionstamp) {
    XLOGF(WARN, "version {} < {}, need retry", FMT_KEY(*versionstamp), FMT_KEY(rlock->versionstamp));
    // 报告事务过旧，交由外层按策略重试。
    co_return makeError(TransactionCode::kTooOld, "distributor versionstamp changed");
  }

  // 版本一致才用与入口相同的权重算法选出负责人。
  auto server = Weight::select(rlock->active, inodeId);
  // 归属不符时 cachedDataSync 放弃缓存命中，BatchedOp::run 则返回 kBusy。
  co_return std::pair(server == nodeId, *versionstamp);
}

// 给不能跨越成员变更提交的写事务补上冲突检查。
CoTryTask<void> Distributor::fence(kv::IReadWriteTransaction &txn) {
  // 例如发布尾块长度要清除延迟标志，若成员先变更，旧节点的提交就必须冲突。
  co_return co_await txn.addReadConflict(kv::kMetadataVersionKey);
}

// 把数据库值转成可比较的定长版本戳。
CoTryTask<kv::Versionstamp> Distributor::loadVersion(kv::IReadOnlyTransaction &txn, bool snapshot) {
  // 快照读用于归属检查，普通读让更新事务检测并发改表。
  auto loaded = co_await (snapshot ? txn.snapshotGet(kv::kMetadataVersionKey) : txn.get(kv::kMetadataVersionKey));
  // 仅在读取成功时解释可选值，保留底层读取错误。
  co_return loaded.then([](auto &value) {
    // 首次建表前允许版本键不存在。
    if (!value.has_value()) {
      // 缺键时使用与初始缓存相同的全零版本。
      return kv::Versionstamp{0};
    }

    // 为版本戳准备定长副本。
    auto version = kv::Versionstamp{0};
    // 长度不符视为格式约束被破坏，不能按预期宽度拷贝。
    XLOGF_IF(FATAL,
             value->size() != version.size(),
             "kMetadataVersionKey -> value {}, size not match",
             FMT_KEY(*value));
    // 复制全部字节，使版本独立于读取结果的生命周期。
    memcpy(version.data(), value->data(), version.size());
    return version;
  });
}

// 为名单变更登记由数据库生成的提交版本。
CoTryTask<void> Distributor::updateVersion(kv::IReadWriteTransaction &txn) {
  // 预留完整版本戳的空间，零值仅作占位。
  std::array<char, sizeof(kv::Versionstamp)> buf{0};
  // 从值的第零字节填入提交版本，此处尚未提交事务。
  co_return co_await txn.setVersionstampedValue(kv::kMetadataVersionKey, {buf.data(), buf.size()}, 0);
}

// 在一个读版本下加载成员视图，返回事务副本并尝试推进缓存。
CoTryTask<Distributor::LatestServerMap> Distributor::loadServerMap(kv::IReadOnlyTransaction &txn,
                                                                   bool update,
                                                                   bool snapshot) {
  // 先取与名单配对的成员版本。
  auto versionstamp = co_await loadVersion(txn, snapshot);
  // 版本读取失败时不能发布无法比较的名单。
  CO_RETURN_ON_ERROR(versionstamp);

  // The map only changes together with the version, so a fence on the version covers it too.
  // 名单沿用版本键的读模式，普通读能检测并发更新。
  auto load = co_await (snapshot ? txn.snapshotGet(kMapKey) : txn.get(kMapKey));
  // 区分读取失败与读取成功但尚未建表。
  CO_RETURN_ON_ERROR(load);
  // 本机已改表后再发现名单键缺失属于异常。
  XLOGF_IF(DFATAL,
           (!load->has_value() && updated_ != 0),
           "{} distributor server map not found, shouldn't happen",
           nodeId_);

  // 从空名单开始以支持首次启动。
  ServerMap map;
  // 仅对存在的名单值执行解码。
  if (load->has_value()) {
    // 还原持久化的节点向量。
    auto des = serde::deserialize(map, **load);
    // 解析失败不能把损坏的名单当作空集。
    if (des.hasError()) {
      XLOGF(DFATAL, "Failed to deserializa server map, {}", des.error());
      // 返回元数据不一致错误，阻止基于坏数据生成新名单。
      co_return makeError(MetaCode::kInconsistent, "Invalid distributor server map");
    }
  } else {
    // 初次缺键时保留空向量，更新路径可据此加入本机。
    XLOGF(INFO, "server map not found");
  }

  // 短暂持读锁筛掉不可能推进缓存的版本。
  if (*versionstamp <= latest_.rlock()->versionstamp) {
    // 即使缓存已更新也交还事务原视图，由调用方判断是否过旧。
    co_return LatestServerMap{map, *versionstamp};
  }

  {
    // 写锁覆盖版本复查和整个视图的替换。
    auto wlock = latest_.wlock();
    // 两次加锁之间可能已有其他加载者发布更高版本。
    if (*versionstamp > wlock->versionstamp) {
      XLOGF(INFO,
            "{} get new server map: {}, versionstamp: {}, update {}",
            nodeId_,
            map,
            FMT_KEY(*versionstamp),
            update);
      // 一次替换名单和版本，避免读者看到错配的数据。
      *wlock = {map, *versionstamp};
    }
  }

  // 解锁后仍返回本次读取的副本，不追随缓存后续变化。
  co_return LatestServerMap{map, *versionstamp};
}

// 在调用者事务中成对登记名单和版本变更。
CoTryTask<void> Distributor::updateServerMap(kv::IReadWriteTransaction &txn, const Distributor::ServerMap &map) {
  XLOGF(INFO, "{} try set new server map: {}", nodeId_, map);
  // 在提交前计入写入尝试，失败也会留下计数。
  setMapCounter.addSample(1);
  // 选用全局名单键，区别于各节点的心跳键。
  auto key = kMapKey;
  // 仅编码候选集合，版本由数据库另行生成。
  auto value = serde::serialize(map);
  // 名单写入登记失败时终止本次尝试。
  CO_RETURN_ON_ERROR(co_await txn.set(key, value));
  // 同步更新版本键，让归属检查和提交冲突检查都能发现改表。
  CO_RETURN_ON_ERROR(co_await updateVersion(txn));

  // 两项写入均已登记，实际提交由外层负责。
  co_return Void{};
}

// 将心跳维护拆成可重试事务和改表后的新事务回读。
CoTryTask<void> Distributor::update(bool exit) {
  // 最多进行十轮名单更新与回读，每轮内部的事务重试另计。
  for (size_t i = 0; i < 10; i++) {
    // 每轮重新取得默认的十次事务重试额度，提交结果未知时也要由策略判定能否重放。
    auto strategy = kv::FDBRetryStrategy();
    // 包装器在回调成功后提交，失败时按策略决定是否重跑回调。
    auto result = co_await kv::WithTransaction<kv::FDBRetryStrategy>(strategy).run(
        // 新事务可以读到上一轮提交时生成的版本戳。
        kvEngine_->createReadWriteTransaction(),
        // 每次重试沿用相同的退场意图，回调报告是否改表。
        [&](kv::IReadWriteTransaction &txn) -> CoTryTask<bool> { co_return co_await update(txn, exit); });
    XLOGF_IF(ERR, result.hasError(), "{} update failed, error {}", nodeId_, result.error());
    // 事务最终失败就结束维护，不继续执行改表回读。
    CO_RETURN_ON_ERROR(result);

    // if update generate a new map, we need update again to load it.
    // 提交成功后才根据回调结果判断是否需要再读。
    auto newMap = *result;
    XLOGF(INFO, "{} updated map, new {}, exit {}", nodeId_, newMap, exit);
    // 名单未改时刷新已完成，退出时也无须更新本地缓存。
    if (!newMap || exit) {
      co_return Void{};
    }

    // 计数只记录已确认的改表，缓存可能仍是旧名单，尚有轮次时再用新事务回读。
    updated_.fetch_add(1);
  }

  XLOGF(CRITICAL, "{} update not finished after too many times", nodeId_);
  // 十轮都发生改表仍需回读时返回繁忙，已提交的变更不会撤销。
  co_return makeError(MetaCode::kBusy, "update not finished after too many times");
}

// 结合事务名单与本机观察到的心跳变化，计算本轮成员增删。
CoTryTask<bool> Distributor::update(kv::IReadWriteTransaction &txn, bool exit) {
  XLOGF(INFO, "{} update, exit {}", nodeId_, exit);
  // 普通读把名单和版本纳入冲突检测，避免并发改表互相覆盖。
  auto current = co_await loadServerMap(txn, true, false);
  // 旧名单不可用时停止计算，避免丢掉其他成员。
  CO_RETURN_ON_ERROR(current);
  // 扫描前固定比较时刻，扫描耗时不计入本轮超时判断。
  auto startCheck = SteadyClock::now();

  {
    // 读锁仅覆盖本地视图核对，在异步扫描前释放。
    auto rlock = latest_.rlock();
    // 加载已尝试推进缓存，事务版本不应仍领先。
    XLOGF_IF(FATAL,
             current->versionstamp > rlock->versionstamp,
             "{} > {}",
             FMT_KEY(current->versionstamp),
             FMT_KEY(rlock->versionstamp));
    // 前台核验可能已经把缓存推进到更高版本。
    if (current->versionstamp < rlock->versionstamp) {
      XLOGF(WARN, "version {} < {}, need retry", FMT_KEY(current->versionstamp), FMT_KEY(rlock->versionstamp));
      // 放弃旧视图，让事务包装器按策略重试。
      co_return makeError(TransactionCode::kTooOld, "distributor versionstamp changed");
    } else {
      // 相同版本应对应内容及顺序都相同的节点向量。
      XLOGF_IF(DFATAL,
               current->active != rlock->active,
               "versionstamp {}, {} != {}",
               FMT_KEY(current->versionstamp),
               fmt::join(current->active.begin(), current->active.end(), ","),
               fmt::join(rlock->active.begin(), rlock->active.end(), ","));
    }
  }

  // 不限条数地快照扫描，避免所有节点的周期心跳都引入读冲突。
  auto opts = kv::TransactionHelper::ListByPrefixOptions().withSnapshot(true).withInclusive(false).withLimit(0);
  // 连字符限定心跳键范围，排除仅由前缀构成的名单键。
  auto result = co_await kv::TransactionHelper::listByPrefix(txn, fmt::format("{}-", kPrefix), opts);
  // 扫描失败时不依据残缺信息判定节点离线。
  CO_RETURN_ON_ERROR(result);

  // 汇总本轮要排除的节点，暂不改动持久化名单。
  std::set<flat::NodeId> dead;
  // 独占观察历史完成刷新和判超时，本机计时记录不随数据库事务回滚。
  servers_.withWLock([&](auto &servers) {
    // 单独记录是否见到本机心跳，用于改表后的完整性检查。
    bool self = false;
    // 逐个比较节点最近提交的心跳值和本机上次观察值。
    for (auto &[key, versionstamp] : *result) {
      // 从键中识别心跳发送者。
      auto nodeId = PerServerKey::unpack(key);
      // 无效编号不能进入存活记录。
      if (!nodeId) {
        XLOGF(DFATAL, "Failed to unpack key {}", key);
        // 跳过坏键，继续检查其他心跳。
        continue;
      // 本机即使准备退场也会在扫描结束后写心跳。
      } else if (nodeId == nodeId_) {
        // 记下扫描时本机已有心跳键。
        self = true;
        // 跳过对端计时逻辑，避免按自己的心跳判断自身失联。
        continue;
      }
      // 首次发现或值发生变化才重置计时，重复读到旧值不续期。
      if (!servers.contains(nodeId) || servers[nodeId].versionstamp != versionstamp) {
        XLOGF(INFO,
              "{} found {} alive, prev {}, curr {}",
              nodeId_,
              nodeId,
              FMT_KEY(servers[nodeId].versionstamp),
              FMT_KEY(versionstamp));
        // 同时保存心跳值和本机观察时刻，供后续轮次比较。
        servers[nodeId] = {versionstamp, SteadyClock::now()};
      }
    }
    // 运行中成功改表时应已同时提交过本机心跳。
    XLOGF_IF(DFATAL, (updated_ != 0 && !self), "self {} not found!!!", nodeId_);

    // 每轮对所有节点采用同一超时时限。
    auto timeout = config_.timeout();
    // 只检查当前活动成员，历史心跳键本身不能让节点重新加入。
    for (auto nodeId : current->active) {
      // 从未见过心跳时下标访问会插入默认时间点，缺键本身不会从本轮开始计时。
      auto state = servers[nodeId];
      // 排除自身，最后变化时刻加时限严格早于扫描起点才算超时。
      if (nodeId != nodeId_ && state.lastUpdate + timeout < startCheck) {
        XLOGF(CRITICAL, "{} mark {} as dead, not update in {}", nodeId_, nodeId, timeout);
        // 只标记待剔除成员，保留其心跳键及观察历史。
        dead.emplace(nodeId);
      }
    }
  });

  // 释放历史记录锁后准备本机专属心跳键。
  auto key = PerServerKey::pack(nodeId_);
  // 为心跳值预留数据库版本戳空间。
  std::array<char, sizeof(kv::Versionstamp)> buf{0};
  // 即使退场也登记本机心跳，是否参与选路由名单决定。
  CO_RETURN_ON_ERROR(co_await txn.setVersionstampedValue(key, {buf.data(), buf.size()}, 0));

  // 默认只写心跳，不触碰全局成员版本。
  bool update = false;
  // 正常运行且名单缺少本机时需要加入。
  if (!exit && std::find(current->active.begin(), current->active.end(), nodeId_) == current->active.end()) {
    XLOGF(INFO, "{} not in server map, create a new map", nodeId_);
    // 标记改表，稍后统一合并本机加入和对端退出。
    update = true;
  }
  // 任一超时成员都需要从名单中剔除。
  if (!dead.empty()) {
    XLOGF(INFO, "{} found dead servers {}, create a new map", nodeId_, fmt::join(dead.begin(), dead.end(), ","));
    // 请求重算名单，即使本机已在表中。
    update = true;
  }
  // 退场时即使本机本就不在表中也会安排写入。
  if (exit) {
    XLOGF(INFO, "{} exiting, create a new map", nodeId_);
    // 将本机并入排除集合以复用下方过滤逻辑。
    dead.insert(nodeId_);
    // 强制发布退场后的成员视图。
    update = true;
  }

  // 没有成员变化就跳过序列化和版本更新。
  if (!update) {
    // false 只表示未改表，WithTransaction 仍须提交本机心跳才能交回这个值。
    co_return false;
  }

  // 有序集合同时负责去重和稳定节点顺序。
  std::set<flat::NodeId> active;
  // 从前面已成功加载的事务视图继承成员。
  if (current) {
    // 逐个筛选旧成员，不从历史心跳中添加其他节点。
    for (auto node : current->active) {
      // 过滤超时对端和主动退场的本机。
      if (!dead.contains(node)) {
        // 保留仍可参与权重比较的节点。
        active.insert(node);
      }
    }
  }
  // 只有非退场流程才确保本机在名单中。
  if (!exit) {
    // 已有本机时集合插入不会产生重复项。
    active.insert(nodeId_);
  }
  // 将有序集合转成持久化结构所需的向量。
  ServerMap map{std::vector<flat::NodeId>(active.begin(), active.end())};
  // 同时登记名单和成员版本写入，失败交还事务包装器。
  CO_RETURN_ON_ERROR(co_await updateServerMap(txn, map));
  // 通知外层本轮改了名单，正常运行时提交后还要回读。
  co_return true;
}

}  // namespace hf3fs::meta::server
