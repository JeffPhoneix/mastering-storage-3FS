#pragma once

#include <atomic>
#include <folly/Synchronized.h>
#include <folly/logging/xlog.h>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <regex.h>
#include <string>
#include <vector>

#include "common/app/NodeId.h"
#include "common/kv/IKVEngine.h"
#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/serde/Serde.h"
#include "common/utils/BackgroundRunner.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTime.h"
#include "fbs/meta/Common.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {

// 维护参与元数据批处理的节点名单，供入口选路和事务归属核验共用。
class Distributor {
 public:
  // 心跳发布周期和对端失联时限分别配置。
  struct Config : ConfigBase<Config> {
    // 周期任务在此基准上加随机抖动。
    CONFIG_HOT_UPDATED_ITEM(update_interval, 1_s);
    // 从本机最后观察到心跳变化算起，超过此时长的对端才列入剔除集合。
    CONFIG_HOT_UPDATED_ITEM(timeout, 30_s);
  };

  // 保存节点身份并共享事务引擎，周期任务由服务另行启动。
  Distributor(const Config &config, flat::NodeId nodeId, std::shared_ptr<kv::IKVEngine> kvEngine)
      : config_(config),
        nodeId_(nodeId),
        kvEngine_(kvEngine) {
    // 零号表示没有候选节点，不能用作本机编号。
    XLOGF_IF(FATAL, !nodeId_, "invalid node id {}", nodeId_);
  }

  // 析构也走默认退场流程，即使任务已停止仍会尝试改表。
  ~Distributor() { stopAndJoin(); }

  // 入口用本机编号判断应就地入批还是转发。
  flat::NodeId nodeId() const { return nodeId_; }

  // 先同步尝试注册本机，再调度周期更新。
  void start(CPUExecutorGroup &exec);
  // 等后台任务退出后按参数决定是否主动移除本机。
  void stopAndJoin(bool updateMap = true);

  // 入口按缓存选权重最大的节点，空名单返回零，选路结果不锁定事务归属。
  flat::NodeId getServer(InodeId inodeId);

  // Whether `nodeId` (default: this node) owns `inodeId` at the transaction's read version,
  // and the membership version that says so. Snapshot reads: the check adds nothing to the
  // conflict set, so a commit may still land after a later membership change.
  // 同步和关闭批次用布尔值确认本机归属，用成员版本判断重试能否沿用长度观测。
  CoTryTask<std::pair<bool, kv::Versionstamp>> checkOnServer(kv::IReadWriteTransaction &txn, InodeId inodeId);
  // 事务读到的成员版本落后于缓存时报 kTooOld，同版本但归属不符则成功返回 false。
  CoTryTask<std::pair<bool, kv::Versionstamp>> checkOnServer(kv::IReadWriteTransaction &txn,
                                                             InodeId inodeId,
                                                             flat::NodeId nodeId);
  // Makes the commit fail if the membership changes after the transaction's read version.
  // The version key is served by a single FDB resolver; declare this only where needed.
  // 批次需要在成员变更前提交时另调此接口，单独核验归属不会引入读冲突。
  static CoTryTask<void> fence(kv::IReadWriteTransaction &txn);

 private:
  // 名单和节点心跳共用分发器前缀。
  static constexpr auto kPrefix = kv::toStr(kv::KeyPrefix::MetaDistributor);
  // 名单直接占用前缀本身，心跳另带节点后缀。
  static constexpr auto kMapKey = kPrefix;

  // 持久化结构仅保存候选名单，版本另存。
  struct ServerMap {
    // 生成名单时按编号排序去重，供各节点按相同顺序比较权重。
    SERDE_STRUCT_FIELD(active, std::vector<flat::NodeId>());
  };

  // 将同一事务读出的名单和版本成对传递。
  struct LatestServerMap : ServerMap {
    // 全零为初始版本，缓存只接受更大的版本戳。
    kv::Versionstamp versionstamp{0};
  };

  // 按本机观察记录每个对端的心跳变化。
  struct ServerStatus {
    // 保存心跳键的原始二进制值，用于跨轮比较。
    std::string versionstamp;
    // 本机最后观察到变化的单调时刻，无需同步各节点墙钟。
    SteadyTime lastUpdate;
  };

  // 在节点身份和可按前缀扫描的心跳键之间转换。
  struct PerServerKey {
    // 生成节点每轮重复写入的固定键。
    static std::string pack(flat::NodeId nodeId);
    // 解析失败返回零，扫描方据此跳过坏键。
    static flat::NodeId unpack(std::string_view key);
  };

  // 按参数选择快照读或会引入读冲突的普通读。
  CoTryTask<kv::Versionstamp> loadVersion(kv::IReadOnlyTransaction &txn, bool snapshot);
  // 加载事务视图并尝试推进缓存，更新标志仅用于日志。
  CoTryTask<LatestServerMap> loadServerMap(kv::IReadOnlyTransaction &txn, bool update, bool snapshot);

  // 登记由数据库在提交时填入的版本戳。
  CoTryTask<void> updateVersion(kv::IReadWriteTransaction &txn);
  // 在同一事务内配套写入名单和成员版本。
  CoTryTask<void> updateServerMap(kv::IReadWriteTransaction &txn, const ServerMap &map);

  // 管理事务重试和改表后的回读，退出时无须回读。
  CoTryTask<void> update(bool exit);
  // 一次事务尝试刷新心跳，返回是否安排了改表。
  CoTryTask<bool> update(kv::IReadWriteTransaction &txn, bool exit);

  // 保存周期任务读取的配置副本。
  const Config config_;
  // 本机编号用于心跳键、归属比较及退场过滤。
  flat::NodeId nodeId_;
  // 统计运行中收到改表成功回执的轮数，非零后检查名单和本机心跳是否缺失。
  std::atomic<size_t> updated_{0};
  // 与服务共享数据库引擎，每轮创建独立事务。
  std::shared_ptr<kv::IKVEngine> kvEngine_;
  // 独占调度器，释放前等待借用本对象的回调退出。
  std::unique_ptr<BackgroundRunner> bgRunner_;

  // 读写锁保护版本与名单整体替换，前台核验和后台更新都能推进版本。
  folly::Synchronized<LatestServerMap> latest_;
  // 单独保护按节点保存的观察历史，锁内不等待数据库。
  folly::Synchronized<std::map<flat::NodeId, ServerStatus>> servers_;
};

}  // namespace hf3fs::meta::server
