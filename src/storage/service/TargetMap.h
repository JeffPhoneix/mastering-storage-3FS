#pragma once

#include <atomic>
#include <chrono>
#include <common/utils/RobinHood.h>
#include <folly/CancellationToken.h>
#include <folly/concurrency/AtomicSharedPtr.h>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "client/mgmtd/RoutingInfo.h"
#include "common/serde/Serde.h"
#include "common/utils/ConstructLog.h"
#include "common/utils/Coroutine.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/NodeInfo.h"
#include "fbs/mgmtd/TargetInfo.h"
#include "fbs/storage/Common.h"
#include "storage/store/StorageTarget.h"

namespace hf3fs::test {
// 测试辅助类型通过友元访问快照内部索引。
struct TargetMapHelper;
}

namespace hf3fs::storage {

// 暂存下线瞬间的值，等新快照发布成功后再上报，避免引用已替换的目标。
struct TargetOfflineEvent {
  // 自持原因字符串，供事件详情和指标标签共用。
  std::string reason;
  // 标识发生状态变化的本地副本。
  TargetId targetId;
  // 优先记录活动链，尚未建立映射时取目标配置中的链号。
  ChainId chainId;
  // 取自活动路由，缺少活动链时保留默认版本。
  ChainVer chainVersion;
  // 本机磁盘下标，用于关联同盘故障。
  uint32_t diskIndex;
  // 保存目标目录全路径，上报时另取父目录作为磁盘路径。
  Path path;
  // 保存切换到离线前的本地状态，便于区分同步中断与已就绪副本下线。
  flat::LocalTargetState previousLocalState;
  // 记录触发下线时看到的公开状态，可能与本地状态不同。
  flat::PublicTargetState publicState;
};

// 一份快照同时保存本机目标、链索引和转发信息，发布后由请求只读共享。
class TargetMap {
 public:
  // [observers] clone current map.
  // 复制索引和目标记录，底层存储对象与不可变链路由仍由新旧快照共享。
  std::shared_ptr<TargetMap> clone() const { return std::make_shared<TargetMap>(*this); }

  // [observers] get target id by chain id.
  // 只解析链到本地目标的映射，缺失时报路由错误。
  Result<TargetId> getTargetId(ChainId chainId) const;
  // 等待者用空值识别链映射或目标消失，查询不要求目标在线。
  std::optional<ChainVer> getChainVersion(ChainId chainId) const;

  // [observers] get target by target id.
  // 按编号借用快照内的记录，管理操作也能查到离线目标。
  Result<const Target *> getTarget(TargetId targetId) const;

  // 链内更新要求精确匹配，客户端写可接受旧请求，忽略版本时也允许请求版本领先。
  enum class VersionCheck { Exact, AllowOlderRequest, Ignore };

  // The returned target is available and lives as long as this snapshot. A newer request
  // requires a refresh. Accepting an older request also signals a refresh to its caller.
  // 调用者先将刷新标志置假，返回错误时也要检查该标志，成功后须持有快照才能继续使用目标指针。
  Result<const Target *> getByChainId(VersionedChainId vChainId,
                                      VersionCheck check,
                                      bool *needsRefresh = nullptr) const;
  // 传 true 跳过双向版本比较，传 false 时仅请求版本领先才提示本机刷新。
  Result<const Target *> getByChainId(VersionedChainId vChainId,
                                      bool allowOutdatedChainVer,
                                      bool *localStale = nullptr) const {
    // 两种模式都检查本地状态、存储实例和公开状态。
    return getByChainId(vChainId, allowOutdatedChainVer ? VersionCheck::Ignore : VersionCheck::Exact, localStale);
  }

  // [observers]
  // 返回整张只读目标表的引用，心跳和管理查询据此遍历同一代记录。
  auto &getTargets() const { return targets_; }

  // [observers]
  // ResyncWorker 或接管重同步的 VerifyWorker 据此为紧邻后继处于同步状态的链安排任务。
  auto &syncingChains() const { return syncingChains_; }

  // [modifiers] add a new target.
  // 注册已加载的存储对象，替换同号离线记录前须等旧实例释放。
  Result<Void> addStorageTarget(const std::shared_ptr<StorageTarget> &storageTarget);

  // [modifiers] get target by target id.
  // 只在可写副本中借用目标，后续改动哈希表时不能假定地址稳定。
  Result<Target *> getMutableTarget(TargetId targetId);

  // [modifiers] sync receive is started.
  // 接收完成时按原链版本确认目标仍可用，再将本地状态推进到已同步。
  Result<Void> syncReceiveDone(VersionedChainId vChainId);

  // [modifiers] update by routing info.
  // 启动检查可在私有副本上试用管理路由，并关闭链首尾变更日志。
  Result<Void> updateRouting(std::shared_ptr<hf3fs::client::RoutingInfo> r, bool log = true);
  // 重建本机链视图，可选收集下线事件，失败时调用者应丢弃整个副本。
  Result<Void> updateRouting(std::shared_ptr<hf3fs::client::RoutingInfo> r,
                             bool log,
                             std::vector<TargetOfflineEvent> *offlineEvents);

  // [modifiers] set target as offline.
  // 仅删除本地目标记录，磁盘清理由存储管理层先执行。
  Result<Void> removeTarget(TargetId targetId);

  // [modifiers] set target as offline.
  // 标记用户主动下线，阻止检查线程自动重载。
  Result<Void> offlineTarget(TargetId targetId);
  // 仅在首次转为离线时向可选容器追加事件。
  Result<Void> offlineTarget(TargetId targetId, std::vector<TargetOfflineEvent> *offlineEvents);

  // [modifiers] set targets in path as offline.
  // 空路径表示停服，非空路径按磁盘目录匹配。
  Result<Void> offlineTargets(const Path &path);
  // 允许磁盘检查或读写路径提供具体故障原因并收集事件。
  Result<Void> offlineTargets(const Path &path,
                              std::string_view reason,
                              std::vector<TargetOfflineEvent> *offlineEvents);

  // 解除手动下线，只有从禁用转为启用时才能新指定重载要写入的链号。
  Result<Void> enableTarget(TargetId targetId, std::optional<ChainId> chainId);

  // [modifiers] reject create chunk for targets in path.
  // 按磁盘或目标路径分别设置低空间提示和禁止新建块标志。
  Result<Void> updateDiskState(const Path &path, bool lowSpace, bool rejectCreateChunk);

  // [modifiers] update target/disk state in batch.
  // 按目标完整路径批量应用二元组，第一项表示低空间，第二项表示拒绝建块。
  Result<Void> batchUpdateDiskState(const robin_hood::unordered_map<Path, std::pair<bool, bool>> &state);

  // [modifiers] update last verify time of target.
  // 用当前协调世界时记录该目标完成校验的时刻。
  Result<Void> completeVerification(TargetId targetId);

  // update local state.
  // 只推导通用本地状态变化，同步中断等依赖旧公开状态的情况由调用方补判。
  static hf3fs::flat::LocalTargetState updateLocalState(hf3fs::flat::LocalTargetState localState,
                                                        hf3fs::flat::PublicTargetState publicState);

 private:
  // The chain state of a local target before an update replaces it.
  // 重建链关系前保留比较所需的旧值，避免重置后丢失角色变化。
  struct PreviousChainState {
    // 链号和版本均相同时可复用这份只读成员列表。
    std::shared_ptr<const ChainRouting> chainRouting;
    // 旧公开状态决定是否触发同步中断或最后服务副本恢复。
    flat::PublicTargetState publicState;
    // 与新角色对比以识别链首交接。
    bool isHead;
    // 与新角色对比以识别链尾交接。
    bool isTail;
  };
  // 清空派生的版本、角色和地址，保留存储对象与本地状态。
  static PreviousChainState resetChainState(Target &target);

  // 经目标位置和节点缓存两次查找，任一缺失都无法建立转发后继。
  Result<const flat::NodeInfo *> getSuccessorNodeInfo(TargetId targetId) const;
  // Find the local member and resolve the successor before cloning the map for a peer update.
  // 预检对端版本、状态迁移和后继位置，成功返回本地成员的零基下标。
  Result<size_t> checkChainRouting(const ChainRouting &routing) const;
  // 使用已校验的成员下标替换单条链，保留其他链的映射。
  Result<Void> installChainRouting(const ChainRouting &routing, size_t localIndex);

  // Move the local target at `it` to a version of its chain. Routing snapshots and chain routing
  // from a peer share these transitions: `snapshot` is null for the latter.
  // 按成员顺序重建本地角色和后继，快照为空时从成员与位置缓存取信息。
  Result<Void> updateChain(VersionedChainId vChainId,
                           const std::vector<flat::ChainTargetInfo> &members,
                           std::vector<flat::ChainTargetInfo>::const_iterator it,
                           const flat::RoutingInfo *snapshot,
                           const PreviousChainState &previous,
                           bool log,
                           std::vector<TargetOfflineEvent> *offlineEvents);

  // 允许测试辅助类型检查派生索引。
  friend struct test::TargetMapHelper;
  // 发布器持写锁预检对端路由，再在副本上安装。
  friend class AtomicallyTargetMap;
  // 按目标编号持有本机记录，离线记录也保留路径和重载条件。
  robin_hood::unordered_map<TargetId, Target> targets_;
  // 只随管理快照推进，跟随对端单链路由不改变此值，零值允许再次应用同版快照。
  flat::RoutingInfoVersion routingInfoVersion_;
  // 每条已映射的链指向一个本地目标编号，查询还须回查目标表。
  robin_hood::unordered_map<ChainId, TargetId> chainToTarget_;
  // Chain routing from peers that is newer than the last routing snapshot.
  // 对端领先的单链版本暂存至管理快照追平该链或删链。
  robin_hood::unordered_map<ChainId, std::shared_ptr<const ChainRouting>> carriedChains_;
  // 整表重建时清空同步候选，安装对端单链时只删除该目标原活动版本的登记。
  std::vector<VersionedChainId> syncingChains_;
  // 按目标编号缓存禁用值及决定时间，目标尚未加载时也能接收更新。
  robin_hood::unordered_map<TargetId, std::pair<bool, UtcTime>> disabledMap_;  // <disabled, disabledTimestamp>
  // 缓存本机所在链各成员的节点编号，供缺少位置表的对端路由复用。
  robin_hood::unordered_map<TargetId, flat::NodeId> targetNodeIds_;
  // 按节点编号保留具有可用服务地址的节点资料，跨快照沿用。
  robin_hood::unordered_map<flat::NodeId, flat::NodeInfo> nodeInfos_;
};

// 写者串行修改副本并原子发布，读者持有旧快照即可继续使用其中的目标。
class AtomicallyTargetMap {
 public:
  // [observers] get a snapshot of target map.
  // 原子取得当前快照的共享所有权，停服释放后可能为空。
  auto snapshot() const { return targetMap_.load(); }

  // [observers] get target by chain id.
  // 返回指向目标的别名共享指针，让整个快照随请求存活。
  Result<std::shared_ptr<const Target>> getByChainId(VersionedChainId vChainId,
                                                     bool allowOutdatedChainVer = false) const;

  // The caller holds the snapshot for the lifetime of the returned target.
  // 批量读可传入固定快照，所有返回的裸指针都受该快照寿命限制。
  Result<const Target *> getByChainId(const std::shared_ptr<const TargetMap> &map,
                                      VersionedChainId vChainId,
                                      bool allowOutdatedChainVer = false) const;

  // [observers] get target by its id.
  // 管理请求按编号持有目标，跳过链版本和服务状态校验。
  Result<std::shared_ptr<const Target>> getByTargetId(TargetId targetId) const;

  // Return when this chain changes version, disappears, or the deadline expires.
  // 转发协程等待指定链换版、消失或到达单调时钟截止点，也可被父任务取消。
  CoTask<void> waitForChainVersionChange(VersionedChainId observed, std::chrono::steady_clock::time_point deadline);

  // [modifiers] set update callback.
  // 发布后和重新采样容量时都同步重建心跳载荷，回调完成不代表心跳已送达。
  void setUpdateCallback(auto &&func) {
    // 与发布和容量刷新共用写锁，替换时等待正在执行的回调结束。
    auto lock = std::unique_lock(mutex_);
    // 将可调用对象保存到发布器，后续更新无需调用者再次传入。
    updateCallback_ = std::forward<decltype(func)>(func);
  }

  // [modifiers] set a callback invoked (at most once concurrently) when getByChainId detects
  // that a request's chainVer exceeds the local target's version, meaning local routing info
  // is stale. The callback is responsible for de-duplication and triggering a fast refresh.
  // 组件在启动时注册，查询路径未加写锁，并发调用的合并交给管理客户端。
  void setOnStaleRoutingInfo(std::function<void()> cb) { onStaleRoutingInfo_ = std::move(cb); }

  // [modifiers] add a target.
  // 发布新加载的目标，重载可能重置原先可见的链版本。
  Result<Void> addStorageTarget(std::shared_ptr<StorageTarget> storageTarget);

  // [modifiers] sync receive is done.
  // 可传入请求上下文，在取得写锁后拒绝已过期的同步完成通知。
  Result<Void> syncReceiveDone(VersionedChainId vChainId, const serde::CallContext *ctx = nullptr);

  // [modifiers] update by routing info.
  // 发布管理路由并在成功后上报这次更新产生的下线事件。
  Result<Void> updateRouting(std::shared_ptr<hf3fs::client::RoutingInfo> r);

  // [modifiers] follow a newer version of a locally hosted chain as described by a storage peer.
  // 只跟随本机已有链的更新版本，重复或已落后的输入按成功返回。
  Result<Void> updateChainRouting(const ChainRouting &routing);

  // [modifiers] set target as offline.
  // 从新快照移除目标并通知等待者复查链是否消失。
  Result<Void> removeTarget(TargetId targetId);

  // [modifiers] set target as offline.
  // 按目标编号发布手动下线，提供上下文时在修改前复查请求期限。
  Result<Void> offlineTarget(TargetId targetId, const serde::CallContext *ctx = nullptr);

  // [modifiers] set targets in path as offline.
  // 使用默认磁盘故障原因，空路径仍按停服处理。
  Result<Void> offlineTargets(const Path &path);
  // 将同盘受影响目标的状态一起发布，再逐个上报下线事件。
  Result<Void> offlineTargets(const Path &path, std::string_view reason);

  // 成功只表示启用意图已发布，是否就绪由启用请求轮询快照判断。
  Result<Void> enableTarget(TargetId targetId, std::optional<ChainId> chainId);

  // [modifiers] reject create chunk for targets in path.
  // 将指定路径的两项空间状态放进同一份新快照。
  Result<Void> updateDiskState(const Path &path, bool lowSpace, bool rejectCreateChunk);

  // [modifiers] update target/disk state in batch.
  // 一次发布多目标的空间检查结果，未提供的路径维持旧值。
  Result<Void> batchUpdateDiskState(const robin_hood::unordered_map<Path, std::pair<bool, bool>> &state);

  // [modifiers] update last verify time of target.
  // 发布单个目标的校验完成时间，不改变链版本。
  Result<Void> completeVerification(TargetId targetId);

  // [modifiers] update target used size.
  // 重新采集心跳中的容量信息，无需复制路由。
  void updateTargetUsedSize();

  // [modifiers] release target map.
  // 停服时先停止请求池再清空入口，已有快照仍有效，依赖非空快照的接口不能再调用。
  void release() { targetMap_.store(nullptr); }

 protected:
  // [modifiers] update target map atomically.
  // 修改返回错误就放弃副本，只有标记为可能换版的成功发布才通知等待者复查。
  Result<Void> updateTargetMap(auto &&updateFunc, bool chainVersionsMayChange = false);
  // 接管调用方已有的写锁，使对端路由预检和安装之间无需重新竞争锁。
  Result<Void> updateTargetMapLocked(std::unique_lock<std::mutex> lock, auto &&updateFunc, bool chainVersionsMayChange);

 private:
  // 允许测试辅助类型查看发布器内部状态。
  friend struct test::TargetMapHelper;
  // 跟踪发布器对象的构造与析构，区别于单次快照替换。
  ConstructLog<"storage::AtomicallyTargetMap"> constructLog_;
  // 串行化写入、回调替换和心跳重采样，读快照无需取得这把锁。
  std::mutex mutex_;  // for update operation.
  // 写锁内执行的发布回调，默认空操作，回调不得重入需同一锁的接口。
  std::function<void(const TargetMap &)> updateCallback_ = [](auto) {};
  // 初始发布空表，原子替换共享指针使读者一次取得完整视图。
  folly::atomic_shared_ptr<const TargetMap> targetMap_{std::make_shared<const TargetMap>()};
  // 保护等待者取令牌与发布者移走通知源，协程休眠期间不持锁。
  std::mutex publicationMutex_;
  // 同一轮等待者共享取消源，首次订阅时创建，发布后移出并触发。
  folly::CancellationSource publication_{folly::CancellationSource::invalid()};
  // When set, called (at most once concurrently) when a request's chainVer exceeds the local
  // target's chainVer, signalling that local routing info is stale.
  // 本地版本落后时调度管理路由刷新，调用方仍收到本次查询结果。
  std::function<void()> onStaleRoutingInfo_;
};

}  // namespace hf3fs::storage
