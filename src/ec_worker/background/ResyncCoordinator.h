#pragma once

#include "client/mgmtd/MgmtdClient.h"
#include "client/storage/blob/StorageClientBlobImpl.h"
#include "common/utils/Coroutine.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "ec_worker/service/EcWorkerData.h"
#include "ec_worker/utils/ResyncUtils.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/MgmtdTypes.h"

namespace hf3fs::ec_worker::server {
// 协调器借用工作节点的服务实现，共享其事务、协程池和存储客户端。
struct EcWorkerOperatorImpl;

// 单步返回值只决定下次调度，跨重启的进度另存于链状态。
enum class ResyncAction {
  // 跳过轮间等待，外层复查取消后才决定是否再入队。
  CONTINUE = 0,
  // 本轮结束，由池外的运行循环按配置间隔加随机延时后再调度。
  NEED_SLEEP = 1,
  // 结束这条链的循环，由后台扫描回收协调器。
  TERMINATE = 2,
};

// 把一步交给共享池执行，入队后即使收到取消也要等执行方交回结果。
CoTryTask<ResyncAction> runResyncStep(DynamicCoroutinesPool &pool,
                                      CancellationToken cancel,
                                      CoTryTask<ResyncAction> step);

// 后台扫描按原 EC 链创建协调器，每个实例串行推进该链的检查、重建和换链。
class ResyncCoordinator {
 public:
  // 扫描器只为恰有一个原目标且该目标位于配对存储节点的链创建实例。
  ResyncCoordinator(EcWorkerOperatorImpl *impl,
                    flat::ChainId chainId,
                    flat::CrEcMappingId mappingId,
                    flat::NodeId storageNodeId);

  // 读取已发布的进度并执行一个阶段，错误交给运行循环决定重试时机。
  CoTryTask<ResyncAction> handle();
  // 由后台运行器启动，正常结束或接住取消后发布终止标志。
  CoTask<void> start();
  // 只发出停止请求，调用者仍需等待在途步骤退出。
  void stop();
  // 供扫描器判断能否从按链维护的实例表中移除本对象。
  bool terminated();
  // 只核对映射存在、链存在和首个原目标的节点归属，不检查链是否仍在该映射的表中。
  bool ownsChain() const;

  // 调试构建按检查点替换调用结果，已完成的外部操作不会随之回滚。
  enum class CheckPoint {
    // 保留起始下标，首个路由查询从下一项开始。
    Begin = 0,
    // 模拟按原链编号查不到链。
    GetChainInfo,
    // 模拟原 EC 目标信息缺失。
    GetTargetInfo,
    // 模拟目标所在节点不可查。
    GetNodeInfo,
    // 检查禁用链成员后的错误传播。
    DisableEcTarget,
    // 检查中断编码的批量调用失败路径。
    InterruptEncode,
    // 让选盘结果在创建目标前失效。
    SelectRecoveryDisk,
    // 模拟存储端创建目标后应答失败。
    CreateRecoveryTarget,
    // 模拟管理端建立临时链后应答失败。
    CreateRecoveryChain,
    // 在真正重建的枚举阶段模拟失败，计数扫描不经过此点。
    ListECBlobs,
    // 检查批量重建出错时是否需要重新选盘。
    ReconstructRecoveryTarget,
    // 模拟切换前路由中找不到备份目标。
    GetRecoveryTargetInfo,
    // 检查从临时链摘除目标后的重试路径。
    RemoveFromRecoveryChain,
    // 检查迁移前禁用备份目标失败的路径。
    OfflineRecoveryTarget,
    // 模拟存储端重新启用并改链后返回错误。
    ReenableRecoveryTarget,
    // 模拟管理端把备份目标加入原链后返回错误。
    AddIntoEcChain,
    // 检查指定备份目标为链首后的错误传播。
    RotateLastSrv,
    // 模拟换链完成后刷新客户端路由失败。
    RefreshRoutingInfo,
    // 作为两个检查点数组的长度，不用作有效下标。
    End,
  };

#ifndef NDEBUG
  // 暴露按检查点共享的开关，所有协调器在调用返回后读取它。
  static auto &faultInjectionEnabled() {
    // 每个原子布尔值独立控制一处结果替换。
    static std::array<std::atomic<bool>, (size_t)CheckPoint::End> value;
    // 返回原数组引用以便外部直接开关指定检查点。
    return value;
  }

  // 供调试方区分已触发的模拟失败和未走到的分支。
  static auto &faultInjectionCount() {
    // 不同链可并发命中同一检查点，按下标原子累加。
    static std::array<std::atomic<size_t>, (size_t)CheckPoint::End> counts;
    // 调用者通过引用读取共享计数，无需复制原子对象。
    return counts;
  }
#endif

 protected:
  // 一次调度内保留同一份路由及从中解析出的原链、目标和节点。
  struct ResyncContext {
    // 持有快照直到本步完成，客户端刷新时旧视图仍可用。
    std::shared_ptr<client::RoutingInfo> routingInfo{};
    // 链成员的公开状态和链版本用于判断是否离线及人工标记是否有效。
    flat::ChainInfo ecChainInfo{};
    // 按编号排除备份目标后，原链必须只剩一个原 EC 目标。
    flat::TargetId ecTargetId{};
    // 原目标提供所属节点、磁盘下标和选盘所需的已用容量。
    flat::TargetInfo targetInfo{};
    // 原节点的心跳状态决定是否进入单链离线判定。
    flat::NodeInfo nodeInfo{};
  };

  // 初始化和常规步骤分别重试，轮间退避在池外执行，步骤内的限速等待仍占用执行协程。
  CoTask<void> run();
  // 从共享存储恢复已有进度并尝试校准活动链索引。
  CoTryTask<ResyncAction> initialize();

  // refresh 为真时先等待路由刷新，再从同一视图解析原目标。
  CoTryTask<ResyncContext> prepareContext(bool refresh);

  // 先在同一事务写进度及活动索引，再发布供下轮读取的内存副本。
  CoTryTask<Void> persistData(const EcWorkerChainData &data);

  // 无成员服务且原节点通过心跳和服务比例检查后，人工标记只能豁免离线时长要求。
  CoTryTask<ResyncAction> checkEcChainState(EcWorkerChainData &data, const ResyncContext &ctx);

  // 禁用原链成员并中断关联编码，创建临时单目标链后保存待重建列表。
  CoTryTask<ResyncAction> createRecoveryTarget(EcWorkerChainData &data, const ResyncContext &ctx);
  // 返回是否发现匹配的磁盘报错，查询失败与未发现报错分开传递。
  CoTryTask<bool> recoveryDiskFailed(const EcWorkerChainData &data);

  // 每步至多重建一条 CR 链，提交空列表后还需再调度一步才进入 RECONSTRUCTED。
  CoTryTask<ResyncAction> reconstructRecoveryTarget(EcWorkerChainData &data, const ResyncContext &ctx);

  // 将备份目标迁回原链，刷新后链版本须超过持久化基准，恢复巡检不要求此时已可服务。
  CoTryTask<ResyncAction> enableRecoveryTarget(EcWorkerChainData &data, const ResyncContext &ctx);

 private:
  // 服务实现由外层持有，停服时先等协调器退出再关闭步骤池。
  EcWorkerOperatorImpl *impl_;
  // 原 EC 链号作为进度键，也用于确定每个 Blob 缺失的分片。
  flat::ChainId chainId_;
  // 扫描选中的映射决定 EC 组对应哪一组 CR 链。
  flat::CrEcMappingId mappingId_;
  // 与本工作节点配对的原存储节点，选盘时须避开它。
  flat::NodeId storageNodeId_;
  // 复用服务的 KV 引擎和重试策略读取状态及活动索引。
  ResyncUtils utils_;
  // 共享管理客户端负责读路由、管理链成员和访问人工标记。
  std::shared_ptr<client::MgmtdClient> mgmtdClient_{nullptr};
  // 重建依赖具体 Blob 实现提供的枚举、中断编码和分片恢复接口。
  std::shared_ptr<storage::client::blob::StorageClientBlobImpl> storageClient_{nullptr};
  // 初始未结束，仅在启动协程收尾时置位，供其他线程观察。
  std::atomic<bool> terminated_{false};
  // 每个实例独立发出取消，批量事务和入队后的收尾等待另行屏蔽取消。
  CancellationSource cancel_;
};
}  // namespace hf3fs::ec_worker::server
