#pragma once

#include <variant>
#include <vector>

#include "LocalTargetInfo.h"
#include "MgmtdTypes.h"
#include "common/app/AppInfo.h"
#include "common/app/ConfigStatus.h"

namespace hf3fs::flat {
// 元数据服务用独立的载荷类型标识自身，进程地址等资料放在公共字段中。
class MetaHeartbeatInfo : public serde::SerdeHelper<MetaHeartbeatInfo> {
 public:
  // 管理端由此识别元数据节点并查找对应的配置表。
  static constexpr auto kTypeCode = NodeType::META;

  // 元数据心跳没有额外业务字段，以空值占位。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 存储服务在节点级心跳中附带本机各存储目标的状态。
class StorageHeartbeatInfo : public serde::SerdeHelper<StorageHeartbeatInfo> {
 public:
  // 此类型码让管理端进入存储目标校验和更新分支。
  static constexpr auto kTypeCode = NodeType::STORAGE;

  // 同一次上报中目标编号重复或本地状态为 INVALID，管理端会在推进心跳序号前拒绝整次心跳。
  SERDE_STRUCT_FIELD(targets, std::vector<LocalTargetInfo>{});
};

// 非主管理节点向租约持有者发送此载荷，主节点跳过向自身发送。
class MgmtdHeartbeatInfo : public serde::SerdeHelper<MgmtdHeartbeatInfo> {
 public:
  // 标明发送方也是管理节点，便于主节点核对登记角色。
  static constexpr auto kTypeCode = NodeType::MGMTD;

  // 管理租约通过存储层单独维护，这里只需空占位。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 纠删码工作节点通过此载荷报告存活并获取本类型配置。
class EcWorkerHeartbeatInfo : public serde::SerdeHelper<EcWorkerHeartbeatInfo> {
 public:
  // 将工作节点的心跳映射到纠删码服务角色。
  static constexpr auto kTypeCode = NodeType::EC_WORKER;

  // 纠删码任务进度不随这个空载荷传递。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 垃圾回收工作节点用独立载荷参与节点心跳。
class GcWorkerHeartbeatInfo : public serde::SerdeHelper<GcWorkerHeartbeatInfo> {
 public:
  // 使管理端按垃圾回收工作节点的配置版本检查请求。
  static constexpr auto kTypeCode = NodeType::GC_WORKER;

  // 此处无回收任务明细，存活信息由公共心跳提供。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// Shard state is published in the FDB control records, not in heartbeats.
// 元数据缓存目录服务用此心跳登记节点，分片状态通过独立控制记录发布。
class MetaCacheDirectoryHeartbeatInfo : public serde::SerdeHelper<MetaCacheDirectoryHeartbeatInfo> {
 public:
  // 区分目录服务与普通元数据服务，避免混用节点角色。
  static constexpr auto kTypeCode = NodeType::META_CACHE_DIRECTORY;

  // 目录心跳只需标明角色，空字段不承载分片列表。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// MgmtdClient 在同一轮 RPC 重试中复用心跳主体，每次发送前刷新外层请求的 UTC 时间戳。
class HeartbeatInfo : public serde::SerdeHelper<HeartbeatInfo> {
 public:
  // 默认载荷取变体首项，非元数据节点在发送前必须换成自身角色。
  HeartbeatInfo() = default;

  // 管理客户端首次准备心跳时先缓存进程资料，随后再装入最新载荷。
  explicit HeartbeatInfo(FbsAppInfo appInfo)
      // 将进程资料移入心跳对象，后续发送可复用同一份公共字段。
      : app(std::move(appInfo)) {}

  // 用元数据进程资料和元数据载荷一次构造完整心跳。
  HeartbeatInfo(FbsAppInfo appInfo, MetaHeartbeatInfo info)
      : HeartbeatInfo(std::move(appInfo)) {
    // 显式选择元数据分支，让节点类型由传入的载荷确定。
    set(std::move(info));
  }

  // 把存储进程资料和本次采集的目标列表组合成心跳。
  HeartbeatInfo(FbsAppInfo appInfo, StorageHeartbeatInfo info)
      : HeartbeatInfo(std::move(appInfo)) {
    // 转移目标列表的所有权，构造完成后无需保留原载荷。
    set(std::move(info));
  }

  // 管理节点为新主租约建立发送上下文时，用本机资料构造心跳。
  HeartbeatInfo(FbsAppInfo appInfo, MgmtdHeartbeatInfo info)
      : HeartbeatInfo(std::move(appInfo)) {
    // 覆盖默认元数据分支，使接收方按管理节点校验身份。
    set(std::move(info));
  }

  // 将纠删码工作进程的公共资料与角色载荷配对。
  HeartbeatInfo(FbsAppInfo appInfo, EcWorkerHeartbeatInfo info)
      : HeartbeatInfo(std::move(appInfo)) {
    // 安装纠删码分支，后续类型查询返回对应工作节点类型。
    set(std::move(info));
  }

  // 为垃圾回收工作进程初始化公共资料和专用载荷。
  HeartbeatInfo(FbsAppInfo appInfo, GcWorkerHeartbeatInfo info)
      : HeartbeatInfo(std::move(appInfo)) {
    // 选中垃圾回收分支，避免把空载荷误判成其他角色。
    set(std::move(info));
  }

  // 以目录进程资料构造用于节点登记和保活的心跳。
  HeartbeatInfo(FbsAppInfo appInfo, MetaCacheDirectoryHeartbeatInfo info)
      : HeartbeatInfo(std::move(appInfo)) {
    // 选用目录分支，管理端据此查目录服务配置。
    set(std::move(info));
  }

  // 从当前载荷推导节点角色，供心跳入口核对已登记类型。
  NodeType type() const {
    // 只访问当前生效的变体分支，不依赖分支下标与节点枚举的数值关系。
    return std::visit(
        [](auto &&v) {
          // 去掉访问参数的引用和常量限定，取得声明类型码的载荷类。
          using T = std::decay_t<decltype(v)>;
          // 返回该类绑定的节点枚举值，即使载荷只有空字段也能区分角色。
          return T::kTypeCode;
        },
        info_);
  }

  // 取得可写的元数据载荷，调用前须确认当前分支，类型不符会触发变体访问异常。
  MetaHeartbeatInfo &asMeta() { return std::get<MetaHeartbeatInfo>(info_); }

  // 只读借用元数据分支，切换载荷后不能继续沿用原引用。
  const MetaHeartbeatInfo &asMeta() const { return std::get<MetaHeartbeatInfo>(info_); }

  // 在存储分支上就地修改目标列表，访问本身不会切换节点类型。
  StorageHeartbeatInfo &asStorage() { return std::get<StorageHeartbeatInfo>(info_); }

  // 管理端确认类型为存储后借用目标列表，供逐项校验和路由更新。
  const StorageHeartbeatInfo &asStorage() const { return std::get<StorageHeartbeatInfo>(info_); }

  // 取得当前管理节点分支的可写引用，要求已经装入管理节点载荷。
  MgmtdHeartbeatInfo &asMgmtd() { return std::get<MgmtdHeartbeatInfo>(info_); }

  // 在管理节点分支上只读访问载荷，返回引用依附于当前心跳对象。
  const MgmtdHeartbeatInfo &asMgmtd() const { return std::get<MgmtdHeartbeatInfo>(info_); }

  // 借用纠删码工作节点的可写载荷，其他分支需先调用对应设置接口。
  EcWorkerHeartbeatInfo &asEcWorker() { return std::get<EcWorkerHeartbeatInfo>(info_); }

  // 只读访问纠删码分支，调用方须先确认工作节点类型。
  const EcWorkerHeartbeatInfo &asEcWorker() const { return std::get<EcWorkerHeartbeatInfo>(info_); }

  // 取得垃圾回收分支的可写引用，不能用它把其他角色改为垃圾回收节点。
  GcWorkerHeartbeatInfo &asGcWorker() { return std::get<GcWorkerHeartbeatInfo>(info_); }

  // 只读借用垃圾回收载荷，前提是当前心跳来自该类工作节点。
  const GcWorkerHeartbeatInfo &asGcWorker() const { return std::get<GcWorkerHeartbeatInfo>(info_); }

  // 在目录服务分支上取得可写引用，分片状态仍由独立控制记录维护。
  MetaCacheDirectoryHeartbeatInfo &asMetaCacheDirectory() { return std::get<MetaCacheDirectoryHeartbeatInfo>(info_); }

  // 只读查看目录载荷，调用者需先确认当前为目录服务。
  const MetaCacheDirectoryHeartbeatInfo &asMetaCacheDirectory() const {
    // 直接引用变体内的目录对象，类型不符时不会返回空占位。
    return std::get<MetaCacheDirectoryHeartbeatInfo>(info_);
  }

  // 切换为目录服务心跳，原分支的载荷随之被替换。
  void set(MetaCacheDirectoryHeartbeatInfo info) { info_ = std::move(info); }

  // 安装元数据载荷，保留已设置的进程资料和版本字段。
  void set(MetaHeartbeatInfo info) { info_ = std::move(info); }

  // 替换整份存储目标列表，未上报的旧条目不会在这里合并。
  void set(StorageHeartbeatInfo info) { info_ = std::move(info); }

  // 选用管理节点载荷，租约信息仍由发送上下文持有。
  void set(MgmtdHeartbeatInfo info) { info_ = std::move(info); }

  // 将当前心跳标记为纠删码工作节点上报。
  void set(EcWorkerHeartbeatInfo info) { info_ = std::move(info); }

  // 用垃圾回收载荷确定角色，公共配置版本保持原值。
  void set(GcWorkerHeartbeatInfo info) { info_ = std::move(info); }

  // 一次心跳只能持有一种角色载荷，序列化时会携带具体类型名。
  using Payload = std::variant<MetaHeartbeatInfo,
                               StorageHeartbeatInfo,
                               MgmtdHeartbeatInfo,
                               EcWorkerHeartbeatInfo,
                               GcWorkerHeartbeatInfo,
                               MetaCacheDirectoryHeartbeatInfo>;
  // 管理客户端每次发送前用最新载荷替换缓存分支，沿用已推进的心跳序号。
  void set(Payload payload) { info_ = std::move(payload); }

  // 保存用于类型推导和序列化的变体，默认构造选择首项元数据载荷。
  SERDE_CLASS_FIELD(info, Payload{});

  // 节点编号用于查找登记信息，服务组和主机名的变化可能触发节点表写入。
  SERDE_STRUCT_FIELD(app, FbsAppInfo{});
  // 快慢路径都用原子比较交换接受更大序号，慢路径后续写库失败也不会回退序号。
  // 收到 kHeartbeatVersionStale 后，MgmtdClient 调整序号并最多立即补发一次，管理节点留待下轮发送。
  SERDE_STRUCT_FIELD(hbVersion,
                     HeartbeatVersion(1));  // HeartbeatVersion should be larger than server's so use 1 as default value
  // 从零开始报告配置进度，落后时可取得最新配置，超前时管理端拒绝请求。
  SERDE_STRUCT_FIELD(
      configVersion,
      ConfigVersion(0));  // ConfigVersion should be smaller than or equal to server's so use 0 as default value
  // 自动登记新节点时管理端沿用 NORMAL，已有节点上报不同状态才会因该字段转入加写锁的更新路径。
  SERDE_STRUCT_FIELD(configStatus, ConfigStatus::NORMAL);
};
}  // namespace hf3fs::flat
