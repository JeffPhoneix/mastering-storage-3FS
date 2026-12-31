#pragma once

#include "ClientSessionData.h"
#include "common/app/ConfigStatus.h"
#include "common/utils/UtcTimeSerde.h"

namespace hf3fs::mgmtd {
// 会话构造函数只需引用续期请求，具体字段在实现文件中读取。
struct ExtendClientSessionReq;
}

namespace hf3fs::flat {
/// Whether nodes of this type keep a client session (ExtendClientSession) instead of sending heartbeats. Exhaustive,
/// so a new NodeType gets a -Wswitch warning here until it is classified.
// 主节点在查询配置前据此判断请求方能否使用客户端续期接口。
inline bool isClientSessionType(NodeType type) {
  // 逐项列出节点类型，让新增枚举值在编译时有机会暴露遗漏的分类。
  switch (type) {
    // 普通客户端、挂载进程和两类缓存客户端都按客户端标识维护会话。
    case NodeType::CLIENT:
    case NodeType::FUSE:
    case NodeType::KVCACHE:
    case NodeType::VECACHE:
      // 允许进入配置版本检查和会话分片更新。
      return true;
    // 管理、元数据、存储、后台工作节点和目录服务使用节点心跳协议。
    case NodeType::MGMTD:
    case NodeType::META:
    case NodeType::STORAGE:
    case NodeType::EC_WORKER:
    case NodeType::GC_WORKER:
    case NodeType::META_CACHE_DIRECTORY:
      // 续期操作将这些服务端角色判为非法参数。
      return false;
  }
  // 未对应任何已知枚举项的值也不能创建会话。
  return false;
}

// 单查和完整列举复制会话快照，列举时若指定 onlyHeartbeats 则仅填 clientId 和 lastExtend。
struct ClientSession : public serde::SerdeHelper<ClientSession> {
  // 管理端用此非空字符串定位分片和会话，启用严格检查时必须是十六进制 UUID。
  SERDE_STRUCT_FIELD(clientId, String{});
  // 客户端最近上报的配置版本，落后时续期响应可携带该类型的最新配置。
  SERDE_STRUCT_FIELD(configVersion, ConfigVersion(0));
  // 管理端首次建会的 UTC 时间，超时删除或新任期清表后重建时重新取值。
  SERDE_STRUCT_FIELD(start, UtcTime{});
  // 最近一次成功续期的 UTC 时间，清理任务另按单调时间筛选，拿到分片写锁后复查再删除。
  SERDE_STRUCT_FIELD(lastExtend, UtcTime{});
  // 管理端按此键查通用标签，多个客户端可以引用同一组标签。
  SERDE_STRUCT_FIELD(universalId, String{});
  // 客户端提交的固定描述，例如挂载进程附带的容器主机名。
  SERDE_STRUCT_FIELD(description, String{});
  // 会话建立时公布的服务组，续期会连同端点顺序一起比较。
  SERDE_STRUCT_FIELD(serviceGroups, std::vector<ServiceGroupInfo>{});
  // 客户端二进制的发布信息，与可热更新的配置版本分开记录。
  SERDE_STRUCT_FIELD(releaseVersion, ReleaseVersion{});
  // 反映客户端上报的配置状态，管理端在接受续期时覆盖旧值。
  SERDE_STRUCT_FIELD(configStatus, ConfigStatus::NORMAL);
  // 决定查哪一类配置，未显式指定时按普通客户端处理。
  SERDE_STRUCT_FIELD(type, flat::NodeType::CLIENT);
  // MgmtdClient 实例创建时记录的 UTC 时间，同一会话续期时必须与首报一致。
  SERDE_STRUCT_FIELD(clientStart, UtcTime{});

 public:
  // 允许先按字段默认值构造，再由反序列化或分片插入路径填充。
  ClientSession() = default;
  // 从请求复制会话字段，用同一个管理端 UTC 时刻初始化 start 和 lastExtend。
  explicit ClientSession(const mgmtd::ExtendClientSessionReq &req, UtcTime now = UtcClock::now());
};
}  // namespace hf3fs::flat
