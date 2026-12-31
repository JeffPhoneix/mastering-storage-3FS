#pragma once

#include <array>

#include "common/serde/Service.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage {

// SAFETY: protocol changes must follow the timeout/RDMA maintenance contract
// beside callSerdeRpcMethod in client/storage/StorageMessenger.cc and update its tests.
// 服务号 3 选中存储服务，StorageMessenger 和 StorageService 通过同一份方法表约定请求与应答类型。
// 每个方法宏生成同步和协程调用入口，服务端按显式方法号绑定同名成员，声明行序不决定线上编号。
// write 和 update 须沿 next 检查每一项，非空写缺少内联数据时，除非启用 CHECK_RDMA_BUFFER，否则超时须关闭连接。
SERDE_SERVICE(StorageSerde, 3) {
  // Read-only methods (callable under the read-only whitelist); other methods not
  // listed default to write (rejected under the read-only whitelist).
  // 按方法号授予只读来源访问权，未列入任一权限表的方法默认要求写权限。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 8>{1, 5, 10, 12, 13, 14, 21, 23};
  // Admin methods (only callable from the admin whitelist): createTarget(11),
  // offlineTarget(16), removeTarget(17), enableTarget(20), plus the server/ops-only replication and
  // migration paths — syncStart(8) / syncDone(9) / syncScan(22) are only sent storage-to-storage
  // (ResyncWorker), and batchCopy(15) only by the migration_main service (whose
  // hosts must be in the admin list already for meta startMigration etc.); a forged
  // call from a compromised rw client could disrupt sync state or overwrite chunks.
  // Note offlineTarget is also sent storage-to-storage (ResyncWorker on fatal sync
  // events), so ALL storage nodes must be in the admin list.
  // truncateChunks(6) / removeChunks(7) stay plain writes: FUSE and meta clients
  // call them directly on the truncate / remove paths.
  // 框架先检查管理表，服务包装器在编译期禁止同一方法同时出现在管理表和只读表。
  // 创建、下线、移除和启用目标还会在服务端经 runAdminOperation 校验调用身份。
  static constexpr auto kAdminMethodIds = std::array<uint16_t, 8>{8, 9, 11, 15, 16, 17, 20, 22};
  // 批量读按请求下标回填每项 IOResult，客户端还要按传输方式接收内联数据或核对 RDMA 拉取结果。
  // 任一项的 rdmabuf 地址非零，即使长度为零，StorageMessenger 也要求超时关闭连接，防止迟到的写入。
  SERDE_SERVICE_METHOD(batchRead, 1, BatchReadReq, BatchReadRsp);
  // 同批各项的链号和版本必须一致，客户端版本可落后于本机，取得块锁后仍须复核链头身份和目标实例。
  // 写入准入被拒时返回外层错误，收到 WriteRsp 后还须逐项检查 lengthInfo，普通写成功值为写入字节数。
  SERDE_SERVICE_METHOD(write, 2, WriteReq, WriteRsp);
  // 前驱向后继转发更新，重同步用 fromResyncWorker 标识来源，普通写的前驱还要核对后继返回的提交版本和校验和。
  // update 通常将批内错误提到外层，路由版本不符且附有新路由时才用 UpdateRsp 同时返回路由和逐项错误。
  // 前驱收到同链的新版本提示时按配置决定是否直接采用，严格版本转发遇到版本冲突会停止重试。
  SERDE_SERVICE_METHOD(update, 3, UpdateReq, UpdateRsp);
  // 每个范围只统计限额内的块数、总字节数及最大块 ID 和对应字节数，多查到的一块只用于置位 moreChunksInRange。
  // 升序区的非空递增范围只接受在起点末尾追加一个零字节作上界，否则该项返回 kInvalidArg，多键扫描用 listChunks。
  SERDE_SERVICE_METHOD(queryLastChunk, 5, QueryLastChunkReq, QueryLastChunkRsp);
  // 每项以 chunkLen 指定目标字节数，onlyExtendChunk 为真时只允许扩展，各项独立返回更新结果。
  SERDE_SERVICE_METHOD(truncateChunks, 6, TruncateChunksReq, TruncateChunksRsp);
  // 按范围逐块删除，并发删除导致元数据已不存在时继续且不计数，其他错误随该范围的已删数量返回。
  SERDE_SERVICE_METHOD(removeChunks, 7, RemoveChunksReq, RemoveChunksRsp);
  // 全量同步要求接收端公开状态为 SYNCING、本地状态为 ONLINE，前驱取得其元数据后比对差异。
  // 采用 RDMA 拉取时传输后还会复查链版本，原请求成功后才能采用收到的元数据。
  SERDE_SERVICE_METHOD(syncStart, 8, SyncStartReq, TargetSyncInfo);
  // 接收端在目标表更新锁内检查期限和链版本，发布本地状态 UPTODATE，公开状态仍由路由决定。
  // ResyncWorker 和 VerifyWorker 都要检查应答中的 lengthInfo，服务端填入的零表示确认成功。
  SERDE_SERVICE_METHOD(syncDone, 9, SyncDoneReq, SyncDoneRsp);
  // 按磁盘返回空间信息和匹配的限速规则下标，force 为真时跳过尚未过期的空间缓存。
  SERDE_SERVICE_METHOD(spaceInfo, 10, SpaceInfoReq, SpaceInfoRsp);
  // 按链号加锁创建目标，查到同链的其他目标时拒绝创建，新目标创建成功后才加入目标表。
  // 目标 ID 已登记时，须允许复用且指定磁盘上的目标目录存在，才可直接返回成功。
  SERDE_SERVICE_METHOD(createTarget, 11, CreateTargetReq, CreateTargetRsp);
  // 按链号查目标时忽略链版本，块 ID 非空且本地存储实例存在时才查块。
  // 查块失败时 meta 携带错误，调用方仍能从响应中取得目标信息。
  SERDE_SERVICE_METHOD(queryChunk, 12, QueryChunkReq, QueryChunkRsp);
  // pageSize 为零时忽略 begin 并扫描全量，否则按条数分页，nextBegin 指向首条未返回的记录，末页无游标。
  // 续页时客户端补上当前链版本，服务端按链找到的目标与指定目标不符时拒绝续扫。
  // 客户端仅在首请求兼容旧服务端的全量响应，续页收到全量响应则返回 kNotImplemented。
  SERDE_SERVICE_METHOD(getAllChunkMetadata, 13, GetAllChunkMetadataReq, GetAllChunkMetadataRsp);
  // 时间索引查询只要取满限额就置位 moreChunksInRange，按块 ID 查询则按链号和版本分组，多查到一条才置位。
  SERDE_SERVICE_METHOD(listChunks, 14, ListChunksReq, ListChunksRsp);
  // 迁移复制把源片段合成目标块的一次写入，一旦通道被锁，本批剩余项直接返回通道锁定错误。
  SERDE_SERVICE_METHOD(batchCopy, 15, BatchCopyReq, BatchCopyRsp);
  // 优先按非零链号定位目标，否则按目标 ID 查找，唯一在线副本须显式指定 force 才能下线。
  SERDE_SERVICE_METHOD(offlineTarget, 16, OfflineTargetReq, OfflineTargetRsp);
  // 目标须处于不可恢复的离线状态，且本地存储实例的强引用已全部释放，force 只跳过链归属检查。
  // 先清理本地存储再移除目标表记录，任一步失败都会向调用方返回错误。
  SERDE_SERVICE_METHOD(removeTarget, 17, RemoveTargetReq, RemoveTargetRsp);
  // 从同一快照复制各目标，只清除副本中的 storageTarget 强弱引用，方法号 18 未进只读表，按写权限检查。
  SERDE_SERVICE_METHOD(queryTargets, 18, QueryTargetsReq, QueryTargetsRsp);
  // SERDE_SERVICE_METHOD(disableTarget, 19, DisableTargetReq, DisableTargetRsp);
  // 启用后最多轮询 1000 次，每次条件未满足时等待 100 毫秒，超时返回 kTimeout，已发起的启用操作不会在此撤销。
  // 本地须为 ONLINE 或 UPTODATE 且禁用标记已持久化，按配置等待公开状态后再核对指定的迁入链号。
  SERDE_SERVICE_METHOD(enableTarget, 20, EnableTargetReq, EnableTargetRsp);
  // 逐盘按块容量汇总引擎的已分配与预留字节数，并从目标表快照归集磁盘错误标志。
  SERDE_SERVICE_METHOD(chunkEngineUsage, 21, ChunkEngineUsageReq, ChunkEngineUsageRsp);
  // maxCommitted 限制每页已提交记录数且不能为零，后继返回空页时前驱仍须扫描到 coveredEnd，找出仅本地存在的块。
  // 每页扫描前后都核对目标 ID、链版本和同步状态，页内更换存储实例会报错，跨页不共用快照。
  // ResyncWorker 首次查远端或首次查本地遇到 kInvalidMethodID 可回退到全量同步，同一端后续页报此错则终止本轮。
  SERDE_SERVICE_METHOD(syncScan, 22, SyncScanReq, SyncChunkPage);
  // 各链共用左闭右开区间，两端首字节都须不小于 0x80，同一链重复出现会使整个请求失败。
  // 服务端用同一份路由快照解析引擎前缀，按块 ID 归并并保留来源链，同 ID 按请求中的链顺序排列。
  // 客户端校验各批的来源、范围和顺序，重试结束仍有失败项就返回错误，避免交付缺链的结果。
  SERDE_SERVICE_METHOD(mergeQueryChunks, 23, MergeQueryChunksReq, MergeQueryChunksRsp);
};

}  // namespace hf3fs::storage
