#pragma once

#include <array>

#include "common/serde/Service.h"
#include "fbs/storage/Common.h"

namespace hf3fs::storage {

// SAFETY: protocol changes must follow the timeout/RDMA maintenance contract
// beside callSerdeRpcMethod in client/storage/StorageMessenger.cc and update its tests.
// 服务号 3 选中存储服务，StorageMessenger 和 StorageService 通过同一份方法表约定请求与应答类型。
// 每个方法宏生成同步和协程调用入口，服务端按显式方法号绑定同名成员，声明行序不决定线上编号。
// 变更嵌套载荷也要复核超时行为，仍可能被对端单边访问的调用方缓冲区需要连接关闭等保护。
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
  // 只要有一项携带有效的旧式远端缓冲区，StorageMessenger 就要求超时关闭连接，防止迟到的写入。
  SERDE_SERVICE_METHOD(batchRead, 1, BatchReadReq, BatchReadRsp);
  // 客户端将同一版本链上的写操作交给链头，跨链混批会在进入可靠更新流程前被拒绝。
  // 等待块锁期间路由可能变化，取锁后须复核链头和本地目标，避免在已被替换的副本上更新。
  SERDE_SERVICE_METHOD(write, 2, WriteReq, WriteRsp);
  // 前驱向后继转发更新，重同步也走这个入口，接收方按更新选项识别同步流量。
  // 若版本不符的错误带有新路由，服务端把路由和逐项失败结果一起返回，供前驱判断下一步。
  SERDE_SERVICE_METHOD(update, 3, UpdateReq, UpdateRsp);
  // 按链批查各范围，返回本次计入的最大块 ID、对应长度及总量，moreChunksInRange 提示仍有余项。
  // 若起点首字节不小于 0x80 且起点小于终点，仅接受单点查询的结束键，多键扫描需改用 listChunks。
  SERDE_SERVICE_METHOD(queryLastChunk, 5, QueryLastChunkReq, QueryLastChunkRsp);
  // 每项以 chunkLen 指定目标字节数，onlyExtendChunk 为真时只允许扩展，各项独立返回更新结果。
  SERDE_SERVICE_METHOD(truncateChunks, 6, TruncateChunksReq, TruncateChunksRsp);
  // 按范围逐块删除，并发删除导致元数据已不存在时继续且不计数，其他错误随该范围的已删数量返回。
  SERDE_SERVICE_METHOD(removeChunks, 7, RemoveChunksReq, RemoveChunksRsp);
  // 全量同步要求接收端公开状态为 SYNCING、本地状态为 ONLINE，前驱取得其元数据后比对差异。
  // 采用 RDMA 拉取时传输后还会复查链版本，原请求成功后才能采用收到的元数据。
  SERDE_SERVICE_METHOD(syncStart, 8, SyncStartReq, TargetSyncInfo);
  // 接收端在目标表更新锁内检查请求是否过期，按链版本将本地状态改为 UPTODATE 并发布新快照。
  // 发送端还会检查应答中的 lengthInfo，成功值零表示同步结束确认。
  SERDE_SERVICE_METHOD(syncDone, 9, SyncDoneReq, SyncDoneRsp);
  // 按磁盘返回空间信息和匹配的限速规则下标，force 为真时跳过尚未过期的空间缓存。
  SERDE_SERVICE_METHOD(spaceInfo, 10, SpaceInfoReq, SpaceInfoRsp);
  // 按磁盘下标和链号创建目标，新目标创建成功后才加入目标表，同链已有其他目标时拒绝创建。
  SERDE_SERVICE_METHOD(createTarget, 11, CreateTargetReq, CreateTargetRsp);
  // 按链号返回本机目标信息，仅在块 ID 非空且本地存储对象存在时附带单块查询结果。
  SERDE_SERVICE_METHOD(queryChunk, 12, QueryChunkReq, QueryChunkRsp);
  // pageSize 为零时扫描全量，否则从 begin 开始取页，nextBegin 指向尚未返回的第一条记录。
  // 客户端续扫时补上链版本，服务端核对指定的目标 ID，防止换副本后沿用旧游标。
  SERDE_SERVICE_METHOD(getAllChunkMetadata, 13, GetAllChunkMetadataReq, GetAllChunkMetadataRsp);
  // 指定时间范围时逐项查时间索引，其余请求按版本链合并扫描，再按原下标返回元数据和续扫标志。
  SERDE_SERVICE_METHOD(listChunks, 14, ListChunksReq, ListChunksRsp);
  // 迁移复制把源片段合成目标块的一次写入，一旦通道被锁，本批剩余项直接返回通道锁定错误。
  SERDE_SERVICE_METHOD(batchCopy, 15, BatchCopyReq, BatchCopyRsp);
  // 优先按非零链号定位目标，否则按目标 ID 查找，唯一在线副本须显式指定 force 才能下线。
  SERDE_SERVICE_METHOD(offlineTarget, 16, OfflineTargetReq, OfflineTargetRsp);
  // 目标须处于不可恢复的离线状态且引用已释放，force 只跳过仍属某条链的检查。
  // 先清理本地存储再移除目标表记录，任一步失败都会向调用方返回错误。
  SERDE_SERVICE_METHOD(removeTarget, 17, RemoveTargetReq, RemoveTargetRsp);
  // 返回同一快照中各目标的副本并清空进程内指针，方法号 18 未进只读表，按写权限检查。
  SERDE_SERVICE_METHOD(queryTargets, 18, QueryTargetsReq, QueryTargetsRsp);
  // SERDE_SERVICE_METHOD(disableTarget, 19, DisableTargetReq, DisableTargetRsp);
  // 启用后轮询本地状态和禁用标记的持久化进度，按配置等待公开状态，指定迁链时还须核对链号。
  SERDE_SERVICE_METHOD(enableTarget, 20, EnableTargetReq, EnableTargetRsp);
  // 逐盘按块容量汇总引擎的已分配与预留字节数，并从目标表快照归集磁盘错误标志。
  SERDE_SERVICE_METHOD(chunkEngineUsage, 21, ChunkEngineUsageReq, ChunkEngineUsageRsp);
  // 分页同步按 maxCommitted 限制已提交记录数，发送端依据 coveredEnd 推进，即使本页没有条目。
  // 扫描后重新核对目标实例，若期间发生重载就拒绝这一页，避免拼接不同副本的结果。
  // 远端首请求报方法不存在时可回退到全量同步，中途遇到同一错误须终止本轮，不能当作已扫完。
  SERDE_SERVICE_METHOD(syncScan, 22, SyncScanReq, SyncChunkPage);
  // 各链共用左闭右开区间，两端首字节都须不小于 0x80，同一链重复出现会使整个请求失败。
  // 服务端用同一份路由快照解析引擎前缀，按块 ID 归并并保留来源链，同 ID 按请求中的链顺序排列。
  // 客户端校验各批的来源、范围和顺序，重试结束仍有失败项就返回错误，避免交付缺链的结果。
  SERDE_SERVICE_METHOD(mergeQueryChunks, 23, MergeQueryChunksReq, MergeQueryChunksRsp);
};

}  // namespace hf3fs::storage
