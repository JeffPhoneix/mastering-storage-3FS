#pragma once

#include "common/serde/ClientContext.h"
#include "common/serde/MessagePacket.h"
#include "common/utils/Coroutine.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"

namespace hf3fs::meta {

// MetaClientImpl 通过此接口调用已选节点，节点切换和重试由调用方决定。
class IMetaServiceStub {
 public:
  // SerdeStub 从具体桩继承的别名取得公共接口，便于用同一个成员函数指针发起请求。
  using InterfaceType = IMetaServiceStub;

  // SerdeStub 持有具体桩，get() 返回的接口指针只供借用。
  virtual ~IMetaServiceStub() = default;

// 每个方法借用 req 和本次 RPC 的 options，调用方须保留它们和桩直到协程结束。
// timestamp 可为空，非空时存储也须保持有效，网络层仅在解码成功且回包带时间戳时回填。
// 等待任务得到 Result<RESP>，网络失败与服务端业务错误都通过该结果返回。
#define IMETA_STUB_METHOD(NAME, REQ, RESP)                             \
  virtual CoTryTask<RESP> NAME(const REQ &req,                         \
                               const net::UserRequestOptions &options, \
                               serde::Timestamp *timestamp = nullptr) = 0

  // 返回同一份空间快照中的总容量、已用量和可用量，三者均以字节计。
  IMETA_STUB_METHOD(statFs, StatFsReq, StatFsRsp);
  // 按 inode 或路径查询属性，条件查询可用 unchanged 标记确认客户端副本仍有效。
  IMETA_STUB_METHOD(stat, StatReq, StatRsp);
  // 按创建标志新建或打开已有文件，返回的 needTruncate 决定客户端是否还要截断。
  IMETA_STUB_METHOD(create, CreateReq, CreateRsp);
  // 创建目录并返回末级目录属性，recursive 决定能否一并创建缺失的父目录。
  IMETA_STUB_METHOD(mkdirs, MkdirsReq, MkdirsRsp);
  // 在 path 处创建保存 target 路径的符号链接，返回链接自身的属性。
  IMETA_STUB_METHOD(symlink, SymlinkReq, SymlinkRsp);
  // 给 oldPath 指向的 inode 增加新名字，返回共享该 inode 的链接属性。
  IMETA_STUB_METHOD(hardLink, HardLinkReq, HardLinkRsp);
  // 按请求的类型和递归选项删除目录项，成功响应不提供数据块回收进度。
  IMETA_STUB_METHOD(remove, RemoveReq, RemoveRsp);
  // 打开已有对象并返回属性，复用写会话时仍须按本次用户和打开标志检查权限。
  IMETA_STUB_METHOD(open, OpenReq, OpenRsp);
  // 上报长度和时间信息，调用方可从 timesCommitted 判断时间更新是否已提交。
  IMETA_STUB_METHOD(sync, SyncReq, SyncRsp);
  // 共享写会话还有其他引用时，closeV2 可发送不带会话的 close 上报访问时间，保留远端会话。
  IMETA_STUB_METHOD(close, CloseReq, CloseRsp);
  // 请求移动或改名，兼容旧服务端时成功响应也可能缺少目标 inode。
  IMETA_STUB_METHOD(rename, RenameReq, RenameRsp);
  // 从 prev 之后分页读取目录，按 status 选择是否附带属性，用 more 判断是否续读。
  IMETA_STUB_METHOD(list, ListReq, ListRsp);
  // 保留旧版截断协议，当前 Meta 的该处理函数固定返回 kNotImplemented。
  IMETA_STUB_METHOD(truncate, TruncateReq, TruncateRsp);
  // 解析路径中的符号链接，absolute 控制是否需要从根目录拼出路径。
  IMETA_STUB_METHOD(getRealPath, GetRealPathReq, GetRealPathRsp);
  // 按请求中指定的属性修改目标，返回可供客户端更新副本的 inode 和版本。
  IMETA_STUB_METHOD(setAttr, SetAttrReq, SetAttrRsp);
  // 为指定客户端的一组会话登记清理记录，响应不表示后台清理已全部结束。
  IMETA_STUB_METHOD(pruneSession, PruneSessionReq, PruneSessionRsp);
  // 请求清除所连 Meta 节点的用户缓存，清除范围由 dropAll 和可选 uid 指定。
  IMETA_STUB_METHOD(dropUserCache, DropUserCacheReq, DropUserCacheRsp);
  // 提交用户信息并取回服务端认证流程返回的用户身份。
  IMETA_STUB_METHOD(authenticate, AuthReq, AuthRsp);
  // 对目录 inode 请求试锁、抢占、解锁或清锁，锁的归属按客户端身份判断。
  IMETA_STUB_METHOD(lockDirectory, LockDirectoryReq, LockDirectoryRsp);
  // 探测节点的 RPC 往返，成功响应中的默认 inode 不能当作路径查询结果。
  IMETA_STUB_METHOD(testRpc, TestRpcReq, TestRpcRsp);
  // 按 inode 编号批量查属性，空项需结合回显的非零版本判断能否复用副本。
  IMETA_STUB_METHOD(batchStat, BatchStatReq, BatchStatRsp);
  // 按路径批量查属性，每个位置独立携带 inode 或错误，整批成功仍需逐项检查。
  IMETA_STUB_METHOD(batchStatByPath, BatchStatByPathReq, BatchStatByPathRsp);
  // 为文件登记迁移目标布局，成功仅表示进入迁移阶段。
  IMETA_STUB_METHOD(startMigration, StartMigrationReq, StartMigrationRsp);
  // 请求将迁移中的次布局切换为主布局，原布局保留为待清理的次布局。
  IMETA_STUB_METHOD(completeMigration, CompleteMigrationReq, CompleteMigrationRsp);
  // 清除已过期的次布局记录，正在迁移的文件不能借此跳过布局切换。
  IMETA_STUB_METHOD(removeSecondLayout, RemoveSecondLayoutReq, RemoveSecondLayoutRsp);
  // 批量报告被访问的 inode，成功应答不承诺每个访问时间都已写入数据库。
  IMETA_STUB_METHOD(batchUpdateAtime, BatchUpdateAtimeReq, BatchUpdateAtimeRsp);
  // 透传 JSON 操作并接收结果载荷及需要失效的 inode 列表。
  IMETA_STUB_METHOD(jsonRequest, JsonReq, JsonRsp);
  // 上报采样时仍在读取的 inode，后续批次省略某个编号不会立即撤销其保护。
  IMETA_STUB_METHOD(reportReadSessions, ReportReadSessionsReq, ReportReadSessionsRsp);
  // 按输入顺序返回读保护状态，空闲为零，受保护为向上取整到秒的完整 TTL，不能据此推算精确到期时刻。
  IMETA_STUB_METHOD(queryReadSessions, QueryReadSessionsReq, QueryReadSessionsRsp);
  // 按 kind 创建命名管道或 Unix 域套接字节点，返回特殊文件的 inode。
  IMETA_STUB_METHOD(mknod, MknodReq, MknodRsp);

#undef IMETA_STUB_METHOD
};

}  // namespace hf3fs::meta
