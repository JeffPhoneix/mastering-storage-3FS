#pragma once

#include "common/serde/ClientContext.h"
#include "fbs/meta/Service.h"
#include "stubs/MetaService/IMetaServiceStub.h"

namespace hf3fs::meta {

// Ctx 决定 MetaSerde 如何发出请求，同一组虚方法可绑定不同的客户端上下文。
template <typename Ctx>
class MetaServiceStub : public IMetaServiceStub {
 public:
  // 工厂为选中的节点构造上下文，桩沿用其中的连接来源，换节点时由调用方另取桩。
  explicit MetaServiceStub(Ctx ctx)
      : context_(std::move(ctx)) {}

// 各重写方法沿用接口的借用约定，直接经具体类型调用时也可省略计时输出。
#define META_STUB_METHOD(NAME, REQ, RESP)                                                                             \
  CoTryTask<RESP> NAME(const REQ &req, const net::UserRequestOptions &options, serde::Timestamp *timestamp = nullptr) \
      override

  // 转交用户身份以读取 Meta 缓存的空间统计，客户端直接接收完整 StatFsRsp。
  META_STUB_METHOD(statFs, StatFsReq, StatFsRsp);
  // 保留缓存的 inode 编号、属性版本和目录项版本，供服务端分别核验。
  META_STUB_METHOD(stat, StatReq, StatRsp);
  // 将权限、可选布局和会话随路径交给 Meta，保留请求 UUID 供创建重放判断。
  META_STUB_METHOD(create, CreateReq, CreateRsp);
  // 传递目录布局与 blobDir 选项，递归创建时仅末级可成为 blob 目录。
  META_STUB_METHOD(mkdirs, MkdirsReq, MkdirsRsp);
  // 分别传递链接位置与目标文本，创建时无需在客户端解析目标是否存在。
  META_STUB_METHOD(symlink, SymlinkReq, SymlinkRsp);
  // 携带新旧两个路径基点和跟随标志，允许跨父目录为同一对象建立链接。
  META_STUB_METHOD(hardLink, HardLinkReq, HardLinkRsp);
  // 传递可选的预期 inode 编号，让服务端拒绝删除已换成其他对象的同名项。
  META_STUB_METHOD(remove, RemoveReq, RemoveRsp);
  // OpenOp 仅在无会话、访问模式为只读且未设 O_TRUNC 和 O_CREAT 时走只读事务。
  META_STUB_METHOD(open, OpenReq, OpenRsp);
  // 区分写入长度提示与截断完成后的目标长度及版本，交给 Meta 校验。
  META_STUB_METHOD(sync, SyncReq, SyncRsp);
  // 用 sessionlessWrite 标识无会话写句柄的关闭，使服务端仍可识别写关闭事件。
  META_STUB_METHOD(close, CloseReq, CloseRsp);
  // root 设置 moveToTrash 时，服务入口按递归删除策略检查连接来源，普通改名跳过此项检查。
  META_STUB_METHOD(rename, RenameReq, RenameRsp);
  // limit 按目录项数计，非正值由 ListOp 换成默认值再对齐，翻页以响应的 more 为准。
  META_STUB_METHOD(list, ListReq, ListRsp);
  // 仍接受旧请求的目标长度和分批删块参数，以保持原有 RPC 签名。
  META_STUB_METHOD(truncate, TruncateReq, TruncateRsp);
  // 允许仅以目录 inode 为起点请求绝对路径，由服务端向上回溯父目录。
  META_STUB_METHOD(getRealPath, GetRealPathReq, GetRealPathRsp);
  // 传递可选的属主、权限、时间或布局等字段，具体变更由服务端按字段判断。
  META_STUB_METHOD(setAttr, SetAttrReq, SetAttrRsp);
  // 携带待清理会话所属的客户端标识和 UUID 列表，供后台关闭任务补报。
  META_STUB_METHOD(pruneSession, PruneSessionReq, PruneSessionRsp);
  // 向单个节点发送管理请求，涉及多个节点时由管理命令分别调用。
  META_STUB_METHOD(dropUserCache, DropUserCacheReq, DropUserCacheRsp);
  // 用 AuthReq 携带待认证的 user，成功后 MetaClientImpl 提取 AuthRsp.user。
  META_STUB_METHOD(authenticate, AuthReq, AuthRsp);
  // 把目录编号和动作交给 Meta，桩本身不持有目录锁。
  META_STUB_METHOD(lockDirectory, LockDirectoryReq, LockDirectoryRsp);
  // 向指定节点发起探测，调用方可通过 timestamp 记录这次往返耗时。
  META_STUB_METHOD(testRpc, TestRpcReq, TestRpcRsp);
  // 传递空版本数组或与 inodeIds 对齐的版本数组，零值表示该项没有可验证副本。
  META_STUB_METHOD(batchStat, BatchStatReq, BatchStatRsp);
  // 整批路径共用一组 AtFlags，保留各路径自己的解析基点。
  META_STUB_METHOD(batchStatByPath, BatchStatByPathReq, BatchStatByPathRsp);
  // 传递文件编号和拟用布局，目标链的校验或分配留给 Meta。
  META_STUB_METHOD(startMigration, StartMigrationReq, StartMigrationRsp);
  // 只需指定待切换的文件，目标布局取自服务端已登记的迁移状态。
  META_STUB_METHOD(completeMigration, CompleteMigrationReq, CompleteMigrationRsp);
  // 按文件编号请求移除次布局，操作结果不携带已删除的块数。
  META_STUB_METHOD(removeSecondLayout, RemoveSecondLayoutReq, RemoveSecondLayoutRsp);
  // 周期刷新按批重试，停机时 finalFlushAtime 对选定节点每批只调用一次，失败仍继续下一批。
  META_STUB_METHOD(batchUpdateAtime, BatchUpdateAtimeReq, BatchUpdateAtimeRsp);
  // maxResponseSize 限制响应正文的字节数，文件描述符上的 ioctl 还会传入绑定的 inode。
  META_STUB_METHOD(jsonRequest, JsonReq, JsonRsp);
  // 保留该批的 observedAt 采样时间，重试时不能用发送时间掩盖过期样本。
  META_STUB_METHOD(reportReadSessions, ReportReadSessionsReq, ReportReadSessionsRsp);
  // 把待查编号作为一批发出，调用方按位置对应 remainingSeconds 与请求项。
  META_STUB_METHOD(queryReadSessions, QueryReadSessionsReq, QueryReadSessionsRsp);
  // 传递节点种类、创建权限及客户端能力位，供 Meta 判断能否返回特殊 inode。
  META_STUB_METHOD(mknod, MknodReq, MknodRsp);

#undef META_STUB_METHOD

 private:
  // 各方法共用此上下文，真实网络上下文引用的连接来源和默认选项须在调用期间有效。
  Ctx context_;
};

}  // namespace hf3fs::meta
