#include "MetaServiceStub.h"

#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTimeSerde.h"
#include "fbs/meta/Service.h"

// 每个展开点都调用 MetaSerde 的同名方法，由协议定义绑定服务号 4、方法号和请求响应类型。
// context_ 选定调用通道，ClientContext 复制默认选项后再合并 &options 指向的单次覆盖项。
// 网络调用先按 RPC 序号登记等待项，发送失败时撤销登记，发出后等待响应或错误唤醒。
// 正常回包和超时在 Waiter 的分片锁下竞争取走同一项，只有取到者能通知 baton，迟到回包被忽略。
// 响应解码后若携带计时信息且调用方提供了 timestamp，就回填时间供上层统计。
// co_return 原样交回本次结果，超时不能证明远端未执行，是否重试由外层判断。
#define IMPL_META_STUB_METHOD(NAME, REQ, RESP)                                           \
  template <typename Context>                                                            \
  CoTryTask<RESP> MetaServiceStub<Context>::NAME(const REQ &req,                         \
                                                 const net::UserRequestOptions &options, \
                                                 hf3fs::serde::Timestamp *timestamp) {   \
    co_return co_await MetaSerde<>::NAME<Context>(context_, req, &options, timestamp);   \
  }

namespace hf3fs::meta {

// 经 StatFsOp 读取空间快照，后台已启动但缓存缺失或过期时将 kResourceBusy 传回客户端。
IMPL_META_STUB_METHOD(statFs, StatFsReq, StatFsRsp);
// 将条件查询结果交回客户端，只有副本存在且两个版本均与请求相符时才能接受 unchanged。
IMPL_META_STUB_METHOD(stat, StatReq, StatRsp);
// 多级路径由 Meta 先尝试打开，需新建且已解析出父目录时再按父目录归属批处理或转发。
IMPL_META_STUB_METHOD(create, CreateReq, CreateRsp);
// 由 MkdirsOp 逐级写入目录项和 inode，未启用递归且缺少中间目录时返回 kNotFound。
IMPL_META_STUB_METHOD(mkdirs, MkdirsReq, MkdirsRsp);
// 由 SymlinkOp 比对已存在目录项的请求 UUID，匹配非零 UUID 时返回先前创建的链接。
IMPL_META_STUB_METHOD(symlink, SymlinkReq, SymlinkRsp);
// 由 HardLinkOp 检查新父目录的写权限和锁，在同一事务内保存新目录项与更新后的 inode。
IMPL_META_STUB_METHOD(hardLink, HardLinkReq, HardLinkRsp);
// 交由 Meta 入口按来源策略检查 root 删除请求，拒绝时不会进入 RemoveOp。
IMPL_META_STUB_METHOD(remove, RemoveReq, RemoveRsp);
// 将 needTruncate 和可选写凭据交回 openCreate，由客户端执行或延后已有文件的截断。
IMPL_META_STUB_METHOD(open, OpenReq, OpenRsp);
// 按 inode 归属批处理或转发，标记为截断的请求还要经过认证与只读令牌检查。
IMPL_META_STUB_METHOD(sync, SyncReq, SyncRsp);
// 关闭请求按 inode 路由，后台 tryClose 仅在带会话且调用错误可重试时标记重试。
IMPL_META_STUB_METHOD(close, CloseReq, CloseRsp);
// 透传可选的 stat，旧端未返回属性时客户端再查目标路径，两次操作之间目录项可能改变。
IMPL_META_STUB_METHOD(rename, RenameReq, RenameRsp);
// 返回一页目录项和可选属性，客户端在交付该页前还会解析待确认的文件长度。
IMPL_META_STUB_METHOD(list, ListReq, ListRsp);
// 方法号 13 只用于兼容旧端，当前客户端在存储截断完成后改走 sync 上报目标长度。
IMPL_META_STUB_METHOD(truncate, TruncateReq, TruncateRsp);
// 由 GetRealPathOp 沿解析轨迹化简路径，仅给 inode 时非目录无法反推绝对路径。
IMPL_META_STUB_METHOD(getRealPath, GetRealPathReq, GetRealPathRsp);
// 服务端对带路径的请求运行独立操作，仅给 inode 时按归属节点批处理或转发。
IMPL_META_STUB_METHOD(setAttr, SetAttrReq, SetAttrRsp);
// 由 PruneSessionOp 在事务中逐个写入清理记录，tryPrune 收到 RPC 错误后标记重试。
IMPL_META_STUB_METHOD(pruneSession, PruneSessionReq, PruneSessionRsp);
// 服务端优先处理 dropAll，否则仅在给出 uid 时清除对应用户的缓存。
IMPL_META_STUB_METHOD(dropUserCache, DropUserCacheReq, DropUserCacheRsp);
// 由 MetaOperator 执行配置的认证流程，错误直接返回，成功时回传处理后的用户信息。
IMPL_META_STUB_METHOD(authenticate, AuthReq, AuthRsp);
// 由 LockDirectoryOp 在事务中更新目录锁，试锁遇到其他客户端持锁时返回 kNoLock。
IMPL_META_STUB_METHOD(lockDirectory, LockDirectoryReq, LockDirectoryRsp);
// 方法号 50 对应的 BenchRpcOp 直接返回默认响应，探测路径不会触发 inode 查询。
IMPL_META_STUB_METHOD(testRpc, TestRpcReq, TestRpcRsp);
// 将每项属性和版本一起返回，客户端仅在空项回显所发非零版本时才从本地副本补齐。
IMPL_META_STUB_METHOD(batchStat, BatchStatReq, BatchStatRsp);
// 保留每条路径的独立结果，客户端提取 inodes 后仍能区分各项的解析失败。
IMPL_META_STUB_METHOD(batchStatByPath, BatchStatByPathReq, BatchStatByPathRsp);
// 由 StartMigrationOp 检查写会话和次布局状态，条件满足后登记次布局并置为 MIGRATING。
IMPL_META_STUB_METHOD(startMigration, StartMigrationReq, StartMigrationRsp);
// 由 CompleteMigrationOp 交换主次布局，迁移状态不为 MIGRATING 时返回 kMigrationFailed。
IMPL_META_STUB_METHOD(completeMigration, CompleteMigrationReq, CompleteMigrationRsp);
// 由 RemoveSecondLayoutOp 仅清除 STALE 布局并将状态改为 INVALID，不在此处删除存储块。
IMPL_META_STUB_METHOD(removeSecondLayout, RemoveSecondLayoutReq, RemoveSecondLayoutRsp);
// Meta 禁用访问时间更新时直接应答，启用后转发失败的那组编号交回本地跟踪器。
IMPL_META_STUB_METHOD(batchUpdateAtime, BatchUpdateAtimeReq, BatchUpdateAtimeRsp);
// 操作权限由服务端 JSON 注册表决定，客户端收到成功响应后还会检查载荷大小。
IMPL_META_STUB_METHOD(jsonRequest, JsonReq, JsonRsp);
// 由读会话管理器检查样本新鲜度，分片未就绪时客户端可另选 Meta 重报原样本。
IMPL_META_STUB_METHOD(reportReadSessions, ReportReadSessionsReq, ReportReadSessionsRsp);
// 兼容旧端的查询要求所有分片都有答案，任一分片报错就返回错误，避免把未知当空闲。
IMPL_META_STUB_METHOD(queryReadSessions, QueryReadSessionsReq, QueryReadSessionsRsp);
// 由 MknodOp 在写入前检查 SpecialInode 能力，客户端未声明支持时返回 kNotSupported。
IMPL_META_STUB_METHOD(mknod, MknodReq, MknodRsp);

// 在定义所在的编译单元实例化网络桩，供工厂按节点地址构造后调用。
template class MetaServiceStub<serde::ClientContext>;
// 为 ClientMockContext 实例化同一组方法，该上下文通过配套客户端调用其服务器。
template class MetaServiceStub<serde::ClientMockContext>;
}  // namespace hf3fs::meta
