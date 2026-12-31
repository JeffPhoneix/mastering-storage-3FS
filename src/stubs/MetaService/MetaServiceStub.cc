#include "MetaServiceStub.h"

#include "common/serde/ClientContext.h"
#include "common/serde/ClientMockContext.h"
#include "common/utils/Coroutine.h"
#include "common/utils/UtcTimeSerde.h"
#include "fbs/meta/Service.h"

// 每个展开点都调用 MetaSerde 的同名方法，由协议定义绑定服务号 4、方法号和请求响应类型。
// context_ 选定调用通道，ClientContext 复制默认选项后再合并 &options 指向的单次覆盖项。
// ClientContext 在构包前向 Waiter 登记本次 RPC，重试会取得新序号，即使业务请求的 UUID 不变。
// 构包或取连接失败时撤销登记并返回错误，交给传输层后才按毫秒安排响应超时。
// 正常回包和超时在 Waiter 的分片锁下竞争取走同一项，只有取到者能通知 baton，迟到回包被忽略。
// 解码成功且回包带计时信息时，ClientContext 回填各阶段的微秒时间戳，业务结果仍可能是错误。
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
// openCreate 收到 needTruncate 时可直接截断，也可把标志和可选写凭据交给 openV2 的调用方。
// 带会话的首开遇到 RPC 超时时，openCreate 会标记 needPrune，重试成功后 openV2 仍保留该标记。
IMPL_META_STUB_METHOD(open, OpenReq, OpenRsp);
// 按 inode 归属批处理或转发，标记为截断的请求还要经过认证与只读令牌检查。
IMPL_META_STUB_METHOD(sync, SyncReq, SyncRsp);
// 带会话的 close 在前台重试结束后若仍报可重试错误，closeImpl 会安排后台重发并向调用方返回原错误。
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
// 返回的 inode 数量与请求一致时，客户端逐项检查空位，只有版本数组齐全且回显所发非零版本才复用副本。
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
// 服务端执行操作后才检查响应正文大小，客户端还会复查，收到 kFileTooLarge 不能断定写入未生效。
IMPL_META_STUB_METHOD(jsonRequest, JsonReq, JsonRsp);
// 样本年龄超过 max_report_age 或采样时间领先服务端超过 5 秒时返回 kInvalidArg，客户端不再重试该批。
// 收到 kReadSessionNotReady 后，retryImpl 重报原样本时优先避开该节点，候选全被排除时仍可选回它。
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
