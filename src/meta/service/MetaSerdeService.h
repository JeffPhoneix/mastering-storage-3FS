#pragma once

#include "common/serde/CallContext.h"
#include "fbs/meta/Service.h"
#include "meta/service/JsonOperations.h"
#include "meta/service/MetaOperator.h"

namespace hf3fs::meta::server {

// 把反序列化后的元数据请求交给业务层，并在接入节点检查删除请求的来源。
class MetaSerdeService : public serde::ServiceWrapper<MetaSerdeService, MetaSerde> {
 public:
  // 借用服务器持有的操作器，把可选的 Meta 地址提供函数移交给本服务的访问策略。
  MetaSerdeService(MetaOperator &meta, RootAccessPolicy::MetaIpsProvider metaIps = {})
      : meta_(meta),
        // 策略构造时订阅配置变化，文件和集群地址留到启动时加载。
        rootAccess_(meta.config().root_access(), std::move(metaIps)) {}

  // 注册服务前首次加载白名单，配置文件读取失败会阻止启动，后续重载失败则沿用上次文件内容。
  Result<Void> startRootAccess() { return rootAccess_.start(); }

  // 非管理员连接调用动态权限方法时，调用上下文依据这里返回的级别决定是否放行。
  serde::MethodAccess dynamicAccess(uint16_t methodId, const void *req) const {
    // 同一个 JSON 方法承载多种操作，必须先按方法号确认请求类型。
    if (methodId == MetaSerde<>::kJsonRequestMethodId) {
      // 按子操作查权限，解析失败时按读请求分类，执行入口会再次解析并拒绝无效请求。
      return JsonOperations::access(*static_cast<const JsonReq *>(req));
    }
    // 按打开标志、关闭时的属性更新或删除方式分级，配置只决定 root 递归删除是否要求管理员连接。
    return MetaSerde<>::dynamicAccessWithPolicy(methodId, req, meta_.config().recursive_remove_root_requires_admin());
  }

// 各入口用连接对端覆盖请求的来源地址，无连接时置空，按请求类型在编译期分派删除检查或直接移交操作器。
#define META_SERVICE_METHOD(NAME, REQ, RESP)                                        \
  CoTryTask<RESP> NAME(serde::CallContext &ctx, REQ req) {                          \
    req.peerIp = ctx.transport() ? ctx.peer() : std::string();                      \
    if constexpr (std::is_same_v<REQ, RemoveReq> || std::is_same_v<REQ, RenameReq>) \
      return invokeRemoval<RESP>(std::move(req), &MetaOperator::NAME);              \
    else                                                                            \
      return meta_.NAME(std::move(req));                                            \
  }

  // 查询文件系统总容量、已用量和剩余空间。
  META_SERVICE_METHOD(statFs, StatFsReq, StatFsRsp);
  // 按请求定位 inode 并查询属性，客户端可携带已有副本的版本。
  META_SERVICE_METHOD(stat, StatReq, StatRsp);
  // 创建文件前由操作器检查只读令牌，避免批处理路径绕过写限制。
  META_SERVICE_METHOD(create, CreateReq, CreateRsp);
  // 把目录路径和创建选项交给目录创建操作解析。
  META_SERVICE_METHOD(mkdirs, MkdirsReq, MkdirsRsp);
  // 创建保存目标路径的符号链接，目标路径由后续查找解析。
  META_SERVICE_METHOD(symlink, SymlinkReq, SymlinkRsp);
  // 为已有 inode 增加目录项，使不同名字指向同一对象。
  META_SERVICE_METHOD(hardLink, HardLinkReq, HardLinkRsp);
  // 普通删除和递归删除都先进入本机的来源检查分支。
  META_SERVICE_METHOD(remove, RemoveReq, RemoveRsp);
  // 创建、截断或写模式均要求写权限，即使截断请求同时指定只读打开。
  META_SERVICE_METHOD(open, OpenReq, OpenRsp);
  // 按 inode 选择本地批处理或转发，携带截断标记时还要检查调用者身份和只读限制。
  META_SERVICE_METHOD(sync, SyncReq, SyncRsp);
  // 按 inode 路由关闭请求，更新长度或修改时间时要求连接具备写权限。
  META_SERVICE_METHOD(close, CloseReq, CloseRsp);
  // 先区分普通改名和移入回收站，后者按递归删除检查 root 来源。
  META_SERVICE_METHOD(rename, RenameReq, RenameRsp);
  // 按上一页末尾的名字继续列目录，页大小只是提示，结果可能不足一页。
  META_SERVICE_METHOD(list, ListReq, ListRsp);
  // 保留旧协议方法号，操作器返回未实现，实际截断请求由其他入口承载。
  META_SERVICE_METHOD(truncate, TruncateReq, TruncateRsp);
  // 解析给定路径，并按请求决定是否返回绝对路径。
  META_SERVICE_METHOD(getRealPath, GetRealPathReq, GetRealPathRsp);
  // 带路径的属性修改走独立操作，直接指定 inode 时可按归属节点批处理。
  META_SERVICE_METHOD(setAttr, SetAttrReq, SetAttrRsp);
  // 按客户端标识和会话 UUID 列表清理指定会话。
  META_SERVICE_METHOD(pruneSession, PruneSessionReq, PruneSessionRsp);
  // 清理本节点的用户缓存，全部清理标志优先于单个用户编号。
  META_SERVICE_METHOD(dropUserCache, DropUserCacheReq, DropUserCacheRsp);
  // 按服务端认证配置检查请求身份，把处理后的用户信息返回给调用者。
  META_SERVICE_METHOD(authenticate, AuthReq, AuthRsp);
  // 按目录 inode 和动作区分尝试加锁、抢占、解锁和清除。
  META_SERVICE_METHOD(lockDirectory, LockDirectoryReq, LockDirectoryRsp);
  META_SERVICE_METHOD(testRpc, TestRpcReq, TestRpcRsp);
  // 按 inode 编号批量查属性，可逐项附带客户端缓存版本。
  META_SERVICE_METHOD(batchStat, BatchStatReq, BatchStatRsp);
  // 批量解析各自带起点的路径，整批共用同一组查找标志。
  META_SERVICE_METHOD(batchStatByPath, BatchStatByPathReq, BatchStatByPathRsp);
  // 为迁移登记目标布局，文件仍有写会话时下游拒绝启动迁移。
  META_SERVICE_METHOD(startMigration, StartMigrationReq, StartMigrationRsp);
  // 迁移完成时交换主副布局，把旧主布局标记为过期。
  META_SERVICE_METHOD(completeMigration, CompleteMigrationReq, CompleteMigrationRsp);
  // 从 inode 清除过期的副布局记录，此接口只更新布局元数据。
  META_SERVICE_METHOD(removeSecondLayout, RemoveSecondLayoutReq, RemoveSecondLayoutRsp);
  // 汇集访问时间更新，启用转发时按归属节点分组，转发失败的部分交回本地跟踪。
  META_SERVICE_METHOD(batchUpdateAtime, BatchUpdateAtimeReq, BatchUpdateAtimeRsp);
  // 交给 JSON 操作表解析并执行子操作，写操作还要检查只读限制。
  META_SERVICE_METHOD(jsonRequest, JsonReq, JsonRsp);
  // 读会话管理器先拒绝过期或时间过于超前的报告，再将有效的 inode 列表报给目录端。
  META_SERVICE_METHOD(reportReadSessions, ReportReadSessionsReq, ReportReadSessionsRsp);
  // 查询读会话时将占用状态换算成完整有效期或零，任一分片报错则返回首个错误。
  META_SERVICE_METHOD(queryReadSessions, QueryReadSessionsReq, QueryReadSessionsRsp);
  // 按请求的节点种类和权限创建特殊文件，例如命名管道。
  META_SERVICE_METHOD(mknod, MknodReq, MknodRsp);
#undef META_SERVICE_METHOD

 private:
  // remove and move-to-trash execute at ingress; neither is forwarded.
  // 将删除和改名共用的入口检查包在业务调用外层，保留各自的响应类型。
  template <typename Rsp, typename Req>
  CoTryTask<Rsp> invokeRemoval(Req req, CoTryTask<Rsp> (MetaOperator::*method)(Req)) {
    // 非 root 请求跳过专用来源策略，仍由操作器按配置认证并执行目录权限检查。
    if (!req.user.isRoot()) co_return co_await (meta_.*method)(std::move(req));
    // 只有改名请求带有回收站标志，编译时排除普通删除类型。
    if constexpr (std::is_same_v<Req, RenameReq>) {
      // 普通改名直接执行，即使调用者是 root 也不套用回收站规则。
      if (!req.moveToTrash) co_return co_await (meta_.*method)(std::move(req));
    }
    // 固定本次检查使用的策略快照，避免热更新把两版操作开关和地址列表混用。
    auto policy = rootAccess_.snapshot();
    // 移入回收站统一按递归操作判定，无需先遍历目标目录。
    bool recursive = true;  // move-to-trash
    // 删除请求自身区分递归与单项删除，覆盖回收站分支的默认值。
    if constexpr (std::is_same_v<Req, RemoveReq>) recursive = req.recursive;
    // 启用 rm 会覆盖两类删除，仅启用 recursive_rm 时只限制递归操作。
    const bool restricted = policy->enabled(recursive);
    // Only log targets and identity, never the complete request or token.
    // 在移交请求前提取审计目标，避免记录整个请求中的认证凭据。
    auto target = [&] {
      // 依据请求类型选择可用的路径字段，避免把改名误记为单路径删除。
      if constexpr (std::is_same_v<Req, RemoveReq>)
        // 记录删除路径及递归标志，以便对照实际命中的策略。
        return fmt::format("path={}, recursive={}", req.path, req.recursive);
      else
        // 回收站操作同时保留原位置和目标位置。
        return fmt::format("src={}, dest={}, moveToTrash=true", req.src, req.dest);
    }();
    // 把请求标识、声明的身份和连接来源串在一起，供准入及完成日志关联同一次调用。
    auto context = fmt::format("op={}, uid={}, gid={}, peerIp={}, client={}, requestId={}, target={}",
                               MetaSerde<>::getRpcName(req),
                               req.user.uid,
                               req.user.gid,
                               req.peerIp,
                               req.client,
                               req.uuid,
                               target);
    // Never trust wire clientIp/forward fields to authorize a deletion.
    // 仅对受限操作匹配连接对端，地址缺失、无效或未命中允许网段都会拒绝。
    if (restricted && !policy->allows(req.peerIp)) {
      XLOGF(CRITICAL, "Root access denied: {}, reason=IP not allowed", context);
      // 在调用操作器之前返回权限错误，本次请求不会进入删除事务。
      co_return makeError(MetaCode::kNoPermission, "Root deletion rejected by IP policy");
    }
    // 区分地址命中和操作未受限，放行本身不代表业务操作成功。
    XLOGF(WARN,
          "Root operation admitted: {}, reason={}",
          context,
          restricted ? "IP allowed" : "outside enabled operations");
    // 将请求移交给对应成员函数，等待认证及元数据操作返回后再记录结果。
    auto result = co_await (meta_.*method)(std::move(req));
    // 保留下游失败码，只有成功响应才记为正常完成。
    XLOGF(WARN,
          "Root operation completed: {}, statusCode={}",
          context,
          result.hasError() ? result.error().code() : StatusCode::kOK);
    // 把原响应或错误交还 RPC 框架，便于客户端按实际错误处理。
    co_return result;
  }

  // 操作器由 MetaServer 持有，服务组停止接收和处理请求后才能释放它。
  MetaOperator &meta_;
  // 策略独占白名单重载线程，析构时唤醒并等待线程退出。
  RootAccessPolicy rootAccess_;
};

}  // namespace hf3fs::meta::server
