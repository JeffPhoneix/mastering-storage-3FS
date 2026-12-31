#include "FuseRequestObservation.h"

#include <cerrno>
#include <folly/hash/Hash.h>
#include <string_view>

#include "FuseRequestContext.h"

#define FUSE_USE_VERSION 312
#include "fuse_lowlevel.h"

namespace hf3fs::fuse {
// 在名称仍由回调持有时计算查找键，凭据不保留名称指针。
MetadataRequestObserver::Ticket observeLookup(MetadataRequestObserver &observer,
                                              fuse_req *req,
                                              uint64_t parent,
                                              const char *name,
                                              SteadyTime arrival) {
  // 按挂载映射取有效用户和组，保持与请求处理使用的身份一致。
  const auto ctx = getRequestContext(req);
  // 按父节点、名称内容及用户组身份合成键，用入口时间登记查找。
  return observer.begin(MetadataRequestObserver::Op::Lookup,
                        folly::hash::hash_combine(parent, std::string_view(name), ctx.uid, ctx.gid),
                        arrival);
}

// 按节点及调用身份登记取属性事件，不把打开句柄作为判重维度。
MetadataRequestObserver::Ticket observeGetattr(MetadataRequestObserver &observer,
                                               fuse_req *req,
                                               uint64_t ino,
                                               SteadyTime arrival) {
  // 从尚未回复的请求中复制映射后的凭据。
  const auto ctx = getRequestContext(req);
  // 将内核节点号与用户、组编号一起散列，同一节点的不同身份分别观察。
  return observer.begin(MetadataRequestObserver::Op::Getattr,
                        folly::hash::hash_combine(ino, ctx.uid, ctx.gid),
                        arrival);
}

// 在发送目录项前结算业务结果，将负缓存回复也归入未找到。
int observedReplyEntry(fuse_req *req, const fuse_entry_param *entry, MetadataRequestObserver::Ticket *ticket) {
  // 有凭据才计数，节点号为零表示负目录项，即使走正常回包接口也按 ENOENT 统计。
  if (ticket) ticket->finish(entry->ino ? 0 : ENOENT, entry->attr.st_mode);
  // 透传发送状态，虚拟节点查找在发送失败时据此归还预记的查找引用。
  return fuse_reply_entry(req, entry);
}

// 先从成功属性提取节点类型，再交由 libfuse 发送。
int observedReplyAttr(fuse_req *req, const struct stat *attr, double timeout, MetadataRequestObserver::Ticket *ticket) {
  // 借用的凭据可为空，内部复用取属性逻辑时无需额外计数。
  if (ticket) ticket->finish(0, attr->st_mode);
  // 缓存超时只影响内核属性有效期，不改变观测桶宽。
  return fuse_reply_attr(req, attr, timeout);
}

// 把错误应答纳入同一观测流程，发送状态仍由 libfuse 返回。
int observedReplyError(fuse_req *req, int error, MetadataRequestObserver::Ticket *ticket) {
  // 仅在有凭据时按传入错误码结算，不为失败推断文件类型。
  if (ticket) ticket->finish(error);
  // 发送原始 errno，发送失败不会改写已记录的业务分类。
  return fuse_reply_err(req, error);
}
}  // namespace hf3fs::fuse
