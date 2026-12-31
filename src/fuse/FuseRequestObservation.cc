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
  // 只散列名称内容和父节点、用户、组编号，同一身份的不同进程可命中同一个键。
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
  // 普通查找返回 kNotFound 且 negative_timeout 非零时，handle_error 用零节点号回复，仍按 ENOENT 统计。
  if (ticket) ticket->finish(entry->ino ? 0 : ENOENT, entry->attr.st_mode);
  // 目录内容由节点接管时，handleLookup 见负返回值会尝试调用对应节点的 forget 归还一次引用。
  return fuse_reply_entry(req, entry);
}

// 先从成功属性提取节点类型，再交由 libfuse 发送。
int observedReplyAttr(fuse_req *req, const struct stat *attr, double timeout, MetadataRequestObserver::Ticket *ticket) {
  // setattr 借用 handleGetattr 回复新属性时不传凭据，避免多记一次内核 getattr。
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
