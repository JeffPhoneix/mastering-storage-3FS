#pragma once

#include "MetadataRequestObserver.h"

// 观测入口仅借用尚未回复的低层请求。
struct fuse_req;
// 目录项回包同时提供节点号和模式位，供完成时分类。
struct fuse_entry_param;

namespace hf3fs::fuse {
// 在查找回调入口按父目录、名称和映射身份登记，返回可移动的应答凭据。
MetadataRequestObserver::Ticket observeLookup(MetadataRequestObserver &observer,
                                              fuse_req *req,
                                              uint64_t parent,
                                              const char *name,
                                              SteadyTime arrival);
// 在取属性入口以节点号和映射身份判重，沿用回调捕获的到达时间。
MetadataRequestObserver::Ticket observeGetattr(MetadataRequestObserver &observer,
                                               fuse_req *req,
                                               uint64_t ino,
                                               SteadyTime arrival);

// Handler coroutines own tickets by value. Awaited helpers borrow this pointer;
// nullptr leaves replies from other operations unobserved.
// 先按正负目录项分类，再返回 libfuse 发送结果供调用方判断是否回退引用。
int observedReplyEntry(fuse_req *req, const fuse_entry_param *entry, MetadataRequestObserver::Ticket *ticket);
// 按成功属性结算可选凭据，原样传递内核缓存时长。
int observedReplyAttr(fuse_req *req, const struct stat *attr, double timeout, MetadataRequestObserver::Ticket *ticket);
// 用实际回复的 errno 结束观测，未提供凭据时仍正常发送。
int observedReplyError(fuse_req *req, int error, MetadataRequestObserver::Ticket *ticket);
}  // namespace hf3fs::fuse
