#pragma once

#include "MetadataRequestObserver.h"

// 观测入口仅借用尚未回复的低层请求。
struct fuse_req;
// 目录项回包同时提供节点号和模式位，供完成时分类。
struct fuse_entry_param;

namespace hf3fs::fuse {
// 在入队前按内核父节点号、名称和映射后的 UID、GID 登记，返回随处理协程移动的观测凭据。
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
// 发送前按正负目录项结算观测，返回值只表示 libfuse 的发送结果。
int observedReplyEntry(fuse_req *req, const fuse_entry_param *entry, MetadataRequestObserver::Ticket *ticket);
// 按成功回复的节点类型结算观测，timeout 以秒为单位传给内核。
int observedReplyAttr(fuse_req *req, const struct stat *attr, double timeout, MetadataRequestObserver::Ticket *ticket);
// 用实际回复的 errno 结束观测，未提供凭据时仍正常发送。
int observedReplyError(fuse_req *req, int error, MetadataRequestObserver::Ticket *ticket);
}  // namespace hf3fs::fuse
