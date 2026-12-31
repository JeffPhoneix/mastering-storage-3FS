#pragma once

#include <poll.h>

#include "fbs/meta/Common.h"
#define FUSE_USE_VERSION 312
#include "fuse_lowlevel.h"

namespace hf3fs::fuse {
// 返回真表示请求已消费，轮询句柄仍由调用方释放。
inline bool replyDefaultPoll(fuse_req_t req, meta::InodeId ino) {
  // IOR 节点交给 handlePoll，提供唤醒句柄时先登记订阅再检查完成队列。
  if (ino == meta::InodeId::iorPoll()) return false;
  // Virtual directories carry DirHandle, not FileHandle. ENOSYS would disable
  // polling for the entire mount, including IOR descriptors.
  // 其余节点直接报告普通读写就绪，无须把目录句柄解释成文件句柄。
  fuse_reply_poll(req, POLLIN | POLLOUT | POLLRDNORM | POLLWRNORM);
  // 即使回包发送失败也不再把同一请求交给异步处理器。
  return true;
}
}  // namespace hf3fs::fuse
