#pragma once

#include <string>

#include "fbs/meta/Common.h"

// libfuse requires the API version to be picked before its headers are read;
// keep the value in lockstep with FuseClients.h (redefining to the same value
// is fine when both are included)
// 在引入低层接口前选择与客户端一致的 libfuse API 版本。
#define FUSE_USE_VERSION 312
#include "fuse_lowlevel.h"

namespace hf3fs::fuse {
// kernel inode number <-> InodeId. the kernel fixes the root nodeid
// (FUSE_ROOT_ID), so the tree roots swap places with their raw values
// 把内核请求中的挂载根和垃圾回收树根编号还原为元数据标识。
meta::InodeId real_ino(fuse_ino_t ino);
// 把元数据标识转成内核回包和缓存通知使用的节点号。
fuse_ino_t linux_ino(meta::InodeId ino);

// ask the kernel to drop a cached inode / dentry. shared by the fuse
// handlers and the virtual nodes (the one fuse-adjacent thing a node may do)
// 同步请求内核将节点属性标为失效，保留数据页，不向调用方返回发送状态。
void notify_inval_inode(meta::InodeId inodeId);
// 按父目录和名称同步通知内核，调用方需要异步执行时自行投递到 FuseNotifier。
void notify_inval_entry(meta::InodeId parent, std::string name);
}  // namespace hf3fs::fuse
