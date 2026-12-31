#pragma once

#include "fuse/BlobDir.h"
#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// 控制文件需要持有缓存节点，以便在其用户打开表中登记权限。
struct RcInode;

// The materialized snapshot of the blob directory `dirId` from FuseClients::inodes:
// kNotFound when the inode is not cached or not a blob directory, an error for an
// unsupported directory format. `routed`: content dispatch has proved `dirId` a blob
// directory, so anything else is a bug; ids from USRBIO submissions are unproved.
// `rcinode`, when given, receives the cached inode on success.
// 仅从缓存取对象目录快照，队列传入 routed=false 仍校验类型，另取节点引用核对用户打开记录。
CoTryTask<meta::Inode> blobDirInode(meta::InodeId dirId,
                                    bool routed = true,
                                    std::shared_ptr<RcInode> *rcinode = nullptr);

// VirtNode serving blob directories' *content* operations
// including lookup/list and create/unlink.
// Reached through the second-layer content dispatch
// (virtNodeOfInode), addressed by the directory's real inode id - the
// addressing inputs (dirId + the immutable layout) come from the
// materialized snapshot in FuseClients::inodes, which content dispatch just
// proved to exist. The directory's identity operations (getattr/setattr/
// rename/statfs) never come here - they stay on the normal meta path.
// 真实目录的内容请求在这里转为对象索引操作，目录自身属性仍归元数据服务。
class BlobDirNode : public VirtNode {
 public:
  // 按保留名分派操作入口，普通名称命中索引后取得一份查找引用。
  CoTryTask<VirtAttrs> lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) override;
  // 返回可分页使用的条目快照，最后一个持有者负责释放绑定。
  CoTryTask<VirtEntries> list(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 按输入位置返回普通绑定的缓存属性，缺失项留空，retain 为真时只给有效项增加查找引用。
  CoTryTask<VirtAttrBatch> getChildrenAttrs(std::span<const meta::InodeId> inos,
                                            const meta::UserInfo &ui,
                                            bool retain) override;
  // 从真实目录发起整对象写入，返回临时属性和独占的会话句柄。
  CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> create(meta::InodeId parent,
                                                                          const std::string &name,
                                                                          mode_t mode,
                                                                          int flags,
                                                                          const meta::UserInfo &ui) override;
  // 按名称删除已提交对象，目标缺失时向内核报告不存在。
  CoTryTask<void> unlink(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) override;

  // Shared put setup; the snapshot always addresses a real blob directory.
  // 普通创建和原子写入口共用此路径，独占标志优先，来源决定能否省略截断标志及如何提交。
  static CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> createPut(const meta::Inode &dir,
                                                                                    const std::string &name,
                                                                                    int flags,
                                                                                    const meta::UserInfo &ui,
                                                                                    BlobPutContext::Origin origin);
};
}  // namespace hf3fs::fuse
