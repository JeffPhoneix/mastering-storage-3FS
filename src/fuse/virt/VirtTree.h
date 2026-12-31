#pragma once

#include <memory>
#include <string>

#include "fuse/virt/StaticVirtDir.h"

namespace hf3fs::fuse {

// the name of /3fs-virt; the fuse handlers inject it into the fs root
// listing and lookups
// 根目录查名和列举共用这个入口名，保证两种路径看到同一挂载点。
extern const std::string virtDir;
// the meta-shaped inode of /3fs-virt, kept ONLY for injecting the entry into
// the fs root listing (ensureReaddirState seeds it at index 0), where it must
// ride the meta-shaped
// readdir pipeline of the real parent dir. everything else - getattr,
// lookup replies - answers from the virt tree's own VirtAttrs.
// 仅用于把虚拟根插入真实根目录的枚举流程，普通虚拟查询使用 VirtAttrs。
extern const meta::Inode virtDirInode;

// the virtual inode tree, mounted as /3fs-virt under the fs root.
// adding a new virtual node = implement VirtNode in its own file next to
// this one (answering getattr for every id it serves, including its own
// dir) + one addChild line in virtTree() (the dentry: name + the id of the
// node's own tag, see the layout in fbs/meta/Common.h) + its tag case in
// virtNodeOf. child order is the listing order of /3fs-virt.
// 虚拟根独占六个固定子节点，树中对应的裸指针供标签分派借用，Blob 节点由树单独持有。
struct VirtTree {
  // 虚拟根使用保留编号和只读遍历权限，注册次序决定子项顺序。
  StaticVirtDir root{makeVirtDir(meta::InodeId::virt(), 0555)};
  // 借用递归删除节点，同时处理临时结果链接的引用回收。
  VirtNode *rmRf;
  // 借用共享内存目录节点，注册项、信号量和轮询文件共用该入口。
  VirtNode *iovs;
  // 借用配置查询节点，配置读写返回的条目都在这里取属性。
  VirtNode *getConf;
  // 借用接收配置更新命令的目录节点。
  VirtNode *setConf;
  // 借用只提供构建版本链接的节点。
  VirtNode *version;
  // 借用元数据 JSON 控制文件节点，所有打开实例共享其配额。
  VirtNode *metaJson;
  // the blob nodes are not mounted under /3fs-virt: blob dirs are real dirs
  // anywhere in the tree (content dispatch), their entries tag kBlob
  // 持有接管真实 Blob 目录内容操作的节点。
  std::unique_ptr<VirtNode> blobDir;
  // 持有按虚拟编号服务 Blob 文件的节点。
  std::unique_ptr<VirtNode> blobFile;
  // 持有原子写入入口目录，供 Blob 子树按标签访问。
  std::unique_ptr<VirtNode> blobAtomicPut;
  // 持有处理 Blob 删除命令的节点。
  std::unique_ptr<VirtNode> blobDelete;
  // 持有 Blob 用户态批量 I/O 控制文件的服务节点。
  std::unique_ptr<VirtNode> blobUsrbio;  // BlobUsrbioNode, the `.hf3fs_usrbio` control files
};

// 首次访问构造整棵树，后续返回同一实例。
VirtTree &virtTree();

// route a virtual inode id to the node serving it - a pure switch on the
// id's tag (see the layout in fbs/meta/Common.h). null for virtual ids no
// node serves. callers must check ino.isVirt() first.
// 调用方先确认是虚拟编号，未知标签返回空指针。
VirtNode *virtNodeOf(meta::InodeId ino);

// second-layer content dispatch: the
// node, if any, claiming this *real* meta inode by its content - a pure
// function of the inode snapshot, no state, no IO. The claiming node serves
// the directory's content operations (lookup/list/create/unlink)
// addressed by the real id; the inode's identity operations (getattr/setattr/
// rename/statfs) stay on the normal meta path. null = unclaimed.
// 按真实 inode 的目录类型和挂载能力判定是否接管内容操作。
VirtNode *virtNodeOfInode(const meta::Inode &inode);
}  // namespace hf3fs::fuse
