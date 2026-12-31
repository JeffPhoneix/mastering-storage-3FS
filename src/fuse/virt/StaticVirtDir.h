#pragma once

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// A virtual directory with a fixed set of named children (/3fs-virt is one).
// It is itself the node serving the directory's own inode, and its children
// registration is pure dentries: (name, id) plus ownership of the child
// node. A child's attributes are the child node's business - lookup/list
// fetch them through the child's getattr, nothing is stored here.
// 固定目录拥有各子节点，目录项只登记入口编号，属性由子节点实时提供。
class StaticVirtDir : public VirtNode {
 public:
  // 保存目录自身的属性副本，后续查自身无需遍历子项。
  explicit StaticVirtDir(VirtAttrs self)
      : self_(std::move(self)) {}

  // Expose the child's permanent entry id (lifetime = the owned node).
  // These fixed entries need no per-entry reference counting.
  // Returns the node so mounts can be chained.
  // 建树时接管子节点并返回借用指针，供按标签分派时直接访问。
  VirtNode *addChild(std::string name, meta::InodeId id, std::unique_ptr<VirtNode> node) {
    // 扩容会移动整条 Child 记录，智能指针指向的节点地址保持不变。
    children_.push_back(Child{std::move(name), id, std::move(node)});
    // 返回堆上节点的地址，其有效期由目录持有的智能指针决定。
    return children_.back().node.get();
  }

  // the dir itself
  // 只接受构造时登记的目录编号。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // the children by name, attributes from their nodes
  // 按名称选择第一个匹配项，用请求用户身份向子节点取属性。
  CoTryTask<VirtAttrs> lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) override;
  // the children, attributes from their nodes
  // 按注册顺序列出所有子项，任一取属性失败都会中止枚举。
  CoTryTask<VirtEntries> list(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 按请求顺序刷新子项属性，固定入口无需因 retain 增加引用。
  CoTryTask<VirtAttrBatch> getChildrenAttrs(std::span<const meta::InodeId> inos,
                                            const meta::UserInfo &ui,
                                            bool retain) override;

 private:
  // 目录自己的编号和权限独立于子项列表。
  VirtAttrs self_;
  // 每条注册记录把路径分量和固定编号关联到同一个服务节点。
  struct Child {
    // 查找时逐字匹配的单个目录项名。
    std::string name;
    // 传给子节点 getattr 的入口编号，可能与节点内部条目的标签相同。
    meta::InodeId id;
    // 目录独占子节点，树中的分派指针只借用它。
    std::unique_ptr<VirtNode> node;
  };
  // 初始化后只读，遍历次序决定目录快照中的位置。
  std::vector<Child> children_;
};
}  // namespace hf3fs::fuse
