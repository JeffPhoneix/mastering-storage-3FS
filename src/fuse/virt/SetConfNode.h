#pragma once

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// /3fs-virt/set-conf: set config by creating symlinks. the created entries
// are canonical get-conf ids (tag kGetConf), so GetConfNode serves them
// 把创建链接解释为修改配置的命令，目录本身不保存创建记录。
class SetConfNode : public VirtNode {
 public:
  // 本节点只负责写入口目录的属性，配置项编号归查询节点。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 用名称选键、链接目标传值，按映射后的用户身份更新配置。
  CoTryTask<VirtAttrs> symlink(meta::InodeId parent,
                               const std::string &link,
                               const std::string &name,
                               const meta::UserInfo &userInfo,
                               const VirtCaller &caller) override;
};
}  // namespace hf3fs::fuse
