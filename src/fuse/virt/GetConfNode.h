#pragma once

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// /3fs-virt/get-conf: read config entries as symlinks
// 把可查询的挂载配置映射成符号链接，调用者通过 readlink 取得值。
class GetConfNode : public VirtNode {
 public:
  // 按带 sys. 或 usr. 前缀的键查询当前用户可见的配置。
  CoTryTask<VirtAttrs> lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) override;
  // 区分目录本身与配置项，后者也接受 set-conf 返回的编号。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 先列系统键再列用户键，未单独设置过的用户键也会列出。
  CoTryTask<VirtEntries> list(meta::InodeId ino, const meta::UserInfo &ui) override;
};
}  // namespace hf3fs::fuse
