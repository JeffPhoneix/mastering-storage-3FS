#include "fuse/virt/SetConfNode.h"

#include "fuse/AsyncFuse.h"

namespace hf3fs::fuse {
namespace {
// 引用当前挂载共享的配置实例，更新结果也供后续 FUSE 请求读取。
FuseClients &d = AsyncFuse::getFuseClientsInstance();
}

// 只给固定的 set-conf 目录构造属性。
CoTryTask<VirtAttrs> SetConfNode::getattr(meta::InodeId ino, const meta::UserInfo &ui) {
  // 精确比较目录编号，避免把同标签的未知载荷当成写入口。
  if (ino == meta::InodeId::setConf()) {  // the dir this node is exposed as
    // 允许各用户在目录内发出创建命令，键和值仍由配置层校验。
    co_return makeVirtDir(ino, 0777);
  }
  // 其余编号沿用基类的不存在错误。
  co_return co_await VirtNode::getattr(ino, ui);
}

// 借 symlink 一次传入配置键和值，无需在目录内持久化链接。
CoTryTask<VirtAttrs> SetConfNode::symlink(meta::InodeId,
                                          const std::string &link,
                                          const std::string &name,
                                          const meta::UserInfo &userInfo,
                                          const VirtCaller &) {
  // 系统键更新全局配置，用户键在锁内更新对应 UID 的副本并记录覆盖项。
  auto attrs = d.userConfig.setConfig(name.c_str(), link.c_str(), userInfo);
  // 全局只读时 usr.readonly 只接受文本 true，校验或更新失败都直接交回 AsyncFuse。
  CO_RETURN_ON_ERROR(attrs);
  // Setting a config is a command, not a persistent directory entry. Force
  // the next symlink to revalidate the name through lookup (which returns
  // ENOENT), so consecutive updates do not fail with a cached EEXIST.
  // 仅清零名称缓存期限，同名创建重新查找时由基类 lookup 返回 ENOENT。
  attrs->entryTimeout = 0.0;
  // 返回属性用传入值计算链接长度，内核再凭 get-conf 编号执行 readlink 时才取得格式化的当前值。
  co_return attrs;
}

}  // namespace hf3fs::fuse
