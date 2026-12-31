#include "fuse/virt/VirtNode.h"

#include <fmt/format.h>
#include <poll.h>

#include "common/utils/StatusCode.h"

namespace hf3fs::fuse {

// 合成仅供内核使用的目录属性，未指定字段沿用默认值。
VirtAttrs makeVirtDir(meta::InodeId id, uint32_t perm) {
  VirtAttrs attrs;
  // 保留注册时分配的编号，便于后续按标签找到服务节点。
  attrs.id = id;
  // 把目录类型位与调用者提供的访问权限合并。
  attrs.mode = S_IFDIR | perm;
  return attrs;
}

// 构造自带目标文本的虚拟链接，后续读取无需访问真实文件。
VirtAttrs makeVirtSymlink(meta::InodeId id, std::string target, uint32_t perm, uint32_t uid, uint32_t gid) {
  VirtAttrs attrs;
  // 链接编号决定后续 getattr 和 forget 的分派目标。
  attrs.id = id;
  // 补上链接类型位，使上层按目标文本长度报告大小。
  attrs.mode = S_IFLNK | perm;
  // 把调用者指定的属主写入应答属性。
  attrs.uid = uid;
  // 保留指定的组编号，与访问请求的业务身份分开传递。
  attrs.gid = gid;
  // 接管目标字符串，使属性离开构造函数后仍可用于 readlink。
  attrs.target = std::move(target);
  return attrs;
}

// 没有按名查找实现时返回不存在，命令目录因此可以再次接收同名创建。
CoTryTask<VirtAttrs> VirtNode::lookup(meta::InodeId, const std::string &name, const meta::UserInfo &) {
  co_return makeError(MetaCode::kNotFound, "virtual node has no entry '" + name + "'");
}

// 节点无法解释该编号时返回不存在，避免构造无依据的属性。
CoTryTask<VirtAttrs> VirtNode::getattr(meta::InodeId ino, const meta::UserInfo &) {
  co_return makeError(MetaCode::kNotFound, fmt::format("virtual node serves no inode {}", ino));
}

// 为自行服务子项且无需引用计数的节点提供逐项刷新方式。
CoTryTask<VirtAttrBatch> VirtNode::getChildrenAttrs(std::span<const meta::InodeId> inos,
                                                    const meta::UserInfo &ui,
                                                    bool) {
  // 为每个请求编号保留一个位置，不安装引用回收函数。
  VirtAttrBatch batch(inos.size());
  // 按输入顺序调用当前节点的虚方法，重复编号也分别处理。
  for (size_t i = 0; i < inos.size(); ++i) {
    // 用本次用户身份重新获取属性，以识别快照生成后的变化。
    auto attrs = co_await getattr(inos[i], ui);
    // 仅把明确的未找到解释为本页中的缺项。
    if (attrs.hasError() && attrs.error().code() == MetaCode::kNotFound) {
      // 保留空位并继续下一项，避免后续属性和名称错配。
      continue;
    }
    // 例如 IOV 槽位已被其他 UID 复用时，statIov 返回权限错误，整页 READDIRPLUS 失败。
    CO_RETURN_ON_ERROR(attrs);
    // 将成功结果放回对应下标供上层打包。
    batch.attrs[i] = std::move(*attrs);
  }
  // 移动交付批次，保留包括缺项在内的原始长度。
  co_return std::move(batch);
}

// 默认返回有效的空快照，允许没有持久子项的命令目录被列举。
CoTryTask<VirtEntries> VirtNode::list(meta::InodeId, const meta::UserInfo &) {
  co_return std::make_shared<std::vector<VirtEntry>>();
}

// 未实现链接命令的节点拒绝创建，避免请求落到真实目录。
CoTryTask<VirtAttrs> VirtNode::symlink(meta::InodeId,
                                       const std::string &,
                                       const std::string &,
                                       const meta::UserInfo &,
                                       const VirtCaller &) {
  co_return makeError(MetaCode::kNoPermission, "symlink not supported by this virtual node");
}

// 默认禁止按名删除虚拟条目，需由管理该资源的节点显式支持。
CoTryTask<void> VirtNode::unlink(meta::InodeId, const std::string &, const meta::UserInfo &) {
  co_return makeError(MetaCode::kNoPermission, "unlink not supported by this virtual node");
}

// 默认拒绝移入，只有定义了移入语义的目标节点才可接受。
CoTryTask<void> VirtNode::renameInto(meta::InodeId, const std::string &, const std::string &, const meta::UserInfo &) {
  co_return makeError(MetaCode::kNoPermission, "rename into this virtual node not supported");
}

// 默认拒绝修改合成属性，防止应答成功却无法保留变更。
CoTryTask<VirtAttrs> VirtNode::setattr(meta::InodeId, const struct stat &, int, const meta::UserInfo &) {
  co_return makeError(MetaCode::kNoPermission, "setattr not supported by this virtual node");
}

// 未提供文件会话的节点拒绝打开，不产生可用于读写的句柄。
CoTryTask<std::unique_ptr<VirtFileHandle>> VirtNode::open(meta::InodeId, int, const meta::UserInfo &) {
  co_return makeError(MetaCode::kNoPermission, "open not supported by this virtual node");
}

// 默认拒绝创建并打开，因此不会产生新编号或查询引用。
CoTryTask<std::pair<VirtAttrs, std::unique_ptr<VirtFileHandle>>> VirtNode::create(meta::InodeId,
                                                                                  const std::string &,
                                                                                  mode_t,
                                                                                  int,
                                                                                  const meta::UserInfo &) {
  co_return makeError(MetaCode::kNoPermission, "create not supported by this virtual node");
}

// 没有读实现时返回权限错误，不能把不支持读取解释成文件结束。
CoTryTask<uint64_t> VirtNode::read(VirtFileHandle &, uint64_t, uint8_t *, uint64_t, storage::client::IOBuffer *) {
  co_return makeError(MetaCode::kNoPermission, "read not supported by this virtual node");
}

// 默认拒绝写入，不向上层报告已消费的字节。
CoTryTask<uint64_t> VirtNode::write(VirtFileHandle &,
                                    uint64_t,
                                    const uint8_t *,
                                    uint64_t,
                                    storage::client::IOBuffer *,
                                    uint64_t) {
  co_return makeError(MetaCode::kNoPermission, "write not supported by this virtual node");
}

// 未定义同步语义时对 flush 和 fsync 均返回权限错误。
CoTryTask<void> VirtNode::sync(VirtFileHandle &, bool, uint64_t) {
  co_return makeError(MetaCode::kNoPermission, "sync not supported by this virtual node");
}

// 未知控制操作返回不支持，由上层转换为对应的系统错误。
CoTryTask<void> VirtNode::ioctl(VirtFileHandle &, unsigned int, std::span<const char>) {
  co_return makeError(StatusCode::kNotSupported, "ioctl not supported by this virtual node");
}

// 默认掩码与 replyDefaultPoll 一致，当前 FUSE 入口只对 poll-ior 调用节点的轮询钩子。
CoTryTask<unsigned> VirtNode::poll(VirtFileHandle &, std::function<int()>) {
  co_return POLLIN | POLLOUT | POLLRDNORM | POLLWRNORM;
}

// 默认关闭无需异步收尾，具体句柄仍会随外层对象销毁。
CoTask<void> VirtNode::release(meta::InodeId, VirtFileHandle &) { co_return; }

// 无查询计数的节点收到内核归还通知时无需释放条目。
CoTask<void> VirtNode::forget(meta::InodeId, uint64_t) { co_return; }

// 普通虚拟目录不登记打开进程，由外层保存目录句柄。
CoTask<void> VirtNode::opendir(DirHandle &) { co_return; }

// 默认无需按进程清扫，目录快照寿命由句柄的共享引用决定。
CoTask<void> VirtNode::releasedir(DirHandle &) { co_return; }

}  // namespace hf3fs::fuse
