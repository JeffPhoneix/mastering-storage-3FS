#pragma once

#include <optional>

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// /3fs-virt/iovs: shared memory iov / io ring registration
// 把共享内存与 I/O 环注册映射成链接操作，另提供轮询控制文件。
class IovsNode : public VirtNode {
 public:
  // 优先解析固定名称和提交信号量别名，再按用户查询注册表。
  CoTryTask<VirtAttrs> lookup(meta::InodeId parent, const std::string &name, const meta::UserInfo &ui) override;
  // 按编号重建目录、控制文件或当前注册项的属性。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 返回提交信号量、当前用户的注册项及两个固定控制入口。
  CoTryTask<VirtEntries> list(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 用名称传入注册参数，链接目标可为共享内存路径或调用线程的描述符。
  CoTryTask<VirtAttrs> symlink(meta::InodeId parent,
                               const std::string &link,
                               const std::string &name,
                               const meta::UserInfo &userInfo,
                               const VirtCaller &caller) override;
  // 按用户撤销注册，若是环还需从环表移除。
  CoTryTask<void> unlink(meta::InodeId parent, const std::string &name, const meta::UserInfo &userInfo) override;
  // 只允许以只读方式打开启用的 poll-ior 文件。
  CoTryTask<std::unique_ptr<VirtFileHandle>> open(meta::InodeId ino, int flags, const meta::UserInfo &ui) override;
  // 用命令中的 UUID 把打开句柄一次性绑定到同用户的活动环。
  CoTryTask<void> ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input) override;
  // 查询完成队列是否可读，并按需接管内核唤醒回调。
  CoTryTask<unsigned> poll(VirtFileHandle &fh, std::function<int()> notify) override;
  // 按打开进程及其启动时间登记目录句柄数。
  CoTask<void> opendir(DirHandle &dh) override;
  // 同一进程最后一次释放目录时尝试清扫其遗留注册。
  CoTask<void> releasedir(DirHandle &dh) override;

 private:
  // the dynamic entries this dir serves: the submit-ios semaphores and the
  // registered iovs
  // 外层为空表示编号无法解析，内层错误表示已识别但条目不可访问。
  std::optional<Result<VirtAttrs>> dynEntry(meta::InodeId ino, const meta::UserInfo &ui);
};
}  // namespace hf3fs::fuse
