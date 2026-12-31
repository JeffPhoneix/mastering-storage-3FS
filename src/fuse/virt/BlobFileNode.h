#pragma once

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {

// VirtNode serving blob *entry* vinos for
// getattr/forget, the data plane (open/read/write/sync/release) and
// setattr. Reached through the first-layer tag dispatch (VirtTag::kBlob);
// every answer comes from the vino's current generation state in
// FuseClients::blobTable - session progress is never exposed through stat.
// 按对象虚拟编号处理文件请求，打开句柄各自保存读版本或写会话。
class BlobFileNode : public VirtNode {
 public:
  // 普通条目重新查询索引，私有条目只展示其发布状态允许的属性。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 归还内核查找引用，打开计数独立维持句柄所需的绑定。
  CoTask<void> forget(meta::InodeId ino, uint64_t n) override;

  // 普通编号可打开读会话或截断替换会话，私有编号不能再次打开。
  CoTryTask<std::unique_ptr<VirtFileHandle>> open(meta::InodeId ino, int flags, const meta::UserInfo &ui) override;
  // 偏移和长度均按字节计，普通读句柄首次非零长度读取时选版，读写句柄只读自己的写入。
  CoTryTask<uint64_t> read(VirtFileHandle &fh,
                           uint64_t off,
                           uint8_t *data,
                           uint64_t len,
                           storage::client::IOBuffer *buffer) override;
  // 首次写入确定会话所有者，写成功只表示会话接收了该范围的数据。
  CoTryTask<uint64_t> write(VirtFileHandle &fh,
                            uint64_t off,
                            const uint8_t *data,
                            uint64_t len,
                            storage::client::IOBuffer *buffer,
                            uint64_t lockOwner) override;
  // 显式同步无需匹配写者，写入后的关闭刷新只有匹配所有者才能发起收尾。
  CoTryTask<void> sync(VirtFileHandle &fh, bool isFsync, uint64_t lockOwner) override;
  // 首写和收尾前可选择提交方式，自动刷新空对象后仍可切换，原子写入口只接受手动模式。
  CoTryTask<void> ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input) override;
  // 最后释放只清理会话和打开引用，遗漏关闭刷新的自动写入不会在此补交。
  CoTask<void> release(meta::InodeId ino, VirtFileHandle &fh) override;
  // 禁止通过改大小启动替换，其他属性请求仅可按配置忽略。
  CoTryTask<VirtAttrs> setattr(meta::InodeId ino,
                               const struct stat &attr,
                               int toSet,
                               const meta::UserInfo &ui) override;
};
}  // namespace hf3fs::fuse
