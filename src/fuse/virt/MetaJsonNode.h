#pragma once

#include <functional>

#include "fuse/virt/VirtNode.h"

namespace hf3fs::fuse {
// Transport for the server-registered JSON operations (capabilities, chown).
// Supports two mutually exclusive modes per open handle:
// - Inline control channel (O_RDONLY or O_RDWR + ioctl(capacity > 0)): stateless, concurrent,
//   no session slot or byte budget consumed.
// - Large write/read session (O_RDWR + write + ioctl(capacity == 0) + read): one opaque
//   request/response up to 16 MiB, lazily acquiring a session slot and byte budget on first write.
// 同一次打开只能选择内联 ioctl 或分段会话，两种通道不共享请求正文。
class MetaJsonNode : public VirtNode {
 public:
  // 执行器接收打开者身份和移交的请求字符串，异步返回响应正文或错误。
  using Execute = std::function<CoTryTask<std::string>(const meta::UserInfo &, std::string)>;
  // 默认最多同时占用 256 个大请求会话槽，单纯打开不计入。
  static constexpr size_t kMaxSessions = 256;
  // 同一节点默认共用 256 MiB 正文额度，按已记账字节数限制。
  static constexpr size_t kMaxTotalBytes = 256 * 1024 * 1024;

  // 注入大请求的提交回调和跨句柄共享的两项配额。
  explicit MetaJsonNode(Execute execute, size_t maxSessions = kMaxSessions, size_t maxTotalBytes = kMaxTotalBytes);
  // 供 AsyncFuse 在发送内联请求前锁定通道，重复内联允许并发。
  Result<Void> enterInline(VirtFileHandle &fh) const;
  // 只报告控制文件自身属性，响应大小属于各自句柄。
  CoTryTask<VirtAttrs> getattr(meta::InodeId ino, const meta::UserInfo &ui) override;
  // 只读打开限用内联通道，读写打开由内联请求、取得槽位的首次写入或零容量提交选定模式。
  CoTryTask<std::unique_ptr<VirtFileHandle>> open(meta::InodeId ino, int flags, const meta::UserInfo &ui) override;
  // 提交成功后按偏移读取响应，可分次读取或重读。
  CoTryTask<uint64_t> read(VirtFileHandle &fh,
                           uint64_t off,
                           uint8_t *data,
                           uint64_t len,
                           storage::client::IOBuffer *buffer) override;
  // 从字节偏移零开始连续追加，单请求最多 16 MiB，写成功只确认本段已缓存。
  CoTryTask<uint64_t> write(VirtFileHandle &fh,
                            uint64_t off,
                            const uint8_t *data,
                            uint64_t len,
                            storage::client::IOBuffer *buffer,
                            uint64_t lockOwner) override;
  // 关闭前的 flush 不提交命令，显式 fsync 返回不支持。
  CoTryTask<void> sync(VirtFileHandle &fh, bool isFsync, uint64_t lockOwner) override;
  // 仅接收零容量提交命令，重复提交复用该句柄的终态。
  CoTryTask<void> ioctl(VirtFileHandle &fh, unsigned int cmd, std::span<const char> input) override;

 private:
  // 节点内共享执行器和跨会话配额的定义留在实现文件。
  struct State;
  // 每次打开独立保存模式、请求或响应以及完成状态。
  struct Session;
  // 节点和打开的会话共同持有计数器，析构归还额度时仍可访问。
  std::shared_ptr<State> state_;
};
}  // namespace hf3fs::fuse
