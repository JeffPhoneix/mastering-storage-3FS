#pragma once

#include "FuseClients.h"
#include "FuseConfig.h"
#include "MetadataRequestObserver.h"
#include "WritePayload.h"
#include "common/utils/DynamicCoroutinesPool.h"
#include "common/utils/RequestInfo.h"

namespace hf3fs::fuse {
// 挂载进程的异步操作入口，接收低层回调转交的请求并负责最终应答。
class AsyncFuse {
 public:
  // 禁止复制，节点表和工作池只由同一个实例持有。
  AsyncFuse(const AsyncFuse &) = delete;
  // 不允许赋值替换正在服务的挂载状态。
  AsyncFuse &operator=(const AsyncFuse &) = delete;
  // 禁止移动，已投递协程可能仍引用当前对象。
  AsyncFuse(AsyncFuse &&) = delete;
  // 保持单例及其客户端成员的地址稳定。
  AsyncFuse &operator=(AsyncFuse &&) = delete;

  // 低层回调和挂载初始化通过同一入口获取操作对象。
  static AsyncFuse &getInstance() {
    // 首次访问时构造实例，后续请求共用它。
    static AsyncFuse instance;
    return instance;
  }

  // 向挂载其他组件提供同一份客户端、节点表和通知状态。
  static FuseClients &getFuseClientsInstance() { return getInstance().d; }

  // 根据挂载配置创建并启动消费请求的协程池。
  void init(const FuseConfig &config);
  // 只执行一次停机流程，先调用工作池的停止等待接口，再关闭挂载通知。
  void stop();

  // 建立连接时协商内核能力、请求容量和时间粒度。
  void handleInit(void *userdata, struct fuse_conn_info *conn);
  // 连接销毁时进入与显式停机共用的清理路径。
  void handleDestroy(void *userdata);
  // 按父目录和名称查找，观测票据可随请求传到最终应答。
  CoTask<void> handleLookup(fuse_req_t req,
                            fuse_ino_t fparent,
                            const std::string name,
                            std::optional<MetadataRequestObserver::Ticket> ticket = std::nullopt);
  // 归还指定数量的内核查找引用，以无应答方式结束请求。
  CoTask<void> handleForget(fuse_req_t req, fuse_ino_t fino, uint64_t nlookup);
  // attrTimeout overrides the configured one, e.g. 0 when the reply answers a SETATTR.
  // 获取节点属性，调用者可覆盖真实节点此次回复的缓存秒数。
  CoTask<void> handleGetattr(fuse_req_t req,
                             fuse_ino_t fino,
                             std::optional<struct fuse_file_info> fi,
                             std::optional<MetadataRequestObserver::Ticket> ticket = std::nullopt,
                             std::optional<double> attrTimeout = std::nullopt);
#ifndef FUSE_READ_ONLY
  // 真实节点按权限、长度、时间的顺序修改，后续步骤失败不撤销已成功的变更。
  CoTask<void> handleSetattr(fuse_req_t req,
                             fuse_ino_t fino,
                             struct stat attr,
                             int to_set,
                             std::optional<struct fuse_file_info> fi);
#endif
  // 返回符号链接中保存的目标串，不解析目标指向的节点。
  CoTask<void> handleReadlink(fuse_req_t req, fuse_ino_t fino);
#ifndef FUSE_READ_ONLY
  // 创建普通文件或受支持的特殊节点，只交付目录项。
  CoTask<void> handleMknod(fuse_req_t req, fuse_ino_t fparent, const std::string name, mode_t mode, dev_t rdev);
  // 在指定父目录下建立子目录并返回查找引用。
  CoTask<void> handleMkdir(fuse_req_t req, fuse_ino_t fparent, const std::string name, mode_t mode);
#endif
  // 删除父目录中的指定名称，虚拟内容由其服务节点解释。
  CoTask<void> handleUnlink(fuse_req_t req, fuse_ino_t fparent, const std::string name);
#ifndef FUSE_READ_ONLY
  // 非递归移除真实目录中的子目录。
  CoTask<void> handleRmdir(fuse_req_t req, fuse_ino_t fparent, const std::string name);
#endif
  // 将目标文本和新名称分开传入，支持虚拟节点定义的链接操作。
  CoTask<void> handleSymlink(fuse_req_t req, const std::string link, fuse_ino_t fparent, const std::string name);
#ifndef FUSE_READ_ONLY
  // 按源和目标父目录分派移动，非零标志需满足扩展重命名约束。
  CoTask<void> handleRename(fuse_req_t req,
                            fuse_ino_t fparent,
                            const std::string name,
                            fuse_ino_t fnewparent,
                            const std::string newname,
                            unsigned int flags);
  // 为已有真实节点在目标目录增加硬链接。
  CoTask<void> handleLink(fuse_req_t req, fuse_ino_t fino, fuse_ino_t fnewparent, const std::string newname);
#endif
  // 返回真表示已在回调线程消费打开请求，返回假才需排队。
  bool tryHandleOpen(fuse_req_t req, fuse_ino_t fino, struct fuse_file_info &fi);
  // 打开真实或虚拟文件，成功时把句柄地址交给内核保存。
  CoTask<void> handleOpen(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi);
  // 轮询入口可接管等待句柄以便日后唤醒内核，本次应答只返回当前就绪事件。
  CoTask<void> handlePoll(fuse_req_t req,
                          fuse_ino_t fino,
                          std::optional<struct fuse_file_info> fi,
                          std::shared_ptr<fuse_pollhandle> ph);
  // 普通文件按字节偏移读取，启用末尾补零时再区分页缓存读与直接读的返回边界。
  CoTask<void> handleRead(fuse_req_t req,
                          fuse_ino_t fino,
                          size_t size,
                          off_t off,
                          std::optional<struct fuse_file_info> fi);
  // 接管回调复制的载荷，普通文件直写可返回短写，缓冲写全长应答时尾段可能仍在内存中。
  CoTask<void> handleWrite(fuse_req_t req,
                           fuse_ino_t fino,
                           WritePayload buffer,
                           off_t off,
                           std::optional<struct fuse_file_info> fi);
  // 刷新描述符关联状态，保留句柄直到最终释放。
  CoTask<void> handleFlush(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi);
  // 仅在能立即确认无需刷写时应答，返回假由异步路径继续。
  bool tryHandleFlush(fuse_req_t req, fuse_ino_t fino, const struct fuse_file_info &fi);
  // 尝试直接回收无异步清理责任的只读句柄，成功后不可再释放。
  bool tryHandleRelease(fuse_req_t req, fuse_ino_t fino, const struct fuse_file_info &fi);
  // 接回句柄并在退出时销毁，普通文件只回收空缓冲，可写打开还要归还写租约。
  CoTask<void> handleRelease(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi);
  // 真实文件的 datasync 非零且关闭 fdatasync_update_length 时只刷缓冲，虚拟文件统一走显式同步。
  CoTask<void> handleFsync(fuse_req_t req, fuse_ino_t fino, int datasync, std::optional<struct fuse_file_info> fi);
  // 为本次目录打开分配独立句柄，首次枚举才加载内容。
  CoTask<void> handleOpendir(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi);
  // 移除该句柄的分页状态并归还虚拟目录资源。
  CoTask<void> handleReleasedir(fuse_req_t req, fuse_ino_t fino, std::optional<struct fuse_file_info> fi);
  // 返回当前文件系统容量、可用块数和名称长度上限。
  CoTask<void> handleStatfs(fuse_req_t req, fuse_ino_t fino);
#ifndef FUSE_READ_ONLY
  // 按名称把值解释为目录锁命令或物理字节数，此处不区分创建和替换标志。
  CoTask<void> handleSetxattr(fuse_req_t req,
                              fuse_ino_t fino,
                              const std::string cname,
                              std::vector<char> cvalue,
                              int flags);
#endif
  // 获取扩展属性值，零容量只查询所需字节数。
  CoTask<void> handleGetxattr(fuse_req_t req, fuse_ino_t fino, const std::string cname, size_t size);
  // 列出以零字节结尾的目录属性名，普通文件可单独查询的物理大小不在列表中。
  CoTask<void> handleListxattr(fuse_req_t req, fuse_ino_t fino, size_t size);
#ifndef FUSE_READ_ONLY
  // 清除目录锁或取消文件物理大小记录。
  CoTask<void> handleRemovexattr(fuse_req_t req, fuse_ino_t fino, const std::string cname);
  // 将目录项和打开句柄合并交付，交付失败需分别撤销两种引用。
  CoTask<void> handleCreate(fuse_req_t req,
                            fuse_ino_t fparent,
                            const std::string name,
                            mode_t mode,
                            std::optional<struct fuse_file_info> fi);
#endif
  // 按命令解释上游复制的输入，输出容量由内核独立指定。
  CoTask<void> handleIoctl(fuse_req_t req,
                           fuse_ino_t fino,
                           unsigned int cmd,
                           void *arg,
                           std::optional<struct fuse_file_info> fi,
                           unsigned flags,
                           std::vector<char> in_buf_vec,
                           size_t out_bufsz);
  // size 限制应答字节数，off 是同一句柄的续读位置，普通枚举不增加查找引用。
  CoTask<void> handleReaddir(fuse_req_t req,
                             fuse_ino_t fino,
                             size_t size,
                             off_t off,
                             std::optional<struct fuse_file_info> fi);
  // 在相同偏移体系下附带属性，仅为成功交付的有效项保留查找引用。
  CoTask<void> handleReaddirplus(fuse_req_t req,
                                 fuse_ino_t fino,
                                 size_t size,
                                 off_t off,
                                 std::optional<struct fuse_file_info> fi);

  // 向已启动的工作池移交协程，队满时可能等待，返回不代表内核请求已应答。
  void enqueue(CoTask<void> &&task) { pool_->enqueue(std::move(task)); }

 private:
  // 仅由单例访问入口负责构造。
  AsyncFuse() = default;
  // 销毁时由成员释放资源，显式停止路径负责等待工作退出。
  ~AsyncFuse() = default;

  // 挂载共享状态持有远端客户端、缓存、会话和通知组件。
  FuseClients d;
  // 独占持有异步工作池，初始化前允许为空。
  std::unique_ptr<DynamicCoroutinesPool> pool_;
  // 将连接销毁和外部停机汇合为一次停止操作。
  std::once_flag stopped_;
};
}  // namespace hf3fs::fuse
