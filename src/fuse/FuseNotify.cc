#include "fuse/FuseNotify.h"

#include <cerrno>
#include <folly/Function.h>
#include <optional>

#include "common/monitor/MetricTags.h"
#include "common/monitor/Recorder.h"
#include "fuse/AsyncFuse.h"

namespace hf3fs::fuse {
namespace {
// 复用当前挂载的通知器、协议能力和可热更新配置。
FuseClients &d = AsyncFuse::getFuseClientsInstance();

// One kernel notification call, from the notifier threads or inline from a
// handler. The kernel takes the parent directory lock for entry notifications,
// so fuse.notify.current staying above zero means a call is blocked in the kernel.
// Not a template: one recorder per process, a second registration is fatal.
// 同步执行一次指定种类的通知，把未发送与已调用但返回错误分开统计。
void timedNotify(std::string_view kind, folly::FunctionRef<int(fuse_session *)> notify) {
  // 不同通知类型共用同一个指标注册点。
  static monitor::OperationRecorder recorder("fuse.notify");
  // 在获取会话共享锁前开始计时，用实例标签区分三种内核操作。
  auto guard = recorder.record(monitor::TagSet{{monitor::TagKey::kInstance, std::string(kind)}});
  // 空值代表回调未执行，整数零则代表 libfuse 调用成功。
  std::optional<int> ret;
  // 在通知器持有共享锁时借用会话，回调返回后只保留状态码。
  d.notifier.notify([&](fuse_session *session) { ret = notify(session); });
  // 若会话尚未发布或已被撤回，就没有可报告的内核调用。
  if (!ret) {
    // 撤销本次计时，避免把跳过发送计为成功或失败。
    guard.dismiss();  // no session: nothing was sent to the kernel
    return;
  }
  // ENOENT: the kernel no longer caches the entry or inode, nothing to drop
  // 内核已无对应缓存也满足失效目的，其余非零返回码记为失败且此处不重试。
  guard.report(*ret == 0 || *ret == -ENOENT);
}
}  // namespace

// 把内核固定的两个特殊节点号转换到元数据命名空间。
meta::InodeId real_ino(fuse_ino_t ino) {
  // 内核挂载根使用协议规定的根编号。
  if (ino == FUSE_ROOT_ID) {
    // 用元数据根标识参与后续目录查找。
    return meta::InodeId::root();
  }
  // 根编号之后的保留值指向垃圾回收树的根。
  if (ino == FUSE_ROOT_ID + 1) {
    // 还原垃圾回收树入口，避免按普通节点号访问。
    return meta::InodeId::gcRoot();
  }
  // 其余节点保留原始数值，包括虚拟节点。
  return meta::InodeId(ino);
}

// 回包和发通知时反向转换，确保内核用同一编号命中缓存。
fuse_ino_t linux_ino(meta::InodeId ino) {
  // 元数据根必须对应内核挂载入口。
  if (ino == meta::InodeId::root()) {
    // 返回协议固定的根节点号。
    return FUSE_ROOT_ID;
  }
  // 垃圾回收树的根也使用专门保留的内核编号。
  if (ino == meta::InodeId::gcRoot()) {
    // 与请求入口对根编号加一的解释保持一致。
    return FUSE_ROOT_ID + 1;
  }
  // 普通标识直接取底层无符号数值。
  return ino.u64();
}

// 按节点号使属性缓存失效，供写入和元数据变更路径调用。
void notify_inval_inode(meta::InodeId inodeId) {
  // 把属性失效单独计时，便于和目录项通知区分。
  timedNotify("inval_inode", [&](fuse_session *session) {
    // 负偏移只使属性失效，不要求内核丢弃文件数据页。
    return fuse_lowlevel_notify_inval_inode(session, linux_ino(inodeId), -1, 0);
  });
}

// 用父节点与名称定位目录项，函数按值持有名称直到同步调用返回。
void notify_inval_entry(meta::InodeId parent, std::string name) {
  // Expire only marks the dentry for re-lookup on next access instead of recursively
  // invalidating the whole subtree, which avoids holding the directory inode lock for
  // a long time. Whether the kernel supports expire (FUSE_EXPIRE_ONLY, protocol 7.38+)
  // is probed once at mount time in handleInit() and cached in d.supportExpireEntry;
  // d.config->notify_entry_expire() is a hot-updatable rollback switch (set to false to
  // force the old invalidate interface at runtime).
  // 挂载协商支持且当前开关开启时才使用仅过期接口。
  if (d.supportExpireEntry.load() && d.config->notify_entry_expire()) {
    // 给仅过期调用单列指标，以便观察其阻塞和错误情况。
    timedNotify("expire_entry", [&](fuse_session *session) {
      // 名称长度不含结尾零字节，下次访问该目录项时重新查找。
      return fuse_lowlevel_notify_expire_entry(session, linux_ino(parent), name.c_str(), name.size());
    });
  // 能力不足或运行时关闭开关时直接选择传统失效路径。
  } else {
    // 按实际调用的接口归类，过期接口返回错误时不会转到这里重发。
    timedNotify("inval_entry", [&](fuse_session *session) {
      // 向内核提交父目录节点号和名称字节范围，要求对应目录项失效。
      return fuse_lowlevel_notify_inval_entry(session, linux_ino(parent), name.c_str(), name.size());
    });
  }
}

}  // namespace hf3fs::fuse
