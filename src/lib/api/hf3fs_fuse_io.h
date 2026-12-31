#pragma once

#ifdef __cplusplus
// 让 C++ 实现与调用方按 C 符号名链接这些共享内存接口。
extern "C" {
#endif

#include <stdint.h>
#include <sys/types.h>

// 与 FUSE 的 GET_MAGIC_NUM 应答比对，供注册文件前识别文件系统。
#define HF3FS_SUPER_MAGIC 0x8f3f5fff  // hf3fs fff

// 非空时指向库维护的 ShmBuf，调用方通过接口释放其映射。
typedef void *hf3fs_iov_handle;

// for data src/dst when writing to/reading from hf3fs storage
// also as the base buffer for ior
// however, if you already has a shared buffer, skip hf3fs_iovwrap() and go for hf3fs_iorwrap() directly
// 调用方保存这份描述，跨进程传递的是注册标识和偏移，虚拟地址只在本地有效。
struct hf3fs_iov {
  // 当前映射的首字节，准备请求时用它把 ptr 换算为缓冲区内偏移。
  uint8_t *base;
  // 创建和打开会填入内部对象，包装及跨挂载共享的借用句柄留空。
  hf3fs_iov_handle iovh;

  // 与守护进程登记表对应的二进制 UUID，不能当作字符串读取。
  char id[16];
  // 保存含终止符的挂载路径，销毁时用它定位虚拟注册目录。
  char mount_point[256];
  // 可用映射的字节数，准备请求时检查整个数据区间是否落在其中。
  size_t size;
  // 从 base 起按此字节数分段，零表示整段注册，单次请求的首尾字节须在同一段内。
  size_t block_size;
  // 记录指定的 NUMA 节点，创建或包装时负值跳过内存绑定。
  int numa;
};

// 隐藏本进程的队列视图、提交唤醒方式和可选的轮询文件。
typedef void *hf3fs_ior_handle;

// for submitting ios to/reaping results from hf3fs fuse
// 每个环服务一个挂载点上的单一读写方向，数据缓冲区另由准备请求时指定。
struct hf3fs_ior {
  // 这段映射承载队列游标、请求参数、完成项和信号量，不能作为数据区跨挂载共享。
  struct hf3fs_iov iov;
  // 成功建环后由库持有，销毁会清空此句柄，调用方仍负责外层结构。
  hf3fs_ior_handle iorh;

  // 获取完成通知文件时用此路径打开该挂载的 poll-ior。
  char mount_point[256];
  // 真值表示只接收读请求，写请求须交给另一个环。
  bool for_read;
  // io_depth > 0 to make the io worker to process io_depth ios each time
  // say when reading exactly one sample batch for training
  // == 0 to process all the prepared ios ASAP
  // notice that hf3fs_submit_ios() is just a last resort hint to the io worker
  // which may process prepared ios before they're submitted so long as it discovers them
  //  < 0 means to process ios ASAP but not more than -io_depth ios each time
  // in case there are too many ios to finish in a reasonable time
  // 普通环正值要求凑齐整批，submit 也不能强制领取尾批，零允许动态组批，负值的绝对值限制单批条数。
  int io_depth;
  // 仅为兼容旧接口保留，当前不同优先级共用提交唤醒机制。
  int priority;  // no longer used, see hf3fs_iorcreate2()
  // 普通环深度为负时，从守护端首次发现可领取数不足一批起计时，单位为毫秒，零表示不等。
  int timeout;
  // 同时影响客户端发布批次的方式和守护进程处理读取的策略。
  uint64_t flags;
};

// 每条完成记录对应一个已发布的请求，批次之间可能乱序完成。
struct hf3fs_cqe {
  // 与准备时返回的参数槽号对应，取走完成项后该槽可再次分配。
  int32_t index;
  // 当前回收函数不写此字段，调用方不能据此判断请求状态。
  int32_t reserved;
  // 非负值为传输字节数，短读以此为准，负值为该请求的负 errno。
  int64_t result;
  // 原样带回准备时传入的上下文，指向对象的生命周期由调用方管理。
  void *userdata;
};

// 1 for yes, 0 for no
// 对已打开的 fd 查询魔数，查询失败和魔数不匹配都返回假。
bool hf3fs_is_hf3fs(int fd);

// returns length of the mount point + 1 if it is a valid path on an hf3fs instance
// return -1 if it is not a valid path on an hf3fs instance
// if the returned size is larger than the size in args,
// the passed-in hf3fs_mount_pooint buffer is not long enough
// path 须能解析为实际路径，解析异常不会转成 -1，匹配后若容量不足只返回含终止符的所需字节数。
int hf3fs_extract_mount_point(char *hf3fs_mount_point, int size, const char *path);

// 0 for success, -errno for error
// iov ptr itself should be allocated by caller, it could be on either stack or heap
// the pointer hf3fs_mount_point will be copied into the corresponding field in hf3fs_iov
// it should not be too long
// without a shm_path, the buffer is a memfd registered by file descriptor when the
// mount's daemon takes that (3fs-virt/iovs/features lists "fd-reg"), and a file in
// /dev/shm otherwise; HF3FS_USRBIO_FD_REG=0 always uses /dev/shm. io rings follow
// the same choice.
// 要求 size 大于零且 block_size 不超过 size，均按字节计，成功时守护端仍可能在后台逐块注册内存。
int hf3fs_iovcreate(struct hf3fs_iov *iov, const char *hf3fs_mount_point, size_t size, size_t block_size, int numa);
// 传空指针时沿用默认协议，指定目录时调用方和守护端须能通过同一路径打开文件。
int hf3fs_iovcreate2(struct hf3fs_iov *iov,
                     const char *hf3fs_mount_point,
                     size_t size,
                     size_t block_size,
                     int numa,
                     const char *shm_path);
// -EOPNOTSUPP for an iov registered by file descriptor: it has no file to open
// 用原 UUID 和块大小查找路径注册，调用方须提供匹配的映射长度及能放入结构的挂载路径。
int hf3fs_iovopen(struct hf3fs_iov *iov,
                  const uint8_t id[16],
                  const char *hf3fs_mount_point,
                  size_t size,
                  size_t block_size,
                  int numa);
// unlink the shm owned by an iov created by hf3fs_iovcreate*(). never call this
// on a shared handle returned by hf3fs_iovshare(): a shared handle owns no shm;
// use hf3fs_iovunshare() instead.
// 尝试移除创建者的共享内存名称，已有映射仍可用，按路径重新打开会受影响。
void hf3fs_iovunlink(struct hf3fs_iov *iov);
// iov ptr itself will not be freed
// 所有使用方停用后再销毁，iovopen 得到的句柄也会尝试删除原登记，即使删除失败仍会释放本地映射。
void hf3fs_iovdestroy(struct hf3fs_iov *iov);

// the iovalloc is actually creating a shm and symlink into a virtual dir in hf3fs
// so the user may want to wrap an already registered shm (for any reason)
// iov ptr itself should be allocated by caller
// the wrapped iov cannot be destroyed by hf3fs_iovdestroy()
// the underlying base ptr should not be unmapped when the iov (or its corresponding ior) is still being used
// 只为已注册的地址和 UUID 建立借用视图，底层内存须保持有效直到相关请求完成。
int hf3fs_iovwrap(struct hf3fs_iov *iov,
                  void *base,
                  const uint8_t id[16],
                  const char *hf3fs_mount_point,
                  size_t size,
                  size_t block_size,
                  int numa);

// share an already-registered iov's buffer with another hf3fs mount.
// the target mount's FUSE daemon maps and registers the same shm file, so the
// same buffer can be used for usrbio I/O on both mounts (each mount keeps its
// own ior; the ring is not shared).
//
// the source iov must come from hf3fs_iovcreate*() or hf3fs_iovopen(): a wrapped
// iov has no known shm path and returns -EINVAL. ior->iov is rejected as well
// (-EINVAL): an io ring registration and a data iov have different semantics,
// and the ring is never shared. passing the same handle as both `iov` and `src`
// is rejected too, because building the shared handle would overwrite the source.
// an iov created by hf3fs_iovcreate2() with a custom shm_path is not supported
// as a share source yet (its owner shm path cannot be reconstructed reliably).
// an iov registered by file descriptor can only be shared with a mount that
// takes registrations by file descriptor too, -EOPNOTSUPP otherwise.
//
// `iov` is filled as a wrapped handle (hf3fs_iovwrap): it does not own the shm,
// so it must not be passed to hf3fs_iovdestroy(), and after
// hf3fs_iovunshare() it needs no destroy call at all - dropping the struct is
// enough. only the source iov owns the shm: keep src (and its buffer) alive
// while the shared handle is in use and call hf3fs_iovunshare() when the shared
// handle is no longer used.
//
// sharing with the iov's own mount returns -EINVAL. two mounts are the same
// daemon when the target path equals the source mount point or when both
// <mount>/3fs-virt/iovs directories report the same device id (the iovs dirs,
// not the mount point directories, identify the daemon: hf3fs_extract_mount_point()
// can return the local parent of a separately bind-mounted 3fs-virt). if either
// iovs dir cannot be stat'ed the check falls back to the path comparison.
// sharing the same iov to the same target mount again fails with -EEXIST, which
// comes from the registration symlink already existing (the mount already has
// the '.s' entry); a caller treating -EEXIST as success must not unshare the
// registration unless it knows it created it.
//
// upgrade order: daemon first, then library (roll back in reverse). an old
// daemon silently ignores the '.s' suffix: single-process sharing still works,
// cross-process sharing is unsafe.
//
// the share registration is a symlink under <target>/3fs-virt/iovs with a '.s'
// suffix; removing it never unlinks the owner's shm file. the daemon sweeps
// registrations by pid when the process exits, so call hf3fs_iovshare() from the
// long-lived process that owns src. forking is safe before the process has
// opened the target mount's iovs dir; a child forked after that inherits the
// handle and its own share registrations may not be swept under the child pid.
//
// both mounts must be hf3fs FUSE mounts. registration permission checks are the
// same as for hf3fs_iovcreate*() and happen in the daemon at registration time.
//
// returns 0 for success, -errno for error
// 将源数据区登记到另一守护进程，成功后两个挂载各用自己的环访问同一批页。
int hf3fs_iovshare(struct hf3fs_iov *iov, const struct hf3fs_iov *src, const char *hf3fs_mount_point);

// remove an iov registration previously created by hf3fs_iovshare() from
// `hf3fs_mount_point`. only the '<uuid>[.b<size>].s' share registration is
// removed; the shared memory itself is left untouched, so the owner iov keeps
// working. either the shared handle returned by hf3fs_iovshare() or the source
// iov it was shared from (same uuid and block size) may be passed.
// on success only a shared handle is cleared (it owns no shm, so unshare is its
// only cleanup call and hf3fs_iovdestroy() must not be called on it); an owner
// handle passed as the source iov is left untouched and remains valid until
// hf3fs_iovdestroy(). -ENOENT if the mount has no such share registration: never
// shared there, already unshared, or an unrelated iov; in that case the handle
// is left untouched.
// returns 0 for success, -errno for error
// 先收完目标环上引用该数据区的请求，若用源句柄撤销共享，原借用视图不会自动清空，须停止使用。
int hf3fs_iovunshare(struct hf3fs_iov *iov, const char *hf3fs_mount_point);

// calculate required memory size with wanted entries
// the calculated size can be used to create the underlying iov
// 按可用条数计算环所需字节，已包含区分队满与队空的额外槽位。
size_t hf3fs_ior_size(int entries);

// ior ptr itself should be allocated by caller, on either stack or heap
// 创建指定方向和深度的普通环，默认不等待凑批且不启用额外标志。
int hf3fs_iorcreate(struct hf3fs_ior *ior,
                    const char *hf3fs_mount_point,
                    int entries,
                    bool for_read,
                    int io_depth,
                    int numa);
// `priority` is ignored: rings are no longer prioritized against each other. the
// parameter stays in hf3fs_iorcreate2(), hf3fs_iorcreate3() and hf3fs_iorwrap() for
// source and binary compatibility
// 兼容仍传 priority 的调用方，省略的凑批超时按零处理。
int hf3fs_iorcreate2(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int io_depth,
                     int priority,
                     int numa);
// 显式指定非负毫秒超时，它只参与负深度凑批，不限制单笔存储请求耗时。
int hf3fs_iorcreate3(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int io_depth,
                     int priority,
                     int timeout,
                     int numa);

// 允许守护进程在存储读选项中开启读取未提交数据。
#define HF3FS_IOR_ALLOW_READ_UNCOMMITTED 1
// 禁用普通文件读路径的空洞补零，仍须按完成项判断短读或失败。
#define HF3FS_IOR_FORBID_READ_HOLES 2
// 由提交动作标出批尾并一次发布整批，同一批的准备和提交须由一个线程完成。
#define HF3FS_IOR_STRICT_BATCH 4
// 同时指定深度、凑批超时及标志，严格批次按提交边界领取。
int hf3fs_iorcreate4(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int io_depth,
                     int timeout,
                     int numa,
                     uint64_t flags);

// 强制启用严格批次并保留其他标志，调用方用每次提交划分批次。
int hf3fs_iorcreate5(struct hf3fs_ior *ior,
                     const char *hf3fs_mount_point,
                     int entries,
                     bool for_read,
                     int numa,
                     uint64_t flags);

// ior ptr itself will not be freed
// 销毁前应停止并发访问并收完在途结果，此调用不等待请求完成。
void hf3fs_iordestroy(struct hf3fs_ior *ior);

// reg_fd registers only the fd itself, it does not dup it
// the caller must keep the fd open while using it, and must dereg it before closing it,
// otherwise a later fd with the same integer value will fail to register with an EINVAL
//
// this flag names that mode, which is the default now. libraries older than this default dup
// the fd unless the flag is set, so a caller that may load one of them should keep passing it
// 显式要求只登记原 fd，与复制标志同时传入时此项优先。
#define HF3FS_REG_FD_NO_DUPFD 1
// the legacy dup mode, for callers that depend on it: reg_fd also dup()s the fd, keeps the
// duplicate until hf3fs_dereg_fd() and returns it negated, as a second handle for
// hf3fs_prep_io(). the duplicate is owned by the library: it takes a slot in the fd table and
// keeps the file open after the caller closes fd. new code should not use it.
// HF3FS_REG_FD_NO_DUPFD wins when both are set, as it does in libraries without this flag
// 请求库保留副本，返回负值时可直接用作准备句柄，若副本恰为 fd 0，返回值仍为零。
#define HF3FS_REG_FD_DUPFD 2

// 0 for success (-dupfd with HF3FS_REG_FD_DUPFD), errno for error
// fd has to be registered before used in hf3fs_prep_io()
// registered fds should not be closed, and even if it's closed, the old inode will still be used to prep io
// (a daemon with usrbio_enforce_access fails such io once the user no longer holds the file open)
// also, if a registered fd is closed, and a new fd with the same integer value is to be registered
// the registration will fail with an EINVAL
// 缓存文件的 inode 和打开方式，失败返回正 errno，关闭原 fd 前须先注销。
int hf3fs_reg_fd(int fd, uint64_t flags);
// 传入原始非负 fd 移除注册和可选副本，已发布的请求不会随之取消。
void hf3fs_dereg_fd(int fd);

// report max number of entries in the ioring
// 从映射长度反推可用请求总数，不能据此判断当前还剩多少空槽。
int hf3fs_io_entries(const struct hf3fs_ior *ior);

// >= 0 for io index, -errno for error
// -EAGAIN means temporary ring capacity exhaustion; this call prepared no IO.
// Submit any already prepared IOs, collect completions, and retry.
// Threads of one process may prepare and submit IOs in the same ioring concurrently, unless it
// was created with HF3FS_IOR_STRICT_BATCH: the IOs of a strict batch must be prepared and
// submitted by one thread, or the batches get mixed. hf3fs_wait_for_ios() may run in another
// thread in both modes.
// Libraries older than this comment do not serialize hf3fs_prep_io(); a caller that may load
// one of them still has to. Processes sharing one ioring always have to.
// 从文件字节偏移 off 准备 len 字节的读写，ptr 是读目标或写来源，对应区间须保留到该项完成。
// 返回槽号只表示准备成功，跨注册块等错误可能在完成项中返回，准备失败的请求不会产生完成项。
int hf3fs_prep_io(struct hf3fs_ior *ior,
                  const struct hf3fs_iov *iov,
                  bool read,
                  void *ptr,
                  int fd,
                  size_t off,
                  uint64_t len,
                  void *userdata);
// 0 for success, -errno for error
// 严格环发布本批，普通环在准备时已发布，两者都尝试唤醒守护端，返回零不确认唤醒或读写成功。
int hf3fs_submit_ios(const struct hf3fs_ior *ior);
// Return an IOR-owned poll/epoll completion fd, or -errno (requires a supporting FUSE daemon
// and a shared-ring UUID in ior->iov.id, normally established by hf3fs_iorcreate*()).
// Repeated calls return the same fd. Do not read, write or close it; iordestroy closes it.
// Call from the completion thread, without concurrent get_fd/wait/destroy on this IOR.
// POLLIN means CQEs are available; reap with wait_for_ios(..., min_results=0, ...).
// 返回环持有的就绪通知 fd，收到可读事件后用等待接口非阻塞地收取完成项。
int hf3fs_ior_get_fd(const struct hf3fs_ior *ior);

// >= 0 for result count, -errno for error, may return fewer than ready, call again to make sure
// 最多回收 cqec 项，min_results 按容量封顶，零表示只取现有结果，返回条数包含失败项。
// 仅在队列为空且条数不足时检查 CLOCK_REALTIME 绝对期限，传空指针不限时，超时后可继续回收余项。
int hf3fs_wait_for_ios(const struct hf3fs_ior *ior,
                       struct hf3fs_cqe *cqes,
                       int cqec,
                       int min_results,
                       const struct timespec *abs_timeout);

// link_name 须带可查询的父目录，末级名称含终止符不得超过 NAME_MAX 字节，失败返回正 errno。
int hf3fs_hardlink(const char *target, const char *link_name);
// 调用方须保证 0 ≤ n ≤ 1000，两端按文件的 chunkSize 对齐，区间左闭右开，失败返回正 errno 且可能已移除部分块。
int hf3fs_punchhole(int fd, int n, const size_t *start, const size_t *end, size_t flags);
#ifdef __cplusplus
}
#endif
