#pragma once

#include <asm-generic/ioctl.h>
#include <cassert>
#include <cstdint>
#include <linux/limits.h>
#include <sys/ioctl.h>
#include <sys/types.h>

namespace hf3fs::lib::fuse {

// 由调用库和 FUSE 守护进程共用的命令类型，识别变长命令时也必须匹配此位段。
#define HF3FS_IOCTYPE_ID 'h'
// hf3fs_punchhole 在发出 ioctl 前就按 n 复制两组端点，调用方须先将 n 限在 0 到 1000 之间。
#define HF3FS_IOCTL_PUNCH_HOLE_MAX 1000

// 通过 poll-ior 虚拟文件将一次打开的轮询句柄绑定到指定环。
struct Hf3fsIoctlIorPollArg {
  // 存放环共享内存的原始 UUID，守护进程查表后还要核对用户和环的存活状态。
  uint8_t id[16];
};

// 查询挂载名称时由守护进程填充的固定大小输出。
struct Hf3fsIoctlGetMountNameArg {
  // 接收带结尾零的挂载名称，挂载点路径长度由另一命令返回。
  char str[32];
};

// 在源文件上发起硬链接请求，参数只需描述新目录项。
struct Hf3fsIoctlHardlinkArg {
  // 新链接所在父目录的 inode 号，源 inode 取自接收命令的文件。
  ino_t ino;
  // 新链接的叶名，守护进程用有界长度读取以兼容占满数组的名称。
  char str[NAME_MAX];
};

// 对同一文件一次传入多段整块删除范围，执行前先检查所有端点的对齐。
struct Hf3fsIoctlPunchHoleArg {
  // 只有前 n 对端点有效，守护进程对负数或超出数组容量的值返回 EINVAL。
  int n;
  // 调用库原样携带标志，当前挖洞分支未据此改变删除方式。
  size_t flags;
  // 每段首个要移除的字节偏移，必须是文件布局中块大小的整数倍。
  size_t start[HF3FS_IOCTL_PUNCH_HOLE_MAX];
  // 右端点不含在删除范围内，两端都对齐且 start 不小于 end 时该段不产生移除请求。
  size_t end[HF3FS_IOCTL_PUNCH_HOLE_MAX];
};

// 用两对父目录和叶名描述一次重命名，可跨目录移动。
struct Hf3fsIoctlMove {
  // 转换为真实 inode 后必须等于接收 ioctl 的源目录，否则请求被拒绝。
  uint64_t srcParent;
  // 只允许源目录下的单个名字，含父路径的输入会得到 EINVAL。
  char srcName[NAME_MAX + 1];
  // 目标目录可不同于源目录，守护进程先转换 inode 编号再调用 Meta。
  uint64_t dstParent;
  // 目标叶名另留一个结尾字节，成功后与源叶名一起触发目录项失效通知。
  char dstName[NAME_MAX + 1];
  // 为真时向元数据重命名请求传递移入回收站的意图。
  bool moveToTrash;
};

// 在指定父目录上删除单个子项，递归范围由本次请求选择。
struct Hf3fsIoctlRemove {
  // 守护进程核对父目录与当前打开目录一致，防止用此句柄指定别处的父目录。
  uint64_t parent;
  // 删除目标仅接受叶名，成功时也用它通知内核丢弃缓存目录项。
  char name[NAME_MAX + 1];
  // 为真时把递归删除传给 Meta，适用于请求删除整个子树。
  bool recursive;
};

// Transport for the server-registered Meta JSON operations (capabilities, chown).
// Ordinary FUSE ioctl copies _IOC_SIZE(cmd) bytes in BOTH directions. Capacity
// includes the NUL terminator and is chosen per call. Zero capacity submits the
// request staged by write() on /3fs-virt/meta-json; responses then use read().
// Native and compat callers share this pointer-free byte ABI.
// 单次双向 JSON 缓冲区的上限由 ioctl 大小位宽确定，容量还要容纳字符串结尾。
inline constexpr size_t kMetaJsonIoctlMaxCapacity = _IOC_SIZEMASK;

// Per-open blob put policy, shared by dup/fork. Select before the first write or
// fsync and check ioctl success before writing (old daemons reject the command).
// AUTO zero-write close publishes an empty blob without sealing or freezing the
// policy; switching to Manual then controls only the subsequent replacement.
// Manual commits only on fsync/fdatasync; an uncommitted owner's close aborts.
// Same-process dup early close also aborts. A close that abandons a manual put
// succeeds; it does not mean the blob was published. Global sync is not a commit.
// 同一次打开派生的描述符共享策略，手动模式下写入者关闭其中一个副本也可能放弃未同步的写入。
enum class BlobCommitMode : uint32_t { Auto = 0, Manual = 1 };

// HF3FS_IOC_CREATE_BLOB_DIR carries a variable-length **JSON** document instead of a
// fixed struct, so ioctl callers must re-encode its 14-bit size field (bits 16..29)
// to the actual payload byte length on every call and match commands with
// isHf3fsIocCreateBlobDir() (the size field varies and cannot be part of a `switch`).
//
// JSON schema (all keys optional except "name"):
//   "name"          leaf directory name (required, no '/', <= NAME_MAX bytes)
//   "perm"          directory mode (octal int), default 0755
//   "chunkSize"     explicit layout, see below
//   "stripeSize"    explicit layout, see below
//   "chainTableId"  explicit layout, see below
//
// The three layout keys are a unit: when all are absent (or 0) the new directory
// inherits the parent directory's layout; otherwise all three must be present and
// non-zero - partial specification has no sane default and is rejected with EINVAL.
// The chains are assigned at creation and stay immutable for the directory's lifetime.

// 命令值同时编码方向、类型、序号和载荷长度，调用方与守护进程须使用一致的布局。
enum {
  // 返回挂载名称，输出空间尚未就绪时守护进程请求内核带缓冲区重试。
  HF3FS_IOC_GET_MOUNT_NAME = _IOR(HF3FS_IOCTYPE_ID, 0, Hf3fsIoctlGetMountNameArg),
  // 返回挂载点路径的字节长度，供调用者确定挂载点之后的路径起点。
  HF3FS_IOC_GET_PATH_OFFSET = _IOR(HF3FS_IOCTYPE_ID, 1, uint32_t),
  // 文件注册前用此命令查询魔数，核实描述符指向 3FS。
  HF3FS_IOC_GET_MAGIC_NUM = _IOR(HF3FS_IOCTYPE_ID, 2, uint32_t),
  // 查询守护进程报告的 ioctl 版本，当前处理分支返回一。
  HF3FS_IOC_GET_IOCTL_VERSION = _IOR(HF3FS_IOCTYPE_ID, 3, uint32_t),

  // 以当前 inode 反查真实路径，再从根目录发起递归删除。
  HF3FS_IOC_RECURSIVE_RM = _IOR(HF3FS_IOCTYPE_ID, 10, uint32_t),
  // 强制同步返回后即发出 inode 失效通知，即使同步失败也会通知，成功与否以 ioctl 结果为准。
  HF3FS_IOC_FSYNC = _IOR(HF3FS_IOCTYPE_ID, 11, uint32_t),
  // 把当前文件作为源交给 Meta，在参数指定的父目录下创建硬链接。
  HF3FS_IOC_HARDLINK = _IOW(HF3FS_IOCTYPE_ID, 12, Hf3fsIoctlHardlinkArg),
  // 按块分轮移除，整轮调用失败或单块报错都会停止，已删除的块不回滚，接口不返回进度。
  HF3FS_IOC_PUNCH_HOLE = _IOW(HF3FS_IOCTYPE_ID, 13, Hf3fsIoctlPunchHoleArg),
  // 重命名成功后由通知线程使源和目标目录项失效，再应答调用者。
  HF3FS_IOC_MOVE = _IOW(HF3FS_IOCTYPE_ID, 14, Hf3fsIoctlMove),
  // 按父目录和叶名删除，Meta 报错时直接回错，成功时在失效通知后应答。
  HF3FS_IOC_REMOVE = _IOW(HF3FS_IOCTYPE_ID, 15, Hf3fsIoctlRemove),
  // The static size (1 byte) is only a placeholder: the payload is a variable-length
  // JSON document, so the size field must be re-encoded to the actual length at the
  // call site. Match with isHf3fsIocCreateBlobDir(), never switch on this constant.
  // 实际调用需重编码 JSON 长度，布局三项全零时继承父布局，部分非零会被拒绝。
  HF3FS_IOC_CREATE_BLOB_DIR = _IOW(HF3FS_IOCTYPE_ID, 16, uint8_t),
  // Input is a native-endian uint32_t (BlobCommitMode), no output.
  // 写者已认领、正在收尾或会话已封闭时拒绝切换策略，原子写入口还禁止选择自动模式。
  HF3FS_IOC_BLOB_SET_COMMIT_MODE = _IOW(HF3FS_IOCTYPE_ID, 17, uint32_t),
  // 零容量仅供 meta-json 文件提交暂存请求，非零容量要求输入和输出缓冲区都与编码大小一致。
  HF3FS_IOC_META_JSON = _IOC(_IOC_READ | _IOC_WRITE, HF3FS_IOCTYPE_ID, 18, 0),
  // 打开 poll-ior 时记录的用户须与环所有者一致，每个句柄只能绑定一次，每个环同时只接受一个绑定。
  HF3FS_IOC_IOR_POLL = _IOW(HF3FS_IOCTYPE_ID, 19, Hf3fsIoctlIorPollArg),
  // No payload. Requires a writable ordinary-file FD. Selects a mount-local
  // per-file policy: a fdatasync that confirms the length (the mount's
  // fdatasync_update_length) asks Meta whether lazy EOF can be used.
  // Full sync may clear the remote flag; it does not revoke this local policy.
  // 普通文件须有写租约，成功仅设置挂载内的 inode 标志，确认长度的 fdatasync 才向 Meta 请求延迟更新。
  HF3FS_IOC_ENABLE_LAZY_EOF = _IO(HF3FS_IOCTYPE_ID, 20),
};

// Match the JSON command family independently of its caller-selected capacity.
// 判定命令是否属于元数据 JSON 接口，缓冲容量留给具体分支检查。
static inline constexpr bool isHf3fsIocMetaJson(unsigned int cmd) {
  // 将大小字段的掩码移至命令字中对应的位置。
  constexpr unsigned int sizeMask = _IOC_SIZEMASK << _IOC_SIZESHIFT;
  // 只忽略调用方选择的容量，方向、类型和命令号仍须与零容量命令一致。
  return (cmd & ~sizeMask) == HF3FS_IOC_META_JSON;
}

// Zero is reserved for command-file submission. A nonzero buffer holds input
// and output JSON strings, each including its terminating NUL. Invalid sizes
// return an unrecognized command (0), never wrap into a zero-capacity submit.
// 按可用缓冲区字节数生成双向命令，容量为零时保留命令文件提交语义。
static inline constexpr unsigned int hf3fsIocMetaJsonCmd(size_t capacity) {
  // 超限返回无效命令，避免截断后误将内联请求当成零容量提交。
  if (capacity > kMetaJsonIoctlMaxCapacity) return 0;
  // 基准命令大小位为空，可直接并入已检查的容量。
  return HF3FS_IOC_META_JSON | (static_cast<unsigned int>(capacity) << _IOC_SIZESHIFT);
}

// The ioctl size field is set to the JSON byte length on each call, so the full
// command value is not a compile-time constant. Match the command while ignoring
// that field.
// 在固定命令分派前识别载荷长度各异的 Blob 建目录请求。
static inline bool isHf3fsIocCreateBlobDir(unsigned int cmd) {
  // 只选中编码 JSON 字节数的位，保留命令方向和编号参与比较。
  constexpr unsigned int kSizeMask = (_IOC_SIZEMASK << _IOC_SIZESHIFT);
  // 两侧都清除大小位，消去基准值中的单字节占位和实参中的实际长度。
  return (cmd & ~kSizeMask) == (HF3FS_IOC_CREATE_BLOB_DIR & ~kSizeMask);
}

// Build the command for a JSON payload of `len` bytes (python/C callers). The size
// field is 14 bits (_IOC_SIZEMASK = 16383): a larger `len` would overflow into the
// direction bits and produce a command that matches nothing (opaque ENOTTY), so it
// is rejected here. Real payloads (a name plus a few integer keys) stay far below.
// 根据本次建目录 JSON 的实际字节数构造写入命令。
static inline unsigned int hf3fsIocCreateBlobDirCmd(size_t len) {
  // 断言仅在启用时生效，调用方仍须自行确保长度可由大小字段表示。
  assert(len <= _IOC_SIZEMASK);
  // 先清除占位长度再写入受掩码限制的字节数，避免占位位改变偶数长度。
  return (HF3FS_IOC_CREATE_BLOB_DIR & ~(_IOC_SIZEMASK << _IOC_SIZESHIFT)) |
         ((unsigned int)(len & _IOC_SIZEMASK) << _IOC_SIZESHIFT);
}

}  // namespace hf3fs::lib::fuse
