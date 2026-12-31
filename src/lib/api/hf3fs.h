#pragma once

#include <dirent.h>
#include <memory>
#include <optional>
#include <string>
#include <sys/stat.h>
#include <sys/vfs.h>

#include "hf3fs_expected.h"

// hf3fs_is_hf3fs 用此值识别文件系统类型，不同 3FS 挂载点返回相同的魔数。
#define HF3FS_SUPER_MAGIC 0x8f3f5fff  // hf3fs fff

namespace hf3fs::lib {

// 成功分支携带接口声明的值，失败分支同时保留整数错误码和说明文本。
template <typename T>
using Result = nonstd::expected<T, std::pair<int, std::string>>;

// 无业务返回值的操作用此空类型占据成功分支。
struct Empty {};

// 即使结果通过输出参数交付，调用方仍需先检查这一返回状态。
using NoResult = Result<Empty>;

// 目录遍历状态由具体客户端封装，调用方通过共享指针在多次读取间保留它。
struct DIR;
// 单次读取返回的目录项副本只包含类型和名称。
struct dirent {
  // 指示目录项类型，接口未在此附带完整的文件属性。
  unsigned char d_type;
  // 名称由结果对象持有，调用者无需借用目录游标内部的字符缓冲区。
  std::string d_name;
};

// 在系统文件属性结构上扩充链接信息，供各类属性查询接口填写。
struct stat : public ::stat {
  // 仅在提供符号链接目标时有值，缺省状态与空字符串可区分。
  std::optional<std::string> st_ltarg;  // symlink target
};

// 向量读写中与同下标内存区间配对的文件位置。
struct ioseg {
  // 每段单独指定文件，默认负值尚未选定有效描述符。
  int fd = -1;
  // 从文件起点计算的字节偏移，调用者应为定位读写明确填写位置。
  off_t off = -1;
};
// 不透明句柄标识客户端分配的整块内存，子区间也沿用它。
struct iovec_handle_t;
// 零拷贝向量项把本次传输的内存范围与分配时的句柄关联起来。
struct iovec {
  // base/len can be different than returned by iovalloc, so long as the whole buffer is within the range
  // 可把起点移到分配区域内部，选择只传输其中一段。
  void *iov_base;
  // 从当前起点计的字节数，区间末端不得越出原分配范围。
  size_t iov_len;

  // returned by iovalloc
  // 保留原分配的共享句柄，释放或导出时使用它定位资源。
  std::shared_ptr<iovec_handle_t> iov_handle;

  // 可选的调用方上下文指针，接口没有声明接管其所有权。
  void *user_data = nullptr;
};

// 这里声明按挂载名称和令牌创建的抽象接口，HighLevelFuseIo 的批量客户端另用挂载路径初始化。
class IClient {
 public:
  // 用挂载名称和令牌请求普通客户端，成功时通过共享指针持有实例。
  static Result<std::shared_ptr<IClient>> newClient(std::string_view mountName, std::string_view token);
  // 通过单独的工厂入口请求超级客户端，仍需传入令牌并检查创建结果。
  static Result<std::shared_ptr<IClient>> newSuperClient(std::string_view mountName, std::string_view token);
  // 供具体客户端构造基类部分，挂载和令牌参数由工厂入口接收。
  IClient() = default;
  // 允许通过接口指针销毁派生客户端并执行其资源清理。
  virtual ~IClient() = default;

 public:  // meta ops
  // 按路径查询所在文件系统的统计信息，成功后从调用方提供的缓冲区读取。
  virtual NoResult statfs(std::string_view path, struct statfs *buf) = 0;
  // 以已打开描述符定位文件系统，避免再次提供路径。
  virtual NoResult fstatfs(int fd, struct statfs *buf) = 0;

  // 按名称打开目录并取得遍历状态，可显式请求忽略缓存。
  virtual Result<std::shared_ptr<DIR>> opendir(std::string_view name, bool ignoreCache = false) = 0;
  // 相对路径从给定目录描述符开始解析，ignoreCache 为真时请求绕过缓存。
  virtual Result<std::shared_ptr<DIR>> opendirat(int dirfd, std::string_view name, bool ignoreCache = false) = 0;
  // 从已有描述符取得目录遍历对象，接口未说明原描述符的关闭责任是否转移。
  virtual Result<std::shared_ptr<DIR>> fdopendir(int fd) = 0;
  // 重置指定遍历对象的读取位置，持有同一对象的调用者共用该状态。
  virtual NoResult rewinddir(const std::shared_ptr<DIR> &dirp) = 0;
  // 先检查读取是否出错，成功分支中的空可选值表示没有下一项。
  virtual Result<std::optional<dirent>> readdir(const std::shared_ptr<DIR> &dirp) = 0;
  // 查询遍历对象对应的目录描述符，供需要目录基准的接口使用。
  virtual Result<int> dirfd(const std::shared_ptr<DIR> &dirp) = 0;

  // 按指定权限创建目录，递归选项用于一并创建缺失的父目录。
  virtual NoResult mkdir(std::string_view pathname, mode_t mode = 0777, bool recursive = false) = 0;
  // 在指定目录基准下创建路径，默认只请求创建末级目录。
  virtual NoResult mkdirat(int dirfd, std::string_view pathname, mode_t mode = 0777, bool recursive = false) = 0;

  // 按目录语义删除路径，默认不请求递归清理子树。
  virtual NoResult rmdir(std::string_view pathname, bool recursive = false) = 0;
  // 从给定父目录定位待删目录，递归标志决定是否请求删除其内容。
  virtual NoResult rmdirat(int dirfd, std::string_view pathname, bool recursive = false) = 0;
  // 解除给定路径的目录项链接，接口不接收递归选项。
  virtual NoResult unlink(std::string_view pathname) = 0;
  // 由目录描述符和路径定位删除对象，操作标志和递归开关分别传递。
  virtual NoResult unlinkat(int dirfd, std::string_view pathname, int flags, bool recursive = false) = 0;
  // 可指定目标应为目录或非目录，留空时不预先限定类型，默认不递归。
  virtual NoResult remove(std::string_view pathname,
                          std::optional<bool> isDir = std::nullopt,
                          bool recursive = false) = 0;
  // 相对指定目录执行删除，类型约束与是否递归相互独立。
  virtual NoResult removeat(int dirfd,
                            std::string_view pathname,
                            std::optional<bool> isDir = std::nullopt,
                            bool recursive = false) = 0;

  // 以原路径和新路径指定一次重命名的两个端点。
  virtual NoResult rename(std::string_view oldpath, std::string_view newpath) = 0;
  // 分别为新旧相对路径提供解析基准，允许两端位于不同目录。
  virtual NoResult renameat(int olddirfd, std::string_view oldpath, int newdirfd, std::string_view newpath) = 0;

  // 跟随末级符号链接查询目标属性，调用方可要求忽略缓存。
  virtual NoResult stat(std::string_view pathname, struct stat *statbuf, bool ignoreCache = false) = 0;
  // 直接查询描述符所指对象，将属性写入提供的结构体。
  virtual NoResult fstat(int fd, struct stat *statbuf) = 0;
  // 查询末级链接本身的属性，必要时可跳过缓存。
  virtual NoResult lstat(std::string_view pathname, struct stat *statbuf, bool ignoreCache = false) = 0;
  // 相对目录描述符查询属性，具体查找选项通过标志位传入。
  virtual NoResult fstatat(int dirfd, std::string_view pathname, struct stat *statbuf, int flags) = 0;

  // 取得符号链接中保存的目标文本，可要求绕过缓存。
  virtual Result<std::string> readlink(std::string_view pathname, bool ignoreCache = false) = 0;
  // 根据目录基准找到链接并读取目标文本，不要求调用方预分配字符数组。
  virtual Result<std::string> readlinkat(int dirfd, std::string_view pathname, bool ignoreCache = false) = 0;
  // 请求解析路径，默认要求返回绝对路径形式。
  virtual Result<std::string> realpath(std::string_view pathname, bool absolute = true) = 0;
  // 对相对输入指定解析起点，输出是否采用绝对路径由最后一个参数决定。
  virtual Result<std::string> realpathat(int dirfd, std::string_view pathname, bool absolute = true) = 0;

  // 请求为已打开对象分配另一个描述符，成功值为新编号。
  virtual Result<int> dup(int oldfd) = 0;
  // 指定期望使用的目标编号，将其关联到源描述符所指对象。
  virtual Result<int> dup2(int oldfd, int newfd) = 0;
  // 在指定源和目标编号的同时传入复制标志。
  virtual Result<int> dup3(int oldfd, int newfd, int flags) = 0;

  // NOTE: we don't use umask to modify mode when open()/creat() new files
  // 按给定权限创建文件并返回描述符，可要求排他创建或忽略缓存，权限不经 umask 修改。
  virtual Result<int> creat(std::string_view pathname,
                            mode_t mode = 0666,
                            bool excl = false,
                            bool ignoreCache = false) = 0;
  // 相对给定目录创建文件，排他模式要求目标此前不存在，缓存选项独立指定。
  virtual Result<int> creatat(int dirfd,
                              std::string_view pathname,
                              mode_t mode = 0666,
                              bool excl = false,
                              bool ignoreCache = false) = 0;
  // linkpath 指定新目录项的位置，target 是将来由 readlink 读出的链接文本。
  virtual NoResult symlink(std::string_view target, std::string_view linkpath) = 0;
  // 目录描述符限定新链接的创建位置，目标文本单独传入。
  virtual NoResult symlinkat(std::string_view target, int newdirfd, std::string_view linkpath) = 0;

  // 在新路径为旧路径指向的对象增加硬链接。
  virtual NoResult link(std::string_view oldpath, std::string_view newpath) = 0;
  // 分别指定源和新链接的目录基准，并用标志位控制链接操作。
  virtual NoResult linkat(int olddirfd,
                          std::string_view oldpath,
                          int newdirfd,
                          std::string_view newpath,
                          int flags) = 0;

  // we use O_NONBLOCK flag to indicate we want to ignore the inode cache
  // if you want to read file immediately after operating on it, use this flag
  // 按打开标志取得描述符，创建时使用指定权限，此接口借用 O_NONBLOCK 表示忽略 inode 缓存。
  virtual Result<int> open(std::string_view pathname, int flags, mode_t mode = 0666) = 0;
  // 相对给定目录解析文件名，打开标志同时携带访问模式和缓存选择。
  virtual Result<int> openat(int dirfd, std::string_view pathname, int flags, mode_t mode = 0666) = 0;
  // 结束对该描述符的使用，调用方仍需检查关闭状态。
  virtual NoResult close(int fd) = 0;

  // 按路径设置访问和修改时间，两个时间值以秒和微秒表示。
  virtual NoResult utimes(std::string_view filename, const struct timeval times[2]) = 0;
  // 对已打开对象设置访问和修改时间，时间数组采用纳秒精度格式。
  virtual NoResult futimens(int fd, const struct timespec times[2]) = 0;
  // 在目录基准下定位待更新时间的对象，并将查找标志一并传入。
  virtual NoResult utimensat(int dirfd, std::string_view pathname, const struct timespec times[2], int flags) = 0;

  // 按路径更改权限位，所有者和所属组由独立接口设置。
  virtual NoResult chmod(std::string_view pathname, mode_t mode) = 0;
  // virtual NoResult fchmod(int fd, mode_t mode) = 0;
  // 相对目录描述符设置权限，额外标志限定本次操作。
  virtual NoResult fchmodat(int dirfd, std::string_view pathname, mode_t mode, int flags) = 0;

  // 为路径所指目标设置用户和组标识。
  virtual NoResult chown(std::string_view pathname, uid_t owner, gid_t group) = 0;
  // virtual NoResult fchown(int fd, uid_t owner, gid_t group) = 0;
  // 当末级是符号链接时更改链接自身的归属。
  virtual NoResult lchown(std::string_view pathname, uid_t owner, gid_t group) = 0;
  // 在指定目录基准下更改用户和组，查找方式由标志位指定。
  virtual NoResult fchownat(int dirfd, std::string_view pathname, uid_t owner, gid_t group, int flags) = 0;

  // 按路径切换客户端的当前目录，可在解析时要求忽略缓存。
  virtual NoResult chdir(std::string_view path, bool ignoreCache = false) = 0;
  // 用已打开的目录描述符选择后续相对路径的起点。
  virtual NoResult fchdir(int fd) = 0;
  // 取得当前工作目录的路径字符串，失败时从错误分支读取原因。
  virtual Result<std::string> getcwd() = 0;

 public:  // io ops
  // 按字节数申请零拷贝区域，可指定 NUMA 节点、全局选项和块大小，返回可切片的向量项。
  virtual Result<struct iovec> iovalloc(size_t bytes, int numa = -1, bool global = false, size_t blockSize = 0) = 0;
  // 按原分配句柄请求释放整块区域，调用前应结束对其所有子区间的访问。
  virtual NoResult iovfree(const std::shared_ptr<iovec_handle_t> &iovh) = 0;

  // has to use iovec returned by iovalloc, zero copy
  // 第 i 项从 segv[i] 指定的文件和偏移读入 iov[i]，先检查整体状态，再查看 resv[i]。
  virtual NoResult preadv(int iovcnt, const struct iovec *iov, const struct ioseg *segv, ssize_t *resv) = 0;
  // 每段写入长度取自 iov[i].iov_len，文件和偏移取自 segv[i]，逐段结果写入 resv[i]。
  virtual NoResult pwritev(int iovcnt, const struct iovec *iov, const struct ioseg *segv, ssize_t *resv) = 0;

  // can use buffer allocated by caller, not zero copy, offset is maintained by client
  // 从客户端维护的位置读入普通缓冲区，可指定预读量，成功值为实际读取字节数。
  virtual Result<size_t> read(int fd, void *buf, size_t count, size_t readahead = 0) = 0;
  // 从普通缓冲区顺序写入，可请求刷新，成功后仍应比对实际写入量与请求量。
  virtual Result<size_t> write(int fd, const void *buf, size_t count, bool flush = false) = 0;

  // may not be very accurate if seek from end,
  // since other clients may be writing and moving the eof when we're seeking
  // 按定位基准和偏移调整客户端游标，可指定预读量，并发写入时按文件尾定位可能有偏差。
  virtual Result<off_t> lseek(int fd, off_t offset, int whence, size_t readahead = 0) = 0;

  // 请求同步指定描述符的数据，通过返回状态判断本次同步是否成功。
  virtual NoResult fdatasync(int fd) = 0;
  // 请求同步文件及相关元数据，调用者应单独检查同步错误。
  virtual NoResult fsync(int fd) = 0;
  // 按字节指定文件的新长度，传入的是目标长度而非变化量。
  virtual NoResult ftruncate(int fd, off_t length) = 0;

 public:  // advanced ops
  // caller can distribute the serialized sharedFileHandles to clients on other machines
  // and call openWithFileHandles() there to get fds without server communication
  // only fds opened for read/path/dirfd can be used this way, the root dir cannot though
  // used to reduce calls to the meta server, thus improve perf
  // how to distribute the bytes is not in consideration of the hf3fs client
  // 仅可导出只读、路径或目录描述符，根目录除外，所得字节串由调用方分发。
  virtual Result<std::vector<uint8_t>> sharedFileHandles(const std::vector<int> &fds) = 0;
  // can return fewer than fhs, if too many files are opened
  // 在本地恢复描述符时可能触及打开数量上限，成功后仍须将返回项数与导出时的描述符数比对。
  virtual Result<std::vector<int>> openWithFileHandles(const std::vector<uint8_t> &fhs) = 0;
  // 导出零拷贝区域的共享句柄字符串，供接收方重新打开该区域。
  virtual Result<std::string> sharedIovecHandle(const std::shared_ptr<iovec_handle_t> &iovh) = 0;
  // 通过导出的字符串取得可用内存区间，跨代理打开时显式指定最后一个选项。
  virtual Result<struct iovec> openIovecHandle(const std::string &iovh, bool acrossAgent = false) = 0;
};
}  // namespace hf3fs::lib
