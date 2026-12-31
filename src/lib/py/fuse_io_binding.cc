#include <chrono>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fmt/format.h>
#include <pybind11/chrono.h>
#include <pybind11/pybind11.h>
#include <pybind11/pytypes.h>
#include <pybind11/stl.h>
#include <stdexcept>

#include "common/utils/Uuid.h"
#include "lib/api/fuse.h"
#include "lib/api/hf3fs_fuse_io.h"

namespace py = pybind11;

// 用独立异常类型把各接口不同的错误返回约定汇入 Python 的 OSError。
struct OSException {
  // 翻译器会直接把这个值写入 errno，调用点需注意错误号的正负。
  int errcode;
};

// 在 C 缓冲区描述符上附加所有权和完成信息，wait 会返回提交时的同一对象。
struct Hf3fsIovWithRes : public hf3fs_iov {
  // 切片和跨挂载句柄保留源对象，prepare 据此取得计算共享内存偏移的基址。
  std::shared_ptr<Hf3fsIovWithRes> base_iov;
  // 收到完成项后写入字节数或负错误码，初值零本身不能说明请求已完成。
  ssize_t result = 0;
  // true only for a handle created by iovcreate(): it owns the shm and is the
  // only kind iovdestroy() accepts. wrapped/slice/shared handles leave it false.
  // 只有成功自行分配共享内存的句柄才承担释放责任。
  bool owned = false;
  // set on a handle returned by iovshare(): it owns no shm, so iovunshare() is
  // its only cleanup call.
  // 记录跨挂载来源，注销时底层实际依据 iovh 区分是否保留传入句柄。
  bool shared = false;
  // wait 取回完成项后才接管 prepare 为该请求保留的 Python 对象引用。
  py::object userdata;
};

// 将原生环的请求槽号映射回 Python 提交的缓冲区视图。
struct Hf3fsIorWithIovs : public hf3fs_ior {
  // 按可用槽数分配，成功准备后持有视图，回收完成项时将引用移交给返回列表。
  std::vector<std::shared_ptr<Hf3fsIovWithRes>> iovs;
};

// Slices/shared handles keep the owner alive through base_iov, but an explicit
// iovdestroy() clears the owner's base; touching such a handle would be a
// use-after-free, so every Python-facing accessor checks it first.
// 在导出内存或继续切片前检查映射，持有对象引用无法阻止显式销毁。
static void requireLive(const Hf3fsIovWithRes &iov) {
  // an explicit iovdestroy() clears the owner's base; iovunshare() clears the
  // shared handle's own base while the owner is still alive, so check both.
  // 注销共享句柄或销毁所有者都会清空当前句柄的基址。
  if (iov.base == nullptr) {
    // 在把失效地址交给 Python 前终止访问。
    throw std::runtime_error("the iovec has been destroyed");
  }
  // 派生视图仍可能保存旧地址，还要检查它所引用的源对象。
  if (iov.base_iov && iov.base_iov->base == nullptr) {
    // 源映射已被显式释放，不能再用切片中保留的地址。
    throw std::runtime_error("the owner iovec has been destroyed");
  }
}

// 向 hf3fs_fuse.io 提供文件注册、共享缓冲区、请求环和文件控制操作。
PYBIND11_MODULE(hf3fs_py_fuse_io, m) {
  // 在模块边界集中将 OSException 转为带系统错误信息的 Python 异常。
  py::register_exception_translator([](std::exception_ptr p) {
    try {
      // 重新抛出待翻译的异常，让下面的捕获分支只接收本模块的错误类型。
      if (p) std::rethrow_exception(p);
    } catch (const OSException &e) {
      // 恢复调用点携带的错误号，避免后续清理操作改变 Python 看到的错误。
      errno = e.errcode;
      // 由 Python 根据当前 errno 选择相应的 OSError 子类并设置异常状态。
      PyErr_SetFromErrno(PyExc_OSError);
    }
  });

  // read_file 未指定挂载点时先从文件路径推导创建缓冲区和环所需的根路径。
  m.def(
       "extract_mount_point",
       [](const std::string &path) -> std::optional<std::string> {
         // 为挂载路径及其结尾的空字符预留固定空间。
         char mp[4096];
         // 底层从进程挂载信息筛选候选项，再按规范化路径的目录分量匹配。
         auto res = hf3fs_extract_mount_point(mp, sizeof(mp), path.c_str());
         // 未匹配到挂载点时底层返回负值，此时输出数组没有有效路径。
         if (res < 0) {
           // 用 Python 的 None 表示没有匹配结果。
           return std::nullopt;
         // 返回的所需长度包含末尾空字符，恰好放满数组仍然有效。
         } else if (res > (int)sizeof(mp)) {
           // 路径过长时底层没有复制内容，直接报告名称过长。
           throw OSException{ENAMETOOLONG};
         } else {
           // 复制路径供 Python 持有，避免把栈上数组带出调用。
           return std::string(mp);
         }
       },
       py::arg("path"),
       R"(
         从文件路径中获取hf3fs的挂载点，用于iov和ior的创建

         Args:
           path: hf3fs上的文件路径
        )")
      // 在发起环上请求前登记文件，后续通过描述符编号查找 inode 和访问权限。
      .def(
          "register_fd",
          [](int fd, uint64_t flags) {
            // 底层用原子比较交换占用注册表项，重复登记同一描述符会失败。
            auto res = hf3fs_reg_fd(fd, flags);
            // 注册接口以正值报告错误，零和兼容模式下的负副本编号都表示成功。
            if (res > 0) {
              // 将注册失败直接交给异常翻译器，调用方无需再判断返回值。
              throw OSException{res};
            }
          },
          py::arg("fd"),
          // 默认借用原描述符，使用期间须保持打开并在关闭前注销。
          py::arg("flags") = HF3FS_REG_FD_NO_DUPFD,
          R"(
        注册文件描述符，使得后续 fuse io 接口可以从该 fd 读取
        同一个 fd 在取消注册前不可重复注册；注册期间须保持 fd 打开，关闭前先取消注册

        Args:
          fd: 文件描述符
          flags: 默认为 HF3FS_REG_FD_NO_DUPFD，只注册 fd 本身；HF3FS_REG_FD_DUPFD 为旧的 dup 模式
                 （库内部额外 dup 并持有一个 fd），仅为兼容保留，新代码不要使用
       )")
      // 清除与当前注册记录匹配的表项，未注册或越界的编号由底层直接忽略。
      .def("deregister_fd",
           // 兼容模式还会移除副本表项，最后一个注册记录引用释放时关闭副本。
           &hf3fs_dereg_fd,
           py::arg("fd"),
           R"(
        取消注册文件描述符，使得后续 fuse io 接口不可从此 fd 读取
        文件如果已被注册，则在 close 前必须取消注册，否则可能导致后续其他文件读取错误

        Args:
          fd: 文件描述符
      )");

  // register_fd() defaults to the no-dup flag. it stays exposed so callers can pass
  // it explicitly: libraries older than that default register in dup mode without it.
  // 显式指定不复制时，即使同时传入复制标志也以不复制为准。
  m.attr("HF3FS_REG_FD_NO_DUPFD") = HF3FS_REG_FD_NO_DUPFD;
  // 兼容调用方可请求底层额外持有一个描述符，绑定不会把副本编号返回给 Python。
  m.attr("HF3FS_REG_FD_DUPFD") = HF3FS_REG_FD_DUPFD;

  // 通过已打开的文件请求 FUSE 强制同步文件长度。
  m.def(
      "force_fsync",
      // FUSE 走 ForceFsync 路径并通知内核失效 inode 缓存，这里直接返回 ioctl 的状态值。
      [](int fd) { return ioctl(fd, hf3fs::lib::fuse::HF3FS_IOC_FSYNC); },
      py::arg("fd"),
      R"(
        强制刷新文件长度，使得下次 stat 操作返回正确的文件长度

        Args:
          fd: 文件描述符，要求可读
      )");
  // 用已有文件路径和新链接路径发起挂载内的硬链接操作。
  m.def(
      "hardlink",
      [](const std::string &target, const std::string &link_name) {
        // 底层打开目标文件，把新父目录的 inode 和文件名交给 FUSE 调用元数据客户端。
        int ret = hf3fs_hardlink(target.c_str(), link_name.c_str());
        // 打开文件、查询父目录或发出 ioctl 失败都会得到非零返回值。
        if (ret != 0) {
          // 此处读取当前 errno，底层返回前关闭文件可能影响该值。
          throw OSException{errno};
        }
      },
      py::arg("target"),
      py::arg("link_name"));

  // 以共享指针托管 iovec，使切片和环槽能在 Python 局部变量释放后继续持有描述符。
  py::class_<Hf3fsIovWithRes, std::shared_ptr<struct Hf3fsIovWithRes>>(m,
                                                                       "iovec",
                                                                       // 允许 memoryview 等消费者直接访问共享内存中的字节。
                                                                       py::buffer_protocol(),
                                                                       R"(
    用于 fuse io 读写的共享内存，支持从给定的 Python SharedMemory 对象构建，支持 buffer protocol，支持绑定 numa
  )")
      // 每次申请新视图时按当前切片范围导出内存。
      .def_buffer([](const Hf3fsIovWithRes &iov) -> py::buffer_info {
        // 拒绝已失效的映射，之前导出的视图仍须由使用者在销毁前释放。
        requireLive(iov);
        // 按单维无符号字节数组暴露原地址，长度以字节计且相邻元素间隔为一。
        return py::buffer_info(iov.base, 1, py::format_descriptor<uint8_t>::format(), 1, {iov.size}, {1});
      })
      // 包装 make_iovec 已通过符号链接注册的外部共享内存，映射寿命由调用方管理。
      .def(py::init([](py::buffer base,
                       std::string_view id,
                       const char *hf3fs_mount_point,
                       size_t block_size = 0,
                       int numa = -1) {
             // 创建不带所有权的描述符，外部缓冲区不会交给 iovdestroy 回收。
             auto iov = std::make_shared<struct Hf3fsIovWithRes>();
             // 保存与挂载点注册名相对应的二进制标识。
             hf3fs::Uuid uuid;

             // 将 Python 传入的注册名解析为底层请求使用的 UUID。
             auto idRes = hf3fs::Uuid::fromHexString(id);
             // 解析失败时结果只携带错误，尚未请求 Python 缓冲区。
             if (!idRes) {
               // 构造错误消息时仍解引用了失败结果，不能假定一定会抛出预期的参数异常。
               throw std::invalid_argument(fmt::format("id '{}' is not a valid UUID ", *idRes));
             }
             // 仅在解析成功后取出供包装接口复制的标识。
             uuid = *idRes;

             // 申请可写视图，以便读请求能直接把数据写进这段内存。
             auto bufInfo = base.request(true);
             // 将元素个数换算成字节范围，包装接口不会按 Python 的步长逐项访问。
             auto size = bufInfo.itemsize * (uint64_t)bufInfo.size;
             // 这里只借用首地址，调用者须保持连续映射有效直至所有请求结束。
             auto ptr = (uint8_t *)bufInfo.ptr;

             // 记录挂载点和分块大小，非负 NUMA 编号还会触发对已有内存的节点绑定。
             auto res = hf3fs_iovwrap(iov.get(), ptr, uuid.data, hf3fs_mount_point, size, block_size, numa);
             // 挂载路径过长等错误以负值返回，外部注册链接不由此处撤销。
             if (res < 0) {
               // 将负返回值转为异常翻译器需要的正错误号。
               throw OSException{-res};
             }

             // 返回的描述符没有保存 base 对象，外层仍需持有原共享内存。
             return iov;
           }),
           py::arg("base"),
           py::arg("id"),
           py::arg("hf3fs_mount_point"),
           py::arg("block_size") = 0,
           py::arg("numa") = -1)
      // 根据另一段可写缓冲区的实际地址，在当前视图中定位连续子区间。
      .def(
          "slice_by",
          [](const std::shared_ptr<Hf3fsIovWithRes> &self, py::buffer buf) {
            // 先排除已销毁的映射，再与传入地址比较。
            requireLive(*self);
            // 取得可写地址和元素信息，调用者负责保证视图连续。
            auto bufInfo = buf.request(true);
            // 后续按字节计算该视图距当前起点的距离。
            auto ptr = (uint8_t *)bufInfo.ptr;
            // 以总字节数确定子区间的右边界。
            auto bs = bufInfo.itemsize * (uint64_t)bufInfo.size;

            // 先拒绝起点在当前视图之前的缓冲区，避免负距离转成无符号偏移。
            if (ptr < self->base) {
              // 起点越过左边界时不创建派生句柄。
              throw std::out_of_range("given buf is out of range");
            }
            // 这里相对当前切片检查范围，提交时才换算成相对源映射的偏移。
            size_t off = (uint8_t *)ptr - (uint8_t *)self->base;
            // 将请求长度用于与当前视图大小同单位的上界检查。
            size_t bytes = bs;
            // 子区间可以恰好结束在当前视图末尾，但不能伸出该范围。
            if (off + bytes > self->size) {
              // 超过右边界时拒绝把相邻内存带入请求。
              throw std::out_of_range("given buf is out of range");
            }

            // 为子区间单独保存完成结果，数据仍留在原映射内。
            auto iov = std::make_shared<struct Hf3fsIovWithRes>();
            // 让 prepare 以传入缓冲区的首地址作为本次传输起点。
            iov->base = ptr;
            // 传输长度只覆盖传入视图，不扩展到父视图末尾。
            iov->size = bs;
            // 沿用注册时的分块大小，切片不会重新划分共享内存。
            iov->block_size = self->block_size;
            // 继承已有页面的节点信息，无需再次绑定。
            iov->numa = self->numa;

            // 子区间仍用原 UUID 供 FUSE 查找同一映射。
            memcpy(iov->id, self->id, sizeof(self->id));
            // 保留当前注册所属的挂载路径。
            strcpy(iov->mount_point, self->mount_point);

            // 多次切片直接引用原基址所在对象，避免只计算最后一级偏移。
            iov->base_iov = self->base_iov ? self->base_iov : self;

            // 返回独立视图，释放它不会撤销原注册。
            return iov;
          },
          py::arg("buf"),
          R"(
            将 iovec 切片到 buf 对应的地址区间
            用户需保证 buf 为一段连续内存，且 buf 的地址区间完全在 iovec 内
            
            Args:
              buf: Python buffer 对象
           )")
      // 支持按 Python 切片语法选取文件读写所用的连续字节区间。
      .def("__getitem__",
           [](const std::shared_ptr<Hf3fsIovWithRes> &self, const py::slice &slice) {
             // 切片计算前先确认当前视图和源映射仍可访问。
             requireLive(*self);
             // 分别接收规范化的起止位置、步长及实际选中的字节数。
             size_t start = 0, stop = 0, step = 0, slicelength = 0;
             // 以当前视图长度解析负下标和省略的边界，嵌套切片不会越过父视图。
             if (!slice.compute(self->size, &start, &stop, &step, &slicelength)) {
               // 计算失败时保留 Python 已设置的切片异常。
               throw py::error_already_set();
             // 环请求只描述一个起点和长度，无法表示跳读或倒序访问。
             } else if (step != 1) {
               // 即使切片长度已算出也不能按连续区间提交非单位步长。
               throw std::invalid_argument("step not 1 when slicing iovec");
             }

             // 每次切片都分配独立描述符，便于分别接收各次 I/O 的完成状态。
             auto iov = std::make_shared<struct Hf3fsIovWithRes>();
             // 从当前视图首地址向后移动规范化后的字节数。
             iov->base = self->base + start;
             // 空切片可以构造，但底层准备请求时会拒绝零长度。
             iov->size = slicelength;
             // 保留源注册使用的块大小，切片长度只决定本次传输范围。
             iov->block_size = self->block_size;
             // 视图共享原有页面，因此沿用相同的 NUMA 信息。
             iov->numa = self->numa;

             // 同一映射的不同切片通过相同标识和不同偏移来区分。
             memcpy(iov->id, self->id, sizeof(self->id));
             // 复制注册路径，不为每个切片创建新的挂载点链接。
             strcpy(iov->mount_point, self->mount_point);

             // 直接保留最初的基址对象，后续即使释放中间切片也能计算完整偏移。
             iov->base_iov = self->base_iov ? self->base_iov : self;

             // XLOGF(DBG,
             //       "self {} iov {} base {} base off {} size {}",
             //       (void *)self.get(),
             //       (void *)iov.get(),
             //       (void *)iov->base,
             //       iov->base_off,
             //       iov->size);

             // 交回可直接传给 ioring.prepare 的视图，未复制数据内容。
             return iov;
           })
      // read_file 根据完成后的值判断出错、零字节结束或应消费的有效长度。
      .def_readonly("result", &Hf3fsIovWithRes::result, R"(
        操作结果返回值，如结果为正代表实际读写的字节数，如结果为负代表 -errno
        如读取字节数小于请求字节数，可能是文件已到末尾，或者读到文件中间空洞，这两种情况需用户自行区分
      )")
      // 查询当前首地址相对源映射的字节距离，调用前需确保映射仍有效。
      .def_property_readonly("base_off",
                             [](const std::shared_ptr<Hf3fsIovWithRes> &self) {
                               // 独立句柄从零开始，派生句柄通过地址差得到与请求中 bufOff 对应的值。
                               return self->base_iov ? self->base - self->base_iov->base : 0;
                             })
      // 允许 Python 从句柄取回用于查找共享内存注册项的标识。
      .def_property_readonly(
          "id",
          [](const std::shared_ptr<Hf3fsIovWithRes> &self) {
            // 借用 UUID 类型的文本格式，避免按以零结尾的字符串读取二进制数据。
            hf3fs::Uuid uuid;
            // 完整复制固定长度的标识，包括其中可能出现的零字节。
            memcpy(uuid.data, self->id, sizeof(self->id));
            // 输出与挂载点注册名一致的 UUID 文本。
            return uuid.toHexString();
          },
          R"(
        iovec 的 uuid（16 字节 id 的 hex 表示），与 block_size 一起可拼出该 iovec
        在 <mount>/3fs-virt/iovs 下的注册名
      )")
      // 通过完成视图读取请求上下文，便于在完成次序变化时关联原操作。
      .def_property_readonly(
          "userdata",
          // 返回 wait 写回的对象引用，同一视图再次完成时该字段会被覆盖。
          [](const std::shared_ptr<Hf3fsIovWithRes> &self) { return self->userdata; },
          R"(
        操作对应的 userdata，由 prepare 函数指定
      )");

  // 为另一挂载点注册同一段共享内存，两个挂载点使用相同的缓冲区标识。
  m.def(
      "iovshare",
      [](const std::shared_ptr<Hf3fsIovWithRes> &src, const char *hf3fs_mount_point) {
        // 单独分配目标描述符，避免覆盖源句柄的注册路径和释放信息。
        auto iov = std::make_shared<struct Hf3fsIovWithRes>();
        int res;
        {
          // 注册涉及目录查询和创建链接，等待系统调用期间允许其他 Python 线程运行。
          py::gil_scoped_release release;
          // 底层拒绝无原生映射的来源和同一挂载，包装失败会撤销本次新建的共享链接。
          res = hf3fs_iovshare(iov.get(), src.get(), hf3fs_mount_point);
        }
        // 重复分享返回负 EEXIST，已有注册保留给原来的使用方。
        if (res < 0) {
          // 将注册错误带回 Python，不发布未初始化的目标句柄。
          throw OSException{-res};
        }
        // a shared handle owns no shm: hold the owner through base_iov (prepare
        // and slicing already use that field) so the owner cannot be garbage
        // collected while the shared handle is alive. `owned` stays false, so
        // iovdestroy() rejects it and only iovunshare() cleans it up.
        // 保留源所有者的强引用，显式销毁源映射仍会使共享地址失效。
        iov->base_iov = src;
        // 标记共享来源，保持 owned 为假以阻止它销毁原映射。
        iov->shared = true;
        // 目标挂载点现在可以按相同 UUID 查找数据，使用完需显式撤销共享注册。
        return iov;
      },
      py::arg("src"),
      py::arg("hf3fs_mount_point"),
      R"(
        将已有 iovec 的共享内存注册到另一个 hf3fs 挂载点，返回可用于该挂载读写的新 iovec 句柄。
        共享 buffer 不拥有 shm；使用完毕后调用 iovunshare 注销（无需也不能 destroy）。
      )");
  // 仅删除指定挂载点上的共享注册，原始映射继续由所有者管理。
  m.def(
      "iovunshare",
      [](const std::shared_ptr<Hf3fsIovWithRes> &iov, const char *hf3fs_mount_point) {
        int res;
        {
          // 等待挂载点删除链接期间释放 GIL，调用者需避免并发使用正在注销的句柄。
          py::gil_scoped_release release;
          // 底层按标识和块大小删除带 .s 后缀的链接，成功后仅清空传入的无所有权原生句柄。
          res = hf3fs_iovunshare(iov.get(), hf3fs_mount_point);
        }
        // 未注册或已注销时删除会返回负 ENOENT，失败路径不会清空传入句柄。
        if (res < 0) {
          // 向调用方报告注销失败，绑定不会改为销毁源映射。
          throw OSException{-res};
        }
      },
      py::arg("iov"),
      py::arg("hf3fs_mount_point"),
      R"(
        从 hf3fs 挂载点移除 iovshare 创建的共享内存注册；shm 本身保持不变，成功后句柄被清空。
      )");

  // 为 make_owner_iovec 创建自行管理映射与注册的缓冲区。
  m.def(
      "iovcreate",
      [](const char *hf3fs_mount_point, size_t size, size_t block_size = 0, int numa = -1) {
        // iovcreate() returns an owner handle: it owns its shm and must be
        // destroyed with iovdestroy(). The deleter only destroys the shm while
        // `owned` is still set, so an explicit iovdestroy() (which clears the
        // flag) followed by garbage collection does not free the shm twice.
        // 将原生清理动作挂到最后一个共享引用上，切片或在途槽位也能延长对象寿命。
        auto iov = std::shared_ptr<Hf3fsIovWithRes>(new Hf3fsIovWithRes{}, [](Hf3fsIovWithRes *p) {
          // 仅成功创建且尚未显式销毁的句柄需要在这里释放底层资源。
          if (p->owned && p->iovh) {
            // 尝试移除挂载点注册并释放负责映射的 ShmBuf。
            hf3fs_iovdestroy(p);
          }
          // 原生清理结束后再析构描述符以及它持有的 Python 上下文。
          delete p;
        });
        int res;
        {
          // 分配并注册共享内存可能阻塞，完成后重新取得 GIL 再返回 Python。
          py::gil_scoped_release release;
          // 空路径让底层按挂载能力选择文件描述符或共享内存路径，大小和分块参数均以字节计。
          res = hf3fs_iovcreate2(iov.get(), hf3fs_mount_point, size, block_size, numa, nullptr);
        }
        // 创建失败时尚未设置 owned，局部智能指针退出时只删除包装对象。
        if (res < 0) {
          // 把底层分配或注册失败的具体错误号交给 Python。
          throw OSException{-res};
        }
        // 只在成功取得原生资源后启用显式销毁和自动清理。
        iov->owned = true;
        // 外层无需另行维护注册链接，释放职责随句柄返回。
        return iov;
      },
      py::arg("hf3fs_mount_point"),
      py::arg("size"),
      py::arg("block_size") = 0,
      py::arg("numa") = -1,
      R"(
        创建一个 owner iovec（hf3fs_iovcreate2），返回的句柄销毁时会调用 hf3fs_iovdestroy()
      )");
  // 允许调用方在所有读写和导出视图用完后主动释放自建映射。
  m.def(
      "iovdestroy",
      [](std::shared_ptr<Hf3fsIovWithRes> &iov) {
        // 空引用没有资源需要检查或销毁。
        if (iov) {
          // 切片、外部包装、共享句柄及已经销毁的所有者都没有释放权限。
          if (!iov->owned) {
            // 在调用底层之前报告参数错误，避免误删其他句柄仍需使用的映射。
            throw std::invalid_argument("iovdestroy() only applies to an iovcreate handle");
          }
          // 即使仍有派生视图持有描述符也会立即释放底层映射，此处不等在途请求。
          hf3fs_iovdestroy(iov.get());
          // clear the handle even if Python still references it: otherwise a
          // later buffer-protocol access would dereference the unmapped buffer
          // 让后续 requireLive 检查看到映射失效，无法追回此前已导出的地址。
          iov->base = nullptr;
          // 清空可传输字节数，失效句柄不再代表原有范围。
          iov->size = 0;
          // 不再保留已撤销注册的分块参数。
          iov->block_size = 0;
          // 清除映射管理对象的指针，防止再次沿它释放资源。
          iov->iovh = nullptr;
          // 撤销销毁权限，使最后一个引用的删除器跳过原生清理。
          iov->owned = false;
          // 销毁后的描述符也不再标记为跨挂载共享句柄。
          iov->shared = false;
        }
        // 放下本次调用持有的引用，其他别名仍可能指向已清空的描述符。
        iov.reset();
      },
      py::arg("iov"),
      R"(
        销毁 owner iovec，只接受 iovcreate() 返回的句柄；wrapped/shared 句柄会抛 ValueError
      )");

  // 将同一方向的请求和完成队列映射到共享内存，数据本身存放在各自的 iovec 中。
  py::class_<Hf3fsIorWithIovs, std::shared_ptr<Hf3fsIorWithIovs>>(m, "ioring", R"(
    用于提交 fuse io 读写任务的队列，负责与 fuse 进程的通信
  )")
      // 创建读环或写环，准备请求时必须保持方向与建环时一致。
      .def(py::init([](const char *hf3fs_mount_point,
                       int entries,
                       bool for_read = true,
                       int io_depth = 0,
                       std::optional<int> priority = std::nullopt,
                       std::optional<int> timeout = std::nullopt,
                       int numa = -1,
                       int flags = 0,
                       bool batch = false) {
             // 最后一个引用释放时一并回收原生环和按槽保存的视图。
             std::shared_ptr<Hf3fsIorWithIovs> ior(new Hf3fsIorWithIovs{}, [](auto p) {
               // 底层撤销环注册并清空原生句柄，显式 destroy 后再次清理会跳过空指针。
               hf3fs_iordestroy(p);
               // 删除包装对象时才析构保存视图的向量。
               delete p;
             });

             // 接受旧版调用者传入的优先级，但不再将它传给调度器。
             (void)priority;
             // 两条建环路径共用负错误码检查。
             int res = 0;
             // 未指定 batch 时保留深度和超时设置，flags 仍可单独开启严格批次。
             if (!batch) {
               // 按请求项数计算共享区大小并在指定挂载点注册环。
               res = hf3fs_iorcreate4(ior.get(),
                                      hf3fs_mount_point,
                                      // 可用槽位数决定能同时保留多少个尚未回收的请求。
                                      entries,
                                      // 真值选择读环，假值选择写环。
                                      for_read,
                                      // 普通环正深度要求凑齐指定数量，零按可用量领取，负值的绝对值限定每批上限。
                                      io_depth,
                                      // 负深度下未凑满时可按毫秒延迟领取，缺省零不额外等待。
                                      timeout.value_or(0),
                                      // 负节点号表示不指定环共享内存的 NUMA 节点。
                                      numa,
                                      // 标志随环注册传给守护进程，可控制严格批次和读洞行为。
                                      flags);
             } else {
               // 此入口强制开启严格批次并把深度和超时置零，由同一线程准备和提交整批。
               res = hf3fs_iorcreate5(ior.get(), hf3fs_mount_point, entries, for_read, numa, flags);
             }
             // 两个入口都可能因挂载参数无效或共享内存注册失败而返回负值。
             if (res < 0) {
               // 将失败转换为 Python 异常，不让调用方取得半初始化的环。
               throw OSException{-res};
             }

             // 按共享区实际可用项数预留空引用，使底层返回的槽号能直接用于索引。
             ior->iovs.resize(hf3fs_io_entries(ior.get()));
             // 只有原生环与视图表均就绪后才能交给 Python 准备请求。
             return ior;
           }),
           py::arg("hf3fs_mount_point"),
           py::arg("entries"),
           py::arg("for_read") = true,
           py::arg("io_depth") = 0,
           py::arg("priority") = std::nullopt,
           py::arg("timeout") = std::nullopt,
           py::arg("numa") = -1,
           py::arg("flags") = 0,
           py::arg("batch") = false)
      // 估算指定容量所需的共享字节数，包含环标记、信号量和区分空满的额外槽。
      .def_static("size_for_entries", &hf3fs_ior_size)
      // 从共享内存大小反推可用容量，未扣除当前已占用的请求槽。
      .def_property_readonly("entries",
                             // 此值与构造时分配的视图表长度使用同一计算方式。
                             [](const std::shared_ptr<Hf3fsIorWithIovs> &self) { return hf3fs_io_entries(self.get()); })
      // 将一次文件区间传输放入环中，返回环本身以便继续准备或提交。
      .def(
          "prepare",
          [](const std::shared_ptr<Hf3fsIorWithIovs> &self,
             const std::shared_ptr<Hf3fsIovWithRes> &iov,
             bool read,
             int fd,
             size_t off,
             const py::object &userdata) {
            // XLOGF(DBG,
            //       "iov {} base {} base off {} size {}",
            //       (void *)iov.get(),
            //       (void *)iov->base,
            //       iov->base_off,
            //       iov->size);

            // 在释放 GIL 前额外持有上下文，原生队列只传递裸指针，失败或回收完成项时才交还引用。
            userdata.inc_ref();
            int res;
            {
              // 原生准备阶段不持有 GIL，普通环可能在下方记录视图之前就已发布请求。
              py::gil_scoped_release gr;
              // 底层校验方向、范围和权限后申请槽位，普通环在提交队列锁内写入请求并推进队头。
              res = hf3fs_prep_io(self.get(),
                                  // 传入完整映射以取得注册标识和基址，避免把切片起点误当成共享区起点。
                                  (iov->base_iov ? iov->base_iov : iov).get(),
                                  // 读请求须用读环，写请求须用写环，方向不匹配会返回负 EINVAL。
                                  read,
                                  // 以实际视图地址减去映射基址得到共享内存内的字节偏移。
                                  iov->base,
                                  // 通过注册表查找 inode，未登记的有效编号会返回负 EBADF。
                                  fd,
                                  // 文件内的字节偏移独立于缓冲区偏移，不依赖文件当前读写位置。
                                  off,
                                  // 传输长度由视图限定，空视图会被底层拒绝。
                                  iov->size,
                                  // 将对象地址随提交项传递，FUSE 在完成项中原样带回。
                                  (void *)userdata.ptr());
            }
            // 环槽或提交队列暂时已满会返回负 EAGAIN，可提交已有请求并回收完成项后重试。
            if (res < 0) {
              // 准备失败不会产生对应完成项，恢复 GIL 后立即归还额外引用。
              userdata.dec_ref();
              // 将本次准备错误交给 Python，之前成功准备的请求仍留在环中。
              throw OSException{-res};
            }

            // 按槽号保留本次视图，表的读写没有额外锁，调用方应避免与同槽回收并发交错。
            self->iovs[res] = iov;
            // 返回环供链式调用，字节数要等 wait 取到对应完成项才能读取。
            return self;
          },
          py::arg("iov"),
          py::arg("read"),
          py::arg("fd"),
          py::arg("off"),
          py::arg("userdata") = py::none(),
          R"(
            通过 ioring 对象请求后台读写任务
            prepare 调用过后，该读写会加入 fuse io 的后台队列，并随时可能被执行

            Args:
              iov: 读写使用的 iov slice，其长度为实际操作文件的长度
              read: True / False，需与 ioring 的参数一致
              fd: 文件描述符
              off: 文件读取或写入偏移量
              userdata: 默认为 None，可以指定一个 Python object，用户需确保该 object 不会被垃圾回收
          )")
      // 通知 FUSE 检查提交队列，严格批次还要在这里一次发布已准备的请求。
      .def(
          "submit",
          [](const std::shared_ptr<Hf3fsIorWithIovs> &self) {
            // 发出跨进程通知期间不持有 GIL，离开作用域时恢复。
            py::gil_scoped_release gr;
            // 严格模式标记批尾并推进队头，随后通过管道或信号量唤醒守护进程。
            auto res = hf3fs_submit_ios(self.get());
            // 原生环已销毁时提交返回负 EINVAL，此处不会回收已记录的视图。
            if (res < 0) {
              // 提交失败立即报告，绑定不会自动重提或等待。
              throw OSException{-res};
            }

            // 返回环以支持 submit().wait()，此刻还不能据此判断数据传输成功。
            return self;
          },
          R"(
            通知 ioring 后台队列有新的读写任务
           )")
      // 从完成队列收集已结束的请求，按取出顺序返回带有结果的原视图。
      .def(
          "wait",
          [](const std::shared_ptr<Hf3fsIorWithIovs> &self,
             int max_results = 0,
             int min_results = 0,
             std::optional<std::chrono::microseconds> timeout = std::nullopt) {
            // 暂存已收回的视图，离开无 GIL 区域后才转换为 Python 列表。
            std::vector<std::shared_ptr<Hf3fsIovWithRes>> out;
            // 与视图数组按相同下标保存上下文裸指针，稍后再操作 Python 引用。
            std::vector<void *> userdataList;
            {
              // 等待信号量和扫描完成队列时允许其他 Python 线程继续运行。
              py::gil_scoped_release gr;

              // 若上限小于期望的最少项数，先保证一轮数组能容纳最低需求。
              if (max_results < min_results) {
                // 只指定 min_results 时也用该值作为循环收集的目标数。
                max_results = min_results;
              }

              // 保存本次调用的起点和绝对截止时间，多轮取结果共用同一时间预算。
              struct timespec start, ts;
              // 未指定超时时，以空指针表示凑够最低数量前没有截止时间。
              struct timespec *tsp = nullptr;
              // 使用与底层定时信号量等待一致的实时时钟，即使不设超时也记录起点。
              auto res = clock_gettime(CLOCK_REALTIME, &start);
              // 无法取得起点时尚未消费任何完成项。
              if (res < 0) {
                // 在异常展开和恢复 GIL 前保存系统错误号。
                auto err = errno;
                // 此路径对 errno 取负，翻译器会直接使用该负值。
                throw OSException{-err};
              }

              // 显式传零也会计算截止时间，此时只取已经就绪的结果。
              if (timeout) {
                // 从同一个实时时钟起点累加 Python 传入的相对时长。
                ts = start;

                XLOGF(DBG, "timeout {}us", timeout->count());

                // 先加完整秒数，时长按无符号微秒处理，调用方应传入非负值。
                ts.tv_sec += (uint64_t)timeout->count() / 1000000;
                // 将不足一秒的剩余微秒换算成纳秒。
                ts.tv_nsec += (uint64_t)timeout->count() % 1000000 * 1000;
                // 起点和增量的纳秒之和可能超过一秒，需向秒字段进位。
                ts.tv_sec += ts.tv_nsec / 1000000000;
                // 将纳秒字段归一到 timespec 可接受的范围。
                ts.tv_nsec %= 1000000000;

                // 后续各轮沿用这个绝对时间，部分完成不会重新开始计时。
                tsp = &ts;
              }

              // 两个数量都为零时仍提供一个完成槽，默认调用会尝试非阻塞地取一项。
              std::vector<struct hf3fs_cqe> cqes(max_results > 0 ? max_results : min_results > 0 ? min_results : 1);
              // 为返回的视图预留容量，预留值不会限制实际追加的项数。
              out.reserve(max_results > 0 ? max_results : min_results > 0 ? min_results : 1024);
              // 上下文与视图一一配对，收集时保持两个数组的追加顺序一致。
              userdataList.reserve(max_results > 0 ? max_results : min_results > 0 ? min_results : 1024);

              // 即使最低需求为零也先扫一次完成队列，无新结果时提前结束。
              do {
                XLOGF(DBG, "to wait for ios");

                // if we got enough results, wait without timeout
                // FUSE 在锁内写入整批完成项，解锁后通知信号量，底层先取现有结果再决定是否等待。
                auto res = hf3fs_wait_for_ios(self.get(),
                                              // 只有原子推进队尾成功的消费者才能带走完成项并归还对应槽位。
                                              cqes.data(),
                                              // 每轮都传入整个数组容量，后续一轮可能使累计项数超过 max_results。
                                              cqes.size(),
                                              // 只等待距离最低数量还缺的项数，已取回的结果跨轮保留。
                                              min_results - (int)out.size(),
                                              // 达到最低数量后传入已过去的起点，只收集现成结果而不继续阻塞。
                                              (int)out.size() < min_results ? tsp : &start);

                XLOGF(DBG, "waited for ios with res {}", res);

                // 负返回值表示取队列失败，单项读写失败则记录在对应的完成项内。
                if (res < 0) {
                  // 尚无结果可交付时可以直接向 Python 报告等待失败。
                  if (out.empty()) {
                    // 此次调用未取出任何完成项，按底层错误号抛出异常。
                    throw OSException{-res};
                  } else {
                    // so the fetched results won't be wasted
                    // 前几轮已消费的完成项不能放回队列，保留它们并结束收集。
                    break;
                  }
                }

                // 只处理本轮实际取出的项，数组其余位置可能仍保留上一轮的数据。
                for (int i = 0; i < res; ++i) {
                  // 使用完成项带回的槽号匹配请求，不能假设完成次序与准备次序一致。
                  auto idx = cqes[i].index;
                  XLOGF(DBG, "iov idx {}", idx);
                  // 直接引用槽内的智能指针，稍后将其转移到返回数组。
                  auto &iov = self->iovs[idx];
                  // 空槽说明当前没有可匹配的视图，无法安全地写回这条结果。
                  if (!iov) {
                    // 这里按致命错误处理，调用方不能通过捕获 OSError 恢复。
                    XLOGF(FATAL, "same cqe {} fetched more than once", cqes[i].index);
                  }
                  // 保存实际传输字节数或负错误号，零字节完成也会交给调用者。
                  iov->result = cqes[i].result;
                  // 移交原视图而不复制数据，同一对象若用于多个请求会共用结果字段。
                  out.emplace_back(std::move(iov));
                  // 保存与刚移入的视图对应的上下文，暂不接触 Python 引用计数。
                  userdataList.emplace_back(cqes[i].userdata);
                  // 当前槽不再持有旧视图，原生槽位已在取出完成项时归还。
                  iov.reset();
                }

                // 截止时间已到或非阻塞扫描没有新项时，底层返回零。
                if (!res) {
                  // 交付已收集部分，尚未完成的请求仍可在下一次 wait 中回收。
                  break;
                }
              // 累计数量达到目标后不再发起下一轮，默认上限为零时只执行首轮。
              } while ((int)out.size() < max_results);
            }

            // GIL is held again; take over the reference added by prepare()
            // 重新取得 GIL 后按取出顺序为每个结果绑定原来的 Python 上下文。
            for (size_t i = 0; i < out.size(); ++i) {
              // 接管 prepare 增加的那一次引用，替换视图中可能已有的旧上下文。
              out[i]->userdata = py::reinterpret_steal<py::object>((PyObject *)userdataList[i]);
            }

            // Python 调用者逐项读取 result 和 userdata，空列表不代表环内没有在途请求。
            return out;
          },
          // 限制等待参数只能按名称传递，避免把最低需求和收集上限传反。
          py::kw_only(),
          py::arg("max_results") = 0,
          py::arg("min_results") = 0,
          py::arg("timeout") = std::nullopt,
          R"(
            等待 ioring 返回后台队列操作结果

            Args:
              max_results: 最大返回结果数
              min_results: 最小返回结果数
              timeout: 超时时间，默认为 None，代表无超时限制
          )")
      // 显式释放原生环不会代替 wait 交还上下文引用，销毁前应先收完在途请求。
      .def("destroy", [](const std::shared_ptr<Hf3fsIorWithIovs> &self) { hf3fs_iordestroy(self.get()); });

  // 按路径临时打开文件，一次向 FUSE 传递多段待打洞的字节区间。
  m.def(
      "punch_hole",
      [](const std::string &filename, const std::vector<size_t> &start, const std::vector<size_t> &end, size_t flags) {
        // 起止数组须逐项配对且不能超过 ioctl 参数结构中的固定容量。
        if (start.size() != end.size() || start.size() > HF3FS_IOCTL_PUNCH_HOLE_MAX) {
          // 数量不合法时在打开文件前终止，不会移除任何块。
          throw std::runtime_error("size not equal");
        }
        // 用读写权限打开目标，打开失败时这里仍会把负描述符传给下游。
        int fd = open(filename.c_str(), O_RDWR);
        // 底层复制各段起止位置和标志，FUSE 在删除前检查所有边界是否按块对齐。
        auto res = hf3fs_punchhole(fd, start.size(), start.data(), end.data(), flags);
        // 无论 ioctl 成败都尝试关闭本次打开的描述符，后续使用已保存的返回码。
        close(fd);
        // 分批删除中途失败时先前已删除的块不会回滚，可按原区间重试。
        if (res != 0) {
          // 打洞接口直接返回正错误号，不依赖 close 后的 errno。
          throw OSException{res};
        }
      },
      py::arg("filename"),
      py::arg("start"),
      py::arg("end"),
      py::arg("flags") = 0);

  // 已有文件描述符时直接借用它发起打洞，调用方仍负责关闭。
  m.def(
      "punch_hole",
      [](int fd, const std::vector<size_t> &start, const std::vector<size_t> &end, size_t flags) {
        // 在底层按起点数复制两组数组前检查长度和容量，防止读取或写入越界。
        if (start.size() != end.size() || start.size() > HF3FS_IOCTL_PUNCH_HOLE_MAX) {
          // 数组不匹配或区间过多时不向 FUSE 发送请求。
          throw std::runtime_error("size not equal");
        }
        // 按左闭右开的字节区间请求删除整块，FUSE 结合布局和路由计算各块所在链。
        auto res = hf3fs_punchhole(fd, start.size(), start.data(), end.data(), flags);
        // 只读挂载或未对齐的边界都会导致 ioctl 失败。
        if (res != 0) {
          // 把原生错误号交给 Python，借用的描述符仍由调用方持有。
          throw OSException{res};
        }
      },
      py::arg("fd"),
      py::arg("start"),
      py::arg("end"),
      py::arg("flags") = 0);
}
