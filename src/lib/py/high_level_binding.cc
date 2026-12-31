#include <pybind11/chrono.h>
#include <pybind11/gil.h>
#include <pybind11/pybind11.h>
#include <pybind11/pytypes.h>
#include <pybind11/stl.h>

#include "lib/api/HighLevelFuseIo.h"

namespace py = pybind11;

namespace hf3fs::high_level_fuse_io {

// 在调用线程同步执行整批 I/O，让其他 Python 线程能在等待期间提交各自的批次。
auto run_without_gil(auto &&f) {
  // 作用域结束时重新获取 GIL，随后 pybind11 才把原生结果转换成 Python 对象。
  py::gil_scoped_release release;
  // 直接调用闭包并返回其结果，线程池排队和等待由 Client 在内部完成。
  return f();
}

// hf3fs_fuse.high_level 从这里导出配置、单项请求和同步批量客户端。
PYBIND11_MODULE(hf3fs_py_high_level, m) {
  // 初始化时按值传入配置，之后修改 Python 配置对象不会调整已建好的线程池。
  py::class_<Config>(m, "HighLevelIoConfig")
      // 使用 C++ 默认参数创建配置，调用方还需指定文件所在挂载点。
      .def(py::init<>())
      // 每个工作线程都在这个挂载点注册数据缓冲区和读写环。
      .def_readwrite("hf3fs_mount_point", &Config::hf3fs_mount_point)
      // 默认启动 16 个线程，一次调用的整批请求只交给其中一个线程。
      .def_readwrite("num_threads", &Config::num_threads)
      // 容量按待处理批次计，队列满时提交线程阻塞到有空位。
      .def_readwrite("queue_capacity", &Config::queue_capacity)
      // 每个线程的共享内存默认有 32 MiB，单项超过该字节数就改走 pread 或 pwrite。
      .def_readwrite("iov_size", &Config::iov_size)
      // 读环和写环各按此项数创建，凑满一环或剩余空间不足时先提交已有子批次。
      .def_readwrite("ior_entries", &Config::ior_entries)
      // 数据区和两个环共用这个 NUMA 节点号，默认负值不指定节点。
      .def_readwrite("numa", &Config::numa);
  // 允许请求对象附加 Python 属性，以便给原生指针保留对应的缓冲区对象。
  py::class_<Iocb>(m, "HighLevelIocb", py::dynamic_attr())
      // 初始长度为零，工作线程会直接返回零字节，直到 set_buffer 设置传输范围。
      .def(py::init<>())
      // 从文件内的绝对字节偏移开始传输，默认从文件头开始。
      .def_readwrite("offset", &Iocb::offset)
      // 默认值为负一，实际读写前应换成已注册且访问模式匹配的文件描述符。
      .def_readwrite("fd", &Iocb::fd)
      // 将整个 Python 缓冲区绑定为一次传输的源或目的，调用结束前应保持地址稳定。
      .def("set_buffer", [](Iocb &self, py::buffer buf) {
        // 即使准备用于写文件也要求可写视图，只读对象会在此处被拒绝。
        py::buffer_info info = buf.request(true);
        // 按元素总数折算字节数，后续按连续区间访问，调用者需保证布局连续。
        size_t total_bytes = info.size * info.itemsize;

        // 线程池复制请求时只复制这个地址，读完成后工作线程会向该地址回填数据。
        self.buf = info.ptr;
        // 同一长度还决定请求能否放入共享内存以及何时切分子批次。
        self.nbytes = static_cast<uint64_t>(total_bytes);

        // 修改 Python 实例属性时需要持有 GIL。
        py::gil_scoped_acquire acquire;
        // 让原请求持有导出对象，局部 buffer_info 释放后仍需保留原请求且避免调整缓冲区大小。
        py::cast(self).attr("_buffer") = buf;
      });
  // 批量客户端把每次调用的结果按输入下标排列，便于逐项检查短传输和负错误码。
  py::class_<Client>(m, "HighLevelClient")
      // 构造时仅分配内部实现，没有可用线程池时读写会逐项返回负 EINVAL。
      .def(py::init<>())
      // 检查线程数和各容量均为正，再等所有线程报告资源创建结果，失败时返回负错误码。
      .def("init", &Client::init)
      // 同步读取一组请求，环上短读只将实际读到的有效字节复制回各自的缓冲区。
      .def("read",
           [](Client &client, const std::vector<Iocb> &iocbs) {
             // 等工作线程通过 promise 交回结果数组，等待期间不占用 GIL。
             return run_without_gil([&] { return client.read(iocbs); });
           })
      // 同步写入一组请求，能放进环的各项先从调用方缓冲区复制到线程私有共享内存。
      .def("write",
           [](Client &client, const std::vector<Iocb> &iocbs) {
             // 释放 GIL 等待所有子批次结束，提交或等待失败会在受影响的各项中返回负错误码。
             return run_without_gil([&] { return client.write(iocbs); });
           })
      // 使用不复制描述符的注册模式，将底层正错误号转成负值交给 Python 检查。
      .def("reg_fd", &Client::reg_fd)
      // 等相关批次返回后先注销再关闭原描述符，以免编号复用后仍查到旧 inode。
      .def("dereg_fd", &Client::dereg_fd);
}

}  // namespace hf3fs::high_level_fuse_io