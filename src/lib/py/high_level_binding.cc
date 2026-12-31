#include <pybind11/chrono.h>
#include <pybind11/gil.h>
#include <pybind11/pybind11.h>
#include <pybind11/pytypes.h>
#include <pybind11/stl.h>

#include "lib/api/HighLevelFuseIo.h"

namespace py = pybind11;

namespace hf3fs::high_level_fuse_io {

// 调用线程放开 GIL 等待整批结果，其他 Python 线程可同时提交批次。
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
      // 每个线程默认分配 32 MiB，超出容量的单项直接走 pread 或 pwrite，可能先于已暂存的请求执行。
      .def_readwrite("iov_size", &Config::iov_size)
      // 读写环各有这么多槽，下一项入环前若槽已满或共享区放不下，就先提交并等待当前子批次。
      .def_readwrite("ior_entries", &Config::ior_entries)
      // 数据区和两个环共用这个 NUMA 节点号，默认负值不指定节点。
      .def_readwrite("numa", &Config::numa);
  // 允许请求对象附加 Python 属性，以便给原生指针保留对应的缓冲区对象。
  py::class_<Iocb>(m, "HighLevelIocb", py::dynamic_attr())
      // 未绑定缓冲区或绑定了空视图时，工作线程直接记零，跳过文件描述符检查和读写。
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

        // 任务只复制指针，释放 GIL 后工作线程仍会从此处取写入数据或向此处回填读取结果。
        self.buf = info.ptr;
        // 同一长度还决定请求能否放入共享内存以及何时切分子批次。
        self.nbytes = static_cast<uint64_t>(total_bytes);

        py::gil_scoped_acquire acquire;
        // 只有 Python 请求对象通过 _buffer 保留缓冲区，读写返回前应保留该对象且不要重新绑定或调整大小。
        py::cast(self).attr("_buffer") = buf;
      });
  // 批量客户端把每次调用的结果按输入下标排列，便于逐项检查短传输和负错误码。
  py::class_<Client>(m, "HighLevelClient")
      // 构造时仅分配内部实现，没有可用线程池时读写会逐项返回负 EINVAL。
      .def(py::init<>())
      // 参数校验失败返回 -EINVAL 并保留原线程池，换池后若任一线程初始化失败则清空新池并返回负错误码。
      .def("init", &Client::init)
      // 同步读取一组请求，环上短读只将实际读到的有效字节复制回各自的缓冲区。
      .def("read",
           [](Client &client, const std::vector<Iocb> &iocbs) {
             // 工作线程按完成项的 userdata 还原输入下标，再通过 promise 一次交回结果数组。
             return run_without_gil([&] { return client.read(iocbs); });
           })
      // 同步写入一组请求，能放进环的各项先从调用方缓冲区复制到线程私有共享内存。
      .def("write",
           [](Client &client, const std::vector<Iocb> &iocbs) {
             // 准备失败只记该项，提交或等待返回负值则记入整个子批次，工作线程不会自动重提。
             return run_without_gil([&] { return client.write(iocbs); });
           })
      // 使用不复制描述符的注册模式，将底层正错误号转成负值交给 Python 检查。
      .def("reg_fd", &Client::reg_fd)
      // 注销不会等待在途批次，调用方应等读写返回后再注销，最后关闭原描述符。
      .def("dereg_fd", &Client::dereg_fd);
}

}  // namespace hf3fs::high_level_fuse_io