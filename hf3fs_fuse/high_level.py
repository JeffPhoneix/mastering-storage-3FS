# Client.init 按值接收配置，queue_capacity 按待处理批次计，队列满时提交线程会阻塞。
# 每个工作线程在指定挂载点分配 iov_size 字节的共享区，读、写两个严格批次环各有 ior_entries 个请求槽。
from hf3fs_py_high_level import HighLevelIoConfig as Config
# Iocb 用 fd 和绝对字节偏移 offset 定位文件区间，set_buffer 对读写两种操作都要求可写缓冲区。
# 工作线程按连续字节访问原地址，调用返回前应保留请求和缓冲区，避免调整缓冲区大小。
from hf3fs_py_high_level import HighLevelIocb as Iocb
# init 和 reg_fd 失败时返回负错误码，注册不复制 fd，相关调用结束后须先 dereg_fd 再关闭。
# read 和 write 释放解释器锁同步等待整批结果，工作线程按输入下标回填各项字节数或负错误码。
# 零长度项直接返回零，单项超过 iov_size 时改走 pread 或 pwrite，出错前已传输的字节仍计入结果。
from hf3fs_py_high_level import HighLevelClient as Client
