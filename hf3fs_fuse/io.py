# 通过模块名访问原生句柄类型，区分下方同名的 Python 包装类。
import hf3fs_py_fuse_io as h3fio
# 直接导出描述符、文件操作和共享内存接口，跨挂载点共享的句柄由 iovunshare 注销。
from hf3fs_py_fuse_io import (register_fd, deregister_fd, force_fsync, extract_mount_point, hardlink, punch_hole,
                                iovshare, iovunshare, iovcreate, iovdestroy)

import multiprocessing.shared_memory
import os
import os.path
from uuid import uuid4

# 把原生缓冲区句柄与本层负责删除的挂载点注册链接放在一起。
class iovec:
    # 创建方式决定链接由 Python 包装对象还是原生所有者管理。
    def __init__(self, iov, link):
        # 保留原生句柄供切片和准备请求使用，外部传入的共享内存仍由调用方保活。
        self.iov = iov
        # 记录完整注册路径，原生库自行管理注册时此处为 None。
        self.link = link

    # 包装对象回收时撤销由 make_iovec 建立的注册。
    def __del__(self):
        # 只有本层创建了链接才需要在这里删除，避免重复清理原生所有者的注册。
        if self.link:
            # 触发 FUSE 的 IovsNode.unlink 移除登记，调用方仍需负责共享内存本身。
            os.unlink(self.link)

    # 为一次读写截取连续的缓冲区范围，切片长度决定请求字节数。
    def __getitem__(self, slice):
        # 绑定只接受步长为一的切片，返回持有底层句柄引用的原生视图，数据仍在原处。
        return self.iov[slice]

    # 切片赋值依赖底层对象提供写入接口。
    def __setitem__(self, slice, val):
         # 当前原生绑定只定义了取片操作，直接赋值可能触发 TypeError。
         self.iov[slice] = val

    # 允许调用者直接从包装对象读取注册标识。
    @property
    # 切片沿用原缓冲区的标识，具体区间由相对起点和长度区分。
    def id(self):
        '''注册 key 使用的 iovec uuid（十六进制）'''
        # 绑定把十六字节标识转为十六进制字符串，注册名中的块大小后缀另算。
        return self.iov.id

    # 确认在途请求已完成且视图不再使用后，可显式释放自有共享内存。
    def destroy(self):
        '''销毁 owner iovec（make_owner_iovec 创建）；shared/wrapped 句柄不要调用'''
        # 已成功销毁的包装对象可再次调用此方法而不重复释放。
        if self.iov is not None:
            # 绑定拒绝非所有者句柄，成功时撤销注册并清空原生地址，使旧切片无法再正常取片。
            h3fio.iovdestroy(self.iov)
            # 仅在原生销毁成功后丢弃句柄，调用失败时保留原引用。
            self.iov = None

# 同一方向的请求共用一个提交环和完成环，按槽位关联请求与结果。
class ioring:
    # 接管工厂创建的原生环引用，供准备、通知和取回结果时共用。
    def __init__(self, ior):
        # 原生环按请求槽位保留切片，最后一个环引用释放时由绑定销毁环。
        self.ior = ior

    # 计算环布局无需先分配共享内存或创建实例。
    @staticmethod
    # 计算环结构所需的字节数，布局会在请求容量之外多留一项以区分环满和环空。
    def size_for_entries(entries):
        # 沿用原生 IoRing.bytesRequired 的布局计算，数据缓冲区需要另行分配。
        return h3fio.ioring.size_for_entries(entries)

    # 准备请求时指定与环一致的读写方向、已注册的 fd、文件字节偏移和可选的 userdata。
    def prepare(self, iov, *args, **kwargs):
        # 仅解包类型恰好为本模块 iovec 的实例，子类也会进入另一分支。
        if type(iov) == iovec:
            # 传入整个原生句柄时使用它的全部长度，环满会以 EAGAIN 对应的 OSError 返回。
            return self.ior.prepare(iov.iov, *args, **kwargs)
        # 取片得到的对象已经是原生句柄，可直接交给绑定。
        else:
            # 原生库记录切片相对基址的偏移，普通环在提交队列锁内发布请求后后台即可执行。
            return self.ior.prepare(iov, *args, **kwargs)

    # 通知 FUSE 扫描队列，严格批次须由同一线程完成准备和提交。
    def submit(self):
        # 严格模式此时才发布整批请求，返回的原生环可继续调用 wait 获取完成结果。
        return self.ior.submit()

    # 按关键字指定返回条数上限、期望的最少条数和等待时限，超时可只拿到部分结果。
    def wait(self, *args, **kwargs):
        # FUSE 在锁内写入完成项、解锁后唤醒等待者，原生库原子推进队尾成功后才回收对应槽位。
        # 绑定释放解释器锁等待完成项，按槽位找回切片并附上 result 和 userdata 后返回列表。
        return self.ior.wait(*args, **kwargs)

# 保留供调用方传参的优先级常量，当前原生环构造函数忽略 priority。
class IorPriority(object):
    # 高优先级沿用负一的旧编码。
    HIGH = -1
    # 普通优先级对应零值。
    NORMAL = 0
    # 低优先级沿用正一的旧编码。
    LOW = 1
    
# 需要由原生库分配并管理共享内存时，从此入口取得所有者句柄。
def make_owner_iovec(hf3fs_mount_point, size, block_size=0, numa=-1):
    '''
    创建一个 owner iovec（内部 hf3fs_iovcreate2），句柄拥有自己的 shm

    Args:
        hf3fs_mount_point: hf3fs 的挂载点
        size: 共享内存大小
        block_size: 默认为 0，代表整体视为一个 block
        numa: 默认为 -1，代表不进行 numa 绑定

    使用完毕后调用 iov.destroy() 释放（owner 句柄）。
    '''
    # 由原生库按字节数创建并注册缓冲区，包装层无需另存链接，最后一个原生引用释放时也会清理。
    return iovec(h3fio.iovcreate(hf3fs_mount_point, size, block_size, numa), None)


# 把已有共享内存登记到指定挂载点，调用方需保留映射和包装对象直到读写完成。
def make_iovec(shm, hf3fs_mount_point, block_size=0, numa=-1, use_dev_shm=True):
    '''
    创建 iovec 对象

    Args:
        shm: Python multiprocessing.shared_memory.SharedMemory 对象
        hf3fs_mount_point: hf3fs 挂载点（如 /hf3fs-example/prod）
        block_size: 默认为 0，代表整体视为一个 block，系统会按照 block_size 按块分配内存，防止触发 IB 注册驱动问题
        numa: 默认为 -1，代表不进行 numa 绑定，指定此参数可以指定内存绑定到固定 numa
    '''
    # 为本次注册生成唯一标识，FUSE 与本地请求通过同一标识查找这段内存。
    id = str(uuid4())
    # 默认按 Python 共享内存名称定位 Linux 共享内存文件。
    if use_dev_shm:
        # 拼出守护进程打开映射时使用的路径并消除重复分隔符。
        target = os.path.normpath(f'/dev/shm/{shm.name}')
    # 已有文件路径时跳过默认共享内存目录。
    else:
        # 沿用调用方提供的路径，规范化操作不会把相对路径改成绝对路径。
        target = os.path.normpath(shm.name)
    # 仅正块大小写入注册名的 .b 后缀，供 FUSE 解析缓冲区分块方式。
    link = f'{hf3fs_mount_point}/3fs-virt/iovs/{id}{f".b{block_size}" if block_size > 0 else ""}'

    # 创建虚拟链接触发 IovsNode.symlink 注册映射，失败时不会构造本地句柄。
    os.symlink(target, link)

    # 绑定借用可写地址并在 numa 非负时尝试绑定节点，构造失败时此处没有回滚已建链接。
    return iovec(h3fio.iovec(shm.buf, id, hf3fs_mount_point, block_size, numa), link)

# 为指定挂载点创建单向环，严格批次与普通环采用不同的发布时机。
def make_ioring(hf3fs_mount_point, entries, for_read=True, io_depth=0, priority=None, timeout=None, numa=-1, flags=0, batch=False):
    '''
    创建 ioring 对象
    可以用 io_depth 参数来控制读取策略，有以下三种情况：
    io_depth = 0 时，ioring 每次后台扫描任务或被通知有后台任务时，提交全部 io
    io_depth > 0 时，ioring 每次提交 io_depth 个 io，用户需保证最终有足量任务，否则 ioring 在 wait 时会卡住
    io_depth < 0 时，ioring 每次后台扫描任务或被通知有后台任务时，提交最多 -io_depth 个 io

    Args:
        hf3fs_mount_point: hf3fs 挂载点（如 /hf3fs-example/prod）
        entries: ioring 最大存放 io 操作的个数
        for_read: 指定该 ioring 执行的操作，读为 True，写为 False
        io_depth: 指定读取策略
        numa: 默认为 -1，代表不进行 numa 绑定，指定此参数可以指定将 ioring 通信使用的内存绑定到固定 numa
        flags: 读写操作的一些额外选项，现在有用取值的主要是2可以在读到洞的时候报错而不是填0
    '''
    # 深度为负时，非零 timeout 限制后台等待凑批的毫秒数，与 wait 的结果等待时限分开。
    # 普通路径传入深度和超时，batch 为真时绑定改用强制严格批次的接口并省略这两个参数。
    return ioring(h3fio.ioring(hf3fs_mount_point, entries, for_read, io_depth, priority, timeout, numa, flags, batch))

# @param cb if set, will callback with read data and current offset, will return None
# suggested use is to use cb 
# 从 off 指定的字节位置分块读取，调用方可收集完整字节串或用回调逐块控制下一次读取。
def read_file(fn, hf3fs_mount_point=None, block_size=1 << 30, off=0, priority=None, cb=None):
    # 仅在未指定挂载点时才需要从文件路径推断数据区和环的注册位置。
    if hf3fs_mount_point is None:
        # 这里直接按现有文件查挂载点，查无匹配时没有额外的路径回退。
        hf3fs_mount_point = extract_mount_point(fn)

    # 仅无回调时保存各块的独立副本，避免下次读取覆盖已收集的数据。
    bufs = []

    # 正常结束和异常退出都执行末尾清理，初始化中途失败时部分局部变量可能尚未赋值。
    try:
        # 只读打开目标文件，保留描述符直到最后一次读请求结束。
        fd = os.open(fn, os.O_RDONLY)
        # 默认不复制 fd，注册表记录 inode 和访问模式供准备请求时校验。
        register_fd(fd)
        # 按单次读取的字节数分配一块共享内存，后续各轮复用同一映射。
        shm = multiprocessing.shared_memory.SharedMemory(size=block_size, create=True)
        # 将整块缓冲区注册到目标挂载点，这里没有单独指定注册分块大小。
        iov = make_iovec(shm, hf3fs_mount_point)
        # 只允许一项在途读取，每轮取回结果后才会再次使用同一块内存。
        ior = make_ioring(hf3fs_mount_point, 1, priority=priority)

        # 计数器只记录顺序推进次数，实际文件位置由 roff 单独维护。
        i = 0
        # 首轮从调用方给出的字节偏移开始，允许跳过文件前缀。
        roff = off
        # 每轮等待读取完成，再根据有效字节数和回调结果决定是否继续。
        while True:
            # 用完整切片接收数据，True 指定读方向，文件位置由 roff 显式传入。
            ior.prepare(iov[:], True, fd, roff)
            # 通知后台后无超时地等待唯一请求的完成项，取回的切片携带本次实际结果。
            done = ior.submit().wait(min_results=1)[0]
            # 负值表示这项读操作失败，不能把缓冲区中的旧内容当作有效数据。
            if done.result < 0:
                # 把负错误码取反传给异常构造函数，退出读取并进入清理，不在此层重试。
                raise OSError(-done.result)

            # 零字节结果直接结束读取，不向回调传递空视图。
            if done.result == 0:
                # 转入循环后的结果汇总，保留此前已经读到的数据。
                break

            # 没有回调时需要把有效区间保存到本轮之外。
            if cb is None:
                # 只复制本次实际读到的字节，短读时尾部仍可能留有上轮数据。
                bufs.append(bytes(shm.buf[:done.result]))
            # 回调模式把本轮数据交给调用方决定如何消费。
            else:
                # 传入共享内存视图和本轮文件起点，需长期保存的数据应在返回前复制。
                res = cb(shm.buf[:done.result], roff)
                # 只把确切的 int 解释为下一次绝对偏移，布尔值仍按是否停止处理。
                if type(res) == int:
                    # 允许回调指定零或更早的位置，因此也可能反复读取同一区间。
                    roff = res
                    # 跳过短读判断和默认步进，即使本轮不足一块也按新位置再读。
                    continue
                # 非整数的真值要求立即停止，假值则继续执行常规短读判断。
                elif res:
                    # 提前返回 None 也会执行 finally 释放资源。
                    return

            # 短读可能来自文件末尾或空洞，此处统一视为本次读取的终点。
            if done.result < block_size:
                # 本轮有效数据已经交付，无需再补读剩余区间。
                break

            # 只有整块读满且回调未改道时才计入顺序推进次数。
            i += 1
            # 整块数据已经消费，下一次从紧接其后的文件字节开始。
            roff += block_size

        # 回调模式的数据已逐块交付，循环结束后无需拼接。
        if cb is not None:
            # 以 None 表示此次调用不提供汇总字节串。
            return
        
        # 仅收到一块时已有完整的不可变副本。
        if len(bufs) == 1:
            # 直接返回该块，清理共享内存不会影响这份副本。
            return bufs[0]
        # 多块和完全未读到数据的情况共用拼接路径。
        else:
            # 按读取次序合并各块，空列表自然得到空字节串。
            return b''.join(bufs)
    # 清理按下列顺序执行，任一步抛出异常都会阻止后续步骤。
    finally:
        # 先撤销注册，避免关闭后相同编号被其他文件复用时仍关联旧 inode。
        deregister_fd(fd)
        # 默认注册不持有额外描述符，原始 fd 由本函数关闭。
        os.close(fd)
        # 释放本地环引用，让原生析构路径回收队列及其通信资源。
        del ior
        # 释放包装对象以删除虚拟注册链接，完成切片引用的是底层句柄。
        del iov
        # 关闭本进程的映射，回调若留有导出的视图，此处可能抛出 BufferError。
        shm.close()
        # 移除共享内存名称，阻止其他进程再通过该名称打开它。
        shm.unlink()
