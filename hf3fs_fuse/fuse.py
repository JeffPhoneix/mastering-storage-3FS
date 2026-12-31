import os

# 挂载信息由原生库从当前进程的 /proc/self/mountinfo 读取。
from hf3fs_py_fuse_io import extract_mount_point


# 为尚未创建的目标寻找可供原生库规范化的最近已有路径。
def _existing_ancestor(p):
    # 先接受路径协议对象并解析符号链接，后续沿目标所在目录向上查找。
    cur = os.path.realpath(os.fspath(p))
    # 路径本身已存在时直接保留它，否则每轮去掉一个不存在的末级分量。
    while not os.path.exists(cur):
        # 从当前候选取父目录，避免再次从原始路径开始。
        parent = os.path.dirname(cur)
        # 到达根目录后父路径不再变化，即使存在性检查仍失败也要停止。
        if parent == cur:
            # 保留最后的候选路径交给下游解析。
            break
        # 下一轮检查刚退到的父目录是否存在。
        cur = parent
    # 返回用于匹配挂载点的路径，原目标本身仍可能不存在。
    return cur


# 按解析后的路径分量匹配挂载点，允许调用者提前判断新文件的归属。
def get_mount_point(p):
    """Return the 3FS mount point containing path p, or None if p is not on 3FS."""
    # 原生库也识别单独挂载的 3fs-virt 的父目录，未匹配时绑定返回 None。
    return extract_mount_point(_existing_ancestor(p))


# 只需判断挂载归属的调用方可跳过对挂载路径字符串的处理。
def check_on_hf3fs(p):
    """Return True if path p resides under a mounted 3FS filesystem."""
    # 仅以是否找到挂载点为准，不检查目标文件能否打开。
    return get_mount_point(p) is not None

