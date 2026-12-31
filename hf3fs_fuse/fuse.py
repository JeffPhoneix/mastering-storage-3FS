import os

# 挂载信息由原生库从当前进程的 /proc/self/mountinfo 读取。
from hf3fs_py_fuse_io import extract_mount_point


# 原生库用 canonical 解析已存在的路径，目标尚未创建时先退到可查到的最近祖先。
def _existing_ancestor(p):
    # 先接受路径协议对象并解析符号链接，后续沿目标所在目录向上查找。
    cur = os.path.realpath(os.fspath(p))
    # exists 也可能因无权访问而返回假，此时只能按上层路径推断挂载归属。
    while not os.path.exists(cur):
        parent = os.path.dirname(cur)
        # 到达根目录后父路径不再变化，即使存在性检查仍失败也要停止。
        if parent == cur:
            break
        cur = parent
    return cur


# 原生库逐个比对完整路径分量，嵌套挂载中优先返回匹配更深的根目录。
def get_mount_point(p):
    """Return the 3FS mount point containing path p, or None if p is not on 3FS."""
    # 单独挂载 3fs-virt 时取其父目录，供注册缓冲区和环时拼接虚拟路径。
    # 无匹配才返回 None，候选路径在检查后消失仍可能导致 canonical 抛出异常。
    return extract_mount_point(_existing_ancestor(p))


# 仅判断路径是否匹配挂载前缀，不能据此断定目标已存在或可以打开。
def check_on_hf3fs(p):
    """Return True if path p resides under a mounted 3FS filesystem."""
    return get_mount_point(p) is not None

