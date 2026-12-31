#pragma once

#include <cstdint>
#include <string>
#include <sys/types.h>

namespace hf3fs::fuse {
// /proc readers shared by the fuse handlers and the virtual nodes

// the thread group (process) id of a thread; the tid itself if unreadable
// 把请求线程归到进程，无法读取线程组字段时保留原线程号。
pid_t proc_tgid(pid_t tid);

// process start time in clock ticks since boot, field 22 of /proc/<pid>/stat; 0 if unreadable.
// together with the pid it identifies a process incarnation, telling apart reused pids
// 返回从开机到该进程启动时的时钟滴答数，零表示 IOV 目录无法据此确认打开者。
uint64_t proc_starttime(pid_t pid);

// 为请求错误和递归删除日志读取命令行，参数间的零字节转为空格。
std::string proc_cmdline(pid_t pid);
}  // namespace hf3fs::fuse
