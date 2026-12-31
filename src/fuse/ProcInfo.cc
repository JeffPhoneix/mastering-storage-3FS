#include "fuse/ProcInfo.h"

#include <cstdlib>
#include <fstream>
#include <sstream>

namespace hf3fs::fuse {

// 从发起 FUSE 请求的线程号推导用于登记 IOV 的进程号。
pid_t proc_tgid(pid_t tid) {
  // 按线程号打开状态文件，线程已退出时可能无法读取。
  std::ifstream f("/proc/" + std::to_string(tid) + "/status");
  std::string line;
  // 逐行查找线程组字段，读至末尾或读取失败都转入回退路径。
  while (std::getline(f, line)) {
    // 只匹配行首的 Tgid 字段，避免误取线程自身的 Pid。
    if (line.starts_with("Tgid:")) {
      // 跳过五字节字段名和冒号，按十进制读取其后的组号。
      return atoi(line.c_str() + 5);
    }
  }
  // 未找到字段时沿用传入编号，不把读取失败变成文件操作错误。
  return tid;
}

// 读取进程启动时刻，供虚拟目录打开和 IOV 登记核对同一代进程。
uint64_t proc_starttime(pid_t pid) {
  // 非正编号无法指向可识别的进程。
  if (pid <= 0) {
    // 以零表示启动时刻未知，目录释放时不能据此清扫其他进程的登记。
    return 0;
  }
  // 从进程统计文件取开机以来的启动刻度。
  std::ifstream f("/proc/" + std::to_string(pid) + "/stat");
  std::string line;
  // 进程消失或统计文件不可读时没有可解析的记录。
  if (!std::getline(f, line)) {
    // 保留未知身份语义，不用当前时刻替代启动时刻。
    return 0;
  }
  // 从最后一个右括号切分，避免进程名内的空格或右括号扰乱列号。
  auto rp = line.rfind(')');  // comm field may contain spaces, parse from past it
  // 缺少名称结束符时无法可靠定位后续字段。
  if (rp == std::string::npos) {
    // 记录结构不完整时放弃识别进程代次。
    return 0;
  }
  // 仅对名称之后的字段按空白分词，首项是状态。
  std::istringstream iss(line.substr(rp + 1));
  std::string tok;
  // 逐个跳过第 3 至 21 列，使下一次提取落在启动时间列。
  for (int field = 3; field <= 21; ++field) {  // state is field 3, starttime is field 22
    // 用字符串接收不同类型的列，截断时流会保持读取失败状态。
    iss >> tok;
  }
  // 预置未知值，前面缺列导致流已失败时仍返回零。
  uint64_t startTime = 0;
  // 按无符号整数提取第 22 列，不换算成墙上时间。
  iss >> startTime;
  // 把原始滴答数交给调用方与进程号配对。
  return startTime;
}

// 为日志拼出可读的进程参数串，读取失败时允许返回空串。
std::string proc_cmdline(pid_t pid) {
  // 按调用方提供的编号读取命令行，参数在文件中以零字节分隔。
  std::ifstream f("/proc/" + std::to_string(pid) + "/cmdline");
  std::stringstream buffer;
  // 读入整个流，保留参数边界供后面逐字节替换。
  buffer << f.rdbuf();
  // 取得可修改副本，不依赖文件流继续存活。
  auto name = buffer.str();
  // 遍历完整字节串，越过首个参数末尾继续处理其余参数。
  for (auto &c : name) {
    // 只替换零字节，保留参数内部已有的空白。
    if (c == 0) {
      // 用空格连接参数，末尾的终止符也会变成空格。
      c = ' ';
    }
  }
  // 返回展示用文本，不从中推断请求身份。
  return name;
}

}  // namespace hf3fs::fuse
