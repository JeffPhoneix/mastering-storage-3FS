#include "FuseBdi.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <folly/Conv.h>
#include <folly/FileUtil.h>
#include <folly/String.h>
#include <folly/logging/xlog.h>
#include <unistd.h>
#include <vector>

namespace hf3fs::fuse {
namespace {

// mountinfo escapes space, tab, newline and backslash as \ooo.
// 先按字段切分挂载记录，再还原路径中的转义字节，以免路径内的空格被当成分隔符。
std::string unescapeMountinfo(std::string_view s) {
  // 单独保存解码结果，输入仍由挂载信息缓冲区持有。
  std::string out;
  // 每组转义最多还原成一个字节，原长度足够容纳结果。
  out.reserve(s.size());
  // 按字节扫描路径，成功解码时本轮额外消费三个数字。
  for (size_t i = 0; i < s.size(); ++i) {
    // 反斜杠后至少还剩三字节才尝试解码，残缺尾部按原文保留。
    if (s[i] == '\\' && i + 3 < s.size()) {
      // 只借用紧随其后的三个字符，不吞掉相邻路径内容。
      auto oct = s.substr(i + 1, 3);
      // 逐位检查是否落在零到七，任一不符就按普通字符继续。
      if (std::all_of(oct.begin(), oct.end(), [](char c) { return c >= '0' && c <= '7'; })) {
        // 用八进制位权合成一个路径字节，恢复空白或反斜杠。
        out.push_back(static_cast<char>((oct[0] - '0') * 64 + (oct[1] - '0') * 8 + (oct[2] - '0')));
        // 跳过已解码的三位，循环末尾再推进到下一字符。
        i += 3;
        // 本轮已写入解码结果，跳过下方的原字符复制。
        continue;
      }
    }
    // 普通字节和无法识别的转义起始符都原样保留。
    out.push_back(s[i]);
  }
  // 返回可直接与 libfuse 挂载点比较的路径。
  return out;
}

// 读取 sysfs 的字节数属性，用空结果区分不可用和有效的零。
std::optional<uint64_t> readU64(const std::string &path) {
  std::string content;
  // 文件缺失或无权读取时让调用者按属性不可用处理。
  if (!folly::readFile(path.c_str(), content)) {
    return std::nullopt;
  }
  try {
    // 去掉 sysfs 数值末尾的换行再转为无符号字节数。
    return folly::to<uint64_t>(folly::trimWhitespace(content));
  } catch (...) {
    // 数值无效与读取失败一样，读上限时跳过限幅，回读时记录为未知。
    return std::nullopt;
  }
}

}  // namespace

// 从当前进程可见的挂载记录中选取目标路径对应的主次设备号。
std::optional<std::string> findMountDevice(std::string_view mountinfo, std::string_view mountpoint) {
  // 初始为空，扫描过程中保存最近一次匹配的设备号。
  std::optional<std::string> device;
  std::vector<std::string_view> lines;
  // 按换行切出视图，扫描期间不复制整份挂载表。
  folly::split('\n', mountinfo, lines);
  // 遍历到末行以覆盖同一路径较早的挂载记录。
  for (auto line : lines) {
    // id parent maj:min root mountpoint ...
    std::vector<std::string_view> fields;
    // 按未转义的空格切列，设备号和挂载点分别在第三、第五列。
    folly::split(' ', line, fields);
    // 空行或残缺记录没有挂载点，跳过后继续查找。
    if (fields.size() < 5) {
      continue;
    }
    // 还原第五列后做完整路径比较，避免把子目录当作挂载点。
    if (unescapeMountinfo(fields[4]) == mountpoint) {
      // a later line is mounted on top of an earlier one
      // 复制设备号使结果脱离输入视图，并替换之前匹配的值。
      device = std::string(fields[2]);
    }
  }
  // 没有任何记录匹配时保持为空，调用方据此放弃写入。
  return device;
}

// 设置该挂载的最低脏页份额，缓解近期回写量少时写入频繁受限的问题。
void setBdiMinDirtyBytes(const std::string &mountpoint,
                         uint64_t bytes,
                         const std::string &mountinfoPath,
                         const std::string &bdiRoot) {
  // 零表示沿用内核设置，连挂载表也无需读取。
  if (bytes == 0) {
    return;
  }

  // Not stat(mountpoint): this runs before the session loop, so a FUSE request would never be answered.
  // 会话还未接收请求，仅读进程挂载表，避免对新挂载点发起等待自身应答的操作。
  std::string mountinfo;
  // 读取失败时记录系统错误并返回，主循环仍可启动。
  if (!folly::readFile(mountinfoPath.c_str(), mountinfo)) {
    XLOGF(ERR, "BDI min dirty: read {} failed: {}", mountinfoPath, folly::errnoStr(errno));
    return;
  }
  // 按已解析的挂载路径定位设备，供拼接该挂载专属的 BDI 目录。
  auto device = findMountDevice(mountinfo, mountpoint);
  // 找不到设备就停止调整，避免向其他设备写入阈值。
  if (!device) {
    XLOGF(ERR, "BDI min dirty: mount {} not found in {}", mountpoint, mountinfoPath);
    return;
  }

  // 用主次设备号选中 sysfs 下对应的回写设备目录。
  auto dir = fmt::format("{}/{}", bdiRoot, *device);
  // 先采用配置字节数，读不到上限时仍按这个值尝试写入。
  auto target = bytes;
  // The kernel rejects a min above max; both are stored as rounded ratios, so stay well below max.
  // 仅当上限可读且请求超过其一半时才压低目标，为内核比例取整留出余量。
  if (auto maxBytes = readU64(dir + "/max_bytes"); maxBytes && *maxBytes / 2 < target) {
    // 按整数除法向下取整，即使结果为零也继续写入。
    target = *maxBytes / 2;
  }

  // 选择最小脏页份额属性，保持设备上限不变。
  auto path = dir + "/min_bytes";
  // 按 sysfs 文本接口要求把目标字节数转换为十进制。
  auto value = std::to_string(target);
  // 只写打开现有属性，并避免描述符被后续执行的新程序继承。
  int fd = ::open(path.c_str(), O_WRONLY | O_CLOEXEC);
  // 缺少属性或权限不足时记录错误并结束本次调整。
  if (fd < 0) {
    XLOGF(ERR, "BDI min dirty: open {} failed: {}", path, folly::errnoStr(errno));
    return;
  }
  // 尝试写完整个数值字符串，不把末尾空字符发送给内核。
  auto written = folly::writeFull(fd, value.data(), value.size());
  // 先保存写入时的错误码，防止关闭描述符时覆盖。
  auto writeErrno = errno;
  // 无论写入成功与否都在检查结果前释放描述符。
  ::close(fd);
  // writeFull 最终未写满时只记录错误，主循环不重试这次调整，仍会进入会话循环。
  if (written != static_cast<ssize_t>(value.size())) {
    XLOGF(ERR, "BDI min dirty: write {} to {} failed: {}", value, path, folly::errnoStr(writeErrno));
    return;
  }

  // the kernel stores a ratio of the current dirty limit, so the value read back is rounded
  // 回读内核折算后的字节数供日志比较，读取失败只显示未知，不重复写入。
  auto applied = readU64(path);
  XLOGF(INFO,
        "BDI min dirty: {} (bdi {}) min_bytes requested {} applied {}",
        mountpoint,
        *device,
        target,
        applied ? std::to_string(*applied) : std::string("unknown"));
}

}  // namespace hf3fs::fuse
