#pragma once

#include <cstdint>
#include <ctime>
#include <fcntl.h>

#include "common/utils/UtcTime.h"
#include "fbs/meta/Schema.h"

namespace hf3fs::fuse {

// Floor, so that a time before 1970 keeps tv_nsec in [0, 1s).
// 填充 Linux 文件属性时，把元数据中的 UTC 时间拆成整秒与秒内纳秒。
inline void setTime(timespec &t, const UtcTime &ut) {
  // 先取得带符号的总微秒数，保留纪元之前的时间。
  auto us = ut.toMicroseconds();
  // 按每秒一百万微秒求余，负时间的非零余数仍为负。
  auto rem = us % 1'000'000;
  // 除法向零截断，余数为负时秒数再减一才是所在整秒的起点。
  t.tv_sec = us / 1'000'000 - (rem < 0);
  // 负余数借回一秒再换成纳秒，使秒内偏移保持非负且小于十亿。
  t.tv_nsec = (rem < 0 ? rem + 1'000'000 : rem) * 1000;
}

// An explicit utimens time: floored to 1us and saturated to the range meta accepts, computed without
// going through int64 nanoseconds. A time that lands on the UTIME_NOW sentinel takes the next lower one.
// 把显式指定的访问或修改时间转为元数据时间，要求使用当前时间的标志由调用方另行处理。
inline UtcTime explicitTime(const timespec &t) {
  // 用正负二的六十二次方微秒作为两端的饱和值。
  constexpr int64_t kMaxUs = int64_t(1) << 62;
  // 先算整秒界限，避免对极端秒数直接乘一百万造成溢出。
  constexpr int64_t kMaxSec = kMaxUs / 1'000'000;
  // 秒数达到正界限即取上限，达到负界限则取下限，界内才合并截到微秒的秒内部分。
  auto us = t.tv_sec >= kMaxSec    ? kMaxUs
            : t.tv_sec <= -kMaxSec ? -kMaxUs
                                   : int64_t(t.tv_sec) * 1'000'000 + t.tv_nsec / 1000;
  // 元数据服务把负一微秒解释成当前时间，显式时间落在该值会改变请求含义。
  if (UtcTime::fromMicroseconds(us) == SETATTR_TIME_NOW) {
    // 例如纪元前 1 纳秒向下取整后恰为 -1 微秒，改传 -2 微秒以免被当作当前时间。
    --us;
  }
  // 用已避开哨兵的微秒值构造 setattr 请求中的时间。
  return UtcTime::fromMicroseconds(us);
}

// The kernel installs a CREATE reply without checking attr_version, possibly after a commit that the
// reply predates invalidated the cache. Only an inode this request created is unreachable until the
// install, so only such a reply may be cached: O_EXCL, or O_TRUNC with write access that meta did not
// have to truncate. Meta reports needTruncate only for write opens, so O_TRUNC|O_RDONLY proves nothing.
// CREATE 的旧属性可能在缓存失效后才装入内核，handleCreate 无法确认新建时将 attr_timeout 置零，保留 entry_timeout。
inline bool createdByRequest(int flags, bool needTruncate) {
  // 除独占创建成功外，只有可写打开请求了 O_TRUNC 且无需再截断才算新建，只读时不能据此推断。
  return (flags & O_EXCL) || ((flags & O_TRUNC) && (flags & O_ACCMODE) != O_RDONLY && !needTruncate);
}

}  // namespace hf3fs::fuse
