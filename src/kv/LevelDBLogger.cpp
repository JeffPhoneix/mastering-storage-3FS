#include "LevelDBLogger.h"

#include <folly/logging/xlog.h>

namespace hf3fs::kv {

// 适配器不持有输出文件，回调结束后没有实例级缓冲需要回收。
LevelDBLogger::~LevelDBLogger() = default;

// 先用线程局部数组试写，正文达到 1024 字节时改用动态缓冲区重新格式化。
void LevelDBLogger::Logv(const char *format, std::va_list ap) {
  // 固定容量包括末尾的零字节，最多直接容纳 1023 字节正文。
  static constexpr int fixedBufferSize = 1024;
  // 每个线程复用自己的数组，避免并发日志覆盖同一块内存。
  thread_local char fixedBuffer[fixedBufferSize];

  // ap can only be used once, we have to prepare a copy of ap for both paths
  std::va_list apCopy;
  // 保留原参数列表供长消息重新格式化。
  va_copy(apCopy, ap);
  // 格式化成功时返回完整正文所需的字节数，不计终止符。
  auto count = std::vsnprintf(fixedBuffer, fixedBufferSize, format, apCopy);
  // 试写后立即结束副本，所有后续分支都无需再清理它。
  va_end(apCopy);

  // 负值表示格式化失败，此时不能把返回值当作缓冲区长度。
  if (count < 0) {
    XLOGF(WARN, "[LevelDB] Print log from LevelDB failed. ret of vsnprintf is {}", count);
  // 只有正文长度严格小于容量时数组才含完整消息。
  } else if (count < fixedBufferSize) {
    // fit into fixedBuffer, note that the terminating '\0' will occupy one byte but not counted in the return value.
    // 先排除空消息再检查最后一个字节，避免向前越界。
    if (count >= 1 && fixedBuffer[count - 1] == '\n') {
      // 仅缩短输出视图，去掉引擎附带的一处换行。
      --count;
    }
    // 使用明确长度输出，线程缓冲区下次回调可继续复用。
    XLOGF(INFO, "[LevelDB] {}", std::string_view{fixedBuffer, static_cast<size_t>(count)});
  } else {
    // not fit into fixedBuffer, allocate a dynamic buffer large enough for the content and the terminating '\0'
    // 首次试写被截断，按完整长度额外留一个终止符位置。
    auto dynamicBuffer = std::make_unique<char[]>(count + 1);
    // 用原参数列表重写，后续裁剪和输出仍按首次测得的长度，未检查第二次返回值。
    std::vsnprintf(dynamicBuffer.get(), count + 1, format, ap);
    // 长消息沿用短消息的末尾换行规则。
    if (count >= 1 && dynamicBuffer.get()[count - 1] == '\n') {
      // 保留正文内部的换行，只略过最后一个换行字节。
      --count;
    }
    // 日志接口借用的视图只在局部缓冲区释放前有效。
    XLOGF(INFO, "[LevelDB] {}", std::string_view{dynamicBuffer.get(), static_cast<size_t>(count)});
  }
}
}  // namespace hf3fs::kv
