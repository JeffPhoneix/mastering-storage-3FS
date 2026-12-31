#include <algorithm>

#include "common/app/TwoPhaseApplication.h"
#include "common/logging/FatalEventHandler.h"
#include "folly/ScopeGuard.h"
#include "folly/logging/LogCategory.h"
#include "folly/logging/LogLevel.h"
#include "folly/logging/LogMessage.h"
#include "memory/common/OverrideCppNewDelete.h"
#include "storage/event/Event.h"
#include "storage/service/StorageServer.h"

// 在两阶段应用接管进程前安装存储专用的致命日志回调。
int main(int argc, char *argv[]) {
  using namespace hf3fs;
  // 致命日志处理器在当前线程未抑制上报且未重入回调时，才尝试生成通用存储事件。
  logging::setFatalEventCallback([](const folly::LogMessage &message) {
    // 事件正文最多保留六十四 KiB，按字节截取可能停在多字节字符中间。
    constexpr size_t kMaxFatalMessageBytes = 64 * 1024;
    // 使用不向外抛异常的上报入口，避免事件构造失败打断致命日志处理。
    storage::ImportantEvent::reportNoexcept(
        storage::ImportantEvent::Type::Fatal,
        "fatal_log",
        // 在回调期间借用日志消息，写入事件时再复制需要保留的内容。
        [&](storage::ImportantEvent &event) {
          // reportNoexcept 同步调用此函数，原日志在复制正文前一直有效。
          const auto &fullMessage = message.getMessage();
          // 原长度用于区分恰好达到上限与实际发生截断。
          auto messageSize = fullMessage.size();
          // 用视图选取有限前缀，避免先复制整条长日志。
          auto keptMessage = std::string_view(fullMessage).substr(0, std::min(messageSize, kMaxFatalMessageBytes));
          // 把严重级别与源码位置、线程号一起写入事件以便定位触发点。
          event.addField("level", folly::logLevelToString(message.getLevel()))
              // 日志类别指针可为空，此时保留空类别字段。
              .addField("category", message.getCategory() != nullptr ? message.getCategory()->getName() : std::string{})
              .addField("file", message.getFileName().str())
              .addField("line", message.getLineNumber())
              .addField("function", message.getFunctionName().str())
              .addField("thread_id", static_cast<int64_t>(message.getThreadID()))
              // 将正文前缀复制成独立字符串，事件无需继续借用原日志。
              .addField("message", std::string(keptMessage))
              // 同时保留完整长度，便于判断省略了多少字节。
              .addField("message_length", static_cast<int64_t>(messageSize))
              // 只有原文比保留内容更长时才标记截断。
              .addField("message_truncated", messageSize > keptMessage.size());
        });
  });
  // run 返回后清空全局回调，已经取得共享引用的日志处理器仍可完成调用。
  SCOPE_EXIT { logging::clearFatalEventCallback(); };
  // 由启动器获取节点信息和配置，再启动存储服务并把运行结果作为进程退出码。
  return TwoPhaseApplication<storage::StorageServer>().run(argc, argv);
}
