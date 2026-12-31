#pragma once

#include "leveldb/env.h"

namespace hf3fs::kv {
// 供 LevelDB 通过 info_log 回调项目日志系统，实例由 LevelDBStore 持有。
class LevelDBLogger final : public leveldb::Logger {
 public:
  // 适配器无需打开日志文件，格式化缓冲区在回调中取得。
  LevelDBLogger() = default;
  // 允许经由引擎日志基类的虚析构入口释放适配器。
  ~LevelDBLogger() final;

  // 正常消息按 INFO 输出，若末尾有换行则去掉一个，首次格式化失败只记录 WARN。
  void Logv(const char *format, std::va_list ap) final;
};
}  // namespace hf3fs::kv
