#include "FileUtils.h"

#include <fstream>
#include <sstream>

namespace hf3fs {
// 供配置加载和 FUSE 令牌读取共用，保留换行和首尾空白。
Result<std::string> loadFile(const Path &path) {
  try {
    // 这里不检查打开状态，KvCacheLib 首次加载配置时会先单独检查文件是否存在。
    std::ifstream file(path);
    // 用内存流收集内容，返回值无需依赖文件流的生命周期。
    std::stringstream buffer;
    // 直接复制流缓冲区，不按空白拆词，也未检查是否读到中途失败。
    buffer << file.rdbuf();
    // 交回已收集的字节，FUSE 在读取令牌后自行去除两端空白。
    return buffer.str();
  // 只有实际抛出的标准异常才进入错误转换。
  } catch (const std::exception &e) {
    // 把文件路径和异常原因带回上层的读取错误分支。
    return makeError(StatusCode::kIOError, fmt::format("Error when read {}: {}", path, e.what()));
  }
}

// 将调用方提供的配置等文本直接写到目标文件。
Result<Void> storeToFile(const Path &path, const std::string &content) {
  try {
    // 默认输出模式会在成功打开已有文件时截断旧内容。
    std::ofstream file(path);
    // 按字符串长度写入，不额外补换行，也不检查流状态位。
    file << content;
    // persistConfig 据此记录成功日志，但文件流析构时的刷新和关闭结果都未检查。
    return Void{};
  // 打开或写入仅设置失败位时不会进入此分支。
  } catch (const std::exception &e) {
    // 将捕获的异常连同目标路径转换成写入错误，已截断的内容不会恢复。
    return makeError(StatusCode::kIOError, fmt::format("Error when write to {}: {}", path, e.what()));
  }
}

}  // namespace hf3fs
