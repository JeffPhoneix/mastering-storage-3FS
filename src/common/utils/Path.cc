#include "Path.h"

#include "common/utils/RobinHood.h"

// 路径散列只取文本，不查询文件是否存在或链接指向何处。
size_t std::hash<hf3fs::Path>::operator()(const hf3fs::Path &path) const {
  // 在当前平台借用路径内部的窄字符串，视图只用于本次调用。
  std::string_view sv = path.string();
  // 直接散列原始字节，路径中的冗余分隔符和点分量也参与计算。
  return robin_hood::hash_bytes(sv.data(), sv.size());
}
