#include "Path.h"

#include "common/utils/RobinHood.h"

// 路径散列只取文本，不查询文件是否存在或链接指向何处。
size_t std::hash<hf3fs::Path>::operator()(const hf3fs::Path &path) const {
  // 在当前平台借用路径内部的窄字符串，视图只用于本次调用。
  std::string_view sv = path.string();
  // 按实际字节数混合路径内容，末尾终止符不参与散列。
  return robin_hood::hash_bytes(sv.data(), sv.size());
}
