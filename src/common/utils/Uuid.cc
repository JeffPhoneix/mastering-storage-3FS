#include "common/utils/Uuid.h"

#include <boost/uuid/random_generator.hpp>

#include "common/utils/RobinHood.h"

// 标准容器查找与插入都用标识本身的字节计算散列。
size_t std::hash<hf3fs::Uuid>::operator()(const hf3fs::Uuid &uuid) const {
  // 固定读取全部十六字节，内含零字节不会截短散列输入。
  return robin_hood::hash_bytes(uuid.data, uuid.static_size());
}

namespace hf3fs {
// 在此定义线程局部实例，Uuid::random 调用当前线程的生成器。
thread_local boost::uuids::random_generator Uuid::uuidGenerator;
}
