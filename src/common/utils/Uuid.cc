#include "common/utils/Uuid.h"

#include <boost/uuid/random_generator.hpp>

#include "common/utils/RobinHood.h"

// RDMAPullReceiver 的在途表用此散列定位桶，是否为同一笔传输还要比较完整 UUID。
size_t std::hash<hf3fs::Uuid>::operator()(const hf3fs::Uuid &uuid) const {
  // 固定读取全部十六字节，内含零字节不会截短散列输入。
  return robin_hood::hash_bytes(uuid.data, uuid.static_size());
}

namespace hf3fs {
// 同一线程上的协程共用这个生成器，协程换线程后再取号会使用新线程的实例。
thread_local boost::uuids::random_generator Uuid::uuidGenerator;
}
