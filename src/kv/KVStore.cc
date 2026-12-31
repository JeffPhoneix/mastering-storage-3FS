#include "kv/KVStore.h"

#include "common/utils/StringUtils.h"
#include "kv/LevelDBStore.h"
#include "kv/MemDBStore.h"
#include "kv/RocksDBStore.h"

namespace hf3fs::kv {

// 工厂只交出可用实例，打开失败和类型非法都以空指针通知调用方。
std::unique_ptr<KVStore> KVStore::create(const Config &config, const Options &options) {
  // 直接传入默认 Options 会选 RocksDB，即使 Config 中的默认类型是 LevelDB。
  switch (options.type) {
    // LevelDB 分支由专用工厂准备缓存和可选日志适配器。
    case Type::LevelDB:
      // 将目录与建库许可一并传入，沿用打开失败时的空结果。
      return LevelDBStore::create(config, options);

    // RocksDB 分支需要在打开前组装块表和恢复选项。
    case Type::RocksDB:
      // 直接转交专用工厂的结果，失败后不切换存储格式。
      return RocksDBStore::create(config, options);

    // 即使路径相同，每次创建的内存库也各自持有一张空表。
    case Type::MemDB:
      return std::make_unique<MemDBStore>(config);

    // 未识别的枚举值没有对应的打开流程。
    default:
      XLOGF(ERR, "invalid KVStore type: {}", toStringView(options.type));
  }
  return nullptr;
}

}  // namespace hf3fs::kv
