#include "kv/KVStore.h"

#include "common/utils/StringUtils.h"
#include "kv/LevelDBStore.h"
#include "kv/MemDBStore.h"
#include "kv/RocksDBStore.h"

namespace hf3fs::kv {

// 工厂只交出可用实例，打开失败和类型非法都以空指针通知调用方。
std::unique_ptr<KVStore> KVStore::create(const Config &config, const Options &options) {
  // 分派依据是本次传入的选项，配置中的类型不会自动覆盖它。
  switch (options.type) {
    // LevelDB 分支由专用工厂准备缓存和可选日志适配器。
    case Type::LevelDB:
      // 将目录与建库许可一并传入，沿用打开失败时的空结果。
      return LevelDBStore::create(config, options);

    // RocksDB 分支需要在打开前组装块表和恢复选项。
    case Type::RocksDB:
      // 直接转交专用工厂的结果，失败后不切换存储格式。
      return RocksDBStore::create(config, options);

    // 内存后端每次创建都从空表开始。
    case Type::MemDB:
      // 这里只借用配置，不访问选项中的磁盘路径。
      return std::make_unique<MemDBStore>(config);

    // 未识别的枚举值没有对应的打开流程。
    default:
      XLOGF(ERR, "invalid KVStore type: {}", toStringView(options.type));
  }
  // 让调用方在执行读写前识别分派失败。
  return nullptr;
}

}  // namespace hf3fs::kv
