#pragma once

#include <folly/Synchronized.h>
#include <map>
#include <mutex>

#include "chunk_engine/src/cxx.rs.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/CoLockManager.h"
#include "common/utils/ConfigBase.h"
#include "common/utils/RobinHood.h"
#include "common/utils/SysResource.h"
#include "fbs/mgmtd/HeartbeatInfo.h"
#include "fbs/storage/Common.h"
#include "storage/service/TargetMap.h"
#include "storage/store/ChunkEngine.h"
#include "storage/store/StorageTarget.h"

namespace hf3fs::test {
struct StorageTargetsHelper;
}

namespace hf3fs::storage {

// 管理各根目录的块引擎，并把创建或重载的目标登记到服务共用的目标表。
class StorageTargets {
 public:
  // 节点级配置决定磁盘顺序、引擎布局以及跨引擎分摊的缓存预算。
  class Config : public ConfigBase<Config> {
    // 配置顺序定义从零开始的盘号，初始化需要至少一个可访问的根目录。
    CONFIG_ITEM(target_paths, std::vector<Path>{}, [](auto &vec) { return !vec.empty(); });
    // 批量创建时每个根目录连续分配的目标数，零值会使该操作失败。
    CONFIG_ITEM(target_num_per_path, 0u);
    // optional standalone root path for chunk engine meta RocksDB. empty (default) keeps
    // the legacy layout `{target_path}/engine/meta`. if set, the meta RocksDB of the engine
    // on disk at `{target_path}` is placed at
    // `{meta_rocksdb_path}/{target_path with '/' replaced by '_'}`.
    // 指定独立库根目录时，数据路径中的斜杠都换成下划线，配置时须避免转换后重名。
    CONFIG_ITEM(meta_rocksdb_path, Path{});
    // 启用预写日志直接写入时，引擎还会为暂存的非内联、非删除写入记录脏块。
    CONFIG_ITEM(use_direct_io_for_wal, false);
    // 将直接读选项传给元数据库，与目标读取块数据的缓冲开关分开。
    CONFIG_ITEM(use_direct_reads, false);
    // 正数按路径均分为各库的块缓存字节数，零值不显式指定缓存大小。
    CONFIG_ITEM(block_cache_size, 0_B);
    // 默认值虽用容量字面量，Rust 引擎把均分后的数值直接用作元数据缓存条目上限。
    CONFIG_HOT_UPDATED_ITEM(meta_cache_max_size, 400_MB);  // total meta-cache budget, split across target engines.
    // 空间快照在此时长内可复用，强制查询会跳过缓存命中。
    CONFIG_HOT_UPDATED_ITEM(space_info_cache_timeout, 5_s);
    // 在线创建把当时的无 UUID 策略写进目标配置，重载沿用文件中的值。
    CONFIG_HOT_UPDATED_ITEM(allow_disk_without_uuid, false);
    // 这两个旧选项已废弃，初始化直接按根目录确定引擎路径。
    CONFIG_DEPRECATED(collect_all_fds, create_engine_path);
    // 各目标共用读写参数，初始化引擎也从中取得数据库配置。
    CONFIG_OBJ(storage_target, StorageTarget::Config);
  };

  // 批量建盘另行指定目标清单和遇到已有配置时的策略。
  class CreateConfig : public ConfigBase<CreateConfig> {
    // 编号顺序决定落在哪个根目录，总数必须填满所有盘的名额。
    CONFIG_ITEM(target_ids, std::vector<flat::TargetId::UnderlyingType>{});
    // 只控制这批新目标在设备标识查询失败时能否继续创建。
    CONFIG_ITEM(allow_disk_without_uuid, false);
    // 开启后直接加载已存在的配置，保留其原有物理前缀。
    CONFIG_ITEM(allow_existing_targets, false);
    // 旧版文件布局参数不再决定新目标的存储格式。
    CONFIG_DEPRECATED(physical_file_count, chunk_size_list, only_chunk_engine);
  };

  // 借用组件持有的配置与目标表，后续配置回调和目标发布都依赖它们。
  StorageTargets(const Config &config, AtomicallyTargetMap &targetMap)
      : config_(config),
        targetMap_(targetMap) {}

  // 各盘分别调度打开和脏块检查任务，按配置顺序接收结果，全部成功后才安装热更新回调。
  Result<Void> init(CPUExecutorGroup &executor);

  // create a batch of storage targets.
  // 初始化磁盘后按清单逐个创建，出错时此前成功的目标仍保留。
  Result<Void> create(const CreateConfig &createConfig);

  // create new storage target.
  // 在线请求需要有效盘号和非零链号，同链创建串行执行，成功应答不代表目标已经能服务。
  Result<Void> create(const CreateTargetReq &req);

  // open a batch of storage targets.
  // 启动时先准备引擎，再并发加载各根目录下一层带配置文件的目录。
  Result<Void> load(CPUExecutorGroup &executor);

  // load a target.
  // 启动扫描、复用已有目录和离线重载都按父目录定位引擎，校验身份和前缀后登记目标。
  Result<Void> loadTarget(const Path &targetPath);

  // get space info.
  // 按配置顺序返回各盘空间和目标清单，创建或删除后若需跳过旧快照须指定 force。
  Result<std::vector<SpaceInfo>> spaceInfos(bool force);

  // get target paths.
  // 巡检按此顺序遍历磁盘，返回的引用依赖管理对象存活。
  auto &targetPaths() const { return targetPaths_; }

  // get disk info (manufacturer, firmware, etc.) of each target path.
  // 按盘号查询启动时采集的型号和固件信息。
  auto &diskInfos() const { return diskInfos_; }

  // 介质类型与路径使用同一组下标，供空间信息和磁盘分组使用。
  auto &diskMediaTypes() const { return diskMediaTypes_; }

  // chunk engines.
  // 暴露引擎容器的只读引用，所有权仍由本对象持有。
  auto &engines() const { return engines_; }

  // remove target.
  // 调用方先检查不可自动恢复的离线标志和旧实例的弱引用，物理清理成功后再移除表项。
  Result<Void> removeTarget(const Target &target);

 private:
  // 按盘号把共享引擎和盘型号绑定到一个尚未读取配置的目标。
  std::shared_ptr<StorageTarget> makeTarget(uint32_t diskIndex);
  // 可复用已有配置，否则为新目标占用前缀并写配置后登记。
  Result<Void> createTarget(uint32_t diskIndex, PhysicalConfig &config, bool allowExisting);
  // 在本管理器的所有根目录间分配非零前缀，候选值已归其他路径时改用随机编号。
  void initTargetEngineId(PhysicalConfig &config);

  friend struct test::StorageTargetsHelper;
  // 记录管理对象的构造和析构，便于对照组件生命周期。
  ConstructLog<"storage::StorageTargets"> constructLog_;
  // 持有外部配置引用以读取缓存时限和热更新后的引擎参数。
  const Config &config_;
  // 与请求路径共用目标表，空间查询取快照，创建和加载通过它发布。
  AtomicallyTargetMap &targetMap_;

  // 初始化时复制路径列表，后续盘号均以这份顺序为准。
  std::vector<Path> targetPaths_;
  // 每条路径保留一项设备资料，即使系统扫描未匹配到对应设备。
  std::vector<SysResource::DiskInfo> diskInfos_;  // one per target path.
  // 与设备资料并排存放按文件系统设备号探测的介质类型。
  std::vector<SysResource::DiskMediaType> diskMediaTypes_;
  // 重载用目标父路径反查盘号，避免从目标编号推断其物理位置。
  std::map<Path, uint32_t> pathToDiskIndex_;
  // 每个根目录拥有一个 Rust 引擎，目标只借用对应实例。
  std::vector<rust::Box<chunk_engine::Engine>> engines_;
  // Destroy/unregister callbacks (waiting for in-flight collection) before destroying their engines.
  // 采集回调引用同下标引擎，按成员逆序析构先注销采集再释放引擎。
  std::vector<std::unique_ptr<ChunkEngine::RocksDBRecorders>> engineRecorders_;

  // 在线创建用链号作键，空间查询用固定字符串作键，两类操作各自排队。
  CoLockManager<> targetLocks_;
  // 记录最近一轮全盘查询成功结束的相对时间，由空间查询锁保护。
  RelativeTime spaceInfoUpdatedTime_;
  // 仅整轮成功才替换的空间快照，与更新时间在同一临界区读写。
  std::vector<SpaceInfo> cachedSpaceInfos_;

  // 在本管理对象的所有盘之间共享前缀到目录的映射，互斥锁保护占用和释放。
  folly::Synchronized<robin_hood::unordered_map<PrefixId, Path>, std::mutex> prefixIds_{};
  // 持有捕获当前对象的配置回调，析构时先于采集器和引擎注销。
  std::unique_ptr<ConfigCallbackGuard> onConfigUpdated_;
};

}  // namespace hf3fs::storage
