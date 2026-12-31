#include "storage/store/StorageTarget.h"

#include <atomic>
#include <boost/filesystem/operations.hpp>
#include <fstream>
#include <sys/stat.h>

#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/BoostFileSystemWrappers.h"
#include "common/utils/Result.h"
#include "common/utils/SysResource.h"
#include "storage/aio/BatchReadJob.h"
#include "storage/event/Event.h"
#include "storage/store/ChunkEngine.h"

namespace hf3fs::storage {
namespace {

// 统计更新返回的校验不一致次数，故障注入只抑制下方事件上报。
monitor::CountRecorder storageUpdateChecksumMismatch{"storage.chunk_update.checksum_mismatch"};
// 统计带同步标记且本地更新成功的任务。
monitor::CountRecorder storageUpdateReplace{"storage.chunk_update.replace"};
// 单列更新版本已经提交的返回次数，供排查重复更新。
monitor::CountRecorder storageUpdateCommitted{"storage.chunk_update.committed"};
// 记录引擎报告缺失更新的次数，与普通读不到块分开。
monitor::CountRecorder storageUpdateMissing{"storage.chunk_update.missing"};
// 普通写类型在本地更新成功后计数。
monitor::CountRecorder storageWriteTimes{"storage.chunk_write.times"};
// 按删除类型统计本地更新成功次数。
monitor::CountRecorder storageRemoveTimes{"storage.chunk_remove.times"};
// 此计数器虽以截断命名，下方实际只在扩展分支递增。
monitor::CountRecorder storageTruncateTimes{"storage.chunk_truncate.times"};

// 按盘累计送来准备的任务数，包括后续无需读盘的任务。
monitor::CountRecorder aioReadCountPerDisk{"storage.aio_read.count_per_disk"};
// 按盘累计准备后各任务的对齐字节数。
monitor::CountRecorder aioReadBytesPerDisk{"storage.aio_read.bytes_per_disk"};
// 读段完成并满足所需长度后才按盘累计返回字节。
monitor::CountRecorder aioReadSuccBytesPerDisk{"storage.aio_read.succ_bytes_per_disk"};
// 按盘记录从任务开始到成功读段完成的耗时。
monitor::LatencyRecorder aioReadSuccLatencyPerDisk{"storage.aio_read.succ_latency_per_disk"};
// 按目标拆分成功读段的字节数，便于区分同盘负载。
monitor::CountRecorder aioReadSuccBytesPerTarget{"storage.aio_read.succ_bytes_per_target"};
// 记录范围查询转为单键查询后的耗时和成败。
monitor::OperationRecorder pointQueryRecorder{"storage.point_query"};
// 并发构造目标时原子分配代次，使可靠更新能识别目标重载。
std::atomic<uint32_t> gGenerationId{};

// 将元数据访问异常关联到具体目标，上报过程不改变调用方持有的错误。
void reportMetadataFailure(const StorageTarget &target, std::string_view operation, const Status &error) noexcept {
  // 参数无效和键不存在都可由请求本身引起，跳过数据库故障事件。
  if (error.code() == StatusCode::kInvalidArg || error.code() == StorageCode::kChunkMetadataNotFound) {
    return;
  }
  // 在事件回调中附上逻辑链和物理盘位置，按操作名区分失败阶段。
  ImportantEvent::reportNoexcept(ImportantEvent::Type::RocksDBFailure, "storage_target", [&](ImportantEvent &event) {
    event.addField("operation", std::string(operation))
        .addField("target_id", fmt::format("{}", target.targetId()))
        .addField("chain_id", target.chainId().toUnderType())
        .addField("disk_index", target.diskIndex())
        .addField("target_path", target.path().string())
        .addField("status_code", static_cast<int64_t>(error.code()))
        .addField("error", fmt::format("{}", error))
        .addMetricTag(monitor::TagKey::kTag, operation);
  });
}

// 从目标目录所在文件系统的设备号反查 UUID，供创建记录和重载核对。
Result<std::string> getDeviceUUID(const Path &path) {
  struct stat st;
  // 读取目录所属设备号，不能从目录名推断实际挂载设备。
  int ret = ::stat(path.c_str(), &st);
  // 目录属性不可读时无法继续定位文件系统。
  if (ret != 0) {
    // 在格式化和事件回调之前保存系统调用的错误号。
    const auto errorNumber = errno;
    auto msg = fmt::format("stat {} failed: {}", path.string(), errorNumber);
    // 上报出错路径和原始错误号，供区分目录访问失败与设备表缺项。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskReadFailure,
                                   "storage_target_config",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "stat_device")
                                         .addField("target_path", path.string())
                                         .addField("errno", errorNumber)
                                         .addField("status_code", int64_t(StorageCode::kStorageStatFailed))
                                         .addField("error", msg)
                                         .addMetricTag(monitor::TagKey::kTag, "stat_device");
                                   });
    XLOG(ERR, msg);
    // 将属性查询失败交给调用方按无 UUID 策略决定是否放行。
    return makeError(StorageCode::kStorageStatFailed, std::move(msg));
  }

  // 获取以文件系统设备号为键的 UUID 表。
  auto getDeviceUUIDResult = SysResource::fileSystemUUID();
  // 设备表本身无法读取时保留其错误，不再尝试查键。
  RETURN_AND_LOG_ON_ERROR(getDeviceUUIDResult);
  // 即使目录存在，设备表里也可能没有对应的 UUID。
  if (!getDeviceUUIDResult->count(st.st_dev)) {
    auto msg = fmt::format("Not found UUID for path {} device {}", path.string(), st.st_dev);
    XLOG(ERR, msg);
    // 把缺失映射归为设备标识不匹配，交由创建或加载策略处理。
    return makeError(StorageCode::kStorageUUIDMismatch, std::move(msg));
  }
  // 返回当前挂载设备的标识副本，局部设备表随后即可释放。
  return getDeviceUUIDResult->at(st.st_dev);
}

// 先写临时文件再同目录改名，启动扫描只识别正式文件，不会接管失败后留下的临时文件。
Result<Void> saveTargetConfig(const PhysicalConfig &newTargetConfig, uint32_t diskIndex) {
  // 同一路径共用临时文件名，两个设置接口在同一实例内互斥，创建路径不持这把锁。
  Path tempPath = newTargetConfig.path / fmt::format("{}.tmp", kPhysicalConfigFileName);
  // 清除先前操作遗留的错误号，以便定位打开文件阶段的失败。
  errno = 0;
  // 以覆盖方式打开临时文件，此时正式配置不受影响。
  std::ofstream targetConfigFile(tempPath, std::ios::out);
  // 打开失败时停止，不尝试写入或替换正式文件。
  if (!targetConfigFile) {
    // 保存打开临时文件时的系统错误，避免后续日志改写它。
    const auto errorNumber = errno;
    auto msg = fmt::format("Open target config file {} failed", tempPath.string());
    // 将候选配置的目标信息和临时路径记入打开失败事件。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskWriteFailure,
                                   "storage_target_config",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "open_target_config")
                                         .addField("target_id", fmt::format("{}", newTargetConfig.target_id))
                                         .addField("chain_id", static_cast<int64_t>(newTargetConfig.chain_id))
                                         .addField("disk_index", diskIndex)
                                         .addField("target_path", newTargetConfig.path.string())
                                         .addField("config_path", tempPath.string())
                                         .addField("errno", errorNumber)
                                         .addField("status_code", int64_t(StorageCode::kStorageInitFailed))
                                         .addField("error", msg)
                                         .addMetricTag(monitor::TagKey::kTag, "open_target_config");
                                   });
    XLOG(ERR, msg);
    // 向创建者或配置修改者返回初始化失败。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }

  // 单独跟踪输出和关闭阶段的系统错误。
  errno = 0;
  // 写出整份候选配置，保留本次未修改的其他物理字段。
  targetConfigFile << serde::toTomlString(newTargetConfig);
  // 显式关闭以便在改名前检查缓冲输出和关闭的结果。
  targetConfigFile.close();
  // 流状态异常时临时文件可能不完整，不能发布为正式配置。
  if (!targetConfigFile) {
    // 记录写入或关闭失败留下的错误号。
    const auto errorNumber = errno;
    auto msg = fmt::format("Write target config file {} failed", tempPath.string());
    // 以写入阶段标记事件，便于和临时文件打开失败区分。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskWriteFailure,
                                   "storage_target_config",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "write_target_config")
                                         .addField("target_id", fmt::format("{}", newTargetConfig.target_id))
                                         .addField("chain_id", static_cast<int64_t>(newTargetConfig.chain_id))
                                         .addField("disk_index", diskIndex)
                                         .addField("target_path", newTargetConfig.path.string())
                                         .addField("config_path", tempPath.string())
                                         .addField("errno", errorNumber)
                                         .addField("status_code", int64_t(StorageCode::kStorageInitFailed))
                                         .addField("error", msg)
                                         .addMetricTag(monitor::TagKey::kTag, "write_target_config");
                                   });
    XLOG(ERR, msg);
    // 保留原正式文件并返回失败，这里没有清理临时文件。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }

  // 正式文件名与启动扫描使用的入口一致。
  Path targetPath = newTargetConfig.path / kPhysicalConfigFileName;
  boost::system::error_code ec;
  // 通过同目录改名替换正式配置，这里没有额外执行文件或目录同步。
  boost::filesystem::rename(tempPath, targetPath, ec);
  // 改名失败时，即使临时文件已写完也不能视为更新成功。
  if (UNLIKELY(ec.failed())) {
    auto msg = fmt::format("Re-write target config file {} failed, error: {}", targetPath.string(), ec.message());
    // 同时记录源路径和目标路径，定位替换配置时的文件系统错误。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskWriteFailure,
                                   "storage_target_config",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "rename_target_config")
                                         .addField("target_id", fmt::format("{}", newTargetConfig.target_id))
                                         .addField("chain_id", static_cast<int64_t>(newTargetConfig.chain_id))
                                         .addField("disk_index", diskIndex)
                                         .addField("target_path", newTargetConfig.path.string())
                                         .addField("config_path", targetPath.string())
                                         .addField("source_path", tempPath.string())
                                         .addField("error_code", ec.value())
                                         .addField("status_code", int64_t(StorageCode::kStorageInitFailed))
                                         .addField("error", msg)
                                         .addMetricTag(monitor::TagKey::kTag, "rename_target_config");
                                   });
    XLOG(ERR, msg);
    // 通知上层停止发布候选配置，运行期设置接口会保留旧值。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }

  // 到这里正式路径已经指向新内容，调用方可以更新内存字段。
  return Void{};
}

}  // namespace

// 先建立目标与物理盘的联系，等取得配置后再填入目标级指标标签。
StorageTarget::StorageTarget(const Config &config,
                             uint32_t diskIndex,
                             chunk_engine::Engine &engine,
                             std::string_view diskModel)
    // 保留共享配置引用以便操作时读取当前选项。
    : config_(config),
      // 保存管理器分配的盘号，后续队列选择和指标都使用它。
      diskIndex_(diskIndex),
      // 即使重载同一目标编号，也为本次对象构造分配新代次。
      generationId_(++gGenerationId),
      // 多个目标可以引用同一盘引擎，实际数据按各自的前缀区分。
      engine_(engine),
      // 用盘号作为实例维度聚合本盘的读指标。
      diskTag_(monitor::instanceTagSet(std::to_string(diskIndex))),
      // 写指标再附加型号前十六个字节，限制标签长度。
      writeTag_(diskTag_.newTagSet(monitor::TagKey::kTag, diskModel.substr(0, 16))),
      // 尚未获得目标编号时，普通与同步标签都先使用零占位。
      targetTag_(monitor::instanceTagSet(std::to_string(0))),
      syncingTargetTag_(monitor::instanceTagSet(std::to_string(0))) {}

// 在创建或加载完成后统一建立两套目标标签。
void StorageTarget::initTargetTags() {
  // 使用配置中的目标编号区分共享引擎上的多个目标。
  targetTag_ = monitor::instanceTagSet(std::to_string(targetConfig_.target_id));
  // 为同步更新追加线程维度，保留同一目标的实例维度。
  syncingTargetTag_ = targetTag_.newTagSet(monitor::TagKey::kThread, "syncing");
}

// 创建目标目录并写入可供后续启动扫描的物理身份。
Result<Void> StorageTarget::create(const PhysicalConfig &config) {
  // 以正式配置是否存在判断目录中是否已有目标。
  const auto configPath = config.path / kPhysicalConfigFileName;
  // 使用带错误结果的存在性检查，区分文件不存在和检查失败。
  auto exists = boostFilesystemExists(configPath);
  // 无法确定是否存在时停止，避免把访问异常当成空目录。
  RETURN_AND_LOG_ON_ERROR(exists);
  // 已有配置必须走加载路径，直接创建拒绝覆盖。
  if (*exists) {
    // 返回初始化失败，尚未创建目录或修改配置副本。
    return makeError(StorageCode::kStorageInitFailed, fmt::format("Target config file {} already exists", configPath));
  }

  boost::system::error_code ec;
  // 复制管理器已经分配路径和前缀的配置，在本对象内补全设备信息。
  targetConfig_ = config;
  // 显式标记新目标使用块引擎，满足加载时的布局校验。
  targetConfig_.only_chunk_engine = true;
  // 先确保目录存在，后续才能查询其实际所在设备。
  boost::filesystem::create_directories(targetConfig_.path, ec);
  // 按错误码判断建目录失败，目录原本存在并不构成失败。
  if (UNLIKELY(ec.failed())) {
    auto msg = fmt::format("target create directory {} failed: {}", targetConfig_.path.string(), ec.message());
    // 在目录写故障事件中附上候选目标、盘号和文件系统错误码。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskWriteFailure,
                                   "storage_target_config",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "create_target_directory")
                                         .addField("target_id", fmt::format("{}", targetId()))
                                         .addField("chain_id", chainId().toUnderType())
                                         .addField("disk_index", diskIndex())
                                         .addField("target_path", targetConfig_.path.string())
                                         .addField("error_code", ec.value())
                                         .addField("status_code", int64_t(StorageCode::kChunkOpenFailed))
                                         .addField("error", msg)
                                         .addMetricTag(monitor::TagKey::kTag, "create_target_directory");
                                   });
    XLOG(ERR, msg);
    // 目录不可用时返回打开失败，不再尝试保存配置。
    return makeError(StorageCode::kChunkOpenFailed, std::move(msg));
  }

  // 从刚准备好的目录取设备标识，避免沿用请求中可能过时的值。
  auto getDeviceUUIDResult = getDeviceUUID(targetConfig_.path);
  // 查询成功时即使允许无标识磁盘也保存实际 UUID。
  if (getDeviceUUIDResult) {
    // 把当前挂载身份写入待保存的物理配置。
    targetConfig_.block_device_uuid = *getDeviceUUIDResult;
  // 仅显式允许无 UUID 时才把查询错误降级为空标识。
  } else if (targetConfig_.allow_disk_without_uuid) {
    // 空串也会参与下次加载时的相等校验。
    targetConfig_.block_device_uuid = "";
  } else {
    // 严格模式保留设备查询错误，已经建立的目录不会在这里回滚。
    RETURN_AND_LOG_ON_ERROR(getDeviceUUIDResult);
  }

  // 正式配置替换成功后管理器才可继续登记目标。
  RETURN_AND_LOG_ON_ERROR(saveTargetConfig(targetConfig_, diskIndex()));
  // 用新目标编号初始化普通和同步指标。
  initTargetTags();
  return Void{};
}

// 从磁盘恢复物理身份，所有校验通过后才替换对象内的配置。
Result<Void> StorageTarget::load(const Path &path) {
  // 只从传入目录读取配置，文件里的路径稍后单独核对。
  const auto targetConfigFilePath = path / kPhysicalConfigFileName;
  // 用临时对象承接反序列化，避免失败时安装不完整字段。
  PhysicalConfig config;
  // 解析目标配置，缺失字段先沿用物理配置的默认值。
  auto loadConfigResult = serde::fromTomlFile(config, targetConfigFilePath);
  // 文件读取或解析失败时先记录事件，再统一返回原错误。
  if (UNLIKELY(!loadConfigResult)) {
    // 此时文件中的身份尚不可信，用已知盘号和实际路径定位故障。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskReadFailure,
                                   "storage_target_config",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "load_target_config")
                                         .addField("disk_index", diskIndex())
                                         .addField("target_path", path.string())
                                         .addField("config_path", targetConfigFilePath.string())
                                         .addField("status_code", static_cast<int64_t>(loadConfigResult.error().code()))
                                         .addField("error", fmt::format("{}", loadConfigResult.error()))
                                         .addMetricTag(monitor::TagKey::kTag, "load_target_config");
                                   });
  }
  // 解析未成功时不能继续用默认字段判断目标布局。
  RETURN_AND_LOG_ON_ERROR(loadConfigResult);
  // 缺失标志也会落入此分支，旧文件布局须先迁移。
  if (!config.only_chunk_engine) {
    auto msg =
        fmt::format("Cannot load {}: only_chunk_engine must be true. Migrate the legacy target before upgrading.",
                    targetConfigFilePath);
    XLOG(ERR, msg);
    // 以初始化失败阻止旧布局进入块引擎读写路径。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }
  // 比较配置路径与扫描路径，避免直接接管从别处复制来的配置。
  if (path != config.path) {
    auto msg = fmt::format("Path config mismatch {} != real {}", config.path, path);
    XLOG(ERR, msg);
    // 路径不一致时停止加载，不自动改写文件中的位置。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }

  // 重新查询实际挂载设备，防止同一路径已指向其他盘。
  auto getDeviceUUIDResult = getDeviceUUID(path);
  // 设备查询失败时使用该目标创建时保存的策略。
  if (!getDeviceUUIDResult) {
    // 允许无 UUID 只改变查询失败的处理方式，后面的比较仍然执行。
    if (config.allow_disk_without_uuid) {
      // 用空串参与比较，只有配置也为空时才匹配。
      getDeviceUUIDResult = "";
    } else {
      // 未允许缺失时把原始查询失败返回给加载方。
      RETURN_AND_LOG_ON_ERROR(getDeviceUUIDResult);
    }
  }
  // 实际值和保存值必须完全相同，包括仅一方为空的情况。
  if (config.block_device_uuid != *getDeviceUUIDResult) {
    auto msg = fmt::format("UUID mismatch config {} != real {}", config.block_device_uuid, *getDeviceUUIDResult);
    XLOG(ERR, msg);
    // 设备身份变化时拒绝加载，防止目标绑定到错误的盘引擎。
    return makeError(StorageCode::kStorageUUIDMismatch, std::move(msg));
  }

  // Keep the original namespace if an older target later moves to another chain.
  // 旧配置仅有非零链号时先把它固定为引擎编号，重载后即使立即迁链也沿用原键空间。
  config.engine_id = config.prefix();
  // 校验完成后才接管配置，单纯加载不会重写磁盘文件。
  targetConfig_ = std::move(config);
  // 让重载对象的指标恢复到原目标编号下。
  initTargetTags();
  return Void{};
}

// 初次绑定和显式迁链共用此入口，修改链号时保留已有物理前缀。
Result<Void> StorageTarget::setChainId(ChainId chainId, bool force /* = false */) {
  // 从检查现有链号到发布新值都与容量阈值改写互斥。
  std::lock_guard lock(configMutex_);
  // 已绑定且未要求强制迁链时，即使传入不同链号也保持原值。
  if (targetConfig_.chain_id != 0 && !force) {
    // 成功返回不保证链号等于入参，普通路由更新还会复查实际链号。
    return Void{};
  }

  // 在锁内复制最新配置，避免写回时丢失已经更新的容量阈值。
  auto newTargetConfig = targetConfig_;
  // 只替换逻辑链号，沿用原引擎编号定位历史块。
  newTargetConfig.chain_id = chainId;
  // 正式文件替换失败就带错退出，作用域结束时自动释放锁。
  RETURN_AND_LOG_ON_ERROR(saveTargetConfig(newTargetConfig, diskIndex()));

  // 保存成功后再让本对象的链号查询返回新值。
  targetConfig_.chain_id = chainId;
  return Void{};
}

// 更新巡检用于判断是否拒绝新建块的目标容量比例。
Result<Void> StorageTarget::setMaxDiskSpaceUsageRatio(double ratio) {
  // 与迁链共享写锁，避免并发改写同一个临时文件和旧配置副本。
  std::lock_guard lock(configMutex_);

  // 从当前配置构造候选值，保留最近一次绑定的链号。
  auto newTargetConfig = targetConfig_;
  // 原样保存调用方给定的比例，此处不做范围裁剪。
  newTargetConfig.max_disk_space_usage_ratio = ratio;
  // 保存失败时直接返回，内存中的阈值仍为旧值。
  RETURN_AND_LOG_ON_ERROR(saveTargetConfig(newTargetConfig, diskIndex()));

  // 正式文件更新后再切换巡检读取的比例。
  targetConfig_.max_disk_space_usage_ratio = ratio;
  return Void{};
}

// 为同一目标的一批读任务准备元数据和长度，实际读盘由后续路径决定。
void StorageTarget::aioPrepareBatchRead(std::span<AioReadJob *> jobs,
                                        bool readUncommitted /* = false */,
                                        bool updateAccessTsPrimary /* = false */,
                                        bool updateAccessTsSecondary /* = false */) {
  // 转发读沿用已持有的块，需查表时才将主、次访问时间开关分别与单项标志取或。
  ChunkEngine::aioPrepareBatchRead(engine_,
                                   jobs,
                                   prefixId(),
                                   config_.use_buffer_io_for_read(),
                                   readUncommitted,
                                   updateAccessTsPrimary,
                                   updateAccessTsSecondary);

  // 准备失败也会进入统计，不能用这项总量推算实际读盘字节数。
  auto length = 0ul;
  for (auto job : jobs) {
    // 使用对齐后的读取长度，实际返回的字节由读段完成路径另计。
    length += job->alignedLength();
  }
  // NOTE: always call addSample(val, tag) instead of caching the TagRef returned by
  // getRecoderWithTag(): a cached ref becomes permanently detached from collection
  // once the periodic cleaner erases the inactive sub-recorder (idle for >5min).
  // 按盘记录本批任务数，一批包含多个任务时分别计入。
  aioReadCountPerDisk.addSample(jobs.size(), diskTag_);
  // 将整批对齐长度汇总到该盘的请求字节指标。
  aioReadBytesPerDisk.addSample(length, diskTag_);
}

// 执行一个本地更新任务，分类记录结果后再通知等待协程。
void StorageTarget::updateChunk(UpdateJob &job) {
  // 把目标前缀与任务中的块号交给共享引擎，返回长度或具体更新错误。
  auto result = ChunkEngine::update(engine_, job, prefixId(), config_);
  // 只有本地更新成功才累计成功次数，此时不代表复制链已经提交。
  if (LIKELY(result.hasValue())) {
    // 同步替换单独计数，还会继续按具体操作类型分类。
    if (job.options().isSyncing) {
      storageUpdateReplace.addSample(1);
    }
    // 成功写入按任务计一次，与请求字节数无关。
    if (job.updateIO().isWrite()) {
      storageWriteTimes.addSample(1);
    // 删除操作与普通写分开计数。
    } else if (job.updateIO().isRemove()) {
      storageRemoveTimes.addSample(1);
    // 这里匹配的是扩展类型，普通截断不会进入这个计数分支。
    } else if (job.updateIO().isExtend()) {
      storageTruncateTimes.addSample(1);
    }
  } else {
    // 先提取错误码供分类使用，保留完整错误用于最终通知。
    uint32_t code = result.error().code();
    // 只为列出的更新失败增加专项统计，其余错误照常传回。
    switch (code) {
      // 校验不一致先统一计数，再判断是否需要报告重要事件。
      case StorageCode::kChecksumMismatch:
        storageUpdateChecksumMismatch.addSample(1);
        // 故障注入请求仍返回校验错误，但不产生真实故障告警。
        if (!job.requestCtx().debugFlags.faultInjectionEnabled()) {
          // 从更新请求提取块号和范围，供事件定位出错数据。
          const auto &updateIO = job.updateIO();
          // 使用引擎在任务状态中记录的校验失败来源。
          const auto source = job.state().checksumMismatchSource;
          // 区分写时复制读旧数据出错和传入写数据出错。
          const bool storedDataRead = source == UpdateChecksumMismatchSource::StoredDataRead;
          // 只有已确认的旧数据读取错误归为读校验事件。
          const auto eventType =
              storedDataRead ? ImportantEvent::Type::ReadChecksumMismatch : ImportantEvent::Type::WriteChecksumMismatch;
          // 操作名同时用于事件字段和指标维度。
          const std::string_view operation = storedDataRead ? "copy_on_write_read" : "client_write";
          // 单独保留未知来源，避免把未标明来源的错误标成已确认的传入数据问题。
          const std::string_view sourceName = storedDataRead ? "stored_data_read"
                                              : source == UpdateChecksumMismatchSource::IncomingWrite ? "incoming_write"
                                                                                                      : "unknown";
          // 将请求位置与任务记录的预期、实际校验值一起写入事件。
          ImportantEvent::reportNoexcept(eventType, "chunk_engine_update", [&](ImportantEvent &event) {
            event.addField("operation", std::string(operation))
                .addField("checksum_source", std::string(sourceName))
                .addField("target_id", fmt::format("{}", targetId()))
                .addField("chain_id", updateIO.key.vChainId.chainId.toUnderType())
                .addField("disk_index", diskIndex())
                .addField("target_path", path().string())
                .addField("chunk_id", fmt::format("{}", updateIO.key.chunkId))
                .addField("offset", updateIO.offset)
                .addField("length", updateIO.length)
                .addField("expected_checksum", fmt::format("{}", job.state().checksumMismatchExpected))
                .addField("actual_checksum", fmt::format("{}", job.state().checksumMismatchActual))
                .addField("status_code", static_cast<int64_t>(result.error().code()))
                .addField("error", fmt::format("{}", result.error()))
                .addMetricTag(monitor::TagKey::kTag, operation);
          });
        }
        break;

      // 版本已经提交时只增加对应计数，是否复用结果交给上层判断。
      case StorageCode::kChunkCommittedUpdate:
        storageUpdateCommitted.addSample(1);
        break;

      // 单独记录缺失更新，让复制流程继续按原错误码处理。
      case StorageCode::kChunkMissingUpdate:
        storageUpdateMissing.addSample(1);
        break;

      // 未分类的错误保留原样，不额外产生专项计数。
      default:
        break;
    }
  }
  // 截断和扩展成功返回调整后的块长，其他成功操作返回请求长度，单位均为字节。
  // 只更新首项 lengthInfo 并发出通知，等待方恢复后可立即取走结果并释放任务。
  job.setResult(std::move(result));
}

// 转发因访问时间戳冲突或空间不足中止时，上层安排此任务删除本地已暂存的写入记录。
void StorageTarget::discardChunks(UpdateJob &job) {
  // 数组临时保存从各上下文移出的裸指针，随后由 Rust 接管。
  std::vector<chunk_engine::WritingChunk *> chunks;
  // 按提交链长度预留空间，读锁项没有写入块可移交。
  chunks.reserve(list_length(job.commitCtx()));
  // 遍历同一任务的整条提交链，逐项交出尚未转移的所有权。
  LIST_FOREACH(item, job.commitCtx()) {
    // 仅收集非空写入句柄，移出后原持有者不再负责释放。
    if (auto *chunk = item->chunk.releaseWritingChunk()) {
      // 保留指针直到一次性交给引擎消费。
      chunks.push_back(chunk);
    }
  }

  std::string error;
  // 没有待丢弃的写入块时跳过跨语言调用。
  if (!chunks.empty()) {
    // Rust 从裸指针恢复所有权，即使丢弃报错也不能再用原指针重试。
    engine_.discard_raw_chunks({chunks.data(), chunks.size()}, error);
  }
  // 空错误串涵盖成功丢弃和原本没有待处理块两种情况。
  if (error.empty()) {
    // 用零长度表示丢弃完成，并唤醒该任务的等待方。
    job.setResult(0);
  } else {
    // 丢弃失败时上层用此错误覆盖原转发错误，仍在表中的候选可能已标为中止。
    job.setResult(makeError(StorageCode::kChunkMetadataSetError, std::move(error)));
  }
}

// commit chunks.
// 更新线程从同一盘的提交队列合批，允许任务来自该盘的不同目标。
void StorageTarget::commitChunks(std::span<UpdateJob *> jobs) {
  // 持久化借用写入块，提交移交所有权，批量失败时引擎封装为每个任务填入错误。
  ChunkEngine::batchPersistAndCommit(engine_, jobs, config_.kv_store().sync_when_write());
  // 等批内结果全部就绪再遍历通知，成功和失败任务都要唤醒。
  for (auto job : jobs) {
    // 只触发任务信号，保留底层已构造的逐项结果，之后不再访问该任务。
    job->wakeUp();
  }
}

// 根据区间编码和配置选择单键查询或范围扫描，并统一缺失键的返回语义。
Result<std::vector<std::pair<ChunkId, ChunkMetadata>>> StorageTarget::queryChunks(const ChunkIdRange &chunkIdRange) {
  // 即使请求零条也先检查编码，旧编码区间允许用单字节 0x80 作排他上界。
  RETURN_ON_ERROR(validateChunkIdRangeEncoding(chunkIdRange));
  // 上限为零或半开区间为空时无需访问引擎。
  if (chunkIdRange.maxNumChunkIdsToProcess == 0 || chunkIdRange.begin >= chunkIdRange.end) {
    // 返回成功的空集合，调用方可与查询失败区分。
    return std::vector<std::pair<ChunkId, ChunkMetadata>>{};
  }

  // 每次读取当前点查策略，决定如何识别仅包含一个块的范围。
  auto pointQueryStrategy = config_.point_query_strategy();
  // 经典策略仅认旧编码的大端后继，现代策略用当前编码定义的单块结束边界。
  if ((pointQueryStrategy == PointQueryStrategy::CLASSIC && !chunkIdRange.begin.isOrdered() &&
       chunkIdRange.begin.incrementedAsBigEndian() == chunkIdRange.end) ||
      (pointQueryStrategy == PointQueryStrategy::MODERN &&
       chunkIdRange.begin.rangeEndForCurrentChunk() == chunkIdRange.end)) {
    // 仅对实际走点查的请求启动专项计时。
    auto reportGuard = pointQueryRecorder.record();
    // 直接读取左端点的元数据，避开范围迭代。
    auto result = queryChunk(chunkIdRange.begin);
    // 单键命中时按范围查询的结果形状返回。
    if (result.hasValue()) {
      // 在提前返回前把本次点查标为成功。
      reportGuard.succ();
      // 将查询起点与元数据配对，构成只有一项的结果。
      return std::vector<std::pair<ChunkId, ChunkMetadata>>(1, std::make_pair(chunkIdRange.begin, *result));
    // 单键不存在对于范围查询表示没有匹配项。
    } else if (result.error().code() == StorageCode::kChunkMetadataNotFound) {
      // 无匹配也是一次正常完成的点查。
      reportGuard.succ();
      // 消除单键接口的缺失错误，保持范围接口的空集合语义。
      return std::vector<std::pair<ChunkId, ChunkMetadata>>{};
    } else {
      // 其余错误继续向上返回，不能掩盖成空区间。
      return makeError(std::move(result.error()));
    }
  }
  // 未命中点查条件时交给引擎按目标前缀和范围上限扫描。
  auto result = ChunkEngine::queryChunks(engine_, chunkIdRange, prefixId());
  // 扫描失败时补充目标上下文，结果仍保留引擎错误。
  if (UNLIKELY(!result)) {
    // 按范围查询操作名上报，参数和正常缺失由公共函数过滤。
    reportMetadataFailure(*this, "query_chunks", result.error());
  }
  return result;
}

// 将多组区间交给同一目标的批查询接口，保留各自的结果分组。
Result<std::vector<std::vector<std::pair<ChunkId, ChunkMetadata>>>> StorageTarget::batchQueryChunks(
    const std::vector<ChunkIdRange> &chunkIdRanges) {
  // 引擎先逐段检查编码，再用共同前缀构造批量请求。
  auto result = ChunkEngine::batchQueryChunks(engine_, chunkIdRanges, prefixId());
  // 整批失败时按一次批量访问记录故障。
  if (UNLIKELY(!result)) {
    // 标明批量入口，便于与单区间扫描失败分开统计。
    reportMetadataFailure(*this, "batch_query_chunks", result.error());
  }
  return result;
}

// 在本目标的时间索引查询路径中限制返回的块数。
Result<std::vector<ChunkMeta>> StorageTarget::queryChunksByTimestamp(const TimestampRange &range, uint32_t maxCount) {
  // 返回时间索引保存的访问统计，不合并批读另行更新的访问时间和次数。
  auto result = ChunkEngine::queryChunksByTimestamp(engine_, range, maxCount, prefixId());
  // 查询失败时保留原始状态供调用方判断。
  if (UNLIKELY(!result)) {
    // 为时间范围查询的异常附加目标与盘信息。
    reportMetadataFailure(*this, "query_chunks_by_timestamp", result.error());
  }
  return result;
}

// 查询一个确切块，向直接调用者保留键不存在的状态。
Result<ChunkMetadata> StorageTarget::queryChunk(const ChunkId &chunkId) {
  // 使用物理前缀限定单键查找的命名空间。
  auto result = ChunkEngine::queryChunk(engine_, chunkId, prefixId());
  // 包括键缺失在内的错误都交给统一过滤逻辑。
  if (UNLIKELY(!result)) {
    // 缺失键不触发故障事件，其余异常按单键操作归类。
    reportMetadataFailure(*this, "query_chunk", result.error());
  }
  return result;
}

// 将本目标的元数据追加到调用方容器，支持全量扫描和分页。
Result<Void> StorageTarget::getAllMetadata(ChunkMetaVector &metadataVec,
                                           const ChunkId *pageBegin,
                                           std::optional<uint32_t> maxCount) {
  // 分页包含起点，全量和分页都会用同键在写记录覆盖已提交元数据。
  auto result = ChunkEngine::getAllMetadata(engine_, prefixId(), metadataVec, pageBegin, maxCount);
  // 读取失败时把错误与本次目标扫描关联。
  if (UNLIKELY(!result)) {
    // 记录扫描阶段，分页参数错误由公共函数排除。
    reportMetadataFailure(*this, "get_all_metadata", result.error());
  }
  return result;
}

// 管理查询达到单页上限、无法多读一项时，另取一次视图探测下一页首键。
Result<std::optional<ChunkId>> StorageTarget::nextMetadataChunkId(const ChunkId &lastId) {
  // 用独立容器探测游标，不改动已返回的页内容。
  ChunkMetaVector tail;
  // 起点可能仍占一项，最多读取两项即可找到紧随其后的键。
  RETURN_ON_ERROR(getAllMetadata(tail, &lastId, 2));
  // The seek is inclusive. If lastId was deleted, the first result already follows it.
  // 依照引擎键序逐项检查，原末项已删除时首项就可能是后继。
  for (auto &meta : tail) {
    // 跳过仍在的原末项，将首个不同的编号移交给下一页。
    if (meta.chunkId != lastId) return std::optional(std::move(meta.chunkId));
  }
  // 没有后继时返回空可选值，区别于上面的扫描错误。
  return std::optional<ChunkId>{};
}

// 为副本同步读取指定边界内的一页，返回实际覆盖边界供下一轮对齐。
Result<SyncChunkPage> StorageTarget::querySyncChunkPage(const SyncChunkBoundary &begin,
                                                        const SyncChunkBoundary &upperBound,
                                                        uint32_t maxCommitted) {
  // 正数上限只约束已提交键，覆盖区间内的在写项可增加页长，同键时优先返回在写版本。
  auto result = ChunkEngine::querySyncChunkPage(engine_, prefixId(), begin, upperBound, maxCommitted);
  // 同步页读取失败时不构造虚假的已覆盖范围。
  if (UNLIKELY(!result)) {
    // 将引擎故障归入同步分页操作，参数错误仍直接返回调用方。
    reportMetadataFailure(*this, "query_sync_chunk_page", result.error());
  }
  return result;
}

// 路由更新把仍有实例的目标从 LASTSRV 转到 SERVING、SYNCING 或 WAITING 时触发恢复。
Result<Void> StorageTarget::resetUncommitted(ChainVer chainVer) {
  // 引擎先改写候选的链版本，再释放在写表分片锁，以 sync=false 提交，保留原删除意图。
  auto result = ChunkEngine::resetUncommittedChunks(engine_, prefixId(), chainVer);
  // 失败阻止本轮路由快照发布，已改写的链版本不会随快照一起回滚。
  if (UNLIKELY(!result)) {
    // 按恢复操作记录元数据异常，和普通查询故障区分。
    reportMetadataFailure(*this, "reset_uncommitted", result.error());
  }
  return result;
}

// 读段完成回调在实际返回长度满足要求时记录这次读取。
void StorageTarget::recordRealRead(uint32_t bytes, Duration latency) const {
  // 按盘累计该段实际返回字节，可能包含对齐带来的额外数据。
  aioReadSuccBytesPerDisk.addSample(bytes, diskTag_);
  // 延迟从任务开始算起，同一任务的不同段可分别产生样本。
  aioReadSuccLatencyPerDisk.addSample(latency, diskTag_);
  // 同一笔成功字节再按目标归集，便于拆分同盘负载。
  aioReadSuccBytesPerTarget.addSample(bytes, targetTag_);
}

}  // namespace hf3fs::storage
