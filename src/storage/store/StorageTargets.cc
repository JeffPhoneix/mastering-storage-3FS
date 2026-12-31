#include "storage/store/StorageTargets.h"

#include <algorithm>
#include <boost/filesystem/operations.hpp>
#include <folly/Random.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/Task.h>
#include <memory>
#include <sys/stat.h>
#include <unordered_map>

#include "chunk_engine/src/cxx.rs.h"
#include "common/monitor/Sample.h"
#include "common/utils/BoostFileSystemWrappers.h"
#include "common/utils/CPUExecutorGroup.h"
#include "common/utils/Duration.h"
#include "common/utils/Result.h"
#include "common/utils/SysResource.h"
#include "storage/event/Event.h"
#include "storage/store/ChunkEngine.h"
#include "storage/worker/CheckWorker.h"

namespace hf3fs::storage {

// 为每条配置路径准备设备资料、共享引擎和采集器，供批量创建和启动加载复用。
Result<Void> StorageTargets::init(CPUExecutorGroup &executor) {
  // 先扫描系统设备资料，后续按目录所属设备号匹配型号和固件。
  auto diskInfoResult = SysResource::scanDiskInfo();
  // 系统扫描整体失败时直接中止，单个设备缺少资料则在下方补查。
  RETURN_AND_LOG_ON_ERROR(diskInfoResult);
  // 以设备号建立临时索引，路径顺序仍以节点配置为准。
  std::unordered_map<uint32_t, SysResource::DiskInfo> deviceIdToDiskInfo;
  // 遍历扫描结果，把每项资料归到对应的设备号下。
  for (auto &info : *diskInfoResult) {
    // 同一设备号出现多次时后读到的资料覆盖前一项。
    deviceIdToDiskInfo[info.deviceId] = info;
  }

  // 固定本次初始化使用的路径顺序，后续各并行数组共用这组下标。
  targetPaths_ = config_.target_paths();
  // 没有根目录就没有可打开的引擎，也无法分摊缓存预算。
  if (targetPaths_.empty()) {
    // 在探测磁盘和计算每盘预算之前返回配置错误。
    return makeError(StorageCode::kStorageInitFailed, "List of target paths is empty");
  }
  // 逐个检查现有根目录，创建目标子目录不会替代这一步。
  for (auto &path : targetPaths_) {
    struct stat st;
    // 通过目录属性取得实际承载该路径的文件系统设备号。
    int succ = ::stat(path.c_str(), &st);
    // 任一路径无法访问就停止初始化，不能跳过它并改变后续盘号。
    if (succ != 0) {
      // 保存系统错误号，事件和返回消息使用同一次失败的值。
      const auto errorNumber = errno;
      // 按启动阶段记录具体路径，区分后续目标配置读取失败。
      ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskReadFailure,
                                     "storage_targets_init",
                                     [&](ImportantEvent &event) {
                                       event.addField("operation", "startup_stat")
                                           .addField("disk_path", path.string())
                                           .addField("errno", errorNumber)
                                           .addMetricTag(monitor::TagKey::kTag, "startup_stat");
                                     });
      auto msg = fmt::format("stat {} failed: {}", path, errorNumber);
      XLOG(ERR, msg);
      // 以属性查询失败退出，前面已收集的磁盘资料仍留在成员中。
      return makeError(StorageCode::kStorageStatFailed, std::move(msg));
    }
    // 索引未命中时插入默认资料，使每条路径仍占一个固定位置。
    diskInfos_.push_back(deviceIdToDiskInfo[st.st_dev]);
    // 就地补充刚追加的设备记录，不改动临时设备索引。
    auto &diskInfo = diskInfos_.back();
    // 扫描未提供厂商字段时尝试从设备号获取型号。
    if (diskInfo.manufacturer.empty()) {
      // 回退得到的型号也供后续写指标构造标签。
      diskInfo.manufacturer = SysResource::blockDeviceModel(st.st_dev);
    }
    // 单独探测介质类型，供服务初始化限流参数和返回空间信息。
    diskMediaTypes_.push_back(SysResource::blockDeviceMediaType(st.st_dev));
  }

  // 盘号从零开始，对应路径和引擎容器的下标。
  uint32_t i = 0;
  // 顺序建立反向映射，重载目标时可从父目录找到引擎。
  for (auto &path : targetPaths_) {
    // 同一路径重复出现会覆盖旧下标，这里没有去重。
    pathToDiskIndex_[path] = i++;
  }

  // 按路径数整除后每个引擎的条目上限至少为一，配置为零也不会启用 Rust 端的默认上限。
  const uint64_t meta_cache_max_size = std::max(1ul, config_.meta_cache_max_size() / targetPaths_.size());
  // 保存可选的独立元数据库根目录，供各盘派生自己的库路径。
  const auto metaRocksdbRoot = config_.meta_rocksdb_path();
  // 同一份统计级别同时用于打开数据库和初始化采集器。
  const auto rocksdbStatsLevel = config_.storage_target().kv_store().rocksdb_stats_level();
  // 任务成功时交出独占引擎句柄，失败时携带该盘的错误。
  std::vector<folly::coro::TaskWithExecutor<Result<rust::Box<chunk_engine::Engine>>>> tasks;
  // 每个配置根目录安排一个打开任务，多个目标共享该任务产出的引擎。
  for (auto &path : targetPaths_) {
    // 引擎目录与数字命名的各目标目录同级。
    auto engine_path = path / "engine";
    // 根据引擎目录是否存在选择新建或加载，无需先扫描目标配置。
    bool create = !boost::filesystem::exists(engine_path);
    // 复制预写日志的直接写选项供异步任务使用。
    bool use_direct_io_for_wal = config_.use_direct_io_for_wal();
    // 复制元数据库的直接读选项，与块数据读取方式分别配置。
    bool use_direct_reads = config_.use_direct_reads();
    // 块缓存预算为零时保留默认行为，正数均分后每盘至少一个字节。
    uint64_t block_cache_size =
        config_.block_cache_size() == 0 ? 0 : std::max(1ul, config_.block_cache_size() / targetPaths_.size());
    // 将数据库后台任务并发上限逐盘传递，不按盘数平分。
    uint32_t rocksdb_threads_num = config_.storage_target().kv_store().rocksdb_threads_num();
    // 转成跨语言接口接收的单字节统计级别。
    auto rocksdb_stats_level = static_cast<uint8_t>(rocksdbStatsLevel);
    // 空字符串让 Rust 端使用引擎目录下的默认元数据库位置。
    std::string meta_rocksdb_path;
    // 只有设置独立根目录时才为每条数据路径派生库名。
    if (!metaRocksdbRoot.empty()) {
      // 复制路径文本，避免修改用来反查盘号的原路径。
      auto targetPath = path.string();
      // 将全部分隔符替换为下划线，使绝对路径也能作为单个子目录名。
      std::replace(targetPath.begin(), targetPath.end(), '/', '_');
      // 数据目录仍在原盘，独立库目录在新建模式下必须不存在，重开时必须已存在。
      meta_rocksdb_path = (metaRocksdbRoot / targetPath).string();
    }
    // 按配置顺序收集绑定执行器的任务，之后统一等待并按原序接收结果。
    tasks.push_back(
        // 按值捕获本盘参数，让循环推进后任务仍使用自己的路径和选项。
        folly::coro::co_invoke([path,
                                engine_path,
                                create,
                                use_direct_io_for_wal,
                                use_direct_reads,
                                block_cache_size,
                                rocksdb_threads_num,
                                rocksdb_stats_level,
                                meta_cache_max_size,
                                meta_rocksdb_path]() -> CoTryTask<rust::Box<chunk_engine::Engine>> {
          // 跨语言调用通过错误字符串返回详情，空串表示未报告错误。
          std::string error;
          // 将本盘参数组装成 Rust 打开引擎所需的选项。
          chunk_engine::EngineOption option;
          // 传入先前依据引擎目录存在性确定的打开模式。
          option.create = create;
          // 键前缀沿用链号的字节宽度，具体值由各目标的物理配置决定。
          option.prefix_len = sizeof(ChainId);
          // 将直接写开关应用到预写日志。
          option.use_direct_io_for_wal = use_direct_io_for_wal;
          // 设置元数据库读路径是否使用直接读取。
          option.use_direct_reads = use_direct_reads;
          // 设置该库可用的后台作业上限。
          option.max_background_jobs = rocksdb_threads_num;
          // 使用本盘分到的块缓存预算。
          option.block_cache_size = block_cache_size;
          // 元数据缓存按完整块键计条目，与上方按字节配置的 RocksDB 块缓存分开。
          option.meta_cache_max_size = meta_cache_max_size;
          // 传入派生库目录或代表默认布局的空串。
          option.meta_rocksdb_path = meta_rocksdb_path;
          // 让打开时的统计级别与稍后注册的采集器一致。
          option.stats_level = rocksdb_stats_level;
          // 为跨语言错误分类准备输出参数，具体原因仍由错误串携带。
          uint8_t rawErrorKind = 0;
          // Rust 打开成功时转出装箱指针，失败时返回空指针并填写错误。
          auto rawEngine = chunk_engine::create(engine_path.c_str(), option, rawErrorKind, error);
          // 先检查错误串，失败的指针不能用于恢复所有权。
          if (!error.empty()) {
            // 将错误分类转换为本地枚举以便选择告警类型。
            const auto errorKind = static_cast<ChunkEngineErrorKind>(rawErrorKind);
            // 只为数据库和输入输出错误发出此处的专项事件，其他错误仍返回失败。
            if (errorKind == ChunkEngineErrorKind::RocksDB || errorKind == ChunkEngineErrorKind::Io) {
              // 数据库错误单列，普通磁盘错误按新建或加载区分写入与读取。
              const auto eventType = errorKind == ChunkEngineErrorKind::RocksDB ? ImportantEvent::Type::RocksDBFailure
                                     : create                                   ? ImportantEvent::Type::DiskWriteFailure
                                                                                : ImportantEvent::Type::DiskReadFailure;
              // 上报当前盘的打开模式和引擎目录，便于定位哪一个并发任务失败。
              ImportantEvent::reportNoexcept(eventType, "storage_targets_init", [&](ImportantEvent &event) {
                event.addField("operation", "chunk_engine_open")
                    .addField("mode", create ? "create" : "load")
                    .addField("disk_path", path.string())
                    .addField("engine_path", engine_path.string())
                    .addField("error", error)
                    .addMetricTag(monitor::TagKey::kTag, "chunk_engine_open");
                // 数据库故障还需指出实际库路径，因为它可能与数据分盘存放。
                if (errorKind == ChunkEngineErrorKind::RocksDB) {
                  // 未指定独立库根目录时按默认布局补全元数据库路径。
                  event.addField("kv_path",
                                 meta_rocksdb_path.empty() ? (engine_path / "meta").string() : meta_rocksdb_path);
                }
              });
            }
            // 打开失败统一转为存储属性错误，保留引擎给出的详情。
            co_return makeError(StorageCode::kStorageStatFailed, std::move(error));
          }

          // 从原始指针恢复唯一所有权，后续检查失败时局部句柄会自动释放引擎。
          auto engine = rust::Box<chunk_engine::Engine>::from_raw(rawEngine);
          // 清空上一步的错误分类，接收恢复检查自己的失败原因。
          rawErrorKind = 0;
          // 脏块的两个版本只要共用一处位置，引擎仍会强制校验各自的非内联、非空数据。
          // 检查通过后引擎同步数据并清理相应脏标记，待提交版本仍留给后续恢复流程。
          engine->raw_check_dirty_chunks_on_load(false, rawErrorKind, error);
          // 恢复检查报错的引擎不能交给目标使用。
          if (!error.empty()) {
            // 按恢复阶段的分类解释这次失败。
            const auto errorKind = static_cast<ChunkEngineErrorKind>(rawErrorKind);
            // 恢复阶段除数据库和磁盘错误外还单独识别数据校验不一致。
            if (errorKind == ChunkEngineErrorKind::RocksDB || errorKind == ChunkEngineErrorKind::Io ||
                errorKind == ChunkEngineErrorKind::ChecksumMismatch) {
              // 将校验不一致归为读校验事件，其他磁盘读取故障单列。
              const auto eventType = errorKind == ChunkEngineErrorKind::RocksDB ? ImportantEvent::Type::RocksDBFailure
                                     : errorKind == ChunkEngineErrorKind::ChecksumMismatch
                                         ? ImportantEvent::Type::ReadChecksumMismatch
                                         : ImportantEvent::Type::DiskReadFailure;
              // 使用脏块恢复操作名，避免与刚才的引擎打开事件混淆。
              ImportantEvent::reportNoexcept(eventType, "storage_targets_init", [&](ImportantEvent &event) {
                event.addField("operation", "dirty_chunk_recovery_check")
                    .addField("disk_path", path.string())
                    .addField("engine_path", engine_path.string())
                    .addField("error", error)
                    .addMetricTag(monitor::TagKey::kTag, "dirty_chunk_recovery_check");
                // 只有数据库故障需要附加元数据目录。
                if (errorKind == ChunkEngineErrorKind::RocksDB) {
                  // 根据本次打开选项还原默认或独立库路径。
                  event.addField("kv_path",
                                 meta_rocksdb_path.empty() ? (engine_path / "meta").string() : meta_rocksdb_path);
                }
              });
            }
            // 向汇总方交回恢复错误，本任务不再转出引擎句柄。
            co_return makeError(StorageCode::kStorageStatFailed, std::move(error));
          }

          // 通过检查后将引擎所有权移入任务结果。
          co_return std::move(engine);
        }).scheduleOn(&executor.pickNext()));
  }

  // 阻塞等待所有盘的任务结束，结果按任务输入顺序排列，完成先后不影响盘号。
  auto results = folly::coro::blockingWait(folly::coro::collectAllRange(std::move(tasks)));
  // 按配置顺序接管各盘结果，让引擎与设备资料下标一致。
  for (auto &result : results) {
    // 遇到错误即返回，已移入成员的引擎和采集器不会在这里回滚。
    RETURN_AND_LOG_ON_ERROR(result);
    // 将成功结果中的唯一句柄转交管理器长期持有。
    engines_.push_back(std::move(result.value()));
    // 新入列引擎的下标就是后续目标使用的盘号。
    const auto diskIndex = engines_.size() - 1;
    // 为该引擎注册数据库采集回调，回调引用的引擎须比采集器活得久。
    engineRecorders_.push_back(std::make_unique<ChunkEngine::RocksDBRecorders>(*engines_.back(),
                                                                               diskIndex,
                                                                               diskInfos_[diskIndex].manufacturer,
                                                                               rocksdbStatsLevel));
  }

  // 全部引擎和采集器就绪后才注册捕获当前对象的热更新回调。
  onConfigUpdated_ = config_.addCallbackGuard([this]() {
    // 热更新按已打开的引擎数重算条目上限，沿用初始化时至少一条的下限。
    auto perEngineSize = std::max(1ul, config_.meta_cache_max_size() / engines_.size());
    // 本轮回调只取一次新的数据库统计级别。
    const auto rocksdbStatsLevel = config_.storage_target().kv_store().rocksdb_stats_level();
    // 对每个引擎及其同下标采集器依次应用新配置。
    for (size_t i = 0; i < engines_.size(); ++i) {
      // 先调整元数据缓存，后面的统计级别设置失败也不会撤销这一步。
      engines_[i]->set_meta_cache_max_size(perEngineSize);

      std::string error;
      // 引擎拒绝新级别时记录诊断，采集器保持原级别。
      if (!engines_[i]->set_rocksdb_stats_level_cxx(static_cast<uint8_t>(rocksdbStatsLevel), error)) {
        XLOGF(DFATAL, "set rocksdb stats level {} rejected: {}", static_cast<int>(rocksdbStatsLevel), error);
      } else {
        // 只有引擎接受新统计级别后才切换对应的采集器。
        engineRecorders_[i]->setRocksdbStatsLevel(rocksdbStatsLevel);
      }
    }
  });

  // 初始化完成时已具备按盘创建目标的条件，目标目录尚未在这里加载。
  return Void{};
}

// 批量创建按输入编号顺序分盘，先填满一条路径再进入下一条。
Result<Void> StorageTargets::create(const CreateConfig &createConfig) {
  // 批量创建使用局部执行器组承载引擎初始化任务。
  CPUExecutorGroup executor(1, "Creator");
  // 先打开各盘引擎，后续清单校验失败也可能已经创建了引擎目录。
  RETURN_AND_LOG_ON_ERROR(init(executor));
  // 取得每条路径应分配的固定目标数。
  auto targetNumPerPath = config_.target_num_per_path();
  // 复制本批编号列表，遍历期间保持分配顺序稳定。
  const auto targetIds = createConfig.target_ids();
  // 零个名额既无法分盘，也会使下面的整除无效。
  if (targetNumPerPath == 0) {
    auto msg = fmt::format("Target num per path is 0!");
    XLOG(ERR, msg);
    // 在进入目标创建循环前拒绝零配额。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }
  // 总编号数必须恰好填满所有路径，既不允许缺号也不允许越界。
  if (targetPaths_.size() * targetNumPerPath != targetIds.size()) {
    auto msg = fmt::format("Unable to arrange target. path size {}, target num per path {}, target id size {}",
                           targetPaths_.size(),
                           targetNumPerPath,
                           targetIds.size());
    XLOG(ERR, msg);
    // 清单长度不符时没有任何本批目标被创建。
    return makeError(StorageCode::kStorageInitFailed, msg);
  }

  // 按编号在清单中的位置逐个创建，前面已成功的目标不会因后续失败而撤销。
  for (size_t idx = 0; idx < targetIds.size(); ++idx) {
    // 取出实际目标编号，用于配置身份和目录名。
    auto targetId = targetIds[idx];
    // 按位置整除每盘名额得到盘号，编号自身无需连续。
    auto diskIndex = idx / targetNumPerPath;
    // 批建时链号与引擎编号初始为零，后续分配独立前缀。
    PhysicalConfig targetConfig;
    // 将目标放在所选根目录下以编号命名的直接子目录中。
    targetConfig.path = targetPaths_[diskIndex] / std::to_string(targetId);
    // 目录名与配置中的目标身份使用同一个输入值。
    targetConfig.target_id = targetId;
    // 批建沿用本次创建配置的设备标识策略。
    targetConfig.allow_disk_without_uuid = createConfig.allow_disk_without_uuid();
    // 按批次策略复用已有配置或新建，首个错误会终止余下分配。
    RETURN_AND_LOG_ON_ERROR(createTarget(diskIndex, targetConfig, createConfig.allow_existing_targets()));
  }
  return Void{};
}

// 处理在线建目标请求，先核对链和已有目标，再决定复用或新建。
Result<Void> StorageTargets::create(const CreateTargetReq &req) {
  // 盘号是配置路径下标，等于路径数也已经越界。
  if (req.diskIndex >= targetPaths_.size()) {
    auto msg = fmt::format("disk index exceed {} >= {}", req.diskIndex, targetPaths_.size());
    XLOG(ERR, msg);
    // 无效盘号直接返回初始化失败，避免访问错误的引擎。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }
  // 在线建目标必须明确绑定复制链，不能沿用批建时的零链号。
  if (req.chainId == ChainId{}) {
    auto msg = fmt::format("target {} without chain id", req.targetId);
    XLOG(ERR, msg);
    // 缺少链号时不进入按链串行的创建流程。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }

  // 通知对象先于守卫构造，离开函数时守卫可先完成解锁。
  folly::coro::Baton baton;
  // 从取快照到登记目标都持有链号锁，不同链即使请求同一目标编号也不在此互斥。
  auto lock = targetLocks_.lock(baton, fmt::to_string(req.chainId));
  // 同链已有创建者时，本请求已在该键的队列中等待。
  if (!lock.locked()) {
    // 同步接口阻塞到获锁再继续，避免使用等待前的目标状态。
    folly::coro::blockingWait(lock.lock());
  }
  // 在获锁后取一次快照，使链号和目标编号检查基于同一版映射。
  auto snapshot = targetMap_.snapshot();
  // 只忽略链版本，仍要求本地未离线、有存储实例且公开状态为 SERVING、SYNCING 或 WAITING。
  if (auto existingTarget = snapshot->getByChainId(VersionedChainId{req.chainId, {}}, true)) {
    // 从已通过状态检查的链映射中取出本地目标编号。
    auto existingTargetId = (*existingTarget)->targetId;
    // 同一条链已对应另一个可用目标时不能通过请求替换它。
    if (existingTargetId != req.targetId) {
      auto msg = fmt::format("target {} is existing with same chain id {}, req target {}",
                             existingTargetId,
                             req.chainId,
                             req.targetId);
      XLOG(ERR, msg);
      // 即便允许复用已有目录，也不能绕过这里的链号冲突。
      return makeError(StorageCode::kStorageInitFailed, std::move(msg));
    }
    // 比例差达到容差就先改写已有目标，后续重复编号检查仍可能返回失败。
    if (std::abs(req.maxDiskSpaceUsageRatio - (*existingTarget)->storageTarget->maxDiskSpaceUsageRatio()) >= 1e-6) {
      // 配置保存失败立即退出，成功的比例变更不会等待后续复用判断。
      RETURN_AND_LOG_ON_ERROR((*existingTarget)->storageTarget->setMaxDiskSpaceUsageRatio(req.maxDiskSpaceUsageRatio));
    }
  // 查链失败时只有旧版扩容请求在此退出，普通创建仍会按目标编号查表。
  } else if (req.addChunkSize) {
    // Legacy resize requests must never create a missing target.
    auto msg = fmt::format("target {} {} is not existing", req.chainId, req.targetId);
    XLOG(ERR, msg);
    // 返回初始化失败，避免旧请求意外建立新目录。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }
  // 按目标编号再次检查表项，这一步也能找到未通过链状态检查的目标。
  if (snapshot->getTarget(req.targetId)) {
    // 只有显式允许复用时，内存中已登记的编号才有机会返回成功。
    if (req.allowExistingTarget) {
      // 用请求指定的盘号拼接目录，核实该位置是否仍存在。
      auto targetPath = targetPaths_[req.diskIndex] / std::to_string(req.targetId);
      // 表中有编号而指定位置不存在时不能把请求当作幂等成功。
      if (!boost::filesystem::exists(targetPath)) {
        auto msg = fmt::format("target {} is existing in memory, but not found in disk", req.targetId);
        XLOG(ERR, msg);
        // 报告内存与磁盘不符，不在这一分支补建目录。
        return makeError(StorageCode::kStorageInitFailed, std::move(msg));
      }
      XLOGF(INFO, "target {} is already existing, return succ", req.targetId);
      // 此处只要求请求路径存在，不核对表中路径，也不重读 target.toml 或恢复离线实例。
      return Void{};
    } else {
      auto msg = fmt::format("target {} is already existing", req.targetId);
      XLOG(ERR, msg);
      // 未允许复用时将重复编号作为创建失败返回。
      return makeError(StorageCode::kStorageInitFailed, std::move(msg));
    }
  }

  // 走到这里快照中没有同编号表项，开始构建候选物理配置。
  PhysicalConfig targetConfig;
  // 盘号选择根目录，目标编号决定其下一级目录名。
  targetConfig.path = targetPaths_[req.diskIndex] / std::to_string(req.targetId);
  // 保存将来用于目标表登记的编号。
  targetConfig.target_id = req.targetId;
  // 在线新目标从首次保存起就携带请求指定的逻辑链号。
  targetConfig.chain_id = req.chainId;
  // 将节点当前的无 UUID 策略固化为此目标的加载策略。
  targetConfig.allow_disk_without_uuid = config_.allow_disk_without_uuid();
  // 记录巡检判断该目标能否继续新建块的容量比例。
  targetConfig.max_disk_space_usage_ratio = req.maxDiskSpaceUsageRatio;
  // 优先以链号作为引擎前缀，若其他路径已占用则另选编号。
  targetConfig.engine_id = req.chainId;
  // 交给公共创建路径处理磁盘上已有配置但内存尚未登记的情况。
  return createTarget(req.diskIndex, targetConfig, req.allowExistingTarget);
}

// 把同一盘号的引擎和设备资料交给目标，返回可由目标表共享的对象。
std::shared_ptr<StorageTarget> StorageTargets::makeTarget(uint32_t diskIndex) {
  // 工厂负责构造受保护的目标类型，传入的引擎仍归管理器所有。
  return StorageTarget::enable_shared_from_this::create(config_.storage_target(),
                                                        diskIndex,
                                                        *engines_[diskIndex],
                                                        diskInfos_[diskIndex].manufacturer);
}

// 统一批建和在线创建的复用、前缀分配及登记顺序。
Result<Void> StorageTargets::createTarget(uint32_t diskIndex, PhysicalConfig &config, bool allowExisting) {
  // An existing target already owns a prefix, which may differ from the requested chain ID.
  // 允许复用时先查正式文件，不能预先替旧目标分配新前缀。
  if (allowExisting) {
    // 以配置文件存在为准，仅有目录时仍可继续新建。
    auto exists = boostFilesystemExists(config.path / kPhysicalConfigFileName);
    // 查询失败不等于文件不存在，直接返回以避免覆盖。
    RETURN_AND_LOG_ON_ERROR(exists);
    // 已有配置携带真实物理前缀，可能早已与请求链号不同。
    if (*exists) {
      // 按文件中的链号、前缀和容量阈值加载，在线请求的候选值不会覆盖这些字段。
      return loadTarget(config.path);
    }
  }
  // 创建仅绑定到盘引擎的对象，目标身份由下一步配置确定。
  auto storageTarget = makeTarget(diskIndex);
  // 先为该路径占用前缀，锁只保护前缀表，不覆盖后续建目录和写配置。
  initTargetEngineId(config);
  // 创建失败直接返回，此处不会撤销已经登记的前缀。
  RETURN_AND_LOG_ON_ERROR(storageTarget->create(config));
  XLOGF(INFO, "Create storage target {} at {}", storageTarget->targetId(), config.path.string());
  // 登记失败会留下正式配置，重试若允许复用且表中仍无此编号，可从上方加载分支重新登记。
  return targetMap_.addStorageTarget(storageTarget);
}

// 启动加载先完成盘级初始化，再扫描并发布各个目标。
Result<Void> StorageTargets::load(CPUExecutorGroup &executor) {
  // 引擎打开或恢复失败就停止，不能让目标借用未就绪的引擎。
  RETURN_AND_LOG_ON_ERROR(init(executor));
  // 设置了独立元数据库根目录时额外探测该目录的读写能力。
  if (auto metaRocksdbRoot = config_.meta_rocksdb_path(); !metaRocksdbRoot.empty()) {
    // 同步写入探测文件并回读比对，检查元数据所在路径。
    auto writable = CheckWorker::checkWritable(metaRocksdbRoot);
    // 探测失败进入数据库故障报告分支，这里没有显式返回错误。
    if (!writable) {
      // 上报专门事件并在随后诊断日志的作用域内抑制重复致命事件。
      auto suppressFatalEvent = ImportantEvent::reportAndSuppressFatalNoexcept(
          ImportantEvent::Type::RocksDBFailure,
          "storage_targets_load",
          [&](ImportantEvent &event) {
            event.addField("operation", "startup_writable_check")
                .addField("kv_path", metaRocksdbRoot.string())
                .addMetricTag(monitor::TagKey::kTag, "startup_writable_check");
          });
      XLOGF(DFATAL, "meta rocksdb path {} isn't writable", metaRocksdbRoot);
    }
  }
  // 为每个识别出的候选目录保存一个带执行器的加载任务。
  std::vector<folly::coro::TaskWithExecutor<Result<Void>>> tasks;
  // 按配置顺序检查各根目录，候选目标随后可以并发加载。
  for (const auto &parentPath : targetPaths_) {
    // 在当前数据根目录写入并回读探测文件。
    auto writable = CheckWorker::checkWritable(parentPath);
    // 写探测失败时记录诊断，若日志调用返回则仍会进入下面的目录遍历。
    if (!writable) {
      // 按磁盘写故障上报该根路径，并抑制紧接着的重复致命事件。
      auto suppressFatalEvent = ImportantEvent::reportAndSuppressFatalNoexcept(
          ImportantEvent::Type::DiskWriteFailure,
          "storage_targets_load",
          [&](ImportantEvent &event) {
            event.addField("operation", "startup_writable_check")
                .addField("disk_path", parentPath.string())
                .addMetricTag(monitor::TagKey::kTag, "startup_writable_check");
          });
      XLOGF(DFATAL, "path {} isn't writable, skip it", parentPath);
    }
    // 只看直接子项，避免递归进入共享引擎内部的存储目录。
    for (auto &targetPath : boost::filesystem::directory_iterator(parentPath)) {
      // 在每个子项下拼出启动扫描识别的正式配置路径。
      auto targetConfigPath = targetPath / kPhysicalConfigFileName;
      // 仅目录且其中配置为普通文件时才安排加载，临时配置不会被当成入口。
      if (boost::filesystem::is_directory(targetPath) && boost::filesystem::is_regular_file(targetConfigPath)) {
        // 按值保存当前目录项，避免异步执行时迭代器已经前移。
        tasks.push_back(folly::coro::co_invoke([this, targetPath]() -> CoTryTask<Void> {
                          // 单个任务完成身份校验和目标登记，将结果交回启动线程。
                          co_return loadTarget(targetPath);
                        }).scheduleOn(&executor.pickNext()));
      }
    }
  }
  // 等所有加载任务结束再检查结果，此前各任务可能已独立发布目标。
  auto results = folly::coro::blockingWait(folly::coro::collectAllRange(std::move(tasks)));
  // 按收集顺序检查每个目标的加载结果。
  for (auto &result : results) {
    // 返回遇到的首个错误，其他任务已完成的登记不会在这里回滚。
    RETURN_AND_LOG_ON_ERROR(result);
  }
  return Void{};
}

// load a target.
// 为启动扫描、已有目录复用和离线重载执行同一套物理校验。
Result<Void> StorageTargets::loadTarget(const Path &targetPath) {
  // 目标必须直接位于已配置的根目录下，父路径决定引擎归属。
  auto diskPath = targetPath.parent_path();
  // 父目录未登记时不能凭默认下标借用第一块盘。
  if (UNLIKELY(!pathToDiskIndex_.contains(diskPath))) {
    auto msg = fmt::format("Target path ({}) not belongs to any of disk paths", targetPath);
    XLOG(ERR, msg);
    // 返回初始化失败，不继续打开该目录的配置。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }

  // 取初始化时按配置顺序分配的盘号。
  auto diskIndex = pathToDiskIndex_[diskPath];
  // 为本次加载创建新对象，即使编号相同也会取得新代次。
  auto storageTarget = makeTarget(diskIndex);
  // 先验证存储布局、路径和设备标识，再相信文件中的编号。
  RETURN_AND_LOG_ON_ERROR(storageTarget->load(targetPath));
  XLOGF(INFO, "Load storage target {} at {}", storageTarget->targetId(), targetPath.string());
  // 从已验证的配置取得待登记编号。
  auto targetId = storageTarget->targetId();
  // 目录末段必须精确匹配目标编号的十进制文本，额外前导零也不接受。
  if (UNLIKELY(targetPath.filename().string() != fmt::format("{}", targetId.toUnderType()))) {
    auto msg = fmt::format("Target id {} and path {} mismatch!", targetId, targetPath);
    XLOG(ERR, msg);
    // 身份不一致时尚未占用前缀，也不会向目标表发布。
    return makeError(StorageCode::kStorageInitFailed, std::move(msg));
  }
  {
    // 将占位与冲突检查放在同一临界区，避免并发加载认领相同前缀。
    auto prefixIds = prefixIds_.lock();
    // 按配置恢复原有前缀，不能像新建那样随机更换已有块的键空间。
    auto [it, inserted] = prefixIds->emplace(storageTarget->prefixId(), targetPath);
    // 同路径重载允许重复登记，其他目录即使在另一盘也不能共用该编号。
    if (!inserted && it->second != targetPath) {
      auto msg =
          fmt::format("prefixId {} in path {} already exists {}!", storageTarget->prefixId(), targetPath, it->second);
      XLOG(ERR, msg);
      // 保留先占用者的映射并拒绝当前目标。
      return makeError(StorageCode::kStorageInitFailed, std::move(msg));
    }
  }
  // 释放前缀锁后，目标表还会检查同号旧实例是否已退出，登记失败仍保留前缀占位。
  RETURN_AND_LOG_ON_ERROR(targetMap_.addStorageTarget(storageTarget));
  return Void{};
}

// 为管理查询返回按根目录排列的目标列表、文件系统容量及设备信息。
Result<std::vector<SpaceInfo>> StorageTargets::spaceInfos(bool force) {
  // 等待信号在持锁期间保持有效，守卫析构后才释放。
  folly::coro::Baton baton;
  // 用固定键把缓存检查和全盘刷新串行化，不阻塞按链号加锁的创建请求。
  auto lock = targetLocks_.lock(baton, "spaceInfos");
  // 另一查询正在读取或刷新快照时，等待它退出临界区。
  if (!lock.locked()) {
    // 阻塞至获锁后再取时间，排队者可复用刚刷新的结果。
    folly::coro::blockingWait(lock.lock());
  }

  // 取相对时间用于计算上一次完整刷新后的间隔。
  auto now = RelativeTime::now();
  // 缓存年龄从成功刷新结束算起，失败查询不会更新时间。
  auto elapsedTime = now - spaceInfoUpdatedTime_;
  // 严格小于超时且非强制查询时才复用缓存，到期即重新采集。
  if (elapsedTime < config_.space_info_cache_timeout() && !force) {
    // 返回缓存副本，调用方修改不会影响后续查询。
    return cachedSpaceInfos_;
  }

  // 按根路径归组目标编号，避免逐盘重复扫描目标表。
  std::unordered_map<std::string, std::vector<hf3fs::flat::TargetId>> pathToTargetIds;
  // 先固定一版目标集合，文件系统空间值随后逐盘采集。
  auto snapshot = targetMap_.snapshot();
  // 遍历快照中的所有表项，不按在线状态过滤。
  for (auto &[targetId, target] : snapshot->getTargets()) {
    // 以目标父目录作为分组键，和稍后查询的根路径对应。
    pathToTargetIds[target.path.parent_path().string()].emplace_back(targetId);
  }

  // 先构建临时结果，防止查询中途失败时只覆盖一部分缓存。
  std::vector<SpaceInfo> ret;
  // 每条配置路径都返回一项，即使该路径尚未分配目标。
  for (uint32_t index = 0; index < targetPaths_.size(); ++index) {
    // 用同一盘号关联文件系统路径、引擎和设备属性。
    const auto &path = targetPaths_[index];
    // 为当前根目录单独构造空间记录。
    SpaceInfo info;
    // 保存根路径文本，作为空间记录与目标分组的连接键。
    info.path = path.string();
    // 未匹配到目标时保留空列表，仍继续查询容量。
    info.targetIds = pathToTargetIds[info.path];

    boost::system::error_code ec{};
    // 读取该路径所在文件系统的总量、空闲量和可用量，单位为字节。
    auto spaceInfo = boost::filesystem::space(path, ec);
    // 任一盘查询失败都会中止整轮刷新。
    if (UNLIKELY(ec.failed())) {
      auto msg = fmt::format("get space info of directory {} failed: {}", path, ec.message());
      // 附带盘号、路径和系统错误码，区分是哪一项空间查询失败。
      ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskReadFailure,
                                     "storage_targets",
                                     [&](ImportantEvent &event) {
                                       event.addField("operation", "space_query")
                                           .addField("disk_index", index)
                                           .addField("disk_path", path.string())
                                           .addField("error_code", ec.value())
                                           .addField("error", msg)
                                           .addMetricTag(monitor::TagKey::kTag, "space_query");
                                     });
      XLOG(ERR, msg);
      // 丢弃本轮局部结果，保留旧缓存但向本次调用方返回错误。
      return makeError(StorageCode::kChunkOpenFailed, std::move(msg));
    }
    // 查询整个盘引擎的空间统计，取出引擎已预留的可复用空间。
    auto usedSize = engines_[index]->raw_used_size();
    // 总容量直接使用文件系统报告的字节数。
    info.capacity = spaceInfo.capacity;
    // free 包含引擎已分配但可复用的空槽字节，具体规格的块未必能用上所有空槽。
    info.free = spaceInfo.free + usedSize.reserved_size;
    // 可用量保留文件系统原值，不加回引擎预留空间。
    info.available = spaceInfo.available;
    // 附上启动时取得的厂商或回退型号。
    info.manufacturer = diskInfos_[index].manufacturer;
    // 固件版本来自同盘设备资料，查询空间时不再重新探测。
    info.firmware = diskInfos_[index].firmware;
    // 沿用启动时按设备号得到的介质类型。
    info.mediaType = diskMediaTypes_[index];
    // 按盘号顺序移入临时结果，保留完整目标列表。
    ret.push_back(std::move(info));
  }
  // 所有路径都成功后才在锁内替换整份缓存。
  cachedSpaceInfos_ = ret;
  // 以采集结束时间作为下一轮判断是否到期的起点。
  spaceInfoUpdatedTime_ = RelativeTime::now();
  // 返回本次结果，缓存另持一份供等待者读取。
  return ret;
}

// 上层检查离线标志和旧实例的弱引用，force 只放宽仍有活动链信息时的删除限制。
Result<Void> StorageTargets::removeTarget(const Target &target) {
  // 即使有盘号和前缀也拒绝删除尚无链号的目标。
  if (target.chainId == ChainId{}) {
    auto msg = fmt::format("remove failed: chain id is empty! {}", target);
    XLOG(ERR, msg);
    // 在触及块数据前把无链号情况归为目标状态无效。
    return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
  }
  // 使用离线表项保存的盘号和物理前缀清理块，迁链后不能用当前链号代替。
  auto result = ChunkEngine::removeAllChunks(*engines_[target.diskIndex], target.prefixId);
  // 引擎遇到活跃的在写记录就拒绝删除，否则每批最多清理 4096 个键，后续失败不撤销已完成的批次。
  if (UNLIKELY(!result)) {
    // 同时记录目标目录和共享引擎路径，便于定位元数据清理故障。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::RocksDBFailure, "storage_targets", [&](ImportantEvent &event) {
      event.addField("operation", "remove_target_metadata")
          .addField("target_id", fmt::format("{}", target.targetId))
          .addField("chain_id", target.chainId.toUnderType())
          .addField("disk_index", target.diskIndex)
          .addField("disk_path", target.path.parent_path().string())
          .addField("target_path", target.path.string())
          .addField("engine_path", (target.path.parent_path() / "engine").string())
          .addField("status_code", static_cast<int64_t>(result.error().code()))
          .addField("error", fmt::format("{}", result.error()))
          .addMetricTag(monitor::TagKey::kTag, "remove_target_metadata");
    });
  }
  // 清理失败保留目录、前缀和表项，再次请求删除时仍从该前缀开始扫描。
  RETURN_AND_LOG_ON_ERROR(result);

  boost::system::error_code ec{};
  // 块清理成功后递归删除目标自己的目录，保留同级共享引擎。
  boost::filesystem::remove_all(target.path, ec);
  // 目录删除失败时块清理已完成，前缀仍被占用。
  if (ec.failed()) {
    auto msg = fmt::format("remove failed: remove path failed! {}, {}", target, ec.message());
    // 将目录清理的系统错误与前面的数据库故障分开上报。
    ImportantEvent::reportNoexcept(ImportantEvent::Type::DiskWriteFailure,
                                   "storage_targets",
                                   [&](ImportantEvent &event) {
                                     event.addField("operation", "remove_target_directory")
                                         .addField("target_id", fmt::format("{}", target.targetId))
                                         .addField("chain_id", target.chainId.toUnderType())
                                         .addField("disk_index", target.diskIndex)
                                         .addField("disk_path", target.path.parent_path().string())
                                         .addField("target_path", target.path.string())
                                         .addField("error_code", ec.value())
                                         .addField("error", msg)
                                         .addMetricTag(monitor::TagKey::kTag, "remove_target_directory");
                                   });
    XLOG(ERR, msg);
    // 上层收到目标状态错误后保留表项，本函数不会恢复已删除的块。
    return makeError(StorageCode::kTargetStateInvalid, std::move(msg));
  }

  {
    // 与创建和重载共用前缀锁，直到物理清理成功才允许释放编号。
    auto prefixIds = prefixIds_.lock();
    // 从占用表移除物理前缀，后续新目标可以重新选用它。
    prefixIds->erase(target.prefixId);
  }

  // 物理清理结束，目标表项仍需由调用方单独删除。
  return Void{};
}

// 为新目标选择非零键前缀，允许同一路径重试时再次认领原候选值。
void StorageTargets::initTargetEngineId(PhysicalConfig &targetConfig) {
  // 在同一把锁内完成检查和登记，防止另一条创建或加载路径抢占候选值。
  auto prefixIds = prefixIds_.lock();
  // 保持锁直到找到未占用或已归本路径所有的非零前缀。
  while (true) {
    // 零值代表还没有独立编号，不能直接作为新目标的物理前缀。
    if (targetConfig.engine_id != 0) {
      // 将候选整数包装成与加载和删除共用的前缀键。
      auto prefixId = PrefixId{targetConfig.engine_id};
      // 尝试登记当前目录，冲突时保留并检查原拥有者。
      auto [it, inserted] = prefixIds->emplace(prefixId, targetConfig.path);
      // 新登记成功或此前已经属于同一目录时才接受此编号。
      if (inserted || it->second == targetConfig.path) {
        // 结束选择，调用者将当前编号写入目标配置。
        break;
      }
    }

    // 初值为零或被其他目录占用时重新抽取，随机得到零也会在下一轮重试。
    targetConfig.engine_id = folly::Random::rand32();
  }
}

}  // namespace hf3fs::storage
