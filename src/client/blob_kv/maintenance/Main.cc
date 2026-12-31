#include <algorithm>
#include <folly/init/Init.h>
#include <gflags/gflags.h>
#include <thread>

#include "client/blob_kv/cli/CliSupport.h"
#include "common/utils/UtcTime.h"

// 命令行通过服务配置定位集群和 SDK 参数，所有动作都需要该路径。
DEFINE_string(config, "", "SDK service TOML path (references cluster_config)");
// 指定表名只访问该表，允许批量扫描的动作留空时遍历目录。
DEFINE_string(table, "", "Scan only this table name; empty enumerates all tables");
// 单次模式把本轮成败映射到退出码，循环模式可在下一轮重试。
DEFINE_bool(once, false, "Run one pass and exit");
// 从一轮结束后开始等待的秒数，循环运行时必须大于零。
DEFINE_uint32(interval_seconds, 3600, "Delay between completed passes");
// 限制整表扫描的并发链数，枚举目录时也使用这个并发值。
DEFINE_uint32(chain_concurrency, 8, "Maximum active chain scans across SSD and HDD");
// 单页记录数受客户端列举上限约束。
DEFINE_uint32(page_size, 256, "Maximum records per scan page (up to 4096)");
// 单表扫描预算以秒输入，构造扫描选项时转换成微秒。
DEFINE_uint32(timeout_seconds, 3600, "Maximum time for one table scan");
// 默认统计，表属性和生命周期动作会在进入扫描循环前单独返回。
DEFINE_string(action,
              "stats",
              "stats, collect-pending, check-candidates, reclaim-candidates, compact, "
              "increase-max-value-size, set-max-inline-meta-chunk-size, increase-max-key-len, or a table lifecycle "
              "action: archive-table, unarchive-table, delete-table, undelete-table");
// 表属性和生命周期变更须绑定预期 UUID，统计扫描则使用打开表时读到的 UUID。
DEFINE_string(expected_table_uuid,
              "",
              "Required table UUID for increase-max-value-size, set-max-inline-meta-chunk-size, increase-max-key-len, "
              "and table lifecycle actions");
// 删除后的保留期决定何时允许清理，其他动作拒绝显式传入该参数。
DEFINE_string(retention, "7day", "delete-table: how long the table can be undeleted before it can be purged; >= 1h");
// 值大小按带单位的容量解析，只允许维持或提高现有限制。
DEFINE_string(max_value_size, "", "New table value limit, e.g. 1GB (1 GiB), for increase-max-value-size");
// 负值表示未指定，零关闭新内联写入，正值限制整个元数据块的字节数。
DEFINE_int64(max_inline_meta_chunk_size,
             -1,
             "New table max_inline_meta_chunk_size in bytes (0 disables new inline writes) for "
             "set-max-inline-meta-chunk-size");
// 显式允许越过 SSD 内联块限制后仍须满足键元数据块预算。
DEFINE_bool(allow_external_meta_chunk,
            false,
            "With --action=set-max-inline-meta-chunk-size, allow values > 4096 bytes up to key_max_meta_chunk_size");
// 键长按字节计，负默认值用于区分未提供参数。
DEFINE_int64(max_key_len, -1, "New table max_key_len in bytes (in [128, 1024]) for increase-max-key-len");
// 只控制表属性与生命周期变更，统计和维护扫描有各自的写入路径。
DEFINE_bool(execute,
            false,
            "Apply increase-max-value-size, set-max-inline-meta-chunk-size, increase-max-key-len, or a table lifecycle "
            "action; without this flag only preview the change");
// 零引用观察完成后为已有读者保留的秒数。
DEFINE_uint32(reclaim_grace_seconds, 600, "Reader grace after a complete zero-reference observation");
// 让压缩从各版本 HDD 链盘点源块，默认只列举已登记候选。
DEFINE_bool(scan_hdd, false, "Compact from explicit HDD inventory instead of Candidates");
// 盘点模式登记候选而不搬迁存活值。
DEFINE_bool(inventory_only, false, "With --action=compact --scan_hdd, only register Candidates; do not relocate");
// 对足够老的盘点源额外退役当前键记录不再引用的条目。
DEFINE_bool(retire_unreferenced,
            false,
            "With --action=compact --scan_hdd --inventory_only, retire Footer entries no KeyRecord references");
// 载荷和页脚利用率都低于该百分比时才满足稀疏条件。
DEFINE_uint32(compact_utilization_percent,
              50,
              "Compact chunks, and register closed published chunks when collecting Pending, below this percentage "
              "of both payload and Footer");
// 打包窗口的目标字节数需至少容纳一个物理块。
DEFINE_uint64(compact_window_bytes, 64 * 1024 * 1024, "Shared compaction packing window target in bytes");
// 限制一次迁移接纳的存活源块数，零表示不限制。
DEFINE_uint64(compact_max_sources, 0, "Maximum live source chunks per pass; 0 means unlimited");
// HDD 盘点按物理块年龄筛选，退役时另受 Pending 超时约束。
DEFINE_uint32(compact_min_age_seconds, 1200, "Minimum physical chunk age for HDD inventory");
// 统计每隔指定数量选一条 SSD 键链，HDD 范围始终完整列举。
DEFINE_uint32(
    sample_every,
    1,
    "stats: read only one SSD key chain in N and scale the key counts up (HDD chains are read in full); 1 reads all");
// 只允许用单表全量扫描建立统计日志，写入后还会回读确认。
DEFINE_bool(start_journal,
            false,
            "stats: after a full scan, start the table's stats journal from the scan if it has none");
// 未关闭分配需等待的秒数，实际结算还受分配最小年龄限制。
DEFINE_uint32(settle_unclosed_after_seconds,
              1800,
              "collect-pending: unclosed Allocation age at which unreferenced entries are retired");

namespace hf3fs::blob_kv::maintenance {
namespace {

// 每次单独建立的目录期限使用命令行公共超时常量。
using cli::kCatalogTimeoutUs;
// 扫描和轮间等待共用信号处理器设置的原子标志。
using cli::stopRequested;

// Merges a pass's stats journal changes, also from a failed pass. The CLI has nowhere to keep them: a failed merge
// loses them, and the next scan corrects the counts.
// 命令行没有跨轮增量缓冲，维护结束后立即尝试一次统计合并。
void mergePassStats(internal::Runtime &runtime, const TableRecord &table, const TableStatsDelta &delta) {
  // 没有实际计数变化就不发起目录读改写。
  if (delta.empty()) {
    // 空增量不影响调用方对原维护结果的判断。
    return;
  }
  // 复用当前客户端的键存储访问表统计记录。
  TableCatalog catalog(runtime.client().keyStore());
  // 同步等待按 UUID 合并，表特性决定是否只更新 HDD 计数。
  auto merged = runtime.run(catalog.mergeStats(table.id,
                                               table.features,
                                               delta,
                                               // 使用客户端生成的用户信息访问目录。
                                               Client::makeUserInfo(),
                                               // 给合并单独分配期限，不沿用可能已用尽的扫描预算。
                                               Deadline::fromTimeout(kCatalogTimeoutUs)));
  // 合并失败只报告，增量不保留，也不会覆盖原维护操作的返回状态。
  if (!merged) {
    fmt::print(stderr, "Stats journal merge failed, the next scan corrects the counts: {}\n", merged.error());
  }
}

// The source of --action=compact; main rejects the other flag combinations.
// 在主入口校验参数组合后，将压缩标志映射为一种具体源策略。
CompactionOptions::Source compactionSource() {
  using Source = CompactionOptions::Source;
  // 退役是盘点的加强模式，必须先判断以免被普通盘点分支截走。
  if (FLAGS_retire_unreferenced) return Source::kHddReconcile;
  // 只登记稀疏或无引用源，不读取存活值进行迁移。
  if (FLAGS_inventory_only) return Source::kHddInventory;
  // 显式扫盘时允许从 HDD 迁移，默认只从候选记录找源。
  return FLAGS_scan_hdd ? Source::kHddRelocate : Source::kCandidates;
}

// 先模拟扩大单值上限，确认运行时也能承载后再按执行开关提交。
Result<Void> increaseTableLimit(internal::Runtime &runtime, Uuid expectedId, Size maxValueSize) {
  // 从运行时取得与目标集群相连的目录访问入口。
  TableCatalog catalog(runtime.client().keyStore());
  // 打开与更新共享同一期限，目录预算还受客户端最大超时限制。
  const Deadline deadline = Deadline::fromTimeout(runtime.config().resolveTimeout(kCatalogTimeoutUs));
  // 先按名字读取当前记录，再用预期 UUID 验证对象身份。
  auto table = runtime.run(catalog.open(FLAGS_table, Client::makeUserInfo(), deadline));
  // 表不存在或记录无法读取时不能推算新布局。
  RETURN_ON_ERROR(table);
  // 在移动记录前保留旧字节上限，供预览核对。
  const uint64_t previousSize = table->maxValueSize;
  // 检查 UUID、活动状态和单调增长，并核算最大值拆分后的引用数量。
  auto updated = prepareTableMaxValueSizeIncrease(std::move(*table),
                                                  expectedId,
                                                  maxValueSize,
                                                  // 用键存储的元数据大小上限校验这些引用能否编码进键记录。
                                                  runtime.client().keyStore().tableConfig().key_max_meta_chunk_size());
  // 无效提案在预览阶段就返回，不会写目录。
  RETURN_ON_ERROR(updated);
  // Both current runtime batch limits must cover the proposed table limit.
  // 用拟更新记录检查当前客户端布局和批量读写限制。
  RETURN_ON_ERROR(runtime.tableConfig(*updated));
  fmt::print("table={} uuid={} max_value_size={} -> {} mode={}\n",
             FLAGS_table,
             expectedId,
             Size(previousSize),
             maxValueSize,
             FLAGS_execute ? "execute" : "dry-run");
  // 只有显式要求执行才进入目录条件写入。
  if (FLAGS_execute) {
    // 目录重新读取并校验 UUID，有变化时以当前 ETag 写回，冲突交给调用方。
    RETURN_ON_ERROR(runtime.run(
        catalog.increaseMaxValueSize(FLAGS_table, expectedId, maxValueSize, Client::makeUserInfo(), deadline)));
    // 目录写入不会改动现有表句柄，维护器也要等刷新并开始新步骤才采用新值。
    fmt::print(
        "Catalog limit is {}. Reopen client Tables, and before writing larger values wait for the maintenance "
        "service to log \"Table {} max_value_size ... -> ...\" and its loops to start their next pass, or restart "
        "it.\n",
        maxValueSize,
        FLAGS_table);
  }
  // 预览通过和提交成功都向入口返回成功。
  return Void{};
}

// 调整新写入使用的内联阈值，预览同时展示表特性的变化。
Result<Void> setTableInlineLimit(internal::Runtime &runtime,
                                 Uuid expectedId,
                                 uint32_t maxInlineMetaChunkSize,
                                 bool allowExternalMetaChunk) {
  // 通过当前键存储读取并更新目录中的表定义。
  TableCatalog catalog(runtime.client().keyStore());
  // 打开和修改共用受客户端上限约束的期限。
  const Deadline deadline = Deadline::fromTimeout(runtime.config().resolveTimeout(kCatalogTimeoutUs));
  // 预览以目录当前记录为基础，不能仅根据命令行值构造表。
  auto table = runtime.run(catalog.open(FLAGS_table, Client::makeUserInfo(), deadline));
  // 打开失败时不再尝试修改阈值。
  RETURN_ON_ERROR(table);
  // 保留修改前的字节阈值以展示前后差异。
  const uint32_t previousSize = table->maxInlineMetaChunkSize;
  // 保存旧特性集合，区分阈值变化和首次启用内联能力。
  const TableFeatures previousFeatures = table->features;
  // 非零阈值须容纳编码开销并启用内联特性，归零仍保留读取旧值的特性。
  auto updated = prepareTableMaxInlineMetaChunkSize(std::move(*table),
                                                    expectedId,
                                                    maxInlineMetaChunkSize,
                                                    // 即使允许外部元数据块也不能超过键存储预算。
                                                    runtime.client().keyStore().tableConfig().key_max_meta_chunk_size(),
                                                    // 未显式允许外部块时还要遵守 SSD 内联大小限制。
                                                    allowExternalMetaChunk);
  // 身份、状态或大小校验失败时终止预览。
  RETURN_ON_ERROR(updated);
  // 用当前客户端验证拟写入的表配置可被实际使用。
  RETURN_ON_ERROR(runtime.tableConfig(*updated));
  fmt::print("table={} uuid={} max_inline_meta_chunk_size={} -> {} features={} -> {} mode={}\n",
             FLAGS_table,
             expectedId,
             previousSize,
             maxInlineMetaChunkSize,
             previousFeatures,
             updated->features,
             FLAGS_execute ? "execute" : "dry-run");
  // 预览到此为止，只有执行模式才提交新阈值。
  if (FLAGS_execute) {
    // 更新端在最新记录上重做校验并按 ETag 防止覆盖并发修改。
    RETURN_ON_ERROR(runtime.run(catalog.setMaxInlineMetaChunkSize(FLAGS_table,
                                                                  expectedId,
                                                                  maxInlineMetaChunkSize,
                                                                  allowExternalMetaChunk,
                                                                  Client::makeUserInfo(),
                                                                  deadline)));
    // 现有客户端需要重新打开表才能使用新的写入阈值。
    fmt::print("Catalog max_inline_meta_chunk_size is {}. Reopen client Tables to apply the new inline threshold.\n",
               maxInlineMetaChunkSize);
  }
  // 调用方据此区分有效操作与前面返回的校验或写入错误。
  return Void{};
}

// 预览或执行单表最大键长的单向扩展。
Result<Void> increaseTableKeyLimit(internal::Runtime &runtime, Uuid expectedId, uint32_t maxKeyLen) {
  // 在当前集群的键存储中定位表定义。
  TableCatalog catalog(runtime.client().keyStore());
  // 先确定本次读表和条件更新共用的超时边界。
  const Deadline deadline = Deadline::fromTimeout(runtime.config().resolveTimeout(kCatalogTimeoutUs));
  // 以表名读取旧版或新版表记录。
  auto table = runtime.run(catalog.open(FLAGS_table, Client::makeUserInfo(), deadline));
  // 读取失败不能假设旧表采用默认键长。
  RETURN_ON_ERROR(table);
  // 按兼容规则解析旧记录的有效键长，避免把未设置字段当成零。
  const uint32_t previousLen = effectiveMaxKeyLen(*table);
  // 保存旧能力集合，便于确认扩长是否引入长键特性。
  const TableFeatures previousFeatures = table->features;
  // 核对预期 UUID、活动状态和可接受范围，拒绝缩短并按需设置长键特性。
  auto updated = prepareTableMaxKeyLenIncrease(std::move(*table), expectedId, maxKeyLen);
  // 非法键长或身份不符时直接交还错误。
  RETURN_ON_ERROR(updated);
  // 检查客户端是否能够使用扩展后的表定义。
  RETURN_ON_ERROR(runtime.tableConfig(*updated));
  fmt::print("table={} uuid={} max_key_len={} -> {} features={} -> {} mode={}\n",
             FLAGS_table,
             expectedId,
             previousLen,
             maxKeyLen,
             previousFeatures,
             updated->features,
             FLAGS_execute ? "execute" : "dry-run");
  // 未指定执行时只展示旧值和拟更新值。
  if (FLAGS_execute) {
    // 条件更新时再次读取当前记录，长度相同可成功返回而不重写。
    RETURN_ON_ERROR(
        runtime.run(catalog.increaseMaxKeyLen(FLAGS_table, expectedId, maxKeyLen, Client::makeUserInfo(), deadline)));
    // 根据预览时的有效长度区分原值相同与请求扩大。
    if (maxKeyLen == previousLen) {
      fmt::print("Catalog max_key_len is already {} (unchanged).\n", maxKeyLen);
    // 请求扩大时提醒现有句柄重新打开后再访问长键。
    } else {
      fmt::print("Catalog max_key_len is {}. Reopen client Tables before reading or writing longer keys.\n", maxKeyLen);
    }
  }
  // 预览有效或实际更新成功都由入口转为正常退出。
  return Void{};
}

// 生命周期动作在变更前和成功变更后都展示表身份与状态。
void printTable(const TableRecord &table) {
  // 将目录中保存的微秒时间转换为便于核对的 UTC 时间。
  const auto time = [](uint64_t us) { return UtcTime::fromMicroseconds(static_cast<int64_t>(us)); };
  fmt::print("table={} uuid={} state={} created_at={}",
             table.name,
             table.id,
             tableStateName(table.lifecycle.state),
             time(table.createdAtUs));
  // 状态起点为零时省略，避免把未设置的时间显示成纪元。
  if (table.lifecycle.sinceUs != 0) {
    fmt::print(" since={}", time(table.lifecycle.sinceUs));
  }
  // 只有记录带有非零过期时间才显示允许清理的时刻。
  if (table.lifecycle.expireAtUs != 0) {
    fmt::print(" purge_after={}", time(table.lifecycle.expireAtUs));
  }
  fmt::print("\n");
}

// 创建运行时前检查生命周期动作专用参数，预览也必须绑定具体表。
Result<Void> validateTableActionFlags() {
  // 缺少配置时无法确定要访问的集群。
  if (FLAGS_config.empty()) {
    // 将参数错误交给入口统一打印并以失败退出。
    return makeError(StatusCode::kInvalidArg, "Require --config");
  }
  // 借助标志元信息区分沿用默认保留期和显式传入相同值。
  const bool hasCustomRetention = !gflags::GetCommandLineFlagInfoOrDie("retention").is_default;
  // 拒绝混入表限制修改或 HDD 盘点选项，避免与生命周期动作混用。
  if (!FLAGS_max_value_size.empty() || FLAGS_max_inline_meta_chunk_size >= 0 || FLAGS_allow_external_meta_chunk ||
      FLAGS_max_key_len >= 0 || FLAGS_scan_hdd || FLAGS_inventory_only || FLAGS_retire_unreferenced) {
    // 参数组合不适用时不会打开目录。
    return makeError(StatusCode::kInvalidArg, "Unsupported flags for table lifecycle action");
  }
  // 先解析十六进制 UUID，后续执行路径才可直接取值。
  auto id = Uuid::fromHexString(FLAGS_expected_table_uuid);
  // 表名、合法 UUID 和非空身份缺一不可。
  if (FLAGS_table.empty() || !id || id->is_nil()) {
    // 拒绝按名字批量或无身份保护地改变表状态。
    return makeError(StatusCode::kInvalidArg, "Require --table and --expected_table_uuid");
  }
  // 只有删除动作需要确定可恢复的保留窗口。
  if (FLAGS_action == "delete-table") {
    // 将带单位的保留期转换为目录接受的时长。
    auto retention = Duration::from(FLAGS_retention);
    // 解析失败或低于最短保留期都不能进入删除流程。
    if (!retention || *retention < kMinDeleteRetention) {
      // 把要求的最小时长带回命令行。
      return makeError(StatusCode::kInvalidArg, fmt::format("Require --retention >= {}", kMinDeleteRetention));
    }
  // 其他动作连显式指定默认保留期也会拒绝。
  } else if (hasCustomRetention) {
    // 避免误以为归档或恢复会设置新的删除期限。
    return makeError(StatusCode::kInvalidArg, "--retention requires --action=delete-table");
  }
  // 参数通过后才允许入口构造访问集群的运行时。
  return Void{};
}

// Table lifecycle actions. Changes are previewed unless --execute is given.
// 先核对指定表并打印当前状态，实际状态转换由目录更新时检查。
Result<Void> runTableAction(internal::Runtime &runtime) {
  // 生命周期读写通过同一个目录对象访问键存储。
  TableCatalog catalog(runtime.client().keyStore());
  // 本次打开和后续状态变更使用同一用户信息。
  const auto user = Client::makeUserInfo();
  // 为打开和变更分别起算目录期限，防止读取消耗后续预算。
  const auto deadline = [] { return Deadline::fromTimeout(kCatalogTimeoutUs); };
  // 主入口已验证 UUID 格式和非空条件。
  const auto id = *Uuid::fromHexString(FLAGS_expected_table_uuid);
  // 按名字读取表定义，归档或已删除的表也需能被恢复命令找到。
  auto table = runtime.run(catalog.open(FLAGS_table, user, deadline()));
  // 打开失败时没有可供核对的身份，停止执行。
  RETURN_ON_ERROR(table);
  // 客户端不认识的不兼容特性可能影响状态解释，先拒绝操作。
  RETURN_ON_ERROR(table->features.checkReadable(table->name));
  // 将当前表身份与操作者指定的身份逐一核对。
  if (table->id != id) {
    // 同名表已被替换时报告实际 UUID，拒绝沿用旧目标。
    return makeError(StatusCode::kInvalidArg, fmt::format("Table {} is {}, not {}", FLAGS_table, table->id, id));
  }
  // 先展示操作前状态和已有保留期。
  printTable(*table);
  // 默认预览只读当前记录，不调用实际状态转换校验。
  if (!FLAGS_execute) {
    // 预览成功不表示执行时一定满足状态前提。
    return Void{};
  }
  // 各动作把返回表记录的协程交给同一同步等待和展示路径。
  const auto applyAndPrint = [&](CoTryTask<TableRecord> task) -> Result<Void> {
    // 将协程移入请求执行器，阻塞命令行线程直到返回。
    auto updated = runtime.run(std::move(task));
    // 条件写冲突或状态不合法时透传错误，不打印成功后的表。
    RETURN_ON_ERROR(updated);
    // 展示目录返回的新记录，无需再按表名查询。
    printTable(*updated);
    // 把记录结果收束成入口需要的成功状态。
    return Void{};
  };
  // 归档要求当前仍为活动表。
  if (FLAGS_action == "archive-table") {
    // 目录重读并按 UUID 和版本更新为归档，后续活动目录将排除它。
    return applyAndPrint(catalog.archive(FLAGS_table, id, user, deadline()));
  }
  // 解除归档只接受已归档的记录。
  if (FLAGS_action == "unarchive-table") {
    // 清空归档状态后，下一次发现可重新纳入活动维护。
    return applyAndPrint(catalog.unarchive(FLAGS_table, id, user, deadline()));
  }
  // 删除先改变目录状态，物理清理由服务在保留期后推进。
  if (FLAGS_action == "delete-table") {
    // 目录允许活动表或归档表进入删除状态，按已校验的时长计算到期微秒。
    return applyAndPrint(catalog.deleteTable(FLAGS_table, id, *Duration::from(FLAGS_retention), user, deadline()));
  }
  // 保留期到点后仍可尝试恢复，只有目录仍为 kDeleted 且条件写成功才会恢复为活动表。
  if (FLAGS_action == "undelete-table") {
    // 目录条件写防止恢复与标记清理同时覆盖对方。
    return applyAndPrint(catalog.undelete(FLAGS_table, id, user, deadline()));
  }
  // 未分派到已支持动作时返回参数错误。
  return makeError(StatusCode::kInvalidArg, "Unknown table action");
}

// 执行一轮命令行维护，按指定表或目录枚举逐表等待结果。
Result<Void> runPass(internal::Runtime &runtime, const TableScanOptions &options) {
  // 统计写入和可能的回读共用本轮目录对象。
  TableCatalog catalog(runtime.client().keyStore());
  // 单表回调捕获当前运行时和扫描选项，每张表独立创建进度。
  const auto scan = [&](const TableRecord &table) -> Result<Void> {
    // 表与表之间响应停止请求，避免开始新的扫描。
    if (stopRequested().load(std::memory_order_relaxed)) return makeError(StatusCode::kInterrupted);
    // 从表记录恢复读写布局，同时校验集群归属和特性。
    auto config = runtime.tableConfig(table);
    // 布局不兼容时将错误交给单表或批量调用者处理。
    RETURN_ON_ERROR(config);
    // 在开始扫描前记录 UTC 微秒，统计写入以此比较各轮新旧。
    TableStatsRecord snapshot{.startedAtUs = UtcTime::now().toMicroseconds()};
    // 压缩使用单独的源选择与打包参数，完成后直接返回。
    if (FLAGS_action == "compact") {
      // 沿用整表扫描的分页、并发及超时预算。
      CompactionOptions compact{.scan = options,
                                // 决定读取已登记候选还是遍历 HDD，盘点模式不迁移键。
                                .source = compactionSource(),
                                // 转为比例后同时比较存活载荷和页脚利用率。
                                .sourceUtilizationThreshold = FLAGS_compact_utilization_percent / 100.0,
                                // 盘点只接受物理年龄达到该秒数的块。
                                .minChunkAge = 1_s * FLAGS_compact_min_age_seconds,
                                // 窗口目标包括值、键和序列化键记录的字节数。
                                .windowBytes = FLAGS_compact_window_bytes,
                                // 非零值限制所有工作协程合计接纳的迁移源数。
                                .maxSourceChunks = FLAGS_compact_max_sources,
                                // 将读者宽限秒数转成时长，底层还会检查最短宽限。
                                .reclaimGrace = 1_s * FLAGS_reclaim_grace_seconds,
                                // 允许候选路径回收空源，HDD 盘点路径本身不直接删除块。
                                .reclaim = true};
      // 单独接收已完成发布或退役造成的统计变化。
      TableStatsDelta statsDelta;
      // 传空游标让客户端在本次调用内管理扫描进度，并同步等待压缩返回。
      auto result =
          runtime.run(runtime.client().compactTable(table.id, *config, compact, stopRequested(), {}, statsDelta));
      // 即使后续处理失败也先尝试合并已生效的部分变化。
      mergePassStats(runtime, table, statsDelta);
      // 整体调用失败时不再访问压缩结果。
      RETURN_ON_ERROR(result);
      fmt::print(
          "table={} action=compact scanned={} selected={} chunks_written={} keys_moved={} bytes_moved={} "
          "conflicts={} skipped={} errors={} blobs_removed={} candidates_removed={} candidates_updated={} "
          "entries_retired={}\n",
          table.name,
          result->scanned,
          result->selected,
          result->chunksWritten,
          result->keysMoved,
          result->bytesMoved,
          result->conflicts,
          result->skipped,
          result->errors,
          result->blobsRemoved,
          result->candidatesRemoved,
          result->candidatesUpdated,
          result->entriesRetired);
      // 在检查局部错误前先把本轮汇总送到标准输出。
      fflush(stdout);
      // 有返回值仍可能存在局部失败，命令行将其归为输入输出错误。
      if (result->errors) return makeError(StatusCode::kIOError, "Compaction had errors; see preceding logs");
      // 仅有冲突或跳过计数而没有错误时此分支仍返回成功。
      return Void{};
    }
    // 此前已分流压缩，剩余非统计动作统一走候选维护。
    if (FLAGS_action != "stats") {
      // 从默认候选选项开始，命令行不收集服务专用回收提示。
      CandidatePassOptions pass;
      // 收集消费 Pending，检查只刷新观察，剩下已验证的回收动作可删除块。
      pass.mode = FLAGS_action == "collect-pending"    ? CandidatePassOptions::Mode::kCollect
                  : FLAGS_action == "check-candidates" ? CandidatePassOptions::Mode::kCheck
                                                       : CandidatePassOptions::Mode::kReclaim;
      // 每链页数为零时使用全扫模式，链级失败结束本次调用，周期运行下轮从头再扫。
      pass.scan = options;
      // 分配最小年龄来自 SDK，避免过早处理尚在发布中的分配。
      pass.pendingMinAge = 1_s * runtime.config().pending_timeout_s();
      // 复查已有正引用观察使用客户端 GC 间隔。
      pass.checkInterval = 1_s * runtime.config().gc_scan_interval_s();
      // 完整零引用观察后仍需等待读者宽限。
      pass.reclaimGrace = 1_s * FLAGS_reclaim_grace_seconds;
      // 收集时按与压缩一致的稀疏标准登记已发布块。
      pass.compactUtilizationThreshold = FLAGS_compact_utilization_percent / 100.0;
      // 手工收集允许逐块删除全未发布的 Blob，部分发布的块只登记未发布条目的退役位。
      pass.removeUnpublished = true;  // Running collect-pending by hand is the opt-in.
      // 未关闭分配达到结算年龄后再核查无引用条目。
      pass.settleUnclosedAfter = 1_s * FLAGS_settle_unclosed_after_seconds;
      // 将统计变化与整次调用结果分开保存，允许失败后合并。
      TableStatsDelta statsDelta;
      // 同步等待候选维护，空游标表示本轮不向调用方移交分段进度。
      auto result =
          runtime.run(runtime.client().maintainCandidates(table.id, *config, pass, stopRequested(), {}, statsDelta));
      // 优先处理已完成操作的统计变化，再向上返回扫描错误。
      mergePassStats(runtime, table, statsDelta);
      // 客户端整轮失败时不能读取汇总字段。
      RETURN_ON_ERROR(result);
      fmt::print(
          "table={} action={} scanned={} updated={} pending_finished={} missing={} "
          "blobs_removed={} candidates_removed={} skipped={}\n",
          table.name,
          FLAGS_action,
          result->scanned,
          result->updated,
          result->pendingFinished,
          result->missing,
          result->blobsRemoved,
          result->candidatesRemoved,
          result->skipped);
      // 立即输出该表计数，后续表失败也能看到先前结果。
      fflush(stdout);
      // 这里按客户端返回状态判成功，跳过数只在汇总中展示。
      return Void{};
    }
    // 统计分支新建单表进度，抽样步长只影响 SSD 键链。
    TableStatsScan progress{.sampleEvery = FLAGS_sample_every};
    // 在请求执行器上等待所有范围扫描，信号标志可中断后续页面。
    auto stats = runtime.run(runtime.client().scanTableStats(table.id, *config, options, stopRequested(), progress));
    // 扫描失败时带上表名和 UUID，便于全目录运行时定位目标。
    RETURN_ON_ERROR_MSG_WRAP(stats, "Scan table {} ({})", table.name, table.id);
    // 本路径没有分段页数限制，成功却无完整结果属于内部异常。
    if (!stats->has_value()) return makeError(StatusCode::kFoundBug, "Incomplete full stats scan");
    // 用扫描结束时的 UTC 微秒作为后续统计调度的等待起点。
    snapshot.completedAtUs = UtcTime::now().toMicroseconds();
    // 将已汇总的计数放入待保存记录。
    snapshot.stats = **stats;
    // 一并保存实际抽样步长，不能把估算伪装成全量计数。
    snapshot.sampleEvery = progress.sampleEvery;
    // The journal adds what Pendings consumed after this scan bring, including Allocations the scan already counted:
    // counts run high after a scan by about pending_timeout_s of writes, as after any calibration.
    // 只有显式请求时才为尚无日志的表提供日志初值。
    if (FLAGS_start_journal) {
      // 以本次完整扫描建立增量维护基线。
      snapshot.journal =
          // 日志从扫描开始时算起，首次合并时间初始化为扫描结束时刻。
          TableStatsJournal{.startedAtUs = snapshot.startedAtUs, .lastMergedAtUs = snapshot.completedAtUs};
    }
    // 等待目录按开始时间和 ETag 更新统计，旧扫描可能成功返回但未写入。
    RETURN_ON_ERROR(runtime.run(
        catalog.updateStats(table.id, snapshot, Client::makeUserInfo(), Deadline::fromTimeout(kCatalogTimeoutUs))));
    // 请求建日志时必须确认最终记录，不能只看更新调用的返回码。
    if (FLAGS_start_journal) {
      // A newer scan already saved wins the update; then this one started nothing.
      // 用新期限按 UUID 回读当前持久化统计。
      auto saved =
          runtime.run(catalog.readStats(table.id, Client::makeUserInfo(), Deadline::fromTimeout(kCatalogTimeoutUs)));
      // 回读失败时无法确认日志是否已开启。
      RETURN_ON_ERROR(saved);
      // 同时或更晚开始的扫描可能已占先，回读仍无日志就返回错误，交由外层决定是否重扫。
      if (!saved->journal) return makeError(StatusCode::kInvalidArg, "A newer scan was saved; rerun --start_journal");
      // 显示实际保存的日志开始时间，已有日志可能早于本次扫描。
      fmt::print("table={} journal_started_at_us={}\n", table.name, saved->journal->startedAtUs);
    }
    // 输出本次扫描得到的计数，目录中可能已经有更晚的结果。
    fmt::print(
        "table={} uuid={} live_keys={} logical_bytes={} inline_keys={} inline_bytes={} hdd_blobs={} "
        "sample_every={}\n",
        table.name,
        table.id,
        snapshot.stats.liveKeys,
        snapshot.stats.logicalBytes,
        snapshot.stats.inlineKeys,
        snapshot.stats.inlineBytes,
        snapshot.stats.hddBlobs,
        FLAGS_sample_every);
    // 单表输出及时刷新，循环运行时无需等进程退出。
    fflush(stdout);
    // 完成统计更新及可选的日志确认后交还成功。
    return Void{};
  };
  // 开始查表或枚举目录前响应已到达的停止信号。
  if (stopRequested().load(std::memory_order_relaxed)) return makeError(StatusCode::kInterrupted);
  // 指定表名时只处理该表，查找失败直接返回。
  if (!FLAGS_table.empty()) {
    // 通过命令行公共入口按名字打开目录记录。
    auto table = cli::openTable(runtime, FLAGS_table);
    // 找不到指定表时不能退回全表枚举。
    RETURN_ON_ERROR(table);
    // 显式指定非活动表时报参数错误，防止误以为已完成维护。
    if (!isActive(*table)) return makeError(StatusCode::kInvalidArg, "Table is archived or deleted");
    // 单表模式把扫描结果直接交给外层循环。
    return scan(*table);
  }
  // 批量模式记住普通失败，继续给其他活动表执行机会。
  bool failed = false;
  // 枚举器报告并跳过不可解码的目录项，整页列举失败或回调返回中断才提前结束遍历。
  RETURN_ON_ERROR(cli::forEachTable(runtime, options.chainConcurrency, [&](const TableRecord &table) -> Result<Void> {
    // 批量扫描静默略过归档及删除状态的记录。
    if (!isActive(table)) return Void{};  // Archived and deleted tables are not maintained.
    // 对一个活动表同步执行选定动作后再访问下一张表。
    auto result = scan(table);
    // 区分要求立刻停止的中断和可以汇总的单表故障。
    if (!result) {
      // 将中断传出访问回调，终止目录后续页面的遍历。
      if (result.error().code() == StatusCode::kInterrupted) return result;
      XLOGF(ERR, "Table maintenance failed name={} uuid={}: {}", table.name, table.id, result.error());
      // 记下本轮已有失败，不能因后续表成功而覆盖。
      failed = true;
    }
    // 普通单表失败已被记录，向枚举器返回成功让它继续。
    return Void{};
  }));
  // 完成枚举后统一报告部分失败，具体表和原因已逐项记录。
  if (failed) return makeError(StatusCode::kIOError, "Some table maintenance failed; see preceding errors");
  // 没有枚举错误且所有参与维护的表都成功才正常结束。
  return Void{};
}

}  // namespace
}  // namespace hf3fs::blob_kv::maintenance

// 命令行入口先分流一次性目录操作，再校验扫描动作并决定是否循环。
int main(int argc, char **argv) {
  gflags::SetUsageMessage("BlobKV maintenance: --config=service.toml [--action=stats] [--once]");
  // 解析命令行后才能区分显式传入的选项与默认值。
  folly::init(&argc, &argv);
  using namespace hf3fs;
  using namespace hf3fs::blob_kv;
  using namespace hf3fs::blob_kv::maintenance;
  // 记录保留期是否由用户指定，只有删除动作可以接受它。
  const bool hasCustomRetention = !gflags::GetCommandLineFlagInfoOrDie("retention").is_default;
  // 值上限变更独立于维护循环，即使预览也要求单次模式。
  if (FLAGS_action == "increase-max-value-size") {
    // 解析预期表身份，避免仅靠名称更新表定义。
    auto id = Uuid::fromHexString(FLAGS_expected_table_uuid);
    // 按容量单位解析提议值，零字节不允许作为新上限。
    auto size = Size::from(FLAGS_max_value_size);
    // 检查单表、单次、非空身份和正容量，同时拒绝混用其他动作参数。
    if (FLAGS_config.empty() || FLAGS_table.empty() || !FLAGS_once || !id || id->is_nil() || !size ||
        size->toInt() == 0 || FLAGS_max_inline_meta_chunk_size >= 0 || FLAGS_allow_external_meta_chunk ||
        FLAGS_max_key_len >= 0 || FLAGS_scan_hdd || FLAGS_inventory_only || FLAGS_retire_unreferenced ||
        hasCustomRetention) {
      fmt::print(stderr,
                 "Increase requires --config, --table, --once, --expected_table_uuid and --max_value_size=1GB; "
                 "add --execute to apply. HDD scan, inline, key-len, and lifecycle options are not supported.\n");
      // 参数不满足时在连接集群前失败退出。
      return EXIT_FAILURE;
    }
    // 使用指定配置建立预览和条件更新共用的运行时。
    internal::Runtime runtime(FLAGS_config);
    // 执行上限校验，是否真正提交由执行标志决定。
    auto result = increaseTableLimit(runtime, *id, *size);
    // 把目录或布局错误显示给本次命令的调用者。
    if (!result) fmt::print(stderr, "Table limit update failed: {}\n", result.error());
    // 一次性操作直接给出退出码，不进入扫描重试循环。
    return result ? EXIT_SUCCESS : EXIT_FAILURE;
  }
  // 内联阈值允许归零，必须与只允许增加的表限制分开校验。
  if (FLAGS_action == "set-max-inline-meta-chunk-size") {
    // 绑定将要检查和更新的表 UUID。
    auto id = Uuid::fromHexString(FLAGS_expected_table_uuid);
    // 要求指定表和单次模式，并排除不适用的表属性或盘点参数。
    if (FLAGS_config.empty() || FLAGS_table.empty() || !FLAGS_once || !id || id->is_nil() ||
        // 负数代表没有提供有效阈值，显式零值则允许关闭新内联写入。
        FLAGS_max_inline_meta_chunk_size < 0 ||
        // 在转换成目录字段类型前拒绝超过无符号 32 位的值。
        FLAGS_max_inline_meta_chunk_size > static_cast<int64_t>(std::numeric_limits<uint32_t>::max()) ||
        !FLAGS_max_value_size.empty() || FLAGS_max_key_len >= 0 || FLAGS_scan_hdd || FLAGS_inventory_only ||
        FLAGS_retire_unreferenced || hasCustomRetention) {
      fmt::print(stderr,
                 "set-max-inline-meta-chunk-size requires --config, --table, --once, --expected_table_uuid and "
                 "--max_inline_meta_chunk_size=<bytes> (0 disables); add --execute to apply.\n");
      // 参数组合错误时不执行预览或提交。
      return EXIT_FAILURE;
    }
    // 使用目标集群的元数据块预算校验新阈值。
    internal::Runtime runtime(FLAGS_config);
    // 将已检查过范围的字节数与外部元数据块许可一起交给修改函数。
    auto result = setTableInlineLimit(runtime,
                                      *id,
                                      static_cast<uint32_t>(FLAGS_max_inline_meta_chunk_size),
                                      FLAGS_allow_external_meta_chunk);
    // 预览和实际条件写入失败共用错误输出。
    if (!result) {
      fmt::print(stderr, "Table inline threshold update failed: {}\n", result.error());
    }
    // 内联调整不参与周期性维护，直接返回执行状态。
    return result ? EXIT_SUCCESS : EXIT_FAILURE;
  }
  // 键长扩展独立检查输入宽度和表身份。
  if (FLAGS_action == "increase-max-key-len") {
    // 将预期身份从命令行文本转成目录使用的 UUID。
    auto id = Uuid::fromHexString(FLAGS_expected_table_uuid);
    // 先检查是否指定键长和唯一目标，具体允许范围由表记录校验决定。
    if (FLAGS_config.empty() || FLAGS_table.empty() || !FLAGS_once || !id || id->is_nil() || FLAGS_max_key_len < 0 ||
        // 拒绝会在后续窄化转换中截断的长度。
        FLAGS_max_key_len > static_cast<int64_t>(std::numeric_limits<uint32_t>::max()) ||
        !FLAGS_max_value_size.empty() || FLAGS_max_inline_meta_chunk_size >= 0 || FLAGS_allow_external_meta_chunk ||
        FLAGS_scan_hdd || FLAGS_inventory_only || FLAGS_retire_unreferenced || hasCustomRetention) {
      fmt::print(stderr,
                 "increase-max-key-len requires --config, --table, --once, --expected_table_uuid and "
                 "--max_key_len=<bytes> (in [128, 1024]); add --execute to apply.\n");
      // 非法输入直接终止，不能落入默认统计动作。
      return EXIT_FAILURE;
    }
    // 构造用于读取当前有效键长和特性的客户端。
    internal::Runtime runtime(FLAGS_config);
    // 验证键长单调性，执行模式才会尝试写回。
    auto result = increaseTableKeyLimit(runtime, *id, static_cast<uint32_t>(FLAGS_max_key_len));
    // 将表状态或客户端不兼容等错误交给操作者。
    if (!result) {
      fmt::print(stderr, "Table max_key_len update failed: {}\n", result.error());
    }
    // 预览和执行都只进行一次，失败不自动重试。
    return result ? EXIT_SUCCESS : EXIT_FAILURE;
  }
  // 只有列出的四个状态变更动作使用生命周期参数规则。
  constexpr std::string_view kTableActions[] = {"archive-table", "unarchive-table", "delete-table", "undelete-table"};
  // 命中后独立执行一次，不依赖扫描循环的单次标志。
  if (std::find(std::begin(kTableActions), std::end(kTableActions), FLAGS_action) != std::end(kTableActions)) {
    // 在创建客户端前核对配置、预期身份和删除保留期。
    if (auto valid = validateTableActionFlags(); !valid) {
      fmt::print(stderr, "{} failed: {}\n", FLAGS_action, valid.error());
      // 参数错误时直接结束，不读取表记录。
      return EXIT_FAILURE;
    }
    // 配置通过后才创建操作目录所需的运行时。
    internal::Runtime runtime(FLAGS_config);
    // 读取并展示当前状态，只有执行模式发起状态变更。
    auto result = runTableAction(runtime);
    // 打开、身份拒绝和状态更新失败都随动作名称报告。
    if (!result) {
      fmt::print(stderr, "{} failed: {}\n", FLAGS_action, result.error());
    }
    // 生命周期命令不因未传单次标志而重复提交。
    return result ? EXIT_SUCCESS : EXIT_FAILURE;
  }
  // 扫描动作拒绝表管理专用选项，避免将执行开关误解为扫描写入许可。
  if (FLAGS_execute || !FLAGS_expected_table_uuid.empty() || hasCustomRetention || !FLAGS_max_value_size.empty() ||
      FLAGS_max_inline_meta_chunk_size >= 0 || FLAGS_allow_external_meta_chunk || FLAGS_max_key_len >= 0) {
    fmt::print(stderr,
               "--execute, --expected_table_uuid, --retention, --max_value_size, --max_inline_meta_chunk_size, "
               "--allow_external_meta_chunk and --max_key_len require increase-max-value-size, "
               "set-max-inline-meta-chunk-size, increase-max-key-len or a table lifecycle action\n");
    // 参数归属不明时在启动扫描前退出。
    return EXIT_FAILURE;
  }
  // 每链页数默认零，不向下一轮移交游标，压缩仍可因达到源块数上限而提前结束。
  TableScanOptions options{
      // 单页记录上限传给各存储范围的列举操作。
      .pageSize = FLAGS_page_size,
      // 同时工作的链数也用于目录枚举并发。
      .chainConcurrency = FLAGS_chain_concurrency,
      // 先扩为 64 位再把秒数换算成微秒，避免乘法在窄类型内溢出。
      .timeoutUs = static_cast<uint64_t>(FLAGS_timeout_seconds) * 1'000'000,
  };
  // 检查页大小、并发和超时，重复执行还必须留出正的轮间等待。
  if (FLAGS_config.empty() || !options.validate() || (!FLAGS_once && !FLAGS_interval_seconds)) {
    fmt::print(stderr, "Require --config and positive scan limits\n");
    // 无效预算不会传入客户端。
    return EXIT_FAILURE;
  }
  // 仅放行五种扫描动作，确保候选模式选择的最后分支确实对应回收。
  if (FLAGS_action != "stats" && FLAGS_action != "collect-pending" && FLAGS_action != "check-candidates" &&
      FLAGS_action != "reclaim-candidates" && FLAGS_action != "compact") {
    fmt::print(stderr, "Unknown --action\n");
    // 未知动作不回退到会写统计记录的默认路径。
    return EXIT_FAILURE;
  }
  // 压缩可能迁移键或回收源块，因此要求明确一张表且仅执行一轮。
  if (FLAGS_action == "compact" && (FLAGS_table.empty() || !FLAGS_once)) {
    fmt::print(stderr, "Compact requires --table and --once\n");
    // 拒绝全目录或循环压缩。
    return EXIT_FAILURE;
  }
  // 只盘点模式依赖压缩的 HDD 枚举路径。
  if (FLAGS_inventory_only && (FLAGS_action != "compact" || !FLAGS_scan_hdd)) {
    fmt::print(stderr, "Inventory-only requires --action=compact --scan_hdd\n");
    // 缺少对应来源时拒绝，防止落入普通候选迁移。
    return EXIT_FAILURE;
  }
  // 无引用退役只能建立在显式 HDD 盘点上。
  if (FLAGS_retire_unreferenced && (FLAGS_action != "compact" || !FLAGS_scan_hdd || !FLAGS_inventory_only)) {
    fmt::print(stderr, "Retire-unreferenced requires --action=compact --scan_hdd --inventory_only\n");
    // 拒绝把退役请求与迁移模式混合。
    return EXIT_FAILURE;
  }
  // 抽样和建立统计日志只对统计动作有意义。
  if ((FLAGS_sample_every != 1 || FLAGS_start_journal) && FLAGS_action != "stats") {
    fmt::print(stderr, "Sampling and starting a journal require --action=stats\n");
    // 其他扫描不能拿候选或压缩结果建立统计基线。
    return EXIT_FAILURE;
  }
  // 抽样步长不得为零，开启日志还须指定一张表并完整扫描。
  if (!FLAGS_sample_every || (FLAGS_start_journal && (FLAGS_sample_every != 1 || FLAGS_table.empty()))) {
    fmt::print(stderr, "Require --sample_every >= 1; --start_journal needs a full scan of one --table\n");
    // 拒绝拿抽样估值作为开启日志时的全量基线。
    return EXIT_FAILURE;
  }
  // 物理回收要求显式指定单表、单轮和合法读者宽限期。
  if (FLAGS_action == "reclaim-candidates" &&
      // 将输入秒数转换成时长后交给公共宽限期校验。
      (FLAGS_table.empty() || !FLAGS_once || !validateReclaimGrace(1_s * FLAGS_reclaim_grace_seconds))) {
    fmt::print(stderr, "Reclaim requires --table, --once and grace >= 600 seconds\n");
    // 不符合回收条件时不发起候选删除。
    return EXIT_FAILURE;
  }
  // 跨轮复用运行时，以下年龄校验需要读取实际客户端超时。
  internal::Runtime runtime(FLAGS_config);
  // Reconciliation sets bits that the full-bitmap path reclaims without checking references, so the age cutoff
  // must exclude chunks a late publication could still reference.
  // 退役位图可直接作为回收证据，盘点年龄不得短于潜在迟到发布的等待期。
  if (FLAGS_retire_unreferenced && FLAGS_compact_min_age_seconds < runtime.config().pending_timeout_s()) {
    fmt::print(stderr,
               "Retire-unreferenced requires --compact_min_age_seconds {} >= pending_timeout_s {}\n",
               FLAGS_compact_min_age_seconds,
               runtime.config().pending_timeout_s());
    // 物理年龄门槛过低时在接触源块前退出。
    return EXIT_FAILURE;
  }
  // 让终止信号设置共享标志，使在途维护有机会收集已产生的统计变化。
  cli::installStopHandlers();
  // 首轮立即执行，只有后续轮次需要等待间隔。
  do {
    // 同步完成本轮单表或目录维护，返回后再决定退出或等待。
    auto result = runPass(runtime, options);
    // 中断单独处理，防止停机被当作普通失败后继续重试。
    if (!result && result.error().code() == StatusCode::kInterrupted) {
      // 单次任务未完成，向调用者返回失败。
      if (FLAGS_once) return EXIT_FAILURE;
      // 循环模式将停止请求视为正常收尾。
      break;
    }
    // 其他失败记录后，周期模式仍允许下一轮重扫。
    if (!result) {
      XLOGF(ERR, "Maintenance pass failed: {}", result.error());
      // 单次运行额外向标准错误输出失败原因。
      if (FLAGS_once) fmt::print(stderr, "Maintenance pass failed: {}\n", result.error());
    }
    // 单次运行把本轮实际结果直接转成进程退出码。
    if (FLAGS_once) return result ? EXIT_SUCCESS : EXIT_FAILURE;
    // 按秒拆分轮间等待，每次都能观察停止标志。
    for (uint32_t elapsed = 0; elapsed < FLAGS_interval_seconds && !stopRequested().load(std::memory_order_relaxed);
         ++elapsed) {
      // 只阻塞命令行主线程一秒，避免整个间隔内无法响应退出。
      std::this_thread::sleep_for(std::chrono::seconds(1));
    }
  // 等待结束后再次检查停止请求，未停止才重新枚举。
  } while (!stopRequested().load(std::memory_order_relaxed));
  // 循环因停止信号结束时正常退出，先前单轮故障已记录。
  return EXIT_SUCCESS;
}
