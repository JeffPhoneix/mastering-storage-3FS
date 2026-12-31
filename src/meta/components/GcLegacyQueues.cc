#include "GcLegacyQueues.h"

#include <algorithm>
#include <charconv>
#include <folly/String.h>
#include <folly/experimental/coro/BlockingWait.h>
#include <limits>
#include <scn/scan/scan.h>
#include <set>

#include "GcManager.h"
#include "GcQueues.h"
#include "InodeIdAllocator.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {
namespace {

// 损坏类错误在发现或迁移现场报告，外层据此跳过重复日志。
bool isCorruption(const Status &error) {
  // 目录关系不一致和数据解码损坏都由发现或迁移边界重点报告。
  return error.code() == MetaCode::kInconsistent || error.code() == StatusCode::kDataCorruption;
}

// 把从库中读出的非法目录项统一归为元数据不一致。
Result<Void> validatePersistedEntry(const DirEntry &entry) {
  // 检查类型是否合法、目录权限字段是否匹配以及特殊文件类别是否有效。
  auto valid = entry.valid();
  // 保留父目录、名称和底层原因，便于定位阻塞迁移的记录。
  if (!valid) {
    return makeError(
        MetaCode::kInconsistent,
        fmt::format("invalid persisted legacy GC entry {}/{}: {}", entry.parent, entry.name, valid.error()));
  }
  return Void{};
}

// 严格解析旧目录名中一个无符号十进制字段。
bool parseUint(std::string_view text, uint32_t &value) {
  // 按视图边界读取，字段末尾无需空字符。
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
  // 溢出、空串或只读出数字前缀都不能作为有效编号。
  return ec == std::errc{} && end == text.data() + text.size();
}

}  // namespace

Result<std::pair<UtcTime, InodeId>> GcLegacyQueues::parseEntry(std::string_view entry) {
  char prefix;
  uint64_t timestamp;
  uint64_t inode;
  auto ret = scn::scan(entry, "{}-{}-{:i}", prefix, timestamp, inode);
  if (!ret) return makeError(StatusCode::kInvalidArg);
  return std::pair<UtcTime, InodeId>{UtcTime::fromMicroseconds(timestamp), InodeId(inode)};
}

// 从旧队列目录名提取节点，兼容没有点号后缀的历史命名。
std::optional<flat::NodeId> GcLegacyQueues::owner(std::string_view name) {
  constexpr std::string_view prefix = "GC-Node-";
  // 根目录下其他用途的条目不参与归属判断。
  if (!name.starts_with(prefix)) return std::nullopt;
  // 后续只在编号部分寻找分片分隔符。
  name.remove_prefix(prefix.size());
  // 找不到点号时，整个余串都用作节点号。
  auto dot = name.find('.');
  uint32_t node = 0, shard = 0;  // the shard index only validates the name
  // 有点号就要求后缀也是完整数字，拒绝空分片和多余分隔符。
  if (!parseUint(name.substr(0, dot), node) || (dot != name.npos && !parseUint(name.substr(dot + 1), shard))) {
    return std::nullopt;
  }
  // 分片号不参与节点匹配，同一节点的各个旧分片都归它迁移。
  return flat::NodeId(node);
}

// 在回收根下打开旧队列，区分已有目录校验和按需创建。
CoTryTask<DirEntry> GcLegacyQueues::open(IReadWriteTransaction &txn,
                                         std::string_view name,
                                         InodeIdAllocator *allocator) {
  // 先从名字确认目标属于旧队列命名空间。
  const auto node = owner(name);
  // 格式错误和节点号为零均在访问元数据前拒绝。
  if (!node || !*node) co_return makeError(StatusCode::kInvalidArg, "invalid legacy GC directory name");
  // 用普通读把该名称绑定纳入当前事务的冲突检测。
  auto entry = co_await DirEntry::load(txn, InodeId::gcRoot(), name);
  // 读取失败不能按目录缺失处理。
  CO_RETURN_ON_ERROR(entry);
  // 已有同名项必须通过校验，不能用新目录覆盖。
  if (*entry) {
    // 库中的无效项按损坏上报。
    CO_RETURN_ON_ERROR(validatePersistedEntry(**entry));
    // 队列必须是普通子目录入口，不能借用树根编号。
    if (!(**entry).isDirectory() || (**entry).id.isTreeRoot()) {
      co_return makeError(MetaCode::kInconsistent, fmt::format("{} is not a legacy GC queue directory", name));
    }
    // 加载对应 inode 并核对其存在性和类型。
    auto inode = co_await (**entry).loadInode(txn);
    CO_RETURN_ON_ERROR(inode);
    // 排除对象目录、异常链接数及父子关系错配，兼容未记录名称的旧 inode。
    if (inode->isBlobDir() || inode->nlink != 1 || inode->asDirectory().parent != InodeId::gcRoot() ||
        (!inode->asDirectory().name.empty() && inode->asDirectory().name != name)) {
      co_return makeError(MetaCode::kInconsistent, fmt::format("{} is not a live legacy GC queue directory", name));
    }
    // 返回已经核实的目录项，供搬移时再次比对编号。
    co_return std::move(**entry);
  }
  // 未传分配器时只打开已有目录，后台复查不会重建已消失的源目录。
  if (!allocator) co_return makeError(MetaCode::kNotFound, fmt::format("legacy GC directory {} does not exist", name));
  // 创建前检查回收根自身的存活状态。
  auto root = co_await Inode::load(txn, InodeId::gcRoot());
  CO_RETURN_ON_ERROR(root);
  // 根缺失、类型错误或链接数异常时禁止挂入新队列。
  if (!*root || !(**root).isDirectory() || (**root).isBlobDir() || (**root).nlink != 1) {
    co_return makeError(MetaCode::kInconsistent, "legacy GC root is not a live ordinary directory");
  }
  // 向外部分配器申请新目录编号，分配失败时尚未写入目录。
  auto id = co_await allocator->allocate();
  CO_RETURN_ON_ERROR(id);
  // 保留的树根编号不能用于队列子目录。
  if (id->isTreeRoot()) co_return makeError(MetaCode::kInconsistent, "invalid allocated legacy GC directory inode");
  // 读新编号对应的键，防止覆盖存量 inode。
  auto existing = co_await Inode::load(txn, *id);
  CO_RETURN_ON_ERROR(existing);
  // 即便已有对象也是目录也不能复用冲突编号。
  if (*existing) co_return makeError(MetaCode::kInconsistent, "allocated legacy GC directory inode already exists");
  // 使用回收根权限创建普通目录，记录反向父目录和名称。
  auto inode = Inode::newDirectory(*id, InodeId::gcRoot(), std::string(name), Acl::gcRoot(), Layout(), UtcTime::now());
  // 正向目录项与 inode 使用同一个编号和访问控制信息。
  auto directory = DirEntry::newDirectory(InodeId::gcRoot(), std::string(name), *id, inode.acl);
  // 在同一事务登记目录实体和入口，任一步出错都交由调用方放弃提交。
  CO_RETURN_ON_ERROR(co_await inode.store(txn));
  // 写入回收根下的名称绑定，提交后其他事务才能看到新队列。
  CO_RETURN_ON_ERROR(co_await directory.store(txn));
  co_return directory;
}

// 在单个旧目录的键范围内读取一页，搬移无需解释任务值。
CoTryTask<IReadOnlyTransaction::GetRangeResult> GcLegacyQueues::listRaw(IReadOnlyTransaction &txn,
                                                                        const DirEntry &source,
                                                                        size_t limit,
                                                                        std::string_view after) {
  // 先拒绝结构非法的源目录项。
  CO_RETURN_ON_ERROR(source.valid());
  // 从源名称核实所属节点，避免扫描任意目录。
  const auto node = owner(source.name);
  // 页大小必须非零，源必须是回收根下有有效节点号的非树根目录。
  if (!limit || !node || !*node || source.parent != InodeId::gcRoot() || !source.isDirectory() ||
      source.id.isTreeRoot()) {
    co_return makeError(StatusCode::kInvalidArg, "invalid legacy GC source directory or scan limit");
  }
  // 空名称生成该目录全部子项共有的键前缀。
  const auto prefix = DirEntry::packKey(source.id, "");
  // 续读位置必须属于同一目录，否则可能漏读或跨目录搬移。
  if (!after.empty() && !after.starts_with(prefix)) {
    co_return makeError(StatusCode::kInvalidArg, "legacy GC cursor does not belong to the selected directory");
  }
  // 用前缀的排他上界截住相邻目录。
  const auto end = kv::TransactionHelper::prefixListEndKey(prefix);
  // 将条数限制到范围读接口能表示的正整数。
  const auto count = static_cast<int32_t>(std::min<size_t>(limit, std::numeric_limits<int32_t>::max()));
  // 首次包含前缀，续页排除上一页末键，普通范围读参与冲突检测。
  auto page =
      co_await txn.getRange({after.empty() ? std::string_view(prefix) : after, after.empty()}, {end, false}, count);
  CO_RETURN_ON_ERROR(page);
  // 空页却声称还有数据会让游标停滞，超量返回会突破调用者预算。
  if ((page->kvs.empty() && page->hasMore) || page->kvs.size() > size_t(count)) {
    co_return makeError(MetaCode::kInconsistent, "invalid legacy GC scan page");
  }
  // 原样交还键值和后续页标记，短页也可能未到末尾。
  co_return std::move(*page);
}

// 将先前发现的目录身份与搬移事务中的实际名称绑定对照。
CoTryTask<flat::NodeId> GcLegacyQueues::checkIdentity(IReadWriteTransaction &txn, const DirEntry &expected) {
  // 调用者给出的目录项先按自身约束校验。
  CO_RETURN_ON_ERROR(expected.valid());
  // 提取节点供搬移检查源和目标是否重叠。
  const auto node = owner(expected.name);
  // 限定为回收根直属的有效旧队列，拒绝树根和非目录项。
  if (!node || !*node || expected.parent != InodeId::gcRoot() || !expected.isDirectory() || expected.id.isTreeRoot()) {
    co_return makeError(StatusCode::kInvalidArg, "invalid legacy GC directory");
  }
  // 不提供分配器，确保被并发删除的目录不会在复查时复活。
  auto current = co_await open(txn, expected.name);
  CO_RETURN_ON_ERROR(current);
  // 同名但编号变化说明先前的目录句柄已失效。
  if (current->id != expected.id) {
    co_return makeError(MetaCode::kInconsistent,
                        fmt::format("legacy GC directory {} changed during migration", expected.name));
  }
  // 只有名称和编号仍匹配时才接受该节点身份。
  co_return *node;
}

// 在旧目录之间迁移原始记录，保留被引用的 inode 和原任务名。
CoTryTask<size_t> GcLegacyQueues::move(IReadWriteTransaction &txn,
                                       const DirEntry &source,
                                       std::span<const DirEntry> targets,
                                       size_t limit,
                                       size_t targetOffset) {
  // 没有轮转目标或请求零条时拒绝执行，避免与已搬空混淆。
  if (targets.empty() || !limit)
    co_return makeError(StatusCode::kInvalidArg, "invalid legacy GC move targets or limit");
  // 在真正读页的事务中重新确认源目录仍存在。
  auto sourceNode = co_await checkIdentity(txn, source);
  CO_RETURN_ON_ERROR(sourceNode);
  // 两个去重集合都先放入源，禁止搬回原节点或同一目录。
  std::set<flat::NodeId> nodes{*sourceNode};
  // 目录编号另行去重，防止不同名字实际指向同一处。
  std::set<InodeId> directories{source.id};
  // 逐个核实所有目标，通过后才开始修改任务键。
  for (const auto &target : targets) {
    // 每个目标都要复查持久化绑定，不能只信先前打开的结果。
    auto node = co_await checkIdentity(txn, target);
    CO_RETURN_ON_ERROR(node);
    // 同一节点的不同分片也不能同时作为目标。
    if (!nodes.insert(*node).second || !directories.insert(target.id).second) {
      co_return makeError(StatusCode::kInvalidArg, "legacy GC move queues must have distinct owners and inodes");
    }
  }

  // 保存源父目录前缀，后面仅截取原始名称字节。
  const auto prefix = DirEntry::packKey(source.id, "");
  // 每次重新取队首，前次提交已清掉搬走的记录。
  auto page = co_await listRaw(txn, source, std::min(limit, GcQueues::kMoveBatchSize));
  CO_RETURN_ON_ERROR(page);
  // 从调用者累计偏移恢复轮转位置，条数和字节预算按本页重算。
  size_t moved = 0, bytes = 0, targetIndex = targetOffset % targets.size();
  // 按键顺序搬到页尾或本事务字节预算耗尽。
  for (const auto &record : page->kvs) {
    // 截取名称前验证键确实落在源目录下。
    if (!record.key.starts_with(prefix)) {
      co_return makeError(MetaCode::kInconsistent, "invalid legacy GC move task prefix");
    }
    // 估算源键、目标键、值和额外事务开销。
    const auto size = 2 * record.key.size() + record.value.size() + 128;
    // 放不下下一项时只交付本页已搬的前缀。
    if (size > GcQueues::kMoveBatchBytes - bytes) {
      // 首项就超限必须报错，返回零会被当成源已空。
      if (!moved) co_return makeError(StatusCode::kInvalidArg, "legacy GC task exceeds move batch byte limit");
      // 未搬项仍留在源目录，下次重新读取当时的队首。
      break;
    }
    // 只替换父目录编号，不解析旧时间戳和任务类别。
    const auto key = DirEntry::packKey(targets[targetIndex].id, record.key.substr(prefix.size()));
    // 读取目标键也使并发创建会与当前搬移冲突。
    auto existing = co_await txn.get(key);
    CO_RETURN_ON_ERROR(existing);
    // 同名目标存在时整批报错，禁止覆盖另一条回收任务。
    if (*existing) {
      co_return makeError(MetaCode::kExists,
                          fmt::format("legacy GC destination key {} already exists", folly::hexlify(key)));
    }
    // 复制原值，保留任务引用及旧版附加信息。
    CO_RETURN_ON_ERROR(co_await txn.set(key, record.value));
    // 将清源和写目标放在同一事务中，防止提交后两边各留一份。
    CO_RETURN_ON_ERROR(co_await txn.clear(record.key));
    // 只把完成两项变更的记录计入预算。
    bytes += size;
    // 返回值统计任务条数，与涉及的数据块数无关。
    ++moved;
    // 每成功搬一条才切换目标，到末尾后回到第一个。
    if (++targetIndex == targets.size()) targetIndex = 0;
  }
  // 调用方确认提交后才能据此推进下一批的偏移。
  co_return moved;
}

// 注册周期迁移任务，让旧版本迟到的写入也有机会被发现。
void GcLegacyQueues::start(CPUExecutorGroup &executor) {
  // 独立持有迁移调度器，便于管理器先停迁移再停新队列。
  runner_ = std::make_unique<BackgroundRunner>(executor);
  // 这条调度循环等整轮迁移返回后，才会再次发现旧目录。
  runner_->start(
      "GcLegacyMigrate",
      [this]() -> CoTask<void> {
        // 关闭回收时跳过本轮，保留周期调度。
        if (!manager_.config_.gc().enable()) co_return;
        // 等本轮发现和逐页迁移结束，再按错误类别决定日志级别。
        auto result = co_await migrate();
        // Corrupt metadata is already reported as DFATAL at the discovery/migration boundary.
        // 损坏已在下层报告，此处只补记普通失败。
        XLOGF_IF(ERR, !result && !isCorruption(result.error()), "GC legacy migration failed: {}", result.error());
      },
      // 调度器按两轮开始时间计算三十秒间隔。
      [] { return 30_s; });
}

// 在管理器销毁所借对象前同步等候迁移回调退出。
void GcLegacyQueues::stopAndJoin() {
  // 未启动时可直接跳过，已启动则等调度器释放捕获的引用。
  if (runner_) folly::coro::blockingWait(runner_->stopAll());
  // 清空所有权，使重复停止无需再次等待。
  runner_.reset();
}

// 逐页浏览回收根，只保留本节点负责的旧目录。
CoTryTask<std::vector<DirEntry>> GcLegacyQueues::discover() {
  std::vector<DirEntry> directories;
  // 用上页末项的名称续读，首轮从空名称开始。
  std::string cursor;
  // 本轮发现沿用同一页大小。
  const auto limit = manager_.config_.gc().scan_batch();
  // 每次换页前检查停机和动态开关，避免继续发起新读。
  while (!manager_.stop_ && manager_.config_.gc().enable()) {
    // 每页独立建立快照，跨页可能看到不同版本。
    auto txn = manager_.kvEngine_->createReadonlyTransaction();
    // 仅列根下目录项，具体目录身份留到写事务复核。
    auto page = co_await DirEntryList::snapshotLoad(*txn, InodeId::gcRoot(), cursor, limit);
    // 读到损坏时记录出错的根和续读位置。
    XLOGF_IF(DFATAL,
             !page && isCorruption(page.error()),
             "GC legacy discovery found corrupt metadata under {} after {}: {}",
             InodeId::gcRoot(),
             cursor,
             page.error());
    // 任一页失败都不把不完整的发现结果交给迁移循环。
    CO_RETURN_ON_ERROR(page);
    // 空页没有可用的下一个游标。
    if (page->entries.empty()) break;
    // 移走本页条目前先复制末项名称。
    cursor = page->entries.back().name;
    // 只按目录名判定归属，不因其他节点离群而接管其队列。
    for (auto &entry : page->entries) {
      // Only migrate this node's directories, including historical shard 0. Ownership is not
      // inferred from routing information when a node has left the cluster.
      // 无分片后缀和分片号为零的旧目录都参与匹配。
      auto node = owner(entry.name);
      // 只移交本节点匹配项，其他节点的记录原样留在库中。
      if (node && *node == manager_.nodeId_) directories.push_back(std::move(entry));
    }
    // 已到快照末尾就省去下一次空读。
    if (!page->more) break;
  }
  co_return directories;
}

// 按轮次在旧目录间分配迁移机会，单个目录失败不阻塞其余目录。
CoTryTask<void> GcLegacyQueues::migrate() {
  // 每次周期重新发现，能再次看到上轮失败或后来写入的目录。
  auto directories = co_await discover();
  CO_RETURN_ON_ERROR(directories);
  // Keep draining while work remains, one page per directory per round. Drained or failed
  // directories leave this run; the next periodic discovery picks up late writes by old binaries.
  // 只要仍有未读完的目录就继续下一轮。
  while (!directories->empty()) {
    // 每轮每个目录最多推进一页，迭代位置由处理结果决定。
    for (auto it = directories->begin(); it != directories->end();) {
      // 停机或禁用时结束整轮，已提交的页面无需回滚。
      if (manager_.stop_ || !manager_.config_.gc().enable()) co_return Void{};
      // 等这一页事务结束再判断目录是否保留。
      auto result = co_await migrateDirectory(*it);
      // 普通错误在这里带上目录名，损坏由页事务边界报告。
      if (!result && !isCorruption(result.error())) {
        XLOGF(ERR, "GC legacy migration of {} failed: {}", it->name, result.error());
      }
      // 单目录错误不向上传播，和已读完的目录一样等下次周期发现。
      if (!result || *result) {
        // 仅移除内存候选，不删除旧队列目录本身。
        it = directories->erase(it);
      // 页内预算用尽或仍有下一页时，当前目录还需继续迁移。
      } else {
        // 未读完的目录留给下一轮，先让其他分片推进。
        ++it;
      }
    }
  }
  co_return Void{};
}

// 每次事务尝试从旧目录队首取一页，首项允许超出字节预算，其余项按剩余额度迁移。
CoTryTask<bool> GcLegacyQueues::migrateDirectory(const DirEntry &dir) {
  // Task names are opaque keys. Restart the delay in the new entry queue, including legacy batch
  // directories; their previous timestamp and lane are irrelevant.
  // 若上次提交已生效但回执丢失，重试会从剩余任务继续，不按旧页副本重复入队。
  auto result = co_await manager_.runReadWrite([&](IReadWriteTransaction &txn) -> CoTryTask<bool> {
    // Discovery supplied persisted metadata, not a caller-provided CLI argument.
    // 发现阶段读到的非法项属于持久化数据异常。
    CO_RETURN_ON_ERROR(validatePersistedEntry(dir));
    // 再次解析名称，区分损坏记录与外部参数错误。
    const auto node = owner(dir.name);
    // 迁移前要求有效节点、正确父目录及普通子目录身份。
    if (!node || !*node || dir.parent != InodeId::gcRoot() || !dir.isDirectory() || dir.id.isTreeRoot()) {
      co_return makeError(MetaCode::kInconsistent, "invalid persisted legacy GC directory");
    }
    // Recheck discovery in this transaction, including conflicts against replacement or unlink.
    // 用冲突读防止发现后发生的删除或同名替换被忽略。
    CO_RETURN_ON_ERROR(co_await checkIdentity(txn, dir));
    // One bounded transaction per page; a drained directory waits for the next discovery.
    // 从首项开始，条数同时受扫描和转移批量上限约束。
    auto page = co_await DirEntryList::snapshotLoad(
        txn,
        dir.id,
        "",
        std::min<size_t>(manager_.config_.gc().scan_batch(), manager_.config_.gc().transfer_batch_size()));
    CO_RETURN_ON_ERROR(page);
    // 空目录本轮已完成，后续新增项由周期发现接手。
    if (page->entries.empty()) co_return true;
    // 条数用于识别首项，字节数约束单次事务规模。
    size_t migrated = 0, bytes = 0;
    // 按页内顺序转换，遇到损坏直接让整页事务失败。
    for (const auto &entry : page->entries) {
      // The snapshot already read this key at this transaction's version.
      // 为快照读出的任务键补读冲突，旧消费者或搬移事务先清掉它时本次提交会冲突。
      CO_RETURN_ON_ERROR(co_await entry.addIntoReadConflict(txn));
      // 在解引用 inode 前校验旧任务的目录项。
      CO_RETURN_ON_ERROR(validatePersistedEntry(entry));
      // V1 removed the task entry and inode atomically. A dangling task is corruption, not
      // an ambiguous commit: preserve it for repair instead of inventing an executable task.
      // 加载实际 inode 决定新队列类别，缺失或类型不匹配时保留原任务。
      auto inode = co_await entry.loadInode(txn);
      CO_RETURN_ON_ERROR(inode);
      // Account for source/target values and conflict keys; large recorded paths must not
      // turn a raised record limit into an oversized transaction. One record always advances.
      // 把目录项、inode 和键值改写开销计入本次估算。
      const auto size = 2 * entry.packKey().size() + 2 * serde::serialize(entry.data()).size() +
                        inode->packKey().size() + serde::serialize(inode->data()).size() + 256;
      // 首项允许超预算，后续项只在剩余额度足够时继续。
      if (migrated && size > GcConfig::kMaxTransferBatchBytes - std::min(bytes, GcConfig::kMaxTransferBatchBytes)) {
        // 返回未读完并允许提交前面已转换的任务。
        co_return false;
      }
      // 只累计本轮准备转入新队列的记录开销。
      bytes += size;
      // 之后的记录开始受剩余字节数限制。
      ++migrated;
      // Older directory tasks recorded no user: fall back to the owner of the removed inode.
      // 仅普通目录会保存删除者和路径，旧项缺少这组信息时用 inode 属主和空路径。
      auto info = entry.gcInfo.value_or(GcInfo{inode->acl.uid, Path()});
      // 由新入口按当前时间重新计时，不沿用旧名称中的时间。
      CO_RETURN_ON_ERROR(co_await queues_.add(txn, *inode, std::move(info)));
      // 新任务和旧目录项的清除一起提交，保留 inode 供后续回收。
      CO_RETURN_ON_ERROR(co_await txn.clear(entry.packKey()));
    }
    // 本页全部转换后以底层分页标志判断是否继续。
    co_return !page->more;
  });
  // Dentry/inode inconsistencies and undecodable metadata are bugs, not ordinary storage
  // failures. Preserve the whole page for repair; do not skip a damaged task and continue.
  // 事务失败且涉及损坏时记录目录身份，留待修复后重新发现。
  XLOGF_IF(DFATAL,
           !result && isCorruption(result.error()),
           "GC legacy migration found corrupt metadata in {} (inode {}): {}",
           dir.name,
           dir.id,
           result.error());
  // 将读完、尚有余项或事务错误交给外层轮转循环。
  co_return result;
}

}  // namespace hf3fs::meta::server
