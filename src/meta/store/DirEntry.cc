#include "meta/store/DirEntry.h"

#include <algorithm>
#include <boost/core/ignore_unused.hpp>
#include <cassert>
#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/Likely.h>
#include <folly/experimental/coro/Collect.h>
#include <folly/experimental/coro/CurrentExecutor.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <limits>
#include <linux/limits.h>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Result.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "meta/store/Inode.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {
namespace {
// 目录项使用独立键前缀，避免与同一编号下的节点记录混在一起。
constexpr auto prefix = kv::KeyPrefix::Dentry;
// 点查按尝试次数统计，缺键和失败也会计入。
monitor::CountRecorder entryLoads("meta_server.dir_entry_load");
// loadImpl 在解码前统计整批键值数，直接调用 snapshotLoadRaw 的读取不经过此计数点。
monitor::CountRecorder scannedEntries("meta_server.dir_entry_scan_entries");

// 检查名称能否作为单个真实目录项持久化，长度限制另行处理。
bool checkName(std::string_view name) {
  // 排除空名称、两个虚拟目录名和包含路径分隔符的多级名称。
  return !name.empty() && name != "." && name != ".." && std::find(name.begin(), name.end(), '/') == name.end();
}
}  // namespace

/** DirEntry */
// 按父目录聚集名称键，使同一目录的全部子项落在连续的键区间。
std::string DirEntry::packKey(InodeId parent, std::string_view name) {
  // 使用独立缓冲区持有编码结果，返回后不依赖传入的名称视图。
  String buf;
  // 按两段固定字段和原始名称长度预留空间，名称没有额外长度头。
  buf.reserve(sizeof(prefix) + sizeof(InodeId::Key) + name.size());
  // 将各字段按约定顺序写入同一键缓冲区。
  Serializer ser{buf};
  // 先标识目录项键空间，范围扫描据此隔离其他元数据。
  ser.put(prefix);
  // 父编号占八字节，按小端序编码，同一父目录的名称共享此前缀。
  ser.put(parent.packKey());
  // 原样追加名字节，使键的后缀顺序与名称字节顺序一致。
  ser.putRaw(name.data(), name.size());

  // 返回拥有完整键字节的字符串，空名称时得到目录前缀。
  return buf;
}

// 从对象的当前位置构造键，目标编号不参与名称定位。
std::string DirEntry::packKey() const { return packKey(parent, name); }

// 按固定头部和剩余名称拆键，逐步填充当前对象。
Result<Void> DirEntry::unpackKey(const std::string_view key) {
  // todo: log more data
  // 在传入键的视图上顺序解码，不修改底层键值。
  Deserializer des(key);
  // 先读键空间标识，后面的固定字段依赖其占用长度。
  auto p = des.get<kv::KeyPrefix>();
  // 键过短时立即返回解码错误，避免错位读取父编号。
  RETURN_ON_ERROR(p);
  // 调试构建断言调用方已将输入限定在目录项键空间。
  assert(p.value() == prefix);
  // 使用与写入端一致的固定键类型，确定名称起点。
  auto parentKey = des.get<InodeId::Key>();
  // 父编号不完整时不能继续解释后缀。
  RETURN_ON_ERROR(parentKey);
  // 将键编码还原为所在目录编号，目标编号另从值中取得。
  parent = InodeId::unpackKey(parentKey.value());
  // 头部之后的全部字节都属于名称，无需再读长度。
  auto nameRes = des.getRawUntilEnd();
  // 后缀读取出错时不把部分名称交给调用者。
  RETURN_ON_ERROR(nameRes);
  // 将名称复制到对象中，使其不再依赖范围读缓冲区。
  name = *nameRes;

  // 这里只恢复了键字段，完整目录项还需要解码对应值。
  return Void();
}

// 将范围读或缓存中的一对原始键值还原为独立目录项。
Result<DirEntry> DirEntry::newUnpacked(const std::string_view key, const std::string_view value) {
  // 先在局部对象中组装，两部分都成功后才交给调用者。
  DirEntry entry;
  // 键解析失败时无法可靠确定父目录和名称，按原始键报告损坏。
  if (auto result = entry.unpackKey(key); result.hasError()) {
    // 二进制键用十六进制展示，保留不可打印的编号字节。
    auto formattedKey =
        fmt::format("{:02x}", fmt::join((uint8_t *)key.data(), (uint8_t *)key.data() + key.length(), ","));
    XLOGF(CRITICAL,
          "Failed to deserialize dirEntry key {}, error {}, data corruption!!!",
          formattedKey,
          result.error());
    // 将底层键解码失败统一映射为数据损坏，并附上出错键。
    return makeError(StatusCode::kDataCorruption, fmt::format("deserialize dirEntry key {} failed", formattedKey));
  }
  // 只向数据基类解码目标信息，保留已从键恢复的父编号和名称。
  if (auto des = serde::deserialize(entry.data(), value); des.hasError()) {
    XLOGF(CRITICAL,
          "Failed to deserialize dirEntry {}/{}, {}, data corruption!!!",
          entry.parent,
          entry.name,
          des.error());
    // 值损坏不能降级为名称缺失，否则创建方可能误判为空位。
    return makeError(StatusCode::kDataCorruption);
  }
  // 两部分都可解码时移交完整目录项。
  return std::move(entry);
}

// 在点查和条件读取前按字节数检查单个名称。
Result<Void> DirEntry::validateName(std::string_view name) {
  // 恰好等于系统上限仍可使用，多字节字符按实际字节数计。
  if (name.size() > NAME_MAX) {
    XLOGF(DBG, "length of name {} > {}", name, NAME_MAX);
    // 错误消息带原名称和字节上限，点查在构造键之前终止。
    return makeError(MetaCode::kNameTooLong, fmt::format("{} > {}", name, NAME_MAX));
  }
  // 长度合格不代表可以写入，保留名称由写入路径拒绝。
  return Void{};
}

// 在同一套点查解码逻辑中选择快照读或普通读。
template <const bool SNAPSHOT>
CoTryTask<std::optional<DirEntry>> DirEntry::loadImpl(IReadOnlyTransaction &txn,
                                                      InodeId parent,
                                                      std::string_view name) {
  // 在校验前记录尝试，因名称超长而退出也计入点查量。
  entryLoads.addSample(1);  // Point-load attempts, separate from range results.
  // 按父目录累计热点访问，缺键查询同样占一次。
  TopK::entries().add(parent, 1);

  // 快照读不自动增加读冲突，普通读让事务跟踪该名称。
  auto func = SNAPSHOT ? &IReadOnlyTransaction::snapshotGet : &IReadOnlyTransaction::get;
  // 名称超长时在分配完整键和请求存储之前返回。
  CO_RETURN_ON_ERROR(validateName(name));
  // 等待本次点查完成，正常缺键与事务失败分开表示。
  auto result = co_await (txn.*func)(packKey(parent, name));
  // 事务错误不能解释成可用于创建的空名称。
  if (result.hasError()) {
    XLOGF(ERR, "Failed to load dirEntry {}/{}, error {}", parent, name, result.error());
    // 保留底层错误交给外层操作决定是否重试。
    CO_RETURN_ERROR(result);
  }
  // 仅当键存在时解码其值，空可选值无需构造目录项。
  if (auto &value = *result; value.has_value()) {
    // 查询参数已给出键字段，复制名称后只需从值恢复目标信息。
    DirEntry entry(parent, std::string(name), {});
#ifndef NDEBUG
    // 调试构建记下快照来源，约束后续直接写回或删除。
    entry.snapshotLoaded_ = SNAPSHOT;
#endif
    // 将值解码到目标数据部分，避免覆盖已知的查找位置。
    if (auto des = serde::deserialize(entry.data(), *value); des.hasError()) {
      XLOGF(CRITICAL, "Failed to deserialize dirEntry {}/{}, {}, data corruption!!", parent, name, des.error());
      // 已存在却无法解码的记录按损坏返回，禁止当作未命中。
      co_return makeError(StatusCode::kDataCorruption);
    }
    // 将持有名称和目标信息的对象移入成功结果。
    co_return std::move(entry);
  } else {
    // 正常缺键返回空值，让路径解析区分末项缺失和中间缺失。
    co_return std::nullopt;
  }
}

// 为逐级解析提供不自动登记名称冲突的点查。
CoTryTask<std::optional<DirEntry>> DirEntry::snapshotLoad(IReadOnlyTransaction &txn,
                                                          InodeId parent,
                                                          std::string_view name) {
  // 选择快照分支并直接交还任务，由上层等待完成。
  return loadImpl<true>(txn, parent, name);
}

// 为依赖该名称的事务提供普通点查。
CoTryTask<std::optional<DirEntry>> DirEntry::load(IReadOnlyTransaction &txn, InodeId parent, std::string_view name) {
  // 选择普通读取，同时沿用与快照读相同的缺键和损坏语义。
  return loadImpl<false>(txn, parent, name);
}

// 校验目录映射后将写入交给外层事务，节点本身须另行保存。
CoTryTask<void> DirEntry::store(IReadWriteTransaction &txn) const {
  // 未跟踪元数据变更的事务会记下拒写状态，即使调用方忽略错误，本轮也无法提交。
  CO_RETURN_ON_ERROR(txn.checkMetadataWrite());
  // 调试时要求快照取得的对象已显式登记读冲突。
  assert(!snapshotLoaded_);
  // 保留名称或多级路径到达持久化入口说明上层构造有误。
  if (UNLIKELY(!checkName(name))) {
    XLOGF(DFATAL, "DirEntry name {} is invalid, should never happen!!!", name);
    // 按内部错误拒绝非法映射，避免写出与路径解析规则矛盾的键。
    co_return makeError(MetaCode::kFoundBug, fmt::format("Invalid DirEntry name {}!", name));
  }
  // 新建项可能未经过点查，写入前仍需独立检查字节上限。
  if (UNLIKELY(name.size() > NAME_MAX)) {
    // 超长名称用专门的元数据错误返回给请求方。
    co_return makeError(MetaCode::kNameTooLong, fmt::format("name {} len > {}", name, NAME_MAX));
  }
  // 文件系统根和回收根都不能成为普通名称指向的子节点。
  if (UNLIKELY(id.isTreeRoot())) {
    XLOGF(DFATAL, "DirEntry {} points to tree root, should never happen!!!", *this);
    // 拒绝给树根写入普通父子关系。
    co_return makeError(MetaCode::kFoundBug, fmt::format("DirEntry {} points to tree root", *this));
  }

  // 以当前父目录和名称决定被创建或覆盖的键。
  auto key = packKey();
  // 仅序列化目标数据，父编号和名称已编码在键里。
  auto value = serde::serialize(data());
  // 等待事务接受这对键值，此处不会提交整笔元数据操作。
  if (auto result = co_await txn.set(key, value); result.hasError()) {
    XLOGF(ERR, "Failed to store dirEntry {}, error {}", *this, result.error());
    // 写入失败交给外层收尾，不把未完成的映射报告为成功。
    co_return result;
  }
  XLOGF(DBG, "DirEntry store {}/{}, {}", parent, name, id);
  // 成功仅表示本次设置完成，最终可见性取决于外层提交。
  co_return Void{};
}

// 删除指定名称的映射，不在这里修改目标链接数或回收节点。
CoTryTask<void> DirEntry::remove(IReadWriteTransaction &txn, bool ignoreSnapshotCheck) const {
  // 清除目录键同样需要能跟踪元数据变更的事务。
  CO_RETURN_ON_ERROR(txn.checkMetadataWrite());
  // 显式豁免只跳过调试断言，不会自动补上名称读冲突。
  assert(!snapshotLoaded_ || ignoreSnapshotCheck);
  // 发布构建去掉断言后该参数不参与实际清除操作。
  boost::ignore_unused(ignoreSnapshotCheck);
  // 拒绝空名、虚拟目录名和含分隔符的名称，避免误删非普通项。
  if (UNLIKELY(!checkName(name))) {
    XLOGF(DFATAL, "DirEntry name {} is invalid, should never happen!!!", name);
    // 删除入口把非法名称报告为参数错误，不发出清除请求。
    co_return makeError(StatusCode::kInvalidArg, fmt::format("Invalid DirEntry name {}!", name));
  }
  XLOGF(DBG, "Remove direntry {}/{}", parent, name);
  // 只清除当前名称键，其他硬链接仍有各自的映射。
  co_return co_await txn.clear(packKey());
}

// 按目录项是否为虚拟名称解释目标节点缺失的含义。
static inline Result<Inode> checkInodeExists(const DirEntry &entry, std::optional<Inode> result) {
  // 成功读到目标时继续交给类型校验。
  if (result.has_value()) {
    // 移交已解出的节点，避免后续校验再次读取。
    return std::move(result.value());
  // 单点和双点由解析器合成，没有持久目录项能证明节点仍存在。
  } else if (entry.name == "." || entry.name == "..") {
    // this is a fake dirEntry, so inode may not exists
    XLOGF(DBG, "Inode of entry {} doesn't exist", entry);
    // 虚拟项所指节点消失按普通未找到返回。
    return makeError(MetaCode::kNotFound);
  }
  // 真实目录项仍存在却缺少对应节点，保留出错映射供定位。
  auto msg = fmt::format("DirEntry {} exists, but Inode not found", entry);
  XLOGF(CRITICAL, "Metadata inconsistent: {}!!!", msg);
  // 报告元数据不一致，不能把悬空记录当作可用空位。
  return makeError(MetaCode::kInconsistent, std::move(msg));
}

// 校验目录项声明的类型是否与节点实际保存的类型一致。
static inline Result<Inode> checkInodeType(const DirEntry &entry, Inode inode) {
  // 类型不同会使调用者按错误的节点结构读取内容。
  if (UNLIKELY(inode.getType() != entry.type)) {
    // 同时保留父目录、名称、目标编号和两种类型，便于核对损坏位置。
    auto msg = fmt::format("DirEntry {}/{} -> {} found, but InodeType mismatch {} != {}",
                           entry.parent,
                           entry.name,
                           entry.id,
                           magic_enum::enum_name(inode.getType()),
                           magic_enum::enum_name(entry.type));
    XLOGF(CRITICAL, "Metadata inconsistent: {}!!!", msg);
    // 类型冲突按元数据不一致上送，不交还错误类型的节点。
    return makeError(MetaCode::kInconsistent, std::move(msg));
  }
  // 只有类型一致时才把节点交给目录遍历或列表消费者。
  return std::move(inode);
}

// 通过读取函数选择事务语义，并串联存在性与类型检查。
template <typename Txn, CoTryTask<std::optional<Inode>> (*LoadFunc)(Txn &, InodeId id)>
static CoTryTask<Inode> loadInodeFromDirEntry(Txn &txn, const DirEntry &entry) {
  // 按目录项的目标编号等待节点读取，读取错误会跳过后续成功回调。
  co_return (co_await (*LoadFunc)(txn, entry.id))
      // 先解释可选节点的空值，回调只在当前结果链中借用目录项。
      .then([&entry](std::optional<Inode> inode) { return checkInodeExists(entry, std::move(inode)); })
      // 仅对确实存在的节点比较类型，保留前一步的缺失错误。
      .then([&entry](Inode inode) { return checkInodeType(entry, std::move(inode)); });
}

// 在普通读路径中把目标节点也纳入事务读取。
CoTryTask<Inode> DirEntry::loadInode(IReadOnlyTransaction &txn) const {
  // 用普通节点查询实例化共享校验流程，目录项需存活到任务完成。
  return loadInodeFromDirEntry<IReadOnlyTransaction, &Inode::load>(txn, *this);
}

// 在解析或快照列目录时补取目标节点并检查一致性。
CoTryTask<Inode> DirEntry::snapshotLoadInode(IReadOnlyTransaction &txn) const {
  // 选择快照查询，依赖该节点做写决策时仍需另行登记冲突。
  return loadInodeFromDirEntry<IReadOnlyTransaction, &Inode::snapshotLoad>(txn, *this);
}

/** DirEntryList */
// 按每个缓存页的目录项数向上取整，供 ListOp 和 MetaCache 计算扫描上限。
int32_t DirEntryList::alignLimit(int32_t limit, size_t pageSize) {
  // 结果须能放进范围读接口的有符号条数参数。
  const auto maximum = size_t(std::numeric_limits<int32_t>::max());
  // 将页大小限制在一到协议上限之间，避免对零取余。
  const auto page = std::clamp(pageSize, size_t(1), maximum);
  // 先补默认值再将请求提示截到四千零九十六，对齐后仍可能超过该数。
  const auto normalized = size_t(std::min(normalizeLimit(limit), 4096));
  // 只补到下一个整页边界，已对齐时不额外加页，溢出协议范围则截断。
  return int32_t(std::min(maximum, normalized + (page - normalized % page) % page));
}

// 在同一事务快照内连续取批，拼成一页严格递增的原始目录键值。
CoTryTask<IReadOnlyTransaction::GetRangeResult> DirEntryList::snapshotLoadRaw(IReadOnlyTransaction &txn,
                                                                              IReadOnlyTransaction::KeySelector begin,
                                                                              IReadOnlyTransaction::KeySelector end,
                                                                              int32_t limit) {
  // 将非正条数转换成默认批量，确保首次读取有正额度。
  limit = normalizeLimit(limit);
  // 累积结果从空开始，首次有效响应会替换初始续读标志。
  IReadOnlyTransaction::GetRangeResult result({}, true);
  // 单独持有下一轮起始键，选择器只借用其中的字节。
  String cursor;
  // 每轮仅请求尚缺的条数，直到填满或底层报告区间结束。
  while (true) {
    // 用已收集的实际条数扣减额度，短批次不浪费剩余空间。
    const auto remaining = limit - int32_t(result.kvs.size());
    // 沿用原右边界和事务快照，从当前游标继续扫描。
    auto page = co_await txn.snapshotGetRange(begin, end, remaining);
    // 任一批失败就丢弃已拼接的前缀，ListOp 若获准重试会从请求的 prev 重新取页。
    CO_RETURN_ON_ERROR(page);
    // 空批却声称可继续会使游标停滞，超额返回则破坏页大小约定。
    if ((page->kvs.empty() && page->hasMore) || page->kvs.size() > size_t(remaining))
      // 拒绝无法安全拼接的批次并报告数据损坏。
      co_return makeError(StatusCode::kDataCorruption, "invalid directory listing page size");
    // 仅对非空批次检查首尾边界和内部顺序。
    if (!page->kvs.empty()) {
      // 首键必须遵守本轮起点的开闭规则，续读时不能重复上一批末键。
      const auto &first = page->kvs.front().key;
      // 末键受原始区间上界约束，不能跨出请求目录。
      const auto &last = page->kvs.back().key;
      // 同时验证左右端点和相邻键顺序，避免重复、越界或逆序的结果进入缓存。
      if (first < begin.key || (first == begin.key && !begin.inclusive) || last > end.key ||
          (last == end.key && !end.inclusive) ||
          // 逐对比较相邻键，找到第一对不满足严格递增的记录即停止。
          std::adjacent_find(page->kvs.begin(), page->kvs.end(), [](const auto &left, const auto &right) {
            // 重复键和逆序键都会破坏按末键续读的前提。
            return left.key >= right.key;
          }) != page->kvs.end())
        // 边界或顺序异常时整页失败，不发布已拼接的前缀。
        co_return makeError(StatusCode::kDataCorruption, "invalid key order in directory listing");
    }
    // 第一批可直接接管底层结果，后续批次才需要追加。
    if (result.kvs.empty()) {
      // 一并移入键值数组和该批是否还有后续的标志。
      result = std::move(*page);
    } else {
      // 拼接后能否继续取决于最新一批，不能沿用上一批的标志。
      result.hasMore = page->hasMore;
      // 将本批键值按原序移到累积数组尾部。
      result.kvs.insert(result.kvs.end(),
                        std::make_move_iterator(page->kvs.begin()),
                        std::make_move_iterator(page->kvs.end()));
    }
    // 区间耗尽允许返回短页，达到条数上限则保留续读标志供下一页使用。
    if (!result.hasMore || result.kvs.size() == size_t(limit)) co_return result;
    // Keep the next selector independent of vector reallocations.
    // 复制末键，使后续数组扩容不会使选择器引用失效。
    cursor = result.kvs.back().key;
    // 下轮从末键之后开始，避免跨批重复同一目录项。
    begin = {cursor, false};
  }
}

// 按指定读取模式扫描目录，解码后按需并发补齐同序节点。
template <const bool SNAPSHOT>
CoTryTask<DirEntryList> DirEntryList::loadImpl(IReadOnlyTransaction &txn,
                                               InodeId parent,
                                               IReadOnlyTransaction::KeySelector begin,
                                               IReadOnlyTransaction::KeySelector end,
                                               int32_t limit,
                                               bool loadInodes,
                                               size_t loadInodesConcurrent,
                                               bool fillPage) {
  // 范围读取与稍后的节点查询共用同一快照模式。
  auto func = SNAPSHOT ? &IReadOnlyTransaction::snapshotGetRange : &IReadOnlyTransaction::getRange;
  // 只有要求补页的快照读会循环取批，其他路径保留底层单批边界。
  auto result = co_await (SNAPSHOT && fillPage ? snapshotLoadRaw(txn, begin, end, limit)
                                               : (txn.*func)(begin, end, normalizeLimit(limit)));
  // 范围读取失败时不解码也不启动节点任务。
  CO_RETURN_ON_ERROR(result);
  // 这里的 more 描述原始键区间，ListOp 过滤客户端不支持的特殊节点后才确定响应标志。
  bool more = result->hasMore;

  // 按实际扫描条目计数，后续解码失败也已经产生扫描开销。
  scannedEntries.addSample(result->kvs.size());
  // 将本批访问量归入对应父目录的热点统计。
  TopK::entries().add(parent, result->kvs.size());

  // 解码后的目录项独立持有名称，后续节点任务会借用这些对象。
  std::vector<DirEntry> entries;
  // 按实际条数预留容量，避免用可能很大的请求上限分配。
  entries.reserve(result->kvs.size());
  // 按键序逐项解码，保持续读游标与节点下标的对应关系。
  for (auto &kv : result->kvs) {
    // 取出本条记录的键和值，分别提供位置和目标数据。
    const auto &[key, value] = kv.pair();
    // 从完整键值恢复目录项，不能只靠目标数据推断名称。
    auto entry = DirEntry::newUnpacked(key, value);
    // 任一项损坏就终止整页，避免跳过坏项后继续推进游标。
    CO_RETURN_ON_ERROR(entry);
    // 解码出的父编号必须与扫描目录一致，越界被视为致命错误。
    XLOGF_IF(FATAL, entry->parent != parent, "DirEntryList::load {}, get entry {}", parent, *entry);
#ifndef NDEBUG
    // 范围读也要标明快照来源，约束后续修改该项的操作。
    entry->snapshotLoaded_ = SNAPSHOT;
#endif
    // 将完整目录项移入稳定序列，所有解码结束后才启动节点查询。
    entries.push_back(std::move(entry.value()));
  }

  // 只列名称时无需为每个目标再做一次节点点查。
  if (!loadInodes) {
    // 交还目录项和续读标志，节点数组保持为空。
    co_return DirEntryList{std::move(entries), {}, more};
  }
  // 并发参数为无符号数，零表示调用者未指定批量。
  if (loadInodesConcurrent <= 0) {
    // 默认每批最多安排八个节点读取任务。
    loadInodesConcurrent = 8;
  }

  // 单独收集节点，保证第几个目录项就对应第几个节点。
  std::vector<Inode> inodes;
  // 按目录项数量预留节点位置，完整成功时两组长度相同。
  inodes.reserve(entries.size());
  // 游标始终指向尚未安排读取的第一项。
  auto iter = entries.begin();
  // 每轮串行读取一项或等待一整批完成后再安排下一批。
  while (iter != entries.end()) {
    // 配置串行或只剩最后一项时省去并发任务集合。
    if (loadInodesConcurrent == 1 || std::next(iter) == entries.end()) {
      // 按范围读模式读取并校验当前目录项指向的节点。
      auto result = co_await (SNAPSHOT ? iter->snapshotLoadInode(txn) : iter->loadInode(txn));
      XLOGF_IF(INFO, result.hasError(), "here error {}", result.error());
      // 读取或一致性检查失败时不返回节点缺位的列表。
      CO_RETURN_ON_ERROR(result);
      // 成功后按当前目录项位置追加节点。
      inodes.push_back(std::move(*result));
      // 仅在该项成功后推进串行游标。
      ++iter;
      // 回到批次入口，避免同一轮再组装一批任务。
      continue;
    }
    // 本轮任务借用同一事务和已构造完毕的目录项数组。
    std::vector<CoTryTask<Inode>> tasks;
    // 按并发上限与剩余项数的较小值为本批分配空间。
    tasks.reserve(std::min(loadInodesConcurrent, static_cast<size_t>(entries.end() - iter)));
    // 依序收集任务，达到并发上限或用完剩余目录项即停。
    while (iter != entries.end() && tasks.size() < loadInodesConcurrent) {
      // 借用数组元素，等待整批结束前不会移动目录项数组。
      auto &entry = *iter;
      // 为本批每个目标选择与范围查询一致的冲突语义。
      auto func = SNAPSHOT ? &DirEntry::snapshotLoadInode : &DirEntry::loadInode;
      // 将尚待执行的节点读取任务放入本批，保留输入顺序。
      tasks.push_back((entry.*func)(txn));
      // 已安排的项不再进入下一批，即使本批还未完成。
      iter++;
    }
    // 节点读取以 Result 返回业务错误，整批汇合后才检查错误，期间事务和目录项仍须有效。
    auto results = co_await folly::coro::collectAllRange(std::move(tasks));
    // 按任务顺序检查返回值，避免完成先后改变节点与名称的对应关系。
    for (auto &result : results) {
      XLOGF_IF(INFO, result.hasError(), "here error {}", result.error());
      // 返回按目录项顺序遇到的首个错误，丢弃已收集的节点且不启动下一批。
      CO_RETURN_ON_ERROR(result);
      // 将通过校验的节点追加到与目录项对应的位置。
      inodes.push_back(std::move(*result));
    }
  }

  // 所有节点均已就绪后，一次移交两组同序数据和续读标志。
  co_return DirEntryList{std::move(entries), std::move(inodes), more};
}

// 从上一页末名之后快照列举到本目录结束，支持跨批补页。
CoTryTask<DirEntryList> DirEntryList::snapshotLoad(IReadOnlyTransaction &txn,
                                                   InodeId parent,
                                                   std::string_view prev,
                                                   int32_t limit,
                                                   bool loadInodes,
                                                   size_t loadInodesConcurrent,
                                                   bool fillPage) {
  // prev 也可来自服务端跳过的整页隐藏项，用其末名构造排他起点。
  std::string beginKey = DirEntry::packKey(parent, prev);
  // 用空名称得到所有同目录键共享的固定前缀。
  std::string prefix = DirEntry::packKey(parent, "");
  // 计算刚好越过整个前缀区间的排他上界。
  std::string endKey = kv::TransactionHelper::prefixListEndKey(prefix);
  // 排除上页末项，首次查询传空名称时从首个真实名称开始。
  IReadOnlyTransaction::KeySelector begin{beginKey, false};
  // 排除前缀后继键，使扫描不会进入相邻目录。
  IReadOnlyTransaction::KeySelector end{endKey, false};
  // 保持边界字符串存活到快照任务结束，并透传补页和节点加载策略。
  co_return co_await loadImpl<true>(txn, parent, begin, end, limit, loadInodes, loadInodesConcurrent, fillPage);
}

// 只列两个指定名称之间的项，当前实现虽名为快照却走普通读。
CoTryTask<DirEntryList> DirEntryList::snapshotLoad(IReadOnlyTransaction &txn,
                                                   InodeId parent,
                                                   std::string_view begin,
                                                   std::string_view end,
                                                   int32_t limit,
                                                   bool loadInodes,
                                                   size_t loadInodesConcurrent) {
  // 以给定名称构造下界，限定在同一父目录内。
  std::string beginKey = DirEntry::packKey(parent, begin);
  // 上界取指定名称本身，不自动扩展到目录末尾。
  std::string endKey = DirEntry::packKey(parent, end);
  // 排除左端名称，避免重复处理起点。
  IReadOnlyTransaction::KeySelector selBegin{beginKey, false};
  // 右端名称也不计入结果，形成两端开放的区间。
  IReadOnlyTransaction::KeySelector selEnd{endKey, false};
  // 模板参数为假，范围和可选节点均使用普通读取。
  co_return co_await loadImpl<false>(txn, parent, selBegin, selEnd, limit, loadInodes, loadInodesConcurrent);
}

// 在读写事务中普通扫描上一名称之后的目录项。
CoTryTask<DirEntryList> DirEntryList::load(IReadWriteTransaction &txn,
                                           InodeId parent,
                                           std::string_view prev,
                                           int32_t limit,
                                           bool loadInodes,
                                           size_t loadInodesConcurrent) {
  // 起点包含父编号，确保不同目录的同名游标相互独立。
  std::string beginKey = DirEntry::packKey(parent, prev);
  // 取目录公共前缀，用来界定当前目录的全部合法名称。
  std::string prefix = DirEntry::packKey(parent, "");
  // 以前缀后继作为范围终点，无需猜测最大名称。
  std::string endKey = kv::TransactionHelper::prefixListEndKey(prefix);
  // 从给定名称之后续读，不重复上一批末项。
  IReadOnlyTransaction::KeySelector begin{beginKey, false};
  // 终点本身不属于该目录，必须排除。
  IReadOnlyTransaction::KeySelector end{endKey, false};
  // 使用普通范围读并按需补节点，底层短批次由调用者继续翻页。
  co_return co_await loadImpl<false>(txn, parent, begin, end, limit, loadInodes, loadInodesConcurrent);
}

// 按回收任务分配的左开右闭区间扫描，避免相邻任务重复处理边界。
CoTryTask<DirEntryList> DirEntryList::loadRange(IReadWriteTransaction &txn,
                                                InodeId parent,
                                                std::string_view lo,
                                                std::string_view hi,
                                                int32_t limit) {
  // 将已处理到的名称编码为本轮排他起点。
  auto begin = DirEntry::packKey(parent, lo);
  // 将本任务负责的最后一个名称编码为包含式终点。
  auto end = DirEntry::packKey(parent, hi);
  // 普通读覆盖右端名称且不加载节点，交由回收流程逐项处理。
  co_return co_await loadImpl<false>(txn, parent, {begin, false}, {end, true}, limit, false, 0);
}

// 以一次普通范围读判断目录是否为空，供删除和覆盖目录前检查。
CoTryTask<bool> DirEntryList::checkEmpty(IReadWriteTransaction &txn, InodeId parent) {
  // 空名称键标记该目录所有真实子项之前的位置。
  auto prefix = DirEntry::packKey(parent, "");
  // 取前缀后继封住整个目录区间，空目录也有明确的检查范围。
  auto endKey = kv::TransactionHelper::prefixListEndKey(prefix);
  // 排除前缀本身，仅探测真实子项。
  IReadWriteTransaction::KeySelector begin(prefix, false);
  // 排除相邻键空间的起点，防止把其他目录误判为本目录内容。
  IReadWriteTransaction::KeySelector end(endKey, false);
  // 普通读至多请求一条即可发现非空，并使判空依赖参与读冲突检查。
  auto result = co_await txn.getRange(begin, end, 1);
  // 查询失败不能当成空目录放行删除。
  CO_RETURN_ON_ERROR(result);

  // 只有本批无键且明确没有后续结果时才确认目录为空。
  co_return result->kvs.empty() && !result->hasMore;
}

}  // namespace hf3fs::meta::server
