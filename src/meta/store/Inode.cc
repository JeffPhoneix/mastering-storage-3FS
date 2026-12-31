#include "meta/store/Inode.h"

#include <cassert>
#include <cstddef>
#include <fmt/core.h>
#include <folly/Likely.h>
#include <folly/futures/Future.h>
#include <folly/logging/xlog.h>
#include <linux/fs.h>
#include <map>
#include <optional>
#include <string_view>
#include <utility>

#include "common/kv/ITransaction.h"
#include "common/kv/KeyPrefix.h"
#include "common/monitor/Recorder.h"
#include "common/serde/Serde.h"
#include "common/utils/Coroutine.h"
#include "common/utils/FaultInjection.h"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {
namespace {
// 统计两种点读的逻辑尝试次数，缓存直接解码不会经过这个计数器。
monitor::CountRecorder inodeLoads("meta_server.inode_load");
}  // namespace

/** Inode */
// 从已有的存储键值恢复完整节点，缓存命中路径还会另行检查可用性。
Result<Inode> Inode::newUnpacked(std::string_view key, std::string_view value) {
  // 先用局部对象承接编号和属性，避免向外暴露只解出一半的节点。
  Inode inode;
  // 编号只保存在键中，键解析失败时不能单靠属性值恢复身份。
  RETURN_ON_ERROR(inode.unpackKey(key));
  // 值只编码公共属性及具体类型的数据，解码目标排除了节点编号。
  if (auto result = serde::deserialize(inode.data(), value); result.hasError()) {
    XLOGF(CRITICAL, "Failed to deserialize inode value {}, data corruption!", result.error());
    // 向 MetaCache::tryInode 报告损坏，后者放弃候选并回到事务查询，不直接向客户端报错。
    return makeError(StatusCode::kDataCorruption);
  }
  // 交出同时拥有编号和属性的对象，不再依赖输入字节的生命周期。
  return std::move(inode);
}

// 为数据库、元数据缓存和读冲突检查生成一致的节点键。
std::string Inode::packKey(InodeId id) {
  // 节点属性使用独立前缀，避免和相同编号的目录项或会话记录混淆。
  static constexpr auto prefix = kv::KeyPrefix::Inode;
  // 先转为固定八字节的小端键，字典序首先比较编号低字节。
  auto inodeId = id.packKey();
  // 将类型前缀和编号的原始字节相连，得到可直接点查的完整键。
  return Serializer::serRawArgs(prefix, inodeId);
}

// 实例写回、清除和补读冲突均以自身编号调用同一编码入口。
std::string Inode::packKey() const { return packKey(id); }

// 从已知属于节点空间的二进制键中恢复对象编号。
Result<Void> Inode::unpackKey(std::string_view key) {
  // 暂存键空间标识，供解码后的调试断言校验。
  kv::KeyPrefix prefix;
  // 用存储格式接收编号，避免直接按本机字节序解释。
  InodeId::Key inodeId;
  // 按写入顺序拆出前缀与编号，字节解析失败时不更新对象。
  if (auto result = Deserializer::deserRawArgs(key, prefix, inodeId); result.hasError()) {
    XLOGF(CRITICAL, "Failed to deserialize inode key {}, data corruption!", result.error());
    // 结构解析失败属于存储键损坏，不能按节点缺失处理。
    return makeError(StatusCode::kDataCorruption);
  }
  // 前缀只由断言核对，调用方仍需保证键来自节点空间。
  assert(prefix == kv::KeyPrefix::Inode);
  // 将小端编号还原后赋给对象，属性仍需从值中单独取得。
  id = InodeId::unpackKey(inodeId);

  // 成功仅表示键已解析，不代表节点属性也有效。
  return Void{};
}

// 两种点读共用计数、缺失处理和属性解码，区别在于是否建立读冲突。
template <const bool SNAPSHOT>
CoTryTask<std::optional<Inode>> Inode::loadImpl(IReadOnlyTransaction &txn, InodeId id) {
  // 在发起查询前计数，重试、未命中和读取失败都占一次。
  inodeLoads.addSample(1);  // Logical attempts, including missing keys, errors and retries.
  // 按文件系统节点编号累计访问热度，便于识别频繁查询的节点。
  TopK::inodes().add(id, 1);

  // 写事务若依赖本次读取，可用普通读直接保护该键，也可在决定写入后为快照读补登记冲突。
  auto func = SNAPSHOT ? &IReadOnlyTransaction::snapshotGet : &IReadOnlyTransaction::get;
  // 等待当前事务按完整节点键取值，结果同时区分查询状态和键是否存在。
  auto result = co_await (txn.*func)(packKey(id));
  // 查询失败时保留数据库错误，交给上层判断是否重试事务。
  if (result.hasError()) {
    XLOGF(ERR, "Failed to load inode {}, error {}", id, result.error());
    // 不进入缺失分支，避免把暂时的读取故障误报为文件已删除。
    CO_RETURN_ERROR(result);
  }
  // 只有存在属性值时才构造节点，空结果留给调用方按操作语义解释。
  if (auto &value = *result; value.has_value()) {
    // 新对象只承接本次读取的数据，避免依赖事务返回的临时缓冲。
    Inode inode;
    // 点读已经知道目标编号，无需再从键反解。
    inode.id = id;
#ifndef NDEBUG
    // 调试构建记下读取方式，快照对象须补登记读冲突才能通过写回断言。
    inode.snapshotLoaded_ = SNAPSHOT;
#endif
    // 仅反序列化属性部分，保留由查询键确定的编号。
    if (auto des = serde::deserialize(inode.data(), *value); des.hasError()) {
      XLOGF(CRITICAL, "Failed to deserialize inode {}, {}, data corruption!!", inode.id, des.error());
      // 附带节点编号上报损坏，避免用默认布局或权限继续处理请求。
      co_return makeError(StatusCode::kDataCorruption, fmt::format("deserialize inode {} failed", id));
    }
    // 零链接节点仍能读到，按编号打开由路径解析层检查链接数，GC 则需要它保存的布局。
    co_return std::move(inode);
  } else {
    // 键不存在仍是一次成功查询，需要节点的调用方再将空值转为未找到。
    co_return std::nullopt;
  }
}

// 供路径解析等无需保护本次读结果的查询取得节点快照。
CoTryTask<std::optional<Inode>> Inode::snapshotLoad(IReadOnlyTransaction &txn, InodeId id) {
  return loadImpl<true>(txn, id);
}

// 普通点读用于依赖节点当前状态的写事务，例如重命名时核对祖先链。
CoTryTask<std::optional<Inode>> Inode::load(IReadOnlyTransaction &txn, InodeId id) { return loadImpl<false>(txn, id); }

// 校验节点类型和保留节点约束后，将属性变更交给元数据事务。
CoTryTask<void> Inode::store(IReadWriteTransaction &txn) const {
  // 先检查事务能否跟踪元数据写入，默认实现会拒绝并阻止本次尝试提交。
  CO_RETURN_ON_ERROR(txn.checkMetadataWrite());
  // 分别保留正常目录树和回收树根节点的基准访问属性。
  static const std::map<InodeId, Acl> treeRoots{{InodeId::root(), Acl::root()}, {InodeId::gcRoot(), Acl::gcRoot()}};
  // 调试时阻止根据未登记冲突的快照覆盖并发写入。
  assert(!snapshotLoaded_);
  // 两棵树的根使用专门的名称和访问属性规则。
  if (treeRoots.contains(id)) {
    // 根必须是目录，名称只能为空或单个斜杠，避免对非目录读取目录分支。
    if (!isDirectory() || (!asDirectory().name.empty() && asDirectory().name != "/")) {
      XLOGF(DFATAL, "Store invalid root inode, {}", *this);
      // 将无效根视为内部状态错误，拒绝把它写进目录树。
      co_return makeError(MetaCode::kFoundBug, fmt::format("Store invalid special inode {}", *this));
    }
    // 复制对应树根的基准属性，后面的调整不会修改共享常量。
    auto expectedAcl = treeRoots.at(id);
    // 让预期标志位与当前值一致，使这次比较允许单独调整文件标志。
    expectedAcl.iflags = acl.iflags;
    // 比较其余访问属性，阻止更改根节点的属主、属组或权限。
    if (acl != expectedAcl) {
      XLOGF(DFATAL, "Try change root inode {} acl to {}", id, acl);
      // 以权限不足拒绝这次根属性写入，尚未向事务设置键值。
      co_return makeError(MetaCode::kNoPermission, fmt::format("try change root {} acl to {}", id, acl));
    }
  // 非根目录保存的是本级名称，不能套用根目录的斜杠特例。
  } else if (isDirectory()) {
    // 借用目录中保存的名字，后续反查会用它和父编号定位目录项。
    auto &name = asDirectory().name;
    // 拒绝当前目录、上级目录和含路径分隔符的名字，此处没有排除空名。
    if (UNLIKELY(name == "." || name == ".." || std::find(name.begin(), name.end(), '/') != name.end())) {
      XLOGF(DFATAL, "DirEntry name {} is invalid, should never happen!!!", name);
      // 将非法路径分量作为内部约束被破坏上报，避免写入无法正常回溯的名称。
      co_return makeError(MetaCode::kFoundBug, fmt::format("Directory {} invalid DirEntry name {}", id, name));
    }
  // 普通文件写回前只检查布局结构，不查询路由或确认存储链是否在线。
  } else if (isFile()) {
    // 校验主布局和可选的次布局，并拒绝尚未解析的渐进条带禁用策略。
    if (auto valid = asFile().valid(); valid.hasError()) {
      XLOGF(DFATAL, "File {} has a invalid layout {}, error {}", id, asFile().layout, valid.error());
      // 将布局校验错误连同节点和布局信息作为内部错误返回。
      co_return makeError(MetaCode::kFoundBug,
                          fmt::format("File {} invalid layout {}, {}", id, asFile().layout, valid.error()));
    }
  }

  // 校验通过后才构造目标键，编号只参与寻址。
  auto key = packKey();
  // 值中保存节点属性及类型数据，调试用的快照标记不会写入。
  auto value = serde::serialize(data());
  // 等待事务接收键值变更，失败时不能继续按写入成功处理。
  if (auto result = co_await txn.set(key, value); result.hasError()) {
    XLOGF(ERR, "Failed to store inode {}, error {}", id, result.error());
    // 保留底层写入错误供外层事务决定是否重试。
    co_return result;
  }
  XLOGF(DBG, "Store inode {}", id);
  // 此时只暂存了属性，打开操作还要等 OperationDriver 提交成功才能返回成功响应。
  co_return Void{};
}

// 仅移除节点属性键，目录项、会话和数据块由各自的流程处理。
CoTryTask<void> Inode::remove(IReadWriteTransaction &txn) const {
  // 删除也会影响元数据缓存，必须经过可跟踪变更的事务。
  CO_RETURN_ON_ERROR(txn.checkMetadataWrite());
  // 调试时要求基于快照的删除先显式保护节点键。
  assert(!snapshotLoaded_);
  // 正常树根和回收树根都必须保留，不能随普通节点一起清除。
  if (UNLIKELY(id.isTreeRoot())) {
    XLOGF(DFATAL, "Don't allow remove tree root {}!", id);
    // 对删除树根的内部调用报错，避免整个目录树失去入口。
    co_return makeError(MetaCode::kFoundBug, "Try remove tree root");
  }
  // 检查不可变标志，拒绝绕过上层约束直接清除受保护节点。
  if (UNLIKELY(acl.iflags & FS_IMMUTABLE_FL)) {
    XLOGF(DFATAL, "Try remove inode {} with FS_IMMUTABLE_FL", id);
    // 将删除不可变节点视为内部错误，保持原键不动。
    co_return makeError(MetaCode::kFoundBug, "Try remove inode with FS_IMMUTABLE_FL");
  }
  XLOGF(DBG, "Remove inode {}", id);
  // 清键不销毁当前对象，GcQueues::reclaim 随后仍从它提取布局，打包待删数据块的描述。
  co_return co_await txn.clear(packKey());
}

// 从目录节点反查指向它的父目录项，供路径还原和属性操作使用。
CoTryTask<meta::DirEntry> Inode::snapshotLoadDirEntry(IReadOnlyTransaction &txn) const {
  // 只有目录分支提供用于向上回溯的父编号和本级名称。
  if (!isDirectory()) {
    // 非目录无法通过该接口确定父目录项，直接返回类型错误。
    co_return makeError(MetaCode::kNotDirectory);
  }

  // 取出父编号，把点查或分页查找都限制在同一父目录下。
  auto parent = asDirectory().parent;
  // 复制本级名称，跨异步查询持有点查所需的字符串。
  auto name = asDirectory().name;
  // 两种查找路径共用可选结果，便于统一检查缺失和编号不符。
  std::optional<DirEntry> entry;
  // 已保存目录名时可通过父编号和名称直接寻址。
  if (!name.empty()) {
    // 快照读目录项避免为路径查询增加读冲突，写操作需另行保护映射。
    auto result = co_await DirEntry::snapshotLoad(txn, parent, name);
    // 点读失败直接返回，只有名称本身为空才走扫描路径。
    CO_RETURN_ON_ERROR(result);
    // 移入可选目录项，保留键缺失的状态供后面统一处理。
    entry = std::move(*result);
  } else {
    // 缺少名称时以空串为初始游标，从父目录的首批子项开始查找。
    std::string prev;
    // 每轮只检查一页，找到目标或父目录耗尽后结束。
    while (true) {
      // 从上个名称之后快照读取，-1 采用每页 128 项的默认上限，按目录项编号匹配无需加载子节点。
      auto entries = co_await DirEntryList::snapshotLoad(txn, parent, prev, -1, false);
      // 分页失败不能推断目录已删除，保留实际查询错误。
      CO_RETURN_ON_ERROR(entries);
      // 逐项检查父目录中的子节点编号，无需按未知的名称匹配。
      for (auto &item : entries->entries) {
        // 编号相同才表示这条目录项指向当前目录。
        if (item.id == id) {
          // 把命中项连同名称移出页面，确保页面销毁后仍可用于拼接路径。
          entry = std::move(item);
          // 已经找到对应目录项，结束本页内的搜索。
          break;
        }
      }
      // Stop before reading the next cursor: a matching last entry has been moved above.
      // 命中或没有后续页时结束外层循环，避免读取已移走的末项名称。
      if (entry || !entries->more) break;
      // 未命中的非空页用末项名称推进排他游标，空页则保留原游标。
      if (!entries->entries.empty()) prev = entries->entries.rbegin()->name;
    }
  }

  // 按名称未命中或扫描耗尽都说明无法从父目录定位此节点。
  if (!entry.has_value()) {
    XLOGF(WARN, "DirEntry of directory {} not found, parent {}, path {}, maybe deleted!", id, parent, name);
    // 向路径解析方报告目录项不存在，不返回节点里可能过时的名称。
    co_return makeError(MetaCode::kNotFound);
  // 同名目录项可能已指向替代节点，必须再次核对实际编号。
  } else if (entry->id != id) {
    XLOGF(WARN, "InodeId of DirEntry {} != {}, maybe deleted", *entry, id);
    // 旧节点的路径已不可用，不能拿替代节点的目录项继续向上回溯。
    co_return makeError(MetaCode::kNotFound);
  }

  // GetRealPathOp 用真实名称拼接路径，SetAttrOp 写回目录权限副本前还会为该目录项补读冲突。
  co_return *entry;
}

// 沿父指针向上追加目录节点，为重命名判环和递归删除还原原路径提供依据。
CoTryTask<Void> Inode::loadAncestors(IReadWriteTransaction &txn, std::vector<Inode> &ancestors, InodeId parent) {
  // 单独记录本次遍历访问过的编号，避免损坏的父指针导致无限回溯。
  auto ancestorIds = std::set<InodeId>();
  // 从调用方给出的父目录本身开始，结果按由近到远排列。
  auto currAncestorId = parent;
  // 在本作用域调整循环内的故障注入概率因子，退出时由守卫恢复。
  FAULT_INJECTION_SET_FACTOR(4);
  // 每轮读取一级目录并决定是否还能沿父指针继续。
  while (true) {
    // 再次遇到访问过的编号说明祖先链成环，自指根会在首次读取时正常停止。
    if (UNLIKELY(ancestorIds.contains(currAncestorId))) {
      XLOGF(DFATAL, "Inode found duplicated ancestor, parent {}, duplicated {}", parent, currAncestorId);
      // 返回目录树不一致，调用方不能将此前追加的部分链当作完整路径。
      co_return makeError(MetaCode::kInconsistent, "directory tree contains loop");
    }
    // 在跟随下一层父指针前记住本级编号，供后续各轮判重。
    ancestorIds.insert(currAncestorId);

    // NOTE: add dst's ancestors inode into read conflict set
    // 逐级保护父指针，若另一事务先改动已读祖先，本次重命名就不能按旧路径提交。
    auto currAncestor = (co_await Inode::load(txn, currAncestorId)).then(checkMetaFound<Inode>);
    // checkMetaFound 将缺键转为 kNotFound，读取错误则原样返回。
    CO_RETURN_ON_ERROR(currAncestor);
    // 在判断终点前追加当前节点，使调用方也能检查边界节点的链接数和身份。
    ancestors.push_back(*currAncestor);
    // 父指针必须指向目录，检查通过后才能安全访问下一层父编号。
    if (UNLIKELY(!currAncestor->isDirectory())) {
      XLOGF(DFATAL, "Entry {}, Inode {} is not directory", currAncestorId, *currAncestor);
      // 报告祖先类型错误，调用方必须丢弃包含该异常项的遍历结果。
      co_return makeError(MetaCode::kNotDirectory);
    }

    // An unlinked directory retains its historical parent, which is no longer
    // part of this tree and may already have been reclaimed.
    // Retain the unlinked root so callers can distinguish it from a live root.
    // 零链接目录的历史父节点可能已回收，父编号等于自身则到达树根边界。
    if (currAncestor->nlink == 0 || currAncestor->asDirectory().parent == currAncestor->id) {
      // RenameOp::checkLoop 检查目标链时拒绝零链接目录，也拒绝正常根以外的自指目录。
      break;
    }

    // 只有仍有链接且不自指的目录才继续追踪其父节点。
    currAncestorId = currAncestor->asDirectory().parent;
  }

  // 递归删除按返回顺序把每级目录名拼到原路径前端，遇到脱链边界也只拼到该级。
  co_return Void{};
}

}  // namespace hf3fs::meta::server
