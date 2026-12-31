#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <fmt/core.h>
#include <folly/Expected.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/monitor/Recorder.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/SerDeser.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/meta/Service.h"
#include "meta/store/Inode.h"

namespace hf3fs::meta::server {
// 点查和快照扫描只要求事务提供读取接口。
using hf3fs::kv::IReadOnlyTransaction;
// 登记读冲突和修改目录键需要读写事务。
using hf3fs::kv::IReadWriteTransaction;

// 批量扫描结果需要访问目录项的调试标记。
struct DirEntryList;

// 在协议目录项之上提供按父编号和名称访问元数据的事务操作。
class DirEntry : public meta::DirEntry {
 public:
  // 复用协议层的名称、父编号和目标数据，响应转换时只需交出基类部分。
  using Base = meta::DirEntry;
  // 继承按父编号和名称构造的入口，允许只构造用于冲突登记的键。
  using Base::Base;

  // 接管协议目录项已有的字段，转换本身不会重新读取数据库。
  DirEntry(Base base)
      : Base(std::move(base)) {}

  // 只检查名称的字节长度，写入时另行排除保留名称和路径分隔符。
  static Result<Void> validateName(std::string_view name);

  // 从范围扫描返回的完整键值恢复目录项，解码失败报告数据损坏。
  static Result<DirEntry> newUnpacked(const std::string_view key, const std::string_view value);

  // 快照点查不自动登记读冲突，正常缺键以空可选值返回。
  static CoTryTask<std::optional<DirEntry>> snapshotLoad(IReadOnlyTransaction &txn,
                                                         InodeId parent,
                                                         std::string_view name);

  // 普通点查让事务跟踪名称读取，便于后续写操作检测并发修改。
  static CoTryTask<std::optional<DirEntry>> load(IReadOnlyTransaction &txn, InodeId parent, std::string_view name);

  // 在普通读语义下区分名称存在、缺失和查询失败。
  static CoTryTask<bool> checkExist(IReadOnlyTransaction &txn, InodeId parent, std::string_view name) {
    // 只把成功结果映射为存在标志，保留读取和反序列化错误。
    co_return (co_await DirEntry::load(txn, parent, name)).then([](auto &v) { return v.has_value(); });
  }

  // 构造指向普通文件的名称映射，新建文件和增加硬链接均可使用。
  static DirEntry newFile(InodeId parent, std::string name, InodeId inode) {
    // 同一节点可以对应不同父目录或名称，文件内容不放入目录值。
    return meta::DirEntry(parent, name, {inode, InodeType::File});
  }
  // 构造指向链接节点的目录项，目标路径另存在该节点中。
  static DirEntry newSymlink(InodeId parent, std::string name, InodeId inode) {
    // 记录链接自身编号，是否继续跟随由路径解析器决定。
    return meta::DirEntry(parent, name, {inode, InodeType::Symlink});
  }
  // 为特殊节点构造可直接用于普通目录列表的类型信息。
  static DirEntry newSpecial(InodeId parent, std::string name, InodeId inode, Special::Kind kind) {
    // 先建立特殊节点的通用类型和编号映射。
    auto entry = meta::DirEntry(parent, name, {inode, InodeType::Special});
    // 补上管道或套接字等子类型，使仅列名称时也能区分。
    entry.specialKind = kind;
    // 返回携带子类型的目录项，持久化由调用方发起。
    return entry;
  }
  // 构造带目录权限副本的映射，供下一路径分量就地鉴权。
  static DirEntry newDirectory(InodeId parent, std::string name, InodeId inode, Acl acl) {
    // 将权限与目标编号放在同一个目录值中，遍历时可少读一次节点。
    return meta::DirEntry(parent, name, {inode, InodeType::Directory, acl});
  }
  // 为根路径提供内存中的自指目录项，无需查询普通名称键。
  static DirEntry root() {
    // 根既是所在目录也是目标，使用内建根权限和虚拟单点名称。
    return meta::DirEntry(InodeId::root(), ".", {InodeId::root(), InodeType::Directory, Acl::root()});
  }

  /** Key format: prefix + parent-InodeId.key + name */
  // 依据当前对象的父编号和名称生成读写及冲突登记共用的键。
  std::string packKey() const;
  // 允许传入空名称生成整个父目录的键前缀。
  static std::string packKey(InodeId parent, std::string_view name);
  // 从键恢复父编号和名称，目标编号与类型需另从值中解码。
  Result<Void> unpackKey(const std::string_view key);

  // Load the inode and validate its existence and type against this directory entry.
  // 按目标编号普通读并核对类型，缺少节点时对 . 和 .. 返回未找到，对真实名称返回元数据不一致。
  CoTryTask<Inode> loadInode(IReadOnlyTransaction &txn) const;
  // 快照读取同样检查缺失和类型不符，但不会补登记读冲突。
  CoTryTask<Inode> snapshotLoadInode(IReadOnlyTransaction &txn) const;
  // 将快照判断依赖的名称键交给事务检测并发写入。
  CoTryTask<void> addIntoReadConflict(IReadWriteTransaction &txn) const {
#ifndef NDEBUG
    // 调试标记仅跟踪调用约定，实际登记是否成功仍取决于事务返回值。
    snapshotLoaded_ = false;
#endif
    // 只登记名称键，即使该键尚不存在，也能在提交时检测另一事务抢先创建同名项。
    co_return co_await txn.addReadConflict(packKey());
  }
  // 向支持元数据变更跟踪的事务写入目录映射，提交由外层负责。
  CoTryTask<void> store(IReadWriteTransaction &txn) const;
  // 仅清除名称键，忽略快照检查的参数只影响调试断言。
  CoTryTask<void> remove(IReadWriteTransaction &txn, bool ignoreSnapshotCheck = false) const;

 private:
  // 允许范围扫描为逐条解码的目录项补上快照来源标记。
  friend struct DirEntryList;
  friend class MetaTestHelper;

  // 用模板参数选择点查的冲突语义，共享名称检查和解码流程。
  template <const bool SNAPSHOT>
  static CoTryTask<std::optional<DirEntry>> loadImpl(IReadOnlyTransaction &txn, InodeId parent, std::string_view name);

#ifndef NDEBUG
  // 调试构建记录对象是否来自快照读，登记冲突时可在常量方法中清除。
  mutable bool snapshotLoaded_ = false;
#endif
};

// 一批同目录下的有序名称及可选节点，供列目录和回收遍历使用。
struct DirEntryList {
  // 单位为目录项数，非正值在此回退到 128，ListOp 会先用服务配置替换非正请求值。
  static int32_t normalizeLimit(int32_t limit) { return limit > 0 ? limit : 128; }

  // Bound the hint before alignment to keep one RPC's snapshot scan finite.
  // A trusted page-size setting may exceed this cap; saturate at the wire limit
  // if rounding would exceed int32_t, allowing a partial block in that case.
  // 将请求条数限制后向上对齐缓存页大小，结果受有符号协议上限约束。
  static int32_t alignLimit(int32_t limit, size_t pageSize);

  // 按范围读的键顺序保存目录项，末项名称可用作下一页排他游标。
  std::vector<DirEntry> entries;
  // 请求详情时按相同下标保存目标节点，未请求时整个数组为空。
  std::vector<Inode> inodes;
  // 透传范围读的后续数据标志，响应层过滤条目后还会调整。
  bool more;

  // Fill a raw page on one snapshot, continuing across natural short batches.
  // 在同一事务快照内拼接短批次，调用者须保持两个选择器借用的边界键有效直到读取结束。
  static CoTryTask<IReadOnlyTransaction::GetRangeResult> snapshotLoadRaw(IReadOnlyTransaction &txn,
                                                                         IReadOnlyTransaction::KeySelector begin,
                                                                         IReadOnlyTransaction::KeySelector end,
                                                                         int32_t limit);

  // (prev, end)
  // 从 prev 之后快照读取，fillPage 控制是否跨批补页，补读节点时并发度为零按八个一批。
  static CoTryTask<DirEntryList> snapshotLoad(IReadOnlyTransaction &txn,
                                              InodeId parent,
                                              std::string_view prev,
                                              int32_t limit,
                                              bool loadInodes = false,
                                              size_t loadInodesConcurrent = 0,
                                              bool fillPage = false);

  // (begin, end)
  // 按两个名称限定开区间，此重载实际选择普通读并沿用其节点读取方式。
  static CoTryTask<DirEntryList> snapshotLoad(IReadOnlyTransaction &txn,
                                              InodeId parent,
                                              std::string_view begin,
                                              std::string_view end,
                                              int32_t limit,
                                              bool loadInodes = false,
                                              size_t loadInodesConcurrent = 0);

  // 在读写事务中从给定名称之后普通扫描，不强制填满请求条数。
  static CoTryTask<DirEntryList> load(IReadWriteTransaction &txn,
                                      InodeId parent,
                                      std::string_view prev,
                                      int32_t limit,
                                      bool loadInodes = false,
                                      size_t loadInodesConcurrent = 0);

  // Tracked listing of (lo, hi]. Adjacent GC ranges share only a boundary name.
  // 回收任务按左开右闭的名称区间读取目录项，不额外加载节点。
  static CoTryTask<DirEntryList> loadRange(IReadWriteTransaction &txn,
                                           InodeId parent,
                                           std::string_view lo,
                                           std::string_view hi,
                                           int32_t limit);

  // 用普通范围读探测至多一项，使判空参与事务冲突检测。
  static CoTryTask<bool> checkEmpty(IReadWriteTransaction &txn, InodeId parent);

  // For recursive remove and move to the trash, permission checks are required.
  // However, because the directory may be very large, we may not able to check permissions for entire
  // directory tree. This method is best effort.
  // RemoveOp 和 RenameOp 用 limit 限制整棵子树的取页次数，listBatchSize 控制每页请求条数。
  static CoTryTask<Void> recursiveCheckRmPerm(IReadWriteTransaction &txn,
                                              InodeId parent,
                                              flat::UserInfo user,
                                              int32_t limit,
                                              size_t listBatchSize) {
    // 按用户统计本轮权限检查未正常完成的次数。
    static monitor::CountRecorder failed("meta_server.recursive_check_rm_perm_failed");
    // 默认退出即记失败，只有遍历正常收尾才撤销守卫。
    auto guard = folly::makeGuard(
        [&]() { failed.addSample(1, {{monitor::TagKey::kUid, folly::to<std::string>(user.uid.toUnderType())}}); });

    // 队列只保存待检查目录编号，分页结果可在本轮扫描后释放。
    auto queue = std::queue<InodeId>();
    // 从待删除目录开始列举，检查对象是扫描遇到的子目录。
    queue.push(parent);
    // 广度优先取出已排队目录，所有层共用剩余查询次数。
    while (!queue.empty()) {
      // 复制队首编号，避免弹出后继续引用队列内部对象。
      auto currDir = queue.front();
      // 当前目录由内层分页循环接管，不再留在待扫描队列中。
      queue.pop();

      // 每换一个目录就从空名称之后开始扫描。
      auto prev = std::string();
      // 记录该目录的所有已读页中是否出现过子目录。
      auto foundDir = false;
      // 累计本目录扫描的条目数，供无子目录时提前停止。
      auto numEntries = 0;
      // 按页推进当前目录，直到耗尽预算、到达末尾或触发提前停止条件。
      while (true) {
        // 每次准备取页都后减一次预算，耗尽后不再发起范围读。
        if (limit-- <= 0) {
          // 仅结束当前目录的分页，外层仍会取出已排队的编号。
          break;
        }
        // 每页请求上限至少为 32 项，短批次也消耗一次预算，不补页也不另读子节点。
        auto list = co_await DirEntryList::snapshotLoad(txn, currDir, prev, std::max(listBatchSize, 32ul));
        // 快照读取失败时退出整个检查，由守卫记录失败。
        CO_RETURN_ON_ERROR(list);
        // 累加实际返回条数，短批次按实际数量计入阈值。
        numEntries += list->entries.size();
        // 按名称顺序检查本页，普通文件也参与游标推进。
        for (auto &entry : list->entries) {
          // 先复制当前名称，确保跳过非目录后下一页仍从正确位置继续。
          prev = entry.name;
          // 非目录无需入队，也没有可用于递归检查的目录权限。
          if (!entry.isDirectory()) {
            // 继续处理下一项，不跟随符号链接进入其他目录。
            continue;
          }
          // 发现子目录后，本目录不再适用只见文件时的提前退出条件。
          foundDir = true;
          // 用剩余批次限制待扫描队列长度，未入队的目录仍要检查自身权限。
          if ((int64_t)queue.size() < limit) {
            // 只排入目标编号，稍后再分页检查其下一层。
            queue.push(entry.id);
          }
          // 目录类型约定携带权限副本，此处直接借用当前项的字段。
          auto &acl = *entry.dirAcl;
          // 不强制所有目录归请求者所有，仍检查不可变标志、粘滞位限制和读写搜索权。
          if (auto res = acl.checkRecursiveRmPerm(user, false); res.hasError()) {
            // 在错误中保留请求者、起始目录和首个被拒的子目录。
            auto msg = fmt::format("user {} recursive remove {}, found {} without permission, msg {}",
                                   user.uid,
                                   parent,
                                   entry,
                                   res.error().message());
            XLOG(ERR, msg);
            // 任一已检查目录拒绝即停止，向删除或重命名操作返回权限错误。
            co_return makeError(MetaCode::kNoPermission, msg);
          }
        }
        // 无后续页即结束，累计超过一千零二十四项仍未见子目录也停止抽查。
        if (!list->more || (numEntries > 1024 && !foundDir)) {
          // 不再读取本目录的后续页，转向队列中的其他目录。
          break;
        }
      }
    }
    // 预算内没有发现拒绝或读取错误，取消失败计数。
    guard.dismiss();
    // 成功只表示抽查通过，不承诺遍历了整棵子树。
    co_return Void{};
  }

  // 按页内下标取得可修改的目录项，越界由容器检查。
  DirEntry &entry(size_t i) { return entries.at(i); }
  // 只读访问指定位置的名称映射，不复制目录项。
  const DirEntry &entry(size_t i) const { return entries.at(i); }

  // 仅在请求节点详情时才能按同一位置取得节点只读引用。
  const Inode &inode(size_t i) const { return inodes.at(i); }
  // 允许就地修改本页节点，调用者需保持与目录项的下标对应。
  Inode &inode(size_t i) { return inodes.at(i); }

  // 消费整页结果并移动到协议响应，避免复制名称和节点内容。
  operator ListRsp() && {
    // 新响应由本次转换独占，原列表中的元素将被移出。
    ListRsp rsp;
    // ListOp 已跳过整页隐藏项，并在没有可见名称可作游标时清除续读标志。
    rsp.more = more;
    // 按最终可见的名称数量预留响应空间。
    rsp.entries.reserve(entries.size());
    // 节点数组单独按实际数量预留，纯名称响应无需填充占位节点。
    rsp.inodes.reserve(inodes.size());
    // 按扫描顺序移交名称，末项仍可作为客户端续读游标。
    for (auto &entry : entries) {
      // 将协议字段移入响应，服务端的调试标记不参与传输。
      rsp.entries.emplace_back(std::move(entry));
    }
    // 节点沿用名称顺序，未请求详情时此循环为空。
    for (auto &inode : inodes) {
      // 移交节点内容，避免再次复制布局等附属数据。
      rsp.inodes.emplace_back(std::move(inode));
    }
    // 返回拥有两组元素的响应，原列表可随即销毁。
    return rsp;
  }

 private:
  // 统一执行范围读取、解码和可选的分批节点加载，补页仅对快照生效。
  template <const bool SNAPSHOT>
  static CoTryTask<DirEntryList> loadImpl(IReadOnlyTransaction &txn,
                                          InodeId parent,
                                          IReadOnlyTransaction::KeySelector begin,
                                          IReadOnlyTransaction::KeySelector end,
                                          int32_t limit,
                                          bool loadInodes,
                                          size_t loadInodesConcurrent,
                                          bool fillPage = false);
};

}  // namespace hf3fs::meta::server
