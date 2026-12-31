#include <algorithm>
#include <fcntl.h>
#include <folly/logging/xlog.h>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/monitor/Recorder.h"
#include "common/monitor/Sample.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "fbs/meta/Common.h"
#include "meta/components/MetaCache.h"
#include "meta/store/DirEntry.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

namespace {
// 按请求用户统计成功响应中的可见目录项数，过滤掉的项不计入样本。
monitor::DistributionRecorder listDist("meta_server:list_entries");
}  // namespace

/** MetaStore::list */
// 统一目录鉴权、分页和兼容性过滤，允许缓存实现替换目录定位与取页方式。
class ListOp : public ReadOnlyOperation<ListRsp> {
 public:
  // 一次请求返回一页可见项，客户端续读时会带着新游标另发请求。
  ListOp(MetaStore &meta, const ListReq &req)
      : ReadOnlyOperation<ListRsp>(meta),
        req_(req) {}

  // 让驱动从请求取得列目录的 RPC 名称和用户编号。
  OPERATION_TAGS(req_);

  // 把结果统计放在分页循环之外，每次成功执行只记录最终返回的一页。
  CoTryTask<ListRsp> run(IReadOnlyTransaction &txn) override {
    auto result = co_await runImpl(txn);
    // 只统计成功页，零条也可能表示余下的目录项都被过滤了。
    if (result)
      listDist.addSample(result->entries.size(), {{monitor::TagKey::kUid, folly::to<std::string>(req_.user.uid)}});
    // 将原响应或错误交给操作驱动判断是否重试。
    co_return result;
  }

 protected:
  // 在本轮只读事务内找到可返回的一页，必要时越过整页不可见的名字。
  CoTryTask<ListRsp> runImpl(IReadOnlyTransaction &txn) {
    XLOGF(DBG, "ListOp: {}", req_);

    // 沿用统一请求校验，非正页长由下方默认值逻辑接管。
    CHECK_REQUEST(req_);

    // 通过虚函数定位目标，让按编号查询有机会从缓存取得目录属性。
    auto result = co_await directory(txn);
    // 目录定位失败时不能继续按请求中的起点编号扫描。
    CO_RETURN_ON_ERROR(result);

    // 借用本轮结果持有的 inode，之后所有取页都使用解析出的目标编号。
    auto &inode = result.value();
    // 解析成功也可能得到普通文件，扫描前先确认目标类型。
    if (!inode.isDirectory()) {
      // 非目录目标向调用者报告类型错误。
      co_return makeError(MetaCode::kNotDirectory);
    }
    // 列举名字需要目标目录的读权限，路径搜索权限不能代替它。
    if (!inode.acl.checkPermission(req_.user, AccessType::READ)) {
      // 鉴权失败即退出，避免向用户返回任何子项。
      co_return makeError(MetaCode::kNoPermission);
    }

    // With status, Special inodes are dropped for clients that can't decode them. A page that
    // comes back entirely hidden has to be skipped, and one must never be handed out as
    // empty+more -- the FUSE client takes entries.back().name to build the next cursor
    // (AsyncFuse.cc appendMetaDirPage).
    // 仅当请求附带属性且客户端不能解码特殊 inode 时才过滤，纯目录项请求保留这些名字。
    const bool hideSpecial = req_.status && !(req_.clientFeatures & uint8_t(ClientFeature::SpecialInode));
    // limit 按目录项计，非正值取服务端默认值，先截到 4096 再向上对齐，实际页长可超过 4096。
    const auto limit = DirEntryList::alignLimit(req_.limit > 0 ? req_.limit : config().list_default_limit(),
                                                config().meta_cache().list_page_size());
    // 由循环外的字符串持有跳过页的末项名，使下一轮游标不依赖已销毁的页。
    auto skipped = std::string();
    // 首轮借用请求中的名字，从严格大于该名字的目录项开始读取。
    auto prev = std::string_view(req_.prev);
    // 仅当整页都被隐藏且仍有后续数据时继续取页。
    while (true) {
      // 使用当前排他游标和固定页长，通过虚函数读取同一目录的下一页。
      auto list = co_await page(txn, inode.id, prev, limit);
      // 取页或配套属性读取失败时返回错误，避免把失败误报成目录结束。
      CO_RETURN_ON_ERROR(list);

      // Drop the hidden entries in place, keeping inodes aligned with entries.
      // kept 同时表示可见项数和下一个可写位置，前缀始终保持原顺序。
      size_t kept = 0;
      // 按原下标遍历整页，过滤时先判定当前项再移动它。
      for (size_t i = 0; i < list->entries.size(); i++) {
        // 短路条件保证只有请求了属性才会按下标访问 inode 数组。
        if (hideSpecial && list->inodes[i].isSpecial()) {
          // 隐藏项不推进写入位置，下一条可见记录会填补空位。
          continue;
        }
        // 读写下标分离后才需要搬移，避免对象移动赋值给自身。
        if (kept != i) {
          // 将可见目录项前移到连续前缀，保留名字的排序。
          list->entries[kept] = std::move(list->entries[i]);
          // 只有带属性的页需要同步压缩第二个数组。
          if (req_.status) {
            // 使用相同的源和目标下标，避免名字与文件属性错配。
            list->inodes[kept] = std::move(list->inodes[i]);
          }
        }
        // 即使原地保留也要计数，为下一项和最终裁剪确定边界。
        kept++;
      }

      // A shorter page is fine, no need to scan on just to fill it back up to `limit`.
      // 已有可见项、到达末页或原页为空时结束，原页为空时没有可用于续读的名字。
      if (kept > 0 || !list->more || list->entries.empty()) {
        // an empty page never carries more
        // 空页清掉 more，非空页沿用原页的续读提示，后面是否还有可见项要到续读时才知道。
        list->more = kept > 0 && list->more;
        // 裁掉已隐藏或已移走的尾部，只留下可见前缀。
        list->entries.resize(kept);
        // 请求属性时两个返回数组必须等长。
        if (req_.status) {
          // 同步移除尾部属性，防止隐藏的特殊 inode 进入响应。
          list->inodes.resize(kept);
        }
        // 客户端按最后一个可见名字续读，原页末尾被隐藏的名字可能在下次请求中再次读到。
        co_return ListRsp(std::move(*list));
      }

      // the whole page was dropped, resume right after it
      // 此时原页非空且没有项被前移，可安全取走最后一个隐藏项的名字。
      skipped = std::move(list->entries.back().name);
      // 将视图重新绑定到跨轮保存的名字，下一轮从该项之后继续。
      prev = skipped;
    }
  }

  // The directory to list, resolved from req_.path.
  // 基础实现按请求起点和可选路径定位待列举对象。
  virtual CoTryTask<Inode> directory(IReadOnlyTransaction &txn) {
    // 跟随末级符号链接并检查目标链接数，已解除链接的对象按未找到处理。
    co_return co_await resolve(txn, req_.user).inode(req_.path, AtFlags(AT_SYMLINK_FOLLOW), true /* checkRefCnt */);
  }

  // The entries of `parent` after `prev`, with their inodes when req_.status.
  // 从父目录的键范围做快照读取，按需附上逐项对应的 inode。
  virtual CoTryTask<DirEntryList> page(IReadOnlyTransaction &txn,
                                       InodeId parent,
                                       std::string_view prev,
                                       int32_t limit) {
    // 以 prev 为排他下界，底层范围读取提前返回短批次时继续补到页长或目录末尾。
    co_return co_await DirEntryList::snapshotLoad(txn,
                                                  parent,
                                                  prev,
                                                  limit,
                                                  // 纯名字请求跳过子项 inode 查询，带属性时按原顺序收集结果。
                                                  req_.status,
                                                  // 限制批量属性读取的并发度，基础读取路径会把零值替换为八。
                                                  config().batch_stat_concurrent(),
                                                  // 启用补页以跨过底层短批次，之后的兼容性过滤仍可缩短响应。
                                                  true /* fillPage */);
  }

  // 借用上层请求，各次重试从原始游标重新开始。
  const ListReq &req_;
};

// ListOp over the meta cache: the directory inode when it is addressed by id,
// every page of entries, and with status the inodes behind them. What the
// cache cannot settle is read from FDB on the same transaction.
// 目录、目录页和子项属性可分别命中缓存，仍由 ListOp 统一鉴权和过滤。
class CachedListOp : public ListOp {
 public:
  // 复用基础操作的请求引用，同时借用元数据服务持有的缓存。
  CachedListOp(MetaStore &meta, MetaCache &cache, const ListReq &req)
      : ListOp(meta, req),
        cache_(cache) {}

  // "hit" when every read of every attempt was answered from validated cache
  // entries; a path-addressed directory is resolved from FDB, hence "miss".
  // No outcome when no attempt ran (for example a timeout).
  // 为整次请求报告缓存使用情况，统计范围跨越所有执行尝试。
  std::string_view outcome() const override {
    // 驱动若在首次执行前超时，就没有缓存结果可报告。
    if (!ran_) return {};
    // 只有所有尝试中的读取都命中时才报告命中。
    return cacheHit_ ? "hit" : "miss";
  }

  // 每轮执行都重新检查缓存是否可读，覆盖构造后缓存状态变化的情况。
  CoTryTask<ListRsp> run(IReadOnlyTransaction &txn) override {
    // 标记驱动已进入执行阶段，后续即使出错也有尝试记录。
    ran_ = true;
    // 缓存可读时复用基础流程，其内部虚调用仍会分派到当前缓存实现。
    if (cache_.readReady()) co_return co_await ListOp::run(txn);
    // A separate base object makes directory() and page() read FDB too.
    // 缓存尚未就绪，本次请求已无法算作全命中。
    cacheHit_ = false;
    // 创建独立的基础对象，使目录定位和取页都绕开缓存重写方法。
    ListOp fallback(meta_, req_);
    // 等待回退操作完成再销毁局部对象，仍沿用本轮事务。
    co_return co_await fallback.run(txn);
  }

 protected:
  // 仅对直接给出 inode 编号的目录尝试缓存查询。
  CoTryTask<Inode> directory(IReadOnlyTransaction &txn) override {
    // 借用请求中的定位参数，区分起点编号与最终目标编号。
    const auto &at = req_.path;
    // 有路径时必须逐级解析，不能直接把起点当成待列举目录。
    if (at.path.has_value()) {
      // 路径解析走基础读取路径，即使后续页命中也记为未命中。
      cacheHit_ = false;
      // 交由基础解析器处理符号链接、路径权限和链接数。
      co_return co_await ListOp::directory(txn);
    }
    // Same rules as PathResolveOp::inode for an inode addressed by id: bare
    // kNotFound for a missing or unlinked inode.
    // 无路径时 parent 就是目标编号，缓存无法回答时通过同一事务读取。
    auto loaded = co_await cache_.inode(txn, at.parent, access(MetaCache::Caller::List));
    // 把这次读取是否成功且命中并入累计状态，后续命中不能抵消此前的回退。
    cacheHit_ &= loaded && loaded->hit;
    // 先传播读取错误，再区分读取成功但键不存在的情况。
    CO_RETURN_ON_ERROR(loaded);
    // 借用结果中的可选 inode，保留区分缺失和零链接的能力。
    auto &inode = loaded->value;
    // 缺少记录和链接数已归零都按未找到处理，与基础路径一致。
    if (!inode || inode->nlink == 0) co_return makeError(MetaCode::kNotFound);
    // 移出有效对象供公共流程检查目录类型和读权限。
    co_return std::move(*inode);
  }

  // 先获取按名字排序的目录页，再按需批量补齐属性并核对类型。
  CoTryTask<DirEntryList> page(IReadOnlyTransaction &txn,
                               InodeId parent,
                               std::string_view prev,
                               int32_t limit) override {
    // 缓存块必须从 prev 之后连续覆盖所需范围，遇到缺口时从原游标整页回读。
    auto cached = co_await cache_.list(txn, parent, prev, limit, access(MetaCache::Caller::List));
    // 整页是否命中也计入请求统计，包括随后可能被过滤掉的页。
    cacheHit_ &= cached && cached->hit;
    // 页读取失败时没有可靠的名字序列可供批量查属性。
    CO_RETURN_ON_ERROR(cached);
    // 只列名字时直接转交目录项和续页标志，属性数组保持为空。
    if (!req_.status) co_return DirEntryList{std::move(cached->entries), {}, cached->more};

    // 批量查询按输入顺序返回，后面用同一下标配对名字和属性。
    std::vector<InodeId> ids;
    // 按本页实际条数预留空间，避免收集编号时反复扩容。
    ids.reserve(cached->entries.size());
    // 按目录项顺序收集编号，同一 inode 的多个名字也各占一个位置。
    for (const auto &entry : cached->entries) ids.push_back(entry.id);
    // 等待整批属性返回后再决定能否使用这页目录项。
    auto loaded = co_await cache_.inodes(txn,
                                         ids,
                                         // 缓存路径把属性读取并发度下限设为一，避免零并发。
                                         std::max(1u, config().batch_stat_concurrent()),
                                         // 将子项属性查询单独归入 ListStatus，区别于目录本身的访问。
                                         access(MetaCache::Caller::ListStatus));

    // An audit mismatch anywhere in the batch retries the operation, so check
    // every item before a page fallback can end the request.
    // 先检查批量读取错误，避免前面的缺失项触发整页回退而掩盖后面的校验错误。
    for (const auto &item : loaded) {
      // 任一属性未命中都会使整次请求失去全命中标记。
      cacheHit_ &= item && item->hit;
      // 审计不一致会熔断缓存并返回可重试错误，驱动若重试就从请求的原始游标重新读。
      CO_RETURN_ON_ERROR(item);
    }
    // 另建属性数组，只接收能与目录项对应的有效对象。
    std::vector<Inode> inodes;
    // 每个成功结果对应一个属性位置，按批量结果数预留空间。
    inodes.reserve(loaded.size());
    // 使用同一下标逐项核对独立读取的目录项与 inode。
    for (size_t i = 0; i < loaded.size(); ++i) {
      // 读取成功仍可能得到空值，例如名字对应的对象已被删除。
      auto &inode = loaded[i]->value;
      // The page and the inodes are not one snapshot: an entry whose inode is
      // gone or has changed type is most likely a name that just went away.
      // Reading the page from FDB settles it and keeps the usual diagnostics
      // for a real inconsistency.
      // 缺少对象或类型变化说明两次读取无法配对，需要用同一快照重新判定。
      if (!inode || inode->getType() != cached->entries[i].type) {
        // 即使先前各次读取都命中，这次整页重读也要记为未命中。
        cacheHit_ = false;
        // 只重读当前页及属性，若快照中的真实目录项仍缺 inode 或类型不符，基础路径返回 kInconsistent。
        co_return co_await ListOp::page(txn, parent, prev, limit);
      }
      // 仅将通过核对的属性按目录项顺序移入结果。
      inodes.push_back(std::move(*inode));
    }
    // 把配对后的两个数组和原续页标志交给公共过滤流程。
    co_return DirEntryList{std::move(cached->entries), std::move(inodes), cached->more};
  }

 private:
  // 把访问来源和请求 UID 一并交给缓存层，区分目录查询和子项属性查询。
  MetaCache::Access access(MetaCache::Caller caller) const { return {caller, req_.user.uid}; }

  // 缓存由 MetaStore 持有，操作仅在请求执行期间借用。
  MetaCache &cache_;
  // Never reset: a retry's earlier FDB reads stay part of the request.
  // 初值假设全部命中，一旦发生回退或读取失败就保持为假。
  bool cacheHit_ = true;
  // 区分从未执行和执行后未命中，避免超时前未发起读取也计为命中。
  bool ran_ = false;
};

// 创建操作时按服务端开关和缓存就绪状态选择列目录实现。
MetaStore::OpPtr<ListRsp> MetaStore::list(const ListReq &req) {
  // 存在可读缓存时保留缓存引用，执行时还会再次检查就绪状态。
  if (auto *cache = readCache()) return std::make_unique<CachedListOp>(*this, *cache, req);
  // 未配置缓存、禁用读取或尚未就绪时直接创建基础快照读取操作。
  return std::make_unique<ListOp>(*this, req);
}

}  // namespace hf3fs::meta::server
