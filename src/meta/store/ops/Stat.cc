#include <algorithm>
#include <array>
#include <fcntl.h>
#include <folly/Likely.h>
#include <folly/logging/xlog.h>
#include <iterator>
#include <memory>
#include <optional>
#include <type_traits>

#include "common/monitor/Recorder.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "common/utils/StatusCode.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Service.h"
#include "fbs/meta/Utils.h"
#include "meta/components/MetaCache.h"
#include "meta/store/Inode.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"

namespace hf3fs::meta::server {

namespace {
// Publish once per successful batch attempt, after all chunks finish, so failed
// attempts do not count partially accumulated response items.
// 按批次汇总已装入响应的各类结果，避免失败重试把部分结果重复计入。
struct BatchStatMetrics {
  // 统计本次实际追加的项数，缓存批查中已确认的客户端副本不进入该计数。
  monitor::CountRecorder items{"meta_server.batch_stat_items"};
  // 记录返回普通文件属性的项数。
  monitor::CountRecorder files{"meta_server.batch_stat_file"};
  // 记录返回目录属性的项数。
  monitor::CountRecorder dirs{"meta_server.batch_stat_dir"};
  // 记录返回链接自身属性的项数。
  monitor::CountRecorder symlinks{"meta_server.batch_stat_symlink"};
  // 合并按编号未读到记录和路径不存在两种情况。
  monitor::CountRecorder missing{"meta_server.batch_stat_missing"};
  // 统计保留在路径响应中的其他预期错误，整批失败不会在这里发布。
  monitor::CountRecorder errors{"meta_server.batch_stat_error"};
};
// 所有批查操作共享指标记录器，各次尝试的累计值保存在各自结果对象中。
BatchStatMetrics batchStatMetrics;

// The loaders differ, but visibility, response assembly and metrics do not.
// 按寻址方式选择单项表示，同时复用按请求顺序收集结果的逻辑。
template <bool ByPath>
class BatchStatResults {
 public:
  // 路径响应逐项保留错误码，按编号响应以空值表示没有对应对象。
  using Value = std::conditional_t<ByPath, Result<meta::Inode>, std::optional<meta::Inode>>;
  // 编号读取的外层错误表示读取失败，内层空值才表示记录缺失。
  using Input = std::conditional_t<ByPath, Result<Inode>, Result<std::optional<Inode>>>;

  // 按预计追加的项数预留空间，不提前产生占位结果。
  explicit BatchStatResults(size_t count) { inodes.reserve(count); }

  // 将一个加载结果移入响应并分类，返回错误时调用者须放弃本轮批查。
  Result<Void> append(Input result) {
    // 编号读取错误一律中止，路径查询只允许将预期的业务错误留在单项中。
    if (result.hasError() && (!ByPath || !ErrorHandling::success(result))) {
      XLOGF(INFO, "batch stat error {}", result.error());
      // 把无法作为单项返回的错误交给外层事务驱动处理。
      RETURN_ERROR(result);
    }
    // 编译时选择响应格式，避免丢失路径解析的具体错误。
    if constexpr (ByPath) {
      // 保留完整结果，调用者可按原路径下标读取成功值或错误。
      inodes.push_back(std::move(result));
    } else {
      // BatchStatReq addresses inodes by id and bypasses PathResolveOp.
      // 外层读取已经成功，取出可能为空的 inode 放在对应位置。
      inodes.push_back(std::move(*result));
    }
    // 只检查刚移入的项，不再读取已被移动的输入。
    const auto &item = inodes.back();
    // 临时指针仅在本次追加内借用向量中的对象，不跨越下一次扩容。
    const meta::Inode *inode;
    // 路径错误与编号空值需要分别分类，二者都保留原下标。
    if constexpr (ByPath) {
      // 单项错误已经入队，计数后直接允许处理下一项。
      if (item.hasError()) {
        // 路径不存在与其他可返回的失败分开统计。
        if (item.error().code() == MetaCode::kNotFound)
          // 缺失项不会再参与文件类型计数。
          ++missing;
        else
          // 权限不足等预期错误在此累计，原错误仍在响应中。
          ++errors;
        return Void{};
      }
      // 路径解析成功后才可解引用结果。
      inode = &*item;
    } else {
      // 按编号没有读到记录时只计缺失，不把整批判为失败。
      if (!item) {
        ++missing;
        return Void{};
      }
      // 编号命中时借用可选值中的对象参与类型统计。
      inode = &*item;
    }
    // 按最终对象类型计数，跟随链接时统计的是链接目标。
    switch (inode->getType()) {
      case InodeType::File:
        // 普通文件计入文件分布。
        ++files;
        break;
      case InodeType::Directory:
        // 目录单独累计，不混入普通文件。
        ++dirs;
        break;
      case InodeType::Symlink:
        // 未跟随的链接按链接本身计数。
        ++symlinks;
        break;
      case InodeType::Special:
        // 特殊文件仍保留在响应和总数中，但没有独立类型指标。
        break;
    }
    return Void{};
  }

  // 所有分组均成功追加后发布统计并移交结果向量。
  std::vector<Value> finish() {
    // 使用进程共享记录器，局部计数随本次尝试结束而销毁。
    auto &metrics = batchStatMetrics;
    // 总数包含缺失、预期错误和特殊文件。
    metrics.items.addSample(inodes.size());
    // 仅在本批出现普通文件时提交该类样本。
    if (files) metrics.files.addSample(files);
    // 无目录的批次不写目录计数器。
    if (dirs) metrics.dirs.addSample(dirs);
    // 只有返回链接本身的批次才提交链接样本。
    if (symlinks) metrics.symlinks.addSample(symlinks);
    // 存在缺项时一次性汇报本轮缺失总量。
    if (missing) metrics.missing.addSample(missing);
    // 只汇报可随响应返回的其他错误数量。
    if (errors) metrics.errors.addSample(errors);
    // 将有序结果的所有权转给响应，避免再复制整批属性。
    return std::move(inodes);
  }

 private:
  // 按输入顺序保存已处理项，重复编号也各占一个位置。
  std::vector<Value> inodes;
  // 各分类从零开始跨分组累加，事务重跑时随新对象重新计数。
  int64_t files = 0, dirs = 0, symlinks = 0, missing = 0, errors = 0;
};

// 单项查询中实际返回普通文件属性的次数。
monitor::CountRecorder statFile("meta_server.stat_file");
// 单项查询中实际返回目录属性的次数。
monitor::CountRecorder statDir("meta_server.stat_dir");
// 单项查询中实际返回符号链接属性的次数。
monitor::CountRecorder statSymlink("meta_server.stat_symlink");

// 对已取得完整属性的单项结果分类，客户端副本未变化的响应不调用这里。
void recordStat(const meta::Inode &inode) {
  // 按最终返回类型选择指标，查询方式不影响分类。
  switch (inode.getType()) {
    case InodeType::File:
      // 文件属性响应每次计一项。
      statFile.addSample(1);
      break;
    case InodeType::Directory:
      // 目录属性响应使用独立计数器。
      statDir.addSample(1);
      break;
    case InodeType::Symlink:
      // 查询链接自身时增加链接计数。
      statSymlink.addSample(1);
      break;
    case InodeType::Special:
      // 特殊文件没有对应的单项类型指标。
      break;
  }
}

// Visibility rules shared by every way of reaching an inode without path
// resolution.
// 对缓存直接取得的 inode 应用与常规查询一致的可见性限制。
Result<StatRsp> visible(std::optional<Inode> inode, bool checkRefCnt) {
  // 快照或缓存中没有目标记录时返回不存在。
  if (!inode) return makeError(MetaCode::kNotFound);
  // 开启引用检查时隐藏已脱链但尚未回收的记录。
  if (checkRefCnt && inode->nlink == 0) return makeError(MetaCode::kNotFound);
  // 可见时把完整属性移入响应，版本由调用方另行填写。
  return StatRsp(std::move(*inode));
}

// Request shapes of the stat RPC, classified independently of the execution
// path so cached and uncached runs of the same request report the same shape.
// A lookup is one ordinary directory entry addressed by (parent, name), a
// getattr addresses one inode (no path, or an empty path with AT_EMPTY_PATH),
// and everything else needs general path resolution.
// 按输入区分直接取属性、单名查找和一般路径，供执行分流与指标共用。
enum class StatShape { Getattr, Lookup, Path };

// 仅根据请求判定查询形式，不依赖缓存命中结果。
StatShape statShape(const StatReq &req) {
  // PathAt 同时携带起点编号和可选路径。
  const auto &at = req.path;
  // 路径字段缺省时直接以起点编号查询目标。
  if (!at.path.has_value()) return StatShape::Getattr;
  // 已确认路径存在，可继续区分空字符串与普通名称。
  const auto &path = *at.path;
  // 显式空路径只有带允许空路径标志才等同于按编号查询。
  if (path.empty()) return req.flags.contains(AT_EMPTY_PATH) ? StatShape::Getattr : StatShape::Path;
  // 借用原始路径字节，避免规范化把特殊路径误判成普通名称。
  std::string_view name = path.native();
  // 点目录、上级目录或含分隔符的输入都要交给通用路径解析。
  if (name == "." || name == ".." || name.find('/') != std::string_view::npos) return StatShape::Path;
  // 剩余形式可尝试以父编号和单个名称查询目录项。
  return StatShape::Lookup;
}

// The operation name is the request shape alone, so the cached and uncached
// implementations of one request report the same instance.
// 将请求形式映射到稳定的操作名，便于对比同类请求的缓存表现。
std::string_view statName(StatShape shape) {
  // 区分按编号、按单名和完整路径查找的指标实例。
  switch (shape) {
    case StatShape::Getattr:
      // 按编号查询归入获取属性指标。
      return "stat_getattr";
    case StatShape::Lookup:
      // 单个普通名称归入目录项查找指标。
      return "stat_lookup";
    case StatShape::Path:
      // 需要通用路径解析的请求归入路径指标。
      return "stat_path";
  }
  // 未识别的枚举值使用通用查询名称。
  return "stat";
}
}  // namespace

/** MetaStore::stat */
// 常规只读查询负责完整路径语义，也作为缓存无法判断时的回退实现。
class StatOp : public ReadOnlyOperation<StatRsp> {
 public:
  // 借用请求并只分类一次，事务重试复用相同的请求形式。
  StatOp(MetaStore &meta, const StatReq &req)
      : ReadOnlyOperation<StatRsp>(meta),
        req_(req),
        shape_(statShape(req)) {}

  // 以构造时确定的形式命名，回退到普通查询时也不改变指标名。
  std::string_view name() const override { return statName(shape_); }
  // 将操作归到发起查询的用户。
  flat::Uid user() const override { return req_.user.uid; }

  // 在驱动提供的只读事务中解析目标并返回完整属性。
  CoTryTask<StatRsp> run(IReadOnlyTransaction &txn) override {
    XLOGF(DBG, "StatOp::run, req {}", req_);

    // 先拒绝非法请求，再执行可能访问多个键的路径解析。
    CHECK_REQUEST(req_);

    // 传入调用者身份、链接跟随标志和删除可见性策略。
    auto stat = co_await resolve(txn, req_.user).inode(req_.path, req_.flags, checkRefCnt());
    // 解析失败直接返回原错误，不产生成功类型统计。
    CO_RETURN_ON_ERROR(stat);
    // 只在已取得完整目标时按最终类型计数。
    recordStat(*stat);
    // 转移解析结果，普通实现不额外生成条件查询标签。
    co_return StatRsp(std::move(*stat));
  }

 protected:
  // 配置允许查看已删除对象时关闭零链接过滤。
  bool checkRefCnt() const { return !config().allow_stat_deleted_inodes(); }

  // 由调用协程持有的查询参数，派生类也据此判断客户端副本。
  const StatReq &req_;
  // 固定查询形式，避免同一请求因回退或重试改变分类。
  const StatShape shape_;
};

// StatOp over the meta cache. Answers directly when the request needs no path
// resolution at all: an inode addressed by id, or one directory entry addressed
// by (parent, name). Any other shape, and any ambiguity the cache cannot settle,
// runs the ordinary StatOp on the same transaction.
// 在常规查询上增加客户端版本验证和服务端缓存读取，无法确定时沿用原事务解析。
class CachedStatOp : public StatOp {
 public:
  // 借用元数据服务持有的缓存，复用基类保存的请求与分类。
  CachedStatOp(MetaStore &meta, MetaCache &cache, const StatReq &req)
      : StatOp(meta, req),
        cache_(cache) {}

  // No outcome for a full-path stat, which the cache never answers, or when
  // the driver finished before any attempt ran (for example a timeout).
  // "client" means the client's copy was current and nothing was loaded.
  // 生成请求级缓存结果，任一尝试发生未命中就保留该事实。
  std::string_view outcome() const override {
    // 完整路径本就不能直接命中，驱动未运行操作时也不产生缓存结果。
    if (shape_ == StatShape::Path || !ran_) return {};
    // 即使重试期间其他请求填好了缓存，先前的未命中仍计入本次请求。
    if (!cacheHit_) return "miss";
    // 区分直接确认客户端副本与服务端返回缓存属性。
    return notModified_ ? "client" : "hit";
  }

  // 每轮先复核缓存可读状态，再分别处理确定答案、错误和需要回退的情况。
  CoTryTask<StatRsp> run(IReadOnlyTransaction &txn) override {
    XLOGF(DBG, "CachedStatOp::run, req {}", req_);
    // 标记至少执行过一次，以区别于在驱动中提前超时。
    ran_ = true;
    // The ordinary path also reports an invalid request.
    // 非法请求交由常规路径统一报错，缓存停止可读时也直接走常规查询。
    if (req_.valid().hasError() || !cache_.readReady()) {
      // 此次未由缓存作答，后续重试不能改回命中。
      cacheHit_ = false;
      // 在现有事务中运行普通查询，此分支不附加缓存版本。
      co_return co_await StatOp::run(txn);
    }

    // 先尝试用客户端副本或服务端缓存回答。
    auto cached = co_await fast(txn);
    // 确定的错误须直接交还驱动，不能当作缺少缓存依据。
    CO_RETURN_ON_ERROR(cached);
    // 非空结果表示已经得到完整属性或未修改确认。
    if (*cached) {
      // 保留编号指示客户端使用本地副本，响应中没有真实的对象类型可统计。
      notModified_ = (**cached).stat.id == InodeId::unchanged();
      // 只对带回实际属性的缓存答案记录类型。
      if (!notModified_) recordStat((**cached).stat);
      // 移出可选响应，避免再次执行路径解析。
      co_return std::move(**cached);
    }
    // 空结果要求重新解析，记录本请求发生回退。
    cacheHit_ = false;
    // 沿用该事务读取一致快照，并按条件补充版本。
    co_return co_await slow(txn);
  }

 private:
  // The ordinary resolution of a getattr or lookup reads every key on the
  // transaction's snapshot, which then labels the reply for conditional stats.
  // 缓存不能直接给出答案时，以常规查询结果作为版本标注的依据。
  CoTryTask<StatRsp> slow(IReadOnlyTransaction &txn) {
    // 复用基类的请求校验、可见性判断和类型计数。
    auto rsp = co_await StatOp::run(txn);
    // 失败响应没有可供客户端保存的属性副本。
    CO_RETURN_ON_ERROR(rsp);
    // 完整路径或跟随末尾链接可能涉及更多绑定，不能用单项目录标签证明。
    if (shape_ == StatShape::Path || req_.flags.followLastSymlink()) co_return rsp;
    // 从已读取属性的事务获取快照版本。
    auto version = co_await txn.getReadVersion();
    // 只为正版本生成标签，取版本失败仍保留查询结果。
    if (version && *version > 0) {
      // 由服务端统一排除未启用验证或已经脱链的对象。
      rsp->version = this->meta_.labelOf(rsp->stat, *version);
      // An entry copy is useful only with its inode's, and follows its label.
      // 仅单名查找且目标具备有效标签时才附带同一快照的目录项版本。
      if (shape_ == StatShape::Lookup && rsp->version) rsp->entryVersion = *version;
    }
    // 即使没有可用版本，客户端仍能消费完整属性。
    co_return rsp;
  }

  // A visible inode, labeled with the version it was loaded at.
  // 将缓存读取值转换为可见的单项响应，并保留该值自身的读取版本。
  Result<StatRsp> answer(std::optional<Inode> inode, uint64_t version) {
    // 先过滤缺失或按配置不可见的对象。
    auto rsp = visible(std::move(inode), checkRefCnt());
    // 不为不可见目标生成可复用标签。
    RETURN_ON_ERROR(rsp);
    // 使用实际加载版本，避免把旧副本误标为当前事务的新值。
    rsp->version = this->meta_.labelOf(rsp->stat, version);
    return rsp;
  }

  // 构造只确认客户端副本仍有效的响应，不传输完整属性。
  static StatRsp notModified(uint64_t version, uint64_t entryVersion) {
    // 其余属性保持默认值，客户端依靠保留编号识别此响应。
    StatRsp rsp;
    // 客户端看到该编号后须核对版本并解码本地副本。
    rsp.stat.id = InodeId::unchanged();
    // 原样回送已验证的 inode 版本。
    rsp.version = version;
    // 按编号查询回零，单名查找还需回送已验证的目录项版本。
    rsp.entryVersion = entryVersion;
    return rsp;
  }

  // An error is a definitive answer; an empty optional means "not answerable
  // from the cache shape", so the normal resolution runs instead.
  //
  // Conditional stats judge the client's copies first, with one directory read
  // that never touches the local LRU; a current copy is answered without any
  // inode. Only a stale copy reads the local cache, validated as usual, and
  // then FDB.
  // 优先验证客户端副本，再尝试加载目标，空结果专门表示需要常规解析。
  CoTryTask<std::optional<StatRsp>> fast(IReadOnlyTransaction &txn) {
    // FUSE lookup supplies one ordinary name. Leave every path expression to
    // PathResolveOp, including Boost's special root names such as "//host".
    // 跟随末尾链接或解析一般路径都可能跨多个目录项，直接回退。
    if (req_.flags.followLastSymlink() || shape_ == StatShape::Path) co_return std::nullopt;
    // 在本次协程中借用请求的路径与起点编号。
    const auto &at = req_.path;
    // 按编号查询只需确认一个 inode，无需建立名称绑定。
    if (shape_ == StatShape::Getattr) {
      // 零版本表示客户端没有可验证副本，直接读取服务端数据。
      if (req_.cachedVersion) {
        // 用目标编号构造与存储层一致的键，以定位校验桶。
        const String key = Inode::packKey(at.parent);
        // 将客户端读版本与进程版本下限及校验桶状态比较，不读取本地属性缓存。
        const auto current = co_await cache_.clientCopies({&key, 1}, {&req_.cachedVersion, 1});
        // 该键的副本有效时，客户端已拥有所需的完整属性。
        if (current[0]) {
          // 将这一次访问归入客户端命中，避免再次计入本地缓存读取。
          MetaCache::countClientCopies({&key, 1}, access());
          // 只回送目标版本，按编号请求没有目录项版本。
          co_return notModified(req_.cachedVersion, 0);
        }
      }
      // 未提供有效副本时从服务端缓存加载，必要时经事务读取底层值。
      auto inode = co_await cache_.inode(txn, at.parent, access());
      // 用累积与记录命中，任一轮加载失败或未命中都不能被后续成功覆盖。
      cacheHit_ &= inode && inode->hit;
      // 读取错误直接返回，区别于成功读到空值。
      CO_RETURN_ON_ERROR(inode);
      // 以对象自身的版本生成响应，并执行删除可见性判断。
      co_return answer(std::move(inode->value), inode->version);
    }

    // 剩余请求均按父编号和一个原始名称寻址。
    const auto &name = at.path->native();

    // The caller may already have checked EXEC; this optional check is for
    // deployments whose callers do not.
    // 是否校验父目录搜索权限由服务端配置决定。
    const bool checkParent = config().stat_check_parent();
    // 启用时先确认搜索资格，再判断客户端保存的名称是否有效。
    if (checkParent) {
      // 只在配置的有效期内复用父目录权限副本。
      auto parentAcl = aclCache().get(at.parent, config().acl_cache_time());
      // 权限缓存缺失时从父 inode 恢复 ACL。
      if (!parentAcl) {
        // 使用与目标相同的访问分类读取父对象。
        auto inode = co_await cache_.inode(txn, at.parent, access());
        // 父目录未命中也会使整次查找记作未命中。
        cacheHit_ &= inode && inode->hit;
        // 无法读取父目录时不能继续判断访问权。
        CO_RETURN_ON_ERROR(inode);
        // 父对象不存在或类型不符时交由完整解析确定错误。
        if (!inode->value || !inode->value->isDirectory()) co_return std::nullopt;
        // 复制权限字段，后续检查不再依赖临时加载结果。
        parentAcl = inode->value->acl;
      }
      // 缺少搜索权限时回退，沿用常规解析的权限与错误优先级。
      if (!parentAcl->checkPermission(req_.user, AccessType::EXEC)) co_return std::nullopt;
    }

    // The client's entry names `cachedInodeId`; both copies are judged in one
    // directory read. A current entry needs no entry read at all.
    // 默认不信任客户端保存的名称到编号映射。
    bool entryCurrent = false;
    // 只有目录项版本有效时才可用此编号定位目标。
    const auto cachedId = req_.cachedInodeId;
    // An invalid name is left to dirEntry() to reject.
    // 两份版本均非零且名称合法时才联合验证，非法名称留给目录项读取处理。
    const bool conditional = req_.cachedEntryVersion && req_.cachedVersion && DirEntry::validateName(name).hasValue();
    // 条件不满足时跳过副本校验，直接重新加载名称绑定。
    if (conditional) {
      // 固定第一个键为目录项，第二个键为客户端认为它指向的 inode。
      const std::array<String, 2> keys{DirEntry::packKey(at.parent, name), Inode::packKey(cachedId)};
      // 版本顺序必须与键顺序完全对应。
      const std::array<uint64_t, 2> versions{req_.cachedEntryVersion, req_.cachedVersion};
      // 一次观测两个键的校验状态，分别判断各自版本。
      const auto current = co_await cache_.clientCopies(keys, versions);
      // Without its entry, a current inode copy answers nothing.
      // 目录项是否仍有效决定能否沿用客户端给出的目标编号。
      entryCurrent = current[0];
      // 即使旧 inode 仍有效，名称已被替换也不能确认原查询未变。
      const bool unchanged = entryCurrent && current[1];
      // 两份都有效时记两次复用，只有绑定有效时仅计目录项。
      if (entryCurrent) MetaCache::countClientCopies({keys.data(), unchanged ? 2ul : 1ul}, access());
      // 联合验证通过后原样回送两个版本，省去目录项和目标属性加载。
      if (unchanged) co_return notModified(req_.cachedVersion, req_.cachedEntryVersion);
    }

    // A current entry still leads to the client's inode; otherwise read it.
    // 只有重新读取名称时才持有目录项，复用绑定时可保持为空。
    std::optional<DirEntry> entry;
    // 先保留客户端的绑定版本，重新加载后须改用实际读取版本。
    uint64_t entryVersion = req_.cachedEntryVersion;
    // 旧绑定未经确认时必须从父目录重新查名。
    if (!entryCurrent) {
      // 加载目录项并取得对应的读取版本，不能只相信客户端编号。
      auto loaded = co_await cache_.dirEntry(txn, at.parent, name, access());
      // 目录项读取也参与本次请求的累计命中判定。
      cacheHit_ &= loaded && loaded->hit;
      // 名称校验或读取出错时直接返回，不解释为目录项缺失。
      CO_RETURN_ON_ERROR(loaded);
      // 新绑定即使仍指向原编号，也必须使用这次加载的版本。
      entryVersion = loaded->version;
      // 查无此名还要区分父对象不是目录的情况。
      if (!loaded->value) {
        // Skipping the parent's access check must not turn a non-directory
        // parent into ENOENT. Only a negative lookup needs this extra read;
        // positive entries already establish the parent's directory shape.
        // 先前省略了父权限检查时，负查找才需要补读父对象。
        if (!checkParent) {
          // 按起点编号读取父对象，判断是否能容纳目录项。
          auto parent = co_await cache_.inode(txn, at.parent, access());
          // 补读父对象的代价也纳入请求命中统计。
          cacheHit_ &= parent && parent->hit;
          // 父对象读取失败不能被名称不存在的结果掩盖。
          CO_RETURN_ON_ERROR(parent);
          // 已知父对象是非目录时应报告非目录错误。
          if (parent->value && !parent->value->isDirectory()) co_return makeError(MetaCode::kNotDirectory);
        }
        // 排除父类型错误后按名称不存在返回。
        co_return makeError(MetaCode::kNotFound);
      }
      // 接管新读到的目录项，后续还要用其类型核对目标。
      entry = std::move(loaded->value);
    }
    // "Not modified" needs both copies current: a reloaded entry, even one
    // still naming the client's inode, carries a new version and the inode.
    // 有新目录项时以实际映射为准，否则沿用已验证的客户端编号。
    const auto id = entry ? entry->id : cachedId;

    // 读取最终绑定指向的对象，版本可能与目录项的读取版本不同。
    auto inode = co_await cache_.inode(txn, id, access());
    // 目标加载结果与先前的父目录、目录项命中情况共同决定指标。
    cacheHit_ &= inode && inode->hit;
    // 底层读取错误直接上交，只有成功读取但证据不足才回退。
    CO_RETURN_ON_ERROR(inode);
    // The entry and the inode are not one snapshot. An inode that is gone or
    // unlinked by now does not mean the name went away: a rename onto the name
    // replaces its inode while the name exists throughout, so kNotFound or an
    // unlinked inode could be an answer that was never true. The slow path
    // reads both on one snapshot, and also diagnoses a type that disagrees
    // with the entry.
    // 并发改名可能让旧目标消失而名称始终存在，须在同一快照重新查证。
    if (!inode->value || inode->value->nlink == 0) co_return std::nullopt;
    // 重新加载的目录项与目标类型不一致时由常规解析诊断。
    if (entry && inode->value->getType() != entry->type) co_return std::nullopt;
    // 对可用目标执行可见性检查并生成其自身标签。
    auto rsp = answer(std::move(inode->value), inode->version);
    // 只有成功的完整响应才能再附加名称版本。
    CO_RETURN_ON_ERROR(rsp);
    // 目标可供条件复用时才返回配套的目录项标签。
    if (rsp->version) rsp->entryVersion = entryVersion;
    // 将已核实的属性与两份独立版本交给客户端。
    co_return std::move(*rsp);
  }

  // 以请求形式和用户区分缓存访问，父目录补读也归到本次查找。
  MetaCache::Access access() const {
    // 按编号取属性和按单名查找分别计量。
    return {shape_ == StatShape::Getattr ? MetaCache::Caller::Getattr : MetaCache::Caller::Lookup, req_.user.uid};
  }

  // 缓存由元数据服务持有，跨事务重试借用同一实例。
  MetaCache &cache_;
  // Every attempt so far was answered by the cache path from validated local
  // entries. Never reset: a transaction retry reruns this operation, and an
  // earlier attempt's FDB reads stay part of the request even if a concurrent
  // request filled the cache during the backoff.
  // 初始假定全程命中，一旦读到底层或回退便不再恢复。
  bool cacheHit_ = true;
  // 记录最近一次缓存答案是否只确认客户端副本，用于结果分类。
  bool notModified_ = false;
  // 区分驱动提前终止与真正进入过读取阶段的请求。
  bool ran_ = false;
};

// 按编号和按路径的普通批查共用有限并发调度，每次尝试独立组装响应。
template <typename Req, typename Rsp>
class BatchStatOp : public ReadOnlyOperation<Rsp> {
 public:
  // 借用原请求，所有子任务结束前输入向量保持有效。
  BatchStatOp(MetaStore &meta, const Req &req)
      : ReadOnlyOperation<Rsp>(meta),
        req_(req) {}

  // 使用对应批查接口名和用户编号作为操作标签。
  OPERATION_TAGS(req_);

  // 返回原输入向量的引用，保证不同寻址方式使用一致的迭代顺序。
  auto &vector() {
    // 编译时识别按编号批查，避免访问另一类请求才有的字段。
    if constexpr (std::is_same_v<Req, BatchStatReq>) {
      // 编号向量的下标就是最终响应位置。
      return req_.inodeIds;
    } else {
      // 路径向量中的每个元素都带有自己的解析起点。
      return req_.paths;
    }
  }

  // 为按路径批查中的一项创建带用户权限的解析过程。
  CoTryTask<Inode> resolve(IReadOnlyTransaction &txn, const PathAt &path) {
    // 使用基类解析器，避免递归调用当前单项辅助函数。
    co_return co_await ReadOnlyOperation<Rsp>::resolve(txn, req_.user)
        // 全批共享链接标志和删除可见性策略。
        .inode(path, req_.flags, !this->config().allow_stat_deleted_inodes() /* checkRefCnt */);
  }

  // 在同一个只读事务中分组加载输入，按原顺序收集每项结果。
  CoTryTask<Rsp> run(IReadOnlyTransaction &txn) override {
    XLOGF(DBG, "BatchStatOp::run, req {}", req_);
    // 请求无效时在创建任何子任务前结束。
    CHECK_REQUEST(req_);

    // 根据请求类型固定加载方式和响应表示。
    static constexpr auto byPath = !std::is_same_v<Req, BatchStatReq>;
    // 路径返回具体属性或错误，编号还允许成功但无记录。
    using TaskResultType = std::conditional_t<byPath, Result<Inode>, Result<std::optional<Inode>>>;

    // 两类批查分别取并发上限，最低为一，防止循环无法消费输入。
    size_t concurrent =
        std::max(1u, !byPath ? this->config().batch_stat_concurrent() : this->config().batch_stat_by_path_concurrent());

    // 按完整请求长度预留响应，每轮事务重试都重新累计。
    BatchStatResults<byPath> response(vector().size());
    // 子任务借用同一事务，调用方在进入下一组前等待本组全部结束。
    auto load = [&](const auto &item) -> CoTask<TaskResultType> {
      // 按编号直接读取快照，不经过路径权限和链接数过滤。
      if constexpr (!byPath) {
        // 保留空记录作为单项缺失，读取错误由追加阶段上报。
        return Inode::snapshotLoad(txn, item);
      } else {
        // 路径项需要逐个解析各自的父目录和链接。
        return resolve(txn, item);
      }
    };
    // 迭代器始终指向下一项尚未调度的输入。
    auto iter = vector().begin();
    // 每轮消费一个串行项或一组并发项，直到遍历完整个请求。
    while (iter != vector().end()) {
      // 并发度为一或只剩一项时直接等待，省去任务集合。
      if (concurrent == 1 || std::next(iter) == vector().end()) {
        // 消费当前项并立即检查是否出现需要终止整批的错误。
        CO_RETURN_ON_ERROR(response.append(co_await load(*iter++)));
        // 串行项已追加，下一轮从递增后的迭代器继续。
        continue;
      }
      // 当前分组独占任务容器，避免同时启动整批输入。
      std::vector<CoTask<TaskResultType>> tasks;
      // 预留数量受并发上限和剩余项数共同约束。
      tasks.reserve(std::min(concurrent, static_cast<size_t>(vector().end() - iter)));
      // 按输入顺序加入任务，组满或输入耗尽时停止。
      while (iter != vector().end() && tasks.size() < concurrent) {
        // 创建一个加载任务并把迭代器推进到下一项。
        tasks.push_back(load(*iter++));
      }
      // 将任务移交并发收集器，等待整组完成并按提交顺序取得结果。
      auto results = co_await folly::coro::collectAllRange(std::move(tasks));
      // 按输入顺序追加，避免完成先后改变响应下标。
      for (auto &result : results) {
        // 整批级错误会放弃当前累计结果，尚未调度的分组不会启动。
        CO_RETURN_ON_ERROR(response.append(std::move(result)));
      }
    }

    // 所有分组处理完毕后才发布计数并转移向量。
    co_return Rsp(response.finish());
  }

 private:
  // 借用请求中的编号或路径集合，避免为每轮尝试复制整个批次。
  const Req &req_;
};

// BatchStatOp by inode id over the meta cache: ids need no resolution, so the
// whole request is one bulk load, misses included.
// 按编号批查先批量验证客户端副本，仅加载其余编号并恢复原顺序。
class CachedBatchStatOp : public ReadOnlyOperation<BatchStatRsp> {
 public:
  // 缓存归服务持有，请求由调度协程持有，两者覆盖本轮异步加载。
  CachedBatchStatOp(MetaStore &meta, MetaCache &cache, const BatchStatReq &req)
      : ReadOnlyOperation<BatchStatRsp>(meta),
        cache_(cache),
        req_(req) {}

  // 与无缓存的编号批查使用相同 RPC 和用户标签。
  OPERATION_TAGS(req_);

  // 分开保存原始位置与实际加载位置，避免部分命中导致结果错位。
  CoTryTask<BatchStatRsp> run(IReadOnlyTransaction &txn) override {
    XLOGF(DBG, "CachedBatchStatOp::run, req {}", req_);
    // 先执行批查请求自身的有效性检查。
    CHECK_REQUEST(req_);

    // Judge the client's copies first: one directory read and no local LRU
    // access. Only the others are loaded.
    // 保留完整编号序列，后续两次筛选和最终回填都以此为准。
    const auto &ids = req_.inodeIds;
    // 每个原始下标默认需要重新加载，只有明确验证成功才跳过。
    std::vector<bool> current(ids.size(), false);
    // 版本向量必须与编号逐项对齐，否则忽略所有客户端标签。
    if (req_.cachedVersions.size() == ids.size()) {
      // 紧凑保存有版本的键，供一次批量验证。
      std::vector<String> keys;
      // 与键一一对应地保存客户端持有的读版本。
      std::vector<uint64_t> versions;
      // 记录紧凑数组到原请求下标的映射。
      std::vector<size_t> judged;
      // 按原始位置筛选客户端实际持有副本的项。
      for (size_t index = 0; index < ids.size(); ++index) {
        // 零版本不能验证，保留默认的重新加载状态。
        if (!req_.cachedVersions[index]) continue;
        // 用当前位置的编号编码校验键。
        keys.push_back(Inode::packKey(ids[index]));
        // 追加该键对应的非零版本。
        versions.push_back(req_.cachedVersions[index]);
        // 保留原下标，即使同一编号重复出现也能分别回填。
        judged.push_back(index);
      }
      // 没有可验证的版本时省去校验服务访问。
      if (!keys.empty()) {
        // 一次检查全部候选键，返回顺序与压缩后的键序列一致。
        const auto verdicts = co_await cache_.clientCopies(keys, versions);
        // 只收集实际复用的键供客户端命中计数。
        std::vector<String> used;
        // 遍历校验结果，通过原下标映射恢复每项状态。
        for (size_t position = 0; position < judged.size(); ++position) {
          // 按请求位置保存判定，不能直接拿紧凑位置索引完整向量。
          current[judged[position]] = verdicts[position];
          // 校验成功的键无需再加载，可移交给统计集合。
          if (verdicts[position]) used.push_back(std::move(keys[position]));
        }
        // 已复用项单独记账，剩余项由服务端缓存加载时计量。
        MetaCache::countClientCopies(used, access());
      }
    }
    // 保存必须重新读取的编号，顺序与原输入中未命中的位置一致。
    std::vector<InodeId> loadIds;
    // 再次按原下标扫描，使后续回填只需一个顺序游标。
    for (size_t index = 0; index < ids.size(); ++index)
      // 没有副本或副本过期的编号都进入实际读取列表。
      if (!current[index]) loadIds.push_back(ids[index]);
    // 批量加载筛选后的编号，底层并发至少为一，结果与筛选顺序对应。
    auto loaded = co_await cache_.inodes(txn, loadIds, std::max(1u, config().batch_stat_concurrent()), access());

    // 仅对真正加载的项累计类型和缺失数。
    BatchStatResults<false> response(loaded.size());
    // 将读取版本与属性分开保存，稍后按同一游标取回。
    std::vector<uint64_t> versions;
    // 每个加载结果占一个版本位置，包括空记录。
    versions.reserve(loaded.size());
    // 按加载次序拆出版本和可选属性，不打乱二者对应关系。
    for (auto &inode : loaded) {
      // append() reports a failed item.
      // 失败项先以零占位，具体错误由随后的追加传播。
      versions.push_back(inode ? inode->version : 0);
      // 成功时移交可能为空的属性，失败时保留底层错误码。
      auto value = inode ? Result<std::optional<Inode>>(std::move(inode->value)) : makeError(std::move(inode).error());
      // 任一编号读取失败就中止本轮，不发布部分响应。
      CO_RETURN_ON_ERROR(response.append(std::move(value)));
    }
    // 完成实际读取项的统计并取得紧凑属性向量。
    auto inodes = response.finish();
    // 构造包含全部原始位置的批查响应。
    BatchStatRsp rsp;
    // 未填入属性的槽位保持为空，含义由配套版本决定。
    rsp.inodes.resize(ids.size());
    // 默认版本为零，空属性配零表示缺失而非复用。
    rsp.versions.resize(ids.size());
    // 原下标每轮前进，紧凑游标只在消耗实际加载项后前进。
    for (size_t index = 0, position = 0; index < ids.size(); ++index) {
      // 已验证的客户端副本无需重复传输属性。
      if (current[index]) {
        // 回送该位置原非零版本，客户端据此解码持有的副本。
        rsp.versions[index] = req_.cachedVersions[index];
        // 复用项没有进入加载向量，不能推进紧凑游标。
        continue;
      }
      // 取出与当前未命中位置对应的下一个实际读取结果。
      auto &inode = inodes[position];
      // 仅为存在的对象请求标签，已脱链对象即使返回也不会获发标签。
      if (inode) rsp.versions[index] = meta_.labelOf(*inode, versions[position]);
      // 将可选属性放回原始位置，保留缺失项与重复编号。
      rsp.inodes[index] = std::move(inode);
      // 同步推进属性和版本共用的加载游标。
      ++position;
    }
    // 返回与输入等长的两组数据，供客户端逐项还原。
    co_return rsp;
  }

 private:
  // Each item counts once in meta_cache.inode_access: `client` when its copy
  // was current, otherwise the outcome of its local lookup.
  // 批查所有键共用调用类别和用户，避免把单项计为独立查询。
  MetaCache::Access access() const { return {MetaCache::Caller::BatchStat, req_.user.uid}; }

  // 服务持有的缓存负责批量版本校验与属性读取。
  MetaCache &cache_;
  // 原请求同时提供编号和客户端标签，回填完成前必须保持有效。
  const BatchStatReq &req_;
};

// 根据当前缓存可读状态为单项查询选择实现。
MetaStore::OpPtr<StatRsp> MetaStore::stat(const StatReq &req) {
  // 缓存就绪时允许尝试条件查询，具体请求仍可在运行时回退。
  if (auto *cache = readCache()) return std::make_unique<CachedStatOp>(*this, *cache, req);
  // 未启用或尚未就绪时直接使用普通快照解析。
  return std::make_unique<StatOp>(*this, req);
}

// 为按编号批查选择批量缓存加载或事务快照加载。
MetaStore::OpPtr<BatchStatRsp> MetaStore::batchStat(const BatchStatReq &req) {
  // 缓存可读时先验证客户端提供的各项版本。
  if (auto *cache = readCache()) return std::make_unique<CachedBatchStatOp>(*this, *cache, req);
  // 无缓存时按并发配置分组读取编号，不生成条件版本。
  return std::make_unique<BatchStatOp<BatchStatReq, BatchStatRsp>>(*this, req);
}

// 按路径批查统一使用路径解析器，逐项保留可返回的路径错误。
MetaStore::OpPtr<BatchStatByPathRsp> MetaStore::batchStatByPath(const BatchStatByPathReq &req) {
  // 指定路径请求和响应类型，使模板选择逐路径解析分支。
  return std::make_unique<BatchStatOp<BatchStatByPathReq, BatchStatByPathRsp>>(*this, req);
}

}  // namespace hf3fs::meta::server
