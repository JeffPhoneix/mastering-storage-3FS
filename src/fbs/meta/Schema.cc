#include "fbs/meta/Schema.h"

#include <algorithm>
#include <fmt/core.h>
#include <folly/Overload.h>
#include <folly/logging/xlog.h>
#include <limits>
#include <span>
#include <variant>
#include <vector>

#include "common/utils/Result.h"
#include "common/utils/Shuffle.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/mgmtd/MgmtdTypes.h"

// #ifndef TRACK_OFFSET_FOR_CHAIN
// // it's best to be a prime number, so each track can start from different chains
// #define TRACK_OFFSET_FOR_CHAIN 7
// #endif

namespace hf3fs::meta {

// 路径查找传入目录搜索权限，打开已有文件时则按访问模式核对文件权限位。
Result<Void> Acl::checkPermission(const UserInfo &user, AccessType type) const {
  // 将请求的读写执行组合转换为与文件模式同位置的掩码。
  uint32_t permNeeded = 0;
  // UID 为零时跳过普通模式位限制。
  if (user.uid == 0)
    // 空掩码必然通过下方的包含检查，其他 inode 标记由调用方另查。
    permNeeded = 0;
  // 属主优先匹配，即使同时属于文件所在组也不再看组权限。
  else if (user.uid == uid)
    // 把访问位移到属主的三个位上。
    permNeeded = type << 6;  // owner
  // 主组或附加组命中时采用属组权限。
  else if (user.inGroup(gid))
    // 组权限位比其他用户的权限位高三位。
    permNeeded = type << 3;  // group
  // 未命中属主和属组时只检查其他用户权限。
  else
    // 访问类型已与最低三位对齐。
    permNeeded = type;
  // 任一请求位缺失即拒绝，不能用其他组别的权限补足。
  if ((perm & permNeeded) != permNeeded) {
    // 保留实际模式、身份与请求访问类型，便于定位被拒绝的权限位。
    auto msg = fmt::format("acl {{uid: {}, gid: {}, perm: {:04o}}}, user {} has no perm for {}",
                           uid.toUnderType(),
                           gid.toUnderType(),
                           perm.toUnderType(),
                           user,
                           (int)type);
    XLOGF(DBG, msg);
    // 将拒绝原因交给打开、创建等上层操作。
    return makeError(MetaCode::kNoPermission, std::move(msg));
  }
  // 当前权限组已覆盖全部请求位。
  return Void{};
}

// 递归删除还要核对不可变标记、属主限制和完整目录访问权限。
Result<Void> Acl::checkRecursiveRmPerm(const UserInfo &user, bool owner) const {
  // 先检查不可变标记，连根用户也不能绕过这一关。
  if (iflags & FS_IMMUTABLE_FL) {
    // 在继续遍历目录树前拒绝删除不可变对象。
    return makeError(MetaCode::kNoPermission, "immutable");
  }
  // 开启强制属主检查或设置粘滞位时，非根用户必须是属主。
  if (!user.isRoot() && (owner || (perm & S_ISVTX)) && user.uid != uid) {
    // 此时即使模式位允许其他用户写入也不能递归删除。
    return makeError(MetaCode::kNoPermission, "not owner");
  }
  // 枚举子项、修改目录和穿越路径分别需要读、写、执行权限。
  auto rwx = AccessType::READ | AccessType::WRITE | AccessType::EXEC;
  // 复用普通权限分组规则，三种访问能力缺一不可。
  if (!checkPermission(user, rwx)) {
    // 把模式位不足与前面的属主限制区分开来。
    return makeError(MetaCode::kNoPermission, "no rwx perm");
  }
  // 全部条件满足后，调用方才可继续处理该目录。
  return Void{};
}

// 将文件字节偏移编码为存储键，主副布局各用自己的块大小和版本。
Result<ChunkId> File::getChunkId(InodeId id, uint64_t offset, LayoutType layoutType) const {
  // 选择副布局前调用者须确认其存在，此处直接取可选值。
  auto &currentLayout = (layoutType == LayoutType::PRIMARY) ? layout : secondaryLayout.value();
  // 块大小为零时无法把字节位置换算成块号。
  if (!currentLayout.chunkSize) {
    XLOGF(CRITICAL, "File {} chunkSize == 0.", *this);
    // 将无效布局返回给拆分读写请求的调用方。
    return makeError(MetaCode::kInvalidFileLayout, "chunk size = 0");
  }
  // 向下取整得到包含该字节的零基块号，块内偏移不参与键编码。
  auto chunk = offset / currentLayout.chunkSize;
  // 在缩窄为四字节块号之前检查上界。
  if (chunk > std::numeric_limits<uint32_t>::max()) {
    XLOGF(CRITICAL, "File {} ,offset {}, chunk {} > uint32_max", *this);
    // 拒绝超过编码范围的偏移，避免与已有低位块号冲突。
    return MAKE_ERROR_F(MetaCode::kFileTooLarge, "offset {} chunk id {} > uint32_max", offset, chunk);
  }
  // 同一文件迁移前后的块靠布局版本隔离。
  return ChunkId(id, currentLayout.version, chunk);
}

// 把与块键相同的文件偏移解析为存储客户端需要的链号。
Result<ChainId> File::getChainId(const Inode &inode,
                                 size_t offset,
                                 const flat::RoutingInfo &routingInfo,
                                 LayoutType layoutType) const {
  // 路由必须沿用生成块键的那份布局，副布局须由调用者事先确认。
  auto &currentLayout = (layoutType == LayoutType::PRIMARY) ? layout : secondaryLayout.value();
  // 块大小决定块号，条带宽度决定槽号，任一为零都无法寻址。
  if ((!currentLayout.chunkSize || !currentLayout.stripeSize)) {
    XLOGF(CRITICAL,
          "File {} chunkSize {}, stripeSize {}.",
          inode.id,
          currentLayout.chunkSize,
          currentLayout.stripeSize);
    // 根据先失败的条件报告布局缺少的参数。
    return makeError(MetaCode::kInvalidFileLayout, !currentLayout.chunkSize ? "empty chunksize" : "empty stripesize");
  }
  // 用块号选择布局槽位，取出带表版本的链引用。
  auto ref = currentLayout.getChainOfChunk(inode, offset / currentLayout.chunkSize);
  // 路由快照可解析直接链号，也可按表版本查找索引。
  auto cid = routingInfo.getChainId(ref);
  // 表或索引不可解析时尚不能为该段 I/O 指定存储目标。
  if (!cid) {
    // 将失败的引用和原始字节偏移一起带回。
    auto msg = fmt::format("Cannot find ChainId by {}, offset is {}", ref, offset);
    XLOG(ERR, msg);
    // 交由上层处理路由未就绪，避免发送到猜测的目标。
    return makeError(MgmtdClientCode::kRoutingInfoNotReady, msg);
  }
  // 链号只确定副本链，具体读写目标由存储客户端按当轮路由选择。
  return *cid;
}

// 构造未指定表版本的目录模板，保留块字节数和所需宽度。
Layout Layout::newEmpty(ChainTableId table, uint32_t chunk, uint32_t stripe) {
  // 表版本零允许查最新表，空分支表示尚未分配具体链。
  return {table, ChainTableVersion(0), chunk, stripe, Layout::Empty()};
}

// 目录模板也可携带指定的链表版本。
Layout Layout::newEmpty(ChainTableId table, ChainTableVersion tableVer, uint32_t chunk, uint32_t stripe) {
  // 原样保留版本约束，仍将链分配推迟到布局具体化时。
  return {table, tableVer, chunk, stripe, Layout::Empty()};
}

// 用调用方给定顺序的表内索引建立显式布局。
Layout Layout::newChainList(ChainTableId table,
                            ChainTableVersion tableVer,
                            uint32_t chunk,
                            std::vector<uint32_t> chains) {
  // 先取列表长度作为总宽度，再把列表所有权移入布局。
  return {table, tableVer, chunk, (uint32_t)chains.size(), ChainList{std::move(chains)}};
}

// 为已知实际链号的调用者构造无需查表的布局。
Layout Layout::newChainList(uint32_t chunk, std::vector<flat::ChainId> chains) {
  // 直接链号与表内索引共用同一个整数向量编码。
  std::vector<uint32_t> idList;
  // 每个输入链号对应一个槽位，按原数量预留空间。
  idList.reserve(chains.size());
  // 顺序保留调用者给定的放置关系。
  for (auto c : chains) {
    // 取出强类型链号中的数值写入显式列表。
    idList.push_back(c);
  }
  // 表号和版本同时为零时，路由层将列表元素直接解释为链号。
  return {ChainTableId(0), ChainTableVersion(0), chunk, (uint32_t)chains.size(), ChainList{std::move(idList)}};
}

// 用起始索引、宽度和一次选定的随机种子描述连续链区间。
Layout Layout::newChainRange(ChainTableId table,
                             ChainTableVersion tableVer,
                             uint32_t chunk,
                             uint32_t stripe,
                             uint32_t baseChainIndex) {
  // 新建时生成种子，重读布局时依靠保存的种子复现排列。
  auto chains = ChainRange(baseChainIndex, ChainRange::Shuffle::STD_SHUFFLE_MT19937, folly::Random::rand64());
  // 宽度保存在外层，区间无需逐个持久化链索引。
  return Layout{table, tableVer, chunk, stripe, chains};
}

// 先校验通用寻址参数，再按链表示检查模板或实际数据布局。
Result<Void> Layout::valid(bool allowEmpty) const {
// 各分支都用同一错误码返回具体的布局约束违反原因。
#define INVALID_LAYOUT(msg) makeError(MetaCode::kInvalidFileLayout, msg)
  // 块字节数必须非零，当前没有强制要求二的幂。
  if (chunkSize == 0) return INVALID_LAYOUT("chunksize is 0");
  // if (!folly::isPowTwo(chunkSize.u64())) return INVALID_LAYOUT("chunksize should be power of 2.");
  // 零宽度既无法取模也无法定位任何链槽。
  if (stripeSize == 0) return INVALID_LAYOUT("stripesize is 0");
  // 配额和增长倍数必须成对满足普通、禁用或渐进策略约束。
  if (!validStripePolicy(stripeQuotaChunks, stripeGrowthFactor))
    // 在进入槽位计算前拒绝可能使宽度无法增长的参数。
    return INVALID_LAYOUT("stripe quota/growth must be (0,0), (255,255), or Q=1..254,G=2..254");
  // 空分支只记录分配意图，还没有可用于文件读写的链。
  auto checkEmptyLayout = [&](const Empty &) -> Result<Void> {
    // 文件操作传入假值，禁止用目录模板直接访问块。
    if (!allowEmpty) return INVALID_LAYOUT("empty layout");
    // 未分配链的模板必须指定将来从哪张表选链。
    if (tableId == ChainTableId(0)) return INVALID_LAYOUT("invalid chain table 0");
    // 空模板可暂不固定链表版本。
    return VALID;
  };
  // 区间的起点和排列需要在明确的链表版本上解释。
  auto checkChainRange = [&](const ChainRange &range) -> Result<Void> {
    // 区间模式不能用表号零表示直接链号。
    if (tableId == 0) return INVALID_LAYOUT("invalid chain table 0");
    // 固定版本使区间索引不会随着最新表变化而改指其他链。
    if (tableVersion == 0) return INVALID_LAYOUT("invalid chain table version 0 for ChainRange.");
    // 链表从一编号，零不能作为区间起点。
    if (range.baseIndex == 0) return INVALID_LAYOUT("base index is 0");
    // 这里只检查区间描述，实际链号留给路由快照解析。
    return VALID;
  };
  // 显式列表既承载表内索引也承载直接链号。
  auto checkChainList = [&](const ChainList &list) -> Result<Void> {
    // 比较从左向右结合，实际在版本号等于布尔值 (tableId == 0) 时拒绝列表。
    if (tableId == 0 != tableVersion == 0)
      // 例如表号为零时拒绝版本 1，却不会在这里拒绝版本 2。
      return INVALID_LAYOUT(
          fmt::format("invalid chain table {} version {}", tableId.toUnderType(), tableVersion.toUnderType()));
    // 每个槽位必须恰好有一个对应元素。
    if (stripeSize != list.chainIndexes.size())
      // 宽度不符会让按槽取链失去依据，直接拒绝。
      return INVALID_LAYOUT(fmt::format("chain list size {} != stripesize {}", list.chainIndexes.size(), stripeSize));
    // 遍历全部元素，只要出现零就判定列表不合法。
    if (std::any_of(list.chainIndexes.begin(), list.chainIndexes.end(), [](auto v) { return v == 0; }))
      // 避免把保留值零交给链路由。
      return INVALID_LAYOUT("chain list contains chain index 0");
    // 索引数量和值通过结构检查，尚未查询管理服务的路由表。
    return VALID;
  };
  // 变体失去活动分支属于内部异常，无法继续分派。
  XLOGF_IF(FATAL, chains.valueless_by_exception(), "Chains is valueless");
  // 只执行当前链表示对应的检查，并原样返回结果。
  return folly::variant_match(chains, checkEmptyLayout, checkChainRange, checkChainList);
#undef INVALID_LAYOUT
}

// 首次按给定宽度展开链区间，后续访问借用同一份索引序列。
std::span<const uint32_t> Layout::ChainRange::getChainIndexList(size_t stripe) const {
  // 同一区间的并发读取通过 DelayedInit 共用展开结果，缓存不按传入宽度区分。
  const auto &list = chains.try_emplace_with([&]() -> std::vector<uint32_t> {
    // 按布局总宽度创建临时序列，不能只展开动态授权前缀。
    std::vector<uint32_t> chains(stripe);
    // 先填充连续索引，之后再按持久化策略重排。
    for (uint32_t i = 0; i < stripe; i++) {
      // 将零基槽偏移加到从一开始的表内起点。
      uint32_t index = baseIndex + i;
      // 在重排前固定该槽位初始索引。
      chains[i] = index;
    }
    // 读取保存的算法标记，使不同读者遵循同一排列约定。
    switch (shuffle) {
      // 未启用打乱时保留原区间顺序。
      case NO_SHUFFLE:
        break;
      // 已打乱的布局必须复现创建时的排列。
      case STD_SHUFFLE_MT19937: {
        // 种子及构建所用的兼容洗牌算法共同决定最终槽位顺序。
        hf3fs_shuffle(chains, seed);
        break;
      }
      // 未知算法不能安全退回顺序映射，否则会读错链。
      default:
        // 直接终止以避免按未知规则继续定位数据。
        XLOGF(FATAL, "Unknown shuffle func {}", (int)shuffle);
    }
    // 完整生成后交给延迟初始化对象保存。
    return chains;
  });
  // 同一区间的缓存只能对应一个宽度，宽度变化会破坏槽位映射。
  XLOGF_IF(FATAL, stripe != list.size(), "stripe {} != list {}", stripe, list.size());
  // 视图借用缓存中的向量，使用期间不能销毁区间或通过赋值重建它。
  return std::span<const uint32_t>(list);
}

// 统一提供按槽位排列的只读链序列，避免为显式列表额外复制。
std::span<const uint32_t> Layout::getChainIndexList() const {
  // 无活动分支时无法判断应从哪里取得索引。
  XLOGF_IF(FATAL, chains.valueless_by_exception(), "Chains is valueless");
  // 由当前表示决定返回缓存、原列表还是空视图。
  return folly::variant_match(
      chains,
      // 连续区间按完整宽度展开后才可选取动态前缀。
      [&](const ChainRange &range) { return range.getChainIndexList(stripeSize); },
      // 显式列表已具有最终顺序，直接借用其存储。
      [&](const ChainList &list) { return std::span<const uint32_t>(list.chainIndexes); },
      // 空模板不提供任何可寻址的槽位。
      [&](auto) { return std::span<const uint32_t>(); });
}

namespace {
// 映射函数要求调用者已校验宽度与增长规则，违反前提时终止。
void checkStripeMapping(const Layout &layout) {
  // 防止零宽度取模或渐进阶段因非法倍数无法推进。
  XLOGF_IF(FATAL,
           !layout.stripeSize || !Layout::validStripePolicy(layout.stripeQuotaChunks, layout.stripeGrowthFactor),
           "Invalid stripe mapping: Q={}, G={}, W={}",
           layout.stripeQuotaChunks,
           layout.stripeGrowthFactor,
           layout.stripeSize);
}
}  // namespace

// 将全局块号映射为链序列的零基槽位，无需读取文件当前授权宽度。
uint32_t Layout::chainSlot(uint64_t chunkIndex) const {
  // 在计算阶段边界前确认总宽度和策略可用。
  checkStripeMapping(*this);
  // 普通布局从第一块开始就在全部槽位间轮转。
  if (!progressiveStripe()) return chunkIndex % stripeSize;
  // 初始配额按槽位计，先提升到 64 位再乘总宽度。
  const uint64_t quota = stripeQuotaChunks;
  // 全部槽位各分到一份配额后，初始分配阶段结束。
  const uint64_t full = quota * stripeSize;
  // 超过初始总配额的块从槽零起在全宽范围轮转。
  if (chunkIndex >= full) return (chunkIndex - full) % stripeSize;
  // 例如配额为 2、增长倍数为 3、总宽度为 5 时，前两块用槽 0，随后四块轮用槽 1、2。
  uint64_t previous = 0, width = 1;
  // 块号达到当前阶段排他上界时继续扩大累计宽度。
  while (chunkIndex >= quota * width) {
    // 记下已用槽位数，新阶段只在其后的槽位中分配。
    previous = width;
    // 按倍数扩展，最后一阶段可被总宽度截短。
    width = std::min<uint64_t>(stripeSize, width * stripeGrowthFactor);
  }
  // 减去已分配的块数，在新增槽位间轮转后加回槽位起点。
  return previous + (chunkIndex - quota * previous) % (width - previous);
}

// 把所需槽位数向上对齐到布局能授权的阶段宽度。
uint32_t Layout::roundStripe(uint64_t required) const {
  // 保证增长循环可以推进且最终有非零上限。
  checkStripeMapping(*this);
  // 需求超过布局容量时只需授权全部槽位。
  required = std::min<uint64_t>(required, stripeSize);
  // 普通模式允许任意前缀宽度，零需求也原样保留。
  if (!progressiveStripe()) return required;
  // 渐进布局最小阶段为一条链，零需求也从一开始。
  uint64_t width = 1;
  // 逐级增长到首个覆盖需求的阶段，末级不越过总宽度。
  while (width < required) width = std::min<uint64_t>(stripeSize, width * stripeGrowthFactor);
  // 返回累计授权宽度，供扩展动态条带时使用。
  return width;
}

// 根据写入或截断的排他末端字节偏移计算所需宽度。
uint32_t Layout::stripeForEndOffset(uint64_t endOffset) const {
  // 先确保配额和增长倍数可用于阶段换算。
  checkStripeMapping(*this);
  // 块容量为零会使后续的字节配额除法无效。
  XLOGF_IF(FATAL, !chunkSize, "Invalid stripe mapping: chunkSize is zero");
  // 普通布局每槽按一块计，渐进布局每槽按初始配额计，换算后 quantum 的单位为字节。
  const uint64_t quantum = chunkSize.u64() * (progressiveStripe() ? stripeQuotaChunks : 1);
  // 商加非零余数标志实现向上取整，恰好落在边界时不多开一档。
  return roundStripe(endOffset / quantum + (endOffset % quantum != 0));
}

// 把动态授权宽度换成第一个未授权块号，供越界检查使用。
uint64_t Layout::authorizedChunks(uint32_t stripe) const {
  // 上界计算沿用槽位映射所要求的策略约束。
  checkStripeMapping(*this);
  // 零表示未启用动态限制，全宽允许继续轮转，两者都不限制块号。
  if (!stripe || stripe >= stripeSize) return std::numeric_limits<uint64_t>::max();
  // 部分授权只能覆盖当前各槽位的初始配额，乘法按六十四位计算。
  return uint64_t(stripe) * (progressiveStripe() ? stripeQuotaChunks : 1);
}

// 将文件块号映射为包含表号、版本及索引的链引用。
ChainRef Layout::getChainOfChunk(const Inode &inode, size_t chunkIndex) const {
  // 获取与文件布局绑定的完整槽位顺序。
  const auto chains = getChainIndexList();
  // 空表或宽度不一致会使槽位访问无效，使用 inode 报告现场。
  XLOGF_IF(FATAL,
           (!stripeSize || chains.empty() || chains.size() != stripeSize),
           "Inode {}'s layout is invalid",
           inode);
  // 先按块号求槽位，再从可能已打乱的序列取链索引。
  auto stripe = chainSlot(chunkIndex);
  // 保留表版本交给路由层，避免将槽号直接当作链号。
  return ChainRef{tableId, tableVersion, chains[stripe]};
}

}  // namespace hf3fs::meta
