#pragma once

#include <atomic>
#include <boost/filesystem/path.hpp>
#include <cstdint>
#include <fmt/core.h>
#include <folly/Overload.h>
#include <folly/Random.h>
#include <folly/lang/Bits.h>
#include <folly/logging/xlog.h>
#include <folly/synchronization/DelayedInit.h>
#include <limits>
#include <linux/fs.h>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "common/app/ClientId.h"
#include "common/serde/Serde.h"
#include "common/serde/SerdeComparisons.h"
#include "common/utils/MagicEnum.hpp"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/StrongType.h"
#include "common/utils/UtcTimeSerde.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/mgmtd/ChainRef.h"
#include "fbs/mgmtd/ChainTable.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/RoutingInfo.h"
#include "fbs/storage/ChunkIdPrefix.h"

// SetAttr 将负一微秒识别为使用当前时间的请求，写入前再替换为实际时间。
#define SETATTR_TIME_NOW hf3fs::UtcTime::fromMicroseconds(-1)

namespace hf3fs::meta {

// 文件访问最终把链号交给存储客户端。
using flat::ChainId;
// 布局先生成链引用，由路由快照解析具体链号。
using flat::ChainRef;
// 链表编号决定索引所属的表。
using flat::ChainTableId;
// 链表版本约束索引映射，与块键中的布局版本分开编码。
using flat::ChainTableVersion;

// 文件块键为布局版本保留两字节，使主副布局可在同一文件号下共存。
STRONG_TYPEDEF(uint16_t, LayoutVersion);

// inode 与目录项共享的访问控制信息，目录项可用它检查路径访问权限。
struct Acl {
  // 属主身份决定是否选用模式中的属主权限位。
  SERDE_STRUCT_FIELD(uid, Uid(0));
  // 与请求者主组和附加组匹配，决定是否采用属组权限位。
  SERDE_STRUCT_FIELD(gid, Gid(0));
  // 保存访问模式及粘滞位等标志，默认不授予读写执行权限。
  SERDE_STRUCT_FIELD(perm, Permission(0));
  // 保存不可变等 Linux inode 标志，独立于文件内部状态。
  SERDE_STRUCT_FIELD(iflags, IFlags(0));

 public:
  // 默认值供反序列化填充，尚未设置具体创建者权限。
  Acl() = default;
  // 按创建时确定的属主、属组与模式构造，未指定标志时无额外限制。
  Acl(Uid uid, Gid gid, Permission perm, IFlags iflags = IFlags(0))
      : uid(uid),
        gid(gid),
        perm(perm),
        iflags(iflags) {}

  // 根目录允许其他用户读取和穿越，设置不可变标志以限制删除。
  static Acl root() { return Acl(Uid(0), Gid(0), Permission(0755), IFlags(FS_IMMUTABLE_FL)); }
  // GC 根目录仅给属主开放访问位，同样标记为不可变。
  static Acl gcRoot() { return Acl(Uid(0), Gid(0), Permission(0700), IFlags(FS_IMMUTABLE_FL)); }

  // 只核对模式位，UID 为零时通过，写打开还须在外层检查不可变标志和迁移状态。
  Result<Void> checkPermission(const UserInfo &user, AccessType type) const;

  // 递归删除还检查不可变和粘滞位，owner 为真时强制非根用户为属主。
  Result<Void> checkRecursiveRmPerm(const UserInfo &user, bool owner) const;

  // 同时比较属主、属组、模式和 inode 标志。
  bool operator==(const Acl &o) const { return serde::equals(*this, o); }
};

// 布局寻址只借用节点引用，完整定义在各节点类型之后。
struct Inode;
// 描述字节如何分块、块号如何选槽及槽位对应哪张表的哪条链。
struct Layout {
  // 区分尚未分配的模板与两种可展开的链表示。
  enum class Type {
    // 只保存分配参数，尚无可供块读写使用的索引。
    Empty,
    // 从连续区间和种子恢复各槽位的链顺序。
    ChainRange,
    // 按持久化的显式列表直接取链。
    ChainList,
  };
  // 空分支没有附加数据，块大小和宽度仍由外层布局携带。
  struct Empty {
    // 供布局访问器从活动分支取得类型。
    static constexpr auto kType = Type::Empty;
    // 允许序列化框架按可复制类型处理这个占位分支。
    using is_serde_copyable = void;
    // 可读表示用固定文本标识尚未选链。
    std::string serdeToReadable() const { return "empty"; }
    // 已选中空分支时无需从文本提取任何参数。
    static Result<Empty> serdeFromReadable(std::string_view) { return Empty{}; }
    // 所有空分支等价，布局差异由外层字段决定。
    bool operator==(const Empty &) const { return true; }
  };

  // 仅持久化恢复区间排列所需的参数，展开后的列表留在内存。
  struct ChainRange {
    // 算法标记决定保留连续顺序还是用种子重排。
    enum Shuffle : uint8_t { NO_SHUFFLE = 0, STD_SHUFFLE_MT19937 };

    // 从一开始的链表起点，连续取外层条带宽度个索引。
    SERDE_STRUCT_FIELD(baseIndex, uint32_t(0));  // start from 1, because ChainRef used 1-based index
    // 默认按原顺序展开，新建随机区间会显式指定洗牌算法。
    SERDE_STRUCT_FIELD(shuffle, Shuffle(0));
    // 重读时复用该种子，避免每次访问重新随机放置块。
    SERDE_STRUCT_FIELD(seed, uint64_t(0));
    // 延迟初始化缓存由区间对象持有，常量访问也可首次构造，不进入序列化字段。
    mutable folly::DelayedInit<std::vector<uint32_t>> chains;

   public:
    // 供变体访问器识别需要展开的区间。
    static constexpr auto kType = Type::ChainRange;
    // 默认起点为零，反序列化填充后才能作为有效布局使用。
    ChainRange() = default;
    // 只保存起点、算法和种子，索引向量推迟到首次寻址时构造。
    ChainRange(uint32_t baseIndex, Shuffle shuffle, uint64_t seed)
        : baseIndex(baseIndex),
          shuffle(shuffle),
          seed(seed),
          chains() {
      // 显式构造时立即拒绝无法用于链表寻址的零起点。
      XLOGF_IF(FATAL, baseIndex == 0, "ChainRange use 1-based index");
    }
    // 拷贝仅复制排列参数，新对象独立建立缓存。
    ChainRange(const ChainRange &o)
        : ChainRange(o.baseIndex, o.shuffle, o.seed) {}
    // 赋值通过重新构造区间使旧排列不再参与后续寻址。
    ChainRange &operator=(const ChainRange &o) {
      // 自赋值必须避开原位重建，防止覆盖仍要读取的参数。
      if (&o != this) {
        // 在原地址调用拷贝构造，不继承源对象的延迟初始化状态。
        new (this) ChainRange(o);
      }
      // 返回当前对象，后续访问按新参数展开。
      return *this;
    }

    // 调用者须始终传同一总宽度，所得只读视图依赖区间对象存活。
    std::span<const uint32_t> getChainIndexList(size_t stripe) const;
    // 比较持久化参数，缓存是否已展开不影响布局等价性。
    bool operator==(const ChainRange &o) const { return serde::equals(*this, o); }
  };

  // 显式保存槽位顺序，既能表示表内索引，也能直接保存链号。
  struct ChainList {
    // 下标是零基槽位，查表时路由层将元素减一后按表长取模，直接链号则原样使用。
    SERDE_STRUCT_FIELD(chainIndexes, std::vector<uint32_t>());  // start from 1 because ChainRef use 1 based index

   public:
    // 让寻址代码识别可直接借用的列表分支。
    static constexpr auto kType = Type::ChainList;
    // 相同元素若顺序不同会改变放置结果，按序列比较。
    bool operator==(const ChainList &o) const { return serde::equals(*this, o); }
  };

  // make sure uint64_t is used in file length/offset calculate
  // 块容量以四字节存储，参与文件偏移运算时默认提升到八字节。
  class ChunkSize {
   public:
    // 二进制编码可直接复制容量字段。
    using is_serde_copyable = void;
    // 参数以字节为单位，默认零值需由布局校验拒绝。
    ChunkSize(uint32_t val = 0)
        : val_(val) {}

    // 为需要窄整数的块级接口提供原始容量。
    uint32_t u32() const { return val_; }
    // 计算跨块字节位置时显式取得宽整数。
    uint64_t u64() const { return val_; }
    // 隐式运算也使用宽类型，避免块号与容量相乘时过早溢出。
    operator uint64_t() const { return val_; }
    // 可读编码只输出字节数，不暴露包装类结构。
    constexpr uint32_t serdeToReadable() const { return val_; }
    // 从数值恢复容量，合法性留给所属布局判断。
    static Result<ChunkSize> serdeFromReadable(uint32_t val) { return ChunkSize(val); }

   private:
    // 保留原有四字节字段宽度以兼容布局编码。
    uint32_t val_;
  };
  // 编译期检查容量包装未引入额外存储字节。
  static_assert(sizeof(ChunkSize) == sizeof(uint32_t));

  // 表号与版本都为零时，显式列表直接给出链号。
  SERDE_STRUCT_FIELD(tableId, ChainTableId());
  // 指定索引所依据的表版本，查表时零表示最新版本。
  SERDE_STRUCT_FIELD(tableVersion, ChainTableVersion());
  // 每个文件块的容量，决定字节偏移到块号的换算。
  SERDE_STRUCT_FIELD(chunkSize, ChunkSize(0));
  // 完整布局的槽位总数，动态授权只使用其中的前缀。
  SERDE_STRUCT_FIELD(stripeSize, uint32_t(0));
  // 变体默认选择空模板，具体布局携带区间或显式列表。
  SERDE_STRUCT_FIELD(chains, (std::variant<Empty, ChainRange, ChainList>{}));
  // 写入块键的版本，迁移时隔离同一文件的两套块。
  SERDE_STRUCT_FIELD(version, LayoutVersion(0));
  // Q: initial quota per chain, measured in chunks (not bytes), in [1, 254].
  // Q=G=0 is legacy mapping in files and an unspecified policy in directory templates.
  // Only NEW files resolve an unspecified policy against the filesystem default.
  // Persist the resolved pair: changing defaults must never remap existing chunks.
  // Persisting the first progressive primary/secondary file layout is an irreversible
  // on-disk format upgrade, even before chunk writes or migration completion.
  // Old Meta rewrites discard Q/G and misroute existing chunks; all inode-aware
  // components must be upgraded and validated before use. Downgrades to versions
  // without Q/G support are unsupported, even after disabling policies or migration.
  // 每链初始配额按块计，双零在目录模板中可继承默认值，在已有文件中保持普通映射。
  SERDE_STRUCT_FIELD(stripeQuotaChunks, uint8_t(0));
  // G: multiplicative growth of cumulative chain width, in [2, 254].
  // Widths are 1, min(W,G), min(W,G^2), ... W; boundaries are Q*width chunks.
  // Each stage stripes over newly added chains; after Q*W chunks all W chains rotate.
  // (255,255) is a force-disable template policy, inherited by child directories.
  // Exactly one 255 is invalid. Resolve force-disable to (0,0) before storing a file.
  // (0,0) inherits the filesystem default in templates; Q=8,G=4 gives 4 MiB/chain at 512 KiB/chunk.
  // 累计宽度按此倍数增长，双 255 仅用于模板显式禁用渐进分配。
  SERDE_STRUCT_FIELD(stripeGrowthFactor, uint8_t(0));

 public:
  // 创建跟随最新链表版本的空模板，指定块字节数和条带宽度。
  static Layout newEmpty(ChainTableId table, uint32_t chunk, uint32_t stripe);
  // 创建携带指定链表版本的空模板，暂不生成链索引。
  static Layout newEmpty(ChainTableId table, ChainTableVersion tableVer, uint32_t chunk, uint32_t stripe);
  // 用指定表版本下的有序索引列表确定槽位及总宽度。
  static Layout newChainList(ChainTableId table,
                             ChainTableVersion tableVer,
                             uint32_t chunk,
                             std::vector<uint32_t> chains);
  // 直接保存实际链号，解析时无需访问链表。
  static Layout newChainList(uint32_t chunk, std::vector<flat::ChainId> chains);
  // 从给定表内起点选取连续索引，并在新布局中保存随机排列的种子。
  static Layout newChainRange(ChainTableId table,
                              ChainTableVersion tableVer,
                              uint32_t chunk,
                              uint32_t stripe,
                              uint32_t baseChainIndex);

  // 返回按槽位排列的借用视图，空模板返回空视图。
  std::span<const uint32_t> getChainIndexList() const;
  // 按全局块号定位链引用，调用前须具备已分配的有效布局。
  ChainRef getChainOfChunk(const Inode &inode, size_t chunkIndex) const;
  // Index of the chunk holding the last byte of `length` bytes; zero for an empty file.
  // 先减一再除以块容量，使恰好对齐的文件末端仍指向前一块。
  uint64_t tailChunk(uint64_t length) const { return length ? (length - 1) / chunkSize.u64() : 0; }
  // 只检查是否尚未选链，不能据此推断文件长度。
  bool empty() const { return std::holds_alternative<Empty>(chains); }
  // 目录模板允许空分支，实际块操作必须传假值。
  Result<Void> valid(bool allowEmpty) const;
  // 两个策略字段同时取此值才表示强制关闭，不能当作实际配额。
  static constexpr uint8_t kDisableProgressiveStripe = 255;
  // 在缩窄配置值之前按完整整数检查配额与增长倍数。
  static constexpr bool validStripePolicy(uint32_t quota, uint32_t growth) {
    // 允许成对的默认值或禁用值，其余情况必须满足正常增长区间。
    return (quota == 0 && growth == 0) || (quota == kDisableProgressiveStripe && growth == kDisableProgressiveStripe) ||
           // 配额至少一块，倍数至少为二才能让阶段宽度继续增长。
           (quota >= 1 && quota < kDisableProgressiveStripe && growth >= 2 && growth < kDisableProgressiveStripe);
  }
  // 判断模板是否明确要求跳过文件系统的渐进默认策略。
  bool progressiveStripeDisabled() const {
    // 只认成对的保留值，单边出现由策略校验拒绝。
    return stripeQuotaChunks == kDisableProgressiveStripe && stripeGrowthFactor == kDisableProgressiveStripe;
  }
  // Call only when materializing a data layout, not when copying directory templates.
  // 新建文件先判断是否继承默认策略，再清除禁用标记，提前清零会把显式禁用误当成继承。
  void resolveProgressiveStripeDisable() {
    // 已明确禁用时落为普通映射，其他已解析策略保持原值。
    if (progressiveStripeDisabled()) stripeQuotaChunks = stripeGrowthFactor = 0;
  }
  // 对合法策略，只有非零且未被显式禁用的配额才启用渐进映射。
  bool progressiveStripe() const { return stripeQuotaChunks != 0 && !progressiveStripeDisabled(); }
  // 输出零基槽号，调用者还要按槽查实际链索引。
  uint32_t chainSlot(uint64_t chunkIndex) const;
  // 从排他末端字节位置推导覆盖这次写入所需的条带宽度。
  uint32_t stripeForEndOffset(uint64_t endOffset) const;
  // 把需求限制在总宽度内，渐进模式向上对齐到增长阶段。
  uint32_t roundStripe(uint64_t required) const;
  // Exclusive authorized chunk bound; zero/full-width grants cover every offset.
  // 部分授权按槽数乘每槽配额换算，查询发现块号达到此上界时返回 kBusy。
  uint64_t authorizedChunks(uint32_t stripe) const;
  // 由实际持有的链表示推导布局类型，避免额外维护类型字段。
  Type type() const {
    // 变体无值时没有可靠的布局类型可供调用者使用。
    XLOGF_IF(FATAL, chains.valueless_by_exception(), "Chains is valueless");
    // 读取各分支自身的类型常量，避免依赖变体下标换算。
    return folly::variant_match(chains, [](const auto &v) { return std::decay_t<decltype(v)>::kType; });
  }
  // 比较全部编码参数，包括块版本、槽位顺序和渐进策略。
  bool operator==(const Layout &o) const { return serde::equals(*this, o); }
};

// 目录项可独立携带节点种类，列目录时无需逐个加载 inode。
enum class InodeType : uint8_t {
  // 普通文件由块布局和长度描述。
  File = 0,
  // 目录携带父路径信息及子项布局模板。
  Directory,
  // 符号链接在元数据中直接保存目标路径。
  Symlink,
  // FIFO or Unix domain socket: a name and attributes only, see Special.
  // 特殊节点还需细分管道和本地域套接字。
  Special,
};

// 普通文件使用定长有序键，支持按文件和布局版本批量查找或删除。
class ChunkId {
  /**
   * Use big endian form to keep order.
   * format: [tenent id (0x00)] + [ unused 0x_00] + [ 64bits inode id ] + [ 16bits track id ] + [ 32bits chunk num ]
   * The two leading bytes are registered in fbs/storage/ChunkIdPrefix.h:
   * byte[0] = ChunkIdPrefix::Data, byte[1] = DataChunkSubtype::File.
   * The second byte 0x01 is reserved by blob directory ids (variable length, dir inode at
   * the same bytes [2, 10); see src/client/blobdir/BlobDirectory.h) — unpack rejects them.
   */
  // 首字节选中存储数据命名空间，排除其他用途的键。
  static constexpr uint8_t kTenent = static_cast<uint8_t>(storage::ChunkIdPrefix::Data);
  // 第二字节区分普通文件块与同属数据空间的 Blob 键。
  static constexpr uint8_t kReserved = static_cast<uint8_t>(storage::DataChunkSubtype::File);

  // 编码时先写入数据前缀，解码时再核对。
  FOLLY_MAYBE_UNUSED std::array<uint8_t, 1> tenent_;
  // 文件子类型占据固定的第二字节。
  FOLLY_MAYBE_UNUSED std::array<uint8_t, 1> reserved_;
  // 八字节文件号将同一文件的所有布局聚在一起。
  std::array<uint8_t, 8> inode_;
  // 两字节布局版本使迁移期间的两套块可分别扫描。
  FOLLY_MAYBE_UNUSED std::array<uint8_t, 2> track_;  // layout version
  // 末四字节为从零起算的全局块号，决定同版本内的键顺序。
  std::array<uint8_t, 4> chunk_;

 public:
  // ChunkId(InodeId inode = InodeId(-1), uint32_t chunk = 0)
  //     : ChunkId(inode, 0, chunk) {}
  // ChunkId()
  //     : ChunkId(InodeId(-1), 0, 0) {}
  // 先写固定前缀，再按文件号、布局版本、块号依次填入大端字节。
  ChunkId(InodeId inode, LayoutVersion track, uint32_t chunk)
      : tenent_({kTenent}),
        reserved_({kReserved}),
        // 文件号转大端后按原始位模式保存，使字典序与数值顺序一致。
        inode_(folly::bit_cast<std::array<uint8_t, 8>>(folly::Endian::big64(inode.u64()))),
        // 将布局版本置于块号之前，便于构造整版范围。
        track_(folly::bit_cast<std::array<uint8_t, 2>>(folly::Endian::big16(track.toUnderType()))),
        // 同一版本下块号越大，编码后的键也越靠后。
        chunk_(folly::bit_cast<std::array<uint8_t, 4>>(folly::Endian::big32(chunk))) {}

  // 按固定长度复制整个二进制键，保留其中的零字节。
  std::string pack() const { return std::string((char *)this, sizeof(ChunkId)); }
  // 只验证键长和普通文件前缀，是否属于请求的文件或区间由查询方核对。
  static Result<ChunkId> unpack(std::string_view data) {
    // 长度必须恰好覆盖完整键，不能只取较长键的前缀。
    if (data.size() != sizeof(ChunkId)) {
      // 尺寸不符时在复制前返回参数错误。
      return makeError(StatusCode::kInvalidArg);
    }
    // 先构造可写的定长对象，占位字段随后会全部被覆盖。
    ChunkId id(InodeId(-1), LayoutVersion(0), 0);
    // 复制输入数据，返回值不依赖原视图的生命周期。
    memcpy(&id, data.data(), sizeof(ChunkId));
    // ids of foreign namespaces (e.g. GC) would yield a bogus inode/track/chunk
    // 同时核对数据空间与文件子类型，避免把其他键解成文件位置。
    if (id.tenent_[0] != kTenent || id.reserved_[0] != kReserved) {
      // 长度正确但用途不符时返回非文件错误。
      return makeError(MetaCode::kNotFile, "not a file chunk id");
    }
    // 返回自持有的编码对象，各数值字段在访问时转回主机字节序。
    return id;
  }
  // 为同一文件版本生成从指定块号开始、到下一版本之前的半开范围。
  static Result<std::pair<ChunkId, ChunkId>> range(InodeId inodeId, LayoutVersion track, uint32_t chunkBegin = 0) {
    // 最大文件号没有可表示的后继文件，这里统一拒绝该值。
    if (inodeId.u64() == std::numeric_limits<uint64_t>::max()) {
      // 防止构造上界时文件号回绕到零。
      return makeError(MetaCode::kNotFile, "InodeId is uint64_max");
    }
    // 查询默认从第零块开始，删除可跳过要保留的块前缀。
    auto begin = ChunkId(inodeId, track, chunkBegin);
    // 通常取下一版本首块作上界，版本已满则进位到下一个文件的首版本。
    auto end = track < std::numeric_limits<uint16_t>::max() ? ChunkId(inodeId, LayoutVersion(track + 1), 0)
                                                            : ChunkId(InodeId(inodeId.u64() + 1), LayoutVersion(0), 0);
    // 用存储实际比较的字节序检查范围没有倒置。
    XLOGF_IF(FATAL, begin.pack() > end.pack(), "{} {} {}, {} > {}", inodeId, track, chunkBegin, begin, end);
    // 调用方把同一对边界送往布局涉及的各条链。
    return std::pair<ChunkId, ChunkId>{begin, end};
  }

  // 从大端八字节还原强类型文件号，供查询方核对归属。
  InodeId inode() const { return InodeId(folly::Endian::big64(folly::bit_cast<uint64_t>(inode_))); }
  // 读取键中的布局版本，用于区分同一文件的不同块集合。
  uint16_t track() const { return folly::Endian::big16(folly::bit_cast<uint16_t>(track_)); }
  // use uint64_t to prevent error when calculate file offset or length
  // 四字节块号解码后提升到六十四位再参与文件位置计算。
  uint64_t chunk() const { return folly::Endian::big32(folly::bit_cast<uint32_t>(chunk_)); }

  // 构造存储层块键时隐式提供完整二进制串。
  operator std::string() const { return pack(); }
  // 比较全部字节，只有前缀、文件号、布局版本和块号全同才相等。
  bool operator==(const ChunkId &o) const { return memcmp(this, &o, sizeof(*this)) == 0; }
};
// 固定键宽是打包、解包和跨进程范围比较的共同前提。
static_assert(sizeof(ChunkId) == 16);

// 将文件长度与截断代次绑定，供写入提示和同步结果传递。
struct VersionedLength {
  // 文件从起点算起的字节长度，作为写提示时表示写入末端。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 标识观测长度时的截断代次，避免把截断前的提示直接套用到新状态。
  SERDE_STRUCT_FIELD(truncateVer, uint64_t(0));

 public:
  // FUSE 合并待同步写入和 Meta 合并同批长度提示时都沿用此规则。
  static std::optional<VersionedLength> mergeHint(std::optional<VersionedLength> h1,
                                                  std::optional<VersionedLength> h2) {
    // 任一写入没有可靠提示时，另一条提示不足以覆盖全部写入。
    if (!h1 || !h2) {
      // 保留未知状态，让后续同步选择其他依据。
      return std::nullopt;
    } else {
      // An older-version write may complete after truncate, so preserve the
      // larger length. For equal lengths, prefer the newer truncate version.
      // 长度相同时才用截断代次决定保留哪个提示。
      if (h1->length == h2->length) {
        // 优先选择较新的代次，完全相等时沿用第一份。
        return h1->truncateVer >= h2->truncateVer ? h1 : h2;
      }
      // 较旧代次的写入也可能稍后完成，保留更远末端及它自身的代次。
      return h1->length > h2->length ? h1 : h2;
    }
  }

  // 同长度但代次不同的观测不可互换。
  bool operator==(const VersionedLength &o) const { return serde::equals(*this, o); }
};

// 迁移状态描述副布局在当前阶段承担的角色。
enum class SecondaryLayoutStatus {
  // 没有生效的副布局，移除旧布局后恢复此状态。
  INVALID = 0,
  // 主布局仍指向原数据，OpenOp 拒绝非只读打开，复制端按副布局写入目标块。
  MIGRATING = 1,
  // 主副布局已交换，旧数据留在副布局，尾块点查仍须等状态恢复为 INVALID。
  STALE = 2,
};

// 寻址与删除操作通过该参数选择文件中的一套布局。
enum class LayoutType {
  // 常规读写默认使用当前主布局。
  PRIMARY = 0,
  // 访问迁移目标或旧布局前必须确认副布局存在。
  SECONDARY = 1,
};

// 普通文件的持久化状态，供数据寻址、长度同步和迁移共用。
struct File {
  // 用独立位图保存文件内部状态，避免与 ACL 的系统标志混用。
  struct Flags : BitFlags<Flags, uint32_t> {
    // 固定底层位宽，使多个状态能同时保存在同一字段。
    using Base = BitFlags<Flags, uint32_t>;
    // 复用位图的数值构造方式，可从全零状态开始。
    using Base::Base;
    // 只读打开在启用空洞检查时会检查此位。
    static constexpr uint32_t kHasHole = 1;
    // Internal file state, independent of ACL/Linux inode flags. Persisted length
    // is an anchor in the last data chunk; readers resolve exact EOF from storage.
    // 置位后非零长度只定位尾块，客户端还须向存储解析精确末端。
    static constexpr uint32_t kLazyEof = 1u << 1;
  };
  // 以字节表示文件长度，延迟解析模式下零仍代表空文件。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 截断代次随长度参与同步，避免无条件采纳旧写入的提示。
  SERDE_STRUCT_FIELD(truncateVer, uint64_t(0));
  // 正常读写和长度查询使用的当前布局。
  SERDE_STRUCT_FIELD(layout, Layout());
  // 持久化空洞与延迟末端等内部状态，默认均关闭。
  SERDE_STRUCT_FIELD(flags, Flags(0));
  // 零表示使用全宽，写打开未声明支持动态条带时，OpenOp 会把不足全宽的非零授权清零。
  SERDE_STRUCT_FIELD(dynStripe, uint32_t(0));  // dynStripe = 0 means dynamic stripe size is not enabled for this file
  // 迁移期间保存目标布局，切换后保存待清理的旧布局。
  SERDE_STRUCT_FIELD(secondaryLayout, std::optional<Layout>());
  // 说明副布局是否仍需参与迁移或清理，默认无效。
  SERDE_STRUCT_FIELD(secondaryLayoutStatus, SecondaryLayoutStatus());
  // 可选物理字节数供 FUSE 折算为每单位 512 字节的块数，缺省时采用逻辑长度。
  SERDE_STRUCT_FIELD(physicalSize, std::optional<uint64_t>());
  // Sole-writer credential, in the former O_TRUNC token's wire slot. Granted to a
  // writable open finding no write session (for now only with O_TRUNC); any later
  // writable open or session close revokes it. Each grant is a fresh UUID, so no
  // request of an earlier grant can match a later one.
  // 截断同步使用签发的凭据时，Meta 在本批删除会话前还要确认唯一写会话属于请求客户端。
  SERDE_STRUCT_FIELD(exclusiveWriteToken, std::optional<Uuid>());

 public:
  // 默认文件尚无可寻址的布局，解码或创建后再校验。
  File() = default;
  // 接管已分配的主布局和初始授权宽度，默认可使用全部槽位。
  File(Layout layout, uint32_t dynStripe = 0)
      : layout(std::move(layout)),
        dynStripe(dynStripe) {}
  // 让 inode 的变体访问器识别普通文件。
  static constexpr auto kType = InodeType::File;
  // 检查已具体化的主布局和存在的副布局是否可用于数据寻址。
  Result<Void> valid() const {
    // 两套布局中任一仍有模板专用的禁用标记，都说明策略尚未解析。
    if (layout.progressiveStripeDisabled() || (secondaryLayout && secondaryLayout->progressiveStripeDisabled())) {
      // 拒绝保存未完成具体化的文件策略。
      return makeError(MetaCode::kInvalidFileLayout, "unresolved force-disable policy in file layout");
    }
    // 主布局必须分配实际链，空目录模板不能直接使用。
    RETURN_ON_ERROR(layout.valid(false));
    // 副布局存在时同样检查其自身的宽度、链表示和策略。
    if (secondaryLayout) RETURN_ON_ERROR(secondaryLayout->valid(false));
    // 这里只校验已有布局的结构，不核对副布局状态与可选值是否一致，也不查路由。
    return Void{};
  }
  // 只读取已保存的空洞标记，不在访问器内扫描块。
  bool hasHole() const { return flags.contains(File::Flags::kHasHole); }
  // 判断调用方是否需要从尾块进一步解析长度。
  bool hasLazyEof() const { return flags.contains(File::Flags::kLazyEof); }
  // 根据字节偏移生成文件块键，选择副布局前须保证其存在。
  Result<ChunkId> getChunkId(InodeId id, uint64_t offset, LayoutType layoutType = LayoutType::PRIMARY) const;
  // 使用同一布局及路由快照为该字节找到链号，路由缺失可返回错误。
  Result<ChainId> getChainId(const Inode &inode,
                             size_t offset,
                             const flat::RoutingInfo &routingInfo,
                             LayoutType layoutType = LayoutType::PRIMARY) const;
  // 一起取出当前长度与截断代次，供构造提示和比较观测。
  VersionedLength getVersionedLength() const { return VersionedLength{length, truncateVer}; }
  // 将一次同步选定的长度及其代次写回同一文件对象。
  void setVersionedLength(VersionedLength v) {
    // 保存这次观测对应的末端字节位置。
    length = v.length;
    // 沿用观测附带的版本，是否递增由同步逻辑决定。
    truncateVer = v.truncateVer;
  }
  // 比较文件的完整编码状态，长度相同也可能存在布局或凭据差异。
  bool operator==(const File &o) const { return serde::equals(*this, o); }
};

// Marks a directory as a blob directory: its contents live entirely on
// storage, addressed by chunk ids derived from (directory inode id, blob name). meta only manages
// the directory's lifecycle; put/get never reach meta.
// 标记目录由存储层直接管理 Blob 内容，Meta 仍持有目录生命周期信息。
struct BlobDirInfo {
  // Directory format: chunk id encoding, chain routing and the
  // other addressing rules of the directory. Stamped at mkdir, immutable; bumped only for
  // incompatible changes. Clients refuse newer versions (blobdir::BlobDirectory::checkDirFormat).
  // 新建目录写入当前格式号，客户端按支持的版本决定能否解释块键。
  static constexpr uint8_t kCurrentFormatVersion = 0;

  // Frozen: position and type must stay decodable by every released client.
  // 固定版本字段的位置，让旧客户端也能先判断格式兼容性。
  SERDE_STRUCT_FIELD(formatVersion, uint8_t(kCurrentFormatVersion));
  // Data layouts, append-only. Directory::layout is the index
  // layout and never changes; new puts place data by the last element (empty = the index layout),
  // and every generation that does not use the index layout records its own data layout. Earlier
  // elements stay so directory GC sweeps every chain that may still hold data. A non-empty list
  // requires ClientFeature::BlobDirDataLayout (ReqBase::checkInodeFeatures).
  // 追加保存历代数据布局，新写取末项，列表为空时复用目录索引布局。
  SERDE_STRUCT_FIELD(dataLayouts, std::vector<Layout>());

 public:
  // 格式和历史布局共同决定两个 Blob 目录描述是否一致。
  bool operator==(const BlobDirInfo &o) const { return serde::equals(*this, o); }
};

// 目录记录反向路径、子项分配参数以及可选的目录写入限制。
struct Directory {
  // 目录锁归属随 inode 存储，创建和删除子项时检查请求者身份。
  struct Lock {
    // 持有者由 LockDirectory 写入，检查修改权限时只核对客户端 UUID。
    SERDE_STRUCT_FIELD(client, ClientId(Uuid::zero(), ""));

   public:
    // 更新锁记录时按序列化的客户端信息比较是否发生变化。
    bool operator==(const Lock &o) const { return serde::equals(*this, o); }
  };

  // 通过父目录号向上回溯路径，移动目录时需与目录项保持一致。
  SERDE_STRUCT_FIELD(parent, InodeId());
  // 普通目录用作子项模板，Blob 目录则直接用作索引布局。
  SERDE_STRUCT_FIELD(layout, Layout());
  // 保存目录在父目录中的名字，与父目录号共同支持路径回溯。
  SERDE_STRUCT_FIELD(name, std::string());
  // Legacy per-directory allocator state. Preserve its position and value on FDB read/write.
  // No longer consulted or advanced when allocating new file layouts.
  // 旧分配计数只为兼容历史值保留，当前分配流程不推进它。
  SERDE_STRUCT_FIELD(chainAllocCounter, uint32_t(-1));
  // 无值表示没有客户端持锁，清锁操作会将该字段恢复为空。
  SERDE_STRUCT_FIELD(lock, std::optional<Lock>());
  // 有值时按 Blob 目录解释，内容无需逐个建立普通目录项。
  SERDE_STRUCT_FIELD(blobDir, std::optional<BlobDirInfo>());

 public:
  // 在节点类型和目录项类型之间传递目录标识。
  static constexpr auto kType = InodeType::Directory;
  // 以扩展信息是否存在区分普通目录和 Blob 目录。
  bool isBlobDir() const { return blobDir.has_value(); }
  // 检查目录模板以及 Blob 目录额外需要的真实数据布局。
  Result<Void> valid() const {
    // a blob dir addresses chunks through its layout, so chains must be assigned at mkdir time
    // Blob 索引在建目录时就要能路由，不能留下空模板。
    if (isBlobDir() && layout.empty()) return INVALID("blob dir with empty layout");
    // 只有 Blob 目录才需要检查历史数据布局。
    if (isBlobDir()) {
      // 历代布局都可能仍有数据，逐项检查而非只看最后一次追加。
      for (const auto &dataLayout : blobDir->dataLayouts) {
        // 数据布局必须已经选链，首个无效布局直接返回错误。
        RETURN_ON_ERROR(dataLayout.valid(false));
        // Blob 数据布局不接受按文件块号渐进扩宽的策略。
        if (dataLayout.progressiveStripe()) return INVALID("blob dir data layout with progressive stripe");
      }
    }
    // 最后校验目录自身布局，普通目录允许保留空模板。
    return layout.valid(true);
  }
  // 对已读取的目录锁做身份检查，函数本身不会等待或取得锁。
  Result<Void> checkLock(const ClientId &client) const {
    // 有持有者且 UUID 不同时拒绝，客户端描述名称不参与身份匹配。
    if (lock && lock->client.uuid != client.uuid) {
      // 把当前持有者带回请求方，不在此处抢占或清除锁。
      return makeError(MetaCode::kNoLock, fmt::format("locked by {}", lock->client));
    }
    // 目录未锁或由同一客户端持有时通过此项检查。
    return Void{};
  }
  // 比较反向路径、布局、锁及 Blob 扩展等全部目录字段。
  bool operator==(const Directory &o) const { return serde::equals(*this, o); }
};

// 符号链接将目标路径直接放在 inode 中，无需文件块布局。
struct Symlink {
  // 保存要交给路径解析器继续解析的目标。
  SERDE_STRUCT_FIELD(target, Path());

 public:
  // 目录项可据此区分链接与其指向的节点。
  static constexpr auto kType = InodeType::Symlink;
  // 只验证路径内容，不要求目标节点此时已经存在。
  Result<Void> valid() const {
    // 空路径无法作为链接目标，返回校验错误。
    if (target.empty()) return INVALID("target is empty");
    // 非空路径可供后续查找时解析。
    return VALID;
  }
  // 链接内容按目标路径比较，不跟随目标。
  bool operator==(const Symlink &o) const { return serde::equals(*this, o); }
};

// A FIFO or Unix domain socket. It holds no data: the kernel of each client host implements
// the pipe or socket behind the inode locally, so it only connects processes on the same host
// (and mount). Meta hides them from clients lacking ClientFeature::SpecialInode, which cannot
// decode them; creation is gated by fuse `enable_special_files`.
// 特殊节点只描述本机内核要创建的通信对象种类。
struct Special {
  // 为同一特殊节点类型区分两种文件模式。
  enum class Kind : uint8_t {
    // FUSE 将命名管道报告为 FIFO。
    Fifo = 0,
    // 本地域套接字在目录枚举和属性查询中使用套接字模式。
    Socket = 1,
  };
  // 保存具体种类，缺省构造选择命名管道。
  SERDE_STRUCT_FIELD(kind, Kind::Fifo);

 public:
  // 对外统一标为特殊节点，细分种类由内部字段提供。
  static constexpr auto kType = InodeType::Special;
  // 解码后检查种类是否属于当前支持的枚举。
  Result<Void> valid() const {
    // 拒绝未知值，避免客户端按错误的特殊文件模式展示。
    if (!magic_enum::enum_contains(kind)) return INVALID(fmt::format("invalid special kind {}", (int)kind));
    // 已知种类无需进一步校验数据布局。
    return VALID;
  }
  // 即使都属于特殊节点，管道和套接字也不能视为相同。
  bool operator==(const Special &o) const { return serde::equals(*this, o); }
};

// inode 在元数据键值库中的值部分，文件号由外层键提供。
struct InodeData {
  // 活动分支决定节点具体类型和所需的专用属性。
  SERDE_STRUCT_FIELD(type, (std::variant<File, Directory, Symlink, Special>()));
  // 所有节点共用属主、访问模式和不可变标志等信息。
  SERDE_STRUCT_FIELD(acl, Acl());
  // 普通文件的最后一个名字被删除后，零链接 inode 仍可留给已有会话和后续回收流程。
  SERDE_STRUCT_FIELD(nlink, uint16_t(1));
  // 2023/6/1 as default inode timestamps
  // 访问时间，后台合并读取记录时按最小间隔决定是否更新。
  SERDE_STRUCT_FIELD(atime, UtcTime(std::chrono::microseconds(1685548800ull * 1000 * 1000)));
  // 状态变更时间，权限和属主等属性修改也可推进它。
  SERDE_STRUCT_FIELD(ctime, UtcTime(std::chrono::microseconds(1685548800ull * 1000 * 1000)));
  // 内容修改时间，写入和截断同步会携带相应时间信息。
  SERDE_STRUCT_FIELD(mtime, UtcTime(std::chrono::microseconds(1685548800ull * 1000 * 1000)));
  // The user that transferred this inode to its current owner with chown-transfer (SetAttr::chownTransfer). Set by
  // the first transfer and kept afterwards, whoever changes the owner later; absent for inodes never transferred.
  // 首次转移所有权时记录转出用户，后续变更保留该值。
  SERDE_STRUCT_FIELD(originalOwner, std::optional<flat::Uid>());

 public:
  // 判断候选访问时间是否已晚到值得再写一次元数据。
  bool needsAtimeUpdate(UtcTime candidateAtime, Duration minInterval) const {
    // 以三种时间中最新者为基准，近期修改也会推迟访问时间更新。
    return candidateAtime - std::max({atime, mtime, ctime}) >= minInterval;
  }

  // 从专用属性的活动分支导出公共节点类型。
  InodeType getType() const {
    // 变体无值时无法可靠判断节点类型，按内部错误终止。
    XLOGF_IF(FATAL, type.valueless_by_exception(), "InodeType is valueless");
    // 读取具体类型声明的常量，不额外维护另一份类型状态。
    return folly::variant_match(type, [](const auto &v) { return std::decay_t<decltype(v)>::kType; });
  }

// 为各节点生成类型判断及读写引用访问器，分支不匹配时访问器会终止。
#define INODE_TYPE_FUNC(type_name)                                               \
  bool is##type_name() const { return std::holds_alternative<type_name>(type); } \
  type_name &as##type_name() {                                                   \
    XLOGF_IF(FATAL, type.valueless_by_exception(), "InodeType is valueless");    \
    XLOGF_IF(FATAL,                                                              \
             !std::holds_alternative<type_name>(type),                           \
             "Inode type {} != " #type_name,                                     \
             magic_enum::enum_name(getType()));                                  \
    return std::get<type_name>(type);                                            \
  }                                                                              \
  const type_name &as##type_name() const {                                       \
    XLOGF_IF(FATAL, type.valueless_by_exception(), "InodeType is valueless");    \
    XLOGF_IF(FATAL,                                                              \
             !std::holds_alternative<type_name>(type),                           \
             "Inode type {} != " #type_name,                                     \
             magic_enum::enum_name(getType()));                                  \
    return std::get<type_name>(type);                                            \
  }
  // 访问文件长度和块布局前可先判断是否为普通文件。
  INODE_TYPE_FUNC(File)
  // 目录访问器返回含锁归属和布局的原对象引用。
  INODE_TYPE_FUNC(Directory)
  // 仅符号链接分支可取出目标路径。
  INODE_TYPE_FUNC(Symlink)
  // 特殊节点访问器提供管道或套接字种类。
  INODE_TYPE_FUNC(Special)
#undef INODE_TYPE_FUNC

  // 先判断目录分支再访问扩展字段，避免在其他类型上取目录引用。
  bool isBlobDir() const { return isDirectory() && asDirectory().isBlobDir(); }

  // With this persistent mode, a nonzero length is an anchor in the last data
  // chunk, not necessarily the precise EOF. Zero still describes an empty file.
  // 仅普通文件可启用延迟末端解析，其他节点直接返回假。
  bool hasLazyEof() const { return isFile() && asFile().hasLazyEof(); }

  // 把节点校验交给当前活动的专用属性类型。
  Result<Void> valid() const {
    // 缺失活动分支属于内部状态错误，不能当作普通校验失败。
    XLOGF_IF(FATAL, type.valueless_by_exception(), "InodeType is valueless");
    // 返回具体类型的布局、路径或种类校验结果。
    return folly::variant_match(type, [](const auto &v) { return v.valid(); });
  }
  // 比较值部分全部公共和专用字段，不涉及外层文件号。
  bool operator==(const InodeData &o) const { return serde::equals(*this, o); }
};

// 将键中的节点号与值中的属性组成可随请求和响应传递的完整节点。
struct Inode : InodeData {
  // 文件号用于查找元数据记录，也是普通文件块键的一部分。
  SERDE_STRUCT_FIELD(id, InodeId());

 public:
  // 默认对象供后续解码填充键和值。
  Inode() = default;
  // 只知道节点号时可先构造用于加载或移除记录的对象。
  explicit Inode(InodeId id)
      : Inode(id, {}) {}
  // 将已解析的节点号与读出的属性合并，接管变体及其布局数据。
  Inode(InodeId id, InodeData data)
      : InodeData(std::move(data)),
        id(id) {}
  // 加载记录时直接把数据库值解码到基类部分。
  InodeData &data() { return *this; }
  // 存储记录时只序列化属性，避免在值里重复保存键中的节点号。
  const InodeData &data() const { return *this; }
  // 校验具体节点属性，不在此处查询文件号是否存在。
  Result<Void> valid() const { return data().valid(); }
  // 完整节点比较还考虑外层节点号。
  bool operator==(const Inode &o) const { return serde::equals(*this, o); }
};

// 目录脱离原路径后保留删除上下文，供递归回收使用。
struct GcInfo {
  // 发起删除的用户，可能与被删目录的属主不同。
  SERDE_STRUCT_FIELD(user, flat::Uid(0));
  // 从删除时的名字或路径开始，为后续遍历保留路径线索。
  SERDE_STRUCT_FIELD(origPath, Path());

 public:
  // 同时比较删除者与原路径，区分不同删除上下文。
  bool operator==(const GcInfo &o) const { return serde::equals(*this, o); }
};

// Internal GC queues only. A batch is a task, not a filesystem inode type.
// 队列类型决定持久化键的排序字段以及如何解释任务值。
enum class GcQueueType : uint8_t {
  // 等待延迟与会话检查的零链接文件入口。
  EntryFile,
  // 等待转入目录执行队列的普通目录任务。
  EntryDir,
  // 保留 Blob 目录墓碑并按等待窗口安排清扫。
  EntryBlob,
  // 由目录执行器分批遍历尚未清理的子树。
  ExecDir,
  // 元数据已移除的文件按优先级分批删块。
  ExecFile,
  // 延迟重试可容纳多种载荷，键中另带任务种类。
  Retry,
};

// Dispatch priority of a file batch inside the file execution queue: the byte is part of the key,
// a lower value sorts first. The size classes are spaced out so that further tiers can
// be inserted between them without changing the format of existing tasks.
// 文件批次的优先级字节决定执行队列中的排序及对应的工作通道。
struct GcFilePriority {
  // 超大文件批次使用最小排序值，排在其他大小档之前。
  static constexpr uint8_t kXLarge = 32;
  // 大文件档位介于超大和中等批次之间。
  static constexpr uint8_t kLarge = 64;
  // 未另外指定时，文件批次使用中等优先级。
  static constexpr uint8_t kMedium = 128;
  // 小文件批次的排序值在现有四档中最大。
  static constexpr uint8_t kSmall = 192;
};

// Payloads of the GC queues. Every queue type stores exactly one payload type;
// the retry queue stores any of them and records the kind in its key. Ordering and identity live
// in the key; execution payloads additionally carry an enqueue time for observability.
// 重试队列依靠种类标签选择正确的载荷解码方式。
enum class GcTaskKind : uint8_t {
  // 仍需检查 inode 和会话的单个文件。
  PendingFile,
  // 能直接用布局快照删除存储块的一批文件。
  FileBatch,
  // 带剩余目录根及各自进度的遍历任务。
  Directory,
  // 需要等待并清扫存储对象的 Blob 目录。
  Blob,
};

// One unlinked file (nlink == 0) whose inode still exists, waiting for the entry delay or
// for a session to close. Transfer removes its inode and persists the chunk-removal description.
// 等待回收的文件仍能按节点号读取完整元数据。
struct GcPendingFile {
  // GcQueues::reclaim 若按配置检查到写会话，就保留 inode 并把该文件单独送入重试队列。
  SERDE_STRUCT_FIELD(inode, InodeId());

 public:
  // 两个待处理载荷是否指向同一文件只取决于节点号。
  bool operator==(const GcPendingFile &o) const { return serde::equals(*this, o); }
};

// A file already deleted from the metadata store whose chunks are still to be removed. Only what
// chunk removal and the audit log need is kept, not the whole inode.
// 文件元数据移除后，执行器靠这份快照定位存储块并记录回收结果。
struct GcFile {
  // 保留原文件号以构造跨链删除范围。
  SERDE_STRUCT_FIELD(id, InodeId());
  // 保存删除前的属主，供文件回收日志关联用户。
  SERDE_STRUCT_FIELD(owner, flat::Uid(0));
  // 回收时按 inode 中的长度分档，延迟解析模式下它可能只是锚点，删块范围不以它为上界。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 主布局提供块版本、链表及放置顺序。
  SERDE_STRUCT_FIELD(layout, Layout());
  // 主布局可按该授权前缀缩小扫描范围，零表示扫描全部槽位。
  SERDE_STRUCT_FIELD(dynStripe, uint32_t(0));
  // Presence means this layout also needs deletion; MIGRATING and STALE delete identically.
  // 若有副布局则还需独立清扫其全部槽位，不复用主布局授权宽度。
  SERDE_STRUCT_FIELD(secondaryLayout, std::optional<Layout>());

 public:
  // 回收事务从已检查的普通文件提取执行删块所需的独立副本。
  static GcFile fromInode(const Inode &inode) {
    // 调用方须保证是普通文件，副布局状态有效却缺少布局的情况由 reclaim 拒绝。
    const auto &source = inode.asFile();
    // 默认不携带副布局，按原文件的迁移状态选择性补入。
    GcFile result;
    // 沿用原节点号，后续无需重新查询目录项。
    result.id = inode.id;
    // 记录 inode 的属主，区别于发起删除的用户。
    result.owner = inode.acl.uid;
    // 复制当前长度用于后续回收记录。
    result.length = source.length;
    // 复制布局使执行任务不依赖原 inode 对象的生命周期。
    result.layout = source.layout;
    // 与主布局一起保存可供删除流程使用的宽度。
    result.dynStripe = source.dynStripe;
    // 迁移未完成与迁移后待清理两种状态都可能残留第二套块。
    if (source.secondaryLayoutStatus != SecondaryLayoutStatus::INVALID) {
      // 把另一套布局带入任务，防止移除 inode 后丢失这些块的地址。
      result.secondaryLayout = source.secondaryLayout;
    }
    // 返回可独立序列化的文件回收描述。
    return result;
  }
  // 比较文件身份和删块所需的两套布局等快照字段。
  bool operator==(const GcFile &o) const { return serde::equals(*this, o); }
};

// One execution unit of the file queue. `priority` is also the first byte of the key.
// 一个执行批次容纳同优先级的文件，部分失败时可只重排失败项。
struct GcFileBatch {
  // 优先级同时写入执行键，读回时会校验键和值是否一致。
  SERDE_STRUCT_FIELD(priority, GcFilePriority::kMedium);
  // 每个元素都足以独立删块，执行器按原位置关联各文件结果。
  SERDE_STRUCT_FIELD(files, std::vector<GcFile>());
  // Written when entering exec-file; absent on tasks written by older servers.
  // 记录进入执行队列的时间以计算等待开销，旧任务可没有此值。
  SERDE_STRUCT_FIELD(execEnqueuedAt, std::optional<UtcTime>());

 public:
  // 批次内容比较包含优先级、文件顺序及可选入队时间。
  bool operator==(const GcFileBatch &o) const { return serde::equals(*this, o); }
};

// Work of the executions of one root that ended in a requeue, for the GC progress event log. Only
// a requeue writes it, so a crash loses the work after the latest one.
// 每个目录根跨重新入队累计已完成工作，实际遍历仍依据剩余目录树。
struct GcDirectoryProgress {
  // 汇总已计入持久化进度的执行次数。
  SERDE_STRUCT_FIELD(executions, uint64_t(0));
  // 各次执行消耗的毫秒数之和，不含两次执行间的排队时间。
  SERDE_STRUCT_FIELD(elapsedMs, uint64_t(0));
  // 累计各次遍历批次报告的处理量，用于进度事件。
  SERDE_STRUCT_FIELD(processed, uint64_t(0));
  // 累加所有文件优先级下收集到的文件数。
  SERDE_STRUCT_FIELD(files, uint64_t(0));
  // 累加批次已移除的目录数量。
  SERDE_STRUCT_FIELD(directories, uint64_t(0));
  // 记录需要重新规划遍历的次数。
  SERDE_STRUCT_FIELD(replans, uint64_t(0));

 public:
  // 对比各项累计进度，判断两份记录是否一致。
  bool operator==(const GcDirectoryProgress &o) const { return serde::equals(*this, o); }
};

// One removed ordinary directory and its deletion context.
// 同一目录任务中的每个根独立携带删除上下文和历史进度。
struct GcDirectoryItem {
  // 从该目录号重新进入尚未清理的目录树。
  SERDE_STRUCT_FIELD(dir, InodeId());
  // 保留删除用户和路径，供权限判断及构造子路径使用。
  SERDE_STRUCT_FIELD(info, GcInfo());
  // Observability only, absent or zero on tasks written by older servers.
  // 首次进入目录入口队列的时间，与每轮执行入队时间分开记录。
  SERDE_STRUCT_FIELD(enqueuedAt, std::optional<UtcTime>());  // When the root entered entry-dir.
  // 重排时保存累计工作量，未持久化遍历栈。
  SERDE_STRUCT_FIELD(progress, GcDirectoryProgress());

 public:
  // 比较根身份、删除上下文和已保存的进度。
  bool operator==(const GcDirectoryItem &o) const { return serde::equals(*this, o); }
};

// Roots processed serially, sharing one task quota. Completed roots are removed atomically.
// 多个根共用一份执行配额，续执行时只需保留未完成的根。
struct GcDirectory {
  // 按顺序处理这些目录根，完成项随任务更新移除。
  SERDE_STRUCT_FIELD(directories, std::vector<GcDirectoryItem>());
  // Written when entering exec-dir; refreshed for each continuation or retry.
  // 每次进入目录执行队列时更新，供统计本轮等待时间。
  SERDE_STRUCT_FIELD(execEnqueuedAt, std::optional<UtcTime>());

 public:
  // 以剩余根列表和本轮入队时间比较目录任务载荷。
  bool operator==(const GcDirectory &o) const { return serde::equals(*this, o); }
};

// A removed Blob directory tombstone. `sweepStarted` is persisted before a sweep so that an
// interrupted one restarts the full wait instead of trusting a partial result.
// Blob 清扫任务用目录墓碑找回索引及历史数据布局。
struct GcBlob {
  // 一轮仍删到对象就保留墓碑并重新等待，完整清扫删除数为零才在同一事务移除墓碑和任务。
  SERDE_STRUCT_FIELD(dir, InodeId());
  // 清扫前持久化尝试标记，恢复时若仍置位则清标记并重新等待完整窗口。
  SERDE_STRUCT_FIELD(sweepStarted, false);

 public:
  // 同一目录在清扫前和中断恢复时的标记也参与比较。
  bool operator==(const GcBlob &o) const { return serde::equals(*this, o); }
};

// 目录项的值部分，从父目录和名字构成的键指向目标节点。
struct DirEntryData {
  // 多个硬链接可通过不同目录项指向同一节点号。
  SERDE_STRUCT_FIELD(id, InodeId());
  // 缓存目标种类，列目录时可省去一次 inode 加载。
  SERDE_STRUCT_FIELD(type, InodeType::File);
  // 只有指向目录的持久化目录项携带 ACL，路径下探时可直接用它检查搜索权限。
  SERDE_STRUCT_FIELD(dirAcl, std::optional<Acl>());
  // 普通文件的非零 UUID 与创建请求相同时按重放处理，不重复登记写会话或要求截断。
  SERDE_STRUCT_FIELD(uuid, Uuid::zero());
  // Who removed a directory and from where. Legacy `GC-Node-*` entries still carry it and the
  // migration passes it to the GC task payload; new GC tasks never live in the directory tree.
  // 兼容旧回收目录项，迁移时把删除上下文转入独立队列。
  SERDE_STRUCT_FIELD(gcInfo, std::optional<GcInfo>());
  // The kind of a Special entry, so a plain listing can report DT_FIFO / DT_SOCK without loading
  // the inode. Set exactly for type Special; rename and hardlink carry it over.
  // FUSE 枚举特殊节点时据此区分管道和套接字，缺少该字段时按未知类型返回。
  SERDE_STRUCT_FIELD(specialKind, std::optional<Special::Kind>());

 public:
// 直接比较目录项中的类型枚举，无需像 inode 那样访问属性变体。
#define INODE_TYPE_FUNC(type_name) \
  bool is##type_name() const { return type == InodeType::type_name; }

  // 判断是否为普通文件，供创建重放等路径使用。
  INODE_TYPE_FUNC(File)
  // 判断能否继续下探目录并使用缓存的 ACL。
  INODE_TYPE_FUNC(Directory)
  // 标识后续路径解析可能需要读取链接目标。
  INODE_TYPE_FUNC(Symlink)
  // 标识列目录时应进一步检查特殊节点种类。
  INODE_TYPE_FUNC(Special)
#undef INODE_TYPE_FUNC

  // 检查节点类型及两个与类型相关的可选字段是否相容。
  Result<Void> valid() const {
    // 拒绝未知节点类型，防止按错误分支解释目录项。
    if (!magic_enum::enum_contains(type)) return INVALID(fmt::format("invalid type {}", (int)type));
    // 目录必须带 ACL，其他类型则必须省略它。
    if ((type == InodeType::Directory) != dirAcl.has_value())
      // 类型和访问控制信息矛盾时返回校验错误。
      return INVALID(fmt::format("type {}, dirAcl {}", (type == InodeType::Directory), dirAcl.has_value()));
    // 只在提供细分种类时核验特殊节点身份及枚举值，此处未强制其存在。
    if (specialKind && (type != InodeType::Special || !magic_enum::enum_contains(*specialKind)))
      // 拒绝非特殊节点携带种类或种类值未定义的记录。
      return INVALID(fmt::format("type {}, specialKind {}", magic_enum::enum_name(type), (int)*specialKind));
    // 结构相容即可通过，不在此处加载目标节点核验。
    return VALID;
  }
  // 比较目录项值中的目标和附加属性，不含父目录与名字。
  bool operator==(const DirEntryData &o) const { return serde::equals(*this, o); }
};

// 将键中的父目录号和名字与目录项值组成完整路径分量。
struct DirEntry : DirEntryData {
  // 限定名称所在目录，同名条目可位于不同父目录。
  SERDE_STRUCT_FIELD(parent, InodeId());
  // 名字的原始字节参与目录项键编码。
  SERDE_STRUCT_FIELD(name, std::string());

 public:
  // 允许先创建空对象再从键和值分别恢复字段。
  DirEntry() = default;
  // 指定父目录和名字即可定位记录，也可同时接管已有的目录项值。
  DirEntry(InodeId parent, std::string name, DirEntryData data = {})
      : DirEntryData(std::move(data)),
        parent(parent),
        name(std::move(name)) {}
  // 读取时把记录值直接反序列化到目录项基类。
  DirEntryData &data() { return *this; }
  // 存储时只编码值部分，父目录号与名字由键承载。
  const DirEntryData &data() const { return *this; }
  // 委托值部分校验类型约束，此处不检查名字是否合法。
  Result<Void> valid() const { return data().valid(); }
  // 完整比较包含位置，两个指向同一节点的硬链接仍可不同。
  bool operator==(const DirEntry &o) const { return serde::equals(*this, o); }
};

}  // namespace hf3fs::meta

// 为节点种类提供可读序列化表示，方便核对目录项和 inode。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::meta::InodeType> {
  // 输出枚举名称，保留二进制字段原有的数值编码。
  static constexpr std::string_view serdeToReadable(hf3fs::meta::InodeType t) { return magic_enum::enum_name(t); }
};

FMT_BEGIN_NAMESPACE

// 节点类型的日志格式与可读序列化使用相同名称。
template <>
struct formatter<hf3fs::meta::InodeType> : formatter<std::string_view> {
  // 将类型名写入调用者的格式化上下文。
  template <typename FormatContext>
  auto format(hf3fs::meta::InodeType type, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}", magic_enum::enum_name(type));
  }
};

// 将定长二进制块键展开为便于排查路由的三个数值。
template <>
struct formatter<hf3fs::meta::ChunkId> : formatter<std::string_view> {
  // 按文件号、布局版本、块号的顺序输出。
  template <typename FormatContext>
  auto format(hf3fs::meta::ChunkId chunk, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}-{}-{}", chunk.inode(), chunk.track(), chunk.chunk());
  }
};

// 以字节数显示布局中的块容量。
template <>
struct formatter<hf3fs::meta::Layout::ChunkSize> : formatter<std::string_view> {
  // 通过宽整数转换输出容量，避免直接格式化包装对象。
  template <typename FormatContext>
  auto format(hf3fs::meta::Layout::ChunkSize chunk, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}", (uint64_t)chunk);
  }
};

// 将长度和截断代次一起展示，便于检查同步提示是否过期。
template <>
struct formatter<hf3fs::meta::VersionedLength> : formatter<std::string_view> {
  // 用分隔符将字节长度与其对应的截断代次配对。
  template <typename FormatContext>
  auto format(hf3fs::meta::VersionedLength v, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}@{}", v.length, v.truncateVer);
  }
};

FMT_END_NAMESPACE
