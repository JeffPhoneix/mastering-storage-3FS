#pragma once

#include <array>
#include <cstdint>
#include <fcntl.h>
#include <folly/logging/xlog.h>
#include <functional>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include "common/app/ClientId.h"
#include "common/app/NodeId.h"
#include "common/serde/Serde.h"
#include "common/serde/Service.h"
#include "common/utils/Result.h"
#include "common/utils/Status.h"
#include "common/utils/StrongType.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"
#include "fbs/meta/Common.h"
#include "fbs/meta/Schema.h"
#include "fbs/mgmtd/MgmtdTypes.h"

// 保留协议版本常量，服务注册和方法分派另有各自的编号。
#define META_SERVICE_VERSION 1

// 写回长度或修改时间的常规关闭必须带会话，缺失时先返回，避免解引用空值。
// 会话存在时再检查客户端标识和会话 UUID，任一为零都拒绝本次关闭。
#define CHECK_SESSION(session)             \
  do {                                     \
    if (!session.has_value()) {            \
      return INVALID(#session " not set"); \
    }                                      \
    if (!session->valid()) {               \
      return INVALID(#session " invalid"); \
    }                                      \
  } while (0)

// Bounds every time a request carries, so that meta's +1us and granularity arithmetic cannot overflow.
// 可选时间缺省时跳过检查，微秒值超出正负 2 的 62 次方才拒绝，为后续时间运算留余量。
#define CHECK_TIME(time)                                                                         \
  do {                                                                                           \
    constexpr int64_t kMaxTimeUs = int64_t(1) << 62;                                             \
    if (time && (time->toMicroseconds() > kMaxTimeUs || time->toMicroseconds() < -kMaxTimeUs)) { \
      return INVALID(#time " out of range");                                                     \
    }                                                                                            \
  } while (0)

namespace hf3fs::meta {

// A capability tells Meta that the client understands some inode state, so Meta can
// reject or convert that state for clients lacking it. The writer credential predates
// capabilities and has none: legacy clients already use it to complete O_TRUNC.
// 按位声明发起端能解释的元数据格式，服务端据此决定能否交付具体 inode。
enum class ClientFeature : uint8_t {
  // 渐进条带改变块到链槽的映射，客户端必须懂得按阶段选链。
  ProgressiveStripeLayout = 1u << 0,
  // Understands File::Flags::kLazyEof. Legacy clients still read the anchor as length.
  // 允许客户端从尾块解析精确文件长度，并在数据同步时请求延迟确定 EOF。
  LazyEof = 1u << 1,
  // Addresses blob data by BlobDirInfo::dataLayouts and per-blob data layouts. Legacy clients
  // check no blob format version and would address data by the index layout.
  // 表示能按对象的数据布局寻址，避免沿用索引布局读取对象内容。
  BlobDirDataLayout = 1u << 2,
  // Decodes InodeData::Special. Legacy clients fail to decode a whole response holding one.
  // 表示反序列化器能识别 FIFO 和 Unix 域套接字对应的特殊节点。
  SpecialInode = 1u << 3,
  // Reads blob index format >= 2 with a UUID and sequence in the storage ETag. Not checked
  // yet: before the first format-2 write, a directory-level flag will require it in
  // ReqBase::checkInodeFeatures, as BlobDirDataLayout does for dataLayouts.
  // 声明可读带版本的对象索引，当前 inode 检查尚未以此位限制访问。
  BlobDirVersionedETagRead = 1u << 4,
};
// MetaClientImpl::retryImpl 在校验请求前填入能力位，同一请求重试时沿用这组能力。
inline constexpr uint8_t kSupportedClientFeatures =
    uint8_t(ClientFeature::ProgressiveStripeLayout) | uint8_t(ClientFeature::LazyEof) |
    uint8_t(ClientFeature::BlobDirDataLayout) | uint8_t(ClientFeature::SpecialInode) |
    uint8_t(ClientFeature::BlobDirVersionedETagRead);

// 所有元数据请求共享调用身份、重试标识和原始客户端的格式能力。
struct ReqBase {
  // 启用认证时，调用 AUTHENTICATE 的入口先核验用户，再用处理后的身份检查权限。
  SERDE_STRUCT_FIELD(user, UserInfo{});
  // 发包时填入客户端实例标识，目录锁按其中的 UUID 区分持有者。
  SERDE_STRUCT_FIELD(client, ClientId::localZero());
  // 转发节点号为零表示未声明转发，不能据此认定对端身份。
  // Forward 在首跳填入本机节点号，再次要求转发时返回 kForwardFailed 让客户端重试。
  SERDE_STRUCT_FIELD(forward, flat::NodeId(0));
  // 支持幂等的操作用同一 UUID 识别重发，零值表示没有请求标识。
  SERDE_STRUCT_FIELD(uuid, Uuid::zero());
  // Untrusted address supplied in the request, retained for audit comparison.
  // 请求内自报的地址只供比对，根用户删除策略另取连接对端。
  // 转发时用首跳实际观察到的对端地址覆盖自报值，接收端仍单独记录本跳来源。
  SERDE_STRUCT_FIELD(clientIp, std::string());
  // Client-understood layout/protocol features. Absent on legacy requests => zero.
  // Set explicitly at the client send boundary, never default to the server's capabilities.
  // Forwarding must preserve the original client's mask.
  // 旧报文缺字段时按无能力处理，转发时仍须保留最初请求者的位图。
  SERDE_STRUCT_FIELD(clientFeatures, uint8_t(0));

 public:
  // Server-local socket peer, never serialized. Reset at every RPC ingress,
  // including requests claiming to be forwarded. Empty without a transport.
  // 每跳入口从传输上下文重填，离开本进程序列化时不会携带此地址。
  std::string peerIp;

  // set client id in unittest
  static std::optional<ClientId> &currentClientId() {
    static std::optional<ClientId> clientId;
    return clientId;
  }

  // 接收业务用户及可选请求标识，未指定时不主动生成幂等键。
  ReqBase(UserInfo user = {}, Uuid uuid = Uuid::zero())
      // 将用户信息移入请求，随具体操作一起传递。
      : user(std::move(user)),
        // 保留调用方分配的 UUID，使同一请求重试时能匹配原记录。
        uuid(uuid) {
    // 仅在设置了客户端覆盖值时替换默认身份。
    if (currentClientId()) {
      // 拷贝当前覆盖值，后续修改覆盖项不会改动已构造的请求。
      client = *currentClientId();
    }
  }

  // 判断客户端能否正确解释给定数据布局的条带参数。
  Result<Void> checkLayoutFeatures(const Layout &layout) const {
    // 排除明确禁用的成对哨兵，其余布局只要配额或增长因子非零就要求新映射能力。
    if (!layout.progressiveStripeDisabled() && (layout.stripeQuotaChunks || layout.stripeGrowthFactor) &&
        // 检查原客户端的能力位，转发节点自身能解析也不能替代它。
        !(clientFeatures & uint8_t(ClientFeature::ProgressiveStripeLayout))) {
      // 阻止旧客户端用固定条带算法寻址渐进布局。
      return makeError(StatusCode::kNotSupported, "client lacks ProgressiveStripeLayout feature");
    }
    // 普通布局、显式禁用或已具备能力时允许继续。
    return Void{};
  }

  // Only file data layouts require mapping support. Directory layouts are templates;
  // returning or inheriting them must not block legacy namespace operations. Lazy
  // EOF is deliberately readable by legacy clients as an anchor. A blob directory
  // with data layouts is the exception: its layout addresses objects directly.
  // 按 inode 的实际类型检查可能改变数据寻址或整包解码的字段。
  Result<Void> checkInodeFeatures(const Inode &inode) const {
    // 普通文件直接用布局访问数据，普通目录的继承模板无需在此拦截。
    if (inode.isFile()) {
      // 主布局不可用时立即把错误传回操作或应答入口。
      RETURN_ON_ERROR(checkLayoutFeatures(inode.asFile().layout));
      // 迁移期间或切换后还可能保留第二布局，存在时也要检查。
      if (inode.asFile().secondaryLayout) RETURN_ON_ERROR(checkLayoutFeatures(*inode.asFile().secondaryLayout));
    }
    // 对象目录另有数据布局时，只有索引布局已不足以定位数据。
    if (inode.isBlobDir() && !inode.asDirectory().blobDir->dataLayouts.empty() &&
        // 缺少独立数据布局支持的客户端无法安全读取这些对象。
        !(clientFeatures & uint8_t(ClientFeature::BlobDirDataLayout))) {
      // 返回能力不支持，避免把错误寻址误认为对象不存在。
      return makeError(StatusCode::kNotSupported, "client lacks BlobDirDataLayout feature");
    }
    // 特殊节点会引入旧反序列化器无法识别的联合类型分支。
    if (inode.isSpecial() && !(clientFeatures & uint8_t(ClientFeature::SpecialInode))) {
      // 单项访问无法隐藏节点时，直接返回不支持。
      return makeError(StatusCode::kNotSupported, "client lacks SpecialInode feature");
    }
    // 这里不拒绝延迟 EOF，旧客户端仍可读取长度锚点。
    return Void{};
  }

  // 按可选项检查批量属性或重命名响应中实际携带的节点。
  template <typename T>
  Result<Void> checkInodeFeatures(const std::optional<T> &inode) const {
    // 空项没有需要解码的 inode，保留其原有缺省语义。
    return inode ? checkInodeFeatures(*inode) : Result<Void>(Void{});
  }
  // 路径批查用独立结果保留每条路径的访问错误。
  template <typename T>
  Result<Void> checkInodeFeatures(const Result<T> &inode) const {
    // 只检查成功项，避免把单条路径的失败升级为整批失败。
    return inode ? checkInodeFeatures(*inode) : Result<Void>(Void{});
  }
  // 利用响应的成员形状同时支持单节点、批量和无属性应答。
  template <typename Rsp>
  Result<Void> checkResponseFeatures(const Rsp &rsp) const {
    // 单项属性不兼容时直接返回错误，不能像批查那样只隐藏一项。
    if constexpr (requires { rsp.stat; }) RETURN_ON_ERROR(checkInodeFeatures(rsp.stat));
    // 仅对含节点数组的响应实例化逐项检查。
    if constexpr (requires { rsp.inodes; }) {
      // 依次检查仍会传输的节点，遇到不兼容布局即返回错误。
      for (const auto &inode : rsp.inodes) RETURN_ON_ERROR(checkInodeFeatures(inode));
    }
    // 无节点或所有可见项都能解码时允许返回。
    return Void{};
  }

  // Prepares a response for this client before checkResponseFeatures. A legacy client
  // must not fail a whole batch stat because of one FIFO or socket: such inodes are
  // hidden item by item, and only accessing that name itself fails. Listings with
  // attributes drop them while paging (ListOp).
  // 普通操作、批处理及结果缓存命中都按本次请求的能力适配成功响应。
  template <typename Rsp>
  Result<Void> adaptResponseFeatures(Rsp &rsp) const {
    // 先改写旧客户端无法解码的批量特殊项，避免牵连同批其他文件。
    if (!(clientFeatures & uint8_t(ClientFeature::SpecialInode))) hideSpecialInodes(rsp);
    // 再检查剩余节点，单项特殊节点与不支持的布局仍会报错。
    // 此时操作可能已提交，响应适配失败不会回滚先前的元数据写入。
    return checkResponseFeatures(rsp);
  }

  // 原地替换特殊节点并保留数组下标，调用方可按原请求顺序取结果。
  template <typename Rsp>
  static void hideSpecialInodes(Rsp &rsp) {
    // 单项响应没有可替换的数组槽位，留给后续能力检查。
    if constexpr (requires { rsp.inodes; }) {
      // 逐个处理位置，便于同步清理同下标的版本。
      for (size_t i = 0; i < rsp.inodes.size(); ++i) {
        // 引用响应中的原槽位，替换结果直接进入待发送报文。
        auto &inode = rsp.inodes[i];
        // 按 ID 批查用可选值表示缺失，不能在该槽位编码独立错误。
        if constexpr (std::is_same_v<std::decay_t<decltype(inode)>, std::optional<Inode>>) {
          // 已经为空的槽位可能表示条件命中，不改它的版本。
          if (inode && inode->isSpecial()) {
            // As if absent; a zero version never claims the client's cached copy is current.
            // 让旧客户端把该特殊节点视作未找到。
            inode.reset();
            // 只有响应定义了并行版本数组才尝试清理标签。
            if constexpr (requires { rsp.versions; }) {
              // 清零对应版本，防止客户端把隐藏后的空槽当成缓存命中。
              if (i < rsp.versions.size()) rsp.versions[i] = 0;
            }
          }
        // 按路径批查能逐项携带错误，目录列表的裸节点则由 ListOp 分页过滤。
        } else if constexpr (std::is_same_v<std::decay_t<decltype(inode)>, Result<Inode>>) {
          // 只替换成功读到的特殊节点，保留原路径解析错误。
          if (inode && inode->isSpecial()) {
            // 同批其他路径仍可成功，访问该名称的调用者单独收到不支持。
            inode = makeError(StatusCode::kNotSupported, "client lacks SpecialInode feature");
          }
        }
      }
    }
  }

  // 要求能组合出客户端实例和逻辑请求两部分幂等键。
  Result<Void> checkUuid() const {
    // 缺少客户端 UUID 时无法区分请求来自哪个实例。
    if (client.uuid == Uuid::zero()) return INVALID("Invalid client uuid");
    // 缺少请求 UUID 时无法区分同一实例发出的不同操作。
    if (uuid == Uuid::zero()) return INVALID("Invalid request uuid");
    // 两项均非零才允许依赖幂等记录重试。
    return VALID;
  }
};
// 元数据响应的公共序列化基类，操作错误由外层结果传递。
struct RspBase {
  // 空值占据公共报文位置，不携带业务状态。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// authentication
// MetaOperator::authenticate 在认证开关关闭时原样返回请求中的用户。
struct AuthReq : ReqBase {
  // 保留空请求体的位置，凭据随公共用户字段发送。
  SERDE_STRUCT_FIELD(dummy, Void{});

 public:
  // 解码前允许先构造未填充用户的认证请求。
  AuthReq() = default;
  // 客户端以待核验的用户构造请求。
  AuthReq(UserInfo user)
      // 将身份和凭据交给公共请求头持有。
      : ReqBase(std::move(user)) {}
  // 此处不判断凭据真伪，认证失败由服务端返回。
  Result<Void> valid() const { return VALID; }
};

// 认证成功后返回服务端处理过的用户信息。
struct AuthRsp : RspBase {
  // 启用认证时，客户端从这里取回用户库核验后的身份和权限信息。
  SERDE_STRUCT_FIELD(user, UserInfo{});

 public:
  // 为接收认证结果预留默认用户值。
  AuthRsp() = default;
  // 由认证入口把核验后的用户封装进响应。
  AuthRsp(UserInfo user)
      : user(std::move(user)) {}
};

// statFs
// 查询文件系统整体空间，无需指定路径或文件。
struct StatFsReq : ReqBase {
 public:
  // 允许接收端先构造空的空间查询请求。
  StatFsReq() = default;
  // 发起查询时只需要调用者身份。
  StatFsReq(UserInfo user)
      // 用户身份供入口认证，FileHelper 返回各用户共用的空间汇总。
      : ReqBase(std::move(user)) {}
  // 请求无需额外校验，FileHelper 正常运行但汇总缓存缺失或过期时返回 kResourceBusy。
  Result<Void> valid() const { return VALID; }
};
// FileHelper 汇总存储空间后按字节返回三项统计。
struct StatFsRsp : RspBase {
  // 只累加本轮查询成功的非备份盘容量，部分节点查询失败时汇总可能不完整。
  SERDE_STRUCT_FIELD(capacity, uint64_t(0));
  // 用总容量减去汇总可用空间得到已用字节数。
  SERDE_STRUCT_FIELD(used, uint64_t(0));
  // 各盘可用空间先限制在其容量以内，再参与汇总。
  SERDE_STRUCT_FIELD(free, uint64_t(0));

 public:
  // 尚未填充统计时三项均为零。
  StatFsRsp() = default;
  // 直接接收同一份空间统计中的容量、用量和余量。
  StatFsRsp(uint64_t capacity, uint64_t used, uint64_t free)
      // 保存容量作为上层换算文件系统块数的基数。
      : capacity(capacity),
        // 保留汇总时计算的占用量。
        used(used),
        // 可用字节数由调用方按块大小折算。
        free(free) {}
};

// stat
// getattr 与单名查找共用请求，客户端可携带本地副本的版本进行条件查询。
struct StatReq : ReqBase {
  // 省略路径时直接查询 parent 所指节点，有路径时从给定起点解析。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 末级是否跟随符号链接会影响能否复用单名查找副本。
  SERDE_STRUCT_FIELD(flags, AtFlags());
  // Conditional stat: versions of the copies the client already holds, as
  // returned by an earlier StatRsp (0 = none). `cachedVersion` labels the
  // inode: path.parent for a getattr, `cachedInodeId` for a single-name lookup,
  // whose directory entry is labeled by `cachedEntryVersion`. Servers that
  // cannot validate them, and other request shapes, ignore them.
  // 标识缓存的 inode 内容，零表示没有可供验证的副本。
  SERDE_STRUCT_FIELD(cachedVersion, uint64_t(0));
  // 单名查找还要验证父目录下该名称的映射没有改变。
  SERDE_STRUCT_FIELD(cachedEntryVersion, uint64_t(0));
  // 指明缓存目录项原先指向的节点，防止名称被替换后复用旧属性。
  SERDE_STRUCT_FIELD(cachedInodeId, InodeId(0));

 public:
  // 默认不提供任何缓存标签，服务端可直接返回完整属性。
  StatReq() = default;
  // 先构造查询条件，是否附带版本由 statUncoalesced 查缓存后决定。
  StatReq(UserInfo user, PathAt path, AtFlags flags)
      // 将路径访问权限检查所需的用户传给服务端。
      : ReqBase(std::move(user)),
        // 请求持有解析起点和可选路径，重试仍使用同一查询对象。
        path(std::move(path)),
        // 保留调用者对末级符号链接的处理要求。
        flags(flags) {}
  // 当前 AtFlags 校验直接通过，路径存在性留给查询操作判定。
  Result<Void> valid() const { return flags.valid(); }
};
// 条件查询可只确认版本，普通查询则传回完整节点。
struct StatRsp : RspBase {
  // `stat.id == InodeId::unchanged()`: the client's copy of the inode named in
  // the request is current, so no inode is sent and `version` echoes the
  // request's cachedVersion.
  // unchanged 哨兵要求客户端核对回显版本后从本地副本解码。
  // 缺少对应副本或任一版本不匹配时，statUncoalesced 返回数据损坏错误。
  SERDE_STRUCT_FIELD(stat, Inode());
  // Versions labeling the returned inode and, for a lookup, the directory
  // entry that led to it; 0 means the reply must not be cached by version.
  // 节点版本为零时不能用这份属性发起后续条件验证。
  SERDE_STRUCT_FIELD(version, uint64_t(0));
  // 单名查找的目录项独立标记，直接按 ID 查询无需该版本。
  SERDE_STRUCT_FIELD(entryVersion, uint64_t(0));

 public:
  // 默认标签为零，未提供版本的服务端仍可返回普通属性。
  StatRsp() = default;
  // 从完整节点构造结果后，支持条件查询的路径再补版本。
  StatRsp(Inode stat)
      // 将节点内容交给响应，客户端必要时还会解析延迟 EOF。
      : stat(std::move(stat)) {}
};

// batchStat & batchStatByPath
// 按节点号批查属性，每个输入位置对应一个可选结果。
struct BatchStatReq : ReqBase {
  // 顺序决定结果与缓存标签的下标关系。
  SERDE_STRUCT_FIELD(inodeIds, std::vector<InodeId>());
  // Empty, or aligned with inodeIds: the version of each copy the client holds
  // (0 = none). See StatReq::cachedVersion.
  // 服务端仅在长度与节点数组一致时逐项验证非零版本。
  SERDE_STRUCT_FIELD(cachedVersions, std::vector<uint64_t>());

 public:
  // 空版本数组表示无需尝试复用客户端副本。
  BatchStatReq() = default;
  // 客户端先收集目标节点号，再按本地命中情况填写版本。
  BatchStatReq(UserInfo user, std::vector<InodeId> inodeIds)
      // 整批查询共用调用者身份。
      : ReqBase(std::move(user)),
        // 接管节点号数组，保持调用方排列顺序。
        inodeIds(std::move(inodeIds)) {}

  // 版本数组不匹配时服务端忽略提示，协议层不拒绝整批。
  Result<Void> valid() const { return VALID; }
};

// 以平行数组区分返回新值、确认旧副本和查无此项。
struct BatchStatRsp : RspBase {
  // 空槽可能表示未找到或副本有效，必须结合版本判断。
  SERDE_STRUCT_FIELD(inodes, std::vector<std::optional<Inode>>());
  // Empty from servers without conditional stat; otherwise aligned with
  // inodes, labeling each returned inode (0 = none). An empty inodes[i] whose
  // version echoes the request's nonzero cachedVersions[i] means the client's
  // copy is current: one key has one value per version.
  // 客户端先核对结果和版本数组都与请求等长，再用空槽回显的非零版本确认副本。
  SERDE_STRUCT_FIELD(versions, std::vector<uint64_t>());

 public:
  // 默认两个数组都为空，兼容没有版本的旧应答。
  BatchStatRsp() = default;
  // 仅提供节点数组也可构造无版本的响应。
  BatchStatRsp(std::vector<std::optional<Inode>> inodes)
      // 移入整批可选值，保留中间的空槽。
      : inodes(std::move(inodes)) {}
};

// 按路径批查可区分各路径的解析和访问错误。
struct BatchStatByPathReq : ReqBase {
  // 每条路径各自携带解析起点，结果按此顺序返回。
  SERDE_STRUCT_FIELD(paths, std::vector<PathAt>());
  // 所有路径共用末级符号链接策略。
  SERDE_STRUCT_FIELD(flags, AtFlags());

 public:
  // 默认路径集合为空，等待解码填充。
  BatchStatByPathReq() = default;
  // 将多个路径查询合并到同一用户和标志下发送。
  BatchStatByPathReq(UserInfo user, std::vector<PathAt> paths, AtFlags flags)
      // 每次解析都用相同用户检查目录访问权限。
      : ReqBase(std::move(user)),
        // 接管路径数组，保留逐项错误的对应位置。
        paths(std::move(paths)),
        // 解析各项时复用同一组查找标志。
        flags(flags) {}

  // 只调用公共标志校验，单条路径的错误留在对应结果中。
  Result<Void> valid() const { return flags.valid(); }
};

// 整批 RPC 成功仍可能有部分路径查询失败。
struct BatchStatByPathRsp : RspBase {
  // 每项独立携带节点或错误，旧客户端不支持的特殊项也可单独失败。
  SERDE_STRUCT_FIELD(inodes, std::vector<Result<Inode>>());

 public:
  // 接收端先构造空结果集，再解码各项。
  BatchStatByPathRsp() = default;
  // 将各路径的成功值与失败状态一起封装。
  BatchStatByPathRsp(std::vector<Result<Inode>> inodes)
      // 保持结果顺序，使调用者可以直接与原路径配对。
      : inodes(std::move(inodes)) {}
};

// create
// 按名称创建普通文件，已有同名项时由打开标志和重放判断决定结果。
struct CreateReq : ReqBase {
  // 多级路径先尝试打开已有项，末级缺失时改写为父目录号和单名，再按父目录分批创建。
  // 创建事务对父节点和新目录项登记读冲突，防止并发删除父目录或抢建同名文件。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 可写打开提供会话时在事务内登记，省略时受无会话写策略限制。
  SERDE_STRUCT_FIELD(session, std::optional<SessionInfo>());
  // O_EXCL 控制同名冲突，O_TRUNC 可能要求客户端继续截断已有文件。
  SERDE_STRUCT_FIELD(flags, OpenFlags());
  // 只在新建时取权限位构造 ACL，父目录的组继承规则还会参与计算。
  SERDE_STRUCT_FIELD(perm, Permission());
  // 未指定时采用父目录模板，链尚未分配则由服务端分配。
  SERDE_STRUCT_FIELD(layout, std::optional<Layout>());
  // Legacy server-side truncate parameter. Keep the wire slot and constructor value
  // for old peers; current open/create handlers ignore it.
  // 旧端按该数量分批删块，当前创建操作保留字段以兼容报文。
  SERDE_STRUCT_FIELD(removeChunksBatchSize, uint32_t(0));
  // 请求启用动态条带，实际初始化还取决于 Meta 配置。
  SERDE_STRUCT_FIELD(dynStripe, false);
  // Appended for compatibility: the client's clock for the times of a newly created file. Ignored
  // when the name already exists; old meta servers ignore it and use their own clock.
  // 仅新建分支使用经服务端检查的客户端时间，同名打开不重设创建时间。
  SERDE_STRUCT_TYPED_FIELD(std::optional<UtcTime>, clientTime, std::nullopt);

 public:
  // 默认构造供解码，空路径尚不能通过创建校验。
  CreateReq() = default;
  // 将名称、会话、打开方式及只在新建时使用的属性组合为一次请求。
  CreateReq(UserInfo user,
            PathAt path,
            std::optional<SessionInfo> session,
            OpenFlags flags,
            Permission perm,
            std::optional<Layout> layout = std::nullopt,
            bool dynStripe = false,
            std::optional<UtcTime> clientTime = std::nullopt)
      // 为本次创建分配 UUID，重发时可据目录项上的标识识别已成功的创建。
      : ReqBase(std::move(user), Uuid::random()),
        // 持有原始路径，多级解析后服务端可改写为父节点和末级名称。
        path(std::move(path)),
        // 重放可写创建时，prepareCreateReplay 用会话号判断能否保留写凭据，不重新登记会话。
        session(session),
        // 同名打开沿用创建方指定的访问模式。
        flags(flags),
        // 传递新节点权限，已存在的文件不会因此被改权限。
        perm(perm),
        // 接管可选布局，缺省状态保留继承语义。
        layout(std::move(layout)),
        // 为仍在服务端截断的旧实现提供每批 32 块的参数。
        removeChunksBatchSize(32),
        // 保存客户端对动态条带的选择。
        dynStripe(dynStripe),
        // 将可选操作时钟与同一次创建绑定。
        clientTime(clientTime) {}

  // 在解析路径和按父目录排队前排除无效创建参数。
  Result<Void> valid() const {
    // 即便最终命中已有名称，也先限制客户端时间范围。
    CHECK_TIME(clientTime);
    // 拒绝缺少文件名以及末级为点、双点或根的路径。
    RETURN_ON_ERROR(path.validForCreate());
    // 排除目录打开与写访问或截断的冲突组合。
    RETURN_ON_ERROR(flags.valid());
    // A writable create may omit its session only where Meta allows sessionless writes.
    // 不强制携带会话，但提供时两个标识都必须有效。
    if (session && !session->valid()) return INVALID("session invalid");
    // 允许布局尚未分配链，块大小、条带和链表参数仍须合法。
    if (layout.has_value()) RETURN_ON_ERROR(layout->valid(true));
    // 参数通过后还需检查父目录写权限、目录锁和实际布局能力。
    return VALID;
  }
};
// 返回打开所得节点及客户端完成截断所需的上下文。
struct CreateRsp : RspBase {
  // 新文件或已有文件的属性供客户端建立打开状态。
  SERDE_STRUCT_FIELD(stat, Inode());
  // 新建或命中同一非零创建 UUID 时返回假，避免重试 O_TRUNC 清掉创建后写入的数据。
  SERDE_STRUCT_FIELD(needTruncate, false);
  // The writer credential granted to this O_TRUNC open, echoed to complete its truncate.
  // 批量创建路径仅在本批只有一项创建时才尝试为已有文件的 O_TRUNC 签发凭据。
  SERDE_STRUCT_FIELD(exclusiveWriteToken, std::optional<Uuid>());
  // Versions labeling `stat` and, for a single-name request whose entry names
  // it directly, that directory entry; 0 = none. See StatRsp.
  // 节点副本标签供后续 getattr 验证，零表示无标签。
  SERDE_STRUCT_FIELD(version, uint64_t(0));
  // 名称直接指向返回节点时可另附目录项版本。
  SERDE_STRUCT_FIELD(entryVersion, uint64_t(0));

 public:
  // 缺省不触发数据截断，也不声称拥有独占写凭据。
  CreateRsp() = default;
  // 同时交付文件属性、后续截断要求及可选凭据。
  CreateRsp(Inode stat, bool needTruncate, std::optional<Uuid> exclusiveWriteToken = std::nullopt)
      // 接管操作返回的节点，版本由能确认副本状态的路径补填。
      : stat(std::move(stat)),
        // 客户端据此决定是否继续执行存储截断。
        needTruncate(needTruncate),
        // 将凭据与本次打开绑定，缺省时仍可执行普通截断流程。
        exclusiveWriteToken(exclusiveWriteToken) {}
};

// mkdirs
// 在已解析的目录前缀下创建缺失层级。
struct MkdirsReq : ReqBase {
  // 路径中尚未解析的分量决定需要新建多少级目录。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 新目录 ACL 取这些权限位，父目录设置组继承时还会继承组和相应标志。
  SERDE_STRUCT_FIELD(perm, Permission());
  // 为假时只允许缺最后一级，中间目录缺失会失败。
  SERDE_STRUCT_FIELD(recursive, false);
  // 未指定时沿用父目录布局，普通目录保存供子项继承的模板。
  SERDE_STRUCT_FIELD(layout, std::optional<Layout>());
  // create the (leaf) directory as a blob directory. NOTE: old meta servers silently ignore this
  // field and create a regular directory. Upgrade all meta servers before enabling blob directories.
  // 只将末级建成对象目录，中间层仍允许普通目录项。
  SERDE_STRUCT_FIELD(blobDir, false);

 public:
  // 默认关闭递归和对象目录模式。
  MkdirsReq() = default;
  // 一次指定目录路径、权限、补建策略、布局和末级类型。
  MkdirsReq(UserInfo user,
            PathAt path,
            Permission perm,
            bool recursive,
            std::optional<Layout> layout = std::nullopt,
            bool blobDir = false)
      // 目录项记录这次创建的 UUID，重发可识别已完成的请求。
      : ReqBase(std::move(user), Uuid::random()),
        // 保留完整路径供服务端查找最长已存在前缀。
        path(std::move(path)),
        // 各级新目录共用请求中的初始权限。
        perm(perm),
        // 明确是否可补建缺失的祖先目录。
        recursive(recursive),
        // 保留显式布局与继承父模板的区别。
        layout(std::move(layout)),
        // 末级对象目录需要服务端开启对应功能。
        blobDir(blobDir) {}
  // 先检查路径和模板，具体分量在逐级创建时检查。
  Result<Void> valid() const {
    // 单独一个 inode 号无法给出要新建的名称。
    if (!path.path.has_value() || path.path->empty()) return INVALID("path not set");
    // 目录可持有尚未分配具体链的合法布局模板。
    if (layout.has_value()) RETURN_ON_ERROR(layout->valid(true));
    // 通过后仍可能因缺少父目录或对象目录策略被拒绝。
    return Void{};
  }
};

// 递归创建也只返回最终目录的属性。
struct MkdirsRsp : RspBase {
  // 调用方可由该节点取得新目录号和实际继承的 ACL。
  SERDE_STRUCT_FIELD(stat, Inode());

 public:
  // 默认节点等待目录操作结果填充。
  MkdirsRsp() = default;
  // 将末级目录封装成单节点响应。
  MkdirsRsp(Inode stat)
      // 移入最终节点，无需返回所有中间目录。
      : stat(std::move(stat)) {}
};

// symlink
// 创建符号链接时分别传递新名称和要保存的目标文本。
struct SymlinkReq : ReqBase {
  // 服务端解析链接所在的父目录，末级不跟随现有符号链接。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 目标直接写入链接 inode，创建时无需目标已存在。
  SERDE_STRUCT_FIELD(target, Path());

 public:
  // 解码前新名称和链接目标均为空。
  SymlinkReq() = default;
  // 将访问身份、新链接位置及目标路径绑定到同一次创建。
  SymlinkReq(UserInfo user, PathAt path, Path target)
      // 为目录项生成重放标识，区分重试与其他同名创建。
      : ReqBase(std::move(user), Uuid::random()),
        // 新目录项的名称来自该路径末级。
        path(std::move(path)),
        // 保留目标原文，允许相对链接由后续访问者解析。
        target(std::move(target)) {}
  // 仅校验新链接名称，目标路径不按待创建名称检查。
  Result<Void> valid() const { return path.validForCreate(); }
};
// 返回链接本身的属性，后续查找再决定是否跟随。
struct SymlinkRsp : RspBase {
  // 节点中的链接数据保存请求提供的目标。
  SERDE_STRUCT_FIELD(stat, Inode());

 public:
  // 预留接收符号链接节点的位置。
  SymlinkRsp() = default;
  // 从已创建或重放找到的链接构造响应。
  SymlinkRsp(Inode stat)
      // 将链接节点移交调用方读取属性。
      : stat(std::move(stat)) {}
};

// mknod: create a FIFO or Unix domain socket (see Special)
// 请求在命名空间登记 FIFO 或 Unix 域套接字。
struct MknodReq : ReqBase {
  // 新节点位置由父目录和末级名称确定。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 取权限位初始化特殊节点 ACL，仍遵守父目录组继承规则。
  SERDE_STRUCT_FIELD(perm, Permission());
  // 缺省为 FIFO，节点和目录项都要记录相同种类。
  SERDE_STRUCT_FIELD(kind, Special::Kind::Fifo);

 public:
  // 默认种类有效，路径仍需由报文填充。
  MknodReq() = default;
  // 将节点种类与权限分开传递，避免从权限位推断类型。
  MknodReq(UserInfo user, PathAt path, Permission perm, Special::Kind kind)
      // 用请求 UUID 辨别同名特殊节点是否由本次重试创建。
      : ReqBase(std::move(user), Uuid::random()),
        // 接管新节点的路径供父目录解析。
        path(std::move(path)),
        // 保留请求的权限位供服务端掩码处理。
        perm(perm),
        // 指定要写入特殊节点数据的枚举值。
        kind(kind) {}
  // 校验名称和节点种类，客户端解码能力另由 MknodOp 检查。
  Result<Void> valid() const {
    // 末级必须能作为新目录项的名称。
    RETURN_ON_ERROR(path.validForCreate());
    // 复用特殊节点自身的种类约束，拒绝未支持的类型。
    return Special{kind}.valid();
  }
};
// 创建成功时返回带特殊类型数据的节点。
struct MknodRsp : RspBase {
  // 调用者由节点种类和 ACL 还原文件类型与权限。
  SERDE_STRUCT_FIELD(stat, Inode());

 public:
  // 接收结果前尚未写入实际特殊节点。
  MknodRsp() = default;
  // 将服务端构造的特殊节点作为创建结果。
  MknodRsp(Inode stat)
      // 保留节点数据供响应能力检查和反序列化。
      : stat(std::move(stat)) {}
};

// hardlink
// 为已有节点添加另一个名称，两个目录项共享同一 inode。
struct HardLinkReq : ReqBase {
  // 源可由路径或节点号定位，服务端要求引用仍然有效。
  SERDE_STRUCT_FIELD(oldPath, PathAt());
  // 目标必须能提供一个新目录项名称。
  SERDE_STRUCT_FIELD(newPath, PathAt());
  // 源节点和新路径的解析都接收这一组标志。
  SERDE_STRUCT_FIELD(flags, AtFlags());

 public:
  // 默认没有待链接的源与目标名称。
  HardLinkReq() = default;
  // 同一次调用提供源引用、新名称及链接跟随规则。
  HardLinkReq(UserInfo user, PathAt oldPath, PathAt newPath, AtFlags flags)
      // 用新目录项记录的 UUID 识别重复提交。
      : ReqBase(std::move(user), Uuid::random()),
        // 保存源定位信息，解析后复用其节点号。
        oldPath(std::move(oldPath)),
        // 将目标位置交给服务端检查同名冲突和父目录锁。
        newPath(std::move(newPath)),
        // 保留调用方指定的符号链接解析方式。
        flags(flags) {}
  // 先验证新名称，源的存在性与类型依赖事务读取。
  Result<Void> valid() const {
    // 只要求目标有合法末级，源可以直接用 inode 表示。
    RETURN_ON_ERROR(newPath.validForCreate());
    // 沿用 AtFlags 的公共校验入口。
    RETURN_ON_ERROR(flags.valid());
    // 参数合法后仍需排除目录硬链接等不允许的操作。
    return VALID;
  }
};
// 硬链接操作返回共享节点的属性。
struct HardLinkRsp : RspBase {
  // 成功新增名称后可从节点看到更新的链接计数。
  SERDE_STRUCT_FIELD(stat, Inode());

 public:
  // 等待解码共享节点的最新属性。
  HardLinkRsp() = default;
  // 封装链接目标的节点，无需再按新名称查询。
  HardLinkRsp(Inode stat)
      // 接管包含链接计数的节点副本。
      : stat(std::move(stat)) {}
};

// remove
// 删除一个目录项，递归请求可绑定预查到的目标身份。
struct RemoveReq : ReqBase {
  // 指定路径时不跟随末级链接，省略路径时按目录号反查目录项。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 开启类型检查后，AT_REMOVEDIR 用于区分 rmdir 与 unlink。
  SERDE_STRUCT_FIELD(atFlags, AtFlags());
  // 递归删除必须提供两项 UUID，普通删除是否使用幂等记录还取决于 idempotent_remove。
  SERDE_STRUCT_FIELD(recursive, false);
  // 通用删除可关闭类型限制，专用 unlink 和 rmdir 会打开它。
  SERDE_STRUCT_FIELD(checkType, false);
  // 若名称已改指另一节点，服务端返回未找到，避免误删替换项。
  SERDE_STRUCT_FIELD(inodeId, std::optional<InodeId>());

 public:
  // 默认不递归，也不预设目标节点号。
  RemoveReq() = default;
  // 组合删除方式、类型限制及可选的目标身份约束。
  RemoveReq(UserInfo user,
            PathAt path,
            AtFlags flags,
            bool recursive,
            bool checkType = false,
            std::optional<InodeId> inodeId = std::nullopt)
      // 同一删除请求重试时复用 UUID，供幂等记录匹配。
      : ReqBase(std::move(user), Uuid::random()),
        // 保存待删除名称或可反查的目录号。
        path(std::move(path)),
        // 将调用方的删除标志转入专用字段。
        atFlags(flags),
        // 递归选项同时影响入口权限分级和服务端删除流程。
        recursive(recursive),
        // 指定是否按系统调用的语义核对目标类型。
        checkType(checkType),
        // 允许客户端在递归删除前先查属性再补填目标 ID。
        inodeId(inodeId) {}
  // 兼容按目录号删除，同时对递归操作收紧重试标识要求。
  Result<Void> valid() const {
    // 只有显式传入路径时才检查可删除的末级名称。
    if (path.path.has_value()) RETURN_ON_ERROR(path.validForCreate());
    // 递归操作必须同时具备客户端和请求 UUID。
    if (recursive) RETURN_ON_ERROR(checkUuid());
    // 此处通过不代表已取得父目录写权限或目录锁许可。
    return VALID;
  }
};

// 成功仅确认元数据删除操作，数据回收可由 GC 后续完成。
struct RemoveRsp : RspBase {
  // 无逐块删除进度，失败由 RPC 外层状态表达。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// open
// 打开已有节点，写模式可能建立会话并改变文件元数据。
struct OpenReq : ReqBase {
  // 可直接按 ID 打开，也可让服务端沿路径跟随符号链接。
  SERDE_STRUCT_FIELD(path, PathAt());
  // openV2 复用会话号时仍发送打开请求，服务端重新检查权限并按文件号和会话号登记。
  // 写打开省略会话时，OpenOp 要求开启 allow_sessionless_write_open，并登记 inode 读冲突、撤销旧写凭据。
  SERDE_STRUCT_FIELD(session, std::optional<SessionInfo>());
  // 访问模式决定权限检查，截断标志还决定客户端是否继续操作数据。
  SERDE_STRUCT_FIELD(flags, OpenFlags());
  // Legacy server-side truncate parameter. Keep the wire slot and constructor value
  // for old peers; current open/create handlers ignore it.
  // 旧端使用的删块批量参数，当前 OpenOp 不按此值删除数据。
  SERDE_STRUCT_FIELD(removeChunksBatchSize, uint32_t(0));
  // 写端不支持动态条带时，服务端可解除未扩满的条带限制。
  SERDE_STRUCT_FIELD(dynStripe, false);

 public:
  // 无参构造保留协议缺省值供解码。
  OpenReq() = default;
  // 将可选写会话与一次路径或节点打开关联。
  OpenReq(UserInfo user, PathAt path, std::optional<SessionInfo> session, OpenFlags flags, bool dynStripe = false)
      // 普通打开沿用公共头的零请求 UUID，会话另有独立标识。
      : ReqBase(std::move(user)),
        // 将定位信息移入请求，允许路径为空的按号打开。
        path(std::move(path)),
        // 保留调用者提供的会话供写打开登记。
        session(session),
        // 服务端按这些标志选择只读路径或写事务。
        flags(flags),
        // 保留旧实现约定的每批 32 块。
        removeChunksBatchSize(32),
        // 传递客户端是否支持按需扩展条带。
        dynStripe(dynStripe) {}
  // 在访问节点之前排除互相矛盾的打开方式。
  Result<Void> valid() const {
    // 公共检查先拒绝以写模式或截断方式打开目录。
    RETURN_ON_ERROR(flags.valid());
    // A writable open may omit its session only where Meta allows sessionless writes.
    // 已传会话必须有效，缺省不在此判定能否写入。
    if (session && !session->valid()) return INVALID("session invalid");
    // 只读访问不能同时要求截断或追加，即使入口已按写级别准入。
    if (flags.accessType() == AccessType::READ && (flags.contains(O_TRUNC) || flags.contains(O_APPEND)))
      // 组合冲突时返回无效参数，阻止进入 OpenOp。
      return INVALID("O_RDONLY with O_TRUNC or O_APPEND");
    // 其余组合还要接受节点类型、ACL 和会话策略检查。
    return VALID;
  }
};
// 打开成功返回节点，O_TRUNC 的数据操作可能仍需客户端完成。
struct OpenRsp : RspBase {
  // 保留旧字段位置，打开结果不依赖此数值。
  SERDE_STRUCT_FIELD(_unused, (uint32_t)0);
  // 客户端据此建立句柄并取得存储寻址布局。
  SERDE_STRUCT_FIELD(stat, Inode());
  // 置位表示仍需清零，openCreate 可直接截断，openV2 则交给 FUSE 在交付句柄前完成。
  // FUSE 截断失败时先用 closeUngated 归还租约，再向内核报告截断错误。
  SERDE_STRUCT_FIELD(needTruncate, false);
  // See CreateRsp::exclusiveWriteToken.
  // 开启 otrunc_completion_hint 且登记前没有写会话时，O_TRUNC 写打开才获授新凭据。
  // 复用已有会话也会撤销旧凭据，截断后的同步不能仅凭会话号证明独占。
  SERDE_STRUCT_FIELD(exclusiveWriteToken, std::optional<Uuid>());
  // See CreateRsp::version.
  // OpenOp 本轮写过 inode 就不标版本，仅登记会话而未改 inode 时仍可标记读取的副本。
  SERDE_STRUCT_FIELD(version, uint64_t(0));
  // 名称映射可验证时另带目录项版本。
  SERDE_STRUCT_FIELD(entryVersion, uint64_t(0));

 public:
  // 缺省响应不要求额外截断。
  OpenRsp() = default;
  // 将节点和截断上下文一同返回，避免调用者另查凭据。
  OpenRsp(Inode stat, bool needTruncate, std::optional<Uuid> exclusiveWriteToken = std::nullopt)
      // 保留打开操作看到的节点及其截断版本。
      : stat(std::move(stat)),
        // 记录存储侧尚待完成的工作。
        needTruncate(needTruncate),
        // 未授予凭据时保留空值，服务端仍可按常规方式核实长度。
        exclusiveWriteToken(exclusiveWriteToken) {}
};

// sync
// 将写入或截断后的长度和时间交给 inode 所属 Meta 合并处理。
struct SyncReq : ReqBase {
  // 路由和批处理都按此节点号分组，避免按可能已改变的路径同步。
  // MetaOperator 在分片锁内把后来请求排入同一 inode 的后继批次，达到非零上限后只向新请求返回 kBusy。
  // 入队后释放锁再等待，批次发起者被唤醒后执行批处理，跟随者等各自结果就绪。
  SERDE_STRUCT_FIELD(inode, InodeId());
  // 置位要求本批确定长度，未置位时可只提交时间。
  SERDE_STRUCT_FIELD(updateLength, false);
  // 可顺带上报读取时间，缺省表示本次没有访问时间样本。
  SERDE_STRUCT_FIELD(atime, std::optional<UtcTime>());
  // 写入时刻与是否更新长度独立，服务端检查样本后再合并。
  SERDE_STRUCT_FIELD(mtime, std::optional<UtcTime>());
  // 表示存储已执行截断，服务端不能再用普通写入下界推断新长度。
  SERDE_STRUCT_FIELD(truncated, false);
  // 写入达到的字节长度及对应截断版本，来自未来版本的提示会被拒绝。
  SERDE_STRUCT_FIELD(lengthHint, std::optional<VersionedLength>());
  // Appended for compatibility. Unlike a write hint, this describes the target
  // of a completed storage truncate and the version observed before that work.
  // 记录实际截断目标和操作前的截断版本，供服务端判断是否需要查询存储。
  SERDE_STRUCT_FIELD(truncateHint, std::optional<VersionedLength>());
  // The writer credential, File::exclusiveWriteToken. Legacy clients send it only
  // with a zero truncateHint, and legacy servers reject it elsewhere; other uses
  // need every Meta server to be upgraded. The zero UUID, allowed only on a truncate,
  // is the caller's own claim to be the only writer (Meta's `trust_zero_write_token`);
  // older servers reject it.
  // 截断同步采信非零凭据时要匹配当前令牌及唯一写会话的客户端，失配时仍可查询存储确定长度。
  // 零值声明需开启 trust_zero_write_token，且文件未设不可变标志、用户有写权限。
  SERDE_STRUCT_FIELD(exclusiveWriteToken, std::optional<Uuid>());
  // Appended for compatibility: utimens already accounts for these writes' mtime. Preserve it;
  // update ctime only if the committed length changes. No mtime sample or truncate may accompany
  // this flag. Old meta servers ignore it.
  // 已由显式设时覆盖的写入只同步长度，避免旧写入重新推进 mtime。
  SERDE_STRUCT_FIELD(timeNeutral, false);

  // Length is mandatory; timestamps may piggyback on an otherwise necessary batch write.
  // 仅要求长度同步，时间可随本批其他必要写入一起提交。
  SERDE_STRUCT_FIELD(dataSync, false);
  // Per-request permission to leave exact EOF in the last storage chunk. This is
  // the caller's policy, distinct from File::Flags::kLazyEof (actual server state).
  // Meta honors it while its `lazy_eof` option is on and the batch has a usable hint.
  // 允许尾块保存精确 EOF，能否延迟发布还取决于批中其他请求、布局和可用提示。
  SERDE_STRUCT_FIELD(allowLazyEof, false);

 public:
  // 默认不更新长度，不携带写入或截断证据。
  SyncReq() = default;
  // 构造普通同步或截断通知，普通写提示与截断目标分开填写。
  SyncReq(UserInfo user,
          InodeId inode,
          bool updateLength,
          std::optional<UtcTime> atime,
          std::optional<UtcTime> mtime,
          bool truncated = false,
          std::optional<VersionedLength> hint = std::nullopt)
      // 为同步分配重试标识，结果缓存还会区分操作、用户和节点。
      : ReqBase(std::move(user), Uuid::random()),
        // 保留文件号，转发时仍由同一节点号决定归属。
        inode(inode),
        // 传递本次是否必须处理文件长度。
        updateLength(updateLength),
        // 保留可缺省的访问时间供批量合并。
        atime(atime),
        // 携带本次写入对应的修改时间样本。
        mtime(mtime),
        // 区分普通增长和可能缩短文件的截断。
        truncated(truncated),
        // 构造参数 hint 只写入普通长度提示，截断调用方另填 truncateHint。
        lengthHint(hint) {}
  // 在排队前检查时间、同步模式与长度证据是否自洽。
  Result<Void> valid() const {
    // 限制访问时间，给服务端粒度换算留出范围。
    CHECK_TIME(atime);
    // 对写入时间执行同样的微秒边界检查。
    CHECK_TIME(mtime);
    // 保留已有修改时间只适用于不带新 mtime 的非截断长度更新。
    if (timeNeutral && (!updateLength || mtime || truncated)) {
      // 拒绝含义冲突的时间请求，避免覆盖显式设定的时间。
      return INVALID("timeNeutral requires updateLength without mtime or truncate");
    }
    // 数据同步必须处理长度，不能代替截断完成通知。
    if (dataSync && (!updateLength || truncated)) return INVALID("dataSync requires length without truncate");
    // 只有允许省略时间提交的数据同步才可请求延迟 EOF。
    if (allowLazyEof && !dataSync) return INVALID("allowLazyEof requires dataSync");
    // 旧客户端只能看到长度锚点，主动请求延迟 EOF 必须能从尾块还原精确长度。
    if (allowLazyEof && !(clientFeatures & uint8_t(ClientFeature::LazyEof))) {
      // 调用者未声明解析尾块的能力时明确返回不支持。
      return makeError(StatusCode::kNotSupported, "client lacks LazyEof feature");
    }
    // 截断可能缩短文件，必须要求重新确定长度。
    if (truncated && !updateLength) return INVALID("truncate but not updateLength");
    // 普通同步不能把截断目标当作已完成的存储操作。
    if (truncateHint && !truncated) return INVALID("truncateHint without truncated");
    // 零 UUID 是截断专用的单写者声明，与未传凭据不同。
    if (exclusiveWriteToken && *exclusiveWriteToken == Uuid::zero() && !truncated) {
      // 拒绝在普通写同步中使用这种声明。
      return INVALID("zero exclusiveWriteToken without truncate");
    }
    // 普通同步无需写会话，开启 otrunc_completion_hint 且有截断请求匹配当前非空凭据时才查询唯一写者。
    return VALID;
  }
};
// 同步结果分别报告节点属性和本次时间更新是否已处理。
struct SyncRsp : RspBase {
  // 兼容此前的报文字段排列，客户端不从此处取同步状态。
  SERDE_STRUCT_FIELD(_unused, (uint32_t)0);
  // 延迟 EOF 时，响应中的确认长度可以超过 inode 中持久化的锚点，两者仍在同一尾块。
  SERDE_STRUCT_FIELD(stat, Inode());
  // Old servers always process supplied times; missing fields retain that behavior.
  // 为假时 FUSE 保留待提交的时间，旧端缺字段时按已处理解释。
  // FUSE 在脏节点集合的协程锁内重新登记该文件，后续即便没有新写入也能补交时间。
  SERDE_STRUCT_FIELD(timesCommitted, true);
  // Version labeling `stat`, 0 = none. See StatRsp.
  // 用于标记返回的属性副本，与文件的截断版本含义不同。
  SERDE_STRUCT_FIELD(version, uint64_t(0));

 public:
  // 缺省按旧协议理解时间提交结果。
  SyncRsp() = default;
  // 封装同步确认，数据同步路径可显式报告时间尚未提交。
  SyncRsp(Inode stat, bool timesCommitted = true)
      // 保存本次确认的节点快照。
      : stat(std::move(stat)),
        // 重试命中结果缓存时也须恢复原来的时间确认状态。
        timesCommitted(timesCommitted) {}
};

// close
// 释放打开状态时可在同一批操作中提交最后的长度和时间。
struct CloseReq : ReqBase {
  // 文件号决定关闭请求转发和会话清理的目标。
  SERDE_STRUCT_FIELD(inode, InodeId());
  // closeV2 仅在释放最后一个共享引用时带回会话号，服务端删除会话记录并撤销写凭据。
  // 中间释放若需提交长度或 mtime 就改发 sync，否则发不带会话号的 close，可附带 atime。
  // 最后一个写者关闭且无需更新长度时，若尾块查询失败仍可清理会话并保留延迟 EOF。
  SERDE_STRUCT_FIELD(session, std::optional<SessionInfo>());
  // 需要时将最后一次长度更新并入同节点的同步批次。
  SERDE_STRUCT_FIELD(updateLength, false);
  // 只上报访问时间的关闭可以按读权限准入。
  SERDE_STRUCT_FIELD(atime, std::optional<UtcTime>());
  // 携带修改时间会按写请求准入，即使未更新长度。
  SERDE_STRUCT_FIELD(mtime, std::optional<UtcTime>());
  // 关闭时提供带截断版本的写入下界，供本批合并长度。
  SERDE_STRUCT_FIELD(lengthHint, std::optional<VersionedLength>());
  // Appended for compatibility, see SyncReq::timeNeutral.
  // 显式设时已覆盖这些写入时，关闭只补长度而不重写 mtime。
  SERDE_STRUCT_FIELD(timeNeutral, false);
  // Appended for compatibility: the writer credential, see SyncReq::exclusiveWriteToken.
  // Meta does not use it on close yet, and older servers drop it.
  // 保留写凭据传输位置，当前关闭处理不据此认定唯一写者。
  SERDE_STRUCT_FIELD(exclusiveWriteToken, std::optional<Uuid>());
  // Releases a writable handle opened without a session, including its CloseWrite event.
  // 无会话的写句柄也要产生写关闭事件，不能据会话为空推断仅读。
  SERDE_STRUCT_FIELD(sessionlessWrite, false);

 public:
  // SessionManager 构造清理请求时标记事件来源，该本地字段不随 RPC 传输。
  bool pruneSession = false;

  // 默认关闭不附带写入更新或会话清理标记。
  CloseReq() = default;
  // 组合待释放会话及最后一批需要上报的时间和长度要求。
  CloseReq(UserInfo user,
           InodeId inode,
           std::optional<SessionInfo> session,
           bool updateLength,
           std::optional<UtcTime> atime,
           std::optional<UtcTime> mtime)
      // 带会话的关闭遇到可重试错误才转后台，若由调用方补交写入，closeImpl 会清除相应字段并换 UUID。
      : ReqBase(std::move(user), Uuid::random()),
        // 按原文件号关闭，名称变化不影响会话定位。
        inode(inode),
        // 传回打开时分配的会话，便于服务端在事务中删除。
        session(session),
        // 记录释放句柄时是否还有待处理的长度。
        updateLength(updateLength),
        // 可在关闭读句柄时附带最后访问时间。
        atime(atime),
        // 保留尚需发布的写入时间。
        mtime(mtime) {}
  // 按关闭模式检查时间与会话的组合，防止混用两种写句柄。
  Result<Void> valid() const {
    // 访问时间超界时不进入关闭批次。
    CHECK_TIME(atime);
    // 修改时间也必须能安全参与服务端时间运算。
    CHECK_TIME(mtime);
    // 保留原修改时间必须伴随长度更新且不能另送 mtime。
    if (timeNeutral && (!updateLength || mtime)) {
      // 冲突时拒绝关闭参数，避免对同一写入重复设时。
      return INVALID("timeNeutral requires updateLength without mtime");
    }
    // 关闭没有截断分支，不能使用零值单写者声明。
    if (exclusiveWriteToken && *exclusiveWriteToken == Uuid::zero()) return INVALID("zero exclusiveWriteToken");
    // 无会话写关闭与指定会话删除互斥。
    if (sessionlessWrite && session) return INVALID("sessionless write close cannot carry a session");
    // 常规关闭若回写长度或修改时间，必须能定位有效写会话。
    if (!sessionlessWrite && (updateLength || mtime.has_value())) CHECK_SESSION(session);
    // 仅访问时间的请求无需通过上述写会话检查。
    return VALID;
  }
};
// 关闭成功后向客户端交付节点状态，供更新本地属性副本。
struct CloseRsp : RspBase {
  // 保留历史占位，关闭失败通过外层结果返回。
  SERDE_STRUCT_FIELD(_unused, (uint32_t)0);
  // 返回合并同步及关闭操作后的节点信息。
  SERDE_STRUCT_FIELD(stat, Inode());
  // See SyncRsp::version.
  // 有效版本可供 tryClose 更新客户端缓存。
  SERDE_STRUCT_FIELD(version, uint64_t(0));

 public:
  // 默认没有可复用的属性版本。
  CloseRsp() = default;
  // 由批处理结果或重试缓存中的节点构造应答。
  CloseRsp(Inode stat)
      // 接管节点副本，避免依赖批处理对象继续存活。
      : stat(std::move(stat)) {}
};

// rename
// 同一请求支持普通改名、禁止覆盖、交换和移入回收站。
struct RenameReq : ReqBase {
  // 源名称按末级不跟随链接的方式查找。
  SERDE_STRUCT_FIELD(src, PathAt());
  // 目标名称决定新目录项位置，交换时目标必须存在。
  SERDE_STRUCT_FIELD(dest, PathAt());
  // 移入回收站由此标志指定，MetaClientImpl 会先查源名称本身并填入 inodeId。
  // 移动目录时，RenameOp 确认目标位于回收站下且此标志为真，才按递归删除检查源目录权限。
  SERDE_STRUCT_FIELD(moveToTrash, false);
  // 将预查的源节点号与事务内解析结果比较，名称易主时返回未找到。
  SERDE_STRUCT_FIELD(inodeId, std::optional<InodeId>());
  // 零为普通改名，其他支持的模式各自独占该字段。
  SERDE_STRUCT_FIELD(flags, uint16_t(0));

 public:
  // 默认采用普通改名语义，不绑定源节点号。
  RenameReq() = default;
  // 构造源和目标及可选回收站约束，特殊改名标志由客户端另填。
  RenameReq(UserInfo user,
            PathAt src,
            PathAt dest,
            bool moveToTrash = false,
            std::optional<InodeId> inodeId = std::nullopt)
      // 新目录项写入请求 UUID，支持识别已完成的改名。
      : ReqBase(std::move(user), Uuid::random()),
        // 保存被移动项的原始位置。
        src(std::move(src)),
        // 接管目标路径，跨目录时还要检查目标父目录。
        dest(std::move(dest)),
        // 将移入回收站的意图传给入口权限检查与 RenameOp。
        moveToTrash(moveToTrash),
        // 保留源身份约束，缺省时只按名称解析。
        inodeId(inodeId) {}
  // 核对两端名称、重试身份和改名模式之间的约束。
  Result<Void> valid() const {
    // 源必须指定可移动的末级名称。
    RETURN_ON_ERROR(src.validForCreate());
    // 目标也须包含有效名称，不能仅给出目录号。
    RETURN_ON_ERROR(dest.validForCreate());
    // 移入回收站和交换必须能识别重试，尤其要避免重复交换恢复原状。
    if (moveToTrash || flags == RENAME_EXCHANGE) RETURN_ON_ERROR(checkUuid());
    // 接受零值或两个单独的标志，按位合并两者也不合法。
    if (flags != 0 && flags != RENAME_EXCHANGE && flags != RENAME_NOREPLACE)
      // 拒绝未实现的模式，防止降级成普通覆盖。
      return INVALID("only support RENAME_EXCHANGE | RENAME_NOREPLACE");
    // 回收站只能采用普通改名标志，不能同时交换或禁止覆盖。
    if (flags != 0 && moveToTrash) return INVALID("flags can't be combined with moveToTrash");
    // 名称冲突、父目录锁和源身份仍由事务检查。
    return VALID;
  }
};
// 改名应答可附带移动前源名称所指节点的属性。
struct RenameRsp : RspBase {
  // 保留早期空响应的字段位置。
  SERDE_STRUCT_FIELD(dummy, Void{});
  // 旧响应缺少节点时客户端会再查目标名称，两次操作之间可能发生其他改名。
  SERDE_STRUCT_FIELD(stat, std::optional<Inode>());

 public:
  // 缺省不声称已经取得改名后的节点。
  RenameRsp() = default;
  // 由 RenameOp 把实际移动的节点附在成功响应中。
  RenameRsp(Inode stat)
      // 保留节点原有身份，名称变化不分配新 inode。
      : stat(std::move(stat)) {}
};

// list
// 按目录项名称游标分页，可选择同时读取每项属性。
struct ListReq : ReqBase {
  // 列目录时跟随末级符号链接并检查目录读取权限。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 从上一页末项名称之后继续，空字符串表示从头开始。
  SERDE_STRUCT_FIELD(prev, std::string());
  // A page-size hint: capped at 4096 before rounding up to cache block size.
  // Nonpositive values use the server default; EOF and filtering may return less.
  // 非正值采用服务端默认值，最终页长还受上限、缓存对齐及过滤影响。
  SERDE_STRUCT_FIELD(limit, (int32_t)-1);
  // 仅列名称时保留特殊节点，要求属性且客户端缺少 SpecialInode 能力时才连同名称一起过滤。
  SERDE_STRUCT_FIELD(status, false);

 public:
  // 默认从首页读取名称，页长由服务端决定。
  ListReq() = default;
  // 组合目录位置、排他游标、页长提示及是否读取属性。
  ListReq(UserInfo user, PathAt path, std::string prev = {}, int32_t limit = -1, bool status = false)
      // 使用调用者身份解析目录并检查读权限。
      : ReqBase(std::move(user)),
        // 持有待扫描目录的路径或节点号。
        path(std::move(path)),
        // 保存游标字符串，使异步分页不依赖调用者的缓冲区。
        prev(std::move(prev)),
        // 保留负数等默认页长请求，交给 ListOp 归一化。
        limit(limit),
        // 选择仅列名称还是同时获取可对齐的属性。
        status(status) {}
  // 此处不拒绝非正页长，目录类型由解析结果决定。
  Result<Void> valid() const { return VALID; }
};
// 本页结果使用最后一个可见名称续读，不能靠返回条数判断结束。
struct ListRsp : RspBase {
  // 顺序保存过滤后可见的目录项，最后一项提供下一页游标。
  SERDE_STRUCT_FIELD(entries, std::vector<DirEntry>());
  // 要求属性时与目录项逐个对应，未要求时可为空。
  SERDE_STRUCT_FIELD(inodes, std::vector<Inode>());
  // 整页被隐藏时服务端继续扫描，避免空页却要求客户端取末项。
  SERDE_STRUCT_FIELD(more, false);

 public:
  // 默认空页没有后续内容。
  ListRsp() = default;
  // 将同一页的两个数组和续读标志一起交给调用者。
  ListRsp(std::vector<DirEntry> entries, std::vector<Inode> inodes, bool more)
      // 接管目录项，保留服务端的扫描顺序。
      : entries(std::move(entries)),
        // 同步移入属性数组，保持与名称的对应关系。
        inodes(std::move(inodes)),
        // 客户端据此决定是否继续请求下一页。
        more(more) {}
};

// truncate
// 保留旧服务端分批截断请求的报文结构，当前入口直接返回未实现。
struct TruncateReq : ReqBase {
  // 旧协议按文件号确定截断目标。
  SERDE_STRUCT_FIELD(inode, InodeId(0));
  // 期望截断后的文件长度，单位为字节。
  SERDE_STRUCT_FIELD(length, uint64_t(0));
  // 旧端每轮允许删除的块数，零无法推进批处理。
  SERDE_STRUCT_FIELD(removeChunksBatchSize, uint32_t(0));

 public:
  // 默认批量为零，需填充后才能通过结构校验。
  TruncateReq() = default;
  // 按旧协议组合调用者、目标长度及每轮清理规模。
  TruncateReq(UserInfo user, InodeId inode, uint64_t length, uint32_t removeChunksBatchSize)
      // 把旧调用者身份写入公共头。
      : ReqBase(std::move(user)),
        // 旧截断报文直接定位节点，无路径解析字段。
        inode(inode),
        // 保存期望长度，区别于待删除的块数。
        length(length),
        // 为旧端提供分轮清理的上限。
        removeChunksBatchSize(removeChunksBatchSize) {}
  // 该校验保留旧请求约束，当前 MetaOperator 不进入截断执行流程。
  Result<Void> valid() const {
    // 拒绝无法删除任何块的批量参数。
    if (removeChunksBatchSize == 0) return INVALID("removeChunksBatchSize == 0");
    // 通过结构检查也不代表当前服务支持该方法。
    return VALID;
  }
};
// 旧端以单轮进度和完成标志驱动继续截断。
struct TruncateRsp : RspBase {
  // 本轮移除的块数，供旧调用方累计进度。
  SERDE_STRUCT_FIELD(chunksRemoved, uint32_t(0));
  // 旧协议随进度返回的文件属性。
  SERDE_STRUCT_FIELD(stat, Inode());
  // 为假时仍需继续清理，当前服务不会生成此类成功响应。
  SERDE_STRUCT_FIELD(finished, true);

 public:
  // 默认按无需继续清理构造。
  TruncateRsp() = default;
  // 只有属性时将其解释为没有删块的完成响应。
  TruncateRsp(Inode stat)
      // 委托完整构造函数统一填写零进度和结束标志。
      : TruncateRsp(std::move(stat), 0, true) {}
  // 明确提供单轮删块数量及是否完成。
  TruncateRsp(Inode stat, uint32_t chunksRemoved, bool finished)
      // 保存该轮进度，区别于累计删除量。
      : chunksRemoved(chunksRemoved),
        // 接管旧截断调用返回的节点。
        stat(std::move(stat)),
        // 记录旧客户端是否还需发起下一轮。
        finished(finished) {}
};

// getRealPath
// 解析符号链接并简化路径，支持从目录号反查绝对路径。
struct GetRealPathReq : ReqBase {
  // 有路径时记录解析轨迹，只有节点号时要求它是目录。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 启用后沿父目录回溯至树根，带路径且关闭时直接简化解析轨迹。
  SERDE_STRUCT_FIELD(absolute, false);

 public:
  // 默认不要求将路径轨迹补全到树根。
  GetRealPathReq() = default;
  // 指定解析起点及是否需要绝对路径。
  GetRealPathReq(UserInfo user, PathAt path, bool absolute)
      // 查找路径时以调用者身份遍历目录。
      : ReqBase(std::move(user)),
        // 保留可选路径，决定跟随链接还是从目录号反查。
        path(std::move(path)),
        // 将回溯需求交给 GetRealPathOp。
        absolute(absolute) {}
  // 仅有节点号时的目录类型检查需读取 inode 后进行。
  Result<Void> valid() const { return VALID; }
};
// 返回解析并消去冗余路径分量后的结果。
struct GetRealPathRsp : RspBase {
  // 树根自身返回斜杠，简化为空的相对轨迹返回点。
  SERDE_STRUCT_FIELD(path, Path());

 public:
  // 默认路径待服务端解析结果填充。
  GetRealPathRsp() = default;
  // 允许直接把简化后的路径封装成应答。
  GetRealPathRsp(Path path)
      // 接管路径内容，调用方无需持有解析过程中的目录项。
      : path(std::move(path)) {}
};

// setAttr
// 按需组合属性变更，未提供的可选字段通常保留原值。
struct SetAttrReq : ReqBase {
  // 带路径时走路径事务，仅有节点号时按该节点分发批处理。
  SERDE_STRUCT_FIELD(path, PathAt());
  // 服务端默认跟随末级链接，显式 NOFOLLOW 可阻止跟随。
  SERDE_STRUCT_FIELD(flags, AtFlags());
  // 指定新属主，非根用户转移所有权还需服务端核验目标账户。
  SERDE_STRUCT_FIELD(uid, std::optional<Uid>());
  // 指定目标组，是否允许变更由原 ACL 和用户组权限决定。
  SERDE_STRUCT_FIELD(gid, std::optional<Gid>());
  // 新权限位与属主、属组变更一起计算，服务端可清除特殊权限位。
  SERDE_STRUCT_FIELD(perm, std::optional<Permission>());
  // 缺省保留访问时间，负一微秒的 NOW 标记要求使用操作时钟。
  SERDE_STRUCT_FIELD(atime, std::optional<UtcTime>());
  // 可显式设置修改时间，指明具体时间比只请求当前时间有更严格的权限要求。
  SERDE_STRUCT_FIELD(mtime, std::optional<UtcTime>());
  // 只修改普通目录的继承模板，对象目录的固定布局不允许替换。
  SERDE_STRUCT_FIELD(layout, std::optional<Layout>());
  // 变更 inode 标志位，请求中不能出现支持掩码之外的位。
  SERDE_STRUCT_FIELD(iflags, std::optional<IFlags>());
  // 已启用动态条带且当前宽度小于请求值时才扩展，宽度为零的文件不会因此启用动态条带。
  SERDE_STRUCT_FIELD(dynStripe, uint32_t(0));
  // 外层空表示不修改，内层空表示清除物理大小，有值则写入该字节数。
  // FUSE 按 512 字节向上折算占用块数，清除记录后改用逻辑长度估算。
  SERDE_STRUCT_FIELD(physicalSize, std::optional<std::optional<uint64_t>>());
  // Appended for compatibility: the operation clock for NOW fields and ctime, independent of any
  // explicit time values. Meta uses it for owner/root regular files; other cases use meta time.
  // 供 NOW 和 ctime 选取操作时钟，独立于用户明确指定的时间值。
  SERDE_STRUCT_TYPED_FIELD(std::optional<UtcTime>, clientTime, std::nullopt);

 public:
  // Server-local, never serialized: the user store entry of `uid` when a chown-transfer may target it, with its gid
  // and groups (SetAttr::chownTransfer). MetaOperator::setAttr resets and fills it after authentication,
  // so a forwarded request is validated again by its owner.
  // 仅本机保存核验后的目标用户及组信息，转发到归属端后重新查询。
  std::optional<UserInfo> transferTarget = std::nullopt;

  // 构造仅更新目录模板的请求，保留路径解析标志。
  static SetAttrReq setLayout(UserInfo user, PathAt path, AtFlags flags, Layout layout) {
    // 跳过身份、权限和时间槽位，把布局移入对应可选项。
    return {std::move(user), std::move(path), flags, {}, {}, {}, {}, {}, std::move(layout)};
  }
  // 将属主、属组、权限和 inode 标志放在一次属性操作内更新。
  static SetAttrReq setPermission(UserInfo user,
                                  PathAt path,
                                  AtFlags flags,
                                  std::optional<Uid> uid,
                                  std::optional<Gid> gid,
                                  std::optional<Permission> perm,
                                  std::optional<IFlags> iflags = std::nullopt) {
    // 保留调用方省略的字段，避免把未指定的 UID 或权限解释成零。
    return {std::move(user), std::move(path), flags, uid, gid, perm, {}, {}, {}, iflags};
  }
  // 单独更新 inode 标志时使用默认路径解析策略。
  static SetAttrReq setIFlags(UserInfo user, PathAt path, IFlags iflags) {
    // 仅填充标志位，不附带属主变更或时间更新。
    return {std::move(user), std::move(path), AtFlags(), {}, {}, {}, {}, {}, {}, iflags};
  }
  // 分别传入访问时间、修改时间及可选操作时钟。
  static SetAttrReq utimes(UserInfo user,
                           PathAt path,
                           AtFlags flags,
                           std::optional<UtcTime> atime,
                           std::optional<UtcTime> mtime,
                           std::optional<UtcTime> clientTime = std::nullopt) {
    // 将 clientTime 放在末尾，使 NOW 与显式时间值可同时表达。
    return {std::move(user), std::move(path), flags, {}, {}, {}, atime, mtime, {}, {}, {}, {}, clientTime};
  }
  // 写入或截断跨出当前授权条带范围时按文件号申请扩展。
  static SetAttrReq extendStripe(UserInfo user, InodeId inode, uint32_t stripe) {
    // 直接定位文件并填写目标宽度，其余属性沿用默认值。
    return {std::move(user), PathAt(inode), AtFlags{}, {}, {}, {}, {}, {}, {}, {}, stripe};
  }
  // 按文件号设置或清除物理大小记录。
  static SetAttrReq setPhysicalSize(UserInfo user, InodeId inode, std::optional<uint64_t> physicalSize) {
    // 将可选大小传给双层可选字段，内层为空时仍表示一次清除操作。
    return {std::move(user), PathAt(inode), AtFlags{}, {}, {}, {}, {}, {}, {}, {}, {}, physicalSize};
  }
  // 在进入属性事务前排除越界时间、非法模板和未知标志。
  Result<Void> valid() const {
    // 检查访问时间范围，允许表示 NOW 的负一微秒。
    CHECK_TIME(atime);
    // 限制修改时间，为后续时间粒度换算保留空间。
    CHECK_TIME(mtime);
    // 客户端操作时钟也要通过同一边界检查。
    CHECK_TIME(clientTime);
    // 允许模板尚未选链，仍须满足布局参数的约束。
    if (layout.has_value()) RETURN_ON_ERROR(layout->valid(true));
    // 将请求位与支持集合的补集相交，检测任一未知位。
    if (iflags && (*iflags & ~FS_FL_SUPPORTED)) {
      // 返回无效参数并列出实际支持的掩码，避免静默丢弃标志。
      return MAKE_ERROR_F(StatusCode::kInvalidArg, "only support {:x}", (uint32_t)FS_FL_SUPPORTED);
    }
    // 目标类型、所有权和具体变更权限在读取 inode 后判定。
    return VALID;
  }
};

// 返回属性变更后的节点，让客户端看到服务端最终采用的值。
struct SetAttrRsp : RspBase {
  // 包含权限调整、时间取整或条带扩展后的实际状态。
  SERDE_STRUCT_FIELD(stat, Inode());
  // See SyncRsp::version.
  // 有标签时可更新属性缓存，零表示不能凭版本复用。
  SERDE_STRUCT_FIELD(version, uint64_t(0));

 public:
  // 未填入标签时按普通属性应答处理。
  SetAttrRsp() = default;
  // 将修改所得节点封装为单项响应。
  SetAttrRsp(Inode stat)
      // 移入节点快照，批处理完成时可另附版本。
      : stat(std::move(stat)) {}
};

// pruneSession
// 客户端无法确定打开是否成功时，可按会话 UUID 提交清理标记。
struct PruneSessionReq : ReqBase {
  // 此处的同名字段属于派生请求，PruneSessionOp 用它标识待清理会话的客户端。
  SERDE_STRUCT_FIELD(client, ClientId::zero());
  // 每个 UUID 分别构造一条 FileSession 清理记录。
  SERDE_STRUCT_FIELD(sessions, std::vector<Uuid>());
  // 保留已弃用的逐项同步选项，当前写标记流程不读取该数组。
  SERDE_STRUCT_FIELD(needSync, std::vector<bool>());  // deperated

 public:
  // 默认没有需要登记的清理项。
  PruneSessionReq() = default;
  // 客户端后台任务将同一实例的待清理会话合并发送。
  PruneSessionReq(ClientId client, std::vector<Uuid> sessions)
      // 公共请求头按默认值初始化，清理目标另由派生字段提供。
      : ReqBase(),
        // 将目标客户端与下方会话列表绑定。
        client(client),
        // 接管整批 UUID，重试时仍针对原来的会话集合。
        sessions(std::move(sessions)) {}
  // 此处不检查列表长度，服务端逐项写入时传播事务错误。
  Result<Void> valid() const { return VALID; }
};
// 成功表示清理标记已处理，不能据此推断后台会话回收已经结束。
struct PruneSessionRsp : RspBase {
  // 清理请求没有逐项结果，整批错误从外层返回。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// dropUserCache
// 管理调用在接收请求的 Meta 上清除用户信息缓存。
struct DropUserCacheReq : ReqBase {
  // 指定单个待清除用户，未指定且不清空全部时没有操作。
  SERDE_STRUCT_FIELD(uid, std::optional<Uid>());
  // 为真时优先清空整个缓存，即便同时携带 UID。
  SERDE_STRUCT_FIELD(dropAll, false);

 public:
  // 默认既不指定用户也不清空全部。
  DropUserCacheReq() = default;
  // 允许调用者选择单用户失效或全量清空。
  DropUserCacheReq(std::optional<Uid> u, bool d)
      // 保留用户缺省和显式 UID 为零的区别。
      : uid(std::move(u)),
        // 传递全量清空开关供 MetaOperator 优先判断。
        dropAll(d) {}
  // 不要求两字段互斥，实际分支由服务端按优先级选择。
  Result<Void> valid() const { return VALID; }
};
// 缓存清理完成后只确认调用成功。
struct DropUserCacheRsp : RspBase {
  // 不返回被清除的用户数量。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// lockDirectory
// 在目录 inode 的事务中修改持锁客户端，目录项写操作会检查该记录。
struct LockDirectoryReq : ReqBase {
  // 区分需核对现有持有者的普通操作与可直接替换或清除的操作。
  enum class LockAction : uint8_t {
    // 无锁或本客户端持有时可加锁，其他客户端持有则返回 kNoLock。
    TryLock,
    // 通过目录写权限检查后可覆盖现有持有者。
    PreemptLock,
    // 只有当前持有者能正常解锁，无锁或 UUID 不符都失败。
    UnLock,
    // 无需核对持有者，目录本来无锁也可成功。
    Clear,
  };
  // 按目录号加载锁记录，非目录和对象目录会被拒绝。
  SERDE_STRUCT_FIELD(inode, InodeId());
  // 默认尝试加锁，避免无意中抢占其他客户端的锁。
  SERDE_STRUCT_FIELD(action, LockAction::TryLock);

 public:
  // 未指定动作时沿用普通尝试模式。
  LockDirectoryReq() = default;
  // 调用者提供用户、目录和动作，持锁实例来自公共请求头。
  LockDirectoryReq(UserInfo user, InodeId inode, LockAction action)
      // 目录 ACL 用此用户判断是否有写权限。
      : ReqBase(user),
        // 事务读取和写回都针对同一个目录节点。
        inode(inode),
        // 选择是否核对原持有者以及最终写入或清除锁。
        action(action) {}
  // 节点类型、动作合法性和持有者关系由 LockDirectoryOp 判定。
  Result<Void> valid() const { return VALID; }
};

// 仅确认目录锁操作结果，不返回额外的租约或锁令牌。
struct LockDirectoryRsp : RspBase {
  // 锁冲突由外层错误表示，空负载不携带持有者。
  SERDE_STRUCT_FIELD(dummy, Void{});

 public:
  // 成功时直接构造空确认。
  LockDirectoryRsp() = default;
};

// startMigration
// CopyTask 在复制数据前申请把目标布局登记为迁移中的第二布局。
struct StartMigrationReq : ReqBase {
  // 服务端要求文件仍有链接、无写会话且未进入其他迁移阶段。
  SERDE_STRUCT_FIELD(inode, InodeId());
  // 目标布局由服务端分配新版本，未指定具体链时再选链。
  SERDE_STRUCT_FIELD(layout, Layout());

 public:
  // 默认布局仍需迁移操作检查，不能据构造成功认定可迁移。
  StartMigrationReq() = default;
  // 将待迁移文件与期望的数据放置方案一起发送。
  StartMigrationReq(UserInfo user, InodeId inode, Layout layout)
      // 服务端按调用用户检查文件写权限。
      : ReqBase(user),
        // 后续复制和布局切换沿用同一个文件号。
        inode(inode),
        // 保留目标方案，服务端在第二布局副本中解析禁用策略和版本。
        layout(layout) {}
  // 实际状态检查留给事务，延迟 EOF 或已有第二布局状态会阻止启动。
  Result<Void> valid() const { return VALID; }
};

// 成功表示第二布局已登记为 MIGRATING，复制工作仍由迁移任务执行。
struct StartMigrationRsp : RspBase {
  // 无数据复制进度，失败由外层结果给出。
  SERDE_STRUCT_FIELD(dummy, Void{});

 public:
  // 启动事务成功后只需返回确认。
  StartMigrationRsp() = default;
};

// completeMigration
// CopyTask 完成复制后请求交换主布局与迁移目标布局。
struct CompleteMigrationReq : ReqBase {
  // 指定处于 MIGRATING 且已有第二布局的文件。
  SERDE_STRUCT_FIELD(inode, InodeId());

 public:
  // 解码时先保留默认节点号。
  CompleteMigrationReq() = default;
  // 目标布局取自 inode，重发时若已是 STALE，服务端返回 kMigrationFailed，避免再次交换。
  CompleteMigrationReq(UserInfo user, InodeId inode)
      // 切换前仍按请求用户核对文件写权限。
      : ReqBase(user),
        // 用节点号在事务中重新读取当前布局，避免客户端覆盖新状态。
        inode(inode) {}
  // 状态不符由 CompleteMigrationOp 报迁移失败，缺少预期布局另报内部错误。
  Result<Void> valid() const { return VALID; }
};

// 成功后原主布局以 STALE 状态保留，供后续核对和清理。
struct CompleteMigrationRsp : RspBase {
  // 不随确认返回布局，清理任务会重新读取节点。
  SERDE_STRUCT_FIELD(dummy, Void{});

 public:
  // 交换布局并写回成功后构造空应答。
  CompleteMigrationRsp() = default;
};

// removeSecondLayout
// CleanupTask 核对两套布局的块校验信息后请求移除旧布局描述。
struct RemoveSecondLayoutReq : ReqBase {
  // 只允许清除指定文件上已标为 STALE 的第二布局。
  SERDE_STRUCT_FIELD(inode, InodeId());

 public:
  // 默认请求尚未指定需清理的文件。
  RemoveSecondLayoutReq() = default;
  // 按文件号清除迁移残留状态，调用方无须重传布局。
  RemoveSecondLayoutReq(UserInfo user, InodeId inode)
      // 由服务端根据调用用户检查写权限。
      : ReqBase(user),
        // 指向已完成切换的文件，当前主布局保持不变。
        inode(inode) {}
  // 事务读取后再核对 STALE，不能直接清除正在复制的目标。
  Result<Void> valid() const { return VALID; }
};

// 成功表示第二布局字段已清空且状态回到 INVALID。
struct RemoveSecondLayoutRsp : RspBase {
  // 该操作只确认元数据变更，不报告存储块删除进度。
  SERDE_STRUCT_FIELD(dummy, Void{});

 public:
  // 状态重置后返回空确认。
  RemoveSecondLayoutRsp() = default;
};

// batchUpdateAtime
// 客户端将读取过的节点合并上报，减少逐次更新访问时间的开销。
struct BatchUpdateAtimeReq : ReqBase {
  // 可按节点归属分组转发，转发失败的分组由本地 AtimeTracker 接收。
  SERDE_STRUCT_FIELD(inodes, std::vector<InodeId>());

 public:
  // 空批次没有需要记录的访问。
  BatchUpdateAtimeReq() = default;
  // 将同批访问合并为一个请求，无需逐项发送时间戳。
  BatchUpdateAtimeReq(UserInfo user, std::vector<InodeId> inodes)
      // 转发分组时沿用本次请求的用户信息。
      : ReqBase(std::move(user)),
        // 移入节点列表以便异步分组和跟踪。
        inodes(std::move(inodes)) {}
  // 协议层不逐个加载节点，是否跟踪由服务端配置决定。
  Result<Void> valid() const { return VALID; }
};

// 跟踪关闭时也返回成功，空确认不保证每个 atime 已经持久化。
struct BatchUpdateAtimeRsp : RspBase {};

// Best-effort read protection. Meta forwards reports to the meta cache directory shard owning
// each inode; reports are additive and missing IDs expire there.
// 向缓存目录分片增量报告正在读取的节点，漏报的保护会自然过期。
struct ReportReadSessionsReq : ReqBase {
  // 客户端按批取样，未列出的节点不会因此被立即解除保护。
  SERDE_STRUCT_FIELD(inodes, std::vector<InodeId>());
  // 同批重试沿用采样时间，Meta 拒绝早于允许窗口或超前超过五秒的报告。
  // 目录分片按向上取整到秒的接收时间续期，不用客户端时钟计算到期时间。
  SERDE_STRUCT_FIELD(observedAt, UtcTime());

 public:
  // 上报和查询共用节点号范围检查，客户端拆批前也可先校验整组。
  static Result<Void> validInodes(const std::vector<InodeId> &inodes) {
    // 遍历所有待保护的节点号，任一越界即拒绝该批。
    for (auto id : inodes) {
      // Also covers virtual ids, which are all above normalMax().
      // 拒绝超过普通节点上界的保留号和虚拟号，不在此查询节点是否存在。
      if (id > InodeId::normalMax()) return INVALID("read sessions require real inodes");
    }
    // 空列表或所有编号均在上界以内时通过。
    return VALID;
  }

  // 此处只检查节点号，报告新鲜度由 ReadSessionManager 按接收时钟判断。
  Result<Void> valid() const { return validInodes(inodes); }
};
// 等待目录客户端上报成功后才确认，目录客户端缺失会返回未就绪。
struct ReportReadSessionsRsp : RspBase {};

// 兼容旧版 GC 查询，按节点号向缓存目录查询读保护状态。
struct QueryReadSessionsReq : ReqBase {
  // 输入顺序决定响应中各个保护状态的位置。
  SERDE_STRUCT_FIELD(inodes, std::vector<InodeId>());

 public:
  // 与上报使用同一编号范围，避免向目录查询虚拟节点。
  Result<Void> valid() const { return ReportReadSessionsReq::validInodes(inodes); }
};
// 兼容查询遇到任一分片错误就整次失败，例如新实例收集未满一个保护期时返回 kReadSessionNotReady。
struct QueryReadSessionsRsp : RspBase {
  // Same order as the request; zero when idle, the full ttlSeconds when held.
  // 按输入顺序编码状态，空闲为零，受保护时固定返回完整 TTL，不能据此推算精确到期时刻。
  SERDE_STRUCT_FIELD(remainingSeconds, std::vector<uint32_t>());
  // Meta 将配置的保护期向上取整到秒，目录分片返回的 TTL 必须与之相同。
  SERDE_STRUCT_FIELD(ttlSeconds, uint32_t(0));
};

// Operations registered in meta/service/JsonOperations.cc: capabilities diagnostics and chown.
// Opaque channel: only the server interprets JSON operations.
// JSON 通道承载服务端注册的操作，具体访问级别由操作名和版本决定。
struct JsonReq : ReqBase {
  // 限制请求正文最多为 16 MiB，按字符串字节数计算。
  static constexpr size_t kMaxRequestSize = 16 * 1024 * 1024;
  // 限定调用方可声明的最大响应正文为 16 MiB。
  static constexpr size_t kMaxResponseSize = 16 * 1024 * 1024;
  // 客户端透传文本，JsonOperations 解析操作名、版本和参数对象。
  SERDE_STRUCT_FIELD(payload, std::string());
  // 为真时额外禁止执行写操作，为假也不能绕过令牌和服务端只读限制。
  SERDE_STRUCT_FIELD(readonly, false);
  // 调用方必须填写非零接收上限，序列化后的正文超过它也会报错。
  // 实际响应大小是在执行操作后检查的，超限错误不能证明写操作未生效。
  SERDE_STRUCT_FIELD(maxResponseSize, uint64_t(0));
  // FUSE supplies the real inode for fd-bound ioctl calls; absent on the command file.
  // 文件描述符上的 ioctl 绑定真实节点，命令文件入口可不绑定。
  SERDE_STRUCT_FIELD(inode, std::optional<InodeId>());

 public:
  // 默认正文和接收上限均为空，发送前必须补齐。
  JsonReq() = default;
  // 构造调用身份和正文后，MetaClientImpl 继续填写响应上限与目标。
  JsonReq(UserInfo user, std::string payload, bool readonly)
      // 为这次 JSON 调用生成请求标识，操作权限仍由注册表决定。
      : ReqBase(std::move(user), Uuid::random()),
        // 移入原始文本，避免客户端按具体操作重写参数。
        payload(std::move(payload)),
        // 保存调用端附加的只读限制。
        readonly(readonly) {}
  // 先检查报文大小和绑定目标，语法与操作版本另由注册表解析。
  Result<Void> valid() const {
    // 请求实际字节数和期望响应上限分别受协议上界约束。
    if (payload.size() > kMaxRequestSize || maxResponseSize > kMaxResponseSize)
      // 任一超限都返回文件过大，区别于空报文等参数错误。
      return makeError(MetaCode::kFileTooLarge, "JSON request or response limit exceeds 16 MiB");
    // 空正文无法指定操作，接收上限为零也无法交付结果。
    if (payload.empty() || !maxResponseSize) return INVALID("invalid JSON payload size");
    // 虚拟控制节点不能充当服务端操作的真实目标。
    if (inode && inode->isVirt()) return INVALID("JSON target must be a real inode");
    // 外层校验通过后仍可能因 JSON 无效或操作未注册而失败。
    return VALID;
  }
};
// 返回操作正文以及 FUSE 回复调用方前需要失效的本地属性。
struct JsonRsp : RspBase {
  // 服务端将处理结果序列化为 JSON 后检查调用方声明的字节上限。
  SERDE_STRUCT_FIELD(payload, std::string());
  // Real inodes whose cached attributes FUSE should invalidate before replying.
  // 例如 chown 会列出属主已变更的节点，供挂载端清除旧缓存。
  SERDE_STRUCT_FIELD(invalidatedInodes, std::vector<InodeId>());

 public:
  // 兼容没有失效列表的旧响应，绑定节点的 ioctl 可回退到本节点。
  JsonRsp() = default;
  // 将序列化结果与受影响的真实节点一起交给挂载端。
  explicit JsonRsp(std::string payload, std::vector<InodeId> invalidatedInodes = {})
      // 接管响应正文供调用者读取。
      : payload(std::move(payload)),
        // 移入失效列表，避免 FUSE 再从操作正文猜测目标。
        invalidatedInodes(std::move(invalidatedInodes)) {}
};

// testRpc
struct TestRpcReq : ReqBase {
  SERDE_STRUCT_FIELD(path, PathAt());
  SERDE_STRUCT_FIELD(flags, uint32_t(0));

 public:
  Result<Void> valid() const { return VALID; }
};
struct TestRpcRsp : RspBase {
  SERDE_STRUCT_FIELD(stat, Inode());
};

/* MetaSerde service */
// 服务号 4 绑定元数据 RPC，以下方法号同时供分派与访问控制使用。
SERDE_SERVICE(MetaSerde, 4) {
  // Read-only methods (callable under the read-only whitelist); other methods not
  // listed default to write (rejected under the read-only whitelist).
  // - remove(7) / open(8) / close(10) / rename(11) are dynamic: their required access
  //   level depends on the request content, see dynamicAccess below. They must NOT
  //   appear in any other list, otherwise access() returns that attribute and the
  //   request-level dynamic check is bypassed.
  // - jsonRequest(26) resolves access from its server-side registry.
  // - sync(9) is NOT read-only: it applies the request's mtime / length hint to the
  //   inode with no session check. A read-only client never writes, so it never needs
  //   sync (fsync on a read-only fd gets EROFS).
  // - pruneSession(16) / batchUpdateAtime(25) do modify metadata, but are required for a
  //   read-only client's normal lifecycle (session cleanup on unmount, atime on read).
  // - reportReadSessions(27) is an advisory lifecycle report, including from read-only mounts.
  //   Peer ACL admission is its trust boundary, not proof that the sender opened each inode;
  //   an admitted client can prolong ordinary-GC retention by continuing to report an inode.
  // - queryReadSessions(28) relays the meta cache directory's held/idle answers (held = full
  //   TTL) to admitted peers; only Meta's GC of the previous release still broadcasts it. It is not a per-user
  //   authorization or a Meta-only endpoint: ReqBase::forward is caller-supplied routing state,
  //   not an authenticated Meta identity.
  // 读级别对端也能发起必要的会话清理与访问上报，表中方法并非全部无写入。
  static constexpr auto kReadonlyMethodIds = std::array<uint16_t, 12>{1, 2, 12, 14, 16, 18, 20, 21, 25, 27, 28, 50};
  // JSON 的注册编号与服务端动态分派共用此常量。
  static constexpr uint16_t kJsonRequestMethodId = 26;
  // 这些方法必须等请求解码后才能判定级别，不能同时列入固定权限表。
  static constexpr auto kDynamicMethodIds = std::array<uint16_t, 5>{7, 8, 10, 11, kJsonRequestMethodId};
  // Admin methods (only callable from the admin whitelist): dropUserCache(17) is an
  // admin_cli op; startMigration(22) / completeMigration(23) / removeSecondLayout(24)
  // rewrite file layouts and are only sent by the migration_main service,
  // whose hosts must be in the admin list. lockDirectory(19) stays a plain write: it
  // is called by FUSE clients (rw peers).
  // 用户缓存清除与三项布局迁移只向管理级对端开放，未列入各表的方法默认要求写权限。
  static constexpr auto kAdminMethodIds = std::array<uint16_t, 4>{17, 22, 23, 24};
  // Request-level access of the dynamic methods, decided after deserialization.
  // By default, remove(7) and rename(11) escalate to admin-only when issued as root with
  // recursive=true / moveToTrash=true: both are mass-deletion paths (a recursive
  // remove wipes a whole tree, a move to trash schedules one for GC) and root
  // bypasses the per-entry permission checks, so on a rw-whitelisted host a
  // compromised root process could still mass-delete data with only a valid rw
  // token. Every other remove / rename stays a plain write callable by rw peers
  // (non-root requests are still bounded by per-entry permission checks).
  // The meta implementation supplies recursive_remove_root_requires_admin from live
  // config. Keep this two-argument entry point for the protocol's default checker.
  // 协议默认检查器接收方法号与对应的已解码请求地址。
  static serde::MethodAccess dynamicAccess(uint16_t methodId, const void *req) {
    // 未提供运行配置时，根用户递归删除默认要求管理权限。
    return dynamicAccessWithPolicy(methodId, req, true);
  }

  // 服务实现传入实时策略，只有根用户递归删除受该开关影响。
  static serde::MethodAccess dynamicAccessWithPolicy(uint16_t methodId,
                                                     // 无类型指针必须与方法号对应，后续按实际请求结构读取字段。
                                                     const void *req,
                                                     // 关闭该开关不会降低根用户移入回收站所需的权限。
                                                     bool rootRecursiveRemoveRequiresAdmin) {
    // 方法号决定可安全读取的请求类型和所需的对端权限。
    switch (methodId) {
      // 删除操作根据发起用户、递归范围和当前策略分级。
      case 7: {
        // The user field is not authenticated yet at this point, but claiming a
        // non-root uid gains nothing: the request is then subject to that uid's
        // token authentication and per-entry permission checks.
        // 从已解码请求取声明的用户，实际身份仍由后续入口认证。
        auto *remove = static_cast<const RemoveReq *>(req);
        // 三个条件同时成立时才提升递归删除所需的准入级别。
        return remove->user.isRoot() && remove->recursive && rootRecursiveRemoveRequiresAdmin
                   // 仅管理级对端可以继续执行受限的根用户递归删除。
                   ? serde::MethodAccess::Admin
                   // 其余删除仍要求写权限，后续还会检查目录 ACL。
                   : serde::MethodAccess::Write;
      }
      // 打开请求可以只读，也可能创建、截断或以写模式访问。
      case 8: {
        // open is a write when creating (O_CREAT), truncating (O_TRUNC, honored by the
        // meta server even with O_RDONLY, see OpenOp::isReadOnly), or opening with a
        // write mode.
        // 使用客户端传入的打开标志决定入口级别，合法性由 OpenReq 另行校验。
        auto &flags = static_cast<const OpenReq *>(req)->flags;
        // O_RDONLY 加 O_TRUNC 在此要求写准入，随后仍会被 OpenReq::valid 判为参数无效。
        return flags.contains(O_CREAT) || flags.contains(O_TRUNC) || flags.accessType() != AccessType::READ
                   // 可能改变文件内容或建立写打开状态时要求写准入。
                   ? serde::MethodAccess::Write
                   // 无创建和截断意图的只读打开可由读级别对端调用。
                   : serde::MethodAccess::Read;
      }
      // 关闭按实际回写字段分级，不能仅凭会话字段判断。
      case 10: {
        // close is a write when it updates the file length or sets mtime (both imply a
        // write session, which a read-only client can never obtain). Closing a read
        // session (atime only) stays read-only.
        // 读取长度更新请求和可选修改时间，访问时间不触发升级。
        auto *close = static_cast<const CloseReq *>(req);
        // 任一写回条件成立即要求写准入，仅更新访问时间仍可按读级别关闭。
        return close->updateLength || close->mtime.has_value() ? serde::MethodAccess::Write : serde::MethodAccess::Read;
      }
      // 改名需单独识别可能引发整树回收的操作。
      case 11: {
        // 从改名请求中取得发起者与回收站标记。
        auto *rename = static_cast<const RenameReq *>(req);
        // 根用户移入回收站固定要求管理权限，普通改名要求写权限。
        return rename->user.isRoot() && rename->moveToTrash ? serde::MethodAccess::Admin : serde::MethodAccess::Write;
      }
      // 服务实现会先按 JSON 注册表分流，未专门处理的方法在此兜底。
      default:
        // Fail closed in both directions: a dynamic method without an explicit rule
        // here requires the admin whitelist, the most restrictive level.
        // 未匹配动态规则时要求最严格的管理权限。
        return serde::MethodAccess::Admin;
    }
  }
// 每次注册同时生成发送与反射入口，以请求类型映射操作名，并检查两端的字节和 JSON 序列化能力。
#define META_SERVICE_METHOD(NAME, CODE, REQ, RSP)                                   \
  SERDE_SERVICE_METHOD(NAME, CODE, REQ, RSP);                                       \
                                                                                    \
 public:                                                                            \
  static constexpr std::string_view getRpcName(const REQ &) { return #NAME; }       \
  static_assert(serde::SerializableToBytes<REQ> && serde::SerializableToJson<REQ>); \
  static_assert(serde::SerializableToBytes<RSP> && serde::SerializableToJson<RSP>)

  // 空间查询从 FileHelper 获取容量汇总。
  META_SERVICE_METHOD(statFs, 1, StatFsReq, StatFsRsp);
  // 单项属性查询支持验证客户端缓存的节点及目录项版本。
  META_SERVICE_METHOD(stat, 2, StatReq, StatRsp);
  // 单名创建按父目录分批，响应可要求客户端继续截断。
  META_SERVICE_METHOD(create, 3, CreateReq, CreateRsp);
  // 按路径补建目录，只有末级可指定为对象目录。
  META_SERVICE_METHOD(mkdirs, 4, MkdirsReq, MkdirsRsp);
  // 将链接目标文本写入新建的符号链接节点。
  META_SERVICE_METHOD(symlink, 5, SymlinkReq, SymlinkRsp);
  // 为已有节点新增目录项并更新链接计数。
  META_SERVICE_METHOD(hardLink, 6, HardLinkReq, HardLinkRsp);
  // 删除根据递归标记和用户身份选择入口权限。
  META_SERVICE_METHOD(remove, 7, RemoveReq, RemoveRsp);
  // 打开根据访问方式决定是否允许读级别对端调用。
  META_SERVICE_METHOD(open, 8, OpenReq, OpenRsp);
  // 按文件归属合并长度与时间更新，固定要求写准入。
  META_SERVICE_METHOD(sync, 9, SyncReq, SyncRsp);
  // 关闭与同步可同批执行，是否回写长度或修改时间决定入口权限。
  META_SERVICE_METHOD(close, 10, CloseReq, CloseRsp);
  // 改名在入口区分普通移动和根用户移入回收站。
  META_SERVICE_METHOD(rename, 11, RenameReq, RenameRsp);
  // 按游标列目录，可将属性和名称成对返回。
  META_SERVICE_METHOD(list, 12, ListReq, ListRsp);
  // Compatibility endpoint: always returns kNotImplemented. Do not reuse method 13.
  // 保留方法号 13 供旧端获得未实现错误，当前截断通过存储操作和同步完成。
  META_SERVICE_METHOD(truncate, 13, TruncateReq, TruncateRsp);
  // 跟随链接解析路径，必要时沿父目录回溯。
  META_SERVICE_METHOD(getRealPath, 14, GetRealPathReq, GetRealPathRsp);
  // 属性更新按有无路径选择独立事务或节点批处理。
  META_SERVICE_METHOD(setAttr, 15, SetAttrReq, SetAttrRsp);
  // 即使挂载只读也可登记遗留会话清理请求。
  META_SERVICE_METHOD(pruneSession, 16, PruneSessionReq, PruneSessionRsp);
  // 管理端可使接收节点的用户缓存失效。
  META_SERVICE_METHOD(dropUserCache, 17, DropUserCacheReq, DropUserCacheRsp);
  // 核验公共头中的身份并返回认证结果。
  META_SERVICE_METHOD(authenticate, 18, AuthReq, AuthRsp);
  // FUSE 通过写级别方法修改目录持锁记录。
  META_SERVICE_METHOD(lockDirectory, 19, LockDirectoryReq, LockDirectoryRsp);
  // 按节点号批查，支持逐项确认客户端缓存版本。
  META_SERVICE_METHOD(batchStat, 20, BatchStatReq, BatchStatRsp);
  // 按路径批查，为每条路径保留独立失败状态。
  META_SERVICE_METHOD(batchStatByPath, 21, BatchStatByPathReq, BatchStatByPathRsp);
  // 迁移复制前登记目标布局，拒绝仍有写会话的文件。
  META_SERVICE_METHOD(startMigration, 22, StartMigrationReq, StartMigrationRsp);
  // 复制成功后切换主布局，保留旧布局待核对。
  META_SERVICE_METHOD(completeMigration, 23, CompleteMigrationReq, CompleteMigrationRsp);
  // 核对完成后移除已过期的第二布局记录。
  META_SERVICE_METHOD(removeSecondLayout, 24, RemoveSecondLayoutReq, RemoveSecondLayoutRsp);
  // 读取产生的访问时间上报允许来自只读挂载。
  META_SERVICE_METHOD(batchUpdateAtime, 25, BatchUpdateAtimeReq, BatchUpdateAtimeRsp);

  // 由服务端 JSON 操作注册表决定具体权限和处理函数。
  META_SERVICE_METHOD(jsonRequest, kJsonRequestMethodId, JsonReq, JsonRsp);
  // 向缓存目录报告仍在读取的节点，延长普通回收保护。
  META_SERVICE_METHOD(reportReadSessions, 27, ReportReadSessionsReq, ReportReadSessionsRsp);
  // 将目录的读保护状态转换为旧调用方识别的秒数。
  META_SERVICE_METHOD(queryReadSessions, 28, QueryReadSessionsReq, QueryReadSessionsRsp);
  // 在客户端能解码特殊节点时创建 FIFO 或套接字。
  META_SERVICE_METHOD(mknod, 30, MknodReq, MknodRsp);

  META_SERVICE_METHOD(testRpc, 50, TestRpcReq, TestRpcRsp);

// 注册结束即撤销辅助宏，避免影响后续包含本头文件的代码。
#undef META_SERVICE_METHOD
};

}  // namespace hf3fs::meta

// Read-session messages carry large inode batches; log their sizes instead of every ID.
FMT_BEGIN_NAMESPACE

// 读会话上报可能包含大量节点，日志仅输出批次摘要。
template <>
struct formatter<hf3fs::meta::ReportReadSessionsReq> : formatter<std::string_view> {
  // 将摘要写入调用者提供的格式化上下文。
  template <typename FormatContext>
  auto format(const hf3fs::meta::ReportReadSessionsReq &req, FormatContext &ctx) const {
    // 记录来源、批量大小和采样时间，便于定位过期报告。
    return fmt::format_to(ctx.out(),
                          "{{client {}, inodes {}, observedAt {}}}",
                          // 用客户端实例区分不同上报来源。
                          req.client,
                          // 只统计本批节点数量，避免逐个展开节点号。
                          req.inodes.size(),
                          // 保留原采样时刻以便与服务端接收时刻比较。
                          req.observedAt);
  }
};

// 读保护查询日志区分请求声明的转发来源和查询规模。
template <>
struct formatter<hf3fs::meta::QueryReadSessionsReq> : formatter<std::string_view> {
  // 按查询请求类型选择摘要格式。
  template <typename FormatContext>
  auto format(const hf3fs::meta::QueryReadSessionsReq &req, FormatContext &ctx) const {
    // 将转发标识和节点总数写入输出缓冲区。
    return fmt::format_to(ctx.out(), "{{forward {}, inodes {}}}", req.forward, req.inodes.size());
  }
};

// 读保护响应摘要保留结果数量和统一保护时长。
template <>
struct formatter<hf3fs::meta::QueryReadSessionsRsp> : formatter<std::string_view> {
  // 格式化时无需逐项显示每个节点的保护状态。
  template <typename FormatContext>
  auto format(const hf3fs::meta::QueryReadSessionsRsp &rsp, FormatContext &ctx) const {
    // 输出结果数便于与请求规模核对，保护期以秒表示。
    return fmt::format_to(ctx.out(), "{{results {}, ttlSeconds {}}}", rsp.remainingSeconds.size(), rsp.ttlSeconds);
  }
};

FMT_END_NAMESPACE
