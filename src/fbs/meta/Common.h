#pragma once

#include <array>
#include <boost/detail/bitmask.hpp>
#include <cstdint>
#include <fcntl.h>
#include <folly/logging/xlog.h>
#include <optional>
#include <scn/scn.h>
#include <scn/tuple_return.h>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

#include "common/app/ClientId.h"
#include "common/serde/Serde.h"
#include "common/serde/SerdeComparisons.h"
#include "common/utils/Path.h"
#include "common/utils/Result.h"
#include "common/utils/StringUtils.h"
#include "common/utils/StrongType.h"
#include "common/utils/UtcTime.h"
#include "common/utils/UtcTimeSerde.h"
#include "fbs/core/user/User.h"
#include "fmt/core.h"
#include "scn/scan/scan.h"

// 请求校验通过时返回无载荷的成功结果。
#define VALID Void()
// 将校验原因随参数错误交还请求入口。
#define INVALID(str) makeError(StatusCode::kInvalidArg, str)

// 保留旧链分配属性的位号以兼容存量 ACL。
#define FS_CHAIN_ALLOCATION_FL \
  FS_INDEX_FL /* legacy attr 'I'; preserved for stored ACL compatibility, no allocation effect */
// 旧块引擎标记仍可保存，新编号分配不再据此选择引擎。
#define FS_NEW_CHUNK_ENGINE \
  FS_SECRM_FL /* legacy attr 's'; preserved for stored ACL compatibility, no inode allocation effect */
// 修改属性时用此掩码拒绝未支持的位。
#define FS_FL_SUPPORTED (FS_IMMUTABLE_FL | FS_CHAIN_ALLOCATION_FL | FS_NEW_CHUNK_ENGINE | FS_HUGE_FILE_FL)
// 创建子目录时只从父 ACL 复制两个历史标记。
#define FS_FL_INHERITABLE (FS_CHAIN_ALLOCATION_FL | FS_NEW_CHUNK_ENGINE)

namespace hf3fs::meta {

// ACL 的所属组与请求用户的组列表共用同一种编号。
using flat::Gid;
// 创建请求携带的权限位可直接写入 inode 的 ACL。
using flat::Permission;
// 统一表示文件属主和发起请求的用户编号。
using flat::Uid;
// 用户属性包含组关系和能力，供服务端认证时确定请求身份。
using flat::UserAttr;
// 元数据请求通过公共用户信息携带身份、组列表和令牌。
using flat::UserInfo;

// see: ioctl_iflags
// 用独立的 32 位类型区分 inode 属性和打开标志。
STRONG_TYPEDEF(uint32_t, IFlags);

// 同一客户端可让同一 inode 的多个写句柄共用这对标识，最后一个引用释放时才取走会话号。
struct SessionInfo {
  // 记录会话所属客户端，零值表示尚未填写。
  SERDE_STRUCT_FIELD(client, ClientId::zero());
  // 区分同一客户端的会话，清理时按该 UUID 定位。
  SERDE_STRUCT_FIELD(session, Uuid::zero());

 public:
  // 无会话打开须省略 OpenReq.session，填入默认对象会被 OpenReq::valid 拒绝。
  SessionInfo() = default;
  // 将发起方和本次会话编号一起复制到请求中。
  SessionInfo(ClientId client, Uuid session)
      : client(client),
        session(session) {}
  // 两个编号都非零才通过结构校验，此处不查询会话记录。
  constexpr bool valid() const { return client != ClientId::zero() && session != Uuid::zero(); }
  // 条件表达式也要求两项标识齐全。
  constexpr operator bool() const { return valid(); }
};

// 按权限低三位编码访问需求，供 ACL 检查。
enum AccessType {
  // 路径查找用执行位判断能否穿过目录。
  EXEC = 1,
  // 写打开需要写权限。
  WRITE = 2,
  // 只读和读写模式都需要读权限。
  READ = 4,
};

// 允许合并多种访问需求。
BOOST_BITMASK(AccessType)

// 派生类型 C 保留业务含义，T 决定标志位宽。
template <typename C, typename T>
class BitFlags {
 public:
  // 组合和解码都返回具体标志类型。
  using Self = C;
  // 默认清零，传入时保留所有原始位。
  constexpr BitFlags(T val = 0)
      : val_(val) {}
  // 允许二进制序列化直接复制位表示。
  using is_serde_copyable = void;

  // 提取掩码覆盖的字段，例如打开模式。
  T mask(T m) const { return val_ & m; }
  // 要求指定的每一位都已设置，零掩码总能匹配。
  bool contains(T bits) const { return mask(bits) == bits; }
  // 合入新标志并保留其他位。
  void set(T bits) { val_ |= bits; }
  // 仅撤销指定标志。
  void clear(T bits) { val_ &= (~bits); }

  // 按值取出整数，后续修改不影响原对象。
  T toUnderType() const { return val_; }
  // 只读转换借用对象内部的整数。
  operator const T &() const { return val_; }
  // 可写引用允许调用方就地修改标志。
  operator T &() { return val_; }
  // 返回合并后的新对象，原标志不变。
  Self operator|(const T other) const { return Self(val_ | other); }

  // 可读协议用十六进制表示组合标志。
  std::string serdeToReadable() const { return fmt::format("{:x}", val_); }

  // 从文本恢复具体标志类型。
  static Result<Self> serdeFromReadable(std::string_view str) {
    // 按底层位宽扫描十六进制数。
    auto [r, v] = scn::scan_tuple<T>(str, "{:x}");
    // 文本格式错误按数据损坏返回，保留扫描器给出的类别和原因。
    if (!r)
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("SCN({}): {}", magic_enum::enum_name(r.error().code()), r.error().msg()));
    // 扫描成功只恢复位值，尚未执行请求的标志检查。
    return Self(v);
  }

 private:
  // 所有掩码操作共享这一份整数。
  T val_;
};

// 为打开请求把系统标志转换为 ACL 所需权限。
class OpenFlags : public BitFlags<OpenFlags, int32_t> {
 public:
  // 打开标志沿用有符号 32 位表示。
  using Base = BitFlags<OpenFlags, int32_t>;
  // 继承从原始整数构造的入口。
  using Base::Base;

  // O_TRUNC 不改变访问模式，OpenReq::valid 会另行拒绝只读模式与截断或追加的组合。
  AccessType accessType() const {
    // 只比较访问模式，屏蔽附加选项。
    switch (mask(O_ACCMODE)) {
      // 只读模式编码为零，需按掩码结果识别。
      case O_RDONLY:
        return AccessType::READ;
      // 只写打开无需读取权限。
      case O_WRONLY:
        return AccessType::WRITE;
      // 读写模式和未单列的组合都要求两种权限。
      case O_RDWR:
      default:
        return AccessType::READ | AccessType::WRITE;
    }
  }
  // 权限接口可直接接收打开标志。
  operator AccessType() const { return accessType(); }

  // 此层只排除目录打开时的冲突选项。
  Result<Void> valid() const {
    // 仅显式指定目录时检查以下限制。
    if (contains(O_DIRECTORY)) {
      // 目录打开不接受写入模式。
      if (accessType() != AccessType::READ) return makeError(StatusCode::kInvalidArg, "O_DIRECTORY & WRITE");
      // 即便只读也不允许截断目录。
      if (contains(O_TRUNC)) return makeError(StatusCode::kInvalidArg, "O_DIRECTORY & O_TRUNC");
    }
    // 标志合规后仍需解析目标并检查权限。
    return Void{};
  }
};

// 保存相对路径操作对末级链接的处理选项。
class AtFlags : public BitFlags<AtFlags, int32_t> {
 public:
  // 默认不请求跟随，原始整数需显式传入。
  explicit AtFlags(int32_t val = 0)
      : BitFlags<AtFlags, int32_t>(val) {}

  // 当前不因未知位或冲突位拒绝请求。
  Result<Void> valid() const { return Void{}; }
  // 两位同时设置时禁止跟随优先，单名 stat 也据此决定能否用目录项版本做条件查询。
  bool followLastSymlink() const { return contains(AT_SYMLINK_FOLLOW) && !contains(AT_SYMLINK_NOFOLLOW); }
};

// 同一类型承载持久化编号、客户端虚拟编号和条件查询哨兵。
class InodeId {
 public:
  // Use little endian form as key in FoundationDB, it helps to avoid hot spot
  // FDB 键中编号固定占八字节。
  using Key = std::array<uint8_t, 8>;
  // 允许直接复制编号，数据库键的字节序另行处理。
  using is_serde_copyable = void;

  // 普通目录树和垃圾回收树各有一个根。
  static constexpr size_t trees() { return 2; }
  // 零号是普通根，也是默认路径起点。
  static constexpr InodeId root() { return InodeId(0); }
  // 一号单独作为垃圾回收树的根。
  static constexpr InodeId gcRoot() { return InodeId(1); }
  // In a conditional stat reply: the client's copy is current and no inode is
  // sent. No real inode has this id (see normalMax()).
  // 单项 stat 返回全一值时，客户端须持有原副本且 inode 和目录项版本都与请求相符，否则报数据损坏。
  static constexpr InodeId unchanged() { return InodeId(~0ull); }

  // InodeId: 0 ~ 0x01ffffffffffffff
  // Bit 56 is reserved (formerly selected the chunk engine). Preserve existing IDs
  // with this bit set; new allocations must stay below it.
  // 第 56 位兼容存量编号，新分配须低于此界。
  static constexpr uint64_t kNewChunkEngineMask = (1ull << 56);
  // 固定历史标记的位置。
  static_assert(kNewChunkEngineMask == 0x0100000000000000ull);
  // 真实编号上界包含带旧标记的 inode。
  static constexpr InodeId normalMax() { return InodeId((kNewChunkEngineMask << 1) - 1); }

  // ---- client-virtual inode id space ----
  //
  // A virtual id is (tag << 60) | payload. Virtual inodes are minted by the
  // fuse client for the /3fs-virt tree, never sent to the meta/storage
  // services and never persisted, so this layout is client-internal. Normal
  // ids stay below 2^57 (normalMax), so their tag is always kNone: virtual
  // and normal ids are disjoint by construction. That disjointness is the
  // one hard constraint - normal ids round-trip through st_ino as raw u64
  // (statx -> usrbio shared memory -> fuse client).
  //
  // THE TAG IS THE SERVING NODE: the fuse client routes an id to its
  // VirtNode by tag alone (see virtNodeOf in fuse/virt/VirtTree.cc). Within a
  // tag, payload 0 is the node's own directory inode and payloads above 0
  // are entries whose meaning is the node's private business, defined right
  // below so the whole space reads in one place.
  //
  // To add a virtual node: assign the next free tag, define its ids here,
  // and add its case in virtNodeOf.
  // FUSE 的 virtNodeOf 按高四位选择处理节点。
  enum class VirtTag : uint64_t {
    // 普通编号没有虚拟标签。
    kNone = 0,  // normal ids
    // 0x1..0x4 free for future virtual nodes
    // 控制文件把真实目录编号带入 USRBIO 请求。
    kBlobUsrbio = 0x5,     // per-blob-dir USRBIO control file; payload = real id
    // 标识元数据 JSON 命令入口。
    kMetaJson = 0x6,       // /3fs-virt/meta-json command file
    // 删除入口与命令文件共用标签。
    kBlobDelete = 0x7,     // per-blob-dir delete portal and its command files
    // 原子写入入口按真实目录区分。
    kBlobAtomicPut = 0x8,  // one directory per real blob dir; payload = real id
    // 指向挂载内登记的 blob 文件。
    kBlob = 0x9,
    // 版本链接由客户端本地回答。
    kVersion = 0xA,
    // 写配置目录将条目查找导向读配置编号。
    kSetConf = 0xB,
    // 读配置目录与具体配置项由同一节点处理。
    kGetConf = 0xC,
    // 标签内部再分配描述符和控制项。
    kIov = 0xD,
    // 同时承载删除入口与结果链接。
    kRmRf = 0xE,
    // 标记虚拟树本身的根。
    kRoot = 0xF,
  };
  // 低 60 位交给各节点解释。
  static constexpr int kVirtTagShift = 60;
  // 取载荷时屏蔽标签，构造时也用它检查溢出。
  static constexpr uint64_t kVirtPayloadMask = (1ull << kVirtTagShift) - 1;
  // fail bad virtual-id construction: a compile error when reached in
  // constant evaluation, a FATAL log at runtime
  // 检查内部编号约束，消息指出越界的参数。
  static constexpr void virtCheck(bool ok, const char *msg) {
    // 仅在约束不成立时进入失败路径。
    if (!ok) {
      // 常量求值期间不能执行运行时日志。
      if (std::is_constant_evaluated()) {
        // 阻止非法编号成为常量表达式。
        throw std::logic_error(msg);
      }
      // 运行时按致命错误处理，避免把请求分派给其他节点。
      XLOGF(FATAL, "{}", msg);
    }
  }
  // 把节点标签和节点内编号编码到同一个整数中。
  static constexpr InodeId makeVirt(VirtTag tag, uint64_t payload = 0) {
    // 先确认载荷不会覆盖高位标签。
    virtCheck((payload & kVirtPayloadMask) == payload, "virt payload overflows into the tag");
    // 合并互不重叠的标签与载荷。
    return InodeId((uint64_t(tag) << kVirtTagShift) | payload);
  }
  // 取出请求分派依据。
  constexpr VirtTag virtTag() const { return VirtTag(val_ >> kVirtTagShift); }
  // 还原节点内部序号或真实目录编号。
  constexpr uint64_t virtPayload() const { return val_ & kVirtPayloadMask; }
  // 只判高位是否非零，条件响应的全一哨兵需单独识别。
  constexpr bool isVirt() const { return virtTag() != VirtTag::kNone; }

  // /3fs-virt: 0xf000000000000000
  // 虚拟根使用根标签和零载荷。
  static constexpr InodeId virt() { return makeVirt(VirtTag::kRoot); }

  // /3fs-virt/rm-rf: 0xe000000000000000; payload 1 + id is the one-shot
  // reply symlink for an rm-rf/mv that removed an entry under parent dir
  // `id` (payloads up to normalMax + 1 fit with room to spare)
  // 删除入口本身占用零载荷。
  static constexpr InodeId rmRf() { return makeVirt(VirtTag::kRmRf); }
  // RmRfNode 传入被删条目的父目录编号，加一后载荷零仍专指入口。
  static constexpr InodeId rmRfTemporary(InodeId toRemove) { return makeVirt(VirtTag::kRmRf, toRemove.u64() + 1); }
  // 同时排除入口目录和其他节点。
  constexpr bool isRmRfTemporary() const { return virtTag() == VirtTag::kRmRf && virtPayload() != 0; }

  // /3fs-virt/iovs: 0xd000000000000000. the payload space is carved up
  // range-by-range - the dir at 0, the submit-ios semaphores right after,
  // iov descriptors 1:1 from kIovEntryBase, and fixed entries from the reserved
  // 1 << 59 payload. Every entry point checks its range, so ids from
  // different ranges cannot collide
  // IOV 目录占零号，子项从正数开始。
  static constexpr InodeId iovDir() { return makeVirt(VirtTag::kIov); }
  // 轮询文件占高段首位，避开顺序分配的描述符。
  static constexpr InodeId iorPoll() { return makeVirt(VirtTag::kIov, 1ull << 59); }
  // the symlink listing the registration features the daemon accepts
  // 注册特性链接紧跟轮询文件。
  static constexpr InodeId iovFeatures() { return makeVirt(VirtTag::kIov, (1ull << 59) + 1); }
  // the submit semaphore's names: one per former ring priority, all aliases of the same semaphore
  // 三个旧优先级名称共享一个提交信号量。
  static constexpr int kIovSemCount = 3;
  // 把从零开始的别名下标映射到固定区间。
  static constexpr InodeId iovSem(int alias) {
    // 拒绝负数和超出别名表的下标。
    virtCheck(0 <= alias && alias < kIovSemCount, "iov sem alias out of range");
    // 跳过目录的零载荷。
    return makeVirt(VirtTag::kIov, 1 + alias);
  }
  // 描述符紧接最后一个别名。
  static constexpr uint64_t kIovEntryBase = 1 + kIovSemCount;
  // 为每个非负描述符分配对应条目。
  static constexpr InodeId iov(int iovd) {
    // 先拒绝负数，避免与无符号基址相加后回绕。
    virtCheck(iovd >= 0, "negative iov descriptor");
    // 用固定偏移保留描述符间的编号关系。
    return makeVirt(VirtTag::kIov, kIovEntryBase + iovd);
  }

  // /3fs-virt/get-conf: 0xc000000000000000; payload 1 + k is config entry k
  // 读取目录自身不携带配置项下标。
  static constexpr InodeId getConf() { return makeVirt(VirtTag::kGetConf); }
  // 读写入口共用配置项编号。
  static constexpr InodeId confEntry(uint64_t kidx) {
    // 为加一留出空间，防止进位到标签。
    virtCheck(kidx < kVirtPayloadMask, "conf entry index out of range");
    // 配置项从一开始，零留给目录。
    return makeVirt(VirtTag::kGetConf, 1 + kidx);
  }
  // /3fs-virt/set-conf: 0xb000000000000000; no entry ids of its own, its
  // lookups resolve to the canonical get-conf entries
  // 写配置入口单独分派，条目仍使用读配置标签。
  static constexpr InodeId setConf() { return makeVirt(VirtTag::kSetConf); }

  // /3fs-virt/version: 0xa000000000000000; a symlink whose target is the
  // fuse client's build version string
  // 客户端版本通过专用符号链接提供。
  static constexpr InodeId fuseVersion() { return makeVirt(VirtTag::kVersion); }

  // blob directory entries: 0x9000000000000001 and
  // up. The payload is a per-mount monotonic sequence minted by the fuse client's
  // BlobDirTable and never reused. Immutability is per generation state, not per id: a
  // vino points at one immutable generation at a time, and a local in-place replace may
  // swap that state under the same vino - safe because blob opens are always direct_io
  // (the kernel caches no data pages for them), while remote generation changes converge
  // by minting a fresh vino at lookup/list time. Payload 0 is reserved: kBlob has no
  // directory of its own - a blob dir itself is a real meta inode.
  // 将挂载内分配的序号封装为 blob 文件编号。
  static constexpr InodeId blobEntry(uint64_t seq) {
    // 排除保留的零值和超出低 60 位的序号。
    virtCheck(seq != 0 && seq <= kVirtPayloadMask, "blob entry seq out of range");
    // 保留序号以查找当前绑定的文件状态。
    return makeVirt(VirtTag::kBlob, seq);
  }
  // 标签匹配且序号非零才是文件条目。
  constexpr bool isBlobEntry() const { return virtTag() == VirtTag::kBlob && virtPayload() != 0; }

  // Delete portal directories use the real directory id. Command files use
  // bit 59 plus a per-mount sequence, disjoint from real ids (below 2^57).
  // 用载荷第 59 位区分删除命令和目录。
  static constexpr uint64_t kBlobDeleteEntryBit = 1ull << 59;
  // 为真实目录构造删除入口。
  static constexpr InodeId blobDeleteDir(InodeId dir) {
    // 限定真实编号范围，确保命令标志为空。
    virtCheck(dir.u64() <= normalMax().u64(), "blob delete needs a real directory id");
    // 保留目录编号以便还原操作目标。
    return makeVirt(VirtTag::kBlobDelete, dir.u64());
  }
  // 用独立序号标识一次删除命令。
  static constexpr InodeId blobDeleteEntry(uint64_t seq) {
    // 序号必须非零且不能占用命令标志位。
    virtCheck(seq != 0 && seq < kBlobDeleteEntryBit, "blob delete entry seq out of range");
    // 置位后仍保留下方全部序号位。
    return makeVirt(VirtTag::kBlobDelete, kBlobDeleteEntryBit | seq);
  }

  // Per-blob-dir USRBIO control files use the real
  // directory id as payload; the id rides st_ino into USRBIO submissions.
  // 构造与真实目录一一对应的控制文件。
  static constexpr InodeId blobUsrbio(InodeId dir) {
    // 禁止嵌入其他虚拟编号。
    virtCheck(dir.u64() <= normalMax().u64(), "blob usrbio needs a real directory id");
    // 提交端可从载荷还原真实目录。
    return makeVirt(VirtTag::kBlobUsrbio, dir.u64());
  }

  // JSON 命令文件无需再按载荷区分实例。
  static constexpr InodeId metaJson() { return makeVirt(VirtTag::kMetaJson); }

  // 原样保存所有位，默认值对应普通根。
  explicit constexpr InodeId(uint64_t val = 0)
      : val_(val) {}

  // InodeId &operator=(uint64_t val) {
  //   val_ = val;
  //   return *this;
  // }

  // 生成数据库键使用的固定宽度编号段。
  Key packKey() const {
    // 将低位字节排在前面，分散相邻编号的键前缀。
    auto le = folly::Endian::little(val_);
    // 按位转成数组，不添加长度或文本前缀。
    return folly::bit_cast<Key>(le);
  }
  // 从键的八字节编号段恢复 inode 编号。
  static InodeId unpackKey(const Key &key) {
    // 保留原始位模式，无需按整数对齐键缓冲区。
    auto le = folly::bit_cast<uint64_t>(key);
    // 从小端转换回主机整数再封装。
    return InodeId(folly::Endian::little(le));
  }

  // "0x" + 16 lowercase hex digits
  // 输出带前缀的固定宽度编号。
  std::string toHexString() const {
    // 显式标明十六进制。
    std::string out = "0x";
    // 追加完整的小写数字串。
    appendHexString(out, val_, HexCase::kLower);
    return out;
  }
  // 可读协议与日志使用一致的编号格式。
  std::string serdeToReadable() const { return toHexString(); }
  // 从整数字符串恢复编号。
  static Result<InodeId> serdeFromReadable(const std::string &str) {
    // 为扫描结果预留无符号整数。
    uint64_t val = -1;
    // 允许扫描器识别进制前缀。
    if (!scn::scan(str, "{:i}", val)) {
      // 失败时返回原始文本，避免误用初始值。
      return MAKE_ERROR_F(StatusCode::kInvalidArg, "failed to parse {}", str);
    }
    // 此处不检查编号对应的对象是否存在。
    return InodeId(val);
  }
  // 动态对象使用字符串保留完整精度。
  operator folly::dynamic() const { return toHexString(); }
  // 路由和键编码从这里取原始整数。
  constexpr uint64_t u64() const { return val_; }
  // constexpr operator uint64_t() const { return u64(); }
  // 按数值排序，与小端键字典序不同。
  constexpr auto operator<=>(const InodeId &o) const { return this->val_ <=> o.val_; }
  // 相等比较包含虚拟标签和历史保留位。
  constexpr auto operator==(const InodeId &o) const { return this->val_ == o.val_; }

  // 普通根和垃圾回收根都属于树根。
  bool isTreeRoot() const { return *this == root() || *this == gcRoot(); }

 private:
  // 单个无符号整数保存完整编号。
  uint64_t val_;
};

// virtual and normal ids are disjoint by construction; all that needs
// checking is that both payload users actually fit in the payload bits:
// normal ids under tag kNone, and the largest rmRfTemporary payload
// 固定存量编号上界并验证其不占用虚拟标签。
static_assert(InodeId::normalMax().u64() == 0x01ffffffffffffffull);
static_assert(!InodeId::normalMax().isVirt());
// 最大真实编号加一仍可作为删除回复载荷。
static_assert(InodeId::normalMax().u64() + 1 <= InodeId::kVirtPayloadMask);

// spot-check the layout
// 编译期固定虚拟入口及控制项的对外编号。
static_assert(InodeId::virt().u64() == 0xf000000000000000ull);
static_assert(InodeId::rmRf().u64() == 0xe000000000000000ull);
static_assert(InodeId::iovDir().u64() == 0xd000000000000000ull);
static_assert(InodeId::iovSem(0).u64() == 0xd000000000000001ull);
// the last sem and the first iov entry are adjacent: the ranges neither overlap nor leave a gap
// 验证别名段与描述符段首尾相接。
static_assert(InodeId::iovSem(InodeId::kIovSemCount - 1).u64() + 1 == InodeId::iov(0).u64());
static_assert(InodeId::iov(0).u64() == 0xd000000000000004ull);
static_assert(InodeId::iovFeatures().u64() == InodeId::iorPoll().u64() + 1);
static_assert(InodeId::getConf().u64() == 0xc000000000000000ull);
static_assert(InodeId::setConf().u64() == 0xb000000000000000ull);
static_assert(InodeId::fuseVersion().u64() == 0xa000000000000000ull);
// 覆盖零号根、最大编号及非回复节点的判别边界。
static_assert(InodeId::rmRfTemporary(InodeId(0)).u64() == 0xe000000000000001ull);
static_assert(InodeId::rmRfTemporary(InodeId(0)).isRmRfTemporary());
static_assert(InodeId::rmRfTemporary(InodeId::normalMax()).isRmRfTemporary());
static_assert(!InodeId::rmRf().isRmRfTemporary());
static_assert(!InodeId::setConf().isRmRfTemporary());
// 检查首个 blob 条目及其他标签的排除条件。
static_assert(InodeId::blobEntry(1).u64() == 0x9000000000000001ull);
static_assert(InodeId::blobEntry(1).isVirt() && InodeId::blobEntry(1).isBlobEntry());
static_assert(!InodeId::setConf().isBlobEntry() && !InodeId::normalMax().isBlobEntry());

// 请求可直接指向 inode，也可从指定目录解析路径。
struct PathAt {
  // 无路径时是目标编号，相对路径以它为起点，绝对路径的首个斜杠会把起点重置为根。
  SERDE_STRUCT_FIELD(parent, InodeId(0));
  // PathResolveOp::inode 直接按编号读取无路径请求，显式空路径还需 AT_EMPTY_PATH 才走该分支。
  SERDE_STRUCT_FIELD(path, std::optional<Path>());

 public:
  // 直接按编号寻址，无需再解析文件名。
  PathAt(InodeId parent = InodeId::root())
      : PathAt(parent, std::nullopt) {}
  // 只给路径时从普通根开始并接管路径对象。
  PathAt(Path path)
      : PathAt(InodeId::root(), std::move(path)) {}
  // 将字符串转换为统一的路径类型。
  PathAt(std::string path)
      : PathAt(Path(path)) {}
  // 构造时把字符指针所指内容转成路径对象。
  PathAt(const char *p)
      : PathAt(Path(p)) {}
  // 同时指定起点和可选路径，供单名查找等请求使用。
  PathAt(InodeId parent, std::optional<Path> path)
      : parent(parent),
        path(std::move(path)) {}
  // 创建、链接和改名操作写目录项前检查末级名称。
  Result<Void> validForCreate() const {
    // 仅有编号或空路径无法指定新目录项。
    if (!path.has_value() || path->empty()) return INVALID("path not set");
    // 必须能从路径分离出末级名称。
    if (!path->has_filename()) return INVALID("doesn't have filename");
    // 当前目录引用不能作为新名称。
    if (path->filename_is_dot()) return INVALID("filename is .");
    // 上级目录引用不能被创建操作覆盖。
    if (path->filename_is_dot_dot()) return INVALID("filename is ..");
    // 根分隔符不能作为普通目录项。
    if (path->filename() == "/") return INVALID("filename is /");
    // 这里只确认名称形态，存在性留给元数据操作检查。
    return VALID;
  }
  // 比较起点和可选路径，不解析是否指向同一对象。
  bool operator==(const PathAt &o) const { return serde::equals(*this, o); }
};

}  // namespace hf3fs::meta

// 允许哈希容器直接以强类型编号为键。
template <>
struct std::hash<hf3fs::meta::InodeId> {
  // 对完整 64 位值散列，包含标签位。
  size_t operator()(const hf3fs::meta::InodeId &id) const { return robin_hood::hash_int(id.u64()); }
};

// 二进制协议在强类型编号和无符号整数之间转换。
template <>
struct hf3fs::serde::SerdeMethod<hf3fs::meta::InodeId> {
  // 编码取原始数值，无需构造数据库键。
  static constexpr auto serdeTo(const hf3fs::meta::InodeId &id) { return id.u64(); }
  // 解码直接还原编号，特殊值由响应消费者解释。
  static Result<hf3fs::meta::InodeId> serdeFrom(uint64_t id) { return hf3fs::meta::InodeId(id); }
};

FMT_BEGIN_NAMESPACE

// 统一日志中真实编号和虚拟编号的表示。
template <>
struct formatter<hf3fs::meta::InodeId> : formatter<std::string_view> {
  template <typename FormatContext>
  // 写入调用方提供的格式化上下文。
  auto format(const hf3fs::meta::InodeId &id, FormatContext &ctx) const {
    // 固定输出十六位小写十六进制数并补齐前导零。
    return fmt::format_to(ctx.out(), "0x{:016x}", id.u64());
  }
};

FMT_END_NAMESPACE
