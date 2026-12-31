#pragma once

#include <array>
#include <bit>
#include <boost/detail/bitmask.hpp>
#include <charconv>
#include <compare>
#include <cstdint>
#include <cstring>
#include <fmt/chrono.h>
#include <folly/Expected.h>
#include <folly/experimental/symbolizer/Symbolizer.h>
#include <folly/hash/Checksum.h>
#include <iterator>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/mgmtd/RoutingInfo.h"
#include "common/app/ClientId.h"
#include "common/net/RDMAPull.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/RequestUserInfo.h"
#include "common/serde/Serde.h"
#include "common/utils/Crc32c.h"
#include "common/utils/DiskMediaType.h"
#include "common/utils/Reflection.h"
#include "common/utils/Result.h"
#include "common/utils/StringUtils.h"
#include "common/utils/StrongType.h"
#include "common/utils/UtcTime.h"
#include "common/utils/Uuid.h"
#include "fbs/core/user/User.h"
#include "fbs/mgmtd/MgmtdTypes.h"
#include "fbs/mgmtd/NodeInfo.h"

namespace hf3fs::serde {
// 服务端借用 RPC 上下文检查请求期限及发送方是否仍在等待。
class CallContext;
}

namespace hf3fs::storage {
// 复用管理服务的链编号，作为目标映射和请求路由的查找键。
using ChainId = ::hf3fs::flat::ChainId;
// 链成员关系的版本用于识别过期路由，与块内容版本分开。
using ChainVer = ::hf3fs::flat::ChainVersion;
// 目标编号区分同一复制链上的不同本地副本。
using TargetId = ::hf3fs::flat::TargetId;
// 节点编号用于从路由信息定位承载副本的服务进程。
using NodeId = ::hf3fs::flat::NodeId;

// 块版本供更新、转发和提交阶段核对同一次变更。
STRONG_TYPEDEF(uint32_t, ChunkVer);
// 请求编号与客户端身份一起记录到块元数据中。
STRONG_TYPEDEF(uint64_t, RequestId);
// 更新通道用于串行检查重试，启用去重时零号通道无效。
STRONG_TYPEDEF(uint16_t, ChannelId);
// 同一通道内的递增序号用于拒绝迟到的旧请求。
STRONG_TYPEDEF(uint64_t, ChannelSeqNum);

// 将选项并入请求掩码，保留此前设置的其他位。
#define BITFLAGS_SET(x, bits) ((x) |= static_cast<uint32_t>(bits))
// 只移除指定特性，避免清掉同批其他传输选项。
#define BITFLAGS_CLEAR(x, bits) ((x) &= (~static_cast<uint32_t>(bits)))
// 传入组合掩码时要求其中每一位都已设置。
#define BITFLAGS_CONTAIN(x, bits) (((x) & static_cast<uint32_t>(bits)) == static_cast<uint32_t>(bits))

// 将起点向下取到对齐边界，调用方须给出非零粒度。
#define ALIGN_LOWER(mem, align) ((mem) / (align) * (align))
// 将末端向上补齐到整倍数，加法需在操作数范围内完成。
#define ALIGN_UPPER(mem, align) (((mem) + (align) - 1) / (align) * (align))

/* start of fault injection helpers */

// 调试构建命中注入点时直接选用模拟结果，跳过真实调用。
#ifndef NDEBUG
#define FAULT_INJECTION_POINT(injectError, injectedRes, funcRes) \
  (UNLIKELY(injectError) ? (XLOGF(WARN, "Injected error: {}", (injectedRes)), (injectedRes)) : (funcRes))
#else
// 发布构建仍求值注入条件，但只采用真实调用的结果。
#define FAULT_INJECTION_POINT(injectError, injectedRes, funcRes) (boost::ignore_unused(injectError), (funcRes))
#endif

/* end of fault injection helpers */

// 单项更新按一个操作码分派，批内可同时出现读锁和写操作。
enum class UpdateType : uint8_t {
  // 默认构造尚未指定操作，进入批量更新校验时会被拒绝。
  INVALID = 0,
  // 写入块内指定字节区间，数据可随包携带或由服务端读取。
  WRITE = 1,
  // 删除按块键定位，仍可附带标签和访问时间条件。
  REMOVE = 2,
  // 将块调整到给定长度，允许缩短原内容。
  TRUNCATE = 4,
  // 只允许扩展，块引擎同时设置截断和扩展标记。
  EXTEND = 8,
  // 协议保留提交操作码，常规 handleUpdate 入口不接受它。
  COMMIT = 16,
  // Hold a shared chunk lock until the entire UpdateIO batch completes. No data is changed.
  // 发起端取得整批块锁后先检查读锁条件，转发时清空这些条件，后继仍对该键加共享锁。
  READ_LOCK = 32,
};

// 副本扫描用此状态区分已提交记录与仍在写入的记录。
enum class ChunkState : uint8_t {
  // 引擎的已提交元数据在转换时标为此值。
  COMMIT = 0,
  // 协议保留脏状态，当前同步页转换只产生已提交或 CLEAN。
  DIRTY = 1,
  // 同步扫描将尚未提交的写入映射到此状态。
  CLEAN = 2,
};

// 发送端和接收端必须使用同一算法才能比较或合并校验结果。
enum class ChecksumType : uint8_t {
  // 不计算校验时用类型区分真实校验值恰好为零的情况。
  NONE = 0,
  // 块引擎使用此算法，协议与引擎之间转换时对数值取反。
  CRC32C = 1,
  // 由 Folly 实现的另一种 CRC，不能同 CRC32C 混合拼接。
  CRC32 = 2,
};

// 整个 RPC 共用的位掩码，具体读写项另有各自的标志。
enum class FeatureFlags : uint32_t {
  // 零掩码不主动开启任何可选行为。
  DEFAULT = 0,
  // 绕过磁盘作业时可构造成功结果，不能据此判断数据已持久化。
  BYPASS_DISKIO = 1,
  // 跳过远端数据传输，校验任务可只取回状态和摘要。
  BYPASS_RDMAXMIT = 2,
  // 标记随 RPC 传送正文的意图，单次写入仍以实际缓冲区为准。
  SEND_DATA_INLINE = 4,
  // 客户端可设置此位，当前批读服务端以同时绕过磁盘和传输来决定是否读未提交记录。
  ALLOW_READ_UNCOMMITTED = 8,
  // for batch read in resync process.
  // 重同步读取可跳过本地目标是否已追平的检查。
  IGNORE_TARGET_STATE = 16,
  // for batch read in verify process.
  // 校验工作线程要求本次读取走强制校验路径。
  FORCE_VERIFY_CHECKSUM = 32,
  // rdma transmission for all IOs in the request
  // 客户端标识整批均使用远程内存传输。
  RDMAXMIT_ONLY = 64,
  // inline transmission for all IOs in the request
  // 标识整批均随包传输，混合批次不能据此定位单项数据。
  INLINEXMIT_ONLY = 128,
  // update chunk engine's primary access timestamp
  // 请求更新表示最近读取的主时间分量。
  UPDATE_ACCESS_TS_PRIMARY = 256,
  // update chunk engine's secondary access timestamp
  // 请求更新表示最近检查的次时间分量。
  UPDATE_ACCESS_TS_SECONDARY = 512,
  // Validate the sender's waiter under chunk locks before any update, including inline writes and removes.
  // Any RDMA Reads finish before validation so the check also protects the completed buffer copy.
  // 在所有块锁内反查原请求是否仍在等待，失败则整批退出。
  CHECK_RDMA_BUFFER = 1024,
  // Ask the chain head to bypass request deduplication for the entire update batch.
  // 链头会把此策略写入更新选项，作用于整批请求。
  SKIP_DEDUPLICATION = 2048,
};

// 逐项声明访问时间更新方式以及是否使用批次拉取票据。
enum class ReadFlags : uint8_t {
  // update chunk engine's primary access timestamp
  // 引擎对已有提交记录更新主时间并将访问次数加一，计数达到上限后保持不变。
  UPDATE_ACCESS_TS_PRIMARY = 1,
  // update chunk engine's secondary access timestamp
  // 只请求更新次时间时不增加访问次数，批级标志也可同时开启主时间更新。
  UPDATE_ACCESS_TS_SECONDARY = 2,
  // return this read through the batch-level RDMA pull ticket.
  // 本项的数据目的地由批次拉取布局指定。
  RDMAPULL = 4,
};

// 允许同一读项同时选择时间记录和传输方式。
BOOST_BITMASK(ReadFlags)

// 异步磁盘读写使用的对齐粒度为四千零九十六字节。
constexpr auto kAIOAlignSize = 4096ul;
// 每个分片校验值覆盖至多六十四 KiB 的块内容。
constexpr auto kFragmentSize = 64_KB;

// Type name of a chunk id in the blob namespace, keyed by its first byte:
// "Data" (0x00), "Meta" (0x01), "GC" (0x02), "EC" (0x03); empty for any other prefix
// (e.g. the KvCache namespace 0x10~0x13). The returned view points at a static literal.
// All first-byte type tags are registered in fbs/storage/ChunkIdPrefix.h.
//
// Blob chunk ids share the layout of file chunk ids and only differ in that first byte
// (see storage::client::blob::ChunkType), so callers that want to unpack the inode of a
// blob chunk must normalize the byte to 0x00 first — this tells them whether they may.
//
// These are the same names ChunkId::describeVerbose() prints and fromVerboseString()
// accepts, so they can be pasted back into semantic chunk id arguments.
// 仅对文件兼容的类型返回静态名称视图，其他前缀返回空视图。
std::string_view blobChunkTypeName(uint8_t prefix);

// 持有可变长二进制块键，文件、对象和缓存可采用不同布局。
class ChunkId {
 public:
  // 默认空键可用于扫描起点，不等于同步扫描的起始哨兵。
  ChunkId() = default;
  // 复制调用者的全部字节，保留内嵌零。
  explicit ChunkId(const std::string &data)
      : data_(data) {}
  // 从借用视图构造时自行持有副本，允许输入随后失效。
  explicit ChunkId(std::string_view data)
      : data_(data) {}
  // 接管已拼好的键，避免再次复制长缓存键。
  explicit ChunkId(std::string &&data)
      : data_(std::move(data)) {}

  // special constructors to create 128-bit chunk id from 64-bit integers
  // 将高低两个整数按大端顺序组成十六字节键。
  ChunkId(uint64_t high, uint64_t low);
  // 在基键末八字节上加块序号，短键仅左补零至八字节。
  ChunkId(const ChunkId &baseChunkId, uint64_t chunkIndex);

  // 身份比较覆盖全部原始字节，不折叠不同命名空间。
  bool operator==(const ChunkId &other) const { return other.data_ == data_; }
  // 常规比较按原键字典序，跨区同步另用引擎扫描顺序。
  auto operator<=>(const ChunkId &other) const { return data_ <=> other.data_; }

  // Ordered IDs use ascending unsigned-byte order for range queries.
  // 空键不进升序区，首字节最高位决定非空键的编码区域。
  bool isOrdered() const { return !data_.empty() && static_cast<uint8_t>(data_.front()) >= 0x80; }

  // 按固定宽度大端整数加一，进位可穿过多个尾字节。
  ChunkId incrementedAsBigEndian() const;

  // 追加最小字节构造当前单键的排他上界，避免跳过其扩展键。
  ChunkId rangeEndForCurrentChunk() const;

  // 返回内部存储的只读引用，借用者不能超过块键的生命周期。
  auto &data() const { return data_; }
  // 可读序列化采用每四字节分组的十六进制。
  std::string describe() const;
  // 格式化时尝试补充文件字段或缓存物理键含义。
  std::string describeVerbose() const;
  // 追加到现有文本末端，保留调用方已写入的前缀。
  void describeTo(std::string &out) const;
  // 字符串入口沿用普通十六进制表示，便于原始键解析。
  std::string toString() const { return describe(); }
  // 忽略短横线后按十六进制数字对解码，落单的末位会被舍弃，非法字符才报格式错误。
  static Result<ChunkId> fromString(std::string_view str);
  // 方括号内的语义字段优先于前面的十六进制，裸字段解析失败则直接返回错误。
  static Result<ChunkId> fromVerboseString(std::string_view str);

 private:
  // 按长度保存原始字节，首字节可能就是零。
  std::string data_;
};
// 编译期确认块键可以嵌入存储协议的序列化字段。
static_assert(serde::Serializable<ChunkId>);

// 绑定算法和值，读路径按返回区间计算，更新结果可描述整块。
struct ChecksumInfo {
  // 默认关闭校验，合并时也可用作尚无首段的标记。
  SERDE_STRUCT_FIELD(type, ChecksumType::NONE);
  // 保存算法使用的累积状态，展示时会取反。
  SERDE_STRUCT_FIELD(value, uint32_t{});

 public:
  // 连续内存迭代器单次最多交出一 MiB，与实际块容量无关。
  static constexpr size_t kChunkSize = 1_MB;

  // 把数据来源抽象为连续片段，校验器按交付顺序消费。
  class DataIterator {
   public:
    // 允许通过基类释放持有自身资源的迭代器实现。
    virtual ~DataIterator() = default;
    // 返回借用指针及本段字节数，空指针表示没有后续片段。
    virtual std::pair<const uint8_t *, size_t> next() = 0;
  };

  // 在调用者提供的连续内存上分片，无需复制正文。
  class MemoryDataIterator : public DataIterator {
   public:
    // 缓冲区必须在遍历期间有效，长度按字节计。
    MemoryDataIterator(const uint8_t *buffer, size_t length)
        : buffer_(buffer),
          length_(length) {}

    // 交出当前片段并把内部游标推进到下一段。
    std::pair<const uint8_t *, size_t> next() override {
      // 剩余为零时返回结束标记，不再访问缓冲区。
      if (length_ == 0) return {nullptr, 0};
      // 先保存片段起点，避免返回推进后的地址。
      const uint8_t *data = buffer_;
      // 尾段只取实际剩余字节，不能读过输入末端。
      size_t size = std::min(length_, ChecksumInfo::kChunkSize);
      // 下轮从本段之后开始，防止重复校验。
      buffer_ += size;
      // 同步扣减尚未交付的字节数。
      length_ -= size;
      // 返回推进前的起点和本次实际消费量。
      return {data, size};
    }

   private:
    // 借用下一段首地址，迭代器不负责释放底层内存。
    const uint8_t *buffer_;
    // 剩余字节数决定何时终止和最后一段的大小。
    size_t length_;
  };

  // 从指定初值续算校验，迭代器须按整段恰好提供约定字节数。
  static ChecksumInfo create(ChecksumType type, DataIterator *iter, size_t length, uint32_t startingChecksum = ~0U) {
    // 保存算法和初值，使各段延续前一段的累积状态。
    ChecksumInfo checksum = {type, startingChecksum};
    // 单独累计已参与计算的字节数以检查输入契约。
    size_t iterBytes = 0;

    // 关闭校验时不触碰迭代器，直接返回规范的空摘要。
    if (type == ChecksumType::NONE) return ChecksumInfo{ChecksumType::NONE, 0U};

    // 每轮先取段再判断总量，达到目标后循环更新式仍会调用一次 next。
    for (auto data = iter->next(); data.first != nullptr && iterBytes < length; data = iter->next()) {
      // 按整个片段计数，超过约定长度也会在末尾报错。
      iterBytes += data.second;
      // 根据算法选择相应的增量接口。
      switch (checksum.type) {
        // 无校验已在循环前返回，此分支不再更新数值。
        case ChecksumType::NONE:
          break;
        // CRC32C 的库接口和协议状态使用相反的位表示。
        case ChecksumType::CRC32C:
          // 输入和输出各取反一次，下一段仍沿用协议状态。
          checksum.value = ~crc32c::extend(~checksum.value, data.first, data.second);
          break;
        // 普通 CRC32 直接使用上一段的累积值。
        case ChecksumType::CRC32:
          // 把本段指针和实际字节数交给 Folly 续算。
          checksum.value = folly::crc32(data.first, data.second, checksum.value);
          break;
      }
    }

    // 提前耗尽或末段越界都说明摘要与目标范围不符。
    if (iterBytes != length) {
      XLOGF(DFATAL,
            "Iterated bytes {} not equal to length {}, checksum {}, stack trace: {}",
            iterBytes,
            length,
            checksum,
            folly::symbolizer::getStackTraceStr());
      // 若诊断后仍继续执行，丢弃不完整摘要并标为未校验。
      return ChecksumInfo{ChecksumType::NONE, 0U};
    }

    // 只有处理量吻合时才把累积状态交给调用方。
    return checksum;
  }

  // 对一段连续字节使用默认初值计算摘要。
  static ChecksumInfo create(ChecksumType type, const uint8_t *buffer, size_t length) {
    // 栈上游标仅在本次同步计算期间借用缓冲区。
    MemoryDataIterator iter(buffer, length);
    // 将同一长度作为迭代上限和最终核对值。
    return create(type, &iter, length);
  }

  // 接受带长度的字符串视图，二进制零不会结束校验。
  static ChecksumInfo create(ChecksumType type, std::string_view view) {
    // 按无符号字节读取视图，无需构造中间字符串。
    MemoryDataIterator iter(reinterpret_cast<const uint8_t *>(view.data()), view.size());
    // 使用视图的字节数核对所有分片之和。
    return create(type, &iter, view.size());
  }

  // 将后段摘要拼到当前摘要之后，长度参数只计算后段字节。
  Result<Void> combine(const ChecksumInfo &o, size_t length) {
    // 已确定算法时先检查兼容性，即使后段为空也会检查。
    if (type != ChecksumType::NONE && type != o.type) {
      // 算法冲突时返回校验不匹配，保留原累积值。
      return makeError(StorageCode::kChecksumMismatch,
                       fmt::format("diffrent type {} != {}", serde::toJsonString(*this), serde::toJsonString(o)));
    }
    // 零长度后段不改变当前状态，也不会接管对方算法。
    if (length == 0) return Void{};
    // 根据当前摘要是否已有算法选择初始化或续接。
    switch (type) {
      // 尚未累计有效内容时由第一段确定算法。
      case ChecksumType::NONE:
        // 直接接管后段的类型和值，不需要重新读取正文。
        *this = o;
        // 首段已成为当前摘要，无需执行跨段合并。
        return Void{};

      // 两段 CRC32C 必须先转为库使用的位表示。
      case ChecksumType::CRC32C:
        // 用后段长度修正前段贡献，合并后转回协议表示。
        value = ~crc32c::combine(~value, ~o.value, length);
        // 合并值已写回当前对象，调用方可继续追加下一个片段。
        return Void{};

      // 普通 CRC32 使用不同的合并接口约定。
      case ChecksumType::CRC32:
        // 仅将前段取反再与后段及其字节数一起交给 Folly。
        value = folly::crc32_combine(~value, o.value, length);
        // 普通 CRC 的更新结果也通过当前对象交给后续拼接。
        return Void{};
    }
  }

  // 算法和值都相同才算同一摘要。
  bool operator==(const ChecksumInfo &) const = default;
};
// 保证校验结果可随读写请求和响应传输。
static_assert(serde::Serializable<ChecksumInfo>);

}  // namespace hf3fs::storage

// 将二进制协议中的原始块键和可读格式中的十六进制分开处理。
template <>
struct ::hf3fs::serde::SerdeMethod<::hf3fs::storage::ChunkId> {
  // 输出视图直接借用键存储，序列化期间必须保留源对象。
  static constexpr std::string_view serdeTo(const storage::ChunkId &chunkId) { return chunkId.data(); }
  // 反序列化时复制输入字节，解除对接收缓冲区的依赖。
  static Result<storage::ChunkId> serdeFrom(std::string_view str) { return storage::ChunkId(str); }
  // 可读输出省略按命名空间推导的说明。
  static std::string serdeToReadable(const storage::ChunkId &chunkId) { return chunkId.describe(); };
  // 读回普通十六进制，非法字符的状态交给上层。
  static Result<storage::ChunkId> serdeFromReadable(std::string_view s) { return storage::ChunkId::fromString(s); }
};

// 让按块去重的哈希容器使用与相等比较相同的原始键。
template <>
struct std::hash<hf3fs::storage::ChunkId> {
  // 对完整字符串求哈希，保留长度及零字节的影响。
  size_t operator()(const hf3fs::storage::ChunkId &chunkId) const { return std::hash<std::string>{}(chunkId.data()); }
};

namespace hf3fs::storage {

// 持有随包传输或由客户端分配的正文，另有专用二进制编解码。
struct UInt8Vector {
  // 向量拥有数据，接收后可脱离 RPC 输入视图使用。
  SERDE_STRUCT_FIELD(data, std::vector<uint8_t>{});

 public:
  // 空向量表示没有随此字段携带正文。
  UInt8Vector() = default;
  // 复制指定长度的缓冲区，源内存仍归调用者所有。
  UInt8Vector(uint8_t *buf, size_t len)
      : data(buf, buf + len) {}
  // 比较实际字节，不能只用可读摘要中的长度判断相等。
  bool operator==(const UInt8Vector &other) const = default;

  // 暴露带长度的借用视图，向量重新分配后需重新获取。
  operator std::string_view() const { return std::string_view((char *)data.data(), data.size()); }

  // 可读摘要只报告长度，避免把整批正文写进日志。
  std::string serdeToReadable() const { return fmt::format("std::vector<uint8_t>({})", data.size()); }
  // 摘要无法恢复内容，读回时构造空向量。
  static Result<UInt8Vector> serdeFromReadable(const std::string &) { return UInt8Vector{}; }
};
static_assert(serde::Serializable<UInt8Vector>);

// 表示实际存入块元数据的正文，与传输层的随包数据分开。
struct InlineData : public std::string {
  // 沿用字符串的定长构造能力以容纳任意二进制内容。
  using std::string::basic_string;
};
static_assert(serde::Serializable<InlineData>);

// 条件更新使用的二进制标签，比较时不经过十六进制显示转换。
struct ETag {
  // 独立持有标签字节，允许内容包含零。
  std::string inner;

  // 空标签可表示未指定匹配条件。
  ETag() = default;
  // 复制已有标签，保留原字符串的完整长度。
  ETag(const std::string &other)
      : inner(other) {}
  // 接管已构造的标签内容供请求继续持有。
  ETag(std::string &&other)
      : inner(std::move(other)) {}
  // 按字符列表构造时零字节也计入标签。
  ETag(std::initializer_list<char> other)
      : inner(other) {}
  // 指针形式按字符串终止符确定长度。
  ETag(const char *other)
      : inner(other) {}
  // 数组形式仍交由字符串构造，未显式传入数组长度。
  template <size_t N>
  ETag(const char other[N])
      : inner(other) {}

  // 条件判断要求标签字节逐一相同。
  bool operator==(const ETag &other) const = default;
  // 排序按原始字节进行，与显示文本无关。
  auto operator<=>(const ETag &other) const { return inner <=> other.inner; };

  // 读锁条件以此判断是否需要比对标签。
  bool empty() const { return inner.empty(); }
  // 返回标签的字节长度，包含内部零字节。
  size_t length() const { return inner.length(); }
  // 提供容器接口所需的元素数量。
  size_t size() const { return inner.size(); }

  // 十六进制解析每成功解出一字节就追加到末尾。
  void push_back(auto value) { inner.push_back(value); }
  // 用半开迭代区间整体替换旧标签。
  ETag &assign(auto begin, auto end) {
    // 复制范围内的字节，使标签不依赖原始迭代器。
    inner.assign(begin, end);
    // 返回当前标签以便继续使用赋值结果。
    return *this;
  }

  // 提供可修改的首字节迭代位置。
  auto begin() { return inner.begin(); }
  // 只读遍历从同一底层字符串起点开始。
  auto begin() const { return inner.begin(); }
  // 可写区间以尾后位置为界。
  auto end() { return inner.end(); }
  // 只读迭代也按实际长度结束，不寻找终止符。
  auto end() const { return inner.end(); }
  // 允许接收方写入已分配的标签存储。
  auto data() { return inner.data(); }
  // 供块引擎按指针和长度借用标签内容。
  auto data() const { return inner.data(); }

  // 反序列化可直接填充底层字符串。
  operator std::string &() { return inner; }
  // 序列化只借用字符串，避免为标签另建副本。
  operator const std::string &() const { return inner; }
};
static_assert(serde::Serializable<ETag>);

/// Compact access-timestamp encoding two second-level UTC timestamps in a single uint64_t.
///
/// Layout:
///   - High 32 bits: `primaryTs`   — seconds since epoch of the last read operation.
///   - Low  32 bits: `secondaryTs` — seconds since epoch of the last check operation.
// 在一个整数中携带两套独立的访问时间上限或实际值。
class AccessTimestamp {
 public:
  // 声明二进制序列化可直接复制紧凑表示。
  using is_serde_copyable = void;

  // 默认两项都是零，表示尚无访问时间。
  constexpr AccessTimestamp() = default;
  // 从引擎的原始打包值恢复，无需时区转换。
  constexpr AccessTimestamp(uint64_t raw)
      : raw_(raw) {}  // NOLINT(google-explicit-constructor)

  // 向块引擎传递完整的双时间字段。
  constexpr uint64_t raw() const { return raw_; }
  // 右移取出主访问时间的纪元秒数。
  constexpr uint32_t primaryTs() const { return static_cast<uint32_t>(raw_ >> 32); }
  // 截取低三十二位得到次访问时间的纪元秒数。
  constexpr uint32_t secondaryTs() const { return static_cast<uint32_t>(raw_); }

  // 两个分量必须同时相等。
  constexpr bool operator==(const AccessTimestamp &o) const = default;
  // 整数排序优先比较主时间，不能代替更新条件的逐分量比较。
  constexpr auto operator<=>(const AccessTimestamp &o) const = default;

  /// Readable representation used for JSON / TOML / parquet serialization.
  ///
  /// The two timestamps are exposed as UtcTime rather than preformatted strings so that
  /// serialization stays allocation- and lock-free: formatting them via localtime would
  /// take glibc's global timezone lock twice per chunk, serializing multi-threaded dumps.
  /// A zero timestamp ("never accessed") maps to the epoch, not to a sentinel string.
  // 将紧凑时间展开成两个可独立序列化的 UTC 字段。
  struct Readable {
    // 保存最近读取时间，零秒对应纪元起点。
    SERDE_STRUCT_FIELD(primaryTs, UtcTime{});
    // 保存最近检查时间，与主时间分别转换。
    SERDE_STRUCT_FIELD(secondaryTs, UtcTime{});
  };

  // 可读输出仅展开秒数，避免在逐块转换时进行本地时区格式化。
  Readable serdeToReadable() const {
    // 分别构造 UTC 时间，保持两个分量的精度一致。
    return Readable{.primaryTs = UtcTime::fromSeconds(primaryTs()), .secondaryTs = UtcTime::fromSeconds(secondaryTs())};
  }

  // 从可读表示恢复打包值，任一分量越界都拒绝整个输入。
  static Result<AccessTimestamp> serdeFromReadable(const Readable &r) {
    // 先验证将占据高半部的主时间。
    auto pResult = toSeconds(r.primaryTs);
    // 主时间无效时记录并返回错误，避免截断。
    RETURN_AND_LOG_ON_ERROR(pResult);
    // 再独立检查低半部能否容纳次时间。
    auto sResult = toSeconds(r.secondaryTs);
    // 次时间失败也不能交付只含主时间的结果。
    RETURN_AND_LOG_ON_ERROR(sResult);
    // 先提升为六十四位再移位，低半部留给次时间。
    return AccessTimestamp{(static_cast<uint64_t>(*pResult) << 32) | *sResult};
  }

 private:
  // 将 UTC 时间限制到无符号三十二位秒数的表示范围。
  static Result<uint32_t> toSeconds(UtcTime time) {
    // 按秒取值，紧凑字段不保存亚秒精度。
    auto secs = time.toSeconds();
    // 拒绝负秒数及超出上界的值，避免无符号回绕。
    if (secs < 0 || secs > std::numeric_limits<uint32_t>::max()) {
      // 返回参数错误并附上越界的秒数。
      return makeError(StatusCode::kInvalidArg, fmt::format("AccessTimestamp out of range: {} seconds", secs));
    }
    // 通过范围检查后才收窄到单个时间分量。
    return static_cast<uint32_t>(secs);
  }

  // 高位记录主时间，低位记录次时间，默认均为零。
  uint64_t raw_ = 0;
};
// 固定紧凑布局，防止额外成员改变二进制占用。
static_assert(sizeof(AccessTimestamp) == sizeof(uint64_t));

// 每个块操作独立携带长度或错误，链式更新还可串起同批结果。
struct IOResult {
  // 初始错误表示尚未完成，成功的零字节操作必须显式赋值。
  SERDE_STRUCT_FIELD(lengthInfo, Result<uint32_t>{makeError(StorageClientCode::kNotInitialized)});
  // 已提交内容的版本，远程复制读取后用它核对源数据。
  SERDE_STRUCT_FIELD(commitVer, ChunkVer{});
  // 本次更新产生的版本，转发成功后还要与提交版本核对。
  SERDE_STRUCT_FIELD(updateVer, ChunkVer{});
  // For writes/updates: checksum of the entire chunk content after the update.
  // For reads: checksum of the returned data range only.
  // 读校验只覆盖返回范围，更新校验描述修改后的整块内容。
  SERDE_STRUCT_FIELD(checksum, ChecksumInfo{});
  // 记录这次提交对应的链版本，供前驱沿返回路径传递。
  SERDE_STRUCT_FIELD(commitChainVer, ChainVer{});
  // for batch read, if the user does not provide rdmabuf, the data is read into this buffer.
  // 无外部接收缓冲区时由结果持有正文，读项可借用其地址。
  SERDE_STRUCT_FIELD(allocatedBuf, UInt8Vector{});
  // for batch update.
  // 后继结果按更新项顺序串联，批量错误查找也沿此链进行。
  SERDE_STRUCT_FIELD(next, CopyablePtr<IOResult>{});
  // for CAS update. This field is also returned by batch read or query operations.
  // 读取或更新后返回的标签可用作下次条件更新的比较值。
  SERDE_STRUCT_FIELD(etag, ETag{});
  // for batch read.
  // 整块逻辑字节数可能大于本次局部读取的返回长度。
  SERDE_STRUCT_FIELD(chunkTotalLen, uint32_t{});
  // for batch read.
  // 读取所得块元数据时间，独立于下面两个访问时间分量。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});
  // for batch read.
  // 返回引擎记录的块访问次数。
  SERDE_STRUCT_FIELD(accessCount, uint32_t{});
  // for batch read.
  // 一次带回最近读取和检查的秒级时间。
  SERDE_STRUCT_FIELD(accessTimestamp, AccessTimestamp{});

 public:
  // 默认结果保留未初始化错误，等待实际作业填充。
  IOResult() = default;
  // for IOResult(makeError())
  // 接收已有错误时将状态移入长度字段，调用方统一检查该字段。
  IOResult(folly::Unexpected<Status> &&status)
      : lengthInfo(std::move(status)) {}
  // 单个整数参数表示错误码，成功长度须通过结果字段表达。
  IOResult(uint32_t statusCode)
      : IOResult(makeError(statusCode)) {}
  // 组装同一块的长度、两个内容版本以及可选的校验和元数据。
  IOResult(Result<uint32_t> lengthInfo,
           ChunkVer commitVer,
           ChunkVer updateVer,
           ChecksumInfo checksum = {},
           ChainVer commitChainVer = {},
           ETag etag = {},
           uint32_t chunkTotalLen = 0)
      // 保留成功字节数或具体失败原因。
      : lengthInfo(lengthInfo),
        // 已提交版本与本次更新版本分别保存，避免混淆阶段。
        commitVer(commitVer),
        // 保留供下游核对的更新版本。
        updateVer(updateVer),
        // 携带与当前操作范围对应的摘要。
        checksum(checksum),
        // 同时记录提交时生效的复制链版本。
        commitChainVer(commitChainVer),
        // 将标签复制到结果使其独立于输入参数。
        etag(etag),
        // 未提供整块长度时该附加字段保持零。
        chunkTotalLen(chunkTotalLen) {}

  // 默认比较覆盖结果中的版本、状态和关联数据。
  bool operator==(const IOResult &other) const = default;

  friend void PrintTo(const IOResult &res, std::ostream *os) { *os << fmt::to_string(res); }
};
static_assert(serde::Serializable<IOResult>);

// 将逻辑链与其路由版本绑定，使服务端能识别陈旧的目标选择。
struct VersionedChainId {
  // 两部分都匹配才可按同一链版本合并查询。
  bool operator==(const VersionedChainId &) const = default;
  // 逻辑链编号用于查找当前节点上的目标。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 请求所依据的成员版本，更新等待锁后需要复查路由。
  SERDE_STRUCT_FIELD(chainVer, ChainVer{});
};
static_assert(serde::Serializable<VersionedChainId>);

// The membership of one chain at one chain version. Storage peers exchange it on forwarded
// updates so a node can follow a chain version change ahead of its next routing snapshot.
// Target placement and node addresses are immutable and resolved from what the node knows.
// 前驱随转发携带该版本的成员信息，使落后节点有机会追上路由。
struct ChainRouting {
  // 比较版本及有序成员，成员顺序变化也可被识别。
  bool operator==(const ChainRouting &) const = default;
  // 指定这份成员表对应的链和版本。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 按链顺序列出目标信息，节点地址仍需从本地路由解析。
  SERDE_STRUCT_FIELD(targets, std::vector<flat::ChainTargetInfo>{});
};
static_assert(serde::Serializable<ChainRouting>);

// 一次块访问先确定复制链，再在目标命名空间内查找块。
struct GlobalKey {
  // 选择路由及版本，重试更换路由时块键可保持不变。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 不含引擎目标前缀，访问引擎时再拼入本地前缀。
  SERDE_STRUCT_FIELD(chunkId, ChunkId{});

  // 块长须非零，链数组须按块号展开，块号超过 UINT32_MAX 时返回默认键。
  static GlobalKey fromFileOffset(const std::vector<VersionedChainId> &chainIds,
                                  const ChunkId &baseChunkId,
                                  const size_t chunkSize,
                                  const size_t fileOffset);
};
static_assert(serde::Serializable<GlobalKey>);

// ReliableUpdate 按客户端、链号和通道号保留最近一次执行记录，链版本不参与索引。
struct UpdateChannel {
  // 目标上的通道锁从核对记录一直持有到结果写回，竞争者不排队，直接收到 kChannelIsLocked。
  SERDE_STRUCT_FIELD(id, ChannelId{});
  // 旧序号跨目标代次也会被拒绝，同序号同代次才核对请求号并尝试复用成功结果。
  SERDE_STRUCT_FIELD(seqnum, ChannelSeqNum{});
};
static_assert(serde::Serializable<UpdateChannel>);

// 跨 RPC 关联客户端身份、请求编号与可重试的更新通道。
struct MessageTag {
  // 客户端身份决定去重缓存分片，并随更新写入块元数据。
  SERDE_STRUCT_FIELD(clientId, ClientId{});
  // 同代次同序号若对应不同请求编号，服务端会报告标识冲突。
  SERDE_STRUCT_FIELD(requestId, RequestId{});
  // 读请求可使用默认值，启用去重的更新需要有效通道。
  SERDE_STRUCT_FIELD(channel, UpdateChannel{});

 public:
  // 预留空标识供反序列化或后续组包填充。
  MessageTag() = default;
  // 未提供更新通道时仅携带客户端和请求身份。
  MessageTag(ClientId clientId, RequestId requestId, UpdateChannel channel = UpdateChannel{})
      // 保留请求发起者，避免不同客户端的编号相互混淆。
      : clientId(clientId),
        // 用请求号关联响应和重试记录。
        requestId(requestId),
        // 将通道号和序号作为一组复制。
        channel(channel) {}
};
static_assert(serde::Serializable<MessageTag>);

// 单个更新项可附带独立请求号和通道，客户端身份由外层提供。
struct UpdateIOTag {
  // 标识链式批次中的具体请求。
  SERDE_STRUCT_FIELD(requestId, RequestId{});
  // 保存该项对应的通道和执行序号。
  SERDE_STRUCT_FIELD(channel, UpdateChannel{});

 public:
  // 按序列化字段核对两份逐项标识。
  bool operator==(const UpdateIOTag &other) const { return serde::equals(*this, other); };
};
static_assert(serde::Serializable<UpdateIOTag>);

// 请求携带故障注入开关和剩余触发计数，检查会消耗计数。
struct DebugFlags {
  // 允许服务端注入点参与倒计时。
  SERDE_STRUCT_FIELD(injectRandomServerError, false);
  // 允许客户端注入点参与同一对象的倒计时。
  SERDE_STRUCT_FIELD(injectRandomClientError, false);
  // 零表示不再触发，一表示下一个启用的检查点命中。
  SERDE_STRUCT_FIELD(numOfInjectPtsBeforeFail, uint16_t{});

 private:
  // 先确定本次是否命中，再消耗一个剩余检查点。
  bool isFailPoint() {
    // 仅从一降到零的这一次报告失败。
    bool fail = numOfInjectPtsBeforeFail == 1;
    // 计数到零后保持不变，防止无符号下溢重新启用。
    if (numOfInjectPtsBeforeFail > 0) numOfInjectPtsBeforeFail--;
    // 返回递减前的命中结果。
    return fail;
  }

 public:
  // 任一侧打开即可报告已启用，与本次是否命中分开判断。
  bool faultInjectionEnabled() const { return injectRandomServerError || injectRandomClientError; }
  // 服务端开关关闭时短路，不消耗剩余次数。
  bool injectServerError() { return injectRandomServerError && isFailPoint(); }
  // 客户端检查同样只在对应开关开启时推进计数。
  bool injectClientError() { return injectRandomClientError && isFailPoint(); }
};
static_assert(serde::Serializable<DebugFlags>);

// 批量读的单个块区间，目标位置和访问标志可逐项选择。
struct ReadIO {
  // 块内起始字节偏移，文件跨块拆分后分别计算。
  SERDE_STRUCT_FIELD(offset, uint32_t{});
  // 请求读取的字节数，实际返回量由对应结果给出。
  SERDE_STRUCT_FIELD(length, uint32_t{});
  // 通过链版本定位目标，再使用块键查找数据。
  SERDE_STRUCT_FIELD(key, GlobalKey{});
  // 普通远程写回使用客户端公布的目标内存描述符。
  SERDE_STRUCT_FIELD(rdmabuf, net::RDMARemoteBuf{});
  // 每项独立决定是否拉取及更新哪些访问时间。
  SERDE_STRUCT_FIELD(flags, ReadFlags{});

 public:
  // 只检测拉取位，其他访问标志同时存在也不影响判断。
  bool useRDMAPull() const { return !!(flags & ReadFlags::RDMAPULL); }
};
static_assert(serde::Serializable<ReadIO>);

// 单块更新选项经服务端转换成引擎请求中的独立条件。
enum class UpdateFlags : uint8_t {
  // failing if the chunk already exists.
  // 非同步更新只允许新建，已有同键块时引擎报告块已存在。
  FailIfExists = 1,
  // inline chunk data into chunk meta.
  // limits:
  // 1. only supports writing 1..4096 bytes with offset = 0.
  // 2. new write completely replaces old data, including converting a non-inline chunk.
  // 3. truncate and extend are not supported.
  // 从零偏移整体替换至多四 KiB 的非空内容并存入元数据。
  InlineChunk = 2,
  // indicates that the request was sent from a blob client. The server may reject requests that do not have this flag.
  // 标记对象客户端来源，供服务端按来源策略检查。
  FromBlobClient = 4,
  // PUT semantics: the write fully replaces the chunk content.
  // The old chunk data is NOT read or merged — new data entirely determines the chunk.
  // Required when converting an inline chunk to non-inline storage.
  // 要求按完整新内容替换，适用于从内联转为普通存储。
  PutChunk = 8,
  // When expected_tag is non-empty and the chunk does not exist, bypass the ETag check
  // and proceed as a creation instead of returning ChunkETagMismatch.
  // If the chunk exists, the normal expected_tag comparison is still enforced.
  // 缺块时允许带期望标签创建，已有块仍须匹配标签。
  TagMatchOrCreate = 16,
  // Use exact 4KiB-aligned size-class allocation instead of power-of-two rounding.
  // Minimizes wasted disk space when chunk sizes are fixed and known.
  // Equivalent to enabling the server-side config `exact_chunk_size`; either the flag
  // or the config being set will activate exact allocation for this request.
  // 与服务端配置取或后启用四 KiB 对齐的精确分配。
  ExactChunkSize = 32,
};

// 多个条件可同时作用于同一个更新项。
BOOST_BITMASK(UpdateFlags)

// 链式更新的一个节点，同批必须属于同一链版本且块键不能重复。
struct UpdateIO {
  // 写入从块内此字节位置开始，读锁条件要求为零。
  SERDE_STRUCT_FIELD(offset, uint32_t{});
  // 写时表示正文长度，截断或扩展时表示目标块长。
  SERDE_STRUCT_FIELD(length, uint32_t{});
  // 按字节给出块容量，局部覆盖可能保留更长的旧后缀，向同步中副本转发整块时可调大此值。
  SERDE_STRUCT_FIELD(chunkSize, uint32_t{});
  // 加锁按块键排序，取得锁后还要检查本地目标是否已更换。
  SERDE_STRUCT_FIELD(key, GlobalKey{});
  // 未随包携带写数据时，服务端可从这段远端内存读取。
  SERDE_STRUCT_FIELD(rdmabuf, net::RDMARemoteBuf{});
  // 普通写传零由引擎分配下一版本，非同步转发要求版本连续，同步写则直接采用源版本。
  SERDE_STRUCT_FIELD(updateVer, ChunkVer{});
  // 操作码决定是否写数据、调整长度、删除或只加共享锁。
  SERDE_STRUCT_FIELD(updateType, UpdateType{});
  // 引擎接收写入校验时将 CRC32C 数值取反后传入。
  SERDE_STRUCT_FIELD(checksum, ChecksumInfo{});
  // Whether to use the inlinebuf method for transmission is no longer determined based on the feature flag.
  // If the inlinebuf is not empty, the data within it will be used directly.
  // For READ_LOCK, non-empty inlinebuf requires an inline chunk with exactly these bytes
  // as its entire contents. This is a condition only; offset and length remain zero.
  // 写项优先使用非空正文，读锁项则把它当作整块内容条件。
  SERDE_STRUCT_FIELD(inlinebuf, UInt8Vector{});
  // For READ_LOCK, a non-empty tag must match before any member of the batch is updated.
  // If both expectedTag and inlinebuf are empty, only acquire the lock, even for absent chunks.
  // 非空期望标签参与条件检查，读锁会在任何变更前完成比对。
  SERDE_STRUCT_FIELD(expectedTag, ETag{});
  // 传给引擎作为更新后的目标标签，与匹配旧值的字段分开。
  SERDE_STRUCT_FIELD(desiredTag, ETag{});
  // 逐项决定创建限制、替换语义及分配方式。
  SERDE_STRUCT_FIELD(flags, UpdateFlags{});
  // for batch update. support chained batch requests.
  // 持有批内下一项，空指针表示本批结束。
  SERDE_STRUCT_FIELD(next, CopyablePtr<UpdateIO>{});
  // 组合更新逐项携带请求号和通道，服务端去重仍以外层消息标识为准。
  SERDE_STRUCT_FIELD(tag, std::optional<UpdateIOTag>{});
  // When non-zero, requires that both components of the chunk's access_timestamp are no greater
  // than the corresponding components of this value:
  //   meta.primary_ts <= maxAccessTimestamp.primary_ts AND
  //   meta.secondary_ts <= maxAccessTimestamp.secondary_ts
  // This allows updates to proceed even when replicas have slightly different access_timestamps,
  // as long as they all fall within the given bound. Returns ChunkETagMismatch if violated.
  // 非同步更新仅在整个上限为零时跳过此检查，单个分量为零仍限制该项，超限返回 ChunkAccessTimestampMismatch。
  SERDE_STRUCT_FIELD(maxAccessTimestamp, uint64_t{});
  // When non-zero, override the chunk's access_timestamp with this value instead
  // of using the current wall-clock time. Used during sync or migration to preserve the original access time.
  // 同步或迁移可用非零值保留源块的访问时间。
  SERDE_STRUCT_FIELD(accessTimestamp, AccessTimestamp{});

 public:
  // 只有正文写入才按偏移和长度向引擎提交数据区间。
  bool isWrite() const { return updateType == UpdateType::WRITE; }
  // 截断将目标长度传入引擎的偏移字段。
  bool isTruncate() const { return updateType == UpdateType::TRUNCATE; }
  // 删除路径不需要传输写入正文。
  bool isRemove() const { return updateType == UpdateType::REMOVE; }
  // 仅扩展的结果长度允许与请求长度不同。
  bool isExtend() const { return updateType == UpdateType::EXTEND; }
  // 识别保留的提交操作码，正常提交由独立作业完成。
  bool isCommit() const { return updateType == UpdateType::COMMIT; }
  // 共享锁项只验证条件，不生成要复制的更新版本。
  bool isReadLock() const { return updateType == UpdateType::READ_LOCK; }
  // 将写入及两种调长操作与删除、只加锁操作分组区分。
  bool isWriteTruncateExtend() const { return isWrite() || isTruncate() || isExtend(); }
  // 按协议字段比较更新，包括随包内容和条件。
  bool operator==(const UpdateIO &other) const { return serde::equals(*this, other); };
};
static_assert(serde::Serializable<UpdateIO>);

// 更新后先借用写入对象持久化，转发核对通过后提交作业才把对象交给引擎接管。
struct CommitIO {
  // 对应已锁定的块，提交阶段沿用更新时选定的键。
  SERDE_STRUCT_FIELD(key, GlobalKey{});
  // 本地更新版本或后继返回的提交版本，二者不符时中止。
  SERDE_STRUCT_FIELD(commitVer, ChunkVer{});
  // 标识同步提交，参与转发后对删除结果的判定。
  SERDE_STRUCT_FIELD(isSyncing, false);
  // 保存最终提交所用链版本，可能由后继响应更新。
  SERDE_STRUCT_FIELD(commitChainVer, ChainVer{});
  // 删除项在转发校验时有独立的结果处理规则。
  SERDE_STRUCT_FIELD(isRemove, false);
  // 协议预留强制提交标记，默认关闭。
  SERDE_STRUCT_FIELD(isForce, false);
};

// 将多个块区间放入一次读取调用，逐项结果与批次传输信息分离。
struct BatchReadReq {
  // 服务端按这些读项建立作业，响应保留原始下标。
  SERDE_STRUCT_FIELD(payloads, std::vector<ReadIO>{});
  // 关联一次批读及其返回消息。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 非零时要求复核读到的完整分片，实际走分片校验还需启用 check_fragment_checksums 并有 CRC32C 分片摘要等条件。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // 提供读取身份，服务端据此执行用户级限流。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 整批共用磁盘、传输及校验开关。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 指定返回范围采用哪一种数据校验算法。
  SERDE_STRUCT_FIELD(checksumType, ChecksumType{});
  // 服务端请求上下文持有本次注入状态。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
  // 拉取批须显式指定目的布局，可混入随包读，不能携带传统远端缓冲区或绕过传输。
  SERDE_STRUCT_FIELD(rdmaPull, net::RDMAPullRequest{});
};
static_assert(serde::Serializable<BatchReadReq>);

// 批读响应同时交回逐块状态以及不同传输路径所需的附加数据。
struct BatchReadRsp {
  // 空批次分支显式回填请求标识，普通批读按结果下标关联读项。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 每项先检查长度或错误，再按实际成功字节数消费正文。
  SERDE_STRUCT_FIELD(results, std::vector<IOResult>{});
  // 保留批级随包数据字段，当前读作业把随包正文放在逐项结果的 allocatedBuf 中。
  SERDE_STRUCT_FIELD(inlinebuf, UInt8Vector{});
  // 客户端完成票据后核对非空成功项的目的区间，缺失票据结果时取消并回收缓冲区。
  SERDE_STRUCT_FIELD(rdmaPull, net::RDMAPullResult{});
};
static_assert(serde::Serializable<BatchReadRsp>);

// 普通 batchWrite 在调度批内逐项发送 WriteReq，组合更新才用 next 把多个同链操作装进一次请求。
struct WriteReq {
  // 从首项沿 next 遍历，发现链版本不一致时入口直接拒绝。
  SERDE_STRUCT_FIELD(payload, UpdateIO{});
  // 组合更新取首项的请求号和通道作为整批身份，缓存命中时还要核对结果链与载荷链等长。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 重试次数用于区分重复发送，去重另以通道序号判断。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // 链头按该用户和目标磁盘核算写入额度。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 链头结合本地配置决定是否跳过整批去重。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 交由本次请求上下文在相应检查点消费。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};
static_assert(serde::Serializable<WriteReq>);

// 链头选路失败或写入准入被拒时直接返回外层错误，取得 WriteRsp 后仍须检查各项结果。
struct WriteRsp {
  // 沿用原始写请求的客户端和通道身份。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // If a chained batch requests are successful, a chained batch results with the same length are returned.
  // Otherwise, only a single failed result is returned.
  // 多项失败也按载荷顺序返回结果链，服务端统计时跳过 kAbortedByBatch 查找原因，保留原链交给客户端。
  SERDE_STRUCT_FIELD(result, IOResult{});
};
static_assert(serde::Serializable<WriteRsp>);

// Reserved UIDs used by internal components for their storage requests. UIDs below 10 are
// reserved for internal traffic (for example, reads from them do not populate the hot chunk cache).
//   1: meta
//   2: storage verify worker
//   3: storage resync worker
//   4: ec worker
//   5: gc worker
// 元数据服务访问存储时使用的内部身份。
inline constexpr flat::Uid kMetaUid{1};
// 副本校验读取使用专门的内部用户。
inline constexpr flat::Uid kVerifyWorkerUid{2};
// 重同步以及普通复制的 RPC 准入共用此身份。
inline constexpr flat::Uid kResyncWorkerUid{3};
// 纠删码工作线程的存储流量归入该内部用户。
inline constexpr flat::Uid kEcWorkerUid{4};
// 垃圾回收工作线程以此身份发起存储请求。
inline constexpr flat::Uid kGcWorkerUid{5};

// 区分链头写入、前驱复制与后台同步的执行条件。
struct UpdateOptions {
  // 同步模式保留来源版本，并拒绝截断和扩展请求。
  SERDE_STRUCT_FIELD(isSyncing, bool{});
  // 标明从客户端进入，服务端据此选择链头检查路径。
  SERDE_STRUCT_FIELD(fromClient, bool{});
  // 同步写入可指定源数据原有的提交链版本。
  SERDE_STRUCT_FIELD(commitChainVer, ChainVer{});
  // 后台重同步流量有独立的限流和转发拒绝处理。
  SERDE_STRUCT_FIELD(fromResyncWorker, bool{});
  // 生效时绕过可靠更新的通道锁与缓存检查。
  SERDE_STRUCT_FIELD(skipDeduplication, bool{});
};

// 在链头本地执行和副本间转发时共用的更新封装。
struct UpdateReq {
  // 批内各项按相同顺序生成提交上下文和结果。
  SERDE_STRUCT_FIELD(payload, UpdateIO{});
  // 携带转发来源和本轮提交策略。
  SERDE_STRUCT_FIELD(options, UpdateOptions{});
  // 保留原请求身份，后继可据此关联同一更新。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 记录进入本次处理的重试轮次。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // 保留原用户信息，复制 RPC 准入另用内部身份。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 控制本次复制中的传输和缓冲区有效性检查。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 携带可在接收端继续消费的故障注入状态。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
  // The predecessor's routing of the chain at the version this update runs on, sent with every
  // forwarded update. A successor that is behind installs it and serves the update. A pointer
  // keeps it out of the event trace schema.
  // 后继路由落后时，仅在版本匹配且对端为有管理权限的已登记存储节点时尝试跟随，随后重新查目标。
  SERDE_STRUCT_FIELD(chainRouting, std::shared_ptr<const ChainRouting>{});
};
static_assert(serde::Serializable<UpdateReq>);

// 后继将逐项提交状态和可能更新的路由传回前驱。
struct UpdateRsp {
  // 用消息标识对应正在等待的转发请求。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // One result per request payload, including when the successor reports a newer chain version.
  // 前驱跳过读锁项的版本和校验比对，删除项仍核对版本，但在同步或任一侧无摘要时跳过校验比对。
  SERDE_STRUCT_FIELD(result, IOResult{});
  // The successor's routing of the chain when it rejects this update against a newer version.
  // 若后继已知更新的链版本，可随拒绝结果带回成员表。
  SERDE_STRUCT_FIELD(chainRouting, std::shared_ptr<const ChainRouting>{});
};
static_assert(serde::Serializable<UpdateRsp>);

/* queryLastChunk */

// 表示块键区间和一次处理上限，续扫方向取决于键的编码区域。
struct ChunkIdRange {
  // 普通扫描包含下界，升序续页时向前推进此端。
  SERDE_STRUCT_FIELD(begin, ChunkId{});
  // 普通扫描排除上界，旧编码续页时收缩此端。
  SERDE_STRUCT_FIELD(end, ChunkId{});
  // 范围删除把零和 UINT32_MAX 都按 UINT32_MAX - 1 处理以留出探测项，末块查询的零上限则不计入任何块。
  SERDE_STRUCT_FIELD(maxNumChunkIdsToProcess, uint32_t{});

 public:
  // Resume after the last result in this range's native scan order.
  // 依据上一页最后实际交付的键调整边界，避免重复处理。
  void advancePast(const ChunkId &last) {
    // 升序区下一页需要跳过当前键但保留它的扩展键。
    if (last.isOrdered()) {
      // 追加零字节得到严格大于当前键的最小下界。
      begin = last.rangeEndForCurrentChunk();
    } else {
      // 旧编码反向扫描，将刚处理的键改作排他上界。
      end = last;
    }
  }
};
static_assert(serde::Serializable<ChunkIdRange>);

// Ordinary ranges must stay within one encoding region. The exclusive 0x80
// boundary is valid for a legacy range; sync scans use separate boundaries.
// 常规查询不能在一次非空扫描中切换两种键编码。
inline Result<Void> validateChunkIdRangeEncoding(const ChunkIdRange &range) {
  // 仅当区间递增且从旧区伸入升序区时才需检查交界特例。
  if (range.begin < range.end && !range.begin.isOrdered() && range.end.isOrdered() &&
      // 单字节 0x80 作为排他端点时不会实际包含升序键。
      !(range.end.data().size() == 1 && static_cast<uint8_t>(range.end.data().front()) == 0x80)) {
    // 拒绝跨区扫描，避免以错误顺序续页。
    return makeError(StatusCode::kInvalidArg, "chunk ID range crosses encoding regions");
  }
  // 此处仅校验编码区域，空区间未因此报错。
  return Void{};
}

// Merged queries use namespace-relative bounds in the ascending region only.
// Validate even when the range is empty or the requested count is zero.
// 多链归并依赖各来源同向递增，两个边界都必须属于升序区。
inline Result<Void> validateMergeQueryChunkRange(const ChunkIdRange &range) {
  // 任一端为空或首字节低于 0x80 都无法满足归并约定。
  if (!range.begin.isOrdered() || !range.end.isOrdered()) {
    // 即使请求零条记录也直接返回参数错误。
    return makeError(StatusCode::kInvalidArg, "mergeQueryChunks requires nonempty bounds whose first byte is >= 0x80");
  }
  // 通过后仍需由调用方核对链集合及结果上限。
  return Void{};
}

// 按时间索引列举时用块键区分时间相同的记录。
struct TimestampRange {
  // 起始时间以微秒交给引擎，与续页键组成联合游标。
  SERDE_STRUCT_FIELD(begin, UtcTime{});
  // 查询终点同样转换为纪元微秒传给引擎。
  SERDE_STRUCT_FIELD(end, UtcTime{});
  // If lastChunkId is not empty, list chunks will start from results > (timestampRange.begin, lastChunkId).
  // Otherwise, it will start from results >= (timestampRange.begin, None).
  // 非空时跳过起始时间下已返回的键，空值从该时间起读。
  SERDE_STRUCT_FIELD(lastChunkId, ChunkId{});
};

// 在指定链上查询一个范围的最大块键及长度统计。
struct QueryLastChunkOp {
  // 服务端按链和版本聚合同一目标上的范围查询。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 升序区的非空范围只接受以 begin.rangeEndForCurrentChunk() 结尾的单键查询，多键列举用 listChunks。
  SERDE_STRUCT_FIELD(chunkIdRange, ChunkIdRange{});
};
static_assert(serde::Serializable<QueryLastChunkOp>);

// 一次请求可汇集多条链上的末块查询。
struct QueryLastChunkReq {
  // 分组执行时保留原始下标，便于结果归位。
  SERDE_STRUCT_FIELD(payloads, std::vector<QueryLastChunkOp>{});
  // 批内范围共用同一请求身份。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 记录客户端重新发出这批查询的次数。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // 将发起查询的用户传入服务请求上下文。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 保存本次批量查询的请求级选项。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 供查询处理使用的注入开关与剩余次数。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};
static_assert(serde::Serializable<QueryLastChunkReq>);

// 仅统计本轮实际接受的条目，最大键不一定是遍历到的末项。
struct QueryLastChunkResult {
  // 未处理时保留未初始化错误，成功的空范围也要显式置为成功。
  SERDE_STRUCT_FIELD(statusCode, Result<Void>{makeError(StorageClientCode::kNotInitialized)});
  // 按原始块键比较选出最大值，独立于引擎遍历方向。
  SERDE_STRUCT_FIELD(lastChunkId, ChunkId{});
  // 与最大键同时更新的逻辑字节长度。
  SERDE_STRUCT_FIELD(lastChunkLen, uint32_t{});
  // 累加已纳入本轮统计的块长度，排除探测用的额外记录。
  SERDE_STRUCT_FIELD(totalChunkLen, uint64_t{});
  // 参与统计的块数，可据此区分空范围和零长度块。
  SERDE_STRUCT_FIELD(totalNumChunks, uint64_t{});
  // 看到超出数量限制的记录时置位。
  SERDE_STRUCT_FIELD(moreChunksInRange, bool{});

 public:
  // 默认构造供响应按原始操作数预分配。
  QueryLastChunkResult() = default;
  // 只有错误码时清空末块信息和统计。
  QueryLastChunkResult(uint32_t statusCode)
      : QueryLastChunkResult(makeError(statusCode), ChunkId{}, 0, 0, 0, false) {}
  // 保留详细错误，同时把计数及续页标志复位。
  QueryLastChunkResult(Status status)
      : QueryLastChunkResult(makeError(std::move(status)), ChunkId{}, 0, 0, 0, false) {}
  // 将执行状态、最大键及其长度和本轮汇总作为整体交回。
  QueryLastChunkResult(const Result<Void> &statusCode,
                       const ChunkId &lastChunkId,
                       uint32_t lastChunkLen,
                       uint64_t totalChunkLen,
                       uint64_t totalNumChunks,
                       bool moreChunksInRange)
      // 状态决定其余统计字段能否使用。
      : statusCode(statusCode),
        // 保留最大键的独立副本。
        lastChunkId(lastChunkId),
        // 长度只描述所选最大键对应的块。
        lastChunkLen(lastChunkLen),
        // 总长度按字节累计，独立于单块长度。
        totalChunkLen(totalChunkLen),
        // 记录已计入总长度的条目数量。
        totalNumChunks(totalNumChunks),
        // 指示调用者当前统计是否仍受范围上限截断。
        moreChunksInRange(moreChunksInRange) {}
};
static_assert(serde::Serializable<QueryLastChunkResult>);

// 按请求顺序汇集每个范围的统计与错误。
struct QueryLastChunkRsp {
  // 同链查询失败时该组对应下标都可收到相同错误。
  SERDE_STRUCT_FIELD(results, std::vector<QueryLastChunkResult>{});
};
static_assert(serde::Serializable<QueryLastChunkRsp>);

/* removeChunks */

// 将一个范围展开成多次有独立条件的单块删除。
struct RemoveChunksOp {
  // 所有单块删除都在该链版本上解析目标。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 枚举待删键并限制本次处理量，内部单块删除会将两端设为同一键。
  SERDE_STRUCT_FIELD(chunkIdRange, ChunkIdRange{});
  // 删除成功或扫描后发现块已不存在都推进序号，其他错误立即结束本范围。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 传入派生的单块更新请求，保留原重试轮次。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // Applied independently to each chunk. Range removal is not atomic: processing stops on the
  // first guard failure and previously removed chunks are not restored.
  // 每次构造删除项都复制这些更新选项。
  SERDE_STRUCT_FIELD(flags, UpdateFlags{});
  // 每个候选块分别检查期望标签，失败不会恢复此前已删的块。
  SERDE_STRUCT_FIELD(expectedTag, ETag{});
  // 双时间上限原样传给每个删除项，零表示不施加此约束。
  SERDE_STRUCT_FIELD(maxAccessTimestamp, uint64_t{});
};
static_assert(serde::Serializable<RemoveChunksOp>);

// 多个删除范围共享调用者和请求级开关，各自维护进度。
struct RemoveChunksReq {
  // 服务端逐范围执行并依次追加删除结果。
  SERDE_STRUCT_FIELD(payloads, std::vector<RemoveChunksOp>{});
  // 作为每次派生删除请求的用户身份。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 传入范围内每次可靠更新的公共选项。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 控制解析目标等环节的注入检查。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};
static_assert(serde::Serializable<RemoveChunksReq>);

// 同时报告范围执行状态和已完成数量，允许出现部分成功。
struct RemoveChunksResult {
  // 首个不可忽略的处理错误会终止当前范围。
  SERDE_STRUCT_FIELD(statusCode, Result<Void>{makeError(StorageClientCode::kNotInitialized)});
  // Includes chunks removed before a later chunk in the same range failed.
  // 只累计实际成功删除的块，并发删除导致的缺块不计入。
  SERDE_STRUCT_FIELD(numChunksRemoved, uint32_t{});
  // 正常结束时以多读一项判断是否还有候选块，中途失败时此值为假也不能认定已删完。
  SERDE_STRUCT_FIELD(moreChunksInRange, bool{});

 public:
  // 默认结果尚未执行，计数为零。
  RemoveChunksResult() = default;
  // 由错误码构造尚无删除进度的失败结果。
  RemoveChunksResult(uint32_t statusCode)
      : RemoveChunksResult(makeError(statusCode), 0, false) {}
  // 保留带说明的状态并将已删数量初始化为零。
  RemoveChunksResult(Status status)
      : RemoveChunksResult(makeError(std::move(status)), 0, false) {}
  // 接受项目错误包装，便于直接传递失败。
  RemoveChunksResult(folly::Unexpected<Status> &&status)
      : RemoveChunksResult(status, 0, false) {}
  // 显式携带进度时即使状态失败也能保留已删数量。
  RemoveChunksResult(const Result<Void> &statusCode, uint32_t numChunksRemoved, bool moreChunksInRange)
      // 记录该范围最终成功或失败的原因。
      : statusCode(statusCode),
        // 保留错误发生前已完成的删除数。
        numChunksRemoved(numChunksRemoved),
        // 标明是否探测到处理上限之外的候选项。
        moreChunksInRange(moreChunksInRange) {}
};
static_assert(serde::Serializable<RemoveChunksResult>);

// 批次响应按范围分别报告删除结果。
struct RemoveChunksRsp {
  // 与请求中各范围一一对应，调用者需逐项检查状态。
  SERDE_STRUCT_FIELD(results, std::vector<RemoveChunksResult>{});
};
static_assert(serde::Serializable<RemoveChunksRsp>);

/* truncateChunks */

// 单块调长操作由服务端翻译成截断或仅扩展更新。
struct TruncateChunkOp {
  // 通过该版本化链查找执行调长的本地目标。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 与链标识组合成更新的全局键。
  SERDE_STRUCT_FIELD(chunkId, ChunkId{});
  // 指定调整后的逻辑字节数，写入更新项的长度字段。
  SERDE_STRUCT_FIELD(chunkLen, uint32_t{});
  // 提供目标块容量，与期望逻辑长度分别传递。
  SERDE_STRUCT_FIELD(chunkSize, uint32_t{});
  // 为真时禁止缩短，为假时选择普通截断。
  SERDE_STRUCT_FIELD(onlyExtendChunk, bool{});
  // 每个调长项独立携带可靠更新所需的身份。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 记录该项进入更新处理前的重试次数。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
};
static_assert(serde::Serializable<TruncateChunkOp>);

// 将多个独立的块长度调整合并为一次调用。
struct TruncateChunksReq {
  // 各项可分别选择仅扩展或截断。
  SERDE_STRUCT_FIELD(payloads, std::vector<TruncateChunkOp>{});
  // 作为调长操作转换出的更新请求身份。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 调长批次共用的更新执行选项。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 各项通过请求上下文使用注入状态。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};
static_assert(serde::Serializable<TruncateChunksReq>);

// 调长批次完成后按操作顺序返回块级结果。
struct TruncateChunksRsp {
  // 调用方从每个长度字段区分成功和失败。
  SERDE_STRUCT_FIELD(results, std::vector<IOResult>{});
};
static_assert(serde::Serializable<TruncateChunksRsp>);

// 表示块在物理文件布局中的位置标识，新引擎转换时填兼容值。
struct ChunkFileId {
  // 同时比较容量档位和文件索引。
  bool operator==(const ChunkFileId &o) const = default;
  // 引擎转换时取容量与五百一十二 KiB 中较大者。
  SERDE_STRUCT_FIELD(chunkSize, uint32_t{}, nullptr);
  // 旧布局的文件索引，当前 copyMeta 固定填入 256。
  SERDE_STRUCT_FIELD(chunkIdx, uint32_t{}, nullptr);
};

// 区分块的回收进度与内容是否提交这两个独立状态。
enum class RecycleState : uint8_t {
  // 常规元数据转换将块标为正常。
  NORMAL,
  // 表示删除尚在进行，不能据此认定物理空间已释放。
  REMOVAL_IN_PROGRESS,
};

// Metadata of chunk. The order of members has been adjusted for smaller size.
// 单块查询保留引擎位置、最近写入身份和详细校验信息。
struct ChunkMetadata {
  // 完整比较还包括位置和分片信息，范围查询只投影其中一部分。
  bool operator==(const ChunkMetadata &o) const = default;

  // 已提交内容版本，普通已提交记录取引擎块版本。
  SERDE_STRUCT_FIELD(commitVer, ChunkVer{}, nullptr);
  // 最近更新的块版本，供同步逻辑识别写入中的记录。
  SERDE_STRUCT_FIELD(updateVer, ChunkVer{}, nullptr);
  // 数据对应的链版本，不一定等于当前请求路由版本。
  SERDE_STRUCT_FIELD(chainVer, ChainVer{}, nullptr);

  // 块的逻辑字节长度，独立于底层分配容量。
  SERDE_STRUCT_FIELD(size, uint32_t{}, nullptr);
  // 记录当前提交阶段，用于区分稳定数据和未提交更新。
  SERDE_STRUCT_FIELD(chunkState, ChunkState{}, nullptr);
  // 回收进度单独保存，默认未进入删除流程。
  SERDE_STRUCT_FIELD(recycleState, RecycleState::NORMAL, nullptr);
  // 标明整块校验值所使用的算法。
  SERDE_STRUCT_FIELD(checksumType, ChecksumType::NONE, nullptr);
  // 引擎 CRC32C 在复制到此字段时取反。
  SERDE_STRUCT_FIELD(checksumValue, uint32_t{}, 0);

  // 兼容元数据中的节点编号字段，当前引擎转换未从请求身份填入它。
  SERDE_STRUCT_FIELD(lastNodeId, uint16_t{}, nullptr);
  // 最近一次更新写入的请求号，与客户端标识共同定位操作。
  SERDE_STRUCT_FIELD(lastRequestId, RequestId{}, nullptr);

  // 从引擎位置字段恢复的内部偏移，不能当作文件逻辑偏移。
  SERDE_STRUCT_FIELD(innerOffset, 0_B, nullptr);
  // 物理文件标识在新引擎中采用兼容表示。
  SERDE_STRUCT_FIELD(innerFileId, ChunkFileId{}, nullptr);

  // 保存最近更新的客户端 UUID，重组自引擎中的两个整数。
  SERDE_STRUCT_FIELD(lastClientUuid, Uuid{});
  // 从引擎微秒时间恢复，供时间索引查询使用。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});

  // 当前内容标签用于条件写入和加锁前置检查。
  SERDE_STRUCT_FIELD(etag, ETag{});
  // 元数据内保存的小块正文，普通外置内容不靠此字段返回。
  SERDE_STRUCT_FIELD(inlineData, InlineData{});

  // To optimize performance, this field is only actually populated within the `queryChunk` method.
  // 详细查询才填充分片校验值，普通列表中为空不代表数据未校验。
  SERDE_STRUCT_FIELD(fragmentChecksums, std::vector<uint32_t>{});

  // 以紧凑整数保存主、次访问时间。
  SERDE_STRUCT_FIELD(accessTimestamp, AccessTimestamp{});
  // 引擎记录的累计访问次数，与时间戳分别返回。
  SERDE_STRUCT_FIELD(accessCount, uint32_t{});

 public:
  // 将分开存储的算法和累积值重新组合为协议摘要。
  ChecksumInfo checksum() const { return ChecksumInfo{checksumType, checksumValue}; }
};

// 批量列举使用的块信息，省去物理位置和最近请求身份。
struct ChunkMeta {
  // 扫描时从引擎键剥离目标前缀后得到的块标识。
  SERDE_STRUCT_FIELD(chunkId, ChunkId{});
  // 反映记录已推进到的更新版本。
  SERDE_STRUCT_FIELD(updateVer, ChunkVer{});
  // 反映副本已经提交的块版本。
  SERDE_STRUCT_FIELD(commitVer, ChunkVer{});
  // 记录本块内容对应的复制链版本。
  SERDE_STRUCT_FIELD(chainVer, ChainVer{});
  // 区分已提交记录与扫描得到的写入状态。
  SERDE_STRUCT_FIELD(chunkState, ChunkState{});
  // 携带整块校验信息以供副本比对。
  SERDE_STRUCT_FIELD(checksum, ChecksumInfo{});
  // 返回有效内容字节数，不暴露分配档位。
  SERDE_STRUCT_FIELD(length, uint32_t{});
  // 列举所得标签可作为后续条件操作的期望值。
  SERDE_STRUCT_FIELD(etag, ETag{});
  // 快照中的块时间，可与块键共同构造时间续页位置。
  SERDE_STRUCT_FIELD(timestamp, UtcTime{});
  // 内联块可随元数据一并交付其完整内容。
  SERDE_STRUCT_FIELD(inlineData, InlineData{});

  // 保留两种访问时间供后续按分量判断。
  SERDE_STRUCT_FIELD(accessTimestamp, AccessTimestamp{});
  // 与该条元数据一起取得的访问计数。
  SERDE_STRUCT_FIELD(accessCount, uint32_t{});

 public:
  // 把范围查询得到的键和详细元数据投影成可独立返回的列表项。
  static ChunkMeta from(const ChunkId &chunkId, const ChunkMetadata &metadata) {
    // 新建持有自身内容的结果，使引擎查询容器可在返回后释放。
    ChunkMeta out;
    // 键由查询结果单独提供，详细元数据中没有这部分信息。
    out.chunkId = chunkId;
    // 复制更新版本以保留尚未提交的进度。
    out.updateVer = metadata.updateVer;
    // 同时复制已提交版本，不能用更新版本覆盖它。
    out.commitVer = metadata.commitVer;
    // 沿用记录自身的链版本，避免混入当前路由。
    out.chainVer = metadata.chainVer;
    // 保留提交状态以解释两个版本字段。
    out.chunkState = metadata.chunkState;
    // 通过统一接口组合校验类型和数值。
    out.checksum = metadata.checksum();
    // 列表长度采用逻辑大小而非分配容量。
    out.length = metadata.size;
    // 复制当前标签，使后续比较不依赖原元数据存活。
    out.etag = metadata.etag;
    // 保留原时间，不能改用组装响应时的时间。
    out.timestamp = metadata.timestamp;
    // 复制内联正文，列表项不再借用查询缓冲区。
    out.inlineData = metadata.inlineData;
    // 两个访问时间一起复制，不在列举时刷新。
    out.accessTimestamp = metadata.accessTimestamp;
    // 访问次数取自同一条记录。
    out.accessCount = metadata.accessCount;
    // 返回精简记录，不复制内部位置或分片校验数组。
    return out;
  }
};
static_assert(serde::Serializable<ChunkMeta>);

// 多种元数据查询共用按扫描顺序排列的块列表。
using ChunkMetaVector = std::vector<ChunkMeta>;

// V6 committed-key scan order: empty IDs, ordered IDs in ascending byte order,
// then legacy IDs in complemented-byte order. A prefix precedes its extensions.
// 在逻辑键上复现引擎提交区的扫描次序，供两个副本归并。
inline std::strong_ordering compareSyncChunkIds(std::string_view left, std::string_view right) {
  // 左键非空且首字节最高位为一时使用升序编码。
  const bool leftOrdered = !left.empty() && static_cast<uint8_t>(left.front()) >= 0x80;
  // 右键单独判区，以便跨两个区域比较。
  const bool rightOrdered = !right.empty() && static_cast<uint8_t>(right.front()) >= 0x80;
  // 逐字节比较共有长度，任一键为空时直接转入长度比较。
  for (size_t i = 0; i < std::min(left.size(), right.size()); ++i) {
    // 按当前位置模拟编码，无需为比较分配完整物理键。
    const auto encode = [i](uint8_t byte, bool ordered) -> uint8_t {
      // 升序键仅首字节减去 0x80，旧键逐字节取反并落到后一区域。
      return ordered ? (i == 0 ? byte - 0x80 : byte) : ~byte;
    };
    // 按左键所属区域生成当前无符号比较值。
    const auto l = encode(static_cast<uint8_t>(left[i]), leftOrdered);
    // 右键采用自身的编码规则，不能沿用左键类型。
    const auto r = encode(static_cast<uint8_t>(right[i]), rightOrdered);
    // 首个不同字节已经决定扫描先后，无需再看后缀。
    if (l != r) return l <=> r;
  }
  // 公共部分相同则短键在前，空键因此早于所有非空键。
  return left.size() <=> right.size();
}

// 枚举声明顺序同时定义起点、实际键和终点之间的大小关系。
enum class SyncChunkBoundaryKind : uint8_t {
  // 起始哨兵排在真实空键之前。
  Start,
  // 具体块位置允许使用零长度的键。
  ChunkId,
  // 终止哨兵排在所有真实键之后。
  End,
};

// A logical position shared by replicas; chunkId excludes the engine prefix.
// The empty chunk ID is a valid position distinct from either sentinel.
// 以不含本地引擎前缀的边界表示两个副本可共同使用的扫描位置。
struct SyncChunkBoundary {
  // 缺省从整个命名空间的起点开始。
  SERDE_STRUCT_FIELD(kind, SyncChunkBoundaryKind::Start);
  // 仅实际键位置携带键字节，哨兵要求此处为空。
  SERDE_STRUCT_FIELD(chunkId, std::string{});

 public:
  // 构造扫描首位置，包含真实的空块键。
  static SyncChunkBoundary start() { return {}; }
  // 构造无具体键值的最终排他上界。
  static SyncChunkBoundary end() { return {SyncChunkBoundaryKind::End, {}}; }
  // 将引擎前缀之外的字节转为具体边界。
  static SyncChunkBoundary fromChunkId(std::string_view id) {
    // 复制视图以便页对象离开引擎查询作用域后继续使用。
    return {SyncChunkBoundaryKind::ChunkId, std::string(id)};
  }

  // 校验边界类别和附带字节是否形成合法组合。
  bool valid() const {
    // 按类别区分哨兵和实际键的约束。
    switch (kind) {
      // 起点与终点共享不携带字节的规则。
      case SyncChunkBoundaryKind::Start:
      case SyncChunkBoundaryKind::End:
        // 哨兵若藏有具体字节则拒绝该边界。
        return chunkId.empty();
      // 实际块键没有非空限制。
      case SyncChunkBoundaryKind::ChunkId:
        // 空串在此类别下仍是有效位置。
        return true;
    }
    // 未识别的类别不能作为续页游标。
    return false;
  }

  // 类别也参与相等判断，防止把空键和哨兵混为一谈。
  bool operator==(const SyncChunkBoundary &) const = default;
  // 使用与同步归并完全一致的顺序比较两个边界。
  std::strong_ordering operator<=>(const SyncChunkBoundary &other) const {
    // 类别不同时由哨兵的相对次序直接决定结果。
    if (kind != other.kind) return kind <=> other.kind;
    // 同类边界才需按引擎的编码顺序比较内容。
    return compareSyncChunkIds(chunkId, other.chunkId);
  }

  // 直接对比边界和一个真实键，避免为每条元数据复制键。
  std::strong_ordering compareChunkId(std::string_view id) const {
    // 起点严格小于任何键，包含空串。
    if (kind == SyncChunkBoundaryKind::Start) return std::strong_ordering::less;
    // 终点严格大于任何键，无需构造最大字节串。
    if (kind == SyncChunkBoundaryKind::End) return std::strong_ordering::greater;
    // 实际键边界与页内排序共用同一个比较器。
    return compareSyncChunkIds(chunkId, id);
  }
};
static_assert(serde::Serializable<SyncChunkBoundary>);

// 分页重同步只交换判断副本差异所需的字段。
struct SyncChunkMeta {
  // 无引擎前缀的键用于对齐本地与远端记录。
  SERDE_STRUCT_FIELD(chunkId, ChunkId{});
  // 写入中记录的版本供同步方比较更新进度。
  SERDE_STRUCT_FIELD(updateVer, ChunkVer{});
  // 已提交版本描述稳定内容的进度。
  SERDE_STRUCT_FIELD(commitVer, ChunkVer{});
  // 一并核对提交对应的链版本。
  SERDE_STRUCT_FIELD(chainVer, ChainVer{});
  // 未提交记录会以 CLEAN 状态覆盖同键的已提交项。
  SERDE_STRUCT_FIELD(chunkState, ChunkState{});
  // 整块摘要供同步方识别内容差异。
  SERDE_STRUCT_FIELD(checksum, ChecksumInfo{});
};
static_assert(serde::Serializable<SyncChunkMeta>);

// Each call reads a fresh view of [begin, coveredEnd). Writing entries override
// committed entries and can make entries.size() exceed maxCommitted.
// 记录本页实际覆盖的半开区间，不能根据条目数量推断扫描进度。
struct SyncChunkPage {
  // 引擎合并写入中记录后按扫描顺序返回，数量可超过提交项上限。
  SERDE_STRUCT_FIELD(entries, std::vector<SyncChunkMeta>{});
  // 远端页的排他终点也是本地补扫的上界，本地可能要读多页才能推进到这个位置。
  SERDE_STRUCT_FIELD(coveredEnd, SyncChunkBoundary{});
  // 表示已覆盖到本次指定上界，可能只是全局范围的一部分。
  SERDE_STRUCT_FIELD(reachedUpperBound, false);
};
static_assert(serde::Serializable<SyncChunkPage>);

// 发送端和重同步接收端都要校验页面，才能安全推进各自的归并游标。
inline Result<Void> validateSyncChunkPage(const SyncChunkPage &page,
                                          const SyncChunkBoundary &begin,
                                          const SyncChunkBoundary &upperBound) {
  // 请求边界必须合法且不倒置，允许空区间。
  if (!begin.valid() || !upperBound.valid() || begin > upperBound) {
    // 输入范围错误归为参数问题，与引擎返回坏页区分。
    return makeError(StatusCode::kInvalidArg, "invalid sync scan range");
  }
  // 覆盖终点必须落在请求边界之间，防止漏扫或扫描越界。
  if (!page.coveredEnd.valid() || page.coveredEnd < begin || page.coveredEnd > upperBound ||
      // 非空请求必须前进，完成标记也必须与实际终点一致。
      (begin < upperBound && page.coveredEnd == begin) || page.reachedUpperBound != (page.coveredEnd == upperBound)) {
    // 违反覆盖约定会使续扫停滞或提前结束，按数据损坏处理。
    return makeError(StatusCode::kDataCorruption, "invalid sync page coverage boundary");
  }
  // 借用页内前一条键做相邻比较，首条没有前驱。
  const ChunkId *previous = nullptr;
  // 对本页每条记录同时检查范围和顺序。
  for (const auto &meta : page.entries) {
    // 起点可取等，覆盖终点不可取等，否则下页会重复处理。
    if (begin.compareChunkId(meta.chunkId.data()) > 0 || page.coveredEnd.compareChunkId(meta.chunkId.data()) <= 0 ||
        // 相邻键必须严格递增，重复键也会破坏双路归并。
        (previous && compareSyncChunkIds(previous->data(), meta.chunkId.data()) >= 0)) {
      // 一旦发现越界、乱序或重复就拒绝整页。
      return makeError(StatusCode::kDataCorruption, "unordered, duplicate, or out-of-range sync page entry");
    }
    // 仅让通过检查的键成为下一轮比较基准。
    previous = &meta.chunkId;
  }
  // 合法空页也可通过，推进依据始终是覆盖终点。
  return Void{};
}

// 单页最多容纳二的二十二次方条元数据，达到上限时需另查下一键。
inline constexpr uint32_t kMaxChunkMetadataPageSize = 1u << 22;

// 按目标或链版本获取完整元数据，可通过包含式起点逐页读取。
struct GetAllChunkMetadataReq {
  // 分页时若给出非零目标号，还会核对它是否仍与链映射一致。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // If vChainId is not specified, then directly use the query result of targetId to ensure compatibility.
  // 指定链时优先按链解析，缺省则兼容按目标编号查找。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 可跳过公开服务状态和本地追平检查，仍要求目标实例存在。
  SERDE_STRUCT_FIELD(ignoreTargetState, false);
  // Zero requests all metadata and ignores begin.
  // 零表示全量读取并忽略起点，超过单页上限则返回参数错误。
  SERDE_STRUCT_FIELD(pageSize, uint32_t{});
  // Inclusive ID in the target's scan order. An empty ID starts the scan.
  // 分页从该键本身开始，直接使用上一响应给出的首个未返回键。
  SERDE_STRUCT_FIELD(begin, ChunkId{});
};
static_assert(serde::Serializable<GetAllChunkMetadataReq>);

// 列表和续页游标分离，调用者无需自行推导下一个键。
struct GetAllChunkMetadataRsp {
  // 只交付本页结果，多读的探测记录不放入列表。
  SERDE_STRUCT_FIELD(chunkMetaVec, ChunkMetaVector{});
  // 保存下一页首键，缺失表示扫描结束。
  SERDE_STRUCT_FIELD(nextBegin, std::optional<ChunkId>{});  // First unreturned ID, absent at EOF.
  // 服务端确实执行分页时置位，便于识别旧端的全量响应。
  SERDE_STRUCT_FIELD(paginated, false);
};
static_assert(serde::Serializable<GetAllChunkMetadataRsp>);

/* ListChunks */
// 同一列举入口可按块键或块时间索引查询。
struct ListChunksOp {
  // 按链版本定位本地副本，并将普通范围分组执行。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 时间查询仍从这里取得数量上限，但不使用键上下界。
  SERDE_STRUCT_FIELD(chunkIdRange, ChunkIdRange{});
  // If a timestamp range is specified, the chunk id range will no longer take effect.
  // The chunk metadata returned based on the timestamp range is guaranteed to be derived from the same snapshot, but it
  // is not necessarily the latest.
  // 选用时间索引时读取同一快照中的记录，可能滞后于当前数据。
  SERDE_STRUCT_FIELD(timestampRange, std::optional<TimestampRange>{});
};
static_assert(serde::Serializable<ListChunksOp>);

// 将多项列举合并发送，响应按原操作位置回填。
struct ListChunksReq {
  // 每项可分别选择键范围或时间范围。
  SERDE_STRUCT_FIELD(payloads, std::vector<ListChunksOp>{});
  // 关联本次批量列举的消息身份。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 保留客户端重发该批查询的轮次。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // 服务请求上下文从此取得列举调用者身份。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 批内共享的请求级特性掩码。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 传递本次列举的故障注入配置。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};
static_assert(serde::Serializable<ListChunksReq>);

// 每个范围独立返回条目和是否可能继续扫描的提示。
struct ListChunksResult {
  // 使用列表前应先确认该项已成功，空向量也可能对应错误。
  SERDE_STRUCT_FIELD(statusCode, Result<Void>{makeError(StorageClientCode::kNotInitialized)});
  // 保存投影后的块元数据，顺序沿用所选索引。
  SERDE_STRUCT_FIELD(chunkMetaVec, ChunkMetaVector{});
  // 按键查询多读一条判断，按时间查询只要取满就提示可能还有。
  SERDE_STRUCT_FIELD(moreChunksInRange, bool{});

 public:
  // 预分配响应槽位时尚无有效查询结果。
  ListChunksResult() = default;
  // 从错误码构造不带条目或后续提示的失败项。
  ListChunksResult(uint32_t statusCode)
      : ListChunksResult(makeError(statusCode), {}, false) {}
  // 保留底层查询错误，清空本项输出。
  ListChunksResult(folly::Unexpected<Status> &&status)
      : ListChunksResult(status, {}, false) {}
  // 一次接收状态、列表所有权和继续列举提示。
  ListChunksResult(Result<Void> statusCode, ChunkMetaVector chunkMetaVec, bool moreChunksInRange)
      // 移入完整状态，保留失败时的说明。
      : statusCode(std::move(statusCode)),
        // 转移列表避免再次复制其中的内联数据。
        chunkMetaVec(std::move(chunkMetaVec)),
        // 将续页提示与实际返回条数分开记录。
        moreChunksInRange(moreChunksInRange) {}
};
static_assert(serde::Serializable<ListChunksResult>);

// 按请求项返回多个范围的列举结果。
struct ListChunksRsp {
  // 同一目标的查询可合并执行，返回仍按原下标排列。
  SERDE_STRUCT_FIELD(results, std::vector<ListChunksResult>{});
};
static_assert(serde::Serializable<ListChunksRsp>);

/* mergeQueryChunks */
// 在同一服务节点上归并多条链的升序扫描结果。
struct MergeQueryChunksReq {
  // Distinct chains in tie-breaking order. Every chain must be local to this server.
  // 链号不能重复，同键时按这里的输入顺序保留各个来源。
  SERDE_STRUCT_FIELD(vChainIds, std::vector<VersionedChainId>{});
  // [begin, end), excluding the engine namespace, with one global result limit.
  // 所有来源共用不含引擎前缀的半开范围和一个总条数上限。
  SERDE_STRUCT_FIELD(chunkIdRange, ChunkIdRange{});
  // 标识一次跨链归并调用。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 记录客户端重新发起整次归并的轮次。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
  // 携带发起归并的用户身份。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 归并请求的特性由所有来源共享。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 注入状态属于本次调用，不为每条链单独建一份。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};
static_assert(serde::Serializable<MergeQueryChunksReq>);

// 归并后保留来源链，以区分不同来源的同名块。
struct MergeQueryChunk {
  // 服务端按引擎返回的前缀反查链号，未知前缀视作数据损坏。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 返回剥离物理前缀后的键及对应元数据。
  SERDE_STRUCT_FIELD(chunkMeta, ChunkMeta{});
};
static_assert(serde::Serializable<MergeQueryChunk>);

// 各来源共享路由快照，但不保证跨引擎的原子数据快照。
struct MergeQueryChunksRsp {
  // Ascending chunk ID order, retaining equal IDs in input-chain order. A limit
  // can split equal IDs, so last ID + '\0' is safe for pagination only if IDs
  // are unique across all sources. Sources do not share an atomic snapshot.
  // 总上限可截断同键组，跨链存在同键时只按末键推进可能漏项。
  SERDE_STRUCT_FIELD(chunks, std::vector<MergeQueryChunk>{});
};
static_assert(serde::Serializable<MergeQueryChunksRsp>);

/* batchCopy */
// 复制源描述一个带预期版本的块内字节区间。
struct SourceChunk {
  // 远程读取按源链路由，独立于目的链。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 指定从源目标读取哪个块。
  SERDE_STRUCT_FIELD(chunkId, ChunkId{});
  // 批读后比对提交版本，不符返回 kChunkVersionChanged，缺块按版本零比对，通过后整段补零。
  SERDE_STRUCT_FIELD(chunkVer, ChunkVer{});
  // 源区间在该块内的起始字节位置。
  SERDE_STRUCT_FIELD(offset, uint32_t{});
  // 规定为该段预留的字节数，远程短读时剩余部分补零并计入校验。
  SERDE_STRUCT_FIELD(length, uint32_t{});

 public:
  // 默认源区间长度为零，复制入口拒绝总长度为零的请求。
  SourceChunk() = default;
  // 将来源、版本和范围绑定，防止读取后丢失比对依据。
  SourceChunk(ChainId chainId, ChunkId chunkId, ChunkVer chunkVer, uint32_t offset, uint32_t length)
      // 保存远程读取要选择的链。
      : chainId(chainId),
        // 保留源键副本供异步读取使用。
        chunkId(chunkId),
        // 保存期望版本用于读取完成后的检查。
        chunkVer(chunkVer),
        // 记录相对于源块开头的位置。
        offset(offset),
        // 保存该段在拼接结果中占用的长度。
        length(length) {}
};
static_assert(serde::Serializable<SourceChunk>);

// 将有序源片段组合为从目标块偏移零开始的一次写入。
struct CopyIO {
  // 所有源段总长度不能超过此目标容量。
  SERDE_STRUCT_FIELD(chunkSize, uint32_t{});
  // 指定目标链版本和最终写入的块键。
  SERDE_STRUCT_FIELD(key, GlobalKey{});
  // 持有目标块锁时批读源段，按向量顺序拼接并合并校验值，源端限流时把错误交回复制方退避。
  SERDE_STRUCT_FIELD(sourceChunks, std::vector<SourceChunk>{});
  // 目标写入沿用此通道进行可靠更新。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 复制操作重发时传给派生的更新请求。
  SERDE_STRUCT_FIELD(retryCount, uint32_t{});
};

// 服务端批量复制的外层请求，源数据由服务端另行读取。
struct BatchCopyReq {
  // 每项分别指定目标块和对应的来源序列。
  SERDE_STRUCT_FIELD(payloads, std::vector<CopyIO>{});
  // 复制产生的前台读取可使用这里的用户身份。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
  // 传入每次目的块写入的公共特性。
  SERDE_STRUCT_FIELD(featureFlags, uint32_t{});
  // 请求上下文在解析复制目标时可消费注入计数。
  SERDE_STRUCT_FIELD(debugFlags, DebugFlags{});
};

// 将每次目的块更新的结果交回复制调用者。
struct BatchCopyRsp {
  // 成功长度对应拼接总字节数，源版本变化等错误由对应项报告。
  SERDE_STRUCT_FIELD(results, std::vector<IOResult>());
};

// 启动重同步时协商获取目标元数据的传输方式。
struct SyncStartReq {
  // 指明正在同步的链及其路由版本。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 有效票据配合支持的连接可改用远端拉取元数据。
  SERDE_STRUCT_FIELD(rdmaPull, net::RDMAPullRequest{});
  // 允许发送端在拉取路径上选择压缩，实际算法由响应告知。
  SERDE_STRUCT_FIELD(acceptCompressedRdmaPull, false);
};
static_assert(serde::Serializable<SyncStartReq>);

// 分页重同步在每次取页时重新验证目标身份和状态。
struct SyncScanReq {
  // 扫描前后必须仍对应请求中的链版本。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 固定预期副本，防止同链换目标后继续使用原游标。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 本页包含的起始位置，默认从起始哨兵开始。
  SERDE_STRUCT_FIELD(begin, SyncChunkBoundary{});
  // 限定本轮扫描的排他终点，默认覆盖到整个命名空间末尾。
  SERDE_STRUCT_FIELD(upperBound, SyncChunkBoundary::end());
  // 限制已提交记录数，零会被拒绝，写入中的记录可额外出现。
  SERDE_STRUCT_FIELD(maxCommitted, uint32_t{1u << 20});
};
static_assert(serde::Serializable<SyncScanReq>);

// 指明同步启动响应中拉取载荷的实际压缩方式。
enum class SyncStartCompression : uint8_t {
  // 直接按未压缩字节解析元数据。
  NONE = 0,
  // 接收端需先解压再反序列化元数据。
  ZSTD = 1,
};

// 同步启动结果可通过响应本身或拉取通道交付元数据。
struct TargetSyncInfo {
  // 普通响应直接持有块列表。
  SERDE_STRUCT_FIELD(metas, ChunkMetaVector{});
  // 使用拉取传输时由接收端凭此结果完成票据。
  SERDE_STRUCT_FIELD(rdmaPull, net::RDMAPullResult{});
  // 仅描述拉取载荷，缺省无需解压。
  SERDE_STRUCT_FIELD(rdmaPullCompression, SyncStartCompression::NONE);
  // 压缩时给出还原后的字节数，供接收端核对输出。
  SERDE_STRUCT_FIELD(rdmaPullUncompressedBytes, uint64_t{});
};
static_assert(serde::Serializable<TargetSyncInfo>);

// 重同步方完成数据对齐后通知接收端切换本地状态。
struct SyncDoneReq {
  // 接收端按指定版本查找目标，避免对已变化的链误报完成。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
};
static_assert(serde::Serializable<SyncDoneReq>);

// 目标映射成功标为已追平后才返回此响应。
struct SyncDoneRsp {
  // 成功时长度为零，目标查找或状态更新错误由 RPC 层返回。
  SERDE_STRUCT_FIELD(result, IOResult{});
};
static_assert(serde::Serializable<SyncDoneRsp>);

// 查询本节点各存储路径的容量和目标分布。
struct SpaceInfoReq {
  // 关联发起空间查询的消息。
  SERDE_STRUCT_FIELD(tag, MessageTag{});
  // 为真时即使缓存未过期也重新查询文件系统和引擎。
  SERDE_STRUCT_FIELD(force, bool{});
};
static_assert(serde::Serializable<SpaceInfoReq>);

// 单个磁盘路径的空间快照，空闲量和可用量采用不同口径。
struct SpaceInfo {
  // 存储目标目录的父路径，按此归集同盘目标。
  SERDE_STRUCT_FIELD(path, std::string{});
  // 文件系统报告的总容量，单位为字节。
  SERDE_STRUCT_FIELD(capacity, uint64_t{});
  // 将引擎预留字节加回文件系统空闲量。
  SERDE_STRUCT_FIELD(free, uint64_t{});
  // 文件系统直接报告的可用字节数，不加引擎预留量。
  SERDE_STRUCT_FIELD(available, uint64_t{});
  // 从目标映射快照中按父目录聚合出的目标编号。
  SERDE_STRUCT_FIELD(targetIds, std::vector<hf3fs::flat::TargetId>{});
  // 从该盘设备信息读取的厂商名称。
  SERDE_STRUCT_FIELD(manufacturer, std::string{});
  // 与该磁盘索引对应的固件信息。
  SERDE_STRUCT_FIELD(firmware, std::string{});
  // 用于区分磁盘介质，尚未识别时保持未知。
  SERDE_STRUCT_FIELD(mediaType, DiskMediaType::UNKNOWN);
  // 服务端按当前磁盘限流快照补入命中规则的零基下标。
  SERDE_STRUCT_FIELD(qosRuleIndex, std::optional<uint32_t>{});  // Zero-based index in disk_rules.
};
static_assert(serde::Serializable<SpaceInfo>);

// 空间查询成功后按配置的磁盘顺序交付快照。
struct SpaceInfoRsp {
  // 向量下标对应磁盘索引，服务端据此匹配限流规则。
  SERDE_STRUCT_FIELD(spaceInfos, std::vector<SpaceInfo>{});
};
static_assert(serde::Serializable<SpaceInfoRsp>);

// 请求在指定磁盘创建本地目标，同链操作在目标锁内检查既有映射。
struct CreateTargetReq {
  // 目标编号用于拼接目录名，同链已存在其他编号时会拒绝创建。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 选择配置中的磁盘根路径和对应引擎。
  SERDE_STRUCT_FIELD(diskIndex, uint32_t{});
  // Retain the file and chunk size fields for wire compatibility with older peers.
  // 保留旧端识别的物理文件数，新建引擎目标不靠它决定布局。
  SERDE_STRUCT_FIELD(physicalFileCount, 256u);
  // 兼容旧协议的容量档位列表，新目标配置不从此列表分配。
  SERDE_STRUCT_FIELD(chunkSizeList, (std::vector<Size>{512_KB, 1_MB, 2_MB, 4_MB, 16_MB, 64_MB}));
  // 允许复用时仍需核对内存中已有目标的磁盘目录确实存在。
  SERDE_STRUCT_FIELD(allowExistingTarget, true);
  // 指定目标归属链，创建时也用作初始引擎编号。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 兼容旧扩容请求，开启后缺少既有目标会直接失败。
  SERDE_STRUCT_FIELD(addChunkSize, false);
  // New servers always create chunk-engine targets. Older servers need this flag.
  // 提示旧端选择块引擎，当前服务端始终创建引擎目标。
  SERDE_STRUCT_FIELD(useNewChunkEngine, true);
  // 磁盘用量达到此比例时触发空间检查，已有目标也可更新此值。
  SERDE_STRUCT_FIELD(maxDiskSpaceUsageRatio, 1.0);
  // 管理调用携带的用户信息，调用者身份另行认证。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
};

// 创建或复用成功时只需确认操作完成。
struct CreateTargetRsp {
  // 空载荷不携带新目标对象，创建失败由外层状态报告。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 请求让本地目标下线，保留目标记录供后续管理。
struct OfflineTargetReq {
  // 未提供链编号时直接按此目标号查找。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 允许下线同时承担链头和链尾的最后在线目标。
  SERDE_STRUCT_FIELD(force, false);
  // If vChainId is not specified, then directly use the query result of targetId to ensure compatibility.
  // 指定链编号时优先按链版本解析实际下线对象。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 管理请求保留用户字段，不能单凭此字段认定权限。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
};

// 目标映射完成下线操作后返回成功响应。
struct OfflineTargetRsp {
  // 空响应不代表旧请求已经释放所有目标引用。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 先检查目标下线原因和引用，再删除本地存储及映射。
struct RemoveTargetReq {
  // 按编号定位需要移除的目标和其磁盘路径。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 仅放宽仍属于某条链的限制，不能绕过下线原因或在用检查。
  SERDE_STRUCT_FIELD(force, false);
  // 移除操作的声明用户与管理身份认证分开处理。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
};

// 存储删除和目标映射移除均成功后才交付响应。
struct RemoveTargetRsp {
  // 成功没有额外数据，失败原因沿外层结果返回。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 保留禁用请求结构，当前存储服务未注册对应方法。
struct DisableTargetReq {
  // 标识协议中拟禁用的目标。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 预留强制选项，不能据此推断现有下线入口的检查行为。
  SERDE_STRUCT_FIELD(force, false);
};

// 与保留的禁用请求配套的响应类型。
struct DisableTargetRsp {
  // 预留无业务载荷的成功表示。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 请求重新启用目标，可同时要求迁移至指定链。
struct EnableTargetReq {
  // 启用过程中反复按该编号获取最新快照，避免沿用过期状态。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 指定时在状态恢复后还需核实实际归属链，否则返回目标状态错误。
  SERDE_STRUCT_FIELD(moveToChainId, std::optional<ChainId>{});
  // 携带管理请求的用户信息，准入不直接采用其声明编号。
  SERDE_STRUCT_FIELD(userInfo, flat::UserInfo{});
};

// 本地状态、公开状态策略及持久化时间均符合要求后确认启用。
struct EnableTargetRsp {
  // 等待条件超时会返回错误，成功响应本身无需附加字段。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 查询指定链的本地目标，可附带一个具体块键获取详细元数据。
struct QueryChunkReq {
  // 查询入口以零版本按链号解析目标。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 空键只查询目标信息，非空且目标已加载时才读取块元数据。
  SERDE_STRUCT_FIELD(chunkId, ChunkId{});
};

// 转发和重同步使用的下一跳，关联节点通信信息与目标状态。
struct Successor {
  // 从节点首个服务组提取可供网络层选择的端点。
  SERDE_STRUCT_FIELD(nodeInfo, flat::NodeInfo{});
  // 指定链上后继副本，可处于服务中或同步中。
  SERDE_STRUCT_FIELD(targetInfo, flat::TargetInfo{});
};

// 路由快照中一个可服务或同步中副本的地址记录。
struct ReplicaAddress {
  // 即使暂时缺少节点地址也保留副本目标编号。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 反映管理端公布的状态，构造地址表时据此筛选成员。
  SERDE_STRUCT_FIELD(publicState, flat::PublicTargetState::INVALID);
  // 首个服务组的第一个端点，兼容只读取单地址的调用方。
  SERDE_STRUCT_FIELD(address, net::Address{});
  // 保存同组全部端点，节点或服务信息不全时可能为空。
  SERDE_STRUCT_FIELD(addresses, std::vector<net::Address>{});
  // 找到可用端点后填入其所属节点编号。
  SERDE_STRUCT_FIELD(nodeId, flat::NodeId{});
};

// 在同一引擎中隔离不同目标的物理键空间。
STRONG_TYPEDEF(uint32_t, PrefixId);

// 目标快照只需引用本地执行对象，具体磁盘操作由存储层实现。
class StorageTarget;
// 目标映射在写锁内修改副本并原子发布，请求可继续持有旧快照中的路由和实例。
struct Target {
  // 强引用维持已加载实例，切换到离线时从新映射解除。
  std::shared_ptr<StorageTarget> storageTarget;
  // 弱引用跟踪旧实例生存标记，尚未过期时禁止重载或移除。
  std::weak_ptr<bool> weakStorageTarget;
  // The chain membership at vChainId. Null while the target is in no chain.
  // 共享当前版本的不可变成员表，脱离链时可为空。
  std::shared_ptr<const ChainRouting> chainRouting;
  // The mgmtd OFFLINE decision survives same-chain reload to fence delayed peer updates.
  // 保留管理端判定离线的链版本，阻止延迟转发恢复旧路由。
  VersionedChainId offlineChainVersion{};
  // 本地目标映射的唯一查找编号。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 指向目标目录，用于离线后的重新加载及移除。
  SERDE_STRUCT_FIELD(path, Path{});
  // 磁盘故障导致的离线不能由常规自动重载恢复。
  SERDE_STRUCT_FIELD(diskError, false);
  // 表示磁盘空间告急，与拒绝新建的阈值分开维护。
  SERDE_STRUCT_FIELD(lowSpace, false);
  // 空间策略要求停止创建新块，独立于已有块的寻址。
  SERDE_STRUCT_FIELD(rejectCreateChunk, false);
  // 链头负责接收客户端写入并选择去重策略。
  SERDE_STRUCT_FIELD(isHead, false);
  // 链尾标记与链头同时成立时，下线需显式强制。
  SERDE_STRUCT_FIELD(isTail, false);
  // 当前生效的链成员版本，离开链时可清空。
  SERDE_STRUCT_FIELD(vChainId, VersionedChainId{});
  // 本地装载和追平进度由存储节点维护。
  SERDE_STRUCT_FIELD(localState, flat::LocalTargetState::INVALID);
  // 管理端公布的副本状态，可能与本地状态暂时不同。
  SERDE_STRUCT_FIELD(publicState, flat::PublicTargetState::INVALID);
  // 保存下一跳副本，缺失时地址查询返回无后继。
  SERDE_STRUCT_FIELD(successor, std::optional<Successor>{});
  // 用于选择本地块引擎及对应磁盘限流额度。
  SERDE_STRUCT_FIELD(diskIndex, uint32_t{});
  // 本地配置记录的归属链，即使当前没有活动路由也可保留。
  SERDE_STRUCT_FIELD(chainId, ChainId{});
  // 显式下线请求阻止周期检查自动重新加载目标。
  SERDE_STRUCT_FIELD(offlineUponUserRequest, false);
  // 标明该目标使用块引擎的存储布局。
  SERDE_STRUCT_FIELD(useChunkEngine, false);
  // 服务停止引发的离线也排除在自动恢复之外。
  SERDE_STRUCT_FIELD(offlineCausedByStop, false);
  // 保存链上服务中及同步中副本的地址，随路由更新重建。
  SERDE_STRUCT_FIELD(chainAddresses, std::vector<ReplicaAddress>{});
  // prefix for chunk engine.
  // for older versions of the target, use the chain ID as the prefix; for newer versions of the target, the assigned
  // engine ID will be used as the prefix.
  // 访问引擎时拼到逻辑键前，旧目标使用链号，新目标可用分配的引擎号。
  SERDE_STRUCT_FIELD(prefixId, PrefixId{});
  // 保存最近一次副本校验时间，与单块访问时间无关。
  SERDE_STRUCT_FIELD(lastVerifyTimestamp, UtcTime{});
  // 禁用会使目标下线并阻止自动重新加载。
  SERDE_STRUCT_FIELD(disabled, false);
  // 仅当路由携带更新的禁用时间时才覆盖本地禁用决定。
  SERDE_STRUCT_FIELD(disabledTimestamp, UtcTime{});
  // 管理端已持久化的时间需追上本地变更，启用才可确认。
  SERDE_STRUCT_FIELD(disabledPersistTimestamp, UtcTime{});
  // 暂存重新启用时要求迁入的链，供后续重载处理。
  SERDE_STRUCT_FIELD(moveToChainId, std::optional<ChainId>{});

 public:
  // All endpoints of the successor node; the net layer picks a healthy one and
  // fails over between them.
  // 从后继首个服务组取地址列表，缺少后继和缺少地址分别报错。
  Result<net::AddressList> getSuccessorAddrs() const;

  // 只检查本地是否追平，公开状态由具体请求另行判断。
  bool upToDate() const { return localState == flat::LocalTargetState::UPTODATE; }

  // 任一种长期离线原因都会阻止自动重载，移除入口也检查此条件。
  bool unrecoverableOffline() const { return diskError || offlineUponUserRequest || offlineCausedByStop || disabled; }
};
// 共享只读快照可跨协程等待持有，等待后仍须重新验证当前映射。
using TargetPtr = std::shared_ptr<const Target>;

// 同时返回目标信息和独立的块元数据查询结果。
struct QueryChunkRsp {
  // 返回前清除本地实例强弱引用，避免延长磁盘对象寿命。
  SERDE_STRUCT_FIELD(target, Target{});
  // 未加载目标或未提供键时保留参数错误，实际查询可返回缺块状态。
  SERDE_STRUCT_FIELD(meta, Result<ChunkMetadata>{makeError(StatusCode::kInvalidArg)});
};

// 按一次目标映射快照列举节点上的所有目标。
struct QueryTargetsReq {
  // 请求不带筛选条件。
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// 目标查询按快照复制状态，响应不持有本地存储实例。
struct QueryTargetsRsp {
  // 每个条目对应快照中的一个目标，返回前已清除实例引用。
  SERDE_STRUCT_FIELD(targets, std::vector<Target>{});
};

// 服务入口在协程执行期间传递请求身份、注入进度和调用上下文。
struct ServiceRequestContext {
  // 借用请求类型名，调用方需保证字符串在使用期间有效。
  const std::string_view requestType = "dummyReq";
  // 固定请求标识供作业记录最近写入者及请求号。
  const MessageTag tag{};
  // 保留本次进入服务端时的重试轮次。
  const uint32_t retryCount{};
  // 复制用户身份供后续限流与作业处理使用。
  const flat::UserInfo userInfo{};
  // 注入计数在检查时递减，因此该成员可修改。
  DebugFlags debugFlags{};
  // 借用当前 RPC 上下文，内部调用可能为空，使用前需检查。
  serde::CallContext *callContext{};
};

// 按块记录一次更新在本地、后继和提交阶段得到的不同结果。
struct StorageEventTrace {
  // 区分不同集群中可能重复的节点与目标编号。
  SERDE_STRUCT_FIELD(clusterId, String{});
  // 标记实际处理该跳更新的节点。
  SERDE_STRUCT_FIELD(nodeId, NodeId{});
  // 对应本跳持有块锁的本地目标。
  SERDE_STRUCT_FIELD(targetId, TargetId{});
  // 保存进入更新流程时的请求信息。
  SERDE_STRUCT_FIELD(updateReq, UpdateReq{});
  // 记录本地生成更新版本后的结果，尚不能据此判断已提交。
  SERDE_STRUCT_FIELD(updateRes, IOResult{});
  // 保存后继返回状态，便于区分转发与本地提交失败。
  SERDE_STRUCT_FIELD(forwardRes, IOResult{});
  // 记录转发结束后实际采用的提交参数。
  SERDE_STRUCT_FIELD(commitIO, CommitIO{});
  // 保存最终提交作业结果，供核对版本和执行状态。
  SERDE_STRUCT_FIELD(commitRes, IOResult{});
  // 串联同一批次中其他块的独立记录。
  SERDE_STRUCT_FIELD(next, std::shared_ptr<StorageEventTrace>{});
};

// 从内嵌首项开始沿所有权指针遍历，循环变量仅借用当前节点。
#define LIST_FOREACH(item, head) for (auto item = &(head); item != nullptr; item = item->next.get())
// 两条链须等长，任一提前结束会触发诊断，调用方不能依赖自动截短。
#define LIST_FOREACH_ZIP(item_a, head_a, item_b, head_b)                                                      \
  for (auto [item_a, item_b] = std::make_tuple(&(head_a), &(head_b)); item_a != nullptr || item_b != nullptr; \
       item_a = item_a->next.get(), item_b = item_b->next.get())                                              \
    if (UNLIKELY(item_a == nullptr || item_b == nullptr)) {                                                   \
      XLOGF(DFATAL, "impossible foreach! {} {}", fmt::ptr(item_a), fmt::ptr(item_b));                         \
    } else

// 同步推进三条等长链以按位置关联操作、上下文和结果，长度错位会触发诊断。
#define LIST_FOREACH_ZIP_3(item_a, head_a, item_b, head_b, item_c, head_c)                                  \
  for (auto [item_a, item_b, item_c] = std::make_tuple(&(head_a), &(head_b), &(head_c));                    \
       item_a != nullptr || item_b != nullptr || item_c != nullptr;                                         \
       item_a = item_a->next.get(), item_b = item_b->next.get(), item_c = item_c->next.get())               \
    if (UNLIKELY(item_a == nullptr || item_b == nullptr || item_c == nullptr)) {                            \
      XLOGF(DFATAL, "impossible foreach! {} {} {} ", fmt::ptr(item_a), fmt::ptr(item_b), fmt::ptr(item_c)); \
    } else

// Copy one batch node without cloning its successor chain. The destination's next is unchanged.
// 仅复制当前批次节点的字段，供单项作业和事件快照独立持有。
template <serde::SerdeType T>
inline void copyExceptNext(T &target, const T &source) {
  // 用反射枚举协议成员，避免逐项复制时遗漏后续新增字段。
  refl::Helper::iterate<T>([&](auto type) {
    // 编译期排除后继指针，保留目标原有链结构。
    if constexpr (type.name != "next") {
      // 复制对应成员的值，避免顺带克隆整条剩余链。
      target.*(type.getter) = source.*(type.getter);
    }
  });
}

// 通过调用者维护的尾指针追加节点，首项直接存放在给定对象内。
template <class T>
inline void list_concat(T &head, T *&tail, auto &&item) {
  // 空尾指针表示尚未写入首项。
  if (tail == nullptr) {
    // 首次追加直接接管输入，调用方应传入单节点以保持尾指针正确。
    head = std::forward<T>(item);
    // 将外部尾指针指向内嵌首项，后续可直接接续。
    tail = &head;
  } else {
    // 由原尾节点持有新节点，输入已有的后继随之转移。
    tail->next = std::make_unique<T>(std::forward<T>(item));
    // 遍历刚接入的部分，把尾指针推进到真正的末项。
    LIST_FOREACH(item, *tail->next) { tail = item; }
  }
}

// 按输入链长度构造同形失败结果，可指定接收错误的成员指针。
template <class R = IOResult, auto F = &R::lengthInfo>
inline R list_make_error(const auto &inputs, folly::Unexpected<Status> &&error) {
  // 没有后继时直接构造单项，省去拼链过程。
  if (inputs.next == nullptr) {
    // 其余字段保持结果类型的默认值。
    R output;
    // 单项只消费一次错误，直接移入指定状态字段。
    output.*F = std::move(error);
    // 返回不带后继的失败结果。
    return output;
  }

  // 预留多项结果的内嵌表头。
  R outputs;
  // 首次追加前尚无可连接的尾节点。
  R *tail = nullptr;
  // 每个输入位置都生成一项失败，保持上下游按位置配对。
  LIST_FOREACH(input, inputs) {
    // 新建独立节点，避免继承其他结果的后继。
    R item{};
    // 复制同一错误，后续输入项还需要使用它。
    item.*F = error;
    // 转移当前结果并同步更新尾指针。
    list_concat(outputs, tail, std::move(item));
  }
  // 交回与原请求等长的结果链。
  return outputs;
}

// Returns the first real error in a batch result. A kAbortedByBatch result only says that a
// sibling operation failed, so it must not hide the sibling's status code. Returns nullptr
// when every result succeeded.
// 查找能解释整批失败的首个具体错误，返回指针借用结果链存储。
inline const Status *findBatchError(const IOResult &results) {
  // 尚无错误时保留空指针，兼作全部成功的返回值。
  const Status *firstError = nullptr;
  // 依次查看各项，不能只依据批头的连带中止状态。
  LIST_FOREACH(result, results) {
    // 有长度值即表示本项成功，零长度也有效。
    if (result->lengthInfo.hasValue()) {
      // 跳过成功项继续定位失败来源。
      continue;
    }
    // 仅保留最先出现的错误作为兜底。
    if (firstError == nullptr) {
      // 借用错误对象，调用者须在结果释放或改写前使用。
      firstError = &result->lengthInfo.error();
    }
    // 连带中止只表示其他项失败，需继续寻找真正原因。
    if (result->lengthInfo.error().code() != StorageCode::kAbortedByBatch) {
      // 首个具体错误可直接用于转发重试判断和状态上报。
      return &result->lengthInfo.error();
    }
  }
  // 若全是连带中止则返回首个错误，若全成功则返回空指针。
  return firstError;
}

// 统计含首项在内的链长，可靠更新据此核对缓存和请求是否匹配。
inline size_t list_length(const auto &head) {
  // 从零开始以便按实际经过的节点计数。
  size_t len = 0;
  // 沿后继访问每个节点一次，不改动输入链。
  LIST_FOREACH(item, head) { ++len; }
  // 内嵌首项始终存在，因此有效链长度至少为一。
  return len;
}

// 检查整批经指定函数提取的属性是否一致，例如是否全部失败。
inline bool list_all_same(const auto &inputs, auto &&func) {
  // 用首项属性作基准，后面遍历仍会再次访问首项。
  auto first = func(inputs);
  // 逐项核对，调用方提供的取值函数应能重复执行。
  LIST_FOREACH(item, inputs) {
    // 只比较选出的属性，不要求所有结果字段相同。
    auto value = func(*item);
    // 任一差异即可证明整批不满足一致性约束。
    if (UNLIKELY(value != first)) {
      // 立即报告不一致，供提交或转发路径诊断混合状态。
      return false;
    }
  }
  // 所有节点与首项一致，包括只有首项的情况。
  return true;
}

// Chunk engine disk/chunk-size level usage info, for webui visualization.
struct ChunkEngineUsageBySize {
  SERDE_STRUCT_FIELD(chunkSize, uint64_t{});
  SERDE_STRUCT_FIELD(positionCount, uint64_t{});
  SERDE_STRUCT_FIELD(allocatedSize, uint64_t{});
  SERDE_STRUCT_FIELD(reservedSize, uint64_t{});
  SERDE_STRUCT_FIELD(fullGroups, uint64_t{});
  SERDE_STRUCT_FIELD(activeGroups, uint64_t{});
  SERDE_STRUCT_FIELD(emptyGroups, uint64_t{});
};
static_assert(serde::Serializable<ChunkEngineUsageBySize>);

struct ChunkEngineUsagePerDisk {
  SERDE_STRUCT_FIELD(diskIndex, uint32_t{});
  SERDE_STRUCT_FIELD(diskPath, std::string{});
  SERDE_STRUCT_FIELD(usageBySize, std::vector<ChunkEngineUsageBySize>{});
  // At least one local target on this disk has been offlined with Target::diskError.
  SERDE_STRUCT_FIELD(diskError, false);
};
static_assert(serde::Serializable<ChunkEngineUsagePerDisk>);

struct ChunkEngineUsageReq {
  SERDE_STRUCT_FIELD(dummy, Void{});
};
static_assert(serde::Serializable<ChunkEngineUsageReq>);

struct ChunkEngineUsageRsp {
  SERDE_STRUCT_FIELD(disks, std::vector<ChunkEngineUsagePerDisk>{});
};
static_assert(serde::Serializable<ChunkEngineUsageRsp>);

}  // namespace hf3fs::storage

namespace hf3fs::serde {

// 为副本更新定制 RPC 准入身份，保留原始请求用户信息。
template <>
struct RequestUserInfo<storage::UpdateReq> {
  // 允许通用请求身份提取器进入此特化。
  static constexpr bool kSupported = true;
  // 借用请求中的实际用户字段，生命周期随请求结束。
  static const flat::UserInfo *get(const storage::UpdateReq &req) { return &req.userInfo; }
  // 准入计费使用固定内部编号，不随原始写入者变化。
  static uint32_t getUid(const storage::UpdateReq &, const flat::UserInfo &) {
    // Ordinary replication and resync share UID 3 for RPC admission.
    // 普通复制和重同步都归到内部用户三。
    return storage::kResyncWorkerUid.toUnderType();
  }
};

// Copy is an administrative operation that can issue a foreground read under its UID.
// Target administration authenticates its caller separately from the claimed UID.
// 复制与目标管理走独立认证路径，不能直接采信请求里声明的用户。
template <class Request>
  requires(std::is_same_v<Request, storage::BatchCopyReq> || std::is_same_v<Request, storage::CreateTargetReq> ||
           std::is_same_v<Request, storage::OfflineTargetReq> || std::is_same_v<Request, storage::RemoveTargetReq> ||
           std::is_same_v<Request, storage::EnableTargetReq>)
struct RequestUserInfo<Request> {
  // 关闭这些请求的通用用户字段提取。
  static constexpr bool kSupported = false;
  // 返回空指针，避免把声明身份传给默认准入路径。
  static const flat::UserInfo *get(const Request &) { return nullptr; }
};

}  // namespace hf3fs::serde

// 为字节向量区分二进制表编码和 RPC JSON 的完整正文编码。
template <>
struct ::hf3fs::serde::SerdeMethod<hf3fs::storage::UInt8Vector> {
  // 以 Base64 传输完整字节，区别于仅含长度的展示文本。
  static void serializeRpcJson(const hf3fs::storage::UInt8Vector &o, Out<JsonObject> &out);
  // 仅当字符串解析和解码都成功时才替换原向量。
  static Result<Void> deserializeRpcJson(hf3fs::storage::UInt8Vector &o, In<JsonObject> &in);

  // 在二进制表中保留向量长度及连续字节。
  static void serialize(const hf3fs::storage::UInt8Vector &o, auto &out) {
    // 编译期限制此实现只接收二进制输出器。
    static_assert(requires { typename std::decay_t<decltype(out)>::is_binary_out; });

    // 记录表起点，结束时用于补全表边界。
    auto start = out.tableBegin(false);
    // 复用向量编码写入元素数量和正文。
    serde::serialize(o.data, out);
    // 封闭当前表，使接收端可先限定字段读取范围。
    out.tableEnd(start);
  }

  // 从受表边界限制的输入中一次复制连续字节。
  static Result<Void> deserialize(hf3fs::storage::UInt8Vector &o, auto &in) {
    // 二进制读取依赖输入器提供表解析和剩余字节视图。
    static_assert(requires { typename std::decay_t<decltype(in)>::is_binary_in; });

    // 先取得当前表的受限视图，避免读取相邻字段。
    auto table = in.parseTable();
    // 表头无效时直接记录错误并返回。
    RETURN_AND_LOG_ON_ERROR(table);

    // 使用变长整数接收声明的向量元素数量。
    Varint64 size;
    // 长度编码不完整时停止，目标向量尚未调整。
    RETURN_AND_LOG_ON_ERROR(serde::deserialize(size, *table));
    // 分配前核对剩余字节数，不能让声明长度越过表尾。
    if (UNLIKELY(size > table->str().size())) {
      // 报告声明长度和实际剩余量，便于定位截断输入。
      return makeError(StatusCode::kSerdeInsufficientLength,
                       fmt::format("uint8 vector short {} > {}", size, table->str().size()));
    }

    // 通过边界检查后才调整目标大小，空输入会清除旧内容。
    o.data.resize(size);
    // 空向量无需取得有效的数据指针。
    if (size != 0) {
      // 一次复制正文，结果不再依赖 RPC 输入存储。
      std::memcpy(o.data.data(), table->str().data(), size);
      // 推进表内游标，标记这些字节已被消费。
      table->str().remove_prefix(size);
    }
    // 长度和正文均解析完成后返回成功。
    return Void{};
  }
};

// 内联块以字符串方式存储原始数据，按输出场景选择展示或完整传输。
template <>
struct ::hf3fs::serde::SerdeMethod<hf3fs::storage::InlineData> {
  // 通过 RPC JSON 输出可还原的内联正文。
  static void serializeRpcJson(const hf3fs::storage::InlineData &o, Out<JsonObject> &out);
  // 接收 Base64 字符串，失败时向上层返回解码状态。
  static Result<Void> deserializeRpcJson(hf3fs::storage::InlineData &o, In<JsonObject> &in);

  // 常规编码复用底层字符串的长度和数据布局。
  static auto serialize(const hf3fs::storage::InlineData &o, auto &out) {
    // 以只读基类引用交给字符串序列化器，避免再次匹配当前特化。
    return serde::serialize(static_cast<const std::string &>(o), out);
  }

  // 将输入直接读进内联数据的字符串存储。
  static auto deserialize(hf3fs::storage::InlineData &o, auto &in) {
    // 转为可写基类引用并透传字符串解码结果。
    return serde::deserialize(static_cast<std::string &>(o), in);
  }

  // 可读输出只描述内联内容是否存在及其长度。
  static std::string serdeToReadable(const hf3fs::storage::InlineData &inlineData) {
    // 空字符串表示没有可展示的内联正文。
    if (inlineData.empty()) {
      // 输出缺省标记，不暴露原始内容。
      return std::string{"none"};
    } else {
      // 非空时仅显示字节数，不能据此重建块。
      return fmt::format("data({})", inlineData.length());
    }
  };
};

// 在类型判定中排除标签到普通字符串的自动转换，保留专用编解码。
template <>
struct std::is_convertible<hf3fs::storage::ETag, std::string> {
  // 让依赖该类型特征的分派跳过普通字符串转换路径。
  static constexpr bool value = false;
};

// 标签在二进制协议中保留原始字节，可读形式使用十六进制。
template <>
struct ::hf3fs::serde::SerdeMethod<hf3fs::storage::ETag> {
  // 按底层字符串编码，不额外写入十六进制文本。
  static auto serialize(const hf3fs::storage::ETag &o, auto &out) {
    // 借用标签存储，保留其中的非文本字节。
    return serde::serialize(static_cast<const std::string &>(o), out);
  }

  // 直接填充标签的内部字符串并保留解码状态。
  static auto deserialize(hf3fs::storage::ETag &o, auto &in) {
    // 通过可写引用避免生成中间标签副本。
    return serde::deserialize(static_cast<std::string &>(o), in);
  }

  // 生成每字节两位的标签文本，便于比较不可打印内容。
  static std::string serdeToReadable(const hf3fs::storage::ETag &etag) {
    // 统一输出大写数字并保留前导零。
    return hf3fs::toHexString(etag.inner);  // uppercase, two digits per byte
  };

  // 将可读标签按两字符一组还原至独立的字节串。
  static Result<hf3fs::storage::ETag> serdeFromReadable(std::string_view s) {
    // 先在局部对象中累积，失败时不交付部分标签。
    hf3fs::storage::ETag etag;
    // 奇数长度无法划分完整字节对，直接返回参数错误。
    if (s.size() % 2 != 0) return makeError(StatusCode::kInvalidArg, "");
    // 每轮固定前进两位，空输入自然得到空标签。
    for (size_t idx = 0; idx < s.size(); idx += 2) {
      // 单组解析值须容纳在一个无符号字节内。
      uint8_t val;
      // 限定本轮最多读取两个十六进制字符。
      auto [ptr, ec] = std::from_chars(&s[idx], &s[idx + 2], val, 16);
      // 此处只检查错误码，未核实返回指针是否消耗了整组字符。
      if (ec == std::errc()) {
        // 将解析出的原始字节追加到标签尾部。
        etag.push_back(val);
      } else {
        // 数字转换报错时放弃整份标签。
        return makeError(StatusCode::kInvalidArg);
      }
    }
    // 返回累计的二进制标签供条件更新使用。
    return etag;
  }
};

// 使批量查询可按链和版本共同分组。
template <>
struct ::std::hash<hf3fs::storage::VersionedChainId> {
  // 将两个编号组合成同一个整数哈希输入。
  std::size_t operator()(const hf3fs::storage::VersionedChainId &vChainId) const {
    // 链编号放高三十二位，低位保留链版本。
    return std::hash<uint64_t>{}((uint64_t(vChainId.chainId) << 32) | vChainId.chainVer);
  }
};

// 标签哈希与字节相等判定使用同一份内容。
template <>
struct ::std::hash<hf3fs::storage::ETag> {
  // 对完整二进制标签求哈希，不经可读格式转换。
  std::size_t operator()(const hf3fs::storage::ETag &etag) const { return std::hash<std::string>{}(etag.inner); }
};

FMT_BEGIN_NAMESPACE

// 块键格式化保留可由详细解析入口识别的外层包装。
template <>
struct formatter<hf3fs::storage::ChunkId> : formatter<std::string_view> {
  template <typename FormatContext>
  // 向调用者提供的输出上下文写入可辨认命名空间的键描述。
  auto format(const hf3fs::storage::ChunkId &chunkId, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "ChunkId({})", chunkId.describeVerbose());
  }
};

// 范围显示根据处理上限选择单键简写或完整区间。
template <>
struct formatter<hf3fs::storage::ChunkIdRange> : formatter<std::string_view> {
  template <typename FormatContext>
  // 输出键范围时同时反映本轮查询的数量限制。
  auto format(const hf3fs::storage::ChunkIdRange &range, FormatContext &ctx) const {
    // 仅凭上限为一选择简写，并未验证区间实际只含一个键。
    if (range.maxNumChunkIdsToProcess == 1) {
      // 简写只输出起始键，排查边界时需另看原请求。
      return fmt::format_to(ctx.out(), "{}", range.begin);
    } else {
      // 完整形式展示包含下界、排除上界及最大处理数。
      return fmt::format_to(ctx.out(),
                            "ChunkIdRange[{}, {}){{{}}}",
                            range.begin.describeVerbose(),
                            range.end.describeVerbose(),
                            range.maxNumChunkIdsToProcess);
    }
  }
};

// 校验摘要显示时区分算法和取反后的数值。
template <>
struct formatter<hf3fs::storage::ChecksumInfo> : formatter<std::string_view> {
  template <typename FormatContext>
  // 将协议累积状态转换为八位十六进制展示值。
  auto format(const hf3fs::storage::ChecksumInfo &checksum, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "{}#{:08X}", magic_enum::enum_name(checksum.type), ~checksum.value);
  }
};

// 通道显示同时保留编号和序号，便于定位重试。
template <>
struct formatter<hf3fs::storage::UpdateChannel> : formatter<std::string_view> {
  template <typename FormatContext>
  // 用分隔符区分复用中的通道与单次执行序号。
  auto format(const hf3fs::storage::UpdateChannel &channel, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "@{}#{}", channel.id, channel.seqnum);
  }
};

// 消息显示串联请求来源与通道信息。
template <>
struct formatter<hf3fs::storage::MessageTag> : formatter<std::string_view> {
  template <typename FormatContext>
  // 在同一条标识里保留客户端、请求号和通道，便于核对重复请求。
  auto format(const hf3fs::storage::MessageTag &tag, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "@{}#{}:{}", tag.clientId, tag.requestId, tag.channel);
  }
};

// 标签格式化按字节展示，避免将任意内容直接当作文本输出。
template <>
struct formatter<hf3fs::storage::ETag> : formatter<std::string_view> {
  template <typename FormatContext>
  // 每个字节输出两位大写十六进制，字节之间不插入分隔符。
  auto format(const hf3fs::storage::ETag &tag, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(),
                          "{:02X}",
                          fmt::join(reinterpret_cast<const std::basic_string<uint8_t> &>(tag), ""));
  }
};

// 访问时间格式化保留两个分量，便于核对条件更新上限。
template <>
struct formatter<hf3fs::storage::AccessTimestamp> : formatter<std::string_view> {
  template <typename FormatContext>
  // 按主时间、次时间的次序输出纪元秒数。
  auto format(const hf3fs::storage::AccessTimestamp &ts, FormatContext &ctx) const {
    return fmt::format_to(ctx.out(), "AccessTimestamp({}, {})", ts.primaryTs(), ts.secondaryTs());
  }
};

FMT_END_NAMESPACE
