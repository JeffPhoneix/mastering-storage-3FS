#pragma once

#include <algorithm>
#include <atomic>
#include <folly/lang/Align.h>
#include <limits>
#include <utility>

#include "common/net/Allocator.h"
#include "common/net/MessageHeader.h"
#include "common/net/RequestOptions.h"
#include "common/serde/MessagePacket.h"
#include "common/serde/Serde.h"
#include "common/utils/DownwardBytes.h"
#include "common/utils/ObjectPool.h"
#include "common/utils/ZSTD.h"

namespace hf3fs::net {

/*
 * A buffer serialized by serde.
 * +----------+-----------------------------------------+
 * |          |             buffer to write             |
 * | headroom +-------------------------------+---------+
 * |          | MessageHeader(checksum, size) | message |
 * +----------+-------------------------------+---------+
 */
// 在同一分配块前部保存本地管理信息，发送时只暴露帧头和正文。
class SerdeBuffer {
 public:
  // buffer to write, include message header and content.
  // 跳过本地前缀得到可填写的帧头起点。
  uint8_t *buff() { return self() + headroom_; }
  // 只读发送路径从同一位置取字节，避免把管理信息发给对端。
  const uint8_t *buff() const { return self() + headroom_; }

  // message header, include checksum and size of message content.
  // 序列化完成后在预留空间内原位填写长度和校验字段。
  auto &header() { return *reinterpret_cast<MessageHeader *>(buff()); }
  // 计算线上帧长时只需读取固定头部。
  auto &header() const { return *reinterpret_cast<const MessageHeader *>(buff()); }

  // message serialized by serde.
  // 返回正文写入位置，压缩输出和时间戳回填都从这里定位。
  uint8_t *rawMsg() { return buff() + kMessageHeaderSize; }
  // 只读正文视图排除头部，便于单独访问序列化内容。
  const uint8_t *rawMsg() const { return buff() + kMessageHeaderSize; }

  // length of whole message.
  // 写向量的长度包含固定头部，不包含分配块前缀和尾部余量。
  uint32_t length() const { return kMessageHeaderSize + header().size; }
  // length of whole buffer.
  // 回收时须使用申请容量，即使压缩结果短于预留上界。
  size_t capacity() const { return capacity_; }

  // 让释放策略与创建缓冲时选用的分配器成对出现。
  template <class Allocator>
  struct Deleter {
    // 用分配块基址和原容量回收，不能将偏移后的帧头地址交给分配器。
    void operator()(SerdeBuffer *buf) { Allocator::deallocate(buf->self(), buf->capacity()); }
  };

  // 默认缓存 4 KiB 以内的缓冲，更大对象使用单独分配的数组。
  using DefaultAllocator = net::Allocator<4_KB, 1024, 64 * 1024>;
  // 以独占指针在序列化、压缩和发送队列之间移交整块内存。
  template <class Allocator = DefaultAllocator>
  using Ptr = std::unique_ptr<SerdeBuffer, Deleter<Allocator>>;

  // 将请求或响应编码成可直接发送的连续帧，超限时返回参数错误。
  template <serde::SerdeType T, class Allocator = DefaultAllocator>
  static Result<Ptr<Allocator>> create(const T &packet, const CoreRequestOptions &options) {
    // 从缓冲末尾向前写，便于正文生成后再把帧头放到前面。
    serde::Out<DownwardBytes<Allocator>> out;
    // 大对象模式多做一次长度计算，减少扩容时复制已有正文的次数。
    if (options.largeObjectSerialization) {
      // Pre-allocate the buffer with the exact size required before serialization so that the
      // serialization of a large object does not trigger any reallocation and the extra memory
      // copies it would incur. The final buffer layout is:
      //   [headroom (sizeof(SerdeBuffer))][MessageHeader][message]
      // 先测量完整消息包，包含包内编号及可选时间戳。
      auto packetSize = serde::serializeLength(packet);
      // 未启用压缩时原长就是线上正文长度，可在分配大块内存前拒绝。
      if (UNLIKELY(packetSize >= kMessageMaxSize && !options.compression)) {
        // 将超限原因返回组包方，不创建待发节点。
        return messageTooLarge(packetSize);
      }
      // 一次预留管理前缀、固定帧头及测得的正文空间。
      out.bytes().reserve(packetSize + kMessageHeaderSize + sizeof(SerdeBuffer));
    }
    // 正式写入消息包，普通模式在此按需扩容。
    serde::serialize(packet, out);
    // 在添加头部之前记录纯正文长度，后续压缩成功才会改写。
    auto messageSize = out.bytes().size();
    // 先用空头占位，最终长度与压缩标志此时尚未确定。
    MessageHeader header{};
    // 向下增长使这次追加落在正文之前。
    out.bytes().append(&header, sizeof(header));
    // 确保帧头前还有空间容纳本地管理字段。
    out.bytes().reserve(out.bytes().size() + sizeof(SerdeBuffer));  // for headroom.

    // 接收分配块起点到帧头的实际距离，可能大于管理字段大小。
    size_t offset;
    // 接收扩容后的总容量，供回收和压缩阈值判断使用。
    size_t capacity;
    // 从输出流移交底层内存，避免流析构时释放待发送的帧。
    Ptr<Allocator> ptr{reinterpret_cast<SerdeBuffer *>(out.bytes().release(offset, capacity))};
    // 保存最终帧头偏移，后续无需移动已编码的正文。
    ptr->headroom_ = offset;  // size of headroom.
    // 记录原始分配大小，供删除器选择回收路径。
    ptr->capacity_ = capacity;

    // 只有包内携带时间戳时才允许回写正文末尾的字段。
    if (packet.timestamp.has_value()) {
      // 按包尾布局定位已序列化的时间戳，须在压缩和校验之前修改。
      auto timestamp =
          reinterpret_cast<hf3fs::serde::Timestamp *>(ptr->rawMsg() + messageSize - sizeof(hf3fs::serde::Timestamp));
      // 按方向回填本机 UTC 微秒数，记录的是整包压缩前的时刻。
      if (packet.isRequest()) {
        // 客户端写入请求序列化时间，随包传给服务端。
        timestamp->clientSerialized = UtcClock::now().time_since_epoch().count();
      } else {
        // 客户端用它减去服务端收包时刻，得到包含排队和编码的服务端耗时。
        timestamp->serverSerialized = UtcClock::now().time_since_epoch().count();
      }
    }

    // 级别非零且分配容量达到阈值就尝试整包压缩，容量还包括前缀、帧头和空余空间。
    auto compress = options.compression.enable(capacity);
    // 另建输出块，压缩失败时仍可沿用原始正文。
    if (compress) {
      // 压缩目标在管理字段和帧头之后开始。
      auto compressedOffset = sizeof(SerdeBuffer) + sizeof(MessageHeader);
      // 限制目标正文空间，使成功输出必定低于协议上限。
      auto compressedBound = std::min(ZSTD_compressBound(messageSize), kMessageMaxSize - 1);
      // 分配时把本地前缀和帧头加回压缩上界。
      auto compressedCapacity = compressedOffset + compressedBound;
      // 用同一分配器托管目标块，失败退出分支时自动回收。
      Ptr<Allocator> compressed{reinterpret_cast<SerdeBuffer *>(Allocator::allocate(compressedCapacity))};
      // 压缩块的帧头紧挨管理字段，无需向前增长的剩余空间。
      compressed->headroom_ = sizeof(SerdeBuffer);
      // 删除器依赖完整目标容量，不能用压缩后的实际长度替代。
      compressed->capacity_ = compressedCapacity;
      // 按请求选项的级别压缩整个已回填时间戳的消息包。
      auto ret =
          ZSTD_compress(compressed->rawMsg(), compressedBound, ptr->rawMsg(), messageSize, options.compression.level);
      // 先排除 ZSTD 错误码，成功返回值才表示有效字节数。
      if (LIKELY(!ZSTD_isError(ret))) {
        // 之后的长度限制与校验都以压缩输出为准。
        messageSize = ret;
        // 用压缩块接替原块，原始缓冲随所有权替换而释放。
        ptr = std::move(compressed);
      } else {
        // 回退到原始消息并清除压缩标志，接收端将跳过整包解压。
        compress = false;
      }
    }

    // 普通序列化和压缩回退都必须经过最终长度检查。
    if (UNLIKELY(messageSize >= kMessageMaxSize)) {
      // 超限时释放当前块并把实际正文大小报给调用方。
      return messageTooLarge(messageSize);
    }
    // 写入线上正文长度，接收方据此判断何时收齐一帧。
    ptr->header().size = static_cast<uint32_t>(messageSize);
    // 对最终正文计算校验并编码实际压缩状态，避免回退后标记错误。
    ptr->header().checksum = Checksum::calcSerde(ptr->rawMsg(), messageSize, compress);
    // 异步路径把整帧移入写节点，同步路径直接用帧起点和含头长度调用 sendSync。
    return ptr;
  }

 protected:
  // 管理字段由创建路径在分配块起点填写。
  SerdeBuffer() = default;
  // 把管理对象地址还原为分配基址，供布局计算和释放使用。
  uint8_t *self() { return reinterpret_cast<uint8_t *>(this); }
  // 只读访问同样以管理对象为基址定位帧头。
  const uint8_t *self() const { return reinterpret_cast<const uint8_t *>(this); }

 private:
  // 统一报告预检查及最终检查发现的超限错误。
  static folly::Unexpected<Status> messageTooLarge(size_t size) {
    // 在错误信息中给出实际字节数和协议允许的最大正文长度。
    return MAKE_ERROR_F(StatusCode::kInvalidArg, "RPC message size {} exceeds maximum {}", size, kMessageMaxSize - 1);
  }

  // 从块起点到线上帧头的字节偏移，包含本地管理字段。
  size_t headroom_;
  // 分配器接收的总字节数，可能大于实际发送长度。
  size_t capacity_;
};
// 限定本地管理头只占两个机器字大小的字段。
static_assert(sizeof(SerdeBuffer) == 2 * sizeof(size_t));
// 约束管理头可直接放在字节缓冲前缀内使用。
static_assert(std::is_trivial_v<SerdeBuffer>, "SerdeBuffer is not trivial");

// An item containing a buffer to be written.
// 一个节点持有一帧或一段原始响应，跨异步排队和短写保留数据。
struct WriteItem {
  // 节点存储按线程和全局两级复用，取出时重新构造各字段。
  using Pool = ObjectPool<WriteItem, 1024, 64 * 1024>;

  // 生产者发布链头后还会补写尾链，消费者通过原子链接观察完成。
  std::atomic<WriteItem *> next = nullptr;
  // 持有二进制帧，空指针表示发送路径应读取原始字符串。
  SerdeBuffer::Ptr<> buf;

  // Raw data buffer for non-serde protocols (e.g. HTTP responses).
  // 原样保存 HTTP 响应字节，发送时无需添加二进制帧头。
  std::string rawData;

  // 每次进入 extractForRetry 的请求都递增一次，重试查池时没有可用连接不计次。
  uint32_t retryTimes = 0;
  // 允许通过失败筛选的次数，零表示首次失败即放弃，通过筛选仍可能因等待项消失而丢弃。
  uint32_t maxRetryTimes = kDefaultMaxRetryTimes;

  // 客户端另行写入等待编号，响应节点即使包内有编号也保留此哨兵。
  size_t uuid = std::numeric_limits<size_t>::max();
  // 仅本地带等待编号的节点才参与改绑、重试和发送失败通知。
  bool isReq() const { return uuid != std::numeric_limits<size_t>::max(); }

  // Unified accessors for write path.
  // 为写向量提供由节点持有的连续字节起点。
  const uint8_t *writeBuf() const {
    // 二进制消息从帧头开始发送。
    if (buf) return buf->buff();
    // 原始响应直接引用字符串存储，节点回收后该地址失效。
    return reinterpret_cast<const uint8_t *>(rawData.data());
  }
  // 返回与所选数据起点对应的完整发送长度。
  uint32_t writeLength() const {
    // 二进制帧按头部声明的正文加固定头长计算。
    if (buf) return buf->length();
    // HTTP 路径发送字符串内全部字节，不附加结束符。
    return static_cast<uint32_t>(rawData.size());
  }

  // 为两端共用的消息包构造写节点，请求编号由客户端随后绑定。
  template <serde::SerdeType T>
  static auto createMessage(const T &packet, const CoreRequestOptions &options) {
    // 只有帧创建成功才进入回调，序列化错误原样返回。
    return SerdeBuffer::create(packet, options).then([&](SerdeBuffer::Ptr<> buf) {
      // 从对象池取得独立节点，避免把队列链接嵌入正文。
      auto item = Pool::get();
      // 转移帧所有权，使调用方退出组包作用域后仍可发送。
      item->buf = std::move(buf);
      // 将本次调用的重发预算固定在节点上，后续换连接仍沿用。
      item->maxRetryTimes = options.sendRetryTimes;
      // 将节点交给客户端或服务端包装为发送链。
      return item;
    });
  }

  // Create a WriteItem containing raw bytes (e.g. an HTTP response).
  // 为 HTTP 输出建立无等待编号的节点，断链时不跨连接重发。
  static auto createRaw(std::string data) {
    // 复用相同节点池，默认的二进制缓冲保持为空。
    auto item = Pool::get();
    // 移入响应内容，避免异步写入依赖调用者字符串的生命周期。
    item->rawData = std::move(data);
    // 返回独占节点供连接排队。
    return item;
  }
};
// 临时接管裸节点时用此指针在离开作用域时析构并回池。
using WriteItemPtr = WriteItem::Pool::Ptr;

// 写链只需引用连接类型，实际改绑由实现文件访问等待表。
class Transport;

// 独占待发节点，清空时只向仍在等待表中的请求报告发送失败。
class WriteList {
 public:
  // 空链可作为重试筛选或写入累积的起点。
  WriteList() = default;
  // 从池指针取走单个节点，首尾共同指向它。
  explicit WriteList(WriteItemPtr item) { head_ = tail_ = item.release(); }
  // 接管已串好的首尾节点，调用者须保证尾部已正确截断。
  WriteList(WriteItem *head, WriteItem *tail)
      : head_(head),
        tail_(tail) {}
  // 禁止复制裸指针链，避免重复回收及重复失败通知。
  WriteList(const WriteList &) = delete;
  // 移交首尾时清空源链，源对象析构不再影响已交出的节点。
  WriteList(WriteList &&o)
      : head_(std::exchange(o.head_, nullptr)),
        tail_(std::exchange(o.tail_, nullptr)) {}
  // 兜底回收未发送节点，仍在等待的请求走发送失败路径。
  ~WriteList() { clear(); }

  // 以首节点判断是否还有数据，写完最后一项后尾指针可能尚未重置。
  bool empty() const { return head_ == nullptr; }

  // 放弃整链并通知仍登记的本地请求。
  void clear();

  // 消耗原链，仅交出仍有重试预算的请求并解除其旧连接绑定。
  WriteList extractForRetry();

  // Keep only request items whose waiter still exists (i.e. the caller is still
  // waiting for a response). Non-request items and requests that have already
  // completed / timed out / failed are released. Used by the send-retry loop to
  // bound its lifetime: without this, a WriteList destined to an unreachable
  // address would circulate in the retry loop forever.
  // 重试调度前过滤已结束的请求，此次筛选不消耗重发次数。
  WriteList extractAliveRequests();

  // 把另一条链整体接到当前尾部，保持当前首项的短写进度。
  void concat(WriteList &&o) {
    // 空来源没有可移交的节点，不能用其空尾覆盖现有尾部。
    if (o.empty()) {
      // 保留目标链的所有链接和所有权。
      return;
    }
    // 目标没有首项时直接接管来源的两个边界。
    if (empty()) {
      // 移出来源首项，使来源析构不再清理这批节点。
      head_ = std::exchange(o.head_, nullptr);
      // 同步接收末项，供下一次常数时间拼接。
      tail_ = std::exchange(o.tail_, nullptr);
    } else {
      // 两条链已由当前调用独占，直接把新首项接到旧尾之后。
      tail_->next.store(std::exchange(o.head_, nullptr), std::memory_order_relaxed);
      // 更新拼接后的末项并清空来源尾指针。
      tail_ = std::exchange(o.tail_, nullptr);
    }
  }

  // 发送前改绑请求并剔除等待项已消失的节点，响应直接保留。
  void setTransport(std::shared_ptr<Transport> tr);

 protected:
  // 并发队列需要直接接管首尾并在发布后补齐链接。
  friend class MPSCWriteList;
  // 指向尚未回收的第一项，空指针表示不拥有节点。
  WriteItem *head_ = nullptr;
  // 非空时指向最后一项，供批量入队和拼接使用。
  WriteItem *tail_ = nullptr;
};

// 写任务私有的在途链，仅首项可能已经被部分发送。
class WriteListWithProgress : public WriteList {
 public:
  // 沿用基础链的接管方式，新链从首字节开始发送。
  using WriteList::WriteList;

  // 最多填写 len 个向量，返回向量数并通过 size 输出待写总字节数。
  uint32_t toIOVec(struct iovec *iovec, uint32_t len, size_t &size);
  // 按套接字实际接纳量回收完整节点，并保留首个短写位置。
  void advance(size_t written);

 private:
  // the write offset of the first write item.
  // 首节点已经交给当前套接字的字节数，换连接重试时从整帧开始。
  uint32_t firstOffset_ = 0;
};

// 多个发送方原子发布批次，取出方接管并反转摘下的节点链。
class MPSCWriteList {
 public:
  // 销毁时取走残留节点，让未发送请求也能结束等待。
  ~MPSCWriteList() { takeOut().clear(); }

  // add a list of items. [thread-safe]
  // 接管非空链，发布新首项后通过尾节点接回旧链。
  void add(WriteList list);

  // fetch a batch of write items.
  // 原子摘下当前批次，等未接完的链接就绪后逐节点反转。
  WriteList takeOut();

 private:
  // 将频繁交换的共享链头单独对齐，减少与相邻状态的缓存行争用。
  alignas(folly::hardware_destructive_interference_size) std::atomic<WriteItem *> head_;
};

}  // namespace hf3fs::net
