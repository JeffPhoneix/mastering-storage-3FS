#pragma once

#include <bit>
#include <cstdint>
#include <type_traits>

#include "common/net/Network.h"
#include "common/utils/Crc32c.h"
#include "common/utils/Size.h"

namespace hf3fs::net {

// 分帧时先收齐两个 32 位字段，才能按正文长度定位下一帧。
constexpr uint32_t kMessageHeaderSize = 8u;
// 低字节的高七位标识 serde，最低位留给整包压缩标志。
constexpr uint8_t kSerdeMessageMagicNum = 0x86;
// SerdeBuffer 组帧和 Transport 异步收帧都要求线上正文小于 2 GiB，帧头另计。
constexpr size_t kMessageMaxSize = 2_GB;
// 每次分离完整批次后，下一块接收区至少按 32 KiB 申请。
constexpr size_t kMessageReadBufferSize = 32_KB;

// 二进制帧直接按此内存布局读写，后面紧跟序列化或压缩后的正文。
struct MessageHeader {
  // 高 24 位保留正文校验值，低字节携带格式和压缩信息。
  uint32_t checksum;
  // 记录实际传输的正文字节数，解压后的长度不能用于切帧。
  uint32_t size;

  // 屏蔽压缩位后识别两种合法标记，具体校验由处理器继续完成。
  bool isSerdeMessage() const { return (checksum & 0xfeu) == kSerdeMessageMagicNum; }
  // 此位只表示整包压缩，单独压缩的响应载荷由包内标志识别。
  bool isCompressed() const { return isCompressed(checksum); }
  // 处理器拿到独立的校验字段后仍可直接提取最低位。
  static bool isCompressed(uint32_t checksum) { return checksum & 1; }
};
// 防止结构填充改变双方约定的正文起点。
static_assert(sizeof(MessageHeader) == kMessageHeaderSize, "sizeof(MessageHeader) != kMessageHeaderSize");
// 约束帧头长度为八字节的整数倍，不约束每帧正文长度。
static_assert(kMessageHeaderSize % sizeof(uint64_t) == 0, "MessageHeader is not aligned by sizeof(uint64_t)!");
// 直接解释接收字节要求头部无需执行非平凡构造。
static_assert(std::is_trivial_v<MessageHeader>, "std::is_trivial_v<MessageHeader> is false!");

// 发送端填头和接收端验包共用同一套标记编码。
struct Checksum {
  // calculate crc32c and overwrite the lower 8 bits with serde magic number.
  // 对线上正文的 size 个字节计算校验，默认按未压缩帧编码。
  static inline uint32_t calcSerde(const uint8_t *data, size_t size, bool compressed = false) {
    // 两端采用相同初值和取反方式，压缩帧在解压前验证。
    uint32_t crc32c = ~crc32c::extend(~0u, data, size);
    // 覆盖低八位后只剩高 24 位用于比对正文。
    return (crc32c & ~0xffu) | kSerdeMessageMagicNum | compressed;
  }
};

// 持有一块连续接收区，用有效区起点标识当前待解析帧。
class MessageWrapper : folly::MoveOnly {
 public:
  // 接管读任务移出的缓冲，后续切片各自维护读写边界。
  MessageWrapper(IOBufPtr buf)
      : buf_(std::move(buf)) {}

  // get the capacity of the total buffer.
  // 用整块容量判断首个未收齐的帧是否需要扩容。
  size_t capacity() const { return buf_->capacity(); }

  // get the length of the remaining buffer.
  // 每跳过一帧，有效长度就缩短相应的头部和正文字节数。
  size_t length() const { return buf_->length(); }

  // check whether the current header is complete.
  // 头部不足时先等下一次接收，不能提前读取长度字段。
  bool headerComplete() const { return kMessageHeaderSize <= length(); }

  // get the header of current message.
  // 须先确认头部完整，调用 next 后原引用仍指向旧帧头，不能用它读取下一帧。
  auto &header() const { return *reinterpret_cast<const MessageHeader *>(buf_->data()); }

  // get the length of the current message.
  // 头长和正文长度按 32 位相加，Transport 在调用前先排除超限正文。
  size_t messageLength() const { return kMessageHeaderSize + header().size; }

  // check whether the current message is complete.
  // 已收齐头部后，允许当前帧之后还有同批到达的字节。
  bool messageComplete() const { return messageLength() <= length(); }

  // clone current message.
  // 为处理器截出共享底层存储的单帧正文，保留原游标供继续遍历。
  IOBufPtr cloneMessage() {
    // 克隆缓冲描述符，让本帧可以独立于整批包装对象存活。
    auto newBuf = buf_->cloneOne();
    // 剪掉本帧之后的所有字节，避免把下一帧算入校验。
    newBuf->trimEnd(length() - messageLength());
    // 头部信息由调用方单独读取，反序列化只需要正文。
    newBuf->trimStart(sizeof(MessageHeader));
    // 将切片所有权交给解包路径，响应还可由等待项继续持有。
    return newBuf;
  }

  // seek to next message header.
  // 只对完整帧前移游标，跳过的字节累积在头部空余区。
  void next() { buf_->trimStart(messageLength()); }

  // allocate a empty buffer.
  // 按指定字节容量取得初始有效长度为零的接收区。
  static IOBufPtr allocate(size_t size);

  // create a new buffer with the remaining data.
  // 将未完成的尾帧迁至至少 minSize 字节的新区，旧区只留已跳过的帧。
  IOBufPtr createFromRemain(size_t minSize);

  // check whether at least one message is complete in this wrapper.
  // 接收区初始无前缀，因此出现头部空余说明至少执行过一次跳帧。
  bool hasMessages() const { return buf_->headroom(); }

  // seek to begin position.
  // 分离残帧后恢复完整批次的起点，让处理器从第一帧重新遍历。
  void seekBegin() { buf_->prepend(buf_->headroom()); }

  // detach the buffer.
  // 无需扩容时将原缓冲交还读任务，保留已收字节供续读。
  IOBufPtr detach() { return std::move(buf_); }

  // is serde message.
  // 处理器逐帧检查标记，连接首字节的协议判定不能替代此检查。
  bool isSerdeMessage() const { return header().isSerdeMessage(); }

 private:
  // 独占缓冲描述符，底层字节可与已交出的正文切片共享。
  IOBufPtr buf_;
};

}  // namespace hf3fs::net
