#pragma once
#include <cassert>
#include <fmt/format.h>
#include <string_view>
#include <type_traits>
#include <utility>

#include "common/utils/Conversion.h"
#include "common/utils/Result.h"
#include "common/utils/String.h"

namespace hf3fs {

namespace detail {
// 按各字段的 sizeof 求出总字节数，保留字段内部的填充，字段之间不另加对齐字节。
template <typename T, typename... Ts>
constexpr inline size_t totalSize(const T &, const Ts &...others) {
  // 首项只取类型宽度，字段值不影响这个定长布局。
  size_t total = sizeof(T);
  // 只有还存在后续字段时才实例化递归调用。
  if constexpr (sizeof...(others) > 0) {
    // 累加其余字段的字节数，供输出字符串一次预留。
    total += totalSize(others...);
  }
  // 返回所有字段宽度之和，不包括字符串终止符。
  return total;
}
};  // namespace detail

// 顺序向字符串追加二进制字段，键前缀、字段次序和字节序由各存储模块约定。
struct Serializer {
  // 借用调用方的字符串，保留其中已经写好的前缀。
  explicit Serializer(String &s)
      : s_(s) {}

  // SessionByInode 用相同的前缀和文件编号构造扫描前缀，点查时再传入会话编号。
  template <typename... Args>
  static String serRawArgs(Args &&...args) {
    // 本次编码使用新字符串，不与输入字段共享存储。
    String buf;
    // 按各字段原始宽度预留容量，后续追加才真正增加长度。
    buf.reserve(detail::totalSize(std::forward<Args>(args)...));
    // 将写入器绑定到即将返回的局部字符串。
    Serializer ser(buf);
    // 按传入顺序逐项写出，读取方必须使用同样的字段布局。
    ser.put(std::forward<Args>(args)...);
    // 交回拥有全部键字节的字符串。
    return buf;
  }

  // 写入单个字符，短字符串长度也通过此入口落入缓冲区。
  Serializer &putChar(char c) {
    // 只追加一个字节，即使字符为零也占一个位置。
    s_.push_back(c);
    // 允许继续在同一输出上追加字段。
    return *this;
  }

  // 将能够用 char 表示的整数压成单字节字段。
  template <typename T>
  Serializer &putIntAsChar(T v) {
    // 断言启用时检查符号和范围，关闭断言后调用方仍须保证数值可表示。
    assert(isSafeConvertTo<char>(v));
    // 转换后复用单字符写入，协议中没有额外的宽度标记。
    return putChar(static_cast<char>(v));
  }

  // for strings whose length is less than 128.
  // 管理服务的配置键用此格式保存节点类型名，约定长度小于 128 字节。
  Serializer &putShortString(std::string_view s) {
    // 类型名连同长度构成按节点类型扫描的前缀，完整配置键在其后再接八字节倒序版本。
    putIntAsChar(s.size());
    // 只复制正文，不附加终止符，也不把内嵌零当作结尾。
    s_.append(s.data(), s.size());
    // 后续字段紧接字符串正文写入。
    return *this;
  }

  // 写出单个平凡类型的内存表示，需要按键序排列的数值应由调用方预先转换字节序。
  template <typename T>
  Serializer &put(const T &v) {
    // 编译期拒绝非平凡类型，此检查不负责消除结构体内部填充。
    static_assert(std::is_trivial_v<T>);
    // 直接复制整个对象，不附加类型或长度信息。
    return putRaw(&v, sizeof(T));
  }

  // 按参数顺序拼接多个字段，保持公共前缀可用于范围扫描。
  template <typename T, typename... Ts>
  Serializer &put(const T &v, const Ts &...others) {
    // 先通过单字段重载写出最左侧参数。
    put(v);
    // 参数包非空才继续，避免对空参数列表调用 put。
    if constexpr (sizeof...(others) > 0) {
      // 复用同一字符串，下一字段从当前末尾开始。
      put(others...);
    }
    // 写完所有字段后仍可链式追加。
    return *this;
  }

  // 追加调用方指定长度的原始片段，例如目录项键末尾没有长度前缀的名称。
  Serializer &putRaw(const void *data, size_t length) {
    // 按 length 字节复制到字符串，源内存只需在复制期间有效。
    s_.append(reinterpret_cast<const char *>(data), length);
    // 返回原写入器，保留已追加的全部内容。
    return *this;
  }

  // 引用实际接收字节的字符串，其生命周期由构造方管理。
  String &s_;
};

// 在借用的字节视图中顺序读取字段，读取成功会推进游标，后续失败不撤销之前的读取。
struct Deserializer {
  // 默认从头解码，指定 pos 时调用方需保证起点不超过输入长度。
  explicit Deserializer(std::string_view s, size_t pos = 0)
      // 保存视图而不复制内容，原存储也必须覆盖返回的子视图的使用期。
      : s_(s),
        // 以相对视图开头的字节位置作为首个字段起点。
        pos_(pos) {}

  // 按输出参数类型逐项解码整串定长字段，严格拒绝多余尾部。
  template <typename... Args>
  static Result<Void> deserRawArgs(std::string_view s, Args &...args) {
    // 从输入首字节开始，局部游标只服务本次解析。
    Deserializer des(s);
    // 字段截断时返回 kDataCorruption，之前读出的字段已经写入调用方变量，不会回滚。
    RETURN_ON_ERROR(des.get(args...));
    // 尾部多一个字节也会报错，此时所有输出都已赋值，不能据此判断整键解析成功。
    if (!des.reachEnd()) {
      // 把停止位置和未消费长度随数据损坏状态交给调用方。
      return makeError(StatusCode::kDataCorruption,
                       fmt::format("Data Corruption when deserialize at pos {}: should reach end, remaining {}.",
                                   des.pos_,
                                   des.s_.size() - des.pos_));
    }
    // 所有输出均已赋值且输入恰好耗尽。
    return Void();
  }

// 调用方需保证 pos_ 与请求长度相加不回绕，算出的结束位置超出视图时返回 kDataCorruption 且不移动游标。
#define CHECK_BUFFER_LENGTH(n)                                                                       \
  do {                                                                                               \
    auto nn = (n);                                                                                   \
    if (pos_ + nn > s_.size()) {                                                                     \
      String msg = fmt::format("Data Corruption when deserialize at pos {}: need {}, remaining {}.", \
                               pos_,                                                                 \
                               nn,                                                                   \
                               s_.size() - pos_);                                                    \
      return folly::makeUnexpected(Status(StatusCode::kDataCorruption, std::move(msg)));             \
    }                                                                                                \
  } while (false)

  // 尝试读取单字节字段，保留 char 在当前平台的符号语义。
  Result<char> getChar() noexcept {
    // 先确认还有一个字节，避免在输入末端取值。
    CHECK_BUFFER_LENGTH(1);
    // 返回原位置的字符，下一次读取从其后开始。
    return s_[pos_++];
  }

  // 将单字节字段扩展为目标整数，常用于恢复短字符串的长度。
  template <typename T>
  Result<T> getIntFromChar() noexcept {
    // 只有读到字符才执行转换，否则沿用 getChar 的错误。
    return getChar().then([](char c) {
      // 若 char 有符号，负值转 size_t 只靠断言拦截，关闭断言后这里不会返回格式错误。
      assert(isSafeConvertTo<T>(c));
      // 按目标类型返回数值，此时长度字节已被消费。
      return static_cast<T>(c);
    });
  }

  // 从单字节长度和紧随其后的正文恢复借用视图。
  Result<std::string_view> getShortString() noexcept {
    // 合法长度字节已被消费后，正文截断会把游标留在正文起点，重读整个字段需恢复原位置。
    return getIntFromChar<size_t>().then([this](size_t size) { return getRaw(size); });
  }

  // 按写入时相同的平凡类型读取一个定长字段。
  template <typename T>
  Result<T> get() noexcept {
    // 与 put 的类型限制对应，不执行对象级反序列化。
    static_assert(std::is_trivial_v<T>);
    // 先确认整个字段都在视图内，截断时不复制部分内容。
    CHECK_BUFFER_LENGTH(sizeof(T));
    // 在局部对象中接收字节，不要求输入地址满足 T 的对齐要求。
    T val;
    // 按原布局恢复对象，字节序转换仍由上层负责。
    std::memcpy(&val, &s_[pos_], sizeof(T));
    // 复制完成后越过本字段，为下一项定位。
    pos_ += sizeof(T);
    // 返回独立的值，后续读取不依赖该字段的原始地址。
    return val;
  }

  // 逐个填充调用方提供的输出引用，遇到首个解码错误即停止。
  template <typename T, typename... Ts>
  Result<Void> get(T &t, Ts &...others) {
    // 按当前输出变量的类型决定要消费的字节数。
    auto result = get<T>();
    // 读取失败时不改动当前及后续输出。
    RETURN_ON_ERROR(result);
    // 立即发布本项结果，后续项失败不会回滚此赋值。
    t = *result;
    // 还有输出参数时才需要继续消费输入。
    if constexpr (sizeof...(others) > 0) {
      // 将其余字段的成败原样传给外层。
      return get(others...);
    }
    // 最后一项已读完，是否允许尾随数据由调用者决定。
    return Void{};
  }

  // 借出从当前位置开始的 length 字节，不为正文另行分配内存。
  Result<std::string_view> getRaw(size_t length) noexcept {
    // 先检查请求范围，长度不足时不消费正文。
    CHECK_BUFFER_LENGTH(length);
    // 以当前游标为起点构造定长视图，保留其中的零字节。
    std::string_view res(&s_[pos_], length);
    // 跳过整个片段，下一字段从片段末尾开始。
    pos_ += length;
    // 返回的视图依赖原始输入继续存活。
    return res;
  }

  // 目录项解码在读完前缀和父目录键后，把全部剩余字节作为名称。
  Result<std::string_view> getRawUntilEnd() noexcept {
    // 余量由输入总长和当前位置确定，调用方需保证游标未越界。
    std::string_view res(&s_[pos_], s_.length() - pos_);
    // 将游标直接移至末端，后面不再有独立字段。
    pos_ = s_.length();
    // 交回借用的尾部视图，由目录项等消费者按需复制。
    return res;
  }

// 限制长度检查宏的作用范围，避免影响后续头文件。
#undef CHECK_BUFFER_LENGTH

  // 判断是否已无可读字节，整键解码据此排除意外尾部。
  bool reachEnd() const noexcept { return pos_ >= s_.size(); }

  // 借用完整输入，错误消息中的位置从该视图首字节算起。
  std::string_view s_;
  // 下一次读取的字节下标，相对于 s_ 的起点计数。
  size_t pos_ = 0;
};

}  // namespace hf3fs
