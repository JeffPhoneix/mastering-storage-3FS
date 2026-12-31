#pragma once

#include <boost/algorithm/hex.hpp>
#include <boost/algorithm/string.hpp>
#include <concepts>
#include <cstdint>
#include <fmt/format.h>
#include <iterator>
#include <span>
#include <string>

#include "Result.h"
#include "String.h"
#include "common/utils/MagicEnum.hpp"

namespace hf3fs {
// 为枚举生成拥有存储的名称，管理服务用它构造配置版本表的键。
template <typename T>
  requires(std::is_enum_v<T>)
inline String toString(T t) {
  // 复制反射得到的名称，未识别的枚举值会得到空串。
  return String(magic_enum::enum_name(t));
}

// 管理服务构造配置键时把节点类型名视图直接交给 putShortString 写入。
template <typename T>
  requires(std::is_enum_v<T>)
inline std::string_view toStringView(T t) {
  // 返回反射库提供的名称视图，无需为每次查找分配字符串。
  return magic_enum::enum_name(t);
}

// 只控制十六进制字母的大小写，不改变字节顺序。
enum class HexCase : bool { kUpper, kLower };

namespace detail {
// "0123456789ABCDEF" or "0123456789abcdef"
// 返回对应大小写的静态数字表，供同一批字节反复查用。
const char *hexDigits(HexCase hexCase);
}  // namespace detail

// Hex encoding of a byte sequence, two digits per byte.
// Table based: this runs per row in parquet dumps, where fmt per byte is too slow.
// 输入须能重复遍历，且调整 out 长度后仍指向原来的字节范围，不能把 out 自身作为输入序列。
template <typename Bytes>
  // 要求只读输入能取得迭代区间，后续会先量长度再遍历。
  requires requires(const Bytes &bytes) {
    std::begin(bytes);
    std::end(bytes);
    // 每个元素只能占一个字节，否则两位十六进制不足以表示它。
    requires sizeof(*std::begin(bytes)) == 1;
  }
inline void appendHexString(std::string &out, const Bytes &bytes, HexCase hexCase = HexCase::kUpper) {
  // 在循环外选择数字表，省去逐字节判断大小写的开销。
  const auto *digits = detail::hexDigits(hexCase);
  // 记录旧文本末尾，后续写入不覆盖已有前缀。
  const auto begin = out.size();
  // 每字节预留两个字符，一次扩容后再取得写指针。
  out.resize(begin + 2 * size_t(std::distance(std::begin(bytes), std::end(bytes))));
  // 从新增区域起点开始顺序填充。
  char *o = out.data() + begin;
  // 保持输入的迭代顺序，不按机器字节序重排。
  for (auto c : bytes) {
    // 先转为无符号字节，避免负的 char 右移后形成负下标。
    const auto byte = uint8_t(c);
    // 先写高四位对应的字符。
    *o++ = digits[byte >> 4];
    // 再写低四位，指针随即指向下一字节的位置。
    *o++ = digits[byte & 0xF];
  }
}

// Hex encoding of an unsigned integer, fixed width (2 digits per byte, most significant
// first, zero padded, no "0x" prefix): uint64_t{0xabc} -> "0000000000000ABC".
// 将无符号整数按类型宽度追加为高位在前的十六进制文本。
template <std::unsigned_integral T>
inline void appendHexString(std::string &out, T value, HexCase hexCase = HexCase::kUpper) {
  // 默认使用大写字母，也可由调用方指定小写。
  const auto *digits = detail::hexDigits(hexCase);
  // 宽度取决于整数类型，即使值很小也保留前导零。
  constexpr size_t kWidth = 2 * sizeof(T);
  // 以现有文本长度为本次写入的基址。
  const auto begin = out.size();
  // 先扩展到固定宽度，允许从末尾向前写。
  out.resize(begin + kWidth);
  // 每轮取最低四位填入尚未写入的最右位置，右移后继续直到填满。
  for (size_t i = kWidth; i-- > 0; value >>= 4) out[begin + i] = digits[value & 0xF];
}

// 只为支持追加编码的输入提供返回新字符串的便捷入口。
template <typename T>
  requires requires(std::string &out, const T &v, HexCase hexCase) { appendHexString(out, v, hexCase); }
inline std::string toHexString(const T &value, HexCase hexCase = HexCase::kUpper) {
  // 独立结果从空串开始，不会附带调用方的其他文本。
  std::string out;
  // 按输入类型选择字节序列或定宽整数的编码规则。
  appendHexString(out, value, hexCase);
  // 返回完整文本，调用方可独立于原始数据保存它。
  return out;
}

// 将成对的十六进制数字还原为字节，非法输入沿用 Boost 的报错方式。
String fromHexString(std::string_view c);

// 按字符谓词拆分输入，仅将非空片段交给转换函数。
auto splitAndTransform(std::string_view src, auto &&delimiterPredicte, auto &&transform) {
  // 推导并去掉结果的引用和顶层限定，便于按值放入向量。
  using RetType = std::decay_t<decltype(transform(src))>;
  // 切片仅借用原文本，转换结果若仍为视图也受原文本寿命限制。
  std::vector<std::string_view> slices;
  // 转发分隔条件，保留相邻分隔符产生的空片段供下方过滤。
  boost::split(slices, src, std::forward<decltype(delimiterPredicte)>(delimiterPredicte));
  // 转换结果与临时切片分开存放，允许返回不同元素类型。
  std::vector<RetType> result;
  // 以未过滤的片段数作为容量上界。
  result.reserve(slices.size());
  // 按原顺序逐段处理，保持转换结果的相对位置。
  for (auto slice : slices) {
    // 跳过首尾或连续分隔符产生的空串。
    if (!slice.empty()) {
      // 每个非空片段调用一次转换函数，返回值直接入列，这里不检查转换是否成功。
      result.push_back(transform(slice));
    }
  }
  // 全部片段为空时返回空向量。
  return result;
}

// 以字符串持有有序键，透明比较器允许直接按视图查找。
template <typename T>
using StringMap = std::map<String, T, std::less<>>;

// return empty string if prefix is all of \xff
// 从末字节起进位求同长度后继，空串或全为最大字节时返回空串。
String getPrefixEnd(String prefix);

// 追加字段前须确保 key 不会因 buf 扩容而失效，关闭转义时载荷不得含零。
void encodeOrderPreservedString(String &buf, std::string_view key, bool mayContainNull);
// 将一个字段写入结果并返回借用输入的剩余视图，转义设置须与写入一致。
Result<std::string_view> decodeOrderPreservedString(std::string_view key, String &result, bool mayContainNull);

// 依次拼接字段，不记录总数，空序列编码为空串，单个空字段编码为一个零字节。
String encodeOrderPreservedStrings(std::span<const String> keys, bool mayContainNull);
// 接受临时视图列表，在调用期间把内容复制进返回的编码串。
String encodeOrderPreservedStrings(std::initializer_list<std::string_view> keys, bool mayContainNull);
// 一直解码至输入耗尽，空输入因缺少首字段而报错。
Result<std::vector<String>> decodeOrderPreservedStrings(std::string_view key, bool mayContainNull);
// 按输出槽数严格检查字段数，失败时已写入的槽位不会回滚。
Result<Void> decodeOrderPreservedStrings(std::string_view key, bool mayContainNull, std::span<String> result);

}  // namespace hf3fs
