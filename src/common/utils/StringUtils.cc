#include "StringUtils.h"

namespace hf3fs {
// 按固定宽度进位，例如 61 FF 变为 62 00，长度更短的 62 在字典序中仍小于这个结果。
String getPrefixEnd(String prefix) {
  // 以尚未处理的前缀长度定位下一个待检查字节。
  int32_t i = prefix.size();
  // 从最低位向前进位，直到找到能递增的字节或耗尽前缀。
  for (; i > 0; --i) {
    // 只有非最大字节才能终止这次进位。
    if (prefix[i - 1] != '\xff') {
      // 将当前位置增一，更高位无需改变。
      ++prefix[i - 1];
      // 此时 i 仍大于零，可与进位越过首字节的情形区分。
      break;
    }
    // 最大字节回绕为零，下一轮继续向高位进位。
    prefix[i - 1] = '\0';
  }
  // 空前缀或所有位置都溢出时没有同长度后继。
  if (i == 0) {
    // all \xff
    // 返回空串作为无法继续进位的标记。
    return {};
  }
  return prefix;
}

namespace detail {
// 按大小写一次选定十六个字符，后续四位数值可直接作为下标。
const char *hexDigits(HexCase hexCase) { return hexCase == HexCase::kUpper ? "0123456789ABCDEF" : "0123456789abcdef"; }
}  // namespace detail

// 将十六进制文本解码为可含零字节的字符串。
String fromHexString(std::string_view c) {
  // 单独持有输出，避免借用输入的字符存储。
  String to;
  // 让 Boost 逐对解码并追加，未在此把非法数字或奇数长度转换为状态码。
  boost::algorithm::unhex(std::begin(c), std::end(c), std::back_inserter(to));
  // 返回原始字节，长度由成功解码的数字对数决定。
  return to;
}

// 以首标记和结束符划分字段，允许在同一缓冲区连续追加。
void encodeOrderPreservedString(String &buf, std::string_view key, bool mayContainNull) {
  // 空字段只需一个零标记，按字节比较时排在非空字段之前。
  if (key.empty()) {
    // 即使没有载荷也写入标记，以区别于没有字段。
    buf.push_back(0);
    // 此标记已完整表示空串，不能再追加结束符。
    return;
  }
  // 非空字段先写一，随后才写入实际内容。
  buf.push_back(1);
  // 调用方保证无零时跳过扫描，否则确认没有零才能整段复制。
  if (!mayContainNull || key.find('\0') == std::string_view::npos) {
    // 按显式长度追加，不依赖输入末端有字符串终止符。
    buf.append(key.data(), key.size());
  } else {
    // 含零时逐字节转义，保持其余内容的先后顺序。
    for (char c : key) {
      // 载荷中的零需要与字段结束符区分。
      if (c == 0) {
        // 先写零作为转义序列的起点。
        buf.push_back(0);
        // 以最大字节标识这是数据零，后续字段的首标记只可能为零或一。
        buf.push_back(0xff);
      } else {
        // 非零字节原样保留，最大字节单独出现也无需转义。
        buf.push_back(c);
      }
    }
  }
  // 用单个零结束非空字段，便于继续解析下一项。
  buf.push_back(0);
}

// 解出首字段并交回未消费的输入，调用方需保留底层字节存储。
Result<std::string_view> decodeOrderPreservedString(std::string_view key, String &result, bool mayContainNull) {
  // 先清空旧值，即使首标记校验失败也不会恢复原内容。
  result.clear();
  // 缺少首标记时无法判断字段是否为空。
  if (key.empty()) {
    // 把截断的输入报告为数据损坏。
    return MAKE_ERROR_F(StatusCode::kDataCorruption, "Invalid string key format");
  }
  // 零标记已经完整表示空字段，结果保持为空。
  if (key[0] == 0) {
    // null string
    // 只消费首字节，后面可能紧接另一个空字段。
    return key.substr(1);
  }
  // 除空字段外只有一是合法的起始标记。
  if (key[0] != 1) {
    // 拒绝未知标记，避免从错误边界继续解析。
    return MAKE_ERROR_F(StatusCode::kDataCorruption, "Invalid string key format");
  }
  // non-null string
  // 略过起始标记，每轮按普通字节或转义对的宽度推进。
  for (size_t i = 1; i < key.size();) {
    // 零可能是结束符，也可能是被转义的数据。
    if (key[i] == 0) {
      // 仅在允许转义且后面确有最大字节时将两字节合并。
      if (mayContainNull && i + 1 < key.size() && key[i + 1] == static_cast<char>(0xff)) {
        // 把转义对还原为一个内嵌零。
        result.push_back(0);
        // 两个编码字节都已消费，不能再把第二个字节当载荷。
        i += 2;
      } else {
        // 其余零均结束当前字段，返回结束符之后的视图。
        return key.substr(i + 1);
      }
    } else {
      // 普通数据直接追加，每次仅消费一个字节。
      result.push_back(key[i++]);
    }
  }
  // 读到尾部仍未遇到结束符时报告损坏，结果中可能已有部分载荷。
  return MAKE_ERROR_F(StatusCode::kDataCorruption, "Invalid key format");
}

// 将已有字符串序列编码成一条复合键。
String encodeOrderPreservedStrings(std::span<const String> keys, bool mayContainNull) {
  // 所有字段共用一个输出缓冲区，空序列不会写入任何字节。
  String result;
  // 按给定顺序遍历，靠前字段先参与字节比较。
  for (const auto &k : keys) {
    // 每项使用相同的零转义约定，空字段也保留位置。
    encodeOrderPreservedString(result, k, mayContainNull);
  }
  // 返回拼接后的字节串，不额外写入字段个数。
  return result;
}

// 从视图列表生成独立的复合键，避免先复制各个源字符串。
String encodeOrderPreservedStrings(std::initializer_list<std::string_view> keys, bool mayContainNull) {
  // 返回值拥有编码存储，不保留列表里的视图。
  String result;
  // 在列表有效期间依次读取每个字段。
  for (const auto &k : keys) {
    // 与接收 span 的重载共用编码规则，相同字段序列生成相同字节。
    encodeOrderPreservedString(result, k, mayContainNull);
  }
  // 最后一项的编码结束后即可交回整个缓冲区。
  return result;
}

// 字段个数未知时至少尝试解析一项，遇到格式错误只返回错误，不交付已解出的字段。
Result<std::vector<String>> decodeOrderPreservedStrings(std::string_view key, bool mayContainNull) {
  // 用局部向量暂存已完成字段，失败时随函数退出释放。
  std::vector<String> result;
  // 以视图记录未处理的后缀，避免重复复制剩余字节。
  std::string_view remaining = key;
  // 空输入也会进入首轮并返回 kDataCorruption，与指定零个输出槽时不同。
  for (;;) {
    // 每轮独立保存当前字段，避免覆盖先前已解出的值。
    String k;
    // 从剩余部分提取一项，同时得到下一项的起点。
    auto res = decodeOrderPreservedString(remaining, k, mayContainNull);
    // 遇到损坏立即传播错误，不交付已解析的前缀。
    RETURN_ON_ERROR(res);
    // 仅在成功后推进，至少已消费一个首标记。
    remaining = *res;
    // 把当前字段的存储转交结果向量。
    result.push_back(std::move(k));
    // 成功消费完最后一项后终止，避免额外解析空输入。
    if (remaining.empty()) {
      break;
    }
  }
  // 所有字段均完整才交付整个向量。
  return std::move(result);
}

// 每个输出槽对应一个字段，输入提前耗尽或填满后还有剩余字节都算损坏。
Result<Void> decodeOrderPreservedStrings(std::string_view key, bool mayContainNull, std::span<String> result) {
  // 保留原键用于错误诊断，另用视图追踪解析位置。
  std::string_view remaining = key;
  // 下标同时记录已完整写入的字段数。
  size_t i = 0;
  // 输出已满或输入用完就停止，随后分别检查两侧是否匹配。
  for (; i < result.size() && !remaining.empty(); ++i) {
    // 直接写入当前槽位，省去中间结果向量。
    auto res = decodeOrderPreservedString(remaining, result[i], mayContainNull);
    // 解码失败立即退出，之前的成功写入和当前部分内容均可能保留。
    RETURN_ON_ERROR(res);
    // 成功后把剩余字节交给下一轮。
    remaining = *res;
  }
  // 输出尚有空位说明输入提前耗尽。
  if (i != result.size()) {
    // 报告实际数量、期望数量和原键的十六进制表示。
    return MAKE_ERROR_F(StatusCode::kDataCorruption,
                        "OrderPreservedString contains less items ({}) than expected ({}): {}",
                        i,
                        result.size(),
                        toHexString(key));
  }
  // 槽位全部填满后仍有尾部，说明键与预期结构不符。
  if (!remaining.empty()) {
    // 拒绝静默丢弃尾部，保留完整键便于定位边界错误。
    return MAKE_ERROR_F(StatusCode::kDataCorruption,
                        "OrderPreservedString has trailing part: {}. expected {} items",
                        toHexString(key),
                        result.size());
  }
  // 字段数必须匹配且输入恰好耗尽，空输入配零个输出槽也能成功。
  return Void{};
}
}  // namespace hf3fs
